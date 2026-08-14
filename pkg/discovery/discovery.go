package discovery

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	urlpkg "net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type Config struct {
	Static    string
	StateFile string
}

type cacheFile struct {
	Seeds     []string  `json:"seeds"`
	UpdatedAt time.Time `json:"updated_at"`
}

// LoadSeeds returns persisted nodes first, then configured seeds. The cached
// set makes a cold restart possible after all original seed hosts were replaced.
func LoadSeeds(_ context.Context, cfg Config) ([]string, error) {
	set := map[string]struct{}{}
	if cfg.StateFile != "" {
		data, err := os.ReadFile(cfg.StateFile)
		if err == nil {
			var cached cacheFile
			if json.Unmarshal(data, &cached) == nil {
				for _, seed := range cached.Seeds {
					add(set, seed)
				}
			}
		} else if !os.IsNotExist(err) {
			return nil, fmt.Errorf("read topology cache: %w", err)
		}
	}
	for _, seed := range strings.Split(cfg.Static, ",") {
		add(set, seed)
	}
	result := make([]string, 0, len(set))
	for seed := range set {
		result = append(result, seed)
	}
	sort.Strings(result)
	return result, nil
}

func add(set map[string]struct{}, seed string) {
	if seed = strings.TrimSpace(seed); seed != "" {
		set[seed] = struct{}{}
	}
}

func SaveSeeds(path string, seeds []string) error {
	if path == "" {
		return nil
	}
	sort.Strings(seeds)
	data, err := json.Marshal(cacheFile{Seeds: seeds, UpdatedAt: time.Now().UTC()})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ControlPlaneSeeds is intentionally optional and never used after bootstrap.
// It is disabled unless CP_DISCOVERY=true.
func ControlPlaneSeeds(ctx context.Context, baseURL, clusterID, token, exposure string) ([]string, string, error) {
	if !strings.EqualFold(os.Getenv("CP_DISCOVERY"), "true") {
		return nil, "", nil
	}
	url := strings.TrimRight(baseURL, "/") + "/api/clusters/" + clusterID + "/connection?includeSecret=1"
	parsed, err := urlpkg.Parse(url)
	if err != nil {
		return nil, "", err
	}
	if parsed.Scheme != "https" && parsed.Hostname() != "localhost" && parsed.Hostname() != "127.0.0.1" {
		return nil, "", fmt.Errorf("control-plane discovery requires HTTPS")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := &http.Client{Timeout: 5 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("control-plane discovery returned %s", res.Status)
	}
	var body struct {
		PrivateEndpointGroups []struct {
			Announced bool `json:"announced"`
			Endpoints []struct {
				Host string `json:"host"`
				Port int    `json:"port"`
			} `json:"endpoints"`
		} `json:"privateEndpointGroups"`
		PublicEndpoints []struct {
			Host string `json:"host"`
			Port int    `json:"port"`
		} `json:"publicEndpoints"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		return nil, "", err
	}
	var seeds []string
	if exposure == "public" {
		for _, endpoint := range body.PublicEndpoints {
			seeds = append(seeds, fmt.Sprintf("%s:%d", endpoint.Host, endpoint.Port))
		}
	} else {
		for _, group := range body.PrivateEndpointGroups {
			if !group.Announced {
				continue
			}
			for _, endpoint := range group.Endpoints {
				seeds = append(seeds, fmt.Sprintf("%s:%d", endpoint.Host, endpoint.Port))
			}
		}
	}
	return seeds, body.Password, nil
}
