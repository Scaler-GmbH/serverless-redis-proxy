package auth

import (
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type BasicAuthMiddleware struct {
	credentials [][]byte
	rate        int
	mu          sync.Mutex
	windows     map[string]*rateWindow
	policies    map[string]map[string]struct{}
}

type rateWindow struct {
	start time.Time
	count int
}

func NewBasicAuthMiddleware(basicAuthPassword string) *BasicAuthMiddleware {
	m := &BasicAuthMiddleware{windows: make(map[string]*rateWindow), policies: make(map[string]map[string]struct{})}
	if basicAuthPassword != "" {
		m.credentials = append(m.credentials, []byte(basicAuthPassword))
	}
	for _, item := range strings.Split(os.Getenv("BASIC_AUTH_CREDENTIALS"), ",") {
		if item = strings.TrimSpace(item); item != "" && strings.Contains(item, ":") {
			m.credentials = append(m.credentials, []byte(base64.StdEncoding.EncodeToString([]byte(item))))
		}
	}
	m.rate, _ = strconv.Atoi(os.Getenv("AUTH_REQUESTS_PER_SECOND"))
	for _, policy := range strings.Split(os.Getenv("BASIC_AUTH_POLICIES"), ";") {
		id, commands, ok := strings.Cut(policy, "=")
		if !ok {
			continue
		}
		allowed := make(map[string]struct{})
		for _, command := range strings.Split(commands, "|") {
			allowed[strings.ToUpper(strings.TrimSpace(command))] = struct{}{}
		}
		m.policies[strings.TrimSpace(id)] = allowed
	}
	return m
}

func (m *BasicAuthMiddleware) CheckAuth(r *http.Request, cmdName string) bool {
	if len(m.credentials) == 0 {
		return true
	}
	provided := strings.TrimPrefix(r.Header.Get("Authorization"), "Basic ")
	matched := false
	for _, expected := range m.credentials {
		sameLength := subtle.ConstantTimeEq(int32(len(provided)), int32(len(expected)))
		padded := make([]byte, len(expected))
		copy(padded, []byte(provided))
		equal := subtle.ConstantTimeCompare(padded, expected)
		matched = matched || (sameLength&equal == 1)
	}
	return matched && m.commandAllowed(provided, cmdName) && m.allow(provided)
}

func (m *BasicAuthMiddleware) commandAllowed(encoded, command string) bool {
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return false
	}
	id, _, _ := strings.Cut(string(decoded), ":")
	policy := m.policies[id]
	if len(policy) == 0 {
		return true
	}
	if _, ok := policy["*"]; ok {
		return true
	}
	_, ok := policy[strings.ToUpper(command)]
	return ok
}

func (m *BasicAuthMiddleware) Identity(r *http.Request) string {
	encoded := strings.TrimPrefix(r.Header.Get("Authorization"), "Basic ")
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return ""
	}
	id, _, _ := strings.Cut(string(decoded), ":")
	return id
}

func (m *BasicAuthMiddleware) allow(id string) bool {
	if m.rate <= 0 {
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	window := m.windows[id]
	if window == nil || now.Sub(window.start) >= time.Second {
		m.windows[id] = &rateWindow{start: now, count: 1}
		return true
	}
	if window.count >= m.rate {
		return false
	}
	window.count++
	return true
}

// WriteUnauthorizedResponse writes an unauthorized response
func (m *BasicAuthMiddleware) WriteUnauthorizedResponse(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain")
	w.Header().Set("WWW-Authenticate", `Basic realm="redis-proxy"`)
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = fmt.Fprint(w, "Unauthorized")
}
