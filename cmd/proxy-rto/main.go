package main

import (
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type report struct {
	StartedAt     time.Time  `json:"startedAt"`
	FinishedAt    time.Time  `json:"finishedAt"`
	Requests      int64      `json:"requests"`
	Errors        int64      `json:"errors"`
	ErrorWindowMS int64      `json:"errorWindowMs"`
	FirstErrorAt  *time.Time `json:"firstErrorAt,omitempty"`
	LastErrorAt   *time.Time `json:"lastErrorAt,omitempty"`
}

func main() {
	baseURL := flag.String("url", "http://localhost:1338", "proxy base URL")
	auth := flag.String("auth", "test:", "HTTP basic username:password")
	duration := flag.Duration("duration", 60*time.Second, "measurement duration")
	ops := flag.Int("ops", 100, "operations per second")
	concurrency := flag.Int("concurrency", 16, "maximum concurrent requests")
	budget := flag.Duration("budget", 0, "maximum allowed client error window")
	flag.Parse()

	client := &http.Client{Timeout: 100 * time.Second}
	started := time.Now().UTC()
	deadline := time.Now().Add(*duration)
	authorization := "Basic " + base64.StdEncoding.EncodeToString([]byte(*auth))
	var requests, failures atomic.Int64
	var mu sync.Mutex
	var firstError, lastError time.Time
	limit := make(chan struct{}, *concurrency)
	var wg sync.WaitGroup
	ticker := time.NewTicker(time.Second / time.Duration(max(1, *ops)))
	defer ticker.Stop()

	for now := range ticker.C {
		if now.After(deadline) {
			break
		}
		index := requests.Add(1)
		limit <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-limit }()
			key := fmt.Sprintf("rto:%%7B%d%%7D:key", index%1024)
			path := "/GET/" + key
			if index%2 == 0 {
				path = "/SET/" + key + "/value"
			}
			req, _ := http.NewRequest(http.MethodGet, *baseURL+path, nil)
			req.Header.Set("Authorization", authorization)
			res, err := client.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, res.Body)
				_ = res.Body.Close()
				if res.StatusCode >= 500 {
					err = fmt.Errorf("HTTP %d", res.StatusCode)
				}
			}
			if err != nil {
				failures.Add(1)
				mu.Lock()
				now := time.Now().UTC()
				if firstError.IsZero() {
					firstError = now
				}
				lastError = now
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	result := report{
		StartedAt: started, FinishedAt: time.Now().UTC(), Requests: requests.Load(),
		Errors: failures.Load(),
	}
	if !firstError.IsZero() {
		result.FirstErrorAt = &firstError
		result.LastErrorAt = &lastError
		result.ErrorWindowMS = lastError.Sub(firstError).Milliseconds()
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	_ = encoder.Encode(result)
	if (result.Errors > 0 && *budget == 0) || result.ErrorWindowMS > budget.Milliseconds() {
		os.Exit(1)
	}
}
