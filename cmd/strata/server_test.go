package main

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"strata/internal/cache"
	"strata/internal/config"
	"strata/internal/monitor/collector"
)

func TestMetricsEndpoint_ValidJSONAndDynamicUSMA(t *testing.T) {
	var mu sync.RWMutex
	curCfg := config.Config{
		ConfigPath:      `/tmp/strata\"test\config.json`,
		ReadAheadBase:   16 * 1024 * 1024,
		ReadAheadBudget: 384 * 1024 * 1024,
		MaxConnsPerHost: 25,
		Cache: config.CacheConfig{
			StreamingRAMBudgetMB: 512,
			RewindProtectionPct:  15,
		},
		Resilience: config.ResilienceConfig{
			MasterConcurrencyLimit: 25,
		},
	}

	raCache := cache.NewRAM(16*1024*1024, 384*1024*1024, nil)
	raCache.Put("/movies/test.mkv", 0, 16*1024*1024, make([]byte, 16*1024*1024))

	mux, _ := registerRoutes(serverConfig{
		cfg:       &curCfg,
		startTime: time.Now().Add(-10 * time.Second),
		raCache:   raCache,
		getConfig: func() *config.Config {
			mu.RLock()
			defer mu.RUnlock()
			c := curCfg
			return &c
		},
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	fetchMetrics := func() map[string]any {
		t.Helper()
		resp, err := http.Get(srv.URL + "/metrics")
		if err != nil {
			t.Fatalf("GET /metrics failed: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /metrics status = %d, want 200", resp.StatusCode)
		}
		var m map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
			t.Fatalf("GET /metrics returned invalid JSON: %v", err)
		}
		return m
	}

	m1 := fetchMetrics()
	if got := m1["usma_fuse_budget_mb"]; got != float64(384) {
		t.Fatalf("initial usma_fuse_budget_mb = %v, want 384", got)
	}
	if got := m1["usma_swarm_budget_mb"]; got != float64(128) {
		t.Fatalf("initial usma_swarm_budget_mb = %v, want 128", got)
	}
	if got := m1["read_ahead_active_bytes"]; got != float64(16*1024*1024) {
		t.Fatalf("read_ahead_active_bytes = %v, want %d", got, 16*1024*1024)
	}

	// Simulate live config update to 1024 MB total budget.
	mu.Lock()
	curCfg.Cache.StreamingRAMBudgetMB = 1024
	curCfg.ReadAheadBudget = 816 * 1024 * 1024
	mu.Unlock()
	raCache.UpdateConfig(16*1024*1024, 816*1024*1024)

	m2 := fetchMetrics()
	if got := m2["usma_total_budget_mb"]; got != float64(1024) {
		t.Fatalf("updated usma_total_budget_mb = %v, want 1024", got)
	}
	if got := m2["usma_fuse_budget_mb"]; got != float64(816) {
		t.Fatalf("updated usma_fuse_budget_mb = %v, want 816", got)
	}
	if got := m2["usma_swarm_budget_mb"]; got != float64(208) {
		t.Fatalf("updated usma_swarm_budget_mb = %v, want 208", got)
	}
	if got := m2["read_ahead_budget"]; got != float64(816*1024*1024) {
		t.Fatalf("updated read_ahead_budget = %v, want %d", got, 816*1024*1024)
	}

	// Verify collector parses the live /metrics endpoint into HealthStatus.
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("url.Parse: %v", err)
	}
	_, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}
	metricsPort, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("Atoi: %v", err)
	}

	col := collector.New(collector.Config{MetricsPort: metricsPort})
	stop := make(chan struct{})
	go col.Run(stop)
	defer close(stop)

	deadline := time.Now().Add(3 * time.Second)
	var st collector.HealthStatus
	for time.Now().Before(deadline) {
		st = col.Status()
		if st.USMAFuseBudgetMB == 816 && st.SwarmBudgetMB == 208 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if st.USMAFuseBudgetMB != 816 || st.FUSEBudgetMB != 816 || st.SwarmBudgetMB != 208 {
		t.Fatalf("collector Status() did not reflect updated USMA budgets: fuse=%v usma_fuse=%v swarm=%v",
			st.FUSEBudgetMB, st.USMAFuseBudgetMB, st.SwarmBudgetMB)
	}
	if st.FUSEActiveMB != 16 {
		t.Fatalf("collector FUSEActiveMB = %v, want 16", st.FUSEActiveMB)
	}
}
