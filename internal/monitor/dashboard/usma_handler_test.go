package dashboard

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"strata/internal/config"
	"strata/internal/policy"
)

func TestHandler_USMAProfileAndSerializedConfigSave(t *testing.T) {
	orig := &config.Config{
		LogLevel: "INFO",
		Network:  config.NetworkConfig{MetricsPort: 9080},
		Cache: config.CacheConfig{
			StreamingRAMBudgetMB: 512,
			RewindProtectionPct:  15,
		},
		Swarm: config.DefaultSwarmConfig(),
	}

	var mu sync.Mutex
	var savedConfigs []*config.Config
	var onSavedCount atomic.Int32
	var lastOnSaved *config.Config

	h := New(HandlerConfig{
		GetConfig: func() *config.Config {
			mu.Lock()
			defer mu.Unlock()
			return orig
		},
		SaveConfig: func(c *config.Config) error {
			mu.Lock()
			defer mu.Unlock()
			savedConfigs = append(savedConfigs, c)
			return nil
		},
		OnConfigSaved: func(c *config.Config) {
			onSavedCount.Add(1)
			mu.Lock()
			lastOnSaved = c
			mu.Unlock()
		},
	})

	// 1. GET /api/usma/profile?total_mb=384&rewind_pct=20
	reqProf := httptest.NewRequest(http.MethodGet, "/api/usma/profile?total_mb=384&rewind_pct=20", nil)
	wProf := httptest.NewRecorder()
	h.USMAProfile(wProf, reqProf)
	if wProf.Result().StatusCode != http.StatusOK {
		t.Fatalf("GET /api/usma/profile status = %d, want 200", wProf.Result().StatusCode)
	}
	var gotProf policy.MemoryProfile
	if err := json.NewDecoder(wProf.Body).Decode(&gotProf); err != nil {
		t.Fatalf("decode /api/usma/profile response: %v", err)
	}
	wantProf := policy.CalculateMemoryProfile(384, 20)
	if gotProf != wantProf {
		t.Fatalf("USMAProfile = %+v, want %+v", gotProf, wantProf)
	}

	// 2. POST /api/config must not mutate orig in place
	reqCfg := httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(`{"cache":{"streaming_ram_budget_mb":640,"rewind_protection_pct":20}}`))
	wCfg := httptest.NewRecorder()
	h.Config(wCfg, reqCfg)
	if wCfg.Result().StatusCode != http.StatusOK {
		t.Fatalf("POST /api/config status = %d, want 200", wCfg.Result().StatusCode)
	}
	var cfgResp struct {
		Status string               `json:"status"`
		USMA   policy.MemoryProfile `json:"usma"`
	}
	if err := json.NewDecoder(wCfg.Body).Decode(&cfgResp); err != nil {
		t.Fatalf("decode /api/config response: %v", err)
	}
	wantCfgProf := policy.CalculateMemoryProfile(640, 20)
	if cfgResp.Status != "ok" {
		t.Fatalf("POST /api/config status field = %q, want \"ok\"", cfgResp.Status)
	}
	if cfgResp.USMA != wantCfgProf {
		t.Fatalf("POST /api/config usma = %+v, want %+v", cfgResp.USMA, wantCfgProf)
	}
	if onSavedCount.Load() != 1 {
		t.Fatalf("OnConfigSaved calls = %d, want 1", onSavedCount.Load())
	}
	mu.Lock()
	if lastOnSaved == nil || lastOnSaved.Cache.StreamingRAMBudgetMB != 640 || lastOnSaved.Cache.RewindProtectionPct != 20 {
		mu.Unlock()
		t.Fatalf("unexpected OnConfigSaved arg: %+v", lastOnSaved)
	}
	var lastSaved *config.Config
	if len(savedConfigs) > 0 {
		lastSaved = savedConfigs[len(savedConfigs)-1]
	}
	mu.Unlock()
	if orig.Cache.StreamingRAMBudgetMB != 512 {
		t.Fatalf("orig.Cache.StreamingRAMBudgetMB mutated to %d, want 512", orig.Cache.StreamingRAMBudgetMB)
	}
	if lastSaved == nil || lastSaved == orig || lastSaved.Cache.StreamingRAMBudgetMB != 640 {
		t.Fatalf("expected SaveConfig to receive a copy with StreamingRAMBudgetMB=640, got %+v", lastSaved)
	}

	// 3. Concurrent POST /api/config (10 iterations each)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			req := httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(`{"network":{"metrics_port":9080},"cache":{"streaming_ram_budget_mb":512,"rewind_protection_pct":15}}`))
			w := httptest.NewRecorder()
			h.Config(w, req)
			if w.Result().StatusCode != http.StatusOK {
				t.Errorf("concurrent POST /api/config[%d] status = %d, want 200", i, w.Result().StatusCode)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			req := httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(`{"swarm":{"connections_limit":60}}`))
			w := httptest.NewRecorder()
			h.Config(w, req)
			if w.Result().StatusCode != http.StatusOK {
				t.Errorf("concurrent POST /api/config swarm[%d] status = %d, want 200", i, w.Result().StatusCode)
			}
		}
	}()
	wg.Wait()
}
