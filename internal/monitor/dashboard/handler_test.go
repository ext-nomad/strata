package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/syncer/scheduler"
	"strata/internal/config"
	"strata/internal/monitor/collector"
	"strata/internal/services"
	"strata/pkg/logging"
)

type mockMediaServer struct {
	mediaserver.NoopClient
}

func (m *mockMediaServer) GetThumbnail(ctx context.Context, thumbPath string) (io.ReadCloser, string, error) {
	if thumbPath == "/valid-thumb.jpg" {
		return io.NopCloser(bytes.NewBufferString("thumb-binary-data")), "image/jpeg", nil
	}
	return nil, "", fmt.Errorf("not found")
}

func TestHandler_MediaThumb(t *testing.T) {
	ms := &mockMediaServer{}
	h := New(HandlerConfig{
		MediaServer: ms,
	})

	// 1. Success case
	reqSuccess := httptest.NewRequest(http.MethodGet, "/api/media-thumb?p=/valid-thumb.jpg", nil)
	wSuccess := httptest.NewRecorder()
	h.MediaThumb(wSuccess, reqSuccess)
	if wSuccess.Result().StatusCode != http.StatusOK {
		t.Errorf("expected 200 OK, got %d", wSuccess.Result().StatusCode)
	}
	if wSuccess.Header().Get("Content-Type") != "image/jpeg" {
		t.Errorf("expected Content-Type image/jpeg, got %s", wSuccess.Header().Get("Content-Type"))
	}
	if wSuccess.Body.String() != "thumb-binary-data" {
		t.Errorf("expected body 'thumb-binary-data', got %s", wSuccess.Body.String())
	}

	// 2. Not found from MediaServer
	reqNotFound := httptest.NewRequest(http.MethodGet, "/api/media-thumb?p=/missing.jpg", nil)
	wNotFound := httptest.NewRecorder()
	h.MediaThumb(wNotFound, reqNotFound)
	if wNotFound.Result().StatusCode != http.StatusNotFound {
		t.Errorf("expected 404 Not Found, got %d", wNotFound.Result().StatusCode)
	}

	// 3. Empty query parameter
	reqEmpty := httptest.NewRequest(http.MethodGet, "/api/media-thumb", nil)
	wEmpty := httptest.NewRecorder()
	h.MediaThumb(wEmpty, reqEmpty)
	if wEmpty.Result().StatusCode != http.StatusNotFound {
		t.Errorf("expected 404 Not Found, got %d", wEmpty.Result().StatusCode)
	}
}

type fakeSwarmBackend struct {
	swarmclient.Backend
	dropFn func(ctx context.Context, hash string) error
}

func (f *fakeSwarmBackend) Drop(ctx context.Context, hash string) error {
	if f.dropFn != nil {
		return f.dropFn(ctx, hash)
	}
	return nil
}

func TestHandler_KillStream(t *testing.T) {
	droppedHash := ""
	backend := &fakeSwarmBackend{
		dropFn: func(ctx context.Context, hash string) error {
			droppedHash = hash
			return nil
		},
	}
	sc := swarmclient.NewClientWithBackend(backend)
	col := collector.New(collector.Config{SwarmClient: sc})
	h := New(HandlerConfig{Collector: col, SwarmClient: sc})

	req := httptest.NewRequest(http.MethodPost, "/api/kill-stream/a1b2c3d4", nil)
	w := httptest.NewRecorder()
	h.KillStream(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	if !strings.Contains(droppedHash, "a1b2c3d4") {
		t.Errorf("expected dropped hash a1b2c3d4, got %q", droppedHash)
	}
}

func TestHandler_ControlAPI(t *testing.T) {
	mockCfg := &config.Config{
		Network: config.NetworkConfig{MetricsPort: 9080},
	}
	var savedCfg *config.Config
	var restarted atomic.Bool

	h := New(HandlerConfig{
		GetConfig:  func() *config.Config { return mockCfg },
		SaveConfig: func(c *config.Config) error { savedCfg = c; mockCfg = c; return nil },
		OnRestart:  func() { restarted.Store(true) },
	})

	// 1. GET /api/config
	reqGet := httptest.NewRequest(http.MethodGet, "/api/config", nil)
	wGet := httptest.NewRecorder()
	h.Config(wGet, reqGet)
	if wGet.Result().StatusCode != http.StatusOK {
		t.Fatalf("GET /api/config failed: %d", wGet.Result().StatusCode)
	}
	var resCfg config.Config
	if err := json.NewDecoder(wGet.Body).Decode(&resCfg); err != nil {
		t.Fatalf("failed to decode config: %v", err)
	}
	if resCfg.Network.MetricsPort != 9080 {
		t.Errorf("expected MetricsPort 9080, got %d", resCfg.Network.MetricsPort)
	}

	// 2. POST /api/config
	reqPost := httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(`{"network":{"metrics_port":9090}}`))
	wPost := httptest.NewRecorder()
	h.Config(wPost, reqPost)
	if wPost.Result().StatusCode != http.StatusOK {
		t.Fatalf("POST /api/config failed: %d", wPost.Result().StatusCode)
	}
	if savedCfg == nil || savedCfg.Network.MetricsPort != 9090 {
		t.Errorf("expected saved config MetricsPort 9090, got %v", savedCfg)
	}

	// 3. POST /api/restart
	reqRestart := httptest.NewRequest(http.MethodPost, "/api/restart", nil)
	wRestart := httptest.NewRecorder()
	h.Restart(wRestart, reqRestart)
	if wRestart.Result().StatusCode != http.StatusOK {
		t.Fatalf("POST /api/restart failed: %d", wRestart.Result().StatusCode)
	}

	// 4. GET /api/scheduler/status (nil scheduler returns empty object)
	reqSchedStatus := httptest.NewRequest(http.MethodGet, "/api/scheduler/status", nil)
	wSchedStatus := httptest.NewRecorder()
	h.SchedulerStatus(wSchedStatus, reqSchedStatus)
	if wSchedStatus.Result().StatusCode != http.StatusOK || strings.TrimSpace(wSchedStatus.Body.String()) != "{}" {
		t.Fatalf("unexpected scheduler status: %s", wSchedStatus.Body.String())
	}
}

type mockSyncer struct {
	name string
}

func (m *mockSyncer) Name() string { return m.name }
func (m *mockSyncer) Run(ctx context.Context) error {
	return nil
}

func TestHandler_SchedulerAction(t *testing.T) {
	jobs := map[string]scheduler.Syncer{
		"movies": &mockSyncer{name: "movies"},
	}
	sched := scheduler.New(scheduler.SchedulerConfig{}, jobs, nil)
	h := New(HandlerConfig{
		Scheduler: sched,
	})

	// 1. POST /api/scheduler/movies/stop when job is not running -> 200 OK idempotent
	reqStop := httptest.NewRequest(http.MethodPost, "/api/scheduler/movies/stop", nil)
	wStop := httptest.NewRecorder()
	h.SchedulerAction(wStop, reqStop)
	if wStop.Result().StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for StopJob when not running, got %d", wStop.Result().StatusCode)
	}
	if !strings.Contains(wStop.Body.String(), `"status":"not_running"`) {
		t.Errorf("expected status:not_running, got %s", wStop.Body.String())
	}

	// 2. POST /api/scheduler/movies/run -> 202 StatusAccepted
	reqRun := httptest.NewRequest(http.MethodPost, "/api/scheduler/movies/run", nil)
	wRun := httptest.NewRecorder()
	h.SchedulerAction(wRun, reqRun)
	if wRun.Result().StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted for TriggerRun, got %d", wRun.Result().StatusCode)
	}
}

func TestHandler_Health_TorrBufferMetrics(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{
			"usma_total_budget_mb": 1024,
			"usma_fuse_budget_mb": 416,
			"usma_swarm_budget_mb": 608,
			"usma_rewind_guard_mb": 62,
			"usma_pump_lead_limit_mb": 128,
			"usma_swarm_reserve_mb": 192,
			"usma_rewind_protection_pct": 15,
			"swarm_cache_capacity_bytes": 637534208,
			"swarm_cache_filled_bytes": 157286400,
			"swarm_cache_pieces_count": 150
		}`)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	server := &http.Server{Handler: mux}
	go server.Serve(ln)
	defer server.Close()

	port := ln.Addr().(*net.TCPAddr).Port
	col := collector.New(collector.Config{
		MetricsPort: port,
		SwarmClient: swarmclient.NewClient(),
	})
	stop := make(chan struct{})
	go col.Run(stop)
	defer close(stop)

	// Wait up to 3s for initial collection to complete (due to discoveryWait = 1.5s)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := col.Status()
		if st.SwarmBudgetMB > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	h := New(HandlerConfig{
		Collector: col,
	})

	req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	w := httptest.NewRecorder()
	h.Health(w, req)

	if w.Result().StatusCode != http.StatusOK {
		t.Fatalf("GET /api/health returned %d", w.Result().StatusCode)
	}

	var res map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
		t.Fatalf("failed to decode /api/health JSON: %v", err)
	}

	// Verify Swarm service status card (s-swarm / l-swarm)
	swarmStatus, ok := res["swarm"].(map[string]any)
	if !ok {
		t.Fatalf("missing or invalid 'swarm' in /api/health response: %v", res["swarm"])
	}
	if okVal, _ := swarmStatus["ok"].(bool); !okVal {
		t.Errorf("expected swarm.ok == true, got %v", swarmStatus["ok"])
	}
	if msg, _ := swarmStatus["message"].(string); msg != "embedded" {
		t.Errorf("expected swarm.message == 'embedded', got %q", msg)
	}

	// Verify all keys expected by dashboard.html / app.js for l2Track / Swarm Buffer:
	checkKeys := []string{
		"swarm_budget_mb",
		"swarm_filled_mb",
		"swarm_filled_pct",
		"swarm_pieces_count",
		"usma_swarm_budget_mb",
		"usma_swarm_reserve_mb",
	}
	for _, key := range checkKeys {
		if _, ok := res[key]; !ok {
			t.Errorf("missing key %q in /api/health response", key)
		}
	}

	if budget, ok := res["swarm_budget_mb"].(float64); !ok || budget != 608 {
		t.Errorf("swarm_budget_mb = %v, want 608", res["swarm_budget_mb"])
	}
	if filled, ok := res["swarm_filled_mb"].(float64); !ok || filled != 150 {
		t.Errorf("swarm_filled_mb = %v, want 150", res["swarm_filled_mb"])
	}
	if pieces, ok := res["swarm_pieces_count"].(float64); !ok || int(pieces) != 150 {
		t.Errorf("swarm_pieces_count = %v, want 150", res["swarm_pieces_count"])
	}
}

func TestHandler_HotReloadMediaServer(t *testing.T) {
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		w.Write([]byte("img-from-srv1"))
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		w.Write([]byte("img-from-srv2"))
	}))
	defer srv2.Close()

	cfg1 := config.Config{
		MediaServer: config.MediaServerConfig{
			Type:  "jellyfin",
			URL:   srv1.URL,
			Token: "tok1",
		},
	}
	svc := services.NewContainer(&cfg1, nil, nil)
	h := New(HandlerConfig{Services: svc})

	// 1. Initial request to MediaThumb -> routed to srv1
	req1 := httptest.NewRequest(http.MethodGet, "/api/media-thumb?p=/Items/123/Images/Primary", nil)
	w1 := httptest.NewRecorder()
	h.MediaThumb(w1, req1)

	resp1 := w1.Result()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from MediaThumb, got %d", resp1.StatusCode)
	}
	if body1 := w1.Body.String(); body1 != "img-from-srv1" {
		t.Errorf("expected body 'img-from-srv1', got %q", body1)
	}

	// 2. ApplyConfig to switch to srv2 without recreating handler h
	cfg2 := config.Config{
		MediaServer: config.MediaServerConfig{
			Type:  "jellyfin",
			URL:   srv2.URL,
			Token: "tok2",
		},
	}
	svc.ApplyConfig(&cfg2)

	// 3. Repeated request to MediaThumb -> routed to srv2
	req2 := httptest.NewRequest(http.MethodGet, "/api/media-thumb?p=/Items/123/Images/Primary", nil)
	w2 := httptest.NewRecorder()
	h.MediaThumb(w2, req2)

	resp2 := w2.Result()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from MediaThumb after reload, got %d", resp2.StatusCode)
	}
	if body2 := w2.Body.String(); body2 != "img-from-srv2" {
		t.Errorf("expected body 'img-from-srv2', got %q", body2)
	}
}

func TestHandler_LogsDiskAndHubFallback(t *testing.T) {
	logsDir := t.TempDir()
	hub := logging.NewHub(16)
	hub.Publish([]string{"hub-1", "hub-2", "hub-3"})

	h := New(HandlerConfig{
		LogsDir: logsDir,
		LogHub:  hub,
	})

	// 1. Missing strata.log falls back to LogHub.Tail.
	req := httptest.NewRequest(http.MethodGet, "/api/logs?file=strata&lines=2", nil)
	w := httptest.NewRecorder()
	h.Logs(w, req)
	var res struct {
		Lines []string `json:"lines"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode hub fallback response: %v", err)
	}
	if len(res.Lines) != 2 || res.Lines[0] != "hub-2" || res.Lines[1] != "hub-3" {
		t.Fatalf("hub fallback lines = %v, want [hub-2 hub-3]", res.Lines)
	}

	// 2. When strata.log exists on disk, disk lines take precedence.
	strataLog := filepath.Join(logsDir, "strata.log")
	if err := os.WriteFile(strataLog, []byte("disk-1\ndisk-2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	req2 := httptest.NewRequest(http.MethodGet, "/api/logs?file=strata&lines=10", nil)
	w2 := httptest.NewRecorder()
	h.Logs(w2, req2)
	res.Lines = nil
	if err := json.Unmarshal(w2.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode disk response: %v", err)
	}
	if len(res.Lines) != 2 || res.Lines[0] != "disk-1" || res.Lines[1] != "disk-2" {
		t.Fatalf("disk lines = %v, want [disk-1 disk-2]", res.Lines)
	}
}
