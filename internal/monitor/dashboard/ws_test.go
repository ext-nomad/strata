package dashboard

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/monitor/collector"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type fakeWSBackend struct {
	swarmclient.Backend
	mu     sync.Mutex
	active []swarmclient.ActiveTorrentStat
}

func (f *fakeWSBackend) GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
	return nil, nil
}

func (f *fakeWSBackend) ListTorrentStats(ctx context.Context) ([]library.TorrentStats, error) {
	return nil, nil
}

func (f *fakeWSBackend) ListActiveTorrentStats(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]swarmclient.ActiveTorrentStat, len(f.active))
	copy(out, f.active)
	return out, nil
}

func (f *fakeWSBackend) setActive(active []swarmclient.ActiveTorrentStat) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.active = active
}

func TestHandler_EmbeddedAndLiveUIDir(t *testing.T) {
	// 1. Embedded SPA + vendored assets
	h := New(HandlerConfig{})
	mux := http.NewServeMux()
	mux.HandleFunc("/dashboard", h.Dashboard)
	mux.Handle("/static/", h.StaticHandler())

	req := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "beer.min.css") {
		t.Fatalf("embedded dashboard unexpected response: code=%d", w.Code)
	}

	for _, asset := range []string{
		"/static/vendor/beer.min.css",
		"/static/vendor/beer.min.js",
		"/static/vendor/uPlot.esm.min.js",
		"/static/vendor/preact.mjs",
		"/static/js/main.js",
		"/static/js/store.js",
		"/static/js/LogsPanel.js",
	} {
		ar := httptest.NewRequest(http.MethodGet, asset, nil)
		aw := httptest.NewRecorder()
		mux.ServeHTTP(aw, ar)
		if aw.Code != http.StatusOK || aw.Body.Len() == 0 {
			t.Fatalf("embedded asset %s failed: code=%d len=%d", asset, aw.Code, aw.Body.Len())
		}
		if strings.HasSuffix(asset, ".mjs") {
			ct := strings.ToLower(aw.Header().Get("Content-Type"))
			if !strings.Contains(ct, "javascript") {
				t.Fatalf("expected javascript Content-Type for %s, got %q", asset, ct)
			}
		}
	}

	// 2. Live UI dir override (no rebuild needed on host)
	tmp := t.TempDir()
	if err := os.MkdirAll(filepath.Join(tmp, "static"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "index.html"), []byte("<h1>live-host-ui</h1>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "static", "probe.js"), []byte("export const ok = 1;"), 0o644); err != nil {
		t.Fatal(err)
	}

	hLive := New(HandlerConfig{UIDir: tmp})
	liveMux := http.NewServeMux()
	liveMux.HandleFunc("/dashboard", hLive.Dashboard)
	liveMux.Handle("/static/", hLive.StaticHandler())

	lw := httptest.NewRecorder()
	liveMux.ServeHTTP(lw, httptest.NewRequest(http.MethodGet, "/dashboard", nil))
	if lw.Code != http.StatusOK || lw.Body.String() != "<h1>live-host-ui</h1>" {
		t.Fatalf("live ui index mismatch: code=%d body=%q", lw.Code, lw.Body.String())
	}
	sw := httptest.NewRecorder()
	liveMux.ServeHTTP(sw, httptest.NewRequest(http.MethodGet, "/static/probe.js", nil))
	if sw.Code != http.StatusOK || sw.Body.String() != "export const ok = 1;" {
		t.Fatalf("live ui static mismatch: code=%d body=%q", sw.Code, sw.Body.String())
	}
}

func TestHandler_WebSocketTelemetryAndLogs(t *testing.T) {
	logsDir := t.TempDir()
	strataLog := filepath.Join(logsDir, "strata.log")
	if err := os.WriteFile(strataLog, []byte("[INFO] started\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(logsDir, "movies-sync.log"), []byte("[SUCCESS] movie synced\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	col := collector.New(collector.Config{LogsDir: logsDir})
	stop := make(chan struct{})
	go col.Run(stop)
	defer close(stop)

	h := New(HandlerConfig{
		Collector: col,
		LogsDir:   logsDir,
	})
	mux := http.NewServeMux()
	mux.HandleFunc("/api/ws/telemetry", h.WSTelemetry)
	mux.HandleFunc("/api/ws/logs", h.WSLogs)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	baseWS := "ws" + strings.TrimPrefix(srv.URL, "http")

	// 1. Telemetry WebSocket: snapshot + triggered tick push
	telConn, _, err := websocket.Dial(ctx, baseWS+"/api/ws/telemetry", nil)
	if err != nil {
		t.Fatalf("telemetry dial failed: %v", err)
	}
	defer telConn.CloseNow()

	var snap wsEnvelope
	if err := wsjson.Read(ctx, telConn, &snap); err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	if snap.Type != "snapshot" {
		t.Fatalf("expected snapshot first, got %q", snap.Type)
	}

	col.Trigger()
	var telMsg wsEnvelope
	for telMsg.Type != "tick" {
		if err := wsjson.Read(ctx, telConn, &telMsg); err != nil {
			t.Fatalf("read tick: %v", err)
		}
	}
	tickData, ok := telMsg.Data.(map[string]any)
	if !ok || tickData["health"] == nil {
		t.Fatalf("expected tick data with health field, got %#v", telMsg.Data)
	}

	// 2. Logs WebSocket: init + incremental append + truncation + inode replacement rotation
	logConn, _, err := websocket.Dial(ctx, baseWS+"/api/ws/logs?file=strata&lines=50", nil)
	if err != nil {
		t.Fatalf("logs dial failed: %v", err)
	}
	defer logConn.CloseNow()

	var logInit wsEnvelope
	if err := wsjson.Read(ctx, logConn, &logInit); err != nil {
		t.Fatalf("read log init: %v", err)
	}
	if logInit.Type != "init" || logInit.File != "strata" || len(logInit.Lines) != 1 || logInit.Lines[0] != "[INFO] started" {
		t.Fatalf("unexpected log init: %+v", logInit)
	}

	f, err := os.OpenFile(strataLog, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("[WARN] buffering\n[ERROR] test\n")
	_ = f.Close()

	var logAppend wsEnvelope
	if err := wsjson.Read(ctx, logConn, &logAppend); err != nil {
		t.Fatalf("read log append: %v", err)
	}
	if logAppend.Type != "append" || len(logAppend.Lines) != 2 || logAppend.Lines[0] != "[WARN] buffering" || logAppend.Lines[1] != "[ERROR] test" {
		t.Fatalf("unexpected log append: %+v", logAppend)
	}

	// Truncation/rotation sends fresh init
	if err := os.WriteFile(strataLog, []byte("[INFO] rotated\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var logRotated wsEnvelope
	if err := wsjson.Read(ctx, logConn, &logRotated); err != nil {
		t.Fatalf("read log rotated init: %v", err)
	}
	if logRotated.Type != "init" || len(logRotated.Lines) != 1 || logRotated.Lines[0] != "[INFO] rotated" {
		t.Fatalf("unexpected rotated log init: %+v", logRotated)
	}

	// Inode replacement rotation where new file size >= old file size also sends fresh init
	replacedPath := filepath.Join(logsDir, "strata.log.new")
	replacedBody := "[INFO] replaced-inode-1\n[INFO] replaced-inode-2\n"
	if err := os.WriteFile(replacedPath, []byte(replacedBody), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacedPath, strataLog); err != nil {
		t.Fatal(err)
	}
	var logReplaced wsEnvelope
	if err := wsjson.Read(ctx, logConn, &logReplaced); err != nil {
		t.Fatalf("read inode-replaced log init: %v", err)
	}
	if logReplaced.Type != "init" || len(logReplaced.Lines) != 2 || logReplaced.Lines[0] != "[INFO] replaced-inode-1" || logReplaced.Lines[1] != "[INFO] replaced-inode-2" {
		t.Fatalf("unexpected inode-replaced log init: %+v", logReplaced)
	}
}

func TestHandler_WebSocketTopologyChangeSendsSnapshot(t *testing.T) {
	logsDir := t.TempDir()
	backend := &fakeWSBackend{}
	sc := swarmclient.NewClientWithBackend(backend)

	col := collector.New(collector.Config{
		SwarmClient: sc,
		LogsDir:     logsDir,
	})
	stop := make(chan struct{})
	go col.Run(stop)
	defer close(stop)

	h := New(HandlerConfig{
		Collector: col,
		LogsDir:   logsDir,
	})
	mux := http.NewServeMux()
	mux.HandleFunc("/api/ws/telemetry", h.WSTelemetry)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	baseWS := "ws" + strings.TrimPrefix(srv.URL, "http")
	telConn, _, err := websocket.Dial(ctx, baseWS+"/api/ws/telemetry", nil)
	if err != nil {
		t.Fatalf("telemetry dial failed: %v", err)
	}
	defer telConn.CloseNow()

	var snap wsEnvelope
	if err := wsjson.Read(ctx, telConn, &snap); err != nil {
		t.Fatalf("read initial snapshot: %v", err)
	}
	if snap.Type != "snapshot" {
		t.Fatalf("expected snapshot first, got %q", snap.Type)
	}

	// Topology change: add a new active torrent and trigger collection -> expect snapshot.
	backend.setActive([]swarmclient.ActiveTorrentStat{
		{
			Hash:          "1111111122222222333333334444444455555555",
			Title:         "Test.Movie.2024.2160p",
			DownloadSpeed: 10 * 1024 * 1024,
			ActivePeers:   4,
			TorrentSize:   1024 * 1024 * 1024,
			IsResponsive:  true,
		},
	})
	col.Trigger()

	var msg wsEnvelope
	for {
		if err := wsjson.Read(ctx, telConn, &msg); err != nil {
			t.Fatalf("read topology snapshot: %v", err)
		}
		if msg.Type == "scheduler" {
			continue
		}
		break
	}
	if msg.Type != "snapshot" {
		t.Fatalf("expected snapshot on topology change, got %q", msg.Type)
	}

	// Next trigger without topology change -> expect tick.
	col.Trigger()
	for {
		if err := wsjson.Read(ctx, telConn, &msg); err != nil {
			t.Fatalf("read steady-state tick: %v", err)
		}
		if msg.Type == "scheduler" {
			continue
		}
		break
	}
	if msg.Type != "tick" {
		t.Fatalf("expected tick when topology unchanged, got %q", msg.Type)
	}
	tickData, ok := msg.Data.(map[string]any)
	if !ok || tickData["health"] == nil {
		t.Fatalf("expected tick data with health field, got %#v", msg.Data)
	}
}

func TestHandler_WebSocketGracefulShutdown(t *testing.T) {
	logsDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(logsDir, "strata.log"), []byte("[INFO] boot\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	col := collector.New(collector.Config{LogsDir: logsDir})
	colStop := make(chan struct{})
	go col.Run(colStop)
	defer close(colStop)

	wsStop := make(chan struct{})
	h := New(HandlerConfig{
		Collector: col,
		LogsDir:   logsDir,
		Stop:      wsStop,
	})
	mux := http.NewServeMux()
	mux.HandleFunc("/api/ws/telemetry", h.WSTelemetry)
	mux.HandleFunc("/api/ws/logs", h.WSLogs)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	baseWS := "ws" + strings.TrimPrefix(srv.URL, "http")

	telConn, _, err := websocket.Dial(ctx, baseWS+"/api/ws/telemetry", nil)
	if err != nil {
		t.Fatalf("telemetry dial failed: %v", err)
	}
	defer telConn.CloseNow()
	var snap wsEnvelope
	if err := wsjson.Read(ctx, telConn, &snap); err != nil {
		t.Fatalf("telemetry snapshot failed: %v", err)
	}

	logConn, _, err := websocket.Dial(ctx, baseWS+"/api/ws/logs?file=strata&lines=50", nil)
	if err != nil {
		t.Fatalf("logs dial failed: %v", err)
	}
	defer logConn.CloseNow()
	var logInit wsEnvelope
	if err := wsjson.Read(ctx, logConn, &logInit); err != nil {
		t.Fatalf("logs init failed: %v", err)
	}

	close(wsStop)

	var dummy wsEnvelope
	if err := wsjson.Read(ctx, telConn, &dummy); websocket.CloseStatus(err) != websocket.StatusGoingAway {
		t.Fatalf("expected telemetry StatusGoingAway, got err=%v status=%v", err, websocket.CloseStatus(err))
	}
	if err := wsjson.Read(ctx, logConn, &dummy); websocket.CloseStatus(err) != websocket.StatusGoingAway {
		t.Fatalf("expected logs StatusGoingAway, got err=%v status=%v", err, websocket.CloseStatus(err))
	}
}
