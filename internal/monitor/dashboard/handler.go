package dashboard

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/syncer/scheduler"
	"strata/internal/config"
	"strata/internal/monitor/collector"
	"strata/internal/monitor/logtail"
	"strata/internal/policy"
	"strata/internal/services"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

//go:embed ui/index.html
var dashboardHTML []byte

//go:embed ui/static
var staticFS embed.FS

func init() {
	_ = mime.AddExtensionType(".mjs", "text/javascript; charset=utf-8")
	_ = mime.AddExtensionType(".woff2", "font/woff2")
}

// Handler serves the dashboard and API endpoints.
type Handler struct {
	collector     *collector.Collector
	services      *services.Container
	swarmClient   *swarmclient.Client
	mediaServer   mediaserver.Client
	logsDir       string
	logHub        *logging.LogHub
	getConfig     func() *config.Config
	saveConfig    func(*config.Config) error
	OnConfigSaved func(*config.Config)
	onRestart     func()
	scheduler     *scheduler.Scheduler
	engine        *swarm.Engine
	uiDir         string
	stop          <-chan struct{}
	configMu      sync.Mutex
	schedSubMu    sync.Mutex
	schedSubs     map[chan struct{}]struct{}
}

// HandlerConfig provides initialization dependencies for Handler.
type HandlerConfig struct {
	Collector     *collector.Collector
	Services      *services.Container
	SwarmClient   *swarmclient.Client
	MediaServer   mediaserver.Client
	LogsDir       string
	LogHub        *logging.LogHub
	GetConfig     func() *config.Config
	SaveConfig    func(*config.Config) error
	OnConfigSaved func(*config.Config)
	OnRestart     func()
	Scheduler     *scheduler.Scheduler
	SwarmEngine   *swarm.Engine
	UIDir         string
	Stop          <-chan struct{}
}

// New creates a dashboard handler.
func New(cfg HandlerConfig) *Handler {
	uiDir := cfg.UIDir
	if uiDir == "" {
		uiDir = os.Getenv("STRATA_UI_DIR")
	}
	return &Handler{
		collector:     cfg.Collector,
		services:      cfg.Services,
		swarmClient:   cfg.SwarmClient,
		mediaServer:   cfg.MediaServer,
		logsDir:       cfg.LogsDir,
		logHub:        cfg.LogHub,
		getConfig:     cfg.GetConfig,
		saveConfig:    cfg.SaveConfig,
		OnConfigSaved: cfg.OnConfigSaved,
		onRestart:     cfg.OnRestart,
		scheduler:     cfg.Scheduler,
		engine:        cfg.SwarmEngine,
		uiDir:         uiDir,
		stop:          cfg.Stop,
	}
}

func (h *Handler) getSwarmClient() *swarmclient.Client {
	if h.swarmClient != nil {
		return h.swarmClient
	}
	if h.services != nil {
		return h.services.GetSwarmClient()
	}
	return nil
}

func (h *Handler) getMediaServer() mediaserver.Client {
	if h.mediaServer != nil {
		return h.mediaServer
	}
	if h.services != nil {
		return h.services.GetMediaServer()
	}
	return nil
}

// Dashboard serves the HTML page (from disk when STRATA_UI_DIR/UIDir is set).
func (h *Handler) Dashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if h.uiDir != "" {
		w.Header().Set("Cache-Control", "no-store")
		data, err := os.ReadFile(filepath.Join(h.uiDir, "index.html"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(data)
		return
	}
	_, _ = w.Write(dashboardHTML)
}

// StaticHandler returns an http.Handler serving the static assets (or disk files when UIDir is set).
func (h *Handler) StaticHandler() http.Handler {
	if h.uiDir != "" {
		fsHandler := http.StripPrefix("/static/", http.FileServer(http.Dir(filepath.Join(h.uiDir, "static"))))
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			fsHandler.ServeHTTP(w, r)
		})
	}
	sub, err := fs.Sub(staticFS, "ui/static")
	if err != nil {
		panic(err)
	}
	return http.StripPrefix("/static/", http.FileServer(http.FS(sub)))
}

// Health serves the /api/health JSON endpoint.
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(h.collector.Status())
}

// Torrents serves the /api/torrents JSON endpoint.
func (h *Handler) Torrents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	t := h.collector.Torrents()
	if t == nil {
		t = []collector.TorrentInfo{}
	}
	json.NewEncoder(w).Encode(t)
}

// SpeedHistory serves the /api/speed-history JSON endpoint.
func (h *Handler) SpeedHistory(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	s := h.collector.SpeedHistory()
	if s == nil {
		s = []collector.SpeedPoint{}
	}
	json.NewEncoder(w).Encode(s)
}

// ShieldEvents serves the /api/shield-events JSON endpoint.
func (h *Handler) ShieldEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	evts := h.collector.ShieldEvents()
	if evts == nil {
		evts = []collector.ShieldEvent{}
	}
	json.NewEncoder(w).Encode(evts)
}

// Logs serves the /api/logs endpoint (tail of log files).
func (h *Handler) Logs(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	file := r.URL.Query().Get("file")
	if file == "" {
		file = "strata"
	}
	logName, ok := allowedLogFiles[file]
	if !ok {
		json.NewEncoder(w).Encode(map[string]interface{}{"error": "invalid log file"})
		return
	}

	lines := 80
	if v := r.URL.Query().Get("lines"); v != "" {
		if n := atoi(v); n > 0 && n <= 200 {
			lines = n
		}
	}

	var result []string
	if h.logsDir != "" {
		logPath := filepath.Join(h.logsDir, logName)
		result = tailFile(logPath, lines)
	}
	if file == "strata" && len(result) == 0 && h.logHub != nil {
		result = h.logHub.Tail(lines)
	}
	if result == nil {
		result = []string{}
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"lines": result})
}

func tailFile(path string, n int) []string {
	// Only the tail is needed; reading the whole file kept a 218MB log resident.
	data := logtail.Read(path, 128*1024)
	if data == nil {
		return []string{}
	}
	all := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(all) > n {
		all = all[len(all)-n:]
	}
	return all
}

// KillStream drops a torrent in the swarm engine for the given torrent hash.
func (h *Handler) KillStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		_, _ = w.Write([]byte(`{"status":"error","message":"method not allowed"}`))
		return
	}
	hash := strings.TrimPrefix(r.URL.Path, "/api/kill-stream/")
	if hash == "" {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"status":"error","message":"missing hash"}`))
		return
	}
	sc := h.getSwarmClient()
	if sc != nil {
		if err := sc.DropTorrent(r.Context(), hash); err != nil {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = fmt.Fprintf(w, `{"status":"error","message":%q}`, err.Error())
			return
		}
		if h.collector != nil {
			h.collector.Trigger()
		}
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}
	if h.engine != nil {
		h.engine.DropTorrent(hash)
	}
	if h.collector != nil {
		h.collector.Trigger()
	}
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// MediaThumb proxies a media server thumbnail through strata.
// This avoids exposing credentials in client-side HTML/JS and decouples
// the browser from the configured media server URL (which may not be directly reachable
// from the client network).
func (h *Handler) MediaThumb(w http.ResponseWriter, r *http.Request) {
	thumbPath := r.URL.Query().Get("p")
	ms := h.getMediaServer()
	if thumbPath == "" || ms == nil {
		http.NotFound(w, r)
		return
	}
	body, contentType, err := ms.GetThumbnail(r.Context(), thumbPath)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer body.Close()
	if contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	w.Header().Set("Cache-Control", "public, max-age=3600")
	io.Copy(w, body) //nolint:errcheck
}

// Config handles GET and POST for /api/config.
func (h *Handler) Config(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodGet {
		if h.getConfig == nil {
			http.Error(w, `{"error":"config supplier not configured"}`, http.StatusServiceUnavailable)
			return
		}
		cfg := h.getConfig()
		if err := json.NewEncoder(w).Encode(cfg); err != nil {
			http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusInternalServerError)
		}
		return
	}
	if r.Method == http.MethodPost {
		h.configMu.Lock()
		defer h.configMu.Unlock()

		if h.saveConfig == nil {
			http.Error(w, `{"error":"config saver not configured"}`, http.StatusServiceUnavailable)
			return
		}
		var prevCfg *config.Config
		var newCfg config.Config
		if h.getConfig != nil {
			if cur := h.getConfig(); cur != nil {
				prevCfg = cur
				newCfg = *cur
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&newCfg); err != nil {
			http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
			return
		}
		// Enforce defaults if cleared
		if newCfg.Network.MetricsPort == 0 {
			newCfg.Network.MetricsPort = 9080
		}
		if newCfg.LogLevel == "" {
			newCfg.LogLevel = "INFO"
		} else {
			newCfg.LogLevel = strings.ToUpper(strings.TrimSpace(newCfg.LogLevel))
			if newCfg.LogLevel == "" {
				newCfg.LogLevel = "INFO"
			}
		}
		if newCfg.ConfigPath == "" && h.getConfig != nil {
			if cur := h.getConfig(); cur != nil && cur.ConfigPath != "" {
				newCfg.ConfigPath = cur.ConfigPath
			}
		}
		if err := h.saveConfig(&newCfg); err != nil {
			http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusInternalServerError)
			return
		}
		savedCfg := &newCfg
		if h.getConfig != nil {
			if cur := h.getConfig(); cur != nil && cur != prevCfg {
				savedCfg = cur
			}
		}
		prof := policy.CalculateMemoryProfile(savedCfg.Cache.StreamingRAMBudgetMB, savedCfg.Cache.RewindProtectionPct)
		if h.OnConfigSaved != nil {
			h.OnConfigSaved(savedCfg)
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok",
			"config": savedCfg,
			"usma":   prof,
		})
		return
	}
	http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
}

// USMAProfile serves the GET /api/usma/profile endpoint using policy.CalculateMemoryProfile.
func (h *Handler) USMAProfile(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodGet {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}
	var totalMB int64 = 512
	rewindPct := 15
	if h.getConfig != nil {
		if cfg := h.getConfig(); cfg != nil {
			if cfg.Cache.StreamingRAMBudgetMB > 0 {
				totalMB = cfg.Cache.StreamingRAMBudgetMB
			}
			if cfg.Cache.RewindProtectionPct > 0 {
				rewindPct = cfg.Cache.RewindProtectionPct
			}
		}
	}
	q := r.URL.Query()
	if v := q.Get("total_mb"); v != "" {
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
			totalMB = parsed
		}
	}
	if v := q.Get("rewind_pct"); v != "" {
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
			rewindPct = int(parsed)
		}
	}
	_ = json.NewEncoder(w).Encode(policy.CalculateMemoryProfile(totalMB, rewindPct))
}

// Restart initiates a graceful shutdown resulting in a supervision restart.
func (h *Handler) Restart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"ok":true}`))
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	if h.onRestart != nil {
		go h.onRestart()
	}
}

// SchedulerStatus returns current state of all scheduled jobs.
func (h *Handler) SchedulerStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if h.scheduler == nil {
		_, _ = w.Write([]byte(`{}`))
		return
	}
	json.NewEncoder(w).Encode(h.scheduler.Status())
}

// SchedulerAction handles job trigger and stop requests.
func (h *Handler) SchedulerAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"POST only"}`, http.StatusMethodNotAllowed)
		return
	}
	if h.scheduler == nil {
		http.Error(w, `{"error":"scheduler not initialized"}`, http.StatusServiceUnavailable)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/scheduler/")
	if strings.HasSuffix(path, "/stop") {
		name := strings.TrimSuffix(path, "/stop")
		if err := h.scheduler.StopJob(name); err != nil {
			if errors.Is(err, scheduler.ErrNotRunning) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"status":"not_running"}`))
				return
			}
			http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusConflict)
			return
		}
		h.notifyScheduler()
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
		return
	}
	name := strings.TrimSuffix(path, "/run")
	if err := h.scheduler.TriggerRun(name); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusConflict)
		return
	}
	h.notifyScheduler()
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"status":"accepted"}`))
}

func atoi(s string) int {
	n := 0
	for _, c := range s {
		if c >= '0' && c <= '9' {
			n = n*10 + int(c-'0')
		} else {
			break
		}
	}
	return n
}
