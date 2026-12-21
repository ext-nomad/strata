package dashboard

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"strata/internal/monitor/collector"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

var allowedLogFiles = map[string]string{
	"strata":         "strata.log",
	"movies-sync":    "movies-sync.log",
	"tv-sync":        "tv-sync.log",
	"watchlist-sync": "watchlist-sync.log",
}

type wsEnvelope struct {
	Type  string   `json:"type"`
	Data  any      `json:"data,omitempty"`
	File  string   `json:"file,omitempty"`
	Lines []string `json:"lines,omitempty"`
}

type wsTelemetry struct {
	Health       collector.HealthStatus  `json:"health"`
	Torrents     []collector.TorrentInfo `json:"torrents"`
	SpeedHistory []collector.SpeedPoint  `json:"speed_history"`
	ShieldEvents []collector.ShieldEvent `json:"shield_events"`
	Scheduler    map[string]any          `json:"scheduler"`
}

func (h *Handler) snapshotPayloadWithMeta() (wsTelemetry, uint64, collector.ShieldCursor) {
	var st collector.HealthStatus
	var torrents []collector.TorrentInfo
	var history []collector.SpeedPoint
	var shield []collector.ShieldEvent
	var topoSeq uint64
	var shieldCursor collector.ShieldCursor
	if h.collector != nil {
		st, torrents, history, shield, topoSeq, shieldCursor = h.collector.Snapshot()
	}
	if torrents == nil {
		torrents = []collector.TorrentInfo{}
	}
	if history == nil {
		history = []collector.SpeedPoint{}
	}
	if shield == nil {
		shield = []collector.ShieldEvent{}
	}
	return wsTelemetry{
		Health:       st,
		Torrents:     torrents,
		SpeedHistory: history,
		ShieldEvents: shield,
		Scheduler:    h.schedulerMap(),
	}, topoSeq, shieldCursor
}

func (h *Handler) schedulerMap() map[string]any {
	if h.scheduler == nil {
		return map[string]any{}
	}
	st := h.scheduler.Status()
	out := make(map[string]any, len(st))
	for k, v := range st {
		out[k] = v
	}
	return out
}

func (h *Handler) subscribeScheduler() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.schedSubMu.Lock()
	if h.schedSubs == nil {
		h.schedSubs = make(map[chan struct{}]struct{})
	}
	h.schedSubs[ch] = struct{}{}
	h.schedSubMu.Unlock()
	return ch, func() {
		h.schedSubMu.Lock()
		delete(h.schedSubs, ch)
		h.schedSubMu.Unlock()
	}
}

func (h *Handler) notifyScheduler() {
	h.schedSubMu.Lock()
	for ch := range h.schedSubs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	h.schedSubMu.Unlock()
}

// WSTelemetry streams system metrics, torrents, shield events, and scheduler status over WebSocket.
func (h *Handler) WSTelemetry(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: h.uiDir != "",
	})
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	// Drain client frames (e.g. close / pong) so context cancels promptly on disconnect.
	go func() {
		defer cancel()
		for {
			if _, _, err := conn.Read(ctx); err != nil {
				return
			}
		}
	}()

	var writeMu sync.Mutex
	sendJSON := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
		defer wcancel()
		return wsjson.Write(wctx, conn, v)
	}

	var colCh <-chan struct{}
	if h.collector != nil {
		var unsub func()
		colCh, unsub = h.collector.Subscribe()
		defer unsub()
	}

	schedCh, unsubSched := h.subscribeScheduler()
	defer unsubSched()

	snap, lastTopoSeq, lastShieldCursor := h.snapshotPayloadWithMeta()
	var lastSchedJSON string
	if b, err := json.Marshal(snap.Scheduler); err == nil {
		lastSchedJSON = string(b)
	}
	if err := sendJSON(wsEnvelope{Type: "snapshot", Data: snap}); err != nil {
		return
	}

	schedTick := time.NewTicker(2 * time.Second)
	defer schedTick.Stop()
	pingTick := time.NewTicker(25 * time.Second)
	defer pingTick.Stop()

	checkScheduler := func(force bool) error {
		st := h.schedulerMap()
		b, err := json.Marshal(st)
		if err != nil {
			return nil
		}
		cur := string(b)
		if !force && cur == lastSchedJSON {
			return nil
		}
		lastSchedJSON = cur
		return sendJSON(wsEnvelope{Type: "scheduler", Data: st})
	}

	sendSnapshot := func() error {
		snap, topoSeq, shieldCursor := h.snapshotPayloadWithMeta()
		lastTopoSeq = topoSeq
		lastShieldCursor = shieldCursor
		if b, err := json.Marshal(snap.Scheduler); err == nil {
			lastSchedJSON = string(b)
		}
		return sendJSON(wsEnvelope{Type: "snapshot", Data: snap})
	}

	for {
		select {
		case <-h.stop:
			writeMu.Lock()
			_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
			writeMu.Unlock()
			return
		case <-ctx.Done():
			return
		case <-colCh:
			if h.collector == nil {
				continue
			}
			curTopoSeq := h.collector.TopologySeq()
			if curTopoSeq != lastTopoSeq {
				if err := sendSnapshot(); err != nil {
					return
				}
				continue
			}
			tick, topoSeq, nextCursor := h.collector.Tick(lastShieldCursor)
			if topoSeq != lastTopoSeq {
				if err := sendSnapshot(); err != nil {
					return
				}
				continue
			}
			lastShieldCursor = nextCursor
			if err := sendJSON(wsEnvelope{Type: "tick", Data: tick}); err != nil {
				return
			}
		case <-schedCh:
			if err := checkScheduler(true); err != nil {
				return
			}
		case <-schedTick.C:
			if err := checkScheduler(false); err != nil {
				return
			}
		case <-pingTick.C:
			writeMu.Lock()
			pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
			err := conn.Ping(pctx)
			pcancel()
			writeMu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

// WSLogs streams incremental tail updates for a selected log file over WebSocket.
// Query parameters: file (strata|movies-sync|tv-sync|watchlist-sync), lines (1..200).
func (h *Handler) WSLogs(w http.ResponseWriter, r *http.Request) {
	file := r.URL.Query().Get("file")
	if file == "" {
		file = "strata"
	}
	logName, ok := allowedLogFiles[file]
	if !ok {
		http.Error(w, `{"error":"invalid log file"}`, http.StatusBadRequest)
		return
	}
	linesLimit := 80
	if v := r.URL.Query().Get("lines"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 200 {
			linesLimit = n
		}
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: h.uiDir != "",
	})
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	go func() {
		defer cancel()
		for {
			if _, _, err := conn.Read(ctx); err != nil {
				return
			}
		}
	}()

	var writeMu sync.Mutex
	sendJSON := func(v any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
		defer wcancel()
		return wsjson.Write(wctx, conn, v)
	}

	var logPath string
	if h.logsDir != "" {
		logPath = filepath.Join(h.logsDir, logName)
	}

	if file == "strata" && h.logHub != nil {
		initial, logCh, unsub := h.logHub.Subscribe(linesLimit)
		defer unsub()
		if len(initial) == 0 && logPath != "" {
			initial = tailFile(logPath, linesLimit)
		}
		if err := sendJSON(wsEnvelope{Type: "init", File: file, Lines: initial}); err != nil {
			return
		}
		pingTick := time.NewTicker(25 * time.Second)
		defer pingTick.Stop()
		for {
			select {
			case <-h.stop:
				writeMu.Lock()
				_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
				writeMu.Unlock()
				return
			case <-ctx.Done():
				return
			case batch := <-logCh:
				if len(batch) > 0 {
					if err := sendJSON(wsEnvelope{Type: "append", File: file, Lines: batch}); err != nil {
						return
					}
				}
			case <-pingTick.C:
				writeMu.Lock()
				pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
				err := conn.Ping(pctx)
				pcancel()
				writeMu.Unlock()
				if err != nil {
					return
				}
			}
		}
	}

	var offset int64
	var partialLine string
	var lastStat os.FileInfo
	initialized := false

	sendInit := func() error {
		if logPath == "" {
			lastStat = nil
			offset = 0
			partialLine = ""
			initialized = true
			return sendJSON(wsEnvelope{Type: "init", File: file, Lines: []string{}})
		}
		f, err := os.Open(logPath)
		if err != nil {
			lastStat = nil
			offset = 0
			partialLine = ""
			if !initialized {
				initialized = true
				return sendJSON(wsEnvelope{Type: "init", File: file, Lines: []string{}})
			}
			return nil
		}
		st, statErr := f.Stat()
		if statErr != nil {
			_ = f.Close()
			lastStat = nil
			offset = 0
			partialLine = ""
			if !initialized {
				initialized = true
				return sendJSON(wsEnvelope{Type: "init", File: file, Lines: []string{}})
			}
			return nil
		}
		size := st.Size()
		lines := tailReader(f, size, linesLimit)
		_ = f.Close()
		lastStat = st
		offset = size
		partialLine = ""
		initialized = true
		return sendJSON(wsEnvelope{Type: "init", File: file, Lines: lines})
	}

	if err := sendInit(); err != nil {
		return
	}

	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	pingTick := time.NewTicker(25 * time.Second)
	defer pingTick.Stop()

	for {
		select {
		case <-h.stop:
			writeMu.Lock()
			_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
			writeMu.Unlock()
			return
		case <-ctx.Done():
			return
		case <-tick.C:
			if logPath == "" {
				continue
			}
			st, err := os.Stat(logPath)
			if err != nil {
				if lastStat != nil || offset > 0 {
					lastStat = nil
					offset = 0
					partialLine = ""
					if err := sendJSON(wsEnvelope{Type: "init", File: file, Lines: []string{}}); err != nil {
						return
					}
				}
				continue
			}
			size := st.Size()
			rotated := lastStat == nil || !os.SameFile(lastStat, st)
			if rotated || size < offset {
				// File was created, replaced (new inode), or truncated — re-send tail snapshot.
				if err := sendInit(); err != nil {
					return
				}
				continue
			}
			if size == offset {
				continue
			}
			delta := size - offset
			if delta > 128*1024 {
				// Huge burst: jump straight to tail snapshot to stay bounded.
				if err := sendInit(); err != nil {
					return
				}
				continue
			}
			chunk, readErr := readFileRange(logPath, offset, delta)
			if readErr != nil {
				continue
			}
			offset += int64(len(chunk))
			text := partialLine + string(chunk)
			parts := strings.Split(text, "\n")
			if !strings.HasSuffix(text, "\n") {
				partialLine = parts[len(parts)-1]
				parts = parts[:len(parts)-1]
			} else {
				partialLine = ""
				if len(parts) > 0 && parts[len(parts)-1] == "" {
					parts = parts[:len(parts)-1]
				}
			}
			if len(parts) > 0 {
				if err := sendJSON(wsEnvelope{Type: "append", File: file, Lines: parts}); err != nil {
					return
				}
			}
		case <-pingTick.C:
			writeMu.Lock()
			pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
			err := conn.Ping(pctx)
			pcancel()
			writeMu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func tailReader(r io.ReaderAt, size int64, n int) []string {
	if size <= 0 {
		return []string{}
	}
	const maxTail = int64(128 * 1024)
	off := int64(0)
	readLen := size
	if size > maxTail {
		off = size - maxTail
		readLen = maxTail
	}
	buf := make([]byte, readLen)
	nr, err := io.ReadFull(io.NewSectionReader(r, off, readLen), buf)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return []string{}
	}
	if nr == 0 {
		return []string{}
	}
	all := strings.Split(strings.TrimRight(string(buf[:nr]), "\n"), "\n")
	if len(all) > n {
		all = all[len(all)-n:]
	}
	return all
}

func readFileRange(path string, offset, length int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, length)
	n, err := io.ReadFull(io.NewSectionReader(f, offset, length), buf)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return nil, err
	}
	return buf[:n], nil
}
