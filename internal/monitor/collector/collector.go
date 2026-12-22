package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/metrics"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"strata/internal/catalog"
	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/monitor/logtail"
	"strata/internal/services"
)

const speedHistorySize = 150
const shieldEventWindow = 10 * time.Minute
const shieldParseTTL = 5 * time.Second

// ShieldEvent represents an AdaptiveShield event (from in-memory engine events or log fallback).
// Type: "corruption" (single bad piece), "strict" (STRICT mode started), "restore" (FAST mode restored).
type ShieldEvent struct {
	Seq     uint64 `json:"-"`
	Hash    string `json:"hash,omitempty"`
	Type    string `json:"type"`
	Time    int64  `json:"t"` // UnixMilli
	PieceID int    `json:"piece_id,omitempty"`
}

// ShieldCursor tracks the last delivered AdaptiveShield event position across ticks.
type ShieldCursor struct {
	Seq    uint64
	TimeMs int64
}

// HashBufferStats holds per-torrent in-memory L1 buffer breakdown and pump throttle state.
type HashBufferStats struct {
	L1ActiveBytes   int64
	L1RewindBytes   int64
	L1StaleBytes    int64
	ThrottleEngaged bool
	ThrottlePct     int
}

// RuntimeSnapshot carries in-memory runtime metrics collected without loopback HTTP.
type RuntimeSnapshot struct {
	ReadAheadActiveBytes    int64
	ReadAheadStaleBytes     int64
	ReadAheadBudget         int64
	USMATotalBudgetMB       int64
	USMAFuseBudgetMB        int64
	USMASwarmBudgetMB       int64
	USMARewindGuardMB       int64
	USMAPumpLeadLimitMB     int64
	USMASwarmReserveMB      int64
	USMARewindProtectionPct int
	SwarmCacheCapacityBytes int64
	SwarmCacheFilledBytes   int64
	SwarmCachePiecesCount   int
	PumpThrottleEngaged     bool
	PumpThrottlePct         int
	BannedPeers             int
	IPBlocklistRejections   int
	IPBlocklistIPs          int
	CacheHitRatePct         *float64
	PerHash                 map[string]HashBufferStats
	ShieldEvents            []ShieldEvent
}

// RuntimeProvider supplies in-memory runtime telemetry to Collector.
type RuntimeProvider interface {
	RuntimeSnapshot(includeHitRate bool) RuntimeSnapshot
}

// HealthStatus holds the current system health snapshot.
type HealthStatus struct {
	Timestamp    time.Time           `json:"timestamp"`
	Uptime       string              `json:"uptime"`
	GoRoutines   int                 `json:"go_routines"`
	MemAllocMB   float64             `json:"mem_alloc_mb"`
	MemSysMB     float64             `json:"mem_sys_mb"`
	CPU          float64             `json:"cpu_pct"`
	RAMPct       float64             `json:"ram_pct"`
	RAMUsedGB    float64             `json:"ram_used_gb"`
	RAMTotalGB   float64             `json:"ram_total_gb"`
	DiskUsedPct  float64             `json:"disk_used_pct"`
	DiskFreeGB   float64             `json:"disk_free_gb"`
	DiskTotalGB  float64             `json:"disk_total_gb"`
	Swarm        ServiceStatus       `json:"swarm"`
	FUSE         ServiceStatus       `json:"fuse"`
	MediaServers []MediaServerStatus `json:"media_servers"`

	FuseMountPath string `json:"fuse_mount_path,omitempty"`
	SourcePath    string `json:"source_path,omitempty"`

	TotalTorrents int     `json:"total_torrents"`
	ActiveCount   int     `json:"active_count"`
	TotalPeers    int     `json:"total_peers"`
	TotalSeeders  int     `json:"total_seeders"`
	DownloadMbps  float64 `json:"download_mbps"`

	FUSEActivePct float64 `json:"fuse_active_pct"`
	FUSEStalePct  float64 `json:"fuse_stale_pct"`
	FUSEBudgetMB  float64 `json:"fuse_budget_mb"`
	FUSEActiveMB  float64 `json:"fuse_active_mb"`
	FUSEStaleMB   float64 `json:"fuse_stale_mb"`

	// USMA & Swarm cache telemetry
	USMATotalBudgetMB       float64 `json:"usma_total_budget_mb"`
	USMAFuseBudgetMB        float64 `json:"usma_fuse_budget_mb"`
	USMASwarmBudgetMB       float64 `json:"usma_swarm_budget_mb"`
	USMARewindGuardMB       float64 `json:"usma_rewind_guard_mb"`
	USMAPumpLeadLimitMB     float64 `json:"usma_pump_lead_limit_mb"`
	USMASwarmReserveMB      float64 `json:"usma_swarm_reserve_mb"`
	USMARewindProtectionPct int     `json:"usma_rewind_protection_pct"`

	SwarmBudgetMB    float64 `json:"swarm_budget_mb"`
	SwarmFilledMB    float64 `json:"swarm_filled_mb"`
	SwarmFilledPct   float64 `json:"swarm_filled_pct"`
	SwarmPiecesCount int     `json:"swarm_pieces_count"`

	PumpThrottleEngaged bool `json:"pump_throttle_engaged"`
	PumpThrottlePct     int  `json:"pump_throttle_pct"`

	// CacheHitRatePct is global (all active streams combined, not per-torrent) - from
	// Strata's /metrics/profiling, reflects how much of what the player asked for was served
	// from the fast local read-ahead cache vs. required a direct HTTP fetch. nil (JSON null)
	// when no torrent is active, rather than showing a stale cumulative value.
	CacheHitRatePct *float64 `json:"cache_hit_rate_pct"`

	// BannedPeers is a process-lifetime count of peer IPs banned for sending
	// corrupt pieces (session ban). Never resets until the service restarts.
	BannedPeers           int `json:"banned_peers"`
	IPBlocklistRejections int `json:"ip_blocklist_rejections"`
	IPBlocklistIPs        int `json:"ip_blocklist_ips"`
}

// ServiceStatus tracks a single service's health.
type ServiceStatus struct {
	OK      bool   `json:"ok"`
	Latency int    `json:"latency_ms"`
	Message string `json:"message,omitempty"`
}

// MediaServerStatus is one Plex or Jellyfin instance shown on the dashboard.
// Message carries a short state ("unreachable", "found on LAN"), never a raw
// Go error: the card renders it verbatim.
type MediaServerStatus struct {
	Product string `json:"product"`
	Name    string `json:"name,omitempty"`
	OK      bool   `json:"ok"`
	Latency int    `json:"latency_ms,omitempty"`
	Message string `json:"message,omitempty"`
}

// TorrentInfo holds torrent data for the dashboard.
type TorrentInfo struct {
	Hash            string        `json:"hash"`
	Title           string        `json:"title"`
	CleanTitle      string        `json:"clean_title"`
	Year            string        `json:"year,omitempty"`
	Poster          string        `json:"poster,omitempty"`
	SpeedMBs        float64       `json:"speed_mbs"`
	Peers           int           `json:"peers"`
	Seeders         int           `json:"seeders"`
	Size            int64         `json:"size"`
	BytesRead       int64         `json:"bytes_read"`
	IsPriority      bool          `json:"is_priority"`
	Status          string        `json:"status"`
	Is4K            bool          `json:"is_4k"`
	IsDV            bool          `json:"is_dv"`
	IsHDR           bool          `json:"is_hdr"`
	Is1080p         bool          `json:"is_1080p"`
	Audio           string        `json:"audio,omitempty"`
	Channels        string        `json:"channels,omitempty"`
	SpeedHistory    []SpeedPoint  `json:"speed_history,omitempty"`
	ShieldEvents    []ShieldEvent `json:"shield_events,omitempty"`
	ShieldMode      string        `json:"shield_mode,omitempty"` // "fast" | "strict"
	L1ActiveMB      float64       `json:"l1_active_mb"`
	L1RewindMB      float64       `json:"l1_rewind_mb"`
	L1StaleMB       float64       `json:"l1_stale_mb"`
	L2FilledMB      float64       `json:"l2_filled_mb"`
	L2BudgetMB      float64       `json:"l2_budget_mb"`
	L2Pieces        int           `json:"l2_pieces"`
	ThrottleEngaged bool          `json:"throttle_engaged"`
	ThrottlePct     int           `json:"throttle_pct"`
}

// SpeedPoint is a timestamped speed measurement.
type SpeedPoint struct {
	Time  int64   `json:"t"`
	Speed float64 `json:"v"`
}

// TorrentTick carries per-second dynamic metrics for a single torrent without repeating static metadata or full history.
type TorrentTick struct {
	Hash            string      `json:"hash"`
	SpeedMBs        float64     `json:"speed_mbs"`
	Peers           int         `json:"peers"`
	Seeders         int         `json:"seeders"`
	BytesRead       int64       `json:"bytes_read"`
	IsPriority      bool        `json:"is_priority"`
	Status          string      `json:"status"`
	ShieldMode      string      `json:"shield_mode,omitempty"`
	L1ActiveMB      float64     `json:"l1_active_mb"`
	L1RewindMB      float64     `json:"l1_rewind_mb"`
	L1StaleMB       float64     `json:"l1_stale_mb"`
	L2FilledMB      float64     `json:"l2_filled_mb"`
	L2BudgetMB      float64     `json:"l2_budget_mb"`
	L2Pieces        int         `json:"l2_pieces"`
	ThrottleEngaged bool        `json:"throttle_engaged"`
	ThrottlePct     int         `json:"throttle_pct"`
	Point           *SpeedPoint `json:"point,omitempty"`
}

// TickData is a lightweight incremental update emitted over /api/ws/telemetry when torrent topology has not changed.
type TickData struct {
	Health       HealthStatus  `json:"health"`
	Torrents     []TorrentTick `json:"torrents"`
	SpeedPoint   *SpeedPoint   `json:"speed_point,omitempty"`
	ShieldEvents []ShieldEvent `json:"shield_events,omitempty"`
}

const (
	fuseFileCountTTL = 4 * time.Hour
	publicIPTTL      = 60 * time.Second
)

const maxTitleMetaCache = 2048

type titleMeta struct {
	cleanTitle string
	is4K       bool
	isDV       bool
	isHDR      bool
	is1080p    bool
	audio      string
	channels   string
}

// Config wires the collector to services and monitoring targets.
type Config struct {
	Services    *services.Container
	SwarmClient *swarmclient.Client
	MediaServer mediaserver.Client
	FusePath    string
	SourcePath  string
	MetricsPort int
	LogsDir     string
	Runtime     RuntimeProvider
}

// Collector polls system services on a ticker.
type Collector struct {
	services     *services.Container
	swarmClient  *swarmclient.Client
	mediaServer  mediaserver.Client
	runtime      RuntimeProvider
	metricsURL   string
	profilingURL string
	fusePath     string // FUSE mount point (for mount status check)
	sourcePath   string // physical_source_path (for file counting)

	logsDir string

	mu           sync.RWMutex
	status       HealthStatus
	torrents     []TorrentInfo
	speedHistory []SpeedPoint
	shieldEvents []ShieldEvent
	perHashSpeed map[string][]SpeedPoint // guarded by c.mu
	topologySeq  uint64
	lastMetaSig  string
	start        time.Time
	httpClient   *http.Client

	fastRunMu      sync.Mutex
	slowRunMu      sync.Mutex
	slowMu         sync.RWMutex
	slowCPU        float64
	slowRAMPct     float64
	slowRAMUsedGB  float64
	slowRAMTotGB   float64
	slowMemAllocMB float64
	slowMemSysMB   float64
	slowDiskPct    float64
	slowDiskFree   float64
	slowDiskTot    float64
	slowFUSE       ServiceStatus
	slowMS         []MediaServerStatus
	slowSessions   map[string]mediaserver.MediaSession
	slowTotalTorr  int
	slowReady      bool
	slowAt         time.Time

	prevCPUIdle  uint64
	prevCPUTotal uint64

	fuseFileCount     int
	fuseFileCountTime time.Time

	msMu        sync.Mutex
	msFound     []mediaserver.Discovered
	msFoundAt   time.Time
	msStatus    MediaServerStatus
	msStatusKey string
	msStatusAt  time.Time

	shieldStat     os.FileInfo
	shieldCached   []ShieldEvent
	shieldParsedAt time.Time

	// bytesSeen remembers the byte counter the engine last reported for a
	// torrent. The engine's "list" response carries no byte counter, and
	// reporting zero for a torrent that is not in the active list made the
	// published bytes_read go backwards.
	bytesMu   sync.Mutex
	bytesSeen map[string]int64

	titleMetaMu sync.Mutex
	titleMeta   map[string]titleMeta

	subMu              sync.Mutex
	subs               map[chan struct{}]struct{}
	subCount           atomic.Int32
	triggerCh          chan struct{}
	slowInterval       time.Duration
	triggerMinInterval time.Duration
}

// New creates a Collector.
func New(cfg Config) *Collector {
	var metricsURL, profilingURL string
	if cfg.MetricsPort > 0 {
		metricsURL = fmt.Sprintf("http://127.0.0.1:%d/metrics", cfg.MetricsPort)
		profilingURL = fmt.Sprintf("http://127.0.0.1:%d/metrics/profiling", cfg.MetricsPort)
	}
	return &Collector{
		services:     cfg.Services,
		swarmClient:  cfg.SwarmClient,
		mediaServer:  cfg.MediaServer,
		runtime:      cfg.Runtime,
		metricsURL:   metricsURL,
		profilingURL: profilingURL,
		fusePath:     cfg.FusePath,
		sourcePath:   cfg.SourcePath,
		logsDir:      cfg.LogsDir,
		start:        time.Now(),
		speedHistory: make([]SpeedPoint, 0, speedHistorySize),
		perHashSpeed: make(map[string][]SpeedPoint),
		httpClient:   &http.Client{Timeout: 5 * time.Second},
		bytesSeen:    make(map[string]int64),
		titleMeta:    make(map[string]titleMeta),
		subs:         make(map[chan struct{}]struct{}),
		triggerCh:    make(chan struct{}, 1),
	}
}

func (c *Collector) slowTickInterval() time.Duration {
	if c.slowInterval > 0 {
		return c.slowInterval
	}
	return 5 * time.Second
}

func (c *Collector) triggerCooldown() time.Duration {
	if c.triggerMinInterval > 0 {
		return c.triggerMinInterval
	}
	return 200 * time.Millisecond
}

func (c *Collector) getSwarmClient() *swarmclient.Client {
	if c.swarmClient != nil {
		return c.swarmClient
	}
	if c.services != nil {
		return c.services.GetSwarmClient()
	}
	return nil
}

func (c *Collector) getMediaServer() mediaserver.Client {
	if c.mediaServer != nil {
		return c.mediaServer
	}
	if c.services != nil {
		if ms := c.services.GetMediaServer(); ms != nil {
			return ms
		}
	}
	return &mediaserver.NoopClient{}
}

// observeBytesRead records the byte counter the engine reported for a torrent
// and returns the value to publish.
//
// The published value never decreases: a torrent that leaves the engine's
// active list keeps the last counter it was seen with, instead of dropping to
// zero.
func (c *Collector) observeBytesRead(hash string, reported int64) int64 {
	c.bytesMu.Lock()
	defer c.bytesMu.Unlock()
	if prev, ok := c.bytesSeen[hash]; ok && prev > reported {
		reported = prev
	}
	c.bytesSeen[hash] = reported
	return reported
}

// knownBytesRead returns the last byte counter seen for a torrent.
func (c *Collector) knownBytesRead(hash string) int64 {
	c.bytesMu.Lock()
	defer c.bytesMu.Unlock()
	return c.bytesSeen[hash]
}

// Subscribe registers a listener notified whenever a collection cycle finishes.
func (c *Collector) Subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	c.subMu.Lock()
	if c.subs == nil {
		c.subs = make(map[chan struct{}]struct{})
	}
	c.subs[ch] = struct{}{}
	c.subMu.Unlock()

	c.subCount.Add(1)

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			c.subMu.Lock()
			delete(c.subs, ch)
			c.subMu.Unlock()
			c.subCount.Add(-1)
		})
	}
}

func (c *Collector) hasViewers() bool {
	return c.subCount.Load() > 0
}

// Trigger requests an immediate out-of-band collection cycle.
func (c *Collector) Trigger() {
	if c.triggerCh == nil {
		return
	}
	select {
	case c.triggerCh <- struct{}{}:
	default:
	}
}

func (c *Collector) notifySubs() {
	c.subMu.Lock()
	for ch := range c.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	c.subMu.Unlock()
}

// Run starts the two-loop (slow 5s + fast 1s/2s dynamic) collection cycle. Blocks until stop is closed
// and all internal background goroutines have exited.
func (c *Collector) Run(stop <-chan struct{}) {
	select {
	case <-stop:
		return
	default:
	}

	runCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-stop:
			cancel()
		case <-runCtx.Done():
		}
	}()
	defer func() {
		cancel()
		wg.Wait()
	}()

	activeCount := 0
	var lastFastAt time.Time
	if c.hasViewers() {
		c.collectSlowCtx(runCtx)
		activeCount = c.collectFastCtx(runCtx, true)
		lastFastAt = time.Now()
	} else {
		c.collectIdleSpeedSample(runCtx)
	}

	select {
	case <-stop:
		return
	default:
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		slowTicker := time.NewTicker(c.slowTickInterval())
		defer slowTicker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-slowTicker.C:
				if runCtx.Err() != nil {
					return
				}
				if c.hasViewers() {
					c.collectSlowCtx(runCtx)
				}
			}
		}
	}()

	nextInterval := func(active int) time.Duration {
		if c.hasViewers() && active > 0 {
			return 1 * time.Second
		}
		return 2 * time.Second
	}

	minTriggerInterval := c.triggerCooldown()
	coalescedPending := false
	timer := time.NewTimer(nextInterval(activeCount))
	defer timer.Stop()

	for {
		select {
		case <-stop:
			return
		case <-runCtx.Done():
			return
		case <-timer.C:
			if runCtx.Err() != nil {
				return
			}
			coalescedPending = false
			if c.hasViewers() {
				activeCount = c.collectFastCtx(runCtx, true)
				lastFastAt = time.Now()
			} else {
				c.collectIdleSpeedSample(runCtx)
				activeCount = 0
			}
			timer.Reset(nextInterval(activeCount))
		case <-c.triggerCh:
			if runCtx.Err() != nil {
				return
			}
			if !c.hasViewers() || coalescedPending {
				continue
			}
			if !lastFastAt.IsZero() {
				if elapsed := time.Since(lastFastAt); elapsed < minTriggerInterval {
					remaining := minTriggerInterval - elapsed
					coalescedPending = true
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					timer.Reset(remaining)
					continue
				}
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			activeCount = c.collectFastCtx(runCtx, true)
			lastFastAt = time.Now()
			timer.Reset(nextInterval(activeCount))
		}
	}
}

const onDemandStaleTTL = 5 * time.Second

func (c *Collector) isStatusFreshLocked(ts time.Time) bool {
	return !ts.IsZero() && time.Since(ts) < onDemandStaleTTL
}

func (c *Collector) ensureFresh() {
	c.mu.RLock()
	ts := c.status.Timestamp
	c.mu.RUnlock()
	if c.isStatusFreshLocked(ts) {
		return
	}

	c.fastRunMu.Lock()
	defer c.fastRunMu.Unlock()

	c.mu.RLock()
	ts = c.status.Timestamp
	c.mu.RUnlock()
	if c.isStatusFreshLocked(ts) {
		return
	}
	c.collectFastLocked(context.Background(), false)
}

// Status returns the latest health snapshot.
func (c *Collector) Status() HealthStatus {
	c.ensureFresh()
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.status
}

// Torrents returns the current torrent list.
func (c *Collector) Torrents() []TorrentInfo {
	c.ensureFresh()
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]TorrentInfo, len(c.torrents))
	copy(out, c.torrents)
	return out
}

// SpeedHistory returns the speed history ring buffer.
func (c *Collector) SpeedHistory() []SpeedPoint {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]SpeedPoint, len(c.speedHistory))
	copy(out, c.speedHistory)
	return out
}

// ShieldEvents returns the recent AdaptiveShield event list.
func (c *Collector) ShieldEvents() []ShieldEvent {
	c.ensureFresh()
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]ShieldEvent, len(c.shieldEvents))
	copy(out, c.shieldEvents)
	return out
}

// TopologySeq returns the current torrent topology sequence number.
func (c *Collector) TopologySeq() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.topologySeq
}

// Snapshot atomically captures the latest full telemetry state along with topology sequence and shield cursor.
func (c *Collector) Snapshot() (status HealthStatus, torrents []TorrentInfo, speedHistory []SpeedPoint, shieldEvents []ShieldEvent, topoSeq uint64, shieldCursor ShieldCursor) {
	c.ensureFresh()
	c.mu.RLock()
	defer c.mu.RUnlock()

	status = c.status
	torrents = make([]TorrentInfo, len(c.torrents))
	copy(torrents, c.torrents)
	speedHistory = make([]SpeedPoint, len(c.speedHistory))
	copy(speedHistory, c.speedHistory)
	shieldEvents = make([]ShieldEvent, len(c.shieldEvents))
	copy(shieldEvents, c.shieldEvents)
	topoSeq = c.topologySeq
	for _, ev := range c.shieldEvents {
		if ev.Seq > shieldCursor.Seq {
			shieldCursor.Seq = ev.Seq
		}
		if ev.Time > shieldCursor.TimeMs {
			shieldCursor.TimeMs = ev.Time
		}
	}
	return status, torrents, speedHistory, shieldEvents, topoSeq, shieldCursor
}

// Tick returns a lightweight incremental telemetry update along with topology sequence and next shield cursor.
func (c *Collector) Tick(since ShieldCursor) (tick TickData, topoSeq uint64, nextCursor ShieldCursor) {
	c.ensureFresh()
	c.mu.RLock()
	defer c.mu.RUnlock()

	topoSeq = c.topologySeq
	tick.Health = c.status
	if len(c.speedHistory) > 0 {
		last := c.speedHistory[len(c.speedHistory)-1]
		tick.SpeedPoint = &SpeedPoint{Time: last.Time, Speed: last.Speed}
	}
	nextCursor = since
	for _, ev := range c.shieldEvents {
		if ev.Seq > 0 {
			if ev.Seq > nextCursor.Seq {
				nextCursor.Seq = ev.Seq
			}
			if ev.Time > nextCursor.TimeMs {
				nextCursor.TimeMs = ev.Time
			}
			if ev.Seq > since.Seq {
				tick.ShieldEvents = append(tick.ShieldEvents, ev)
			}
		} else {
			if ev.Time > nextCursor.TimeMs {
				nextCursor.TimeMs = ev.Time
			}
			if ev.Time > since.TimeMs {
				tick.ShieldEvents = append(tick.ShieldEvents, ev)
			}
		}
	}
	tick.Torrents = make([]TorrentTick, len(c.torrents))
	for i, t := range c.torrents {
		tt := TorrentTick{
			Hash:            t.Hash,
			SpeedMBs:        t.SpeedMBs,
			Peers:           t.Peers,
			Seeders:         t.Seeders,
			BytesRead:       t.BytesRead,
			IsPriority:      t.IsPriority,
			Status:          t.Status,
			ShieldMode:      t.ShieldMode,
			L1ActiveMB:      t.L1ActiveMB,
			L1RewindMB:      t.L1RewindMB,
			L1StaleMB:       t.L1StaleMB,
			L2FilledMB:      t.L2FilledMB,
			L2BudgetMB:      t.L2BudgetMB,
			L2Pieces:        t.L2Pieces,
			ThrottleEngaged: t.ThrottleEngaged,
			ThrottlePct:     t.ThrottlePct,
		}
		if len(t.SpeedHistory) > 0 {
			last := t.SpeedHistory[len(t.SpeedHistory)-1]
			tt.Point = &SpeedPoint{Time: last.Time, Speed: last.Speed}
		}
		tick.Torrents[i] = tt
	}
	return tick, topoSeq, nextCursor
}

func boolByte(v bool) byte {
	if v {
		return '1'
	}
	return '0'
}

func buildTopologySignature(torrents []TorrentInfo) string {
	if len(torrents) == 0 {
		return ""
	}
	sorted := make([]TorrentInfo, len(torrents))
	copy(sorted, torrents)
	sort.Slice(sorted, func(i, j int) bool {
		return strings.ToLower(sorted[i].Hash) < strings.ToLower(sorted[j].Hash)
	})
	var b strings.Builder
	for i := range sorted {
		t := &sorted[i]
		b.WriteString(strings.ToLower(t.Hash))
		b.WriteByte('\x00')
		b.WriteByte(boolByte(t.Status == "idle"))
		b.WriteByte('\x00')
		b.WriteString(t.Title)
		b.WriteByte('\x00')
		b.WriteString(t.CleanTitle)
		b.WriteByte('\x00')
		b.WriteString(t.Year)
		b.WriteByte('\x00')
		b.WriteString(t.Poster)
		b.WriteByte('\x00')
		b.WriteString(strconv.FormatInt(t.Size, 10))
		b.WriteByte('\x00')
		b.WriteByte(boolByte(t.Is4K))
		b.WriteByte(boolByte(t.Is1080p))
		b.WriteByte(boolByte(t.IsDV))
		b.WriteByte(boolByte(t.IsHDR))
		b.WriteByte('\x00')
		b.WriteString(t.Audio)
		b.WriteByte('\x00')
		b.WriteString(t.Channels)
		b.WriteByte('\n')
	}
	return b.String()
}

var (
	reShieldTSUnified = regexp.MustCompile(`^\[[^\]]+\]\s+(\d{2}/\d{2}/\d{2}-\d{2}:\d{2}:\d{2})`)
	reShieldTSLegacy  = regexp.MustCompile(`^(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2})`)
	reShieldStrict    = regexp.MustCompile(`\[AdaptiveShield\].*Force STRICT mode`)
	reShieldRestore   = regexp.MustCompile(`\[AdaptiveShield\].*Restoring FAST mode`)
	reShieldCorr      = regexp.MustCompile(`\[PieceCorruption\]|\[PeerBan\].*(?:evicting peer|smart banned peer)|\[PieceParole\].*failed \d+ hashes`)
)

// parseShieldEvents reads the last portion of strata.log and extracts
// AdaptiveShield events within the last shieldEventWindow.
func (c *Collector) parseShieldEvents() []ShieldEvent {
	if c.logsDir == "" {
		return nil
	}
	now := time.Now()
	cutoffMs := now.Add(-shieldEventWindow).UnixMilli()

	if !c.shieldParsedAt.IsZero() && now.Sub(c.shieldParsedAt) < shieldParseTTL {
		return pruneShieldEvents(c.shieldCached, cutoffMs)
	}

	logFile := filepath.Join(c.logsDir, "strata.log")
	st, err := os.Stat(logFile)
	if err != nil {
		c.shieldStat = nil
		c.shieldCached = nil
		c.shieldParsedAt = now
		return nil
	}
	if c.shieldStat != nil &&
		os.SameFile(c.shieldStat, st) &&
		c.shieldStat.Size() == st.Size() &&
		c.shieldStat.ModTime().Equal(st.ModTime()) {
		c.shieldParsedAt = now
		c.shieldCached = pruneShieldEvents(c.shieldCached, cutoffMs)
		return c.shieldCached
	}

	data := logtail.Read(logFile, 256*1024)
	if data == nil {
		c.shieldStat = nil
		c.shieldCached = nil
		c.shieldParsedAt = now
		return nil
	}
	cutoff := now.Add(-shieldEventWindow)
	var events []ShieldEvent
	for _, line := range strings.Split(string(data), "\n") {
		var t time.Time
		var err error
		if m := reShieldTSUnified.FindStringSubmatch(line); m != nil {
			t, err = time.ParseInLocation("02/01/06-15:04:05", m[1], time.Local)
		} else if m := reShieldTSLegacy.FindStringSubmatch(line); m != nil {
			t, err = time.ParseInLocation("2006/01/02 15:04:05", m[1], time.Local)
		} else {
			continue
		}
		if err != nil || t.Before(cutoff) {
			continue
		}
		ms := t.UnixMilli()
		switch {
		case reShieldStrict.MatchString(line):
			events = append(events, ShieldEvent{Type: "strict", Time: ms})
		case reShieldRestore.MatchString(line):
			events = append(events, ShieldEvent{Type: "restore", Time: ms})
		case reShieldCorr.MatchString(line):
			events = append(events, ShieldEvent{Type: "corruption", Time: ms})
		}
	}
	c.shieldStat = st
	c.shieldCached = events
	c.shieldParsedAt = now
	return events
}

func pruneShieldEvents(events []ShieldEvent, cutoffMs int64) []ShieldEvent {
	if len(events) == 0 {
		return nil
	}
	needFilter := false
	for _, ev := range events {
		if ev.Time < cutoffMs {
			needFilter = true
			break
		}
	}
	if !needFilter {
		return events
	}
	out := make([]ShieldEvent, 0, len(events))
	for _, ev := range events {
		if ev.Time >= cutoffMs {
			out = append(out, ev)
		}
	}
	return out
}

// SwarmURL returns the swarm API base URL.
func (c *Collector) SwarmURL() string {
	sc := c.getSwarmClient()
	if sc != nil && sc.BaseURL() != "" {
		return sc.BaseURL()
	}
	return "http://127.0.0.1/stream"
}

func (c *Collector) collect() {
	c.collectSlow()
	c.collectFast()
}

func readGoMemoryMB() (allocMB, sysMB float64) {
	samples := [2]metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/total:bytes"},
	}
	metrics.Read(samples[:])
	if samples[0].Value.Kind() == metrics.KindUint64 {
		allocMB = float64(samples[0].Value.Uint64()) / 1024 / 1024
	}
	if samples[1].Value.Kind() == metrics.KindUint64 {
		sysMB = float64(samples[1].Value.Uint64()) / 1024 / 1024
	}
	return allocMB, sysMB
}

func (c *Collector) collectIdleSpeedSample(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	sc := c.getSwarmClient()
	if sc == nil {
		return
	}
	tctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	raw, err := sc.GetActiveTorrents(tctx)
	cancel()
	if err != nil {
		return
	}
	if len(raw) == 0 {
		c.mu.Lock()
		if len(c.perHashSpeed) > 0 {
			clear(c.perHashSpeed)
		}
		c.mu.Unlock()
		return
	}

	nowMs := time.Now().UnixMilli()
	var totalMbps float64
	for _, r := range raw {
		totalMbps += (r.DownloadSpeed / 1024 / 1024) * 8
	}

	c.mu.Lock()
	c.speedHistory = append(c.speedHistory, SpeedPoint{Time: nowMs, Speed: totalMbps})
	if len(c.speedHistory) > speedHistorySize {
		c.speedHistory = c.speedHistory[len(c.speedHistory)-speedHistorySize:]
	}
	if c.perHashSpeed == nil {
		c.perHashSpeed = make(map[string][]SpeedPoint)
	}
	activeHashes := make(map[string]struct{}, len(raw))
	for _, r := range raw {
		h := strings.ToLower(r.Hash)
		if h == "" {
			continue
		}
		speedMB := r.DownloadSpeed / 1024 / 1024
		if !(r.ActivePeers > 0 || r.IsPriority || speedMB > 0.01) {
			continue
		}
		activeHashes[h] = struct{}{}
		hist := append(c.perHashSpeed[h], SpeedPoint{
			Time:  nowMs,
			Speed: speedMB * 8,
		})
		if len(hist) > speedHistorySize {
			hist = hist[len(hist)-speedHistorySize:]
		}
		c.perHashSpeed[h] = hist
	}
	for h := range c.perHashSpeed {
		if _, ok := activeHashes[h]; !ok {
			delete(c.perHashSpeed, h)
		}
	}
	c.mu.Unlock()
}

func (c *Collector) collectSlow() {
	c.collectSlowCtx(context.Background())
}

func (c *Collector) collectSlowCtx(ctx context.Context) {
	c.slowRunMu.Lock()
	defer c.slowRunMu.Unlock()
	c.collectSlowLocked(ctx)
}

func (c *Collector) collectSlowIfStale(ctx context.Context, maxAge time.Duration) {
	c.slowMu.RLock()
	fresh := c.slowReady && time.Since(c.slowAt) < maxAge
	c.slowMu.RUnlock()
	if fresh {
		return
	}

	c.slowRunMu.Lock()
	defer c.slowRunMu.Unlock()

	c.slowMu.RLock()
	fresh = c.slowReady && time.Since(c.slowAt) < maxAge
	c.slowMu.RUnlock()
	if fresh {
		return
	}
	c.collectSlowLocked(ctx)
}

func (c *Collector) collectSlowLocked(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	cpu := c.readCPU()
	ramPct, ramUsedGB, ramTotGB := readRAM()
	memAllocMB, memSysMB := readGoMemoryMB()

	diskPath := c.sourcePath
	if diskPath == "" {
		diskPath = c.fusePath
	}
	if diskPath == "" {
		diskPath = "."
	}
	if _, err := os.Stat(diskPath); err != nil {
		diskPath = "/"
	}
	diskPct, diskFreeGB, diskTotGB := diskUsage(diskPath)

	fuseSt := c.checkFUSE()
	msList := c.checkMediaServersCtx(ctx)
	sessionMap := c.fetchMediaSessions(ctx)

	totalTorr := 0
	if sc := c.getSwarmClient(); sc != nil && ctx.Err() == nil {
		tctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if list, err := sc.ListTorrents(tctx); err == nil && len(list) > 0 {
			totalTorr = len(list)
		}
		cancel()
	}

	if ctx.Err() != nil {
		return
	}

	c.slowMu.Lock()
	c.slowCPU = cpu
	c.slowRAMPct = ramPct
	c.slowRAMUsedGB = ramUsedGB
	c.slowRAMTotGB = ramTotGB
	c.slowMemAllocMB = memAllocMB
	c.slowMemSysMB = memSysMB
	c.slowDiskPct = diskPct
	c.slowDiskFree = diskFreeGB
	c.slowDiskTot = diskTotGB
	c.slowFUSE = fuseSt
	c.slowMS = msList
	c.slowSessions = sessionMap
	c.slowTotalTorr = totalTorr
	c.slowReady = true
	c.slowAt = time.Now()
	c.slowMu.Unlock()
}

func (c *Collector) collectFast() int {
	return c.collectFastCtx(context.Background(), true)
}

func (c *Collector) collectFastCtx(ctx context.Context, notify bool) int {
	c.fastRunMu.Lock()
	defer c.fastRunMu.Unlock()
	return c.collectFastLocked(ctx, notify)
}

func (c *Collector) collectFastLocked(ctx context.Context, notify bool) int {
	c.collectSlowIfStale(ctx, 5*time.Second)
	if ctx.Err() != nil {
		return 0
	}

	c.slowMu.RLock()
	cpu := c.slowCPU
	ramPct := c.slowRAMPct
	ramUsedGB := c.slowRAMUsedGB
	ramTotGB := c.slowRAMTotGB
	memAllocMB := c.slowMemAllocMB
	memSysMB := c.slowMemSysMB
	diskPct := c.slowDiskPct
	diskFreeGB := c.slowDiskFree
	diskTotGB := c.slowDiskTot
	fuseSt := c.slowFUSE
	msList := make([]MediaServerStatus, len(c.slowMS))
	copy(msList, c.slowMS)
	cachedSessions := c.slowSessions
	slowTotalTorr := c.slowTotalTorr
	c.slowMu.RUnlock()

	s := HealthStatus{
		Uptime:        time.Since(c.start).Round(time.Second).String(),
		GoRoutines:    runtime.NumGoroutine(),
		MemAllocMB:    memAllocMB,
		MemSysMB:      memSysMB,
		CPU:           cpu,
		RAMPct:        ramPct,
		RAMUsedGB:     ramUsedGB,
		RAMTotalGB:    ramTotGB,
		DiskUsedPct:   diskPct,
		DiskFreeGB:    diskFreeGB,
		DiskTotalGB:   diskTotGB,
		FUSE:          fuseSt,
		MediaServers:  msList,
		FuseMountPath: c.fusePath,
		SourcePath:    c.sourcePath,
	}

	sc := c.getSwarmClient()
	if sc != nil {
		s.Swarm = ServiceStatus{OK: true, Message: "embedded"}
	} else {
		s.Swarm = ServiceStatus{OK: false, Message: "not configured"}
	}

	// Torrents from swarm engine + enrich with cached media server sessions and badges
	torrents := c.fetchTorrentsCtx(ctx)
	if ctx.Err() != nil {
		return 0
	}
	c.enrichTorrentsWithSessions(torrents, cachedSessions)
	var totalPeers, totalSeeders, activeCount int
	var totalSpeedMB float64
	for _, t := range torrents {
		totalPeers += t.Peers
		totalSeeders += t.Seeders
		totalSpeedMB += t.SpeedMBs
		if t.Status != "idle" {
			activeCount++
		}
	}
	s.TotalTorrents = len(torrents)
	if len(torrents) > 0 && activeCount > 0 && slowTotalTorr > 0 {
		s.TotalTorrents = slowTotalTorr
	}
	s.ActiveCount = activeCount
	s.TotalPeers = totalPeers
	s.TotalSeeders = totalSeeders
	s.DownloadMbps = totalSpeedMB * 8

	var shieldEvts []ShieldEvent
	var perHash map[string]HashBufferStats
	if c.runtime != nil {
		snap := c.runtime.RuntimeSnapshot(activeCount > 0)
		applyRuntimeSnapshot(&s, snap)
		shieldEvts = snap.ShieldEvents
		perHash = snap.PerHash
	} else {
		// Fallback to HTTP /metrics, /metrics/profiling, and logtail when RuntimeProvider is nil.
		c.fetchFUSEBufferCtx(ctx, &s)
		if activeCount > 0 {
			c.fetchCacheHitRate(ctx, &s)
		}
		shieldEvts = c.parseShieldEvents()
	}

	if ctx.Err() != nil {
		return 0
	}

	var eventsByHash map[string][]ShieldEvent
	if len(shieldEvts) > 0 {
		eventsByHash = make(map[string][]ShieldEvent)
		for _, ev := range shieldEvts {
			eh := strings.ToLower(ev.Hash)
			if eh == "" {
				continue
			}
			eventsByHash[eh] = append(eventsByHash[eh], ev)
		}
	}

	for i := range torrents {
		h := strings.ToLower(torrents[i].Hash)
		if hb, ok := perHash[h]; ok {
			torrents[i].L1ActiveMB = float64(hb.L1ActiveBytes) / 1024 / 1024
			torrents[i].L1RewindMB = float64(hb.L1RewindBytes) / 1024 / 1024
			torrents[i].L1StaleMB = float64(hb.L1StaleBytes) / 1024 / 1024
			torrents[i].ThrottleEngaged = hb.ThrottleEngaged
			torrents[i].ThrottlePct = hb.ThrottlePct
		}
		if evs := eventsByHash[h]; len(evs) > 0 {
			copied := make([]ShieldEvent, len(evs))
			copy(copied, evs)
			torrents[i].ShieldEvents = copied
		}
	}

	nowMs := time.Now().UnixMilli()
	point := SpeedPoint{Time: nowMs, Speed: s.DownloadMbps}

	s.Timestamp = time.Now()
	c.mu.Lock()
	c.status = s
	c.speedHistory = append(c.speedHistory, point)
	if len(c.speedHistory) > speedHistorySize {
		c.speedHistory = c.speedHistory[len(c.speedHistory)-speedHistorySize:]
	}
	if c.perHashSpeed == nil {
		c.perHashSpeed = make(map[string][]SpeedPoint)
	}
	activeHashes := make(map[string]struct{}, len(torrents))
	for i := range torrents {
		h := strings.ToLower(torrents[i].Hash)
		if h == "" {
			continue
		}
		activeHashes[h] = struct{}{}
		hist := append(c.perHashSpeed[h], SpeedPoint{
			Time:  nowMs,
			Speed: torrents[i].SpeedMBs * 8,
		})
		if len(hist) > speedHistorySize {
			hist = hist[len(hist)-speedHistorySize:]
		}
		c.perHashSpeed[h] = hist
		copied := make([]SpeedPoint, len(hist))
		copy(copied, hist)
		torrents[i].SpeedHistory = copied
	}
	for h := range c.perHashSpeed {
		if _, ok := activeHashes[h]; !ok {
			delete(c.perHashSpeed, h)
		}
	}
	c.torrents = torrents
	c.shieldEvents = shieldEvts
	sig := buildTopologySignature(torrents)
	if c.topologySeq == 0 || sig != c.lastMetaSig {
		c.topologySeq++
		c.lastMetaSig = sig
	}
	c.mu.Unlock()
	if notify {
		c.notifySubs()
	}
	return activeCount
}

func applyRuntimeSnapshot(s *HealthStatus, snap RuntimeSnapshot) {
	s.BannedPeers = snap.BannedPeers
	s.IPBlocklistRejections = snap.IPBlocklistRejections
	s.IPBlocklistIPs = snap.IPBlocklistIPs

	if snap.ReadAheadBudget > 0 {
		budget := float64(snap.ReadAheadBudget)
		active := float64(snap.ReadAheadActiveBytes)
		stale := float64(snap.ReadAheadStaleBytes)
		s.FUSEBudgetMB = budget / 1024 / 1024
		s.FUSEActiveMB = active / 1024 / 1024
		s.FUSEStaleMB = stale / 1024 / 1024
		s.FUSEActivePct = active / budget * 100
		s.FUSEStalePct = stale / budget * 100
	}

	s.USMATotalBudgetMB = float64(snap.USMATotalBudgetMB)
	s.USMAFuseBudgetMB = float64(snap.USMAFuseBudgetMB)
	s.USMASwarmBudgetMB = float64(snap.USMASwarmBudgetMB)
	s.USMARewindGuardMB = float64(snap.USMARewindGuardMB)
	s.USMAPumpLeadLimitMB = float64(snap.USMAPumpLeadLimitMB)
	s.USMASwarmReserveMB = float64(snap.USMASwarmReserveMB)
	s.USMARewindProtectionPct = snap.USMARewindProtectionPct

	swarmCap := float64(snap.SwarmCacheCapacityBytes)
	swarmFilled := float64(snap.SwarmCacheFilledBytes)
	s.SwarmPiecesCount = snap.SwarmCachePiecesCount
	if swarmCap > 0 {
		s.SwarmBudgetMB = swarmCap / 1024 / 1024
		s.SwarmFilledMB = swarmFilled / 1024 / 1024
		s.SwarmFilledPct = (swarmFilled / swarmCap) * 100
		if s.SwarmFilledPct > 100 {
			s.SwarmFilledPct = 100
		}
	} else if s.USMASwarmBudgetMB > 0 {
		s.SwarmBudgetMB = s.USMASwarmBudgetMB
		s.SwarmFilledMB = swarmFilled / 1024 / 1024
		s.SwarmFilledPct = (s.SwarmFilledMB / s.SwarmBudgetMB) * 100
	}

	s.PumpThrottleEngaged = snap.PumpThrottleEngaged
	s.PumpThrottlePct = snap.PumpThrottlePct
	if snap.CacheHitRatePct != nil {
		rate := *snap.CacheHitRatePct
		s.CacheHitRatePct = &rate
	}
}

func (c *Collector) fetchTorrents() []TorrentInfo {
	return c.fetchTorrentsCtx(context.Background())
}

func (c *Collector) fetchTorrentsCtx(ctx context.Context) []TorrentInfo {
	sc := c.getSwarmClient()
	if sc == nil || ctx.Err() != nil {
		return nil
	}
	tctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	raw, err := sc.GetActiveTorrents(tctx)
	if err != nil {
		return nil
	}

	out := make([]TorrentInfo, 0, len(raw))
	for _, r := range raw {
		speedMB := r.DownloadSpeed / 1024 / 1024
		// A torrent is "active" if it has peers, priority flag, or download speed
		isActive := r.ActivePeers > 0 || r.IsPriority || speedMB > 0.01
		status := "idle"
		if isActive {
			if speedMB > 0.01 {
				status = "downloading"
			} else {
				status = "streaming"
			}
		}
		shieldMode := "strict"
		if r.IsResponsive {
			shieldMode = "fast"
		}
		out = append(out, TorrentInfo{
			Hash:       r.Hash,
			Title:      r.Title,
			SpeedMBs:   speedMB,
			Peers:      r.ActivePeers,
			Seeders:    r.ConnectedSeeders,
			Size:       r.TorrentSize,
			BytesRead:  c.observeBytesRead(r.Hash, r.BytesRead),
			IsPriority: r.IsPriority,
			Status:     status,
			ShieldMode: shieldMode,
			L2FilledMB: float64(r.L2FilledBytes) / 1024 / 1024,
			L2BudgetMB: float64(r.L2CapacityBytes) / 1024 / 1024,
			L2Pieces:   r.L2PiecesCount,
		})
	}

	if len(out) == 0 && tctx.Err() == nil {
		list, listErr := sc.ListTorrents(tctx)
		if listErr == nil && len(list) > 0 {
			for _, r := range list {
				status := "idle"
				if r.ActivePeers > 0 {
					status = "streaming"
				}
				out = append(out, TorrentInfo{
					Hash:      r.Hash,
					Title:     r.Title,
					SpeedMBs:  0,
					Peers:     r.ActivePeers,
					Seeders:   0,
					Size:      r.Length,
					BytesRead: c.knownBytesRead(r.Hash),
					// The list response carries no priority flag, and strata
					// does not mark torrents as priority: the flag is not
					// known here, so it is not claimed.
					IsPriority: false,
					Status:     status,
					ShieldMode: "fast",
				})
			}
		}
	}
	return out
}

func (c *Collector) fetchFUSEBuffer(s *HealthStatus) {
	c.fetchFUSEBufferCtx(context.Background(), s)
}

func (c *Collector) fetchFUSEBufferCtx(ctx context.Context, s *HealthStatus) {
	if c.metricsURL == "" || ctx.Err() != nil {
		return
	}
	tctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(tctx, http.MethodGet, c.metricsURL, nil)
	if err != nil {
		return
	}
	resp, err := catalog.Do(tctx, c.httpClient, req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)

	var m map[string]interface{}
	if err := json.Unmarshal(data, &m); err != nil {
		return
	}

	active := jsonFloat(m, "read_ahead_active_bytes")
	stale := jsonFloat(m, "read_ahead_stale_bytes")
	budget := jsonFloat(m, "read_ahead_budget")

	s.BannedPeers = int(jsonFloat(m, "banned_peers"))
	s.IPBlocklistRejections = int(jsonFloat(m, "ip_blocklist_rejections"))
	s.IPBlocklistIPs = int(jsonFloat(m, "ip_blocklist_ips"))

	if budget > 0 {
		s.FUSEBudgetMB = budget / 1024 / 1024
		s.FUSEActiveMB = active / 1024 / 1024
		s.FUSEStaleMB = stale / 1024 / 1024
		s.FUSEActivePct = active / budget * 100
		s.FUSEStalePct = stale / budget * 100
	}

	s.USMATotalBudgetMB = jsonFloat(m, "usma_total_budget_mb")
	s.USMAFuseBudgetMB = jsonFloat(m, "usma_fuse_budget_mb")
	s.USMASwarmBudgetMB = jsonFloat(m, "usma_swarm_budget_mb")
	s.USMARewindGuardMB = jsonFloat(m, "usma_rewind_guard_mb")
	s.USMAPumpLeadLimitMB = jsonFloat(m, "usma_pump_lead_limit_mb")
	s.USMASwarmReserveMB = jsonFloat(m, "usma_swarm_reserve_mb")
	s.USMARewindProtectionPct = int(jsonFloat(m, "usma_rewind_protection_pct"))

	swarmCap := jsonFloat(m, "swarm_cache_capacity_bytes")
	swarmFilled := jsonFloat(m, "swarm_cache_filled_bytes")
	s.SwarmPiecesCount = int(jsonFloat(m, "swarm_cache_pieces_count"))
	if swarmCap > 0 {
		s.SwarmBudgetMB = swarmCap / 1024 / 1024
		s.SwarmFilledMB = swarmFilled / 1024 / 1024
		s.SwarmFilledPct = (swarmFilled / swarmCap) * 100
		if s.SwarmFilledPct > 100 {
			s.SwarmFilledPct = 100
		}
	} else if s.USMASwarmBudgetMB > 0 {
		s.SwarmBudgetMB = s.USMASwarmBudgetMB
		s.SwarmFilledMB = swarmFilled / 1024 / 1024
		s.SwarmFilledPct = (s.SwarmFilledMB / s.SwarmBudgetMB) * 100
	}

	if eng, ok := m["pump_throttle_engaged"].(bool); ok {
		s.PumpThrottleEngaged = eng
	}
	s.PumpThrottlePct = int(jsonFloat(m, "pump_last_throttle_pct"))
}

func (c *Collector) fetchCacheHitRate(ctx context.Context, s *HealthStatus) {
	if c.profilingURL == "" || ctx.Err() != nil {
		return
	}
	tctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(tctx, http.MethodGet, c.profilingURL, nil)
	if err != nil {
		return
	}
	resp, err := catalog.Do(tctx, c.httpClient, req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)

	var m map[string]interface{}
	if err := json.Unmarshal(data, &m); err != nil {
		return
	}
	rate := jsonFloat(m, "cache_hit_rate_pct")
	s.CacheHitRatePct = &rate
}

func jsonFloat(m map[string]interface{}, key string) float64 {
	if v, ok := m[key].(float64); ok {
		return v
	}
	return 0
}

func (c *Collector) readCPU() float64 {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0
	}
	lines := strings.SplitN(string(data), "\n", 2)
	if len(lines) == 0 {
		return 0
	}
	fields := strings.Fields(lines[0])
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0
	}
	var total, idle uint64
	for i := 1; i < len(fields); i++ {
		v, _ := strconv.ParseUint(fields[i], 10, 64)
		total += v
		if i == 4 {
			idle = v
		}
	}
	var pct float64
	if c.prevCPUTotal > 0 {
		td := total - c.prevCPUTotal
		id := idle - c.prevCPUIdle
		if td > 0 {
			pct = float64(td-id) / float64(td) * 100
		}
	}
	c.prevCPUIdle = idle
	c.prevCPUTotal = total
	return pct
}

func readRAM() (pct, usedGB, totalGB float64) {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return
	}
	var memTotal, memAvail uint64
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		v, _ := strconv.ParseUint(f[1], 10, 64)
		switch f[0] {
		case "MemTotal:":
			memTotal = v
		case "MemAvailable:":
			memAvail = v
		}
	}
	if memTotal > 0 {
		totalGB = float64(memTotal) / 1024 / 1024
		usedGB = float64(memTotal-memAvail) / 1024 / 1024
		pct = usedGB / totalGB * 100
		return
	}
	if runtime.GOOS == "darwin" {
		if out, err := exec.Command("sysctl", "-n", "hw.memsize").Output(); err == nil {
			if totalBytes, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64); err == nil && totalBytes > 0 {
				totalGB = float64(totalBytes) / 1024 / 1024 / 1024
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				usedGB = float64(m.Sys) / 1024 / 1024 / 1024
				pct = usedGB / totalGB * 100
				return
			}
		}
	}
	return
}

func (c *Collector) checkFUSE() ServiceStatus {
	if c.fusePath == "" {
		return ServiceStatus{OK: false, Message: "not configured"}
	}
	start := time.Now()
	// Verify FUSE mount is accessible
	if _, err := os.Stat(c.fusePath); err != nil {
		return ServiceStatus{OK: false, Latency: int(time.Since(start).Milliseconds()), Message: err.Error()}
	}
	// Count .mkv files from physical_source_path (same as Python health-monitor):
	//   movies/   → flat glob  *.mkv
	//   tv/       → recursive  **/*.mkv
	// Cached every 4h to avoid hammering disk on every dashboard refresh.
	if time.Since(c.fuseFileCountTime) > fuseFileCountTTL || c.fuseFileCountTime.IsZero() {
		base := c.sourcePath
		if base == "" {
			base = c.fusePath
		}
		count := 0
		// movies/ — flat (Python: Path(MOVIES_DIR).glob("*.mkv"))
		moviesDir := filepath.Join(base, "movies")
		if entries, err := os.ReadDir(moviesDir); err == nil {
			for _, e := range entries {
				if !e.IsDir() && strings.HasSuffix(strings.ToLower(e.Name()), ".mkv") {
					count++
				}
			}
		}
		// tv/ — recursive (Python: Path(TV_DIR).rglob("*.mkv"))
		tvDir := filepath.Join(base, "tv")
		if _, err := os.Stat(tvDir); err == nil {
			_ = filepath.WalkDir(tvDir, func(_ string, d os.DirEntry, err error) error {
				if err == nil && !d.IsDir() && strings.HasSuffix(strings.ToLower(d.Name()), ".mkv") {
					count++
				}
				return nil
			})
		}
		c.fuseFileCount = count
		c.fuseFileCountTime = time.Now()
	}
	latency := int(time.Since(start).Milliseconds())
	return ServiceStatus{OK: true, Latency: latency, Message: fmt.Sprintf("%d files", c.fuseFileCount)}
}

func diskUsage(path string) (usedPct, freeGB, totalGB float64) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return
	}
	total := stat.Blocks * uint64(stat.Bsize)
	free := stat.Bavail * uint64(stat.Bsize)
	used := total - free
	if total > 0 {
		usedPct = float64(used) / float64(total) * 100
	}
	freeGB = float64(free) / 1024 / 1024 / 1024
	totalGB = float64(total) / 1024 / 1024 / 1024
	return
}

// --- Torrent enrichment: Plex sessions, badges, clean title ---

var (
	reSitePrefix  = regexp.MustCompile(`^(?:www\.\S+\s*[-–]\s*)+`)
	reCJKBrackets = regexp.MustCompile(`【[^】]*】`)
	reBrackets    = regexp.MustCompile(`\[[^\]]*\]`)
	reGroupTag    = regexp.MustCompile(`-[A-Za-z0-9]+$`)
	reBadge4K     = regexp.MustCompile(`(?i)2160p|4[kK]|uhd`)
	reBadgeDV     = regexp.MustCompile(`(?i)(?:^|[._\s-])dv(?:$|[._\s-])|dovi|dolby.?vision`)
	reBadgeHDR    = regexp.MustCompile(`(?i)hdr10\+?|(?:^|[._\s])hdr(?:$|[._\s])`)
	reBadge1080   = regexp.MustCompile(`(?i)1080p`)
	reBadgeAtmos  = regexp.MustCompile(`(?i)atmos`)
	reBadgeTrueHD = regexp.MustCompile(`(?i)truehd`)
	reBadgeDTSHD  = regexp.MustCompile(`(?i)dts[- ]?hd|dts[- ]?ma`)
	reBadgeDTS    = regexp.MustCompile(`(?i)\bdts\b`)
	reBadgeDDP    = regexp.MustCompile(`(?i)ddp|dd\+|eac3`)
	reBadgeDD51   = regexp.MustCompile(`(?i)dd5|ac3`)
	reBadge71     = regexp.MustCompile(`7\.1`)
	reBadge51     = regexp.MustCompile(`5\.1`)
	reBadge20     = regexp.MustCompile(`2\.0`)
	reQualityTail = regexp.MustCompile(`(?i)[.\s](2160p|1080p|720p|4k|uhd|hdr|dv|dovi|web|bluray|remux)\b.*`)
)

func (c *Collector) parseTitleMeta(title string) titleMeta {
	c.titleMetaMu.Lock()
	if meta, ok := c.titleMeta[title]; ok {
		c.titleMetaMu.Unlock()
		return meta
	}
	c.titleMetaMu.Unlock()

	tl := strings.ToLower(title)
	meta := titleMeta{
		cleanTitle: cleanTorrentTitle(title),
		is4K:       reBadge4K.MatchString(tl),
		isDV:       reBadgeDV.MatchString(tl),
	}
	meta.is1080p = reBadge1080.MatchString(tl) && !meta.is4K
	meta.isHDR = reBadgeHDR.MatchString(tl) && !meta.isDV

	switch {
	case reBadgeAtmos.MatchString(tl):
		meta.audio = "ATMOS"
	case reBadgeTrueHD.MatchString(tl):
		meta.audio = "TrueHD"
	case reBadgeDTSHD.MatchString(tl):
		meta.audio = "DTS-HD"
	case reBadgeDTS.MatchString(tl):
		meta.audio = "DTS"
	case reBadgeDDP.MatchString(tl):
		meta.audio = "DD+"
	case reBadgeDD51.MatchString(tl):
		meta.audio = "DD5.1"
	}

	switch {
	case reBadge71.MatchString(tl):
		meta.channels = "7.1"
	case reBadge51.MatchString(tl):
		meta.channels = "5.1"
	case reBadge20.MatchString(tl):
		meta.channels = "2.0"
	}

	c.titleMetaMu.Lock()
	if c.titleMeta == nil {
		c.titleMeta = make(map[string]titleMeta)
	} else if len(c.titleMeta) >= maxTitleMetaCache {
		clear(c.titleMeta)
	}
	c.titleMeta[title] = meta
	c.titleMetaMu.Unlock()

	return meta
}

func (c *Collector) fetchMediaSessions(ctx context.Context) map[string]mediaserver.MediaSession {
	var sessionMap map[string]mediaserver.MediaSession
	if ctx.Err() != nil {
		return nil
	}
	ms := c.getMediaServer()
	if ms != nil {
		tctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		sessions, err := ms.GetSessions(tctx)
		cancel()
		if err == nil && len(sessions) > 0 {
			sessionMap = make(map[string]mediaserver.MediaSession, len(sessions))
			for _, s := range sessions {
				sessionMap[strings.ToLower(s.Hash)] = s
			}
		}
	}
	return sessionMap
}

func (c *Collector) enrichTorrents(torrents []TorrentInfo) {
	if len(torrents) == 0 {
		return
	}
	c.enrichTorrentsWithSessions(torrents, c.fetchMediaSessions(context.Background()))
}

func (c *Collector) enrichTorrentsWithSessions(torrents []TorrentInfo, sessionMap map[string]mediaserver.MediaSession) {
	if len(torrents) == 0 {
		return
	}

	for i := range torrents {
		t := &torrents[i]
		meta := c.parseTitleMeta(t.Title)
		t.Is4K = meta.is4K
		t.Is1080p = meta.is1080p
		t.IsDV = meta.isDV
		t.IsHDR = meta.isHDR
		t.Audio = meta.audio
		t.Channels = meta.channels
		t.CleanTitle = meta.cleanTitle

		// Try media server session match: movie filenames use hash[len-8:], TV filenames use hash[:8].
		// Try both to cover all cases.
		if len(sessionMap) > 0 && len(t.Hash) >= 8 {
			h := strings.ToLower(t.Hash)
			sess, ok := sessionMap[h[len(h)-8:]]
			if !ok {
				sess, ok = sessionMap[h[:8]]
			}
			if ok {
				if sess.Title != "" {
					t.CleanTitle = sess.Title
				}
				t.Year = sess.Year
				t.Poster = sess.Poster
				// Override quality badges with authoritative media server info
				if sess.VideoResolution != "" {
					res := sess.VideoResolution
					t.Is4K = res == "4k" || res == "2160"
					t.Is1080p = res == "1080" && !t.Is4K
				}
				if sess.AudioCodec != "" {
					switch {
					case strings.Contains(sess.AudioCodec, "truehd"):
						if t.Audio == "" {
							t.Audio = "TrueHD"
						}
					case sess.AudioCodec == "eac3":
						t.Audio = "DD+"
					case strings.Contains(sess.AudioCodec, "dca"):
						t.Audio = "DTS"
					case sess.AudioCodec == "ac3":
						t.Audio = "DD5.1"
					}
				}
				if sess.AudioChannels > 0 && t.Channels == "" {
					switch sess.AudioChannels {
					case 8:
						t.Channels = "7.1"
					case 6:
						t.Channels = "5.1"
					case 2:
						t.Channels = "2.0"
					}
				}
			}
		}
	}
}

var (
	reVideoExt = regexp.MustCompile(`(?i)\.(mkv|mp4|avi|mov|ts|m2ts)$`)
	reHexHash8 = regexp.MustCompile(`(?i)[_.\s][a-f0-9]{8}$`)
)

func cleanTorrentTitle(raw string) string {
	s := raw
	// Strip video file extension (.mkv, .mp4, …) before any other processing
	s = reVideoExt.ReplaceAllString(s, "")
	// Remove 8-char hex hash suffix (e.g. _dfcbca0b or .dfcbca0b)
	s = reHexHash8.ReplaceAllString(s, "")
	// Remove CJK bracket blocks: 【...】
	s = reCJKBrackets.ReplaceAllString(s, "")
	// Remove square bracket blocks: [...]
	s = reBrackets.ReplaceAllString(s, "")
	// Remove site prefix: "www.xxx.org - "
	s = reSitePrefix.ReplaceAllString(s, "")
	// Remove quality tags and everything after
	s = reQualityTail.ReplaceAllString(s, "")
	// Remove group tag at end: -ETHEL
	s = reGroupTag.ReplaceAllString(s, "")
	// Replace dots with spaces
	s = strings.ReplaceAll(s, ".", " ")
	s = strings.ReplaceAll(s, "_", " ")
	// Remove CJK characters (keep Latin + digits + basic punctuation)
	cleaned := make([]rune, 0, len(s))
	for _, r := range s {
		if r < 0x2E80 || r > 0x9FFF { // skip CJK ranges
			cleaned = append(cleaned, r)
		}
	}
	s = strings.TrimSpace(string(cleaned))
	// Collapse multiple spaces
	for strings.Contains(s, "  ") {
		s = strings.ReplaceAll(s, "  ", " ")
	}
	return s
}

// Media server discovery cadence. The collector ticks every 2s; broadcasting
// that often would be noise, so replies are reused for discoveryTTL.
const (
	discoveryTTL        = 60 * time.Second
	discoveryWait       = 1500 * time.Millisecond
	mediaServerCheckTTL = 10 * time.Second
)

// checkMediaServers reports every Plex or Jellyfin instance it can see: the
// configured one first, then whatever answers a LAN broadcast. Returns an empty
// slice when nothing is found, which the dashboard renders as "not active".
func (c *Collector) checkMediaServers() []MediaServerStatus {
	return c.checkMediaServersCtx(context.Background())
}

func (c *Collector) checkMediaServersCtx(ctx context.Context) []MediaServerStatus {
	if ctx.Err() != nil {
		return nil
	}
	var out []MediaServerStatus
	configured := ""

	ms := c.getMediaServer()
	if ms != nil && ms.URL() != "" {
		st := c.checkConfiguredServer(ctx, ms)
		if st.OK || ms.Token() != "" {
			configured = hostOf(ms.URL())
			out = append(out, st)
		}
	}

	for _, d := range c.discoverCached(ctx) {
		if hostOf(d.Address) == configured {
			continue // already reported, with a real reachability check
		}
		out = append(out, MediaServerStatus{
			Product: d.Product,
			Name:    d.Name,
			OK:      true,
			Message: "found on LAN",
		})
	}
	return out
}

// checkConfiguredServer probes the configured media server client.
func (c *Collector) checkConfiguredServer(ctx context.Context, ms mediaserver.Client) MediaServerStatus {
	key := ms.URL() + "\x00" + ms.Token()
	c.msMu.Lock()
	if c.msStatusKey == key && !c.msStatusAt.IsZero() && time.Since(c.msStatusAt) < mediaServerCheckTTL {
		cached := c.msStatus
		c.msMu.Unlock()
		return cached
	}
	c.msMu.Unlock()

	if ctx.Err() != nil {
		return MediaServerStatus{}
	}

	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	st, err := ms.GetStatus(tctx)
	if ctx.Err() != nil {
		return MediaServerStatus{}
	}
	var res MediaServerStatus
	if err != nil || !st.OK {
		msg := "unreachable"
		if st.Message != "" {
			msg = st.Message
		}
		prod := "Media Server"
		if st.Product != "" && st.Product != "none" {
			prod = st.Product
		}
		res = MediaServerStatus{Product: prod, OK: false, Message: msg}
	} else {
		res = MediaServerStatus{
			Product: st.Product,
			Name:    st.Name,
			OK:      st.OK,
			Latency: st.Latency,
			Message: st.Message,
		}
	}

	c.msMu.Lock()
	c.msStatus = res
	c.msStatusKey = key
	c.msStatusAt = time.Now()
	c.msMu.Unlock()
	return res
}

// discoverCached broadcasts at most once per discoveryTTL and reuses the result.
func (c *Collector) discoverCached(ctx context.Context) []mediaserver.Discovered {
	c.msMu.Lock()
	defer c.msMu.Unlock()

	if !c.msFoundAt.IsZero() && time.Since(c.msFoundAt) < discoveryTTL {
		return c.msFound
	}
	if ctx.Err() != nil {
		return c.msFound
	}
	c.msFound = mediaserver.Discover(ctx, discoveryWait)
	if ctx.Err() == nil {
		c.msFoundAt = time.Now()
	}
	return c.msFound
}

// hostOf extracts host:port from a base URL, for comparing a configured server
// against a discovered one.
func hostOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return rawURL
	}
	return u.Host
}
