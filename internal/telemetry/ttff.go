package telemetry

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"strata/pkg/logging"
)

// Source identifies which Read() path served the data. Used as histogram key.
type Source uint8

const (
	SrcWarmupHead Source = iota
	SrcWarmupTail
	SrcRACacheHit
	SrcFetchBlock
)

func (s Source) String() string {
	switch s {
	case SrcWarmupHead:
		return "warmup_head"
	case SrcWarmupTail:
		return "warmup_tail"
	case SrcRACacheHit:
		return "racache_hit"
	case SrcFetchBlock:
		return "fetch_block"
	}
	return "unknown"
}

// Fixed logarithmic bucket upper bounds, milliseconds.
var ttffBucketsMS = [...]int64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 3000, 10000}

// Histogram is a fixed-bucket latency histogram with zero allocations.
type Histogram struct {
	buckets [len(ttffBucketsMS) + 1]atomic.Int64
	total   atomic.Int64
	sumMS   atomic.Int64
	maxMS   atomic.Int64
}

func (h *Histogram) Add(d time.Duration) {
	if h == nil {
		return
	}
	ms := d.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	idx := 0
	for idx < len(ttffBucketsMS) && ms > ttffBucketsMS[idx] {
		idx++
	}
	h.buckets[idx].Add(1)
	h.total.Add(1)
	h.sumMS.Add(ms)
	for {
		cur := h.maxMS.Load()
		if ms <= cur || h.maxMS.CompareAndSwap(cur, ms) {
			break
		}
	}
}

func (h *Histogram) Count() int64 {
	if h == nil {
		return 0
	}
	return h.total.Load()
}

func (h *Histogram) Avg() float64 {
	if h == nil {
		return 0
	}
	total := h.total.Load()
	if total == 0 {
		return 0
	}
	return float64(h.sumMS.Load()) / float64(total)
}

func (h *Histogram) Max() float64 {
	if h == nil {
		return 0
	}
	return float64(h.maxMS.Load())
}

func (h *Histogram) Pct(p float64) float64 {
	if h == nil {
		return 0
	}
	total := h.total.Load()
	if total == 0 {
		return 0
	}
	need := int64(p * float64(total))
	if need < 1 {
		need = 1
	}
	var cum int64
	for i := 0; i < len(h.buckets); i++ {
		cum += h.buckets[i].Load()
		if cum >= need {
			if i < len(ttffBucketsMS) {
				return float64(ttffBucketsMS[i])
			}
			return float64(h.maxMS.Load())
		}
	}
	return 0
}

const (
	ttffIdleClose              = 60 * time.Second
	ttffMaxLife                = 30 * time.Minute
	ttffProbeMinRead           = int64(1 << 20)  // 1MB: Plex probes never read this much
	ttffTailMinRead            = int64(64 << 10) // 64KB: scanners read at most one Cues probe chunk
	ttffDeepReadOff            = int64(8 << 20)  // 8MB: header/seek probes go deeper
	ttffWarmupHeadZone         = int64(64 << 20) // 64MB: aligns with cache.DefaultHeadSize
	ttffStallDuration            = time.Second
	defaultSessionVerdictFloor   = 25 * time.Second
	defaultProbeVerdictFloor     = 8 * time.Second
	defaultProbeFailureThreshold = 3
)

// Session tracks one playback open of a virtual MKV.
type Session struct {
	tracker         *TTFFTracker
	path            string
	size            int64
	hash            string
	warmupHeadReady atomic.Bool
	warmupTailReady atomic.Bool

	openedAt        atomic.Int64
	firstDataAt     atomic.Int64
	firstDeepReadAt atomic.Int64
	lastReadAt      atomic.Int64
	bytesRead       atomic.Int64
	lastOff         atomic.Int64
	seekCount       atomic.Int64
	stallCount      atomic.Int64
	maxStallMS      atomic.Int64
	tailOrDeep      atomic.Bool
	readFailed      atomic.Bool
	servedByNet     atomic.Bool

	wakeNS         atomic.Int64
	wakeKnown      atomic.Bool
	firstReadNS    atomic.Int64
	resumeRecorded atomic.Bool

	closeOnce sync.Once
	closed    atomic.Bool
}

func (s *Session) inWarmupZone(off, tailSize int64) bool {
	if s.warmupHeadReady.Load() && off < ttffWarmupHeadZone {
		return true
	}
	if s.warmupTailReady.Load() && s.size > tailSize && off >= s.size-tailSize {
		return true
	}
	return false
}

func (s *Session) recordRead(src Source, d time.Duration, n int, off int64) {
	if s.closed.Load() {
		return
	}
	nowN := time.Now().UnixNano()
	s.lastReadAt.Store(nowN)
	if n > 0 {
		if s.firstDataAt.CompareAndSwap(0, nowN) {
			s.firstReadNS.Store(atLeastOneNano(d))
			s.publishResume(false)
		}
		s.bytesRead.Add(int64(n))
		t := s.tracker
		tailSize := DefaultTailSize
		if t != nil && t.tailSize > 0 {
			tailSize = t.tailSize
		}
		if !s.servedByNet.Load() && t != nil && t.swarm != nil {
			switch src {
			case SrcFetchBlock:
				if t.swarm.ActivePeers(s.hash) > 0 {
					s.servedByNet.Store(true)
				}
			case SrcRACacheHit:
				if !s.inWarmupZone(off, tailSize) && (off >= ttffWarmupHeadZone || t.swarm.ActivePeers(s.hash) > 0) {
					s.servedByNet.Store(true)
				}
			}
		}
		if off >= ttffDeepReadOff || (s.size > 0 && off >= s.size-tailSize) {
			s.tailOrDeep.Store(true)
			s.firstDeepReadAt.CompareAndSwap(0, nowN)
		}
		if prev := s.lastOff.Load(); prev > 0 {
			if off > prev+512*1024*1024 || prev > off+512*1024*1024 {
				s.seekCount.Add(1)
				if t != nil {
					t.stats.seekLatency.Add(d)
				}
			}
		}
		s.lastOff.Store(off)
	}
	if d > ttffStallDuration {
		s.stallCount.Add(1)
		ms := d.Milliseconds()
		for {
			cur := s.maxStallMS.Load()
			if ms <= cur || s.maxStallMS.CompareAndSwap(cur, ms) {
				break
			}
		}
	}
}

func ttffIsReal(tailOrDeep bool, bytesRead int64) bool {
	if bytesRead >= ttffProbeMinRead {
		return true
	}
	return tailOrDeep && bytesRead > ttffTailMinRead
}

func (s *Session) reportSwarmVerdict() {
	t := s.tracker
	if t == nil || t.swarm == nil || s.hash == "" {
		return
	}
	if s.servedByNet.Load() {
		t.resetProbeFailures(s.hash)
		t.swarm.NotifyReachability(s.hash, true)
		return
	}
	if !s.readFailed.Load() {
		return
	}
	opened := s.openedAt.Load()
	if opened == 0 {
		return
	}
	floor := defaultSessionVerdictFloor
	if t.verdictFloor > 0 {
		floor = t.verdictFloor
	}
	elapsed := time.Since(time.Unix(0, opened))
	if elapsed >= floor {
		t.resetProbeFailures(s.hash)
		if t.logger != nil {
			t.logger.Printf("[DeadSwarm] session of %s ended after %s with a failed read and nothing served",
				filepath.Base(s.path), elapsed.Round(time.Second))
		}
		t.swarm.NotifyReachability(s.hash, false)
		return
	}
	probeFloor := t.probeVerdictFloor
	if probeFloor <= 0 {
		probeFloor = min(defaultProbeVerdictFloor, floor)
	}
	if elapsed < probeFloor {
		return
	}
	threshold := t.probeFailureThreshold
	if threshold <= 0 {
		threshold = defaultProbeFailureThreshold
	}
	if count := t.recordProbeFailure(s.hash); count >= threshold {
		t.resetProbeFailures(s.hash)
		if t.logger != nil {
			t.logger.Printf("[DeadSwarm] %d consecutive probe timeouts for %s (last %s) with nothing served",
				count, filepath.Base(s.path), elapsed.Round(time.Second))
		}
		t.swarm.NotifyReachability(s.hash, false)
	}
}

func (s *Session) closeSession() {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		t := s.tracker
		if t != nil {
			t.sessions.CompareAndDelete(s.path, s)
		}
		s.reportSwarmVerdict()
		s.publishResume(true)
		if s.stallCount.Load() > 0 && t != nil {
			t.stats.sessionsStalled.Add(1)
		}
		if !ttffIsReal(s.tailOrDeep.Load(), s.bytesRead.Load()) {
			if t != nil {
				t.stats.sessionsFiltered.Add(1)
			}
			return
		}
		if t != nil {
			t.stats.sessionsCompleted.Add(1)
			opened := s.openedAt.Load()
			if fd := s.firstDataAt.Load(); fd > 0 {
				t.stats.openToHeader.Add(time.Duration(fd - opened))
			}
			if dr := s.firstDeepReadAt.Load(); dr > 0 {
				t.stats.openToDeepRead.Add(time.Duration(dr - opened))
			}
			if t.logger != nil {
				t.logger.Printf("[TTFF] path=%s head=%d tail=%d header=%s deepread=%s seek=%d stalls=%d bytes=%d",
					s.path,
					boolToInt(s.warmupHeadReady.Load()), boolToInt(s.warmupTailReady.Load()),
					durOrDash(s.firstDataAt.Load(), opened), durOrDash(s.firstDeepReadAt.Load(), opened),
					s.seekCount.Load(), s.stallCount.Load(), s.bytesRead.Load())
			}
		}
	})
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func durOrDash(at, since int64) string {
	if at <= 0 || since <= 0 || at < since {
		return "-"
	}
	d := time.Duration(at - since)
	if d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	return fmt.Sprintf("%.1fs", d.Seconds())
}

type ttffAgg struct {
	sessionsCompleted atomic.Int64
	sessionsFiltered  atomic.Int64
	sessionsStalled   atomic.Int64

	openToHeader   Histogram
	openToDeepRead Histogram
	seekLatency    Histogram
	warmupHead     Histogram
	warmupTail     Histogram
	raCacheHit     Histogram
	fetchBlock     Histogram

	wake   Histogram
	resume Histogram

	stallCount atomic.Int64
	maxStallMS atomic.Int64
}

// TTFFTracker tracks Time-To-First-Frame and playback read latencies.
type TTFFTracker struct {
	swarm                 SwarmObserver
	tailSize              int64
	logger                *logging.Logger
	verdictFloor          time.Duration
	probeVerdictFloor     time.Duration
	probeFailureThreshold int
	probeMu               sync.Mutex
	probeFailures         map[string]int
	sessions              sync.Map // path (string) -> *Session
	stats                 ttffAgg
}

func (t *TTFFTracker) recordProbeFailure(hash string) int {
	t.probeMu.Lock()
	defer t.probeMu.Unlock()
	if t.probeFailures == nil {
		t.probeFailures = make(map[string]int)
	}
	t.probeFailures[hash]++
	return t.probeFailures[hash]
}

func (t *TTFFTracker) resetProbeFailures(hash string) {
	t.probeMu.Lock()
	defer t.probeMu.Unlock()
	delete(t.probeFailures, hash)
}

// NewTTFFTracker creates a new TTFFTracker instance.
func NewTTFFTracker(opts Options) *TTFFTracker {
	tailSize := opts.TailSize
	if tailSize <= 0 {
		tailSize = DefaultTailSize
	}
	lg := opts.Logger
	if lg == nil {
		lg = logging.New("TTFF")
	}
	floor := opts.VerdictFloor
	if floor <= 0 {
		floor = defaultSessionVerdictFloor
	}
	probeFloor := opts.ProbeVerdictFloor
	if probeFloor <= 0 {
		probeFloor = min(defaultProbeVerdictFloor, floor)
	}
	probeThreshold := opts.ProbeFailureThreshold
	if probeThreshold <= 0 {
		probeThreshold = defaultProbeFailureThreshold
	}
	return &TTFFTracker{
		swarm:                 opts.Swarm,
		tailSize:              tailSize,
		logger:                lg,
		verdictFloor:          floor,
		probeVerdictFloor:     probeFloor,
		probeFailureThreshold: probeThreshold,
		probeFailures:         make(map[string]int),
	}
}

// Register opens or reopens the session for a path.
func (t *TTFFTracker) Register(path string, size int64, hash string, headReady, tailReady bool) {
	if t == nil || hash == "" {
		return
	}
	nowN := time.Now().UnixNano()
	ns := &Session{tracker: t, path: path, size: size, hash: hash}
	ns.warmupHeadReady.Store(headReady)
	ns.warmupTailReady.Store(tailReady)
	ns.openedAt.Store(nowN)
	ns.lastReadAt.Store(nowN)
	ns.lastOff.Store(-1)
	if actual, loaded := t.sessions.LoadOrStore(path, ns); loaded {
		s := actual.(*Session)
		if s.closed.Load() {
			t.sessions.Store(path, ns)
			return
		}
		if s.firstDataAt.Load() == 0 {
			s.openedAt.Store(nowN)
			s.lastOff.Store(-1)
			s.warmupHeadReady.Store(headReady)
			s.warmupTailReady.Store(tailReady)
		}
		s.lastReadAt.Store(nowN)
	}
}

// RecordRead records one served read.
func (t *TTFFTracker) RecordRead(path string, src Source, d time.Duration, n int, off int64) {
	if t == nil {
		return
	}
	switch src {
	case SrcWarmupHead:
		t.stats.warmupHead.Add(d)
	case SrcWarmupTail:
		t.stats.warmupTail.Add(d)
	case SrcRACacheHit:
		t.stats.raCacheHit.Add(d)
	case SrcFetchBlock:
		t.stats.fetchBlock.Add(d)
	}
	if d > ttffStallDuration {
		t.recordStall(d)
	}
	if val, ok := t.sessions.Load(path); ok {
		val.(*Session).recordRead(src, d, n, off)
	}
}

func (t *TTFFTracker) recordStall(d time.Duration) {
	if t == nil {
		return
	}
	t.stats.stallCount.Add(1)
	ms := d.Milliseconds()
	for {
		cur := t.stats.maxStallMS.Load()
		if ms <= cur || t.stats.maxStallMS.CompareAndSwap(cur, ms) {
			break
		}
	}
}

// RecordWake records the duration of a torrent activation — the "wake".
func (t *TTFFTracker) RecordWake(path string, d time.Duration) {
	if t == nil {
		return
	}
	t.stats.wake.Add(d)
	if val, ok := t.sessions.Load(path); ok {
		s := val.(*Session)
		s.wakeNS.Store(atLeastOneNano(d))
		s.wakeKnown.Store(true)
		s.publishResume(false)
	}
}

func atLeastOneNano(d time.Duration) int64 {
	if ns := d.Nanoseconds(); ns > 0 {
		return ns
	}
	return 1
}

func (s *Session) publishResume(force bool) {
	read := s.firstReadNS.Load()
	if read <= 0 {
		return
	}
	if !s.wakeKnown.Load() && !force {
		return
	}
	if s.resumeRecorded.CompareAndSwap(false, true) {
		if s.tracker != nil {
			s.tracker.stats.resume.Add(time.Duration(s.wakeNS.Load() + read))
		}
	}
}

// DiscardSession drops a session that never became one: the open failed.
func (t *TTFFTracker) DiscardSession(path string) {
	if t == nil {
		return
	}
	if val, ok := t.sessions.Load(path); ok {
		s := val.(*Session)
		if s.firstDataAt.Load() == 0 && s.bytesRead.Load() == 0 {
			t.sessions.CompareAndDelete(path, s)
		}
	}
}

// StallCount returns the number of stalled reads observed so far.
func (t *TTFFTracker) StallCount() int64 {
	if t == nil {
		return 0
	}
	return t.stats.stallCount.Load()
}

// StallMaxMS returns the longest observed stall, in milliseconds.
func (t *TTFFTracker) StallMaxMS() int64 {
	if t == nil {
		return 0
	}
	return t.stats.maxStallMS.Load()
}

// SessionsStalled returns the number of sessions that saw at least one stall.
func (t *TTFFTracker) SessionsStalled() int64 {
	if t == nil {
		return 0
	}
	return t.stats.sessionsStalled.Load()
}

// WakeCount returns the number of wake observations recorded.
func (t *TTFFTracker) WakeCount() int64 {
	if t == nil {
		return 0
	}
	return t.stats.wake.Count()
}

// ResumeCount returns the number of resume-latency samples recorded.
func (t *TTFFTracker) ResumeCount() int64 {
	if t == nil {
		return 0
	}
	return t.stats.resume.Count()
}

// RecordReadFailed marks the session as having a read fail.
func (t *TTFFTracker) RecordReadFailed(path string) {
	if t == nil {
		return
	}
	if val, ok := t.sessions.Load(path); ok {
		val.(*Session).readFailed.Store(true)
	}
}

// ReleaseClose closes the session immediately if no data was read.
func (t *TTFFTracker) ReleaseClose(path string, isPathOpen func(string) bool) {
	if t == nil {
		return
	}
	if isPathOpen != nil && isPathOpen(path) {
		return
	}
	if val, ok := t.sessions.Load(path); ok {
		if s := val.(*Session); s.bytesRead.Load() == 0 {
			s.closeSession()
		}
	}
}

// CloseSession unconditionally closes the session for path if it exists.
func (t *TTFFTracker) CloseSession(path string) {
	if t == nil {
		return
	}
	if val, ok := t.sessions.Load(path); ok {
		val.(*Session).closeSession()
	}
}

// ActiveByHash reports whether a playback session is still open for a hash.
func (t *TTFFTracker) ActiveByHash(hash string) bool {
	if t == nil || hash == "" {
		return false
	}
	active := false
	t.sessions.Range(func(_, value interface{}) bool {
		if session, ok := value.(*Session); ok && session.hash == hash {
			active = true
			return false
		}
		return true
	})
	return active
}

// RunCleanup closes idle sessions periodically until ctx is canceled.
func (t *TTFFTracker) RunCleanup(ctx context.Context, isPathOpen func(string) bool) {
	if t == nil {
		return
	}
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			nowN := time.Now().UnixNano()
			t.sessions.Range(func(key, val interface{}) bool {
				s := val.(*Session)
				if isPathOpen != nil && isPathOpen(s.path) {
					return true
				}
				idle := nowN - s.lastReadAt.Load()
				if idle > int64(ttffIdleClose) ||
					(idle > int64(30*time.Second) && nowN-s.openedAt.Load() > int64(ttffMaxLife)) {
					s.closeSession()
				}
				return true
			})
		case <-ctx.Done():
			return
		}
	}
}

func histJSON(h *Histogram) string {
	return fmt.Sprintf(`{"avg":%.0f,"p50":%.0f,"p95":%.0f,"p99":%.0f,"max":%.0f,"count":%d}`,
		h.Avg(), h.Pct(0.50), h.Pct(0.95), h.Pct(0.99), h.Max(), h.Count())
}

// MetricsJSON renders the JSON payload for /metrics/ttff.
func (t *TTFFTracker) MetricsJSON() string {
	if t == nil {
		return "{}"
	}
	return fmt.Sprintf(`{"sessions_completed":%d,"sessions_filtered":%d,"sessions_stalled_total":%d,`+
		`"open_to_header_ms":%s,"open_to_deep_read_ms":%s,"seek_latency_ms":%s,`+
		`"read_latency_ms":{"warmup_head":%s,"warmup_tail":%s,"racache_hit":%s,"fetch_block":%s},`+
		`"wake_ms":%s,"resume_ms":%s,`+
		`"stalls":{"count":%d,"max_ms":%d}}`,
		t.stats.sessionsCompleted.Load(), t.stats.sessionsFiltered.Load(), t.stats.sessionsStalled.Load(),
		histJSON(&t.stats.openToHeader), histJSON(&t.stats.openToDeepRead), histJSON(&t.stats.seekLatency),
		histJSON(&t.stats.warmupHead), histJSON(&t.stats.warmupTail),
		histJSON(&t.stats.raCacheHit), histJSON(&t.stats.fetchBlock),
		histJSON(&t.stats.wake), histJSON(&t.stats.resume),
		t.stats.stallCount.Load(), t.stats.maxStallMS.Load())
}
