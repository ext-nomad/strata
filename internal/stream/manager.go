package stream

import (
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"strata/internal/cache"
	"strata/internal/policy"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

const (
	retiringTeardownTimeout = 2 * time.Second
	maxAcquireAttempts      = 4
)

// HashStreamSnapshot describes active paths and throttle state for one torrent infohash.
type HashStreamSnapshot struct {
	Hash            string
	Paths           []string
	ThrottleEngaged bool
	ThrottlePct     int
}

type pathState struct {
	hash           string
	fileID         int
	held           bool
	refs           int
	pump           *Pump
	grace          *graceEntry
	playerPosition int64
	pathTier       policy.SessionTier
}

type pumpManagerState struct {
	paths         map[string]*pathState
	playerSources map[PlayerSource]struct{}
}

// PromotionEvent describes a handle promotion to a higher session tier.
type PromotionEvent struct {
	Path         string
	Hash         string
	ImdbID       string
	FileID       int
	Size         int64
	OpenedAt     time.Time
	Tier         policy.SessionTier
	BecamePlayer bool
}

// ManagerConfig configures the DI streaming Manager.
type ManagerConfig struct {
	Concurrency      int
	Cache            *cache.Store
	Swarm            *swarm.Engine
	Playback         *Registry
	TailProbe        policy.TailProbeConfig
	OnTorrentRelease func(TorrentDecision)
	OnStreamChange   func()
	Logger           *logging.Logger
}

// Manager coordinates pump lifecycles, concurrency slots, handle sharing, and buffer pooling.
type Manager struct {
	mu    sync.RWMutex
	state pumpManagerState
	cache *cache.Store
	swarm *swarm.Engine

	metrics   *Metrics
	playback  *Registry
	flights   *flightTable
	bufPool   sync.Pool
	tailProbe atomic.Pointer[policy.TailProbeConfig]

	slotsInUse      atomic.Int64
	maxSlots        atomic.Int64
	readAheadBudget atomic.Int64
	rewindGuardPct  atomic.Int32
	closing         atomic.Bool
	teardownWg      sync.WaitGroup

	OnTorrentRelease func(TorrentDecision)
	onStreamChange   atomic.Pointer[func()]

	graceOverride time.Duration
	logger        *logging.Logger
}

// NewManager constructs a fully initialized Manager instance with zero package-level globals.
func NewManager(cfg ManagerConfig) *Manager {
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = policy.DefaultPumpConcurrency
	}

	tp := cfg.TailProbe.Normalized()

	logger := cfg.Logger
	if logger == nil {
		logger = logging.New("StreamMngr")
	}

	m := &Manager{
		cache:            cfg.Cache,
		swarm:            cfg.Swarm,
		OnTorrentRelease: cfg.OnTorrentRelease,
		logger:           logger,
		state: pumpManagerState{
			paths:         make(map[string]*pathState),
			playerSources: make(map[PlayerSource]struct{}),
		},
	}
	if cfg.OnStreamChange != nil {
		fn := cfg.OnStreamChange
		m.onStreamChange.Store(&fn)
	}
	m.maxSlots.Store(int64(concurrency))
	m.tailProbe.Store(&tp)
	m.metrics = NewMetrics()
	m.flights = newFlightTable()

	m.bufPool = sync.Pool{
		New: func() interface{} {
			buf := make([]byte, policy.DefaultChunkSize)
			return &buf
		},
	}

	if cfg.Playback != nil {
		m.playback = cfg.Playback
	} else {
		m.playback = NewRegistry(
			WithTailProbeFunc(m.IsTailProbe),
			WithInferredPauseCallback(m.metrics.CountInferredPause),
			WithLogger(logger.Child("Playback")),
		)
	}

	return m
}

// SetOnStreamChange registers a non-blocking callback invoked when a pump starts or tears down.
func (m *Manager) SetOnStreamChange(fn func()) {
	if m == nil {
		return
	}
	if fn == nil {
		m.onStreamChange.Store(nil)
		return
	}
	m.onStreamChange.Store(&fn)
}

func (m *Manager) notifyStreamChange() {
	if m == nil {
		return
	}
	if p := m.onStreamChange.Load(); p != nil && *p != nil {
		(*p)()
	}
}

func (m *Manager) getOrCreatePathLocked(path string) *pathState {
	if m.state.paths == nil {
		m.state.paths = make(map[string]*pathState)
	}
	ps, ok := m.state.paths[path]
	if !ok || ps == nil {
		ps = &pathState{}
		m.state.paths[path] = ps
	}
	return ps
}

func (m *Manager) maybeDeletePathLocked(path string) {
	ps, ok := m.state.paths[path]
	if !ok {
		return
	}
	if ps == nil || (!ps.held && ps.refs <= 0 && ps.pump == nil && ps.grace == nil && ps.playerPosition == 0 && ps.pathTier == policy.TierProbe) {
		delete(m.state.paths, path)
	}
}

func (m *Manager) syncPumpRefLocked(ps *pathState) {
	if ps != nil && ps.pump != nil {
		ps.pump.refCount.Store(int32(max(0, ps.refs)))
	}
}

func (m *Manager) consumeHoldingLocked(path string) (TorrentDecision, bool) {
	ps := m.state.paths[path]
	if ps == nil || !ps.held {
		return TorrentDecision{}, false
	}
	hash := ps.hash
	fileID := ps.fileID
	ps.held = false
	ps.hash = ""
	ps.fileID = 0
	ps.pathTier = policy.TierProbe

	shared := 0
	if hash != "" {
		for otherPath, other := range m.state.paths {
			if otherPath == path || other == nil {
				continue
			}
			if other.held && other.hash == hash {
				shared++
			}
		}
	}
	m.maybeDeletePathLocked(path)
	return TorrentDecision{
		Path:     path,
		Hash:     hash,
		FileID:   fileID,
		SharedBy: shared,
	}, true
}

func (m *Manager) notifyTorrentRelease(decision TorrentDecision, held bool) {
	if !held {
		return
	}
	base := filepath.Base(decision.Path)
	if m.logger != nil {
		switch {
		case decision.Hash == "":
			m.logger.Printf("[Pump] Torrent drop skipped for %s: no hash", base)
		case decision.SharedBy > 0:
			m.logger.Printf("[Pump] Torrent drop skipped for %s (hash %s): shared with %d path(s)", base, decision.Hash, decision.SharedBy)
		default:
			m.logger.Printf("[Pump] Torrent dropped for %s (hash %s)", base, decision.Hash)
		}
	}
	if m.OnTorrentRelease != nil {
		m.OnTorrentRelease(decision)
	}
}

// Open creates a new Session bound to this Manager.
func (m *Manager) Open(cfg SessionConfig) Session {
	return NewFileSession(cfg, m)
}

// OnHandlePromoted updates RAM player tracking, playback state, and wakes any active pump.
func (m *Manager) OnHandlePromoted(ev PromotionEvent) {
	if m == nil {
		return
	}
	if ev.BecamePlayer {
		if m.cache != nil && m.cache.RAM() != nil {
			m.cache.RAM().RegisterPlayer(ev.Path)
		}
		if m.playback != nil {
			m.playback.GetOrCreate(ev.Path).ActivatePlayer(ev.Hash, ev.FileID, ev.Size, ev.ImdbID, ev.OpenedAt)
		}
	}
	if p := m.Get(ev.Path); p != nil {
		p.Wake()
	}
}

// Close terminates all active pumps, grace periods, and waits for teardowns.
func (m *Manager) Close() {
	if m.closing.Swap(true) {
		return
	}

	type closeTarget struct {
		path     string
		pump     *Pump
		owned    bool
		decision TorrentDecision
		held     bool
	}

	m.mu.Lock()
	targets := make([]closeTarget, 0, len(m.state.paths))
	for path, ps := range m.state.paths {
		if ps == nil {
			continue
		}
		if ps.grace != nil {
			ps.grace.pauseAndStop()
			ps.grace = nil
		}
		p := ps.pump
		var owned bool
		if p != nil {
			owned = p.MarkRetiring()
			ps.pump = nil
		}
		ps.refs = 0
		ps.playerPosition = 0
		ps.pathTier = policy.TierProbe
		decision, held := m.consumeHoldingLocked(path)
		targets = append(targets, closeTarget{
			path:     path,
			pump:     p,
			owned:    owned,
			decision: decision,
			held:     held,
		})
	}
	clear(m.state.paths)
	m.mu.Unlock()

	for _, t := range targets {
		if t.pump != nil {
			if t.owned {
				t.pump.Stop()
				m.releasePumpSlot(t.pump)
				t.pump.FinishTeardown()
			} else {
				t.pump.Stop()
				<-t.pump.TeardownDone()
			}
		}
		m.notifyTorrentRelease(t.decision, t.held)
		m.evictL1(t.path, "Manager.Close")
	}

	m.teardownWg.Wait()
}

// Playback returns the playback registry associated with this manager.
func (m *Manager) Playback() *Registry {
	return m.playback
}

// Metrics returns a snapshot of current metrics counters.
func (m *Manager) Metrics() MetricsSnapshot {
	m.mu.RLock()
	activePumps := 0
	for _, ps := range m.state.paths {
		if ps != nil && ps.pump != nil {
			activePumps++
		}
	}
	playerCount := len(m.state.playerSources)
	concurrency := int(m.maxSlots.Load())
	slotsUsed := int(m.slotsInUse.Load())
	m.mu.RUnlock()

	return m.metrics.Snapshot(m.cache, activePumps, playerCount, concurrency, slotsUsed)
}

// Swarm returns the swarm engine associated with this manager.
func (m *Manager) Swarm() *swarm.Engine {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.swarm
}

// Cache returns the two-level cache store associated with this manager.
func (m *Manager) Cache() *cache.Store {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cache
}

// SetTailProbeConfig installs updated tail probe zone bounds.
func (m *Manager) SetTailProbeConfig(c policy.TailProbeConfig) {
	n := c.Normalized()
	m.tailProbe.Store(&n)
}

// TailProbeConfig returns the active tail probe bounds.
func (m *Manager) TailProbeConfig() policy.TailProbeConfig {
	return *m.tailProbe.Load()
}

// TailProbeZone returns the size of the tail metadata probe zone of a file of the given size.
func (m *Manager) TailProbeZone(size int64) int64 {
	return m.tailProbe.Load().Zone(size)
}

// StartupTailProbeZone returns the extended startup tail probe zone of a file of the given size.
func (m *Manager) StartupTailProbeZone(size int64) int64 {
	return m.tailProbe.Load().StartupZone(size)
}

// IsTailProbe reports whether a read at off falls inside the tail metadata probe zone.
func (m *Manager) IsTailProbe(off, size int64) bool {
	return m.tailProbe.Load().IsTailProbe(off, size)
}

// IsStartupTailProbe reports whether a read at off falls inside the extended startup tail probe zone.
func (m *Manager) IsStartupTailProbe(off, size int64) bool {
	return m.tailProbe.Load().IsStartupTailProbe(off, size)
}

// SetConcurrency updates the max active pump concurrency.
func (m *Manager) SetConcurrency(n int) {
	if n <= 0 {
		n = policy.DefaultPumpConcurrency
	}
	m.maxSlots.Store(int64(n))
	if m.logger != nil {
		m.logger.Printf("[Pump] Concurrency limit: %d (in use: %d)", n, m.slotsInUse.Load())
	}
}

// Concurrency returns the number of pumps that may run concurrently.
func (m *Manager) Concurrency() int {
	return int(m.maxSlots.Load())
}

// SetReadAheadConfig updates the live L1 read-ahead budget and rewind protection percentage
// for all active pumps and future/existing sessions.
func (m *Manager) SetReadAheadConfig(budget int64, rewindPct int) {
	if m == nil {
		return
	}
	if budget > 0 {
		m.readAheadBudget.Store(budget)
	}
	if rewindPct > 0 {
		m.rewindGuardPct.Store(int32(rewindPct))
	}

	m.mu.RLock()
	pumps := make([]*Pump, 0, len(m.state.paths))
	for _, ps := range m.state.paths {
		if ps != nil && ps.pump != nil {
			pumps = append(pumps, ps.pump)
		}
	}
	m.mu.RUnlock()

	for _, p := range pumps {
		p.SetBudgetConfig(budget, rewindPct)
	}
}

// ReadAheadBudget returns the live L1 read-ahead budget if configured (0 = use session default).
func (m *Manager) ReadAheadBudget() int64 {
	if m == nil {
		return 0
	}
	return m.readAheadBudget.Load()
}

// RewindGuardPct returns the live rewind protection percentage if configured (0 = use session default).
func (m *Manager) RewindGuardPct() int {
	if m == nil {
		return 0
	}
	return int(m.rewindGuardPct.Load())
}

func (m *Manager) acquireSlot() bool {
	for {
		cur := m.slotsInUse.Load()
		if cur >= m.maxSlots.Load() {
			return false
		}
		if m.slotsInUse.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (m *Manager) releaseSlot() {
	if n := m.slotsInUse.Add(-1); n < 0 {
		m.slotsInUse.Store(0)
	}
}

func (m *Manager) evictL1(path, reason string) {
	if m.cache != nil && m.cache.RAM() != nil {
		evicted := m.cache.RAM().EvictPath(path)
		drained := m.cache.RAM().DrainPool()
		m.cache.RAM().DeletePieceLen(path)
		m.cache.RAM().DeletePlayhead(path)
		base := filepath.Base(path)
		if m.logger != nil {
			m.logger.Printf("[RaCache] %s: evicted %dMB, drained %d buffers for %s",
				reason, evicted>>20, drained, base)
		}
	}
}

// ForceStop immediately terminates the pump for path and releases resources.
func (m *Manager) ForceStop(path string) {
	m.mu.Lock()
	ps := m.state.paths[path]
	if ps == nil {
		m.mu.Unlock()
		m.evictL1(path, "Cleanup on ForceStop")
		return
	}
	if ps.grace != nil {
		ps.grace.pauseAndStop()
		ps.grace = nil
	}
	p := ps.pump
	var owned bool
	if p != nil {
		owned = p.MarkRetiring()
		ps.pump = nil
	}
	ps.refs = 0
	ps.playerPosition = 0
	ps.pathTier = policy.TierProbe
	decision, held := m.consumeHoldingLocked(path)
	m.maybeDeletePathLocked(path)
	m.mu.Unlock()

	if p != nil {
		if owned {
			p.Stop()
			m.releasePumpSlot(p)
			p.FinishTeardown()
		} else {
			p.Stop()
			<-p.TeardownDone()
		}
	}

	m.notifyTorrentRelease(decision, held)
	m.evictL1(path, "Cleanup on ForceStop")
	if p != nil || held {
		m.notifyStreamChange()
	}
}

// Get returns the pump for path if active.
func (m *Manager) Get(path string) *Pump {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if ps := m.state.paths[path]; ps != nil {
		return ps.pump
	}
	return nil
}

// ThrottleStatus returns whether throttling is engaged and the active signed throttle percentage across active pumps.
// Selection is deterministic: watching streams take precedence over background/idle pumps,
// then stronger throttling (lower signed pct, e.g. -100 before +30), with path as tie-breaker.
func (m *Manager) ThrottleStatus() (engaged bool, pct int) {
	if m == nil {
		return false, 0
	}
	type pumpEntry struct {
		path string
		pump *Pump
	}
	m.mu.RLock()
	pumps := make([]pumpEntry, 0, len(m.state.paths))
	for path, ps := range m.state.paths {
		if ps != nil && ps.pump != nil {
			pumps = append(pumps, pumpEntry{path: path, pump: ps.pump})
		}
	}
	m.mu.RUnlock()

	var (
		hasBest      bool
		bestWatching bool
		bestPct      int
		bestPath     string
	)
	for _, entry := range pumps {
		eng, pPct := entry.pump.ThrottleStatus()
		if !eng {
			continue
		}
		watching := entry.pump.playerWatching()
		if !hasBest ||
			(watching != bestWatching && watching) ||
			(watching == bestWatching && pPct < bestPct) ||
			(watching == bestWatching && pPct == bestPct && entry.path < bestPath) {
			hasBest = true
			bestWatching = watching
			bestPct = pPct
			bestPath = entry.path
		}
	}
	return hasBest, bestPct
}

// HashStreamSnapshots returns per-infohash active paths and deterministic throttle state.
func (m *Manager) HashStreamSnapshots() map[string]HashStreamSnapshot {
	if m == nil {
		return nil
	}
	type pathEntry struct {
		path string
		hash string
		pump *Pump
	}

	m.mu.RLock()
	entries := make([]pathEntry, 0, len(m.state.paths))
	for path, ps := range m.state.paths {
		if ps != nil && (ps.hash != "" || ps.pump != nil) {
			entries = append(entries, pathEntry{
				path: path,
				hash: ps.hash,
				pump: ps.pump,
			})
		}
	}
	m.mu.RUnlock()

	type bestThrottle struct {
		has      bool
		watching bool
		pct      int
		path     string
	}

	out := make(map[string]HashStreamSnapshot)
	seenPaths := make(map[string]map[string]struct{})
	bestByHash := make(map[string]bestThrottle)

	for _, entry := range entries {
		h := strings.ToLower(entry.hash)
		if h == "" && entry.pump != nil {
			h = strings.ToLower(entry.pump.Hash())
		}
		if h == "" {
			continue
		}

		snap := out[h]
		snap.Hash = h
		if entry.path != "" {
			sp := seenPaths[h]
			if sp == nil {
				sp = make(map[string]struct{})
				seenPaths[h] = sp
			}
			if _, ok := sp[entry.path]; !ok {
				sp[entry.path] = struct{}{}
				snap.Paths = append(snap.Paths, entry.path)
			}
		}

		if entry.pump != nil {
			eng, pPct := entry.pump.ThrottleStatus()
			if eng {
				watching := entry.pump.playerWatching()
				cur := bestByHash[h]
				if !cur.has ||
					(watching != cur.watching && watching) ||
					(watching == cur.watching && pPct < cur.pct) ||
					(watching == cur.watching && pPct == cur.pct && entry.path < cur.path) {
					cur = bestThrottle{
						has:      true,
						watching: watching,
						pct:      pPct,
						path:     entry.path,
					}
					bestByHash[h] = cur
					snap.ThrottleEngaged = true
					snap.ThrottlePct = pPct
				}
			}
		}
		out[h] = snap
	}

	return out
}

func (m *Manager) setHolding(path, hash string, fileID int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ps := m.getOrCreatePathLocked(path)
	ps.held = true
	ps.refs++
	if hash != "" {
		ps.hash = hash
	}
	if fileID > 0 {
		ps.fileID = fileID
	}
	m.syncPumpRefLocked(ps)
}

// UpdateHolding updates the hash and fileID of an existing path holding.
func (m *Manager) UpdateHolding(path, hash string, fileID int) {
	if m == nil || path == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if ps := m.state.paths[path]; ps != nil && ps.held {
		if hash != "" {
			ps.hash = hash
		}
		if fileID > 0 {
			ps.fileID = fileID
		}
	}
}

// HoldPath registers a path holding for a session that defers pump startup.
func (m *Manager) HoldPath(path, hash string, fileID int) {
	m.mu.Lock()
	ps := m.getOrCreatePathLocked(path)
	ps.held = true
	ps.refs++
	if hash != "" {
		ps.hash = hash
	}
	if fileID > 0 {
		ps.fileID = fileID
	}
	m.syncPumpRefLocked(ps)
	m.pauseGraceLocked(ps)
	m.mu.Unlock()
}

func (m *Manager) otherHolders(hash, path string) int {
	if hash == "" {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := 0
	for p, ps := range m.state.paths {
		if p == path || ps == nil {
			continue
		}
		if ps.held && ps.hash == hash {
			n++
		}
	}
	return n
}

// HasOtherHolders reports whether any path other than excludePath currently holds hash.
func (m *Manager) HasOtherHolders(hash, excludePath string) bool {
	if m == nil || hash == "" {
		return false
	}
	return m.otherHolders(hash, excludePath) > 0
}

func (m *Manager) tryAttach(p *Pump, path string) *Pump {
	if p == nil {
		return nil
	}
	m.mu.Lock()
	ps := m.state.paths[path]
	if ps == nil || ps.pump != p || p.IsRetiring() {
		m.mu.Unlock()
		return nil
	}
	m.pauseGraceLocked(ps)
	if ps.refs == 0 {
		ps.refs = 1
	}
	m.syncPumpRefLocked(ps)
	p.lastActTime.Store(time.Now().UnixNano())
	newRefs := ps.refs
	m.mu.Unlock()

	if m.logger != nil {
		m.logger.Printf("Attached to existing pump (Refs: %d): %s", newRefs, filepath.Base(path))
	}
	return p
}

func (m *Manager) waitForTeardown(path string, p *Pump) error {
	p.AddWaiter()
	defer p.DropWaiter()

	select {
	case <-p.TeardownDone():
		return nil
	case <-time.After(retiringTeardownTimeout):
		if m.logger != nil {
			m.logger.Printf("[Pump] Teardown wait timed out for %s: fallback to direct read", filepath.Base(path))
		}
		return ErrTeardownBusy
	}
}

func (m *Manager) restartEOFIfNeeded(p *Pump, cfg PumpConfig) bool {
	if !p.ReachedEOF() {
		return false
	}
	needed := false
	restartPos := int64(0)
	if m.cache != nil && m.cache.RAM() != nil && cfg.Size > 0 {
		checkLen := int64(1024 * 1024)
		targetPos, hasPos := m.publishedPosition(cfg.Path)
		if hasPos && targetPos >= checkLen {
			end := targetPos + checkLen
			if end > cfg.Size {
				end = cfg.Size
			}
			if end > targetPos && !m.cache.RAM().Covered(cfg.Path, targetPos, end-1) {
				needed = true
				restartPos = targetPos
			}
		} else {
			if checkLen > cfg.Size {
				checkLen = cfg.Size
			}
			if checkLen > 0 && !m.cache.RAM().Covered(cfg.Path, 0, checkLen-1) {
				needed = true
				restartPos = 0
			}
		}
	}
	if needed {
		if p.restart(restartPos) {
			if m.tryAttach(p, cfg.Path) != nil {
				return true
			}
		}
	}
	return false
}

func (m *Manager) attachOrWaitExisting(p *Pump, cfg PumpConfig) (*Pump, bool, error) {
	if m.restartEOFIfNeeded(p, cfg) {
		return p, true, nil
	}
	if existing := m.tryAttach(p, cfg.Path); existing != nil {
		return existing, true, nil
	}
	if err := m.waitForTeardown(cfg.Path, p); err != nil {
		return nil, false, err
	}
	return nil, false, nil
}

func (m *Manager) acquireOrAttachInternal(cfg PumpConfig) (*Pump, bool, error) {
	base := filepath.Base(cfg.Path)
	if cfg.Swarm == nil {
		m.mu.RLock()
		cfg.Swarm = m.swarm
		m.mu.RUnlock()
	}
	cfg.Manager = m

	for attempt := 0; attempt < maxAcquireAttempts; attempt++ {
		m.mu.RLock()
		var p *Pump
		if ps := m.state.paths[cfg.Path]; ps != nil {
			p = ps.pump
		}
		m.mu.RUnlock()

		if p != nil {
			if existing, attached, err := m.attachOrWaitExisting(p, cfg); err != nil {
				return nil, false, err
			} else if attached {
				return existing, true, nil
			}
			continue
		}

		if !m.acquireSlot() {
			if m.metrics != nil {
				m.metrics.CountPumpNoSlot()
			}
			if m.logger != nil {
				m.logger.Printf("[PumpSlots] Limit reached (%d), %s will use Fallback mode", m.Concurrency(), base)
			}
			return nil, false, ErrNoSlot
		}

		p = NewPump(cfg)
		p.mu.Lock()
		p.teardown.slotTaken = true
		p.mu.Unlock()
		p.cfg.OnExit = func(reachedEOF bool) {
			m.onPumpExit(cfg.Path, p, reachedEOF)
		}

		m.mu.Lock()
		ps := m.getOrCreatePathLocked(cfg.Path)
		if existing := ps.pump; existing != nil {
			m.mu.Unlock()
			m.releaseSlot()
			if existingAttached, attached, err := m.attachOrWaitExisting(existing, cfg); err != nil {
				return nil, false, err
			} else if attached {
				return existingAttached, true, nil
			}
			continue
		}
		var staleGrace *graceEntry
		if ps.grace != nil {
			staleGrace = ps.grace
			ps.grace = nil
			staleGrace.pauseAndStop()
		}
		if ps.refs == 0 {
			ps.refs = 1
		}
		ps.pump = p
		m.syncPumpRefLocked(ps)
		m.mu.Unlock()

		if m.logger != nil {
			m.logger.Printf("Native Pump Started (Slot Acquired): %s", base)
		}
		p.Start()
		m.notifyStreamChange()

		return p, false, nil
	}

	return nil, false, ErrTeardownBusy
}

// AcquireOrAttach attaches to an existing pump or starts a new one if a slot is available.
func (m *Manager) AcquireOrAttach(cfg PumpConfig) (*Pump, bool, error) {
	m.setHolding(cfg.Path, cfg.Hash, cfg.FileID)
	return m.acquireOrAttachInternal(cfg)
}

// AcquireOrAttachHeld attaches to an existing pump or starts a new one for an already held path.
func (m *Manager) AcquireOrAttachHeld(cfg PumpConfig) (*Pump, bool, error) {
	return m.acquireOrAttachInternal(cfg)
}

// Release releases a handle reference on path, parking/arming grace or releasing resources when the last ref closes.
func (m *Manager) Release(path string, tier policy.SessionTier, allowLazyGrace bool) {
	m.PlayerOffset(path)

	m.mu.Lock()
	ps := m.state.paths[path]
	if ps == nil {
		m.mu.Unlock()
		return
	}
	if ps.refs > 0 {
		ps.refs--
	}
	m.syncPumpRefLocked(ps)
	p := ps.pump
	stillHeld := ps.refs > 0
	hasGrace := ps.grace != nil
	newRefs := ps.refs

	var lastOff, fileSize int64
	if p != nil {
		p.lastActTime.Store(time.Now().UnixNano())
		lastOff = p.playerOff.Load()
		fileSize = p.cfg.Size
	}
	if !stillHeld && p == nil && !allowLazyGrace && !hasGrace {
		ps.playerPosition = 0
		ps.pathTier = policy.TierProbe
		decision, held := m.consumeHoldingLocked(path)
		m.maybeDeletePathLocked(path)
		m.mu.Unlock()

		m.notifyTorrentRelease(decision, held)
		m.evictL1(path, "Session ended without pump")
		m.notifyStreamChange()
		return
	}
	m.mu.Unlock()

	if p != nil {
		if lastOff > 0 {
			m.commitPlayerPosition(path, lastOff, fileSize, false)
		}
		if m.logger != nil {
			m.logger.Printf("[Pump] Release handle for %s (Remaining Refs: %d)", filepath.Base(path), newRefs)
		}
	}

	if stillHeld {
		return
	}

	if p != nil {
		if tier != policy.TierConfirmed {
			p.Park()
		}
		m.armGraceWithTier(path, p, tier)
		return
	}
	if allowLazyGrace {
		m.armLazyProbeGrace(path)
		return
	}
}

// ReleaseFallback releases a session that ran without a pump.
func (m *Manager) ReleaseFallback(path string) {
	m.Release(path, policy.TierProbe, false)
}

// ReleaseLazy releases a lazy-pump session that never started a pump.
func (m *Manager) ReleaseLazy(path string) {
	m.Release(path, policy.TierProbe, true)
}

// ReleaseWithTier decrements the ref count on the path's pump with SessionTier.
func (m *Manager) ReleaseWithTier(path string, tier policy.SessionTier) {
	m.Release(path, tier, false)
}

func (m *Manager) spawnTeardown(fn func()) {
	m.mu.Lock()
	if m.closing.Load() {
		m.mu.Unlock()
		return
	}
	m.teardownWg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.teardownWg.Done()
		fn()
	}()
}

// ExpediteGrace expedites the teardown of a session's grace period if no active handles remain.
func (m *Manager) ExpediteGrace(path string) {
	m.mu.Lock()
	st := m.state.paths[path]
	if st == nil || st.refs > 0 {
		m.mu.Unlock()
		return
	}
	entry := st.grace
	p := st.pump
	if p != nil && p.RefCount() > 0 {
		m.mu.Unlock()
		return
	}
	if entry != nil {
		entry.stopTimer()
		dur := entry.graceDuration()
		m.mu.Unlock()
		if p != nil {
			m.spawnTeardown(func() {
				m.expireGrace(path, p, entry, dur)
			})
		} else {
			m.spawnTeardown(func() {
				m.expireLazyGrace(path, entry, dur)
			})
		}
		return
	}
	if p != nil {
		m.mu.Unlock()
		m.spawnTeardown(func() {
			m.expireGrace(path, p, nil, 0)
		})
		return
	}
	st.playerPosition = 0
	st.pathTier = policy.TierProbe
	decision, held := m.consumeHoldingLocked(path)
	m.maybeDeletePathLocked(path)
	m.mu.Unlock()

	m.notifyTorrentRelease(decision, held)
	m.evictL1(path, "Expedited grace without pump")
}

// ExpediteStoppedExcept immediately expedites grace for any stopped sessions other than excludePath.
func (m *Manager) ExpediteStoppedExcept(excludePath string) {
	if m == nil || m.playback == nil {
		return
	}
	m.mu.RLock()
	paths := make([]string, 0, len(m.state.paths))
	for p, ps := range m.state.paths {
		if p != excludePath && ps != nil && (ps.pump != nil || ps.grace != nil) {
			paths = append(paths, p)
		}
	}
	m.mu.RUnlock()

	for _, path := range paths {
		if ps, ok := m.playback.Get(path); ok && ps.GetStopped() {
			m.ExpediteGrace(path)
		}
	}
}

// hasOtherActivePlayback reports whether any path other than excludePath has active confirmed playback.
func (m *Manager) hasOtherActivePlayback(excludePath string) bool {
	if m == nil || m.playback == nil {
		return false
	}
	m.mu.RLock()
	paths := make([]string, 0, len(m.state.paths))
	for p, ps := range m.state.paths {
		if p != excludePath && ps != nil && (ps.refs > 0 || (ps.pump != nil && ps.pump.RefCount() > 0)) {
			paths = append(paths, p)
		}
	}
	m.mu.RUnlock()

	for _, path := range paths {
		if ps, ok := m.playback.Get(path); ok && ps.IsConfirmedPlayback() && !ps.GetStopped() {
			return true
		}
	}
	return false
}

func (m *Manager) onPumpExit(path string, p *Pump, reachedEOF bool) {
	if p == nil || p.IsRetiring() {
		return
	}

	m.releasePumpSlot(p)

	tier := m.SessionTier(path)
	if p.cfg.IsConfirmed != nil && p.cfg.IsConfirmed() {
		tier = policy.TierConfirmed
	}

	if reachedEOF {
		p.mu.Lock()
		p.teardown.reachedEOF = true
		p.mu.Unlock()

		m.mu.Lock()
		st := m.state.paths[path]
		shouldArm := st != nil && st.pump == p && st.refs <= 0 && st.grace == nil
		m.mu.Unlock()
		if shouldArm {
			m.armGraceWithTier(path, p, tier)
		}
		return
	}

	m.mu.Lock()
	st := m.state.paths[path]
	shouldArmLazy := false
	pumpCleared := false
	if st != nil && st.pump == p {
		st.pump = nil
		pumpCleared = true
		if st.refs <= 0 {
			if st.grace == nil {
				shouldArmLazy = true
			} else {
				old := st.grace
				now := time.Now()
				deadline, remaining, pos, posKnown, dur := old.snapshotAt(now)
				old.pauseAndStop()
				if !m.closing.Load() {
					e := &graceEntry{}
					e.arm(deadline, remaining, dur, pos, posKnown, func(gen uint64) {
						if !e.isCurrentGen(gen) {
							return
						}
						m.mu.Lock()
						if m.closing.Load() {
							m.mu.Unlock()
							return
						}
						m.teardownWg.Add(1)
						m.mu.Unlock()
						defer m.teardownWg.Done()

						if !e.isCurrentGen(gen) {
							return
						}
						m.expireLazyGrace(path, e, dur)
					})
					st.grace = e
				} else {
					st.grace = nil
				}
			}
		}
		m.maybeDeletePathLocked(path)
	}
	m.mu.Unlock()

	if pumpCleared {
		m.notifyStreamChange()
	}

	if shouldArmLazy {
		m.armLazyProbeGrace(path)
	}
}

func (m *Manager) releasePumpSlot(p *Pump) {
	p.mu.Lock()
	taken := p.teardown.slotTaken
	p.teardown.slotTaken = false
	p.mu.Unlock()

	if taken {
		m.releaseSlot()
	}
}

func fileIDMatches(target, actual int) bool {
	return target < 0 || actual == target || (actual <= 0 && target == 1)
}

// PathsForHashFile returns unique active or held virtual paths matching hash and fileID (or all files of hash if fileID < 0).
func (m *Manager) PathsForHashFile(hash string, fileID int) []string {
	if m == nil || hash == "" {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	var paths []string
	for path, ps := range m.state.paths {
		if path == "" || ps == nil {
			continue
		}
		if (ps.held && ps.hash == hash && fileIDMatches(fileID, ps.fileID)) ||
			(ps.pump != nil && ps.pump.Hash() == hash && fileIDMatches(fileID, ps.pump.FileID())) {
			paths = append(paths, path)
		}
	}
	return paths
}

// NotifyFileCorruption notifies active pumps for (hash, fileID) (or all files of hash if fileID < 0).
func (m *Manager) NotifyFileCorruption(hash string, fileID int, fileStart, fileEnd int64) {
	if m == nil || hash == "" {
		return
	}
	m.mu.RLock()
	var targets []*Pump
	for _, ps := range m.state.paths {
		if ps != nil && ps.pump != nil && ps.pump.Hash() == hash && fileIDMatches(fileID, ps.pump.FileID()) {
			targets = append(targets, ps.pump)
		}
	}
	m.mu.RUnlock()

	for _, p := range targets {
		p.OnCorruption(fileStart)
	}
}

// NotifyPieceCorruption notifies active pumps serving hash that bytes in [startByte, endByte] were invalidated.
func (m *Manager) NotifyPieceCorruption(hash string, startByte, endByte int64) {
	m.NotifyFileCorruption(hash, -1, startByte, endByte)
}
