package stream

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"strata/internal/cache"
	"strata/internal/policy"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

const (
	minSafeLeadBytes          = 4 << 20           // 4 MiB safe contiguous buffer ahead of player
	starvationHealthyPumpRate = 2.0 * 1024 * 1024 // 2 MB/s

	probeTimeout     = 45 * time.Second
	warmIdleTimeout  = 2 * time.Minute
	inferredTimeout  = 10 * time.Minute
	confirmedTimeout = 2 * time.Hour
)

// PumpConfig contains the configuration and external dependencies for a Pump.
type PumpConfig struct {
	Path              string
	Hash              string
	FileID            int
	FileOffset        int64
	Size              int64
	UsesWarmup        bool
	ReadAheadBudget   int64
	RewindGuardPct    int
	PieceLen          int64
	Cache             *cache.Store
	Reader            ChunkReader
	Swarm             *swarm.Engine
	Manager           *Manager
	PieceLengthSource PieceLengthSource
	Reacquirer        TorrentReacquirer

	IsConfirmed func() bool
	IsPaused    func(leadExceeded bool) bool
	IsStopped   func() bool
	PlayerRate  func() float64
	OnExit      func(reachedEOF bool)
}

type throttleLogMode int32

const (
	throttleModeUnconstrained throttleLogMode = iota
	throttleModeEngaged
	throttleModeBraking
	throttleModeBackpressure
)

type swarmStepResult struct {
	hardStop      bool
	stoppedParked bool
	isPaused      bool
	isStarving    bool
	revived       bool
	demandRate    float64
	diff          int64
	leadLimit     int64
	releaseLimit  int64
	leadBase      int64
	decision      policy.ThrottleDecision
	scanPause     time.Duration
}

// Pump runs a continuous background pre-buffering loop filling raCache from the torrent stream.
type Pump struct {
	cfg    PumpConfig
	reader ChunkReader

	budget         atomic.Int64
	rewindGuardPct atomic.Int32

	mu          sync.RWMutex
	playerOff   atomic.Int64
	lastActTime atomic.Int64 // UnixNano
	pumpedBytes atomic.Int64
	refCount    atomic.Int32

	ctrlMu            sync.Mutex
	appliedCtrl       swarm.ReaderSwarmControl
	hasAppliedCtrl    bool
	stoppedParked     bool
	appliedBraking    atomic.Bool
	lastAppliedPaused atomic.Bool
	warmupSkipOff     atomic.Int64

	downloadOff      atomic.Int64
	corruptRewind    atomic.Int64
	seekTarget       atomic.Int64
	pieceLen         atomic.Int64
	fileOffset       atomic.Int64
	bridge           *warmupBridge
	pieceProbeAt     atomic.Int64
	interruptPending atomic.Bool
	inReadAt         atomic.Bool

	throttleEngaged      atomic.Bool
	swarmThrottleEngaged atomic.Bool
	lastThrottlePct      atomic.Int32
	lastThrottleMode     atomic.Int32
	watchdogMu           sync.Mutex
	watchdog             *policy.StarvationWatchdog

	torrentGoneLogged atomic.Bool

	teardown struct {
		retiring   bool
		waiters    int32
		slotTaken  bool
		reachedEOF bool
	}

	teardownDone chan struct{}
	teardownOnce sync.Once

	ctx      context.Context
	cancel   context.CancelFunc
	doneChan chan struct{}
	wakeChan chan struct{}
}

// NewPump constructs a new Pump instance.
func NewPump(cfg PumpConfig) *Pump {
	if cfg.ReadAheadBudget <= 0 {
		cfg.ReadAheadBudget = policy.DefaultReadAheadBudget
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pump{
		cfg:          cfg,
		reader:       cfg.Reader,
		ctx:          ctx,
		cancel:       cancel,
		doneChan:     make(chan struct{}),
		wakeChan:     make(chan struct{}, 1),
		watchdog:     policy.NewStarvationWatchdog(60 * time.Second),
		teardownDone: make(chan struct{}),
		bridge:       newWarmupBridge(cfg.Cache, cfg.Manager),
	}
	p.playerOff.Store(-1)
	p.downloadOff.Store(-1)
	p.corruptRewind.Store(-1)
	p.seekTarget.Store(-1)
	p.fileOffset.Store(cfg.FileOffset)
	p.lastActTime.Store(time.Now().UnixNano())
	p.refCount.Store(1)
	p.budget.Store(cfg.ReadAheadBudget)
	if cfg.RewindGuardPct > 0 {
		p.rewindGuardPct.Store(int32(cfg.RewindGuardPct))
	}
	return p
}

func (p *Pump) getReader() ChunkReader {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	r := p.reader
	p.mu.RUnlock()
	return r
}

func (p *Pump) closeReader() {
	if p == nil {
		return
	}
	p.mu.Lock()
	rd := p.reader
	p.reader = nil
	p.mu.Unlock()
	if rd != nil {
		_ = rd.Close()
	}
}

// IsBackpressure reports whether the pump's reader currently has swarm backpressure active.
func (p *Pump) IsBackpressure() bool {
	if r := p.getReader(); r != nil {
		return r.IsBackpressure()
	}
	return false
}

// ReadAheadBudget returns the active L1 read-ahead budget in bytes for this pump.
func (p *Pump) ReadAheadBudget() int64 {
	if p != nil {
		if b := p.budget.Load(); b > 0 {
			return b
		}
	}
	return policy.DefaultReadAheadBudget
}

// RewindGuardPct returns the active rewind protection percentage for this pump.
func (p *Pump) RewindGuardPct() int {
	if p != nil {
		if pct := int(p.rewindGuardPct.Load()); pct > 0 {
			return pct
		}
	}
	return policy.DefaultRewindProtectionPct
}

// SetBudgetConfig updates the pump's read-ahead budget and rewind percentage live
// and wakes the pump loop so lead/backpressure limits are re-evaluated immediately.
func (p *Pump) SetBudgetConfig(budget int64, rewindPct int) {
	if p == nil {
		return
	}
	if budget > 0 {
		p.budget.Store(budget)
	}
	if rewindPct > 0 {
		p.rewindGuardPct.Store(int32(rewindPct))
	}
	p.wake()
}

// Path returns the virtual path of this pump.
func (p *Pump) Path() string { return p.cfg.Path }

// Hash returns the torrent's hash the pump streams.
func (p *Pump) Hash() string { return p.cfg.Hash }

// FileID returns the file ID within the torrent the pump streams.
func (p *Pump) FileID() int { return p.cfg.FileID }

// CurrentOffset returns the offset the pump is downloading, or -1 when it has not started yet.
func (p *Pump) CurrentOffset() int64 {
	return p.downloadOff.Load()
}

// OnCorruption records the earliest corrupted byte offset so the pump rewinds to re-fetch it.
func (p *Pump) OnCorruption(fileOff int64) {
	if p == nil || fileOff < 0 {
		return
	}
	if p.cfg.Size > 0 && fileOff >= p.cfg.Size {
		return
	}
	curOff := p.CurrentOffset()
	verified := p.isVerifiedStream()
	chunkSize := int64(policy.DefaultChunkSize)
	if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
		if cs := p.cfg.Cache.RAM().ChunkSize(p.cfg.Path); cs > 0 {
			chunkSize = cs
		}
	}
	// In STRICT mode, failures at or ahead of curOff are retried by the verified reader itself.
	if verified && curOff >= 0 && fileOff >= curOff {
		return
	}
	// In FAST mode, ignore failures strictly beyond the chunk currently being read.
	if !verified && curOff >= 0 && fileOff >= curOff+chunkSize {
		return
	}
	for {
		cur := p.corruptRewind.Load()
		if cur >= 0 && cur <= fileOff {
			break
		}
		if p.corruptRewind.CompareAndSwap(cur, fileOff) {
			break
		}
	}
	p.wake()
	if curOff >= 0 && (fileOff < curOff || (!verified && fileOff < curOff+chunkSize)) {
		if rd := p.getReader(); rd != nil && !p.interruptPending.Swap(true) {
			rd.Interrupt()
		}
	}
}

// RefCount returns the number of handles attached to this pump.
func (p *Pump) RefCount() int32 {
	return p.refCount.Load()
}

// AddRef increments the handle reference count.
func (p *Pump) AddRef() int32 {
	p.lastActTime.Store(time.Now().UnixNano())
	return p.refCount.Add(1)
}

// DecRef decrements the handle reference count.
func (p *Pump) DecRef() int32 {
	p.lastActTime.Store(time.Now().UnixNano())
	return p.refCount.Add(-1)
}

// Wake unblocks any pending sleep in the pump run loop.
func (p *Pump) Wake() {
	p.wake()
}

func (p *Pump) wake() {
	if p == nil || p.wakeChan == nil {
		return
	}
	select {
	case p.wakeChan <- struct{}{}:
	default:
	}
}

func (p *Pump) sleep(ctx context.Context, d time.Duration) {
	if p == nil {
		time.Sleep(d)
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-p.wakeChan:
	case <-t.C:
	}
}

func (p *Pump) resetWatchdog() {
	p.watchdogMu.Lock()
	if p.watchdog != nil {
		p.watchdog.Reset()
	}
	p.watchdogMu.Unlock()
}

func (p *Pump) effectiveTier() policy.SessionTier {
	if p.cfg.IsConfirmed != nil && p.cfg.IsConfirmed() {
		return policy.TierConfirmed
	}
	if p.cfg.Manager != nil {
		return p.cfg.Manager.SessionTier(p.cfg.Path)
	}
	if p.hasWatchingPlayer() {
		return policy.TierInferredSteady
	}
	return policy.TierProbe
}

func (p *Pump) atEOF(pumpOff int64) bool {
	if p == nil {
		return false
	}
	if p.ReachedEOF() {
		return true
	}
	return p.cfg.Size > 0 && pumpOff >= p.cfg.Size
}

func (p *Pump) hasSafeBufferLead(pumpOff, playerOff int64) bool {
	if playerOff < 0 {
		return false
	}
	need := int64(minSafeLeadBytes)
	if p.cfg.Size > 0 {
		rem := p.cfg.Size - playerOff
		if rem <= 0 {
			return true
		}
		if rem < need {
			need = rem
		}
	}
	if pumpOff-playerOff < need {
		return false
	}
	if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
		if p.cfg.Cache.RAM().HasContiguous(p.cfg.Path, playerOff, need) {
			return true
		}
	}
	if p.cfg.UsesWarmup && p.cfg.Hash != "" && p.bridge.covers(p.cfg.Hash, p.cfg.FileID, playerOff, playerOff+need) {
		return true
	}
	return false
}

func (p *Pump) evaluateStarvation(now time.Time, pumpOff, playerOff int64) (shouldRevive, isStarving bool, pumpRate, playerRate float64) {
	if p.atEOF(pumpOff) {
		p.watchdogMu.Lock()
		if p.watchdog == nil {
			p.watchdog = policy.NewStarvationWatchdog(60 * time.Second)
		}
		p.watchdog.Record(now, pumpOff, playerOff)
		pumpRate, playerRate, _, _ = p.watchdog.Rates()
		p.watchdogMu.Unlock()
		return false, false, pumpRate, playerRate
	}
	leadBytes := pumpOff - playerOff
	if leadBytes < 0 {
		leadBytes = 0
	}
	tier := p.effectiveTier()
	eligible := tier == policy.TierConfirmed || tier == policy.TierInferredSteady
	maxRate := policy.BulkRateThreshold(p.cfg.Size)
	safeBuffered := p.hasSafeBufferLead(pumpOff, playerOff)

	p.watchdogMu.Lock()
	if p.watchdog == nil {
		p.watchdog = policy.NewStarvationWatchdog(60 * time.Second)
	}
	p.watchdog.Record(now, pumpOff, playerOff)
	if safeBuffered {
		pumpRate, playerRate, _, _ = p.watchdog.Rates()
	} else {
		shouldRevive, pumpRate, playerRate = p.watchdog.CheckWithBulkLimit(eligible, now, leadBytes, maxRate)
		if shouldRevive && pumpRate >= starvationHealthyPumpRate {
			shouldRevive = false
		}
	}

	isStarving = !safeBuffered && (shouldRevive || p.watchdog.IsStarving(now, leadBytes))
	p.watchdogMu.Unlock()
	return shouldRevive, isStarving, pumpRate, playerRate
}

func (p *Pump) currentDemandRate() float64 {
	if p.cfg.PlayerRate != nil {
		if rate := p.cfg.PlayerRate(); rate > 0 {
			return rate
		}
	}
	p.watchdogMu.Lock()
	var playerRate float64
	if p.watchdog != nil {
		_, playerRate, _, _ = p.watchdog.Rates()
	}
	p.watchdogMu.Unlock()
	return playerRate
}

func (p *Pump) reconcileSwarm(now time.Time, chunkSize int64, allowScanThrottle bool) swarmStepResult {
	if p == nil {
		return swarmStepResult{}
	}
	p.ctrlMu.Lock()
	defer p.ctrlMu.Unlock()

	rd := p.getReader()
	if rd == nil {
		return swarmStepResult{}
	}

	base := filepath.Base(p.cfg.Path)
	var logger *logging.Logger
	if p.cfg.Manager != nil {
		logger = p.cfg.Manager.logger
	}
	if chunkSize <= 0 {
		chunkSize = policy.DefaultChunkSize
		if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
			if cs := p.cfg.Cache.RAM().ChunkSize(p.cfg.Path); cs > 0 {
				chunkSize = cs
			}
		}
	}

	// Branch 1: Playback stopped — release reader control and park synchronously.
	if isStopped := p.cfg.IsStopped != nil && p.cfg.IsStopped(); isStopped {
		ctrl := swarm.ReaderSwarmControl{}
		bpChanged := rd.ApplyControl(ctrl)
		p.appliedCtrl = ctrl
		p.hasAppliedCtrl = true
		p.appliedBraking.Store(false)
		p.lastAppliedPaused.Store(false)
		p.swarmThrottleEngaged.Store(false)
		p.lastThrottlePct.Store(0)
		p.lastThrottleMode.Store(int32(throttleModeUnconstrained))
		if !p.stoppedParked {
			p.stoppedParked = true
			if bpChanged && logger != nil {
				logger.Printf("[SwarmBackpressure] OFF for %s: playback stopped (parked for grace)", base)
			}
			rd.Interrupt()
		}
		return swarmStepResult{stoppedParked: true}
	}
	p.stoppedParked = false

	offset := p.downloadOff.Load()
	if offset < 0 {
		offset = 0
	}
	curPlayer, _ := p.currentPlayer()
	effectivePlayer := curPlayer
	if effectivePlayer < 0 {
		effectivePlayer = 0
	}
	if p.cfg.Cache != nil {
		p.cfg.Cache.SetPlayhead(p.cfg.Path, effectivePlayer)
	}
	var warmupCov int64
	if p.cfg.UsesWarmup && p.cfg.Hash != "" {
		warmupCov = p.bridge.coverage(p.cfg.Hash, p.cfg.FileID)
	}
	leadBase := max(effectivePlayer, p.warmupSkipOff.Load())
	leadBytes := max(int64(0), offset-leadBase)

	// Branch 2: StarvationWatchdog revival.
	shouldRevive, isStarving, pumpRate, playerRate := p.evaluateStarvation(now, offset, effectivePlayer)
	if shouldRevive {
		ctrl := swarm.ReaderSwarmControl{Priority: true}
		rd.ApplyControl(ctrl)
		p.appliedCtrl = ctrl
		p.hasAppliedCtrl = true
		p.appliedBraking.Store(false)
		p.lastAppliedPaused.Store(false)
		p.swarmThrottleEngaged.Store(false)
		p.lastThrottlePct.Store(0)
		p.lastThrottleMode.Store(int32(throttleModeUnconstrained))
		rd.ResetShield()
		rd.Interrupt()
		demandRate := p.currentDemandRate()
		if demandRate <= 0 {
			demandRate = playerRate
		}
		rd.UpdatePriorityWindow(effectivePlayer, warmupCov, offset, p.cfg.Size)
		rd.SetDeadlineState(effectivePlayer, demandRate, false)
		p.wake()
		if logger != nil {
			logger.Printf("[StarvationWatchdog] Revival for %s: pump %dMB vs player %dMB (rates %.1f/%.1f MB/s) — interrupt+shield reset",
				filepath.Base(p.cfg.Path), offset>>20, effectivePlayer>>20, pumpRate/(1024*1024), playerRate/(1024*1024))
		}
		leadLimit, releaseLimit := p.leadLimits(chunkSize, demandRate)
		return swarmStepResult{
			isStarving:   true,
			revived:      true,
			demandRate:   demandRate,
			diff:         leadBytes,
			leadLimit:    leadLimit,
			releaseLimit: releaseLimit,
			leadBase:     leadBase,
		}
	}

	tier := p.effectiveTier()
	var demandRate float64
	if p.cfg.PlayerRate != nil {
		demandRate = p.cfg.PlayerRate()
	}
	if demandRate <= 0 && playerRate > 0 {
		demandRate = playerRate
	}
	leadLimit, releaseLimit := p.leadLimits(chunkSize, demandRate)

	// Branch 3: Unconfirmed session with 0 active handles — hard-stop with Priority=false.
	if tier != policy.TierConfirmed && p.refCount.Load() <= 0 {
		ctrl := swarm.ReaderSwarmControl{
			RateLimitKB:  0,
			Braking:      true,
			Backpressure: true,
			Priority:     false,
		}
		bpChanged := rd.ApplyControl(ctrl)
		p.appliedCtrl = ctrl
		p.hasAppliedCtrl = true
		p.appliedBraking.Store(true)
		p.lastAppliedPaused.Store(true)
		p.swarmThrottleEngaged.Store(true)
		p.lastThrottlePct.Store(-100)
		p.lastThrottleMode.Store(int32(throttleModeBackpressure))
		rd.UpdatePriorityWindow(effectivePlayer, warmupCov, offset, p.cfg.Size)
		rd.SetDeadlineState(effectivePlayer, demandRate, true)
		if bpChanged && logger != nil {
			logger.Printf("[SwarmBackpressure] ON for %s: unconfirmed (%s) with 0 active handles (lead %dMB)",
				base, tier, leadBytes>>20)
		}
		return swarmStepResult{
			hardStop:     true,
			isPaused:     true,
			demandRate:   demandRate,
			diff:         leadBytes,
			leadLimit:    leadLimit,
			releaseLimit: releaseLimit,
			leadBase:     leadBase,
		}
	}

	hasBufLead := p.hasSafeBufferLead(offset, effectivePlayer)
	isPaused := p.cfg.IsPaused != nil && p.cfg.IsPaused(hasBufLead)
	if demandRate <= 0 && leadBytes >= leadLimit/2 && p.playerWatching() && !isPaused && !isStarving {
		demandRate = policy.DefaultFallbackPlayerRate
	}

	bpActive := rd.IsBackpressure()
	prevEngaged := p.swarmThrottleEngaged.Load()
	prevPct := int(p.lastThrottlePct.Load())
	decision := policy.ThrottleForStable(demandRate, leadBytes, leadLimit, releaseLimit, isStarving, isPaused, bpActive, prevEngaged, prevPct, chunkSize)

	var scanPause time.Duration
	if allowScanThrottle {
		scanPause = scanThrottlePause(p.pumpedBytes.Load(), p.playerWatching())
		if scanPause > 0 {
			if p.throttleEngaged.CompareAndSwap(false, true) {
				if logger != nil {
					logger.Printf("[Pump] Background-scan throttle engaged for %s (%.1fMB pumped, no player)",
						base, float64(p.pumpedBytes.Load())/(1<<20))
				}
			}
		} else if p.throttleEngaged.Swap(false) {
			if logger != nil {
				logger.Printf("[Pump] Background-scan throttle released for %s", base)
			}
		}
	}

	// Branch 4: HardStop.
	if decision.HardStop {
		ctrl := swarm.ReaderSwarmControl{
			RateLimitKB:  0,
			Braking:      true,
			Backpressure: true,
			Priority:     true,
		}
		bpChanged := rd.ApplyControl(ctrl)
		p.appliedCtrl = ctrl
		p.hasAppliedCtrl = true
		p.appliedBraking.Store(true)
		p.lastAppliedPaused.Store(isPaused)
		p.swarmThrottleEngaged.Store(true)
		p.lastThrottlePct.Store(int32(decision.DisplayPct))
		p.lastThrottleMode.Store(int32(throttleModeBackpressure))
		rd.UpdatePriorityWindow(effectivePlayer, warmupCov, offset, p.cfg.Size)
		rd.SetDeadlineState(effectivePlayer, demandRate, isPaused)
		if bpChanged && logger != nil {
			if leadBytes < leadLimit {
				logger.Printf("[SwarmBackpressure] ON for %s: paused at lead %dMB (next %dMB chunk exceeds limit %dMB)",
					base, leadBytes>>20, chunkSize>>20, leadLimit>>20)
			} else {
				logger.Printf("[SwarmBackpressure] ON for %s: lead %dMB >= limit %dMB",
					base, leadBytes>>20, leadLimit>>20)
			}
		}
		return swarmStepResult{
			hardStop:     true,
			isPaused:     isPaused,
			isStarving:   isStarving,
			demandRate:   demandRate,
			diff:         leadBytes,
			leadLimit:    leadLimit,
			releaseLimit: releaseLimit,
			leadBase:     leadBase,
			decision:     decision,
			scanPause:    scanPause,
		}
	}

	// Branch 5: Normal streaming / proportional throttle.
	nextRateKB := decision.RateLimitKB
	if p.hasAppliedCtrl && !bpActive && !shouldApplyRateLimit(p.appliedCtrl.RateLimitKB, nextRateKB) {
		nextRateKB = p.appliedCtrl.RateLimitKB
	}
	ctrl := swarm.ReaderSwarmControl{
		RateLimitKB:  nextRateKB,
		Braking:      decision.IsBraking(),
		Backpressure: false,
		Priority:     true,
	}
	bpChanged := rd.ApplyControl(ctrl)
	p.appliedCtrl = ctrl
	p.hasAppliedCtrl = true
	p.appliedBraking.Store(ctrl.Braking)
	p.lastAppliedPaused.Store(isPaused)
	if bpActive && bpChanged && logger != nil {
		if decision.Engaged {
			logger.Printf("[SwarmBackpressure] OFF for %s: lead %dMB <= release %dMB (applying SwarmThrottle %+d%%, cap %d KB/s)",
				base, leadBytes>>20, releaseLimit>>20, decision.DisplayPct, decision.RateLimitKB)
		} else {
			logger.Printf("[SwarmBackpressure] OFF for %s: lead %dMB <= release %dMB (unconstrained)",
				base, leadBytes>>20, releaseLimit>>20)
		}
	}
	p.swarmThrottleEngaged.Store(decision.Engaged)
	p.lastThrottlePct.Store(int32(decision.DisplayPct))
	nextMode := throttleModeUnconstrained
	if decision.Engaged {
		if decision.DisplayPct < 0 {
			nextMode = throttleModeBraking
		} else {
			nextMode = throttleModeEngaged
		}
	}
	prevMode := throttleLogMode(p.lastThrottleMode.Swap(int32(nextMode)))
	if logger != nil {
		if nextMode != prevMode {
			if !(bpActive && bpChanged) {
				if decision.Engaged {
					logger.Printf("[SwarmThrottle] %+d%% for %s: lead %dMB, cap %d KB/s, demand %.1f KB/s",
						decision.DisplayPct, base, leadBytes>>20, decision.RateLimitKB, demandRate/1024.0)
				} else {
					logger.Printf("[SwarmThrottle] unconstrained for %s: lead %dMB", base, leadBytes>>20)
				}
			}
		} else if decision.Engaged && decision.DisplayPct != prevPct {
			logger.Debugf("[SwarmThrottle] %+d%% for %s: lead %dMB, cap %d KB/s, demand %.1f KB/s",
				decision.DisplayPct, base, leadBytes>>20, decision.RateLimitKB, demandRate/1024.0)
		}
	}
	rd.UpdatePriorityWindow(effectivePlayer, warmupCov, offset, p.cfg.Size)
	rd.SetDeadlineState(effectivePlayer, demandRate, isPaused)
	return swarmStepResult{
		isPaused:     isPaused,
		isStarving:   isStarving,
		demandRate:   demandRate,
		diff:         leadBytes,
		leadLimit:    leadLimit,
		releaseLimit: releaseLimit,
		leadBase:     leadBase,
		decision:     decision,
		scanPause:    scanPause,
	}
}

func (p *Pump) clearSwarmControl() {
	if p == nil {
		return
	}
	p.ctrlMu.Lock()
	defer p.ctrlMu.Unlock()

	rd := p.getReader()
	wasBP := rd != nil && rd.IsBackpressure()
	if rd != nil {
		rd.ClearControl()
	}
	p.appliedCtrl = swarm.ReaderSwarmControl{}
	p.hasAppliedCtrl = false
	p.stoppedParked = false
	p.appliedBraking.Store(false)
	p.lastAppliedPaused.Store(false)
	p.swarmThrottleEngaged.Store(false)
	p.lastThrottlePct.Store(0)
	p.lastThrottleMode.Store(int32(throttleModeUnconstrained))
	if wasBP && p.cfg.Manager != nil && p.cfg.Manager.logger != nil {
		p.cfg.Manager.logger.Printf("[SwarmBackpressure] OFF for %s: pump ended", filepath.Base(p.cfg.Path))
	}
}

func (p *Pump) invalidateAppliedControl() {
	if p == nil {
		return
	}
	p.ctrlMu.Lock()
	p.hasAppliedCtrl = false
	p.ctrlMu.Unlock()
}

func (p *Pump) SyncDeadlineState() {
	p.reconcileSwarm(time.Now(), 0, false)
}

// UpdatePlayerOffset records a player position reported by a reader.
func (p *Pump) UpdatePlayerOffset(off int64) {
	now := time.Now()
	p.lastActTime.Store(now.UnixNano())
	p.playerOff.Store(off)
	if p.cfg.Cache != nil {
		p.cfg.Cache.SetPlayhead(p.cfg.Path, off)
	}
	pumpOff := p.CurrentOffset()
	if p.atEOF(pumpOff) {
		if off >= 0 {
			p.watchdogMu.Lock()
			if p.watchdog != nil {
				p.watchdog.Record(now, pumpOff, off)
			}
			p.watchdogMu.Unlock()
			if p.cfg.Manager != nil {
				p.cfg.Manager.PlayerOffset(p.cfg.Path)
			}
		}
		return
	}
	if pumpOff >= 0 && off >= 0 {
		rd := p.getReader()
		currentLead := pumpOff - off
		bpTrigger := rd != nil && rd.IsBackpressure() && (currentLead < policy.DefaultChunkSize || currentLead <= p.releaseLimit())
		brakingTrigger := p.appliedBraking.Load() && currentLead <= p.equilibriumLimit()
		resumeTrigger := p.lastAppliedPaused.Load()
		lowBufferTrigger := !p.hasSafeBufferLead(pumpOff, off)
		if bpTrigger {
			p.wake()
		}
		if bpTrigger || brakingTrigger || resumeTrigger || lowBufferTrigger {
			p.reconcileSwarm(now, 0, false)
		} else {
			p.watchdogMu.Lock()
			if p.watchdog != nil {
				p.watchdog.Record(now, pumpOff, off)
			}
			p.watchdogMu.Unlock()
		}
	} else if pumpOff < 0 {
		if rd := p.getReader(); rd != nil && rd.IsBackpressure() {
			p.wake()
		}
	}
}

func (p *Pump) leadLimits(chunkSize int64, demandRate float64) (leadLimit, releaseLimit int64) {
	rewindPct := int64(p.RewindGuardPct())
	if rewindPct <= 0 {
		rewindPct = policy.DefaultRewindProtectionPct
	}
	if chunkSize <= 0 {
		chunkSize = policy.DefaultChunkSize
		if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
			if cs := p.cfg.Cache.RAM().ChunkSize(p.cfg.Path); cs > 0 {
				chunkSize = cs
			}
		}
	}
	full := policy.CalculatePumpLeadLimit(p.ReadAheadBudget(), chunkSize, rewindPct)
	lead := policy.EffectiveLeadLimit(p.effectiveTier(), p.refCount.Load(), demandRate, full)
	return lead, lead * 7 / 10
}

func (p *Pump) leadLimitBytes() int64 {
	demandRate := float64(0)
	if p.cfg.PlayerRate != nil {
		demandRate = p.cfg.PlayerRate()
	}
	lead, _ := p.leadLimits(0, demandRate)
	return lead
}

func (p *Pump) releaseLimit() int64 {
	return p.leadLimitBytes() * 7 / 10
}

func (p *Pump) equilibriumLimit() int64 {
	return p.leadLimitBytes() * 65 / 100
}

// PlayerOffset returns the last recorded player offset.
func (p *Pump) PlayerOffset() int64 {
	return p.playerOff.Load()
}

// PumpedBytes returns the number of bytes the pump has read since the last re-anchor.
func (p *Pump) PumpedBytes() int64 {
	return p.pumpedBytes.Load()
}

// WarmupSkipOffset returns the initial offset skipped due to SSD warmup head coverage.
func (p *Pump) WarmupSkipOffset() int64 {
	return p.warmupSkipOff.Load()
}

// EffectiveOffset returns the pending seek target if set, or the current download offset.
func (p *Pump) EffectiveOffset() int64 {
	if st := p.seekTarget.Load(); st >= 0 {
		return st
	}
	return p.downloadOff.Load()
}

func (p *Pump) currentPlayer() (int64, bool) {
	if p.cfg.Manager != nil {
		if off, ok := p.cfg.Manager.PlayerOffset(p.cfg.Path); ok {
			p.playerOff.Store(off)
			return off, true
		}
	}
	off := p.playerOff.Load()
	return off, off >= 0
}

func (p *Pump) hasWatchingPlayer() bool {
	if p.cfg.Manager == nil {
		return false
	}
	return p.cfg.Manager.HasWatchingPlayer(p.cfg.Path)
}

func (p *Pump) playerWatching() bool {
	if p.cfg.IsConfirmed != nil && p.cfg.IsConfirmed() {
		return true
	}
	return p.hasWatchingPlayer()
}

// ThrottleStatus returns whether throttling is engaged and the active signed throttle percentage across active pumps.
func (p *Pump) ThrottleStatus() (bool, int) {
	if p == nil {
		return false, 0
	}
	pct := int(p.lastThrottlePct.Load())
	engaged := p.throttleEngaged.Load() || p.swarmThrottleEngaged.Load()
	if !engaged && p.IsBackpressure() {
		engaged = true
		if pct == 0 {
			pct = -100
		}
	}
	return engaged, pct
}

// IsSwarmBraking reports whether the pump is intentionally braking the swarm below player consumption rate.
func (p *Pump) IsSwarmBraking() bool {
	return p != nil && (p.appliedBraking.Load() || p.throttleEngaged.Load())
}

func (p *Pump) idleTimeout() time.Duration {
	switch p.effectiveTier() {
	case policy.TierConfirmed:
		return confirmedTimeout
	case policy.TierInferredSteady:
		return inferredTimeout
	case policy.TierInferredWarm:
		return warmIdleTimeout
	default:
		return probeTimeout
	}
}

// MarkRetiring marks the pump as being torn down.
func (p *Pump) MarkRetiring() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.teardown.retiring {
		return false
	}
	p.teardown.retiring = true
	return true
}

// ClearRetiring unmarks a pump whose teardown did not happen.
func (p *Pump) ClearRetiring() {
	p.mu.Lock()
	p.teardown.retiring = false
	p.mu.Unlock()
}

// IsRetiring reports whether the pump is being torn down.
func (p *Pump) IsRetiring() bool {
	p.mu.RLock()
	v := p.teardown.retiring
	p.mu.RUnlock()
	return v
}

// AddWaiter registers an acquisition that waits for this pump's teardown.
func (p *Pump) AddWaiter() {
	p.mu.Lock()
	p.teardown.waiters++
	p.mu.Unlock()
}

// DropWaiter unregisters a waiting acquisition.
func (p *Pump) DropWaiter() {
	p.mu.Lock()
	p.teardown.waiters--
	p.mu.Unlock()
}

// Waiters returns the number of acquisitions waiting for the teardown.
func (p *Pump) Waiters() int32 {
	p.mu.RLock()
	v := p.teardown.waiters
	p.mu.RUnlock()
	return v
}

// TeardownDone returns the channel that is closed when the teardown of this pump is over.
func (p *Pump) TeardownDone() <-chan struct{} {
	return p.teardownDone
}

// FinishTeardown releases the acquisitions waiting for the teardown.
func (p *Pump) FinishTeardown() {
	p.teardownOnce.Do(func() { close(p.teardownDone) })
}

// ReachedEOF reports whether the pump completed fetching the whole file.
func (p *Pump) ReachedEOF() bool {
	p.mu.RLock()
	v := p.teardown.reachedEOF
	p.mu.RUnlock()
	return v
}

// Start launches the background pump goroutine.
func (p *Pump) Start() {
	p.mu.Lock()
	if p.reader == nil && p.cfg.Swarm != nil && p.cfg.Hash != "" {
		sr := p.cfg.Swarm.NewStreamReader(p.cfg.Hash, p.cfg.FileID, p.cfg.Size)
		if p.cfg.PieceLen > 0 {
			sr.SetPieceLen(p.cfg.PieceLen)
		}
		p.reader = sr
	} else if p.reader != nil && p.cfg.PieceLen > 0 && p.reader.PieceLen() != p.cfg.PieceLen {
		p.reader.SetPieceLen(p.cfg.PieceLen)
	}
	ctx := p.ctx
	done := p.doneChan
	p.mu.Unlock()
	go p.run(ctx, done)
}

// Stop signals the pump to terminate and waits for completion.
func (p *Pump) Stop() {
	p.mu.Lock()
	cancel := p.cancel
	done := p.doneChan
	rd := p.reader
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if rd != nil {
		rd.Interrupt()
	}
	if done != nil {
		<-done
	}
	p.closeReader()
}

// Interrupt unblocks the in-flight chunk read so the pump can re-target.
func (p *Pump) Interrupt() {
	rd := p.getReader()
	if rd == nil {
		return
	}
	if p.interruptPending.Swap(true) {
		return
	}
	rd.Interrupt()
}

// Park interrupts any in-flight chunk read without resetting AdaptiveShield,
// reconciles swarm control synchronously, and wakes the pump so it immediately
// observes stopped or unreferenced state.
func (p *Pump) Park() {
	if p == nil {
		return
	}
	if rd := p.getReader(); rd != nil {
		p.interruptPending.Store(true)
		rd.Interrupt()
	}
	p.reconcileSwarm(time.Now(), 0, false)
	p.wake()
}

// InterruptAndSeek re-targets the pump at targetOff.
func (p *Pump) InterruptAndSeek(targetOff int64) {
	p.resetWatchdog()
	p.lastActTime.Store(time.Now().UnixNano())
	p.playerOff.Store(targetOff)
	if p.cfg.Cache != nil {
		p.cfg.Cache.SetPlayhead(p.cfg.Path, targetOff)
	}
	p.seekTarget.Store(targetOff)
	p.Interrupt()

	p.ctrlMu.Lock()
	if rd := p.getReader(); rd != nil {
		ctrl := swarm.ReaderSwarmControl{Priority: true}
		rd.ApplyControl(ctrl)
		p.appliedCtrl = ctrl
		p.hasAppliedCtrl = true
		p.appliedBraking.Store(false)
		p.lastAppliedPaused.Store(false)
		p.swarmThrottleEngaged.Store(false)
		p.lastThrottlePct.Store(0)
		effOff := max(int64(0), targetOff)
		var warmupCov int64
		if p.cfg.UsesWarmup && p.cfg.Hash != "" {
			warmupCov = p.bridge.coverage(p.cfg.Hash, p.cfg.FileID)
		}
		rd.UpdatePriorityWindow(effOff, warmupCov, effOff, p.cfg.Size)
		rd.SetDeadlineState(effOff, p.currentDemandRate(), false)
	}
	p.ctrlMu.Unlock()

	p.wake()

	if p.ReachedEOF() && targetOff < p.cfg.Size {
		inCache := false
		if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
			chunkSize := p.cfg.Cache.RAM().ChunkSize(p.cfg.Path)
			checkEnd := targetOff + chunkSize
			if checkEnd > p.cfg.Size {
				checkEnd = p.cfg.Size
			}
			if checkEnd > targetOff && p.cfg.Cache.RAM().Covered(p.cfg.Path, targetOff, checkEnd-1) {
				inCache = true
			}
		}
		if !inCache {
			if p.restart(targetOff) && p.cfg.Manager != nil {
				p.cfg.Manager.pauseGrace(p.cfg.Path)
			}
		}
	}
}

func (p *Pump) restart(targetOff int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.teardown.reachedEOF || p.teardown.retiring {
		return false
	}

	if p.cfg.Manager != nil && p.cfg.Manager.closing.Load() {
		return false
	}

	if p.cfg.Manager != nil {
		if !p.cfg.Manager.acquireSlot() {
			return false
		}
	}
	p.teardown.slotTaken = true
	p.teardown.reachedEOF = false
	if p.reader == nil && p.cfg.Swarm != nil && p.cfg.Hash != "" {
		sr := p.cfg.Swarm.NewStreamReader(p.cfg.Hash, p.cfg.FileID, p.cfg.Size)
		if p.cfg.PieceLen > 0 {
			sr.SetPieceLen(p.cfg.PieceLen)
		}
		p.reader = sr
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	p.ctx = ctx
	p.cancel = cancel
	p.doneChan = done
	select {
	case <-p.wakeChan:
	default:
	}
	p.playerOff.Store(targetOff)
	p.downloadOff.Store(targetOff)
	go p.run(ctx, done)
	return true
}

func (p *Pump) reacquireTorrent() {
	if p.cfg.Reacquirer == nil || p.cfg.Hash == "" {
		return
	}
	p.cfg.Reacquirer.ReacquireTorrent(p.cfg.Hash)
	if p.torrentGoneLogged.CompareAndSwap(false, true) {
		if p.cfg.Manager != nil && p.cfg.Manager.logger != nil {
			p.cfg.Manager.logger.Printf("[Pump] Torrent %s is gone: the chunk is re-read from the same offset",
				shortHash(p.cfg.Hash))
		}
	}
}

func shortHash(hash string) string {
	if len(hash) <= 8 {
		return hash
	}
	return hash[:8]
}

func isVerifiedStream(eng *swarm.Engine, hash string) bool {
	if eng != nil {
		return !eng.IsTorrentResponsive(hash)
	}
	return true
}

func (p *Pump) isVerifiedStream() bool {
	return isVerifiedStream(p.cfg.Swarm, p.cfg.Hash)
}
