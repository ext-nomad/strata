package stream

import (
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"strata/internal/policy"
)

const (
	graceProbeDuration     = 5 * time.Second
	graceWarmDuration      = 20 * time.Second
	graceConfirmedDuration = 2 * time.Minute
)

func graceDuration(confirmedPlayback bool) time.Duration {
	if confirmedPlayback {
		return graceConfirmedDuration
	}
	return graceProbeDuration
}

func graceDurationForTier(tier policy.SessionTier) time.Duration {
	switch tier {
	case policy.TierConfirmed, policy.TierInferredSteady:
		return graceDuration(true)
	case policy.TierInferredWarm:
		return graceWarmDuration
	default:
		return graceDuration(false)
	}
}

type graceEntry struct {
	mu        sync.Mutex
	timer     *time.Timer
	deadline  time.Time
	remaining time.Duration
	duration  time.Duration
	pos       int64
	posKnown  bool
	paused    bool
	gen       uint64
}

func (e *graceEntry) snapshotAt(now time.Time) (deadline time.Time, remaining time.Duration, pos int64, posKnown bool, dur time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.paused {
		rem := max(time.Duration(0), e.remaining)
		return now.Add(rem), rem, e.pos, e.posKnown, e.duration
	}
	rem := max(time.Duration(0), e.deadline.Sub(now))
	return e.deadline, rem, e.pos, e.posKnown, e.duration
}

func (e *graceEntry) graceDuration() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.duration
}

func (e *graceEntry) stopTimer() {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gen++
	if e.timer != nil {
		e.timer.Stop()
	}
}

func (e *graceEntry) pauseAndStop() {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.paused {
		rem := time.Until(e.deadline)
		if rem < 0 {
			rem = 0
		}
		e.remaining = rem
		e.paused = true
	}
	e.gen++
	if e.timer != nil {
		e.timer.Stop()
	}
}

func (e *graceEntry) arm(deadline time.Time, remaining, dur time.Duration, pos int64, posKnown bool, onFire func(gen uint64)) {
	if e == nil {
		return
	}
	if remaining < 0 {
		remaining = 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.deadline = deadline
	e.remaining = remaining
	e.duration = dur
	e.pos = pos
	e.posKnown = posKnown
	e.paused = false
	e.gen++
	gen := e.gen
	if e.timer != nil {
		e.timer.Stop()
	}
	e.timer = time.AfterFunc(remaining, func() {
		onFire(gen)
	})
}

func (e *graceEntry) isCurrentGen(gen uint64) bool {
	if e == nil {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return !e.paused && e.gen == gen
}

func (e *graceEntry) isPaused() bool {
	if e == nil {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.paused
}

func (m *Manager) armGraceWithTier(path string, p *Pump, tier policy.SessionTier) {
	if p == nil {
		return
	}

	if m.playback != nil {
		otherActive := m.hasOtherActivePlayback(path)
		if ps, ok := m.playback.Get(path); ok && ps.GetStopped() && otherActive {
			if m.logger != nil {
				m.logger.Printf("[Pump] Skipping grace for stopped %s: another playback session is active", filepath.Base(path))
			}
			m.spawnTeardown(func() { m.expireGrace(path, p, nil, 0) })
			return
		}
	}

	now := time.Now()
	graceDur := graceDurationForTier(tier)
	if m.graceOverride > 0 {
		graceDur = m.graceOverride
	}
	base := filepath.Base(path)

	if lastOff := p.playerOff.Load(); lastOff > 0 {
		m.commitPlayerPosition(path, lastOff, p.cfg.Size, false)
	}

	maxForwardStep := int64(0)
	if tier != policy.TierConfirmed {
		maxForwardStep = policy.DefaultReadAheadBudget
		if p.cfg.ReadAheadBudget > 0 {
			maxForwardStep = p.cfg.ReadAheadBudget
		}
	}

	curPos, hasCur := m.publishedPosition(path)

	m.mu.Lock()
	st := m.state.paths[path]
	if m.closing.Load() || st == nil || st.refs > 0 || st.pump != p || p.IsRetiring() {
		m.mu.Unlock()
		return
	}

	entry := st.grace
	if entry == nil {
		deadline, _, _ := policy.DecideGraceBounded(now, time.Time{}, 0, false, curPos, hasCur, graceDur, maxForwardStep)
		rem := max(time.Duration(0), deadline.Sub(now))
		e := &graceEntry{}
		e.arm(deadline, rem, graceDur, curPos, hasCur, func(gen uint64) {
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
			m.expireGrace(path, p, e, e.graceDuration())
		})
		st.grace = e
		m.mu.Unlock()
		if m.logger != nil {
			m.logger.Printf("Last handle closed: Shared Pump entering %v grace period for %s", graceDur, base)
			m.logger.Printf("[RaCache] Retaining cache during %v grace period for: %s", graceDur, base)
		}
		return
	}

	prevDeadline, _, prevPos, hasPrev, prevDur := entry.snapshotAt(now)
	deadline, reArmed, reason := policy.DecideGraceBounded(now, prevDeadline, prevPos, hasPrev, curPos, hasCur, graceDur, maxForwardStep)
	onFire := func(gen uint64) {
		if !entry.isCurrentGen(gen) {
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

		if !entry.isCurrentGen(gen) {
			return
		}
		m.expireGrace(path, p, entry, entry.graceDuration())
	}

	var logMsg string
	switch {
	case reArmed:
		remaining := max(time.Duration(0), deadline.Sub(now))
		entry.arm(deadline, remaining, graceDur, curPos, hasCur, onFire)
		if m.logger != nil {
			logMsg = fmt.Sprintf("[Pump] Grace re-armed for %s: player advanced (%dMB -> %dMB), new deadline %v",
				base, prevPos>>20, curPos>>20, remaining.Round(time.Second))
		}
	case reason == policy.GraceReasonArmed:
		remaining := max(time.Duration(0), deadline.Sub(now))
		entry.arm(deadline, remaining, graceDur, curPos, hasCur, onFire)
	default:
		remaining := max(time.Duration(0), deadline.Sub(now))
		entry.arm(deadline, remaining, prevDur, curPos, hasCur, onFire)
		if m.logger != nil {
			logMsg = fmt.Sprintf("[Pump] Grace resumed for %s: %v left of the %v grace (no progress: pos=%dMB)",
				base, remaining.Round(time.Second), prevDur, curPos>>20)
		}
	}
	m.mu.Unlock()

	if logMsg != "" && m.logger != nil {
		m.logger.Print(logMsg)
	}
}

func (m *Manager) pauseGraceLocked(ps *pathState) {
	if ps != nil && ps.grace != nil {
		ps.grace.pauseAndStop()
	}
}

func (m *Manager) pauseGrace(path string) {
	m.mu.Lock()
	m.pauseGraceLocked(m.state.paths[path])
	m.mu.Unlock()
}

func (m *Manager) expireGrace(path string, p *Pump, entry *graceEntry, duration time.Duration) {
	if p == nil {
		return
	}

	m.mu.Lock()
	st := m.state.paths[path]
	if st == nil || st.pump != p || st.refs > 0 {
		m.mu.Unlock()
		return
	}
	if entry != nil && (st.grace != entry || entry.isPaused()) {
		m.mu.Unlock()
		return
	}
	if !p.MarkRetiring() {
		m.mu.Unlock()
		return
	}
	if st.grace != nil {
		st.grace.pauseAndStop()
		st.grace = nil
	}
	m.mu.Unlock()

	base := filepath.Base(path)
	defer p.FinishTeardown()

	// 1. Stop pump first
	p.Stop()
	m.releasePumpSlot(p)

	m.mu.Lock()
	yielded := p.Waiters() > 0
	st = m.state.paths[path]
	foreign := st != nil && st.pump != nil && st.pump != p
	heldByRefs := st != nil && st.refs > 0
	if st != nil && st.pump == p {
		st.pump = nil
	}
	shouldRelease := !yielded && !foreign && !heldByRefs && (st == nil || st.grace == nil)
	var decision TorrentDecision
	var held bool
	if shouldRelease && st != nil {
		st.playerPosition = 0
		st.pathTier = policy.TierProbe
		decision, held = m.consumeHoldingLocked(path)
	}
	m.maybeDeletePathLocked(path)
	m.mu.Unlock()

	if m.logger != nil {
		switch {
		case yielded:
			m.logger.Printf("[Pump] Teardown yielded for %s: a re-attach is waiting", base)
		case foreign:
			m.logger.Printf("[Pump] Teardown skipped the drop for %s: a new pump owns the path", base)
		case heldByRefs:
			m.logger.Printf("[Pump] Teardown skipped the drop for %s: an active handle holds the path", base)
		}
	}

	if shouldRelease {
		m.notifyTorrentRelease(decision, held)
		m.evictL1(path, fmt.Sprintf("Grace period expired (%v)", duration))
	}
	m.notifyStreamChange()
}

func (m *Manager) armLazyProbeGrace(path string) {
	now := time.Now()
	graceDur := graceDuration(false)
	if m.graceOverride > 0 {
		graceDur = m.graceOverride
	}
	base := filepath.Base(path)

	m.mu.Lock()
	st := m.state.paths[path]
	if st == nil || st.pump != nil || st.refs > 0 {
		m.mu.Unlock()
		return
	}
	entry := st.grace
	if entry == nil {
		if m.closing.Load() {
			m.mu.Unlock()
			return
		}
		e := &graceEntry{}
		e.arm(now.Add(graceDur), graceDur, graceDur, 0, false, func(gen uint64) {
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
			m.expireLazyGrace(path, e, graceDur)
		})
		st.grace = e
		m.mu.Unlock()
		if m.logger != nil {
			m.logger.Printf("Last lazy handle closed: entering %v probe grace period for %s (no pump)", graceDur, base)
		}
		return
	}
	prevDeadline, remaining, _, _, dur := entry.snapshotAt(now)
	entry.arm(prevDeadline, remaining, dur, 0, false, func(gen uint64) {
		if !entry.isCurrentGen(gen) {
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

		if !entry.isCurrentGen(gen) {
			return
		}
		m.expireLazyGrace(path, entry, dur)
	})
	m.mu.Unlock()
}

func (m *Manager) expireLazyGrace(path string, entry *graceEntry, duration time.Duration) {
	m.mu.Lock()
	st := m.state.paths[path]
	if st == nil || st.grace != entry || (entry != nil && entry.isPaused()) || st.pump != nil || st.refs > 0 {
		m.mu.Unlock()
		return
	}
	st.grace = nil
	st.playerPosition = 0
	st.pathTier = policy.TierProbe
	decision, held := m.consumeHoldingLocked(path)
	m.maybeDeletePathLocked(path)
	m.mu.Unlock()

	m.notifyTorrentRelease(decision, held)
	m.evictL1(path, fmt.Sprintf("Lazy probe grace expired (%v)", duration))
	m.notifyStreamChange()
}
