package stream

import (
	"time"

	"strata/internal/policy"
)

type tailPlaybackReporter interface {
	IsTailPlayback() bool
}

func sourceTier(src PlayerSource) policy.SessionTier {
	if src == nil {
		return policy.TierProbe
	}
	if t := src.SessionTier(); t > policy.TierProbe {
		return t
	}
	if src.IsPlayer() {
		return policy.TierInferredSteady
	}
	return policy.TierProbe
}

// RegisterPlayerSource registers a live reader as a candidate player position.
func (m *Manager) RegisterPlayerSource(src PlayerSource) {
	if src == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.playerSources[src] = struct{}{}
}

// commitPlayerPosition records an authoritative player offset into pathState.playerPosition,
// applying sticky rewind protection and ignoring zero offsets. Tail-zone offsets are
// ignored unless allowTail is true or playback is already positioned near the tail.
func (m *Manager) commitPlayerPosition(path string, off, fileSize int64, allowTail bool) int64 {
	if off <= 0 {
		return off
	}
	rewindWin := m.rewindWindow()
	var tailZone int64
	isTail := false
	if fileSize > 0 {
		tailZone = m.TailProbeZone(fileSize)
		isTail = tailZone > 0 && off >= fileSize-tailZone
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ps := m.getOrCreatePathLocked(path)
	previous := ps.playerPosition
	if isTail && !allowTail {
		nearTailFloor := fileSize - rewindWin - tailZone
		if previous <= 0 || nearTailFloor <= 0 || previous < nearTailFloor {
			return off
		}
	}
	if previous > 0 {
		off = policy.StickyPlayerOffset(off, previous, rewindWin)
	}
	if previous != off {
		ps.playerPosition = off
	}
	return off
}

// UnregisterPlayerSource removes a reader from the player registry.
// Before removing an active player source, its current offset is committed into
// playerPosition so that DecideGrace and subsequent handles see the true player
// position even if PlayerOffset was not polled immediately before release.
func (m *Manager) UnregisterPlayerSource(src PlayerSource) {
	if src == nil {
		return
	}
	path := src.StreamPath()
	if path != "" && src.IsPlayer() {
		off := src.PlayerOffset()
		if off > 0 {
			allowTail := false
			if tp, ok := src.(tailPlaybackReporter); ok && tp.IsTailPlayback() {
				allowTail = true
			}
			m.commitPlayerPosition(path, off, src.FileSize(), allowTail)
		}
	}
	t := sourceTier(src)
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.state.playerSources, src)
	if path != "" && t > policy.TierProbe {
		ps := m.getOrCreatePathLocked(path)
		if t > ps.pathTier {
			ps.pathTier = t
		}
	}
}

func (m *Manager) playerSourcesSnapshot() []PlayerSource {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sources := make([]PlayerSource, 0, len(m.state.playerSources))
	for src := range m.state.playerSources {
		sources = append(sources, src)
	}
	return sources
}

// SessionTier returns the highest active or remembered SessionTier for a path.
func (m *Manager) SessionTier(path string) policy.SessionTier {
	sources := m.playerSourcesSnapshot()
	now := time.Now()
	maxLiveTier := policy.TierProbe
	hasPathSources := false

	for _, src := range sources {
		if src == nil || src.StreamPath() != path {
			continue
		}
		hasPathSources = true
		if now.Sub(src.LastActivity()) <= PlayerWatchWindow {
			if t := sourceTier(src); t > maxLiveTier {
				maxLiveTier = t
			}
		}
	}

	m.mu.RLock()
	ps := m.state.paths[path]
	if maxLiveTier > policy.TierProbe {
		if ps != nil && ps.pathTier >= maxLiveTier {
			m.mu.RUnlock()
			return maxLiveTier
		}
		m.mu.RUnlock()

		m.mu.Lock()
		defer m.mu.Unlock()
		ps = m.getOrCreatePathLocked(path)
		if maxLiveTier > ps.pathTier {
			ps.pathTier = maxLiveTier
		}
		return maxLiveTier
	}

	var savedTier policy.SessionTier
	var hasPump, hasGrace bool
	if ps != nil {
		savedTier = ps.pathTier
		hasPump = ps.pump != nil
		hasGrace = ps.grace != nil
	}
	m.mu.RUnlock()

	if savedTier > policy.TierProbe && (hasPump || hasGrace || hasPathSources) {
		return savedTier
	}
	return policy.TierProbe
}

// HasEstablishedPlayback reports whether path has an active or remembered player
// positioned past PlayerMinOffset or confirmed in tail playback.
func (m *Manager) HasEstablishedPlayback(path string) bool {
	if m == nil {
		return false
	}
	sources := m.playerSourcesSnapshot()
	now := time.Now()
	for _, src := range sources {
		if src == nil || src.StreamPath() != path || !src.IsPlayer() {
			continue
		}
		if now.Sub(src.LastActivity()) > PlayerWatchWindow {
			continue
		}
		if tp, ok := src.(tailPlaybackReporter); ok && tp.IsTailPlayback() {
			return true
		}
		if src.PlayerOffset() >= policy.PlayerMinOffset {
			return true
		}
	}
	m.mu.RLock()
	ps := m.state.paths[path]
	established := ps != nil && ps.playerPosition >= policy.PlayerMinOffset && (ps.pump != nil || ps.grace != nil)
	m.mu.RUnlock()
	return established
}

// IsPathTailProbe reports whether a read at off falls inside the active tail probe zone
// for path: the extended startup zone before playback is established, or the steady
// zone once playback is established.
func (m *Manager) IsPathTailProbe(path string, off, size int64) bool {
	if m == nil {
		return policy.IsTailProbe(off, size)
	}
	if m.HasEstablishedPlayback(path) {
		return m.IsTailProbe(off, size)
	}
	return m.IsStartupTailProbe(off, size)
}

// IsTailPlayback reports whether any live player source for path is in confirmed tail playback.
func (m *Manager) IsTailPlayback(path string) bool {
	if m == nil {
		return false
	}
	sources := m.playerSourcesSnapshot()
	now := time.Now()
	for _, src := range sources {
		if src == nil || src.StreamPath() != path || !src.IsPlayer() {
			continue
		}
		if now.Sub(src.LastActivity()) > PlayerWatchWindow {
			continue
		}
		if tp, ok := src.(tailPlaybackReporter); ok && tp.IsTailPlayback() {
			return true
		}
	}
	return false
}

// PlayerOffset returns the authoritative player offset of a path.
func (m *Manager) PlayerOffset(path string) (int64, bool) {
	sources := m.playerSourcesSnapshot()
	now := time.Now()
	minOff := int64(-1)
	stalePlayerOff := int64(-1)
	var fileSize int64
	var staleFileSize int64
	tailPlayback := false
	staleTailPlayback := false
	hasPathSources := false

	for _, src := range sources {
		if src == nil || src.StreamPath() != path {
			continue
		}
		hasPathSources = true
		if !src.IsPlayer() {
			continue
		}
		off := src.PlayerOffset()
		if off <= 0 {
			continue
		}
		srcTailPlayback := false
		if tp, ok := src.(tailPlaybackReporter); ok {
			srcTailPlayback = tp.IsTailPlayback()
		}
		size := src.FileSize()
		if !srcTailPlayback && size > 0 && m.IsTailProbe(off, size) {
			continue
		}
		if now.Sub(src.LastActivity()) > PlayerWatchWindow {
			if stalePlayerOff == -1 || off < stalePlayerOff {
				stalePlayerOff = off
				staleFileSize = size
				staleTailPlayback = srcTailPlayback
			}
			continue
		}
		if minOff == -1 || off < minOff {
			minOff = off
			fileSize = size
			tailPlayback = srcTailPlayback
		}
	}

	if minOff < 0 {
		if stalePlayerOff > 0 {
			minOff = m.commitPlayerPosition(path, stalePlayerOff, staleFileSize, staleTailPlayback)
			return minOff, true
		}

		m.mu.RLock()
		ps := m.state.paths[path]
		var pos int64
		var hasPump, hasGrace bool
		if ps != nil {
			pos = ps.playerPosition
			hasPump = ps.pump != nil
			hasGrace = ps.grace != nil
		}
		m.mu.RUnlock()

		if pos > 0 && (hasPump || hasGrace || hasPathSources) {
			return pos, true
		}
		return 0, false
	}

	minOff = m.commitPlayerPosition(path, minOff, fileSize, tailPlayback)
	return minOff, true
}

func (m *Manager) rewindWindow() int64 {
	if m.cache == nil {
		return 0
	}
	return m.cache.RewindProtectionWindow()
}

// HasPlayer reports whether a live player is consuming the file at path.
func (m *Manager) HasPlayer(path string) bool {
	sources := m.playerSourcesSnapshot()
	now := time.Now()
	for _, src := range sources {
		if src == nil || src.StreamPath() != path || !src.IsPlayer() {
			continue
		}
		if now.Sub(src.LastActivity()) > PlayerStaleness {
			continue
		}
		return true
	}
	return false
}

// HasWatchingPlayer reports whether a live player is watching the file at path.
func (m *Manager) HasWatchingPlayer(path string) bool {
	sources := m.playerSourcesSnapshot()
	now := time.Now()
	for _, src := range sources {
		if src == nil || src.StreamPath() != path || !src.IsPlayer() {
			continue
		}
		if now.Sub(src.LastActivity()) > PlayerWatchWindow {
			continue
		}
		return true
	}
	return false
}

// IsPlayerRead reports whether a read at off comes from the live player.
func (m *Manager) IsPlayerRead(path string, off int64) bool {
	sources := m.playerSourcesSnapshot()
	now := time.Now()
	registered := 0
	playerEstablished := false
	activeMinOff := int64(-1)
	staleMinOff := int64(-1)

	for _, src := range sources {
		if src == nil || src.StreamPath() != path {
			continue
		}
		registered++
		if !src.IsPlayer() {
			continue
		}
		playerEstablished = true
		srcOff := src.PlayerOffset()
		if srcOff < 0 {
			continue
		}
		srcTailPlayback := false
		if tp, ok := src.(tailPlaybackReporter); ok {
			srcTailPlayback = tp.IsTailPlayback()
		}
		size := src.FileSize()
		if !srcTailPlayback && size > 0 && m.IsTailProbe(srcOff, size) {
			continue
		}
		if now.Sub(src.LastActivity()) > PlayerWatchWindow {
			if staleMinOff == -1 || srcOff < staleMinOff {
				staleMinOff = srcOff
			}
			continue
		}
		if activeMinOff == -1 || srcOff < activeMinOff {
			activeMinOff = srcOff
		}
	}

	if registered == 0 || !playerEstablished {
		return true
	}
	authOff := activeMinOff
	if authOff < 0 {
		authOff = staleMinOff
	}
	if authOff < 0 {
		return false
	}
	return off == authOff
}

func (m *Manager) publishedPosition(path string) (int64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ps := m.state.paths[path]
	if ps == nil || ps.playerPosition <= 0 {
		return 0, false
	}
	return ps.playerPosition, true
}
