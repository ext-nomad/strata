package torrent

import (
	"net/netip"
	"slices"
	"sync/atomic"
	"time"

	"github.com/anacrolix/log"

	pp "github.com/anacrolix/torrent/peer_protocol"
)

type peerStrataState struct {
	hedgedRequests                map[RequestIndex]struct{}
	stealGraceTimer               *time.Timer
	holepunchCooldown             map[netip.AddrPort]time.Time
	debounceScheduled             atomic.Bool
	churnProbeStarted             atomic.Bool
	stuckRescueCount              int
	lastStuckPiece                pieceIndex
	_chunksReceivedWhileExpecting int64
	requestLatency                windowedMin
	requestMeanLatency            *expAvgMeasurement
	ewmaRate                      float64
	ewmaSeeded                    bool
	ewmaLastBytes                 int64
	ewmaLastSampleAt              time.Time
	ewmaPressureSeen              bool
}

func (c *PeerConn) hasHedgedRequest(r RequestIndex) bool {
	_, ok := c.hedgedRequests[r]
	return ok
}

func (c *PeerConn) clearHedgedRequest(r RequestIndex) bool {
	if _, ok := c.hedgedRequests[r]; !ok {
		return false
	}
	delete(c.hedgedRequests, r)
	if c.t != nil && c.t.hedgedRequests != nil && c.t.hedgedRequests[r].peer == c {
		delete(c.t.hedgedRequests, r)
	}
	return true
}

func (c *PeerConn) clearAllHedgedRequests() {
	for r := range c.hedgedRequests {
		if c.t != nil && c.t.hedgedRequests != nil && c.t.hedgedRequests[r].peer == c {
			delete(c.t.hedgedRequests, r)
		}
		delete(c.hedgedRequests, r)
	}
}

func (c *PeerConn) cancelHedgedRequest(r RequestIndex) {
	if !c.clearHedgedRequest(r) {
		return
	}
	if c.closed.IsSet() || c.wireState == nil {
		return
	}
	req := c.t.requestIndexToRequest(r)
	c.write(makeCancelMessage(req))
	if c.wireState.SentHedgedCancel(req) {
		c.requestIndexes().Cancelled.Add(r)
	}
}

func (c *PeerConn) cancelPeerHedgedRequest(r RequestIndex) {
	if c.t == nil || c.t.hedgedRequests == nil {
		return
	}
	if hr, ok := c.t.hedgedRequests[r]; ok && hr.peer != nil && hr.peer != c {
		hr.peer.cancelHedgedRequest(r)
	} else {
		delete(c.t.hedgedRequests, r)
	}
}

func (c *PeerConn) onChokedHedgedRequests() {
	if !c.fastEnabled() {
		c.clearAllHedgedRequests()
		return
	}
	if len(c.hedgedRequests) == 0 || c.wireState == nil {
		return
	}
	var toCancel []RequestIndex
	for r := range c.hedgedRequests {
		if !c.wireState.PeerAllowedFast().Contains(c.t.pieceIndexOfRequestIndex(r)) {
			toCancel = append(toCancel, r)
		}
	}
	for _, r := range toCancel {
		c.cancelHedgedRequest(r)
	}
}

func (c *PeerConn) handleHedgedReject(req Request) bool {
	if c.t == nil || c.wireState == nil {
		return false
	}
	if err := c.t.checkValidReceiveChunk(req); err != nil {
		return false
	}
	r := c.t.requestIndexFromRequest(req)
	if c.clearHedgedRequest(r) {
		c.wireState.RecvHedgedReject(req)
		return true
	}
	return false
}

func (c *PeerConn) onUnintendedChunkReceived(req RequestIndex, ppReq Request) {
	var hedgedAt time.Time
	if c.t != nil && c.t.hedgedRequests != nil {
		if hr, ok := c.t.hedgedRequests[req]; ok && hr.peer == c {
			hedgedAt = hr.when
		}
	}
	if c.clearHedgedRequest(req) && !hedgedAt.IsZero() && c.t != nil && !c.t.haveChunk(ppReq) {
		c.t.onHedgeWon(hedgedAt, time.Now())
	}
}

func (c *PeerConn) recordReceivedChunkLatency(msg *pp.Message, intended bool, rs requestState, hasRS, isUrgent bool) {
	if !intended || !hasRS {
		return
	}
	rsPeer := rs.peer.Value()
	if rsPeer == nil || rsPeer != c {
		return
	}
	t := c.t
	now := time.Now()
	d := now.Sub(rs.when)
	brakingTainted := t.IsSwarmBraking()
	if !brakingTainted {
		if endedNano := t.swarmBrakingEndedAt.Load(); endedNano > 0 && rs.when.UnixNano() < endedNano {
			brakingTainted = true
		}
	}
	if !brakingTainted {
		c.recordMeanLatency(d)
		if t.cl.config.AdaptivePipeline {
			c.requestLatency.add(now, d)
		}
		if isUrgent && !t.swarmStartedAt.IsZero() && !t.inHedgeGraceLocked(now) && c._chunksReceivedWhileExpecting > 1 {
			t.recordLatency(int64(len(msg.Piece)), d)
		}
	}
}

func (t *Torrent) closeStrataState() {
	if t.hedgeCircuitResetTimer != nil {
		t.hedgeCircuitResetTimer.Stop()
		t.hedgeCircuitResetTimer = nil
	}
}

// ensureHedgeWatchdog starts the tail-hedge watchdog goroutine if not already running.
func (t *Torrent) ensureHedgeWatchdog() {
	if t.swarmStartedAt.IsZero() {
		t.swarmStartedAt = time.Now()
	}
	if t.cl.config.AggressivePeerManagement {
		for pc := range t.conns {
			t.maybeStartChurnProbe(pc)
		}
	}
	if t.hedgeWatchdogRunning.CompareAndSwap(false, true) {
		go t.hedgeWatchdog()
	}
}

func (t *Torrent) HedgeTriggerCount() int64 {
	return t.hedgeTriggerCount.Load()
}

func (t *Torrent) RequestsStolenCount() int64 {
	return t.requestsStolenCount.Load()
}

func (t *Torrent) HedgeCircuitOpen() bool {
	return t.hedgeCircuitOpen.Load()
}

func (t *Torrent) PeerEjectCount() int64 {
	return t.peerEjectCount.Load()
}

type hedgedRequest struct {
	peer *PeerConn
	when time.Time
}

const (
	hedgeWatchdogInterval         = 250 * time.Millisecond
	hedgeUrgentHorizon            = 10 * time.Second
	activeDeadlineHorizon         = 2 * time.Minute
	hedgeCircuitBreakerThreshold  = 45
	hedgeCircuitBreakerWindow     = 60 * time.Second
	hedgeCircuitBreakerCooldown   = 2 * time.Minute
	hedgeMinThresholdFloor        = 2000 * time.Millisecond
	hedgeNoBaselineCeiling        = 4 * time.Second
	hedgeMaxThresholdCeiling      = 6 * time.Second
	hedgeColdSwarmGracePeriod     = 15 * time.Second
	hedgeSeekGracePeriod          = 15 * time.Second
	hedgeSeekJumpPieces           = 4
	hedgeWinMaxLatency            = hedgeMinThresholdFloor
	stuckNowRequestAge            = 12 * time.Second
	stuckRequestCheckInterval     = 1 * time.Second
	maxStuckRescuesPerTick        = 4
	deadPeerRequestAge            = 20 * time.Second
	deadPeerStuckRescueLimit      = 2
	maxWarmupLatencySamples       = 50
	minWarmupLatencySamplesForP95 = 20
	peerEwmaSampleInterval        = 5 * time.Second
	peerEwmaAlpha                 = 0.3
	peerEjectCheckInterval        = 10 * time.Second
	peerEjectMinConns             = 8
	peerEjectMedianRatio          = 0.2
	peerEjectUselessAfter         = 10 * time.Second
	peerEjectGracePeriod          = 30 * time.Second
	peerEjectCooldown             = 60 * time.Second
	maxHedgesPerTick              = 1
)

func (t *Torrent) inHedgeGraceLocked(now time.Time) bool {
	if !t.swarmStartedAt.IsZero() && now.Sub(t.swarmStartedAt) < hedgeColdSwarmGracePeriod {
		return true
	}
	return !t.hedgeGraceUntil.IsZero() && now.Before(t.hedgeGraceUntil)
}

func (t *Torrent) onStreamSeekLocked(now time.Time) {
	t.hedgeGraceUntil = now.Add(hedgeSeekGracePeriod)
	t.chunkLatencyMu.Lock()
	t.chunkLatencySamples = nil
	t.chunkLatencyMu.Unlock()
}

func (t *Torrent) onHedgeWon(hedgedAt, now time.Time) {
	if t.hedgeCircuitOpen.Load() || now.Sub(hedgedAt) >= hedgeWinMaxLatency {
		return
	}
	windowStart := t.hedgeWindowStart.Load()
	if windowStart <= 0 || hedgedAt.UnixNano() < windowStart {
		return
	}
	for {
		cur := t.hedgeWindowCount.Load()
		if cur <= 0 {
			return
		}
		if t.hedgeWindowCount.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

func (t *Torrent) isLivePeerLocked(c *PeerConn, now time.Time) bool {
	if c == nil || c.closed.IsSet() || c.wireState == nil || c.wireState.PeerChoking() || c.lastUsefulChunkReceived.IsZero() {
		return false
	}
	return now.Sub(c.lastUsefulChunkReceived) < stuckNowRequestAge || c.uncancelledRequests() == 0
}

func (t *Torrent) hasLivePeerForPieceLocked(pieceIdx pieceIndex, exclude *PeerConn, now time.Time) bool {
	for c := range t.conns {
		if c != exclude && t.isLivePeerLocked(c, now) && c.peerHasPiece(int(pieceIdx)) {
			return true
		}
	}
	return false
}

func (t *Torrent) isStuckNowRequestLocked(r RequestIndex, holder *PeerConn, now time.Time) bool {
	if holder == nil || !t.haveInfo() {
		return false
	}
	pieceIdx := t.pieceIndexOfRequestIndex(r)
	if int(pieceIdx) < 0 || int(pieceIdx) >= len(t.pieces) || t.pieces[pieceIdx].priority != PiecePriorityNow {
		return false
	}
	if t.activeParolePeerLocked(pieceIdx) != nil {
		return false
	}
	rs, ok := t.requestState[r]
	if !ok || now.Sub(rs.when) < stuckNowRequestAge {
		return false
	}
	return holder.lastUsefulChunkReceived.IsZero() || now.Sub(holder.lastUsefulChunkReceived) >= stuckNowRequestAge
}

func (t *Torrent) rescueStuckNowRequests(now time.Time) {
	if t.dataDownloadDisallowed.IsSet() || !t.haveInfo() || now.Sub(t.lastStuckCheckAt) < stuckRequestCheckInterval {
		return
	}
	t.lastStuckCheckAt = now
	var stuck []RequestIndex
	for r, rs := range t.requestState {
		if t.isStuckNowRequestLocked(r, rs.peer.Value(), now) {
			stuck = append(stuck, r)
		}
	}
	rescued := 0
	for _, r := range stuck {
		if rescued >= maxStuckRescuesPerTick {
			return
		}
		rs, ok := t.requestState[r]
		if !ok {
			continue
		}
		holder := rs.peer.Value()
		if !t.isStuckNowRequestLocked(r, holder, now) {
			continue
		}
		pieceIdx := t.pieceIndexOfRequestIndex(r)
		if t.pieceComplete(pieceIdx) || t.dirtyChunks.Contains(r) || t.hashingPiece(pieceIdx) ||
			t.pieces[pieceIdx].check == pieceCheckMarking || t.pieceQueuedForHash(pieceIdx) {
			continue
		}
		var candidate *PeerConn
		for c := range t.conns {
			if c == holder || !t.isLivePeerLocked(c, now) || !c.peerHasPiece(int(pieceIdx)) {
				continue
			}
			reqs := c.requestIndexes()
			if reqs.Requests.Contains(r) || reqs.Cancelled.Contains(r) || c.hasHedgedRequest(r) {
				continue
			}
			inFlight := maxRequests(reqs.Requests.GetCardinality() + reqs.Cancelled.GetCardinality())
			if inFlight >= c.nominalMaxRequests() {
				continue
			}
			if candidate == nil || c.lastUsefulChunkReceived.After(candidate.lastUsefulChunkReceived) {
				candidate = c
			}
		}
		if candidate == nil {
			continue
		}
		if !candidate.setInterested(true) {
			continue
		}
		holder.stuckRescueCount++
		holder.lastStuckPiece = pieceIdx
		t.cancelRequest(r)
		_, _ = candidate.request(r)
		t.requestsStolenCount.Add(1)
		torrent.Add("requests stolen", 1)
		torrent.Add("requests stolen urgent", 1)
		rescued++
	}
}

func (t *Torrent) maybeEjectDeadPeer(now time.Time) {
	if t.dataDownloadDisallowed.IsSet() || !t.haveInfo() || len(t.conns) < 2 || now.Sub(t.lastDeadPeerCheckAt) < peerEjectCheckInterval {
		return
	}
	t.lastDeadPeerCheckAt = now

	var victim *PeerConn
	var reason string
	var oldestAge time.Duration
	for r, rs := range t.requestState {
		age := now.Sub(rs.when)
		if age < deadPeerRequestAge {
			continue
		}
		holder := rs.peer.Value()
		if holder == nil || holder.closed.IsSet() || now.Sub(holder.completedHandshake) < deadPeerRequestAge {
			continue
		}
		if !holder.lastUsefulChunkReceived.IsZero() && now.Sub(holder.lastUsefulChunkReceived) < deadPeerRequestAge {
			continue
		}
		pieceIdx := t.pieceIndexOfRequestIndex(r)
		if t.activeParolePeerLocked(pieceIdx) != nil {
			continue
		}
		if !t.hasLivePeerForPieceLocked(pieceIdx, holder, now) {
			continue
		}
		if t.peerIsSolePieceSource(holder) {
			continue
		}
		if victim == nil || age > oldestAge {
			victim = holder
			oldestAge = age
			reason = "open request >= 20s"
		}
	}
	if victim == nil {
		for c := range t.conns {
			if c.closed.IsSet() || c.stuckRescueCount < deadPeerStuckRescueLimit || now.Sub(c.completedHandshake) < deadPeerRequestAge {
				continue
			}
			if !c.lastUsefulChunkReceived.IsZero() && now.Sub(c.lastUsefulChunkReceived) < stuckNowRequestAge {
				continue
			}
			if !t.hasLivePeerForPieceLocked(c.lastStuckPiece, c, now) {
				continue
			}
			if t.peerIsSolePieceSource(c) {
				continue
			}
			victim = c
			reason = "repeated stuck rescues"
			break
		}
	}
	if victim == nil {
		return
	}
	if t.churnCooldown == nil {
		t.churnCooldown = make(map[string]churnCooldownEntry)
	}
	t.pruneChurnCooldownLocked(now)
	t.churnCooldown[churnCooldownKey(victim.RemoteAddr)] = churnCooldownEntry{
		until:   now.Add(peerEjectCooldown),
		probed:  true,
		strikes: 1,
		lastLog: now,
	}
	t.peerEjectCount.Add(1)
	uselessFor := "ever (no useful chunk received)"
	if !victim.lastUsefulChunkReceived.IsZero() {
		uselessFor = now.Sub(victim.lastUsefulChunkReceived).Round(time.Second).String()
	}
	t.logger.WithDefaultLevel(log.Warning).Printf(
		"[PeerEject] hash=%s dropping dead peer %v (%s, stalled %s)",
		t.canonicalShortInfohash().HexString(), victim.RemoteAddr, reason, uselessFor)
	victim.drop()
	t.openNewConns()
}

func hedgeThreshold(p95 time.Duration, ok bool) (time.Duration, string) {
	if ok {
		scaled := p95 * 2
		if scaled < hedgeMinThresholdFloor {
			return hedgeMinThresholdFloor, "floor"
		}
		if scaled > hedgeMaxThresholdCeiling {
			return hedgeMaxThresholdCeiling, "p95-capped"
		}
		return scaled, "2x-p95"
	}
	return hedgeNoBaselineCeiling, "ceiling"
}

// isPieceUrgentLocked restricts tail-hedging and latency sampling to pieces on the
// immediate critical path (PiecePriorityNow, PiecePriorityNext, or explicit playout deadlines),
// avoiding duplicate storms on deep readahead pieces.
func (t *Torrent) isPieceUrgentLocked(idx pieceIndex) bool {
	return t.isPieceUrgentAtLocked(idx, time.Now())
}

func (t *Torrent) isPieceUrgentAtLocked(idx pieceIndex, now time.Time) bool {
	if len(t.pieceDeadlines) > 0 {
		if deadlineMs, hasDeadline := t.pieceDeadlines[int(idx)]; hasDeadline && deadlineMs > 0 {
			return deadlineMs <= now.Add(hedgeUrgentHorizon).UnixMilli()
		}
	}
	if int(idx) >= 0 && int(idx) < len(t.pieces) {
		prio := t.pieces[idx].priority
		if prio >= PiecePriorityNext {
			return true
		}
	}
	return false
}

func (t *Torrent) hasUrgentPiecesLocked() bool {
	if len(t.pieceDeadlines) > 0 {
		now := time.Now()
		horizon := now.Add(activeDeadlineHorizon).UnixMilli()
		for idx, deadlineMs := range t.pieceDeadlines {
			if deadlineMs > 0 && deadlineMs <= horizon && !t.pieceComplete(pieceIndex(idx)) {
				return true
			}
		}
	}
	for i := range t.pieces {
		if t.pieces[i].priority >= PiecePriorityReadahead && !t.pieceComplete(pieceIndex(i)) {
			return true
		}
	}
	return false
}

func (t *Torrent) hedgeWatchdog() {
	ticker := time.NewTicker(hedgeWatchdogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-t.closed.Done():
			t.hedgeWatchdogRunning.Store(false)
			return
		case <-ticker.C:
		}
		t.cl.lock()
		if t.closed.IsSet() || (!t.hasUrgentPiecesLocked() && len(t.parolePieces) == 0) {
			t.swarmStartedAt = time.Time{}
			t.hedgeGraceUntil = time.Time{}
			t.hasDeadlineFirstPiece = false
			t.lastDeadlineFirstPiece = 0
			t.hedgeWatchdogRunning.Store(false)
			t.cl.unlock()
			return
		}
		t.expireStaleParolesLocked(time.Now())
		if !t.cl.config.AggressivePeerManagement {
			t.cl.unlock()
			continue
		}
		now := time.Now()
		t.samplePeerEwma(now)
		t.rescueStuckNowRequests(now)
		t.maybeEjectDeadPeer(now)
		if t.IsSwarmBraking() {
			t.cl.unlock()
			continue
		}
		t.maybeEjectOutlierPeer(now)
		if t.hedgeCircuitOpen.Load() {
			t.cl.unlock()
			continue
		}
		inGrace := t.inHedgeGraceLocked(now)
		t.checkAndFireHedges(inGrace)
		t.cl.unlock()
	}
}

func (t *Torrent) checkAndFireHedges(isColdSwarm bool) {
	// Only suppress hedging when the swarm is intentionally braked (< 0% or Backpressure).
	// During positive/equilibrium SwarmThrottle (+90%..0%), hedging operates normally.
	if t.IsSwarmBraking() {
		return
	}
	now := time.Now()
	hedgesFiredInTick := 0

	stdSize := int64(t.chunkSize)
	stdP95, stdOK := t.chunkP95(stdSize)
	stdThreshold, stdTrigger := hedgeThreshold(stdP95, stdOK)
	if isColdSwarm && stdThreshold < hedgeNoBaselineCeiling {
		stdThreshold = hedgeNoBaselineCeiling
		stdTrigger = "cold-ceiling"
	}

	brakingEndedNano := t.swarmBrakingEndedAt.Load()

	for r, rs := range t.requestState {
		if t.hedgeCircuitOpen.Load() || hedgesFiredInTick >= maxHedgesPerTick {
			return
		}
		if _, alreadyHedged := t.hedgedRequests[r]; alreadyHedged {
			continue
		}
		req := t.requestIndexToRequest(r)
		pieceIdx := pieceIndex(req.Index)
		if !t.isPieceUrgentAtLocked(pieceIdx, now) {
			continue
		}
		if t.activeParolePeerLocked(pieceIdx) != nil {
			continue
		}

		threshold, trigger := stdThreshold, stdTrigger
		if int64(req.Length) != stdSize {
			p95, ok := t.chunkP95(int64(req.Length))
			threshold, trigger = hedgeThreshold(p95, ok)
			if isColdSwarm && threshold < hedgeNoBaselineCeiling {
				threshold = hedgeNoBaselineCeiling
				trigger = "cold-ceiling"
			}
		}

		// Do not count time spent while the client itself was braking the swarm.
		since := rs.when
		if brakingEndedNano > 0 {
			if endedAt := time.Unix(0, brakingEndedNano); endedAt.After(since) {
				since = endedAt
			}
		}
		if now.Sub(since) < threshold {
			continue
		}

		t.fireHedge(r, req, rs.peer.Value(), trigger)
		hedgesFiredInTick++
	}
}

func (t *Torrent) fireHedge(r RequestIndex, req Request, currentPeer *PeerConn, trigger string) {
	pieceIdx := pieceIndex(req.Index)
	var candidate *PeerConn
	for c := range t.conns {
		if c == currentPeer || c.closed.IsSet() || c.wireState == nil || c.wireState.PeerChoking() || !c.peerHasPiece(int(pieceIdx)) {
			continue
		}
		reqs := c.requestIndexes()
		if reqs.Requests.Contains(r) || reqs.Cancelled.Contains(r) || c.hasHedgedRequest(r) {
			continue
		}
		if c.PeerMaxRequests > 0 {
			inFlight := maxRequests(reqs.Requests.GetCardinality()+reqs.Cancelled.GetCardinality()) + maxRequests(len(c.hedgedRequests))
			if inFlight >= c.PeerMaxRequests {
				continue
			}
		}
		if candidate == nil || c.lastUsefulChunkReceived.After(candidate.lastUsefulChunkReceived) {
			candidate = c
		}
	}
	if candidate == nil {
		return
	}

	nowNano := time.Now().UnixNano()
	windowStart := t.hedgeWindowStart.Load()
	if windowStart == 0 || time.Duration(nowNano-windowStart) > hedgeCircuitBreakerWindow {
		t.hedgeWindowStart.Store(nowNano)
		t.hedgeWindowCount.Store(0)
	}
	count := t.hedgeWindowCount.Add(1)
	if count > hedgeCircuitBreakerThreshold {
		if !t.hedgeCircuitOpen.CompareAndSwap(false, true) {
			return
		}
		t.logger.WithDefaultLevel(log.Warning).Printf("[TailHedge] hash=%s Circuit breaker tripped: %d hedges/60s, disabling", t.canonicalShortInfohash().HexString(), count)
		if t.hedgeCircuitResetTimer != nil {
			t.hedgeCircuitResetTimer.Stop()
		}
		t.hedgeCircuitResetTimer = time.AfterFunc(hedgeCircuitBreakerCooldown, func() {
			if t.closed.IsSet() {
				return
			}
			t.hedgeCircuitOpen.Store(false)
			t.hedgeWindowCount.Store(0)
			t.hedgeWindowStart.Store(0)
			t.logger.WithDefaultLevel(log.Warning).Printf("[TailHedge] hash=%s Circuit breaker cooldown elapsed, re-enabling hedging", t.canonicalShortInfohash().HexString())
		})
		return
	}
	if t.hedgedRequests == nil {
		t.hedgedRequests = make(map[RequestIndex]hedgedRequest)
	}
	t.hedgedRequests[r] = hedgedRequest{peer: candidate, when: time.Now()}
	if candidate.hedgedRequests == nil {
		candidate.hedgedRequests = make(map[RequestIndex]struct{})
	}
	candidate.hedgedRequests[r] = struct{}{}
	candidate.wireState.ExpectChunk(req)
	candidate._request(req)
	t.hedgeTriggerCount.Add(1)
	t.logger.WithDefaultLevel(log.Warning).Printf("[TailHedge] hash=%s Hedging piece=%d begin=%d to %v (original request exceeded %s)", t.canonicalShortInfohash().HexString(), req.Index, req.Begin, candidate.RemoteAddr, trigger)
}

type latencyRing struct {
	buf   [maxWarmupLatencySamples]time.Duration
	head  int
	count int
}

func (r *latencyRing) add(d time.Duration) {
	r.buf[r.head] = d
	r.head = (r.head + 1) % maxWarmupLatencySamples
	if r.count < maxWarmupLatencySamples {
		r.count++
	}
}

func (t *Torrent) recordLatency(size int64, d time.Duration) {
	// Ignore artificially inflated latencies while the client is braking the swarm.
	if t.IsSwarmBraking() {
		return
	}
	t.chunkLatencyMu.Lock()
	defer t.chunkLatencyMu.Unlock()
	if t.chunkLatencySamples == nil {
		t.chunkLatencySamples = make(map[int64]*latencyRing)
	}
	ring := t.chunkLatencySamples[size]
	if ring == nil {
		ring = &latencyRing{}
		t.chunkLatencySamples[size] = ring
	}
	ring.add(d)
}

func (t *Torrent) chunkP95(size int64) (p95 time.Duration, ok bool) {
	t.chunkLatencyMu.Lock()
	ring := t.chunkLatencySamples[size]
	if ring == nil || ring.count < minWarmupLatencySamplesForP95 {
		t.chunkLatencyMu.Unlock()
		return 0, false
	}
	var sorted [maxWarmupLatencySamples]time.Duration
	n := ring.count
	copy(sorted[:n], ring.buf[:n])
	t.chunkLatencyMu.Unlock()

	slices.Sort(sorted[:n])
	idx := int(float64(n) * 0.95)
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx], true
}

func (t *Torrent) samplePeerEwma(now time.Time) {
	if now.Sub(t.lastPeerEwmaSampleAt) < peerEwmaSampleInterval {
		return
	}
	t.lastPeerEwmaSampleAt = now
	if t.IsSwarmBraking() {
		// Re-anchor byte counters without decaying ewmaRate while braking is active.
		for c := range t.conns {
			c.ewmaPressureSeen = false
			c.ewmaLastBytes = c._stats.BytesReadUsefulData.Int64()
			c.ewmaLastSampleAt = now
		}
		return
	}
	underPressure := t.hasUrgentPiecesLocked()
	for c := range t.conns {
		c.ewmaPressureSeen = underPressure
		useful := c._stats.BytesReadUsefulData.Int64()
		if c.ewmaLastSampleAt.IsZero() {
			c.ewmaLastBytes = useful
			c.ewmaLastSampleAt = now
			continue
		}
		dt := now.Sub(c.ewmaLastSampleAt).Seconds()
		if dt <= 0 {
			continue
		}
		inst := float64(useful-c.ewmaLastBytes) / dt
		c.ewmaLastBytes = useful
		c.ewmaLastSampleAt = now
		if !c.ewmaSeeded {
			c.ewmaRate = inst
			c.ewmaSeeded = true
		} else {
			c.ewmaRate = peerEwmaAlpha*inst + (1-peerEwmaAlpha)*c.ewmaRate
		}
	}
}

func (t *Torrent) maybeEjectOutlierPeer(now time.Time) {
	if now.Sub(t.lastPeerEjectCheckAt) < peerEjectCheckInterval {
		return
	}
	t.lastPeerEjectCheckAt = now
	if len(t.conns) < peerEjectMinConns || len(t.conns) < t.maxEstablishedConns-2 {
		return
	}
	if t.peers.Len() == 0 {
		return
	}
	rates := make([]float64, 0, len(t.conns))
	var worst *PeerConn
	for c := range t.conns {
		if !c.ewmaSeeded || !c.ewmaPressureSeen || now.Sub(c.completedHandshake) < peerEjectGracePeriod {
			continue
		}
		rates = append(rates, c.ewmaRate)
		if worst == nil || c.ewmaRate < worst.ewmaRate {
			worst = c
		}
	}
	if worst == nil || len(rates) < peerEjectMinConns {
		return
	}
	slices.Sort(rates)
	median := rates[len(rates)/2]
	if median <= 0 {
		return
	}
	if worst.ewmaRate >= median*peerEjectMedianRatio {
		return
	}
	if now.Sub(worst.lastUsefulChunkReceived) < peerEjectUselessAfter {
		return
	}
	if t.peerIsSolePieceSource(worst) {
		return
	}
	if t.churnCooldown == nil {
		t.churnCooldown = make(map[string]churnCooldownEntry)
	}
	t.pruneChurnCooldownLocked(now)
	t.churnCooldown[churnCooldownKey(worst.RemoteAddr)] = churnCooldownEntry{
		until:   now.Add(peerEjectCooldown),
		probed:  true,
		strikes: 1,
		lastLog: now,
	}
	t.peerEjectCount.Add(1)
	uselessFor := "ever (no useful chunk received)"
	if !worst.lastUsefulChunkReceived.IsZero() {
		uselessFor = now.Sub(worst.lastUsefulChunkReceived).Round(time.Second).String()
	}
	t.logger.WithDefaultLevel(log.Warning).Printf(
		"[PeerEject] hash=%s dropping outlier peer %v: ewma %.0f B/s vs swarm median %.0f B/s, no useful chunk for %s",
		t.canonicalShortInfohash().HexString(), worst.RemoteAddr, worst.ewmaRate, median, uselessFor)
	worst.drop()
	t.openNewConns()
}

func (t *Torrent) peerIsSolePieceSource(c *PeerConn) bool {
	checkPiece := func(i pieceIndex) bool {
		if t.pieceComplete(i) || !c.peerHasPiece(int(i)) {
			return false
		}
		held := false
		for other := range t.conns {
			if other != c && other.peerHasPiece(int(i)) {
				held = true
				break
			}
		}
		return !held
	}

	for idx := range t.pieceDeadlines {
		if checkPiece(pieceIndex(idx)) {
			return true
		}
	}
	for i, p := range t.pieces {
		if p.priority >= PiecePriorityReadahead && !t.pieceComplete(pieceIndex(i)) {
			if checkPiece(pieceIndex(i)) {
				return true
			}
		}
	}
	return false
}
