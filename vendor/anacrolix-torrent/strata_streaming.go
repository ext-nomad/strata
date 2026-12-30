package torrent

import (
	"context"
	"errors"
	"io"
	"math/bits"
	"net"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/log"

	pp "github.com/anacrolix/torrent/peer_protocol"
	utHolepunch "github.com/anacrolix/torrent/peer_protocol/ut-holepunch"
	"github.com/anacrolix/torrent/tracker"
	trHttp "github.com/anacrolix/torrent/tracker/http"
	typedRoaring "github.com/anacrolix/torrent/typed-roaring"
)

type torrentStrataState struct {
	// swarmStartedAt records when streaming deadlines or elevated piece priorities were first set,
	// used to calculate the swarm cold-start grace period.
	swarmStartedAt time.Time

	// churnCooldown tracks IPs recently dropped by churnIfUseless (lacked urgent pieces), keyed by IP.
	churnCooldown map[string]churnCooldownEntry

	// unregisteredTrackers caches per-torrent "Torrent not registered" rejections without penalizing
	// the tracker for other torrents. Guarded by t.cl.announceCooldownMu.
	unregisteredTrackers map[string]time.Time

	// holepunchNoSupport caches targets that reported ut_holepunch NoSupport.
	// Guarded by t.cl.lock().
	holepunchNoSupport map[netip.AddrPort]time.Time

	// chunkLatencySamples tracks rolling response-time samples per chunk size, used to compute
	// a p95 threshold for tail-hedging urgent pieces (see chunkP95/recordLatency).
	chunkLatencyMu      sync.Mutex
	chunkLatencySamples map[int64]*latencyRing

	// hedgedRequests tracks which in-flight RequestIndexes have already been hedged once.
	hedgedRequests map[RequestIndex]hedgedRequest

	hedgeWatchdogRunning   atomic.Bool
	hedgeCircuitOpen       atomic.Bool
	hedgeCircuitResetTimer *time.Timer
	hedgeGraceUntil        time.Time
	hasDeadlineFirstPiece  bool
	lastDeadlineFirstPiece int
	hedgeWindowStart       atomic.Int64
	hedgeWindowCount       atomic.Int64
	hedgeTriggerCount      atomic.Int64
	requestsStolenCount    atomic.Int64

	swarmBrakingActive  atomic.Bool
	swarmBrakingEndedAt atomic.Int64 // UnixNano when braking last transitioned true -> false

	peerEjectCount    atomic.Int64
	peerChurnCount    atomic.Int64
	peerChurnCountUTP atomic.Int64

	lastPeerEwmaSampleAt time.Time
	lastPeerEjectCheckAt time.Time
	lastStuckCheckAt     time.Time
	lastDeadPeerCheckAt  time.Time

	// pieceDeadlines holds the playout deadline per piece as Unix milliseconds (0 = none).
	pieceDeadlines map[int]int64

	// parolePieces tracks pieces currently isolated to a single peer after repeated multi-dirtier hash failures.
	parolePieces map[pieceIndex]struct{}
}

const requestRebuildDebounce = 5 * time.Millisecond

func (p *PeerConn) shouldDebounceRequestUpdate() bool {
	if !p.requestIndexes().Requests.IsEmpty() && !p.lastRequestUpdate.IsZero() {
		if elapsed := time.Since(p.lastRequestUpdate); elapsed < requestRebuildDebounce {
			if p.debounceScheduled.CompareAndSwap(false, true) {
				wait := requestRebuildDebounce - elapsed
				time.AfterFunc(wait, func() {
					p.debounceScheduled.Store(false)
					if !p.closed.IsSet() {
						p.tickleWriter()
					}
				})
			}
			return true
		}
	}
	return false
}

func (p *desiredPeerRequests) chunkRank(piece pieceIndex, r RequestIndex) uint64 {
	if cur, ok := p.readerCursors[piece]; ok && r < cur {
		return 1<<32 + uint64(r)
	}
	return uint64(r)
}

func (t *Torrent) readerCursors() map[pieceIndex]RequestIndex {
	if len(t.readers) == 0 || !t.haveInfo() {
		return nil
	}
	m := make(map[pieceIndex]RequestIndex, len(t.readers))
	for r := range t.readers {
		abs := r.offset + r.getPos()
		if abs < 0 || abs >= t.length() {
			continue
		}
		req, ok := t.offsetRequest(abs)
		if !ok {
			continue
		}
		ri := t.requestIndexFromRequest(req)
		piece := pieceIndex(req.Index)
		if cur, ok := m[piece]; !ok || ri < cur {
			m[piece] = ri
		}
	}
	return m
}

func (t *Torrent) isChurnCooledDownLocked(addr PeerRemoteAddr) bool {
	if !t.cl.config.AggressivePeerManagement || len(t.churnCooldown) == 0 {
		return false
	}
	entry, ok := t.churnCooldown[churnCooldownKey(addr)]
	return ok && time.Now().Before(entry.until)
}

func churnCooldownDuration(strikes int) time.Duration {
	const (
		baseCooldown = 10 * time.Minute
		maxCooldown  = 30 * time.Minute
	)
	if strikes <= 1 {
		return baseCooldown
	}
	dur := baseCooldown * time.Duration(strikes)
	if dur > maxCooldown {
		return maxCooldown
	}
	return dur
}

func (t *Torrent) hasChurnSlotPressureLocked() bool {
	if t.maxEstablishedConns <= 0 || t.peers.Len() == 0 {
		return false
	}
	margin := min(2, t.maxEstablishedConns/4)
	return len(t.conns) >= t.maxEstablishedConns-margin
}

// churnIfUseless gives a newly-connected peer a short window to report pieces via its bitfield/have messages.
// If after that window the peer has none of the urgent streaming pieces, disconnect it immediately
// instead of holding the connection slot.
func (t *Torrent) churnIfUseless(pc *PeerConn) {
	const probeWindow = 3 * time.Second
	key := churnCooldownKey(pc.RemoteAddr)

	t.cl.lock()
	if t.closed.IsSet() || pc.closed.IsSet() {
		t.cl.unlock()
		return
	}
	now := time.Now()
	giveSecondChance := false
	prevStrikes := 0
	if entry, ok := t.churnCooldown[key]; ok {
		prevStrikes = entry.strikes
		if now.Before(entry.until) {
			if entry.probed {
				if !t.hasChurnSlotPressureLocked() || t.IsSwarmBraking() {
					pc.churnProbeStarted.Store(false)
					t.cl.unlock()
					return
				}
				if now.Sub(entry.lastLog) >= time.Second {
					t.logger.WithDefaultLevel(log.Warning).Printf(
						"[PEXChurn] hash=%s dropping peer %v - still in %v cooldown (strike %d)",
						t.canonicalShortInfohash().HexString(), pc.RemoteAddr,
						entry.until.Sub(now).Round(time.Second), entry.strikes)
					entry.lastLog = now
					t.churnCooldown[key] = entry
				}
				t.countChurnDrop(pc)
				pc.drop()
				t.dropOtherConnsForPeerLocked(pc, key)
				t.cl.unlock()
				return
			}
			giveSecondChance = true
		}
	}
	t.cl.unlock()

	timer := time.NewTimer(probeWindow)
	select {
	case <-t.closed.Done():
		timer.Stop()
		return
	case <-pc.closed.Done():
		timer.Stop()
		return
	case <-timer.C:
	}

	t.cl.lock()
	defer t.cl.unlock()
	if t.closed.IsSet() || pc.closed.IsSet() {
		return
	}
	if !t.hasUrgentPiecesLocked() || t.IsSwarmBraking() || !t.hasChurnSlotPressureLocked() {
		pc.churnProbeStarted.Store(false)
		return
	}

	hasUrgent := false
	now = time.Now()
	for idx, deadlineMs := range t.pieceDeadlines {
		if deadlineMs > 0 && deadlineMs <= now.Add(activeDeadlineHorizon).UnixMilli() &&
			!t.pieceComplete(pieceIndex(idx)) && pc.peerHasPiece(pieceIndex(idx)) {
			hasUrgent = true
			break
		}
	}
	if !hasUrgent {
		for i, p := range t.pieces {
			if p.priority >= PiecePriorityReadahead && !t.pieceComplete(pieceIndex(i)) {
				if pc.peerHasPiece(pieceIndex(i)) {
					hasUrgent = true
					break
				}
			}
		}
	}
	if hasUrgent {
		delete(t.churnCooldown, key)
		return
	}

	now = time.Now()
	if entry, ok := t.churnCooldown[key]; ok && now.Before(entry.until) && entry.probed {
		t.countChurnDrop(pc)
		pc.drop()
		return
	}

	strikes := prevStrikes + 1
	cooldownDur := churnCooldownDuration(strikes)
	t.logger.WithDefaultLevel(log.Warning).Printf(
		"[PEXChurn] hash=%s dropping peer %v - lacks urgent pieces after %v probe (cooldown %v, strike %d)",
		t.canonicalShortInfohash().HexString(), pc.RemoteAddr, probeWindow, cooldownDur, strikes)
	if t.churnCooldown == nil {
		t.churnCooldown = make(map[string]churnCooldownEntry)
	}
	t.pruneChurnCooldownLocked(now)
	t.churnCooldown[key] = churnCooldownEntry{
		until:   now.Add(cooldownDur),
		probed:  giveSecondChance || strikes > 1,
		strikes: strikes,
		lastLog: now,
	}
	t.countChurnDrop(pc)
	pc.drop()
	t.dropOtherConnsForPeerLocked(pc, key)
}

func (t *Torrent) maybeStartChurnProbe(pc *PeerConn) {
	if !t.cl.config.AggressivePeerManagement || pc.closed.IsSet() || !t.hasChurnSlotPressureLocked() || t.IsSwarmBraking() {
		return
	}
	if pc.churnProbeStarted.CompareAndSwap(false, true) {
		go t.churnIfUseless(pc)
	}
}

type churnCooldownEntry struct {
	until   time.Time
	probed  bool
	strikes int
	lastLog time.Time
}

const churnCooldownPruneThreshold = 128

func (t *Torrent) pruneChurnCooldownLocked(now time.Time) {
	if len(t.churnCooldown) < churnCooldownPruneThreshold {
		return
	}
	for k, entry := range t.churnCooldown {
		if !now.Before(entry.until) {
			delete(t.churnCooldown, k)
		}
	}
}

func (t *Torrent) dropOtherConnsForPeerLocked(pc *PeerConn, key string) {
	var toDrop []*PeerConn
	for other := range t.conns {
		if other != pc && churnCooldownKey(other.RemoteAddr) == key {
			toDrop = append(toDrop, other)
		}
	}
	for _, other := range toDrop {
		other.drop()
	}
}

func churnCooldownKey(addr PeerRemoteAddr) string {
	if host, _, err := net.SplitHostPort(addr.String()); err == nil && host != "" {
		return host
	}
	return addr.String()
}

func (t *Torrent) countChurnDrop(pc *PeerConn) {
	t.peerChurnCount.Add(1)
	if pc.utp() {
		t.peerChurnCountUTP.Add(1)
	}
}

func (t *Torrent) PeerChurnCounts() (total, utp int64) {
	return t.peerChurnCount.Load(), t.peerChurnCountUTP.Load()
}

func (t *Torrent) SetStreamDeadlines(firstPiece, numPieces int, first time.Time, pieceInterval time.Duration) {
	t.setStreamDeadlines(firstPiece, numPieces, first, pieceInterval, false)
}

func (t *Torrent) SetStreamDeadlinesIfEarlier(firstPiece, numPieces int, first time.Time, pieceInterval time.Duration) {
	t.setStreamDeadlines(firstPiece, numPieces, first, pieceInterval, true)
}

func (t *Torrent) setStreamDeadlines(firstPiece, numPieces int, first time.Time, pieceInterval time.Duration, onlyEarlier bool) {
	if numPieces <= 0 || pieceInterval <= 0 {
		return
	}
	t.cl.lock()
	defer t.cl.unlock()
	if t.pieceDeadlines == nil {
		t.pieceDeadlines = make(map[int]int64, numPieces)
	}
	if !onlyEarlier && numPieces >= 2 {
		if t.hasDeadlineFirstPiece && (firstPiece < t.lastDeadlineFirstPiece || firstPiece-t.lastDeadlineFirstPiece > hedgeSeekJumpPieces) {
			t.onStreamSeekLocked(time.Now())
		}
		t.lastDeadlineFirstPiece = firstPiece
		t.hasDeadlineFirstPiece = true
	}
	total := t.numPieces()
	var changedPieces []pieceIndex
	for n := 0; n < numPieces; n++ {
		i := firstPiece + n
		if i < 0 || i >= total {
			continue
		}
		ms := first.Add(time.Duration(n) * pieceInterval).UnixMilli()
		if onlyEarlier {
			if cur := t.pieceDeadlines[i]; cur > 0 && cur <= ms {
				continue
			}
		} else if t.pieceDeadlines[i] == ms {
			continue
		}
		t.pieceDeadlines[i] = ms
		t.updatePieceRequestOrderPiece(i)
		changedPieces = append(changedPieces, pieceIndex(i))
	}
	if len(changedPieces) > 0 && !t.disableTriggers {
		for c := range t.conns {
			if !c.isLowOnRequests() {
				continue
			}
			for _, pi := range changedPieces {
				if !t._pendingPieces.Contains(pi) || !c.peerHasPiece(pi) {
					continue
				}
				if c.wireState != nil && c.wireState.Interested() && c.wireState.PeerChoking() && !c.wireState.PeerAllowedFast().Contains(pi) {
					continue
				}
				c.onNeedUpdateRequests("Torrent.SetStreamDeadlines")
				break
			}
		}
		for _, ws := range t.webSeeds {
			for _, pi := range changedPieces {
				if t._pendingPieces.Contains(pi) && ws.hasPiece(pi) {
					ws.onNeedUpdateRequests("Torrent.SetStreamDeadlines")
					break
				}
			}
		}
	}
	t.ensureHedgeWatchdog()
}

func (t *Torrent) ClearStreamDeadlinesRange(firstPiece, numPieces int) {
	t.cl.lock()
	defer t.cl.unlock()
	if len(t.pieceDeadlines) == 0 || numPieces <= 0 {
		return
	}
	end := firstPiece + numPieces
	stale := make([]int, 0, len(t.pieceDeadlines))
	for i := range t.pieceDeadlines {
		if i >= firstPiece && i < end {
			stale = append(stale, i)
		}
	}
	for _, i := range stale {
		delete(t.pieceDeadlines, i)
	}
	if len(t.pieceDeadlines) == 0 {
		t.pieceDeadlines = nil
	}
	for _, i := range stale {
		t.updatePieceRequestOrderPiece(i)
	}
}

func (t *Torrent) PieceDeadlineCount() int {
	t.rLockDomain()
	defer t.rUnlockDomain()
	return len(t.pieceDeadlines)
}

func (t *Torrent) SetSwarmBraking(active bool) {
	prev := t.swarmBrakingActive.Swap(active)
	if prev && !active {
		t.swarmBrakingEndedAt.Store(time.Now().UnixNano())
	}
}

func (t *Torrent) IsSwarmBraking() bool {
	return t.swarmBrakingActive.Load()
}

func (t *Torrent) SetPiecePriorities(priorities map[int]PiecePriority) {
	t.cl.lock()
	defer t.cl.unlock()
	hasUrgent := false
	anyChanged := false
	for i, prio := range priorities {
		if i >= 0 && i < len(t.pieces) {
			idx := pieceIndex(i)
			prevPrio := t.pieces[i].priority
			t.pieces[i].priority = prio
			if t.updatePiecePriorityNoRequests(idx) || prevPrio != prio {
				anyChanged = true
				if !t._pendingPieces.Contains(idx) {
					t.cancelRequestsForPiece(idx)
				}
			}
			if prio >= PiecePriorityReadahead {
				hasUrgent = true
			}
		}
	}
	if anyChanged && !t.disableTriggers {
		for cn := range t.conns {
			cn.onNeedUpdateRequests("Torrent.SetPiecePriorities")
		}
		for _, ws := range t.webSeeds {
			ws.onNeedUpdateRequests("Torrent.SetPiecePriorities")
		}
	}
	if hasUrgent {
		t.ensureHedgeWatchdog()
	}
}

func (t *Torrent) AvailableRange(off, max int64, responsive bool) (avail int64) {
	if !t.haveInfo() {
		return 0
	}

	for max > 0 {
		req, ok := t.offsetRequest(off)
		if !ok {
			break
		}

		pieceIdx := pieceIndex(req.Index)
		pieceOffset := int64(pieceIdx) * t.info.PieceLength
		pieceLen := int64(t.pieceLength(pieceIdx))

		if t.pieceComplete(pieceIdx) {
			canServe := pieceLen - (off - pieceOffset)
			if canServe > max {
				canServe = max
			}
			avail += canServe
			off += canServe
			max -= canServe
			continue
		}

		if !responsive {
			break
		}

		startChunk := chunkIndexFromChunkSpec(req.ChunkSpec, t.chunkSize)
		absStartBit := t.pieceRequestIndexBegin(pieceIdx) + RequestIndex(startChunk)
		pieceEndBit := t.pieceRequestIndexBegin(pieceIdx + 1)

		var it typedRoaring.Iterator[RequestIndex]
		it.Initialize(&t.dirtyChunks)
		it.AdvanceIfNeeded(absStartBit)

		currBit := absStartBit
		for it.HasNext() {
			nextPresent := it.Next()
			if nextPresent != currBit || currBit >= pieceEndBit {
				break
			}
			currBit++
		}

		readyChunks := currBit - absStartBit
		if readyChunks <= 0 {
			break
		}

		canServe := (int64(readyChunks) * int64(t.chunkSize)) - (off - t.requestOffset(req))
		if canServe > (pieceLen - (off - pieceOffset)) {
			canServe = pieceLen - (off - pieceOffset)
		}
		if canServe > max {
			canServe = max
		}

		avail += canServe
		off += canServe
		max -= canServe

		if currBit < pieceEndBit {
			break
		}
	}
	return
}

func (p Piece) DiscardPartial() {
	if p.t.closed.IsSet() {
		return
	}
	p.t.cl.lock()
	defer p.t.cl.unlock()
	if p.t.closed.IsSet() {
		return
	}
	p.t.discardPiecePartial(p.Index())
}

func (t *Torrent) discardPiecePartial(piece pieceIndex) {
	if !t.haveInfo() || piece < 0 || int(piece) >= t.numPieces() {
		return
	}
	p := t.piece(piece)
	t.piecesQueuedForHash.Remove(piece)
	t.cancelRequestsForPiece(piece)
	for p.pendingWritesCount() != 0 || p.state().check != pieceCheckIdle {
		if p.pendingWritesCount() != 0 {
			t.cl.unlock()
			p.waitNoPendingWrites()
			t.cl.lock()
		} else {
			t.cl.event.Wait()
		}
		if t.closed.IsSet() {
			return
		}
		t.piecesQueuedForHash.Remove(piece)
		t.cancelRequestsForPiece(piece)
	}
	t.clearPieceTouchers(piece)
	p.state().failedHashCount = 0
	t.clearParoleLocked(piece)
	t.smartBanCache.ForgetBlockSeq(iterRange(t.pieceRequestIndexBegin(piece), t.pieceRequestIndexBegin(piece+1)))
	t.pendAllChunkSpecs(piece)
	t.updatePieceCompletion(piece)
	t.deferPublishPieceStateChange(piece)
}

const (
	announceMaxConcurrent     = 16
	announcePerTrackerTimeout = 5 * time.Second
	announceCooldownStrikes   = 2
	announceCooldownDuration  = 30 * time.Minute
)

var errTrackerCooledDown = errors.New("tracker cooled down")

func isTorrentUnregisteredError(err error) bool {
	if err == nil {
		return false
	}
	low := strings.ToLower(err.Error())
	return strings.Contains(low, "torrent not registered") ||
		strings.Contains(low, "unregistered torrent")
}

func isTrackerReachabilityError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || isTorrentUnregisteredError(err) {
		return false
	}
	low := strings.ToLower(err.Error())
	if strings.Contains(low, "connection id missmatch") || strings.Contains(low, "connection id mismatch") {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	var de *net.DNSError
	if errors.As(err, &de) {
		return true
	}
	var oe *net.OpError
	if errors.As(err, &oe) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	return strings.Contains(low, "response from tracker: 5") ||
		strings.Contains(low, "response from tracker: 404") ||
		strings.Contains(low, "response from tracker: 410") ||
		strings.Contains(low, "error decoding ") ||
		strings.Contains(low, "unknown scheme")
}

func (cl *Client) isTrackerCooledDown(url string, now time.Time) bool {
	if cl == nil {
		return false
	}
	cl.announceCooldownMu.Lock()
	defer cl.announceCooldownMu.Unlock()
	return cl.isTrackerCooledDownLocked(url, now)
}

func (cl *Client) isTrackerCooledDownLocked(url string, now time.Time) bool {
	until, ok := cl.announceCooldown[url]
	if !ok {
		return false
	}
	if now.Before(until) {
		return true
	}
	delete(cl.announceCooldown, url)
	return false
}

func (t *Torrent) isTorrentTrackerCooledDown(url string, now time.Time) bool {
	if t == nil || t.cl == nil {
		return false
	}
	t.cl.announceCooldownMu.Lock()
	defer t.cl.announceCooldownMu.Unlock()
	if until, ok := t.unregisteredTrackers[url]; ok {
		if now.Before(until) {
			return true
		}
		delete(t.unregisteredTrackers, url)
	}
	return t.cl.isTrackerCooledDownLocked(url, now)
}

func (cl *Client) recordTrackerReachabilityLocked(url string, err error, now time.Time) {
	if !isTrackerReachabilityError(err) {
		if !errors.Is(err, context.Canceled) {
			delete(cl.announceFails, url)
		}
		return
	}
	if cl.announceFails == nil {
		cl.announceFails = make(map[string]int)
	}
	cl.announceFails[url]++
	if cl.announceFails[url] >= announceCooldownStrikes {
		if cl.announceCooldown == nil {
			cl.announceCooldown = make(map[string]time.Time)
		}
		cl.announceCooldown[url] = now.Add(announceCooldownDuration)
		delete(cl.announceFails, url)
	}
}

func (cl *Client) recordTrackerAnnounceResult(url string, err error, now time.Time) {
	if cl == nil {
		return
	}
	cl.announceCooldownMu.Lock()
	defer cl.announceCooldownMu.Unlock()
	if err == nil {
		delete(cl.announceFails, url)
		delete(cl.announceCooldown, url)
		return
	}
	cl.recordTrackerReachabilityLocked(url, err, now)
}

func (t *Torrent) recordTrackerAnnounceResult(url string, err error, now time.Time) {
	if t == nil || t.cl == nil {
		return
	}
	t.cl.announceCooldownMu.Lock()
	defer t.cl.announceCooldownMu.Unlock()
	if err == nil {
		delete(t.unregisteredTrackers, url)
		delete(t.cl.announceFails, url)
		delete(t.cl.announceCooldown, url)
		return
	}
	if isTorrentUnregisteredError(err) {
		if t.unregisteredTrackers == nil {
			t.unregisteredTrackers = make(map[string]time.Time)
		}
		t.unregisteredTrackers[url] = now.Add(announceCooldownDuration)
		return
	}
	t.cl.recordTrackerReachabilityLocked(url, err, now)
}

func (t *Torrent) AnnounceTracked(onDone func(peers, errs, total int, failures []string)) {
	t.cl.lock()
	if t.closed.IsSet() {
		t.cl.unlock()
		if onDone != nil {
			onDone(0, 0, 0, nil)
		}
		return
	}
	type trackerToAnnounce struct {
		key   torrentTrackerAnnouncerKey
		url   string
		tc    tracker.Client
		tier  int
		score int
	}
	var candidates []trackerToAnnounce
	if t.cl.regularTrackerAnnounceDispatcher.trackerClients != nil {
		for key, state := range t.regularTrackerAnnounceState {
			if clientHolder, ok := t.cl.regularTrackerAnnounceDispatcher.trackerClients[key.url]; ok && clientHolder.client != nil {
				tier := 1
				score := 0
				if state != nil && !state.lastOk.Completed.IsZero() && state.consecutiveFailures == 0 {
					tier = 0
					score = -state.lastOk.NumPeers
				} else if state != nil && !state.lastAttemptCompleted.IsZero() {
					tier = 2
					score = state.consecutiveFailures
				}
				candidates = append(candidates, trackerToAnnounce{
					key:   key,
					url:   string(key.url),
					tc:    clientHolder.client,
					tier:  tier,
					score: score,
				})
			}
		}
	}
	t.cl.unlock()

	now := time.Now()
	trackers := make([]trackerToAnnounce, 0, len(candidates))
	for _, tr := range candidates {
		if t.isTorrentTrackerCooledDown(tr.url, now) {
			continue
		}
		trackers = append(trackers, tr)
	}
	if len(trackers) == 0 {
		if onDone != nil {
			onDone(0, 0, 0, nil)
		}
		return
	}
	sort.Slice(trackers, func(i, j int) bool {
		if trackers[i].tier != trackers[j].tier {
			return trackers[i].tier < trackers[j].tier
		}
		if trackers[i].score != trackers[j].score {
			return trackers[i].score < trackers[j].score
		}
		return trackers[i].url < trackers[j].url
	})

	go func() {
		type trackedResult struct {
			url   string
			peers []tracker.Peer
			err   error
			key   torrentTrackerAnnouncerKey
			req   tracker.AnnounceRequest
			opts  trHttp.AnnounceOpt
		}
		parentCtx := t.closedCtx
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		ctx, cancel := context.WithTimeout(parentCtx, 15*time.Second)
		defer cancel()

		jobs := make(chan trackerToAnnounce, len(trackers))
		for _, tr := range trackers {
			jobs <- tr
		}
		close(jobs)

		results := make(chan trackedResult, len(trackers))
		workers := min(announceMaxConcurrent, len(trackers))
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for tr := range jobs {
					if ctx.Err() != nil {
						results <- trackedResult{
							url: tr.url,
							err: ctx.Err(),
							key: tr.key,
						}
						continue
					}

					t.cl.lock()
					if t.closed.IsSet() {
						t.cl.unlock()
						results <- trackedResult{
							url: tr.url,
							err: errTorrentClosed,
							key: tr.key,
						}
						continue
					}
					req := t.announceRequest(tracker.None, tr.key.ShortInfohash)
					opts := t.cl.regularTrackerAnnounceDispatcher.getAnnounceOpts()
					t.cl.unlock()

					reqCtx, reqCancel := context.WithTimeout(ctx, announcePerTrackerTimeout)
					resp, err := tr.tc.Announce(reqCtx, req, opts)
					reqCancel()

					if parentCtx.Err() == nil && !t.closed.IsSet() {
						t.recordTrackerAnnounceResult(tr.url, err, time.Now())
					}

					var peers []tracker.Peer
					if err == nil {
						peers = resp.Peers
					}
					results <- trackedResult{
						url:   tr.url,
						peers: peers,
						err:   err,
						key:   tr.key,
						req:   req,
						opts:  opts,
					}
				}
			}()
		}

		type peerKey struct {
			ip   netip.Addr
			port uint16
		}
		seenPeers := make(map[peerKey]struct{})
		var errs int
		var failures []string
		for range trackers {
			r := <-results
			for _, p := range r.peers {
				if addr, ok := netip.AddrFromSlice(p.IP); ok && p.Port > 0 && p.Port <= 65535 {
					seenPeers[peerKey{ip: addr.Unmap(), port: uint16(p.Port)}] = struct{}{}
				}
			}
			if r.err != nil {
				errs++
				failures = append(failures, r.url+": "+r.err.Error())
			}
			t.cl.lock()
			if !t.closed.IsSet() {
				now := time.Now()
				t.cl.regularTrackerAnnounceDispatcher.updateAnnounceState(r.key, func(state *announceState) {
					state.Err = r.err
					state.lastAttemptCompleted = now
					if r.err != nil {
						state.consecutiveFailures++
					} else {
						state.consecutiveFailures = 0
						state.lastOk = lastAnnounceOk{
							AnnouncedEvent: r.req.Event,
							Interval:       minAnnounceInterval,
							NumPeers:       len(r.peers),
							Completed:      now,
						}
					}
				})
				if len(r.peers) > 0 {
					t.addPeers(peerInfos(nil).AppendFromTracker(r.peers))
				}
			}
			t.cl.unlock()
		}
		wg.Wait()
		if onDone != nil {
			onDone(len(seenPeers), errs, len(trackers), failures)
		}
	}()
}

const (
	holepunchRelayCooldown      = 5 * time.Minute
	holepunchNoSupportTTL       = 30 * time.Minute
	holepunchMaxRelaysPerTarget = 2
	holepunchRelayCooldownCap   = 256
	holepunchNoSupportCap       = 512
)

func normalizeHolepunchErrCode(ec utHolepunch.ErrCode) utHolepunch.ErrCode {
	if ec == 0 || (ec >= utHolepunch.NoSuchPeer && ec <= utHolepunch.NoSelf) {
		return ec
	}
	swapped := utHolepunch.ErrCode(bits.ReverseBytes32(uint32(ec)))
	if swapped >= utHolepunch.NoSuchPeer && swapped <= utHolepunch.NoSelf {
		return swapped
	}
	return ec
}

func pruneAddrPortExpiries(m map[netip.AddrPort]time.Time, now time.Time, capLimit int) {
	if len(m) < capLimit {
		return
	}
	for k, until := range m {
		if !now.Before(until) {
			delete(m, k)
		}
	}
	for k := range m {
		if len(m) < capLimit {
			break
		}
		delete(m, k)
	}
}

func (t *Torrent) recordHolepunchErrorLocked(sender *PeerConn, addrPort netip.AddrPort, errCode utHolepunch.ErrCode, now time.Time) {
	if sender != nil {
		if sender.holepunchCooldown == nil {
			sender.holepunchCooldown = make(map[netip.AddrPort]time.Time)
		}
		pruneAddrPortExpiries(sender.holepunchCooldown, now, holepunchRelayCooldownCap)
		sender.holepunchCooldown[addrPort] = now.Add(holepunchRelayCooldown)
		switch errCode {
		case utHolepunch.NotConnected, utHolepunch.NoSuchPeer, utHolepunch.NoSelf:
			if sender.wireState != nil {
				sender.wireState.ForgetPeerPexLiveConn(addrPort)
			}
		}
	}
	if errCode == utHolepunch.NoSupport {
		if t.holepunchNoSupport == nil {
			t.holepunchNoSupport = make(map[netip.AddrPort]time.Time)
		}
		pruneAddrPortExpiries(t.holepunchNoSupport, now, holepunchNoSupportCap)
		t.holepunchNoSupport[addrPort] = now.Add(holepunchNoSupportTTL)
	}
}

func (t *Torrent) isHolepunchNoSupportLocked(addrPort netip.AddrPort, now time.Time) bool {
	until, ok := t.holepunchNoSupport[addrPort]
	if !ok {
		return false
	}
	if now.Before(until) {
		return true
	}
	delete(t.holepunchNoSupport, addrPort)
	return false
}

func (t *Torrent) trySendHolepunchRendezvousLocked(addrPort netip.AddrPort, now time.Time) error {
	if t.isHolepunchNoSupportLocked(addrPort, now) {
		return errors.New("target does not support holepunch")
	}
	type relayCandidate struct {
		pc       *PeerConn
		priority int
		addr     string
	}
	var candidates []relayCandidate
	for pc := range t.conns {
		if pc.wireState == nil || !pc.supportsExtension(utHolepunch.ExtensionName) || !pc.supportsExtension(pp.ExtensionNamePex) {
			continue
		}
		flags, ok := pc.wireState.PeerPexLiveConn(addrPort)
		if !ok {
			continue
		}
		if until, cooled := pc.holepunchCooldown[addrPort]; cooled {
			if now.Before(until) {
				continue
			}
			delete(pc.holepunchCooldown, addrPort)
		}
		priority := 0
		if flags.Get(pp.PexHolepunchSupport) {
			priority += 2
		}
		if pc.utp() {
			priority++
		}
		candidates = append(candidates, relayCandidate{
			pc:       pc,
			priority: priority,
			addr:     pc.RemoteAddr.String(),
		})
	}
	if len(candidates) == 0 {
		return errors.New("no eligible relays")
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].priority != candidates[j].priority {
			return candidates[i].priority > candidates[j].priority
		}
		return candidates[i].addr < candidates[j].addr
	})
	limit := min(len(candidates), holepunchMaxRelaysPerTarget)
	sent := 0
	for _, cand := range candidates[:limit] {
		pc := cand.pc
		if !pc.wireState.SentRendezvous(addrPort) {
			torrent.Add("holepunch rendezvous skipped for relay awaiting too many replies", 1)
			continue
		}
		if pc.holepunchCooldown == nil {
			pc.holepunchCooldown = make(map[netip.AddrPort]time.Time)
		}
		pruneAddrPortExpiries(pc.holepunchCooldown, now, holepunchRelayCooldownCap)
		pc.holepunchCooldown[addrPort] = now.Add(holepunchRelayCooldown)
		t.logger.Levelf(log.Debug, "sent ut_holepunch rendezvous message to %v for %v", pc, addrPort)
		sendUtHolepunchMsg(pc, utHolepunch.Rendezvous, addrPort, 0)
		sent++
	}
	if sent == 0 {
		return errors.New("no eligible relays")
	}
	return nil
}
