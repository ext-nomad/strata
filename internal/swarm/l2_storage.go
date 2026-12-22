package swarm

import (
	"context"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
	torrenttypes "github.com/anacrolix/torrent/types"

	"strata/internal/policy"
)

const (
	l2TargetFillPct       = 65
	l2CleanStartPct       = 72
	l2SoftThrottlePct     = 85
	l2MaxFreePoolBytes    = 32 << 20
	boundedLingerDuration = 500 * time.Millisecond
)

type l2Storage struct {
	caches        map[metainfo.Hash]*l2Cache
	capacity      atomic.Int64
	totalFilled   atomic.Int64
	freePoolBytes atomic.Int64
	evictMu       sync.Mutex
	engine        *Engine
	mu            sync.Mutex
}

func newL2Storage(capacity int64, engine *Engine) *l2Storage {
	s := &l2Storage{
		caches: make(map[metainfo.Hash]*l2Cache),
		engine: engine,
	}
	s.capacity.Store(capacity)
	return s
}

func (s *l2Storage) OpenTorrent(_ context.Context, info *metainfo.Info, infoHash metainfo.Hash) (storage.TorrentImpl, error) {
	ch := newL2Cache(s.capacity.Load(), s, s.engine)
	ch.Init(info, infoHash)

	s.mu.Lock()
	prev := s.caches[infoHash]
	s.caches[infoHash] = ch
	s.mu.Unlock()

	if prev != nil {
		go func(p *l2Cache) {
			_ = p.Close()
		}(prev)
	}
	s.rebalanceCapacitiesAsync()

	capFunc := func() (int64, bool) {
		return ch.GetCapacity(), true
	}

	return storage.TorrentImpl{
		Piece:    ch.Piece,
		Close:    ch.Close,
		Capacity: &capFunc,
	}, nil
}

func (s *l2Storage) CloseHash(hash metainfo.Hash) {
	s.mu.Lock()
	if s.caches == nil {
		s.mu.Unlock()
		return
	}
	ch, ok := s.caches[hash]
	if ok {
		delete(s.caches, hash)
	}
	s.mu.Unlock()

	if ok {
		_ = ch.Close()
		s.rebalanceCapacities()
	}
}

func (s *l2Storage) Close() error {
	s.mu.Lock()
	caches := make([]*l2Cache, 0, len(s.caches))
	for _, ch := range s.caches {
		caches = append(caches, ch)
	}
	s.caches = make(map[metainfo.Hash]*l2Cache)
	s.mu.Unlock()

	for _, ch := range caches {
		_ = ch.Close()
	}
	return nil
}

func (s *l2Storage) removeCache(hash metainfo.Hash, target *l2Cache) {
	s.mu.Lock()
	deleted := false
	if cur, ok := s.caches[hash]; ok && cur == target {
		delete(s.caches, hash)
		deleted = true
	}
	s.mu.Unlock()

	if deleted {
		s.rebalanceCapacitiesAsync()
	}
}

func (s *l2Storage) GetCache(hash metainfo.Hash) *l2Cache {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.caches[hash]
}

func (s *l2Storage) SetCapacity(capacity int64) {
	if s == nil || capacity <= 0 {
		return
	}
	s.capacity.Store(capacity)
	s.rebalanceCapacities()
}

func (s *l2Storage) addFilled(delta int64) {
	if s == nil || delta == 0 {
		return
	}
	s.totalFilled.Add(delta)
}

func (s *l2Storage) reserveFreePool(n int64) bool {
	if s == nil || n <= 0 {
		return true
	}
	for {
		cur := s.freePoolBytes.Load()
		if cur+n > l2MaxFreePoolBytes {
			return false
		}
		if s.freePoolBytes.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

func (s *l2Storage) releaseFreePool(n int64) {
	if s == nil || n <= 0 {
		return
	}
	s.freePoolBytes.Add(-n)
}

func (s *l2Storage) rebalanceCapacities() {
	s.rebalanceCapacitiesMode(false)
}

func (s *l2Storage) rebalanceCapacitiesAsync() {
	s.rebalanceCapacitiesMode(true)
}

func (s *l2Storage) rebalanceCapacitiesMode(async bool) {
	if s == nil {
		return
	}
	totalCap := s.capacity.Load()
	if totalCap <= 0 {
		return
	}

	s.mu.Lock()
	caches := make([]*l2Cache, 0, len(s.caches))
	for _, ch := range s.caches {
		if ch != nil && !ch.isClosed.Load() {
			caches = append(caches, ch)
		}
	}
	s.mu.Unlock()

	if len(caches) == 0 {
		return
	}

	numStream := 0
	for _, ch := range caches {
		if ch.StreamReaderCount() > 0 {
			numStream++
		}
	}

	for _, ch := range caches {
		var share int64
		if len(caches) == 1 {
			share = totalCap
		} else if ch.StreamReaderCount() > 0 {
			share = totalCap / int64(max(1, numStream))
		} else if numStream > 0 {
			if ch.ActiveReaderCount() > 0 {
				// Active cold start via bounded FetchAhead while another torrent holds StreamReader (e.g. in grace).
				coldStartCap := int64(64 << 20)
				if ch.pieceLength > 0 && ch.pieceLength*3 > coldStartCap {
					coldStartCap = ch.pieceLength * 3
				}
				share = min(totalCap/2, coldStartCap)
			} else {
				// Background scan or idle cache in grace while live stream(s) are active.
				scanCap := int64(32 << 20)
				if ch.pieceLength > 0 && ch.pieceLength*4 > scanCap {
					scanCap = ch.pieceLength * 4
				}
				share = min(totalCap/4, scanCap)
			}
		} else {
			share = totalCap / int64(len(caches))
		}

		minFloor := int64(16 << 20)
		if ch.pieceLength > 0 && ch.pieceLength*2 > minFloor {
			minFloor = ch.pieceLength * 2
		}
		if minFloor > totalCap {
			minFloor = totalCap
		}
		if share < minFloor {
			share = minFloor
		}
		if share > totalCap {
			share = totalCap
		}

		prev := ch.capacity.Swap(share)
		if prev != share {
			if async {
				ch.scheduleRefreshPriorities()
			} else {
				ch.refreshPriorities()
			}
			if ch.filled.Load() > (share*l2CleanStartPct)/100 {
				select {
				case ch.cleanTrigger <- struct{}{}:
				default:
				}
			}
		}
	}
}

func (s *l2Storage) evictExcessGlobal() {
	if s == nil {
		return
	}
	totalCap := s.capacity.Load()
	if totalCap <= 0 {
		return
	}
	targetGlobal := (totalCap * l2TargetFillPct) / 100
	if s.totalFilled.Load() <= targetGlobal {
		return
	}

	s.evictMu.Lock()
	defer s.evictMu.Unlock()

	totalCap = s.capacity.Load()
	if totalCap <= 0 {
		return
	}
	targetGlobal = (totalCap * l2TargetFillPct) / 100
	if s.totalFilled.Load() <= targetGlobal {
		return
	}

	s.mu.Lock()
	caches := make([]*l2Cache, 0, len(s.caches))
	for _, ch := range s.caches {
		if ch != nil && !ch.isClosed.Load() {
			caches = append(caches, ch)
		}
	}
	s.mu.Unlock()

	type globalCandidate struct {
		cache      *l2Cache
		piece      *l2Piece
		hasStreams bool
		overShare  bool
		accessed   int64
		seq        uint64
	}

	var candidates []globalCandidate
	for _, ch := range caches {
		ch.checkReaders()
		ch.muRemove.Lock()
		if ch.isClosed.Load() {
			ch.muRemove.Unlock()
			continue
		}
		rem := ch.getRemPieces()
		ch.muRemove.Unlock()

		hasStreams := ch.StreamReaderCount() > 0
		chCap := ch.capacity.Load()
		overShare := chCap > 0 && ch.filled.Load() > chCap
		for _, p := range rem {
			candidates = append(candidates, globalCandidate{
				cache:      ch,
				piece:      p,
				hasStreams: hasStreams,
				overShare:  overShare,
				accessed:   p.Accessed.Load(),
				seq:        p.accessSeq.Load(),
			})
		}
	}

	if len(candidates) == 0 {
		return
	}

	sort.Slice(candidates, func(i, j int) bool {
		// 1. Prefer evicting caches without active stream readers (idle/grace/scans).
		if candidates[i].hasStreams != candidates[j].hasStreams {
			return !candidates[i].hasStreams
		}
		// 2. Prefer evicting caches currently exceeding their own share.
		if candidates[i].overShare != candidates[j].overShare {
			return candidates[i].overShare
		}
		// 3. Global LRU order.
		if candidates[i].accessed != candidates[j].accessed {
			return candidates[i].accessed < candidates[j].accessed
		}
		if candidates[i].seq != candidates[j].seq {
			return candidates[i].seq < candidates[j].seq
		}
		return candidates[i].piece.Id < candidates[j].piece.Id
	})

	touched := make(map[*l2Cache]struct{})
	for _, cand := range candidates {
		if s.totalFilled.Load() <= targetGlobal {
			break
		}
		if cand.cache.isClosed.Load() {
			continue
		}
		cand.cache.removePiece(cand.piece)
		touched[cand.cache] = struct{}{}
	}
	for ch := range touched {
		if !ch.isClosed.Load() {
			ch.refreshPriorities()
		}
	}
}

func (s *l2Storage) Stats() (capacityBytes, filledBytes int64, pieceCount int) {
	s.mu.Lock()
	capacityBytes = s.capacity.Load()
	caches := make([]*l2Cache, 0, len(s.caches))
	for _, ch := range s.caches {
		if ch != nil {
			caches = append(caches, ch)
		}
	}
	s.mu.Unlock()

	for _, ch := range caches {
		_, f, p := ch.Stats()
		filledBytes += f
		pieceCount += p
	}
	return
}

type l2Cache struct {
	capacity      atomic.Int64
	filled        atomic.Int64
	hash          metainfo.Hash
	pieceLength   int64
	pieceCount    int
	pieces        []*l2Piece
	readers       map[*l2Reader]struct{}
	muReaders     sync.RWMutex
	deadlineMu    sync.Mutex
	activeReaders atomic.Int32
	streamReaders atomic.Int32
	backpressure  atomic.Bool
	isAggressive  atomic.Bool
	masterLimit   atomic.Int32

	boundedLingerStart int
	boundedLingerEnd   int
	boundedLingerUntil time.Time
	lingerResetCh      chan struct{}

	isClosed     atomic.Bool
	closeOnce    sync.Once
	lastCleanNS  atomic.Int64
	accessClock  atomic.Uint64
	lastEvictLog time.Time
	muRemove     sync.Mutex
	torrent      atomic.Pointer[torrent.Torrent]
	cleanTrigger chan struct{}
	cleanStop    chan struct{}
	prioTrigger  chan struct{}

	localPriority map[int]torrenttypes.PiecePriority
	muPriority    sync.Mutex

	pieceInRange []bool
	free         [][]byte
	freeCap      int
	muFree       sync.Mutex

	storage *l2Storage
	engine  *Engine
	shield  *adaptiveShield
	wg      sync.WaitGroup
}

func newL2Cache(capacity int64, stor *l2Storage, eng *Engine) *l2Cache {
	c := &l2Cache{
		storage:          stor,
		engine:           eng,
		readers:          make(map[*l2Reader]struct{}),
		boundedLingerEnd: -1,
		lingerResetCh:    make(chan struct{}, 1),
		cleanTrigger:     make(chan struct{}, 1),
		cleanStop:        make(chan struct{}),
		prioTrigger:      make(chan struct{}, 1),
		localPriority:    make(map[int]torrenttypes.PiecePriority),
	}
	c.capacity.Store(capacity)
	return c
}

func (c *l2Cache) Init(info *metainfo.Info, hash metainfo.Hash) {
	if c.capacity.Load() == 0 {
		c.capacity.Store(info.PieceLength * 4)
	}

	c.pieceLength = info.PieceLength
	c.pieceCount = info.NumPieces()
	c.hash = hash

	responsive, adaptive := true, true
	if c.engine != nil {
		responsive, adaptive = c.engine.shieldConfig()
	}
	c.shield = newAdaptiveShield(c.cleanStop, &c.wg, responsive, adaptive)
	if c.engine != nil {
		c.shield.logger = c.engine.log()
	}
	hHex := hash.HexString()
	if len(hHex) > 8 {
		hHex = hHex[:8]
	}
	c.shield.SetHash(hHex)
	c.shield.SetOnModeChange(func(resp bool) {
		c.SetResponsive(resp)
	})
	fullHash := strings.ToLower(hash.HexString())
	c.shield.SetOnEvent(func(eventType string, pieceID int, at time.Time) {
		if c.engine != nil {
			c.engine.recordShieldEvent(ShieldEvent{
				Hash:    fullHash,
				Type:    eventType,
				TimeMs:  at.UnixMilli(),
				PieceID: pieceID,
			})
		}
	})

	if c.pieceLength > 0 {
		c.freeCap = int(l2MaxFreePoolBytes / c.pieceLength)
		if c.freeCap < 2 {
			c.freeCap = 2
		} else if c.freeCap > 8 {
			c.freeCap = 8
		}
	} else {
		c.freeCap = 4
	}
	c.free = make([][]byte, 0, c.freeCap)
	c.pieceInRange = make([]bool, c.pieceCount)

	c.pieces = make([]*l2Piece, c.pieceCount)
	for i := 0; i < c.pieceCount; i++ {
		c.pieces[i] = newL2Piece(i, c)
	}

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		var retryTimer *time.Timer
		var retryCh <-chan time.Time
		stopRetry := func() {
			if retryTimer != nil {
				if !retryTimer.Stop() {
					select {
					case <-retryTimer.C:
					default:
					}
				}
				retryTimer = nil
				retryCh = nil
			}
		}
		defer stopRetry()

		var lingerTimer *time.Timer
		var lingerCh <-chan time.Time
		stopLinger := func() {
			if lingerTimer != nil {
				if !lingerTimer.Stop() {
					select {
					case <-lingerTimer.C:
					default:
					}
				}
				lingerTimer = nil
				lingerCh = nil
			}
		}
		defer stopLinger()

		runClean := func() {
			if delay := c.cleanPieces(); delay > 0 {
				if retryTimer == nil {
					retryTimer = time.NewTimer(delay)
					retryCh = retryTimer.C
				}
			} else {
				stopRetry()
			}
		}

		for {
			select {
			case <-c.cleanStop:
				return
			case <-c.cleanTrigger:
				runClean()
			case <-c.prioTrigger:
				if !c.isClosed.Load() {
					c.refreshPriorities()
				}
			case <-retryCh:
				retryTimer = nil
				retryCh = nil
				runClean()
			case <-c.lingerResetCh:
				stopLinger()
				c.muReaders.RLock()
				until := c.boundedLingerUntil
				c.muReaders.RUnlock()
				if !until.IsZero() {
					if d := time.Until(until); d > 0 {
						lingerTimer = time.NewTimer(d)
						lingerCh = lingerTimer.C
					} else {
						c.expireBoundedLinger()
					}
				}
			case <-lingerCh:
				lingerTimer = nil
				lingerCh = nil
				c.expireBoundedLinger()
			case <-ticker.C:
				if c.isClosed.Load() {
					return
				}
				if c.torrent.Load() == nil {
					continue
				}
				capVal := c.capacity.Load()
				globalOver := false
				if c.storage != nil {
					if gCap := c.storage.capacity.Load(); gCap > 0 && c.storage.totalFilled.Load() > (gCap*l2CleanStartPct)/100 {
						globalOver = true
					}
				}
				if (capVal > 0 && c.filled.Load() > (capVal*l2CleanStartPct)/100) || globalOver {
					runClean()
				} else if c.activeReaders.Load() > 0 {
					c.checkReaders()
					c.refreshPriorities()
				}
			}
		}
	}()
}

func (c *l2Cache) setBoundedLingerLocked(start, end int, d time.Duration) (prevStart, prevEnd int, hadPrev bool) {
	if c == nil {
		return 0, -1, false
	}
	prevStart, prevEnd, hadPrev = c.takeBoundedLingerLocked()
	if c.isClosed.Load() || end < start || d <= 0 {
		return prevStart, prevEnd, hadPrev
	}
	c.boundedLingerStart = start
	c.boundedLingerEnd = end
	c.boundedLingerUntil = time.Now().Add(d)
	if c.lingerResetCh != nil {
		select {
		case c.lingerResetCh <- struct{}{}:
		default:
		}
	}
	return prevStart, prevEnd, hadPrev
}

func (c *l2Cache) clearBoundedLingerLocked() {
	if c == nil {
		return
	}
	c.boundedLingerStart = 0
	c.boundedLingerEnd = -1
	c.boundedLingerUntil = time.Time{}
}

func (c *l2Cache) takeBoundedLingerLocked() (start, end int, had bool) {
	if c == nil {
		return 0, -1, false
	}
	had = !c.boundedLingerUntil.IsZero() && c.boundedLingerEnd >= c.boundedLingerStart
	start, end = c.boundedLingerStart, c.boundedLingerEnd
	c.clearBoundedLingerLocked()
	return start, end, had
}

func (c *l2Cache) clearLingerDeadlinesLocked(start, end int) {
	if c == nil || end < start {
		return
	}
	tor := c.torrent.Load()
	if tor == nil {
		return
	}

	c.muReaders.RLock()
	curStart, curEnd := c.boundedLingerStart, c.boundedLingerEnd
	hasCurLinger := !c.boundedLingerUntil.IsZero() && c.boundedLingerEnd >= c.boundedLingerStart && time.Now().Before(c.boundedLingerUntil)
	c.muReaders.RUnlock()

	streamRanges := c.activeStreamDeadlineRanges(nil)
	for idx := start; idx <= end; idx++ {
		if hasCurLinger && idx >= curStart && idx <= curEnd {
			continue
		}
		if policy.InPieceRanges(streamRanges, idx) {
			continue
		}
		if _, coveredByOther := c.earliestOtherBoundedDeadline(nil, idx); coveredByOther {
			continue
		}
		tor.ClearStreamDeadlinesRange(idx, 1)
	}
}

func (c *l2Cache) clearBoundedLinger() {
	if c == nil {
		return
	}
	c.deadlineMu.Lock()
	c.muReaders.Lock()
	start, end, had := c.takeBoundedLingerLocked()
	c.muReaders.Unlock()
	if had {
		c.clearLingerDeadlinesLocked(start, end)
	}
	c.deadlineMu.Unlock()
}

func (c *l2Cache) expireBoundedLinger() {
	if c == nil {
		return
	}
	c.deadlineMu.Lock()
	c.muReaders.Lock()
	start, end, had := c.takeBoundedLingerLocked()
	c.muReaders.Unlock()
	if had {
		c.clearLingerDeadlinesLocked(start, end)
	}
	c.deadlineMu.Unlock()
	c.refreshPriorities()
}

func (c *l2Cache) IsResponsive() bool {
	if c != nil && c.shield != nil {
		return c.shield.IsResponsive()
	}
	if c != nil && c.engine != nil {
		return c.engine.IsResponsive()
	}
	return true
}

func (c *l2Cache) ResetShield() {
	if c != nil && c.shield != nil {
		c.shield.Reset()
	}
}

func (c *l2Cache) UpdateShieldConfig(responsive, adaptive bool) {
	if c != nil && c.shield != nil {
		c.shield.SetAdaptiveShield(adaptive)
		c.shield.SetResponsiveMode(responsive)
	}
}

func (c *l2Cache) SetTorrent(tor *torrent.Torrent) {
	c.torrent.Store(tor)
}

func (c *l2Cache) Piece(p metainfo.Piece) storage.PieceImpl {
	if c == nil {
		return nil
	}
	idx := p.Index()
	if idx < 0 || idx >= len(c.pieces) {
		return nil
	}
	return c.pieces[idx]
}

func (c *l2Cache) getBuffer() []byte {
	c.muFree.Lock()
	defer c.muFree.Unlock()
	if len(c.free) == 0 {
		return nil
	}
	b := c.free[len(c.free)-1]
	c.free = c.free[:len(c.free)-1]
	c.storage.releaseFreePool(int64(cap(b)))
	return b
}

func (c *l2Cache) putBuffer(b []byte) {
	if b == nil || int64(cap(b)) < c.pieceLength {
		return
	}
	c.muFree.Lock()
	defer c.muFree.Unlock()
	if len(c.free) < c.freeCap && c.storage.reserveFreePool(int64(cap(b))) {
		clear(b[:c.pieceLength])
		c.free = append(c.free, b[:c.pieceLength])
	}
}

func (c *l2Cache) SetCapacity(capacity int64) {
	if c == nil || capacity <= 0 {
		return
	}
	c.capacity.Store(capacity)
	c.refreshPriorities()
}

func (c *l2Cache) GetCapacity() int64 {
	if c == nil {
		return 0
	}
	return c.capacity.Load()
}

func (c *l2Cache) SetAggressive(enabled bool, masterLimit int) {
	c.isAggressive.Store(enabled)
	if masterLimit > 0 {
		c.masterLimit.Store(int32(masterLimit))
	}
	c.refreshPriorities()
}

func (c *l2Cache) setAggregateBackpressure(active bool) {
	c.backpressure.Store(active)
}

func (c *l2Cache) SetBackpressure(active bool) {
	c.backpressure.Store(active)
	c.muReaders.RLock()
	var readers []*l2Reader
	if !c.isClosed.Load() && c.readers != nil {
		readers = make([]*l2Reader, 0, len(c.readers))
		for r := range c.readers {
			if !r.bounded {
				readers = append(readers, r)
			}
		}
	}
	c.muReaders.RUnlock()

	for _, r := range readers {
		r.SetBackpressure(active)
	}
	c.refreshPriorities()
}

func (c *l2Cache) IsBackpressure() bool {
	return c.backpressure.Load()
}

func (c *l2Cache) ActiveReaderCount() int32 {
	return c.activeReaders.Load()
}

func (c *l2Cache) StreamReaderCount() int32 {
	return c.streamReaders.Load()
}

func (c *l2Cache) refreshPriorities() {
	if c.isClosed.Load() {
		return
	}
	c.setLoadPriority()
}

func (c *l2Cache) scheduleRefreshPriorities() {
	if c == nil || c.isClosed.Load() || c.prioTrigger == nil {
		return
	}
	select {
	case c.prioTrigger <- struct{}{}:
	default:
	}
}

func (c *l2Cache) cleanPieces() time.Duration {
	if c.isClosed.Load() {
		return 0
	}

	nowNS := time.Now().UnixNano()
	filled := c.filled.Load()
	capVal := c.capacity.Load()

	var globalCap, globalFilled int64
	if c.storage != nil {
		globalCap = c.storage.capacity.Load()
		globalFilled = c.storage.totalFilled.Load()
	}

	localOver := capVal > 0 && filled > (capVal*l2CleanStartPct)/100
	globalOver := globalCap > 0 && globalFilled > (globalCap*l2CleanStartPct)/100
	if !localOver && !globalOver {
		c.refreshPriorities()
		return 0
	}

	lastNS := c.lastCleanNS.Load()
	minInterval := int64(200 * time.Millisecond)
	if (capVal > 0 && filled > capVal) || (globalCap > 0 && globalFilled > globalCap) {
		minInterval = 0
	} else if (capVal > 0 && filled >= (capVal*l2SoftThrottlePct)/100) || (globalCap > 0 && globalFilled >= (globalCap*l2SoftThrottlePct)/100) {
		minInterval = int64(50 * time.Millisecond)
	}
	if minInterval > 0 && nowNS-lastNS < minInterval {
		c.refreshPriorities()
		return time.Duration(minInterval - (nowNS - lastNS))
	}

	c.checkReaders()

	var remPieces []*l2Piece
	c.muRemove.Lock()
	if c.isClosed.Load() {
		c.muRemove.Unlock()
		return 0
	}
	c.lastCleanNS.Store(nowNS)
	if localOver {
		remPieces = c.getRemPieces()
	}
	c.muRemove.Unlock()

	if localOver {
		targetFill := (capVal * l2TargetFillPct) / 100
		if c.filled.Load() > targetFill && c.pieceLength > 0 {
			for _, p := range remPieces {
				if c.filled.Load() <= targetFill || c.isClosed.Load() {
					break
				}
				c.removePiece(p)
			}
		}
	}

	if c.storage != nil {
		if gCap := c.storage.capacity.Load(); gCap > 0 && c.storage.totalFilled.Load() > (gCap*l2CleanStartPct)/100 {
			c.storage.evictExcessGlobal()
		}
	}

	c.refreshPriorities()

	return 0
}

func (c *l2Cache) removePiece(p *l2Piece) {
	if p == nil {
		return
	}
	p.Release()
}

func (c *l2Cache) checkReaders() {
	if c == nil || c.isClosed.Load() {
		return
	}
	c.muReaders.RLock()
	if c.isClosed.Load() || c.readers == nil {
		c.muReaders.RUnlock()
		return
	}
	readers := make([]*l2Reader, 0, len(c.readers))
	for r := range c.readers {
		readers = append(readers, r)
	}
	c.muReaders.RUnlock()

	for _, r := range readers {
		r.checkReader()
	}
}

func (c *l2Cache) getRemPieces() []*l2Piece {
	piecesRemove := make([]*l2Piece, 0)
	fill := int64(0)

	ranges := make([]policy.PieceRange, 0)
	c.muReaders.RLock()
	if c.isClosed.Load() || c.readers == nil {
		c.muReaders.RUnlock()
		return nil
	}
	readers := make([]*l2Reader, 0, len(c.readers))
	for r := range c.readers {
		readers = append(readers, r)
	}
	c.muReaders.RUnlock()

	for _, r := range readers {
		if r.isUse.Load() {
			ranges = append(ranges, r.getPiecesRange())
		}
	}
	ranges = policy.MergePieceRanges(ranges)

	policy.FillPieceInRange(c.pieceInRange, ranges, c.pieceCount)

	nowUnix := time.Now().Unix()
	for id, p := range c.pieces {
		sz := p.Size.Load()
		if sz > 0 {
			fill += p.memCost()
		}
		inRange := false
		if id >= 0 && id < len(c.pieceInRange) {
			inRange = c.pieceInRange[id]
		} else if len(c.pieceInRange) == 0 {
			inRange = policy.InPieceRanges(ranges, id)
		}

		complete := p.Complete.Load()
		accessed := p.Accessed.Load()
		isAbandoned := !complete && (nowUnix-accessed >= policy.AbandonedPieceTTL)

		if policy.PieceEvictable(sz, complete, inRange, isAbandoned) {
			piecesRemove = append(piecesRemove, p)
		}
	}

	sort.Slice(piecesRemove, func(i, j int) bool {
		ai := piecesRemove[i].Accessed.Load()
		aj := piecesRemove[j].Accessed.Load()
		if ai != aj {
			return ai < aj
		}
		si := piecesRemove[i].accessSeq.Load()
		sj := piecesRemove[j].accessSeq.Load()
		if si != sj {
			return si < sj
		}
		return piecesRemove[i].Id < piecesRemove[j].Id
	})

	capVal := c.capacity.Load()
	if fill > capVal && len(piecesRemove) == 0 {
		now := time.Now()
		if now.Sub(c.lastEvictLog) > 5*time.Second {
			c.lastEvictLog = now
			c.engine.log().Printf("[WARN] Cache over capacity but all pieces protected: %dMB/%dMB; active readers: %v", fill>>20, capVal>>20, c.activeReaders.Load())
		}
	}

	return piecesRemove
}

func (c *l2Cache) calcLoadCount(numReaders int) int {
	if numReaders <= 0 {
		numReaders = 1
	}

	effectiveLimit := 25
	if ml := int(c.masterLimit.Load()); ml > 0 {
		effectiveLimit = ml
	} else if c.engine != nil {
		c.engine.cfgMu.RLock()
		if c.engine.cfg.ConnectionsLimit > 0 {
			effectiveLimit = c.engine.cfg.ConnectionsLimit
		}
		c.engine.cfgMu.RUnlock()
	}

	count := effectiveLimit / numReaders
	if !c.isAggressive.Load() {
		count = int(float64(effectiveLimit)*0.8) / numReaders
	}

	minSlots := 1
	if c.pieceLength > 0 {
		minSlots = int((8 << 20) / c.pieceLength)
		if minSlots < 1 {
			minSlots = 1
		}
	}

	capVal := c.capacity.Load()
	softOver := capVal > 0 && c.filled.Load() > (capVal*l2SoftThrottlePct/100)
	if !softOver && c.storage != nil {
		if gCap := c.storage.capacity.Load(); gCap > 0 && c.storage.totalFilled.Load() > (gCap*l2SoftThrottlePct/100) {
			softOver = true
		}
	}
	if softOver {
		softSlots := minSlots
		if c.pieceLength > 0 {
			if s := int((16 << 20) / c.pieceLength); s > softSlots {
				softSlots = s
			}
		}
		count = softSlots
	}

	count = policy.PieceBudgetCount(count, capVal, c.pieceLength)
	if count < minSlots {
		count = minSlots
	}

	return count
}

func (c *l2Cache) syncPrioritiesLocked(desired map[int]torrenttypes.PiecePriority) map[int]torrenttypes.PiecePriority {
	batch := make(map[int]torrenttypes.PiecePriority)

	for id, prio := range desired {
		if c.localPriority[id] != prio {
			c.localPriority[id] = prio
			batch[id] = prio
		}
	}

	for id := range c.localPriority {
		if _, ok := desired[id]; !ok {
			delete(c.localPriority, id)
			if id >= 0 && id < len(c.pieces) && (c.pieces[id] == nil || !c.pieces[id].Complete.Load()) {
				batch[id] = torrent.PiecePriorityNone
			}
		}
	}

	return batch
}

func (c *l2Cache) applyPriorities(desired map[int]torrenttypes.PiecePriority) {
	c.muPriority.Lock()
	defer c.muPriority.Unlock()

	batch := c.syncPrioritiesLocked(desired)
	if len(batch) > 0 {
		if torr := c.torrent.Load(); torr != nil {
			torr.SetPiecePriorities(batch)
		}
	}
}

func (c *l2Cache) setLoadPriority() {
	c.muReaders.RLock()
	if c.isClosed.Load() || c.readers == nil || c.pieceLength <= 0 {
		c.muReaders.RUnlock()
		return
	}

	capVal := c.capacity.Load()
	highPriorityWindow := int(capVal / c.pieceLength / 10)
	if highPriorityWindow < 5 {
		highPriorityWindow = 5
	}

	desired := make(map[int]torrenttypes.PiecePriority)

	activeNonBP := 0
	for r := range c.readers {
		if !r.bounded && r.isUse.Load() && !r.backpressure.Load() {
			activeNonBP++
		}
	}
	if activeNonBP <= 0 {
		activeNonBP = 1
	}
	count := c.calcLoadCount(activeNonBP)

	for r := range c.readers {
		if !r.isUse.Load() {
			continue
		}
		if !r.bounded && r.backpressure.Load() {
			readerPos := r.getReaderPiece()
			if r.file != nil {
				fileFirst, fileCount := r.filePieceRange()
				if fileCount <= 0 || readerPos < fileFirst || readerPos >= fileFirst+fileCount {
					continue
				}
			}
			if readerPos >= 0 && readerPos < len(c.pieces) {
				p := c.pieces[readerPos]
				if p != nil && !p.Complete.Load() {
					if curPrio, exists := desired[readerPos]; !exists || torrent.PiecePriorityHigh > curPrio {
						desired[readerPos] = torrent.PiecePriorityHigh
					}
				}
			}
			continue
		}

		readerPos := r.getReaderPiece()
		readerRAHPos := r.getReaderRAHPiece()
		end := r.getPiecesRange().End

		fileLast := len(c.pieces) - 1
		if r.file != nil {
			fileFirst, fileCount := r.filePieceRange()
			if fileCount <= 0 {
				continue
			}
			fileLast = fileFirst + fileCount - 1
			if readerPos > fileLast {
				continue
			}
			if readerPos < fileFirst {
				readerPos = fileFirst
			}
		}

		maxPieces := count
		if r.bounded {
			if end < readerPos {
				end = readerPos
			}
			span := end - readerPos + 1
			boundedMax := count
			if boundedMax < 2 && (capVal <= 0 || capVal >= 2*c.pieceLength) {
				boundedMax = 2
			}
			if span < boundedMax {
				maxPieces = span
			} else {
				maxPieces = boundedMax
			}
		} else {
			if end < readerPos+count {
				end = readerPos + count
			}
		}
		if end > fileLast {
			end = fileLast
		}

		limit := 0
		for i := readerPos; i <= end && i < len(c.pieces) && limit < maxPieces; i++ {
			if i < 0 {
				continue
			}
			p := c.pieces[i]
			if p == nil || !p.Complete.Load() {
				var prio torrenttypes.PiecePriority
				if i == readerPos {
					prio = torrent.PiecePriorityNow
				} else if i == readerPos+1 {
					prio = torrent.PiecePriorityNext
				} else if r.bounded {
					prio = torrent.PiecePriorityReadahead
				} else if i > readerPos && i <= readerRAHPos {
					prio = torrent.PiecePriorityReadahead
				} else if i > readerRAHPos && i <= readerRAHPos+highPriorityWindow {
					prio = torrent.PiecePriorityHigh
				} else if i > readerRAHPos+highPriorityWindow {
					prio = torrent.PiecePriorityNormal
				}
				if prio != 0 {
					if curPrio, exists := desired[i]; !exists || prio > curPrio {
						desired[i] = prio
					}
				}
				limit++
			}
		}
	}

	if !c.boundedLingerUntil.IsZero() && c.boundedLingerEnd >= c.boundedLingerStart && time.Now().Before(c.boundedLingerUntil) {
		for i := c.boundedLingerStart; i <= c.boundedLingerEnd && i < len(c.pieces); i++ {
			if i < 0 {
				continue
			}
			p := c.pieces[i]
			if p == nil || !p.Complete.Load() {
				var prio torrenttypes.PiecePriority
				if i == c.boundedLingerStart {
					prio = torrent.PiecePriorityNow
				} else if i == c.boundedLingerStart+1 {
					prio = torrent.PiecePriorityNext
				} else {
					prio = torrent.PiecePriorityReadahead
				}
				if curPrio, exists := desired[i]; !exists || prio > curPrio {
					desired[i] = prio
				}
			}
		}
	}

	c.muReaders.RUnlock()
	c.applyPriorities(desired)
}

func (c *l2Cache) SafetyFactor() float64 {
	if c == nil || c.pieceLength <= 0 {
		return 0.85
	}
	if c.pieceLength >= 8<<20 {
		return 0.70
	} else if c.pieceLength >= 4<<20 {
		return 0.75
	}
	return 0.85
}

func (c *l2Cache) Close() error {
	c.closeOnce.Do(func() {
		c.muRemove.Lock()
		c.muReaders.Lock()

		c.isClosed.Store(true)
		c.clearBoundedLingerLocked()
		close(c.cleanStop)

		c.readers = nil

		c.muReaders.Unlock()
		c.muRemove.Unlock()

		if c.shield != nil {
			c.shield.Stop()
		}

		c.wg.Wait()

		if c.storage != nil {
			c.storage.removeCache(c.hash, c)
		}

		for _, p := range c.pieces {
			if p != nil {
				p.Release()
			}
		}

		c.muFree.Lock()
		var freed int64
		for _, b := range c.free {
			freed += int64(cap(b))
		}
		c.storage.releaseFreePool(freed)
		c.free = nil
		c.muFree.Unlock()
	})
	return nil
}

func (c *l2Cache) Stats() (capacity, filled int64, pieceCount int) {
	capacity = c.capacity.Load()
	filled = c.filled.Load()

	for _, p := range c.pieces {
		if p != nil && p.Complete.Load() {
			pieceCount++
		}
	}
	return
}

func (s *l2Storage) UpdateShieldConfig(responsive, adaptive bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	caches := make([]*l2Cache, 0, len(s.caches))
	for _, ch := range s.caches {
		if ch != nil && !ch.isClosed.Load() {
			caches = append(caches, ch)
		}
	}
	s.mu.Unlock()

	for _, ch := range caches {
		ch.UpdateShieldConfig(responsive, adaptive)
	}
}

func (c *l2Cache) SetResponsive(responsive bool) {
	if c == nil || c.isClosed.Load() {
		return
	}
	c.muReaders.RLock()
	if c.isClosed.Load() || c.readers == nil {
		c.muReaders.RUnlock()
		return
	}
	readers := make([]*l2Reader, 0, len(c.readers))
	for r := range c.readers {
		readers = append(readers, r)
	}
	c.muReaders.RUnlock()

	for _, r := range readers {
		r.syncResponsive(responsive)
	}
}
