package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"strata/internal/cache"
	"strata/internal/policy"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

const sessionTorrentWait = 5 * time.Second

const (
	flightWaitStallTimeout = 1 * time.Second
	flightWaitMaxTimeout   = 4 * time.Second
)

type activeFetch struct {
	start        int64
	end          int64
	written      *atomic.Int64
	inBackground bool
	stale        bool
	cancel       context.CancelFunc
}

func (f *activeFetch) relevantFor(off int64) bool {
	return off >= f.start && off < f.end
}

type fetchFlight struct {
	start  int64
	end    int64
	done   chan struct{}
	mu     sync.Mutex
	notify chan struct{}
}

func newFetchFlight(start, end int64) *fetchFlight {
	return &fetchFlight{
		start:  start,
		end:    end,
		done:   make(chan struct{}),
		notify: make(chan struct{}),
	}
}

func (fl *fetchFlight) signalProgress() {
	fl.mu.Lock()
	close(fl.notify)
	fl.notify = make(chan struct{})
	fl.mu.Unlock()
}

func (fl *fetchFlight) progressCh() <-chan struct{} {
	fl.mu.Lock()
	ch := fl.notify
	fl.mu.Unlock()
	return ch
}

func (fl *fetchFlight) covers(start, end int64) bool {
	if fl.end <= fl.start {
		return true
	}
	return start >= fl.start && end <= fl.end
}

type flightTable struct {
	flights sync.Map // "path:chunkOff" -> *fetchFlight
}

func newFlightTable() *flightTable {
	return &flightTable{}
}

func (ft *flightTable) registerFlight(path string, start, end int64) func() {
	_, cleanup := ft.registerRange(path, start, end)
	return cleanup
}

func (ft *flightTable) registerRange(path string, start, end int64) (notify func(), cleanup func()) {
	_, notify, cleanup = ft.registerOrJoin(path, start, end, end, false)
	return notify, cleanup
}

func (ft *flightTable) registerOrJoin(path string, start, end, joinEnd int64, allowJoin bool) (existing *fetchFlight, notify func(), cleanup func()) {
	if start >= end {
		return nil, func() {}, func() {}
	}
	if joinEnd <= start {
		joinEnd = end
	}
	firstChunk := (start / FlightChunkSize) * FlightChunkSize
	if allowJoin {
		firstKey := fmt.Sprintf("%s:%d", path, firstChunk)
		if val, ok := ft.flights.Load(firstKey); ok {
			fl := val.(*fetchFlight)
			if fl.covers(start, joinEnd) {
				return fl, nil, nil
			}
		}
	}

	var registered []string
	fl := newFetchFlight(start, end)

	for chunkOff := firstChunk; chunkOff < end; chunkOff += FlightChunkSize {
		key := fmt.Sprintf("%s:%d", path, chunkOff)
		if !allowJoin {
			ft.flights.Store(key, fl)
			registered = append(registered, key)
			continue
		}
		if existingVal, loaded := ft.flights.LoadOrStore(key, fl); !loaded {
			registered = append(registered, key)
		} else if chunkOff == firstChunk {
			existingFl := existingVal.(*fetchFlight)
			if existingFl.covers(start, joinEnd) {
				return existingFl, nil, nil
			}
		}
	}

	var once sync.Once
	cleanup = func() {
		once.Do(func() {
			for _, key := range registered {
				ft.flights.CompareAndDelete(key, fl)
			}
			close(fl.done)
		})
	}
	return nil, fl.signalProgress, cleanup
}

func (ft *flightTable) waitFlight(ctx context.Context, fl *fetchFlight, checkReady func() bool) (ready bool, waited bool, timedOut bool) {
	if fl == nil {
		return false, false, false
	}
	if ctx != nil && ctx.Err() != nil {
		return false, false, false
	}
	if checkReady != nil && checkReady() {
		return true, true, false
	}

	now := time.Now()
	stallDeadline := now.Add(flightWaitStallTimeout)
	maxDeadline := now.Add(flightWaitMaxTimeout)

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		progCh := fl.progressCh()
		if checkReady != nil && checkReady() {
			return true, true, false
		}
		select {
		case <-fl.done:
			if checkReady != nil && checkReady() {
				return true, true, false
			}
			return false, true, false
		default:
		}

		now = time.Now()
		waitUntil := stallDeadline
		if maxDeadline.Before(waitUntil) {
			waitUntil = maxDeadline
		}
		rem := waitUntil.Sub(now)
		if rem <= 0 {
			return false, waited, true
		}

		if timer == nil {
			timer = time.NewTimer(rem)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(rem)
		}

		select {
		case <-fl.done:
			if checkReady != nil && checkReady() {
				return true, true, false
			}
			return false, true, false
		case <-progCh:
			waited = true
			stallDeadline = time.Now().Add(flightWaitStallTimeout)
		case <-ctxDone:
			return false, false, false
		case <-timer.C:
			return false, waited, true
		}
	}
}

func (ft *flightTable) waitForReady(ctx context.Context, path string, start, end int64, checkReady func() bool) (ready bool, waited bool, timedOut bool) {
	if start >= end {
		return false, false, false
	}
	if ctx != nil && ctx.Err() != nil {
		return false, false, false
	}
	firstChunk := (start / FlightChunkSize) * FlightChunkSize
	seen := make(map[*fetchFlight]struct{})
	for chunkOff := firstChunk; chunkOff < end; chunkOff += FlightChunkSize {
		key := fmt.Sprintf("%s:%d", path, chunkOff)
		if val, ok := ft.flights.Load(key); ok {
			fl := val.(*fetchFlight)
			if _, dup := seen[fl]; dup {
				continue
			}
			seen[fl] = struct{}{}
			if checkReady != nil && !fl.covers(start, end) {
				continue
			}
			r, w, to := ft.waitFlight(ctx, fl, checkReady)
			if w {
				waited = true
			}
			if r {
				return true, true, false
			}
			if ctx != nil && ctx.Err() != nil {
				return false, false, false
			}
			if to {
				return false, waited, true
			}
		}
	}
	return false, waited, false
}

func (ft *flightTable) wait(ctx context.Context, path string, start, end int64) (waited bool, timedOut bool) {
	_, waited, timedOut = ft.waitForReady(ctx, path, start, end, nil)
	return waited, timedOut
}

// SessionConfig contains settings for opening a FileSession.
type SessionConfig struct {
	Path              string
	Hash              string
	FileID            int
	FileOffset        int64
	Size              int64
	UsesWarmup        bool
	PieceLen          int64
	Budget            int64
	RewindGuardPct    int
	LazyPump          bool
	FetchAhead        AheadFetcher
	FetchBlock        BlockFetcher
	FetchBlockPeek    BlockFetcher
	Reader            ChunkReader
	PieceLengthSource PieceLengthSource
	Reacquirer        TorrentReacquirer
	EnsureWoken       func(ctx context.Context) (string, int, error)
	Observer          func(off, n int64, isPlayer bool)
	IsConfirmed       func() bool
	IsPaused          func(leadExceeded bool) bool
	IsStopped         func() bool
	PlayerRate        func() float64
	Swarm             *swarm.Engine
}

// FileSession implements the Session interface for streaming virtual files.
type FileSession struct {
	cfg               SessionConfig
	mgr               *Manager
	cache             *cache.Store
	pump              atomic.Pointer[Pump]
	activePlayerReads atomic.Int32
	pumpCfg           PumpConfig
	fetchCtx          context.Context
	fetchCancel       context.CancelFunc
	probeTimeouts     atomic.Int32
	woken             atomic.Bool

	tailMu         sync.Mutex
	lastPlayerOff  int64
	tailSeqStart   int64
	tailSeqEnd     int64
	inTailPlayback bool

	fetchMu       sync.Mutex
	nextFetchID   uint64
	activeFetches map[uint64]*activeFetch

	mu      sync.Mutex
	closed  atomic.Bool
	fetchWg sync.WaitGroup
}

var _ Session = (*FileSession)(nil)

// NewFileSession creates a new FileSession bound to a Manager and its cache.
func NewFileSession(cfg SessionConfig, m *Manager) *FileSession {
	if cfg.Swarm == nil && m != nil {
		cfg.Swarm = m.Swarm()
	}

	var c *cache.Store
	if m != nil {
		c = m.cache
	}

	fs := &FileSession{
		cfg:   cfg,
		mgr:   m,
		cache: c,
	}
	fs.woken.Store(cfg.EnsureWoken == nil)
	fs.fetchCtx, fs.fetchCancel = context.WithCancel(context.Background())

	pieceLen := cfg.PieceLen
	if pieceLen <= 0 && cfg.PieceLengthSource != nil && cfg.Hash != "" {
		pieceLen = cfg.PieceLengthSource.PieceLength(cfg.Hash)
	}
	if pieceLen > 0 {
		fs.cfg.PieceLen = pieceLen
	}

	fileOffset := cfg.FileOffset
	if fileOffset == 0 && cfg.Swarm != nil && cfg.Hash != "" && cfg.FileID > 0 {
		if off, _, ok := cfg.Swarm.FileBounds(cfg.Hash, cfg.FileID); ok {
			fileOffset = off
			fs.cfg.FileOffset = off
		}
	}

	var pumpIsPaused func(bool) bool
	if cfg.IsPaused != nil {
		pumpIsPaused = func(leadExceeded bool) bool {
			if fs.activePlayerReads.Load() > 0 {
				return false
			}
			return cfg.IsPaused(leadExceeded)
		}
	}

	pumpCfg := PumpConfig{
		Path:              cfg.Path,
		Hash:              cfg.Hash,
		FileID:            cfg.FileID,
		FileOffset:        fileOffset,
		Size:              cfg.Size,
		UsesWarmup:        cfg.UsesWarmup,
		ReadAheadBudget:   cfg.Budget,
		RewindGuardPct:    cfg.RewindGuardPct,
		PieceLen:          pieceLen,
		Cache:             c,
		Reader:            cfg.Reader,
		Swarm:             cfg.Swarm,
		Manager:           m,
		PieceLengthSource: cfg.PieceLengthSource,
		Reacquirer:        cfg.Reacquirer,
		IsConfirmed:       cfg.IsConfirmed,
		IsPaused:          pumpIsPaused,
		IsStopped:         cfg.IsStopped,
		PlayerRate:        cfg.PlayerRate,
	}
	fs.pumpCfg = pumpCfg

	if m != nil {
		if cfg.LazyPump {
			m.HoldPath(cfg.Path, cfg.Hash, cfg.FileID)
			if cfg.EnsureWoken == nil && cfg.IsConfirmed != nil && cfg.IsConfirmed() {
				fs.EnsurePump()
			}
		} else {
			p, _, err := m.AcquireOrAttach(pumpCfg)
			if err == nil && p != nil {
				fs.pump.Store(p)
			}
		}
	}

	return fs
}

func (s *FileSession) targetSnapshot() (hash string, fileID int, pieceLen int64) {
	s.mu.Lock()
	hash = s.cfg.Hash
	fileID = s.cfg.FileID
	pieceLen = s.cfg.PieceLen
	s.mu.Unlock()
	return hash, fileID, pieceLen
}

// UpdateTarget updates the resolved torrent hash and file ID for this session.
func (s *FileSession) UpdateTarget(hash string, fileID int) {
	s.mu.Lock()
	prevHash := s.cfg.Hash
	prevFileID := s.cfg.FileID
	if hash != "" {
		s.cfg.Hash = hash
		s.pumpCfg.Hash = hash
	}
	if fileID > 0 {
		s.cfg.FileID = fileID
		s.pumpCfg.FileID = fileID
	}
	if s.cfg.PieceLen <= 0 && s.cfg.PieceLengthSource != nil && s.cfg.Hash != "" {
		if pl := s.cfg.PieceLengthSource.PieceLength(s.cfg.Hash); pl > 0 {
			s.cfg.PieceLen = pl
			s.pumpCfg.PieceLen = pl
		}
	}
	if s.cfg.Swarm != nil && s.cfg.Hash != "" && s.cfg.FileID > 0 &&
		(s.cfg.Hash != prevHash || s.cfg.FileID != prevFileID || s.cfg.FileOffset == 0) {
		if off, _, ok := s.cfg.Swarm.FileBounds(s.cfg.Hash, s.cfg.FileID); ok {
			s.cfg.FileOffset = off
			s.pumpCfg.FileOffset = off
			if p := s.pump.Load(); p != nil {
				p.fileOffset.Store(off)
			}
		}
	}
	path := s.cfg.Path
	finalHash := s.cfg.Hash
	finalFileID := s.cfg.FileID
	mgr := s.mgr
	swarmEng := s.cfg.Swarm
	isConfirmed := s.cfg.IsConfirmed
	if mgr != nil {
		mgr.UpdateHolding(path, finalHash, finalFileID)
	}
	s.mu.Unlock()

	if finalHash != "" && swarmEng != nil && isConfirmed != nil && isConfirmed() {
		swarmEng.SetPriorityHolder(finalHash, path, true)
		if tr := swarmEng.PeekTorrent(finalHash); tr != nil {
			tr.SetAggressiveMode(true, 0)
		}
	}
}

func (s *FileSession) effectiveBudget() int64 {
	if s != nil && s.mgr != nil {
		if b := s.mgr.ReadAheadBudget(); b > 0 {
			return b
		}
	}
	return s.cfg.Budget
}

func (s *FileSession) chunkSize() int64 {
	if s != nil && s.cache != nil && s.cache.RAM() != nil {
		if cs := s.cache.RAM().ChunkSize(s.cfg.Path); cs > 0 {
			return cs
		}
	}
	return policy.DefaultChunkSize
}

// EnsurePump lazily acquires or attaches a background pump for this session.
func (s *FileSession) EnsurePump() {
	if s.closed.Load() || s.pump.Load() != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() || s.pump.Load() != nil || s.mgr == nil {
		return
	}
	cfg := s.pumpCfg
	if b := s.mgr.ReadAheadBudget(); b > 0 {
		cfg.ReadAheadBudget = b
	}
	if pct := s.mgr.RewindGuardPct(); pct > 0 {
		cfg.RewindGuardPct = pct
	}
	p, _, err := s.mgr.AcquireOrAttachHeld(cfg)
	if err == nil && p != nil {
		s.pump.Store(p)
	}
}

// Close releases resources associated with the session.
func (s *FileSession) Close() error {
	s.mu.Lock()
	if s.closed.Swap(true) {
		s.mu.Unlock()
		return nil
	}
	if s.fetchCancel != nil {
		s.fetchCancel()
	}

	confirmed := false
	if s.cfg.IsConfirmed != nil {
		confirmed = s.cfg.IsConfirmed()
	}

	mgr := s.mgr
	closeTier := policy.TierProbe
	if confirmed {
		closeTier = policy.TierConfirmed
	} else if mgr != nil {
		closeTier = mgr.SessionTier(s.cfg.Path)
	}

	p := s.pump.Swap(nil)
	if mgr != nil {
		mgr.Release(s.cfg.Path, closeTier, p == nil && s.cfg.LazyPump)
	}
	s.mu.Unlock()

	s.fetchWg.Wait()
	return nil
}

func (s *FileSession) isPlayerRead(off int64) bool {
	if s.mgr == nil {
		return true
	}
	return s.mgr.IsPlayerRead(s.cfg.Path, off)
}

func (s *FileSession) reacquireTorrent() bool {
	hash, _, _ := s.targetSnapshot()
	if s.cfg.Reacquirer == nil || hash == "" {
		return false
	}
	return s.cfg.Reacquirer.ReacquireTorrent(hash)
}

func (s *FileSession) isUnpromotedLazyProbe() bool {
	if !s.cfg.LazyPump || s.pump.Load() != nil {
		return false
	}
	if s.cfg.IsConfirmed != nil && s.cfg.IsConfirmed() {
		return false
	}
	if s.mgr != nil && s.mgr.SessionTier(s.cfg.Path) >= policy.TierInferredWarm {
		return false
	}
	return true
}

func (s *FileSession) classifyTailProbe(off int64, target int, isPlayerRead bool, inTailZone bool, mgrTailPlayback bool) bool {
	if !inTailZone {
		if isPlayerRead {
			s.tailMu.Lock()
			s.lastPlayerOff = off + int64(target)
			s.tailSeqStart = 0
			s.tailSeqEnd = 0
			s.inTailPlayback = false
			s.tailMu.Unlock()
		}
		return false
	}
	if !isPlayerRead || s.isUnpromotedLazyProbe() {
		return true
	}

	s.tailMu.Lock()
	defer s.tailMu.Unlock()

	if mgrTailPlayback || (s.lastPlayerOff > 0 && off >= s.lastPlayerOff-64<<10 && off <= s.lastPlayerOff+4<<20) {
		s.inTailPlayback = true
		if end := off + int64(target); end > s.lastPlayerOff {
			s.lastPlayerOff = end
		}
		return false
	}
	if s.tailSeqEnd > 0 && off >= s.tailSeqEnd-64<<10 && off <= s.tailSeqEnd+512<<10 {
		if end := off + int64(target); end > s.tailSeqEnd {
			s.tailSeqEnd = end
		}
		if s.tailSeqEnd-s.tailSeqStart >= policy.TailPlaybackConfirmBytes {
			s.inTailPlayback = true
			s.lastPlayerOff = s.tailSeqEnd
			return false
		}
		return true
	}
	s.tailSeqStart = off
	s.tailSeqEnd = off + int64(target)
	s.inTailPlayback = false
	return true
}

func (s *FileSession) sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	var fuseDone <-chan struct{}
	if ctx != nil {
		fuseDone = ctx.Done()
	}
	var fetchDone <-chan struct{}
	if s.fetchCtx != nil {
		fetchDone = s.fetchCtx.Done()
	}

	select {
	case <-timer.C:
		return true
	case <-fuseDone:
		return false
	case <-fetchDone:
		return false
	}
}

func (s *FileSession) probeTimeoutFor(isProbe bool) (time.Duration, bool) {
	if !isProbe {
		return 0, false
	}
	timeouts := s.probeTimeouts.Load()
	if timeouts >= ProbeMaxConsecutiveTimeouts {
		return 0, true
	}
	base := policy.ProbeReadTimeout
	if timeouts == 1 {
		retry := ProbeRetryTimeout
		if base/2 < retry {
			retry = base / 2
		}
		if retry <= 0 {
			retry = time.Millisecond
		}
		return retry, false
	}
	return base, false
}

func (s *FileSession) recordReadOutcome(isProbe bool, n int, err error) {
	if n > 0 && err == nil {
		s.probeTimeouts.Store(0)
		return
	}
	if isProbe && errors.Is(err, context.DeadlineExceeded) {
		s.probeTimeouts.Add(1)
	}
}

func (s *FileSession) invokeBlockFetch(fuseCtx context.Context, timeout time.Duration, peek bool, off int64, buf []byte) (int, error) {
	var fetcher BlockFetcher
	if peek {
		fetcher = s.cfg.FetchBlockPeek
		if fetcher == nil {
			fetcher = s.cfg.FetchBlock
		}
	} else {
		fetcher = s.cfg.FetchBlock
	}

	if fetcher == nil {
		return 0, errors.New("no block fetcher configured")
	}

	baseCtx := s.fetchCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	var reqCtx context.Context
	var reqCancel context.CancelFunc
	if timeout > 0 {
		reqCtx, reqCancel = context.WithTimeout(baseCtx, timeout)
	} else {
		reqCtx, reqCancel = context.WithCancel(baseCtx)
	}
	defer reqCancel()

	if fuseCtx != nil {
		stopFuse := context.AfterFunc(fuseCtx, reqCancel)
		defer stopFuse()
	}
	hash, fileID, _ := s.targetSnapshot()
	return fetcher(reqCtx, hash, fileID, off, buf)
}

func (s *FileSession) fetchBlockWithRetry(fuseCtx context.Context, probeTimeout time.Duration, isPeek bool, off int64, buf []byte) (int, error) {
	var n int
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if s.closed.Load() || (fuseCtx != nil && fuseCtx.Err() != nil) {
			return 0, context.Canceled
		}
		n, err = s.invokeBlockFetch(fuseCtx, probeTimeout, isPeek, off, buf)
		if err == nil && n > 0 {
			break
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			break
		}
		if attempt < 2 {
			if !s.sleepCtx(fuseCtx, 500*time.Millisecond) {
				err = context.Canceled
				break
			}
		}
	}
	return n, err
}

func (s *FileSession) notify(off, n int64, isPlayer bool) {
	if s.mgr != nil && s.mgr.metrics != nil {
		s.mgr.metrics.CountPlaybackRead()
	}
	if s.cfg.Observer != nil {
		s.cfg.Observer(off, n, isPlayer)
	}
}

func (s *FileSession) registerActiveFetch(start, end int64, written *atomic.Int64, cancel context.CancelFunc) uint64 {
	s.fetchMu.Lock()
	defer s.fetchMu.Unlock()
	s.nextFetchID++
	id := s.nextFetchID
	if s.activeFetches == nil {
		s.activeFetches = make(map[uint64]*activeFetch)
	}
	s.activeFetches[id] = &activeFetch{
		start:   start,
		end:     end,
		written: written,
		cancel:  cancel,
	}
	return id
}

func (s *FileSession) unregisterActiveFetch(id uint64) {
	if id == 0 {
		return
	}
	s.fetchMu.Lock()
	delete(s.activeFetches, id)
	s.fetchMu.Unlock()
}

func (s *FileSession) markFetchBackground(id uint64) {
	if id == 0 {
		return
	}
	s.fetchMu.Lock()
	var cancel context.CancelFunc
	if f, ok := s.activeFetches[id]; ok {
		if f.stale {
			cancel = f.cancel
			delete(s.activeFetches, id)
		} else {
			f.inBackground = true
		}
	}
	s.fetchMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *FileSession) cancelStaleFetches(off int64) {
	s.fetchMu.Lock()
	var cancels []context.CancelFunc
	for id, f := range s.activeFetches {
		if !f.relevantFor(off) {
			if f.inBackground {
				cancels = append(cancels, f.cancel)
				delete(s.activeFetches, id)
			} else {
				f.stale = true
			}
		}
	}
	s.fetchMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (s *FileSession) retargetSeek(p *Pump, off int64) {
	s.cancelStaleFetches(off)
	if p != nil {
		p.InterruptAndSeek(off)
	}
}

func (s *FileSession) classifyCacheSource(src cache.Source) ReadSource {
	switch src {
	case cache.SourceWarmupHead, cache.SourceWarmupTail:
		return ReadSourceWarmHead
	default:
		return ReadSourceRAM
	}
}

func (s *FileSession) readFromCache(buf []byte, off int64, target int, isPlayerRead bool, countDedup bool) (int, ReadSource, bool) {
	if s.cache == nil {
		return 0, 0, false
	}
	hash, fileID, _ := s.targetSnapshot()
	n, src, err := s.cache.ReadAt(s.cfg.Path, hash, fileID, buf, off, s.cfg.Size, s.cfg.UsesWarmup)
	if err == nil && n == target {
		s.probeTimeouts.Store(0)
		if countDedup && s.mgr != nil && s.mgr.metrics != nil {
			s.mgr.metrics.CountFlightDedup()
		}
		rsrc := s.classifyCacheSource(src)
		s.onServed(off, int64(n), isPlayerRead)
		return n, rsrc, true
	}
	return 0, 0, false
}

func (s *FileSession) tryRecoverTorrentGone(fuseCtx context.Context, deadline *time.Time) (retry bool, canceled bool) {
	if deadline.IsZero() {
		*deadline = time.Now().Add(sessionTorrentWait)
	}
	if time.Now().Before(*deadline) {
		if !s.reacquireTorrent() {
			if !s.sleepCtx(fuseCtx, 100*time.Millisecond) {
				return false, true
			}
		}
		return true, false
	}
	return false, false
}

func (s *FileSession) onServed(off, n int64, isPlayer bool) {
	s.notify(off, n, isPlayer)
}

// ReadAt reads len(p) bytes from the underlying stream at offset off.
func (s *FileSession) ReadAt(dest []byte, off int64) (int, error) {
	return s.ReadAtContext(context.Background(), dest, off)
}

// ReadAtContext reads len(dest) bytes honoring context cancellation.
func (s *FileSession) ReadAtContext(fuseCtx context.Context, dest []byte, off int64) (int, error) {
	n, _, err := s.ReadAtWithSource(fuseCtx, dest, off)
	return n, err
}

// ReadAtWithSource reads len(dest) bytes honoring context cancellation and reports the actual ReadSource.
func (s *FileSession) ReadAtWithSource(fuseCtx context.Context, dest []byte, off int64) (int, ReadSource, error) {
	if fuseCtx == nil {
		fuseCtx = context.Background()
	}
	if fuseCtx.Err() != nil {
		return 0, ReadSourceNetwork, fuseCtx.Err()
	}
	if len(dest) == 0 {
		return 0, ReadSourceRAM, nil
	}
	if off >= s.cfg.Size {
		return 0, ReadSourceRAM, io.EOF
	}

	if s.cfg.EnsureWoken == nil && s.cfg.LazyPump && s.pump.Load() == nil && s.cfg.IsConfirmed != nil && s.cfg.IsConfirmed() {
		s.EnsurePump()
	}
	p := s.pump.Load()

	target := len(dest)
	if off+int64(target) > s.cfg.Size {
		target = int(s.cfg.Size - off)
	}
	buf := dest[:target]

	isPlayerRead := s.isPlayerRead(off)

	isTail := false
	if s.mgr != nil {
		isTail = s.mgr.IsPathTailProbe(s.cfg.Path, off, s.cfg.Size)
	} else {
		s.tailMu.Lock()
		established := s.lastPlayerOff >= policy.PlayerMinOffset || s.inTailPlayback
		s.tailMu.Unlock()
		if established {
			isTail = policy.IsTailProbe(off, s.cfg.Size)
		} else {
			isTail = policy.IsStartupTailProbe(off, s.cfg.Size)
		}
	}
	mgrTailPlayback := s.mgr != nil && s.mgr.IsTailPlayback(s.cfg.Path)
	isTailProbe := s.classifyTailProbe(off, target, isPlayerRead, isTail, mgrTailPlayback)

	var logger *logging.Logger
	if s.mgr != nil {
		logger = s.mgr.logger
	}

	// Check Two-Level Cache (RAM + SSD Warmup)
	if n, rsrc, ok := s.readFromCache(buf, off, target, isPlayerRead, false); ok {
		if !isTailProbe && isPlayerRead && p != nil {
			if _, kind := policy.DecidePumpReanchor(p.EffectiveOffset(), off, p.WarmupSkipOffset(), s.effectiveBudget(), s.chunkSize(), false); kind == policy.SeekNone {
				s.activePlayerReads.Add(1)
				p.UpdatePlayerOffset(off)
				s.activePlayerReads.Add(-1)
			}
		}
		return n, rsrc, nil
	}

	isProbe := s.isUnpromotedLazyProbe() || !isPlayerRead
	probeTimeout, failFast := s.probeTimeoutFor(isProbe)
	if failFast {
		return 0, ReadSourceNetwork, context.DeadlineExceeded
	}

	retargeted := false
	if isPlayerRead && !isTailProbe {
		s.cancelStaleFetches(off)
		if p != nil {
			if jumpTo, kind := policy.DecidePumpReanchor(p.EffectiveOffset(), off, p.WarmupSkipOffset(), s.effectiveBudget(), s.chunkSize(), true); kind != policy.SeekNone {
				s.retargetSeek(p, jumpTo)
				retargeted = true
			}
		}
		// Synchronize player position with pump
		s.activePlayerReads.Add(1)
		defer s.activePlayerReads.Add(-1)
		if p != nil {
			p.UpdatePlayerOffset(off)
		}
	}

	// Lazy wake on cache miss before any network read or in-flight wait
	if s.cfg.EnsureWoken != nil {
		wakeCtx := fuseCtx
		var wakeCancel context.CancelFunc
		if probeTimeout > 0 {
			wakeCtx, wakeCancel = context.WithTimeout(fuseCtx, probeTimeout)
		}
		wHash, wFileID, wErr := s.cfg.EnsureWoken(wakeCtx)
		if wakeCancel != nil {
			wakeCancel()
		}
		if wErr != nil {
			s.recordReadOutcome(isProbe, 0, wErr)
			return 0, ReadSourceNetwork, wErr
		}
		s.woken.Store(true)
		curHash, curFileID, _ := s.targetSnapshot()
		if (wHash != "" && wHash != curHash) || (wFileID > 0 && wFileID != curFileID) {
			s.UpdateTarget(wHash, wFileID)
		}
		if n, rsrc, ok := s.readFromCache(buf, off, target, isPlayerRead, false); ok {
			return n, rsrc, nil
		}
		if s.cfg.LazyPump && s.pump.Load() == nil && s.cfg.IsConfirmed != nil && s.cfg.IsConfirmed() {
			s.EnsurePump()
		}
		if newP := s.pump.Load(); newP != nil && p == nil {
			p = newP
			if !isTailProbe && isPlayerRead {
				p.UpdatePlayerOffset(off)
			}
		}
	}
	if p == nil {
		if newP := s.pump.Load(); newP != nil {
			p = newP
		}
	}

	if isPlayerRead && !isTailProbe && !retargeted && p != nil {
		if jumpTo, kind := policy.DecidePumpReanchor(p.EffectiveOffset(), off, p.WarmupSkipOffset(), s.effectiveBudget(), s.chunkSize(), true); kind != policy.SeekNone {
			s.retargetSeek(p, jumpTo)
		}
	}

	hash, fileID, pieceLen := s.targetSnapshot()

	// In-flight table wait
	var waitedInFlight bool
	var flightTimedOut bool
	if s.mgr != nil && s.mgr.flights != nil {
		var ready bool
		var servedN int
		var servedSrc ReadSource
		ready, waitedInFlight, flightTimedOut = s.mgr.flights.waitForReady(fuseCtx, s.cfg.Path, off, off+int64(target), func() bool {
			if n, rsrc, ok := s.readFromCache(buf, off, target, isPlayerRead, true); ok {
				servedN = n
				servedSrc = rsrc
				return true
			}
			return false
		})
		if ready {
			return servedN, servedSrc, nil
		}
	}
	if waitedInFlight {
		if n, rsrc, ok := s.readFromCache(buf, off, target, isPlayerRead, true); ok {
			return n, rsrc, nil
		}
	}

	// Tail probes: stateless FetchBlockPeek without RAM caching
	if isTailProbe {
		if s.cfg.FetchBlockPeek != nil || s.cfg.FetchBlock != nil {
			n, err := s.fetchBlockWithRetry(fuseCtx, probeTimeout, true, off, buf)
			s.recordReadOutcome(isProbe, n, err)
			stopped := s.cfg.IsStopped != nil && s.cfg.IsStopped()
			if n > 0 && !s.closed.Load() && !stopped && s.cfg.UsesWarmup && s.cache != nil && hash != "" {
				warm := s.cache.Warm()
				if warm != nil && !warm.TailReady(hash, fileID) && s.cfg.Size > warm.TailSize() && off+int64(n) >= s.cfg.Size-warm.TailSize() {
					warm.WriteTail(hash, fileID, buf[:n], off, s.cfg.Size, isVerifiedStream(s.cfg.Swarm, hash))
				}
			}
			if err != nil && !errors.Is(err, context.Canceled) && logger != nil {
				logger.Printf("Tail FetchBlock error for %s (off=%d): %v", s.cfg.Path, off, err)
			}
			return n, ReadSourceNetwork, err
		}
	}

	// Scanner reads while pump is active: stateless FetchBlock, but written to RAM
	if !isPlayerRead {
		if s.cfg.FetchBlockPeek != nil || s.cfg.FetchBlock != nil {
			n, err := s.fetchBlockWithRetry(fuseCtx, probeTimeout, true, off, buf)
			s.recordReadOutcome(isProbe, n, err)
			if n > 0 && s.cache != nil {
				s.cache.WriteThrough(s.cfg.Path, hash, fileID, off, buf[:n], s.cfg.Size, false, false)
			}
			if err != nil && !errors.Is(err, context.Canceled) && logger != nil {
				logger.Printf("Scanner FetchBlock error for %s (off=%d): %v", s.cfg.Path, off, err)
			}
			return n, ReadSourceNetwork, err
		}
	}

	// Main FetchAhead streaming read path
	var aheadCause error
	var recoveryDeadline time.Time

	if s.cfg.FetchAhead != nil {
		const (
			activePumpFetchMin = int64(2 << 20)
			activePumpFetchMax = int64(4 << 20)
		)
		chunkSize := s.chunkSize()
		var fetchSize int64
		if p != nil {
			pl := pieceLen
			if pl <= 0 && s.cfg.PieceLengthSource != nil && hash != "" {
				pl = s.cfg.PieceLengthSource.PieceLength(hash)
			}
			desired := max(pl, activePumpFetchMin)
			if desired > activePumpFetchMax {
				desired = activePumpFetchMax
			}
			chunkRem := ((off/chunkSize)+1)*chunkSize - off
			if chunkRem > 0 && chunkRem < desired {
				fetchSize = chunkRem
			} else {
				fetchSize = desired
			}
		} else if s.isUnpromotedLazyProbe() {
			fetchSize = ProbeFetchAheadSize
			pl := pieceLen
			if pl <= 0 && s.cfg.PieceLengthSource != nil && hash != "" {
				pl = s.cfg.PieceLengthSource.PieceLength(hash)
			}
			if pl > fetchSize {
				const maxProbePieceFetch = int64(4 << 20)
				fetchSize = min(pl, maxProbePieceFetch)
			}
		} else {
			fetchSize = chunkSize
		}

		if budget := s.effectiveBudget(); budget > 0 && fetchSize > budget {
			fetchSize = budget
		}
		if off+fetchSize > s.cfg.Size {
			fetchSize = s.cfg.Size - off
		}
		if fetchSize < int64(target) {
			fetchSize = int64(target)
		}

		allowJoin := !flightTimedOut
		var staleCanceled bool

		var n int
		var err error

		for attempt := 0; attempt < 3; attempt++ {
			if s.closed.Load() || (fuseCtx != nil && fuseCtx.Err() != nil) {
				return 0, ReadSourceNetwork, context.Canceled
			}

			flightNotify := func() {}
			flightCleanup := func() {}
			if s.mgr != nil && s.mgr.flights != nil {
				var existing *fetchFlight
				existing, flightNotify, flightCleanup = s.mgr.flights.registerOrJoin(
					s.cfg.Path,
					off,
					off+fetchSize,
					off+int64(target),
					allowJoin,
				)
				if existing != nil {
					var servedN int
					var servedSrc ReadSource
					ready, _, _ := s.mgr.flights.waitFlight(fuseCtx, existing, func() bool {
						if n, rsrc, ok := s.readFromCache(buf, off, target, isPlayerRead, true); ok {
							servedN = n
							servedSrc = rsrc
							return true
						}
						return false
					})
					if ready {
						return servedN, servedSrc, nil
					}
					if n, rsrc, ok := s.readFromCache(buf, off, target, isPlayerRead, true); ok {
						return n, rsrc, nil
					}
					if fuseCtx.Err() != nil {
						return 0, ReadSourceNetwork, fuseCtx.Err()
					}
					allowJoin = false
					attempt--
					continue
				}
			}

			if !staleCanceled {
				s.cancelStaleFetches(off)
				staleCanceled = true
			}

			var bufPtr *[]byte
			var fetchBuf []byte
			if s.mgr != nil {
				bp := s.mgr.bufPool.Get().(*[]byte)
				if int64(len(*bp)) >= fetchSize {
					bufPtr = bp
					fetchBuf = (*bufPtr)[:fetchSize]
				} else {
					s.mgr.bufPool.Put(bp)
					fetchBuf = make([]byte, fetchSize)
				}
			} else {
				fetchBuf = make([]byte, fetchSize)
			}

			var fillCtx context.Context
			var fillCancel context.CancelFunc
			if probeTimeout > 0 {
				fillCtx, fillCancel = context.WithTimeout(s.fetchCtx, probeTimeout)
			} else {
				fillCtx, fillCancel = context.WithCancel(s.fetchCtx)
			}

			fetchWritten := &atomic.Int64{}
			fetchID := s.registerActiveFetch(off, off+fetchSize, fetchWritten, fillCancel)

			var lastWritten int
			var releaseOnce sync.Once
			releaseBuf := func() {
				releaseOnce.Do(func() {
					if s.mgr != nil && bufPtr != nil && len(*bufPtr) >= policy.DefaultChunkSize {
						s.mgr.bufPool.Put(bufPtr)
						bufPtr = nil
					}
				})
			}

			var cleanupOnce sync.Once
			cleanup := func() {
				cleanupOnce.Do(func() {
					s.unregisterActiveFetch(fetchID)
					fillCancel()
					flightCleanup()
					s.fetchWg.Done()
					releaseBuf()
				})
			}

			var corruptGen uint64
			var warmGen uint64
			if s.cache != nil {
				corruptGen = s.cache.CorruptionGen()
				warmGen = s.cache.WarmGen(hash)
			}
			s.fetchWg.Add(1)

			panicked := true
			func() {
				defer func() {
					if panicked {
						cleanup()
					}
				}()
				cb := func(total int, done bool, verified bool, fillErr error) {
					if fillErr == nil && total > lastWritten {
						fetchWritten.Store(int64(total))
						if !s.closed.Load() && fillCtx.Err() == nil && s.cache != nil {
							deltaOff := off + int64(lastWritten)
							delta := fetchBuf[lastWritten:total]
							s.cache.WriteThroughChecked(s.cfg.Path, hash, fileID, deltaOff, delta, s.cfg.Size, s.cfg.UsesWarmup, verified, corruptGen, warmGen)
							flightNotify()
						}
						lastWritten = total
					}
					if done {
						cleanup()
					}
				}

				var stopFuse func() bool
				if fuseCtx != nil {
					stopFuse = context.AfterFunc(fuseCtx, fillCancel)
				}
				n, err = s.cfg.FetchAhead(fillCtx, hash, fileID, off, fetchBuf, buf, cb)
				if stopFuse != nil {
					stopFuse()
				}
				panicked = false
			}()
			if err != nil || n <= 0 {
				cleanup()
			} else {
				s.markFetchBackground(fetchID)
			}

			if err == nil && n > 0 {
				break
			}
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				break
			}
			if aheadCause == nil && err != nil {
				aheadCause = err
			}
			if errors.Is(err, swarm.ErrTorrentGone) {
				if retry, canceled := s.tryRecoverTorrentGone(fuseCtx, &recoveryDeadline); canceled {
					err = context.Canceled
					break
				} else if retry {
					attempt--
					continue
				}
			}
			if attempt < 2 {
				if !s.sleepCtx(fuseCtx, 500*time.Millisecond) {
					err = context.Canceled
					break
				}
			}
		}

		if err == nil && n > 0 {
			s.probeTimeouts.Store(0)
			s.notify(off, int64(n), isPlayerRead)
			return n, ReadSourceNetwork, nil
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			s.recordReadOutcome(isProbe, 0, err)
			return 0, ReadSourceNetwork, err
		}
		if err != nil && (!errors.Is(err, context.Canceled) || !s.closed.Load()) && logger != nil {
			logger.Printf("FetchAhead failed for %s (off=%d, target=%d): %v", s.cfg.Path, off, target, err)
		}
	}

	// Fallback to FetchBlock
	if s.cfg.FetchBlock != nil {
		var n int
		var err error
		var corruptGen uint64
		var warmGen uint64
		if s.cache != nil {
			corruptGen = s.cache.CorruptionGen()
			warmGen = s.cache.WarmGen(hash)
		}
		for attempt := 0; attempt < 3; attempt++ {
			if s.closed.Load() || (fuseCtx != nil && fuseCtx.Err() != nil) {
				return 0, ReadSourceNetwork, context.Canceled
			}
			n, err = s.invokeBlockFetch(fuseCtx, probeTimeout, false, off, buf)
			if err == nil && n > 0 {
				break
			}
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				break
			}
			if errors.Is(err, swarm.ErrTorrentGone) {
				if retry, canceled := s.tryRecoverTorrentGone(fuseCtx, &recoveryDeadline); canceled {
					err = context.Canceled
					break
				} else if retry {
					attempt--
					continue
				}
			}
			if attempt < 2 {
				if !s.sleepCtx(fuseCtx, 500*time.Millisecond) {
					err = context.Canceled
					break
				}
			}
		}
		s.recordReadOutcome(isProbe, n, err)
		if n > 0 && s.cache != nil {
			s.cache.WriteThroughChecked(s.cfg.Path, hash, fileID, off, buf[:n], s.cfg.Size, s.cfg.UsesWarmup, false, corruptGen, warmGen)
		}
		if err != nil {
			if aheadCause != nil && errors.Is(aheadCause, swarm.ErrEngineStream) {
				err = aheadCause
			}
			if !errors.Is(err, context.Canceled) && logger != nil {
				logger.Printf("FetchBlock failed for %s (off=%d, target=%d): %v", s.cfg.Path, off, target, err)
			}
		}
		if n > 0 {
			s.notify(off, int64(n), isPlayerRead)
		}
		return n, ReadSourceNetwork, err
	}

	return 0, ReadSourceNetwork, errors.New("no fetcher configured")
}
