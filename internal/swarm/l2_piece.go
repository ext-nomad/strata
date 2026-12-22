package swarm

import (
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/storage"

	"strata/pkg/logging"
)

const (
	strictEscalationCapSeconds = int64(1800)
	minCleanVerifiedPieces     = int32(4)
	strictCycleCooldown        = 5 * time.Minute
)

type adaptiveShield struct {
	responsiveMode atomic.Bool
	adaptiveShield atomic.Bool
	shieldActive   atomic.Bool

	mu                      sync.Mutex
	hash                    string
	stopped                 bool
	lastCorruption          time.Time
	strictCycle             int32
	verifiedSinceCorruption int32
	lastRestoredAt          time.Time
	onModeChange            func(responsive bool)
	onEvent                 func(eventType string, pieceID int, at time.Time)
	watchdogRunning         bool

	nowFn        func() time.Time
	tickInterval time.Duration

	closeCh <-chan struct{}
	wg      *sync.WaitGroup
	logger  *logging.Logger
}

func (s *adaptiveShield) log() *logging.Logger {
	if s != nil && s.logger != nil {
		return s.logger
	}
	return logger
}

func newAdaptiveShield(closeCh <-chan struct{}, wg *sync.WaitGroup, responsive, adaptive bool) *adaptiveShield {
	s := &adaptiveShield{
		closeCh:      closeCh,
		wg:           wg,
		nowFn:        time.Now,
		tickInterval: time.Second,
	}
	s.responsiveMode.Store(responsive)
	s.adaptiveShield.Store(adaptive)
	return s
}

func (s *adaptiveShield) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *adaptiveShield) SetHash(hash string) {
	s.mu.Lock()
	s.hash = hash
	s.mu.Unlock()
}

func (s *adaptiveShield) Stop() {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
}

func (s *adaptiveShield) IsResponsive() bool {
	return s.responsiveMode.Load() && !s.shieldActive.Load()
}

func (s *adaptiveShield) SetOnModeChange(fn func(responsive bool)) {
	s.mu.Lock()
	s.onModeChange = fn
	s.mu.Unlock()
}

func (s *adaptiveShield) notifyModeChange(responsive bool) {
	s.mu.Lock()
	fn := s.onModeChange
	s.mu.Unlock()
	if fn != nil {
		fn(responsive)
	}
}

func (s *adaptiveShield) SetOnEvent(fn func(eventType string, pieceID int, at time.Time)) {
	s.mu.Lock()
	s.onEvent = fn
	s.mu.Unlock()
}

func (s *adaptiveShield) notifyEvent(eventType string, pieceID int, at time.Time) {
	s.mu.Lock()
	fn := s.onEvent
	s.mu.Unlock()
	if fn != nil {
		fn(eventType, pieceID, at)
	}
}

func (s *adaptiveShield) OnPieceVerified() {
	if !s.shieldActive.Load() {
		return
	}
	s.mu.Lock()
	if s.shieldActive.Load() {
		s.verifiedSinceCorruption++
	}
	s.mu.Unlock()
}

func (s *adaptiveShield) SetResponsiveMode(v bool) {
	prev := s.IsResponsive()
	s.responsiveMode.Store(v)
	if next := s.IsResponsive(); next != prev {
		s.notifyModeChange(next)
	}
}

func (s *adaptiveShield) SetAdaptiveShield(v bool) {
	s.adaptiveShield.Store(v)
}

func (s *adaptiveShield) OnCorruption(pieceID int) bool {
	if s.closeCh != nil {
		select {
		case <-s.closeCh:
			return false
		default:
		}
	}

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return false
	}
	now := s.now()
	s.lastCorruption = now
	notifyStrict := false

	if s.shieldActive.Load() {
		s.verifiedSinceCorruption = 0
	} else if s.adaptiveShield.Load() && s.responsiveMode.Load() {
		if !s.lastRestoredAt.IsZero() && now.Sub(s.lastRestoredAt) >= strictCycleCooldown {
			s.strictCycle = 0
		}
		s.strictCycle++
		cycle := s.strictCycle
		cleanNeeded := int64(30) * int64(max(1, cycle))
		if cleanNeeded > strictEscalationCapSeconds {
			cleanNeeded = strictEscalationCapSeconds
		}
		hashTag := ""
		if s.hash != "" {
			hashTag = " hash=" + s.hash
		}
		s.log().Printf("[AdaptiveShield]%s Corruption detected for piece %d - Force STRICT mode (Shield: ACTIVE, cycle %d, need %ds clean + %d verified pieces)", hashTag, pieceID, cycle, cleanNeeded, minCleanVerifiedPieces)
		s.verifiedSinceCorruption = 0
		s.shieldActive.Store(true)
		notifyStrict = true
	}

	if s.shieldActive.Load() && !s.watchdogRunning {
		if s.closeCh != nil {
			select {
			case <-s.closeCh:
				s.mu.Unlock()
				return false
			default:
			}
		}
		s.watchdogRunning = true
		if s.wg != nil {
			s.wg.Add(1)
		}
		interval := s.tickInterval
		if interval <= 0 {
			interval = time.Second
		}
		go s.runWatchdog(interval)
	}
	s.mu.Unlock()

	s.notifyEvent("corruption", pieceID, now)
	if notifyStrict {
		s.notifyModeChange(false)
		s.notifyEvent("strict", pieceID, now)
	}
	return notifyStrict
}

func (s *adaptiveShield) runWatchdog(interval time.Duration) {
	if s.wg != nil {
		defer s.wg.Done()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.closeCh:
			s.mu.Lock()
			s.watchdogRunning = false
			s.mu.Unlock()
			return
		case <-ticker.C:
			s.mu.Lock()
			if !s.watchdogRunning || s.lastCorruption.IsZero() || !s.shieldActive.Load() {
				s.watchdogRunning = false
				s.mu.Unlock()
				return
			}

			elapsed := s.now().Sub(s.lastCorruption)
			cycle := s.strictCycle
			cleanSec := int64(30) * int64(max(1, cycle))
			if cleanSec > strictEscalationCapSeconds {
				cleanSec = strictEscalationCapSeconds
			}
			cleanNeeded := time.Duration(cleanSec) * time.Second

			if elapsed > cleanNeeded && s.verifiedSinceCorruption >= minCleanVerifiedPieces {
				wasActive := s.shieldActive.Swap(false)
				s.verifiedSinceCorruption = 0
				s.lastCorruption = time.Time{}
				var restoredAt time.Time
				if wasActive {
					s.lastRestoredAt = s.now()
					restoredAt = s.lastRestoredAt
				}
				hash := s.hash
				s.watchdogRunning = false
				s.mu.Unlock()

				if wasActive {
					hashTag := ""
					if hash != "" {
						hashTag = " hash=" + hash
					}
					s.log().Printf("[AdaptiveShield]%s Clean streak detected (%fs) - Restoring FAST mode (Shield: OFF)", hashTag, cleanNeeded.Seconds())
					s.notifyModeChange(s.IsResponsive())
					s.notifyEvent("restore", 0, restoredAt)
				}
				return
			}
			s.mu.Unlock()
		}
	}
}

func (s *adaptiveShield) Reset() {
	s.mu.Lock()
	if !s.lastCorruption.IsZero() && s.now().Sub(s.lastCorruption) < 60*time.Second {
		s.mu.Unlock()
		return
	}
	wasActive := s.shieldActive.Swap(false)
	s.strictCycle = 0
	s.verifiedSinceCorruption = 0
	s.lastCorruption = time.Time{}
	s.lastRestoredAt = time.Time{}
	s.mu.Unlock()

	if wasActive {
		s.notifyModeChange(s.IsResponsive())
		s.notifyEvent("restore", 0, s.now())
	}
}

type memPiece struct {
	piece  *l2Piece
	buffer []byte
	mu     sync.RWMutex
}

func newMemPiece(p *l2Piece) *memPiece {
	return &memPiece{piece: p}
}

func (p *memPiece) WriteAt(b []byte, off int64) (n int, err error) {
	if p.piece == nil || p.piece.cache == nil || p.piece.cache.isClosed.Load() {
		return 0, io.ErrClosedPipe
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.piece.cache.isClosed.Load() {
		return 0, io.ErrClosedPipe
	}

	if off < 0 || off >= p.piece.cache.pieceLength {
		return 0, io.ErrShortWrite
	}

	if p.buffer == nil {
		select {
		case p.piece.cache.cleanTrigger <- struct{}{}:
		default:
		}

		p.buffer = p.piece.cache.getBuffer()
		if p.buffer == nil {
			p.buffer = make([]byte, p.piece.cache.pieceLength)
		}
		p.piece.cache.filled.Add(int64(cap(p.buffer)))
		p.piece.cache.storage.addFilled(int64(cap(p.buffer)))
	}

	n = copy(p.buffer[off:], b)
	p.piece.writeSeq.Add(1)
	end := min(off+int64(n), p.piece.cache.pieceLength)
	if end > p.piece.Size.Load() {
		p.piece.Size.Store(end)
	}

	p.piece.Accessed.Store(time.Now().Unix())
	if p.piece.cache != nil {
		p.piece.accessSeq.Store(p.piece.cache.accessClock.Add(1))
	}
	return n, nil
}

func (p *memPiece) ReadAt(b []byte, off int64) (n int, err error) {
	if p.piece == nil || p.piece.cache == nil || p.piece.cache.isClosed.Load() {
		return 0, io.ErrClosedPipe
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.piece.cache.isClosed.Load() {
		return 0, io.ErrClosedPipe
	}

	if off < 0 || int(off) >= len(p.buffer) {
		return 0, io.EOF
	}

	size := len(b)
	if size+int(off) > len(p.buffer) {
		size = len(p.buffer) - int(off)
		if size < 0 {
			size = 0
		}
	}
	if len(p.buffer) < int(off) || len(p.buffer) < int(off)+size {
		return 0, io.EOF
	}
	n = copy(b, p.buffer[int(off):int(off)+size])
	p.piece.Accessed.Store(time.Now().Unix())
	if p.piece.cache != nil {
		p.piece.accessSeq.Store(p.piece.cache.accessClock.Add(1))
	}
	if int64(len(b))+off >= p.piece.Size.Load() {
		select {
		case p.piece.cache.cleanTrigger <- struct{}{}:
		default:
		}
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

func (p *memPiece) allocated() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return int64(cap(p.buffer))
}

func (p *memPiece) ReleaseWithStatus() (hadBuf, wasComplete bool, writeSeq uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.buffer != nil {
		freed := int64(cap(p.buffer))
		if p.piece != nil && p.piece.cache != nil {
			p.piece.cache.putBuffer(p.buffer)
			p.piece.cache.filled.Add(-freed)
			p.piece.cache.storage.addFilled(-freed)
		}
		p.buffer = nil
		hadBuf = true
	}
	if p.piece != nil {
		wasComplete = p.piece.Complete.Swap(false)
		p.piece.Size.Store(0)
		p.piece.accessSeq.Store(0)
		writeSeq = p.piece.writeSeq.Load()
	}
	return hadBuf, wasComplete, writeSeq
}

func (p *memPiece) Release() bool {
	hadBuf, _, _ := p.ReleaseWithStatus()
	return hadBuf
}

type l2Piece struct {
	storage.PieceImpl

	Id        int
	Size      atomic.Int64
	Complete  atomic.Bool
	Accessed  atomic.Int64
	accessSeq atomic.Uint64
	writeSeq  atomic.Uint64

	mPiece *memPiece
	cache  *l2Cache
}

func newL2Piece(id int, cache *l2Cache) *l2Piece {
	p := &l2Piece{
		Id:    id,
		cache: cache,
	}
	p.mPiece = newMemPiece(p)
	return p
}

func (p *l2Piece) WriteAt(b []byte, off int64) (int, error) {
	return p.mPiece.WriteAt(b, off)
}

func (p *l2Piece) ReadAt(b []byte, off int64) (int, error) {
	return p.mPiece.ReadAt(b, off)
}

func (p *l2Piece) memCost() int64 {
	if p.mPiece != nil {
		return p.mPiece.allocated()
	}
	return p.Size.Load()
}

func (p *l2Piece) MarkComplete() error {
	p.mPiece.mu.Lock()
	if p.mPiece.buffer == nil || p.cache == nil || p.cache.isClosed.Load() {
		p.mPiece.mu.Unlock()
		return nil
	}
	wasComplete := p.Complete.Swap(true)
	p.mPiece.mu.Unlock()

	if !wasComplete {
		if p.cache != nil && p.cache.shield != nil {
			p.cache.shield.OnPieceVerified()
		}
		p.cache.refreshPriorities()
		capVal := p.cache.capacity.Load()
		needClean := capVal > 0 && p.cache.filled.Load() >= (capVal*l2CleanStartPct)/100
		if !needClean && p.cache.storage != nil {
			if gCap := p.cache.storage.capacity.Load(); gCap > 0 && p.cache.storage.totalFilled.Load() >= (gCap*l2CleanStartPct)/100 {
				needClean = true
			}
		}
		if needClean {
			select {
			case p.cache.cleanTrigger <- struct{}{}:
			default:
			}
		}
	}
	return nil
}

func (p *l2Piece) MarkNotComplete() error {
	p.Complete.Store(false)

	var pieceLen int64
	if p.cache != nil {
		pieceLen = p.cache.pieceLength
	}
	if pieceLen == 0 {
		if sz := p.Size.Load(); sz > 0 {
			pieceLen = sz
		}
	}

	if !p.mPiece.Release() {
		return nil
	}

	hashHex := ""
	if p.cache != nil {
		hashHex = p.cache.hash.HexString()
	}
	if p.cache != nil && p.cache.engine != nil {
		p.cache.engine.notifyPieceCorruption(hashHex, p.Id, pieceLen)
	}

	escalated := false
	if p.cache != nil && p.cache.shield != nil {
		escalated = p.cache.shield.OnCorruption(p.Id)
	}

	if escalated && p.cache != nil && p.cache.engine != nil {
		p.cache.engine.notifyStrictEscalation(hashHex)
	}

	return nil
}

func (p *l2Piece) Completion() storage.Completion {
	return storage.Completion{
		Complete: p.Complete.Load(),
		Ok:       true,
	}
}

func (p *l2Piece) Release() {
	writeSeqBefore := p.writeSeq.Load()
	p.Complete.Store(false)
	var torr *torrent.Torrent
	if p.cache != nil && !p.cache.isClosed.Load() {
		p.cache.muPriority.Lock()
		if p.cache.localPriority != nil {
			delete(p.cache.localPriority, p.Id)
		}
		p.cache.muPriority.Unlock()

		p.cache.muReaders.RLock()
		closed := p.cache.isClosed.Load()
		if !closed {
			torr = p.cache.torrent.Load()
		}
		p.cache.muReaders.RUnlock()
		if torr != nil {
			tp := torr.Piece(p.Id)
			tp.SetPriority(torrent.PiecePriorityNone)
			tp.DiscardPartial()
		}
	}
	_, wasComplete, writeSeqAfter := p.mPiece.ReleaseWithStatus()
	if (wasComplete || writeSeqAfter != writeSeqBefore) && torr != nil && p.cache != nil && !p.cache.isClosed.Load() {
		torr.Piece(p.Id).DiscardPartial()
	}
}
