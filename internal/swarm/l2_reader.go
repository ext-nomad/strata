package swarm

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"

	"strata/internal/policy"
)

const (
	deadlineRateInterval   = 1 * time.Second
	deadlineRateAlpha      = 0.3
	deadlineUpdateInterval = 2 * time.Second
	deadlineMaxPieces      = 64
	deadlineMinRate        = 64 * 1024 // 64 KB/s
	deadlineStaleAfter     = 15 * time.Second

	boundedDeadlineLead     = 1 * time.Second
	boundedDeadlineInterval = 250 * time.Millisecond

	pausedDeadlineLead          = 10 * time.Minute
	pausedDeadlineRefreshBefore = 5 * time.Minute
	deadlineUrgentNotifyHorizon = 12 * time.Second
	deadlineMinPieces           = 4
)

type playbackDeadlineState struct {
	mu         sync.RWMutex
	playerOff  int64
	demandRate float64
	paused     bool
	hasState   bool
}

func (s *playbackDeadlineState) Set(playerOff int64, demandRate float64, paused bool) {
	if playerOff < 0 {
		playerOff = 0
	}
	s.mu.Lock()
	s.playerOff = playerOff
	s.demandRate = demandRate
	s.paused = paused
	s.hasState = true
	s.mu.Unlock()
}

func (s *playbackDeadlineState) Snapshot() (playerOff int64, demandRate float64, paused bool, hasState bool) {
	s.mu.RLock()
	playerOff = s.playerOff
	demandRate = s.demandRate
	paused = s.paused
	hasState = s.hasState
	s.mu.RUnlock()
	return
}

func (s *playbackDeadlineState) HasState() bool {
	s.mu.RLock()
	ok := s.hasState
	s.mu.RUnlock()
	return ok
}

type l2Reader struct {
	tr        torrent.Reader
	file      *torrent.File
	cache     *l2Cache
	torr      *Torrent
	engine    *Engine
	parentCtx context.Context
	ctx       context.Context
	cancel    context.CancelFunc

	closed            atomic.Bool
	isUse             atomic.Bool
	startedResponsive atomic.Bool
	shieldAborted     atomic.Bool
	backpressure      atomic.Bool
	allowLinger       bool
	lingerDisabled    atomic.Bool
	inFlight          int
	mu                sync.Mutex

	trApplyMu    sync.Mutex
	appliedRA    int64
	hasAppliedRA bool
	trClosed     bool

	lastPrioPiece  int
	lastPrioTBegin int
	lastPrioTEnd   int

	offset       int64
	readahead    int64
	lastAccess   int64
	bounded      bool
	maxReadahead int64

	targetBeginSrc atomic.Pointer[atomic.Int64]
	targetEndSrc   atomic.Pointer[atomic.Int64]

	deadlineBytes  int64
	deadlineRate   float64
	deadlineRateAt time.Time
	deadlineSetAt  time.Time

	deadlineStateSrc   atomic.Pointer[playbackDeadlineState]
	lastPushedPiece    int
	lastPushedStart    int
	lastPushedCount    int
	lastPushedPaused   bool
	lastPushedFirstDue time.Time

	boundedDeadlineStart int
	boundedDeadlineCount int
	boundedDeadlineDue   time.Time
}

func newL2Reader(file *torrent.File, cache *l2Cache, torr *Torrent, eng *Engine, parentCtx context.Context) *l2Reader {
	return newL2ReaderOpts(file, cache, torr, eng, parentCtx, false, 0)
}

func newL2ReaderOpts(file *torrent.File, cache *l2Cache, torr *Torrent, eng *Engine, parentCtx context.Context, bounded bool, maxReadahead int64) *l2Reader {
	if cache != nil && cache.isClosed.Load() {
		r := &l2Reader{
			cache:           cache,
			torr:            torr,
			engine:          eng,
			bounded:         bounded,
			maxReadahead:    maxReadahead,
			lastPushedPiece: -1,
			lastPrioPiece:   -1,
			lastPrioTBegin:  -1,
			lastPrioTEnd:    -1,
		}
		r.closed.Store(true)
		return r
	}

	responsive := true
	if cache != nil {
		responsive = cache.IsResponsive()
	} else if eng != nil {
		responsive = eng.IsResponsive()
	}
	var tr torrent.Reader
	if file != nil {
		tr = file.NewReader()
		if responsive {
			tr.SetResponsive()
		}
	}

	if parentCtx == nil {
		parentCtx = context.Background()
	}
	rCtx, rCancel := context.WithCancel(parentCtx)

	r := &l2Reader{
		tr:              tr,
		file:            file,
		cache:           cache,
		torr:            torr,
		engine:          eng,
		parentCtx:       parentCtx,
		ctx:             rCtx,
		cancel:          rCancel,
		lastAccess:      time.Now().Unix(),
		bounded:         bounded,
		maxReadahead:    maxReadahead,
		lastPushedPiece: -1,
		lastPrioPiece:   -1,
		lastPrioTBegin:  -1,
		lastPrioTEnd:    -1,
	}
	r.startedResponsive.Store(responsive)

	if cache != nil {
		if !bounded {
			capVal := cache.GetCapacity()
			r.SetReadahead((capVal * defaultReaderReadAHead) / 100)
		} else {
			r.readahead = maxReadahead
		}

		var lingerStart, lingerEnd int
		var hadLinger bool
		cache.deadlineMu.Lock()
		cache.muReaders.Lock()
		if cache.isClosed.Load() || cache.readers == nil {
			cache.muReaders.Unlock()
			cache.deadlineMu.Unlock()
			rCancel()
			if tr != nil {
				_ = tr.Close()
			}
			r.closed.Store(true)
			return r
		}
		if !bounded {
			lingerStart, lingerEnd, hadLinger = cache.takeBoundedLingerLocked()
		}
		r.isUse.Store(true)
		becameActive := cache.activeReaders.Add(1) == 1
		becameStreaming := false
		if !bounded && cache.streamReaders.Add(1) == 1 {
			becameStreaming = true
		}
		cache.readers[r] = struct{}{}
		cache.muReaders.Unlock()
		if hadLinger {
			cache.clearLingerDeadlinesLocked(lingerStart, lingerEnd)
		}
		cache.deadlineMu.Unlock()
		if becameStreaming || (becameActive && cache.StreamReaderCount() == 0) {
			cache.storage.rebalanceCapacities()
		}
		if bounded && torr != nil {
			torr.incBoundedReaders()
		}
	}

	return r
}

func (r *l2Reader) setAllowLinger(allow bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.allowLinger = allow
	r.mu.Unlock()
}

func (r *l2Reader) disableLinger() {
	if r == nil {
		return
	}
	r.lingerDisabled.Store(true)
}

func (r *l2Reader) syncResponsive(responsive bool) {
	if !r.beginIO() {
		return
	}
	defer r.endIO()

	if r.tr == nil {
		return
	}
	if responsive {
		r.tr.SetResponsive()
		r.startedResponsive.Store(true)
		return
	}
	r.tr.SetNonResponsive()
	if r.startedResponsive.CompareAndSwap(true, false) {
		r.shieldAborted.Store(true)
		r.disableLinger()
		if r.cache != nil {
			r.cache.clearBoundedLinger()
		}
		if r.cancel != nil {
			r.cancel()
		}
	}
}

func (r *l2Reader) beginIO() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return false
	}
	r.inFlight++
	return true
}

func (r *l2Reader) closeUnderlyingIfIdle() {
	var tr torrent.Reader
	r.mu.Lock()
	if r.inFlight == 0 && r.closed.Load() && !r.trClosed && r.tr != nil {
		r.trClosed = true
		tr = r.tr
	}
	r.mu.Unlock()
	if tr != nil {
		_ = tr.Close()
	}
}

func (r *l2Reader) endIO() {
	var tr torrent.Reader
	r.mu.Lock()
	r.inFlight--
	if r.inFlight == 0 && r.closed.Load() && !r.trClosed && r.tr != nil {
		r.trClosed = true
		tr = r.tr
	}
	r.mu.Unlock()
	if tr != nil {
		_ = tr.Close()
	}
}

func (r *l2Reader) SetTargetRangeSource(begin, end *atomic.Int64) {
	r.targetBeginSrc.Store(begin)
	r.targetEndSrc.Store(end)
	r.cache.refreshPriorities()
}

func (r *l2Reader) setTargetRangeSourceNoRefresh(begin, end *atomic.Int64) {
	r.targetBeginSrc.Store(begin)
	r.targetEndSrc.Store(end)
}

func (r *l2Reader) setDeadlineStateSource(src *playbackDeadlineState) {
	r.deadlineStateSrc.Store(src)
}

func (r *l2Reader) getTargetRange() (begin, end int64, ok bool) {
	beginSrc := r.targetBeginSrc.Load()
	endSrc := r.targetEndSrc.Load()
	if beginSrc != nil && endSrc != nil {
		b := beginSrc.Load()
		e := endSrc.Load()
		if b > 0 || e > 0 {
			return b, e, true
		}
	}
	return 0, 0, false
}

func (r *l2Reader) Offset() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.offset
}

func (r *l2Reader) SetReadahead(length int64) {
	r.mu.Lock()
	r.readahead = length
	r.mu.Unlock()
	r.syncReadahead()
}

func (r *l2Reader) computeDesiredReadaheadLocked() int64 {
	if r.bounded {
		ra := r.readahead
		if _, te, ok := r.getTargetRange(); ok {
			rem := te - r.offset
			if rem < 0 {
				rem = 0
			}
			if rem < ra {
				ra = rem
			}
		}
		if r.maxReadahead > 0 && ra > r.maxReadahead {
			ra = r.maxReadahead
		}
		if ra < 0 {
			ra = 0
		}
		return ra
	}
	if r.backpressure.Load() {
		return 0
	}
	ra := r.readahead
	if r.cache != nil {
		maxRA := int64(r.cache.calcLoadCount(max(1, int(r.cache.StreamReaderCount())))) * r.cache.pieceLength
		if maxRA > 0 && ra > maxRA {
			ra = maxRA
		}
	}
	if ra < 0 {
		ra = 0
	}
	return ra
}

func (r *l2Reader) syncReadahead() {
	if r == nil {
		return
	}
	r.trApplyMu.Lock()
	defer r.trApplyMu.Unlock()

	if !r.beginIO() {
		return
	}
	defer r.endIO()

	r.mu.Lock()
	if r.tr == nil {
		r.mu.Unlock()
		return
	}
	desired := r.computeDesiredReadaheadLocked()
	if r.hasAppliedRA && r.appliedRA == desired {
		r.mu.Unlock()
		return
	}
	tr := r.tr
	r.mu.Unlock()

	tr.SetReadahead(desired)

	r.mu.Lock()
	r.appliedRA = desired
	r.hasAppliedRA = true
	r.mu.Unlock()
}

func (r *l2Reader) SetBackpressure(active bool) bool {
	if r == nil {
		return false
	}
	if r.backpressure.Swap(active) == active {
		return false
	}
	r.syncReadahead()
	if r.cache != nil {
		r.cache.refreshPriorities()
	}
	return true
}

func (r *l2Reader) IsBackpressure() bool {
	return r != nil && r.backpressure.Load()
}

func (r *l2Reader) getOffsetRange() (beginOffset, endOffset int64) {
	if r.file == nil || r.cache == nil {
		return 0, 0
	}
	cacheCap := r.cache.GetCapacity()
	fileLen := r.file.Length()
	if r.bounded {
		if tb, te, ok := r.getTargetRange(); ok {
			beginOffset = max(int64(0), tb)
			endOffset = min(fileLen, te)
			if endOffset < beginOffset {
				endOffset = beginOffset
			}
			maxSpan := 2 * r.cache.pieceLength
			if cacheCap > 0 {
				maxSpan = min(cacheCap, max(2*r.cache.pieceLength, cacheCap/2))
			}
			if endOffset-beginOffset > maxSpan {
				endOffset = beginOffset + maxSpan
			}
			return beginOffset, endOffset
		}
		cur := r.Offset()
		return max(int64(0), cur), min(fileLen, cur+r.cache.pieceLength)
	}

	readers := max(1, int(r.cache.StreamReaderCount()))
	effectiveCap := cacheCap
	perReaderCap := max(1, effectiveCap/int64(readers))
	maxProtected := max(r.cache.pieceLength, (perReaderCap*55)/100)

	currentOffset := r.Offset()

	if tb, te, ok := r.getTargetRange(); ok {
		beginOffset = tb
		endOffset = te

		maxRewind := r.cache.pieceLength
		if currentOffset-beginOffset > maxRewind {
			beginOffset = currentOffset - maxRewind
		}
		if endOffset <= currentOffset {
			endOffset = currentOffset + maxProtected - (currentOffset - beginOffset)
		}
		if endOffset-beginOffset > maxProtected {
			endOffset = beginOffset + maxProtected
		}
		if endOffset <= currentOffset {
			beginOffset = currentOffset
			endOffset = currentOffset + maxProtected
		}
		if beginOffset < 0 {
			beginOffset = 0
		}
		if endOffset > fileLen {
			endOffset = fileLen
		}
		return beginOffset, endOffset
	}

	safetyFactor := r.cache.SafetyFactor()
	protected := min(maxProtected, int64(float64(perReaderCap)*safetyFactor))
	beginOffset = currentOffset - int64(float64(protected)*0.25)
	endOffset = currentOffset + int64(float64(protected)*0.75)
	if beginOffset < 0 {
		beginOffset = 0
	}
	if endOffset > fileLen {
		endOffset = fileLen
	}
	return beginOffset, endOffset
}

func (r *l2Reader) getPiecesRange() policy.PieceRange {
	if r.file == nil || r.cache == nil {
		return policy.PieceRange{}
	}
	bo, eo := r.getOffsetRange()
	fileOffset := r.file.Offset()
	pLen := r.cache.pieceLength
	if pLen <= 0 {
		return policy.PieceRange{}
	}
	start := int((bo + fileOffset) / pLen)
	endByte := eo + fileOffset
	if endByte > bo+fileOffset {
		endByte--
	}
	end := int(endByte / pLen)
	return policy.PieceRange{Start: start, End: end}
}

func (r *l2Reader) getReaderPiece() int {
	if r.cache == nil || r.cache.pieceLength <= 0 || r.file == nil {
		return 0
	}
	r.mu.Lock()
	off := r.offset
	r.mu.Unlock()
	return int((off + r.file.Offset()) / r.cache.pieceLength)
}

func (r *l2Reader) getReaderRAHPiece() int {
	if r.cache == nil || r.cache.pieceLength <= 0 || r.file == nil {
		return 0
	}
	r.mu.Lock()
	off := r.offset
	ra := r.readahead
	r.mu.Unlock()
	return int((off + ra + r.file.Offset()) / r.cache.pieceLength)
}

func (r *l2Reader) resume() {
	if !r.isUse.Load() {
		r.readerOn()
	}
}

func (r *l2Reader) readerOn() {
	if r.isUse.CompareAndSwap(false, true) {
		becameActive := r.cache.activeReaders.Add(1) == 1
		if !r.bounded {
			becameStreaming := r.cache.streamReaders.Add(1) == 1
			if becameStreaming || becameActive {
				r.cache.storage.rebalanceCapacities()
			}
			capVal := r.cache.GetCapacity()
			r.SetReadahead((capVal * defaultReaderReadAHead) / 100)
		} else {
			if becameActive && r.cache.StreamReaderCount() == 0 {
				r.cache.storage.rebalanceCapacities()
			}
			r.SetReadahead(r.maxReadahead)
		}
	}
}

func (r *l2Reader) readerOff() {
	if r.isUse.CompareAndSwap(true, false) {
		r.SetReadahead(0)
		leftActive := r.cache.activeReaders.Add(-1) == 0
		leftStreaming := false
		if !r.bounded {
			leftStreaming = r.cache.streamReaders.Add(-1) == 0
		}
		r.mu.Lock()
		if !r.closed.Load() && r.tr != nil && r.inFlight == 0 {
			_, _ = r.tr.Seek(0, io.SeekStart)
			r.offset = 0
		}
		r.mu.Unlock()
		if leftStreaming || (leftActive && r.cache.StreamReaderCount() == 0) {
			r.cache.storage.rebalanceCapacities()
		}
	}
}

func (r *l2Reader) checkReader() {
	r.cache.muReaders.RLock()
	numReaders := len(r.cache.readers)
	r.cache.muReaders.RUnlock()

	r.mu.Lock()
	last := r.lastAccess
	r.mu.Unlock()

	if numReaders > 1 && time.Now().Unix() > last+idleReaderTimeoutSeconds {
		r.readerOff()
	}
	r.dropStaleDeadlines()
}

func (r *l2Reader) Read(p []byte) (int, error) {
	if r.parentCtx != nil {
		if err := r.parentCtx.Err(); err != nil {
			return 0, err
		}
	}
	if r.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	if r.shieldAborted.Load() {
		return 0, ErrInterrupted
	}

	readCtx := r.ctx
	if readCtx == nil {
		readCtx = context.Background()
	}
	select {
	case <-readCtx.Done():
		if r.parentCtx != nil {
			if err := r.parentCtx.Err(); err != nil {
				return 0, err
			}
		}
		if r.shieldAborted.Load() {
			return 0, ErrInterrupted
		}
		if r.closed.Load() {
			return 0, io.ErrClosedPipe
		}
		return 0, readCtx.Err()
	default:
	}

	if _, hasDeadline := readCtx.Deadline(); !hasDeadline {
		streamTimeout := r.engine.streamReadTimeout()
		responsive := true
		if r.cache != nil {
			responsive = r.cache.IsResponsive()
		} else if r.engine != nil {
			responsive = r.engine.IsResponsive()
		}
		if !responsive {
			streamTimeout *= 2
		}
		if streamTimeout > 0 {
			var cancel context.CancelFunc
			readCtx, cancel = context.WithTimeout(readCtx, streamTimeout)
			defer cancel()
		}
	}
	n, err := r.ReadContext(readCtx, p)
	if err != nil {
		if r.parentCtx != nil {
			if ctxErr := r.parentCtx.Err(); ctxErr != nil {
				return n, ctxErr
			}
		}
		if r.shieldAborted.Load() {
			return 0, ErrInterrupted
		}
		if r.closed.Load() {
			return n, io.ErrClosedPipe
		}
	}
	return n, err
}

func (r *l2Reader) ReadContext(ctx context.Context, p []byte) (int, error) {
	if !r.beginIO() {
		return 0, io.ErrClosedPipe
	}
	defer r.endIO()

	r.resume()

	n, err := r.tr.ReadContext(ctx, p)
	r.mu.Lock()
	r.offset += int64(n)
	newOff := r.offset
	r.lastAccess = time.Now().Unix()

	shouldRefresh := err != nil || r.cache == nil || r.cache.pieceLength <= 0 || r.file == nil
	if !shouldRefresh {
		curPiece := int((newOff + r.file.Offset()) / r.cache.pieceLength)
		tBeginPiece, tEndPiece := -1, -1
		if tb, te, ok := r.getTargetRange(); ok {
			tBeginPiece = int((tb + r.file.Offset()) / r.cache.pieceLength)
			tEndPiece = int((te + r.file.Offset()) / r.cache.pieceLength)
		}
		if curPiece != r.lastPrioPiece || tBeginPiece != r.lastPrioTBegin || tEndPiece != r.lastPrioTEnd {
			r.lastPrioPiece = curPiece
			r.lastPrioTBegin = tBeginPiece
			r.lastPrioTEnd = tEndPiece
			shouldRefresh = true
		}
	}
	r.mu.Unlock()

	if !r.bounded {
		r.sampleConsumption(n)
	}
	if shouldRefresh && r.cache != nil {
		r.cache.refreshPriorities()
	}

	return n, err
}

func (r *l2Reader) seekNoRefresh(offset int64, whence int) (int64, error) {
	if !r.beginIO() {
		return 0, io.ErrClosedPipe
	}
	defer r.endIO()

	r.resume()

	n, err := r.tr.Seek(offset, whence)
	r.mu.Lock()
	r.offset = n
	r.lastAccess = time.Now().Unix()
	r.lastPrioPiece = -1
	r.lastPrioTBegin = -1
	r.lastPrioTEnd = -1
	r.mu.Unlock()

	return n, err
}

func (r *l2Reader) Seek(offset int64, whence int) (int64, error) {
	n, err := r.seekNoRefresh(offset, whence)
	if r.closed.Load() {
		return n, err
	}
	if !r.bounded {
		r.clearDeadlines()
	}
	if r.cache != nil {
		r.cache.refreshPriorities()
	}

	return n, err
}

func (r *l2Reader) Close() error {
	if r.closed.CompareAndSwap(false, true) {
		r.mu.Lock()
		allowLinger := r.allowLinger
		r.mu.Unlock()
		parentCanceled := r.parentCtx != nil && r.parentCtx.Err() != nil
		shouldLinger := r.bounded && allowLinger && !r.lingerDisabled.Load() && !r.shieldAborted.Load() && !parentCanceled && r.cache != nil && !r.cache.isClosed.Load() && r.cache.pieceLength > 0

		var lingerStart, lingerEnd int
		if shouldLinger {
			readerPos := r.getReaderPiece()
			pr := r.getPiecesRange()
			fileLast := len(r.cache.pieces) - 1
			if r.file != nil {
				fileFirst, fileCount := r.filePieceRange()
				if fileCount <= 0 {
					shouldLinger = false
				} else {
					fileLast = fileFirst + fileCount - 1
					if readerPos < fileFirst {
						readerPos = fileFirst
					}
				}
			}
			if shouldLinger {
				count := max(2, r.cache.calcLoadCount(1))
				end := min(pr.End, readerPos+count-1)
				end = min(end, fileLast)
				if end < readerPos {
					shouldLinger = false
				} else {
					lingerStart = readerPos
					lingerEnd = end
				}
			}
		}

		if r.cancel != nil {
			r.cancel()
		}
		if r.cache != nil {
			r.cache.deadlineMu.Lock()
			if shouldLinger {
				r.clearDeadlinesExceptLocked(lingerStart, lingerEnd)
			} else {
				r.clearDeadlinesExceptLocked(0, -1)
			}

			var lingerClearStart, lingerClearEnd int
			var hadLingerClear bool
			r.cache.muReaders.Lock()
			if !r.cache.isClosed.Load() {
				if shouldLinger {
					lingerClearStart, lingerClearEnd, hadLingerClear = r.cache.setBoundedLingerLocked(lingerStart, lingerEnd, boundedLingerDuration)
				} else if r.bounded && allowLinger {
					lingerClearStart, lingerClearEnd, hadLingerClear = r.cache.takeBoundedLingerLocked()
				}
			}
			if r.cache.readers != nil {
				delete(r.cache.readers, r)
			}
			r.cache.muReaders.Unlock()
			if hadLingerClear {
				r.cache.clearLingerDeadlinesLocked(lingerClearStart, lingerClearEnd)
			}
			r.cache.deadlineMu.Unlock()
		} else {
			r.clearDeadlinesExceptLocked(0, -1)
		}

		r.readerOff()

		r.closeUnderlyingIfIdle()

		if r.bounded && r.torr != nil {
			r.torr.decBoundedReaders()
		}

		if r.cache != nil {
			r.cache.refreshPriorities()
		}

		if r.torr != nil && r.engine != nil {
			r.torr.addExpiredTime(r.engine.disconnectTimeout())
		}
	}
	return nil
}

func (c *l2Cache) activeStreamDeadlineRanges(exclude *l2Reader) []policy.PieceRange {
	if c == nil {
		return nil
	}
	var ranges []policy.PieceRange
	c.muReaders.RLock()
	if !c.isClosed.Load() && c.readers != nil {
		for other := range c.readers {
			if other == exclude || other.bounded || !other.isUse.Load() || other.closed.Load() {
				continue
			}
			other.mu.Lock()
			start := other.lastPushedStart
			count := other.lastPushedCount
			other.mu.Unlock()
			if count <= 0 {
				continue
			}
			ranges = append(ranges, policy.PieceRange{Start: start, End: start + count - 1})
		}
	}
	c.muReaders.RUnlock()
	return policy.MergePieceRanges(ranges)
}

func (c *l2Cache) activeProtectedDeadlineRanges(exclude *l2Reader) []policy.PieceRange {
	if c == nil {
		return nil
	}
	var ranges []policy.PieceRange
	c.muReaders.RLock()
	if !c.isClosed.Load() {
		for other := range c.readers {
			if other == exclude || other.closed.Load() {
				continue
			}
			if !other.bounded {
				if !other.isUse.Load() {
					continue
				}
				other.mu.Lock()
				start := other.lastPushedStart
				count := other.lastPushedCount
				other.mu.Unlock()
				if count <= 0 {
					continue
				}
				ranges = append(ranges, policy.PieceRange{Start: start, End: start + count - 1})
				continue
			}
			other.mu.Lock()
			start := other.boundedDeadlineStart
			count := other.boundedDeadlineCount
			other.mu.Unlock()
			if count > 0 {
				ranges = append(ranges, policy.PieceRange{Start: start, End: start + count - 1})
			}
		}
		if !c.boundedLingerUntil.IsZero() && c.boundedLingerEnd >= c.boundedLingerStart && time.Now().Before(c.boundedLingerUntil) {
			ranges = append(ranges, policy.PieceRange{Start: c.boundedLingerStart, End: c.boundedLingerEnd})
		}
	}
	c.muReaders.RUnlock()
	return policy.MergePieceRanges(ranges)
}

func (c *l2Cache) earliestOtherBoundedDeadline(exclude *l2Reader, piece int) (time.Time, bool) {
	if c == nil {
		return time.Time{}, false
	}
	var earliest time.Time
	var found bool
	c.muReaders.RLock()
	if !c.isClosed.Load() && c.readers != nil {
		for other := range c.readers {
			if other == exclude || !other.bounded || other.closed.Load() {
				continue
			}
			other.mu.Lock()
			start := other.boundedDeadlineStart
			count := other.boundedDeadlineCount
			due := other.boundedDeadlineDue
			other.mu.Unlock()
			if count <= 0 || piece < start || piece >= start+count {
				continue
			}
			if !found || (!due.IsZero() && (earliest.IsZero() || due.Before(earliest))) {
				earliest = due
				found = true
			}
		}
	}
	c.muReaders.RUnlock()
	return earliest, found
}

func (r *l2Reader) pushBoundedDeadlines() {
	if !r.bounded || r.cache == nil || r.cache.pieceLength <= 0 || r.file == nil {
		return
	}
	r.cache.deadlineMu.Lock()
	defer r.cache.deadlineMu.Unlock()

	tor := r.cache.torrent.Load()
	if tor == nil {
		return
	}
	pr := r.getPiecesRange()
	fileFirst, fileCount := r.filePieceRange()
	if fileCount <= 0 {
		return
	}
	start := max(pr.Start, fileFirst)
	end := min(pr.End, fileFirst+fileCount-1)
	if end < start {
		return
	}

	var clearStart, clearEnd int
	var hadClear bool
	r.cache.muReaders.Lock()
	if !r.cache.boundedLingerUntil.IsZero() && (start > r.cache.boundedLingerEnd+1 || end < r.cache.boundedLingerStart) {
		clearStart, clearEnd, hadClear = r.cache.takeBoundedLingerLocked()
	}
	r.cache.muReaders.Unlock()
	if hadClear {
		r.cache.clearLingerDeadlinesLocked(clearStart, clearEnd)
	}

	streamRanges := r.cache.activeStreamDeadlineRanges(r)

	count := end - start + 1
	if count > deadlineMaxPieces {
		count = deadlineMaxPieces
	}
	due := time.Now().Add(boundedDeadlineLead)

	r.mu.Lock()
	if r.closed.Load() {
		r.mu.Unlock()
		return
	}
	r.boundedDeadlineStart = start
	r.boundedDeadlineCount = count
	r.boundedDeadlineDue = due
	r.mu.Unlock()

	for n := 0; n < count; n++ {
		idx := start + n
		pieceDue := due.Add(time.Duration(n) * boundedDeadlineInterval)
		if existingDue, ok := r.cache.earliestOtherBoundedDeadline(r, idx); ok && !existingDue.IsZero() && !pieceDue.Before(existingDue) {
			continue
		}
		if policy.InPieceRanges(streamRanges, idx) {
			tor.SetStreamDeadlinesIfEarlier(idx, 1, pieceDue, boundedDeadlineInterval)
		} else {
			tor.SetStreamDeadlines(idx, 1, pieceDue, boundedDeadlineInterval)
		}
	}
}

// Deadline feeder methods.

func (r *l2Reader) sampleConsumption(n int) {
	if src := r.deadlineStateSrc.Load(); src != nil && src.HasState() {
		now := time.Now()
		r.mu.Lock()
		piece := -1
		if r.cache != nil && r.cache.pieceLength > 0 && r.file != nil {
			piece = int((r.offset + r.file.Offset()) / r.cache.pieceLength)
		}
		needSync := r.deadlineSetAt.IsZero() || piece != r.lastPushedPiece || now.Sub(r.deadlineSetAt) >= deadlineUpdateInterval
		r.mu.Unlock()
		if needSync {
			r.syncDeadlines(now, false)
		}
		return
	}

	r.mu.Lock()

	r.deadlineBytes += int64(n)
	now := time.Now()
	if r.deadlineRateAt.IsZero() {
		r.deadlineRateAt = now
		r.mu.Unlock()
		return
	}

	dt := now.Sub(r.deadlineRateAt)
	if dt < deadlineRateInterval {
		r.mu.Unlock()
		return
	}

	inst := float64(r.deadlineBytes) / dt.Seconds()
	if r.deadlineRate == 0 {
		r.deadlineRate = inst
	} else {
		r.deadlineRate = deadlineRateAlpha*inst + (1-deadlineRateAlpha)*r.deadlineRate
	}
	r.deadlineBytes = 0
	r.deadlineRateAt = now

	var shouldPush bool
	var pushOff, pushRA int64
	var pushRate float64

	if now.Sub(r.deadlineSetAt) >= deadlineUpdateInterval {
		shouldPush = true
		pushOff = r.offset
		pushRA = r.readahead
		pushRate = r.deadlineRate
		r.deadlineSetAt = now
	}
	r.mu.Unlock()

	if shouldPush {
		if !r.pushDeadlines(pushOff, pushRA, pushRate, now) {
			r.mu.Lock()
			if r.deadlineSetAt == now {
				r.deadlineSetAt = time.Time{}
			}
			r.mu.Unlock()
		}
	}
}

func playerDeadlineSchedule(offset, pieceLen, playerOff int64, demandRate float64, paused bool, now time.Time) (firstDue time.Time, interval time.Duration) {
	effRate := demandRate
	if effRate <= 0 {
		effRate = policy.DefaultFallbackPlayerRate
	}
	if effRate < deadlineMinRate {
		effRate = deadlineMinRate
	}
	interval = time.Duration(float64(pieceLen) / effRate * float64(time.Second))
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	if paused {
		return now.Add(pausedDeadlineLead), interval
	}
	if playerOff < 0 {
		playerOff = 0
	}
	lead := offset - playerOff
	if lead < 0 {
		lead = 0
	}
	firstDue = now.Add(time.Duration(float64(lead) / effRate * float64(time.Second)))
	return firstDue, interval
}

func (r *l2Reader) syncDeadlines(now time.Time, force bool) {
	if r == nil || r.bounded || r.closed.Load() || r.cache == nil || r.cache.pieceLength <= 0 || r.file == nil {
		return
	}
	src := r.deadlineStateSrc.Load()
	if src == nil {
		return
	}
	playerOff, demandRate, paused, hasState := src.Snapshot()
	if !hasState {
		return
	}

	r.cache.deadlineMu.Lock()
	defer r.cache.deadlineMu.Unlock()
	if r.closed.Load() {
		return
	}

	r.mu.Lock()
	offset := r.offset
	readahead := r.readahead
	lastSetAt := r.deadlineSetAt
	lastPiece := r.lastPushedPiece
	lastPaused := r.lastPushedPaused
	lastFirstDue := r.lastPushedFirstDue
	r.mu.Unlock()

	abs := offset + r.file.Offset()
	firstPiece := int(abs / r.cache.pieceLength)
	firstDue, interval := playerDeadlineSchedule(offset, r.cache.pieceLength, playerOff, demandRate, paused, now)

	shouldPush := force || lastSetAt.IsZero() || firstPiece != lastPiece || paused != lastPaused
	if !shouldPush {
		if paused {
			if lastFirstDue.IsZero() || lastFirstDue.Sub(now) < pausedDeadlineRefreshBefore {
				shouldPush = true
			}
		} else {
			urgentNow := !firstDue.After(now.Add(deadlineUrgentNotifyHorizon))
			urgentPrev := !lastFirstDue.IsZero() && !lastFirstDue.After(now.Add(deadlineUrgentNotifyHorizon))
			if urgentNow != urgentPrev || now.Sub(lastSetAt) >= deadlineUpdateInterval {
				shouldPush = true
			}
		}
	}
	if !shouldPush {
		return
	}

	if r.pushDeadlinesScheduleLocked(firstPiece, readahead, firstDue, interval) {
		r.mu.Lock()
		r.deadlineSetAt = now
		r.lastPushedPiece = firstPiece
		r.lastPushedPaused = paused
		r.lastPushedFirstDue = firstDue
		r.mu.Unlock()
	}
}

func (r *l2Reader) pushDeadlines(offset, readahead int64, rateVal float64, now time.Time) bool {
	if rateVal < deadlineMinRate || r.cache == nil || r.cache.pieceLength <= 0 || r.file == nil {
		return false
	}
	r.cache.deadlineMu.Lock()
	defer r.cache.deadlineMu.Unlock()
	if r.closed.Load() {
		return false
	}
	abs := offset + r.file.Offset()
	first, firstDue, interval := deadlineSchedule(abs, r.cache.pieceLength, rateVal, now)
	if maxFirstDue := now.Add(time.Second); firstDue.After(maxFirstDue) {
		firstDue = maxFirstDue
	}
	return r.pushDeadlinesScheduleLocked(first, readahead, firstDue, interval)
}

func (r *l2Reader) pushDeadlinesScheduleLocked(first int, readahead int64, firstDue time.Time, interval time.Duration) bool {
	if r.closed.Load() || r.cache == nil || r.cache.pieceLength <= 0 || r.file == nil {
		return false
	}
	tor := r.cache.torrent.Load()
	if tor == nil {
		return false
	}

	maxCount := r.cache.calcLoadCount(max(1, int(r.cache.StreamReaderCount())))
	effectiveRA := readahead
	if maxRA := int64(maxCount) * r.cache.pieceLength; maxRA > 0 && effectiveRA > maxRA {
		effectiveRA = maxRA
	}
	n := int(effectiveRA/r.cache.pieceLength) + 2
	if maxCount > n {
		n = maxCount
	}
	if n < deadlineMinPieces {
		n = deadlineMinPieces
	}
	if n > deadlineMaxPieces {
		n = deadlineMaxPieces
	}

	r.mu.Lock()
	prevStart := r.lastPushedStart
	prevCount := r.lastPushedCount
	r.mu.Unlock()

	fileFirst, fileCount := r.filePieceRange()
	if first < fileFirst {
		first = fileFirst
	}
	if first+n > fileFirst+fileCount {
		n = fileFirst + fileCount - first
	}
	if n <= 0 {
		return false
	}

	if prevCount > 0 {
		prevEnd := prevStart + prevCount - 1
		newEnd := first + n - 1
		if prevStart < first {
			r.clearUncoveredDeadlines(tor, prevStart, min(prevEnd, first-1))
		}
		if prevEnd > newEnd {
			r.clearUncoveredDeadlines(tor, max(prevStart, newEnd+1), prevEnd)
		}
	}

	tor.SetStreamDeadlines(first, n, firstDue, interval)
	r.mu.Lock()
	r.lastPushedStart = first
	r.lastPushedCount = n
	r.mu.Unlock()
	return true
}

func (r *l2Reader) clearUncoveredDeadlines(tor *torrent.Torrent, start, end int) {
	if tor == nil || r.cache == nil || end < start {
		return
	}
	protected := r.cache.activeProtectedDeadlineRanges(r)
	runStart := -1
	for idx := start; idx <= end; idx++ {
		if !policy.InPieceRanges(protected, idx) {
			if runStart < 0 {
				runStart = idx
			}
			continue
		}
		if runStart >= 0 {
			tor.ClearStreamDeadlinesRange(runStart, idx-runStart)
			runStart = -1
		}
	}
	if runStart >= 0 {
		tor.ClearStreamDeadlinesRange(runStart, end-runStart+1)
	}
}

func (r *l2Reader) clearDeadlines() {
	r.clearDeadlinesExcept(0, -1)
}

func (r *l2Reader) clearDeadlinesExcept(keepStart, keepEnd int) {
	if r.cache != nil {
		r.cache.deadlineMu.Lock()
		defer r.cache.deadlineMu.Unlock()
	}
	r.clearDeadlinesExceptLocked(keepStart, keepEnd)
}

func (r *l2Reader) clearDeadlinesExceptLocked(keepStart, keepEnd int) {
	if r.bounded {
		r.mu.Lock()
		start := r.boundedDeadlineStart
		count := r.boundedDeadlineCount
		r.boundedDeadlineStart = 0
		r.boundedDeadlineCount = 0
		r.boundedDeadlineDue = time.Time{}
		r.mu.Unlock()

		if count <= 0 || r.cache == nil {
			return
		}
		tor := r.cache.torrent.Load()
		if tor == nil {
			return
		}

		// Collect ranges of active non-bounded readers to avoid clearing their deadlines.
		streamRanges := r.cache.activeStreamDeadlineRanges(r)

		for idx := start; idx < start+count; idx++ {
			if keepEnd >= keepStart && idx >= keepStart && idx <= keepEnd {
				continue
			}
			if policy.InPieceRanges(streamRanges, idx) {
				continue
			}
			if _, coveredByOther := r.cache.earliestOtherBoundedDeadline(r, idx); coveredByOther {
				continue
			}
			tor.ClearStreamDeadlinesRange(idx, 1)
		}
		return
	}

	r.mu.Lock()
	r.deadlineRate = 0
	r.deadlineBytes = 0
	r.deadlineRateAt = time.Time{}
	r.deadlineSetAt = time.Time{}
	r.lastPushedPiece = -1
	prevStart := r.lastPushedStart
	prevCount := r.lastPushedCount
	r.lastPushedStart = 0
	r.lastPushedCount = 0
	r.lastPushedPaused = false
	r.lastPushedFirstDue = time.Time{}
	r.mu.Unlock()

	if r.cache != nil && prevCount > 0 {
		if tor := r.cache.torrent.Load(); tor != nil {
			r.clearUncoveredDeadlines(tor, prevStart, prevStart+prevCount-1)
		}
	}
}

func (r *l2Reader) filePieceRange() (first, numPieces int) {
	if r.cache == nil || r.cache.pieceLength <= 0 || r.file == nil {
		return 0, 0
	}
	pLen := r.cache.pieceLength
	first = int(r.file.Offset() / pLen)
	last := int((r.file.Offset() + r.file.Length() - 1) / pLen)
	numPieces = last - first + 1
	if numPieces < 0 {
		numPieces = 0
	}
	return first, numPieces
}

func (r *l2Reader) dropStaleDeadlines() {
	r.mu.Lock()
	inFlight := r.inFlight
	setAt := r.deadlineSetAt
	paused := r.lastPushedPaused
	firstDue := r.lastPushedFirstDue
	r.mu.Unlock()

	if inFlight > 0 {
		return
	}
	if paused && !firstDue.IsZero() && time.Now().Before(firstDue) {
		return
	}
	if !setAt.IsZero() && time.Since(setAt) >= deadlineStaleAfter {
		r.clearDeadlines()
	}
}

func deadlineSchedule(abs, pieceLen int64, rateVal float64, now time.Time) (first int, firstDue time.Time, interval time.Duration) {
	first = int(abs / pieceLen)
	remaining := pieceLen - (abs % pieceLen)
	firstDue = now.Add(time.Duration(float64(remaining) / rateVal * float64(time.Second)))
	interval = time.Duration(float64(pieceLen) / rateVal * float64(time.Second))
	return
}
