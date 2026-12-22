package swarm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"strata/pkg/logging"
)

const readAtFillAttempts = 4

type readerHolder struct {
	rc     io.ReadCloser
	cancel context.CancelFunc
}

// StreamReader implements a hybrid stateful/stateless reader for a torrent file,
// fully compatible with session.ChunkReader.
type StreamReader struct {
	mu            sync.Mutex
	hash          string
	fileID        int
	fileSize      int64
	offset        atomic.Int64
	reader        io.ReadCloser
	activeReader  atomic.Pointer[readerHolder]
	cancelFunc    context.CancelFunc
	closed        atomic.Bool
	interrupted   atomic.Bool
	backpressure  atomic.Bool
	pieceLen      atomic.Int64
	targetBegin   atomic.Int64
	targetEnd     atomic.Int64
	deadlineState playbackDeadlineState
	engine        *Engine
	openReader    func(ctx context.Context, off int64) (io.ReadCloser, error)
}

// NewStreamReader constructs a new StreamReader bound to the given Engine.
func (e *Engine) NewStreamReader(hash string, fileID int, totalSize int64) *StreamReader {
	return &StreamReader{
		hash:     hash,
		fileID:   fileID,
		fileSize: totalSize,
		engine:   e,
	}
}

func (r *StreamReader) log() *logging.Logger {
	if r != nil && r.engine != nil {
		return r.engine.log()
	}
	return logger
}

func (r *StreamReader) SetPieceLen(n int64) {
	r.pieceLen.Store(n)
}

func (r *StreamReader) PieceLen() int64 {
	return r.pieceLen.Load()
}

func (r *StreamReader) SetDeadlineState(playerOff int64, demandRate float64, paused bool) {
	if r == nil {
		return
	}
	r.deadlineState.Set(playerOff, demandRate, paused)
	if h := r.activeReader.Load(); h != nil && h.rc != nil {
		if l2r, ok := h.rc.(*l2Reader); ok {
			l2r.syncDeadlines(time.Now(), false)
		}
	}
}

func (r *StreamReader) IsBackpressure() bool {
	return r != nil && r.backpressure.Load()
}

func (r *StreamReader) ApplyControl(ctrl ReaderSwarmControl) bool {
	if r == nil || r.closed.Load() {
		return false
	}
	if ctrl.RateLimitKB < 0 {
		ctrl.RateLimitKB = 0
	}
	bpChanged := r.backpressure.Swap(ctrl.Backpressure) != ctrl.Backpressure
	if h := r.activeReader.Load(); h != nil && h.rc != nil {
		if l2r, ok := h.rc.(*l2Reader); ok {
			l2r.SetBackpressure(ctrl.Backpressure)
		}
	}
	if r.hash != "" && r.engine != nil {
		if tr := r.engine.PeekTorrent(r.hash); tr != nil {
			tr.setReaderControl(r, ctrl)
		}
	}
	return bpChanged
}

func (r *StreamReader) ClearControl() {
	if r == nil {
		return
	}
	r.backpressure.Store(false)
	if h := r.activeReader.Load(); h != nil && h.rc != nil {
		if l2r, ok := h.rc.(*l2Reader); ok {
			l2r.SetBackpressure(false)
		}
	}
	if r.hash != "" && r.engine != nil {
		if tr := r.engine.PeekTorrent(r.hash); tr != nil {
			tr.clearReaderControl(r)
		}
	}
}

func (r *StreamReader) ResetShield() {
	if r != nil && r.engine != nil && r.hash != "" {
		r.engine.ResetTorrentShield(r.hash)
	}
}

func (r *StreamReader) setTargetRange(begin, end int64) {
	r.targetBegin.Store(begin)
	r.targetEnd.Store(end)
}

func (r *StreamReader) UpdatePriorityWindow(playhead, warmupCov, pumpOffset, fileLength int64) {
	if r.engine == nil {
		return
	}
	if fileLength <= 0 {
		fileLength = r.getFileSize()
	}
	begin, end := r.engine.calculatePriorityRange(playhead, warmupCov, pumpOffset, fileLength, r.pieceLen.Load())
	r.setTargetRange(begin, end)
}

func (r *StreamReader) getFileSize() int64 {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.getFileSizeLocked()
}

func (r *StreamReader) getFileSizeLocked() int64 {
	if r.fileSize > 0 {
		return r.fileSize
	}
	if r.hash != "" && r.engine != nil {
		if tr := r.engine.PeekTorrent(r.hash); tr != nil {
			for _, f := range tr.SortedFileStats() {
				if f.ID == r.fileID && f.Length > 0 {
					r.fileSize = f.Length
					return f.Length
				}
			}
			if tr.SizeBytes() > 0 {
				r.fileSize = tr.SizeBytes()
				return r.fileSize
			}
		}
	}
	return 0
}

func (r *StreamReader) ReadAt(p []byte, off int64) (int, error) {
	if r == nil {
		return 0, io.EOF
	}
	if r.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	if r.interrupted.Swap(false) {
		r.resetStream()
		return 0, ErrInterrupted
	}
	if len(p) == 0 {
		return 0, nil
	}

	fileSize := r.getFileSize()
	if fileSize > 0 && off >= fileSize {
		return 0, io.EOF
	}

	var total int
	var err error
	var resets int

	for total < len(p) && resets < readAtFillAttempts {
		if r.closed.Load() {
			r.resetStream()
			return total, io.ErrClosedPipe
		}
		if r.interrupted.Swap(false) {
			r.resetStream()
			return total, ErrInterrupted
		}

		target := p[total:]
		targetOff := off + int64(total)

		var n int
		n, err = r.readAtOnce(target, targetOff)
		total += n

		if r.closed.Load() {
			return total, io.ErrClosedPipe
		}
		if errors.Is(err, ErrInterrupted) || r.interrupted.Swap(false) {
			r.resetStream()
			return total, ErrInterrupted
		}

		if total == len(p) {
			err = nil
			break
		}

		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.Canceled) || errors.Is(err, io.ErrClosedPipe) {
			if fileSize > 0 && off+int64(total) >= fileSize {
				if total > 0 {
					err = nil
				} else {
					err = io.EOF
				}
				break
			}
			resets++
			r.resetStream()
			err = nil
			continue
		}

		if err != nil {
			break
		}
	}

	if resets > 0 && err != ErrInterrupted && r.engine != nil {
		if total == len(p) {
			r.engine.shortReadRepaired.Add(1)
		} else {
			r.engine.shortReadUnfilled.Add(1)
		}
	}

	if total == 0 && err == nil {
		err = io.EOF
	}

	return total, err
}

func (r *StreamReader) resetStream() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reader != nil {
		r.closeStream()
	}
}

func isPrematureStreamRead(n, requestedLen int, off, fileSize int64, err error) bool {
	if n >= requestedLen {
		return false
	}
	if fileSize > 0 && off+int64(n) >= fileSize {
		return false
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (r *StreamReader) readFromCurrent(p []byte, off, fileSize int64) (int, error) {
	n, err := io.ReadFull(r.reader, p)
	r.offset.Add(int64(n))

	if r.closed.Load() {
		r.closeStream()
		return 0, io.ErrClosedPipe
	}
	if r.interrupted.Swap(false) {
		r.closeStream()
		return 0, ErrInterrupted
	}
	if err != nil {
		err = r.classifyReadError(err, off)
	}
	if isPrematureStreamRead(n, len(p), off, fileSize, err) && r.engine != nil {
		r.engine.shortReadStream.Add(1)
	}
	return n, err
}

func (r *StreamReader) readAtOnce(p []byte, off int64) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed.Load() {
		return 0, io.ErrClosedPipe
	}

	if r.interrupted.Swap(false) {
		r.closeStream()
		return 0, ErrInterrupted
	}

	fileSize := r.getFileSizeLocked()
	currOff := r.offset.Load()

	// 1. Sequential Read
	if r.reader != nil && off == currOff {
		n, err := r.readFromCurrent(p, off, fileSize)
		if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrInterrupted) || r.closed.Load() {
			return n, err
		}
		r.log().Printf("[StreamReader] Sequential read error: %v — reconnecting at offset %d", err, off)
	}

	// 2. Smart Seek (< 2MB)
	if r.reader != nil && off > currOff && off-currOff < 2*1024*1024 {
		skip := off - currOff
		_, errSkip := io.CopyN(io.Discard, r.reader, skip)
		if r.closed.Load() {
			r.closeStream()
			return 0, io.ErrClosedPipe
		}
		if r.interrupted.Swap(false) {
			r.closeStream()
			return 0, ErrInterrupted
		}
		if errSkip == nil {
			r.offset.Store(off)
			n, err := r.readFromCurrent(p, off, fileSize)
			if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrInterrupted) || r.closed.Load() {
				return n, err
			}
			r.log().Printf("[StreamReader] Smart seek read error: %v — reconnecting at offset %d", err, off)
		}
	}

	if r.closed.Load() {
		r.closeStream()
		return 0, io.ErrClosedPipe
	}
	if r.interrupted.Swap(false) {
		r.closeStream()
		return 0, ErrInterrupted
	}

	// 3. Hard Seek
	if r.reader != nil {
		r.closeStream()
	}

	if err := r.startStream(off); err != nil {
		return 0, err
	}

	return r.readFromCurrent(p, off, fileSize)
}

func (r *StreamReader) abortActiveReader() {
	if h := r.activeReader.Load(); h != nil {
		if h.cancel != nil {
			h.cancel()
		}
		if h.rc != nil {
			_ = h.rc.Close()
		}
	}
}

func (r *StreamReader) Interrupt() {
	if r == nil {
		return
	}
	r.interrupted.Store(true)
	r.abortActiveReader()
}

func (r *StreamReader) startStream(off int64) error {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancelFunc = cancel
	r.activeReader.Store(&readerHolder{cancel: cancel})

	var rd io.ReadCloser
	var err error

	if r.openReader != nil {
		rd, err = r.openReader(ctx, off)
	} else {
		if r.engine == nil {
			cancel()
			r.cancelFunc = nil
			r.activeReader.Store(nil)
			return ErrTorrentGone
		}
		t := r.engine.getTorrentOrPeek(r.hash)
		if t == nil || t.Underlying() == nil {
			cancel()
			r.cancelFunc = nil
			r.activeReader.Store(nil)
			return fmt.Errorf("%w: %s", ErrTorrentGone, r.hash)
		}

		rd, err = t.openStreamFileReader(ctx, r.fileID, off, &r.targetBegin, &r.targetEnd, &r.deadlineState)
	}

	if err != nil {
		cancel()
		r.cancelFunc = nil
		r.activeReader.Store(nil)
		r.log().Printf("[StreamReader] Stream open error (hash=%s fileID=%d off=%d): %v", r.hash, r.fileID, off, err)
		return fmt.Errorf("%w: %v", ErrEngineStream, err)
	}

	if l2r, ok := rd.(*l2Reader); ok && r.backpressure.Load() {
		l2r.SetBackpressure(true)
	}

	r.reader = rd
	r.activeReader.Store(&readerHolder{rc: rd, cancel: cancel})
	if l2r, ok := rd.(*l2Reader); ok {
		if bp := r.backpressure.Load(); l2r.IsBackpressure() != bp {
			l2r.SetBackpressure(bp)
		}
	}
	r.offset.Store(off)

	if r.closed.Load() {
		r.closeStream()
		return io.ErrClosedPipe
	}
	if r.interrupted.Swap(false) {
		r.closeStream()
		return ErrInterrupted
	}

	return nil
}

func (r *StreamReader) classifyReadError(err error, off int64) error {
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.Canceled) || errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, ErrInterrupted) {
		return err
	}
	if errors.Is(err, ErrEngineStream) {
		return err
	}
	r.log().Printf("[StreamReader] Read stream error (hash=%s fileID=%d off=%d): %v", r.hash, r.fileID, off, err)
	return fmt.Errorf("%w: %v", ErrEngineStream, err)
}

func (r *StreamReader) closeStream() {
	r.activeReader.Store(nil)
	if r.cancelFunc != nil {
		r.cancelFunc()
		r.cancelFunc = nil
	}
	if r.reader != nil {
		_ = r.reader.Close()
		r.reader = nil
	}
}

func (r *StreamReader) Close() error {
	if r == nil {
		return nil
	}
	r.closed.Store(true)
	r.abortActiveReader()
	r.ClearControl()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeStream()
	return nil
}
