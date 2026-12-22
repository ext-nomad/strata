package swarm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"
)

const (
	fetchBlockTimeout  = 25 * time.Second
	fetchFillFirstStep = 256 << 10
	fetchFillStep      = 4 << 20
)

type lingerController interface {
	disableLinger()
}

type limitedReadCloser struct {
	io.Reader
	closer io.Closer
}

func (l *limitedReadCloser) Close() error {
	return l.closer.Close()
}

func (l *limitedReadCloser) disableLinger() {
	if lc, ok := l.closer.(lingerController); ok {
		lc.disableLinger()
	}
}

func (e *Engine) isEngineClosed() bool {
	if e == nil || e.closeCh == nil {
		return false
	}
	select {
	case <-e.closeCh:
		return true
	default:
		return false
	}
}

// FileBounds returns (offset, length, true) for the given torrent hash and fileID.
func (e *Engine) FileBounds(hash string, fileID int) (offset, length int64, ok bool) {
	if e == nil || hash == "" {
		return 0, 0, false
	}
	t := e.PeekTorrent(hash)
	if t == nil {
		return 0, 0, false
	}
	return t.FileBounds(fileID)
}

// FilesForPiece returns the per-file byte overlaps for pieceIndex in the given torrent.
func (e *Engine) FilesForPiece(hash string, pieceIndex int, pieceLen int64) []FilePieceOverlap {
	if e == nil || hash == "" {
		return nil
	}
	t := e.PeekTorrent(hash)
	if t == nil {
		return nil
	}
	return t.FilesForPiece(pieceIndex, pieceLen)
}

func (e *Engine) openStreamReader(ctx context.Context, hash string, fileID int, offset, length int64) (io.ReadCloser, error) {
	t := e.getTorrentOrPeek(hash)
	if t == nil {
		return nil, fmt.Errorf("%w: %s", ErrTorrentGone, hash)
	}
	tor := t.Underlying()
	if tor == nil {
		return nil, fmt.Errorf("%w: %s", ErrTorrentGone, hash)
	}
	t.addExpiredTime(e.disconnectTimeout())

	begin := offset
	if begin < 0 {
		begin = 0
	}
	var pieceLen int64 = 2 * 1024 * 1024
	if hasGotInfo(tor) {
		if pl := tor.Info().PieceLength; pl > 0 {
			pieceLen = pl
		}
	}
	end := begin + length
	if end <= begin {
		end = begin + pieceLen
	}
	minAhead := min(2*pieceLen, int64(32<<20))
	if end-begin < minAhead {
		end = begin + minAhead
	}
	if fileSize := e.getTorrentFileSize(t, hash, fileID); fileSize > 0 && end > fileSize {
		end = fileSize
	}
	if end < begin {
		end = begin
	}
	var beginAtomic, endAtomic atomic.Int64
	beginAtomic.Store(begin)
	endAtomic.Store(end)

	reader, err := t.openBoundedFileReader(ctx, fileID, offset, end-begin, &beginAtomic, &endAtomic)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			e.log().Printf("[Swarm] FetchAhead stream error (hash=%s fileID=%d off=%d): %v", hash, fileID, offset, err)
		}
		return nil, fmt.Errorf("%w: %v", ErrEngineStream, err)
	}
	if lr, ok := reader.(*l2Reader); ok {
		lr.setAllowLinger(true)
	}
	if length > 0 {
		return &limitedReadCloser{Reader: io.LimitReader(reader, length), closer: reader}, nil
	}
	return reader, nil
}

func (e *Engine) getTorrentFileSize(tr *Torrent, hash string, fileID int) int64 {
	if tr == nil && hash != "" {
		tr = e.PeekTorrent(hash)
	}
	if tr == nil {
		return 0
	}
	defer func() {
		_ = recover()
	}()
	for _, f := range tr.SortedFileStats() {
		if f.ID == fileID && f.Length > 0 {
			return f.Length
		}
	}
	if tr.SizeBytes() > 0 {
		return tr.SizeBytes()
	}
	return 0
}

// FetchAheadContext fills buf starting at offset with context timeout and progress callbacks.
func (e *Engine) FetchAheadContext(parentCtx context.Context, hash string, fileID int, offset int64, buf, dest []byte, onFill func(n int, done bool, verified bool, err error)) (int, error) {
	head := len(dest)
	if head > len(buf) {
		head = len(buf)
	}
	if head <= 0 {
		if onFill != nil {
			onFill(0, true, false, nil)
		}
		return 0, fmt.Errorf("empty read")
	}

	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if err := parentCtx.Err(); err != nil {
		if onFill != nil {
			onFill(0, true, false, err)
		}
		return 0, err
	}
	if e.isEngineClosed() {
		if onFill != nil {
			onFill(0, true, false, ErrTorrentGone)
		}
		return 0, ErrTorrentGone
	}

	fileSize := e.getTorrentFileSize(nil, hash, fileID)

	for attempt := 0; attempt < 2; attempt++ {
		verifiedBefore := !e.IsTorrentResponsive(hash)
		ctx, cancel := context.WithTimeout(parentCtx, fetchBlockTimeout)

		reader, err := e.openStreamReader(ctx, hash, fileID, offset, int64(len(buf)))
		if err != nil {
			cancel()
			if errors.Is(err, ErrInterrupted) {
				if attempt == 0 && parentCtx.Err() == nil {
					continue
				}
				if onFill != nil {
					onFill(0, true, false, err)
				}
				return 0, err
			}
			if onFill != nil {
				onFill(0, true, false, err)
			}
			return 0, err
		}

		pieceLen := e.PieceLength(hash)
		var fileOffset int64
		if tr := e.PeekTorrent(hash); tr != nil {
			if off, _, ok := tr.FileBounds(fileID); ok {
				fileOffset = off
			}
		}
		cb := onFill
		if onFill != nil {
			cb = func(n int, done bool, _ bool, err error) {
				onFill(n, done, verifiedBefore && !e.IsTorrentResponsive(hash), err)
			}
		}

		n, err := e.fetchAheadFromReader(ctx, cancel, reader, fileSize, pieceLen, fileOffset, verifiedBefore && !e.IsTorrentResponsive(hash), hash, fileID, offset, buf, dest, cb)
		if errors.Is(err, ErrInterrupted) {
			if attempt == 0 && parentCtx.Err() == nil {
				continue
			}
			if onFill != nil {
				onFill(0, true, false, err)
			}
			return 0, err
		}
		return n, err
	}
	return 0, nil
}

func (e *Engine) fetchAheadFromReader(ctx context.Context, cancel context.CancelFunc, reader io.ReadCloser, fileSize, pieceLen, fileOffset int64, verified bool, hash string, fileID int, offset int64, buf, dest []byte, onFill func(n int, done bool, verified bool, err error)) (int, error) {
	head := len(dest)
	if head > len(buf) {
		head = len(buf)
	}

	stopClose := context.AfterFunc(ctx, func() { _ = reader.Close() })

	type headResult struct {
		n   int
		err error
	}
	ready := make(chan headResult, 1)

	go func() {
		finished := false
		finish := func(n int, err error) {
			finished = true
			if err != nil {
				if lc, ok := reader.(lingerController); ok {
					lc.disableLinger()
				}
			}
			stopClose()
			_ = reader.Close()
			if onFill != nil {
				onFill(n, true, verified, err)
			}
		}
		defer func() {
			stopClose()
			if r := recover(); r != nil {
				if lc, ok := reader.(lingerController); ok {
					lc.disableLinger()
				}
				e.log().Printf("[Swarm] FetchAhead fill panicked at off=%d: %v", offset, r)
				if !finished && onFill != nil {
					onFill(0, true, false, fmt.Errorf("fill panic: %v", r))
				}
				select {
				case ready <- headResult{0, fmt.Errorf("fill panic: %v", r)}:
				default:
				}
			}
			if !finished {
				if lc, ok := reader.(lingerController); ok {
					lc.disableLinger()
				}
			}
			_ = reader.Close()
			if cancel != nil {
				cancel()
			}
		}()

		n, headErr := io.ReadFull(reader, buf[:head])
		err := headErr

		ctxErr := ctx.Err()
		ctxCanceled := ctxErr != nil || errors.Is(headErr, context.Canceled) || errors.Is(headErr, context.DeadlineExceeded)
		isEOF := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		if ctxErr != nil && err != nil && !errors.Is(err, ErrInterrupted) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			err = ctxErr
		}
		if !ctxCanceled && n < head && (fileSize <= 0 || offset+int64(n) < fileSize) && isEOF && e != nil {
			e.shortReadFetch.Add(1)
		}

		if err != nil {
			if errors.Is(headErr, ErrInterrupted) {
				if lc, ok := reader.(lingerController); ok {
					lc.disableLinger()
				}
				finished = true
				ready <- headResult{0, ErrInterrupted}
				return
			}
			if !ctxCanceled && (errors.Is(headErr, io.ErrUnexpectedEOF) || (errors.Is(headErr, io.EOF) && n > 0)) {
				err = nil
			} else if !ctxCanceled && !isEOF {
				e.log().Printf("[Swarm] FetchAhead stream error (hash=%s fileID=%d off=%d): %v", hash, fileID, offset, err)
				if n > 0 {
					err = nil
				} else {
					err = fmt.Errorf("%w: %v", ErrEngineStream, err)
				}
			}
		}
		if n > 0 {
			copy(dest, buf[:min(len(dest), n)])
		}

		if err != nil || n < head {
			finish(n, err)
			ready <- headResult{n, err}
			return
		}

		if n >= len(buf) {
			finish(n, nil)
			ready <- headResult{n, nil}
			return
		}

		if onFill != nil {
			onFill(n, false, verified, nil)
		}
		ready <- headResult{n, nil}

		total := n
		step := min(fetchFillFirstStep, fetchFillStep)
		for total < len(buf) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				finish(total, ctxErr)
				return
			}
			end := total + step
			if end > len(buf) {
				end = len(buf)
			}
			if pieceLen > 0 {
				torPos := fileOffset + offset + int64(total)
				pieceRem := pieceLen - (torPos % pieceLen)
				if pieceRem > 0 && int64(end-total) > pieceRem {
					end = total + int(pieceRem)
				}
			}
			step = min(step*2, fetchFillStep)
			m, stepErr := io.ReadFull(reader, buf[total:end])
			total += m
			if stepErr != nil {
				if errors.Is(stepErr, ErrInterrupted) {
					finish(0, ErrInterrupted)
					return
				}
				if ctxErr := ctx.Err(); ctxErr != nil {
					finish(total, ctxErr)
					return
				}
				if errors.Is(stepErr, context.Canceled) || errors.Is(stepErr, context.DeadlineExceeded) {
					finish(total, stepErr)
					return
				}
				isEOF := errors.Is(stepErr, io.EOF) || errors.Is(stepErr, io.ErrUnexpectedEOF)
				if total < len(buf) && (fileSize <= 0 || offset+int64(total) < fileSize) && isEOF && e != nil {
					e.shortReadFetch.Add(1)
				}

				if !isEOF && !errors.Is(stepErr, context.Canceled) && !errors.Is(stepErr, context.DeadlineExceeded) {
					e.log().Printf("[Swarm] FetchAhead stream error (hash=%s fileID=%d off=%d): %v", hash, fileID, offset, stepErr)
					stepErr = fmt.Errorf("%w: %v", ErrEngineStream, stepErr)
				}
				if errors.Is(stepErr, io.ErrUnexpectedEOF) || errors.Is(stepErr, io.EOF) {
					stepErr = nil
				} else if total > 0 && errors.Is(stepErr, ErrEngineStream) {
					stepErr = nil
				}
				finish(total, stepErr)
				return
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				finish(total, ctxErr)
				return
			}
			if total < len(buf) && onFill != nil {
				onFill(total, false, verified, nil)
			}
		}
		finish(total, nil)
	}()

	res := <-ready
	return res.n, res.err
}

// FetchBlock performs an atomic, stateless read from the core.
func (e *Engine) FetchBlock(hash string, fileID int, offset int64, p []byte) (int, error) {
	return e.FetchBlockContext(context.Background(), hash, fileID, offset, p)
}

// FetchBlockContext performs an atomic, stateless read with context cancellation support.
func (e *Engine) FetchBlockContext(parentCtx context.Context, hash string, fileID int, offset int64, p []byte) (int, error) {
	t := e.getTorrentOrPeek(hash)
	if t == nil || t.Underlying() == nil {
		return 0, fmt.Errorf("%w: %s", ErrTorrentGone, hash)
	}
	t.addExpiredTime(e.disconnectTimeout())
	return e.fetchBlockFromContext(parentCtx, t, hash, fileID, offset, p)
}

// FetchBlockPeekContext performs an atomic read on an already-loaded torrent with context cancellation.
func (e *Engine) FetchBlockPeekContext(parentCtx context.Context, hash string, fileID int, offset int64, p []byte) (int, error) {
	t := e.PeekTorrent(hash)
	if t == nil || t.Underlying() == nil {
		return 0, fmt.Errorf("%w: %s", ErrTorrentGone, hash)
	}
	return e.fetchBlockFromContext(parentCtx, t, hash, fileID, offset, p)
}

func (e *Engine) fetchBlockFromContext(parentCtx context.Context, t *Torrent, hash string, fileID int, offset int64, p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if parentCtx != nil {
		if err := parentCtx.Err(); err != nil {
			return 0, err
		}
	}
	if e.isEngineClosed() {
		return 0, ErrTorrentGone
	}

	if parentCtx == nil {
		parentCtx = context.Background()
	}

	for attempt := 0; attempt < 2; attempt++ {
		n, err := func() (int, error) {
			ctx, cancel := context.WithTimeout(parentCtx, fetchBlockTimeout)
			defer cancel()

			var beginAtomic, endAtomic atomic.Int64
			beginAtomic.Store(offset)
			endAtomic.Store(offset + int64(len(p)))

			reader, err := t.openBoundedFileReader(ctx, fileID, offset, int64(len(p)), &beginAtomic, &endAtomic)
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return 0, err
				}
				e.log().Printf("[Swarm] FetchBlock stream error (hash=%s fileID=%d off=%d): %v", hash, fileID, offset, err)
				return 0, fmt.Errorf("%w: %v", ErrEngineStream, err)
			}

			var rc io.ReadCloser = reader
			if len(p) > 0 {
				rc = &limitedReadCloser{Reader: io.LimitReader(reader, int64(len(p))), closer: reader}
			}
			defer rc.Close()

			stopClose := context.AfterFunc(ctx, func() { _ = rc.Close() })
			defer stopClose()

			n, readErr := io.ReadFull(rc, p)
			fileSize := e.getTorrentFileSize(t, hash, fileID)

			if readErr != nil {
				if errors.Is(readErr, ErrInterrupted) {
					return 0, ErrInterrupted
				}
				if ctxErr := ctx.Err(); ctxErr != nil {
					return 0, ctxErr
				}
				if errors.Is(readErr, context.Canceled) || errors.Is(readErr, context.DeadlineExceeded) {
					return 0, readErr
				}
				if errors.Is(readErr, io.ErrUnexpectedEOF) || (errors.Is(readErr, io.EOF) && n > 0) {
					if n < len(p) && (fileSize <= 0 || offset+int64(n) < fileSize) && e != nil {
						e.shortReadFetch.Add(1)
					}
					return n, nil
				}
				if n == 0 {
					if errors.Is(readErr, context.Canceled) || errors.Is(readErr, context.DeadlineExceeded) {
						return 0, readErr
					}
					e.log().Printf("[Swarm] FetchBlock stream error (hash=%s fileID=%d off=%d): %v", hash, fileID, offset, readErr)
					return 0, fmt.Errorf("%w: %v", ErrEngineStream, readErr)
				}
				if n < len(p) && (fileSize <= 0 || offset+int64(n) < fileSize) && e != nil {
					e.shortReadFetch.Add(1)
				}
				return n, nil
			}

			return n, nil
		}()

		if errors.Is(err, ErrInterrupted) && attempt == 0 && parentCtx.Err() == nil {
			continue
		}
		return n, err
	}
	return 0, nil
}

// ShortReadCounts returns the count of short reads for stream and fetch operations.
func (e *Engine) ShortReadCounts() (stream, fetch int64) {
	return e.shortReadStream.Load(), e.shortReadFetch.Load()
}

// ShortReadRepairCounts returns the count of repaired vs unfilled short reads.
func (e *Engine) ShortReadRepairCounts() (repaired, unfilled int64) {
	return e.shortReadRepaired.Load(), e.shortReadUnfilled.Load()
}

// EngineCounters returns the current engine streaming counters snapshot.
func (e *Engine) EngineCounters() EngineCounters {
	var snap EngineCounters
	if e.client != nil {
		snap.HolepunchConnected = e.client.HolepunchConnectedCount()
		snap.NATMappedPort = e.client.MappedUDPPort()
	}
	for _, t := range e.ListActiveTorrents() {
		tor := t.Underlying()
		if tor == nil {
			continue
		}
		h := t.Hash().HexString()
		triggers := tor.HedgeTriggerCount()
		deadlines := tor.PieceDeadlineCount()
		st := tor.Stats()

		tc := TorrentEngineCounters{
			Hash:           h,
			HedgeTriggers:  triggers,
			PieceDeadlines: deadlines,
			ActivePeers:    st.ActivePeers,
			Seeders:        st.ConnectedSeeders,
			UTPPeers:       countUTPPeers(tor),
		}
		snap.HedgeTriggers += triggers
		snap.PieceDeadlines += deadlines
		snap.Torrents = append(snap.Torrents, tc)
	}
	return snap
}
