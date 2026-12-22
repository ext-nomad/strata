package fuse

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"strata/internal/cache"
	"strata/internal/policy"
	"strata/internal/stream"
	"strata/internal/swarm"
	"strata/internal/telemetry"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

const (
	shortReadRefillAttempts = 2
	shortReadRefillBudget   = 4 * time.Second
	// HandleIdleWindow is how long a FUSE handle may stay without a read before it
	// is considered idle.
	HandleIdleWindow = 2 * time.Minute
)

func shortAwayFromEOF(n, want int, off, size int64) bool {
	return n < want && off+int64(n) < size
}

type wakeCall struct {
	done   chan struct{}
	err    error
	hash   string
	fileID int
}

// FileHandle represents an open FUSE file handle for virtual MKV files.
type FileHandle struct {
	fsys             *FS
	Session          stream.Session
	URL              string
	Path             string
	Size             int64
	LastOff          int64
	lastActivityNano atomic.Int64

	Hash       string
	FileID     int
	ImdbID     string
	mu         sync.Mutex
	closeOnce  sync.Once
	closed     atomic.Bool
	UsesWarmup bool

	wakeFn          func(context.Context, string, int) error
	magnetCandidate string
	urlFileIdx      int

	wakeMu       sync.Mutex
	woken        bool
	wakeInFlight *wakeCall

	isPlayer    atomic.Bool
	tier        atomic.Int32 // policy.SessionTier
	tailPlaying atomic.Bool

	promoMu         sync.Mutex
	seqAdvances     int32
	seqBytes        int64
	seqStartNano    int64
	warmAtNano      int64
	postWarmBytes   int64
	lastBucketNano  int64
	postWarmBuckets int32
	tailSeqStart    int64
	tailSeqEnd      int64
}

var _ fs.FileReader = (*FileHandle)(nil)
var _ fs.FileReleaser = (*FileHandle)(nil)
var _ stream.PlayerSource = (*FileHandle)(nil)

// StreamPath is the virtual file path the handle reads.
func (h *FileHandle) StreamPath() string { return h.Path }

// IsPlayer reports whether the handle currently drives the pump.
func (h *FileHandle) IsPlayer() bool { return h.isPlayer.Load() }

// IsTailPlayback reports whether confirmed tail playback is active on this handle.
func (h *FileHandle) IsTailPlayback() bool { return h.tailPlaying.Load() }

// PlayerOffset is the offset of the handle's last read.
func (h *FileHandle) PlayerOffset() int64 { return atomic.LoadInt64(&h.LastOff) }

// LastActivity is the timestamp of the handle's last read.
func (h *FileHandle) LastActivity() time.Time {
	ns := h.lastActivityNano.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// FileSize is the size of the file the handle reads.
func (h *FileHandle) FileSize() int64 { return h.Size }

func (h *FileHandle) hashSnapshot() (string, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.Hash, h.FileID
}

// HashSnapshot returns a snapshot of Hash and FileID under mutex.
func (h *FileHandle) HashSnapshot() (string, int) {
	return h.hashSnapshot()
}

func (h *FileHandle) sessionSnapshot() stream.Session {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.Session
}

// SessionSnapshot returns a snapshot of Session under mutex.
func (h *FileHandle) SessionSnapshot() stream.Session {
	return h.sessionSnapshot()
}

func (h *FileHandle) ensureWoken(ctx context.Context) (string, int, error) {
	if h.closed.Load() {
		return "", 0, context.Canceled
	}
	if ctx != nil && ctx.Err() != nil {
		return "", 0, ctx.Err()
	}

	h.wakeMu.Lock()
	if h.woken {
		h.wakeMu.Unlock()
		hash, fileID := h.hashSnapshot()
		return hash, fileID, nil
	}
	if h.wakeFn == nil || h.magnetCandidate == "" {
		h.woken = true
		h.wakeMu.Unlock()
		hash, fileID := h.hashSnapshot()
		return hash, fileID, nil
	}

	call := h.wakeInFlight
	if call == nil {
		call = &wakeCall{done: make(chan struct{})}
		h.wakeInFlight = call

		bgCtx := context.Background()
		if h.fsys != nil && h.fsys.bgCtx != nil {
			bgCtx = h.fsys.bgCtx
		}
		startedBg := false
		if h.fsys != nil {
			startedBg = h.fsys.startBg()
			if !startedBg {
				h.wakeInFlight = nil
				close(call.done)
				h.wakeMu.Unlock()
				return "", 0, context.Canceled
			}
		}

		initialHash, initialFileID := h.hashSnapshot()
		wakeFn := h.wakeFn
		magnetCandidate := h.magnetCandidate
		urlFileIdx := h.urlFileIdx

		go func() {
			if startedBg {
				defer h.fsys.bgWg.Done()
			}
			defer close(call.done)

			var endAsyncWake func()
			if h.fsys != nil && h.fsys.cfg.Swarm != nil && initialHash != "" {
				endAsyncWake = h.fsys.cfg.Swarm.BeginAsyncWake(initialHash)
			} else {
				endAsyncWake = func() {}
			}
			defer endAsyncWake()

			wakeCtx, cancel := context.WithTimeout(bgCtx, policy.WakeTimeout)
			defer cancel()

			start := time.Now()
			err := wakeFn(wakeCtx, magnetCandidate, urlFileIdx)
			if h.fsys != nil && h.fsys.cfg.Telemetry != nil {
				if tracker := h.fsys.cfg.Telemetry.Tracker(); tracker != nil {
					tracker.RecordWake(h.Path, time.Since(start))
				}
			}

			if err != nil {
				if h.fsys != nil && h.fsys.stdLogger != nil &&
					!errors.Is(err, context.Canceled) &&
					!errors.Is(err, swarm.ErrTorrentClosedWhileWaking) {
					h.fsys.stdLogger.Printf("wake failed for %s: %v", filepath.Base(h.Path), err)
				}
				call.err = err
				h.wakeMu.Lock()
				if h.wakeInFlight == call {
					h.wakeInFlight = nil
				}
				h.wakeMu.Unlock()
				return
			}

			finalHash := initialHash
			fileID := initialFileID
			if h.fsys != nil {
				resolvedHash, resolvedIdx, resolveErr := h.fsys.ResolveTargetFile(h.URL, h.Size, h.Path)
				if resolveErr == nil && resolvedHash != "" {
					finalHash = resolvedHash
					fileID = resolvedIdx
				}
			}
			if fileID <= 0 {
				fileID = 1
			}

			h.mu.Lock()
			if finalHash != "" {
				h.Hash = finalHash
			} else {
				finalHash = h.Hash
			}
			h.FileID = fileID
			sess := h.Session
			h.mu.Unlock()

			if sess != nil {
				sess.UpdateTarget(finalHash, fileID)
			}

			call.hash = finalHash
			call.fileID = fileID

			h.wakeMu.Lock()
			h.woken = true
			h.wakeInFlight = nil
			h.wakeMu.Unlock()
		}()
	}
	h.wakeMu.Unlock()

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}

	select {
	case <-call.done:
		if call.err != nil {
			return "", 0, call.err
		}
		return call.hash, call.fileID, nil
	case <-ctxDone:
		if ctx != nil && ctx.Err() != nil {
			return "", 0, ctx.Err()
		}
		return "", 0, context.Canceled
	}
}

func (h *FileHandle) activateStream() {
	if h == nil || h.closed.Load() {
		return
	}
	h.wakeMu.Lock()
	alreadyWoken := h.woken || h.wakeFn == nil || h.magnetCandidate == ""
	if alreadyWoken && !h.woken {
		h.woken = true
	}
	h.wakeMu.Unlock()

	if alreadyWoken {
		if sess := h.sessionSnapshot(); sess != nil && !h.closed.Load() {
			sess.EnsurePump()
		}
		return
	}

	if h.fsys == nil || !h.fsys.startBg() {
		return
	}
	go func() {
		defer h.fsys.bgWg.Done()
		if _, _, err := h.ensureWoken(h.fsys.bgCtx); err != nil {
			return
		}
		if h.closed.Load() {
			return
		}
		if sess := h.sessionSnapshot(); sess != nil {
			sess.EnsurePump()
		}
	}()
}

func toTelemetrySource(src stream.ReadSource) (telemetry.Source, bool) {
	switch src {
	case stream.ReadSourceWarmHead:
		return telemetry.SrcWarmupHead, true
	case stream.ReadSourceRAM:
		return telemetry.SrcRACacheHit, true
	case stream.ReadSourceNetwork:
		return telemetry.SrcFetchBlock, false
	default:
		return telemetry.SrcFetchBlock, false
	}
}

// Read implements fs.FileReader with short-read recovery loop and telemetry tracking.
func (h *FileHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	want := len(dest)
	if want == 0 {
		return fuse.ReadResultData(dest[:0]), 0
	}

	start := time.Now()
	res, telSrc, usedCache, errno, cause := h.readInner(ctx, dest, off)
	if errno != 0 {
		if errno != syscall.EINTR {
			h.fsys.cfg.Telemetry.Tracker().RecordReadFailed(h.Path)
		}
		if h.fsys.stdLogger != nil {
			if cause != nil {
				h.fsys.stdLogger.Printf("Read failed for %s (off=%d, len=%d): errno=%v (%v)",
					filepath.Base(h.Path), off, want, errno, cause)
			} else {
				h.fsys.stdLogger.Printf("Read failed for %s (off=%d, len=%d): errno=%v",
					filepath.Base(h.Path), off, want, errno)
			}
		}
		return nil, errno
	}

	data, status := res.Bytes(dest)
	if status != fuse.OK {
		res.Done()
		return nil, syscall.EIO
	}
	got := len(data)

	if shortAwayFromEOF(got, want, off, h.Size) {
		res.Done()
		h.fsys.shortReadCount.Add(1)
		deadline := time.Now().Add(shortReadRefillBudget)

		buf := make([]byte, want)
		copy(buf, data)
		total := got

		for attempt := 0; attempt < shortReadRefillAttempts && shortAwayFromEOF(total, want, off, h.Size); attempt++ {
			if ctx.Err() != nil {
				return nil, syscall.EINTR
			}
			if time.Now().After(deadline) {
				break
			}
			rem := buf[total:]
			remOff := off + int64(total)
			n, subSrc, subErr, subCause := h.readFromSession(ctx, rem, remOff)
			if subErr != 0 {
				if subCause != nil {
					cause = subCause
				}
				break
			}
			if n == 0 {
				break
			}
			subTelSrc, subUsedCache := toTelemetrySource(subSrc)
			if !subUsedCache {
				usedCache = false
				telSrc = subTelSrc
			}
			total += n
		}

		if shortAwayFromEOF(total, want, off, h.Size) {
			h.fsys.shortReadFailed.Add(1)
			h.fsys.cfg.Telemetry.Tracker().RecordReadFailed(h.Path)
			if h.fsys.stdLogger != nil {
				if cause != nil {
					h.fsys.stdLogger.Printf("[ShortRead] Unfillable %d/%d bytes at offset %d for %s - EIO (%v)",
						total, want, off, filepath.Base(h.Path), cause)
				} else {
					h.fsys.stdLogger.Printf("[ShortRead] Unfillable %d/%d bytes at offset %d for %s - EIO",
						total, want, off, filepath.Base(h.Path))
				}
			}
			return nil, syscall.EIO
		}

		h.fsys.shortReadRepaired.Add(1)
		dur := time.Since(start)
		h.fsys.cfg.Telemetry.Tracker().RecordRead(h.Path, telSrc, dur, total, off)
		timing := &telemetry.ReadTiming{
			TotalTime:   dur,
			BytesRead:   total,
			UsedCache:   usedCache,
			IsStreaming: true,
		}
		if usedCache {
			timing.CacheHitTime = dur
		} else {
			timing.HTTPFetchTime = dur
		}
		h.fsys.cfg.Telemetry.Profiler().RecordRead(timing)
		return fuse.ReadResultData(buf[:total]), 0
	}

	dur := time.Since(start)
	h.fsys.cfg.Telemetry.Tracker().RecordRead(h.Path, telSrc, dur, got, off)
	timing := &telemetry.ReadTiming{
		TotalTime:   dur,
		BytesRead:   got,
		UsedCache:   usedCache,
		IsStreaming: true,
	}
	if usedCache {
		timing.CacheHitTime = dur
	} else {
		timing.HTTPFetchTime = dur
	}
	h.fsys.cfg.Telemetry.Profiler().RecordRead(timing)
	return res, 0
}

func isPlayerTailAdvance(prevOff, off, size, tailZone int64) bool {
	if prevOff <= 0 || off < prevOff {
		return false
	}
	const maxAdvance = 4 * 1024 * 1024
	if off-prevOff > maxAdvance {
		return false
	}
	tailStart := size - tailZone
	if tailStart > maxAdvance && prevOff < tailStart-maxAdvance {
		return false
	}
	return true
}

func (h *FileHandle) readFromSession(ctx context.Context, dest []byte, off int64) (int, stream.ReadSource, syscall.Errno, error) {
	sess := h.sessionSnapshot()
	if sess == nil {
		return 0, stream.ReadSourceNetwork, syscall.EIO, nil
	}
	n, src, err := sess.ReadAtWithSource(ctx, dest, off)
	if n > 0 {
		h.lastActivityNano.Store(time.Now().UnixNano())
		return n, src, 0, nil
	}
	if err != nil {
		if err == io.EOF {
			return 0, src, 0, nil
		}
		return 0, src, ToErrno(err), err
	}
	return 0, src, 0, nil
}

func (h *FileHandle) readInner(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, telemetry.Source, bool, syscall.Errno, error) {
	if off >= h.Size {
		return fuse.ReadResultData(nil), telemetry.SrcRACacheHit, true, 0, nil
	}

	// 1. Direct SSD tail check
	var warm *cache.WarmStore
	if h.fsys.cfg.StreamCache != nil {
		warm = h.fsys.cfg.StreamCache.Warm()
	}
	hash, fileID := h.hashSnapshot()
	if h.UsesWarmup && warm != nil && hash != "" &&
		h.Size > warm.TailSize() && policy.ShouldServeTailFromSSD(off, h.Size, warm.TailSize()) {
		if n, _ := warm.ReadTail(hash, fileID, dest, off, h.Size); n == len(dest) {
			h.lastActivityNano.Store(time.Now().UnixNano())
			return fuse.ReadResultData(dest[:n]), telemetry.SrcWarmupTail, true, 0, nil
		}
	}

	// 2. Record position before read and evaluate player role once per FUSE Read()
	isSteadyTail := policy.IsTailProbe(off, h.Size)
	isPathTail := isSteadyTail
	if h.fsys.cfg.SessionManager != nil {
		isSteadyTail = h.fsys.cfg.SessionManager.IsTailProbe(off, h.Size)
		isPathTail = h.fsys.cfg.SessionManager.IsPathTailProbe(h.Path, off, h.Size)
	} else if atomic.LoadInt64(&h.LastOff) < policy.PlayerMinOffset && !h.tailPlaying.Load() {
		isPathTail = policy.IsStartupTailProbe(off, h.Size)
	}
	h.recordReadAndPromote(off, int64(len(dest)), isPathTail, isSteadyTail)

	// 3. Delegate to StreamSession
	n, src, errno, cause := h.readFromSession(ctx, dest, off)
	if errno != 0 {
		return nil, telemetry.SrcFetchBlock, false, errno, cause
	}
	telSrc, usedCache := toTelemetrySource(src)
	if n > 0 {
		return fuse.ReadResultData(dest[:n]), telSrc, usedCache, 0, nil
	}
	return fuse.ReadResultData(nil), telSrc, usedCache, 0, nil
}

func (h *FileHandle) closeHandle(saveResume bool) {
	h.closeOnce.Do(func() {
		h.closed.Store(true)
		h.fsys.activeHandles.Delete(h)

		if h.fsys.cfg.Telemetry != nil {
			h.fsys.cfg.Telemetry.Tracker().ReleaseClose(h.Path, h.fsys.IsPathOpen)
		}

		if h.fsys.cfg.SessionManager != nil {
			h.fsys.cfg.SessionManager.UnregisterPlayerSource(h)
		}

		if saveResume && h.IsPlayer() && h.fsys.cfg.Playback != nil {
			if ps, ok := h.fsys.cfg.Playback.Get(h.Path); ok {
				pos := atomic.LoadInt64(&h.LastOff)
				isTail := policy.IsTailProbe(pos, h.Size)
				if h.fsys.cfg.SessionManager != nil {
					isTail = h.fsys.cfg.SessionManager.IsTailProbe(pos, h.Size)
				}
				if pos > policy.PlayerMinOffset && !isTail {
					ps.SetResumeOffset(pos)
				}
			}
		}

		h.mu.Lock()
		sess := h.Session
		h.Session = nil
		h.mu.Unlock()

		if sess != nil {
			_ = sess.Close()
		}
	})
}

// Release closes the handle and deregisters player and session state.
func (h *FileHandle) Release(fuseCtx context.Context) syscall.Errno {
	h.closeHandle(true)
	return 0
}

// ToErrno translates various internal and standard errors into POSIX syscall.Errno codes.
func ToErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}

	if errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return syscall.ETIMEDOUT
	}

	unwrapped := errors.Unwrap(err)
	if unwrapped != nil {
		return ToErrno(unwrapped)
	}

	if errno, ok := err.(syscall.Errno); ok {
		return errno
	}

	if os.IsNotExist(err) {
		return syscall.ENOENT
	}
	if os.IsPermission(err) {
		return syscall.EPERM
	}
	if os.IsTimeout(err) {
		return syscall.ETIMEDOUT
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return syscall.ETIMEDOUT
	}

	if errors.Is(err, io.EOF) {
		return 0
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return syscall.EIO
	}
	if errors.Is(err, io.ErrClosedPipe) {
		return syscall.EPIPE
	}

	return syscall.EIO
}
