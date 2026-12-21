package cache

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"strata/internal/policy"
)

type tailSpan struct {
	start, end int64
}

type tailRange struct {
	mu        sync.Mutex
	ranges    []tailSpan
	completed atomic.Bool
	tailSize  int64
	fileSize  int64
}

func (tr *tailRange) markCompleted() bool {
	if tr == nil {
		return false
	}
	return tr.completed.CompareAndSwap(false, true)
}

func (tr *tailRange) add(start, end int64) int64 {
	if end <= start {
		return 0
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var delta int64
	if end > tr.fileSize {
		delta = end - tr.fileSize
		tr.fileSize = end
	}
	tr.ranges = append(tr.ranges, tailSpan{start, end})
	sort.Slice(tr.ranges, func(i, j int) bool { return tr.ranges[i].start < tr.ranges[j].start })
	merged := tr.ranges[:1]
	for _, s := range tr.ranges[1:] {
		last := &merged[len(merged)-1]
		if s.start <= last.end {
			if s.end > last.end {
				last.end = s.end
			}
			continue
		}
		merged = append(merged, s)
	}
	tr.ranges = merged
	return delta
}

func (tr *tailRange) covers(start, end int64) bool {
	if end <= start {
		return false
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	i := sort.Search(len(tr.ranges), func(i int) bool { return tr.ranges[i].end > start })
	return i < len(tr.ranges) && tr.ranges[i].start <= start && tr.ranges[i].end >= end
}

func (tr *tailRange) complete() bool {
	sz := tr.tailSize
	if sz <= 0 {
		sz = DefaultTailSize
	}
	return tr.covers(0, sz)
}

func (tr *tailRange) spans() []tailSpan {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	out := make([]tailSpan, len(tr.ranges))
	copy(out, tr.ranges)
	return out
}

func (w *WarmStore) tailPath(hash string, fileID int) string {
	return filepath.Join(w.dir, hash+"-"+strconv.Itoa(fileID)+tailSuffix)
}

func (w *WarmStore) tailRangeFor(path string) *tailRange {
	w.mu.RLock()
	tr, ok := w.state.tailCoverage[path]
	w.mu.RUnlock()
	if ok {
		return tr
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if tr, ok = w.state.tailCoverage[path]; ok {
		return tr
	}
	tr = &tailRange{tailSize: w.tailSize}
	w.state.tailCoverage[path] = tr
	return tr
}

func (w *WarmStore) persistTailProof(path string, spans []tailSpan) {
	if err := writeTailProof(path, spans); err != nil && w.logger != nil {
		w.logger.Printf("TAIL PROOF FAILED %s: %v", filepath.Base(path), err)
	}
}

// TailReady reports whether the entire tail cache window is covered.
func (w *WarmStore) TailReady(hash string, fileID int) bool {
	if w == nil {
		return false
	}
	w.mu.RLock()
	tr, ok := w.state.tailCoverage[w.tailPath(hash, fileID)]
	w.mu.RUnlock()
	return ok && tr.complete()
}

// WriteTail writes verified tail data into the tail cache file.
func (w *WarmStore) WriteTail(hash string, fileID int, data []byte, absoluteOffset, fileSize int64, verified bool) {
	if w == nil {
		return
	}
	w.writeTail(hash, fileID, data, absoluteOffset, fileSize, verified, false, time.Time{}, 0)
}

func (w *WarmStore) writeTail(hash string, fileID int, data []byte, absoluteOffset, fileSize int64, verified bool, fromEnsureTail bool, started time.Time, fetched int64) {
	if !verified || w.closed.Load() || fileSize <= w.tailSize {
		return
	}
	gen := w.hashGen(hash)
	path := w.tailPath(hash, fileID)
	tailStart := max(0, fileSize-w.tailSize)
	if absoluteOffset < tailStart {
		if absoluteOffset+int64(len(data)) <= tailStart {
			return
		}
		data = data[tailStart-absoluteOffset:]
		absoluteOffset = tailStart
	}

	tailLen := fileSize - tailStart
	relOffset := absoluteOffset - tailStart
	if relOffset >= tailLen {
		return
	}
	if relOffset+int64(len(data)) > tailLen {
		data = data[:tailLen-relOffset]
	}
	if len(data) == 0 {
		return
	}

	tr := w.tailRangeFor(path)
	if tr.complete() {
		return
	}

	w.mu.RLock()
	_, hasHandle := w.state.handles[path]
	w.mu.RUnlock()
	tr.mu.Lock()
	trEmpty := tr.fileSize == 0
	tr.mu.Unlock()
	if !hasHandle && trEmpty {
		w.enforceQuota(w.tailSize)
	}

	ch, created, err := w.getOrCreateWriteHandle(path, hash, gen)
	if err != nil {
		return
	}
	if ch.closed.Load() {
		return
	}
	if created && w.logger != nil {
		w.logger.Printf("TAIL STARTING %s at relOffset %d", filepath.Base(path), relOffset)
	}

	n, _ := ch.f.WriteAt(data, relOffset)
	if n <= 0 {
		return
	}

	if w.closed.Load() || w.hashGen(hash) != gen {
		return
	}

	if delta := tr.add(relOffset, relOffset+int64(n)); delta > 0 {
		w.totalSize.Add(delta)
	}

	if w.closed.Load() || w.hashGen(hash) != gen {
		return
	}

	if tr.complete() && tr.markCompleted() {
		w.persistTailProof(path, tr.spans())
		w.cancelTailFill(hash, fileID)
		if w.logger != nil {
			if fromEnsureTail {
				w.logger.Printf("TAIL COMPLETE %s (%.1fMB fetched in %s)",
					filepath.Base(path), float64(fetched)/(1<<20), time.Since(started).Truncate(time.Second))
			} else {
				w.logger.Printf("TAIL COMPLETE %s (sequential read)", filepath.Base(path))
			}
		}
	}
}

// ReadTail reads cached tail data from SSD if offset and length are covered.
func (w *WarmStore) ReadTail(hash string, fileID int, buf []byte, absoluteOffset, fileSize int64) (int, error) {
	if w == nil || len(buf) == 0 {
		return 0, nil
	}
	if !policy.ShouldServeTailFromSSD(absoluteOffset, fileSize, w.tailSize) {
		return 0, nil
	}

	tailStart := max(0, fileSize-w.tailSize)
	tailLen := fileSize - tailStart
	relOffset := absoluteOffset - tailStart
	path := w.tailPath(hash, fileID)
	readEnd := min(tailLen, relOffset+int64(len(buf)))

	w.mu.RLock()
	tr, ok := w.state.tailCoverage[path]
	w.mu.RUnlock()
	if !ok || !tr.covers(relOffset, readEnd) {
		return 0, nil
	}

	ch, err := w.getHandle(path)
	if err != nil {
		return 0, nil
	}
	if avail := tailLen - relOffset; int64(len(buf)) > avail {
		buf = buf[:avail]
	}
	n, err := ch.f.ReadAt(buf, relOffset)
	if errors.Is(err, os.ErrClosed) {
		return 0, nil
	}
	return n, err
}

// EnsureTail pre-fetches the entire tail window in the background.
func (w *WarmStore) EnsureTail(hash string, fileID int, fileSize int64) {
	if w == nil || hash == "" || fileSize <= w.tailSize || w.closed.Load() {
		return
	}
	tf := w.tailFetch.Load()
	if tf == nil || *tf == nil || w.TailReady(hash, fileID) {
		return
	}

	path := w.tailPath(hash, fileID)
	ctx, cancel := context.WithCancel(context.Background())

	w.mu.Lock()
	if w.closed.Load() || w.state.tailFills[path] != nil {
		w.mu.Unlock()
		cancel()
		return
	}
	w.state.tailFills[path] = cancel
	w.wg.Add(1)
	w.mu.Unlock()

	go func() {
		defer w.wg.Done()
		defer func() {
			cancel()
			w.mu.Lock()
			delete(w.state.tailFills, path)
			w.mu.Unlock()
		}()

		tailStart := max(0, fileSize-w.tailSize)
		tailLen := fileSize - tailStart
		tr := w.tailRangeFor(path)

		started := time.Now()
		var fetched int64
		buf := make([]byte, tailFillChunk)
		for rel := int64(0); rel < tailLen; {
			select {
			case <-ctx.Done():
				return
			case <-w.quit:
				return
			default:
			}
			if w.closed.Load() || w.TailReady(hash, fileID) || tr.complete() {
				return
			}
			end := min(tailLen, rel+tailFillChunk)
			if tr.covers(rel, end) {
				rel = end
				continue
			}

			if p := time.Duration(w.tailFillPacing.Load()); p > 0 && (rel > 0 || len(tr.spans()) > 0) {
				select {
				case <-ctx.Done():
					return
				case <-w.quit:
					return
				case <-time.After(p):
				}
				if w.closed.Load() || w.TailReady(hash, fileID) || tr.complete() {
					return
				}
				if tr.covers(rel, end) {
					rel = end
					continue
				}
			}

			fetcher := w.tailFetch.Load()
			if fetcher == nil || *fetcher == nil {
				return
			}
			n, err := (*fetcher)(hash, fileID, tailStart+rel, buf[:end-rel])
			if ctx.Err() != nil || w.closed.Load() {
				return
			}
			if err != nil || n <= 0 {
				if err != nil && (errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "torrent is gone")) {
					return
				}
				if w.logger != nil {
					w.logger.Printf("Tail fill stopped at %.1f/%.1fMB for %s: %v",
						float64(rel)/(1<<20), float64(tailLen)/(1<<20), filepath.Base(path), err)
				}
				return
			}
			fetched += int64(n)
			w.writeTail(hash, fileID, buf[:n], tailStart+rel, fileSize, true, true, started, fetched)
			rel += int64(n)
		}
	}()
}

// cancelTailFill cancels an in-flight background prefetch for hash/fileID.
func (w *WarmStore) cancelTailFill(hash string, fileID int) {
	if w == nil || hash == "" {
		return
	}
	path := w.tailPath(hash, fileID)
	w.mu.Lock()
	cancel, ok := w.state.tailFills[path]
	if ok {
		delete(w.state.tailFills, path)
	}
	w.mu.Unlock()
	if ok && cancel != nil {
		cancel()
	}
}

// InvalidateFileRange surgically purges only the SSD head and/or tail cache files
// for the specific (hash, fileID) affected by [fileStart, fileEnd].
// Middle-of-file corruptions do not touch SSD cache or increment hashGen.
func (w *WarmStore) InvalidateFileRange(hash string, fileID int, fileStart, fileEnd, fileSize int64) {
	if w == nil || hash == "" {
		return
	}
	if fileID < 0 || fileEnd < fileStart {
		w.invalidateByHash(hash)
		return
	}

	invalidateHead := fileStart < w.headSize
	invalidateTail := fileSize <= 0 || (fileSize > w.tailSize && fileEnd >= fileSize-w.tailSize)
	if !invalidateHead && !invalidateTail {
		return
	}

	var toCancel context.CancelFunc
	var toClose []*cachedHandle
	var headPath, tPath string

	w.mu.Lock()
	w.state.hashGen[hash]++
	if invalidateHead {
		headPath = w.filePath(hash, fileID)
		if ch, ok := w.state.handles[headPath]; ok {
			if ch != nil {
				toClose = append(toClose, ch)
			}
			delete(w.state.handles, headPath)
		}
		delete(w.state.sizeCache, headPath)
		delete(w.state.missing, headPath)
	}
	if invalidateTail {
		tPath = w.tailPath(hash, fileID)
		if cancel, ok := w.state.tailFills[tPath]; ok {
			if cancel != nil {
				toCancel = cancel
			}
			delete(w.state.tailFills, tPath)
		}
		if ch, ok := w.state.handles[tPath]; ok {
			if ch != nil {
				toClose = append(toClose, ch)
			}
			delete(w.state.handles, tPath)
		}
		delete(w.state.tailCoverage, tPath)
	}
	w.mu.Unlock()

	if toCancel != nil {
		toCancel()
	}
	for _, ch := range toClose {
		ch.closed.Store(true)
		_ = ch.f.Close()
	}

	removeFile := func(p string) {
		if p == "" {
			return
		}
		if fi, err := os.Stat(p); err == nil {
			if os.Remove(p) == nil {
				w.totalSize.Add(-fi.Size())
			}
		} else {
			_ = os.Remove(p)
		}
	}
	if invalidateHead {
		removeFile(headPath)
	}
	if invalidateTail {
		removeFile(tPath)
		_ = os.Remove(tailProofPath(tPath))
	}
}

// invalidateByHash purges cached files and in-flight fills for torrent hash.
func (w *WarmStore) invalidateByHash(hash string) {
	if w == nil || hash == "" {
		return
	}
	prefix := hash + "-"

	var toCancel []context.CancelFunc
	var toClose []*cachedHandle

	w.mu.Lock()
	w.state.hashGen[hash]++
	for p, cancel := range w.state.tailFills {
		if strings.HasPrefix(filepath.Base(p), prefix) {
			if cancel != nil {
				toCancel = append(toCancel, cancel)
			}
			delete(w.state.tailFills, p)
		}
	}
	for p, ch := range w.state.handles {
		if strings.HasPrefix(filepath.Base(p), prefix) {
			toClose = append(toClose, ch)
			delete(w.state.handles, p)
		}
	}
	for p := range w.state.tailCoverage {
		if strings.HasPrefix(filepath.Base(p), prefix) {
			delete(w.state.tailCoverage, p)
		}
	}
	for p := range w.state.sizeCache {
		if strings.HasPrefix(filepath.Base(p), prefix) {
			delete(w.state.sizeCache, p)
		}
	}
	for p := range w.state.missing {
		if strings.HasPrefix(filepath.Base(p), prefix) {
			delete(w.state.missing, p)
		}
	}
	w.mu.Unlock()

	for _, cancel := range toCancel {
		cancel()
	}
	for _, ch := range toClose {
		ch.closed.Store(true)
		_ = ch.f.Close()
	}

	if entries, err := os.ReadDir(w.dir); err == nil {
		for _, e := range entries {
			name := e.Name()
			if strings.HasPrefix(name, prefix) && (strings.HasSuffix(name, warmupSuffix) || strings.HasSuffix(name, tailSuffix) || strings.HasSuffix(name, tailProofSuffix)) {
				fullPath := filepath.Join(w.dir, name)
				w.closeHandle(fullPath)
				if strings.HasSuffix(name, warmupSuffix) || strings.HasSuffix(name, tailSuffix) {
					if fi, err := e.Info(); err == nil {
						if os.Remove(fullPath) == nil {
							w.totalSize.Add(-fi.Size())
						}
					} else {
						_ = os.Remove(fullPath)
					}
					if strings.HasSuffix(name, tailSuffix) {
						_ = os.Remove(tailProofPath(fullPath))
					}
				} else {
					_ = os.Remove(fullPath)
				}
			}
		}
	}
}

// InvalidatePieceRange purges cached SSD warmup and tail data for the corrupted torrent hash.
func (w *WarmStore) InvalidatePieceRange(hash string, pieceIndex int, pieceLen int64) {
	w.invalidateByHash(hash)
}

// RemoveHash purges cached SSD warmup and tail data for the given hash.
func (w *WarmStore) RemoveHash(hash string) {
	w.invalidateByHash(hash)
}
