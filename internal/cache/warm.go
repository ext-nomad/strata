package cache

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"strata/pkg/logging"
)

const (
	warmupSuffix   = ".warmup"
	tailSuffix     = ".warmup-tail"
	denseMarker    = ".dense-migrated"
	missingTTL     = 10 * time.Second
	headReadyFloor = 1 << 20
	tailFillChunk  = 1024 * 1024
	warmupWriteBuf = 16 * 1024 * 1024
	handleIdleMax  = 30 * time.Second
)

type TailFetcher func(hash string, fileID int, off int64, buf []byte) (int, error)

type WarmOptions struct {
	Dir            string
	QuotaBytes     int64
	HeadSize       int64
	TailSize       int64
	TailFillPacing time.Duration
	TailFetch      TailFetcher
	MigrateDense   bool
	EnableReaper   bool
	Logger         *logging.Logger
}

type sizeEntry struct {
	size      int64
	updatedAt time.Time
}

type warmupState struct {
	handles      map[string]*cachedHandle
	tailCoverage map[string]*tailRange
	tailFills    map[string]context.CancelFunc
	sizeCache    map[string]sizeEntry
	missing      map[string]time.Time
	hashGen      map[string]uint64
}

// WarmStore manages SSD-backed head and tail warmup files.
type WarmStore struct {
	dir            string
	quotaBytes     int64
	headSize       int64
	tailSize       int64
	tailFillPacing atomic.Int64
	tailFetch      atomic.Pointer[TailFetcher]
	logger         *logging.Logger

	mu        sync.RWMutex
	quotaMu   sync.Mutex
	state     warmupState
	totalSize atomic.Int64
	writeCh   chan warmupWrite
	quit      chan struct{}
	closed    atomic.Bool
	wg        sync.WaitGroup

	writePool sync.Pool
}

// NewWarmStore initializes a persistent SSD warmup cache.
func NewWarmStore(opts WarmOptions) *WarmStore {
	if opts.Dir == "" {
		return nil
	}
	if opts.QuotaBytes <= 0 {
		opts.QuotaBytes = DefaultQuotaBytes
	}
	if opts.HeadSize <= 0 {
		opts.HeadSize = DefaultHeadSize
	}
	if opts.TailSize <= 0 {
		opts.TailSize = DefaultTailSize
	}
	if opts.TailFillPacing <= 0 {
		opts.TailFillPacing = 250 * time.Millisecond
	}
	if opts.Logger == nil {
		opts.Logger = logging.New("DiskWarmup")
	}

	w := &WarmStore{
		dir:        opts.Dir,
		quotaBytes: opts.QuotaBytes,
		headSize:   opts.HeadSize,
		tailSize:   opts.TailSize,
		logger:     opts.Logger,
		state: warmupState{
			handles:      make(map[string]*cachedHandle),
			tailCoverage: make(map[string]*tailRange),
			tailFills:    make(map[string]context.CancelFunc),
			sizeCache:    make(map[string]sizeEntry),
			missing:      make(map[string]time.Time),
			hashGen:      make(map[string]uint64),
		},
		writeCh: make(chan warmupWrite, 32),
		quit:    make(chan struct{}),
	}
	w.tailFillPacing.Store(int64(opts.TailFillPacing))
	if opts.TailFetch != nil {
		w.tailFetch.Store(&opts.TailFetch)
	}

	w.writePool = sync.Pool{
		New: func() interface{} {
			buf := make([]byte, warmupWriteBuf)
			return &buf
		},
	}

	_ = os.MkdirAll(opts.Dir, 0755)

	dropHeads := false
	if opts.MigrateDense {
		migrated := filepath.Join(opts.Dir, denseMarker)
		if _, err := os.Stat(migrated); os.IsNotExist(err) {
			dropHeads = true
		}
	}

	total, dropped, survived, residues, scanErr := w.scanAndRestore(opts.Dir, dropHeads)
	if dropHeads {
		if f, err := os.Create(filepath.Join(opts.Dir, denseMarker)); err == nil {
			f.Close()
			if w.logger != nil {
				w.logger.Printf("Head cache rebuilt for the write-density invariant (one-shot)")
			}
		}
	}

	if scanErr == nil {
		w.totalSize.Store(total)
		if w.logger != nil {
			w.logger.Printf("Initial size: %.1fGB (kept %d proven tails, dropped %d stale cache files, %d residues)",
				float64(total)/(1<<30), survived, dropped, residues)
		}
	}

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.writeWorker()
	}()

	if opts.EnableReaper {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.handleReaper()
		}()
	}

	if w.logger != nil {
		w.logger.Printf("Active — dir=%s quota=%dGB warmup=%dMB", opts.Dir, opts.QuotaBytes/(1024*1024*1024), opts.HeadSize/1024/1024)
	}
	return w
}

func (w *WarmStore) hashGen(hash string) uint64 {
	w.mu.RLock()
	g := w.state.hashGen[hash]
	w.mu.RUnlock()
	return g
}

// HashGen returns the current invalidation generation for hash.
func (w *WarmStore) HashGen(hash string) uint64 {
	if w == nil || hash == "" {
		return 0
	}
	return w.hashGen(hash)
}

// SetTailFetcher updates the background tail prefetch provider callback.
func (w *WarmStore) SetTailFetcher(fn TailFetcher) {
	if w == nil {
		return
	}
	if fn != nil {
		w.tailFetch.Store(&fn)
	} else {
		w.tailFetch.Store(nil)
	}
}

// Close terminates workers, cancels active fills, and closes cached file handles.
func (w *WarmStore) Close() {
	if w == nil || !w.closed.CompareAndSwap(false, true) {
		return
	}

	w.mu.Lock()
	for _, cancel := range w.state.tailFills {
		if cancel != nil {
			cancel()
		}
	}
	w.mu.Unlock()

	close(w.quit)
	w.wg.Wait()

	w.mu.Lock()
	for path, ch := range w.state.handles {
		if ch != nil {
			ch.closed.Store(true)
			_ = ch.f.Close()
		}
		delete(w.state.handles, path)
	}
	w.mu.Unlock()
}

// HeadSize returns the configured head cache window size.
func (w *WarmStore) HeadSize() int64 {
	if w == nil {
		return 0
	}
	return w.headSize
}

// TailSize returns the configured tail cache window size.
func (w *WarmStore) TailSize() int64 {
	if w == nil {
		return 0
	}
	return w.tailSize
}

func (w *WarmStore) filePath(hash string, fileID int) string {
	return filepath.Join(w.dir, hash+"-"+strconv.Itoa(fileID)+warmupSuffix)
}

// WriteChunk queues a data block for asynchronous writing to the head warmup file.
func (w *WarmStore) WriteChunk(hash string, fileID int, data []byte, off int64) {
	w.writeChunk(hash, fileID, data, off, 0, false)
}

// WriteChunkGen queues a data block for asynchronous writing only if hash's invalidation
// generation still matches expectedGen.
func (w *WarmStore) WriteChunkGen(hash string, fileID int, data []byte, off int64, expectedGen uint64) {
	w.writeChunk(hash, fileID, data, off, expectedGen, true)
}

func (w *WarmStore) writeChunk(hash string, fileID int, data []byte, off int64, expectedGen uint64, checkGen bool) {
	if w == nil || off >= w.headSize || w.writeCh == nil || w.closed.Load() {
		return
	}

	w.mu.RLock()
	if w.closed.Load() {
		w.mu.RUnlock()
		return
	}
	gen := w.state.hashGen[hash]
	w.mu.RUnlock()
	if checkGen && gen != expectedGen {
		return
	}

	bufPtr := w.writePool.Get().(*[]byte)
	if len(*bufPtr) < len(data) {
		w.writePool.Put(bufPtr)
		buf := make([]byte, len(data))
		copy(buf, data)
		bufPtr = &buf
	} else {
		copy(*bufPtr, data)
	}

	select {
	case w.writeCh <- warmupWrite{
		hash:   hash,
		fileID: fileID,
		buf:    bufPtr,
		len:    len(data),
		off:    off,
		gen:    gen,
	}:
	default:
		w.writePool.Put(bufPtr)
	}
}

func (w *WarmStore) clampToHeadWindow(size int64) int64 {
	if size > w.headSize {
		return w.headSize
	}
	return size
}

// GetAvailableRange returns contiguous bytes covered from offset 0 for hash/fileID.
func (w *WarmStore) GetAvailableRange(hash string, fileID int) int64 {
	if w == nil {
		return 0
	}
	path := w.filePath(hash, fileID)

	w.mu.RLock()
	missTime, hasMiss := w.state.missing[path]
	entry, hasSize := w.state.sizeCache[path]
	w.mu.RUnlock()

	if hasMiss {
		since := time.Since(missTime)
		if since < missingTTL {
			return 0
		}
		w.mu.Lock()
		delete(w.state.missing, path)
		w.mu.Unlock()
		if fi, err := os.Stat(path); err == nil && fi.Size() > 0 && w.logger != nil {
			w.logger.Printf("Negative cache hid an existing warmup file (%.1fMB, %s) for %s",
				float64(fi.Size())/(1<<20), since.Truncate(time.Second), filepath.Base(path))
		}
	}

	if hasSize && time.Since(entry.updatedAt) < 10*time.Second {
		return w.clampToHeadWindow(entry.size)
	}

	fi, err := os.Stat(path)
	if err != nil {
		w.mu.Lock()
		if entry, ok := w.state.sizeCache[path]; ok {
			w.mu.Unlock()
			return w.clampToHeadWindow(entry.size)
		}
		if _, ok := w.state.handles[path]; !ok {
			w.state.missing[path] = time.Now()
		}
		w.mu.Unlock()
		return 0
	}

	if fi.Size() > w.headSize+(16*1024*1024) {
		if w.logger != nil {
			w.logger.Printf("CORRUPT CACHE detected (Size: %.1fMB) for %s. Removing.",
				float64(fi.Size())/(1<<20), hash[:min(len(hash), 8)])
		}
		w.closeHandle(path)
		w.mu.Lock()
		delete(w.state.sizeCache, path)
		w.state.missing[path] = time.Now()
		w.mu.Unlock()
		if os.Remove(path) == nil {
			w.totalSize.Add(-fi.Size())
		}
		return 0
	}

	w.mu.Lock()
	w.state.sizeCache[path] = sizeEntry{size: fi.Size(), updatedAt: time.Now()}
	w.mu.Unlock()
	return w.clampToHeadWindow(fi.Size())
}

// HeadReady reports whether head warmup coverage meets or exceeds the ready floor (1MB).
func (w *WarmStore) HeadReady(hash string, fileID int) bool {
	if w == nil {
		return false
	}
	return w.GetAvailableRange(hash, fileID) >= headReadyFloor
}

func (w *WarmStore) headSizeFile(path string) int64 {
	w.mu.RLock()
	entry, ok := w.state.sizeCache[path]
	w.mu.RUnlock()
	if ok {
		return entry.size
	}
	if fi, err := os.Stat(path); err == nil {
		return fi.Size()
	}
	return 0
}

// ReadAt reads head warmup data from SSD into buf at off.
func (w *WarmStore) ReadAt(hash string, fileID int, buf []byte, off int64) (int, error) {
	if w == nil || off < 0 || off >= w.headSize {
		return 0, nil
	}
	path := w.filePath(hash, fileID)

	ch, err := w.getHandle(path)
	if err != nil {
		return 0, nil
	}

	availSize := w.GetAvailableRange(hash, fileID)
	if off >= availSize {
		return 0, nil
	}

	if avail := availSize - off; int64(len(buf)) > avail {
		buf = buf[:avail]
	}

	n, err := ch.f.ReadAt(buf, off)
	if errors.Is(err, os.ErrClosed) {
		return 0, nil
	}
	return n, err
}

// TODO: move persistant index into SQL
func (w *WarmStore) scanAndRestore(dir string, dropHeads bool) (total int64, dropped, survived, residues int, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	for _, e := range entries {
		name := e.Name()
		fullPath := filepath.Join(dir, name)
		if strings.HasSuffix(name, tailSuffix) {
			proofPath := tailProofPath(fullPath)
			if info, ierr := e.Info(); ierr == nil {
				if spans, perr := readTailProof(proofPath, info.Size()); perr == nil {
					tr := &tailRange{tailSize: w.tailSize}
					for _, s := range spans {
						tr.add(s.start, s.end)
					}
					if tr.complete() {
						tr.fileSize = info.Size()
						tr.completed.Store(true)
						w.state.tailCoverage[fullPath] = tr
						total += info.Size()
						survived++
						if w.logger != nil {
							w.logger.Debugf("TAIL RESTORED %s (%.1fMB on disk, %d covered ranges)",
								filepath.Base(fullPath), float64(info.Size())/(1<<20), len(spans))
						}
						continue
					}
				}
			}
			_ = os.Remove(fullPath)
			_ = os.Remove(proofPath)
			dropped++
		} else if strings.HasSuffix(name, tailProofSuffix) {
			if _, err := os.Stat(filepath.Join(dir, strings.TrimSuffix(name, ".cov"))); os.IsNotExist(err) {
				_ = os.Remove(fullPath)
			}
		} else if strings.HasSuffix(name, warmupSuffix) {
			if dropHeads {
				if os.Remove(fullPath) == nil {
					dropped++
				}
			} else if info, ierr := e.Info(); ierr == nil {
				if info.Size() < headReadyFloor {
					if os.Remove(fullPath) == nil {
						residues++
					}
				} else {
					total += info.Size()
				}
			}
		}
	}
	w.totalSize.Store(total)
	return total, dropped, survived, residues, nil
}
