package cache

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

type warmupWrite struct {
	hash   string
	fileID int
	buf    *[]byte
	len    int
	off    int64
	gen    uint64
}

type cachedHandle struct {
	f            *os.File
	lastUsedNano atomic.Int64
	closed       atomic.Bool
}

func (w *WarmStore) handleReaper() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-w.quit:
			return
		case <-ticker.C:
			w.reapIdle(handleIdleMax)
		}
	}
}

func (w *WarmStore) reapIdle(max time.Duration) {
	now := time.Now()
	var toClose []*cachedHandle
	var toDrop []string

	w.mu.Lock()
	for path, ch := range w.state.handles {
		if now.UnixNano()-ch.lastUsedNano.Load() <= max.Nanoseconds() {
			continue
		}
		delete(w.state.handles, path)
		toClose = append(toClose, ch)
		toDrop = append(toDrop, path)
	}
	w.mu.Unlock()

	for _, ch := range toClose {
		ch.closed.Store(true)
		_ = ch.f.Close()
	}
	for _, path := range toDrop {
		w.dropResidue(path)
	}
}

func (w *WarmStore) dropResidue(path string) {
	if !strings.HasSuffix(path, warmupSuffix) {
		return
	}
	w.mu.RLock()
	_, ok := w.state.handles[path]
	w.mu.RUnlock()
	if ok {
		return
	}

	fi, err := os.Stat(path)
	if err != nil || fi.Size() >= headReadyFloor {
		return
	}
	if w.logger != nil {
		w.logger.Printf("DROPPED %s (%.1fKB): incomplete head warmup below the ready floor",
			filepath.Base(path), float64(fi.Size())/(1<<10))
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.state.handles[path]; ok {
		return
	}
	fi2, err := os.Stat(path)
	if err != nil || fi2.Size() >= headReadyFloor {
		return
	}
	delete(w.state.sizeCache, path)
	w.state.missing[path] = time.Now()
	if os.Remove(path) == nil {
		w.totalSize.Add(-fi2.Size())
	}
}

func (w *WarmStore) getHandle(path string) (*cachedHandle, error) {
	if w.closed.Load() {
		return nil, os.ErrClosed
	}
	w.mu.RLock()
	if ch, ok := w.state.handles[path]; ok {
		w.mu.RUnlock()
		ch.lastUsedNano.Store(time.Now().UnixNano())
		return ch, nil
	}
	w.mu.RUnlock()

	f, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	ch := &cachedHandle{f: f}
	ch.lastUsedNano.Store(time.Now().UnixNano())

	w.mu.Lock()
	if w.closed.Load() {
		w.mu.Unlock()
		_ = f.Close()
		return nil, os.ErrClosed
	}
	if existing, ok := w.state.handles[path]; ok {
		w.mu.Unlock()
		_ = f.Close()
		existing.lastUsedNano.Store(time.Now().UnixNano())
		return existing, nil
	}
	w.state.handles[path] = ch
	w.mu.Unlock()
	return ch, nil
}

func (w *WarmStore) getOrCreateWriteHandle(path, hash string, expectedGen uint64) (ch *cachedHandle, created bool, err error) {
	w.mu.RLock()
	if w.closed.Load() || w.state.hashGen[hash] != expectedGen {
		w.mu.RUnlock()
		return nil, false, os.ErrClosed
	}
	if ch, ok := w.state.handles[path]; ok {
		w.mu.RUnlock()
		ch.lastUsedNano.Store(time.Now().UnixNano())
		return ch, false, nil
	}
	w.mu.RUnlock()

	_ = os.MkdirAll(w.dir, 0755)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, false, err
	}
	ch = &cachedHandle{f: f}
	ch.lastUsedNano.Store(time.Now().UnixNano())

	w.mu.Lock()
	if w.closed.Load() {
		w.mu.Unlock()
		_ = f.Close()
		return nil, false, os.ErrClosed
	}
	if w.state.hashGen[hash] != expectedGen {
		_, hasH := w.state.handles[path]
		_, hasCov := w.state.tailCoverage[path]
		if !hasH && !hasCov {
			_ = os.Remove(path)
		}
		w.mu.Unlock()
		_ = f.Close()
		return nil, false, os.ErrClosed
	}
	if existing, ok := w.state.handles[path]; ok {
		w.mu.Unlock()
		_ = f.Close()
		existing.lastUsedNano.Store(time.Now().UnixNano())
		return existing, false, nil
	}
	delete(w.state.missing, path)
	w.state.handles[path] = ch
	w.mu.Unlock()
	return ch, true, nil
}

func (w *WarmStore) closeHandle(path string) {
	w.mu.Lock()
	ch := w.closeHandleLocked(path)
	w.mu.Unlock()

	if ch != nil {
		ch.closed.Store(true)
		_ = ch.f.Close()
	}
}

func (w *WarmStore) closeHandleLocked(path string) *cachedHandle {
	ch, ok := w.state.handles[path]
	if ok {
		delete(w.state.handles, path)
	}
	return ch
}

func (w *WarmStore) writeWorker() {
	for {
		select {
		case req := <-w.writeCh:
			w.processWriteGen(req.hash, req.fileID, (*req.buf)[:req.len], req.off, req.gen)
			w.writePool.Put(req.buf)
		case <-w.quit:
			return
		}
	}
}

func (w *WarmStore) processWrite(hash string, fileID int, data []byte, off int64) {
	w.processWriteGen(hash, fileID, data, off, w.hashGen(hash))
}

func (w *WarmStore) processWriteGen(hash string, fileID int, data []byte, off int64, gen uint64) {
	if w.closed.Load() || w.hashGen(hash) != gen {
		return
	}
	if off >= w.headSize {
		return
	}
	if off+int64(len(data)) > w.headSize {
		data = data[:w.headSize-off]
	}
	if len(data) == 0 {
		return
	}

	path := w.filePath(hash, fileID)

	w.mu.RLock()
	entry, ok := w.state.sizeCache[path]
	_, hasHandle := w.state.handles[path]
	w.mu.RUnlock()

	if ok {
		if entry.size > w.headSize {
			return
		}
	} else if fi, err := os.Stat(path); err == nil && fi.Size() > w.headSize {
		w.mu.Lock()
		w.state.sizeCache[path] = sizeEntry{size: fi.Size(), updatedAt: time.Now()}
		w.mu.Unlock()
		return
	}

	prevSize := w.headSizeFile(path)
	if off > prevSize {
		return
	}
	if off+int64(len(data)) <= prevSize {
		return
	}
	if off < prevSize {
		skip := prevSize - off
		data = data[skip:]
		off = prevSize
	}

	if !hasHandle && prevSize == 0 {
		w.enforceQuota(w.headSize)
	}

	ch, created, err := w.getOrCreateWriteHandle(path, hash, gen)
	if err != nil {
		return
	}
	if created && w.logger != nil {
		w.logger.Printf("STARTING %s at offset %d", filepath.Base(path), off)
	}

	if ch.closed.Load() {
		if w.logger != nil {
			w.logger.Printf("Write skipped: handle closed for %s", filepath.Base(path))
		}
		return
	}

	n, err := ch.f.WriteAt(data, off)
	if err != nil {
		if w.logger != nil {
			w.logger.Printf("WriteAt error for %s: %v", filepath.Base(path), err)
		}
		return
	}

	currentSize := off + int64(n)
	if currentSize < prevSize {
		currentSize = prevSize
	}

	w.mu.Lock()
	if w.closed.Load() || w.state.hashGen[hash] != gen {
		w.mu.Unlock()
		return
	}
	if currentSize > prevSize {
		w.totalSize.Add(currentSize - prevSize)
	}
	delete(w.state.missing, path)
	w.state.sizeCache[path] = sizeEntry{size: currentSize, updatedAt: time.Now()}
	w.mu.Unlock()

	if currentSize >= w.headSize && prevSize < w.headSize {
		if w.logger != nil {
			w.logger.Printf("COMPLETED %s", filepath.Base(path))
		}
	}
}

func (w *WarmStore) enforceQuota(needed int64) {
	if w.totalSize.Load()+needed <= w.quotaBytes {
		return
	}

	w.quotaMu.Lock()
	defer w.quotaMu.Unlock()

	if w.totalSize.Load()+needed <= w.quotaBytes {
		return
	}

	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return
	}
	type wFile struct {
		path    string
		size    int64
		modTime int64
	}
	var files []wFile
	var diskTotal int64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, warmupSuffix) && !strings.HasSuffix(name, tailSuffix) {
			continue
		}
		if info, err := e.Info(); err == nil {
			files = append(files, wFile{filepath.Join(w.dir, name), info.Size(), info.ModTime().UnixNano()})
			diskTotal += info.Size()
		}
	}

	w.totalSize.Store(diskTotal)
	if diskTotal+needed <= w.quotaBytes {
		return
	}

	sort.Slice(files, func(i, j int) bool { return files[i].modTime < files[j].modTime })

	var victims []wFile
	for _, fi := range files {
		if diskTotal+needed <= w.quotaBytes {
			break
		}
		victims = append(victims, fi)
		diskTotal -= fi.size
	}

	var toClose []*cachedHandle
	w.mu.Lock()
	for _, fi := range victims {
		if ch := w.closeHandleLocked(fi.path); ch != nil {
			toClose = append(toClose, ch)
		}
		delete(w.state.sizeCache, fi.path)
		delete(w.state.tailCoverage, fi.path)
		delete(w.state.missing, fi.path)
	}
	w.mu.Unlock()

	for _, ch := range toClose {
		ch.closed.Store(true)
		_ = ch.f.Close()
	}
	for _, fi := range victims {
		_ = os.Remove(fi.path)
		if strings.HasSuffix(fi.path, tailSuffix) {
			_ = os.Remove(tailProofPath(fi.path))
		}
	}

	w.totalSize.Store(diskTotal)
}
