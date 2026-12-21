package cache

import (
	"sync"
	"sync/atomic"
	"time"

	"strata/internal/policy"
	"strata/pkg/logging"

	"github.com/cespare/xxhash/v2"
)

// PathStats holds per-path L1 byte breakdown.
type PathStats struct {
	TotalBytes  int64
	ActiveBytes int64
	RewindBytes int64
	StaleBytes  int64
	Entries     int
}

type chunkKey struct {
	path string
	idx  int64
}

type edgePin struct {
	fileSize  int64
	edgeBytes int64
}

// raBuffer is a cached chunk for one path.
type raBuffer struct {
	Start, End   int64
	Data         []byte
	LastAccess   atomic.Int64
	preserveOnce bool
}

type ramShard struct {
	mu      sync.RWMutex
	buffers map[chunkKey]*raBuffer
	order   []chunkKey
}

// RAM is a 32-shard memory cache with multi-playhead protection and piece alignment.
type RAM struct {
	shards        [32]*ramShard
	shardMask     uint64
	used          atomic.Int64
	poolMu        sync.Mutex
	freeBufs      [][]byte
	freePoolBytes int64
	maxPoolBytes  int64
	evictMu       sync.Mutex
	evictRunning  bool
	evictPending  bool
	evictDone     chan struct{}
	corruptionGen atomic.Uint64
	evictedBytes  atomic.Int64
	evictedEvents atomic.Int64
	pieceLens     sync.Map // path -> int64 (raw piece length)
	playheads     sync.Map // path -> *atomic.Int64
	edgePins      sync.Map // path -> edgePin
	rewindMargin  atomic.Int64
	base          atomic.Int64
	budget        atomic.Int64
	logger        *logging.Logger
}

func calcMaxPoolBytes(base, budget int64) int64 {
	m := min(budget/4, int64(64<<20))
	if minPool := 2 * base; m < minPool {
		m = minPool
	}
	return m
}

// NewRAM creates an in-memory L1 cache instance.
func NewRAM(base, budget int64, logger *logging.Logger) *RAM {
	if base <= 0 {
		base = DefaultChunkSize
	}
	if budget <= 0 {
		budget = 256 * 1024 * 1024
	}
	if logger == nil {
		logger = logging.New("L1-CACHE")
	}

	r := &RAM{
		shardMask:    31,
		maxPoolBytes: calcMaxPoolBytes(base, budget),
		logger:       logger,
	}
	r.base.Store(base)
	r.budget.Store(budget)
	for i := range r.shards {
		r.shards[i] = &ramShard{buffers: make(map[chunkKey]*raBuffer)}
	}
	return r
}

// WaitEviction blocks until all background eviction goroutines finish.
func (r *RAM) WaitEviction() {
	if r == nil {
		return
	}
	for {
		r.evictMu.Lock()
		if !r.evictRunning {
			r.evictMu.Unlock()
			return
		}
		done := r.evictDone
		r.evictMu.Unlock()
		<-done
	}
}

// UpdateConfig reconfigures the base chunk size and budget.
func (r *RAM) UpdateConfig(base, budget int64) {
	if r == nil {
		return
	}
	if base <= 0 {
		base = DefaultChunkSize
	}
	if budget <= 0 {
		budget = 256 * 1024 * 1024
	}
	r.base.Store(base)
	r.budget.Store(budget)

	newMaxPoolBytes := calcMaxPoolBytes(base, budget)
	r.poolMu.Lock()
	prevMax := r.maxPoolBytes
	r.maxPoolBytes = newMaxPoolBytes
	for r.freePoolBytes > r.maxPoolBytes && len(r.freeBufs) > 0 {
		last := len(r.freeBufs) - 1
		b := r.freeBufs[last]
		r.freeBufs[last] = nil
		r.freeBufs = r.freeBufs[:last]
		r.freePoolBytes -= int64(cap(b))
	}
	r.poolMu.Unlock()

	if prevMax != newMaxPoolBytes && r.logger != nil {
		r.logger.Printf("[RaCache] Pool budget anchored: %dMB max (budget %dMB, base %dMB)",
			newMaxPoolBytes/1024/1024, budget/1024/1024, base/1024/1024)
	}

	if r.used.Load() > budget {
		r.scheduleGlobalEviction()
	}
}

// SetPieceLen stores the raw piece length for path.
func (r *RAM) SetPieceLen(path string, pl int64) {
	if r == nil {
		return
	}
	if pl <= 0 {
		r.pieceLens.Delete(path)
		return
	}
	r.pieceLens.Store(path, pl)
}

// DeletePieceLen forgets the piece length alignment for path.
func (r *RAM) DeletePieceLen(path string) {
	if r != nil {
		r.pieceLens.Delete(path)
	}
}

// ChunkSize returns the effective piece-aligned chunk size for path.
func (r *RAM) ChunkSize(path string) int64 {
	if r == nil {
		return DefaultChunkSize
	}
	base := r.base.Load()
	if base <= 0 {
		base = DefaultChunkSize
	}
	if v, ok := r.pieceLens.Load(path); ok {
		return policy.PieceAlignedChunkSize(base, v.(int64))
	}
	return base
}

func (r *RAM) effectiveChunkSize(path string) int64 {
	cs := r.ChunkSize(path)
	if cs <= 0 {
		cs = r.base.Load()
	}
	if cs <= 0 {
		cs = DefaultChunkSize
	}
	return cs
}

// BaseChunkSize returns the base unaligned chunk size.
func (r *RAM) BaseChunkSize() int64 {
	if r == nil {
		return DefaultChunkSize
	}
	return r.base.Load()
}

// Budget returns the current L1 RAM cache budget in bytes.
func (r *RAM) Budget() int64 {
	if r == nil {
		return 0
	}
	return r.budget.Load()
}

// ActiveChunkSize returns the chunk size of an active playhead or base.
func (r *RAM) ActiveChunkSize() int64 {
	if r == nil {
		return DefaultChunkSize
	}
	var activePath string
	r.playheads.Range(func(key, _ interface{}) bool {
		activePath = key.(string)
		return false
	})
	if activePath == "" {
		return r.base.Load()
	}
	return r.ChunkSize(activePath)
}

// PieceLenCount returns the number of paths with custom piece alignment.
func (r *RAM) PieceLenCount() int {
	if r == nil {
		return 0
	}
	n := 0
	r.pieceLens.Range(func(_, _ interface{}) bool {
		n++
		return true
	})
	return n
}

// RegisterPlayer registers a player path in the playheads map.
func (r *RAM) RegisterPlayer(path string) {
	if r != nil && path != "" {
		r.playheads.LoadOrStore(path, &atomic.Int64{})
	}
}

// SetPlayhead stores the active player offset for path.
func (r *RAM) SetPlayhead(path string, off int64) {
	if r == nil || path == "" {
		return
	}
	if v, ok := r.playheads.Load(path); ok {
		v.(*atomic.Int64).Store(off)
		return
	}
	actual, _ := r.playheads.LoadOrStore(path, &atomic.Int64{})
	actual.(*atomic.Int64).Store(off)
}

// DeletePlayhead forgets the playhead position and edge pin for path.
func (r *RAM) DeletePlayhead(path string) {
	if r != nil {
		r.playheads.Delete(path)
		r.edgePins.Delete(path)
	}
}

// PlayheadCount returns the number of active playheads.
func (r *RAM) PlayheadCount() int {
	if r == nil {
		return 0
	}
	n := 0
	r.playheads.Range(func(_, _ interface{}) bool {
		n++
		return true
	})
	return n
}

// SetEdgePin configures L1 head+tail edge protection for path.
func (r *RAM) SetEdgePin(path string, fileSize, edgeBytes int64) {
	if r == nil || path == "" {
		return
	}
	if fileSize <= 0 || edgeBytes <= 0 {
		r.edgePins.Delete(path)
		return
	}
	pin := edgePin{fileSize: fileSize, edgeBytes: edgeBytes}
	if v, ok := r.edgePins.Load(path); ok && v.(edgePin) == pin {
		return
	}
	r.edgePins.Store(path, pin)
}

// DeleteEdgePin removes L1 edge protection for path.
func (r *RAM) DeleteEdgePin(path string) {
	if r != nil && path != "" {
		r.edgePins.Delete(path)
	}
}

func (r *RAM) isBufferEdgePinned(path string, buf *raBuffer) bool {
	if r == nil || buf == nil || path == "" {
		return false
	}
	v, ok := r.edgePins.Load(path)
	if !ok {
		return false
	}
	pin := v.(edgePin)
	inHead := buf.Start < pin.edgeBytes
	inTail := pin.fileSize > pin.edgeBytes && buf.End >= pin.fileSize-pin.edgeBytes
	return inHead || inTail
}

// SetRewindMargin sets the rewind window protection margin.
func (r *RAM) SetRewindMargin(margin int64) {
	if r != nil {
		r.rewindMargin.Store(margin)
	}
}

func (r *RAM) shardIndex(key chunkKey) uint64 {
	h := xxhash.Sum64String(key.path)
	h ^= uint64(key.idx) * 0x9e3779b97f4a7c15
	h ^= h >> 33
	return h & r.shardMask
}

func (r *RAM) shardForKey(key chunkKey) *ramShard {
	return r.shards[r.shardIndex(key)]
}

func (r *RAM) rlockShards(mask uint32) {
	for i := 0; i < len(r.shards); i++ {
		if mask&(1<<uint(i)) != 0 {
			r.shards[i].mu.RLock()
		}
	}
}

func (r *RAM) runlockShards(mask uint32) {
	for i := len(r.shards) - 1; i >= 0; i-- {
		if mask&(1<<uint(i)) != 0 {
			r.shards[i].mu.RUnlock()
		}
	}
}

func (r *RAM) rangeShardMask(p string, startIdx, endIdx int64) uint32 {
	var mask uint32
	for idx := startIdx; idx <= endIdx; idx++ {
		mask |= uint32(1) << r.shardIndex(chunkKey{path: p, idx: idx})
		if mask == ^uint32(0) {
			break
		}
	}
	return mask
}

func (r *RAM) acquireBuffer(size, targetCap int64) []byte {
	base := r.base.Load()
	if base <= 0 {
		base = DefaultChunkSize
	}
	if targetCap <= 0 {
		targetCap = base
	}
	allocCap := max(size, targetCap)
	maxAllowedCap := max(allocCap, allocCap*5/4)

	r.poolMu.Lock()
	bestIdx := -1
	bestCap := int64(0)
	for i, b := range r.freeBufs {
		c := int64(cap(b))
		if c == allocCap {
			bestIdx = i
			bestCap = c
			break
		}
		if c >= size && c <= maxAllowedCap {
			if bestIdx == -1 || c < bestCap {
				bestIdx = i
				bestCap = c
			}
		}
	}
	if bestIdx >= 0 {
		b := r.freeBufs[bestIdx]
		last := len(r.freeBufs) - 1
		r.freeBufs[bestIdx] = r.freeBufs[last]
		r.freeBufs[last] = nil
		r.freeBufs = r.freeBufs[:last]
		r.freePoolBytes -= bestCap
		r.poolMu.Unlock()
		return b[:size]
	}
	r.poolMu.Unlock()

	return make([]byte, size, allocCap)
}

func (r *RAM) recycle(b []byte) {
	c := int64(cap(b))
	if c <= 0 {
		return
	}
	base := r.base.Load()
	if base <= 0 {
		base = DefaultChunkSize
	}
	minCap := max(int64(1), base/2)
	if c < minCap {
		return
	}

	r.poolMu.Lock()
	if r.freePoolBytes+c <= r.maxPoolBytes {
		r.freeBufs = append(r.freeBufs, b[:0])
		r.freePoolBytes += c
	}
	r.poolMu.Unlock()
}

// DrainPool drains all recyclable buffers from the pool.
func (r *RAM) DrainPool() int {
	if r == nil {
		return 0
	}
	r.poolMu.Lock()
	drained := len(r.freeBufs)
	clear(r.freeBufs)
	r.freeBufs = r.freeBufs[:0]
	r.freePoolBytes = 0
	r.poolMu.Unlock()
	return drained
}

// MaxCachedOffset returns the highest cached end byte for path.
func (r *RAM) MaxCachedOffset(p string) int64 {
	if r == nil {
		return 0
	}
	var maxEnd int64
	for _, s := range r.shards {
		s.mu.RLock()
		for key, b := range s.buffers {
			if key.path == p && b.End > maxEnd {
				maxEnd = b.End
			}
		}
		s.mu.RUnlock()
	}
	return maxEnd
}

func (r *RAM) chunkKey(path string, offset int64) chunkKey {
	cs := r.effectiveChunkSize(path)
	return chunkKey{path: path, idx: offset / cs}
}

// EvictPath drops all cached buffers and edge pins for the given path.
func (r *RAM) EvictPath(p string) int64 {
	if r == nil {
		return 0
	}
	r.edgePins.Delete(p)
	var totalEvicted int64
	for _, shard := range r.shards {
		shard.mu.Lock()
		var shardEvicted int64
		newOrder := shard.order[:0]
		for _, key := range shard.order {
			if key.path == p {
				if buf, ok := shard.buffers[key]; ok {
					sz := int64(len(buf.Data))
					shardEvicted += sz
					delete(shard.buffers, key)
					r.recycle(buf.Data)
				}
			} else {
				newOrder = append(newOrder, key)
			}
		}
		clear(shard.order[len(newOrder):])
		shard.order = newOrder
		if shardEvicted > 0 {
			r.used.Add(-shardEvicted)
			totalEvicted += shardEvicted
		}
		shard.mu.Unlock()
	}
	return totalEvicted
}

// CorruptionGen returns the eviction generation counter.
func (r *RAM) CorruptionGen() uint64 {
	if r == nil {
		return 0
	}
	return r.corruptionGen.Load()
}

// BumpCorruptionGen advances the corruption generation counter without scanning shards.
func (r *RAM) BumpCorruptionGen() {
	if r != nil {
		r.corruptionGen.Add(1)
	}
}

func (r *RAM) evictShardBuffers(shard *ramShard, targetPath string, startByte, endByte int64, evictedByPath map[string]int64) int64 {
	var totalEvicted int64
	newOrder := shard.order[:0]
	for _, key := range shard.order {
		if targetPath == "" || key.path == targetPath {
			if buf, ok := shard.buffers[key]; ok {
				if endByte < startByte || (buf.End >= startByte && buf.Start <= endByte) {
					sz := int64(len(buf.Data))
					totalEvicted += sz
					delete(shard.buffers, key)
					r.recycle(buf.Data)
					evictedByPath[key.path] += sz
					continue
				}
			}
		}
		newOrder = append(newOrder, key)
	}
	clear(shard.order[len(newOrder):])
	shard.order = newOrder
	return totalEvicted
}

// EvictPieceRange evicts cached buffers overlapping [startByte, endByte] for path.
// It increments corruptionGen at the start.
// If path is empty, it evicts across all paths.
// If endByte < startByte, it drops all buffers for path.
func (r *RAM) EvictPieceRange(path string, startByte, endByte int64) int64 {
	if r == nil {
		return 0
	}
	r.corruptionGen.Add(1)
	var totalEvicted int64
	evictedByPath := make(map[string]int64)
	for _, shard := range r.shards {
		shard.mu.Lock()
		shardEvicted := r.evictShardBuffers(shard, path, startByte, endByte, evictedByPath)
		if shardEvicted > 0 {
			r.used.Add(-shardEvicted)
			totalEvicted += shardEvicted
		}
		shard.mu.Unlock()
	}
	for ep, sz := range evictedByPath {
		r.reportEviction(ep, "corruption", sz)
	}
	return totalEvicted
}

// Covered reports whether [off, end] is fully covered by contiguous cached chunks.
func (r *RAM) Covered(p string, off, end int64) bool {
	if r == nil || off < 0 || end < off {
		return false
	}
	cs := r.effectiveChunkSize(p)
	startIdx := off / cs
	endIdx := end / cs

	if startIdx == endIdx {
		key := chunkKey{path: p, idx: startIdx}
		s := r.shardForKey(key)
		s.mu.RLock()
		b, ok := s.buffers[key]
		if !ok || off < b.Start || end > b.End {
			s.mu.RUnlock()
			return false
		}
		b.LastAccess.Store(time.Now().UnixNano())
		s.mu.RUnlock()
		return true
	}

	mask := r.rangeShardMask(p, startIdx, endIdx)
	r.rlockShards(mask)
	defer r.runlockShards(mask)

	var bufs []*raBuffer
	curr := off
	for curr <= end {
		k := chunkKey{path: p, idx: curr / cs}
		nb, ok := r.shardForKey(k).buffers[k]
		if !ok || curr < nb.Start || curr > nb.End {
			return false
		}
		bufs = append(bufs, nb)
		curr = nb.End + 1
	}
	now := time.Now().UnixNano()
	for _, buf := range bufs {
		buf.LastAccess.Store(now)
	}
	return true
}

// HasContiguous reports whether all bytes in [off, off+length) are present.
func (r *RAM) HasContiguous(p string, off, length int64) bool {
	if r == nil || length <= 0 || off < 0 {
		return false
	}
	cs := r.effectiveChunkSize(p)
	targetEnd := off + length - 1
	startIdx := off / cs
	endIdx := targetEnd / cs

	if startIdx == endIdx {
		key := chunkKey{path: p, idx: startIdx}
		s := r.shardForKey(key)
		s.mu.RLock()
		b, ok := s.buffers[key]
		covered := ok && off >= b.Start && targetEnd <= b.End
		s.mu.RUnlock()
		return covered
	}

	mask := r.rangeShardMask(p, startIdx, endIdx)
	r.rlockShards(mask)
	defer r.runlockShards(mask)

	curr := off
	for curr <= targetEnd {
		k := chunkKey{path: p, idx: curr / cs}
		b, ok := r.shardForKey(k).buffers[k]
		if !ok || curr < b.Start || curr > b.End {
			return false
		}
		curr = b.End + 1
	}
	return true
}

// Exists reports whether any buffer is cached for the chunk holding off.
func (r *RAM) Exists(p string, off int64) bool {
	if r == nil || off < 0 {
		return false
	}
	key := r.chunkKey(p, off)
	s := r.shardForKey(key)
	s.mu.RLock()
	_, found := s.buffers[key]
	s.mu.RUnlock()
	return found
}

// CopyTo copies [off, end] into dest. Returns len(dest) or 0 (strictly all-or-nothing).
func (r *RAM) CopyTo(p string, off, end int64, dest []byte) int {
	if r == nil || off < 0 || end < off {
		return 0
	}
	cs := r.effectiveChunkSize(p)
	startIdx := off / cs
	endIdx := end / cs

	if startIdx == endIdx {
		key := chunkKey{path: p, idx: startIdx}
		s := r.shardForKey(key)
		s.mu.RLock()
		b, ok := s.buffers[key]
		if !ok || off < b.Start || end > b.End {
			s.mu.RUnlock()
			return 0
		}
		b.LastAccess.Store(time.Now().UnixNano())
		n := copy(dest, b.Data[off-b.Start:end-b.Start+1])
		s.mu.RUnlock()
		return n
	}

	mask := r.rangeShardMask(p, startIdx, endIdx)
	r.rlockShards(mask)
	defer r.runlockShards(mask)

	// First pass: verify coverage of the entire [off, end] without modifying dest
	curr := off
	for curr <= end {
		k := chunkKey{path: p, idx: curr / cs}
		nb, ok := r.shardForKey(k).buffers[k]
		if !ok || curr < nb.Start || curr > nb.End {
			return 0
		}
		curr = nb.End + 1
	}

	// Second pass: copy into dest and update LastAccess
	now := time.Now().UnixNano()
	curr = off
	n := 0
	for curr <= end {
		k := chunkKey{path: p, idx: curr / cs}
		nb := r.shardForKey(k).buffers[k]
		nb.LastAccess.Store(now)
		chunkEnd := min(end, nb.End)
		copied := copy(dest[n:], nb.Data[curr-nb.Start:chunkEnd-nb.Start+1])
		n += copied
		curr = chunkEnd + 1
	}
	return n
}

// CopyContiguous copies whatever cached bytes begin at off into dest.
func (r *RAM) CopyContiguous(p string, off int64, dest []byte) int {
	if r == nil || len(dest) == 0 || off < 0 {
		return 0
	}
	k := r.chunkKey(p, off)
	s := r.shardForKey(k)
	s.mu.RLock()
	if b, ok := s.buffers[k]; ok {
		if n := copyFromBuffer(b, off, dest); n > 0 {
			s.mu.RUnlock()
			return n
		}
	}
	s.mu.RUnlock()

	for _, sh := range r.shards {
		sh.mu.RLock()
		var best *raBuffer
		for key, b := range sh.buffers {
			if key.path == p && off >= b.Start && off <= b.End {
				if best == nil || b.Start > best.Start {
					best = b
				}
			}
		}
		if best != nil {
			if n := copyFromBuffer(best, off, dest); n > 0 {
				sh.mu.RUnlock()
				return n
			}
		}
		sh.mu.RUnlock()
	}
	return 0
}

func copyFromBuffer(b *raBuffer, off int64, dest []byte) int {
	if off < b.Start || off > b.End {
		return 0
	}
	b.LastAccess.Store(time.Now().UnixNano())
	avail := min(b.End-off+1, int64(len(dest)))
	return copy(dest, b.Data[off-b.Start:off-b.Start+avail])
}

func (r *RAM) removeOrder(shard *ramShard, key chunkKey) {
	for i, k := range shard.order {
		if k == key {
			copy(shard.order[i:], shard.order[i+1:])
			shard.order[len(shard.order)-1] = chunkKey{}
			shard.order = shard.order[:len(shard.order)-1]
			return
		}
	}
}

func (r *RAM) insertChunk(p string, start, end int64, seg []byte, chunkSize int64, checkGen bool, expectedGen uint64) {
	if chunkSize <= 0 {
		chunkSize = r.effectiveChunkSize(p)
	}
	key := chunkKey{path: p, idx: start / chunkSize}
	shard := r.shardForKey(key)
	shard.mu.Lock()

	if checkGen && r.corruptionGen.Load() != expectedGen {
		shard.mu.Unlock()
		return
	}

	globalLimit := r.budget.Load()

	if old, ok := shard.buffers[key]; ok {
		if old.Start <= start && old.End >= end {
			old.LastAccess.Store(time.Now().UnixNano())
			shard.mu.Unlock()
			return
		}

		if old.Start <= start && end > old.End && start <= old.End+1 {
			mergedLen := end - old.Start + 1
			var mergedData []byte
			if int64(cap(old.Data)) >= mergedLen {
				mergedData = old.Data[:mergedLen]
				copy(mergedData[start-old.Start:], seg)
			} else {
				mergedData = r.acquireBuffer(mergedLen, chunkSize)
				copy(mergedData, old.Data)
				copy(mergedData[start-old.Start:], seg)
				r.recycle(old.Data)
			}

			delta := mergedLen - int64(len(old.Data))
			newUsed := r.used.Add(delta)

			r.removeOrder(shard, key)
			shard.order = append(shard.order, key)
			buf := &raBuffer{
				Start: old.Start,
				End:   end,
				Data:  mergedData,
			}
			buf.LastAccess.Store(time.Now().UnixNano())
			shard.buffers[key] = buf

			_, evicted, needGlobal := r.evictShardBudget(shard, newUsed, globalLimit, key)
			shard.mu.Unlock()

			if needGlobal {
				r.scheduleGlobalEviction()
			}
			for ep, sz := range evicted {
				r.reportEviction(ep, "budget", sz)
			}
			return
		}

		r.used.Add(-int64(len(old.Data)))
		r.recycle(old.Data)
		r.removeOrder(shard, key)
	}

	bufData := r.acquireBuffer(int64(len(seg)), chunkSize)
	copy(bufData, seg)

	shard.order = append(shard.order, key)
	newUsed := r.used.Add(int64(len(bufData)))
	buf := &raBuffer{
		Start: start,
		End:   end,
		Data:  bufData,
	}
	buf.LastAccess.Store(time.Now().UnixNano())
	shard.buffers[key] = buf

	_, evicted, needGlobal := r.evictShardBudget(shard, newUsed, globalLimit, key)
	shard.mu.Unlock()

	if needGlobal {
		r.scheduleGlobalEviction()
	}
	for ep, sz := range evicted {
		r.reportEviction(ep, "budget", sz)
	}
}

func (r *RAM) put(p string, start, end int64, d []byte, checkGen bool, expectedGen uint64) {
	if r == nil || len(d) == 0 || end < start {
		return
	}
	chunkSize := r.effectiveChunkSize(p)

	realEnd := start + int64(len(d)) - 1
	if end != realEnd {
		end = realEnd
	}

	curr, offset := start, 0
	for curr <= end && offset < len(d) {
		next := ((curr / chunkSize) + 1) * chunkSize
		segEnd := min(next-1, end)
		segLen := int(segEnd - curr + 1)
		if offset+segLen > len(d) {
			segLen = len(d) - offset
			segEnd = curr + int64(segLen) - 1
		}
		r.insertChunk(p, curr, segEnd, d[offset:offset+segLen], chunkSize, checkGen, expectedGen)
		curr = segEnd + 1
		offset += segLen
	}
}

// Put writes data into the RAM cache, segmenting across chunk boundaries.
func (r *RAM) Put(p string, start, end int64, d []byte) {
	r.put(p, start, end, d, false, 0)
}

// PutChecked writes data into the RAM cache only if corruptionGen still matches expectedGen
// under each shard lock, eliminating TOCTOU races with EvictPieceRange.
func (r *RAM) PutChecked(p string, start, end int64, d []byte, expectedGen uint64) {
	if r == nil || r.corruptionGen.Load() != expectedGen {
		return
	}
	r.put(p, start, end, d, true, expectedGen)
}

// Used returns total bytes currently held in RAM cache.
func (r *RAM) Used() int64 {
	if r == nil {
		return 0
	}
	return r.used.Load()
}

// StatsSnapshot collects global L1 stats and, when includePerPath is true, per-path stats in a single pass over the 32 shards.
func (r *RAM) StatsSnapshot(includePerPath bool) (totalBytes, activeBytes int64, entries int, byPath map[string]PathStats) {
	if r == nil {
		return 0, 0, 0, nil
	}

	var playheads map[string]int64
	r.playheads.Range(func(key, val any) bool {
		if playheads == nil {
			playheads = make(map[string]int64)
		}
		playheads[key.(string)] = val.(*atomic.Int64).Load()
		return true
	})

	if includePerPath {
		byPath = make(map[string]PathStats, len(playheads))
	}

	totalBytes = r.used.Load()
	now := time.Now().UnixNano()
	staleNs := staleThreshold.Nanoseconds()
	activeStaleNs := activeStaleThreshold.Nanoseconds()
	var margin int64
	if includePerPath {
		margin = r.rewindMargin.Load()
	}

	for _, shard := range r.shards {
		shard.mu.RLock()
		entries += len(shard.buffers)
		for key, buf := range shard.buffers {
			sz := int64(len(buf.Data))
			age := now - buf.LastAccess.Load()
			ph, hasPlayhead := playheads[key.path]

			thresholdNs := staleNs
			if hasPlayhead {
				thresholdNs = activeStaleNs
			}
			if age < thresholdNs {
				activeBytes += sz
			}

			if includePerPath {
				st := byPath[key.path]
				st.TotalBytes += sz
				st.Entries++
				if hasPlayhead {
					if buf.End >= ph {
						st.ActiveBytes += sz
					} else if margin > 0 && buf.End >= max(int64(0), ph-margin) {
						st.RewindBytes += sz
					} else {
						st.StaleBytes += sz
					}
				} else {
					if age < staleNs {
						st.ActiveBytes += sz
					} else {
						st.StaleBytes += sz
					}
				}
				byPath[key.path] = st
			}
		}
		shard.mu.RUnlock()
	}

	return totalBytes, activeBytes, entries, byPath
}

// Stats returns total bytes, active bytes, and entry counts.
func (r *RAM) Stats() (totalBytes, activeBytes int64, entries int) {
	totalBytes, activeBytes, entries, _ = r.StatsSnapshot(false)
	return totalBytes, activeBytes, entries
}

// StatsByPath returns per-path L1 byte breakdown (Active / Rewind / Stale).
func (r *RAM) StatsByPath() map[string]PathStats {
	_, _, _, byPath := r.StatsSnapshot(true)
	return byPath
}

// EvictionStats returns total evicted bytes and eviction events count.
func (r *RAM) EvictionStats() (bytes, events int64) {
	if r == nil {
		return 0, 0
	}
	return r.evictedBytes.Load(), r.evictedEvents.Load()
}
