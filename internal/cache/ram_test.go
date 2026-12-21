package cache

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRAM_Put_CopyTo_CopyContiguous(t *testing.T) {
	// Base chunk = 1024 bytes, budget = 4096 bytes
	r := NewRAM(1024, 4096, nil)

	data := make([]byte, 2000)
	for i := range data {
		data[i] = byte(i % 251)
	}

	// Write across chunk boundary [500, 2499]
	r.Put("stream1", 500, 2499, data)

	// CopyTo strictly all-or-nothing
	dest := make([]byte, 2000)
	n := r.CopyTo("stream1", 500, 2499, dest)
	if n != 2000 || !bytes.Equal(dest, data) {
		t.Fatalf("CopyTo full range mismatch: n=%d", n)
	}

	// Partial cached range request (2400 to 2600): [2500, 2600] is uncached -> must return 0
	destPartial := make([]byte, 201)
	if nPartial := r.CopyTo("stream1", 2400, 2600, destPartial); nPartial != 0 {
		t.Fatalf("CopyTo partial range must return 0, got %d", nPartial)
	}

	// CopyContiguous returns whatever bytes are contiguous starting from 500
	destContig := make([]byte, 200)
	if nContig := r.CopyContiguous("stream1", 500, destContig); nContig <= 0 {
		t.Fatalf("CopyContiguous expected >0, got %d", nContig)
	} else if !bytes.Equal(destContig[:nContig], data[:nContig]) {
		t.Fatalf("CopyContiguous data mismatch")
	}
}

func TestRAM_PieceAlignedChunkSize(t *testing.T) {
	r := NewRAM(16*1024*1024, 64*1024*1024, nil)
	path := "video.mkv"

	if cs := r.ChunkSize(path); cs != 16*1024*1024 {
		t.Fatalf("expected default ChunkSize %d, got %d", 16*1024*1024, cs)
	}

	// Set piece length 3MB: 16MB / 3MB = 5 * 3MB = 15MB
	r.SetPieceLen(path, 3*1024*1024)
	if cs := r.ChunkSize(path); cs != 15*1024*1024 {
		t.Fatalf("expected piece-aligned ChunkSize 15MB, got %d", cs)
	}
	if count := r.PieceLenCount(); count != 1 {
		t.Fatalf("expected PieceLenCount 1, got %d", count)
	}

	r.DeletePieceLen(path)
	if cs := r.ChunkSize(path); cs != 16*1024*1024 {
		t.Fatalf("expected base ChunkSize after deletion, got %d", cs)
	}
}

func TestRAM_RewindWindowProtection(t *testing.T) {
	// Base chunk = 1000, budget = 3000
	r := NewRAM(1000, 3000, nil)
	path := "protected_stream"

	r.RegisterPlayer(path)
	r.SetPlayhead(path, 1500)
	r.SetRewindMargin(500) // protected window: [1000, 4000]

	// Insert chunk inside protected window [1000, 1999]
	buf1 := make([]byte, 1000)
	r.Put(path, 1000, 1999, buf1)

	// Insert chunk outside protected window [0, 499]
	buf2 := make([]byte, 500)
	r.Put(path, 0, 499, buf2)

	// Register other_stream as player so its chunks are protected, forcing eviction of unprotected [0, 499]
	r.RegisterPlayer("other_stream")
	r.SetPlayhead("other_stream", 0)

	// Now insert enough on another path to blow past budget and force eviction
	otherBuf := make([]byte, 2500)
	r.Put("other_stream", 0, 2499, otherBuf)

	// Wait for background eviction to finish
	r.WaitEviction()

	// Protected chunk [1000, 1999] must still exist
	if !r.Exists(path, 1000) {
		t.Fatalf("protected chunk [1000, 1999] was unexpectedly evicted")
	}

	// Unprotected chunk [0, 499] should be evicted
	if r.Exists(path, 0) {
		t.Fatalf("unprotected chunk [0, 499] was not evicted")
	}

	bytesEvicted, eventsEvicted := r.EvictionStats()
	if bytesEvicted <= 0 || eventsEvicted <= 0 {
		t.Fatalf("expected eviction stats > 0, got bytes=%d events=%d", bytesEvicted, eventsEvicted)
	}
}

func TestRAM_EvictPieceRange(t *testing.T) {
	r := NewRAM(1000, 10000, nil)

	gen0 := r.CorruptionGen()

	r.Put("p1", 0, 999, make([]byte, 1000))
	r.Put("p1", 1000, 1999, make([]byte, 1000))
	r.Put("p2", 0, 999, make([]byte, 1000))

	// Evict range overlapping [500, 1500] for p1 -> evicts both chunks of p1
	evicted := r.EvictPieceRange("p1", 500, 1500)
	if evicted != 2000 {
		t.Fatalf("expected 2000 evicted bytes, got %d", evicted)
	}
	if r.CorruptionGen() != gen0+1 {
		t.Fatalf("corruptionGen not incremented")
	}
	if r.Exists("p1", 0) || r.Exists("p1", 1000) {
		t.Fatalf("p1 chunks still exist")
	}
	if !r.Exists("p2", 0) {
		t.Fatalf("p2 chunk should not be evicted")
	}

	// Evict with path == "" evicts across all shards
	evictedAll := r.EvictPieceRange("", 0, 5000)
	if evictedAll != 1000 {
		t.Fatalf("expected 1000 bytes evicted for all shards, got %d", evictedAll)
	}
	if r.CorruptionGen() != gen0+2 {
		t.Fatalf("corruptionGen not incremented for global eviction")
	}
	if r.Exists("p2", 0) {
		t.Fatalf("p2 chunk was not evicted")
	}
}

func TestStore_RAMOnly(t *testing.T) {
	ram := NewRAM(1024, 4096, nil)
	s := NewStore(ram, nil)

	if s.RAM() == nil {
		t.Fatalf("expected non-nil RAM")
	}
	if s.Warm() != nil {
		t.Fatalf("expected nil WarmStore")
	}

	data := []byte("hello strata cache world")
	s.WriteThrough("path1", "", 0, 0, data, int64(len(data)), false, false)

	dest := make([]byte, len(data))
	n, src, err := s.ReadAt("path1", "", 0, dest, 0, int64(len(data)), false)
	if err != nil || n != len(data) || src != SourceRAM {
		t.Fatalf("ReadAt RAM hit failed: n=%d src=%s err=%v", n, src, err)
	}
	if !bytes.Equal(dest, data) {
		t.Fatalf("ReadAt data mismatch")
	}

	// Uncached read -> miss
	missDest := make([]byte, 10)
	nMiss, srcMiss, errMiss := s.ReadAt("path1", "", 0, missDest, 1000, 2000, false)
	if nMiss != 0 || srcMiss != SourceNone || errMiss != ErrCacheMiss {
		t.Fatalf("expected cache miss, got n=%d src=%s err=%v", nMiss, srcMiss, errMiss)
	}
}

func TestRAM_PathWithColon(t *testing.T) {
	r := NewRAM(1024, 1024*1024, nil)

	p1 := "Movie: Part 1.mkv"
	p2 := "Movie: Part 1.mkv:extra"
	p3 := "dir/a"
	p4 := "dir/a:1"

	d1 := []byte("content for p1")
	d2 := []byte("content for p2 extra")
	d3 := []byte("content for p3 dir a")
	d4 := []byte("content for p4 dir a:1")

	r.Put(p1, 0, int64(len(d1)-1), d1)
	r.Put(p2, 0, int64(len(d2)-1), d2)
	r.Put(p3, 0, int64(len(d3)-1), d3)
	r.Put(p4, 0, int64(len(d4)-1), d4)

	// CopyTo
	dst1 := make([]byte, len(d1))
	if n := r.CopyTo(p1, 0, int64(len(d1)-1), dst1); n != len(d1) || !bytes.Equal(dst1, d1) {
		t.Fatalf("CopyTo p1 failed: n=%d got=%s", n, dst1)
	}
	dst2 := make([]byte, len(d2))
	if n := r.CopyTo(p2, 0, int64(len(d2)-1), dst2); n != len(d2) || !bytes.Equal(dst2, d2) {
		t.Fatalf("CopyTo p2 failed: n=%d got=%s", n, dst2)
	}

	// CopyContiguous
	dst3 := make([]byte, len(d3))
	if n := r.CopyContiguous(p3, 0, dst3); n != len(d3) || !bytes.Equal(dst3, d3) {
		t.Fatalf("CopyContiguous p3 failed: n=%d", n)
	}
	dst4 := make([]byte, len(d4))
	if n := r.CopyContiguous(p4, 0, dst4); n != len(d4) || !bytes.Equal(dst4, d4) {
		t.Fatalf("CopyContiguous p4 failed: n=%d", n)
	}

	// MaxCachedOffset
	if max1 := r.MaxCachedOffset(p1); max1 != int64(len(d1)-1) {
		t.Fatalf("MaxCachedOffset p1 expected %d, got %d", len(d1)-1, max1)
	}
	if max2 := r.MaxCachedOffset(p2); max2 != int64(len(d2)-1) {
		t.Fatalf("MaxCachedOffset p2 expected %d, got %d", len(d2)-1, max2)
	}

	// EvictPath p1 should not affect p2
	r.EvictPath(p1)
	if r.Exists(p1, 0) {
		t.Fatalf("p1 should be evicted")
	}
	if !r.Exists(p2, 0) {
		t.Fatalf("p2 should NOT be evicted when evicting p1")
	}
	if n := r.CopyTo(p2, 0, int64(len(d2)-1), dst2); n != len(d2) || !bytes.Equal(dst2, d2) {
		t.Fatalf("CopyTo p2 failed after p1 evicted")
	}

	// EvictPieceRange p3 should not affect p4
	r.EvictPieceRange(p3, 0, int64(len(d3)-1))
	if r.Exists(p3, 0) {
		t.Fatalf("p3 should be evicted")
	}
	if !r.Exists(p4, 0) {
		t.Fatalf("p4 should NOT be evicted when evicting p3 piece range")
	}
	if n := r.CopyContiguous(p4, 0, dst4); n != len(d4) || !bytes.Equal(dst4, d4) {
		t.Fatalf("CopyContiguous p4 failed after p3 evicted")
	}
}

func TestRAM_EvictPieceRange_FullPathReportsCorruption(t *testing.T) {
	r := NewRAM(1024, 1024*1024, nil)
	path := "video_corrupt.mkv"
	data := make([]byte, 2048)
	r.Put(path, 0, 2047, data)

	gen0 := r.CorruptionGen()
	bytes0, events0 := r.EvictionStats()

	evicted := r.EvictPieceRange(path, 0, -1)
	if evicted != 2048 {
		t.Fatalf("expected 2048 evicted bytes, got %d", evicted)
	}

	if r.Exists(path, 0) || r.Exists(path, 1024) {
		t.Fatalf("path should be completely evicted")
	}
	if r.Used() != 0 {
		t.Fatalf("expected used 0, got %d", r.Used())
	}

	if gen := r.CorruptionGen(); gen != gen0+1 {
		t.Fatalf("expected CorruptionGen %d, got %d", gen0+1, gen)
	}

	bytesAfter, eventsAfter := r.EvictionStats()
	if bytesAfter <= bytes0 || eventsAfter <= events0 {
		t.Fatalf("expected EvictionStats increase, got bytes=%d->%d events=%d->%d",
			bytes0, bytesAfter, events0, eventsAfter)
	}
}

func TestRAM_ConcurrentPutReadEvictWait(t *testing.T) {
	// Base chunk = 512, budget = 2048 (small budget to easily trigger eviction)
	r := NewRAM(512, 2048, nil)

	paths := []string{"stream_0", "stream_1", "stream_2", "stream_3"}
	for _, p := range paths {
		r.RegisterPlayer(p)
	}

	var wg sync.WaitGroup
	const iterations = 100

	// 1. Put workers (putting data exceeding budget)
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			data := make([]byte, 1024)
			for i := range data {
				data[i] = byte(i)
			}
			for i := 0; i < iterations; i++ {
				p := paths[(workerID+i)%len(paths)]
				offset := int64((i % 4) * 512)
				r.Put(p, offset, offset+int64(len(data))-1, data)
			}
		}(w)
	}

	// 2. CopyTo & CopyContiguous & Covered workers
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			dest := make([]byte, 512)
			for i := 0; i < iterations; i++ {
				p := paths[(workerID+i)%len(paths)]
				offset := int64((i % 4) * 512)
				_ = r.CopyTo(p, offset, offset+511, dest)
				_ = r.CopyContiguous(p, offset, dest)
				_ = r.Covered(p, offset, offset+256)
			}
		}(w)
	}

	// 3. SetPlayhead worker
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			p := paths[i%len(paths)]
			r.SetPlayhead(p, int64(i*256))
		}
	}()

	// 4. EvictPieceRange & EvictPath worker
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			p := paths[i%len(paths)]
			if i%2 == 0 {
				r.EvictPieceRange(p, 0, 512)
			} else {
				r.EvictPath(p)
			}
		}
	}()

	// 5. Stats & DrainPool & WaitEviction worker
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_, _, _ = r.Stats()
			_ = r.DrainPool()
			r.WaitEviction()
		}
	}()

	wg.Wait()

	// Drain any in-flight background eviction
	r.WaitEviction()

	// Final eviction of all paths
	for _, p := range paths {
		r.EvictPath(p)
	}
	r.WaitEviction()

	if used := r.Used(); used != 0 {
		t.Fatalf("expected Used() == 0 after evicting all paths, got %d", used)
	}
}

func TestStore_UpdateConfigShrinkEvictsExcess(t *testing.T) {
	const chunkSize = int64(1 << 20) // 1 MiB
	ram := NewRAM(chunkSize, 8*chunkSize, nil)
	store := NewStore(ram, nil)
	store.SetRewindProtectionPct(15)
	defer store.Close()

	const path = "/movies/live_budget.mkv"
	ram.RegisterPlayer(path)
	ram.SetPlayhead(path, 0)

	data := make([]byte, chunkSize)
	for i := int64(0); i < 6; i++ {
		start := i * chunkSize
		ram.Put(path, start, start+chunkSize-1, data)
	}
	if used := ram.Used(); used != 6*chunkSize {
		t.Fatalf("expected 6 MiB used before shrink, got %d", used)
	}

	// Shrink budget to 3 MiB: excess chunks furthest from playhead must be evicted immediately.
	store.UpdateConfig(chunkSize, 3*chunkSize)
	ram.WaitEviction()

	if got := ram.Budget(); got != 3*chunkSize {
		t.Fatalf("expected budget == 3 MiB, got %d", got)
	}
	if used := ram.Used(); used > 3*chunkSize {
		t.Fatalf("expected used <= 3 MiB after shrink, got %d", used)
	}
	if !ram.Covered(path, 0, chunkSize-1) {
		t.Fatalf("expected chunk at playhead (0) to remain cached")
	}

	// Expand budget back up.
	store.UpdateConfig(chunkSize, 10*chunkSize)
	if got := ram.Budget(); got != 10*chunkSize {
		t.Fatalf("expected budget == 10 MiB, got %d", got)
	}
}

func TestRAM_PerChunkShardingAndConcurrentCopyTo(t *testing.T) {
	const chunk = int64(1024)
	r := NewRAM(chunk, 1024*1024, nil)
	const path = "/movies/sharded.mkv"

	// Verify consecutive chunks of the same path distribute across multiple shards.
	shardSet := make(map[uint64]struct{})
	for idx := int64(0); idx < 64; idx++ {
		shardSet[r.shardIndex(chunkKey{path: path, idx: idx})] = struct{}{}
	}
	if len(shardSet) < 8 {
		t.Fatalf("expected consecutive chunks to spread across many shards, got %d", len(shardSet))
	}

	// Write 8 consecutive chunks and verify multi-chunk Covered / HasContiguous / CopyTo.
	payload := make([]byte, 8*chunk)
	for i := range payload {
		payload[i] = byte((i*13 + 7) % 251)
	}
	r.Put(path, 0, int64(len(payload))-1, payload)

	if !r.Covered(path, 500, 7*chunk+500) {
		t.Fatalf("expected multi-chunk range to be Covered")
	}
	if !r.HasContiguous(path, 500, 7*chunk) {
		t.Fatalf("expected multi-chunk range to satisfy HasContiguous")
	}
	dest := make([]byte, 7*chunk)
	if n := r.CopyTo(path, 500, 500+7*chunk-1, dest); n != len(dest) || !bytes.Equal(dest, payload[500:500+7*chunk]) {
		t.Fatalf("multi-chunk CopyTo mismatch: n=%d", n)
	}

	// Evict a single middle chunk and ensure multi-chunk reads fail cleanly.
	r.EvictPieceRange(path, 3*chunk, 3*chunk+100)
	if r.Covered(path, 0, 7*chunk) {
		t.Fatalf("Covered must be false when middle chunk is missing")
	}
	if r.HasContiguous(path, 0, 7*chunk) {
		t.Fatalf("HasContiguous must be false when middle chunk is missing")
	}
	if n := r.CopyTo(path, 0, 7*chunk-1, dest); n != 0 {
		t.Fatalf("CopyTo must be all-or-nothing when middle chunk is missing, got %d", n)
	}

	// Concurrent Put + CopyTo across different chunks of the same file.
	const concPath = "/movies/concurrent_chunks.mkv"
	const numChunks = 32
	chunkPayloads := make([][]byte, numChunks)
	for i := 0; i < numChunks; i++ {
		b := make([]byte, chunk)
		for j := range b {
			b[j] = byte((i*31 + j) % 251)
		}
		chunkPayloads[i] = b
		r.Put(concPath, int64(i)*chunk, int64(i+1)*chunk-1, b)
	}

	var wg sync.WaitGroup
	errs := make(chan string, 32)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 100; iter++ {
				cIdx := (id*7 + iter) % numChunks
				start := int64(cIdx) * chunk
				r.Put(concPath, start, start+chunk-1, chunkPayloads[cIdx])
			}
		}(w)
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 2*chunk)
			for iter := 0; iter < 100; iter++ {
				cIdx := (id*5 + iter) % (numChunks - 2)
				start := int64(cIdx)*chunk + 100
				end := start + 2*chunk - 1
				if n := r.CopyTo(concPath, start, end, buf); n != len(buf) {
					errs <- fmt.Sprintf("CopyTo(%d..%d) returned %d", start, end, n)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
}

func TestRAM_ProgressiveSubstepPutInPlace(t *testing.T) {
	const base = int64(4 << 20)
	r := NewRAM(base, 32<<20, nil)
	const path = "/movies/progressive.mkv"

	steps := [][2]int64{
		{0, 512<<10 - 1},
		{512 << 10, 1<<20 - 1},
		{1 << 20, 2<<20 - 1},
		{2 << 20, 4<<20 - 1},
	}

	full := make([]byte, base)
	for i := range full {
		full[i] = byte((i*17 + 3) % 251)
	}

	for _, st := range steps {
		r.Put(path, st[0], st[1], full[st[0]:st[1]+1])
		wantUsed := st[1] + 1
		if got := r.Used(); got != wantUsed {
			t.Fatalf("after step [%d..%d]: Used() = %d, want %d", st[0], st[1], got, wantUsed)
		}
		if !r.Covered(path, 0, st[1]) {
			t.Fatalf("expected [0..%d] to be Covered", st[1])
		}
	}

	_, _, entries := r.Stats()
	if entries != 1 {
		t.Fatalf("expected 1 merged chunk entry, got %d", entries)
	}

	got := make([]byte, base)
	if n := r.CopyTo(path, 0, base-1, got); n != int(base) || !bytes.Equal(got, full) {
		t.Fatalf("progressive Put data mismatch: n=%d", n)
	}
}

func TestRAM_DynamicChunkSizeAndPoolRecycle(t *testing.T) {
	r := NewRAM(16<<20, 128<<20, nil)
	const path = "/movies/piece_align.mkv"

	r.SetPieceLen(path, 3<<20)
	if got := r.ChunkSize(path); got != 15<<20 {
		t.Fatalf("expected 15 MiB chunk size for 16 MiB base and 3 MiB pieceLen, got %d", got)
	}

	// UpdateConfig with new base=8 MiB must dynamically recalculate ChunkSize from raw pieceLen.
	r.UpdateConfig(8<<20, 128<<20)
	if got := r.ChunkSize(path); got != 6<<20 {
		t.Fatalf("expected recalculated 6 MiB chunk size for 8 MiB base and 3 MiB pieceLen, got %d", got)
	}

	// Pool recycling across < base, == base, > base, and rejecting < base/2.
	rp := NewRAM(1024, 64*1024, nil)
	rp.recycle(make([]byte, 256))  // < base/2 (512): rejected
	rp.recycle(make([]byte, 768))  // < base, >= base/2: accepted
	rp.recycle(make([]byte, 1024)) // == base: accepted
	rp.recycle(make([]byte, 2048)) // > base: accepted

	bSmall := rp.acquireBuffer(700, 768)
	if cap(bSmall) != 768 {
		t.Fatalf("expected recycled 768-cap buffer, got cap=%d", cap(bSmall))
	}
	bExact := rp.acquireBuffer(1024, 1024)
	if cap(bExact) != 1024 {
		t.Fatalf("expected recycled 1024-cap buffer, got cap=%d", cap(bExact))
	}
	bLarge := rp.acquireBuffer(1500, 2048)
	if cap(bLarge) != 2048 {
		t.Fatalf("expected recycled 2048-cap buffer, got cap=%d", cap(bLarge))
	}
	if left := rp.DrainPool(); left != 0 {
		t.Fatalf("expected 0 buffers remaining in pool, got %d", left)
	}

	// UpdateConfig shrink trims excess free pool bytes.
	for i := 0; i < 10; i++ {
		rp.recycle(make([]byte, 1024))
	}
	rp.UpdateConfig(1024, 8192) // maxPoolBytes = max(8192/4, 2*1024) = 2048
	if drained := rp.DrainPool(); drained > 2 {
		t.Fatalf("expected pool trimmed to <=2 buffers (2048 bytes), drained %d", drained)
	}
}

func TestRAM_EdgePinProtectionAndDeletePlayhead(t *testing.T) {
	const (
		chunk    = int64(16 << 20) // 16 MiB
		fileSize = 10 * chunk      // 160 MiB
		budget   = 4 * chunk       // 64 MiB
		path     = "/movies/edge_pin.mkv"
	)

	r := NewRAM(chunk, budget, nil)
	r.RegisterPlayer(path)
	r.SetRewindMargin(chunk)
	r.SetEdgePin(path, fileSize, chunk) // Protect 16 MiB head and 16 MiB tail

	chunkData := make([]byte, chunk)
	// Put head [0..16MB), two middle chunks, and tail [144MB..160MB).
	r.Put(path, 0, chunk-1, chunkData)
	r.Put(path, 2*chunk, 3*chunk-1, chunkData)
	r.Put(path, 4*chunk, 5*chunk-1, chunkData)
	r.Put(path, 9*chunk, 10*chunk-1, chunkData)

	// Advance playhead into the middle and add a 5th chunk (80 MiB > 64 MiB budget).
	r.SetPlayhead(path, 6*chunk)
	r.Put(path, 6*chunk, 7*chunk-1, chunkData)
	r.WaitEviction()

	if !r.Exists(path, 0) {
		t.Fatalf("head edge-pinned chunk must stay protected when playhead is in middle")
	}
	if !r.Exists(path, 9*chunk) {
		t.Fatalf("tail edge-pinned chunk must stay protected when playhead is in middle")
	}
	if !r.Exists(path, 6*chunk) {
		t.Fatalf("playhead chunk must stay protected")
	}
	if r.Exists(path, 2*chunk) {
		t.Fatalf("unprotected middle chunk should be evicted before edge-pinned head/tail")
	}

	// Hard over-budget: keep a non-pinned middle chunk + head + tail + playhead, shrink budget to 2*chunk.
	// Non-pinned chunk must be evicted before edge-pinned head/tail; if still over budget, edge-pinned
	// chunks are evicted (furthest from playhead first), while the playhead chunk stays untouched.
	r.Put(path, 4*chunk, 5*chunk-1, chunkData)
	r.WaitEviction()
	r.UpdateConfig(chunk, 2*chunk)
	r.WaitEviction()

	if r.Used() > 2*chunk {
		t.Fatalf("expected Used() <= %d after hard shrink, got %d", 2*chunk, r.Used())
	}
	if !r.Exists(path, 6*chunk) {
		t.Fatalf("playhead chunk must remain even under hard over-budget eviction")
	}
	if r.Exists(path, 4*chunk) {
		t.Fatalf("non-pinned middle chunk must be evicted before edge-pinned chunks")
	}

	// DeletePlayhead removes edge pin and unprotects head/tail.
	r.SetEdgePin(path, fileSize, chunk)
	r.DeletePlayhead(path)
	if _, ok := r.edgePins.Load(path); ok {
		t.Fatalf("DeletePlayhead must remove edge pin for %s", path)
	}
	r.Put(path, 0, chunk-1, chunkData)
	r.Put(path, 9*chunk, 10*chunk-1, chunkData)
	r.WaitEviction()
	r.RegisterPlayer("/movies/other_active.mkv")
	r.SetPlayhead("/movies/other_active.mkv", 0)
	r.Put("/movies/other_active.mkv", 0, chunk-1, chunkData)
	r.UpdateConfig(chunk, chunk)
	r.WaitEviction()
	if r.Exists(path, 0) || r.Exists(path, 9*chunk) {
		t.Fatalf("head and tail should be evictable after DeletePlayhead")
	}
	if !r.Exists("/movies/other_active.mkv", 0) {
		t.Fatalf("active player chunk should remain cached")
	}
}

func TestRAM_StatsSnapshotBreakdown(t *testing.T) {
	var nilRAM *RAM
	if tot, act, ent, byPath := nilRAM.StatsSnapshot(true); tot != 0 || act != 0 || ent != 0 || byPath != nil {
		t.Fatalf("nil RAM StatsSnapshot = (%d, %d, %d, %v), want (0, 0, 0, nil)", tot, act, ent, byPath)
	}

	const chunk = int64(1024)
	r := NewRAM(chunk, 64*chunk, nil)
	r.SetRewindMargin(2 * chunk)

	const activePath = "/movies/active.mkv"
	const idlePath = "/movies/idle.mkv"

	payload := make([]byte, chunk)
	// Active path: stale (< ph-margin), rewind (>= ph-margin && < ph), active (>= ph)
	r.RegisterPlayer(activePath)
	r.SetPlayhead(activePath, 4*chunk)
	r.Put(activePath, 0, chunk-1, payload)
	r.Put(activePath, 2*chunk, 3*chunk-1, payload)
	r.Put(activePath, 4*chunk, 5*chunk-1, payload)

	// Idle path: one fresh chunk, one aged past staleThreshold (120s)
	r.Put(idlePath, 0, chunk-1, payload)
	r.Put(idlePath, chunk, 2*chunk-1, payload)

	now := time.Now()
	setAge := func(path string, offset int64, age time.Duration) {
		k := r.chunkKey(path, offset)
		sh := r.shardForKey(k)
		sh.mu.Lock()
		sh.buffers[k].LastAccess.Store(now.Add(-age).UnixNano())
		sh.mu.Unlock()
	}
	setAge(activePath, 0, 90*time.Second)    // > activeStaleThreshold (60s), < staleThreshold (120s)
	setAge(idlePath, chunk, 150*time.Second) // > staleThreshold (120s)

	if _, _, _, byPath := r.StatsSnapshot(false); byPath != nil {
		t.Fatalf("expected nil byPath when includePerPath=false, got %v", byPath)
	}

	tot, act, ent, byPath := r.StatsSnapshot(true)
	if tot != 5*chunk || act != 3*chunk || ent != 5 {
		t.Fatalf("StatsSnapshot(true) = (%d, %d, %d), want (%d, %d, 5)", tot, act, ent, 5*chunk, 3*chunk)
	}
	if got := byPath[activePath]; got.ActiveBytes != chunk || got.RewindBytes != chunk || got.StaleBytes != chunk || got.Entries != 3 {
		t.Fatalf("unexpected activePath breakdown: %+v", got)
	}
	if got := byPath[idlePath]; got.ActiveBytes != chunk || got.RewindBytes != 0 || got.StaleBytes != chunk || got.Entries != 2 {
		t.Fatalf("unexpected idlePath breakdown: %+v", got)
	}
}
