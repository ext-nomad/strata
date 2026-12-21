package cache

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWarmStore_NilSafety(t *testing.T) {
	var w *WarmStore
	if w.HeadSize() != 0 {
		t.Fatalf("HeadSize on nil must be 0")
	}
	if w.TailSize() != 0 {
		t.Fatalf("TailSize on nil must be 0")
	}
	w.WriteChunk("hash", 0, []byte{1}, 0)
	if w.GetAvailableRange("hash", 0) != 0 {
		t.Fatalf("GetAvailableRange on nil must be 0")
	}
	if w.HeadReady("hash", 0) {
		t.Fatalf("HeadReady on nil must be false")
	}
	if n, err := w.ReadAt("hash", 0, make([]byte, 10), 0); n != 0 || err != nil {
		t.Fatalf("ReadAt on nil must return (0, nil)")
	}
	w.WriteTail("hash", 0, []byte{1}, 0, 100, true)
	if n, err := w.ReadTail("hash", 0, make([]byte, 10), 0, 100); n != 0 || err != nil {
		t.Fatalf("ReadTail on nil must return (0, nil)")
	}
	w.EnsureTail("hash", 0, 100)
	if w.TailReady("hash", 0) {
		t.Fatalf("TailReady on nil must be false")
	}
	w.InvalidatePieceRange("hash", 0, 100)
	w.RemoveHash("hash")
	w.SetTailFetcher(nil)
	w.Close()
}

func TestWarmStore_HeadDenseInvariant(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		HeadSize:   2 * 1024 * 1024,
		QuotaBytes: 10 * 1024 * 1024,
	})
	defer w.Close()

	// 1. Write with gap: prevSize is 0, off is 1000 -> must be rejected
	w.processWrite("h1", 0, []byte("hole data"), 1000)
	if cov := w.GetAvailableRange("h1", 0); cov != 0 {
		t.Fatalf("expected 0 coverage after sparse write, got %d", cov)
	}

	// 2. Contiguous write >= 1MB makes HeadReady true
	data1 := make([]byte, 600*1024)
	w.processWrite("h1", 0, data1, 0)
	if w.HeadReady("h1", 0) {
		t.Fatalf("600KB should not trigger HeadReady floor (1MB)")
	}

	data2 := make([]byte, 600*1024)
	w.processWrite("h1", 0, data2, 600*1024)
	if !w.HeadReady("h1", 0) {
		t.Fatalf("1.2MB contiguous coverage should make HeadReady true")
	}

	// Verify ReadAt works
	buf := make([]byte, 100)
	n, err := w.ReadAt("h1", 0, buf, 0)
	if err != nil || n != 100 {
		t.Fatalf("ReadAt failed: n=%d err=%v", n, err)
	}
}

func TestWarmStore_TailProofGate(t *testing.T) {
	dir := t.TempDir()
	const tailSize = 1024
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		TailSize:   tailSize,
		QuotaBytes: 10 * 1024 * 1024,
	})

	fileSize := int64(10000)
	tailStart := fileSize - tailSize // 8976

	// 1. Unverified write is ignored
	w.WriteTail("h2", 0, make([]byte, tailSize), tailStart, fileSize, false)
	if w.TailReady("h2", 0) {
		t.Fatalf("unverified write must not make tail ready")
	}

	// 2. Verified write covers tail and generates .cov
	w.WriteTail("h2", 0, make([]byte, tailSize), tailStart, fileSize, true)
	if !w.TailReady("h2", 0) {
		t.Fatalf("verified write covering full tail must be ready")
	}
	covPath := filepath.Join(dir, "h2-0.warmup-tail.cov")
	if _, err := os.Stat(covPath); err != nil {
		t.Fatalf("expected .cov proof file to exist: %v", err)
	}

	// 3. Create corrupt/unproven tail file on disk
	unprovenTail := filepath.Join(dir, "h_stale-0.warmup-tail")
	if err := os.WriteFile(unprovenTail, []byte("unproven bytes"), 0644); err != nil {
		t.Fatal(err)
	}

	w.Close()

	// 4. Restart WarmStore over same directory
	w2 := NewWarmStore(WarmOptions{
		Dir:        dir,
		TailSize:   tailSize,
		QuotaBytes: 10 * 1024 * 1024,
	})
	defer w2.Close()

	// Stale tail without .cov must be removed
	if _, err := os.Stat(unprovenTail); !os.IsNotExist(err) {
		t.Fatalf("stale tail without proof was not cleaned up")
	}

	// Proven tail must survive and be ready
	if !w2.TailReady("h2", 0) {
		t.Fatalf("proven tail did not survive restart")
	}
}

func TestWarmStore_EnsureTail(t *testing.T) {
	dir := t.TempDir()
	const tailSize = 2 * 1024 * 1024
	fileSize := int64(10 * 1024 * 1024)

	fetcher := func(hash string, fileID int, off int64, buf []byte) (int, error) {
		for i := range buf {
			buf[i] = byte((off + int64(i)) % 251)
		}
		return len(buf), nil
	}

	w := NewWarmStore(WarmOptions{
		Dir:            dir,
		TailSize:       tailSize,
		TailFillPacing: 1 * time.Millisecond,
		TailFetch:      fetcher,
	})
	defer w.Close()

	w.EnsureTail("h3", 0, fileSize)

	// Wait up to 500ms for EnsureTail background fill to finish
	deadline := time.Now().Add(500 * time.Millisecond)
	for !w.TailReady("h3", 0) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	if !w.TailReady("h3", 0) {
		t.Fatalf("EnsureTail did not complete in time")
	}

	// Read tail back
	readBuf := make([]byte, 500)
	n, err := w.ReadTail("h3", 0, readBuf, fileSize-tailSize, fileSize)
	if err != nil || n != 500 {
		t.Fatalf("ReadTail failed: n=%d err=%v", n, err)
	}

	expected := make([]byte, 500)
	for i := range expected {
		expected[i] = byte((fileSize - tailSize + int64(i)) % 251)
	}
	if !bytes.Equal(readBuf, expected) {
		t.Fatalf("ReadTail data mismatch")
	}
}

func TestWarmStore_InvalidateAndRemove(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:      dir,
		HeadSize: 2048,
		TailSize: 1024,
	})
	defer w.Close()

	w.processWrite("purge1", 0, make([]byte, 1024), 0)
	w.WriteTail("purge1", 0, make([]byte, 1024), 10000-1024, 10000, true)

	headFile := filepath.Join(dir, "purge1-0.warmup")
	tailFile := filepath.Join(dir, "purge1-0.warmup-tail")
	covFile := filepath.Join(dir, "purge1-0.warmup-tail.cov")

	if _, err := os.Stat(headFile); err != nil {
		t.Fatalf("head file not created")
	}
	if _, err := os.Stat(tailFile); err != nil {
		t.Fatalf("tail file not created")
	}
	if _, err := os.Stat(covFile); err != nil {
		t.Fatalf("cov file not created")
	}

	w.RemoveHash("purge1")

	if _, err := os.Stat(headFile); !os.IsNotExist(err) {
		t.Fatalf("head file was not removed")
	}
	if _, err := os.Stat(tailFile); !os.IsNotExist(err) {
		t.Fatalf("tail file was not removed")
	}
	if _, err := os.Stat(covFile); !os.IsNotExist(err) {
		t.Fatalf("cov file was not removed")
	}
}

func TestWarmStore_InvalidateFileRange(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:      dir,
		HeadSize: 2048,
		TailSize: 1024,
	})
	defer w.Close()

	const hash = "surgical"
	const fileSize = int64(10000)

	// Populate head & tail for fileID 1 and fileID 2 of the same torrent hash.
	w.processWrite(hash, 1, make([]byte, 1024), 0)
	w.WriteTail(hash, 1, make([]byte, 1024), fileSize-1024, fileSize, true)
	w.processWrite(hash, 2, make([]byte, 1024), 0)
	w.WriteTail(hash, 2, make([]byte, 1024), fileSize-1024, fileSize, true)

	head1 := filepath.Join(dir, hash+"-1.warmup")
	tail1 := filepath.Join(dir, hash+"-1.warmup-tail")
	cov1 := tail1 + ".cov"
	head2 := filepath.Join(dir, hash+"-2.warmup")
	tail2 := filepath.Join(dir, hash+"-2.warmup-tail")
	cov2 := tail2 + ".cov"

	gen0 := w.HashGen(hash)

	// 1. Middle-of-file corruption: must NOT touch SSD files or increment HashGen.
	w.InvalidateFileRange(hash, 1, 4096, 6000, fileSize)
	if got := w.HashGen(hash); got != gen0 {
		t.Fatalf("middle corruption must not advance HashGen: got %d, want %d", got, gen0)
	}
	for _, p := range []string{head1, tail1, cov1, head2, tail2, cov2} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("file %s should remain after middle corruption: %v", p, err)
		}
	}

	// 2. Head corruption on fileID 1: deletes only head1, preserves tail1 and all of fileID 2.
	w.InvalidateFileRange(hash, 1, 512, 1500, fileSize)
	gen1 := w.HashGen(hash)
	if gen1 <= gen0 {
		t.Fatalf("head corruption must advance HashGen")
	}
	if _, err := os.Stat(head1); !os.IsNotExist(err) {
		t.Fatalf("head1 must be removed after head corruption")
	}
	if cov := w.GetAvailableRange(hash, 1); cov != 0 {
		t.Fatalf("expected GetAvailableRange(1) == 0, got %d", cov)
	}
	for _, p := range []string{tail1, cov1, head2, tail2, cov2} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("file %s must remain after fileID 1 head corruption: %v", p, err)
		}
	}
	if !w.TailReady(hash, 1) {
		t.Fatalf("tail1 must remain ready after head-only corruption")
	}

	// 3. Tail corruption on fileID 2: deletes only tail2 + cov2, preserves head2.
	w.InvalidateFileRange(hash, 2, fileSize-512, fileSize-1, fileSize)
	if got := w.HashGen(hash); got <= gen1 {
		t.Fatalf("tail corruption must advance HashGen")
	}
	if _, err := os.Stat(tail2); !os.IsNotExist(err) {
		t.Fatalf("tail2 must be removed after tail corruption")
	}
	if _, err := os.Stat(cov2); !os.IsNotExist(err) {
		t.Fatalf("cov2 must be removed after tail corruption")
	}
	if w.TailReady(hash, 2) {
		t.Fatalf("TailReady(2) must be false after tail corruption")
	}
	if _, err := os.Stat(head2); err != nil {
		t.Fatalf("head2 must remain after tail corruption: %v", err)
	}
	if cov := w.GetAvailableRange(hash, 2); cov != 1024 {
		t.Fatalf("expected GetAvailableRange(2) == 1024, got %d", cov)
	}
}

func TestWarmStore_QuotaEviction(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		HeadSize:   1000,
		QuotaBytes: 2500, // holds at most 2 files of 1000 bytes
	})
	defer w.Close()

	w.processWrite("file1", 0, make([]byte, 1000), 0)
	w.processWrite("file2", 0, make([]byte, 1000), 0)

	t0 := time.Now().Add(-10 * time.Minute)
	_ = os.Chtimes(filepath.Join(dir, "file1-0.warmup"), t0, t0)
	_ = os.Chtimes(filepath.Join(dir, "file2-0.warmup"), t0.Add(time.Second), t0.Add(time.Second))

	// Writing file3 pushes total size past quota (3000 > 2500) -> file1 evicted
	w.processWrite("file3", 0, make([]byte, 1000), 0)

	if _, err := os.Stat(filepath.Join(dir, "file1-0.warmup")); !os.IsNotExist(err) {
		t.Fatalf("file1 should have been evicted by quota")
	}
	if _, err := os.Stat(filepath.Join(dir, "file3-0.warmup")); err != nil {
		t.Fatalf("file3 should exist")
	}
}

func TestWarmStore_CloseReaper(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:          dir,
		EnableReaper: true,
	})
	// Should terminate cleanly and immediately without hanging
	w.Close()
}

func TestWarmStore_QueuedWriteDroppedAfterInvalidate(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		HeadSize:   2 * 1024 * 1024,
		QuotaBytes: 10 * 1024 * 1024,
	})
	defer w.Close()

	hash := "queued-inv"
	gen := w.hashGen(hash)

	// Initial write with current generation
	w.processWriteGen(hash, 0, make([]byte, 512), 0, gen)
	if cov := w.GetAvailableRange(hash, 0); cov != 512 {
		t.Fatalf("expected 512 coverage, got %d", cov)
	}

	headFile := filepath.Join(dir, hash+"-0.warmup")
	if _, err := os.Stat(headFile); err != nil {
		t.Fatalf("head file should exist: %v", err)
	}

	// Invalidate the hash
	w.RemoveHash(hash)

	if _, err := os.Stat(headFile); !os.IsNotExist(err) {
		t.Fatalf("head file should be removed after RemoveHash")
	}
	if cov := w.GetAvailableRange(hash, 0); cov != 0 {
		t.Fatalf("coverage should be 0 after RemoveHash, got %d", cov)
	}

	// Attempt write with stale generation: must be dropped
	w.processWriteGen(hash, 0, make([]byte, 512), 0, gen)

	if _, err := os.Stat(headFile); !os.IsNotExist(err) {
		t.Fatalf("stale write must not resurrect file on disk")
	}
	if cov := w.GetAvailableRange(hash, 0); cov != 0 {
		t.Fatalf("stale write must not resurrect GetAvailableRange, got %d", cov)
	}
}

func TestWarmStore_ConcurrentWriteTailNoTruncate(t *testing.T) {
	dir := t.TempDir()
	const tailSize = 64 * 1024
	const fileSize = 1024 * 1024
	const tailStart = fileSize - tailSize
	const numChunks = 4
	const chunkSize = tailSize / numChunks

	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		TailSize:   tailSize,
		QuotaBytes: 20 * 1024 * 1024,
	})
	defer w.Close()

	for iter := 0; iter < 10; iter++ {
		hash := fmt.Sprintf("concur-tail-%d", iter)
		var wg sync.WaitGroup

		for i := 0; i < numChunks; i++ {
			chunkIdx := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				chunk := make([]byte, chunkSize)
				for b := range chunk {
					chunk[b] = byte((chunkIdx*37 + b + 1) % 251)
				}
				off := tailStart + int64(chunkIdx*chunkSize)
				w.WriteTail(hash, 0, chunk, off, fileSize, true)
			}()
		}
		wg.Wait()

		if !w.TailReady(hash, 0) {
			t.Fatalf("iter %d: expected TailReady to be true", iter)
		}
		covPath := filepath.Join(dir, hash+"-0.warmup-tail.cov")
		if _, err := os.Stat(covPath); err != nil {
			t.Fatalf("iter %d: expected .cov file to exist: %v", iter, err)
		}

		readBuf := make([]byte, tailSize)
		n, err := w.ReadTail(hash, 0, readBuf, tailStart, fileSize)
		if err != nil || int64(n) != tailSize {
			t.Fatalf("iter %d: ReadTail failed: n=%d err=%v", iter, n, err)
		}

		for i := 0; i < numChunks; i++ {
			expectedChunk := make([]byte, chunkSize)
			for b := range expectedChunk {
				expectedChunk[b] = byte((i*37 + b + 1) % 251)
			}
			actualChunk := readBuf[i*chunkSize : (i+1)*chunkSize]
			if !bytes.Equal(actualChunk, expectedChunk) {
				t.Fatalf("iter %d: chunk %d content mismatch or zero hole detected", iter, i)
			}
		}
	}
}

func TestWarmStore_NegativeCacheAndConcurrentAccess(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		HeadSize:   2 * 1024 * 1024,
		QuotaBytes: 10 * 1024 * 1024,
	})
	defer w.Close()

	// 1. Negative cache miss then immediate write visibility
	hashNeg := "neg-check"
	if cov := w.GetAvailableRange(hashNeg, 0); cov != 0 {
		t.Fatalf("expected 0 for non-existent file, got %d", cov)
	}

	payload := []byte("hello negative cache fix")
	w.processWrite(hashNeg, 0, payload, 0)

	cov := w.GetAvailableRange(hashNeg, 0)
	if cov != int64(len(payload)) {
		t.Fatalf("expected coverage %d immediately after write, got %d", len(payload), cov)
	}

	// 2. Stress cycle under -race
	var wg sync.WaitGroup
	stop := make(chan struct{})
	hashes := []string{"stress-1", "stress-2", "stress-3", "stress-4"}

	for i := 0; i < 8; i++ {
		workerID := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			h := hashes[workerID%len(hashes)]
			data := make([]byte, 1024)
			buf := make([]byte, 1024)
			for {
				select {
				case <-stop:
					return
				default:
					switch workerID % 4 {
					case 0:
						_ = w.GetAvailableRange(h, 0)
					case 1:
						w.processWrite(h, 0, data, 0)
					case 2:
						_, _ = w.ReadAt(h, 0, buf, 0)
					case 3:
						w.RemoveHash(h)
					}
				}
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()
}

func TestWarmStore_NoHandleLeakOnClose(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		HeadSize:   1024 * 1024,
		TailSize:   64 * 1024,
		QuotaBytes: 10 * 1024 * 1024,
		TailFetch: func(hash string, fileID int, off int64, buf []byte) (int, error) {
			return len(buf), nil
		},
	})

	var wg sync.WaitGroup
	stop := make(chan struct{})
	hashes := []string{"close-leak-1", "close-leak-2"}

	for i := 0; i < 8; i++ {
		workerID := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			h := hashes[workerID%len(hashes)]
			buf := make([]byte, 512)
			for {
				select {
				case <-stop:
					return
				default:
					switch workerID % 4 {
					case 0:
						_, _ = w.ReadAt(h, 0, buf, 0)
					case 1:
						w.WriteTail(h, 0, buf, 100000-64*1024, 100000, true)
					case 2:
						w.WriteChunk(h, 0, buf, 0)
					case 3:
						w.EnsureTail(h, 0, 100000)
					}
				}
			}
		}()
	}

	time.Sleep(10 * time.Millisecond)
	w.Close()
	close(stop)
	wg.Wait()

	w.mu.RLock()
	handleCount := len(w.state.handles)
	w.mu.RUnlock()

	if handleCount != 0 {
		t.Fatalf("expected 0 open handles after Close, got %d", handleCount)
	}
}

func TestWarmStore_StartupTotalSizeWithIncompleteTail(t *testing.T) {
	dir := t.TempDir()
	const tailSize = int64(128 * 1024)
	const headSize = int64(2 * 1024 * 1024)
	const headFileSize = int64(1024*1024 + 1000) // >= 1MB (ready floor)

	// 1. Valid head file
	headFile := filepath.Join(dir, "startuptest-0.warmup")
	if err := os.WriteFile(headFile, make([]byte, headFileSize), 0644); err != nil {
		t.Fatal(err)
	}

	// 2. Valid proven tail file
	provenTail := filepath.Join(dir, "proven-0.warmup-tail")
	if err := os.WriteFile(provenTail, make([]byte, tailSize), 0644); err != nil {
		t.Fatal(err)
	}
	if err := writeTailProof(provenTail, []tailSpan{{start: 0, end: tailSize}}); err != nil {
		t.Fatal(err)
	}

	// 3. Incomplete tail file (.cov covers only half)
	incompTail := filepath.Join(dir, "incomp-0.warmup-tail")
	if err := os.WriteFile(incompTail, make([]byte, tailSize), 0644); err != nil {
		t.Fatal(err)
	}
	if err := writeTailProof(incompTail, []tailSpan{{start: 0, end: tailSize / 2}}); err != nil {
		t.Fatal(err)
	}
	incompCov := incompTail + ".cov"

	// 4. Start WarmStore
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		HeadSize:   headSize,
		TailSize:   tailSize,
		QuotaBytes: 100 * 1024 * 1024,
	})
	defer w.Close()

	// 5. Check incomplete tail and .cov were deleted
	if _, err := os.Stat(incompTail); !os.IsNotExist(err) {
		t.Fatalf("incomplete tail was not deleted")
	}
	if _, err := os.Stat(incompCov); !os.IsNotExist(err) {
		t.Fatalf("incomplete tail .cov was not deleted")
	}

	// 6. Proven tail was restored
	if !w.TailReady("proven", 0) {
		t.Fatalf("proven tail was not restored as ready")
	}

	// 7. Total size equals exact sum of valid head + proven tail
	expectedTotal := headFileSize + tailSize
	actualTotal := w.totalSize.Load()
	if actualTotal != expectedTotal {
		t.Fatalf("expected totalSize %d, got %d", expectedTotal, actualTotal)
	}
}

func TestWarmStore_SmallFileSkipsTail(t *testing.T) {
	dir := t.TempDir()
	const tailSize = int64(1024)
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		TailSize:   tailSize,
		QuotaBytes: 10 * 1024 * 1024,
	})
	defer w.Close()

	var fetchCalls atomic.Int32
	w.SetTailFetcher(func(hash string, fileID int, off int64, buf []byte) (int, error) {
		fetchCalls.Add(1)
		return len(buf), nil
	})

	testCases := []struct {
		hash     string
		fileSize int64
	}{
		{"small-less", tailSize - 200},
		{"small-equal", tailSize},
	}

	for _, tc := range testCases {
		w.EnsureTail(tc.hash, 0, tc.fileSize)
		w.WriteTail(tc.hash, 0, []byte("tail data"), 0, tc.fileSize, true)

		if w.TailReady(tc.hash, 0) {
			t.Fatalf("TailReady must remain false for fileSize <= tailSize (%s)", tc.hash)
		}
		tailFile := filepath.Join(dir, fmt.Sprintf("%s-0%s", tc.hash, tailSuffix))
		if _, err := os.Stat(tailFile); !os.IsNotExist(err) {
			t.Fatalf("tail file %s should not be created for fileSize <= tailSize", tailFile)
		}
	}

	if calls := fetchCalls.Load(); calls != 0 {
		t.Fatalf("expected 0 TailFetcher calls, got %d", calls)
	}
}

func TestWarmStore_ReadTailClampsPastEOF(t *testing.T) {
	dir := t.TempDir()
	const tailSize = int64(1024)
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		TailSize:   tailSize,
		QuotaBytes: 10 * 1024 * 1024,
	})
	defer w.Close()

	const fileSize = int64(10000)
	tailStart := fileSize - tailSize
	tailData := make([]byte, tailSize)
	for i := range tailData {
		tailData[i] = byte((i * 7) % 256)
	}

	w.WriteTail("clamp-test", 0, tailData, tailStart, fileSize, true)
	if !w.TailReady("clamp-test", 0) {
		t.Fatalf("TailReady must be true after writing full tail")
	}

	buf := make([]byte, 1024)
	n, err := w.ReadTail("clamp-test", 0, buf, fileSize-200, fileSize)
	if err != nil {
		t.Fatalf("ReadTail returned error: %v", err)
	}
	if n != 200 {
		t.Fatalf("expected ReadTail to return n=200, got %d", n)
	}
	expectedTail := tailData[tailSize-200:]
	if !bytes.Equal(buf[:n], expectedTail) {
		t.Fatalf("ReadTail returned unexpected bytes")
	}
}

func TestWarmStore_HeadWriteSkipsAlreadyCoveredPrefix(t *testing.T) {
	dir := t.TempDir()
	w := NewWarmStore(WarmOptions{
		Dir:        dir,
		HeadSize:   2 * 1024 * 1024,
		QuotaBytes: 10 * 1024 * 1024,
	})
	defer w.Close()

	// 1) Write [0, 1000) with 0xAA
	dataAA := bytes.Repeat([]byte{0xAA}, 1000)
	w.processWrite("hprefix", 0, dataAA, 0)

	// 2) Re-write [0, 1000) with 0xBB -> on disk remains 0xAA (rewrite skipped)
	dataBB := bytes.Repeat([]byte{0xBB}, 1000)
	w.processWrite("hprefix", 0, dataBB, 0)

	filePath := filepath.Join(dir, fmt.Sprintf("hprefix-0%s", warmupSuffix))
	diskContent, err := os.ReadFile(filePath)
	if err != nil {
		t.Fatalf("failed to read head file: %v", err)
	}
	if !bytes.Equal(diskContent, dataAA) {
		t.Fatalf("expected head file to contain 0xAA after rewrite attempt, got %x", diskContent[:10])
	}

	// 3) Write overlapping block [500, 1500) with 0xCC -> [0, 1000) remain 0xAA, [1000, 1500) contain 0xCC, GetAvailableRange == 1500
	dataCC := bytes.Repeat([]byte{0xCC}, 1000)
	w.processWrite("hprefix", 0, dataCC, 500)

	diskContent, err = os.ReadFile(filePath)
	if err != nil {
		t.Fatalf("failed to read head file: %v", err)
	}
	if len(diskContent) != 1500 {
		t.Fatalf("expected head file length 1500, got %d", len(diskContent))
	}
	if !bytes.Equal(diskContent[:1000], dataAA) {
		t.Fatalf("expected [0, 1000) to remain 0xAA")
	}
	expectedCC := bytes.Repeat([]byte{0xCC}, 500)
	if !bytes.Equal(diskContent[1000:1500], expectedCC) {
		t.Fatalf("expected [1000, 1500) to contain 0xCC")
	}

	if avail := w.GetAvailableRange("hprefix", 0); avail != 1500 {
		t.Fatalf("expected GetAvailableRange == 1500, got %d", avail)
	}
}

func TestStore_ReadAt_SeamStitching(t *testing.T) {
	const (
		fileLen    = int64(4 * 1024 * 1024)
		headSize   = int64(2 * 1024 * 1024)
		tailSize   = int64(1 * 1024 * 1024)
		partialCov = int64(1536 * 1024)
		tailStart  = fileLen - tailSize
		ramBase    = int64(512 * 1024)
		ramBudget  = int64(8 * 1024 * 1024)
		path       = "/movies/seam_test.mkv"
		hash       = "seamhash"
		fileID     = 0
	)

	payload := make([]byte, fileLen)
	for i := range payload {
		payload[i] = byte((i*19 + 5) % 251)
	}

	warm := NewWarmStore(WarmOptions{
		Dir:        t.TempDir(),
		HeadSize:   headSize,
		TailSize:   tailSize,
		QuotaBytes: 32 * 1024 * 1024,
	})
	defer warm.Close()

	ram := NewRAM(ramBase, ramBudget, nil)
	store := NewStore(ram, warm)
	defer store.Close()

	// Case 1: partial head (cov=1536 KiB) -> RAM [1536 KiB, 2048 KiB).
	warm.processWrite(hash, fileID, payload[:partialCov], 0)
	ram.Put(path, partialCov, headSize-1, payload[partialCov:headSize])

	dest1 := make([]byte, 8192)
	off1 := partialCov - 4096
	n, src, err := store.ReadAt(path, hash, fileID, dest1, off1, fileLen, true)
	if err != nil || n != len(dest1) || src != SourceWarmupHead {
		t.Fatalf("partial head->RAM seam failed: n=%d src=%s err=%v", n, src, err)
	}
	if !bytes.Equal(dest1, payload[off1:off1+int64(len(dest1))]) {
		t.Fatalf("partial head->RAM seam payload mismatch")
	}

	// Case 2: full head (cov=2 MiB) -> RAM [2 MiB, 2.5 MiB).
	warm.processWrite(hash, fileID, payload[partialCov:headSize], partialCov)
	ram.EvictPath(path)
	ram.Put(path, headSize, headSize+ramBase-1, payload[headSize:headSize+ramBase])

	dest2 := make([]byte, 20480)
	off2 := headSize - 8192
	n, src, err = store.ReadAt(path, hash, fileID, dest2, off2, fileLen, true)
	if err != nil || n != len(dest2) || src != SourceWarmupHead {
		t.Fatalf("full head->RAM seam failed: n=%d src=%s err=%v", n, src, err)
	}
	if !bytes.Equal(dest2, payload[off2:off2+int64(len(dest2))]) {
		t.Fatalf("full head->RAM seam payload mismatch")
	}

	// Case 3: RAM [2.5 MiB, 3 MiB) -> verified SSD tail [3 MiB, 4 MiB).
	ram.Put(path, headSize+ramBase, tailStart-1, payload[headSize+ramBase:tailStart])
	warm.WriteTail(hash, fileID, payload[tailStart:], tailStart, fileLen, true)

	dest3 := make([]byte, 20480)
	off3 := tailStart - 4096
	n, src, err = store.ReadAt(path, hash, fileID, dest3, off3, fileLen, true)
	if err != nil || n != len(dest3) || src != SourceWarmupTail {
		t.Fatalf("RAM->tail seam failed: n=%d src=%s err=%v", n, src, err)
	}
	if !bytes.Equal(dest3, payload[off3:off3+int64(len(dest3))]) {
		t.Fatalf("RAM->tail seam payload mismatch")
	}

	// Case 4: missing either half must return ErrCacheMiss.
	missBuf := make([]byte, 8192)

	// 4a: head present, RAM right half missing.
	ram.EvictPath(path)
	if n, src, err := store.ReadAt(path, hash, fileID, missBuf, headSize-4096, fileLen, true); !errors.Is(err, ErrCacheMiss) || n != 0 || src != SourceNone {
		t.Fatalf("head present / RAM missing: got n=%d src=%s err=%v, want ErrCacheMiss", n, src, err)
	}

	// 4b: RAM right half present, head missing (usesWarmup=false and unknown hash).
	ram.Put(path, headSize, headSize+ramBase-1, payload[headSize:headSize+ramBase])
	if n, src, err := store.ReadAt(path, hash, fileID, missBuf, headSize-4096, fileLen, false); !errors.Is(err, ErrCacheMiss) || n != 0 || src != SourceNone {
		t.Fatalf("RAM present / warmup disabled: got n=%d src=%s err=%v, want ErrCacheMiss", n, src, err)
	}
	if n, src, err := store.ReadAt(path, "otherhash", fileID, missBuf, headSize-4096, fileLen, true); !errors.Is(err, ErrCacheMiss) || n != 0 || src != SourceNone {
		t.Fatalf("RAM present / head missing: got n=%d src=%s err=%v, want ErrCacheMiss", n, src, err)
	}

	// 4c: RAM left half present, tail missing.
	ram.Put(path, headSize+ramBase, tailStart-1, payload[headSize+ramBase:tailStart])
	if n, src, err := store.ReadAt(path, "otherhash", fileID, missBuf, tailStart-4096, fileLen, true); !errors.Is(err, ErrCacheMiss) || n != 0 || src != SourceNone {
		t.Fatalf("RAM present / tail missing: got n=%d src=%s err=%v, want ErrCacheMiss", n, src, err)
	}

	// 4d: tail present, RAM left half missing.
	ram.EvictPath(path)
	if n, src, err := store.ReadAt(path, hash, fileID, missBuf, tailStart-4096, fileLen, true); !errors.Is(err, ErrCacheMiss) || n != 0 || src != SourceNone {
		t.Fatalf("tail present / RAM missing: got n=%d src=%s err=%v, want ErrCacheMiss", n, src, err)
	}
}
