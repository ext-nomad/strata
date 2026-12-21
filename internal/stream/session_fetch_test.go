package stream

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"strata/internal/cache"
	"strata/pkg/logging"
)

func TestFlightTable_WaitExtendsOnProgress(t *testing.T) {
	ft := newFlightTable()
	const path = "/movies/progress_extend.mkv"

	notify, cleanup := ft.registerRange(path, 0, FlightChunkSize)

	type waitRes struct {
		waited   bool
		timedOut bool
		elapsed  time.Duration
	}
	resCh := make(chan waitRes, 1)
	start := time.Now()
	go func() {
		waited, timedOut := ft.wait(context.Background(), path, 0, FlightChunkSize)
		resCh <- waitRes{waited: waited, timedOut: timedOut, elapsed: time.Since(start)}
	}()

	// Signal progress at 450ms and 900ms, resetting the 1s stall deadline each time,
	// then finish the flight at 1250ms (past the single 1s stall timeout).
	time.Sleep(450 * time.Millisecond)
	notify()
	time.Sleep(450 * time.Millisecond)
	notify()
	time.Sleep(350 * time.Millisecond)
	cleanup()

	select {
	case res := <-resCh:
		if !res.waited || res.timedOut {
			t.Fatalf("expected waited=true, timedOut=false across progress ticks; got waited=%v timedOut=%v (elapsed=%v)",
				res.waited, res.timedOut, res.elapsed)
		}
		if res.elapsed < flightWaitStallTimeout {
			t.Fatalf("expected wait to stay alive past stall timeout (%v), finished in %v", flightWaitStallTimeout, res.elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for flightTable.wait to unblock after cleanup")
	}
}

func TestFlightTable_OverwriteStaleDoesNotDeleteNewFlight(t *testing.T) {
	ft := newFlightTable()
	const path = "/movies/overwrite_flight.mkv"
	key := fmt.Sprintf("%s:%d", path, 0)

	existing, _, cleanupOld := ft.registerOrJoin(path, 0, FlightChunkSize, FlightChunkSize, false)
	if existing != nil {
		t.Fatalf("expected first registration to return existing=nil")
	}
	valOld, ok := ft.flights.Load(key)
	if !ok {
		t.Fatalf("expected key %q to be registered", key)
	}

	// Overwrite stale entry with allowJoin=false.
	existing2, _, cleanupNew := ft.registerOrJoin(path, 0, FlightChunkSize, FlightChunkSize, false)
	if existing2 != nil {
		t.Fatalf("expected allowJoin=false registration to overwrite and return existing=nil")
	}
	valNew, ok := ft.flights.Load(key)
	if !ok || valNew == valOld {
		t.Fatalf("expected new flight stored under key %q", key)
	}

	// Old cleanup uses CompareAndDelete and must NOT remove the new flight.
	cleanupOld()

	gotAfterOldCleanup, ok := ft.flights.Load(key)
	if !ok || gotAfterOldCleanup != valNew {
		t.Fatalf("old cleanup deleted or replaced new flight: ok=%v same=%v", ok, gotAfterOldCleanup == valNew)
	}

	// A joiner must still attach to the active new flight.
	joined, _, _ := ft.registerOrJoin(path, 0, 4096, 4096, true)
	if joined != valNew.(*fetchFlight) {
		t.Fatalf("expected joiner to attach to new flight, got %v want %v", joined, valNew)
	}

	cleanupNew()
	if _, stillPresent := ft.flights.Load(key); stillPresent {
		t.Fatalf("expected cleanupNew to remove key %q", key)
	}
}

func TestSession_FetchAheadWritesDeltasOnly(t *testing.T) {
	const (
		fileSize = int64(256 << 20)
		pieceLen = int64(16 << 20)
		headSize = 128 << 10
		path     = "/movies/delta_fetch.mkv"
	)

	ram := cache.NewRAM(16<<20, 64<<20, logging.New("test-ram"))
	store := cache.NewStore(ram, nil)
	mgr := NewManager(ManagerConfig{Cache: store})
	defer mgr.Close()

	var seenBufLen atomic.Int64
	bgDone := make(chan struct{})

	mockFetch := func(ctx context.Context, hash string, fileID int, off int64, buf, dest []byte, cb func(int, bool, bool, error)) (int, error) {
		seenBufLen.Store(int64(len(buf)))

		head := len(dest)
		for i := 0; i < head; i++ {
			b := byte((off + int64(i)) & 0xff)
			buf[i] = b
			dest[i] = b
		}
		if cb != nil {
			cb(head, false, true, nil)
		}

		go func() {
			defer close(bgDone)
			// Corrupt already-written prefix [0, head) in buf with 0xAA before reporting next delta.
			// If FetchAhead rewrote [0, step2) from off, cached RAM prefix would be corrupted.
			for i := 0; i < head; i++ {
				buf[i] = 0xAA
			}
			step2 := 1 << 20
			if step2 > len(buf) {
				step2 = len(buf)
			}
			for i := head; i < step2; i++ {
				buf[i] = byte((off + int64(i)) & 0xff)
			}
			if cb != nil {
				cb(step2, false, true, nil)
			}

			// Corrupt [0, step2) in buf before final delta.
			for i := 0; i < step2; i++ {
				buf[i] = 0xAA
			}
			for i := step2; i < len(buf); i++ {
				buf[i] = byte((off + int64(i)) & 0xff)
			}
			if cb != nil {
				cb(len(buf), true, true, nil)
			}
		}()

		return head, nil
	}

	sess := NewFileSession(SessionConfig{
		Path:        path,
		Hash:        "hash_delta",
		FileID:      1,
		Size:        fileSize,
		PieceLen:    pieceLen,
		Budget:      32 << 20,
		IsConfirmed: func() bool { return true },
		FetchAhead:  mockFetch,
	}, mgr)
	defer sess.Close()

	dest := make([]byte, headSize)
	n, err := sess.ReadAtContext(context.Background(), dest, 0)
	if err != nil || n != headSize {
		t.Fatalf("ReadAtContext failed: n=%d err=%v", n, err)
	}

	select {
	case <-bgDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background FetchAhead completion")
	}

	bufLen := seenBufLen.Load()
	if bufLen <= 0 || bufLen > 4<<20 {
		t.Fatalf("expected active-pump fetchBuf length in (0, 4 MiB], got %d", bufLen)
	}

	got := make([]byte, bufLen)
	copied := ram.CopyTo(path, 0, bufLen-1, got)
	if int64(copied) != bufLen {
		t.Fatalf("expected RAM to cover %d bytes, got %d", bufLen, copied)
	}
	for i, b := range got {
		if want := byte(i & 0xff); b != want {
			t.Fatalf("RAM mismatch at byte %d: got 0x%02x want 0x%02x (prefix overwritten?)", i, b, want)
		}
	}
}
