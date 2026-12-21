package stream

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"strata/internal/cache"
	"strata/internal/policy"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

func TestManager_Isolation(t *testing.T) {
	mgr1 := NewManager(ManagerConfig{
		TailProbe: policy.TailProbeConfig{
			Pct:   1,
			MinMB: 1,
			MaxMB: 1,
		},
	})
	defer mgr1.Close()

	mgr2 := NewManager(ManagerConfig{
		TailProbe: policy.TailProbeConfig{
			Pct:   20,
			MinMB: 20,
			MaxMB: 20,
		},
	})
	defer mgr2.Close()

	if mgr1.TailProbeConfig().Pct == mgr2.TailProbeConfig().Pct {
		t.Fatal("expected different tail probe config percentages for isolated managers")
	}

	const fileSize = 100 * 1024 * 1024
	// mgr1 zone is 1MB (starts at 99MB). mgr2 zone is 20MB (starts at 80MB).
	// Offset at 90MB: for mgr1 is NOT tail probe; for mgr2 IS tail probe.
	const probeOffset = 90 * 1024 * 1024
	if mgr1.IsTailProbe(probeOffset, fileSize) {
		t.Errorf("mgr1: expected 90MB not to be tail probe for 1MB zone")
	}
	if !mgr2.IsTailProbe(probeOffset, fileSize) {
		t.Errorf("mgr2: expected 90MB to be tail probe for 20MB zone")
	}

	// Verify metrics isolation
	mgr1.metrics.warmupSkipped.Add(42)
	snap1 := mgr1.Metrics()
	snap2 := mgr2.Metrics()
	if snap1.WarmupSkipped != 42 {
		t.Errorf("expected mgr1 WarmupSkipped=42, got %d", snap1.WarmupSkipped)
	}
	if snap2.WarmupSkipped != 0 {
		t.Errorf("expected mgr2 WarmupSkipped=0, got %d", snap2.WarmupSkipped)
	}

	// Verify registry isolation
	mgr1.Playback().GetOrCreate("/path/one")
	if _, ok := mgr2.Playback().Get("/path/one"); ok {
		t.Errorf("expected mgr2 registry not to have /path/one")
	}
}

func TestFlightTable_DedupAndCancellation(t *testing.T) {
	ft := newFlightTable()

	const path = "/movies/test.mkv"
	cleanup := ft.registerFlight(path, 0, FlightChunkSize)

	// Context cancellation check
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	waited, timedOut := ft.wait(ctx, path, 0, FlightChunkSize)
	if waited || timedOut {
		t.Errorf("expected wait with canceled context to return (false, false), got (%v, %v)", waited, timedOut)
	}

	// Goroutine wait and cleanup release
	waitDone := make(chan struct{})
	var goroutineWaited, goroutineTimedOut bool
	go func() {
		goroutineWaited, goroutineTimedOut = ft.wait(context.Background(), path, 0, FlightChunkSize)
		close(waitDone)
	}()

	time.Sleep(20 * time.Millisecond)
	cleanup() // releases waiters

	select {
	case <-waitDone:
		if !goroutineWaited || goroutineTimedOut {
			t.Errorf("expected waited=true, timedOut=false, got waited=%v, timedOut=%v", goroutineWaited, goroutineTimedOut)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for flightTable waiter to unblock after cleanup")
	}
}

func TestManager_Close_CleanShutdown(t *testing.T) {
	mgr := NewManager(ManagerConfig{})

	// ExpediteGrace on non-existent or idle path should not panic or hang
	mgr.ExpediteGrace("/movies/non-existent.mkv")

	// Close manager
	mgr.Close()

	if !mgr.closing.Load() {
		t.Error("expected closing flag to be true after Close")
	}

	// Idempotent close
	mgr.Close()
}

func TestWatchdogAndTuner_ContextCancellation(t *testing.T) {
	t.Run("Tuner_StartStop", func(t *testing.T) {
		tuner := NewTuner(nil, nil, nil)
		ctx, cancel := context.WithCancel(context.Background())
		tuner.Start(ctx)
		time.Sleep(10 * time.Millisecond)
		cancel()
		tuner.Stop()
	})

	t.Run("CleanupManager_StartStop", func(t *testing.T) {
		cm := NewCleanupManager(CleanupDeps{})
		cm.Start()
		time.Sleep(10 * time.Millisecond)
		cm.Stop()
	})

	t.Run("RunHandleGC_Cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			RunHandleGC(ctx, 10*time.Millisecond, func() HandleCounts {
				return HandleCounts{Live: 1, InUse: 1}
			}, nil)
			close(done)
		}()

		time.Sleep(15 * time.Millisecond)
		cancel()

		select {
		case <-done:
			// Passed
		case <-time.After(1 * time.Second):
			t.Fatal("RunHandleGC did not stop after context cancel")
		}
	})
}

func TestFileSession_AsyncFetchAhead(t *testing.T) {
	mgr := NewManager(ManagerConfig{})
	defer mgr.Close()

	fetchAheadStarted := make(chan struct{})
	bgFillRelease := make(chan struct{})
	bgFillDone := make(chan struct{})

	sess := mgr.Open(SessionConfig{
		Path: "/movies/test_async.mkv",
		Size: 100 * 1024 * 1024,
		FetchAhead: func(ctx context.Context, hash string, fileID int, off int64, buf, dest []byte, cb func(int, bool, bool, error)) (int, error) {
			n := copy(dest, []byte("head_content"))
			if cb != nil {
				cb(n, false, true, nil)
			}
			go func() {
				close(fetchAheadStarted)
				<-bgFillRelease
				if len(buf) > n {
					buf[n] = 0x55
				}
				if cb != nil {
					cb(len(buf), true, true, nil)
				}
				close(bgFillDone)
			}()
			return n, nil
		},
	})

	dest := make([]byte, 12)
	n, err := sess.ReadAtContext(context.Background(), dest, 0)
	if err != nil {
		t.Fatalf("ReadAtContext failed: %v", err)
	}
	if n != 12 || string(dest) != "head_content" {
		t.Fatalf("unexpected read content: n=%d, dest=%q", n, dest)
	}

	select {
	case <-fetchAheadStarted:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for fetchAhead goroutine to start")
	}

	select {
	case <-bgFillDone:
		t.Fatal("background fill finished prematurely before release")
	default:
	}

	closeDone := make(chan struct{})
	go func() {
		_ = sess.Close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
		t.Fatal("FileSession.Close() returned while background goroutine was still running")
	case <-time.After(50 * time.Millisecond):
	}

	close(bgFillRelease)

	select {
	case <-bgFillDone:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for background fill to finish")
	}

	select {
	case <-closeDone:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for FileSession.Close() to unblock after fill completion")
	}
}

func TestManager_GraceConcurrentArmPauseForceStop(t *testing.T) {
	mgr := NewManager(ManagerConfig{})

	const path = "/movies/concurrent_grace.mkv"
	const numGoroutines = 8
	const iters = 50

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				switch (id + j) % 3 {
				case 0:
					mgr.armGraceWithTier(path, nil, policy.TierProbe)
				case 1:
					mgr.pauseGrace(path)
				case 2:
					mgr.ForceStop(path)
				}
			}
		}(i)
	}
	wg.Wait()
	mgr.Close()
}

type mockEOFChunkReader struct {
	size int64
	bp   atomic.Bool
}

func (m *mockEOFChunkReader) ReadAt(p []byte, off int64) (int, error) {
	n := 0
	if m.size > 0 && off < m.size {
		n = int(m.size - off)
		if n > len(p) {
			n = len(p)
		}
	}
	return n, io.EOF
}

func (m *mockEOFChunkReader) Interrupt() {}
func (m *mockEOFChunkReader) ApplyControl(ctrl swarm.ReaderSwarmControl) bool {
	return m.bp.Swap(ctrl.Backpressure) != ctrl.Backpressure
}
func (m *mockEOFChunkReader) ClearControl()                                                     { m.bp.Store(false) }
func (m *mockEOFChunkReader) IsBackpressure() bool                                              { return m.bp.Load() }
func (m *mockEOFChunkReader) ResetShield()                                                      {}
func (m *mockEOFChunkReader) SetDeadlineState(playerOff int64, demandRate float64, paused bool) {}
func (m *mockEOFChunkReader) SetPieceLen(n int64)                                               {}
func (m *mockEOFChunkReader) PieceLen() int64                                                   { return 0 }
func (m *mockEOFChunkReader) UpdatePriorityWindow(playhead, warmupCov, pumpOff, fileLen int64)  {}
func (m *mockEOFChunkReader) Close() error                                                      { return nil }

func TestPump_RestartAfterEOFAndStop(t *testing.T) {
	for iter := 0; iter < 10; iter++ {
		reader := &mockEOFChunkReader{size: 1024}
		pump := NewPump(PumpConfig{
			Path:   "/movies/test_eof.mkv",
			Size:   1024,
			Reader: reader,
		})
		pump.Start()

		deadline := time.Now().Add(2 * time.Second)
		for !pump.ReachedEOF() {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for pump to reach EOF")
			}
			time.Sleep(2 * time.Millisecond)
		}

		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			pump.InterruptAndSeek(0)
		}()

		go func() {
			defer wg.Done()
			pump.Stop()
		}()

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("deadlock during concurrent InterruptAndSeek and Stop")
		}

		pump.Stop()
	}
}

func TestManager_ThrottleStatusDeterministic(t *testing.T) {
	mgr := NewManager(ManagerConfig{})
	defer mgr.Close()

	bgHardStop := NewPump(PumpConfig{Path: "/movies/bg_scan.mkv"})
	bgHardStop.swarmThrottleEngaged.Store(true)
	bgHardStop.lastThrottlePct.Store(-100)

	liveFill := NewPump(PumpConfig{
		Path:        "/movies/live_b.mkv",
		IsConfirmed: func() bool { return true },
	})
	liveFill.swarmThrottleEngaged.Store(true)
	liveFill.lastThrottlePct.Store(40)

	liveBrake := NewPump(PumpConfig{
		Path:        "/movies/live_a.mkv",
		IsConfirmed: func() bool { return true },
	})
	liveBrake.swarmThrottleEngaged.Store(true)
	liveBrake.lastThrottlePct.Store(-20)

	mgr.mu.Lock()
	mgr.getOrCreatePathLocked(bgHardStop.Path()).pump = bgHardStop
	mgr.getOrCreatePathLocked(liveFill.Path()).pump = liveFill
	mgr.mu.Unlock()

	// Watching player must always beat a non-watching hard-stopped pump.
	for i := 0; i < 100; i++ {
		eng, pct := mgr.ThrottleStatus()
		if !eng || pct != 40 {
			t.Fatalf("iter %d: expected (true, 40), got (%v, %d)", i, eng, pct)
		}
	}

	// Among two watching streams, stronger throttle (-20 < +40) must win deterministically.
	mgr.mu.Lock()
	mgr.getOrCreatePathLocked(liveBrake.Path()).pump = liveBrake
	mgr.mu.Unlock()

	for i := 0; i < 100; i++ {
		eng, pct := mgr.ThrottleStatus()
		if !eng || pct != -20 {
			t.Fatalf("iter %d: expected (true, -20), got (%v, %d)", i, eng, pct)
		}
	}

	// Clear paths before mgr.Close() since these pumps were never started.
	mgr.mu.Lock()
	clear(mgr.state.paths)
	mgr.mu.Unlock()
}

func TestManager_SetReadAheadConfigLiveUpdatesPump(t *testing.T) {
	mgr := NewManager(ManagerConfig{})
	defer mgr.Close()

	p := NewPump(PumpConfig{
		Path:            "/movies/live_cfg.mkv",
		ReadAheadBudget: 128 << 20,
		RewindGuardPct:  15,
		IsConfirmed:     func() bool { return true },
	})
	mgr.mu.Lock()
	mgr.getOrCreatePathLocked(p.Path()).pump = p
	mgr.mu.Unlock()
	defer func() {
		mgr.mu.Lock()
		delete(mgr.state.paths, p.Path())
		mgr.mu.Unlock()
	}()

	initialLead := p.leadLimitBytes()

	mgr.SetReadAheadConfig(320<<20, 20)
	if got := p.ReadAheadBudget(); got != 320<<20 {
		t.Fatalf("expected pump budget 320MB, got %d", got)
	}
	if got := p.RewindGuardPct(); got != 20 {
		t.Fatalf("expected pump rewindPct 20, got %d", got)
	}
	expandedLead := p.leadLimitBytes()
	if expandedLead <= initialLead {
		t.Fatalf("expected expanded lead (%d) > initial lead (%d)", expandedLead, initialLead)
	}

	mgr.SetReadAheadConfig(96<<20, 10)
	shrunkLead := p.leadLimitBytes()
	if shrunkLead >= initialLead {
		t.Fatalf("expected shrunk lead (%d) < initial lead (%d)", shrunkLead, initialLead)
	}

	sess := NewFileSession(SessionConfig{
		Path:     "/movies/live_sess.mkv",
		Budget:   128 << 20,
		LazyPump: true,
	}, mgr)
	defer sess.Close()
	if got := sess.effectiveBudget(); got != 96<<20 {
		t.Fatalf("expected session effectiveBudget 96MB, got %d", got)
	}
}

func TestManager_CommitPlayerPosition_TailRules(t *testing.T) {
	const (
		path     = "/movies/tail_commit.mkv"
		fileSize = int64(9749 << 20)
		tailOff  = int64(9745 << 20)
		midOff   = int64(4000 << 20)
	)
	ram := cache.NewRAM(16<<20, 816<<20, logging.New("test-ram"))
	store := cache.NewStore(ram, nil)
	store.SetRewindProtectionPct(15)
	mgr := NewManager(ManagerConfig{Cache: store})
	defer mgr.Close()

	// Isolated tail probe from mid-file must not advance publishedPosition.
	mgr.commitPlayerPosition(path, midOff, fileSize, false)
	probe := &testPlayerSource{
		path:         path,
		isPlayer:     true,
		tailPlayback: false,
		offset:       tailOff,
		lastActivity: time.Now(),
		size:         fileSize,
		tier:         policy.TierConfirmed,
	}
	mgr.RegisterPlayerSource(probe)
	mgr.UnregisterPlayerSource(probe)
	if pos, ok := mgr.publishedPosition(path); !ok || pos != midOff {
		t.Fatalf("isolated tail probe overwrote position: ok=%v pos=%dMB, want %dMB", ok, pos>>20, midOff>>20)
	}

	// Confirmed tail playback must commit the tail offset on both PlayerOffset and UnregisterPlayerSource.
	tailSrc := &testPlayerSource{
		path:         path,
		isPlayer:     true,
		tailPlayback: true,
		offset:       tailOff - 2<<20,
		lastActivity: time.Now(),
		size:         fileSize,
		tier:         policy.TierConfirmed,
	}
	mgr.RegisterPlayerSource(tailSrc)
	if off, ok := mgr.PlayerOffset(path); !ok || off != tailOff-2<<20 {
		t.Fatalf("PlayerOffset = (%dMB, %v), want (%dMB, true)", off>>20, ok, (tailOff-2<<20)>>20)
	}
	if pos, ok := mgr.publishedPosition(path); !ok || pos != tailOff-2<<20 {
		t.Fatalf("publishedPosition after PlayerOffset = (%dMB, %v), want (%dMB, true)", pos>>20, ok, (tailOff-2<<20)>>20)
	}
	tailSrc.offset = tailOff
	mgr.UnregisterPlayerSource(tailSrc)
	if pos, ok := mgr.publishedPosition(path); !ok || pos != tailOff {
		t.Fatalf("publishedPosition after UnregisterPlayerSource = (%dMB, %v), want (%dMB, true)", pos>>20, ok, tailOff>>20)
	}

	// Progression from near-tail (within rewindWindow + tailZone of EOF) commits even when allowTail=false.
	const nearTailPath = "/movies/near_tail_commit.mkv"
	nearPos := fileSize - 32<<20 - 16<<20
	mgr.commitPlayerPosition(nearTailPath, nearPos, fileSize, false)
	mgr.commitPlayerPosition(nearTailPath, tailOff, fileSize, false)
	if pos, ok := mgr.publishedPosition(nearTailPath); !ok || pos != tailOff {
		t.Fatalf("near-tail progression failed to commit: ok=%v pos=%dMB, want %dMB", ok, pos>>20, tailOff>>20)
	}
}

func TestManager_GraceFreezesRemainingWhileRefsHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := NewManager(ManagerConfig{})
		defer mgr.Close()

		const path = "/movies/frozen_grace.mkv"
		p, _, err := mgr.AcquireOrAttach(PumpConfig{
			Path:            path,
			Hash:            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			FileID:          1,
			Size:            512 << 20,
			ReadAheadBudget: 64 << 20,
			Reader:          &mockControlChunkReader{},
			IsConfirmed:     func() bool { return true },
		})
		if err != nil {
			t.Fatalf("AcquireOrAttach failed: %v", err)
		}
		p.playerOff.Store(100 << 20)

		// Release handle -> enters 2m confirmed grace.
		mgr.ReleaseWithTier(path, policy.TierConfirmed)
		time.Sleep(30 * time.Second)
		if mgr.Get(path) == nil {
			t.Fatal("pump dropped prematurely after 30s of 2m grace")
		}

		// Re-open (Refs=1) and watch longer than the full grace duration without advancing.
		// A second concurrent handle opening while paused must not reset frozen remaining.
		mgr.HoldPath(path, p.Hash(), p.FileID())
		time.Sleep(70 * time.Second)
		mgr.HoldPath(path, p.Hash(), p.FileID())
		time.Sleep(70 * time.Second)
		if mgr.Get(path) == nil {
			t.Fatal("pump dropped while active handles were open")
		}

		// Release both handles without progress: ~1m30s must still remain.
		mgr.ReleaseWithTier(path, policy.TierConfirmed)
		mgr.ReleaseWithTier(path, policy.TierConfirmed)
		synctest.Wait()
		if mgr.Get(path) == nil {
			t.Fatal("grace leaked wall-clock time while handles were open (instant drop on resume)")
		}

		time.Sleep(60 * time.Second)
		if mgr.Get(path) == nil {
			t.Fatal("grace expired early; expected ~30s remaining")
		}

		// Churning handles without progress must still consume the remaining Refs==0 budget.
		time.Sleep(35 * time.Second)
		synctest.Wait()
		if mgr.Get(path) != nil {
			t.Fatal("expected grace to expire after unpaused time exceeded 2m total")
		}
	})
}
