package stream

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strata/internal/cache"
	"strata/internal/policy"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

type deadlineCall struct {
	playerOff  int64
	demandRate float64
	paused     bool
}

type mockControlChunkReader struct {
	mu sync.Mutex

	bp atomic.Bool

	resetShieldCalls atomic.Int32
	interruptCalls   atomic.Int32
	readAtCalls      atomic.Int32

	controls  []swarm.ReaderSwarmControl
	deadlines []deadlineCall

	readAtFn func(p []byte, off int64) (int, error)
}

func (m *mockControlChunkReader) ReadAt(p []byte, off int64) (int, error) {
	m.readAtCalls.Add(1)
	if m.readAtFn != nil {
		return m.readAtFn(p, off)
	}
	return len(p), nil
}

func (m *mockControlChunkReader) Interrupt() {
	m.interruptCalls.Add(1)
}

func (m *mockControlChunkReader) ApplyControl(ctrl swarm.ReaderSwarmControl) bool {
	changed := m.bp.Swap(ctrl.Backpressure) != ctrl.Backpressure
	m.mu.Lock()
	m.controls = append(m.controls, ctrl)
	m.mu.Unlock()
	return changed
}

func (m *mockControlChunkReader) ClearControl() {
	m.bp.Store(false)
}

func (m *mockControlChunkReader) IsBackpressure() bool {
	return m.bp.Load()
}

func (m *mockControlChunkReader) ResetShield() {
	m.resetShieldCalls.Add(1)
}

func (m *mockControlChunkReader) SetDeadlineState(playerOff int64, demandRate float64, paused bool) {
	m.mu.Lock()
	m.deadlines = append(m.deadlines, deadlineCall{
		playerOff:  playerOff,
		demandRate: demandRate,
		paused:     paused,
	})
	m.mu.Unlock()
}

func (m *mockControlChunkReader) SetPieceLen(n int64)                                              {}
func (m *mockControlChunkReader) PieceLen() int64                                                  { return 0 }
func (m *mockControlChunkReader) UpdatePriorityWindow(playhead, warmupCov, pumpOff, fileLen int64) {}
func (m *mockControlChunkReader) Close() error                                                     { return nil }

func (m *mockControlChunkReader) lastControl() (swarm.ReaderSwarmControl, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.controls) == 0 {
		return swarm.ReaderSwarmControl{}, false
	}
	return m.controls[len(m.controls)-1], true
}

func (m *mockControlChunkReader) lastDeadline() (deadlineCall, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.deadlines) == 0 {
		return deadlineCall{}, false
	}
	return m.deadlines[len(m.deadlines)-1], true
}

func TestPump_InterruptAndSeekAndBackwardReanchor_DoNotResetShield(t *testing.T) {
	var seenHighOff atomic.Bool
	var seenLowAfterHigh atomic.Bool
	const seekTarget = int64(128 << 20)

	rd := &mockControlChunkReader{}
	rd.readAtFn = func(p []byte, off int64) (int, error) {
		if off >= seekTarget {
			seenHighOff.Store(true)
		} else if seenHighOff.Load() && off == 0 {
			seenLowAfterHigh.Store(true)
		}
		return len(p), nil
	}

	p := NewPump(PumpConfig{
		Path:            "/movies/reanchor_shield.mkv",
		Size:            512 << 20,
		ReadAheadBudget: 64 << 20,
		Reader:          rd,
		IsConfirmed:     func() bool { return true },
	})
	p.Start()
	defer p.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for rd.readAtCalls.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for initial ReadAt")
		}
		time.Sleep(2 * time.Millisecond)
	}

	// 1. InterruptAndSeek forward must NOT call ResetShield.
	p.InterruptAndSeek(seekTarget)
	deadline = time.Now().Add(2 * time.Second)
	for !seenHighOff.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for pump to read at forward seek target")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if got := rd.resetShieldCalls.Load(); got != 0 {
		t.Fatalf("expected 0 ResetShield calls after InterruptAndSeek, got %d", got)
	}

	// 2. Move player back to 0 so offset (128MB) > playerOff (0) + budget (64MB),
	// triggering ReanchorBackward; this must NOT call ResetShield either.
	p.UpdatePlayerOffset(0)
	p.Wake()
	deadline = time.Now().Add(2 * time.Second)
	for !seenLowAfterHigh.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for ReanchorBackward to offset 0")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if got := rd.resetShieldCalls.Load(); got != 0 {
		t.Fatalf("expected 0 ResetShield calls after ReanchorBackward, got %d", got)
	}
}

type blockingInterruptReader struct {
	mockControlChunkReader
	enteredOnce   sync.Once
	enteredCh     chan struct{}
	unblockOnce   sync.Once
	unblockCh     chan struct{}
	unblockedOnce sync.Once
	unblockedCh   chan struct{}
}

func (b *blockingInterruptReader) Interrupt() {
	b.mockControlChunkReader.Interrupt()
	b.unblockOnce.Do(func() { close(b.unblockCh) })
}

func TestPump_StarvationRevival_InterruptsReadAndResetsShield(t *testing.T) {
	rd := &blockingInterruptReader{
		enteredCh:   make(chan struct{}),
		unblockCh:   make(chan struct{}),
		unblockedCh: make(chan struct{}),
	}
	var firstRead atomic.Bool
	rd.readAtFn = func(p []byte, off int64) (int, error) {
		if firstRead.CompareAndSwap(false, true) {
			rd.enteredOnce.Do(func() { close(rd.enteredCh) })
			<-rd.unblockCh
			rd.unblockedOnce.Do(func() { close(rd.unblockedCh) })
			return 0, swarm.ErrInterrupted
		}
		return len(p), nil
	}

	p := NewPump(PumpConfig{
		Path:        "/movies/starvation_revival.mkv",
		Size:        256 << 20,
		Reader:      rd,
		IsConfirmed: func() bool { return true },
	})
	p.Start()
	defer p.Stop()

	select {
	case <-rd.enteredCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for pump to enter blocked ReadAt")
	}

	// Simulate pre-existing braking/backpressure/rate limit before revival.
	rd.ApplyControl(swarm.ReaderSwarmControl{
		RateLimitKB:  500,
		Braking:      true,
		Backpressure: true,
		Priority:     true,
	})

	// Seed watchdog 10s in the past at (0, 0), then advance player to 12MB (pump stuck at 0).
	p.watchdogMu.Lock()
	p.watchdog.Reset()
	p.watchdog.Record(time.Now().Add(-10*time.Second), 0, 0)
	p.watchdogMu.Unlock()

	p.UpdatePlayerOffset(12 << 20)

	select {
	case <-rd.unblockedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for starvation revival Interrupt to unblock ReadAt")
	}

	if got := rd.resetShieldCalls.Load(); got == 0 {
		t.Fatal("expected starvation revival to call ResetShield()")
	}
	if got := rd.interruptCalls.Load(); got == 0 {
		t.Fatal("expected starvation revival to call Interrupt()")
	}
	last, ok := rd.lastControl()
	if !ok {
		t.Fatal("expected ApplyControl to have been called on starvation revival")
	}
	if last.Backpressure || last.Braking || last.RateLimitKB != 0 || !last.Priority {
		t.Fatalf("expected starvation revival control {RateLimitKB:0 Braking:false Backpressure:false Priority:true}, got %+v", last)
	}
}

func TestPump_HardStop_ContinuesSyncingPauseDeadlines(t *testing.T) {
	var isPaused atomic.Bool
	rd := &mockControlChunkReader{}

	p := NewPump(PumpConfig{
		Path:            "/movies/hardstop_pause.mkv",
		Size:            512 << 20,
		ReadAheadBudget: 32 << 20,
		Reader:          rd,
		IsConfirmed:     func() bool { return true },
		IsPaused:        func(bool) bool { return isPaused.Load() },
		PlayerRate:      func() float64 { return 2 << 20 },
	})
	p.Start()
	defer p.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for !rd.IsBackpressure() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for pump to reach HardStop")
		}
		time.Sleep(2 * time.Millisecond)
	}

	dlBefore, ok := rd.lastDeadline()
	if !ok || dlBefore.paused {
		t.Fatalf("expected initial HardStop deadline paused=false, got ok=%v %+v", ok, dlBefore)
	}

	// Flip IsPaused -> true while still in HardStop and trigger deadline sync.
	isPaused.Store(true)
	p.SyncDeadlineState()

	deadline = time.Now().Add(2 * time.Second)
	for {
		dl, ok := rd.lastDeadline()
		if ok && dl.paused {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for SetDeadlineState(..., true) in HardStop (last=%+v)", dl)
		}
		time.Sleep(2 * time.Millisecond)
	}

	if !rd.IsBackpressure() {
		t.Fatal("expected pump to remain in Backpressure/HardStop while paused at lead limit")
	}
}

func TestPump_ProgressiveStepsAndExactSeek(t *testing.T) {
	const (
		path        = "/movies/progressive_pump.mkv"
		fileSize    = int64(256 << 20)
		prefixBytes = int64(4 << 20)
		exactTarget = int64(33<<20 + 128<<10)
	)

	ram := cache.NewRAM(16<<20, 64<<20, logging.New("test-ram"))
	store := cache.NewStore(ram, nil)
	mgr := NewManager(ManagerConfig{Cache: store})
	defer mgr.Close()

	// Pre-populate [0, 4 MiB) in RAM so Pump skips the covered 1 MiB flight prefix.
	ram.Put(path, 0, prefixBytes-1, make([]byte, prefixBytes))

	type readReq struct {
		off int64
		len int64
	}
	var mu sync.Mutex
	var reqs []readReq
	step1Done := make(chan struct{})
	step3Entered := make(chan struct{})
	releaseStep3 := make(chan struct{})
	seekSeen := make(chan readReq, 4)

	var step1Once sync.Once
	var step3Once sync.Once
	var seekSeenOnce sync.Once

	rd := &mockControlChunkReader{}
	rd.readAtFn = func(p []byte, off int64) (int, error) {
		mu.Lock()
		reqs = append(reqs, readReq{off: off, len: int64(len(p))})
		mu.Unlock()

		for i := range p {
			p[i] = byte((off + int64(i)) & 0xff)
		}

		if off == prefixBytes {
			step1Once.Do(func() { close(step1Done) })
			return len(p), nil
		}
		if off == prefixBytes+pumpFillFirstStep {
			return len(p), nil
		}
		if off == prefixBytes+FlightChunkSize {
			step3Once.Do(func() {
				close(step3Entered)
				<-releaseStep3
			})
			return len(p), nil
		}
		if off >= 32<<20 {
			seekSeenOnce.Do(func() {
				seekSeen <- readReq{off: off, len: int64(len(p))}
			})
			return len(p), nil
		}
		time.Sleep(5 * time.Millisecond)
		return len(p), nil
	}

	p := NewPump(PumpConfig{
		Path:            path,
		Size:            fileSize,
		ReadAheadBudget: 64 << 20,
		Cache:           store,
		Manager:         mgr,
		Reader:          rd,
		IsConfirmed:     func() bool { return true },
	})
	p.Start()
	defer p.Stop()

	// Wait until steps 1 and 2 finish and step 3 has entered ReadAt.
	select {
	case <-step3Entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for pump substep 3")
	}

	// Verify first three reads skipped [0, 4 MiB) and aligned to FlightChunkSize: 512 KiB -> 512 KiB -> 1 MiB.
	mu.Lock()
	if len(reqs) < 3 {
		mu.Unlock()
		t.Fatalf("expected at least 3 ReadAt calls, got %d", len(reqs))
	}
	r0, r1, r2 := reqs[0], reqs[1], reqs[2]
	mu.Unlock()

	if r0.off != prefixBytes || r0.len != pumpFillFirstStep {
		t.Fatalf("step 1 = %+v, want {off:%d len:%d}", r0, prefixBytes, pumpFillFirstStep)
	}
	if r1.off != prefixBytes+pumpFillFirstStep || r1.len != FlightChunkSize-pumpFillFirstStep {
		t.Fatalf("step 2 = %+v, want {off:%d len:%d}", r1, prefixBytes+pumpFillFirstStep, FlightChunkSize-pumpFillFirstStep)
	}
	if r2.off != prefixBytes+FlightChunkSize || r2.len != pumpFillMaxStep {
		t.Fatalf("step 3 = %+v, want {off:%d len:%d}", r2, prefixBytes+FlightChunkSize, pumpFillMaxStep)
	}

	// Step 1's 512 KiB delta must already be committed in L1 RAM while step 3 is still blocked.
	if !ram.Covered(path, prefixBytes, prefixBytes+pumpFillFirstStep-1) {
		t.Fatal("expected progressive substep 1 data to be written to RAM before chunk completion")
	}

	// Verify waitForReady sees covered step 1 data immediately via flights registration.
	ready, _, timedOut := mgr.flights.waitForReady(context.Background(), path, prefixBytes, prefixBytes+pumpFillFirstStep, func() bool {
		return ram.Covered(path, prefixBytes, prefixBytes+pumpFillFirstStep-1)
	})
	if !ready || timedOut {
		t.Fatalf("expected waitForReady on step 1 delta to succeed immediately, ready=%v timedOut=%v", ready, timedOut)
	}

	close(releaseStep3)

	// InterruptAndSeek to unaligned exactTarget: Pump must jump to exactTarget without snapToChunk rollback.
	p.InterruptAndSeek(exactTarget)
	select {
	case sr := <-seekSeen:
		if sr.off != exactTarget || sr.len != pumpFillFirstStep {
			t.Fatalf("post-seek first ReadAt = %+v, want exact {off:%d len:%d}", sr, exactTarget, pumpFillFirstStep)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for exact seek ReadAt at %d (EffectiveOffset=%d)", exactTarget, p.EffectiveOffset())
	}
}

func TestPump_StoppedParksAndReleasesBackpressure(t *testing.T) {
	var isStopped atomic.Bool
	var isConfirmed atomic.Bool
	isConfirmed.Store(true)

	reader := &mockControlChunkReader{}
	pump := NewPump(PumpConfig{
		Path:   "/movies/park_test.mkv",
		Size:   100 * 1024 * 1024,
		Reader: reader,
		IsConfirmed: func() bool {
			return isConfirmed.Load()
		},
		IsStopped: func() bool {
			return isStopped.Load()
		},
	})
	pump.Start()
	defer pump.Stop()

	// 1. Wait for the pump to read the first chunk actively
	deadline := time.Now().Add(2 * time.Second)
	for reader.readAtCalls.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for pump to read initial chunk")
		}
		time.Sleep(2 * time.Millisecond)
	}

	// 2. Put pump in HardStop / backpressure: unconfirmed with 0 handles
	isConfirmed.Store(false)
	pump.DecRef()
	pump.Wake()

	deadline = time.Now().Add(2 * time.Second)
	for !reader.IsBackpressure() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for pump to engage backpressure")
		}
		time.Sleep(2 * time.Millisecond)
	}

	// 3. Pump in HardStop / backpressure receives isStopped = true + Wake()
	isStopped.Store(true)
	pump.Wake()

	// Verify ApplyControl releases backpressure and Interrupt() is called
	deadline = time.Now().Add(2 * time.Second)
	for {
		bp := reader.IsBackpressure()
		intr := reader.interruptCalls.Load()
		if !bp && intr > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for parking: bp=%v, intr=%d", bp, intr)
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Verify ReadAt is no longer called while parked
	readsWhileParked := reader.readAtCalls.Load()
	for i := 0; i < 5; i++ {
		pump.Wake()
		time.Sleep(5 * time.Millisecond)
	}
	if currentReads := reader.readAtCalls.Load(); currentReads != readsWhileParked {
		t.Fatalf("expected ReadAt not to be called while parked, got %d (was %d)", currentReads, readsWhileParked)
	}

	// Verify pump is still alive (has not exited)
	select {
	case <-pump.doneChan:
		t.Fatal("pump unexpectedly exited while parked")
	default:
	}

	// 4. Return isStopped = false + Wake(): pump resumes reading ReadAt
	isConfirmed.Store(true)
	pump.AddRef()
	isStopped.Store(false)
	pump.Wake()

	deadline = time.Now().Add(2 * time.Second)
	for reader.readAtCalls.Load() <= readsWhileParked {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for pump to resume reading after unparking")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestPump_PausedDoesNotExceedLeadLimitAndEngagesBackpressure(t *testing.T) {
	var maxOff atomic.Int64
	maxOff.Store(-1)
	rd := &mockControlChunkReader{
		readAtFn: func(p []byte, off int64) (int, error) {
			end := off + int64(len(p))
			for {
				cur := maxOff.Load()
				if end <= cur || maxOff.CompareAndSwap(cur, end) {
					break
				}
			}
			return len(p), nil
		},
	}

	// Budget 96MB, default chunk 16MB, rewind 24MB, 2*chunk slack 32MB -> leadLimit = 40MB.
	// Paused pump must stop at 32MB (since 32MB + 16MB > 40MB) and assert backpressure.
	p := NewPump(PumpConfig{
		Path:            "/movies/paused_limit.mkv",
		Size:            256 << 20,
		ReadAheadBudget: 96 << 20,
		Reader:          rd,
		IsConfirmed:     func() bool { return true },
		IsPaused:        func(bool) bool { return true },
	})
	p.UpdatePlayerOffset(0)
	p.Start()
	defer p.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for !rd.IsBackpressure() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for backpressure while paused (effOff=%dMB)", p.EffectiveOffset()>>20)
		}
		time.Sleep(2 * time.Millisecond)
	}

	if got := p.EffectiveOffset(); got != 32<<20 {
		t.Fatalf("paused pump EffectiveOffset = %dMB, want 32MB", got>>20)
	}
	if got := maxOff.Load(); got > 32<<20 {
		t.Fatalf("paused pump fetched past leadLimit: maxOff = %dMB, want <= 32MB", got>>20)
	}
}

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type testPlayerSource struct {
	path         string
	isPlayer     bool
	tailPlayback bool
	offset       int64
	lastActivity time.Time
	size         int64
	tier         policy.SessionTier
}

func (s *testPlayerSource) StreamPath() string          { return s.path }
func (s *testPlayerSource) IsPlayer() bool              { return s.isPlayer }
func (s *testPlayerSource) IsTailPlayback() bool        { return s.tailPlayback }
func (s *testPlayerSource) PlayerOffset() int64         { return s.offset }
func (s *testPlayerSource) LastActivity() time.Time     { return s.lastActivity }
func (s *testPlayerSource) FileSize() int64             { return s.size }
func (s *testPlayerSource) SessionTier() policy.SessionTier { return s.tier }

func TestPump_HasSafeBufferLeadNearEOF(t *testing.T) {
	const (
		path      = "/movies/eof_lead.mkv"
		fileSize  = int64(9749 << 20)
		playerOff = int64(9747 << 20)
	)
	ram := cache.NewRAM(16<<20, 64<<20, logging.New("test-ram"))
	store := cache.NewStore(ram, nil)
	ram.Put(path, playerOff, fileSize-1, make([]byte, fileSize-playerOff))

	p := NewPump(PumpConfig{
		Path:  path,
		Size:  fileSize,
		Cache: store,
	})
	if !p.hasSafeBufferLead(fileSize, playerOff) {
		t.Fatalf("expected hasSafeBufferLead to return true near EOF when remaining %dMB is cached", (fileSize-playerOff)>>20)
	}
	if !p.hasSafeBufferLead(fileSize, fileSize) {
		t.Fatal("expected hasSafeBufferLead to return true at exact EOF")
	}
	if p.hasSafeBufferLead(fileSize-1, playerOff) {
		t.Fatal("expected hasSafeBufferLead to return false when pump has not covered remaining bytes to EOF")
	}
}

func TestPump_AfterEOF_DoesNotReviveWatchdogAndCommitsTailPosition(t *testing.T) {
	const (
		path      = "/movies/eof_watchdog.mkv"
		fileSize  = int64(9749 << 20)
		playerOff = int64(9745 << 20)
	)
	logBuf := &lockedLogBuffer{}
	ram := cache.NewRAM(16<<20, 64<<20, logging.New("test-ram"))
	store := cache.NewStore(ram, nil)
	mgr := NewManager(ManagerConfig{
		Cache:  store,
		Logger: logging.New("test-mgr", logBuf),
	})
	defer mgr.Close()

	src := &testPlayerSource{
		path:         path,
		isPlayer:     true,
		tailPlayback: true,
		offset:       playerOff,
		lastActivity: time.Now(),
		size:         fileSize,
		tier:         policy.TierConfirmed,
	}
	mgr.RegisterPlayerSource(src)
	defer mgr.UnregisterPlayerSource(src)

	rd := &mockControlChunkReader{}
	p := NewPump(PumpConfig{
		Path:        path,
		Size:        fileSize,
		Cache:       store,
		Manager:     mgr,
		Reader:      rd,
		IsConfirmed: func() bool { return true },
	})
	p.downloadOff.Store(fileSize)
	p.mu.Lock()
	p.teardown.reachedEOF = true
	p.mu.Unlock()

	p.watchdogMu.Lock()
	p.watchdog.Reset()
	p.watchdog.Record(time.Now().Add(-90*time.Second), fileSize, playerOff-20<<20)
	p.watchdogMu.Unlock()

	shouldRevive, isStarving, _, _ := p.evaluateStarvation(time.Now(), fileSize, playerOff)
	if shouldRevive || isStarving {
		t.Fatalf("expected evaluateStarvation at EOF to return (false, false), got (%v, %v)", shouldRevive, isStarving)
	}

	p.UpdatePlayerOffset(playerOff)

	if got := rd.interruptCalls.Load(); got != 0 {
		t.Fatalf("expected 0 Interrupt calls after EOF, got %d", got)
	}
	if got := rd.resetShieldCalls.Load(); got != 0 {
		t.Fatalf("expected 0 ResetShield calls after EOF, got %d", got)
	}
	if strings.Contains(logBuf.String(), "[StarvationWatchdog] Revival") {
		t.Fatalf("unexpected watchdog revival log after EOF: %s", logBuf.String())
	}
	pos, ok := mgr.publishedPosition(path)
	if !ok || pos != playerOff {
		t.Fatalf("expected publishedPosition=%dMB after EOF tail read, got ok=%v pos=%dMB", playerOff>>20, ok, pos>>20)
	}
}

func TestPump_BackpressureOffUnconstrainedLog(t *testing.T) {
	logBuf := &lockedLogBuffer{}
	mgr := NewManager(ManagerConfig{
		Logger: logging.New("test-mgr", logBuf),
	})
	defer mgr.Close()

	rd := &mockControlChunkReader{}
	rd.bp.Store(true)

	p := NewPump(PumpConfig{
		Path:            "/movies/bp_off_log.mkv",
		Size:            1024 << 20,
		ReadAheadBudget: 256 << 20,
		Manager:         mgr,
		Reader:          rd,
		IsConfirmed:     func() bool { return true },
	})
	p.UpdatePlayerOffset(0)
	p.downloadOff.Store(16 << 20)
	p.reconcileSwarm(time.Now(), 16<<20, false)

	got := logBuf.String()
	if !strings.Contains(got, "[SwarmBackpressure] OFF") || !strings.Contains(got, "(unconstrained)") {
		t.Fatalf("expected unconstrained SwarmBackpressure OFF log, got: %q", got)
	}
	if strings.Contains(got, "+0%, cap 0 KB/s") {
		t.Fatalf("unexpected zero throttle suffix in log: %q", got)
	}
}
