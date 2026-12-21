package stream

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"strata/internal/cache"
	"strata/internal/policy"
	"strata/pkg/logging"
)

func TestL2BurstPace(t *testing.T) {
	n := 16 * 1024 * 1024 // 16 MB chunk
	releaseLimit := int64(100 * 1024 * 1024)

	// 1. Cold buffer (< minLead): must return 0
	coldLead := l2PaceMinLead - 1
	paceCold := l2BurstPace(n, 1*time.Millisecond, policy.ThrottleDecision{}, coldLead, releaseLimit, false)
	if paceCold != 0 {
		t.Errorf("expected 0 for cold buffer (lead=%d, minLead=%d), got %v", coldLead, l2PaceMinLead, paceCold)
	}

	// 1b. Cold buffer when releaseLimit < l2PaceMinLead
	smallRelease := int64(30 * 1024 * 1024)
	paceSmallRelease := l2BurstPace(n, 1*time.Millisecond, policy.ThrottleDecision{}, smallRelease-1, smallRelease, false)
	if paceSmallRelease != 0 {
		t.Errorf("expected 0 for small release cold buffer, got %v", paceSmallRelease)
	}

	// 2. isStarving: must return 0
	warmLead := int64(150 * 1024 * 1024)
	paceStarving := l2BurstPace(n, 1*time.Millisecond, policy.ThrottleDecision{}, warmLead, releaseLimit, true)
	if paceStarving != 0 {
		t.Errorf("expected 0 when isStarving=true, got %v", paceStarving)
	}

	// 3. Network read (readDur >= 25ms): must return 0
	paceNet25 := l2BurstPace(n, 25*time.Millisecond, policy.ThrottleDecision{}, warmLead, releaseLimit, false)
	if paceNet25 != 0 {
		t.Errorf("expected 0 when readDur >= 25ms, got %v", paceNet25)
	}
	paceNet50 := l2BurstPace(n, 50*time.Millisecond, policy.ThrottleDecision{}, warmLead, releaseLimit, false)
	if paceNet50 != 0 {
		t.Errorf("expected 0 when readDur >= 25ms, got %v", paceNet50)
	}

	// 4. Fast L2 hit with active throttle: must clamp to l2PaceMax (250ms)
	// targetDur for 16MB at 1000 KB/s is ~16.384s, way above 250ms
	throttledDecision := policy.ThrottleDecision{Engaged: true, RateLimitKB: 1000}
	paceThrottled := l2BurstPace(n, 1*time.Millisecond, throttledDecision, warmLead, releaseLimit, false)
	if paceThrottled != l2PaceMax {
		t.Errorf("expected l2PaceMax (%v) on fast L2 hit with throttle, got %v", l2PaceMax, paceThrottled)
	}

	// 4b. Fast L2 hit with high RateLimitKB where targetDur <= readDur: must return 0
	highRateDecision := policy.ThrottleDecision{Engaged: true, RateLimitKB: 20_000_000}
	paceHighRate := l2BurstPace(n, 5*time.Millisecond, highRateDecision, warmLead, releaseLimit, false)
	if paceHighRate != 0 {
		t.Errorf("expected 0 when targetDur <= readDur, got %v", paceHighRate)
	}

	// 5. Fast L2 hit without throttle: must return l2PaceUnconstrained - readDur
	unconstrainedDecision := policy.ThrottleDecision{Engaged: false, RateLimitKB: 0}
	fastDur := 5 * time.Millisecond
	paceUnconstrained := l2BurstPace(n, fastDur, unconstrainedDecision, warmLead, releaseLimit, false)
	expectedUnconstrained := l2PaceUnconstrained - fastDur
	if paceUnconstrained != expectedUnconstrained {
		t.Errorf("expected %v on unconstrained fast L2 hit, got %v", expectedUnconstrained, paceUnconstrained)
	}

	// 6. n <= 0 check
	paceZeroN := l2BurstPace(0, 1*time.Millisecond, throttledDecision, warmLead, releaseLimit, false)
	if paceZeroN != 0 {
		t.Errorf("expected 0 for n=0, got %v", paceZeroN)
	}
}

func TestShouldApplyRateLimit(t *testing.T) {
	// 1. Initial call (lastKB = -1): always true
	if !shouldApplyRateLimit(-1, 0) {
		t.Errorf("expected true for lastKB=-1, nextKB=0")
	}
	if !shouldApplyRateLimit(-1, 500) {
		t.Errorf("expected true for lastKB=-1, nextKB=500")
	}

	// 2. Exact equality: always false
	if shouldApplyRateLimit(500, 500) {
		t.Errorf("expected false for exact match 500 == 500")
	}
	if shouldApplyRateLimit(0, 0) {
		t.Errorf("expected false for exact match 0 == 0")
	}

	// 3. Transitions 0 <-> non-zero: always true
	if !shouldApplyRateLimit(0, 100) {
		t.Errorf("expected true for transition 0 -> 100")
	}
	if !shouldApplyRateLimit(100, 0) {
		t.Errorf("expected true for transition 100 -> 0")
	}

	// 4. Minor jitter suppression (< 5% and < 16 KB/s)
	// Large base: lastKB = 1000. 5% is 50 KB/s (tol = 50).
	// Delta 30 KB/s is 3% (< 50) -> must be suppressed
	if shouldApplyRateLimit(1000, 1030) {
		t.Errorf("expected false (suppress jitter) for 1000 -> 1030 (delta=30, tol=50)")
	}
	if shouldApplyRateLimit(1000, 970) {
		t.Errorf("expected false (suppress jitter) for 1000 -> 970 (delta=30, tol=50)")
	}

	// Small base: lastKB = 200. lastKB/20 = 10 < 16, so tol = 16 KB/s.
	// Delta 10 KB/s (< 16) -> must be suppressed
	if shouldApplyRateLimit(200, 210) {
		t.Errorf("expected false (suppress jitter) for 200 -> 210 (delta=10, tol=16)")
	}
	if shouldApplyRateLimit(200, 190) {
		t.Errorf("expected false (suppress jitter) for 200 -> 190 (delta=10, tol=16)")
	}

	// 5. Significant change (>= 5% or >= 16 KB/s)
	// Large base: delta 55 KB/s >= 50
	if !shouldApplyRateLimit(1000, 1055) {
		t.Errorf("expected true for significant change 1000 -> 1055 (delta=55, tol=50)")
	}
	if !shouldApplyRateLimit(1000, 945) {
		t.Errorf("expected true for significant change 1000 -> 945 (delta=55, tol=50)")
	}

	// Small base: delta 16 KB/s >= 16
	if !shouldApplyRateLimit(200, 216) {
		t.Errorf("expected true for change meeting floor tol 200 -> 216 (delta=16, tol=16)")
	}
	if !shouldApplyRateLimit(200, 184) {
		t.Errorf("expected true for change meeting floor tol 200 -> 184 (delta=16, tol=16)")
	}
}

func TestNextPumpSubstepEnd_MultiFileOffsetAlignment(t *testing.T) {
	const pieceLen = int64(2 << 20)      // 2 MiB
	const fileOffset = int64(1536 << 10) // 1.5 MiB (unaligned: 512 KiB before next piece boundary)
	const stepSize = int64(1 << 20)      // 1 MiB
	const fileEnd = int64(8 << 20)       // 8 MiB

	// At file offset 0 -> torPos = 1.5 MiB -> next piece boundary is at +512 KiB.
	if got := nextPumpSubstepEnd(0, fileEnd, stepSize, pieceLen, fileOffset); got != 512<<10 {
		t.Fatalf("offset=0 with fileOffset=1.5MiB: got %d, want %d", got, 512<<10)
	}

	// Now at file offset 512 KiB (torPos = 2 MiB, exact piece start) -> aligns to FlightChunkSize grid boundary (1 MiB).
	if got := nextPumpSubstepEnd(512<<10, fileEnd, stepSize, pieceLen, fileOffset); got != 1<<20 {
		t.Fatalf("offset=512KiB on piece boundary: got %d, want %d", got, 1<<20)
	}

	// At file offset 1 MiB (torPos = 2.5 MiB, 1.5 MiB before piece boundary, 1 MiB before FlightChunkSize grid) -> full 1 MiB step allowed.
	if got := nextPumpSubstepEnd(1<<20, fileEnd, stepSize, pieceLen, fileOffset); got != 2<<20 {
		t.Fatalf("offset=1MiB with fileOffset=1.5MiB: got %d, want %d", got, 2<<20)
	}

	// At file offset 2 MiB (torPos = 3.5 MiB) -> 512 KiB before next piece boundary at 4 MiB.
	if got := nextPumpSubstepEnd(2<<20, fileEnd, stepSize, pieceLen, fileOffset); got != 2560<<10 {
		t.Fatalf("offset=2MiB with fileOffset=1.5MiB: got %d, want %d", got, 2560<<10)
	}

	// Clamp to fileEnd when fileEnd is nearer than piece boundary.
	if got := nextPumpSubstepEnd(0, 256<<10, stepSize, pieceLen, fileOffset); got != 256<<10 {
		t.Fatalf("offset=0 with fileEnd=256KiB: got %d, want %d", got, 256<<10)
	}
}

func TestPump_SkipCoveredChunksCoalescesThrottleReconcile(t *testing.T) {
	const (
		path        = "/movies/skip_coalesce.mkv"
		fileSize    = int64(512 << 20)
		coveredSize = int64(128 << 20) // 8 * 16 MiB chunks
	)

	logBuf := &lockedLogBuffer{}
	ram := cache.NewRAM(16<<20, 256<<20, logging.New("test-ram"))
	store := cache.NewStore(ram, nil)
	mgr := NewManager(ManagerConfig{
		Cache:  store,
		Logger: logging.New("test-mgr", logBuf),
	})
	defer mgr.Close()

	ram.Put(path, 0, coveredSize-1, make([]byte, coveredSize))

	firstReadCh := make(chan int64, 1)
	releaseRead := make(chan struct{})
	var firstOnce sync.Once
	rd := &mockControlChunkReader{
		readAtFn: func(p []byte, off int64) (int, error) {
			firstOnce.Do(func() { firstReadCh <- off })
			<-releaseRead
			return 0, context.Canceled
		},
	}

	p := NewPump(PumpConfig{
		Path:            path,
		Size:            fileSize,
		ReadAheadBudget: 256 << 20,
		Cache:           store,
		Manager:         mgr,
		Reader:          rd,
		IsConfirmed:     func() bool { return true },
		PlayerRate:      func() float64 { return 1 << 20 },
	})
	p.UpdatePlayerOffset(0)
	p.Start()
	defer func() {
		close(releaseRead)
		p.Stop()
	}()

	var firstOff int64
	select {
	case firstOff = <-firstReadCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first ReadAt after covered skip")
	}

	if firstOff != coveredSize {
		t.Fatalf("first ReadAt offset = %dMB, want %dMB", firstOff>>20, coveredSize>>20)
	}

	rd.mu.Lock()
	ctrlCalls := len(rd.controls)
	rd.mu.Unlock()
	if ctrlCalls != 1 {
		t.Fatalf("expected ApplyControl called once before first ReadAt, got %d", ctrlCalls)
	}

	throttleLines := 0
	for _, line := range strings.Split(logBuf.String(), "\n") {
		if strings.Contains(line, "[SwarmThrottle]") {
			throttleLines++
		}
	}
	if throttleLines > 1 {
		t.Fatalf("expected <= 1 [SwarmThrottle] log line, got %d:\n%s", throttleLines, logBuf.String())
	}
}

func TestPump_SwarmThrottleInfoLogsOnlyModeTransitions(t *testing.T) {
	prevDebug := logging.IsDebug()
	defer logging.SetDebug(prevDebug)

	runSequence := func(debug bool) string {
		logging.SetDebug(debug)
		logBuf := &lockedLogBuffer{}
		mgr := NewManager(ManagerConfig{
			Logger: logging.New("test-mgr", logBuf),
		})
		defer mgr.Close()

		rd := &mockControlChunkReader{}
		const chunkSize = int64(16 << 20)
		p := NewPump(PumpConfig{
			Path:            "/movies/throttle_modes.mkv",
			Size:            2 << 30,
			ReadAheadBudget: 816 << 20,
			Manager:         mgr,
			Reader:          rd,
			IsConfirmed:     func() bool { return true },
			PlayerRate:      func() float64 { return 2 << 20 },
		})
		p.UpdatePlayerOffset(0)
		leadLimit, _ := p.leadLimits(chunkSize, 2<<20)

		ratios := []float64{
			0.20, // unconstrained
			0.38, // engaged (+70%)
			0.46, // engaged (+50%, intermediate)
			0.54, // engaged (+30%, intermediate)
			0.73, // braking (-20%)
			0.85, // braking (-50%, intermediate)
			1.00, // backpressure ON
			0.50, // backpressure OFF (+40%)
			0.20, // unconstrained
		}
		now := time.Now()
		for _, ratio := range ratios {
			p.downloadOff.Store(int64(float64(leadLimit) * ratio))
			p.reconcileSwarm(now, chunkSize, false)
		}
		return logBuf.String()
	}

	infoLog := runSequence(false)
	for _, want := range []string{
		"[SwarmThrottle] +70%",
		"[SwarmThrottle] -20%",
		"[SwarmBackpressure] ON",
		"[SwarmBackpressure] OFF",
		"(applying SwarmThrottle +40%",
		"[SwarmThrottle] unconstrained",
	} {
		if !strings.Contains(infoLog, want) {
			t.Fatalf("expected INFO log to contain %q, got:\n%s", want, infoLog)
		}
	}
	for _, forbid := range []string{
		"[SwarmThrottle] +50%",
		"[SwarmThrottle] +30%",
		"[SwarmThrottle] -50%",
		"[SwarmThrottle] +40%",
	} {
		if strings.Contains(infoLog, forbid) {
			t.Fatalf("expected INFO log NOT to contain %q, got:\n%s", forbid, infoLog)
		}
	}

	debugLog := runSequence(true)
	for _, want := range []string{
		"[SwarmThrottle] +50%",
		"[SwarmThrottle] +30%",
		"[SwarmThrottle] -50%",
	} {
		if !strings.Contains(debugLog, want) {
			t.Fatalf("expected DEBUG log to contain %q, got:\n%s", want, debugLog)
		}
	}
}
