package policy

import "testing"

func TestClassifySeek(t *testing.T) {
	const budget = int64(208 * 1024 * 1024)

	// A new handle has no previous position: the resume path decides.
	if kind := ClassifySeek(-1, 500*1024*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek for a new handle, got %v", kind)
	}
	if kind := ClassifySeek(0, 500*1024*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek for a new handle, got %v", kind)
	}

	// The header read of a file is never a seek.
	if kind := ClassifySeek(100*1024*1024, 0, budget); kind != SeekNone {
		t.Fatalf("expected no seek for a header read, got %v", kind)
	}

	// Sequential and small movements are not seeks.
	if kind := ClassifySeek(100*1024*1024, 100*1024*1024+128*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek for a sequential read, got %v", kind)
	}
	if kind := ClassifySeek(100*1024*1024, 150*1024*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek below the budget, got %v", kind)
	}
	if kind := ClassifySeek(150*1024*1024, 100*1024*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek for a small rewind, got %v", kind)
	}

	// A jump beyond the budget is a seek, in either direction.
	if kind := ClassifySeek(100*1024*1024, 400*1024*1024, budget); kind != SeekForward {
		t.Fatalf("expected a forward seek, got %v", kind)
	}
	if kind := ClassifySeek(400*1024*1024, 100*1024*1024, budget); kind != SeekBackward {
		t.Fatalf("expected a backward seek, got %v", kind)
	}
}

// TestClassifyInitialRead verifies that the first read of a fresh handle
// is classified against the pump's position, with the same threshold as every
// other seek.
func TestClassifyInitialRead(t *testing.T) {
	const budget = int64(208 * 1024 * 1024)

	// The header of the file is never a seek.
	if kind := ClassifyInitialRead(0, 900*1024*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek for the header read, got %v", kind)
	}

	// A handle that opens next to the pump is the same playback continuing.
	if kind := ClassifyInitialRead(900*1024*1024, 900*1024*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek for a handle that opens at the pump's position, got %v", kind)
	}
	if kind := ClassifyInitialRead(915*1024*1024, 900*1024*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek for a handle that opens inside the budget, got %v", kind)
	}
	if kind := ClassifyInitialRead(885*1024*1024, 900*1024*1024, budget); kind != SeekNone {
		t.Fatalf("expected no seek for a handle that opens a little behind the pump, got %v", kind)
	}

	// A handle that opens far away from the pump is a genuine resume.
	if kind := ClassifyInitialRead(1500*1024*1024, 900*1024*1024, budget); kind != SeekForward {
		t.Fatalf("expected a forward seek for a handle that opens beyond the budget, got %v", kind)
	}
	if kind := ClassifyInitialRead(100*1024*1024, 900*1024*1024, budget); kind != SeekBackward {
		t.Fatalf("expected a backward seek for a handle that opens far behind the pump, got %v", kind)
	}

	// An unknown pump position is compared against the beginning of the file.
	if kind := ClassifyInitialRead(500*1024*1024, -1, 512*1024*1024); kind != SeekNone {
		t.Fatalf("expected no seek below the budget, got %v", kind)
	}
	if kind := ClassifyInitialRead(500*1024*1024, -1, budget); kind != SeekForward {
		t.Fatalf("expected a forward seek beyond the budget, got %v", kind)
	}
}

// TestStickyPlayerOffset verifies that the published
// player position does not walk backwards inside the rewind window.
func TestStickyPlayerOffset(t *testing.T) {
	const window = int64(38 * 1024 * 1024)

	// A movement inside the window keeps the position.
	if got := StickyPlayerOffset(984*1024*1024, 999*1024*1024, window); got != 999*1024*1024 {
		t.Fatalf("expected the position to stay at 999MB, got %dMB", got>>20)
	}

	// A movement beyond the window is a rewind: the position follows the player.
	if got := StickyPlayerOffset(900*1024*1024, 999*1024*1024, window); got != 900*1024*1024 {
		t.Fatalf("expected the position to follow the rewind to 900MB, got %dMB", got>>20)
	}

	// A forward movement always moves the position.
	if got := StickyPlayerOffset(1000*1024*1024, 999*1024*1024, window); got != 1000*1024*1024 {
		t.Fatalf("expected the position to move forward to 1000MB, got %dMB", got>>20)
	}
}

func TestAdvanceProvesStreaming(t *testing.T) {
	const size = int64(40 * 1024 * 1024 * 1024)
	const tolerance = int64(512 * 1024)

	// A first read proves nothing.
	if AdvanceProvesStreaming(-1, 1024*1024, 1024*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected the first read not to prove streaming")
	}

	// Re-reading the exact same offset does not prove streaming advance.
	if AdvanceProvesStreaming(1024*1024, 1024*1024, 128*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected re-reading exact same offset not to prove streaming advance")
	}

	// Reading backwards does not prove streaming advance.
	if AdvanceProvesStreaming(2*1024*1024, 1024*1024, 128*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected backward read not to prove streaming advance")
	}

	// Sequential reads below 2 MB prove streaming advance (accumulated by handle).
	if !AdvanceProvesStreaming(0, 1024*1024, 1024*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected sequential read from 0 to prove streaming")
	}
	if !AdvanceProvesStreaming(512*1024, 1536*1024, 1024*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected sequential read below 2 MB to prove streaming")
	}
	if !AdvanceProvesStreaming(0, PlayerMinOffset-1, PlayerMinOffset-1, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected read below PlayerMinOffset to prove streaming")
	}

	// A sequential read at or above PlayerMinOffset does.
	if !AdvanceProvesStreaming(1024*1024, 2*1024*1024, 1024*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected a sequential streaming-sized read to prove streaming")
	}

	// Small sequential reads (4 KiB and 32 KiB) under FOPEN_DIRECT_IO prove streaming advance.
	if !AdvanceProvesStreaming(1024*1024, 1024*1024+4*1024, 4*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected a 4 KiB sequential read to prove streaming")
	}
	if !AdvanceProvesStreaming(1024*1024, 1024*1024+32*1024, 32*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected a 32 KiB sequential read to prove streaming")
	}

	// A zero-length read does not prove streaming.
	if AdvanceProvesStreaming(1024*1024, 1024*1024+4*1024, 0, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected a zero-length read not to prove streaming")
	}

	// A jump does not.
	if AdvanceProvesStreaming(1024*1024, 100*1024*1024, 1024*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected a jump not to prove streaming")
	}

	// A read in the tail probe zone does not.
	tail := size - 1024
	if AdvanceProvesStreaming(tail-1024*1024, tail, 1024*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected a tail probe read not to prove streaming")
	}
}

func TestAdvanceProvesStreaming_SequentialFromZero(t *testing.T) {
	const size = int64(40 * 1024 * 1024 * 1024)
	const tolerance = int64(512 * 1024)

	// First read (prevOff = -1) does not prove streaming.
	if AdvanceProvesStreaming(-1, 0, 128*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected initial read not to prove streaming")
	}

	// Sequential reads from zero below PlayerMinOffset prove streaming advance.
	if !AdvanceProvesStreaming(0, 128*1024, 128*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected sequential read from 0 to prove streaming")
	}
	if !AdvanceProvesStreaming(128*1024, 256*1024, 128*1024, size, tolerance, DefaultTailProbeConfig) {
		t.Fatalf("expected second sequential read to prove streaming")
	}
}

func TestDecidePumpReanchor(t *testing.T) {
	const (
		chunk  = int64(16 << 20)
		budget = int64(64 << 20)
	)

	cases := []struct {
		name          string
		pumpOff       int64
		playerOff     int64
		warmupSkipOff int64
		budget        int64
		chunkSize     int64
		cacheMiss     bool
		wantJump      int64
		wantKind      SeekKind
	}{
		{
			name:      "NegativePlayerOff",
			pumpOff:   32 << 20,
			playerOff: -1,
			budget:    budget,
			chunkSize: chunk,
			wantJump:  0,
			wantKind:  SeekNone,
		},
		{
			name:      "UnstartedPumpTreatedAsZero_NoJump",
			pumpOff:   -1,
			playerOff: 8 << 20,
			budget:    budget,
			chunkSize: chunk,
			wantJump:  0,
			wantKind:  SeekNone,
		},
		{
			name:      "UnstartedPumpTreatedAsZero_Forward",
			pumpOff:   -1,
			playerOff: 16<<20 + 4096,
			budget:    budget,
			chunkSize: chunk,
			wantJump:  16<<20 + 4096,
			wantKind:  SeekForward,
		},
		{
			name:      "Forward_UsesMinOfChunkAndBudget",
			pumpOff:   10 << 20,
			playerOff: 18 << 20,
			budget:    8 << 20,
			chunkSize: chunk,
			wantJump:  18 << 20,
			wantKind:  SeekForward,
		},
		{
			name:      "Forward_BelowThreshold",
			pumpOff:   10 << 20,
			playerOff: 26<<20 - 1,
			budget:    budget,
			chunkSize: chunk,
			wantJump:  0,
			wantKind:  SeekNone,
		},
		{
			name:      "Backward_CacheMiss_InsideChunk",
			pumpOff:   48 << 20,
			playerOff: 32<<20 + 1,
			budget:    budget,
			chunkSize: chunk,
			cacheMiss: true,
			wantJump:  0,
			wantKind:  SeekNone,
		},
		{
			name:      "Backward_CacheMiss_AtOrBeyondChunk",
			pumpOff:   48 << 20,
			playerOff: 32 << 20,
			budget:    budget,
			chunkSize: chunk,
			cacheMiss: true,
			wantJump:  32 << 20,
			wantKind:  SeekBackward,
		},
		{
			name:      "Backward_CacheMiss_ReturnToZero",
			pumpOff:   16 << 20,
			playerOff: 0,
			budget:    budget,
			chunkSize: chunk,
			cacheMiss: true,
			wantJump:  0,
			wantKind:  SeekBackward,
		},
		{
			name:          "Backward_NoCacheMiss_ProtectedByWarmupSkip",
			pumpOff:       80 << 20,
			playerOff:     0,
			warmupSkipOff: 24 << 20,
			budget:        budget,
			chunkSize:     chunk,
			cacheMiss:     false,
			wantJump:      0,
			wantKind:      SeekNone,
		},
		{
			name:          "Backward_NoCacheMiss_StrandedBeyondWarmupAndBudget",
			pumpOff:       89 << 20,
			playerOff:     0,
			warmupSkipOff: 24 << 20,
			budget:        budget,
			chunkSize:     chunk,
			cacheMiss:     false,
			wantJump:      0,
			wantKind:      SeekBackward,
		},
		{
			name:      "Backward_NoCacheMiss_StrandedBeyondPlayerBudget",
			pumpOff:   100<<20 + 1,
			playerOff: 36 << 20,
			budget:    budget,
			chunkSize: chunk,
			cacheMiss: false,
			wantJump:  36 << 20,
			wantKind:  SeekBackward,
		},
		{
			name:      "DefaultFallbacksWhenBudgetAndChunkZero",
			pumpOff:   0,
			playerOff: DefaultChunkSize,
			budget:    0,
			chunkSize: 0,
			wantJump:  DefaultChunkSize,
			wantKind:  SeekForward,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jump, kind := DecidePumpReanchor(tc.pumpOff, tc.playerOff, tc.warmupSkipOff, tc.budget, tc.chunkSize, tc.cacheMiss)
			if jump != tc.wantJump || kind != tc.wantKind {
				t.Fatalf("DecidePumpReanchor(%d, %d, %d, %d, %d, %v) = (%d, %v), want (%d, %v)",
					tc.pumpOff, tc.playerOff, tc.warmupSkipOff, tc.budget, tc.chunkSize, tc.cacheMiss,
					jump, kind, tc.wantJump, tc.wantKind)
			}
		})
	}
}
