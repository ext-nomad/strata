package cache

import (
	"testing"
)

func TestRAM_ProtectedWindowDividesByActivePlayheadsAndRestores(t *testing.T) {
	const (
		base         = 16 * 1024 * 1024
		budget       = 256 * 1024 * 1024
		rewindMargin = 32 * 1024 * 1024
	)
	r := NewRAM(base, budget, nil)
	r.SetRewindMargin(rewindMargin)

	pathA := "streamA"
	pathB := "streamB"

	// 1 active playhead at 32MB so rewind margin fits without clamping at 0.
	// With 2*base alignment slack: lead = 256MB - 32MB - 32MB = 192MB -> [0, 224MB].
	const wantSingleSpan = int64(224 * 1024 * 1024)
	const wantSplitSpan = int64(96 * 1024 * 1024)

	r.SetPlayhead(pathA, 32*1024*1024)
	if count := r.PlayheadCount(); count != 1 {
		t.Fatalf("expected 1 playhead, got %d", count)
	}

	startA, endA, okA := r.protectedWindow(pathA, r.PlayheadCount())
	if !okA {
		t.Fatalf("expected protectedWindow to be ok for %s", pathA)
	}
	if endA-startA != wantSingleSpan {
		t.Fatalf("expected 1 playhead window size %d, got %d (start=%d, end=%d)", wantSingleSpan, endA-startA, startA, endA)
	}
	if spanned := (endA / base) - (startA / base) + 1; spanned > budget/base {
		t.Fatalf("single playhead window spans %d chunks > budget %d chunks", spanned, budget/base)
	}

	// Add second playhead: effectiveBudget=128MB, margin=min(32MB, 128MB/4)=32MB, lead=64MB -> [0, 96MB].
	r.SetPlayhead(pathB, 32*1024*1024)
	if count := r.PlayheadCount(); count != 2 {
		t.Fatalf("expected 2 playheads, got %d", count)
	}

	startA2, endA2, okA2 := r.protectedWindow(pathA, r.PlayheadCount())
	if !okA2 || endA2-startA2 != wantSplitSpan {
		t.Fatalf("expected pathA window size %d for 2 playheads, got %d (ok=%v)", wantSplitSpan, endA2-startA2, okA2)
	}
	startB, endB, okB := r.protectedWindow(pathB, r.PlayheadCount())
	if !okB || endB-startB != wantSplitSpan {
		t.Fatalf("expected pathB window size %d for 2 playheads, got %d (ok=%v)", wantSplitSpan, endB-startB, okB)
	}
	if spanned := (endB / base) - (startB / base) + 1; spanned > (budget/2)/base {
		t.Fatalf("split playhead window spans %d chunks > half budget %d chunks", spanned, (budget/2)/base)
	}

	// Delete pathA playhead -> pathB window restores to full single-playhead span.
	r.DeletePlayhead(pathA)
	if count := r.PlayheadCount(); count != 1 {
		t.Fatalf("expected 1 playhead, got %d", count)
	}

	startB2, endB2, okB2 := r.protectedWindow(pathB, r.PlayheadCount())
	if !okB2 || endB2-startB2 != wantSingleSpan {
		t.Fatalf("expected restored window size %d for pathB, got %d (ok=%v)", wantSingleSpan, endB2-startB2, okB2)
	}
}

func TestRAM_GlobalEvictionHardCapWithTwoPlayheads(t *testing.T) {
	const (
		base   = 16 * 1024 * 1024
		budget = 64 * 1024 * 1024
	)
	r := NewRAM(base, budget, nil)
	pathA := "streamA"
	pathB := "streamB"

	// 2 active playheads at 0
	r.SetPlayhead(pathA, 0)
	r.SetPlayhead(pathB, 0)

	// Write 4 chunks of 16MB each for both streams (8 chunks * 16MB = 128MB > 64MB)
	data := make([]byte, base)
	for i := int64(0); i < 4; i++ {
		start := i * base
		end := start + base - 1
		r.Put(pathA, start, end, data)
		r.Put(pathB, start, end, data)
	}

	// Wait for any background eviction and run global eviction
	r.WaitEviction()
	r.runGlobalEviction()

	// 1. Used memory must adhere to globalLimit hard cap
	if used := r.used.Load(); used > budget {
		t.Fatalf("expected used <= %d, got %d", budget, used)
	}

	// 2. Chunks covering playhead (0..16MB) and immediate forward chunk 1 (16MB..32MB) must be preserved
	if !r.Exists(pathA, 0) {
		t.Fatalf("chunk covering playhead 0 for %s was evicted", pathA)
	}
	if !r.Exists(pathB, 0) {
		t.Fatalf("chunk covering playhead 0 for %s was evicted", pathB)
	}
	if !r.Exists(pathA, 1*base) {
		t.Fatalf("forward chunk 1 for %s was evicted", pathA)
	}
	if !r.Exists(pathB, 1*base) {
		t.Fatalf("forward chunk 1 for %s was evicted", pathB)
	}

	// 3. Furthest forward chunks (chunk 2: 32MB..48MB and chunk 3: 48MB..64MB) must be evicted
	if r.Exists(pathA, 2*base) {
		t.Fatalf("furthest chunk 2 for %s was not evicted", pathA)
	}
	if r.Exists(pathB, 2*base) {
		t.Fatalf("furthest chunk 2 for %s was not evicted", pathB)
	}
	if r.Exists(pathA, 3*base) {
		t.Fatalf("furthest chunk 3 for %s was not evicted", pathA)
	}
	if r.Exists(pathB, 3*base) {
		t.Fatalf("furthest chunk 3 for %s was not evicted", pathB)
	}
}

func TestRAM_EvictFurthestOverBudget_TwoTierAndPreserveOnce(t *testing.T) {
	t.Run("RewindEvictedBeforeFurtherForwardChunks", func(t *testing.T) {
		const (
			base   = int64(1 << 20)
			budget = 64 * base
			path   = "/movies/two_tier.mkv"
		)
		r := NewRAM(base, budget, nil)
		r.SetPlayhead(path, 10*base)

		chunk := make([]byte, base)
		// Rewind chunks 0..9 (distance <= 10*base), playhead chunk 10, forward chunks 11..40 (distance up to 29*base).
		for i := int64(0); i <= 40; i++ {
			r.Put(path, i*base, (i+1)*base-1, chunk)
		}

		evicted := map[evictionGroup]int64{}
		r.evictFurthestOverBudget(37*base, evicted)

		if got := r.Used(); got != 37*base {
			t.Fatalf("Used() = %d, want %d", got, 37*base)
		}
		// Oldest 4 rewind chunks (0..3) must be evicted first.
		for i := int64(0); i < 4; i++ {
			if r.Exists(path, i*base) {
				t.Fatalf("expected oldest rewind chunk %d to be evicted", i)
			}
		}
		// Remaining rewind chunks (4..9), playhead (10), and all forward chunks (11..40) must remain intact.
		for i := int64(4); i <= 40; i++ {
			if !r.Exists(path, i*base) {
				t.Fatalf("expected chunk %d to remain intact", i)
			}
		}
	})

	t.Run("ForwardTrimFromFarEndWithoutHoles", func(t *testing.T) {
		const (
			base = int64(1 << 20)
			path = "/movies/forward_trim.mkv"
		)
		r := NewRAM(base, 16*base, nil)
		r.SetPlayhead(path, 0)

		chunk := make([]byte, base)
		for i := int64(0); i < 7; i++ {
			r.Put(path, i*base, (i+1)*base-1, chunk)
		}

		r.UpdateConfig(base, 4*base)
		r.WaitEviction()

		if got := r.Used(); got != 4*base {
			t.Fatalf("Used() = %d, want %d", got, 4*base)
		}
		for i := int64(0); i < 4; i++ {
			if !r.Exists(path, i*base) {
				t.Fatalf("expected contiguous forward chunk %d to remain cached", i)
			}
		}
		for i := int64(4); i < 7; i++ {
			if r.Exists(path, i*base) {
				t.Fatalf("expected furthest forward chunk %d to be evicted", i)
			}
		}
	})

	t.Run("PreserveOnceSurvivesPass1OtherPathEviction", func(t *testing.T) {
		const (
			base  = int64(1 << 20)
			pathA = "/movies/active.mkv"
			pathB = "/movies/preserved_other.mkv"
			pathC = "/movies/evicted_other.mkv"
		)
		r := NewRAM(base, 3*base, nil)
		r.SetPlayhead(pathA, 0)

		chunk := make([]byte, base)
		r.Put(pathA, 0, base-1, chunk)
		r.Put(pathB, 0, base-1, chunk)
		r.Put(pathC, 0, base-1, chunk)

		r.budget.Store(2 * base)
		kB := r.chunkKey(pathB, 0)
		shB := r.shardForKey(kB)
		shB.mu.Lock()
		shB.buffers[kB].preserveOnce = true
		shB.mu.Unlock()

		r.runGlobalEviction()

		if got := r.Used(); got != 2*base {
			t.Fatalf("Used() = %d, want %d", got, 2*base)
		}
		if !r.Exists(pathA, 0) {
			t.Fatalf("expected active playhead chunk for %s to survive", pathA)
		}
		if !r.Exists(pathB, 0) {
			t.Fatalf("expected preserveOnce chunk for %s to survive Pass 1 other-path eviction", pathB)
		}
		if r.Exists(pathC, 0) {
			t.Fatalf("expected unpreserved other-path chunk for %s to be evicted", pathC)
		}
		shB.mu.RLock()
		stillSet := shB.buffers[kB].preserveOnce
		shB.mu.RUnlock()
		if stillSet {
			t.Fatalf("expected preserveOnce flag on %s chunk 0 to be cleared after runGlobalEviction", pathB)
		}
	})

	t.Run("OverBudgetForwardPutDoesNotEvictCloserChunks", func(t *testing.T) {
		const (
			base   = int64(1 << 20)
			budget = 4 * base
			path   = "/movies/no_front_hole.mkv"
		)
		r := NewRAM(base, budget, nil)
		r.SetPlayhead(path, 0)

		chunk := make([]byte, base)
		for i := int64(0); i < 4; i++ {
			r.Put(path, i*base, (i+1)*base-1, chunk)
		}
		r.Put(path, 4*base, 5*base-1, chunk)

		r.WaitEviction()
		r.runGlobalEviction()

		if got := r.Used(); got != budget {
			t.Fatalf("Used() = %d, want %d", got, budget)
		}
		for i := int64(0); i < 4; i++ {
			if !r.Exists(path, i*base) {
				t.Fatalf("expected closer chunk %d to remain intact", i)
			}
		}
		if r.Exists(path, 4*base) {
			t.Fatalf("expected furthest over-budget chunk 4 to be evicted")
		}
	})
}
