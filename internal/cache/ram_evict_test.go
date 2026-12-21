package cache

import (
	"testing"
)

func TestRAM_ProtectedWindowDividesByActivePlayheadsAndRestores(t *testing.T) {
	const (
		base         = 16 * 1024 * 1024
		budget       = 64 * 1024 * 1024
		rewindMargin = 16 * 1024 * 1024
	)
	r := NewRAM(base, budget, nil)
	r.SetRewindMargin(rewindMargin)

	pathA := "streamA"
	pathB := "streamB"

	// 1 active playhead at 16MB offset so that rewind margin fits cleanly without clamping at 0
	r.SetPlayhead(pathA, 16*1024*1024)
	if count := r.PlayheadCount(); count != 1 {
		t.Fatalf("expected 1 playhead, got %d", count)
	}

	startA, endA, okA := r.protectedWindow(pathA, r.PlayheadCount())
	if !okA {
		t.Fatalf("expected protectedWindow to be ok for %s", pathA)
	}
	if endA-startA != budget {
		t.Fatalf("expected 1 playhead window size %d, got %d (start=%d, end=%d)", budget, endA-startA, startA, endA)
	}

	// Add second playhead
	r.SetPlayhead(pathB, 16*1024*1024)
	if count := r.PlayheadCount(); count != 2 {
		t.Fatalf("expected 2 playheads, got %d", count)
	}

	startA2, endA2, okA2 := r.protectedWindow(pathA, r.PlayheadCount())
	if !okA2 || endA2-startA2 != budget/2 {
		t.Fatalf("expected pathA window size %d for 2 playheads, got %d (ok=%v)", budget/2, endA2-startA2, okA2)
	}
	startB, endB, okB := r.protectedWindow(pathB, r.PlayheadCount())
	if !okB || endB-startB != budget/2 {
		t.Fatalf("expected pathB window size %d for 2 playheads, got %d (ok=%v)", budget/2, endB-startB, okB)
	}

	// Delete pathA playhead -> pathB window should restore to full budget
	r.DeletePlayhead(pathA)
	if count := r.PlayheadCount(); count != 1 {
		t.Fatalf("expected 1 playhead, got %d", count)
	}

	startB2, endB2, okB2 := r.protectedWindow(pathB, r.PlayheadCount())
	if !okB2 || endB2-startB2 != budget {
		t.Fatalf("expected restored window size %d for pathB, got %d (ok=%v)", budget, endB2-startB2, okB2)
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

	// 2. Chunks covering current playhead (0..16MB) must be preserved for both paths
	if !r.Exists(pathA, 0) {
		t.Fatalf("chunk covering playhead 0 for %s was evicted", pathA)
	}
	if !r.Exists(pathB, 0) {
		t.Fatalf("chunk covering playhead 0 for %s was evicted", pathB)
	}

	// 3. Furthest chunks forward (chunk 3: 48MB..64MB) must be evicted
	if r.Exists(pathA, 3*base) {
		t.Fatalf("furthest chunk 3 for %s was not evicted", pathA)
	}
	if r.Exists(pathB, 3*base) {
		t.Fatalf("furthest chunk 3 for %s was not evicted", pathB)
	}
}
