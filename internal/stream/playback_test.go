package stream

import (
	"testing"
	"time"
)

func TestPlaybackState_IsInferredPauseRequiresBufferedLead(t *testing.T) {
	reg := NewRegistry(WithLogger(nil))
	ps := reg.GetOrCreate("/movies/starving.mkv")

	ps.mu.Lock()
	ps.IsHealthy = true
	ps.ReadCount = 10
	ps.LastReadAt = time.Now().Add(-45 * time.Second)
	ps.mu.Unlock()

	if ps.IsInferredPause(false) {
		t.Fatal("expected IsInferredPause(false) to return false when buffer lead is low")
	}
	if !ps.IsInferredPause(true) {
		t.Fatal("expected IsInferredPause(true) to return true after >40s read inactivity with buffered lead")
	}
	if ps.IsInferredPause(false) {
		t.Fatal("expected IsInferredPause(false) to clear inferred pause and return false when buffer drops")
	}
	ps.mu.RLock()
	inferred := ps.InferredPaused
	ps.mu.RUnlock()
	if inferred {
		t.Fatal("expected InferredPaused to be reset to false when buffer lead drops")
	}

	// Explicit webhook pause must always report true even if buffer lead is low.
	ps.SetPaused(true)
	if !ps.IsInferredPause(false) {
		t.Fatal("expected IsInferredPause(false) to return true when explicitly paused")
	}
}

func TestRegistry_FindActiveByHash_SkipsStoppedAndPrefersConfirmed(t *testing.T) {
	reg := NewRegistry(WithLogger(nil))
	now := time.Now()

	const hash1 = "abcdef1234567890"
	ep1 := reg.GetOrCreate("/shows/ep1.mkv")
	ep1.mu.Lock()
	ep1.Hash = hash1
	ep1.IsStopped = true
	ep1.ConfirmedAt = now
	ep1.IsPlayer = true
	ep1.LastReadAt = now
	ep1.mu.Unlock()

	ep2 := reg.GetOrCreate("/shows/ep2.mkv")
	ep2.mu.Lock()
	ep2.Hash = hash1
	ep2.IsStopped = false
	ep2.IsPlayer = true
	ep2.LastReadAt = now.Add(-10 * time.Second)
	ep2.mu.Unlock()

	if got := reg.FindActiveByHash(hash1); got != ep2 {
		t.Fatalf("expected active ep2, got %v", got)
	}

	// Confirmed record beats unconfirmed IsPlayer record deterministically.
	const hash2 = "1122334455667788"
	unconfPlayer := reg.GetOrCreate("/shows/a_unconfirmed.mkv")
	unconfPlayer.mu.Lock()
	unconfPlayer.Hash = hash2
	unconfPlayer.IsPlayer = true
	unconfPlayer.LastReadAt = now
	unconfPlayer.mu.Unlock()

	confNonPlayer := reg.GetOrCreate("/shows/b_confirmed.mkv")
	confNonPlayer.mu.Lock()
	confNonPlayer.Hash = hash2
	confNonPlayer.ConfirmedAt = now.Add(-time.Minute)
	confNonPlayer.IsPlayer = false
	confNonPlayer.LastReadAt = now.Add(-time.Minute)
	confNonPlayer.mu.Unlock()

	for i := 0; i < 20; i++ {
		if got := reg.FindActiveByHash(hash2); got != confNonPlayer {
			t.Fatalf("iter %d: expected confirmed record, got %v", i, got)
		}
	}

	// Among unconfirmed records, IsPlayer beats non-player even with older LastReadAt.
	const hash3 = "9988776655443322"
	nonPlayer := reg.GetOrCreate("/shows/a_scanner.mkv")
	nonPlayer.mu.Lock()
	nonPlayer.Hash = hash3
	nonPlayer.IsPlayer = false
	nonPlayer.LastReadAt = now
	nonPlayer.mu.Unlock()

	player := reg.GetOrCreate("/shows/z_player.mkv")
	player.mu.Lock()
	player.Hash = hash3
	player.IsPlayer = true
	player.LastReadAt = now.Add(-time.Minute)
	player.mu.Unlock()

	for i := 0; i < 20; i++ {
		if got := reg.FindActiveByHash(hash3); got != player {
			t.Fatalf("iter %d: expected IsPlayer record, got %v", i, got)
		}
	}
}
