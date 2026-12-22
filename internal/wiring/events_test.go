package wiring

import (
	"path/filepath"
	"testing"
	"time"

	"strata/internal/metadb"
	"strata/internal/stream"
)

func TestBindSessionReleaseCallback_DeletesStoppedStateFromDB(t *testing.T) {
	db, err := metadb.New(filepath.Join(t.TempDir(), "state.db"), nil)
	if err != nil {
		t.Fatalf("metadb.New failed: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	mgr := stream.NewManager(stream.ManagerConfig{})
	reg := mgr.Playback()
	BindSessionReleaseCallback(mgr, reg, db, nil)

	const (
		path = "/movies/example.mkv"
		hash = "0123456789abcdef0123456789abcdef01234567"
	)

	now := time.Now()
	ps := &stream.PlaybackState{
		Path:        path,
		Hash:        hash,
		OpenedAt:    now,
		ConfirmedAt: now,
		IsHealthy:   true,
		LastReadAt:  now,
	}
	reg.Store(path, ps)
	reg.SaveStateToDB(db, ps)

	recs, err := db.LoadPlaybackStates(time.Hour)
	if err != nil {
		t.Fatalf("LoadPlaybackStates failed: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("expected 1 persisted playback state before stop, got %d", len(recs))
	}

	// Simulate media.stop followed by grace expiry firing OnTorrentRelease.
	ps.SetStopped(true)
	ps.SetHealthy(false)
	reg.SaveStateToDB(db, ps)

	mgr.OnTorrentRelease(stream.TorrentDecision{
		Path: path,
		Hash: hash,
	})

	if _, ok := reg.Get(path); ok {
		t.Fatalf("expected playback state %q deleted from registry", path)
	}
	recsAfter, err := db.LoadPlaybackStates(24 * time.Hour)
	if err != nil {
		t.Fatalf("LoadPlaybackStates after release failed: %v", err)
	}
	if len(recsAfter) != 0 {
		t.Fatalf("expected 0 playback states in DB after release, got %d", len(recsAfter))
	}
	cleaned, err := db.CleanupPlaybackStates(0)
	if err != nil {
		t.Fatalf("CleanupPlaybackStates failed: %v", err)
	}
	if cleaned != 0 {
		t.Fatalf("expected 0 stale rows left for CleanupPlaybackStates, got %d", cleaned)
	}
}
