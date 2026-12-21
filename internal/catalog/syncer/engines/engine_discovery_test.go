package engines

import (
	"context"
	"path/filepath"
	"testing"

	"strata/internal/metadb"
)

func TestTVEngine_DiscoveryFlag(t *testing.T) {
	tmpDir := t.TempDir()

	cfg := TVEngineConfig{
		TVDir:     filepath.Join(tmpDir, "tv"),
		LogsDir:   tmpDir,
		Discovery: false,
	}

	syncer := NewTVEngine(cfg)
	if syncer.Discovery() {
		t.Errorf("expected TV syncer discovery to be false")
	}

	syncer.SetDiscovery(true)
	if !syncer.Discovery() {
		t.Errorf("expected TV syncer discovery to be true after SetDiscovery")
	}
}

func TestMovieEngine_DiscoveryFlag(t *testing.T) {
	tmpDir := t.TempDir()

	cfg := MovieEngineConfig{
		MoviesDir: filepath.Join(tmpDir, "movies"),
		LogsDir:   tmpDir,
		Discovery: true,
	}

	syncer := NewMovieEngine(cfg)
	if !syncer.Discovery() {
		t.Errorf("expected Movie syncer discovery to be true")
	}

	syncer.SetDiscovery(false)
	if syncer.Discovery() {
		t.Errorf("expected Movie syncer discovery to be false after SetDiscovery")
	}
}

func TestTVEngine_RunDiscoveryDisabled(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := metadb.New(filepath.Join(tmpDir, "strata.db"), nil)
	if err != nil {
		t.Fatalf("failed to create metadb for test: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	engineCfg := TVEngineConfig{
		TVDir:     filepath.Join(tmpDir, "tv"),
		LogsDir:   tmpDir,
		Discovery: false, // Disabled: should not call TMDB discovery
		DB:        db,
	}

	engine := NewTVEngine(engineCfg)
	ctx := context.Background()

	// Running with discovery disabled and empty library should succeed without errors
	if err := engine.Run(ctx); err != nil {
		t.Fatalf("expected Run with discovery=false to succeed, got %v", err)
	}
}

func TestMovieEngine_RunDiscoveryDisabled(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := metadb.New(filepath.Join(tmpDir, "strata.db"), nil)
	if err != nil {
		t.Fatalf("failed to create metadb for test: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	engineCfg := MovieEngineConfig{
		MoviesDir: filepath.Join(tmpDir, "movies"),
		LogsDir:   tmpDir,
		Discovery: false, // Disabled: should not call TMDB discovery
		DB:        db,
	}

	engine := NewMovieEngine(engineCfg)
	ctx := context.Background()

	// Running with discovery disabled and empty library should succeed without errors
	if err := engine.Run(ctx); err != nil {
		t.Fatalf("expected Run with discovery=false to succeed, got %v", err)
	}
}
