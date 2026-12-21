package engines

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"strata/internal/metadb"
)

func TestTVEngine_UpgradeFlag(t *testing.T) {
	tmpDir := t.TempDir()

	cfg := TVEngineConfig{
		TVDir:   filepath.Join(tmpDir, "tv"),
		LogsDir: tmpDir,
		Upgrade: false,
	}

	syncer := NewTVEngine(cfg)
	if syncer.Upgrade() {
		t.Errorf("expected TV syncer upgrade to be false")
	}

	syncer.SetUpgrade(true)
	if !syncer.Upgrade() {
		t.Errorf("expected TV syncer upgrade to be true after SetUpgrade")
	}
}

func TestMovieEngine_UpgradeFlag(t *testing.T) {
	tmpDir := t.TempDir()

	cfg := MovieEngineConfig{
		MoviesDir: filepath.Join(tmpDir, "movies"),
		LogsDir:   tmpDir,
		Upgrade:   true,
	}

	syncer := NewMovieEngine(cfg)
	if !syncer.Upgrade() {
		t.Errorf("expected Movie syncer upgrade to be true")
	}

	syncer.SetUpgrade(false)
	if syncer.Upgrade() {
		t.Errorf("expected Movie syncer upgrade to be false after SetUpgrade")
	}
}

func TestMovieEngine_RunUpgradeDisabled(t *testing.T) {
	tmpDir := t.TempDir()
	moviesDir := filepath.Join(tmpDir, "movies")
	if err := os.MkdirAll(moviesDir, 0755); err != nil {
		t.Fatalf("failed to create movies dir: %v", err)
	}

	// Create an existing movie stub file
	stubPath := filepath.Join(moviesDir, "Inception.2010.mkv")
	stubContent := `{"url":"http://localhost:8090/stream?link=0123456789abcdef0123456789abcdef01234567","magnet":"magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Inception","size":1000000000,"imdb":"tt1375666"}`
	if err := os.WriteFile(stubPath, []byte(stubContent), 0644); err != nil {
		t.Fatalf("failed to write movie stub: %v", err)
	}

	db, err := metadb.New(filepath.Join(tmpDir, "strata.db"), nil)
	if err != nil {
		t.Fatalf("failed to create metadb for test: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	engineCfg := MovieEngineConfig{
		MoviesDir: moviesDir,
		LogsDir:   tmpDir,
		Discovery: false,
		Upgrade:   false, // Upgrade disabled: existing healthy movie should NOT be processed
		DB:        db,
	}

	engine := NewMovieEngine(engineCfg)
	ctx := context.Background()

	if err := engine.Run(ctx); err != nil {
		t.Fatalf("expected Run with upgrade=false to succeed, got %v", err)
	}
}

func TestTVEngine_RunUpgradeDisabled(t *testing.T) {
	tmpDir := t.TempDir()
	tvDir := filepath.Join(tmpDir, "tv")
	showDir := filepath.Join(tvDir, "Breaking Bad", "Season 01")
	if err := os.MkdirAll(showDir, 0755); err != nil {
		t.Fatalf("failed to create show dir: %v", err)
	}

	stubPath := filepath.Join(showDir, "Breaking.Bad.S01E01.mkv")
	stubContent := `{"url":"http://localhost:8090/stream?link=abcdef0123456789abcdef0123456789abcdef01","magnet":"magnet:?xt=urn:btih:abcdef0123456789abcdef0123456789abcdef01&dn=Breaking+Bad","size":500000000}`
	if err := os.WriteFile(stubPath, []byte(stubContent), 0644); err != nil {
		t.Fatalf("failed to write tv stub: %v", err)
	}

	db, err := metadb.New(filepath.Join(tmpDir, "strata.db"), nil)
	if err != nil {
		t.Fatalf("failed to create metadb for test: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	engineCfg := TVEngineConfig{
		TVDir:     tvDir,
		LogsDir:   tmpDir,
		Discovery: false,
		Upgrade:   false, // Upgrade disabled: existing show should NOT be processed
		DB:        db,
	}

	engine := NewTVEngine(engineCfg)
	ctx := context.Background()

	if err := engine.Run(ctx); err != nil {
		t.Fatalf("expected Run with upgrade=false to succeed, got %v", err)
	}
}
