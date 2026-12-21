package library

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFilterVideoFiles(t *testing.T) {
	files := []FileStat{
		{ID: 1, Path: "movie.mkv", Length: 1000},
		{ID: 2, Path: "sample.mkv", Length: 100},
		{ID: 3, Path: "bonus.mp4", Length: 500},
		{ID: 4, Path: "subtitles.srt", Length: 200},
		{ID: 5, Path: "huge.avi", Length: 5000},
		{ID: 6, Path: "feature.mov", Length: 2500},
		{ID: 7, Path: "clip.m4v", Length: 1500},
		{ID: 8, Path: "info.txt", Length: 50},
	}

	// 1. Min size only
	filtered := FilterVideoFiles(files, 500, 0)
	if len(filtered) != 5 {
		t.Fatalf("expected 5 files with minSize 500, got %d", len(filtered))
	}

	// 2. Min and max size
	filteredRange := FilterVideoFiles(files, 500, 2500)
	if len(filteredRange) != 4 {
		t.Fatalf("expected 4 files in range [500, 2500], got %d", len(filteredRange))
	}
	for _, f := range filteredRange {
		if f.Length < 500 || f.Length > 2500 {
			t.Errorf("file %s with length %d outside range", f.Path, f.Length)
		}
	}

	// 3. No video files
	nonVideo := []FileStat{
		{ID: 1, Path: "readme.txt", Length: 1000},
		{ID: 2, Path: "poster.jpg", Length: 2000},
	}
	if got := FilterVideoFiles(nonVideo, 0, 0); len(got) != 0 {
		t.Errorf("expected 0 files from non-video input, got %d", len(got))
	}
}

func TestLargestVideoFile(t *testing.T) {
	files := []FileStat{
		{ID: 1, Path: "sample.mkv", Length: 100},
		{ID: 2, Path: "movie.mkv", Length: 5000},
		{ID: 3, Path: "trailer.mp4", Length: 2000},
		{ID: 4, Path: "iso_archive.iso", Length: 10000}, // non-video
	}

	best := LargestVideoFile(files, 500)
	if best == nil {
		t.Fatalf("expected to find largest video file, got nil")
	}
	if best.ID != 2 || best.Length != 5000 {
		t.Errorf("expected file ID 2 (5000 bytes), got %+v", best)
	}

	// High minSize -> nil
	if got := LargestVideoFile(files, 6000); got != nil {
		t.Errorf("expected nil for minSize 6000, got %+v", got)
	}

	// No video files -> nil
	nonVideo := []FileStat{
		{ID: 1, Path: "archive.zip", Length: 999999},
	}
	if got := LargestVideoFile(nonVideo, 0); got != nil {
		t.Errorf("expected nil for non-video files, got %+v", got)
	}
}

func TestRemoveEmptyParents(t *testing.T) {
	tmpDir := t.TempDir()
	tvDir := filepath.Join(tmpDir, "tv")
	showDir := filepath.Join(tvDir, "Breaking Bad")
	seasonDir := filepath.Join(showDir, "Season.01")

	if err := os.MkdirAll(seasonDir, 0755); err != nil {
		t.Fatalf("failed to create seasonDir: %v", err)
	}

	var removed []string
	onRemoved := func(p string) {
		removed = append(removed, p)
	}

	// 1. Both season and show dirs are empty, should remove up to tvDir (tvDir must survive)
	RemoveEmptyParents(seasonDir, tvDir, onRemoved)

	if _, err := os.Stat(seasonDir); !os.IsNotExist(err) {
		t.Errorf("expected seasonDir to be removed")
	}
	if _, err := os.Stat(showDir); !os.IsNotExist(err) {
		t.Errorf("expected showDir to be removed")
	}
	if _, err := os.Stat(tvDir); os.IsNotExist(err) {
		t.Errorf("expected tvDir to NOT be removed")
	}
	if len(removed) != 2 {
		t.Errorf("expected 2 removed directory callbacks, got %d: %v", len(removed), removed)
	}

	// 2. Non-empty directory should NOT be removed
	show2Dir := filepath.Join(tvDir, "Better Call Saul")
	season2Dir := filepath.Join(show2Dir, "Season.01")
	if err := os.MkdirAll(season2Dir, 0755); err != nil {
		t.Fatalf("failed to create season2Dir: %v", err)
	}
	keepFile := filepath.Join(show2Dir, "banner.jpg")
	if err := os.WriteFile(keepFile, []byte("banner"), 0644); err != nil {
		t.Fatalf("failed to write keepFile: %v", err)
	}

	removed = nil
	RemoveEmptyParents(season2Dir, tvDir, onRemoved)

	if _, err := os.Stat(season2Dir); !os.IsNotExist(err) {
		t.Errorf("expected season2Dir to be removed")
	}
	if _, err := os.Stat(show2Dir); os.IsNotExist(err) {
		t.Errorf("expected show2Dir with banner.jpg to NOT be removed")
	}
	if len(removed) != 1 {
		t.Errorf("expected 1 removed directory callback, got %d: %v", len(removed), removed)
	}

	// 3. dir == stopAt should do nothing
	removed = nil
	RemoveEmptyParents(tvDir, tvDir, onRemoved)
	if len(removed) != 0 {
		t.Errorf("expected 0 callbacks when dir == stopAt, got %d", len(removed))
	}
}
