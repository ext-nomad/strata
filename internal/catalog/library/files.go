package library

import (
	"os"
	"path/filepath"
	"strings"
)

// FilterVideoFiles filters files matching IsVideoFile, with Length >= minSize,
// and if maxSize > 0, Length <= maxSize.
func FilterVideoFiles(files []FileStat, minSize, maxSize int64) []FileStat {
	var out []FileStat
	for _, f := range files {
		if !IsVideoFile(f.Path) {
			continue
		}
		if f.Length < minSize {
			continue
		}
		if maxSize > 0 && f.Length > maxSize {
			continue
		}
		out = append(out, f)
	}
	return out
}

// LargestVideoFile returns a pointer to a copy of the largest video file with
// Length >= minSize, or nil if none match.
func LargestVideoFile(files []FileStat, minSize int64) *FileStat {
	var best *FileStat
	for i := range files {
		f := &files[i]
		if !IsVideoFile(f.Path) || f.Length < minSize {
			continue
		}
		if best == nil || f.Length > best.Length {
			cp := *f
			best = &cp
		}
	}
	return best
}

// RemoveEmptyParents walks up the directory tree starting from dir towards stopAt,
// removing any empty directories encountered along the way. It stops before removing stopAt.
// If onRemoved is provided, it is invoked for each directory successfully removed (e.g. for FUSE cache invalidation).
func RemoveEmptyParents(dir, stopAt string, onRemoved func(string)) {
	if dir == "" || stopAt == "" {
		return
	}
	cleanDir := filepath.Clean(dir)
	cleanStop := filepath.Clean(stopAt)

	for {
		rel, err := filepath.Rel(cleanStop, cleanDir)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return
		}

		entries, err := os.ReadDir(cleanDir)
		if err != nil || len(entries) > 0 {
			return
		}

		if err := os.Remove(cleanDir); err != nil {
			return
		}
		if onRemoved != nil {
			onRemoved(cleanDir)
		}

		parent := filepath.Dir(cleanDir)
		if parent == cleanDir {
			return
		}
		cleanDir = parent
	}
}
