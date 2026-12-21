package fuse

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Metadata represents cached metadata for a virtual .mkv file.
type Metadata struct {
	URL                 string
	Path                string
	ImdbID              string
	Magnet              string
	Size                int64
	Mtime               time.Time
	ExternalID          string
	ExternalIDNamespace string
}

// ApproximateMetadataSize estimates the memory footprint of a Metadata entry.
func ApproximateMetadataSize(m *Metadata) int64 {
	if m == nil {
		return 0
	}
	return int64(len(m.URL) + len(m.Path) + len(m.ImdbID) + 8 + 24 + 64)
}

// FileMetadata represents metadata extracted from a virtual .mkv file.
type FileMetadata struct {
	URL                 string    // Stream URL from line 1
	Size                int64     // File size in bytes from line 2
	Mtime               time.Time // File modification time
	Path                string    // Original file path
	ImdbID              string    // IMDB ID from line 4 (optional)
	Magnet              string    // Magnet link from line 5 (optional)
	ExternalID          string
	ExternalIDNamespace string
}

const (
	MinFileSize = 10 * 1024 * 1024         // 10MB minimum (sanity check)
	MaxFileSize = 500 * 1024 * 1024 * 1024 // 500GB maximum
)

// ReadMetadataFromFile reads and parses a virtual .mkv file.
func ReadMetadataFromFile(path string) (*FileMetadata, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read file: %w", err)
	}

	trimmed := bytes.TrimSpace(data)
	if bytes.HasPrefix(trimmed, []byte("{")) {
		var s struct {
			URL                 string `json:"url"`
			Size                int64  `json:"size"`
			Mtime               int64  `json:"mtime"`
			IMDb                string `json:"imdb"`
			ImdbID              string `json:"imdb_id"`
			Magnet              string `json:"magnet"`
			ExternalID          string `json:"external_id"`
			ExternalIDNamespace string `json:"external_id_namespace"`
		}
		if jsonErr := json.Unmarshal(trimmed, &s); jsonErr == nil && s.URL != "" {
			if s.Size < MinFileSize || s.Size > MaxFileSize {
				return nil, fmt.Errorf("file size out of bounds: %d (limits: %d - %d)", s.Size, MinFileSize, MaxFileSize)
			}
			imdb := s.IMDb
			if imdb == "" {
				imdb = s.ImdbID
			}
			mtime := time.Unix(s.Mtime, 0)
			if s.Mtime == 0 {
				if fi, statErr := os.Stat(path); statErr == nil {
					mtime = fi.ModTime()
				} else {
					mtime = time.Now()
				}
			}
			return &FileMetadata{
				Path:                path,
				URL:                 s.URL,
				Size:                s.Size,
				Mtime:               mtime,
				ImdbID:              imdb,
				Magnet:              s.Magnet,
				ExternalID:          s.ExternalID,
				ExternalIDNamespace: s.ExternalIDNamespace,
			}, nil
		}
	}

	scanner := bufio.NewScanner(bytes.NewReader(data))
	meta := &FileMetadata{Path: path}

	// Line 1: Stream URL
	if !scanner.Scan() {
		return nil, fmt.Errorf("empty file: %s", path)
	}
	meta.URL = strings.TrimSpace(scanner.Text())
	if !strings.HasPrefix(meta.URL, "http://") && !strings.HasPrefix(meta.URL, "https://") {
		return nil, fmt.Errorf("invalid URL format: %s", meta.URL)
	}

	// Line 2: Size in bytes
	if !scanner.Scan() {
		return nil, fmt.Errorf("missing size line: %s", path)
	}
	sizeStr := strings.TrimSpace(scanner.Text())
	size, err := strconv.ParseInt(sizeStr, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid size '%s': %w", sizeStr, err)
	}
	if size < MinFileSize || size > MaxFileSize {
		return nil, fmt.Errorf("file size out of bounds: %d (limits: %d - %d)", size, MinFileSize, MaxFileSize)
	}
	meta.Size = size

	// Line 3: Modification time (Unix timestamp)
	if !scanner.Scan() {
		return nil, fmt.Errorf("missing mtime line: %s", path)
	}
	mtimeStr := strings.TrimSpace(scanner.Text())
	mtimeSec, err := strconv.ParseInt(mtimeStr, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid mtime '%s': %w", mtimeStr, err)
	}
	meta.Mtime = time.Unix(mtimeSec, 0)

	// Line 4: IMDB ID (optional)
	if scanner.Scan() {
		meta.ImdbID = strings.TrimSpace(scanner.Text())
	}

	// Line 5: Magnet URI (optional)
	if scanner.Scan() {
		magnet := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(magnet, "magnet:?") {
			meta.Magnet = magnet
		}
	}

	// Line 6: External ID (optional audio extension)
	if scanner.Scan() {
		meta.ExternalID = strings.TrimSpace(scanner.Text())
	}

	// Line 7: External ID Namespace (optional audio extension)
	if scanner.Scan() {
		meta.ExternalIDNamespace = strings.TrimSpace(scanner.Text())
	}

	return meta, nil
}
