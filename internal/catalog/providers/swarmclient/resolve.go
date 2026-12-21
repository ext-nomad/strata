package swarmclient

import (
	"fmt"
	"strconv"
	"strings"

	"strata/internal/catalog/library"
	"strata/internal/swarm"
)

// ResolveTargetFile identifies the matching file inside the torrent metainfo.
func ResolveTargetFile(eng *swarm.Engine, sourcePath, rawURL string, targetSize int64, physicalPath string) (string, int, error) {
	if !strings.Contains(rawURL, "link=") {
		return "", 0, fmt.Errorf("file not found in torrent")
	}

	hashStr := urlQueryValue(rawURL, "link=")
	urlIndex := 0
	if raw := urlQueryValue(rawURL, "index="); raw != "" {
		if idx, err := strconv.Atoi(raw); err == nil {
			urlIndex = idx
		}
	}

	var files []library.TorrentFile
	if eng != nil {
		if hash, err := swarm.ParseInfoHash(hashStr); err == nil {
			if t := eng.GetTorrentByHash(hash); t != nil {
				stats := t.SortedFileStats()
				files = make([]library.TorrentFile, 0, len(stats))
				for _, f := range stats {
					files = append(files, library.TorrentFile{
						Index:  f.ID,
						Path:   f.Path,
						Length: f.Length,
					})
				}
			}
		}
	}

	target, err := library.ResolveOpenTarget(hashStr, urlIndex, targetSize, physicalPath, files)
	if err != nil {
		return "", 0, err
	}
	return target.Hash, target.FileIndex, nil
}

func urlQueryValue(rawURL, key string) string {
	start := strings.Index(rawURL, key)
	if start < 0 {
		return ""
	}
	start += len(key)
	if end := strings.Index(rawURL[start:], "&"); end >= 0 {
		return rawURL[start : start+end]
	}
	return rawURL[start:]
}
