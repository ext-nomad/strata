package engines

import (
	"strings"

	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/torrentio"
)

// torrentioToProwlarrStream converts a Torrentio stream to a Prowlarr stream candidate.
func torrentioToProwlarrStream(s torrentio.Stream) prowlarr.Stream {
	var sizeGB float64
	if s.Size > 0 {
		sizeGB = float64(s.Size) / (1024 * 1024 * 1024)
	}
	return prowlarr.Stream{
		Name:     s.Name,
		Title:    s.Title,
		InfoHash: s.InfoHash,
		Indexer:  "Torrentio",
		Seeders:  s.Seeders,
		SizeGB:   sizeGB,
	}
}

// torrentioToProwlarrStreams converts a slice of Torrentio streams to Prowlarr streams.
func torrentioToProwlarrStreams(streams []torrentio.Stream) []prowlarr.Stream {
	if len(streams) == 0 {
		return nil
	}
	out := make([]prowlarr.Stream, len(streams))
	for i, s := range streams {
		out[i] = torrentioToProwlarrStream(s)
	}
	return out
}

// dedupStreamsByHash deduplicates a list of streams by infohash case-insensitively,
// preserving the order of first occurrence and skipping empty infohashes.
func dedupStreamsByHash(in []prowlarr.Stream) []prowlarr.Stream {
	seen := make(map[string]struct{}, len(in))
	out := make([]prowlarr.Stream, 0, len(in))
	for _, s := range in {
		h := strings.ToLower(s.InfoHash)
		if h == "" {
			continue
		}
		if _, ok := seen[h]; ok {
			continue
		}
		seen[h] = struct{}{}
		out = append(out, s)
	}
	return out
}
