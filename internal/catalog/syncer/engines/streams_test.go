package engines

import (
	"reflect"
	"testing"

	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/torrentio"
)

func TestTorrentioToProwlarrStream(t *testing.T) {
	ts := torrentio.Stream{
		Name:     "Torrentio 1080p",
		Title:    "Movie.2023.1080p.WEBRip",
		InfoHash: "0123456789abcdef0123456789abcdef01234567",
		Seeders:  42,
		Size:     2147483648, // 2 GB
	}

	ps := torrentioToProwlarrStream(ts)

	if ps.Name != ts.Name {
		t.Errorf("expected Name %q, got %q", ts.Name, ps.Name)
	}
	if ps.Title != ts.Title {
		t.Errorf("expected Title %q, got %q", ts.Title, ps.Title)
	}
	if ps.InfoHash != ts.InfoHash {
		t.Errorf("expected InfoHash %q, got %q", ts.InfoHash, ps.InfoHash)
	}
	if ps.Seeders != ts.Seeders {
		t.Errorf("expected Seeders %d, got %d", ts.Seeders, ps.Seeders)
	}
	if ps.SizeGB != 2.0 {
		t.Errorf("expected SizeGB 2.0, got %f", ps.SizeGB)
	}
}

func TestTorrentioToProwlarrStreams(t *testing.T) {
	if res := torrentioToProwlarrStreams(nil); res != nil {
		t.Errorf("expected nil for nil input, got %v", res)
	}
	if res := torrentioToProwlarrStreams([]torrentio.Stream{}); res != nil {
		t.Errorf("expected nil for empty slice, got %v", res)
	}

	input := []torrentio.Stream{
		{Name: "T1", InfoHash: "hash1", Size: 1073741824},
		{Name: "T2", InfoHash: "hash2", Size: 0},
	}
	output := torrentioToProwlarrStreams(input)
	if len(output) != 2 {
		t.Fatalf("expected 2 streams, got %d", len(output))
	}
	if output[0].Name != "T1" || output[0].SizeGB != 1.0 {
		t.Errorf("stream 0 mismatch: %+v", output[0])
	}
	if output[1].Name != "T2" || output[1].SizeGB != 0.0 {
		t.Errorf("stream 1 mismatch: %+v", output[1])
	}
}

func TestDedupStreamsByHash(t *testing.T) {
	tests := []struct {
		name     string
		input    []prowlarr.Stream
		expected []prowlarr.Stream
	}{
		{
			name:     "empty input",
			input:    []prowlarr.Stream{},
			expected: []prowlarr.Stream{},
		},
		{
			name: "skips empty infohashes",
			input: []prowlarr.Stream{
				{Title: "Empty 1", InfoHash: ""},
				{Title: "Valid", InfoHash: "abc123"},
				{Title: "Empty 2", InfoHash: ""},
			},
			expected: []prowlarr.Stream{
				{Title: "Valid", InfoHash: "abc123"},
			},
		},
		{
			name: "case-insensitive dedup and preserves first occurrence",
			input: []prowlarr.Stream{
				{Title: "First Upper", InfoHash: "ABC123DEF"},
				{Title: "Second Lower", InfoHash: "abc123def"},
				{Title: "Third Unique", InfoHash: "456xyz"},
				{Title: "Fourth Mixed", InfoHash: "Abc123Def"},
			},
			expected: []prowlarr.Stream{
				{Title: "First Upper", InfoHash: "ABC123DEF"},
				{Title: "Third Unique", InfoHash: "456xyz"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := dedupStreamsByHash(tc.input)
			if len(got) == 0 && len(tc.expected) == 0 {
				return
			}
			if !reflect.DeepEqual(got, tc.expected) {
				t.Errorf("expected %+v, got %+v", tc.expected, got)
			}
		})
	}
}
