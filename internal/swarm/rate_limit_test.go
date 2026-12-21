package swarm

import (
	"testing"
)

func TestTorrentReaderDownloadRateLimitAggregation(t *testing.T) {
	tor := &Torrent{}
	r1 := &StreamReader{}
	r2 := &StreamReader{}

	// 1 reader sets 2000 -> DownloadRateLimit() == 2000
	tor.setReaderDownloadRateLimit(r1, 2000)
	if got := tor.DownloadRateLimit(); got != 2000 {
		t.Fatalf("after r1=2000, got %d, want 2000", got)
	}

	// 2 reader on same torrent sets 3000 -> DownloadRateLimit() == 5000
	tor.setReaderDownloadRateLimit(r2, 3000)
	if got := tor.DownloadRateLimit(); got != 5000 {
		t.Fatalf("after r2=3000, got %d, want 5000", got)
	}

	// 2 reader sets 0 (seek/unconstrained) -> DownloadRateLimit() == 0
	tor.setReaderDownloadRateLimit(r2, 0)
	if got := tor.DownloadRateLimit(); got != 0 {
		t.Fatalf("after r2=0, got %d, want 0", got)
	}

	// 2 reader calls clearReaderDownloadRateLimit -> returns 2000
	tor.clearReaderDownloadRateLimit(r2)
	if got := tor.DownloadRateLimit(); got != 2000 {
		t.Fatalf("after clear r2, got %d, want 2000", got)
	}

	// 1 reader calls clearReaderDownloadRateLimit -> returns 0
	tor.clearReaderDownloadRateLimit(r1)
	if got := tor.DownloadRateLimit(); got != 0 {
		t.Fatalf("after clear r1, got %d, want 0", got)
	}
}

func TestTorrentBoundedReaderLiftsDownloadRateLimit(t *testing.T) {
	tor := &Torrent{}
	r1 := &StreamReader{}

	// on r1 = 2000 -> DownloadRateLimit() == 2000
	tor.setReaderDownloadRateLimit(r1, 2000)
	if got := tor.DownloadRateLimit(); got != 2000 {
		t.Fatalf("after r1=2000, got %d, want 2000", got)
	}

	// incBoundedReaders() -> DownloadRateLimit() == 0
	tor.incBoundedReaders()
	if got := tor.DownloadRateLimit(); got != 0 {
		t.Fatalf("after first incBoundedReaders, got %d, want 0", got)
	}

	// second incBoundedReaders() -> DownloadRateLimit() == 0
	tor.incBoundedReaders()
	if got := tor.DownloadRateLimit(); got != 0 {
		t.Fatalf("after second incBoundedReaders, got %d, want 0", got)
	}

	// first decBoundedReaders() -> still 0
	tor.decBoundedReaders()
	if got := tor.DownloadRateLimit(); got != 0 {
		t.Fatalf("after first decBoundedReaders, got %d, want 0", got)
	}

	// second decBoundedReaders() -> return 2000
	tor.decBoundedReaders()
	if got := tor.DownloadRateLimit(); got != 2000 {
		t.Fatalf("after second decBoundedReaders, got %d, want 2000", got)
	}

	// clearReaderDownloadRateLimit(r1) -> 0
	tor.clearReaderDownloadRateLimit(r1)
	if got := tor.DownloadRateLimit(); got != 0 {
		t.Fatalf("after clear r1, got %d, want 0", got)
	}
}
