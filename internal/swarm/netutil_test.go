package swarm

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"golang.org/x/time/rate"
)

func TestCompareFilePathsSortsNumbersNaturally(t *testing.T) {
	want := []string{
		"Show/Episode 1.mp4",
		"Show/Episode 2.mp4",
		"Show/Episode 3.mp4",
		"Show/Episode 9.mp4",
		"Show/Episode 10.mp4",
		"Show/Episode 11.mp4",
		"Show/Episode 12.mp4",
		"Show/Episode 20.mp4",
		"Show/Episode 21.mp4",
	}
	got := slices.Clone(want)
	slices.Reverse(got)
	sort.Slice(got, func(i, j int) bool { return compareFilePaths(got[i], got[j]) })
	if !slices.Equal(got, want) {
		t.Fatalf("sorted:\n%q\nwant:\n%q", got, want)
	}
}

func TestCompareFilePaths(t *testing.T) {
	tests := []struct {
		a, b string
		want bool
	}{
		{"Episode 1.mp4", "Episode 10.mp4", true},
		{"Episode 10.mp4", "Episode 1.mp4", false},
		{"Episode 2.mp4", "Episode 10.mp4", true},
		{"Episode 10.mp4", "Episode 2.mp4", false},
		{"S01E01.mkv", "S01E02.mkv", true},
		{"1.mkv", "10.mkv", true},
		{"10.mkv", "1.mkv", false},
		{"Episode 1a.mkv", "Episode 1b.mkv", true},
		{"Episode 1b.mkv", "Episode 1a.mkv", false},
		{"a.mkv", "b.mkv", true},
	}
	for _, tt := range tests {
		if got := compareFilePaths(tt.a, tt.b); got != tt.want {
			t.Errorf("CompareFilePaths(%q, %q) = %v, want %v", tt.a, tt.b, got, tt.want)
		}
	}
}

func TestDeadlineSchedule(t *testing.T) {
	fixedNow := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	abs := int64(250 * 1024)        // 250 KB
	pieceLen := int64(1024 * 1024)  // 1 MB
	rateVal := float64(1024 * 1024) // 1 MB/s

	first, firstDue, interval := deadlineSchedule(abs, pieceLen, rateVal, fixedNow)
	if first != 0 {
		t.Errorf("first = %d, want 0", first)
	}

	remaining := pieceLen - abs
	wantDue := fixedNow.Add(time.Duration(float64(remaining) / rateVal * float64(time.Second)))
	if !firstDue.Equal(wantDue) {
		t.Errorf("firstDue = %v, want %v", firstDue, wantDue)
	}

	wantInterval := time.Second
	if interval != wantInterval {
		t.Errorf("interval = %v, want %v", interval, wantInterval)
	}
}

func TestParseBlocklistFile_StreamingAndFilter(t *testing.T) {
	content := `# This is a comment
AllowedService:10.0.0.1-10.0.0.50
# Another comment
BlockedService:192.168.1.1-192.168.1.100
Invalid:Line:Here
Another bad line without dash
`
	tmpFile := filepath.Join(t.TempDir(), "blocklist.txt")
	if err := os.WriteFile(tmpFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write test blocklist: %v", err)
	}

	// 1. Without filter: both AllowedService and BlockedService should be parsed
	ranger, err := parseBlocklistFile(tmpFile, nil)
	if err != nil {
		t.Fatalf("parseBlocklistFile without filter failed: %v", err)
	}
	if ranger == nil {
		t.Fatal("expected non-nil ranger")
	}

	// 2. With filter matching AllowedService only
	filter := regexp.MustCompile("^Allowed")
	filteredRanger, err := parseBlocklistFile(tmpFile, filter)
	if err != nil {
		t.Fatalf("parseBlocklistFile with filter failed: %v", err)
	}
	if filteredRanger == nil {
		t.Fatal("expected non-nil filtered ranger")
	}

	// 3. File with no valid ranges should return an error
	emptyFile := filepath.Join(t.TempDir(), "empty.txt")
	if err := os.WriteFile(emptyFile, []byte("# Just comments\ninvalid lines\n"), 0644); err != nil {
		t.Fatalf("failed to write empty blocklist: %v", err)
	}
	_, err = parseBlocklistFile(emptyFile, nil)
	if err == nil {
		t.Fatal("expected error on file with no valid ranges, got nil")
	}
}

func TestPeerIDRandom_LengthAndLongPrefix(t *testing.T) {
	prefix := "-qB5030-"
	id := peerIDRandom(prefix)
	if len(id) != 20 {
		t.Fatalf("peerIDRandom(%q) length = %d, want 20", prefix, len(id))
	}
	if !strings.HasPrefix(id, prefix) {
		t.Fatalf("peerIDRandom(%q) = %q, missing prefix", prefix, id)
	}

	longPrefix := "12345678901234567890EXTRA"
	idLong := peerIDRandom(longPrefix)
	if len(idLong) != 20 {
		t.Fatalf("peerIDRandom with long prefix length = %d, want 20", len(idLong))
	}
	if idLong != longPrefix[:20] {
		t.Fatalf("peerIDRandom with long prefix = %q, want %q", idLong, longPrefix[:20])
	}
}

func TestIsLocalRetrackerURLAndMergeFilter(t *testing.T) {
	dropped := []string{
		"http://retracker.local/announce",
		"udp://tracker.lan:6969/announce",
		"http://foo.home/ann",
		"http://bar.internal/ann",
	}
	kept := []string{
		"http://127.0.0.1:8080/announce",
		"http://localhost:8080/announce",
		"udp://open.stealth.si:80/announce",
		"http://bt.t-ru.org/ann?magnet",
	}

	for _, u := range dropped {
		if !isLocalRetrackerURL(u) {
			t.Errorf("isLocalRetrackerURL(%q) = false, want true", u)
		}
	}
	for _, u := range kept {
		if isLocalRetrackerURL(u) {
			t.Errorf("isLocalRetrackerURL(%q) = true, want false", u)
		}
	}

	raw := strings.Join(append(append([]string{}, dropped...), kept...), "\n")
	parsed := parseTrackerLines([]byte(raw))
	if !slices.Equal(parsed, kept) {
		t.Fatalf("parseTrackerLines = %v, want %v", parsed, kept)
	}

	merged := mergeTrackers(dropped, kept)
	if !slices.Equal(merged, kept) {
		t.Fatalf("mergeTrackers = %v, want %v", merged, kept)
	}

	tiers := mergeTrackerTiers([][]string{dropped[:2]}, [][]string{dropped[2:], kept}, false)
	if len(tiers) != 1 || !slices.Equal(tiers[0], kept) {
		t.Fatalf("mergeTrackerTiers = %v, want [%v]", tiers, kept)
	}
}

func TestNormalizeTrackerURLAndFilterTiers(t *testing.T) {
	cases := []struct {
		raw       string
		allowIPv6 bool
		want      string
		wantOK    bool
	}{
		{"  HTTP://Tracker.Example.ORG:80/announce  ", false, "http://tracker.example.org:80/announce", true},
		{"https://tracker.example.org/announce/announce", false, "https://tracker.example.org/announce", true},
		{"udp://open.stealth.si:80/announce/announce/announce", false, "udp://open.stealth.si:80/announce", true},
		{"udp4://tracker.example.org:6969/announce", false, "udp4://tracker.example.org:6969/announce", true},
		{"wss://tracker.example.org:443/announce", false, "", false},
		{"ws://tracker.example.org:80/announce", false, "", false},
		{"http://bt.t-ru.org/ann?magnet", false, "http://bt.t-ru.org/ann?magnet", true},
		{"http://example.org/announce.php?passkey=abc123", false, "http://example.org/announce.php?passkey=abc123", true},
		{"upd://9.rarbg.to:2710", false, "", false},
		{"upd://9.rarbg.me:2710/announce", false, "", false},
		{"", false, "", false},
		{"   ", false, "", false},
		{"udp://tracker.example.org/announce", false, "", false},
		{"udp://tracker.example.org:0/announce", false, "", false},
		{"udp://tracker.example.org:99999/announce", false, "", false},
		{"udp://[2001:67c:28f8:92::1111:1]:2710/announce", false, "", false},
		{"udp://[2001:67c:28f8:92::1111:1]:2710/announce", true, "udp://[2001:67c:28f8:92::1111:1]:2710/announce", true},
		{"http://[2a01:d0:a580:1::2]:2710/announce", false, "", false},
		{"http://[2a01:d0:a580:1::2]:2710/announce", true, "http://[2a01:d0:a580:1::2]:2710/announce", true},
		{"udp6://tracker.example.org:6969/announce", false, "", false},
		{"udp6://tracker.example.org:6969/announce", true, "udp6://tracker.example.org:6969/announce", true},
		{"http://retracker.local/announce", true, "", false},
	}

	for _, tc := range cases {
		got, ok := normalizeTrackerURL(tc.raw, tc.allowIPv6)
		if ok != tc.wantOK || got != tc.want {
			t.Errorf("normalizeTrackerURL(%q, %v) = (%q, %v), want (%q, %v)",
				tc.raw, tc.allowIPv6, got, ok, tc.want, tc.wantOK)
		}
	}

	dirty := [][]string{
		{
			"upd://9.rarbg.to:2710",
			"udp://[2001:67c:28f8:92::1111:1]:2710",
			"udp://open.stealth.si:80/announce",
			"udp://open.stealth.si:80/announce/announce",
		},
		{
			"UDP://OPEN.STEALTH.SI:80/announce",
			"http://bt.t-ru.org/ann?magnet",
		},
	}
	gotFiltered := filterTrackerTiers(dirty, false)
	wantFiltered := [][]string{
		{"udp://open.stealth.si:80/announce"},
		{"http://bt.t-ru.org/ann?magnet"},
	}
	if len(gotFiltered) != len(wantFiltered) {
		t.Fatalf("filterTrackerTiers len = %d, want %d (%v)", len(gotFiltered), len(wantFiltered), gotFiltered)
	}
	for i := range wantFiltered {
		if !slices.Equal(gotFiltered[i], wantFiltered[i]) {
			t.Fatalf("filterTrackerTiers[%d] = %v, want %v", i, gotFiltered[i], wantFiltered[i])
		}
	}

	gotMerged := mergeTrackerTiers(
		[][]string{{"udp://open.stealth.si:80/announce"}},
		dirty,
		false,
	)
	if len(gotMerged) != 2 || !slices.Equal(gotMerged[0], []string{"udp://open.stealth.si:80/announce"}) || !slices.Equal(gotMerged[1], []string{"http://bt.t-ru.org/ann?magnet"}) {
		t.Fatalf("mergeTrackerTiers = %v, unexpected", gotMerged)
	}
}

func TestRateLimiterUnlimitedPositiveBurst(t *testing.T) {
	lim := rateLimiter(0)
	if lim.Limit() != rate.Inf {
		t.Fatalf("rateLimiter(0).Limit() = %v, want %v", lim.Limit(), rate.Inf)
	}
	if lim.Burst() <= 0 {
		t.Fatalf("rateLimiter(0).Burst() = %d, want > 0", lim.Burst())
	}
	if lim.Tokens() <= 0 {
		t.Fatalf("rateLimiter(0).Tokens() = %v, want > 0", lim.Tokens())
	}

	cfg := torrent.NewDefaultClientConfig()
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisableWebtorrent = true
	cfg.DisableWebseeds = true
	cfg.DisableIPv6 = true
	cfg.NoDefaultPortForwarding = true
	cfg.AcceptPeerConnections = false
	cfg.DefaultStorage = newL2Storage(1<<20, nil)
	cfg.DownloadRateLimiter = rate.NewLimiter(rate.Inf, 0)

	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer cl.Close()

	if cfg.DownloadRateLimiter.Burst() <= 0 {
		t.Fatalf("DownloadRateLimiter.Burst() = %d, want > 0", cfg.DownloadRateLimiter.Burst())
	}
	if cfg.DownloadRateLimiter.Tokens() <= 0 {
		t.Fatalf("DownloadRateLimiter.Tokens() = %v, want > 0", cfg.DownloadRateLimiter.Tokens())
	}
}
