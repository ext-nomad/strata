package library

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

func TestMagnetAndHash(t *testing.T) {
	// 1. HashFromMagnet
	// 40-char hex (lowercase & uppercase)
	hexHash := "0123456789abcdef0123456789abcdef01234567"
	magLower := "magnet:?xt=urn:btih:" + hexHash
	if got := HashFromMagnet(magLower); got != hexHash {
		t.Errorf("HashFromMagnet(lower) = %q, want %q", got, hexHash)
	}

	magUpper := "magnet:?xt=urn:btih:" + strings.ToUpper(hexHash)
	if got := HashFromMagnet(magUpper); got != hexHash {
		t.Errorf("HashFromMagnet(upper) = %q, want %q", got, hexHash)
	}

	// 32-char base32
	// 20 zero bytes base32 without padding is 32 'A's.
	b32Hash := "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	magB32 := "magnet:?xt=urn:btih:" + b32Hash
	if got := HashFromMagnet(magB32); got != strings.ToLower(b32Hash) {
		t.Errorf("HashFromMagnet(b32) = %q, want %q", got, strings.ToLower(b32Hash))
	}

	// Empty / invalid magnets
	invalidMagnets := []string{
		"",
		"not-a-magnet",
		"http://example.com/torrent",
		"magnet:?dn=TestMovie",
		"magnet:?xt=urn:sha1:1234567890123456789012345678901234567890",
		"magnet:?xt=urn:btih:short",
	}
	for _, m := range invalidMagnets {
		if got := HashFromMagnet(m); got != "" {
			t.Errorf("HashFromMagnet(%q) = %q, want empty", m, got)
		}
	}

	// 2. CanonicalHash
	// 32-char base32 to 40-char hex
	wantHex40Zeros := strings.Repeat("0", 40)
	if got := CanonicalHash(b32Hash); got != wantHex40Zeros {
		t.Errorf("CanonicalHash(32-char b32) = %q, want %q", got, wantHex40Zeros)
	}

	// 40-char hex trimmed and lowercased
	if got := CanonicalHash("  " + strings.ToUpper(hexHash) + "  "); got != hexHash {
		t.Errorf("CanonicalHash(hex with spaces/upper) = %q, want %q", got, hexHash)
	}

	// Non-32 or invalid base32 returns trimmed and lowercased
	if got := CanonicalHash("  SHORT  "); got != "short" {
		t.Errorf("CanonicalHash(short) = %q, want 'short'", got)
	}
	invalidB32 := "99999999999999999999999999999999" // '9' is not base32
	if got := CanonicalHash(invalidB32); got != invalidB32 {
		t.Errorf("CanonicalHash(invalid b32) = %q, want %q", got, invalidB32)
	}

	// 3. HashPrefix and HashSuffix
	fullHash := "0123456789abcdef"
	if got := HashPrefix(fullHash); got != "01234567" {
		t.Errorf("HashPrefix(%q) = %q, want '01234567'", fullHash, got)
	}
	if got := HashPrefix("1234"); got != "1234" {
		t.Errorf("HashPrefix('1234') = %q, want '1234'", got)
	}

	if got := HashSuffix(fullHash); got != "89abcdef" {
		t.Errorf("HashSuffix(%q) = %q, want '89abcdef'", fullHash, got)
	}
	if got := HashSuffix("5678"); got != "5678" {
		t.Errorf("HashSuffix('5678') = %q, want '5678'", got)
	}

	// 4. BuildMagnet
	built := BuildMagnet(hexHash, "Sample Movie", []string{"http://tr1.com/announce", "udp://tr2.com:80"})
	if !strings.HasPrefix(built, "magnet:?xt=urn:btih:"+hexHash) {
		t.Errorf("BuildMagnet missing xt prefix, got: %s", built)
	}
	if !strings.Contains(built, "&dn=Sample+Movie") {
		t.Errorf("BuildMagnet missing dn, got: %s", built)
	}
	if !strings.Contains(built, "&tr=http%3A%2F%2Ftr1.com%2Fannounce") || !strings.Contains(built, "&tr=udp%3A%2F%2Ftr2.com%3A80") {
		t.Errorf("BuildMagnet missing trackers, got: %s", built)
	}

	// 5. MergeTrackers (deduplication, order preservation, empty handling)
	list1 := []string{"  http://tr1.org/announce  ", "", "http://tr2.org/announce"}
	list2 := []string{"http://tr1.org/announce", "http://tr3.org/announce", "   "}
	merged := MergeTrackers(list1, list2)
	wantTrackers := []string{"http://tr1.org/announce", "http://tr2.org/announce", "http://tr3.org/announce"}
	if len(merged) != len(wantTrackers) {
		t.Fatalf("MergeTrackers returned %d items, want %d: %v", len(merged), len(wantTrackers), merged)
	}
	for i := range wantTrackers {
		if merged[i] != wantTrackers[i] {
			t.Errorf("MergeTrackers[%d] = %q, want %q", i, merged[i], wantTrackers[i])
		}
	}
}

func TestTorrentSource(t *testing.T) {
	hexHash := "0123456789abcdef0123456789abcdef01234567"

	// 1. ParseMagnetSource
	// Valid magnet with trackers and name
	validMag := BuildMagnet(hexHash, "Test Release", []string{"http://tr1.org/announce", "udp://tr2.org:1337"})
	src, err := ParseMagnetSource(validMag)
	if err != nil {
		t.Fatalf("ParseMagnetSource(valid) returned error: %v", err)
	}
	if src.Hash != hexHash {
		t.Errorf("ParseMagnetSource hash = %q, want %q", src.Hash, hexHash)
	}
	if len(src.Trackers) != 2 || src.Trackers[0] != "http://tr1.org/announce" || src.Trackers[1] != "udp://tr2.org:1337" {
		t.Errorf("ParseMagnetSource trackers mismatch: %v", src.Trackers)
	}

	// Invalid magnet (no hash)
	_, err = ParseMagnetSource("magnet:?dn=NoHash")
	if err == nil {
		t.Fatalf("ParseMagnetSource without hash expected error, got nil")
	}

	// 2. ParseTorrentFile
	// Minimal valid .torrent in memory
	info := metainfo.Info{
		PieceLength: 256 * 1024,
		Pieces:      make([]byte, 20),
		Name:        "sample.mkv",
		Length:      4096,
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode.Marshal(info) failed: %v", err)
	}

	mi := metainfo.MetaInfo{
		Announce:     "http://tracker1.org/announce",
		AnnounceList: [][]string{{"http://tracker1.org/announce"}, {"http://tracker2.org/announce"}},
		InfoBytes:    infoBytes,
	}
	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		t.Fatalf("mi.Write failed: %v", err)
	}
	torrentBytes := buf.Bytes()

	parsedSrc, err := ParseTorrentFile(torrentBytes)
	if err != nil {
		t.Fatalf("ParseTorrentFile(valid) returned error: %v", err)
	}
	expectedHash := mi.HashInfoBytes().HexString()
	if parsedSrc.Hash != expectedHash {
		t.Errorf("ParseTorrentFile hash = %q, want %q", parsedSrc.Hash, expectedHash)
	}
	if !bytes.Equal(parsedSrc.File, torrentBytes) {
		t.Errorf("ParseTorrentFile File bytes do not match input")
	}
	if len(parsedSrc.Trackers) < 2 {
		t.Errorf("ParseTorrentFile expected at least 2 trackers, got: %v", parsedSrc.Trackers)
	}

	// Garbage bytes
	_, err = ParseTorrentFile([]byte("completely invalid torrent binary data"))
	if err == nil {
		t.Fatalf("ParseTorrentFile(garbage) expected error, got nil")
	}

	// 3. RedactSecrets
	secretInput := "http://tracker.com/announce?passkey=secret123&name=myfilm&pk=sec456&authkey=auth789&apikey=api000&api_key=v3key111&api_key%3Dencv3key&X-Plex-Token=plextok&torrent_pass=tp111&uk=uk222&passkey%3Dencsecret&quality=1080p"
	redacted := RedactSecrets(secretInput)

	if strings.Contains(redacted, "secret123") || strings.Contains(redacted, "sec456") ||
		strings.Contains(redacted, "auth789") || strings.Contains(redacted, "api000") ||
		strings.Contains(redacted, "v3key111") || strings.Contains(redacted, "encv3key") ||
		strings.Contains(redacted, "plextok") || strings.Contains(redacted, "tp111") ||
		strings.Contains(redacted, "uk222") || strings.Contains(redacted, "encsecret") {
		t.Errorf("RedactSecrets leaked secrets: %s", redacted)
	}
	if !strings.Contains(redacted, "passkey=***") || !strings.Contains(redacted, "pk=***") ||
		!strings.Contains(redacted, "authkey=***") || !strings.Contains(redacted, "apikey=***") ||
		!strings.Contains(redacted, "api_key=***") || !strings.Contains(redacted, "api_key%3D***") ||
		!strings.Contains(redacted, "X-Plex-Token=***") || !strings.Contains(redacted, "torrent_pass=***") ||
		!strings.Contains(redacted, "uk=***") || !strings.Contains(redacted, "passkey%3D***") {
		t.Errorf("RedactSecrets missing masked tokens: %s", redacted)
	}
	if !strings.Contains(redacted, "name=myfilm") || !strings.Contains(redacted, "quality=1080p") {
		t.Errorf("RedactSecrets corrupted ordinary parameters: %s", redacted)
	}
}

func TestOpenIdentity_ResolveOpenTarget(t *testing.T) {
	hash := "1111222233334444555566667777888899990000"
	files := []TorrentFile{
		{Index: 1, Path: "Movie.1080p.mkv", Length: 1000},
		{Index: 2, Path: "Movie.2160p.mkv", Length: 2000},
	}

	// 1. Direct match by size and normalized name
	target, err := ResolveOpenTarget(hash, 0, 1000, "Movie.1080p_99990000.mkv", files)
	if err != nil {
		t.Fatalf("ResolveOpenTarget expected success, got: %v", err)
	}
	if target.FileIndex != 1 || target.Hash != hash {
		t.Errorf("ResolveOpenTarget got index %d, want 1", target.FileIndex)
	}

	// 2. Fallback to urlIndex when name/size match fails
	// Multiple files with matching size but neither name normalizes to virtualPath
	ambiguousFiles := []TorrentFile{
		{Index: 1, Path: "bonus_disc1.iso", Length: 500},
		{Index: 2, Path: "bonus_disc2.iso", Length: 500},
	}
	targetFallback, err := ResolveOpenTarget(hash, 2, 500, "Unrelated.mkv", ambiguousFiles)
	if err != nil {
		t.Fatalf("ResolveOpenTarget fallback expected success, got: %v", err)
	}
	if targetFallback.FileIndex != 2 {
		t.Errorf("ResolveOpenTarget fallback got index %d, want 2", targetFallback.FileIndex)
	}

	// 3. ErrOpenTargetUnresolved when files list is empty / unmatching and urlIndex <= 0
	_, err = ResolveOpenTarget(hash, 0, 99999, "Virtual.mkv", files)
	if !errors.Is(err, ErrOpenTargetUnresolved) {
		t.Errorf("ResolveOpenTarget expected ErrOpenTargetUnresolved, got: %v", err)
	}

	_, err = ResolveOpenTarget(hash, 0, 1000, "Virtual.mkv", nil)
	if !errors.Is(err, ErrOpenTargetUnresolved) {
		t.Errorf("ResolveOpenTarget on nil files expected ErrOpenTargetUnresolved, got: %v", err)
	}
}
