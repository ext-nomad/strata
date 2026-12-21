package engines

import (
	"testing"
)

func TestNormalizeTitle(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"The Matrix (1999) 1080p BluRay", "thematrix"},
		{"Dune: Part Two (2024)", "duneparttwo"},
		{"Breaking Bad (2008) 2160p UHD", "breakingbad"},
		{"Movie Name 4k", "moviename"},
		{"Silo 2023 web-dl", "silo"},
	}

	for _, tt := range tests {
		got := normalizeTitle(tt.input)
		if got != tt.want {
			t.Errorf("normalizeTitle(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}

func TestBlacklistData_MatchTitleAndHash(t *testing.T) {
	bl := BlacklistData{
		Hashes: map[string]string{
			"0123456789abcdef0123456789abcdef01234567": "bad torrent",
		},
		Titles: []string{
			"thematrix",
			"breakingbad",
		},
	}

	if !bl.MatchTitle("The Matrix (1999) 1080p") {
		t.Errorf("expected MatchTitle to match 'The Matrix (1999) 1080p'")
	}
	if !bl.MatchTitle("Breaking Bad 2008") {
		t.Errorf("expected MatchTitle to match 'Breaking Bad 2008'")
	}
	if bl.MatchTitle("Interstellar 2014") {
		t.Errorf("expected MatchTitle to not match 'Interstellar 2014'")
	}

	if !bl.MatchHash("0123456789abcdef0123456789abcdef01234567") {
		t.Errorf("expected MatchHash to match exact lowercase hash")
	}
	if !bl.MatchHash("0123456789ABCDEF0123456789ABCDEF01234567") {
		t.Errorf("expected MatchHash to match uppercase hash")
	}
	if bl.MatchHash("otherhash") {
		t.Errorf("expected MatchHash to not match unknown hash")
	}

	emptyBL := BlacklistData{}
	if emptyBL.MatchHash("0123456789abcdef0123456789abcdef01234567") {
		t.Errorf("expected empty BlacklistData to not match hash")
	}
}
