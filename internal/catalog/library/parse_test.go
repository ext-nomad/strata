package library

import (
	"reflect"
	"testing"
)

func TestParseReleaseMeta(t *testing.T) {
	tests := []struct {
		title    string
		expected ReleaseMeta
	}{
		{
			title: "Dune.Part.Two.2024.2160p.UHD.Remux.DV.HDR10+.TrueHD.Atmos.7.1-FraMeSToR",
			expected: ReleaseMeta{
				Is4K:     true,
				Is1080p:  false,
				IsHDR:    true,
				IsDV:     true,
				IsAtmos:  true,
				Is51:     true, // TrueHD matches 5.1/surround
				IsStereo: false,
				IsRemux:  true,
			},
		},
		{
			title: "Silo.S01E01.1080p.WEB-DL.DDP5.1.Atmos.H.264",
			expected: ReleaseMeta{
				Is4K:     false,
				Is1080p:  true,
				IsHDR:    false,
				IsDV:     false,
				IsAtmos:  true,
				Is51:     true,
				IsStereo: false,
				IsRemux:  false,
			},
		},
		{
			title: "Movie.2024.1080p.downscaled.to.720p.AAC2.0",
			expected: ReleaseMeta{
				Is4K:     false,
				Is1080p:  false, // 720p excludes 1080p
				IsHDR:    false,
				IsDV:     false,
				IsAtmos:  false,
				Is51:     false,
				IsStereo: true,
				IsRemux:  false,
			},
		},
		{
			title: "The.Matrix.1999.4K.Dolby.Vision.HDR.DTS-HD.MA.5.1",
			expected: ReleaseMeta{
				Is4K:     true,
				Is1080p:  false,
				IsHDR:    true,
				IsDV:     true,
				IsAtmos:  false,
				Is51:     true,
				IsStereo: false,
				IsRemux:  false,
			},
		},
		{
			title: "Sample.Video.FHD.MP3",
			expected: ReleaseMeta{
				Is4K:     false,
				Is1080p:  true,
				IsHDR:    false,
				IsDV:     false,
				IsAtmos:  false,
				Is51:     false,
				IsStereo: true,
				IsRemux:  false,
			},
		},
		{
			title: "Show.S01E01.1080p.WEB-DL.DDP2.0",
			expected: ReleaseMeta{
				Is4K:     false,
				Is1080p:  true,
				IsHDR:    false,
				IsDV:     false,
				IsAtmos:  false,
				Is51:     false,
				IsStereo: true,
				IsRemux:  false,
			},
		},
		{
			title: "Movie.2024.1080p.WEB-DL.DDP5.1",
			expected: ReleaseMeta{
				Is4K:     false,
				Is1080p:  true,
				IsHDR:    false,
				IsDV:     false,
				IsAtmos:  false,
				Is51:     true,
				IsStereo: false,
				IsRemux:  false,
			},
		},
		{
			title: "Movie.2024.1080p.WEB-DL.EAC3",
			expected: ReleaseMeta{
				Is4K:     false,
				Is1080p:  true,
				IsHDR:    false,
				IsDV:     false,
				IsAtmos:  false,
				Is51:     true,
				IsStereo: false,
				IsRemux:  false,
			},
		},
		{
			title: "Movie.2024.1080p.TrueHD.7.1",
			expected: ReleaseMeta{
				Is4K:     false,
				Is1080p:  true,
				IsHDR:    false,
				IsDV:     false,
				IsAtmos:  false,
				Is51:     true,
				IsStereo: false,
				IsRemux:  false,
			},
		},
	}

	for _, tt := range tests {
		got := ParseReleaseMeta(tt.title)
		if !reflect.DeepEqual(got, tt.expected) {
			t.Errorf("ParseReleaseMeta(%q) = %+v, want %+v", tt.title, got, tt.expected)
		}
	}
}

func TestExtractStubHash8(t *testing.T) {
	tests := []struct {
		name     string
		expected string
	}{
		{"Inception.2010.1080p_abcd1234.mkv", "abcd1234"},
		{"Breaking.Bad.S01E01_ABCD5678.mkv", "abcd5678"},
		{"Movie.Name_12345678", "12345678"},
		{"Inception.2010.1080p.mkv", ""},
		{"Movie_1234.mkv", ""},
		{"", ""},
	}

	for _, tt := range tests {
		got := ExtractStubHash8(tt.name)
		if got != tt.expected {
			t.Errorf("ExtractStubHash8(%q) = %q, want %q", tt.name, got, tt.expected)
		}
	}
}

func TestStripStubHash8(t *testing.T) {
	tests := []struct {
		name     string
		expected string
	}{
		{"Inception.2010.1080p_abcd1234.mkv", "Inception.2010.1080p_abcd1234.mkv"},
		{"Inception.2010.1080p_abcd1234", "Inception.2010.1080p"},
		{"Movie.Name.2024.mkv", "Movie.Name.2024.mkv"},
		{"Movie_1234.mkv", "Movie_1234.mkv"},
		{"", ""},
	}

	for _, tt := range tests {
		got := StripStubHash8(tt.name)
		if got != tt.expected {
			t.Errorf("StripStubHash8(%q) = %q, want %q", tt.name, got, tt.expected)
		}
	}
}

func TestExtractStreamHash40(t *testing.T) {
	tests := []struct {
		rawURL   string
		expected string
	}{
		{"http://127.0.0.1:8080/stream?link=0123456789abcdef0123456789abcdef01234567", "0123456789abcdef0123456789abcdef01234567"},
		{"http://127.0.0.1:8080/stream?link=ABCDEF0123456789ABCDEF0123456789ABCDEF01&other=1", "abcdef0123456789abcdef0123456789abcdef01"},
		{"http://127.0.0.1:8080/stream?link=short", ""},
		{"invalid", ""},
	}

	for _, tt := range tests {
		got := ExtractStreamHash40(tt.rawURL)
		if got != tt.expected {
			t.Errorf("ExtractStreamHash40(%q) = %q, want %q", tt.rawURL, got, tt.expected)
		}
	}
}

func TestStripNonAlnum(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"Blade Runner 2049 (1080p)!", "bladerunner20491080p"},
		{"Silo.S01E08_Test-File", "silos01e08testfile"},
		{"", ""},
	}

	for _, tt := range tests {
		got := StripNonAlnum(tt.input)
		if got != tt.expected {
			t.Errorf("StripNonAlnum(%q) = %q, want %q", tt.input, got, tt.expected)
		}
	}
}

func TestTitleFromFilename(t *testing.T) {
	tests := []struct {
		filename string
		expected string
	}{
		{"Your_Friends_Neighbors_S01E09_17361ba1.mkv", "Your Friends Neighbors S01E09"},
		{"Breaking.Bad.S05E16.1080p_A1B2C3D4.mkv", "Breaking Bad S05E16 1080p"},
		{"Movie.Title_2024.1080p_12345678.mkv", "Movie Title 2024 1080p"},
		{"Inception.2010.1080p.mkv", "Inception 2010 1080p"},
	}

	for _, tt := range tests {
		got := TitleFromFilename(tt.filename)
		if got != tt.expected {
			t.Errorf("TitleFromFilename(%q) = %q, want %q", tt.filename, got, tt.expected)
		}
	}
}

func TestTitleFromStubName(t *testing.T) {
	tests := []struct {
		name      string
		wantTitle string
		wantYear  int
	}{
		{"Inception_2010_1080p_abcd1234.mkv", "Inception", 2010},
		{"The_Dark_Knight_2008_2160p_Remux_12345678.mkv", "The Dark Knight", 2008},
		{"Interstellar_2014_abcd1234.mkv", "Interstellar", 2014},
		{"Alien_1080p_abcd1234.mkv", "Alien", 0},
	}

	for _, tt := range tests {
		title, year := TitleFromStubName(tt.name)
		if title != tt.wantTitle || year != tt.wantYear {
			t.Errorf("TitleFromStubName(%q) = (%q, %d), want (%q, %d)", tt.name, title, year, tt.wantTitle, tt.wantYear)
		}
	}
}

func TestShowQueryAndNameFromPath(t *testing.T) {
	tests := []struct {
		path     string
		wantName string
		wantYear string
	}{
		{
			path:     "/tv/A_Good_Girls_Guide_to_Murder (2024)/Season.01/A_Good_Girls_Guide_to_Murder_S01E01_12345678.mkv",
			wantName: "A Good Girls Guide to Murder",
			wantYear: "2024",
		},
		{
			path:     "/tv/Breaking_Bad/Season 02/ep.mkv",
			wantName: "Breaking Bad",
			wantYear: "",
		},
		{
			path:     "/tv/flat_episode.mkv",
			wantName: "",
			wantYear: "",
		},
	}

	for _, tt := range tests {
		name, year := ShowQueryFromPath(tt.path)
		if name != tt.wantName || year != tt.wantYear {
			t.Errorf("ShowQueryFromPath(%q) = (%q, %q), want (%q, %q)", tt.path, name, year, tt.wantName, tt.wantYear)
		}
		gotName := ShowNameFromEpisodePath(tt.path)
		if gotName != tt.wantName {
			t.Errorf("ShowNameFromEpisodePath(%q) = %q, want %q", tt.path, gotName, tt.wantName)
		}
	}
}

func TestParseEpisodeStubName(t *testing.T) {
	tests := []struct {
		filename   string
		wantShow   string
		wantSeason int
		wantEp     int
		wantHash8  string
		wantOK     bool
	}{
		{
			filename:   "Silo_S01E05_1234abcd.mkv",
			wantShow:   "Silo",
			wantSeason: 1,
			wantEp:     5,
			wantHash8:  "1234abcd",
			wantOK:     true,
		},
		{
			filename:   "Breaking_Bad_S02E10_ABCD5678.mkv",
			wantShow:   "Breaking_Bad",
			wantSeason: 2,
			wantEp:     10,
			wantHash8:  "abcd5678",
			wantOK:     true,
		},
		{
			filename: "Invalid_Stub.mkv",
			wantOK:   false,
		},
		{
			filename: "Show_S01E01_nothex88.mkv",
			wantOK:   false,
		},
	}

	for _, tt := range tests {
		show, s, ep, hash8, ok := ParseEpisodeStubName(tt.filename)
		if ok != tt.wantOK {
			t.Fatalf("ParseEpisodeStubName(%q) ok = %v, want %v", tt.filename, ok, tt.wantOK)
		}
		if ok {
			if show != tt.wantShow || s != tt.wantSeason || ep != tt.wantEp || hash8 != tt.wantHash8 {
				t.Errorf("ParseEpisodeStubName(%q) = (%q, %d, %d, %q), want (%q, %d, %d, %q)",
					tt.filename, show, s, ep, hash8, tt.wantShow, tt.wantSeason, tt.wantEp, tt.wantHash8)
			}
		}
	}
}
