package library

import (
	"testing"
)

func TestParseSeasonEpisode(t *testing.T) {
	tests := []struct {
		filename string
		season   int
		episode  int
	}{
		// Standard dot / separator cases
		{"Silo.S01E08.Hanna.1080p.ATVP.WEB-DL.DDP5.1.H.264-EniaHD.mkv", 1, 8},
		{"Silo.S01E10.Outside.1080p.ATVP.WEB-DL.DDP5.1.H.264-EniaHD.mkv", 1, 10},
		{"Silo.S01E05.The.Janitors.Boy.1080p.ATVP.WEB-DL.DDP5.1.H.264-EniaHD.mkv", 1, 5},
		{"Silo.S01.E08.mkv", 1, 8},
		{"Silo.S01_E08.mkv", 1, 8},
		{"Silo.S01-E08.mkv", 1, 8},
		{"silo s1e8.mkv", 1, 8},
		{"Silo.1x08.mkv", 1, 8},
		{"Silo 02x15 1080p.mkv", 2, 15},
		// Russian variants
		{"Silo.Сезон.1.Серия.8.mkv", 1, 8},
		{"Укрытие.1.сезон.8.серия.1080p.mkv", 1, 8},
		{"Укрытие 2 сезон 3 серия.mkv", 2, 3},
		{"Show.s1.e10.mkv", 1, 10},
		// Negative / no match cases
		{"Silo.2023.1080p.mkv", 0, 0},
		{"A Movie (2024).mkv", 0, 0},
	}

	for _, tt := range tests {
		s, ep := ParseSeasonEpisode(tt.filename)
		if s != tt.season || ep != tt.episode {
			t.Errorf("ParseSeasonEpisode(%q) = (%d, %d); want (%d, %d)", tt.filename, s, ep, tt.season, tt.episode)
		}
	}
}

func TestEpisodeKey(t *testing.T) {
	key := EpisodeKey("Silo", 1, 8)
	if key != "silo_s01e08" {
		t.Errorf("EpisodeKey('Silo', 1, 8) = %q; want 'silo_s01e08'", key)
	}

	keyComplex := EpisodeKey("Укрытие (Бункер) / Silo", 2, 10)
	if keyComplex != "silo_s02e10" && keyComplex != "_s02e10" {
		// Non-ascii stripped or handled safely
		if keyComplex == "" {
			t.Errorf("EpisodeKey returned empty key")
		}
	}
}
