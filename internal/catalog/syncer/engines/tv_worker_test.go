package engines

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/config"
	"strata/internal/metadb"
)

func newTestWorker(t *testing.T) *TVWorker {
	t.Helper()
	tmpDir := t.TempDir()

	db, err := metadb.New(filepath.Join(tmpDir, "strata.db"), nil)
	if err != nil {
		t.Fatalf("failed to create metadb for test: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	cfg := TVWorkerConfig{
		TVDir: filepath.Join(tmpDir, "tv"),
		DB:    db,
		Language: config.LanguageConfig{
			PreferredTerms: []string{"ita", "italian"},
			PreferredFlags: []string{"IT"},
			ExcludedFlags:  []string{"ES", "FR", "DE"},
		},
		Weights: config.TVWeights{
			Res4K:             100,
			Res1080p:          50,
			DolbyVision:       30,
			HDR:               20,
			Atmos:             25,
			Audio51:           15,
			PreferredLanguage: 200,
			SeederTier100:     30,
			SeederTier50:      20,
			SeederTier20:      10,
			Fullpack:          50,
			MinSeeders:        5,
			MinSeeders4K:      10,
			SeasonSkipScore:   300,
		},
		Registry: make(map[string]TVEpisodeEntry),
	}
	return NewTVWorker(cfg)
}

func TestTVShowItemFromTMDB(t *testing.T) {
	show := tmdb.TVShow{
		ID:           1399,
		Name:         "Game of Thrones",
		FirstAirDate: "2011-04-17",
	}

	item := TVShowItemFromTMDB(show)
	if item.TMDBID != 1399 {
		t.Errorf("TMDBID = %d; want 1399", item.TMDBID)
	}
	if item.Title != "Game of Thrones" {
		t.Errorf("Title = %q; want 'Game of Thrones'", item.Title)
	}
	if item.Year != 2011 {
		t.Errorf("Year = %d; want 2011", item.Year)
	}
}

func TestTVWorker_ExtractSeason(t *testing.T) {
	tests := []struct {
		title    string
		expected int
	}{
		{"Show.S02.1080p", 2},
		{"Show.s04.2160p", 4},
		{"Show S03 (2020)", 3},
		{"Show Season 5 1080p", 5},
		{"Show.Сезон.3.1080p", 3},
		{"Show 1080p (no season info)", 1},
		{"Укрытие (Бункер) _ Silo, S1E1-10 of 10 (2023) WEB-DL 1080p-Невафильм RUS", 1},
		{"Silo.S01.1080p.ATVP.WEB-DL.DDP5.1.H.264-EniaHD", 1},
		{"Укрытие / Silo [S01] (2023) WEB-DL 1080p", 1},
		{"Бункер 2 сезон 1080p", 2},
		{"Show 2 сезон 1080p", 2},
		{"Show 1-й сезон 1080p", 1},
		{"Show 3 season 1080p", 3},
	}

	for _, tt := range tests {
		got := extractTVSeason(tt.title)
		if got != tt.expected {
			t.Errorf("extractTVSeason(%q) = %d; want %d", tt.title, got, tt.expected)
		}
	}
}

func TestTVWorker_ExtractSeasonSpan(t *testing.T) {
	tests := []struct {
		title    string
		hasSpan  bool
		expected [2]int
	}{
		{"Show S01-S03 Complete", true, [2]int{1, 3}},
		{"Show Season 2-4 1080p", true, [2]int{2, 4}},
		{"Show Complete Series", true, [2]int{1, 99}},
		{"Show S02E01 1080p", false, [2]int{0, 0}},
		{"Бункер Сезоны 1-3 Complete", true, [2]int{1, 3}},
		{"Укрытие 1-2 сезоны 1080p", true, [2]int{1, 2}},
	}

	for _, tt := range tests {
		span := extractTVSeasonSpan(tt.title)
		if tt.hasSpan {
			if span == nil {
				t.Fatalf("extractTVSeasonSpan(%q) expected span, got nil", tt.title)
			}
			if *span != tt.expected {
				t.Errorf("extractTVSeasonSpan(%q) = %v; want %v", tt.title, *span, tt.expected)
			}
		} else {
			if span != nil {
				t.Errorf("extractTVSeasonSpan(%q) expected nil, got %v", tt.title, *span)
			}
		}
	}
}

func TestTVWorker_ExtractSeeders(t *testing.T) {
	title := "Show.S01.1080p 👤 142"
	seeders := extractSeeders(title)
	if seeders != 142 {
		t.Errorf("extractSeeders(%q) = %d; want 142", title, seeders)
	}

	noSeeders := "Show.S01.1080p"
	if extractSeeders(noSeeders) != 0 {
		t.Errorf("extractSeeders without seeders = %d; want 0", extractSeeders(noSeeders))
	}
}

func TestTVWorker_IsFullpack(t *testing.T) {
	tests := []struct {
		title      string
		isFullpack bool
	}{
		{"Show S01 Complete 1080p", true},
		{"Show Season 2 Full Pack", true},
		{"Show S01E01-E08 1080p", true},
		{"Show.S01E01.1080p.WEB-DL", false},
		{"Укрытие (Бункер) _ Silo, S1E1-10 of 10 (2023) WEB-DL 1080p-Невафильм RUS", true},
		{"Silo.S01.1080p.ATVP.WEB-DL.DDP5.1.H.264-EniaHD", true},
		{"Укрытие / Silo [S01] (2023) WEB-DL 1080p", true},
		{"Укрытие 1 сезон 8 серия.mkv", false},
	}

	for _, tt := range tests {
		got := isTVFullpack(tt.title)
		if got != tt.isFullpack {
			t.Errorf("isTVFullpack(%q) = %v; want %v", tt.title, got, tt.isFullpack)
		}
	}
}

func TestTVWorker_CalculateQualityScore(t *testing.T) {
	w := newTestWorker(t)

	score4k := w.calculateQualityScore("Show S01 2160p 4K HDR Atmos ITA 👤 120", 120, w.weights)
	score1080p := w.calculateQualityScore("Show S01 1080p 👤 10", 10, w.weights)
	score720p := w.calculateQualityScore("Show S01 720p 👤 50", 50, w.weights)

	if score4k <= score1080p {
		t.Errorf("score4k (%d) should be > score1080p (%d)", score4k, score1080p)
	}
	if score720p != 0 {
		t.Errorf("720p should receive 0 score, got %d", score720p)
	}
}

func TestTVWorker_ClassifyStream(t *testing.T) {
	w := newTestWorker(t)

	raw := prowlarr.Stream{
		Title:    "Show.S01.2160p.UHD.HDR.ITA.ENG 👤 45",
		InfoHash: "abcd1234ef567890abcd1234ef567890abcd1234",
		SizeGB:   15.5,
	}

	stream := w.classifyStream(raw)
	if stream == nil {
		t.Fatalf("classifyStream returned nil for valid stream")
	}

	if stream.Season != 1 {
		t.Errorf("stream.Season = %d; want 1", stream.Season)
	}
	if stream.Seeders != 45 {
		t.Errorf("stream.Seeders = %d; want 45", stream.Seeders)
	}
	if !stream.IsFullpack {
		t.Errorf("expected stream to be classified as fullpack")
	}

	// Excluded language test
	exclRaw := prowlarr.Stream{
		Title:    "Show.S01.1080p.SPANISH.ES 👤 50",
		InfoHash: "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
	}
	if got := w.classifyStream(exclRaw); got != nil {
		t.Errorf("expected excluded language stream to return nil, got %+v", got)
	}
}

func TestTVWorker_ClassifyAndFilter(t *testing.T) {
	w := newTestWorker(t)

	streams := []prowlarr.Stream{
		{Title: "Show.S01.1080p 👤 25", InfoHash: "1111111111111111111111111111111111111111"},
		{Title: "Show.S02.1080p 👤 25", InfoHash: "2222222222222222222222222222222222222222"},
		{Title: "Show.S03.1080p 👤 25", InfoHash: "3333333333333333333333333333333333333333"},
		{Title: "Show.S02E99.1080p 👤 25", InfoHash: "4444444444444444444444444444444444444444"}, // Exceeds TMDB max ep
	}

	tmdbEps := map[int]int{1: 10, 2: 10, 3: 10}
	filtered := w.classifyAndFilter(streams, 1, 2, tmdbEps)

	if len(filtered) != 2 {
		t.Fatalf("expected 2 streams within season 1-2, got %d", len(filtered))
	}
	for _, s := range filtered {
		if s.Season < 1 || s.Season > 2 {
			t.Errorf("unexpected season %d in filtered results", s.Season)
		}
	}
}

func TestTVWorker_DeadPacksAndEpisodeKey(t *testing.T) {
	w := newTestWorker(t)

	key := library.EpisodeKey("Game of Thrones", 1, 1)
	if key != "gameofthrones_s01e01" {
		t.Errorf("expected 'gameofthrones_s01e01', got %q", key)
	}

	deadHashes := map[string]bool{"abc12345": true}
	deadEps := map[string]bool{key: true}

	w.SetDeadPacks(deadHashes, deadEps)
	if !w.isDeadPackHash("ABC12345") {
		t.Errorf("expected ABC12345 to be recognized as dead pack hash")
	}
	if !w.isDeadEpisode(key) {
		t.Errorf("expected %q to be recognized as dead episode", key)
	}
}

func TestTVWorker_ProcessShowEmpty(t *testing.T) {
	w := newTestWorker(t)
	ctx := context.Background()

	// Empty title
	stats, _, err := w.ProcessShow(ctx, TVShowItem{Title: ""})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.Shows != 0 {
		t.Errorf("expected 0 shows, got %d", stats.Shows)
	}
}

func TestTVWorker_DeregisterAndStubManagement(t *testing.T) {
	w := newTestWorker(t)
	tmpDir := t.TempDir()

	// Test CreateMKV
	stubPath := filepath.Join(tmpDir, "test_s01e01.mkv")
	created := w.CreateMKV(stubPath, "http://localhost:8080/stream?link=123", 1024*1024, "magnet:?xt=urn:btih:123")
	if !created {
		t.Fatalf("CreateMKV failed")
	}
	if _, err := os.Stat(stubPath); err != nil {
		t.Fatalf("stub file was not created: %v", err)
	}

	// Register episode
	w.registerEpisode("testshow_s01e01", 150, "hash123", stubPath, "single", "tt12345")
	if _, ok := w.registry["testshow_s01e01"]; !ok {
		t.Errorf("expected episode to be registered in memory")
	}
	eps, err := w.db.AllEpisodes()
	if err != nil || len(eps) != 1 {
		t.Fatalf("expected 1 episode in metadb, got %d, err=%v", len(eps), err)
	}

	// Remove stub file
	w.RemoveStubFile(stubPath)
	if _, err := os.Stat(stubPath); !os.IsNotExist(err) {
		t.Errorf("expected stub file to be removed")
	}

	// Deregister episode
	w.DeregisterEpisode("testshow_s01e01")
	if _, ok := w.registry["testshow_s01e01"]; ok {
		t.Errorf("expected episode to be deregistered from memory")
	}
	epsAfter, err := w.db.AllEpisodes()
	if err != nil || len(epsAfter) != 0 {
		t.Fatalf("expected 0 episodes in metadb after deregister, got %d, err=%v", len(epsAfter), err)
	}
}

func TestTVWorker_ClassifyStream_Silo(t *testing.T) {
	w := newTestWorker(t)

	raw := prowlarr.Stream{
		Title:    "Укрытие (Бункер) _ Silo, S1E1-10 of 10 (2023) WEB-DL 1080p-Невафильм RUS 👤 40",
		InfoHash: "e6f9a0c2834b9d3b81d77c4e51082c5f110c7a52",
		SizeGB:   25.4,
	}

	stream := w.classifyStream(raw)
	if stream == nil {
		t.Fatalf("classifyStream returned nil for Silo release")
	}

	if stream.Season != 1 {
		t.Errorf("stream.Season = %d; want 1", stream.Season)
	}
	if !stream.IsFullpack {
		t.Errorf("expected stream to be classified as fullpack")
	}
	if stream.IsPartialPack {
		t.Errorf("expected complete pack (10 of 10) not to be marked as partial pack")
	}
}

func TestTVWorker_Silo_EpisodeFiles(t *testing.T) {
	files := []struct {
		name    string
		season  int
		episode int
	}{
		{"Silo.S01E08.Hanna.1080p.ATVP.WEB-DL.DDP5.1.H.264-EniaHD.mkv", 1, 8},
		{"Silo.S01E10.Outside.1080p.ATVP.WEB-DL.DDP5.1.H.264-EniaHD.mkv", 1, 10},
		{"Silo.S01E05.The.Janitors.Boy.1080p.ATVP.WEB-DL.DDP5.1.H.264-EniaHD.mkv", 1, 5},
	}

	for _, f := range files {
		s, ep := extractSeason(f.name), extractEpisode(f.name)
		if s != f.season || ep != f.episode {
			t.Errorf("File %q parsed as S%02dE%02d, want S%02dE%02d", f.name, s, ep, f.season, f.episode)
		}
	}
}

func TestExtractTVEpisode_Regression(t *testing.T) {
	if got := extractTVEpisode("Show 1x05 1080p"); got != 5 {
		t.Errorf("extractTVEpisode(\"Show 1x05 1080p\") = %d; want 5", got)
	}
}

func extractSeason(name string) int {
	s, _ := library.ParseSeasonEpisode(name)
	return s
}

func extractEpisode(name string) int {
	_, ep := library.ParseSeasonEpisode(name)
	return ep
}
