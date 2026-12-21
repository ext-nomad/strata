package engines

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/time/rate"

	"strata/internal/catalog"
	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/rottentomatoes"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/config"
	"strata/internal/metadb"
	"strata/internal/services"
)

func TestClientSource_HotReloadAndOverridePrecedence(t *testing.T) {
	tmpDir := t.TempDir()

	cfgInitial := config.Config{}
	cfgInitial.Storage.PhysicalSourcePath = tmpDir
	cfgInitial.MediaServer.Type = "none"
	cfgInitial.Prowlarr.Enabled = false
	cfgInitial.Seerr.Enabled = false
	cfgInitial.TMDB.APIKey = "initial-tmdb-key"
	defM := config.DefaultMovieWeights()
	defT := config.DefaultTVWeights()
	cfgInitial.QualityScoringConfig.Movies = &defM
	cfgInitial.QualityScoringConfig.TV = &defT

	svc := services.NewContainer(&cfgInitial, nil, nil)

	// Create all 5 structures with Services: svc and no direct overrides
	movieEng := NewMovieEngine(MovieEngineConfig{
		Services:  svc,
		LogsDir:   tmpDir,
		MoviesDir: tmpDir,
	})
	tvEng := NewTVEngine(TVEngineConfig{
		Services: svc,
		LogsDir:  tmpDir,
		TVDir:    tmpDir,
	})
	watchlistEng := NewWatchlistEngine(WatchlistConfig{
		Services:  svc,
		LogsDir:   tmpDir,
		MoviesDir: tmpDir,
		TVDir:     tmpDir,
	})
	movieWorker := movieEng.Worker()
	tvWorker := tvEng.Worker()
	insp := NewInspector(&cfgInitial, svc)

	// 1. Verify state BEFORE reload
	if movieEng.getProwlarr() != nil {
		t.Errorf("expected movieEng.getProwlarr() == nil before reload")
	}
	if movieWorker.getProwlarr() != nil {
		t.Errorf("expected movieWorker.getProwlarr() == nil before reload")
	}
	if tvEng.getProwlarr() != nil {
		t.Errorf("expected tvEng.getProwlarr() == nil before reload")
	}
	if tvWorker.getProwlarr() != nil {
		t.Errorf("expected tvWorker.getProwlarr() == nil before reload")
	}
	if watchlistEng.getSeerr() != nil {
		t.Errorf("expected watchlistEng.getSeerr() == nil before reload")
	}
	if movieEng.getRottenTomatoes() == nil {
		t.Fatalf("expected movieEng.getRottenTomatoes() != nil before reload")
	}
	if movieEng.getRottenTomatoes() != svc.GetRottenTomatoes() {
		t.Errorf("expected movieEng.getRottenTomatoes() == svc.GetRottenTomatoes()")
	}
	if watchlistEng.getMediaServer() == nil || watchlistEng.getMediaServer().ServerType() != "none" {
		t.Errorf("expected initial mediaServer to be none, got %v", watchlistEng.getMediaServer())
	}

	// 2. Mock servers for hot-reload
	prowlarrSrv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode([]prowlarr.ProwlarrResult{})
	}))
	defer prowlarrSrv.Close()

	seerrSrv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(map[string]interface{}{"results": []interface{}{}})
	}))
	defer seerrSrv.Close()

	mediaSrv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.WriteHeader(http.StatusOK)
	}))
	defer mediaSrv.Close()

	cfgUpdated := cfgInitial
	cfgUpdated.Prowlarr.Enabled = true
	cfgUpdated.Prowlarr.URL = prowlarrSrv.URL
	cfgUpdated.Prowlarr.APIKey = "new-prowlarr-key"
	cfgUpdated.Seerr.Enabled = true
	cfgUpdated.Seerr.URL = seerrSrv.URL
	cfgUpdated.Seerr.APIKey = "new-seerr-key"
	cfgUpdated.TMDB.APIKey = "new-tmdb-key"
	cfgUpdated.MediaServer.Type = "jellyfin"
	cfgUpdated.MediaServer.URL = mediaSrv.URL
	cfgUpdated.MediaServer.Token = "new-jelly-token"

	// Apply configuration hot-reload
	svc.ApplyConfig(&cfgUpdated)

	// 3. Verify that WITHOUT recreating engines/workers, new clients are immediately visible
	if movieEng.getProwlarr() == nil {
		t.Fatalf("expected movieEng.getProwlarr() != nil after reload")
	}
	if movieEng.getProwlarr() != svc.GetProwlarr() {
		t.Errorf("expected movieEng.getProwlarr() == svc.GetProwlarr()")
	}

	if movieWorker.getProwlarr() == nil {
		t.Fatalf("expected movieWorker.getProwlarr() != nil after reload")
	}
	if movieWorker.getProwlarr() != svc.GetProwlarr() {
		t.Errorf("expected movieWorker.getProwlarr() == svc.GetProwlarr()")
	}

	if tvEng.getProwlarr() == nil {
		t.Fatalf("expected tvEng.getProwlarr() != nil after reload")
	}
	if tvEng.getProwlarr() != svc.GetProwlarr() {
		t.Errorf("expected tvEng.getProwlarr() == svc.GetProwlarr()")
	}

	if tvWorker.getProwlarr() == nil {
		t.Fatalf("expected tvWorker.getProwlarr() != nil after reload")
	}
	if tvWorker.getProwlarr() != svc.GetProwlarr() {
		t.Errorf("expected tvWorker.getProwlarr() == svc.GetProwlarr()")
	}

	if insp.movieWorker.getProwlarr() != svc.GetProwlarr() {
		t.Errorf("expected insp.movieWorker.getProwlarr() == svc.GetProwlarr()")
	}
	if insp.tvWorker.getProwlarr() != svc.GetProwlarr() {
		t.Errorf("expected insp.tvWorker.getProwlarr() == svc.GetProwlarr()")
	}

	if watchlistEng.getSeerr() == nil {
		t.Fatalf("expected watchlistEng.getSeerr() != nil after reload")
	}
	if watchlistEng.getSeerr() != svc.GetSeerr() {
		t.Errorf("expected watchlistEng.getSeerr() == svc.GetSeerr()")
	}

	newMediaServer := watchlistEng.getMediaServer()
	if newMediaServer == nil {
		t.Fatalf("expected non-nil MediaServer after reload")
	}
	if newMediaServer != svc.GetMediaServer() {
		t.Errorf("expected watchlistEng.getMediaServer() == svc.GetMediaServer()")
	}
	if newMediaServer.ServerType() != "jellyfin" {
		t.Errorf("expected MediaServer ServerType 'jellyfin', got %q", newMediaServer.ServerType())
	}
	if newMediaServer.URL() != mediaSrv.URL {
		t.Errorf("expected MediaServer URL %q, got %q", mediaSrv.URL, newMediaServer.URL())
	}

	if movieEng.getRottenTomatoes() != svc.GetRottenTomatoes() {
		t.Errorf("expected movieEng.getRottenTomatoes() == svc.GetRottenTomatoes()")
	}

	// 4. Override Precedence subtest:
	// Direct clients in config take precedence over container and survive ApplyConfig
	t.Run("Override Precedence", func(t *testing.T) {
		directProwlarr := prowlarr.NewClient(prowlarr.ConfigProwlarr{
			Enabled: true,
			URL:     "http://override-prowlarr:9696",
			APIKey:  "override-key",
		})
		directRT := rottentomatoes.NewClient(
			rottentomatoes.WithBaseURL("http://override-rt"),
			rottentomatoes.WithRetry(catalog.NewRetryPolicy(0, -1)),
		)

		engWithOverrides := NewMovieEngine(MovieEngineConfig{
			Services:       svc,
			Prowlarr:       directProwlarr,
			RottenTomatoes: directRT,
			LogsDir:        tmpDir,
			MoviesDir:      tmpDir,
		})

		if engWithOverrides.getProwlarr() != directProwlarr {
			t.Errorf("expected direct Prowlarr override, got %v", engWithOverrides.getProwlarr())
		}
		if engWithOverrides.getRottenTomatoes() != directRT {
			t.Errorf("expected direct RT override, got %v", engWithOverrides.getRottenTomatoes())
		}

		// Re-apply config on container to verify override holds
		cfgUpdated.Prowlarr.URL = "http://another-prowlarr:9696"
		svc.ApplyConfig(&cfgUpdated)

		if engWithOverrides.getProwlarr() != directProwlarr {
			t.Errorf("expected direct Prowlarr override to persist after ApplyConfig")
		}
		if engWithOverrides.getRottenTomatoes() != directRT {
			t.Errorf("expected direct RT override to persist after ApplyConfig")
		}
	})
}

func TestMovieWorker_HotReloadProwlarrEndToEnd(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	db, err := metadb.New(filepath.Join(tmpDir, "strata.db"), nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	cfgInitial := config.Config{}
	cfgInitial.Storage.PhysicalSourcePath = tmpDir
	cfgInitial.Prowlarr.Enabled = false
	cfgInitial.Torrentio.Enabled = false
	defM := config.DefaultMovieWeights()
	cfgInitial.QualityScoringConfig.Movies = &defM

	svc := services.NewContainer(&cfgInitial, db, nil)

	w := NewMovieWorker(MovieWorkerConfig{
		Services:  svc,
		DB:        db,
		LogsDir:   tmpDir,
		MoviesDir: tmpDir,
		Weights:   defM,
	})

	// Initial call without Prowlarr and Torrentio -> returns 0 streams without error
	streams, _, err := w.getMovieStreams(ctx, "tt1375666", "Inception", 2010)
	if err != nil {
		t.Fatalf("initial getMovieStreams failed: %v", err)
	}
	if len(streams) != 0 {
		t.Fatalf("expected 0 streams initially, got %d", len(streams))
	}

	// Spin up local Prowlarr stub
	var prowlarrCalled atomic.Bool
	prowlarrServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		prowlarrCalled.Store(true)
		rw.Header().Set("Content-Type", "application/json")
		results := []prowlarr.ProwlarrResult{
			{
				Title:    "Inception 2010 1080p BluRay x264 👤 25",
				InfoHash: "0123456789abcdef0123456789abcdef01234567",
				Size:     8589934592, // 8 GB
				Seeders:  25,
				Indexer:  "Rutracker",
			},
		}
		_ = json.NewEncoder(rw).Encode(results)
	}))
	defer prowlarrServer.Close()

	// Hot reload configuration on existing container
	cfgUpdated := cfgInitial
	cfgUpdated.Prowlarr.Enabled = true
	cfgUpdated.Prowlarr.URL = prowlarrServer.URL
	cfgUpdated.Prowlarr.APIKey = "test-api-key"
	svc.ApplyConfig(&cfgUpdated)

	// Repeat call on the EXACT same worker instance
	streamsAfter, _, err := w.getMovieStreams(ctx, "tt1375666", "Inception", 2010)
	if err != nil {
		t.Fatalf("getMovieStreams after hot-reload failed: %v", err)
	}
	if !prowlarrCalled.Load() {
		t.Errorf("expected Prowlarr server to have received search request after hot-reload")
	}
	if len(streamsAfter) != 1 {
		t.Fatalf("expected 1 stream after hot-reload, got %d", len(streamsAfter))
	}
	if !strings.HasPrefix(streamsAfter[0].Title, "Inception 2010 1080p BluRay x264") {
		t.Errorf("unexpected stream title: %s", streamsAfter[0].Title)
	}
	if streamsAfter[0].QualityScore <= 0 {
		t.Errorf("expected positive QualityScore, got %d", streamsAfter[0].QualityScore)
	}
}

func TestMovieEngine_DiscoverUsesRottenTomatoesFromContainer(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	rtHTML := `<!DOCTYPE html>
<html>
<head>
<script type="application/ld+json">
{
  "@context": "https://schema.org",
  "@type":"ItemList",
  "itemListElement": {
    "itemListElement": [
      {
        "@type": "Movie",
        "name": "Dune: Part Two",
        "dateCreated": "2024"
      }
    ]
  }
}
</script>
</head>
<body><h1>Movies at Home</h1></body>
</html>`

	rtServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = rw.Write([]byte(rtHTML))
	}))
	defer rtServer.Close()

	tmdbServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(r.URL.Path, "/search/movie") {
			resp := map[string]interface{}{
				"results": []map[string]interface{}{
					{
						"id":                693134,
						"title":             "Dune: Part Two",
						"release_date":      "2024-03-01",
						"original_language": "en",
					},
				},
			}
			_ = json.NewEncoder(rw).Encode(resp)
			return
		}
		// Return empty list for standard discovery / trending endpoints
		_ = json.NewEncoder(rw).Encode(map[string]interface{}{"results": []interface{}{}})
	}))
	defer tmdbServer.Close()

	rtClient := rottentomatoes.NewClient(
		rottentomatoes.WithBaseURL(rtServer.URL),
		rottentomatoes.WithRetry(catalog.NewRetryPolicy(0, -1)),
	)
	tmdbClient := tmdb.NewClient(
		"test-api-key",
		tmdb.WithBaseURL(tmdbServer.URL),
		tmdb.WithRetry(catalog.NewRetryPolicy(0, -1)),
		tmdb.WithLimiter(rate.NewLimiter(rate.Inf, 100)),
	)

	svc := &services.Container{
		RottenTomatoes: rtClient,
		TMDB:           tmdbClient,
	}

	engine := NewMovieEngine(MovieEngineConfig{
		Services:  svc,
		LogsDir:   tmpDir,
		MoviesDir: tmpDir,
	})

	movies, err := engine.discoverMovies(ctx)
	if err != nil {
		t.Fatalf("discoverMovies failed: %v", err)
	}

	if len(movies) != 1 {
		t.Fatalf("expected 1 discovered movie from Rotten Tomatoes, got %d", len(movies))
	}
	if movies[0].Title != "Dune: Part Two" {
		t.Errorf("expected title 'Dune: Part Two', got %q", movies[0].Title)
	}
	if movies[0].ID != 693134 {
		t.Errorf("expected TMDB ID 693134, got %d", movies[0].ID)
	}
}

func TestTitleFromFilename(t *testing.T) {
	tests := []struct {
		name     string
		filename string
		want     string
	}{
		{
			name:     "trailing lowercase 8-hex hash with underscores",
			filename: "Your_Friends_Neighbors_S01E09_17361ba1.mkv",
			want:     "Your Friends Neighbors S01E09",
		},
		{
			name:     "trailing uppercase 8-hex hash with dots and underscores",
			filename: "Breaking.Bad.S05E16.1080p_A1B2C3D4.mkv",
			want:     "Breaking Bad S05E16 1080p",
		},
		{
			name:     "trailing mixed-case 8-hex hash",
			filename: "Severance_S01E01_aB12cD34.mkv",
			want:     "Severance S01E01",
		},
		{
			name:     "movie title with dots and underscores before hash",
			filename: "Movie.Title_2024.1080p_12345678.mkv",
			want:     "Movie Title 2024 1080p",
		},
		{
			name:     "without hash8 and with dots",
			filename: "Inception.2010.1080p.mkv",
			want:     "Inception 2010 1080p",
		},
		{
			name:     "without hash8 and with underscores",
			filename: "Stranger_Things_S04E01.mkv",
			want:     "Stranger Things S04E01",
		},
		{
			name:     "non-8-hex suffix with 4 chars remains untouched",
			filename: "Movie_1234.mkv",
			want:     "Movie 1234",
		},
		{
			name:     "non-8-hex suffix with 7 chars remains untouched",
			filename: "Movie_1234567.mkv",
			want:     "Movie 1234567",
		},
		{
			name:     "non-8-hex suffix with 9 chars remains untouched",
			filename: "Movie_123456789.mkv",
			want:     "Movie 123456789",
		},
		{
			name:     "already clean string without extension",
			filename: "Clean Movie Title",
			want:     "Clean Movie Title",
		},
		{
			name:     "non-hex letters in 8-char suffix are not stripped",
			filename: "Movie_Title_g1234567.mkv",
			want:     "Movie Title g1234567",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := library.TitleFromFilename(tc.filename)
			if got != tc.want {
				t.Errorf("TitleFromFilename(%q) = %q, want %q", tc.filename, got, tc.want)
			}
		})
	}
}
