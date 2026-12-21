package engines

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/config"
	"strata/internal/metadb"
)

func newTestMovieWorker(t *testing.T) (*MovieWorker, *metadb.DB) {
	t.Helper()
	tmpDir := t.TempDir()

	db, err := metadb.New(filepath.Join(tmpDir, "strata.db"), nil)
	if err != nil {
		t.Fatalf("failed to create metadb for test: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	cfg := MovieWorkerConfig{
		MoviesDir: filepath.Join(tmpDir, "movies"),
		DB:        db,
		Language: config.LanguageConfig{
			PreferredTerms: []string{"ita", "italian"},
			PreferredFlags: []string{"IT"},
			ExcludedFlags:  []string{"ES", "FR", "DE"},
		},
		Weights: config.MovieWeights{
			Res4K:             100,
			Res1080p:          50,
			DolbyVision:       30,
			HDR:               20,
			Atmos:             25,
			Audio51:           15,
			PreferredLanguage: 200,
			MinSeeders:        5,
			Min1080pGB:        1,
			Max1080pGB:        50,
			Min4KGB:           1,
			Max4KGB:           100,
		},
	}
	w := NewMovieWorker(cfg)
	return w, db
}

func TestMovieWorker_CachesRoundtrip(t *testing.T) {
	w, db := newTestMovieWorker(t)

	// 1. Negative cache
	hash := "abcd1234abcd1234abcd1234abcd1234abcd1234"
	w.SetNegativeCache(hash, CacheEntry{Reason: "no_mkv", TS: time.Now().Unix()})

	neg, err := db.LoadNegatives()
	if err != nil || len(neg) != 1 {
		t.Fatalf("expected 1 negative cache entry in DB, got %d, err=%v", len(neg), err)
	}
	if neg[hash].Reason != "no_mkv" {
		t.Errorf("expected reason 'no_mkv', got %q", neg[hash].Reason)
	}

	// 2. Movie caches: recheck, no_streams, add_fail
	imdbID := "tt9999999"
	w.setRecheckCache(imdbID, CacheEntry{Title: "Test Movie", Reason: "no_better_stream", TS: time.Now().Unix()})
	w.setNoStreamsCache(imdbID, CacheEntry{Title: "Test Movie", Reason: "no_streams", TS: time.Now().Unix()})
	w.setAddFailCache(imdbID, CacheEntry{Title: "Test Movie", Reason: "add_failed", TS: time.Now().Unix()})

	rc, err := db.LoadMovieCaches("recheck", 24*time.Hour)
	if err != nil || len(rc) != 1 {
		t.Fatalf("expected 1 recheck cache entry, got %d, err=%v", len(rc), err)
	}
	if rc[imdbID].Title != "Test Movie" {
		t.Errorf("expected title 'Test Movie', got %q", rc[imdbID].Title)
	}

	ns, err := db.LoadMovieCaches("no_streams", 24*time.Hour)
	if err != nil || len(ns) != 1 {
		t.Fatalf("expected 1 no_streams cache entry, got %d, err=%v", len(ns), err)
	}

	// 3. ClearNegativeCachesForIMDB
	w.ClearNegativeCachesForIMDB(imdbID)

	rcAfter, _ := db.LoadMovieCaches("recheck", 24*time.Hour)
	if len(rcAfter) != 0 {
		t.Errorf("expected 0 recheck entries after clear, got %d", len(rcAfter))
	}
	nsAfter, _ := db.LoadMovieCaches("no_streams", 24*time.Hour)
	if len(nsAfter) != 0 {
		t.Errorf("expected 0 no_streams entries after clear, got %d", len(nsAfter))
	}
	afAfter, _ := db.LoadMovieCaches("add_fail", 24*time.Hour)
	if len(afAfter) != 0 {
		t.Errorf("expected 0 add_fail entries after clear, got %d", len(afAfter))
	}

	// 4. In-memory reload
	w.setRecheckCache("tt1111111", CacheEntry{Title: "Reload Test", Reason: "test", TS: time.Now().Unix()})
	w.recheckCache = make(map[string]CacheEntry) // artificially wipe memory
	w.refreshCachesFromDB()
	if _, ok := w.recheckCache["tt1111111"]; !ok {
		t.Errorf("expected tt1111111 to be restored from DB after refresh")
	}

	// 5. IMDb cache reload and resolveIMDB verification
	testTMDBID := 550
	testIMDBID := "tt0137523"
	testTitle := "Fight Club"
	if err := db.UpsertIMDBCache(testTMDBID, testIMDBID, testTitle, time.Now().Unix()); err != nil {
		t.Fatalf("failed to seed imdb cache in DB: %v", err)
	}

	// Artificially wipe memory cache
	w.imdbCache.mu.Lock()
	w.imdbCache.entries = nil
	w.imdbCache.loaded = false
	w.imdbCache.mu.Unlock()

	w.refreshCachesFromDB()

	w.imdbCache.mu.RLock()
	cachedID, ok := w.imdbCache.entries[testTMDBID]
	isLoaded := w.imdbCache.loaded
	w.imdbCache.mu.RUnlock()

	if !isLoaded {
		t.Errorf("expected imdbCache to be marked loaded after refreshCachesFromDB")
	}
	if !ok || cachedID != testIMDBID {
		t.Errorf("expected %s in imdbCache.entries for tmdbID %d, got %q (ok=%v)", testIMDBID, testTMDBID, cachedID, ok)
	}

	// resolveIMDB should return cached IMDb ID without TMDB client
	resolved := w.resolveIMDB(context.Background(), testTMDBID, testTitle)
	if resolved != testIMDBID {
		t.Errorf("expected %s from resolveIMDB, got %q", testIMDBID, resolved)
	}

	// Also verify lazy load via resolveIMDB when !loaded
	w.imdbCache.mu.Lock()
	w.imdbCache.entries = nil
	w.imdbCache.loaded = false
	w.imdbCache.mu.Unlock()

	resolvedLazy := w.resolveIMDB(context.Background(), testTMDBID, testTitle)
	if resolvedLazy != testIMDBID {
		t.Errorf("expected %s from lazy resolveIMDB, got %q", testIMDBID, resolvedLazy)
	}
	w.imdbCache.mu.RLock()
	if !w.imdbCache.loaded || w.imdbCache.entries[testTMDBID] != testIMDBID {
		t.Errorf("expected imdbCache to be loaded via resolveIMDB lazy load")
	}
	w.imdbCache.mu.RUnlock()
}

func TestMovieWorker_GetMovieStreams_ProwlarrPriority(t *testing.T) {
	w, _ := newTestMovieWorker(t)
	ctx := context.Background()

	var torrentioCalled bool
	torrentioServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		torrentioCalled = true
		http.Error(rw, "circuit breaker open", http.StatusServiceUnavailable)
	}))
	defer torrentioServer.Close()

	prowlarrServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		results := []prowlarr.ProwlarrResult{
			{
				Title:    "Inception 2010 1080p BluRay x264",
				InfoHash: "0123456789abcdef0123456789abcdef01234567",
				Size:     8589934592,
				Seeders:  25,
				Indexer:  "Rutracker",
			},
		}
		_ = json.NewEncoder(rw).Encode(results)
	}))
	defer prowlarrServer.Close()

	w.torrentio = torrentio.NewClient(torrentioServer.URL, "")
	w.prowlarr = prowlarr.NewClient(prowlarr.ConfigProwlarr{
		Enabled: true,
		URL:     prowlarrServer.URL,
		APIKey:  "test-api-key",
	})

	streams, search, err := w.getMovieStreams(ctx, "tt1375666", "Inception", 2010)
	if err != nil {
		t.Fatalf("expected success, got err: %v", err)
	}
	if len(streams) == 0 {
		t.Fatalf("expected Prowlarr streams to be returned, got 0")
	}
	if streams[0].Hash != "0123456789abcdef0123456789abcdef01234567" {
		t.Errorf("unexpected stream hash: %s", streams[0].Hash)
	}
	if torrentioCalled {
		t.Errorf("expected Torrentio NOT to be called when Prowlarr returned streams")
	}
	if !search.HadRaw {
		t.Errorf("expected HadRaw=true")
	}
}

func TestMovieWorker_GetMovieStreams_TorrentioSafetyNet(t *testing.T) {
	w, _ := newTestMovieWorker(t)
	ctx := context.Background()

	var torrentioCalled bool
	testHash := "fedcba9876543210fedcba9876543210fedcba98"
	torrentioServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		torrentioCalled = true
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(map[string]interface{}{
			"streams": []map[string]interface{}{
				{
					"name":     "1080p",
					"title":    "Inception.2010.1080p.BluRay.x264\n👤 50 💾 8.0 GB",
					"infoHash": testHash,
				},
			},
		})
	}))
	defer torrentioServer.Close()

	prowlarrServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode([]prowlarr.ProwlarrResult{})
	}))
	defer prowlarrServer.Close()

	w.torrentio = torrentio.NewClient(torrentioServer.URL, "")
	w.prowlarr = prowlarr.NewClient(prowlarr.ConfigProwlarr{
		Enabled: true,
		URL:     prowlarrServer.URL,
		APIKey:  "test-api-key",
	})

	streams, search, err := w.getMovieStreams(ctx, "tt1375666", "Inception", 2010)
	if err != nil {
		t.Fatalf("expected success from Torrentio safety net, got err: %v", err)
	}
	if !torrentioCalled {
		t.Errorf("expected Torrentio to be called as safety net when Prowlarr had no streams")
	}
	if len(streams) == 0 {
		t.Fatalf("expected Torrentio streams to be returned, got 0")
	}
	if streams[0].Hash != testHash {
		t.Errorf("unexpected stream hash: %s", streams[0].Hash)
	}
	if !search.HadRaw {
		t.Errorf("expected HadRaw=true")
	}
}

func TestMovieWorker_GetMovieStreams_EveryIndexerFailed(t *testing.T) {
	w, _ := newTestMovieWorker(t)
	ctx := context.Background()

	torrentioServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		http.Error(rw, "service unavailable", http.StatusServiceUnavailable)
	}))
	defer torrentioServer.Close()

	prowlarrServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		http.Error(rw, "internal error", http.StatusInternalServerError)
	}))
	defer prowlarrServer.Close()

	w.torrentio = torrentio.NewClient(torrentioServer.URL, "")
	w.prowlarr = prowlarr.NewClient(prowlarr.ConfigProwlarr{
		Enabled: true,
		URL:     prowlarrServer.URL,
		APIKey:  "test-api-key",
	})

	streams, _, err := w.getMovieStreams(ctx, "tt1375666", "Inception", 2010)
	if err == nil {
		t.Fatalf("expected error when every indexer failed, got nil, streams=%d", len(streams))
	}
}

func TestMovieWorker_UpgradeScenarios(t *testing.T) {
	ctx := context.Background()

	existingHash := "1111111111111111111111111111111111111111"
	newHash := "2222222222222222222222222222222222222222"

	t.Run("successful upgrade: new stub created, old removed, torrents dropped", func(t *testing.T) {
		w, _ := newTestMovieWorker(t)
		tmpDir := t.TempDir()
		moviesDir := filepath.Join(tmpDir, "movies")
		if err := os.MkdirAll(moviesDir, 0755); err != nil {
			t.Fatalf("failed to create movies dir: %v", err)
		}
		w.moviesDir = moviesDir

		var mu sync.Mutex
		var invalidated []string
		w.invalidatePath = func(p string) {
			mu.Lock()
			invalidated = append(invalidated, p)
			mu.Unlock()
		}

		var addedHashes []string
		var removedHashes []string
		backend := &fakeMovieTorrBackend{
			addMagnetFn: func(ctx context.Context, magnet, title string) (string, error) {
				mu.Lock()
				addedHashes = append(addedHashes, newHash)
				mu.Unlock()
				return newHash, nil
			},
			getInfoFn: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
				return &library.TorrentStats{
					Hash:  newHash,
					Title: "Inception.2010.2160p",
					FileStats: []library.FileStat{
						{
							ID:     1,
							Path:   "Inception.2010.2160p.mkv",
							Length: 15 * 1024 * 1024 * 1024,
						},
					},
				}, nil
			},
			removeFn: func(ctx context.Context, hash string) error {
				mu.Lock()
				removedHashes = append(removedHashes, hash)
				mu.Unlock()
				return nil
			},
		}
		w.swarmClient = swarmclient.NewClientWithBackend(backend)

		torrentioServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(map[string]interface{}{
				"streams": []map[string]interface{}{
					{
						"name":     "4K",
						"title":    "Inception.2010.2160p.UHD.BluRay.x265\n👤 50 💾 15.0 GB",
						"infoHash": newHash,
					},
				},
			})
		}))
		defer torrentioServer.Close()
		w.torrentio = torrentio.NewClient(torrentioServer.URL, "")

		// Create old 1080p stub
		oldPath := filepath.Join(moviesDir, "Inception.2010.1080p_11111111.mkv")
		if err := library.WriteStub(oldPath, "http://127.0.0.1/stream?link="+existingHash+"&index=1&play", 8*1024*1024*1024, "", "tt1375666"); err != nil {
			t.Fatalf("failed to create old stub: %v", err)
		}

		index := MovieLibraryIndex{
			Files: map[string]ExistingMovie{
				"tt1375666": {
					Path:  oldPath,
					IMDB:  "tt1375666",
					Hash:  existingHash,
					Score: 50,
					Is4K:  false,
				},
			},
			DiskHashes: map[string]bool{"11111111": true},
		}

		item := MovieItem{
			Title:  "Inception",
			IMDBID: "tt1375666",
			Year:   2010,
		}

		created, err := w.ProcessMovie(ctx, item, &index)
		if err != nil {
			t.Fatalf("ProcessMovie failed: %v", err)
		}
		if !created {
			t.Fatalf("expected movie to be upgraded")
		}

		// Verify old stub is removed
		if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
			t.Errorf("expected old stub %s to be removed, but it still exists", oldPath)
		}

		// Verify new stub exists
		newMovie, ok := index.Files["tt1375666"]
		if !ok || newMovie.Path == "" {
			t.Fatalf("expected index to have new movie path")
		}
		if _, err := os.Stat(newMovie.Path); err != nil {
			t.Errorf("expected new stub %s to exist on disk: %v", newMovie.Path, err)
		}

		// InvalidatePath was called for both new stub and old stub
		mu.Lock()
		defer mu.Unlock()
		hasOldInvalidated, hasNewInvalidated := false, false
		for _, p := range invalidated {
			if p == oldPath {
				hasOldInvalidated = true
			}
			if p == newMovie.Path {
				hasNewInvalidated = true
			}
		}
		if !hasOldInvalidated {
			t.Errorf("expected old stub %s to be invalidated, got: %v", oldPath, invalidated)
		}
		if !hasNewInvalidated {
			t.Errorf("expected new stub %s to be invalidated, got: %v", newMovie.Path, invalidated)
		}

		// Torrents dropped: both newHash and existingHash
		hasNewRemoved, hasOldRemoved := false, false
		for _, h := range removedHashes {
			if h == newHash {
				hasNewRemoved = true
			}
			if h == existingHash {
				hasOldRemoved = true
			}
		}
		if !hasNewRemoved {
			t.Errorf("expected new torrent %s to be dropped, got: %v", newHash, removedHashes)
		}
		if !hasOldRemoved {
			t.Errorf("expected old torrent %s to be dropped, got: %v", existingHash, removedHashes)
		}
	})

	t.Run("failed stub creation: old stub remains intact, candidate torrent dropped", func(t *testing.T) {
		w, _ := newTestMovieWorker(t)
		tmpDir := t.TempDir()
		moviesDir := filepath.Join(tmpDir, "movies")
		if err := os.MkdirAll(moviesDir, 0755); err != nil {
			t.Fatalf("failed to create movies dir: %v", err)
		}
		w.moviesDir = moviesDir

		var mu sync.Mutex
		var removedHashes []string
		backend := &fakeMovieTorrBackend{
			addMagnetFn: func(ctx context.Context, magnet, title string) (string, error) {
				return newHash, nil
			},
			getInfoFn: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
				return &library.TorrentStats{
					Hash:  newHash,
					Title: "Inception.2010.2160p",
					FileStats: []library.FileStat{
						{
							ID:     1,
							Path:   "Inception.2010.2160p.mkv",
							Length: 15 * 1024 * 1024 * 1024,
						},
					},
				}, nil
			},
			removeFn: func(ctx context.Context, hash string) error {
				mu.Lock()
				removedHashes = append(removedHashes, hash)
				mu.Unlock()
				return nil
			},
		}
		w.swarmClient = swarmclient.NewClientWithBackend(backend)

		torrentioServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(map[string]interface{}{
				"streams": []map[string]interface{}{
					{
						"name":     "4K",
						"title":    "Inception.2010.2160p.UHD.BluRay.x265\n👤 50 💾 15.0 GB",
						"infoHash": newHash,
					},
				},
			})
		}))
		defer torrentioServer.Close()
		w.torrentio = torrentio.NewClient(torrentioServer.URL, "")

		// Create old 1080p stub
		oldPath := filepath.Join(moviesDir, "Inception.2010.1080p_11111111.mkv")
		if err := library.WriteStub(oldPath, "http://127.0.0.1/stream?link="+existingHash+"&index=1&play", 8*1024*1024*1024, "", "tt1375666"); err != nil {
			t.Fatalf("failed to create old stub: %v", err)
		}

		// Block new stub creation by creating a directory with the candidate's target filename
		candFilename := w.buildMovieFilename("Inception", "2010", MovieStream{
			Title: "Inception.2010.2160p.UHD.BluRay.x265",
			Hash:  newHash,
			Is4K:  true,
		})
		candPath := filepath.Join(moviesDir, candFilename)
		if err := os.Mkdir(candPath, 0755); err != nil {
			t.Fatalf("failed to pre-create directory to induce write error: %v", err)
		}

		index := MovieLibraryIndex{
			Files: map[string]ExistingMovie{
				"tt1375666": {
					Path:  oldPath,
					IMDB:  "tt1375666",
					Hash:  existingHash,
					Score: 50,
					Is4K:  false,
				},
			},
			DiskHashes: map[string]bool{"11111111": true},
		}

		item := MovieItem{
			Title:  "Inception",
			IMDBID: "tt1375666",
			Year:   2010,
		}

		created, err := w.ProcessMovie(ctx, item, &index)
		if err != nil {
			t.Fatalf("ProcessMovie returned unexpected error: %v", err)
		}
		if created {
			t.Fatalf("expected movie creation to fail due to unwritable target")
		}

		// CRITICAL: Old stub must still exist on disk!
		if _, err := os.Stat(oldPath); err != nil {
			t.Fatalf("old stub %s was removed despite new stub failure: %v", oldPath, err)
		}

		// Candidate torrent must be dropped
		mu.Lock()
		defer mu.Unlock()
		hasNewRemoved := false
		hasOldRemoved := false
		for _, h := range removedHashes {
			if h == newHash {
				hasNewRemoved = true
			}
			if h == existingHash {
				hasOldRemoved = true
			}
		}
		if !hasNewRemoved {
			t.Errorf("expected candidate torrent %s to be dropped on failure, got: %v", newHash, removedHashes)
		}
		if hasOldRemoved {
			t.Errorf("old torrent %s should NOT have been removed on failure", existingHash)
		}
	})
}
