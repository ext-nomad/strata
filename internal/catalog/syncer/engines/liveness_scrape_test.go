package engines

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"strata/internal/catalog"
	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/config"
)

type fakeLiveScrapeBackend struct {
	swarmclient.Backend
	addMagnetFn func(ctx context.Context, magnet, title string) (string, error)
	getInfoFn   func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error)
	removeFn    func(ctx context.Context, hash string) error
	probeFn     func(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (swarmclient.LivenessProbeResult, error)
	scrapeFn    func(ctx context.Context, hashes []string) (map[string]swarmclient.ScrapeCounts, int)
}

func (f *fakeLiveScrapeBackend) AddMagnet(ctx context.Context, magnet, title string) (string, error) {
	if f.addMagnetFn != nil {
		return f.addMagnetFn(ctx, magnet, title)
	}
	return library.HashFromMagnet(magnet), nil
}

func (f *fakeLiveScrapeBackend) Remove(ctx context.Context, hash string) error {
	if f.removeFn != nil {
		return f.removeFn(ctx, hash)
	}
	return nil
}

func (f *fakeLiveScrapeBackend) GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
	if f.getInfoFn != nil {
		return f.getInfoFn(ctx, hash, maxWait)
	}
	return nil, nil
}

func (f *fakeLiveScrapeBackend) ListTorrentStats(ctx context.Context) ([]library.TorrentStats, error) {
	return nil, nil
}

func (f *fakeLiveScrapeBackend) ListActiveTorrentStats(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
	return nil, nil
}

func (f *fakeLiveScrapeBackend) ProbeLiveness(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (swarmclient.LivenessProbeResult, error) {
	if f.probeFn != nil {
		return f.probeFn(ctx, hash, fileID, probeBytes, timeout)
	}
	return swarmclient.LivenessProbeResult{Skipped: true}, nil
}

func (f *fakeLiveScrapeBackend) ScrapeUDP(ctx context.Context, hashes []string) (map[string]swarmclient.ScrapeCounts, int) {
	if f.scrapeFn != nil {
		return f.scrapeFn(ctx, hashes)
	}
	return nil, 0
}

func TestReconcileSeedersWithScrape(t *testing.T) {
	tests := []struct {
		name    string
		claimed int
		scrape  swarmclient.ScrapeCounts
		minReq  int
		want    int
	}{
		{
			name:    "inflated dead 5562 vs 3",
			claimed: 5562,
			scrape:  swarmclient.ScrapeCounts{Seeders: 3, Completed: 3, Leechers: 0},
			minReq:  5,
			want:    3,
		},
		{
			name:    "alive inflated 2800 vs 17",
			claimed: 2800,
			scrape:  swarmclient.ScrapeCounts{Seeders: 17, Completed: 142, Leechers: 1},
			minReq:  5,
			want:    2800,
		},
		{
			name:    "healthy 203 vs 29",
			claimed: 203,
			scrape:  swarmclient.ScrapeCounts{Seeders: 29, Completed: 17, Leechers: 7},
			minReq:  5,
			want:    203,
		},
		{
			name:    "private only absent from public trackers",
			claimed: 66,
			scrape:  swarmclient.ScrapeCounts{Seeders: 0, Completed: 0, Leechers: 0},
			minReq:  5,
			want:    66,
		},
		{
			name:    "dead historically popular 500 vs 0/12/0",
			claimed: 500,
			scrape:  swarmclient.ScrapeCounts{Seeders: 0, Completed: 12, Leechers: 0},
			minReq:  5,
			want:    0,
		},
		{
			name:    "under reported 25 vs 27",
			claimed: 25,
			scrape:  swarmclient.ScrapeCounts{Seeders: 27, Completed: 22, Leechers: 10},
			minReq:  5,
			want:    27,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := reconcileSeedersWithScrape(tc.claimed, tc.scrape, tc.minReq); got != tc.want {
				t.Errorf("reconcileSeedersWithScrape(%d, %+v, %d) = %d, want %d", tc.claimed, tc.scrape, tc.minReq, got, tc.want)
			}
		})
	}
}

func newMockTVTMDBServer(t *testing.T, showName string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/tv/100/external_ids":
			_ = json.NewEncoder(w).Encode(map[string]any{"imdb_id": "tt12637874"})
		case "/tv/100":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                100,
				"name":              showName,
				"original_name":     showName,
				"first_air_date":    "2024-04-10",
				"last_air_date":     "2026-01-01",
				"number_of_seasons": 1,
				"seasons": []map[string]any{
					{"season_number": 1, "episode_count": 2},
				},
			})
		case "/tv/100/alternative_titles":
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{})
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestTVWorker_ScrapeDemotesInflatedAndTieBreaks(t *testing.T) {
	const (
		inflatedHash = "ce6822a87c0ce396e6bc601e8ec189f66e5cea72"
		healthyHash  = "11e3b4be7c0ce396e6bc601e8ec189f66e5cea72"
		tieLowHash   = "2222222222222222222222222222222222222222"
		tieHighHash  = "3333333333333333333333333333333333333333"
	)

	tmdbSrv := newMockTVTMDBServer(t, "Fallout")

	t.Run("demotes inflated pack below healthy pack", func(t *testing.T) {
		prSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"guid":     "g1",
					"title":    "Fallout S01E01-02 of 2 1080p WEB-DL",
					"indexer":  "BigFANGroup",
					"size":     10 * 1024 * 1024 * 1024,
					"seeders":  5562,
					"infoHash": inflatedHash,
					"quality":  map[string]any{"quality": map[string]any{"resolution": 1080}},
				},
				{
					"guid":     "g2",
					"title":    "Fallout S01E01-02 of 2 1080p WEB-DL",
					"indexer":  "RuTracker",
					"size":     10 * 1024 * 1024 * 1024,
					"seeders":  203,
					"infoHash": healthyHash,
					"quality":  map[string]any{"quality": map[string]any{"resolution": 1080}},
				},
			})
		}))
		defer prSrv.Close()

		var probeOrder []string
		backend := &fakeLiveScrapeBackend{
			scrapeFn: func(ctx context.Context, hashes []string) (map[string]swarmclient.ScrapeCounts, int) {
				return map[string]swarmclient.ScrapeCounts{
					inflatedHash: {Seeders: 3, Completed: 3, Leechers: 0},
					healthyHash:  {Seeders: 29, Completed: 17, Leechers: 7},
				}, 2
			},
			getInfoFn: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
				return &library.TorrentStats{
					Hash: hash,
					FileStats: []library.FileStat{
						{ID: 1, Path: "Fallout.S01E01.mkv", Length: 2 << 30},
						{ID: 2, Path: "Fallout.S01E02.mkv", Length: 2 << 30},
					},
				}, nil
			},
			probeFn: func(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (swarmclient.LivenessProbeResult, error) {
				probeOrder = append(probeOrder, hash)
				return swarmclient.LivenessProbeResult{BytesRead: probeBytes, ActivePeers: 5, ConnectedSeeders: 4}, nil
			},
		}

		w := newTestWorker(t)
		w.swarmClient = swarmclient.NewClientWithBackend(backend)
		w.tmdb = tmdb.NewClient("k", tmdb.WithBaseURL(tmdbSrv.URL))
		w.prowlarr = prowlarr.NewClient(
			prowlarr.ConfigProwlarr{Enabled: true, URL: prSrv.URL, APIKey: "k"},
			prowlarr.WithRetry(catalog.NewRetryPolicy(1, 0)),
		)

		stats, _, err := w.ProcessShow(context.Background(), TVShowItem{TMDBID: 100, Title: "Fallout"}, 1)
		if err != nil {
			t.Fatalf("ProcessShow: %v", err)
		}
		if stats.EpisodesCreated != 2 {
			t.Fatalf("EpisodesCreated = %d, want 2", stats.EpisodesCreated)
		}
		if len(probeOrder) != 1 || probeOrder[0] != healthyHash {
			t.Fatalf("probeOrder = %v, want [%s]", probeOrder, healthyHash)
		}
	})

	t.Run("tie breaks equal priority by scraped seeders", func(t *testing.T) {
		prSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"guid":     "g1",
					"title":    "Fallout S01E01-02 of 2 1080p WEB-DL",
					"indexer":  "IdxA",
					"size":     10 * 1024 * 1024 * 1024,
					"seeders":  150,
					"infoHash": tieLowHash,
					"quality":  map[string]any{"quality": map[string]any{"resolution": 1080}},
				},
				{
					"guid":     "g2",
					"title":    "Fallout S01E01-02 of 2 1080p WEB-DL",
					"indexer":  "IdxB",
					"size":     10 * 1024 * 1024 * 1024,
					"seeders":  120,
					"infoHash": tieHighHash,
					"quality":  map[string]any{"quality": map[string]any{"resolution": 1080}},
				},
			})
		}))
		defer prSrv.Close()

		var probeOrder []string
		backend := &fakeLiveScrapeBackend{
			scrapeFn: func(ctx context.Context, hashes []string) (map[string]swarmclient.ScrapeCounts, int) {
				return map[string]swarmclient.ScrapeCounts{
					tieLowHash:  {Seeders: 12, Completed: 50, Leechers: 2},
					tieHighHash: {Seeders: 45, Completed: 100, Leechers: 8},
				}, 2
			},
			getInfoFn: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
				return &library.TorrentStats{
					Hash: hash,
					FileStats: []library.FileStat{
						{ID: 1, Path: "Fallout.S01E01.mkv", Length: 2 << 30},
						{ID: 2, Path: "Fallout.S01E02.mkv", Length: 2 << 30},
					},
				}, nil
			},
			probeFn: func(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (swarmclient.LivenessProbeResult, error) {
				probeOrder = append(probeOrder, hash)
				return swarmclient.LivenessProbeResult{BytesRead: probeBytes, ActivePeers: 5, ConnectedSeeders: 4}, nil
			},
		}

		w := newTestWorker(t)
		w.swarmClient = swarmclient.NewClientWithBackend(backend)
		w.tmdb = tmdb.NewClient("k", tmdb.WithBaseURL(tmdbSrv.URL))
		w.prowlarr = prowlarr.NewClient(
			prowlarr.ConfigProwlarr{Enabled: true, URL: prSrv.URL, APIKey: "k"},
			prowlarr.WithRetry(catalog.NewRetryPolicy(1, 0)),
		)

		stats, _, err := w.ProcessShow(context.Background(), TVShowItem{TMDBID: 100, Title: "Fallout"}, 1)
		if err != nil {
			t.Fatalf("ProcessShow: %v", err)
		}
		if stats.EpisodesCreated != 2 {
			t.Fatalf("EpisodesCreated = %d, want 2", stats.EpisodesCreated)
		}
		if len(probeOrder) != 1 || probeOrder[0] != tieHighHash {
			t.Fatalf("probeOrder = %v, want [%s]", probeOrder, tieHighHash)
		}
	})
}

func TestTVWorker_SLPFallbackAndNegativeCacheSkip(t *testing.T) {
	const (
		deadHash = "aaaa111111111111111111111111111111111111"
		liveHash = "bbbb222222222222222222222222222222222222"
	)

	tmdbSrv := newMockTVTMDBServer(t, "Fallout")
	prSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{
				"guid":     "g1",
				"title":    "Fallout S01E01-02 of 2 1080p WEB-DL",
				"indexer":  "Idx1",
				"size":     10 * 1024 * 1024 * 1024,
				"seeders":  300,
				"infoHash": deadHash,
				"quality":  map[string]any{"quality": map[string]any{"resolution": 1080}},
			},
			{
				"guid":     "g2",
				"title":    "Fallout S01E01-02 of 2 1080p WEB-DL",
				"indexer":  "Idx2",
				"size":     10 * 1024 * 1024 * 1024,
				"seeders":  80,
				"infoHash": liveHash,
				"quality":  map[string]any{"quality": map[string]any{"resolution": 1080}},
			},
		})
	}))
	defer prSrv.Close()

	var mu sync.Mutex
	var probed []string
	var removed []string
	backend := &fakeLiveScrapeBackend{
		getInfoFn: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
			return &library.TorrentStats{
				Hash: hash,
				FileStats: []library.FileStat{
					{ID: 1, Path: "Fallout.S01E01.mkv", Length: 2 << 30},
					{ID: 2, Path: "Fallout.S01E02.mkv", Length: 2 << 30},
				},
			}, nil
		},
		probeFn: func(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (swarmclient.LivenessProbeResult, error) {
			mu.Lock()
			probed = append(probed, hash)
			mu.Unlock()
			if hash == deadHash {
				return swarmclient.LivenessProbeResult{Duration: 100 * time.Millisecond}, context.DeadlineExceeded
			}
			return swarmclient.LivenessProbeResult{BytesRead: probeBytes, ActivePeers: 3, ConnectedSeeders: 2}, nil
		},
		removeFn: func(ctx context.Context, hash string) error {
			mu.Lock()
			removed = append(removed, hash)
			mu.Unlock()
			return nil
		},
	}

	w := newTestWorker(t)
	w.swarmClient = swarmclient.NewClientWithBackend(backend)
	w.tmdb = tmdb.NewClient("k", tmdb.WithBaseURL(tmdbSrv.URL))
	w.prowlarr = prowlarr.NewClient(
		prowlarr.ConfigProwlarr{Enabled: true, URL: prSrv.URL, APIKey: "k"},
		prowlarr.WithRetry(catalog.NewRetryPolicy(1, 0)),
	)

	stats, _, err := w.ProcessShow(context.Background(), TVShowItem{TMDBID: 100, Title: "Fallout"}, 1)
	if err != nil {
		t.Fatalf("ProcessShow: %v", err)
	}
	if stats.EpisodesCreated != 2 {
		t.Fatalf("EpisodesCreated = %d, want 2", stats.EpisodesCreated)
	}
	if len(probed) != 2 || probed[0] != deadHash || probed[1] != liveHash {
		t.Fatalf("probed = %v, want [%s %s]", probed, deadHash, liveHash)
	}
	if len(removed) == 0 || removed[0] != deadHash {
		t.Fatalf("removed = %v, want deadHash %s dropped", removed, deadHash)
	}

	neg, err := w.getDB().LoadNegatives()
	if err != nil {
		t.Fatalf("LoadNegatives: %v", err)
	}
	if neg[deadHash].Reason != "swarm_dead" {
		t.Fatalf("negative cache for %s = %+v, want reason=swarm_dead", deadHash, neg[deadHash])
	}

	// Second run (with fresh worker sharing same DB and empty registry) skips deadHash without re-probing.
	probed = nil
	w2 := NewTVWorker(TVWorkerConfig{
		TVDir:    t.TempDir(),
		DB:       w.getDB(),
		Language: config.LanguageConfig{PreferredTerms: []string{"ita"}, PreferredFlags: []string{"IT"}, ExcludedFlags: []string{"ES"}},
		Weights:  w.weights,
		Registry: make(map[string]TVEpisodeEntry),
	})
	w2.swarmClient = swarmclient.NewClientWithBackend(backend)
	w2.tmdb = tmdb.NewClient("k", tmdb.WithBaseURL(tmdbSrv.URL))
	w2.prowlarr = w.prowlarr

	stats2, _, err := w2.ProcessShow(context.Background(), TVShowItem{TMDBID: 100, Title: "Fallout"}, 1)
	if err != nil {
		t.Fatalf("second ProcessShow: %v", err)
	}
	if stats2.EpisodesCreated != 2 {
		t.Fatalf("second EpisodesCreated = %d, want 2", stats2.EpisodesCreated)
	}
	if len(probed) != 1 || probed[0] != liveHash {
		t.Fatalf("second run probed = %v, want [%s] (deadHash skipped from negative cache)", probed, liveHash)
	}
}

func TestMovieWorker_ScrapeDemoteAndSLPFallback(t *testing.T) {
	const (
		inflatedHash = "1111111111111111111111111111111111111111"
		deadTopHash  = "2222222222222222222222222222222222222222"
		liveHash     = "3333333333333333333333333333333333333333"
		existingHash = "4444444444444444444444444444444444444444"
	)

	t.Run("scrape demotes inflated and SLP falls back to live", func(t *testing.T) {
		tioSrv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(map[string]any{
				"streams": []map[string]any{
					{"name": "1080p", "title": "Inception.2010.1080p.BluRay.x264\n👤 5000 💾 8.0 GB", "infoHash": inflatedHash},
					{"name": "1080p", "title": "Inception.2010.1080p.BluRay.x264\n👤 40 💾 8.0 GB", "infoHash": deadTopHash},
					{"name": "1080p", "title": "Inception.2010.1080p.BluRay.x264\n👤 35 💾 8.0 GB", "infoHash": liveHash},
				},
			})
		}))
		defer tioSrv.Close()

		var probed []string
		var removed []string
		backend := &fakeLiveScrapeBackend{
			scrapeFn: func(ctx context.Context, hashes []string) (map[string]swarmclient.ScrapeCounts, int) {
				return map[string]swarmclient.ScrapeCounts{
					inflatedHash: {Seeders: 2, Completed: 5, Leechers: 0},
					deadTopHash:  {Seeders: 38, Completed: 100, Leechers: 2},
					liveHash:     {Seeders: 30, Completed: 90, Leechers: 3},
				}, 2
			},
			getInfoFn: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
				return &library.TorrentStats{
					Hash:      hash,
					FileStats: []library.FileStat{{ID: 1, Path: "Inception.2010.1080p.mkv", Length: 8 << 30}},
				}, nil
			},
			probeFn: func(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (swarmclient.LivenessProbeResult, error) {
				probed = append(probed, hash)
				if hash == deadTopHash {
					return swarmclient.LivenessProbeResult{Duration: 50 * time.Millisecond}, errors.New("timeout")
				}
				return swarmclient.LivenessProbeResult{BytesRead: probeBytes, ActivePeers: 4, ConnectedSeeders: 3}, nil
			},
			removeFn: func(ctx context.Context, hash string) error {
				removed = append(removed, hash)
				return nil
			},
		}

		w, db := newTestMovieWorker(t)
		w.weights.SeederCap = 50
		w.swarmClient = swarmclient.NewClientWithBackend(backend)
		w.torrentio = torrentio.NewClient(tioSrv.URL, "")

		created, err := w.ProcessMovie(context.Background(), MovieItem{Title: "Inception", IMDBID: "tt1375666", Year: 2010}, nil)
		if err != nil {
			t.Fatalf("ProcessMovie: %v", err)
		}
		if !created {
			t.Fatal("expected movie to be created from live fallback")
		}
		if len(probed) != 2 || probed[0] != deadTopHash || probed[1] != liveHash {
			t.Fatalf("probed = %v, want [%s %s]", probed, deadTopHash, liveHash)
		}
		if len(removed) < 2 || removed[0] != deadTopHash {
			t.Fatalf("removed = %v, want deadTopHash dropped first", removed)
		}
		neg, _ := db.LoadNegatives()
		if neg[deadTopHash].Reason != "swarm_dead" {
			t.Fatalf("expected %s cached as swarm_dead, got %+v", deadTopHash, neg[deadTopHash])
		}
	})

	t.Run("preserves existing stub when all candidates fail SLP", func(t *testing.T) {
		tioSrv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(map[string]any{
				"streams": []map[string]any{
					{"name": "4K", "title": "Inception.2010.2160p.UHD.BluRay.x265\n👤 50 💾 15.0 GB", "infoHash": deadTopHash},
				},
			})
		}))
		defer tioSrv.Close()

		w, _ := newTestMovieWorker(t)
		oldPath := filepath.Join(w.moviesDir, "Inception.2010.1080p_44444444.mkv")
		if err := library.WriteStub(oldPath, "http://127.0.0.1/stream?link="+existingHash+"&index=1&play", 8<<30, "", "tt1375666"); err != nil {
			t.Fatalf("WriteStub: %v", err)
		}

		var removed []string
		backend := &fakeLiveScrapeBackend{
			getInfoFn: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
				return &library.TorrentStats{
					Hash:      hash,
					FileStats: []library.FileStat{{ID: 1, Path: "Inception.2010.2160p.mkv", Length: 15 << 30}},
				}, nil
			},
			probeFn: func(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (swarmclient.LivenessProbeResult, error) {
				return swarmclient.LivenessProbeResult{}, context.DeadlineExceeded
			},
			removeFn: func(ctx context.Context, hash string) error {
				removed = append(removed, hash)
				return nil
			},
		}
		w.swarmClient = swarmclient.NewClientWithBackend(backend)
		w.torrentio = torrentio.NewClient(tioSrv.URL, "")

		index := MovieLibraryIndex{
			Files: map[string]ExistingMovie{
				"tt1375666": {Path: oldPath, IMDB: "tt1375666", Hash: existingHash, Score: 50, Is4K: false},
			},
			DiskHashes: map[string]bool{"44444444": true},
		}
		created, err := w.ProcessMovie(context.Background(), MovieItem{Title: "Inception", IMDBID: "tt1375666", Year: 2010}, &index)
		if err != nil {
			t.Fatalf("ProcessMovie: %v", err)
		}
		if created {
			t.Fatal("expected created=false when candidate fails SLP")
		}
		if _, err := os.Stat(oldPath); err != nil {
			t.Fatalf("existing stub should remain intact: %v", err)
		}
		if len(removed) != 1 || removed[0] != deadTopHash {
			t.Fatalf("removed = %v, want [%s]", removed, deadTopHash)
		}
		if strings.Contains(strings.Join(removed, ","), existingHash) {
			t.Fatalf("existing hash %s should not have been removed", existingHash)
		}
	})
}
