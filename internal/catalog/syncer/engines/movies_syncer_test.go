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

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/metadb"
)

type fakeMovieTorrBackend struct {
	swarmclient.Backend
	addMagnetFn func(ctx context.Context, magnet, title string) (string, error)
	getInfoFn   func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error)
	removeFn    func(ctx context.Context, hash string) error
}

func (f *fakeMovieTorrBackend) AddMagnet(ctx context.Context, magnet, title string) (string, error) {
	if f.addMagnetFn != nil {
		return f.addMagnetFn(ctx, magnet, title)
	}
	return "", nil
}

func (f *fakeMovieTorrBackend) Remove(ctx context.Context, hash string) error {
	if f.removeFn != nil {
		return f.removeFn(ctx, hash)
	}
	return nil
}

func (f *fakeMovieTorrBackend) GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
	if f.getInfoFn != nil {
		return f.getInfoFn(ctx, hash, maxWait)
	}
	return nil, nil
}

func (f *fakeMovieTorrBackend) ListTorrentStats(ctx context.Context) ([]library.TorrentStats, error) {
	return nil, nil
}

func (f *fakeMovieTorrBackend) ListActiveTorrentStats(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
	return nil, nil
}

func TestMoviesSyncer_DropsTorrentAfterStubCreation(t *testing.T) {
	testHash := "0123456789abcdef0123456789abcdef01234567"

	t.Run("drops temporary torrent after stub creation", func(t *testing.T) {
		var mu sync.Mutex
		var addedHashes []string
		var removedHashes []string

		backend := &fakeMovieTorrBackend{
			addMagnetFn: func(ctx context.Context, magnet, title string) (string, error) {
				mu.Lock()
				addedHashes = append(addedHashes, testHash)
				mu.Unlock()
				return testHash, nil
			},
			getInfoFn: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
				return &library.TorrentStats{
					Hash:  testHash,
					Title: "Inception.2010.1080p",
					FileStats: []library.FileStat{
						{
							ID:     1,
							Path:   "Inception.2010.1080p.mkv",
							Length: 8 * 1024 * 1024 * 1024,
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
		swarmClient := swarmclient.NewClientWithBackend(backend)

		// Mock Torrentio
		torrentioServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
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

		tmpDir := t.TempDir()
		moviesDir := filepath.Join(tmpDir, "movies")
		if err := os.MkdirAll(moviesDir, 0755); err != nil {
			t.Fatalf("failed to create movies dir: %v", err)
		}

		db, err := metadb.New(filepath.Join(tmpDir, "strata.db"), nil)
		if err != nil {
			t.Fatalf("failed to create metadb: %v", err)
		}
		t.Cleanup(func() { db.Close() })

		syncer := NewMovieEngine(MovieEngineConfig{
			MoviesDir:   moviesDir,
			LogsDir:     tmpDir,
			SwarmClient: swarmClient,
			Torrentio:   torrentio.NewClient(torrentioServer.URL, ""),
			DB:          db,
			Discovery:   false,
			Upgrade:     false,
		})

		ctx := context.Background()
		item := MovieItem{
			Title:  "Inception",
			IMDBID: "tt1375666",
			Year:   2010,
		}

		created, err := syncer.Worker().ProcessMovie(ctx, item, nil)
		if err != nil {
			t.Fatalf("ProcessMovie failed: %v", err)
		}
		if !created {
			t.Fatalf("expected movie to be created")
		}

		// Verify stub creation on disk
		entries, err := os.ReadDir(moviesDir)
		if err != nil {
			t.Fatalf("failed to read movies dir: %v", err)
		}
		if len(entries) == 0 {
			t.Fatalf("expected stub file in movies dir, found none")
		}

		// Verify swarm engine interactions
		mu.Lock()
		defer mu.Unlock()

		if len(addedHashes) == 0 {
			t.Errorf("expected torrent to be added to swarm engine")
		}

		// The temporary torrent MUST be removed after stub creation
		foundRemoved := false
		for _, h := range removedHashes {
			if h == testHash {
				foundRemoved = true
				break
			}
		}
		if !foundRemoved {
			t.Errorf("expected torrent %s to be dropped via RemoveTorrent after stub creation, removed: %v", testHash, removedHashes)
		}
	})

}
