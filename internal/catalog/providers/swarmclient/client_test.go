package swarmclient

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"strata/internal/catalog/library"
	"strata/internal/swarm"
)

type mockBackend struct {
	addMagnetFunc   func(ctx context.Context, magnet, title string) (string, error)
	addSpecFunc     func(ctx context.Context, spec *torrent.TorrentSpec, title string) (string, error)
	removeFunc      func(ctx context.Context, hash string) error
	dropFunc        func(ctx context.Context, hash string) error
	getStatsFunc    func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error)
	listStatsFunc   func(ctx context.Context) ([]library.TorrentStats, error)
	activeStatsFunc func(ctx context.Context) ([]ActiveTorrentStat, error)
}

func (m *mockBackend) AddMagnet(ctx context.Context, magnet, title string) (string, error) {
	if m.addMagnetFunc != nil {
		return m.addMagnetFunc(ctx, magnet, title)
	}
	return "mock-hash", nil
}

func (m *mockBackend) AddSpec(ctx context.Context, spec *torrent.TorrentSpec, title string) (string, error) {
	if m.addSpecFunc != nil {
		return m.addSpecFunc(ctx, spec, title)
	}
	return strings.ToLower(spec.InfoHash.HexString()), nil
}

func (m *mockBackend) Get(ctx context.Context, hash string) (*swarm.Torrent, error) {
	return nil, nil
}

func (m *mockBackend) Peek(ctx context.Context, hash string) *swarm.Torrent {
	return nil
}

func (m *mockBackend) Remove(ctx context.Context, hash string) error {
	if m.removeFunc != nil {
		return m.removeFunc(ctx, hash)
	}
	return nil
}

func (m *mockBackend) Drop(ctx context.Context, hash string) error {
	if m.dropFunc != nil {
		return m.dropFunc(ctx, hash)
	}
	return nil
}

func (m *mockBackend) List(ctx context.Context) ([]*swarm.Torrent, error) {
	return nil, nil
}

func (m *mockBackend) ListActive(ctx context.Context) ([]*swarm.Torrent, error) {
	return nil, nil
}

// StatsProvider implementation
func (m *mockBackend) GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
	if m.getStatsFunc != nil {
		return m.getStatsFunc(ctx, hash, maxWait)
	}
	return &library.TorrentStats{Hash: hash}, nil
}

func (m *mockBackend) ListTorrentStats(ctx context.Context) ([]library.TorrentStats, error) {
	if m.listStatsFunc != nil {
		return m.listStatsFunc(ctx)
	}
	return []library.TorrentStats{}, nil
}

func (m *mockBackend) ListActiveTorrentStats(ctx context.Context) ([]ActiveTorrentStat, error) {
	if m.activeStatsFunc != nil {
		return m.activeStatsFunc(ctx)
	}
	return []ActiveTorrentStat{}, nil
}

func TestClient_NilBackend(t *testing.T) {
	client := NewClient()
	ctx := context.Background()

	// 1. BaseURL is non-empty
	if client.BaseURL() == "" {
		t.Error("expected non-empty BaseURL")
	}

	// 2. ListTorrents -> empty slice, nil error
	list, err := client.ListTorrents(ctx)
	if err != nil {
		t.Errorf("expected nil error from ListTorrents, got: %v", err)
	}
	if len(list) != 0 {
		t.Errorf("expected 0 torrents, got %d", len(list))
	}

	// 3. GetActiveTorrents -> empty slice, nil error
	active, err := client.GetActiveTorrents(ctx)
	if err != nil {
		t.Errorf("expected nil error from GetActiveTorrents, got: %v", err)
	}
	if len(active) != 0 {
		t.Errorf("expected 0 active torrents, got %d", len(active))
	}

	// 4. GetTorrentInfo -> error "swarm adapter not configured"
	info, err := client.GetTorrentInfo(ctx, "0123456789abcdef0123456789abcdef01234567", 5)
	if err == nil {
		t.Fatal("expected error from GetTorrentInfo with nil backend, got nil")
	}
	if info != nil {
		t.Errorf("expected nil info, got %+v", info)
	}
	if !strings.Contains(err.Error(), "swarm adapter not configured") {
		t.Errorf("unexpected error message: %v", err)
	}

	// 5. RemoveTorrent and DropTorrent -> nil error
	if err := client.RemoveTorrent(ctx, "somehash"); err != nil {
		t.Errorf("expected nil error from RemoveTorrent, got: %v", err)
	}
	if err := client.DropTorrent(ctx, "somehash"); err != nil {
		t.Errorf("expected nil error from DropTorrent, got: %v", err)
	}

	// 6. AddTorrent with nil backend parses magnet directly
	magnet := "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=test"
	hash, err := client.AddTorrent(ctx, magnet, "test")
	if err != nil {
		t.Fatalf("AddTorrent failed: %v", err)
	}
	if hash != "0123456789abcdef0123456789abcdef01234567" {
		t.Errorf("expected lowercase hex infohash, got %q", hash)
	}
}

func createValidTorrentBytes(t *testing.T) ([]byte, string) {
	t.Helper()
	info := metainfo.Info{
		PieceLength: 256 * 1024,
		Pieces:      make([]byte, 20),
		Name:        "sample_video.mkv",
		Length:      1048576,
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("failed to bencode info: %v", err)
	}
	mi := metainfo.MetaInfo{
		Announce:  "http://tracker.example.com/announce",
		InfoBytes: infoBytes,
	}
	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		t.Fatalf("failed to write metainfo: %v", err)
	}
	return buf.Bytes(), strings.ToLower(mi.HashInfoBytes().HexString())
}

func TestClient_WithBackend(t *testing.T) {
	ctx := context.Background()

	// 1. AddTorrent (success and error)
	t.Run("AddTorrent success and error", func(t *testing.T) {
		var magnetCalled atomic.Bool
		mock := &mockBackend{
			addMagnetFunc: func(ctx context.Context, magnet, title string) (string, error) {
				magnetCalled.Store(true)
				if title == "error" {
					return "", errors.New("magnet add failed")
				}
				return "added-hash-12345", nil
			},
		}
		client := NewClientWithBackend(mock)

		// Success
		hash, err := client.AddTorrent(ctx, "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567", "my-title")
		if err != nil {
			t.Fatalf("AddTorrent failed: %v", err)
		}
		if hash != "added-hash-12345" {
			t.Errorf("expected 'added-hash-12345', got %q", hash)
		}
		if !magnetCalled.Load() {
			t.Error("expected backend AddMagnet to be called")
		}

		// Backend Error
		_, err = client.AddTorrent(ctx, "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567", "error")
		if err == nil {
			t.Fatal("expected error on failed backend AddMagnet, got nil")
		}
	})

	// 2. UploadTorrent
	t.Run("UploadTorrent valid and invalid", func(t *testing.T) {
		var addSpecCalled atomic.Bool
		mock := &mockBackend{
			addSpecFunc: func(ctx context.Context, spec *torrent.TorrentSpec, title string) (string, error) {
				addSpecCalled.Store(true)
				return strings.ToLower(spec.InfoHash.HexString()), nil
			},
		}
		client := NewClientWithBackend(mock)

		validBytes, expectedHash := createValidTorrentBytes(t)
		hash, err := client.UploadTorrent(ctx, validBytes, "My Movie")
		if err != nil {
			t.Fatalf("UploadTorrent valid failed: %v", err)
		}
		if hash != expectedHash {
			t.Errorf("expected hash %q, got %q", expectedHash, hash)
		}
		if !addSpecCalled.Load() {
			t.Error("expected AddSpec to be called on backend")
		}

		// Corrupt bytes
		_, err = client.UploadTorrent(ctx, []byte("not a valid bencode"), "Corrupt")
		if err == nil {
			t.Fatal("expected error on corrupt torrent bytes, got nil")
		}
		if !strings.Contains(err.Error(), "load metainfo") {
			t.Errorf("expected error to contain 'load metainfo', got: %v", err)
		}
	})

	// 3. Delegation of GetTorrentInfo, ListTorrents, GetActiveTorrents, RemoveTorrent, DropTorrent
	t.Run("Delegation to backend", func(t *testing.T) {
		var getInfoCalled, listCalled, activeCalled, removeCalled, dropCalled atomic.Bool

		mock := &mockBackend{
			getStatsFunc: func(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
				getInfoCalled.Store(true)
				return &library.TorrentStats{
					Hash:        hash,
					Title:       "Test Movie",
					Length:      1000,
					ActivePeers: 15,
				}, nil
			},
			listStatsFunc: func(ctx context.Context) ([]library.TorrentStats, error) {
				listCalled.Store(true)
				return []library.TorrentStats{
					{Hash: "hash1", Title: "Title 1"},
				}, nil
			},
			activeStatsFunc: func(ctx context.Context) ([]ActiveTorrentStat, error) {
				activeCalled.Store(true)
				return []ActiveTorrentStat{
					{Hash: "hash1", DownloadSpeed: 1024},
				}, nil
			},
			removeFunc: func(ctx context.Context, hash string) error {
				removeCalled.Store(true)
				return nil
			},
			dropFunc: func(ctx context.Context, hash string) error {
				dropCalled.Store(true)
				return nil
			},
		}

		client := NewClient(mock)

		// GetTorrentInfo
		info, err := client.GetTorrentInfo(ctx, "hash1", 5)
		if err != nil {
			t.Fatalf("GetTorrentInfo failed: %v", err)
		}
		if !getInfoCalled.Load() || info.Title != "Test Movie" {
			t.Errorf("GetTorrentInfo delegation failed: %+v", info)
		}

		// ListTorrents
		list, err := client.ListTorrents(ctx)
		if err != nil {
			t.Fatalf("ListTorrents failed: %v", err)
		}
		if !listCalled.Load() || len(list) != 1 {
			t.Errorf("ListTorrents delegation failed: %+v", list)
		}

		// GetActiveTorrents
		active, err := client.GetActiveTorrents(ctx)
		if err != nil {
			t.Fatalf("GetActiveTorrents failed: %v", err)
		}
		if !activeCalled.Load() || len(active) != 1 {
			t.Errorf("GetActiveTorrents delegation failed: %+v", active)
		}

		// RemoveTorrent
		if err := client.RemoveTorrent(ctx, "hash1"); err != nil {
			t.Fatalf("RemoveTorrent failed: %v", err)
		}
		if !removeCalled.Load() {
			t.Error("expected backend Remove to be called")
		}

		// DropTorrent
		if err := client.DropTorrent(ctx, "hash1"); err != nil {
			t.Fatalf("DropTorrent failed: %v", err)
		}
		if !dropCalled.Load() {
			t.Error("expected backend Drop to be called")
		}
	})
}

type mockOptionalCapabilitiesBackend struct {
	mockBackend
	probeFn  func(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (LivenessProbeResult, error)
	scrapeFn func(ctx context.Context, hashes []string) (map[string]ScrapeCounts, int)
}

func (m *mockOptionalCapabilitiesBackend) ProbeLiveness(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (LivenessProbeResult, error) {
	return m.probeFn(ctx, hash, fileID, probeBytes, timeout)
}

func (m *mockOptionalCapabilitiesBackend) ScrapeUDP(ctx context.Context, hashes []string) (map[string]ScrapeCounts, int) {
	return m.scrapeFn(ctx, hashes)
}

func TestClient_OptionalProbeAndScrape(t *testing.T) {
	ctx := context.Background()

	// Nil backend skips probe and returns empty scrape.
	nilClient := NewClient()
	res, err := nilClient.ProbeLiveness(ctx, "hash", 1, DefaultProbeBytes, DefaultProbeTimeout)
	if err != nil || !res.Skipped {
		t.Fatalf("nil client ProbeLiveness = (%+v, %v), want Skipped=true, err=nil", res, err)
	}
	if counts, resp := nilClient.ScrapeUDP(ctx, []string{"hash"}); counts != nil || resp != 0 {
		t.Fatalf("nil client ScrapeUDP = (%v, %d), want (nil, 0)", counts, resp)
	}

	// Backend without optional interfaces also skips cleanly.
	basicClient := NewClient(&mockBackend{})
	res, err = basicClient.ProbeLiveness(ctx, "hash", 1, DefaultProbeBytes, DefaultProbeTimeout)
	if err != nil || !res.Skipped {
		t.Fatalf("basic client ProbeLiveness = (%+v, %v), want Skipped=true, err=nil", res, err)
	}
	if counts, resp := basicClient.ScrapeUDP(ctx, []string{"hash"}); counts != nil || resp != 0 {
		t.Fatalf("basic client ScrapeUDP = (%v, %d), want (nil, 0)", counts, resp)
	}

	// Backend implementing both optional interfaces delegates properly.
	var probeCalled, scrapeCalled atomic.Bool
	capClient := NewClient(&mockOptionalCapabilitiesBackend{
		probeFn: func(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (LivenessProbeResult, error) {
			probeCalled.Store(true)
			return LivenessProbeResult{BytesRead: probeBytes, ActivePeers: 2, ConnectedSeeders: 1}, nil
		},
		scrapeFn: func(ctx context.Context, hashes []string) (map[string]ScrapeCounts, int) {
			scrapeCalled.Store(true)
			return map[string]ScrapeCounts{hashes[0]: {Seeders: 29, Completed: 17, Leechers: 7}}, 2
		},
	})
	res, err = capClient.ProbeLiveness(ctx, "abc", 1, 65536, 5*time.Second)
	if err != nil || res.Skipped || !probeCalled.Load() || res.BytesRead != 65536 || res.ActivePeers != 2 {
		t.Fatalf("cap client ProbeLiveness = (%+v, %v), called=%v", res, err, probeCalled.Load())
	}
	counts, resp := capClient.ScrapeUDP(ctx, []string{"abc"})
	if !scrapeCalled.Load() || resp != 2 || counts["abc"].Seeders != 29 {
		t.Fatalf("cap client ScrapeUDP = (%v, %d), called=%v", counts, resp, scrapeCalled.Load())
	}
}
