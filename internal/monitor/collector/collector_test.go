package collector

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"strata/internal/catalog/library"
	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/config"
	"strata/internal/services"
)

type fakeCollectorBackend struct {
	swarmclient.Backend
	listStatsFn       func(ctx context.Context) ([]library.TorrentStats, error)
	listActiveStatsFn func(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error)
}

func (f *fakeCollectorBackend) GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
	return nil, nil
}

func (f *fakeCollectorBackend) ListTorrentStats(ctx context.Context) ([]library.TorrentStats, error) {
	if f.listStatsFn != nil {
		return f.listStatsFn(ctx)
	}
	return nil, nil
}

func (f *fakeCollectorBackend) ListActiveTorrentStats(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
	if f.listActiveStatsFn != nil {
		return f.listActiveStatsFn(ctx)
	}
	return nil, nil
}

type mockMediaServer struct {
	mediaserver.NoopClient
	sessions []mediaserver.MediaSession
	status   mediaserver.Status
}

func (m *mockMediaServer) GetSessions(ctx context.Context) ([]mediaserver.MediaSession, error) {
	return m.sessions, nil
}

func (m *mockMediaServer) GetStatus(ctx context.Context) (mediaserver.Status, error) {
	return m.status, nil
}

func (m *mockMediaServer) URL() string {
	return "http://mock-server:8096"
}

func TestCollector_EnrichTorrents(t *testing.T) {
	ms := &mockMediaServer{
		sessions: []mediaserver.MediaSession{
			{
				Hash:            "12345678",
				Title:           "Test Movie",
				Year:            "2023",
				Poster:          "/api/media-thumb?p=/test.jpg",
				VideoResolution: "4k",
				AudioCodec:      "truehd",
				AudioChannels:   8,
			},
		},
		status: mediaserver.Status{Product: "Plex", OK: true, Latency: 5},
	}

	c := New(Config{
		MediaServer: ms,
	})

	torrents := []TorrentInfo{
		{
			Hash:  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa12345678",
			Title: "Test.Movie.2023.2160p.TrueHD.Atmos-GROUP",
		},
	}

	c.enrichTorrents(torrents)

	if len(torrents) != 1 {
		t.Fatalf("expected 1 torrent, got %d", len(torrents))
	}
	tr := torrents[0]
	if tr.CleanTitle != "Test Movie" {
		t.Errorf("expected clean title 'Test Movie', got %q", tr.CleanTitle)
	}
	if tr.Year != "2023" {
		t.Errorf("expected year 2023, got %q", tr.Year)
	}
	if tr.Poster != "/api/media-thumb?p=/test.jpg" {
		t.Errorf("expected poster, got %q", tr.Poster)
	}
	if !tr.Is4K {
		t.Errorf("expected Is4K to be true")
	}
	if tr.Audio != "TrueHD" && tr.Audio != "ATMOS" {
		t.Errorf("expected TrueHD or ATMOS audio, got %q", tr.Audio)
	}
	if tr.Channels != "7.1" {
		t.Errorf("expected 7.1 channels, got %q", tr.Channels)
	}
}

func TestCollector_FetchTorrentsWithSwarmClient(t *testing.T) {
	sc := swarmclient.NewClientWithBackend(&fakeCollectorBackend{
		listActiveStatsFn: func(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
			return []swarmclient.ActiveTorrentStat{
				{
					Hash:             "1111222233334444555566667777888899990000",
					Title:            "Active.Torrent.1080p",
					DownloadSpeed:    10485760.0,
					UploadSpeed:      5242880.0,
					ActivePeers:      15,
					ConnectedSeeders: 10,
					TorrentSize:      2147483648,
					BytesRead:        1048576,
					IsPriority:       true,
					StatString:       "[2] Active.Torrent.1080p",
				},
			}, nil
		},
	})
	c := New(Config{
		SwarmClient: sc,
	})

	torrents := c.fetchTorrents()
	if len(torrents) != 1 {
		t.Fatalf("expected 1 torrent, got %d", len(torrents))
	}
	tr := torrents[0]
	if tr.Hash != "1111222233334444555566667777888899990000" {
		t.Errorf("expected matching hash, got %q", tr.Hash)
	}
	if tr.Peers != 15 || tr.Seeders != 10 {
		t.Errorf("expected 15 peers / 10 seeders, got %d / %d", tr.Peers, tr.Seeders)
	}
	if tr.Status != "downloading" {
		t.Errorf("expected downloading status, got %q", tr.Status)
	}
}

// TestCollector_FetchTorrents_BytesReadNeverDecreases verifies that the
// published byte counter of a torrent never goes backwards.
//
// The engine's "list" response carries no byte counter, so a torrent that is
// not in the active list was reported with bytes_read: 0 — and a delta taken
// across that boundary was either negative or enormous.
func TestCollector_FetchTorrents_BytesReadNeverDecreases(t *testing.T) {
	const hash = "1111222233334444555566667777888899990000"

	var activeCalls atomic.Int64
	sc := swarmclient.NewClientWithBackend(&fakeCollectorBackend{
		listActiveStatsFn: func(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
			if activeCalls.Add(1) == 1 {
				return []swarmclient.ActiveTorrentStat{
					{
						Hash:             hash,
						Title:            "Active.Torrent.1080p",
						DownloadSpeed:    10485760.0,
						UploadSpeed:      5242880.0,
						ActivePeers:      15,
						ConnectedSeeders: 10,
						TorrentSize:      2147483648,
						BytesRead:        1048576,
						IsPriority:       true,
						StatString:       "[2] Active.Torrent.1080p",
					},
				}, nil
			}
			return nil, nil
		},
		listStatsFn: func(ctx context.Context) ([]library.TorrentStats, error) {
			return []library.TorrentStats{
				{
					Hash:        hash,
					Title:       "Active.Torrent.1080p",
					Length:      2147483648,
					ActivePeers: 0,
				},
			}, nil
		},
	})

	c := New(Config{SwarmClient: sc})

	first := c.fetchTorrents()
	if len(first) != 1 {
		t.Fatalf("expected 1 torrent, got %d", len(first))
	}
	if first[0].BytesRead != 1048576 {
		t.Fatalf("expected the engine's byte counter, got %d", first[0].BytesRead)
	}

	second := c.fetchTorrents()
	if len(second) != 1 {
		t.Fatalf("expected 1 torrent in the fallback list, got %d", len(second))
	}
	if second[0].Hash != hash {
		t.Fatalf("expected the same torrent, got %q", second[0].Hash)
	}
	if second[0].BytesRead < first[0].BytesRead {
		t.Fatalf("the byte counter went backwards: %d after %d", second[0].BytesRead, first[0].BytesRead)
	}
	if second[0].BytesRead != 1048576 {
		t.Fatalf("expected the last known byte counter, got %d", second[0].BytesRead)
	}
}

func TestCollector_FetchFUSEBuffer_TorrBufferMetrics(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{
			"read_ahead_active_bytes": 104857600,
			"read_ahead_stale_bytes": 52428800,
			"read_ahead_budget": 209715200,
			"usma_total_budget_mb": 1024,
			"usma_fuse_budget_mb": 416,
			"usma_swarm_budget_mb": 608,
			"usma_rewind_guard_mb": 62,
			"usma_pump_lead_limit_mb": 128,
			"usma_swarm_reserve_mb": 192,
			"usma_rewind_protection_pct": 15,
			"swarm_cache_capacity_bytes": 637534208,
			"swarm_cache_filled_bytes": 157286400,
			"swarm_cache_pieces_count": 150,
			"pump_throttle_engaged": true,
			"pump_last_throttle_pct": 25
		}`)
	}))
	defer ts.Close()

	c := New(Config{})
	c.metricsURL = ts.URL

	var s HealthStatus
	c.fetchFUSEBuffer(&s)

	if s.SwarmBudgetMB != 608 {
		t.Errorf("SwarmBudgetMB = %v, want 608", s.SwarmBudgetMB)
	}
	if s.SwarmFilledMB != 150 {
		t.Errorf("SwarmFilledMB = %v, want 150", s.SwarmFilledMB)
	}
	expectedPct := (157286400.0 / 637534208.0) * 100
	if math.Abs(s.SwarmFilledPct-expectedPct) > 1e-6 {
		t.Errorf("SwarmFilledPct = %v, want %v", s.SwarmFilledPct, expectedPct)
	}
	if s.SwarmPiecesCount != 150 {
		t.Errorf("SwarmPiecesCount = %v, want 150", s.SwarmPiecesCount)
	}
	if s.USMASwarmBudgetMB != 608 {
		t.Errorf("USMASwarmBudgetMB = %v, want 608", s.USMASwarmBudgetMB)
	}
	if s.USMASwarmReserveMB != 192 {
		t.Errorf("USMASwarmReserveMB = %v, want 192", s.USMASwarmReserveMB)
	}
}

func TestCollector_NoActiveTorrents_StatusIdleAndActiveCountZero(t *testing.T) {
	dummy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{}`))
	}))
	defer dummy.Close()

	sc := swarmclient.NewClientWithBackend(&fakeCollectorBackend{
		listActiveStatsFn: func(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
			return nil, nil
		},
		listStatsFn: func(ctx context.Context) ([]library.TorrentStats, error) {
			return []library.TorrentStats{
				{
					Hash:        "1111222233334444555566667777888899990000",
					Title:       "Sample.Movie.1",
					Length:      5000000000,
					ActivePeers: 0,
				},
				{
					Hash:        "2222333344445555666677778888999900001111",
					Title:       "Sample.Movie.2",
					Length:      7000000000,
					ActivePeers: 0,
				},
			}, nil
		},
	})

	c := New(Config{SwarmClient: sc})
	c.metricsURL = dummy.URL
	c.profilingURL = dummy.URL

	torrents := c.fetchTorrents()
	if len(torrents) != 2 {
		t.Fatalf("expected 2 torrents, got %d", len(torrents))
	}
	for _, tr := range torrents {
		if tr.Status != "idle" {
			t.Errorf("expected idle status for inactive torrent, got %q", tr.Status)
		}
	}

	c.collect()
	st := c.Status()
	if st.ActiveCount != 0 {
		t.Errorf("expected ActiveCount = 0 when no active streams, got %d", st.ActiveCount)
	}
	if st.TotalTorrents != 2 {
		t.Errorf("expected TotalTorrents = 2, got %d", st.TotalTorrents)
	}
}

func TestCollector_OneActiveTorrent_ActiveCountAndTotalTorrents(t *testing.T) {
	dummy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{}`))
	}))
	defer dummy.Close()

	sc := swarmclient.NewClientWithBackend(&fakeCollectorBackend{
		listActiveStatsFn: func(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
			return []swarmclient.ActiveTorrentStat{
				{
					Hash:             "1111222233334444555566667777888899990000",
					Title:            "Active.Movie",
					DownloadSpeed:    10485760.0,
					ActivePeers:      5,
					ConnectedSeeders: 10,
					TorrentSize:      5000000000,
				},
			}, nil
		},
		listStatsFn: func(ctx context.Context) ([]library.TorrentStats, error) {
			return []library.TorrentStats{
				{
					Hash:        "1111222233334444555566667777888899990000",
					Title:       "Active.Movie",
					Length:      5000000000,
					ActivePeers: 5,
				},
				{
					Hash:        "2222333344445555666677778888999900001111",
					Title:       "Idle.Movie",
					Length:      7000000000,
					ActivePeers: 0,
				},
			}, nil
		},
	})

	c := New(Config{SwarmClient: sc})
	c.metricsURL = dummy.URL
	c.profilingURL = dummy.URL

	c.collect()
	st := c.Status()
	if st.ActiveCount != 1 {
		t.Errorf("expected ActiveCount = 1, got %d", st.ActiveCount)
	}
	if st.TotalTorrents != 2 {
		t.Errorf("expected TotalTorrents = 2, got %d", st.TotalTorrents)
	}
}

func TestCollector_HotReloadMediaServer(t *testing.T) {
	var calls1, calls2 atomic.Int32

	makeHandler := func(counter *atomic.Int32) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			counter.Add(1)
			switch r.URL.Path {
			case "/System/Info/Public":
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(`{"ProductName":"Jellyfin"}`))
			case "/Sessions":
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(`[]`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}
	}

	srv1 := httptest.NewServer(makeHandler(&calls1))
	defer srv1.Close()

	srv2 := httptest.NewServer(makeHandler(&calls2))
	defer srv2.Close()

	cfg1 := config.Config{
		MediaServer: config.MediaServerConfig{
			Type:  "jellyfin",
			URL:   srv1.URL,
			Token: "tok1",
		},
	}
	svc := services.NewContainer(&cfg1, nil, nil)
	c := New(Config{Services: svc})

	// 1. Initial collection -> queries routed to srv1
	c.checkMediaServers()
	c.enrichTorrents([]TorrentInfo{{Hash: "1111222233334444555566667777888899990000"}})

	if calls1.Load() == 0 {
		t.Errorf("expected calls to srv1 > 0, got %d", calls1.Load())
	}
	if calls2.Load() != 0 {
		t.Errorf("expected calls to srv2 == 0, got %d", calls2.Load())
	}

	// 2. ApplyConfig with srv2 without recreating c
	cfg2 := config.Config{
		MediaServer: config.MediaServerConfig{
			Type:  "jellyfin",
			URL:   srv2.URL,
			Token: "tok2",
		},
	}
	svc.ApplyConfig(&cfg2)

	// Reset counters
	calls1.Store(0)
	calls2.Store(0)

	// 3. Next collection -> queries routed to srv2
	c.checkMediaServers()
	c.enrichTorrents([]TorrentInfo{{Hash: "1111222233334444555566667777888899990000"}})

	if calls2.Load() == 0 {
		t.Errorf("expected calls to srv2 > 0 after reload, got %d", calls2.Load())
	}
	if calls1.Load() != 0 {
		t.Errorf("expected calls to srv1 == 0 after reload, got %d", calls1.Load())
	}
}

func TestCollector_DirectOverrideTakesPrecedenceOverServices(t *testing.T) {
	dummy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer dummy.Close()

	cfg1 := config.Config{
		MediaServer: config.MediaServerConfig{
			Type:  "jellyfin",
			URL:   dummy.URL,
			Token: "tok1",
		},
	}
	svc := services.NewContainer(&cfg1, nil, nil)

	mockMS := &mockMediaServer{
		status: mediaserver.Status{Product: "DirectMock", OK: true},
	}

	c := New(Config{
		Services:    svc,
		MediaServer: mockMS,
	})

	if ms := c.getMediaServer(); ms != mockMS {
		t.Errorf("expected direct mockMS to take precedence, got %v", ms)
	}

	// ApplyConfig on services should not change direct override
	cfg2 := config.Config{
		MediaServer: config.MediaServerConfig{
			Type:  "jellyfin",
			URL:   "http://another-server:8096",
			Token: "tok2",
		},
	}
	svc.ApplyConfig(&cfg2)

	if ms := c.getMediaServer(); ms != mockMS {
		t.Errorf("expected direct mockMS to remain in effect after ApplyConfig, got %v", ms)
	}
}

func TestCollector_ParseShieldEvents(t *testing.T) {
	dir := t.TempDir()
	ts := time.Now().Format("02/01/06-15:04:05")
	lines := fmt.Sprintf(
		"[Swarm-----] %s [AdaptiveShield] hash=deadbeef Corruption detected for piece 4 - Force STRICT mode (Shield: ACTIVE, cycle 1, need 30s clean + 4 verified pieces)\n"+
			"[Core------] %s [PieceCorruption] Corruption detected for hash deadbeef piece 4 (len 8388608)\n"+
			"[Swarm-----] %s [PieceParole] piece 4 failed 2 hashes with multiple peers — isolating retry to 1.2.3.5:51413\n"+
			"[Swarm-----] %s [PeerBan] evicting peer 1.2.3.6: sole dirtier of piece 4 — ban applied\n"+
			"[Swarm-----] %s [PeerBan] smart banned peer 1.2.3.4 for piece 4 — ban applied\n"+
			"[Swarm-----] %s [AdaptiveShield] hash=deadbeef Clean streak detected (30.000000s) - Restoring FAST mode (Shield: OFF)\n",
		ts, ts, ts, ts, ts, ts,
	)
	if err := os.WriteFile(filepath.Join(dir, "strata.log"), []byte(lines), 0644); err != nil {
		t.Fatalf("write strata.log: %v", err)
	}

	c := New(Config{LogsDir: dir})
	events := c.parseShieldEvents()

	want := []string{"strict", "corruption", "corruption", "corruption", "corruption", "restore"}
	if len(events) != len(want) {
		t.Fatalf("expected %d events, got %d: %+v", len(want), len(events), events)
	}
	for i, w := range want {
		if events[i].Type != w {
			t.Errorf("event[%d].Type = %q, want %q", i, events[i].Type, w)
		}
	}
}
