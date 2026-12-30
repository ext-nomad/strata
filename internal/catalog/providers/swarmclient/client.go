package swarmclient

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"

	"strata/internal/catalog/library"
	"strata/internal/swarm"
)

// Backend defines the operations required from the underlying swarm engine.
type Backend interface {
	AddMagnet(ctx context.Context, magnet, title string) (string, error)
	AddSpec(ctx context.Context, spec *torrent.TorrentSpec, title string) (string, error)
	Get(ctx context.Context, hash string) (*swarm.Torrent, error)
	Peek(ctx context.Context, hash string) *swarm.Torrent
	Remove(ctx context.Context, hash string) error
	Drop(ctx context.Context, hash string) error
	List(ctx context.Context) ([]*swarm.Torrent, error)
	ListActive(ctx context.Context) ([]*swarm.Torrent, error)
}

const (
	// DefaultProbeTimeout bounds a single swarm liveness probe read.
	DefaultProbeTimeout = swarm.DefaultProbeTimeout
	// DefaultProbeBytes is the default byte prefix read during a liveness probe.
	DefaultProbeBytes = swarm.DefaultProbeBytes
)

// ScrapeCounts holds BEP 15 UDP tracker scrape counts for one infohash.
type ScrapeCounts = swarm.ScrapeCounts

// LivenessProbeResult reports the outcome of a swarm liveness probe.
type LivenessProbeResult struct {
	BytesRead        int
	Duration         time.Duration
	ActivePeers      int
	ConnectedSeeders int
	Skipped          bool
}

// StatsProvider is an optional interface a Backend can implement to provide direct TorrentStats and ActiveTorrentStat.
// This allows test fakes to stub statistics without requiring live *swarm.Torrent pointers.
type StatsProvider interface {
	GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error)
	ListTorrentStats(ctx context.Context) ([]library.TorrentStats, error)
	ListActiveTorrentStats(ctx context.Context) ([]ActiveTorrentStat, error)
}

// LivenessProber is an optional interface a Backend can implement to verify live swarm payload delivery.
type LivenessProber interface {
	ProbeLiveness(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (LivenessProbeResult, error)
}

// UDPScraper is an optional interface a Backend can implement to perform batched BEP 15 UDP scrapes.
type UDPScraper interface {
	ScrapeUDP(ctx context.Context, hashes []string) (map[string]ScrapeCounts, int)
}

// Client handles direct in-process operations with the embedded swarm engine via Backend.
type Client struct {
	backend Backend
}

// NewClient creates a client for direct in-process swarm engine operations.
func NewClient(backend ...Backend) *Client {
	var b Backend
	if len(backend) > 0 {
		b = backend[0]
	}
	return &Client{backend: b}
}

// NewClientWithBackend creates a client wired to a Backend.
func NewClientWithBackend(backend Backend) *Client {
	return &Client{backend: backend}
}

// SetBackend wires a Backend implementation into the client.
func (c *Client) SetBackend(b Backend) {
	if c != nil {
		c.backend = b
	}
}

// BaseURL returns the canonical stream base URL.
func (c *Client) BaseURL() string {
	return "http://127.0.0.1/stream"
}

// AddTorrent adds a magnet URL directly to the engine and returns its hash.
func (c *Client) AddTorrent(ctx context.Context, magnet, title string) (string, error) {
	if c != nil && c.backend != nil {
		return c.backend.AddMagnet(ctx, magnet, title)
	}
	spec, err := swarm.ParseLink(magnet)
	if err != nil {
		return "", fmt.Errorf("cannot parse magnet link: %w", err)
	}
	return strings.ToLower(spec.InfoHash.HexString()), nil
}

// UploadTorrent hands the engine a release's .torrent data.
func (c *Client) UploadTorrent(ctx context.Context, data []byte, title string) (string, error) {
	mi, err := metainfo.Load(bytes.NewReader(data))
	if err != nil {
		return "", fmt.Errorf("load metainfo: %w", err)
	}
	spec := torrent.TorrentSpecFromMetaInfo(mi)
	if c != nil && c.backend != nil {
		return c.backend.AddSpec(ctx, spec, title)
	}
	return strings.ToLower(spec.InfoHash.HexString()), nil
}

// GetTorrentInfo waits for metadata and returns file stats.
func (c *Client) GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*library.TorrentStats, error) {
	if c == nil || c.backend == nil {
		return nil, fmt.Errorf("swarm adapter not configured")
	}
	if sp, ok := c.backend.(StatsProvider); ok {
		return sp.GetTorrentInfo(ctx, hash, maxWait)
	}
	t, err := c.backend.Get(ctx, hash)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return nil, fmt.Errorf("torrent not found: %s", hash)
	}

	torrent := t.Underlying()
	if torrent != nil && torrent.Info() == nil {
		timeout := time.Duration(maxWait) * time.Second
		if timeout <= 0 {
			timeout = 45 * time.Second
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case <-torrent.GotInfo():
		case <-torrent.Closed():
			return nil, fmt.Errorf("torrent closed while waiting for metadata: %s", hash)
		case <-timer.C:
			return nil, fmt.Errorf("metadata timeout for %s (waited %v)", hash, timeout)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	st := t.Status()
	var files []library.FileStat
	for _, f := range st.FileStats {
		files = append(files, library.FileStat{
			ID:     f.ID,
			Path:   f.Path,
			Length: f.Length,
		})
	}
	return &library.TorrentStats{
		Hash:        st.Hash,
		Title:       st.Title,
		Length:      st.TorrentSize,
		ActivePeers: st.ActivePeers,
		FileStats:   files,
	}, nil
}

// RemoveTorrent removes a torrent from the engine.
func (c *Client) RemoveTorrent(ctx context.Context, hash string) error {
	if c != nil && c.backend != nil {
		return c.backend.Remove(ctx, hash)
	}
	return nil
}

// DropTorrent asks the engine to drop an active torrent stream.
func (c *Client) DropTorrent(ctx context.Context, hash string) error {
	if c != nil && c.backend != nil {
		return c.backend.Drop(ctx, hash)
	}
	return nil
}

// ListTorrents returns all torrents known to the engine/DB.
func (c *Client) ListTorrents(ctx context.Context) ([]library.TorrentStats, error) {
	if c == nil || c.backend == nil {
		return []library.TorrentStats{}, nil
	}
	if sp, ok := c.backend.(StatsProvider); ok {
		return sp.ListTorrentStats(ctx)
	}
	list, err := c.backend.List(ctx)
	if err != nil {
		return nil, err
	}
	var out []library.TorrentStats
	for _, t := range list {
		if t == nil {
			continue
		}
		st := t.Status()
		title := st.Title
		if title == "" {
			title = st.Name
		}
		var files []library.FileStat
		for _, f := range st.FileStats {
			files = append(files, library.FileStat{
				ID:     f.ID,
				Path:   f.Path,
				Length: f.Length,
			})
		}
		out = append(out, library.TorrentStats{
			Hash:        st.Hash,
			Title:       title,
			Length:      st.TorrentSize,
			ActivePeers: st.ActivePeers,
			FileStats:   files,
		})
	}
	return out, nil
}

// ActiveTorrentStat represents an active torrent from the engine.
type ActiveTorrentStat struct {
	Hash             string  `json:"hash"`
	Title            string  `json:"title"`
	DownloadSpeed    float64 `json:"download_speed"`
	UploadSpeed      float64 `json:"upload_speed"`
	ActivePeers      int     `json:"active_peers"`
	ConnectedSeeders int     `json:"connected_seeders"`
	TorrentSize      int64   `json:"torrent_size"`
	BytesRead        int64   `json:"bytes_read"`
	IsPriority       bool    `json:"is_priority"`
	StatString       string  `json:"stat_string"`
	L2CapacityBytes  int64   `json:"l2_capacity_bytes"`
	L2FilledBytes    int64   `json:"l2_filled_bytes"`
	L2PiecesCount    int     `json:"l2_pieces_count"`
	IsResponsive     bool    `json:"is_responsive"`
}

// GetActiveTorrents queries the engine for currently active torrent streams.
func (c *Client) GetActiveTorrents(ctx context.Context) ([]ActiveTorrentStat, error) {
	if c == nil || c.backend == nil {
		return []ActiveTorrentStat{}, nil
	}
	if sp, ok := c.backend.(StatsProvider); ok {
		return sp.ListActiveTorrentStats(ctx)
	}
	list, err := c.backend.ListActive(ctx)
	if err != nil {
		return nil, err
	}
	var out []ActiveTorrentStat
	for _, t := range list {
		if t == nil {
			continue
		}
		st := t.Status()
		title := st.Title
		if title == "" {
			title = st.Name
		}
		out = append(out, ActiveTorrentStat{
			Hash:             st.Hash,
			Title:            title,
			DownloadSpeed:    st.DownloadSpeed,
			UploadSpeed:      st.UploadSpeed,
			ActivePeers:      st.ActivePeers,
			ConnectedSeeders: st.ConnectedSeeders,
			TorrentSize:      st.TorrentSize,
			BytesRead:        st.BytesRead,
			IsPriority:       st.IsPriority,
			StatString:       st.StatString,
			L2CapacityBytes:  st.L2CapacityBytes,
			L2FilledBytes:    st.L2FilledBytes,
			L2PiecesCount:    st.L2PiecesCount,
			IsResponsive:     st.IsResponsive,
		})
	}
	return out, nil
}

// ProbeLiveness verifies live payload delivery for a loaded torrent.
// When no backend is configured or the backend does not implement LivenessProber,
// it returns Skipped: true with a nil error.
func (c *Client) ProbeLiveness(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (LivenessProbeResult, error) {
	if c == nil || c.backend == nil {
		return LivenessProbeResult{Skipped: true}, nil
	}
	lp, ok := c.backend.(LivenessProber)
	if !ok {
		return LivenessProbeResult{Skipped: true}, nil
	}
	return lp.ProbeLiveness(ctx, hash, fileID, probeBytes, timeout)
}

// ScrapeUDP runs a batched BEP 15 UDP tracker scrape across candidate infohashes.
// When no backend is configured or the backend does not implement UDPScraper,
// it returns nil, 0.
func (c *Client) ScrapeUDP(ctx context.Context, hashes []string) (map[string]ScrapeCounts, int) {
	if c == nil || c.backend == nil {
		return nil, 0
	}
	us, ok := c.backend.(UDPScraper)
	if !ok {
		return nil, 0
	}
	return us.ScrapeUDP(ctx, hashes)
}
