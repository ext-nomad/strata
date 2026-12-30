package swarmclient

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/anacrolix/torrent"

	"strata/internal/swarm"
)

var (
	_ Backend        = (*EngineBackend)(nil)
	_ LivenessProber = (*EngineBackend)(nil)
	_ UDPScraper     = (*EngineBackend)(nil)
)

// EngineBackend provides a clean bridge between swarm.Engine and catalog swarmclient operations.
type EngineBackend struct {
	engine *swarm.Engine
}

// NewEngineBackend constructs an adapter wrapping the swarm Engine.
func NewEngineBackend(eng *swarm.Engine) *EngineBackend {
	return &EngineBackend{engine: eng}
}

// AddMagnet parses a magnet URL and adds it to the engine.
func (a *EngineBackend) AddMagnet(ctx context.Context, magnet, title string) (string, error) {
	if a == nil || a.engine == nil {
		return "", fmt.Errorf("swarm engine not available")
	}
	spec, err := swarm.ParseLink(magnet)
	if err != nil {
		return "", fmt.Errorf("parse magnet link: %w", err)
	}
	t, err := a.engine.AddTorrent(spec, title)
	if err != nil {
		return "", fmt.Errorf("engine add torrent: %w", err)
	}
	return strings.ToLower(t.Hash().HexString()), nil
}

// AddSpec adds a pre-parsed TorrentSpec to the engine.
func (a *EngineBackend) AddSpec(ctx context.Context, spec *torrent.TorrentSpec, title string) (string, error) {
	if a == nil || a.engine == nil {
		return "", fmt.Errorf("swarm engine not available")
	}
	t, err := a.engine.AddTorrent(spec, title)
	if err != nil {
		return "", fmt.Errorf("engine add torrent spec: %w", err)
	}
	return strings.ToLower(t.Hash().HexString()), nil
}

// Get retrieves a torrent, attempting to register from storage if not loaded in memory.
func (a *EngineBackend) Get(ctx context.Context, hash string) (*swarm.Torrent, error) {
	if a == nil || a.engine == nil {
		return nil, fmt.Errorf("swarm engine not available")
	}
	t := a.engine.GetTorrent(hash)
	if t == nil {
		t = a.engine.PeekTorrent(hash)
	}
	if t == nil {
		return nil, fmt.Errorf("torrent not found: %s", hash)
	}
	return t, nil
}

// Peek returns a torrent from memory without resetting timers or registering from storage.
func (a *EngineBackend) Peek(ctx context.Context, hash string) *swarm.Torrent {
	if a == nil || a.engine == nil {
		return nil
	}
	return a.engine.PeekTorrent(hash)
}

// Remove deletes a torrent from the engine and persistent storage.
func (a *EngineBackend) Remove(ctx context.Context, hash string) error {
	if a == nil || a.engine == nil {
		return fmt.Errorf("swarm engine not available")
	}
	return a.engine.RemoveTorrent(hash)
}

// Drop drops an active torrent stream without deleting from storage.
func (a *EngineBackend) Drop(ctx context.Context, hash string) error {
	if a == nil || a.engine == nil {
		return fmt.Errorf("swarm engine not available")
	}
	a.engine.DropTorrent(hash)
	return nil
}

// List returns all torrents, combining in-memory and stopped records from store.
func (a *EngineBackend) List(ctx context.Context) ([]*swarm.Torrent, error) {
	if a == nil || a.engine == nil {
		return nil, fmt.Errorf("swarm engine not available")
	}
	return a.engine.ListAllTorrents(), nil
}

// ListActive returns all active (working) torrents in memory.
func (a *EngineBackend) ListActive(ctx context.Context) ([]*swarm.Torrent, error) {
	if a == nil || a.engine == nil {
		return nil, fmt.Errorf("swarm engine not available")
	}
	return a.engine.ListActiveTorrents(), nil
}

// ProbeLiveness delegates live swarm payload probing to the underlying Engine.
func (a *EngineBackend) ProbeLiveness(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (LivenessProbeResult, error) {
	if a == nil || a.engine == nil {
		return LivenessProbeResult{}, fmt.Errorf("swarm engine not available")
	}
	res, err := a.engine.ProbeLiveness(ctx, hash, fileID, probeBytes, timeout)
	return LivenessProbeResult{
		BytesRead:        res.BytesRead,
		Duration:         res.Duration,
		ActivePeers:      res.ActivePeers,
		ConnectedSeeders: res.ConnectedSeeders,
	}, err
}

// ScrapeUDP delegates batched BEP 15 UDP tracker scraping to the underlying Engine.
func (a *EngineBackend) ScrapeUDP(ctx context.Context, hashes []string) (map[string]ScrapeCounts, int) {
	if a == nil || a.engine == nil {
		return nil, 0
	}
	return a.engine.ScrapeUDP(ctx, hashes)
}
