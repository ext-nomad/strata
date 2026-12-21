package library

import "context"

// FileStat is one file inside a torrent, as the swarm engine reports it. ID is the 1-based
// index the stream URL addresses the file by.
type FileStat struct {
	ID     int    `json:"id"`
	Path   string `json:"path"`
	Length int64  `json:"length"`
}

// TorrentStats is the torrent view the swarm engine returns.
type TorrentStats struct {
	Hash        string     `json:"hash"`
	Title       string     `json:"title"`
	Length      int64      `json:"length"`
	ActivePeers int        `json:"active_peers"`
	FileStats   []FileStat `json:"file_stats"`
}

// SwarmEngine is the engine API the library manager needs. *swarmclient.Client
// implements it; tests substitute a fake.
type SwarmEngine interface {
	BaseURL() string
	AddTorrent(ctx context.Context, magnet, title string) (string, error)
	GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*TorrentStats, error)
	RemoveTorrent(ctx context.Context, hash string) error
	ListTorrents(ctx context.Context) ([]TorrentStats, error)
}
