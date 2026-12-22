package swarm

import (
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"

	"strata/internal/config"
	"strata/pkg/logging"
)

// Sentinel errors for swarm operations.
var (
	ErrTorrentGone  = errors.New("torrent is gone")
	ErrInterrupted  = errors.New("interrupted by seek")
	ErrEngineStream = errors.New("engine stream failed")
)

// Constants.
const (
	proxyModeTracker         = "tracker"
	defaultReaderReadAHead   = 75
	idleReaderTimeoutSeconds = int64(30)
)

// ShieldEvent represents an in-memory AdaptiveShield or piece corruption event for a torrent.
type ShieldEvent struct {
	Seq     uint64 `json:"-"`
	Hash    string `json:"hash"`
	Type    string `json:"type"` // "corruption" | "strict" | "restore"
	TimeMs  int64  `json:"t"`
	PieceID int    `json:"piece_id,omitempty"`
}

// TorrentRecord holds persistent information about a torrent.
type TorrentRecord struct {
	TorrentSpec *torrent.TorrentSpec
	Title       string
	Timestamp   int64
}

// TorrentStore persists and retrieves torrent specs across restarts.
type TorrentStore interface {
	SaveTorrent(rec *TorrentRecord) error
	GetTorrent(hash metainfo.Hash) (*TorrentRecord, error)
	DeleteTorrent(hash metainfo.Hash) error
	ListTorrents() ([]*TorrentRecord, error)
}

// PeerBanStore persists peer bans across restarts.
type PeerBanStore interface {
	LoadPeerBans(maxAge time.Duration) ([]string, error)
	SavePeerBan(ip string) error
}

// ProxyRouter decides dynamic proxy routing per request.
type ProxyRouter func(*http.Request) (*url.URL, error)

// TransportOptions configures network transport primitives for anacrolix/torrent.
type TransportOptions struct {
	Dialers               []torrent.Dialer
	Listeners             []torrent.Listener
	DisableTrackers       bool
	DisableWebtorrent     bool
	DisableWebseeds       bool
	DisableOSBlocklist    bool
	AcceptPeerConnections *bool
	StealRequestGrace     time.Duration
}

// EngineOptions contains all dependencies and configuration for an Engine.
type EngineOptions struct {
	Config            config.SwarmConfig
	CacheSizeBytes    int64
	StateDir          string
	BlocklistEnabled  bool
	BlocklistFilter   string
	ProxyURL          string
	ProxyMode         string
	ProxyRouter       ProxyRouter
	Transport         TransportOptions
	Store             TorrentStore
	BanStore          PeerBanStore
	BanMaxAge         time.Duration // default 30*24h if 0
	OnPieceCorruption func(hash string, pieceIndex int, pieceLen int64)
	OnReachability    func(hash string, resolved bool)
	OnRemoveTorrent   func(hash string)
	Logger            *logging.Logger
}

// TorrentStat describes the lifecycle state of a torrent.
type TorrentStat int

const (
	TorrentAdded TorrentStat = iota
	TorrentGettingInfo
	TorrentWorking
	TorrentClosed
)

func (t TorrentStat) String() string {
	switch t {
	case TorrentAdded:
		return "Torrent added"
	case TorrentGettingInfo:
		return "Torrent getting info"
	case TorrentWorking:
		return "Torrent working"
	case TorrentClosed:
		return "Torrent closed"
	default:
		return "Torrent unknown status"
	}
}

// FileStat describes one file inside a torrent.
type FileStat struct {
	ID     int    `json:"id"`
	Path   string `json:"path"`
	Length int64  `json:"length"`
}

// FilePieceOverlap describes the file-relative byte overlap of a piece within a torrent file.
type FilePieceOverlap struct {
	FileID    int
	FileStart int64 // inclusive, file-relative
	FileEnd   int64 // inclusive, file-relative
	FileSize  int64
}

// TorrentStatus is the user/engine-facing status of a torrent.
type TorrentStatus struct {
	Stat                TorrentStat `json:"stat"`
	StatString          string      `json:"stat_string"`
	Title               string      `json:"title"`
	Hash                string      `json:"hash"`
	Name                string      `json:"name"`
	Timestamp           int64       `json:"timestamp"`
	TorrentSize         int64       `json:"torrent_size"`
	LoadedSize          int64       `json:"loaded_size"`
	DownloadSpeed       float64     `json:"download_speed"`
	UploadSpeed         float64     `json:"upload_speed"`
	BytesWritten        int64       `json:"bytes_written"`
	BytesWrittenData    int64       `json:"bytes_written_data"`
	BytesRead           int64       `json:"bytes_read"`
	BytesReadData       int64       `json:"bytes_read_data"`
	BytesReadUsefulData int64       `json:"bytes_read_useful_data"`
	ChunksWritten       int64       `json:"chunks_written"`
	ChunksRead          int64       `json:"chunks_read"`
	ChunksReadUseful    int64       `json:"chunks_read_useful"`
	ChunksReadWasted    int64       `json:"chunks_read_wasted"`
	PiecesDirtiedGood   int64       `json:"pieces_dirtied_good"`
	PiecesDirtiedBad    int64       `json:"pieces_dirtied_bad"`
	TotalPeers          int         `json:"total_peers"`
	PendingPeers        int         `json:"pending_peers"`
	ActivePeers         int         `json:"active_peers"`
	ConnectedSeeders    int         `json:"connected_seeders"`
	HalfOpenPeers       int         `json:"half_open_peers"`
	IsPriority          bool        `json:"is_priority"`
	DownloadRateLimitKB int         `json:"download_rate_limit_kb"`
	IsBackpressure      bool        `json:"is_backpressure"`
	IsResponsive        bool        `json:"is_responsive"`
	L2CapacityBytes     int64       `json:"l2_capacity_bytes"`
	L2FilledBytes       int64       `json:"l2_filled_bytes"`
	L2PiecesCount       int         `json:"l2_pieces_count"`
	FileStats           []FileStat  `json:"file_stats"`
}

// HighFreqStat provides lightweight rate and seeder telemetry without full status allocations.
type HighFreqStat struct {
	DownloadSpeed    float64 `json:"download_speed"`
	ActivePeers      int     `json:"active_peers"`
	ConnectedSeeders int     `json:"connected_seeders"`
	UTPPeers         int     `json:"utp_peers"`
	LoadedSize       int64   `json:"loaded_size"`
}

// TorrentEngineCounters are the engine-side streaming counters of one torrent.
type TorrentEngineCounters struct {
	Hash           string `json:"hash"`
	HedgeTriggers  int64  `json:"hedge_trigger_total"`
	PieceDeadlines int    `json:"piece_deadline_count"`
	ActivePeers    int    `json:"active_peers"`
	Seeders        int    `json:"seeders"`
	UTPPeers       int    `json:"utp_peers"`
}

// EngineCounters is the engine's streaming-counter snapshot: totals and per-torrent breakdown.
type EngineCounters struct {
	HedgeTriggers      int64                   `json:"hedge_trigger_total"`
	PieceDeadlines     int                     `json:"piece_deadline_count"`
	HolepunchConnected int                     `json:"holepunch_connected_total"`
	NATMappedPort      int                     `json:"nat_mapped_port,omitempty"`
	Torrents           []TorrentEngineCounters `json:"torrents"`
}
