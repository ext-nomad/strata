package stream

import (
	"context"
	"errors"
	"time"

	"strata/internal/policy"
	"strata/internal/swarm"
)

var (
	// ErrNoSlot is returned when the concurrency limit for active pumps has been reached.
	ErrNoSlot = errors.New("master semaphore limit reached")

	// ErrTeardownBusy is returned when the teardown of a path's pump did not finish in time.
	ErrTeardownBusy = errors.New("the teardown of the path's pump is still running")
)

const (
	// Reanchor reasons for metrics and logging.
	ReanchorForward  = "forward"
	ReanchorBackward = "backward"

	// FlightChunkSize is the block granularity (1 MB) used to key in-flight read deduplication.
	FlightChunkSize = int64(1 << 20)

	// ProbeFetchAheadSize bounds progressive FetchAhead buffering for unpromoted TierProbe handles.
	ProbeFetchAheadSize = int64(1 << 20)

	// ProbeRetryTimeout bounds the second consecutive uncached read after a timeout on the same probe handle.
	ProbeRetryTimeout = 5 * time.Second

	// ProbeMaxConsecutiveTimeouts trips per-session fail-fast for subsequent uncached reads on a stalled probe handle.
	ProbeMaxConsecutiveTimeouts = 2

	// PlayerStaleness is the window in which a player source counts as live (3s).
	PlayerStaleness = 3 * time.Second

	// PlayerWatchWindow is the window in which a player source counts as watching the file (30s).
	PlayerWatchWindow = 30 * time.Second

	// PrimaryProofReads is the number of consecutive streaming-sized sequential reads a handle
	// must show before it is allowed to drive the pump.
	PrimaryProofReads = 3
)

// ReadSource identifies which tier served a Session read.
type ReadSource uint8

const (
	ReadSourceRAM ReadSource = iota
	ReadSourceWarmHead
	ReadSourceNetwork
)

// Session defines the public unified contract for an active streaming session.
type Session interface {
	ReadAt(p []byte, off int64) (int, error)
	ReadAtContext(ctx context.Context, p []byte, off int64) (int, error)
	ReadAtWithSource(ctx context.Context, p []byte, off int64) (int, ReadSource, error)
	UpdateTarget(hash string, fileID int)
	EnsurePump()
	Close() error
}

// PlayerSource is a live reader of a virtual file that may be the player.
type PlayerSource interface {
	StreamPath() string
	IsPlayer() bool
	PlayerOffset() int64
	LastActivity() time.Time
	FileSize() int64
	SessionTier() policy.SessionTier
}

// BlockFetcher is the context-aware block fetch function.
type BlockFetcher func(ctx context.Context, hash string, fileID int, off int64, buf []byte) (int, error)

// AheadFetcher fills a read-ahead window around the read position with callbacks.
type AheadFetcher func(ctx context.Context, hash string, fileID int, off int64, buf []byte, dest []byte, cb func(int, bool, bool, error)) (int, error)

// ChunkReader is the engine-facing contract of the streaming chain.
type ChunkReader interface {
	ReadAt(p []byte, off int64) (int, error)
	Interrupt()
	ApplyControl(ctrl swarm.ReaderSwarmControl) bool
	ClearControl()
	IsBackpressure() bool
	ResetShield()
	SetDeadlineState(playerOff int64, demandRate float64, paused bool)
	SetPieceLen(n int64)
	PieceLen() int64
	UpdatePriorityWindow(playhead, warmupCov, pumpOffset, fileLength int64)
	Close() error
}

// PieceLengthSource resolves the piece length of a torrent.
type PieceLengthSource interface {
	PieceLength(hash string) int64
}

// TorrentReacquirer brings a torrent back into the engine when the read path reports that it is gone.
type TorrentReacquirer interface {
	ReacquireTorrent(hash string) bool
}

// TorrentDecision is the manager's decision about the torrent of a session whose session is over.
type TorrentDecision struct {
	Path     string
	Hash     string
	FileID   int
	SharedBy int
}

// Drop reports whether the torrent must be dropped: no other path holds it.
func (d TorrentDecision) Drop() bool {
	return d.Hash != "" && d.SharedBy == 0
}
