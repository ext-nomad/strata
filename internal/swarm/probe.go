package swarm

import (
	"context"
	"fmt"
	"time"
)

const (
	// DefaultProbeTimeout bounds a single swarm liveness probe read.
	DefaultProbeTimeout = 10 * time.Second
	// DefaultProbeBytes is the default byte prefix read during a liveness probe.
	DefaultProbeBytes = 256 << 10 // 256 KiB
)

// LivenessProbeResult reports the outcome and swarm counters from a liveness probe.
type LivenessProbeResult struct {
	BytesRead        int
	Duration         time.Duration
	ActivePeers      int
	ConnectedSeeders int
}

// ProbeLiveness verifies that a loaded torrent can actually deliver payload bytes
// from the swarm within timeout.
func (e *Engine) ProbeLiveness(ctx context.Context, hash string, fileID int, probeBytes int, timeout time.Duration) (LivenessProbeResult, error) {
	if e == nil || e.isEngineClosed() {
		return LivenessProbeResult{}, ErrTorrentGone
	}
	t := e.PeekTorrent(hash)
	if t == nil || t.Underlying() == nil {
		return LivenessProbeResult{}, fmt.Errorf("%w: %s", ErrTorrentGone, hash)
	}
	if !t.GotInfo() {
		return LivenessProbeResult{}, fmt.Errorf("%w: %s", ErrMetadataTimeout, hash)
	}

	if probeBytes <= 0 {
		probeBytes = DefaultProbeBytes
	}
	if fileSize := e.getTorrentFileSize(t, hash, fileID); fileSize > 0 && int64(probeBytes) > fileSize {
		probeBytes = int(fileSize)
	}
	if probeBytes <= 0 {
		return LivenessProbeResult{}, fmt.Errorf("invalid probe size %d for %s file %d", probeBytes, hash, fileID)
	}

	if timeout <= 0 {
		timeout = DefaultProbeTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	buf := make([]byte, probeBytes)
	n, err := e.FetchBlockPeekContext(probeCtx, hash, fileID, 0, buf)
	hf := t.StatHighFreq()
	res := LivenessProbeResult{
		BytesRead:        n,
		Duration:         time.Since(start),
		ActivePeers:      hf.ActivePeers,
		ConnectedSeeders: hf.ConnectedSeeders,
	}
	if err != nil {
		return res, err
	}
	if n == 0 {
		return res, fmt.Errorf("liveness probe read 0 bytes for %s file %d", hash, fileID)
	}
	return res, nil
}
