package wiring

import (
	"context"

	"strata/internal/stream"
	"strata/internal/swarm"
)

// SessionRuntimeParams holds runtime-configurable session parameters.
type SessionRuntimeParams struct {
	ReadAheadBudget int64
	RewindGuardPct  int
}

// NewSessionFactory constructs the session factory closure for FUSE mounts.
func NewSessionFactory(
	getParams func() SessionRuntimeParams,
	swarmEng *swarm.Engine,
	playbackRegistry *stream.Registry,
	streamMgr *stream.Manager,
) func(stream.SessionConfig) stream.Session {
	return func(c stream.SessionConfig) stream.Session {
		c.Swarm = swarmEng
		if swarmEng != nil {
			c.FetchBlock = swarmEng.FetchBlockContext
			c.FetchBlockPeek = swarmEng.FetchBlockPeekContext
			c.FetchAhead = func(ctx context.Context, hash string, fileID int, off int64, buf, dest []byte, cb func(int, bool, bool, error)) (int, error) {
				return swarmEng.FetchAheadContext(ctx, hash, fileID, off, buf, dest, cb)
			}
			c.Reacquirer = swarmEng
			c.PieceLengthSource = swarmEng
		}
		if getParams != nil {
			params := getParams()
			c.RewindGuardPct = params.RewindGuardPct
			if params.ReadAheadBudget > 0 {
				c.Budget = params.ReadAheadBudget
			}
		}
		c.IsConfirmed = func() bool {
			if playbackRegistry != nil {
				if ps, ok := playbackRegistry.Get(c.Path); ok {
					return ps.IsConfirmedPlayback()
				}
			}
			return false
		}
		c.IsPaused = func(hasBufferedLead bool) bool {
			if playbackRegistry != nil {
				if ps, ok := playbackRegistry.Get(c.Path); ok {
					return ps.IsInferredPause(hasBufferedLead)
				}
			}
			return false
		}
		c.IsStopped = func() bool {
			if playbackRegistry != nil {
				if ps, ok := playbackRegistry.Get(c.Path); ok {
					return ps.GetStopped()
				}
			}
			return false
		}
		c.PlayerRate = func() float64 {
			if playbackRegistry != nil {
				if ps, ok := playbackRegistry.Get(c.Path); ok {
					return ps.DrainRate()
				}
			}
			return 0
		}
		c.Observer = func(off, n int64, isPlayer bool) {
			if playbackRegistry != nil {
				if ps, ok := playbackRegistry.Get(c.Path); ok {
					ps.OnRead(off, int(n), isPlayer)
				}
			}
		}
		if c.Hash != "" && swarmEng != nil {
			isConfirmed := c.IsConfirmed != nil && c.IsConfirmed()
			if !c.LazyPump || isConfirmed {
				if tr := swarmEng.PeekTorrent(c.Hash); tr != nil {
					tr.SetAggressiveMode(true, 0)
				}
			}
			if isConfirmed {
				swarmEng.SetPriorityHolder(c.Hash, c.Path, true)
			}
			if c.PieceLen <= 0 {
				c.PieceLen = swarmEng.PieceLength(c.Hash)
			}
			if c.FileOffset == 0 && c.FileID > 0 {
				if off, _, ok := swarmEng.FileBounds(c.Hash, c.FileID); ok {
					c.FileOffset = off
				}
			}
		}
		if streamMgr == nil {
			return nil
		}
		return streamMgr.Open(c)
	}
}
