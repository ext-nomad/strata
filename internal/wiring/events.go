package wiring

import (
	"net/http"
	"path/filepath"

	"strata/internal/cache"
	"strata/internal/fuse"
	"strata/internal/metadb"
	"strata/internal/stream"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

// BindSessionReleaseCallback configures OnTorrentRelease on the session manager.
func BindSessionReleaseCallback(
	sessionMgr *stream.Manager,
	playbackRegistry *stream.Registry,
	stateDB *metadb.DB,
	swarmEng *swarm.Engine,
) {
	if sessionMgr == nil {
		return
	}
	sessionMgr.OnTorrentRelease = func(d stream.TorrentDecision) {
		if playbackRegistry != nil {
			if ps, ok := playbackRegistry.Get(d.Path); ok {
				if !ps.IsConfirmedPlayback() {
					ps.SetStopped(true)
					ps.SetHealthy(false)
					playbackRegistry.Delete(d.Path)
					if stateDB != nil {
						_ = stateDB.DeletePlaybackState(d.Path)
					}
				} else {
					ps.SetHealthy(false)
					playbackRegistry.SaveStateToDB(stateDB, ps)
				}
			}
		}

		if swarmEng != nil && d.Hash != "" {
			swarmEng.SetPriorityHolder(d.Hash, d.Path, false)
		}

		if !d.Drop() {
			if swarmEng != nil && d.Hash != "" {
				hasOtherConfirmed := false
				if playbackRegistry != nil {
					for _, otherPath := range sessionMgr.PathsForHashFile(d.Hash, -1) {
						if otherPath == d.Path {
							continue
						}
						if ps, ok := playbackRegistry.Get(otherPath); ok && ps.IsConfirmedPlayback() && !ps.GetStopped() {
							hasOtherConfirmed = true
							break
						}
					}
				}
				if !hasOtherConfirmed {
					if tr := swarmEng.PeekTorrent(d.Hash); tr != nil {
						tr.SetAggressiveMode(false, 0)
					}
				}
			}
			return
		}

		if swarmEng != nil {
			swarmEng.ReleaseTorrent(d.Hash, d.FileID)
		}
	}
}

// NewPlaybackWebhookHandler creates a WebhookHandler wired to update the playback registry,
// priority holders, aggressive mode, and tail disk warmup.
func NewPlaybackWebhookHandler(
	sessionMgr *stream.Manager,
	playbackRegistry *stream.Registry,
	stateDB *metadb.DB,
	swarmEng *swarm.Engine,
	warmStore *cache.WarmStore,
	fuseFS *fuse.FS,
	logger *logging.Logger,
) http.HandlerFunc {
	activatePlayback := func(path, hash string) {
		if swarmEng != nil {
			if tr := swarmEng.PeekTorrent(hash); tr != nil {
				tr.SetAggressiveMode(true, 0)
			}
			if hash != "" {
				swarmEng.SetPriorityHolder(hash, path, true)
			}
		}
		if playbackRegistry != nil {
			if ps, ok := playbackRegistry.Get(path); ok {
				playbackRegistry.SaveStateToDB(stateDB, ps)
			}
		}
		if fuseFS != nil {
			fuseFS.EnsurePumpForPath(path)
		}
		if sessionMgr != nil {
			if p := sessionMgr.Get(path); p != nil {
				p.SyncDeadlineState()
				p.Wake()
			}
			sessionMgr.ExpediteStoppedExcept(path)
		}
	}

	var getActiveHandles func() []stream.ActiveHandleInfo
	if fuseFS != nil {
		getActiveHandles = fuseFS.ActiveHandleInfos
	}

	return stream.NewWebhookHandler(playbackRegistry, stream.WebhookCallbacks{
		ActiveCandidates: func() []stream.ExactMatchEntry {
			var entries []stream.ExactMatchEntry
			if fuseFS != nil {
				fuseFS.RangeHandles(func(h *fuse.FileHandle) bool {
					hash, fileID := h.HashSnapshot()
					entries = append(entries, stream.ExactMatchEntry{
						Path: h.Path,
						State: &stream.PlaybackState{
							Path:   h.Path,
							Hash:   hash,
							Size:   h.Size,
							FileID: fileID,
							ImdbID: h.ImdbID,
						},
					})
					return true
				})
			}
			return entries
		},
		GetActiveHandles: getActiveHandles,
		OnStart:          activatePlayback,
		OnResume:         activatePlayback,
		OnPause: func(path, hash string) {
			if logger != nil {
				logger.Printf("[Playback] Webhook pause for %s (buffering up to lead limit)", filepath.Base(path))
			}
			if hash != "" && swarmEng != nil {
				swarmEng.SetPriorityHolder(hash, path, true)
			}
			if playbackRegistry != nil {
				if ps, ok := playbackRegistry.Get(path); ok {
					playbackRegistry.SaveStateToDB(stateDB, ps)
				}
			}
			if sessionMgr != nil {
				if pump := sessionMgr.Get(path); pump != nil {
					pump.SyncDeadlineState()
				}
			}
		},
		OnStop: func(path, hash string) {
			var tr *swarm.Torrent
			sharedHash := sessionMgr != nil && hash != "" && sessionMgr.HasOtherHolders(hash, path)
			if hash != "" && swarmEng != nil {
				tr = swarmEng.PeekTorrent(hash)
				swarmEng.SetPriorityHolder(hash, path, false)
				if !sharedHash && tr != nil {
					tr.SetAggressiveMode(false, 0)
				}
			}

			var fileID int
			var fileSize int64
			var psHealthy bool
			var isConfirmed bool
			if playbackRegistry != nil {
				if ps, ok := playbackRegistry.Get(path); ok {
					fileID = ps.GetFileID()
					fileSize = ps.GetSize()
					psHealthy = ps.GetStatus()
					isConfirmed = ps.IsConfirmedPlayback()
					ps.SetStopped(true)
					ps.SetHealthy(false)
					playbackRegistry.SaveStateToDB(stateDB, ps)
				}
			}

			if !sharedHash && hash != "" && swarmEng != nil {
				swarmEng.ResetTorrentShield(hash)
			}
			if sessionMgr != nil {
				if pump := sessionMgr.Get(path); pump != nil {
					pump.Park()
				}
			}

			needsTail := warmStore != nil && hash != "" && !warmStore.TailReady(hash, fileID)
			if needsTail && tr != nil && tr.Underlying() != nil && psHealthy {
				warmStore.EnsureTail(hash, fileID, fileSize)
			}

			if !isConfirmed {
				if sessionMgr != nil {
					pump := sessionMgr.Get(path)
					if pump == nil || pump.RefCount() <= 0 {
						sessionMgr.ExpediteGrace(path)
					}
				}
			}
		},
	})
}
