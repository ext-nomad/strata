package wiring

import (
	"fmt"

	"strata/internal/cache"
	"strata/internal/fuse"
	"strata/internal/stream"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

// NewPieceCorruptionHandler creates the callback invoked by swarm engine when corrupted piece data is detected.
func NewPieceCorruptionHandler(
	warmStore *cache.WarmStore,
	streamCache *cache.Store,
	fuseFS *fuse.FS,
	streamMgr *stream.Manager,
	swarmEng *swarm.Engine,
	logger *logging.Logger,
) func(hash string, pieceIndex int, pieceLen int64) {
	return func(hash string, pieceIndex int, pieceLen int64) {
		if logger != nil {
			logger.Printf("[PieceCorruption] Corruption detected for hash %s piece %d (len %d)", hash, pieceIndex, pieceLen)
		}

		var overlaps []swarm.FilePieceOverlap
		if swarmEng != nil && pieceLen > 0 {
			overlaps = swarmEng.FilesForPiece(hash, pieceIndex, pieceLen)
		}

		collectPaths := func(fileID int) []string {
			seen := make(map[string]struct{})
			var paths []string
			add := func(p string) {
				if p == "" {
					return
				}
				if _, ok := seen[p]; !ok {
					seen[p] = struct{}{}
					paths = append(paths, p)
				}
			}
			if fuseFS != nil {
				fuseFS.RangeHandles(func(h *fuse.FileHandle) bool {
					hashVal, fID := h.HashSnapshot()
					if hashVal == hash && (fileID < 0 || fID == fileID || (fID <= 0 && fileID == 1)) {
						add(h.Path)
					}
					return true
				})
			}
			if streamMgr != nil {
				for _, p := range streamMgr.PathsForHashFile(hash, fileID) {
					add(p)
				}
			}
			return paths
		}

		if len(overlaps) > 0 {
			for _, ov := range overlaps {
				if warmStore != nil {
					warmStore.InvalidateFileRange(hash, ov.FileID, ov.FileStart, ov.FileEnd, ov.FileSize)
				}
				if streamCache != nil && streamCache.RAM() != nil {
					paths := collectPaths(ov.FileID)
					if len(paths) > 0 {
						for _, p := range paths {
							streamCache.RAM().EvictPieceRange(p, ov.FileStart, ov.FileEnd)
						}
					} else {
						streamCache.RAM().BumpCorruptionGen()
					}
				}
				if streamMgr != nil {
					streamMgr.NotifyFileCorruption(hash, ov.FileID, ov.FileStart, ov.FileEnd)
				}
			}
			return
		}

		// Fallback: pieceLen <= 0, swarmEng == nil, or torrent already removed.
		if warmStore != nil {
			warmStore.InvalidatePieceRange(hash, pieceIndex, pieceLen)
		}
		if streamCache != nil && streamCache.RAM() != nil {
			paths := collectPaths(-1)
			if len(paths) > 0 {
				for _, p := range paths {
					streamCache.RAM().EvictPieceRange(p, 0, -1)
				}
			} else {
				streamCache.RAM().BumpCorruptionGen()
			}
		}
		if streamMgr != nil {
			streamMgr.NotifyFileCorruption(hash, -1, 0, -1)
		}
	}
}

// NewStrictEscalationHandler creates the callback invoked when strict piece verification escalates for a torrent.
func NewStrictEscalationHandler(
	streamCache *cache.Store,
	fuseFS *fuse.FS,
	streamMgr *stream.Manager,
) func(hash string) {
	return func(hash string) {
		if streamCache != nil && streamCache.RAM() != nil {
			seen := make(map[string]struct{})
			var paths []string
			add := func(p string) {
				if p == "" {
					return
				}
				if _, ok := seen[p]; !ok {
					seen[p] = struct{}{}
					paths = append(paths, p)
				}
			}
			if fuseFS != nil {
				fuseFS.RangeHandles(func(h *fuse.FileHandle) bool {
					hashVal, _ := h.HashSnapshot()
					if hashVal == hash {
						add(h.Path)
					}
					return true
				})
			}
			if streamMgr != nil {
				for _, p := range streamMgr.PathsForHashFile(hash, -1) {
					add(p)
				}
			}
			if len(paths) > 0 {
				for _, p := range paths {
					streamCache.RAM().EvictPieceRange(p, 0, -1)
				}
			} else {
				streamCache.RAM().BumpCorruptionGen()
			}
		}
		if streamMgr != nil {
			streamMgr.NotifyPieceCorruption(hash, 0, -1)
		}
	}
}

// BindWarmStore connects warmStore and swarmEng for torrent removal cleanup and tail fetching.
func BindWarmStore(warmStore *cache.WarmStore, swarmEng *swarm.Engine) {
	if swarmEng != nil {
		swarmEng.SetRemoveTorrentHandler(func(hash string) {
			if warmStore != nil && hash != "" {
				warmStore.RemoveHash(hash)
			}
		})
	}
	if warmStore != nil {
		warmStore.SetTailFetcher(func(hash string, fileID int, off int64, buf []byte) (int, error) {
			if swarmEng == nil {
				return 0, fmt.Errorf("swarm engine unavailable")
			}
			return swarmEng.FetchBlock(hash, fileID, off, buf)
		})
	}
}
