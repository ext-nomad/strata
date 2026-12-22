package main

import (
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"time"

	"strata/internal/cache"
	"strata/internal/catalog/syncer/scheduler"
	"strata/internal/config"
	"strata/internal/fuse"
	"strata/internal/policy"
	"strata/internal/stream"
	"strata/internal/swarm"
)

// applyPumpConcurrencyConfig wires the number of pumps that may run concurrently.
func applyPumpConcurrencyConfig(cfg *config.Config, mgr *stream.Manager) {
	if cfg == nil || mgr == nil {
		return
	}
	mgr.SetConcurrency(cfg.Cache.PumpConcurrency)
}

// applyRewindProtectionConfig wires the rewind protection window of the L1.
func applyRewindProtectionConfig(cfg *config.Config, c *cache.Store) {
	if cfg == nil || c == nil {
		return
	}
	c.SetRewindProtectionPct(cfg.Cache.RewindProtectionPct)
}

func applyUSMAProfile(cfg *config.Config, swarmEng *swarm.Engine, streamMgr *stream.Manager) {
	if cfg == nil {
		return
	}
	p := policy.CalculateMemoryProfile(cfg.Cache.StreamingRAMBudgetMB, cfg.Cache.RewindProtectionPct)
	torrCacheBytes := p.SwarmBudgetMB * 1024 * 1024
	if swarmEng != nil {
		swarmEng.SetCacheSize(torrCacheBytes)
	}

	rewindGuardBytes := p.RewindGuardMB * 1024 * 1024
	forwardLeadBytes := p.SwarmReserveMB * 1024 * 1024
	if swarmEng != nil {
		swarmEng.SetUSMAParams(rewindGuardBytes, forwardLeadBytes)
	}

	if streamMgr != nil {
		streamMgr.SetTailProbeConfig(policy.TailProbeConfig{
			Pct:   cfg.Cache.TailProbeZonePct,
			MinMB: cfg.Cache.TailProbeZoneMinMB,
			MaxMB: cfg.Cache.TailProbeZoneMaxMB,
		})
	}

	// Set soft memory limit for Go GC pacer if not explicitly set via GOMEMLIMIT.
	// Provide ample headroom above active FUSE L1 (data + 256MB buffer pool), Swarm L2,
	// and base runtime structs to prevent GC pacer thrashing (mark assist) that causes 30-35% CPU spikes.
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(p.GOMEMLIMIT())
	}

	logger.Printf("[USMA] Total: %dMB -> FUSE L1: %dMB (rewind: %dMB, lead: %dMB), Swarm L2: %dMB (swarm: %dMB)",
		p.TotalBudgetMB, p.FuseBudgetMB, p.RewindGuardMB, p.PumpLeadLimitMB, p.SwarmBudgetMB, p.SwarmReserveMB)
	if swarmEng != nil {
		if ok, msg := policy.CheckCacheCoupling(cfg.ReadAheadBudget, swarmEng.CacheSize()); !ok && msg != "" {
			logger.Printf("[USMA] %s", msg)
		}
	}
}

// toSchedulerConfig converts config.SchedulerConfig to scheduler.SchedulerConfig.
func toSchedulerConfig(sc config.SchedulerConfig) scheduler.SchedulerConfig {
	return scheduler.SchedulerConfig{
		Enabled: sc.Enabled,
		MoviesSync: scheduler.DailyJobConfig{
			Enabled:    sc.MoviesSync.Enabled,
			DaysOfWeek: sc.MoviesSync.DaysOfWeek,
			Hour:       sc.MoviesSync.Hour,
			Minute:     sc.MoviesSync.Minute,
		},
		TVSync: scheduler.DailyJobConfig{
			Enabled:    sc.TVSync.Enabled,
			DaysOfWeek: sc.TVSync.DaysOfWeek,
			Hour:       sc.TVSync.Hour,
			Minute:     sc.TVSync.Minute,
		},
		WatchlistSync: scheduler.WatchlistSyncConfig{
			Enabled:       sc.WatchlistSync.Enabled,
			IntervalHours: sc.WatchlistSync.IntervalHours,
		},
	}
}

// buildHandleGCChecker creates the HandleCounts probe callback for stream.RunHandleGC.
func buildHandleGCChecker(
	fuseFS *fuse.FS,
	playbackRegistry *stream.Registry,
) func() stream.HandleCounts {
	return func() stream.HandleCounts {
		return evalHandleGCCounts(fuseFS, playbackRegistry, time.Now())
	}
}

func evalHandleGCCounts(
	fuseFS *fuse.FS,
	playbackRegistry *stream.Registry,
	now time.Time,
) stream.HandleCounts {
	const confirmedHandleIdleWindow = 15 * time.Minute
	var live, inUse int
	if fuseFS != nil {
		live, inUse = fuseFS.HandleStatsAt(now, fuse.HandleIdleWindow)
	}
	paused := 0
	if fuseFS != nil {
		fuseFS.RangeHandles(func(h *fuse.FileHandle) bool {
			idle := now.Sub(h.LastActivity())
			if idle <= fuse.HandleIdleWindow {
				return true
			}
			var ps *stream.PlaybackState
			if playbackRegistry != nil {
				if found, ok := playbackRegistry.Get(h.Path); ok {
					ps = found
				} else if hash, _ := h.HashSnapshot(); hash != "" {
					ps = playbackRegistry.FindByHash(hash)
				}
			}
			if ps == nil || ps.IsConfirmedPaused() {
				// Confirmed-paused handles are already counted in inUse by HandleStatsAt.
				return true
			}
			recentlyResumed := false
			if resumedAt := ps.LastResumedAt(); !resumedAt.IsZero() && now.Sub(resumedAt) <= fuse.HandleIdleWindow {
				recentlyResumed = true
			}
			if ps.IsPausedState() || (ps.IsConfirmedPlayback() && (idle <= confirmedHandleIdleWindow || recentlyResumed)) {
				paused++
			}
			return true
		})
	}
	return stream.HandleCounts{
		Live:       live,
		InUse:      inUse,
		Paused:     paused,
		IdleWindow: fuse.HandleIdleWindow,
	}
}

// buildSyncPathInvalidator creates a cache/stream invalidator callback for syncer removals.
func buildSyncPathInvalidator(
	cfg *config.Config,
	fuseFS *fuse.FS,
	streamMgr *stream.Manager,
	playbackRegistry *stream.Registry,
	metaCache *fuse.LRUCache,
	dirCache *fuse.DirCache,
	streamCache *cache.Store,
) func(string) {
	return func(path string) {
		if strings.HasSuffix(path, ".mkv") {
			if fuseFS != nil {
				fuseFS.ForceClose(path)
			}
			if streamMgr != nil {
				streamMgr.ForceStop(path)
			}
			if playbackRegistry != nil {
				playbackRegistry.Delete(path)
			}
		}
		if metaCache != nil {
			metaCache.Delete(path)
		}
		if dirCache != nil {
			sourcePath := ""
			if cfg != nil {
				sourcePath = cfg.Storage.PhysicalSourcePath
			}
			if sourcePath == "" {
				dirCache.Delete(filepath.Dir(path))
			} else {
				dir := filepath.Dir(path)
				for strings.HasPrefix(dir, sourcePath) {
					dirCache.Delete(dir)
					if dir == sourcePath {
						break
					}
					next := filepath.Dir(dir)
					if next == dir {
						break
					}
					dir = next
				}
			}
		}
		if streamCache != nil && streamCache.RAM() != nil {
			streamCache.RAM().EvictPath(path)
		}
	}
}
