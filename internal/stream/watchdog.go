package stream

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"strata/internal/metadb"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

// CleanupDeps specifies external components and callbacks needed for cleanup.
// No types from internal/fuse are imported.
type CleanupDeps struct {
	CleanupCaches       func()
	PruneInodes         func(validFiles map[string]bool)
	PhysicalSourcePath  string
	Registry            *Registry
	StateDB             *metadb.DB
	GetActivePaths      func() map[string]bool
	EvictCachePath      func(path string)
	DrainCachePool      func() int
	TerminatePump       func(path string) bool
	DropTorrentPriority func(hash string)
	Swarm               *swarm.Engine
	Logger              *logging.Logger
}

// CleanupManager provides periodic cleanup of memory structures and persisted state.
type CleanupManager struct {
	deps CleanupDeps

	cleanupInterval time.Duration

	deletedHashesTotal atomic.Int64
	offsetsTotal       atomic.Int64
	activitiesTotal    atomic.Int64

	mu      sync.Mutex
	started bool
	stopped bool
	stopCh  chan struct{}
	wg      sync.WaitGroup
	logger  *logging.Logger
}

// NewCleanupManager creates a new CleanupManager.
func NewCleanupManager(deps CleanupDeps) *CleanupManager {
	l := deps.Logger
	if l == nil {
		l = logging.New("Cleanup")
	}
	return &CleanupManager{
		deps:            deps,
		cleanupInterval: 5 * time.Minute,
		stopCh:          make(chan struct{}),
		logger:          l,
	}
}

// Start begins the periodic cleanup loop.
func (cm *CleanupManager) Start() {
	cm.mu.Lock()
	if cm.started || cm.stopped {
		cm.mu.Unlock()
		return
	}
	cm.started = true
	cm.mu.Unlock()

	cm.wg.Add(1)
	go cm.cleanupLoop()
	if cm.logger != nil {
		cm.logger.Printf("Cleanup manager started (interval: %v)", cm.cleanupInterval)
	}
}

// Stop terminates the cleanup loop and waits for it to exit cleanly.
func (cm *CleanupManager) Stop() {
	cm.mu.Lock()
	if cm.stopped {
		cm.mu.Unlock()
		return
	}
	cm.stopped = true
	close(cm.stopCh)
	cm.mu.Unlock()
	cm.wg.Wait()
}

// CleanupStats aggregates cleanup counters.
type CleanupStats struct {
	DeletedHashesTotal int
	OffsetsTotal       int
	ActivitiesTotal    int
}

// Stats returns aggregate stats for monitoring.
func (cm *CleanupManager) Stats() CleanupStats {
	return CleanupStats{
		DeletedHashesTotal: int(cm.deletedHashesTotal.Load()),
		OffsetsTotal:       int(cm.offsetsTotal.Load()),
		ActivitiesTotal:    int(cm.activitiesTotal.Load()),
	}
}

func (cm *CleanupManager) cleanupLoop() {
	defer cm.wg.Done()
	ticker := time.NewTicker(cm.cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			cm.mu.Lock()
			isStopped := cm.stopped
			cm.mu.Unlock()
			if isStopped {
				return
			}
			cm.runCleanup()
		case <-cm.stopCh:
			return
		}
	}
}

func (cm *CleanupManager) runCleanup() {
	now := time.Now()

	if cm.deps.CleanupCaches != nil {
		cm.deps.CleanupCaches()
	}

	if cm.deps.Swarm != nil {
		if n := cm.deps.Swarm.CleanupHashes(); n > 0 {
			cm.deletedHashesTotal.Add(int64(n))
		}
	}

	if cm.deps.PruneInodes != nil {
		validFiles := make(map[string]bool)
		if cm.deps.PhysicalSourcePath != "" {
			_ = filepath.WalkDir(cm.deps.PhysicalSourcePath, func(path string, d os.DirEntry, err error) error {
				if err == nil {
					validFiles[path] = true
				}
				return nil
			})
		}
		var torrents []*swarm.Torrent
		if cm.deps.Swarm != nil {
			torrents = cm.deps.Swarm.ListActiveTorrents()
		}
		for _, t := range torrents {
			if t == nil {
				continue
			}
			for _, f := range t.Files() {
				if f != nil {
					virtPath := filepath.Join(cm.deps.PhysicalSourcePath, f.Path())
					validFiles[virtPath] = true
				}
			}
		}
		if len(validFiles) > 0 {
			cm.deps.PruneInodes(validFiles)
		}
	}

	activePaths := make(map[string]bool)
	if cm.deps.GetActivePaths != nil {
		activePaths = cm.deps.GetActivePaths()
	}

	if cm.deps.Registry != nil {
		type staleItem struct {
			path string
			hash string
		}
		var toPrune []staleItem
		var toPruneStaleOpened []string

		for _, entry := range cm.deps.Registry.SnapshotEntries() {
			if entry.State == nil {
				continue
			}
			path := entry.Path
			ps := entry.State
			if cm.deps.StateDB != nil {
				cm.deps.Registry.SaveStateToDB(cm.deps.StateDB, ps)
			}
			if !activePaths[path] {
				lastActivity := ps.LastSignOfLife()
				if now.Sub(lastActivity) > 15*time.Minute {
					toPrune = append(toPrune, staleItem{path: path, hash: ps.GetHash()})
				}
			} else if now.Sub(ps.LastSignOfLife()) > 24*time.Hour {
				toPruneStaleOpened = append(toPruneStaleOpened, path)
			}
		}

		for _, item := range toPrune {
			if cm.deps.TerminatePump != nil {
				cm.deps.TerminatePump(item.path)
			}
			if cm.deps.DropTorrentPriority != nil && item.hash != "" {
				cm.deps.DropTorrentPriority(item.hash)
			}
			cm.deps.Registry.Delete(item.path)
			cm.activitiesTotal.Add(1)
			if cm.deps.StateDB != nil {
				_ = cm.deps.StateDB.DeletePlaybackState(item.path)
			}
			if cm.deps.EvictCachePath != nil {
				cm.deps.EvictCachePath(item.path)
			}
		}

		for _, path := range toPruneStaleOpened {
			cm.deps.Registry.Delete(path)
			cm.activitiesTotal.Add(1)
			if cm.deps.StateDB != nil {
				_ = cm.deps.StateDB.DeletePlaybackState(path)
			}
		}
	}

	if cm.deps.StateDB != nil {
		if n, err := cm.deps.StateDB.CleanupPlaybackStates(4 * time.Hour); err == nil && n > 0 {
			cm.offsetsTotal.Add(int64(n))
			if cm.logger != nil {
				cm.logger.Printf("Cleaned up %d stale playback states from DB", n)
			}
		}
	}

	if cm.deps.Registry != nil && !cm.deps.Registry.HasActivePlayback() {
		if cm.deps.DrainCachePool != nil {
			if drained := cm.deps.DrainCachePool(); drained > 0 {
				runtime.GC()
				debug.FreeOSMemory()
				if cm.logger != nil {
					cm.logger.Printf("[Cleanup] Reclaimed %d idle buffers from pool, released memory to OS", drained)
				}
			}
		}
	}
}

// HandleCounts is what the watchdog knows about open FUSE handles after a check.
type HandleCounts struct {
	Live       int
	InUse      int
	Paused     int
	IdleWindow time.Duration
}

// Leaked returns the number of handles open beyond the in-use baseline.
func (c HandleCounts) Leaked() int {
	baseline := c.InUse
	if c.Live > c.InUse && c.Paused > 0 {
		baseline += c.Paused
	}
	if n := c.Live - baseline; n > 0 {
		return n
	}
	return 0
}

// RunHandleGC periodically checks FUSE handles synchronously until ctx is canceled.
func RunHandleGC(ctx context.Context, interval time.Duration, checkHandles func() HandleCounts, logger *logging.Logger) {
	if checkHandles == nil {
		return
	}
	if interval <= 0 {
		interval = 30 * time.Second
	}
	if logger == nil {
		logger = logging.New("HandleGC")
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var lastCounts HandleCounts
	var hasLast bool

	for {
		select {
		case <-ticker.C:
			counts := checkHandles()
			leaked := counts.Leaked()
			if leaked > 0 {
				if !hasLast || counts.Live != lastCounts.Live || counts.InUse != lastCounts.InUse || counts.Paused != lastCounts.Paused {
					logger.Printf("[HandleGC] %d handle(s) open but idle for more than %s (live=%d, in use=%d)",
						leaked, counts.IdleWindow, counts.Live, counts.InUse)
				}
			}
			lastCounts = counts
			hasLast = true
		case <-ctx.Done():
			return
		}
	}
}
