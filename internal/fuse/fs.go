package fuse

import (
	"context"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"strata/internal/cache"
	"strata/internal/stream"
	"strata/internal/swarm"
	"strata/internal/telemetry"
	"strata/pkg/logging"
)

// Config holds configuration and dependencies for the FUSE subsystem.
type Config struct {
	SourcePath          string
	MountPath           string
	ReadAheadBudget     int64
	StateDir            string
	MetaCache           *LRUCache
	DirCache            *DirCache
	InodeMap            *InodeMap
	StreamCache         *cache.Store
	Playback            *stream.Registry
	Swarm               *swarm.Engine
	SessionManager      *stream.Manager
	Telemetry           *telemetry.Telemetry
	Logger              *logging.Logger
	StdLogger           *log.Logger // optional; if nil, taken Logger.Standard()
	SequentialTolerance int64
	SessionFactory      func(cfg stream.SessionConfig) stream.Session
	ResolveTargetFile   func(url string, size int64, path string) (string, int, error) // if nil -> ExtractHashAndIndex
	RemoveTorrent       func(fullPath string)                                          // optional, called on Unlink
}

// FS is the dependency-injected core of the FUSE subsystem.
type FS struct {
	cfg Config

	readAheadBudget atomic.Int64

	activeHandles sync.Map // *FileHandle -> struct{}{}

	shortReadCount    atomic.Int64
	shortReadRepaired atomic.Int64
	shortReadFailed   atomic.Int64

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWg     sync.WaitGroup
	bgMu     sync.Mutex
	bgClosed bool

	logger    *logging.Logger
	stdLogger *log.Logger
	closeOnce sync.Once
}

// New creates and initializes a new FS instance.
func New(cfg Config) *FS {
	bgCtx, bgCancel := context.WithCancel(context.Background())

	logger := cfg.Logger
	if logger == nil {
		logger = logging.New("FUSE")
	}

	stdLogger := cfg.StdLogger
	if stdLogger == nil {
		stdLogger = logger.Standard()
	}

	fs := &FS{
		cfg:       cfg,
		bgCtx:     bgCtx,
		bgCancel:  bgCancel,
		logger:    logger,
		stdLogger: stdLogger,
	}
	fs.readAheadBudget.Store(cfg.ReadAheadBudget)
	return fs
}

func (f *FS) startBg() bool {
	if f == nil {
		return false
	}
	f.bgMu.Lock()
	defer f.bgMu.Unlock()
	if f.bgClosed {
		return false
	}
	f.bgWg.Add(1)
	return true
}

// SetReadAheadBudget updates the L1 read-ahead budget used for newly opened sessions.
func (f *FS) SetReadAheadBudget(budget int64) {
	if f == nil || budget <= 0 {
		return
	}
	f.readAheadBudget.Store(budget)
}

// ReadAheadBudget returns the current L1 read-ahead budget in bytes.
func (f *FS) ReadAheadBudget() int64 {
	if f == nil {
		return 0
	}
	return f.readAheadBudget.Load()
}

// Config returns the configuration used to create the FS.
func (f *FS) Config() Config {
	return f.cfg
}

// NewRoot constructs a new FUSE root node.
func (f *FS) NewRoot() *Root {
	return &Root{
		fsys:       f,
		sourcePath: f.cfg.SourcePath,
	}
}

// NewFileNode creates a new FileNode bound to this FS.
func (f *FS) NewFileNode(meta *Metadata, wake func(context.Context, string, int) error) *FileNode {
	return &FileNode{
		fsys:  f,
		vMeta: meta,
		wake:  wake,
	}
}

// Close cancels background operations and waits for background workers to terminate.
func (f *FS) Close() {
	f.closeOnce.Do(func() {
		f.bgMu.Lock()
		f.bgClosed = true
		f.bgMu.Unlock()
		f.bgCancel()
		f.bgWg.Wait()
	})
}

// ResolveTargetFile resolves target file using config resolver or extracts from URL.
func (f *FS) ResolveTargetFile(url string, size int64, path string) (string, int, error) {
	if f.cfg.ResolveTargetFile != nil {
		return f.cfg.ResolveTargetFile(url, size, path)
	}
	hash, idx := ExtractHashAndIndex(url)
	return hash, idx, nil
}

// ShortReadStats returns metrics for short-read detection and repair.
func (f *FS) ShortReadStats() (count, repaired, failed int64) {
	return f.shortReadCount.Load(), f.shortReadRepaired.Load(), f.shortReadFailed.Load()
}

// RangeHandles iterates over all active file handles.
func (f *FS) RangeHandles(fn func(h *FileHandle) bool) {
	f.activeHandles.Range(func(key, _ any) bool {
		if h, ok := key.(*FileHandle); ok && h != nil {
			return fn(h)
		}
		return true
	})
}

// ActiveHandleInfos returns a snapshot of open FUSE handles for webhook matching.
func (f *FS) ActiveHandleInfos() []stream.ActiveHandleInfo {
	var out []stream.ActiveHandleInfo
	f.RangeHandles(func(h *FileHandle) bool {
		hash, fileID := h.hashSnapshot()
		out = append(out, stream.ActiveHandleInfo{
			Path:   h.Path,
			Hash:   hash,
			Size:   h.Size,
			FileID: fileID,
			ImdbID: h.ImdbID,
		})
		return true
	})
	return out
}

// HandleStats counts active handles and those in active use within idleWindow.
func (f *FS) HandleStats(idleWindow time.Duration) (live, inUse int) {
	return f.HandleStatsAt(time.Now(), idleWindow)
}

// HandleStatsAt counts active handles and those in active use within idleWindow as of now.
func (f *FS) HandleStatsAt(now time.Time, idleWindow time.Duration) (live, inUse int) {
	f.RangeHandles(func(h *FileHandle) bool {
		live++
		isConfirmedPause := false
		hash, _ := h.hashSnapshot()
		if f.cfg.Playback != nil {
			if ps, ok := f.cfg.Playback.Get(h.Path); ok {
				isConfirmedPause = ps.IsConfirmedPaused()
			} else if hash != "" {
				if ps := f.cfg.Playback.FindByHash(hash); ps != nil {
					isConfirmedPause = ps.IsConfirmedPaused()
				}
			}
		}
		if isConfirmedPause || now.Sub(h.LastActivity()) <= idleWindow {
			inUse++
		}
		return true
	})
	return live, inUse
}

// IsPathOpen checks if any active handle is reading the given path.
func (f *FS) IsPathOpen(path string) bool {
	open := false
	f.RangeHandles(func(h *FileHandle) bool {
		if h.Path == path {
			open = true
			return false
		}
		return true
	})
	return open
}

// ForceClose terminates active handles for a virtual file path.
func (f *FS) ForceClose(path string) {
	f.RangeHandles(func(h *FileHandle) bool {
		if h.Path == path {
			h.closeHandle(false)
		}
		return true
	})
}

// EnsurePumpForPath activates lazy pumps on any open handles matching path.
func (f *FS) EnsurePumpForPath(path string) {
	f.RangeHandles(func(h *FileHandle) bool {
		if h.Path == path {
			h.activateStream()
		}
		return true
	})
}

func isVideoStubPath(fullPath string) bool {
	return strings.EqualFold(filepath.Ext(fullPath), ".mkv")
}

// GetOrReadMeta retrieves metadata from cache or parses from disk.
func (f *FS) GetOrReadMeta(fullPath string) (*Metadata, error) {
	if f.cfg.MetaCache != nil {
		if val, ok := f.cfg.MetaCache.Get(fullPath); ok {
			return val, nil
		}
	}

	fileMeta, err := ReadMetadataFromFile(fullPath)
	if err != nil {
		return nil, err
	}

	m := &Metadata{
		URL:                 fileMeta.URL,
		Magnet:              fileMeta.Magnet,
		Size:                fileMeta.Size,
		Mtime:               fileMeta.Mtime,
		Path:                fileMeta.Path,
		ImdbID:              fileMeta.ImdbID,
		ExternalID:          fileMeta.ExternalID,
		ExternalIDNamespace: fileMeta.ExternalIDNamespace,
	}

	if f.cfg.MetaCache != nil {
		f.cfg.MetaCache.Put(fullPath, m, ApproximateMetadataSize(m))
	}
	if f.cfg.InodeMap != nil {
		hash, idx := ExtractHashAndIndex(m.URL)
		f.cfg.InodeMap.AddFile(fullPath, hash, idx)
	}

	return m, nil
}

// AddMetaToInodeMap registers a virtual file's inode into InodeMap.
func (f *FS) AddMetaToInodeMap(fullPath string, meta *Metadata) uint64 {
	if f.cfg.InodeMap == nil {
		return 0
	}
	hash, idx := ExtractHashAndIndex(meta.URL)
	if hash == "" {
		return 0
	}
	return f.cfg.InodeMap.AddFile(fullPath, hash, idx)
}

// GetFileInodeFromMap returns the file inode from InodeMap or hash fallback.
func (f *FS) GetFileInodeFromMap(path string) uint64 {
	if f.cfg.InodeMap != nil {
		if ino := f.cfg.InodeMap.GetFileInode(path); ino != 0 {
			return ino
		}
		if ino := f.cfg.InodeMap.GetFileInodeByName(filepath.Base(path)); ino != 0 {
			return ino
		}
	}
	return HashPathToInode(path)
}

// GetDirInodeFromMap returns the dir inode from InodeMap or hash fallback.
func (f *FS) GetDirInodeFromMap(path string) uint64 {
	if f.cfg.InodeMap != nil {
		if ino := f.cfg.InodeMap.GetDirInode(path); ino != 0 {
			return ino
		}
	}
	return HashPathToInode(path)
}
