package fuse

import (
	"context"
	"net/url"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"strata/internal/cache"
	"strata/internal/stream"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// FileNode represents a virtual MKV file node in FUSE.
type FileNode struct {
	fs.Inode
	fsys  *FS
	vMeta *Metadata
	wake  func(context.Context, string, int) error
}

var _ fs.NodeGetattrer = (*FileNode)(nil)
var _ fs.NodeOpener = (*FileNode)(nil)

// NewFileNode creates a new virtual MKV node with the given metadata and wake function.
func NewFileNode(fsys *FS, vMeta *Metadata, wake func(context.Context, string, int) error) *FileNode {
	return &FileNode{
		fsys:  fsys,
		vMeta: vMeta,
		wake:  wake,
	}
}

func (n *FileNode) Getattr(ctx context.Context, f fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	FillAttrFromMetadata(n.vMeta, &out.Attr)
	out.Ino = n.fsys.GetFileInodeFromMap(n.vMeta.Path)
	return 0
}

func (n *FileNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	hashStr, urlFileIdx := ExtractHashAndIndex(n.vMeta.URL)
	usesWarmup := isVideoStubPath(n.vMeta.Path)
	headReady := false
	tailReady := false

	var warm *cache.WarmStore
	if n.fsys.cfg.StreamCache != nil {
		warm = n.fsys.cfg.StreamCache.Warm()
	}
	if usesWarmup && warm != nil && hashStr != "" {
		headReady = warm.HeadReady(hashStr, urlFileIdx)
		tailReady = warm.TailReady(hashStr, urlFileIdx)
	}

	magnetCandidate := n.vMeta.Magnet
	if magnetCandidate == "" {
		magnetCandidate = extractMagnetCandidate(n.vMeta.URL, hashStr)
	}
	if !strings.Contains(magnetCandidate, "&dn=") && n.vMeta.Path != "" {
		base := filepath.Base(n.vMeta.Path)
		ext := filepath.Ext(base)
		name := strings.TrimSuffix(base, ext)
		if name != "" {
			sep := "&"
			if !strings.Contains(magnetCandidate, "?") {
				sep = "?"
			}
			magnetCandidate += sep + "dn=" + url.QueryEscape(name)
		}
	}

	wake := n.wake
	if wake == nil && n.fsys.cfg.Swarm != nil {
		wake = n.fsys.cfg.Swarm.Wake
	}

	tracker := n.fsys.cfg.Telemetry.Tracker()
	tracker.Register(n.vMeta.Path, n.vMeta.Size, hashStr, headReady, tailReady)

	initialFileIdx := urlFileIdx
	if initialFileIdx <= 0 {
		initialFileIdx = 1
	}

	h := &FileHandle{
		fsys:            n.fsys,
		URL:             n.vMeta.URL,
		Size:            n.vMeta.Size,
		Path:            n.vMeta.Path,
		LastOff:         -1,
		tailSeqStart:    -1,
		UsesWarmup:      usesWarmup,
		Hash:            hashStr,
		FileID:          initialFileIdx,
		ImdbID:          n.vMeta.ImdbID,
		wakeFn:          wake,
		magnetCandidate: magnetCandidate,
		urlFileIdx:      urlFileIdx,
	}
	h.lastActivityNano.Store(time.Now().UnixNano())

	var sess stream.Session
	if n.fsys.cfg.SessionFactory != nil {
		sess = n.fsys.cfg.SessionFactory(stream.SessionConfig{
			Path:        n.vMeta.Path,
			Hash:        hashStr,
			FileID:      initialFileIdx,
			Size:        n.vMeta.Size,
			UsesWarmup:  usesWarmup,
			Budget:      n.fsys.ReadAheadBudget(),
			Swarm:       n.fsys.cfg.Swarm,
			LazyPump:    true,
			EnsureWoken: h.ensureWoken,
		})
	}

	h.mu.Lock()
	h.Session = sess
	h.mu.Unlock()

	n.fsys.activeHandles.Store(h, struct{}{})

	if n.fsys.stdLogger != nil {
		n.fsys.stdLogger.Printf("Open %s: hash=%s fileID=%d (headReady=%v)", filepath.Base(n.vMeta.Path), hashStr, initialFileIdx, headReady)
	}

	if n.fsys.cfg.SessionManager != nil {
		n.fsys.cfg.SessionManager.RegisterPlayerSource(h)
	}
	if h.isConfirmedPlayback() {
		h.activateStream()
	}
	return h, fuse.FOPEN_DIRECT_IO, 0
}

// FillAttrFromMetadata populates FUSE attributes from a Metadata struct.
func FillAttrFromMetadata(meta *Metadata, out *fuse.Attr) {
	out.Size = uint64(meta.Size)
	out.Blocks = uint64((meta.Size + 511) / 512)
	out.Mode = syscall.S_IFREG | 0644
	ts := uint64(meta.Mtime.Unix())
	out.Mtime = ts
	out.Atime = ts
	out.Ctime = ts
}

func extractMagnetCandidate(rawURL, hashStr string) string {
	if u, err := url.Parse(rawURL); err == nil {
		if linkVal := u.Query().Get("link"); linkVal != "" {
			if strings.HasPrefix(linkVal, "magnet:") || strings.HasPrefix(linkVal, "http://") || strings.HasPrefix(linkVal, "https://") {
				return linkVal
			}
			if len(linkVal) == 40 {
				return "magnet:?xt=urn:btih:" + linkVal
			}
		}
	}
	if strings.Contains(rawURL, "link=") {
		idx := strings.Index(rawURL, "link=")
		sub := rawURL[idx+5:]
		if unesc, err := url.QueryUnescape(sub); err == nil && unesc != "" {
			sub = unesc
		}
		if strings.HasPrefix(sub, "magnet:") || strings.HasPrefix(sub, "http://") || strings.HasPrefix(sub, "https://") {
			return sub
		}
		if len(sub) == 40 {
			return "magnet:?xt=urn:btih:" + sub
		}
	}
	if hashStr != "" && (strings.HasPrefix(rawURL, "http://") || strings.HasPrefix(rawURL, "https://")) {
		return "magnet:?xt=urn:btih:" + hashStr
	}
	return rawURL
}
