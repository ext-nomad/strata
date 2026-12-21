package fuse

import (
	"context"
	"os"
	"path/filepath"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// Root represents the root FUSE node.
type Root struct {
	fs.Inode
	fsys       *FS
	sourcePath string
}

var _ fs.InodeEmbedder = (*Root)(nil)
var _ fs.NodeLookuper = (*Root)(nil)
var _ fs.NodeReaddirer = (*Root)(nil)
var _ fs.NodeGetattrer = (*Root)(nil)
var _ fs.NodeStatfser = (*Root)(nil)

// Getattr returns attributes for the root mount directory.
func (r *Root) Getattr(ctx context.Context, f fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	st := syscall.Stat_t{}
	if err := syscall.Stat(r.sourcePath, &st); err != nil {
		return ToErrno(err)
	}

	FillAttrFromStat(&st, &out.Attr)
	out.Ino = InodeRoot
	out.Mode = syscall.S_IFDIR | 0755
	out.Size = 4096

	return 0
}

// Lookup finds a child directory within the root.
func (r *Root) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	fullPath := filepath.Join(r.sourcePath, name)

	st := syscall.Stat_t{}
	if err := syscall.Stat(fullPath, &st); err != nil {
		return nil, syscall.ENOENT
	}

	if (st.Mode & syscall.S_IFMT) == syscall.S_IFDIR {
		node := &DirNode{fsys: r.fsys, physicalPath: fullPath}
		dirIno := r.fsys.GetDirInodeFromMap(fullPath)
		stable := fs.StableAttr{
			Mode: syscall.S_IFDIR,
			Ino:  dirIno,
			Gen:  1,
		}
		child := r.NewInode(ctx, node, stable)
		FillAttrFromStat(&st, &out.Attr)
		out.Ino = dirIno
		return child, 0
	}

	return nil, syscall.ENOENT
}

// Readdir lists the top-level sections in the root directory.
func (r *Root) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	var gen uint64
	if r.fsys.cfg.DirCache != nil {
		if entries, found := r.fsys.cfg.DirCache.Get(r.sourcePath); found {
			return &nfsDirStream{entries: entries}, 0
		}
		gen = r.fsys.cfg.DirCache.Generation(r.sourcePath)
	}

	entries, err := os.ReadDir(r.sourcePath)
	if err != nil {
		return nil, ToErrno(err)
	}

	result := make([]fuse.DirEntry, 0, len(entries))
	for i, e := range entries {
		mode := uint32(syscall.S_IFREG)
		var ino uint64
		fullPath := filepath.Join(r.sourcePath, e.Name())
		if e.IsDir() {
			mode = syscall.S_IFDIR
			ino = r.fsys.GetDirInodeFromMap(fullPath)
		} else {
			ino = r.fsys.GetFileInodeFromMap(fullPath)
		}

		result = append(result, fuse.DirEntry{
			Name: e.Name(),
			Mode: mode,
			Ino:  ino,
			Off:  uint64(i + 1),
		})
	}

	if r.fsys.cfg.DirCache != nil {
		r.fsys.cfg.DirCache.PutIfGeneration(r.sourcePath, result, gen)
	}

	return &nfsDirStream{entries: result}, 0
}

// Statfs returns synthetic filesystem statistics.
func (r *Root) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	out.Bsize = 4096
	out.Blocks = 250 * 1024 * 1024
	out.Bfree = 125 * 1024 * 1024
	out.Bavail = 125 * 1024 * 1024

	totalFiles := uint64(1000)
	if r.fsys.cfg.MetaCache != nil {
		if n := r.fsys.cfg.MetaCache.Len(); n > 0 {
			totalFiles = uint64(n)
		}
	}
	out.Files = totalFiles
	out.Ffree = 5000
	out.NameLen = 255
	return 0
}
