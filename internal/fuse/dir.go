package fuse

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// DirNode represents a directory in the virtual filesystem.
type DirNode struct {
	fs.Inode
	fsys         *FS
	physicalPath string
}

var _ fs.NodeReaddirer = (*DirNode)(nil)
var _ fs.NodeLookuper = (*DirNode)(nil)
var _ fs.NodeGetattrer = (*DirNode)(nil)
var _ fs.NodeUnlinker = (*DirNode)(nil)

func (d *DirNode) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	var gen uint64
	if d.fsys.cfg.DirCache != nil {
		if entries, found := d.fsys.cfg.DirCache.Get(d.physicalPath); found {
			return &nfsDirStream{entries: entries}, 0
		}
		gen = d.fsys.cfg.DirCache.Generation(d.physicalPath)
	}

	entries, err := os.ReadDir(d.physicalPath)
	if err != nil {
		return nil, ToErrno(err)
	}

	result := make([]fuse.DirEntry, 0, len(entries))
	for i, e := range entries {
		fullPath := filepath.Join(d.physicalPath, e.Name())
		if e.IsDir() {
			ino := d.fsys.GetDirInodeFromMap(fullPath)
			result = append(result, fuse.DirEntry{
				Name: e.Name(),
				Mode: syscall.S_IFDIR,
				Ino:  ino,
				Off:  uint64(i + 1),
			})
		} else if isVideoStubPath(fullPath) {
			ino := d.fsys.GetFileInodeFromMap(fullPath)
			result = append(result, fuse.DirEntry{
				Name: e.Name(),
				Mode: syscall.S_IFREG,
				Ino:  ino,
				Off:  uint64(i + 1),
			})
		}
	}

	if d.fsys.cfg.DirCache != nil {
		d.fsys.cfg.DirCache.PutIfGeneration(d.physicalPath, result, gen)
	}

	return &nfsDirStream{entries: result}, 0
}

func (d *DirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	fullPath := filepath.Join(d.physicalPath, name)

	if isVideoStubPath(fullPath) {
		meta, err := d.fsys.GetOrReadMeta(fullPath)
		if err == nil {
			d.fsys.AddMetaToInodeMap(fullPath, meta)
			ino := d.fsys.GetFileInodeFromMap(fullPath)
			node := d.fsys.NewFileNode(meta, nil)
			stable := fs.StableAttr{
				Mode: syscall.S_IFREG,
				Ino:  ino,
				Gen:  1,
			}
			child := d.NewInode(ctx, node, stable)
			FillAttrFromMetadata(meta, &out.Attr)
			out.Ino = ino
			return child, 0
		}
	}

	st := syscall.Stat_t{}
	if err := syscall.Stat(fullPath, &st); err != nil {
		return nil, syscall.ENOENT
	}

	if (st.Mode & syscall.S_IFMT) == syscall.S_IFDIR {
		node := &DirNode{fsys: d.fsys, physicalPath: fullPath}
		dirIno := d.fsys.GetDirInodeFromMap(fullPath)
		stable := fs.StableAttr{
			Mode: syscall.S_IFDIR,
			Ino:  dirIno,
			Gen:  1,
		}
		child := d.NewInode(ctx, node, stable)
		FillAttrFromStat(&st, &out.Attr)
		out.Ino = dirIno
		return child, 0
	}

	return nil, syscall.ENOENT
}

func (d *DirNode) Getattr(ctx context.Context, f fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	st := syscall.Stat_t{}
	if err := syscall.Stat(d.physicalPath, &st); err != nil {
		return ToErrno(err)
	}

	FillAttrFromStat(&st, &out.Attr)
	out.Ino = d.fsys.GetDirInodeFromMap(d.physicalPath)
	out.Mode = syscall.S_IFDIR | 0755
	out.Size = 4096
	return 0
}

func (d *DirNode) Unlink(ctx context.Context, name string) syscall.Errno {
	if !strings.HasSuffix(name, ".mkv") {
		return syscall.EPERM
	}

	fullPath := filepath.Join(d.physicalPath, name)

	// Close open handles for this path
	d.fsys.ForceClose(fullPath)

	if d.fsys.cfg.RemoveTorrent != nil {
		d.fsys.cfg.RemoveTorrent(fullPath)
	}

	if err := os.Remove(fullPath); err != nil {
		return ToErrno(err)
	}

	if d.fsys.cfg.DirCache != nil {
		d.fsys.cfg.DirCache.Delete(d.physicalPath)
	}
	if d.fsys.cfg.MetaCache != nil {
		d.fsys.cfg.MetaCache.Delete(fullPath)
	}

	return 0
}

// FillAttrFromStat populates FUSE attributes from a filesystem stat structure.
func FillAttrFromStat(st *syscall.Stat_t, out *fuse.Attr) {
	out.Ino = st.Ino
	out.Nlink = uint32(st.Nlink)
	out.Mode = uint32(st.Mode)
	out.Uid = st.Uid
	out.Gid = st.Gid
	out.Rdev = uint32(st.Rdev)
	out.Blksize = 1024 * 1024
	out.Blocks = uint64(st.Blocks)
	out.Size = uint64(st.Size)
}

// nfsDirStream implements fs.DirStream for NFS/Samba compatibility.
type nfsDirStream struct {
	entries []fuse.DirEntry
	index   int
}

var _ fs.DirStream = (*nfsDirStream)(nil)

func (s *nfsDirStream) HasNext() bool {
	return s.index < len(s.entries)
}

func (s *nfsDirStream) Next() (fuse.DirEntry, syscall.Errno) {
	e := s.entries[s.index]
	s.index++
	return e, 0
}

func (s *nfsDirStream) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	if off == 0 {
		s.index = 0
		return 0
	}
	for i := range s.entries {
		if s.entries[i].Off == off {
			s.index = i + 1
			return 0
		}
	}
	return 0
}

func (s *nfsDirStream) Close() {}
