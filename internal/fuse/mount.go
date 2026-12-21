package fuse

import (
	"os/exec"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// MountOptions contains configuration settings for FUSE mount.
type MountOptions struct {
	MaxInflightMB int
	Concurrency   int
	UID           uint32
	GID           uint32
	AttrTimeout   time.Duration
	EntryTimeout  time.Duration
}

// Mount mounts the Root at the specified mount point.
func Mount(mountPoint string, rootNode *Root, opts MountOptions) (*fuse.Server, error) {
	attrTimeout := opts.AttrTimeout
	if attrTimeout == 0 {
		attrTimeout = 30 * time.Second
	}
	entryTimeout := opts.EntryTimeout
	if entryTimeout == 0 {
		entryTimeout = 30 * time.Second
	}
	negativeTimeout := time.Duration(0)

	maxInflight := opts.MaxInflightMB * 1024 * 1024
	if maxInflight <= 0 {
		maxInflight = 64 * 1024 * 1024
	}

	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = 32
	}

	return fs.Mount(mountPoint, rootNode, &fs.Options{
		AttrTimeout:     &attrTimeout,
		EntryTimeout:    &entryTimeout,
		NegativeTimeout: &negativeTimeout,
		MountOptions: fuse.MountOptions{
			MaxInflightRequestBytes:  maxInflight,
			AllowOther:               true,
			MaxBackground:            concurrency,
			MaxWrite:                 4 * 1024 * 1024,
			MaxReadAhead:             0,
			RememberInodes:           true,
			ExplicitDataCacheControl: true,
			SyncRead:                 false,
			FsName:                   "strata",
		},
		UID: opts.UID,
		GID: opts.GID,
	})
}

// Unmount attempts to unmount a FUSE mount point.
func Unmount(mountPoint string) error {
	cmd := exec.Command("fusermount3", "-u", "-z", mountPoint)
	if err := cmd.Run(); err != nil {
		cmd = exec.Command("fusermount", "-u", "-z", mountPoint)
		return cmd.Run()
	}
	return nil
}
