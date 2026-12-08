package io

import (
	"context"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v3/fuse"

	"go.gmountie.dev/gmountie/pkg/server/vfs"
)

// Single-attribute shorthands over vfs.FileSystem.SetAttr for tests.

func fsChmod(fs vfs.FileSystem, ctx context.Context, name string, mode uint32, caller *fuse.Caller) syscall.Errno {
	_, st := fs.SetAttr(ctx, name, &vfs.SetAttrIn{Valid: fuse.FATTR_MODE, Mode: mode}, caller)
	return st
}

func fsChown(fs vfs.FileSystem, ctx context.Context, name string, uid, gid uint32, caller *fuse.Caller) syscall.Errno {
	_, st := fs.SetAttr(ctx, name, &vfs.SetAttrIn{Valid: fuse.FATTR_UID | fuse.FATTR_GID, Uid: uid, Gid: gid}, caller)
	return st
}

func fsUtimens(fs vfs.FileSystem, ctx context.Context, name string, atime, mtime *time.Time, caller *fuse.Caller) syscall.Errno {
	_, st := fs.SetAttr(ctx, name, &vfs.SetAttrIn{Valid: fuse.FATTR_ATIME | fuse.FATTR_MTIME, Atime: atime, Mtime: mtime}, caller)
	return st
}

func fsTruncate(fs vfs.FileSystem, ctx context.Context, name string, size uint64, caller *fuse.Caller) syscall.Errno {
	_, st := fs.SetAttr(ctx, name, &vfs.SetAttrIn{Valid: fuse.FATTR_SIZE, Size: size}, caller)
	return st
}

// listDir collects a ReadDir listing without attributes.
func listDir(fs vfs.FileSystem, ctx context.Context, name string, caller *fuse.Caller) ([]fuse.DirEntry, syscall.Errno) {
	var out []fuse.DirEntry
	st, _ := fs.ReadDir(ctx, name, vfs.ReadDirOptions{}, caller, func(b []vfs.DirEntryPlus) error {
		for _, e := range b {
			out = append(out, e.Entry)
		}
		return nil
	})
	if st != fuse.OK {
		return nil, st
	}
	return out, st
}

// listDirPlus collects a ReadDir listing with attributes (and, with
// withXattr, xattr names).
func listDirPlus(fs vfs.FileSystem, ctx context.Context, name string, withXattr bool, caller *fuse.Caller) ([]vfs.DirEntryPlus, syscall.Errno) {
	out := []vfs.DirEntryPlus{}
	st, _ := fs.ReadDir(ctx, name, vfs.ReadDirOptions{Plus: true, Xattr: withXattr}, caller, func(b []vfs.DirEntryPlus) error {
		out = append(out, b...)
		return nil
	})
	if st != fuse.OK {
		return nil, st
	}
	return out, st
}

// fileSet applies one attribute change to an open file.
func fileSet(f vfs.File, in *vfs.SetAttrIn) syscall.Errno {
	_, st := f.SetAttr(in)
	return st
}
