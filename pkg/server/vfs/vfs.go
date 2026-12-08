// Package vfs is the server's file system interface: what the controllers and
// services call, and what the confined loopback and the identity-bound
// wrappers implement. It is gMountie's own, shaped after go-fuse v2's
// vfs.FileSystem and vfs.File (which go-fuse v3 removed); the server
// never mounts anything, so it needs the interface, not a FUSE bridge.
//
// Results are syscall.Errno, with fuse.OK (0) for success. Path ops take the
// request's context first and the FUSE caller the client reported (owner and
// pid; nil means none). A syscall can't be interrupted, so implementations
// honour ctx only where they wait (between batches of a streamed listing).
package vfs

import (
	"context"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v3/fuse"
)

// FileSystem is a path-addressed file system. Names are relative to the
// volume root.
type FileSystem interface {
	GetAttr(ctx context.Context, name string, caller *fuse.Caller) (*fuse.Attr, syscall.Errno)

	Chmod(ctx context.Context, name string, mode uint32, caller *fuse.Caller) syscall.Errno
	Chown(ctx context.Context, name string, uid, gid uint32, caller *fuse.Caller) syscall.Errno
	Utimens(ctx context.Context, name string, atime, mtime *time.Time, caller *fuse.Caller) syscall.Errno
	Truncate(ctx context.Context, name string, size uint64, caller *fuse.Caller) syscall.Errno
	Access(ctx context.Context, name string, mode uint32, caller *fuse.Caller) syscall.Errno

	Link(ctx context.Context, oldName, newName string, caller *fuse.Caller) syscall.Errno
	Mkdir(ctx context.Context, name string, mode uint32, caller *fuse.Caller) syscall.Errno
	Mknod(ctx context.Context, name string, mode, dev uint32, caller *fuse.Caller) syscall.Errno
	Rename(ctx context.Context, oldName, newName string, caller *fuse.Caller) syscall.Errno
	Rmdir(ctx context.Context, name string, caller *fuse.Caller) syscall.Errno
	Unlink(ctx context.Context, name string, caller *fuse.Caller) syscall.Errno

	GetXAttr(ctx context.Context, name, attr string, caller *fuse.Caller) ([]byte, syscall.Errno)
	ListXAttr(ctx context.Context, name string, caller *fuse.Caller) ([]string, syscall.Errno)
	RemoveXAttr(ctx context.Context, name, attr string, caller *fuse.Caller) syscall.Errno
	SetXAttr(ctx context.Context, name, attr string, data []byte, flags int, caller *fuse.Caller) syscall.Errno

	Open(ctx context.Context, name string, flags uint32, caller *fuse.Caller) (File, syscall.Errno)
	Create(ctx context.Context, name string, flags, mode uint32, caller *fuse.Caller) (File, syscall.Errno)
	OpenDir(ctx context.Context, name string, caller *fuse.Caller) ([]fuse.DirEntry, syscall.Errno)

	Symlink(ctx context.Context, value, linkName string, caller *fuse.Caller) syscall.Errno
	Readlink(ctx context.Context, name string, caller *fuse.Caller) (string, syscall.Errno)

	StatFs(ctx context.Context, name string) *fuse.StatfsOut
}

// File is an open file. The methods after Release may be called on a released
// file, due to concurrency; they then return EBADF.
type File interface {
	Read(dest []byte, off int64) (fuse.ReadResult, syscall.Errno)
	Write(data []byte, off int64) (written uint32, errno syscall.Errno)

	GetLk(owner uint64, lk *fuse.FileLock, flags uint32, out *fuse.FileLock) syscall.Errno
	SetLk(owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno
	SetLkw(owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno

	// Flush is called for every close of a descriptor of the file, so it
	// may run more than once.
	Flush() syscall.Errno
	// Release is called before the file is forgotten; nothing can wait on
	// it, so cleanup that may fail belongs in Flush.
	Release()
	Fsync(flags int) syscall.Errno

	Truncate(size uint64) syscall.Errno
	GetAttr(out *fuse.Attr) syscall.Errno
	Chown(uid, gid uint32) syscall.Errno
	Chmod(perms uint32) syscall.Errno
	Utimens(atime, mtime *time.Time) syscall.Errno
	Allocate(off, size uint64, mode uint32) syscall.Errno
}
