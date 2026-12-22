// Package vfs is the server's file system interface: what the controllers and
// services call, and what the confined loopback and the identity-bound
// wrapper implement. It is gMountie's own. It started from go-fuse v2's
// pathfs/nodefs interfaces (go-fuse v3 removed them), reshaped for a server
// that answers RPCs rather than a kernel: one SetAttr, a streamed listing,
// and every capability a method — no optional interfaces found by type
// assertion, which a wrapper could silently fail to forward.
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
	// SetAttr applies the attributes in.Valid selects; see SetAttrIn.
	SetAttr(ctx context.Context, name string, in *SetAttrIn, caller *fuse.Caller) (mutated bool, errno syscall.Errno)
	Access(ctx context.Context, name string, mode uint32, caller *fuse.Caller) syscall.Errno
	StatFs(ctx context.Context, name string) *fuse.StatfsOut

	Mkdir(ctx context.Context, name string, mode uint32, caller *fuse.Caller) syscall.Errno
	Symlink(ctx context.Context, value, linkName string, caller *fuse.Caller) syscall.Errno
	Readlink(ctx context.Context, name string, caller *fuse.Caller) (string, syscall.Errno)
	Link(ctx context.Context, oldName, newName string, caller *fuse.Caller) syscall.Errno
	// Rename is renameat2(2): flags is 0, RENAME_NOREPLACE or RENAME_EXCHANGE.
	Rename(ctx context.Context, oldName, newName string, flags uint32, caller *fuse.Caller) syscall.Errno
	Rmdir(ctx context.Context, name string, caller *fuse.Caller) syscall.Errno
	Unlink(ctx context.Context, name string, caller *fuse.Caller) syscall.Errno

	GetXAttr(ctx context.Context, name, attr string, caller *fuse.Caller) ([]byte, syscall.Errno)
	ListXAttr(ctx context.Context, name string, caller *fuse.Caller) ([]string, syscall.Errno)
	RemoveXAttr(ctx context.Context, name, attr string, caller *fuse.Caller) syscall.Errno
	SetXAttr(ctx context.Context, name, attr string, data []byte, flags int, caller *fuse.Caller) syscall.Errno

	Open(ctx context.Context, name string, flags uint32, caller *fuse.Caller) (File, syscall.Errno)
	Create(ctx context.Context, name string, flags, mode uint32, caller *fuse.Caller) (File, syscall.Errno)
	// FsyncPath makes name durable (fdatasync with datasync) without an open
	// file.
	FsyncPath(ctx context.Context, name string, datasync bool, caller *fuse.Caller) syscall.Errno

	// ReadDir lists name in batches of at most opts.Batch entries, handing
	// each to emit as it is read, so a large directory is never held whole.
	// The status is a failure to open or read the directory; emit's error
	// (the client went away) or ctx's is returned as err and stops the
	// listing.
	ReadDir(ctx context.Context, name string, opts ReadDirOptions, caller *fuse.Caller, emit func([]DirEntryPlus) error) (syscall.Errno, error)

	// RunAs runs op with the file system's identity: an identity-bound file
	// system switches to the principal's credentials, others run it as is.
	// fd-based ops that check permissions at call time (fchmod, fchown,
	// futimens on a session fd) go through it.
	RunAs(ctx context.Context, op func()) syscall.Errno
	// CheckRoot reports whether the volume root is still the directory the
	// file system was opened on (readiness).
	CheckRoot() error
}

// ReadDirOptions selects what ReadDir returns with each entry.
type ReadDirOptions struct {
	Plus  bool // stat every entry (DirEntryPlus.Attr)
	Xattr bool // with Plus: list every entry's xattr names
	Batch int  // entries per emit; <= 0 picks a default
}

// DirEntryPlus is a directory entry, with its attributes when listed with
// ReadDirOptions.Plus (nil when the entry could not be stat'ed).
type DirEntryPlus struct {
	Entry       fuse.DirEntry
	Attr        *fuse.Attr
	XattrNames  []string // populated when Xattr and listxattr succeeded
	XattrListed bool     // true == listxattr ran successfully for this entry
}

// SetAttrIn is an attribute change. Valid selects the fields to apply, with
// go-fuse's FATTR_* bits (MODE, UID, GID, SIZE, ATIME, MTIME). Changes apply
// in the order size → mode → owner → times and stop at the first failure;
// SetAttr's mutated then reports whether an earlier step had applied. A
// change selecting only one of UID and GID leaves the other as it is.
// A nil Atime or Mtime leaves that time unchanged even when selected.
type SetAttrIn struct {
	Valid        uint32
	Size         uint64
	Mode         uint32
	Uid, Gid     uint32
	Atime, Mtime *time.Time
}

// File is an open file. The methods after Release may be called on a released
// file, due to concurrency; they then return EBADF.
type File interface {
	Read(dest []byte, off int64) (fuse.ReadResult, syscall.Errno)
	Write(data []byte, off int64) (written uint32, errno syscall.Errno)

	GetLk(owner uint64, lk *fuse.FileLock, flags uint32, out *fuse.FileLock) syscall.Errno
	SetLk(owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno
	// SetLkw waits for the lock until ctx is done, then returns EINTR.
	SetLkw(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno

	// Flush is called for every close of a descriptor of the file, so it
	// may run more than once.
	Flush() syscall.Errno
	// Release is called before the file is forgotten; nothing can wait on
	// it, so cleanup that may fail belongs in Flush.
	Release()
	Fsync(flags int) syscall.Errno

	GetAttr(out *fuse.Attr) syscall.Errno
	// SetAttr applies the attributes in.Valid selects; see SetAttrIn.
	SetAttr(in *SetAttrIn) (mutated bool, errno syscall.Errno)
	Allocate(off, size uint64, mode uint32) syscall.Errno
}
