package vfs

import (
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v3/fuse"
)

// AttrSetter is the per-attribute steps of a SetAttr, on a path or an open
// file. A uid or gid of -1 leaves it unchanged (as for chown(2)).
type AttrSetter interface {
	Truncate(size uint64) syscall.Errno
	Chmod(mode uint32) syscall.Errno
	Chown(uid, gid int) syscall.Errno
	Utimens(atime, mtime *time.Time) syscall.Errno
}

// ApplySetAttr runs in against s in SetAttrIn's order (size → mode → owner →
// times), stopping at the first failure. mutated reports whether any step
// applied before it returned.
func ApplySetAttr(s AttrSetter, in *SetAttrIn) (mutated bool, errno syscall.Errno) {
	if in.Valid&fuse.FATTR_SIZE != 0 {
		if st := s.Truncate(in.Size); st != fuse.OK {
			return mutated, st
		}
		mutated = true
	}
	if in.Valid&fuse.FATTR_MODE != 0 {
		if st := s.Chmod(in.Mode); st != fuse.OK {
			return mutated, st
		}
		mutated = true
	}
	if in.Valid&(fuse.FATTR_UID|fuse.FATTR_GID) != 0 {
		uid, gid := -1, -1
		if in.Valid&fuse.FATTR_UID != 0 {
			uid = int(in.Uid)
		}
		if in.Valid&fuse.FATTR_GID != 0 {
			gid = int(in.Gid)
		}
		if st := s.Chown(uid, gid); st != fuse.OK {
			return mutated, st
		}
		mutated = true
	}
	if in.Valid&(fuse.FATTR_ATIME|fuse.FATTR_MTIME) != 0 {
		var atime, mtime *time.Time
		if in.Valid&fuse.FATTR_ATIME != 0 {
			atime = in.Atime
		}
		if in.Valid&fuse.FATTR_MTIME != 0 {
			mtime = in.Mtime
		}
		if st := s.Utimens(atime, mtime); st != fuse.OK {
			return mutated, st
		}
		mutated = true
	}
	return mutated, fuse.OK
}
