package io

import (
	"github.com/hanwen/go-fuse/v3/fuse"
	"golang.org/x/sys/unix"
)

// statxAt reads the attributes of name below dirFd without following a final
// symlink, or those of dirFd itself when name is empty.
//
// It is statx(2) and not fstatat(2) for the birth time: file systems such as
// ext4 give a deleted file's inode number to the next new file, so the number
// alone does not tell a file from the one that replaced it. The birth time does,
// and travels as the generation (Attr.generation) in the ABI word a.Flags, which
// a server never hands to a kernel. Every reply must carry it the same way:
// clients take two generations for two files.
func statxAt(dirFd int, name string, a *fuse.Attr) error {
	flags := unix.AT_SYMLINK_NOFOLLOW
	if name == "" {
		flags |= unix.AT_EMPTY_PATH
	}
	var st unix.Statx_t
	if err := unix.Statx(dirFd, name, flags, unix.STATX_BASIC_STATS|unix.STATX_BTIME, &st); err != nil {
		return err
	}
	*a = fuse.Attr{
		Ino: st.Ino, Size: st.Size, Blocks: st.Blocks,
		Atime: uint64(st.Atime.Sec), Atimensec: st.Atime.Nsec,
		Mtime: uint64(st.Mtime.Sec), Mtimensec: st.Mtime.Nsec,
		Ctime: uint64(st.Ctime.Sec), Ctimensec: st.Ctime.Nsec,
		Mode: uint32(st.Mode), Nlink: st.Nlink,
		Owner:   fuse.Owner{Uid: st.Uid, Gid: st.Gid},
		Rdev:    uint32(unix.Mkdev(st.Rdev_major, st.Rdev_minor)),
		Blksize: st.Blksize,
	}
	if st.Mask&unix.STATX_BTIME != 0 {
		a.Flags = generation(st.Btime)
	}
	return nil
}

// generation folds a birth time into 32 bits, never 0 (unknown).
func generation(t unix.StatxTimestamp) uint32 {
	ns := uint64(t.Sec)*1_000_000_000 + uint64(t.Nsec)
	if g := uint32((ns * 11400714819323198485) >> 32); g != 0 {
		return g
	}
	return 1
}
