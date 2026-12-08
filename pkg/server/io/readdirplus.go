package io

import (
	"context"
	"io"
	"os"
	"syscall"
	"unsafe"

	"github.com/hanwen/go-fuse/v3/fuse"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"golang.org/x/sys/unix"
)

// fstatatFn is the syscall seam for per-entry stat in ReadDirPlus. Tests swap
// it to inject failures for specific entry names; production never reassigns it.
var fstatatFn = unix.Fstatat

// ReadDir lists a directory beneath the volume root in batches. The
// directory is opened with one resolveBeneath + openat2, and its fd stays open
// across the loop so each entry is stat'ed (with Plus) by a single fstatat
// relative to it. Entry names never contain a separator, so an fd-relative
// fstatat of an immediate child cannot traverse anywhere: one openat2
// confines the whole listing. The kernel's "." and ".." never reach fstatat
// (Go's os.(*File).ReadDir drops them). AT_SYMLINK_NOFOLLOW returns a
// symlink's own attrs (READDIRPLUS semantics — the client decides whether to
// follow). With Xattr, each entry's xattr names come from listXattrAt; a
// per-entry failure (entry vanished, ENOTSUP) leaves XattrListed=false and
// the client falls back to ListXAttr.
func (c *ConfinedLoopbackFileSystem) ReadDir(ctx context.Context, name string, opts vfs.ReadDirOptions, _ *fuse.Caller, emit func([]vfs.DirEntryPlus) error) (syscall.Errno, error) {
	batch := opts.Batch
	f, st := c.openConfinedDirFile(name)
	if st != fuse.OK {
		return st, nil
	}
	defer func() { _ = f.Close() }()
	dirFd := int(f.Fd())
	if batch <= 0 {
		batch = 512
	}
	for {
		// A listing is the one place a path op waits between steps, so a
		// cancelled request (the client went away) stops here. It is reported
		// like a failed emit — as the stream's error, never as an in-band
		// status that could be cached.
		if err := ctx.Err(); err != nil {
			return fuse.OK, err
		}
		entries, rerr := f.ReadDir(batch)
		if len(entries) > 0 {
			out := make([]vfs.DirEntryPlus, 0, len(entries))
			for _, e := range entries {
				out = append(out, c.direntPlus(dirFd, e, opts.Plus, opts.Plus && opts.Xattr))
			}
			if err := emit(out); err != nil {
				return fuse.OK, err
			}
		}
		if rerr == io.EOF {
			return fuse.OK, nil
		}
		if rerr != nil {
			return errnoToStatus(rerr), nil
		}
	}
}

// direntPlus builds one entry: with plus, attributes from an fd-relative
// fstatat (an entry that vanished meanwhile keeps its d_type mode and nil
// attrs); with withXattr, its xattr names (best-effort).
func (c *ConfinedLoopbackFileSystem) direntPlus(dirFd int, e os.DirEntry, plus, withXattr bool) vfs.DirEntryPlus {
	d := vfs.DirEntryPlus{Entry: fuse.DirEntry{Name: e.Name()}}
	var stat unix.Stat_t
	if serr := fstatatFn(dirFd, e.Name(), &stat, unix.AT_SYMLINK_NOFOLLOW); serr == nil {
		// Same conversion as GetAttr: fuse.Attr.FromStat over the raw
		// kernel stat — entry Mode/Ino come from the same struct.
		if plus {
			a := &fuse.Attr{}
			a.FromStat((*syscall.Stat_t)(unsafe.Pointer(&stat)))
			d.Attr = a
		}
		d.Entry.Mode = stat.Mode
		d.Entry.Ino = stat.Ino
	} else {
		d.Entry.Mode = direntTypeToMode(e.Type())
	}
	if withXattr {
		// Best-effort: a listxattr failure (entry vanished, ENOTSUP) leaves
		// XattrListed=false so the client falls back to a direct ListXAttr.
		if names, ok := listXattrAt(dirFd, e.Name()); ok {
			d.XattrNames = names
			d.XattrListed = true
		}
	}
	return d
}

// listXattrAt lists the xattr names of an immediate child of dirFd. The entry
// name never contains a path separator, so an fd-relative openat2 of the child
// cannot escape confinement (same reasoning as the per-entry fstatat). O_PATH +
// O_NOFOLLOW lists the entry's own xattrs (symlinks included), matching the
// AT_SYMLINK_NOFOLLOW stat above. Returns ok=false on any syscall error.
func listXattrAt(dirFd int, name string) ([]string, bool) {
	fd, err := unix.Openat2(dirFd, name, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
	if err != nil {
		return nil, false
	}
	defer func() { _ = unix.Close(fd) }()
	size, err := unix.Listxattr(procFdPath(fd), nil)
	if err != nil {
		return nil, false
	}
	if size == 0 {
		return nil, true // listed successfully; no xattrs
	}
	buf := make([]byte, size)
	n, err := unix.Listxattr(procFdPath(fd), buf)
	if err != nil {
		return nil, false
	}
	return splitNullTerminated(buf[:n]), true
}
