package io

import (
	"context"
	"io"
	"os"
	"syscall"
	"unsafe"

	"github.com/hanwen/go-fuse/v3/fuse"
	"golang.org/x/sys/unix"
)

// fstatatFn is the syscall seam for per-entry stat in ReadDirPlus. Tests swap
// it to inject failures for specific entry names; production never reassigns it.
var fstatatFn = unix.Fstatat

// DirEntryPlus pairs a directory entry with its attributes (READDIRPLUS).
// Attr is nil when the caller did not ask for attributes or when the
// per-entry stat failed (e.g. the entry was deleted between the getdents
// read and the stat) — the entry itself is still valid.
// XattrNames is populated when withXattr was set and listxattr succeeded.
// XattrListed is true when listxattr ran successfully for this entry (even
// if there are no xattrs); false means the client must fall back to a direct
// ListXAttr if it needs the names.
type DirEntryPlus struct {
	Entry       fuse.DirEntry
	Attr        *fuse.Attr
	XattrNames  []string // populated when withXattr and listxattr succeeded
	XattrListed bool     // true == listxattr ran successfully for this entry
}

// ReadDirPlusser is the optional capability extension to vfs.FileSystem
// for listing a directory together with per-entry attributes in one call.
// vfs.FileSystem is go-fuse's interface, so the capability cannot be added
// to it directly; callers type-assert and fall back to OpenDir + nil attrs
// when the filesystem does not implement it.
type ReadDirPlusser interface {
	ReadDirPlus(ctx context.Context, name string, withXattr bool, caller *fuse.Caller) ([]DirEntryPlus, syscall.Errno)
}

// ReadDirStreamer lists a directory in chunks of at most batch entries, handing
// each to emit as it is read (and, with plus, stat'ed / with withXattr,
// xattr-listed) — a large directory is never held in memory whole, and the
// first entries reach the client before the last is read. The status is a
// failure to open or read the directory; emit's error (the client went away)
// is returned as err and stops the listing.
type ReadDirStreamer interface {
	ReadDirStream(ctx context.Context, name string, plus, withXattr bool, batch int, caller *fuse.Caller, emit func([]DirEntryPlus) error) (syscall.Errno, error)
}

// ReadDirPlus lists a directory beneath the volume root and stats every
// entry. Confinement and listing mirror OpenDir exactly (one resolveBeneath +
// one openat2 for the directory itself); the difference is that the directory
// fd is then KEPT OPEN across the loop so each entry is stat'ed with a single
// Fstatat relative to it. Directory entry names never contain a path
// separator, so an fd-relative fstatat of an immediate child cannot traverse
// anywhere — one openat2 confines the whole listing, and re-running
// resolveBeneath per entry would only add N syscall round-trips for zero
// extra safety. Additionally, the kernel delivers "." and ".." in the getdents
// results but Go's os.(*File).ReadDir filters them out before returning — so
// no dot entry ever reaches fstatatFn. AT_SYMLINK_NOFOLLOW returns the attrs
// of a symlink itself (READDIRPLUS semantics — the client decides whether to
// follow).
// When withXattr is true, each entry's xattr names are fetched via
// listXattrAt; on success XattrListed is set so the client need not issue a
// separate ListXAttr RPC. A per-entry listxattr failure (entry vanished,
// ENOTSUP) leaves XattrListed=false — the client falls back gracefully.
func (c *ConfinedLoopbackFileSystem) ReadDirPlus(ctx context.Context, name string, withXattr bool, caller *fuse.Caller) ([]DirEntryPlus, syscall.Errno) {
	var out []DirEntryPlus
	st, _ := c.ReadDirStream(ctx, name, true, withXattr, 4096, caller, func(chunk []DirEntryPlus) error {
		out = append(out, chunk...)
		return nil
	})
	if st != fuse.OK {
		return nil, st
	}
	if out == nil {
		out = []DirEntryPlus{}
	}
	return out, fuse.OK
}

// ReadDirStream implements ReadDirStreamer; see ReadDirPlus for the
// confinement and per-entry stat reasoning (the directory fd anchors every
// fstatat).
func (c *ConfinedLoopbackFileSystem) ReadDirStream(ctx context.Context, name string, plus, withXattr bool, batch int, _ *fuse.Caller, emit func([]DirEntryPlus) error) (syscall.Errno, error) {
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
			out := make([]DirEntryPlus, 0, len(entries))
			for _, e := range entries {
				out = append(out, c.direntPlus(dirFd, e, plus, withXattr))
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
func (c *ConfinedLoopbackFileSystem) direntPlus(dirFd int, e os.DirEntry, plus, withXattr bool) DirEntryPlus {
	d := DirEntryPlus{Entry: fuse.DirEntry{Name: e.Name()}}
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
