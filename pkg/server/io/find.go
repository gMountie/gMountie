package io

import (
	"bytes"
	"context"
	"encoding/binary"
	"path"
	"strings"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/server/vfs"

	"github.com/hanwen/go-fuse/v3/fuse"
	"golang.org/x/sys/unix"
)

// Find looks for id beside hint, then through the volume, nearest to the root
// first. A directory listing holds the inode number of every name, so only
// names with the right number cost a stat. A file that is moved from a
// directory still to be read to one already read is missed.
func (c *ConfinedLoopbackFileSystem) Find(ctx context.Context, id vfs.FileID, hint string, _ *fuse.Caller) (string, syscall.Errno) {
	buf := make([]byte, 64<<10)
	beside := path.Dir(strings.TrimPrefix(hint, "/"))
	if beside != "." {
		if name, _ := c.findIn(beside, id, buf); name != "" {
			return name, fuse.OK
		}
	}
	for dirs := []string{""}; len(dirs) > 0; {
		if ctx.Err() != nil {
			return "", syscall.ESTALE
		}
		name, sub := c.findIn(dirs[0], id, buf)
		if name != "" {
			return name, fuse.OK
		}
		dirs = append(dirs[1:], sub...)
	}
	return "", syscall.ESTALE
}

// findIn looks for id among the names in dir. Without it there, it returns the
// directories inside dir. One that can't be read counts as empty: it may be
// gone by now, closed to the caller, or another file system.
func (c *ConfinedLoopbackFileSystem) findIn(dir string, id vfs.FileID, buf []byte) (name string, sub []string) {
	f, st := c.openConfinedDirFile(dir)
	if st != fuse.OK {
		return "", nil
	}
	defer func() { _ = f.Close() }()
	fd := int(f.Fd())
	for {
		n, err := unix.Getdents(fd, buf)
		if err != nil || n <= 0 {
			return "", sub
		}
		for b := buf[:n]; len(b) > 0; {
			// struct linux_dirent64: ino(8) off(8) reclen(2) type(1) name(NUL-terminated)
			ino, reclen, typ := binary.NativeEndian.Uint64(b), binary.NativeEndian.Uint16(b[16:]), b[18]
			raw, _, _ := bytes.Cut(b[19:reclen], []byte{0})
			b = b[reclen:]
			leaf := string(raw)
			if leaf == "." || leaf == ".." {
				continue
			}
			if ino == id.Ino {
				a := &fuse.Attr{}
				if statxAt(fd, leaf, a) == nil && vfs.IDOf(a) == id && a.Mode&syscall.S_IFMT == syscall.S_IFREG {
					return path.Join(dir, leaf), nil
				}
			}
			if typ == unix.DT_UNKNOWN { // the file system doesn't say
				a := &fuse.Attr{}
				if statxAt(fd, leaf, a) == nil && a.Mode&syscall.S_IFMT == syscall.S_IFDIR {
					typ = unix.DT_DIR
				}
			}
			if typ == unix.DT_DIR {
				sub = append(sub, path.Join(dir, leaf))
			}
		}
	}
}
