package wal

import (
	"sync"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
)

// orphanFile is an overlay-created (not yet flushed) file whose name was
// unlinked or replaced by a rename while handles were still open on it — the
// tmpfile(3) / mkstemp+unlink pattern (#274). POSIX keeps such a file usable
// through its fds until the last close, but the overlay and WAL record by
// path, and the path is gone. Its handles therefore switch to this private
// copy: reads, writes, fstat and ftruncate work on it in memory, and it is
// dropped at the last close. Nothing is ever replayed for it — the file no
// longer exists anywhere, so losing it on a crash loses nothing observable.
type orphanFile struct {
	mu   sync.Mutex
	attr backend.Attr
	data sparseBuf
}

func (o *orphanFile) readAt(dst []byte, off int64) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	size := o.data.Len()
	if off >= size {
		return 0
	}
	n := min(int64(len(dst)), size-off)
	o.data.ReadAt(dst[:n], off)
	return int(n)
}

func (o *orphanFile) writeAt(p []byte, off int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.data.WriteAt(p, off)
	o.touchLocked(true)
}

func (o *orphanFile) getAttr() *backend.Attr {
	o.mu.Lock()
	defer o.mu.Unlock()
	a := o.attr
	return &a
}

// setAttr applies a SETATTR in the usual size→mode→owner→times order.
func (o *orphanFile) setAttr(in backend.SetAttrIn) *backend.Attr {
	o.mu.Lock()
	defer o.mu.Unlock()
	if in.Valid&backend.FATTR_SIZE != 0 {
		o.data.Truncate(int64(in.Size))
		o.touchLocked(true)
	}
	if in.Valid&backend.FATTR_MODE != 0 {
		o.attr.Mode = o.attr.Mode&^0o7777 | in.Mode&0o7777
	}
	if in.Valid&backend.FATTR_UID != 0 {
		o.attr.Uid = in.Uid
	}
	if in.Valid&backend.FATTR_GID != 0 {
		o.attr.Gid = in.Gid
	}
	if in.Valid&backend.FATTR_ATIME != 0 && in.Atime != nil {
		o.attr.Atime, o.attr.Atimensec = uint64(in.Atime.Unix()), uint32(in.Atime.Nanosecond())
	}
	if in.Valid&backend.FATTR_MTIME != 0 && in.Mtime != nil {
		o.attr.Mtime, o.attr.Mtimensec = uint64(in.Mtime.Unix()), uint32(in.Mtime.Nanosecond())
	}
	o.touchLocked(false)
	a := o.attr
	return &a
}

// touchLocked refreshes size-derived fields and ctime (and mtime on a data
// change).
func (o *orphanFile) touchLocked(dataChanged bool) {
	now := time.Now()
	o.attr.Size = uint64(o.data.Len())
	o.attr.Blocks = (o.attr.Size + 511) / 512
	o.attr.Ctime, o.attr.Ctimensec = uint64(now.Unix()), uint32(now.Nanosecond())
	if dataChanged {
		o.attr.Mtime, o.attr.Mtimensec = o.attr.Ctime, o.attr.Ctimensec
	}
	o.attr.Version++
}
