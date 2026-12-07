//go:build darwin || cgofuse

package cgofs

import (
	"context"
	"strings"
	"sync"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/transport"
	proto "go.gmountie.dev/gmountie/pkg/proto"

	"github.com/hanwen/go-fuse/v2/fuse"
	cgofuse "github.com/winfsp/cgofuse/fuse"
)

// MountieCgoFS adapts io.FileSystemBackend to cgofuse's FileSystemInterface.
// It is the macOS/Windows sibling of the go-fuse gMountieNode and delegates
// every op to the same backend. backend is set at construction and shared for
// the mount's lifetime; the handle table maps cgofuse's uint64 handles to
// io.FileHandle objects. UID/GID rewriting is no longer done here — the
// identity backend layer (pkg/client/backend/identity), composed outermost,
// rewrites server↔local ids so this adapter is pure type-translation.
type MountieCgoFS struct {
	cgofuse.FileSystemBase
	backend   backend.FileSystemBackend
	handles   *handleTable
	ready     chan struct{}
	done      chan struct{}
	readyOnce sync.Once
	doneOnce  sync.Once
}

// New builds an adapter over backend. UID/GID rewriting is handled by the
// identity backend layer (composed outermost), not here — backend already
// yields local display ids upward and expects local ids on SetAttr downward.
// Per-op deadlines are owned by the gRPC backend (retryOp), not the adapter.
func New(backend backend.FileSystemBackend) *MountieCgoFS {
	return &MountieCgoFS{
		backend: backend,
		handles: newHandleTable(),
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
	}
}

// clean normalizes a cgofuse path (always absolute, leading "/") to the
// backend's path convention (relative to mount root, no leading slash). The
// root "/" becomes "".
func clean(p string) string { return strings.TrimPrefix(p, "/") }

// noopCancel is returned by opCtx, which no longer builds a cancelable context.
var noopCancel = func() {}

// opCtx builds a per-op context carrying the kernel caller (uid/gid/pid from
// cgofuse) so the gRPC backend stamps proto.Caller correctly. It deliberately
// adds NO deadline: the backend's retryOp strips the incoming deadline
// (context.WithoutCancel) and applies its own per-attempt timeout, so a
// WithTimeout here only allocated a timer + timerCtx that were immediately
// discarded — pure per-op overhead on the hot path. The go-fuse adapter
// likewise passes no app-level deadline; the backend owns op timeouts.
func (fs *MountieCgoFS) opCtx() (context.Context, context.CancelFunc) {
	uid, gid, pid := cgofuse.Getcontext()
	return transport.WithCaller(context.Background(), uid, gid, uint32(pid)), noopCancel
}

func (fs *MountieCgoFS) Getattr(path string, stat *cgofuse.Stat_t, fh uint64) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	a, st := fs.backend.Stat(ctx, clean(path))
	if st != proto.FsError_FS_OK {
		return errc(st)
	}
	fillStat(stat, a)
	return 0
}

func (fs *MountieCgoFS) Readdir(path string, fill func(name string, stat *cgofuse.Stat_t, ofst int64) bool, ofst int64, fh uint64) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	entries, st := fs.backend.ListDir(ctx, clean(path))
	if st != proto.FsError_FS_OK {
		return errc(st)
	}
	// "." and ".." are not returned by the backend; cgofuse expects them.
	fill(".", nil, 0)
	fill("..", nil, 0)
	for _, e := range entries {
		var stat cgofuse.Stat_t
		stat.Mode = e.Mode
		stat.Ino = e.Ino
		if !fill(e.Name, &stat, 0) {
			break
		}
	}
	return 0
}

func (fs *MountieCgoFS) Readlink(path string) (int, string) {
	ctx, cancel := fs.opCtx()
	defer cancel()
	target, st := fs.backend.Readlink(ctx, clean(path))
	if st != proto.FsError_FS_OK {
		return errc(st), ""
	}
	return 0, target
}

func (fs *MountieCgoFS) Access(path string, mask uint32) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.Access(ctx, clean(path), mask))
}

func (fs *MountieCgoFS) Statfs(path string, stat *cgofuse.Statfs_t) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	s, st := fs.backend.StatFs(ctx, clean(path))
	if st != proto.FsError_FS_OK {
		return errc(st)
	}
	fillStatfs(stat, s)
	return 0
}

// Opendir is a no-op success: directory reads go through Readdir(path,...)
// directly; we keep no per-dir handle.
func (fs *MountieCgoFS) Opendir(path string) (int, uint64) { return 0, 0 }

// Releasedir is a no-op success (no per-dir handle to release).
func (fs *MountieCgoFS) Releasedir(path string, fh uint64) int { return 0 }

// splitPath splits a cleaned path into (parent, name) for Create. "f" -> ("","f").
func splitPath(p string) (parent, name string) {
	i := strings.LastIndex(p, "/")
	if i < 0 {
		return "", p
	}
	return p[:i], p[i+1:]
}

func (fs *MountieCgoFS) Open(path string, flags int) (int, uint64) {
	ctx, cancel := fs.opCtx()
	defer cancel()
	fh, st := fs.backend.Open(ctx, clean(path), uint32(flags))
	if st != proto.FsError_FS_OK {
		return errc(st), ^uint64(0)
	}
	return 0, fs.handles.add(fh)
}

func (fs *MountieCgoFS) Create(path string, flags int, mode uint32) (int, uint64) {
	ctx, cancel := fs.opCtx()
	defer cancel()
	parent, name := splitPath(clean(path))
	fh, _, st := fs.backend.Create(ctx, parent, name, uint32(flags), mode)
	if st != proto.FsError_FS_OK {
		return errc(st), ^uint64(0)
	}
	return 0, fs.handles.add(fh)
}

func (fs *MountieCgoFS) Read(path string, buff []byte, ofst int64, fh uint64) int {
	h, ok := fs.handles.get(fh)
	if !ok {
		return ebadf()
	}
	ctx, cancel := fs.opCtx()
	defer cancel()
	n, st := fs.backend.Read(ctx, h, ofst, buff)
	if st != proto.FsError_FS_OK {
		return errc(st)
	}
	return n
}

func (fs *MountieCgoFS) Write(path string, buff []byte, ofst int64, fh uint64) int {
	h, ok := fs.handles.get(fh)
	if !ok {
		return ebadf()
	}
	ctx, cancel := fs.opCtx()
	defer cancel()
	n, st := fs.backend.Write(ctx, h, ofst, buff)
	if st != proto.FsError_FS_OK {
		return errc(st)
	}
	return int(n)
}

func (fs *MountieCgoFS) Flush(path string, fh uint64) int {
	h, ok := fs.handles.get(fh)
	if !ok {
		return ebadf()
	}
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.Flush(ctx, h))
}

// Fsyncdir makes a directory durable on the server (fsync(2) on a directory).
// cgofuse's default returned ENOSYS, which FUSE turns into a silent success.
func (fs *MountieCgoFS) Fsyncdir(path string, datasync bool, _ uint64) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.FsyncPath(ctx, clean(path), datasync))
}

func (fs *MountieCgoFS) Fsync(path string, datasync bool, fh uint64) int {
	h, ok := fs.handles.get(fh)
	if !ok {
		return ebadf()
	}
	ctx, cancel := fs.opCtx()
	defer cancel()
	var flags int64
	if datasync {
		flags = 1
	}
	return errc(fs.backend.Fsync(ctx, h, flags))
}

func (fs *MountieCgoFS) Release(path string, fh uint64) int {
	h, ok := fs.handles.remove(fh)
	if !ok {
		return ebadf()
	}
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.Release(ctx, h))
}

func (fs *MountieCgoFS) Truncate(path string, size int64, fh uint64) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	in := backend.SetAttrIn{Valid: uint32(fuse.FATTR_SIZE), Size: uint64(size)}
	_, st := fs.backend.SetAttr(ctx, clean(path), in)
	return errc(st)
}

func (fs *MountieCgoFS) Mkdir(path string, mode uint32) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	_, st := fs.backend.Mkdir(ctx, clean(path), mode)
	return errc(st)
}

func (fs *MountieCgoFS) Rmdir(path string) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.Rmdir(ctx, clean(path)))
}

func (fs *MountieCgoFS) Unlink(path string) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.Unlink(ctx, clean(path)))
}

func (fs *MountieCgoFS) Rename(oldpath string, newpath string) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.Rename(ctx, clean(oldpath), clean(newpath), 0))
}

func (fs *MountieCgoFS) Symlink(target string, newpath string) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	_, st := fs.backend.Symlink(ctx, target, clean(newpath))
	return errc(st)
}

func (fs *MountieCgoFS) Chmod(path string, mode uint32) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	in := backend.SetAttrIn{Valid: uint32(fuse.FATTR_MODE), Mode: mode}
	_, st := fs.backend.SetAttr(ctx, clean(path), in)
	return errc(st)
}

func (fs *MountieCgoFS) Chown(path string, uid uint32, gid uint32) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	// Pass LOCAL uid/gid with both valid bits set; the identity backend layer
	// (composed outermost) rewrites local→server before the wire. cgofuse always
	// supplies both ids, so both bits are always set — matching the layer's
	// (uid|gid)-bit gate that runs Outbound on both halves.
	in := backend.SetAttrIn{Valid: uint32(fuse.FATTR_UID | fuse.FATTR_GID), Uid: uid, Gid: gid}
	_, st := fs.backend.SetAttr(ctx, clean(path), in)
	return errc(st)
}

func (fs *MountieCgoFS) Utimens(path string, tmsp []cgofuse.Timespec) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	in := backend.SetAttrIn{Valid: uint32(fuse.FATTR_ATIME | fuse.FATTR_MTIME)}
	if len(tmsp) >= 2 {
		at := tmsp[0].Time()
		mt := tmsp[1].Time()
		in.Atime = &at
		in.Mtime = &mt
	}
	_, st := fs.backend.SetAttr(ctx, clean(path), in)
	return errc(st)
}

func (fs *MountieCgoFS) Getxattr(path string, name string) (int, []byte) {
	ctx, cancel := fs.opCtx()
	defer cancel()
	data, st := fs.backend.GetXAttr(ctx, clean(path), name)
	if st != proto.FsError_FS_OK {
		return errc(st), nil
	}
	return 0, data
}

func (fs *MountieCgoFS) Setxattr(path string, name string, value []byte, flags int) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.SetXAttr(ctx, clean(path), name, value, uint32(flags)))
}

func (fs *MountieCgoFS) Removexattr(path string, name string) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	return errc(fs.backend.RemoveXAttr(ctx, clean(path), name))
}

func (fs *MountieCgoFS) Listxattr(path string, fill func(name string) bool) int {
	ctx, cancel := fs.opCtx()
	defer cancel()
	names, st := fs.backend.ListXAttr(ctx, clean(path))
	if st != proto.FsError_FS_OK {
		return errc(st)
	}
	for _, n := range names {
		if !fill(n) {
			break
		}
	}
	return 0
}

// Compile-time guard: the adapter must satisfy cgofuse's interface. If a
// signature drifts upstream, the build breaks here, not at mount time.
var _ cgofuse.FileSystemInterface = (*MountieCgoFS)(nil)
