// The FileSystemBackend ops this layer passes through unchanged. They are
// spelled out rather than promoted from an embedded PassthroughBackend so that
// a method added to FileSystemBackend fails to compile here until someone
// decides what this layer does with it.

package delegation

import (
	"context"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
)

func (l *layer) Access(ctx context.Context, path string, mode uint32) proto.FsError {
	return l.inner.Access(ctx, path, mode)
}

func (l *layer) Allocate(ctx context.Context, fh backend.FileHandle, off uint64, size uint64, mode uint32) proto.FsError {
	return l.inner.Allocate(ctx, fh, off, size, mode)
}

func (l *layer) CopyFileRange(ctx context.Context, fhIn backend.FileHandle, offIn uint64, fhOut backend.FileHandle, offOut uint64, length uint64, flags uint64) (uint64, proto.FsError) {
	return l.inner.CopyFileRange(ctx, fhIn, offIn, fhOut, offOut, length, flags)
}

func (l *layer) FGetAttr(ctx context.Context, fh backend.FileHandle) (*backend.Attr, proto.FsError) {
	return l.inner.FGetAttr(ctx, fh)
}

func (l *layer) FSetAttr(ctx context.Context, fh backend.FileHandle, in backend.SetAttrIn) (*backend.Attr, proto.FsError) {
	return l.inner.FSetAttr(ctx, fh, in)
}

func (l *layer) Flush(ctx context.Context, fh backend.FileHandle) proto.FsError {
	return l.inner.Flush(ctx, fh)
}

func (l *layer) Fsync(ctx context.Context, fh backend.FileHandle, flags int64) proto.FsError {
	return l.inner.Fsync(ctx, fh, flags)
}

func (l *layer) FsyncPath(ctx context.Context, path string, datasync bool) proto.FsError {
	return l.inner.FsyncPath(ctx, path, datasync)
}

func (l *layer) GetAttrIfChanged(ctx context.Context, path string, knownVersion uint64) (*backend.Attr, bool, proto.FsError) {
	return l.inner.GetAttrIfChanged(ctx, path, knownVersion)
}

func (l *layer) GetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32, out *backend.FileLock) proto.FsError {
	return l.inner.GetLk(ctx, fh, owner, lk, flags, out)
}

func (l *layer) GetXAttr(ctx context.Context, path string, attr string) ([]byte, proto.FsError) {
	return l.inner.GetXAttr(ctx, path, attr)
}

func (l *layer) ListDir(ctx context.Context, path string) ([]backend.DirEntryPlus, proto.FsError) {
	return l.inner.ListDir(ctx, path)
}

func (l *layer) ListXAttr(ctx context.Context, path string) ([]string, proto.FsError) {
	return l.inner.ListXAttr(ctx, path)
}

func (l *layer) Lookup(ctx context.Context, parent string, name string) (*backend.Attr, proto.FsError) {
	return l.inner.Lookup(ctx, parent, name)
}

func (l *layer) Lseek(ctx context.Context, fh backend.FileHandle, offset uint64, whence uint32) (uint64, proto.FsError) {
	return l.inner.Lseek(ctx, fh, offset, whence)
}

func (l *layer) Open(ctx context.Context, path string, flags uint32) (backend.FileHandle, proto.FsError) {
	return l.inner.Open(ctx, path, flags)
}

func (l *layer) Read(ctx context.Context, fh backend.FileHandle, off int64, dest []byte) (int, proto.FsError) {
	return l.inner.Read(ctx, fh, off, dest)
}

func (l *layer) Readlink(ctx context.Context, path string) (string, proto.FsError) {
	return l.inner.Readlink(ctx, path)
}

func (l *layer) Release(ctx context.Context, fh backend.FileHandle) proto.FsError {
	return l.inner.Release(ctx, fh)
}

func (l *layer) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	return l.inner.SetLk(ctx, fh, owner, lk, flags)
}

func (l *layer) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	return l.inner.SetLkw(ctx, fh, owner, lk, flags)
}

func (l *layer) Stat(ctx context.Context, path string) (*backend.Attr, proto.FsError) {
	return l.inner.Stat(ctx, path)
}

func (l *layer) StatFs(ctx context.Context, path string) (*backend.StatFs, proto.FsError) {
	return l.inner.StatFs(ctx, path)
}
