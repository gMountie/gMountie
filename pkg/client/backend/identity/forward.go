// The FileSystemBackend ops this layer passes through unchanged. They are
// spelled out rather than promoted from an embedded PassthroughBackend so that
// a method added to FileSystemBackend fails to compile here until someone
// decides what this layer does with it.

package identity

import (
	"context"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
)

func (l *layer) Access(ctx context.Context, path string, mode uint32) proto.FsError {
	return l.Inner.Access(ctx, path, mode)
}

func (l *layer) Allocate(ctx context.Context, fh backend.FileHandle, off uint64, size uint64, mode uint32) proto.FsError {
	return l.Inner.Allocate(ctx, fh, off, size, mode)
}

func (l *layer) Close() error {
	return l.Inner.Close()
}

func (l *layer) CopyFileRange(ctx context.Context, fhIn backend.FileHandle, offIn uint64, fhOut backend.FileHandle, offOut uint64, length uint64, flags uint64) (uint64, proto.FsError) {
	return l.Inner.CopyFileRange(ctx, fhIn, offIn, fhOut, offOut, length, flags)
}

func (l *layer) Flush(ctx context.Context, fh backend.FileHandle) proto.FsError {
	return l.Inner.Flush(ctx, fh)
}

func (l *layer) Fsync(ctx context.Context, fh backend.FileHandle, flags int64) proto.FsError {
	return l.Inner.Fsync(ctx, fh, flags)
}

func (l *layer) FsyncPath(ctx context.Context, path string, datasync bool) proto.FsError {
	return l.Inner.FsyncPath(ctx, path, datasync)
}

func (l *layer) GetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32, out *backend.FileLock) proto.FsError {
	return l.Inner.GetLk(ctx, fh, owner, lk, flags, out)
}

func (l *layer) GetXAttr(ctx context.Context, path string, attr string) ([]byte, proto.FsError) {
	return l.Inner.GetXAttr(ctx, path, attr)
}

func (l *layer) ListXAttr(ctx context.Context, path string) ([]string, proto.FsError) {
	return l.Inner.ListXAttr(ctx, path)
}

func (l *layer) Lseek(ctx context.Context, fh backend.FileHandle, offset uint64, whence uint32) (uint64, proto.FsError) {
	return l.Inner.Lseek(ctx, fh, offset, whence)
}

func (l *layer) Open(ctx context.Context, path string, flags uint32) (backend.FileHandle, proto.FsError) {
	return l.Inner.Open(ctx, path, flags)
}

func (l *layer) Read(ctx context.Context, fh backend.FileHandle, off int64, dest []byte) (int, proto.FsError) {
	return l.Inner.Read(ctx, fh, off, dest)
}

func (l *layer) Readlink(ctx context.Context, path string) (string, proto.FsError) {
	return l.Inner.Readlink(ctx, path)
}

func (l *layer) Release(ctx context.Context, fh backend.FileHandle) proto.FsError {
	return l.Inner.Release(ctx, fh)
}

func (l *layer) RemoveXAttr(ctx context.Context, path string, attr string) proto.FsError {
	return l.Inner.RemoveXAttr(ctx, path, attr)
}

func (l *layer) Rename(ctx context.Context, oldPath string, newPath string, flags uint32) proto.FsError {
	return l.Inner.Rename(ctx, oldPath, newPath, flags)
}

func (l *layer) Rmdir(ctx context.Context, path string) proto.FsError {
	return l.Inner.Rmdir(ctx, path)
}

func (l *layer) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	return l.Inner.SetLk(ctx, fh, owner, lk, flags)
}

func (l *layer) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	return l.Inner.SetLkw(ctx, fh, owner, lk, flags)
}

func (l *layer) SetXAttr(ctx context.Context, path string, attr string, data []byte, flags uint32) proto.FsError {
	return l.Inner.SetXAttr(ctx, path, attr, data, flags)
}

func (l *layer) StatFs(ctx context.Context, path string) (*backend.StatFs, proto.FsError) {
	return l.Inner.StatFs(ctx, path)
}

func (l *layer) Unlink(ctx context.Context, path string) proto.FsError {
	return l.Inner.Unlink(ctx, path)
}

func (l *layer) Write(ctx context.Context, fh backend.FileHandle, off int64, data []byte) (uint32, proto.FsError) {
	return l.Inner.Write(ctx, fh, off, data)
}
