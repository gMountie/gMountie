// The FileSystemBackend ops this layer passes through unchanged. They are
// spelled out rather than promoted from an embedded PassthroughBackend so that
// a method added to FileSystemBackend fails to compile here until someone
// decides what this layer does with it.

package cache

import (
	"context"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
)

func (b *cachedBackend) Flush(ctx context.Context, fh backend.FileHandle) proto.FsError {
	return b.Inner.Flush(ctx, fh)
}

func (b *cachedBackend) Fsync(ctx context.Context, fh backend.FileHandle, flags int64) proto.FsError {
	return b.Inner.Fsync(ctx, fh, flags)
}

func (b *cachedBackend) FsyncPath(ctx context.Context, path string, datasync bool) proto.FsError {
	return b.Inner.FsyncPath(ctx, path, datasync)
}

func (b *cachedBackend) GetAttrIfChanged(ctx context.Context, path string, knownVersion uint64) (*backend.Attr, bool, proto.FsError) {
	return b.Inner.GetAttrIfChanged(ctx, path, knownVersion)
}

func (b *cachedBackend) GetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32, out *backend.FileLock) proto.FsError {
	return b.Inner.GetLk(ctx, fh, owner, lk, flags, out)
}

func (b *cachedBackend) Lseek(ctx context.Context, fh backend.FileHandle, offset uint64, whence uint32) (uint64, proto.FsError) {
	return b.Inner.Lseek(ctx, fh, offset, whence)
}

func (b *cachedBackend) Readlink(ctx context.Context, path string) (string, proto.FsError) {
	return b.Inner.Readlink(ctx, path)
}

func (b *cachedBackend) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	return b.Inner.SetLk(ctx, fh, owner, lk, flags)
}

func (b *cachedBackend) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	return b.Inner.SetLkw(ctx, fh, owner, lk, flags)
}
