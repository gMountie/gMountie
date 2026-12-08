// The FileSystemBackend ops this layer passes through unchanged. They are
// spelled out rather than promoted from an embedded PassthroughBackend so that
// a method added to FileSystemBackend fails to compile here until someone
// decides what this layer does with it.

package wal

import (
	"context"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
)

func (l *Layer) GetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32, out *backend.FileLock) proto.FsError {
	return l.Inner.GetLk(ctx, fh, owner, lk, flags, out)
}

func (l *Layer) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	return l.Inner.SetLk(ctx, fh, owner, lk, flags)
}

func (l *Layer) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	return l.Inner.SetLkw(ctx, fh, owner, lk, flags)
}

func (l *Layer) StatFs(ctx context.Context, path string) (*backend.StatFs, proto.FsError) {
	return l.Inner.StatFs(ctx, path)
}
