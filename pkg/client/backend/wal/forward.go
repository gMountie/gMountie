// The FileSystemBackend ops this layer passes to the inner handle. They are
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
	ih, st := l.lockHandle(ctx, fh)
	if st != proto.FsError_FS_OK {
		return st
	}
	return l.Inner.GetLk(ctx, ih, owner, lk, flags, out)
}

func (l *Layer) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	ih, st := l.lockHandle(ctx, fh)
	if st != proto.FsError_FS_OK {
		return st
	}
	return l.Inner.SetLk(ctx, ih, owner, lk, flags)
}

func (l *Layer) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	ih, st := l.lockHandle(ctx, fh)
	if st != proto.FsError_FS_OK {
		return st
	}
	return l.Inner.SetLkw(ctx, ih, owner, lk, flags)
}

// StatFs: the server cannot answer for a name it does not have yet, so it is
// asked about the closest directory above it that it does have.
func (l *Layer) StatFs(ctx context.Context, path string) (*backend.StatFs, proto.FsError) {
	for ov := l.coord.overlay; path != "" && (ov.OwnsFull(path) || ov.Masked(path)); {
		path = backend.ParentPath(path)
	}
	return l.Inner.StatFs(ctx, path)
}
