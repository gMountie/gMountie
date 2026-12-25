package transport

import (
	"context"
	"io"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/common/fsconv"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// Stat returns the attributes of path. Idempotent; no request_id stamping.
func (b *BackendClient) Stat(ctx context.Context, path string) (*backend.Attr, proto.FsError) {
	// Bytes acked but still buffered count towards the size: without this the
	// server answers with the size before them, and the caller caches it.
	if st := b.drainPathWriters(ctx, path); st != proto.FsError_FS_OK {
		return nil, st
	}
	a, st := b.stat(ctx, path)
	if stale, dst := b.drainLinked(ctx, a); dst != proto.FsError_FS_OK {
		return nil, dst
	} else if stale {
		return b.stat(ctx, path)
	}
	return a, st
}

func (b *BackendClient) stat(ctx context.Context, path string) (*backend.Attr, proto.FsError) {
	res, err := retryOp(b.client, ctx, "GetAttr", classRepeatable, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.GetAttrReply, error) {
			return b.client.Fs().GetAttr(ctx, &proto.GetAttrRequest{
				Volume: b.volume,
				Caller: callerFromCtx(ctx),
				Path:   path,
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: GetAttr", zap.String("path", path), zap.Error(err))
		return nil, statusFromRPCError(err)
	}
	if res.GetAttributes() == nil {
		return nil, res.Status
	}
	return attrFromProto(res.GetAttributes()), res.Status
}

// GetAttrIfChanged issues the lightweight revalidation RPC. Returns
// (nil, true, OK) on NotModified, (newAttr, false, OK) on version change,
// (nil, false, ENOENT) if the path is gone, (nil, false, EIO) on error.
func (b *BackendClient) GetAttrIfChanged(ctx context.Context, path string, knownVersion uint64) (*backend.Attr, bool, proto.FsError) {
	if st := b.drainPathWriters(ctx, path); st != proto.FsError_FS_OK { // see Stat
		return nil, false, st
	}
	reply, err := retryOp(b.client, ctx, "GetAttrIfChanged", classRepeatable, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.GetAttrIfChangedReply, error) {
			return b.client.Fs().GetAttrIfChanged(ctx, &proto.GetAttrIfChangedRequest{
				Volume:       b.volume,
				Caller:       callerFromCtx(ctx),
				Path:         path,
				KnownVersion: knownVersion,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		st := statusFromRPCError(err)
		if st == proto.FsError_FS_ENOENT {
			// Path gone is an expected revalidation outcome — no error log.
			return nil, false, proto.FsError_FS_ENOENT
		}
		log.Log.Error("error in call: GetAttrIfChanged", zap.String("path", path), zap.Error(err))
		return nil, false, st
	}
	if reply.GetNotModified() {
		return nil, true, proto.FsError_FS_OK
	}
	a := attrFromProto(reply.GetAttrs())
	if stale, st := b.drainLinked(ctx, a); st != proto.FsError_FS_OK {
		return nil, false, st
	} else if stale {
		a, st = b.stat(ctx, path)
		return a, false, st
	}
	return a, false, proto.FsError_FS_OK
}

// Lookup resolves a child by name under parent. The server exposes no
// dedicated Lookup RPC; this is implemented as GetAttr on the joined
// path. The inode is folded into Attr.Ino.
func (b *BackendClient) Lookup(ctx context.Context, parent, name string) (*backend.Attr, proto.FsError) {
	return b.Stat(ctx, backend.JoinPath(parent, name))
}

// listDirResult is the accumulated outcome of a single streaming ReadDir
// attempt: the entries received and the terminal FUSE status. Tracked
// together so retryOp can replace them wholesale on each attempt without
// partial-state bleed-through (same shape as readResult for Read).
type listDirResult struct {
	entries []backend.DirEntryPlus
	status  proto.FsError
}

// ListDir consumes the server-streaming ReadDir RPC, accumulating
// 512-entry batches. Idempotent: each retry attempt opens a fresh stream
// bounded by its own MetaTimeout deadline (metadata op, not an fd-level
// stream like Read). The plus flag asks the server for per-entry attrs;
// attrFromProto maps them (nil when the server's per-entry stat failed).
// An empty directory is one empty OK batch → an empty non-nil slice.
func (b *BackendClient) ListDir(ctx context.Context, path string) ([]backend.DirEntryPlus, proto.FsError) {
	if b.plusListings {
		if st := b.drainDirWriters(ctx, path); st != proto.FsError_FS_OK { // the entries carry sizes: see Stat
			return nil, st
		}
	}
	res, err := retryOp(b.client, ctx, "ReadDir", classRepeatable, b.client.MetaTimeout(),
		func(ctx context.Context) (listDirResult, error) {
			stream, err := b.client.Fs().ReadDir(ctx, &proto.ReadDirRequest{
				Volume:    b.volume,
				Caller:    callerFromCtx(ctx),
				Path:      path,
				Plus:      b.plusListings,
				WithXattr: b.xattrListings,
			}, grpc.WaitForReady(true))
			if err != nil {
				return listDirResult{}, err
			}
			out := listDirResult{entries: []backend.DirEntryPlus{}, status: proto.FsError_FS_OK}
			for {
				batch, recvErr := stream.Recv()
				if errors.Is(recvErr, io.EOF) {
					return out, nil
				}
				if recvErr != nil {
					return listDirResult{}, recvErr
				}
				if st := batch.GetStatus(); st != proto.FsError_FS_OK {
					// Terminal failure batch: the server stops the stream here.
					out.status = st
					return out, nil
				}
				for _, e := range batch.GetEntries() {
					entry := e.GetEntry()
					if entry == nil {
						continue // malformed wrapper; nothing to list
					}
					out.entries = append(out.entries, backend.DirEntryPlus{
						DirEntry: backend.DirEntry{
							Ino:  entry.Ino,
							Mode: entry.Mode,
							Name: entry.Name,
						},
						Attr:        attrFromProto(e.GetAttributes()),
						XattrNames:  e.GetXattrNames(),
						XattrListed: e.GetXattrListed(),
					})
				}
			}
		})
	if err != nil {
		log.Log.Error("error in call: ReadDir", zap.String("path", path), zap.Error(err))
		return nil, statusFromRPCError(err)
	}
	if res.status != proto.FsError_FS_OK {
		return nil, res.status
	}
	return res.entries, proto.FsError_FS_OK
}

// Access mirrors access(2). Idempotent.
func (b *BackendClient) Access(ctx context.Context, path string, mode uint32) proto.FsError {
	res, err := retryOp(b.client, ctx, "Access", classRepeatable, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.AccessReply, error) {
			return b.client.Fs().Access(ctx, &proto.AccessRequest{
				Volume: b.volume,
				Caller: callerFromCtx(ctx),
				Path:   path,
				Mode:   mode,
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: Access", zap.String("path", path), zap.Error(err))
		return statusFromRPCError(err)
	}
	return res.Status
}

// FsyncPath makes path durable on the server (see backend.FileSystemBackend).
// Idempotent: a repeated fsync is a no-op, so transient errors retry. Bounded
// by the I/O timeout, since an fsync waits on the server's disk.
func (b *BackendClient) FsyncPath(ctx context.Context, path string, datasync bool) proto.FsError {
	res, err := retryOp(b.client, ctx, "FsyncPath", classRepeatable, b.client.IOTimeout(),
		func(ctx context.Context) (*proto.FsyncPathReply, error) {
			return b.client.Fs().FsyncPath(ctx, &proto.FsyncPathRequest{
				Volume: b.volume, Caller: callerFromCtx(ctx), Path: path, Datasync: datasync,
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: FsyncPath", zap.String("path", path), zap.Error(err))
		return statusFromRPCError(err)
	}
	return res.Status
}

// Readlink returns the target string of a symbolic link. Idempotent.
func (b *BackendClient) Readlink(ctx context.Context, path string) (string, proto.FsError) {
	res, err := retryOp(b.client, ctx, "Readlink", classRepeatable, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.ReadlinkReply, error) {
			return b.client.Fs().Readlink(ctx, &proto.ReadlinkRequest{
				Volume: b.volume, Caller: callerFromCtx(ctx), Path: path,
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: Readlink", zap.String("path", path), zap.Error(err))
		return "", statusFromRPCError(err)
	}
	return res.Target, res.Status
}

// mutatePath is the shared body for all single-path mutating RPCs. It
// allocates a request_id ONCE outside the retry closure so that all
// attempts within the same session carry the same ID and hit the server's
// idempotency cache. Routes through retryOp with classPathMutation so a
// session-id change (Create-fallback recovery) stops the retry immediately
// — the new session's idempotency cache is empty and a replay could surface
// a spurious EEXIST/ENOENT. Returns statusFromRPCError's errno mapping on a
// gRPC error, otherwise the reply plus the proto.FsError from statusOf (the
// reply is zero/nil on error — Mkdir/Symlink read their reply attrs from it
// only after checking the status).
// logFields carries the per-op correlation fields (path(s)) into the error
// log, alongside the request_id — without them a user-facing errno from
// Mkdir/Unlink/SetXAttr/... could not be tied to a file or to the server-side
// idempotency record.
func mutatePath[Rep any](
	b *BackendClient,
	ctx context.Context,
	op string,
	fn func(ctx context.Context, requestID string) (Rep, error),
	statusOf func(Rep) proto.FsError,
	logFields ...zap.Field,
) (Rep, proto.FsError) {
	return mutateAs(b, ctx, op, classPathMutation, fn, statusOf, logFields...)
}

// mutateAs is mutatePath for a mutation of another retry class.
func mutateAs[Rep any](
	b *BackendClient,
	ctx context.Context,
	op string,
	class opClass,
	fn func(ctx context.Context, requestID string) (Rep, error),
	statusOf func(Rep) proto.FsError,
	logFields ...zap.Field,
) (Rep, proto.FsError) {
	requestID := uuid.NewString() // outside retryOp: stable across attempts for idempotency
	res, err := retryOp(b.client, ctx, op, class, b.client.MetaTimeout(),
		func(ctx context.Context) (Rep, error) {
			return fn(ctx, requestID)
		})
	if err != nil {
		fields := append([]zap.Field{zap.String("request_id", requestID), zap.Error(err)}, logFields...)
		log.Log.Error("error in call: "+op, fields...)
		return res, statusFromRPCError(err)
	}
	return res, statusOf(res)
}

// Symlink creates a new symbolic link at linkPath pointing at target.
// Mutating — request_id stamped outside retry for idempotency. The reply's
// attrs are returned so callers skip the trailing Stat; nil with proto.FsError_FS_OK
// means the server's post-create stat failed (callers fall back to Stat).
func (b *BackendClient) Symlink(ctx context.Context, target, linkPath string) (*backend.Attr, proto.FsError) {
	res, st := mutatePath(b, ctx, "Symlink",
		func(ctx context.Context, requestID string) (*proto.SymlinkReply, error) {
			return b.client.Fs().Symlink(ctx, &proto.SymlinkRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				Target:     target,
				LinkPath:   linkPath,
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		},
		func(r *proto.SymlinkReply) proto.FsError { return r.Status },
		zap.String("target", target), zap.String("link_path", linkPath),
	)
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	b.applyGrant(res.GetGrant())
	return attrFromProto(res.GetAttributes()), proto.FsError_FS_OK
}

// Link creates newPath as a hard link to oldPath. Mutating — request_id
// stamped outside retry for idempotency. The reply carries the file's attrs
// after the link (nil with FS_OK when the server's trailing stat failed).
func (b *BackendClient) Link(ctx context.Context, oldPath, newPath string) (*backend.Attr, proto.FsError) {
	if st := b.drainPathWriters(ctx, oldPath); st != proto.FsError_FS_OK { // the reply carries the file's size: see Stat
		return nil, st
	}
	res, st := mutatePath(b, ctx, "Link",
		func(ctx context.Context, requestID string) (*proto.LinkReply, error) {
			return b.client.Fs().Link(ctx, &proto.LinkRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				OldPath:    oldPath,
				NewPath:    newPath,
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		},
		func(r *proto.LinkReply) proto.FsError { return r.Status },
		zap.String("old_path", oldPath), zap.String("new_path", newPath),
	)
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	b.applyGrant(res.GetGrant())
	return attrFromProto(res.GetAttributes()), proto.FsError_FS_OK
}

// StatFs returns filesystem statistics for the volume containing path.
func (b *BackendClient) StatFs(ctx context.Context, path string) (*backend.StatFs, proto.FsError) {
	res, err := retryOp(b.client, ctx, "StatFs", classRepeatable, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.StatFsReply, error) {
			return b.client.Fs().StatFs(ctx, &proto.StatFsRequest{Volume: b.volume, Path: path},
				grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: StatFs", zap.String("path", path), zap.Error(err))
		return nil, statusFromRPCError(err)
	}
	return &backend.StatFs{
		Blocks:  res.Blocks,
		Bfree:   res.Bfree,
		Bavail:  res.Bavail,
		Files:   res.Files,
		Ffree:   res.Ffree,
		Bsize:   res.Bsize,
		Namelen: res.Namelen,
		Frsize:  res.Frsize,
	}, proto.FsError_FS_OK
}

// GetXAttr returns extended-attribute bytes. Idempotent.
func (b *BackendClient) GetXAttr(ctx context.Context, path, attr string) ([]byte, proto.FsError) {
	res, err := retryOp(b.client, ctx, "GetXAttr", classRepeatable, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.GetXAttrReply, error) {
			return b.client.Fs().GetXAttr(ctx, &proto.GetXAttrRequest{
				Volume: b.volume, Caller: callerFromCtx(ctx), Path: path, Attribute: attr,
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: GetXAttr", zap.String("path", path), zap.Error(err))
		return nil, statusFromRPCError(err)
	}
	return res.Data, res.Status
}

// SetXAttr stores an extended attribute. Mutating — request_id stamped
// outside retry for idempotency, like Rename.
func (b *BackendClient) SetXAttr(ctx context.Context, path, attr string, data []byte, flags uint32) proto.FsError {
	res, st := mutatePath(b, ctx, "SetXAttr",
		func(ctx context.Context, requestID string) (*proto.SetXAttrReply, error) {
			return b.client.Fs().SetXAttr(ctx, &proto.SetXAttrRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				Path:       path,
				Attribute:  attr,
				Data:       data,
				Flags:      fsconv.XAttrModeToProto(int(flags)),
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		},
		func(r *proto.SetXAttrReply) proto.FsError { return r.Status },
		zap.String("path", path),
	)
	if st == proto.FsError_FS_OK {
		b.applyGrant(res.GetGrant())
	}
	return st
}

// RemoveXAttr deletes an extended attribute. Mutating — see SetXAttr.
func (b *BackendClient) RemoveXAttr(ctx context.Context, path, attr string) proto.FsError {
	res, st := mutatePath(b, ctx, "RemoveXAttr",
		func(ctx context.Context, requestID string) (*proto.RemoveXAttrReply, error) {
			return b.client.Fs().RemoveXAttr(ctx, &proto.RemoveXAttrRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				Path:       path,
				Attribute:  attr,
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		},
		func(r *proto.RemoveXAttrReply) proto.FsError { return r.Status },
		zap.String("path", path),
	)
	if st == proto.FsError_FS_OK {
		b.applyGrant(res.GetGrant())
	}
	return st
}

// ListXAttr returns extended-attribute names. Idempotent.
func (b *BackendClient) ListXAttr(ctx context.Context, path string) ([]string, proto.FsError) {
	res, err := retryOp(b.client, ctx, "ListXAttr", classRepeatable, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.ListXAttrReply, error) {
			return b.client.Fs().ListXAttr(ctx, &proto.ListXAttrRequest{
				Volume: b.volume, Caller: callerFromCtx(ctx), Path: path,
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: ListXAttr", zap.String("path", path), zap.Error(err))
		return nil, statusFromRPCError(err)
	}
	return res.Attributes, res.Status
}

// Mkdir creates a directory. Mutating — request_id stamped outside retry.
// The reply's attrs are returned so callers skip the trailing Stat; nil
// with proto.FsError_FS_OK means the server's post-create stat failed (callers fall
// back to Stat).
func (b *BackendClient) Mkdir(ctx context.Context, path string, mode uint32) (*backend.Attr, proto.FsError) {
	res, st := mutatePath(b, ctx, "Mkdir",
		func(ctx context.Context, requestID string) (*proto.MkdirReply, error) {
			return b.client.Fs().Mkdir(ctx, &proto.MkdirRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				Path:       path,
				Mode:       mode,
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		},
		func(r *proto.MkdirReply) proto.FsError { return r.Status },
		zap.String("path", path),
	)
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	b.applyGrant(res.GetGrant())
	return attrFromProto(res.GetAttributes()), proto.FsError_FS_OK
}

// Rmdir removes an empty directory.
func (b *BackendClient) Rmdir(ctx context.Context, path string) proto.FsError {
	res, st := mutatePath(b, ctx, "Rmdir",
		func(ctx context.Context, requestID string) (*proto.RmdirReply, error) {
			return b.client.Fs().Rmdir(ctx, &proto.RmdirRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				Path:       path,
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		},
		func(r *proto.RmdirReply) proto.FsError { return r.Status },
		zap.String("path", path),
	)
	if st == proto.FsError_FS_OK {
		b.applyGrant(res.GetGrant())
	}
	return st
}

// Unlink removes a non-directory.
func (b *BackendClient) Unlink(ctx context.Context, path string) proto.FsError {
	res, st := mutatePath(b, ctx, "Unlink",
		func(ctx context.Context, requestID string) (*proto.UnlinkReply, error) {
			return b.client.Fs().Unlink(ctx, &proto.UnlinkRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				Path:       path,
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		},
		func(r *proto.UnlinkReply) proto.FsError { return r.Status },
		zap.String("path", path),
	)
	if st == proto.FsError_FS_OK {
		b.applyGrant(res.GetGrant())
		b.open.Unlink(path)
	}
	return st
}

// Rename moves a file/directory.
func (b *BackendClient) Rename(ctx context.Context, oldPath, newPath string, flags uint32) proto.FsError {
	res, st := mutatePath(b, ctx, "Rename",
		func(ctx context.Context, requestID string) (*proto.RenameReply, error) {
			return b.client.Fs().Rename(ctx, &proto.RenameRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				OldName:    oldPath,
				NewName:    newPath,
				Flags:      flags,
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		},
		func(r *proto.RenameReply) proto.FsError { return r.Status },
		zap.String("old_path", oldPath), zap.String("new_path", newPath),
	)
	if st == proto.FsError_FS_OK {
		b.applyGrant(res.GetGrant())
		// Handles open under the old name now live at the new one: an fd
		// reopen after a server restart, and the per-path writer drains,
		// must follow the file.
		var moved int
		if flags == backend.RenameExchange {
			moved = b.open.Exchange(oldPath, newPath)
		} else {
			moved = b.open.Rename(oldPath, newPath)
		}
		if moved > 0 {
			b.rekeyWriters()
		}
	}
	return st
}

// DeferredRename implements backend.DeferredNamespaceListener: handles open
// under oldPath follow a rename the write cache deferred, like Rename's.
func (b *BackendClient) DeferredRename(oldPath, newPath string) {
	if b.open.Rename(oldPath, newPath) > 0 {
		b.rekeyWriters()
	}
}

// DeferredUnlink implements backend.DeferredNamespaceListener: handles open on
// path detach, like Unlink's.
func (b *BackendClient) DeferredUnlink(path string) { b.open.Unlink(path) }

// ObserveRemoteChange implements backend.RemoteChangeObserver.
func (b *BackendClient) ObserveRemoteChange(c backend.RemoteChange) {
	if c.Kind == backend.RemoteMutated {
		b.resetReadaheadAt(c.Path, c.File)
	}
	if b.open.Remote(c) > 0 {
		b.rekeyWriters()
	}
}

// DrainWrites implements backend.WriteDrainer.
func (b *BackendClient) DrainWrites(ctx context.Context, path string) {
	_ = b.drainPathWriters(ctx, path) // the op that follows drains, and fails, itself
}

// DrainDirWrites implements backend.WriteDrainer.
func (b *BackendClient) DrainDirWrites(ctx context.Context, dir string) {
	_ = b.drainDirWriters(ctx, dir) // see DrainWrites
}

// timeToFileTime maps a Go time to the wire FileTime. A nil input yields a
// nil FileTime — UTIME_OMIT (leave that timestamp unchanged).
func timeToFileTime(t *time.Time) *proto.FileTime {
	if t == nil {
		return nil
	}
	return &proto.FileTime{Sec: uint64(t.Unix()), Nsec: uint32(t.Nanosecond())}
}

// SetAttr applies the fields named by in.Valid in one RPC, replacing the
// removed Truncate/Chmod/Chown/Utimens fan-out (up to 4 serial RPCs + a
// trailing GetAttr → 1 RPC). It sets absolute values, so unlike the other
// mutations it is repeated on a new session too: doing it twice gives the same
// result, and Ino/Generation keep it on the file it was meant for.
// On success the reply's final attrs are returned, so callers skip the
// trailing Stat. A nil Attr with proto.FsError_FS_OK means the server omitted the
// attrs (its post-apply stat failed); callers fall back to Stat.
func (b *BackendClient) SetAttr(ctx context.Context, path string, in backend.SetAttrIn) (*backend.Attr, proto.FsError) {
	// ftruncate/futimens/chmod must not be overtaken by buffered writes that
	// were acked earlier (a later flush would resurrect truncated bytes or
	// bump mtime past the requested value).
	if st, _ := b.drainWriters(ctx, b.writersTo(path, in.File, nil)); st != proto.FsError_FS_OK {
		return nil, st
	}
	res, st := mutateAs(b, ctx, "SetAttr", classRepeatable,
		func(ctx context.Context, requestID string) (*proto.SetAttrReply, error) {
			return b.client.Fs().SetAttr(ctx, &proto.SetAttrRequest{
				Volume:     b.volume,
				Caller:     callerFromCtx(ctx),
				Path:       path,
				Valid:      in.Valid & setAttrValidMask, // mask kernel-only FATTR_* bits off the wire
				Mode:       in.Mode,
				Uid:        in.Uid,
				Gid:        in.Gid,
				Size:       in.Size,
				Atime:      timeToFileTime(in.Atime), // nil ⇒ omitted (UTIME_OMIT)
				Mtime:      timeToFileTime(in.Mtime),
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
				Ino:        in.File.Ino,
				Generation: in.File.Gen,
			}, grpc.WaitForReady(true))
		},
		func(r *proto.SetAttrReply) proto.FsError { return r.Status },
		zap.String("path", path),
	)
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	if in.Valid&backend.FATTR_SIZE != 0 {
		b.resetReadaheadAt(path, backend.FileID{Ino: res.GetAttributes().GetIno(), Gen: res.GetAttributes().GetGeneration()})
	}
	b.applyGrant(res.GetGrant())
	return attrFromProto(res.GetAttributes()), proto.FsError_FS_OK
}
