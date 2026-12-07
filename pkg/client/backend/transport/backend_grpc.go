// backend_grpc.go implements FileSystemBackend against the gRPC layer.
// It owns the wiring previously spread across fs.go (path-level ops) and
// file.go (per-fd ops + streaming Read/Write). Behaviour mirrors the
// legacy implementation: same retry shape, same per-call Snappy on
// Read/Write, same session/fd/request_id discipline from Phase 1.
package transport

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/common/fsconv"
	fserr "go.gmountie.dev/gmountie/pkg/common/fserr"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/pkg/errors"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
)

// readResult is the accumulated outcome of a single streaming Read attempt:
// how many bytes landed in dest and the terminal FUSE status reported by the
// server. The two are tracked together so retryOp can replace them
// wholesale on each attempt without partial-state bleed-through.
type readResult struct {
	written int
	status  proto.FsError
}

// writeFrameSizeBytes bounds a single WriteFrame's data slice. Hardcoded
// here for now; Task 7 of the Phase 3 plan negotiates this value with the
// server. 1 MiB matches the server's default FrameSizeBytes.
const writeFrameSizeBytes = 1 << 20

// BackendClient implements FileSystemBackend against the gRPC layer.
// Per-fd state lives on grpcFileHandle, returned by Open/Create and
// passed back into Read/Write/Flush/Fsync/Release.
type BackendClient struct {
	client grpcclient.Client
	volume string
	// plusListings makes ListDir request per-entry attributes (the
	// READDIRPLUS win). Set via WithPlusListings; default false.
	plusListings bool
	// xattrListings makes ListDir request per-entry xattr names (set via
	// WithXattrListings; default false). Enabled only when the client cache is on.
	xattrListings bool
	// noReadahead disables per-fd readahead on this backend's handles. Set via
	// WithoutReadahead; default false. Used when a cache decorator does its own
	// sequential prefetch — two prefetchers on one connection halve WAN
	// throughput.
	noReadahead bool
	// delegation is the optional hook that piggybacks delegation
	// requests/grants on mutating RPCs. nil (the default) means today's
	// behaviour — no Delegation field is stamped and no Apply is called.
	// Set via WithDelegationHook.
	delegation DelegationHook
	// writeDrain is the optional WAL drain injected by Task 10. nil (the
	// default) makes newFileHandle pass nil → newWalHandle resolves to
	// writeDrainToWire — byte-identical to the pre-Task-10 behavior.
	// Set via WithWriteDrain.
	writeDrain WriteDrain

	// writers indexes open coalescing handles by path so a Read/SetAttr can
	// drain other fds' acked-but-buffered writes first (drainPathWriters).
	writersMu sync.Mutex
	writers   map[string]map[*walHandle]struct{}
	// open tracks every open handle's path so Rename/Unlink move or detach it.
	open backend.OpenPaths
}

// BackendOption customizes a BackendClient at construction.
type BackendOption func(*BackendClient)

// WithPlusListings makes ListDir request per-entry attributes alongside each
// dirent. Only a cache decorator benefits — it primes its attr cache from
// the listing so the kernel's READDIRPLUS-driven per-child lookups become
// zero-RPC hits. Without a cache the extra attrs are wasted bytes, so the
// default is false and the mount factory enables it iff the cache is on.
func WithPlusListings(enabled bool) BackendOption {
	return func(b *BackendClient) { b.plusListings = enabled }
}

// WithXattrListings makes ListDir ask the server to listxattr each entry so the
// cache can prime per-file xattr names from one ReadDir RPC.
func WithXattrListings(enabled bool) BackendOption {
	return func(b *BackendClient) { b.xattrListings = enabled }
}

// WithoutReadahead disables this backend's per-fd readahead. The cache decorator
// does its own sequential prefetch (a span over-read on a miss); leaving the
// io-layer readahead armed underneath it makes TWO prefetchers compete for the
// single gRPC connection and roughly halves WAN read throughput (measured). The
// mount factory sets this iff the cache is enabled.
func WithoutReadahead() BackendOption {
	return func(b *BackendClient) { b.noReadahead = true }
}

// WithWriteDrain sets a WAL drain on the BackendClient. When set, every
// walHandle constructed by newFileHandle receives d as its WriteDrain instead
// of the wire default (writeDrainToWire). The WAL coordinator (wal.Coordinator)
// implements WriteDrain and uses this seam to intercept Flush on delegated
// paths, appending the pending bytes to the WAL log instead of the wire.
// Passing nil is a no-op: the existing wire-drain behavior is preserved.
func WithWriteDrain(d WriteDrain) BackendOption {
	return func(b *BackendClient) {
		if d != nil {
			b.writeDrain = d
		}
	}
}

// perFileConfig returns the client's per-fd tuning, with readahead zeroed when
// WithoutReadahead was set so newGrpcFileHandle builds no readahead ring.
func (b *BackendClient) perFileConfig() grpcclient.PerFileConfig {
	cfg := b.client.PerFileConfig()
	if b.noReadahead {
		cfg.ReadaheadChunkBytes = 0
	}
	return cfg
}

// NewBackendClient returns a BackendClient that talks to client on volume.
func NewBackendClient(client grpcclient.Client, volume string, opts ...BackendOption) *BackendClient {
	b := &BackendClient{client: client, volume: volume}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// callerCtxKey carries a kernel caller for backends that don't run under a
// go-fuse context. The Linux go-fuse path populates ctx via fuse.FromContext;
// the cgofuse/macOS adapter has no such context, so it stamps the caller it
// reads from fuse.Getcontext() under this key instead.
type callerCtxKey struct{}

// WithCaller attaches the kernel-reported caller (uid/gid/pid) to ctx for the
// cgofuse adapter. callerFromCtx reads it when no go-fuse context is present.
func WithCaller(ctx context.Context, uid, gid, pid uint32) context.Context {
	return context.WithValue(ctx, callerCtxKey{}, &proto.Caller{
		Owner: &proto.Owner{Uid: uid, Gid: gid},
		Pid:   pid,
	})
}

// callerFromCtx returns a proto.Caller for the request, pulled from the
// per-op ctx that go-fuse populates with the kernel-reported caller
// (uid/gid/pid of the syscalling process). Stamping this correctly is
// load-bearing: the server resolves these fields into an identity and runs
// setfsuid / setfsgid / setgroups from it on every op, so a zero Caller would
// have the server side run as root.
//
// The zero-Caller fallback covers the rare case where no Caller is in
// ctx — typically unit tests with a bare context.Background(). It must
// not fire in production; if it does, that's a bug in the node adapter
// (not propagating the FUSE ctx through to the backend).
func callerFromCtx(ctx context.Context) *proto.Caller {
	if c, ok := fuse.FromContext(ctx); ok {
		return &proto.Caller{
			Owner: &proto.Owner{Uid: c.Uid, Gid: c.Gid},
			Pid:   c.Pid,
		}
	}
	if c, ok := ctx.Value(callerCtxKey{}).(*proto.Caller); ok {
		return c
	}
	return &proto.Caller{Owner: &proto.Owner{}}
}

// attrFromProto maps a proto.Attr (server wire type) to the package-local
// Attr struct returned by the FileSystemBackend interface.
func attrFromProto(p *proto.Attr) *backend.Attr {
	if p == nil {
		return nil
	}
	out := &backend.Attr{
		Ino:       p.Ino,
		Size:      p.Size,
		Blocks:    p.Blocks,
		Atime:     p.Atime,
		Mtime:     p.Mtime,
		Ctime:     p.Ctime,
		Atimensec: p.Atimensec,
		Mtimensec: p.Mtimensec,
		Ctimensec: p.Ctimensec,
		Mode:      p.Mode,
		Nlink:     p.Nlink,
		Rdev:      p.Rdev,
		Blksize:   p.Blksize,
		Version:   p.Version,
	}
	// The legacy fs.go.GetAttr maps server-side ownership from Owner, not
	// from the top-level Uid/Gid fields. Preserve that behaviour, falling
	// back to the top-level fields if Owner is unset.
	if p.Owner != nil {
		out.Uid = p.Owner.Uid
		out.Gid = p.Owner.Gid
	} else {
		out.Uid = p.Uid
		out.Gid = p.Gid
	}
	return out
}

// joinPath joins parent and name with a "/" separator. An empty parent
// returns name unchanged, matching Lookup's expectation when the caller
// already passes the root.
func joinPath(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "/" + name
}

// statusFromRPCError maps a transport-level gRPC error to the closest FUSE
// errno, instead of the blanket EIO that loses errno fidelity. The mapping
// mirrors what the server actually produces (controller/*.go, grpc/auth.go):
//
//	NotFound         → ENOENT  (path gone; fd not found in session)
//	Aborted          → EIO     (session not found — retried until the window ends)
//	PermissionDenied → EACCES  (ACL/identity denial, session ownership)
//	Unauthenticated  → EACCES  (revoked cert, bad credentials)
//	anything else    → EIO     (honest "transport-level unknown")
//
// In-band failures still arrive as proto.FsError in the reply body; this
// helper only covers the error arm of each RPC.
func statusFromRPCError(err error) proto.FsError {
	var re reclaimError
	if errors.As(err, &re) {
		return re.st
	}
	s, ok := grpcstatus.FromError(err)
	if !ok || s == nil {
		return proto.FsError_FS_EIO
	}
	return fserr.FromGRPCCode(s.Code())
}

// fdOpStatus maps an error from an fd-keyed RPC (Read/Write/Flush/Fsync/
// Release/Allocate/locks/CopyFileRange/Lseek) to a proto.FsError. It differs from
// statusFromRPCError on exactly one code: an fd-op addresses an already-open
// server fd, never a path, so a gRPC NotFound ("fd not found in session") or
// an Aborted that outlived the retry window ("session not found") means the
// handle is STALE — the file still exists, our
// fd/session is gone. That must surface as ESTALE, not the misleading ENOENT
// ("No such file or directory") a path op would return. Every other code is
// mapped identically to statusFromRPCError.
func fdOpStatus(err error) proto.FsError {
	var re reclaimError
	if errors.As(err, &re) {
		return re.st
	}
	if s, ok := grpcstatus.FromError(err); ok && s != nil && (s.Code() == codes.NotFound || s.Code() == codes.Aborted) {
		return proto.FsError_FS_ESTALE
	}
	return statusFromRPCError(err)
}

// Stat returns the attributes of path. Idempotent; no request_id stamping.
func (b *BackendClient) Stat(ctx context.Context, path string) (*backend.Attr, proto.FsError) {
	res, err := retryOp(b.client, ctx, "GetAttr", classIdempotentRead, b.client.MetaTimeout(),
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
	reply, err := retryOp(b.client, ctx, "GetAttrIfChanged", classIdempotentRead, b.client.MetaTimeout(),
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
	return attrFromProto(reply.GetAttrs()), false, proto.FsError_FS_OK
}

// Close is a no-op for BackendClient: the gRPC connection lifetime is
// managed by the caller (grpc.Client). Implements backend.FileSystemBackend.
func (b *BackendClient) Close() error { return nil }

// Lookup resolves a child by name under parent. The server exposes no
// dedicated Lookup RPC; this is implemented as GetAttr on the joined
// path. The inode is folded into Attr.Ino.
func (b *BackendClient) Lookup(ctx context.Context, parent, name string) (*backend.Attr, proto.FsError) {
	return b.Stat(ctx, joinPath(parent, name))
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
	res, err := retryOp(b.client, ctx, "ReadDir", classIdempotentRead, b.client.MetaTimeout(),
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
	res, err := retryOp(b.client, ctx, "Access", classIdempotentRead, b.client.MetaTimeout(),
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
	res, err := retryOp(b.client, ctx, "FsyncPath", classIdempotentRead, b.client.IOTimeout(),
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
	res, err := retryOp(b.client, ctx, "Readlink", classIdempotentRead, b.client.MetaTimeout(),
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
	requestID := uuid.NewString() // outside retryOp: stable across attempts for idempotency
	res, err := retryOp(b.client, ctx, op, classPathMutation, b.client.MetaTimeout(),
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

// StatFs returns filesystem statistics for the volume containing path.
func (b *BackendClient) StatFs(ctx context.Context, path string) (*backend.StatFs, proto.FsError) {
	res, err := retryOp(b.client, ctx, "StatFs", classIdempotentRead, b.client.MetaTimeout(),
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
	res, err := retryOp(b.client, ctx, "GetXAttr", classIdempotentRead, b.client.MetaTimeout(),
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
	res, err := retryOp(b.client, ctx, "ListXAttr", classIdempotentRead, b.client.MetaTimeout(),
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

// timeToFileTime maps a Go time to the wire FileTime. A nil input yields a
// nil FileTime — UTIME_OMIT (leave that timestamp unchanged).
func timeToFileTime(t *time.Time) *proto.FileTime {
	if t == nil {
		return nil
	}
	return &proto.FileTime{Sec: uint64(t.Unix()), Nsec: uint32(t.Nanosecond())}
}

// setAttrValidMask is the set of FATTR_* bits the SetAttr wire contract
// carries (the server applies exactly these; see api/proto/fs.proto). The
// proto pins the same numeric values go-fuse exports, so the bits pass
// through untranslated — but kernel-only bits (FATTR_FH, FATTR_LOCKOWNER,
// FATTR_*_NOW, ...) are masked out here so they can never leak onto the wire.
const setAttrValidMask = backend.FATTR_MODE | backend.FATTR_UID | backend.FATTR_GID |
	backend.FATTR_SIZE | backend.FATTR_ATIME | backend.FATTR_MTIME

// SetAttr applies the fields named by in.Valid in one RPC, replacing the
// removed Truncate/Chmod/Chown/Utimens fan-out (up to 4 serial RPCs + a
// trailing GetAttr → 1 RPC). Mutating — the request_id is allocated ONCE outside
// retryOp so all attempts within the same session hit the server's
// idempotency cache; classPathMutation stops the retry on a session change.
// On success the reply's final attrs are returned, so callers skip the
// trailing Stat. A nil Attr with proto.FsError_FS_OK means the server omitted the
// attrs (its post-apply stat failed); callers fall back to Stat.
func (b *BackendClient) SetAttr(ctx context.Context, path string, in backend.SetAttrIn) (*backend.Attr, proto.FsError) {
	// ftruncate/futimens/chmod must not be overtaken by buffered writes that
	// were acked earlier (a later flush would resurrect truncated bytes or
	// bump mtime past the requested value).
	b.drainPathWriters(ctx, path)
	res, st := mutatePath(b, ctx, "SetAttr",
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
			}, grpc.WaitForReady(true))
		},
		func(r *proto.SetAttrReply) proto.FsError { return r.Status },
		zap.String("path", path),
	)
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	b.applyGrant(res.GetGrant())
	return attrFromProto(res.GetAttributes()), proto.FsError_FS_OK
}

// Open opens an existing file. The returned FileHandle is a
// *grpcFileHandle holding fd + session + per-file knobs.
func (b *BackendClient) Open(ctx context.Context, path string, flags uint32) (backend.FileHandle, proto.FsError) {
	// classFdOp: Open establishes an fd. On a session-id change that fd would be
	// dead/leaked on the (new) server session, so retryOp stops retrying. The
	// request_id is allocated OUTSIDE retryOp so same-session retries dedup
	// against the server's Open idempotency cache. Path-level timeout (MetaTimeout).
	caller := callerFromCtx(ctx)
	requestID := uuid.NewString()
	res, err := retryOp(b.client, ctx, "Open", classFdOp, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.OpenReply, error) {
			return b.client.File().Open(ctx, &proto.OpenRequest{
				Volume:    b.volume,
				Caller:    caller,
				Path:      path,
				Flags:     flags,
				SessionId: b.client.SessionID(),
				RequestId: requestID,
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: Open", zap.String("path", path), zap.Error(err))
		return nil, statusFromRPCError(err)
	}
	if res.Status != proto.FsError_FS_OK {
		return nil, res.Status
	}
	return b.newFileHandle(
		b.client, b.volume, path, res.Fd, flags, caller,
		b.client.IOTimeout(), b.client.SessionID(), b.client.BootEpoch(),
		b.perFileConfig(),
	), proto.FsError_FS_OK
}

// Create creates a new file. When CreateReply carries an Attributes field the
// mapped *Attr is returned so the node can populate the kernel's EntryOut
// without a follow-up Stat RPC. A nil Attr is returned when the server omits
// Attributes (older servers); in that case the node adapter falls back to Stat.
func (b *BackendClient) Create(ctx context.Context, parent, name string, flags, mode uint32) (backend.FileHandle, *backend.Attr, proto.FsError) {
	path := joinPath(parent, name)
	// classPathMutation: Create mutates the namespace, so a session-id change
	// makes a replay unsafe (the new session's idempotency cache is empty —
	// replay could surface a spurious EEXIST). The request_id is allocated
	// OUTSIDE retryOp so same-session retries dedup against the server cache
	// (like mutatePath). Path-level timeout (MetaTimeout).
	caller := callerFromCtx(ctx)
	requestID := uuid.NewString()
	res, err := retryOp(b.client, ctx, "Create", classPathMutation, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.CreateReply, error) {
			return b.client.File().Create(ctx, &proto.CreateRequest{
				Volume:     b.volume,
				Caller:     caller,
				Path:       path,
				Flags:      flags,
				Mode:       mode,
				SessionId:  b.client.SessionID(),
				RequestId:  requestID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: Create", zap.String("path", path), zap.Error(err))
		return nil, nil, statusFromRPCError(err)
	}
	if res.Status != proto.FsError_FS_OK {
		return nil, nil, res.Status
	}
	b.applyGrant(res.GetGrant())
	fh := b.newFileHandle(
		b.client, b.volume, path, res.Fd, flags, caller,
		b.client.IOTimeout(), b.client.SessionID(), b.client.BootEpoch(),
		b.perFileConfig(),
	)
	return fh, attrFromProto(res.Attributes), proto.FsError_FS_OK
}

// Read satisfies a FUSE read from the readahead window where possible,
// falling to the live streaming RPC for whatever the window does not
// cover. Three shapes:
//
//   - full coverage: served entirely from ready prefetch chunks;
//   - partial prefix: the covered prefix comes from cache and ONLY the
//     uncovered tail is fetched live, so the warm prefetch is not wasted
//     yet the FUSE read is never short (the kernel treats a short read
//     as EOF);
//   - miss: the whole range is fetched live (readLive), exactly the
//     pre-readahead path.
func (b *BackendClient) Read(ctx context.Context, fh backend.FileHandle, off int64, dest []byte) (int, proto.FsError) {
	h := resolveHandle(fh)
	if h == nil {
		return 0, proto.FsError_FS_EBADF
	}
	// Read-your-writes across fds: buffered small writes on this path were
	// already acked to the kernel, so they must reach the server first.
	b.drainPathWriters(ctx, h.path.Get())
	if h.readahead != nil {
		n, full := h.readahead.Serve(dest, off)
		if full {
			for _, prefetchOff := range h.readahead.Observe(off, n) {
				b.spawnPrefetch(h, prefetchOff)
			}
			return n, proto.FsError_FS_OK
		}
		if n > 0 {
			// Prefix came from cache; fetch ONLY the tail live so the FUSE
			// read is never short (kernel treats a short read as EOF). If
			// the tail fetch fails the prefix is discarded — the kernel
			// must not see a short/garbled read, and the error status maps
			// cleanly on its own. A tail shorter than requested is fine:
			// that only happens at EOF (the stream ends early), where a
			// short combined result n+m truthfully signals EOF.
			m, st := b.readLive(ctx, h, off+int64(n), dest[n:])
			if st != proto.FsError_FS_OK {
				return 0, st
			}
			// One Observe for the combined cache+live extent: keeps the
			// sequential detector keyed on the true cursor and lets
			// eviction drop any in-flight chunk the live tail covered
			// (see Observe's doc on combined reads).
			for _, prefetchOff := range h.readahead.Observe(off, n+m) {
				b.spawnPrefetch(h, prefetchOff)
			}
			return n + m, proto.FsError_FS_OK
		}
	}
	n, st := b.readLive(ctx, h, off, dest)
	if st != proto.FsError_FS_OK {
		return 0, st
	}
	if h.readahead != nil {
		for _, prefetchOff := range h.readahead.Observe(off, n) {
			b.spawnPrefetch(h, prefetchOff)
		}
	}
	return n, proto.FsError_FS_OK
}

// readLive consumes the server-streaming Read RPC, accumulating frames
// into dest in order. Shared by the readahead miss path and the
// partial-prefix tail fetch. Mirrors GrpcFile.Read verbatim — the only
// differences are the FileHandle boundary and the (int, proto.FsError)
// return shape. A clean stream end before dest is full returns the short
// count with proto.FsError_FS_OK (EOF); a non-OK status returns (0, status).
//
// Idempotent: each retry attempt opens a fresh stream; no request_id.
func (b *BackendClient) readLive(ctx context.Context, h *grpcFileHandle, off int64, dest []byte) (int, proto.FsError) {
	// classFdOp: server-streaming Read. WaitForReady parks the stream-open on a
	// CONNECTING channel instead of burning retry attempts on instant
	// Unavailable; the per-attempt deadline still bounds the wait. On a session
	// change the fd is dead, so retryOp stops retrying.
	res, err := retryOp(h.client, ctx, "Read", classFdOp, h.ioTimeout, func(ctx context.Context) (readResult, error) {
		if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
			return readResult{}, errFromStatus(st)
		}
		snap := h.state.Load()
		dataClient, releaseConn := h.client.DataFileClient()
		defer releaseConn()
		stream, err := dataClient.Read(ctx, &proto.ReadRequest{
			Volume:    h.volume,
			Fd:        snap.fd,
			Offset:    off,
			Size:      uint32(len(dest)),
			SessionId: snap.sessionID,
		}, grpc.WaitForReady(true))
		if err != nil {
			return readResult{}, err
		}
		out := readResult{status: proto.FsError_FS_OK}
		for {
			frame, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				return out, nil
			}
			if recvErr != nil {
				return readResult{}, recvErr
			}
			if st := frame.GetStatus(); st != proto.FsError_FS_OK {
				out.status = st
				return out, nil
			}
			data := frame.GetData()
			if len(data) == 0 {
				// Terminal OK frame: server signalled clean end-of-stream.
				continue
			}
			if out.written+len(data) > len(dest) {
				return readResult{}, errors.New("server sent more bytes than requested")
			}
			copy(dest[out.written:], data)
			out.written += len(data)
		}
	})
	if err != nil {
		log.Log.Error("error in call: Read", zap.String("path", h.path.Get()), zap.Error(err))
		return 0, fdOpStatus(err)
	}
	if res.status != proto.FsError_FS_OK {
		return 0, res.status
	}
	return res.written, proto.FsError_FS_OK
}

// spawnPrefetch launches doPrefetch in a goroutine tracked by the handle's
// WaitGroup so Release can wait for in-flight prefetches. It is a no-op once
// Release has begun: the released flag is flipped under prefetchMu before
// Release calls Wait, which guarantees no WaitGroup.Add can race the Wait
// (the documented Add/Wait discipline).
func (b *BackendClient) spawnPrefetch(h *grpcFileHandle, off int64) {
	h.prefetchMu.Lock()
	if h.released {
		h.prefetchMu.Unlock()
		return
	}
	h.prefetchWG.Add(1)
	h.prefetchMu.Unlock()
	go func() {
		defer h.prefetchWG.Done()
		b.doPrefetch(h, off)
	}()
}

// doPrefetch issues a streaming Read for the next chunk and parks the
// result in the readahead ring on success. Runs under h.lifeCtx so
// Release cancels in-flight prefetches. Errors are swallowed — the next
// synchronous Read will refetch if the ring is empty.
func (b *BackendClient) doPrefetch(h *grpcFileHandle, off int64) {
	if h.readahead == nil {
		return
	}
	chunk := h.readahead.chunkSize
	ctx, cancel := context.WithTimeout(h.lifeCtx, h.ioTimeout)
	defer cancel()
	if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
		return // prefetch errors are swallowed; next synchronous Read will refetch
	}
	st := h.state.Load()
	dataClient, releaseConn := h.client.DataFileClient()
	defer releaseConn()
	stream, err := dataClient.Read(ctx, &proto.ReadRequest{
		Volume:    h.volume,
		Fd:        st.fd,
		Offset:    off,
		Size:      uint32(chunk),
		SessionId: st.sessionID,
	})
	if err != nil {
		log.Log.Debug("readahead prefetch: stream open failed", zap.String("path", h.path.Get()), zap.Int64("offset", off), zap.Error(err))
		return
	}
	buf := make([]byte, chunk)
	written := 0
	for {
		frame, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			log.Log.Debug("readahead prefetch: stream recv failed", zap.String("path", h.path.Get()), zap.Int64("offset", off), zap.Error(recvErr))
			return
		}
		if st := frame.GetStatus(); st != proto.FsError_FS_OK {
			log.Log.Debug("readahead prefetch: server returned non-OK status", zap.String("path", h.path.Get()), zap.Int64("offset", off), zap.Stringer("status", st))
			return
		}
		data := frame.GetData()
		if len(data) == 0 {
			continue
		}
		if written+len(data) > len(buf) {
			return
		}
		copy(buf[written:], data)
		written += len(data)
	}
	if written == 0 {
		return
	}
	h.readahead.Store(off, buf[:written])
}

// streamingWrite issues a single server-streaming Write RPC for data at
// off, stamped with the caller-supplied requestID. requestID flows
// through every retry attempt unchanged so the server's per-session
// idempotency LRU short-circuits the replay on the second attempt. The
// retry closure re-opens the stream from scratch on each attempt.
//
// Frame 1 carries the header (volume, fd, session_id, request_id,
// offset) plus the first writeFrameSizeBytes of data. Subsequent frames
// carry only the data slice.
func (b *BackendClient) streamingWrite(h *grpcFileHandle, data []byte, off int64, requestID string) (uint32, proto.FsError) {
	// classFdOp: client-streaming Write. requestID is allocated by the caller
	// (outside this retry) so every attempt replays the same id and the server's
	// idempotency LRU short-circuits the duplicate — the load-bearing Phase-1d
	// guard. This path runs off context.Background() (detached from the FUSE op
	// ctx), passed to retryOp as the fuseCtx arg; retryOp derives each attempt's
	// own deadline + lifetime cancellation from it. WaitForReady parks the
	// stream-open on a CONNECTING channel instead of burning retry attempts on
	// instant Unavailable; the per-attempt deadline still bounds the wait.
	res, err := retryOp(h.client, context.Background(), "Write", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.WriteReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			dataClient, releaseConn := h.client.DataFileClient()
			defer releaseConn()
			stream, err := dataClient.Write(ctx, grpc.WaitForReady(true))
			if err != nil {
				return nil, err
			}
			first := writeFrameSizeBytes
			if first > len(data) {
				first = len(data)
			}
			// Delegation is stamped on the header (first) frame only; data-only
			// frames carry no header fields. See DelegationHook for context.
			header := &proto.WriteFrame{
				Volume:     h.volume,
				Fd:         snap.fd,
				SessionId:  snap.sessionID,
				RequestId:  requestID,
				Offset:     off,
				Data:       data[:first],
				Delegation: b.delegationReq(),
			}
			if sendErr := stream.Send(header); sendErr != nil {
				return nil, sendErr
			}
			for sent := first; sent < len(data); {
				end := sent + writeFrameSizeBytes
				if end > len(data) {
					end = len(data)
				}
				if sendErr := stream.Send(&proto.WriteFrame{Data: data[sent:end]}); sendErr != nil {
					return nil, sendErr
				}
				sent = end
			}
			return stream.CloseAndRecv()
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: Write", zap.String("path", h.path.Get()), zap.Error(err))
		return 0, fdOpStatus(err)
	}
	b.applyGrant(res.GetGrant())
	return res.Written, res.Status
}

// Write proxies a FUSE Write to the server-streaming Write RPC.
//
// When per-fd write coalescing is enabled (the handle was wrapped in a
// walHandle at Open/Create time), small contiguous writes accumulate up to the
// WriteCoalesceBytes threshold and are returned as successful to FUSE
// optimistically — durability is established on Flush. Big writes (len(data) >=
// threshold) bypass the buffer: pending bytes are drained first to preserve
// on-disk order. The walHandle owns the coalescer, dirty flag, and sticky
// write-back error; see wal_handle.go.
//
// When coalescing is disabled the handle is a raw *grpcFileHandle and the write
// passes straight through to the streaming Write RPC.
func (b *BackendClient) Write(ctx context.Context, fh backend.FileHandle, off int64, data []byte) (uint32, proto.FsError) {
	// Fast path: coalescing handle (most production paths).
	if wh := resolveWalHandle(fh); wh != nil {
		return wh.write(data, off)
	}
	// Non-coalescing: raw grpcFileHandle pass-through.
	h := resolveHandle(fh)
	if h == nil {
		return 0, proto.FsError_FS_EBADF
	}
	return b.streamingWrite(h, data, off, uuid.NewString())
}

// Release closes the open file. Cancels lifeCtx first so any in-flight
// prefetch goroutine bails out, WAITS for those goroutines to finish, then
// handles coalescer drain + sticky write-back error (via walHandle.release when
// coalescing is enabled), then issues the server-side Release RPC. Always
// proceeds to the server-side Release even if drain fails.
func (b *BackendClient) Release(ctx context.Context, fh backend.FileHandle) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	// Stop new prefetch spawns before waiting; see spawnPrefetch for the
	// Add/Wait discipline.
	h.prefetchMu.Lock()
	h.released = true
	h.prefetchMu.Unlock()
	if h.lifeCancel != nil {
		h.lifeCancel()
	}
	h.prefetchWG.Wait()
	// Coalescing state lives on walHandle when enabled. Drain + sticky-error
	// logging is delegated there so the ordering (takeWriteErr → log → drain →
	// log) is preserved. When no walHandle is present (coalescing disabled)
	// there is no coalescer state to drain.
	if wh := resolveWalHandle(fh); wh != nil {
		wh.release()
		b.unregisterWriter(wh)
	}
	b.open.Remove(h.path)
	// classFdOp: a duplicate Release of an already-closed fd is benign, so
	// transient errors retry within the session; a session change makes the fd
	// (and its server-side resources) gone already, so retryOp stops.
	_, err := retryOp(h.client, ctx, "Release", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.ReleaseReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.Release(ctx, &proto.ReleaseRequest{
				Volume:    h.volume,
				Fd:        snap.fd,
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: Release", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	return proto.FsError_FS_OK
}

// Flush drains the coalescer in memory and fuses the pending write with
// the flush into a single WriteAndFlush RPC (one RTT instead of the
// previous two: streaming Write + Flush). If the handle is clean (nothing
// written since the last successful Flush) the RPC is skipped entirely.
//
// When coalescing is enabled, the handle is a *walHandle and all coalescing
// state (coalescer, dirty, sticky write-back error) lives there; Flush
// delegates to walHandle.flush which preserves the exact pre-refactor
// semantics. When coalescing is disabled the handle is a raw *grpcFileHandle
// and Flush skips directly to the WriteAndFlush RPC (which is a no-op because
// there can be no pending coalesced bytes on a non-coalescing handle that is
// still "dirty" — in practice non-coalescing handles don't set dirty, so the
// RPC is never issued; this path is kept for completeness).
//
// reply.FinalAttr is returned by the server but unused at the client;
// FUSE FLUSH carries no attributes back to the kernel. Available for
// future cache integration.
func (b *BackendClient) Flush(ctx context.Context, fh backend.FileHandle) proto.FsError {
	// Coalescing path: delegate to walHandle which owns dirty/coalescer/err.
	if wh := resolveWalHandle(fh); wh != nil {
		return wh.flush(ctx)
	}
	// Non-coalescing: no coalescer, no dirty flag, no sticky error.
	// A raw grpcFileHandle flush is always clean.
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	return proto.FsError_FS_OK
}

// writeAndFlushImpl is the leaf primitive for the fused WriteAndFlush RPC.
// It is called by walHandle.flush (via WriteDrain.Drain → leafFlush) so the
// one-RTT fusion is preserved through the seam. Idempotent: the requestID is
// generated once outside any retry by the caller (walHandle.flush) so every
// retry attempt carries the same id for server-side idempotency dedup.
func (b *BackendClient) writeAndFlushImpl(ctx context.Context, h *grpcFileHandle, data []byte, offset int64, requestID string) proto.FsError {
	// classFdOp: WriteAndFlush is idempotent (same fd/offset/data replayed) so
	// transient errors retry within the session; a session change kills the fd
	// and stops the retry.
	res, err := retryOp(h.client, ctx, "WriteAndFlush", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.WriteAndFlushReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.WriteAndFlush(ctx, &proto.WriteAndFlushRequest{
				Volume:    h.volume,
				Fd:        snap.fd,
				SessionId: snap.sessionID,
				RequestId: requestID,
				Offset:    offset,
				Data:      data,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: WriteAndFlush", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	return res.Status
}

// Fsync drains coalesced writes then issues the server-side Fsync RPC.
// Idempotent — routed through retryOp (classFdOp) for the same reason as Flush
// (a second Fsync against an already-synced fd is a no-op).
func (b *BackendClient) Fsync(ctx context.Context, fh backend.FileHandle, flags int64) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	// Surface any sticky write-back error from a lost coalesced flush before
	// draining/syncing — same durability-boundary contract as Flush. When
	// coalescing is enabled (walHandle), fsyncPrep does takeWriteErr + drain.
	var covered uint64
	if wh := resolveWalHandle(fh); wh != nil {
		var st proto.FsError
		if covered, st = wh.fsyncPrep(); st != proto.FsError_FS_OK {
			return st
		}
	}
	// classFdOp: a second Fsync against an already-synced fd is a no-op, so
	// transient errors retry within the session; a session change kills the fd.
	res, err := retryOp(h.client, ctx, "Fsync", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.FsyncReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.Fsync(ctx, &proto.FsyncRequest{
				Volume:    h.volume,
				Fd:        snap.fd,
				Flags:     flags,
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: Fsync", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	st := res.Status
	if st == proto.FsError_FS_OK {
		if wh := resolveWalHandle(fh); wh != nil {
			wh.markClean(covered)
		}
	}
	return st
}

// Allocate proxies fallocate(2) to the server. classFdOp: within a session a
// replayed fallocate with identical (fd, off, size, mode) is a no-op, so a
// transient error retries; on a session change the fd is dead and retryOp
// stops. No request_id stamp — same-args replay is naturally idempotent.
func (b *BackendClient) Allocate(ctx context.Context, fh backend.FileHandle, off, size uint64, mode uint32) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	// Drain coalesced writes first: a buffered write landing AFTER a punch-hole
	// / zero-range / collapse would resurrect or shift bytes the caller
	// already removed (same ordering rule as Fsync and CopyFileRange).
	if st := b.coalescerDrainFor(fh); st != proto.FsError_FS_OK {
		return st
	}
	res, err := retryOp(h.client, ctx, "Allocate", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.AllocateReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.Allocate(ctx, &proto.AllocateRequest{
				Volume:     h.volume,
				Caller:     callerFromCtx(ctx),
				Fd:         snap.fd,
				Path:       h.path.Get(),
				Off:        off,
				Size:       size,
				Mode:       mode,
				SessionId:  snap.sessionID,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: Allocate", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	if res.Status == proto.FsError_FS_OK {
		b.applyGrant(res.GetGrant())
	}
	return res.Status
}

// CopyFileRange asks the server to copy length bytes from fhIn@offIn to
// fhOut@offOut entirely server-side. Pending coalesced writes on BOTH
// handles are drained first (same reason Fsync drains: the server must
// see current bytes).
//
// Routed through retryOp (classFdOp) — transient Unavailable / DeadlineExceeded
// are safe to retry because the server caches the full reply (bytes_copied) by
// request_id: a replay returns the cached count without re-executing the copy.
// classFdOp stops retrying on a session change (fd is dead) — the correct class
// for any op that holds a server-side fd.
func (b *BackendClient) CopyFileRange(ctx context.Context, fhIn backend.FileHandle, offIn uint64, fhOut backend.FileHandle, offOut uint64, length, flags uint64) (uint64, proto.FsError) {
	src := resolveHandle(fhIn)
	dst := resolveHandle(fhOut)
	if src == nil || dst == nil {
		return 0, proto.FsError_FS_EBADF
	}
	if st := b.coalescerDrainFor(fhIn); st != proto.FsError_FS_OK {
		return 0, st
	}
	if st := b.coalescerDrainFor(fhOut); st != proto.FsError_FS_OK {
		return 0, st
	}
	// requestID is generated once outside the closure so every retry attempt
	// carries the same id; the server's idempotency cache short-circuits the
	// replay without re-executing the copy.
	requestID := uuid.NewString()
	caller := callerFromCtx(ctx)
	res, err := retryOp(dst.client, ctx, "CopyFileRange", classFdOp, dst.ioTimeout,
		func(ctx context.Context) (*proto.CopyFileRangeReply, error) {
			if st := src.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			if st := dst.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			stSrc := src.state.Load()
			stDst := dst.state.Load()
			return dst.fileClient.CopyFileRange(ctx, &proto.CopyFileRangeRequest{
				Volume:    dst.volume,
				Caller:    caller,
				FdIn:      stSrc.fd,
				PathIn:    src.path.Get(),
				OffIn:     offIn,
				FdOut:     stDst.fd,
				PathOut:   dst.path.Get(),
				OffOut:    offOut,
				Length:    length,
				Flags:     flags,
				SessionId: stDst.sessionID,
				RequestId: requestID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: CopyFileRange", zap.String("path", dst.path.Get()), zap.Error(err))
		return 0, fdOpStatus(err)
	}
	st := res.Status
	if st == proto.FsError_FS_OK && res.BytesCopied > 0 {
		// Mark the destination dirty so close() still triggers a Flush.
		// Dirty state lives on walHandle when coalescing is enabled.
		if wh := resolveWalHandle(fhOut); wh != nil {
			wh.markDirty()
		}
	}
	return res.BytesCopied, st
}

// Lseek probes hole geometry on the server fd. Idempotent — retried.
// The coalescer is drained first so pending writes shape the answer.
// FGetAttr is fstat on the open handle (see backend.FileSystemBackend).
func (b *BackendClient) FGetAttr(ctx context.Context, fh backend.FileHandle) (*backend.Attr, proto.FsError) {
	h := resolveHandle(fh)
	if h == nil {
		return nil, proto.FsError_FS_EBADF
	}
	if st := b.coalescerDrainFor(fh); st != proto.FsError_FS_OK {
		return nil, st // buffered writes first: the size must include them
	}
	res, err := retryOp(h.client, ctx, "FGetAttr", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.FGetAttrReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.FGetAttr(ctx, &proto.FGetAttrRequest{
				Volume:    h.volume,
				Caller:    callerFromCtx(ctx),
				Fd:        snap.fd,
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: FGetAttr", zap.String("path", h.path.Get()), zap.Error(err))
		return nil, fdOpStatus(err)
	}
	if res.Status != proto.FsError_FS_OK {
		return nil, res.Status
	}
	return attrFromProto(res.GetAttributes()), proto.FsError_FS_OK
}

// FSetAttr is fchmod/fchown/ftruncate/futimens on the open handle. Same
// valid-bit contract as SetAttr; retried like other fd ops (the result is the
// same however often it is applied).
func (b *BackendClient) FSetAttr(ctx context.Context, fh backend.FileHandle, in backend.SetAttrIn) (*backend.Attr, proto.FsError) {
	h := resolveHandle(fh)
	if h == nil {
		return nil, proto.FsError_FS_EBADF
	}
	if st := b.coalescerDrainFor(fh); st != proto.FsError_FS_OK {
		return nil, st // an ftruncate must not be overtaken by earlier buffered writes
	}
	res, err := retryOp(h.client, ctx, "FSetAttr", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.FSetAttrReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.FSetAttr(ctx, &proto.FSetAttrRequest{
				Volume:    h.volume,
				Caller:    callerFromCtx(ctx),
				Fd:        snap.fd,
				Valid:     in.Valid & setAttrValidMask,
				Mode:      in.Mode,
				Uid:       in.Uid,
				Gid:       in.Gid,
				Size:      in.Size,
				Atime:     timeToFileTime(in.Atime),
				Mtime:     timeToFileTime(in.Mtime),
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: FSetAttr", zap.String("path", h.path.Get()), zap.Error(err))
		return nil, fdOpStatus(err)
	}
	if res.Status != proto.FsError_FS_OK {
		return nil, res.Status
	}
	return attrFromProto(res.GetAttributes()), proto.FsError_FS_OK
}

func (b *BackendClient) Lseek(ctx context.Context, fh backend.FileHandle, offset uint64, whence uint32) (uint64, proto.FsError) {
	h := resolveHandle(fh)
	if h == nil {
		return 0, proto.FsError_FS_EBADF
	}
	if st := b.coalescerDrainFor(fh); st != proto.FsError_FS_OK {
		return 0, st
	}
	// classFdOp: Lseek is a pure hole-geometry probe (idempotent), so transient
	// errors retry within the session; a session change kills the fd.
	res, err := retryOp(h.client, ctx, "Lseek", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.LseekReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.Lseek(ctx, &proto.LseekRequest{
				Volume:    h.volume,
				Caller:    callerFromCtx(ctx),
				Fd:        snap.fd,
				Path:      h.path.Get(),
				Offset:    offset,
				Whence:    fsconv.WhenceToProto(int32(whence)),
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: Lseek", zap.String("path", h.path.Get()), zap.Error(err))
		return 0, fdOpStatus(err)
	}
	return res.Offset, res.Status
}

// GetLk queries the lock state for a region of the file. classFdOp: a lock-state
// query is a pure read, idempotent within the session, so a transient error
// retries; on a session change the fd (and its locks) are gone and retryOp stops
// — so a missed reply can't leave us reasoning about a phantom lock on a dead fd.
func (b *BackendClient) GetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32, out *backend.FileLock) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	res, err := retryOp(h.client, ctx, "GetLk", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.GetLkReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.GetLk(ctx, &proto.GetLkRequest{
				Volume:    h.volume,
				Fd:        snap.fd,
				Owner:     owner,
				Flags:     flags,
				Lk:        &proto.FileLock{Start: lk.Start, End: lk.End, Typ: fsconv.LockTypeToProto(lk.Typ), Pid: lk.Pid},
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: GetLk", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	if res.Lk != nil {
		*out = backend.FileLock{Start: res.Lk.Start, End: res.Lk.End, Typ: fsconv.LockTypeFromProto(res.Lk.Typ), Pid: res.Lk.Pid}
	}
	return res.Status
}

// SetLk attempts a non-blocking lock acquisition (fcntl(F_SETLK)). classFdOp:
// re-applying the same (owner, region, type) lock on the same fd within the
// session is idempotent, so a transient error retries; a session change kills
// the fd (and any locks it held) and retryOp stops — see GetLk.
func (b *BackendClient) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	res, err := retryOp(h.client, ctx, "SetLk", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.SetLkReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.SetLk(ctx, &proto.SetLkRequest{
				Volume:    h.volume,
				Fd:        snap.fd,
				Owner:     owner,
				Flags:     flags,
				Lk:        &proto.FileLock{Start: lk.Start, End: lk.End, Typ: fsconv.LockTypeToProto(lk.Typ), Pid: lk.Pid},
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: SetLk", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	return res.Status
}

// SetLkw attempts a blocking lock acquisition (fcntl(F_SETLKW)). Not routed
// through retryOp: the blocking wait must stay cancellable (see the inline note
// below) rather than be detached and retried.
func (b *BackendClient) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	// SetLkw is a BLOCKING lock acquisition (F_SETLKW): keep it cancellable so
	// a signal can interrupt a stuck wait, rather than detaching it from the
	// caller's cancellation the way retryOp does for every other op.
	ctx2, cancel := context.WithTimeout(ctx, h.ioTimeout)
	defer cancel()
	if reclaimSt := h.reclaimIfStale(ctx2); reclaimSt != proto.FsError_FS_OK {
		return reclaimSt
	}
	snap := h.state.Load()
	res, err := h.fileClient.SetLkw(ctx2, &proto.SetLkwRequest{
		Volume:    h.volume,
		Fd:        snap.fd,
		Owner:     owner,
		Flags:     flags,
		Lk:        &proto.FileLock{Start: lk.Start, End: lk.End, Typ: fsconv.LockTypeToProto(lk.Typ), Pid: lk.Pid},
		SessionId: snap.sessionID,
	})
	if err != nil {
		log.Log.Error("error in call: SetLkw", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	return res.Status
}

// fdState is the immutable (server fd, session id, boot epoch) triple a
// grpcFileHandle currently targets. reclaimIfStale swaps a fresh *fdState in
// atomically so concurrent fd-ops read a consistent, current triple without
// locking.
type fdState struct {
	fd        uint64
	sessionID string
	epoch     string // server boot epoch this fd was opened/reopened against
}

// grpcFileHandle is the per-fd state returned by Open/Create. It mirrors
// the legacy GrpcFile minus the nodefs.File embedding — the FUSE adapter
// for the new go-fuse v2 fs.* node interface lives in node.go (Task 3).
type grpcFileHandle struct {
	// client is the live gRPC client the fd was opened against. fd-ops route
	// their retryable unary calls through retryOp(h.client, ...): the handle
	// needs the live client (not just the proto.RpcFileClient) so retryOp can
	// read the current SessionID()/RetryWindow()/Lifetime() — the session-change
	// guard that makes classFdOp retries safe. fileClient is retained as a
	// convenience accessor (== client.File()).
	client     grpcclient.Client
	fileClient proto.RpcFileClient
	volume     string
	// path is the file's CURRENT path (moved by renames while open).
	path *backend.LivePath
	// state is the (fd, sessionID) pair this handle currently targets, swapped
	// atomically by reclaimIfStale after a server restart. reopenMu still
	// serializes the reopen itself (one Open per restart).
	state atomic.Pointer[fdState]
	// reopenFlags are the access-mode + O_APPEND flags to use when reclaiming
	// this handle after a server restart (creation/trunc flags stripped). Set
	// once at construction; never mutated.
	reopenFlags uint32
	// reopenCaller is the wire identity that originally opened this handle.
	// Reclaim reopens with this identity (not the triggering op's caller) so a
	// reopen from a detached context — e.g. the streaming-write retry loop —
	// still binds the correct principal in non-squash volume modes.
	reopenCaller *proto.Caller
	// reopenMu serializes reclaimIfStale so concurrent fd-ops on this handle
	// reopen the server fd exactly once. It guards the state pointer swap.
	reopenMu  sync.Mutex
	ioTimeout time.Duration
	// readahead is non-nil when readahead is enabled for this fd.
	readahead *Readahead
	// lifeCtx is cancelled by Release so any in-flight prefetch goroutine
	// returns promptly instead of holding the file open on the server
	// past the FUSE close.
	lifeCtx    context.Context
	lifeCancel context.CancelFunc
	// prefetchWG tracks in-flight prefetch goroutines so Release can wait
	// for them after cancelling lifeCtx. prefetchMu guards released, which
	// is flipped before Release waits so no Add can race the Wait.
	prefetchWG sync.WaitGroup
	prefetchMu sync.Mutex
	released   bool
}

// Path returns the path this handle was opened against.
func (h *grpcFileHandle) Path() string { return h.path.Get() }

// Unwrap returns the receiver: *grpcFileHandle is the leaf in any
// FileHandle decorator chain. resolveHandle relies on the self-unwrap
// invariant to terminate its walk.
func (h *grpcFileHandle) Unwrap() backend.FileHandle { return h }

// resolveHandle walks the FileHandle.Unwrap chain looking for the
// *grpcFileHandle leaf. Returns nil if no such leaf exists in the chain
// (the per-fd op then fails fast with EBADF). The walk terminates when
// a handle returns itself from Unwrap (leaf marker).
func resolveHandle(fh backend.FileHandle) *grpcFileHandle {
	cur := fh
	for cur != nil {
		if h, ok := cur.(*grpcFileHandle); ok {
			return h
		}
		next := cur.Unwrap()
		if next == cur {
			// Self-unwrap on a non-*grpcFileHandle: leaf with no gRPC
			// handle behind it. Nothing more we can do.
			return nil
		}
		cur = next
	}
	return nil
}

// newGrpcFileHandle constructs a grpcFileHandle bound to fd on the named
// volume. client is the live gRPC client (the handle derives fileClient from
// client.File() and routes fd-op retries through it). cfg bundles the per-file
// knobs: ReadaheadChunkBytes of 0 disables the readahead path entirely;
// otherwise prefetches arm after ReadaheadThreshold strictly-sequential reads.
//
// Write coalescing is NOT configured here. Open/Create wrap the returned leaf
// in a walHandle (see wal_handle.go) when WriteCoalesceBytes > 0, so the
// coalescer, dirty flag, and sticky write-back error live on walHandle.
func newGrpcFileHandle(
	client grpcclient.Client,
	volume, path string,
	fd uint64,
	flags uint32,
	caller *proto.Caller,
	ioTimeout time.Duration,
	sessionID string,
	epoch string,
	cfg grpcclient.PerFileConfig,
) *grpcFileHandle {
	ctx, cancel := context.WithCancel(context.Background())
	h := &grpcFileHandle{
		client:       client,
		fileClient:   client.File(),
		volume:       volume,
		path:         backend.NewLivePath(path),
		reopenFlags:  sanitizeReopenFlags(flags),
		reopenCaller: caller,
		ioTimeout:    ioTimeout,
		lifeCtx:      ctx,
		lifeCancel:   cancel,
	}
	h.state.Store(&fdState{fd: fd, sessionID: sessionID, epoch: epoch})
	if cfg.ReadaheadChunkBytes > 0 && cfg.ReadaheadThreshold > 0 {
		h.readahead = NewReadahead(cfg.ReadaheadChunkBytes, cfg.ReadaheadThreshold, cfg.ReadaheadWindow)
	}
	return h
}

// newFileHandle constructs a backend.FileHandle for fd. The leaf grpcFileHandle
// is always wrapped in a walHandle: this ensures dirty-tracking, sticky
// write-back error, and (when WriteCoalesceBytes > 0) coalescing state live on
// walHandle regardless of the coalescing config. With threshold == 0 the
// walHandle has no WriteCoalescer and write() passes straight through to
// streamingWrite, matching the original non-coalescing path exactly.
func (b *BackendClient) newFileHandle(
	client grpcclient.Client,
	volume, path string,
	fd uint64,
	flags uint32,
	caller *proto.Caller,
	ioTimeout time.Duration,
	sessionID string,
	epoch string,
	cfg grpcclient.PerFileConfig,
) backend.FileHandle {
	leaf := newGrpcFileHandle(client, volume, path, fd, flags, caller, ioTimeout, sessionID, epoch, cfg)
	wh := newWalHandle(b, leaf, cfg.WriteCoalesceBytes, b.writeDrain)
	b.open.Add(leaf.path)
	b.registerWriter(wh)
	return wh
}
