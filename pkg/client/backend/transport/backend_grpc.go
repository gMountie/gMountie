// Package transport is the gRPC leaf of the client backend stack:
// BackendClient implements FileSystemBackend against the server.
//
//   - backend_grpc.go: BackendClient, options, shared helpers
//   - namespace.go:    path-level ops (stat, listing, xattrs, mkdir/rename/...)
//   - file_io.go:      fd ops (open/create, streaming Read/Write, fsync, ...)
//   - locks.go:        POSIX lock RPCs
//   - handle.go:       the per-fd handle (grpcFileHandle)
//   - wal_handle.go:   per-fd write coalescing; retry.go: windowed retryOp
package transport

import (
	"context"
	"sync"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	fserr "go.gmountie.dev/gmountie/pkg/common/fserr"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/pkg/errors"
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
	// writeDrain is the optional WAL drain. nil (the default) writes
	// straight to the wire (writeDrainToWire).
	// Set via WithWriteDrain.
	writeDrain WriteDrain

	// writers indexes the open handles that buffer something by path: a
	// Read/SetAttr drains other fds' acked-but-buffered writes first
	// (drainPathWriters), and a change drops what others have read ahead.
	writersMu sync.Mutex
	writers   map[string]map[*walHandle]struct{}
	// writersOf is writers by file, where known: a file can be open under
	// several names, or under one it does not have any more.
	writersOf map[backend.FileID]map[*walHandle]struct{}
	releases  releaseLog
	// open tracks every open handle's path so Rename/Unlink move or detach it.
	open backend.OpenPaths
	// reading and writing are the file data under way in each direction.
	reading, writing linkLoad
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
	b := &BackendClient{client: &outageClient{Client: client}, volume: volume}
	for _, opt := range opts {
		opt(b)
	}
	return b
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
		Gen:       p.Generation,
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

// Close is a no-op for BackendClient: the gRPC connection lifetime is
// managed by the caller (grpc.Client). Implements backend.FileSystemBackend.
func (b *BackendClient) Close() error { return nil }

// setAttrValidMask is the set of FATTR_* bits the SetAttr wire contract
// carries (the server applies exactly these; see api/proto/fs.proto). The
// proto pins the same numeric values go-fuse exports, so the bits pass
// through untranslated — but kernel-only bits (FATTR_FH, FATTR_LOCKOWNER,
// FATTR_*_NOW, ...) are masked out here so they can never leak onto the wire.
const setAttrValidMask = backend.FATTR_MODE | backend.FATTR_UID | backend.FATTR_GID |
	backend.FATTR_SIZE | backend.FATTR_ATIME | backend.FATTR_MTIME
