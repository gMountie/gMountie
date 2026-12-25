package transport

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/proto"
)

// fdState is the immutable (server fd, session id, boot epoch) triple a
// grpcFileHandle currently targets. reclaimIfStale swaps a fresh *fdState in
// atomically so concurrent fd-ops read a consistent, current triple without
// locking.
type fdState struct {
	fd        uint64
	sessionID string
	epoch     string         // server boot epoch this fd was opened/reopened against
	id        backend.FileID // the open file (zero = unknown)
}

// grpcFileHandle is the per-fd state returned by Open/Create. The FUSE
// adapter for go-fuse's fs.* node interface lives in fuse/gofuse/node.go.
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
	// locked: a lock was granted through this handle.
	locked atomic.Bool
	// opened are the attributes the open's reply carried (nil = unknown).
	opened *backend.Attr
	// gone: the server lost the fd and could not find the file again.
	gone atomic.Bool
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

// Ino implements backend.InodeHandle.
func (h *grpcFileHandle) FileID() backend.FileID { return h.state.Load().id }

// OpenedAttr implements backend.OpenedAttrHandle.
func (h *grpcFileHandle) OpenedAttr() *backend.Attr { return h.opened }

// Path returns the path this handle was opened against.
func (h *grpcFileHandle) Path() string { return h.path.Get() }

// Unwrap returns the receiver: *grpcFileHandle is the leaf in any
// FileHandle decorator chain. resolveHandle relies on the self-unwrap
// invariant to terminate its walk.
func (h *grpcFileHandle) Unwrap() backend.FileHandle { return h }

// Detached implements the check behind backend.Detached.
func (h *grpcFileHandle) Detached() bool { return h.path.Detached() }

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
// writeImpl, matching the original non-coalescing path exactly.
func (b *BackendClient) newFileHandle(
	client grpcclient.Client,
	volume, path string,
	fd uint64, id backend.FileID,
	flags uint32,
	caller *proto.Caller,
	ioTimeout time.Duration,
	sessionID string,
	epoch string,
	cfg grpcclient.PerFileConfig,
) backend.FileHandle {
	leaf := newGrpcFileHandle(client, volume, path, fd, flags, caller, ioTimeout, sessionID, epoch, cfg)
	leaf.state.Load().id = id // not shared yet
	leaf.path.Of(id)
	wh := newWalHandle(b, leaf, cfg.WriteCoalesceBytes, b.writeDrain)
	b.open.Add(leaf.path)
	b.registerWriter(wh)
	return wh
}
