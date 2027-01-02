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

// Open opens an existing file. The returned FileHandle is a
// *grpcFileHandle holding fd + session + per-file knobs.
func (b *BackendClient) Open(ctx context.Context, path string, flags uint32) (backend.FileHandle, proto.FsError) {
	// classFdOp: Open establishes an fd. On a session-id change that fd would be
	// dead/leaked on the (new) server session, so retryOp stops retrying. The
	// request_id is allocated OUTSIDE retryOp so same-session retries dedup
	// against the server's Open idempotency cache. Path-level timeout (MetaTimeout).
	caller := callerFromCtx(ctx)
	requestID := uuid.NewString()
	var in session // the one the answered attempt was sent in
	res, err := retryOp(b.client, ctx, "Open", classFdOp, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.OpenReply, error) {
			in = currentSession(b.client)
			return b.client.File().Open(ctx, &proto.OpenRequest{
				Volume:    b.volume,
				Caller:    caller,
				Path:      path,
				Flags:     flags,
				SessionId: in.id,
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
	fh := b.newFileHandle(
		b.client, b.volume, path, res.Fd, openedID(res), flags, caller,
		b.client.IOTimeout(), in.id, in.epoch,
		b.perFileConfig(),
	)
	if !b.hasPendingWrites(path, openedID(res)) { // else the server does not know the size yet
		resolveHandle(fh).opened = attrFromProto(res.Attributes)
	}
	return fh, proto.FsError_FS_OK
}

// Create creates a new file. When CreateReply carries an Attributes field the
// mapped *Attr is returned so the node can populate the kernel's EntryOut
// without a follow-up Stat RPC. A nil Attr is returned when the server omits
// Attributes (older servers); in that case the node adapter falls back to Stat.
func (b *BackendClient) Create(ctx context.Context, parent, name string, flags, mode uint32) (backend.FileHandle, *backend.Attr, proto.FsError) {
	path := backend.JoinPath(parent, name)
	// classPathMutation: Create mutates the namespace, so a session-id change
	// makes a replay unsafe (the new session's idempotency cache is empty —
	// replay could surface a spurious EEXIST). The request_id is allocated
	// OUTSIDE retryOp so same-session retries dedup against the server cache
	// (like mutatePath). Path-level timeout (MetaTimeout).
	caller := callerFromCtx(ctx)
	requestID := uuid.NewString()
	var in session // the one the answered attempt was sent in
	res, err := retryOp(b.client, ctx, "Create", classPathMutation, b.client.MetaTimeout(),
		func(ctx context.Context) (*proto.CreateReply, error) {
			in = currentSession(b.client)
			return b.client.File().Create(ctx, &proto.CreateRequest{
				Volume:     b.volume,
				Caller:     caller,
				Path:       path,
				Flags:      flags,
				Mode:       mode,
				SessionId:  in.id,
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
		b.client, b.volume, path, res.Fd, backend.FileID{Ino: res.GetAttributes().GetIno(), Gen: res.GetAttributes().GetGeneration()}, flags, caller,
		b.client.IOTimeout(), in.id, in.epoch,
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
	if st := b.drainFileWriters(ctx, h); st != proto.FsError_FS_OK {
		return 0, st
	}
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
// Idempotent: each retry attempt opens a fresh stream for what is still missing;
// no request_id. A slow line is not a failure: see transfer.
func (b *BackendClient) readLive(ctx context.Context, h *grpcFileHandle, off int64, dest []byte) (int, proto.FsError) {
	// classFdOp: server-streaming Read. WaitForReady parks the stream-open on a
	// CONNECTING channel instead of burning retry attempts on instant
	// Unavailable; the per-attempt deadline still bounds the wait. On a session
	// change the fd is dead, so retryOp stops retrying.
	defer b.reading.begin(readFrameAllowance)()
	t := &transfer{load: &b.reading}
	written := 0 // across attempts: a retry goes on where the last one stopped
	res, err := retryTransfer(h.client, ctx, "Read", classFdOp, h.ioTimeout, t, func(ctx context.Context) (readResult, error) {
		if written == len(dest) && written > 0 {
			return readResult{status: proto.FsError_FS_OK, written: written}, nil // only the end of the stream was lost
		}
		if err := h.reclaimIfStale(ctx); err != nil {
			return readResult{}, err
		}
		snap := h.state.Load()
		dataClient, releaseConn := h.client.DataFileClient()
		defer releaseConn()
		stream, err := dataClient.Read(ctx, &proto.ReadRequest{
			Volume:    h.volume,
			Fd:        snap.fd,
			Offset:    off + int64(written),
			Size:      uint32(len(dest) - written),
			SessionId: snap.sessionID,
		}, grpc.WaitForReady(true))
		if err != nil {
			return readResult{}, err
		}
		out := readResult{status: proto.FsError_FS_OK}
		for {
			frame, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				out.written = written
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
			if written+len(data) > len(dest) {
				return readResult{}, errors.New("server sent more bytes than requested")
			}
			copy(dest[written:], data)
			written += len(data)
			t.progress()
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
	chunk, gen := h.readahead.chunkSize, h.readahead.Gen()
	defer b.reading.begin(readFrameAllowance)()
	t := &transfer{load: &b.reading}
	ctx, cancel, _ := attemptContext(h.lifeCtx, h.ioTimeout, t, true)
	defer cancel()
	if h.reclaimIfStale(ctx) != nil {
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
		t.progress()
	}
	if written == 0 {
		return
	}
	h.readahead.Store(gen, off, buf[:written])
}

// writeImpl issues one Write RPC for data at off. The caller allocates requestID,
// once per write: every retry carries the same one, so the server does not apply
// a write twice whose reply was lost. unanswered: see walHandle.send.
func (b *BackendClient) writeImpl(ctx context.Context, h *grpcFileHandle, data []byte, off int64, requestID string) (n uint32, st proto.FsError, unanswered bool) {
	// WaitForReady parks the call on a CONNECTING channel instead of burning
	// retry attempts on instant Unavailable; the per-attempt deadline still
	// bounds the wait.
	defer b.writing.begin(len(data))()
	res, err := retryTransfer(h.client, ctx, "Write", classFdOp, h.ioTimeout, &transfer{load: &b.writing},
		func(ctx context.Context) (*proto.WriteReply, error) {
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
			}
			snap := h.state.Load()
			dataClient, releaseConn := h.client.DataFileClient()
			defer releaseConn()
			return dataClient.Write(ctx, &proto.WriteRequest{
				Volume:     h.volume,
				Fd:         snap.fd,
				SessionId:  snap.sessionID,
				RequestId:  requestID,
				Offset:     off,
				Data:       data,
				Delegation: b.delegationReq(),
			}, grpc.WaitForReady(true))
		})
	if err != nil || res == nil {
		log.Log.Error("error in call: Write", zap.String("path", h.path.Get()), zap.Error(err))
		return 0, fdOpStatus(err), isUnanswered(err)
	}
	b.applyGrant(res.GetGrant())
	b.resetReadahead(h)
	return res.Written, fullWrite(h, res.Written, len(data), res.Status), false
}

// fullWrite turns an OK reply that covers only part of the data into EIO. Most
// writes were acknowledged to the application while still buffered, so a short
// count can no longer be reported as one: dropping it would lose the rest of
// the data silently.
func fullWrite(h *grpcFileHandle, written uint32, want int, st proto.FsError) proto.FsError {
	if st != proto.FsError_FS_OK || int(written) >= want {
		return st
	}
	log.Log.Error("server stored only part of a write", zap.String("path", h.path.Get()),
		zap.Uint32("written", written), zap.Int("expected", want))
	return proto.FsError_FS_EIO
}

// Write proxies a FUSE Write to the Write RPC.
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
// passes straight through to the Write RPC.
func (b *BackendClient) Write(ctx context.Context, fh backend.FileHandle, off int64, data []byte) (uint32, proto.FsError) {
	// Fast path: coalescing handle (most production paths).
	if wh := resolveWalHandle(fh); wh != nil {
		return wh.write(ctx, data, off)
	}
	// Non-coalescing: raw grpcFileHandle pass-through.
	h := resolveHandle(fh)
	if h == nil {
		return 0, proto.FsError_FS_EBADF
	}
	n, st, _ := b.writeImpl(context.Background(), h, data, off, uuid.NewString())
	return n, st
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
	released := b.releases.begin(h.path.Get())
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
	_, err := retryOp(h.client, ctx, "Release", classFdOp, h.ioTimeout, h.release)
	if err == nil {
		released()
		return proto.FsError_FS_OK
	}
	log.Log.Error("error in call: Release", zap.String("path", h.path.Get()), zap.Error(err))
	if !isRetryableGrpcError(err) {
		released()
		return fdOpStatus(err)
	}
	// Nobody closes a file twice, so giving up would leave it open on the server,
	// with its locks, for as long as this client stays connected.
	go func() {
		defer released()
		h.releaseWhenBack()
	}()
	return fdOpStatus(err)
}

// release gives the server fd back, if it is still there.
func (h *grpcFileHandle) release(ctx context.Context) (*proto.ReleaseReply, error) {
	snap := h.state.Load()
	if snap.sessionID != h.client.SessionID() {
		return &proto.ReleaseReply{}, nil // the fd went with its session
	}
	return h.fileClient.Release(ctx, &proto.ReleaseRequest{
		Volume:    h.volume,
		Fd:        snap.fd,
		SessionId: snap.sessionID,
	}, grpc.WaitForReady(true))
}

// releaseWhenBack repeats release until the server answers or the client closes.
func (h *grpcFileHandle) releaseWhenBack() {
	life := h.client.Lifetime()
	for {
		select {
		case <-life.Done():
			return
		case <-time.After(retryMaxDelay):
		}
		ctx, cancel := context.WithTimeout(life, h.ioTimeout)
		_, err := h.release(ctx)
		cancel()
		if err == nil || !isRetryableGrpcError(err) {
			return
		}
	}
}

// Flush drains the coalescer in memory and fuses the pending write with
// the flush into a single WriteAndFlush RPC (one RTT instead of the
// previous two: Write + Flush). If the handle is clean (nothing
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
func (b *BackendClient) writeAndFlushImpl(ctx context.Context, h *grpcFileHandle, data []byte, offset int64, requestID string) (st proto.FsError, unanswered bool) {
	// classFdOp: WriteAndFlush is idempotent (same fd/offset/data replayed) so
	// transient errors retry within the session; a session change kills the fd
	// and stops the retry.
	defer b.writing.begin(len(data))()
	res, err := retryTransfer(h.client, ctx, "WriteAndFlush", classFdOp, h.ioTimeout, &transfer{load: &b.writing},
		func(ctx context.Context) (*proto.WriteAndFlushReply, error) {
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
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
		return fdOpStatus(err), isUnanswered(err)
	}
	if len(data) > 0 {
		b.resetReadahead(h)
	}
	return fullWrite(h, res.Written, len(data), res.Status), false
}

// Fsync drains coalesced writes then issues the server-side Fsync RPC.
// Idempotent — routed through retryOp (classFdOp) for the same reason as Flush
// (a second Fsync against an already-synced fd is a no-op).
func (b *BackendClient) Fsync(ctx context.Context, fh backend.FileHandle, flags int64) proto.FsError {
	return whileWanted(ctx, func(wanted func() bool) proto.FsError { return b.fsync(ctx, fh, flags, wanted) })
}

func (b *BackendClient) fsync(ctx context.Context, fh backend.FileHandle, flags int64, wanted func() bool) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	// fsync covers the file, not just what was written through this fd.
	st, lost := b.drainWriters(ctx, b.writersTo(h.path.Get(), h.FileID(), nil))
	if st != proto.FsError_FS_OK {
		return st
	}
	// Surface any sticky write-back error from a lost coalesced flush before
	// draining/syncing — same durability-boundary contract as Flush. When
	// coalescing is enabled (walHandle), fsyncPrep does takeWriteErr + drain.
	var covered uint64
	if wh := resolveWalHandle(fh); wh != nil {
		if covered, st = wh.fsyncPrep(wanted); st != proto.FsError_FS_OK {
			return st
		}
	}
	if lost != proto.FsError_FS_OK {
		return lost // written through another fd
	}
	// classFdOp: a second Fsync against an already-synced fd is a no-op, so
	// transient errors retry within the session; a session change kills the fd.
	res, err := retryOp(h.client, ctx, "Fsync", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.FsyncReply, error) {
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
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
	st = res.Status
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
	if st := b.coalescerDrainFor(ctx, fh); st != proto.FsError_FS_OK {
		return st
	}
	res, err := retryOp(h.client, ctx, "Allocate", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.AllocateReply, error) {
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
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
	b.resetReadahead(h)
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
	if st := b.coalescerDrainFor(ctx, fhIn); st != proto.FsError_FS_OK {
		return 0, st
	}
	if st := b.coalescerDrainFor(ctx, fhOut); st != proto.FsError_FS_OK {
		return 0, st
	}
	// requestID is generated once outside the closure so every retry attempt
	// carries the same id; the server's idempotency cache short-circuits the
	// replay without re-executing the copy.
	requestID := uuid.NewString()
	caller := callerFromCtx(ctx)
	res, err := retryOp(dst.client, ctx, "CopyFileRange", classFdOp, dst.ioTimeout,
		func(ctx context.Context) (*proto.CopyFileRangeReply, error) {
			if err := src.reclaimIfStale(ctx); err != nil {
				return nil, err
			}
			if err := dst.reclaimIfStale(ctx); err != nil {
				return nil, err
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
	b.resetReadahead(dst)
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
	if st := b.coalescerDrainFor(ctx, fh); st != proto.FsError_FS_OK {
		return nil, st // buffered writes first: the size must include them
	}
	res, err := retryOp(h.client, ctx, "FGetAttr", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.FGetAttrReply, error) {
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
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
	if st := b.coalescerDrainFor(ctx, fh); st != proto.FsError_FS_OK {
		return nil, st // an ftruncate must not be overtaken by earlier buffered writes
	}
	res, err := retryOp(h.client, ctx, "FSetAttr", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.FSetAttrReply, error) {
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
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
	if in.Valid&backend.FATTR_SIZE != 0 {
		b.resetReadahead(h)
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
	if st := b.coalescerDrainFor(ctx, fh); st != proto.FsError_FS_OK {
		return 0, st
	}
	// classFdOp: Lseek is a pure hole-geometry probe (idempotent), so transient
	// errors retry within the session; a session change kills the fd.
	res, err := retryOp(h.client, ctx, "Lseek", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.LseekReply, error) {
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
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
