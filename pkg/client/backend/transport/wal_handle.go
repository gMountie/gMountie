// wal_handle.go — composable per-fd write-coalescing handle.
//
// walHandle wraps a *grpcFileHandle leaf and owns the three pieces of per-fd
// write state that the WAL layer needs to intercept:
//
//   - WriteCoalescer (small-write accumulation)
//   - dirty state   (Flush fast-path gate: write gen vs clean gen)
//   - lastWriteErr  (sticky write-back error propagated on Flush/Release)
//
// These fields are lifted OUT of grpcFileHandle so the WAL backend can insert
// itself at the write/flush/release seam without touching the leaf's fd-level
// RPC primitives.
//
// # Drain seam (WriteDrain)
//
// walHandle.flush delegates the fused WriteAndFlush call to a WriteDrain
// interface. The default implementation (writeDrainToWire) drives
// BackendClient.writeAndFlushImpl and keeps the one-RTT fusion. With the
// write cache on, a wal.Coordinator takes its place and may keep the write in
// its log instead (WithWriteDrain); this package knows nothing about it.
package transport

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

// WriteDrain is the exported seam the WAL layer plugs into.
// walHandle calls it on Flush to perform the fused drain+flush in one RTT.
//
// The default implementation (writeDrainToWire) writes straight to the wire
// via BackendClient.writeAndFlushImpl; a wal.Coordinator may append the write to
// its log instead.
//
// Contract:
//   - path is the handle's LIVE path: a rename or unlink may move or detach it
//     while Drain runs, so an implementation that records by name must read it
//     when it records. The wire-default implementation ignores it.
//   - pendingData/pendingOff are the snapshot from the coalescer; both are
//     zero/nil when the coalescer was empty (pure Flush with no buffered bytes).
//   - requestID is allocated once by walHandle before any retry so the server's
//     idempotency cache can short-circuit a replay of the write half.
//   - leafFlush is the primitive that commits to the wire (WriteAndFlush RPC).
//     Drain implementations must call it exactly once when they are ready to
//     commit (after any WAL append). Returning its error.
type WriteDrain interface {
	Drain(
		ctx context.Context,
		path *backend.LivePath,
		pendingData []byte,
		pendingOff int64,
		requestID string,
		leafFlush func(ctx context.Context, data []byte, off int64, reqID string) proto.FsError,
	) proto.FsError
}

// writeDrainToWire is the default WriteDrain: calls the leaf's WriteAndFlush
// RPC immediately with no WAL recording. This is byte-identical to the
// pre-refactor BackendClient.Flush body.
type writeDrainToWire struct{}

func (writeDrainToWire) Drain(
	ctx context.Context,
	_ *backend.LivePath, // path — ignored by the wire drain; used by wal.Coordinator
	pendingData []byte,
	pendingOff int64,
	requestID string,
	leafFlush func(ctx context.Context, data []byte, off int64, reqID string) proto.FsError,
) proto.FsError {
	return leafFlush(ctx, pendingData, pendingOff, requestID)
}

// walHandle is a composable per-fd handle that owns write-coalescing state and
// wraps a *grpcFileHandle leaf for all non-coalescing fd ops.
//
// It satisfies backend.FileHandle via Path() + Unwrap(). BackendClient detects
// *walHandle via resolveWalHandle and delegates Write/Flush/Fsync/Release to
// the handle's own methods; all other ops (Read, Allocate, Lseek, locks, …)
// reach the leaf through resolveHandle's Unwrap chain.
type walHandle struct {
	leaf      *grpcFileHandle
	b         *BackendClient
	coalescer *WriteCoalescer
	threshold int
	drain     WriteDrain // nil-safe default: writeDrainToWire{}

	// writeGen counts writes; cleanGen is the writeGen a successful
	// Flush/Fsync covered. dirty ⇔ writeGen != cleanGen. (A plain bool
	// cleared after the RPC lost a write that landed DURING the Flush/Fsync:
	// the flag went false with those bytes still buffered, so the close-time
	// Flush skipped them and their errors were never surfaced.)
	writeGen     atomic.Uint64
	cleanGen     atomic.Uint64
	lastWriteErr atomic.Int32
	// tellWriter is a loss found by a drain in the background, also reported by
	// the next write: a program that never syncs would not learn of it.
	tellWriter atomic.Int32

	// sendMu serialises every "take bytes out of the coalescer + put them on
	// the wire" sequence. The coalescer is also drained by OTHER goroutines
	// (a Read or SetAttr on the same path drains every open writer — see
	// BackendClient.drainPathWriters); without this lock such a drain could
	// race this handle's own big write and reorder overlapping bytes on the
	// server. Every loss is recorded before sendMu is released, so whoever
	// waited for it sees the error.
	sendMu sync.Mutex
	// reportedUnsent: a flush or fsync told the application that the unsent
	// batch failed. Guarded by sendMu.
	reportedUnsent bool
	// toldDown: a write failed because the server did not answer. The close that
	// follows then does not wait for a whole retry window of its own.
	toldDown atomic.Bool

	// bgMu guards the background work below.
	bgMu sync.Mutex
	// draining is the drain on behalf of others that is running, if any.
	draining *writerDrain
	// idleTimer flushes buffered bytes that nothing else has pushed out, so a
	// slowly growing file (a log) is visible to others, and safe from a crash
	// of this client, within idleFlushAfter.
	idleTimer *time.Timer
	released  bool
}

// writerDrain is one background drain of a handle. st is valid once done is
// closed: OK, or EIO when the server did not answer and the bytes are kept.
type writerDrain struct {
	done chan struct{}
	st   proto.FsError
	// lost: the server refused the bytes, and why.
	lost proto.FsError
}

// idleFlushAfter is how long acknowledged bytes may sit in a coalescer. A var
// so tests can shorten it.
var idleFlushAfter = 2 * time.Second

// compile-time check: walHandle must satisfy backend.FileHandle.
var _ backend.FileHandle = (*walHandle)(nil)

// newWalHandle wraps leaf in a walHandle. b is retained so the handle can call
// b.writeImpl and b.writeAndFlushImpl. drain may be nil, in which case
// writeDrainToWire is used (wire-straight, one-RTT WriteAndFlush).
//
// When threshold == 0, no WriteCoalescer is created (coalescer stays nil) and
// write() passes straight to writeImpl. This allows newWalHandle to be
// used uniformly regardless of whether coalescing is enabled.
func newWalHandle(b *BackendClient, leaf *grpcFileHandle, threshold int, drain WriteDrain) *walHandle {
	if drain == nil {
		drain = writeDrainToWire{}
	}
	wh := &walHandle{
		leaf:      leaf,
		b:         b,
		threshold: threshold,
		drain:     drain,
	}
	if threshold > 0 {
		wh.coalescer = NewWriteCoalescer(threshold)
	}
	return wh
}

// Path returns the file path this handle was opened against. Satisfies backend.FileHandle.
func (wh *walHandle) Path() string { return wh.leaf.path.Get() }

// Unwrap returns the leaf so resolveHandle still reaches *grpcFileHandle for
// non-coalescing ops. Satisfies backend.FileHandle.Unwrap().
func (wh *walHandle) Unwrap() backend.FileHandle { return wh.leaf }

// resolveWalHandle walks the FileHandle chain looking for a *walHandle. Returns
// nil if none is present. Callers that need coalescing state (Write/Flush/Fsync/
// Release) use this; resolveHandle is used for leaf-only access.
func resolveWalHandle(fh backend.FileHandle) *walHandle {
	cur := fh
	for cur != nil {
		if wh, ok := cur.(*walHandle); ok {
			return wh
		}
		next := cur.Unwrap()
		if next == cur {
			return nil
		}
		cur = next
	}
	return nil
}

// ── write-back error bookkeeping ─────────────────────────────────────────────

// recordWriteErr stickily records a non-OK status from a failed coalesced
// flush whose bytes were already snapshot-and-cleared from the coalescer.
// First-wins CAS; FS_OK is a no-op.
func (wh *walHandle) recordWriteErr(st proto.FsError) {
	if st == proto.FsError_FS_OK {
		return
	}
	wh.lastWriteErr.CompareAndSwap(int32(proto.FsError_FS_OK), int32(st))
}

// takeWriteErr atomically reads and clears the sticky write-back error.
// Returns FS_OK when none is pending.
func (wh *walHandle) takeWriteErr() proto.FsError {
	wh.tellWriter.Store(int32(proto.FsError_FS_OK)) // it is the same loss
	return proto.FsError(wh.lastWriteErr.Swap(int32(proto.FsError_FS_OK)))
}

// ── coalescing write path ─────────────────────────────────────────────────────

// write implements the coalescing write logic. Called by BackendClient.Write
// when it resolves a *walHandle:
//
//   - big writes (≥threshold) send the pending bytes first, then themselves
//   - small writes are appended to the coalescer; a full one is sent at once
//
// A small write that returns OK is either on the server or still buffered. Bytes
// the server REFUSES are gone, and the loss is recorded for the next Flush.
// Bytes the server does not ANSWER for stay buffered and are sent again. While
// the buffer has room a write does not wait for the network at all.
//
// ctx is the caller's: once it is gone, the write stops waiting (EINTR).
func (wh *walHandle) write(ctx context.Context, data []byte, off int64) (uint32, proto.FsError) {
	if st := proto.FsError(wh.tellWriter.Swap(int32(proto.FsError_FS_OK))); st != proto.FsError_FS_OK {
		return 0, st
	}
	// Bytes another handle of this file still holds were written earlier; sent
	// after these they would undo them, or an append would land before them.
	if st := wh.b.drainOtherWriters(ctx, wh); st != proto.FsError_FS_OK {
		return 0, st
	}
	if wh.coalescer == nil || len(data) >= wh.threshold {
		wh.markDirty()
		if st := wh.sendForWrite(ctx); st != proto.FsError_FS_OK {
			wh.noteDown(wh.unsent())
			return 0, st
		}
		// WITHOUT sendMu: the big payload never touched the coalescer, and
		// holding the lock would serialize every write on the fd behind it.
		n, st, unanswered := wh.send(withInterruptible(ctx), data, off, uuid.NewString())
		wh.noteDown(unanswered)
		return n, st
	}
	for {
		ok, full := wh.coalescer.Append(data, off)
		if !ok {
			// Not contiguous, or no room: what is buffered goes first. If that
			// fails, this write fails without a byte of it left behind.
			if st := wh.sendForWrite(ctx); st != proto.FsError_FS_OK {
				wh.noteDown(wh.unsent())
				return 0, st
			}
			continue
		}
		// After the append: a flush that saw the new gen but not the bytes
		// would mark them clean.
		wh.markDirty()
		if full {
			// If merely unanswered, or still under way, the bytes are kept.
			st := wh.sendForWrite(ctx)
			if st != proto.FsError_FS_OK && st != proto.FsError_FS_EINTR && !wh.coalescer.Unsent() {
				return 0, st // refused
			}
		}
		wh.armIdleFlush()
		return uint32(len(data)), proto.FsError_FS_OK
	}
}

// noteDown records whether a write failed for want of an answer.
func (wh *walHandle) noteDown(unanswered bool) {
	if unanswered {
		wh.toldDown.Store(true)
	}
}

// unsent reports whether a batch waits to be sent again.
func (wh *walHandle) unsent() bool { return wh.coalescer != nil && wh.coalescer.Unsent() }

// sendForWrite sends the buffered bytes to make room for a write.
func (wh *walHandle) sendForWrite(ctx context.Context) proto.FsError {
	if wh.coalescer == nil || !wh.coalescer.HasPending() {
		return proto.FsError_FS_OK
	}
	return whileWanted(ctx, func(func() bool) proto.FsError {
		wh.sendMu.Lock()
		defer wh.sendMu.Unlock()
		st := wh.sendPending(withSharedOutage(detached(ctx)), false)
		if st != proto.FsError_FS_OK && !wh.coalescer.Unsent() {
			wh.recordWriteErr(st)
		}
		return st
	})
}

// armIdleFlush schedules a flush of the buffered bytes unless one is already
// scheduled.
func (wh *walHandle) armIdleFlush() {
	wh.bgMu.Lock()
	defer wh.bgMu.Unlock()
	if wh.idleTimer != nil || wh.released || !wh.coalescer.HasPending() {
		return
	}
	wh.idleTimer = time.AfterFunc(idleFlushAfter, func() {
		wh.bgMu.Lock()
		wh.idleTimer = nil
		wh.bgMu.Unlock()
		<-wh.startDrain(context.Background()).done
	})
}

// startDrain flushes the handle's buffered bytes in the background, on behalf
// of others, or joins the drain that is already doing so. The bytes belong to
// this handle and were acked to its application, so a refusal is kept for the
// application's next write and its next flush, fsync or close; bytes the server
// did not answer for stay buffered and are tried again after idleFlushAfter.
func (wh *walHandle) startDrain(ctx context.Context) *writerDrain {
	wh.bgMu.Lock()
	defer wh.bgMu.Unlock()
	if wh.draining != nil {
		return wh.draining
	}
	d := &writerDrain{done: make(chan struct{})}
	wh.draining = d
	go func() {
		// Detached: an interrupted reader must not abort another
		// application's bytes. The RPC's retry window still bounds it.
		ctx := withSharedOutage(detached(ctx))
		wh.sendMu.Lock()
		if wh.coalescer.HasPending() {
			if st := wh.flushLocked(ctx); st != proto.FsError_FS_OK {
				if wh.coalescer.Unsent() {
					d.st = proto.FsError_FS_EIO
				} else {
					wh.recordWriteErr(st)
					wh.tellWriter.Store(int32(st))
					d.lost = st
				}
			}
		}
		wh.sendMu.Unlock()
		wh.bgMu.Lock()
		wh.draining = nil
		wh.bgMu.Unlock()
		close(d.done)
		wh.armIdleFlush()
	}()
	return d
}

// send sends data@off to the server. A write straight to the wire must not
// overtake the file's pending WAL ops — an O_TRUNC's deferred truncate,
// applied at the next flush, then cut or zeroed the bytes the direct write
// had already landed (found by the torture harness: a rewritten file read
// back, and was stored, with its first MiB zeroed). So when the drain can
// settle the path (the WAL coordinator), it does so first.
//
// unanswered reports a failure that says nothing about the bytes: the server
// was not reached, or its reply was lost.
func (wh *walHandle) send(ctx context.Context, data []byte, off int64, requestID string) (n uint32, st proto.FsError, unanswered bool) {
	if g, ok := wh.drain.(WireGate); ok {
		if st := g.BeforeWire(withSending(detached(ctx)), wh.leaf.path.Get()); st != proto.FsError_FS_OK {
			return 0, st, true
		}
	}
	return wh.b.writeImpl(ctx, wh.leaf, data, off, requestID)
}

type sendingKey struct{}

// withSending marks the ops the write cache itself makes to get a handle's
// bytes out (it stats the file, for one). They must not drain the file's
// writers: the handle being sent holds its sendMu and would wait for itself.
func withSending(ctx context.Context) context.Context {
	return context.WithValue(ctx, sendingKey{}, true)
}

// WireGate is an optional WriteDrain capability: BeforeWire runs before a
// handle sends bytes straight to the server, and applies any pending
// deferred state of path first so the direct write lands after it.
type WireGate interface {
	BeforeWire(ctx context.Context, path string) proto.FsError
}

// sendPending puts every buffered byte on the wire, oldest first: the batch an
// earlier attempt left unsent, then what has gathered since. On failure the
// failed batch is still in the coalescer (Unsent) if the server gave no answer,
// and dropped if it refused. The caller holds sendMu.
//
// With fuse the bytes travel as WriteAndFlush, and one is sent even when
// nothing is buffered.
func (wh *walHandle) sendPending(ctx context.Context, fuse bool) proto.FsError {
	flushed := false
	if wh.coalescer != nil {
		for resend := wh.coalescer.Unsent(); ; resend = false {
			p := wh.coalescer.Take(fuse)
			if p == nil {
				break
			}
			var st proto.FsError
			var unanswered bool
			if p.Fused {
				st, unanswered = wh.sendFused(ctx, p)
			} else {
				_, st, unanswered = wh.send(ctx, p.Data, p.Offset, p.RequestID)
			}
			if st != proto.FsError_FS_OK && unanswered {
				return st
			}
			wh.coalescer.Settle()
			wh.reportedUnsent = false
			if st != proto.FsError_FS_OK {
				return st
			}
			flushed = p.Fused
			if !resend {
				break // later writes are not this call's concern
			}
		}
	}
	if !fuse || flushed {
		return proto.FsError_FS_OK
	}
	st, _ := wh.sendFused(ctx, &CoalescedWrite{RequestID: uuid.NewString()})
	return st
}

// sendFused sends p as one WriteAndFlush, through the WriteDrain seam.
func (wh *walHandle) sendFused(ctx context.Context, p *CoalescedWrite) (st proto.FsError, unanswered bool) {
	unanswered = true // until the server says otherwise
	leafFlush := func(ctx context.Context, data []byte, off int64, reqID string) proto.FsError {
		var st proto.FsError
		st, unanswered = wh.b.writeAndFlushImpl(ctx, wh.leaf, data, off, reqID)
		return st
	}
	if wh.leaf.path.Detached() {
		// The handle's file was unlinked or replaced (possibly by an op the
		// write cache deferred): its name now means nothing or another file,
		// so nothing may be recorded under it. Write to the handle's own
		// server fd — the file it actually has open (#279).
		st = leafFlush(ctx, p.Data, p.Offset, p.RequestID)
	} else {
		st = wh.drain.Drain(withSending(ctx), wh.leaf.path, p.Data, p.Offset, p.RequestID, leafFlush)
	}
	return st, unanswered
}

// drainCoalescer sends any buffered bytes via the Write RPC. Returns
// FS_OK when there are none.
func (wh *walHandle) drainCoalescer() proto.FsError {
	if wh.coalescer == nil {
		return proto.FsError_FS_OK
	}
	wh.sendMu.Lock()
	defer wh.sendMu.Unlock()
	return wh.sendPending(context.Background(), false)
}

// ── Flush ─────────────────────────────────────────────────────────────────────

// flush implements the Flush durability boundary: it reports a loss recorded
// earlier, skips the RPC when nothing was written since the last Flush/Fsync,
// and otherwise sends the buffered bytes fused with the flush, in one RTT.
//
// The recorded error is read under sendMu: a flush that waited behind a failing
// background drain otherwise found an empty buffer and reported success.
func (wh *walHandle) flush(ctx context.Context) proto.FsError {
	if !wh.isDirty() && wh.lastWriteErr.Load() == int32(proto.FsError_FS_OK) {
		return proto.FsError_FS_OK // most closes: nothing was written
	}
	start := time.Now() // a drain that is under way may use up part of the window
	return whileWanted(ctx, func(wanted func() bool) proto.FsError {
		wh.sendMu.Lock()
		defer wh.sendMu.Unlock()
		st := wh.takeWriteErr()
		if st == proto.FsError_FS_OK && wh.isDirty() {
			ctx := withStart(detached(ctx), start)
			if wh.toldDown.Swap(false) {
				ctx = withSharedOutage(ctx)
			}
			st = wh.flushLocked(ctx)
		}
		wh.noteReported(st, wanted())
		return st
	})
}

func (wh *walHandle) flushLocked(ctx context.Context) proto.FsError {
	covered := wh.writeGen.Load() // every write ≤ covered is buffered or sent
	st := wh.sendPending(ctx, true)
	if st == proto.FsError_FS_OK {
		wh.markClean(covered)
	}
	return st
}

// noteReported remembers that the application has been told st about the bytes
// that are still unsent. If it stopped waiting (heard is false) it has not: the
// bytes are still to be sent, and a loss is still to be reported. The caller
// holds sendMu.
func (wh *walHandle) noteReported(st proto.FsError, heard bool) {
	switch {
	case st == proto.FsError_FS_OK:
	case heard:
		wh.reportedUnsent = wh.reportedUnsent || wh.unsent()
	case !wh.unsent():
		wh.recordWriteErr(st)
	}
}

// markDirty records a write (or other data change) on the handle.
func (wh *walHandle) markDirty() { wh.writeGen.Add(1) }

// isDirty reports whether a write happened since the last successful
// Flush/Fsync covered it.
func (wh *walHandle) isDirty() bool { return wh.writeGen.Load() != wh.cleanGen.Load() }

// markClean records that every write up to gen is durable on the server. It
// never moves cleanGen backwards (a slower, older Flush finishing last).
func (wh *walHandle) markClean(gen uint64) {
	for {
		cur := wh.cleanGen.Load()
		if gen <= cur || wh.cleanGen.CompareAndSwap(cur, gen) {
			return
		}
	}
}

// ── Fsync ─────────────────────────────────────────────────────────────────────

// fsyncPrep surfaces the sticky write-back error and drains the coalescer
// before the Fsync RPC is issued. Returns non-OK to short-circuit the RPC.
// It returns the write gen the drain covers: on success the caller issues the
// Fsync RPC and calls markClean(covered).
func (wh *walHandle) fsyncPrep(wanted func() bool) (uint64, proto.FsError) {
	wh.sendMu.Lock()
	defer wh.sendMu.Unlock()
	if st := wh.takeWriteErr(); st != proto.FsError_FS_OK { // under sendMu: see flush
		wh.noteReported(st, wanted())
		return 0, st
	}
	// Sampled BEFORE the drain: a write racing it may still sit in the
	// coalescer afterwards, and must keep the handle dirty.
	covered := wh.writeGen.Load()
	st := wh.sendPending(context.Background(), false)
	wh.noteReported(st, wanted())
	return covered, st
}

// ── Release ───────────────────────────────────────────────────────────────────

// release ends the handle's write state: it logs a loss nobody asked about and
// sends what is still buffered, best-effort. The leaf Release RPC is issued by
// BackendClient.Release after this call.
func (wh *walHandle) release() {
	wh.bgMu.Lock()
	wh.released = true
	if wh.idleTimer != nil {
		wh.idleTimer.Stop()
		wh.idleTimer = nil
	}
	wh.bgMu.Unlock()
	wh.sendMu.Lock()
	defer wh.sendMu.Unlock()
	if st := wh.takeWriteErr(); st != proto.FsError_FS_OK {
		log.Log.Error("sticky write-back error on Release: acked bytes were lost in an earlier coalesced flush",
			zap.String("path", wh.leaf.path.Get()), zap.Stringer("status", st))
	}
	if wh.reportedUnsent {
		// The application was told these bytes failed and may have written the
		// file again since; sending them now could overwrite that.
		log.Log.Error("dropping bytes the server never answered for; close or fsync reported the error",
			zap.String("path", wh.leaf.path.Get()))
		return
	}
	if st := wh.sendPending(context.Background(), false); st != proto.FsError_FS_OK {
		log.Log.Error("error draining coalescer on Release",
			zap.String("path", wh.leaf.path.Get()), zap.Stringer("status", st))
	}
}

// ── CopyFileRange helper ──────────────────────────────────────────────────────

// coalescerDrainFor sends what any handle of fh's file still buffers, before a
// server-side operation on fh that must observe current file state. Every handle is a *walHandle (newFileHandle
// always wraps), so a handle without one has nothing buffered.
func (b *BackendClient) coalescerDrainFor(ctx context.Context, fh backend.FileHandle) proto.FsError {
	if h := resolveHandle(fh); h != nil {
		if st := b.drainFileWriters(ctx, h); st != proto.FsError_FS_OK {
			return st
		}
	}
	if wh := resolveWalHandle(fh); wh != nil {
		return wh.drainCoalescer()
	}
	if resolveHandle(fh) != nil {
		return proto.FsError_FS_OK
	}
	return proto.FsError_FS_EBADF
}

// ── per-path writer registry ──────────────────────────────────────────────────

// registerWriter records wh as an open handle of its path that buffers writes, or
// data read ahead.
func (b *BackendClient) registerWriter(wh *walHandle) {
	if wh.coalescer == nil && wh.leaf.readahead == nil {
		return // nothing can ever be buffered
	}
	b.writersMu.Lock()
	defer b.writersMu.Unlock()
	if b.writers == nil {
		b.writers = make(map[string]map[*walHandle]struct{})
	}
	set := b.writers[wh.leaf.path.Get()]
	if set == nil {
		set = make(map[*walHandle]struct{})
		b.writers[wh.leaf.path.Get()] = set
	}
	set[wh] = struct{}{}
	if id := wh.leaf.FileID(); id.Ino != 0 {
		if b.writersOf == nil {
			b.writersOf = make(map[backend.FileID]map[*walHandle]struct{})
		}
		if b.writersOf[id] == nil {
			b.writersOf[id] = make(map[*walHandle]struct{})
		}
		b.writersOf[id][wh] = struct{}{}
	}
}

func (b *BackendClient) unregisterWriter(wh *walHandle) {
	b.writersMu.Lock()
	defer b.writersMu.Unlock()
	id := wh.leaf.FileID()
	if delete(b.writersOf[id], wh); len(b.writersOf[id]) == 0 {
		delete(b.writersOf, id)
	}
	key := wh.leaf.path.Get()
	if _, ok := b.writers[key][wh]; !ok {
		// A rename moved the path but the registry is not re-keyed yet:
		// find the handle wherever it is indexed.
		for k, set := range b.writers {
			if _, ok := set[wh]; ok {
				key = k
				break
			}
		}
	}
	set := b.writers[key]
	delete(set, wh)
	if len(set) == 0 {
		delete(b.writers, key)
	}
}

// rekeyWriters re-indexes the writer registry by each handle's current path
// (after a rename moved open handles).
func (b *BackendClient) rekeyWriters() {
	b.writersMu.Lock()
	defer b.writersMu.Unlock()
	next := make(map[string]map[*walHandle]struct{}, len(b.writers))
	for _, set := range b.writers {
		for wh := range set {
			p := wh.leaf.path.Get()
			if next[p] == nil {
				next[p] = make(map[*walHandle]struct{})
			}
			next[p][wh] = struct{}{}
		}
	}
	b.writers = next
}

// drainPathWriters pushes every open handle's buffered (acked but not yet
// sent) writes for path to the server. Small writes are acknowledged to the
// kernel while still in a coalescer, so without this a Read (from the same or
// another fd) or a SetAttr (ftruncate/futimens) would reach the server BEFORE
// those bytes: reads return — and the cache keeps — pre-write data, and a
// truncate is overtaken by an older buffered write that resurrects truncated
// bytes. Each handle with pending bytes is FLUSHED (one fused WriteAndFlush,
// which also marks it clean) rather than just drained: its later close-time
// Flush then skips the RPC, so the drain costs no extra round-trip overall
// (a plain Write here added one RPC per file to `cp -a`, whose
// futimens arrives while the file's bytes are still buffered). See startDrain
// for what happens to bytes that fail.
//
// A non-OK status means the bytes are still not on the server (or the caller
// stopped waiting for them), so the caller's own op must fail too: its answer
// would be missing them.
func (b *BackendClient) drainPathWriters(ctx context.Context, path string) proto.FsError {
	st, _ := b.drainWriters(ctx, b.writersTo(path, backend.FileID{}, nil))
	return st
}

// drainFileWriters is drainPathWriters for the file h is open on, under any name.
func (b *BackendClient) drainFileWriters(ctx context.Context, h *grpcFileHandle) proto.FsError {
	st, _ := b.drainWriters(ctx, b.writersTo(h.path.Get(), h.FileID(), nil))
	return st
}

// drainLinked sends what is buffered for a file that was just stat'ed as a,
// under other names than the one stat'ed: the names are only known to be one
// file now. It reports whether there was anything, so that a is out of date.
func (b *BackendClient) drainLinked(ctx context.Context, a *backend.Attr) (stale bool, st proto.FsError) {
	if a == nil {
		return false, proto.FsError_FS_OK
	}
	handles := slices.DeleteFunc(b.writersTo("", a.ID(), nil), func(wh *walHandle) bool {
		return !wh.coalescer.HasPending()
	})
	st, _ = b.drainWriters(ctx, handles)
	return len(handles) > 0, st
}

// writersTo returns the open handles that may buffer writes to path or to the
// file id (zero = unknown), but not except.
func (b *BackendClient) writersTo(path string, id backend.FileID, except *walHandle) []*walHandle {
	b.writersMu.Lock()
	defer b.writersMu.Unlock()
	var handles []*walHandle
	for wh := range b.writers[path] {
		if wh != except && wh.coalescer != nil {
			handles = append(handles, wh)
		}
	}
	for wh := range b.writersOf[id] {
		if _, dup := b.writers[path][wh]; !dup && wh != except && wh.coalescer != nil {
			handles = append(handles, wh)
		}
	}
	return handles
}

// hasPendingWrites reports whether writes to path or to the file id are still
// buffered here.
func (b *BackendClient) hasPendingWrites(path string, id backend.FileID) bool {
	return slices.ContainsFunc(b.writersTo(path, id, nil), func(wh *walHandle) bool {
		return wh.coalescer.HasPending()
	})
}

// drainOtherWriters is drainFileWriters for the other handles of self's file.
func (b *BackendClient) drainOtherWriters(ctx context.Context, self *walHandle) proto.FsError {
	st, _ := b.drainWriters(ctx, b.writersTo(self.leaf.path.Get(), self.leaf.FileID(), self))
	return st
}

// resetReadahead drops what any handle of h's file has read ahead, after the
// file changed.
func (b *BackendClient) resetReadahead(h *grpcFileHandle) {
	if h.readahead != nil {
		h.readahead.Reset()
	}
	b.resetReadaheadAt(h.path.Get(), h.FileID())
}

// resetReadaheadAt is resetReadahead for the handles of path or the file id.
func (b *BackendClient) resetReadaheadAt(path string, id backend.FileID) {
	if b.noReadahead {
		return
	}
	b.writersMu.Lock()
	defer b.writersMu.Unlock()
	for _, set := range []map[*walHandle]struct{}{b.writers[path], b.writersOf[id]} {
		for wh := range set {
			if wh.leaf.readahead != nil {
				wh.leaf.readahead.Reset()
			}
		}
	}
}

// drainDirWriters is drainPathWriters for every file directly inside dir.
func (b *BackendClient) drainDirWriters(ctx context.Context, dir string) proto.FsError {
	b.writersMu.Lock()
	var handles []*walHandle
	for p, set := range b.writers {
		if p == "" {
			continue
		}
		for wh := range set {
			// A detached handle's file may be in any directory.
			if wh.coalescer != nil && (backend.ParentPath(p) == dir || wh.leaf.path.Detached()) {
				handles = append(handles, wh)
			}
		}
	}
	b.writersMu.Unlock()
	st, _ := b.drainWriters(ctx, handles)
	return st
}

// drainWriters flushes handles. st says whether their bytes got an answer; lost
// is the first refusal among them, which an fsync of the file has to report.
func (b *BackendClient) drainWriters(ctx context.Context, handles []*walHandle) (st, lost proto.FsError) {
	if ctx.Value(sendingKey{}) != nil {
		return proto.FsError_FS_OK, lost
	}
	start := time.Now()
	for _, wh := range handles {
		// Twice: a drain that was already running may have taken its bytes
		// before the ones this caller must see were written.
		for range 2 {
			if !wh.coalescer.HasPending() {
				break
			}
			d := wh.startDrain(ctx)
			if st := b.waitDrain(ctx, d, start); st != proto.FsError_FS_OK {
				return st, lost
			}
			if lost == proto.FsError_FS_OK {
				lost = d.lost
			}
		}
	}
	return proto.FsError_FS_OK, lost
}

// waitDrain waits for d as long as an interactive op would (see retryOp): a
// signal ends the wait after interruptAfter, and so does an outage that has
// used up the shared retry window. The drain itself carries on.
func (b *BackendClient) waitDrain(ctx context.Context, d *writerDrain, start time.Time) proto.FsError {
	tick := time.NewTicker(interruptPoll)
	defer tick.Stop()
	for {
		select {
		case <-d.done:
			return d.st
		case now := <-tick.C:
			if now.Sub(start) >= interruptAfter && callerGone(ctx) {
				return proto.FsError_FS_EINTR
			}
			if oc, ok := b.client.(interface{ outage() *outage }); ok &&
				oc.outage().over(now, start, b.client.RetryWindow()) {
				return proto.FsError_FS_EIO
			}
		}
	}
}
