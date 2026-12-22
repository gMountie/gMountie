// wal_handle.go — composable per-fd write-coalescing handle.
//
// walHandle wraps a *grpcFileHandle leaf and owns the three pieces of per-fd
// write state that the WAL layer (Task 10) needs to intercept:
//
//   - WriteCoalescer (small-write accumulation)
//   - dirty state   (Flush fast-path gate: write gen vs clean gen)
//   - lastWriteErr  (sticky write-back error propagated on Flush/Release)
//
// These fields are lifted OUT of grpcFileHandle so the WAL backend can insert
// itself at the write/flush/release seam without touching the leaf's fd-level
// RPC primitives.
//
// # Drain seam (WriteDrain, Task 10 extension point)
//
// walHandle.flush delegates the fused WriteAndFlush call to a WriteDrain
// interface. The default implementation (writeDrainToWire) drives
// BackendClient.writeAndFlushImpl and preserves the one-RTT fusion. Task 10
// replaces the drain target with a WAL drain that appends the op to the WAL
// log before forwarding to the leaf; the walHandle itself is unmodified.
//
// # Obstacle resolution (from Task 9b spec)
//
// (a) No import cycle: walHandle lives in the transport package. The wal
// package (pkg/client/backend/wal) has no dependency on transport; Task 10
// will pass its drain target as a WriteDrain to newWalHandle — the wal package
// imports transport, not the other way around.
//
// (b) Characterization tests exercise BackendClient (the transport layer).
// Open/Create and the test newHandle helper wrap the leaf in walHandle when
// WriteCoalesceBytes > 0, so coalescing is still visible through BackendClient.
package transport

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

// WriteDrain is the exported seam the WAL layer (Task 10) plugs into.
// walHandle calls it on Flush to perform the fused drain+flush in one RTT.
//
// The default implementation (writeDrainToWire) writes straight to the wire
// via BackendClient.writeAndFlushImpl. Task 10 injects a wal.Coordinator that
// appends an Op to BboltLog before forwarding to the same leaf primitive.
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

	// sendMu serialises every "take bytes out of the coalescer + put them on
	// the wire" sequence. The coalescer can now be drained by OTHER goroutines
	// (a Read or SetAttr on the same path drains every open writer — see
	// BackendClient.drainPathWriters); without this lock such a drain could
	// race this handle's own big write and reorder overlapping bytes on the
	// server.
	sendMu sync.Mutex

	// idleTimer flushes buffered bytes that nothing else has pushed out, so a
	// slowly growing file (a log) is visible to others, and safe from a crash
	// of this client, within idleFlushAfter. Guarded by sendMu.
	idleTimer *time.Timer
}

// idleFlushAfter is how long acknowledged bytes may sit in a coalescer. A var
// so tests can shorten it.
var idleFlushAfter = 2 * time.Second

// compile-time check: walHandle must satisfy backend.FileHandle.
var _ backend.FileHandle = (*walHandle)(nil)

// newWalHandle wraps leaf in a walHandle. b is retained so the handle can call
// b.streamingWrite and b.writeAndFlushImpl. drain may be nil, in which case
// writeDrainToWire is used (wire-straight, one-RTT WriteAndFlush).
//
// When threshold == 0, no WriteCoalescer is created (coalescer stays nil) and
// write() passes straight to streamingWrite. This allows newWalHandle to be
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
	return proto.FsError(wh.lastWriteErr.Swap(int32(proto.FsError_FS_OK)))
}

// ── coalescing write path ─────────────────────────────────────────────────────

// write implements the coalescing write logic. Called by BackendClient.Write
// when it resolves a *walHandle. Mirrors the pre-refactor grpcFileHandle write
// path exactly:
//
//   - marks dirty before buffering (preserves the dirty⇒bytes-in-flight invariant)
//   - big writes (≥threshold) drain pending bytes first, then send the big write
//   - small writes append to the coalescer; a full batch is flushed immediately
//   - failed batch flushes are stickily recorded so the next Flush surfaces them
func (wh *walHandle) write(data []byte, off int64) (uint32, proto.FsError) {
	wh.markDirty()
	if h := wh.coalescer; h == nil {
		// Coalescing disabled (threshold 0): straight to the wire.
		return wh.send(data, off)
	}
	// Big write: drain pending first (under sendMu, so a concurrent drain can't
	// reorder it), then send big directly WITHOUT the lock — the big payload
	// never touched the coalescer, and holding sendMu across it would
	// serialize every write on the fd behind one large RPC.
	if len(data) >= wh.threshold {
		if st := wh.drainCoalescer(); st != proto.FsError_FS_OK {
			wh.recordWriteErr(st)
			return 0, st
		}
		return wh.send(data, off)
	}
	wh.sendMu.Lock()
	defer wh.sendMu.Unlock()
	// Small write: append to coalescer; flush batch if returned.
	if batch := wh.coalescer.Append(data, off); batch != nil {
		if _, st := wh.send(batch.Data, batch.Offset); st != proto.FsError_FS_OK {
			// A non-contiguous Append returns the OLD batch and seeds the
			// coalescer with THIS write. This write is reported failed, so
			// its bytes must not still reach the server later: discard the
			// residue (sendMu is held, so it is exactly this write's data;
			// after a contiguous overflow the coalescer is already empty).
			wh.coalescer.Drain()
			wh.recordWriteErr(st)
			return 0, st
		}
	}
	wh.armIdleFlush()
	return uint32(len(data)), proto.FsError_FS_OK
}

// armIdleFlush schedules a flush of the buffered bytes unless one is already
// scheduled. The caller holds sendMu.
func (wh *walHandle) armIdleFlush() {
	if wh.idleTimer != nil || !wh.coalescer.HasPending() {
		return
	}
	wh.idleTimer = time.AfterFunc(idleFlushAfter, func() {
		wh.sendMu.Lock()
		wh.idleTimer = nil
		wh.sendMu.Unlock()
		// Like any drain on behalf of others: a failure is kept for the
		// application's next flush, fsync or close.
		wh.b.drainWriters(context.Background(), []*walHandle{wh})
	})
}

// send streams data@off to the server. A write straight to the wire must not
// overtake the file's pending WAL ops — an O_TRUNC's deferred truncate,
// applied at the next flush, then cut or zeroed the bytes the direct write
// had already landed (found by the torture harness: a rewritten file read
// back, and was stored, with its first MiB zeroed). So when the drain can
// settle the path (the WAL coordinator), it does so first.
func (wh *walHandle) send(data []byte, off int64) (uint32, proto.FsError) {
	if g, ok := wh.drain.(WireGate); ok {
		if st := g.BeforeWire(context.Background(), wh.leaf.path.Get()); st != proto.FsError_FS_OK {
			return 0, st
		}
	}
	return wh.b.streamingWrite(wh.leaf, data, off, uuid.NewString())
}

// WireGate is an optional WriteDrain capability: BeforeWire runs before a
// handle streams bytes straight to the server, and applies any pending
// deferred state of path first so the direct write lands after it.
type WireGate interface {
	BeforeWire(ctx context.Context, path string) proto.FsError
}

// drainCoalescer flushes any pending coalesced bytes to the wire via a
// streaming Write RPC. Returns FS_OK on empty or nil coalescer.
func (wh *walHandle) drainCoalescer() proto.FsError {
	if wh.coalescer == nil {
		return proto.FsError_FS_OK
	}
	wh.sendMu.Lock()
	defer wh.sendMu.Unlock()
	pending := wh.coalescer.Drain()
	if pending == nil {
		return proto.FsError_FS_OK
	}
	_, st := wh.send(pending.Data, pending.Offset)
	return st
}

// ── Flush ─────────────────────────────────────────────────────────────────────

// flush implements the Flush durability boundary for walHandle. Mirrors the
// pre-refactor BackendClient.Flush body exactly, preserving the one-RTT
// WriteAndFlush fusion via the WriteDrain seam:
//
//  1. Surface sticky write-back error (takeWriteErr); skip RPC if set.
//  2. Clean-handle fast path: skip RPC if !dirty.
//  3. Drain the coalescer in memory (pending may be nil).
//  4. Generate a requestID once (outside any retry) for idempotency.
//  5. Call wh.drain.Drain → leafFlush (WriteAndFlush RPC) — one RTT.
//  6. Clear dirty on success.
func (wh *walHandle) flush(ctx context.Context) proto.FsError {
	if st := wh.takeWriteErr(); st != proto.FsError_FS_OK {
		return st
	}
	if !wh.isDirty() {
		return proto.FsError_FS_OK
	}
	wh.sendMu.Lock()
	defer wh.sendMu.Unlock()
	covered := wh.writeGen.Load() // under sendMu: every write ≤ covered is buffered or sent
	var pendingOff int64
	var pendingData []byte
	if wh.coalescer != nil {
		if pending := wh.coalescer.Drain(); pending != nil {
			pendingOff = pending.Offset
			pendingData = pending.Data
		}
	}
	requestID := uuid.NewString()
	leafFlush := func(ctx context.Context, data []byte, off int64, reqID string) proto.FsError {
		return wh.b.writeAndFlushImpl(ctx, wh.leaf, data, off, reqID)
	}
	var st proto.FsError
	if wh.leaf.path.Detached() {
		// The handle's file was unlinked or replaced (possibly by an op the
		// write cache deferred): its name now means nothing or another file,
		// so nothing may be recorded under it. Write to the handle's own
		// server fd — the file it actually has open (#279).
		st = leafFlush(ctx, pendingData, pendingOff, requestID)
	} else {
		st = wh.drain.Drain(ctx, wh.leaf.path, pendingData, pendingOff, requestID, leafFlush)
	}
	if st == proto.FsError_FS_OK {
		wh.markClean(covered)
	}
	return st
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
func (wh *walHandle) fsyncPrep() (uint64, proto.FsError) {
	if st := wh.takeWriteErr(); st != proto.FsError_FS_OK {
		return 0, st
	}
	// Sampled BEFORE the drain: a write racing it may still sit in the
	// coalescer afterwards, and must keep the handle dirty.
	covered := wh.writeGen.Load()
	return covered, wh.drainCoalescer()
}

// ── Release ───────────────────────────────────────────────────────────────────

// release implements the coalescing-state cleanup for Release. Logs the sticky
// write-back error (if any) and drains the coalescer best-effort. The leaf
// Release RPC is issued by BackendClient.Release after this call.
//
// Ordering mirrors the pre-refactor BackendClient.Release body:
//
//	takeWriteErr → log sticky error → drainCoalescer → log drain error
func (wh *walHandle) release() {
	wh.sendMu.Lock()
	if wh.idleTimer != nil {
		wh.idleTimer.Stop()
		wh.idleTimer = nil
	}
	wh.sendMu.Unlock()
	if st := wh.takeWriteErr(); st != proto.FsError_FS_OK {
		log.Log.Error("sticky write-back error on Release: acked bytes were lost in an earlier coalesced flush",
			zap.String("path", wh.leaf.path.Get()), zap.Stringer("status", st))
	}
	if st := wh.drainCoalescer(); st != proto.FsError_FS_OK {
		log.Log.Error("error draining coalescer on Release",
			zap.String("path", wh.leaf.path.Get()), zap.Stringer("status", st))
	}
}

// ── CopyFileRange helper ──────────────────────────────────────────────────────

// coalescerDrainFor drains the coalescer for fh. Used by CopyFileRange and
// Lseek which drain pending bytes before server-side operations that must
// observe current file state. Every handle is a *walHandle (newFileHandle
// always wraps), so a handle without one has nothing buffered.
func (b *BackendClient) coalescerDrainFor(fh backend.FileHandle) proto.FsError {
	if wh := resolveWalHandle(fh); wh != nil {
		return wh.drainCoalescer()
	}
	if resolveHandle(fh) != nil {
		return proto.FsError_FS_OK
	}
	return proto.FsError_FS_EBADF
}

// ── per-path writer registry ──────────────────────────────────────────────────

// registerWriter records wh as an open, coalescing writer of its path.
func (b *BackendClient) registerWriter(wh *walHandle) {
	if wh.coalescer == nil {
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
}

func (b *BackendClient) unregisterWriter(wh *walHandle) {
	b.writersMu.Lock()
	defer b.writersMu.Unlock()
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
// (a plain streaming Write here added one RPC per file to `cp -a`, whose
// futimens arrives while the file's bytes are still buffered). A failed flush
// is recorded stickily on its handle (surfaced by that handle's next Flush),
// exactly like a failed coalesced batch flush.
func (b *BackendClient) drainPathWriters(ctx context.Context, path string) {
	b.writersMu.Lock()
	var handles []*walHandle
	for wh := range b.writers[path] {
		handles = append(handles, wh)
	}
	b.writersMu.Unlock()
	b.drainWriters(ctx, handles)
}

// drainDirWriters is drainPathWriters for every file directly inside dir.
func (b *BackendClient) drainDirWriters(ctx context.Context, dir string) {
	b.writersMu.Lock()
	var handles []*walHandle
	for p, set := range b.writers {
		if p == "" || backend.ParentPath(p) != dir {
			continue
		}
		for wh := range set {
			handles = append(handles, wh)
		}
	}
	b.writersMu.Unlock()
	b.drainWriters(ctx, handles)
}

func (b *BackendClient) drainWriters(ctx context.Context, handles []*walHandle) {
	// The buffered bytes belong to OTHER handles (possibly other processes)
	// and were already acked to them; flush empties the coalescer before its
	// RPC, so a cancellation of THIS caller's op (a FUSE interrupt of an
	// unrelated read/chmod) must not be able to abort it. Detach from the
	// caller's cancellation; the RPC retry window still bounds it.
	dctx := context.WithoutCancel(ctx)
	for _, wh := range handles {
		if !wh.coalescer.HasPending() {
			continue
		}
		if st := wh.flush(dctx); st != proto.FsError_FS_OK {
			wh.recordWriteErr(st)
		}
	}
}
