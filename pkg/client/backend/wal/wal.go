// Package wal — wal.go: WAL Coordinator.
//
// The Coordinator is the central object that ties the WAL log, the in-memory
// overlay, and the delegation Manager together into the single WriteDrain
// implementation that the transport layer calls on every walHandle.flush().
//
// # Delegation routing
//
// On Drain:
//   - If mgr.IsWriteDelegated(path) → the write is DEFERRED: RecordOp appends
//     an OpWrite to the BboltLog (durable) then applies it to the Overlay
//     (in-memory), and Drain returns FS_OK without calling wireFlush.
//     Zero-byte flushes (empty pending) are skipped — they carry no data and
//     would pollute the log.
//   - If the path's region is DRAINING under an in-flight recall (or a rename
//     admission barrier) → Drain PARKS in Manager.WaitDrained until the drain
//     resolves, then re-decides: grant retained (failed recall flush) → defer;
//     grant gone (completed handoff) → wireFlush. It never wire-writes
//     mid-drain — a wire Write would race the in-flight recall Apply stream
//     carrying OLDER deferred writes for the same path (lost update).
//   - Otherwise (genuinely undelegated) → wireFlush is called immediately
//     (unchanged behavior for non-delegated paths). The log and overlay are
//     not touched.
//
// "Genuinely undelegated" is decided from ONE atomic Manager.AdmissionState
// snapshot (!delegated && !draining), never from two separate oracle reads —
// a failed recall flush can end the drain grant-RETAINED between two reads,
// making a refused-then-not-draining sequence look wire-safe while older
// deferred ops for the path still sit in the WAL.
//
// # Import direction
//
// wal imports transport (for the WriteDrain interface assertion); transport
// must NOT import wal — the dependency arrow is wal → transport, not the
// reverse. This is enforced by the compile-time assertion below.
package wal

import (
	"bytes"
	"context"
	stderrors "errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/client/backend/transport"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"
	"go.uber.org/zap"
)

// compile-time assertion: Coordinator must satisfy transport.WriteDrain.
var _ transport.WriteDrain = (*Coordinator)(nil)

// ErrNotDelegated is returned by RecordOp when the op's path (or NewPath) is
// not write-delegated at append time — either never delegated, or its region
// is draining under an in-flight recall. Callers fall back to the synchronous
// (wire) path, optionally after Manager.WaitDrained.
var ErrNotDelegated = stderrors.New("wal: path not write-delegated")

// ErrNotOwned is returned by RecordOp when an OpRename's source is not a full
// overlay-create node (it is absent, tombstoned, or a base-delta) at append
// time. Only an overlay-owned source can be re-homed by a deferred rename;
// anything else must run synchronously (Layer.Rename's barrier path). Decided
// under recordMu, atomically with the append — an unlocked pre-check could
// race a concurrent commitFlushed clearing the node between decision and
// append.
// ErrQuarantined is RecordOp's refusal for a poisoned path (a refused op is
// quarantined there) while its grant is still held. It wraps ErrNotDelegated
// so callers take their synchronous fallback, but unlike a plain
// ErrNotDelegated under a held grant it is final, not an admission race:
// retry loops must not spin on it (#296). Quarantining moved every pending op
// touching the path out of the log, so the synchronous path is safe.
var ErrQuarantined = fmt.Errorf("%w: path quarantined", ErrNotDelegated)

var ErrNotOwned = stderrors.New("wal: rename source not overlay-owned")

// Coordinator ties the WAL log, the pending overlay, and the delegation
// Manager together. It implements transport.WriteDrain so the transport layer
// can route Flush calls to the WAL (delegated paths) or the wire (all others).
//
// Concurrency: all methods are safe for concurrent use. BboltLog and Overlay
// each manage their own concurrency; delegation.Manager is also concurrent-safe.
// flushMu serialises Apply streams so concurrent Fsync/interval/size triggers
// never double-send. capMu + capCond guard the size-cap backpressure path.
type Coordinator struct {
	mgr     *delegation.Manager
	log     *BboltLog
	overlay *Overlay

	// names orders writes recorded by an open handle's name against deferred
	// renames and unlinks. Drain reads the handle's live path and records under
	// it holding the read lock; the Layer records a rename or unlink and moves
	// or detaches the handles holding the write lock. (Layer.nsMu cannot do
	// this: a stat, a listing or the idle flush drains other handles' buffers
	// without it.) Innermost: nothing that may drain runs under it.
	names sync.RWMutex

	// flushFailures counts consecutive failed interval flushes.
	flushFailures atomic.Int64
	off           atomic.Bool // see SetOff

	// cfg holds the optional flush configuration set via functional options.
	cfg flushConfig

	// onLoss is the hook called on an ordered halt (FailedSeq > 0) or gen-fence.
	// Default is nil (no-op). Set via WithOnLoss.
	// reason identifies the loss path: "apply-failure" (any Flush trigger,
	// including a recall-window flush — FlushForRecall routes through Flush and
	// does not get its own label), "gen-fenced", "wal-unreadable".
	onLoss func(reason string, lostOps []Op, fe proto.FsError)
	// onFenced, when set, is told the gen of a replay the server fenced
	// (ESTALE) — the client must stop deferring under that dead grant.
	onFenced func(gen uint64)
	// writeThrough, when set, reports a path whose writes must not be
	// deferred (a hard-linked file, #267); the Layer installs it.
	writeThrough func(ctx context.Context, path string) bool
	// onRecalled, when set, runs once everything a recall of root covers is on
	// the server, and before the grant is given back.
	onRecalled func(ctx context.Context, root string)
	// onCleanClose, when set, runs at the end of a Close whose final flush
	// succeeded (nothing left pending): the WAL identity is leaving cleanly.
	onCleanClose func()
	// quarantine, when set, keeps ops the server permanently refused instead
	// of discarding them; nil = the old discard-and-log behaviour.
	quarantine *Quarantine
	// refusals holds the errors of quarantined ops until somebody was told.
	refusals refusals

	// onFlushed, if set, is called with the flushed ops in processAck just before
	// the overlay is cleared for them. The Layer wires it to invalidate the inner
	// cache for each flushed path so a post-flush read falls through to the
	// authoritative server, not a stale cache hit. Per-flush (not per-op) to keep
	// the cache warm between flushes. nil = no-op.
	onFlushed func(sent []Op)

	// watermark is the highest seq durably acked by the server. Written only
	// inside Flush/Replay (which hold flushMu); read concurrently by
	// pendingCount (under capMu). Use atomic load/store to avoid a race.
	watermark atomic.Uint64

	// flushMu serialises all Apply streams (Flush, Replay, Fsync, interval, size).
	flushMu flushMuType
	// sentThrough, superseded and batchBytes are guarded by flushMu.
	// sentThrough: the server may have applied ops up to this seq although it did
	// not confirm them. superseded is the set of the flush at hand; batchBytes is
	// the size of its batches (see applyBatch).
	sentThrough uint64
	superseded  map[uint64]bool
	batchBytes  int

	// recordMu makes a RecordOp's (log.Append + overlay.Apply) atomic with the
	// flush path's (log.Truncate + overlay rebuild) in commitFlushed, so an op
	// recorded DURING an in-flight flush is never wiped from the overlay without
	// being re-applied from the log. Lock ordering: recordMu is OUTERMOST;
	// overlay.mu is taken inside it; flushMu is independent and RecordOp never
	// takes it; waitForCap() runs OUTSIDE recordMu (a capped RecordOp must not
	// hold recordMu while waiting for a flush to drain — that would deadlock).
	recordMu sync.Mutex
	// closed (under recordMu) refuses further deferral once Close has drained
	// the log: a write arriving after that goes synchronous (nothing older is
	// pending, so it cannot be overtaken).
	closed bool

	// capMu and capCond guard the size-cap backpressure path.
	capMu   sync.Mutex
	capCond *sync.Cond
	// flushing is set to true while a background drain flush is in flight,
	// ensuring at most one such goroutine runs at a time (see waitForCap).
	flushing atomic.Bool

	// flushStop and flushStopOnce control the interval goroutine lifecycle.
	flushStop     chan struct{}
	flushStopOnce sync.Once

	// flusherWg tracks the running interval-flush goroutine AND the startup
	// replay goroutine so Close can wait for both to exit before closing the log.
	flusherWg sync.WaitGroup

	// startupReplayCancel cancels the context passed to the startup replay
	// goroutine (launched via StartupReplay). stopFlusher calls this alongside
	// closing flushStop so Close blocks only until the replay goroutine exits.
	// Nil if StartupReplay was never called.
	startupReplayCancel context.CancelFunc
}

// NewCoordinator returns a Coordinator. mgr is the delegation oracle; log and
// overlay hold the durable + in-memory pending state respectively. opts are
// applied in order and enable flush behaviour (WithApplyFactory, WithVolume, etc.).
//
// If no WithOnLoss option is supplied the Coordinator installs a default hook
// that calls logDataLost (loud ERROR log + WalDataLost metric) using the
// (identity, volume) derived from the final cfg (after all opts are applied).
func NewCoordinator(mgr *delegation.Manager, log *BboltLog, overlay *Overlay, opts ...Option) *Coordinator {
	c := &Coordinator{
		mgr:       mgr,
		log:       log,
		overlay:   overlay,
		flushStop: make(chan struct{}),
		// An earlier process may have sent what it left in the log.
		sentThrough: log.LastSeq(),
	}
	c.capCond = sync.NewCond(&c.capMu)
	for _, opt := range opts {
		opt(c)
	}

	// Install the default loud-loss hook when the caller hasn't provided one.
	if c.onLoss == nil {
		c.onLoss = c.defaultOnLoss()
	}
	return c
}

// Drain implements transport.WriteDrain.
//
// Delegated path: appends an OpWrite to the log (durable) and applies it to
// the overlay (in-memory), then returns FS_OK without touching the wire.
// Zero-byte pending data on a delegated path is a no-op (fast-path: skip the
// log entry for a clean Flush that had nothing coalesced).
//
// Genuinely undelegated path (no drain in flight): calls wireFlush directly —
// byte-identical to the pre-Task-10 wire-drain behavior.
//
// Mid-drain, Drain PARKS until resolved instead of falling back to the wire.
// The old "synchronous is always coherent" reasoning is wrong there: a wire
// Write issued while the region drains races the in-flight recall Apply
// stream, which may carry OLDER deferred writes for the same path — the
// server serializes the two arbitrarily, so the newer bytes can be silently
// overwritten by the older (lost update).
//
// The wire exit is decided ONLY from the single atomic AdmissionState
// snapshot at the top of the loop: both false ⇒ either the path was never
// delegated (no deferred op can be racing an Apply), or the handoff completed
// — the grant can only be gone after a SUCCESSFUL recall flush, so the
// recalled prefix is durably applied (or loudly lost) and a wire write cannot
// be overtaken. No post-refusal check may wire: a refusal only proves the
// state at RecordOp's admission read, and a drain ending grant-RETAINED
// (failed recall flush) right after it would make a separate "not draining"
// read look wire-safe while the retained deferred ops still sit in the WAL.
func (c *Coordinator) Drain(
	ctx context.Context,
	live *backend.LivePath,
	pendingData []byte,
	pendingOff int64,
	requestID string,
	wireFlush func(ctx context.Context, data []byte, off int64, reqID string) proto.FsError,
) proto.FsError {
	for {
		if live.Detached() {
			// Unlinked or replaced meanwhile: the name is not this file's any
			// more. The handle's own server fd still is. What was recorded before
			// goes first: it is older.
			if st := c.settleFile(ctx, live.File()); st != proto.FsError_FS_OK {
				return st
			}
			return wireFlush(ctx, pendingData, pendingOff, requestID)
		}
		path := live.Get()
		delegated, draining := c.mgr.AdmissionState(path)
		if !delegated && !draining {
			// Single-snapshot both-false: no pending op for this path can
			// exist or be racing an Apply — the wire is safe.
			return wireFlush(ctx, pendingData, pendingOff, requestID)
		}
		if len(pendingData) == 0 {
			return proto.FsError_FS_OK
		}
		if !draining && c.writeThrough != nil && c.writeThrough(ctx, path) {
			// Settle anything already pending for the path first, so the
			// wire write cannot be overtaken by an older deferred one.
			if c.Has(path) {
				if st := c.FsyncOf(ctx, path); st != proto.FsError_FS_OK {
					return st
				}
			}
			return wireFlush(ctx, pendingData, pendingOff, requestID)
		}
		op := Op{Kind: OpWrite, Path: path, File: live.File(), Offset: pendingOff, Data: pendingData}
		c.names.RLock()
		if live.Detached() || live.Get() != path {
			c.names.RUnlock()
			continue // a deferred rename or unlink got in between
		}
		err := c.RecordOp(op)
		c.names.RUnlock()
		if err == nil {
			return proto.FsError_FS_OK
		}
		if !stderrors.Is(err, ErrNotDelegated) {
			return proto.FsError_FS_EIO
		}
		if stderrors.Is(err, ErrQuarantined) {
			// Final, not an admission race: nothing for the path is pending
			// (quarantining moved it all out of the log), so the wire is safe.
			return wireFlush(ctx, pendingData, pendingOff, requestID)
		}
		// Refused. If a drain is in flight, park; either way the top-of-loop
		// snapshot re-decides atomically (a drain that ended grant-RETAINED
		// re-admits next iteration; grant-GONE exits to the wire). Every
		// iteration therefore returns, parks, or observes a state transition
		// — the loop cannot spin without progress.
		if _, d := c.mgr.AdmissionState(path); d {
			if ctx.Err() != nil {
				// Dead ctx while a drain is in flight: fail closed. Writing
				// to the wire here could still be overtaken by the in-flight
				// Apply.
				return proto.FsError_FS_EIO
			}
			c.mgr.WaitDrained(ctx, path)
		}
	}
}

// Stats is a snapshot of the write cache's state for `gmountie status`.
type Stats struct {
	PendingOps   int64
	PendingBytes int64
	// PendingSince is since when the oldest pending write waits for the server
	// (zero when nothing is pending).
	PendingSince time.Time
	// FlushFailures counts consecutive failed background flushes.
	FlushFailures int64
	// Quarantined counts writes the server refused (see `gmountie wal status`).
	Quarantined int
	// QuarantinedBefore is how many of them are from before this mount.
	QuarantinedBefore int
	// Off: the server does not allow write caching, so writes go straight to it.
	Off bool
	// Dir is the folder with the write log and the quarantine.
	Dir string
}

// SetOff records whether the server allows write caching, for Stats.
func (c *Coordinator) SetOff(off bool) { c.off.Store(off) }

// Stats returns the current write-cache state.
func (c *Coordinator) Stats() Stats {
	st := Stats{
		PendingOps:        c.log.PendingOps(),
		PendingBytes:      c.log.PendingBytes(),
		PendingSince:      c.log.PendingSince(),
		FlushFailures:     c.flushFailures.Load(),
		Quarantined:       c.quarantine.Len(),
		QuarantinedBefore: c.quarantine.before(),
		Off:               c.off.Load(),
	}
	if c.quarantine != nil {
		st.Dir = filepath.Dir(c.quarantine.path)
	}
	return st
}

// BeforeWire implements transport.WireGate: a handle is about to stream bytes
// for live straight to the server (a big write, a coalescer overflow or
// drain). When the WAL holds pending ops for it, they are applied first —
// the direct write must land after, not under, e.g. a deferred O_TRUNC.
func (c *Coordinator) BeforeWire(ctx context.Context, live *backend.LivePath) proto.FsError {
	if live.Detached() {
		if st := c.settleFile(ctx, live.File()); st != proto.FsError_FS_OK {
			return st
		}
		return c.refusals.takeFile(live.File())
	}
	path := live.Get()
	if !c.Has(path) {
		return c.refusals.take(path)
	}
	return c.FsyncOf(ctx, path)
}

// settleFile puts the pending writes of file on the server. It is for a file that
// has lost its name since they were recorded under it: nobody finds them by name.
func (c *Coordinator) settleFile(ctx context.Context, file backend.FileID) proto.FsError {
	if file.Ino != 0 && c.log.PendingFor(file) {
		return c.Fsync(ctx)
	}
	return proto.FsError_FS_OK
}

// RecordOp admits, gen-stamps, and durably appends op, then applies it to the
// in-memory overlay.
//
// Admission (IsWriteDelegated) happens INSIDE recordMu, atomically with the
// append. Combined with FlushForRecall's recordMu barrier this closes the
// recall TOCTOU: once a recall marks a region draining and takes the barrier,
// every already-admitted op is in the log (the snapshot sees it) and every
// later op is refused (ErrNotDelegated → synchronous fallback).
//
// The op is stamped with the covering grant's gen so the server's revoked-gen
// fence can reject it if the grant is revoked before the op is flushed
// (machine-death handoff → stale replay).
func (c *Coordinator) RecordOp(op Op) error {
	// Cheap pre-check outside the cap wait so an undelegated op never blocks
	// on backpressure. Re-checked authoritatively under recordMu below.
	if !c.mgr.IsWriteDelegated(op.Path) {
		return ErrNotDelegated
	}

	// Backpressure: block while the pending WAL is at its cap. MUST run
	// outside recordMu: a capped RecordOp waits here for a flush to drain the
	// log, and the flush's commitFlushed takes recordMu — holding it here
	// would deadlock.
	if err := c.waitForCap(); err != nil {
		return err
	}

	c.recordMu.Lock()
	defer c.recordMu.Unlock()
	if c.closed {
		return ErrNotDelegated
	}
	if !c.mgr.IsWriteDelegated(op.Path) ||
		(op.NewPath != "" && !c.mgr.IsWriteDelegated(op.NewPath)) {
		return ErrNotDelegated
	}
	// A poisoned path (a refused op is quarantined there) is written
	// synchronously: the server's verdict reaches the application directly
	// instead of piling more deferred ops onto a path that cannot apply.
	if q := c.quarantine; q != nil && (q.Covers(op.Path) || q.Covers(op.NewPath)) {
		return ErrQuarantined
	}
	// A rename's overlay-ownership decision must be atomic with the append:
	// checked outside recordMu, a concurrent commitFlushed could clear the
	// full-create node between the check and the append — applyRename would
	// then tombstone the source and synthesize nothing at the destination
	// (both paths ENOENT locally until the next flush). recordMu → overlay.mu
	// is the established nesting (overlay.Apply below runs under recordMu too).
	if op.Kind == OpRename && !c.overlay.OwnsFull(op.Path) {
		return ErrNotOwned
	}
	op.Gen = c.mgr.GenFor(op.Path)
	// The op outlives this call (the log persists it, the overlay keeps it),
	// but its byte slices are the caller's: go-fuse reuses a request buffer
	// for the next request. Own copies of them — a deferred setxattr's value
	// used to alias it, so the next request rewrote the pending value and the
	// flush replayed someone else's bytes.
	op.Data = bytes.Clone(op.Data)
	op.XattrValue = bytes.Clone(op.XattrValue)
	if _, err := c.log.Append(op); err != nil {
		return errors.Wrap(err, "wal RecordOp")
	}
	c.overlay.Apply(op)
	return nil
}

// commitFlushed drops the flushed prefix (seq ≤ through) from the durable log
// and rebuilds the overlay from the SURVIVING ops (seq > through). Those
// survivors are exactly the ops recorded during the in-flight Apply — they were
// not part of this flush's batch and must remain visible (read-your-own-writes)
// until a later flush persists them. The old code cleared the entire overlay
// (DropSubtree("")), wiping these in-flight writes → npm-install ENOENT.
//
// Atomic w.r.t. RecordOp via recordMu: no op can be appended between the
// truncate and the rebuild, so Replay(0) observes exactly the survivors.
// overlay.Reset rebuilds under a single overlay.mu hold (no partial-overlay
// reads). recordMu is the outermost lock here; the caller (processAck) holds
// flushMu, which is independent.
func (c *Coordinator) commitFlushed(through uint64) {
	c.recordMu.Lock()
	defer c.recordMu.Unlock()
	c.truncateLogged(through)
	remaining, err := c.log.Replay(0)
	if err != nil {
		// Can't re-derive the survivors — fall back to clearing everything. This
		// loses in-flight writes from the overlay but they remain in the log and
		// flush next cycle; correctness over the read-your-own-writes window.
		log.Log.Warn("wal commitFlushed: replay remaining log failed; clearing overlay (in-flight writes will reappear on next flush)",
			zap.Uint64("through", through), zap.Error(err))
		c.overlay.DropSubtree("")
		return
	}
	c.overlay.Reset(remaining)
}

// ── Read accessors (thin pass-throughs to Overlay) ────────────────────────────
//
// These keep the Overlay encapsulated behind the Coordinator: the Layer never
// calls it directly.

// Stat returns the pending overlay state for path.
// See Overlay.Stat for the full contract.
func (c *Coordinator) Stat(path string) (attr *backend.Attr, ok bool, tombstoned bool, baseDelta bool, valid uint32) {
	return c.overlay.Stat(path)
}

// Has returns true if path has any pending state in the overlay (including a
// tombstone). Used by the Layer to decide whether to consult the overlay at all.
func (c *Coordinator) Has(path string) bool {
	return c.overlay.Has(path)
}

// OwnsFull reports whether path is a file/dir the overlay created (see
// Overlay.OwnsFull).
func (c *Coordinator) OwnsFull(path string) bool { return c.overlay.OwnsFull(path) }

// Masked reports whether path's base view is hidden by a pending ancestor
// (see Overlay.Masked).
func (c *Coordinator) Masked(path string) bool { return c.overlay.Masked(path) }

// HasAncestor reports whether a strict ancestor of path has pending state.
func (c *Coordinator) HasAncestor(path string) bool { return c.overlay.HasAncestor(path) }

// OwnsDir reports whether path is an overlay-created directory (see
// Overlay.OwnsDir).
func (c *Coordinator) OwnsDir(path string) bool { return c.overlay.OwnsDir(path) }

// HasSubtree reports whether any pending overlay state exists at or under root.
// See Overlay.HasSubtree.
func (c *Coordinator) HasSubtree(root string) bool {
	return c.overlay.HasSubtree(root)
}

// Epoch returns the durable WAL-epoch (minted in wal.db at creation) that
// stamps this coordinator's WalOps and DelegationRequests, so the server keys
// its dedup watermark + gen-fence by (identity, volume, epoch).
func (c *Coordinator) Epoch() string {
	return c.log.Epoch()
}

// ListMerge produces a merged directory listing for dirPath, overlaying pending
// overlay state over base entries. See Overlay.ListMerge for the full contract.
func (c *Coordinator) ListMerge(dirPath string, base []backend.DirEntryPlus) []backend.DirEntryPlus {
	return c.overlay.ListMerge(dirPath, base)
}

// ReadMerge overlays pending bytes for path over the base byte slice.
// See Overlay.ReadMerge for the full contract.
// SnapshotFile: see Overlay.SnapshotFile.
func (c *Coordinator) SnapshotFile(path string) (*orphanFile, bool) {
	return c.overlay.SnapshotFile(path)
}

// PendingModeChange: see Overlay.PendingModeChange.
func (c *Coordinator) PendingModeChange(path string) bool { return c.overlay.PendingModeChange(path) }

func (c *Coordinator) ReadMerge(path string, off int64, base []byte, limit int) []byte {
	return c.overlay.ReadMerge(path, off, base, limit)
}

// Xattr returns the pending xattr state for the named attribute on path.
// See Overlay.Xattr for the full contract.
func (c *Coordinator) Xattr(path, name string) (val []byte, set bool, removed bool) {
	return c.overlay.Xattr(path, name)
}

// Readlink, XattrNames and FullMode expose the overlay's pending symlink
// target, xattr names and created-node mode (see Overlay).
func (c *Coordinator) Readlink(path string) (string, bool, bool) { return c.overlay.Readlink(path) }

func (c *Coordinator) XattrNames(path string) (set, removed []string, full, gone bool) {
	return c.overlay.XattrNames(path)
}

func (c *Coordinator) FullMode(path string) (uint32, bool) { return c.overlay.FullMode(path) }

// RebuildOverlay replays all ops from the durable log (fromSeq=0) and applies
// each to the in-memory overlay. It is called at mount time when an existing
// wal.db is found after a dead-process crash, so RYOW is correct immediately
// for any delegation grants re-acquired during the current mount — before the
// async startup Replay has flushed the ops to the server.
//
// Returns nil when the log is empty (no-op, common case on first mount).
// Returns an error if the log cannot be read; in that case onLoss is called
// with reason "wal-unreadable" so the event is surfaced to ops.
func (c *Coordinator) RebuildOverlay() error {
	ops, err := c.log.Replay(0)
	if err != nil {
		if c.onLoss != nil {
			c.onLoss("wal-unreadable", nil, proto.FsError_FS_EIO)
		}
		return errors.Wrap(err, "wal: RebuildOverlay read log")
	}
	for _, op := range ops {
		c.overlay.Apply(op)
	}
	return nil
}

// StartupReplay runs the dead-process recovery flush in the background.  It
// reads all durable ops from wal.db (fromSeq=0) and sends them to the server
// via the Apply RPC.  It is called at mount time, after establishMount, when
// wal.db may contain un-acked ops from a previous crashed process.
//
// The goroutine is tracked by flusherWg so Close() waits for it before
// closing the log — preventing a data race between the goroutine's
// log.Replay call and log.Close().  ctx is stored as startupReplayCancel; the
// stopFlusher path (called by Close) cancels it so a network-stuck Apply
// stream does not make Close block indefinitely.
//
// When ctx is cancelled mid-replay (i.e. a fast unmount), the goroutine logs
// at DEBUG level and exits cleanly — not an ERROR, since there is no data loss
// (ops are still in wal.db for the next mount).
//
// StartupReplay must be called at most once per Coordinator.
func (c *Coordinator) StartupReplay(ctx context.Context) {
	replayCtx, cancel := context.WithCancel(ctx)
	c.startupReplayCancel = cancel

	c.flusherWg.Add(1)
	go func() {
		defer c.flusherWg.Done()
		defer cancel()
		if err := c.Replay(replayCtx, 0); err != nil {
			// Teardown cancellation is not a data-loss event: the ops remain
			// in wal.db and will be replayed on the next mount.
			if replayCtx.Err() != nil {
				log.Log.Debug("startup WAL replay cancelled during unmount; ops remain in wal.db",
					zap.String("volume", c.cfg.volume))
				return
			}
			log.Log.Error("startup WAL replay failed; un-acked ops remain in wal.db for next mount",
				zap.String("volume", c.cfg.volume),
				zap.Error(err))
		}
	}()
}

// Close stops the interval flusher goroutine (if running), performs a final
// synchronous flush of all pending WAL ops, then closes the underlying WAL log.
//
// Ordering: stopFlusher → flusherWg.Wait → final Flush (checked) → log.Close.
// Stopping the interval goroutine first prevents a race where both the goroutine
// and the final flush attempt concurrent Apply streams.
//
// Flush failure modes have different semantics:
//   - Ordered halt (server ENOENT/EPERM etc.): processAck fires onLoss (loud
//     ERROR log + WalDataLost metric) before returning the error. The log tail
//     is truncated — ops are permanently gone. The joined error signals an
//     unclean unmount.
//   - Transport failure (server unreachable): onLoss does NOT fire and the log
//     is NOT truncated — ops remain durably in wal.db for next-mount replay
//     . The joined error still signals an unclean unmount so callers
//     can log or surface it.
//
// If applyFactory is nil (coordinator built without flush options — should not
// happen after the single.go wiring is correct, but guarded defensively), the
// final flush is skipped to avoid a "no Apply factory" error that would mask the
// real empty-factory bug; the log is still closed cleanly.
//
// The Overlay and delegation.Manager have their own lifecycles and are NOT closed
// here.
// finalFlush is Close's flush: transient failures (see isTransientFlushErr)
// are retried with backoff for closeFlushWindow, so an unmount racing a server
// restart still delivers the writes instead of leaving them in wal.db.
func (c *Coordinator) finalFlush(maxSeq uint64) error {
	window := c.cfg.closeFlushWindow
	if window == 0 {
		window = defaultCloseFlushWindow
	}
	deadline := time.Now().Add(window)
	backoff := 100 * time.Millisecond
	for {
		err := c.Flush(context.Background(), maxSeq)
		if err == nil || !isTransientFlushErr(err) || window < 0 || time.Now().After(deadline) {
			return err
		}
		log.Log.Warn("wal close: final flush failed transiently; retrying", zap.Error(err))
		time.Sleep(backoff)
		if backoff < time.Second {
			backoff *= 2
		}
	}
}

func (c *Coordinator) Close() error {
	c.stopFlusher()
	c.flusherWg.Wait()

	// Drain until the log is EMPTY, then close admission atomically with that
	// observation. A single flush through the last seq is not enough: during
	// an unmount the kernel's asynchronous RELEASEs still drain buffered
	// writes into the log after the flush's snapshot — those ops were left in
	// wal.db, and (with the clean-close release below revoking the gen) fenced
	// and discarded on the next mount. Found dogfooding a tar extract.
	var flushErr error
	for round := 0; ; round++ {
		c.recordMu.Lock()
		if c.log.PendingOps() == 0 || c.cfg.applyFactory == nil || flushErr != nil || round >= maxCloseDrainRounds {
			c.closed = true
			c.recordMu.Unlock()
			break
		}
		through := c.log.LastSeq()
		c.recordMu.Unlock()
		flushErr = c.finalFlush(through)
	}
	pending := c.log.PendingOps()
	if flushErr == nil && pending > 0 && c.cfg.applyFactory != nil {
		flushErr = errors.Errorf("wal: %d ops still pending after %d close drain rounds", pending, maxCloseDrainRounds)
	}

	closeErr := c.log.Close()
	// Release the delegations only when nothing is left to replay: releasing
	// revokes the gen, which would fence the leftover ops on the next mount.
	if flushErr == nil && pending == 0 && c.onCleanClose != nil {
		c.onCleanClose()
	}
	return stderrors.Join(flushErr, closeErr)
}

// maxCloseDrainRounds bounds Close's flush-until-empty loop (each round
// flushes everything recorded so far; late records are few).
const maxCloseDrainRounds = 16
