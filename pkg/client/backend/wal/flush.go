package wal

// flush.go — WAL flush triggers and Apply client-streaming.
//
// # Flush contract
//
// Flush(ctx, throughSeq) streams the contiguous WAL prefix [watermark+1..throughSeq]
// to the server via the Apply client-streaming RPC and processes the single
// ApplyAck:
//
//   - Success (FailedSeq == 0): Truncate log [..ack.Watermark], clear overlay,
//     advance local watermark to ack.Watermark.
//   - Transient halt (FailedSeq > 0, Fserr == FS_EAGAIN): the server refused
//     the tail on delegation contention. Truncate only the committed prefix
//     [..ack.Watermark]; ops ≥ FailedSeq stay in the log and overlay for the
//     next flush trigger to retry. NOT a data-loss event — onLoss is not
//     called. Returns a non-nil error naming the transient halt.
//   - Permanent halt (FailedSeq > 0, any other Fserr): Truncate the committed
//     prefix [..ack.Watermark], clear overlay for those seqs, call onLoss for
//     ops at/after FailedSeq, then also truncate and clear the lost tail so
//     the poisoned ops are not re-sent. Returns a non-nil error wrapping the
//     loss.
//
// # Replay
//
// Replay(ctx, resumeWatermark) fetches all ops with seq > resumeWatermark from the
// durable log and streams them via Apply. Used on reconnect: the caller passes the
// watermark from SessionResumeReply. On gen-fence or permanent failure the onLoss
// hook fires.
//
// # Thread safety
//
// A single flushMu guards all Apply streams so concurrent Fsync/interval/size
// triggers never double-send or race the watermark update. All other exported
// methods (RecordOp, Drain, etc.) remain safe; they do not hold flushMu.

import (
	"context"
	stderrors "errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/common/fsconv"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
)

// ErrTransientHalt marks a flush halted by transient delegation contention
// (the server answered FS_EAGAIN mid-Apply): the un-applied tail is retained
// in the WAL for the next flush trigger — nothing was lost. Callers detect it
// with errors.Is, e.g. the recall loop maps an aborted handoff's fserr to
// FS_EAGAIN (retryable) instead of FS_EIO.
var ErrTransientHalt = stderrors.New("wal: transient apply halt")

// flushConfig holds the options that enable flush behaviour. All fields are
// optional; a zero-value flushConfig means flushing is disabled (no-op).
type flushConfig struct {
	// volume is the volume name embedded in every WalOp inner request.
	// The server's Apply handler derives identity from the first op's Volume.
	volume string

	// caller is embedded in every WalOp inner request. nil is valid (server
	// falls back to session identity for squash mapping).
	caller *proto.Caller

	// applyFactory returns a fresh Apply stream. Called once per flush.
	applyFactory func(ctx context.Context) (proto.RpcFs_ApplyClient, error)

	// capOps is the maximum number of pending WAL entries before backpressure
	// kicks in. 0 means no cap.
	capOps int
	// capBytes caps the pending write payload the same way (0 = no cap).
	capBytes int64
	// flushTimeout bounds every batch of a flush, on top of the time its bytes
	// take on a slow line (see applyBatch): a stuck server must not pin a flush
	// forever. 0 = defaultFlushTimeout. It is also how long a capped RecordOp
	// waits without any progress before failing.
	flushTimeout time.Duration

	// maxApplyOps / maxApplyBytes bound a SINGLE Apply stream. A flush of a large
	// backlog (e.g. an offline/backlogged client reconnecting, or a recall flush
	// of a big delegated subtree) is split into multiple bounded Apply streams
	// instead of one unbounded stream. The server applies a stream op-by-op and
	// frees as it goes, but one continuous multi-thousand-op stream lets the Go
	// heap outrun GC under the memory limit → OOMKilled. Chunking lets the
	// handler return between batches so GC reclaims the burst. 0 ⇒ defaults below.
	maxApplyOps   int
	maxApplyBytes int

	// closeFlushWindow bounds how long Close keeps retrying a final flush that
	// failed transiently (server restarting, session being re-established).
	// 0 ⇒ defaultCloseFlushWindow; negative ⇒ a single attempt.
	closeFlushWindow time.Duration
}

// defaultCloseFlushWindow: an unmount right after a server restart must not
// leave the writes in wal.db just because the session was still recovering.
const defaultCloseFlushWindow = 30 * time.Second

// isTransientFlushErr reports whether a Flush error may succeed on retry: a
// transport failure (server unreachable, restarting, unknown session) or a
// transient ordered halt (EAGAIN: a recall in flight). Ordered-halt losses
// are final (the ops were discarded) and are not retried.
func isTransientFlushErr(err error) bool {
	if err == nil {
		return false
	}
	if stderrors.Is(err, ErrTransientHalt) {
		return true
	}
	switch grpcstatus.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return true
	}
	return false
}

const (
	// defaultMaxApplyOps caps ops per Apply stream. A normal interval flush is
	// well under this; only large backlogs/replays chunk.
	defaultMaxApplyOps = 2000
	// defaultMaxApplyBytes caps total OpWrite payload bytes per Apply stream so a
	// few large writes can't blow the batch up even under the op cap.
	defaultMaxApplyBytes = 16 << 20 // 16 MiB
)

// applyLimits returns the effective per-Apply-stream bounds (defaults applied).
func (c *Coordinator) applyLimits() (maxOps, maxBytes int) {
	maxOps, maxBytes = c.cfg.maxApplyOps, c.cfg.maxApplyBytes
	if maxOps <= 0 {
		maxOps = defaultMaxApplyOps
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxApplyBytes
	}
	return maxOps, maxBytes
}

// Option is a functional option for NewCoordinator.
type Option func(*Coordinator)

// WithVolume sets the volume name embedded in flushed WalOp inner requests.
func WithVolume(volume string) Option {
	return func(c *Coordinator) { c.cfg.volume = volume }
}

// WithCaller sets the caller embedded in flushed WalOp inner requests.
func WithCaller(caller *proto.Caller) Option {
	return func(c *Coordinator) { c.cfg.caller = caller }
}

// WithApplyFactory sets the factory that returns a fresh Apply client stream.
func WithApplyFactory(f func(ctx context.Context) (proto.RpcFs_ApplyClient, error)) Option {
	return func(c *Coordinator) { c.cfg.applyFactory = f }
}

// WithOnLoss sets the hook called when ops are permanently lost after an ordered
// halt; logDataLost by default.
func WithOnLoss(fn func(reason string, lostOps []Op, fe proto.FsError)) Option {
	return func(c *Coordinator) {
		c.onLoss = fn
	}
}

// WithOnFenced registers fn to be told the gen of a replay the server fenced
// (ordered halt with ESTALE): wire it to delegation.Manager.Fenced.
func WithOnFenced(fn func(gen uint64)) Option {
	return func(c *Coordinator) { c.onFenced = fn }
}

// WithOnCleanClose registers fn to run when Close's final flush succeeded —
// the client leaves with nothing pending and can release its delegations.
func WithOnCleanClose(fn func()) Option {
	return func(c *Coordinator) { c.onCleanClose = fn }
}

// defaultFlushTimeout bounds a background flush when none is configured.
const defaultFlushTimeout = 60 * time.Second

// ErrWALFull is returned by RecordOp when the pending WAL stayed at its cap
// (wal.max_pending_ops / max_pending_bytes) for flush_timeout: the server is
// not draining it. The write fails (EIO) rather than growing memory without
// bound — and it does not go synchronous either, which could reach the server
// ahead of that path's older pending ops and be overwritten by their replay.
var ErrWALFull = stderrors.New("wal: pending write log full (server not draining it)")

// WithCaps bounds the pending WAL: at maxOps ops or maxBytes write payload
// (0 = unbounded) RecordOp blocks until a flush makes room.
func WithCaps(maxOps int, maxBytes int64) Option {
	return func(c *Coordinator) {
		c.cfg.capOps = maxOps
		c.cfg.capBytes = maxBytes
	}
}

// WithFlushTimeout bounds the batches of a flush and the cap wait (see
// config.flushTimeout).
func WithFlushTimeout(d time.Duration) Option {
	return func(c *Coordinator) { c.cfg.flushTimeout = d }
}

// timeout is the configured flush timeout.
func (c *Coordinator) timeout() time.Duration {
	if d := c.cfg.flushTimeout; d > 0 {
		return d
	}
	return defaultFlushTimeout
}

const (
	// slowestLine (bytes/s) is the speed a batch may drop to before its flush
	// counts as stuck.
	slowestLine = 32 << 10
	// firstApplyBytes is the size of the batches until the speed of the line is
	// known, and minApplyBytes the smallest.
	firstApplyBytes = 4 << 20
	minApplyBytes   = 256 << 10
	// A batch that takes less than fastBatch is followed by a bigger one, and
	// one that takes more than slowBatch by a smaller one: what an interrupted
	// batch has sent is sent again.
	fastBatch = 3 * time.Second
	slowBatch = 15 * time.Second
)

// applyBatch sends one batch, for as long as its size takes on a slow line and
// the flush timeout on top. The caller holds flushMu.
func (c *Coordinator) applyBatch(ctx context.Context, batch []Op, bytes, maxBytes int) (*proto.ApplyAck, error) {
	limit := c.timeout() + time.Duration(bytes)*time.Second/slowestLine
	bctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	start := time.Now()
	ack, err := c.applyOps(bctx, batch)
	switch took := time.Since(start); {
	case err != nil:
		// The server may have applied any part of it.
		c.sentThrough = max(c.sentThrough, batch[len(batch)-1].Seq)
		if bctx.Err() != nil {
			c.batchBytes = max(c.batchBytes/4, minApplyBytes)
		}
	case took > slowBatch:
		c.batchBytes = max(c.batchBytes/2, minApplyBytes)
	case took < fastBatch && bytes >= c.batchBytes:
		c.batchBytes = min(c.batchBytes*4, maxBytes)
	}
	return ack, err
}

// superseded returns the seqs of the ops among ops whose path a later one removed,
// renamed, or renamed away the directory of. Only ops that the server may have
// applied already count: when they are sent again, such a path can be missing.
func superseded(ops []Op, sentThrough uint64) map[uint64]bool {
	gone := map[string]bool{}
	out := map[uint64]bool{}
	for i := len(ops) - 1; i >= 0; i-- {
		op := ops[i]
		if op.Seq > sentThrough {
			continue
		}
		if underAny(gone, op.Path) || (op.NewPath != "" && underAny(gone, op.NewPath)) {
			out[op.Seq] = true
		}
		switch op.Kind {
		case OpUnlink, OpRmdir, OpRename:
			gone[op.Path] = true
		}
	}
	return out
}

// underAny reports whether p or a directory above it is in set.
func underAny(set map[string]bool, p string) bool {
	if len(set) == 0 {
		return false
	}
	for {
		if set[p] {
			return true
		}
		i := strings.LastIndexByte(p, '/')
		if i < 0 {
			return false
		}
		p = p[:i]
	}
}

// WithQuarantine keeps ops the server permanently refuses in q (and writes
// their paths synchronously from then on) instead of discarding them.
func WithQuarantine(q *Quarantine) Option {
	return func(c *Coordinator) { c.quarantine = q }
}

// errQuarantined: an ordered halt was handled by quarantining the refused op
// (and the queued ops on its paths); the rest of the log is intact and the
// flush can continue.
var errQuarantined = stderrors.New("wal: refused op quarantined")

// WithCapOps sets the backpressure cap: RecordOp blocks when the WAL has more
// than capOps pending entries, until a flush drains it below the cap.
// 0 means no cap (default).
func WithCapOps(cap int) Option {
	return func(c *Coordinator) { c.cfg.capOps = cap }
}

// ── applyOps ──────────────────────────────────────────────────────────────────

// applyOps opens a single Apply stream, sends every op as a WalOp, half-closes,
// and returns the server's ApplyAck. It is the single shared primitive for Flush
// and Replay. The caller holds flushMu.
//
// On stream.Send error the function stops sending and calls CloseAndRecv to get
// any partial ack the server may have buffered. On CloseAndRecv error it returns
// a nil ack and the transport error.
func (c *Coordinator) applyOps(ctx context.Context, ops []Op) (*proto.ApplyAck, error) {
	if c.cfg.applyFactory == nil {
		return nil, errors.New("wal: no Apply factory configured")
	}

	stream, err := c.cfg.applyFactory(ctx)
	if err != nil {
		log.Log.Warn("wal applyOps: failed to open Apply stream", zap.Error(err))
		return nil, errors.Wrap(err, "wal: open Apply stream")
	}

	for _, op := range ops {
		walOp := opToWalOp(op, c.cfg.volume, c.cfg.caller, c.log.Epoch())
		walOp.MaybeApplied = op.Seq <= c.sentThrough
		walOp.Superseded = c.superseded[op.Seq]
		if serr := stream.Send(walOp); serr != nil {
			if errors.Is(serr, io.EOF) {
				// Server closed the stream early — CloseAndRecv carries the real ack.
				break
			}
			// Transport failure: try to get whatever the server recorded.
			ack, _ := stream.CloseAndRecv()
			return ack, errors.Wrap(serr, "wal: Apply Send")
		}
	}

	ack, err := stream.CloseAndRecv()
	if err != nil {
		log.Log.Warn("wal applyOps: Apply CloseAndRecv failed", zap.Error(err))
		return nil, errors.Wrap(err, "wal: Apply CloseAndRecv")
	}
	log.Log.Debug("wal applyOps: ApplyAck received",
		zap.Uint64("watermark", ack.GetWatermark()), zap.Uint64("failed_seq", ack.GetFailedSeq()),
		zap.String("fserr", ack.GetFserr().String()))
	return ack, nil
}

// ── Flush ─────────────────────────────────────────────────────────────────────

// Flush streams the contiguous WAL prefix (watermark+1..throughSeq) via Apply
// and processes the single ApplyAck. On success the log prefix is truncated and
// the overlay is cleared. On ordered halt the committed prefix is truncated and
// onLoss is called for the remaining ops.
//
// Flush is safe for concurrent callers: only one Apply stream runs at a time
// (flushMu). If no ops are pending in [watermark+1..throughSeq] it is a no-op.
func (c *Coordinator) Flush(ctx context.Context, throughSeq uint64) error {
	return c.flushRange(ctx, 0, throughSeq, "apply-failure")
}

// flushRange streams the pending ops with from < seq ≤ throughSeq (and above
// the committed watermark) in bounded Apply batches. reason labels a loss.
func (c *Coordinator) flushRange(ctx context.Context, from, throughSeq uint64, reason string) error {
	c.flushMu.Lock()
	defer c.flushMu.Unlock()

	for {
		err := c.flushRangeOnce(ctx, from, throughSeq, reason)
		if !stderrors.Is(err, errQuarantined) {
			return err
		}
		// A refused op left the log for the quarantine, so this ends; the rest
		// of the log is intact: carry on flushing it. Whoever asks for the
		// durability of the refused path gets the error (refusals).
	}
}

func (c *Coordinator) flushRangeOnce(ctx context.Context, from, throughSeq uint64, reason string) error {
	ops, err := c.log.Prefix(throughSeq)
	if err != nil {
		return errors.Wrap(err, "wal: read the log")
	}
	// Filter to the contiguous window above the current watermark.
	wm := max(c.watermark.Load(), from)
	var pending []Op
	for _, op := range ops {
		if op.Seq > wm {
			pending = append(pending, op)
		}
	}
	if len(pending) == 0 {
		return nil
	}

	maxOps, maxBytes := c.applyLimits()
	if c.batchBytes == 0 {
		c.batchBytes = firstApplyBytes
	}
	c.superseded = superseded(pending, c.sentThrough)
	log.Log.Debug("wal Flush: streaming pending ops via Apply (chunked)",
		zap.Uint64("through_seq", throughSeq), zap.Uint64("watermark", wm),
		zap.Int("pending", len(pending)), zap.Int("max_apply_ops", maxOps))

	// Chunk the pending window into bounded Apply streams. The server applies a
	// stream op-by-op and frees as it goes, but one continuous multi-thousand-op
	// stream lets the Go heap outrun GC under the memory limit → OOMKilled.
	// Returning between batches gives the handler a GC boundary. Each batch's
	// processAck advances the watermark and truncates the flushed prefix; on
	// ordered halt or transport error processAck returns non-nil and we stop
	// (those ops were discarded or retained per that path — not re-sent here).
	for start := 0; start < len(pending); {
		end, batchBytes := start, 0
		for end < len(pending) && end-start < maxOps && batchBytes < min(maxBytes, c.batchBytes) {
			batchBytes += len(pending[end].Data)
			end++
		}
		batch := pending[start:end]
		ack, err := c.applyBatch(ctx, batch, batchBytes, maxBytes)
		if perr := c.processAck(reason, ack, batch, err); perr != nil {
			return perr
		}
		start = end
	}
	return nil
}

// processAck handles the ApplyAck and transport error from applyOps.
// reason is the loss reason label passed to onLoss: "apply-failure" from Flush
// — including a recall-window flush, since FlushForRecall routes through the
// same Flush path and does not distinguish the caller — or
// "gen-fenced" from Replay. It must be called while holding flushMu.
func (c *Coordinator) processAck(reason string, ack *proto.ApplyAck, sent []Op, transportErr error) error {
	if transportErr != nil {
		// Transport-level failure: the ops are NOT discarded (they stay in the
		// WAL for the next flush/retry), so this is not a data-loss event — but
		// it was previously silent. Log it so a persistently-failing flush is
		// visible instead of looking like nothing is happening.
		log.Log.Warn("wal flush: Apply failed at transport level; ops retained in WAL for retry",
			zap.String("reason", reason), zap.Int("ops", len(sent)), zap.Error(transportErr))
		return transportErr
	}
	if ack == nil {
		return errors.New("wal: nil ApplyAck")
	}

	committed := ack.GetWatermark()
	failedSeq := ack.GetFailedSeq()

	// Invalidate the inner cache for every flushed path BEFORE clearing the
	// overlay below. A delegated-subtree mutation went to the overlay and
	// bypassed the cache's own Create/Unlink invalidation; once commitFlushed
	// moves it to the server and clears the overlay, a read must fall through to
	// the (now authoritative) server, not a STALE cache HIT from before the
	// write — the just-created entry missing from its parent's listing (rm sees
	// an "empty" dir → rmdir → ENOTEMPTY cascade) or a stale negative attr
	// (readback ENOENT). Per-FLUSH (not per-op): the cache stays warm between
	// flushes, only just-flushed paths re-fetch once — avoiding the per-op
	// invalidation RTT storm that starved npm install. Invalidating before the
	// clear keeps reads correct from the overlay until it is cleared (no
	// overlay-empty + cache-stale window).
	if c.onFlushed != nil {
		c.onFlushed(sent)
	}

	if failedSeq != 0 && ack.GetFserr() == proto.FsError_FS_EAGAIN {
		// Transient halt: the server refused the tail (a recall was in flight
		// or a foreign delegation contended). Commit the applied prefix only;
		// ops ≥ failedSeq stay durably in the log and the overlay for the next
		// flush attempt (interval / fsync / recall). NOT a data-loss event —
		// no onLoss, no tail truncation.
		c.commitFlushed(committed)
		c.watermark.Store(committed)
		c.capCond.Broadcast()
		return errors.Wrapf(ErrTransientHalt, "wal: Apply transient halt at seq %d (EAGAIN); tail retained for retry", failedSeq)
	}

	if failedSeq == 0 {
		// Full success: drop the flushed prefix (seq ≤ committed) from the log
		// and rebuild the overlay from the SURVIVORS (seq > committed) — the ops
		// recorded during the in-flight Apply. Clearing the whole overlay here
		// (the old DropSubtree("")) wiped those in-flight writes before they were
		// on the server → read-your-own-writes ENOENT (the npm-install failure).
		c.commitFlushed(committed)
		c.watermark.Store(committed)
		// Signal backpressure waiters.
		c.capCond.Broadcast()
		return nil
	}

	// Permanent refusal (not a fence): quarantine instead of discarding.
	if c.quarantine != nil && ack.GetFserr() != proto.FsError_FS_ESTALE {
		if qerr := c.quarantineRefused(reason, committed, failedSeq, ack.GetFserr()); qerr == nil {
			return errQuarantined
		} else {
			return c.quarantineFailed(qerr)
		}
	}

	// Fenced (ESTALE): another client took the region over while we were
	// away, so these ops must not be applied — but they are the user's data:
	// keep them in the quarantine (recoverable via `gmountie wal status`)
	// instead of discarding them, and drop the dead grant.
	if c.quarantine != nil && ack.GetFserr() == proto.FsError_FS_ESTALE {
		gen, qerr := c.quarantineFenced(reason, committed, failedSeq)
		if qerr == nil {
			if c.onFenced != nil {
				c.onFenced(gen)
			}
			return errQuarantined
		}
		return c.quarantineFailed(qerr)
	}

	// Ordered halt: ops at/after failedSeq are lost (discarded, not re-sent).
	// committed ops were successfully applied.
	var lostOps []Op
	for _, op := range sent {
		if op.Seq >= failedSeq {
			lostOps = append(lostOps, op)
		}
	}

	// Drop the entire sent prefix (≤ lastSeq: committed ops + the poisoned lost
	// tail) and rebuild the overlay from the survivors (seq > lastSeq) so
	// concurrent in-flight writes are preserved; never re-send poisoned ops.
	if len(sent) > 0 {
		lastSeq := sent[len(sent)-1].Seq
		c.commitFlushed(lastSeq)
	}
	c.watermark.Store(committed)
	c.capCond.Broadcast()

	// Invoke the loss hook before returning the error.
	if c.onLoss != nil {
		c.onLoss(reason, lostOps, ack.GetFserr())
	}
	if ack.GetFserr() == proto.FsError_FS_ESTALE && c.onFenced != nil && len(lostOps) > 0 {
		c.onFenced(lostOps[0].Gen)
	}

	return errors.Errorf("wal: Apply ordered halt at seq %d: %v", failedSeq, ack.GetFserr())
}

// quarantineFailed handles a quarantine that can't be written, as when the local
// disk is full: the ops stay in the log, and the next flush tries again.
func (c *Coordinator) quarantineFailed(err error) error {
	log.Log.Error("wal: the server refused deferred writes and they can't be moved to the quarantine; they stay in the local write log, and nothing behind them reaches the server until they can",
		zap.String("volume", c.cfg.volume), zap.Error(err))
	return errors.Wrap(err, "wal: quarantine refused writes")
}

// ── Fsync ─────────────────────────────────────────────────────────────────────

// Fsync flushes all pending WAL entries synchronously. It is called by the
// FUSE Fsync handler for delegated files. Returns FS_OK on success; otherwise
// the FsError that best describes the failure.
func (c *Coordinator) Fsync(_ context.Context) proto.FsError {
	if c.log.PendingOps() == 0 {
		return proto.FsError_FS_OK
	}
	// The caller's ctx is a FUSE request's: go-fuse cancels it on a kernel
	// FUSE_INTERRUPT, which a signal to the blocked thread triggers — Go's own
	// async-preemption signal included. Flushing under it failed a rename's
	// flush-first (or an fsync) with EIO at random (torture harness: "context
	// canceled" opening the Apply stream). Each attempt runs under the
	// coordinator's own per-batch limits instead, like retryOp detaches
	// transport calls; the retry window below bounds the whole call.
	// A transient failure (server restarting, session not yet recovered, a
	// recall in flight) is retried — like Close's final flush — within the
	// close-flush window and the caller's context: failing an fsync (or the
	// flush-first of a rename / fallocate) with EIO right after a server
	// restart reported a data error for writes that were safe in the WAL.
	window := c.cfg.closeFlushWindow
	if window == 0 {
		window = defaultCloseFlushWindow
	}
	deadline := time.Now().Add(window)
	backoff := 50 * time.Millisecond
	for {
		err := c.Flush(context.Background(), c.log.LastSeq())
		if err == nil {
			return proto.FsError_FS_OK
		}
		if !isTransientFlushErr(err) || window < 0 || time.Now().After(deadline) {
			return proto.FsError_FS_EIO
		}
		log.Log.Warn("wal fsync: flush failed transiently; retrying", zap.Error(err))
		time.Sleep(backoff)
		if backoff < time.Second {
			backoff *= 2
		}
	}
}

// FsyncOf is Fsync for a caller that is about to report success about path, or
// about the tree beneath it: it also fails if the server refused a write there.
func (c *Coordinator) FsyncOf(ctx context.Context, path string) proto.FsError {
	if st := c.Fsync(ctx); st != proto.FsError_FS_OK {
		return st
	}
	return c.refusals.takeTree(path)
}

// FlushForRecall implements delegation.RecallFlusher. It performs a SINGLE
// bounded flush of a barrier snapshot of the WAL — not a loop until the log
// is empty.
//
// # Why one snapshot is sufficient
//
// The Manager marks the recalled region "draining" BEFORE calling
// FlushForRecall, and RecordOp's admission check + append are atomic under
// recordMu (the same mutex this function takes for its snapshot). That
// makes taking recordMu once a correct barrier for the recalled region:
//
//   - Every op already admitted for the recalled region completed its
//     append before this snapshot could acquire recordMu, so it is in
//     ops.
//   - Every op that ARRIVES for the recalled region after the snapshot is
//     refused admission (ErrNotDelegated) — draining was set before we were
//     ever called, so there is no window in which a new op for this region
//     can land outside the snapshot.
//
// The result is a bounded, contiguous prefix through ops[len(ops)-1].Seq — a
// correct superset of everything the recalled root will ever need flushed
// (a recall flushes up to the last op touching the recalled delegation, not the
// whole future of the log).
//
// # Why NOT loop until empty
//
// Ops admitted after the snapshot for OTHER, non-draining regions are
// deliberately left deferred — flushing them is not this recall's job. A
// loop-until-empty variant would keep re-snapshotting and re-flushing as long
// as ANY region keeps writing, so sustained concurrent writes to unrelated
// delegated subtrees could keep the log perpetually non-empty and stall the
// recall handoff indefinitely. A single bounded flush cannot be starved by
// unrelated write traffic.
func (c *Coordinator) FlushForRecall(ctx context.Context, root string) error {
	c.recordMu.Lock()
	through := c.log.LastSeq()
	pending := c.log.PendingOps()
	c.recordMu.Unlock()
	if pending != 0 {
		if err := c.Flush(ctx, through); err != nil {
			return err
		}
	}
	if c.onRecalled != nil {
		c.onRecalled(ctx, root)
	}
	return nil
}

// ── Replay ────────────────────────────────────────────────────────────────────

// Replay is called on reconnect: it fetches all ops with seq > resumeWatermark
// from the durable log and streams them to the server via Apply. On ordered
// halt or gen-fence the onLoss hook fires.
//
// The backlog goes through the same bounded Apply batches as Flush: a crash
// backlog of thousands of ops in one stream OOM'd the server.
func (c *Coordinator) Replay(ctx context.Context, resumeWatermark uint64) error {
	if c.log.PendingOps() == 0 {
		return nil
	}
	return c.flushRange(ctx, resumeWatermark, c.log.LastSeq(), "gen-fenced")
}

// ── Op → WalOp conversion ─────────────────────────────────────────────────────

// opToWalOp converts a durable Op to the proto WalOp sent on the Apply stream.
// volume and caller are embedded in the inner request so the server can resolve
// the (identity, volume) key from the first op.
//
// The Seq and Gen fields on WalOp carry the durable sequence and delegation gen.
// RequestId is derived deterministically from Seq (hex string) so re-sent ops
// carry the same id and pass server-side idempotency guards.
func opToWalOp(op Op, volume string, caller *proto.Caller, walEpoch string) *proto.WalOp {
	w := &proto.WalOp{Seq: op.Seq, Gen: op.Gen, WalEpoch: walEpoch}

	switch op.Kind {
	case OpWrite:
		w.Op = &proto.WalOp_Write{Write: &proto.WriteOp{
			Volume: volume,
			Caller: caller,
			Path:   op.Path,
			Offset: op.Offset,
			Data:   op.Data,
			Ino:    op.File.Ino, Generation: op.File.Gen,
		}}

	case OpCreate:
		w.Op = &proto.WalOp_Create{Create: &proto.CreateRequest{
			Volume: volume,
			Caller: caller,
			Path:   op.Path,
			Flags:  op.Flags,
			Mode:   op.Mode,
		}}

	case OpMkdir:
		w.Op = &proto.WalOp_Mkdir{Mkdir: &proto.MkdirRequest{
			Volume: volume,
			Caller: caller,
			Path:   op.Path,
			Mode:   op.Mode,
		}}

	case OpUnlink:
		w.Op = &proto.WalOp_Unlink{Unlink: &proto.UnlinkRequest{
			Volume: volume,
			Caller: caller,
			Path:   op.Path,
		}}

	case OpRmdir:
		w.Op = &proto.WalOp_Rmdir{Rmdir: &proto.RmdirRequest{
			Volume: volume,
			Caller: caller,
			Path:   op.Path,
		}}

	case OpRename:
		w.Op = &proto.WalOp_Rename{Rename: &proto.RenameRequest{
			Volume:  volume,
			Caller:  caller,
			OldName: op.Path,
			NewName: op.NewPath,
		}}

	case OpSymlink:
		w.Op = &proto.WalOp_Symlink{Symlink: &proto.SymlinkRequest{
			Volume:   volume,
			Caller:   caller,
			Target:   string(op.Data),
			LinkPath: op.Path,
		}}

	case OpSetAttr:
		sa := &proto.SetAttrRequest{
			Volume: volume,
			Caller: caller,
			Path:   op.Path,
			Valid:  op.Valid,
		}
		if op.Valid&backend.FATTR_MODE != 0 {
			sa.Mode = op.Mode
		}
		if op.Valid&backend.FATTR_UID != 0 {
			sa.Uid = op.UID
		}
		if op.Valid&backend.FATTR_GID != 0 {
			sa.Gid = op.GID
		}
		if op.Valid&backend.FATTR_SIZE != 0 {
			sa.Size = op.Size
		}
		if op.Valid&backend.FATTR_ATIME != 0 {
			sa.Atime = &proto.FileTime{Sec: uint64(op.AtimeSec), Nsec: op.AtimeNsec}
		}
		if op.Valid&backend.FATTR_MTIME != 0 {
			sa.Mtime = &proto.FileTime{Sec: uint64(op.MtimeSec), Nsec: op.MtimeNsec}
		}
		w.Op = &proto.WalOp_SetAttr{SetAttr: sa}

	case OpSetXAttr:
		w.Op = &proto.WalOp_SetXattr{SetXattr: &proto.SetXAttrRequest{
			Volume:    volume,
			Caller:    caller,
			Path:      op.Path,
			Attribute: op.XattrName,
			Data:      op.XattrValue,
			Flags:     fsconv.XAttrModeToProto(int(op.XattrFlags)),
		}}

	case OpRemoveXAttr:
		w.Op = &proto.WalOp_RemoveXattr{RemoveXattr: &proto.RemoveXAttrRequest{
			Volume:    volume,
			Caller:    caller,
			Path:      op.Path,
			Attribute: op.XattrName,
		}}

	default:
		// Unknown kind: emit a Release no-op marker so the stream can continue.
		// The server advances the watermark for ReleaseOp without a fs call.
		w.Op = &proto.WalOp_Release{Release: &proto.ReleaseOp{
			Volume: volume,
			Caller: caller,
			Path:   op.Path,
		}}
	}

	return w
}

// ── interval goroutine ────────────────────────────────────────────────────────

// StartIntervalFlusher starts a single background goroutine that flushes the
// WAL on every tick of a time.Ticker with period d. The goroutine is tracked
// by flusherWg so Coordinator.Close() can wait for it to exit (ensuring no
// in-flight log access after log.Close).
//
// StartIntervalFlusher must be called at most once per Coordinator; calling it
// after Close is a no-op (flushStop is already closed, the goroutine exits
// immediately on the first select). It is the caller's responsibility to call
// Close to stop the goroutine and avoid a leak.
func (c *Coordinator) StartIntervalFlusher(d time.Duration) {
	t := time.NewTicker(d)
	c.flusherWg.Add(1)
	go func() {
		defer c.flusherWg.Done()
		defer t.Stop()
		var lastStallWarn time.Time
		for {
			select {
			case <-c.flushStop:
				return
			case <-t.C:
				if c.log.PendingOps() == 0 {
					continue
				}
				log.Log.Debug("wal interval flusher: tick", zap.Int64("pending_ops", c.log.PendingOps()), zap.Uint64("max_seq", c.log.LastSeq()))
				err := c.Flush(context.Background(), c.log.LastSeq())
				lastStallWarn = c.noteFlushResult(err, lastStallWarn, time.Now())
			}
		}
	}()
}

// flushStallWarnEvery rate-limits the stalled-flush warning.
const flushStallWarnEvery = 5 * time.Minute

// noteFlushResult tracks consecutive background-flush failures and warns —
// at most every flushStallWarnEvery — while writes are stuck waiting for the
// server. A failing flush used to be silent at info level: the writes sat in
// wal.db (safe, but not on the server) with nothing visible. Returns the time
// of the last warning.
func (c *Coordinator) noteFlushResult(err error, lastWarn, now time.Time) time.Time {
	if err == nil {
		if n := c.flushFailures.Swap(0); n >= 3 {
			log.Log.Info("wal: background flush recovered", zap.Int64("failed_attempts", n))
		}
		return lastWarn
	}
	n := c.flushFailures.Add(1)
	if n < 3 || now.Sub(lastWarn) < flushStallWarnEvery {
		return lastWarn
	}
	st := c.Stats()
	fields := []zap.Field{
		zap.Int64("failed_attempts", n), zap.Int64("pending_ops", st.PendingOps),
		zap.Int64("pending_bytes", st.PendingBytes), zap.Error(err),
	}
	if !st.PendingSince.IsZero() {
		fields = append(fields, zap.Duration("pending_for", now.Sub(st.PendingSince).Round(time.Second)))
	}
	log.Log.Warn("wal: cached writes are not reaching the server (they are safe in the local write log and keep retrying)", fields...)
	return now
}

// stopFlusher is called by Close to stop the interval goroutine and, if
// StartupReplay was called, to cancel the startup replay context so a
// network-stuck Apply stream does not block flusherWg.Wait indefinitely.
func (c *Coordinator) stopFlusher() {
	c.flushStopOnce.Do(func() {
		if c.flushStop != nil {
			close(c.flushStop)
		}
		if c.startupReplayCancel != nil {
			c.startupReplayCancel()
		}
	})
}

// ── size-cap helpers ──────────────────────────────────────────────────────────

// overCap reports whether the pending WAL is at either cap.
func (c *Coordinator) overCap() bool {
	return (c.cfg.capOps > 0 && c.log.PendingOps() >= int64(c.cfg.capOps)) ||
		(c.cfg.capBytes > 0 && c.log.PendingBytes() >= c.cfg.capBytes)
}

// waitForCap blocks while the pending WAL is at its cap, kicking a drain
// flush, and fails with ErrWALFull if the server takes nothing for flush_timeout.
// Must be called WITHOUT flushMu held (it needs to release capMu for the
// flusher to signal capCond). capMu is the mutex on capCond.
//
// At most ONE drain flush runs at a time: the flushing flag is set before
// the goroutine is spawned and cleared (under capMu) with a Broadcast after
// Flush returns. This prevents unbounded goroutine accumulation under
// sustained over-cap pressure.
func (c *Coordinator) waitForCap() error {
	if (c.cfg.capOps == 0 && c.cfg.capBytes == 0) || !c.overCap() {
		return nil
	}
	wait := c.timeout()
	deadline := time.Now().Add(wait)
	wake := time.AfterFunc(wait, func() {
		c.capMu.Lock()
		c.capCond.Broadcast()
		c.capMu.Unlock()
	})
	defer wake.Stop()

	c.capMu.Lock()
	defer c.capMu.Unlock()
	taken := c.watermark.Load()
	for c.overCap() {
		if wm := c.watermark.Load(); wm != taken {
			taken, deadline = wm, time.Now().Add(wait)
			wake.Reset(wait)
		}
		if !time.Now().Before(deadline) {
			log.Log.Error("wal: pending write log stayed full; failing the write",
				zap.String("volume", c.cfg.volume), zap.Int64("pending_ops", c.log.PendingOps()),
				zap.Int64("pending_bytes", c.log.PendingBytes()))
			return ErrWALFull
		}
		// Spawn a drain flush only when no flush is already in flight.
		if c.flushing.CompareAndSwap(false, true) {
			go func() {
				_ = c.Flush(context.Background(), c.log.LastSeq())
				// Signal under capMu so no wakeup can be missed.
				c.capMu.Lock()
				c.flushing.Store(false)
				c.capCond.Broadcast()
				c.capMu.Unlock()
			}()
		}
		c.capCond.Wait()
	}
	return nil
}

// flushMuType is a named alias so wal.go's struct field is explicit in godoc.
type flushMuType = sync.Mutex

// quarantineRefused handles a permanent ordered halt at failedSeq: the
// committed prefix is dropped as usual; the refused op and every op still in
// the log that touches its paths move to the quarantine (durably, with their
// data); everything else stays queued for the next flush. Atomic with
// RecordOp (recordMu), like commitFlushed.
func (c *Coordinator) quarantineRefused(reason string, committed, failedSeq uint64, fe proto.FsError) error {
	c.recordMu.Lock()
	defer c.recordMu.Unlock()
	c.truncateLogged(committed)
	ops, err := c.log.Replay(0)
	if err != nil {
		return err
	}
	var refused *Op
	for i := range ops {
		if ops[i].Seq == failedSeq {
			refused = &ops[i]
			break
		}
	}
	if refused == nil {
		return errors.Errorf("refused op seq %d not in the log", failedSeq)
	}
	roots := &Quarantine{roots: nil}
	roots.addRootsLocked(*refused)
	now := time.Now()
	var entries []QuarantinedOp
	var seqs []uint64
	for _, op := range ops {
		if op.Seq < failedSeq {
			continue
		}
		why := "depends"
		switch {
		case op.Seq == failedSeq:
			why = "refused"
		case !roots.Covers(op.Path) && !roots.Covers(op.NewPath):
			continue
		}
		entries = append(entries, QuarantinedOp{Op: op, Reason: why, FsError: fe.String(), At: now})
		seqs = append(seqs, op.Seq)
	}
	if err := c.quarantine.Add(entries); err != nil {
		return err
	}
	c.dropLogged(seqs)
	c.refusals.add(entries, fe)
	remaining, err := c.log.Replay(0)
	if err != nil {
		c.overlay.DropSubtree("")
	} else {
		c.overlay.Reset(remaining)
	}
	c.watermark.Store(committed)
	c.capCond.Broadcast()
	paths := make([]string, 0, len(entries))
	for _, e := range entries {
		paths = append(paths, e.Op.Path)
	}
	log.Log.Error("wal: the server refused deferred writes; they are QUARANTINED (kept, not applied) and these paths now write synchronously — inspect with `gmountie wal status`",
		zap.String("volume", c.cfg.volume), zap.String("reason", reason), zap.String("fserr", fe.String()),
		zap.Int("ops", len(entries)), zap.Strings("paths", paths), zap.String("quarantine_file", c.quarantine.path))
	return nil
}

// quarantineFenced handles a fence (ESTALE ordered halt at failedSeq): every
// op still in the log that was recorded under the fenced grant's gen — the
// refused one and those queued behind it — moves to the quarantine with
// reason "fenced"; ops under any other (newer) grant stay queued. Returns the
// fenced gen. Atomic with RecordOp (recordMu), like commitFlushed.
func (c *Coordinator) quarantineFenced(reason string, committed, failedSeq uint64) (uint64, error) {
	c.recordMu.Lock()
	defer c.recordMu.Unlock()
	c.truncateLogged(committed)
	ops, err := c.log.Replay(0)
	if err != nil {
		return 0, err
	}
	var gen uint64
	found := false
	for _, op := range ops {
		if op.Seq == failedSeq {
			gen, found = op.Gen, true
			break
		}
	}
	if !found {
		return 0, errors.Errorf("fenced op seq %d not in the log", failedSeq)
	}
	now := time.Now()
	var entries []QuarantinedOp
	var seqs []uint64
	for _, op := range ops {
		if op.Seq < failedSeq || op.Gen != gen {
			continue
		}
		entries = append(entries, QuarantinedOp{Op: op, Reason: "fenced", FsError: proto.FsError_FS_ESTALE.String(), At: now})
		seqs = append(seqs, op.Seq)
	}
	if err := c.quarantine.Add(entries); err != nil {
		return 0, err
	}
	c.dropLogged(seqs)
	c.refusals.add(entries, proto.FsError_FS_EIO)
	if remaining, err := c.log.Replay(0); err != nil {
		c.overlay.DropSubtree("")
	} else {
		c.overlay.Reset(remaining)
	}
	c.watermark.Store(committed)
	c.capCond.Broadcast()
	files := map[string]bool{}
	for _, e := range entries {
		files[e.Op.Path] = true
	}
	log.Log.Error("wal: another client took over this volume while this one was away; its un-flushed writes were NOT applied and are QUARANTINED (kept) — inspect or recover them with `gmountie wal status`",
		zap.String("volume", c.cfg.volume), zap.String("reason", reason), zap.Uint64("gen", gen),
		zap.Int("ops", len(entries)), zap.Int("paths", len(files)), zap.String("quarantine_file", c.quarantine.path))
	return gen, nil
}

// truncateLogged and dropLogged remove ops from the log. A full disk may keep
// them; that is harmless (see BboltLog.gone).
func (c *Coordinator) truncateLogged(through uint64) {
	if through == 0 {
		return
	}
	if err := c.log.Truncate(through); err != nil {
		log.Log.Warn("wal: the local write log can't be cleaned up; is the disk full?", zap.Error(err))
	}
}

func (c *Coordinator) dropLogged(seqs []uint64) {
	if err := c.log.Delete(seqs); err != nil {
		log.Log.Warn("wal: the local write log can't be cleaned up; is the disk full?", zap.Error(err))
	}
}
