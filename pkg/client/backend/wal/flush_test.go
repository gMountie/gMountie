package wal

// flush_test.go — tests for WAL flush triggers and Apply streaming.
//
// Test coverage:
//   1. applyOps streams WalOps in ascending seq order and returns the ApplyAck.
//   2. Flush(throughSeq) sends ops [watermark+1..throughSeq], truncates the acked
//      prefix [..ack.Watermark], clears overlay, and advances local watermark.
//   3. Ordered halt: ack.FailedSeq > 0 → truncates committed prefix [..ack.Watermark],
//      calls onLoss with the remaining ops and ack.Fserr; watermark advances to ack.Watermark.
//   4. Fsync flushes synchronously (blocks until done) and returns the ApplyAck error.
//   5. Size-cap triggers a background flush and the capped path unblocks after drain.
//   6. Replay: streams all ops with seq > resume watermark via Apply.
//   7. Op→WalOp conversion: all 10 op kinds round-trip through opToWalOp.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	grpcstatus "google.golang.org/grpc/status"

	"github.com/stretchr/testify/suite"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// ── fake Apply stream ─────────────────────────────────────────────────────────

// fakeApplyStream implements grpc.ClientStreamingClient[proto.WalOp, proto.ApplyAck].
// It records sent WalOps and returns a scripted ApplyAck.
type fakeApplyStream struct {
	mu          sync.Mutex
	sent        []*proto.WalOp
	ack         *proto.ApplyAck
	sendErr     error // if non-nil, Send returns this error
	closed      bool
	gate        chan struct{}          // if non-nil, CloseAndRecv blocks on it (in-flight Apply)
	onClose     func() *proto.ApplyAck // if non-nil, computes the ack from sent ops (chunk test)
	onFirstSend func()                 // if non-nil, called once on this stream's first Send
	sentOnce    sync.Once
}

func (f *fakeApplyStream) Send(op *proto.WalOp) error {
	f.mu.Lock()
	sendErr := f.sendErr
	if sendErr == nil {
		f.sent = append(f.sent, op)
	}
	hook := f.onFirstSend
	f.mu.Unlock()
	if sendErr != nil {
		return sendErr
	}
	if hook != nil {
		f.sentOnce.Do(hook)
	}
	return nil
}

func (f *fakeApplyStream) CloseAndRecv() (*proto.ApplyAck, error) {
	f.mu.Lock()
	gate := f.gate
	f.mu.Unlock()
	if gate != nil {
		<-gate // simulate a slow in-flight Apply RPC until the test releases it
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	if f.onClose != nil {
		return f.onClose(), nil
	}
	if f.ack == nil {
		return &proto.ApplyAck{}, nil
	}
	return f.ack, nil
}

func (f *fakeApplyStream) Header() (metadata.MD, error) { return nil, nil } //nolint:nilnil // fake gRPC stream: no metadata and no error is the correct test-double contract
func (f *fakeApplyStream) Trailer() metadata.MD         { return nil }
func (f *fakeApplyStream) CloseSend() error             { return nil }
func (f *fakeApplyStream) Context() context.Context     { return context.Background() }
func (f *fakeApplyStream) SendMsg(m any) error          { return nil }
func (f *fakeApplyStream) RecvMsg(m any) error          { return io.EOF }

// ── suite helpers ─────────────────────────────────────────────────────────────

type FlushSuite struct {
	suite.Suite
	mgr     *delegation.Manager
	log     *BboltLog
	overlay *Overlay
	coord   *Coordinator
	stream  *fakeApplyStream
}

func (s *FlushSuite) SetupTest() {
	s.mgr = delegation.NewManager(noopInvalidator{})
	s.log = openTestLog(s.T())
	s.overlay = NewOverlay()
	s.stream = &fakeApplyStream{ack: &proto.ApplyAck{}}
	s.coord = NewCoordinator(s.mgr, s.log, s.overlay,
		WithApplyFactory(func(ctx context.Context) (proto.RpcFs_ApplyClient, error) {
			if err := ctx.Err(); err != nil {
				return nil, grpcstatus.FromContextError(err).Err() // like grpc-go
			}
			return s.stream, nil
		}),
		WithVolume("vol1"),
	)
}

// appendOp is a helper that records an op to both log and overlay.
func (s *FlushSuite) appendOp(kind OpKind, path string) uint64 {
	op := Op{Kind: kind, Path: path}
	seq, err := s.log.Append(op)
	s.Require().NoError(err)
	op.Seq = seq
	s.overlay.Apply(op)
	return seq
}

// ── Test 1: applyOps streams ops in seq order ─────────────────────────────────

func (s *FlushSuite) TestApplyOps_StreamsInSeqOrder() {
	s.stream.ack = &proto.ApplyAck{Watermark: 3}

	ops := []Op{
		{Seq: 1, Kind: OpMkdir, Path: "a"},
		{Seq: 2, Kind: OpCreate, Path: "a/b.txt"},
		{Seq: 3, Kind: OpWrite, Path: "a/b.txt", Offset: 0, Data: []byte("hello")},
	}

	ack, err := s.coord.applyOps(context.Background(), ops)
	s.Require().NoError(err)
	s.Require().NotNil(ack)
	s.Equal(uint64(3), ack.Watermark)

	s.stream.mu.Lock()
	sent := s.stream.sent
	s.stream.mu.Unlock()

	s.Require().Len(sent, 3)
	s.Equal(uint64(1), sent[0].Seq)
	s.Equal(uint64(2), sent[1].Seq)
	s.Equal(uint64(3), sent[2].Seq)

	// Volume must be set in the first op's inner request.
	create, ok := sent[1].Op.(*proto.WalOp_Create)
	s.Require().True(ok)
	s.Equal("vol1", create.Create.Volume)
}

// ── Test 2: Flush truncates the acked prefix and clears overlay ───────────────

func (s *FlushSuite) TestFlush_TruncatesAckedPrefixAndClearsOverlay() {
	seq1 := s.appendOp(OpMkdir, "dir1")
	seq2 := s.appendOp(OpCreate, "dir1/file.txt")
	seq3 := s.appendOp(OpWrite, "dir1/file.txt")

	s.stream.ack = &proto.ApplyAck{Watermark: seq3}

	err := s.coord.Flush(context.Background(), seq3)
	s.Require().NoError(err)

	// All ops truncated.
	remaining, rerr := s.log.Replay(0)
	s.Require().NoError(rerr)
	s.Empty(remaining, "log must be empty after full-ack flush")

	// Overlay cleared.
	s.False(s.coord.Has("dir1"), "overlay must be cleared after flush")
	s.False(s.coord.Has("dir1/file.txt"), "overlay must be cleared after flush")

	// Watermark advanced.
	_ = seq1
	_ = seq2
	s.Equal(seq3, s.coord.watermark.Load(), "local watermark must advance to ack.Watermark")
}

// TestFlush_PreservesInFlightWritesAboveThroughSeq proves the flush clears ONLY
// the flushed prefix (seq ≤ throughSeq) and PRESERVES ops recorded during the
// in-flight Apply (seq > throughSeq). Before the fix processAck cleared the
// ENTIRE overlay (DropSubtree("")), wiping these in-flight writes before they
// were on the server → read-your-own-writes ENOENT (the npm-install failure).
func (s *FlushSuite) TestFlush_PreservesInFlightWritesAboveThroughSeq() {
	// Ops 1..3 are the batch this flush sends (throughSeq=through). Ops 4..5
	// stand in for writes recorded DURING the in-flight Apply (seq > through).
	s.appendOp(OpMkdir, "pkg")
	s.appendOp(OpCreate, "pkg/flushed.txt")
	through := s.appendOp(OpWrite, "pkg/flushed.txt")
	s.appendOp(OpCreate, "pkg/inflight1.txt")
	s.appendOp(OpCreate, "pkg/inflight2.txt")

	s.stream.ack = &proto.ApplyAck{Watermark: through}
	s.Require().NoError(s.coord.Flush(context.Background(), through))

	// Flushed prefix dropped from the overlay.
	s.False(s.coord.Has("pkg/flushed.txt"), "flushed op must be cleared from overlay")
	// In-flight writes (seq > throughSeq) MUST survive — not yet on the server,
	// so the overlay is the only place read-your-own-writes can serve them.
	s.True(s.coord.Has("pkg/inflight1.txt"), "in-flight write must NOT be wiped by the flush")
	s.True(s.coord.Has("pkg/inflight2.txt"), "in-flight write must NOT be wiped by the flush")

	// Log keeps only the survivors (seq > throughSeq), in order.
	remaining, rerr := s.log.Replay(0)
	s.Require().NoError(rerr)
	s.Require().Len(remaining, 2)
	s.Equal("pkg/inflight1.txt", remaining[0].Path)
	s.Equal("pkg/inflight2.txt", remaining[1].Path)

	s.Equal(through, s.coord.watermark.Load())
}

// TestFlush_OnFlushedReceivesFlushedPaths: the flush invokes onFlushed with the
// flushed ops so the Layer can invalidate the inner cache for each path. Without
// it, a delegated-subtree mutation (which bypasses the cache's own Create/Unlink
// invalidation) leaves a stale cache hit after the overlay clears — the readback
// ENOENT and the rm-sees-empty-dir → rmdir ENOTEMPTY cascade.
func (s *FlushSuite) TestFlush_OnFlushedReceivesFlushedPaths() {
	s.appendOp(OpMkdir, "pkg")
	s.appendOp(OpCreate, "pkg/a.txt")
	through := s.appendOp(OpCreate, "pkg/b.txt")

	var got []string
	s.coord.onFlushed = func(sent []Op) {
		for i := range sent {
			got = append(got, sent[i].Path)
		}
	}
	s.stream.ack = &proto.ApplyAck{Watermark: through}
	s.Require().NoError(s.coord.Flush(context.Background(), through))

	s.Require().Equal([]string{"pkg", "pkg/a.txt", "pkg/b.txt"}, got,
		"flush must hand the flushed paths to onFlushed for cache invalidation")
}

// TestFlush_ChunksLargeBacklogIntoBoundedBatches: a large pending backlog must
// flush as multiple bounded Apply streams, not one unbounded stream. One
// continuous multi-thousand-op stream lets the server's heap outrun GC under its
// memory limit → OOMKilled on an offline/backlogged client's reconnect replay.
// Chunking caps each stream so the handler returns (a GC boundary) between batches.
func (s *FlushSuite) TestFlush_ChunksLargeBacklogIntoBoundedBatches() {
	const total = 50
	for i := 1; i <= total; i++ {
		s.appendOp(OpCreate, fmt.Sprintf("d/f%d", i))
	}
	s.coord.cfg.maxApplyOps = 10 // force chunking (default is 2000)

	var batchSizes []int
	cumulative := 0
	s.coord.cfg.applyFactory = func(_ context.Context) (proto.RpcFs_ApplyClient, error) {
		st := &fakeApplyStream{}
		st.onClose = func() *proto.ApplyAck {
			// seqs are contiguous 1..total, so cumulative sent == high watermark.
			cumulative += len(st.sent)
			batchSizes = append(batchSizes, len(st.sent))
			return &proto.ApplyAck{Watermark: uint64(cumulative)}
		}
		return st, nil
	}

	err := s.coord.Flush(context.Background(), uint64(total))
	s.Require().NoError(err)

	// 50 ops / 10 per stream = 5 bounded Apply streams (was 1 unbounded stream).
	s.Require().Len(batchSizes, 5, "large backlog must chunk into multiple Apply streams")
	for _, n := range batchSizes {
		s.Require().LessOrEqual(n, 10, "each Apply stream must respect maxApplyOps")
	}
	s.Equal(uint64(total), s.coord.watermark.Load(), "whole backlog must drain")
}

// TestFlush_ConcurrentInFlightWriteSurvives is the faithful repro: an op is
// recorded WHILE the flush's Apply RPC is in flight (blocked on the gate), then
// the flush completes. The concurrent write (seq > throughSeq) must survive the
// flush's overlay rebuild. Run under -race to exercise recordMu vs commitFlushed.
func (s *FlushSuite) TestFlush_ConcurrentInFlightWriteSurvives() {
	// RecordOp now admits only write-delegated paths.
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "pkg"})

	s.appendOp(OpMkdir, "pkg")
	through := s.appendOp(OpCreate, "pkg/flushed.txt")
	s.stream.ack = &proto.ApplyAck{Watermark: through}

	gate := make(chan struct{})
	s.stream.mu.Lock()
	s.stream.gate = gate
	s.stream.mu.Unlock()

	flushDone := make(chan error, 1)
	go func() { flushDone <- s.coord.Flush(context.Background(), through) }()

	// Record an op while the Apply is blocked in flight (seq > throughSeq).
	s.Require().NoError(s.coord.RecordOp(Op{Kind: OpCreate, Path: "pkg/inflight.txt"}))

	close(gate) // release the in-flight Apply → processAck → commitFlushed
	select {
	case err := <-flushDone:
		s.Require().NoError(err)
	case <-time.After(5 * time.Second):
		s.Fail("Flush did not complete — possible deadlock between recordMu and commitFlushed")
	}

	s.False(s.coord.Has("pkg/flushed.txt"), "flushed op must be cleared")
	s.True(s.coord.Has("pkg/inflight.txt"), "write recorded during the in-flight Apply must survive")
}

// ── Test 2b: FlushForRecall barrier ───────────────────────────────────────────

// TestFlushForRecallBoundedByBarrierSnapshot proves the FlushForRecall
// contract is a SINGLE bounded flush of the recordMu-barrier snapshot, not a
// loop-until-empty. It grants two independent regions ("dir" and "other").
// One op is recorded under "dir" before the recall; that op is the entire
// barrier snapshot. While the resulting single Apply batch is in flight
// (signalled via onFirstSend), a second op is recorded under "other" — a
// non-draining region, so admission succeeds. This op arrives strictly AFTER
// the barrier snapshot was taken.
//
// FlushForRecall must flush only the snapshot (the "dir" op) and return —
// the late "other" op must remain deferred in the log. This is the
// discriminating assertion: the old loop-until-empty version would re-snapshot
// after the first flush, pick up the late "other" op too, and leave the log
// empty. That behavior is exactly the liveness bug — sustained writes to
// OTHER, non-draining regions would keep the log non-empty forever and the
// recall handoff would never return.
func (s *FlushSuite) TestFlushForRecallBoundedByBarrierSnapshot() {
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "dir", Gen: 1})
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "other", Gen: 1})

	s.Require().NoError(s.coord.RecordOp(Op{Kind: OpCreate, Path: "dir/a", Mode: 0o644}))

	firstBatchSending := make(chan struct{})
	otherRecorded := make(chan struct{})
	var closeFirstBatchSending sync.Once

	s.coord.cfg.applyFactory = func(_ context.Context) (proto.RpcFs_ApplyClient, error) {
		st := &fakeApplyStream{}
		// Block the single batch's Send until the "other" op is recorded, so
		// the assertion below is deterministic (not racing RecordOp against
		// the Apply completing) regardless of which FlushForRecall variant is
		// under test.
		st.onFirstSend = func() {
			closeFirstBatchSending.Do(func() { close(firstBatchSending) })
			<-otherRecorded
		}
		st.onClose = func() *proto.ApplyAck {
			seq := uint64(0)
			if len(st.sent) > 0 {
				seq = st.sent[len(st.sent)-1].Seq
			}
			return &proto.ApplyAck{Watermark: seq}
		}
		return st, nil
	}

	var otherRecordErr error
	go func() {
		<-firstBatchSending
		// "other" is not draining — admission must succeed.
		otherRecordErr = s.coord.RecordOp(Op{Kind: OpCreate, Path: "other/x", Mode: 0o644})
		close(otherRecorded)
	}()

	err := s.coord.FlushForRecall(context.Background(), "dir")
	s.Require().NoError(err)
	s.Require().NoError(otherRecordErr, "'other' is not draining so admission must succeed")

	remaining, rerr := s.log.Replay(0)
	s.Require().NoError(rerr)
	s.Require().Len(remaining, 1, "the late other-region op recorded after the barrier snapshot must remain deferred")
	s.Equal("other/x", remaining[0].Path, "the surviving log entry must be the late other-region op, not the flushed snapshot op")
}

// ── Test 3: Ordered halt ──────────────────────────────────────────────────────

func (s *FlushSuite) TestFlush_OrderedHalt_OnLossCalledAndPrefixTruncated() {
	seq1 := s.appendOp(OpMkdir, "dir")
	seq2 := s.appendOp(OpCreate, "dir/f.txt")
	seq3 := s.appendOp(OpWrite, "dir/f.txt")

	// Server acks seq1, fails at seq2, seq3 is lost.
	s.stream.ack = &proto.ApplyAck{
		Watermark: seq1,
		FailedSeq: seq2,
		Fserr:     proto.FsError_FS_EPERM,
	}

	var lostOps []Op
	var lostErr proto.FsError
	s.coord.onLoss = func(_ string, ops []Op, fserr proto.FsError) {
		lostOps = ops
		lostErr = fserr
	}

	err := s.coord.Flush(context.Background(), seq3)
	// Flush returns error when there is a loss.
	s.Require().Error(err)

	// Committed prefix truncated.
	remaining, rerr := s.log.Replay(0)
	s.Require().NoError(rerr)
	s.Empty(remaining, "log must be fully truncated after ordered halt")

	// onLoss called with the ops at/after FailedSeq.
	s.Require().Len(lostOps, 2, "onLoss must receive ops at/after FailedSeq")
	s.Equal(seq2, lostOps[0].Seq)
	s.Equal(seq3, lostOps[1].Seq)
	s.Equal(proto.FsError_FS_EPERM, lostErr)

	// Watermark advanced to the committed prefix only.
	s.Equal(seq1, s.coord.watermark.Load())
}

// TestFlush_EagainHaltRetainsTailAndSkipsLossHook verifies that transient
// FS_EAGAIN halts are retried, not treated as permanent data loss.
// The tail is retained, onLoss is NOT fired, and a distinguishable error is returned.
func (s *FlushSuite) TestFlush_EagainHaltRetainsTailAndSkipsLossHook() {
	seq1 := s.appendOp(OpCreate, "dir/a")
	seq2 := s.appendOp(OpCreate, "dir/b")

	// Server acks seq1, fails at seq2 with FS_EAGAIN (transient: recall in flight
	// or foreign delegation contended).
	s.stream.ack = &proto.ApplyAck{
		Watermark: seq1,
		FailedSeq: seq2,
		Fserr:     proto.FsError_FS_EAGAIN,
	}

	var lossFired bool
	s.coord.onLoss = func(_ string, _ []Op, _ proto.FsError) {
		lossFired = true
	}

	// Flush should error but NOT fire onLoss for EAGAIN.
	err := s.coord.Flush(context.Background(), seq2)
	s.Require().Error(err, "flush must report the transient halt")
	s.False(lossFired, "EAGAIN is not a data-loss event, so onLoss must NOT fire")

	// The committed prefix should be truncated (seq1 gone), but the failed tail
	// (seq2) must be RETAINED in the log for retry on the next flush.
	remaining, rerr := s.log.Replay(0)
	s.Require().NoError(rerr)
	s.Require().Len(remaining, 1, "committed prefix truncated, failed tail RETAINED for retry")
	s.Equal(seq2, remaining[0].Seq, "the failed seq must remain in the log")

	// Watermark should advance to the committed prefix only (seq1), not beyond.
	s.Equal(seq1, s.coord.watermark.Load(), "watermark must advance to the committed prefix")
}

// TestReplay_ChunksLargeBacklog: a crash backlog replayed at startup goes
// through bounded Apply streams like Flush (one unbounded stream OOM'd the
// server).
func (s *FlushSuite) TestReplay_ChunksLargeBacklog() {
	const total = 25
	for i := 1; i <= total; i++ {
		s.appendOp(OpCreate, fmt.Sprintf("d/f%d", i))
	}
	s.coord.cfg.maxApplyOps = 10
	var batchSizes []int
	cumulative := 0
	s.coord.cfg.applyFactory = func(_ context.Context) (proto.RpcFs_ApplyClient, error) {
		st := &fakeApplyStream{}
		st.onClose = func() *proto.ApplyAck {
			cumulative += len(st.sent)
			batchSizes = append(batchSizes, len(st.sent))
			return &proto.ApplyAck{Watermark: uint64(cumulative)}
		}
		return st, nil
	}
	s.Require().NoError(s.coord.Replay(context.Background(), 0))
	s.Equal([]int{10, 10, 5}, batchSizes)
	s.Zero(s.log.PendingOps())
}

// TestCapBytesFailsWriteWhenNotDraining: at the byte cap a write waits for a
// flush; when the server never drains (flush keeps failing) it fails with
// ErrWALFull after flush_timeout instead of growing memory without bound.
func (s *FlushSuite) TestCapBytesFailsWriteWhenNotDraining() {
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "dir"})
	coord := NewCoordinator(s.mgr, openTestLog(s.T()), NewOverlay(),
		WithApplyFactory(func(context.Context) (proto.RpcFs_ApplyClient, error) {
			return nil, errors.New("server unreachable")
		}),
		WithVolume("vol-cap"),
		WithCaps(0, 8),
		WithFlushTimeout(200*time.Millisecond),
	)
	s.Require().NoError(coord.RecordOp(Op{Kind: OpWrite, Path: "dir/a", Data: make([]byte, 8)}))
	start := time.Now()
	err := coord.RecordOp(Op{Kind: OpWrite, Path: "dir/a", Offset: 8, Data: []byte("x")})
	s.Require().ErrorIs(err, ErrWALFull)
	s.GreaterOrEqual(time.Since(start), 200*time.Millisecond)
	s.Equal(int64(1), coord.log.PendingOps(), "the refused op was not logged")
}

// TestRefusedOpIsQuarantinedNotDiscarded: the server permanently refuses
// an op (ENOENT). It and the queued ops on its paths move to the quarantine —
// kept, with their data — while unrelated queued ops still flush in the same
// Flush; the poisoned paths stop being deferred.
func (s *FlushSuite) TestRefusedOpIsQuarantinedNotDiscarded() {
	qpath := filepath.Join(s.T().TempDir(), QuarantineFile)
	q, err := OpenQuarantine(qpath)
	s.Require().NoError(err)
	s.coord.quarantine = q

	paths := map[uint64]string{}
	add := func(kind OpKind, p string) uint64 {
		seq := s.appendOp(kind, p)
		paths[seq] = p
		return seq
	}
	ok1 := add(OpMkdir, "good")
	bad := add(OpCreate, "bad/f")
	add(OpWrite, "bad/f")
	ok2 := add(OpMkdir, "good/sub")

	var applied []string
	s.coord.cfg.applyFactory = func(_ context.Context) (proto.RpcFs_ApplyClient, error) {
		st := &fakeApplyStream{}
		st.onClose = func() *proto.ApplyAck {
			var wm uint64
			for _, op := range st.sent {
				if p := paths[op.Seq]; p == "bad/f" {
					return &proto.ApplyAck{Watermark: wm, FailedSeq: op.Seq, Fserr: proto.FsError_FS_ENOENT}
				}
				applied = append(applied, paths[op.Seq])
				wm = op.Seq
			}
			return &proto.ApplyAck{Watermark: wm}
		}
		return st, nil
	}

	s.Require().NoError(s.coord.Flush(context.Background(), ok2), "the rest of the log still flushes")
	s.Equal([]string{"good", "good/sub"}, applied)
	s.Zero(s.log.PendingOps())

	entries, err := ReadQuarantine(qpath)
	s.Require().NoError(err)
	s.Require().Len(entries, 2, "the refused op and the op that depends on it are kept")
	s.Equal(bad, entries[0].Op.Seq)
	s.Equal("refused", entries[0].Reason)
	s.Equal("FS_ENOENT", entries[0].FsError)
	s.Equal("depends", entries[1].Reason)
	_ = ok1

	s.True(q.Covers("bad/f"))
	s.True(q.Covers("bad")) // an ancestor rename would move it
	s.False(q.Covers("good/x"))
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "."})
	s.Require().ErrorIs(s.coord.RecordOp(Op{Kind: OpWrite, Path: "bad/f", Data: []byte("x")}), ErrNotDelegated,
		"a poisoned path is written synchronously")

	reopened, err := OpenQuarantine(qpath)
	s.Require().NoError(err)
	s.True(reopened.Covers("bad/f"), "the poison survives a remount")
}

// TestCloseDrainsOpsRecordedDuringTheFinalFlush: during an unmount the
// kernel's asynchronous RELEASEs drain buffered writes into the log while the
// final flush runs. Close must flush those too before it releases the
// delegations — they were left in wal.db and then fenced (found dogfooding).
func (s *FlushSuite) TestCloseDrainsOpsRecordedDuringTheFinalFlush() {
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "."})
	s.Require().NoError(s.coord.RecordOp(Op{Kind: OpWrite, Path: "a", Data: []byte("1")}))

	var sent []uint64
	late := true
	s.coord.cfg.applyFactory = func(_ context.Context) (proto.RpcFs_ApplyClient, error) {
		st := &fakeApplyStream{}
		st.onFirstSend = func() {
			if late { // a RELEASE draining a buffered write mid-flush
				late = false
				s.Require().NoError(s.coord.RecordOp(Op{Kind: OpWrite, Path: "b", Data: []byte("2")}))
			}
		}
		st.onClose = func() *proto.ApplyAck {
			var wm uint64
			for _, op := range st.sent {
				sent = append(sent, op.Seq)
				wm = op.Seq
			}
			return &proto.ApplyAck{Watermark: wm}
		}
		return st, nil
	}
	released := 0
	s.coord.onCleanClose = func() { released++ }

	s.Require().NoError(s.coord.Close())
	s.Len(sent, 2, "the op recorded during the final flush must be flushed too")
	s.Equal(1, released, "delegations are released only once nothing is pending")
}

// TestFencedOpsAreQuarantinedNotDiscarded: another client took the region
// over while we were away (ESTALE). Our ops under the fenced gen are kept in
// the quarantine — recoverable — instead of discarded; ops under a newer
// grant still flush, and the dead grant is reported (onFenced).
func (s *FlushSuite) TestFencedOpsAreQuarantinedNotDiscarded() {
	qpath := filepath.Join(s.T().TempDir(), QuarantineFile)
	q, err := OpenQuarantine(qpath)
	s.Require().NoError(err)
	s.coord.quarantine = q

	add := func(p string, gen uint64) uint64 {
		seq, err := s.log.Append(Op{Kind: OpWrite, Path: p, Data: []byte(p), Gen: gen})
		s.Require().NoError(err)
		return seq
	}
	add("a", 1)
	add("b", 1)
	newer := add("c", 2) // recorded under a later grant

	var applied []string
	var fencedGen uint64
	s.coord.onFenced = func(g uint64) { fencedGen = g }
	s.coord.cfg.applyFactory = func(_ context.Context) (proto.RpcFs_ApplyClient, error) {
		st := &fakeApplyStream{}
		st.onClose = func() *proto.ApplyAck {
			var wm uint64
			for _, op := range st.sent {
				if op.Gen == 1 {
					return &proto.ApplyAck{Watermark: wm, FailedSeq: op.Seq, Fserr: proto.FsError_FS_ESTALE}
				}
				applied = append(applied, string(op.GetWrite().GetData()))
				wm = op.Seq
			}
			return &proto.ApplyAck{Watermark: wm}
		}
		return st, nil
	}
	s.Require().NoError(s.coord.Flush(context.Background(), newer))
	s.Equal([]string{"c"}, applied, "the newer grant's op still lands")
	s.Equal(uint64(1), fencedGen)
	entries, err := ReadQuarantine(qpath)
	s.Require().NoError(err)
	s.Require().Len(entries, 2)
	for _, e := range entries {
		s.Equal("fenced", e.Reason)
		s.Equal("FS_ESTALE", e.FsError)
	}
	s.Equal([]byte("a"), entries[0].Op.Data, "the data is kept")
	s.Zero(s.log.PendingOps())
}

// ── Test 4: Fsync flushes synchronously ──────────────────────────────────────

func (s *FlushSuite) TestFsync_FlushesBlockinglyAndReturnsError() {
	seq1 := s.appendOp(OpWrite, "data.bin")

	// Successful ack.
	s.stream.ack = &proto.ApplyAck{Watermark: seq1}

	ferr := s.coord.Fsync(context.Background())
	s.Equal(proto.FsError_FS_OK, ferr, "Fsync must return FS_OK on success")

	remaining, err := s.log.Replay(0)
	s.Require().NoError(err)
	s.Empty(remaining, "log must be empty after Fsync-triggered flush")
}

func (s *FlushSuite) TestFsync_ReturnsErrorOnApplyFailure() {
	s.appendOp(OpWrite, "data.bin")

	// Simulate transport error from CloseAndRecv.
	s.stream.sendErr = errors.New("transport error")

	ferr := s.coord.Fsync(context.Background())
	s.NotEqual(proto.FsError_FS_OK, ferr, "Fsync must propagate failure as FsError")
}

// ── Test 5: Size-cap triggers flush and blocks until drain ───────────────────

func (s *FlushSuite) TestSizeCap_BlocksNewOpsUntilFlush() {
	// Configure a very small cap (1 op).
	coord := NewCoordinator(s.mgr, openTestLog(s.T()), NewOverlay(),
		WithApplyFactory(func(ctx context.Context) (proto.RpcFs_ApplyClient, error) {
			return s.stream, nil
		}),
		WithVolume("vol-cap"),
		WithCapOps(1),
	)
	t := s.T()

	// Grant a delegation so ops go to the WAL.
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "dir"})

	// Append one op to fill the cap.
	op1 := Op{Kind: OpMkdir, Path: "dir/a"}
	_, err := coord.log.Append(op1)
	s.Require().NoError(err)
	coord.overlay.Apply(op1)

	// Now set the ack so flush will succeed.
	s.stream.ack = &proto.ApplyAck{Watermark: 1}

	// A second RecordOp must block briefly then succeed once the cap allows it.
	// We test by running RecordOp in a goroutine and asserting it completes in time.
	done := make(chan error, 1)
	go func() {
		done <- coord.RecordOp(Op{Kind: OpCreate, Path: "dir/b.txt"})
	}()

	select {
	case err := <-done:
		_ = t
		s.Require().NoError(err, "RecordOp should eventually succeed after a size-cap flush")
	case <-time.After(3 * time.Second):
		s.Fail("RecordOp blocked indefinitely — size-cap flush did not drain")
	}
}

// ── Test 6: Replay streams ops > resume watermark ────────────────────────────

func (s *FlushSuite) TestReplay_StreamsOpsAboveResumeWatermark() {
	// Pre-seed the log with 3 ops.
	seq1, _ := s.log.Append(Op{Kind: OpMkdir, Path: "a"})
	seq2, _ := s.log.Append(Op{Kind: OpCreate, Path: "a/b"})
	seq3, _ := s.log.Append(Op{Kind: OpWrite, Path: "a/b"})

	// Resume watermark = seq1 → only seq2 and seq3 should be replayed.
	s.stream.ack = &proto.ApplyAck{Watermark: seq3}
	err := s.coord.Replay(context.Background(), seq1)
	s.Require().NoError(err)

	s.stream.mu.Lock()
	sent := s.stream.sent
	s.stream.mu.Unlock()

	s.Require().Len(sent, 2, "Replay must send ops with seq > resume watermark")
	s.Equal(seq2, sent[0].Seq)
	s.Equal(seq3, sent[1].Seq)
}

// ── Test 7: Op→WalOp conversion for all 10 kinds ─────────────────────────────

func (s *FlushSuite) TestOpToWalOp_AllKinds() {
	volume := "v"
	caller := (*proto.Caller)(nil)

	cases := []struct {
		name  string
		op    Op
		check func(walOp *proto.WalOp)
	}{
		{
			name: "OpWrite",
			op:   Op{Seq: 1, Kind: OpWrite, Path: "a/b.txt", Offset: 8, Data: []byte("data")},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_Write)
				s.Require().True(ok)
				s.Equal("a/b.txt", v.Write.Path)
				s.Equal(int64(8), v.Write.Offset)
				s.Equal([]byte("data"), v.Write.Data)
				s.Equal(volume, v.Write.Volume)
			},
		},
		{
			name: "OpCreate",
			op:   Op{Seq: 2, Kind: OpCreate, Path: "c.txt", Flags: 0o2, Mode: 0o100644},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_Create)
				s.Require().True(ok)
				s.Equal("c.txt", v.Create.Path)
				s.Equal(uint32(0o100644), v.Create.Mode)
				s.Equal(volume, v.Create.Volume)
			},
		},
		{
			name: "OpMkdir",
			op:   Op{Seq: 3, Kind: OpMkdir, Path: "d", Mode: 0o40755},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_Mkdir)
				s.Require().True(ok)
				s.Equal("d", v.Mkdir.Path)
				s.Equal(uint32(0o40755), v.Mkdir.Mode)
				s.Equal(volume, v.Mkdir.Volume)
			},
		},
		{
			name: "OpUnlink",
			op:   Op{Seq: 4, Kind: OpUnlink, Path: "e.txt"},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_Unlink)
				s.Require().True(ok)
				s.Equal("e.txt", v.Unlink.Path)
				s.Equal(volume, v.Unlink.Volume)
			},
		},
		{
			name: "OpRmdir",
			op:   Op{Seq: 5, Kind: OpRmdir, Path: "f"},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_Rmdir)
				s.Require().True(ok)
				s.Equal("f", v.Rmdir.Path)
				s.Equal(volume, v.Rmdir.Volume)
			},
		},
		{
			name: "OpRename",
			op:   Op{Seq: 6, Kind: OpRename, Path: "old/x", NewPath: "new/x"},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_Rename)
				s.Require().True(ok)
				s.Equal("old/x", v.Rename.OldName)
				s.Equal("new/x", v.Rename.NewName)
				s.Equal(volume, v.Rename.Volume)
			},
		},
		{
			name: "OpSymlink",
			op:   Op{Seq: 7, Kind: OpSymlink, Path: "link", Data: []byte("/target")},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_Symlink)
				s.Require().True(ok)
				s.Equal("link", v.Symlink.LinkPath)
				s.Equal("/target", v.Symlink.Target)
				s.Equal(volume, v.Symlink.Volume)
			},
		},
		{
			// MODE|UID only: timestamps are populated in the op but must NOT appear
			// in the WalOp because their FATTR bits are absent — this is the
			// regression guard for the silent timestamp clobber bug.
			name: "OpSetAttr_ModeUID",
			op: Op{
				Seq:   8,
				Kind:  OpSetAttr,
				Path:  "g.txt",
				Valid: backend.FATTR_MODE | backend.FATTR_UID,
				Mode:  0o644,
				UID:   1000,
				// AtimeSec/MtimeSec intentionally non-zero to prove suppression is
				// bit-driven, not "zero data → nil".
				AtimeSec:  123,
				AtimeNsec: 456,
				MtimeSec:  789,
				MtimeNsec: 101,
			},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_SetAttr)
				s.Require().True(ok)
				s.Equal("g.txt", v.SetAttr.Path)
				s.Equal(uint32(backend.FATTR_MODE|backend.FATTR_UID), v.SetAttr.Valid)
				s.Equal(uint32(0o644), v.SetAttr.Mode)
				s.Equal(uint32(1000), v.SetAttr.Uid)
				s.Equal(volume, v.SetAttr.Volume)
				// Timestamps must be nil — their FATTR bits were not set.
				s.Nil(v.SetAttr.Atime, "Atime must be nil when FATTR_ATIME is not in Valid")
				s.Nil(v.SetAttr.Mtime, "Mtime must be nil when FATTR_MTIME is not in Valid")
			},
		},
		{
			// ATIME|MTIME only: timestamps must be present; mode/uid/gid/size absent.
			name: "OpSetAttr_AtimeMtime",
			op: Op{
				Seq:       9,
				Kind:      OpSetAttr,
				Path:      "h.txt",
				Valid:     backend.FATTR_ATIME | backend.FATTR_MTIME,
				AtimeSec:  1000,
				AtimeNsec: 2000,
				MtimeSec:  3000,
				MtimeNsec: 4000,
			},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_SetAttr)
				s.Require().True(ok)
				s.Equal("h.txt", v.SetAttr.Path)
				s.Equal(uint32(backend.FATTR_ATIME|backend.FATTR_MTIME), v.SetAttr.Valid)
				s.Equal(volume, v.SetAttr.Volume)
				s.Require().NotNil(v.SetAttr.Atime)
				s.Equal(uint64(1000), v.SetAttr.Atime.Sec)
				s.Equal(uint32(2000), v.SetAttr.Atime.Nsec)
				s.Require().NotNil(v.SetAttr.Mtime)
				s.Equal(uint64(3000), v.SetAttr.Mtime.Sec)
				s.Equal(uint32(4000), v.SetAttr.Mtime.Nsec)
				// Scalar fields not in Valid must be zero.
				s.Zero(v.SetAttr.Mode)
				s.Zero(v.SetAttr.Uid)
				s.Zero(v.SetAttr.Gid)
			},
		},
		{
			name: "OpSetXAttr",
			op:   Op{Seq: 10, Kind: OpSetXAttr, Path: "h.txt", XattrName: "user.k", XattrValue: []byte("v"), XattrFlags: 1},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_SetXattr)
				s.Require().True(ok)
				s.Equal("h.txt", v.SetXattr.Path)
				s.Equal("user.k", v.SetXattr.Attribute)
				s.Equal([]byte("v"), v.SetXattr.Data)
				// #171 retyped Flags to the OS-neutral XAttrCreateMode enum;
				// raw XATTR_CREATE (1) maps to CREATE via pkg/common/fsconv.
				s.Equal(proto.XAttrCreateMode_XATTR_CREATE_MODE_CREATE, v.SetXattr.Flags)
				s.Equal(volume, v.SetXattr.Volume)
			},
		},
		{
			name: "OpRemoveXAttr",
			op:   Op{Seq: 11, Kind: OpRemoveXAttr, Path: "i.txt", XattrName: "user.k"},
			check: func(w *proto.WalOp) {
				v, ok := w.Op.(*proto.WalOp_RemoveXattr)
				s.Require().True(ok)
				s.Equal("i.txt", v.RemoveXattr.Path)
				s.Equal("user.k", v.RemoveXattr.Attribute)
				s.Equal(volume, v.RemoveXattr.Volume)
			},
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			walOp := opToWalOp(tc.op, volume, caller, "")
			s.Require().NotNil(walOp)
			s.Equal(tc.op.Seq, walOp.Seq)
			s.Equal(tc.op.Gen, walOp.Gen)
			tc.check(walOp)
		})
	}
}

// ── Test 8: backpressure spawns at most one drain goroutine ──────────────────

// TestSizeCap_AtMostOneDrainGoroutine verifies that sustained over-cap pressure
// does NOT spawn multiple concurrent background flushes. It holds the Apply
// stream open (via a gate channel) while repeatedly broadcasting capCond
// (simulating the spurious wakeups the pre-fix loop fed on), then asserts that
// exactly one factory invocation occurred.
func (s *FlushSuite) TestSizeCap_AtMostOneDrainGoroutine() {
	var flushCount atomic.Int32

	// gate blocks CloseAndRecv until the test releases it.
	gate := make(chan struct{})
	blocked := &blockingApplyStream{gate: gate}

	coord := NewCoordinator(s.mgr, openTestLog(s.T()), NewOverlay(),
		WithApplyFactory(func(ctx context.Context) (proto.RpcFs_ApplyClient, error) {
			flushCount.Add(1)
			return blocked, nil
		}),
		WithVolume("vol-once"),
		WithCapOps(1),
	)

	// Grant delegation so ops route to the WAL.
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "dir"})

	// Fill the cap with one op.
	op1 := Op{Kind: OpMkdir, Path: "dir/a"}
	_, err := coord.log.Append(op1)
	s.Require().NoError(err)
	coord.overlay.Apply(op1)

	// Start a RecordOp that will block until the cap clears.
	done := make(chan error, 1)
	go func() {
		done <- coord.RecordOp(Op{Kind: OpCreate, Path: "dir/b.txt"})
	}()

	// Give waitForCap time to spawn the drain goroutine and block on capCond.Wait().
	time.Sleep(50 * time.Millisecond)

	// Fire many spurious Broadcasts while the flush is still in flight.
	// Before the fix, each would spawn a new goroutine; after the fix, the
	// flushing guard suppresses them.
	for i := 0; i < 5; i++ {
		coord.capMu.Lock()
		coord.capCond.Broadcast()
		coord.capMu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}

	// Exactly one flush should have been started.
	s.Equal(int32(1), flushCount.Load(), "at most one drain goroutine must be in flight")

	// Release the in-flight flush so the test can finish cleanly.
	close(gate)

	select {
	case err := <-done:
		s.Require().NoError(err, "RecordOp must eventually succeed after cap drains")
	case <-time.After(3 * time.Second):
		s.Fail("RecordOp blocked indefinitely after gate released")
	}
}

// blockingApplyStream is a fake Apply stream that blocks CloseAndRecv until gate is closed.
type blockingApplyStream struct {
	fakeApplyStream
	gate <-chan struct{}
}

func (b *blockingApplyStream) CloseAndRecv() (*proto.ApplyAck, error) {
	<-b.gate
	return &proto.ApplyAck{Watermark: 1}, nil
}

func TestFlushSuite(t *testing.T) {
	suite.Run(t, new(FlushSuite))
}

// Compile-time assertion: fakeApplyStream must satisfy the streaming interface.
var _ proto.RpcFs_ApplyClient = (*fakeApplyStream)(nil)

// Silence unused import of grpc (used only through the interface).
var _ = grpc.CallOption(nil)

// TestStatsReportsPendingAndQuarantine: Stats (gmountie status) reports how
// many writes wait for the server, since when, and how many were quarantined.
func (s *FlushSuite) TestStatsReportsPendingAndQuarantine() {
	s.Zero(s.coord.Stats().PendingOps)
	s.True(s.coord.Stats().PendingSince.IsZero())

	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "dir"})
	before := time.Now()
	s.Require().NoError(s.coord.RecordOp(Op{Kind: OpCreate, Path: "dir/a", Mode: 0o644}))
	st := s.coord.Stats()
	s.Equal(int64(1), st.PendingOps)
	s.False(st.PendingSince.Before(before.Add(-time.Second)))

	q, err := OpenQuarantine(filepath.Join(s.T().TempDir(), QuarantineFile))
	s.Require().NoError(err)
	s.Require().NoError(q.Add([]QuarantinedOp{{Reason: "refused", Op: Op{Kind: OpWrite, Path: "x"}}}))
	s.coord.quarantine = q
	s.Equal(1, s.coord.Stats().Quarantined)

	s.stream.ack = &proto.ApplyAck{Watermark: s.log.LastSeq()}
	s.Require().NoError(s.coord.Flush(context.Background(), s.log.LastSeq()))
	st = s.coord.Stats()
	s.Zero(st.PendingOps)
	s.True(st.PendingSince.IsZero(), "nothing pending: no age")
}

// TestPendingSinceIsTheOldestPendingWrite: under steady writing the log is never
// empty. The age must not count from when it last was.
func (s *FlushSuite) TestPendingSinceIsTheOldestPendingWrite() {
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "dir"})
	s.Require().NoError(s.coord.RecordOp(Op{Kind: OpCreate, Path: "dir/a", Mode: 0o644}))
	first := s.log.LastSeq()
	time.Sleep(20 * time.Millisecond)
	second := time.Now()
	s.Require().NoError(s.coord.RecordOp(Op{Kind: OpCreate, Path: "dir/b", Mode: 0o644}))
	s.True(s.coord.Stats().PendingSince.Before(second))
	s.coord.commitFlushed(first)
	s.Equal(int64(1), s.coord.Stats().PendingOps)
	s.False(s.coord.Stats().PendingSince.Before(second))
}

// TestNoteFlushResultWarnsOnStallOnly: the stall warning needs 3 consecutive
// failures and is rate-limited; a success resets the count.
func (s *FlushSuite) TestNoteFlushResultWarnsOnStallOnly() {
	now := time.Now()
	var last time.Time
	fail := errors.New("unavailable")
	last = s.coord.noteFlushResult(fail, last, now)
	last = s.coord.noteFlushResult(fail, last, now)
	s.True(last.IsZero(), "two failures: no warning yet")
	last = s.coord.noteFlushResult(fail, last, now)
	s.Equal(now, last, "third consecutive failure warns")
	s.Equal(now, s.coord.noteFlushResult(fail, last, now.Add(time.Minute)), "rate-limited")
	s.Equal(int64(4), s.coord.Stats().FlushFailures)
	s.coord.noteFlushResult(nil, last, now)
	s.Zero(s.coord.Stats().FlushFailures, "success resets")
}

// TestFsyncIgnoresCancelledRequestCtx: the caller's ctx is a FUSE request's,
// cancelled by a kernel interrupt (Go's async-preemption signal triggers
// one). Fsync must still flush — it used to fail with EIO ("context
// canceled" opening the Apply stream), failing a rename's flush-first.
func (s *FlushSuite) TestFsyncIgnoresCancelledRequestCtx() {
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "dir"})
	s.Require().NoError(s.coord.RecordOp(Op{Kind: OpCreate, Path: "dir/a", Mode: 0o644}))
	s.stream.ack = &proto.ApplyAck{Watermark: s.log.LastSeq()}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.Equal(proto.FsError_FS_OK, s.coord.Fsync(ctx))
	s.Zero(s.log.PendingOps())
}

// poisonPath quarantines path via a refused flush while the grant stays held.
func (s *FlushSuite) poisonPath(p string) {
	q, err := OpenQuarantine(filepath.Join(s.T().TempDir(), QuarantineFile))
	s.Require().NoError(err)
	s.coord.quarantine = q
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "."})
	s.Require().NoError(q.Add([]QuarantinedOp{{Op: Op{Kind: OpCreate, Path: p}, Reason: "refused"}}))
	s.Require().True(s.mgr.IsWriteDelegated(p), "the grant is still held")
}

// within fails the test instead of hanging when f never returns (#296).
func (s *FlushSuite) within(what string, f func()) {
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		s.FailNow(what + " never returned: it spins on the quarantine refusal (#296)")
	}
}

// TestDrainToQuarantinedPathGoesToWire (#296): a buffered write to a poisoned
// path while the grant is still held goes synchronously to the wire, instead
// of retrying the refusal forever.
func (s *FlushSuite) TestDrainToQuarantinedPathGoesToWire() {
	s.poisonPath("bad")
	var wired []byte
	wire := func(_ context.Context, data []byte, _ int64, _ string) proto.FsError {
		wired = data
		return proto.FsError_FS_OK
	}
	var st proto.FsError
	s.within("Drain", func() {
		st = s.coord.Drain(context.Background(), backend.NewLivePath("bad/f"), []byte("x"), 0, "r1", wire)
	})
	s.Equal(proto.FsError_FS_OK, st)
	s.Equal([]byte("x"), wired)
	s.Zero(s.log.PendingOps(), "nothing deferred under a poisoned path")
}

// The refusal stays an ErrNotDelegated for callers' synchronous fallback, but
// is distinguishable from a transient admission race.
func (s *FlushSuite) TestQuarantineRefusalIsFinal() {
	s.poisonPath("bad")
	err := s.coord.RecordOp(Op{Kind: OpWrite, Path: "bad", Data: []byte("x")})
	s.Require().ErrorIs(err, ErrNotDelegated)
	s.Require().ErrorIs(err, ErrQuarantined)
}

// TestRenamedFileStaysVisibleAcrossAFlush: the flush carries the file's create,
// but not yet the rename to its final name (the usual way to save a file).
func (s *FlushSuite) TestRenamedFileStaysVisibleAcrossAFlush() {
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "."})
	for _, op := range []Op{
		{Kind: OpMkdir, Path: "d", Mode: 0o755},
		{Kind: OpCreate, Path: "d/f.tmp", Mode: 0o644},
		{Kind: OpWrite, Path: "d/f.tmp", Data: []byte("v2")},
		{Kind: OpRename, Path: "d/f.tmp", NewPath: "d/f"},
		{Kind: OpRename, Path: "d", NewPath: "e"},
	} {
		s.Require().NoError(s.coord.RecordOp(op))
	}
	for through := uint64(1); through <= 4; through++ {
		s.coord.commitFlushed(through)
		s.Equal("v2", string(s.coord.ReadMerge("e/f", 0, nil, 10)), "after op %d", through)
		s.True(s.coord.OwnsFull("e/f"))
		_, _, gone, _, _ := s.coord.Stat("d")
		s.True(gone)
	}
	s.coord.commitFlushed(5)
	s.False(s.coord.Has("e/f"), "now the server has it")
}
