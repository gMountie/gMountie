package wal

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/proto"
)

// ackAll makes a stream that applies everything it is sent, after a pause.
func ackAll(pause func(bytes int) time.Duration) *fakeApplyStream {
	st := &fakeApplyStream{}
	st.onClose = func() *proto.ApplyAck {
		if len(st.sent) == 0 {
			return nil
		}
		n := 0
		for _, op := range st.sent {
			n += len(op.GetWrite().GetData())
		}
		time.Sleep(pause(n))
		return &proto.ApplyAck{Watermark: st.sent[len(st.sent)-1].Seq}
	}
	return st
}

// TestOpsSentAgainAreMarked: the server must know which ops it may have applied
// already, and which of their paths can be missing because of a later op.
func (s *FlushSuite) TestOpsSentAgainAreMarked() {
	for _, op := range []Op{
		{Kind: OpCreate, Path: "tmp"},
		{Kind: OpWrite, Path: "tmp", Data: []byte("x")},
		{Kind: OpRename, Path: "tmp", NewPath: "f"},
		{Kind: OpWrite, Path: "f", Data: []byte("y")},
	} {
		_, err := s.log.Append(op)
		s.Require().NoError(err)
	}
	var streams []*fakeApplyStream
	s.coord.cfg.applyFactory = func(context.Context) (proto.RpcFs_ApplyClient, error) {
		st := ackAll(func(int) time.Duration { return 0 })
		if len(streams) == 0 {
			st.sendErr = grpcstatus.Error(codes.Unavailable, "killed")
		}
		streams = append(streams, st)
		return st, nil
	}
	s.Require().Error(s.coord.Flush(context.Background(), s.log.LastSeq()))
	_, err := s.log.Append(Op{Kind: OpUnlink, Path: "f"})
	s.Require().NoError(err)
	s.Require().NoError(s.coord.Flush(context.Background(), s.log.LastSeq()))
	var maybe, superseded []bool
	for _, op := range streams[1].sent {
		maybe, superseded = append(maybe, op.MaybeApplied), append(superseded, op.Superseded)
	}
	s.Equal([]bool{true, true, true, true, false}, maybe)
	s.Equal([]bool{true, true, false, false, false}, superseded, "the unlink was never sent")

	// What an earlier process left may have been sent by it.
	_, err = s.log.Append(Op{Kind: OpMkdir, Path: "d"})
	s.Require().NoError(err)
	s.Equal(s.log.LastSeq(), NewCoordinator(s.mgr, s.log, s.overlay).sentThrough)
}

// TestSlowLine: a flush that takes longer than the timeout is fine as long as the
// server takes something in the meantime, for the flush and for a write that
// waits for room.
func (s *FlushSuite) TestSlowLine() {
	const timeout = 300 * time.Millisecond
	mgr := delegation.NewManager(noopInvalidator{})
	mgr.Apply(&proto.DelegationGrant{GrantedRoot: "."})
	coord := NewCoordinator(mgr, openTestLog(s.T()), NewOverlay(), WithFlushTimeout(timeout), WithCaps(8, 0),
		WithApplyFactory(func(context.Context) (proto.RpcFs_ApplyClient, error) {
			return ackAll(func(int) time.Duration { return timeout / 3 }), nil
		}))
	coord.cfg.maxApplyOps = 1
	for range 8 {
		s.Require().NoError(coord.RecordOp(Op{Kind: OpWrite, Path: "f", Data: []byte("x")}))
	}
	start := time.Now()
	s.Require().NoError(coord.Flush(context.Background(), coord.log.LastSeq()))
	s.Greater(time.Since(start), 2*timeout)

	coord.cfg.capOps = 1
	s.Require().NoError(coord.RecordOp(Op{Kind: OpWrite, Path: "f", Data: []byte("x")}))
	s.Require().NoError(coord.RecordOp(Op{Kind: OpWrite, Path: "f", Data: []byte("x")}), "room appears in time")
}

// TestBatchesGrowOnAFastLine: small ones at first, because a slow line has to send
// an interrupted one again.
func (s *FlushSuite) TestBatchesGrowOnAFastLine() {
	const mib = 1 << 20
	for range 12 {
		_, err := s.log.Append(Op{Kind: OpWrite, Path: "f", Data: make([]byte, mib)})
		s.Require().NoError(err)
	}
	var sizes []int
	s.coord.cfg.applyFactory = func(context.Context) (proto.RpcFs_ApplyClient, error) {
		return ackAll(func(n int) time.Duration { sizes = append(sizes, n/mib); return 0 }), nil
	}
	s.Require().NoError(s.coord.Flush(context.Background(), s.log.LastSeq()))
	s.Equal([]int{1, 4, 7}, sizes)
}

// TestTornQuarantine: a crash or a full disk in the middle of an append leaves half
// a line. The volume must still mount, and the next refusals must be readable.
func (s *FlushSuite) TestTornQuarantine() {
	path := filepath.Join(s.T().TempDir(), QuarantineFile)
	q, err := OpenQuarantine(path)
	s.Require().NoError(err)
	s.Require().NoError(q.Add([]QuarantinedOp{{Op: Op{Seq: 1, Path: "a"}}}))
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	s.Require().NoError(err)
	_, err = f.WriteString(`{"op":{"seq":2,"path":"b`)
	s.Require().NoError(errors.Join(err, f.Close()))

	q, err = OpenQuarantine(path)
	s.Require().NoError(err)
	s.Equal(1, q.Len())
	s.Require().NoError(q.Add([]QuarantinedOp{{Op: Op{Seq: 3, Path: "c"}}}))
	got, err := ReadQuarantine(path)
	s.Require().NoError(err)
	s.Require().Len(got, 2)
	s.Equal("c", got[1].Op.Path)
}
