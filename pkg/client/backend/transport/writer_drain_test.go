package transport

import (
	"context"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WriterDrainSuite: small writes are acked to the kernel while still buffered
// in a per-fd coalescer. A Read (any fd) or SetAttr on the same path must push
// those bytes to the server FIRST, otherwise the read observes — and the cache
// keeps — pre-write data, and ftruncate is overtaken by an older buffered write.
type WriterDrainSuite struct {
	BackendClientTestSuite
}

func (s *WriterDrainSuite) newWriter() *walHandle {
	h := s.newHandle(grpcclient.PerFileConfig{WriteCoalesceBytes: 4096})
	s.backend.registerWriter(h) // production newFileHandle registers
	return h
}

func (s *WriterDrainSuite) TestReadOnAnotherFdDrainsBufferedWriteFirst() {
	writer := s.newWriter()
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("new"))
	s.Require().Equal(proto.FsError_FS_OK, st)

	var mu sync.Mutex
	var order []string
	var flushed []byte
	s.fileClient.EXPECT().WriteAndFlush(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, r *proto.WriteAndFlushRequest, _ ...grpc.CallOption) (*proto.WriteAndFlushReply, error) {
			mu.Lock()
			order = append(order, "write")
			flushed = append([]byte(nil), r.Data...)
			mu.Unlock()
			return &proto.WriteAndFlushReply{Status: proto.FsError_FS_OK, Written: uint32(len(r.Data))}, nil
		}).Once()
	rstub := newBackendReadStreamStub(s.T(),
		&proto.ReadFrame{Data: []byte("new"), Status: proto.FsError_FS_OK},
		&proto.ReadFrame{Status: proto.FsError_FS_OK},
	)
	s.fileClient.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(context.Context, *proto.ReadRequest, ...grpc.CallOption) (grpc.ServerStreamingClient[proto.ReadFrame], error) {
			mu.Lock()
			order = append(order, "read")
			mu.Unlock()
			return rstub, nil
		}).Once()

	reader := s.newHandle(grpcclient.PerFileConfig{}) // a second fd on the same path
	dest := make([]byte, 16)
	n, st := s.backend.Read(context.Background(), reader, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal("new", string(dest[:n]))
	s.Equal([]string{"write", "read"}, order, "buffered write must reach the server before the read")
	s.Equal("new", string(flushed))

	// The drain flushed the writer (fused WriteAndFlush), so its close-time
	// Flush is free: no second RPC (Once above enforces it).
	s.Equal(proto.FsError_FS_OK, s.backend.Flush(context.Background(), writer))
}

// expectFusedFlush records "write" and answers one WriteAndFlush with written
// bytes stored (-1: all of them).
func (s *WriterDrainSuite) expectFusedFlush(order *[]string, written int) {
	s.fileClient.EXPECT().WriteAndFlush(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, r *proto.WriteAndFlushRequest, _ ...grpc.CallOption) (*proto.WriteAndFlushReply, error) {
			*order = append(*order, "write")
			n := uint32(len(r.Data))
			if written >= 0 {
				n = uint32(written)
			}
			return &proto.WriteAndFlushReply{Status: proto.FsError_FS_OK, Written: n}, nil
		}).Once()
}

// TestStatDrainsBufferedWriteFirst: a stat that overtakes buffered bytes gets,
// and the cache keeps, a size without them; a copy off the mount then reads a
// truncated file and mv deletes the original.
func (s *WriterDrainSuite) TestStatDrainsBufferedWriteFirst() {
	writer := s.newWriter()
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("new"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	var order []string
	s.expectFusedFlush(&order, -1)
	s.fsClient.EXPECT().GetAttr(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(context.Context, *proto.GetAttrRequest, ...grpc.CallOption) (*proto.GetAttrReply, error) {
			order = append(order, "stat")
			return &proto.GetAttrReply{Attributes: &proto.Attr{Size: 3}, Status: proto.FsError_FS_OK}, nil
		}).Once()
	a, st := s.backend.Stat(context.Background(), "/test/path")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(uint64(3), a.Size)
	s.Equal([]string{"write", "stat"}, order)
}

// TestDirDrainCoversOnlyItsFiles: a listing carries the sizes of the files
// directly inside the directory, so exactly those are drained.
func (s *WriterDrainSuite) TestDirDrainCoversOnlyItsFiles() {
	writer := s.newWriter()
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("new"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.backend.drainDirWriters(context.Background(), "/other") // a strict mock fails if it drains
	var order []string
	s.expectFusedFlush(&order, -1)
	s.backend.drainDirWriters(context.Background(), backend.ParentPath("/test/path"))
	s.Equal([]string{"write"}, order)
}

// TestShortWriteFailsTheFlush: the application was told the bytes were written,
// so a reply that covers only part of them must fail its flush/close.
func (s *WriterDrainSuite) TestShortWriteFailsTheFlush() {
	writer := s.newWriter()
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("12345"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	var order []string
	s.expectFusedFlush(&order, 2)
	s.Equal(proto.FsError_FS_EIO, s.backend.Flush(context.Background(), writer))
}

func (s *WriterDrainSuite) TestReleasedWriterIsNotDrained() {
	writer := s.newWriter()
	s.backend.unregisterWriter(writer)
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("x"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	// No streaming Write expectation: a strict mock fails if drained.
	s.backend.drainPathWriters(context.Background(), "/test/path")
	s.fileClient.AssertNumberOfCalls(s.T(), "Write", 0)
}

// TestDrainIgnoresCallerCancellation: the drained bytes belong to another
// handle and were already acked; an interrupted reader must not abort them.
func (s *WriterDrainSuite) TestDrainIgnoresCallerCancellation() {
	writer := s.newWriter()
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("keep"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	var gotCtxErr error
	s.fileClient.EXPECT().WriteAndFlush(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(ctx context.Context, r *proto.WriteAndFlushRequest, _ ...grpc.CallOption) (*proto.WriteAndFlushReply, error) {
			gotCtxErr = ctx.Err()
			return &proto.WriteAndFlushReply{Status: proto.FsError_FS_OK, Written: uint32(len(r.Data))}, nil
		}).Once()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the triggering op was interrupted
	s.backend.drainPathWriters(ctx, "/test/path")
	s.NoError(gotCtxErr, "drain RPC must not inherit the caller's cancellation")
}

// scriptFlush answers the n-th WriteAndFlush with replies[n] (the last one from
// then on) and records the requests. A nil reply is "server unreachable". The
// first request waits for the returned gate.
func (s *WriterDrainSuite) scriptFlush(replies ...*proto.WriteAndFlushReply) (sent func() []*proto.WriteAndFlushRequest, entered, gate chan struct{}) {
	entered, gate = make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var reqs []*proto.WriteAndFlushRequest
	s.fileClient.EXPECT().WriteAndFlush(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, r *proto.WriteAndFlushRequest, _ ...grpc.CallOption) (*proto.WriteAndFlushReply, error) {
			mu.Lock()
			reqs = append(reqs, r)
			n := len(reqs)
			mu.Unlock()
			if n == 1 {
				close(entered)
				<-gate
			}
			rep := replies[min(n, len(replies))-1]
			if rep == nil {
				return nil, status.Error(codes.Unavailable, "down")
			}
			return &proto.WriteAndFlushReply{Status: rep.Status, Written: uint32(len(r.Data))}, nil
		}).Maybe()
	return func() []*proto.WriteAndFlushRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]*proto.WriteAndFlushRequest(nil), reqs...)
	}, entered, gate
}

func (s *WriterDrainSuite) shortIdleFlush() {
	old := idleFlushAfter
	idleFlushAfter = 20 * time.Millisecond
	s.T().Cleanup(func() { idleFlushAfter = old })
}

func (s *WriterDrainSuite) mustWrite(w *walHandle, off int64, data string) {
	s.T().Helper()
	_, st := s.backend.Write(context.Background(), w, off, []byte(data))
	s.Require().Equal(proto.FsError_FS_OK, st)
}

// TestSyncBehindFailingIdleFlush: a close or fsync that waits for an idle flush
// which then fails must report the loss, not find an empty buffer and succeed.
func (s *WriterDrainSuite) TestSyncBehindFailingIdleFlush() {
	for name, sync := range map[string]func(*walHandle) proto.FsError{
		"close": func(w *walHandle) proto.FsError { return s.backend.Flush(context.Background(), w) },
		"fsync": func(w *walHandle) proto.FsError { return s.backend.Fsync(context.Background(), w, 0) },
	} {
		s.Run(name, func() {
			s.SetupTest()
			s.shortIdleFlush()
			w := s.newWriter()
			_, entered, gate := s.scriptFlush(&proto.WriteAndFlushReply{Status: proto.FsError_FS_ENOSPC}, &proto.WriteAndFlushReply{})
			s.mustWrite(w, 0, "precious")
			<-entered
			got := make(chan proto.FsError, 1)
			go func() { got <- sync(w) }()
			time.Sleep(30 * time.Millisecond) // let it reach the lock
			close(gate)
			s.Equal(proto.FsError_FS_ENOSPC, <-got)
		})
	}
}

// TestStatWaitsForBytesOnTheWire: bytes that already left the buffer but not
// yet arrived count too.
func (s *WriterDrainSuite) TestStatWaitsForBytesOnTheWire() {
	s.shortIdleFlush()
	w := s.newWriter()
	_, entered, gate := s.scriptFlush(&proto.WriteAndFlushReply{})
	var arrived atomic.Bool
	s.fsClient.EXPECT().GetAttr(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(context.Context, *proto.GetAttrRequest, ...grpc.CallOption) (*proto.GetAttrReply, error) {
			s.True(arrived.Load(), "stat overtook acked bytes")
			return &proto.GetAttrReply{Attributes: &proto.Attr{Size: 8}}, nil
		}).Once()
	s.mustWrite(w, 0, "12345678")
	<-entered
	got := make(chan proto.FsError, 1)
	go func() { _, st := s.backend.Stat(context.Background(), "/test/path"); got <- st }()
	time.Sleep(30 * time.Millisecond)
	arrived.Store(true)
	close(gate)
	s.Equal(proto.FsError_FS_OK, <-got)
}

// TestOutageKeepsTheBytes: when the server does not answer, acked bytes stay
// buffered and are sent again under the same request id, followed by what was
// written meanwhile. Nothing is lost and the application sees no error.
func (s *WriterDrainSuite) TestOutageKeepsTheBytes() {
	s.shortIdleFlush()
	w := s.newWriter()
	// newHandle's client has no retry window: every nil is one failed flush.
	sent, entered, gate := s.scriptFlush(nil, nil, nil, &proto.WriteAndFlushReply{})
	s.mustWrite(w, 0, "one ")
	<-entered
	s.mustWrite(w, 4, "two") // does not wait for the network
	close(gate)
	s.Eventually(func() bool { return !w.coalescer.HasPending() }, 20*time.Second, 5*time.Millisecond)
	s.Equal(proto.FsError_FS_OK, s.backend.Flush(context.Background(), w))
	reqs := sent()
	last := reqs[len(reqs)-1]
	s.Equal("two", string(last.Data))
	s.Equal(int64(4), last.Offset)
	for _, r := range reqs[:len(reqs)-1] {
		s.Equal("one ", string(r.Data))
		s.Equal(reqs[0].RequestId, r.RequestId, "a new id would append the bytes twice")
	}
	s.NotEqual(reqs[0].RequestId, last.RequestId)
}

// TestReportedBytesAreNotSentAtRelease: once close has reported the bytes as
// failed, the application may have rewritten the file.
func (s *WriterDrainSuite) TestReportedBytesAreNotSentAtRelease() {
	w := s.newWriter()
	sent, _, gate := s.scriptFlush(nil)
	close(gate)
	s.mustWrite(w, 0, "old")
	s.NotEqual(proto.FsError_FS_OK, s.backend.Flush(context.Background(), w))
	n := len(sent())
	w.release()
	s.Len(sent(), n)
}

// TestNextWriteReportsABackgroundLoss: a program that never syncs still learns
// that the server refused its bytes, once; close reports it too.
func (s *WriterDrainSuite) TestNextWriteReportsABackgroundLoss() {
	s.shortIdleFlush()
	w := s.newWriter()
	_, _, gate := s.scriptFlush(&proto.WriteAndFlushReply{Status: proto.FsError_FS_ENOSPC}, &proto.WriteAndFlushReply{})
	close(gate)
	s.mustWrite(w, 0, "lost")
	s.Eventually(func() bool { return !w.coalescer.HasPending() }, 5*time.Second, time.Millisecond)
	s.Eventually(func() bool { return w.tellWriter.Load() != 0 }, 5*time.Second, time.Millisecond)
	_, st := s.backend.Write(context.Background(), w, 4, []byte("next"))
	s.Equal(proto.FsError_FS_ENOSPC, st)
	s.mustWrite(w, 4, "next")
	s.Equal(proto.FsError_FS_ENOSPC, s.backend.Flush(context.Background(), w))
}

// TestInterruptedCallerStopsWaiting: Ctrl-C on a stat of a file with unsent
// bytes works while the server is silent, and the bytes stay on their way.
func (s *WriterDrainSuite) TestInterruptedCallerStopsWaiting() {
	w := s.newWriter()
	_, entered, gate := s.scriptFlush(&proto.WriteAndFlushReply{})
	s.mustWrite(w, 0, "keep")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	_, st := s.backend.Stat(ctx, "/test/path")
	s.Equal(proto.FsError_FS_EINTR, st)
	s.InDelta(interruptAfter.Seconds(), time.Since(start).Seconds(), 1)
	<-entered
	close(gate)
	s.Eventually(func() bool { return !w.coalescer.HasPending() }, 5*time.Second, time.Millisecond)
}

// TestWritesThroughTwoHandlesKeepTheirOrder: bytes buffered on one fd must not
// reach the server after a later write through another.
func (s *WriterDrainSuite) TestWritesThroughTwoHandlesKeepTheirOrder() {
	a, b := s.newWriter(), s.newWriter()
	sent, _, gate := s.scriptFlush(&proto.WriteAndFlushReply{})
	close(gate)
	s.mustWrite(a, 0, "OLD OLD")
	s.mustWrite(b, 0, "NEW")
	s.Require().Equal(proto.FsError_FS_OK, s.backend.Flush(context.Background(), b))
	s.Require().Equal(proto.FsError_FS_OK, s.backend.Flush(context.Background(), a))
	reqs := sent()
	s.Require().Len(reqs, 2)
	s.Equal("OLD OLD", string(reqs[0].Data))
	s.Equal("NEW", string(reqs[1].Data))
}

// TestUnlockSendsBufferedWritesFirst: the next holder must find them.
func (s *WriterDrainSuite) TestUnlockSendsBufferedWritesFirst() {
	w := s.newWriter()
	var order []string
	unlock := &backend.FileLock{Typ: syscall.F_UNLCK}
	s.fileClient.EXPECT().SetLk(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(context.Context, *proto.SetLkRequest, ...grpc.CallOption) (*proto.SetLkReply, error) {
			order = append(order, "unlock")
			return &proto.SetLkReply{}, nil
		}).Once()
	s.fileClient.EXPECT().SetLkw(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(context.Context, *proto.SetLkwRequest, ...grpc.CallOption) (*proto.SetLkwReply, error) {
			order = append(order, "unlockw")
			return &proto.SetLkwReply{}, nil
		}).Once()
	s.expectFusedFlush(&order, -1)
	s.mustWrite(w, 0, "1")
	s.Equal(proto.FsError_FS_OK, s.backend.SetLk(context.Background(), w, 1, unlock, 0))
	s.expectFusedFlush(&order, -1)
	s.mustWrite(w, 0, "2")
	s.Equal(proto.FsError_FS_OK, s.backend.SetLkw(context.Background(), w, 1, unlock, 0))
	s.Equal([]string{"write", "unlock", "write", "unlockw"}, order)
}

// statingDrain stats the file before flushing it, as the write cache does.
type statingDrain struct{ b *BackendClient }

func (d statingDrain) Drain(ctx context.Context, path *backend.LivePath, data []byte, off int64, id string,
	leaf func(context.Context, []byte, int64, string) proto.FsError) proto.FsError {
	if _, st := d.b.Stat(ctx, path.Get()); st != proto.FsError_FS_OK {
		return st
	}
	return leaf(ctx, data, off, id)
}

// TestFlushMayStatItsOwnFile: the stat must not wait for the flush making it.
func (s *WriterDrainSuite) TestFlushMayStatItsOwnFile() {
	w := s.newWriter()
	resolveWalHandle(w).drain = statingDrain{s.backend}
	var order []string
	s.fsClient.EXPECT().GetAttr(mock.Anything, mock.Anything, mock.Anything).
		Return(&proto.GetAttrReply{Attributes: &proto.Attr{}}, nil).Once()
	s.expectFusedFlush(&order, -1)
	s.mustWrite(w, 0, "1")
	done := make(chan proto.FsError, 1)
	go func() { done <- s.backend.Flush(context.Background(), w) }()
	select {
	case st := <-done:
		s.Equal(proto.FsError_FS_OK, st)
	case <-time.After(5 * time.Second):
		s.FailNow("flush waits for itself")
	}
}

// TestLockWaitOutlastsTheRPCTimeout: another process may hold the lock for
// longer than one RPC may take.
func (s *WriterDrainSuite) TestLockWaitOutlastsTheRPCTimeout() {
	w := s.newWriter()
	timeout := status.Error(codes.DeadlineExceeded, "deadline")
	s.fileClient.EXPECT().SetLkw(mock.Anything, mock.Anything, mock.Anything).Return(nil, timeout).Times(3)
	s.fileClient.EXPECT().SetLkw(mock.Anything, mock.Anything, mock.Anything).Return(&proto.SetLkwReply{}, nil).Once()
	s.Equal(proto.FsError_FS_OK, s.backend.SetLkw(context.Background(), w, 1, &backend.FileLock{Typ: syscall.F_WRLCK}, 0))
}

func TestWriterDrainSuite(t *testing.T) {
	suite.Run(t, new(WriterDrainSuite))
}
