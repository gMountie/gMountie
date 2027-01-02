package transport

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	grpcmocks "go.gmountie.dev/gmountie/internal/mocks/pkg/client/grpc"
	mockProto "go.gmountie.dev/gmountie/internal/mocks/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestFsyncReportsALossThroughAnotherHandle: fsync covers the file, so bytes the
// server refused fail it whichever descriptor wrote them.
func (s *WriterDrainSuite) TestFsyncReportsALossThroughAnotherHandle() {
	a, b := s.newWriter(), s.newWriter()
	_, _, gate := s.scriptFlush(&proto.WriteAndFlushReply{Status: proto.FsError_FS_ENOSPC})
	close(gate)
	s.mustWrite(a, 0, "lost")
	s.Equal(proto.FsError_FS_ENOSPC, s.backend.Fsync(context.Background(), b, 0))
	s.Equal(proto.FsError_FS_ENOSPC, s.backend.Flush(context.Background(), a), "the writer learns of it too")
}

// TestALossIsReportedOnce: once close or fsync has reported a loss, the next
// write is not failed for it as well.
func (s *WriterDrainSuite) TestALossIsReportedOnce() {
	w := s.newWriter()
	_, _, gate := s.scriptFlush(&proto.WriteAndFlushReply{Status: proto.FsError_FS_ENOSPC}, &proto.WriteAndFlushReply{})
	close(gate)
	s.mustWrite(w, 0, "lost")
	<-w.startDrain(context.Background()).done
	s.Equal(proto.FsError_FS_ENOSPC, s.backend.Flush(context.Background(), w))
	s.mustWrite(w, 0, "next")
	s.Equal(proto.FsError_FS_OK, s.backend.Flush(context.Background(), w))
}

// TestCloseCanBeInterrupted: Ctrl-C ends a close the server does not answer, and
// the bytes stay on their way.
func (s *WriterDrainSuite) TestCloseCanBeInterrupted() {
	w := s.newWriter()
	_, entered, gate := s.scriptFlush(&proto.WriteAndFlushReply{})
	s.mustWrite(w, 0, "keep")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	s.Equal(proto.FsError_FS_EINTR, s.backend.Flush(ctx, w))
	s.InDelta(interruptAfter.Seconds(), time.Since(start).Seconds(), 1)
	<-entered
	close(gate)
	s.Eventually(func() bool { return !w.coalescer.HasPending() }, 5*time.Second, time.Millisecond)
	w.sendMu.Lock() // the flush is over
	defer w.sendMu.Unlock()
	s.False(w.reportedUnsent)
}

// TestWindowCountsFromTheStartOfTheWait: a close that waited behind another
// drain does not get a second retry window.
func (s *WriterDrainSuite) TestWindowCountsFromTheStartOfTheWait() {
	client := grpcmocks.NewMockClient(s.T())
	client.EXPECT().RetryWindow().Return(time.Minute).Maybe()
	client.EXPECT().Lifetime().Return(context.Background()).Maybe()
	client.EXPECT().SessionID().Return("A").Maybe()
	client.EXPECT().Metrics().Return(nil).Maybe()
	calls := 0
	_, err := retryOp(client, withStart(context.Background(), time.Now().Add(-time.Minute)), "WriteAndFlush", classFdOp, time.Second,
		func(context.Context) (int, error) {
			calls++
			return 0, status.Error(codes.Unavailable, "gone")
		})
	s.Require().Error(err)
	s.Equal(1, calls)
}

// TestChangeDropsReadahead: bytes read ahead before the file changed, on any
// handle, are not served after it; nor are those of a fetch still under way.
func (s *WriterDrainSuite) TestChangeDropsReadahead() {
	cfg := grpcclient.PerFileConfig{ReadaheadChunkBytes: 4, ReadaheadThreshold: 2, ReadaheadWindow: 4}
	reader := s.newHandle(cfg)
	s.backend.registerWriter(reader)
	ra := reader.leaf.readahead
	ra.Observe(0, 4)
	slots := ra.Observe(4, 4)
	s.Require().NotEmpty(slots)
	old := ra.Gen()

	writer := s.newHandle(grpcclient.PerFileConfig{})
	s.fileClient.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything).
		Return(&proto.WriteReply{Written: 4}, nil).Once()
	_, st := s.backend.Write(context.Background(), writer, 8, []byte("new!"))
	s.Require().Equal(proto.FsError_FS_OK, st)

	s.NotEqual(old, ra.Gen())
	ra.Store(old, 8, []byte("old!"))
	buf := make([]byte, 4)
	_, ok := ra.Serve(buf, 8)
	s.False(ok)
}

// TestLockWaitsForAClosingHolder: a lock given up by close() is free for the
// next program, although the server hears of the close later.
func (s *WriterDrainSuite) TestLockWaitsForAClosingHolder() {
	h := s.newHandle(grpcclient.PerFileConfig{})
	var end func()
	calls := 0
	s.fileClient.EXPECT().SetLk(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(context.Context, *proto.SetLkRequest, ...grpc.CallOption) (*proto.SetLkReply, error) {
			calls++
			if calls == 1 {
				end = s.backend.releases.begin("/test/path")
				time.AfterFunc(20*time.Millisecond, end)
				return &proto.SetLkReply{Status: proto.FsError_FS_EAGAIN}, nil
			}
			return &proto.SetLkReply{}, nil
		}).Twice()
	lk := &backend.FileLock{Typ: syscall.F_WRLCK}
	s.Equal(proto.FsError_FS_OK, s.backend.SetLk(context.Background(), h, 1, lk, 0))
	s.Empty(s.backend.releases.paths)
}

// TestLockHeldByAnotherIsRefusedAtOnce: without a close under way, once.
func (s *WriterDrainSuite) TestLockHeldByAnotherIsRefusedAtOnce() {
	h := s.newHandle(grpcclient.PerFileConfig{})
	s.fileClient.EXPECT().SetLk(mock.Anything, mock.Anything, mock.Anything).
		Return(&proto.SetLkReply{Status: proto.FsError_FS_EAGAIN}, nil).Once()
	lk := &backend.FileLock{Typ: syscall.F_WRLCK}
	s.Equal(proto.FsError_FS_EAGAIN, s.backend.SetLk(context.Background(), h, 1, lk, 0))
}

// ReapSuite: the same server dropped our session (a laptop slept) and the client
// has a new one.
type ReapSuite struct {
	suite.Suite
}

func (s *ReapSuite) handle(flags uint32, id backend.FileID, opened *proto.OpenReply) *grpcFileHandle {
	client := grpcmocks.NewMockClient(s.T())
	files := mockProto.NewMockRpcFileClient(s.T())
	client.EXPECT().SessionID().Return("B").Maybe()
	client.EXPECT().BootEpoch().Return("epoch-1").Maybe()
	client.EXPECT().File().Return(files).Maybe()
	client.EXPECT().Lifetime().Return(context.Background()).Maybe()
	if opened != nil {
		files.EXPECT().Open(mock.Anything, mock.Anything, mock.Anything).Return(opened, nil).Once()
	}
	files.EXPECT().Release(mock.Anything, mock.Anything).Return(&proto.ReleaseReply{}, nil).Maybe()
	h := newGrpcFileHandle(client, "vol", "/f", 7, flags, nil, time.Second, "A", "epoch-1", grpcclient.PerFileConfig{})
	h.state.Load().id = id
	return h
}

func (s *ReapSuite) TestReaderGoesOnWithTheSameFile() {
	h := s.handle(syscall.O_RDONLY, backend.FileID{Ino: 5, Gen: 1}, &proto.OpenReply{Fd: 9, Ino: 5, Generation: 1})
	s.Equal(proto.FsError_FS_OK, reclaimStatus(h.reclaimIfStale(context.Background())))
	s.Equal(uint64(9), h.state.Load().fd)
}

func (s *ReapSuite) TestReaderOfAReplacedOrUnknownFileFails() {
	for _, reply := range []*proto.OpenReply{{Fd: 9, Ino: 6, Generation: 1}, {Fd: 9}} {
		h := s.handle(syscall.O_RDONLY, backend.FileID{Ino: 5, Gen: 1}, reply)
		s.Equal(proto.FsError_FS_ESTALE, reclaimStatus(h.reclaimIfStale(context.Background())))
	}
	h := s.handle(syscall.O_RDONLY, backend.FileID{}, nil)
	s.Equal(proto.FsError_FS_ESTALE, reclaimStatus(h.reclaimIfStale(context.Background())))
}

func (s *ReapSuite) TestWriterAndLockHolderFail() {
	h := s.handle(syscall.O_RDWR, backend.FileID{Ino: 5}, nil)
	s.Equal(proto.FsError_FS_ESTALE, reclaimStatus(h.reclaimIfStale(context.Background())))
	h = s.handle(syscall.O_RDONLY, backend.FileID{Ino: 5}, nil)
	h.locked.Store(true)
	s.Equal(proto.FsError_FS_ESTALE, reclaimStatus(h.reclaimIfStale(context.Background())))
}

func TestReapSuite(t *testing.T) { suite.Run(t, new(ReapSuite)) }

// TestNewSessionDuringBackoffStopsAnAmbiguousMutation: the first attempt may
// have been executed; the new session does not know, so repeating it could
// report EEXIST for our own mkdir.
func (s *WriterDrainSuite) TestNewSessionDuringBackoffStopsAnAmbiguousMutation() {
	var session atomic.Value
	session.Store("A")
	client := grpcmocks.NewMockClient(s.T())
	client.EXPECT().RetryWindow().Return(5 * time.Second).Maybe()
	client.EXPECT().Lifetime().Return(context.Background()).Maybe()
	client.EXPECT().SessionID().RunAndReturn(func() string { return session.Load().(string) }).Maybe()
	client.EXPECT().Metrics().Return(nil).Maybe()
	calls := 0
	_, err := retryOp(client, context.Background(), "Mkdir", classPathMutation, time.Second,
		func(context.Context) (int, error) {
			calls++
			time.AfterFunc(retryInitialDelay/4, func() { session.Store("B") })
			return 0, status.Error(codes.Unavailable, "gone")
		})
	s.Require().Error(err)
	s.Equal(1, calls)
}

// TestAFileBelongsToTheSessionThatOpenedIt: the server restarts between its reply
// to an open and the client reading it. The fd is of the old session; in the new
// one the number is free, or another file's.
func (s *ReapSuite) TestAFileBelongsToTheSessionThatOpenedIt() {
	for name, open := range map[string]func(b *BackendClient) (backend.FileHandle, proto.FsError){
		"open": func(b *BackendClient) (backend.FileHandle, proto.FsError) {
			return b.Open(context.Background(), "f", syscall.O_RDWR)
		},
		"create": func(b *BackendClient) (backend.FileHandle, proto.FsError) {
			fh, _, st := b.Create(context.Background(), "", "f", syscall.O_RDWR, 0o644)
			return fh, st
		},
	} {
		s.Run(name, func() {
			client := grpcmocks.NewMockClient(s.T())
			files := mockProto.NewMockRpcFileClient(s.T())
			now := session{id: "A", epoch: "epoch-1"}
			client.EXPECT().SessionID().RunAndReturn(func() string { return now.id })
			client.EXPECT().BootEpoch().RunAndReturn(func() string { return now.epoch })
			client.EXPECT().File().Return(files)
			client.EXPECT().Lifetime().Return(context.Background()).Maybe()
			client.EXPECT().Metrics().Return(nil).Maybe()
			client.EXPECT().MetaTimeout().Return(time.Second).Maybe()
			client.EXPECT().IOTimeout().Return(time.Second).Maybe()
			client.EXPECT().RetryWindow().Return(time.Second).Maybe()
			client.EXPECT().PerFileConfig().Return(grpcclient.PerFileConfig{}).Maybe()
			restart := func() { now = session{id: "B", epoch: "epoch-2"} }
			files.EXPECT().Open(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
				func(context.Context, *proto.OpenRequest, ...grpc.CallOption) (*proto.OpenReply, error) {
					restart()
					return &proto.OpenReply{Fd: 7}, nil
				}).Maybe()
			files.EXPECT().Create(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
				func(context.Context, *proto.CreateRequest, ...grpc.CallOption) (*proto.CreateReply, error) {
					restart()
					return &proto.CreateReply{Fd: 7, Attributes: &proto.Attr{}}, nil
				}).Maybe()

			fh, st := open(NewBackendClient(client, "vol"))
			s.Require().Equal(proto.FsError_FS_OK, st)
			h := fh.(*walHandle).leaf.state.Load()
			s.Equal(session{id: "A", epoch: "epoch-1"}, session{id: h.sessionID, epoch: h.epoch})
		})
	}
}
