package controller

import (
	"context"
	"strings"
	"syscall"
	"testing"
	"time"

	mockservice "go.gmountie.dev/gmountie/internal/mocks/pkg/server/service"
	vfsmock "go.gmountie.dev/gmountie/internal/mocks/pkg/server/vfs"
	"go.gmountie.dev/gmountie/pkg/proto"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/metrics"
	"go.gmountie.dev/gmountie/pkg/server/service"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recordingWriter records every Write call. It is wired into the bench's
// MockFile via mockFile.EXPECT().Write(...).RunAndReturn(writer.Write), so
// only the Write hook is exercised during these tests.
type recordingWriter struct {
	writes []writeOp
	status syscall.Errno
}

type writeOp struct {
	data   []byte
	offset int64
}

func (r *recordingWriter) Write(data []byte, off int64) (uint32, syscall.Errno) {
	// Copy data — the controller is allowed to reuse the underlying buffer
	// across iterations, but unit assertions need a stable snapshot.
	dup := make([]byte, len(data))
	copy(dup, data)
	r.writes = append(r.writes, writeOp{data: dup, offset: off})
	if r.status != fuse.OK {
		return 0, r.status
	}
	return uint32(len(data)), fuse.OK
}

type WriteSuite struct {
	suite.Suite
	server     *RpcFileServerImpl
	fsService  *mockservice.MockVolumeService
	sessionMgr service.SessionManager
	sessionID  string
	bus        serverio.EventBus
}

func (s *WriteSuite) SetupTest() {
	s.fsService = new(mockservice.MockVolumeService)
	s.sessionMgr = service.NewSessionManager(service.SessionManagerOptions{})
	sid, err := s.sessionMgr.Create("test-user", "")
	s.Require().NoError(err)
	s.sessionID = sid
	s.bus = serverio.NewLocalEventBus(serverio.EventBusOptions{BufferSize: 16})
	s.server = NewRpcFileServer(s.fsService, s.sessionMgr, metrics.NewMetrics(), 1<<20, s.bus, nil)
}

func (s *WriteSuite) TearDownTest() {
	_ = s.sessionMgr.Stop(context.Background())
	s.bus.Close()
}

// registerWriter pre-loads the session with a recording write sink and
// returns the (fd, writer) pair.
func (s *WriteSuite) registerWriter() (uint64, *recordingWriter) {
	mockFs := new(vfsmock.MockFileSystem)
	mockFile := new(vfsmock.MockFile)
	s.fsService.On("GetVolumeFileSystem", "testVolume").Return(mockFs, nil).Maybe()
	mockFs.EXPECT().GetAttr(mock.Anything, "/test/path", mock.Anything).Return(&fuse.Attr{}, fuse.OK).Maybe()
	writer := &recordingWriter{status: fuse.OK}
	mockFile.EXPECT().
		Write(mock.Anything, mock.AnythingOfType("int64")).
		RunAndReturn(writer.Write).Maybe()
	mockFile.EXPECT().Release().Return().Maybe()
	sess, _ := s.sessionMgr.Get(s.sessionID)
	return sess.RegisterFile("testVolume", "/test/path", mockFile), writer
}

func (s *WriteSuite) TestWrite_WritesAtOffset() {
	fd, writer := s.registerWriter()
	data := []byte("hello world")

	request := &proto.WriteRequest{
		Volume:    "testVolume",
		Fd:        fd,
		SessionId: s.sessionID,
		RequestId: "req-single",
		Offset:    42,
		Data:      data,
	}

	reply, err := s.server.Write(testAuthedCtx("test-user"), request)
	s.Require().NoError(err)
	s.Assert().Equal(uint32(len(data)), reply.Written)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
	s.Require().Len(writer.writes, 1)
	s.Assert().Equal(data, writer.writes[0].data)
	s.Assert().Equal(int64(42), writer.writes[0].offset)
}

func (s *WriteSuite) TestWrite_DuplicateRequestIDReturnsCachedReply() {
	fd, writer := s.registerWriter()
	original := []byte("first-write-data")
	replay := []byte("totally-different-bytes-that-must-NOT-land")

	write := func(data []byte) *proto.WriteReply {
		reply, err := s.server.Write(testAuthedCtx("test-user"), &proto.WriteRequest{
			Volume: "testVolume", Fd: fd, SessionId: s.sessionID, RequestId: "req-dup", Data: data,
		})
		s.Require().NoError(err)
		return reply
	}
	first := write(original)
	second := write(replay)
	s.Assert().Equal(first.Written, second.Written, "cached Written must be returned")
	s.Assert().Equal(first.Status, second.Status, "cached Status must be returned")

	// The replay's bytes must NOT have hit the backing file.
	s.Require().Len(writer.writes, 1, "duplicate request must not produce additional Write calls")
	s.Assert().Equal(original, writer.writes[0].data)
}

func (s *WriteSuite) TestWrite_BadRequestIDRefused() {
	fd, writer := s.registerWriter()
	for name, id := range map[string]string{"empty": "", "too long": strings.Repeat("x", maxClientID+1)} {
		s.Run(name, func() {
			_, err := s.server.Write(testAuthedCtx("test-user"), &proto.WriteRequest{
				Volume: "testVolume", Fd: fd, SessionId: s.sessionID, RequestId: id, Data: []byte("x"),
			})
			s.Equal(codes.InvalidArgument, status.Code(err))
		})
	}
	s.Empty(writer.writes)
}

func (s *WriteSuite) TestWrite_UnknownFdRefused() {
	fd, writer := s.registerWriter()
	for name, r := range map[string]*proto.WriteRequest{
		"no fd":        {Volume: "testVolume", SessionId: s.sessionID, RequestId: "r1"},
		"other volume": {Volume: "otherVolume", Fd: fd, SessionId: s.sessionID, RequestId: "r2"},
	} {
		s.Run(name, func() {
			_, err := s.server.Write(testAuthedCtx("test-user"), r)
			s.Equal(codes.NotFound, status.Code(err))
		})
	}
	s.Empty(writer.writes)
}

// TestWrite_NoSubscribers_SkipsVersionStatAndEmit: with nobody subscribed to
// the volume, a successful Write must skip versionAfterPath entirely — no
// GetVolumeFileSystem lookup, no GetAttr (each Write otherwise pays an
// openat2+fstatat+close on the path) — and emit nothing. The fd is registered
// by hand instead of via registerWriter so the GetVolumeFileSystem/GetAttr
// stubs are ABSENT: the strict mocks fail on any unexpected call.
func (s *WriteSuite) TestWrite_NoSubscribers_SkipsVersionStatAndEmit() {
	spy := &spyBus{EventBus: s.bus}
	server := NewRpcFileServer(s.fsService, s.sessionMgr, metrics.NewMetrics(), 1<<20, spy, nil)

	mockFile := new(vfsmock.MockFile)
	writer := &recordingWriter{status: fuse.OK}
	mockFile.EXPECT().
		Write(mock.Anything, mock.AnythingOfType("int64")).
		RunAndReturn(writer.Write).Once()
	mockFile.EXPECT().Release().Return().Maybe()
	sess, _ := s.sessionMgr.Get(s.sessionID)
	fd := sess.RegisterFile("testVolume", "/test/path", mockFile)

	request := &proto.WriteRequest{
		Volume:    "testVolume",
		Fd:        fd,
		SessionId: s.sessionID,
		RequestId: "req-nosub",
		Offset:    0,
		Data:      []byte("payload"),
	}

	reply, err := server.Write(testAuthedCtx("test-user"), request)
	s.Require().NoError(err)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
	s.Require().Len(writer.writes, 1, "the write itself must still land")
	s.EqualValues(0, spy.emits.Load(), "no subscribers → no emit")
	s.fsService.AssertNotCalled(s.T(), "GetVolumeFileSystem", mock.Anything)
}

// TestWrite_WithSubscriber_EmitsVersionFromStat pins the subscribed path: the
// post-write versionAfterPath stat happens exactly once and the event carries
// the non-zero version it produced.
func (s *WriteSuite) TestWrite_WithSubscriber_EmitsVersionFromStat() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	mockFile := new(vfsmock.MockFile)
	attr := &fuse.Attr{Ino: 9, Size: 7, Mtime: 1700000000}
	s.fsService.On("GetVolumeFileSystem", "testVolume").Return(mockFs, nil).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/test/path", mock.Anything).Return(attr, fuse.OK).Once()
	writer := &recordingWriter{status: fuse.OK}
	mockFile.EXPECT().
		Write(mock.Anything, mock.AnythingOfType("int64")).
		RunAndReturn(writer.Write).Once()
	mockFile.EXPECT().Release().Return().Maybe()
	sess, _ := s.sessionMgr.Get(s.sessionID)
	fd := sess.RegisterFile("testVolume", "/test/path", mockFile)

	request := &proto.WriteRequest{
		Volume:    "testVolume",
		Fd:        fd,
		SessionId: s.sessionID,
		RequestId: "req-sub",
		Offset:    0,
		Data:      []byte("payload"),
	}

	reply, err := s.server.Write(testAuthedCtx("test-user"), request)
	s.Require().NoError(err)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)

	select {
	case ev := <-events:
		s.Equal(serverio.KindMutated, ev.Kind)
		s.Equal("/test/path", ev.Path)
		s.NotZero(ev.NewVersion, "subscribed path must seed the event from a fresh stat")
		s.Equal(serverio.VersionFromAttr(attr), ev.NewVersion)
	case <-time.After(time.Second):
		s.FailNow("Write with a subscriber did not emit a KindMutated event within 1s")
	}
	mockFs.AssertExpectations(s.T()) // GetAttr .Once(): the stat still happens when someone listens
}

func TestWriteSuite(t *testing.T) {
	suite.Run(t, new(WriteSuite))
}
