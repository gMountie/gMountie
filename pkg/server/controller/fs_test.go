package controller

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	mockservice "go.gmountie.dev/gmountie/internal/mocks/pkg/server/service"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"

	"go.gmountie.dev/gmountie/pkg/proto"

	vfsmock "go.gmountie.dev/gmountie/internal/mocks/pkg/server/vfs"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type RpcServerTestSuite struct {
	suite.Suite
	server     *RpcServerImpl
	fsService  *mockservice.MockVolumeService
	sessionMgr service.SessionManager
	sessionID  string
	bus        serverio.EventBus
}

func (s *RpcServerTestSuite) SetupTest() {
	s.fsService = new(mockservice.MockVolumeService)
	// Default permissive stub for ResolveIdentity — attr-returning handlers
	// now consult it to fill Owner.user_name/group_name. Individual tests
	// that care about the names can override via .On("ResolveIdentity", ...).
	s.fsService.On("ResolveIdentity", mock.Anything, mock.Anything, mock.Anything).
		Return(service.Identity{}, nil).Maybe()
	s.sessionMgr = service.NewSessionManager(service.SessionManagerOptions{})
	sid, err := s.sessionMgr.Create("test-user", "")
	s.Require().NoError(err)
	s.sessionID = sid
	s.bus = serverio.NewLocalEventBus(serverio.EventBusOptions{BufferSize: 16})
	s.server = NewGrpcServer(s.fsService, s.sessionMgr, s.bus, nil, nil, nil, nil)
}

func (s *RpcServerTestSuite) TearDownTest() {
	_ = s.sessionMgr.Stop(context.Background())
	s.bus.Close()
}

func (s *RpcServerTestSuite) TestGetAttr() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := context.Background()
	mockFs.EXPECT().GetAttr(mock.Anything, "/test/path", mock.Anything).Return(&fuse.Attr{}, fuse.OK)

	// Test.
	request := &proto.GetAttrRequest{Volume: "testVolume", Path: "/test/path", Caller: CreateCaller(0, 0, 0)}
	reply, err := s.server.GetAttr(ctx, request)

	// Verify.
	s.Require().NoError(err)
	s.Assert().NotNil(reply)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
}

func (s *RpcServerTestSuite) TestMkdir() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := testAuthedCtx("test-user")
	mockFs.EXPECT().Mkdir(mock.Anything, "/test/path", uint32(0), mock.Anything).Return(fuse.OK)
	mockFs.EXPECT().GetAttr(mock.Anything, "/test/path", mock.Anything).Return(&fuse.Attr{}, fuse.OK).Maybe()

	// Test.
	request := &proto.MkdirRequest{
		Volume: "testVolume", Path: "/test/path", Mode: 0,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID,
		RequestId: "test-req-mkdir",
	}
	reply, err := s.server.Mkdir(ctx, request)

	// Verify.
	s.Require().NoError(err)
	s.Assert().NotNil(reply)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
}

func (s *RpcServerTestSuite) TestRmdir() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := testAuthedCtx("test-user")
	mockFs.EXPECT().Rmdir(mock.Anything, "/test/path", mock.Anything).Return(fuse.OK)

	// Test.
	request := &proto.RmdirRequest{
		Volume: "testVolume", Path: "/test/path",
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID,
		RequestId: "test-req-rmdir",
	}
	reply, err := s.server.Rmdir(ctx, request)

	// Verify.
	s.Require().NoError(err)
	s.Assert().NotNil(reply)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
}

func (s *RpcServerTestSuite) TestRename() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := testAuthedCtx("test-user")
	mockFs.EXPECT().Rename(mock.Anything, "/old/path", "/new/path", mock.Anything).Return(fuse.OK)
	mockFs.EXPECT().GetAttr(mock.Anything, "/new/path", mock.Anything).Return(&fuse.Attr{}, fuse.OK).Maybe()

	// Test.
	request := &proto.RenameRequest{
		Volume: "testVolume", OldName: "/old/path", NewName: "/new/path",
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID,
		RequestId: "test-req-rename",
	}
	reply, err := s.server.Rename(ctx, request)

	// Verify.
	s.Require().NoError(err)
	s.Assert().NotNil(reply)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
}

// A rename re-points fds open under the old name (the file itself, or one
// beneath a renamed directory): their later fd-op events and arbitration
// must name the new path. A failed rename leaves them alone.
func (s *RpcServerTestSuite) TestRenameRepointsOpenFds() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Rename(mock.Anything, "d", "e", mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().Rename(mock.Anything, "e/f", "g", mock.Anything).Return(fuse.EACCES).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, mock.Anything, mock.Anything).Return(&fuse.Attr{}, fuse.OK).Maybe()
	sess, err := s.sessionMgr.Get(s.sessionID)
	s.Require().NoError(err)
	fd := sess.RegisterFile("testVolume", "d/f", vfs.DefaultFile{})
	path := func() string {
		e, ok := sess.GetFile(fd)
		s.Require().True(ok)
		return e.Path()
	}
	rename := func(oldName, newName, reqID string) {
		_, err := s.server.Rename(testAuthedCtx("test-user"), &proto.RenameRequest{
			Volume: "testVolume", OldName: oldName, NewName: newName,
			Caller: CreateCaller(0, 0, 0), SessionId: s.sessionID, RequestId: reqID,
		})
		s.Require().NoError(err)
	}

	rename("d", "e", "rn-1")
	s.Equal("e/f", path())
	rename("e/f", "g", "rn-2")
	s.Equal("e/f", path(), "a failed rename must not move the fd")
}

func (s *RpcServerTestSuite) TestStatFs() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := context.Background()
	mockFs.EXPECT().StatFs(mock.Anything, "/test/path").Return(&fuse.StatfsOut{})

	// Test.
	request := &proto.StatFsRequest{Volume: "testVolume", Path: "/test/path"}
	reply, err := s.server.StatFs(ctx, request)

	// Verify.
	s.Require().NoError(err)
	s.Assert().NotNil(reply)
}

func (s *RpcServerTestSuite) TestStatFs_NilReplyReturnsError() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := context.Background()
	mockFs.EXPECT().StatFs(mock.Anything, "/test/path").Return(nil)

	// Test.
	request := &proto.StatFsRequest{Volume: "testVolume", Path: "/test/path"}
	reply, err := s.server.StatFs(ctx, request)

	// Verify.
	s.Require().Error(err)
	s.Equal(codes.NotFound, status.Code(err))
	s.Nil(reply)
}

func (s *RpcServerTestSuite) TestUnlink() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := testAuthedCtx("test-user")
	mockFs.EXPECT().Unlink(mock.Anything, "/test/path", mock.Anything).Return(fuse.OK)

	// Test.
	request := &proto.UnlinkRequest{
		Volume: "testVolume", Path: "/test/path",
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID,
		RequestId: "test-req-unlink",
	}
	reply, err := s.server.Unlink(ctx, request)

	// Verify.
	s.Require().NoError(err)
	s.Assert().NotNil(reply)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
}

func (s *RpcServerTestSuite) TestAccess() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := context.Background()
	mockFs.EXPECT().Access(mock.Anything, "/test/path", uint32(0), mock.Anything).Return(fuse.OK)

	// Test.
	request := &proto.AccessRequest{Volume: "testVolume", Path: "/test/path", Mode: 0, Caller: CreateCaller(0, 0, 0)}
	reply, err := s.server.Access(ctx, request)

	// Verify.
	s.Require().NoError(err)
	s.Assert().NotNil(reply)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
}

// TestGetAttrBindsRequestIdentity asserts a path-op handler resolves its FS via
// BindIdentity, forwarding the request's exact volume and caller.
func (s *RpcServerTestSuite) TestGetAttrBindsRequestIdentity() {
	mockFs := new(vfsmock.MockFileSystem)
	caller := CreateCaller(1001, 2000, 4242)

	var gotVolume string
	var gotCaller *service.Caller
	s.fsService.EXPECT().
		BindIdentity(mock.Anything, "testVolume", mock.Anything).
		Run(func(_ context.Context, volume string, c *service.Caller) {
			gotVolume = volume
			gotCaller = c
		}).
		Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().GetAttr(mock.Anything, "/test/path", mock.Anything).Return(&fuse.Attr{}, fuse.OK)

	request := &proto.GetAttrRequest{Volume: "testVolume", Path: "/test/path", Caller: caller}
	_, err := s.server.GetAttr(context.Background(), request)

	s.Require().NoError(err)
	s.Assert().Equal("testVolume", gotVolume)
	s.Require().NotNil(gotCaller)
	// The handler must forward the request caller's exact POSIX identity,
	// translated to the domain type at the boundary.
	s.Assert().Equal(uint32(1001), gotCaller.Uid)
	s.Assert().Equal(uint32(2000), gotCaller.Gid)
	s.Assert().Equal(uint32(4242), gotCaller.Pid)
}

func (s *RpcServerTestSuite) TestGetXAttr() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := context.Background()
	mockFs.EXPECT().GetXAttr(mock.Anything, "/test/path", "attribute", mock.Anything).Return([]byte("data"), fuse.OK)

	// Test.
	request := &proto.GetXAttrRequest{Volume: "testVolume", Path: "/test/path", Attribute: "attribute", Caller: CreateCaller(0, 0, 0)}
	reply, err := s.server.GetXAttr(ctx, request)

	// Verify.
	s.Require().NoError(err)
	s.Assert().NotNil(reply)
	s.Assert().Equal(proto.FsError_FS_OK, reply.Status)
}

func (s *RpcServerTestSuite) TestMkdirEmptyRequestIDFails() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)

	request := &proto.MkdirRequest{
		Volume: "testVolume", Path: "/p", Mode: 0,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID,
		RequestId: "",
	}
	_, err := s.server.Mkdir(testAuthedCtx("test-user"), request)
	s.Require().Error(err)
	st, ok := status.FromError(err)
	s.Require().True(ok)
	s.Assert().Equal(codes.InvalidArgument, st.Code())
}

func (s *RpcServerTestSuite) TestMkdirDuplicateRequestIDReturnsCachedReply() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Mkdir(mock.Anything, "/p", uint32(0), mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/p", mock.Anything).Return(&fuse.Attr{}, fuse.OK).Maybe()

	request := &proto.MkdirRequest{
		Volume: "testVolume", Path: "/p", Mode: 0,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID,
		RequestId: "dup-req-mkdir",
	}
	r1, err := s.server.Mkdir(testAuthedCtx("test-user"), request)
	s.Require().NoError(err)

	r2, err := s.server.Mkdir(testAuthedCtx("test-user"), request)
	s.Require().NoError(err)
	s.Assert().Equal(r1.Status, r2.Status, "duplicate request_id must return the cached reply")
}

func (s *RpcServerTestSuite) TestMkdirUnknownSessionReturnsAborted() {
	request := &proto.MkdirRequest{
		Volume: "testVolume", Path: "/p", Mode: 0,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: "no-such-session",
		RequestId: "req-1",
	}
	_, err := s.server.Mkdir(context.Background(), request)
	s.Require().Error(err)
	s.Assert().Equal(codes.Aborted, status.Code(err))
}

func (s *RpcServerTestSuite) TestUnlinkEmitsDeletedEvent() {
	// Setup: subscribe before the call.
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Unlink(mock.Anything, "/test/path", mock.Anything).Return(fuse.OK)

	// Act.
	request := &proto.UnlinkRequest{
		Volume:    "testVolume",
		Path:      "/test/path",
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID,
		RequestId: "test-req-unlink-emit",
	}
	reply, err := s.server.Unlink(testAuthedCtx("test-user"), request)
	s.Require().NoError(err)
	s.Require().Equal(proto.FsError_FS_OK, reply.Status)

	// Assert: event must arrive promptly.
	select {
	case ev := <-events:
		s.Assert().Equal(serverio.KindDeleted, ev.Kind)
		s.Assert().Equal("/test/path", ev.Path)
		s.Assert().Equal(uint64(0), ev.NewVersion)
	case <-time.After(time.Second):
		s.FailNow("Unlink did not emit a KindDeleted event within 1s")
	}
}

func (s *RpcServerTestSuite) TestGetAttrIfChanged_NotModified() {
	// Setup. Both GetAttr and GetAttrIfChanged are identity-bound path ops.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := context.Background()

	// Mock GetAttr to return an attr with a specific version.
	attr := &fuse.Attr{
		Ino: 123, Size: 1024, Mode: 0644, Nlink: 1,
		Owner: fuse.Owner{Uid: 0, Gid: 0},
	}
	mockFs.EXPECT().GetAttr(mock.Anything, "/existing.bin", mock.Anything).Return(attr, fuse.OK)

	// First call GetAttr to learn the version.
	getAttrReq := &proto.GetAttrRequest{
		Volume: "testVolume",
		Path:   "/existing.bin",
		Caller: CreateCaller(0, 0, 0),
	}
	getAttrReply, err := s.server.GetAttr(ctx, getAttrReq)
	s.Require().NoError(err)
	s.Require().NotNil(getAttrReply.Attributes)
	knownVersion := getAttrReply.Attributes.Version
	s.Require().NotZero(knownVersion)

	// Now call GetAttrIfChanged with that known version.
	// We need another mock for the second GetAttr call in GetAttrIfChanged.
	mockFs.EXPECT().GetAttr(mock.Anything, "/existing.bin", mock.Anything).Return(attr, fuse.OK)

	request := &proto.GetAttrIfChangedRequest{
		Volume:       "testVolume",
		Path:         "/existing.bin",
		KnownVersion: knownVersion,
	}
	reply, err := s.server.GetAttrIfChanged(ctx, request)
	s.Require().NoError(err)
	s.Assert().True(reply.NotModified)
	s.Assert().Nil(reply.Attrs)
}

func (s *RpcServerTestSuite) TestGetAttrIfChanged_Changed() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := context.Background()

	attr := &fuse.Attr{
		Ino: 456, Size: 2048, Mode: 0644, Nlink: 1,
		Owner: fuse.Owner{Uid: 0, Gid: 0},
	}
	mockFs.EXPECT().GetAttr(mock.Anything, "/existing.bin", mock.Anything).Return(attr, fuse.OK)

	// Call with a version that does not match the current version.
	request := &proto.GetAttrIfChangedRequest{
		Volume:       "testVolume",
		Path:         "/existing.bin",
		KnownVersion: 999,
	}
	reply, err := s.server.GetAttrIfChanged(ctx, request)
	s.Require().NoError(err)
	s.Assert().False(reply.NotModified)
	s.Require().NotNil(reply.Attrs)
	s.Assert().NotZero(reply.Attrs.Version)
	s.Assert().Equal(uint64(456), reply.Attrs.Ino)
}

func (s *RpcServerTestSuite) TestGetAttrIfChanged_ENOENT() {
	// Setup.
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	ctx := context.Background()

	mockFs.EXPECT().GetAttr(mock.Anything, "/no-such.bin", mock.Anything).Return((*fuse.Attr)(nil), fuse.ENOENT)

	// Call with a non-existent path.
	request := &proto.GetAttrIfChangedRequest{
		Volume:       "testVolume",
		Path:         "/no-such.bin",
		KnownVersion: 0,
	}
	reply, err := s.server.GetAttrIfChanged(ctx, request)
	s.Require().Error(err)
	st, ok := status.FromError(err)
	s.Require().True(ok)
	s.Assert().Equal(codes.NotFound, st.Code())
	_ = reply
}

// TestGetAttrIfChanged_PassesWireCaller verifies the protective property of
// the spec §11 follow-up: the wire Caller flows into BindIdentity (and thus
// into the resolver's passthrough path), instead of nil — which previously
// would have squashed every cache-revalidation stat to anon. Mapped modes
// still ignore Caller and use the ctx principal; this test asserts the wire
// is plumbed, not the mapping mode itself.
func (s *RpcServerTestSuite) TestGetAttrIfChanged_PassesWireCaller() {
	mockFs := new(vfsmock.MockFileSystem)
	wireCaller := CreateCaller(1234, 5678, 0)
	// BindIdentity receives the wire caller translated to the domain type.
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", CallerFromProto(wireCaller)).Return(mockFs, service.Identity{}, nil).Once()

	attr := &fuse.Attr{Ino: 1, Size: 1, Mode: 0o644, Nlink: 1}
	mockFs.EXPECT().GetAttr(mock.Anything, "/x.bin", mock.Anything).Return(attr, fuse.OK)

	_, err := s.server.GetAttrIfChanged(context.Background(), &proto.GetAttrIfChangedRequest{
		Volume:       "testVolume",
		Path:         "/x.bin",
		KnownVersion: 0,
		Caller:       wireCaller,
	})
	s.Require().NoError(err)
	s.fsService.AssertExpectations(s.T()) // BindIdentity was called with the wire Caller
}

// ----- SetAttr (single-RPC attribute application) -----

func (s *RpcServerTestSuite) TestSetAttr_SizeOnly() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 7, Size: 128, Mode: 0o644, Nlink: 1, Mtime: 1700000000}
	mockFs.EXPECT().Truncate(mock.Anything, "/f", uint64(128), mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(attr, fuse.OK).Once()

	reply, err := s.server.SetAttr(testAuthedCtx("test-user"), &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid: fuse.FATTR_SIZE, Size: 128,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-size",
	})
	s.Require().NoError(err)
	s.Require().Equal(proto.FsError_FS_OK, reply.Status)
	// Reply attrs must match what a trailing GetAttr would have returned —
	// the client uses them instead of issuing its own stat.
	s.Require().NotNil(reply.Attributes)
	s.Equal(uint64(7), reply.Attributes.Ino)
	s.Equal(uint64(128), reply.Attributes.Size)
	s.Equal(serverio.VersionFromAttr(attr), reply.Attributes.Version)
	mockFs.AssertExpectations(s.T())
}

func (s *RpcServerTestSuite) TestSetAttr_MultiFieldAppliesAll() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mtime := time.Unix(1577836800, 42)
	mockFs.EXPECT().Truncate(mock.Anything, "/f", uint64(64), mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().Chmod(mock.Anything, "/f", uint32(0o600), mock.Anything).Return(fuse.OK).Once()
	// ATIME valid bit is unset, so atime must be passed as nil (UTIME_OMIT)
	// even though the request carries an Atime payload.
	mockFs.EXPECT().Utimens(mock.Anything, "/f", (*time.Time)(nil), &mtime, mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(&fuse.Attr{Ino: 1, Size: 64}, fuse.OK).Once()

	reply, err := s.server.SetAttr(testAuthedCtx("test-user"), &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid: fuse.FATTR_SIZE | fuse.FATTR_MODE | fuse.FATTR_MTIME,
		Size:  64, Mode: 0o600,
		Atime:     &proto.FileTime{Sec: 9999, Nsec: 0}, // bit unset — must be ignored
		Mtime:     &proto.FileTime{Sec: 1577836800, Nsec: 42},
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-multi",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
	s.NotNil(reply.Attributes)
	mockFs.AssertExpectations(s.T()) // every requested field was applied exactly once
}

func (s *RpcServerTestSuite) TestSetAttr_StopsAtFirstFailure() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Truncate(mock.Anything, "/f", uint64(0), mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().Chmod(mock.Anything, "/f", uint32(0o600), mock.Anything).Return(fuse.EPERM).Once()
	// No Chown/Utimens/GetAttr expectations: applying anything after the
	// failed chmod (or statting for reply attrs) fails the test via the
	// strict mock.

	reply, err := s.server.SetAttr(testAuthedCtx("test-user"), &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid: fuse.FATTR_SIZE | fuse.FATTR_MODE | fuse.FATTR_UID | fuse.FATTR_GID | fuse.FATTR_MTIME,
		Size:  0, Mode: 0o600, Uid: 1, Gid: 1,
		Mtime:     &proto.FileTime{Sec: 1, Nsec: 0},
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-stop",
	})
	s.Require().NoError(err, "fs failures travel in-band, not as RPC errors")
	s.Equal(proto.FsError_FS_EPERM, reply.Status)
	s.Nil(reply.Attributes)

	// The truncate before the failing chmod DID mutate the file, so client
	// caches must still be invalidated — version 0 forces revalidation.
	select {
	case ev := <-events:
		s.Equal(serverio.KindMutated, ev.Kind)
		s.Equal("/f", ev.Path)
		s.Equal(uint64(0), ev.NewVersion)
	case <-time.After(time.Second):
		s.FailNow("partially-applied SetAttr must still emit a KindMutated event")
	}
	mockFs.AssertExpectations(s.T())
}

func (s *RpcServerTestSuite) TestSetAttr_FirstStepFailureEmitsNothing() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Truncate(mock.Anything, "/f", uint64(0), mock.Anything).Return(fuse.EACCES).Once()

	reply, err := s.server.SetAttr(testAuthedCtx("test-user"), &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid: fuse.FATTR_SIZE | fuse.FATTR_MODE,
		Size:  0, Mode: 0o600,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-fail-first",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_EACCES, reply.Status)

	// Nothing was applied — no mutation event may fire. Emission is
	// synchronous (buffered channel push inside the handler), so a
	// non-blocking read after the call is conclusive.
	select {
	case ev := <-events:
		s.FailNowf("unexpected event", "no mutation happened, got %+v", ev)
	default:
	}
	mockFs.AssertExpectations(s.T())
}

// TestSetAttr_NoBitsIsReadOnly asserts the Valid=0 contract: when no FATTR_*
// bits are set, the handler is a pure read — it calls GetAttr once for the
// reply attrs, returns fuse.OK, and calls no mutation methods (Truncate,
// Chmod, Chown, Utimens) and emits no event (nothing mutated).
func (s *RpcServerTestSuite) TestSetAttr_NoBitsIsReadOnly() {
	// Subscribe first so any spurious event would be caught.
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 42, Size: 256, Mode: 0o644, Nlink: 1, Mtime: 1700000000}
	// Exactly one GetAttr call for the reply attrs — no mutation expectations
	// registered, so the strict mock will fail if any are made.
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(attr, fuse.OK).Once()

	reply, err := s.server.SetAttr(testAuthedCtx("test-user"), &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid:     0, // no bits set
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-nobits",
	})
	s.Require().NoError(err)
	s.Require().Equal(proto.FsError_FS_OK, reply.Status)
	s.Require().NotNil(reply.Attributes)
	s.Equal(uint64(42), reply.Attributes.Ino)
	s.Equal(uint64(256), reply.Attributes.Size)

	// No mutation event may fire — nothing was changed.
	select {
	case ev := <-events:
		s.FailNowf("unexpected event", "Valid=0 must not emit any event, got %+v", ev)
	default:
	}
	mockFs.AssertExpectations(s.T()) // absence proof: no Truncate/Chmod/Chown/Utimens called
}

func (s *RpcServerTestSuite) TestSetAttr_UidOnlyResolvesGidFromStat() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 3, Owner: fuse.Owner{Uid: 500, Gid: 2000}}
	// One stat resolves the unset gid half; a second serves the reply attrs.
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(attr, fuse.OK).Times(2)
	mockFs.EXPECT().Chown(mock.Anything, "/f", uint32(1000), uint32(2000), mock.Anything).Return(fuse.OK).Once()

	reply, err := s.server.SetAttr(testAuthedCtx("test-user"), &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid:     fuse.FATTR_UID,
		Uid:       1000,
		Gid:       9999, // GID bit unset — must come from the stat, not the wire
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-uid-only",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
	mockFs.AssertExpectations(s.T()) // Chown received the stat's gid 2000
}

func (s *RpcServerTestSuite) TestSetAttr_GidOnlyResolvesUidFromStat() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 3, Owner: fuse.Owner{Uid: 500, Gid: 2000}}
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(attr, fuse.OK).Times(2)
	mockFs.EXPECT().Chown(mock.Anything, "/f", uint32(500), uint32(3000), mock.Anything).Return(fuse.OK).Once()

	reply, err := s.server.SetAttr(testAuthedCtx("test-user"), &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid:     fuse.FATTR_GID,
		Uid:       9999, // UID bit unset — must come from the stat, not the wire
		Gid:       3000,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-gid-only",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
	mockFs.AssertExpectations(s.T()) // Chown received the stat's uid 500
}

func (s *RpcServerTestSuite) TestSetAttr_IdempotentReplay() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 9, Size: 32, Mtime: 1700000000}
	mockFs.EXPECT().Truncate(mock.Anything, "/f", uint64(32), mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(attr, fuse.OK).Once()

	req := &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid: fuse.FATTR_SIZE, Size: 32,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-replay",
	}
	r1, err := s.server.SetAttr(testAuthedCtx("test-user"), req)
	s.Require().NoError(err)
	r2, err := s.server.SetAttr(testAuthedCtx("test-user"), req)
	s.Require().NoError(err)
	s.Equal(r1.Status, r2.Status)
	s.Require().NotNil(r2.Attributes)
	s.Equal(r1.Attributes.Version, r2.Attributes.Version, "replay must return the cached reply")
	mockFs.AssertExpectations(s.T()) // .Once() on Truncate+GetAttr proves the replay was deduped
}

func (s *RpcServerTestSuite) TestSetAttr_EmitsMutatedSeededFromReplyStat() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 11, Size: 5, Mtime: 1700000000}
	mockFs.EXPECT().Chmod(mock.Anything, "/f", uint32(0o640), mock.Anything).Return(fuse.OK).Once()
	// ONE stat total: the reply-attrs GetAttr also seeds the event version —
	// the handler must not re-stat via versionAfter.
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(attr, fuse.OK).Once()

	reply, err := s.server.SetAttr(testAuthedCtx("test-user"), &proto.SetAttrRequest{
		Volume: "testVolume", Path: "/f",
		Valid: fuse.FATTR_MODE, Mode: 0o640,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-setattr-emit",
	})
	s.Require().NoError(err)
	s.Require().Equal(proto.FsError_FS_OK, reply.Status)

	select {
	case ev := <-events:
		s.Equal(serverio.KindMutated, ev.Kind)
		s.Equal("/f", ev.Path)
		s.NotZero(ev.NewVersion)
		s.Equal(serverio.VersionFromAttr(attr), ev.NewVersion)
	case <-time.After(time.Second):
		s.FailNow("SetAttr did not emit a KindMutated event within 1s")
	}
	mockFs.AssertExpectations(s.T()) // GetAttr .Once(): no extra stat beyond the reply attrs
}

func (s *RpcServerTestSuite) TestReadlink() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Readlink(mock.Anything, "/link", mock.Anything).Return("real.txt", fuse.OK)

	reply, err := s.server.Readlink(context.Background(), &proto.ReadlinkRequest{
		Volume: "testVolume",
		Caller: CreateCaller(0, 0, 0),
		Path:   "/link",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
	s.Equal("real.txt", reply.Target)
}

func (s *RpcServerTestSuite) TestSymlink() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Symlink(mock.Anything, "../target", "/link", mock.Anything).Return(fuse.OK)
	mockFs.EXPECT().GetAttr(mock.Anything, "/link", mock.Anything).Return(&fuse.Attr{}, fuse.OK).Maybe()

	reply, err := s.server.Symlink(testAuthedCtx("test-user"), &proto.SymlinkRequest{
		Volume:    "testVolume",
		Caller:    CreateCaller(0, 0, 0),
		Target:    "../target",
		LinkPath:  "/link",
		SessionId: s.sessionID,
		RequestId: "test-req-symlink",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
}

// TestMkdir_ReplyAttrsFromSingleTrailingStat pins the create-style contract:
// ONE GetAttr serves both reply.Attributes and the MUTATED event seed. The
// .Once() on GetAttr is the no-double-stat proof — the old mutateEmit path
// would stat a second time via versionAfter and fail the strict mock.
func (s *RpcServerTestSuite) TestMkdir_ReplyAttrsFromSingleTrailingStat() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 21, Mode: fuse.S_IFDIR | 0o755, Nlink: 2, Mtime: 1700000000}
	mockFs.EXPECT().Mkdir(mock.Anything, "/d", uint32(0o755), mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/d", mock.Anything).Return(attr, fuse.OK).Once()

	reply, err := s.server.Mkdir(testAuthedCtx("test-user"), &proto.MkdirRequest{
		Volume: "testVolume", Path: "/d", Mode: 0o755,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-mkdir-attrs",
	})
	s.Require().NoError(err)
	s.Require().Equal(proto.FsError_FS_OK, reply.Status)
	// Reply attrs must match what a trailing GetAttr would have returned —
	// the client uses them instead of issuing its own stat.
	s.Require().NotNil(reply.Attributes)
	s.Equal(uint64(21), reply.Attributes.Ino)
	s.Equal(fuse.S_IFDIR|uint32(0o755), reply.Attributes.Mode)
	s.Equal(serverio.VersionFromAttr(attr), reply.Attributes.Version)

	// The event must be seeded from the SAME stat.
	select {
	case ev := <-events:
		s.Equal(serverio.KindMutated, ev.Kind)
		s.Equal("/d", ev.Path)
		s.Equal(serverio.VersionFromAttr(attr), ev.NewVersion)
	case <-time.After(time.Second):
		s.FailNow("Mkdir did not emit a KindMutated event within 1s")
	}
	mockFs.AssertExpectations(s.T()) // GetAttr .Once(): no second stat
}

// TestMkdir_TrailingStatFailureStillOK: the mkdir succeeded, so a failed
// trailing stat must NOT fail the RPC — Status stays OK, Attributes stay nil
// and the event carries version 0 so clients revalidate via GetAttrIfChanged.
func (s *RpcServerTestSuite) TestMkdir_TrailingStatFailureStillOK() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Mkdir(mock.Anything, "/d", uint32(0o700), mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/d", mock.Anything).Return(nil, fuse.EIO).Once()

	reply, err := s.server.Mkdir(testAuthedCtx("test-user"), &proto.MkdirRequest{
		Volume: "testVolume", Path: "/d", Mode: 0o700,
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-mkdir-statfail",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status, "mkdir succeeded; the stat failure must not surface")
	s.Nil(reply.Attributes)

	select {
	case ev := <-events:
		s.Equal(serverio.KindMutated, ev.Kind)
		s.Equal("/d", ev.Path)
		s.Equal(uint64(0), ev.NewVersion, "no fresh attr in hand — version 0 forces revalidation")
	case <-time.After(time.Second):
		s.FailNow("Mkdir with failed trailing stat must still emit a KindMutated event")
	}
	mockFs.AssertExpectations(s.T())
}

// TestSymlink_ReplyAttrsFromSingleTrailingStat: same single-stat contract as
// Mkdir, on the LINK's own path (lstat semantics — the confined FS does not
// follow the target).
func (s *RpcServerTestSuite) TestSymlink_ReplyAttrsFromSingleTrailingStat() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 33, Mode: fuse.S_IFLNK | 0o777, Nlink: 1, Size: 9, Mtime: 1700000001}
	mockFs.EXPECT().Symlink(mock.Anything, "../target", "/link", mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/link", mock.Anything).Return(attr, fuse.OK).Once()

	reply, err := s.server.Symlink(testAuthedCtx("test-user"), &proto.SymlinkRequest{
		Volume: "testVolume", Target: "../target", LinkPath: "/link",
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-symlink-attrs",
	})
	s.Require().NoError(err)
	s.Require().Equal(proto.FsError_FS_OK, reply.Status)
	s.Require().NotNil(reply.Attributes)
	s.Equal(uint64(33), reply.Attributes.Ino)
	s.Equal(fuse.S_IFLNK|uint32(0o777), reply.Attributes.Mode)
	s.Equal(serverio.VersionFromAttr(attr), reply.Attributes.Version)

	select {
	case ev := <-events:
		s.Equal(serverio.KindMutated, ev.Kind)
		s.Equal("/link", ev.Path)
		s.Equal(serverio.VersionFromAttr(attr), ev.NewVersion)
	case <-time.After(time.Second):
		s.FailNow("Symlink did not emit a KindMutated event within 1s")
	}
	mockFs.AssertExpectations(s.T()) // GetAttr .Once(): no second stat
}

// TestSymlink_TrailingStatFailureStillOK mirrors the Mkdir partial-failure
// contract: OK status, nil attrs, version-0 event.
func (s *RpcServerTestSuite) TestSymlink_TrailingStatFailureStillOK() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().Symlink(mock.Anything, "t", "/link", mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/link", mock.Anything).Return(nil, fuse.EIO).Once()

	reply, err := s.server.Symlink(testAuthedCtx("test-user"), &proto.SymlinkRequest{
		Volume: "testVolume", Target: "t", LinkPath: "/link",
		Caller:    CreateCaller(0, 0, 0),
		SessionId: s.sessionID, RequestId: "req-symlink-statfail",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
	s.Nil(reply.Attributes)

	select {
	case ev := <-events:
		s.Equal(serverio.KindMutated, ev.Kind)
		s.Equal("/link", ev.Path)
		s.Equal(uint64(0), ev.NewVersion)
	case <-time.After(time.Second):
		s.FailNow("Symlink with failed trailing stat must still emit a KindMutated event")
	}
	mockFs.AssertExpectations(s.T())
}

func (s *RpcServerTestSuite) TestSetXAttr_Happy() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().SetXAttr(mock.Anything, "/f", "user.k", []byte("v"), 0, mock.Anything).Return(fuse.OK)
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(&fuse.Attr{Ino: 1}, fuse.OK).Maybe()

	// Subscribe to assert a mutation event is emitted on success.
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	reply, err := s.server.SetXAttr(testAuthedCtx("test-user"), &proto.SetXAttrRequest{
		Volume: "testVolume", Path: "/f", Attribute: "user.k", Data: []byte("v"),
		SessionId: s.sessionID, RequestId: "req-setx-1",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)

	select {
	case ev := <-events:
		s.Assert().Equal(serverio.KindMutated, ev.Kind)
		s.Assert().Equal("/f", ev.Path)
	case <-time.After(time.Second):
		s.FailNow("SetXAttr did not emit a KindMutated event within 1s")
	}
}

func (s *RpcServerTestSuite) TestSetXAttr_DisallowedNamespace_EPERM() {
	// No BindIdentity expectation: policy must reject BEFORE touching the FS.
	reply, err := s.server.SetXAttr(testAuthedCtx("test-user"), &proto.SetXAttrRequest{
		Volume: "testVolume", Path: "/f", Attribute: "trusted.evil", Data: []byte("v"),
		SessionId: s.sessionID, RequestId: "req-setx-2",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_EPERM, reply.Status)
}

func (s *RpcServerTestSuite) TestSetXAttr_IdempotentReplay() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().SetXAttr(mock.Anything, "/f", "user.k", []byte("v"), 0, mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(&fuse.Attr{Ino: 1}, fuse.OK).Maybe()

	req := &proto.SetXAttrRequest{
		Volume: "testVolume", Path: "/f", Attribute: "user.k", Data: []byte("v"),
		SessionId: s.sessionID, RequestId: "req-setx-replay",
	}
	for i := 0; i < 2; i++ {
		reply, err := s.server.SetXAttr(testAuthedCtx("test-user"), req)
		s.Require().NoError(err)
		s.Equal(proto.FsError_FS_OK, reply.Status)
	}
	mockFs.AssertExpectations(s.T()) // .Once() proves the replay was deduped
}

func (s *RpcServerTestSuite) TestRemoveXAttr_Happy() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().RemoveXAttr(mock.Anything, "/f", "user.k", mock.Anything).Return(fuse.OK)
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(&fuse.Attr{Ino: 1}, fuse.OK).Maybe()

	reply, err := s.server.RemoveXAttr(testAuthedCtx("test-user"), &proto.RemoveXAttrRequest{
		Volume: "testVolume", Path: "/f", Attribute: "user.k",
		SessionId: s.sessionID, RequestId: "req-rmx-1",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
}

func (s *RpcServerTestSuite) TestRemoveXAttr_DisallowedNamespace_EPERM() {
	// No BindIdentity expectation: policy must reject BEFORE touching the FS.
	reply, err := s.server.RemoveXAttr(testAuthedCtx("test-user"), &proto.RemoveXAttrRequest{
		Volume: "testVolume", Path: "/f", Attribute: "security.capability",
		SessionId: s.sessionID, RequestId: "req-rmx-2",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_EPERM, reply.Status)
}

func (s *RpcServerTestSuite) TestListXAttr_Happy() {
	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	mockFs.EXPECT().ListXAttr(mock.Anything, "/f", mock.Anything).Return([]string{"user.a", "user.b"}, fuse.OK)

	reply, err := s.server.ListXAttr(testAuthedCtx("test-user"), &proto.ListXAttrRequest{
		Volume: "testVolume", Path: "/f",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
	s.Equal([]string{"user.a", "user.b"}, reply.Attributes)
}

func TestXattrWriteAllowed(t *testing.T) {
	cases := map[string]bool{
		"user.foo":                  true,
		"user.":                     true,
		"system.posix_acl_access":   true,
		"system.posix_acl_default":  true,
		"trusted.foo":               false,
		"security.capability":       false,
		"security.selinux":          false,
		"system.other":              false,
		"":                          false,
		"USER.foo":                  false, // case-sensitive
		"user":                      false, // no dot
		"system.posix_acl_accessX":  false, // near-miss on exact match
		"system.posix_acl_default ": false, // trailing whitespace
	}
	for attr, want := range cases {
		if got := xattrWriteAllowed(attr); got != want {
			t.Errorf("xattrWriteAllowed(%q) = %v, want %v", attr, got, want)
		}
	}
}

// spyBus wraps a real EventBus and counts emits, so tests can assert the
// no-subscriber skip (an event fired at zero subscribers is otherwise
// unobservable — there is no channel to read it from).
type spyBus struct {
	serverio.EventBus
	emits atomic.Int64
}

func (b *spyBus) Emit(volume, path string, newVersion uint64, kind serverio.EventKind, originSession string) {
	b.emits.Add(1)
	b.EventBus.Emit(volume, path, newVersion, kind, originSession)
}

func (b *spyBus) EmitRename(volume, oldPath, newPath string, newVersion uint64, originSession string) {
	b.emits.Add(1)
	b.EventBus.EmitRename(volume, oldPath, newPath, newVersion, originSession)
}

// TestSetXAttr_NoSubscribers_SkipsStatAndEmit: with nobody subscribed to the
// volume, a successful SetXAttr must perform NO GetAttr at all (the strict
// mock has no GetAttr expectation — versionAfter calling it would fail) and
// must not emit on the bus.
func (s *RpcServerTestSuite) TestSetXAttr_NoSubscribers_SkipsStatAndEmit() {
	spy := &spyBus{EventBus: s.bus}
	server := NewGrpcServer(s.fsService, s.sessionMgr, spy, nil, nil, nil, nil)

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	// Deliberately NO GetAttr expectation: the mock is strict, so a
	// versionAfter stat would fail the test.
	mockFs.EXPECT().SetXAttr(mock.Anything, "/f", "user.k", []byte("v"), 0, mock.Anything).Return(fuse.OK).Once()

	reply, err := server.SetXAttr(testAuthedCtx("test-user"), &proto.SetXAttrRequest{
		Volume: "testVolume", Path: "/f", Attribute: "user.k", Data: []byte("v"),
		SessionId: s.sessionID, RequestId: "req-setx-nosub",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)
	s.EqualValues(0, spy.emits.Load(), "no subscribers → the emit must be skipped")
	mockFs.AssertExpectations(s.T())
	mockFs.AssertNotCalled(s.T(), "GetAttr", mock.Anything, mock.Anything)
}

// TestSetXAttr_WithSubscriber_StatSeedsEventVersion pins the existing
// behavior on the subscribed path: the versionAfter stat happens exactly once
// and the event carries the non-zero version derived from it.
func (s *RpcServerTestSuite) TestSetXAttr_WithSubscriber_StatSeedsEventVersion() {
	events, _, cancel := s.bus.Subscribe("testVolume", "")
	defer cancel()

	mockFs := new(vfsmock.MockFileSystem)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(mockFs, service.Identity{}, nil)
	attr := &fuse.Attr{Ino: 7, Size: 3, Mtime: 1700000000}
	mockFs.EXPECT().SetXAttr(mock.Anything, "/f", "user.k", []byte("v"), 0, mock.Anything).Return(fuse.OK).Once()
	mockFs.EXPECT().GetAttr(mock.Anything, "/f", mock.Anything).Return(attr, fuse.OK).Once()

	reply, err := s.server.SetXAttr(testAuthedCtx("test-user"), &proto.SetXAttrRequest{
		Volume: "testVolume", Path: "/f", Attribute: "user.k", Data: []byte("v"),
		SessionId: s.sessionID, RequestId: "req-setx-sub",
	})
	s.Require().NoError(err)
	s.Equal(proto.FsError_FS_OK, reply.Status)

	select {
	case ev := <-events:
		s.Equal(serverio.KindMutated, ev.Kind)
		s.Equal("/f", ev.Path)
		s.NotZero(ev.NewVersion, "subscribed path must seed the event from a fresh stat")
		s.Equal(serverio.VersionFromAttr(attr), ev.NewVersion)
	case <-time.After(time.Second):
		s.FailNow("SetXAttr with a subscriber did not emit a KindMutated event within 1s")
	}
	mockFs.AssertExpectations(s.T()) // GetAttr .Once(): the stat still happens when someone listens
}

func TestRpcServerTestSuite(t *testing.T) {
	suite.Run(t, new(RpcServerTestSuite))
}
