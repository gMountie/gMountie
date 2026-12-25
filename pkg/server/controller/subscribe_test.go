package controller

import (
	"context"
	"syscall"
	"testing"
	"time"

	mockservice "go.gmountie.dev/gmountie/internal/mocks/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/common"
	"go.gmountie.dev/gmountie/pkg/proto"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"

	vfsmock "go.gmountie.dev/gmountie/internal/mocks/pkg/server/vfs"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// stubSubscribeStream implements proto.RpcFs_SubscribeServer for tests.
type stubSubscribeStream struct {
	ctx  context.Context
	mu   chan struct{}
	sent []*proto.SubscribeEvent
}

func newStubSubscribeStream(ctx context.Context) *stubSubscribeStream {
	return &stubSubscribeStream{ctx: ctx, mu: make(chan struct{}, 1)}
}

func (s *stubSubscribeStream) Send(ev *proto.SubscribeEvent) error {
	s.mu <- struct{}{}
	s.sent = append(s.sent, ev)
	<-s.mu
	return nil
}
func (s *stubSubscribeStream) Context() context.Context     { return s.ctx }
func (s *stubSubscribeStream) SetHeader(metadata.MD) error  { return nil }
func (s *stubSubscribeStream) SendHeader(metadata.MD) error { return nil }
func (s *stubSubscribeStream) SetTrailer(metadata.MD)       {}
func (s *stubSubscribeStream) SendMsg(any) error            { return nil }
func (s *stubSubscribeStream) RecvMsg(any) error            { return nil }

// newRpcServerWithBus builds an RpcServerImpl backed by the given bus and a
// mock VolumeService that accepts any volume name by returning a mock
// filesystem whose Access always returns OK. Helper for tests that don't
// care about the per-path filter; tests that exercise the filter should
// construct their own server with explicit Access expectations.
func newRpcServerWithBus(t *testing.T, bus serverio.EventBus) *RpcServerImpl {
	t.Helper()
	fsService := new(mockservice.MockVolumeService)
	mockFs := new(vfsmock.MockFileSystem)
	fsService.On("PrincipalCanAccess", mock.Anything, mock.Anything).Return(nil).Maybe()
	fsService.On("BindIdentity", mock.Anything, "vol-test", mock.Anything).Return(mockFs, service.Identity{}, nil).Maybe()
	fsService.On("BindIdentity", mock.Anything, "v", mock.Anything).Return(mockFs, service.Identity{}, nil).Maybe()
	// Access always OK — this helper is for tests that don't care about filtering.
	mockFs.EXPECT().Access(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(fuse.OK).Maybe()
	sessionMgr := service.NewSessionManager(service.SessionManagerOptions{})
	return NewGrpcServer(fsService, sessionMgr, bus, nil, nil, nil, nil)
}

// subscriberCtx is the context of a stream that belongs to a new session.
func subscriberCtx(srv *RpcServerImpl) (context.Context, context.CancelFunc) {
	id, err := srv.sessions.Create("", "")
	if err != nil {
		panic(err)
	}
	return context.WithCancel(metadata.NewIncomingContext(context.Background(),
		metadata.Pairs(common.MetadataSessionID, id)))
}

type SubscribeStreamSuite struct {
	suite.Suite
}

// newSignallingBus builds a bus whose OnSubscribe hook signals registration,
// plus a wait func tests call to deterministically join the Subscribe
// goroutine's registration instead of sleeping (TEST-7).
func (s *SubscribeStreamSuite) newSignallingBus() (serverio.EventBus, func()) {
	registered := make(chan struct{}, 4)
	bus := serverio.NewLocalEventBus(serverio.EventBusOptions{
		BufferSize:  16,
		OnSubscribe: func(string) { registered <- struct{}{} },
	})
	wait := func() {
		select {
		case <-registered:
		case <-time.After(2 * time.Second):
			s.FailNow("Subscribe stream never registered with the bus")
		}
	}
	return bus, wait
}

// joinSubscribe cancels the stream ctx and joins the Subscribe goroutine.
func (s *SubscribeStreamSuite) joinSubscribe(cancel context.CancelFunc, done <-chan error) {
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		s.FailNow("Subscribe didn't return after cancel")
	}
}

func (s *SubscribeStreamSuite) TestEmittedEventsReachStream() {
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithBus(s.T(), bus)

	ctx, cancel := subscriberCtx(srv)
	stream := newStubSubscribeStream(ctx)

	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "vol-test"}, stream) }()

	waitRegistered() // deterministic: the subscriber IS registered before Emit
	bus.Emit("vol-test", serverio.Event{Path: "p1", NewVersion: 42, Kind: serverio.KindMutated})

	s.Require().Eventually(func() bool {
		for _, ev := range snapshotSent(stream) {
			if ev.Path == "p1" && ev.Kind == proto.SubscribeEvent_MUTATED && ev.NewVersion == 42 {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond, "stream did not see the emitted event")
	s.joinSubscribe(cancel, done)
}

func (s *SubscribeStreamSuite) TestCtxCancelTearsDownStream() {
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithBus(s.T(), bus)

	ctx, cancel := subscriberCtx(srv)
	stream := newStubSubscribeStream(ctx)

	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "v"}, stream) }()
	waitRegistered()
	cancel()
	select {
	case err := <-done:
		s.Require().NoError(err, "every unmount ends like this: it must not count as a failed call")
	case <-time.After(time.Second):
		s.FailNow("Subscribe didn't return after ctx cancel")
	}
}

// newRpcServerWithAccessFilter builds an RpcServerImpl with explicit Access
// expectations: allowedPaths return OK, denied return EACCES. This is the
// per-path authorization filter under test.
func newRpcServerWithAccessFilter(t *testing.T, bus serverio.EventBus, allowedPaths map[string]bool) *RpcServerImpl {
	t.Helper()
	fsService := new(mockservice.MockVolumeService)
	mockFs := new(vfsmock.MockFileSystem)
	fsService.On("PrincipalCanAccess", mock.Anything, mock.Anything).Return(nil).Maybe()
	fsService.On("BindIdentity", mock.Anything, "vol-test", mock.Anything).Return(mockFs, service.Identity{}, nil).Maybe()
	mockFs.EXPECT().Access(mock.Anything, mock.MatchedBy(func(p string) bool { return allowedPaths[p] }),
		mock.Anything, mock.Anything).Return(fuse.OK).Maybe()
	mockFs.EXPECT().Access(mock.Anything, mock.MatchedBy(func(p string) bool { return !allowedPaths[p] }),
		mock.Anything, mock.Anything).Return(fuse.EACCES).Maybe()
	sessionMgr := service.NewSessionManager(service.SessionManagerOptions{})
	return NewGrpcServer(fsService, sessionMgr, bus, nil, nil, nil, nil)
}

// snapshotSent returns the events the stub received without racing the
// Subscribe goroutine still in flight.
func snapshotSent(stream *stubSubscribeStream) []*proto.SubscribeEvent {
	stream.mu <- struct{}{}
	defer func() { <-stream.mu }()
	out := make([]*proto.SubscribeEvent, len(stream.sent))
	copy(out, stream.sent)
	return out
}

func (s *SubscribeStreamSuite) TestDeniedPathIsFiltered() {
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	// Visibility is "may look up names in the parent": /public is searchable,
	// /secret is not.
	srv := newRpcServerWithAccessFilter(s.T(), bus, map[string]bool{"/public": true})

	ctx, cancel := subscriberCtx(srv)
	stream := newStubSubscribeStream(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "vol-test"}, stream) }()
	waitRegistered()

	// /secret first, /public second: per-subscriber channel ordering means
	// that once /public is observed, /secret has definitely been processed
	// (and filtered) — no fixed drain needed.
	bus.Emit("vol-test", serverio.Event{Path: "/secret/x", NewVersion: 1, Kind: serverio.KindMutated})
	bus.Emit("vol-test", serverio.Event{Path: "/public/x", NewVersion: 2, Kind: serverio.KindMutated})

	s.Require().Eventually(func() bool {
		for _, ev := range snapshotSent(stream) {
			if ev.Path == "/public/x" {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond, "allowed-path event must reach subscriber")

	for _, ev := range snapshotSent(stream) {
		s.NotEqual("/secret/x", ev.Path, "denied-path event must not reach subscriber")
	}
	s.joinSubscribe(cancel, done)
}

func (s *SubscribeStreamSuite) TestHeartbeatBypassesFilter() {
	// Heartbeats carry no path; the filter must always forward them.
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithAccessFilter(s.T(), bus, map[string]bool{}) // nothing allowed

	ctx, cancel := subscriberCtx(srv)
	stream := newStubSubscribeStream(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "vol-test"}, stream) }()
	waitRegistered()

	bus.Emit("vol-test", serverio.Event{Kind: serverio.KindHeartbeat})

	s.Require().Eventually(func() bool {
		for _, ev := range snapshotSent(stream) {
			if ev.Kind == proto.SubscribeEvent_HEARTBEAT {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond,
		"heartbeat must always reach subscriber even when no paths are allowed")
	s.joinSubscribe(cancel, done)
}

func (s *SubscribeStreamSuite) TestRenameRequiresBothPathsAccessible() {
	// A rename where the subscriber can see only one side reveals that a
	// rename happened between two paths it shouldn't know about. Skip.
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithAccessFilter(s.T(), bus, map[string]bool{"/visible": true})
	// /hidden (old side's parent) is not searchable, /visible is.

	ctx, cancel := subscriberCtx(srv)
	stream := newStubSubscribeStream(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "vol-test"}, stream) }()
	waitRegistered()

	// Half-visible rename: only the new path is allowed. The trailing
	// heartbeat is a sentinel — heartbeats always pass the filter and the
	// per-subscriber channel preserves order, so once it arrives the rename
	// has definitely been processed (and filtered).
	bus.Emit("vol-test", serverio.Event{Path: "/hidden/a", NewPath: "/visible/b", NewVersion: 1, Kind: serverio.KindRenamed})
	bus.Emit("vol-test", serverio.Event{Kind: serverio.KindHeartbeat})

	s.Require().Eventually(func() bool {
		for _, ev := range snapshotSent(stream) {
			if ev.Kind == proto.SubscribeEvent_HEARTBEAT {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond, "sentinel heartbeat never arrived")

	for _, ev := range snapshotSent(stream) {
		s.NotEqual(proto.SubscribeEvent_RENAMED, ev.Kind,
			"rename with one inaccessible side must be filtered, not leaked")
	}
	s.joinSubscribe(cancel, done)
}

// TestDeleteAndRenameOfVanishedPathsReachSubscriber is the regression for the
// filter that checked existence of the already-deleted path (ENOENT) and so
// dropped EVERY delete and rename event: peers were never push-invalidated
// for unlink/rmdir/rename. The vanished paths are not "allowed" here (as on a
// real filesystem, where resolving them fails); only their parent directory
// and the rename target are.
func (s *SubscribeStreamSuite) TestDeleteAndRenameOfVanishedPathsReachSubscriber() {
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithAccessFilter(s.T(), bus, map[string]bool{"/dir": true, "/dir/new": true})

	ctx, cancel := subscriberCtx(srv)
	stream := newStubSubscribeStream(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "vol-test"}, stream) }()
	waitRegistered()

	bus.Emit("vol-test", serverio.Event{Path: "/dir/gone", Kind: serverio.KindDeleted})
	bus.Emit("vol-test", serverio.Event{Path: "/dir/old", NewPath: "/dir/new", NewVersion: 1, Kind: serverio.KindRenamed})

	s.Require().Eventually(func() bool {
		var del, ren bool
		for _, ev := range snapshotSent(stream) {
			del = del || (ev.Kind == proto.SubscribeEvent_DELETED && ev.Path == "/dir/gone")
			ren = ren || (ev.Kind == proto.SubscribeEvent_RENAMED && ev.Path == "/dir/old")
		}
		return del && ren
	}, 2*time.Second, 5*time.Millisecond, "delete and rename of vanished paths must be delivered")
	s.joinSubscribe(cancel, done)
}

// TestDeleteInHiddenDirIsFiltered: a delete in a directory the principal
// cannot search must not leak.
func (s *SubscribeStreamSuite) TestDeleteInHiddenDirIsFiltered() {
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithAccessFilter(s.T(), bus, map[string]bool{})

	ctx, cancel := subscriberCtx(srv)
	stream := newStubSubscribeStream(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "vol-test"}, stream) }()
	waitRegistered()

	bus.Emit("vol-test", serverio.Event{Path: "/private/gone", Kind: serverio.KindDeleted})
	bus.Emit("vol-test", serverio.Event{Kind: serverio.KindHeartbeat}) // ordering sentinel

	s.Require().Eventually(func() bool {
		for _, ev := range snapshotSent(stream) {
			if ev.Kind == proto.SubscribeEvent_HEARTBEAT {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond, "sentinel heartbeat never arrived")
	for _, ev := range snapshotSent(stream) {
		s.NotEqual(proto.SubscribeEvent_DELETED, ev.Kind, "delete in an unsearchable dir must be filtered")
	}
	s.joinSubscribe(cancel, done)
}

func TestSubscribeStreamSuite(t *testing.T) { suite.Run(t, new(SubscribeStreamSuite)) }

// TestDanglingSymlinkEventReachesSubscriber: an event for a name whose own
// access() fails (a dangling symlink — access follows links; here the leaf is
// simply not allowed) is delivered when its parent is searchable. It used to
// be dropped, so peers kept a stale negative entry for a new symlink.
func (s *SubscribeStreamSuite) TestDanglingSymlinkEventReachesSubscriber() {
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithAccessFilter(s.T(), bus, map[string]bool{"/dir": true})

	ctx, cancel := subscriberCtx(srv)
	stream := newStubSubscribeStream(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "vol-test"}, stream) }()
	waitRegistered()

	bus.Emit("vol-test", serverio.Event{Path: "/dir/link", NewVersion: 1, Kind: serverio.KindMutated})
	s.Require().Eventually(func() bool {
		for _, ev := range snapshotSent(stream) {
			if ev.Path == "/dir/link" {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond, "the dangling symlink's event must be delivered")
	s.joinSubscribe(cancel, done)
}

// TestSubscribeNeedsASession: without one nothing would end the stream when its
// user is removed.
func (s *SubscribeStreamSuite) TestSubscribeNeedsASession() {
	bus, _ := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithBus(s.T(), bus)
	err := srv.Subscribe(&proto.SubscribeRequest{Volume: "v"}, newStubSubscribeStream(context.Background()))
	s.Equal(codes.InvalidArgument, status.Code(err))
}

// TestStreamEndsWithSession: a removed user must not go on reading file names.
func (s *SubscribeStreamSuite) TestStreamEndsWithSession() {
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	srv := newRpcServerWithBus(s.T(), bus)
	ctx, cancel := subscriberCtx(srv)
	defer cancel()
	stream := newStubSubscribeStream(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "v"}, stream) }()
	waitRegistered()

	s.Equal(1, srv.sessions.ReapIf(func(string, string) bool { return true }))
	select {
	case err := <-done:
		s.Equal(codes.Aborted, status.Code(err))
	case <-time.After(2 * time.Second):
		s.FailNow("the stream outlived its session")
	}
}

// TestStreamEndsWithVolumeAccess: the session goes on for another volume.
func (s *SubscribeStreamSuite) TestStreamEndsWithVolumeAccess() {
	bus, waitRegistered := s.newSignallingBus()
	defer bus.Close()
	fsService := new(mockservice.MockVolumeService)
	fsService.On("BindIdentity", mock.Anything, "v", mock.Anything).Return(new(vfsmock.MockFileSystem), service.Identity{}, nil)
	fsService.On("PrincipalCanAccess", mock.Anything, "v").Return(status.Error(codes.PermissionDenied, "no"))
	srv := NewGrpcServer(fsService, service.NewSessionManager(service.SessionManagerOptions{}), bus, nil, nil, nil, nil)
	ctx, cancel := subscriberCtx(srv)
	defer cancel()
	stream := newStubSubscribeStream(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Subscribe(&proto.SubscribeRequest{Volume: "v"}, stream) }()
	waitRegistered()

	bus.Emit("v", serverio.Event{Path: "secret", NewVersion: 1, Kind: serverio.KindMutated})
	select {
	case err := <-done:
		s.Equal(codes.PermissionDenied, status.Code(err))
	case <-time.After(2 * time.Second):
		s.FailNow("the stream outlived the access")
	}
	for _, ev := range snapshotSent(stream) {
		s.Empty(ev.Path)
	}
}

// TestEventsFromAVanishedDirectory: the file is somewhere else by now, and the
// client may have it cached there.
func (s *SubscribeStreamSuite) TestEventsFromAVanishedDirectory() {
	fs := new(vfsmock.MockFileSystem)
	for dir, st := range map[string]syscall.Errno{
		"here": fuse.OK, "gone": syscall.ENOENT, "file": syscall.ENOTDIR, "hidden": syscall.EACCES,
	} {
		fs.EXPECT().Access(mock.Anything, dir, mock.Anything, mock.Anything).Return(st).Maybe()
	}
	const mutated, deleted, renamed = serverio.KindMutated, serverio.KindDeleted, serverio.KindRenamed
	id := vfs.FileID{Ino: 7, Generation: 8}
	anon := &serverio.Event{Kind: mutated, File: id}
	for _, t := range []struct {
		ev   serverio.Event
		want *serverio.Event
	}{
		{serverio.Event{Kind: mutated, Path: "here/f", File: id}, &serverio.Event{Kind: mutated, Path: "here/f", File: id}},
		{serverio.Event{Kind: mutated, Path: "gone/f", File: id}, anon},
		{serverio.Event{Kind: mutated, Path: "file/f", File: id}, anon},
		{serverio.Event{Kind: deleted, Path: "gone/f", File: id}, anon},
		{serverio.Event{Kind: mutated, Path: "gone/f"}, nil},
		{serverio.Event{Kind: mutated, Path: "hidden/f", File: id}, nil},
		{serverio.Event{Kind: renamed, Path: "gone/f", NewPath: "here/f", File: id}, &serverio.Event{Kind: mutated, Path: "here/f", File: id}},
		{serverio.Event{Kind: renamed, Path: "here/f", NewPath: "gone/f", File: id}, &serverio.Event{Kind: deleted, Path: "here/f", File: id}},
		{serverio.Event{Kind: renamed, Path: "gone/f", NewPath: "file/f", File: id}, anon},
		{serverio.Event{Kind: renamed, Path: "gone/f", NewPath: "hidden/f", File: id}, nil},
		{serverio.Event{Kind: renamed, Path: "hidden/f", NewPath: "here/f", File: id}, nil},
	} {
		got, ok := visibleToPrincipal(context.Background(), fs, t.ev, nil)
		s.Equal(t.want != nil, ok, "%+v", t.ev)
		if t.want != nil {
			s.Equal(*t.want, got, "%+v", t.ev)
		}
	}
}
