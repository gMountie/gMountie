package grpc

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/config"
)

// blockingSession serves a Keepalive that, like the real one, only ends when
// its stream context does.
type blockingSession struct {
	proto.UnimplementedSessionServiceServer
	opened chan struct{}
}

func (b *blockingSession) Keepalive(_ *proto.KeepaliveRequest, st grpc.ServerStreamingServer[proto.KeepalivePing]) error {
	close(b.opened)
	<-st.Context().Done()
	return nil
}

type ShutdownSuite struct{ suite.Suite }

func TestShutdownSuite(t *testing.T) { suite.Run(t, new(ShutdownSuite)) }

// TestGracefulStopEndsLongLivedStreams: a graceful stop must not wait on the
// mount-lifetime streams (they never end on their own) — it used to run into
// the shutdown deadline and fall back to a hard stop every time.
func (s *ShutdownSuite) TestGracefulStopEndsLongLivedStreams() {
	lis := bufconn.Listen(1 << 20)
	srv := &Server{shutdown: make(chan struct{}), HealthService: NewHealthService()}
	srv.server = grpc.NewServer(grpc.ChainStreamInterceptor(shutdownStreamInterceptor(srv.shutdown)))
	impl := &blockingSession{opened: make(chan struct{})}
	proto.RegisterSessionServiceServer(srv.server, impl)
	go func() { _ = srv.server.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	s.Require().NoError(err)
	defer conn.Close()
	_, err = proto.NewSessionServiceClient(conn).Keepalive(context.Background(), &proto.KeepaliveRequest{})
	s.Require().NoError(err)
	<-impl.opened

	stopped := make(chan struct{})
	go func() { srv.Stop(true); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		srv.server.Stop()
		s.Fail("graceful stop blocked on the open Keepalive stream")
	}
}

// TestStopBeforeAndDuringServe: a server stopped before or while it starts must
// neither serve nor hang.
func (s *ShutdownSuite) TestStopBeforeAndDuringServe() {
	for _, first := range []bool{true, false} {
		srv := NewServer(&config.Config{}, nil, nil, WithListener(bufconn.Listen(1<<20)))
		served := make(chan error, 1)
		if first {
			srv.Stop(true)
		}
		go func() { served <- srv.Serve() }()
		srv.Stop(true)
		select {
		case err := <-served:
			s.Require().NoError(err)
		case <-time.After(5 * time.Second):
			s.Fail("Serve kept running after Stop")
		}
	}
}
