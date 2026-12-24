package grpc

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/common"
	"go.gmountie.dev/gmountie/pkg/common/grpc/snappy"
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/metrics"
	"go.gmountie.dev/gmountie/pkg/server/service"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// passwordAuth accepts one password, without argon2's cost.
type passwordAuth struct{ service.AuthService }

func (passwordAuth) Authorize(ctx context.Context, _ string) (*service.UserDetails, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if v := md.Get(common.MetadataAuthBasicPassword); len(v) == 1 && v[0] == "right" {
		return &service.UserDetails{Username: "u"}, nil
	}
	return nil, status.Error(codes.Unauthenticated, "no")
}

// oneSession knows the session id "known".
type oneSession struct{ service.SessionManager }

type fakeSession struct{ service.Session }

func (fakeSession) Principal() string { return "u" }

func (oneSession) Get(id string) (service.Session, error) {
	if id == "known" {
		return fakeSession{}, nil
	}
	return nil, status.Error(codes.NotFound, "unknown")
}

type LoginGuardSuite struct {
	suite.Suite
	addr    string
	server  *Server
	metrics *metrics.Metrics
}

func TestLoginGuardSuite(t *testing.T) { suite.Run(t, new(LoginGuardSuite)) }

func (s *LoginGuardSuite) serve(limit int) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	s.Require().NoError(err)
	s.addr, s.metrics = lis.Addr().String(), metrics.NewMetrics()
	cfg := &config.Config{Server: &config.ServerConfig{}}
	cfg.Server.GRPC.Limits = config.LimitsConfig{MaxRecvMessageSize: 16 << 20, MaxPendingConnections: limit}
	s.server = NewServer(cfg, passwordAuth{}, nil, WithListener(lis), WithSessionManager(oneSession{}), WithMetrics(s.metrics))
	go func() { _ = s.server.Serve() }()
}

func (s *LoginGuardSuite) TearDownTest() { s.server.Stop(false) }

func (s *LoginGuardSuite) dial() net.Conn {
	c, err := net.Dial("tcp", s.addr)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = c.Close() })
	return c
}

// closed reports whether the server closes c within d.
func (s *LoginGuardSuite) closed(c net.Conn, d time.Duration) bool {
	_ = c.SetReadDeadline(time.Now().Add(d))
	_, err := io.Copy(io.Discard, c)
	var ne net.Error
	return !errors.As(err, &ne) || !ne.Timeout()
}

// call sends one request with a body of size bytes over cc.
func (s *LoginGuardSuite) call(cc *grpc.ClientConn, size int, kv ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, kv...)
	body := make([]byte, size)
	for i := range body {
		body[i] = 'x'
	}
	_, err := healthpb.NewHealthClient(cc).Check(ctx, &healthpb.HealthCheckRequest{Service: string(body)})
	if c := status.Code(err); c == codes.NotFound || c == codes.InvalidArgument {
		return nil // answered from the body (InvalidArgument: maxStringField), so it got through
	}
	return err
}

func (s *LoginGuardSuite) client() *grpc.ClientConn {
	cc, err := grpc.NewClient(s.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = cc.Close() })
	return cc
}

// TestFloodDoesNotLockOutAClient: strangers who fill every slot lose the
// oldest one, and a client that logs in keeps its connection.
func (s *LoginGuardSuite) TestFloodDoesNotLockOutAClient() {
	s.serve(4)
	first := s.dial()
	for range 3 {
		s.dial()
	}
	s.False(s.closed(first, 200*time.Millisecond), "the limit is not exceeded yet")

	cc := s.client()
	s.Require().NoError(s.call(cc, 1, common.MetadataAuthBasicPassword, "right"))
	s.True(s.closed(first, 5*time.Second), "the oldest stranger makes room")
	s.InDelta(1, testutil.ToFloat64(s.metrics.PreLoginDrops.WithLabelValues("too_many_connections")), 0)

	before := cc.GetState()
	for range 20 {
		s.dial()
	}
	s.Require().NoError(s.call(cc, 1, common.MetadataAuthBasicPassword, "right"))
	s.Equal(before, cc.GetState(), "a logged-in connection is never dropped")
}

// TestStrangerCannotSendMuch: a body far below max_recv_message_size, but past
// the pre-login limit, ends the connection.
func (s *LoginGuardSuite) TestStrangerCannotSendMuch() {
	s.serve(4)
	s.Equal(codes.Unavailable, status.Code(s.call(s.client(), 4<<20)))
	s.InDelta(1, testutil.ToFloat64(s.metrics.PreLoginDrops.WithLabelValues("too_much_data")), 0.5)
}

// TestKnownSessionMayStartWithALargeWrite: a pooled connection's first request
// can be a big write; its session lifts the limit before the body is read.
func (s *LoginGuardSuite) TestKnownSessionMayStartWithALargeWrite() {
	s.serve(4)
	s.Require().NoError(s.call(s.client(), 8<<20, common.MetadataSessionID, "known"))
	s.Equal(codes.Aborted, status.Code(s.call(s.client(), 8<<20, common.MetadataSessionID, "made-up")),
		"refused by its headers, in the way that makes the client log in again")
}

// TestStrangerCannotCompress: a few KiB can unpack to max_recv_message_size, and
// gRPC does that before it asks for the login.
func (s *LoginGuardSuite) TestStrangerCannotCompress() {
	s.serve(4)
	small := grpc.UseCompressor(snappy.Name)
	check := func(cc *grpc.ClientConn, kv ...string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := healthpb.NewHealthClient(cc).Check(metadata.AppendToOutgoingContext(ctx, kv...),
			&healthpb.HealthCheckRequest{}, small)
		return err
	}
	s.Equal(codes.Unavailable, status.Code(check(s.client())))
	s.InDelta(1, testutil.ToFloat64(s.metrics.PreLoginDrops.WithLabelValues("compressed")), 0.5)

	s.Require().NoError(check(s.client(), common.MetadataSessionID, "known"))
	cc := s.client()
	s.Require().NoError(s.call(cc, 1, common.MetadataAuthBasicPassword, "right"))
	s.Require().NoError(check(cc, common.MetadataAuthBasicPassword, "right"), "logged in")
}

// TestClosedConnectionsFreeTheirSlot: only open connections count.
func (s *LoginGuardSuite) TestClosedConnectionsFreeTheirSlot() {
	s.serve(2)
	stays := s.dial()
	for range 10 {
		c := s.dial()
		s.waiting(2)
		_ = c.Close()
		s.waiting(1)
	}
	s.False(s.closed(stays, 100*time.Millisecond))
}

// TestSilentStrangerDoesNotDelayShutdown: gRPC alone would wait two minutes for
// the handshake of a connection that says nothing.
func (s *LoginGuardSuite) TestSilentStrangerDoesNotDelayShutdown() {
	s.serve(4)
	s.dial()
	s.waiting(1)
	done := make(chan struct{})
	go func() { s.server.Stop(true); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		s.Fail("Stop waits for a silent connection")
	}
}

// waiting waits until n connections are open and not logged in.
func (s *LoginGuardSuite) waiting(n int) {
	s.Require().Eventually(func() bool {
		s.server.guard.mu.Lock()
		defer s.server.guard.mu.Unlock()
		return s.server.guard.waiting.Len() == n
	}, 5*time.Second, time.Millisecond)
}

// TestNoGzip: snappy is the only compression we offer. grpc registers gzip for
// the whole process as soon as anything imports it.
func (s *LoginGuardSuite) TestNoGzip() {
	s.Nil(encoding.GetCompressor("gzip"))
}
