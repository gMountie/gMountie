package grpc

import (
	"context"
	"net"
	"strconv"
	"sync"

	grpc2 "go.gmountie.dev/gmountie/pkg/common/grpc"
	_ "go.gmountie.dev/gmountie/pkg/common/grpc/snappy" // Installing the snappy encoding as an available compressor.
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/metrics"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"github.com/pkg/errors"
	prometheus2 "github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
)

// ServiceRegistrar is an interface that defines the ServiceRegistrar method.
type ServiceRegistrar interface {
	Register(*grpc.Server)
}

// Server is a struct that contains a gRPC server.
type Server struct {
	config   *config.Config
	services []ServiceRegistrar
	// mu guards server and stopped: Stop may run while Serve is still
	// building the server, or before it.
	mu          sync.Mutex
	server      *grpc.Server
	stopped     bool
	authService service.AuthService
	// sessionManager is the SAME instance used by the SessionController so
	// that principals written at Create are visible to the AuthInterceptor.
	sessionManager service.SessionManager
	// revocation is the shared RevocationStore consulted per-RPC to deny
	// blocked cert serials on already-established connections. Nil when not
	// provided (non-mTLS or tests that don't need revocation).
	revocation *service.RevocationStore
	listener   net.Listener
	// guard limits connections that have not logged in; nil when disabled.
	guard                   *loginGuard
	creds                   credentials.TransportCredentials
	extraUnaryInterceptors  []grpc.UnaryServerInterceptor
	extraStreamInterceptors []grpc.StreamServerInterceptor
	metricsServer           *prometheus.ServerMetrics
	// metrics is the custom server-collector set, threaded to the
	// AuthInterceptor so auth denials are counted. Nil-safe.
	metrics *metrics.Metrics
	// HealthService implements grpc.health.v1.Health. It's always set so
	// probes work regardless of the metrics toggle, and the
	// graceful-shutdown path flips it to NOT_SERVING before GracefulStop.
	HealthService *HealthService
	// shutdown is closed by Stop: long-lived streams (Keepalive, Subscribe,
	// Recall) end on it so a graceful stop drains only real work.
	shutdown     chan struct{}
	shutdownOnce sync.Once
}

// ServerOption is a type that defines the ServerOption function.
type ServerOption func(*Server)

// WithListener sets the listener for the gRPC server.
func WithListener(lis net.Listener) ServerOption {
	return func(s *Server) {
		s.listener = lis
	}
}

// WithCredentials sets the transport credentials (TLS) for the gRPC server.
// When nil or not provided, the server uses plaintext (only valid for
// loopback-bound listeners — the bootstrap enforces this).
func WithCredentials(creds credentials.TransportCredentials) ServerOption {
	return func(s *Server) {
		s.creds = creds
	}
}

// WithExtraUnaryInterceptors appends unary server interceptors to the
// chain built in getOptions(). They run after the built-in
// request-id/log-context/auth/log interceptors.
func WithExtraUnaryInterceptors(unary ...grpc.UnaryServerInterceptor) ServerOption {
	return func(s *Server) {
		s.extraUnaryInterceptors = append(s.extraUnaryInterceptors, unary...)
	}
}

// WithExtraStreamInterceptors appends stream server interceptors to the
// chain built in getOptions().
func WithExtraStreamInterceptors(stream ...grpc.StreamServerInterceptor) ServerOption {
	return func(s *Server) {
		s.extraStreamInterceptors = append(s.extraStreamInterceptors, stream...)
	}
}

// WithSessionManager sets the SessionManager that the AuthInterceptor uses to
// look up session principals. It must be the same instance as the one passed to
// the SessionController so that sessions created via Create are visible here.
func WithSessionManager(mgr service.SessionManager) ServerOption {
	return func(s *Server) {
		s.sessionManager = mgr
	}
}

// WithRevocation sets the RevocationStore the AuthInterceptor consults to deny
// blocked cert serials per RPC. Always a pointer — RevocationStore holds an
// atomic.Pointer and must never be copied by value.
func WithRevocation(rs *service.RevocationStore) ServerOption {
	return func(s *Server) {
		s.revocation = rs
	}
}

// WithMetrics wires the custom server-collector set into the AuthInterceptor so
// auth denials are counted (gmountie_server_auth_failures_total). Nil-safe.
func WithMetrics(m *metrics.Metrics) ServerOption {
	return func(s *Server) {
		s.metrics = m
	}
}

// NewServer creates a new gRPC server.
func NewServer(config *config.Config, authService service.AuthService, services []ServiceRegistrar, options ...ServerOption) *Server {
	s := &Server{
		config:        config,
		services:      services,
		authService:   authService,
		HealthService: NewHealthService(),
		shutdown:      make(chan struct{}),
	}

	for _, opt := range options {
		opt(s)
	}
	if config != nil && config.Server != nil && config.Server.GRPC.Limits.MaxPendingConnections > 0 {
		s.guard = newLoginGuard(config.Server.GRPC.Limits.MaxPendingConnections, s.metrics)
	}
	return s
}

// Serve starts the gRPC server and blocks until it stops. After Stop it returns
// nil at once, without serving.
func (s *Server) Serve() error {
	// Create a new listener.
	lis, err := s.createListener()
	if err != nil {
		return err
	}
	// Initialize Prometheus metrics (collector + interceptors).
	s.initMetricsServer()

	if s.guard != nil {
		lis = s.guard.wrap(lis)
	}

	// Create a new gRPC server.
	server := grpc.NewServer(s.getOptions()...)
	// Register the services.
	for _, svc := range s.services {
		svc.Register(server)
	}
	// Register the gRPC health service. Always on — probes don't depend
	// on the metrics toggle.
	s.HealthService.Register(server)
	// Add reflection only when explicitly enabled — off by default so
	// production deployments don't expose the service surface to anonymous callers.
	if s.config != nil && s.config.Server != nil && s.config.Server.GRPC.Reflection {
		reflection.Register(server)
	}
	// Log enabled services.
	for name := range server.GetServiceInfo() {
		log.Log.Info("gRPC service is enabled", zap.String("service", name))
	}
	log.Log.Info("gRPC server is running", zap.String("address", lis.Addr().String()))
	// Finalize Prometheus metrics initialization now that handlers are
	// registered (NoOp when metrics are disabled).
	if s.metricsServer != nil {
		s.metricsServer.InitializeMetrics(server)
	}
	s.mu.Lock()
	s.server = server
	stopped := s.stopped
	s.mu.Unlock()
	if stopped {
		return errors.Wrap(lis.Close(), "close listener of a stopped server")
	}
	return server.Serve(lis)
}

// Stop stops the gRPC server. A Serve that has not begun serving yet returns
// without doing so.
func (s *Server) Stop(gracefully bool) {
	s.mu.Lock()
	s.stopped = true
	server := s.server
	s.mu.Unlock()
	// Flip health to NOT_SERVING so probes drain before we stop
	// accepting requests.
	if s.HealthService != nil {
		s.HealthService.SetNotServing()
	}
	s.shutdownOnce.Do(func() { close(s.shutdown) })
	if s.guard != nil {
		s.guard.stop()
	}
	if server == nil {
		return
	}
	if gracefully {
		server.GracefulStop()
	} else {
		server.Stop()
	}
}

// GetMetricsServer returns the metrics server.
func (s *Server) GetMetricsServer() *prometheus.ServerMetrics {
	return s.metricsServer
}

// createListener creates a new listener.
func (s *Server) createListener() (net.Listener, error) {
	// If the listener is already set, return it.
	if s.listener != nil {
		return s.listener, nil
	}
	// Create a new listener.
	// ListenConfig.Listen is the context-aware form of net.Listen. Same
	// behaviour today (we pass Background) — the linter just wants the
	// ctx-aware shape so a future refactor can plumb cancellation.
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp",
		net.JoinHostPort(s.config.Server.Address, strconv.FormatUint(uint64(s.config.Server.Port), 10)))
	if err != nil {
		return nil, errors.Wrap(err, "failed to create listener")
	}
	return lis, nil
}

// getOptions returns the gRPC server options.
func (s *Server) getOptions() []grpc.ServerOption {
	unaryLog, streamLog := s.getLoggingInterceptor()
	authInterceptor := NewAuthInterceptor(s.authService, s.sessionManager, s.revocation, s.metrics)

	unaryInterceptors := append(
		[]grpc.UnaryServerInterceptor{
			recoverUnary,                  // 0. a panic fails one request, not the server.
			grpc2.ServerUnaryRequestID(),  // 1. request_id (also injects log field).
			grpc2.ServerUnaryLogContext(), // 2. session_id, volume from request getters.
			authInterceptor.Unary(),       // 3. user (already injects).
			unaryLog,                      // 4. finish-call line w/ all fields.
			limitStringsUnary,             // 5. overlong names and paths.
		},
		s.extraUnaryInterceptors...,
	)

	streamInterceptors := append(
		[]grpc.StreamServerInterceptor{
			recoverStream,                          // 0. see recoverUnary.
			grpc2.ServerStreamRequestID(),          // 1. request_id from metadata (also injects log field).
			grpc2.ServerStreamLogContext(),         // 2. session_fp/volume holder, filled by the first message.
			authInterceptor.Stream(),               // 3. user (already injects).
			streamLog,                              // 4. finish-call line; reads the holder via StreamLogFields.
			shutdownStreamInterceptor(s.shutdown),  // 5. end mount-lifetime streams on shutdown.
			revokedStreamInterceptor(s.revocation), // 6. and when their certificate is revoked.
			limitStringsStream,                     // 7. see limitStringsUnary.
		},
		s.extraStreamInterceptors...,
	)

	opts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	}
	if s.guard != nil {
		opts = append(opts, grpc.InTapHandle(s.guard.tap(s.sessionManager)), grpc.StatsHandler(s.guard))
	}
	// Wire TLS credentials when provided. When nil the server uses plaintext
	// (only permitted for loopback-bound listeners; the bootstrap enforces this).
	if s.creds != nil {
		opts = append(opts, grpc.Creds(s.creds))
	}
	// Wire keepalive + message-size guards from config. The server pings idle
	// connections every Time and tears them down after Timeout without an ack.
	// EnforcementPolicy keeps overly chatty clients honest. MaxRecv/SendMsgSize
	// caps protect against runaway payloads. MaxConnectionIdle/Age from
	// GRPC.Limits are folded into the same ServerParameters so there is only
	// ever one KeepaliveParams option and the fields don't clobber each other.
	if s.config != nil && s.config.Server != nil {
		srv := s.config.Server
		kaParams := keepalive.ServerParameters{
			Time:    srv.Keepalive.Time,
			Timeout: srv.Keepalive.Timeout,
		}
		if srv.GRPC.Limits.MaxConnectionIdle > 0 {
			kaParams.MaxConnectionIdle = srv.GRPC.Limits.MaxConnectionIdle
		}
		if srv.GRPC.Limits.MaxConnectionAge > 0 {
			kaParams.MaxConnectionAge = srv.GRPC.Limits.MaxConnectionAge
		}
		opts = append(opts,
			grpc.KeepaliveParams(kaParams),
			grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
				MinTime:             srv.Keepalive.MinTime,
				PermitWithoutStream: srv.Keepalive.PermitWithoutStream,
			}),
		)
		// Append per-connection DoS guards: MaxRecvMessageSize and
		// MaxConcurrentStreams. KeepaliveParams for Idle/Age are already
		// folded into kaParams above; limitsServerOptions skips them here.
		limCfg := config.LimitsConfig{
			MaxRecvMessageSize:   srv.GRPC.Limits.MaxRecvMessageSize,
			MaxConcurrentStreams: srv.GRPC.Limits.MaxConcurrentStreams,
		}
		opts = append(opts, limitsServerOptions(limCfg)...)
	}
	return opts
}

// getLoggingInterceptor returns a new logging interceptor.
func (s *Server) getLoggingInterceptor() (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	opts := []logging.Option{
		logging.WithLogOnEvents(logging.FinishCall),
		// Stream RPCs learn session_fp/volume only with their FIRST message —
		// after this interceptor has already captured its context — so the
		// fields travel through a mutable holder read back at log time.
		// No-op for unary RPCs (no holder in ctx).
		logging.WithFieldsFromContext(grpc2.StreamLogFields),
		logging.WithLevels(func(code codes.Code) logging.Level {
			switch code {
			case codes.OK:
				// Because we are getting a lot of OKs, we are going to log them as debug.
				return logging.LevelDebug
			default:
				return logging.DefaultServerCodeToLevel(code)
			}
		}),
		// Add any other option (check functions starting with logging.With).
	}
	unary := logging.UnaryServerInterceptor(grpc2.InterceptorLogger(log.Log), opts...)
	stream := logging.StreamServerInterceptor(grpc2.InterceptorLogger(log.Log), opts...)
	return unary, stream
}

// initMetricsServer initializes the gRPC metrics collector and wires
// its interceptors into the chain. Registration against the default
// registerer tolerates re-registration so `go test -count=N` keeps
// working. The HTTP /metrics endpoint is owned by pkg/server/ops, not
// this package.
func (s *Server) initMetricsServer() {
	if s.config.Server == nil || !s.config.Server.Metrics {
		return
	}
	// Add a metrics interceptor.
	s.metricsServer = prometheus.NewServerMetrics()
	// Register the metrics. Tolerate re-registration when the same
	// default registerer is reused across test runs.
	if err := prometheus2.DefaultRegisterer.Register(s.metricsServer); err != nil {
		var already prometheus2.AlreadyRegisteredError
		if !errors.As(err, &already) {
			log.Log.Warn("register grpc server metrics", zap.Error(err))
		}
	}
	// Add the metrics interceptor.
	s.extraUnaryInterceptors = append(s.extraUnaryInterceptors, s.metricsServer.UnaryServerInterceptor())
	s.extraStreamInterceptors = append(s.extraStreamInterceptors, s.metricsServer.StreamServerInterceptor())
}
