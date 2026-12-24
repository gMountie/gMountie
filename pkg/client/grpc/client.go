package grpc

import (
	"context"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/config"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/common"
	commongrpc "go.gmountie.dev/gmountie/pkg/common/grpc"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
)

// Client is the interface for the gRPC Client.
type Client interface {
	// GetEndpoint returns the gRPC Client endpoint.
	GetEndpoint() string
	// Connect connects to the gRPC server and completes the session handshake.
	// Returns an error if the handshake fails; callers should treat a non-nil
	// error as fatal and close the client.
	Connect() error
	// Close closes the gRPC Client connection.
	Close() error
	// File returns the gRPC File client.
	File() proto.RpcFileClient
	// DataFileClient returns an RpcFileClient bound to the least-in-flight pool
	// connection (ties favour the primary, conn 0, so a sequential single-stream
	// workload stays on one warm connection while concurrent streams spread).
	// The returned release func MUST be called exactly once when the stream is
	// done (defer it) so the connection's in-flight count is decremented.
	DataFileClient() (proto.RpcFileClient, func())
	// Fs returns the gRPC Fs client.
	Fs() proto.RpcFsClient
	// Volume returns the gRPC Volume client.
	Volume() proto.VolumeServiceClient
	// Version returns the gRPC Version client. Used at mount time to
	// negotiate the FUSE frame ceiling with the server.
	Version() proto.VersionServiceClient
	// MetaTimeout returns the per-RPC timeout for metadata operations.
	MetaTimeout() time.Duration
	// IOTimeout returns the per-RPC timeout for data operations.
	IOTimeout() time.Duration
	// RetryWindow returns the wall-clock budget for retrying a single FS op
	// through transient failures. 0 means fail-fast (single attempt).
	RetryWindow() time.Duration
	// Lifetime returns a context cancelled when the client is closed/unmounted.
	// Long retries derive from it so they abort promptly on teardown.
	Lifetime() context.Context
	// SessionID returns the server-assigned session id obtained during Connect.
	SessionID() string
	// BootEpoch returns the server's per-process boot epoch received during the
	// most recent successful session Create. Empty before Connect succeeds or if
	// the server does not send one. A change in value across re-connections
	// indicates a server restart; callers may use this to gate session reclaim.
	BootEpoch() string
	// SessionLive reports whether the keepalive-backed session is currently
	// healthy (a keepalive stream is open and draining). False before Connect,
	// during recovery, and after Close. `gmountie mount` heartbeats this into
	// its on-disk record so `gmountie status` can distinguish a working mount
	// from one whose session is locked out (revoked/expired cert).
	SessionLive() bool
	// SessionProblem is why the session is not live: the last error of trying
	// to restore it. nil while it is live or before the first attempt.
	SessionProblem() error
	// PerFileConfig returns the runtime knobs each newly-opened GrpcFile
	// inherits from the Client. Bundling them keeps the interface from
	// widening on every new per-file feature.
	PerFileConfig() PerFileConfig
	// WhoAmI returns the server-side identity the caller maps to on the given
	// volume (used by the mount layer to set up id rewriting).
	WhoAmI(ctx context.Context, volume string) (*proto.Identity, error)
	// Metrics returns this client's collector set (retries, in-flight RPCs,
	// cache hits/misses, subscribe-stream state). NewClientFromConfig
	// registers the collectors on prometheus.DefaultRegisterer, so library
	// consumers embedding the client in a long-running process can expose
	// them by serving promhttp.Handler() (which gathers from
	// prometheus.DefaultGatherer) on an endpoint of their choosing. Returns
	// nil when the client was built without WithMetrics (the factory paths
	// always provide one).
	Metrics() *metrics.Metrics
}

// PerFileConfig bundles the runtime tuning knobs that each newly-opened
// GrpcFile inherits from the Client. Zero values mean "feature off".
type PerFileConfig struct {
	// ReadaheadChunkBytes is the prefetch fetch size. Zero disables
	// readahead on the opened file.
	ReadaheadChunkBytes int
	// ReadaheadThreshold is the number of strictly-sequential reads
	// required before the client arms a prefetch.
	ReadaheadThreshold int
	// ReadaheadWindow is how many ReadaheadChunkBytes chunks to keep in
	// flight or ready ahead of the read cursor. Zero is treated as 1 by
	// NewReadahead. A window > 1 saturates the WAN link on sequential
	// reads by issuing multiple concurrent prefetch RPCs.
	ReadaheadWindow int
	// WriteCoalesceBytes is the per-fd small-write coalescing threshold.
	// Zero disables coalescing; small contiguous writes flow straight
	// through to the Write RPC.
	WriteCoalesceBytes int
}

// ClientImpl is a struct that holds the gRPC ClientImpl
type ClientImpl struct {
	endpoint string
	conn     *grpc.ClientConn
	// conns is the connection pool; conns[0] == conn is the primary (session
	// handshake, keepalive, Subscribe, metadata RPCs). dataFileClients has one
	// RpcFileClient per connection; DataFileClient picks the least-in-flight
	// connection (ties favour conn 0 so sequential single-stream workloads stay
	// on one warm connection while concurrent streams spread). inflight tracks
	// per-connection data-stream in-flight counts for the load-aware picker.
	conns                   []*grpc.ClientConn
	dataFileClients         []proto.RpcFileClient
	inflight                []atomic.Int64
	connections             int
	dialOptions             []grpc.DialOption
	extraInterceptors       []grpc.UnaryClientInterceptor
	extraStreamInterceptors []grpc.StreamClientInterceptor
	fs                      proto.RpcFsClient
	file                    proto.RpcFileClient
	volume                  proto.VolumeServiceClient
	version                 proto.VersionServiceClient
	session                 proto.SessionServiceClient
	handshake               *SessionHandshake
	metaTimeout             time.Duration
	ioTimeout               time.Duration
	retryWindow             time.Duration
	lifeCtx                 context.Context
	lifeCancel              context.CancelFunc
	perFile                 PerFileConfig
	// metrics is the per-client collector set. Set via WithMetrics; nil
	// means no in-flight interceptor is wired (the factory always provides one).
	metrics *metrics.Metrics
	// closed makes Close idempotent so a double Close tears down the
	// connections only once.
	closed atomic.Bool
	// backgroundTasks are launched on lifeCtx once construction succeeds (e.g.
	// the certificate-renewal loop). Close cancels lifeCtx so each returns.
	backgroundTasks []func(ctx context.Context)
}

// -------------------- ClientImpl Options --------------------

// ClientOption is a type that defines the ClientImplOption function
type ClientOption func(*ClientImpl)

// WithDialOptions sets the dial options for the gRPC ClientImpl
func WithDialOptions(dialOptions []grpc.DialOption) ClientOption {
	return func(c *ClientImpl) {
		// Append the dial options
		c.dialOptions = append(c.dialOptions, dialOptions...)
	}
}

// WithBasicAuth sets the basic authentication for the gRPC ClientImpl.
// The credentials are wired with a sessionLive gate: once the keepalive-backed
// session is healthy, basic-auth metadata is omitted on steady-state RPCs and
// the per-RPC session_id (injected by sessionIDUnaryInterceptor) authorises
// the call instead. Basic-auth is still sent for Create/Resume/recovery because
// those run while healthy=false.
func WithBasicAuth(username, password string) ClientOption {
	return func(c *ClientImpl) {
		creds := NewBasicAuthCredentials(username, password)
		creds.sessionLive = c.SessionLive
		c.dialOptions = append(c.dialOptions, grpc.WithPerRPCCredentials(creds))
	}
}

// WithUnaryInterceptors appends extra unary client interceptors to the
// chain alongside the built-in request-id and logging interceptors.
// Order matters: extras run after the built-ins, closest to the invoker.
func WithUnaryInterceptors(interceptors ...grpc.UnaryClientInterceptor) ClientOption {
	return func(c *ClientImpl) {
		c.extraInterceptors = append(c.extraInterceptors, interceptors...)
	}
}

// WithStreamInterceptors appends extra stream client interceptors alongside
// the built-in sessionIDStreamInterceptor. Extras run after the built-in,
// closest to the streamer. Each interceptor is called once at stream
// establishment (not per Send/RecvMsg), so sleeping here models one RTT per
// stream open — the correct model for client-streaming Apply RPCs.
func WithStreamInterceptors(interceptors ...grpc.StreamClientInterceptor) ClientOption {
	return func(c *ClientImpl) {
		c.extraStreamInterceptors = append(c.extraStreamInterceptors, interceptors...)
	}
}

// WithTimeouts sets the per-RPC timeouts on the gRPC Client.
func WithTimeouts(meta, io time.Duration) ClientOption {
	return func(c *ClientImpl) {
		c.metaTimeout = meta
		c.ioTimeout = io
	}
}

// WithRetryWindow sets the per-op transient-retry window on the gRPC Client.
func WithRetryWindow(window time.Duration) ClientOption {
	return func(c *ClientImpl) { c.retryWindow = window }
}

// WithReadahead sets the per-fd readahead parameters used when opening
// GrpcFile instances. chunkBytes of 0 disables readahead. window
// controls how many chunks are kept in flight or ready ahead of the
// read cursor; values < 1 are treated as 1 by NewReadahead.
func WithReadahead(chunkBytes, threshold, window int) ClientOption {
	return func(c *ClientImpl) {
		c.perFile.ReadaheadChunkBytes = chunkBytes
		c.perFile.ReadaheadThreshold = threshold
		c.perFile.ReadaheadWindow = window
	}
}

// WithWriteCoalesce sets the per-fd small-write coalescing threshold used
// when opening GrpcFile instances. bytes of 0 disables coalescing.
func WithWriteCoalesce(bytes int) ClientOption {
	return func(c *ClientImpl) {
		c.perFile.WriteCoalesceBytes = bytes
	}
}

// WithBackgroundTask registers fn to run on the client's lifecycle context
// once construction succeeds; fn must return when ctx is done. Close cancels
// the context. Used by the factory to run the certificate-renewal loop.
func WithBackgroundTask(fn func(ctx context.Context)) ClientOption {
	return func(c *ClientImpl) { c.backgroundTasks = append(c.backgroundTasks, fn) }
}

// WithMetrics attaches a pre-built *metrics.Metrics to the client. The
// factory (NewClientFromConfig) builds and registers the collector set, then
// injects it here; the cache and io layers emit through this same per-client
// Recorder, so there is no package-level dispatcher to keep in sync. If not
// supplied, NewClient wires no metrics — the factory is the only production
// code path that does.
func WithMetrics(m *metrics.Metrics) ClientOption {
	return func(c *ClientImpl) {
		c.metrics = m
	}
}

// WithConnections sets the gRPC connection-pool size (>=1). Values below 1 are
// clamped to 1. The factory sets this from rpc.connections.
func WithConnections(n int) ClientOption {
	return func(c *ClientImpl) {
		if n < 1 {
			n = 1
		}
		c.connections = n
	}
}

// ---------------------- Constructor ----------------------

// NewClient creates a new gRPC ClientImpl
func NewClient(endpoint string, options ...ClientOption) (Client, error) {
	c := ClientImpl{
		endpoint:    endpoint,
		metaTimeout: config.DefaultRpcTimeoutMeta,
		ioTimeout:   config.DefaultRpcTimeoutIO,
		retryWindow: config.DefaultRpcRetryWindow,
		perFile: PerFileConfig{
			ReadaheadChunkBytes: config.DefaultReadaheadChunkBytes,
			ReadaheadThreshold:  config.DefaultReadaheadThreshold,
			ReadaheadWindow:     config.DefaultReadaheadWindow,
			WriteCoalesceBytes:  config.DefaultWriteCoalesceBytes,
		},
	}
	c.lifeCtx, c.lifeCancel = context.WithCancel(context.Background())
	for _, opt := range options {
		opt(&c)
	}
	n := c.connections
	if n < 1 {
		n = 1
	}
	dialTarget := resolverDialTarget(endpoint)
	conns := make([]*grpc.ClientConn, 0, n)
	fileClients := make([]proto.RpcFileClient, 0, n)
	for i := 0; i < n; i++ {
		conn, err := grpc.NewClient(dialTarget, c.getDialOptions()...)
		if err != nil {
			for _, cc := range conns {
				_ = cc.Close()
			}
			c.lifeCancel()
			return nil, err
		}
		conns = append(conns, conn)
		fileClients = append(fileClients, proto.NewRpcFileClient(conn))
	}
	c.conns = conns
	c.conn = conns[0] // primary
	c.dataFileClients = fileClients
	c.inflight = make([]atomic.Int64, len(conns))
	c.file = fileClients[0] // primary File() stub
	c.fs = proto.NewRpcFsClient(conns[0])
	c.volume = proto.NewVolumeServiceClient(conns[0])
	c.version = proto.NewVersionServiceClient(conns[0])
	c.session = proto.NewSessionServiceClient(conns[0])
	c.handshake = NewSessionHandshake(c.session)
	// Launch registered background tasks on the client lifecycle context.
	// Close cancels lifeCtx, so each task returns on teardown.
	for _, fn := range c.backgroundTasks {
		go fn(c.lifeCtx)
	}
	return &c, nil
}

// launchRenewal starts fn on the client's lifecycle context after
// construction, the same way WithBackgroundTask would at construction time.
// The referral path uses it to start the certificate-renewal loop on whichever
// client survives as the final, returned one — only after it knows which leg
// that is — so a discarded resolver leg never owns the loop. Close cancels
// lifeCtx, so fn returns on teardown.
//
// It is a no-op for any Client implementation that is not *ClientImpl (e.g. the
// referral tests' in-package fake), keeping it usable through the Client seam.
func launchRenewal(c Client, fn func(ctx context.Context)) {
	if impl, ok := c.(*ClientImpl); ok {
		go fn(impl.lifeCtx)
	}
}

// ---------------------- Methods -----------------------

// GetEndpoint returns the gRPC ClientImpl endpoint
func (c *ClientImpl) GetEndpoint() string {
	return c.endpoint
}

// File returns the gRPC File client
func (c *ClientImpl) File() proto.RpcFileClient {
	return c.file
}

// DataFileClient returns the RpcFileClient for the least-in-flight pool
// connection and a release func that MUST be called exactly once when the
// stream finishes (use defer). See the Client interface doc for the full
// contract. With <=1 connection it returns the primary client with a no-op
// release (no atomic churn).
func (c *ClientImpl) DataFileClient() (proto.RpcFileClient, func()) {
	n := len(c.dataFileClients)
	if n <= 1 {
		return c.file, func() {}
	}
	// Pick the least-in-flight connection; ties resolve to the lowest index, so
	// a sequential (one-stream-at-a-time) workload always reuses conn 0 (warm
	// congestion window) while concurrent streams fan out to idle connections.
	best := 0
	bestLoad := c.inflight[0].Load()
	for i := 1; i < n; i++ {
		if l := c.inflight[i].Load(); l < bestLoad {
			best, bestLoad = i, l
		}
	}
	c.inflight[best].Add(1)
	return c.dataFileClients[best], func() { c.inflight[best].Add(-1) }
}

// Fs returns the gRPC Fs client
func (c *ClientImpl) Fs() proto.RpcFsClient {
	return c.fs
}

// Volume returns the gRPC Volume client
func (c *ClientImpl) Volume() proto.VolumeServiceClient {
	return c.volume
}

// Version returns the gRPC Version client.
func (c *ClientImpl) Version() proto.VersionServiceClient {
	return c.version
}

// Connect connects to the gRPC server and completes the session handshake.
// Returns the handshake error so callers can fail fast instead of discovering
// the broken state via SessionID() == "".
func (c *ClientImpl) Connect() error {
	for _, cc := range c.conns {
		cc.Connect()
	}
	// Bound session establishment: 3×metaTimeout covers TLS negotiation and the
	// unary SessionService/Create RPC against a slow or half-open server —
	// without letting gmountie mount hang forever. The Keepalive stream is
	// opened non-blocking on its own long-lived context inside Establish, so
	// cancelling this ctx only bounds the unary Create; the stream is not torn
	// down when this deadline fires.
	ctx, cancel := context.WithTimeout(c.lifeCtx, 3*c.metaTimeout)
	defer cancel()
	if err := c.handshake.Establish(ctx); err != nil {
		log.Log.Error("session handshake failed", zap.Error(err))
		return err
	}
	return nil
}

// Close closes the gRPC ClientImpl connection. Idempotent: only the first
// Close cancels the lifetime, closes the handshake, and tears down the
// connections. The per-client metrics collector set needs no teardown —
// the cache/io layers hold it directly (no package-global dispatcher).
func (c *ClientImpl) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	if c.lifeCancel != nil {
		c.lifeCancel()
	}
	if c.handshake != nil {
		_ = c.handshake.Close()
	}
	var firstErr error
	for _, cc := range c.conns {
		if err := cc.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SessionID returns the server-assigned session id obtained during Connect.
// Returns "" if the handshake has not completed (Connect not called or failed),
// or if c.handshake is nil (pre-construction guard).
func (c *ClientImpl) SessionID() string {
	if c.handshake == nil {
		return ""
	}
	return c.handshake.SessionID()
}

// BootEpoch returns the server's per-process boot epoch received during the
// most recent successful session Create. Returns "" if Connect has not been
// called, failed, or if c.handshake is nil.
func (c *ClientImpl) BootEpoch() string {
	if c.handshake == nil {
		return ""
	}
	return c.handshake.BootEpoch()
}

// SessionLive reports whether the keepalive-backed session is currently healthy
// (i.e. a keepalive stream is open and draining). Returns false before Connect
// is called, during session recovery, and after Close. Used by BasicAuthCredentials
// to omit redundant basic-auth metadata on steady-state RPCs.
func (c *ClientImpl) SessionLive() bool {
	if c.handshake == nil {
		return false
	}
	return c.handshake.IsHealthy()
}

// SessionProblem returns why the session is not live (see Client).
func (c *ClientImpl) SessionProblem() error {
	if c.handshake == nil {
		return nil
	}
	return c.handshake.Problem()
}

// MetaTimeout returns the per-RPC timeout for metadata operations.
func (c *ClientImpl) MetaTimeout() time.Duration {
	return c.metaTimeout
}

// IOTimeout returns the per-RPC timeout for data operations.
func (c *ClientImpl) IOTimeout() time.Duration {
	return c.ioTimeout
}

// RetryWindow returns the wall-clock budget for retrying a single FS op
// through transient failures. 0 means fail-fast (single attempt).
func (c *ClientImpl) RetryWindow() time.Duration { return c.retryWindow }

// Lifetime returns a context cancelled when the client is closed/unmounted.
// Long retries derive from it so they abort promptly on teardown.
func (c *ClientImpl) Lifetime() context.Context { return c.lifeCtx }

// PerFileConfig returns the bundled per-file knobs newly-opened GrpcFile
// instances inherit from this Client.
func (c *ClientImpl) PerFileConfig() PerFileConfig {
	return c.perFile
}

// Metrics returns the per-client collector set attached via WithMetrics
// (nil if none was attached). See the Client interface doc for how library
// consumers expose these via promhttp.
func (c *ClientImpl) Metrics() *metrics.Metrics {
	return c.metrics
}

// WhoAmI asks the server which identity the current OS user maps to on the
// given volume. The Caller is populated from os.Getuid / os.Getgid; this
// method is called at mount time, outside any FUSE op, so there is no
// FUSE context available.
func (c *ClientImpl) WhoAmI(ctx context.Context, volume string) (*proto.Identity, error) {
	return c.session.WhoAmI(ctx, &proto.WhoAmIRequest{
		Volume: volume,
		Caller: &proto.Caller{Owner: &proto.Owner{
			Uid: uint32(os.Getuid()),
			Gid: uint32(os.Getgid()),
		}},
	})
}

// uncompressed is for calls without a session: the server takes no compressed
// data from strangers.
var uncompressed = grpc.UseCompressor(encoding.Identity)

// beforeLogin reports whether the server may not know the session of a call: it
// has none, or it asks whether the server still knows it.
func beforeLogin(sessionID, method string) bool {
	return sessionID == "" || method == proto.SessionService_Create_FullMethodName || method == proto.SessionService_Resume_FullMethodName
}

// sessionIDUnaryInterceptor injects the current session_id into outgoing unary
// RPC metadata. It is a no-op when SessionID() is empty (i.e. during the
// initial SessionService/Create call) so Create hits full argon2 auth.
func (c *ClientImpl) sessionIDUnaryInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply interface{},
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if id := c.SessionID(); id != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, common.MetadataSessionID, id)
		}
		if beforeLogin(c.SessionID(), method) {
			opts = append(opts, uncompressed)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// sessionIDStreamInterceptor injects the current session_id into outgoing
// stream metadata. Read/Write/Subscribe/Keepalive are streams and must carry
// the session_id so they hit the fast path on the server.
func (c *ClientImpl) sessionIDStreamInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
		method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if id := c.SessionID(); id != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, common.MetadataSessionID, id)
		}
		if beforeLogin(c.SessionID(), method) {
			opts = append(opts, uncompressed)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
}

// getInterceptors returns the ClientImpl unary interceptors, including any
// extras registered via WithUnaryInterceptors. Built-ins (request-id,
// logging, session-id) run first; the per-instance in-flight interceptor
// (when metrics are attached via WithMetrics) runs next; extras run closest
// to the invoker.
func (c *ClientImpl) getInterceptors() []grpc.UnaryClientInterceptor {
	opts := []logging.Option{
		logging.WithLogOnEvents(logging.FinishCall),
		// Per-call lines are debug on the client: a failed call is retried
		// or surfaced by the caller with context (an unreachable server
		// used to print a raw JSON "finished call" warning before the CLI's
		// own error). Visible with --verbose.
		logging.WithLevels(func(codes.Code) logging.Level { return logging.LevelDebug }),
	}
	base := []grpc.UnaryClientInterceptor{
		commongrpc.ClientUnaryRequestID(),
		logging.UnaryClientInterceptor(commongrpc.InterceptorLogger(log.Log), opts...),
		c.sessionIDUnaryInterceptor(),
	}
	if c.metrics != nil {
		base = append(base, UnaryClientInFlightInterceptor(c.metrics))
	}
	return append(base, c.extraInterceptors...)
}

// getDialOptions returns the dial options. Transport credentials must be
// provided via WithDialOptions (see factory.go); there is no insecure fallback.
// resolverDialTarget returns the gRPC dial target for endpoint. A bare
// host:port is forced onto the passthrough resolver: gRPC's default "dns"
// resolver can stall ~20s per dial on some platforms (notably macOS, where
// Go's resolver path doesn't use the fast system resolver), paid on the first
// RPC of every freshly-dialed channel. passthrough hands the endpoint straight
// to the dialer (OS getaddrinfo at connect, ~ms). TLS ServerName is set
// explicitly in the transport credentials (built from the endpoint), so
// bypassing gRPC name resolution does not affect mTLS SNI. An endpoint that
// already carries a resolver scheme (e.g. "passthrough:///..." in tests) is
// returned unchanged.
func resolverDialTarget(endpoint string) string {
	if strings.Contains(endpoint, "://") {
		return endpoint
	}
	return "passthrough:///" + endpoint
}

// reconnectMaxDelay caps the gRPC reconnect backoff (see getDialOptions). With
// its jitter it stays below the time a file operation waits during a long
// outage (transport's outageGrace), so one started after it ended succeeds.
const reconnectMaxDelay = 2 * time.Second

func (c *ClientImpl) getDialOptions() []grpc.DialOption {
	streamInterceptors := append(
		[]grpc.StreamClientInterceptor{c.sessionIDStreamInterceptor()},
		c.extraStreamInterceptors...,
	)
	opts := []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(
			c.getInterceptors()...,
		),
		grpc.WithChainStreamInterceptor(streamInterceptors...),
		// Reconnect quickly after a server restart: gRPC's default backoff
		// grows to 120s, so a mount could sit idle long after the server is
		// back. Cap at reconnectMaxDelay.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  250 * time.Millisecond,
				Multiplier: 1.6,
				Jitter:     0.2,
				MaxDelay:   reconnectMaxDelay,
			},
			MinConnectTimeout: 5 * time.Second,
		}),
	}

	// Append the dial options (includes transport credentials from factory).
	opts = append(opts, c.dialOptions...)
	return opts
}
