package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	prometheus "github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"golang.org/x/term"
	"google.golang.org/grpc/credentials"

	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/common/passhash"
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/controller"
	"go.gmountie.dev/gmountie/pkg/server/delegation"
	"go.gmountie.dev/gmountie/pkg/server/grpc"
	"go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/metrics"
	"go.gmountie.dev/gmountie/pkg/server/ops"
	"go.gmountie.dev/gmountie/pkg/server/service"
	servertls "go.gmountie.dev/gmountie/pkg/server/tls"
	"go.gmountie.dev/gmountie/pkg/server/watermark"
	"go.gmountie.dev/gmountie/pkg/utils/log"
)

type AppContext struct {
	// Config is the configuration for the server.
	Config         *config.Config
	VolumeService  service.VolumeService
	AuthService    service.AuthService
	SessionManager service.SessionManager
	Metrics        *metrics.Metrics
	Bus            io.EventBus
	// Revocation is the shared cert-serial blocklist. All three readers
	// (TLS handshake hook, gRPC auth interceptor, session reaper) and the
	// ops reload writer share this single pointer so updates are immediately
	// visible without restarting the server.
	Revocation *service.RevocationStore
	// BootEpoch is a random nonce minted once per server process. Returned on
	// session Create so clients can distinguish a true restart (new epoch)
	// from a same-process session reap (same epoch).
	BootEpoch string
	// Delegation is the write-delegation arbiter. Nil in configurations that
	// do not enable delegated writes (today: always non-nil after
	// NewServerAppContext).
	Delegation *delegation.Arbiter
	// Recalls is the per-session Recall stream registry used by the Arbiter
	// to push recall messages and correlate acks.
	Recalls *delegation.RecallRegistry
	// Watermark is the durable store for WAL replay seq-watermarks and
	// revoked delegation-generation sets, per (identity, volume). OSS default
	// is an embedded bbolt at $XDG_STATE_HOME/gmountie/watermark.db; the
	// cloud overrides it with a centralized impl via WithWatermarkStore.
	Watermark watermark.Store
}

// appContextOptions holds functional option state for NewServerAppContext.
type appContextOptions struct {
	watermarkStore watermark.Store
}

// AppContextOption is a functional option for NewServerAppContext.
type AppContextOption func(*appContextOptions)

// WithWatermarkStore overrides the default embedded bbolt watermark store with
// the provided implementation. The cloud passes a centralized store here so
// that WAL watermarks are shared across server replicas.
func WithWatermarkStore(s watermark.Store) AppContextOption {
	return func(o *appContextOptions) {
		o.watermarkStore = s
	}
}

// NewServerAppContext creates a new ServerContext. Callers may pass
// AppContextOption values to override defaults; existing call sites that pass
// no options are unaffected (variadic zero-value behaviour).
func NewServerAppContext(cfg *config.Config, opts ...AppContextOption) (*AppContext, error) {
	o := &appContextOptions{}
	for _, opt := range opts {
		opt(o)
	}

	m := metrics.NewMetrics()
	volNames := make([]string, 0, len(cfg.Volumes))
	for _, v := range cfg.Volumes {
		volNames = append(volNames, v.Name)
	}
	m.SetKnownVolumes(volNames) // bound label cardinality to configured volumes
	// Register against the default registerer so the existing /metrics
	// scrape handler picks them up. Register (not MustRegister)
	// tolerates already-registered collectors so the same default
	// registerer survives `go test -count=N`.
	if err := m.Register(prometheus.DefaultRegisterer); err != nil {
		log.Log.Warn("register server metrics", zap.Error(err))
	}

	warnIfIdentityEnforcementUnprivileged()
	volumeService, err := service.NewVolumeService(cfg, service.WithMetrics(m))
	if err != nil {
		return nil, errors.Wrap(err, "build volume service")
	}
	authService := service.NewAuthServiceFromConfig(cfg.Auth)

	bus := io.NewLocalEventBus(io.EventBusOptions{
		BufferSize:        cfg.Server.SubscribeBufferSize,
		HeartbeatInterval: cfg.Server.SubscribeHeartbeatInterval,
		Metrics:           m,
	})

	// Write-caching (delegation) machinery, per server.delegation.policy.
	// "off" builds none of it: no arbiter (every arbitration/grant call is a
	// nil no-op), no recall registry (Recall is refused), and no watermark
	// DB (Apply is refused) — the server-side kill switch.
	var (
		wmStore watermark.Store
		recalls *delegation.RecallRegistry
		arbiter *delegation.Arbiter
		onReap  func(string)
	)
	if policy := cfg.Server.Delegation.Policy; policy == "" || policy == config.DelegationPolicyOff {
		if o.watermarkStore != nil {
			log.Log.Warn("WithWatermarkStore ignored: server.delegation.policy is off (write caching disabled)")
		}
	} else {
		// Resolve the watermark store first: the arbiter needs it at
		// construction time (to call RevokeGen on handoff). Use the injected
		// impl if provided, otherwise open the default embedded bbolt at
		// $XDG_STATE_HOME/gmountie/watermark.db.
		wmStore = o.watermarkStore
		if wmStore == nil {
			wmPath := resolveWatermarkPath()
			if err := os.MkdirAll(filepath.Dir(wmPath), 0o755); err != nil {
				return nil, errors.Wrap(err, "ensure watermark dir")
			}
			wmStore, err = watermark.OpenBBolt(wmPath)
			if err != nil {
				return nil, errors.Wrap(err, "open watermark store")
			}
		}
		// Construct the registry + arbiter before the SessionManager so the
		// arbiter.ReleaseSession hook can be wired as OnReap.
		recalls, arbiter = newDelegation(cfg, bus, wmStore, m)
		onReap = arbiter.ReleaseSession
	}
	sessionMgr := service.NewSessionManager(service.SessionManagerOptions{
		Metrics:              m,
		GracePeriod:          cfg.Server.Session.GracePeriod,
		IdempotencyCacheSize: cfg.Server.Session.IdempotencyCacheSize,
		MaxOpenFiles:         cfg.Server.Session.MaxOpenFiles,
		MaxOpenFilesPerUser:  cfg.Server.Session.MaxOpenFilesPerUser,
		MaxSessionsPerUser:   cfg.Server.Session.MaxPerUser,
		OnReap:               onReap,
	})
	revocation := service.NewRevocationStore()
	revocation.Set(revokedSerialsFromConfig(cfg))
	bootEpoch := uuid.NewString()

	return &AppContext{
		Config:         cfg,
		VolumeService:  volumeService,
		AuthService:    authService,
		SessionManager: sessionMgr,
		Metrics:        m,
		Bus:            bus,
		Revocation:     revocation,
		BootEpoch:      bootEpoch,
		Delegation:     arbiter,
		Recalls:        recalls,
		Watermark:      wmStore,
	}, nil
}

// revokedSerialsFromConfig extracts the startup blocklist from config. Both
// basic and mtls auth use *BasicAuthConfig (NewMTLSAuthConfig also returns
// that type), so a single type assertion covers both modes. Loaded at startup
// so a restart is fail-closed — a revoked cert in config stays blocked across
// server restarts without depending on the ops reload handler.
func revokedSerialsFromConfig(cfg *config.Config) []string {
	if bac, ok := cfg.Auth.(*config.BasicAuthConfig); ok {
		return bac.RevokedSerials
	}
	// Defensive: if a future auth type that supports revocation is ever added as
	// a separate concrete type, returning nil here would start the server with
	// an empty blocklist — a silent fail-OPEN on restart. Surface it loudly so
	// it can't pass unnoticed. (Today mtls is *BasicAuthConfig, so unreachable.)
	if cfg.Auth != nil && cfg.Auth.GetType() == commonconfig.AuthConfigTypeMTLS {
		log.Log.Error("revokedSerialsFromConfig: mTLS auth config is not *BasicAuthConfig; " +
			"cert-serial blocklist will be EMPTY (fail-open on restart) — wire the new type here")
	}
	return nil
}

// GetGrpcServices returns the gRPC services.
func (c *AppContext) GetGrpcServices() []grpc.ServiceRegistrar {
	return []grpc.ServiceRegistrar{
		controller.NewGrpcServer(c.VolumeService, c.SessionManager, c.Bus, c.Metrics, c.Delegation, c.Recalls, c.Watermark),
		controller.NewRpcFileServer(c.VolumeService, c.SessionManager, c.Metrics, c.Config.Server.FrameSizeBytes, c.Bus, c.Delegation),
		controller.NewVolumeService(c.VolumeService),
		controller.NewSessionController(c.SessionManager, c.VolumeService, c.BootEpoch, c.Watermark),
		controller.NewVersionController(c.Config.Server.FrameSizeBytes),
	}
}

// allVolumePaths returns the roots of every configured volume. Empty when no
// volumes are configured, which MultiPathReadinessChecker treats as not-ready:
// a server with no volumes shouldn't pass /readyz.
// volumeRootCheck verifies each volume still serves the directory at its
// configured path (see io.RootChecker).
func volumeRootCheck(cfg *config.Config, appCtx *AppContext) func() error {
	return func() error {
		if appCtx == nil || appCtx.VolumeService == nil {
			return nil
		}
		for _, v := range cfg.Volumes {
			fs, err := appCtx.VolumeService.GetVolumeFileSystem(v.Name)
			if err != nil {
				continue
			}
			if err := fs.CheckRoot(); err != nil {
				return err
			}
		}
		return nil
	}
}

func allVolumePaths(cfg *config.Config) []string {
	paths := make([]string, 0, len(cfg.Volumes))
	for _, v := range cfg.Volumes {
		paths = append(paths, v.Path)
	}
	return paths
}

// newOpsServer builds the ops HTTP server and applies operator mTLS when
// configured. ApplyTLS is part of construction here so a future change cannot
// drop it and silently serve the mutating /ops/acl/reload endpoint as plaintext
// — a missing/invalid keypair fails the build (and thus startup) instead.
func newOpsServer(cfg *config.Config, appCtx *AppContext, health ops.ServingChecker, reload *ops.Reloader) (*ops.Server, error) {
	readiness := ops.MultiPathReadinessChecker{
		Paths:     allVolumePaths(cfg),
		Health:    health,
		RootCheck: volumeRootCheck(cfg, appCtx),
	}
	srv := ops.NewServer(
		cfg.Server.Ops.Addr,
		readiness,
		cfg.Server.Pprof,
		ops.NewBasicAuth(cfg.Server.Ops.Auth.Users),
		reload,
	)
	if err := srv.ApplyTLS(cfg.Server.Ops.TLS); err != nil {
		return nil, errors.Wrap(err, "configure ops TLS")
	}
	return srv, nil
}

// Start runs the server until ctx is cancelled. On cancellation it triggers a
// graceful shutdown bounded by shutdownDeadline; if that doesn't complete in
// time it forces a stop. Returns the first non-nil error among serve errors
// and shutdown errors.
func Start(ctx context.Context, cfg *config.Config) error {
	const shutdownDeadline = 30 * time.Second

	if cfg.Log != nil {
		if err := log.Reconfigure(*cfg.Log, os.Stderr); err != nil {
			return errors.Wrap(err, "configure logger")
		}
	}

	if err := cfg.ValidateVolumePaths(); err != nil {
		return errors.Wrap(err, "invalid volume configuration")
	}

	appCtx, err := NewServerAppContext(cfg)
	if err != nil {
		return errors.Wrap(err, "build app context")
	}

	// Resolve TLS before building the listener so a cert failure aborts
	// before any socket is bound.
	bind := net.JoinHostPort(cfg.Server.Address, strconv.FormatUint(uint64(cfg.Server.Port), 10))
	var serverCreds credentials.TransportCredentials
	if !cfg.Server.TLS.Disabled {
		certPath, keyPath := resolveCertPaths(cfg.Server.TLS)
		// EnsureCertificate keeps the generate-on-first-boot + fail-fast
		// behavior; the Reloader then owns the pair so a rotated cert is
		// picked up at the next handshake without a restart.
		fp, err := EnsureCertificate(cfg)
		if err != nil {
			return err
		}
		reloader, err := servertls.NewReloader(certPath, keyPath,
			servertls.WithMetrics(appCtx.Metrics))
		if err != nil {
			return errors.Wrap(err, "init server cert reloader")
		}
		tlsCfg := &tls.Config{
			MinVersion:     minTLSVersion(cfg.Server.TLS.MinVersion),
			NextProtos:     []string{"h2"},
			GetCertificate: reloader.GetCertificate,
		}
		// mTLS: require + verify client certificates against the configured CA.
		if cfg.Auth.GetType() == commonconfig.AuthConfigTypeMTLS {
			if cfg.Server.TLS.ClientCAFile == "" {
				return errors.New("auth.type: mtls requires server.tls.client_ca_file")
			}
			caPEM, err := os.ReadFile(cfg.Server.TLS.ClientCAFile)
			if err != nil {
				return errors.Wrap(err, "read client CA file")
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return errors.New("server.tls.client_ca_file: no valid PEM certificates found")
			}
			tlsCfg.ClientCAs = pool
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
			tlsCfg.VerifyPeerCertificate = func(_ [][]byte, verifiedChains [][]*x509.Certificate) error {
				return rejectIfRevoked(appCtx.Revocation, verifiedChains)
			}
			log.Log.Info("mTLS client authentication enabled",
				zap.String("client_ca_file", cfg.Server.TLS.ClientCAFile))
		}
		serverCreds = grpc.CloseOnCertExpiry(credentials.NewTLS(tlsCfg))
		log.Log.Info("server TLS enabled",
			zap.String("cert_path", certPath),
			zap.String("fingerprint", fp))
	} else {
		if cfg.Auth.GetType() == commonconfig.AuthConfigTypeMTLS {
			return errors.New("auth.type: mtls is incompatible with server.tls.disabled")
		}
		if !isLoopback(bind) {
			return errors.Errorf("server.tls.disabled=true requires a loopback bind address (got %q)", bind)
		}
		log.Log.Warn("server TLS DISABLED — every connection is plaintext (dev mode)",
			zap.String("bind", bind))
	}

	grpcOpts := []grpc.ServerOption{
		grpc.WithExtraUnaryInterceptors(
			grpc.UnaryServerMetricsInterceptor(appCtx.Metrics),
		),
		grpc.WithExtraStreamInterceptors(
			grpc.StreamServerMetricsInterceptor(appCtx.Metrics),
		),
		// Wire the same SessionManager the SessionController uses so that
		// principals bound at Create are visible to the AuthInterceptor.
		grpc.WithSessionManager(appCtx.SessionManager),
		// Wire the shared RevocationStore so the AuthInterceptor can deny
		// blocked cert serials per-RPC (covers already-established conns).
		grpc.WithRevocation(appCtx.Revocation),
		// Wire the custom collectors so auth denials are counted/logged.
		grpc.WithMetrics(appCtx.Metrics),
	}
	if serverCreds != nil {
		grpcOpts = append(grpcOpts, grpc.WithCredentials(serverCreds))
	}
	s := grpc.NewServer(
		cfg,
		appCtx.AuthService,
		appCtx.GetGrpcServices(),
		grpcOpts...,
	)

	// An embedder's config may leave the address empty; net/http would read that
	// as every interface.
	if cfg.Server.Ops.Addr == "" {
		cfg.Server.Ops.Addr = config.DefaultOpsAddr
	}
	// Validate ops config before binding any socket.
	if err := validateOpsConfig(cfg.Server.Ops); err != nil {
		return errors.Wrap(err, "ops config")
	}

	// Build the ops HTTP server (/metrics, /healthz, /readyz, /version,
	// /ops/acl/reload) with operator mTLS applied when configured.
	reload := ops.NewReloader(cfg, appCtx.VolumeService, appCtx.AuthService, appCtx.SessionManager, appCtx.Revocation)
	defer reloadOnHangup(reload)()
	opsServer, err := newOpsServer(cfg, appCtx, s.HealthService, reload)
	if err != nil {
		return errors.Wrap(err, "build ops server")
	}
	go opsServer.Start()

	// Optional plain metrics listener (server.plain_metrics_addr): /metrics only,
	// unauthenticated by design so in-cluster scrapers need no client cert —
	// see ops.NewMetricsServer. Disabled when the addr is empty (the default).
	var metricsServer *ops.Server
	if cfg.Server.PlainMetricsAddr != "" {
		metricsServer = ops.NewMetricsServer(cfg.Server.PlainMetricsAddr)
		go metricsServer.Start()
	}

	// stopHTTP gracefully stops an ops-package HTTP listener with a bounded
	// deadline; nil (a disabled metrics listener) is skipped.
	stopHTTP := func(label string, srv *ops.Server) {
		if srv == nil {
			return
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := srv.Stop(stopCtx); err != nil {
			log.Log.Warn(label+" server stop returned error", zap.Error(err))
		}
		cancel()
	}

	// Clients send the final mode of a new file: their kernel has applied the
	// user's umask already, and this process's own must not cut it further.
	// Files of the server itself are all created with explicit modes.
	syscall.Umask(0)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- s.Serve()
	}()

	select {
	case err := <-serveErr:
		if err != nil {
			return errors.Wrap(err, "failed to start server")
		}
		return nil
	case <-ctx.Done():
		log.Log.Info("shutdown signal received; draining in-flight requests",
			zap.Duration("deadline", shutdownDeadline))

		// Flip health to NOT_SERVING immediately so external probes see
		// the drain before GracefulStop runs.
		s.HealthService.SetNotServing()
		// Clients detaching during the drain are not gone: their sessions'
		// grace reapers must not revoke their delegations (that would fence
		// their pending write-cached ops after the restart).
		appCtx.SessionManager.BeginShutdown()

		stopped := make(chan struct{})
		go func() {
			s.Stop(true)
			close(stopped)
		}()

		select {
		case <-stopped:
			if err := appCtx.SessionManager.Stop(context.Background()); err != nil {
				log.Log.Warn("session manager stop returned error", zap.Error(err))
			}
			appCtx.Bus.Close()
			if appCtx.Watermark == nil {
				// delegation policy off: no watermark store was opened
			} else if err := appCtx.Watermark.Close(); err != nil {
				log.Log.Warn("watermark store close returned error", zap.Error(err))
			}
			stopHTTP("ops", opsServer)
			stopHTTP("metrics", metricsServer)
			log.Log.Info("server shut down gracefully")
			return nil
		case <-time.After(shutdownDeadline):
			log.Log.Warn("graceful shutdown timed out; forcing stop")
			s.Stop(false)
			sessCtx, sessCancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := appCtx.SessionManager.Stop(sessCtx); err != nil {
				log.Log.Warn("session manager stop returned error", zap.Error(err))
			}
			sessCancel()
			appCtx.Bus.Close()
			if appCtx.Watermark == nil {
				// delegation policy off: no watermark store was opened
			} else if err := appCtx.Watermark.Close(); err != nil {
				log.Log.Warn("watermark store close returned error", zap.Error(err))
			}
			stopHTTP("ops", opsServer)
			stopHTTP("metrics", metricsServer)
			return errors.New("shutdown deadline exceeded")
		}
	}
}

// reloadOnHangup reloads the config on every SIGHUP, as service managers expect
// (systemctl reload), until the returned func is called. In a terminal SIGHUP
// means the terminal was closed, so there it still ends the server.
func reloadOnHangup(reload *ops.Reloader) (stop func()) {
	if term.IsTerminal(int(os.Stdin.Fd())) {
		return func() {}
	}
	hangup := make(chan os.Signal, 1)
	done := make(chan struct{})
	signal.Notify(hangup, syscall.SIGHUP)
	go func() {
		for {
			select {
			case <-hangup:
				_, _ = reload.Reload() // logs the outcome
			case <-done:
				return
			}
		}
	}()
	return func() {
		signal.Stop(hangup)
		close(done)
	}
}

// EnsureCertificate loads the server's TLS certificate, generating a
// self-signed one on first boot, and returns its fingerprint (the value a
// client pins). Start calls it; `gmountie serve` calls it early on first run
// so the banner can show the fingerprint.
func EnsureCertificate(cfg *config.Config) (string, error) {
	certPath, keyPath := resolveCertPaths(cfg.Server.TLS)
	if err := os.MkdirAll(filepath.Dir(certPath), 0o755); err != nil {
		return "", errors.Wrap(err, "ensure cert dir")
	}
	bind := net.JoinHostPort(cfg.Server.Address, strconv.FormatUint(uint64(cfg.Server.Port), 10))
	_, _, fp, err := servertls.LoadOrGenerate(certPath, keyPath, hostFromBind(bind))
	if err != nil {
		return "", errors.Wrap(err, "load/generate server cert")
	}
	return fp, nil
}

// resolveCertPaths returns the cert + key paths to use. When config is unset
// they default to $XDG_STATE_HOME/gmountie/server.{crt,key}. Pure resolution —
// no I/O. Matches the path the `gmountie fingerprint` subcommand reads.
func resolveCertPaths(cfg config.TLSConfig) (certPath, keyPath string) {
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		return cfg.CertFile, cfg.KeyFile
	}
	base := filepath.Join(commonconfig.XDG().StateHome, "gmountie")
	return filepath.Join(base, "server.crt"), filepath.Join(base, "server.key")
}

// newDelegation builds the in-memory delegation state (recall registry +
// arbiter with its grant table) for cfg's policy over the durable store wm.
func newDelegation(cfg *config.Config, bus io.EventBus, wm watermark.Store, m *metrics.Metrics) (*delegation.RecallRegistry, *delegation.Arbiter) {
	dcfg := delegation.Config{
		Cooldown:    delegation.CooldownConfigDefault(),
		Metrics:     &delegationMetricsAdapter{m: m},
		ReclaimWait: cfg.Server.Delegation.ReclaimWait,
		DormantTTL:  cfg.Server.Delegation.DormantTTL,
	}
	if cfg.Server.Delegation.Policy == config.DelegationPolicyExclusive {
		// Single writer: grant only while no OTHER session is subscribed to
		// the volume (every mount holds exactly one Subscribe stream). A
		// newcomer's first contending RPC recalls the holder through the
		// normal arbitration path, and further grants are refused while both
		// are mounted.
		dcfg.GrantGate = func(owner, volume string) bool {
			return !bus.HasOtherSubscribers(volume, owner)
		}
	}
	recalls := delegation.NewRecallRegistry(cfg.Server.Session.GracePeriod)
	return recalls, delegation.NewArbiter(recalls, dcfg, time.Now, wm)
}

// RebuildDelegation discards the in-memory delegation state (grant table,
// recall registry) and builds a fresh one over the same durable watermark
// store — exactly what a server process restart does. No-op when delegation
// is off. Callers must rebuild the gRPC services (GetGrpcServices) and any
// SessionManager OnReap hook afterwards. Used by crash-simulation tests.
func (c *AppContext) RebuildDelegation() {
	if c.Delegation == nil {
		return
	}
	c.Recalls, c.Delegation = newDelegation(c.Config, c.Bus, c.Watermark, c.Metrics)
}

// resolveWatermarkPath returns the default bbolt path for the watermark store.
// Pure resolution — no I/O. Mirrors resolveCertPaths: same base dir, different
// file. The caller is responsible for MkdirAll before opening.
func resolveWatermarkPath() string {
	return filepath.Join(commonconfig.XDG().StateHome, "gmountie", "watermark.db")
}

// minTLSVersion maps a "1.2" / "1.3" string to the tls.Version* constant. The
// caller normalizes empty to "1.3" before calling; unknown values fall through
// to TLS 1.3 with a warning. Validation already restricts to {1.2, 1.3}.
func minTLSVersion(s string) uint16 {
	switch s {
	case "1.2":
		return tls.VersionTLS12
	default:
		return tls.VersionTLS13
	}
}

// hostFromBind extracts the host part of a "host:port" bind string for cert SAN.
// Falls back to "gmountie-server" when no host is given (":9244").
func hostFromBind(bind string) string {
	if bind == "" {
		return "gmountie-server"
	}
	host, _, err := net.SplitHostPort(bind)
	if err != nil || host == "" || host == "0.0.0.0" || host == "::" {
		return "gmountie-server"
	}
	return host
}

// validateOpsConfig checks the ops config for unsafe combinations at startup.
// Rules:
//   - auth.type: none is only allowed on loopback addresses.
//   - auth.type: basic requires at least one user and every user's PasswordHash
//     must be a valid argon2id PHC string.
//   - auth.type: basic on a NON-loopback bind additionally requires ops TLS
//     (cert_file/key_file) — otherwise operator passwords and the mutating
//     /ops/acl/reload endpoint travel in cleartext. Mirrors the gRPC plane's
//     "tls.disabled ⇒ loopback only" rule and the mtls branch below.
func validateOpsConfig(ops config.OpsConfig) error {
	authType := ops.Auth.Type
	if authType == "" || authType == "none" {
		if !isLoopback(ops.Addr) {
			return errors.Errorf(
				"server.ops.addr %q requires server.ops.auth.type: basic "+
					"(only loopback addresses can run without auth)",
				ops.Addr,
			)
		}
		return nil
	}
	if authType == "basic" {
		if !isLoopback(ops.Addr) && (ops.TLS.CertFile == "" || ops.TLS.KeyFile == "") {
			return errors.Errorf(
				"server.ops.addr %q with auth.type: basic requires server.ops.tls.cert_file "+
					"and key_file (basic credentials must not travel plaintext off-loopback)",
				ops.Addr,
			)
		}
		if len(ops.Auth.Users) == 0 {
			return errors.New("server.ops.auth.type: basic requires at least one entry in server.ops.auth.users")
		}
		for i, u := range ops.Auth.Users {
			if !passhash.IsHashed(u.PasswordHash) {
				return errors.Errorf(
					"server.ops.auth.users[%d].password_hash must be a $argon2id$ PHC string; "+
						"run 'gmountie genpass' and paste the output",
					i,
				)
			}
		}
	}
	if authType == "mtls" {
		if ops.TLS.CertFile == "" || ops.TLS.KeyFile == "" || ops.TLS.ClientCAFile == "" {
			return errors.New(
				"server.ops.auth.type: mtls requires server.ops.tls.cert_file, " +
					"key_file and client_ca_file",
			)
		}
		return nil
	}
	return nil
}

// isLoopback returns true when the bind addr is on 127.0.0.0/8 or [::1]. Used
// to gate the tls.disabled escape hatch.
func isLoopback(bind string) bool {
	host, _, err := net.SplitHostPort(bind)
	if err != nil {
		host = bind
	}
	if host == "localhost" {
		return true
	}
	// An empty host (":9090") listens on every interface.
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// rejectIfRevoked is the VerifyPeerCertificate body: it rejects a verified
// chain whose leaf serial is blocked. Called at the TLS handshake so a newly
// revoked cert is denied on NEW connections immediately; the per-RPC interceptor
// check covers already-established connections. Safe under concurrent handshakes:
// RevocationStore.IsBlocked is an atomic load.
func rejectIfRevoked(rs *service.RevocationStore, verifiedChains [][]*x509.Certificate) error {
	if len(verifiedChains) == 0 || len(verifiedChains[0]) == 0 {
		return nil
	}
	if rs.IsBlocked(service.SerialKey(verifiedChains[0][0].SerialNumber)) {
		return errors.New("client certificate revoked")
	}
	return nil
}

// delegationMetricsAdapter bridges delegation.Metrics to *metrics.Metrics so
// the arbiter package stays free of a direct metrics import (dependency inversion).
type delegationMetricsAdapter struct{ m *metrics.Metrics }

func (a *delegationMetricsAdapter) GrantsActiveSet(n int) {
	a.m.DelegationGrantsActive.Set(float64(n))
}
func (a *delegationMetricsAdapter) RecallInc()             { a.m.DelegationRecallInc() }
func (a *delegationMetricsAdapter) CooldownTripInc()       { a.m.DelegationCooldownTripInc() }
func (a *delegationMetricsAdapter) FenceInc(reason string) { a.m.DelegationFenceInc(reason) }
func (a *delegationMetricsAdapter) RecallFailureInc()      { a.m.DelegationRecallFailureInc() }
func (a *delegationMetricsAdapter) GrantsDormantSet(n int) { a.m.DelegationGrantsDormantSet(n) }

// warnIfIdentityEnforcementUnprivileged emits a loud startup warning when the
// server is running unprivileged on Linux. The per-request identity-bound
// filesystem sets the resolved identity's credentials via
// setfsuid/setfsgid/setgroups, which require root (or CAP_SETUID+CAP_SETGID).
// Without them, BindIdentity skips the identity layer and every operation runs
// as the server's own user — i.e. permission enforcement is DISABLED. We warn
// rather than refuse to start so local development without privileges remains
// possible.
func warnIfIdentityEnforcementUnprivileged() {
	if runtime.GOOS == "linux" && syscall.Geteuid() != 0 {
		log.Log.Warn("server is not running as root; identity enforcement is DISABLED",
			zap.String("detail", "per-request setfsuid/setfsgid/setgroups require root "+
				"(or CAP_SETUID+CAP_SETGID); without them all operations run as the "+
				"server's own user and per-principal permissions are NOT enforced"))
	}
}
