package ops

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/pprof"
	"os"
	"time"

	pkgerrors "github.com/pkg/errors"
	"go.gmountie.dev/gmountie/pkg/server/config"
	servertls "go.gmountie.dev/gmountie/pkg/server/tls"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

// Server is the HTTP "ops" endpoint mounting /metrics, /healthz, /readyz,
// and /version. Owns no business logic — pure routing over supplied
// handlers and the readiness service. The same type also backs the optional
// plain metrics listener (NewMetricsServer); name distinguishes them in logs.
type Server struct {
	name    string
	setting string // the config key of the address
	lost    string // what does not work without this listener
	server  *http.Server
	tls     *tls.Config
}

// NewServer constructs an ops server bound to addr that delegates
// readiness checks to readiness. enablePprof flips the /debug/pprof/*
// handlers on; off by default because pprof leaks goroutine names and
// can stall the runtime under large captures. auth gates all endpoints
// with HTTP Basic auth when non-nil; pass nil for the auth.type: none
// path. A nil reload leaves the reload endpoint out. The underlying *http.Server is built synchronously here so Stop
// always has a non-nil target regardless of goroutine scheduling between
// Start and Stop.
func NewServer(
	addr string,
	readiness ReadinessChecker,
	enablePprof bool,
	auth *BasicAuth,
	reload *Reloader,
) *Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.Handle("/healthz", LivenessHandler())
	mux.Handle("/readyz", ReadinessHandler(readiness))
	mux.Handle("/version", VersionHandler())
	if reload != nil {
		mux.Handle("/ops/acl/reload", ReloadHandler(reload))
	}
	if enablePprof {
		// net/http/pprof registers on DefaultServeMux on import; we use a
		// private mux, so attach the handlers explicitly. Order matters
		// for /debug/pprof/ — index handler must come last so the
		// per-profile routes win pattern matching.
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		mux.HandleFunc("/debug/pprof/", pprof.Index)
	}
	return &Server{
		name: "ops", setting: "server.ops.addr", lost: "health checks and `gmountie reload`",
		// Timeouts guard the argon2-backed /ops/acl/reload (and the rest of the
		// surface) against Slowloris. WriteTimeout is deliberately generous so a
		// long pprof profile/trace capture (off by default) isn't truncated;
		// ReadHeaderTimeout/ReadTimeout still bound a slow-header attacker
		// (CQ-M3).
		server: &http.Server{
			Addr:              addr,
			Handler:           auth.Wrap(mux),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      120 * time.Second,
			IdleTimeout:       60 * time.Second,
		},
	}
}

// NewMetricsServer constructs the optional plain-HTTP listener serving ONLY
// /metrics (the same default Prometheus registry the ops listener serves).
// Deliberately unauthenticated and TLS-free: the surface is read-only
// telemetry and Prometheus-style scrapers can't present client certs — the
// node-exporter convention. Everything privileged on the ops surface (pprof,
// /ops/acl/reload, health) stays on the authenticated ops listener, so this
// must never grow more routes. Enabled by server.plain_metrics_addr (empty =
// disabled); bind it to cluster-internal networks only.
func NewMetricsServer(addr string) *Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	return &Server{
		name: "metrics", setting: "server.plain_metrics_addr", lost: "collecting metrics from it",
		// Slowloris guards for the unauthenticated scrape listener (CQ-M3).
		server: &http.Server{
			Addr:              addr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       60 * time.Second,
		},
	}
}

// ApplyTLS builds a TLS config from the ops TLS settings and attaches it to
// the server. When CertFile and KeyFile are both empty this is a no-op and the
// server remains plain HTTP. When ClientCAFile is set the resulting config
// requires and verifies client certificates (mTLS).
func (s *Server) ApplyTLS(cfg config.OpsTLSConfig) error {
	if cfg.CertFile == "" && cfg.KeyFile == "" {
		return nil
	}
	// Serve through the reloader so a rotated cert (cert-manager-style
	// file replacement) reaches new handshakes without a restart — the
	// operator's revocation reloads handshake against this listener.
	reloader, err := servertls.NewReloader(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return pkgerrors.Wrap(err, "load ops TLS keypair")
	}
	tc := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: reloader.GetCertificate,
	}
	if cfg.ClientCAFile != "" {
		caPEM, err := os.ReadFile(cfg.ClientCAFile)
		if err != nil {
			return pkgerrors.Wrap(err, "read ops client CA")
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return pkgerrors.New("ops client_ca_file: no valid PEM certificates")
		}
		tc.ClientCAs = pool
		tc.ClientAuth = tls.RequireAndVerifyClientCert
	}
	s.tls = tc
	s.server.TLSConfig = tc
	return nil
}

// tlsConfig is a test-only accessor for the attached tls.Config (nil = plain HTTP).
func (s *Server) tlsConfig() *tls.Config { return s.tls }

// NewServerWithTLS builds a minimal ops Server with TLS applied. When
// tlsCfg is empty (CertFile/KeyFile both unset) the server is plain HTTP.
// Used by tests; the production path is NewServer(...) followed by ApplyTLS in
// app.go.
func NewServerWithTLS(addr string, tlsCfg config.OpsTLSConfig) (*Server, error) {
	s := &Server{server: &http.Server{
		Addr:              addr,
		Handler:           http.NewServeMux(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      120 * time.Second,
		IdleTimeout:       60 * time.Second,
	}}
	if err := s.ApplyTLS(tlsCfg); err != nil {
		return nil, err
	}
	return s, nil
}

// Start blocks running ListenAndServe. Typical callers run it in a
// goroutine. Returns when the server stops.
func (s *Server) Start() {
	log.Log.Info("ops server starting",
		zap.String("listener", s.name), zap.String("addr", s.server.Addr))
	var err error
	if s.tls != nil {
		// Certs are already embedded in TLSConfig — pass empty strings.
		err = s.server.ListenAndServeTLS("", "")
	} else {
		err = s.server.ListenAndServe()
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Log.Error("the "+s.name+" listener is not running; files are still served, but "+s.lost+" will not work. "+
			"If another program uses the address, change "+s.setting,
			zap.String("listener", s.name), zap.String("addr", s.server.Addr), zap.Error(err))
	}
}

// Stop initiates graceful shutdown.
func (s *Server) Stop(ctx context.Context) error {
	return s.server.Shutdown(ctx)
}
