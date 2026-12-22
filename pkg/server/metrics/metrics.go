package metrics

import (
	"sync/atomic"

	"errors"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics is the set of custom server collectors. Construct via NewMetrics
// and register against a Registerer separately so tests use a fresh
// registry without polluting the global one.
// UnknownVolumeLabel replaces any client-supplied volume name that is not a
// configured volume, so metric label cardinality stays bounded by the config.
const UnknownVolumeLabel = "_unknown"

type Metrics struct {
	// knownVolumes is the configured volume set (nil = no filtering, e.g. in
	// tests). Volume labels come from client requests BEFORE the volume is
	// validated; without this, a client looping over random volume names
	// created new time series forever (unbounded server memory and scrape
	// size).
	knownVolumes    atomic.Pointer[map[string]struct{}]
	OpenFiles       *prometheus.GaugeVec
	Bytes           *prometheus.CounterVec
	RpcErrors       *prometheus.CounterVec
	RequestDuration *prometheus.HistogramVec
	SessionsActive  prometheus.Gauge
	// SessionsReaped counts sessions removed, by reason (grace_expired,
	// revoked, shutdown), so operators can tell normal grace reaps from
	// revocation-driven or shutdown reaps (OB-L1).
	SessionsReaped *prometheus.CounterVec
	// AuthFailures counts denied authentications, per method and reason
	// (no_credentials, unknown_user, wrong_password, authorize_error, nil_user, revoked). The AuthInterceptor sits ahead of
	// the finish-call logger and the metrics interceptors, so without this a
	// denial emits nothing at all (OB-H1).
	AuthFailures *prometheus.CounterVec

	// PreLoginDrops counts connections closed before they logged in, per
	// reason (too_many_connections, too_much_data). Growth means a flood.
	PreLoginDrops *prometheus.CounterVec

	// TLSReloadFailures counts failed server-cert reload attempts (stat blip,
	// cert/key mismatch, unparsable PEM). The Reloader fails open — it keeps
	// serving the last good pair — so without this counter a stuck-stale cert
	// is invisible (OB-M2).
	TLSReloadFailures prometheus.Counter
	// TLSLastReloadUnixtime is the wall-clock time of the last SUCCESSFUL cert
	// reload. Alert on staleness to catch a reloader that's failing open.
	TLSLastReloadUnixtime prometheus.Gauge

	// Subscribe counters (Sub-spec D).
	SubscribeEventsEmitted *prometheus.CounterVec
	SubscribeSubscribers   *prometheus.GaugeVec
	SubscribeDroppedSlow   *prometheus.CounterVec

	// Delegation metrics (Del-spec).
	// DelegationGrantsActive is the number of currently-held delegations (grants
	// not yet recalled or released). Gauged so sudden drops (reap storm) show up.
	DelegationGrantsActive prometheus.Gauge
	// DelegationRecalls counts successful recall RTTs (the holder acked before
	// the timeout). Monotone so a recall storm shows up as a rate spike.
	DelegationRecalls prometheus.Counter
	// DelegationCooldownTrips counts how often a root entered cooldown after a
	// recall. A rising rate signals write-write contention on the same subtree.
	DelegationCooldownTrips prometheus.Counter

	// ConfinementDenials counts openat2 RESOLVE_BENEATH boundary rejections
	// (a wire path that tried to escape the volume root via .. or an out-of-tree
	// symlink), per volume and op. These map to a plain EACCES on the wire, so
	// without this counter a path-traversal probe is indistinguishable from an
	// ordinary permission denial and leaves no trace (OB-H confinement).
	ConfinementDenials *prometheus.CounterVec
	// AuthzDenials counts per-volume authorization rejections that happen AFTER
	// transport auth — ACL deny, cert-scope deny, missing principal — per volume
	// and reason. The AuthFailures counter only covers the gRPC AuthInterceptor;
	// these denials run later in VolumeService and would otherwise fold into the
	// generic rpc_errors_total{code=PermissionDenied} alongside filesystem EACCES.
	AuthzDenials *prometheus.CounterVec
	// IdentityResolveFailures counts per-volume identity-mapping resolution
	// failures (system/static modes) per volume, mode, and reason. A getent/id
	// outage silently denies every mapped user without this signal.
	IdentityResolveFailures *prometheus.CounterVec

	// FsErrors counts filesystem errors returned IN-BAND (gRPC OK, a non-OK
	// FsError status in the reply), per volume, op and errno. ENOSPC / EIO /
	// EROFS on the server's disk used to be invisible: rpc_errors_total only
	// sees gRPC failures and the finish-call log line is debug for OK calls.
	FsErrors *prometheus.CounterVec
	// DelegationFences counts gens revoked, per reason (handoff,
	// unreachable_holder, reclaim_timeout, dormant_ttl, released, untagged):
	// each one makes its holder's un-flushed writes land in quarantine.
	DelegationFences *prometheus.CounterVec
	// DelegationRecallFailures counts recalls that failed (timeout, send
	// error, holder abort) — the contender got EAGAIN.
	DelegationRecallFailures prometheus.Counter
	// DelegationGrantsDormant is the number of grants whose holder is gone
	// (session reaped / server restarted) and has not reclaimed them yet.
	DelegationGrantsDormant prometheus.Gauge
	// WalAppliesFenced counts Apply streams halted because an op carried a
	// revoked (fenced) gen, per volume.
	WalAppliesFenced *prometheus.CounterVec
}

// NewMetrics constructs the set of server collectors. They are NOT
// registered — call MustRegister or Register on a chosen Registerer.
func NewMetrics() *Metrics {
	return &Metrics{
		// Per-volume only — deliberately NO per-session label: session ids are
		// bearer tokens (must never appear in /metrics, see common.FingerprintID)
		// and even fingerprinted they'd leak one label series per session for
		// the server's lifetime. Per-session fd detail belongs in logs.
		OpenFiles: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gmountie_server_open_files",
			Help: "Number of file descriptors currently open on the server, per volume.",
		}, []string{"volume"}),
		Bytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_bytes_total",
			Help: "Total bytes transferred per volume and direction (in=write, out=read).",
		}, []string{"volume", "direction"}),
		RpcErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_rpc_errors_total",
			Help: "Count of non-OK gRPC RPCs per volume, op, and grpc status code.",
		}, []string{"volume", "op", "code"}),
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gmountie_server_request_duration_seconds",
			Help:    "Per-RPC handler duration in seconds, per volume and op.",
			Buckets: prometheus.DefBuckets,
		}, []string{"volume", "op"}),
		SessionsActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gmountie_server_sessions_active",
			Help: "Number of active sessions (created and not yet reaped).",
		}),
		SessionsReaped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_sessions_reaped_total",
			Help: "Count of sessions reaped, per reason (grace_expired, revoked, shutdown).",
		}, []string{"reason"}),
		AuthFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_auth_failures_total",
			Help: "Count of denied authentications, per method and reason.",
		}, []string{"method", "reason"}),
		PreLoginDrops: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_prelogin_drops_total",
			Help: "Count of connections closed before they logged in, per reason.",
		}, []string{"reason"}),
		TLSReloadFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gmountie_server_tls_reload_failures_total",
			Help: "Count of failed server-cert reload attempts (reloader fails open, serving the last good pair).",
		}),
		TLSLastReloadUnixtime: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gmountie_server_tls_last_reload_unixtime_seconds",
			Help: "Unix time of the last successful server-cert reload.",
		}),
		SubscribeEventsEmitted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_subscribe_events_emitted_total",
			Help: "Subscribe events emitted to subscribers per kind.",
		}, []string{"kind"}),
		SubscribeSubscribers: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gmountie_subscribe_subscribers",
			Help: "Number of active Subscribe stream clients per volume.",
		}, []string{"volume"}),
		SubscribeDroppedSlow: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_subscribe_dropped_slow_total",
			Help: "Subscribe events dropped due to slow consumers per volume.",
		}, []string{"volume"}),
		DelegationGrantsActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gmountie_delegation_grants_active",
			Help: "Number of currently-held delegations (grants not yet recalled or released).",
		}),
		DelegationRecalls: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gmountie_delegation_recalls_total",
			Help: "Count of successful recall RTTs (holder acked before timeout).",
		}),
		DelegationCooldownTrips: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gmountie_delegation_cooldown_trips_total",
			Help: "Count of roots that entered cooldown after a recall (write-write contention signal).",
		}),
		ConfinementDenials: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_confinement_denials_total",
			Help: "Count of RESOLVE_BENEATH confinement-boundary rejections (path-escape attempts), per volume and op.",
		}, []string{"volume", "op"}),
		AuthzDenials: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_authz_denials_total",
			Help: "Count of per-volume authorization denials after transport auth, per volume and reason (acl_denied, cert_scope_denied, no_principal).",
		}, []string{"volume", "reason"}),
		IdentityResolveFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_identity_resolve_failures_total",
			Help: "Count of identity-mapping resolution failures, per volume, mode, and reason.",
		}, []string{"volume", "mode", "reason"}),
		FsErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_server_fs_errors_total",
			Help: "Filesystem errors returned to clients in-band (non-OK FsError in a successful RPC), per volume, op and errno.",
		}, []string{"volume", "op", "errno"}),
		DelegationFences: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_delegation_fences_total",
			Help: "Write-caching delegation gens revoked (holder fenced), per reason.",
		}, []string{"reason"}),
		DelegationRecallFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gmountie_delegation_recall_failures_total",
			Help: "Recalls of a write-caching delegation that failed (the contender was told to retry).",
		}),
		DelegationGrantsDormant: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gmountie_delegation_grants_dormant",
			Help: "Write-caching grants whose holder is gone and has not reclaimed them yet.",
		}),
		WalAppliesFenced: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gmountie_wal_applies_fenced_total",
			Help: "WAL Apply streams halted because an op carried a fenced (revoked) delegation gen, per volume.",
		}, []string{"volume"}),
	}
}

// MustRegister registers all collectors with r. Panics on registration error.
func (m *Metrics) MustRegister(r prometheus.Registerer) {
	r.MustRegister(
		m.OpenFiles, m.Bytes, m.RpcErrors, m.RequestDuration, m.SessionsActive,
		m.SessionsReaped, m.AuthFailures, m.PreLoginDrops, m.TLSReloadFailures, m.TLSLastReloadUnixtime,
		m.SubscribeEventsEmitted, m.SubscribeSubscribers, m.SubscribeDroppedSlow,
		m.DelegationGrantsActive, m.DelegationRecalls, m.DelegationCooldownTrips,
		m.ConfinementDenials, m.AuthzDenials, m.IdentityResolveFailures,
		m.FsErrors, m.DelegationFences, m.DelegationRecallFailures, m.DelegationGrantsDormant,
		m.WalAppliesFenced,
	)
}

// Register registers all collectors with r. Already-registered collectors
// are tolerated (useful when the same default registerer is reused across
// `go test -count=N` runs).
func (m *Metrics) Register(r prometheus.Registerer) error {
	all := []prometheus.Collector{
		m.OpenFiles, m.Bytes, m.RpcErrors, m.RequestDuration, m.SessionsActive,
		m.SessionsReaped, m.AuthFailures, m.PreLoginDrops, m.TLSReloadFailures, m.TLSLastReloadUnixtime,
		m.SubscribeEventsEmitted, m.SubscribeSubscribers, m.SubscribeDroppedSlow,
		m.DelegationGrantsActive, m.DelegationRecalls, m.DelegationCooldownTrips,
		m.ConfinementDenials, m.AuthzDenials, m.IdentityResolveFailures,
		m.FsErrors, m.DelegationFences, m.DelegationRecallFailures, m.DelegationGrantsDormant,
		m.WalAppliesFenced,
	}
	for _, c := range all {
		if err := r.Register(c); err != nil {
			var are prometheus.AlreadyRegisteredError
			ok := errors.As(err, &are)
			if !ok {
				return err
			}
			// Reuse the previously-registered collector so future calls
			// hit the same instance.
			switch existing := are.ExistingCollector.(type) {
			case *prometheus.GaugeVec:
				switch c {
				case prometheus.Collector(m.OpenFiles):
					m.OpenFiles = existing
				case prometheus.Collector(m.SubscribeSubscribers):
					m.SubscribeSubscribers = existing
				}
			case *prometheus.CounterVec:
				switch c {
				case prometheus.Collector(m.Bytes):
					m.Bytes = existing
				case prometheus.Collector(m.RpcErrors):
					m.RpcErrors = existing
				case prometheus.Collector(m.SubscribeEventsEmitted):
					m.SubscribeEventsEmitted = existing
				case prometheus.Collector(m.SubscribeDroppedSlow):
					m.SubscribeDroppedSlow = existing
				case prometheus.Collector(m.SessionsReaped):
					m.SessionsReaped = existing
				case prometheus.Collector(m.AuthFailures):
					m.AuthFailures = existing
				case prometheus.Collector(m.ConfinementDenials):
					m.ConfinementDenials = existing
				case prometheus.Collector(m.AuthzDenials):
					m.AuthzDenials = existing
				case prometheus.Collector(m.IdentityResolveFailures):
					m.IdentityResolveFailures = existing
				case prometheus.Collector(m.FsErrors):
					m.FsErrors = existing
				case prometheus.Collector(m.DelegationFences):
					m.DelegationFences = existing
				case prometheus.Collector(m.WalAppliesFenced):
					m.WalAppliesFenced = existing
				}
			case *prometheus.HistogramVec:
				m.RequestDuration = existing
			// Gauge MUST be matched before Counter: a plain prometheus.Gauge also
			// satisfies the prometheus.Counter interface (both have Inc/Add), so a
			// Counter-first switch would catch every gauge and leave the Gauge case
			// dead (and the two plain gauges un-adopted under a shared registerer,
			// go test -count=N). A Counter does not satisfy Gauge (no Set/Dec).
			case prometheus.Gauge:
				switch c {
				case prometheus.Collector(m.SessionsActive):
					m.SessionsActive = existing
				case prometheus.Collector(m.TLSLastReloadUnixtime):
					m.TLSLastReloadUnixtime = existing
				case prometheus.Collector(m.DelegationGrantsActive):
					m.DelegationGrantsActive = existing
				case prometheus.Collector(m.DelegationGrantsDormant):
					m.DelegationGrantsDormant = existing
				}
			case prometheus.Counter:
				switch c {
				case prometheus.Collector(m.TLSReloadFailures):
					m.TLSReloadFailures = existing
				case prometheus.Collector(m.DelegationRecalls):
					m.DelegationRecalls = existing
				case prometheus.Collector(m.DelegationCooldownTrips):
					m.DelegationCooldownTrips = existing
				case prometheus.Collector(m.DelegationRecallFailures):
					m.DelegationRecallFailures = existing
				}
			}
		}
	}
	return nil
}

// OpenFilesInc/OpenFilesDec are called from the session layer (RegisterFile /
// ReleaseFile / ReleaseAll), NOT from the RPC handlers — that is what keeps
// the gauge honest across session reaps (grace expiry, revocation, shutdown)
// and makes a retried Release idempotent (only an actual fd removal
// decrements).
// SetKnownVolumes sets the volume names allowed as metric labels; any other
// name is recorded as UnknownVolumeLabel. "" (requests carrying no volume)
// is always allowed.
func (m *Metrics) SetKnownVolumes(names []string) {
	set := make(map[string]struct{}, len(names)+1)
	set[""] = struct{}{}
	for _, n := range names {
		set[n] = struct{}{}
	}
	m.knownVolumes.Store(&set)
}

// vol normalizes a volume label (see knownVolumes).
func (m *Metrics) vol(volume string) string {
	set := m.knownVolumes.Load()
	if set == nil {
		return volume
	}
	if _, ok := (*set)[volume]; ok {
		return volume
	}
	return UnknownVolumeLabel
}

func (m *Metrics) OpenFilesInc(volume string) {
	m.OpenFiles.WithLabelValues(m.vol(volume)).Inc()
}

func (m *Metrics) OpenFilesDec(volume string) {
	m.OpenFiles.WithLabelValues(m.vol(volume)).Dec()
}

func (m *Metrics) BytesAdd(volume, direction string, n float64) {
	m.Bytes.WithLabelValues(m.vol(volume), direction).Add(n)
}

func (m *Metrics) RpcErrorInc(volume, op, code string) {
	m.RpcErrors.WithLabelValues(m.vol(volume), op, code).Inc()
}

func (m *Metrics) RequestDurationObserve(volume, op string, seconds float64) {
	m.RequestDuration.WithLabelValues(m.vol(volume), op).Observe(seconds)
}

func (m *Metrics) SessionsActiveInc() { m.SessionsActive.Inc() }
func (m *Metrics) SessionsActiveDec() { m.SessionsActive.Dec() }

// SessionsReapedInc bumps the reaped-sessions counter for the given reason.
func (m *Metrics) SessionsReapedInc(reason string) {
	m.SessionsReaped.WithLabelValues(reason).Inc()
}

// AuthFailureInc bumps the auth-failure counter for the given method and reason.
func (m *Metrics) AuthFailureInc(method, reason string) {
	m.AuthFailures.WithLabelValues(method, reason).Inc()
}

// PreLoginDropInc bumps the pre-login drop counter for the given reason.
func (m *Metrics) PreLoginDropInc(reason string) { m.PreLoginDrops.WithLabelValues(reason).Inc() }

// TLSReloadFailureInc bumps the cert-reload-failure counter.
func (m *Metrics) TLSReloadFailureInc() { m.TLSReloadFailures.Inc() }

// TLSReloadSucceeded stamps the last-successful-reload gauge to now.
func (m *Metrics) TLSReloadSucceeded() { m.TLSLastReloadUnixtime.SetToCurrentTime() }

// SubscribeEventEmittedInc bumps the emitted-events counter for the given kind.
func (m *Metrics) SubscribeEventEmittedInc(kind string) {
	m.SubscribeEventsEmitted.WithLabelValues(kind).Inc()
}

// SubscribeSubscribersInc increments the active-subscribers gauge for volume.
func (m *Metrics) SubscribeSubscribersInc(volume string) {
	m.SubscribeSubscribers.WithLabelValues(m.vol(volume)).Inc()
}

// SubscribeSubscribersDec decrements the active-subscribers gauge for volume.
func (m *Metrics) SubscribeSubscribersDec(volume string) {
	m.SubscribeSubscribers.WithLabelValues(m.vol(volume)).Dec()
}

// SubscribeDroppedSlowInc bumps the dropped-slow counter for volume.
func (m *Metrics) SubscribeDroppedSlowInc(volume string) {
	m.SubscribeDroppedSlow.WithLabelValues(m.vol(volume)).Inc()
}

// DelegationGrantsActiveInc bumps the active-delegations gauge.
func (m *Metrics) DelegationGrantsActiveInc() { m.DelegationGrantsActive.Inc() }

// DelegationGrantsActiveDec decrements the active-delegations gauge.
func (m *Metrics) DelegationGrantsActiveDec() { m.DelegationGrantsActive.Dec() }

// DelegationRecallInc bumps the successful-recalls counter.
func (m *Metrics) DelegationRecallInc() { m.DelegationRecalls.Inc() }

// DelegationCooldownTripInc bumps the cooldown-trips counter.
func (m *Metrics) DelegationCooldownTripInc() { m.DelegationCooldownTrips.Inc() }

// FsErrorInc counts an in-band filesystem error.
func (m *Metrics) FsErrorInc(volume, op, errno string) {
	m.FsErrors.WithLabelValues(m.vol(volume), op, errno).Inc()
}

// DelegationFenceInc counts a revoked gen, by reason.
func (m *Metrics) DelegationFenceInc(reason string) { m.DelegationFences.WithLabelValues(reason).Inc() }

// DelegationRecallFailureInc counts a failed recall.
func (m *Metrics) DelegationRecallFailureInc() { m.DelegationRecallFailures.Inc() }

// DelegationGrantsDormantSet sets the dormant-grants gauge.
func (m *Metrics) DelegationGrantsDormantSet(n int) { m.DelegationGrantsDormant.Set(float64(n)) }

// WalApplyFencedInc counts an Apply stream halted by a fenced gen.
func (m *Metrics) WalApplyFencedInc(volume string) {
	m.WalAppliesFenced.WithLabelValues(m.vol(volume)).Inc()
}

// ConfinementDenialInc bumps the confinement-denial counter for the given
// volume and op (a RESOLVE_BENEATH path-escape rejection).
func (m *Metrics) ConfinementDenialInc(volume, op string) {
	m.ConfinementDenials.WithLabelValues(m.vol(volume), op).Inc()
}

// AuthzDenialInc bumps the per-volume authorization-denial counter for the given
// volume and reason (acl_denied, cert_scope_denied, no_principal).
func (m *Metrics) AuthzDenialInc(volume, reason string) {
	m.AuthzDenials.WithLabelValues(m.vol(volume), reason).Inc()
}

// IdentityResolveFailureInc bumps the identity-resolution-failure counter for
// the given volume, mapping mode, and reason.
func (m *Metrics) IdentityResolveFailureInc(volume, mode, reason string) {
	m.IdentityResolveFailures.WithLabelValues(m.vol(volume), mode, reason).Inc()
}
