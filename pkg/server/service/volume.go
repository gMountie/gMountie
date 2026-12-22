package service

import (
	"context"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/common"
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/principal"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/pkg/errors"
	"github.com/puzpuzpuz/xsync/v4"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultIdentityTTL = 60 * time.Second

// aclSnapshot is an immutable view of the per-principal ACL, swapped atomically
// on reload. byPrincipal maps principal → allowed-volume set (an entry exists
// only for principals with an explicit list; absence ⇒ defaultAllow applies).
type aclSnapshot struct {
	byPrincipal  map[string]map[string]struct{}
	defaultAllow bool
	enabled      bool
}

func buildACLSnapshot(cfg *config.Config) *aclSnapshot {
	snap := &aclSnapshot{
		byPrincipal:  make(map[string]map[string]struct{}),
		defaultAllow: true,
		enabled:      false,
	}
	if cfg.Auth != nil {
		if bac, ok := cfg.Auth.(*config.BasicAuthConfig); ok {
			snap.enabled = true
			snap.defaultAllow = bac.DefaultAllowed()
			for _, u := range bac.Users {
				if u.Volumes != nil {
					set := make(map[string]struct{}, len(u.Volumes))
					for _, v := range u.Volumes {
						set[v] = struct{}{}
					}
					snap.byPrincipal[u.Username] = set
				}
			}
		}
	}
	return snap
}

// Caller is the domain view of the wire caller's POSIX identity. The
// VolumeService interface takes this instead of the generated *proto.Caller so
// the service layer does not depend on the wire shape; the gRPC controller
// translates proto.Caller -> Caller at the boundary (controller.CallerFromProto).
type Caller struct {
	Uid uint32
	Gid uint32
	Pid uint32
}

// VolumeService is a service that manages volumes.
type VolumeService interface {
	// List lists all volumes accessible to the principal in ctx.
	List(ctx context.Context) ([]common.Volume, error)
	// GetVolumeFileSystem gets the filesystem for a volume.
	GetVolumeFileSystem(name string) (vfs.FileSystem, error)
	// BindIdentity resolves the request's identity for a volume and returns a
	// per-request identity-bound filesystem wrapping the volume's loopback,
	// together with the resolved Identity so callers need not re-resolve it.
	BindIdentity(ctx context.Context, volume string, caller *Caller) (vfs.FileSystem, Identity, error)
	// ResolveIdentity resolves the request's server-side identity for a volume
	// (principal from ctx for mapped modes; wire caller for passthrough).
	ResolveIdentity(ctx context.Context, volume string, caller *Caller) (Identity, error)
	// PrincipalCanAccess returns nil if the principal in ctx is allowed to
	// access the named volume, or a PermissionDenied status error otherwise.
	PrincipalCanAccess(ctx context.Context, volume string) error
	// Resolve returns the location where the named volume is served, after
	// checking the principal in ctx may access it. An empty string means "this
	// server serves it locally". Errors: PermissionDenied (ACL) or NotFound.
	Resolve(ctx context.Context, volume string) (string, error)
	// ReloadAuth atomically swaps the ACL to reflect cfg.Auth. Only the ACL is
	// affected; volumes and filesystems are untouched. Called by the ops reload
	// path so an operator can change grants without a restart.
	ReloadAuth(cfg *config.Config)
}

type VolumeServiceOptions func(*VolumeServiceImpl)

func WithMiddleware(middleware ...io.Middleware) VolumeServiceOptions {
	return func(s *VolumeServiceImpl) {
		s.middleware = append(s.middleware, middleware...)
	}
}

// VolumeMetrics is the hook for the volume layer to report authorization and
// identity-resolution denials. *metrics.Metrics satisfies it; the service keeps
// its own narrow interface (like SessionMetrics) so it stays decoupled from the
// metrics package and tests can inject a stub.
type VolumeMetrics interface {
	AuthzDenialInc(volume, reason string)
	IdentityResolveFailureInc(volume, mode, reason string)
	// ConfinementDenialInc is forwarded to the confined loopback FS this service
	// builds per volume (path-escape rejections), so one sink covers the volume
	// layer's auth/identity denials and the FS's confinement denials.
	ConfinementDenialInc(volume, op string)
}

type noopVolumeMetrics struct{}

func (noopVolumeMetrics) AuthzDenialInc(string, string)                    {}
func (noopVolumeMetrics) IdentityResolveFailureInc(string, string, string) {}
func (noopVolumeMetrics) ConfinementDenialInc(string, string)              {}

// WithMetrics injects the per-volume denial metrics sink. A nil sink is
// tolerated (falls back to noop) so callers needn't nil-guard.
func WithMetrics(m VolumeMetrics) VolumeServiceOptions {
	return func(s *VolumeServiceImpl) {
		if m != nil {
			s.metrics = m
		}
	}
}

// volumeWarnInterval bounds the per-reason denial Warn rate (mirrors the auth
// interceptor's throttle): at most one log per reason per interval.
const volumeWarnInterval = 10 * time.Second

// shouldWarn reports whether a denial Warn for reason is due now, recording the
// time if so. Lock-free on the recently-logged path; a CAS guards the window.
func (s *VolumeServiceImpl) shouldWarn(reason string) bool {
	now := time.Now().UnixNano()
	v, _ := s.warnLast.LoadOrStore(reason, new(atomic.Int64))
	last, _ := v.(*atomic.Int64)
	prev := last.Load()
	if now-prev < int64(volumeWarnInterval) && prev != 0 {
		return false
	}
	return last.CompareAndSwap(prev, now)
}

// denyAuthz records a per-volume authorization denial: it ALWAYS bumps the
// counter (per volume+reason) and emits a THROTTLED Warn so the denial is
// observable without giving a probing client an unbounded log faucet.
func (s *VolumeServiceImpl) denyAuthz(volume, reason, principalName string) {
	s.metrics.AuthzDenialInc(volume, reason)
	if !s.shouldWarn("authz:" + reason) {
		return
	}
	log.Log.Warn("volume access denied",
		zap.String("volume", volume),
		zap.String("reason", reason),
		zap.String("principal", principalName))
}

// recordIdentityResolveFailure records an identity-mapping resolution failure
// (system/static modes): always bumps the counter (per volume+mode); the
// throttled Warn carries the underlying error. The reason label is FIXED (never
// the raw error text) to keep Prometheus cardinality bounded.
func (s *VolumeServiceImpl) recordIdentityResolveFailure(volume, mode string, err error) {
	s.metrics.IdentityResolveFailureInc(volume, mode, "resolve_failed")
	if !s.shouldWarn("identity:" + volume + ":" + mode) {
		return
	}
	log.Log.Warn("identity resolution failed for mapped volume",
		zap.String("volume", volume),
		zap.String("mode", mode),
		zap.Error(err))
}

// volumeEntry consolidates all per-volume state, eliminating the partial-write
// hazard from maintaining multiple parallel maps.
type volumeEntry struct {
	fs       vfs.FileSystem
	resolver IdentityResolver // nil for passthrough
	mapping  config.MappingConfig
}

// boundFSCacheKey identifies a cached bound-FS wrapper for mapped modes.
// Passthrough is never cached (identity depends on per-RPC wire Caller).
type boundFSCacheKey struct {
	volume    string
	principal string
}

// VolumeServiceImpl is an implementation of the VolumeService interface.
type VolumeServiceImpl struct {
	config     *config.Config
	volumes    map[string]*volumeEntry
	middleware []io.Middleware

	// acl is the atomically-swappable per-principal ACL. Read once per
	// PrincipalCanAccess; swapped by ReloadAuth so a concurrent read always
	// sees a consistent snapshot.
	acl atomic.Pointer[aclSnapshot]

	// boundFSCache caches per-(volume,principal) resolver-bound FS wrappers for
	// mapped modes. Entries are safe to reuse indefinitely because the wrapper
	// holds a reference to the TTL-cached resolver and resolves identity fresh on
	// every op — staleness is bounded by the resolver's own TTL.
	boundFSCache *xsync.Map[boundFSCacheKey, vfs.FileSystem]

	// metrics records per-volume authorization and identity-resolution denials.
	// Never nil — defaults to a noop sink so tests and metrics-disabled servers
	// are unaffected. These denials run AFTER the gRPC AuthInterceptor's auth
	// gate, so without this they fold into the generic rpc_errors_total alongside
	// filesystem EACCES and are invisible as a distinct authz/identity signal.
	metrics VolumeMetrics
	// warnLast throttles the per-reason denial Warn (reason -> *atomic.Int64
	// last-log unix-nanos); the counter is never throttled. Mirrors the auth
	// interceptor so an unauthorized/probing client can't drive a log faucet.
	warnLast sync.Map
}

// NewVolumeService creates a new VolumeService.
func NewVolumeService(cfg *config.Config, options ...VolumeServiceOptions) (VolumeService, error) {
	svc := &VolumeServiceImpl{
		config:       cfg,
		volumes:      make(map[string]*volumeEntry),
		middleware:   make([]io.Middleware, 0),
		boundFSCache: xsync.NewMap[boundFSCacheKey, vfs.FileSystem](),
		metrics:      noopVolumeMetrics{},
	}
	for _, option := range options {
		option(svc)
	}
	svc.acl.Store(buildACLSnapshot(cfg))
	for _, v := range cfg.Volumes {
		localFS, err := io.NewLocalFilesystem(v.Path, io.WithConfinementMetrics(v.Name, svc.metrics))
		if err != nil {
			return nil, errors.Wrapf(err, "open volume %q", v.Name)
		}
		entry := &volumeEntry{mapping: v.Mapping}
		entry.fs = svc.applyMiddleware(localFS)
		switch v.Mapping.Mode {
		case config.MappingModeSquash:
			entry.resolver = NewSquashResolver(v.Mapping.Uid, v.Mapping.Gid)
		case config.MappingModeStatic:
			entry.resolver = NewCachedResolver(NewStaticResolver(v.Mapping), defaultIdentityTTL)
		case config.MappingModeSystem:
			entry.resolver = NewCachedResolver(NewSystemResolver(v.Mapping), defaultIdentityTTL)
		case config.MappingModePassthrough:
			// no resolver; identity derives from the wire caller
		}
		svc.volumes[v.Name] = entry
	}
	return svc, nil
}

// List lists all volumes accessible to the principal in ctx.
// Volumes for which PrincipalCanAccess returns an error are silently excluded
// so that a caller with restricted access sees only their volumes, not an error.
func (s *VolumeServiceImpl) List(ctx context.Context) ([]common.Volume, error) {
	volumes := make([]common.Volume, 0)
	for _, v := range s.config.Volumes {
		if s.PrincipalCanAccess(ctx, v.Name) == nil {
			volumes = append(volumes, common.Volume{Name: v.Name})
		}
	}
	return volumes, nil
}

// GetVolumeFileSystem gets the filesystem for a volume.
func (s *VolumeServiceImpl) GetVolumeFileSystem(name string) (vfs.FileSystem, error) {
	entry, ok := s.volumes[name]
	if !ok {
		return nil, errors.Errorf("volume %s not found", name)
	}
	return entry.fs, nil
}

// PrincipalCanAccess returns nil if the authenticated principal in ctx is
// permitted to access the named volume. When no auth config is present (ACL
// not enabled), all accesses are allowed regardless of principal. When ACL is
// enabled and the principal has an explicit volume set, membership is checked
// in O(1); otherwise the default_allow policy applies.
func (s *VolumeServiceImpl) PrincipalCanAccess(ctx context.Context, volume string) error {
	// Cert-claim volume scoping runs before the ACL so a scoped-out caller
	// can't learn whether the volume exists. No vol SANs → unrestricted.
	// Deliberately re-evaluated per call (not cached) so cert reloads,
	// revocation, and fresh short-lived certs take effect immediately.
	if scopes, scoped := VerifiedCertVolumeScopes(ctx); scoped &&
		!slices.Contains(scopes, volume) && !slices.Contains(scopes, "*") {
		p, _ := principal.FromContext(ctx)
		s.denyAuthz(volume, "cert_scope_denied", p)
		return status.Errorf(codes.PermissionDenied,
			"client certificate is not scoped to volume %q", volume)
	}

	snap := s.acl.Load()
	if !snap.enabled {
		return nil
	}
	p, ok := principal.FromContext(ctx)
	if !ok || p == "" {
		s.denyAuthz(volume, "no_principal", "")
		return status.Errorf(codes.PermissionDenied, "no authenticated principal for volume %q", volume)
	}
	if set, hasList := snap.byPrincipal[p]; hasList {
		if _, allowed := set[volume]; allowed {
			return nil
		}
		if _, all := set[config.AllVolumes]; all {
			return nil
		}
		s.denyAuthz(volume, "acl_denied", p)
		return status.Errorf(codes.PermissionDenied, "principal %q is not granted volume %q", p, volume)
	}
	if snap.defaultAllow {
		return nil
	}
	s.denyAuthz(volume, "acl_denied", p)
	return status.Errorf(codes.PermissionDenied, "principal %q has no volume grants (default_allow=false)", p)
}

// ReloadAuth atomically swaps the ACL to reflect cfg.Auth. Only the ACL is
// affected; volumes and filesystems are untouched.
func (s *VolumeServiceImpl) ReloadAuth(cfg *config.Config) {
	s.acl.Store(buildACLSnapshot(cfg))
}

// Resolve checks access then reports where the volume lives. The OSS server
// always serves its configured volumes locally, so it returns "" on success.
func (s *VolumeServiceImpl) Resolve(ctx context.Context, volume string) (string, error) {
	// ACL first — do not leak existence to an unauthorized principal.
	if err := s.PrincipalCanAccess(ctx, volume); err != nil {
		return "", err
	}
	if _, ok := s.volumes[volume]; !ok {
		return "", status.Errorf(codes.NotFound, "volume %q not found", volume)
	}
	return "", nil
}

// BindIdentity resolves the request's identity for a volume and returns both
// the identity-bound filesystem and the resolved Identity, eliminating the
// double-resolve pattern in attr-returning handlers.
//
// For mapped modes (squash/static/system) the returned FS is a resolver-bound
// wrapper that re-resolves identity on every op via the volume's TTL-cached
// resolver; the wrapper itself is cached per (volume, principal) so repeated
// RPCs skip the allocation. For passthrough, identity derives from the per-RPC
// wire Caller and the wrapper is always built fresh.
//
// When identityEnforceable returns false (non-root, dev/CI) the bare loopback
// is returned alongside a best-effort identity (zero on resolve error) so
// attr-returning handlers can still populate Owner names without changing creds.
func (s *VolumeServiceImpl) BindIdentity(ctx context.Context, volume string, caller *Caller) (vfs.FileSystem, Identity, error) {
	if err := s.PrincipalCanAccess(ctx, volume); err != nil {
		return nil, Identity{}, err
	}
	entry, ok := s.volumes[volume]
	if !ok {
		return nil, Identity{}, errors.Errorf("volume %s not found", volume)
	}
	if !identityEnforceable() {
		// Not privileged to change thread credentials (non-root dev/CI): run as
		// the server's own user, with no identity layer. Best-effort resolve so
		// attr-returning handlers can still populate Owner names.
		id, _ := s.resolveIdentity(ctx, volume, caller) // swallow error; zero Identity is safe
		return entry.fs, processIdentity(id), nil
	}
	id, err := s.resolveIdentity(ctx, volume, caller)
	if err != nil {
		// Enforceable (root) path: a resolve failure here actually denies the
		// request, unlike the best-effort resolve in the non-enforceable branch
		// above. Record it so a getent/id outage that silently denies every
		// mapped user is visible.
		s.recordIdentityResolveFailure(volume, string(entry.mapping.Mode), err)
		return nil, Identity{}, err
	}

	var boundFS vfs.FileSystem
	if entry.mapping.Mode == config.MappingModePassthrough {
		// Passthrough: identity is per-RPC (wire Caller uid/gid) — never cache,
		// and never executor-route: the identity space is unbounded (arbitrary
		// wire uids), while executor threads are pinned for the process
		// lifetime.
		boundFS = io.NewIdentityBoundFS(entry.fs, &io.Identity{Uid: id.Uid, Gid: id.Gid, Gids: id.Gids, Caps: id.Caps})
	} else {
		// Mapped modes: wrapper re-resolves via the TTL-cached resolver on every
		// op, so caching the wrapper is safe regardless of TTL expiry.
		p, _ := principal.FromContext(ctx)
		key := boundFSCacheKey{volume: volume, principal: p}
		if cached, hit := s.boundFSCache.Load(key); hit {
			boundFS = cached
		} else {
			resolver := entry.resolver
			resolveFn := io.IdentityResolveFunc(func(principal string) (io.Identity, error) {
				id, err := resolver.Resolve(principal)
				if err != nil {
					return io.Identity{}, err
				}
				return io.Identity{Uid: id.Uid, Gid: id.Gid, Gids: id.Gids, Caps: id.Caps}, nil
			})
			var w vfs.FileSystem
			if resolverIsConstant(resolver) && s.executorWorkers() > 0 {
				// Executor mode (opt-in, experimental): route this constant
				// identity's (squash/static) ops through the process-wide
				// pre-credentialed executor. Only active when
				// server.identity.executor_workers > 0; executor startup
				// failure degrades to the per-op path inside the wrapper.
				ioID := io.Identity{Uid: id.Uid, Gid: id.Gid, Gids: id.Gids, Caps: id.Caps}
				w = newConstantResolverBoundFS(entry.fs, resolveFn, p, ioID, s.executorWorkers())
			} else {
				// Per-op credential switching: either a per-principal mutable
				// mode (system — identity must stay freshly resolved per op),
				// or a constant identity with the executor disabled (the
				// default). The cached resolver keeps resolve cheap.
				w = io.NewResolverBoundFS(entry.fs, resolveFn, p)
			}
			s.boundFSCache.Store(key, w)
			boundFS = w
		}
	}
	return boundFS, id, nil
}

// newConstantResolverBoundFS is a seam over io.NewConstantResolverBoundFS so
// tests can prove BindIdentity never constructs an executor-routed FS with the
// default (executor-off) config. Production never reassigns it.
var newConstantResolverBoundFS = io.NewConstantResolverBoundFS

// executorWorkers returns the configured identity-executor pool size.
// 0 (the default) means the executor is disabled; callers must check > 0
// before constructing an executor-routed FS.
func (s *VolumeServiceImpl) executorWorkers() int {
	if s.config.Server == nil {
		return 0
	}
	return s.config.Server.Identity.ExecutorWorkers
}

// ResolveIdentity resolves the request's server-side identity for a volume.
// It is the exported counterpart of resolveIdentity, for use by the WhoAmI handler.
func (s *VolumeServiceImpl) ResolveIdentity(ctx context.Context, volume string, caller *Caller) (Identity, error) {
	id, err := s.resolveIdentity(ctx, volume, caller)
	if err != nil {
		return id, err
	}
	if !identityEnforceable() {
		id = processIdentity(id)
	}
	return id, nil
}

// processIdentity replaces a mapped identity's ids with the server process's
// own: when the server can't change thread credentials (not root), every op
// really runs as its own user, so that is who owns what it creates. Reporting
// the mapped identity instead (e.g. squash → nobody) made the client render
// the volume as owned by someone else, and default_permissions then denied the
// mounting user its own volume (#272). Principal and Mode are kept.
func processIdentity(id Identity) Identity {
	uid, gid := uint32(syscall.Geteuid()), uint32(syscall.Getegid())
	gids := []uint32{gid}
	if groups, err := syscall.Getgroups(); err == nil {
		for _, g := range groups {
			if uint32(g) != gid {
				gids = append(gids, uint32(g))
			}
		}
	}
	return Identity{Principal: id.Principal, Uid: uid, Gid: gid, Gids: gids, Mode: id.Mode}
}

// identityEnforceable reports whether the process can change thread credentials
// (setfsuid/setfsgid/setgroups) — i.e. it is root on Linux. Without it the
// bound FS would EPERM on every op, so BindIdentity skips it. Overridable in
// tests.
var identityEnforceable = func() bool {
	return runtime.GOOS == "linux" && syscall.Geteuid() == 0
}

// resolveIdentity determines the effective identity for a request against a
// volume. Mapped modes resolve the authenticated principal (from ctx) through
// the volume's resolver; passthrough derives the identity from the wire caller.
func (s *VolumeServiceImpl) resolveIdentity(ctx context.Context, volume string, caller *Caller) (Identity, error) {
	entry, ok := s.volumes[volume]
	if !ok {
		return Identity{}, errors.Errorf("volume %s not found", volume)
	}
	m := entry.mapping
	var (
		id  Identity
		err error
	)
	switch m.Mode {
	case config.MappingModePassthrough:
		id = passthroughIdentity(m, caller)
	case config.MappingModeSquash:
		// Squash maps every caller to one fixed identity, independent of the
		// authenticated principal, so no principal is required.
		id, err = entry.resolver.Resolve("")
	default:
		p, ok := principal.FromContext(ctx)
		if !ok {
			return Identity{}, errors.Errorf("no authenticated principal for volume %s (mode %s)", volume, m.Mode)
		}
		id, err = entry.resolver.Resolve(p)
	}
	if err != nil {
		return Identity{}, err
	}
	id.Mode = string(m.Mode) // stamp the mode so WhoAmI can surface it
	return id, nil
}

// passthroughIdentity derives the identity directly from the wire caller,
// applying root_squash (default on) so an incoming uid 0 maps to AnonUid unless
// no_root_squash is configured.
func passthroughIdentity(m config.MappingConfig, caller *Caller) Identity {
	var uid, gid uint32
	if caller != nil {
		uid, gid = caller.Uid, caller.Gid
	}
	squashRoot := m.RootSquash == nil || *m.RootSquash // default true
	if squashRoot && uid == 0 {
		anon := m.AnonUid
		if anon == 0 {
			// Never squash root TO root. The server runs as root, so its own
			// uid (0) is not a safe anon; fall back to nobody, matching NFS.
			anon = defaultAnonUid
		}
		uid = anon
		if gid == 0 {
			gid = anon
		}
	}
	return Identity{Uid: uid, Gid: gid, Gids: []uint32{gid}}
}

// defaultAnonUid is the "nobody" id used for root_squash when anon_uid is not
// configured. Guarantees root is never squashed to a privileged identity.
const defaultAnonUid = 65534

// applyMiddleware wraps fs through all registered middleware layers.
func (s *VolumeServiceImpl) applyMiddleware(fs vfs.FileSystem) vfs.FileSystem {
	for _, mw := range s.middleware {
		fs = mw(fs)
	}
	return fs
}
