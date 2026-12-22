package service

import (
	"context"
	"crypto/x509"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/common"
	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/common/passhash"
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type UserDetails struct {
	Username string
}

// LoginError is a refused login. The client only sees the status; Reason and
// Username are for the server's own log and metrics.
type LoginError struct {
	Reason   string
	Username string
	status   *status.Status
}

func refuseLogin(reason, username string, code codes.Code, msg string) *LoginError {
	return &LoginError{Reason: reason, Username: username, status: status.New(code, msg)}
}

func (e *LoginError) Error() string              { return e.status.Err().Error() }
func (e *LoginError) GRPCStatus() *status.Status { return e.status }

// AuthService is a service for authentication
type AuthService interface {
	// Authorize authenticates the caller. A non-nil *UserDetails and nil error
	// means authorized; a non-nil error means denied (caller receives the error).
	Authorize(ctx context.Context, method string) (*UserDetails, error)
	// ReloadUsers atomically swaps the credential state from cfg. Called by
	// the ops /ops/acl/reload handler so a user deleted (or re-keyed) in the
	// config file stops authenticating without a restart — previously only
	// the ACL and the revocation list hot-reloaded, leaving stale basic-auth
	// credentials valid. No-op for auth modes without server-held credentials
	// (mtls authenticates by client certificate).
	ReloadUsers(cfg commonconfig.AuthConfig)
}

// --------------------------- Factory ---------------------------

// NewAuthServiceFromConfig creates a new AuthService from the config
func NewAuthServiceFromConfig(cfg commonconfig.AuthConfig) AuthService {
	switch cfg.GetType() {
	case commonconfig.AuthConfigTypeBasic:
		// Create users map
		// Switch case AuthConfigTypeBasic guarantees cfg is *BasicAuthConfig.
		authConfig, _ := cfg.(*config.BasicAuthConfig)
		users := make(map[string]string)
		for _, user := range authConfig.Users {
			users[user.Username] = user.PasswordHash
		}
		log.Log.Info("basic authentication is enabled")
		return NewBasicAuthService(users)
	case commonconfig.AuthConfigTypeMTLS:
		log.Log.Info("mTLS authentication is enabled — principal from verified client certificate")
		return &mtlsAuthService{}
	default:
		// Unreachable: config parsing rejects unknown auth types. Fail closed
		// (deny) rather than open, so a misconfiguration can never run unauthed.
		log.Log.Error("unknown auth type; denying all requests")
		return &denyAllAuthService{}
	}
}

// --------------------------- Implementations ---------------------------

// ----------- denyAllAuthService -----------

// denyAllAuthService fails closed for an unconfigured/unknown auth type. It is
// unreachable in practice (config parsing rejects unknown types) but ensures a
// misconfiguration denies rather than silently runs unauthenticated.
type denyAllAuthService struct{}

func (denyAllAuthService) Authorize(_ context.Context, _ string) (*UserDetails, error) {
	return nil, status.Errorf(codes.Unauthenticated, "authentication is not configured")
}

func (denyAllAuthService) ReloadUsers(commonconfig.AuthConfig) {}

// ----------- BasicAuthService -----------

// BasicAuthService is a service that performs basic authentication. The
// username -> password_hash map is held behind an atomic pointer (same
// pattern as VolumeServiceImpl's aclSnapshot) so ReloadUsers can swap it
// without locking the hot Authorize path.
//
// Password verification is argon2id (64 MiB, several cores per call) and runs
// BEFORE the caller is authenticated, on a server exposed to the internet by
// design. verifySlots bounds how many verifications run at once so a flood of
// login attempts cannot pin all cores and gigabytes of RAM; an attempt that
// cannot get a slot within authQueueWait is answered Unavailable (clients
// retry transient errors). Unknown usernames verify against a dummy hash so
// they cost the same as a wrong password — no username-enumeration timing
// oracle, and no cheap path that bypasses the bound.
type BasicAuthService struct {
	users       atomic.Pointer[map[string]string]
	verifySlots chan struct{}
}

// authQueueWait is how long an authentication attempt waits for a free
// verification slot before being rejected as Unavailable.
const authQueueWait = 5 * time.Second

// verifyConcurrency is the number of concurrent argon2id verifications: half
// the usable CPUs (each verification is itself multi-threaded), at least 2 and
// at most 8 (8 × 64 MiB = 512 MiB worst-case verification memory).
func verifyConcurrency() int {
	n := runtime.GOMAXPROCS(0) / 2
	return min(max(n, 2), 8)
}

// dummyHash is a fixed argon2id hash (production parameters) that unknown
// usernames are verified against. Computed once, lazily.
var dummyHash = sync.OnceValue(func() string {
	h, err := passhash.Hash("gmountie-dummy-password-for-unknown-users")
	if err != nil {
		return ""
	}
	return h
})

// NewBasicAuthService creates a new BasicAuthService
func NewBasicAuthService(users map[string]string) *BasicAuthService {
	s := &BasicAuthService{verifySlots: make(chan struct{}, verifyConcurrency())}
	s.users.Store(&users)
	return s
}

// verify runs passhash.Verify inside a bounded verification slot.
func (a *BasicAuthService) verify(ctx context.Context, hash, password string) (bool, error) {
	timer := time.NewTimer(authQueueWait)
	defer timer.Stop()
	select {
	case a.verifySlots <- struct{}{}:
	case <-ctx.Done():
		return false, status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		return false, status.Errorf(codes.Unavailable, "authentication is busy; retry")
	}
	defer func() { <-a.verifySlots }()
	return passhash.Verify(hash, password)
}

// ReloadUsers rebuilds and atomically swaps the credential map from cfg.
// A cfg that is not a *BasicAuthConfig is ignored (the auth TYPE cannot be
// hot-swapped; only the user set can).
func (a *BasicAuthService) ReloadUsers(cfg commonconfig.AuthConfig) {
	bac, ok := cfg.(*config.BasicAuthConfig)
	if !ok {
		return
	}
	users := make(map[string]string, len(bac.Users))
	for _, user := range bac.Users {
		users[user.Username] = user.PasswordHash
	}
	a.users.Store(&users)
	log.Log.Info("basic-auth credential map reloaded", zap.Int("users", len(users)))
}

// Authorize checks if the user is authorized
func (a *BasicAuthService) Authorize(ctx context.Context, _ string) (*UserDetails, error) {
	// Get the user and password from the metadata
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.Internal, "metadata is not provided")
	}

	user := md.Get(common.MetadataAuthBasicUsername)
	password := md.Get(common.MetadataAuthBasicPassword)
	if len(user) == 0 || len(password) == 0 {
		return nil, refuseLogin("no_credentials", "", codes.Unauthenticated, "user or password is not provided")
	}

	users := *a.users.Load()
	storedHash, known := users[user[0]]
	if !known {
		// Same cost as a wrong password: no timing oracle for valid usernames.
		storedHash = dummyHash()
	}
	// Verify the password against the stored argon2id PHC hash.
	// On a malformed hash treat as auth-denied (fail closed); never panic.
	match, err := a.verify(ctx, storedHash, password[0])
	if s, ok := status.FromError(err); ok && err != nil && s.Code() != codes.Unknown {
		return nil, err // busy / cancelled: not a credential verdict
	}
	const denied = "invalid user or password" // the same for every reason
	switch {
	case !known:
		return nil, refuseLogin("unknown_user", user[0], codes.Unauthenticated, denied)
	case err != nil || !match:
		return nil, refuseLogin("wrong_password", user[0], codes.Unauthenticated, denied)
	case (*a.users.Load())[user[0]] != storedHash:
		// A reload changed the password while this one was being checked.
		return nil, refuseLogin("wrong_password", user[0], codes.Unauthenticated, denied)
	}
	return &UserDetails{Username: user[0]}, nil
}

// ----------- mtlsAuthService -----------

// mtlsAuthService authenticates by the verified client certificate. The TLS
// layer (RequireAndVerifyClientCert) has already validated the chain against
// the configured client CA, so a present verified cert is a trusted identity.
// The principal is the cert CN, or the first DNS SAN when CN is empty
// (Phase 7 decision #6). Per-volume authorization is the ACL's job
// (VolumeService.PrincipalCanAccess), run later in BindIdentity.
type mtlsAuthService struct{}

// ReloadUsers is a no-op: mTLS holds no server-side credential map — identity
// comes from the verified client certificate; revocation is the serial
// blocklist, which has its own reload path.
func (mtlsAuthService) ReloadUsers(commonconfig.AuthConfig) {}

func (mtlsAuthService) Authorize(ctx context.Context, _ string) (*UserDetails, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "no peer info")
	}
	ti, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "connection is not mTLS")
	}
	name := principalFromVerifiedChains(ti.State.VerifiedChains)
	if name == "" {
		return nil, status.Error(codes.Unauthenticated, "no verified client certificate")
	}
	return &UserDetails{Username: name}, nil
}

// VerifiedCertPrincipal returns the verified client-cert principal (CN, or
// first DNS SAN) and true when a verified client certificate is present on
// the connection. Returns ("", false) when there is no client cert (e.g.
// server-only TLS with basic-auth, or no peer info).
//
// Key subtlety: basic-auth connections also carry TLSInfo (the server always
// terminates TLS) but VerifiedChains is empty — RequireAndVerifyClientCert is
// only set in mTLS mode. This function gates on a non-empty VerifiedChains so
// basic-auth connections correctly return present=false.
func VerifiedCertPrincipal(ctx context.Context) (principal string, present bool) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", false
	}
	ti, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return "", false
	}
	if len(ti.State.VerifiedChains) == 0 || len(ti.State.VerifiedChains[0]) == 0 {
		// Server-only TLS (basic-auth case): no client cert was verified.
		return "", false
	}
	return principalFromVerifiedChains(ti.State.VerifiedChains), true
}

// VerifiedCertSerial returns the canonical SerialKey of the verified client
// cert's leaf and true when a verified client certificate is present. Mirrors
// VerifiedCertPrincipal: basic-auth connections (empty VerifiedChains) return
// ("", false). The session records this key so the reaper can match a blocked
// serial out of band; the handshake hook and interceptor compute it live.
func VerifiedCertSerial(ctx context.Context) (serialKey string, present bool) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", false
	}
	ti, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return "", false
	}
	if len(ti.State.VerifiedChains) == 0 || len(ti.State.VerifiedChains[0]) == 0 {
		return "", false
	}
	return SerialKey(ti.State.VerifiedChains[0][0].SerialNumber), true
}

// Volume-scope URI SANs: a client certificate carrying gmountie://vol/<name>
// SANs is restricted to those volumes (gmountie://vol/* = explicitly
// unrestricted). Certs with no such SANs are unrestricted — fully backwards
// compatible. This lets a CA mint per-workload certs that the server scopes
// natively, with no per-volume server config.
const (
	scopeSANScheme = "gmountie"
	scopeSANHost   = "vol"
)

// VerifiedCertVolumeScopes returns the volume names the verified client cert
// is scoped to and whether any scope SANs are present. (nil, false) = no
// verified cert or no scope SANs → unrestricted.
func VerifiedCertVolumeScopes(ctx context.Context) (scopes []string, scoped bool) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, false
	}
	ti, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil, false
	}
	if len(ti.State.VerifiedChains) == 0 || len(ti.State.VerifiedChains[0]) == 0 {
		return nil, false
	}
	for _, u := range ti.State.VerifiedChains[0][0].URIs {
		if u.Scheme == scopeSANScheme && u.Host == scopeSANHost {
			scopes = append(scopes, strings.TrimPrefix(u.Path, "/"))
		}
	}
	return scopes, len(scopes) > 0
}

// principalFromVerifiedChains returns the leaf cert's CN, or its first DNS SAN
// when CN is empty. Empty string when there is no verified leaf.
func principalFromVerifiedChains(chains [][]*x509.Certificate) string {
	if len(chains) == 0 || len(chains[0]) == 0 {
		return ""
	}
	leaf := chains[0][0]
	if leaf.Subject.CommonName != "" {
		return leaf.Subject.CommonName
	}
	if len(leaf.DNSNames) > 0 {
		return leaf.DNSNames[0]
	}
	return ""
}
