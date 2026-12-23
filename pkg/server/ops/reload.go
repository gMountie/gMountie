package ops

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"sync"

	"go.gmountie.dev/gmountie/pkg"
	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/principal"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/pkg/errors"
	"go.uber.org/zap"
)

// ReloadResponse is the JSON body of POST /ops/acl/reload. RevokedSerials echoes
// the blocklist that actually loaded (canonical lowercase hex, sorted), letting
// a caller confirm a specific serial is live — reaped alone is ambiguous (a
// not-currently-mounted revoked device reaps zero).
type ReloadResponse struct {
	// ConfigPath is the file the server read.
	ConfigPath     string   `json:"config_path"`
	Reaped         int      `json:"reaped"`
	RevokedSerials []string `json:"revoked_serials"`
	// RestartRequired names the config sections whose changes a reload cannot
	// apply; the running server keeps its old values for them.
	RestartRequired []string `json:"restart_required,omitempty"`
}

// Reloader re-reads the server's config file and applies its auth section to
// the running server: users, passwords, volume grants and revoked certificates.
// POST /ops/acl/reload and SIGHUP both use it.
type Reloader struct {
	mu sync.Mutex // one reload at a time

	path string
	// started is the file as it was at startup, to tell which changes outside
	// auth still wait for a restart.
	started *config.Config
	// auth is what is in effect now.
	auth commonconfig.AuthConfig

	volumes  service.VolumeService
	users    service.AuthService
	sessions service.SessionManager
	revoked  *service.RevocationStore
}

// NewReloader builds the Reloader of a server started with cfg.
func NewReloader(cfg *config.Config, vs service.VolumeService, as service.AuthService, sm service.SessionManager, rs *service.RevocationStore) *Reloader {
	r := &Reloader{path: cfg.ConfigPath, started: cfg, auth: cfg.Auth, volumes: vs, users: as, sessions: sm, revoked: rs}
	// Command-line flags may have changed cfg since it was read.
	if fromFile, err := config.ReloadFromFile(cfg.ConfigPath); err == nil {
		r.started = fromFile
	}
	return r
}

// Reload applies the config file as it is now. A file that does not load, or
// that switches the auth type, is an error and changes nothing.
func (r *Reloader) Reload() (ReloadResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.path == "" {
		return ReloadResponse{}, errors.New("no config file to reload (config came from defaults/env)")
	}
	next, err := config.ReloadFromFile(r.path)
	if err != nil {
		log.Log.Warn("config reload rejected, keeping the current settings", zap.Error(err))
		return ReloadResponse{}, errors.Wrap(err, "reload rejected")
	}
	if was, now := r.auth.GetType(), next.Auth.GetType(); was != now {
		err := errors.Errorf("reload rejected: changing auth.type from %s to %s needs a restart", was, now)
		log.Log.Warn("config reload rejected, keeping the current settings", zap.Error(err))
		return ReloadResponse{}, err
	}

	// Swap users, grants and blocklist together: a user deleted from the config
	// must stop authenticating, not only lose volume grants.
	r.volumes.ReloadAuth(next)
	r.users.ReloadUsers(next.Auth)
	r.revoked.Set(revokedSerials(next))
	reaped := r.sessions.ReapIf(reapPredicate(r.auth, next, r.volumes, r.revoked))
	closed := r.sessions.ReleaseFilesIf(func(principalName, volume string) bool {
		return r.volumes.PrincipalCanAccess(principal.WithPrincipal(context.Background(), principalName), volume) != nil
	})
	r.auth = next.Auth

	res := ReloadResponse{ConfigPath: r.path, Reaped: reaped, RevokedSerials: r.revoked.Serials(), RestartRequired: r.restartRequired(next)}
	log.Log.Info("config reloaded",
		zap.Int("sessions_ended", reaped), zap.Int("files_closed", closed), zap.Strings("restart_required_for", res.RestartRequired))
	return res, nil
}

func (r *Reloader) restartRequired(next *config.Config) []string {
	var sections []string
	for _, s := range []struct {
		name     string
		was, now any
	}{
		{"log", r.started.Log, next.Log},
		{"server", r.started.Server, next.Server},
		{"volumes", r.started.Volumes, next.Volumes},
	} {
		if !reflect.DeepEqual(s.was, s.now) {
			sections = append(sections, s.name)
		}
	}
	return sections
}

// VersionHeader is on every answer of ReloadHandler. `gmountie reload` tells by
// it that no other program has the port.
const VersionHeader = "Gmountie-Version"

// ReloadHandler handles POST /ops/acl/reload.
func ReloadHandler(r *Reloader) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set(VersionHeader, pkg.GetBuildInfo().Version)
		if req.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		res, err := r.Reload()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(res)
	})
}

// revokedSerials pulls the blocklist out of the auth config (basic + mtls both
// use *BasicAuthConfig). Nil when auth isn't of that type.
func revokedSerials(cfg *config.Config) []string {
	if bac, ok := cfg.Auth.(*config.BasicAuthConfig); ok {
		return bac.RevokedSerials
	}
	return nil
}

// basicHashes maps each basic-auth user to its password hash; nil for other
// auth types.
func basicHashes(auth commonconfig.AuthConfig) map[string]string {
	bac, ok := auth.(*config.BasicAuthConfig)
	if !ok || bac.GetType() != commonconfig.AuthConfigTypeBasic {
		return nil
	}
	hashes := make(map[string]string, len(bac.Users))
	for _, u := range bac.Users {
		hashes[u.Username] = u.PasswordHash
	}
	return hashes
}

// reapPredicate ends a session iff its serial is now blocked, its basic-auth
// user was deleted or got a new password, OR it can no longer access any
// configured volume. An additive reload matches nothing.
//
// The user checks matter because sessions authorize by session id after the
// first RPC: without them, deleting a user or changing a leaked password would
// stop NEW logins but leave whoever is already connected fully working.
func reapPredicate(was commonconfig.AuthConfig, cfg *config.Config, vs service.VolumeService, rs *service.RevocationStore) func(principalName, serial string) bool {
	before, after := basicHashes(was), basicHashes(cfg.Auth)
	return func(principalName, serial string) bool {
		if rs.IsBlocked(serial) {
			return true
		}
		if after != nil {
			hash, ok := after[principalName]
			if !ok || hash != before[principalName] {
				return true
			}
		}
		ctx := principal.WithPrincipal(context.Background(), principalName)
		for _, v := range cfg.Volumes {
			if vs.PrincipalCanAccess(ctx, v.Name) == nil {
				return false // still has at least one volume → keep
			}
		}
		return true // no accessible volume → reap
	}
}
