package ops

import (
	"context"
	"encoding/json"
	"net/http"

	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/principal"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
)

// ReloadResponse is the JSON body of POST /ops/acl/reload. RevokedSerials echoes
// the blocklist that actually loaded (canonical lowercase hex, sorted), letting
// a caller confirm a specific serial is live — reaped alone is ambiguous (a
// not-currently-mounted revoked device reaps zero).
type ReloadResponse struct {
	Reaped         int      `json:"reaped"`
	RevokedSerials []string `json:"revoked_serials"`
}

// ReloadHandler handles POST /ops/acl/reload. It re-reads the config file,
// validates it, atomically swaps the ACL + basic-auth credential map +
// cert-serial blocklist, then reaps sessions that the new state revokes. A
// bad config returns 400 and changes nothing (fail-safe). Only auth state is
// hot-reloaded.
func ReloadHandler(cfg *config.Config, vs service.VolumeService, as service.AuthService, sm service.SessionManager, rs *service.RevocationStore) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if cfg.ConfigPath == "" {
			http.Error(w, "no config file to reload (config came from defaults/env)", http.StatusBadRequest)
			return
		}
		newCfg, err := config.ReloadFromFile(cfg.ConfigPath)
		if err != nil {
			log.Log.Warn("acl reload rejected: bad config", zap.Error(err))
			http.Error(w, "reload rejected: "+err.Error(), http.StatusBadRequest)
			return
		}

		// Swap auth state: ACL, credential map, and serial blocklist together —
		// a user deleted from config must stop authenticating, not only lose
		// volume grants.
		vs.ReloadAuth(newCfg)
		as.ReloadUsers(newCfg.Auth)
		rs.Set(revokedSerials(newCfg))

		// Reap sessions the new state revokes.
		reaped := sm.ReapIf(reapPredicate(newCfg, vs, rs))
		log.Log.Info("acl reloaded", zap.Int("reaped", reaped))

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ReloadResponse{Reaped: reaped, RevokedSerials: rs.Serials()})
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

// reapPredicate reaps a session iff its serial is now blocked, its principal is
// a basic-auth user that no longer exists in the reloaded config, OR it can no
// longer access any configured volume. An additive reload (no serial blocked,
// no user or access removed) matches nothing.
//
// The removed-user check matters because sessions authorize by session id
// after the first RPC: without it, deleting a user from users[] stopped NEW
// logins but left the user's live sessions fully working — and under
// default_allow=true the volume check below still passes for them.
func reapPredicate(cfg *config.Config, vs service.VolumeService, rs *service.RevocationStore) func(principalName, serial string) bool {
	var basicUsers map[string]struct{}
	if bac, ok := cfg.Auth.(*config.BasicAuthConfig); ok && cfg.Auth.GetType() == commonconfig.AuthConfigTypeBasic {
		basicUsers = make(map[string]struct{}, len(bac.Users))
		for _, u := range bac.Users {
			basicUsers[u.Username] = struct{}{}
		}
	}
	return func(principalName, serial string) bool {
		if rs.IsBlocked(serial) {
			return true
		}
		if basicUsers != nil {
			if _, ok := basicUsers[principalName]; !ok {
				return true // user deleted from the config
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
