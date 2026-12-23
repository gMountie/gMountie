package ops

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"go.gmountie.dev/gmountie/pkg/common/passhash"
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"

	"github.com/stretchr/testify/suite"
)

type ReloadSuite struct{ suite.Suite }

func TestReloadSuite(t *testing.T) { suite.Run(t, new(ReloadSuite)) }

func (s *ReloadSuite) writeConfig(dir, body string) string {
	path := filepath.Join(dir, "server.yaml")
	s.Require().NoError(os.WriteFile(path, []byte(body), 0o600))
	return path
}

const reloadCfgGranted = `
auth:
  type: mtls
  default_allow: false
  revoked_serials: []
  users:
    - username: alice
      volumes: [photos]
volumes:
  - name: photos
    path: /tmp
`

const reloadCfgRevoked = `
auth:
  type: mtls
  default_allow: false
  revoked_serials: ["dead"]
  users:
    - username: alice
      volumes: []
volumes:
  - name: photos
    path: /tmp
`

// Two principals both granted "photos"; nothing revoked.
const reloadCfgTwoUsers = `
auth:
  type: mtls
  default_allow: false
  revoked_serials: []
  users:
    - username: alice
      volumes: [photos]
    - username: bob
      volumes: [photos]
volumes:
  - name: photos
    path: /tmp
`

// alice's volume access withdrawn (no serial blocked); bob retained.
const reloadCfgAliceRevokedByACL = `
auth:
  type: mtls
  default_allow: false
  revoked_serials: []
  users:
    - username: alice
      volumes: []
    - username: bob
      volumes: [photos]
volumes:
  - name: photos
    path: /tmp
`

func reapedCount(s *ReloadSuite, rec *httptest.ResponseRecorder) int {
	var body ReloadResponse
	s.Require().NoError(json.Unmarshal(rec.Body.Bytes(), &body))
	return body.Reaped
}

// The reload response must echo the blocklist that actually loaded so a caller
// can confirm a specific serial is live (reaped is ambiguous on its own).
func (s *ReloadSuite) TestReloadEchoesLoadedSerials() {
	dir := s.T().TempDir()
	path := s.writeConfig(dir, reloadCfgRevoked) // blocks serial "dead"
	vs, as, sm, rs, cfg := s.deps(path)

	h := ReloadHandler(NewReloader(cfg, vs, as, sm, rs))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ops/acl/reload", nil))

	s.Equal(http.StatusOK, rec.Code)
	var body ReloadResponse
	s.Require().NoError(json.Unmarshal(rec.Body.Bytes(), &body))
	s.Contains(body.RevokedSerials, "dead") // canonical lowercase hex, echoed
}

func (s *ReloadSuite) deps(path string) (service.VolumeService, service.AuthService, service.SessionManager, *service.RevocationStore, *config.Config) {
	cfg, err := config.ReloadFromFile(path)
	s.Require().NoError(err)
	vs, err := service.NewVolumeService(cfg)
	s.Require().NoError(err)
	as := service.NewAuthServiceFromConfig(cfg.Auth)
	return vs, as, service.NewSessionManager(service.SessionManagerOptions{}), service.NewRevocationStore(), cfg
}

func (s *ReloadSuite) TestReloadAppliesAndReaps() {
	dir := s.T().TempDir()
	path := s.writeConfig(dir, reloadCfgGranted)
	vs, as, sm, rs, cfg := s.deps(path)
	// alice has an open session on the revoked device.
	id, _ := sm.Create("alice", "dead")

	// Operator rewrites the file to revoke alice's volume + block the serial.
	s.Require().NoError(os.WriteFile(path, []byte(reloadCfgRevoked), 0o600))

	h := ReloadHandler(NewReloader(cfg, vs, as, sm, rs))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ops/acl/reload", nil))

	s.Equal(http.StatusOK, rec.Code)
	s.True(rs.IsBlocked("dead")) // blocklist swapped
	_, err := sm.Get(id)
	s.Require().Error(err) // session reaped
}

// Revoking a principal's volume access (without blocking any serial) reaps that
// principal's session via the ACL branch of the predicate, while a principal
// who keeps access is left untouched — the additive/no-op case.
func (s *ReloadSuite) TestReloadReapsByACLRevocationKeepsRetained() {
	dir := s.T().TempDir()
	path := s.writeConfig(dir, reloadCfgTwoUsers)
	vs, as, sm, rs, cfg := s.deps(path)
	aliceID, _ := sm.Create("alice", "alicecert") // serial NOT blocked
	bobID, _ := sm.Create("bob", "bobcert")

	// alice loses her volume; bob keeps his; no serial is blocked.
	s.Require().NoError(os.WriteFile(path, []byte(reloadCfgAliceRevokedByACL), 0o600))

	h := ReloadHandler(NewReloader(cfg, vs, as, sm, rs))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ops/acl/reload", nil))

	s.Equal(http.StatusOK, rec.Code)
	s.Equal(1, reapedCount(s, rec))    // exactly one reaped
	s.False(rs.IsBlocked("alicecert")) // reaped by ACL, not by serial block
	_, errAlice := sm.Get(aliceID)
	s.Require().Error(errAlice) // alice reaped (no accessible volume)
	_, errBob := sm.Get(bobID)
	s.Require().NoError(errBob) // bob retained access → not reaped
}

// TestReloadReapsRemovedBasicUser: deleting a basic-auth user must end that
// user's live sessions, even under default_allow=true (where the volume-access
// check alone still passes for an unknown principal).
func (s *ReloadSuite) TestReloadReapsRemovedBasicUser() {
	hash, err := passhash.HashFast("pw")
	s.Require().NoError(err)
	cfgFor := func(users ...string) string {
		out := "auth:\n  type: basic\n  default_allow: true\n  users:\n"
		for _, u := range users {
			out += fmt.Sprintf("    - username: %s\n      password_hash: %q\n", u, hash)
		}
		return out + "volumes:\n  - name: photos\n    path: /tmp\n"
	}
	dir := s.T().TempDir()
	path := s.writeConfig(dir, cfgFor("alice", "bob"))
	vs, as, sm, rs, cfg := s.deps(path)
	aliceID, _ := sm.Create("alice", "")
	bobID, _ := sm.Create("bob", "")

	s.Require().NoError(os.WriteFile(path, []byte(cfgFor("alice")), 0o600)) // bob deleted

	rec := httptest.NewRecorder()
	ReloadHandler(NewReloader(cfg, vs, as, sm, rs)).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ops/acl/reload", nil))
	s.Equal(http.StatusOK, rec.Code)
	s.Equal(1, reapedCount(s, rec))
	_, err = sm.Get(bobID)
	s.Require().Error(err, "deleted user's session must be reaped")
	_, err = sm.Get(aliceID)
	s.NoError(err)
}

// TestReloadReapsOnPasswordChange: a changed password also ends the sessions
// opened with the old one; other users keep theirs.
func (s *ReloadSuite) TestReloadReapsOnPasswordChange() {
	hash := func(pw string) string {
		h, err := passhash.HashFast(pw)
		s.Require().NoError(err)
		return h
	}
	bob := hash("bob")
	cfgFor := func(alice string) string {
		return fmt.Sprintf("auth:\n  type: basic\n  users:\n"+
			"    - {username: alice, password_hash: %q, volumes: [photos]}\n"+
			"    - {username: bob, password_hash: %q, volumes: [photos]}\n"+
			"volumes:\n  - name: photos\n    path: /tmp\n", alice, bob)
	}
	path := s.writeConfig(s.T().TempDir(), cfgFor(hash("leaked")))
	vs, as, sm, rs, cfg := s.deps(path)
	reloader := NewReloader(cfg, vs, as, sm, rs)
	aliceID, _ := sm.Create("alice", "")
	bobID, _ := sm.Create("bob", "")

	s.Require().NoError(os.WriteFile(path, []byte(cfgFor(hash("new"))), 0o600))
	res, err := reloader.Reload()
	s.Require().NoError(err)
	s.Equal(1, res.Reaped)
	_, err = sm.Get(aliceID)
	s.Require().Error(err)
	_, err = sm.Get(bobID)
	s.Require().NoError(err)

	// A second reload compares with the new password, not the first one.
	_, err = sm.Create("alice", "")
	s.Require().NoError(err)
	res, err = reloader.Reload()
	s.Require().NoError(err)
	s.Zero(res.Reaped)
}

// TestReloadReportsWhatNeedsARestart: only auth is applied live, so changes to
// other sections are named instead of being silently ignored.
func (s *ReloadSuite) TestReloadReportsWhatNeedsARestart() {
	path := s.writeConfig(s.T().TempDir(), reloadCfgGranted)
	vs, as, sm, rs, cfg := s.deps(path)
	reloader := NewReloader(cfg, vs, as, sm, rs)
	res, err := reloader.Reload()
	s.Require().NoError(err)
	s.Empty(res.RestartRequired)

	s.Require().NoError(os.WriteFile(path, []byte(reloadCfgGranted+"  - name: more\n    path: /tmp\nserver:\n  port: 9555\n"), 0o600))
	res, err = reloader.Reload()
	s.Require().NoError(err)
	s.Equal([]string{"server", "volumes"}, res.RestartRequired)
}

func (s *ReloadSuite) TestReloadRefusesAnotherAuthType() {
	path := s.writeConfig(s.T().TempDir(), reloadCfgGranted)
	vs, as, sm, rs, cfg := s.deps(path)
	reloader := NewReloader(cfg, vs, as, sm, rs)
	id, _ := sm.Create("alice", "")
	hash, err := passhash.HashFast("pw")
	s.Require().NoError(err)
	s.Require().NoError(os.WriteFile(path, []byte(fmt.Sprintf(
		"auth:\n  type: basic\n  users:\n    - {username: bob, password_hash: %q, volumes: [photos]}\nvolumes:\n  - name: photos\n    path: /tmp\n", hash)), 0o600))
	_, err = reloader.Reload()
	s.Require().ErrorContains(err, "needs a restart")
	_, err = sm.Get(id)
	s.Require().NoError(err)
}

func (s *ReloadSuite) TestReloadBadConfigKeepsState() {
	dir := s.T().TempDir()
	path := s.writeConfig(dir, reloadCfgGranted)
	vs, as, sm, rs, cfg := s.deps(path)

	// Establish non-trivial prior state the fail-safe must preserve ("beef" is
	// valid hex, so it survives normalization into the blocklist).
	rs.Set([]string{"beef"})
	id, _ := sm.Create("alice", "beef")

	// Corrupt the file: invalid auth type fails validation.
	s.Require().NoError(os.WriteFile(path, []byte("auth:\n  type: bogus\n"), 0o600))

	h := ReloadHandler(NewReloader(cfg, vs, as, sm, rs))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ops/acl/reload", nil))

	s.Equal(http.StatusBadRequest, rec.Code)
	s.True(rs.IsBlocked("beef")) // blocklist NOT swapped — prior state stands
	_, err := sm.Get(id)
	s.Require().NoError(err) // no reap ran — session intact
}

func (s *ReloadSuite) TestReloadRejectsGET() {
	dir := s.T().TempDir()
	path := s.writeConfig(dir, reloadCfgGranted)
	vs, as, sm, rs, cfg := s.deps(path)
	h := ReloadHandler(NewReloader(cfg, vs, as, sm, rs))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ops/acl/reload", nil))
	s.Equal(http.StatusMethodNotAllowed, rec.Code)
}

// TestReloadClosesFilesOfALostVolume: who keeps one volume keeps the session,
// but not the files they had open on the volume they lost.
func (s *ReloadSuite) TestReloadClosesFilesOfALostVolume() {
	cfgFor := func(volumes string) string {
		return fmt.Sprintf("auth:\n  type: mtls\n  users:\n    - {username: alice, volumes: [%s]}\n"+
			"volumes:\n  - {name: photos, path: /tmp}\n  - {name: music, path: /tmp}\n", volumes)
	}
	path := s.writeConfig(s.T().TempDir(), cfgFor("photos, music"))
	vs, as, sm, rs, cfg := s.deps(path)
	id, err := sm.Create("alice", "")
	s.Require().NoError(err)
	sess, err := sm.Get(id)
	s.Require().NoError(err)
	lost := sess.RegisterFile("photos", "f", vfs.DefaultFile{})
	kept := sess.RegisterFile("music", "f", vfs.DefaultFile{})

	s.Require().NoError(os.WriteFile(path, []byte(cfgFor("music")), 0o600))
	res, err := NewReloader(cfg, vs, as, sm, rs).Reload()
	s.Require().NoError(err)
	s.Zero(res.Reaped)
	_, ok := sess.GetFile(lost)
	s.False(ok)
	_, ok = sess.GetFile(kept)
	s.True(ok)
}
