//go:build linux

package commands

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.gmountie.dev/gmountie/pkg/common/passhash"
	serverConfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/ops"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/suite"
)

type UserCmdSuite struct {
	suite.Suite
	path string
}

func TestUserCmdSuite(t *testing.T) { suite.Run(t, new(UserCmdSuite)) }

const userCmdConfig = `# my server
auth:
  type: basic

  users:
    # the owner
    - username: admin
      password_hash: ` + exampleHash + `  # set in May
      volumes: ["*"]
    - username: bob
      password_hash: '` + exampleHash + `'
      volumes:
        - photos

volumes:
  - name: photos   # family
    path: /tmp
`

func (s *UserCmdSuite) SetupTest() {
	s.path = filepath.Join(s.T().TempDir(), "server.yaml")
	s.Require().NoError(os.WriteFile(s.path, []byte(userCmdConfig), 0o640))
	previous := configFile
	configFile, userAddVolumes = s.path, nil
	s.T().Cleanup(func() { configFile = previous })
}

func (s *UserCmdSuite) run(c *cobra.Command, stdin string, args ...string) (string, error) {
	var out bytes.Buffer
	c.SetIn(strings.NewReader(stdin))
	c.SetOut(&out)
	c.SetErr(&out)
	defer func() { c.SetIn(nil); c.SetOut(nil); c.SetErr(nil) }() // the commands are shared
	c.SetContext(s.T().Context())
	err := c.RunE(c, args)
	return out.String(), err
}

func (s *UserCmdSuite) config() (string, map[string]serverConfig.BasicAuthConfigUser) {
	data, err := os.ReadFile(s.path)
	s.Require().NoError(err)
	cfg, err := serverConfig.LoadConfigFromString(string(data))
	s.Require().NoError(err)
	auth, _ := cfg.Auth.(*serverConfig.BasicAuthConfig)
	users := map[string]serverConfig.BasicAuthConfigUser{}
	for _, u := range auth.Users {
		users[u.Username] = u
	}
	return string(data), users
}

func (s *UserCmdSuite) TestAddKeepsTheRestOfTheFile() {
	userAddVolumes = []string{"photos"}
	_, err := s.run(userAddCmd, "secret\nsecret\n", "carol@example.com")
	s.Require().NoError(err)

	text, users := s.config()
	s.Len(users, 3)
	s.Equal([]string{"photos"}, users["carol@example.com"].Volumes)
	ok, err := passhash.Verify(users["carol@example.com"].PasswordHash, "secret")
	s.Require().NoError(err)
	s.True(ok)
	for _, line := range strings.Split(userCmdConfig, "\n") {
		s.Contains(text, line)
	}
	info, err := os.Stat(s.path)
	s.Require().NoError(err)
	s.Equal(os.FileMode(0o640), info.Mode().Perm())
}

func (s *UserCmdSuite) TestAddMistakesChangeNothing() {
	for _, tc := range []struct {
		name, want string
		volumes    []string
	}{
		{"bob", "already exists", []string{"photos"}},
		{"carol", "--volumes", nil},
		{"carol", `no volume named "nope"`, []string{"nope"}},
		{"a:b", "invalid username", []string{"photos"}},
	} {
		userAddVolumes = tc.volumes
		_, err := s.run(userAddCmd, "x\nx\n", tc.name)
		s.Require().ErrorContains(err, tc.want)
		text, _ := s.config()
		s.Equal(userCmdConfig, text)
	}
}

func (s *UserCmdSuite) TestPasswdChangesOnlyTheHash() {
	for _, name := range []string{"admin", "bob"} { // unquoted with a comment, and quoted
		_, err := s.run(userPasswdCmd, "new\nnew\n", name)
		s.Require().NoError(err)
		text, users := s.config()
		ok, err := passhash.Verify(users[name].PasswordHash, "new")
		s.Require().NoError(err)
		s.True(ok, name)
		s.Contains(text, "  # set in May")
	}
}

// TestEditKeepsChangesMadeMeanwhile: the password prompt can be open for long,
// and what others change in the file by then must survive.
func (s *UserCmdSuite) TestEditKeepsChangesMadeMeanwhile() {
	cmd := &cobra.Command{}
	cmd.SetOut(&bytes.Buffer{})
	err := editUsers(cmd, func(*userList) error { // "asking for the password"
		_, err := s.run(userRemoveCmd, "", "bob")
		return err
	}, func(u *userList) error { return u.add("carol", exampleHash, []string{"photos"}) })
	s.Require().NoError(err)
	_, users := s.config()
	s.Contains(users, "carol")
	s.NotContains(users, "bob")
}

func (s *UserCmdSuite) TestParallelEditsAllCount() {
	const n = 20
	errs := make(chan error, n)
	for i := range n {
		go func() {
			cmd := &cobra.Command{}
			cmd.SetOut(io.Discard)
			errs <- editUsers(cmd, nil, func(u *userList) error {
				return u.add(fmt.Sprintf("user%d", i), exampleHash, []string{"photos"})
			})
		}()
	}
	for range n {
		s.Require().NoError(<-errs)
	}
	_, users := s.config()
	s.Len(users, n+2)
}

func (s *UserCmdSuite) TestHintNamesTheConfigFile() {
	out, err := s.run(userRemoveCmd, "", "bob")
	s.Require().NoError(err)
	s.Contains(out, "`gmountie reload -c "+s.path+"`")
}

func (s *UserCmdSuite) TestRemove() {
	_, err := s.run(userRemoveCmd, "", "bob")
	s.Require().NoError(err)
	text, users := s.config()
	s.Len(users, 1)
	s.Contains(text, "- name: photos   # family")

	_, err = s.run(userRemoveCmd, "", "admin")
	s.Require().ErrorContains(err, "only user")
	_, err = s.run(userRemoveCmd, "", "nobody")
	s.Require().ErrorContains(err, `no user "nobody" (users: admin)`)
}

func (s *UserCmdSuite) TestList() {
	out, err := s.run(userListCmd, "")
	s.Require().NoError(err)
	s.Contains(out, "admin  *")
	s.Contains(out, "bob    photos")
}

func (s *UserCmdSuite) TestReloadReportsTheOutcome() {
	answer := func(path string) string {
		return `{"config_path":"` + path + `","reaped":2,"revoked_serials":[],"restart_required":["volumes"]}`
	}
	status, body := http.StatusOK, answer(s.path)
	version := "v1"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if version != "" {
			w.Header().Set(ops.VersionHeader, version)
		}
		s.Equal(http.MethodPost, r.Method)
		s.Equal("/ops/acl/reload", r.URL.Path)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	addr := strings.TrimPrefix(srv.URL, "http://")
	s.Require().NoError(os.WriteFile(s.path, []byte(userCmdConfig+"server:\n  ops:\n    addr: "+addr+"\n"), 0o600))

	out, err := s.run(reloadCmd, "")
	s.Require().NoError(err)
	s.Contains(out, "Sessions ended: 2")
	s.Contains(out, "Restart the server to apply the changes to: volumes")

	other := filepath.Join(s.T().TempDir(), "server.yaml")
	s.Require().NoError(os.WriteFile(other, []byte(userCmdConfig), 0o600))
	body = answer(other)
	_, err = s.run(reloadCmd, "")
	s.Require().ErrorContains(err, "uses another config file, "+other)

	status, body = http.StatusBadRequest, "reload rejected: why"
	_, err = s.run(reloadCmd, "")
	s.Require().ErrorContains(err, "reload rejected: why")

	// Another program on the port, or a server from before an upgrade.
	version, body = "", "<html>Dashboard</html>"
	for _, status = range []int{http.StatusOK, http.StatusNotFound, http.StatusForbidden} {
		_, err = s.run(reloadCmd, "")
		s.Require().ErrorContains(err, "is not a server of this version")
		s.NotContains(err.Error(), "html")
	}

	srv.Close()
	_, err = s.run(reloadCmd, "")
	s.Require().ErrorContains(err, "is it running")
}

// TestReloadCheck runs before a service manager signals the server. It must not
// need the volumes, or access could not be taken away while a disk is missing.
func (s *UserCmdSuite) TestReloadCheck() {
	reloadCheck = true
	defer func() { reloadCheck = false }()
	config := strings.Replace(userCmdConfig, "path: /tmp", "path: /no/such/dir", 1)
	s.Require().NoError(os.WriteFile(s.path, []byte(config), 0o600))
	out, err := s.run(reloadCmd, "")
	s.Require().NoError(err)
	s.Contains(out, "can be reloaded")
	s.Require().NoError(os.WriteFile(s.path, []byte(config+"volums: []\n"), 0o600))
	_, err = s.run(reloadCmd, "")
	s.Require().ErrorContains(err, "volums")
}

// TestUsersOfAStaticMapping: with one uid per user, the mapping and the user are
// two edits, and each step must leave a config that the server accepts.
func (s *UserCmdSuite) TestUsersOfAStaticMapping() {
	const mapping = "    mapping:\n      mode: static\n      users:\n        bob: {uid: 1001, gid: 1001}\n"
	s.Require().NoError(os.WriteFile(s.path, []byte(userCmdConfig+mapping), 0o600))
	userAddVolumes = []string{"photos"}
	_, err := s.run(userAddCmd, "", "carol") // refused before it asks for a password
	s.Require().ErrorContains(err, "first add carol to its mapping.users")

	s.Require().NoError(os.WriteFile(s.path, []byte(userCmdConfig+mapping+"        carol: {uid: 1002, gid: 1002}\n"), 0o600))
	_, err = s.run(userAddCmd, "a long password\na long password\n", "carol")
	s.Require().NoError(err)
	_, err = s.run(userRemoveCmd, "", "bob")
	s.Require().NoError(err)
	_, users := s.config()
	s.Contains(users, "carol")
	s.NotContains(users, "bob")
	out, err := s.runCheck()
	s.Require().NoError(err)
	s.Contains(out, "mapping.users.bob: there is no such user")
}

func (s *UserCmdSuite) TestServeInAContainerWithoutConfig() {
	configFile = containerConfig
	_, err := s.run(serveCmd, "")
	s.Require().ErrorContains(err, "/config:/config:ro")
}

func (s *UserCmdSuite) TestServeCheck() {
	out, err := s.runCheck()
	s.Require().NoError(err)
	s.Contains(out, "is valid")
	s.Require().NoError(os.WriteFile(s.path, []byte(strings.Replace(userCmdConfig, "volumes: [", "volume: [", 1)), 0o600))
	_, err = s.runCheck()
	s.Require().ErrorContains(err, "is not a known setting")
}

func (s *UserCmdSuite) runCheck() (string, error) {
	serveCheck = true
	defer func() { serveCheck = false }()
	return s.run(serveCmd, "")
}
