package commands

import (
	"os"
	"path/filepath"
	"testing"

	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/suite"
)

type ClientFileSuite struct{ suite.Suite }

func TestClientFileSuite(t *testing.T) { suite.Run(t, new(ClientFileSuite)) }

func (s *ClientFileSuite) write(doc string) {
	dir := s.T().TempDir()
	s.T().Setenv("XDG_CONFIG_HOME", dir)
	configFile, profileName = "", ""
	s.Require().NoError(os.MkdirAll(filepath.Join(dir, "gmountie"), 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "gmountie", "client.yaml"), []byte(doc), 0o600))
}

func (s *ClientFileSuite) resolve(args ...string) (*clientconfig.Config, error) {
	var f mountFlags
	cmd := &cobra.Command{Use: "mount"}
	cmd.Flags().StringVarP(&f.serverAddr, "server", "s", "127.0.0.1:9449", "")
	addAuthFlags(cmd, &f.auth)
	s.Require().NoError(cmd.ParseFlags(args))
	t, err := buildMountConfig(cmd, append(cmd.Flags().Args(), s.T().TempDir()), &f)
	if err != nil {
		return nil, err
	}
	return t.cfg, nil
}

const clientDoc = `
server: {address: nas.example}
auth: {type: basic, username: me, password: from-file}
cache: {attr_ttl: 7s}
`

// TestDefaultFileIsLoaded: ~/.config/gmountie/client.yaml was documented and
// shown by `config show`, but never read.
func (s *ClientFileSuite) TestDefaultFileIsLoaded() {
	s.write(clientDoc)
	cfg, err := s.resolve()
	s.Require().NoError(err)
	s.Equal("nas.example", cfg.Server.Address)
	s.Equal("from-file", cfg.Auth.(*clientconfig.BasicAuthConfig).Password)
	s.Equal("7s", cfg.Cache.AttrTTL.String())
}

// TestDefaultFileLoginStaysWithItsServer: the file is read without being asked
// for, so its password must not be sent to a different server.
func (s *ClientFileSuite) TestDefaultFileLoginStaysWithItsServer() {
	s.write(clientDoc)
	s.T().Setenv(passwordEnvVar, "typed")
	cfg, err := s.resolve("you@other.example/vol")
	s.Require().NoError(err)
	auth := cfg.Auth.(*clientconfig.BasicAuthConfig)
	s.Equal("other.example", cfg.Server.Address)
	s.Equal("you", auth.Username)
	s.Equal("typed", auth.Password)
	s.Equal("7s", cfg.Cache.AttrTTL.String(), "general settings still apply")

	_, err = s.resolve("-s", "other.example:9449")
	s.ErrorContains(err, "username is required", "nothing of the login is left")
}

// TestPasswordPrecedence: flag, then environment, then file.
func (s *ClientFileSuite) TestPasswordPrecedence() {
	s.write(clientDoc)
	s.T().Setenv(passwordEnvVar, "from-env")
	cfg, err := s.resolve()
	s.Require().NoError(err)
	s.Equal("from-env", cfg.Auth.(*clientconfig.BasicAuthConfig).Password)
	cfg, err = s.resolve("-p", "from-flag")
	s.Require().NoError(err)
	s.Equal("from-flag", cfg.Auth.(*clientconfig.BasicAuthConfig).Password)
}

func (s *ClientFileSuite) TestTyposAreErrors() {
	s.write("server: {address: h}\nauth: {usrname: me}\ncahce: {enabled: false}\n")
	_, err := s.resolve()
	s.Require().ErrorContains(err, `did you mean "username"?`)
	s.ErrorContains(err, `did you mean "cache"?`)
}
