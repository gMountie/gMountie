//go:build linux

package commands

import (
	"bytes"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/suite"
)

type LsSuite struct{ suite.Suite }

func TestLsSuite(t *testing.T) { suite.Run(t, new(LsSuite)) }

func (s *LsSuite) TestRenderVolumes() {
	var out bytes.Buffer
	renderVolumes(&out, []string{"shared", "backups"})
	s.Contains(out.String(), "shared")
	s.Contains(out.String(), "backups")
}

func (s *LsSuite) TestRenderEmpty() {
	var out bytes.Buffer
	renderVolumes(&out, nil)
	s.Contains(out.String(), "no volumes")
}

// newLsRoot builds a test root with the persistent --config flag and a FRESH
// ls command (closure-pattern flag struct) attached, mirroring the real
// rootCmd wiring tests rely on.
func (s *LsSuite) newLsRoot() (*cobra.Command, *bytes.Buffer) {
	root := &cobra.Command{Use: "root"}
	root.PersistentFlags().StringVarP(&configFile, "config", "c", "", "config file path")
	root.AddCommand(newLsCmd())
	buf := new(bytes.Buffer)
	root.SetOut(buf)
	root.SetErr(buf)
	root.SetIn(bytes.NewReader(nil))
	return root, buf
}

// resetLsState clears the package-level flag vars that remain genuinely
// shared (root --config, --profile, --credentials); the auth flags are
// per-command now.
func (s *LsSuite) resetLsState() {
	configFile = ""
	profileName = ""
	credentialsFile = ""
}

// TestLsCmd_CredentialEnv_CertOnlyAuth proves the resolver path: with
// $GMOUNTIE_CREDENTIALS set and NO host arg and NO -u, ls applies the credential
// (auth.type=mtls) so resolveAuth does not demand a username, then reaches the
// pre-session ListVolumes call (which fails at TLS/dial with the opaque test
// PEM — proving it got past auth resolution, not blocked before it).
func (s *LsSuite) TestLsCmd_CredentialEnv_CertOnlyAuth() {
	s.resetLsState()
	defer s.resetLsState()
	s.T().Setenv(credentialsEnvVar, credBlob("192.0.2.11", "9449"))

	root, _ := s.newLsRoot()
	root.SetArgs([]string{"ls"})
	err := root.Execute()

	s.Require().Error(err)
	s.Assert().NotContains(err.Error(), "username is required")
	s.Assert().NotContains(err.Error(), "invalid auth type")
}

func (s *LsSuite) TestLsCmd_ProfileAndConfigConflict() {
	profileName, configFile = "", ""
	defer func() { profileName, configFile = "", "" }()

	root := &cobra.Command{Use: "root"}
	root.PersistentFlags().StringVarP(&configFile, "config", "c", "", "config file path")
	root.AddCommand(newLsCmd())
	buf := new(bytes.Buffer)
	root.SetOut(buf)
	root.SetErr(buf)
	root.SetArgs([]string{"ls", "--profile", "work", "--config", "/tmp/x.yaml"})

	err := root.Execute()
	s.Require().Error(err)
	s.Assert().Contains(err.Error(), "one of --profile or --config")
}

// TestLsCmd_ServerFlag: ls takes -s host:port like mount (it had only the
// positional form) — an unreachable address proves it dialled that address.
func (s *LsSuite) TestLsCmd_ServerFlag() {
	s.resetLsState()
	defer s.resetLsState()
	s.T().Setenv("GMOUNTIE_AUTH_PASSWORD", "x")
	root, _ := s.newLsRoot()
	root.SetArgs([]string{"ls", "-s", "127.0.0.1:1", "-u", "admin"})
	err := root.Execute()
	s.Require().Error(err)
	s.Contains(err.Error(), "127.0.0.1:1")

	root, _ = s.newLsRoot()
	root.SetArgs([]string{"ls", "-s", "no-port", "-u", "admin"})
	err = root.Execute()
	s.Require().Error(err)
	s.Contains(err.Error(), "invalid server address")
}

// TestNamesCannotDriveTheTerminal: volume names come from the server.
func (s *LsSuite) TestNamesCannotDriveTheTerminal() {
	s.Equal("My Photos ελ", printable("My Photos ελ"))
	s.Equal(`"a\x1b[2Jb"`, printable("a\x1b[2Jb"))
}
