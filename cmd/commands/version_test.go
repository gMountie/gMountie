//go:build linux || darwin

package commands

import (
	"bytes"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/suite"
)

type VersionCmdTestSuite struct {
	suite.Suite
	cmd *cobra.Command
	buf *bytes.Buffer
}

func (s *VersionCmdTestSuite) SetupTest() {
	s.cmd = &cobra.Command{Use: "root"}
	s.cmd.AddCommand(newVersionCmd())
	s.buf = new(bytes.Buffer)
	s.cmd.SetOut(s.buf)
	s.cmd.SetErr(s.buf)
}

func (s *VersionCmdTestSuite) TestVersionCmd_Execute() {
	// Test
	s.cmd.SetArgs([]string{"version"})
	err := s.cmd.Execute()

	// Verify
	s.Require().NoError(err)
	output := s.buf.String()
	s.Assert().Contains(output, "Version")
	s.Assert().Contains(output, "Commit")
	s.Assert().Contains(output, "Build Date")
	// You might want to add more specific checks here, depending on what exactly your version command outputs
}

func TestVersionCmdSuite(t *testing.T) {
	suite.Run(t, new(VersionCmdTestSuite))
}

// newVersionRoot mirrors the real root wiring (persistent --config) around a
// fresh version command.
func (s *VersionCmdTestSuite) newVersionRoot() (*cobra.Command, *bytes.Buffer) {
	root := &cobra.Command{Use: "root"}
	root.PersistentFlags().StringVarP(&configFile, "config", "c", "", "config file path")
	root.AddCommand(newVersionCmd())
	buf := new(bytes.Buffer)
	root.SetOut(buf)
	root.SetErr(buf)
	root.SetIn(bytes.NewReader(nil))
	return root, buf
}

// A named server is queried: an unreachable address proves the command
// dialled it (the error names it) instead of printing the client version only.
func (s *VersionCmdTestSuite) TestVersionCmd_ServerFlagQueriesServer() {
	configFile, profileName, credentialsFile = "", "", ""
	s.T().Setenv("GMOUNTIE_AUTH_PASSWORD", "x")
	root, buf := s.newVersionRoot()
	root.SetArgs([]string{"version", "-s", "127.0.0.1:1", "-u", "admin", "--set", "rpc.timeout_meta=1s"})
	err := root.Execute()
	s.Require().Error(err)
	s.Contains(err.Error(), "127.0.0.1:1")
	s.NotContains(buf.String(), "Client:")
}

func (s *VersionCmdTestSuite) TestWantsServerVersion() {
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"version"}, false},
		{[]string{"version", "admin@host:9449"}, true},
		{[]string{"version", "-s", "host:9449"}, true},
		{[]string{"version", "-P", "home"}, true},
	} {
		profileName = ""
		cmd := newVersionCmd()
		s.Require().NoError(cmd.ParseFlags(tc.args[1:]))
		s.Equal(tc.want, wantsServerVersion(cmd, cmd.Flags().Args()), "%v", tc.args)
	}
	profileName = ""
}
