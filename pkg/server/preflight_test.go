package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/suite"

	"go.gmountie.dev/gmountie/pkg/server/config"
)

type PreflightSuite struct{ suite.Suite }

func TestPreflightSuite(t *testing.T) { suite.Run(t, new(PreflightSuite)) }

func (s *PreflightSuite) SetupTest() { s.T().Setenv("XDG_STATE_HOME", s.T().TempDir()) }

func (s *PreflightSuite) TestReportsWhatStartWouldRefuse() {
	good := func() *config.Config {
		cfg := testConfig(s.T())
		cfg.Volumes = []*config.VolumeConfig{{Name: "v", Path: s.T().TempDir()}}
		return cfg
	}
	_, err := Check(good())
	s.Require().NoError(err)

	for want, change := range map[string]func(*config.Config){
		"does not exist":        func(c *config.Config) { c.Volumes[0].Path = "/no/such/dir" },
		"loopback bind address": func(c *config.Config) { c.Server.TLS.Disabled = true; c.Server.Address = "::" },
		"server.ops.addr":       func(c *config.Config) { c.Server.Ops.Addr = "0.0.0.0:9090" },
		"load server cert": func(c *config.Config) {
			bad := filepath.Join(s.T().TempDir(), "bad.pem")
			s.Require().NoError(os.WriteFile(bad, []byte("not a certificate"), 0o600))
			c.Server.TLS.CertFile, c.Server.TLS.KeyFile = bad, bad
		},
	} {
		cfg := good()
		cfg.Server.Ops.Addr = config.DefaultOpsAddr
		cfg.Server.TLS.Disabled = false
		change(cfg)
		_, err := Check(cfg)
		s.Require().ErrorContains(err, want)
	}
}

func (s *PreflightSuite) TestCreatesNoCertificate() {
	cfg := testConfig(s.T())
	cfg.Server.TLS.Disabled = false
	_, err := Check(cfg)
	s.Require().NoError(err)
	_, err = os.Stat(filepath.Join(os.Getenv("XDG_STATE_HOME"), "gmountie"))
	s.Require().ErrorIs(err, os.ErrNotExist)
}

func (s *PreflightSuite) TestBindAddress() {
	cfg := testConfig(s.T())
	cfg.Server.Address, cfg.Server.Port = "::1", 9449
	s.Equal("[::1]:9449", bindAddress(cfg))
	s.True(isLoopback(bindAddress(cfg)))
}

func (s *PreflightSuite) TestWriteWarning() {
	dir := s.T().TempDir()
	s.Require().NoError(os.Chmod(dir, 0o755))
	squash := func(uid uint32) *config.VolumeConfig {
		return &config.VolumeConfig{Name: "v", Path: dir, Mapping: config.MappingConfig{
			Mode: config.MappingModeSquash, Uid: uid, Gid: 54321}}
	}
	if uid := uint32(os.Geteuid()); uid != 0 {
		s.Empty(writeWarning(squash(uid), 0), "the owner may write")
	}
	s.Contains(writeWarning(squash(config.NobodyID), 0), "Set mapping.uid")

	static := squash(config.NobodyID)
	static.Mapping.Mode = config.MappingModeStatic
	s.Empty(writeWarning(static, 0))
	s.Empty(writeWarning(squash(config.NobodyID), 1000), "a server without root serves as itself")
}

func (s *PreflightSuite) TestParseMountPoints() {
	got := parseMountPoints(strings.NewReader(
		"36 35 98:0 / /srv/my\\040files rw,noatime master:1 - ext4 /dev/sda rw\nshort line\n"))
	s.Equal([]string{"/srv/my files"}, got)
}

// TestConfiguredCertificateIsNeverMade: a wrong path is an error, for the check
// and for the start, and the file that does exist is left alone.
func (s *PreflightSuite) TestConfiguredCertificateIsNeverMade() {
	dir := s.T().TempDir()
	cert := filepath.Join(dir, "mine.crt")
	s.Require().NoError(os.WriteFile(cert, []byte("mine"), 0o600))
	cfg := testConfig(s.T())
	cfg.Server.TLS.Disabled = false
	cfg.Server.TLS.CertFile, cfg.Server.TLS.KeyFile = cert, filepath.Join(dir, "typo.key")

	_, err := Check(cfg)
	s.Require().Error(err)
	_, err = EnsureCertificate(cfg)
	s.Require().Error(err)
	got, err := os.ReadFile(cert)
	s.Require().NoError(err)
	s.Equal("mine", string(got))
	s.NoFileExists(cfg.Server.TLS.KeyFile)
}
