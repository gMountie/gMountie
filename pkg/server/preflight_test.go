package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

	if os.Geteuid() == 0 {
		s.T().Skip("root may open every folder")
	}
	for want, change := range map[string]func(*config.Config){
		"does not exist": func(c *config.Config) { c.Volumes[0].Path = "/no/such/dir" },
		"may not open the folder": func(c *config.Config) {
			dir := s.T().TempDir()
			s.Require().NoError(os.Chmod(dir, 0))
			c.Volumes[0].Path = dir
		},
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

// TestHalfAPairSaysWhatToDo: a generated certificate that lost its key.
func (s *PreflightSuite) TestHalfAPairSaysWhatToDo() {
	cfg := testConfig(s.T())
	cfg.Server.TLS.Disabled = false
	_, err := EnsureCertificate(cfg)
	s.Require().NoError(err)
	cert, key := resolveCertPaths(cfg.Server.TLS)
	for _, lost := range []string{key, cert} {
		s.Require().NoError(os.Rename(lost, lost+".away"))
		_, err = Check(cfg)
		s.Require().ErrorContains(err, lost+" is missing, but")
		_, err = EnsureCertificate(cfg)
		s.Require().ErrorContains(err, lost+" is missing, but")
		s.Require().NoError(os.Rename(lost+".away", lost))
	}
	_, err = Check(cfg)
	s.Require().NoError(err)
}

func (s *PreflightSuite) TestExpiryWarning() {
	now := time.Now()
	leaf := &x509.Certificate{NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	s.Empty(expiryWarning("c", leaf, now))
	s.Contains(expiryWarning("c", leaf, now.Add(2*time.Hour)), "expired on")
	s.Contains(expiryWarning("c", leaf, now.Add(-2*time.Hour)), "not valid before")

	// Check looks at the certificate that the config names.
	dir := s.T().TempDir()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	s.Require().NoError(err)
	leaf.SerialNumber, leaf.NotBefore, leaf.NotAfter = big.NewInt(1), now.Add(-2*time.Hour), now.Add(-time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &priv.PublicKey, priv)
	s.Require().NoError(err)
	keyDER, err := x509.MarshalECPrivateKey(priv)
	s.Require().NoError(err)
	cfg := testConfig(s.T())
	cfg.Server.TLS.Disabled = false
	cfg.Server.TLS.CertFile, cfg.Server.TLS.KeyFile = filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem")
	s.Require().NoError(os.WriteFile(cfg.Server.TLS.CertFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	s.Require().NoError(os.WriteFile(cfg.Server.TLS.KeyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	warnings, err := Check(cfg)
	s.Require().NoError(err)
	s.Require().NotEmpty(warnings)
	s.Contains(warnings[0], "expired on")
}

func (s *PreflightSuite) TestMappingWarning() {
	v := &config.VolumeConfig{Name: "v", Mapping: config.MappingConfig{Mode: config.MappingModeStatic}}
	s.Contains(mappingWarning(v, 1000), "needs a server that runs as root")
	s.Empty(mappingWarning(v, 0))
	v.Mapping.Mode = config.MappingModeSquash
	s.Empty(mappingWarning(v, 1000))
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
