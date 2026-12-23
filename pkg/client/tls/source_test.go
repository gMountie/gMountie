package tls

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"sync"
	"testing"

	servertls "go.gmountie.dev/gmountie/pkg/server/tls"

	"github.com/stretchr/testify/suite"
)

type SourceTestSuite struct{ suite.Suite }

func TestSourceTestSuite(t *testing.T) { suite.Run(t, new(SourceTestSuite)) }

func (s *SourceTestSuite) makeCert(host string) *tls.Certificate {
	certPEM, keyPEM, err := servertls.Generate(host)
	s.Require().NoError(err)
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	s.Require().NoError(err)
	return &cert
}

func (s *SourceTestSuite) TestEmptySourceDeclinesWithoutError() {
	var m ManagedSource
	got, err := m.GetClientCertificate(nil)
	s.Require().NoError(err)
	s.Require().NotNil(got, "must return a non-nil empty cert, never nil (crypto/tls contract)")
	s.Empty(got.Certificate)
}

func (s *SourceTestSuite) TestSetThenGetReturnsCurrent() {
	var m ManagedSource
	a := s.makeCert("a")
	m.Set(a)
	got, err := m.GetClientCertificate(nil)
	s.Require().NoError(err)
	s.Equal(a, got)

	b := s.makeCert("b")
	m.Set(b)
	got, err = m.GetClientCertificate(nil)
	s.Require().NoError(err)
	s.Equal(b, got, "swap is visible to subsequent handshakes")
}

func (s *SourceTestSuite) TestConcurrentSetAndGet() {
	var m ManagedSource
	a, b := s.makeCert("a"), s.makeCert("b")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if (i+j)%2 == 0 {
					m.Set(a)
				} else {
					m.Set(b)
				}
			}
		}(i)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				got, err := m.GetClientCertificate(nil)
				s.Assert().NoError(err)
				s.Assert().NotNil(got)
				if got != a && got != b && len(got.Certificate) != 0 {
					s.Failf("unexpected cert", "got %p", got)
				}
			}
		}()
	}
	wg.Wait()
}

// TestFileSourceFollowsTheFiles: a renewed certificate is used at the next
// handshake; one that can't be read leaves the last good pair in use.
func (s *SourceTestSuite) TestFileSourceFollowsTheFiles() {
	dir := s.T().TempDir()
	certFile, keyFile := filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem")
	write := func(host string) []byte {
		certPEM, keyPEM, err := servertls.Generate(host)
		s.Require().NoError(err)
		s.Require().NoError(os.WriteFile(certFile, certPEM, 0o600))
		s.Require().NoError(os.WriteFile(keyFile, keyPEM, 0o600))
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		s.Require().NoError(err)
		return cert.Certificate[0]
	}
	served := func(src *fileSource) []byte {
		got, err := src.GetClientCertificate(nil)
		s.Require().NoError(err)
		return got.Certificate[0]
	}

	_, err := newFileSource(certFile, keyFile)
	s.Require().Error(err, "missing files are reported at the start")

	first := write("first")
	src, err := newFileSource(certFile, keyFile)
	s.Require().NoError(err)
	s.Equal(first, served(src))

	second := write("second")
	s.Equal(second, served(src))

	s.Require().NoError(os.WriteFile(keyFile, []byte("half written"), 0o600))
	s.Equal(second, served(src))
}
