package tls

import (
	"crypto/tls"
	"fmt"
	"sync/atomic"

	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
)

// CertSource supplies the client certificate dynamically at each TLS
// handshake (the tls.Config.GetClientCertificate contract). Implementations
// must never return (nil, nil): returning a pointer to an empty
// tls.Certificate declines client auth without failing the handshake.
type CertSource interface {
	GetClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error)
}

// ManagedSource is an in-memory, atomically swappable CertSource. A
// refresher swaps renewed cert+key pairs in with Set; handshakes read the
// current pair. The zero value is an empty source: handshakes send no client
// certificate until the first Set. Renewed material never touches disk.
type ManagedSource struct {
	current atomic.Pointer[tls.Certificate]
}

// Set atomically replaces the served certificate. The new pair is used from
// the next TLS handshake; established connections are not affected.
func (m *ManagedSource) Set(cert *tls.Certificate) { m.current.Store(cert) }

// Current returns the currently served certificate, or nil when none is set.
func (m *ManagedSource) Current() *tls.Certificate { return m.current.Load() }

// GetClientCertificate implements CertSource.
func (m *ManagedSource) GetClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	if c := m.current.Load(); c != nil {
		return c, nil
	}
	return &tls.Certificate{}, nil
}

// fileSource reads the client certificate from its files at each handshake, so
// that a renewed one is used without a new mount.
type fileSource struct {
	certFile, keyFile string
	last              atomic.Pointer[tls.Certificate]
}

func newFileSource(certFile, keyFile string) (*fileSource, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load client cert/key: %w", err)
	}
	s := &fileSource{certFile: certFile, keyFile: keyFile}
	s.last.Store(&cert)
	return s, nil
}

// GetClientCertificate implements CertSource. A pair that does not load, perhaps
// because it is being replaced right now, leaves the last good one in use.
func (s *fileSource) GetClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(s.certFile, s.keyFile)
	if err != nil {
		log.Log.Warn("the client certificate can't be read; using the one read before",
			zap.String("cert_file", s.certFile), zap.Error(err))
		return s.last.Load(), nil
	}
	s.last.Store(&cert)
	return &cert, nil
}
