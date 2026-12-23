package grpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/credentials"
)

type CertExpirySuite struct{ suite.Suite }

func TestCertExpirySuite(t *testing.T) { suite.Run(t, new(CertExpirySuite)) }

// cert makes a self-signed certificate that is its own CA.
func (s *CertExpirySuite) cert(ttl time.Duration) (tls.Certificate, *x509.CertPool) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	s.Require().NoError(err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "alice"}, DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(ttl),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	s.Require().NoError(err)
	leaf, err := x509.ParseCertificate(der)
	s.Require().NoError(err)
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}

// lives reports whether the connection of a client whose certificate is valid
// for ttl is still open after 4 s.
func (s *CertExpirySuite) lives(ttl time.Duration) bool {
	serverCert, serverCA := s.cert(time.Hour)
	clientCert, clientCA := s.cert(ttl)
	creds := CloseOnCertExpiry(credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"},
		Certificates: []tls.Certificate{serverCert}, ClientCAs: clientCA, ClientAuth: tls.RequireAndVerifyClientCert,
	}))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	s.Require().NoError(err)
	defer lis.Close()
	// Held until the end: the garbage collector closes a connection nobody keeps.
	client, err := net.Dial("tcp", lis.Addr().String())
	s.Require().NoError(err)
	defer client.Close()
	go func() {
		_, _, _ = credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}, ServerName: "localhost",
			Certificates: []tls.Certificate{clientCert}, RootCAs: serverCA,
		}).ClientHandshake(context.Background(), "localhost", client)
	}()
	raw, err := lis.Accept()
	s.Require().NoError(err)
	conn, _, err := creds.ServerHandshake(raw)
	s.Require().NoError(err)
	defer conn.Close()
	s.Require().NoError(conn.SetReadDeadline(time.Now().Add(4 * time.Second)))
	_, err = conn.Read(make([]byte, 1))
	var timeout net.Error
	return s.ErrorAs(err, &timeout) && timeout.Timeout()
}

// TestConnectionEndsWithCertificate: TLS checks the dates only in the handshake.
func (s *CertExpirySuite) TestConnectionEndsWithCertificate() {
	s.False(s.lives(2*time.Second), "an expired certificate kept its connection")
	s.True(s.lives(time.Hour))
}
