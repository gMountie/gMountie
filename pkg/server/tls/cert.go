// Package tls owns the server-side certificate lifecycle: generating a
// self-signed ECDSA P-256 cert on first startup (SSH host-key pattern) and
// loading an existing cert from disk. The SSH-style SHA-256 fingerprint
// shared with the client lives in pkg/common/tls.
package tls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"time"

	commontls "go.gmountie.dev/gmountie/pkg/common/tls"
)

// Generate creates a fresh self-signed ECDSA P-256 certificate for host.
// host may be a bare hostname/IP or a host:port pair; the port is stripped.
// Returns the PEM-encoded certificate and private key.
func Generate(host string) (certPEM, keyPEM []byte, err error) {
	// Strip port if present.
	bare, _, splitErr := net.SplitHostPort(host)
	if splitErr != nil {
		bare = host
	}

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}

	// Serial number: random 128-bit value.
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, nil, err
	}

	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: bare},
		NotBefore:             now,
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyAgreement,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}

	// Populate SAN: IP address literal or DNS name.
	if ip := net.ParseIP(bare); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{bare}
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		return nil, nil, err
	}

	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: derBytes})

	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return nil, nil, err
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	return certPEM, keyPEM, nil
}

// Load reads a certificate and key from disk and returns the parsed
// tls.Certificate together with the raw PEM bytes of the certificate
// (needed for Fingerprint without a second file read).
func Load(certPath, keyPath string) (tls.Certificate, []byte, error) {
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return tls.Certificate{}, nil, err
	}

	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return tls.Certificate{}, nil, err
	}

	return cert, certPEM, nil
}

// HalfPair returns an error that says what to do when only one of the two files
// of a generated pair exists, and nil when both or neither do.
func HalfPair(certPath, keyPath string) error {
	_, certErr := os.Lstat(certPath)
	_, keyErr := os.Lstat(keyPath)
	there, missing := certPath, keyPath
	switch {
	case errors.Is(certErr, os.ErrNotExist) == errors.Is(keyErr, os.ErrNotExist):
		return nil
	case certErr != nil:
		there, missing = keyPath, certPath
	}
	return fmt.Errorf("%s is missing, but %s is still there. Restore the missing file from a backup, or move the "+
		"other one away: the server then makes a new pair, and each client has to accept the new certificate", missing, there)
}

// LoadOrGenerate atomically loads the certificate from disk if both files
// already exist, or generates a new self-signed cert for host if neither does,
// writes it (key 0600, cert 0644), and returns the result. It never replaces a
// file.
//
// The key is written with O_EXCL so that two concurrent server-starts
// cannot clobber each other: if EEXIST is returned the caller that lost
// the race falls through to Load.
func LoadOrGenerate(certPath, keyPath, host string) (tls.Certificate, []byte, string, error) {
	// Fast path: both files already exist.
	cert, certPEM, err := Load(certPath, keyPath)
	if err == nil {
		fp, fpErr := commontls.Fingerprint(certPEM)
		if fpErr != nil {
			return tls.Certificate{}, nil, "", fpErr
		}
		return cert, certPEM, fp, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return tls.Certificate{}, nil, "", err
	}

	if err := HalfPair(certPath, keyPath); err != nil {
		return tls.Certificate{}, nil, "", err
	}

	// Generate a fresh cert.
	certPEM, keyPEM, err := Generate(host)
	if err != nil {
		return tls.Certificate{}, nil, "", err
	}

	// Write key (O_EXCL — first writer wins).
	keyFile, err := os.OpenFile(keyPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			// Another process won the race; load what it wrote.
			cert, certPEM, loadErr := Load(certPath, keyPath)
			if loadErr != nil {
				return tls.Certificate{}, nil, "", loadErr
			}
			fp, fpErr := commontls.Fingerprint(certPEM)
			if fpErr != nil {
				return tls.Certificate{}, nil, "", fpErr
			}
			return cert, certPEM, fp, nil
		}
		return tls.Certificate{}, nil, "", err
	}
	if _, err = keyFile.Write(keyPEM); err != nil {
		_ = keyFile.Close()
		return tls.Certificate{}, nil, "", err
	}
	if err = keyFile.Close(); err != nil {
		return tls.Certificate{}, nil, "", err
	}

	certFile, err := os.OpenFile(certPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return tls.Certificate{}, nil, "", err
	}
	_, err = certFile.Write(certPEM)
	if err = errors.Join(err, certFile.Close()); err != nil {
		return tls.Certificate{}, nil, "", err
	}

	// Parse what we just wrote.
	parsedCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, nil, "", err
	}

	fp, err := commontls.Fingerprint(certPEM)
	if err != nil {
		return tls.Certificate{}, nil, "", err
	}

	return parsedCert, certPEM, fp, nil
}

// LoadCertOnly reads only the cert PEM file. Used by callers (e.g. the
// `gmountie fingerprint` subcommand) that need to fingerprint without
// also requiring the private key on disk.
func LoadCertOnly(certPath string) ([]byte, error) {
	return os.ReadFile(certPath)
}
