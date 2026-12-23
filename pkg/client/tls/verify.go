// Package tls owns the client's TLS verification policy: strict chain
// verification, trust-on-first-use pinning, an explicit fingerprint pin,
// or skip-verification for prototyping. See Phase 7 spec §3.2.
package tls

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"os"

	"go.uber.org/zap"

	commontls "go.gmountie.dev/gmountie/pkg/common/tls"
	"go.gmountie.dev/gmountie/pkg/utils/log"
)

// Mode constants for TLS verification policy.
const (
	ModeVerify   = "verify"
	ModeTOFU     = "tofu"
	ModeInsecure = "insecure"
	// ModeAuto (the default) verifies the chain when a CA is configured;
	// otherwise it accepts a chain that verifies against the system roots
	// (a public-CA server — never pinned, so its renewals keep working) and
	// falls back to trust-on-first-use for anything else (a self-signed
	// server, e.g. the quickstart). Once pinned, only that certificate counts. The first pin is logged with the
	// fingerprint so it can be checked against the server's first-run banner.
	ModeAuto = "auto"
)

// Config is the inputs the client provides; mirrors the YAML TLSConfig.
// Endpoint is "host:port" — used as the known_hosts key for TOFU and as the
// server name when ServerName is empty.
type Config struct {
	Endpoint            string
	Mode                string // "auto" | "verify" | "tofu" | "insecure" — empty = "auto"
	CAFile              string
	ExpectedFingerprint string
	ServerName          string
	KnownHostsPath      string // overridable; default $XDG_STATE_HOME/gmountie/known_hosts
	CertFile            string // client cert for mTLS; both CertFile and KeyFile required together, or neither
	KeyFile             string // client key for mTLS; both CertFile and KeyFile required together, or neither

	// Inline PEM alternatives to the *File paths above, for container-native
	// credential injection (env var / mounted Secret). When set, the inline PEM
	// replaces reading the corresponding file; supplying both the inline PEM and
	// the file path for the same item is an error.
	CAPEM   string
	CertPEM string
	KeyPEM  string

	// ClientCertSource, when non-nil, supplies the client certificate
	// dynamically at each TLS handshake (tls.Config.GetClientCertificate) —
	// e.g. a renewing in-memory source. Mutually exclusive with the static
	// CertFile/CertPEM/KeyFile/KeyPEM pair.
	ClientCertSource CertSource
}

// resolvePEM returns the PEM bytes for an item that may be supplied inline or as
// a file path. Inline wins; supplying both is an ambiguous config and errors.
// Returns (nil, nil) when neither is set.
func resolvePEM(name, inline, file string) ([]byte, error) {
	if inline != "" && file != "" {
		return nil, fmt.Errorf("client TLS %s: set either the inline PEM or the file path, not both", name)
	}
	if inline != "" {
		return []byte(inline), nil
	}
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("read %s file %q: %w", name, file, err)
		}
		return b, nil
	}
	return nil, nil
}

// BuildConfig returns a *tls.Config wired with the right verification policy
// for cfg.Mode and cfg.ExpectedFingerprint.
func BuildConfig(cfg Config) (*tls.Config, error) {
	mode := cfg.Mode
	if mode == "" {
		mode = ModeAuto
	}
	if mode == ModeAuto && (cfg.CAPEM != "" || cfg.CAFile != "") {
		mode = ModeVerify // a configured CA means strict chain verification
	}
	serverName := cfg.ServerName
	if serverName == "" {
		host, _ := splitHostPort(cfg.Endpoint)
		serverName = host
	}
	out := &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: serverName,
	}
	switch mode {
	case ModeVerify:
		ca, err := resolvePEM("ca", cfg.CAPEM, cfg.CAFile)
		if err != nil {
			return nil, err
		}
		if ca != nil {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(ca) {
				return nil, fmt.Errorf("no certs found in client TLS CA PEM")
			}
			out.RootCAs = pool
		}
		// Also enforce ExpectedFingerprint when set, ALONGSIDE chain verify.
		if cfg.ExpectedFingerprint != "" {
			out.VerifyPeerCertificate = pinVerifier(cfg.ExpectedFingerprint, nil, cfg.Endpoint)
		}
	case ModeTOFU:
		out.InsecureSkipVerify = true // we replace chain verify with the pin check
		kh, err := openKnownHosts(cfg.KnownHostsPath)
		if err != nil {
			return nil, err
		}
		// ExpectedFingerprint short-circuits TOFU: explicit pins win. Otherwise
		// the callback resolves the pin per-connection via known_hosts so the
		// second connect after a first-connect Pin actually sees the stored
		// value (capturing the lookup result here would freeze it at "missing"
		// for the lifetime of the *tls.Config).
		out.VerifyPeerCertificate = pinVerifier(cfg.ExpectedFingerprint, kh, cfg.Endpoint)
	case ModeAuto:
		out.InsecureSkipVerify = true // chain check done below, then the TOFU pin
		kh, err := openKnownHosts(cfg.KnownHostsPath)
		if err != nil {
			return nil, err
		}
		tofu := pinVerifier(cfg.ExpectedFingerprint, kh, cfg.Endpoint)
		explicitPin := cfg.ExpectedFingerprint != ""
		endpoint := cfg.Endpoint
		out.VerifyPeerCertificate = func(rawCerts [][]byte, chains [][]*x509.Certificate) error {
			// A pin made earlier decides alone, as with ssh: any public CA's
			// word for the name must not silently replace it.
			_, known := kh.Lookup(endpoint)
			if !explicitPin && !known && chainVerifies(rawCerts, serverName) {
				return nil
			}
			return tofu(rawCerts, chains)
		}
	case ModeInsecure:
		log.Log.Warn("the server's certificate is NOT checked (server.tls.verify: insecure): "+
			"anyone on the network path can read the password and the files", zap.String("server", cfg.Endpoint))
		out.InsecureSkipVerify = true
	default:
		return nil, fmt.Errorf("unknown tls.verify mode %q", mode)
	}

	// mTLS: present a client certificate when configured. Cert and key may each
	// come from an inline PEM or a file; both must be present together.
	certPEM, err := resolvePEM("cert", cfg.CertPEM, cfg.CertFile)
	if err != nil {
		return nil, err
	}
	keyPEM, err := resolvePEM("key", cfg.KeyPEM, cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	if (certPEM == nil) != (keyPEM == nil) {
		return nil, fmt.Errorf("client mTLS requires both a client cert and key (cert set: %t, key set: %t)", certPEM != nil, keyPEM != nil)
	}
	if cfg.ClientCertSource != nil {
		if certPEM != nil || keyPEM != nil {
			return nil, fmt.Errorf("client mTLS: a cert source and a static client cert/key are mutually exclusive")
		}
		out.GetClientCertificate = cfg.ClientCertSource.GetClientCertificate
	} else if cfg.CertFile != "" && cfg.KeyFile != "" {
		src, err := newFileSource(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, err
		}
		out.GetClientCertificate = src.GetClientCertificate
	} else if certPEM != nil {
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("load client cert/key: %w", err)
		}
		out.Certificates = append(out.Certificates, cert)
	}

	return out, nil
}

// pinVerifier returns a tls.Config.VerifyPeerCertificate callback that
// compares the server's leaf-cert SHA-256 to the pinned fingerprint, with
// three resolution paths:
//
//   - When `expected` is non-empty, that's the static pin — mismatch fails.
//   - Otherwise when `kh` is non-nil (TOFU), each call resolves the pin via
//     `kh.Lookup(endpoint)`. A hit + match → OK; hit + mismatch → "fingerprint
//     changed"; miss → first-connect, `kh.Pin` it and accept.
//   - When `expected` is empty AND `kh` is nil this callback should not be
//     set by BuildConfig (it's the ModeVerify-without-pin path).
func pinVerifier(expected string, kh *KnownHosts, endpoint string) func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
	return func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return fmt.Errorf("server presented no certificate")
		}
		leafPEM := derToPEM(rawCerts[0])
		got, err := commontls.Fingerprint(leafPEM)
		if err != nil {
			return fmt.Errorf("fingerprint leaf: %w", err)
		}
		// Static pin (verify mode with ExpectedFingerprint, or TOFU with
		// ExpectedFingerprint short-circuit).
		if expected != "" {
			if got != expected {
				return fingerprintChangedErr(endpoint, kh, got, expected)
			}
			return nil
		}
		// TOFU: resolve the pin per-connection so later connects see what
		// earlier connects pinned.
		if kh != nil {
			if pinned, ok := kh.Lookup(endpoint); ok {
				if got != pinned {
					return fingerprintChangedErr(endpoint, kh, got, pinned)
				}
				return nil
			}
			// First connect — pin and accept.
			if err := kh.Pin(endpoint, got); err != nil {
				return fmt.Errorf("pin %s -> %s in known_hosts: %w", endpoint, got, err)
			}
			log.Log.Info("trusting the server's certificate on first use; compare this fingerprint with the server's startup banner",
				zap.String("server", endpoint), zap.String("fingerprint", got), zap.String("pinned_in", kh.path))
			return nil
		}
		return fmt.Errorf("pinVerifier installed with neither expected fingerprint nor known_hosts (programmer error)")
	}
}

func fingerprintChangedErr(endpoint string, kh *KnownHosts, got, want string) error {
	khPath := ""
	if kh != nil {
		khPath = kh.path
	}
	return fmt.Errorf("server cert fingerprint changed; if this is intentional, remove the entry for %q from %s and re-pin (have %s, want %s)",
		endpoint, khPath, got, want)
}

// publicRoots are the CAs auto mode trusts; nil means the system's.
var publicRoots *x509.CertPool

// chainVerifies reports whether rawCerts form a chain to a system root that
// is valid for serverName.
func chainVerifies(rawCerts [][]byte, serverName string) bool {
	if len(rawCerts) == 0 {
		return false
	}
	certs := make([]*x509.Certificate, 0, len(rawCerts))
	for _, raw := range rawCerts {
		c, err := x509.ParseCertificate(raw)
		if err != nil {
			return false
		}
		certs = append(certs, c)
	}
	inter := x509.NewCertPool()
	for _, c := range certs[1:] {
		inter.AddCert(c)
	}
	_, err := certs[0].Verify(x509.VerifyOptions{Roots: publicRoots, DNSName: serverName, Intermediates: inter})
	return err == nil
}

// derToPEM encodes a DER certificate block to PEM.
func derToPEM(der []byte) []byte {
	var buf bytes.Buffer
	_ = pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: der})
	return buf.Bytes()
}

// splitHostPort wraps net.SplitHostPort, returning the bare input on parse failure.
func splitHostPort(hostport string) (host, port string) {
	h, p, err := net.SplitHostPort(hostport)
	if err != nil {
		return hostport, ""
	}
	return h, p
}
