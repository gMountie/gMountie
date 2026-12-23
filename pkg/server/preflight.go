package server

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/pkg/errors"
	"golang.org/x/sys/unix"

	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/server/config"
	servertls "go.gmountie.dev/gmountie/pkg/server/tls"
)

// Check reports what would keep a server from starting with cfg, and returns
// warnings for what would start but probably not work as intended. It binds no
// port and creates no file, so it can run next to a live server.
func Check(cfg *config.Config) (warnings []string, err error) {
	if err := cfg.ValidateVolumePaths(); err != nil {
		return nil, errors.Wrap(err, "invalid volume configuration")
	}
	if err := validateTransport(cfg); err != nil {
		return nil, err
	}
	if cfg.Auth.GetType() == commonconfig.AuthConfigTypeMTLS {
		if _, err := loadClientCAs(cfg.Server.TLS.ClientCAFile); err != nil {
			return nil, err
		}
	}
	if !cfg.Server.TLS.Disabled {
		certPath, keyPath := resolveCertPaths(cfg.Server.TLS)
		_, _, err := servertls.Load(certPath, keyPath)
		if errors.Is(err, os.ErrNotExist) && !ownCertificate(cfg.Server.TLS) {
			if _, statErr := os.Lstat(certPath); os.IsNotExist(statErr) {
				err = nil // the pair is generated at startup
			}
		}
		if err != nil {
			return nil, errors.Wrap(err, "load server cert")
		}
	}
	ops := cfg.Server.Ops
	if ops.Addr == "" {
		ops.Addr = config.DefaultOpsAddr // as Start does
	}
	if err := validateOpsConfig(ops); err != nil {
		return nil, errors.Wrap(err, "ops config")
	}
	if ops.TLS.CertFile != "" {
		if _, err := tls.LoadX509KeyPair(ops.TLS.CertFile, ops.TLS.KeyFile); err != nil {
			return nil, errors.Wrap(err, "load server.ops.tls cert")
		}
		if ops.TLS.ClientCAFile != "" {
			if _, err := loadClientCAs(ops.TLS.ClientCAFile); err != nil {
				return nil, errors.Wrap(err, "server.ops.tls")
			}
		}
	}
	return append(cfg.UnusedMappings(), volumeWarnings(cfg)...), nil
}

// bindAddress is the host:port the server listens on.
func bindAddress(cfg *config.Config) string {
	return net.JoinHostPort(cfg.Server.Address, strconv.FormatUint(uint64(cfg.Server.Port), 10))
}

// validateTransport checks that the TLS settings fit the auth type and address.
func validateTransport(cfg *config.Config) error {
	mtls := cfg.Auth.GetType() == commonconfig.AuthConfigTypeMTLS
	switch {
	case cfg.Server.TLS.Disabled && mtls:
		return errors.New("auth.type: mtls is incompatible with server.tls.disabled")
	case cfg.Server.TLS.Disabled && !isLoopback(bindAddress(cfg)):
		return errors.Errorf("server.tls.disabled=true requires a loopback bind address (got %q)", bindAddress(cfg))
	case mtls && cfg.Server.TLS.ClientCAFile == "":
		return errors.New("auth.type: mtls requires server.tls.client_ca_file")
	}
	return nil
}

// loadClientCAs reads the CA certificates that sign client certificates.
func loadClientCAs(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.Wrap(err, "read client CA file")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("server.tls.client_ca_file: no valid PEM certificates found")
	}
	return pool, nil
}

// volumeWarnings names volumes that clients will find unusable in part: a folder
// the serving identity may not write to, and file systems mounted inside one.
func volumeWarnings(cfg *config.Config) []string {
	var out []string
	for _, v := range cfg.Volumes {
		if w := writeWarning(v, os.Geteuid()); w != "" {
			out = append(out, w)
		}
	}
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return out
	}
	defer func() { _ = f.Close() }()
	mounts := parseMountPoints(f)
	for _, v := range cfg.Volumes {
		root, err := filepath.EvalSymlinks(v.Path)
		if err != nil {
			continue
		}
		if root, err = filepath.Abs(root); err != nil {
			continue
		}
		var inside []string
		for _, m := range mounts {
			if m != root && strings.HasPrefix(m, strings.TrimSuffix(root, "/")+"/") {
				inside = append(inside, m)
			}
		}
		if n := len(inside); n > 0 {
			if n > 3 {
				inside = append(inside[:3], fmt.Sprintf("%d more", n-3))
			}
			out = append(out, fmt.Sprintf("volume %q: other file systems are mounted inside the volume, and clients cannot "+
				"open them: %s. Share each as a volume of its own", v.Name, strings.Join(inside, ", ")))
		}
	}
	return out
}

// writeWarning says so when the one identity that serves v may not write to its
// folder. Volumes that map each user to their own identity are not checked.
// ACLs are ignored, hence a warning and not an error.
func writeWarning(v *config.VolumeConfig, euid int) string {
	if euid != 0 {
		if unix.Access(v.Path, unix.W_OK|unix.X_OK) == nil {
			return ""
		}
		return fmt.Sprintf("volume %q: the server runs as uid %d, which may not write to %s; clients can only read it, if that",
			v.Name, euid, v.Path)
	}
	if v.Mapping.Mode != config.MappingModeSquash || v.Mapping.Uid == 0 {
		return ""
	}
	var st syscall.Stat_t
	if syscall.Stat(v.Path, &st) != nil {
		return ""
	}
	bits := st.Mode & 7
	switch {
	case st.Uid == v.Mapping.Uid:
		bits = st.Mode >> 6 & 7
	case st.Gid == v.Mapping.Gid:
		bits = st.Mode >> 3 & 7
	}
	if bits&3 == 3 {
		return ""
	}
	return fmt.Sprintf("volume %q: clients act as uid %d, gid %d, which may not write to %s (owner %d:%d, mode %04o). "+
		"Set mapping.uid and mapping.gid of the volume to the owner of the folder",
		v.Name, v.Mapping.Uid, v.Mapping.Gid, v.Path, st.Uid, st.Gid, st.Mode&0o7777)
}

// parseMountPoints reads the mount points from /proc/self/mountinfo.
func parseMountPoints(r io.Reader) []string {
	var out []string
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		if f := strings.Fields(sc.Text()); len(f) > 4 {
			out = append(out, unescape.Replace(f[4]))
		}
	}
	return out
}
