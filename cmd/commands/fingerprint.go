package commands

import (
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	commontls "go.gmountie.dev/gmountie/pkg/common/tls"
	servertls "go.gmountie.dev/gmountie/pkg/server/tls"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
)

var fingerprintVerbose bool

// serviceCertPath is where a server run by packaging/systemd/gmountie.service
// keeps its generated certificate. A var for tests.
var serviceCertPath = "/var/lib/gmountie/server.crt"

var fingerprintCmd = &cobra.Command{
	Use:   "fingerprint",
	Short: "Print the server certificate fingerprint",
	Long: "Resolves the cert path the server would present and prints its SHA-256\n" +
		"fingerprint in SSH form (SHA256:<base64>). One line by default; --details\n" +
		"adds subject, issuer, and validity dates. Read-only: never auto-generates.",
	RunE: runFingerprint,
}

func init() {
	// --details, not --verbose: a local --verbose shadowed the global
	// -v/--verbose (debug logging) on this command.
	fingerprintCmd.Flags().BoolVar(&fingerprintVerbose, "details", false,
		"print subject, issuer, NotBefore, NotAfter alongside the fingerprint")
	addProfileFlag(fingerprintCmd)
	rootCmd.AddCommand(fingerprintCmd)
}

func runFingerprint(cmd *cobra.Command, _ []string) error {
	// Resolve the cert path off a freshly-read --profile/--config (mirroring
	// ls.go) instead of the package-global viper singleton the CLI never
	// populates — otherwise server.tls.cert_file in the config file is dead.
	profilePath, err := resolveProfilePath()
	if err != nil {
		return err
	}
	cfgPath := configFile
	if profilePath != "" {
		cfgPath = profilePath
	}
	v := viper.New()
	if cfgPath != "" {
		v.SetConfigFile(cfgPath)
		if err := v.ReadInConfig(); err != nil {
			return fmt.Errorf("failed to read config file %s: %w", cfgPath, err)
		}
	}

	certPath, fromConfig := resolveCertPath(v)
	pemBytes, err := servertls.LoadCertOnly(certPath)
	if err != nil && !fromConfig && errors.Is(err, fs.ErrNotExist) {
		// The systemd unit keeps the server's state here, not in anyone's home.
		if data, serviceErr := servertls.LoadCertOnly(serviceCertPath); !errors.Is(serviceErr, fs.ErrNotExist) {
			certPath, pemBytes, err = serviceCertPath, data, serviceErr
		}
	}
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if fromConfig {
				return fmt.Errorf("no server cert at %s; set server.tls.cert_file to an existing file or run 'gmountie serve' to auto-generate", certPath)
			}
			return fmt.Errorf("no server cert at %s or %s; run 'gmountie serve' once to auto-generate, or set server.tls.cert_file", certPath, serviceCertPath)
		}
		return err
	}
	fp, err := commontls.Fingerprint(pemBytes)
	if err != nil {
		return fmt.Errorf("compute fingerprint of %s: %w", certPath, err)
	}

	out := cmd.OutOrStdout()
	if !fingerprintVerbose {
		_, _ = fmt.Fprint(out, renderFingerprint(fp, certPath))
		return nil
	}

	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return fmt.Errorf("decode PEM at %s", certPath)
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return fmt.Errorf("parse cert at %s: %w", certPath, err)
	}
	_, _ = fmt.Fprintf(out, "Path:        %s\n", certPath)
	_, _ = fmt.Fprintf(out, "Subject:     %s\n", c.Subject)
	_, _ = fmt.Fprintf(out, "Issuer:      %s\n", c.Issuer)
	_, _ = fmt.Fprintf(out, "NotBefore:   %s\n", c.NotBefore.UTC().Format("2006-01-02 15:04:05 UTC"))
	_, _ = fmt.Fprintf(out, "NotAfter:    %s\n", c.NotAfter.UTC().Format("2006-01-02 15:04:05 UTC"))
	_, _ = fmt.Fprintf(out, "Fingerprint: %s\n", fp)
	return nil
}

// renderFingerprint formats the one-line (non-verbose) output: the raw
// fingerprint plus a copy-paste-ready client config snippet.
func renderFingerprint(fp, certPath string) string {
	return fmt.Sprintf("%s\n\n# From %s\n# Add to client.yaml under server.tls:\n#   verify: tofu\n#   expected_fingerprint: %s\n", fp, certPath, fp)
}

// resolveCertPath returns the cert path the command will read, and a flag
// indicating whether the path came from explicit config (so we can pick the
// right error wording when it's missing). server.tls.cert_file wins; falls
// back to $XDG_STATE_HOME/gmountie/server.crt.
func resolveCertPath(v *viper.Viper) (path string, fromConfig bool) {
	if p := v.GetString("server.tls.cert_file"); p != "" {
		return p, true
	}
	// xdg.StateFile resolves $XDG_STATE_HOME/<relative>, creating parent dirs
	// — but for a read-only resolve we just want the path string. Compose it
	// manually so we don't side-effect.
	return filepath.Join(commonconfig.XDG().StateHome, "gmountie", "server.crt"), false
}
