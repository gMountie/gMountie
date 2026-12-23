//go:build linux

package commands

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/common/passhash"
	"go.gmountie.dev/gmountie/pkg/server"
	serverConfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/pkg/errors"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

// firstRunConfigTemplate is the first-run server config. %s is the hashed
// admin password; %q is the volume data directory. Binds 0.0.0.0 so the
// server is reachable remotely out of the box (random password + auto TLS
// keep that safe); change it with 'gmountie user passwd admin'.
const firstRunConfigTemplate = `server:
  # 0.0.0.0 accepts remote connections. Set to 127.0.0.1 to restrict to localhost.
  address: 0.0.0.0
  port: 9449
  metrics: true

auth:
  type: basic
  users:
    - username: admin
      # Change it with: gmountie user passwd admin
      password_hash: %s
      # The volumes this user may use, by name; "*" means all of them.
      volumes: ["*"]

volumes:
  # Add or edit volumes here. Each exposes a server directory under a name.
  - name: shared
    path: %q
    # Every client acts as this uid/gid on the volume (only enforced when the
    # server runs as root). Pick your own user's ids to own the files;
    # mapping to 0 requires allow_root: true.
    mapping:
      mode: squash
      uid: 65534
      gid: 65534
`

// buildFirstRunConfig generates the first-run server config. It returns the
// generated plaintext password (to print once), the YAML to write, and any
// error. The volume data dir is created (0700) by the caller before serving.
// Argon2id hashing (~300ms, 64 MiB) happens here — only when serve actually
// needs a first-run config — not at package init time.
func buildFirstRunConfig(dataDir string) (plaintext, yaml string, err error) {
	plaintext, err = passhash.GeneratePassphrase()
	if err != nil {
		return "", "", errors.Wrap(err, "generate admin password")
	}
	hash, err := passhash.Hash(plaintext)
	if err != nil {
		return "", "", errors.Wrap(err, "hash admin password")
	}
	return plaintext, fmt.Sprintf(firstRunConfigTemplate, hash, dataDir), nil
}

// defaultVolumeDir is the auto-created data directory for the first-run
// "shared" volume: $XDG_DATA_HOME/gmountie/shared.
func defaultVolumeDir() string {
	return filepath.Join(config.XDG().DataHome, "gmountie", "shared")
}

// For testing purposes
var serverStart = func(ctx context.Context, cfg *serverConfig.Config) error { return server.Start(ctx, cfg) }

var serveCmd = &cobra.Command{
	Use:   "serve",
	Short: "Start the gMountie server",
	Long:  `Start the gMountie server using the specified configuration file.`,
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		var (
			cfgString string
			err       error
			firstRun  *firstRunInfo
		)

		if serveCheck {
			return checkServerConfig(cmd)
		}

		explicitConfig := configFile != ""
		if !explicitConfig {
			configFile = config.GetDefaultConfigPath(config.DefaultServerConfigFileName)
		}

		// Try to read the config file
		data, err := os.ReadFile(configFile)
		if err != nil {
			if !os.IsNotExist(err) {
				return err
			}
			if configFile == containerConfig {
				return fmt.Errorf("config file %s does not exist: put your config into a folder as server.yaml and mount "+
					"the folder into the container, e.g. -v \"$(pwd)/config:/config:ro\"", containerConfig)
			}
			if explicitConfig {
				return fmt.Errorf("config file %s does not exist (run `gmountie serve` without --config to generate one at %s)",
					configFile, config.GetDefaultConfigPath(config.DefaultServerConfigFileName))
			}

			// Config doesn't exist — generate a usable first-run config.
			// buildFirstRunConfig runs argon2id hashing here (not at package
			// init) so other subcommands (version, fingerprint, genpass, …)
			// don't pay the ~300 ms / 64 MiB cost.
			log.Log.Info("no config file found, creating default configuration",
				zap.String("path", configFile))

			if err := config.EnsureConfigDir(); err != nil {
				return err
			}

			dataDir := defaultVolumeDir()
			if err := os.MkdirAll(dataDir, 0o700); err != nil {
				return errors.Wrapf(err, "create default volume dir %s", dataDir)
			}
			if err := chownToSquashTarget(dataDir); err != nil {
				return err
			}

			plaintext, generated, err := buildFirstRunConfig(dataDir)
			if err != nil {
				return err
			}
			if err := config.WriteDefaultConfig(config.DefaultServerConfigFileName, generated); err != nil {
				return err
			}

			firstRun = &firstRunInfo{dataDir: dataDir, password: plaintext}
			cfgString = generated
		} else {
			cfgString = string(data)
		}

		// Parse config
		cfg, err := serverConfig.LoadConfigFromString(cfgString)
		if err != nil {
			return errors.Wrap(err, "failed to parse config")
		}
		// `gmountie reload` compares this path from another directory.
		if cfg.ConfigPath, err = filepath.Abs(configFile); err != nil {
			return err
		}
		applyServeVerbose(cfg, verbose) // global --verbose → debug logging

		if firstRun != nil {
			// The password is printed once — it is never stored in plaintext.
			// The certificate is generated now (not at Start) so the banner can
			// show the fingerprint a client pins on first connect.
			fp := "(TLS disabled)"
			if !cfg.Server.TLS.Disabled {
				if fp, err = server.EnsureCertificate(cfg); err != nil {
					return err
				}
			}
			printFirstRunBanner(cmd.ErrOrStderr(), configFile, cfg.Server.Port, firstRun, fp)
		}

		// Start server
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return serverStart(ctx, cfg)
	},
}

// containerConfig is where the container image looks for the config (Dockerfile).
const containerConfig = "/config/server.yaml"

// serveCheck is the --check flag.
var serveCheck bool

// checkServerConfig reports whether the server would start with its config file.
func checkServerConfig(cmd *cobra.Command) error {
	path := serverConfigPath()
	cfg, err := serverConfig.ReloadFromFile(path)
	if err != nil {
		return err
	}
	warnings, err := server.Check(cfg)
	if err != nil {
		return err
	}
	for _, w := range warnings {
		_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", w)
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%s is valid\n", path)
	return nil
}

// serverConfigPath is the server config the command line names, or the default.
func serverConfigPath() string {
	if configFile != "" {
		return configFile
	}
	return config.GetDefaultConfigPath(config.DefaultServerConfigFileName)
}

// firstRunInfo is what the first-run banner reports.
type firstRunInfo struct {
	dataDir  string
	password string
}

// printFirstRunBanner prints the one-time first-run summary: where the config
// and data live, the generated login, the TLS fingerprint the client pins on
// its first connect (compare it with the client's log line), and a ready
// mount command.
func printFirstRunBanner(w io.Writer, configFile string, port uint, fr *firstRunInfo, fingerprint string) {
	// Not the host name: other machines often cannot resolve it.
	target := "admin@<address of this machine>"
	if port != 9449 {
		target += fmt.Sprintf(":%d", port)
	}
	_, _ = fmt.Fprintf(w,
		"\n  ┌─ gMountie first run ───────────────────────────────\n"+
			"  │ A server config was created at:\n  │   %s\n"+
			"  │ Exposing volume \"shared\" at: %s\n"+
			"  │\n"+
			"  │ Login:    admin\n"+
			"  │ Password: %s\n"+
			"  │ (shown only now — save it; change it with `gmountie user passwd admin`)\n"+
			"  │\n"+
			"  │ TLS fingerprint (clients pin it on first connect):\n"+
			"  │   %s\n"+
			"  │\n"+
			"  │ Mount it from a client:\n"+
			"  │   mkdir -p ~/gmountie\n"+
			"  │   gmountie mount '%s/shared' ~/gmountie\n"+
			"  └────────────────────────────────────────────────────\n\n",
		configFile, fr.dataDir, fr.password, fingerprint, target)
}

// applyServeVerbose forces debug-level logging when the global --verbose flag
// is set (it previously only affected mount/ls; `serve -v` was a silent no-op).
// An explicit log.level in the config is overridden, matching the client.
func applyServeVerbose(cfg *serverConfig.Config, verbose bool) {
	if cfg == nil || !verbose {
		return
	}
	if cfg.Log == nil {
		cfg.Log = &log.LogConfig{}
	}
	cfg.Log.Level = "debug"
}

// chownToSquashTarget hands the first-run volume dir to the default squash
// identity (nobody) when the server runs as root. A root server enforces
// identity per operation, so clients act as nobody on the volume; a 0700
// root-owned dir would make every operation fail with EACCES. (A non-root
// server does not switch identity and keeps its own ownership.)
var chownToSquashTarget = func(dir string) error {
	if os.Geteuid() != 0 {
		return nil
	}
	if err := os.Chown(dir, int(serverConfig.NobodyID), int(serverConfig.NobodyID)); err != nil {
		return errors.Wrapf(err, "chown default volume dir %s to the squash identity", dir)
	}
	return nil
}

func init() {
	serveCmd.Flags().BoolVar(&serveCheck, "check", false, "check the config file and exit, without starting the server")
	rootCmd.AddCommand(serveCmd)
}
