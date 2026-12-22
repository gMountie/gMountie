package commands

import (
	"fmt"
	"os"

	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/spf13/cobra"
)

var (
	configFile string
	verbose    bool
)

var rootCmd = &cobra.Command{
	Use:   "gmountie",
	Short: "gmountie — mount remote directories over the network",
	Long: `gMountie is a network filesystem. 'gmountie serve' exposes local directories
as named volumes; 'gmountie mount' mounts one anywhere over TLS-secured gRPC
(FUSE on the client) — no VPN required.`,
	// Errors are printed once, by Execute — not also by cobra, followed by the
	// whole usage text for what is usually a runtime failure (server down,
	// wrong password). Flag/argument errors still point at --help.
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		return cmd.Help()
	},
}

func init() {
	rootCmd.PersistentFlags().StringVarP(&configFile, "config", "c", "",
		"config file (default ~/.config/gmountie/server.yaml or client.yaml); flags override $GMOUNTIE_* variables, which override the file")
	rootCmd.PersistentFlags().BoolVarP(&verbose, "verbose", "v", false,
		"enable verbose (debug-level) logging")
	rootCmd.SetFlagErrorFunc(func(c *cobra.Command, err error) error {
		return fmt.Errorf("%w\nRun '%s --help' for usage", err, c.CommandPath())
	})
}

func Execute() {
	// The CLI binary owns the process, so it opts in to process-global
	// logging: zap's globals and the stdlib `log` default logger route
	// through pkg/utils/log. This is deliberately NOT an import side effect —
	// library consumers of pkg/... keep their own global loggers.
	if err := log.HijackGlobals(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}
