//go:build linux || darwin

package commands

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"text/tabwriter"

	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	"go.gmountie.dev/gmountie/pkg/client/config"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

func newWalCmd() *cobra.Command {
	walCmd := &cobra.Command{
		Use:   "wal",
		Short: "Inspect the client write cache (wal.enabled)",
	}
	var cachePath string
	var clear bool
	status := &cobra.Command{
		Use:   "status <volume>",
		Short: "List deferred writes the server refused (quarantined)",
		Long: "With write caching (wal.enabled), writes are deferred and flushed in\n" +
			"batches. If the server permanently refuses one (e.g. its directory was\n" +
			"removed meanwhile, WHY=refused/depends), or another client took the\n" +
			"volume over while this one was away (WHY=fenced), the writes are not\n" +
			"discarded: they are QUARANTINED — kept, with their data, in\n" +
			"<cache.path>/<volume>/" + wal.QuarantineFile + " — and those paths are\n" +
			"written synchronously from then on. This lists them; --clear removes the\n" +
			"quarantine (remount the volume to lift the synchronous mode).",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveCachePath(cachePath)
			if err != nil {
				return err
			}
			path := filepath.Join(root, args[0], wal.QuarantineFile)
			entries, err := wal.ReadQuarantine(path)
			if err != nil {
				return err
			}
			if clear {
				if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
					return fmt.Errorf("clear quarantine: %w", err)
				}
				_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Cleared %d quarantined write(s) for %s.\n", len(entries), args[0])
				return nil
			}
			renderQuarantine(cmd.OutOrStdout(), args[0], path, entries)
			return nil
		},
	}
	status.Flags().StringVar(&cachePath, "cache-path", "", "client cache root (default: cache.path from the config/profile)")
	status.Flags().BoolVar(&clear, "clear", false, "remove the quarantine (its writes are discarded)")
	addProfileFlag(status)
	walCmd.AddCommand(status)
	return walCmd
}

func init() {
	rootCmd.AddCommand(newWalCmd())
}

// resolveCachePath: --cache-path, else cache.path of the profile/config file,
// else the default.
func resolveCachePath(flag string) (string, error) {
	if flag != "" {
		return flag, nil
	}
	profilePath, err := resolveProfilePath()
	if err != nil {
		return "", err
	}
	cfgPath := configFile
	if profilePath != "" {
		cfgPath = profilePath
	}
	var sub *viper.Viper
	if cfgPath != "" {
		v := viper.New()
		v.SetConfigFile(cfgPath)
		if err := v.ReadInConfig(); err != nil {
			return "", fmt.Errorf("failed to read config file %s: %w", cfgPath, err)
		}
		sub = v.Sub("cache")
	}
	cfg, err := config.NewCacheConfig(sub)
	if err != nil {
		return "", err
	}
	return cfg.Path, nil
}

func renderQuarantine(out io.Writer, volume, path string, entries []wal.QuarantinedOp) {
	if len(entries) == 0 {
		_, _ = fmt.Fprintf(out, "No quarantined writes for %s.\n", volume)
		return
	}
	_, _ = fmt.Fprintf(out, "%d write(s) for %s were not applied and are kept in %s\n(WHY: refused = the server rejected it, depends = queued on a refused path,\nfenced = another client took the volume over while this one was away):\n\n", len(entries), volume, path)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "WHEN\tOP\tPATH\tBYTES\tWHY\tSERVER ERROR")
	for _, e := range entries {
		p := e.Op.Path
		if e.Op.NewPath != "" {
			p += " -> " + e.Op.NewPath
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\n",
			e.At.Local().Format("2006-01-02 15:04:05"), e.Op.Kind, p, len(e.Op.Data), e.Reason, e.FsError)
	}
	_ = tw.Flush()
	_, _ = fmt.Fprintln(out, "\nThe file holds each write's data (JSON). These paths write synchronously until\nyou run `gmountie wal status --clear "+volume+"` and remount.")
}
