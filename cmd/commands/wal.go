//go:build linux || darwin

package commands

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	"go.gmountie.dev/gmountie/pkg/client/config"
	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"

	"github.com/spf13/cobra"
)

func newWalCmd() *cobra.Command {
	walCmd := &cobra.Command{
		Use:   "wal",
		Short: "Inspect the client write cache (wal.enabled)",
	}
	var cachePath string
	var clear bool
	status := &cobra.Command{
		Use:   "status [<server>/]<volume>",
		Short: "List deferred writes the server refused (quarantined)",
		Long: "With write caching (wal.enabled), writes are deferred and flushed in\n" +
			"batches. If the server permanently refuses one (e.g. its directory was\n" +
			"removed meanwhile, WHY=refused/depends), or another client took the\n" +
			"volume over while this one was away (WHY=fenced), the writes are not\n" +
			"discarded: they are QUARANTINED — kept, with their data, in\n" +
			"<cache.path>/<server>/<volume>/" + wal.QuarantineFile + " — and those\npaths are " +
			"written synchronously from then on. This lists them; --clear removes the\n" +
			"quarantine (remount the volume to lift the synchronous mode).",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveCachePath(cachePath)
			if err != nil {
				return err
			}
			path, err := findQuarantine(root, args[0])
			if err != nil {
				return err
			}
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

// findQuarantine locates the quarantine of volume, given as "volume" or, when
// several servers have one of that name, "server/volume". It returns "" when there
// is none.
func findQuarantine(root, volume string) (string, error) {
	dir := volume
	if !strings.Contains(volume, "/") {
		dir = filepath.Join("*", volume)
	}
	found, err := filepath.Glob(filepath.Join(root, dir, wal.QuarantineFile))
	if err != nil || len(found) == 0 {
		return "", err
	}
	if len(found) > 1 {
		names := make([]string, len(found))
		for i, path := range found {
			names[i], _ = filepath.Rel(root, filepath.Dir(path))
		}
		return "", fmt.Errorf("several servers have a volume %q, name one: %s", volume, strings.Join(names, ", "))
	}
	return found[0], nil
}

// resolveCachePath: --cache-path, else cache.path of the profile/config file,
// else the default.
func resolveCachePath(flag string) (string, error) {
	if flag != "" {
		return flag, nil
	}
	v, _, _, err := loadClientFile()
	if err != nil {
		return "", err
	}
	cfg, err := config.NewCacheConfig(v.Sub("cache"))
	if err != nil {
		return "", err
	}
	return commonconfig.ExpandHome(cfg.Path), nil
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
