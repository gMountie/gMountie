//go:build linux || darwin

package commands

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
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
	walCmd.AddCommand(newWalStatusCmd(), newWalRecoverCmd())
	return walCmd
}

func newWalStatusCmd() *cobra.Command {
	var cachePath string
	var clear bool
	status := &cobra.Command{
		Use:   "status [<server>/]<volume>",
		Short: "List cached writes that are not on the server",
		Long: "With write caching (wal.enabled), writes are kept on this machine first and\n" +
			"sent to the server in batches. This lists the ones the server does not have:\n\n" +
			"  waiting  not sent yet, for example because the mount was killed. The next\n" +
			"           mount of the volume sends them. While the volume is mounted,\n" +
			"           `gmountie status` shows how many there are.\n" +
			"  refused  the server did not take the write (WHY=refused, or depends for the\n" +
			"           ones after it on the same path), or another client took the volume\n" +
			"           over in the meantime (WHY=fenced). They are kept, with their data,\n" +
			"           in <cache.path>/<server>/<volume>/" + wal.QuarantineFile + ",\n" +
			"           and those paths are written directly from then on.\n\n" +
			"`gmountie wal recover` turns both back into files. --clear drops the refused\n" +
			"ones; remount the volume to cache writes to those paths again.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir, err := findWriteCache(cachePath, args[0])
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			refused, err := readRefused(dir)
			if err != nil {
				return err
			}
			if clear {
				if dir != "" {
					if err := os.Remove(filepath.Join(dir, wal.QuarantineFile)); err != nil && !os.IsNotExist(err) {
						return fmt.Errorf("clear refused writes: %w", err)
					}
				}
				_, _ = fmt.Fprintf(out, "Cleared %d refused write(s) of %s.\n", len(refused), args[0])
				return nil
			}
			pending, err := readPending(dir)
			switch {
			case errors.Is(err, wal.ErrLogInUse):
				_, _ = fmt.Fprintf(out, "%s is mounted: `gmountie status` shows how many writes are waiting.\n", args[0])
			case err != nil:
				return err
			case len(pending) == 0:
				_, _ = fmt.Fprintf(out, "No writes of %s are waiting.\n", args[0])
			default:
				renderPending(out, args[0], pending)
			}
			renderQuarantine(out, args[0], filepath.Join(dir, wal.QuarantineFile), refused)
			return nil
		},
	}
	status.Flags().StringVar(&cachePath, "cache-path", "", "client cache root (default: cache.path from the config/profile)")
	status.Flags().BoolVar(&clear, "clear", false, "drop the refused writes and their data")
	addProfileFlag(status)
	return status
}

func newWalRecoverCmd() *cobra.Command {
	var cachePath, to string
	cmd := &cobra.Command{
		Use:   "recover [<server>/]<volume> --to <folder>",
		Short: "Copy cached writes that are not on the server into a folder",
		Long: "Turns the writes that `gmountie wal status` lists back into files, in a new or\n" +
			"empty folder. Compare them with the files on the server and copy what you need.\n\n" +
			"A file that was created through the cache is complete. Of a file that was on the\n" +
			"server before, only the changed parts are there; those files are listed.\n\n" +
			"Nothing is removed: writes that are waiting are still sent at the next mount, and\n" +
			"refused ones stay until `gmountie wal status --clear`.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir, err := findWriteCache(cachePath, args[0])
			if err != nil {
				return err
			}
			refused, err := readRefused(dir)
			if err != nil {
				return err
			}
			ops, err := readPending(dir)
			if errors.Is(err, wal.ErrLogInUse) {
				_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "%s is mounted: only refused writes are recovered, the waiting ones are still being sent.\n", args[0])
			} else if err != nil {
				return err
			}
			for _, e := range refused {
				ops = append(ops, e.Op)
			}
			if len(ops) == 0 {
				return fmt.Errorf("nothing to recover: the server has every write of %s", args[0])
			}
			if err := emptyFolder(to); err != nil {
				return err
			}
			res, err := wal.Recover(ops, to)
			if err != nil {
				return err
			}
			renderRecovered(cmd.OutOrStdout(), to, res)
			return nil
		},
	}
	cmd.Flags().StringVar(&cachePath, "cache-path", "", "client cache root (default: cache.path from the config/profile)")
	cmd.Flags().StringVar(&to, "to", "", "folder to write to; created if missing, else it must be empty")
	_ = cmd.MarkFlagRequired("to")
	addProfileFlag(cmd)
	return cmd
}

func init() {
	rootCmd.AddCommand(newWalCmd())
}

// emptyFolder makes sure that dir exists and is empty.
func emptyFolder(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		return fmt.Errorf("%s is not empty; name a new folder", dir)
	}
	return nil
}

func readRefused(dir string) ([]wal.QuarantinedOp, error) {
	if dir == "" {
		return nil, nil
	}
	return wal.ReadQuarantine(filepath.Join(dir, wal.QuarantineFile))
}

func readPending(dir string) ([]wal.Op, error) {
	if dir == "" {
		return nil, nil
	}
	return wal.ReadPending(filepath.Join(dir, wal.LogFile))
}

// findWriteCache locates the folder with the write log or the refused writes of
// volume, given as "volume" or, when several servers have one of that name,
// "server/volume". It returns "" when there is none.
func findWriteCache(cachePath, volume string) (string, error) {
	root, err := resolveCachePath(cachePath)
	if err != nil {
		return "", err
	}
	dir := volume
	if !strings.Contains(volume, "/") {
		dir = filepath.Join("*", volume)
	}
	var found []string
	for _, file := range []string{wal.LogFile, wal.QuarantineFile} {
		paths, err := filepath.Glob(filepath.Join(root, dir, file))
		if err != nil {
			return "", err
		}
		for _, p := range paths {
			if d := filepath.Dir(p); !slices.Contains(found, d) {
				found = append(found, d)
			}
		}
	}
	if len(found) == 0 {
		return "", nil
	}
	if len(found) > 1 {
		names := make([]string, len(found))
		for i, d := range found {
			names[i], _ = filepath.Rel(root, d)
		}
		slices.Sort(names)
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

func opPath(op wal.Op) string {
	if op.NewPath != "" {
		return printable(op.Path) + " -> " + printable(op.NewPath)
	}
	return printable(op.Path)
}

func renderPending(out io.Writer, volume string, ops []wal.Op) {
	_, _ = fmt.Fprintf(out, "%d write(s) of %s are waiting; the next mount of the volume sends them:\n\n", len(ops), volume)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "OP\tPATH\tBYTES")
	for _, op := range ops {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\n", op.Kind, opPath(op), len(op.Data))
	}
	_ = tw.Flush()
	_, _ = fmt.Fprintf(out, "\nTo get them as files instead: gmountie wal recover %s --to <folder>\n\n", volume)
}

func renderQuarantine(out io.Writer, volume, path string, entries []wal.QuarantinedOp) {
	if len(entries) == 0 {
		_, _ = fmt.Fprintf(out, "No refused writes for %s.\n", volume)
		return
	}
	_, _ = fmt.Fprintf(out, "%d write(s) for %s were refused and are kept in %s\n(WHY: refused = the server rejected it, depends = queued on a refused path,\nfenced = another client took the volume over while this one was away):\n\n", len(entries), volume, path)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "WHEN\tOP\tPATH\tBYTES\tWHY\tSERVER ERROR")
	for _, e := range entries {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\n",
			e.At.Local().Format("2006-01-02 15:04:05"), e.Op.Kind, opPath(e.Op), len(e.Op.Data), e.Reason, e.FsError)
	}
	_ = tw.Flush()
	_, _ = fmt.Fprintf(out, "\nTo get them as files: gmountie wal recover %s --to <folder>\nThese paths are written directly until you run `gmountie wal status --clear %s`\nand remount.\n", volume, volume)
}

func renderRecovered(out io.Writer, dir string, res wal.Recovered) {
	_, _ = fmt.Fprintf(out, "Recovered %d complete file(s) to %s\n", len(res.Files), dir)
	if len(res.Partial) > 0 {
		_, _ = fmt.Fprintf(out, "\nThe server has a version of these %d file(s), and here are only the parts\nwritten since; compare them, don't copy them over the originals:\n", len(res.Partial))
		for _, p := range res.Partial {
			_, _ = fmt.Fprintln(out, "  "+printable(p))
		}
	}
	if len(res.Skipped) > 0 {
		_, _ = fmt.Fprintf(out, "\n%d change(s) to files that are only on the server:\n", len(res.Skipped))
		for _, op := range res.Skipped {
			_, _ = fmt.Fprintf(out, "  %s %s\n", op.Kind, opPath(op))
		}
	}
}
