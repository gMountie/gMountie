//go:build linux || darwin

package commands

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
)

var statusCmd = &cobra.Command{
	Use:   "status",
	Short: "List active gMountie mounts on this machine",
	Long: "Lists the volumes currently mounted by gMountie (foreground and --daemon),\n" +
		"with their mountpoint, server, volume, pid, uptime, connection state, cache,\n" +
		"and write-cache state (writes waiting for the server, quarantined writes).\n" +
		"Mounts whose process has died are pruned. Stop one with\n" +
		"`gmountie unmount <mountpoint>`. --json prints the full records.",
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		states, err := listMountStates()
		if err != nil {
			return fmt.Errorf("read mount state: %w", err)
		}
		states = append(states, orphanedMounts(states, kernelGmountieMounts())...)
		if statusJSON {
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			if states == nil {
				states = []mountState{}
			}
			return enc.Encode(states)
		}
		renderMountStates(cmd.OutOrStdout(), states)
		return nil
	},
}

var statusJSON bool

func init() {
	statusCmd.Flags().BoolVar(&statusJSON, "json", false, "print the mount records as JSON")
	rootCmd.AddCommand(statusCmd)
}

// renderMountStates prints a table of active mounts, or a friendly note when
// there are none.
func renderMountStates(out io.Writer, states []mountState) {
	if len(states) == 0 {
		_, _ = fmt.Fprintln(out, "No active gMountie mounts.")
		return
	}
	now := time.Now()
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "MOUNTPOINT\tVOLUME\tSERVER\tPID\tUPTIME\tSTATUS\tCACHE\tWRITES")
	var logs []string
	for _, st := range states {
		if st.Orphaned {
			state := "dead (process gone)"
			if st.Hung {
				state = "not responding"
			}
			_, _ = fmt.Fprintf(tw, "%s\t-\t-\t-\t-\t%s: run gmountie unmount %s\t-\t-\n", st.Mountpoint, state, st.Mountpoint)
			continue
		}
		health := mountStatusOf(st, now)
		if health == mountStatusDegraded && st.Problem != "" {
			health += " (" + st.Problem + ")"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\n",
			st.Mountpoint, st.Volume, st.Server, st.PID, uptime(st.StartedAt), health,
			onOff(st.Cache), writesSummary(st.WAL, now))
		if st.LogPath != "" {
			logs = append(logs, fmt.Sprintf("  %s: %s", st.Mountpoint, st.LogPath))
		}
	}
	_ = tw.Flush()
	for _, st := range states {
		if note := st.versionNote(); note != "" {
			_, _ = fmt.Fprintf(out, "\nwarning: %s\n", note)
		}
	}
	if len(logs) > 0 {
		_, _ = fmt.Fprintln(out, "\nLogs:")
		for _, l := range logs {
			_, _ = fmt.Fprintln(out, l)
		}
	}
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

// writesSummary renders the write-cache column: "direct" without write
// caching, "synced" when nothing waits, else what waits and for how long,
// plus quarantined writes and a failing flush.
func writesSummary(w *walSummary, now time.Time) string {
	if w == nil {
		return "direct"
	}
	var parts []string
	if w.Off && w.PendingOps == 0 {
		parts = append(parts, "direct (write caching is off on the server)")
	} else if w.PendingOps == 0 {
		parts = append(parts, "synced")
	} else {
		p := fmt.Sprintf("%d pending (%s", w.PendingOps, humanBytes(w.PendingBytes))
		if !w.PendingSince.IsZero() {
			p += ", " + now.Sub(w.PendingSince).Round(time.Second).String()
		}
		parts = append(parts, p+")")
	}
	if w.FlushFailures > 0 {
		parts = append(parts, fmt.Sprintf("flush failing ×%d", w.FlushFailures))
	}
	if w.Quarantined > 0 {
		parts = append(parts, fmt.Sprintf("%d quarantined — see `gmountie wal status`", w.Quarantined))
	}
	return strings.Join(parts, "; ")
}

// humanBytes renders n in B/KB/MB/GB (decimal).
func humanBytes(n int64) string {
	const unit = 1000
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(n)/float64(div), "kMGT"[exp])
}

// uptime renders a compact human duration since started (e.g. "1m30s"). Returns
// "-" when the start time is unknown.
func uptime(started time.Time) string {
	if started.IsZero() {
		return "-"
	}
	d := time.Since(started).Round(time.Second)
	if d < 0 {
		d = 0
	}
	return d.String()
}
