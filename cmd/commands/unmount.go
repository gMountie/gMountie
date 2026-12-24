//go:build linux || darwin

package commands

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend/wal"

	"github.com/spf13/cobra"
)

// signalMount asks a gMountie mount process to unmount and exit. SIGTERM hits
// the same handler as Ctrl-C, so the process unmounts cleanly via its deferred
// teardown. A var so tests can substitute it.
var signalMount = func(pid int) error { return syscall.Kill(pid, syscall.SIGTERM) }

// unmountWaitTimeout / unmountPollInterval bound waitMountExit's polling.
// Package vars so tests can shorten them.
var (
	unmountWaitTimeout  = 10 * time.Second
	unmountPollInterval = 50 * time.Millisecond
	// unmountDrainWait is how long a detached mount's process may take to exit
	// before we say that files are still open in it.
	unmountDrainWait = 2 * time.Second
	// unmountFlushWait is the same for a mount that may have cached writes to
	// send. The mount itself gives up after 30 s without an answer.
	unmountFlushWait = 40 * time.Second
)

// unmountOutcome is how a signalled mount finished tearing down.
type unmountOutcome int

const (
	// outcomeProcessGone: the mount process exited — fully torn down and clean.
	outcomeProcessGone unmountOutcome = iota
	// outcomeDetached: the mountpoint is no longer mounted (lazy MNT_DETACH took
	// effect) but the process is still draining open fds in the background. The
	// path is already gone from the user's view; the process exits when the fds
	// close and removes its own state record then.
	outcomeDetached
	// outcomeBusy: still mounted after the timeout — genuinely stuck.
	outcomeBusy
)

// waitMountExit polls a signalled mount until it has torn down. It returns as
// soon as either the process exits (clean) or the mountpoint is *confidently*
// detached from the namespace (lazy unmount of a busy mount — the path is gone
// even though the process lingers to drain open fds). An indeterminate stat
// (a hung mount) is not treated as detached; only a mount still attached after
// the timeout is reported busy. Polling the mountpoint (not just the process)
// is what makes a busy unmount succeed promptly instead of a 10 s false error.
//
// synced tells whether a process whose mount is detached has no cached writes left
// to send: that long it may take to exit, up to unmountFlushWait.
func waitMountExit(pid int, mountpoint string, synced func() bool) unmountOutcome {
	deadline := time.Now().Add(unmountWaitTimeout)
	for {
		if !processAlive(pid) {
			return outcomeProcessGone
		}
		if checkMounted(mountpoint) == mountNo {
			// Without open files the process is gone in a moment.
			for start := time.Now(); time.Since(start) < unmountDrainWait ||
				(!synced() && time.Since(start) < unmountFlushWait); time.Sleep(unmountPollInterval) {
				if !processAlive(pid) {
					return outcomeProcessGone
				}
			}
			return outcomeDetached
		}
		if !time.Now().Before(deadline) {
			return outcomeBusy
		}
		time.Sleep(unmountPollInterval)
	}
}

// mountCheck is the tri-state result of checkMounted.
type mountCheck int

const (
	mountUnknown mountCheck = iota // stat failed — can't tell (e.g. a dead mount)
	mountYes                       // confidently a mount point
	mountNo                        // confidently not a mount point
	mountIsHung                    // the mount point does not answer a stat
)

// checkMounted reports whether path is a mount point by comparing its device
// number to its parent's — a mount point sits on a different device than the
// directory it covers. Returns mountUnknown on any stat error so callers treat
// "can't tell" distinctly from "confidently not mounted": the idempotent
// fast-path only triggers on mountNo, while mountUnknown falls through to an
// explicit fuseUnmount (which treats a "not mounted" result as success). A var
// so tests can drive the mount-point check deterministically.
var checkMounted = func(path string) mountCheck {
	fi, err := probeStat(path)
	if errors.Is(err, errMountHung) {
		return mountIsHung
	}
	if err != nil {
		return mountUnknown
	}
	parent, err := os.Lstat(filepath.Dir(path))
	if err != nil {
		return mountUnknown
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	pst, ok2 := parent.Sys().(*syscall.Stat_t)
	if !ok || !ok2 {
		return mountUnknown
	}
	if st.Dev != pst.Dev {
		return mountYes
	}
	return mountNo
}

// notMountedHints mark a fusermount/umount failure that actually means the path
// was already unmounted — which makes unmount idempotent (a no-op success)
// rather than a hard error on a second invocation.
var notMountedHints = []string{
	"not mounted",
	"not currently mounted",
	"not found in /etc/mtab",
	"no mount point specified",
}

func looksNotMounted(s string) bool {
	s = strings.ToLower(s)
	for _, h := range notMountedHints {
		if strings.Contains(s, h) {
			return true
		}
	}
	return false
}

// pathMissing reports whether path does not exist at all (a typo, not a
// mountpoint). A hung FUSE mount answers ENOTCONN, not ENOENT, so it still
// reaches the unmount tooling. A var so tests can substitute it.
var pathMissing = func(path string) bool {
	_, err := probeStat(path)
	return errors.Is(err, os.ErrNotExist)
}

// errNotMounted: the unmount tool found nothing mounted at the path.
var errNotMounted = errors.New("not mounted")

// fuseUnmount tears down a FUSE mount we don't own a process for, trying the
// FUSE-aware tools first and falling back to umount. A var so tests can
// substitute it.
var fuseUnmount = func(path string) error {
	var errs []string
	for _, c := range [][]string{
		{"fusermount3", "-u", path},
		{"fusermount", "-u", path},
		{"umount", path},
	} {
		if _, err := exec.LookPath(c[0]); err != nil {
			continue
		}
		// CommandContext per the project's noctx lint; this is a short-lived,
		// fire-and-wait invocation so a background context is appropriate.
		out, err := exec.CommandContext(context.Background(), c[0], c[1:]...).CombinedOutput()
		if err == nil {
			return nil
		}
		// Already unmounted is success — keeps unmount idempotent rather than
		// failing a second invocation after a busy mount finally detached —
		// but reported as such, not as "Unmounted".
		if looksNotMounted(string(out)) {
			return errNotMounted
		}
		errs = append(errs, fmt.Sprintf("%s: %v: %s", c[0], err, strings.TrimSpace(string(out))))
	}
	if len(errs) == 0 {
		return fmt.Errorf("no unmount tool found (install fuse3 for fusermount3)")
	}
	return fmt.Errorf("%s", strings.Join(errs, "; "))
}

// fuseDetach lazily detaches a mount that does not answer (fusermount -uz,
// falling back to umount -l). A var so tests can substitute it.
var fuseDetach = func(path string) error {
	var errs []string
	for _, c := range [][]string{
		{"fusermount3", "-uz", path},
		{"fusermount", "-uz", path},
		{"umount", "-l", path},
	} {
		if _, err := exec.LookPath(c[0]); err != nil {
			continue
		}
		out, err := exec.CommandContext(context.Background(), c[0], c[1:]...).CombinedOutput()
		if err == nil {
			return nil
		}
		errs = append(errs, fmt.Sprintf("%s: %v: %s", c[0], err, strings.TrimSpace(string(out))))
	}
	if len(errs) == 0 {
		return fmt.Errorf("no unmount tool found (install fuse3 for fusermount3)")
	}
	return fmt.Errorf("%s", strings.Join(errs, "; "))
}

var unmountCmd = &cobra.Command{
	Use:   "unmount <mountpoint>",
	Short: "Unmount a gMountie volume",
	Long: "Unmounts a gMountie volume. For a mount this machine started (including\n" +
		"--daemon mounts), it signals the mount process to unmount cleanly. For any\n" +
		"other mount it falls back to fusermount3 -u / umount.\n\n" +
		"  gmountie unmount /mnt/shared",
	Args:    cobra.ExactArgs(1),
	Aliases: []string{"umount"},
	RunE: func(cmd *cobra.Command, args []string) error {
		return unmountTarget(cmd.OutOrStdout(), args[0])
	},
}

func init() {
	rootCmd.AddCommand(unmountCmd)
}

// unmountTarget resolves a mountpoint and tears it down: a live gMountie-managed
// mount is signalled to unmount itself; anything else (no record, or a dead
// process whose kernel mount may linger) goes through fuseUnmount. It is
// idempotent — an already-unmounted path is a success. The state record is
// cleared once the path is gone, except when the owning process is still
// draining open files (it removes its own record on exit, so we don't race it).
func unmountTarget(out io.Writer, path string) error {
	abs := path
	if a, err := filepath.Abs(path); err == nil {
		abs = a
	}

	if st, ok, err := findMountState(abs); err != nil {
		return err
	} else if ok && processAlive(st.PID) {
		_, _ = fmt.Fprintf(out, "Stopping gMountie mount at %s (pid %d)…\n", abs, st.PID)
		signalled := time.Now()
		if err := signalMount(st.PID); err != nil {
			return fmt.Errorf("signal mount process %d: %w", st.PID, err)
		}
		if waiting(st.WAL) {
			_, _ = fmt.Fprintf(out, "Sending %d cached write(s) to the server…\n", st.WAL.PendingOps)
		}
		// latest is what the mount says about its cached writes since the signal:
		// what it said before may be some seconds old.
		latest := func() *walSummary {
			if now, ok, err := findMountState(abs); err == nil && ok && now.PID == st.PID && now.HeartbeatAt.After(signalled) {
				return now.WAL
			}
			return nil
		}
		caches := st.WAL != nil && (!st.WAL.Off || waiting(st.WAL))
		synced := func() bool {
			w := latest()
			return !caches || (w != nil && !waiting(w))
		}
		switch waitMountExit(st.PID, abs, synced) {
		case outcomeProcessGone:
			_ = removeMountState(abs)
			_, _ = fmt.Fprintf(out, "Unmounted %s\n", abs)
			return unsentWrites(out, st)
		case outcomeDetached:
			// The mountpoint is already detached; the process is draining open
			// files and exits when they close, removing its own record then —
			// so don't delete it here (a heartbeat from the still-live process
			// could otherwise race a re-create). End-state is correct: rc=0,
			// unless cached writes are left.
			if !synced() {
				left := "the last cached writes"
				if w := latest(); w != nil {
					left = fmt.Sprintf("%d cached write(s)", w.PendingOps)
				}
				return fmt.Errorf("unmounted, but %s have not reached the server after %s; process %d still tries, and what is "+
					"left when it ends is kept and sent by the next mount of this volume", left, unmountFlushWait, st.PID)
			}
			_, _ = fmt.Fprintf(out, "Unmounted %s (process %d is still finishing: programs have files or a shell open in it, or it is waiting for the server)\n", abs, st.PID)
			if w := latest(); w != nil {
				return refusedWrites(out, w)
			}
			return nil
		default: // outcomeBusy
			return fmt.Errorf("mount process %d is still attached at %s after %s; the mountpoint may be stuck",
				st.PID, abs, unmountWaitTimeout)
		}
	}

	// No live gMountie process owns this path. If it is confidently no longer a
	// mount point, unmount is idempotent — report success instead of erroring.
	// An indeterminate stat falls through to fuseUnmount below.
	if pathMissing(abs) {
		_ = removeMountState(abs)
		return fmt.Errorf("%s does not exist (not a mountpoint)", abs)
	}
	switch checkMounted(abs) {
	case mountNo:
		_ = removeMountState(abs)
		_, _ = fmt.Fprintf(out, "%s is not mounted\n", abs)
		return nil
	case mountIsHung:
		// A mount that does not answer can't be unmounted cleanly (that waits
		// on it too): detach it lazily, as umount -l does.
		if err := fuseDetach(abs); err != nil {
			return fmt.Errorf("detach unresponsive mount %s: %w", abs, err)
		}
		_ = removeMountState(abs)
		_, _ = fmt.Fprintf(out, "Detached %s (it was not responding)\n", abs)
		return nil
	}

	if err := fuseUnmount(abs); errors.Is(err, errNotMounted) {
		_ = removeMountState(abs)
		_, _ = fmt.Fprintf(out, "%s is not mounted\n", abs)
		return nil
	} else if err != nil {
		return fmt.Errorf("unmount %s: %w", abs, err)
	}
	_ = removeMountState(abs)
	_, _ = fmt.Fprintf(out, "Unmounted %s\n", abs)
	return nil
}

// unsentWrites checks what the mount that just ended left in its write cache. It
// returns an error if a write did not reach the server, so that a script does not
// take the unmount for "everything is saved".
func unsentWrites(out io.Writer, st mountState) error {
	if st.WAL == nil || st.WAL.Dir == "" {
		return nil
	}
	name := filepath.Join(filepath.Base(filepath.Dir(st.WAL.Dir)), filepath.Base(st.WAL.Dir))
	pending, err := wal.ReadPending(filepath.Join(st.WAL.Dir, wal.LogFile))
	if err != nil {
		return fmt.Errorf("unmounted, but can't tell whether all writes reached the server: %w", err)
	}
	if len(pending) > 0 {
		return fmt.Errorf("unmounted, but %d cached write(s) did not reach the server; they are kept, and the next mount "+
			"of this volume sends them (`gmountie wal status %s` lists them)", len(pending), name)
	}
	return refusedWrites(out, st.WAL)
}

// refusedWrites returns an error if the server refused a write of the mount that w
// is the state of, and prints a note about older ones.
func refusedWrites(out io.Writer, w *walSummary) error {
	if w.Dir == "" {
		return nil
	}
	name := filepath.Join(filepath.Base(filepath.Dir(w.Dir)), filepath.Base(w.Dir))
	refused, err := wal.ReadQuarantine(filepath.Join(w.Dir, wal.QuarantineFile))
	if err != nil {
		return fmt.Errorf("unmounted, but can't read the refused writes: %w", err)
	}
	if n := len(refused) - w.QuarantinedBefore; n > 0 {
		return fmt.Errorf("unmounted, but the server refused %d cached write(s) of this mount; they are kept, see `gmountie wal status %s`", n, name)
	}
	if len(refused) > 0 {
		_, _ = fmt.Fprintf(out, "Note: %d write(s) that the server refused earlier are still kept, see `gmountie wal status %s`\n", len(refused), name)
	}
	return nil
}
