//go:build linux || darwin

package commands

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/mount"
	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
)

// mountState is the on-disk record of one active gMountie mount. One JSON file
// per mount lives under mountStateDir(); the foreground mount process (which is
// also the --daemon child) writes it on a successful mount and removes it on
// exit. `gmountie status` lists them; `gmountie unmount` removes them.
type mountState struct {
	Mountpoint string    `json:"mountpoint"`
	Server     string    `json:"server"`
	Volume     string    `json:"volume"`
	PID        int       `json:"pid"`
	StartedAt  time.Time `json:"started_at"`
	// Healthy and HeartbeatAt are refreshed by the running mount process every
	// mountHeartbeatInterval so `gmountie status` (a separate process that can't
	// see the daemon's in-memory session state) can tell a working mount from a
	// zombie whose session is locked out. A zero HeartbeatAt means the record
	// predates heartbeating (treated as healthy/unknown). See mountStatus.
	Healthy     bool      `json:"healthy,omitempty"`
	HeartbeatAt time.Time `json:"heartbeat_at,omitempty"`
	// Problem is why the mount is not healthy, e.g. "login refused".
	Problem string `json:"problem,omitempty"`
	// Cache reports whether the client cache is on; WAL is the write cache's
	// state (nil when write caching is off). LogPath is where a --daemon
	// mount logs ("" for a foreground mount: its terminal).
	Cache   bool        `json:"cache,omitempty"`
	WAL     *walSummary `json:"wal,omitempty"`
	LogPath string      `json:"log_path,omitempty"`
	// Version is this mount's gMountie release, ServerVersion the server's when
	// it was mounted ("" when the server did not say).
	Version       string `json:"version,omitempty"`
	ServerVersion string `json:"server_version,omitempty"`
	// Unmounting: the volume is no longer mounted, or about to be, and its process
	// is waiting for open files to close or for cached writes to arrive.
	Unmounting bool `json:"unmounting,omitempty"`
	// Orphaned marks a kernel gMountie mount with no live process: a dead
	// mountpoint left by a killed or crashed mount (#273). Synthesised by
	// `gmountie status`, never written to a state file.
	Orphaned bool `json:"orphaned,omitempty"`
	// Hung marks an orphaned mount that does not answer at all (its stat
	// times out) rather than failing with ENOTCONN.
	Hung bool `json:"hung,omitempty"`
}

// versionNote says so when the mount and its server are different releases; ""
// when they are not.
func (st mountState) versionNote() string {
	if !mount.VersionsMismatch(st.Version, st.ServerVersion) {
		return ""
	}
	return fmt.Sprintf("%s: this mount runs gmountie %s and its server %s; install the same release on both",
		st.Mountpoint, st.Version, st.ServerVersion)
}

// walSummary is the write-cache state a mount publishes for `gmountie status`.
type walSummary struct {
	PendingOps    int64     `json:"pending_ops"`
	PendingBytes  int64     `json:"pending_bytes"`
	PendingSince  time.Time `json:"pending_since,omitempty"`
	FlushFailures int64     `json:"flush_failures,omitempty"`
	Quarantined   int       `json:"quarantined,omitempty"`
	// QuarantinedBefore of them are from before this mount.
	QuarantinedBefore int `json:"quarantined_before,omitempty"`
	// Off: the server does not allow write caching.
	Off bool `json:"off,omitempty"`
	// Dir holds the write log and the quarantine.
	Dir string `json:"dir,omitempty"`
}

// mountHeartbeatInterval is how often the running mount refreshes its record's
// health. A var so tests can shorten it.
var mountHeartbeatInterval = 5 * time.Second

// mountStatePoll is how often it checks whether cached writes started or stopped
// waiting for the server, which the record says without waiting for the next beat.
var mountStatePoll = 500 * time.Millisecond

// mountHeartbeatStaleWindow is how long a mount whose process is alive but no
// longer refreshing its record can go before it's reported "stale" (the daemon
// is wedged). A multiple of the interval so an ordinary missed tick (scheduling
// jitter, a slow rewrite) doesn't flip the label.
func mountHeartbeatStaleWindow() time.Duration { return 3 * mountHeartbeatInterval }

// mountStatus is the health label `gmountie status` shows for a mount.
const (
	mountStatusActive   = "active"   // session healthy (or pre-heartbeat record)
	mountStatusDegraded = "degraded" // process alive but session not healthy (e.g. revoked/reconnecting)
	mountStatusStale    = "stale"    // process alive but heartbeat stopped (daemon wedged)
	mountStatusLeaving  = "unmounting"
)

// mountStatusOf classifies a record's health at time now. A zero HeartbeatAt
// (record written before this feature, or before the first tick) is reported
// active rather than guessed-degraded.
func mountStatusOf(st mountState, now time.Time) string {
	if st.Unmounting {
		return mountStatusLeaving
	}
	if st.HeartbeatAt.IsZero() {
		return mountStatusActive
	}
	if now.Sub(st.HeartbeatAt) > mountHeartbeatStaleWindow() {
		return mountStatusStale
	}
	if !st.Healthy {
		return mountStatusDegraded
	}
	return mountStatusActive
}

// processAlive reports whether a process with the given pid exists. It's a var
// so tests can substitute a deterministic checker. signal 0 performs error
// checking without delivering a signal — ESRCH means the process is gone.
var processAlive = func(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// mountStateDir is $XDG_STATE_HOME/gmountie/mounts, re-read on each call
// (an $XDG_STATE_HOME set after package init is picked up; see config.XDG).
func mountStateDir() string {
	return filepath.Join(commonconfig.XDG().StateHome, "gmountie", "mounts")
}

// stateFilePath maps a mountpoint to its state file. The abs path is hashed so
// the filename is fixed-length and filesystem-safe regardless of the path.
func stateFilePath(mountpoint string) string {
	abs := mountpoint
	if a, err := filepath.Abs(mountpoint); err == nil {
		abs = a
	}
	sum := sha256.Sum256([]byte(abs))
	return filepath.Join(mountStateDir(), hex.EncodeToString(sum[:])+".json")
}

// writeMountState persists a mount record, keyed by its mountpoint.
func writeMountState(st mountState) error {
	if abs, err := filepath.Abs(st.Mountpoint); err == nil {
		st.Mountpoint = abs
	}
	if st.StartedAt.IsZero() {
		st.StartedAt = time.Now()
	}
	if err := os.MkdirAll(mountStateDir(), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	// Atomic write (temp + rename): the heartbeat rewrites this file every few
	// seconds while `status`/`unmount` read it concurrently. A plain truncate
	// + write could be observed half-written, making listMountStates skip the
	// record (its json.Unmarshal `continue`) and the mount flicker out of the
	// listing. Rename is atomic on the same filesystem.
	final := stateFilePath(st.Mountpoint)
	tmp, err := os.CreateTemp(mountStateDir(), ".mount-*.json.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, final); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

// removeMountState deletes the record for a mountpoint. A missing file is not
// an error — the mount may already be gone.
func removeMountState(mountpoint string) error {
	if err := os.Remove(stateFilePath(mountpoint)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// ownsMountState reports whether the record of mountpoint is pid's: once a volume
// is unmounted, another process can mount something there.
func ownsMountState(mountpoint string, pid int) bool {
	st, ok, err := findMountState(mountpoint)
	return err == nil && ok && st.PID == pid
}

// findMountState returns the live mount record for a mountpoint, if any.
func findMountState(mountpoint string) (mountState, bool, error) {
	states, err := listMountStates()
	if err != nil {
		return mountState{}, false, err
	}
	target := mountpoint
	if abs, err := filepath.Abs(mountpoint); err == nil {
		target = abs
	}
	for _, st := range states {
		if st.Mountpoint == target {
			return st, true, nil
		}
	}
	return mountState{}, false, nil
}

// listMountStates returns the live mounts, sorted by mountpoint. Records whose
// process is no longer alive are pruned from disk (a mount killed with SIGKILL
// leaves a stale file) so callers never see ghosts.
func listMountStates() ([]mountState, error) {
	dir := mountStateDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}

	var states []mountState
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		path := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var st mountState
		if err := json.Unmarshal(data, &st); err != nil {
			continue // skip unreadable record rather than fail the whole listing
		}
		if !processAlive(st.PID) {
			_ = os.Remove(path) // prune stale entry
			continue
		}
		states = append(states, st)
	}
	sort.Slice(states, func(i, j int) bool { return states[i].Mountpoint < states[j].Mountpoint })
	return states, nil
}
