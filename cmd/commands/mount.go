//go:build linux || darwin

package commands

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/config"
	"go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/client/mount"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// startPprofIfEnabled starts a /debug/pprof HTTP listener if the env var
// GMOUNTIE_PPROF_ADDR is set (e.g. "127.0.0.1:6060"). Diagnostic only —
// kept env-gated rather than wired through Config because it's a
// debugger hook, not a runtime feature.
func startPprofIfEnabled() {
	addr := os.Getenv("GMOUNTIE_PPROF_ADDR")
	if addr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	go func() {
		log.Log.Sugar().Infof("pprof listening on %s/debug/pprof/", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Log.Error("pprof server stopped", zap.Error(err))
		}
	}()
}

// startClientMetricsIfEnabled starts a /metrics HTTP listener if the env var
// GMOUNTIE_METRICS_ADDR is set (e.g. "127.0.0.1:9100"). The client's gRPC
// collectors are registered on prometheus.DefaultRegisterer (factory.go), but
// `gmountie mount` otherwise exposes nothing to scrape. Env-gated like pprof —
// an observability hook, not a runtime feature, so no config knob.
func startClientMetricsIfEnabled() {
	addr := os.Getenv("GMOUNTIE_METRICS_ADDR")
	if addr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	go func() {
		log.Log.Sugar().Infof("client metrics listening on %s/metrics", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Log.Error("client metrics server stopped", zap.Error(err))
		}
	}()
}

// authFlags is the basic-auth flag set used by both mount and ls. Each
// command binds its OWN instance (closure pattern), so the two commands no
// longer share mutable package-level state and tests need no hand-resetting.
type authFlags struct {
	authType string
	username string
	password string
}

// addAuthFlags registers -t/-u/-p on cmd, bound to f.
func addAuthFlags(cmd *cobra.Command, f *authFlags) {
	cmd.PersistentFlags().StringVarP(&f.authType, "auth-type", "t", "basic", "authentication type: basic (username/password) or mtls (client certificate)")
	cmd.PersistentFlags().StringVarP(&f.username, "username", "u", "", "username for basic auth")
	cmd.PersistentFlags().StringVarP(&f.password, "password", "p", "", "password for basic auth (visible in ps/history; prefer the prompt or $GMOUNTIE_AUTH_PASSWORD)")
}

// mountFlags holds `gmountie mount`'s flag state. A fresh instance is bound
// per command construction (newMountCmd).
type mountFlags struct {
	serverAddr string
	volumeName string
	auth       authFlags
	rpc        rpcTimeoutFlags
	rawIDs     bool
	daemon     bool
}

// applyVerbose forces debug-level logging onto cfg when the global --verbose
// flag is set, allocating cfg.Log if the config had no log block. Pure (no
// process side effects) so the --verbose→config wiring is unit-testable. An
// explicit log.level in the config is overridden: --verbose is a deliberate
// per-invocation override.
func applyVerbose(cfg *config.Config, verbose bool) {
	if cfg == nil || !verbose {
		return
	}
	if cfg.Log == nil {
		cfg.Log = &log.LogConfig{}
	}
	cfg.Log.Level = "debug"
}

// applyClientLogConfig applies the parsed config's log block to the package
// logger, honoring the global --verbose flag first. This used to happen as a
// constructor side effect inside the client factory (pkg/client/grpc); the CLI
// owns logger configuration now, so library consumers of pkg/client keep their
// own logger (see pkg/utils/log).
//
// --verbose must apply even when the config has no log block, so the nil-Log
// early return is gated on it: applyVerbose allocates cfg.Log when verbose is
// set, and only a still-nil Log (no verbose, no config block) short-circuits.
func applyClientLogConfig(cfg *config.Config) error {
	if cfg == nil {
		return nil
	}
	applyVerbose(cfg, verbose)
	if cfg.Log == nil {
		return nil
	}
	if err := log.Reconfigure(*cfg.Log, os.Stderr); err != nil {
		return fmt.Errorf("configure logger: %w", err)
	}
	return nil
}

// applyMountSpec maps a parsed shorthand spec onto the viper instance and
// returns the volume name it carried. Explicit flags (checked by the caller)
// still take precedence over these values.
func applyMountSpec(v *viper.Viper, spec mountSpec) string {
	v.Set("server.address", spec.Host)
	v.Set("server.port", fmt.Sprintf("%d", spec.Port))
	if spec.Username != "" {
		v.Set("auth.username", spec.Username)
	}
	return spec.Volume
}

// resolveAuth fills viper's auth.* keys for a client command (mount/ls),
// resolving the password without leaving it on the command line.
//
// auth.type falls back to the flag default ("basic") when empty, so a config
// file that omits it still authenticates. For basic auth it writes the COMPLETE
// tuple (type, username, password) as a single override: viper's Sub("auth")
// (used by ParseConfig) does not deep-merge a partial override over the
// config-file map, so setting only auth.password would otherwise drop a config
// file's auth.username. Non-basic auth leaves the config sub-tree untouched.
//
// Password precedence: --password flag > $GMOUNTIE_AUTH_PASSWORD > config file > prompt.
func resolveAuth(cmd *cobra.Command, v *viper.Viper, f *authFlags) error {
	authTypeVal := v.GetString("auth.type")
	if authTypeVal == "" || cmd.Flags().Changed("auth-type") {
		authTypeVal = f.authType
	}
	if authTypeVal != "basic" {
		return nil
	}

	user := v.GetString("auth.username")
	if cmd.Flags().Changed("username") {
		user = f.username
	}
	if user == "" {
		return fmt.Errorf("username is required for basic auth (use user@host or -u)")
	}

	var pw string
	if daemonPassword != "" {
		pw = daemonPassword
	} else if cmd.Flags().Changed("password") {
		pw = f.password
	} else if env := os.Getenv(passwordEnvVar); env != "" {
		pw = env // like every other GMOUNTIE_* variable, over the file
	} else {
		configured, err := resolveConfiguredPassword(cmd.Context(), v)
		if err != nil {
			return err
		}
		pw = configured
		if pw == "" {
			resolved, err := resolvePassword("", cmd.InOrStdin(), cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			pw = resolved
		}
	}

	v.Set("auth.type", "basic")
	v.Set("auth.username", user)
	v.Set("auth.password", pw)
	return nil
}

// mountTarget bundles the fully-resolved inputs runMount needs: the parsed
// client config plus the volume, mountpoint and presentation strings derived
// from flag/spec/profile/credential layering in buildMountConfig.
type mountTarget struct {
	cfg        *config.Config
	volume     string
	mountpoint string
	addr       string
	// password is the resolved basic-auth password, carried for the --daemon
	// pipe hand-off (the detached child has no TTY to prompt; the secret is
	// passed over fd 4, never the environment — see daemon.go / CQ-L2).
	password string
	rawIDs   bool
}

// buildMountConfig layers profile/config file, shorthand spec, credential
// blob and explicit CLI flags into a parsed config and resolves the volume
// and mountpoint. Pure resolution + validation: no networking, no process
// side effects beyond logger configuration.
//
// Precedence (highest first): explicit flag > shorthand spec > config
// file > flag default. The shorthand is typed explicitly on the command
// line, so it wins over a config file; a config file's values must not
// be silently shadowed by flag defaults the user never set.
func buildMountConfig(cmd *cobra.Command, args []string, f *mountFlags) (*mountTarget, error) {
	v, _, explicit, err := loadClientFile()
	if err != nil {
		return nil, err
	}

	// Positional forms:
	//   2 args: "<spec> <mountpoint>" — spec seeds server/user/volume
	//   1 arg : "<mountpoint>"        — flags/config supply the rest
	//   0 args: profile supplies mountpoint via mount.path
	volume := f.volumeName
	var mountpoint string
	usedSpec := len(args) == 2
	switch len(args) {
	case 2:
		spec, err := parseMountSpec(args[0])
		if err != nil && looksLikeAddress(args[1]) {
			return nil, fmt.Errorf("the address comes first: gmountie mount %s %s", args[1], args[0])
		}
		if err != nil {
			return nil, err
		}
		if !explicit {
			v = forServer(v, spec.Host)
		}
		vol := applyMountSpec(v, spec)
		if volume == "" {
			volume = vol
		}
		mountpoint = args[1]
	case 1:
		mountpoint = args[0]
		if looksLikeAddress(mountpoint) {
			return nil, fmt.Errorf("say where to mount it, in a folder that exists: gmountie mount %s ~/mnt", mountpoint)
		}
	}

	// Decode a single-blob credential (file flag or $GMOUNTIE_CREDENTIALS)
	// and apply it over the config file but under explicit CLI flags. This
	// supplies the endpoint + mTLS material + auth.type=mtls so the client
	// can mount with cert-only auth and no config file.
	credApplied, err := applyCredentialToViper(v)
	if err != nil {
		return nil, err
	}

	// -s "host:port" overrides the spec/file only when explicitly set (or
	// when there's neither a config file, a shorthand spec, nor a credential
	// to supply it). Without the `!credApplied` guard the -s default
	// (127.0.0.1:9449) would clobber the credential's endpoint.
	// net.SplitHostPort handles IPv6 bracket notation ([::1]:9449) correctly.
	if cmd.Flags().Changed("server") || (v.GetString("server.address") == "" && !usedSpec && !credApplied) {
		host, port, err := net.SplitHostPort(f.serverAddr)
		if err != nil {
			return nil, fmt.Errorf("invalid server address %q (want host:port): %w", f.serverAddr, err)
		}
		if !explicit && !usedSpec && !credApplied {
			v = forServer(v, host)
		}
		v.Set("server.address", host)
		v.Set("server.port", port)
	}

	// Validate the mountpoint BEFORE resolveAuth may prompt for a password:
	// typing a password only to learn the directory is missing (or was never
	// given) is the wrong order.
	if early := firstNonEmpty(mountpoint, expandHome(v.GetString("mount.path"))); early == "" {
		return nil, fmt.Errorf("mountpoint is required (pass it as an argument or set mount.path in the profile)")
	} else if err := checkMountpoint(early); err != nil {
		return nil, err
	}

	if err := resolveAuth(cmd, v, &f.auth); err != nil {
		return nil, err
	}
	applyRpcTimeoutFlags(cmd, v, &f.rpc)

	// Generic --set overrides win over the config file, env, and the flags
	// resolved above; struct-derived key validation rejects typos.
	if err := applySetOverrides(v); err != nil {
		return nil, err
	}

	cfg, err := config.ParseConfig(v)
	if err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}
	if err := applyClientLogConfig(cfg); err != nil {
		return nil, err
	}

	// Fall back to the profile/config mount block for anything the CLI omitted.
	rawIDs := f.rawIDs
	if sm, ok := cfg.Mount.(*config.SingleMountConfig); ok {
		if volume == "" {
			volume = sm.Volume
		}
		if mountpoint == "" {
			mountpoint = expandHome(sm.Path)
		}
		// raw IDs are enabled by either the --raw-ids flag or `mount.raw_ids`
		// in the config file (it's opt-in; either source turns it on).
		if sm.RawIDs {
			rawIDs = true
		}
	}
	// An empty volume name is allowed here: NewClientForVolume lists the
	// caller's volumes and auto-selects the sole one (erroring on zero or
	// many). An explicit -n / shorthand / profile volume still wins.
	if mountpoint == "" {
		return nil, fmt.Errorf("mountpoint is required (pass it as an argument or set mount.path in the profile)")
	}

	if err := checkMountpoint(mountpoint); err != nil {
		return nil, err
	}

	return &mountTarget{
		cfg:        cfg,
		volume:     volume,
		mountpoint: mountpoint,
		addr:       net.JoinHostPort(cfg.Server.Address, fmt.Sprintf("%d", cfg.Server.Port)),
		password:   v.GetString("auth.password"),
		rawIDs:     rawIDs,
	}, nil
}

var hostPortPrefix = regexp.MustCompile(`^[^/]+:\d+/`)

// looksLikeAddress reports whether arg, given as a mountpoint, is a server
// address: user@host/volume or a pasted URL, and no existing folder.
func looksLikeAddress(arg string) bool {
	if !strings.Contains(arg, "@") && !strings.Contains(arg, "://") && !hostPortPrefix.MatchString(arg) {
		return false
	}
	if strings.HasPrefix(arg, "/") || strings.HasPrefix(arg, ".") {
		return false
	}
	_, err := os.Lstat(arg)
	return err != nil
}

// loginName is the user name of a basic-auth config, or "".
func loginName(cfg *config.Config) string {
	if auth, ok := cfg.Auth.(*config.BasicAuthConfig); ok {
		return auth.Username
	}
	return ""
}

// cacheLockedError explains a cache that another mount on this machine uses: a
// second mount of the same volume, or an earlier one that programs still hold.
func cacheLockedError(addr, volume string) error {
	const ownCache = "or give this mount a cache of its own: --set cache.path=<folder>"
	states, _ := listMountStates()
	for _, st := range states {
		if st.Server != addr || st.Volume != volume || st.Unmounting || !processAlive(st.PID) {
			continue
		}
		return fmt.Errorf("%q is already mounted at %s (process %d); use that folder, %s", volume, st.Mountpoint, st.PID, ownCache)
	}
	return fmt.Errorf("another gmountie process still uses the cache of %q, most likely an earlier mount in which "+
		"programs have files or a shell open; close them and try again, %s", volume, ownCache)
}

// mountpointStat stats the mountpoint; a var so tests can substitute it.
var mountpointStat = os.Stat

// checkMountpoint verifies the mountpoint is an existing directory. A dead
// gMountie mount there (its process exited: the path answers "transport
// endpoint is not connected") is unmounted so the new mount can proceed —
// systemd's Restart=on-failure would otherwise fail on it forever (#273). A
// dead mount of any other filesystem is left alone with a hint.
func checkMountpoint(p string) error {
	fi, err := mountpointStat(p)
	if errors.Is(err, syscall.ENOTCONN) {
		if !slices.Contains(kernelGmountieMounts(), filepath.Clean(p)) {
			return fmt.Errorf("mountpoint %s is a dead FUSE mount (unmount it first): %w", p, err)
		}
		log.Log.Sugar().Warnf("mountpoint %s is a dead gMountie mount (its process exited); unmounting it", p)
		if uerr := fuseUnmount(p); uerr != nil && !errors.Is(uerr, errNotMounted) {
			return fmt.Errorf("mountpoint %s is a dead gMountie mount and unmounting it failed (try: gmountie unmount %s): %w", p, p, uerr)
		}
		fi, err = mountpointStat(p)
	}
	switch {
	case os.IsNotExist(err):
		return fmt.Errorf("mountpoint %s does not exist (create it first: mkdir -p %s)", p, p)
	case err != nil:
		return fmt.Errorf("mountpoint %s: %w", p, err)
	case !fi.IsDir():
		return fmt.Errorf("mountpoint %s is not a directory", p)
	}
	return nil
}

// expandHome replaces a leading ~/ of a path from a config file, where no shell
// does it.
func expandHome(p string) string {
	rest, ok := strings.CutPrefix(p, "~/")
	if !ok {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return p
	}
	return filepath.Join(home, rest)
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// runMount dials the server (following a VolumeService.Resolve referral when
// the volume lives elsewhere), mounts the volume, records the mount state and
// blocks until a signal arrives or the FUSE filesystem is detached
// out-of-band.
// mountGCPercent keeps a mount's memory near the size of its cache. Go's default
// of 100 lets garbage grow as large as everything in use, so the cache would
// cost twice its limit.
const mountGCPercent = 50

func runMount(t *mountTarget) error {
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(mountGCPercent)
	}
	startPprofIfEnabled()
	startClientMetricsIfEnabled()

	// Fail fast (before minting a client cert / opening the cache) if this
	// machine already has a live gMountie mount at this path — re-mounting the
	// same path otherwise surfaces as an opaque local cache-lock error.
	if st, ok, err := findMountState(t.mountpoint); err == nil && ok && !st.Unmounting && processAlive(st.PID) {
		return fmt.Errorf("%s is already mounted (volume %q, pid %d); unmount it first", t.mountpoint, st.Volume, st.PID)
	}

	// Create client. When t.volume is empty it auto-resolves the sole volume
	// and returns its name, which the mounter/state/logs below then use.
	c, volume, err := grpc.NewClientForVolume(t.cfg, t.volume)
	if err != nil {
		return remediate(err, t.addr, t.volume, loginName(t.cfg))
	}

	defer func(c grpc.Client) {
		err := c.Close()
		if err != nil {
			log.Log.Error("failed to close the client", zap.Error(err))
		}
	}(c)

	// Create mounter
	mounter := mount.NewSingleVolumeMounter(c, t.cfg.FUSE, *t.cfg.Cache, *t.cfg.WAL, t.rawIDs)
	defer func(mounter mount.SingleVolumeMounter) {
		err := mounter.Close()
		if err != nil {
			log.Log.Error("failed to close the mounter", zap.Error(err))
		}
	}(mounter)

	// Mount volume
	if err := mounter.Mount(volume, t.mountpoint); err != nil {
		if errors.Is(err, persist.ErrCacheLocked) {
			return cacheLockedError(t.addr, volume)
		}
		return remediate(err, t.addr, volume, loginName(t.cfg))
	}

	log.Log.Sugar().Infof("Mounted volume %s at %s", volume, t.mountpoint)

	// Record this mount so `gmountie status` can list it and `gmountie
	// unmount` can stop it; clear the record on exit. Best-effort — a
	// state-file failure must not bring down a working mount.
	baseState := mountState{
		Mountpoint: t.mountpoint,
		Server:     t.addr,
		Volume:     volume,
		PID:        os.Getpid(),
		StartedAt:  time.Now(),
		Healthy:    c.SessionLive(),
		Cache:      t.cfg.Cache != nil && t.cfg.Cache.Enabled,
		LogPath:    os.Getenv(daemonLogEnv),
		Version:    pkg.GetBuildInfo().Version,
	}
	versionCtx, cancel := context.WithTimeout(context.Background(), c.MetaTimeout())
	if reply, err := c.Version().Get(versionCtx, &proto.VersionRequest{}); err == nil {
		baseState.ServerVersion = reply.GetVersion()
	}
	cancel()
	if err := writeMountState(baseState); err != nil {
		log.Log.Warn("could not record mount state", zap.Error(err))
	}
	defer func() {
		if ownsMountState(t.mountpoint, baseState.PID) {
			_ = removeMountState(t.mountpoint)
		}
	}()

	// Heartbeat the session-health flag into the record so `gmountie status`
	// (a separate process) can tell a working mount from a zombie whose
	// session is locked out. Stopped explicitly below — before the deferred
	// removeMountState — so a final tick can't resurrect the record.
	stopHeartbeat := make(chan struct{})
	heartbeatDone := make(chan struct{})
	var unmounting atomic.Bool
	go func() {
		defer close(heartbeatDone)
		runMountHeartbeat(baseState, func() (bool, string) { return c.SessionLive(), sessionProblem(c.SessionProblem()) }, func() *walSummary { return walSummaryOf(mounter, volume) }, unmounting.Load, stopHeartbeat)
	}()

	// Release a waiting --daemon parent now that the mount is up (no-op
	// unless this process is the detached child).
	signalDaemonReady()

	log.Log.Sugar().Info("Press Ctrl+C to unmount")

	// Wait until either the user signals us (Ctrl-C / SIGTERM) or the FUSE
	// filesystem is detached out-of-band (e.g. someone runs `fusermount -u`
	// directly). Without the latter, an external unmount would leave this
	// process blocked on the signal wait forever — see mounter.Wait.
	served := make(chan struct{})
	go func() {
		mounter.Wait(volume)
		close(served)
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	if !signal.Ignored(syscall.SIGHUP) { // ignored: started with nohup
		// The terminal was closed: unmount, rather than die and leave a dead mount.
		signal.Notify(sig, syscall.SIGHUP)
	}
	if waitForUnmount(sig, served) {
		log.Log.Sugar().Infof("Volume %s was unmounted; exiting", volume)
	}

	// The record stays until the last cached write is on its way out, because
	// `gmountie unmount` waits for it. It keeps the state of the write cache that
	// it had last, so the final flush is seen to the end.
	unmounting.Store(true)
	if err := mounter.Close(); err != nil {
		log.Log.Error("failed to close the mounter", zap.Error(err))
	}

	// Stop the heartbeat before the deferred removeMountState runs, so a final
	// tick can't write the record back after it's deleted (status would then
	// show a mount that's already torn down).
	close(stopHeartbeat)
	<-heartbeatDone

	return nil
}

// sessionProblem is the short reason `gmountie status` shows for a mount whose
// session is down.
func sessionProblem(err error) string {
	switch status.Code(err) {
	case codes.OK:
		return ""
	case codes.Unauthenticated, codes.PermissionDenied:
		return "login refused"
	case codes.Unavailable, codes.DeadlineExceeded:
		// grpc-go reports a failed TLS handshake as Unavailable.
		switch cause := rootCause(err); {
		case strings.Contains(cause, "fingerprint changed"):
			return "server certificate changed, see the log"
		case refusesClientCert(cause):
			return "client certificate refused (expired?), see the log"
		case isTLSFailure(cause):
			return "server certificate not accepted, see the log"
		}
		return "server unreachable"
	default:
		return "reconnecting"
	}
}

// walSummaryOf reads the volume's write-cache state (nil when off).
func walSummaryOf(m mount.SingleVolumeMounter, volume string) *walSummary {
	st, ok := m.WALStats(volume)
	if !ok {
		return nil
	}
	return &walSummary{
		PendingOps: st.PendingOps, PendingBytes: st.PendingBytes, PendingSince: st.PendingSince,
		FlushFailures: st.FlushFailures, Quarantined: st.Quarantined, QuarantinedBefore: st.QuarantinedBefore,
		Off: st.Off, Dir: st.Dir,
	}
}

// runMountHeartbeat refreshes the mount record's Healthy/HeartbeatAt every
// mountHeartbeatInterval until stop is closed. health is the daemon's
// session-liveness probe (grpc.Client.SessionLive) plus why it is down. Best-effort: a failed
// write is logged and retried on the next tick — a heartbeat hiccup must never
// affect the running mount. An immediate first beat means status reflects
// health without waiting a full interval, and so does one when cached writes start
// or stop waiting, or unmounting turns true.
func runMountHeartbeat(base mountState, health func() (bool, string), wal func() *walSummary, unmounting func() bool, stop <-chan struct{}) {
	ticker := time.NewTicker(mountHeartbeatInterval)
	defer ticker.Stop()
	poll := time.NewTicker(mountStatePoll)
	defer poll.Stop()
	last := base
	beat := func() {
		rec := base
		rec.Unmounting = unmounting()
		if rec.Unmounting && !ownsMountState(rec.Mountpoint, rec.PID) {
			return // mounted again, by another process
		}
		rec.Healthy, rec.Problem = health()
		if wal != nil {
			if rec.WAL = wal(); rec.WAL == nil {
				rec.WAL = last.WAL // closed
			}
		}
		rec.HeartbeatAt = time.Now()
		last = rec
		if err := writeMountState(rec); err != nil {
			log.Log.Warn("mount heartbeat write failed", zap.Error(err))
		}
	}
	stale := func() bool {
		if unmounting() != last.Unmounting {
			return true
		}
		if wal == nil || last.WAL == nil {
			return false
		}
		now := wal()
		// While `gmountie unmount` waits, every change is of interest.
		return now != nil && (waiting(now) != waiting(last.WAL) || (last.Unmounting && now.PendingOps != last.WAL.PendingOps))
	}
	beat()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			beat()
		case <-poll.C:
			if stale() {
				beat()
			}
		}
	}
}

// waiting reports whether cached writes wait for the server.
func waiting(w *walSummary) bool { return w != nil && w.PendingOps > 0 }

// newMountCmd constructs the mount command with its own flag state.
func newMountCmd() *cobra.Command {
	f := &mountFlags{}
	cmd := &cobra.Command{
		Use:   "mount [user@host[:port]/volume] mountpoint",
		Short: "Mount a gMountie volume",
		Long: "Mount a gMountie volume at the given mountpoint.\n\n" +
			"Shorthand:  gmountie mount admin@host:9449/shared /mnt/shared\n" +
			"Or flags:   gmountie mount /mnt/shared -s host:9449 -n shared -u admin\n\n" +
			"The password is taken from --password, then $GMOUNTIE_AUTH_PASSWORD,\n" +
			"then the config file, then an interactive prompt. Use --daemon to\n" +
			"mount in the background.",
		Args: cobra.MaximumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			// In the detached child, recover the password the parent handed over
			// the password pipe (fd 4) before auth is resolved — the child has no
			// TTY to prompt, and the secret was deliberately kept out of its
			// environment (CQ-L2). No-op unless this is the daemon child.
			applyDaemonPassword()

			// Before asking for a password that could not be used.
			if err := checkFUSE(); err != nil {
				return err
			}

			t, err := buildMountConfig(cmd, args, f)
			if err != nil {
				return err
			}

			// Background mode: hand off to a detached child, passing the resolved
			// password over the password pipe (NOT the environment, which would
			// linger in the child's /proc/<pid>/environ for the mount lifetime).
			if f.daemon {
				if err := daemonize(execDaemonizer{}, os.Args, t.password, t.mountpoint); err != nil {
					return err
				}
				// The child's own warning is in its log, where nobody looks.
				if st, ok, err := findMountState(t.mountpoint); err == nil && ok && st.versionNote() != "" {
					_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", st.versionNote())
				}
				return nil
			}

			// In the detached child, a mount failure before the mount is up
			// returns here without ever signalling the parent. Report the real
			// reason up the ready pipe so the parent prints it instead of a
			// generic timeout (no-op unless this is the daemon child). On
			// success runMount blocks until teardown, so err is nil here.
			err = runMount(t)
			if err != nil {
				signalDaemonError(err)
			}
			return err
		},
	}

	addProfileFlag(cmd)
	addSetFlag(cmd)
	cmd.PersistentFlags().StringVarP(&f.serverAddr, "server", "s", "127.0.0.1:9449", "server address")
	cmd.PersistentFlags().StringVarP(&f.volumeName, "volume", "n", "", "volume name")
	addAuthFlags(cmd, &f.auth)
	addCredentialsFlag(cmd)
	addRpcTimeoutFlags(cmd, &f.rpc)
	cmd.PersistentFlags().BoolVar(&f.rawIDs, "raw-ids", false, "expose server-side uids/gids unchanged (for backups/admin tooling)")
	cmd.PersistentFlags().BoolVar(&f.daemon, "daemon", false, "mount in the background (detach after the mount is ready)")
	return cmd
}

// waitForUnmount blocks until either an OS signal arrives or the served channel
// is closed (the FUSE server exited, e.g. an external unmount). It returns true
// when the wait ended because the filesystem went away rather than a signal.
func waitForUnmount(sig <-chan os.Signal, served <-chan struct{}) (external bool) {
	select {
	case <-sig:
		return false
	case <-served:
		return true
	}
}

func init() {
	rootCmd.AddCommand(newMountCmd())
}
