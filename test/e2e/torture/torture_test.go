package torture

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"
	clientmount "go.gmountie.dev/gmountie/pkg/client/mount"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
)

// Profiles: the default (CI) profile runs a few hundred ops per scenario;
// GMOUNTIE_TORTURE_OPS scales it for long soak runs. GMOUNTIE_TORTURE_SEED
// replays a failing run exactly (every failure prints its seed).
func opsBudget(base int) int {
	if v, err := strconv.Atoi(os.Getenv("GMOUNTIE_TORTURE_OPS")); err == nil && v > 0 {
		return v
	}
	return base
}

func seed() uint64 {
	if v, err := strconv.ParseUint(os.Getenv("GMOUNTIE_TORTURE_SEED"), 10, 64); err == nil {
		return v
	}
	return uint64(time.Now().UnixNano())
}

// mount is one client view of the volume.
type mount struct {
	name string
	root string
}

// TortureSuite runs the scenarios. Each test builds its own server.
type TortureSuite struct {
	suite.Suite
}

func (s *TortureSuite) cacheCfg() clientconfig.CacheConfig {
	return clientconfig.CacheConfig{
		Enabled:          true,
		SubscribeEnabled: true,
		Path:             s.T().TempDir(),
		MemoryMaxBytes:   64 << 20,
		DiskMaxBytes:     1 << 30,
		ChunkSizeBytes:   1 << 20,
		AttrTTL:          time.Hour, // only push invalidation / revalidation may refresh
		DirTTL:           time.Hour,
		NegativeTTL:      time.Hour,
	}
}

// env is one scenario's server + first mount.
type env struct {
	ctx       *utils.AppTestingContext
	cachePath string // the first mount's cache root
	src       string
	volume    string
	first     mount
	// applies counts Apply streams the server accepted — evidence that
	// deferred (write-cached) ops were actually flushed through the WAL.
	applies atomic.Int64
}

// cacheRoot is where the first mount keeps its cache and write log.
func (e *env) cacheRoot() string {
	return clientmount.CacheRoot(e.cachePath, e.ctx.GetClient().GetEndpoint(), e.volume)
}

func (s *TortureSuite) newEnv(policy string, extra ...utils.TestOptions) *env {
	return s.newEnvVolume(policy, false, extra...)
}

// newEnvVolume: squash maps the volume to the test process's own uid/gid,
// which turns on default_permissions in the client — the kernel then checks
// the ownership the client renders (the write cache's deferred creates too).
func (s *TortureSuite) newEnvVolume(policy string, squash bool, extra ...utils.TestOptions) *env {
	src := s.T().TempDir()
	const vol = "torture"
	cache := s.cacheCfg()
	e := &env{src: src, volume: vol, cachePath: cache.Path}
	countApply := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		err := handler(srv, ss)
		if err == nil && strings.HasSuffix(info.FullMethod, "/Apply") {
			e.applies.Add(1) // only streams the server accepted (not e.g. stale-session refusals)
		}
		return err
	}
	opts := append([]utils.TestOptions{
		utils.WithServerStreamInterceptors(countApply),
		utils.WithBasicAuth("test", "test"),
		volumeOpt(vol, src, squash),
		utils.WithCache(cache),
		utils.WithClientWAL(),
		utils.WithDelegationPolicy(policy),
		utils.WithSessionGracePeriod(10 * time.Second),
		utils.WithHeartbeatInterval(500 * time.Millisecond),
	}, extra...)
	ctx, err := utils.NewAppTestingContext(opts...)
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	s.T().Cleanup(func() { _ = ctx.Close() })
	v := ctx.GetVolumes()[0]
	s.Require().NoError(ctx.MountVolumeErr(v))
	e.ctx = ctx
	e.first = mount{name: "A", root: v.GetMountPath()}
	return e
}

// addMount mounts a second, independent client (own session, cache and WAL).
func (s *TortureSuite) addMount(e *env, name string) (mount, func()) {
	cache := s.cacheCfg()
	sib, err := e.ctx.NewSiblingClient(&cache)
	s.Require().NoError(err)
	v, err := utils.NewTestVolumeWithExistingSrc(e.volume, e.src)
	s.Require().NoError(err)
	s.Require().NoError(sib.SingleVolumeMounter.Mount(e.volume, v.GetMountPath()))
	var once sync.Once
	unmount := func() {
		once.Do(func() {
			_ = sib.SingleVolumeMounter.Unmount(e.volume)
			_ = sib.Close()
		})
	}
	// Registered after the server's cleanup, so it runs FIRST (LIFO): a failed
	// scenario must not leave this mount attached while the server stops.
	s.T().Cleanup(unmount)
	return mount{name: name, root: v.GetMountPath()}, unmount
}

// runner drives one scenario's op stream.
type runner struct {
	s         *TortureSuite
	seed      uint64
	r         *rand.Rand
	m         *model
	log       []string
	mounts    []mount
	coherence bool // check other mounts converge after every op
}

func (s *TortureSuite) newRunner(mounts []mount, coherence bool) *runner {
	sd := seed()
	s.T().Logf("torture seed=%d (replay with GMOUNTIE_TORTURE_SEED=%d)", sd, sd)
	return &runner{s: s, seed: sd, r: rand.New(rand.NewPCG(sd, sd^0x9e3779b97f4a7c15)), m: newModel(), mounts: mounts, coherence: coherence}
}

func (rn *runner) fail(format string, a ...any) {
	tail := rn.log
	if len(tail) > 25 {
		tail = tail[len(tail)-25:]
	}
	rn.s.T().Fatalf("seed=%d: %s\nlast ops:\n  %s", rn.seed, fmt.Sprintf(format, a...), strings.Join(tail, "\n  "))
}

// step generates and runs one op on a randomly chosen mount.
func (rn *runner) step(i int) {
	o := gen(rn.r, rn.m)
	mt := rn.mounts[rn.r.IntN(len(rn.mounts))]
	rn.log = append(rn.log, fmt.Sprintf("#%d %s: %s", i, mt.name, o))
	if err := exec(mt.root, o); err != nil {
		if refusedLink(o, err) {
			rn.log[len(rn.log)-1] += " (EXDEV: refused, nothing changed)"
			return
		}
		rn.fail("op failed on %s: %s: %v\n%s", mt.name, o, err, ancestry(mt.root, o.touched()))
	}
	rn.m.apply(o)
	if !rn.coherence {
		return
	}
	want := rn.m.subset(o.touched())
	for _, other := range rn.mounts {
		if other.name == mt.name {
			continue
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			got := observe(other.root, o.touched())
			d := diff(want, got, 5)
			if d == "" {
				break
			}
			if time.Now().After(deadline) {
				rn.fail("mount %s did not converge after %s on %s:\n%s\n%s", other.name, o, mt.name, d, ancestry(other.root, o.touched()))
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// verifyMounts compares every mount's full view with the model.
func (rn *runner) verifyMounts(when string) {
	for _, mt := range rn.mounts {
		got, err := snapshot(mt.root)
		if err != nil {
			rn.fail("%s: walk %s: %v", when, mt.name, err)
		}
		if d := diff(rn.m, got, 10); d != "" {
			rn.fail("%s: mount %s diverges from the model:\n%s", when, mt.name, d)
		}
	}
}

// verifyServer compares the server's on-disk tree with the model (call after
// every client unmounted, so all deferred writes were flushed).
func (rn *runner) verifyServer(src string) {
	got, err := snapshot(src)
	if err != nil {
		rn.fail("walk server tree: %v", err)
	}
	if d := diff(rn.m, got, 10); d != "" {
		rn.fail("server disk diverges from the model:\n%s", d)
	}
}

// --- scenarios ---------------------------------------------------------------
//
// Cache-only scenarios (server.delegation.policy=off: every write goes
// straight to the server) gate the default-on client cache's coherence and
// durability; the write-caching scenarios (policy=exclusive, client WAL) are
// the release gate for wal.enabled.

// singleWriter runs one client's op stream, checks its view periodically and
// the server disk after unmount (which flushes anything deferred).
func (s *TortureSuite) singleWriter(policy string) *env {
	e := s.newEnv(policy)
	rn := s.newRunner([]mount{e.first}, false)
	n := opsBudget(400)
	for i := 0; i < n; i++ {
		rn.step(i)
		if i%50 == 49 {
			rn.verifyMounts(fmt.Sprintf("after op %d", i))
		}
	}
	rn.verifyMounts("end")
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	rn.verifyServer(e.src)
	return e
}

func volumeOpt(vol, src string, squash bool) utils.TestOptions {
	if squash {
		return utils.WithExistingSquashVolume(vol, src, uint32(os.Getuid()), uint32(os.Getgid()))
	}
	return utils.WithExistingVolume(vol, src)
}

// TestSingleWriterWALSquash: the single-writer WAL scenario on a squash-mapped
// volume (default_permissions on), so deferred creates must render with an
// owner the kernel lets the user write under (found dogfooding: tar x failed
// EACCES inside deferred directories).
func (s *TortureSuite) TestSingleWriterWALSquash() {
	e := s.newEnvVolume(serverconfig.DelegationPolicyExclusive, true)
	rn := s.newRunner([]mount{e.first}, false)
	n := opsBudget(300)
	for i := 0; i < n; i++ {
		rn.step(i)
		if i%50 == 49 {
			rn.verifyMounts(fmt.Sprintf("after op %d", i))
		}
	}
	rn.verifyMounts("end")
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	rn.verifyServer(e.src)
	s.Positive(e.applies.Load(), "a sole writer under exclusive must defer ops through the WAL")
}

func (s *TortureSuite) TestSingleWriterCache() {
	e := s.singleWriter(serverconfig.DelegationPolicyOff)
	s.Zero(e.applies.Load(), "no write caching without a server policy")
}

// testTwoClients runs interleaved ops from two clients and requires the
// non-acting client to converge on every touched path after every op.
func (s *TortureSuite) testTwoClients(policy string) {
	e := s.newEnv(policy)
	b, unmountB := s.addMount(e, "B")
	rn := s.newRunner([]mount{e.first, b}, true)
	n := opsBudget(150)
	for i := 0; i < n; i++ {
		rn.step(i)
	}
	rn.verifyMounts("end")
	unmountB()
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	rn.verifyServer(e.src)
}

func (s *TortureSuite) TestTwoClientsCache() { s.testTwoClients(serverconfig.DelegationPolicyOff) }

func (s *TortureSuite) TestSingleWriterWAL() {
	e := s.singleWriter(serverconfig.DelegationPolicyExclusive)
	s.Positive(e.applies.Load(), "a sole writer under exclusive must defer ops through the WAL")
}

func (s *TortureSuite) TestTwoClientsWAL() {
	s.testTwoClients(serverconfig.DelegationPolicyExclusive)
}

// testRestart runs a single WAL writer through server restarts mid-stream.
func (s *TortureSuite) testRestart(restart func(*utils.AppTestingContext) error) {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive, utils.WithTCPTransport())
	rn := s.newRunner([]mount{e.first}, false)
	n := opsBudget(300)
	for i := 0; i < n; i++ {
		rn.step(i)
		if i == n/3 || i == 2*n/3 {
			rn.log = append(rn.log, "--- server restart ---")
			s.Require().NoError(restart(e.ctx))
		}
	}
	rn.verifyMounts("end")
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	rn.verifyServer(e.src)
}

func (s *TortureSuite) TestServerCrashRestartWAL() {
	s.testRestart((*utils.AppTestingContext).RestartServerCrash)
}

func (s *TortureSuite) TestServerGracefulRestartWAL() {
	s.testRestart((*utils.AppTestingContext).RestartServerGraceful)
}

// restartHolderSetup: A (via the proxy) is alone on the volume and holds the
// grant with a deferred write to the returned file; then A is cut off and the
// server crash-restarts. Returns the file name.
func (s *TortureSuite) restartHolderSetup(e *env) string {
	r := s.Require()
	var name string
	for i := 0; i < 50 && name == ""; i++ {
		n := fmt.Sprintf("f%d", i)
		r.NoError(os.WriteFile(filepath.Join(e.first.root, n), []byte("from A"), 0o644))
		if _, err := os.Stat(filepath.Join(e.src, n)); os.IsNotExist(err) {
			name = n
		}
		time.Sleep(20 * time.Millisecond)
	}
	r.NotEmpty(name, "A never got a grant (no write was deferred)")
	e.ctx.Proxy().Sever()
	r.NoError(e.ctx.RestartServerCrash())
	return name
}

// mountDirect mounts a second client that bypasses the proxy.
func (s *TortureSuite) mountDirect(e *env) (root string, unmount func() error) {
	r := s.Require()
	cache := s.cacheCfg()
	sib, err := e.ctx.NewSiblingClientDirect(&cache)
	r.NoError(err)
	v, err := utils.NewTestVolumeWithExistingSrc(e.volume, e.src)
	r.NoError(err)
	r.NoError(sib.SingleVolumeMounter.Mount(e.volume, v.GetMountPath()))
	return v.GetMountPath(), func() error {
		defer func() { _ = sib.Close() }()
		return sib.SingleVolumeMounter.Unmount(e.volume)
	}
}

// TestRestartContenderNotClobbered: A holds the volume grant with a deferred
// write when the server restarts and stays away past reclaim_wait; B writes
// the same file. A's grant is fenced, so its later replay is rejected (loud
// loss) instead of overwriting B's newer write.
func (s *TortureSuite) TestRestartContenderNotClobbered() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive, utils.WithProxy(),
		utils.WithDelegationReclaimWait(2*time.Second))
	r := s.Require()
	restarted := time.Now()
	name := s.restartHolderSetup(e)

	bRoot, unmountB := s.mountDirect(e)
	r.NoError(os.WriteFile(filepath.Join(bRoot, name), []byte("from B, later"), 0o644))
	s.GreaterOrEqual(time.Since(restarted), 2*time.Second, "B must wait reclaim_wait for the absent holder first")
	r.NoError(unmountB())
	got, err := os.ReadFile(filepath.Join(e.src, name))
	r.NoError(err)
	r.Equal("from B, later", string(got))

	e.ctx.Proxy().Restore()
	// No flush is driven here: A must learn of the fence from the server's
	// answer to its Recall-stream hello, drop the grant and see B's data.
	s.Eventually(func() bool {
		b, err := os.ReadFile(filepath.Join(e.first.root, name))
		return err == nil && string(b) == "from B, later"
	}, 15*time.Second, 200*time.Millisecond, "A must drop its fenced grant on reconnect and see B's write")
	_ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) // reports the discarded ops
	got, err = os.ReadFile(filepath.Join(e.src, name))
	r.NoError(err)
	s.Equal("from B, later", string(got), "A's pre-restart write replayed over B's later one")

	// A's fenced write is not applied — but not thrown away either: it is in
	// A's quarantine, data included, for `gmountie wal status`.
	entries, err := wal.ReadQuarantine(filepath.Join(e.cacheRoot(), wal.QuarantineFile))
	r.NoError(err)
	var kept string
	for _, q := range entries {
		if q.Op.Path == name && q.Reason == "fenced" && q.Op.Kind == wal.OpWrite {
			kept += string(q.Op.Data)
		}
	}
	s.Equal("from A", kept, "A's fenced write must be kept in the quarantine")
}

// TestRestartHolderReclaimsWithinWindow mirrors the above: A comes back
// within reclaim_wait while B waits. A reclaims its grant (same gen), B's
// contention recalls A, A's pending write lands, then B's — nothing lost.
func (s *TortureSuite) TestRestartHolderReclaimsWithinWindow() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive, utils.WithProxy(),
		utils.WithDelegationReclaimWait(time.Minute))
	r := s.Require()
	name := s.restartHolderSetup(e)

	bRoot, unmountB := s.mountDirect(e)
	bDone := make(chan error, 1)
	go func() { bDone <- os.WriteFile(filepath.Join(bRoot, "from-b"), []byte("B"), 0o644) }()
	time.Sleep(500 * time.Millisecond)
	select {
	case err := <-bDone:
		r.FailNow("B did not wait for the dormant holder", "%v", err)
	default:
	}
	e.ctx.Proxy().Restore() // A returns inside the window
	select {
	case err := <-bDone:
		r.NoError(err)
	case <-time.After(15 * time.Second):
		r.FailNow("B still blocked after A reclaimed")
	}
	got, err := os.ReadFile(filepath.Join(e.src, name))
	r.NoError(err, "A's pending write must be flushed by the recall before B proceeds")
	s.Equal("from A", string(got))
	r.NoError(unmountB())
	r.NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	got, err = os.ReadFile(filepath.Join(e.src, "from-b"))
	r.NoError(err)
	s.Equal("B", string(got))
}

// TestRestartHolderReturnsAfterWindowKeepsItsWrites: nobody else touches the
// volume; A comes back only after reclaim_wait. Its first operations (before
// its Recall-stream hello reached the server) must not fence its own grant —
// its deferred write lands.
func (s *TortureSuite) TestRestartHolderReturnsAfterWindowKeepsItsWrites() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive, utils.WithProxy(),
		utils.WithDelegationReclaimWait(time.Second))
	r := s.Require()
	name := s.restartHolderSetup(e)
	time.Sleep(2 * time.Second) // past the window, nobody contends

	e.ctx.Proxy().Restore()
	_, _ = os.Stat(filepath.Join(e.first.root, "never-cached")) // a first read RPC
	r.NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	got, err := os.ReadFile(filepath.Join(e.src, name))
	r.NoError(err, "the returning holder's deferred write must not be fenced")
	s.Equal("from A", string(got))
}

// TestRefusedWriteIsQuarantined (D8): a deferred create whose directory was
// removed on the server meanwhile is refused at flush. It is quarantined —
// kept with its data, listed by `gmountie wal status` — not discarded, and the
// other queued writes still land.
func (s *TortureSuite) TestRefusedWriteIsQuarantined() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	r := s.Require()
	r.NoError(os.Mkdir(filepath.Join(e.src, "p"), 0o755))

	var name string
	for i := 0; i < 50 && name == ""; i++ {
		n := fmt.Sprintf("p/f%d", i)
		r.NoError(os.WriteFile(filepath.Join(e.first.root, n), []byte("precious"), 0o644))
		if _, err := os.Stat(filepath.Join(e.src, n)); os.IsNotExist(err) {
			name = n // deferred
		}
		time.Sleep(20 * time.Millisecond)
	}
	r.NotEmpty(name, "no write was deferred")
	r.NoError(os.Mkdir(filepath.Join(e.first.root, "ok"), 0o755))
	r.NoError(os.RemoveAll(filepath.Join(e.src, "p"))) // behind the client's back

	flush := func() { // fsync a regular file: flushes the whole WAL
		if f, err := os.OpenFile(filepath.Join(e.first.root, "ok", "trigger"), os.O_CREATE|os.O_WRONLY, 0o644); err == nil {
			_ = f.Sync()
			_ = f.Close()
		}
	}
	flush()
	r.Eventually(func() bool {
		_, err := os.Stat(filepath.Join(e.src, "ok"))
		return err == nil
	}, 10*time.Second, 100*time.Millisecond, "the unrelated queued mkdir must still land")

	qfile := filepath.Join(e.cacheRoot(), wal.QuarantineFile)
	r.Eventually(func() bool {
		flush() // keep driving flushes until the refusal is handled
		entries, err := wal.ReadQuarantine(qfile)
		if err != nil {
			return false
		}
		for _, q := range entries {
			if q.Op.Path == name && q.Reason == "refused" {
				return true
			}
		}
		return false
	}, 10*time.Second, 100*time.Millisecond, "the refused write must be quarantined, not discarded")
	entries, err := wal.ReadQuarantine(qfile)
	r.NoError(err)
	var kept []byte
	for _, q := range entries {
		if q.Op.Path == name && q.Op.Kind == wal.OpWrite {
			kept = append(kept, q.Op.Data...)
		}
	}
	s.Equal("precious", string(kept), "the quarantine keeps the write's data")
}

func TestTortureSuite(t *testing.T) {
	suite.Run(t, new(TortureSuite))
}

// runScript runs a fixed op list on a write-caching volume, checking the
// mount after every op and the server disk after unmount. fsyncBefore[i]
// names a file fsynced (flushing the WAL) before op i.
func (s *TortureSuite) runScript(ops []op, fsyncBefore map[int]string) {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	rn := s.newRunner([]mount{e.first}, false)
	for i, o := range ops {
		if p, ok := fsyncBefore[i]; ok {
			f, err := os.OpenFile(filepath.Join(e.first.root, filepath.FromSlash(p)), os.O_RDWR, 0)
			s.Require().NoError(err)
			s.Require().NoError(f.Sync())
			s.Require().NoError(f.Close())
			rn.log = append(rn.log, "fsync "+p)
		}
		rn.log = append(rn.log, o.String())
		if err := exec(e.first.root, o); err != nil {
			if refusedLink(o, err) {
				continue
			}
			rn.fail("op failed: %s: %v", o, err)
		}
		rn.m.apply(o)
		rn.verifyMounts("after " + o.String())
	}
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	rn.verifyServer(e.src)
}

func pattern(n, mul, add int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*mul + add)
	}
	return b
}

// TestScriptedTruncatedBaseRewrite: a write-cached file is materialised on
// the server (fsync), truncated (pending base-delta setattr), then rewritten
// across a cache-chunk boundary through an O_TRUNC open. The direct wire
// writes used to overtake the deferred truncate: the first MiB read back, and
// was stored, as zeros.
func (s *TortureSuite) TestScriptedTruncatedBaseRewrite() {
	s.runScript([]op{
		{kind: opMkdir, p: "e"},
		{kind: opWrite, p: "e/e", data: pattern(7996, 13, 1)},
		{kind: opTruncate, p: "e/e", size: 5938},
		{kind: opWrite, p: "e/e", data: pattern(2059435, 7, 3)},
	}, map[int]string{2: "e/e"})
}

// TestScriptedPunchAfterBufferedWrite: write through an fd, then punch a hole
// through the same fd — on a file the write cache created (no server fd: was
// EBADF) and on a server file (the buffered write must land before the hole).
func (s *TortureSuite) TestScriptedPunchAfterBufferedWrite() {
	s.runScript([]op{
		{kind: opWrite, p: "new", data: pattern(9000, 3, 5)},
		{kind: opPunch, p: "new", data: pattern(3000, 11, 7), off: 1000, size: 1500},
		{kind: opWrite, p: "base", data: pattern(9000, 5, 9)},
		{kind: opPunch, p: "base", data: pattern(6000, 17, 2), off: 2485, size: 1327},
		{kind: opTruncate, p: "base", size: 3403},
	}, map[int]string{3: "base"})
}

// TestScriptedRenameWhileOpen: a file renamed while an fd on it is open (log
// rotation), then written through that fd — the bytes belong to the renamed
// file, never to the old name.
func (s *TortureSuite) TestScriptedRenameWhileOpen() {
	s.runScript([]op{
		{kind: opMkdir, p: "logs"},
		{kind: opWrite, p: "logs/app.log", data: pattern(5000, 7, 1)},
		{kind: opRenameOpen, p: "logs/app.log", dst: "logs/app.log.1", data: pattern(1200, 3, 3)},
		{kind: opWrite, p: "logs/app.log", data: pattern(100, 1, 1)},
		{kind: opRenameOpen, p: "logs/app.log", dst: "rotated", data: pattern(700, 5, 5)},
	}, map[int]string{4: "logs/app.log"})
}

// refusedLink reports a hard link the write cache refused because a name
// involved has pending state (EXDEV, so callers copy or rename instead). It
// changes nothing, so the model stays as it is.
func refusedLink(o op, err error) bool {
	return o.kind == opLink && errors.Is(err, syscall.EXDEV)
}
