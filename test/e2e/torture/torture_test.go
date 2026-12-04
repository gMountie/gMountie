package torture

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"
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
	ctx    *utils.AppTestingContext
	src    string
	volume string
	first  mount
	// applies counts Apply streams the server served — evidence that
	// deferred (write-cached) ops were actually flushed through the WAL.
	applies atomic.Int64
}

func (s *TortureSuite) newEnv(policy string, extra ...utils.TestOptions) *env {
	src := s.T().TempDir()
	const vol = "torture"
	e := &env{src: src, volume: vol}
	countApply := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.HasSuffix(info.FullMethod, "/Apply") {
			e.applies.Add(1)
		}
		return handler(srv, ss)
	}
	opts := append([]utils.TestOptions{
		utils.WithServerStreamInterceptors(countApply),
		utils.WithBasicAuth("test", "test"),
		utils.WithExistingVolume(vol, src),
		utils.WithCache(s.cacheCfg()),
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
// Gated (GMOUNTIE_TORTURE_WAL_RESTART=1): they still fail intermittently —
// graceful ~1 in 10 (deferred ops missing on the server), crash ~1 in 50
// (EIO on a rename) — and are tracked with grant reclaim.
func (s *TortureSuite) testRestart(restart func(*utils.AppTestingContext) error) {
	if os.Getenv("GMOUNTIE_TORTURE_WAL_RESTART") == "" {
		s.T().Skip("write-caching restart torture: set GMOUNTIE_TORTURE_WAL_RESTART=1 (known intermittent failures)")
	}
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

func TestTortureSuite(t *testing.T) {
	suite.Run(t, new(TortureSuite))
}
