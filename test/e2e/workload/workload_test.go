// Package workload measures real-world workloads (tar extract, git, rm -rf)
// through a FUSE mount over a simulated WAN, with write caching off and on.
//
// Timing on shared CI runners is noisy, so the measures are chosen to be
// stable anywhere:
//   - rpcs: RPCs the client sent (unary calls + stream opens), including the
//     final flush. Deterministic up to background-timing effects.
//   - app_ms / durable_ms: wall time until the workload returned, and until
//     the volume was unmounted (everything flushed to the server). Every RPC
//     and stream open pays an injected RTT (client interceptor, no netem or
//     root needed), so the times are dominated by round trips x RTT rather
//     than by the runner's CPU.
//
// Gated behind GMOUNTIE_WORKLOAD=1. With GMOUNTIE_WORKLOAD_OUT set, the
// results are written there as Bencher Metric Format JSON.
package workload

import (
	"archive/tar"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
)

// rtt is the simulated round-trip time paid by every RPC and stream open.
var rtt = envDuration("GMOUNTIE_WORKLOAD_RTT", 20*time.Millisecond)

func envDuration(key string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(key)); err == nil {
		return d
	}
	return def
}

type WorkloadSuite struct {
	suite.Suite
	fixtures string // tarball + git source repo, built once
	results  map[string]map[string]float64
}

func TestWorkloadSuite(t *testing.T) {
	if os.Getenv("GMOUNTIE_WORKLOAD") == "" {
		t.Skip("set GMOUNTIE_WORKLOAD=1 to run the workload measurements")
	}
	suite.Run(t, new(WorkloadSuite))
}

func (s *WorkloadSuite) SetupSuite() {
	s.fixtures = s.T().TempDir()
	s.results = map[string]map[string]float64{}
	s.buildTarball()
	s.buildGitRepo()
}

// TearDownSuite prints the results and writes the BMF report.
func (s *WorkloadSuite) TearDownSuite() {
	names := make([]string, 0, len(s.results))
	for n := range s.results {
		names = append(names, n)
	}
	sort.Strings(names)
	s.T().Logf("%-28s %8s %10s %12s", "workload", "rpcs", "app_ms", "durable_ms")
	for _, n := range names {
		m := s.results[n]
		s.T().Logf("%-28s %8.0f %10.0f %12.0f", n, m["rpcs"], m["app_ms"], m["durable_ms"])
	}
	out := os.Getenv("GMOUNTIE_WORKLOAD_OUT")
	if out == "" {
		return
	}
	bmf := map[string]map[string]map[string]float64{}
	for n, m := range s.results {
		bmf[n] = map[string]map[string]float64{}
		for measure, v := range m {
			bmf[n][measure] = map[string]float64{"value": v}
		}
	}
	data, err := json.MarshalIndent(bmf, "", "  ")
	s.Require().NoError(err)
	s.Require().NoError(os.WriteFile(out, data, 0o644))
}

// --- fixtures ---

const (
	tarDirs     = 20
	tarFiles    = 300 // across tarDirs
	tarFileSize = 4 << 10
	gitFiles    = 120
	gitCommits  = 5
)

// buildTarball writes a deterministic source tree as a tarball: small files
// across a few directories, the shape of a source checkout or node_modules.
func (s *WorkloadSuite) buildTarball() {
	f, err := os.Create(filepath.Join(s.fixtures, "tree.tar"))
	s.Require().NoError(err)
	defer f.Close()
	tw := tar.NewWriter(f)
	mtime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for d := 0; d < tarDirs; d++ {
		s.Require().NoError(tw.WriteHeader(&tar.Header{
			Typeflag: tar.TypeDir, Name: fmt.Sprintf("tree/d%02d/", d), Mode: 0o755, ModTime: mtime,
		}))
	}
	body := []byte(strings.Repeat("gmountie workload data\n", tarFileSize/23+1))[:tarFileSize]
	for i := 0; i < tarFiles; i++ {
		s.Require().NoError(tw.WriteHeader(&tar.Header{
			Typeflag: tar.TypeReg, Name: fmt.Sprintf("tree/d%02d/f%03d.txt", i%tarDirs, i),
			Mode: 0o644, Size: int64(len(body)), ModTime: mtime,
		}))
		_, err := tw.Write(body)
		s.Require().NoError(err)
	}
	s.Require().NoError(tw.Close())
}

// buildGitRepo creates a small local repository to clone from.
func (s *WorkloadSuite) buildGitRepo() {
	if _, err := exec.LookPath("git"); err != nil {
		return
	}
	repo := filepath.Join(s.fixtures, "repo")
	for i := 0; i < gitFiles; i++ {
		p := filepath.Join(repo, "pkg", "m"+strconv.Itoa(i%8), "f"+strconv.Itoa(i)+".go")
		s.Require().NoError(os.MkdirAll(filepath.Dir(p), 0o755))
		s.Require().NoError(os.WriteFile(p, []byte(strings.Repeat("package m // "+strconv.Itoa(i)+"\n", 40)), 0o644))
	}
	s.git(repo, "init", "-q", "-b", "main")
	s.git(repo, "add", "-A")
	s.git(repo, "commit", "-qm", "init")
}

func (s *WorkloadSuite) git(dir string, args ...string) {
	s.T().Helper()
	cmd := utils.CommandIn(context.Background(), dir, "git", append([]string{
		"-c", "user.name=t", "-c", "user.email=t@t", "-c", "gc.auto=0", "-c", "init.defaultBranch=main",
	}, args...)...)
	cmd.Env = append(os.Environ(), "HOME="+s.fixtures, "GIT_CONFIG_NOSYSTEM=1")
	out, err := cmd.CombinedOutput()
	s.Require().NoError(err, "git %s: %s", strings.Join(args, " "), out)
}

func (s *WorkloadSuite) run(name string, args ...string) {
	s.T().Helper()
	out, err := exec.Command(name, args...).CombinedOutput()
	s.Require().NoError(err, "%s %s: %s", name, strings.Join(args, " "), out)
}

// --- the measured environment ---

// counter counts client RPCs; every call and stream open first sleeps rtt.
type counter struct {
	mu sync.Mutex
	n  int64
}

func (c *counter) hit() {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
	time.Sleep(rtt)
}

func (c *counter) get() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func (c *counter) reset() {
	c.mu.Lock()
	c.n = 0
	c.mu.Unlock()
}

type env struct {
	ctx   *utils.AppTestingContext
	vol   *utils.TestVolume
	mount string
	rpc   *counter
}

// newEnv mounts a fresh volume behind the simulated WAN. With wal, the
// server grants exclusive write delegations and the client caches writes;
// the env waits until a write is actually deferred (delegation is granted
// lazily) so the measurement sees write caching in its steady state.
func (s *WorkloadSuite) newEnv(wal bool) *env {
	rpc := &counter{}
	// No time-based expiry: which entries outlive a TTL depends on the speed
	// of the runner, and the RPC count is compared between runs.
	cache, err := clientconfig.NewCacheConfig(nil)
	s.Require().NoError(err)
	cache.Path = s.T().TempDir()
	cache.AttrTTL, cache.DirTTL, cache.NegativeTTL = 0, 0, 0
	opts := []utils.TestOptions{
		utils.WithCache(*cache),
		utils.WithBasicAuth("test", "test"),
		utils.WithRandomTestVolume(false),
		utils.WithClientUnaryInterceptors(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, o ...grpc.CallOption) error {
			rpc.hit()
			return invoker(ctx, method, req, reply, cc, o...)
		}),
		utils.WithClientStreamInterceptors(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, o ...grpc.CallOption) (grpc.ClientStream, error) {
			if !strings.HasSuffix(method, "/Subscribe") && !strings.HasSuffix(method, "/Keepalive") && !strings.HasSuffix(method, "/Recall") {
				rpc.hit() // long-lived background streams are not workload round trips
			}
			return streamer(ctx, desc, cc, method, o...)
		}),
	}
	if wal {
		opts = append(opts, utils.WithClientWAL(), utils.WithDelegationPolicy(serverconfig.DelegationPolicyExclusive))
	}
	ctx, err := utils.NewAppTestingContext(opts...)
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	s.T().Cleanup(func() { _ = ctx.Close() })
	vol := ctx.GetVolumes()[0]
	s.Require().NoError(ctx.MountVolumeErr(vol))
	e := &env{ctx: ctx, vol: vol, mount: vol.GetMountPath(), rpc: rpc}
	if wal {
		s.Require().Eventually(func() bool {
			d := filepath.Join(e.mount, "warm"+strconv.FormatInt(time.Now().UnixNano(), 36))
			s.Require().NoError(os.Mkdir(d, 0o755))
			fi, err := os.Stat(d)
			s.Require().NoError(err)
			return fi.Sys().(*syscall.Stat_t).Ino >= backend.SyntheticInoBase
		}, 10*time.Second, 50*time.Millisecond, "write caching never deferred a mkdir")
	}
	return e
}

// measure runs work against a fresh env (after prepare, unmeasured) and
// records rpcs, app_ms and durable_ms under name.
func (s *WorkloadSuite) measure(name string, wal bool, prepare, work func(e *env)) {
	e := s.newEnv(wal)
	if prepare != nil {
		prepare(e)
		// fsync flushes the whole write-caching log, so the measured work
		// starts with nothing pending.
		f, err := os.Create(filepath.Join(e.mount, ".prepared"))
		s.Require().NoError(err)
		s.Require().NoError(f.Sync())
		s.Require().NoError(f.Close())
	}
	e.rpc.reset()
	start := time.Now()
	work(e)
	app := time.Since(start)
	s.Require().NoError(e.ctx.UnmountVolume(e.vol))
	durable := time.Since(start)
	mode := "wal-off"
	if wal {
		mode = "wal-on"
	}
	key := "workload/" + name + "/" + mode
	s.results[key] = map[string]float64{
		"rpcs":       float64(e.rpc.get()),
		"app_ms":     float64(app.Milliseconds()),
		"durable_ms": float64(durable.Milliseconds()),
	}
}

// --- workloads ---

func (s *WorkloadSuite) TestTarExtract() {
	for _, wal := range []bool{false, true} {
		s.measure("tar-extract", wal, nil, func(e *env) {
			s.run("tar", "-xf", filepath.Join(s.fixtures, "tree.tar"), "-C", e.mount)
		})
	}
}

func (s *WorkloadSuite) TestRmTree() {
	for _, wal := range []bool{false, true} {
		s.measure("rm-tree", wal, func(e *env) {
			s.run("tar", "-xf", filepath.Join(s.fixtures, "tree.tar"), "-C", e.mount)
		}, func(e *env) {
			s.run("rm", "-rf", filepath.Join(e.mount, "tree"))
		})
	}
}

func (s *WorkloadSuite) TestGitCloneCommit() {
	if _, err := exec.LookPath("git"); err != nil {
		s.T().Skip("git not installed")
	}
	for _, wal := range []bool{false, true} {
		s.measure("git-clone-commit", wal, nil, func(e *env) {
			repo := filepath.Join(e.mount, "repo")
			s.git(e.mount, "clone", "-q", filepath.Join(s.fixtures, "repo"), repo)
			for i := 0; i < gitCommits; i++ {
				s.Require().NoError(os.WriteFile(filepath.Join(repo, "README.md"), []byte(strings.Repeat("edit\n", i+1)), 0o644))
				s.git(repo, "add", "-A")
				s.git(repo, "commit", "-qm", "c"+strconv.Itoa(i))
			}
		})
	}
}
