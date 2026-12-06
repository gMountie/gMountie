package torture

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"

	"google.golang.org/grpc"
)

// fsyncPathCounter counts FsyncPath RPCs: the server-side "make this path
// durable" call that fsync(2) must produce.
func fsyncPathCounter(n *atomic.Int64) utils.TestOptions {
	return utils.WithClientUnaryInterceptors(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if strings.HasSuffix(method, "/FsyncPath") {
			n.Add(1)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
}

// TestFsyncOfDirectory: fsync(2) on a mounted directory succeeds and reaches
// the server. It used to fail with ENOTSUP (the FUSE node had no Fsync), so
// e.g. Postgres' fsync after a rename errored.
func (s *TortureSuite) TestFsyncOfDirectory() {
	var calls atomic.Int64
	e := s.newEnv(serverconfig.DelegationPolicyOff, fsyncPathCounter(&calls))
	dir := filepath.Join(e.first.root, "d")
	s.Require().NoError(os.Mkdir(dir, 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "f"), []byte("x"), 0o644))

	for _, p := range []string{dir, e.first.root} {
		s.Require().NoError(s.openForTest(p).Sync(), "fsync(%s)", p)
	}
	s.EqualValues(2, calls.Load(), "each directory fsync reaches the server")
}

// TestFsyncOfWriteCachedFileIsDurable: with write caching, fsync returns only
// after the server has the data AND has fsynced it. A WAL flush alone left
// the data in the server's page cache (Apply never fsyncs), so fsync
// reported success while a server crash could still lose it.
func (s *TortureSuite) TestFsyncOfWriteCachedFileIsDurable() {
	var calls atomic.Int64
	e := s.newEnv(serverconfig.DelegationPolicyExclusive, fsyncPathCounter(&calls))
	dir := s.deferredDir(e)
	name := filepath.Join(dir, "db")
	f, err := os.Create(name)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = f.Close() })
	_, err = f.WriteString("committed transaction")
	s.Require().NoError(err)

	before := calls.Load()
	s.Require().NoError(f.Sync())
	s.Positive(calls.Load()-before, "fsync made the file durable on the server")
	rel, err := filepath.Rel(e.first.root, name)
	s.Require().NoError(err)
	got, err := os.ReadFile(filepath.Join(e.src, rel))
	s.Require().NoError(err)
	s.Equal("committed transaction", string(got), "the data is in the server's file when fsync returns")

	// Directory fsync under write caching flushes the deferred entries first.
	s.Require().NoError(s.openForTest(dir).Sync())
}

// openForTest opens p and closes it at test cleanup, which runs before the
// mount's own cleanup: an fd left open by a failed assertion would otherwise
// keep the mount busy and hang the teardown.
func (s *TortureSuite) openForTest(p string) *os.File {
	f, err := os.Open(p)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = f.Close() })
	return f
}
