package torture

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"

	"google.golang.org/grpc"
)

// getAttrCounter counts GetAttr RPCs: the wire form of a Lookup (the kernel's
// per-name existence check).
func getAttrCounter(n *atomic.Int64) utils.TestOptions {
	return utils.WithClientUnaryInterceptors(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if strings.HasSuffix(method, "/GetAttr") {
			n.Add(1)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
}

// TestCreatesInNewDirSkipLookups: creating files in a directory this client
// just made costs no per-file pre-create Lookup RPC — the cache knows the
// directory's complete listing (empty at mkdir, edited on every create), so
// the kernel's "does dir/name exist?" is answered locally. Every file is still
// visible afterwards, through the listing and by name.
func (s *TortureSuite) TestCreatesInNewDirSkipLookups() {
	var lookups atomic.Int64
	e := s.newEnv(serverconfig.DelegationPolicyOff, getAttrCounter(&lookups))
	defer func() { s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0])) }()
	dir := filepath.Join(e.first.root, "fresh")
	s.Require().NoError(os.Mkdir(dir, 0o755))

	const n = 50
	before := lookups.Load()
	for i := range n {
		s.Require().NoError(os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%02d", i)), []byte("x"), 0o644))
	}
	got := lookups.Load() - before
	s.Less(got, int64(n/10), "creates into a complete listing must not pay a Lookup each (got %d for %d files)", got, n)

	entries, err := os.ReadDir(dir)
	s.Require().NoError(err)
	s.Len(entries, n)
	for i := range n {
		_, err := os.Stat(filepath.Join(dir, fmt.Sprintf("f%02d", i)))
		s.NoError(err)
	}
}

// TestLocalCreatesInListedDirAllVisible: concurrent creates into a listed
// directory (npm's parallel extraction) all land in the cached listing —
// sibling in-place edits must not lose each other.
func (s *TortureSuite) TestLocalCreatesInListedDirAllVisible() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0])) }()
	dir := filepath.Join(e.first.root, "d")
	s.Require().NoError(os.Mkdir(dir, 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "seed"), nil, 0o644))
	_, err := os.ReadDir(dir) // full listing: complete from here on
	s.Require().NoError(err)

	const n = 50
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.NoError(os.WriteFile(filepath.Join(dir, fmt.Sprintf("p%02d", i)), []byte("x"), 0o644))
		}()
	}
	wg.Wait()

	entries, err := os.ReadDir(dir)
	s.Require().NoError(err)
	s.Len(entries, n+1)
	for i := range n {
		_, err := os.Stat(filepath.Join(dir, fmt.Sprintf("p%02d", i)))
		s.NoError(err)
	}
}

// TestRemoteCreateVisibleAfterListing: a listing on A is complete only until
// B's change event reaches A. A name B creates after A listed the directory
// must become visible on A — staleness is bounded by event delivery, the same
// as for ls.
func (s *TortureSuite) TestRemoteCreateVisibleAfterListing() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	b, unmountB := s.addMount(e, "B")
	defer func() {
		unmountB()
		s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	}()
	s.Require().NoError(os.Mkdir(filepath.Join(e.first.root, "d"), 0o755))
	_, err := os.ReadDir(filepath.Join(e.first.root, "d"))
	s.Require().NoError(err)

	s.Require().NoError(os.WriteFile(filepath.Join(b.root, "d", "x"), []byte("from B"), 0o644))
	s.Eventually(func() bool {
		_, err := os.Stat(filepath.Join(e.first.root, "d", "x"))
		return err == nil
	}, 5*time.Second, 50*time.Millisecond, "B's create must become visible on A once its event arrives")
}
