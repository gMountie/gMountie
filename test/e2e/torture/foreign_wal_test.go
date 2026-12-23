package torture

import (
	"os"
	"path/filepath"
	"time"

	clientmount "go.gmountie.dev/gmountie/pkg/client/mount"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// startWALServer starts a server exposing a volume named "shared" whose
// client uses cachePath — so two such servers share the client's per-volume
// cache/WAL directory, as two first-run servers do for one user.
func (s *TortureSuite) startWALServer(cachePath string) (*utils.AppTestingContext, string) {
	src := s.T().TempDir()
	cache := s.cacheCfg()
	cache.Path = cachePath
	ctx, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("test", "test"), volumeOpt("shared", src, false),
		utils.WithCache(cache), utils.WithClientWAL(),
		utils.WithDelegationPolicy(serverconfig.DelegationPolicyExclusive),
		utils.WithHeartbeatInterval(500*time.Millisecond), utils.WithTCPTransport())
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	return ctx, src
}

// TestPendingWALNotReplayedIntoAnotherServer (#275): writes left unflushed for
// server A must never be applied to server B's same-named volume when the same
// client cache directory is reused. They stay quarantined (kept), B's volume
// is untouched, and new writes to B still work.
func (s *TortureSuite) TestPendingWALNotReplayedIntoAnotherServer() {
	cachePath := s.T().TempDir()

	a, srcA := s.startWALServer(cachePath)
	va := a.GetVolumes()[0]
	s.Require().NoError(a.MountVolumeErr(va))
	e := &env{ctx: a, first: mount{name: "A", root: va.GetMountPath()}}
	dir := s.deferredDir(e)
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "pending-for-A"), []byte("A"), 0o644))
	rootA := clientmount.CacheRoot(cachePath, a.GetClient().GetEndpoint(), "shared")
	a.KillServer() // A is gone: the pending writes can't flush
	_ = a.UnmountVolume(va)
	_ = a.Close()
	_, err := os.Stat(filepath.Join(srcA, filepath.Base(dir), "pending-for-A"))
	s.Require().Error(err, "precondition: the write never reached A")

	b, srcB := s.startWALServer(cachePath)
	defer func() { _ = b.Close() }()
	vb := b.GetVolumes()[0]
	// The cache is kept per address; B now answers where A used to.
	rootB := clientmount.CacheRoot(cachePath, b.GetClient().GetEndpoint(), "shared")
	s.Require().NoError(os.MkdirAll(filepath.Dir(rootB), 0o700))
	s.Require().NoError(os.Rename(rootA, rootB))
	s.Require().NoError(b.MountVolumeErr(vb))
	s.Require().NoError(os.WriteFile(filepath.Join(vb.GetMountPath(), "new-on-B"), []byte("B"), 0o644))
	s.Require().NoError(b.UnmountVolume(vb))

	_, err = os.Stat(filepath.Join(srcB, filepath.Base(dir)))
	s.True(os.IsNotExist(err), "server A's pending writes must not be applied to server B")
	got, err := os.ReadFile(filepath.Join(srcB, "new-on-B"))
	s.Require().NoError(err, "new writes to B still work")
	s.Equal("B", string(got))
}
