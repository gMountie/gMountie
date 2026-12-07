package torture

import (
	"os"
	"path/filepath"
	"time"

	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// TestNonRootSquashServerMounts (#272): the first-run config — squash to
// nobody (65534) — on a server that isn't root (so it can't enforce that
// identity and really runs every op as its own user), with a 0700 volume root.
// The mount used to fail with EACCES: the client rendered the root as owned by
// "nobody" and the kernel's default_permissions check refused the mounting
// user. It must mount, and the user must be able to work in it.
func (s *TortureSuite) TestNonRootSquashServerMounts() {
	if os.Geteuid() == 0 {
		s.T().Skip("a root server enforces the squash identity")
	}
	src := s.T().TempDir()
	s.Require().NoError(os.Chmod(src, 0o700))
	ctx, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("test", "test"),
		utils.WithExistingSquashVolume("first", src, 65534, 65534),
		utils.WithCache(s.cacheCfg()),
		utils.WithHeartbeatInterval(500*time.Millisecond))
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	defer ctx.Close()
	v := ctx.GetVolumes()[0]
	s.Require().NoError(ctx.MountVolumeErr(v), "mount")
	defer ctx.UnmountVolume(v)
	m := v.GetMountPath()
	s.Require().NoError(os.WriteFile(filepath.Join(m, "hello"), []byte("hi"), 0o644), "create in the root")
	got, err := os.ReadFile(filepath.Join(m, "hello"))
	s.Require().NoError(err)
	s.Equal("hi", string(got))
	st, err := os.Stat(m)
	s.Require().NoError(err)
	s.T().Logf("root renders as mode %v", st.Mode())
}

// TestFailedMountLeavesNoStaleMountpoint (#272): when the mount fails after the
// kernel mount was established (here: the readiness probe of a 0000 root is
// denied), the mountpoint must not be left dead ("Transport endpoint is not
// connected").
func (s *TortureSuite) TestFailedMountLeavesNoStaleMountpoint() {
	if os.Geteuid() == 0 {
		s.T().Skip("root bypasses the 0000 root")
	}
	src := s.T().TempDir()
	ctx, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("test", "test"),
		utils.WithExistingSquashVolume("locked", src, uint32(os.Getuid()), uint32(os.Getgid())),
		utils.WithCache(s.cacheCfg()),
		utils.WithHeartbeatInterval(500*time.Millisecond))
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	defer ctx.Close()
	s.Require().NoError(os.Chmod(src, 0))
	defer os.Chmod(src, 0o755)
	v := ctx.GetVolumes()[0]
	if err := ctx.MountVolumeErr(v); err == nil {
		_ = ctx.UnmountVolume(v)
		s.T().Skip("mount unexpectedly succeeded; nothing to check")
	}
	mounts, err := os.ReadFile("/proc/mounts")
	s.Require().NoError(err)
	s.NotContains(string(mounts), v.GetMountPath(), "a failed mount must not leave a dead mountpoint")
	_, err = os.Stat(v.GetMountPath())
	s.Require().NoError(err, "the mountpoint is a usable directory again")
}
