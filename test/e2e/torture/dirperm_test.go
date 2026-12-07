package torture

import (
	"os"
	"path/filepath"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// TestStatAfterDirLosesSearchPermission (#277): once a directory loses its
// search (x) permission, stat of a child cached earlier must fail like on a
// local filesystem (after at most the kernel's own short attr/entry timeout),
// not keep answering from the client cache.
func (s *TortureSuite) TestStatAfterDirLosesSearchPermission() {
	if os.Geteuid() == 0 {
		s.T().Skip("root bypasses search permission")
	}
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	d := filepath.Join(e.first.root, "d")
	s.Require().NoError(os.Mkdir(d, 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(d, "f"), []byte("secret"), 0o644))
	_, err := os.Stat(filepath.Join(d, "f"))
	s.Require().NoError(err)
	s.Require().NoError(os.Chmod(d, 0o600))
	defer os.Chmod(d, 0o755)
	s.Eventually(func() bool {
		_, err := os.Stat(filepath.Join(d, "f"))
		return os.IsPermission(err)
	}, 5*time.Second, 100*time.Millisecond, "stat of a child must fail once the dir has no search permission")
}
