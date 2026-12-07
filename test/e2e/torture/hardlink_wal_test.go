package torture

import (
	"os"
	"path/filepath"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"

	"golang.org/x/sys/unix"
)

// TestWALHardlinkReadYourOwnWrites (#267): with write caching on, a change
// made through one hard-link name is visible through the other name on the
// same client at once — data, mode and xattrs — and both names hold it on the
// server after flush. Pending state is keyed by path, so hard-linked files are
// written through instead of deferred.
func (s *TortureSuite) TestWALHardlinkReadYourOwnWrites() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	m := e.first.root
	s.Require().NoError(os.WriteFile(filepath.Join(e.src, "h1"), []byte("one"), 0o644))
	s.Require().NoError(os.Link(filepath.Join(e.src, "h1"), filepath.Join(e.src, "h2")))
	s.deferredDir(e) // the root is write-delegated from here on
	h1, h2 := filepath.Join(m, "h1"), filepath.Join(m, "h2")
	// h2 is not looked up before the write: go-fuse shares one node between
	// names it already knows share an inode, which would hide the bug.

	s.Require().NoError(os.WriteFile(h1, []byte("two"), 0o644))
	s.Require().NoError(os.Chmod(h1, 0o600))
	s.Require().NoError(unix.Setxattr(h1, "user.k", []byte("v"), 0))

	b1, err := os.ReadFile(h1)
	s.Require().NoError(err)
	s.Equal("two", string(b1), "h1 reads its own write")
	b2, err := os.ReadFile(h2)
	s.Require().NoError(err)
	s.Equal("two", string(b2), "h2 is the same file: it reads the write made through h1")
	st, err := os.Stat(h2)
	s.Require().NoError(err)
	s.Equal(os.FileMode(0o600), st.Mode().Perm(), "h2 sees the chmod made through h1")
	buf := make([]byte, 8)
	n, err := unix.Getxattr(h2, "user.k", buf)
	s.Require().NoError(err, "h2 sees the xattr set through h1")
	s.Equal("v", string(buf[:n]))

	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	sb, err := os.ReadFile(filepath.Join(e.src, "h2"))
	s.Require().NoError(err)
	s.Equal("two", string(sb), "server after flush")
}
