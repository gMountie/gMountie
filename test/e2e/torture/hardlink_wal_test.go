package torture

import (
	"os"
	"path/filepath"
	"syscall"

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

// TestWALHardlinkThroughTheMount: with write caching on, `ln` of a file whose
// writes are still pending is refused with EXDEV (so git and friends fall
// back to rename/copy instead of draining the WAL on every link); once the
// writes are flushed the link goes through, both names are one file, and a
// later write through either name shows through the other.
func (s *TortureSuite) TestWALHardlinkThroughTheMount() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	m := e.first.root
	s.deferredDir(e)
	s.Require().NoError(os.Mkdir(filepath.Join(m, "d"), 0o755))
	a, b := filepath.Join(m, "a"), filepath.Join(m, "d", "b")
	s.Require().NoError(os.WriteFile(a, []byte("pending"), 0o644))

	s.Require().ErrorIs(os.Link(a, b), syscall.EXDEV, "a pending file is not linked")
	_, err := os.Lstat(b)
	s.Require().ErrorIs(err, os.ErrNotExist)

	f, err := os.Open(a)
	s.Require().NoError(err)
	s.Require().NoError(f.Sync(), "flush the pending writes")
	s.Require().NoError(f.Close())

	s.Require().NoError(os.Link(a, b), "ln once nothing pending is involved")
	got, err := os.ReadFile(b)
	s.Require().NoError(err)
	s.Equal("pending", string(got))

	s.Require().NoError(os.WriteFile(b, []byte("via b"), 0o644))
	got, err = os.ReadFile(a)
	s.Require().NoError(err)
	s.Equal("via b", string(got), "a write through b is read through a")
	sa, err := os.Stat(a)
	s.Require().NoError(err)
	sb, err := os.Stat(b)
	s.Require().NoError(err)
	s.Equal(int64(len("via b")), sa.Size(), "a's size reflects the write through b")
	s.Equal(uint64(2), sa.Sys().(*syscall.Stat_t).Nlink)
	s.Equal(sa.Sys().(*syscall.Stat_t).Ino, sb.Sys().(*syscall.Stat_t).Ino)

	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	var srvA, srvB unix.Stat_t
	s.Require().NoError(unix.Stat(filepath.Join(e.src, "a"), &srvA))
	s.Require().NoError(unix.Stat(filepath.Join(e.src, "d", "b"), &srvB))
	s.Equal(srvA.Ino, srvB.Ino, "one file on the server")
	s.Equal(uint64(2), srvA.Nlink)
	content, err := os.ReadFile(filepath.Join(e.src, "a"))
	s.Require().NoError(err)
	s.Equal("via b", string(content))
}
