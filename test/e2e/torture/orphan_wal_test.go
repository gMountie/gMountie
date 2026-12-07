package torture

import (
	"os"
	"path/filepath"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// Open-but-unlinked files under write caching (#274): the tmpfile(3) /
// mkstemp+unlink pattern. A deferred file unlinked (or replaced by a rename)
// while open must stay fully usable through its fd until the last close —
// it used to fail every write with ESTALE.

// TestUnlinkedDeferredFileStaysUsable: write, read, fstat and ftruncate keep
// working through the fd after the name is gone; nothing reaches the server;
// unrelated later files still flush.
func (s *TortureSuite) TestUnlinkedDeferredFileStaysUsable() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	dir := s.deferredDir(e)
	p := filepath.Join(dir, "scratch")
	f, err := os.Create(p)
	s.Require().NoError(err)
	_, err = f.WriteString("before")
	s.Require().NoError(err)
	s.Require().NoError(os.Remove(p))

	_, err = f.WriteString("-after")
	s.Require().NoError(err, "write to an unlinked deferred file")
	buf := make([]byte, 64)
	n, _ := f.ReadAt(buf, 0)
	s.Equal("before-after", string(buf[:n]), "read back through the fd")
	fi, err := f.Stat()
	s.Require().NoError(err)
	s.Equal(int64(12), fi.Size(), "fstat size")
	s.Require().NoError(f.Truncate(6), "ftruncate")
	n, _ = f.ReadAt(buf, 0)
	s.Equal("before", string(buf[:n]))
	s.Require().NoError(f.Sync(), "fsync of an unlinked file is a no-op success")
	s.Require().NoError(f.Close())

	_, err = os.Stat(p)
	s.True(os.IsNotExist(err), "the name stays gone")
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "later"), []byte("keep"), 0o644))
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	rel, _ := filepath.Rel(e.first.root, dir)
	_, err = os.Stat(filepath.Join(e.src, rel, "scratch"))
	s.True(os.IsNotExist(err), "the unlinked file never reaches the server")
	got, err := os.ReadFile(filepath.Join(e.src, rel, "later"))
	s.Require().NoError(err)
	s.Equal("keep", string(got))
}

// TestDeferredFileReplacedByRenameStaysUsable: an open deferred file whose name
// is taken by a rename keeps its own content; the new file is unaffected.
func (s *TortureSuite) TestDeferredFileReplacedByRenameStaysUsable() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	dir := s.deferredDir(e)
	target := filepath.Join(dir, "doc")
	f, err := os.Create(target)
	s.Require().NoError(err)
	defer f.Close()
	_, err = f.WriteString("old")
	s.Require().NoError(err)
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "doc.new"), []byte("new"), 0o644))
	s.Require().NoError(os.Rename(filepath.Join(dir, "doc.new"), target))

	_, err = f.WriteString("-still-mine")
	s.Require().NoError(err, "write to the replaced file through its fd")
	buf := make([]byte, 64)
	n, _ := f.ReadAt(buf, 0)
	s.Equal("old-still-mine", string(buf[:n]))
	got, err := os.ReadFile(target)
	s.Require().NoError(err)
	s.Equal("new", string(got), "the name now holds the new file, untouched by the old fd")
}
