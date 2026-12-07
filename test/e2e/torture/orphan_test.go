package torture

import (
	"os"
	"path/filepath"
	"syscall"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"

	"golang.org/x/sys/unix"
)

// Orphaned-inode tests: an open file whose name was removed (unlink, or an
// ancestor directory deleted) no longer has a path. Metadata ops through its
// fd must act on that file — never on whatever its last-known path now
// resolves to (the volume root for a plain unlink, or an unrelated file for a
// deleted ancestor). Regression tests for #264 and #270.

// rootState snapshots what an fd op must never change on the volume root.
type rootState struct {
	mode  os.FileMode
	mtime time.Time
	xattr bool
}

func (s *TortureSuite) rootState(src string) rootState {
	st, err := os.Stat(src)
	s.Require().NoError(err)
	buf := make([]byte, 16)
	_, xerr := unix.Getxattr(src, "user.orphan", buf)
	return rootState{mode: st.Mode(), mtime: st.ModTime(), xattr: xerr == nil}
}

// openUnlinked returns an open file whose name was removed. Callers close it
// (defer) BEFORE unmounting: an fd held open blocks the unmount.
func (s *TortureSuite) openUnlinked(root, name string) *os.File {
	p := filepath.Join(root, name)
	f, err := os.Create(p)
	s.Require().NoError(err)
	_, err = f.WriteString("before")
	s.Require().NoError(err)
	s.Require().NoError(os.Remove(p))
	return f
}

// TestFstatUnlinkedOpenFile (#264): fstat on an unlinked open file reports
// that file's attributes, not the parent directory's.
func (s *TortureSuite) TestFstatUnlinkedOpenFile() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	f := s.openUnlinked(e.first.root, "u")
	defer f.Close()
	_, err := f.WriteString("-after")
	s.Require().NoError(err)
	fi, err := f.Stat()
	s.Require().NoError(err)
	s.True(fi.Mode().IsRegular(), "fstat mode %v must be a regular file", fi.Mode())
	s.Equal(int64(len("before-after")), fi.Size(), "fstat size")
	s.Require().NoError(f.Truncate(3), "ftruncate on an unlinked open file")
	fi, err = f.Stat()
	s.Require().NoError(err)
	s.Equal(int64(3), fi.Size(), "fstat after ftruncate")
}

// TestFdMetadataOnUnlinkedFileSparesRoot (#270): fchmod / futimes / ftruncate /
// fsetxattr on an unlinked open file apply to that file (or fail), and never
// to the volume root.
func (s *TortureSuite) TestFdMetadataOnUnlinkedFileSparesRoot() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	before := s.rootState(e.src)
	f := s.openUnlinked(e.first.root, "victim")
	defer f.Close()

	s.NoError(f.Truncate(1), "ftruncate on an unlinked open file")
	s.NoError(f.Chmod(0o600), "fchmod on an unlinked open file")
	ts := time.Unix(1234567890, 0) // set last: ftruncate itself moves mtime
	tv := unix.NsecToTimeval(ts.UnixNano())
	s.Require().NoError(unix.Futimes(int(f.Fd()), []unix.Timeval{tv, tv}), "futimes on an unlinked open file")
	_ = unix.Fsetxattr(int(f.Fd()), "user.orphan", []byte("1"), 0) // may fail; must not land on root

	fi, err := f.Stat()
	s.Require().NoError(err)
	s.Equal(os.FileMode(0o600), fi.Mode().Perm(), "fchmod applied to the orphaned file itself")
	s.True(fi.ModTime().Equal(ts), "futimes applied to the orphaned file itself (got %v)", fi.ModTime())
	s.Equal(int64(1), fi.Size())

	after := s.rootState(e.src)
	s.Equal(before.mode, after.mode, "volume root mode must be untouched")
	s.False(after.mtime.Equal(ts), "volume root mtime must be untouched")
	s.False(after.xattr, "fsetxattr must not land on the volume root")
}

// TestFdMetadataWithDeletedAncestorSparesNamesake (#270): when an open file's
// ancestor directory is deleted, its truncated last-known path ("f") must not
// be resolved against the volume root and hit an unrelated file of that name.
func (s *TortureSuite) TestFdMetadataWithDeletedAncestorSparesNamesake() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	m := e.first.root
	s.Require().NoError(os.Mkdir(filepath.Join(m, "d"), 0o755))
	f, err := os.Create(filepath.Join(m, "d", "f"))
	s.Require().NoError(err)
	defer f.Close()
	s.Require().NoError(os.Remove(filepath.Join(m, "d", "f")))
	s.Require().NoError(syscall.Rmdir(filepath.Join(m, "d")))
	s.Require().NoError(os.WriteFile(filepath.Join(m, "f"), []byte("namesake"), 0o644))

	s.NoError(f.Chmod(0o600))
	s.NoError(f.Truncate(0))

	st, err := os.Stat(filepath.Join(e.src, "f"))
	s.Require().NoError(err)
	s.Equal(os.FileMode(0o644), st.Mode().Perm(), "unrelated root-level namesake keeps its mode")
	s.Equal(int64(len("namesake")), st.Size(), "unrelated root-level namesake keeps its content")
}

// TestFdMetadataOnUnlinkedFileSparesRootWAL (#270, write caching): the deferred
// path must not record a root-targeted op either; after flush the root is
// unchanged and later unrelated writes still reach the server.
func (s *TortureSuite) TestFdMetadataOnUnlinkedFileSparesRootWAL() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	m := e.first.root
	dir := s.deferredDir(e)
	before := s.rootState(e.src)
	f := s.openUnlinked(dir, "victim")
	_ = f.Chmod(0o600)
	tv := unix.NsecToTimeval(time.Unix(1234567890, 0).UnixNano())
	_ = unix.Futimes(int(f.Fd()), []unix.Timeval{tv, tv})
	_ = f.Truncate(1)
	_ = unix.Fsetxattr(int(f.Fd()), "user.orphan", []byte("1"), 0)
	s.Require().NoError(f.Close())
	s.Require().NoError(os.WriteFile(filepath.Join(m, "later"), []byte("keep"), 0o644))
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))

	after := s.rootState(e.src)
	s.Equal(before.mode, after.mode, "volume root mode must be untouched after flush")
	s.False(after.xattr, "no xattr on the volume root after flush")
	b, err := os.ReadFile(filepath.Join(e.src, "later"))
	s.Require().NoError(err)
	s.Equal("keep", string(b))
}
