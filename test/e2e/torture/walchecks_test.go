package torture

import (
	"os"
	"path/filepath"
	"syscall"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"

	"golang.org/x/sys/unix"
)

// Write caching must not skip checks the server makes (#266): with WAL off
// these all fail the way the local filesystem would; deferred, they used to
// "succeed" (and the chown was later quarantined at flush).

func (s *TortureSuite) TestDeferredChmodStillEnforcedOnOpen() {
	if os.Geteuid() == 0 {
		s.T().Skip("root bypasses mode bits")
	}
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	dir := s.deferredDir(e)
	p := filepath.Join(dir, "secret")
	s.Require().NoError(os.WriteFile(p, []byte("x"), 0o644))
	s.Require().NoError(os.Chmod(p, 0))
	_, err := os.ReadFile(p)
	s.Require().ErrorIs(err, os.ErrPermission, "read after a deferred chmod 000 (new file)")
	_, err = os.OpenFile(p, os.O_WRONLY, 0)
	s.Require().ErrorIs(err, os.ErrPermission, "write-open after a deferred chmod 000")

	rel, _ := filepath.Rel(e.first.root, dir)
	s.Require().NoError(os.WriteFile(filepath.Join(e.src, rel, "srv"), []byte("y"), 0o644))
	q := filepath.Join(dir, "srv")
	s.Require().NoError(os.Chmod(q, 0))
	_, err = os.ReadFile(q)
	s.Require().ErrorIs(err, os.ErrPermission, "read after a deferred chmod 000 (server file)")
}

func (s *TortureSuite) TestDeferredXattrFlagsEnforced() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	dir := s.deferredDir(e)
	p := filepath.Join(dir, "x")
	s.Require().NoError(os.WriteFile(p, nil, 0o644))
	s.Require().NoError(unix.Setxattr(p, "user.k", []byte("v1"), 0))
	s.Require().ErrorIs(unix.Setxattr(p, "user.k", []byte("v2"), unix.XATTR_CREATE), unix.EEXIST)
	s.Require().ErrorIs(unix.Setxattr(p, "user.none", []byte("z"), unix.XATTR_REPLACE), unix.ENODATA)
	buf := make([]byte, 8)
	n, err := unix.Getxattr(p, "user.k", buf)
	s.Require().NoError(err)
	s.Equal("v1", string(buf[:n]), "a refused XATTR_CREATE leaves the value")
	_, err = unix.Getxattr(p, "user.none", buf)
	s.Require().ErrorIs(err, unix.ENODATA, "a refused XATTR_REPLACE creates nothing")
	s.Require().NoError(unix.Setxattr(p, "user.k", []byte("v3"), unix.XATTR_REPLACE), "REPLACE of an existing name works")
	s.Require().NoError(unix.Setxattr(p, "user.new", []byte("n"), unix.XATTR_CREATE), "CREATE of a new name works")
}

func (s *TortureSuite) TestDeferredChownEnforced() {
	if os.Geteuid() == 0 {
		s.T().Skip("root may chown")
	}
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	dir := s.deferredDir(e)
	p := filepath.Join(dir, "c")
	s.Require().NoError(os.WriteFile(p, nil, 0o644))
	s.Require().ErrorIs(os.Chown(p, 0, 0), os.ErrPermission, "chown to root by a non-root user")
	s.Require().NoError(os.Chown(p, os.Getuid(), os.Getgid()), "chown to oneself is allowed")
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "later"), []byte("keep"), 0o644))
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	rel, _ := filepath.Rel(e.first.root, dir)
	got, err := os.ReadFile(filepath.Join(e.src, rel, "later"))
	s.Require().NoError(err, "nothing quarantined: later writes flush")
	s.Equal("keep", string(got))
	st, err := os.Stat(filepath.Join(e.src, rel, "c"))
	s.Require().NoError(err)
	s.NotEqual(uint32(0), st.Sys().(*syscall.Stat_t).Uid)
}
