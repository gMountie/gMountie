package torture

import (
	"os"
	"path/filepath"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// An fd open on a server file keeps writing to THAT file after write caching
// defers a rename onto its name or an unlink of it (#279). The deferred ops
// never reach the transport, whose handles recorded their writes under the
// open-time path — so the old file's bytes landed in whatever later held the
// name (or failed the replay with ENOENT/EISDIR, quarantining the path).

func (s *TortureSuite) innerHandleEnv() (*env, string) {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	s.Require().NoError(os.WriteFile(filepath.Join(e.src, "f"), []byte("server"), 0o644))
	s.deferredDir(e) // the root is write-delegated from here on
	return e, e.first.root
}

// writeThroughOld writes through the old fd, which keeps reading its own file.
func (s *TortureSuite) writeThroughOld(old *os.File) {
	_, err := old.WriteAt([]byte("OLD"), 0)
	s.Require().NoError(err)
	s.Require().NoError(old.Sync())
	buf := make([]byte, 16)
	n, _ := old.ReadAt(buf, 0)
	s.Equal("OLDver", string(buf[:n]), "the old fd reads its own (replaced or unlinked) file")
	s.Require().NoError(old.Close())
}

func (s *TortureSuite) checkNewFileIntact(e *env, m string) {
	b, err := os.ReadFile(filepath.Join(m, "f"))
	s.Require().NoError(err)
	s.Equal("new", string(b), "the old file's fd must not write into the file now named f")
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	b, err = os.ReadFile(filepath.Join(e.src, "f"))
	s.Require().NoError(err)
	s.Equal("new", string(b), "server after flush")
}

// TestWALOpenFdAfterDeferredRenameOnto: rename g -> f (deferred) replaces the
// file an fd is open on; the fd's later writes must not reach the new f.
func (s *TortureSuite) TestWALOpenFdAfterDeferredRenameOnto() {
	e, m := s.innerHandleEnv()
	old, err := os.OpenFile(filepath.Join(m, "f"), os.O_RDWR, 0)
	s.Require().NoError(err)
	s.Require().NoError(os.WriteFile(filepath.Join(m, "g"), []byte("new"), 0o644))
	s.Require().NoError(os.Rename(filepath.Join(m, "g"), filepath.Join(m, "f")))
	s.writeThroughOld(old)
	s.checkNewFileIntact(e, m)
}

// TestWALOpenFdAfterDeferredUnlinkAndRecreate: f is unlinked (deferred) and
// re-created while an fd is open on the old f.
func (s *TortureSuite) TestWALOpenFdAfterDeferredUnlinkAndRecreate() {
	e, m := s.innerHandleEnv()
	old, err := os.OpenFile(filepath.Join(m, "f"), os.O_RDWR, 0)
	s.Require().NoError(err)
	s.Require().NoError(os.Remove(filepath.Join(m, "f")))
	s.Require().NoError(os.WriteFile(filepath.Join(m, "f"), []byte("new"), 0o644))
	s.writeThroughOld(old)
	s.checkNewFileIntact(e, m)
}
