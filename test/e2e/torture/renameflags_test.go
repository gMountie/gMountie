package torture

import (
	"os"
	"path/filepath"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"

	"golang.org/x/sys/unix"
)

// renameat2 flag tests (#262): RENAME_EXCHANGE used to run as a plain
// overwriting rename — returning success while destroying the target's data.

func (s *TortureSuite) renameFlagsEnv(policy string) (*env, string) {
	e := s.newEnv(policy)
	s.T().Cleanup(func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) })
	if policy == serverconfig.DelegationPolicyOff {
		return e, e.first.root
	}
	return e, s.deferredDir(e)
}

func (s *TortureSuite) checkRenameFlags(policy string) {
	e, dir := s.renameFlagsEnv(policy)
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	s.Require().NoError(os.WriteFile(a, []byte("A"), 0o644))
	s.Require().NoError(os.WriteFile(b, []byte("B"), 0o644))

	s.Require().NoError(unix.Renameat2(unix.AT_FDCWD, a, unix.AT_FDCWD, b, unix.RENAME_EXCHANGE), "RENAME_EXCHANGE")
	ga, _ := os.ReadFile(a)
	gb, _ := os.ReadFile(b)
	s.Equal("B", string(ga), "exchange: a now holds b's data")
	s.Equal("A", string(gb), "exchange: b now holds a's data")

	err := unix.Renameat2(unix.AT_FDCWD, a, unix.AT_FDCWD, b, unix.RENAME_NOREPLACE)
	s.Require().ErrorIs(err, unix.EEXIST, "RENAME_NOREPLACE onto an existing file")
	gb, _ = os.ReadFile(b)
	s.Equal("A", string(gb), "NOREPLACE must leave the target intact")

	c := filepath.Join(dir, "c")
	s.Require().NoError(unix.Renameat2(unix.AT_FDCWD, a, unix.AT_FDCWD, c, unix.RENAME_NOREPLACE), "NOREPLACE to a fresh name")
	gc, _ := os.ReadFile(c)
	s.Equal("B", string(gc))
	_, err = os.Stat(a)
	s.Require().ErrorIs(err, os.ErrNotExist)

	err = unix.Renameat2(unix.AT_FDCWD, b, unix.AT_FDCWD, c, unix.RENAME_WHITEOUT)
	s.Require().Error(err, "unsupported flags fail cleanly")
	gb, _ = os.ReadFile(b)
	gc, _ = os.ReadFile(c)
	s.Equal("A", string(gb), "a refused flag changes nothing")
	s.Equal("B", string(gc))

	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	rel, _ := filepath.Rel(e.first.root, dir)
	sb, _ := os.ReadFile(filepath.Join(e.src, rel, "b"))
	sc, _ := os.ReadFile(filepath.Join(e.src, rel, "c"))
	s.Equal("A", string(sb), "server b")
	s.Equal("B", string(sc), "server c")
	_, err = os.Stat(filepath.Join(e.src, rel, "a"))
	s.True(os.IsNotExist(err), "server a")
}

func (s *TortureSuite) TestRenameFlagsCache() { s.checkRenameFlags(serverconfig.DelegationPolicyOff) }
func (s *TortureSuite) TestRenameFlagsWAL() {
	s.checkRenameFlags(serverconfig.DelegationPolicyExclusive)
}

// TestRenameExchangeVisibleToOtherClient: a second client that cached both
// files sees them swapped (the exchange invalidates both names remotely).
func (s *TortureSuite) TestRenameExchangeVisibleToOtherClient() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	b, unmountB := s.addMount(e, "B")
	defer func() { unmountB(); _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	a := e.first.root
	s.Require().NoError(os.WriteFile(filepath.Join(a, "x"), []byte("X"), 0o644))
	s.Require().NoError(os.WriteFile(filepath.Join(a, "y"), []byte("YY"), 0o644))
	s.Eventually(func() bool {
		gx, _ := os.ReadFile(filepath.Join(b.root, "x"))
		gy, _ := os.ReadFile(filepath.Join(b.root, "y"))
		return string(gx) == "X" && string(gy) == "YY"
	}, 5*time.Second, 50*time.Millisecond)
	s.Require().NoError(unix.Renameat2(unix.AT_FDCWD, filepath.Join(a, "x"), unix.AT_FDCWD, filepath.Join(a, "y"), unix.RENAME_EXCHANGE))
	s.Eventually(func() bool {
		gx, _ := os.ReadFile(filepath.Join(b.root, "x"))
		gy, _ := os.ReadFile(filepath.Join(b.root, "y"))
		return string(gx) == "YY" && string(gy) == "X"
	}, 5*time.Second, 50*time.Millisecond, "B sees the exchange")
}
