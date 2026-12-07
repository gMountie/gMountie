package torture

import (
	"errors"
	"os"
	osexec "os/exec"
	"path/filepath"
	"testing"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"

	"golang.org/x/sys/unix"
)

// POSIX record locks belong to the process, not the fd (#268). The server took
// OFD locks per client fd, so a process conflicted with itself through a
// second fd, and closing one of its fds didn't release its locks.

func (s *TortureSuite) lockEnv() (*env, string, string) {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	b, unmountB := s.addMount(e, "B")
	s.T().Cleanup(func() { unmountB(); _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) })
	s.Require().NoError(os.WriteFile(filepath.Join(e.first.root, "lk"), nil, 0o644))
	time.Sleep(200 * time.Millisecond)
	return e, filepath.Join(e.first.root, "lk"), filepath.Join(b.root, "lk")
}

func wrlock(f *os.File) error {
	lk := unix.Flock_t{Type: unix.F_WRLCK}
	return unix.FcntlFlock(f.Fd(), unix.F_SETLK, &lk)
}

func (s *TortureSuite) TestPOSIXLockSameProcessSecondFd() {
	_, a, _ := s.lockEnv()
	f1, err := os.OpenFile(a, os.O_RDWR, 0)
	s.Require().NoError(err)
	defer f1.Close()
	f2, err := os.OpenFile(a, os.O_RDWR, 0)
	s.Require().NoError(err)
	defer f2.Close()
	s.Require().NoError(wrlock(f1))
	s.Require().NoError(wrlock(f2), "the same process re-locks through another fd of the file")
}

func (s *TortureSuite) TestPOSIXLockReleasedByClosingAnyFd() {
	_, a, b := s.lockEnv()
	f1, err := os.OpenFile(a, os.O_RDWR, 0)
	s.Require().NoError(err)
	defer f1.Close()
	s.Require().NoError(wrlock(f1))
	fb, err := os.OpenFile(b, os.O_RDWR, 0)
	s.Require().NoError(err)
	defer fb.Close()
	s.Require().Error(wrlock(fb), "the other client conflicts while A holds the lock")

	f2, err := os.Open(a)
	s.Require().NoError(err)
	s.Require().NoError(f2.Close()) // POSIX: closing ANY fd of the file drops the process's locks
	s.Eventually(func() bool { return wrlock(fb) == nil }, 5*time.Second, 100*time.Millisecond,
		"A's lock is released by closing another of its fds")
}

// TestPOSIXLockHelperProcess is not a test: re-executed by
// TestPOSIXLockOtherProcessConflicts as a second process (a second lock owner)
// that tries a write lock on GMOUNTIE_LOCK_HELPER and exits 0 if it got it.
func TestPOSIXLockHelperProcess(t *testing.T) {
	p := os.Getenv("GMOUNTIE_LOCK_HELPER")
	if p == "" {
		t.Skip("helper process only")
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		os.Exit(2)
	}
	if wrlock(f) != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

func (s *TortureSuite) otherProcessLocks(p string) bool {
	cmd := osexec.Command(os.Args[0], "-test.run=^TestPOSIXLockHelperProcess$")
	cmd.Env = append(os.Environ(), "GMOUNTIE_LOCK_HELPER="+p)
	err := cmd.Run()
	if ee := (*osexec.ExitError)(nil); errors.As(err, &ee) {
		s.Require().Equal(1, ee.ExitCode(), "lock helper failed to open the file")
		return false
	}
	s.Require().NoError(err)
	return true
}

// Per-owner routing must not merge different processes on the same client:
// another process still conflicts, through its own fd, until A closes.
func (s *TortureSuite) TestPOSIXLockOtherProcessConflicts() {
	_, a, _ := s.lockEnv()
	f1, err := os.OpenFile(a, os.O_RDWR, 0)
	s.Require().NoError(err)
	s.Require().NoError(wrlock(f1))
	s.False(s.otherProcessLocks(a), "another process on the same client conflicts")
	s.Require().NoError(f1.Close())
	s.True(s.otherProcessLocks(a), "the lock is free once A closes")
}
