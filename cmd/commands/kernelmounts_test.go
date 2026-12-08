//go:build linux || darwin

package commands

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

// KernelMountsSuite (#273): a mount whose gMountie process died stays in the
// kernel mount table as a dead mountpoint. status must show it, and mount must
// clean it up instead of failing with a bare "transport endpoint is not
// connected".
type KernelMountsSuite struct{ suite.Suite }

func TestKernelMountsSuite(t *testing.T) { suite.Run(t, new(KernelMountsSuite)) }

const procMountsSample = `sysfs /sys sysfs rw 0 0
gMountie://127.0.0.1:9449/shared /home/u/mnt fuse.gMountie rw,nosuid 0 0
gMountie://h:1/v /home/u/with\040space fuse.gMountie rw 0 0
sshfs#x /home/u/other fuse.sshfs rw 0 0
`

func (s *KernelMountsSuite) TestParseFindsOnlyGmountieMounts() {
	got := parseGmountieMounts(strings.NewReader(procMountsSample))
	s.Equal([]string{"/home/u/mnt", "/home/u/with space"}, got)
}

func (s *KernelMountsSuite) TestOrphanedAreKernelMountsWithoutAProcess() {
	old := probeMountHealth
	probeMountHealth = func(string) mountHealth { return mountDeadConn }
	defer func() { probeMountHealth = old }()
	live := []mountState{{Mountpoint: "/home/u/mnt", PID: 42}}
	got := orphanedMounts(live, []string{"/home/u/mnt", "/home/u/with space"})
	s.Require().Len(got, 1)
	s.Equal("/home/u/with space", got[0].Mountpoint)
	s.True(got[0].Orphaned)
}

// TestLiveUntrackedMountIsNotReported: a working gMountie mount started under
// another config/state directory has no record here — it must not be called
// dead.
func (s *KernelMountsSuite) TestLiveUntrackedMountIsNotReported() {
	old := probeMountHealth
	probeMountHealth = func(string) mountHealth { return mountAnswers }
	defer func() { probeMountHealth = old }()
	s.Empty(orphanedMounts(nil, []string{"/home/u/music"}))
}

// A kernel mount that does not answer at all is reported as not responding,
// not skipped (and status must not hang on it).
func (s *KernelMountsSuite) TestHungMountIsReported() {
	old := probeMountHealth
	probeMountHealth = func(string) mountHealth { return mountHung }
	defer func() { probeMountHealth = old }()
	got := orphanedMounts(nil, []string{"/home/u/stuck"})
	s.Require().Len(got, 1)
	s.True(got[0].Orphaned)
	s.True(got[0].Hung)

	var out bytes.Buffer
	renderMountStates(&out, got)
	s.Contains(out.String(), "not responding: run gmountie unmount /home/u/stuck")
}

// probeStat gives up on a stat that never returns, as a hung FUSE mount's does.
func (s *KernelMountsSuite) TestProbeStatTimesOut() {
	oldLstat, oldTimeout := lstat, mountProbeTimeout
	block := make(chan struct{})
	lstat = func(string) (os.FileInfo, error) { <-block; return nil, os.ErrNotExist }
	mountProbeTimeout = 50 * time.Millisecond
	defer func() { close(block); lstat, mountProbeTimeout = oldLstat, oldTimeout }()

	start := time.Now()
	_, err := probeStat("/home/u/stuck")
	s.Require().ErrorIs(err, errMountHung)
	s.Less(time.Since(start), time.Second)
	s.Equal(mountHung, probeMountHealth("/home/u/stuck"))
}

func (s *KernelMountsSuite) TestStatusRendersOrphanWithTheFix() {
	var out bytes.Buffer
	renderMountStates(&out, []mountState{{Mountpoint: "/home/u/mnt", Orphaned: true}})
	s.Contains(out.String(), "/home/u/mnt")
	s.Contains(out.String(), "gmountie unmount /home/u/mnt")
	s.NotContains(out.String(), "No active gMountie mounts")
}

func (s *KernelMountsSuite) TestCheckMountpointCleansDeadGmountieMount() {
	dir := s.T().TempDir()
	dead := true
	restore := stubMountpointProbes(s, func(p string) (os.FileInfo, error) {
		if dead {
			return nil, &os.PathError{Op: "stat", Path: p, Err: syscall.ENOTCONN}
		}
		return os.Stat(dir)
	}, []string{dir}, func(string) error { dead = false; return nil })
	defer restore()
	s.Require().NoError(checkMountpoint(dir), "a dead gMountie mount is cleaned up and the mount proceeds")
	s.False(dead)
}

func (s *KernelMountsSuite) TestCheckMountpointExplainsOtherDeadMount() {
	dir := filepath.Join(s.T().TempDir(), "x")
	restore := stubMountpointProbes(s, func(p string) (os.FileInfo, error) {
		return nil, &os.PathError{Op: "stat", Path: p, Err: syscall.ENOTCONN}
	}, nil, func(string) error { return errors.New("must not unmount a non-gMountie mount") })
	defer restore()
	err := checkMountpoint(dir)
	s.Require().Error(err)
	s.Contains(err.Error(), "unmount")
}

// stubMountpointProbes swaps checkMountpoint's probes for the test.
func stubMountpointProbes(s *KernelMountsSuite, stat func(string) (os.FileInfo, error), kernel []string, unmount func(string) error) func() {
	s.T().Helper()
	oldStat, oldKernel, oldUnmount := mountpointStat, kernelGmountieMounts, fuseUnmount
	mountpointStat = stat
	kernelGmountieMounts = func() []string { return kernel }
	fuseUnmount = unmount
	return func() { mountpointStat, kernelGmountieMounts, fuseUnmount = oldStat, oldKernel, oldUnmount }
}
