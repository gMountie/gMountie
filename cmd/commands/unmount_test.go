//go:build linux || darwin

package commands

import (
	"bytes"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adrg/xdg"
	"github.com/stretchr/testify/suite"
)

type UnmountSuite struct {
	suite.Suite
	restoreAlive   func(int) bool
	restoreSignal  func(int) error
	restoreFuse    func(string) error
	restoreMounted func(string) mountCheck
	restoreMissing func(string) bool
	restoreTimeout time.Duration
	restorePoll    time.Duration

	signalled  []int
	fuseCalled []string
}

func TestUnmountSuite(t *testing.T) { suite.Run(t, new(UnmountSuite)) }

func (s *UnmountSuite) SetupTest() {
	s.T().Setenv("XDG_STATE_HOME", s.T().TempDir())
	xdg.Reload()
	s.restoreAlive, s.restoreSignal, s.restoreFuse = processAlive, signalMount, fuseUnmount
	s.restoreMounted, s.restoreMissing = checkMounted, pathMissing
	pathMissing = func(string) bool { return false }
	s.restoreTimeout, s.restorePoll = unmountWaitTimeout, unmountPollInterval
	unmountWaitTimeout, unmountPollInterval = 250*time.Millisecond, 5*time.Millisecond
	unmountDrainWait = 100 * time.Millisecond
	s.signalled, s.fuseCalled = nil, nil
	processAlive = func(int) bool { return true }
	// Default: "can't tell" — matches the real check on the non-existent
	// /mnt/* paths these tests use, so the fallback path runs fuseUnmount.
	checkMounted = func(string) mountCheck { return mountUnknown }
	// The default signal stub also flips processAlive to "gone", modelling a
	// mount process that exits promptly after SIGTERM so waitMountExit returns.
	signalMount = func(pid int) error {
		s.signalled = append(s.signalled, pid)
		processAlive = func(int) bool { return false }
		return nil
	}
	fuseUnmount = func(path string) error { s.fuseCalled = append(s.fuseCalled, path); return nil }
}

func (s *UnmountSuite) TearDownTest() {
	processAlive, signalMount, fuseUnmount = s.restoreAlive, s.restoreSignal, s.restoreFuse
	checkMounted, pathMissing = s.restoreMounted, s.restoreMissing
	unmountWaitTimeout, unmountPollInterval = s.restoreTimeout, s.restorePoll
	unmountDrainWait = 2 * time.Second
}

// A gMountie-managed, live mount is stopped by signalling its process, not by
// shelling out to fusermount.
func (s *UnmountSuite) TestManagedMountIsSignalled() {
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/managed", Volume: "v", PID: 4242}))
	var buf bytes.Buffer
	s.Require().NoError(unmountTarget(&buf, "/mnt/managed"))

	s.Equal([]int{4242}, s.signalled)
	s.Empty(s.fuseCalled)

	_, ok, err := findMountState("/mnt/managed")
	s.Require().NoError(err)
	s.False(ok, "state should be cleared after unmount")
}

// Success is only reported once the signalled process actually exits: the
// mount process tears the FUSE mount down before exiting, so process-gone is
// the "mount detached" signal. Here the process needs a few polls to die.
func (s *UnmountSuite) TestManagedMountWaitsForProcessExit() {
	var polls atomic.Int32
	signalMount = func(pid int) error {
		s.signalled = append(s.signalled, pid)
		processAlive = func(int) bool { return polls.Add(1) < 4 } // alive for 3 polls
		return nil
	}
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/slow", PID: 7}))

	var buf bytes.Buffer
	s.Require().NoError(unmountTarget(&buf, "/mnt/slow"))
	s.GreaterOrEqual(polls.Load(), int32(4), "unmount must poll until the process is gone")
	s.Contains(buf.String(), "Unmounted")
}

// A process that never exits within the wait budget is an error, not a false
// "Unmounted" success; the state record is kept so a later retry still finds it.
func (s *UnmountSuite) TestManagedMountTimesOutWhenProcessHangs() {
	signalMount = func(pid int) error { s.signalled = append(s.signalled, pid); return nil } // stays alive
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/stuck", PID: 8}))

	var buf bytes.Buffer
	err := unmountTarget(&buf, "/mnt/stuck")
	s.Require().Error(err)
	s.Contains(err.Error(), "still attached")
	s.NotContains(buf.String(), "Unmounted")

	_, ok, ferr := findMountState("/mnt/stuck")
	s.Require().NoError(ferr)
	s.True(ok, "state record must survive a failed unmount")
}

// A busy mount whose process lingers (draining open fds) but whose mountpoint
// has already lazily detached is a success, not a 10s false error — and the
// record is left for the still-live daemon to remove on its own exit, so a
// heartbeat can't race a re-create.
func (s *UnmountSuite) TestBusyMountDetachesWhileProcessDrains() {
	signalMount = func(pid int) error { s.signalled = append(s.signalled, pid); return nil } // process stays alive
	checkMounted = func(string) mountCheck { return mountNo }                                // but the path is detached
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/busy", PID: 11}))

	var buf bytes.Buffer
	s.Require().NoError(unmountTarget(&buf, "/mnt/busy"))
	s.Contains(buf.String(), "is still finishing")
	s.NotContains(buf.String(), "stuck")

	_, ok, err := findMountState("/mnt/busy")
	s.Require().NoError(err)
	s.True(ok, "record must be left for the draining process to remove on exit")
}

// Unmount is idempotent: a second invocation on an already-unmounted path is a
// success (rc=0), not a hard error — no state, confidently not a mount point.
func (s *UnmountSuite) TestUnmountIsIdempotentWhenNotMounted() {
	checkMounted = func(string) mountCheck { return mountNo }

	var buf bytes.Buffer
	s.Require().NoError(unmountTarget(&buf, "/mnt/gone"))
	s.Contains(buf.String(), "not mounted")
	s.Empty(s.fuseCalled, "a confidently-unmounted path must not shell out to fusermount")
}

// fuseUnmount treats a tool's "not mounted" output as success, so the fallback
// path is idempotent too (real fuseUnmount is exercised here, not the stub).
func (s *UnmountSuite) TestFuseUnmountTreatsNotMountedAsSuccess() {
	s.True(looksNotMounted("fusermount3: entry for /mnt/x not found in /etc/mtab"))
	s.True(looksNotMounted("umount: /mnt/x: not mounted."))
	s.False(looksNotMounted("umount: /mnt/x: target is busy"))
}

// A path with no gMountie state (mounted some other way, or state lost) falls
// back to FUSE unmount tooling.
func (s *UnmountSuite) TestUnmanagedMountFallsBackToFuse() {
	var buf bytes.Buffer
	s.Require().NoError(unmountTarget(&buf, "/mnt/external"))

	s.Empty(s.signalled)
	s.Require().Len(s.fuseCalled, 1)
}

// A recorded mount whose process is already dead also falls back to FUSE
// unmount (the kernel mount may still be present even if the process is gone).
func (s *UnmountSuite) TestDeadProcessFallsBackToFuse() {
	processAlive = func(int) bool { return false }
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/dead", PID: 999}))

	var buf bytes.Buffer
	s.Require().NoError(unmountTarget(&buf, "/mnt/dead"))
	s.Empty(s.signalled)
	s.Require().Len(s.fuseCalled, 1)
}

// A signalling failure surfaces as an error.
func (s *UnmountSuite) TestSignalErrorSurfaces() {
	signalMount = func(int) error { return errors.New("no such process") }
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/x", PID: 5}))

	var buf bytes.Buffer
	err := unmountTarget(&buf, "/mnt/x")
	s.Require().Error(err)
	s.Contains(err.Error(), "no such process")
}

// TestMissingPathIsAnError: `unmount /typo` used to print "Unmounted /typo"
// with rc 0 (the unmount tool's "not found" counted as success).
func (s *UnmountSuite) TestMissingPathIsAnError() {
	pathMissing = func(string) bool { return true }
	var buf bytes.Buffer
	err := unmountTarget(&buf, "/mnt/typo")
	s.Require().Error(err)
	s.Contains(err.Error(), "does not exist")
	s.NotContains(buf.String(), "Unmounted")
	s.Empty(s.fuseCalled)
}

// TestToolSaysNotMountedIsReportedAsSuch: when the unmount tool finds nothing
// mounted the command succeeds but says so, instead of "Unmounted".
func (s *UnmountSuite) TestToolSaysNotMountedIsReportedAsSuch() {
	fuseUnmount = func(string) error { return errNotMounted }
	var buf bytes.Buffer
	s.Require().NoError(unmountTarget(&buf, "/mnt/plain-dir"))
	s.Contains(buf.String(), "is not mounted")
	s.NotContains(buf.String(), "Unmounted")
}

// A mountpoint that does not answer a stat is detached lazily rather than
// unmounted (which would wait on it too), and unmount does not hang.
func (s *UnmountSuite) TestHungMountIsDetached() {
	oldDetach := fuseDetach
	var detached []string
	fuseDetach = func(path string) error { detached = append(detached, path); return nil }
	defer func() { fuseDetach = oldDetach }()
	checkMounted = func(string) mountCheck { return mountIsHung }

	var out bytes.Buffer
	s.Require().NoError(unmountTarget(&out, "/mnt/stuck"))
	s.Equal([]string{"/mnt/stuck"}, detached)
	s.Empty(s.fuseCalled, "no plain unmount of a hung mount")
	s.Contains(out.String(), "Detached /mnt/stuck")
}

// TestOpenFilesAreMentionedOnlyWhenThereAreSome: the process of an idle mount
// exits a moment after the mountpoint is detached.
func (s *UnmountSuite) TestOpenFilesAreMentionedOnlyWhenThereAreSome() {
	checkMounted = func(string) mountCheck { return mountNo }
	for _, busy := range []bool{false, true} {
		s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/x", PID: 4242}))
		processAlive = func(int) bool { return true }
		signalMount = func(int) error {
			end := time.Now().Add(20 * time.Millisecond)
			processAlive = func(int) bool { return busy || time.Now().Before(end) }
			return nil
		}
		var out bytes.Buffer
		s.Require().NoError(unmountTarget(&out, "/mnt/x"))
		s.Equal(busy, strings.Contains(out.String(), "is still finishing"), out.String())
	}
}

func (s *UnmountSuite) TestLockedCacheNamesTheOtherMount() {
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/x", Server: "h:9449", Volume: "v", PID: 4242}))
	checkMounted = func(string) mountCheck { return mountYes }
	s.Require().ErrorContains(cacheLockedError("h:9449", "v"), "already mounted at /mnt/x (process 4242)")
	s.Require().ErrorContains(cacheLockedError("h:9449", "other"), "an earlier mount")
}

// TestUnmountWaitsForCachedWrites: what the record said before the signal can be
// some seconds old, and exit code 0 means that everything has arrived.
func (s *UnmountSuite) TestUnmountWaitsForCachedWrites() {
	old := unmountFlushWait
	unmountFlushWait = 400 * time.Millisecond
	defer func() { unmountFlushWait = old }()
	checkMounted = func(string) mountCheck { return mountNo }
	for _, arrive := range []bool{true, false} {
		rec := mountState{Mountpoint: "/mnt/wal", PID: 4242, WAL: &walSummary{}, HeartbeatAt: time.Now()}
		s.Require().NoError(writeMountState(rec))
		signalMount = func(int) error {
			rec.Unmounting, rec.HeartbeatAt, rec.WAL = true, time.Now().Add(time.Second), &walSummary{PendingOps: 3}
			s.Require().NoError(writeMountState(rec))
			if arrive {
				time.AfterFunc(200*time.Millisecond, func() {
					rec.WAL = &walSummary{}
					_ = writeMountState(rec)
				})
			}
			return nil
		}
		var out bytes.Buffer
		start := time.Now()
		err := unmountTarget(&out, "/mnt/wal")
		s.GreaterOrEqual(time.Since(start), 200*time.Millisecond)
		if arrive {
			s.Require().NoError(err)
			continue
		}
		s.Require().ErrorContains(err, "3 cached write(s) have not reached the server")
	}
}
