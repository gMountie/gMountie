//go:build linux || darwin

package commands

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adrg/xdg"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type StatusSuite struct {
	suite.Suite
	restoreAlive func(int) bool
}

func TestStatusSuite(t *testing.T) { suite.Run(t, new(StatusSuite)) }

func (s *StatusSuite) SetupTest() {
	s.T().Setenv("XDG_STATE_HOME", s.T().TempDir())
	xdg.Reload()
	s.restoreAlive = processAlive
	processAlive = func(int) bool { return true }
}

func (s *StatusSuite) TearDownTest() { processAlive = s.restoreAlive }

func (s *StatusSuite) TestRenderEmptyIsFriendly() {
	var buf bytes.Buffer
	renderMountStates(&buf, nil)
	s.Contains(buf.String(), "No active gMountie mounts")
}

func (s *StatusSuite) TestRenderShowsKeyFields() {
	var buf bytes.Buffer
	renderMountStates(&buf, []mountState{{
		Mountpoint: "/mnt/shared",
		Server:     "host:9449",
		Volume:     "shared",
		PID:        4242,
		StartedAt:  time.Now().Add(-90 * time.Second),
	}})
	out := buf.String()
	s.Contains(out, "/mnt/shared")
	s.Contains(out, "shared")
	s.Contains(out, "host:9449")
	s.Contains(out, "4242")
}

func (s *StatusSuite) TestFindMountStateByPath() {
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/x", Volume: "v", PID: 7}))
	got, ok, err := findMountState("/mnt/x")
	s.Require().NoError(err)
	s.Require().True(ok)
	s.Equal("v", got.Volume)
	s.Equal(7, got.PID)
}

func (s *StatusSuite) TestFindMountStateMissing() {
	_, ok, err := findMountState("/mnt/nope")
	s.Require().NoError(err)
	s.False(ok)
}

// mountStatusOf classifies session health for the STATUS column (issue #112):
// a process can be alive while its session is locked out (revoked cert), which
// used to read as "active".
func (s *StatusSuite) TestMountStatusOf() {
	now := time.Now()

	// Pre-heartbeat record (zero HeartbeatAt) → active/unknown, never guessed degraded.
	s.Equal(mountStatusActive, mountStatusOf(mountState{}, now))

	// Fresh heartbeat, healthy → active.
	s.Equal(mountStatusActive, mountStatusOf(
		mountState{Healthy: true, HeartbeatAt: now.Add(-mountHeartbeatInterval)}, now))

	// Fresh heartbeat, not healthy (zombie: process alive, session locked out) → degraded.
	s.Equal(mountStatusDegraded, mountStatusOf(
		mountState{Healthy: false, HeartbeatAt: now.Add(-mountHeartbeatInterval)}, now))

	// Heartbeat stopped updating (daemon wedged) → stale, regardless of last health.
	s.Equal(mountStatusStale, mountStatusOf(
		mountState{Healthy: true, HeartbeatAt: now.Add(-2 * mountHeartbeatStaleWindow())}, now))
}

// The zombie mount is the headline #112 case: a revoked/locked-out session
// must not render as "active".
func (s *StatusSuite) TestRenderShowsDegradedForZombie() {
	var buf bytes.Buffer
	renderMountStates(&buf, []mountState{{
		Mountpoint:  "/mnt/zombie",
		Volume:      "v",
		PID:         4242,
		StartedAt:   time.Now().Add(-3 * time.Minute),
		Healthy:     false,
		HeartbeatAt: time.Now(),
	}})
	out := buf.String()
	s.Contains(out, "STATUS")
	s.Contains(out, mountStatusDegraded)
	s.NotContains(out, mountStatusActive)
}

// runMountHeartbeat refreshes the record with live health and stops cleanly,
// leaving no further writes after the stop signal (the resurrection guard).
func (s *StatusSuite) TestHeartbeatWritesHealthAndStops() {
	saved := mountHeartbeatInterval
	mountHeartbeatInterval = 10 * time.Millisecond
	defer func() { mountHeartbeatInterval = saved }()

	// atomic: the heartbeat goroutine reads health while the test flips it.
	var healthy atomic.Bool
	healthy.Store(true)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		runMountHeartbeat(mountState{Mountpoint: "/mnt/hb", Volume: "v", PID: 7},
			func(st *mountState) {
				if st.Healthy = healthy.Load(); !st.Healthy {
					st.Problem = sessionProblem(status.Error(codes.Unauthenticated, "no"))
				}
			},
			func() *walSummary { return &walSummary{PendingOps: 3, PendingBytes: 4096} }, func() bool { return false }, stop)
	}()

	// Let a beat land, then flip health and wait for it to propagate (fixed
	// sleeps flaked under -race: a slow beat missed the window).
	s.Eventually(func() bool {
		st, ok, err := findMountState("/mnt/hb")
		return err == nil && ok && st.Healthy
	}, 5*time.Second, 5*time.Millisecond, "a healthy beat must land")
	healthy.Store(false)
	s.Eventually(func() bool {
		st, ok, err := findMountState("/mnt/hb")
		return err == nil && ok && !st.Healthy && st.Problem == "login refused"
	}, 5*time.Second, 5*time.Millisecond, "heartbeat must reflect the latest session health")
	close(stop)
	<-done

	st, ok, err := findMountState("/mnt/hb")
	s.Require().NoError(err)
	s.Require().True(ok)
	s.Require().NotNil(st.WAL, "the heartbeat publishes the write-cache state")
	s.Equal(int64(3), st.WAL.PendingOps)
	s.False(st.HeartbeatAt.IsZero(), "heartbeat must stamp the record")
}

// TestRenderShowsCacheWritesAndLogs: status shows the cache, the write-cache
// state (pending/age, failing flush, quarantine) and a daemon's log path.
func (s *StatusSuite) TestRenderShowsCacheWritesAndLogs() {
	now := time.Now()
	var buf bytes.Buffer
	renderMountStates(&buf, []mountState{
		{Mountpoint: "/mnt/a", Volume: "a", Cache: true, LogPath: "/state/logs/mount-mnt_a.log",
			WAL: &walSummary{PendingOps: 12, PendingBytes: 3_400_000, PendingSince: now.Add(-2 * time.Minute),
				FlushFailures: 4, Quarantined: 2}},
		{Mountpoint: "/mnt/b", Volume: "b", WAL: &walSummary{}},
		{Mountpoint: "/mnt/c", Volume: "c"},
	})
	out := buf.String()
	s.Contains(out, "12 pending (3.4 MB, 2m0s)")
	s.Contains(out, "flush failing ×4")
	s.Contains(out, "2 quarantined")
	s.Contains(out, "synced")
	s.Contains(out, "direct")
	s.Contains(out, "/state/logs/mount-mnt_a.log")
}

// TestRenderWarnsAboutAnotherServerVersion: a --daemon mount's own warning is
// only in its log.
func (s *StatusSuite) TestRenderWarnsAboutAnotherServerVersion() {
	render := func(server string) string {
		var buf bytes.Buffer
		renderMountStates(&buf, []mountState{{Mountpoint: "/mnt/a", Version: "0.38.0", ServerVersion: server}})
		return buf.String()
	}
	s.Contains(render("v0.37.0"), "/mnt/a: this mount runs gmountie 0.38.0 and its server v0.37.0")
	s.NotContains(render("v0.38.0"), "warning")
	s.NotContains(render(""), "warning")
}

// TestHeartbeatTellsAboutWaitingWritesAtOnce: "synced" some seconds too long is
// what makes somebody unplug the network cable.
func (s *StatusSuite) TestHeartbeatTellsAboutWaitingWritesAtOnce() {
	saved := mountStatePoll
	mountStatePoll = 5 * time.Millisecond
	defer func() { mountStatePoll = saved }()
	var pending atomic.Int64
	var unmounting atomic.Bool
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		runMountHeartbeat(mountState{Mountpoint: "/mnt/w", PID: 7}, func(st *mountState) { st.Healthy = true },
			func() *walSummary { return &walSummary{PendingOps: pending.Load()} }, unmounting.Load, stop)
	}()
	record := func(want func(mountState) bool) {
		s.Eventually(func() bool {
			st, ok, err := findMountState("/mnt/w")
			return err == nil && ok && st.WAL != nil && want(st)
		}, 2*time.Second, 5*time.Millisecond)
	}
	record(func(st mountState) bool { return st.WAL.PendingOps == 0 })
	pending.Store(2)
	record(func(st mountState) bool { return st.WAL.PendingOps == 2 })
	pending.Store(0)
	record(func(st mountState) bool { return st.WAL.PendingOps == 0 })
	unmounting.Store(true)
	record(func(st mountState) bool { return mountStatusOf(st, time.Now()) == mountStatusLeaving })

	// Somebody else mounts there meanwhile.
	s.Require().NoError(writeMountState(mountState{Mountpoint: "/mnt/w", PID: 8}))
	time.Sleep(50 * time.Millisecond)
	close(stop)
	<-done
	s.True(ownsMountState("/mnt/w", 8))
}
