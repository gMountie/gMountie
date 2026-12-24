package service

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
)

type ReapSuite struct{ suite.Suite }

func TestReapSuite(t *testing.T) { suite.Run(t, new(ReapSuite)) }

func (s *ReapSuite) newManager() *sessionManagerImpl {
	return NewSessionManager(SessionManagerOptions{}).(*sessionManagerImpl)
}

// countingFile counts Release() calls so a test can assert a session's fds are
// released exactly once even when multiple reap paths could race.
type countingFile struct {
	vfs.File
	releases *atomic.Int32
}

func (f *countingFile) Release() { f.releases.Add(1) }

// TestRegisterFileAfterReap_NoLeak covers CQ-M1: an in-flight handler that won
// a *sessionImpl reference via Get before the session was reaped must not be
// able to re-populate the drained fd table. RegisterFile on a reaped session
// returns the 0 sentinel (an invalid fd the controller maps to EBADF),
// Release()s the file it was handed so no vfs.File leaks, and leaves the
// open-files gauge untouched so it can't be permanently elevated.
func (s *ReapSuite) TestRegisterFileAfterReap_NoLeak() {
	fm := newFakeSessionMetrics()
	m := NewSessionManager(SessionManagerOptions{Metrics: fm}).(*sessionManagerImpl)

	id, _ := m.Create("alice", "dead")
	sess, err := m.Get(id)
	s.Require().NoError(err)

	// Reap the session out from under the still-held *sessionImpl.
	n := m.ReapIf(func(_, serial string) bool { return serial == "dead" })
	s.Require().Equal(1, n)

	var releases atomic.Int32
	fd := sess.RegisterFile("vol", "/p", &countingFile{File: vfs.DefaultFile{}, releases: &releases})

	s.EqualValues(0, fd, "RegisterFile on a reaped session must return the 0 sentinel")
	s.EqualValues(1, releases.Load(), "the file handed to a reaped session must be Released, not leaked")
	s.Equal(0, fm.openFor("vol"), "a reaped session must not increment the open-files gauge")
}

// TestListingsWaitForASlot: a session can't take more than its share of the
// server's threads, but a client with many listings only has to wait.
func (s *ReapSuite) TestListingsWaitForASlot() {
	m := s.newManager()
	id, _ := m.Create("alice", "")
	sess, _ := m.Get(id)
	var end func()
	for range maxListingsPerSession {
		var ok bool
		end, ok = sess.BeginListing(context.Background())
		s.Require().True(ok)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, ok := sess.BeginListing(ctx)
	s.False(ok)
	end()
	_, ok = sess.BeginListing(context.Background())
	s.True(ok)
}

// TestOpenFileKeepsAShortPath: a path can be spelled far longer than the file
// system allows ("a/./././b"), and stays in memory while the file is open.
func (s *ReapSuite) TestOpenFileKeepsAShortPath() {
	m := s.newManager()
	id, _ := m.Create("alice", "")
	sess, _ := m.Get(id)
	e, ok := sess.GetFile(sess.RegisterFile("vol", "a/././b", vfs.DefaultFile{}))
	s.Require().True(ok)
	s.Equal("a/b", e.Path())
}

func (s *ReapSuite) TestReapIf_BlockedSerialReaped() {
	m := s.newManager()
	keepID, _ := m.Create("alice", "1111")
	reapID, _ := m.Create("alice", "dead") // same principal, revoked device

	n := m.ReapIf(func(_ string, serial string) bool { return serial == "dead" })
	s.Equal(1, n)
	_, err := m.Get(reapID)
	s.Require().Error(err) // reaped
	_, err = m.Get(keepID)
	s.Require().NoError(err) // other device survives
}

func (s *ReapSuite) TestReapIf_AdditiveReapsNothing() {
	m := s.newManager()
	a, _ := m.Create("alice", "1111")
	b, _ := m.Create("bob", "2222")
	// Predicate that never matches (an additive reload: nothing revoked).
	n := m.ReapIf(func(string, string) bool { return false })
	s.Equal(0, n)
	_, errA := m.Get(a)
	_, errB := m.Get(b)
	s.NoError(errA)
	s.NoError(errB)
}

func (s *ReapSuite) TestSessionExposesSerial() {
	m := s.newManager()
	id, _ := m.Create("alice", "abcd")
	sess, err := m.Get(id)
	s.Require().NoError(err)
	s.Equal("abcd", sess.Serial())
}

// TestReapIf_AfterMarkDisconnected_ReleasesOnceAndCancelsReaper covers the
// interaction between ReapIf and the grace reaper: when a session already has a
// pending grace-reaper, ReapIf must release its fds exactly once (no
// double-close) and cancel the pending reaper so its goroutine doesn't linger.
func (s *ReapSuite) TestReapIf_AfterMarkDisconnected_ReleasesOnceAndCancelsReaper() {
	// Long grace so the grace goroutine can't fire on its own during the test —
	// ReapIf is the only thing that reaps.
	m := NewSessionManager(SessionManagerOptions{GracePeriod: time.Hour}).(*sessionManagerImpl)
	id, _ := m.Create("alice", "dead")
	sess, err := m.Get(id)
	s.Require().NoError(err)
	var releases atomic.Int32
	sess.RegisterFile("vol", "/p", &countingFile{File: vfs.DefaultFile{}, releases: &releases})

	m.MarkDisconnected(id) // schedules a grace reaper (won't fire for an hour)
	n := m.ReapIf(func(_, serial string) bool { return serial == "dead" })

	s.Equal(1, n)
	s.EqualValues(1, releases.Load()) // released exactly once, not double-closed
	_, err = m.Get(id)
	s.Require().Error(err) // session gone

	// ReapIf cancelled the pending grace reaper, so Stop returns promptly
	// instead of blocking on the (hour-long) grace goroutine.
	done := make(chan struct{})
	go func() { _ = m.Stop(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		s.FailNow("Stop blocked — ReapIf did not cancel the pending grace reaper")
	}
}

// TestDoneClosesWithSession covers every way a session ends.
func (s *ReapSuite) TestDoneClosesWithSession() {
	for name, end := range map[string]func(*sessionManagerImpl){
		"grace expiry": func(*sessionManagerImpl) {},
		"revoked":      func(m *sessionManagerImpl) { m.ReapIf(func(string, string) bool { return true }) },
		"shutdown":     func(m *sessionManagerImpl) { _ = m.Stop(context.Background()) },
	} {
		s.Run(name, func() {
			m := NewSessionManager(SessionManagerOptions{GracePeriod: 50 * time.Millisecond}).(*sessionManagerImpl)
			id, err := m.Create("alice", "")
			s.Require().NoError(err)
			sess, err := m.Get(id)
			s.Require().NoError(err)
			end(m)
			select {
			case <-sess.Done():
			case <-time.After(2 * time.Second):
				s.FailNow("Done never closed")
			}
		})
	}
}

// TestSessionsPerUser: one user's sessions leave room for the others, and an
// ended session gives its place back.
func (s *ReapSuite) TestSessionsPerUser() {
	m := NewSessionManager(SessionManagerOptions{MaxSessionsPerUser: 2})
	for range 2 {
		_, err := m.Create("alice", "")
		s.Require().NoError(err)
	}
	_, err := m.Create("alice", "")
	s.Require().ErrorIs(err, ErrTooManySessions)
	_, err = m.Create("bob", "")
	s.Require().NoError(err)

	m.ReapIf(func(p, _ string) bool { return p == "alice" })
	_, err = m.Create("alice", "")
	s.NoError(err)
}

// TestOpenFilesPerUser: the cap counts all sessions of a user together, and
// every way to lose a file gives its place back.
func (s *ReapSuite) TestOpenFilesPerUser() {
	m := NewSessionManager(SessionManagerOptions{MaxOpenFilesPerUser: 2})
	open := func(user string) (Session, uint64) {
		id, err := m.Create(user, user)
		s.Require().NoError(err)
		sess, err := m.Get(id)
		s.Require().NoError(err)
		return sess, sess.RegisterFile("v", "p", vfs.DefaultFile{})
	}
	first, fd := open("alice")
	s.NotZero(fd)
	second, fd2 := open("alice")
	s.NotZero(fd2)
	s.Zero(first.RegisterFile("v", "p", vfs.DefaultFile{}), "over the limit")
	_, bobs := open("bob")
	s.NotZero(bobs)

	second.ReleaseFile(fd2)
	second.ReleaseFile(fd2) // a retried Release must not free a second place
	s.NotZero(first.RegisterFile("v", "p", vfs.DefaultFile{}))
	s.Zero(first.RegisterFile("v", "p", vfs.DefaultFile{}))

	m.ReapIf(func(p, _ string) bool { return p == "alice" })
	_, fd = open("alice")
	s.NotZero(fd)
}

func (s *ReapSuite) TestStreamsPerSession() {
	m := s.newManager()
	id, _ := m.Create("alice", "")
	sess, err := m.Get(id)
	s.Require().NoError(err)
	var closed func()
	for range maxStreamsPerSession {
		var ok bool
		closed, ok = sess.OpenStream()
		s.Require().True(ok)
	}
	_, ok := sess.OpenStream()
	s.False(ok)
	closed()
	closed() // counts once
	_, ok = sess.OpenStream()
	s.True(ok)
	_, ok = sess.OpenStream()
	s.False(ok)
}
