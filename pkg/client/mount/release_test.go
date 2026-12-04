package mount

import (
	"errors"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v3"
	"github.com/stretchr/testify/suite"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
)

// slowCloseBackend's Close blocks until release is closed, then fails.
type slowCloseBackend struct {
	backend.PassthroughBackend
	started chan struct{}
	release chan struct{}
	closes  int
}

func (b *slowCloseBackend) Close() error {
	b.closes++
	close(b.started)
	<-b.release
	return errors.New("final flush failed")
}

type ReleaseSuite struct{ suite.Suite }

func TestReleaseSuite(t *testing.T) { suite.Run(t, new(ReleaseSuite)) }

// TestSecondReleaseWaitsForTheFirstAndGetsItsError: at unmount, Unmount and
// the Wait goroutine (woken by the FUSE detach) both release the volume. The
// one that loses the race must wait for the winner's backend Close — the
// final write-cache flush — and report its result; it used to return success
// at once, and the CLI exited mid-flush (found dogfooding).
func (s *ReleaseSuite) TestSecondReleaseWaitsForTheFirstAndGetsItsError() {
	be := &slowCloseBackend{started: make(chan struct{}), release: make(chan struct{})}
	m := &SingleVolumeMounterImpl{
		mounts:     xsync.NewMapOf[string, mountHandle](),
		mountPaths: xsync.NewMapOf[string, string](),
		persists:   xsync.NewMapOf[string, *persist.Persist](),
		backends:   xsync.NewMapOf[string, backend.FileSystemBackend](),
		releases:   xsync.NewMapOf[string, *releaseState](),
	}
	m.backends.Store("v", be)
	m.releases.Store("v", &releaseState{done: make(chan struct{})})

	first := make(chan error, 1)
	go func() { first <- m.releaseVolume("v") }()
	<-be.started
	second := make(chan error, 1)
	go func() { second <- m.releaseVolume("v") }()
	select {
	case <-second:
		s.FailNow("the second release must wait for the in-flight Close")
	case <-time.After(100 * time.Millisecond):
	}
	close(be.release)
	s.Require().Error(<-first)
	s.Require().Error(<-second, "the waiter must get the Close error, not a false success")
	s.Equal(1, be.closes)
}
