package persist_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"

	"github.com/stretchr/testify/suite"
)

type PersistOpenSuite struct {
	suite.Suite
	dir string
}

func (s *PersistOpenSuite) SetupTest() {
	s.dir = s.T().TempDir()
}

func (s *PersistOpenSuite) TestOpenCreatesLayout() {
	p, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	defer p.Close()

	s.Require().FileExists(filepath.Join(s.dir, "LOCK"))
	s.Require().FileExists(filepath.Join(s.dir, "meta.db"))
	st, err := os.Stat(filepath.Join(s.dir, "chunks"))
	s.Require().NoError(err)
	s.Require().True(st.IsDir())
}

func (s *PersistOpenSuite) TestDualOpenFailsWithErrCacheLocked() {
	p1, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	defer p1.Close()

	// Negative timeout = single attempt, no retry. Keeps this case
	// the fast-fail assertion it used to be even though Open now
	// defaults to a multi-second retry budget.
	_, err = persist.Open(persist.Options{Root: s.dir, LockAcquireTimeout: -1})
	s.Require().Error(err)
	s.Assert().ErrorIs(err, persist.ErrCacheLocked, "want ErrCacheLocked, got %v", err)
}

// fill puts enough into the index for it to span many pages.
func (s *PersistOpenSuite) fill() {
	p, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	for i := range 2000 {
		s.Require().NoError(p.PutAttrBytes(fmt.Sprintf("dir/file-%04d", i), make([]byte, 200)))
	}
	s.Require().NoError(p.Close())
}

// TestDamagedIndexIsReplaced: bbolt panics, or faults, on a damaged file. That
// must cost the cache, not the mount.
func (s *PersistOpenSuite) TestDamagedIndexIsReplaced() {
	db := filepath.Join(s.dir, "meta.db")
	overwrite := func(off int64, n int) func() {
		return func() {
			f, err := os.OpenFile(db, os.O_RDWR, 0)
			s.Require().NoError(err)
			defer f.Close()
			junk := make([]byte, n)
			r := rand.New(rand.NewPCG(1, 2))
			for i := range junk {
				junk[i] = byte(r.Uint32())
			}
			_, err = f.WriteAt(junk, off)
			s.Require().NoError(err)
		}
	}
	for name, damage := range map[string]func(){
		"garbage":       overwrite(0, 200_000),
		"empty":         func() { s.Require().NoError(os.Truncate(db, 0)) },
		"cut short":     func() { s.Require().NoError(os.Truncate(db, 64<<10)) },
		"middle":        overwrite(16<<10, 40_000),
		"zeroed middle": func() { s.zero(db, 16<<10, 40_000) },
	} {
		s.Run(name, func() {
			s.fill()
			damage()
			p, err := persist.Open(persist.Options{Root: s.dir})
			s.Require().NoError(err)
			defer p.Close()
			s.Require().NoError(p.PutAttrBytes("k", []byte("v")))
			v, ok, err := p.GetAttrBytes("k")
			s.Require().NoError(err)
			s.True(ok)
			s.Equal("v", string(v))
		})
	}
}

func (s *PersistOpenSuite) zero(path string, off int64, n int) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	s.Require().NoError(err)
	defer f.Close()
	_, err = f.WriteAt(make([]byte, n), off)
	s.Require().NoError(err)
}

// TestIntactIndexIsKept: the check on open does not cost a sound cache.
func (s *PersistOpenSuite) TestIntactIndexIsKept() {
	s.fill()
	p, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	defer p.Close()
	_, ok, err := p.GetAttrBytes("dir/file-0042")
	s.Require().NoError(err)
	s.True(ok)
}

// TestDamagedChunkIsAMiss: same size, other content. It is removed, so that the
// right bytes can be stored again.
func (s *PersistOpenSuite) TestDamagedChunkIsAMiss() {
	p, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	defer p.Close()
	data := []byte("some file content")
	hash, _, err := p.WriteChunk(data)
	s.Require().NoError(err)
	files, err := filepath.Glob(filepath.Join(s.dir, "chunks", "*", "*", "*"))
	s.Require().NoError(err)
	s.Require().Len(files, 1)
	s.Require().NoError(os.WriteFile(files[0], []byte("some fil3 content"), 0o600))
	_, err = p.ReadChunk(hash)
	s.Require().Error(err)
	_, _, err = p.WriteChunk(data)
	s.Require().NoError(err)
	got, err := p.ReadChunk(hash)
	s.Require().NoError(err)
	s.Equal(data, got)
}

// TestOpenRetriesUntilPriorOwnerReleases proves the unmount-then-remount
// race is no longer a hard failure: a second Open with a non-zero
// timeout sits in the retry loop and succeeds as soon as the prior
// owner closes the bbolt handle and drops the flock.
func (s *PersistOpenSuite) TestOpenRetriesUntilPriorOwnerReleases() {
	p1, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)

	// Release the lock partway through the second Open's retry budget.
	released := make(chan struct{})
	go func() {
		time.Sleep(150 * time.Millisecond)
		_ = p1.Close()
		close(released)
	}()

	start := time.Now()
	p2, err := persist.Open(persist.Options{Root: s.dir, LockAcquireTimeout: 2 * time.Second})
	elapsed := time.Since(start)
	s.Require().NoError(err)
	defer p2.Close()
	<-released
	s.Assert().GreaterOrEqual(elapsed, 100*time.Millisecond,
		"expected to have actually waited for the lock, got %s", elapsed)
	s.Assert().Less(elapsed, 2*time.Second,
		"expected to acquire well before the timeout, got %s", elapsed)
}

// TestOpenRetryGivesUpAfterTimeout makes sure the retry loop is bounded:
// when the prior owner never releases, Open eventually surfaces
// ErrCacheLocked within the configured budget.
func (s *PersistOpenSuite) TestOpenRetryGivesUpAfterTimeout() {
	p1, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	defer p1.Close()

	start := time.Now()
	_, err = persist.Open(persist.Options{Root: s.dir, LockAcquireTimeout: 250 * time.Millisecond})
	elapsed := time.Since(start)
	s.Require().ErrorIs(err, persist.ErrCacheLocked)
	s.Assert().GreaterOrEqual(elapsed, 250*time.Millisecond)
	s.Assert().Less(elapsed, time.Second, "retry loop should respect the timeout, got %s", elapsed)
}

func (s *PersistOpenSuite) TestCloseReleasesLock() {
	p, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	s.Require().NoError(p.Close())

	p2, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	s.Require().NoError(p2.Close())
}

func (s *PersistOpenSuite) TestFormatMismatchTriggersWipe() {
	p, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	sentinel := filepath.Join(s.dir, "chunks", "sentinel")
	s.Require().NoError(os.WriteFile(sentinel, []byte("x"), 0o644))
	s.Require().NoError(p.Close())

	persist.TestingForceFormatVersion(s.T(), filepath.Join(s.dir, "meta.db"), 99)

	p2, err := persist.Open(persist.Options{Root: s.dir})
	s.Require().NoError(err)
	defer p2.Close()
	_, err = os.Stat(sentinel)
	s.Assert().True(os.IsNotExist(err), "wipe must have removed chunks/sentinel")
}

// TestCacheIsPrivateToUser: cached chunks are remote file contents the server
// protected; other local users must not be able to read them. An existing
// world-readable root (older builds used 0755) is tightened on Open.
func (s *PersistOpenSuite) TestCacheIsPrivateToUser() {
	root := filepath.Join(s.dir, "cache")
	s.Require().NoError(os.MkdirAll(root, 0o755))
	p, err := persist.Open(persist.Options{Root: root})
	s.Require().NoError(err)
	defer func() { _ = p.Close() }()

	st, err := os.Stat(root)
	s.Require().NoError(err)
	s.Equal(os.FileMode(0o700), st.Mode().Perm(), "cache root")

	hash, _, err := p.WriteChunk([]byte("secret"))
	s.Require().NoError(err)
	var found bool
	s.Require().NoError(filepath.Walk(filepath.Join(root, "chunks"), func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			s.Equal(os.FileMode(0o700), info.Mode().Perm(), "chunk dir %s", path)
			return nil
		}
		found = true
		s.Equal(os.FileMode(0o600), info.Mode().Perm(), "chunk file %s", path)
		return nil
	}))
	s.True(found, "chunk %x written", hash)
}

func TestPersistOpenSuite(t *testing.T) { suite.Run(t, new(PersistOpenSuite)) }
