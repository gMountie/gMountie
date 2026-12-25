package cache

import (
	"syscall"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/suite"
)

type AttrCacheTestSuite struct {
	suite.Suite
	now   time.Time
	clock func() time.Time
	c     *attrCache
}

func (s *AttrCacheTestSuite) SetupTest() {
	s.now = time.Date(2026, 5, 17, 12, 0, 0, 0, time.UTC)
	s.clock = func() time.Time { return s.now }
	s.c = newAttrCache(newAccountant(0, 0), 5*time.Second, 2*time.Second, s.clock, metrics.NopRecorder{})
}

func (s *AttrCacheTestSuite) advance(d time.Duration) { s.now = s.now.Add(d) }

func (s *AttrCacheTestSuite) TestMiss() {
	a, hit, pos := s.c.get("/x")
	s.Assert().False(hit)
	s.Assert().False(pos)
	s.Assert().Nil(a)
}

func (s *AttrCacheTestSuite) TestPositiveHit() {
	s.c.putPositive("/x", &backend.Attr{Ino: 7, Size: 100})
	a, hit, pos := s.c.get("/x")
	s.Require().True(hit)
	s.Require().True(pos)
	s.Assert().Equal(uint64(7), a.Ino)
}

func (s *AttrCacheTestSuite) TestNegativeHit() {
	s.c.putNegative("/missing")
	a, hit, pos := s.c.get("/missing")
	s.Require().True(hit)
	s.Assert().False(pos)
	s.Assert().Nil(a)
}

// TestHardLinkedAttrIsShortLived: the attr of a file with several names serves
// the stats right after a listing, and dies with any change anywhere — it may
// have gone through another of the names.
func (s *AttrCacheTestSuite) TestHardLinkedAttrIsShortLived() {
	linked := &backend.Attr{Mode: syscall.S_IFREG | 0o644, Nlink: 2, Size: 1}
	put := func() { s.c.putPositiveIf("a", linked, 0, s.c.token("a")) }
	hit := func() bool { _, ok, _ := s.c.get("a"); return ok }

	put()
	s.True(hit())
	s.advance(linkedAttrTTL + time.Millisecond)
	s.False(hit(), "expired")

	put()
	s.c.bumpSize("b", backend.FileID{}, 10, 10, 0) // a write through the other name
	s.False(hit(), "a write under another name")

	put()
	s.c.invalidatePrefix("dir")
	s.False(hit(), "a subtree change")

	tok := s.c.token("a")
	s.c.invalidate("b")
	s.c.putPositiveIf("a", linked, 0, tok)
	s.False(hit(), "the change happened while the attr was being fetched")

	put()
	s.False(s.c.bumpSize("a", backend.FileID{}, 5, 5, 0))
	s.False(hit(), "never edited in place")

	put()
	ch := newCachedHandle(nil, "b")
	s.c.wrote(ch)
	s.False(hit(), "a write under another name is not flushed yet")
	put()
	s.False(hit(), "the server's answer is still the old size")
	tok = s.c.token("a")
	s.c.flushing(ch, func() proto.FsError { return proto.FsError_FS_OK })
	s.c.putPositiveIf("a", linked, 0, tok)
	s.False(hit(), "fetched before the flush")
	put()
	s.True(hit(), "all flushed")

	s.c.putReply("a", linked, 0, s.c.token("a"), true)
	s.False(hit(), "a mutation's reply does not cover the other names")
}

// TestWriteDiscardsStatInFlight: a stat sampled before a local write must not
// be cached after it, whether or not an entry existed to bump.
func (s *AttrCacheTestSuite) TestWriteDiscardsStatInFlight() {
	tok := s.c.token("f")
	s.c.bumpSize("f", backend.FileID{}, 10, 10, 0)
	s.c.putPositiveIf("f", &backend.Attr{Size: 0}, 0, tok)
	_, _, ok := s.c.get("f")
	s.False(ok, "no entry to bump: the older size must still be rejected")

	s.c.putPositive("f", &backend.Attr{Size: 10})
	tok = s.c.token("f")
	s.c.bumpSize("f", backend.FileID{}, 20, 10, 0)
	s.c.putPositiveIf("f", &backend.Attr{Size: 10}, 0, tok)
	a, _, _ := s.c.get("f")
	s.Require().NotNil(a)
	s.Equal(uint64(20), a.Size)
}

// TestRefusedBumpDropsTheOldSize: the clock is read between reading the entry
// and putting back the updated one; an unrelated rename lands right there.
func (s *AttrCacheTestSuite) TestRefusedBumpDropsTheOldSize() {
	s.c.putPositive("f", &backend.Attr{Size: 10})
	clock := s.c.now
	fired := false
	s.c.now = func() time.Time {
		// Only once an entry was read: a change elsewhere, sharing the generation.
		if !fired && s.c.st.size() > 0 {
			fired = true
			defer s.c.gen.bumpPrefix()
		}
		return clock()
	}
	s.c.attrTTL = 0
	s.False(s.c.bumpSize("f", backend.FileID{}, 20, 10, 0))
	s.c.now = clock
	s.True(fired)
	_, hit, _ := s.c.get("f")
	s.False(hit, "the size from before the write must not be served")
}

func (s *AttrCacheTestSuite) TestPositiveExpiry() {
	s.c.putPositive("/x", &backend.Attr{Ino: 1})
	s.advance(6 * time.Second) // > AttrTTL (5s)
	_, hit, _ := s.c.get("/x")
	s.Assert().False(hit)
}

func (s *AttrCacheTestSuite) TestNegativeExpiry() {
	s.c.putNegative("/missing")
	s.advance(3 * time.Second) // > NegativeTTL (2s)
	_, hit, _ := s.c.get("/missing")
	s.Assert().False(hit)
}

func (s *AttrCacheTestSuite) TestInvalidate() {
	s.c.putPositive("/x", &backend.Attr{Ino: 1})
	s.c.invalidate("/x")
	_, hit, _ := s.c.get("/x")
	s.Assert().False(hit)
}

func (s *AttrCacheTestSuite) TestPutPositiveNilIsNoOp() {
	s.c.putPositive("/x", nil)
	_, hit, _ := s.c.get("/x")
	s.Assert().False(hit, "putPositive(nil) must not insert a cache entry")
}

func TestAttrCacheTestSuite(t *testing.T) {
	suite.Run(t, new(AttrCacheTestSuite))
}

// TestWriteDropsAttrWithSetuid: the server takes the bits off, so the mode has
// to come from there.
func (s *AttrCacheTestSuite) TestWriteDropsAttrWithSetuid() {
	for _, bit := range []uint32{syscall.S_ISUID, syscall.S_ISGID} {
		s.c.putPositive("prog", &backend.Attr{Mode: syscall.S_IFREG | bit | 0o755, Size: 1})
		s.False(s.c.bumpSize("prog", backend.FileID{}, 5, 5, 0))
		_, hit, _ := s.c.get("prog")
		s.False(hit)
	}
}
