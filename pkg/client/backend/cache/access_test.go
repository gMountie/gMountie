package cache

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"go.gmountie.dev/gmountie/pkg/proto"
)

type AccessCacheSuite struct{ suite.Suite }

func TestAccessCacheSuite(t *testing.T) { suite.Run(t, new(AccessCacheSuite)) }

func (s *AccessCacheSuite) TestHitMissExpiryAndInvalidate() {
	now := time.Unix(1000, 0)
	c := newAccessCache(time.Second, func() time.Time { return now })

	_, ok := c.get("/f", 4)
	s.Assert().False(ok, "cold get is a miss")

	c.put("/f", 4, proto.FsError_FS_OK)
	r, ok := c.get("/f", 4)
	s.Require().True(ok)
	s.Equal(proto.FsError_FS_OK, r)

	// different mask is a separate entry
	_, ok = c.get("/f", 2)
	s.Assert().False(ok)

	// negative (denied) results cache too
	c.put("/f", 2, proto.FsError_FS_EACCES)
	r, ok = c.get("/f", 2)
	s.Require().True(ok)
	s.Equal(proto.FsError_FS_EACCES, r)

	// invalidate drops all masks for the path
	c.invalidate("/f")
	_, ok = c.get("/f", 4)
	s.Assert().False(ok, "invalidate clears all masks")

	// TTL expiry
	c.put("/f", 4, proto.FsError_FS_OK)
	now = now.Add(2 * time.Second)
	_, ok = c.get("/f", 4)
	s.Assert().False(ok, "expired entry is a miss")
}

func (s *AccessCacheSuite) TestZeroTTLDisables() {
	c := newAccessCache(0, nil)
	c.put("/f", 4, proto.FsError_FS_OK)
	_, ok := c.get("/f", 4)
	s.Assert().False(ok, "ttl<=0 disables caching")
}

// TestSideCachesAreBounded: the access and getxattr caches stay under their
// path cap however many distinct paths are primed.
func (s *AccessCacheSuite) TestSideCachesAreBounded() {
	now := time.Unix(1000, 0)
	clock := func() time.Time { return now }
	ac := newAccessCache(time.Hour, clock)
	gx := newGetXAttrCache(time.Hour, clock)
	for i := 0; i < maxSideCachePaths+5000; i++ {
		p := "/f" + strconv.Itoa(i)
		ac.put(p, 4, 0)
		gx.put(p, securityCapabilityXAttr, nil, 0)
	}
	s.LessOrEqual(len(ac.m), maxSideCachePaths)
	s.LessOrEqual(len(gx.m), maxSideCachePaths)
}

// TestPruneSideCacheDropsExpiredFirst: at the cap, fully expired paths go
// before live ones.
func (s *AccessCacheSuite) TestPruneSideCacheDropsExpiredFirst() {
	now := time.Unix(1000, 0)
	m := map[string]map[uint32]accessEntry{
		"/old":  {4: {expiresAt: now.Add(-time.Second)}},
		"/live": {4: {expiresAt: now.Add(time.Hour)}},
	}
	pruneSideCache(m, now, func(e accessEntry) time.Time { return e.expiresAt })
	s.NotContains(m, "/old")
	s.Contains(m, "/live")
}
