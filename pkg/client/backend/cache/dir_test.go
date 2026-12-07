package cache

import (
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/metrics"

	"github.com/stretchr/testify/suite"
)

type DirCacheTestSuite struct {
	suite.Suite
	now   time.Time
	clock func() time.Time
	c     *dirCache
}

func (s *DirCacheTestSuite) SetupTest() {
	s.now = time.Date(2026, 5, 17, 12, 0, 0, 0, time.UTC)
	s.clock = func() time.Time { return s.now }
	s.c = newDirCache(newAccountant(0, 0), 5*time.Second, s.clock, metrics.NopRecorder{})
}

func (s *DirCacheTestSuite) advance(d time.Duration) { s.now = s.now.Add(d) }

func (s *DirCacheTestSuite) TestMiss() {
	_, hit := s.c.get("/d")
	s.Assert().False(hit)
}

func (s *DirCacheTestSuite) TestHitReturnsCopy() {
	entries := []backend.DirEntry{{Name: "a", Mode: 0o644, Ino: 1}, {Name: "b", Mode: 0o644, Ino: 2}}
	s.c.put("/d", entries)
	got, hit := s.c.get("/d")
	s.Require().True(hit)
	s.Require().Len(got, 2)
	got[0].Name = "MUTATED"
	got2, _ := s.c.get("/d")
	s.Assert().Equal("a", got2[0].Name, "cache must return defensive copies")
}

func (s *DirCacheTestSuite) TestPutCopiesInput() {
	entries := []backend.DirEntry{{Name: "a"}}
	s.c.put("/d", entries)
	entries[0].Name = "MUTATED_INPUT"
	got, _ := s.c.get("/d")
	s.Assert().Equal("a", got[0].Name, "put must copy the input slice so caller mutations are isolated")
}

func (s *DirCacheTestSuite) TestExpiry() {
	s.c.put("/d", []backend.DirEntry{{Name: "a"}})
	s.advance(6 * time.Second)
	_, hit := s.c.get("/d")
	s.Assert().False(hit)
}

func (s *DirCacheTestSuite) TestInvalidate() {
	s.c.put("/d", []backend.DirEntry{{Name: "a"}})
	s.c.invalidate("/d")
	_, hit := s.c.get("/d")
	s.Assert().False(hit)
}

func names(es []backend.DirEntry) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.Name
	}
	return out
}

func addEntry(name string, ino uint64) func([]backend.DirEntry) []backend.DirEntry {
	return func(es []backend.DirEntry) []backend.DirEntry {
		return withEntry(es, backend.DirEntry{Name: name, Ino: ino})
	}
}

func (s *DirCacheTestSuite) TestMutateAppliesEdit() {
	s.c.put("/d", []backend.DirEntry{{Name: "a"}})
	tok := s.c.editToken("/d")
	s.Require().True(s.c.mutate("/d", tok, always, addEntry("b", 2)))
	got, hit := s.c.get("/d")
	s.Require().True(hit)
	s.Assert().Equal([]string{"a", "b"}, names(got))
}

func (s *DirCacheTestSuite) TestMutateRefusedAfterInvalidate() {
	s.c.put("/d", []backend.DirEntry{{Name: "a"}})
	tok := s.c.editToken("/d")
	s.c.invalidate("/d")
	s.c.put("/d", []backend.DirEntry{{Name: "a"}}) // a refetch
	s.Assert().False(s.c.mutate("/d", tok, always, addEntry("b", 2)))
	got, _ := s.c.get("/d")
	s.Assert().Equal([]string{"a"}, names(got))
}

func (s *DirCacheTestSuite) TestMutateSiblingEditsBothApply() {
	s.c.put("/d", []backend.DirEntry{})
	tokA := s.c.editToken("/d")
	tokB := s.c.editToken("/d")
	s.Require().True(s.c.mutate("/d", tokA, always, addEntry("a", 1)))
	s.Require().True(s.c.mutate("/d", tokB, always, addEntry("b", 2)))
	got, _ := s.c.get("/d")
	s.Assert().Equal([]string{"a", "b"}, names(got))
}

func (s *DirCacheTestSuite) TestMutateRejectsInFlightFetch() {
	s.c.put("/d", []backend.DirEntry{{Name: "a"}})
	fetchTok := s.c.token("/d") // a ListDir sampled the server before the create
	tok := s.c.editToken("/d")
	s.Require().True(s.c.mutate("/d", tok, always, addEntry("b", 2)))
	s.c.putAtIf("/d", []backend.DirEntry{{Name: "a"}}, 0, fetchTok)
	got, _ := s.c.get("/d")
	s.Assert().Equal([]string{"a", "b"}, names(got))
}

func (s *DirCacheTestSuite) TestMutateMissingListingRefused() {
	tok := s.c.editToken("/d")
	s.Assert().False(s.c.mutate("/d", tok, always, addEntry("b", 2)))
	_, hit := s.c.get("/d")
	s.Assert().False(hit)
}

func (s *DirCacheTestSuite) TestMutateKeepsEpoch() {
	s.c.putAt("/d", []backend.DirEntry{{Name: "a"}}, 7)
	tok := s.c.editToken("/d")
	s.Require().True(s.c.mutate("/d", tok, always, addEntry("b", 2)))
	_, hit, stamp := s.c.lookup("/d")
	s.Require().True(hit)
	s.Assert().Equal(uint64(7), stamp)
}

func (s *DirCacheTestSuite) TestWithEntryReplacesSameName() {
	got := withEntry([]backend.DirEntry{{Name: "a", Ino: 1}}, backend.DirEntry{Name: "a", Ino: 2})
	s.Require().Len(got, 1)
	s.Assert().Equal(uint64(2), got[0].Ino)
}

func (s *DirCacheTestSuite) TestWithoutNameRemoves() {
	got := withoutName([]backend.DirEntry{{Name: "a"}, {Name: "b"}}, "a")
	s.Assert().Equal([]string{"b"}, names(got))
}

func always(uint64) bool { return true }

// TestMutateRefusedWhenEntryPredatesInvalidation: an invalidation that has
// bumped the gen but not yet deleted the memory entry (store.invalidateKey's
// order) must not let an edit token captured after the bumps edit — and so
// resurrect — the stale entry.
func (s *DirCacheTestSuite) TestMutateRefusedWhenEntryPredatesInvalidation() {
	s.c.put("/d", []backend.DirEntry{{Name: "a"}})
	s.c.gen.bump("/d") // invalidate(): bump, remover, bump ...
	s.c.gen.bump("/d") // ... memory delete still pending
	tok := s.c.editToken("/d")
	s.Assert().False(s.c.mutate("/d", tok, always, addEntry("b", 2)))
}

// TestMutateRefusedOnInvalidationDuringEdit: an invalidation landing after
// mutate's checks must refuse the edit, not be absorbed into it.
func (s *DirCacheTestSuite) TestMutateRefusedOnInvalidationDuringEdit() {
	s.c.put("/d", []backend.DirEntry{{Name: "a"}})
	tok := s.c.editToken("/d")
	s.c.testHookAfterCheck = func() { s.c.gen.bump("/d") }
	s.Assert().False(s.c.mutate("/d", tok, always, addEntry("b", 2)))
	got, _ := s.c.get("/d")
	s.Assert().NotContains(names(got), "b")
}

func (s *DirCacheTestSuite) TestMutateRefusedWhenNotServable() {
	s.c.putAt("/d", []backend.DirEntry{{Name: "a"}}, 3)
	tok := s.c.editToken("/d")
	s.Assert().False(s.c.mutate("/d", tok, func(e uint64) bool { return e == 4 }, addEntry("b", 2)))
}

func TestDirCacheTestSuite(t *testing.T) {
	suite.Run(t, new(DirCacheTestSuite))
}
