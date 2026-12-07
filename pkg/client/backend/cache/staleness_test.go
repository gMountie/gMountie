package cache

import (
	"context"
	"syscall"
	"testing"
	"time"

	iomocks "go.gmountie.dev/gmountie/internal/mocks/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
)

// StalenessSuite holds the regression tests for the default-on cache's
// stale-data bugs found in the 2026-12 review. Each test drives the exact
// sequence that used to serve stale bytes.
type StalenessSuite struct {
	suite.Suite
	inner *iomocks.MockFileSystemBackend
}

func (s *StalenessSuite) SetupTest() {
	s.inner = iomocks.NewMockFileSystemBackend(s.T())
	s.inner.EXPECT().Close().Return(nil).Maybe()
}

func (s *StalenessSuite) newBackend(p *persist.Persist) *cachedBackend {
	be := NewCachedBackend(s.inner, Config{
		SubscribeEnabled: true, // gating on; no client → stays unverified
		ChunkSizeBytes:   1024,
		AttrTTL:          time.Hour,
		DirTTL:           time.Hour,
		NegativeTTL:      time.Minute,
	}, p, nil, "", nil, nil).(*cachedBackend)
	s.T().Cleanup(func() { _ = be.Close() })
	return be
}

func (s *StalenessSuite) open(be *cachedBackend, path string) (backend.FileHandle, *iomocks.MockFileHandle) {
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	s.inner.EXPECT().Open(mock.Anything, path, mock.Anything).Return(innerH, proto.FsError_FS_OK).Once()
	h, st := be.Open(context.Background(), path, 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	return h, innerH
}

func fill(b byte) func(context.Context, backend.FileHandle, int64, []byte) (int, proto.FsError) {
	return func(_ context.Context, _ backend.FileHandle, _ int64, buf []byte) (int, proto.FsError) {
		for i := range buf {
			buf[i] = b
		}
		return len(buf), proto.FsError_FS_OK
	}
}

// TestChunkFromOtherVersionIsNotServed: a chunk cached under version 1 must not
// be served once the file's trusted version is 2 — even though no invalidation
// was ever delivered (missed Subscribe event across a disconnect, or a disk
// tier left from a previous mount).
func (s *StalenessSuite) TestChunkFromOtherVersionIsNotServed() {
	be := s.newBackend(nil)
	be.validity.markTrustAll()
	be.data.putGen("f", 0, []byte{1, 1, 1, 1}, be.data.currentGen("f"), 1)
	be.attr.putPositive("f", &backend.Attr{Version: 2, Size: 1024})
	h, innerH := s.open(be, "f")

	s.inner.EXPECT().Read(mock.Anything, innerH, int64(0), mock.Anything).RunAndReturn(fill(2)).Once()
	dest := make([]byte, 4)
	n, st := be.Read(context.Background(), h, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().Equal(4, n)
	s.Equal([]byte{2, 2, 2, 2}, dest, "version-1 chunk must not be served for a version-2 file")
}

// TestReconnectDoesNotTrustDiskTier: the first-heartbeat-trusts-everything bug.
// A chunk + attr persisted by a previous mount (version 1) while the server
// moved to version 2. After the Subscribe stream becomes live the attr must be
// revalidated, and the stale chunk dropped.
func (s *StalenessSuite) TestReconnectDoesNotTrustDiskTier() {
	p, err := persist.Open(persist.Options{Root: s.T().TempDir()})
	s.Require().NoError(err)
	be := s.newBackend(p)
	be.attr.putPositive("f", &backend.Attr{Version: 1, Size: 1024}) // unstamped == disk-loaded
	be.data.putGen("f", 0, []byte{1, 1, 1, 1}, be.data.currentGen("f"), 1)
	be.validity.markGlobalVerified() // first heartbeat

	h, innerH := s.open(be, "f")
	s.inner.EXPECT().GetAttrIfChanged(mock.Anything, "f", uint64(1)).
		Return(&backend.Attr{Version: 2, Size: 1024}, false, proto.FsError_FS_OK).Once()
	s.inner.EXPECT().Read(mock.Anything, innerH, int64(0), mock.Anything).RunAndReturn(fill(2)).Once()
	dest := make([]byte, 4)
	_, st := be.Read(context.Background(), h, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal([]byte{2, 2, 2, 2}, dest)
}

// TestShortTailChunkAfterGrowthIsNotEOF: a cached short (EOF) chunk must not
// end the read once the trusted size moved past it (a local extending write
// beyond the old tail invalidates only the chunks it touches).
func (s *StalenessSuite) TestShortTailChunkAfterGrowthIsNotEOF() {
	be := s.newBackend(nil)
	be.validity.markTrustAll()
	be.data.putGen("f", 0, []byte("old"), be.data.currentGen("f"), 7)
	be.attr.putPositive("f", &backend.Attr{Version: 7, Size: 1024}) // grew from 3 to 1024
	h, innerH := s.open(be, "f")

	s.inner.EXPECT().Read(mock.Anything, innerH, int64(0), mock.Anything).RunAndReturn(fill('x')).Once()
	dest := make([]byte, 10)
	n, st := be.Read(context.Background(), h, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(10, n, "stale short tail must not truncate the read at the old EOF")
}

// TestStaleSampleNotReinsertedAfterInvalidation: the #141 memory-tier residual.
// A read samples the server (capturing the generation), a concurrent
// invalidation lands, then the read inserts — the insert must be dropped.
func (s *StalenessSuite) TestStaleSampleNotReinsertedAfterInvalidation() {
	c := newDataCache(newAccountant(1<<20, 0), 1024, metrics.NopRecorder{})
	gen := c.currentGen("f") // reader captures before sampling
	c.invalidatePath("f")    // concurrent write/push invalidation
	c.putGen("f", 0, []byte("stale"), gen, 1)
	s.Nil(c.get("f", 0), "a pre-invalidation sample must not be re-inserted")

	c.putGen("f", 0, []byte("fresh"), c.currentGen("f"), 1)
	s.Equal([]byte("fresh"), c.get("f", 0))
}

// TestRenameOverClearsDiskChunks: rename-over (atomic save) used to clear only
// the memory tier; the replaced file's chunks stayed on disk and were served
// after memory eviction.
func (s *StalenessSuite) TestRenameOverClearsDiskChunks() {
	p, err := persist.Open(persist.Options{Root: s.T().TempDir()})
	s.Require().NoError(err)
	be := s.newBackend(p)
	be.data.putGen("a", 0, []byte("old"), be.data.currentGen("a"), 1)
	be.data.putGen("d/x", 0, []byte("sub"), be.data.currentGen("d/x"), 1)
	be.data.st.Close() // flush the async persist so the chunks are on disk
	_, ok, err := p.GetChunkRef("a", 0)
	s.Require().NoError(err)
	s.Require().True(ok, "precondition: chunk persisted")

	s.inner.EXPECT().Rename(mock.Anything, "tmp", "a", uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.inner.EXPECT().Rename(mock.Anything, "d", "e", uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, be.Rename(context.Background(), "tmp", "a", 0))
	s.Require().Equal(proto.FsError_FS_OK, be.Rename(context.Background(), "d", "e", 0))

	_, ok, err = p.GetChunkRef("a", 0)
	s.Require().NoError(err)
	s.False(ok, "rename target's disk chunks must be cleared")
	_, ok, err = p.GetChunkRef("d/x", 0)
	s.Require().NoError(err)
	s.False(ok, "renamed directory's descendant disk chunks must be cleared")
}

// TestTrustSurvivesMemoryEviction: an attr/listing trusted in the live epoch
// and then evicted from the memory tier (the LRU is shared with data chunks, so
// a large read evicts cold metadata) must reload trusted — no revalidation RPC.
func (s *StalenessSuite) TestTrustSurvivesMemoryEviction() {
	p, err := persist.Open(persist.Options{Root: s.T().TempDir()})
	s.Require().NoError(err)
	be := s.newBackend(p)
	be.validity.markGlobalVerified()
	s.inner.EXPECT().Stat(mock.Anything, "f").Return(&backend.Attr{Version: 5}, proto.FsError_FS_OK).Once()
	_, st := be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)

	be.attr.st.removeKey("f")                  // memory eviction; disk copy remains
	_, st = be.Stat(context.Background(), "f") // strict mock: no GetAttrIfChanged/Stat allowed
	s.Require().Equal(proto.FsError_FS_OK, st)

	be.validity.markGlobalUnverified() // a transition still forces revalidation
	be.attr.st.removeKey("f")
	s.inner.EXPECT().GetAttrIfChanged(mock.Anything, "f", uint64(5)).Return(nil, true, proto.FsError_FS_OK).Once()
	_, st = be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)
}

// TestFetchRacingInvalidationIsNotCached: a Stat that sampled the server
// before a push invalidation of the same path (event delivered while the RPC
// was in flight) must not insert its now-stale result — it would be served as
// trusted with no later event to heal it (found by the torture harness: a
// peer's append was never seen).
func (s *StalenessSuite) TestFetchRacingInvalidationIsNotCached() {
	be := s.newBackend(nil)
	be.validity.markGlobalVerified()
	s.inner.EXPECT().Stat(mock.Anything, "f").RunAndReturn(func(context.Context, string) (*backend.Attr, proto.FsError) {
		be.attr.invalidate("f") // the MUTATED event lands mid-RPC
		return &backend.Attr{Version: 1, Size: 10}, proto.FsError_FS_OK
	}).Once()
	a, st := be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(uint64(10), a.Size, "the caller still gets its answer")
	_, hit, _ := be.attr.get("f")
	s.False(hit, "a result sampled before an invalidation must not be cached")

	s.inner.EXPECT().Stat(mock.Anything, "f").Return(&backend.Attr{Version: 2, Size: 20}, proto.FsError_FS_OK).Once()
	a, st = be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(uint64(20), a.Size, "the next access refetches")
}

// TestDiskLoadRacingInvalidationIsNotPromoted: a lookup that misses memory
// right after an invalidation removed the entry, but reads the DISK copy
// before the invalidation's disk delete commits, must not promote that copy —
// it carries a persisted trust epoch and would be served as trusted forever
// (found by the torture harness: a peer's append was never seen).
func (s *StalenessSuite) TestDiskLoadRacingInvalidationIsNotPromoted() {
	p, err := persist.Open(persist.Options{Root: s.T().TempDir()})
	s.Require().NoError(err)
	be := s.newBackend(p)
	be.validity.markGlobalVerified()
	be.attr.putPositiveAt("f", &backend.Attr{Version: 1, Size: 1}, be.validity.currentEpoch())
	be.attr.st.removeKey("f") // memory gone, disk copy remains

	// Simulate the interleaving: the invalidation runs while the loader is
	// reading the disk tier (after the load started, before it returns).
	inner := be.attr.st.loader
	be.attr.st.loader = func(key string) (any, int, bool) {
		v, n, ok := inner(key)
		be.attr.invalidate(key)
		return v, n, ok
	}
	_, hit, _ := be.attr.get("f")
	s.False(hit, "a disk load that raced an invalidation must not be served")
	be.attr.st.loader = inner
	_, hit, _ = be.attr.get("f")
	s.False(hit, "and must not have been promoted")
}

// TestLookupDuringInvalidationDiskDeleteIsNotResurrected: a lookup that runs
// while an invalidation is deleting the disk copy must not leave the old entry
// in memory afterwards. With memory removed first, the lookup missed memory,
// loaded the not-yet-deleted disk copy and promoted it after the memory delete
// — trusted for good (found by the torture harness: a peer's append was never
// seen).
func (s *StalenessSuite) TestLookupDuringInvalidationDiskDeleteIsNotResurrected() {
	p, err := persist.Open(persist.Options{Root: s.T().TempDir()})
	s.Require().NoError(err)
	be := s.newBackend(p)
	be.validity.markGlobalVerified()
	be.attr.putPositiveAt("f", &backend.Attr{Version: 1, Size: 1}, be.validity.currentEpoch())

	remover := be.attr.st.remover
	be.attr.st.remover = func(key string) {
		_, _, _ = be.attr.get(key) // the concurrent lookup, mid-invalidation
		remover(key)
	}
	be.attr.invalidate("f")
	be.attr.st.remover = remover

	_, hit, _ := be.attr.get("f")
	s.False(hit, "the invalidated entry must not survive in either tier")
}

// TestListingRacingChildInvalidationDoesNotPrimeChild: a listing sampled
// before a push invalidation of one of its children must not prime that
// child's (older) attrs — the child's token has to predate the RPC (found by
// the torture harness: a peer's append was never seen).
func (s *StalenessSuite) TestListingRacingChildInvalidationDoesNotPrimeChild() {
	be := s.newBackend(nil)
	be.validity.markGlobalVerified()
	s.inner.EXPECT().ListDir(mock.Anything, "d").RunAndReturn(func(context.Context, string) ([]backend.DirEntryPlus, proto.FsError) {
		be.attr.invalidate("d/f") // MUTATED d/f lands mid-listing
		return []backend.DirEntryPlus{
			{DirEntry: backend.DirEntry{Name: "f", Mode: syscall.S_IFREG}, Attr: &backend.Attr{Version: 1, Size: 10}},
			{DirEntry: backend.DirEntry{Name: "g", Mode: syscall.S_IFREG}, Attr: &backend.Attr{Version: 1, Size: 5}},
		}, proto.FsError_FS_OK
	}).Once()
	_, st := be.ListDir(context.Background(), "d")
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit, _ := be.attr.get("d/f")
	s.False(hit, "the invalidated child must not be primed")
	_, hit, _ = be.attr.get("d/g")
	s.True(hit, "untouched children are still primed")
}

// TestMutationReplyRacingInvalidationIsNotCached: the attrs a mutation RPC
// returned must not be cached when a peer's change of the same path landed
// during the call — the reply may predate it.
func (s *StalenessSuite) TestMutationReplyRacingInvalidationIsNotCached() {
	be := s.newBackend(nil)
	be.validity.markGlobalVerified()
	s.inner.EXPECT().SetAttr(mock.Anything, "f", mock.Anything).RunAndReturn(func(context.Context, string, backend.SetAttrIn) (*backend.Attr, proto.FsError) {
		be.attr.invalidate("f") // the peer's MUTATED f lands mid-RPC
		return &backend.Attr{Version: 1, Size: 10}, proto.FsError_FS_OK
	}).Once()
	_, st := be.SetAttr(context.Background(), "f", backend.SetAttrIn{Valid: backend.FATTR_SIZE, Size: 10})
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit, _ := be.attr.get("f")
	s.False(hit, "a reply that raced an invalidation must not be cached")

	s.inner.EXPECT().Unlink(mock.Anything, "g").RunAndReturn(func(context.Context, string) proto.FsError {
		be.attr.invalidate("g") // the peer re-created g right after our unlink
		return proto.FsError_FS_OK
	}).Once()
	s.Require().Equal(proto.FsError_FS_OK, be.Unlink(context.Background(), "g"))
	_, hit, _ = be.attr.get("g")
	s.False(hit, "no negative entry over the peer's re-create")
}

func TestStalenessSuite(t *testing.T) {
	suite.Run(t, new(StalenessSuite))
}
