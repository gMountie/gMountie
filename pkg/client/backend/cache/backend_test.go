package cache

import (
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	iomocks "go.gmountie.dev/gmountie/internal/mocks/pkg/client/backend"
	metricsmocks "go.gmountie.dev/gmountie/internal/mocks/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
)

// CachedBackendTestSuite covers the per-op invalidation contract, plus
// read-path hit/miss/negative coverage.
type CachedBackendTestSuite struct {
	suite.Suite
	inner *iomocks.MockFileSystemBackend
	b     *cachedBackend
}

func (s *CachedBackendTestSuite) SetupTest() {
	s.inner = iomocks.NewMockFileSystemBackend(s.T())
	cb := NewCachedBackend(s.inner, Config{
		MemoryMaxBytes: 0, // no cap for these tests
		ChunkSizeBytes: 1024,
		AttrTTL:        5 * time.Second,
		DirTTL:         5 * time.Second,
		NegativeTTL:    2 * time.Second,
	}, nil, nil, "", nil, nil).(*cachedBackend)
	// Mark the tracker as globally verified so the existing invalidation-table
	// tests exercise pure cache hit/miss semantics without triggering the
	// validity-gating path. Tests that specifically target gating
	// (TestUnverified*) construct their own backend without this flip.
	cb.validity.markTrustAll()
	s.b = cb
}

// openCachedHandle is a tiny helper: registers an Open expectation on the
// inner mock returning a fresh MockFileHandle, then calls the cached
// backend's Open and returns both wrapper handle and inner mock handle.
func (s *CachedBackendTestSuite) openCachedHandle(path string) (backend.FileHandle, *iomocks.MockFileHandle) {
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	s.inner.EXPECT().Open(mock.Anything, path, mock.Anything).Return(innerH, proto.FsError_FS_OK).Once()
	// Reads pin the file's trusted attrs (version + size) before touching the
	// data cache. Prime a large, version-0 attr (matching data.put's version 0)
	// unless the test already cached one.
	if _, hit, _ := s.b.attr.get(path); !hit {
		s.b.attr.putPositive(path, &backend.Attr{Ino: 1, Size: 1 << 30})
	}
	h, st := s.b.Open(context.Background(), path, 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	return h, innerH
}

// --- Read path ---

func (s *CachedBackendTestSuite) TestStatHitAfterMiss() {
	s.inner.EXPECT().Stat(mock.Anything, "/x").Return(&backend.Attr{Ino: 1, Size: 10}, proto.FsError_FS_OK).Once()
	// Miss: hits inner.
	a, st := s.b.Stat(context.Background(), "/x")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(1), a.Ino)
	// Hit: inner NOT called (Once above proves this).
	a2, st2 := s.b.Stat(context.Background(), "/x")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Equal(uint64(1), a2.Ino)
}

func (s *CachedBackendTestSuite) TestStatCachesNegativeOnENOENT() {
	s.inner.EXPECT().Stat(mock.Anything, "/missing").Return(nil, proto.FsError_FS_ENOENT).Once()
	_, st := s.b.Stat(context.Background(), "/missing")
	s.Require().Equal(proto.FsError_FS_ENOENT, st)
	// Second call: cached negative, inner NOT called.
	_, st2 := s.b.Stat(context.Background(), "/missing")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st2)
}

func (s *CachedBackendTestSuite) TestLookupCachesPositiveOnSuccess() {
	s.inner.EXPECT().Lookup(mock.Anything, "/d", "child").
		Return(&backend.Attr{Ino: 7}, proto.FsError_FS_OK).Once()
	a, st := s.b.Lookup(context.Background(), "/d", "child")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(7), a.Ino)
	// Second call: hit, keyed on joined path. Inner NOT called.
	a2, st2 := s.b.Lookup(context.Background(), "/d", "child")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Equal(uint64(7), a2.Ino)
	// Verify cache keyed on joined path "/d/child".
	cached, hit, pos := s.b.attr.get("/d/child")
	s.Require().True(hit)
	s.Require().True(pos)
	s.Assert().Equal(uint64(7), cached.Ino)
}

func (s *CachedBackendTestSuite) TestLookupCachesNegativeOnENOENT() {
	s.inner.EXPECT().Lookup(mock.Anything, "/d", "nope").Return(nil, proto.FsError_FS_ENOENT).Once()
	_, st := s.b.Lookup(context.Background(), "/d", "nope")
	s.Require().Equal(proto.FsError_FS_ENOENT, st)
	// Cached negative.
	_, hit, pos := s.b.attr.get("/d/nope")
	s.Require().True(hit)
	s.Assert().False(pos)
	// Second call uses cache.
	_, st2 := s.b.Lookup(context.Background(), "/d", "nope")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st2)
}

func (s *CachedBackendTestSuite) TestListDirHitAfterMiss() {
	entries := []backend.DirEntryPlus{
		{DirEntry: backend.DirEntry{Name: "a"}},
		{DirEntry: backend.DirEntry{Name: "b"}},
	}
	s.inner.EXPECT().ListDir(mock.Anything, "/d").Return(entries, proto.FsError_FS_OK).Once()
	got, st := s.b.ListDir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Len(got, 2)
	// Second call: hit.
	got2, st2 := s.b.ListDir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Len(got2, 2)
	s.Assert().Equal("a", got2[0].Name)
}

// TestListDirPlusPrimesAttrCache is THE priming property of plus listings:
// after a ListDir whose entries carry attrs, a Stat on a listed child is
// served from the attr cache with ZERO backend calls — that's what makes the
// kernel's READDIRPLUS-driven per-child lookups free. The strict mock has
// only the single .Once() ListDir expectation, so any inner Stat would fail
// the test (absence proof).
func (s *CachedBackendTestSuite) TestListDirPlusPrimesAttrCache() {
	entries := []backend.DirEntryPlus{
		{
			DirEntry: backend.DirEntry{Name: "child", Ino: 7, Mode: 0o100644},
			Attr:     &backend.Attr{Ino: 7, Size: 42, Mode: 0o100644},
		},
	}
	s.inner.EXPECT().ListDir(mock.Anything, "/d").Return(entries, proto.FsError_FS_OK).Once()
	_, st := s.b.ListDir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st)

	a, st2 := s.b.Stat(context.Background(), "/d/child")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Require().NotNil(a)
	s.Assert().Equal(uint64(7), a.Ino)
	s.Assert().Equal(uint64(42), a.Size)

	// Lookup is keyed on the same joined path — also a zero-RPC hit.
	a2, st3 := s.b.Lookup(context.Background(), "/d", "child")
	s.Require().Equal(proto.FsError_FS_OK, st3)
	s.Assert().Equal(uint64(7), a2.Ino)
}

// TestListDirNilAttrEntriesDoNotPrime: an entry without attrs (plus
// disabled, or the per-entry stat failed server-side) must NOT prime the
// attr cache — a later Stat goes to the backend.
func (s *CachedBackendTestSuite) TestListDirNilAttrEntriesDoNotPrime() {
	entries := []backend.DirEntryPlus{{DirEntry: backend.DirEntry{Name: "noattr", Ino: 8}}}
	s.inner.EXPECT().ListDir(mock.Anything, "/d").Return(entries, proto.FsError_FS_OK).Once()
	_, st := s.b.ListDir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st)

	s.inner.EXPECT().Stat(mock.Anything, "/d/noattr").
		Return(&backend.Attr{Ino: 8}, proto.FsError_FS_OK).Once()
	a, st2 := s.b.Stat(context.Background(), "/d/noattr")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Equal(uint64(8), a.Ino)
}

func (s *CachedBackendTestSuite) TestReadFromCacheChunk() {
	// Cache chunk 0 of /f: 1024 bytes.
	chunk := make([]byte, 1024)
	for i := range chunk {
		chunk[i] = byte(i % 251)
	}
	s.b.data.put("/f", 0, chunk)
	// No inner.EXPECT().Read — we expect a cache hit.
	h, _ := s.openCachedHandle("/f")

	dest := make([]byte, 100)
	n, st := s.b.Read(context.Background(), h, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(100, n)
	s.Assert().Equal(chunk[:100], dest)
}

func (s *CachedBackendTestSuite) TestReadFetchesAndCachesOnMiss() {
	h, innerH := s.openCachedHandle("/f")
	// Inner.Read called ONCE for chunk 0; returns 1024 bytes.
	s.inner.EXPECT().Read(mock.Anything, innerH, int64(0), mock.MatchedBy(func(b []byte) bool { return len(b) == 1024 })).
		RunAndReturn(func(_ context.Context, _ backend.FileHandle, _ int64, buf []byte) (int, proto.FsError) {
			for i := range buf {
				buf[i] = byte(i % 251)
			}
			return 1024, proto.FsError_FS_OK
		}).Once()

	dest := make([]byte, 100)
	n, st := s.b.Read(context.Background(), h, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(100, n)

	// Second read of same range: cache hit, inner.Read NOT called again
	// (mock's Once would fail).
	dest2 := make([]byte, 100)
	n2, st2 := s.b.Read(context.Background(), h, 0, dest2)
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Equal(100, n2)
	s.Assert().Equal(dest, dest2)
}

// fillReturn fills buf with deterministic bytes and reports a full read.
func fillReturn(_ context.Context, _ backend.FileHandle, _ int64, buf []byte) (int, proto.FsError) {
	for i := range buf {
		buf[i] = byte(i % 251)
	}
	return len(buf), proto.FsError_FS_OK
}

// TestSequentialReadOverReadsSpan is the WAN readahead-defeat fix: once a read
// stream is detected sequential (after prefetchSeqThreshold), a miss fetches a
// whole span of chunks in ONE inner Read RPC, and the upcoming sequential reads
// are served from cache (no further inner.Read). The .Once() expectations fail
// if the cache instead issues a per-chunk RPC.
func (s *CachedBackendTestSuite) TestSequentialReadOverReadsSpan() {
	h, innerH := s.openCachedHandle("/seq")
	const cs = 1024
	// Reads below the threshold: single-chunk fetches.
	for i := 0; i < prefetchSeqThreshold-1; i++ {
		s.inner.EXPECT().Read(mock.Anything, innerH, int64(i*cs),
			mock.MatchedBy(func(b []byte) bool { return len(b) == cs })).
			RunAndReturn(fillReturn).Once()
	}
	// The threshold-hitting read over-reads exactly one span in one RPC.
	thIdx := prefetchSeqThreshold - 1
	span := prefetchSpanChunks
	s.inner.EXPECT().Read(mock.Anything, innerH, int64(thIdx*cs),
		mock.MatchedBy(func(b []byte) bool { return len(b) == span*cs })).
		RunAndReturn(fillReturn).Once()

	// Drive a sequential stream over the whole over-read span. Only the calls
	// expected above may reach inner; the span-covered chunks must hit cache.
	for i := 0; i < thIdx+span; i++ {
		dest := make([]byte, cs)
		n, st := s.b.Read(context.Background(), h, int64(i*cs), dest)
		s.Require().Equal(proto.FsError_FS_OK, st)
		s.Require().Equal(cs, n)
	}
}

// TestConcurrentReadsShareAFetch: the kernel reads ahead in parallel pieces of a
// chunk. On a slow line each of them fetched the whole chunk.
func (s *CachedBackendTestSuite) TestConcurrentReadsShareAFetch() {
	h, innerH := s.openCachedHandle("/par")
	const cs = 1024
	s.inner.EXPECT().Read(mock.Anything, innerH, int64(0), mock.Anything).
		RunAndReturn(func(ctx context.Context, fh backend.FileHandle, off int64, dest []byte) (int, proto.FsError) {
			time.Sleep(100 * time.Millisecond)
			return fillReturn(ctx, fh, off, dest)
		}).Once()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			n, st := s.b.Read(context.Background(), h, int64(i*cs/8), make([]byte, cs/8))
			s.Equal(proto.FsError_FS_OK, st)
			s.Equal(cs/8, n)
		})
	}
	wg.Wait()
}

// TestFetchesDontOverlap: a span stops where another fetch starts, and the end
// of one fetch does not hide the others.
func (s *CachedBackendTestSuite) TestFetchesDontOverlap() {
	h := newCachedHandle(nil, "f")
	_, late := h.claimFetch(5, 4)
	_, early := h.claimFetch(2, 16)
	s.Equal([]int{2, 5}, []int{early.start, early.end})
	h.finishFetch(early, proto.FsError_FS_OK)
	running, own := h.claimFetch(8, 1)
	s.Same(late, running)
	s.Nil(own)
}

// TestSpanFollowsTheLine: on a slow line a sequential reader must not wait for
// 16 chunks before it gets the first, and a fast one goes back to full spans.
func (s *CachedBackendTestSuite) TestSpanFollowsTheLine() {
	const mib = 1 << 20
	span := &spanSize{}
	s.Equal(prefetchSpanChunks, span.chunks(mib), "nothing measured yet")
	span.measured(16*mib, 64*time.Second, mib)
	s.Equal(1, span.chunks(mib))
	span.measured(1*mib, 800*time.Millisecond, mib) // 10 Mbit/s
	s.Equal(5, span.chunks(mib))
	span.measured(100, time.Second, mib) // the end of a file says nothing
	s.Equal(5, span.chunks(mib))
	span.measured(5*mib, 100*time.Millisecond, mib)
	s.Equal(prefetchSpanChunks, span.chunks(mib))
}

// TestRandomReadDoesNotOverRead guards the gating: non-sequential reads must NOT
// over-read (else random access amplifies bandwidth W×). Each miss fetches one
// chunk; MatchedBy(len==cs) fails if a span read is issued.
func (s *CachedBackendTestSuite) TestRandomReadDoesNotOverRead() {
	h, innerH := s.openCachedHandle("/rand")
	const cs = 1024
	for _, ci := range []int{0, 5, 2, 9} {
		s.inner.EXPECT().Read(mock.Anything, innerH, int64(ci*cs),
			mock.MatchedBy(func(b []byte) bool { return len(b) == cs })).
			RunAndReturn(fillReturn).Once()
	}
	for _, ci := range []int{0, 5, 2, 9} {
		dest := make([]byte, cs)
		n, st := s.b.Read(context.Background(), h, int64(ci*cs), dest)
		s.Require().Equal(proto.FsError_FS_OK, st)
		s.Require().Equal(cs, n)
	}
}

func (s *CachedBackendTestSuite) TestReadHandlesEOFMidStream() {
	// File is shorter than a chunk — inner returns 500 bytes for a 1024-byte
	// read request. The cached backend should propagate that as a short
	// read of 500 without padding or looping forever.
	s.b.attr.putPositive("/short", &backend.Attr{Ino: 1, Size: 500})
	h, innerH := s.openCachedHandle("/short")
	s.inner.EXPECT().Read(mock.Anything, innerH, int64(0), mock.Anything).
		RunAndReturn(func(_ context.Context, _ backend.FileHandle, _ int64, buf []byte) (int, proto.FsError) {
			for i := 0; i < 500; i++ {
				buf[i] = byte(i)
			}
			return 500, proto.FsError_FS_OK
		}).Once()

	dest := make([]byte, 1024)
	n, st := s.b.Read(context.Background(), h, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(500, n)

	// Second read at offset 0 hits cache (no second inner.Read).
	dest2 := make([]byte, 1024)
	n2, st2 := s.b.Read(context.Background(), h, 0, dest2)
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Equal(500, n2)
}

func (s *CachedBackendTestSuite) TestReadAcrossChunkBoundaryFromCache() {
	// Regression: a Read whose destination spans more than one chunk must
	// continue past the chunk boundary when the chunk is full-sized. The
	// earlier early-return on "filled this chunk" treated a full chunk as
	// EOF, truncating reads of multi-chunk files to a single chunk.
	chunk0 := make([]byte, 1024)
	chunk1 := make([]byte, 1024)
	for i := range chunk0 {
		chunk0[i] = byte(i % 251)
		chunk1[i] = byte((i + 100) % 251)
	}
	s.b.data.put("/f", 0, chunk0)
	s.b.data.put("/f", 1, chunk1)
	h, _ := s.openCachedHandle("/f")

	dest := make([]byte, 2048)
	n, st := s.b.Read(context.Background(), h, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(2048, n, "Read spanning two full chunks must return both")
	s.Assert().Equal(chunk0, dest[:1024])
	s.Assert().Equal(chunk1, dest[1024:])
}

func (s *CachedBackendTestSuite) TestReadAcrossChunkBoundaryOnMiss() {
	// Same regression on the miss path: when inner.Read returns a full
	// chunk-sized response, we must NOT treat that as EOF; we must
	// continue to the next chunk to satisfy the rest of dest.
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Read(mock.Anything, innerH, int64(0), mock.MatchedBy(func(b []byte) bool { return len(b) == 1024 })).
		RunAndReturn(func(_ context.Context, _ backend.FileHandle, _ int64, buf []byte) (int, proto.FsError) {
			for i := range buf {
				buf[i] = 0xAA
			}
			return 1024, proto.FsError_FS_OK
		}).Once()
	s.inner.EXPECT().Read(mock.Anything, innerH, int64(1024), mock.MatchedBy(func(b []byte) bool { return len(b) == 1024 })).
		RunAndReturn(func(_ context.Context, _ backend.FileHandle, _ int64, buf []byte) (int, proto.FsError) {
			for i := range buf {
				buf[i] = 0xBB
			}
			return 1024, proto.FsError_FS_OK
		}).Once()

	dest := make([]byte, 2048)
	n, st := s.b.Read(context.Background(), h, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(2048, n, "Read spanning two chunks on miss must fetch both")
	for i := 0; i < 1024; i++ {
		s.Require().Equal(byte(0xAA), dest[i])
	}
	for i := 1024; i < 2048; i++ {
		s.Require().Equal(byte(0xBB), dest[i])
	}
}

// --- Invalidation table ---

func (s *CachedBackendTestSuite) TestWriteUpdatesAttrAndInvalidatesData() {
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1, Size: 100})
	s.b.data.put("/f", 0, []byte("OLD-CONTENT"))
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Write(mock.Anything, innerH, int64(0), mock.Anything).
		Return(uint32(4), proto.FsError_FS_OK).Once()
	_, st := s.b.Write(context.Background(), h, 0, []byte("NEW!"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	// Data range invalidated (a later read re-fetches):
	s.Assert().Nil(s.b.data.get("/f", 0))
	// Attr is NOT evicted — optimistically kept and stamped verified so the
	// GetAttr macOS fires after the write is served from cache, not a RPC.
	a, hit, pos := s.b.attr.get("/f")
	s.Require().True(hit)
	s.Require().True(pos)
	s.Assert().Equal(uint64(100), a.Size, "in-file write keeps the larger cached size")
	_, _, _, stamp := s.b.attr.lookup("/f")
	s.Assert().Equal(s.b.validity.currentEpoch(), stamp, "write stamps the attr with the current epoch")
}

func (s *CachedBackendTestSuite) TestWriteGrowsCachedSize() {
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1, Size: 100})
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Write(mock.Anything, innerH, int64(100), mock.Anything).
		Return(uint32(50), proto.FsError_FS_OK).Once()
	_, st := s.b.Write(context.Background(), h, 100, make([]byte, 50))
	s.Require().Equal(proto.FsError_FS_OK, st)
	a, hit, _ := s.b.attr.get("/f")
	s.Require().True(hit)
	s.Assert().Equal(uint64(150), a.Size, "append bumps cached size to off+n (acknowledged bytes)")
}

func (s *CachedBackendTestSuite) TestReleaseKeepsAttrForRevalidation() {
	// Release must NOT evict the written file's attr: on a cold restart the
	// persisted (optimistic, pre-write-version) attr must still be a hit so the
	// next Stat runs GetAttrIfChanged and invalidates stale data on a version
	// mismatch. Evicting here made restart serve stale chunks (regression in
	// e2e TestRestartRevalidatesAfterMutation).
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1, Size: 100})
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Write(mock.Anything, innerH, int64(0), mock.Anything).
		Return(uint32(4), proto.FsError_FS_OK).Once()
	s.inner.EXPECT().Release(mock.Anything, innerH).Return(proto.FsError_FS_OK).Once()
	_, _ = s.b.Write(context.Background(), h, 0, []byte("NEW!"))
	s.b.Release(context.Background(), h)
	_, hit, _ := s.b.attr.get("/f")
	s.Assert().True(hit, "attr must survive Release so a cold restart can revalidate")
}

func (s *CachedBackendTestSuite) TestWriteOnlyInvalidatesOverlappingChunks() {
	// Pre-populate chunks 0, 1, 2. Write at chunk 1 boundary covering
	// only chunk 1. Chunks 0 and 2 must remain intact.
	s.b.data.put("/f", 0, make([]byte, 1024))
	s.b.data.put("/f", 1, make([]byte, 1024))
	s.b.data.put("/f", 2, make([]byte, 1024))
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Write(mock.Anything, innerH, int64(1024), mock.Anything).
		Return(uint32(100), proto.FsError_FS_OK).Once()
	_, st := s.b.Write(context.Background(), h, 1024, make([]byte, 100))
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().NotNil(s.b.data.get("/f", 0))
	s.Assert().Nil(s.b.data.get("/f", 1))
	s.Assert().NotNil(s.b.data.get("/f", 2))
}

// TestCreateBumpsParentDirAndDropsNegative: #158 — the parent dir LISTING is
// still invalidated (the new child must appear on the next readdir), but the
// parent ATTR is refreshed in place (mtime/ctime bumped) rather than evicted,
// so the kernel's ancestor permission checks + the app's dir stats keep hitting
// cache instead of taking a full GetAttr per created child. Identity
// (Ino/mode/uid/gid) is preserved.
func (s *CachedBackendTestSuite) TestCreateBumpsParentDirAndDropsNegative() {
	// Prior negative-cached attr at the create path; cached parent listing + attr.
	s.b.attr.putNegative("/d/new")
	s.b.attr.putPositive("/d", &backend.Attr{Ino: 1, Mtime: 1000})
	s.b.dir.put("/d", []backend.DirEntry{{Name: "x"}})
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	s.inner.EXPECT().Create(mock.Anything, "/d", "new", mock.Anything, mock.Anything).
		Return(innerH, nil, proto.FsError_FS_OK).Once()
	h, a, st := s.b.Create(context.Background(), "/d", "new", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Nil(a)
	s.Assert().NotNil(h)
	// Parent dir listing invalidated.
	_, dirHit := s.b.dir.get("/d")
	s.Assert().False(dirHit)
	// Parent attr KEPT (not evicted) with identity preserved and mtime advanced.
	pa, parentHit, pos := s.b.attr.get("/d")
	s.Require().True(parentHit)
	s.Require().True(pos)
	s.Assert().Equal(uint64(1), pa.Ino)
	s.Assert().Greater(pa.Mtime, uint64(1000))
	// Negative attr for the new path dropped.
	_, hit, _ := s.b.attr.get("/d/new")
	s.Assert().False(hit)
}

func (s *CachedBackendTestSuite) TestCreatePopulatesPositiveAttrIfBackendReturns() {
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	returnedAttr := &backend.Attr{Ino: 42, Size: 0, Mode: 0o100644}
	s.inner.EXPECT().Create(mock.Anything, "/d", "new", mock.Anything, mock.Anything).
		Return(innerH, returnedAttr, proto.FsError_FS_OK).Once()
	_, a, st := s.b.Create(context.Background(), "/d", "new", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(42), a.Ino)
	// Positive attr populated for joined path.
	cached, hit, pos := s.b.attr.get("/d/new")
	s.Require().True(hit)
	s.Require().True(pos)
	s.Assert().Equal(uint64(42), cached.Ino)
}

func (s *CachedBackendTestSuite) TestMkdirInvalidatesParentAndDropsNegative() {
	s.b.attr.putNegative("/d")
	s.b.attr.putPositive("", &backend.Attr{Ino: 1}) // parent attr cached
	s.b.dir.put("", []backend.DirEntry{})
	// nil reply attrs (server's post-create stat failed): nothing is primed.
	s.inner.EXPECT().Mkdir(mock.Anything, "/d", mock.Anything).Return(nil, proto.FsError_FS_OK).Once()
	a, st := s.b.Mkdir(context.Background(), "/d", 0o755)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Nil(a)
	_, hit, _ := s.b.attr.get("/d")
	s.Assert().False(hit) // negative dropped
	_, parentHit, _ := s.b.attr.get("")
	s.Assert().False(parentHit) // parent attr invalidated
	_, dirHit := s.b.dir.get("")
	s.Assert().False(dirHit) // parent dir invalidated
}

// TestMkdirPrimesAttrCacheFromReply: the reply attrs prime the attr cache
// (like Create), so the kernel's immediate Getattr on the new dir is a
// zero-RPC hit — no inner Stat expectation registered (absence proof).
func (s *CachedBackendTestSuite) TestMkdirPrimesAttrCacheFromReply() {
	returned := &backend.Attr{Ino: 21, Mode: 0o40755}
	s.inner.EXPECT().Mkdir(mock.Anything, "/d", mock.Anything).Return(returned, proto.FsError_FS_OK).Once()
	a, st := s.b.Mkdir(context.Background(), "/d", 0o755)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().NotNil(a)

	cached, st2 := s.b.Stat(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Equal(uint64(21), cached.Ino)
}

// TestSymlinkBumpsParentAndPrimes: #158 — the parent listing gains the link in
// place (dir-completeness) and the parent attr is refreshed in place (symlink create doesn't
// change parent nlink), and the reply attrs prime the link's attr entry — a
// follow-up Stat is a zero-RPC hit (absence proof via the strict mock).
func (s *CachedBackendTestSuite) TestSymlinkBumpsParentAndPrimes() {
	s.b.attr.putPositive("/d", &backend.Attr{Ino: 1, Mtime: 1000}) // parent attr cached
	s.b.dir.put("/d", []backend.DirEntry{})
	returned := &backend.Attr{Ino: 31, Mode: 0o120777}
	s.inner.EXPECT().Symlink(mock.Anything, "/target", "/d/lnk").Return(returned, proto.FsError_FS_OK).Once()
	a, st := s.b.Symlink(context.Background(), "/target", "/d/lnk")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().NotNil(a)

	pa, parentHit, _ := s.b.attr.get("/d")
	s.Require().True(parentHit) // parent attr kept (bumped, not evicted)
	s.Assert().Greater(pa.Mtime, uint64(1000))
	listing, dirHit := s.b.dir.get("/d")
	s.Require().True(dirHit) // parent listing edited in place, not dropped
	s.Assert().Equal([]backend.DirEntry{{Name: "lnk", Ino: 31, Mode: 0o120777}}, listing)

	cached, st2 := s.b.Stat(context.Background(), "/d/lnk")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Equal(uint64(31), cached.Ino)
}

// TestSymlinkNilAttrsJustInvalidates: nil reply attrs leave the link's attr
// entry invalidated (any stale negative dropped), so the next Stat refetches.
func (s *CachedBackendTestSuite) TestSymlinkNilAttrsJustInvalidates() {
	s.b.attr.putNegative("/d/lnk") // prior failed Lookup
	s.inner.EXPECT().Symlink(mock.Anything, "/target", "/d/lnk").Return(nil, proto.FsError_FS_OK).Once()
	a, st := s.b.Symlink(context.Background(), "/target", "/d/lnk")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Nil(a)
	_, hit, _ := s.b.attr.get("/d/lnk")
	s.Assert().False(hit, "negative entry dropped, nothing primed")
}

func (s *CachedBackendTestSuite) TestRmdirInvalidatesAndNegativesPath() {
	s.b.attr.putPositive("/d", &backend.Attr{Ino: 1})
	s.b.dir.put("/d", []backend.DirEntry{})
	s.b.dir.put("", []backend.DirEntry{{Name: "d"}})
	s.inner.EXPECT().Rmdir(mock.Anything, "/d").Return(proto.FsError_FS_OK).Once()
	st := s.b.Rmdir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st)
	// Negative-cached.
	_, hit, pos := s.b.attr.get("/d")
	s.Require().True(hit)
	s.Assert().False(pos)
	// Own dir listing dropped.
	_, dirHit := s.b.dir.get("/d")
	s.Assert().False(dirHit)
	// Parent listing edited in place: d removed.
	parentListing, parentDirHit := s.b.dir.get("")
	s.Require().True(parentDirHit)
	s.Assert().Empty(parentListing)
}

func (s *CachedBackendTestSuite) TestRmdirInvalidatesParentAttr() {
	s.b.attr.putPositive("", &backend.Attr{Ino: 1}) // parent attr cached
	s.inner.EXPECT().Rmdir(mock.Anything, "/d").Return(proto.FsError_FS_OK).Once()
	st := s.b.Rmdir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st)
	// Rmdir removes a dir entry, bumping the parent's mtime — parent attr
	// must be invalidated so the originating client doesn't serve stale mtime.
	_, parentHit, _ := s.b.attr.get("")
	s.Assert().False(parentHit, "parent attr must be invalidated on Rmdir")
}

func (s *CachedBackendTestSuite) TestUnlinkInvalidatesAndNegativesPath() {
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1})
	s.b.data.put("/f", 0, []byte("c"))
	s.b.dir.put("", []backend.DirEntry{{Name: "f"}})
	s.inner.EXPECT().Unlink(mock.Anything, "/f").Return(proto.FsError_FS_OK).Once()
	st := s.b.Unlink(context.Background(), "/f")
	s.Require().Equal(proto.FsError_FS_OK, st)
	// Negative attr cached for /f.
	_, hit, pos := s.b.attr.get("/f")
	s.Require().True(hit)
	s.Assert().False(pos)
	// Data dropped.
	s.Assert().Nil(s.b.data.get("/f", 0))
	// Parent listing edited in place: f removed.
	listing, dirHit := s.b.dir.get("")
	s.Require().True(dirHit)
	s.Assert().Empty(listing)
}

// TestUnlinkRefreshesParentAttr: the parent's mtime moves, without a round trip
// per deleted file.
func (s *CachedBackendTestSuite) TestUnlinkRefreshesParentAttr() {
	s.b.attr.putPositive("", &backend.Attr{Ino: 1, Mode: syscall.S_IFDIR | 0o755, Nlink: 4})
	s.inner.EXPECT().Unlink(mock.Anything, "/f").Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Unlink(context.Background(), "/f"))
	a, _, pos := s.b.attr.get("")
	s.Require().True(pos)
	s.InDelta(time.Now().Unix(), a.Mtime, 5)
	s.Equal(uint32(4), a.Nlink)
}

// inodeHandle is a leaf handle that knows its inode, as the transport's does.
type inodeHandle struct{ ino uint64 }

func (inodeHandle) Path() string                 { return "/f" }
func (h inodeHandle) Unwrap() backend.FileHandle { return h }
func (h inodeHandle) FileID() backend.FileID     { return backend.FileID{Ino: h.ino} }

// TestReplacedFileBypassesCache: another client replaced /f while it was open
// here. The old file's bytes must not be cached as the new file's, nor the new
// file's served to the old handle, nor a write to the old one grow the new one.
func (s *CachedBackendTestSuite) TestReplacedFileBypassesCache() {
	ctx := context.Background()
	old := inodeHandle{ino: 1}
	s.inner.EXPECT().Open(mock.Anything, "/f", mock.Anything).Return(old, proto.FsError_FS_OK).Once()
	h, st := s.b.Open(ctx, "/f", 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 2, Size: 3, Version: 9})
	s.b.data.putGen("/f", 0, []byte("new"), s.b.data.currentGen("/f"), 9)

	s.inner.EXPECT().Read(mock.Anything, old, int64(0), mock.Anything).
		RunAndReturn(func(_ context.Context, _ backend.FileHandle, _ int64, dest []byte) (int, proto.FsError) {
			return copy(dest, "old"), proto.FsError_FS_OK
		}).Once()
	buf := make([]byte, 3)
	n, st := s.b.Read(ctx, h, 0, buf)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal("old", string(buf[:n]))
	s.Equal("new", string(s.b.data.get("/f", 0)))

	s.inner.EXPECT().Write(mock.Anything, old, int64(0), mock.Anything).Return(uint32(10), proto.FsError_FS_OK).Once()
	_, st = s.b.Write(ctx, h, 0, make([]byte, 10))
	s.Require().Equal(proto.FsError_FS_OK, st)
	a, _, _ := s.b.attr.get("/f")
	s.Require().NotNil(a)
	s.Equal(uint64(3), a.Size)
}

// openedHandle also knows the attributes the open's reply carried.
type openedHandle struct {
	inodeHandle
	attr *backend.Attr
}

func (h openedHandle) Unwrap() backend.FileHandle { return h }
func (h openedHandle) OpenedAttr() *backend.Attr  { return h.attr }

// TestOpenRefreshesAttrs: an open tells the file's size as it is now. A cached
// older one would cut the new contents.
func (s *CachedBackendTestSuite) TestOpenRefreshesAttrs() {
	ctx := context.Background()
	open := func(a *backend.Attr, meanwhile func()) {
		s.inner.EXPECT().Open(mock.Anything, "/f", mock.Anything).
			RunAndReturn(func(context.Context, string, uint32) (backend.FileHandle, proto.FsError) {
				meanwhile()
				return openedHandle{inodeHandle{ino: 1}, a}, proto.FsError_FS_OK
			}).Once()
		_, st := s.b.Open(ctx, "/f", 0)
		s.Require().Equal(proto.FsError_FS_OK, st)
	}
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1, Nlink: 1, Size: 3, Version: 1})
	open(&backend.Attr{Ino: 1, Nlink: 1, Size: 10, Version: 2}, func() {})
	a, _, _ := s.b.attr.get("/f")
	s.Require().NotNil(a)
	s.Equal(uint64(10), a.Size)

	open(nil, func() {}) // the transport does not know
	a, _, _ = s.b.attr.get("/f")
	s.Require().NotNil(a)
	s.Equal(uint64(10), a.Size)

	// The news of a later change overtook the reply.
	open(&backend.Attr{Ino: 1, Nlink: 1, Size: 20, Version: 3}, func() { s.b.InvalidatePath("/f") })
	_, hit, _ := s.b.attr.get("/f")
	s.False(hit)
}

// TestOpenOfAReplacedFileDropsTheOldOne: the old file's contents must go too,
// although the open brings the new file's attributes.
func (s *CachedBackendTestSuite) TestOpenOfAReplacedFileDropsTheOldOne() {
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1, Nlink: 1, Size: 3, Version: 1})
	s.b.data.put("/f", 0, []byte("old"))
	h := openedHandle{inodeHandle{ino: 2}, &backend.Attr{Ino: 2, Nlink: 1, Size: 3, Version: 1}}
	s.inner.EXPECT().Open(mock.Anything, "/f", mock.Anything).Return(h, proto.FsError_FS_OK).Once()
	_, st := s.b.Open(context.Background(), "/f", 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Nil(s.b.data.get("/f", 0))
}

// TestFailedWriteDropsCache: part of the data may have reached the server.
func (s *CachedBackendTestSuite) TestFailedWriteDropsCache() {
	h, _ := s.openCachedHandle("/f")
	s.b.data.put("/f", 0, []byte("DATA"))
	s.inner.EXPECT().Write(mock.Anything, mock.Anything, int64(0), mock.Anything).Return(uint32(0), proto.FsError_FS_ENOSPC).Once()
	_, st := s.b.Write(context.Background(), h, 0, make([]byte, 10))
	s.Require().Equal(proto.FsError_FS_ENOSPC, st)
	_, hit, _ := s.b.attr.get("/f")
	s.False(hit)
	s.Nil(s.b.data.get("/f", 0))
}

func (s *CachedBackendTestSuite) TestRenameInvalidatesBothPaths() {
	s.b.attr.putPositive("/a", &backend.Attr{Ino: 1})
	s.b.attr.putPositive("/b", &backend.Attr{Ino: 2})
	s.b.data.put("/a", 0, []byte("aa"))
	s.b.data.put("/b", 0, []byte("bb"))
	s.b.dir.put("", []backend.DirEntry{})
	s.inner.EXPECT().Rename(mock.Anything, "/a", "/b", uint32(0)).Return(proto.FsError_FS_OK).Once()
	st := s.b.Rename(context.Background(), "/a", "/b", 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	// /a now negative-cached.
	_, hitA, posA := s.b.attr.get("/a")
	s.Require().True(hitA)
	s.Assert().False(posA)
	// /b's prior cached attr cleared.
	_, hitB, _ := s.b.attr.get("/b")
	s.Assert().False(hitB)
	// Data on both dropped.
	s.Assert().Nil(s.b.data.get("/a", 0))
	s.Assert().Nil(s.b.data.get("/b", 0))
	// Source /a not in the cached parent listing: its Ino/Mode are unknown, so
	// the listing can't gain /b and is dropped.
	_, dirHit := s.b.dir.get("")
	s.Assert().False(dirHit)
}

func (s *CachedBackendTestSuite) TestRenameInvalidatesOldParentAttr() {
	// Rename from "src/a" to "src/b" (same parent): old-parent attr must be
	// invalidated because the rename changes the parent directory's mtime.
	s.b.attr.putPositive("src", &backend.Attr{Ino: 10})
	s.inner.EXPECT().Rename(mock.Anything, "src/a", "src/b", uint32(0)).Return(proto.FsError_FS_OK).Once()
	st := s.b.Rename(context.Background(), "src/a", "src/b", 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, oldParentHit, _ := s.b.attr.get("src")
	s.Assert().False(oldParentHit, "old parent attr must be invalidated on Rename")
}

func (s *CachedBackendTestSuite) TestRenameInvalidatesNewParentAttr() {
	// Rename across directories: new-parent attr must also be invalidated.
	s.b.attr.putPositive("dst", &backend.Attr{Ino: 20})
	s.inner.EXPECT().Rename(mock.Anything, "src/a", "dst/a", uint32(0)).Return(proto.FsError_FS_OK).Once()
	st := s.b.Rename(context.Background(), "src/a", "dst/a", 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, newParentHit, _ := s.b.attr.get("dst")
	s.Assert().False(newParentHit, "new parent attr must be invalidated on Rename")
}

// TestSetAttrWithSizeInvalidatesDataAndPrimesAttr: FATTR_SIZE means truncate
// — every cached chunk's relationship to the new length is suspect (same
// conservatism as Truncate), and the attr cache is re-primed from the
// reply's final attrs (no extra Stat RTT to refill).
func (s *CachedBackendTestSuite) TestSetAttrWithSizeInvalidatesDataAndPrimesAttr() {
	s.b.data.put("/f", 0, make([]byte, 1024))
	s.b.data.put("/f", 1, make([]byte, 1024))
	s.b.attr.putPositive("/f", &backend.Attr{Size: 2048, Mode: 0o644})
	in := backend.SetAttrIn{Valid: backend.FATTR_SIZE | backend.FATTR_MODE, Size: 100, Mode: 0o600}
	final := &backend.Attr{Ino: 9, Size: 100, Mode: 0o600}
	s.inner.EXPECT().SetAttr(mock.Anything, "/f", in).Return(final, proto.FsError_FS_OK).Once()

	a, st := s.b.SetAttr(context.Background(), "/f", in)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().Equal(final, a)
	// Data chunks dropped (truncate changes content).
	s.Assert().Nil(s.b.data.get("/f", 0))
	s.Assert().Nil(s.b.data.get("/f", 1))
	// Attr primed from the reply, not invalidated.
	cached, hit, pos := s.b.attr.get("/f")
	s.Require().True(hit)
	s.Require().True(pos)
	s.Assert().Equal(uint64(100), cached.Size)
	s.Assert().Equal(uint32(0o600), cached.Mode)
}

// TestSetAttrWithoutSizeKeepsDataAndPrimesAttr: a chmod/utimes-shaped
// SetAttr doesn't touch file content — data chunks must survive.
func (s *CachedBackendTestSuite) TestSetAttrWithoutSizeKeepsDataAndPrimesAttr() {
	s.b.data.put("/f", 0, []byte("DATA"))
	s.b.attr.putPositive("/f", &backend.Attr{Mode: 0o644})
	in := backend.SetAttrIn{Valid: backend.FATTR_MODE, Mode: 0o600}
	s.inner.EXPECT().SetAttr(mock.Anything, "/f", in).
		Return(&backend.Attr{Mode: 0o600}, proto.FsError_FS_OK).Once()

	_, st := s.b.SetAttr(context.Background(), "/f", in)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().NotNil(s.b.data.get("/f", 0)) // data untouched
	cached, hit, pos := s.b.attr.get("/f")
	s.Require().True(hit)
	s.Require().True(pos)
	s.Assert().Equal(uint32(0o600), cached.Mode)
}

// TestSetAttrFailureStillInvalidates: unlike the per-field wrappers, a
// failed SetAttr may have applied EARLIER fields before stopping
// (size→mode→owner→times server order), so caches are dropped even on a
// non-OK status.
func (s *CachedBackendTestSuite) TestSetAttrFailureStillInvalidates() {
	s.b.data.put("/f", 0, []byte("DATA"))
	s.b.attr.putPositive("/f", &backend.Attr{Size: 4, Mode: 0o644})
	in := backend.SetAttrIn{Valid: backend.FATTR_SIZE | backend.FATTR_MODE, Size: 0, Mode: 0o600}
	s.inner.EXPECT().SetAttr(mock.Anything, "/f", in).Return(nil, proto.FsError_FS_EPERM).Once()

	_, st := s.b.SetAttr(context.Background(), "/f", in)
	s.Require().Equal(proto.FsError_FS_EPERM, st)
	s.Assert().Nil(s.b.data.get("/f", 0)) // SIZE was requested; truncate may have applied
	_, hit, _ := s.b.attr.get("/f")
	s.Assert().False(hit)
}

func (s *CachedBackendTestSuite) TestAllocateInvalidatesDataRangeAndKeepsAttr() {
	// Pre-populate 3 chunks. Allocate covers only chunks 0 and 1.
	s.b.data.put("/f", 0, make([]byte, 1024))
	s.b.data.put("/f", 1, make([]byte, 1024))
	s.b.data.put("/f", 2, make([]byte, 1024))
	s.b.attr.putPositive("/f", &backend.Attr{Size: 3072})
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Allocate(mock.Anything, innerH, uint64(0), uint64(1500), mock.Anything).
		Return(proto.FsError_FS_OK).Once()
	st := s.b.Allocate(context.Background(), h, 0, 1500, 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	// Chunks 0 and 1 invalidated; chunk 2 untouched.
	s.Assert().Nil(s.b.data.get("/f", 0))
	s.Assert().Nil(s.b.data.get("/f", 1))
	s.Assert().NotNil(s.b.data.get("/f", 2))
	// Attr kept (optimistic update), not evicted; in-file alloc keeps the size.
	a, hit, _ := s.b.attr.get("/f")
	s.Require().True(hit)
	s.Assert().Equal(uint64(3072), a.Size)
}

// --- Pass-through ops (no cache mutations) ---

func (s *CachedBackendTestSuite) TestReleaseDoesNotInvalidate() {
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1})
	s.b.data.put("/f", 0, []byte("DATA"))
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Release(mock.Anything, innerH).Return(proto.FsError_FS_OK).Once()
	st := s.b.Release(context.Background(), h)
	s.Require().Equal(proto.FsError_FS_OK, st)
	// Cache untouched.
	_, hit, pos := s.b.attr.get("/f")
	s.Require().True(hit)
	s.Assert().True(pos)
	s.Assert().NotNil(s.b.data.get("/f", 0))
}

func (s *CachedBackendTestSuite) TestStatFsCachedWithinTTL() {
	// SetupTest leaves StatFsTTL unset (cache off); enable it for this test.
	s.b.statfs = newStatfsCache(time.Minute, nil)
	// inner.StatFs is expected exactly once — the second call must be served
	// from cache (a second RPC would be an unexpected mock call and fail).
	s.inner.EXPECT().StatFs(mock.Anything, "/").
		Return(&backend.StatFs{Bfree: 42}, proto.FsError_FS_OK).Once()
	v1, st := s.b.StatFs(context.Background(), "/")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(42), v1.Bfree)
	v2, st := s.b.StatFs(context.Background(), "/")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(42), v2.Bfree, "second StatFs served from cache, no RPC")
}

func (s *CachedBackendTestSuite) TestAccessCachedWithinTTL() {
	// inner.Access expected once — the repeated identical check is served from
	// cache (a second RPC would be an unexpected mock call and fail).
	s.inner.EXPECT().Access(mock.Anything, "/f", uint32(4)).Return(proto.FsError_FS_OK).Once()
	s.Equal(proto.FsError_FS_OK, s.b.Access(context.Background(), "/f", 4))
	s.Equal(proto.FsError_FS_OK, s.b.Access(context.Background(), "/f", 4))
}

func (s *CachedBackendTestSuite) TestAccessInvalidatedOnSetAttr() {
	// chmod (SetAttr) must drop the cached access decision, so the post-SetAttr
	// check re-evaluates: two Access RPCs around the SetAttr.
	s.inner.EXPECT().Access(mock.Anything, "/f", uint32(4)).Return(proto.FsError_FS_OK).Twice()
	s.inner.EXPECT().SetAttr(mock.Anything, "/f", mock.Anything).
		Return(&backend.Attr{}, proto.FsError_FS_OK).Once()
	s.Equal(proto.FsError_FS_OK, s.b.Access(context.Background(), "/f", 4))
	_, _ = s.b.SetAttr(context.Background(), "/f", backend.SetAttrIn{})
	s.Equal(proto.FsError_FS_OK, s.b.Access(context.Background(), "/f", 4))
}

func (s *CachedBackendTestSuite) TestFlushDoesNotInvalidate() {
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1})
	s.b.data.put("/f", 0, []byte("DATA"))
	// Flush forwards via the embedded PassthroughBackend, which passes the
	// WRAPPED *cachedHandle straight through (a real inner unwraps via
	// resolveHandle; the mock does not), so expect h, not the unwrapped handle.
	h, _ := s.openCachedHandle("/f")
	s.inner.EXPECT().Flush(mock.Anything, h).Return(proto.FsError_FS_OK).Once()
	st := s.b.Flush(context.Background(), h)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit, _ := s.b.attr.get("/f")
	s.Assert().True(hit)
	s.Assert().NotNil(s.b.data.get("/f", 0))
}

func (s *CachedBackendTestSuite) TestFsyncDoesNotInvalidate() {
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1})
	s.b.data.put("/f", 0, []byte("DATA"))
	// Fsync forwards via PassthroughBackend (wrapped handle straight through);
	// see TestFlushDoesNotInvalidate.
	h, _ := s.openCachedHandle("/f")
	s.inner.EXPECT().Fsync(mock.Anything, h, int64(0)).Return(proto.FsError_FS_OK).Once()
	st := s.b.Fsync(context.Background(), h, 0)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit, _ := s.b.attr.get("/f")
	s.Assert().True(hit)
	s.Assert().NotNil(s.b.data.get("/f", 0))
}

// TestTakingALockRevalidates: only a lock just taken makes the cached attributes
// stale; the previous holder may have changed the file. Unlocking, asking, and
// failing to lock tell nothing new.
func (s *CachedBackendTestSuite) TestTakingALockRevalidates() {
	h, _ := s.openCachedHandle("/f")
	ctx := context.Background()
	set := func(st proto.FsError, typ uint32) {
		lk := &backend.FileLock{Typ: typ}
		s.inner.EXPECT().SetLk(mock.Anything, h, uint64(1), lk, uint32(0)).Return(st).Once()
		s.Require().Equal(st, s.b.SetLk(ctx, h, 1, lk, 0))
	}
	setw := func(st proto.FsError, typ uint32) {
		lk := &backend.FileLock{Typ: typ}
		s.inner.EXPECT().SetLkw(mock.Anything, h, uint64(1), lk, uint32(0)).Return(st).Once()
		s.Require().Equal(st, s.b.SetLkw(ctx, h, 1, lk, 0))
	}
	cached := func() bool { _, hit, _ := s.b.attr.get("/f"); return hit }

	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1})
	lk, out := &backend.FileLock{}, &backend.FileLock{}
	s.inner.EXPECT().GetLk(mock.Anything, h, uint64(1), lk, uint32(0), out).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.GetLk(ctx, h, 1, lk, 0, out))
	set(proto.FsError_FS_OK, syscall.F_UNLCK)
	setw(proto.FsError_FS_OK, syscall.F_UNLCK)
	set(proto.FsError_FS_EAGAIN, syscall.F_WRLCK)
	s.True(cached())

	set(proto.FsError_FS_OK, syscall.F_WRLCK)
	s.False(cached())
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1})
	setw(proto.FsError_FS_OK, syscall.F_RDLCK)
	s.False(cached())
}

// --- Failure-path no-invalidation guards ---

func (s *CachedBackendTestSuite) TestMutationFailureDoesNotInvalidate() {
	// If the inner backend rejects the mutation we must NOT invalidate
	// the cache — invalidation is conditional on inner success. (SetAttr is
	// the deliberate exception: see TestSetAttrFailureStillInvalidates.)
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1})
	s.inner.EXPECT().Unlink(mock.Anything, "/f").Return(proto.FsError_FS_EACCES).Once()
	st := s.b.Unlink(context.Background(), "/f")
	s.Require().Equal(proto.FsError_FS_EACCES, st)
	// Cache still has the old attr.
	_, hit, pos := s.b.attr.get("/f")
	s.Require().True(hit)
	s.Assert().True(pos)
}

// --- Validity-gating tests ---

// newUnverifiedBackend builds a cachedBackend in the default unverified state
// for gating-path tests. SubscribeEnabled=true with a nil client keeps the
// validity tracker in stateUnverified (no subscriber starts, no
// markGlobalVerified). This exercises the gating path where Subscribe is
// the intended freshness mechanism but the stream hasn't delivered its
// first HEARTBEAT yet.
func newUnverifiedBackend(t *testing.T, inner *iomocks.MockFileSystemBackend) *cachedBackend {
	t.Helper()
	cb := NewCachedBackend(inner, Config{
		SubscribeEnabled: true,
		MemoryMaxBytes:   1 << 20,
		ChunkSizeBytes:   1 << 16,
		AttrTTL:          time.Hour,
		DirTTL:           time.Hour,
		NegativeTTL:      time.Minute,
	}, nil, nil, "", nil, nil).(*cachedBackend)
	return cb
}

func (s *CachedBackendTestSuite) TestUnverifiedStateGatesStatViaGetAttrIfChanged() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newUnverifiedBackend(s.T(), inner)

	// An entry not stamped in the current epoch (e.g. loaded from the disk tier
	// of a previous mount) must revalidate once, then be trusted.
	be.attr.putPositive("f", &backend.Attr{Ino: 7, Size: 11, Version: 42})
	inner.EXPECT().GetAttrIfChanged(mock.Anything, "f", uint64(42)).Return(nil, true, proto.FsError_FS_OK).Times(3)
	for range 2 { // without the stream every use asks again
		a, st := be.Stat(context.Background(), "f")
		s.Require().Equal(proto.FsError_FS_OK, st)
		s.Assert().Equal(uint64(42), a.Version)
	}

	be.validity.markGlobalVerified()
	_, st := be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)
	// Revalidated with the stream live: trusted, no further RPC.
	_, st = be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)
}

// TestEpochTransitionForcesRevalidation is the regression for the
// first-heartbeat-trusts-everything bug: an entry trusted before the Subscribe
// stream (re)connects may have missed events while no stream was attached, so
// it must revalidate after the transition.
func (s *CachedBackendTestSuite) TestEpochTransitionForcesRevalidation() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newUnverifiedBackend(s.T(), inner)
	inner.EXPECT().Stat(mock.Anything, "f").Return(&backend.Attr{Version: 42}, proto.FsError_FS_OK).Once()
	_, st := be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)

	be.validity.markGlobalVerified() // stream (re)connected: events may have been missed

	changed := &backend.Attr{Version: 43, Size: 5}
	inner.EXPECT().GetAttrIfChanged(mock.Anything, "f", uint64(42)).Return(changed, false, proto.FsError_FS_OK).Once()
	a, st := be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(43), a.Version, "stale pre-transition entry must not be served")
}

func (s *CachedBackendTestSuite) TestUnverifiedRevalidationOnVersionChangeInvalidatesAllThree() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newUnverifiedBackend(s.T(), inner)

	// Seed an untrusted (unstamped) entry.
	be.attr.putPositive("f", &backend.Attr{Version: 42})

	// Version changed: server returns new attrs.
	freshAttr := &backend.Attr{Version: 99, Size: 200}
	inner.EXPECT().GetAttrIfChanged(mock.Anything, "f", uint64(42)).Return(freshAttr, false, proto.FsError_FS_OK).Once()
	a, st := be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(99), a.Version)
	s.Assert().Equal(uint64(200), a.Size)
}

func (s *CachedBackendTestSuite) TestUnverifiedRevalidationENOENTReturnsNotFound() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newUnverifiedBackend(s.T(), inner)

	// Seed an untrusted (unstamped) entry.
	be.attr.putPositive("f", &backend.Attr{Version: 42})

	// Path gone on server.
	inner.EXPECT().GetAttrIfChanged(mock.Anything, "f", uint64(42)).Return(nil, false, proto.FsError_FS_ENOENT).Once()
	_, st := be.Stat(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_ENOENT, st)
}

// --- CopyFileRange ---

// CopyFileRange must invalidate the destination's cached data range and
// attr entry exactly like a Write of [offOut, offOut+n). A chunk outside
// the copied range stays cached; the source is untouched.
func (s *CachedBackendTestSuite) TestCopyFileRangeInvalidatesDestination() {
	srcH, innerSrc := s.openCachedHandle("/src")
	dstH, innerDst := s.openCachedHandle("/dst")

	// Seed dst attr cache.
	s.b.attr.putPositive("/dst", &backend.Attr{Ino: 2, Size: 4096})
	var st proto.FsError

	// Seed dst data cache: chunk 0 ([0,1024)) and chunk 2 ([2048,3072)).
	buf := make([]byte, 1024)
	s.inner.EXPECT().Read(mock.Anything, innerDst, int64(0), mock.Anything).
		RunAndReturn(func(_ context.Context, _ backend.FileHandle, _ int64, b []byte) (int, proto.FsError) {
			return 1024, proto.FsError_FS_OK
		}).Once()
	_, st = s.b.Read(context.Background(), dstH, 0, buf)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.inner.EXPECT().Read(mock.Anything, innerDst, int64(2048), mock.Anything).
		RunAndReturn(func(_ context.Context, _ backend.FileHandle, _ int64, b []byte) (int, proto.FsError) {
			return 1024, proto.FsError_FS_OK
		}).Once()
	_, st = s.b.Read(context.Background(), dstH, 2048, buf)
	s.Require().Equal(proto.FsError_FS_OK, st)

	// Copy 100 bytes into dst@0 — overlaps chunk 0 only.
	s.inner.EXPECT().CopyFileRange(mock.Anything, innerSrc, uint64(0), innerDst, uint64(0), uint64(100), uint64(0)).
		Return(uint64(100), proto.FsError_FS_OK).Once()
	n, cst := s.b.CopyFileRange(context.Background(), srcH, 0, dstH, 0, 100, 0)
	s.Require().Equal(proto.FsError_FS_OK, cst)
	s.Require().Equal(uint64(100), n)

	// Attr must MISS after the copy (size/mtime moved): the next Read pins the
	// file's attrs first, so it refetches them exactly once.
	s.inner.EXPECT().Stat(mock.Anything, "/dst").Return(&backend.Attr{Ino: 2, Size: 4096}, proto.FsError_FS_OK).Once()

	// Chunk 0 must MISS (re-fetch from inner)...
	s.inner.EXPECT().Read(mock.Anything, innerDst, int64(0), mock.Anything).
		RunAndReturn(func(_ context.Context, _ backend.FileHandle, _ int64, b []byte) (int, proto.FsError) {
			return 1024, proto.FsError_FS_OK
		}).Once()
	_, st = s.b.Read(context.Background(), dstH, 0, buf)
	s.Require().Equal(proto.FsError_FS_OK, st)
	// ...chunk 2 must still HIT (no new EXPECT: served from cache).
	_, st = s.b.Read(context.Background(), dstH, 2048, buf)
	s.Require().Equal(proto.FsError_FS_OK, st)

	_, st = s.b.Stat(context.Background(), "/dst") // now a hit (Once above)
	s.Require().Equal(proto.FsError_FS_OK, st)
}

// Lseek and the xattr trio are pure pass-throughs — one delegation test
// each keeps the interface honest without over-testing.
//
// Lseek now forwards via the embedded backend.PassthroughBackend, which passes the
// WRAPPED *cachedHandle straight through (it does not unwrap). A real inner
// backend's resolveHandle walks FileHandle.Unwrap() to reach the leaf; the mock
// inner does not, so the expectation matches the wrapped handle h, not innerH.
func (s *CachedBackendTestSuite) TestLseekAndXattrPassThrough() {
	h, _ := s.openCachedHandle("/f")
	s.inner.EXPECT().Lseek(mock.Anything, h, uint64(5), uint32(3)).Return(uint64(9), proto.FsError_FS_OK).Once()
	off, st := s.b.Lseek(context.Background(), h, 5, 3)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(uint64(9), off)

	s.inner.EXPECT().SetXAttr(mock.Anything, "/f", "user.k", []byte("v"), uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Equal(proto.FsError_FS_OK, s.b.SetXAttr(context.Background(), "/f", "user.k", []byte("v"), 0))

	s.inner.EXPECT().RemoveXAttr(mock.Anything, "/f", "user.k").Return(proto.FsError_FS_OK).Once()
	s.Equal(proto.FsError_FS_OK, s.b.RemoveXAttr(context.Background(), "/f", "user.k"))

	s.inner.EXPECT().ListXAttr(mock.Anything, "/f").Return([]string{"user.k"}, proto.FsError_FS_OK).Once()
	names, st := s.b.ListXAttr(context.Background(), "/f")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal([]string{"user.k"}, names)
}

// --- xattr cache tests ---

// TestListXAttrServesFromCacheAfterFirstCall verifies that the second ListXAttr
// call for the same path is served from the xattr cache without hitting inner
// (the .Once() expectation on inner would fail if inner were called twice).
func (s *CachedBackendTestSuite) TestListXAttrServesFromCacheAfterFirstCall() {
	s.inner.EXPECT().ListXAttr(mock.Anything, "f").Return([]string{"user.a"}, proto.FsError_FS_OK).Once()
	n1, st1 := s.b.ListXAttr(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st1)
	s.Equal([]string{"user.a"}, n1)
	// Second call must NOT hit inner (Once() above would fail on a 2nd call).
	n2, st2 := s.b.ListXAttr(context.Background(), "f")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Equal([]string{"user.a"}, n2)
}

// TestListDirPrimesXattrCache verifies that entries with XattrListed=true returned
// by ListDir prime the xattr cache, so a follow-up ListXAttr on a child path is
// served without any inner.ListXAttr call (the cold-pass readdir win).
func (s *CachedBackendTestSuite) TestListDirPrimesXattrCache() {
	s.inner.EXPECT().ListDir(mock.Anything, "d").Return([]backend.DirEntryPlus{{
		DirEntry:    backend.DirEntry{Name: "child"},
		XattrListed: true,
		XattrNames:  []string{"user.k"},
	}}, proto.FsError_FS_OK).Once()
	_, st := s.b.ListDir(context.Background(), "d")
	s.Require().Equal(proto.FsError_FS_OK, st)
	// ListXAttr on the primed child must be served from cache (no inner call).
	names, xst := s.b.ListXAttr(context.Background(), "d/child")
	s.Require().Equal(proto.FsError_FS_OK, xst)
	s.Equal([]string{"user.k"}, names)
	// no inner.ListXAttr expectation set → mock auto-asserts no unexpected calls
}

// TestSetXAttrInvalidatesXattrAndAttr verifies that a successful SetXAttr drops
// both the xattr name-list cache (forcing re-fetch) and the attr cache (an xattr
// write bumps inode ctime, making the cached attr stale).
func (s *CachedBackendTestSuite) TestSetXAttrInvalidatesXattrAndAttr() {
	// Prime both caches.
	s.inner.EXPECT().ListXAttr(mock.Anything, "f").Return([]string{"user.a"}, proto.FsError_FS_OK).Times(2)
	_, _ = s.b.ListXAttr(context.Background(), "f")
	s.b.attr.putPositive("f", &backend.Attr{Ino: 1})
	s.inner.EXPECT().SetXAttr(mock.Anything, "f", "user.b", []byte("v"), uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.SetXAttr(context.Background(), "f", "user.b", []byte("v"), 0))
	// Attr must be invalidated (xattr write bumps ctime).
	_, hit, _ := s.b.attr.get("f")
	s.Assert().False(hit)
	// Next ListXAttr must re-hit inner (Times(2) allows the second call).
	_, _ = s.b.ListXAttr(context.Background(), "f")
}

// newXAttrBackend builds a verified cachedBackend with the xattr caches
// enabled (XAttrTTL>0). The default suite Config leaves XAttrTTL==0, which
// disables the getxattr value cache.
func newXAttrBackend(t *testing.T, inner *iomocks.MockFileSystemBackend) *cachedBackend {
	t.Helper()
	cb := NewCachedBackend(inner, Config{
		MemoryMaxBytes: 0,
		ChunkSizeBytes: 1024,
		AttrTTL:        time.Hour,
		XAttrTTL:       time.Hour,
	}, nil, nil, "", nil, nil).(*cachedBackend)
	cb.validity.markTrustAll()
	return cb
}

// TestGetXAttrReadThroughAndNegativeCache: a missing-xattr (ENO_XATTR) probe is
// cached, so a second identical GetXAttr serves locally with no inner RPC — the
// security.capability/posix_acl flood killer. .Once() proves the no-RPC claim.
func (s *CachedBackendTestSuite) TestGetXAttrReadThroughAndNegativeCache() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newXAttrBackend(s.T(), inner)

	inner.EXPECT().GetXAttr(mock.Anything, "/f", "security.capability").
		Return(nil, proto.FsError_FS_ENO_XATTR).Once()

	_, st := be.GetXAttr(context.Background(), "/f", "security.capability")
	s.Require().Equal(proto.FsError_FS_ENO_XATTR, st)
	// Second probe: served from cache, inner NOT called again (Once proves it).
	_, st = be.GetXAttr(context.Background(), "/f", "security.capability")
	s.Require().Equal(proto.FsError_FS_ENO_XATTR, st)
}

// TestSetXAttrInvalidatesGetXAttrCache: writing an xattr drops the cached
// per-attr value so the next GetXAttr re-fetches the now-present attribute.
func (s *CachedBackendTestSuite) TestSetXAttrInvalidatesGetXAttrCache() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newXAttrBackend(s.T(), inner)

	// Prime a negative.
	inner.EXPECT().GetXAttr(mock.Anything, "/f", "user.k").
		Return(nil, proto.FsError_FS_ENO_XATTR).Once()
	_, _ = be.GetXAttr(context.Background(), "/f", "user.k")

	// SetXAttr succeeds → invalidates the value cache.
	inner.EXPECT().SetXAttr(mock.Anything, "/f", "user.k", []byte("v"), uint32(0)).
		Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, be.SetXAttr(context.Background(), "/f", "user.k", []byte("v"), 0))

	// Next GetXAttr must hit inner again and now see the value.
	inner.EXPECT().GetXAttr(mock.Anything, "/f", "user.k").
		Return([]byte("v"), proto.FsError_FS_OK).Once()
	data, st := be.GetXAttr(context.Background(), "/f", "user.k")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal([]byte("v"), data)
}

// TestRenameInvalidatesDescendantsAcrossDiskTier is the protective property of
// the #159 fix and the one that discriminates a real fix from a memory-only
// one: it forces the descendant entry to be DISK-resident before the rename, so
// a fix that only scans the memory tier would leave it behind and the loader
// would resurrect it (the phantom "already exists" bug). Persist-backed.
func (s *CachedBackendTestSuite) TestRenameInvalidatesDescendantsAcrossDiskTier() {
	p, err := persist.Open(persist.Options{Root: s.T().TempDir()})
	s.Require().NoError(err)
	inner := iomocks.NewMockFileSystemBackend(s.T())
	inner.EXPECT().Close().Return(nil).Maybe()
	be := NewCachedBackend(inner, Config{AttrTTL: time.Hour, DirTTL: time.Hour, ChunkSizeBytes: 1024}, p, nil, "", nil, nil).(*cachedBackend)
	defer be.Close()
	be.validity.markTrustAll()

	// Prime a descendant attr; the synchronous putter writes it through to disk.
	be.attr.putPositive("d/.git", &backend.Attr{Ino: 7})
	// Evict it from the MEMORY tier so only the disk copy remains — the case a
	// memory-only invalidation misses.
	be.attr.st.removeKey("d/.git")
	// Precondition: it is disk-resident — get() resurrects it via the loader.
	_, hit, _ := be.attr.get("d/.git")
	s.Require().True(hit, "precondition: descendant must be disk-resident before rename")
	be.attr.st.removeKey("d/.git") // re-evict the copy the loader just promoted

	// Rename the ancestor directory away (the server op succeeds).
	inner.EXPECT().Rename(mock.Anything, "d", "trash", uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, be.Rename(context.Background(), "d", "trash", 0))

	// The descendant must be gone from BOTH tiers — no phantom resurrection from
	// disk when "d" is later recreated.
	_, hit2, _ := be.attr.get("d/.git")
	s.Assert().False(hit2, "descendant attr must not survive an ancestor rename on the disk tier (#159)")
}

// TestCreatePrimesSecurityCapabilityNegative: #160 — after Create, the kernel's
// per-write security.capability probe is served from cache (no inner GetXAttr).
// The strict mock has no GetXAttr expectation, so an RPC would fail the test.
func (s *CachedBackendTestSuite) TestCreatePrimesSecurityCapabilityNegative() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newXAttrBackend(s.T(), inner) // suite default has XAttrTTL=0 (cache off); this enables it
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	inner.EXPECT().Create(mock.Anything, "/d", "f", mock.Anything, mock.Anything).
		Return(innerH, &backend.Attr{Ino: 9}, proto.FsError_FS_OK).Once()
	_, _, st := be.Create(context.Background(), "/d", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)

	// No inner.GetXAttr expectation: the primed negative must serve this locally.
	data, gst := be.GetXAttr(context.Background(), "/d/f", "security.capability")
	s.Assert().Equal(proto.FsError_FS_ENO_XATTR, gst)
	s.Assert().Empty(data)
}

// TestCreateThenStatParentHitsCache: #158 — after creating a child, a Stat of
// the parent is served from cache (no inner Stat), because Create refreshes the
// parent attr in place rather than evicting it.
func (s *CachedBackendTestSuite) TestCreateThenStatParentHitsCache() {
	s.b.attr.putPositive("/d", &backend.Attr{Ino: 1, Mode: 0o40755, Mtime: 1000})
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	s.inner.EXPECT().Create(mock.Anything, "/d", "f", mock.Anything, mock.Anything).
		Return(innerH, &backend.Attr{Ino: 9}, proto.FsError_FS_OK).Once()
	_, _, st := s.b.Create(context.Background(), "/d", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)

	// No inner.Stat expectation: a cache miss here would fail the strict mock.
	a, st2 := s.b.Stat(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st2)
	s.Assert().Equal(uint64(1), a.Ino)
	s.Assert().Greater(a.Mtime, uint64(1000))
}

// TestAttrMissRecordsViaInjectedRecorder proves the cache emits through the
// injected metrics.Recorder rather than a package-global dispatcher: an
// uncached Stat must call rec.CacheMissInc("attr") exactly once. Subscribe is
// disabled so no subscribe-stream metrics fire and trip the strict mock.
func (s *CachedBackendTestSuite) TestAttrMissRecordsViaInjectedRecorder() {
	rec := metricsmocks.NewMockRecorder(s.T())
	rec.EXPECT().CacheMissInc("attr").Once()
	// A miss may also touch the hit counter on subsequent reads; tolerate it.
	rec.EXPECT().CacheHitInc(mock.Anything, mock.Anything).Maybe()

	inner := iomocks.NewMockFileSystemBackend(s.T())
	inner.EXPECT().Stat(mock.Anything, "/x").Return(&backend.Attr{Ino: 7, Size: 3}, proto.FsError_FS_OK).Once()

	cb := NewCachedBackend(inner, Config{
		// SubscribeEnabled defaults to false: validity is marked globally
		// verified at construction and no subscriber goroutine starts, so the
		// only metric this drives is the attr miss.
		MemoryMaxBytes: 0,
		ChunkSizeBytes: 1024,
		AttrTTL:        5 * time.Second,
		NegativeTTL:    2 * time.Second,
	}, nil, nil, "", rec, nil)

	a, st := cb.Stat(context.Background(), "/x")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(7), a.Ino)
}

func TestCachedBackendTestSuite(t *testing.T) {
	suite.Run(t, new(CachedBackendTestSuite))
}

// TestAllocateKeepSizeDoesNotGrowCachedSize: a keep-size allocation or a
// punch-hole past EOF does not change the file size — the cached size must
// not be bumped to off+size.
func (s *CachedBackendTestSuite) TestAllocateKeepSizeDoesNotGrowCachedSize() {
	s.b.attr.putPositive("/f", &backend.Attr{Size: 100})
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Allocate(mock.Anything, innerH, uint64(0), uint64(4096), uint32(fallocKeepSize)).
		Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Allocate(context.Background(), h, 0, 4096, fallocKeepSize))
	if a, hit, _ := s.b.attr.get("/f"); hit {
		s.Equal(uint64(100), a.Size, "keep-size allocation must not grow the cached size")
	}
}

// TestAllocateCollapseInvalidatesWholeFile: collapse/insert range shift every
// byte after off, so chunks beyond the range are stale too.
func (s *CachedBackendTestSuite) TestAllocateCollapseInvalidatesWholeFile() {
	s.b.data.put("/f", 0, make([]byte, 1024))
	s.b.data.put("/f", 3, make([]byte, 1024))
	s.b.attr.putPositive("/f", &backend.Attr{Size: 4096})
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Allocate(mock.Anything, innerH, uint64(0), uint64(1024), uint32(fallocCollapseRange)).
		Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Allocate(context.Background(), h, 0, 1024, fallocCollapseRange))
	s.Nil(s.b.data.get("/f", 3), "a chunk past the collapsed range shifted")
	_, hit, _ := s.b.attr.get("/f")
	s.False(hit, "the size changed")
}

// TestWriteAfterRenameInvalidatesNewPath: a handle open across a rename keys
// its invalidations by the file's NEW path. Keyed by the open-time path, a
// write left the renamed file's cached chunks (and size) stale.
func (s *CachedBackendTestSuite) TestWriteAfterRenameInvalidatesNewPath() {
	h, innerH := s.openCachedHandle("/a")
	s.inner.EXPECT().Rename(mock.Anything, "/a", "/b", uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Rename(context.Background(), "/a", "/b", 0))
	s.Equal("/b", h.Path())

	s.b.data.put("/b", 0, []byte("OLD!"))
	s.inner.EXPECT().Write(mock.Anything, innerH, int64(0), []byte("NEW!")).Return(uint32(4), proto.FsError_FS_OK).Once()
	_, st := s.b.Write(context.Background(), h, 0, []byte("NEW!"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Nil(s.b.data.get("/b", 0), "the renamed file's chunk must be invalidated")
}

// TestUnlinkedHandleBypassesCache: after its file is unlinked, an open handle
// must not read (or populate) the cache of whatever now lives at the path.
func (s *CachedBackendTestSuite) TestUnlinkedHandleBypassesCache() {
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Unlink(mock.Anything, "/f").Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Unlink(context.Background(), "/f"))

	// A NEW file appears at the path, with cached data.
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 2, Size: 4})
	s.b.data.put("/f", 0, []byte("NEWF"))

	s.inner.EXPECT().Read(mock.Anything, innerH, int64(0), mock.Anything).Return(4, proto.FsError_FS_OK).Once()
	buf := make([]byte, 4)
	_, st := s.b.Read(context.Background(), h, 0, buf)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.NotEqual([]byte("NEWF"), buf, "the unlinked file's handle must not be served the new file's bytes")
}

// TestStaleRemoteDeleteDoesNotHideNewerLocalCreate: Subscribe events carry no
// order relative to this client's own operations, so a peer's delete can
// arrive after this client recreated the path (its own create is never echoed
// back). The event must only invalidate: answering "does not exist" from a
// negative entry hid the newer file for the negative TTL (torture
// TestTwoClientsCache: B unlinks a/d, A creates symlink a/d, A's rename of
// a/d then failed with ENOENT).
func (s *CachedBackendTestSuite) TestStaleRemoteDeleteDoesNotHideNewerLocalCreate() {
	link := &backend.Attr{Ino: 31, Mode: 0o120777}
	s.inner.EXPECT().Symlink(mock.Anything, "../x", "a/d").Return(link, proto.FsError_FS_OK).Once()
	_, st := s.b.Symlink(context.Background(), "../x", "a/d")
	s.Require().Equal(proto.FsError_FS_OK, st)

	// The peer's (older) delete of a/d is delivered now.
	c := &subscribeConsumer{cache: &subscribeBackendAdapter{b: s.b}, validity: s.b.validity, rec: metrics.NopRecorder{}}
	c.handle(&proto.SubscribeEvent{Kind: proto.SubscribeEvent_DELETED, Path: "a/d"})

	// The next lookup asks the server, which has the symlink.
	s.inner.EXPECT().Stat(mock.Anything, "a/d").Return(link, proto.FsError_FS_OK).Once()
	got, st := s.b.Stat(context.Background(), "a/d")
	s.Require().Equal(proto.FsError_FS_OK, st, "a stale delete must not hide the newer local create")
	s.Equal(uint64(31), got.Ino)
}

// --- dir-completeness: absent names answered from complete listings ---

func (s *CachedBackendTestSuite) TestLookupAbsentInListingIsLocalENOENT() {
	s.b.dir.put("/d", []backend.DirEntry{{Name: "a", Ino: 1}})
	// No inner Lookup expectation: the strict mock proves there is no RPC.
	a, st := s.b.Lookup(context.Background(), "/d", "zz")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st)
	s.Assert().Nil(a)
}

func (s *CachedBackendTestSuite) TestLookupPresentNameEvictedAttrGoesToServer() {
	s.b.dir.put("/d", []backend.DirEntry{{Name: "a", Ino: 1}})
	s.inner.EXPECT().Lookup(mock.Anything, "/d", "a").Return(&backend.Attr{Ino: 1}, proto.FsError_FS_OK).Once()
	a, st := s.b.Lookup(context.Background(), "/d", "a")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Equal(uint64(1), a.Ino)
}

func (s *CachedBackendTestSuite) TestLookupNoListingGoesToServer() {
	s.inner.EXPECT().Lookup(mock.Anything, "/d", "zz").Return(nil, proto.FsError_FS_ENOENT).Once()
	_, st := s.b.Lookup(context.Background(), "/d", "zz")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st)
}

func (s *CachedBackendTestSuite) TestLookupUntrustedListingGoesToServer() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newUnverifiedBackend(s.T(), inner)
	be.dir.putAt("/d", []backend.DirEntry{{Name: "a"}}, 0)
	inner.EXPECT().Lookup(mock.Anything, "/d", "zz").Return(nil, proto.FsError_FS_ENOENT).Once()
	_, st := be.Lookup(context.Background(), "/d", "zz")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st)
}

func (s *CachedBackendTestSuite) TestLookupDelegatedParentLocalENOENT() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newUnverifiedBackend(s.T(), inner)
	o := newFakeOracle()
	o.delegated["/d"] = true
	be.oracle = o
	be.dir.putAt("/d", []backend.DirEntry{{Name: "a"}}, 0)
	_, st := be.Lookup(context.Background(), "/d", "zz")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st)
}

// --- dir-completeness: additive mutations keep the parent listing ---

func (s *CachedBackendTestSuite) createReturning(parent, name string, a *backend.Attr) {
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	s.inner.EXPECT().Create(mock.Anything, parent, name, mock.Anything, mock.Anything).
		Return(innerH, a, proto.FsError_FS_OK).Once()
}

func (s *CachedBackendTestSuite) TestCreateAddsToParentListing() {
	s.b.dir.put("/d", []backend.DirEntry{})
	s.createReturning("/d", "f", &backend.Attr{Ino: 9, Mode: 0o100644})
	_, _, st := s.b.Create(context.Background(), "/d", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	listing, hit := s.b.dir.get("/d")
	s.Require().True(hit)
	s.Assert().Equal([]backend.DirEntry{{Name: "f", Ino: 9, Mode: 0o100644}}, listing)
	// The next new name in the same dir is still answered locally.
	_, st = s.b.Lookup(context.Background(), "/d", "g")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st)
}

func (s *CachedBackendTestSuite) TestCreateNilAttrsInvalidatesParentListing() {
	s.b.dir.put("/d", []backend.DirEntry{})
	s.createReturning("/d", "f", nil)
	_, _, st := s.b.Create(context.Background(), "/d", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit := s.b.dir.get("/d")
	s.Assert().False(hit)
}

func (s *CachedBackendTestSuite) TestCreateEditRefusedAfterRemoteInvalidate() {
	s.b.dir.put("/d", []backend.DirEntry{})
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	s.inner.EXPECT().Create(mock.Anything, "/d", "f", mock.Anything, mock.Anything).
		Run(func(context.Context, string, string, uint32, uint32) {
			s.b.dir.invalidate("/d")                // a push event lands mid-RPC
			s.b.dir.put("/d", []backend.DirEntry{}) // and a refetch re-caches
		}).
		Return(innerH, &backend.Attr{Ino: 9, Mode: 0o100644}, proto.FsError_FS_OK).Once()
	_, _, st := s.b.Create(context.Background(), "/d", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	listing, _ := s.b.dir.get("/d")
	s.Assert().NotContains(names(listing), "f", "an invalidated listing must not be edited")
}

func (s *CachedBackendTestSuite) TestMkdirSeedsEmptyListing() {
	epoch := s.b.validity.currentEpoch()
	s.inner.EXPECT().Mkdir(mock.Anything, "/d/sub", mock.Anything).
		Return(&backend.Attr{Ino: 5, Mode: 0o40755}, proto.FsError_FS_OK).Once()
	_, st := s.b.Mkdir(context.Background(), "/d/sub", 0o755)
	s.Require().Equal(proto.FsError_FS_OK, st)
	listing, hit, stamp := s.b.dir.lookup("/d/sub")
	s.Require().True(hit)
	s.Assert().Empty(listing)
	s.Assert().Equal(epoch, stamp)
	_, st = s.b.Lookup(context.Background(), "/d/sub", "x")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st)
}

func (s *CachedBackendTestSuite) TestMkdirEmptyListingRefusedAfterInvalidate() {
	s.inner.EXPECT().Mkdir(mock.Anything, "/d/sub", mock.Anything).
		Run(func(context.Context, string, uint32) { s.b.dir.invalidate("/d/sub") }).
		Return(&backend.Attr{Ino: 5, Mode: 0o40755}, proto.FsError_FS_OK).Once()
	_, st := s.b.Mkdir(context.Background(), "/d/sub", 0o755)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit := s.b.dir.get("/d/sub")
	s.Assert().False(hit)
}

func (s *CachedBackendTestSuite) TestMkdirAddsToParentListing() {
	s.b.dir.put("/d", []backend.DirEntry{})
	s.inner.EXPECT().Mkdir(mock.Anything, "/d/sub", mock.Anything).
		Return(&backend.Attr{Ino: 5, Mode: 0o40755}, proto.FsError_FS_OK).Once()
	_, st := s.b.Mkdir(context.Background(), "/d/sub", 0o755)
	s.Require().Equal(proto.FsError_FS_OK, st)
	listing, hit := s.b.dir.get("/d")
	s.Require().True(hit)
	s.Assert().Equal([]backend.DirEntry{{Name: "sub", Ino: 5, Mode: 0o40755}}, listing)
}

// --- dir-completeness: removals and renames keep listings ---

func (s *CachedBackendTestSuite) TestUnlinkRemovesFromParentListing() {
	s.b.dir.put("/d", []backend.DirEntry{{Name: "a", Ino: 1}, {Name: "b", Ino: 2}})
	s.inner.EXPECT().Unlink(mock.Anything, "/d/a").Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Unlink(context.Background(), "/d/a"))
	listing, hit := s.b.dir.get("/d")
	s.Require().True(hit)
	s.Assert().Equal([]string{"b"}, names(listing))
	_, st := s.b.Lookup(context.Background(), "/d", "a")
	s.Assert().Equal(proto.FsError_FS_ENOENT, st)
}

func (s *CachedBackendTestSuite) TestRmdirRemovesFromParentListing() {
	s.b.dir.put("/d", []backend.DirEntry{{Name: "s", Ino: 3}})
	s.b.dir.put("/d/s", []backend.DirEntry{})
	s.inner.EXPECT().Rmdir(mock.Anything, "/d/s").Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Rmdir(context.Background(), "/d/s"))
	listing, hit := s.b.dir.get("/d")
	s.Require().True(hit)
	s.Assert().Empty(listing)
	_, ownHit := s.b.dir.get("/d/s")
	s.Assert().False(ownHit)
}

func (s *CachedBackendTestSuite) TestRenameSameParentMovesEntry() {
	s.b.dir.put("/d", []backend.DirEntry{{Name: "a", Ino: 5, Mode: 0o100644}})
	s.inner.EXPECT().Rename(mock.Anything, "/d/a", "/d/b", uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Rename(context.Background(), "/d/a", "/d/b", 0))
	listing, hit := s.b.dir.get("/d")
	s.Require().True(hit)
	s.Assert().Equal([]backend.DirEntry{{Name: "b", Ino: 5, Mode: 0o100644}}, listing)
}

func (s *CachedBackendTestSuite) TestRenameOverwriteReplacesTargetEntry() {
	s.b.dir.put("/d", []backend.DirEntry{{Name: "a", Ino: 5}, {Name: "b", Ino: 6}})
	s.inner.EXPECT().Rename(mock.Anything, "/d/a", "/d/b", uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Rename(context.Background(), "/d/a", "/d/b", 0))
	listing, hit := s.b.dir.get("/d")
	s.Require().True(hit)
	s.Assert().Equal([]backend.DirEntry{{Name: "b", Ino: 5}}, listing)
}

func (s *CachedBackendTestSuite) TestRenameAcrossParentsMovesEntry() {
	s.b.dir.put("/x", []backend.DirEntry{{Name: "a", Ino: 5}})
	s.b.dir.put("/y", []backend.DirEntry{})
	s.inner.EXPECT().Rename(mock.Anything, "/x/a", "/y/a", uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Rename(context.Background(), "/x/a", "/y/a", 0))
	x, xHit := s.b.dir.get("/x")
	s.Require().True(xHit)
	s.Assert().Empty(x)
	y, yHit := s.b.dir.get("/y")
	s.Require().True(yHit)
	s.Assert().Equal([]backend.DirEntry{{Name: "a", Ino: 5}}, y)
}

func (s *CachedBackendTestSuite) TestRenameUnknownSourceInvalidatesNewParent() {
	s.b.dir.put("/y", []backend.DirEntry{})
	s.inner.EXPECT().Rename(mock.Anything, "/x/a", "/y/a", uint32(0)).Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, s.b.Rename(context.Background(), "/x/a", "/y/a", 0))
	_, yHit := s.b.dir.get("/y")
	s.Assert().False(yHit)
}

// TestListDirAfterLocalEditFetchesFromServer: a listing kept complete by a
// local edit still answers absent-name lookups, but ListDir refetches it —
// only a server listing carries the per-entry attrs + xattr names that make
// the follow-up `ls -la` (per-file listxattr) free.
func (s *CachedBackendTestSuite) TestListDirAfterLocalEditFetchesFromServer() {
	s.b.dir.put("/d", []backend.DirEntry{})
	s.createReturning("/d", "f", &backend.Attr{Ino: 9, Mode: 0o100644})
	_, _, st := s.b.Create(context.Background(), "/d", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)

	_, st = s.b.Lookup(context.Background(), "/d", "g") // still local
	s.Require().Equal(proto.FsError_FS_ENOENT, st)

	fetched := []backend.DirEntryPlus{{DirEntry: backend.DirEntry{Name: "f", Ino: 9}}}
	s.inner.EXPECT().ListDir(mock.Anything, "/d").Return(fetched, proto.FsError_FS_OK).Once()
	got, st := s.b.ListDir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Len(got, 1)
	// The refetched listing is a plain server listing: served from cache now.
	_, st = s.b.ListDir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st)
}

// TestListDirOfFreshMkdirFetchesFromServer: the known-empty listing Mkdir
// seeds is likewise local-only for ListDir.
func (s *CachedBackendTestSuite) TestListDirOfFreshMkdirFetchesFromServer() {
	s.inner.EXPECT().Mkdir(mock.Anything, "/d/sub", mock.Anything).
		Return(&backend.Attr{Ino: 5, Mode: 0o40755}, proto.FsError_FS_OK).Once()
	_, st := s.b.Mkdir(context.Background(), "/d/sub", 0o755)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.inner.EXPECT().ListDir(mock.Anything, "/d/sub").Return(nil, proto.FsError_FS_OK).Once()
	_, st = s.b.ListDir(context.Background(), "/d/sub")
	s.Require().Equal(proto.FsError_FS_OK, st)
}

// --- dir-completeness: review fixes ---

// TestUnlinkUntrustedListingDropped: an edit never keeps an untrusted listing
// alive — a later revalidation could re-trust it against a newer dir attr.
func (s *CachedBackendTestSuite) TestUnlinkUntrustedListingDropped() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newUnverifiedBackend(s.T(), inner)
	be.dir.putAt("/d", []backend.DirEntry{{Name: "w"}}, 0)
	inner.EXPECT().Unlink(mock.Anything, "/d/w").Return(proto.FsError_FS_OK).Once()
	s.Require().Equal(proto.FsError_FS_OK, be.Unlink(context.Background(), "/d/w"))
	_, hit := be.dir.get("/d")
	s.Assert().False(hit)
}

// TestRevalidateDoesNotRetrustListingFromOtherEpoch: a dir attr and listing
// fetched in different epochs may disagree (an event lost between them), so
// an unchanged attr must not re-trust the listing.
func (s *CachedBackendTestSuite) TestRevalidateDoesNotRetrustListingFromOtherEpoch() {
	inner := iomocks.NewMockFileSystemBackend(s.T())
	be := newUnverifiedBackend(s.T(), inner)
	stale := be.validity.currentEpoch() - 2
	other := be.validity.currentEpoch() - 1
	be.dir.putAt("/d", []backend.DirEntry{{Name: "w"}}, stale)
	be.attr.putPositiveIf("/d", &backend.Attr{Ino: 1, Version: 2}, other, be.attr.token("/d"))
	inner.EXPECT().GetAttrIfChanged(mock.Anything, "/d", uint64(2)).Return(nil, true, proto.FsError_FS_OK).Once()
	fresh := []backend.DirEntryPlus{{DirEntry: backend.DirEntry{Name: "w"}}, {DirEntry: backend.DirEntry{Name: "y"}}}
	inner.EXPECT().ListDir(mock.Anything, "/d").Return(fresh, proto.FsError_FS_OK).Once()
	got, st := be.ListDir(context.Background(), "/d")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Assert().Len(got, 2)
}

// TestCreateFailureInvalidatesParentListing: a failed create may still have
// run on the server (ambiguous retry), so the listing can't keep asserting
// the name is absent.
func (s *CachedBackendTestSuite) TestCreateFailureInvalidatesParentListing() {
	s.b.dir.put("/d", []backend.DirEntry{})
	s.inner.EXPECT().Create(mock.Anything, "/d", "f", mock.Anything, mock.Anything).
		Return(nil, nil, proto.FsError_FS_EIO).Once()
	_, _, st := s.b.Create(context.Background(), "/d", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_EIO, st)
	_, hit := s.b.dir.get("/d")
	s.Assert().False(hit)
}

// TestCreateEditRefusedWhenChildTouched: something else changed d/f during the
// create RPC (a concurrent same-name op); reply order isn't server order, so
// the edit is refused.
func (s *CachedBackendTestSuite) TestCreateEditRefusedWhenChildTouched() {
	s.b.dir.put("/d", []backend.DirEntry{})
	innerH := iomocks.NewMockFileHandle(s.T())
	innerH.EXPECT().Unwrap().Return(innerH).Maybe()
	s.inner.EXPECT().Create(mock.Anything, "/d", "f", mock.Anything, mock.Anything).
		Run(func(context.Context, string, string, uint32, uint32) { s.b.attr.invalidate("/d/f") }).
		Return(innerH, &backend.Attr{Ino: 9, Mode: 0o100644}, proto.FsError_FS_OK).Once()
	_, _, st := s.b.Create(context.Background(), "/d", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit := s.b.dir.get("/d")
	s.Assert().False(hit)
}

// TestDirChmodDropsChildAttrs (#277): after a directory's mode changes, cached
// children must be re-checked by the server — a child's attr cached before
// the dir lost its search permission must not keep answering stat.
func (s *CachedBackendTestSuite) TestDirChmodDropsChildAttrs() {
	s.b.attr.putPositive("/d", &backend.Attr{Ino: 1, Mode: 0o40755})
	s.b.attr.putPositive("/d/f", &backend.Attr{Ino: 2, Mode: 0o100644})
	s.b.attr.putPositive("/other", &backend.Attr{Ino: 3, Mode: 0o100644})
	s.inner.EXPECT().SetAttr(mock.Anything, "/d", mock.Anything).
		Return(&backend.Attr{Ino: 1, Mode: 0o40600}, proto.FsError_FS_OK).Once()
	_, st := s.b.SetAttr(context.Background(), "/d", backend.SetAttrIn{Valid: backend.FATTR_MODE, Mode: 0o600})
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit, _ := s.b.attr.get("/d/f")
	s.False(hit, "child attr dropped")
	_, hit, _ = s.b.attr.get("/other")
	s.True(hit, "unrelated entries stay cached")
	a, hit, _ := s.b.attr.get("/d")
	s.Require().True(hit, "the dir itself is re-primed from the reply")
	s.Equal(uint32(0o40600), a.Mode)
}

// TestFileChmodKeepsSiblings: a plain file's chmod does not drop anything else.
func (s *CachedBackendTestSuite) TestFileChmodKeepsSiblings() {
	s.b.attr.putPositive("/d/f", &backend.Attr{Ino: 2, Mode: 0o100644})
	s.b.attr.putPositive("/d/g", &backend.Attr{Ino: 3, Mode: 0o100644})
	s.inner.EXPECT().SetAttr(mock.Anything, "/d/f", mock.Anything).
		Return(&backend.Attr{Ino: 2, Mode: 0o100600}, proto.FsError_FS_OK).Once()
	_, st := s.b.SetAttr(context.Background(), "/d/f", backend.SetAttrIn{Valid: backend.FATTR_MODE, Mode: 0o600})
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, hit, _ := s.b.attr.get("/d/g")
	s.True(hit)
}

// TestWriteGrowsCachedBlocks (#278): a write also raises the cached st_blocks
// — by the bytes written, capped at what the size can hold — so du right after
// a copy isn't 0. A sparse far write counts only its own bytes.
func (s *CachedBackendTestSuite) TestWriteGrowsCachedBlocks() {
	s.b.attr.putPositive("/f", &backend.Attr{Ino: 1, Size: 0, Blocks: 0})
	h, innerH := s.openCachedHandle("/f")
	s.inner.EXPECT().Write(mock.Anything, innerH, int64(0), mock.Anything).
		Return(uint32(4<<20), proto.FsError_FS_OK).Once()
	_, st := s.b.Write(context.Background(), h, 0, make([]byte, 4<<20))
	s.Require().Equal(proto.FsError_FS_OK, st)
	a, _, _ := s.b.attr.get("/f")
	s.Equal(uint64(8192), a.Blocks, "4 MiB dense write = 8192 512-byte blocks")

	s.b.attr.putPositive("/sparse", &backend.Attr{Ino: 2, Size: 0, Blocks: 0})
	h2, innerH2 := s.openCachedHandle("/sparse")
	s.inner.EXPECT().Write(mock.Anything, innerH2, int64(2<<30), mock.Anything).
		Return(uint32(1), proto.FsError_FS_OK).Once()
	_, st = s.b.Write(context.Background(), h2, 2<<30, []byte("x"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	a, _, _ = s.b.attr.get("/sparse")
	s.Equal(uint64(2<<30+1), a.Size)
	s.LessOrEqual(a.Blocks, uint64(8), "a sparse far write is not counted as fully allocated")
	s.Positive(a.Blocks)
}
