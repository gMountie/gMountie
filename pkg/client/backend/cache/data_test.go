package cache

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/suite"

	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
)

type DataCacheTestSuite struct {
	suite.Suite
	c *dataCache
}

func (s *DataCacheTestSuite) SetupTest() {
	s.c = newDataCache(newAccountant(0, 0), 1024, metrics.NopRecorder{}) // 1 KiB chunks for arithmetic clarity
}

func (s *DataCacheTestSuite) TestMissAndPut() {
	s.Assert().Nil(s.c.get("/f", 0))
	s.c.put("/f", 0, []byte("abcd"))
	s.Assert().Equal([]byte("abcd"), s.c.get("/f", 0))
}

func (s *DataCacheTestSuite) TestDifferentPathsDisjoint() {
	s.c.put("/a", 0, []byte("1111"))
	s.c.put("/b", 0, []byte("2222"))
	s.Assert().Equal([]byte("1111"), s.c.get("/a", 0))
	s.Assert().Equal([]byte("2222"), s.c.get("/b", 0))
}

func (s *DataCacheTestSuite) TestInvalidatePathDropsAllChunks() {
	s.c.put("/f", 0, []byte("c0"))
	s.c.put("/f", 1, []byte("c1"))
	s.c.put("/f", 5, []byte("c5"))
	s.c.put("/other", 0, []byte("xx"))
	s.c.invalidatePath("/f")
	s.Assert().Nil(s.c.get("/f", 0))
	s.Assert().Nil(s.c.get("/f", 1))
	s.Assert().Nil(s.c.get("/f", 5))
	s.Assert().Equal([]byte("xx"), s.c.get("/other", 0))
}

func (s *DataCacheTestSuite) TestInvalidateRange() {
	// chunks: 0 = [0, 1023], 1 = [1024, 2047], 2 = [2048, 3071]
	s.c.put("/f", 0, make([]byte, 1024))
	s.c.put("/f", 1, make([]byte, 1024))
	s.c.put("/f", 2, make([]byte, 1024))
	// Write to bytes [500, 1500) touches chunks 0 and 1
	s.c.invalidateRange("/f", 500, 1000)
	s.Assert().Nil(s.c.get("/f", 0))
	s.Assert().Nil(s.c.get("/f", 1))
	s.Assert().NotNil(s.c.get("/f", 2))
}

func (s *DataCacheTestSuite) TestInvalidateRangeZeroSize() {
	s.c.put("/f", 0, make([]byte, 1024))
	s.c.invalidateRange("/f", 0, 0) // no-op
	s.Assert().NotNil(s.c.get("/f", 0))
}

func (s *DataCacheTestSuite) TestInvalidatePathDoesNotMatchPrefixOfOtherPath() {
	// /foo and /foobar both have a chunk; invalidatePath("/foo") must
	// only drop /foo's, not /foobar's. The "\x00" separator after
	// the path guarantees this.
	s.c.put("/foo", 0, []byte("a"))
	s.c.put("/foobar", 0, []byte("b"))
	s.c.invalidatePath("/foo")
	s.Assert().Nil(s.c.get("/foo", 0))
	s.Assert().NotNil(s.c.get("/foobar", 0))
}

func TestDataCacheTestSuite(t *testing.T) {
	suite.Run(t, new(DataCacheTestSuite))
}

// divergedPersist models the end-state of the persist cross-file divergence
// race (#1): a committed, refcount-1 index entry for (path,0) whose backing
// chunk FILE is missing (ReadChunk fails). It lets us execute the load-bearing
// severity claim — missing file maps to a cache MISS, never wrong data — in the
// cache loader rather than only asserting it by inspection.
type divergedPersist struct{ readErr error }

func (d *divergedPersist) GetChunkRef(_ string, idx int) (persist.ChunkRef, bool, error) {
	if idx != 0 {
		return persist.ChunkRef{}, false, nil
	}
	return persist.ChunkRef{Size: 16}, true, nil // index entry is present (committed)
}
func (d *divergedPersist) ReadChunk(_ [16]byte) ([]byte, error) { return nil, d.readErr } // file gone
func (d *divergedPersist) WriteChunk(_ []byte) ([16]byte, bool, error) {
	return [16]byte{}, false, nil
}
func (d *divergedPersist) PutChunkRef(_ string, _ int, _ persist.ChunkRef) error { return nil }
func (d *divergedPersist) InvalidatePathChunks(_ string) error                   { return nil }
func (d *divergedPersist) InvalidateChunkRange(_ string, _, _ int) error         { return nil }

// TestLoaderMissesOnDivergedChunkFile executes the severity-determining leg of
// the #1 verdict: when the index entry exists but its chunk file is gone (the
// race's end-state), the loader returns a MISS (get == nil), never the wrong
// bytes. This is what makes the race benign rather than severe — the caller
// refetches and self-heals.
func (s *DataCacheTestSuite) TestLoaderMissesOnDivergedChunkFile() {
	fake := &divergedPersist{readErr: errors.New("read chunk: no such file or directory")}
	c := newDataCacheWithChunkPersist(newAccountant(1<<20, 0), 1024, fake, metrics.NopRecorder{})
	s.Assert().Nil(c.get("/P2", 0),
		"index entry present but chunk file gone => loader miss, NOT wrong data served as a trusted hit")
}

// stalePersist is a fake chunkPersist that always serves a single stale chunk
// for (path,0) and fails invalidation. It lets us exercise the data cache's
// cleaner-error → poison-path wiring deterministically: a real *persist.Persist
// cannot both error on invalidation AND keep serving the stale ref (the index
// delete commits before the failable file op), so the persist is faked.
type stalePersist struct {
	stale         []byte
	invalidateErr error
}

func (s *stalePersist) GetChunkRef(_ string, idx int) (persist.ChunkRef, bool, error) {
	if idx != 0 {
		return persist.ChunkRef{}, false, nil
	}
	return persist.ChunkRef{Size: uint32(len(s.stale))}, true, nil
}
func (s *stalePersist) ReadChunk(_ [16]byte) ([]byte, error)                  { return s.stale, nil }
func (s *stalePersist) WriteChunk(_ []byte) ([16]byte, bool, error)           { return [16]byte{}, false, nil }
func (s *stalePersist) PutChunkRef(_ string, _ int, _ persist.ChunkRef) error { return nil }
func (s *stalePersist) InvalidatePathChunks(_ string) error                   { return s.invalidateErr }
func (s *stalePersist) InvalidateChunkRange(_ string, _, _ int) error         { return s.invalidateErr }

// TestInvalidatePathPoisonsOnPersistError proves that when the persist
// invalidation fails, the loader refuses to serve the stale disk chunk for that
// path (the #113-family serve-stale bug). After a failed invalidatePath, a get
// must miss rather than return the pre-write disk bytes.
func (s *DataCacheTestSuite) TestInvalidatePathPoisonsOnPersistError() {
	fake := &stalePersist{stale: []byte("stale-disk-bytes"), invalidateErr: errors.New("boom")}
	c := newDataCacheWithChunkPersist(newAccountant(1<<20, 0), 1024, fake, metrics.NopRecorder{})

	// Prime: the disk tier holds the stale chunk; a get loads it into memory.
	s.Require().Equal([]byte("stale-disk-bytes"), c.get("/f", 0), "loader serves disk chunk before invalidation")

	// A write invalidates the path, but persist invalidation fails.
	c.invalidatePath("/f")

	// The memory tier was cleared and the path is poisoned, so the loader must
	// NOT re-serve the stale disk chunk.
	s.Assert().Nil(c.get("/f", 0), "poisoned path must not serve stale disk chunk after failed invalidation")
}

// TestInvalidateRangePoisonsOnPersistError is the same guard for the range
// cleaner.
func (s *DataCacheTestSuite) TestInvalidateRangePoisonsOnPersistError() {
	fake := &stalePersist{stale: []byte("stale-disk-bytes"), invalidateErr: errors.New("boom")}
	c := newDataCacheWithChunkPersist(newAccountant(1<<20, 0), 1024, fake, metrics.NopRecorder{})

	s.Require().Equal([]byte("stale-disk-bytes"), c.get("/f", 0))
	c.invalidateRange("/f", 0, 1) // touches chunk 0
	s.Assert().Nil(c.get("/f", 0), "poisoned path must not serve stale disk chunk after failed range invalidation")
}

// recordingPersist records WriteChunk/PutChunkRef so a test can prove an
// invalidated-then-pruned persist job is dropped rather than written through.
type recordingPersist struct {
	wroteChunk bool
	putRef     bool
}

func (r *recordingPersist) GetChunkRef(string, int) (persist.ChunkRef, bool, error) {
	return persist.ChunkRef{}, false, nil
}
func (r *recordingPersist) ReadChunk([16]byte) ([]byte, error) { return nil, nil }
func (r *recordingPersist) WriteChunk([]byte) ([16]byte, bool, error) {
	r.wroteChunk = true
	return [16]byte{}, false, nil
}
func (r *recordingPersist) PutChunkRef(string, int, persist.ChunkRef) error {
	r.putRef = true
	return nil
}
func (r *recordingPersist) InvalidatePathChunks(string) error           { return nil }
func (r *recordingPersist) InvalidateChunkRange(string, int, int) error { return nil }

// TestPruneAfterInvalidateDoesNotResurrect is the regression lock for the
// gens-map prune. The cleaner now DELETES a path's generation entry to bound the
// map, and seeds any later re-creation from a process-wide monotonic high-water.
// This proves the prune is sound: a persist job captured BEFORE an invalidation
// must still be dropped by onPersist after the entry was pruned — never written
// through to disk (which would resurrect a stale chunk, the #141 race). A naive
// delete-to-zero re-creates the counter at 0, aliases the stale job's generation
// via onPersist's equality check, and writes it through — failing this test.
func (s *DataCacheTestSuite) TestPruneAfterInvalidateDoesNotResurrect() {
	rec := &recordingPersist{}
	c := newDataCacheWithChunkPersist(newAccountant(1<<20, 0), 1024, rec, metrics.NopRecorder{})
	defer c.Close()

	// A persist job for /f was enqueued at the path's initial generation.
	g0 := c.currentGen("/f")
	staleJob := persistJob{key: chunkKey("/f", 0), value: []byte("stale"), size: 5, gen: g0}

	// A write invalidates /f: this bumps the generation AND prunes the gens entry.
	c.invalidatePath("/f")

	// The re-created generation must NOT reset to the stale job's value — it seeds
	// from the high-water, so it is strictly newer.
	s.Require().NotEqual(g0, c.currentGen("/f"),
		"pruned generation must re-create from the high-water, not reset to the stale job's value")

	// Running the stale job's write-through now must DROP it (curGen != job.gen),
	// not write the stale chunk to disk.
	c.st.onPersist(staleJob)
	s.Assert().False(rec.wroteChunk, "stale persist job must be dropped after invalidate+prune, never resurrected on disk")
	s.Assert().False(rec.putRef, "stale persist job must not write a chunk ref after invalidate+prune")
}

// racingReaderPersist serves a stale disk chunk until it is invalidated and,
// DURING the invalidation, runs a concurrent reader's load-and-insert (hook).
type racingReaderPersist struct {
	stalePersist
	cleaned atomic.Bool // set on the async persist worker, read by readers
	hook    func()
	once    sync.Once // the persist worker cleans up again later; the reader does not come back
}

func (r *racingReaderPersist) GetChunkRef(path string, idx int) (persist.ChunkRef, bool, error) {
	if r.cleaned.Load() {
		return persist.ChunkRef{}, false, nil
	}
	return r.stalePersist.GetChunkRef(path, idx)
}

func (r *racingReaderPersist) InvalidatePathChunks(string) error {
	if r.hook != nil {
		r.once.Do(r.hook)
	}
	r.cleaned.Store(true)
	return nil
}

func (r *racingReaderPersist) InvalidateChunkRange(path string, _, _ int) error {
	return r.InvalidatePathChunks(path)
}

// readerDuringInvalidation models a reader that missed memory while the disk
// tier still held the stale chunk: it samples the generation, reads the stale
// bytes, and inserts them.
func readerDuringInvalidation(c *dataCache, path string) {
	gen := c.currentGen(path)
	c.putGen(path, 0, []byte("stale-disk-bytes"), gen, 0)
}

// TestInvalidatePathDropsReaderOfStaleDisk: a reader that loaded the stale
// disk chunk while the invalidation was in progress must not leave it in the
// memory tier. The old bump → memory → disk order let it re-insert the stale
// bytes under the post-bump generation, serving them as current.
func (s *DataCacheTestSuite) TestInvalidatePathDropsReaderOfStaleDisk() {
	fake := &racingReaderPersist{stalePersist: stalePersist{stale: []byte("stale-disk-bytes")}}
	c := newDataCacheWithChunkPersist(newAccountant(1<<20, 0), 1024, fake, metrics.NopRecorder{})
	defer c.Close()
	fake.hook = func() { readerDuringInvalidation(c, "/f") }

	c.invalidatePath("/f")
	s.Assert().Nil(c.get("/f", 0), "stale disk bytes read during the invalidation must not be served afterwards")
}

// TestInvalidateRangeDropsReaderOfStaleDisk is the same guard for the range
// path.
func (s *DataCacheTestSuite) TestInvalidateRangeDropsReaderOfStaleDisk() {
	fake := &racingReaderPersist{stalePersist: stalePersist{stale: []byte("stale-disk-bytes")}}
	c := newDataCacheWithChunkPersist(newAccountant(1<<20, 0), 1024, fake, metrics.NopRecorder{})
	defer c.Close()
	fake.hook = func() { readerDuringInvalidation(c, "/f") }

	c.invalidateRange("/f", 0, 1)
	s.Assert().Nil(c.get("/f", 0), "stale disk bytes read during the invalidation must not be served afterwards")
}

// lateUndoPersist stops the persist worker right after it wrote a chunk ref.
type lateUndoPersist struct {
	stalePersist
	mu      sync.Mutex
	ref     *persist.ChunkRef
	written chan struct{}
	resume  chan struct{}
}

func (p *lateUndoPersist) WriteChunk([]byte) ([16]byte, bool, error) { return [16]byte{1}, false, nil }

func (p *lateUndoPersist) PutChunkRef(_ string, _ int, ref persist.ChunkRef) error {
	p.mu.Lock()
	p.ref = &ref
	p.mu.Unlock()
	close(p.written)
	<-p.resume
	return nil
}

func (p *lateUndoPersist) GetChunkRef(string, int) (persist.ChunkRef, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ref == nil {
		return persist.ChunkRef{}, false, nil
	}
	return *p.ref, true, nil
}

func (p *lateUndoPersist) InvalidatePathChunks(string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ref = nil
	return nil
}

func (p *lateUndoPersist) InvalidateChunkRange(path string, _, _ int) error {
	return p.InvalidatePathChunks(path)
}

// TestChunkBeingPersistedIsNotLoaded: an invalidation ran while the worker was
// writing the chunk. Until the worker has undone that, its ref is on disk and
// must not be read back.
func (s *DataCacheTestSuite) TestChunkBeingPersistedIsNotLoaded() {
	stale := []byte("stale")
	p := &lateUndoPersist{stalePersist: stalePersist{stale: stale}, written: make(chan struct{}), resume: make(chan struct{})}
	c := newDataCacheWithChunkPersist(newAccountant(1<<20, 0), 1024, p, metrics.NopRecorder{})
	c.put("/f", 0, stale)
	c.invalidatePath("/g") // unrelated
	<-p.written
	p.mu.Lock()
	ref := p.ref
	p.mu.Unlock()
	c.invalidatePath("/f")
	p.mu.Lock()
	p.ref = ref // the write lands after the invalidation cleaned the disk
	p.mu.Unlock()
	s.Nil(c.get("/f", 0), "read while the worker has not checked yet")
	close(p.resume)
	c.Close()
	s.Nil(c.get("/f", 0), "undone")
}

// TestInvalidatePathUsesPerPathIndex: invalidating one file drops exactly its
// chunks via the per-path index (no scan), and the index never holds keys
// the memory tier no longer has (eviction and removal keep it in step).
func (s *DataCacheTestSuite) TestInvalidatePathUsesPerPathIndex() {
	c := newDataCache(newAccountant(3*1024, 0), 1024, metrics.NopRecorder{})
	c.put("/a", 0, make([]byte, 1024))
	c.put("/a", 1, make([]byte, 1024))
	c.put("/ab", 0, make([]byte, 1024)) // a prefix-sharing sibling
	s.Len(c.st.groups["/a"], 2)

	c.put("/b", 0, make([]byte, 1024)) // over the 3 KiB budget: evicts the LRU (/a#0)
	c.st.mu.RLock()
	for g, set := range c.st.groups {
		for k := range set {
			_, ok := c.st.entries[k]
			s.True(ok, "index entry %q of %q must be in the memory tier", k, g)
		}
	}
	c.st.mu.RUnlock()

	c.invalidatePath("/a")
	s.Nil(c.get("/a", 1))
	s.NotNil(c.get("/ab", 0), "a sibling sharing the name prefix is untouched")
	s.NotContains(c.st.groups, "/a", "an emptied group is dropped (no leak under churn)")
}
