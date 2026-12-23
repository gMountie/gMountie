package cache

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
)

// dataPersistQueueDepth bounds the async write-back queue for chunk persist.
// Each queued job references a chunk already held in the memory tier (no extra
// copy), so the cost is ~queue-of-pointers. Deep enough to absorb readahead
// bursts; when it overflows (disk can't keep up with streaming) the persist is
// dropped — the chunk stays in memory, a future cache miss at worst. See
// store.startAsyncPersist.
const dataPersistQueueDepth = 256

// dataCache stores file content as fixed-size chunks keyed by
// (path, chunkIndex). No TTL: entries are valid until explicitly
// invalidated by a Write/SetAttr(size)/Unlink/Rename on the path, or
// evicted under the global byte cap.
//
// Every chunk carries the server attr Version of the file it was read from
// (chunkVal.ver). The read path serves a chunk only when that version equals
// the file's current trusted version, so a chunk can never outlive the content
// it was sampled from — even if an invalidation was missed (no Subscribe
// replay across a disconnect, a disk tier left over from a previous mount, a
// rename over a cached path).
type dataCache struct {
	st             *store
	chunkSizeBytes int
	// persistCleaner / persistRangeCleaner clear the disk tier (nil for a
	// memory-only cache). They return false when the disk clean failed and the
	// path was poisoned instead.
	persistCleaner       func(path string) bool
	persistRangeCleaner  func(path string, firstIdx, lastIdx int)
	persistPrefixCleaner func(prefix string)
	// gens/globalGen track each path's invalidation generation (see
	// genCounter). Every invalidation bumps the generation BEFORE touching any
	// tier; a reader captures the generation before sampling the server and a
	// cache insert whose generation moved in between is dropped (store.putGen
	// post-check), so a sample taken before an invalidation can never be
	// re-inserted after it — in memory or on disk.
	gens      sync.Map // path -> *atomic.Uint64, lock-free on the read hot path
	globalGen atomic.Uint64
	// rec is the injected metrics sink (never nil — NewCachedBackend defaults it
	// to metrics.NopRecorder{}). Used to record the content-addressable dedupe hit
	// in the persist write-through.
	rec metrics.Recorder
}

// chunkVal is the data store's value: the chunk bytes plus the server attr
// Version they were read under.
type chunkVal struct {
	data []byte
	ver  uint64
}

func newDataCache(acct *accountant, chunkSizeBytes int, rec metrics.Recorder) *dataCache {
	c := &dataCache{st: newStore(acct, "data", rec), chunkSizeBytes: chunkSizeBytes, rec: rec}
	c.st.genOf = c.genOfKey
	c.st.groupOf = chunkPathOf
	return c
}

// genCounter returns path's generation counter. globalGen is a process-wide
// monotonic source: a bump stamps the path's counter with the next global value
// rather than a per-path +1, so generations are strictly increasing across the
// whole cache. That makes PRUNING a path's entry sound: a counter re-created
// after a delete is seeded from the current high-water (globalGen.Load()), so
// it can never alias a generation an in-flight reader or persist job captured
// before the delete. Generations are compared by EQUALITY only.
func (c *dataCache) genCounter(path string) *atomic.Uint64 {
	if v, ok := c.gens.Load(path); ok { // hot path: no allocation, no lock
		g, _ := v.(*atomic.Uint64)
		return g
	}
	seed := new(atomic.Uint64)
	seed.Store(c.globalGen.Load())
	actual, _ := c.gens.LoadOrStore(path, seed) // concurrent first-touchers converge
	g, _ := actual.(*atomic.Uint64)
	return g
}

func (c *dataCache) bumpGen(path string) { c.genCounter(path).Store(c.globalGen.Add(1)) }

// bumpGenPrefix bumps path and every tracked descendant (path + "/...").
func (c *dataCache) bumpGenPrefix(path string) {
	c.bumpGen(path)
	desc := path + "/"
	c.gens.Range(func(k, _ any) bool {
		if ks, _ := k.(string); strings.HasPrefix(ks, desc) {
			c.bumpGen(ks)
		}
		return true
	})
}

func (c *dataCache) genOfKey(key string) uint64 {
	path, _, ok := parseChunkKey(key)
	if !ok {
		return 0
	}
	return c.currentGen(path)
}

// ChunkSize returns the configured chunk size in bytes.
func (c *dataCache) ChunkSize() int { return c.chunkSizeBytes }

// Close flushes and stops the async persist worker (if started). Idempotent.
// cachedBackend.Close must call this before closing the persist tier so the
// worker's in-flight WriteChunk/PutChunkRef finish against an open DB.
func (c *dataCache) Close() {
	if c.st != nil {
		c.st.Close()
	}
}

// chunkKey returns the cache key for (path, chunkIndex). path is
// the FUSE-side path; chunkIndex is the zero-based chunk number.
// The "\x00" separator is impossible in valid file paths and so
// is a safe delimiter. Uses strconv.AppendInt to avoid the
// fmt.Sprintf allocation on the hot data-cache access path.
func chunkKey(path string, chunkIndex int) string {
	b := make([]byte, 0, len(path)+1+10)
	b = append(b, path...)
	b = append(b, 0)
	b = strconv.AppendInt(b, int64(chunkIndex), 10)
	return string(b)
}

// get returns the cached chunk for (path, chunkIndex), or nil on miss.
// Returned slice is the cached buffer; callers MUST NOT mutate it.
// (Read-through composition in backend.go always copies into the
// destination buffer before returning to the kernel.)
func (c *dataCache) get(path string, chunkIndex int) []byte {
	data, _ := c.getV(path, chunkIndex)
	return data
}

// getV returns the cached chunk and the server attr Version it was read under.
func (c *dataCache) getV(path string, chunkIndex int) ([]byte, uint64) {
	e := c.st.get(chunkKey(path, chunkIndex))
	if e == nil {
		return nil, 0
	}
	v, _ := e.value.(*chunkVal) // data store only holds *chunkVal
	if v == nil {
		return nil, 0
	}
	return v.data, v.ver
}

// put stores chunk bytes under (path, chunkIndex) with version 0 (tests). data
// is stored by reference — caller is responsible for not mutating it afterwards.
func (c *dataCache) put(path string, chunkIndex int, data []byte) {
	c.putGen(path, chunkIndex, data, c.currentGen(path), 0)
}

// putGen caches a chunk read under server version ver. gen is the path's
// invalidation generation captured by the caller BEFORE sampling the bytes: if
// an invalidation ran since, the insert is dropped (memory) and any deferred
// persist is dropped or undone (disk), so a pre-invalidation sample is never
// re-inserted after the invalidation.
func (c *dataCache) putGen(path string, chunkIndex int, data []byte, gen, ver uint64) {
	c.st.putGen(chunkKey(path, chunkIndex), &chunkVal{data: data, ver: ver}, len(data), gen)
}

// currentGen returns path's current invalidation generation.
func (c *dataCache) currentGen(path string) uint64 {
	return c.genCounter(path).Load()
}

// invalidatePath removes every chunk cached under any chunkIndex for
// the given path. Called by Write/SetAttr(size)/Unlink/Rename in backend.go.
//
// Order: bump, disk tier, bump again, memory.
//   - The first bump precedes the disk clean so an async persist queued under
//     the old generation is dropped/undone instead of re-writing a stale chunk
//     after the clean (#141).
//   - The second bump follows the disk clean: a reader that missed memory and
//     loaded the still-present stale DISK chunk sampled at most the first
//     bump's generation, so its insert after this point is dropped. (With one
//     bump, a reader sampling after it could load the stale disk chunk and
//     re-insert it as current.)
//   - Both precede the memory removal, so a reader whose sample predates this
//     call cannot re-insert in the gap between removal and bump.
func (c *dataCache) invalidatePath(path string) {
	c.bumpGen(path)
	clean := c.persistCleaner == nil || c.persistCleaner(path)
	c.bumpGen(path)
	c.st.removeGroup(path) // the path's chunks via the per-path index, no scan
	if clean {
		// Prune the path's generation entry now that every tier is cleared:
		// bounds the map under write/delete churn (the #118 shape). Sound
		// because the bump above advanced globalGen past any captured gen, so a
		// re-created counter seeds high and stale inserts still mismatch. A
		// poisoned path keeps its counter.
		c.gens.Delete(path)
	}
}

// invalidateRange removes chunks overlapping [off, off+size) for path.
// Used by Write, Allocate and CopyFileRange — they only need to
// invalidate the chunks the mutation touches. Same bump → disk → bump →
// memory order as invalidatePath.
func (c *dataCache) invalidateRange(path string, off, size int64) {
	if size <= 0 {
		return
	}
	first := int(off / int64(c.chunkSizeBytes))
	last := int((off + size - 1) / int64(c.chunkSizeBytes))
	c.bumpGen(path)
	if c.persistRangeCleaner != nil {
		c.persistRangeCleaner(path, first, last)
		c.bumpGen(path)
	}
	for i := first; i <= last; i++ {
		c.st.remove(chunkKey(path, i))
	}
}

// newDataCacheWithPersist constructs a dataCache that fronts persist's
// content-addressable chunk store. nil p falls back to newDataCache.
//
// Chunks go through WriteChunk/ReadChunk for bytes and
// PutChunkRef/GetChunkRef for index. invalidatePath uses the bulk
// persist.InvalidatePathChunks path rather than the per-key Remover
// (one bbolt cursor walk vs one txn per chunk).
func newDataCacheWithPersist(acct *accountant, chunkSizeBytes int, p *persist.Persist, rec metrics.Recorder) *dataCache {
	if p == nil {
		return newDataCache(acct, chunkSizeBytes, rec)
	}
	return newDataCacheWithChunkPersist(acct, chunkSizeBytes, p, rec)
}

// chunkPersist is the persist surface the data cache fronts. *persist.Persist
// satisfies it; tests inject fakes (e.g. one whose invalidation fails) to
// exercise the poison path deterministically.
type chunkPersist interface {
	GetChunkRef(path string, chunkIndex int) (persist.ChunkRef, bool, error)
	ReadChunk(hash [16]byte) ([]byte, error)
	WriteChunk(data []byte) (hash [16]byte, dedup bool, err error)
	PutChunkRef(path string, chunkIndex int, ref persist.ChunkRef) error
	InvalidatePathChunks(path string) error
	InvalidateChunkRange(path string, firstIdx, lastIdx int) error
}

// newDataCacheWithChunkPersist builds the persist-backed data cache over the
// chunkPersist seam. p must be non-nil.
func newDataCacheWithChunkPersist(acct *accountant, chunkSizeBytes int, p chunkPersist, rec metrics.Recorder) *dataCache {
	c := &dataCache{chunkSizeBytes: chunkSizeBytes, rec: rec}
	// poisoned tracks paths whose persist invalidation failed: while a path is
	// poisoned the disk tier is not authoritative for it, so the loader refuses
	// to serve disk chunks (avoids serving a stale hit after a write whose
	// invalidation was lost — the #113 family). Only a later SUCCESSFUL
	// invalidation clears the poison; write-through must not (persist is async,
	// so a deferred or disk-promoted write-through could otherwise resurrect
	// stale-serving — see the putter's NOTE).
	var poisoned sync.Map // path -> struct{}
	// persisting is the chunk the persist worker is writing right now. Its ref
	// may already be on disk although an invalidation has run since: until the
	// worker has checked (and undone) that, the loader must not serve it.
	var persisting atomic.Pointer[string]
	curGen := c.currentGen
	loader := func(key string) (any, int, bool) {
		path, idx, ok := parseChunkKey(key)
		if !ok {
			return nil, 0, false
		}
		if _, bad := poisoned.Load(path); bad {
			return nil, 0, false // a prior invalidation failed; never serve disk for this path
		}
		ref, ok, err := p.GetChunkRef(path, idx)
		if err != nil || !ok {
			return nil, 0, false
		}
		if k := persisting.Load(); k != nil && *k == key {
			return nil, 0, false
		}
		data, err := p.ReadChunk(ref.Hash)
		if err != nil {
			return nil, 0, false
		}
		if len(data) != int(ref.Size) {
			// Torn/partial chunk (crash between data write and index sync).
			// Treat as a miss so the caller refetches; the subsequent WriteChunk
			// with correct bytes repairs the file (Task 1 dedup-size check).
			return nil, 0, false
		}
		return &chunkVal{data: data, ver: ref.Version}, len(data), true
	}
	// onPersist is the invalidation-aware write-through: the store calls it from
	// the async worker with the full job (including the generation captured at
	// enqueue). It drops a job whose path was invalidated since enqueue, and
	// undoes a write that raced an invalidation, so a deferred persist can never
	// resurrect a stale chunk on disk.
	onPersist := func(job persistJob) {
		path, idx, ok := parseChunkKey(job.key)
		if !ok {
			return
		}
		persisting.Store(&job.key)
		defer persisting.Store(nil)
		// Drop if the path was invalidated after this job was queued: writing now
		// would re-add a chunk the invalidation already removed from disk.
		if curGen(path) != job.gen {
			return
		}
		cv, _ := job.value.(*chunkVal) // data store only holds *chunkVal
		if cv == nil {
			return
		}
		data := cv.data
		hash, dedup, err := p.WriteChunk(data)
		if err != nil {
			log.Log.Warn("persist chunk write-through failed; serving from memory only",
				zap.String("path", path), zap.Int("idx", idx), zap.Error(err))
			return
		}
		if dedup {
			c.rec.CacheDedupeHitInc()
		}
		if err := p.PutChunkRef(path, idx, persist.ChunkRef{Hash: hash, Size: uint32(len(data)), Version: cv.ver}); err != nil {
			log.Log.Warn("persist chunk-ref write-through failed; serving from memory only",
				zap.String("path", path), zap.Int("idx", idx), zap.Error(err))
			return
		}
		// TOCTOU close: an invalidation may have run between the generation check
		// above and the ref write just now — its disk clean would have executed
		// before our PutChunkRef, leaving our (now stale) chunk behind. If the
		// generation moved, undo our write so the disk tier cannot serve it; if
		// the undo itself fails, poison the path so the loader refuses the disk
		// tier until a later successful invalidation.
		//
		// NOTE: a successful write-through never CLEARS poison — only a
		// successful invalidation (persistCleaner/persistRangeCleaner) does, the
		// only event that definitively removes stale disk data.
		if curGen(path) != job.gen {
			if err := p.InvalidateChunkRange(path, idx, idx); err != nil {
				poisoned.Store(path, struct{}{})
				log.Log.Warn("persist write-vs-invalidation race undo failed; poisoning path",
					zap.String("path", path), zap.Int("idx", idx), zap.Error(err))
			}
			// A loader that read the ref before the undo, and looks at persisting
			// only after it is cleared, is refused by the new generation.
			c.bumpGen(path)
		}
	}
	// Per-key Remover is a no-op for data: the bulk persistCleaner and
	// persistRangeCleaner drive index+refcount invalidation efficiently.
	// The memory tier's per-key remove is still cheap (map delete). The putter
	// is nil because data write-through goes through onPersist so it can honour
	// the per-path generation.
	c.st = newStoreWithPersist(acct, loader, nil, func(string) {}, "data", rec)
	c.st.genOf = c.genOfKey
	c.st.groupOf = chunkPathOf
	c.st.onPersist = onPersist
	// Chunk persist does a per-chunk fsync (persist.WriteChunk); run it on a
	// background worker so the read path never blocks on disk. cachedBackend.Close
	// flushes this before closing the persist tier.
	c.st.startAsyncPersist(dataPersistQueueDepth)
	// The cleaners run AFTER the caller bumped the path's generation, so a
	// persist queued with the old generation is dropped (or, if mid-flight,
	// undone) by onPersist.
	c.persistCleaner = func(path string) bool {
		if err := p.InvalidatePathChunks(path); err != nil {
			poisoned.Store(path, struct{}{})
			log.Log.Warn("persist path invalidation failed; poisoning path to avoid serving stale cache",
				zap.String("path", path), zap.Error(err))
			return false
		}
		poisoned.Delete(path)
		return true
	}
	pp, hasPrefix := p.(interface{ InvalidatePrefixChunks(prefix string) error })
	c.persistPrefixCleaner = func(prefix string) {
		if !hasPrefix {
			return
		}
		if err := pp.InvalidatePrefixChunks(prefix); err != nil {
			// Descendant chunks left on disk are still never served stale: each
			// carries the version it was read under, and the read path rejects a
			// version mismatch. Log only.
			log.Log.Warn("persist subtree invalidation failed",
				zap.String("prefix", prefix), zap.Error(err))
		}
	}
	c.persistRangeCleaner = func(path string, firstIdx, lastIdx int) {
		if err := p.InvalidateChunkRange(path, firstIdx, lastIdx); err != nil {
			poisoned.Store(path, struct{}{})
			log.Log.Warn("persist range invalidation failed; poisoning path to avoid serving stale cache",
				zap.String("path", path), zap.Int("first", firstIdx), zap.Int("last", lastIdx), zap.Error(err))
			return
		}
		poisoned.Delete(path)
	}
	return c
}

// chunkPathOf is the data store's group key: a chunk key's file path.
func chunkPathOf(key string) string {
	if i := strings.IndexByte(key, 0); i >= 0 {
		return key[:i]
	}
	return key
}

// parseChunkKey is the inverse of chunkKey: splits "path\x00idx" back
// into (path, idx). Returns ok=false on malformed keys.
func parseChunkKey(key string) (string, int, bool) {
	i := strings.IndexByte(key, 0)
	if i < 0 {
		return "", 0, false
	}
	idx, err := strconv.Atoi(key[i+1:])
	if err != nil {
		return "", 0, false
	}
	return key[:i], idx, true
}
