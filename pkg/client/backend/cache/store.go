package cache

import (
	"strings"
	"sync"

	"go.gmountie.dev/gmountie/pkg/client/metrics"
)

// store is a generic key→entry map that defers byte-accounting and
// eviction to a shared accountant. The store's API is intentionally
// thin; callers (attrCache, dirCache, dataCache) wrap it with their
// own TTL / type semantics.
//
// Concurrency: store.mu protects the map; accountant.mu protects the
// global LRU + byte budget. When both are held, the canonical order is
// accountant.mu OUTER, store.mu INNER — set by the eviction callback
// (accountant.evictLocked invokes store.removeKey while holding
// accountant.mu). Mutating-store paths (put, remove, removeMatching)
// therefore release store.mu BEFORE calling into the accountant; the
// 201a53b fix in store.put's replace path locks that invariant in.
//
// Persistence hooks (Loader, Putter, Remover) added in Sub-spec C let
// the store front a persistent backing tier. They are all optional —
// nil means "memory-only", matching the Sub-spec B behaviour.
//
// The eviction callback (removeKey) does NOT call Remover: memory
// eviction must leave on-disk entries alone per the Sub-spec C tier
// contract.
//
// cacheType is one of "attr", "dir", "data" — used only for metrics labels.
type store struct {
	mu        sync.RWMutex
	entries   map[string]*entry
	acct      *accountant
	loader    Loader
	putter    Putter
	remover   Remover
	cacheType string
	rec       metrics.Recorder

	// Async write-back persist (enabled per-store via startAsyncPersist;
	// used by the data store, whose putter does per-chunk fsync). When
	// asyncCh is non-nil, put() enqueues the putter to persistWorker
	// instead of calling it inline, so a slow disk write never blocks the
	// read path. nil => synchronous putter (attr/dir, and memory-only).
	asyncCh   chan persistJob
	asyncStop chan struct{}
	asyncDone chan struct{}
	closeOnce sync.Once

	// genOf and onPersist make async write-back invalidation-aware (set by the
	// data cache; nil for synchronous stores). genOf returns the current
	// invalidation generation for a key's path, captured into persistJob.gen at
	// enqueue. onPersist, when set, replaces the plain putter in the worker: it
	// receives the full job (including gen) so it can drop or undo a write whose
	// path was invalidated after the job was queued.
	genOf     func(key string) uint64
	onPersist func(job persistJob)

	// inval, when set (attr/dir stores), guards the loader promotion: a disk
	// read that raced an invalidation of the same key (memory removed, disk
	// delete not yet committed) must not be promoted into memory, or the
	// stale entry — with its persisted trust epoch — would be served as
	// trusted indefinitely.
	inval *invalGen

	// groupOf, when set (the data store: key → file path), maintains groups:
	// group → its keys in the memory tier, so removeGroup drops one file's
	// chunks without scanning every cached entry (invalidatePath ran a full
	// scan under the store lock on every unlink / truncate / push event).
	groupOf func(key string) string
	groups  map[string]map[string]struct{}

	// desc counts, per directory path, the memory-tier entries beneath it
	// (keyed by the entry's path: groupOf(key), else the key). A subtree
	// invalidation of a path with none — every push event for a deleted or
	// renamed FILE — then touches only the path's own entries instead of
	// scanning the whole store (a peer's `rm -rf` cost events × cache size).
	desc map[string]int
}

// pathOfKey is the file path an entry belongs to.
func (s *store) pathOfKey(key string) string {
	if s.groupOf != nil {
		return s.groupOf(key)
	}
	return key
}

// forAncestors calls fn for every proper ancestor directory of p ("" = the
// root included).
func forAncestors(p string, fn func(dir string)) {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			fn(p[:i])
		}
	}
	if p != "" {
		fn("")
	}
}

// subtreeCandidatesLocked returns the memory-tier keys of root and its
// descendants (caller holds s.mu): a full scan only when the index says
// something lies beneath root, else just root's own entries.
func (s *store) subtreeCandidatesLocked(root string) []string {
	slash := root + "/"
	if s.desc[root] > 0 {
		var keys []string
		for k := range s.entries {
			p := s.pathOfKey(k)
			if p == root || strings.HasPrefix(p, slash) {
				keys = append(keys, k)
			}
		}
		return keys
	}
	if s.groupOf != nil {
		keys := make([]string, 0, len(s.groups[root]))
		for k := range s.groups[root] {
			keys = append(keys, k)
		}
		return keys
	}
	if _, ok := s.entries[root]; ok {
		return []string{root}
	}
	return nil
}

// setLocked stores e under key (caller holds s.mu for writing).
func (s *store) setLocked(key string, e *entry) {
	if _, exists := s.entries[key]; !exists {
		if s.desc == nil {
			s.desc = map[string]int{}
		}
		forAncestors(s.pathOfKey(key), func(d string) { s.desc[d]++ })
	}
	s.entries[key] = e
	if s.groupOf == nil {
		return
	}
	g := s.groupOf(key)
	if s.groups == nil {
		s.groups = map[string]map[string]struct{}{}
	}
	set := s.groups[g]
	if set == nil {
		set = map[string]struct{}{}
		s.groups[g] = set
	}
	set[key] = struct{}{}
}

// delLocked deletes key (caller holds s.mu for writing).
func (s *store) delLocked(key string) {
	if _, exists := s.entries[key]; exists {
		forAncestors(s.pathOfKey(key), func(d string) {
			if s.desc[d]--; s.desc[d] <= 0 {
				delete(s.desc, d)
			}
		})
	}
	delete(s.entries, key)
	if s.groupOf == nil {
		return
	}
	g := s.groupOf(key)
	if set := s.groups[g]; set != nil {
		delete(set, key)
		if len(set) == 0 {
			delete(s.groups, g)
		}
	}
}

// removeGroup removes every memory-tier entry of group (see groupOf) and
// forwards each to the Remover — removeMatching for one group, without the
// scan. Falls back to nothing when the store has no grouping.
func (s *store) removeGroup(group string) {
	s.mu.Lock()
	set := s.groups[group]
	matched := make([]*entry, 0, len(set))
	for k := range set {
		if e, ok := s.entries[k]; ok {
			matched = append(matched, e)
		}
	}
	for _, e := range matched {
		s.delLocked(e.key)
	}
	s.mu.Unlock()
	for _, e := range matched {
		s.acct.remove(e)
		if s.remover != nil {
			s.remover(e.key)
		}
	}
}

// persistJob is one deferred write-through enqueued by put when async
// persist is enabled. gen is the path's invalidation generation captured at
// enqueue time (via store.genOf): the worker compares it against the current
// generation and drops the job if the path was invalidated since enqueue, so a
// deferred persist cannot resurrect a chunk on disk after its invalidation
// already ran (the async-persist stale-read race).
type persistJob struct {
	key   string
	value any
	size  int
	gen   uint64
}

// Loader returns a value loaded from a lower tier (disk persist).
// hit=false means the lower tier didn't have it.
type Loader func(key string) (value any, size int, hit bool)

// Putter writes through to a lower tier. Called synchronously after a
// store.put. nil putter disables write-through.
type Putter func(key string, value any, size int)

// Remover invalidates a key in the lower tier. Called by remove and
// removeMatching. nil remover disables persistence-side invalidation.
// NOT called by the accountant's eviction path — memory eviction
// must leave the on-disk entry intact.
type Remover func(key string)

func newStore(acct *accountant, cacheType string, rec metrics.Recorder) *store {
	return &store{entries: make(map[string]*entry), acct: acct, cacheType: cacheType, rec: rec}
}

func newStoreWithPersist(acct *accountant, loader Loader, putter Putter, remover Remover, cacheType string, rec metrics.Recorder) *store {
	return &store{entries: make(map[string]*entry), acct: acct, loader: loader, putter: putter, remover: remover, cacheType: cacheType, rec: rec}
}

// get returns the entry for key (or nil if absent). Promotes to MRU
// on hit. On memory miss with a loader configured, falls through:
// asks the loader, and on hit promotes the loaded value into the
// memory tier via put (which write-throughs to the putter — that's
// fine; promotion is structurally identical to insertion from the
// loader's point of view).
//
// Fires rec.CacheHitInc("memory", ...) on a memory tier hit,
// rec.CacheHitInc("disk", ...) on a loader (disk) hit; the miss is recorded by
// the backend caller (so expiry-invalidated entries also count correctly).
func (s *store) get(key string) *entry {
	s.mu.RLock()
	e, ok := s.entries[key]
	s.mu.RUnlock()
	if ok {
		s.acct.touch(e)
		s.rec.CacheHitInc("memory", s.cacheType)
		return e
	}
	if s.loader == nil {
		// Memory-only store: a miss here is the final answer.
		// Misses for memory-only stores are reported by the sub-cache
		// callers in backend.go (at the fall-through-to-inner sites)
		// so that expiry-invalidated entries also count correctly.
		return nil
	}
	// Capture the path's invalidation generation BEFORE sampling the lower
	// tier, then re-check after. The loader may read an MVCC snapshot that still
	// holds bytes a concurrent invalidation is removing; if the generation moved
	// during the read, those bytes may be stale — treat it as a miss so the
	// caller refetches from the authoritative source. (genOf is nil for stores
	// without per-path generations, e.g. attr/dir — then this is a plain load.)
	gen0 := uint64(0)
	if s.genOf != nil {
		gen0 = s.genOf(key)
	}
	var tok genToken
	if s.inval != nil {
		tok = s.inval.token(key)
	}
	value, size, hit := s.loader(key)
	if !hit {
		// Both tiers missed; caller (backend.go) bumps CacheMiss.
		return nil
	}
	if s.genOf != nil && s.genOf(key) != gen0 {
		// Invalidated mid-read; do not promote possibly-stale bytes.
		return nil
	}
	if s.inval != nil && !s.inval.current(key, tok) {
		return nil // invalidated mid-read (see store.inval)
	}
	s.rec.CacheHitInc("disk", s.cacheType)
	// Promote into the MEMORY tier only: the value came FROM the lower (disk)
	// tier, so it is already persisted there. Re-persisting it would, under a
	// racing invalidation, resurrect a chunk the cleaner just removed (the
	// async-persist stale-read race); a memory-only promotion never can.
	e = s.insertMem(key, value, size)
	if s.inval != nil && !s.inval.current(key, tok) {
		// An invalidation landed between the check above and the insert.
		s.removeIfSame(key, e)
		return nil
	}
	return e
}

// put inserts or replaces the entry for key and write-throughs (sync putter or
// async enqueue). It stamps the persist job with generation 0; stores with
// per-path invalidation generations (the data cache) use putGen instead so they
// can capture the generation at byte-sample time. attr/dir have synchronous
// putters, so the generation is irrelevant for them.
func (s *store) put(key string, value any, size int) {
	s.putGen(key, value, size, 0)
}

// putGen is put with an explicit invalidation generation stamped onto the async
// persist job (persistJob.gen). The data cache captures the generation at
// byte-sample time and threads it here, so a deferred persist whose path was
// invalidated since the sample is dropped (or undone) by onPersist rather than
// resurrecting a chunk on disk. The write-through runs outside the store lock so
// a slow disk write does not block reads.
func (s *store) putGen(key string, value any, size int, gen uint64) {
	e := s.insertMem(key, value, size)
	if s.genOf != nil && s.genOf(key) != gen {
		// An invalidation ran after the caller sampled these bytes (it bumps the
		// generation BEFORE removing from memory). Undo our insert — only if it
		// is still our entry — and skip the persist: re-inserting a
		// pre-invalidation sample would serve stale bytes with no TTL to heal it.
		s.removeIfSame(key, e)
		return
	}
	switch {
	case s.asyncCh != nil:
		// Async write-back: hand the (fsync-heavy) putter to the background
		// worker so the read path never blocks on disk. Drop on a full queue
		// — the entry stays in the memory tier, so losing the disk copy is
		// just a future cache miss, never data loss. asyncCh is never closed
		// (Close signals via asyncStop), so this send can't panic.
		select {
		case s.asyncCh <- persistJob{key: key, value: value, size: size, gen: gen}:
		default:
			s.rec.CachePersistDroppedInc()
		}
	case s.putter != nil:
		s.putter(key, value, size)
	}
}

// putChecked is put for a fetch-sourced value: it inserts and writes through,
// then re-checks stillCurrent; if an invalidation raced the insert it removes
// the entry it just inserted (memory, only if still its own) and the lower-tier
// copy. Returns false when the value was dropped.
func (s *store) putChecked(key string, value any, size int, stillCurrent func() bool) bool {
	if !stillCurrent() {
		return false
	}
	e := s.insertMem(key, value, size)
	if s.putter != nil {
		s.putter(key, value, size)
	}
	if stillCurrent() {
		return true
	}
	s.removeIfSame(key, e)
	if s.remover != nil {
		s.remover(key)
	}
	return false
}

// persistChecked writes e (already in the memory tier) through to disk, then
// re-checks stillCurrent: an invalidation that ran between the caller reading
// e and the disk write has already deleted the disk copy, so the write just
// resurrected it — undo it (and drop e from memory). Used by restamp, which
// re-persists an existing entry with a new trust stamp.
func (s *store) persistChecked(e *entry, stillCurrent func() bool) {
	if s.putter == nil {
		return
	}
	s.putter(e.key, e.value, e.size)
	if stillCurrent() {
		return
	}
	s.removeIfSame(e.key, e)
	if s.remover != nil {
		s.remover(e.key)
	}
}

// insertMem inserts or replaces the entry in the memory tier and updates the
// accountant. If a prior entry existed it is removed from the accountant first
// (so bytes don't double-count). The accountant work runs outside the store
// lock. Shared by putGen, putChecked and the loader promotion in get.
func (s *store) insertMem(key string, value any, size int) *entry {
	e := &entry{key: key, value: value, size: size, remove: s.removeKey}
	s.mu.Lock()
	prior, hadPrior := s.entries[key]
	s.setLocked(key, e)
	s.mu.Unlock()
	if hadPrior {
		s.acct.remove(prior)
	}
	s.acct.insert(e)
	return e
}

// removeIfSame removes key from the memory tier only if it still maps to e (a
// concurrent newer insert is left alone). Never touches the lower tier.
func (s *store) removeIfSame(key string, e *entry) {
	s.mu.Lock()
	cur, ok := s.entries[key]
	if ok && cur == e {
		s.delLocked(key)
	}
	s.mu.Unlock()
	if ok && cur == e {
		s.acct.remove(e)
	}
}

// startAsyncPersist enables async write-back for this store: put() enqueues the
// putter onto a bounded background worker instead of calling it inline, so a
// slow (fsync-heavy) disk write never blocks the read path. depth bounds the
// queue; an overflowing queue drops the persist (the entry stays in the memory
// tier — a lost disk copy is just a future miss). No-op if the store has no
// putter or async is already started. Call Close to flush+stop the worker.
func (s *store) startAsyncPersist(depth int) {
	if (s.putter == nil && s.onPersist == nil) || s.asyncCh != nil {
		return
	}
	if depth < 1 {
		depth = 1
	}
	s.asyncCh = make(chan persistJob, depth)
	s.asyncStop = make(chan struct{})
	s.asyncDone = make(chan struct{})
	go s.persistWorker()
}

// persistWorker drains the async persist queue, calling the putter for each
// job. On stop it drains whatever is still buffered (flush) and exits.
func (s *store) persistWorker() {
	defer close(s.asyncDone)
	for {
		select {
		case job := <-s.asyncCh:
			s.runPersist(job)
		case <-s.asyncStop:
			for {
				select {
				case job := <-s.asyncCh:
					s.runPersist(job)
				default:
					return
				}
			}
		}
	}
}

// runPersist executes one queued persist job. When onPersist is set (the data
// cache's invalidation-aware write-through), it receives the full job so it can
// honour persistJob.gen; otherwise the plain putter is called.
func (s *store) runPersist(job persistJob) {
	if s.onPersist != nil {
		s.onPersist(job)
		return
	}
	s.putter(job.key, job.value, job.size)
}

// Close stops the async persist worker (if started) after flushing buffered
// jobs. Idempotent; a no-op for synchronous (memory-only or inline-putter)
// stores. Must be called before the underlying persist tier is closed.
func (s *store) Close() {
	s.closeOnce.Do(func() {
		if s.asyncStop != nil {
			close(s.asyncStop)
			<-s.asyncDone
		}
	})
}

// remove deletes the entry for key from the memory tier and forwards
// to the configured Remover (which clears the persisted entry).
// Idempotent at both tiers.
func (s *store) remove(key string) {
	s.mu.Lock()
	e, ok := s.entries[key]
	if ok {
		s.delLocked(key)
	}
	s.mu.Unlock()
	if ok {
		s.acct.remove(e)
	}
	if s.remover != nil {
		s.remover(key)
	}
}

// invalidateKey removes key from both tiers for an INVALIDATION, in the order
// the loader-promotion guard needs: disk first, then bump (the caller's
// generation bump), then memory. A concurrent lookup that read the disk copy
// before the delete either inserts into memory before the memory delete (and
// is removed by it) or after it — by then bump has run, so its post-insert
// generation re-check (store.get) rejects it. Removing memory first left a
// window where a promotion of the stale disk copy landed after the memory
// delete but before the second bump, and survived (found by the torture
// harness: a peer's append was never seen). The caller bumps once more
// before calling (fetches that began earlier must not insert either).
func (s *store) invalidateKey(key string, bump func()) {
	if s.remover != nil {
		s.remover(key)
	}
	bump()
	s.mu.Lock()
	e, ok := s.entries[key]
	if ok {
		s.delLocked(key)
	}
	s.mu.Unlock()
	if ok {
		s.acct.remove(e)
	}
}

// removeKey is the eviction callback invoked by the accountant while
// holding accountant.mu. By design it does NOT call the Remover —
// memory eviction must leave the on-disk entry intact (the tier
// contract from Sub-spec C).
func (s *store) removeKey(key string) {
	s.mu.Lock()
	s.delLocked(key)
	s.mu.Unlock()
}

// removeMatching removes every entry whose key satisfies pred. Used
// by data cache's invalidate-by-path and dir's parent invalidations.
// Forwards each matched key to the Remover after the accountant work.
func (s *store) removeMatching(pred func(key string) bool) {
	s.mu.Lock()
	matched := make([]*entry, 0)
	for k, e := range s.entries {
		if pred(k) {
			matched = append(matched, e)
			s.delLocked(k)
		}
	}
	s.mu.Unlock()
	for _, e := range matched {
		s.acct.remove(e)
		if s.remover != nil {
			s.remover(e.key)
		}
	}
}

// size returns the number of entries (for tests).
func (s *store) size() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries)
}

// invalidateSubtree is invalidateMatching for root and its descendants, using
// the desc index to avoid the scan when nothing is cached beneath root.
func (s *store) invalidateSubtree(root string, diskPrefix func(), bump func()) {
	if diskPrefix != nil {
		diskPrefix()
	} else if s.remover != nil {
		s.mu.RLock()
		keys := s.subtreeCandidatesLocked(root)
		s.mu.RUnlock()
		for _, k := range keys {
			s.remover(k)
		}
	}
	bump()
	s.mu.Lock()
	keys := s.subtreeCandidatesLocked(root)
	matched := make([]*entry, 0, len(keys))
	for _, k := range keys {
		if e, ok := s.entries[k]; ok {
			matched = append(matched, e)
			s.delLocked(k)
		}
	}
	s.mu.Unlock()
	for _, e := range matched {
		s.acct.remove(e)
	}
}

// removeSubtree is removeMatching for root and its descendants (see
// invalidateSubtree).
func (s *store) removeSubtree(root string) {
	s.mu.Lock()
	keys := s.subtreeCandidatesLocked(root)
	matched := make([]*entry, 0, len(keys))
	for _, k := range keys {
		if e, ok := s.entries[k]; ok {
			matched = append(matched, e)
			s.delLocked(k)
		}
	}
	s.mu.Unlock()
	for _, e := range matched {
		s.acct.remove(e)
		if s.remover != nil {
			s.remover(e.key)
		}
	}
}
