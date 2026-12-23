package cache

import (
	"bytes"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
)

type dirEntry struct {
	entries   []backend.DirEntry
	expiresAt time.Time
	epoch     atomic.Uint64 // trust epoch (see attrEntry.epoch)
	// local marks a listing this client synthesized (a Mkdir's known-empty
	// listing) or edited in place: complete, so it answers absent-name
	// lookups, but ListDir refetches it — only a server listing carries the
	// per-entry attrs and xattr names that keep `ls -la` free. It is kept in
	// memory only: writing a big listing to disk for each file created in it
	// cost more than fetching it again.
	local bool
	// ins is the gen/edit state the listing was inserted under. mutate edits
	// it only if every gen bump since was an edit: an invalidation that has
	// bumped the gen but not yet removed the entry (store.invalidateKey's
	// order) must not have its stale entry edited back to life.
	ins editToken
}

type dirCache struct {
	st     *store
	now    func() time.Time
	dirTTL time.Duration
	// gen guards against stale re-inserts (see invalGen).
	gen invalGen
	// prefixRemover deletes a path subtree from the disk tier (persist-backed
	// cache only); see attrCache.prefixRemover for the rationale.
	prefixRemover func(prefix string)

	// editMu serializes in-place listing edits (mutate); edits counts, per
	// gen stripe, the gen bumps that came from edits rather than
	// invalidations, so sibling local edits don't refuse each other.
	editMu sync.Mutex
	edits  [invalGenStripes]atomic.Uint64
	// testHookAfterCheck, when set (tests only), runs inside mutate after its
	// checks pass and before the edit is installed.
	testHookAfterCheck func()
}

func newDirCache(acct *accountant, dirTTL time.Duration, now func() time.Time, rec metrics.Recorder) *dirCache {
	if now == nil {
		now = time.Now
	}
	return &dirCache{st: newStore(acct, "dir", rec), now: now, dirTTL: dirTTL}
}

// get returns (entries, true) on a fresh hit, (nil, false) on miss or
// expiry. Returned slice is a copy; callers may not mutate the cached
// view.
func (c *dirCache) get(path string) ([]backend.DirEntry, bool) {
	out, hit, _ := c.lookup(path)
	return out, hit
}

// lookup is get plus the listing's trust epoch.
func (c *dirCache) lookup(path string) ([]backend.DirEntry, bool, uint64) {
	return c.read(path, false)
}

// lookupFetched is lookup for ListDir: a local (synthesized or edited)
// listing reads as a miss, so ListDir fetches a server listing instead.
func (c *dirCache) lookupFetched(path string) ([]backend.DirEntry, bool, uint64) {
	return c.read(path, true)
}

func (c *dirCache) read(path string, fetchedOnly bool) ([]backend.DirEntry, bool, uint64) {
	e := c.st.get(path)
	if e == nil {
		return nil, false, 0
	}
	de, _ := e.value.(*dirEntry) // dir store only holds *dirEntry
	// dirTTL=0 means "never expire on time alone"; Subscribe push or
	// explicit invalidation are the only eviction signals in that mode.
	if c.dirTTL > 0 && c.now().After(de.expiresAt) {
		c.st.remove(path)
		return nil, false, 0
	}
	if fetchedOnly && de.local {
		return nil, false, 0
	}
	out := make([]backend.DirEntry, len(de.entries))
	copy(out, de.entries)
	return out, true, de.epoch.Load()
}

// stamp returns path's cached listing trust epoch without copying it.
func (c *dirCache) stamp(path string) (uint64, bool) {
	e := c.st.get(path)
	if e == nil {
		return 0, false
	}
	de, _ := e.value.(*dirEntry)
	return de.epoch.Load(), true
}

// put caches a listing with no trust stamp (tests).
func (c *dirCache) put(path string, entries []backend.DirEntry) {
	c.putAt(path, entries, 0)
}

// putAt caches a listing stamped with trust epoch.
func (c *dirCache) putAt(path string, entries []backend.DirEntry, epoch uint64) {
	stored := make([]backend.DirEntry, len(entries))
	copy(stored, entries)
	de := &dirEntry{entries: stored, expiresAt: c.now().Add(c.dirTTL), ins: c.editToken(path)}
	de.epoch.Store(epoch)
	c.st.put(path, de, dirEntrySize(path, de))
}

// token captures path's invalidation generation (call BEFORE the ListDir RPC).
func (c *dirCache) token(path string) genToken { return c.gen.token(path) }

// current reports whether path's listing was not invalidated since tok.
func (c *dirCache) current(path string, tok genToken) bool { return c.gen.current(path, tok) }

// putAtIf caches a fetched listing unless path was invalidated since tok.
func (c *dirCache) putAtIf(path string, entries []backend.DirEntry, epoch uint64, tok genToken) {
	stored := make([]backend.DirEntry, len(entries))
	copy(stored, entries)
	de := &dirEntry{entries: stored, expiresAt: c.now().Add(c.dirTTL), ins: c.insertedUnder(path, tok)}
	de.epoch.Store(epoch)
	c.st.putChecked(path, de, dirEntrySize(path, de), func() bool { return c.gen.current(path, tok) })
}

// restamp marks the cached listing for path (if any) trusted in epoch.
// tok guards it like attrCache.restamp.
func (c *dirCache) restamp(path string, epoch uint64, tok genToken) {
	current := func() bool { return c.gen.current(path, tok) }
	if !current() {
		return
	}
	e := c.st.get(path)
	if e == nil {
		return
	}
	if de, _ := e.value.(*dirEntry); de != nil {
		de.epoch.Store(epoch)
		c.st.persistChecked(e, current) // keep the trust across a disk reload
	}
}

// editToken is what a local mutation captures BEFORE its RPC so that, after
// the RPC succeeds, it can edit the parent's cached listing in place
// (mutate) instead of dropping it.
type editToken struct {
	gen   genToken
	edits uint64
}

func (c *dirCache) editCounter(path string) *atomic.Uint64 {
	return &c.edits[c.gen.stripeIndex(path)]
}

// editToken captures path's generation and edit count (call BEFORE the RPC).
// The edit count is read first: mutate bumps it before the gen, so a racing
// edit can only make the token look staler (a refused edit), never fresher.
func (c *dirCache) editToken(path string) editToken {
	ed := c.editCounter(path).Load()
	return editToken{gen: c.gen.token(path), edits: ed}
}

// mutate applies a client-local change (fn) to path's cached listing in place.
// It refuses (returns false; the caller must invalidate) when the listing is
// not cached or when anything other than another local edit — a push
// invalidation, a local invalidation, a subtree invalidation — touched path
// since tok was captured. The edit bumps path's gen so a ListDir fetch that
// sampled the server before the mutation can't insert its stale listing over
// the edit. The listing keeps its expiry and trust epoch: an edit never
// upgrades trust.
func (c *dirCache) mutate(path string, tok editToken, servable func(epoch uint64) bool, fn func([]backend.DirEntry) []backend.DirEntry) bool {
	c.editMu.Lock()
	defer c.editMu.Unlock()
	stripe := c.gen.stripeOf(path)
	counter := c.editCounter(path)
	s0, ed0 := stripe.Load(), counter.Load()
	onlyEditsSince := func(t editToken) bool {
		return c.gen.prefix.Load() == t.gen.prefix && s0-t.gen.stripe == ed0-t.edits
	}
	if !onlyEditsSince(tok) {
		return false
	}
	e := c.st.get(path)
	if e == nil {
		return false
	}
	old, _ := e.value.(*dirEntry) // dir store only holds *dirEntry
	if c.dirTTL > 0 && c.now().After(old.expiresAt) {
		return false
	}
	// The entry itself must postdate every invalidation, and be servable:
	// keeping an untrusted listing alive would let a later revalidation
	// re-trust it against a newer dir attr.
	if !onlyEditsSince(old.ins) || !servable(old.epoch.Load()) {
		return false
	}
	if c.testHookAfterCheck != nil {
		c.testHookAfterCheck()
	}
	// Claim the next generation atomically: an invalidation landing after the
	// checks fails the CAS instead of being absorbed into the edit's token.
	if !stripe.CompareAndSwap(s0, s0+1) {
		return false
	}
	counter.Add(1)
	post := genToken{stripe: s0 + 1, prefix: tok.gen.prefix}
	cloned := make([]backend.DirEntry, len(old.entries))
	copy(cloned, old.entries)
	de := &dirEntry{entries: fn(cloned), expiresAt: old.expiresAt, local: true, ins: editToken{gen: post, edits: ed0 + 1}}
	de.epoch.Store(old.epoch.Load())
	if !old.local {
		c.dropDiskCopy(path)
	}
	return c.st.putChecked(path, de, dirEntrySize(path, de), func() bool { return c.gen.current(path, post) })
}

// dropDiskCopy deletes path's listing from the disk tier: a local listing is
// about to supersede it, and is not written there itself.
func (c *dirCache) dropDiskCopy(path string) {
	if c.st.remover != nil {
		c.st.remover(path)
	}
}

// insertedUnder is the ins stamp for a listing inserted with gen token tok
// (captured before its fetch). The insert is rejected if any bump landed
// since tok, and every edit bumps the gen, so the current edit count is the
// count as of tok whenever the insert sticks.
func (c *dirCache) insertedUnder(path string, tok genToken) editToken {
	return editToken{gen: tok, edits: c.editCounter(path).Load()}
}

// putEmptyIf caches an empty listing for a directory this client just created
// (known empty), unless path was invalidated since tok.
func (c *dirCache) putEmptyIf(path string, epoch uint64, tok genToken) {
	de := &dirEntry{expiresAt: c.now().Add(c.dirTTL), local: true, ins: c.insertedUnder(path, tok)}
	de.epoch.Store(epoch)
	c.dropDiskCopy(path)
	c.st.putChecked(path, de, dirEntrySize(path, de), func() bool { return c.gen.current(path, tok) })
}

// withEntry returns es with e added, replacing any entry of the same name.
func withEntry(es []backend.DirEntry, e backend.DirEntry) []backend.DirEntry {
	for i := range es {
		if es[i].Name == e.Name {
			es[i] = e
			return es
		}
	}
	return append(es, e)
}

// withoutName returns es without the entry called name (if any).
func withoutName(es []backend.DirEntry, name string) []backend.DirEntry {
	out := es[:0]
	for _, e := range es {
		if e.Name != name {
			out = append(out, e)
		}
	}
	return out
}

func (c *dirCache) invalidate(path string) {
	c.gen.bump(path)
	c.st.invalidateKey(path, func() { c.gen.bump(path) }) // see store.invalidateKey
}

// invalidatePrefix drops the listing for path and every descendant directory,
// across both tiers — the dir-cache half of subtree invalidation on a directory
// rename / recursive delete.
func (c *dirCache) invalidatePrefix(path string) {
	c.gen.bumpPrefix()
	var diskPrefix func()
	if c.prefixRemover != nil {
		diskPrefix = func() { c.prefixRemover(path) }
	}
	c.st.invalidateSubtree(path, diskPrefix, c.gen.bumpPrefix) // see store.invalidateKey
}

// dirPerEntryOverheadBytes is the non-name resident cost of one cached
// backend.DirEntry (struct fields + the name string header).
const dirPerEntryOverheadBytes = 64

// dirEntrySize estimates the real in-memory footprint of a cached listing.
// It accounts for the keyed path (stored twice — map key + entry key copy)
// and the actual entry-name bytes, not just a flat per-entry constant, so a
// directory of many long names is sized close to its true heap cost (#118).
func dirEntrySize(path string, de *dirEntry) int {
	n := 2*len(path) + 64 // path stored twice + dirEntry/store struct overhead
	for i := range de.entries {
		n += len(de.entries[i].Name) + dirPerEntryOverheadBytes
	}
	return n
}

// persistedDir is the on-disk shape of a cached listing.
type persistedDir struct {
	Entries   []backend.DirEntry
	ExpiresAt int64  // unix nanos
	Epoch     uint64 // trust epoch (see persistedAttr.Epoch)
}

// newDirCacheWithPersist constructs a dirCache that fronts the persist
// tier when p is non-nil. nil p falls back to newDirCache.
func newDirCacheWithPersist(acct *accountant, dirTTL time.Duration, now func() time.Time, p *persist.Persist, rec metrics.Recorder) *dirCache {
	if now == nil {
		now = time.Now
	}
	if p == nil {
		return newDirCache(acct, dirTTL, now, rec)
	}
	c := &dirCache{now: now, dirTTL: dirTTL}
	loader := func(key string) (any, int, bool) {
		raw, ok, err := p.GetDirBytes(key)
		if err != nil || !ok {
			return nil, 0, false
		}
		var pd persistedDir
		if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&pd); err != nil {
			return nil, 0, false
		}
		de := &dirEntry{entries: pd.Entries, expiresAt: time.Unix(0, pd.ExpiresAt), ins: c.editToken(key)}
		de.epoch.Store(pd.Epoch) // trusted only if still the live epoch
		return de, dirEntrySize(key, de), true
	}
	putter := func(key string, value any, _ int) {
		de, _ := value.(*dirEntry) // dir store only holds *dirEntry
		if de.local {
			return
		}
		pd := persistedDir{Entries: de.entries, ExpiresAt: de.expiresAt.UnixNano(), Epoch: de.epoch.Load()}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(pd); err != nil {
			return
		}
		_ = p.PutDirBytes(key, buf.Bytes())
	}
	remover := func(key string) { _ = p.DeleteDirBytes(key) }
	c.st = newStoreWithPersist(acct, loader, putter, remover, "dir", rec)
	c.st.inval = &c.gen
	c.prefixRemover = func(prefix string) { _ = p.DeleteDirPrefix(prefix) }
	return c
}
