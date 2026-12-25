package cache

import (
	"bytes"
	"encoding/gob"
	"sync/atomic"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/proto"
)

// attrEntry is the value stored in attrCache. negative=true means a
// prior Lookup returned ENOENT; attr is then nil. expiresAt is the
// absolute deadline at which the entry should be treated as a miss. epoch is
// the validity trust epoch the entry was fetched or last revalidated in (0 =
// never trusted, e.g. loaded from the disk tier); see validityTracker.
type attrEntry struct {
	attr      *backend.Attr
	negative  bool
	expiresAt time.Time
	epoch     atomic.Uint64
	// linkTotal is set for a file with several hard links: the entry holds
	// only while invalGen.total still has this value (see linkedAttrTTL).
	linkTotal uint64
	// seq is when the attr was asked for (see fileGen).
	seq atomic.Uint64
}

// linkedAttrTTL is the lifetime of a cached attr of a file with several hard
// links. The cache is keyed by path, and a change through another of its names
// is not seen under this one, so such an entry lives just long enough for the
// stats that follow a listing (ls -l), and dies with ANY local change or pushed
// event in between.
const linkedAttrTTL = time.Second

// linkedCurrent reports whether a hard-linked file's attr fetched at total may
// still be served: nothing changed locally since, and nothing is waiting to be
// flushed.
func (c *attrCache) linkedCurrent(total uint64) bool {
	return c.unflushed.Load() == 0 && total == c.gen.total.Load()
}

// wrote notes that ch may hold data the server has not seen.
func (c *attrCache) wrote(ch *cachedHandle) {
	if !ch.unflushed.Swap(true) {
		c.unflushed.Add(1)
	}
}

// flushing runs op, which sends ch's pending writes to the server, and then
// lets hard-linked attrs be cached again. A write racing op marks ch anew.
func (c *attrCache) flushing(fh backend.FileHandle, op func() proto.FsError) proto.FsError {
	ch, ok := fh.(*cachedHandle)
	pending := ok && ch.unflushed.Swap(false)
	st := op()
	if pending {
		c.gen.total.Add(1) // stats taken before the flush are out of date
		c.unflushed.Add(-1)
	}
	return st
}

func newAttrEntry(attr *backend.Attr, negative bool, expiresAt time.Time, epoch, seq uint64) *attrEntry {
	ae := &attrEntry{attr: attr, negative: negative, expiresAt: expiresAt}
	ae.epoch.Store(epoch)
	ae.seq.Store(seq)
	return ae
}

// attrCache is a thin TTL wrapper over a store. attrTTL and negativeTTL
// are taken from CacheConfig at construction.
type attrCache struct {
	st          *store
	now         func() time.Time
	attrTTL     time.Duration
	negativeTTL time.Duration
	// gen guards against stale re-inserts by fetches that raced an
	// invalidation (see invalGen).
	gen invalGen
	// files does the same for changes of a file that came under another name.
	files fileGen
	// unflushed counts the open handles with writes the server may not have
	// yet. Until they are flushed, a stat of ANOTHER name of the same file
	// returns the old size, so no hard-linked attr is cached or served.
	unflushed atomic.Int64
	// prefixRemover, when non-nil, deletes a whole path subtree from the disk
	// tier (set only for the persist-backed cache). The memory tier is handled
	// by st.removeMatching; the disk tier needs a separate prefix delete because
	// removeMatching only sees memory-resident keys — a descendant evicted to
	// disk would otherwise be loaded back stale after an ancestor rename.
	prefixRemover func(prefix string)
}

func newAttrCache(acct *accountant, attrTTL, negativeTTL time.Duration, now func() time.Time, rec metrics.Recorder) *attrCache {
	if now == nil {
		now = time.Now
	}
	return &attrCache{
		st:          newStore(acct, "attr", rec),
		now:         now,
		attrTTL:     attrTTL,
		negativeTTL: negativeTTL,
	}
}

// get returns (attr, true, true) on a positive hit, (nil, true, false)
// on a negative hit (ENOENT cached), or (nil, false, false) on a miss
// or expired entry. Two booleans (hit, positive) make the call sites
// readable without a third type.
//
// The returned *backend.Attr is the cached pointer (not a copy). Callers
// MUST NOT mutate it — a future handler that wrote through this
// pointer would silently corrupt the cache entry for every subsequent
// reader. dirCache copies the slice it returns for the same reason;
// attr is uncopied because real call sites today only read fields,
// but the no-mutate rule is contract, not enforcement.
func (c *attrCache) get(path string) (*backend.Attr, bool, bool) {
	a, hit, pos, _ := c.lookup(path)
	return a, hit, pos
}

// lookup is get plus the entry's trust epoch (0 on a miss).
func (c *attrCache) lookup(path string) (*backend.Attr, bool, bool, uint64) {
	e := c.st.get(path)
	if e == nil {
		return nil, false, false, 0
	}
	// attr store only holds *attrEntry; the assertion can't fail.
	ae, _ := e.value.(*attrEntry)
	// TTL=0 means "never expire on time alone"; expiry is driven solely
	// by Subscribe push invalidation or explicit cache ops.
	if ae.negative {
		if c.negativeTTL > 0 && c.now().After(ae.expiresAt) {
			c.st.remove(path)
			return nil, false, false, 0
		}
		return nil, true, false, ae.epoch.Load()
	}
	linked := !attrCacheable(ae.attr)
	if (linked || c.attrTTL > 0) && c.now().After(ae.expiresAt) ||
		linked && !c.linkedCurrent(ae.linkTotal) || !c.files.current(ae.attr.ID(), ae.seq.Load()) {
		c.st.remove(path)
		return nil, false, false, 0
	}
	return ae.attr, true, true, ae.epoch.Load()
}

// putPositive caches a Stat result with no trust stamp (tests; production code
// stamps the epoch the fetch began in via putPositiveAt).
func (c *attrCache) putPositive(path string, attr *backend.Attr) {
	c.putPositiveAt(path, attr, 0)
}

// attrCacheable reports whether attr may be cached under one path for the full
// TTL. A non-directory with more than one hard link is not: the cache is keyed
// by path, and a change through another of its names (a write, an unlink, a
// chmod) would leave this name's entry stale. A fetched one is kept for
// linkedAttrTTL at most — the WAL layer writes them through (multiLinked).
func attrCacheable(attr *backend.Attr) bool {
	return attr.Mode&syscall.S_IFMT == syscall.S_IFDIR || attr.Nlink <= 1
}

// putPositiveAt caches a successful Stat result stamped with trust epoch.
func (c *attrCache) putPositiveAt(path string, attr *backend.Attr, epoch uint64) {
	if attr == nil {
		return
	}
	if !attrCacheable(attr) {
		c.invalidate(path)
		return
	}
	ae := newAttrEntry(attr, false, c.now().Add(c.attrTTL), epoch, c.files.now())
	c.st.put(path, ae, attrEntrySize(path, ae))
}

// token captures path's invalidation generation; call BEFORE the fetch RPC
// whose result will be passed to putPositiveIf/putNegativeIf.
func (c *attrCache) token(path string) genToken {
	seq := c.files.now()
	tok := c.gen.token(path)
	tok.seq = seq
	return tok
}

// snapshot captures every path's invalidation generation; call BEFORE an RPC
// whose result carries attrs for paths not known in advance (ListDir).
func (c *attrCache) snapshot() *genSnapshot {
	seq := c.files.now()
	snap := c.gen.snapshot()
	snap.seq = seq
	return snap
}

// current reports whether path was not invalidated since tok.
func (c *attrCache) current(path string, tok genToken) bool { return c.gen.current(path, tok) }

// putReply caches the attrs a mutation RPC returned for path. tok was captured
// BEFORE the RPC; untouched reports whether no invalidation of path ran
// between then and the caller's own post-RPC invalidations (checked with
// current() right after the RPC). A peer's push event for path landing during
// the call means the reply may predate the peer's change: drop it. The same goes
// for a change of the file under another name.
func (c *attrCache) putReply(path string, attr *backend.Attr, epoch uint64, tok genToken, untouched bool) {
	if attr == nil {
		return
	}
	seq, before := c.files.changed(attr.ID()) // by the mutation itself
	if !untouched || before > tok.seq {
		c.invalidate(path)
		return
	}
	if !attrCacheable(attr) {
		// No token from before the RPC covers the file's other names.
		c.invalidate(path)
		return
	}
	after := c.gen.token(path)
	after.seq = seq
	c.putPositiveIf(path, attr, epoch, after)
}

// putNegativeReply caches ENOENT for a path the caller's own RPC just removed,
// unless a peer's change of path landed during the call (untouched=false,
// see putReply) — e.g. a peer re-created the name right after the removal.
func (c *attrCache) putNegativeReply(path string, epoch uint64, untouched bool) {
	if !untouched {
		return
	}
	c.putNegativeIf(path, epoch, c.gen.token(path))
}

// putPositiveIf caches a fetched Stat result unless path was invalidated after
// tok was captured (the result may predate that invalidation).
func (c *attrCache) putPositiveIf(path string, attr *backend.Attr, epoch uint64, tok genToken) {
	if attr == nil {
		return
	}
	if !c.files.current(attr.ID(), tok.seq) {
		c.st.remove(path)
		return
	}
	ttl, linked := c.attrTTL, !attrCacheable(attr)
	if linked {
		if !c.linkedCurrent(tok.total) {
			c.st.remove(path)
			return
		}
		ttl = linkedAttrTTL
	}
	ae := newAttrEntry(attr, false, c.now().Add(ttl), epoch, tok.seq)
	if linked {
		ae.linkTotal = tok.total
	}
	c.st.putChecked(path, ae, attrEntrySize(path, ae), func() bool { return c.gen.current(path, tok) })
}

// putNegativeIf caches a fetched ENOENT unless path was invalidated since tok.
func (c *attrCache) putNegativeIf(path string, epoch uint64, tok genToken) {
	ae := newAttrEntry(nil, true, c.now().Add(c.negativeTTL), epoch, 0)
	c.st.putChecked(path, ae, attrEntrySize(path, ae), func() bool { return c.gen.current(path, tok) })
}

// putNegative caches an ENOENT result with no trust stamp (tests).
func (c *attrCache) putNegative(path string) {
	c.putNegativeAt(path, 0)
}

// putNegativeAt caches an ENOENT result stamped with trust epoch.
func (c *attrCache) putNegativeAt(path string, epoch uint64) {
	ae := newAttrEntry(nil, true, c.now().Add(c.negativeTTL), epoch, 0)
	c.st.put(path, ae, attrEntrySize(path, ae))
}

// restamp marks the cached entry for path (if any) as trusted in epoch — a
// revalidation just confirmed it unchanged. In place (atomic), then written
// through so a later disk reload keeps the trust.
//
// tok was captured before the revalidation RPC: if path was invalidated since,
// the "unchanged" answer may predate the change and nothing is stamped. The
// disk write is re-checked too (persistChecked): an invalidation landing
// between reading the entry and writing it back would otherwise resurrect the
// stale entry on disk, trusted, for the next memory miss to load.
func (c *attrCache) restamp(path string, epoch uint64, tok genToken) {
	current := func() bool { return c.gen.current(path, tok) }
	if !current() {
		return
	}
	e := c.st.get(path)
	if e == nil {
		return
	}
	if ae, _ := e.value.(*attrEntry); ae != nil {
		ae.seq.Store(tok.seq)
		ae.epoch.Store(epoch)
		c.st.persistChecked(e, current)
	}
}

// invalidate drops the cached entry for path (positive or negative). The
// generation is bumped first so an in-flight fetch can't re-insert behind it.
func (c *attrCache) invalidate(path string) {
	c.gen.bump(path)
	// Disk, second bump, then memory — see store.invalidateKey.
	c.st.invalidateKey(path, func() { c.gen.bump(path) })
}

// invalidatePrefix drops the cached entry for path AND every descendant
// (path + "/..."), across both tiers. Used when a directory is moved/removed
// as one operation (rename, recursive delete): the per-key invalidate would
// leave descendant entries behind, which then resurface as phantom
// "already exists" results when a directory of the same name is recreated.
func (c *attrCache) invalidatePrefix(path string) {
	c.gen.bumpPrefix()
	var diskPrefix func()
	if c.prefixRemover != nil {
		diskPrefix = func() { c.prefixRemover(path) }
	}
	c.st.invalidateSubtree(path, diskPrefix, c.gen.bumpPrefix) // see store.invalidateKey
}

// bumpParentEntry refreshes a cached parent directory's attr after a file or
// symlink was created or removed in it, instead of evicting it. That advances the
// directory's mtime and ctime but leaves mode/uid/gid (what default_permissions
// checks) and nlink (regular-file/symlink children don't change a dir's link
// count) untouched — so the cached entry stays correct and the kernel's
// permission checks + the app's dir stats keep hitting cache instead of taking
// a full GetAttr per child. No-op when no positive entry is cached (the next
// Stat populates it). NOTE: only for files and symlinks; a Mkdir bumps
// the parent's nlink, so callers keep evicting the parent there.
func (c *attrCache) bumpParentEntry(path string) {
	tok := c.gen.token(path) // read-modify-write: an invalidation in between wins
	e := c.st.get(path)
	if e == nil {
		return
	}
	ae, _ := e.value.(*attrEntry)
	if ae == nil || ae.negative || ae.attr == nil {
		return
	}
	updated := *ae.attr // copy; never mutate the pointer get() shares with readers
	now := c.now()
	updated.Mtime = uint64(now.Unix())
	updated.Mtimensec = uint32(now.Nanosecond())
	updated.Ctime = uint64(now.Unix())
	updated.Ctimensec = uint32(now.Nanosecond())
	// Keep the prior trust stamp: a local create only proves the parent's
	// times moved, not that the rest of the cached entry is current.
	ne := newAttrEntry(&updated, false, now.Add(c.attrTTL), ae.epoch.Load(), ae.seq.Load())
	if !c.st.putChecked(path, ne, attrEntrySize(path, ne), func() bool { return c.gen.current(path, tok) }) {
		c.invalidate(path) // see bumpSize
	}
}

// bumpSize optimistically updates a cached positive entry after a local write
// whose highest touched offset is writtenEnd (off+n): it grows Size to at least
// writtenEnd and advances Mtime to now, WITHOUT an RPC — the writer is
// authoritative on the file's new minimum size. It writes a fresh entry rather
// than mutating the shared *backend.Attr that get() hands out (whose contract forbids
// mutation). It is a no-op (returns false) when no positive entry is cached; the
// next Stat then populates it and later writes bump that. Returns true when an
// entry was updated, so the caller can stamp the path verified to keep the
// post-write GetAttr served from cache.
//
// id is the file written to (zero = unknown): if path names another file by now,
// its entry is left alone.
func (c *attrCache) bumpSize(path string, id backend.FileID, writtenEnd, written int64, epoch uint64) bool {
	// A Stat or listing in flight sampled the file before this write: it must
	// not insert its older size afterwards (with or without an entry to bump).
	c.gen.bump(path)
	tok := c.gen.token(path) // read-modify-write: an invalidation in between wins
	seq, before := c.files.changed(id)
	e := c.st.get(path)
	if e == nil {
		return false
	}
	ae, _ := e.value.(*attrEntry)
	if ae == nil || ae.negative || ae.attr == nil {
		return false
	}
	if !attrCacheable(ae.attr) || ae.attr.Mode&(syscall.S_ISUID|syscall.S_ISGID) != 0 {
		// The next Stat asks the server: a write takes the setuid and setgid
		// bits off a file.
		c.st.remove(path)
		return false
	}
	if id.Ino == 0 {
		seq, before = c.files.changed(ae.attr.ID())
	} else if ae.attr.ID() != id {
		return false
	}
	if before > ae.seq.Load() { // changed under another name since
		c.st.remove(path)
		return false
	}
	updated := *ae.attr // copy; never mutate the pointer get() shares with readers
	if writtenEnd > 0 && uint64(writtenEnd) > updated.Size {
		updated.Size = uint64(writtenEnd)
	}
	// st_blocks: count the written bytes, capped at what the size can hold
	// (#278). Without it the create-time 0 stuck until the entry expired, so
	// du of a just-copied tree read 0. A rewrite of the same range may count
	// twice until the cap; a sparse far write counts only its own bytes.
	if written > 0 {
		maxBlocks := (updated.Size + 511) / 512
		updated.Blocks = min(maxBlocks, updated.Blocks+(uint64(written)+511)/512)
	}
	now := c.now()
	updated.Mtime = uint64(now.Unix())
	updated.Mtimensec = uint32(now.Nanosecond())
	ne := newAttrEntry(&updated, false, now.Add(c.attrTTL), epoch, seq)
	if !c.st.putChecked(path, ne, attrEntrySize(path, ne), func() bool { return c.gen.current(path, tok) }) {
		// Refused, maybe for a change elsewhere that shares the generation: the
		// entry still there has the size from before this write. Served, it made
		// mv and cp copy a shorter file.
		c.invalidate(path)
		return false
	}
	return true
}

// attrFixedOverheadBytes approximates the per-entry resident cost that does
// NOT scale with the path: the backend.Attr value, the attrEntry struct, the store
// entry struct, the container/list node, and amortised Go map bucket overhead.
const attrFixedOverheadBytes = 300

// attrEntrySize estimates the real in-memory footprint of a cached attr entry.
// The path string is stored TWICE (the map key and the store entry's key
// copy), so it dominates the cost for the long, distinct paths that drive the
// leak (git objects, sqlite temp files). The old flat 256 B ignored the key
// entirely and systematically under-counted, letting the maps grow in real
// heap far past the byte budget without eviction (issue #118).
func attrEntrySize(path string, _ *attrEntry) int {
	return 2*len(path) + attrFixedOverheadBytes
}

// persistedAttr is the on-disk shape. Negative entries persist false
// for attr; gob-zero for missing fields is fine.
type persistedAttr struct {
	Attr      *backend.Attr
	Negative  bool
	ExpiresAt int64 // unix nanos
	Version   uint64
	Epoch     uint64 // trust epoch (validityTracker); 0 in pre-epoch caches
	Seq       uint64 // see fileGen; means something only while Epoch is trusted
}

// newAttrCacheWithPersist constructs an attrCache that fronts the
// persist tier when p is non-nil. Loader gob-decodes attr bytes from
// the attr bucket; Putter gob-encodes and writes through; Remover
// deletes. nil p falls back to newAttrCache (memory-only).
func newAttrCacheWithPersist(acct *accountant, attrTTL, negativeTTL time.Duration, now func() time.Time, p *persist.Persist, rec metrics.Recorder) *attrCache {
	if now == nil {
		now = time.Now
	}
	if p == nil {
		return newAttrCache(acct, attrTTL, negativeTTL, now, rec)
	}
	c := &attrCache{
		now:         now,
		attrTTL:     attrTTL,
		negativeTTL: negativeTTL,
	}
	loader := func(key string) (any, int, bool) {
		raw, ok, err := p.GetAttrBytes(key)
		if err != nil || !ok {
			return nil, 0, false
		}
		var pa persistedAttr
		if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&pa); err != nil {
			return nil, 0, false
		}
		// The persisted epoch is trusted only if it is the LIVE epoch (an entry
		// evicted from memory and reloaded within the same epoch). A previous
		// mount's epochs never match (random per-mount base), so its entries
		// revalidate once.
		if !pa.Negative && pa.Attr != nil && !attrCacheable(pa.Attr) {
			return nil, 0, false // written before multiply-linked files went uncached
		}
		ae := newAttrEntry(pa.Attr, pa.Negative, time.Unix(0, pa.ExpiresAt), pa.Epoch, pa.Seq)
		return ae, attrEntrySize(key, ae), true
	}
	putter := func(key string, value any, _ int) {
		ae, _ := value.(*attrEntry) // store only holds *attrEntry

		pa := persistedAttr{Attr: ae.attr, Negative: ae.negative, ExpiresAt: ae.expiresAt.UnixNano(), Epoch: ae.epoch.Load(), Seq: ae.seq.Load()}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(pa); err != nil {
			return
		}
		_ = p.PutAttrBytes(key, buf.Bytes())
	}
	remover := func(key string) { _ = p.DeleteAttrBytes(key) }
	c.st = newStoreWithPersist(acct, loader, putter, remover, "attr", rec)
	c.st.inval = &c.gen
	c.prefixRemover = func(prefix string) { _ = p.DeleteAttrPrefix(prefix) }
	return c
}
