// Package cache: backend.go is the integration glue. cachedBackend decorates
// an backend.FileSystemBackend with three sub-caches (attr, dir, data) sharing a
// single byte-budget accountant. Read ops are read-through; mutating ops
// invalidate the cache slices that they change.
package cache

import (
	"context"
	"sync/atomic"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	"go.gmountie.dev/gmountie/pkg/proto"

	"google.golang.org/grpc"
)

// DelegationOracle is consulted by the cache's revalidation fast-path. When a
// path is delegated, the holder is guaranteed a recall before any remote change
// can occur, so the cache may serve cached attrs without a GetAttrIfChanged RTT.
// Declare this interface in the cache package (not in the delegation package) to
// avoid an import cycle — *delegation.Manager satisfies it structurally at the
// wiring site in single.go.
type DelegationOracle interface {
	IsDelegated(path string) bool
}

// cachedBackend decorates an inner FileSystemBackend with three
// sub-caches sharing one accountant. Construct via NewCachedBackend;
// implements backend.FileSystemBackend.
//
// It overrides the read-through, invalidating, handle-wrapping, and lifecycle
// ops below. The pure unwrap-forward handle ops (Flush/Fsync/locks/Lseek) and
// the non-cached forwards (GetAttrIfChanged/Readlink) are in forward.go: both
// resolveHandle impls (memfs + gRPC) walk FileHandle.Unwrap(), so forwarding a
// wrapped *cachedHandle reaches the same leaf the old explicit
// unwrapHandle(fh) reached. Every op is written out, so a method added to
// FileSystemBackend does not compile until this layer handles it.
type cachedBackend struct {
	Inner backend.FileSystemBackend
	// open tracks open handles' paths so Rename/Unlink move or detach them.
	open       backend.OpenPaths
	cfg        Config
	acct       *accountant
	attr       *attrCache
	dir        *dirCache
	data       *dataCache
	xattr      *xattrCache
	getxattr   *getXAttrCache
	statfs     *statfsCache
	access     *accessCache
	validity   *validityTracker
	subscriber *subscribeConsumer
	subCancel  context.CancelFunc
	subDone    chan struct{} // closed when the subscriber goroutine exits
	// onRemote receives applied remote changes (kernel-cache invalidation by
	// the FUSE adapter). nil until SetRemoteChangeListener.
	onRemote atomic.Pointer[backend.RemoteChangeListener]
	// oracle is the optional delegation oracle. When non-nil, cached attrs for a
	// delegated path are served without a GetAttrIfChanged RTT — the delegation
	// guarantee (recall-before-change) makes revalidation redundant. Nil oracle
	// preserves the existing behavior exactly.
	oracle DelegationOracle
	// rec is the injected metrics sink. NewCachedBackend defaults a nil rec to
	// metrics.NopRecorder{}, so it is never nil and the emission sites (and the
	// sub-components it's threaded into) never have to nil-check.
	rec metrics.Recorder
	// persist is the on-disk backing store. Non-nil only when NewCachedBackend
	// was called with a non-nil *persist.Persist. Owned by this cachedBackend:
	// Close() shuts it down after stopping the subscriber.
	persist *persist.Persist
	span    spanSize
}

// invalidationSource is the one wire method the cache decorator needs from the
// gRPC client: opening the Subscribe stream that drives push-invalidation.
// NewCachedBackend takes this narrow interface instead of the full
// proto.RpcFsClient so the decorator can't reach past the FileSystemBackend
// abstraction into unrelated RPCs (AR-L1). proto.RpcFsClient satisfies it, so
// callers pass their existing client unchanged.
type invalidationSource interface {
	Subscribe(ctx context.Context, in *proto.SubscribeRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[proto.SubscribeEvent], error)
}

// NewCachedBackend wraps inner. cfg.MemoryMaxBytes <= 0 disables byte-cap
// eviction in the memory tier (entries live until invalidated or the process
// dies; the disk tier still respects DiskMaxBytes independently). p may be
// nil for memory-only operation. client and volume are used to start the
// Subscribe-based invalidation goroutine; pass nil client to disable it. rec is
// the metrics sink; a nil rec is replaced with metrics.NopRecorder{} so the
// cache and its sub-components never nil-check the recorder. oracle is the
// optional delegation oracle; pass nil to disable delegation-aware skipping.
func NewCachedBackend(inner backend.FileSystemBackend, cfg Config, p *persist.Persist, client invalidationSource, volume string, rec metrics.Recorder, oracle DelegationOracle) backend.FileSystemBackend {
	if rec == nil {
		rec = metrics.NopRecorder{}
	}
	acct := newAccountant(cfg.MemoryMaxBytes, deriveMaxEntries(cfg.MemoryMaxBytes))
	b := &cachedBackend{
		Inner:    inner,
		cfg:      cfg,
		acct:     acct,
		attr:     newAttrCacheWithPersist(acct, cfg.AttrTTL, cfg.NegativeTTL, nil, p, rec),
		dir:      newDirCacheWithPersist(acct, cfg.DirTTL, nil, p, rec),
		data:     newDataCacheWithPersist(acct, cfg.ChunkSizeBytes, p, rec),
		xattr:    newXAttrCache(acct, cfg.XAttrTTL, nil, rec),
		getxattr: newGetXAttrCache(cfg.XAttrTTL, nil),
		statfs:   newStatfsCache(cfg.StatFsTTL, nil),
		access:   newAccessCache(cfg.AttrTTL, nil),
		validity: newValidityTracker(),
		oracle:   oracle,
		persist:  p,
		rec:      rec,
	}
	if !cfg.SubscribeEnabled {
		// Subscribe disabled: freshness is TTL-driven only. Mark the
		// cache globally verified at construction so reads never pay an
		// extra GetAttrIfChanged RTT — the relaxed TTL is the sole
		// eviction signal in this mode.
		b.validity.markTrustAll()
	} else if client != nil && volume != "" {
		// Subscribe enabled and a real gRPC client is available: start
		// the push-invalidation goroutine. The validity tracker stays
		// unverified until the first HEARTBEAT arrives.
		ctx, cancel := context.WithCancel(context.Background())
		b.subCancel = cancel
		b.subscriber = newSubscribeConsumer(client, volume, &subscribeBackendAdapter{b}, b.validity, rec)
		b.subDone = make(chan struct{})
		go func() {
			defer close(b.subDone)
			b.subscriber.run(ctx)
		}()
	}
	// else: SubscribeEnabled=true but no client (test scenarios or future
	// offline mode) — tracker stays unverified; gating logic applies.
	return b
}

// Close stops the subscriber goroutine (if running), flushes the data cache's
// async persist worker, closes the persist tier (if owned), and closes the
// inner backend. Mount code calls Close before discarding a backend on Unmount.
func (b *cachedBackend) Close() error {
	if b.subCancel != nil {
		b.subCancel()
		// Wait for the subscriber to exit BEFORE closing the persist tier: an
		// event it is still applying invalidates disk entries, and doing that
		// on a closed bbolt DB is a data race (caught by -race in e2e).
		<-b.subDone
	}
	var errs []error
	// Flush the data cache's async persist worker BEFORE closing the persist
	// tier, so any in-flight WriteChunk/PutChunkRef complete against an open DB.
	if b.data != nil {
		b.data.Close()
	}
	if b.persist != nil {
		// Double-close is intentional and benign: mount.releaseVolume may also close
		// the same *persist.Persist on teardown; persist.Close is sync.Once-guarded.
		if err := b.persist.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := b.Inner.Close(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// subscribeBackendAdapter bridges cachedBackend to the subscribeBackendOps
// interface consumed by subscribeConsumer. Kept as a thin wrapper so the
// subscriber is independently testable without a full cachedBackend.
type subscribeBackendAdapter struct{ b *cachedBackend }

func (a *subscribeBackendAdapter) invalidateAttr(p string) {
	a.b.attr.invalidate(p)
	a.b.access.invalidate(p) // a remote attr (perm) change invalidates the access decision
}
func (a *subscribeBackendAdapter) invalidateData(p string) { a.b.data.invalidatePath(p) }
func (a *subscribeBackendAdapter) invalidateDir(p string)  { a.b.dir.invalidate(p) }
func (a *subscribeBackendAdapter) invalidateXAttr(p string) {
	a.b.xattr.invalidate(p)
	a.b.getxattr.invalidate(p)
}
func (a *subscribeBackendAdapter) notifyRemote(c backend.RemoteChange) {
	a.b.attr.files.changed(c.File)
	a.b.open.Remote(c)
	backend.NotifyRemoteChange(a.b.Inner, c)
	if l := a.b.onRemote.Load(); l != nil {
		(*l)(c)
	}
}

// SetRemoteChangeListener registers l to be told about every remote change
// after the cache applied it (backend.RemoteChangeSource).
func (b *cachedBackend) SetRemoteChangeListener(l backend.RemoteChangeListener) {
	if l == nil {
		b.onRemote.Store(nil)
		return
	}
	b.onRemote.Store(&l)
}

func (a *subscribeBackendAdapter) invalidateSubtree(p string) { a.b.invalidateSubtree(p) }

// InvalidateSubtree is the exported entry point for the delegation.CacheInvalidator
// interface. It delegates to the private invalidateSubtree so the delegation
// Manager can call it without access to the unexported type. The exported method
// is defined here so the delegation package does not need to import cache (which
// would create a cycle — cache already imports the delegation oracle interface).
func (b *cachedBackend) InvalidateSubtree(path string) { b.invalidateSubtree(path) }

// invalidateSubtree drops every cached entry for path and all its descendants
// across all sub-caches. A single directory rename or recursive delete moves or
// removes a whole subtree in one op; per-key invalidation leaves descendant
// entries behind, which then resurface as phantom "already exists" results (and
// potentially stale data) when a path of the same name is recreated (issue
// #159).
func (b *cachedBackend) invalidateSubtree(path string) {
	b.attr.invalidatePrefix(path)
	b.dir.invalidatePrefix(path)
	b.data.invalidatePrefix(path)
	b.xattr.invalidatePrefix(path)
	b.getxattr.invalidatePrefix(path)
	b.access.invalidatePrefix(path)
}

// InvalidatePath drops the cached entries for a SINGLE path (plus its parent's
// dir listing + attr) in O(1). The WAL layer calls it per FLUSHED op (once per
// flush, NOT per recorded op): a delegated-subtree mutation goes to the overlay
// and bypasses the cache's own Create/Unlink invalidation, so once the flush
// moves the entry to the server and clears the overlay, a read would otherwise
// serve a STALE cache hit — the just-created file missing from the parent
// listing (rm sees an "empty" dir → rmdir → ENOTEMPTY cascade) or a stale
// negative attr (readback ENOENT). A cache miss here is correct: the server is
// authoritative post-flush. Per-flush (not per-op) keeps the cache warm between
// flushes — only just-flushed paths go cold and re-fetch once — avoiding the
// per-op-invalidation RTT storm that starved npm install.
func (b *cachedBackend) InvalidatePath(p string) {
	parent := backend.ParentPath(p)
	b.attr.invalidate(p)
	b.data.invalidatePath(p)
	b.xattr.invalidate(p)
	b.getxattr.invalidate(p)
	b.access.invalidate(p)
	b.dir.invalidate(p)      // p's own listing (if p is a dir)
	b.dir.invalidate(parent) // parent's listing (p added/removed)
	b.attr.invalidate(parent)
}

// revalidateResult carries the outcome of a GetAttrIfChanged revalidation
// call made by the gating logic in Stat/Lookup/ListDir/Read.
type revalidateResult struct {
	notModified bool          // server confirmed version unchanged
	enoent      bool          // path is gone on the server
	freshAttrs  *backend.Attr // new attrs when version changed
	fallback    bool          // revalidation RPC itself failed; caller falls through to inner
	epoch       uint64        // trust epoch captured before the RPC; stamp freshAttrs with it
	tok         genToken      // invalidation token captured before the RPC
}

// revalidate calls GetAttrIfChanged on inner and interprets the result,
// updating the validity tracker and invalidating caches as appropriate.
func (b *cachedBackend) revalidate(ctx context.Context, path string, cachedVersion uint64) revalidateResult {
	// Capture the unverified epoch BEFORE the RPC. If a markGlobalUnverified
	// races us (the subscriber dropping the stream while this revalidation is
	// in flight), the stamp we later store carries this stale epoch and so is
	// non-authoritative — closing the CQ-M2 lost-update where a prior-epoch
	// stamp leaked into the new epoch and served stale attrs.
	epoch := b.validity.currentEpoch()
	tok := b.attr.token(path)
	dirTok := b.dir.token(path)
	// A listing is re-trusted by an unchanged dir attr only if both were
	// fetched or revalidated in the same epoch: within one epoch every change
	// event reached both, so they agree; across epochs an event may have been
	// lost between them (the listing older than the attr it'd be judged by).
	_, _, _, attrStamp := b.attr.lookup(path)
	dirStamp, dirCached := b.dir.stamp(path)
	attrs, notMod, st := b.Inner.GetAttrIfChanged(ctx, path, cachedVersion)
	if st != proto.FsError_FS_OK && st != proto.FsError_FS_ENOENT {
		b.rec.CacheRevalidationInc("error")
		return revalidateResult{fallback: true}
	}
	if notMod {
		// Unchanged: the cached attr (and a listing for a dir path) is trusted
		// for the rest of this epoch.
		b.attr.restamp(path, epoch, tok)
		if dirCached && dirStamp == attrStamp {
			b.dir.restamp(path, epoch, dirTok)
		} else if dirCached {
			b.dir.invalidate(path)
		}
		b.rec.CacheRevalidationInc("not_modified")
		return revalidateResult{notModified: true, epoch: epoch}
	}
	// Version changed or path gone: flush all three caches for this path.
	b.attr.invalidate(path)
	b.data.invalidatePath(path)
	b.dir.invalidate(path)
	b.dir.invalidate(backend.ParentPath(path))
	if st == proto.FsError_FS_ENOENT {
		b.attr.putNegativeIf(path, epoch, tok)
		b.rec.CacheRevalidationInc("enoent")
		return revalidateResult{enoent: true, epoch: epoch}
	}
	b.rec.CacheRevalidationInc("changed")
	return revalidateResult{freshAttrs: attrs, epoch: epoch, tok: tok}
}

// --- Read path ---

// GetAttrIfChanged is NOT overridden: it forwards to Inner unchanged
// (forward.go). It is the mechanism the gating logic in Stat/Lookup/
// ListDir/Read drives (via b.Inner.GetAttrIfChanged in revalidate), not a
// cacheable operation itself, so a bare forward is correct.

// cachedAttrLookup is the shared attr-cache read path behind Stat and Lookup.
// Both are byte-identical apart from the cache key and the miss/fallback fetch,
// so they differ only in `key` and the `fromInner` closure: get → fast-path
// (globally verified or this-epoch path-verified) → lightweight revalidation →
// outcome switch. fromInner both fetches from inner AND primes the attr cache
// (statFromInner / lookupFromInner), so it is the single fallback for a miss
// and for a revalidation-RPC failure.
func (b *cachedBackend) cachedAttrLookup(
	ctx context.Context,
	key string,
	fromInner func() (*backend.Attr, proto.FsError),
) (*backend.Attr, proto.FsError) {
	cached, hit, pos, stamp := b.attr.lookup(key)
	if !hit {
		return fromInner()
	}
	// Fast path: the entry was fetched or revalidated in the current trust
	// epoch, or the path is currently delegated (recall-before-change guarantee
	// makes a GetAttrIfChanged RTT redundant until the delegation is dropped).
	if b.validity.trusted(stamp) ||
		(b.oracle != nil && b.oracle.IsDelegated(key)) {
		if pos {
			return cached, proto.FsError_FS_OK
		}
		return nil, proto.FsError_FS_ENOENT
	}
	// Unverified: run lightweight revalidation.
	knownVersion := uint64(0)
	if cached != nil {
		knownVersion = cached.Version
	}
	r := b.revalidate(ctx, key, knownVersion)
	switch {
	case r.notModified:
		if pos {
			return cached, proto.FsError_FS_OK
		}
		return nil, proto.FsError_FS_ENOENT
	case r.enoent:
		return nil, proto.FsError_FS_ENOENT
	case r.freshAttrs != nil:
		b.attr.putPositiveIf(key, r.freshAttrs, r.epoch, r.tok)
		return r.freshAttrs, proto.FsError_FS_OK
	default: // fallback: revalidation RPC itself failed
		return fromInner()
	}
}

func (b *cachedBackend) Stat(ctx context.Context, p string) (*backend.Attr, proto.FsError) {
	return b.cachedAttrLookup(ctx, p, func() (*backend.Attr, proto.FsError) {
		return b.statFromInner(ctx, p)
	})
}

// statFromInner fetches attrs from inner and populates the attr cache.
func (b *cachedBackend) statFromInner(ctx context.Context, p string) (*backend.Attr, proto.FsError) {
	b.rec.CacheMissInc("attr")
	epoch := b.validity.currentEpoch() // before the RPC (see validityTracker.currentEpoch)
	tok := b.attr.token(p)             // before the RPC: a racing invalidation wins
	a, st := b.Inner.Stat(ctx, p)
	if st == proto.FsError_FS_OK && a != nil {
		b.attr.putPositiveIf(p, a, epoch, tok)
	} else if st == proto.FsError_FS_ENOENT {
		b.attr.putNegativeIf(p, epoch, tok)
	}
	return a, st
}

func (b *cachedBackend) Lookup(ctx context.Context, parent, name string) (*backend.Attr, proto.FsError) {
	full := backend.JoinPath(parent, name)
	return b.cachedAttrLookup(ctx, full, func() (*backend.Attr, proto.FsError) {
		if b.absentFromListing(parent, name) {
			b.rec.CacheHitInc("memory", "dir_negative")
			return nil, proto.FsError_FS_ENOENT
		}
		return b.lookupFromInner(ctx, parent, name, full)
	})
}

// absentFromListing reports whether parent's cached listing is complete and
// passes ListDir's trust gate, and has no entry called name. Unlike ListDir it
// also serves local (edited or mkdir-seeded) listings: they are complete, just
// not carrying the priming a server listing brings. Such a listing proves the name doesn't exist, so the kernel's
// pre-create LOOKUP of a new name costs no RPC. A listing is complete after a
// full ListDir or this client's own Mkdir, and local mutations keep it so by
// editing it in place; remote events only ever drop it. No negative attr is
// written: the listing stays the single source of truth.
func (b *cachedBackend) absentFromListing(parent, name string) bool {
	entries, hit, stamp := b.dir.lookup(parent)
	if !hit {
		return false
	}
	if !b.validity.trusted(stamp) && (b.oracle == nil || !b.oracle.IsDelegated(parent)) {
		return false
	}
	for i := range entries {
		if entries[i].Name == name {
			return false
		}
	}
	return true
}

// lookupFromInner fetches from inner and populates the attr cache.
func (b *cachedBackend) lookupFromInner(ctx context.Context, parent, name, full string) (*backend.Attr, proto.FsError) {
	b.rec.CacheMissInc("attr")
	epoch := b.validity.currentEpoch()
	tok := b.attr.token(full)
	a, st := b.Inner.Lookup(ctx, parent, name)
	if st == proto.FsError_FS_OK && a != nil {
		b.attr.putPositiveIf(full, a, epoch, tok)
	} else if st == proto.FsError_FS_ENOENT {
		b.attr.putNegativeIf(full, epoch, tok)
	}
	return a, st
}

func (b *cachedBackend) ListDir(ctx context.Context, p string) ([]backend.DirEntryPlus, proto.FsError) {
	if entries, hit, stamp := b.dir.lookupFetched(p); hit {
		// Gate on validity: a listing fetched or revalidated this epoch is
		// trusted; otherwise revalidate the directory's own attr. A delegated
		// path skips revalidation for the same reason as cachedAttrLookup.
		if b.validity.trusted(stamp) ||
			(b.oracle != nil && b.oracle.IsDelegated(p)) {
			return plusFromEntries(entries), proto.FsError_FS_OK
		}
		// Run revalidation on the directory itself.
		cached, _, pos := b.attr.get(p)
		if pos {
			knownVersion := uint64(0)
			if cached != nil {
				knownVersion = cached.Version
			}
			r := b.revalidate(ctx, p, knownVersion)
			switch {
			case r.notModified:
				// Directory attr unchanged; listing is still valid.
				// Re-fetch from dir cache (revalidate may not have changed it).
				if entries2, hit2, _ := b.dir.lookupFetched(p); hit2 {
					return plusFromEntries(entries2), proto.FsError_FS_OK
				}
				// Dir cache was evicted in the meantime; fall through to inner.
			case r.enoent:
				return nil, proto.FsError_FS_ENOENT
			case r.freshAttrs != nil:
				// Dir changed: revalidate flushed the dir cache; fall through to
				// listDirFromInner to replace the stale listing.
			default:
				// Fallback: revalidation RPC error; serve cached listing.
				return plusFromEntries(entries), proto.FsError_FS_OK
			}
		}
		// Dir cached but attr unverified/changed: fall through to inner.
	}
	return b.listDirFromInner(ctx, p)
}

// listDirFromInner fetches from inner, primes the attr cache from plus
// entries, and populates the dir cache.
func (b *cachedBackend) listDirFromInner(ctx context.Context, p string) ([]backend.DirEntryPlus, proto.FsError) {
	b.rec.CacheMissInc("dir")
	epoch := b.validity.currentEpoch()
	dirTok := b.dir.token(p) // any child change invalidates p's listing too
	// Children's attrs are only known after the RPC: snapshot every path's
	// generation now, so a push invalidation of a child landing while the
	// listing is in flight rejects that child's (older) attrs.
	attrSnap := b.attr.snapshot()
	entries, st := b.Inner.ListDir(ctx, p)
	if st == proto.FsError_FS_OK {
		// Prime the attr cache (standard positive TTL, same as Stat) from each
		// entry that carries attrs — this is the READDIRPLUS win: the kernel's
		// per-child LOOKUP after a readdir is served from cache with zero
		// backend calls. Entries with nil Attr (plus disabled, or the per-entry
		// stat failed server-side) prime nothing.
		stripped := make([]backend.DirEntry, len(entries))
		for i, e := range entries {
			stripped[i] = e.DirEntry
			if e.Attr != nil && b.dir.current(p, dirTok) {
				// Child attrs sampled with the listing: skip if the directory
				// (hence possibly this child) was invalidated meanwhile.
				child := backend.JoinPath(p, e.Name)
				b.attr.putPositiveIf(child, e.Attr, epoch, attrSnap.tokenAt(child))
			}
			if e.XattrListed {
				// Cache the names (empty == "no xattrs"), so the kernel's per-file
				// listxattr after this readdir is a local hit — the cold-pass win.
				b.xattr.put(backend.JoinPath(p, e.Name), e.XattrNames)
			}
		}
		// The dir cache keeps the plain dirent shape: per-path attrs live in
		// the attr cache only (one source of truth — duplicating them in the
		// listing would drift on per-path invalidation), and the persisted gob
		// format stays unchanged.
		b.dir.putAtIf(p, stripped, epoch, dirTok)
	}
	return entries, st
}

// plusFromEntries widens a cached dirent listing to the interface's
// []backend.DirEntryPlus shape. Cached listings carry no attrs (see
// listDirFromInner), so Attr is nil on every element — by the time a listing
// is served from cache, its attrs were already primed into the attr cache.
func plusFromEntries(entries []backend.DirEntry) []backend.DirEntryPlus {
	out := make([]backend.DirEntryPlus, len(entries))
	for i, e := range entries {
		out[i] = backend.DirEntryPlus{DirEntry: e}
	}
	return out
}

const (
	// prefetchSpanChunks is how many chunks a sequential cache miss over-reads
	// in ONE inner Read RPC. The server streams the span as a single sustained
	// stream (which fills the link — see the single-Read-RPC probe); fetching
	// chunks one per RPC instead stalls ~1 RTT each and defeats pipelining at
	// WAN. 16 * 1 MiB = 16 MiB per sequential reader, well within the memory
	// tier budget. The extra chunks are cached for the upcoming sequential reads.
	prefetchSpanChunks = 16
	// prefetchSeqThreshold is the consecutive in-order read count before the
	// over-read kicks in (mirrors the io-layer readahead threshold), so random
	// reads don't amplify bandwidth.
	prefetchSeqThreshold = 3
	// prefetchSpanTime bounds a span on a slow line: the reader waits for all of
	// it before it gets the first byte.
	prefetchSpanTime = 4 * time.Second
)

// spanSize is how much a sequential read fetches at once: as much as the line
// carried in prefetchSpanTime when it was last measured.
type spanSize struct{ rate atomic.Int64 } // bytes per second for one reader; 0 = unknown

func (s *spanSize) chunks(chunkSize int64) int {
	rate := s.rate.Load()
	if rate == 0 {
		return prefetchSpanChunks
	}
	return int(min(max(rate*int64(prefetchSpanTime/time.Second)/chunkSize, 1), prefetchSpanChunks))
}

// measured records that n bytes took d. Less than a chunk tells more about the
// round trip than about the line.
func (s *spanSize) measured(n int, d time.Duration, chunkSize int64) {
	if int64(n) >= chunkSize {
		s.rate.Store(max(int64(float64(n)/max(d.Seconds(), 1e-6)), 1))
	}
}

func (b *cachedBackend) Read(ctx context.Context, fh backend.FileHandle, off int64, dest []byte) (int, proto.FsError) {
	ch, ok := fh.(*cachedHandle)
	if !ok {
		return b.Inner.Read(ctx, fh, off, dest)
	}
	if ch.path.Detached() {
		// The file was unlinked/replaced while open: its path's cache entries
		// (attr version, chunks) belong to a different file, if any.
		return b.Inner.Read(ctx, ch.inner, off, dest)
	}
	// Pin the file's trusted attrs (served from the attr cache when trusted
	// this epoch, else one revalidation/stat). Cached chunks are served only if
	// they were read under this exact Version, and a short (EOF) chunk only if
	// it ends at this exact Size — so a missed invalidation can never surface
	// stale bytes. Without a trusted attr (e.g. the path was unlinked while
	// open) the cache is bypassed entirely.
	cur, ast := b.Stat(ctx, ch.path.Get())
	if ast != proto.FsError_FS_OK || cur == nil {
		return b.Inner.Read(ctx, ch.inner, off, dest)
	}
	if id := backend.HandleID(ch.inner); id.Ino != 0 && id != cur.ID() {
		// Another client replaced the file: the path's version and chunks are
		// the new file's, the bytes this handle reads are the old one's.
		return b.Inner.Read(ctx, ch.inner, off, dest)
	}
	ver, size := cur.Version, int64(cur.Size)
	chunkSize := int64(b.cfg.ChunkSizeBytes)
	// Decide once per FUSE read whether this is a sequential stream: if so, a
	// miss over-reads a span of chunks in one sustained inner Read RPC instead
	// of one-chunk-per-RPC (the WAN readahead-defeat fix).
	prefetch := ch.recordRead(int(off/chunkSize), prefetchSeqThreshold)
	total := 0
	for total < len(dest) {
		fileOff := off + int64(total)
		chunkIndex := int(fileOff / chunkSize)
		chunkStart := int64(chunkIndex) * chunkSize
		insideOff := int(fileOff - chunkStart)
		// How many bytes can we satisfy from this chunk?
		want := len(dest) - total
		if want > int(chunkSize)-insideOff {
			want = int(chunkSize) - insideOff
		}
		// Try cache first.
		cached, cver := b.data.getV(ch.path.Get(), chunkIndex)
		if cached != nil && (cver != ver ||
			(int64(len(cached)) < chunkSize && chunkStart+int64(len(cached)) != size)) {
			// Read under a different file version, or a short tail chunk that no
			// longer marks EOF (the file grew): stale. Drop the path's chunks.
			b.data.invalidatePath(ch.path.Get())
			cached = nil
		}
		if cached != nil {
			if insideOff >= len(cached) {
				// EOF mid-stream: insideOff is past the cached chunk's end
				// even though dest still has room. The chunk we have is the
				// last one and it's short, so the file ends here.
				return total, proto.FsError_FS_OK
			}
			avail := len(cached) - insideOff
			if avail < want {
				want = avail
			}
			n := copy(dest[total:total+want], cached[insideOff:insideOff+want])
			total += n
			// A short chunk (< chunkSize) is the file's last chunk; nothing
			// more to read from the backend regardless of dest's remaining
			// capacity. A full chunk just means advance to the next chunk.
			if int64(len(cached)) < chunkSize {
				return total, proto.FsError_FS_OK
			}
			continue
		}
		// Miss: fetch from inner. On a sequential stream, over-read a span of
		// chunks in ONE inner Read RPC (a single sustained server-stream fills
		// the link; per-chunk RPCs stall ~1 RTT each — the WAN readahead-defeat).
		// chunkStart is the requested chunk's start, so it's the first chunk of
		// the span; the extra chunks are cached for the upcoming sequential reads.
		spanChunks := 1
		if prefetch {
			spanChunks = b.span.chunks(chunkSize)
		}
		running, own := ch.claimFetch(chunkIndex, spanChunks)
		if running != nil {
			// A concurrent read is already fetching this chunk: take it from
			// the cache then, or ask for it if it did not stay there.
			<-running.done
			if running.st != proto.FsError_FS_OK && running.st != proto.FsError_FS_EINTR {
				return total, running.st
			}
			continue
		}
		if c, v := b.data.getV(ch.path.Get(), chunkIndex); c != nil && v == ver {
			ch.finishFetch(own, proto.FsError_FS_OK) // it arrived since we looked
			continue
		}
		spanChunks = own.end - own.start
		b.rec.CacheMissInc("data")
		// Capture the path's invalidation generation BEFORE sampling the server,
		// so the chunks cached below carry the generation as-of the read. If an
		// invalidation lands during/after the fetch, the persist of these chunks
		// is dropped (or undone) rather than resurrecting stale bytes on disk.
		spanGen := b.data.currentGen(ch.path.Get())
		buf := make([]byte, spanChunks*int(chunkSize))
		asked := time.Now()
		n, st := b.Inner.Read(ctx, ch.inner, chunkStart, buf)
		if st != proto.FsError_FS_OK {
			ch.finishFetch(own, st)
			return total, st
		}
		b.span.measured(n, time.Since(asked), chunkSize)
		if n == 0 {
			ch.finishFetch(own, st)
			return total, proto.FsError_FS_OK
		}
		// Cache every chunk the span returned: full chunks plus a final short
		// chunk (EOF). Copy each into its own buffer so evicting one chunk does
		// not pin the whole span's backing array. inner.Read only short-reads at
		// EOF (BackendClient's streaming Recv loop), so a short return ends the
		// file — the same invariant the single-chunk path relied on.
		for j := 0; j*int(chunkSize) < n; j++ {
			cs := j * int(chunkSize)
			ce := cs + int(chunkSize)
			if ce > n {
				ce = n
			}
			cbuf := make([]byte, ce-cs)
			copy(cbuf, buf[cs:ce])
			b.data.putGen(ch.path.Get(), chunkIndex+j, cbuf, spanGen, ver)
		}
		// Chunks cached; wake any waiters so they serve from cache.
		ch.finishFetch(own, st)
		// Serve the requested chunk — the first in the span, buf[0:served].
		served := n
		if served > int(chunkSize) {
			served = int(chunkSize)
		}
		if insideOff >= served {
			// EOF before our requested offset.
			return total, proto.FsError_FS_OK
		}
		avail := served - insideOff
		if avail < want {
			want = avail
		}
		copied := copy(dest[total:total+want], buf[insideOff:insideOff+want])
		total += copied
		// Short first chunk = file ends here; otherwise continue to the next
		// chunk (now served from the over-read cache).
		if served < int(chunkSize) {
			return total, proto.FsError_FS_OK
		}
	}
	return total, proto.FsError_FS_OK
}

func (b *cachedBackend) Access(ctx context.Context, p string, mode uint32) proto.FsError {
	if st, ok := b.access.get(p, mode); ok {
		return st
	}
	st := b.Inner.Access(ctx, p, mode)
	// Cache only stable access decisions; transient errors (EIO, timeouts, etc.)
	// must re-evaluate. The cache is invalidated on any perm/existence change.
	switch st {
	case proto.FsError_FS_OK, proto.FsError_FS_EACCES, proto.FsError_FS_EPERM, proto.FsError_FS_ENOENT:
		b.access.put(p, mode, st)
	}
	return st
}

// Readlink is NOT overridden: it forwards to Inner unchanged
// (forward.go). The link target is content of the link inode, not the
// inode's attrs — it's small (PATH_MAX) and rarely re-read, so we don't add a
// target cache yet.

// Symlink creates a new dirent (the link). Invalidates the parent dir +
// attr caches like Mkdir, and drops any negative-cached entry for the new
// path. The reply attrs prime the attr cache (like Create) so the kernel's
// immediate Lookup on the new link is a cache hit; nil attrs (server stat
// failed) leave the entry invalidated so the next Stat refetches.
// Link adds newPath to its parent's listing and caches the reply attrs under
// both names: they are one file, whose link count and ctime just changed.
// Parent nlink is unchanged (no subdirectory added).
func (b *cachedBackend) Link(ctx context.Context, oldPath, newPath string) (*backend.Attr, proto.FsError) {
	epoch := b.validity.currentEpoch()
	oldTok := b.attr.token(oldPath)
	tok := b.attr.token(newPath)
	parent := backend.ParentPath(newPath)
	ptok := b.dir.editToken(parent)
	a, st := b.Inner.Link(ctx, oldPath, newPath)
	if st != proto.FsError_FS_OK {
		b.dir.invalidate(parent) // the op may have run server-side (see mutationFailed)
		b.attr.invalidate(oldPath)
		return nil, st
	}
	untouched := b.attr.current(newPath, tok)
	oldUntouched := b.attr.current(oldPath, oldTok)
	b.addToParent(parent, ptok, backend.BaseName(newPath), a, untouched)
	b.attr.bumpParentEntry(parent)
	for _, p := range []string{oldPath, newPath} {
		b.attr.invalidate(p)
		b.access.invalidate(p)
	}
	b.attr.putReply(newPath, a, epoch, tok, untouched)
	b.attr.putReply(oldPath, a, epoch, oldTok, oldUntouched)
	return a, proto.FsError_FS_OK
}

func (b *cachedBackend) Symlink(ctx context.Context, target, linkPath string) (*backend.Attr, proto.FsError) {
	epoch := b.validity.currentEpoch()
	tok := b.attr.token(linkPath)
	parent := backend.ParentPath(linkPath)
	ptok := b.dir.editToken(parent)
	a, st := b.Inner.Symlink(ctx, target, linkPath)
	if st != proto.FsError_FS_OK {
		b.dir.invalidate(parent) // the op may have run server-side (see mutationFailed)
		return nil, st
	}
	untouched := b.attr.current(linkPath, tok)
	b.addToParent(parent, ptok, backend.BaseName(linkPath), a, untouched)
	b.attr.bumpParentEntry(parent) // #158: symlink create doesn't change parent nlink (see Create)
	b.attr.invalidate(linkPath)
	b.access.invalidate(linkPath)
	b.attr.putReply(linkPath, a, epoch, tok, untouched)
	return a, proto.FsError_FS_OK
}

func (b *cachedBackend) StatFs(ctx context.Context, p string) (*backend.StatFs, proto.FsError) {
	if v, ok := b.statfs.get(p); ok {
		return v, proto.FsError_FS_OK
	}
	v, st := b.Inner.StatFs(ctx, p)
	if st == proto.FsError_FS_OK {
		b.statfs.put(p, v)
	}
	return v, st
}

// GetXAttr is read-through against the advisory getxattr cache. The big win is
// caching the NEGATIVE answer (ENO_XATTR / ENOTSUP / ENOSYS): the kernel and
// tools like npm probe security.capability / system.posix_acl_* on nearly every
// file, and absent those caches each probe was one ~WAN-RTT RPC. Caching the
// full value also collapses the app's two-call size-probe (size=0 then real
// read) — node.go re-derives ERANGE from len(data), so it still works from a
// cached value. Only stable statuses are cached; transient errors re-evaluate.
func (b *cachedBackend) GetXAttr(ctx context.Context, p, attr string) ([]byte, proto.FsError) {
	if data, st, ok := b.getxattr.get(p, attr); ok {
		return data, st
	}
	data, st := b.Inner.GetXAttr(ctx, p, attr)
	switch st {
	case proto.FsError_FS_OK, proto.FsError_FS_ENO_XATTR, proto.FsError_FS_ENOTSUP, proto.FsError_FS_ENOSYS:
		b.getxattr.put(p, attr, data, st)
	}
	return data, st
}

// SetXAttr stores an extended attribute, then drops the cached names list, the
// per-attr value cache, and the attr entry: an xattr write bumps the inode
// ctime, so the cached attr version is now stale too.
func (b *cachedBackend) SetXAttr(ctx context.Context, p, attr string, data []byte, flags uint32) proto.FsError {
	st := b.Inner.SetXAttr(ctx, p, attr, data, flags)
	if st == proto.FsError_FS_OK {
		b.xattr.invalidate(p)
		b.getxattr.invalidate(p)
		b.attr.invalidate(p)
	}
	return st
}

// RemoveXAttr deletes an extended attribute; same invalidation as SetXAttr.
func (b *cachedBackend) RemoveXAttr(ctx context.Context, p, attr string) proto.FsError {
	st := b.Inner.RemoveXAttr(ctx, p, attr)
	if st == proto.FsError_FS_OK {
		b.xattr.invalidate(p)
		b.getxattr.invalidate(p)
		b.attr.invalidate(p)
	}
	return st
}

// ListXAttr is read-through against the advisory xattr cache. It serves on
// TTL + invalidation only (no GetAttrIfChanged revalidation): a stale names
// list is at worst a wrong ls "+" indicator, never an enforcement decision.
func (b *cachedBackend) ListXAttr(ctx context.Context, p string) ([]string, proto.FsError) {
	if names, hit := b.xattr.get(p); hit {
		return names, proto.FsError_FS_OK
	}
	names, st := b.Inner.ListXAttr(ctx, p)
	if st == proto.FsError_FS_OK {
		b.xattr.put(p, names)
	}
	return names, st
}

// GetLk is NOT overridden: it forwards to Inner unchanged (forward.go). The
// cache holds no lock state, and forwarding the wrapped *cachedHandle reaches the leaf because Inner's resolveHandle walks
// FileHandle.Unwrap() (same leaf the old explicit unwrapHandle reached).

// --- Open / Create / file-handle ops ---

// noteOpened caches the attributes an open of p returned, so that whoever opens
// a file sees it as it is now, even if the news of a change is still on its way.
// epoch and tok were captured before the open.
func (b *cachedBackend) noteOpened(p string, a *backend.Attr, epoch uint64, tok genToken) {
	if a == nil {
		return
	}
	if old, _, pos, trusted := b.attr.lookup(p); pos && trusted == epoch && old.ID() == a.ID() && old.Version == a.Version {
		return // nothing new, and no write to the disk tier per open
	}
	b.attr.putPositiveIf(p, a, epoch, tok)
}

func (b *cachedBackend) Open(ctx context.Context, p string, flags uint32) (backend.FileHandle, proto.FsError) {
	epoch := b.validity.currentEpoch()
	tok := b.attr.token(p)
	h, st := b.Inner.Open(ctx, p, flags)
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	if a, _, pos := b.attr.get(p); pos && a.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		if id := backend.HandleID(h); id.Ino != 0 && id != a.ID() {
			b.InvalidatePath(p) // the file was replaced; what is cached is the old one's
		}
	}
	b.noteOpened(p, backend.OpenedAttr(h), epoch, tok)
	return b.track(newCachedHandle(h, p)), proto.FsError_FS_OK
}

// track registers an open handle's path so renames move it.
func (b *cachedBackend) track(ch *cachedHandle) *cachedHandle {
	b.open.Add(ch.path)
	return ch
}

func (b *cachedBackend) Create(ctx context.Context, parent, name string, flags, mode uint32) (backend.FileHandle, *backend.Attr, proto.FsError) {
	full := backend.JoinPath(parent, name)
	epoch := b.validity.currentEpoch()
	tok := b.attr.token(full)
	ptok := b.dir.editToken(parent)
	h, a, st := b.Inner.Create(ctx, parent, name, flags, mode)
	if st != proto.FsError_FS_OK {
		b.dir.invalidate(parent) // the op may have run server-side (see mutationFailed)
		return nil, nil, st
	}
	untouched := b.attr.current(full, tok)
	b.addToParent(parent, ptok, name, a, untouched)
	// #158: refresh the parent's mtime/ctime instead of evicting it. Adding a
	// regular-file entry doesn't change the parent's mode/uid/gid (what
	// default_permissions checks) or nlink, so the cached parent stays correct
	// and the kernel's ancestor permission checks + the app's dir stats keep
	// hitting cache rather than taking a full GetAttr per created child.
	b.attr.bumpParentEntry(parent)
	b.attr.invalidate(full) // drop any negative entry from a prior failed Stat
	b.access.invalidate(full)
	// #160: a brand-new file provably has no file capabilities, so prime a
	// negative security.capability so the kernel's per-write killpriv probe is a
	// local cache hit instead of one RPC per written file. A later SetXAttr on
	// this path invalidates the getxattr cache, so this can't go stale.
	b.getxattr.put(full, securityCapabilityXAttr, nil, proto.FsError_FS_ENO_XATTR)
	b.attr.putReply(full, a, epoch, tok, untouched)
	return b.track(newCachedHandle(h, full)), a, proto.FsError_FS_OK
}

func (b *cachedBackend) Write(ctx context.Context, fh backend.FileHandle, off int64, data []byte) (uint32, proto.FsError) {
	if ch, ok := fh.(*cachedHandle); ok {
		b.attr.wrote(ch)
	}
	n, st := b.Inner.Write(ctx, unwrapHandle(fh), off, data)
	b.changedDetached(fh)
	if st != proto.FsError_FS_OK {
		b.writeBackFailed(fh, st) // part of it may be on the server
		return n, st
	}
	if ch, ok := fh.(*cachedHandle); ok && !ch.path.Detached() {
		b.data.invalidateRange(ch.path.Get(), off, int64(len(data)))
		// Optimistic attr update instead of eviction. We just wrote n bytes at
		// off, so we are authoritative on the file's new minimum size: bump the
		// cached size and stamp the path verified so the GetAttr macOS
		// fires after every write is served from cache, not a WAN round-trip.
		// Evicting here turned a 1 GB Finder copy into ~28k GetAttr RPCs (Linux
		// hides it behind the kernel attr cache; macOS does not). Release
		// reconciles with the server's authoritative attrs.
		b.attr.bumpSize(ch.path.Get(), backend.HandleID(ch.inner), off+int64(n), int64(n), b.validity.currentEpoch())
	}
	return n, proto.FsError_FS_OK
}

func (b *cachedBackend) Release(ctx context.Context, fh backend.FileHandle) proto.FsError {
	// Deliberately does NOT invalidate the attr for written handles. The
	// optimistic write-time attr (see Write) carries the pre-write version, so
	// the next unverified Stat's GetAttrIfChanged already detects the change and
	// refetches; Subscribe push reconciles when verified. Invalidating here
	// instead *removed* the persisted attr, so a cold restart saw an attr miss
	// (full GetAttr, not revalidation) and served stale data chunks that the
	// revalidation path would have invalidated (regression in e2e
	// TestRestartRevalidatesAfterMutation).
	if ch, ok := fh.(*cachedHandle); ok {
		b.open.Remove(ch.path)
	}
	return b.attr.flushing(fh, func() proto.FsError { return b.Inner.Release(ctx, unwrapHandle(fh)) })
}

// Flush pushes the transport's buffered writes out. The cache already counted
// those bytes in the file's size (see Write), so when they fail to land it
// drops what it holds for the file.
func (b *cachedBackend) Flush(ctx context.Context, fh backend.FileHandle) proto.FsError {
	st := b.attr.flushing(fh, func() proto.FsError { return b.Inner.Flush(ctx, fh) })
	b.writeBackFailed(fh, st)
	return st
}

// Fsync: see Flush.
func (b *cachedBackend) Fsync(ctx context.Context, fh backend.FileHandle, flags int64) proto.FsError {
	st := b.attr.flushing(fh, func() proto.FsError { return b.Inner.Fsync(ctx, fh, flags) })
	b.writeBackFailed(fh, st)
	return st
}

// changedDetached is dropFile after a change through a handle that is detached:
// no name is kept up to date there, and the server does not tell this client
// about its own changes.
func (b *cachedBackend) changedDetached(fh backend.FileHandle) {
	if ch, ok := fh.(*cachedHandle); ok && ch.path.Detached() {
		b.data.invalidatePath(ch.path.Get())
		b.dropFile(ch)
	}
}

// dropFile drops the attrs of the file ch is open on, under any name.
func (b *cachedBackend) dropFile(ch *cachedHandle) {
	b.attr.files.changed(backend.HandleID(ch.inner))
	b.attr.invalidate(ch.path.Get())
}

func (b *cachedBackend) writeBackFailed(fh backend.FileHandle, st proto.FsError) {
	if ch, ok := fh.(*cachedHandle); ok && st != proto.FsError_FS_OK {
		b.data.invalidatePath(ch.path.Get())
		b.dropFile(ch)
	}
}

func (b *cachedBackend) Allocate(ctx context.Context, fh backend.FileHandle, off, size uint64, mode uint32) proto.FsError {
	st := b.Inner.Allocate(ctx, unwrapHandle(fh), off, size, mode)
	b.changedDetached(fh)
	if st != proto.FsError_FS_OK {
		return st
	}
	if ch, ok := fh.(*cachedHandle); ok && !ch.path.Detached() {
		switch {
		case mode&(fallocCollapseRange|fallocInsertRange) != 0:
			// Collapse/insert SHIFT every byte after off: no cached chunk
			// past off is valid any more, and the size moved both ways.
			b.data.invalidatePath(ch.path.Get())
			b.dropFile(ch)
		case mode&fallocKeepSize != 0:
			// Punch-hole / keep-size allocation: the range's bytes (zeros for
			// a hole) changed but the size did not — bumping it would invent
			// a size the file does not have.
			b.data.invalidateRange(ch.path.Get(), int64(off), int64(size))
			b.dropFile(ch)
		default:
			b.data.invalidateRange(ch.path.Get(), int64(off), int64(size))
			// Same optimistic-update rationale as Write: allocation can grow
			// the file, so bump the cached size and keep the entry verified
			// rather than evicting it. Release reconciles with the server.
			b.attr.bumpSize(ch.path.Get(), backend.HandleID(ch.inner), int64(off+size), int64(size), b.validity.currentEpoch())
		}
	}
	return proto.FsError_FS_OK
}

// fallocate(2) mode bits (Linux values; the wire carries the Linux mode and
// the server is Linux-only, so these hold on every client OS).
const (
	fallocKeepSize      = 0x01
	fallocCollapseRange = 0x08
	fallocInsertRange   = 0x20
)

// SetLk/SetLkw forward, and a lock just taken makes the next read ask the server
// for the file's current version: the previous holder's changes must be seen,
// even if the push notification about them is still on its way.
func (b *cachedBackend) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	st := b.Inner.SetLk(ctx, fh, owner, lk, flags)
	b.revalidateLocked(fh, lk, st)
	return st
}

func (b *cachedBackend) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	st := b.Inner.SetLkw(ctx, fh, owner, lk, flags)
	b.revalidateLocked(fh, lk, st)
	return st
}

func (b *cachedBackend) revalidateLocked(fh backend.FileHandle, lk *backend.FileLock, st proto.FsError) {
	if ch, ok := fh.(*cachedHandle); ok && st == proto.FsError_FS_OK && lk.Typ != syscall.F_UNLCK {
		b.dropFile(ch)
	}
}

// CopyFileRange passes through, then invalidates the DESTINATION like a
// Write of the copied range: the data cache for [offOut, offOut+n) and
// the attr entry (size/mtime moved). Source is untouched (atime only).
func (b *cachedBackend) CopyFileRange(ctx context.Context, fhIn backend.FileHandle, offIn uint64, fhOut backend.FileHandle, offOut uint64, length, flags uint64) (uint64, proto.FsError) {
	n, st := b.Inner.CopyFileRange(ctx, unwrapHandle(fhIn), offIn, unwrapHandle(fhOut), offOut, length, flags)
	b.changedDetached(fhOut)
	if st != proto.FsError_FS_OK {
		return n, st
	}
	if ch, ok := fhOut.(*cachedHandle); ok && n > 0 && !ch.path.Detached() {
		b.data.invalidateRange(ch.path.Get(), int64(offOut), int64(n))
		b.dropFile(ch)
	}
	return n, proto.FsError_FS_OK
}

// Lseek is NOT overridden — hole geometry isn't cached, so it forwards to Inner
// unchanged (forward.go; wrapped handle reaches the leaf via the
// Unwrap-walking resolveHandle).

// FSetAttr (fchmod/ftruncate/... on an open handle) forwards, then drops the
// handle's cached data and attr like SetAttr would — while the handle is still
// attached to a path. The FUSE layer only uses it for orphaned inodes, whose
// handles are already detached (Unlink detached them), so this is the safe
// default for any future caller.
func (b *cachedBackend) FSetAttr(ctx context.Context, fh backend.FileHandle, in backend.SetAttrIn) (*backend.Attr, proto.FsError) {
	a, st := b.Inner.FSetAttr(ctx, unwrapHandle(fh), in)
	b.changedDetached(fh)
	if ch, ok := fh.(*cachedHandle); ok && !ch.path.Detached() {
		p := ch.path.Get()
		b.data.invalidatePath(p)
		b.dropFile(ch)
		b.access.invalidate(p)
	}
	return a, st
}

// FGetAttr is not cached: it serves orphaned inodes, which have no path key.
func (b *cachedBackend) FGetAttr(ctx context.Context, fh backend.FileHandle) (*backend.Attr, proto.FsError) {
	return b.Inner.FGetAttr(ctx, unwrapHandle(fh))
}

// --- Path-level mutating ops ---

// Mkdir adds the new dirent to the parent's listing in place, invalidates the
// parent attr (nlink/mtime changed), seeds an empty listing for the new dir
// (known empty: dir-completeness), and primes the attr cache from the reply
// attrs (like Create); nil attrs (server stat failed) just drop any
// negative-cached entry so the next Stat refetches.
func (b *cachedBackend) Mkdir(ctx context.Context, p string, mode uint32) (*backend.Attr, proto.FsError) {
	epoch := b.validity.currentEpoch()
	tok := b.attr.token(p)
	parent := backend.ParentPath(p)
	ptok := b.dir.editToken(parent)
	ctok := b.dir.token(p) // a push for p/x racing the RPC must veto "empty"
	a, st := b.Inner.Mkdir(ctx, p, mode)
	if st != proto.FsError_FS_OK {
		b.dir.invalidate(parent) // the op may have run server-side (see mutationFailed)
		return nil, st
	}
	untouched := b.attr.current(p, tok)
	b.addToParent(parent, ptok, backend.BaseName(p), a, untouched)
	b.dir.putEmptyIf(p, epoch, ctok)
	b.attr.invalidate(parent)
	b.attr.invalidate(p) // drop any negative-cached entry for the just-created path
	b.access.invalidate(p)
	b.attr.putReply(p, a, epoch, tok, untouched)
	return a, proto.FsError_FS_OK
}

func (b *cachedBackend) Rmdir(ctx context.Context, p string) proto.FsError {
	tok := b.attr.token(p)
	parent := backend.ParentPath(p)
	ptok := b.dir.editToken(parent)
	st := b.Inner.Rmdir(ctx, p)
	if st != proto.FsError_FS_OK {
		b.dir.invalidate(parent) // the op may have run server-side (see mutationFailed)
		return st
	}
	untouched := b.attr.current(p, tok)
	b.attr.invalidate(p)
	b.access.invalidate(p)
	b.getxattr.invalidate(p)
	b.dir.invalidate(p)
	b.removeFromParent(parent, ptok, backend.BaseName(p), untouched)
	b.attr.invalidate(parent) // Rmdir changes the parent's mtime
	b.attr.putNegativeReply(p, b.validity.currentEpoch(), untouched)
	return proto.FsError_FS_OK
}

func (b *cachedBackend) Unlink(ctx context.Context, p string) proto.FsError {
	tok := b.attr.token(p)
	parent := backend.ParentPath(p)
	ptok := b.dir.editToken(parent)
	st := b.Inner.Unlink(ctx, p)
	if st != proto.FsError_FS_OK {
		b.dir.invalidate(parent) // the op may have run server-side (see mutationFailed)
		return st
	}
	untouched := b.attr.current(p, tok)
	b.attr.invalidate(p)
	b.access.invalidate(p)
	b.getxattr.invalidate(p)
	b.data.invalidatePath(p)
	b.open.Unlink(p)
	b.removeFromParent(parent, ptok, backend.BaseName(p), untouched)
	b.attr.bumpParentEntry(parent) // mtime and ctime, like Create
	b.attr.putNegativeReply(p, b.validity.currentEpoch(), untouched)
	return proto.FsError_FS_OK
}

// DeferredRename implements backend.DeferredNamespaceListener.
func (b *cachedBackend) DeferredRename(oldPath, newPath string) {
	b.open.Rename(oldPath, newPath)
	backend.NotifyDeferredRename(b.Inner, oldPath, newPath)
}

// DeferredUnlink implements backend.DeferredNamespaceListener.
func (b *cachedBackend) DeferredUnlink(path string) {
	b.open.Unlink(path)
	backend.NotifyDeferredUnlink(b.Inner, path)
}

// DrainWrites forwards backend.WriteDrainer to the transport.
func (b *cachedBackend) DrainWrites(ctx context.Context, path string) {
	backend.DrainWrites(ctx, b.Inner, path)
}

// DrainDirWrites forwards backend.WriteDrainer to the transport.
func (b *cachedBackend) DrainDirWrites(ctx context.Context, dir string) {
	backend.DrainDirWrites(ctx, b.Inner, dir)
}

func (b *cachedBackend) Rename(ctx context.Context, oldPath, newPath string, flags uint32) proto.FsError {
	tok := b.attr.token(oldPath)
	oldParent := backend.ParentPath(oldPath)
	newParent := backend.ParentPath(newPath)
	otok := b.dir.editToken(oldParent)
	ntok := b.dir.editToken(newParent)
	src, srcKnown := b.listedEntry(oldParent, backend.BaseName(oldPath))
	st := b.Inner.Rename(ctx, oldPath, newPath, flags)
	if st != proto.FsError_FS_OK {
		b.dir.invalidate(oldParent) // the op may have run server-side (see mutationFailed)
		b.dir.invalidate(newParent)
		return st
	}
	if flags == backend.RenameExchange {
		// Both names still exist, each now naming the other's file: drop
		// everything cached under either (no in-place listing edit, no
		// negative entry — neither name disappeared).
		b.invalidateSubtree(oldPath)
		b.invalidateSubtree(newPath)
		b.dir.invalidate(oldParent)
		b.dir.invalidate(newParent)
		b.open.Exchange(oldPath, newPath)
		b.attr.invalidate(oldParent)
		b.attr.invalidate(newParent)
		return proto.FsError_FS_OK
	}
	untouched := b.attr.current(oldPath, tok)
	// Edit the parents' listings BEFORE the subtree invalidations below: those
	// bump the global prefix generation, which would (conservatively) refuse
	// every edit token captured before them, these included.
	b.renameInListings(oldPath, newPath, src, srcKnown && untouched, otok, ntok)
	// #159: a rename moves a whole subtree in one op. Invalidate the full
	// subtree under BOTH old and new paths across every cache (memory + disk),
	// not just the two path keys — otherwise descendants like oldPath/.git
	// survive and resurface as phantom "already exists" when a directory of the
	// same name is recreated. Cheap O(n) here is fine: renames are rare relative
	// to the per-entry ops (unlink/create) that must stay O(1).
	b.invalidateSubtree(oldPath)
	b.invalidateSubtree(newPath)
	b.open.Rename(oldPath, newPath) // open handles follow the file
	b.attr.invalidate(oldParent)    // Rename changes the mtime of both parent dirs
	b.attr.invalidate(newParent)
	b.attr.putNegativeReply(oldPath, b.validity.currentEpoch(), untouched)
	return proto.FsError_FS_OK
}

// SetAttr forwards the single-RPC attribute application, then reconciles the
// caches: FATTR_SIZE drops every data chunk for p (truncate changes content —
// same conservatism as Truncate), and the attr entry is re-primed from the
// returned final attrs (like Create primes from CreateReply). The parent is
// untouched — setattr never changes the parent directory. On failure the
// server may have applied EARLIER fields before stopping (size→mode→owner→
// times), so unlike the other mutation wrappers we still invalidate
// conservatively rather than assuming nothing changed.
func (b *cachedBackend) SetAttr(ctx context.Context, p string, in backend.SetAttrIn) (*backend.Attr, proto.FsError) {
	epoch := b.validity.currentEpoch()
	tok := b.attr.token(p)
	a, st := b.Inner.SetAttr(ctx, p, in)
	untouched := b.attr.current(p, tok)
	// chmod/chown change the access decision; invalidate even on partial failure
	// (the server applies size→mode→owner→times in order before stopping).
	b.access.invalidate(p)
	// A requested size change makes every cached chunk suspect on success
	// AND on failure: size applies first server-side, so even a failed call
	// may already have truncated the file.
	if in.Valid&backend.FATTR_SIZE != 0 {
		b.data.invalidatePath(p)
	}
	if st != proto.FsError_FS_OK {
		b.attr.files.changed(in.File)
		b.attr.invalidate(p)
		return nil, st
	}
	// A directory's mode or owner decides who may reach its children: drop
	// their cached attrs and access decisions so the server re-checks them
	// (#277). Served from cache, a child cached before the dir lost its search
	// permission kept answering stat. Data and listings stay cached; the dir's
	// own attr is re-primed from the reply below.
	if in.Valid&(backend.FATTR_MODE|backend.FATTR_UID|backend.FATTR_GID) != 0 && a != nil &&
		a.Mode&syscall.S_IFMT == syscall.S_IFDIR {
		b.attr.invalidatePrefix(p)
		b.access.invalidatePrefix(p)
	}
	if a == nil {
		// The server omitted the final attrs: the next Stat refetches.
		b.attr.files.changed(in.File)
		b.attr.invalidate(p)
	}
	b.attr.putReply(p, a, epoch, tok, untouched)
	return a, proto.FsError_FS_OK
}

// --- helpers ---

// unwrapHandle returns the inner backend.FileHandle if fh is a *cachedHandle,
// otherwise fh itself. Pass-through file ops (Read, Write, Release, ...)
// use this so the gRPC backend's resolveHandle reaches the leaf
// *grpcFileHandle.
func unwrapHandle(fh backend.FileHandle) backend.FileHandle {
	if ch, ok := fh.(*cachedHandle); ok {
		return ch.inner
	}
	return fh
}

// Failed mutations (mutationFailed): every path-mutating wrapper drops the
// parent listing(s) on a non-OK status. A failure is not proof the op didn't
// run — the transport surfaces an error after an ambiguous retry, and this
// client's own mutations are never echoed back — so a listing that asserts
// absence (or presence) of the name can no longer be trusted.

// listingServable is ListDir's trust gate for parent's listing, as an epoch
// predicate for dirCache.mutate: an edit never keeps an untrusted listing
// alive (a later revalidation could re-trust it against a newer dir attr).
func (b *cachedBackend) listingServable(parent string) func(uint64) bool {
	return func(epoch uint64) bool {
		return b.validity.trusted(epoch) || (b.oracle != nil && b.oracle.IsDelegated(parent))
	}
}

// addToParent records a client-created child in parent's cached listing in
// place, so the listing stays complete (dir-completeness): the next new name
// in parent is still answered locally. Nil reply attrs (no Ino/Mode for the
// dirent), a touched child path (something else changed it during the RPC —
// reply order is not server order), or a refused edit (the listing was
// invalidated since tok, is untrusted, or isn't cached) drop the listing.
func (b *cachedBackend) addToParent(parent string, tok editToken, name string, a *backend.Attr, untouched bool) {
	if a != nil && untouched && b.dir.mutate(parent, tok, b.listingServable(parent), func(es []backend.DirEntry) []backend.DirEntry {
		return withEntry(es, backend.DirEntry{Ino: a.Ino, Mode: a.Mode, Name: name})
	}) {
		return
	}
	b.dir.invalidate(parent)
}

// removeFromParent drops a client-removed child from parent's cached listing in
// place (dir-completeness), or the whole listing when the edit is refused or
// the child path was touched during the RPC.
func (b *cachedBackend) removeFromParent(parent string, tok editToken, name string, untouched bool) {
	if untouched && b.dir.mutate(parent, tok, b.listingServable(parent), func(es []backend.DirEntry) []backend.DirEntry {
		return withoutName(es, name)
	}) {
		return
	}
	b.dir.invalidate(parent)
}

// listedEntry returns name's dirent from parent's cached listing, if cached.
func (b *cachedBackend) listedEntry(parent, name string) (backend.DirEntry, bool) {
	entries, hit := b.dir.get(parent)
	if !hit {
		return backend.DirEntry{}, false
	}
	for _, e := range entries {
		if e.Name == name {
			return e, true
		}
	}
	return backend.DirEntry{}, false
}

// renameInListings applies a successful rename to the parents' cached
// listings in place. The moved dirent's Ino/Mode come from the old parent's
// listing (src, captured before the RPC); when unknown, the new parent's
// listing can't gain the entry and is dropped. Overwriting an existing target
// replaces its entry (withEntry matches by name).
func (b *cachedBackend) renameInListings(oldPath, newPath string, src backend.DirEntry, srcKnown bool, otok, ntok editToken) {
	oldParent, newParent := backend.ParentPath(oldPath), backend.ParentPath(newPath)
	oldName, newName := backend.BaseName(oldPath), backend.BaseName(newPath)
	moved := src
	moved.Name = newName
	if oldParent == newParent {
		if srcKnown && b.dir.mutate(oldParent, otok, b.listingServable(oldParent), func(es []backend.DirEntry) []backend.DirEntry {
			return withEntry(withoutName(es, oldName), moved)
		}) {
			return
		}
		b.dir.invalidate(oldParent)
		return
	}
	b.removeFromParent(oldParent, otok, oldName, srcKnown)
	if srcKnown && b.dir.mutate(newParent, ntok, b.listingServable(newParent), func(es []backend.DirEntry) []backend.DirEntry {
		return withEntry(es, moved)
	}) {
		return
	}
	b.dir.invalidate(newParent)
}
