// Package wal — layer.go: WAL backend layer.
//
// NewLayer wraps an inner FileSystemBackend with the WAL read-your-own-writes
// seam. It sits OUTER of the cache and INNER of the observer in the compose
// stack (posWAL in mount/compose.go).
//
// # Read routing
//
// For a path that is both delegated AND has pending state in the overlay, the
// layer serves reads from the merged view (base ⊕ pending):
//   - Stat/Lookup/GetAttrIfChanged:  mergedStat helper (base-delta merge).
//   - ListDir:                        coord.ListMerge over inner.ListDir base.
//   - Read (via fh):                  coord.ReadMerge over inner.Read base.
//   - GetXAttr:                        coord.Xattr → pending set/removal, else inner.
//
// All other reads (non-delegated or no pending state) fall through to inner.
//
// # Write routing
//
// Mutating ops (Create/Mkdir/Unlink/Rmdir/Rename/SetAttr/Symlink/SetXAttr/
// RemoveXAttr) record a wal.Op via coord.RecordOp (through the recordDeferred
// helper for everything except Rename) and return optimistic success without
// forwarding to inner. Admission is owned by the Coordinator: RecordOp refuses
// with ErrNotDelegated when the path (or NewPath) is not write-delegated,
// checked atomically with the append. recordDeferred handles the recall race
// — it resolves every refusal from ONE atomic mgr.AdmissionState snapshot:
// draining → park in mgr.WaitDrained and re-decide; delegated (a drain ended
// grant-RETAINED, e.g. a failed recall flush) → retry, which re-admits; both
// false → the grant is gone (completed handoff) and the caller's synchronous
// inner fallback is safe.
//
// Write (byte-level) dispatches on handle type:
//   - syntheticHandle, still covered by its delegation: Write is recorded via
//     recordDeferred(OpWrite) into the overlay.
//   - syntheticHandle, orphaned (recordDeferred refused with ErrNotDelegated —
//     its grant was recalled while the handle stayed open): writeThrough opens
//     a transient inner handle and writes directly, since there is nowhere
//     left to defer to.
//   - All other handles: the write flows through the transport layer's walHandle
//     → Coordinator.Drain. Writing here for non-synthetic handles
//     would double-record bytes in the overlay, so we pass through to inner.
//
// Read (byte-level) mirrors this for the synthetic branch: a syntheticHandle
// whose overlay node no longer fully owns the file (flushed, tombstoned, or
// base-delta) reads through a transient inner handle (readThrough) merged with
// any still-pending overlay bytes, instead of merging over a nil base (which
// would silently serve empty data after a flush cleared the overlay).
//
// Open: for overlay-created paths (Has && !baseDelta) under delegation, Open
// returns a syntheticHandle instead of calling inner (inner would return ENOENT).
// For base-delta paths (pre-existing file with pending mutations) Open falls
// through to inner so the caller gets a transport-backed handle for base reads.
//
// Flush/Fsync/Release on a syntheticHandle: Flush returns FS_OK (the interval
// flusher handles durability); Fsync calls coord.Fsync for a synchronous flush;
// Release is a no-op (no inner state to clean up).
// For all other handles these lifecycle ops passthrough to inner.
//
// # Rename correctness
//
// A rename defers via the WAL only when the source is entirely the overlay's
// own creation (a full-create node, not a tombstone, not a base-delta) — the
// atomic-write `create tmp → rename over` fast path. The ownership decision is
// made by RecordOp under recordMu, atomically with the append (ErrNotOwned
// otherwise), so a concurrent flush cannot clear the node between decision and
// append. Any other source (base-only, or base-delta with pending mutations)
// cannot be re-homed by the overlay at the destination, so it runs
// synchronously against inner — under a BeginDrain admission barrier over both
// endpoints, first flushing any pending state touching either endpoint's
// subtree (coord.HasSubtree), so a deferred op is never left stranded against
// a path the rename has moved away from.
//
// # Base-delta Stat merge (the keystone)
//
// overlay.Stat can return a "base-delta" node — a node that records mutations
// on a path that existed only in base (not created by this overlay). In that
// case the overlay attr carries only the touched fields (FATTR_* bitmask in
// valid); the full attr is formed by:
//  1. Fetching base from inner.
//  2. OR-ing the base's S_IFMT type bits into the overlay mode.
//  3. Applying only the fields whose FATTR_* bit is set in valid.
//  4. Size: if FATTR_SIZE is set → use overlay.Size; else → max(base, overlay).
//
// This merge is implemented in mergedStat to be reused by Stat, Lookup,
// GetAttrIfChanged, and SetAttr.
package wal

import (
	"context"
	stderrors "errors"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/common/fsconv"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
)

// syntheticHandle is a minimal FileHandle for overlay-only files (e.g., a
// delegated Create that never reached inner). The handle keeps the path and
// wraps itself (leaf).
//
// R/W operations on a syntheticHandle are routed through the coordinator
// (RecordOp for writes, ReadMerge for reads) rather than through inner,
// because inner has no record of the file until the WAL is flushed.
// syntheticHandle is an open handle on an overlay-created file. path is the
// file's CURRENT path: a rename while open moves it (Layer.open), so later
// writes are recorded against the file's new name instead of the moved-away
// one (where they used to strand: ENOENT on flush = ordered-halt loss). A
// detached path (unlinked / replaced while open) fails with ESTALE — the
// overlay cannot represent an open-but-unlinked file, and recording by path
// would write into whatever now has that name.
//
// orphan is set when the file's name is unlinked or replaced while this handle
// is open (#274): from then on the handle works on that private copy instead.
//
// locks is the server's handle on the file, opened when it is first locked or
// loses its name (see keepInner): a lock belongs to an open file and lasts until
// that is closed, so it can't live on a transient handle.
type syntheticHandle struct {
	path   *backend.LivePath
	orphan atomic.Pointer[orphanFile]

	locksMu  sync.Mutex
	released bool
	locks    backend.FileHandle
	writable bool // locks is open for reading and writing

	// real is set when the file is on the server already, and its name is
	// unlinked or replaced while this handle is open, or the grant on it ends, so
	// that other clients can do that: the server's handle on it, which every op
	// uses from then on (see Layer.live).
	real atomic.Pointer[backend.FileHandle]
}

func (h *syntheticHandle) Path() string               { return h.path.Get() }
func (h *syntheticHandle) Unwrap() backend.FileHandle { return h }

// asSynthetic walks the FileHandle Unwrap chain and returns the first
// *syntheticHandle found, or nil if none is present. The walk terminates when
// Unwrap() returns the handle itself (leaf).
func asSynthetic(fh backend.FileHandle) *syntheticHandle {
	if fh == nil {
		return nil
	}
	cur := fh
	for {
		if sh, ok := cur.(*syntheticHandle); ok {
			return sh
		}
		next := cur.Unwrap()
		if next == cur {
			return nil
		}
		cur = next
	}
}

// live returns the handle that ops on fh run against: fh, or the server's handle
// on a file that lost its name (see syntheticHandle.real).
func live(fh backend.FileHandle) backend.FileHandle {
	if sh := asSynthetic(fh); sh != nil {
		if ih := sh.real.Load(); ih != nil {
			return *ih
		}
	}
	return fh
}

// Layer wraps inner with WAL read-your-own-writes semantics.
type Layer struct {
	Inner backend.FileSystemBackend
	mgr   *delegation.Manager
	coord *Coordinator
	// open tracks synthetic handles' paths so Rename/Unlink move or detach them.
	open backend.OpenPaths
	// synth registers the open synthetic handles, so the ones open on a name
	// that is about to be unlinked or replaced can be orphaned (#274).
	synthMu sync.Mutex
	synth   map[*syntheticHandle]struct{}
	// nsMu orders handle ops against renames and unlinks (#279). An open
	// resolves its path and registers the new handle (in open, or the
	// transport's open paths), and an fd op checks its handle (orphaned?
	// detached?) and records under the handle's path — directly, or through
	// a transport drain — all under the read lock; a rename or unlink records
	// itself and moves, detaches or orphans the handles under the write lock.
	// Without it, a handle registered or checked just before a racing rename
	// or unlink recorded its writes under a name that now means nothing, or
	// another file.
	nsMu sync.RWMutex
}

// newSynthetic returns a tracked synthetic handle for path.
func (l *Layer) newSynthetic(path string) *syntheticHandle {
	sh := &syntheticHandle{path: backend.NewLivePath(path)}
	l.open.Add(sh.path)
	l.synthMu.Lock()
	if l.synth == nil {
		l.synth = make(map[*syntheticHandle]struct{})
	}
	l.synth[sh] = struct{}{}
	l.synthMu.Unlock()
	return sh
}

// orphanOpenAt keeps the synthetic handles that are open on path working (#274)
// when its name is about to be unlinked or replaced: they get a shared private
// copy of the file (orphanFile), or, if the file is on the server already, a
// handle there. It returns an undo for when the unlink/rename then fails. The
// caller holds nsMu.
func (l *Layer) orphanOpenAt(ctx context.Context, path string) (undo func()) {
	l.synthMu.Lock()
	var hs []*syntheticHandle
	for sh := range l.synth {
		if !sh.path.Detached() && sh.path.Get() == path && sh.orphan.Load() == nil {
			hs = append(hs, sh)
		}
	}
	l.synthMu.Unlock()
	if len(hs) == 0 {
		return func() {}
	}
	o, ok := l.coord.SnapshotFile(path)
	if !ok {
		for _, sh := range hs {
			ih, st := l.keepInner(ctx, sh)
			if st != proto.FsError_FS_OK {
				log.Log.Warn("wal: a file is unlinked or replaced while it is open, and can't be kept open on the server",
					zap.String("path", path), zap.Stringer("error", st))
				continue
			}
			sh.real.Store(&ih)
		}
		return func() {
			for _, sh := range hs {
				sh.real.Store(nil)
			}
		}
	}
	for _, sh := range hs {
		sh.orphan.Store(o)
	}
	return func() {
		for _, sh := range hs {
			sh.orphan.CompareAndSwap(o, nil)
		}
	}
}

// openOnServer gives the synthetic handles under root a handle on the server. The
// files are there by now, and while the grant lasts the names still lead to them.
// Afterwards another client can rename or replace one, and a handle that only
// knows the name would go on with the wrong file.
//
// A handle that cannot be opened for writing (the file is read-only by now) keeps
// working by name. The caller is a recall: whoever records under root waits for
// it, perhaps holding nsMu or locksMu, so neither is waited for here. The names
// cannot change meanwhile, for the same reason.
func (l *Layer) openOnServer(ctx context.Context, root string) {
	l.synthMu.Lock()
	var hs []*syntheticHandle
	for sh := range l.synth {
		if sh.orphan.Load() == nil && sh.real.Load() == nil && !sh.path.Detached() && covers(root, sh.path.Get()) {
			hs = append(hs, sh)
		}
	}
	l.synthMu.Unlock()
	for _, sh := range hs {
		if !sh.locksMu.TryLock() {
			continue
		}
		if sh.locks == nil && !sh.released {
			if ih, st := l.Inner.Open(ctx, sh.path.Get(), syscall.O_RDWR); st == proto.FsError_FS_OK {
				sh.locks, sh.writable = ih, true
			}
		}
		if ih := sh.locks; ih != nil && sh.writable {
			sh.real.Store(&ih)
		}
		sh.locksMu.Unlock()
	}
}

// covers reports whether p is root or below it; "" is the whole volume.
func covers(root, p string) bool {
	return root == "" || p == root || strings.HasPrefix(p, root+"/")
}

// NewLayer constructs the WAL backend layer.
//
// inner is the next backend inward (typically the cache or the transport
// itself in tests). mgr is the delegation oracle. coord is the WAL
// Coordinator that holds the durable log and in-memory overlay.
func NewLayer(inner backend.FileSystemBackend, mgr *delegation.Manager, coord *Coordinator) backend.FileSystemBackend {
	l := &Layer{mgr: mgr, coord: coord}
	l.Inner = inner
	coord.writeThrough = l.multiLinked
	coord.onRecalled = l.openOnServer
	// On each flush, invalidate the inner cache for the flushed paths so a
	// post-flush read falls through to the authoritative server instead of a
	// stale cache hit (see Coordinator.onFlushed / cache.InvalidatePath).
	coord.onFlushed = func(sent []Op) {
		for i := range sent {
			l.invalidateInner(sent[i].Path)
			if sent[i].NewPath != "" {
				l.invalidateInner(sent[i].NewPath)
			}
		}
	}
	return l
}

// cacheInvalidator is the optional inner-cache capability to drop a single
// path's cached entries (plus its parent's dir listing) in O(1). The cache
// layer implements it; the transport doesn't — so we type-assert.
type cacheInvalidator interface{ InvalidatePath(path string) }

// invalidateInner drops the inner cache entry for path. Called once per FLUSHED
// op (per-flush, not per recorded op) so the cache stays warm between flushes;
// only just-flushed paths go cold and re-fetch once. A no-op when the inner
// backend has no cache (transport-only, tests).
func (l *Layer) invalidateInner(path string) {
	if inv, ok := l.Inner.(cacheInvalidator); ok {
		inv.InvalidatePath(path)
	}
}

// ── Read ops ──────────────────────────────────────────────────────────────────

// Stat implements the read-your-own-writes view for the delegated subtree.
func (l *Layer) Stat(ctx context.Context, path string) (*backend.Attr, proto.FsError) {
	if l.mgr.IsDelegated(path) {
		backend.DrainWrites(ctx, l.Inner, path) // into the overlay, before it is consulted
		if l.coord.Has(path) {
			return l.mergedStat(ctx, path)
		}
		if l.coord.Masked(path) {
			return nil, proto.FsError_FS_ENOENT
		}
	}
	return l.Inner.Stat(ctx, path)
}

// Lookup resolves a child entry, merging overlay state when delegated.
func (l *Layer) Lookup(ctx context.Context, parent, name string) (*backend.Attr, proto.FsError) {
	path := backend.JoinPath(parent, name)
	if l.mgr.IsDelegated(path) {
		backend.DrainWrites(ctx, l.Inner, path) // into the overlay, before it is consulted
		if l.coord.Has(path) {
			return l.mergedStat(ctx, path)
		}
		if l.coord.Masked(path) {
			return nil, proto.FsError_FS_ENOENT
		}
	}
	return l.Inner.Lookup(ctx, parent, name)
}

// GetAttrIfChanged is forwarded; on a pending delegated path we always return
// the merged attr (never "unchanged") so callers don't serve stale base attrs.
func (l *Layer) GetAttrIfChanged(ctx context.Context, path string, knownVersion uint64) (*backend.Attr, bool, proto.FsError) {
	if l.mgr.IsDelegated(path) {
		backend.DrainWrites(ctx, l.Inner, path) // see Stat
	}
	if l.mgr.IsDelegated(path) && (l.coord.Has(path) || l.coord.Masked(path)) {
		attr, ferr := l.Stat(ctx, path)
		if ferr != proto.FsError_FS_OK {
			return nil, false, ferr
		}
		return attr, false, proto.FsError_FS_OK
	}
	return l.Inner.GetAttrIfChanged(ctx, path, knownVersion)
}

// ListDir overlays pending creates/deletes over the base listing.
func (l *Layer) ListDir(ctx context.Context, path string) ([]backend.DirEntryPlus, proto.FsError) {
	if l.mgr.IsDelegated(path) {
		backend.DrainDirWrites(ctx, l.Inner, path) // see Stat
		if l.coord.OwnsDir(path) {
			// Overlay-created: its whole listing is pending; the server may
			// still hold a different object (a file) under this name.
			return l.coord.ListMerge(path, nil), proto.FsError_FS_OK
		}
		if l.coord.Masked(path) {
			return nil, proto.FsError_FS_ENOENT
		}
		base, ferr := l.Inner.ListDir(ctx, path)
		if ferr != proto.FsError_FS_OK {
			// If path itself is an overlay-created dir, inner returns ENOENT;
			// treat as empty base.
			if ferr != proto.FsError_FS_ENOENT {
				return nil, ferr
			}
			base = nil
		}
		return l.coord.ListMerge(path, base), proto.FsError_FS_OK
	}
	base, ferr := l.Inner.ListDir(ctx, path)
	if ferr != proto.FsError_FS_OK || !l.coord.HasSubtree(path) {
		return base, ferr
	}
	// The directory itself is not delegated, but a grant rooted BELOW it — at
	// one of its children — can hold pending state for that child (a deferred
	// unlink/create of the grant root itself). Lookup of the child sees the
	// overlay; the listing must agree, or the child is listed and then
	// ENOENTs on open (torture harness: a grant rooted at "e", the root
	// listing served by the server while "e"'s unlink was still pending).
	return l.coord.ListMerge(path, base), proto.FsError_FS_OK
}

// Read serves the overlay-merged byte view for delegated files.
//
// Handle-type dispatch:
//   - syntheticHandle whose overlay node still fully owns the file (ok &&
//     !tombstoned && !baseDelta): serve purely from the overlay using an
//     empty base — coord.ReadMerge with nil base returns the bytes recorded
//     via RecordOp/Write. No inner call.
//   - syntheticHandle whose overlay node no longer fully owns the file (!ok,
//     tombstoned, or baseDelta — flushed by an interval/recall flush,
//     deleted, or partially flushed): route through readThrough, a transient
//     inner handle merged with any still-pending overlay bytes.
//   - All other handles (transport-backed, memfs-backed, etc.): read the base
//     bytes from inner first, then merge any pending overlay bytes on top.
func (l *Layer) Read(ctx context.Context, fh backend.FileHandle, off int64, dest []byte) (int, proto.FsError) {
	fh = live(fh)
	path := fh.Path()

	if sh := asSynthetic(fh); sh != nil {
		if o := sh.orphan.Load(); o != nil {
			return o.readAt(dest, off), proto.FsError_FS_OK
		}
		if sh.path.Detached() {
			if ih := live(fh); ih != fh { // since the check above
				return l.Inner.Read(ctx, ih, off, dest)
			}
			return 0, proto.FsError_FS_ESTALE
		}
		spath := sh.path.Get()
		_, ok, tombstoned, baseDelta, _ := l.coord.Stat(spath)
		if !ok || tombstoned || baseDelta {
			// The overlay no longer fully owns this file: it was flushed
			// (interval/recall — bytes now live on the server), deleted, or
			// partially flushed (base-delta). Serve via a transient inner
			// handle, merging any still-pending bytes on top.
			n, st := l.readThrough(ctx, spath, off, dest)
			if ih := live(fh); st != proto.FsError_FS_OK && ih != fh {
				return l.Inner.Read(ctx, ih, off, dest) // it lost its name meanwhile
			}
			return n, st
		}
		merged := l.coord.ReadMerge(spath, off, nil, len(dest))
		copied := copy(dest, merged)
		return copied, proto.FsError_FS_OK
	}

	if backend.Detached(fh) {
		if st := l.coord.settleFile(ctx, backend.HandleID(fh)); st != proto.FsError_FS_OK {
			return 0, st
		}
		return l.Inner.Read(ctx, fh, off, dest) // what is pending under its name is another file's
	}
	if l.mgr.IsDelegated(path) {
		backend.DrainWrites(ctx, l.Inner, path) // see Stat
	}
	if l.mgr.IsDelegated(path) && l.coord.Has(path) {
		// Read the base bytes from inner into dest first.
		n, ferr := l.Inner.Read(ctx, fh, off, dest)
		if ferr != proto.FsError_FS_OK && ferr != proto.FsError_FS_ENOENT {
			return 0, ferr
		}
		// Merge pending bytes over the base slice.
		merged := l.coord.ReadMerge(path, off, dest[:n], len(dest))
		// merged may be longer than dest if pending data extends beyond base.
		copied := copy(dest, merged)
		return copied, proto.FsError_FS_OK
	}
	return l.Inner.Read(ctx, fh, off, dest)
}

// readThrough opens a transient inner handle for path, reads the base range,
// merges any pending overlay bytes, and releases the handle. Used for
// synthetic handles that outlived their overlay node (flushed / recalled).
func (l *Layer) readThrough(ctx context.Context, path string, off int64, dest []byte) (int, proto.FsError) {
	ih, ferr := l.Inner.Open(ctx, path, uint32(syscall.O_RDONLY))
	if ferr != proto.FsError_FS_OK {
		return 0, ferr
	}
	defer func() { _ = l.Inner.Release(ctx, ih) }()
	n, ferr := l.Inner.Read(ctx, ih, off, dest)
	if ferr != proto.FsError_FS_OK && ferr != proto.FsError_FS_ENOENT {
		return 0, ferr
	}
	merged := l.coord.ReadMerge(path, off, dest[:n], len(dest))
	return copy(dest, merged), proto.FsError_FS_OK
}

// Write records a byte-write op for overlay-only files, or passes through to
// inner for transport-backed handles.
//
// No-double-record invariant: only syntheticHandle writes go through
// coord.RecordOp (via recordDeferred) here. All other writes are routed by the
// transport layer via Coordinator.Drain (which calls RecordOp for delegated
// paths), so we must not intercept them here.
//
// Orphaned synthetic handle: when the covering delegation is gone
// (ErrNotDelegated — a recall handoff completed while the handle was still
// open), recordDeferred's retry is refused again and there is nowhere left to
// defer to; write through a transient inner handle instead.
func (l *Layer) Write(ctx context.Context, fh backend.FileHandle, off int64, data []byte) (uint32, proto.FsError) {
	l.nsMu.RLock() // see nsMu: a recorded-by-handle op vs a racing rename/unlink
	defer l.nsMu.RUnlock()
	fh = live(fh)
	if sh := asSynthetic(fh); sh != nil {
		if o := sh.orphan.Load(); o != nil {
			o.writeAt(data, off)
			return uint32(len(data)), proto.FsError_FS_OK
		}
		if sh.path.Detached() {
			return 0, proto.FsError_FS_ESTALE
		}
		spath := sh.path.Get()
		op := Op{Kind: OpWrite, Path: spath, Offset: off, Data: data}
		switch err := l.recordDeferred(ctx, op); {
		case err == nil:
			return uint32(len(data)), proto.FsError_FS_OK
		case stderrors.Is(err, ErrNotDelegated):
			// Orphaned synthetic handle: its delegation was recalled while
			// open. The recall flush materialised the file on the server;
			// write through the handle it opened there, or a transient one.
			if ih := live(fh); ih != fh {
				return l.Inner.Write(ctx, ih, off, data)
			}
			return l.writeThrough(ctx, spath, off, data)
		default:
			return 0, proto.FsError_FS_EIO
		}
	}
	return l.Inner.Write(ctx, fh, off, data)
}

// writeThrough writes to path via a transient inner handle (open→write→flush→
// release). Used for orphaned synthetic handles after a recall handoff.
func (l *Layer) writeThrough(ctx context.Context, path string, off int64, data []byte) (uint32, proto.FsError) {
	ih, ferr := l.Inner.Open(ctx, path, uint32(syscall.O_WRONLY))
	if ferr != proto.FsError_FS_OK {
		return 0, ferr
	}
	defer func() { _ = l.Inner.Release(ctx, ih) }()
	n, ferr := l.Inner.Write(ctx, ih, off, data)
	if ferr != proto.FsError_FS_OK {
		return 0, ferr
	}
	if st := l.Inner.Flush(ctx, ih); st != proto.FsError_FS_OK {
		return 0, st
	}
	return n, proto.FsError_FS_OK
}

// Open returns a syntheticHandle for overlay-created files (delegated + Has +
// not baseDelta), since inner has no record of them yet and would return ENOENT.
// For base-delta paths (pre-existing file with pending mutations) and all
// non-delegated paths, Open falls through to inner.
func (l *Layer) Open(ctx context.Context, path string, flags uint32) (backend.FileHandle, proto.FsError) {
	// A pending chmod that took away the owner permission this open needs
	// must reach the server first: served locally, the owner could read a file
	// just made mode 000 (#266). The overlay can't evaluate permissions in
	// general (its attrs carry server ids, the caller's are local), so it
	// flushes and lets the server decide — but only when the new mode lacks
	// the owner bit for the requested access. git's chmod 0444 followed by a
	// read stays local (a flush per object multiplied git clone's RPCs ~300x).
	if l.coord.PendingModeChange(path) && pendingModeDenies(l.coord, path, flags) {
		if st := l.coord.FsyncOf(ctx, path); st != proto.FsError_FS_OK {
			return nil, st
		}
	}
	l.nsMu.RLock()
	defer l.nsMu.RUnlock()
	if l.mgr.IsDelegated(path) {
		a, ok, tombstoned, baseDelta, _ := l.coord.Stat(path)
		if ok && !tombstoned && !baseDelta && a != nil && a.Mode&syscall.S_IFMT == syscall.S_IFDIR {
			// A file open resolved to a name a racing unlink + mkdir now
			// gives a directory: the file it was resolved for is gone.
			return nil, proto.FsError_FS_ENOENT
		}
		if ok && tombstoned {
			// The name was unlinked or renamed away by a deferred op that
			// raced this open (go-fuse resolved the path before it): the
			// server's object under it is no longer the caller's file.
			return nil, proto.FsError_FS_ENOENT
		}
		if ok && !baseDelta {
			// Full overlay-created node: inner cannot serve it.
			return l.newSynthetic(path), proto.FsError_FS_OK
		}
	}
	return l.Inner.Open(ctx, path, flags)
}

// Flush for a syntheticHandle sends nothing: the interval flusher and explicit
// Fsync handle durability. For all other handles, flush is delegated to inner
// (transport handles coalesce dirty data there). Either way close() reports a
// deferred write that the server has refused by now.
func (l *Layer) Flush(ctx context.Context, fh backend.FileHandle) proto.FsError {
	l.nsMu.RLock() // see nsMu: a recorded-by-handle op vs a racing rename/unlink
	defer l.nsMu.RUnlock()
	fh = live(fh)
	if sh := asSynthetic(fh); sh != nil {
		if sh.path.Detached() {
			return proto.FsError_FS_OK
		}
		return l.coord.refusals.take(sh.path.Get())
	}
	if st := l.Inner.Flush(ctx, fh); st != proto.FsError_FS_OK {
		return st
	}
	if backend.Detached(fh) {
		return l.coord.refusals.takeFile(backend.HandleID(fh))
	}
	return l.coord.refusals.take(fh.Path())
}

// Fsync is the hard durability barrier: on return the data is on the
// server's disk.
//
// A syntheticHandle (an overlay-created file) has no server fd: the WAL is
// flushed, then the file is fsynced on the server by path. A flush alone only
// puts the ops in the server's page cache (Apply writes and closes; it never
// fsyncs), so fsync reported success while a server crash could still lose
// the data. The FsyncPath runs even when the WAL was already empty: a
// background flush may have applied the file's data moments ago.
//
// For transport-backed handles the inner fsync only covers bytes that already
// reached the server. What this handle and others on the file still buffer goes
// into the log first, and then the log to the server, if it has anything for the
// path; the server-side fd fsync then covers it all (it syncs the inode,
// whichever fd wrote the data).
func (l *Layer) Fsync(ctx context.Context, fh backend.FileHandle, flags int64) proto.FsError {
	l.nsMu.RLock() // see nsMu: a recorded-by-handle op vs a racing rename/unlink
	defer l.nsMu.RUnlock()
	fh = live(fh)
	if sh := asSynthetic(fh); sh != nil {
		if sh.orphan.Load() != nil {
			return proto.FsError_FS_OK // unlinked: nothing to make durable
		}
		backend.DrainWrites(ctx, l.Inner, sh.path.Get()) // of other handles
		if st := l.coord.Fsync(ctx); st != proto.FsError_FS_OK {
			return st
		}
		if sh.path.Detached() {
			return proto.FsError_FS_OK // unlinked: nothing left to make durable
		}
		if st := l.coord.refusals.take(sh.path.Get()); st != proto.FsError_FS_OK {
			return st
		}
		return l.Inner.FsyncPath(ctx, sh.path.Get(), flags&fuseFsyncFdatasync != 0)
	}
	if st := l.Inner.Flush(ctx, fh); st != proto.FsError_FS_OK {
		return st
	}
	if backend.Detached(fh) {
		if st := l.coord.settleFile(ctx, backend.HandleID(fh)); st != proto.FsError_FS_OK {
			return st
		}
		if st := l.Inner.Fsync(ctx, fh, flags); st != proto.FsError_FS_OK {
			return st
		}
		return l.coord.refusals.takeFile(backend.HandleID(fh))
	}
	backend.DrainWrites(ctx, l.Inner, fh.Path())
	if l.coord.Has(fh.Path()) {
		if st := l.coord.Fsync(ctx); st != proto.FsError_FS_OK {
			return st
		}
	}
	if st := l.Inner.Fsync(ctx, fh, flags); st != proto.FsError_FS_OK {
		return st
	}
	return l.coord.refusals.take(fh.Path())
}

// fuseFsyncFdatasync is FUSE_FSYNC_FDATASYNC in the fsync flags.
const fuseFsyncFdatasync = 1

// FsyncPath flushes the WAL first: a directory fsync must cover the creates,
// renames and unlinks deferred beneath it, which only exist in the WAL until
// flushed. Then the server fsyncs the path.
func (l *Layer) FsyncPath(ctx context.Context, path string, datasync bool) proto.FsError {
	if st := l.coord.FsyncOf(ctx, path); st != proto.FsError_FS_OK {
		return st
	}
	return l.Inner.FsyncPath(ctx, path, datasync)
}

// Release for a syntheticHandle closes at most the inner handle it keeps. For
// all other handles, release is delegated to inner.
func (l *Layer) Release(ctx context.Context, fh backend.FileHandle) proto.FsError {
	l.nsMu.RLock() // see nsMu: a recorded-by-handle op vs a racing rename/unlink
	defer l.nsMu.RUnlock()
	if sh := asSynthetic(fh); sh != nil {
		l.open.Remove(sh.path)
		l.synthMu.Lock()
		delete(l.synth, sh)
		l.synthMu.Unlock()
		sh.locksMu.Lock()
		defer sh.locksMu.Unlock()
		sh.released = true
		if sh.locks != nil {
			return l.Inner.Release(ctx, sh.locks)
		}
		return proto.FsError_FS_OK
	}
	return l.Inner.Release(ctx, fh)
}

// Allocate, Lseek and CopyFileRange are server-side fd ops. Two things must
// hold before one runs:
//   - a pending WAL tail for the file is applied first (settle) — a punch-hole
//     overtaken by an older deferred write would resurrect the punched bytes;
//   - an overlay-created file (synthetic handle) has no server fd: it is
//     materialised (settle flushes it) and the op runs on a transient inner
//     handle. Passing the synthetic handle inward failed with EBADF.

func (l *Layer) Allocate(ctx context.Context, fh backend.FileHandle, off, size uint64, mode uint32) proto.FsError {
	l.nsMu.RLock() // see nsMu: a recorded-by-handle op vs a racing rename/unlink
	defer l.nsMu.RUnlock()
	ih, done, st := l.innerFor(ctx, fh, uint32(syscall.O_WRONLY))
	if st != proto.FsError_FS_OK {
		return st
	}
	defer done()
	return l.Inner.Allocate(ctx, ih, off, size, mode)
}

// FGetAttr / FSetAttr run on the inner handle after fh's pending WAL state is
// settled (innerFor). Only a size change needs a writable inner open; fchmod
// and friends work on a read-only fd (and must, for a 0444 file).
func (l *Layer) FGetAttr(ctx context.Context, fh backend.FileHandle) (*backend.Attr, proto.FsError) {
	if sh := asSynthetic(fh); sh != nil {
		if o := sh.orphan.Load(); o != nil {
			return o.getAttr(), proto.FsError_FS_OK
		}
	}
	ih, done, st := l.innerFor(ctx, fh, uint32(syscall.O_RDONLY))
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	defer done()
	return l.Inner.FGetAttr(ctx, ih)
}

func (l *Layer) FSetAttr(ctx context.Context, fh backend.FileHandle, in backend.SetAttrIn) (*backend.Attr, proto.FsError) {
	l.nsMu.RLock() // see nsMu: a recorded-by-handle op vs a racing rename/unlink
	defer l.nsMu.RUnlock()
	if sh := asSynthetic(fh); sh != nil {
		if o := sh.orphan.Load(); o != nil {
			return o.setAttr(in), proto.FsError_FS_OK
		}
	}
	flags := uint32(syscall.O_RDONLY)
	if in.Valid&backend.FATTR_SIZE != 0 {
		flags = uint32(syscall.O_WRONLY)
	}
	ih, done, st := l.innerFor(ctx, fh, flags)
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	defer done()
	return l.Inner.FSetAttr(ctx, ih, in)
}

func (l *Layer) Lseek(ctx context.Context, fh backend.FileHandle, offset uint64, whence uint32) (uint64, proto.FsError) {
	ih, done, st := l.innerFor(ctx, fh, uint32(syscall.O_RDONLY))
	if st != proto.FsError_FS_OK {
		return 0, st
	}
	defer done()
	return l.Inner.Lseek(ctx, ih, offset, whence)
}

func (l *Layer) CopyFileRange(ctx context.Context, fhIn backend.FileHandle, offIn uint64, fhOut backend.FileHandle, offOut uint64, length, flags uint64) (uint64, proto.FsError) {
	l.nsMu.RLock() // see nsMu: a recorded-by-handle op vs a racing rename/unlink
	defer l.nsMu.RUnlock()
	in, doneIn, st := l.innerFor(ctx, fhIn, uint32(syscall.O_RDONLY))
	if st != proto.FsError_FS_OK {
		return 0, st
	}
	defer doneIn()
	out, doneOut, st := l.innerFor(ctx, fhOut, uint32(syscall.O_WRONLY))
	if st != proto.FsError_FS_OK {
		return 0, st
	}
	defer doneOut()
	return l.Inner.CopyFileRange(ctx, in, offIn, out, offOut, length, flags)
}

// innerFor returns the inner handle a server-side fd op on fh runs against,
// after settling fh's pending WAL state, and a func to call when done. For a
// synthetic handle that is a transient inner open of the (now materialised)
// file.
func (l *Layer) innerFor(ctx context.Context, fh backend.FileHandle, flags uint32) (backend.FileHandle, func(), proto.FsError) {
	fh = live(fh)
	sh := asSynthetic(fh)
	if sh == nil {
		// The handle's own buffered writes first: the transport drains them
		// through the WAL on a delegated path, so they must be in the log
		// BEFORE the settle flush — drained later (by the transport's own
		// pre-op drain) they would be applied after the server-side op.
		if st := l.Inner.Flush(ctx, fh); st != proto.FsError_FS_OK {
			return nil, nil, st
		}
		settle := func() proto.FsError { return l.settle(ctx, fh.Path()) }
		if backend.Detached(fh) {
			settle = func() proto.FsError { return l.coord.settleFile(ctx, backend.HandleID(fh)) }
		}
		if st := settle(); st != proto.FsError_FS_OK {
			return nil, nil, st
		}
		return fh, func() {}, proto.FsError_FS_OK
	}
	if sh.path.Detached() {
		return nil, nil, proto.FsError_FS_ESTALE
	}
	p := sh.path.Get()
	if st := l.settle(ctx, p); st != proto.FsError_FS_OK {
		return nil, nil, st
	}
	ih, st := l.Inner.Open(ctx, p, flags)
	if st != proto.FsError_FS_OK {
		return nil, nil, st
	}
	return ih, func() { _ = l.Inner.Release(ctx, ih) }, proto.FsError_FS_OK
}

// lockHandle returns the inner handle that fh's locks are on.
func (l *Layer) lockHandle(ctx context.Context, fh backend.FileHandle) (backend.FileHandle, proto.FsError) {
	sh := asSynthetic(fh)
	if sh == nil {
		return fh, proto.FsError_FS_OK
	}
	l.nsMu.RLock() // see nsMu
	defer l.nsMu.RUnlock()
	return l.keepInner(ctx, sh)
}

// keepInner returns an inner handle on sh's file that stays open until sh is
// released. The caller holds nsMu.
func (l *Layer) keepInner(ctx context.Context, sh *syntheticHandle) (backend.FileHandle, proto.FsError) {
	sh.locksMu.Lock()
	defer sh.locksMu.Unlock()
	if sh.locks != nil {
		return sh.locks, proto.FsError_FS_OK
	}
	// A write lock needs a writable handle; the file's mode may not allow one.
	st := proto.FsError_FS_OK
	for _, flags := range []uint32{syscall.O_RDWR, syscall.O_RDONLY, syscall.O_WRONLY} {
		var ih backend.FileHandle
		if ih, _, st = l.innerFor(ctx, sh, flags); st == proto.FsError_FS_OK {
			sh.locks, sh.writable = ih, flags == syscall.O_RDWR
			break
		}
		if st != proto.FsError_FS_EACCES {
			break
		}
	}
	return sh.locks, st
}

// settle applies path's pending WAL state (a synchronous flush) so a
// server-side op on it sees the caller's writes.
func (l *Layer) settle(ctx context.Context, path string) proto.FsError {
	if l.coord.Has(path) {
		return l.coord.FsyncOf(ctx, path)
	}
	return proto.FsError_FS_OK
}

// multiLinked reports whether path names a pre-existing server file with more
// than one hard link. Its pending state would be keyed by this one name, so a
// read through another name would miss it (#267): mutations of such files are
// never deferred. Overlay-created files have a single name (Link refuses a
// file with pending state, so a linked file is always a server file), and
// directories' link counts don't name other paths.
func (l *Layer) multiLinked(ctx context.Context, path string) bool {
	if !l.mgr.IsDelegated(path) {
		return false // not deferrable anyway: skip the stat
	}
	if _, ok, tomb, baseDelta, _ := l.coord.Stat(path); ok && (tomb || !baseDelta) {
		return false
	}
	a, st := l.Inner.Stat(ctx, path)
	return st == proto.FsError_FS_OK && a != nil && a.Nlink > 1 && a.Mode&syscall.S_IFMT != syscall.S_IFDIR
}

// GetXAttr serves pending xattr state, falling through to inner when absent.
func (l *Layer) GetXAttr(ctx context.Context, path, attr string) ([]byte, proto.FsError) {
	if l.mgr.IsDelegated(path) && l.coord.Has(path) {
		val, set, removed := l.coord.Xattr(path, attr)
		if set {
			return val, proto.FsError_FS_OK
		}
		if removed {
			return nil, proto.FsError_FS_ENO_XATTR
		}
		// A file the overlay created exists only here: it has exactly the
		// xattrs recorded on it, so anything else is authoritatively absent.
		// No round trip — the kernel probes security.capability before every
		// write, which cost one RTT per deferred file (found dogfooding).
		if l.coord.OwnsFull(path) {
			return nil, proto.FsError_FS_ENO_XATTR
		}
		// No pending state for this xattr — fall through to inner.
	}
	return l.Inner.GetXAttr(ctx, path, attr)
}

// Readlink, ListXAttr and Access read a path's pending state like Stat does:
// an entry the overlay created exists only here (passing it to the server got
// ENOENT — which the FUSE adapter reports as ESTALE for an existing inode:
// `git add` of a freshly checked-out symlink failed with "readlink: Stale
// file handle"), and a pending delete hides the server's copy.

func (l *Layer) Readlink(ctx context.Context, path string) (string, proto.FsError) {
	if l.mgr.IsDelegated(path) {
		target, ok, gone := l.coord.Readlink(path)
		switch {
		case ok:
			return target, proto.FsError_FS_OK
		case gone || l.coord.Masked(path):
			return "", proto.FsError_FS_ENOENT
		}
		if _, full := l.coord.FullMode(path); full {
			return "", proto.FsError_FS_EINVAL // an overlay-created non-symlink
		}
	}
	return l.Inner.Readlink(ctx, path)
}

func (l *Layer) ListXAttr(ctx context.Context, path string) ([]string, proto.FsError) {
	if !l.mgr.IsDelegated(path) || !l.coord.Has(path) {
		if l.mgr.IsDelegated(path) && l.coord.Masked(path) {
			return nil, proto.FsError_FS_ENOENT
		}
		return l.Inner.ListXAttr(ctx, path)
	}
	set, removed, full, gone := l.coord.XattrNames(path)
	if gone {
		return nil, proto.FsError_FS_ENOENT
	}
	if full {
		return set, proto.FsError_FS_OK
	}
	base, st := l.Inner.ListXAttr(ctx, path)
	if st != proto.FsError_FS_OK {
		return nil, st
	}
	drop := make(map[string]bool, len(removed)+len(set))
	for _, n := range removed {
		drop[n] = true
	}
	for _, n := range set {
		drop[n] = true // re-added below once
	}
	out := make([]string, 0, len(base)+len(set))
	for _, n := range base {
		if !drop[n] {
			out = append(out, n)
		}
	}
	return append(out, set...), proto.FsError_FS_OK
}

// Access on an entry the overlay created checks its OWNER permission bits:
// this client created it, so the caller is its owner (the node's uid/gid are
// the server-side identity, not comparable with the local caller's).
func (l *Layer) Access(ctx context.Context, path string, mode uint32) proto.FsError {
	if l.mgr.IsDelegated(path) {
		if m, full := l.coord.FullMode(path); full {
			want := (mode & 7) << 6 // R_OK/W_OK/X_OK as owner bits
			if m&want != want {
				return proto.FsError_FS_EACCES
			}
			return proto.FsError_FS_OK
		}
		if _, _, gone := l.coord.Readlink(path); gone || l.coord.Masked(path) {
			return proto.FsError_FS_ENOENT
		}
	}
	return l.Inner.Access(ctx, path, mode)
}

// ── Write ops ─────────────────────────────────────────────────────────────────

// recordDeferred records op via the Coordinator, handling recall races. Every
// admission refusal is resolved from ONE atomic mgr.AdmissionState snapshot —
// never from separate IsDraining/IsWriteDelegated reads, which a drain ending
// grant-RETAINED (failed recall flush) between them can make look like a safe
// synchronous fallback while the retained deferred ops still sit in the WAL:
//
//   - draining → park in WaitDrained and re-decide — looping, because the
//     retry itself can be refused while ANOTHER (or a re-entered) drain is in
//     flight, and falling back synchronously mid-drain would race the
//     in-flight recall Apply stream (same hazard as Coordinator.Drain).
//   - delegated, non-rename → transient refusal (drain ended grant-retained
//     between the refusal and the snapshot): retry, never fall back.
//   - otherwise → return the refusal; the caller's synchronous fallback is
//     safe (grant gone ⇒ the recall flush SUCCEEDED, or an uncovered rename
//     endpoint handled by Rename's barrier path).
//
// A dead ctx exits while draining, returning the admission refusal: the
// caller's synchronous fallback fails fast on the same ctx anyway, so this
// escape trades the mid-drain guarantee for not spinning on a wait that can
// no longer park.
func (l *Layer) recordDeferred(ctx context.Context, op Op) error {
	for {
		err := l.coord.RecordOp(op)
		if !stderrors.Is(err, ErrNotDelegated) || stderrors.Is(err, ErrQuarantined) {
			// admitted, ErrNotOwned, append failure, or a poisoned path —
			// final: the caller writes it synchronously (#296)
			return err
		}
		delegated, draining := l.mgr.AdmissionState(op.Path)
		switch {
		case draining:
			if ctx.Err() != nil {
				return err // dead ctx: sync fallback fails fast on it anyway
			}
			l.mgr.WaitDrained(ctx, op.Path)
		case delegated && op.NewPath == "":
			// Transient: a drain ended grant-RETAINED between the refusal
			// and this snapshot. Non-rename admission depends only on
			// op.Path, so the next attempt admits — retry, never fall back
			// synchronously while the grant (and possibly pending ops) live.
		default:
			// Grant gone (single-snapshot ⇒ recall flush succeeded ⇒ sync is
			// safe), or a rename whose NewPath side is uncovered — the
			// caller's synchronous path handles both (rename via the
			// BeginDrain barrier + HasSubtree flush).
			return err
		}
	}
}

// recordNameChange is recordDeferred for a rename or unlink: moveHandles moves
// or detaches the inner layers' open handles in one step with the record, so no
// buffered write is recorded under the old name in between (Coordinator.names).
func (l *Layer) recordNameChange(ctx context.Context, op Op, moveHandles func()) error {
	l.coord.names.Lock()
	defer l.coord.names.Unlock()
	err := l.recordDeferred(ctx, op)
	if err == nil {
		moveHandles()
	}
	return err
}

// deferOrForward is the shared status-only body: defer via the WAL, or forward
// to inner when not write-delegated, or EIO on a durable-append failure.
func (l *Layer) deferOrForward(ctx context.Context, op Op, forward func() proto.FsError) proto.FsError {
	switch err := l.recordDeferred(ctx, op); {
	case err == nil:
		return proto.FsError_FS_OK
	case stderrors.Is(err, ErrNotDelegated):
		return forward()
	default:
		return proto.FsError_FS_EIO
	}
}

// Create records a pending create in the WAL for delegated parents and returns
// a synthetic handle + the overlay's attr. Falls back to inner when the path
// is not write-delegated (never was, or a recall just handed it off).
//
// The returned syntheticHandle is R/W-capable via the overlay:
// Write routes through coord.RecordOp; Read serves from coord.ReadMerge with
// an empty base. Open on the same path (e.g. after close+reopen) returns a
// fresh syntheticHandle for the same overlay-created file.
func (l *Layer) Create(ctx context.Context, parent, name string, flags, mode uint32) (backend.FileHandle, *backend.Attr, proto.FsError) {
	l.nsMu.RLock() // see nsMu
	defer l.nsMu.RUnlock()
	path := backend.JoinPath(parent, name)
	op := Op{Kind: OpCreate, Path: path, Mode: mode, Flags: flags}
	switch err := l.recordDeferred(ctx, op); {
	case err == nil:
		attr, ok, _, _, _ := l.coord.Stat(path)
		if !ok {
			return nil, nil, proto.FsError_FS_EIO
		}
		l.coord.refusals.take(path) // of a file that had this name
		return l.newSynthetic(path), attr, proto.FsError_FS_OK
	case stderrors.Is(err, ErrNotDelegated):
		return l.Inner.Create(ctx, parent, name, flags, mode)
	default:
		return nil, nil, proto.FsError_FS_EIO
	}
}

// Mkdir records a pending mkdir in the WAL for delegated paths. Falls back to
// inner when the path is not write-delegated.
func (l *Layer) Mkdir(ctx context.Context, path string, mode uint32) (*backend.Attr, proto.FsError) {
	op := Op{Kind: OpMkdir, Path: path, Mode: mode}
	switch err := l.recordDeferred(ctx, op); {
	case err == nil:
		attr, ok, _, _, _ := l.coord.Stat(path)
		if !ok {
			log.Log.Warn("wal: deferred Mkdir overlay Stat !ok -> EIO", zap.String("path", path))
			return nil, proto.FsError_FS_EIO
		}
		return attr, proto.FsError_FS_OK
	case stderrors.Is(err, ErrNotDelegated):
		return l.Inner.Mkdir(ctx, path, mode)
	default:
		log.Log.Warn("wal: deferred Mkdir RecordOp failed -> EIO", zap.String("path", path))
		return nil, proto.FsError_FS_EIO
	}
}

// Unlink records a pending delete for delegated paths. Falls back to inner
// when the path is not write-delegated.
func (l *Layer) Unlink(ctx context.Context, path string) proto.FsError {
	l.nsMu.Lock() // see nsMu
	defer l.nsMu.Unlock()
	undo := l.orphanOpenAt(ctx, path) // open handles keep the unlinked file (#274)
	var st proto.FsError
	// Inner handles open on the file detach too: the deferred unlink never
	// reaches them, and the name may be re-created (#279).
	switch err := l.recordNameChange(ctx, Op{Kind: OpUnlink, Path: path}, func() {
		backend.NotifyDeferredUnlink(l.Inner, path)
	}); {
	case err == nil:
		st = proto.FsError_FS_OK
	case stderrors.Is(err, ErrNotDelegated):
		st = l.Inner.Unlink(ctx, path)
	default:
		st = proto.FsError_FS_EIO
	}
	if st == proto.FsError_FS_OK {
		l.open.Unlink(path)
		l.coord.refusals.take(path) // nobody will miss those bytes
	} else {
		undo()
	}
	return st
}

// Rmdir records a pending rmdir for delegated paths. Falls back to inner when
// the path is not write-delegated.
func (l *Layer) Rmdir(ctx context.Context, path string) proto.FsError {
	if l.mgr.IsDelegated(path) {
		// A deferred rmdir must fail locally the way the filesystem would:
		// the overlay alone does not know the server's children, so without
		// this check "rmdir if empty" (git probes it on ref directories)
		// reported success, the server then refused it with ENOTEMPTY, and
		// it was quarantined with every later op beneath it.
		if st := l.rmdirAllowed(ctx, path); st != proto.FsError_FS_OK {
			return st
		}
	}
	return l.deferOrForward(ctx, Op{Kind: OpRmdir, Path: path}, func() proto.FsError {
		return l.Inner.Rmdir(ctx, path)
	})
}

// rmdirAllowed checks a directory removal against the merged view (server
// entries plus pending changes): the path must exist, be a directory and
// list no entries.
func (l *Layer) rmdirAllowed(ctx context.Context, path string) proto.FsError {
	a, st := l.Stat(ctx, path)
	if st != proto.FsError_FS_OK {
		return st
	}
	if a.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		return proto.FsError_FS_ENOTDIR
	}
	entries, st := l.ListDir(ctx, path)
	if st != proto.FsError_FS_OK {
		return st
	}
	for _, e := range entries {
		if e.Name != "." && e.Name != ".." {
			return proto.FsError_FS_ENOTEMPTY
		}
	}
	return proto.FsError_FS_OK
}

// Rename defers via the WAL only when the source is ENTIRELY the overlay's
// creation (a full-create node — the atomic-write `create tmp → rename over`
// fast path). A base or base-delta source cannot be represented by the overlay
// at the destination (the server holds content the overlay cannot re-home), so
// those renames run synchronously — under an admission barrier, after flushing
// any pending state touching either endpoint, so no deferred op is left
// targeting a path the rename has moved away (a stranded op would ENOENT on
// flush = ordered-halt data loss).
//
// The ownership decision is NOT made here: RecordOp decides it under recordMu,
// atomically with the append (ErrNotOwned otherwise). An unlocked gate here
// could race a concurrent commitFlushed clearing the full-create node between
// the check and the append — applyRename would then tombstone the source and
// synthesize nothing at the destination (both paths ENOENT locally until the
// next flush). recordDeferred passes ErrNotOwned straight through (its loop
// only parks on ErrNotDelegated while a drain is in flight).
func (l *Layer) Rename(ctx context.Context, oldPath, newPath string, flags uint32) proto.FsError {
	l.nsMu.Lock() // see nsMu
	defer l.nsMu.Unlock()
	// Handles open on a file a plain rename replaces keep it (#274). NOREPLACE
	// never replaces a file, and EXCHANGE keeps both.
	undo := func() {}
	if flags == 0 && oldPath != newPath {
		undo = l.orphanOpenAt(ctx, newPath)
	}
	st := l.rename(ctx, oldPath, newPath, flags)
	if st != proto.FsError_FS_OK {
		undo()
	}
	return st
}

func (l *Layer) rename(ctx context.Context, oldPath, newPath string, flags uint32) proto.FsError {
	// A flagged rename (RENAME_NOREPLACE / RENAME_EXCHANGE) is never deferred:
	// the overlay models only plain renames, and its outcome depends on the
	// server's view of the target. It runs synchronously below, after pending
	// state on either endpoint is flushed (#262).
	if flags == 0 {
		op := Op{Kind: OpRename, Path: oldPath, NewPath: newPath}
		// Inner handles follow (or, replaced, detach) as well: the deferred
		// rename never reaches them (#279).
		switch err := l.recordNameChange(ctx, op, func() {
			backend.NotifyDeferredRename(l.Inner, oldPath, newPath)
		}); {
		case err == nil:
			l.open.Rename(oldPath, newPath)
			return proto.FsError_FS_OK
		case stderrors.Is(err, ErrNotOwned), stderrors.Is(err, ErrNotDelegated):
			// Not deferrable: run synchronously below.
		default:
			return proto.FsError_FS_EIO
		}
	}
	// Admission barrier over BOTH endpoints for the compound flush-then-rename:
	// without it, a racing thread could defer a new op referencing the
	// pre-rename path between coord.Fsync and Inner.Rename — stranded against a
	// path the rename has moved away, so a later flush ENOENTs it (ordered-halt
	// loss). BeginDrain reuses the recall drain machinery: racing deferrals are
	// refused admission, park in WaitDrained, and re-decide after release.
	// Open handles under oldPath follow the rename (Layer.open), so an
	// already-open fd records its later ops against the new path.
	// The barrier is taken even for fully-undelegated renames: concurrent
	// Drain/recordDeferred calls under the endpoints briefly park instead of
	// going straight to the wire — harmless serialization, and release never
	// depends on the parked ops.
	releaseOld := l.mgr.BeginDrain(oldPath)
	defer releaseOld()
	releaseNew := l.mgr.BeginDrain(newPath)
	defer releaseNew()
	// Flush first when either endpoint, anything under it, or anything above
	// it is pending: the server must see the same tree the caller does (e.g.
	// a server directory renamed into a directory only the overlay has yet).
	if l.coord.HasSubtree(oldPath) || l.coord.HasSubtree(newPath) ||
		l.coord.HasAncestor(oldPath) || l.coord.HasAncestor(newPath) {
		if st := l.coord.Fsync(ctx); st != proto.FsError_FS_OK {
			return st
		}
	}
	// A file whose content the server refused must not replace a good one.
	if st := l.coord.refusals.takeTree(oldPath); st != proto.FsError_FS_OK {
		return st
	}
	st := l.Inner.Rename(ctx, oldPath, newPath, flags)
	if st == proto.FsError_FS_OK {
		if flags == backend.RenameExchange {
			l.open.Exchange(oldPath, newPath)
		} else {
			l.open.Rename(oldPath, newPath)
		}
	}
	return st
}

// SetAttr records a pending setattr for delegated paths and returns merged
// attrs. Falls back to inner when the path is not write-delegated.
func (l *Layer) SetAttr(ctx context.Context, path string, in backend.SetAttrIn) (*backend.Attr, proto.FsError) {
	if in.Valid&(backend.FATTR_UID|backend.FATTR_GID) != 0 && l.changesOwner(ctx, path, in) {
		// An ownership change is only legal if the server says so (a non-root
		// caller can't give a file away): never defer it (#266). Deferred, it
		// "succeeded", then the server refused it at flush and it was
		// quarantined. Settle the path, then apply synchronously. A chown to
		// the current ids (tar restoring ownership as its own user) stays
		// deferred.
		if st := l.settle(ctx, path); st != proto.FsError_FS_OK {
			return nil, st
		}
		return l.Inner.SetAttr(ctx, path, in)
	}
	if l.multiLinked(ctx, path) {
		// A truncate deferred here would turn the file into an overlay node
		// that only this name reaches (#267).
		if st := l.settle(ctx, path); st != proto.FsError_FS_OK {
			return nil, st
		}
		return l.Inner.SetAttr(ctx, path, in)
	}
	if l.mgr.IsDelegated(path) {
		// Writes acked earlier must be recorded before this: a deferred truncate
		// or utimens would otherwise be undone by them at the next flush.
		backend.DrainWrites(ctx, l.Inner, path)
	}
	op := Op{
		Kind:  OpSetAttr,
		Path:  path,
		Valid: in.Valid,
		Mode:  in.Mode,
		UID:   in.Uid,
		GID:   in.Gid,
	}
	if in.Valid&backend.FATTR_SIZE != 0 {
		op.Size = in.Size
	}
	if in.Valid&backend.FATTR_ATIME != 0 && in.Atime != nil {
		op.AtimeSec = in.Atime.Unix()
		op.AtimeNsec = uint32(in.Atime.Nanosecond())
	}
	if in.Valid&backend.FATTR_MTIME != 0 && in.Mtime != nil {
		op.MtimeSec = in.Mtime.Unix()
		op.MtimeNsec = uint32(in.Mtime.Nanosecond())
	}
	switch err := l.recordDeferred(ctx, op); {
	case err == nil:
		return l.mergedStat(ctx, path)
	case stderrors.Is(err, ErrNotDelegated):
		return l.Inner.SetAttr(ctx, path, in)
	default:
		return nil, proto.FsError_FS_EIO
	}
}

// pendingModeDenies reports whether path's pending mode lacks an owner
// permission bit that an open with flags needs.
func pendingModeDenies(c *Coordinator, path string, flags uint32) bool {
	a, ok, tomb, _, _ := c.Stat(path)
	if !ok || tomb || a == nil {
		return false
	}
	var need uint32
	switch flags & syscall.O_ACCMODE {
	case syscall.O_RDONLY:
		need = 0o400
	case syscall.O_WRONLY:
		need = 0o200
	default:
		need = 0o600
	}
	if flags&syscall.O_TRUNC != 0 {
		need |= 0o200
	}
	return a.Mode&need != need
}

// changesOwner reports whether in would change path's uid or gid (both sides
// are server ids at this layer). An unknown current owner counts as a change.
func (l *Layer) changesOwner(ctx context.Context, path string, in backend.SetAttrIn) bool {
	cur, st := l.mergedStat(ctx, path)
	if st != proto.FsError_FS_OK || cur == nil {
		return true
	}
	return (in.Valid&backend.FATTR_UID != 0 && in.Uid != cur.Uid) ||
		(in.Valid&backend.FATTR_GID != 0 && in.Gid != cur.Gid)
}

// Link is never deferred (deferred state is keyed by path, and a hard link
// gives a file a second name), and it never forces a flush either. When
// neither name nor any of their ancestors has pending state, the server
// already has the tree the link needs and it goes straight through.
// Otherwise it is refused with EXDEV, the "can't hard-link here, copy
// instead" answer: flushing first would make every link a full WAL drain, and
// git — which publishes every object with link(tmp, final) and falls back to
// rename(2) — went from 5 to 1472 RPCs on a clone+commit. Callers fall back
// (git renames, cp -l/rsync/pnpm copy); `ln` of a just-written file works once
// its writes are flushed (fsync, close-to-open, or the flush window).
// A linked file has more than one link on the server, so multiLinked writes
// its later mutations through.
func (l *Layer) Link(ctx context.Context, oldPath, newPath string) (*backend.Attr, proto.FsError) {
	for _, p := range []string{oldPath, newPath} {
		if l.coord.Has(p) || l.coord.HasAncestor(p) {
			return nil, proto.FsError_FS_EXDEV
		}
	}
	return l.Inner.Link(ctx, oldPath, newPath)
}

// Symlink records a pending symlink create for delegated paths. Falls back to
// inner when the path is not write-delegated.
func (l *Layer) Symlink(ctx context.Context, target, linkPath string) (*backend.Attr, proto.FsError) {
	op := Op{Kind: OpSymlink, Path: linkPath, Data: []byte(target)}
	switch err := l.recordDeferred(ctx, op); {
	case err == nil:
		attr, ok, _, _, _ := l.coord.Stat(linkPath)
		if !ok {
			return nil, proto.FsError_FS_EIO
		}
		return attr, proto.FsError_FS_OK
	case stderrors.Is(err, ErrNotDelegated):
		return l.Inner.Symlink(ctx, target, linkPath)
	default:
		return nil, proto.FsError_FS_EIO
	}
}

// SetXAttr records a pending xattr set for delegated paths. Falls back to
// inner when the path is not write-delegated.
func (l *Layer) SetXAttr(ctx context.Context, path, attr string, data []byte, flags uint32) proto.FsError {
	if flags != 0 || !fsconv.XattrWritable(attr) || l.multiLinked(ctx, path) {
		// The server refuses names that are not writable; ask it now instead of
		// failing a batch of deferred writes later. XATTR_CREATE / XATTR_REPLACE depend on whether the name exists on
		// the server: never defer them (#266) — settle, then let the server
		// answer EEXIST / ENODATA. Hard-linked files: see multiLinked.
		if st := l.settle(ctx, path); st != proto.FsError_FS_OK {
			return st
		}
		return l.Inner.SetXAttr(ctx, path, attr, data, flags)
	}
	op := Op{
		Kind:       OpSetXAttr,
		Path:       path,
		XattrName:  attr,
		XattrValue: data,
		XattrFlags: flags,
	}
	return l.deferOrForward(ctx, op, func() proto.FsError {
		return l.Inner.SetXAttr(ctx, path, attr, data, flags)
	})
}

// RemoveXAttr records a pending xattr removal for delegated paths. Falls back
// to inner when the path is not write-delegated.
func (l *Layer) RemoveXAttr(ctx context.Context, path, attr string) proto.FsError {
	if !fsconv.XattrWritable(attr) || l.multiLinked(ctx, path) {
		if st := l.settle(ctx, path); st != proto.FsError_FS_OK {
			return st
		}
		return l.Inner.RemoveXAttr(ctx, path, attr)
	}
	op := Op{Kind: OpRemoveXAttr, Path: path, XattrName: attr}
	return l.deferOrForward(ctx, op, func() proto.FsError {
		return l.Inner.RemoveXAttr(ctx, path, attr)
	})
}

// ── mergedStat ───────────────────────────────────────────────────────────────

// mergedStat computes the authoritative Attr for a delegated path with pending
// overlay state. It handles both full-create nodes (authoritative) and
// base-delta nodes (require merge with inner).
//
// Base-delta merge rules (baseDelta=true):
//   - Fetch base attrs from inner.Stat; copy into a local value (never mutate
//     inner's returned pointer — it may be shared by the cache above).
//   - OR the base S_IFMT type bits into the overlay mode (the overlay only
//     carries permission bits on a baseDelta SetAttr).
//   - Overlay only FATTR_*-masked fields (the valid bitmask).
//   - Size: if FATTR_SIZE is set → overlay.Size (authoritative truncate/extend);
//     else → max(base.Size, overlay.Size) (write-past-EOF append case).
func (l *Layer) mergedStat(ctx context.Context, path string) (*backend.Attr, proto.FsError) {
	attr, ok, tombstoned, baseDelta, valid := l.coord.Stat(path)
	if !ok {
		// No pending state — fall through to inner.
		return l.Inner.Stat(ctx, path)
	}
	if tombstoned {
		return nil, proto.FsError_FS_ENOENT
	}
	if !baseDelta {
		// Full overlay-created node: attr is authoritative.
		return attr, proto.FsError_FS_OK
	}

	// Base-delta: fetch base from inner, merge.
	baseAttr, ferr := l.Inner.Stat(ctx, path)
	if ferr != proto.FsError_FS_OK {
		// If inner can't stat it either (e.g., newly created path the inner
		// doesn't know about yet), fall back to the overlay attr as-is.
		return attr, proto.FsError_FS_OK
	}

	// Copy base into a local struct so we never mutate the pointer returned
	// by inner (the cache may have returned a shared value).
	merged := *baseAttr

	// OR in the base's S_IFMT type bits. The overlay's mode for a baseDelta
	// SetAttr carries only permission bits (the type bits are 0 there), so
	// we must restore the base type.
	if valid&backend.FATTR_MODE != 0 {
		typeBits := baseAttr.Mode & uint32(syscall.S_IFMT)
		permBits := attr.Mode & 0o7777
		merged.Mode = typeBits | permBits
	}
	if valid&backend.FATTR_UID != 0 {
		merged.Uid = attr.Uid
	}
	if valid&backend.FATTR_GID != 0 {
		merged.Gid = attr.Gid
	}
	if valid&backend.FATTR_SIZE != 0 {
		// Authoritative truncate/extend.
		merged.Size = attr.Size
		merged.Blocks = (attr.Size + 511) / 512
	} else if attr.Size > merged.Size {
		// Write-past-EOF: pending writes extended beyond base EOF.
		merged.Size = attr.Size
		merged.Blocks = (attr.Size + 511) / 512
	}
	if valid&backend.FATTR_ATIME != 0 {
		merged.Atime = attr.Atime
		merged.Atimensec = attr.Atimensec
	}
	if valid&backend.FATTR_MTIME != 0 {
		merged.Mtime = attr.Mtime
		merged.Mtimensec = attr.Mtimensec
	}
	// Always bump ctime and version to the overlay's values (they're updated
	// on every Apply).
	merged.Ctime = attr.Ctime
	merged.Version = attr.Version

	return &merged, proto.FsError_FS_OK
}

// ── lifecycle ─────────────────────────────────────────────────────────────────

// Close stops the interval flusher and closes the WAL log, then closes the
// inner backend. The Overlay and delegation.Manager have their own lifecycles
// and are NOT closed here.
func (l *Layer) Close() error {
	coordErr := l.coord.Close()
	innerErr := l.Inner.Close()
	if coordErr != nil {
		return coordErr
	}
	return innerErr
}

// ── path helpers ──────────────────────────────────────────────────────────────
