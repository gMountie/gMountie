// node.go bridges go-fuse fs.NodeXXX interfaces to FileSystemBackend.
// Each adapter method is intentionally thin: translate path/types,
// delegate to the backend, and translate the backend's proto.FsError to a
// syscall.Errno.
//
// A single node type serves both the mount root and every descendant —
// go-fuse's Inode.Path(nil) already returns "" for the root inode, so no
// dedicated root type is needed (mirrors go-fuse's own LoopbackNode). All
// nodes share a FileSystemBackend (set at construction). Paths are computed
// on demand via Inode.Path(nil) rather than cached on the struct — go-fuse
// mutates the inode tree under us (Rename's MvChild, hardlinks) and a cached
// path would go stale, sending subsequent ops to the old name on the server.
package gofuse

import (
	"context"
	"maps"
	"math"
	"path"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	fserr "go.gmountie.dev/gmountie/pkg/common/fserr"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/hanwen/go-fuse/v3/fs"
	"github.com/hanwen/go-fuse/v3/fuse"
)

// sqliteShmSuffix is the SQLite WAL shared-memory sidecar suffix. SQLite
// MAP_SHARED-mmaps this file to coordinate WAL access; over a FUSE mount that
// shared writable mapping can't be backed, so the page fault dies with SIGBUS
// (and the leftover -shm/-wal pin the DB in WAL mode, so every later open
// SIGBUSes too — bricking it). Opening it direct-IO makes the kernel refuse
// the mmap with a clean error, so SQLite returns SQLITE_IOERR instead of
// crashing. See issue #111.
const sqliteShmSuffix = "-shm"

// gMountieNode is an inode of a gMountie mount (root and descendants alike).
// Its path relative to the mount root is derived on demand from the inode
// tree's current position (see path()); never cache it. backend is shared
// across the whole tree (copied at construction time). UID/GID rewriting is
// no longer done here — the identity backend layer (pkg/client/backend/identity),
// composed outermost, rewrites server↔local ids so this adapter is pure
// type-translation.
type gMountieNode struct {
	fs.Inode

	backend backend.FileSystemBackend
	// directIOAlways forces FOPEN_DIRECT_IO on every Open/Create (the
	// fuse.direct_io escape hatch for mmap-heavy workloads). Independently,
	// SQLite -shm sidecars always open direct-IO; see wantDirectIO.
	directIOAlways bool

	// openMu guards openFiles: this inode's open handles. An orphaned inode
	// (see livePath) has no path, so fd-less metadata ops the kernel sends for
	// it (fchmod/futimes arrive without a handle) run through one of these.
	openMu    sync.Mutex
	openFiles map[*gMountieFile]struct{}
	// told is what the kernel last heard about this file's contents.
	told toldAttr
	// opened are the inodes of this mount with open handles (shared by all).
	opened *openNodes

	// stale holds, on a directory, the opens of children that were answered with
	// ESTALE because the file had been replaced, and when (see otherFile).
	staleMu sync.Mutex
	stale   map[staleOpen]time.Time
}

// NewMountieRoot constructs the root inode wrapping a FileSystemBackend.
// UID/GID rewriting is handled by the identity backend layer (composed
// outermost), not here — the backend passed in already yields local display
// ids on the way up and expects local ids on SetAttr on the way down.
// directIOAlways forces direct-IO on every handle (fuse.direct_io); even when
// false, SQLite -shm sidecars still open direct-IO (see wantDirectIO).
// Mount code passes the returned value to fs.Mount.
func NewMountieRoot(backend backend.FileSystemBackend, directIOAlways bool) fs.InodeEmbedder {
	return &gMountieNode{backend: backend, directIOAlways: directIOAlways, opened: &openNodes{}}
}

// livePath returns the inode's path relative to the mount root, with no
// leading slash, computed from the live inode tree so go-fuse's MvChild
// (during Rename) is reflected immediately. The root inode's path is "".
//
// ok is false for an ORPHANED inode: its name was unlinked, or an ancestor
// directory was deleted, so it is no longer reachable from the root. Such an
// inode has no path — and its last-known one must never be used: go-fuse's
// Path(nil) returns "" (the volume root) for an unlinked file and a truncated
// suffix (e.g. "f", an unrelated root-level namesake) for a file under a
// deleted directory, so a metadata op would hit the wrong file (#270, #264).
func (n *gMountieNode) livePath() (p string, ok bool) {
	var segs []string
	in := &n.Inode
	for !in.IsRoot() {
		name, parent := in.Parent()
		if parent == nil {
			return "", false
		}
		segs = append(segs, name)
		in = parent
	}
	for i, j := 0, len(segs)-1; i < j; i, j = i+1, j-1 {
		segs[i], segs[j] = segs[j], segs[i]
	}
	return strings.Join(segs, "/"), true
}

// resolvedPath is livePath, verified for a hard-linked inode. Such an inode
// lists every name it was seen under, and one may be stale: another client may
// have deleted it or renamed something over it, and an event can arrive late
// or (for this client's own changes) never. Addressing the server through a
// stale name would hit whatever file now holds it, so each name is checked
// against the inode number and the first that still names this file is used.
// That includes a file whose newest name has no path any more because its
// folder is gone: only when no name holds is the file orphaned.
// Directories and single-name files (nearly every node) cost nothing extra.
func (n *gMountieNode) resolvedPath(ctx context.Context) (string, bool) {
	p, ok := n.livePath()
	parents := n.Parents()
	if len(parents) <= 1 {
		return p, ok
	}
	want := n.fileID()
	for _, ip := range parents {
		dir, ok := ip.Parent.Operations().(*gMountieNode)
		if !ok {
			continue
		}
		dp, ok := dir.livePath()
		if !ok {
			continue
		}
		cand := childPath(dp, ip.Name)
		if a, st := n.backend.Stat(ctx, cand); st == proto.FsError_FS_OK && a != nil && a.ID() == want {
			return cand, true
		}
	}
	return p, ok // no name verified (all stale or unreachable): the first, as before
}

// trackOpen / untrackOpen maintain the inode's open-handle set.
func (n *gMountieNode) trackOpen(f *gMountieFile) {
	f.node = n
	n.openMu.Lock()
	if n.openFiles == nil {
		n.openFiles = make(map[*gMountieFile]struct{})
	}
	n.openFiles[f] = struct{}{}
	first := len(n.openFiles) == 1
	n.openMu.Unlock()
	if first {
		n.opened.add(n)
	}
}

func (n *gMountieNode) untrackOpen(f *gMountieFile) {
	n.openMu.Lock()
	delete(n.openFiles, f)
	last := len(n.openFiles) == 0
	n.openMu.Unlock()
	if last {
		n.opened.remove(n)
	}
}

// openNodes are the inodes with open handles, by the file they stand for. The
// kernel keeps the pages of an open file whatever happens to its name, so a
// change to the file can't be told to it by name alone.
type openNodes struct {
	mu     sync.Mutex
	byFile map[backend.FileID]map[*gMountieNode]struct{}
}

func (o *openNodes) add(n *gMountieNode) {
	o.mu.Lock()
	defer o.mu.Unlock()
	id := n.fileID()
	if o.byFile == nil {
		o.byFile = make(map[backend.FileID]map[*gMountieNode]struct{})
	}
	if o.byFile[id] == nil {
		o.byFile[id] = make(map[*gMountieNode]struct{})
	}
	o.byFile[id][n] = struct{}{}
}

// remove takes n out, unless it was opened again since.
func (o *openNodes) remove(n *gMountieNode) {
	o.mu.Lock()
	defer o.mu.Unlock()
	n.openMu.Lock()
	defer n.openMu.Unlock()
	if len(n.openFiles) > 0 {
		return
	}
	id := n.fileID()
	if delete(o.byFile[id], n); len(o.byFile[id]) == 0 {
		delete(o.byFile, id)
	}
}

// of returns the open inodes that stand for the file id.
func (o *openNodes) of(id backend.FileID) []*gMountieNode {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Collect(maps.Keys(o.byFile[id]))
}

// orphanHandle picks the handle an orphaned inode's metadata op runs through:
// the one the kernel passed, else any open handle of this inode. nil means the
// inode has no open handle left, so it is gone for good (ESTALE).
func (n *gMountieNode) orphanHandle(fh fs.FileHandle) *gMountieFile {
	if f, ok := fh.(*gMountieFile); ok {
		return f
	}
	n.openMu.Lock()
	defer n.openMu.Unlock()
	for f := range n.openFiles {
		return f
	}
	return nil
}

// newChild attaches a child inode sharing this node's backend.
func (n *gMountieNode) newChild(ctx context.Context, a *backend.Attr) *fs.Inode {
	return n.NewInode(ctx, &gMountieNode{
		backend:        n.backend,
		directIOAlways: n.directIOAlways,
		opened:         n.opened,
		told:           toldOf(a),
	}, fs.StableAttr{
		Mode: a.Mode,
		Ino:  a.Ino,
		Gen:  uint64(a.Gen),
	})
}

// fileID is the file this inode stands for.
func (n *gMountieNode) fileID() backend.FileID {
	sa := n.StableAttr()
	return backend.FileID{Ino: sa.Ino, Gen: uint32(sa.Gen)}
}

// gMountieFile is the open-file adapter satisfying fs.FileReader,
// fs.FileWriter, fs.FileFlusher, fs.FileFsyncer, fs.FileReleaser.
type gMountieFile struct {
	backend backend.FileSystemBackend
	fh      backend.FileHandle
	node    *gMountieNode // the inode this handle is open on (set by trackOpen)
	// other: the handle is open on another file than the inode stands for (see
	// otherFile). It bypasses the page cache and answers for its own attributes.
	other bool
}

// Compile-time interface assertions — these ensure the node satisfies
// the go-fuse interfaces it claims to. If a signature drifts upstream,
// the build breaks here, not at mount-time.
var (
	_ fs.NodeLookuper       = (*gMountieNode)(nil)
	_ fs.NodeReaddirer      = (*gMountieNode)(nil)
	_ fs.NodeStatfser       = (*gMountieNode)(nil)
	_ fs.NodeGetattrer      = (*gMountieNode)(nil)
	_ fs.NodeSetattrer      = (*gMountieNode)(nil)
	_ fs.NodeOpener         = (*gMountieNode)(nil)
	_ fs.NodeCreater        = (*gMountieNode)(nil)
	_ fs.NodeMkdirer        = (*gMountieNode)(nil)
	_ fs.NodeRmdirer        = (*gMountieNode)(nil)
	_ fs.NodeLinker         = (*gMountieNode)(nil)
	_ fs.NodeUnlinker       = (*gMountieNode)(nil)
	_ fs.NodeRenamer        = (*gMountieNode)(nil)
	_ fs.NodeAccesser       = (*gMountieNode)(nil)
	_ fs.NodeGetxattrer     = (*gMountieNode)(nil)
	_ fs.NodeSetxattrer     = (*gMountieNode)(nil)
	_ fs.NodeRemovexattrer  = (*gMountieNode)(nil)
	_ fs.NodeListxattrer    = (*gMountieNode)(nil)
	_ fs.NodeCopyFileRanger = (*gMountieNode)(nil)
	_ fs.NodeFsyncer        = (*gMountieNode)(nil)

	_ fs.FileReader    = (*gMountieFile)(nil)
	_ fs.FileWriter    = (*gMountieFile)(nil)
	_ fs.FileFlusher   = (*gMountieFile)(nil)
	_ fs.FileFsyncer   = (*gMountieFile)(nil)
	_ fs.FileReleaser  = (*gMountieFile)(nil)
	_ fs.FileAllocater = (*gMountieFile)(nil)
	_ fs.FileGetlker   = (*gMountieFile)(nil)
	_ fs.FileSetlker   = (*gMountieFile)(nil)
	_ fs.FileSetlkwer  = (*gMountieFile)(nil)
	_ fs.FileLseeker   = (*gMountieFile)(nil)
)

// toldAttr is the part of a file's attributes that shows a change of its
// contents. The kernel cuts every read at the size it was told.
type toldAttr struct {
	size, mtime uint64
	mtimensec   uint32
	known       bool
}

func toldOf(a *backend.Attr) toldAttr {
	return toldAttr{size: a.Size, mtime: a.Mtime, mtimensec: a.Mtimensec, known: true}
}

// tell fills in the kernel's answer about this inode and remembers it.
func (n *gMountieNode) tell(dst *fuse.Attr, a *backend.Attr) {
	setAttrFromBackend(dst, a)
	n.openMu.Lock()
	n.told = toldOf(a)
	n.openMu.Unlock()
}

// outdated reports whether the kernel was told something else than a, the
// attributes an open just returned (nil = unknown).
func (n *gMountieNode) outdated(a *backend.Attr) bool {
	if a == nil {
		return false
	}
	n.openMu.Lock()
	defer n.openMu.Unlock()
	return n.told != toldOf(a)
}

// setAttrFromBackend populates a fuse.Attr from a backend Attr. It is a plain
// field copy — the backend (with the identity layer composed outermost) has
// already rewritten Uid/Gid to local display ids, so no rewrite happens here.
// Used by Getattr/Lookup/Create/Mkdir/Setattr/Symlink handlers.
func setAttrFromBackend(dst *fuse.Attr, a *backend.Attr) {
	dst.Ino = a.Ino
	dst.Size = a.Size
	dst.Blocks = a.Blocks
	dst.Atime = a.Atime
	dst.Mtime = a.Mtime
	dst.Ctime = a.Ctime
	dst.Atimensec = a.Atimensec
	dst.Mtimensec = a.Mtimensec
	dst.Ctimensec = a.Ctimensec
	dst.Mode = a.Mode
	dst.Nlink = a.Nlink
	dst.Uid = a.Uid
	dst.Gid = a.Gid
	dst.Rdev = a.Rdev
	dst.Blksize = a.Blksize
}

// childPath joins the parent path with the child name. Uses path.Join
// so "" + "x" -> "x", "a/b" + "x" -> "a/b/x".
func childPath(parent, name string) string {
	if parent == "" {
		return name
	}
	return path.Join(parent, name)
}

// --- Lookup ---

func (n *gMountieNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return nil, syscall.ENOENT // the kernel refuses lookups in a dead dir; never resolve one
	}
	a, st := n.backend.Lookup(ctx, p, name)
	if st != proto.FsError_FS_OK {
		return nil, fserr.ToErrno(st)
	}
	setAttrFromBackend(&out.Attr, a)
	if old := n.GetChild(name); old != nil {
		keep := keepSyntheticChild(old.StableAttr(), a)
		if on, ok := old.Operations().(*gMountieNode); ok && (keep || on.fileID() == a.ID()) {
			on.tell(&out.Attr, a) // go-fuse keeps this inode, not the new one
		}
		if keep {
			return old, 0
		}
	}
	return n.newChild(ctx, a), 0
}

// keepSyntheticChild reports whether a lookup that found an entry the kernel
// knows under a synthetic inode number (a deferred, not-yet-flushed create)
// must keep that inode now that the backend reports the server's real number.
// Handing the kernel a new inode for the same name makes it drop the old
// dentry — and with it the cwd of every process inside a deferred directory:
// git, run in a repo it had just created, failed with "Unable to read current
// working directory" once its directories were flushed. Same type only: a
// different type is a genuinely different entry.
func keepSyntheticChild(old fs.StableAttr, a *backend.Attr) bool {
	return old.Ino >= backend.SyntheticInoBase && a.Ino < backend.SyntheticInoBase &&
		old.Mode&syscall.S_IFMT == a.Mode&syscall.S_IFMT
}

// --- Readdir ---

func (n *gMountieNode) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return nil, syscall.ENOENT
	}
	entries, st := n.backend.ListDir(ctx, p)
	if st != proto.FsError_FS_OK {
		return nil, fserr.ToErrno(st)
	}
	// Only the dirent part feeds the kernel here; per-entry attrs (plus
	// listings) are consumed by the cache layer, which primes its attr
	// cache before the entries reach this adapter.
	fuseEntries := make([]fuse.DirEntry, 0, len(entries))
	for _, e := range entries {
		fuseEntries = append(fuseEntries, fuse.DirEntry{
			Mode: e.Mode,
			Name: e.Name,
			Ino:  e.Ino,
		})
	}
	return fs.NewListDirStream(fuseEntries), 0
}

// retriesStale: the kernel answers ESTALE by looking the name up again, once.
const retriesStale = runtime.GOOS == "linux"

// goneIsStale maps the errno of an operation the kernel addressed to an
// EXISTING inode by path (getattr/open/setattr/readlink/access/xattrs). A
// server ENOENT there means the inode's path vanished — a peer deleted or
// renamed it — while the kernel still holds a dentry for it (cached for
// fuse.entry_timeout, or until the push-invalidation notify lands). Returning
// ESTALE makes the Linux VFS redo the path walk once with LOOKUP_REVAL
// (retry_estale), which re-looks the name up: open(O_CREAT) then creates the
// file instead of failing ENOENT, stat reports the fresh state. Found by the
// torture harness (a peer unlink, then a local create of the same name).
// Linux only: other kernels do not retry ESTALE, so ENOENT is kept there.
//
// ENOTDIR says the same: a folder on the way there is a file now.
func goneIsStale(st proto.FsError) syscall.Errno {
	if nameGone(st) && retriesStale {
		return syscall.ESTALE
	}
	return fserr.ToErrno(st)
}

// nameGone: the path led nowhere.
func nameGone(st proto.FsError) bool {
	return st == proto.FsError_FS_ENOENT || st == proto.FsError_FS_ENOTDIR
}

// nameFails: the path leads nowhere, or not to a file that is open here. It may
// also run through a directory that is closed to the user by now, or that was
// replaced with a symlink. An open file needs no name.
func nameFails(st proto.FsError) bool {
	return nameGone(st) || st == proto.FsError_FS_EACCES || st == proto.FsError_FS_ELOOP
}

// --- Getattr ---

func (n *gMountieNode) Getattr(ctx context.Context, fh fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		// Orphaned (e.g. fstat on an unlinked open file): stat the open file
		// itself; its last-known path would name the wrong file (#264).
		f := n.orphanHandle(fh)
		if f == nil {
			return syscall.ESTALE
		}
		a, st := n.backend.FGetAttr(ctx, f.fh)
		if st != proto.FsError_FS_OK {
			return fserr.ToErrno(st)
		}
		n.tell(&out.Attr, a)
		return 0
	}
	if f := n.otherHandle(); f != nil {
		if own := n.ownHandle(); own != nil {
			// Its reads go through the page cache, which is cut at this size.
			// The other one's do not.
			f = own
		}
		if a, st := n.backend.FGetAttr(ctx, f.fh); st == proto.FsError_FS_OK {
			n.tell(&out.Attr, a)
			return 0
		}
	}
	a, st := n.backend.Stat(ctx, p)
	if nameFails(st) {
		// Deleted by another client while open here: fstat still works.
		if f := n.orphanHandle(fh); f != nil {
			if own, fst := n.backend.FGetAttr(ctx, f.fh); fst == proto.FsError_FS_OK {
				a, st = own, fst
			}
		}
	}
	if st != proto.FsError_FS_OK {
		if fh != nil {
			return fserr.ToErrno(st) // fstat: no path walk to retry
		}
		return goneIsStale(st)
	}
	// Another file has the name by now.
	if want := n.fileID(); a.ID() != want && want.Ino < backend.SyntheticInoBase && !n.IsRoot() {
		// The other file's size must not become this one's, even if this one is
		// not open: another program may be opening it right now.
		if f := n.orphanHandle(fh); f != nil {
			if a, st = n.backend.FGetAttr(ctx, f.fh); st != proto.FsError_FS_OK {
				return fserr.ToErrno(st)
			}
		} else if retriesStale {
			return syscall.ESTALE // look the name up again
		}
	}
	n.tell(&out.Attr, a)
	return 0
}

// --- Setattr ---

// Setattr folds the whole kernel SETATTR into ONE backend.SetAttr call
// (previously a serial Truncate→Chmod→Chown→Utimens fan-out plus a trailing
// Stat — up to 5 RTTs). The reply carries the final attrs, so no trailing
// Stat is issued.
//
// Bit mapping: MODE/UID/GID/SIZE/ATIME/MTIME pass through 1:1 via go-fuse's
// Get* helpers. ATIME_NOW/MTIME_NOW are resolved HERE: the server does not
// interpret the _NOW bits, and GetATime()/GetMTime() already fold them into
// time.Now() — the wire carries plain FATTR_ATIME/MTIME with the concrete
// timestamp. A single-half chown forwards just the set bit; the server
// resolves the unset half (no client-side Stat-to-fill). UID/GID are forwarded
// as LOCAL ids; the identity backend layer (composed outermost) maps
// local→server on the request and server→local on the reply, so this adapter
// is namespace-agnostic. The wire SetAttr is path-based, except for a new size
// that came with a file handle (ftruncate): the right to do that comes from the
// handle, not from the file's current mode.
func (n *gMountieNode) Setattr(ctx context.Context, fh fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	errno := goneIsStale
	if fh != nil {
		errno = fserr.ToErrno // ftruncate/fchmod: no path walk to retry
	}
	p, live := n.resolvedPath(ctx)
	var req backend.SetAttrIn
	if sz, ok := in.GetSize(); ok {
		req.Valid |= backend.FATTR_SIZE
		req.Size = sz
	}
	if mode, ok := in.GetMode(); ok {
		req.Valid |= backend.FATTR_MODE
		req.Mode = mode
	}
	// UID/GID are passed through as LOCAL ids with their valid bits set; the
	// identity backend layer (composed outermost) rewrites local→server before
	// the request reaches the wire (see pkg/client/backend/identity), so this adapter
	// no longer touches ids.
	if uid, ok := in.GetUID(); ok {
		req.Valid |= backend.FATTR_UID
		req.Uid = uid
	}
	if gid, ok := in.GetGID(); ok {
		req.Valid |= backend.FATTR_GID
		req.Gid = gid
	}
	if atime, ok := in.GetATime(); ok {
		req.Valid |= backend.FATTR_ATIME
		req.Atime = &atime
	}
	// Truncating sets the mtime by itself. Setting it explicitly as well takes
	// ownership of the file, which a mere writer does not have.
	truncNow := in.Valid&fuse.FATTR_SIZE != 0 && in.Valid&fuse.FATTR_MTIME_NOW != 0
	if mtime, ok := in.GetMTime(); ok && !truncNow {
		req.Valid |= backend.FATTR_MTIME
		req.Mtime = &mtime
	}
	if live && req.Valid&backend.FATTR_SIZE == 0 && n.orphanHandle(fh) != nil {
		// Open here: the kernel does not say whether this came with a
		// descriptor (fchmod), so it must reach the file that is open and not
		// one that has taken the name since.
		if n.otherHandle() != nil {
			live = false
		} else if want := n.fileID(); want.Ino < backend.SyntheticInoBase {
			req.File = want
			a, st := n.backend.SetAttr(ctx, p, req)
			if st == proto.FsError_FS_OK && a != nil {
				n.tell(&out.Attr, a)
				return 0
			}
			live = !nameFails(st) && st != proto.FsError_FS_ESTALE
			if live && st != proto.FsError_FS_OK {
				return errno(st)
			}
			req.File = backend.FileID{}
		}
	}
	if !live {
		// Orphaned (fchmod/futimes/ftruncate on an unlinked open file): apply
		// to the open file itself — never to its last-known path, which is
		// the volume root or an unrelated namesake (#270).
		f := n.otherHandle()
		if f == nil {
			f = n.orphanHandle(fh)
		}
		if f == nil {
			return syscall.ESTALE
		}
		a, st := n.backend.FSetAttr(ctx, f.fh, req)
		if st != proto.FsError_FS_OK {
			return fserr.ToErrno(st)
		}
		if a == nil {
			if a, st = n.backend.FGetAttr(ctx, f.fh); st != proto.FsError_FS_OK {
				return fserr.ToErrno(st)
			}
		}
		n.tell(&out.Attr, a)
		return 0
	}
	if f, ok := fh.(*gMountieFile); ok && req.Valid&backend.FATTR_SIZE != 0 {
		a, st := n.backend.FSetAttr(ctx, f.fh, req)
		if st == proto.FsError_FS_OK && a == nil {
			a, st = n.backend.Stat(ctx, p)
		}
		if st != proto.FsError_FS_OK {
			return fserr.ToErrno(st)
		}
		n.tell(&out.Attr, a)
		return 0
	}
	if want := n.fileID(); req.Valid&backend.FATTR_SIZE != 0 && want.Ino < backend.SyntheticInoBase && n.orphanHandle(nil) != nil {
		// Open here, maybe under another name with writes still to be sent.
		req.File = want
	}
	a, st := n.backend.SetAttr(ctx, p, req)
	if st != proto.FsError_FS_OK {
		return errno(st)
	}
	// The server omits attrs only when its post-apply stat failed. Fall back
	// to Stat rather than handing the kernel a zero fuse.Attr — the kernel
	// would cache the zero (Mode=0, Size=0) for AttrTimeout (same poisoning
	// concern as Create's fallback).
	if a == nil {
		a, st = n.backend.Stat(ctx, p)
		if st != proto.FsError_FS_OK {
			return errno(st)
		}
	}
	n.tell(&out.Attr, a)
	return 0
}

// --- Open ---

// wantDirectIO reports whether a handle for the given path should be opened
// with FOPEN_DIRECT_IO. Direct-IO bypasses the kernel page cache for the
// handle and — the reason it matters here — makes the kernel refuse a shared
// writable mmap with a clean error instead of a SIGBUS. It is returned for
// every file when fuse.direct_io is set, and always for SQLite -shm sidecars
// (see sqliteShmSuffix / issue #111).
func (n *gMountieNode) wantDirectIO(relPath string) bool {
	return n.directIOAlways || strings.HasSuffix(relPath, sqliteShmSuffix)
}

// fmodeExec is the kernel's __FMODE_EXEC bit (0x20). The kernel sets it in a
// file's open flags when opening it for execve. It is NOT a valid
// open(2)/openat2(2) flag: the server opens files with openat2(RESOLVE_BENEATH),
// which strictly rejects unknown flags with EINVAL — surfaced by the kernel as
// "execve: Invalid argument", i.e. NO binary on a gMountie mount can be executed
// (npm postinstalls, any run-installed-binary workflow). Strip it at the FUSE
// boundary so only clean POSIX open flags reach the server.
const fmodeExec uint32 = 0x20

func (n *gMountieNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return nil, 0, syscall.ESTALE // e.g. open("/proc/self/fd/N") of an unlinked file
	}
	flags &^= fmodeExec
	h, st := n.backend.Open(ctx, p, flags)
	if st != proto.FsError_FS_OK {
		return nil, 0, goneIsStale(st)
	}
	other := n.otherFile(h)
	if n.lookUpAgain(ctx, other) {
		_ = n.backend.Release(ctx, h)
		return nil, 0, syscall.ESTALE
	}
	var fuseFlags uint32
	if other || n.wantDirectIO(p) {
		fuseFlags = fuse.FOPEN_DIRECT_IO
	}
	f := &gMountieFile{backend: n.backend, fh: h, other: other}
	n.trackOpen(f)
	if other || n.otherHandle() != nil || n.outdated(backend.OpenedAttr(h)) {
		// The kernel still has the size of the file it looked up, of the one that is
		// open here as well, or of this one before another client changed it, and would cut reads there. Attributes
		// only (off < 0): that takes no lock the open could be holding.
		_ = n.NotifyContent(-1, 0)
	}
	return f, fuseFlags, 0
}

// staleOpen is an open sent back to the kernel, which retries it at once on the
// same thread. Another program's open of the name is not that retry.
type staleOpen struct {
	name string
	pid  uint32
}

// staleRetryWindow is how soon after an ESTALE another open of the same name is
// taken for the kernel's retry: a few round trips on a slow link.
const staleRetryWindow = 5 * time.Second

// otherFile reports whether h, just opened by path, is another file than the one
// the kernel knows as this inode: someone renamed a new file onto the name since
// the lookup. Its data must not mix with the old file's cached pages and size.
func (n *gMountieNode) otherFile(h backend.FileHandle) bool {
	id, want := backend.HandleID(h), n.fileID()
	return retriesStale && id.Ino != 0 && id != want && want.Ino < backend.SyntheticInoBase
}

// lookUpAgain decides what to do about an otherFile: true sends the kernel to
// look the name up again (ESTALE, see goneIsStale), which gives the new file an
// inode of its own. The kernel does that only once per open, so a second time in
// a row (the file is replaced faster than a round trip, or the server's file
// system has no stable inode numbers) would fail the program's open. It is false
// then, and the handle is used as it is.
func (n *gMountieNode) lookUpAgain(ctx context.Context, other bool) bool {
	name, parent := n.Parent()
	if parent == nil {
		return other
	}
	dir, ok := parent.Operations().(*gMountieNode)
	if !ok {
		return other
	}
	key := staleOpen{name: name}
	if c, ok := fuse.FromContext(ctx); ok {
		key.pid = c.Pid
	}
	dir.staleMu.Lock()
	defer dir.staleMu.Unlock()
	at, again := dir.stale[key]
	delete(dir.stale, key)
	if !other || again && time.Since(at) < staleRetryWindow {
		return false
	}
	for k, at := range dir.stale { // never retried
		if time.Since(at) >= staleRetryWindow {
			delete(dir.stale, k)
		}
	}
	if dir.stale == nil {
		dir.stale = make(map[staleOpen]time.Time)
	}
	dir.stale[key] = time.Now()
	return true
}

// byHandle returns the open handle through which a change meant for this inode
// must go, because its name is gone or leads to another file by now. nil: use
// the path p. (The kernel does not say which changes came with a descriptor.)
func (n *gMountieNode) byHandle(ctx context.Context, p string) *gMountieFile {
	if f := n.otherHandle(); f != nil {
		return f
	}
	f, want := n.orphanHandle(nil), n.fileID()
	if f == nil || want.Ino >= backend.SyntheticInoBase {
		return nil
	}
	a, st := n.backend.Stat(ctx, p)
	if nameFails(st) || st == proto.FsError_FS_OK && a.ID() != want {
		return f
	}
	return nil
}

// ownHandle returns a handle that is open on the file this inode stands for, or
// nil.
func (n *gMountieNode) ownHandle() *gMountieFile {
	n.openMu.Lock()
	defer n.openMu.Unlock()
	for f := range n.openFiles {
		if !f.other {
			return f
		}
	}
	return nil
}

// otherHandle returns a handle that is open on this inode but on another file
// (see otherFile), or nil. While there is one and no ownHandle, it stands for
// the inode: the kernel's fstat names no handle, and the path leads to a third
// file by now.
func (n *gMountieNode) otherHandle() *gMountieFile {
	n.openMu.Lock()
	defer n.openMu.Unlock()
	for f := range n.openFiles {
		if f.other {
			return f
		}
	}
	return nil
}

// --- Create ---

func (n *gMountieNode) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	parent, ok := n.resolvedPath(ctx)
	if !ok {
		return nil, nil, 0, syscall.ENOENT
	}
	handle, attr, st := n.backend.Create(ctx, parent, name, flags, mode)
	if st != proto.FsError_FS_OK {
		return nil, nil, 0, fserr.ToErrno(st)
	}
	full := childPath(parent, name)
	// When the server populates CreateReply.Attributes the backend maps it
	// to attr directly, saving a round-trip. Fall back to Stat for older
	// servers that omit the field. If Stat fails, surface the error rather
	// than returning a zero EntryOut — the kernel would cache the zero
	// (Mode=0, Size=0) for EntryTimeout and poison subsequent stat ops.
	// The server-side Create already succeeded; the leaked fd is bounded
	// and cleaned up by Release-on-close.
	if attr == nil {
		a, sst := n.backend.Stat(ctx, full)
		if sst != proto.FsError_FS_OK {
			return nil, nil, 0, fserr.ToErrno(sst)
		}
		attr = a
	}
	setAttrFromBackend(&out.Attr, attr)
	var fuseFlags uint32
	if n.wantDirectIO(full) {
		fuseFlags = fuse.FOPEN_DIRECT_IO
	}
	child := n.newChild(ctx, attr)
	f := &gMountieFile{backend: n.backend, fh: handle}
	if cn, ok := child.Operations().(*gMountieNode); ok {
		cn.trackOpen(f)
	}
	return child, f, fuseFlags, 0
}

// --- Mkdir ---

func (n *gMountieNode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return nil, syscall.ENOENT
	}
	full := childPath(p, name)
	a, st := n.backend.Mkdir(ctx, full, mode)
	if st != proto.FsError_FS_OK {
		return nil, fserr.ToErrno(st)
	}
	// The reply carries the new directory's attrs, so no trailing Stat. The
	// server omits them only when its post-create stat failed; fall back to
	// Stat rather than handing the kernel a zero EntryOut — it would cache
	// the zero (Mode=0, Size=0) for EntryTimeout and poison subsequent stat
	// ops (same rationale as the Create/Setattr fallbacks).
	if a == nil {
		var sst proto.FsError
		a, sst = n.backend.Stat(ctx, full)
		if sst != proto.FsError_FS_OK {
			return nil, fserr.ToErrno(sst)
		}
	}
	setAttrFromBackend(&out.Attr, a)
	return n.newChild(ctx, a), 0
}

// --- Symlink / Readlink ---

// Symlink creates a new symbolic link `name` whose target is `target` (an
// arbitrary string — confinement enforces on resolve, not on creation).
// Returns the new inode so the kernel can populate its dentry.
func (n *gMountieNode) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return nil, syscall.ENOENT
	}
	full := childPath(p, name)
	a, st := n.backend.Symlink(ctx, target, full)
	if st != proto.FsError_FS_OK {
		return nil, fserr.ToErrno(st)
	}
	// The reply carries the new link's attrs (S_IFLNK — the link itself, not
	// the target), so no trailing Stat. The server omits them only when its
	// post-create stat failed; fall back to Stat rather than handing the
	// kernel a zero EntryOut (kernel-cache poisoning, same as Mkdir/Create).
	if a == nil {
		var sst proto.FsError
		a, sst = n.backend.Stat(ctx, full)
		if sst != proto.FsError_FS_OK {
			return nil, fserr.ToErrno(sst)
		}
	}
	setAttrFromBackend(&out.Attr, a)
	return n.newChild(ctx, a), 0
}

// Link creates `name` here as a hard link to target. The kernel's dentry for
// the new name points at target's inode: one file, two names.
func (n *gMountieNode) Link(ctx context.Context, target fs.InodeEmbedder, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	t, ok := target.(*gMountieNode)
	if !ok {
		return nil, syscall.EXDEV
	}
	from, ok := t.resolvedPath(ctx)
	if !ok {
		return nil, syscall.ENOENT
	}
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return nil, syscall.ENOENT
	}
	full := childPath(p, name)
	a, st := n.backend.Link(ctx, from, full)
	if st != proto.FsError_FS_OK {
		return nil, fserr.ToErrno(st)
	}
	if a == nil { // the server's trailing stat failed: ask, never hand the kernel zero attrs
		var sst proto.FsError
		a, sst = n.backend.Stat(ctx, full)
		if sst != proto.FsError_FS_OK {
			return nil, fserr.ToErrno(sst)
		}
	}
	setAttrFromBackend(&out.Attr, a)
	return t.EmbeddedInode(), 0
}

// Readlink returns the link's target string. The kernel calls this during
// pathwalk when it encounters S_IFLNK; without it FUSE returns EOPNOTSUPP
// and every symlink under the mount is unfollowable.
func (n *gMountieNode) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return nil, syscall.ESTALE
	}
	target, st := n.backend.Readlink(ctx, p)
	if st != proto.FsError_FS_OK {
		return nil, goneIsStale(st)
	}
	return []byte(target), 0
}

// --- Rmdir / Unlink ---

func (n *gMountieNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return syscall.ENOENT
	}
	return fserr.ToErrno(n.backend.Rmdir(ctx, childPath(p, name)))
}

func (n *gMountieNode) Unlink(ctx context.Context, name string) syscall.Errno {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return syscall.ENOENT
	}
	return fserr.ToErrno(n.backend.Unlink(ctx, childPath(p, name)))
}

// --- Rename ---

// Rename resolves the destination parent's path from the live inode tree. It
// must be our own node type — Rename is always within the same mount, so the
// type assert holds in practice; an EINVAL guard documents the invariant for
// the reader.
func (n *gMountieNode) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	np, ok := newParent.(*gMountieNode)
	if !ok {
		return fuse.EINVAL
	}
	op, ok1 := n.resolvedPath(ctx)
	npp, ok2 := np.resolvedPath(ctx)
	if !ok1 || !ok2 {
		return syscall.ENOENT
	}
	oldP := childPath(op, name)
	newP := childPath(npp, newName)
	// renameat2 flags are forwarded, never dropped: RENAME_EXCHANGE used to
	// run as a plain, overwriting rename and lose the target's data (#262).
	return fserr.ToErrno(n.backend.Rename(ctx, oldP, newP, flags))
}

// --- CopyFileRange ---

// CopyFileRange forwards the kernel's copy request to the server so the
// bytes never transit the client. Both handles are ours by construction
// (same bridge ⇒ same mount); a failed assert is EBADF, not EXDEV. The
// reply is capped at the 32-bit width of the FUSE_COPY_FILE_RANGE reply
// (the kernel caps the request below 4 GiB anyway).
func (n *gMountieNode) CopyFileRange(ctx context.Context, fhIn fs.FileHandle, offIn uint64, _ *fs.Inode, fhOut fs.FileHandle, offOut uint64, length uint64, flags uint64) (uint32, syscall.Errno) {
	src, ok := fhIn.(*gMountieFile)
	if !ok {
		return 0, syscall.EBADF
	}
	dst, ok := fhOut.(*gMountieFile)
	if !ok {
		return 0, syscall.EBADF
	}
	copied, st := n.backend.CopyFileRange(ctx, src.fh, offIn, dst.fh, offOut, length, flags)
	if st != proto.FsError_FS_OK {
		return 0, fserr.ToErrno(st)
	}
	if copied > math.MaxUint32 {
		copied = math.MaxUint32
	}
	return uint32(copied), 0
}

// --- Statfs ---

func (n *gMountieNode) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	p, _ := n.resolvedPath(ctx) // an orphan reports its volume's statfs: "" is the volume root
	s, st := n.backend.StatFs(ctx, p)
	if st != proto.FsError_FS_OK {
		return fserr.ToErrno(st)
	}
	out.Blocks = s.Blocks
	out.Bfree = s.Bfree
	out.Bavail = s.Bavail
	out.Files = s.Files
	out.Ffree = s.Ffree
	out.Bsize = s.Bsize
	out.NameLen = s.Namelen
	out.Frsize = s.Frsize
	return 0
}

// --- Access ---

func (n *gMountieNode) Access(ctx context.Context, mask uint32) syscall.Errno {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return syscall.ESTALE
	}
	return goneIsStale(n.backend.Access(ctx, p, mask))
}

// --- Getxattr ---

func (n *gMountieNode) Getxattr(ctx context.Context, attr string, dest []byte) (uint32, syscall.Errno) {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return 0, syscall.ESTALE // no handle-based xattr ops: never resolve an orphan's stale path
	}
	data, st := n.backend.GetXAttr(ctx, p, xattrNameToBackend(attr))
	if st != proto.FsError_FS_OK {
		return 0, goneIsStale(st)
	}
	if len(data) > len(dest) {
		return uint32(len(data)), fuse.ERANGE
	}
	return uint32(copy(dest, data)), 0
}

// --- Setxattr / Removexattr / Listxattr ---

func (n *gMountieNode) Setxattr(ctx context.Context, attr string, data []byte, flags uint32) syscall.Errno {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return syscall.ESTALE // see Getxattr; fsetxattr on an unlinked file must not hit the root (#270)
	}
	if n.byHandle(ctx, p) != nil {
		return syscall.ESTALE // the name leads to another file
	}
	return fserr.ToErrno(n.backend.SetXAttr(ctx, p, xattrNameToBackend(attr), data, flags))
}

func (n *gMountieNode) Removexattr(ctx context.Context, attr string) syscall.Errno {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return syscall.ESTALE
	}
	if n.byHandle(ctx, p) != nil {
		return syscall.ESTALE // see Setxattr
	}
	return fserr.ToErrno(n.backend.RemoveXAttr(ctx, p, xattrNameToBackend(attr)))
}

// Listxattr marshals names into the kernel's NUL-joined buffer format.
// go-fuse contract: if dest is too small, return ERANGE AND the needed
// size so the caller can re-issue with a bigger buffer.
func (n *gMountieNode) Listxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) {
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return 0, syscall.ESTALE
	}
	backendNames, st := n.backend.ListXAttr(ctx, p)
	if st != proto.FsError_FS_OK {
		return 0, goneIsStale(st)
	}
	// Present backend names to the kernel under their original namespace
	// (user.com.apple.* -> com.apple.*); a no-op off the macFUSE path. Build a
	// fresh slice rather than mutating in place: the backend (cache layer) may
	// retain the returned slice, and rewriting it would poison the cache.
	names := make([]string, len(backendNames))
	for i, name := range backendNames {
		names[i] = xattrNameFromBackend(name)
	}
	sz := 0
	for _, name := range names {
		sz += len(name) + 1
	}
	if sz > len(dest) {
		return uint32(sz), syscall.ERANGE
	}
	off := 0
	for _, name := range names {
		off += copy(dest[off:], name)
		dest[off] = 0
		off++
	}
	return uint32(sz), 0
}

// --- File handle ops ---

func (f *gMountieFile) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	n, st := f.backend.Read(ctx, f.fh, off, dest)
	if st != proto.FsError_FS_OK {
		return nil, fserr.ToErrno(st)
	}
	return fuse.ReadResultData(dest[:n]), 0
}

func (f *gMountieFile) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	n, st := f.backend.Write(ctx, f.fh, off, data)
	if st != proto.FsError_FS_OK {
		return 0, fserr.ToErrno(st)
	}
	return n, 0
}

func (f *gMountieFile) Flush(ctx context.Context) syscall.Errno {
	return fserr.ToErrno(f.backend.Flush(ctx, f.fh))
}

// fuseFsyncFdatasync is FUSE_FSYNC_FDATASYNC in FsyncIn.FsyncFlags.
const fuseFsyncFdatasync = 1

// Fsync handles fsync(2) on a directory: go-fuse calls the node when the
// open handle does not sync itself, which is the case for directory streams
// (files sync through gMountieFile.Fsync). Without it the kernel got ENOTSUP,
// so fsync(dir) failed outright, e.g. Postgres' fsync after a rename. The
// path is made durable on the server via FsyncPath.
func (n *gMountieNode) Fsync(ctx context.Context, f fs.FileHandle, flags uint32) syscall.Errno {
	if file, ok := f.(*gMountieFile); ok {
		return file.Fsync(ctx, flags)
	}
	p, ok := n.resolvedPath(ctx)
	if !ok {
		return syscall.ESTALE
	}
	return fserr.ToErrno(n.backend.FsyncPath(ctx, p, flags&fuseFsyncFdatasync != 0))
}

func (f *gMountieFile) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	return fserr.ToErrno(f.backend.Fsync(ctx, f.fh, int64(flags)))
}

func (f *gMountieFile) Release(ctx context.Context) syscall.Errno {
	if f.node != nil {
		f.node.untrackOpen(f)
	}
	return fserr.ToErrno(f.backend.Release(ctx, f.fh))
}

func (f *gMountieFile) Allocate(ctx context.Context, off, size uint64, mode uint32) syscall.Errno {
	return fserr.ToErrno(f.backend.Allocate(ctx, f.fh, off, size, mode))
}

func (f *gMountieFile) Getlk(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32, out *fuse.FileLock) syscall.Errno {
	in := backend.FileLock{Start: lk.Start, End: lk.End, Typ: lk.Typ, Pid: lk.Pid}
	var res backend.FileLock
	st := f.backend.GetLk(ctx, f.fh, owner, &in, flags, &res)
	*out = fuse.FileLock{Start: res.Start, End: res.End, Typ: res.Typ, Pid: res.Pid}
	return fserr.ToErrno(st)
}

func (f *gMountieFile) Setlk(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno {
	in := backend.FileLock{Start: lk.Start, End: lk.End, Typ: lk.Typ, Pid: lk.Pid}
	return f.locked(lk, f.backend.SetLk(ctx, f.fh, owner, &in, flags))
}

func (f *gMountieFile) Setlkw(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno {
	in := backend.FileLock{Start: lk.Start, End: lk.End, Typ: lk.Typ, Pid: lk.Pid}
	return f.locked(lk, f.backend.SetLkw(ctx, f.fh, owner, &in, flags))
}

// locked drops the kernel's cached pages of a file that was just locked, so the
// holder reads what the previous holder wrote.
func (f *gMountieFile) locked(lk *fuse.FileLock, st proto.FsError) syscall.Errno {
	if st == proto.FsError_FS_OK && lk.Typ != syscall.F_UNLCK && f.node != nil {
		_ = f.node.NotifyContent(0, 0) // fails when nothing is cached
	}
	return fserr.ToErrno(st)
}

func (f *gMountieFile) Lseek(ctx context.Context, off uint64, whence uint32) (uint64, syscall.Errno) {
	o, st := f.backend.Lseek(ctx, f.fh, off, whence)
	if st != proto.FsError_FS_OK {
		return 0, fserr.ToErrno(st)
	}
	return o, 0
}
