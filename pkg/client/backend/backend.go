// Package backend defines FileSystemBackend, the op-shaped interface the
// go-fuse node adapter (fuse/gofuse) delegates to, and the pieces shared by
// the layers that implement it (identity, observer, wal, cache, delegation,
// and the gRPC leaf in transport; composed in mount/compose.go).
package backend

import (
	"context"
	"time"

	"go.gmountie.dev/gmountie/pkg/proto"
)

// FATTR_* are the SETATTR valid-bitmask bits carried in SetAttrIn.Valid. They
// mirror the kernel/go-fuse fuse.FATTR_* values EXACTLY and MUST stay in sync:
// SetAttrIn.Valid travels over the wire (proto) to the server, which interprets
// these bits, so changing a value would silently break SetAttr semantics. (Pin
// guard: backend_grpc_test.go asserts backend.FATTR_* == fuse.FATTR_*.) Only the
// bits the codebase sets/masks are defined; kernel-only bits (FH, *_NOW,
// LOCKOWNER, ...) are deliberately omitted — the adapter strips them.
const (
	FATTR_MODE  = (1 << 0)
	FATTR_UID   = (1 << 1)
	FATTR_GID   = (1 << 2)
	FATTR_SIZE  = (1 << 3)
	FATTR_ATIME = (1 << 4)
	FATTR_MTIME = (1 << 5)
)

// FileLock is the presentation-agnostic byte-range lock descriptor passed to
// GetLk/SetLk/SetLkw. It mirrors go-fuse's fuse.FileLock field-for-field; the
// gofuse adapter translates between the two at its boundary, and the transport
// copies these fields onto proto.FileLock unchanged, so lock RPCs are
// byte-identical over the wire.
type FileLock struct {
	Start uint64
	End   uint64
	Typ   uint32
	Pid   uint32
}

// Attr is the per-inode attribute snapshot returned by Stat/Lookup. It mirrors
// the wire DATA types in plain structs (Attr/DirEntry/StatFs) so the adapter and
// cache stack don't pass *proto messages around. Note this is only a partial
// decoupling: the interface still uses proto.FsError as its errno/error type
// throughout — the generated wire error enum doubles as the client-side domain
// errno (a full errno-type split is out of scope).
// SyntheticInoBase starts the range of inode numbers a backend layer invents
// for entries that do not exist on the server yet (the WAL overlay's deferred
// creates): top bit set, a range no real filesystem hands out. Once the entry
// is flushed the backend reports the server's real number instead.
const SyntheticInoBase = uint64(1) << 63

type Attr struct {
	Ino       uint64
	Size      uint64
	Blocks    uint64
	Atime     uint64
	Mtime     uint64
	Ctime     uint64
	Atimensec uint32
	Mtimensec uint32
	Ctimensec uint32
	Mode      uint32
	Nlink     uint32
	Uid       uint32
	Gid       uint32
	Rdev      uint32
	Blksize   uint32
	// Version is the server-side version stamp (VersionFromAttr) used for
	// lightweight revalidation via GetAttrIfChanged. Zero when unknown.
	Version uint64
	// Gen tells this file from an earlier one that had the same Ino; 0 if the
	// server's file system cannot say.
	Gen uint32
}

// FileID identifies a file for as long as it exists, also when its inode number
// was another file's before. The zero FileID is "unknown".
type FileID struct {
	Ino uint64
	Gen uint32
}

// ID returns the identity of the file a describes.
func (a *Attr) ID() FileID { return FileID{Ino: a.Ino, Gen: a.Gen} }

// SetAttrIn mirrors the FUSE SETATTR valid-bitmask (FATTR_* MODE/UID/GID/
// SIZE/ATIME/MTIME) so one kernel SETATTR maps to one RPC. Only the value
// fields whose bit is set in Valid are meaningful; the rest are ignored by
// the server. ATIME_NOW/MTIME_NOW never appear here: the node adapter
// resolves "now" to a concrete timestamp before building a SetAttrIn (the
// server does not interpret the _NOW bits).
type SetAttrIn struct {
	Valid uint32
	Mode  uint32
	Uid   uint32
	Gid   uint32
	Size  uint64
	Atime *time.Time
	Mtime *time.Time
	// File, if set, is the file the change is meant for: ESTALE if the path
	// leads to another one by now.
	File FileID
}

// DirEntry mirrors a single directory listing entry.
type DirEntry struct {
	Ino  uint64
	Mode uint32
	Name string
}

// DirEntryPlus pairs a directory entry with its attrs when the backend was
// asked for a plus listing (Attr nil otherwise, or when the per-entry stat
// failed server-side). When WithXattrListings is enabled XattrListed is true
// and XattrNames carries the entry's xattr names (empty slice == no xattrs).
type DirEntryPlus struct {
	DirEntry
	Attr        *Attr
	XattrNames  []string // entry's xattr names when the server listed them
	XattrListed bool     // true == server ran listxattr for this entry
}

// StatFs mirrors the per-volume statfs reply.
type StatFs struct {
	Blocks  uint64
	Bfree   uint64
	Bavail  uint64
	Files   uint64
	Ffree   uint64
	Bsize   uint32
	Namelen uint32
	Frsize  uint32
}

// FileIDHandle is implemented by leaf handles that know which file is open.
type FileIDHandle interface {
	FileID() FileID
}

// HandleID returns the file fh is open on, or the zero FileID if unknown. A path may come to
// name another file while the handle stays open.
func HandleID(fh FileHandle) FileID {
	for fh != nil {
		if h, ok := fh.(FileIDHandle); ok {
			return h.FileID()
		}
		next := fh.Unwrap()
		if next == fh {
			break
		}
		fh = next
	}
	return FileID{}
}

// OpenedAttrHandle is implemented by leaf handles that know the attributes their file had when it
// was opened.
type OpenedAttrHandle interface {
	OpenedAttr() *Attr
}

// OpenedAttr returns the attributes the server read when it opened fh, or nil if unknown. They are
// only news right after Open. Ownership is the server's (not rewritten by the identity layer).
func OpenedAttr(fh FileHandle) *Attr {
	for fh != nil {
		if h, ok := fh.(OpenedAttrHandle); ok {
			return h.OpenedAttr()
		}
		next := fh.Unwrap()
		if next == fh {
			break
		}
		fh = next
	}
	return nil
}

// FileHandle is an opaque per-open-file handle returned by Open/Create and
// passed to Read/Write/Flush/Fsync/Release. Implementations may hold
// session+fd, a readahead state, a write coalescer, and a per-handle ctx.
type FileHandle interface {
	// Path returns the path the handle was opened against. Mainly for
	// logging and the read/write retry diagnostics.
	Path() string
	// Unwrap returns the next FileHandle in a decorator chain, or the
	// receiver itself for a leaf handle. A FileSystemBackend that needs
	// to type-assert to a concrete handle (BackendClient -> *grpcFileHandle)
	// walks the Unwrap chain to reach the leaf — this lets layers
	// wrap handles (the cache does) without confusing the gRPC
	// backend. Leaf handles return themselves; the walk terminates when
	// cur.Unwrap() == cur.
	Unwrap() FileHandle
}

// FileSystemBackend is the client's filesystem operation surface and the
// decorator seam: layers wrap an inner FileSystemBackend.
//
// Behavioral contract (all layers must honor):
//   - Status: every op returns proto.FsError; FS_OK (0) means success. Layers
//     propagate the inner status unchanged unless they deliberately handle it.
//   - Retry ownership: ONLY the transport leaf retries (see retryOp). No other
//     layer re-attempts a failed op; layers above propagate errors upward.
//   - Idempotency: mutating ops carry a request_id at the transport so the
//     server dedups a retried attempt. Layers must not duplicate a mutating op.
//   - Ordering/durability: writes may be buffered and acked optimistically;
//     durability is established on Flush/Fsync/Release. A layer that defers a
//     write must drain at these boundaries (today only the transport does).
//   - Handles: Open/Create return a FileHandle; a layer that wraps handles must
//     implement FileHandle.Unwrap() returning its inner so resolveHandle reaches
//     the transport leaf.
//   - Concurrency: implementations must be safe for concurrent calls — go-fuse
//     dispatches ops concurrently, including multiple ops on one handle.
//   - Invalidation flows UP: the transport owns the Subscribe stream; events
//     propagate outward (transport -> ... -> cache -> node).
//   - Layering: a semantic layer (cache, identity, WAL, delegation — anything
//     that transforms ops) implements every method, writing the unchanged
//     ones as explicit forwards (its forward.go), so a method added here does
//     not compile until each such layer decides what to do with it. Only
//     transparent observers embed PassthroughBackend; for them
//     TestFileSystemBackendMethodSet is the review prompt.
//
// renameat2(2) flags accepted by FileSystemBackend.Rename (Linux values).
const (
	RenameNoReplace uint32 = 1 // fail with EEXIST if newPath exists
	RenameExchange  uint32 = 2 // atomically swap oldPath and newPath (both must exist)
)

type FileSystemBackend interface {
	// Stat returns the attributes of path. Used by Getattr.
	Stat(ctx context.Context, path string) (*Attr, proto.FsError)

	// GetAttrIfChanged is a lightweight revalidation check.
	// Returns (nil, true, OK) when the server's current version matches
	// knownVersion; (newAttr, false, OK) when version changed; (nil, false,
	// ENOENT) when the path is gone. RPC errors return (nil, false, EIO) so
	// callers fall through to a full Stat.
	GetAttrIfChanged(ctx context.Context, path string, knownVersion uint64) (*Attr, bool, proto.FsError)
	// Lookup resolves a child name under parent, returning attrs + inode.
	Lookup(ctx context.Context, parent, name string) (*Attr, proto.FsError)
	// ListDir returns the entries of a directory. A backend configured for
	// plus listings (READDIRPLUS) also carries per-entry attrs so a cache
	// decorator can prime its attr cache from the listing; Attr is nil per
	// entry otherwise, or when the server-side per-entry stat failed.
	ListDir(ctx context.Context, path string) ([]DirEntryPlus, proto.FsError)

	// Access mirrors the access(2) check.
	Access(ctx context.Context, path string, mode uint32) proto.FsError
	// StatFs returns filesystem statistics for the volume containing path.
	StatFs(ctx context.Context, path string) (*StatFs, proto.FsError)
	// GetXAttr returns the extended-attribute bytes for path/attr.
	GetXAttr(ctx context.Context, path, attr string) ([]byte, proto.FsError)
	// SetXAttr stores an extended attribute (flags: XATTR_CREATE/REPLACE).
	SetXAttr(ctx context.Context, path, attr string, data []byte, flags uint32) proto.FsError
	// RemoveXAttr deletes an extended attribute.
	RemoveXAttr(ctx context.Context, path, attr string) proto.FsError
	// ListXAttr returns the extended-attribute names of path.
	ListXAttr(ctx context.Context, path string) ([]string, proto.FsError)

	// Open opens an existing file. flags follow the FUSE open flags.
	Open(ctx context.Context, path string, flags uint32) (FileHandle, proto.FsError)
	// Create creates a new file as a child of parent.
	Create(ctx context.Context, parent, name string, flags, mode uint32) (FileHandle, *Attr, proto.FsError)
	// Read fills dest starting at off and returns the number of bytes read.
	Read(ctx context.Context, fh FileHandle, off int64, dest []byte) (int, proto.FsError)
	// Write writes data at off and returns the number of bytes written.
	Write(ctx context.Context, fh FileHandle, off int64, data []byte) (uint32, proto.FsError)
	// Release closes the open file referenced by fh.
	Release(ctx context.Context, fh FileHandle) proto.FsError
	// Flush is called on each close(2) of a fd that opened the file.
	Flush(ctx context.Context, fh FileHandle) proto.FsError
	// Fsync sync()s the file.
	Fsync(ctx context.Context, fh FileHandle, flags int64) proto.FsError
	// FsyncPath makes the file or directory at path durable on the server's
	// disk: fsync(2) on a directory, and the barrier after a write-cache
	// flush (a flushed op is only in the server's page cache until then).
	FsyncPath(ctx context.Context, path string, datasync bool) proto.FsError
	// Allocate preallocates space at off..off+size for future writes
	// (fallocate(2)).
	Allocate(ctx context.Context, fh FileHandle, off, size uint64, mode uint32) proto.FsError
	// GetLk queries the lock state for a region of the file
	// (fcntl(F_GETLK)).
	GetLk(ctx context.Context, fh FileHandle, owner uint64, lk *FileLock, flags uint32, out *FileLock) proto.FsError
	// SetLk attempts to acquire a lock without blocking
	// (fcntl(F_SETLK)).
	SetLk(ctx context.Context, fh FileHandle, owner uint64, lk *FileLock, flags uint32) proto.FsError
	// SetLkw attempts to acquire a lock, blocking until it can be
	// granted (fcntl(F_SETLKW)).
	SetLkw(ctx context.Context, fh FileHandle, owner uint64, lk *FileLock, flags uint32) proto.FsError
	// CopyFileRange copies length bytes server-side from fhIn@offIn to
	// fhOut@offOut without the data crossing the wire. flags must be 0.
	// Short counts are legal (source EOF); callers reissue.
	CopyFileRange(ctx context.Context, fhIn FileHandle, offIn uint64, fhOut FileHandle, offOut uint64, length, flags uint64) (uint64, proto.FsError)
	// Lseek probes hole geometry (SEEK_DATA/SEEK_HOLE) on an open handle.
	Lseek(ctx context.Context, fh FileHandle, offset uint64, whence uint32) (uint64, proto.FsError)
	// FGetAttr / FSetAttr are fstat and fchmod/fchown/ftruncate/futimens on an
	// open handle. The FUSE layer uses them for an orphaned inode (its name
	// unlinked, or an ancestor directory deleted): such a file has no path,
	// and its last-known path would name the wrong file.
	FGetAttr(ctx context.Context, fh FileHandle) (*Attr, proto.FsError)
	FSetAttr(ctx context.Context, fh FileHandle, in SetAttrIn) (*Attr, proto.FsError)

	// Mkdir creates a directory and returns its attrs from the reply so the
	// caller skips the trailing Stat. A nil Attr with FS_OK means the
	// server omitted the attrs (its post-create stat failed); callers fall
	// back to Stat.
	Mkdir(ctx context.Context, path string, mode uint32) (*Attr, proto.FsError)
	// Rmdir removes an empty directory.
	Rmdir(ctx context.Context, path string) proto.FsError
	// Unlink removes a non-directory.
	Unlink(ctx context.Context, path string) proto.FsError
	// Rename moves a file/directory. flags are renameat2(2) flags
	// (RenameNoReplace, RenameExchange); 0 is a plain rename. Unsupported
	// flags fail with EINVAL — never run as an overwriting rename.
	Rename(ctx context.Context, oldPath, newPath string, flags uint32) proto.FsError
	// Readlink returns the target string of the symbolic link at path.
	Readlink(ctx context.Context, path string) (string, proto.FsError)
	// Symlink creates a new symbolic link at linkPath pointing at target.
	// The target string is stored verbatim — confinement is enforced at
	// resolve time, not at create time. Returns the new link's attrs like
	// Mkdir (nil with FS_OK when the server's trailing stat failed).
	Symlink(ctx context.Context, target, linkPath string) (*Attr, proto.FsError)
	// Link creates newPath as a hard link to the file at oldPath and returns
	// the file's attrs after the link (link count raised; nil with FS_OK when
	// the server's trailing stat failed). Directories can't be linked.
	Link(ctx context.Context, oldPath, newPath string) (*Attr, proto.FsError)
	// SetAttr applies the fields named by in.Valid in one RPC and returns the
	// resulting attrs (no trailing Stat needed). The server applies
	// size→mode→owner→times and stops at the first failure, so a non-OK
	// status may mean earlier fields were already applied. Mutating: retried
	// with a stable request_id. Replaced the removed per-field Truncate/
	// Chmod/Chown/Utimens fan-out for FUSE SETATTR.
	SetAttr(ctx context.Context, path string, in SetAttrIn) (*Attr, proto.FsError)

	// Close releases resources held by the backend. For the gRPC backend
	// this is a no-op (the connection is owned by the caller); for
	// cachedBackend it stops the subscriber goroutine. Mount code must call
	// Close before discarding a backend on Unmount.
	Close() error
}
