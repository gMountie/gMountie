// Package io contains the server-side filesystem layer. The confined loopback
// FS lives here: every wire path is resolved beneath the volume root via
// openat2.
package io

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/hanwen/go-fuse/v3/fuse"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"
)

// resolveHow is the openat2 resolve mask we apply to every wire path. We
// forbid every escape mechanism (mount-namespace, symlink, magic links,
// crossing devices) so a malicious or buggy path can never reach a file
// outside the volume root.
const resolveHow = unix.RESOLVE_BENEATH |
	unix.RESOLVE_NO_MAGICLINKS |
	unix.RESOLVE_NO_XDEV

// resolveBeneath translates a wire path `name` (relative to the volume root
// fd `rootFd`) into a (parentFd, leaf) pair suitable for any `*at` syscall.
// `parentFd` is an O_PATH dirfd the caller must close. `leaf` is the final
// path component, or "." when `name` addresses the root itself.
//
// All escape attempts (".." past root, absolute symlinks, magic links,
// crossing mount points) return unix.EXDEV or unix.ELOOP — never a real fd.
func resolveBeneath(rootFd int, name string) (parentFd int, leaf string, err error) {
	// gMountie's wire convention treats paths as relative to the volume root,
	// and the client may send them with or without a leading slash (the wire
	// RPCs send "/foo/bar", other callers "foo/bar"). Strip
	// the slash up front so both forms address the same in-tree file.
	name = strings.TrimPrefix(name, "/")

	// Reject genuine parent-traversal forms before path.Clean swallows them.
	// Without this guard, "../../etc/passwd" cleans to "etc/passwd" — a valid
	// in-tree path the kernel would happily resolve, defeating the boundary.
	// Match ONLY real traversal (a ".." path COMPONENT): bare "..", a leading
	// "../", or an embedded "/../". A HasPrefix(name, "..") over-rejects legal
	// names like "..bashrc"; RESOLVE_BENEATH (resolveHow) is the actual
	// boundary, so this guard only needs to catch the forms path.Clean would
	// collapse into an escape (CQ-L1).
	if name == ".." || strings.HasPrefix(name, "../") || strings.Contains(name, "/../") {
		return -1, "", unix.EXDEV
	}

	clean := path.Clean("/" + name) // anchor at "/" so Clean can't yield ".."
	clean = strings.TrimPrefix(clean, "/")
	if clean == "" || clean == "." {
		fd, err := dupCloexec(rootFd)
		return fd, ".", err
	}
	dir, leaf := path.Split(clean)
	dir = strings.TrimSuffix(dir, "/")
	if dir == "" {
		fd, err := dupCloexec(rootFd)
		return fd, leaf, err
	}
	how := &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: resolveHow,
	}
	parentFd, err = unix.Openat2(rootFd, dir, how)
	return parentFd, leaf, err
}

// dupCloexec duplicates rootFd with CLOEXEC so the caller closing it doesn't
// affect the FS's long-lived root handle.
func dupCloexec(rootFd int) (int, error) {
	return unix.FcntlInt(uintptr(rootFd), unix.F_DUPFD_CLOEXEC, 0)
}

// ConfinedLoopbackFileSystem is a vfs.FileSystem that translates every op
// to fd-relative *at syscalls anchored at a single openat2-resolved volume
// root dirfd. It composes safely under identityBoundFS.
// ConfinementMetrics is the io layer's hook for reporting RESOLVE_BENEATH
// confinement-boundary rejections (path-escape attempts). *metrics.Metrics
// satisfies it; the io package keeps its own narrow interface so it stays
// decoupled from the metrics package.
type ConfinementMetrics interface {
	ConfinementDenialInc(volume, op string)
}

type noopConfinementMetrics struct{}

func (noopConfinementMetrics) ConfinementDenialInc(string, string) {}

type ConfinedLoopbackFileSystem struct {
	rootFd   int
	rootPath string // kept for log + StatFs
	// volume + metrics let a confinement-boundary denial be observed (which
	// volume is seeing escape attempts). metrics is never nil (noop default).
	volume  string
	metrics ConfinementMetrics
	// warnLast throttles the escape-attempt Warn (unix-nanos of last log) so a
	// client spraying ../ paths can't drive an unbounded log faucet.
	warnLast atomic.Int64
}

// ConfinedOption configures a ConfinedLoopbackFileSystem at construction.
var _ vfs.FileSystem = (*ConfinedLoopbackFileSystem)(nil)

type ConfinedOption func(*ConfinedLoopbackFileSystem)

// WithConfinementMetrics binds the volume name and a denial metrics sink so
// confinement-boundary rejections are counted and (throttled-)logged. A nil
// sink is tolerated.
func WithConfinementMetrics(volume string, m ConfinementMetrics) ConfinedOption {
	return func(c *ConfinedLoopbackFileSystem) {
		c.volume = volume
		if m != nil {
			c.metrics = m
		}
	}
}

// NewConfinedLoopbackFileSystem opens path as the volume root. It must be a
// directory; ENOTDIR/ENOENT bubble up to the caller.
func NewConfinedLoopbackFileSystem(rootPath string, opts ...ConfinedOption) (*ConfinedLoopbackFileSystem, error) {
	fd, err := unix.Open(rootPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open volume root %q: %w", rootPath, err)
	}
	c := &ConfinedLoopbackFileSystem{
		rootFd:   fd,
		rootPath: rootPath,
		metrics:  noopConfinementMetrics{},
	}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

// RootChecker is implemented by volume filesystems that pin their root.
type RootChecker interface {
	CheckRoot() error
}

// CheckRoot reports whether the pinned root fd still IS the directory at the
// configured path (#269). The root is opened once and every op resolves
// beneath that fd — which keeps a root swapped for a symlink from being
// followed, but also means a root deleted and recreated (a restore, a
// remounted backing volume) leaves the volume serving the deleted directory:
// every op fails until a restart. Readiness surfaces it.
func (c *ConfinedLoopbackFileSystem) CheckRoot() error {
	var pinned, now unix.Stat_t
	if err := unix.Fstat(c.rootFd, &pinned); err != nil {
		return fmt.Errorf("volume %q: stat pinned root: %w", c.rootPath, err)
	}
	if pinned.Nlink == 0 {
		return fmt.Errorf("volume %q: the served root directory was deleted; restart to serve the path again", c.rootPath)
	}
	if err := unix.Stat(c.rootPath, &now); err != nil {
		return fmt.Errorf("volume %q: %w", c.rootPath, err)
	}
	if pinned.Dev != now.Dev || pinned.Ino != now.Ino {
		return fmt.Errorf("volume %q: the path now names a different directory than the one being served (replaced after startup); restart to serve it", c.rootPath)
	}
	return nil
}

// confinementWarnInterval bounds the escape-attempt Warn rate.
const confinementWarnInterval = 10 * time.Second

// confinedResolve wraps resolveBeneath and records a confinement denial when the
// RESOLVE_BENEATH boundary rejects a wire path (EXDEV/ELOOP) — a path-escape
// attempt that would otherwise collapse to a silent EACCES. It MUST be the only
// resolveBeneath entry point used by the FS methods so every escape is observed;
// the raw errno-to-status mapping (errnoToStatus) is deliberately NOT a
// recording point because EXDEV/ELOOP from an actual syscall (e.g. a real
// cross-device rename) is not a confinement escape.
func (c *ConfinedLoopbackFileSystem) confinedResolve(name string) (int, string, error) {
	parentFd, leaf, err := resolveBeneath(c.rootFd, name)
	if err != nil {
		var errno syscall.Errno
		if errors.As(err, &errno) && (errno == unix.EXDEV || errno == unix.ELOOP) {
			c.recordConfinementDenial(name)
		}
	}
	return parentFd, leaf, err
}

// recordConfinementDenial always bumps the per-volume confinement-denial counter
// and emits a THROTTLED Warn carrying the offending path. The path is logged,
// never used as a metric label (unbounded cardinality).
func (c *ConfinedLoopbackFileSystem) recordConfinementDenial(name string) {
	c.metrics.ConfinementDenialInc(c.volume, "path_resolve")
	now := time.Now().UnixNano()
	prev := c.warnLast.Load()
	if now-prev < int64(confinementWarnInterval) && prev != 0 {
		return
	}
	if !c.warnLast.CompareAndSwap(prev, now) {
		return
	}
	log.Log.Warn("confinement boundary denial: wire path tried to escape the volume root",
		zap.String("volume", c.volume),
		zap.String("path", name))
}

// errnoToStatus maps an error to the errno the client gets. EXDEV/ELOOP from
// resolveBeneath map to fuse.EACCES per spec §3.10 (the client sees a
// permission denial, not a system-internal cross-device hint).
func errnoToStatus(err error) syscall.Errno {
	if err == nil {
		return fuse.OK
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case unix.EXDEV, unix.ELOOP:
			return fuse.EACCES
		}
		return errno
	}
	return fuse.EIO
}

func (c *ConfinedLoopbackFileSystem) GetAttr(ctx context.Context, name string, _ *fuse.Caller) (*fuse.Attr, syscall.Errno) {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	var st unix.Stat_t
	if err := unix.Fstatat(parentFd, leaf, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, errnoToStatus(err)
	}
	a := &fuse.Attr{}
	a.FromStat((*syscall.Stat_t)(unsafe.Pointer(&st)))
	return a, fuse.OK
}

func (c *ConfinedLoopbackFileSystem) StatFs(ctx context.Context, name string) *fuse.StatfsOut {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return nil
	}
	defer func() { _ = unix.Close(parentFd) }()
	fd, err := unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
	if err != nil {
		return nil
	}
	defer func() { _ = unix.Close(fd) }()
	var sf unix.Statfs_t
	if err := unix.Fstatfs(fd, &sf); err != nil {
		return nil
	}
	out := &fuse.StatfsOut{}
	out.FromStatfsT((*syscall.Statfs_t)(unsafe.Pointer(&sf)))
	return out
}

func (c *ConfinedLoopbackFileSystem) Readlink(ctx context.Context, name string, _ *fuse.Caller) (string, syscall.Errno) {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return "", errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	buf := make([]byte, 4096)
	n, err := unix.Readlinkat(parentFd, leaf, buf)
	if err != nil {
		return "", errnoToStatus(err)
	}
	return string(buf[:n]), fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Access(ctx context.Context, name string, mode uint32, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	// Faccessat with flags=0 follows symlinks the normal way — which would
	// happily resolve a symlink whose target lives OUTSIDE the volume root,
	// since the leaf op is not openat2-guarded. Resolve the (followed) target
	// through openat2 RESOLVE_BENEATH first; that rejects any cross-root
	// resolve as EXDEV/ELOOP before we ever check access on a real path.
	leafFd, err := unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(leafFd) }()
	if err := unix.Faccessat(unix.AT_FDCWD, procFdPath(leafFd), mode, 0); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

// procFdPath returns the /proc/self/fd/N path for an O_PATH fd. Used by ops
// whose syscall has no fd-only variant (faccessat, fchmodat, *xattr) so the
// kernel operates on the fd's referent without re-walking the path.
func procFdPath(fd int) string {
	return fmt.Sprintf("/proc/self/fd/%d", fd)
}

func (c *ConfinedLoopbackFileSystem) Chmod(ctx context.Context, name string, mode uint32, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	// Same symlink-escape concern as Access: Fchmodat with flags=0 follows
	// links unguarded. Resolve via openat2 RESOLVE_BENEATH first so any
	// cross-root target trips EXDEV before chmod touches the inode.
	leafFd, err := unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(leafFd) }()
	if err := unix.Fchmodat(unix.AT_FDCWD, procFdPath(leafFd), mode, 0); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Chown(ctx context.Context, name string, uid, gid uint32, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	if err := unix.Fchownat(parentFd, leaf, int(uid), int(gid), unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

// toTimespec maps a nil *time.Time to UTIME_OMIT (the FUSE convention for
// "don't touch this stamp") and a non-nil time to a normal sec/nsec pair.
func toTimespec(t *time.Time) unix.Timespec {
	if t == nil {
		return unix.Timespec{Sec: 0, Nsec: unix.UTIME_OMIT}
	}
	return unix.Timespec{Sec: t.Unix(), Nsec: int64(t.Nanosecond())}
}

func (c *ConfinedLoopbackFileSystem) Utimens(ctx context.Context, name string, atime, mtime *time.Time, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	ts := [2]unix.Timespec{toTimespec(atime), toTimespec(mtime)}
	if err := unix.UtimesNanoAt(parentFd, leaf, ts[:], unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Truncate(ctx context.Context, name string, size uint64, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	fd, err := unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   unix.O_WRONLY | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(fd) }()
	if err := unix.Ftruncate(fd, int64(size)); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Mkdir(ctx context.Context, name string, mode uint32, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	if err := unix.Mkdirat(parentFd, leaf, mode); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Mknod(ctx context.Context, name string, mode, dev uint32, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	if err := unix.Mknodat(parentFd, leaf, mode, int(dev)); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Rmdir(ctx context.Context, name string, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	if err := unix.Unlinkat(parentFd, leaf, unix.AT_REMOVEDIR); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Unlink(ctx context.Context, name string, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	if err := unix.Unlinkat(parentFd, leaf, 0); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Rename(ctx context.Context, oldName, newName string, _ *fuse.Caller) syscall.Errno {
	oldParent, oldLeaf, err := c.confinedResolve(oldName)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(oldParent) }()
	newParent, newLeaf, err := c.confinedResolve(newName)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(newParent) }()
	if err := unix.Renameat(oldParent, oldLeaf, newParent, newLeaf); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

// RenameFlags is Rename with renameat2(2) flags: RENAME_NOREPLACE (atomic
// "fail if the target exists") and RENAME_EXCHANGE (atomically swap the two
// names). Same confinement as Rename: both parents resolve beneath the root.
func (c *ConfinedLoopbackFileSystem) RenameFlags(ctx context.Context, oldName, newName string, flags uint32, _ *fuse.Caller) syscall.Errno {
	oldParent, oldLeaf, err := c.confinedResolve(oldName)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(oldParent) }()
	newParent, newLeaf, err := c.confinedResolve(newName)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(newParent) }()
	if err := unix.Renameat2(oldParent, oldLeaf, newParent, newLeaf, uint(flags)); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

// Symlink creates a symlink at linkName pointing at value. The value string is
// stored verbatim — confinement enforcement happens at resolve time (any
// traversal through the link goes through resolveBeneath, which has
// RESOLVE_NO_MAGICLINKS + RESOLVE_BENEATH set). We do not validate the value
// here; an absolute or escaping value is just an inert string until something
// tries to follow it.
func (c *ConfinedLoopbackFileSystem) Symlink(ctx context.Context, value, linkName string, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(linkName)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	if err := unix.Symlinkat(value, parentFd, leaf); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) Link(ctx context.Context, oldName, newName string, _ *fuse.Caller) syscall.Errno {
	oldParent, oldLeaf, err := c.confinedResolve(oldName)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(oldParent) }()
	newParent, newLeaf, err := c.confinedResolve(newName)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(newParent) }()
	// flags=0: don't follow the source if it's a symlink (preserve loopback behavior).
	if err := unix.Linkat(oldParent, oldLeaf, newParent, newLeaf, 0); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

// Open opens an existing file for reading or writing. The fd is opened via
// openat2 with RESOLVE_BENEATH so the returned vfs.File is confined to the
// volume root.
//
// O_APPEND is KEPT (#265): the client kernel computes an append's offset from
// its cached file size, which another client — or a process on the server —
// may have outgrown, so trusting it made concurrent appenders overwrite each
// other. On an O_APPEND fd, pwrite(2) on Linux appends at the real end of file
// whatever offset it is given, so every append lands after existing data.
// (With the client's writeback cache on, the kernel handles O_APPEND itself
// and never forwards it, so dirty-page writeback offsets are unaffected.)
func (c *ConfinedLoopbackFileSystem) Open(ctx context.Context, name string, flags uint32, _ *fuse.Caller) (vfs.File, syscall.Errno) {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	fd, err := unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   uint64(flags) | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
	if err != nil {
		return nil, errnoToStatus(err)
	}
	// os.NewFile takes ownership of fd; the embedded LoopbackFile closes it
	// via Release. RawFdFile keeps the raw fd reachable for copy/lseek.
	return NewRawFdFile(os.NewFile(uintptr(fd), leaf)), fuse.OK
}

// Create creates (or opens with O_CREAT) a file confined to the volume root.
// O_APPEND is kept, as in Open.
func (c *ConfinedLoopbackFileSystem) Create(ctx context.Context, name string, flags, mode uint32, _ *fuse.Caller) (vfs.File, syscall.Errno) {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	// openat2 strictly rejects file-type bits (S_IFMT) in how->mode — only the
	// 12 permission/sticky/setuid/setgid bits are allowed. FUSE forwards the
	// caller's full mode (often S_IFREG | 0o644 from libc), so we mask down
	// before handing it to the kernel.
	fd, err := unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   uint64(flags) | unix.O_CREAT | unix.O_CLOEXEC,
		Mode:    uint64(mode) & 0o7777,
		Resolve: resolveHow,
	})
	if err != nil {
		return nil, errnoToStatus(err)
	}
	return NewRawFdFile(os.NewFile(uintptr(fd), leaf)), fuse.OK
}

// openConfinedDir opens `name` as a confined directory via openat2 and reads
// all its entries. It returns the still-open *os.File together with the
// entries so callers that need the fd alive (ReadDirPlus, for per-entry
// Fstatat) can do so. Callers that only need the entry list (OpenDir) close
// the file immediately after the call returns. Status is fuse.OK on success;
// the file and entries are nil on any error.
// PathSyncer makes a path durable: it opens the file or directory at name and
// fsyncs it (fdatasync with datasync). Implemented by
// ConfinedLoopbackFileSystem and forwarded by the identity-bound wrapper.
type PathSyncer interface {
	FsyncPath(ctx context.Context, name string, datasync bool, context *fuse.Caller) syscall.Errno
}

// FsyncPath implements PathSyncer. The path is opened read-only, which is
// enough to fsync a file or a directory on Linux; a file the caller can only
// write (mode 0200) is opened write-only instead.
func (c *ConfinedLoopbackFileSystem) FsyncPath(ctx context.Context, name string, datasync bool, _ *fuse.Caller) syscall.Errno {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	open := func(flags int) (int, error) {
		return unix.Openat2(parentFd, leaf, &unix.OpenHow{
			Flags:   uint64(flags | unix.O_CLOEXEC),
			Resolve: resolveHow,
		})
	}
	fd, err := open(unix.O_RDONLY)
	if errors.Is(err, unix.EACCES) {
		fd, err = open(unix.O_WRONLY)
	}
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(fd) }()
	if datasync {
		err = unix.Fdatasync(fd)
	} else {
		err = unix.Fsync(fd)
	}
	if err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

// openConfinedDirFile opens name as a confined directory (no listing).
func (c *ConfinedLoopbackFileSystem) openConfinedDirFile(name string) (*os.File, syscall.Errno) {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	fd, err := unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
	if err != nil {
		return nil, errnoToStatus(err)
	}
	// os.NewFile takes ownership of the fd.
	return os.NewFile(uintptr(fd), leaf), fuse.OK
}

func (c *ConfinedLoopbackFileSystem) openConfinedDir(name string) (*os.File, []os.DirEntry, syscall.Errno) {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return nil, nil, errnoToStatus(err)
	}
	defer func() { _ = unix.Close(parentFd) }()
	fd, err := unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
	if err != nil {
		return nil, nil, errnoToStatus(err)
	}
	// os.NewFile takes ownership of the fd.
	f := os.NewFile(uintptr(fd), leaf)
	entries, err := f.ReadDir(-1)
	if err != nil {
		_ = f.Close()
		return nil, nil, errnoToStatus(err)
	}
	return f, entries, fuse.OK
}

// OpenDir reads directory entries beneath the volume root. Mode and Ino are
// sourced from the underlying syscall.Stat_t, mirroring the loopback's
// fuse.ToStatT conversion exactly.
func (c *ConfinedLoopbackFileSystem) OpenDir(ctx context.Context, name string, _ *fuse.Caller) ([]fuse.DirEntry, syscall.Errno) {
	f, entries, st := c.openConfinedDir(name)
	if st != fuse.OK {
		return nil, st
	}
	defer func() { _ = f.Close() }()
	dirfd := int(f.Fd())
	out := make([]fuse.DirEntry, 0, len(entries))
	for _, e := range entries {
		d := fuse.DirEntry{Name: e.Name()}
		// Stat each entry RELATIVE TO THE OPEN DIRECTORY fd. (DirEntry.Info()
		// lstats "<file name>/<entry>", and the file is named by its leaf
		// only — so it resolved against the server's working directory: a
		// wrong or missing file, never the volume's.) Fall back to the dirent
		// type if the per-entry stat fails (entry removed meanwhile).
		var st unix.Stat_t
		if unix.Fstatat(dirfd, e.Name(), &st, unix.AT_SYMLINK_NOFOLLOW) == nil {
			d.Mode = st.Mode
			d.Ino = st.Ino
		}
		if d.Mode == 0 {
			d.Mode = direntTypeToMode(e.Type())
		}
		out = append(out, d)
	}
	return out, fuse.OK
}

// openLeafForXattr opens an O_PATH handle to `name` confined beneath the
// volume root. Linux xattr syscalls have no *at variants, so we operate
// on the fd via /proc/self/fd/N.
func (c *ConfinedLoopbackFileSystem) openLeafForXattr(name string) (int, error) {
	parentFd, leaf, err := c.confinedResolve(name)
	if err != nil {
		return -1, err
	}
	defer func() { _ = unix.Close(parentFd) }()
	return unix.Openat2(parentFd, leaf, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: resolveHow,
	})
}

func (c *ConfinedLoopbackFileSystem) GetXAttr(ctx context.Context, name, attr string, _ *fuse.Caller) ([]byte, syscall.Errno) {
	fd, err := c.openLeafForXattr(name)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	defer func() { _ = unix.Close(fd) }()
	// First call sizes the buffer; second reads it.
	size, err := unix.Getxattr(procFdPath(fd), attr, nil)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	buf := make([]byte, size)
	n, err := unix.Getxattr(procFdPath(fd), attr, buf)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	return buf[:n], fuse.OK
}

func (c *ConfinedLoopbackFileSystem) SetXAttr(ctx context.Context, name, attr string, data []byte, flags int, _ *fuse.Caller) syscall.Errno {
	fd, err := c.openLeafForXattr(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(fd) }()
	if err := unix.Setxattr(procFdPath(fd), attr, data, flags); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

func (c *ConfinedLoopbackFileSystem) ListXAttr(ctx context.Context, name string, _ *fuse.Caller) ([]string, syscall.Errno) {
	fd, err := c.openLeafForXattr(name)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	defer func() { _ = unix.Close(fd) }()
	size, err := unix.Listxattr(procFdPath(fd), nil)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	buf := make([]byte, size)
	n, err := unix.Listxattr(procFdPath(fd), buf)
	if err != nil {
		return nil, errnoToStatus(err)
	}
	return splitNullTerminated(buf[:n]), fuse.OK
}

func (c *ConfinedLoopbackFileSystem) RemoveXAttr(ctx context.Context, name, attr string, _ *fuse.Caller) syscall.Errno {
	fd, err := c.openLeafForXattr(name)
	if err != nil {
		return errnoToStatus(err)
	}
	defer func() { _ = unix.Close(fd) }()
	if err := unix.Removexattr(procFdPath(fd), attr); err != nil {
		return errnoToStatus(err)
	}
	return fuse.OK
}

// splitNullTerminated splits a Linux listxattr buffer (NUL-terminated names
// concatenated, possibly with a trailing NUL) into a string slice.
func splitNullTerminated(b []byte) []string {
	if len(b) == 0 {
		return nil
	}
	parts := strings.Split(string(b), "\x00")
	// Trim trailing empty from the final NUL terminator, if present.
	if len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	return parts
}

// direntTypeToMode maps an os.DirEntry type to a Linux S_IFMT bit. Used as
// a fallback when per-entry stat fails (e.g. EACCES on a child); the
// readdir d_type alone still tells us the kind.
func direntTypeToMode(t os.FileMode) uint32 {
	switch {
	case t&os.ModeDir != 0:
		return syscall.S_IFDIR
	case t&os.ModeSymlink != 0:
		return syscall.S_IFLNK
	case t&os.ModeDevice != 0:
		if t&os.ModeCharDevice != 0 {
			return syscall.S_IFCHR
		}
		return syscall.S_IFBLK
	case t&os.ModeNamedPipe != 0:
		return syscall.S_IFIFO
	case t&os.ModeSocket != 0:
		return syscall.S_IFSOCK
	default:
		return syscall.S_IFREG
	}
}
