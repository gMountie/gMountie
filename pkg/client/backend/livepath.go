package backend

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
)

// LivePath is an open file handle's CURRENT path: set at open, moved when the
// file (or a directory above it) is renamed while the handle is open. Layers
// that key work by path — cache invalidation, recorded WAL ops, an fd reopen
// after a server restart — read it per op instead of the path captured at
// open, which after a rename named a file that no longer exists (or another
// file).
type LivePath struct {
	p        atomic.Pointer[string]
	detached atomic.Bool
}

// NewLivePath returns a LivePath at p.
func NewLivePath(p string) *LivePath {
	l := &LivePath{}
	l.p.Store(&p)
	return l
}

// Get returns the current path.
func (l *LivePath) Get() string { return *l.p.Load() }

// Detached reports whether the handle's file was unlinked or replaced (a
// rename onto it) while open: its path now names nothing, or a DIFFERENT
// file, so nothing may be reopened or recorded by it.
func (l *LivePath) Detached() bool { return l.detached.Load() }

// Detached reports whether the file that fh is open on was unlinked or replaced
// meanwhile (see LivePath.Detached). A handle tells by having a Detached method.
func Detached(fh FileHandle) bool {
	for fh != nil {
		if d, ok := fh.(interface{ Detached() bool }); ok {
			return d.Detached()
		}
		next := fh.Unwrap()
		if next == fh {
			return false
		}
		fh = next
	}
	return false
}

// rebase moves the path to newPath when it is oldPath, or to the same
// relative place under newPath when it is beneath oldPath. Reports whether it
// moved.
func (l *LivePath) rebase(oldPath, newPath string) bool {
	if oldPath == "" || l.Detached() {
		return false // the root never moves; a detached path follows nothing
	}
	cur := l.Get()
	var next string
	switch {
	case cur == oldPath:
		next = newPath
	case strings.HasPrefix(cur, oldPath+"/"):
		next = newPath + cur[len(oldPath):]
	default:
		return false
	}
	l.p.Store(&next)
	return true
}

// OpenPaths tracks the LivePaths of a layer's open handles so a rename can
// move them. The zero value is ready to use.
type OpenPaths struct {
	mu  sync.Mutex
	set map[*LivePath]struct{}
}

// Add registers p (an open handle's path).
func (o *OpenPaths) Add(p *LivePath) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.set == nil {
		o.set = make(map[*LivePath]struct{})
	}
	o.set[p] = struct{}{}
}

// Remove unregisters p (the handle was released).
func (o *OpenPaths) Remove(p *LivePath) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.set, p)
}

// Rename records a successful rename: handles open on the file it replaced
// (exactly newPath) are detached, then every open path at or beneath oldPath
// moves under newPath. Returns how many paths moved.
func (o *OpenPaths) Rename(oldPath, newPath string) int {
	if oldPath == newPath {
		return 0
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for p := range o.set {
		if !p.Detached() && p.Get() == newPath {
			p.detached.Store(true)
		}
	}
	n := 0
	for p := range o.set {
		if p.rebase(oldPath, newPath) {
			n++
		}
	}
	return n
}

// Exchange records a successful RENAME_EXCHANGE of a and b: handles open at
// or beneath a move under b and vice versa. Both sets are collected before
// either moves, so the second move cannot undo the first. Returns how many
// paths moved.
func (o *OpenPaths) Exchange(a, b string) int {
	if a == b {
		return 0
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	under := func(p, root string) bool { return p == root || strings.HasPrefix(p, root+"/") }
	var fromA, fromB []*LivePath
	for p := range o.set {
		if p.Detached() {
			continue
		}
		switch cur := p.Get(); {
		case under(cur, a):
			fromA = append(fromA, p)
		case under(cur, b):
			fromB = append(fromB, p)
		}
	}
	for _, p := range fromA {
		p.rebase(a, b)
	}
	for _, p := range fromB {
		p.rebase(b, a)
	}
	return len(fromA) + len(fromB)
}

// Unlink records a successful unlink of path: handles open on it are
// detached (the name may be re-created for a different file).
func (o *OpenPaths) Unlink(path string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for p := range o.set {
		if !p.Detached() && p.Get() == path {
			p.detached.Store(true)
		}
	}
}

// DeferredNamespaceListener is implemented by layers below the write cache
// whose open handles track LivePaths. The write cache tells them about the
// renames and unlinks it defers — those never reach them as calls — so their
// handles follow the file, or detach from a name that now means another file,
// exactly as for a synchronous op (#279). A layer that implements it forwards
// the call to the layer below.
type DeferredNamespaceListener interface {
	DeferredRename(oldPath, newPath string)
	DeferredUnlink(path string)
}

// NotifyDeferredRename tells b (if it listens) about a deferred rename.
func NotifyDeferredRename(b FileSystemBackend, oldPath, newPath string) {
	if l, ok := b.(DeferredNamespaceListener); ok {
		l.DeferredRename(oldPath, newPath)
	}
}

// NotifyDeferredUnlink tells b (if it listens) about a deferred unlink.
func NotifyDeferredUnlink(b FileSystemBackend, path string) {
	if l, ok := b.(DeferredNamespaceListener); ok {
		l.DeferredUnlink(path)
	}
}

// WriteDrainer is implemented by layers below the write cache. Small writes are
// acknowledged while still in a per-handle buffer in the transport; the write
// cache asks for them to be pushed out before it answers from its overlay,
// which otherwise does not know those bytes yet. A layer that implements it
// forwards the call to the layer below.
type WriteDrainer interface {
	// DrainWrites pushes out the buffered writes of path.
	DrainWrites(ctx context.Context, path string)
	// DrainDirWrites pushes out the buffered writes of the files in dir.
	DrainDirWrites(ctx context.Context, dir string)
}

// DrainWrites asks b (if it buffers writes) to push out path's.
func DrainWrites(ctx context.Context, b FileSystemBackend, path string) {
	if d, ok := b.(WriteDrainer); ok {
		d.DrainWrites(ctx, path)
	}
}

// DrainDirWrites asks b (if it buffers writes) to push out those of dir's files.
func DrainDirWrites(ctx context.Context, b FileSystemBackend, dir string) {
	if d, ok := b.(WriteDrainer); ok {
		d.DrainDirWrites(ctx, dir)
	}
}
