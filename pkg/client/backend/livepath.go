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
	file     FileID // the open file, zero if unknown; set before the path is shared
}

// NewLivePath returns a LivePath at p.
func NewLivePath(p string) *LivePath {
	l := &LivePath{}
	l.p.Store(&p)
	return l
}

// Of notes which file is open. Call it before anyone else sees l.
func (l *LivePath) Of(file FileID) *LivePath {
	l.file = file
	return l
}

// File returns the open file, zero if unknown.
func (l *LivePath) File() FileID { return l.file }

// Get returns the current path. That of a detached LivePath is a guess.
func (l *LivePath) Get() string { return *l.p.Load() }

// Detached reports whether the path can no longer be relied on: the file was
// unlinked or replaced (a rename onto it) while open, so that its path names
// nothing or a DIFFERENT file, or another client moved it. Nothing may be
// recorded under the path then. The handle's own server fd still is the file.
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
// moved. A detached path moves too: it stays a guess, but a better one.
func (l *LivePath) rebase(oldPath, newPath string) bool {
	if oldPath == "" {
		return false // the root never moves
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

// RelocateDetached notes that the detached l's file was found at path.
func (l *LivePath) RelocateDetached(path string) {
	l.detached.Store(true)
	l.p.Store(&path)
}

// Remote applies another client's change to the open files it concerns, and
// returns how many. It never moves a path that is relied on: the news can be
// older than what this client has done to the name since. The handle is
// detached instead, and its path is only the place to look for the file.
func (o *OpenPaths) Remote(c RemoteChange) int {
	if c.Path == "" || c.Kind == RemoteMutated {
		return 0
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for p := range o.set {
		cur := p.Get()
		// Not the file at a changed name: it got there, or left, meanwhile.
		known := c.File != (FileID{}) && p.file != (FileID{})
		same, other := known && p.file == c.File, known && p.file != c.File
		switch {
		case cur == c.Path && !other && c.Kind == RemoteRenamed:
			p.RelocateDetached(c.NewPath)
		case strings.HasPrefix(cur, c.Path+"/") && c.Kind == RemoteRenamed:
			p.RelocateDetached(c.NewPath + cur[len(c.Path):])
		case cur == c.Path && !other, // deleted
			strings.HasPrefix(cur, c.Path+"/"),                   // its directory is
			cur == c.NewPath && c.Kind == RemoteRenamed && !same: // replaced
			p.detached.Store(true)
		default:
			continue
		}
		n++
	}
	return n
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
