package gofuse

import (
	"math"
	"sync"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"
)

// POSIX record locks (fcntl F_SETLK & co.) belong to a lock OWNER, which is the
// process (its files_struct), not the fd (#268). The server takes them as OFD
// locks on the session fd the request arrived on. On its own that gives
// per-fd semantics: a process conflicts with itself through a second fd of the
// same file, and closing one of its fds leaves locks held through another.
//
// lockRouter restores per-owner semantics at the raw FUSE layer, the only place
// that sees the kernel's lock owner on every op (go-fuse's node API drops
// FlushIn.LockOwner):
//
//   - The first lock op of an owner on an inode claims that fd as the owner's
//     CARRIER. Every later GetLk/SetLk/SetLkw of the owner on the inode goes
//     through the carrier, so all of its locks live on one server OFD and
//     never conflict with each other.
//   - close() of ANY fd of the inode sends FLUSH with the closing owner; when
//     that owner holds a carrier there, its locks are dropped (a whole-file
//     unlock through the carrier), as POSIX requires.
//   - Releasing the carrier fd forgets it; its OFD locks go with it.
//
// flock(2) locks (LK_FLOCK) are per open file description, which OFD locks
// already model, so they bypass the router.
//
// Known gap: a parent and a child sharing one open file description after
// fork(2) map onto the same server fd, so they don't conflict with each other.
type lockRouter struct {
	fuse.RawFileSystem

	mu       sync.Mutex
	carriers map[lockKey]uint64 // (inode, owner) -> carrier fh
}

type lockKey struct{ node, owner uint64 }

// WithPOSIXLockOwners wraps a raw filesystem with per-owner POSIX lock routing.
func WithPOSIXLockOwners(raw fuse.RawFileSystem) fuse.RawFileSystem {
	return &lockRouter{RawFileSystem: raw, carriers: map[lockKey]uint64{}}
}

// route returns the input to send for a lock op, rewritten onto the owner's
// carrier. When claim is set and the owner has no carrier on the inode yet,
// this fd becomes it. Claiming before the op (not after it succeeds) keeps two
// concurrent first locks of one owner from landing on different fds; a failed
// claim costs at most one spurious unlock at close.
func (r *lockRouter) route(in *fuse.LkIn, claim bool) *fuse.LkIn {
	if in.LkFlags&fuse.FUSE_LK_FLOCK != 0 {
		return in
	}
	k := lockKey{in.NodeId, in.Owner}
	r.mu.Lock()
	fh, ok := r.carriers[k]
	if !ok && claim {
		r.carriers[k] = in.Fh
	}
	r.mu.Unlock()
	if !ok || fh == in.Fh {
		return in
	}
	routed := *in
	routed.Fh = fh
	return &routed
}

func (r *lockRouter) GetLk(cancel <-chan struct{}, in *fuse.LkIn, out *fuse.LkOut) fuse.Status {
	return r.RawFileSystem.GetLk(cancel, r.route(in, false), out)
}

func (r *lockRouter) SetLk(cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
	return r.RawFileSystem.SetLk(cancel, r.route(in, in.Lk.Typ != syscall.F_UNLCK))
}

func (r *lockRouter) SetLkw(cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
	return r.RawFileSystem.SetLkw(cancel, r.route(in, in.Lk.Typ != syscall.F_UNLCK))
}

// Flush is close(2): it drops the closing owner's locks on the inode, whichever
// of its fds is being closed. The data flush runs first so the locks still
// cover it.
func (r *lockRouter) Flush(cancel <-chan struct{}, in *fuse.FlushIn) fuse.Status {
	st := r.RawFileSystem.Flush(cancel, in)
	k := lockKey{in.NodeId, in.LockOwner}
	r.mu.Lock()
	fh, ok := r.carriers[k]
	delete(r.carriers, k)
	r.mu.Unlock()
	if ok {
		unlock := &fuse.LkIn{
			InHeader: in.InHeader,
			Fh:       fh,
			Owner:    in.LockOwner,
			Lk:       fuse.FileLock{Start: 0, End: math.MaxUint64, Typ: syscall.F_UNLCK},
		}
		_ = r.RawFileSystem.SetLk(cancel, unlock)
	}
	return st
}

// Release forgets every owner that used this fd as its carrier: the fd's OFD
// locks die with it, and go-fuse may reuse the fh number for another open.
func (r *lockRouter) Release(cancel <-chan struct{}, in *fuse.ReleaseIn) {
	r.mu.Lock()
	for k, fh := range r.carriers {
		if k.node == in.NodeId && fh == in.Fh {
			delete(r.carriers, k)
		}
	}
	r.mu.Unlock()
	r.RawFileSystem.Release(cancel, in)
}
