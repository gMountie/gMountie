package cache

import (
	"sync/atomic"

	"go.gmountie.dev/gmountie/pkg/client/backend"
)

// fileGen orders what is known about files by when it was asked for, whatever
// their names. The cache is keyed by path, but the news of a change can come
// under a name that the cached one was renamed from, or through a handle whose
// path is only a guess: dropping that name leaves the entry under the present
// one. Every change of a file therefore moves its generation on, and an entry
// holds only if it was asked for after the file's last change.
//
// As in invalGen, files share a fixed set of stripes: a collision costs an RPC.
type fileGen struct {
	seq     atomic.Uint64
	stripes [invalGenStripes]atomic.Uint64 // the seq of the last change
}

func (g *fileGen) stripeOf(id backend.FileID) *atomic.Uint64 {
	h := (id.Ino ^ uint64(id.Gen)<<32) * 0x9e3779b97f4a7c15 // inode numbers are often consecutive
	return &g.stripes[h>>32%invalGenStripes]
}

// now is what a fetch that starts now may insert with.
func (g *fileGen) now() uint64 { return g.seq.Load() }

// current reports whether the file was not changed since seq. A file that the
// server gave no inode number counts as unchanged.
func (g *fileGen) current(id backend.FileID, seq uint64) bool {
	return id.Ino == 0 || g.stripeOf(id).Load() <= seq
}

// changed records a change and returns its seq, and that of the one before.
func (g *fileGen) changed(id backend.FileID) (seq, before uint64) {
	seq = g.seq.Add(1)
	if id.Ino == 0 {
		return seq, 0
	}
	s := g.stripeOf(id)
	for {
		before = s.Load()
		if before >= seq || s.CompareAndSwap(before, seq) {
			return seq, before
		}
	}
}
