package cache

import (
	"sync/atomic"

	"github.com/zeebo/xxh3"
)

// invalGenStripes bounds the invalidation-generation table. Paths hash onto a
// fixed set of stripes, so memory is constant regardless of how many paths a
// mount touches; a collision only makes an unrelated fetch discard its result
// (one extra RPC later), never serve stale data.
const invalGenStripes = 4096

// invalGen closes the stale re-insert race for metadata caches: a fetch that
// sampled the server BEFORE an invalidation of the same path (a push event, a
// local mutation) must not insert its result AFTER that invalidation — the
// entry would then be served as trusted with no further event to heal it.
//
// Every invalidation bumps the path's stripe (or, for a subtree, the global
// prefix sequence) BEFORE removing the cached entry; every fetch captures a
// token BEFORE its RPC and inserts only if the token is still current. The
// check is repeated after the insert so an invalidation racing the insert
// itself still wins (insertIf removes its own entry in that case).
type invalGen struct {
	stripes [invalGenStripes]atomic.Uint64
	prefix  atomic.Uint64 // bumped by subtree invalidations
	total   atomic.Uint64 // bumped by every invalidation, whatever its path
}

// genToken is a snapshot of the state a fetch must still see when it inserts.
type genToken struct {
	stripe uint64
	prefix uint64
	total  uint64 // only for hard-linked files, see attrCache.linkedCurrent
	seq    uint64 // see fileGen
}

func (g *invalGen) stripeOf(path string) *atomic.Uint64 {
	return &g.stripes[g.stripeIndex(path)]
}

// stripeIndex is path's index into the stripe table (shared with the dir
// cache's per-stripe edit counters).
func (g *invalGen) stripeIndex(path string) uint64 {
	return xxh3.HashString(path) % invalGenStripes
}

// token captures path's current generation (call BEFORE the RPC).
func (g *invalGen) token(path string) genToken {
	// total first: an invalidation racing this must make the token stale.
	total := g.total.Load()
	return genToken{stripe: g.stripeOf(path).Load(), prefix: g.prefix.Load(), total: total}
}

// current reports whether no invalidation of path (or of any subtree) ran
// since tok was captured.
func (g *invalGen) current(path string, tok genToken) bool {
	return g.stripeOf(path).Load() == tok.stripe && g.prefix.Load() == tok.prefix
}

// bump records an invalidation of path (call BEFORE removing the entry).
func (g *invalGen) bump(path string) {
	g.stripeOf(path).Add(1)
	g.total.Add(1)
}

// bumpPrefix records a subtree invalidation: every in-flight fetch is
// invalidated (conservative — subtree invalidations are rare).
func (g *invalGen) bumpPrefix() {
	g.prefix.Add(1)
	g.total.Add(1)
}

// genSnapshot is a copy of the whole table, for fetches that return entries
// for paths not known before the RPC (a directory listing's children).
type genSnapshot struct {
	stripes [invalGenStripes]uint64
	prefix  uint64
	total   uint64
	seq     uint64
}

// snapshot captures every stripe (call BEFORE the RPC). The prefix is read
// first so a subtree invalidation racing the copy is still detected.
func (g *invalGen) snapshot() *genSnapshot {
	s := &genSnapshot{total: g.total.Load(), prefix: g.prefix.Load()}
	for i := range g.stripes {
		s.stripes[i] = g.stripes[i].Load()
	}
	return s
}

// tokenAt returns path's token as of snap; with put*If it rejects the insert if
// path was invalidated at any point since the snapshot.
func (s *genSnapshot) tokenAt(path string) genToken {
	return genToken{stripe: s.stripes[xxh3.HashString(path)%invalGenStripes], prefix: s.prefix, total: s.total, seq: s.seq}
}
