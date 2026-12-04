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
}

// genToken is a snapshot of the state a fetch must still see when it inserts.
type genToken struct {
	stripe uint64
	prefix uint64
}

func (g *invalGen) stripeOf(path string) *atomic.Uint64 {
	return &g.stripes[xxh3.HashString(path)%invalGenStripes]
}

// token captures path's current generation (call BEFORE the RPC).
func (g *invalGen) token(path string) genToken {
	return genToken{stripe: g.stripeOf(path).Load(), prefix: g.prefix.Load()}
}

// current reports whether no invalidation of path (or of any subtree) ran
// since tok was captured.
func (g *invalGen) current(path string, tok genToken) bool {
	return g.stripeOf(path).Load() == tok.stripe && g.prefix.Load() == tok.prefix
}

// bump records an invalidation of path (call BEFORE removing the entry).
func (g *invalGen) bump(path string) { g.stripeOf(path).Add(1) }

// bumpPrefix records a subtree invalidation: every in-flight fetch is
// invalidated (conservative — subtree invalidations are rare).
func (g *invalGen) bumpPrefix() { g.prefix.Add(1) }
