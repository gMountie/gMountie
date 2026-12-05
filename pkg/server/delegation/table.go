// Package delegation implements the server-side write-delegation arbiter:
// it tracks which session holds a write-delegation over which subtree, grants
// non-overlapping roots (carving around foreign subtrees), and drives recalls
// on contention. Phase 1 governs coherence only — no durability semantics.
package delegation

import (
	"sort"
	"strings"
	"time"
)

// contains reports whether root a contains path b (a==b, b under a/, or a=="").
func contains(a, b string) bool {
	if a == "" {
		return true
	}
	return a == b || strings.HasPrefix(b, a+"/")
}

type entry struct {
	owner     string // session ID (for self-access/absorption/ReleaseSession)
	root      string
	principal string // identity principal (for fence key = {principal,volume,epoch})
	volume    string // volume name (for fence key = {principal,volume,epoch})
	epoch     string // client wal-epoch (namespaces gen/fence per wal.db)
	gen       uint64 // delegation generation (monotone per {principal,volume,epoch}; 0 = untagged)
	// absorbed are the gens of the same identity's narrower grants this one
	// absorbed (re-rooted upward). The holder may still have un-flushed ops
	// tagged with them, so they are fenced, reported and persisted together
	// with gen: fencing only gen let those ops replay over a contender.
	absorbed []uint64
	// dormantSince is non-zero while no live session holds the entry: its
	// session was reaped, or the server restarted (loaded from the persisted
	// table). A dormant entry still owns its root: a contender waits up to
	// reclaim_wait (from dormantSince) for the WAL identity to come back and
	// reclaim it, else fences its gen and takes over.
	dormantSince time.Time
}

func (e entry) dormant() bool { return !e.dormantSince.IsZero() }

// gens returns every non-zero gen the entry stands for: its own and the ones
// it absorbed.
func (e entry) gens() []uint64 {
	out := make([]uint64, 0, 1+len(e.absorbed))
	if e.gen > 0 {
		out = append(out, e.gen)
	}
	for _, g := range e.absorbed {
		if g > 0 {
			out = append(out, g)
		}
	}
	return out
}

// delegationTable is the containment index, scoped per volume: containment
// (ownership lookup, grant deny/carve/absorb) only ever considers entries on
// the SAME volume — the same root on two volumes is two independent
// delegations, and traffic on one volume can never recall a grant on another.
// Not safe for concurrent use; the Arbiter serializes access under its own
// mutex.
type delegationTable struct {
	entries []entry // invariant: same-owner same-volume roots are pairwise non-overlapping.
	// Carving may keep a foreign narrower root alongside a wider root that
	// contains it; such a narrower root is always inserted BEFORE its covering
	// root (new roots append last), so ownerOf's first-match returns the most
	// specific owner.
}

func newDelegationTable() *delegationTable { return &delegationTable{} }

// size returns the number of active delegation entries.
func (t *delegationTable) size() int { return len(t.entries) }

// ownerOf returns the entry whose root contains path ON volume, if any.
func (t *delegationTable) ownerOf(volume, path string) (owner, root string, ok bool) {
	for _, e := range t.entries {
		if e.volume == volume && contains(e.root, path) {
			return e.owner, e.root, true
		}
	}
	return "", "", false
}

// grant tries to grant owner a delegation rooted at root on volume. Rules
// (applied only against entries on the SAME volume; other volumes' entries
// are invisible to containment):
//   - if root is contained by a *foreign* root -> denied (ok=false).
//   - if root contains foreign roots -> granted, with those foreign roots
//     returned as excluded (carve around them).
//   - roots owned by the SAME owner under root are absorbed (re-rooted upward):
//     their gens are carried in the new entry's absorbed list when they belong
//     to the same WAL identity; an absorbed entry of ANOTHER identity (the same
//     session under a different principal/epoch — not expected) is returned in
//     orphans so the caller fences its gens.
//
// principal and epoch are stored in the entry for fence-key construction on
// handoff (Task 6); they are NOT used for table containment logic.
func (t *delegationTable) grant(owner, root, principal, volume, epoch string, gen uint64) (granted string, excluded []string, orphans []entry, ok bool) {
	var kept []entry
	var absorbed []uint64
	for _, e := range t.entries {
		switch {
		case e.volume != volume:
			// Different volume: unrelated namespace, never interacts.
			kept = append(kept, e)
		case e.owner == owner && contains(root, e.root):
			// absorbed into the wider same-owner grant; drop the entry but keep
			// its gens alive under the new one.
			if e.principal == principal && e.epoch == epoch {
				absorbed = append(absorbed, e.gens()...)
			} else {
				orphans = append(orphans, e)
			}
			continue
		case e.owner != owner && contains(e.root, root):
			// requested root sits inside a foreign delegation -> deny.
			return "", nil, nil, false
		case e.owner != owner && contains(root, e.root):
			// foreign delegation sits inside the requested root -> carve.
			excluded = append(excluded, e.root)
			kept = append(kept, e)
		default:
			kept = append(kept, e)
		}
	}
	kept = append(kept, entry{owner: owner, root: root, principal: principal, volume: volume, epoch: epoch, gen: gen, absorbed: absorbed})
	t.entries = kept
	sort.Strings(excluded)
	return root, excluded, orphans, true
}

// snapshot returns a copy of the entries (restore with t.entries = snap).
func (t *delegationTable) snapshot() []entry {
	return append([]entry(nil), t.entries...)
}

// entryFor returns the entry whose root contains path on volume, if any.
func (t *delegationTable) entryFor(volume, path string) (entry, bool) {
	for _, e := range t.entries {
		if e.volume == volume && contains(e.root, path) {
			return e, true
		}
	}
	return entry{}, false
}

// detachOwner marks every entry of owner dormant (its session is gone) and
// returns them. The entries keep their roots and gens.
func (t *delegationTable) detachOwner(owner string, now time.Time) []entry {
	var out []entry
	for i := range t.entries {
		if t.entries[i].owner == owner {
			t.entries[i].owner = ""
			t.entries[i].dormantSince = now
			out = append(out, t.entries[i])
		}
	}
	return out
}

// rebind hands every entry of the WAL identity (principal, volume, epoch) —
// dormant, or still bound to an older session of the same client — to owner,
// and returns how many changed. The identity, not the session, holds the data.
func (t *delegationTable) rebind(principal, volume, epoch, owner string) int {
	if epoch == "" {
		return 0 // untagged client: no WAL identity to reclaim by
	}
	n := 0
	for i := range t.entries {
		e := &t.entries[i]
		if e.volume == volume && e.principal == principal && e.epoch == epoch && (e.owner != owner || e.dormant()) {
			e.owner = owner
			e.dormantSince = time.Time{}
			n++
		}
	}
	return n
}

// foreignWithin returns the roots on volume strictly inside root that belong
// to someone other than owner (the carve-outs of owner's grant at root).
func (t *delegationTable) foreignWithin(volume, root, owner string) []string {
	var out []string
	for _, e := range t.entries {
		if e.volume == volume && e.owner != owner && e.root != root && contains(root, e.root) {
			out = append(out, e.root)
		}
	}
	sort.Strings(out)
	return out
}

// markDormant marks the entry (volume, root) with gen dormant from now (its
// holder is unreachable) and reports whether it did. The owner is kept: the
// holder's own session may still flush (self-access) or say hello again.
func (t *delegationTable) markDormant(volume, root string, gen uint64, now time.Time) bool {
	for i := range t.entries {
		e := &t.entries[i]
		if e.volume == volume && e.root == root && e.gen == gen {
			if !e.dormant() {
				e.dormantSince = now
			}
			return true
		}
	}
	return false
}

// volumeEntries returns volume's entries in table order (for persistence).
func (t *delegationTable) volumeEntries(volume string) []entry {
	var out []entry
	for _, e := range t.entries {
		if e.volume == volume {
			out = append(out, e)
		}
	}
	return out
}

// expiredDormant removes and returns dormant entries older than ttl.
func (t *delegationTable) expiredDormant(now time.Time, ttl time.Duration) []entry {
	if ttl <= 0 {
		return nil
	}
	var out []entry
	kept := t.entries[:0]
	for _, e := range t.entries {
		if e.dormant() && now.Sub(e.dormantSince) > ttl {
			out = append(out, e)
		} else {
			kept = append(kept, e)
		}
	}
	t.entries = kept
	return out
}

// entryForRoot returns the entry with exactly this (volume, root), if any.
// Used by the Arbiter to capture {principal, volume, gen} before handoff.
func (t *delegationTable) entryForRoot(volume, root string) (entry, bool) {
	for _, e := range t.entries {
		if e.volume == volume && e.root == root {
			return e, true
		}
	}
	return entry{}, false
}

// release drops the entry with exactly this (volume, root) (any owner).
func (t *delegationTable) release(volume, root string) {
	kept := t.entries[:0]
	for _, e := range t.entries {
		if e.volume != volume || e.root != root {
			kept = append(kept, e)
		}
	}
	t.entries = kept
}

// drainOwner drops every entry owned by owner and returns the dropped entries
// so callers can inspect gen/principal/volume for fence-key revocation.
func (t *delegationTable) drainOwner(owner string) []entry {
	var drained []entry
	kept := t.entries[:0]
	for _, e := range t.entries {
		if e.owner == owner {
			drained = append(drained, e)
		} else {
			kept = append(kept, e)
		}
	}
	t.entries = kept
	return drained
}

// releaseOwner drops every entry owned by owner (session reap).
func (t *delegationTable) releaseOwner(owner string) {
	t.drainOwner(owner)
}
