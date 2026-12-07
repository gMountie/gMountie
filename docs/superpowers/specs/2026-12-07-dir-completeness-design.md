# Dir-completeness negative-lookup caching — design

Status: draft for approval (2026-12-07). Transient spec: once shipped, fold it into
`docs/design/caching-and-consistency.md`, drop the roadmap lever row, and `git rm` this file.

## Intent and why

Before every `creat`/`mkdir`/`symlink`, the kernel sends a LOOKUP for the new name. On a
cached mount with WAL off (the default), that LOOKUP is a round trip that always comes back
ENOENT. The negative cache can't absorb it, because the path has never been seen.

- `npm install`: about 1,900 such lookups. At 40 ms RTT that is about 76 s of pure latency (#176).
- `tar-extract/wal-off` in the workload suite: 1565 RPCs for 300 files. With WAL on it is 3,
  because the overlay already knows the new directories.

The fix: when the client holds a **complete, trusted listing** of a directory, a name that
is absent from it is answered as ENOENT locally, with no RPC.

## Decision (approach)

| Option | A listing is "complete" when… | Wins | Cost |
|---|---|---|---|
| 1. mkdir-only | the client created the dir itself (known empty) | `tar -x`, `cp -a`, `npm install` into fresh dirs | narrowest; nothing for existing dirs |
| **2. mkdir + listed (chosen)** | as 1, **or** after a full ListDir of an existing dir | also creates into existing, already-listed dirs (`npm install` into an existing `node_modules`, `cp` into a populated dir after `ls`) | absent-name answers now depend on the listing staying right, so local mutations must keep it current |

The user chose **option 2**. Both options need the same core machinery, because the listing
must survive the client's own creates. Without that, completeness ends at the first file.
Option 2 adds only "a listing fetched from the server also counts".

Not considered further:
- **Kernel negative dentries** (FUSE `NegativeTimeout`). These are per-name, so they can't
  answer a never-seen name. They would also skip the cache's trust and invalidation rules.
- **A server-side batch "create if absent".** It changes the wire protocol and the WAL already
  covers that use case.

## Goals

1. A Lookup of `parent/name` that misses the attr cache is answered ENOENT locally when:
   - `parent` has a cached listing,
   - that listing is servable without revalidation, by **exactly the rule ListDir uses**
     (`validity.trusted(stamp) || oracle.IsDelegated(parent)`), and
   - `name` is not in it.
2. A listing is complete in exactly these cases:
   - (a) after a successful `listDirFromInner` (today's behaviour, unchanged);
   - (b) after the client's own successful `Mkdir`, as an **empty** listing stamped with the
     epoch captured before the RPC.
3. The client's own successful Create/Mkdir/Symlink/Unlink/Rmdir/Rename **update the
   parent listing(s) in place** (add, remove or move the entry) instead of dropping them. Then
   the next new name in the same dir is still answered locally, and `ls` stays a cache hit.
4. Measurable: `tar-extract/wal-off` RPCs drop by about one per created file. The chatter
   suite's negative LOOKUP count on `cp -a` / `npm install` drops to near zero.

## Non-goals

- **WAL-on mounts.** Delegated subtrees go through the overlay, which already does this. The
  cache must not break them, but there is nothing to gain there.
- **SetAttr cost of `cp -a`** (chmod and utimes per file). Out of scope; WAL batches it.
- **Persisting a completeness flag.** It isn't needed: completeness means "listing cached and
  trusted", and persisted listings already carry their trust epoch.
- **New config knobs.** It is on whenever the cache is on. `dir_ttl` and `negative_ttl` keep
  their meaning.

## Anti-goals (failure even if it "works")

- **Never assert absence from a remote event.** As #255 established, Subscribe events carry
  no ordering relative to this client's own ops. Events may only *drop* knowledge (invalidate
  the listing), never add or remove entries in it.
- **No answer `ls` wouldn't give.** A local ENOENT for `name` is allowed only when a ListDir of
  `parent` at that moment would be served from the same cached listing without `name`.
  Lookup must never be *more* stale than `ls`.
- **No stale re-insert.** An in-place update or a mkdir-empty listing must not land after an
  invalidation that raced the RPC. This is the same `invalGen` token discipline every other
  cache insert follows.
- **No regression in the existing suites**, in particular `TestStaleRemoteDeleteDoesNotHideNewerLocalCreate`,
  `TestTwoClientsCache`, the torture suite, and the restart/persisted tests.

## Constraints and how the design meets them

**Trust.** The local-ENOENT path reuses the ListDir gate as-is.
- A listing from a previous epoch (Subscribe dropped and reconnected) is not trusted, so the
  Lookup takes the normal RPC.
- **Builder's call:** don't revalidate the parent to re-trust the listing on this path. That's
  an optimisation for the rare post-reconnect case. Note it as a follow-up.

**Subscribe disabled (`trustAll`).** Listings are trusted for `dir_ttl` (5 min default), as
they are for `ls` today. So an absent-name answer can be up to `dir_ttl` stale, where the
per-name negative TTL is 30 s.
- This meets the "never more stale than `ls`" anti-goal, so it's accepted.
- It goes in the folded design doc as a documented property.

**Race safety of in-place updates.**
- Each mutation captures `dirTok := b.dir.token(parent)` (and the new parent's token for
  Rename) **before** the RPC.
- After success, it applies the edit only if the listing is still present and
  `b.dir.current(parent, dirTok)`. Otherwise it falls back to today's `b.dir.invalidate(parent)`.
- The edit itself must be atomic with respect to the store. Add a `dirCache.mutateIf(path, tok,
  fn)` that clones the entry slice, applies `fn`, and replaces it under the same
  `putChecked`/gen re-check pattern as `putAtIf`.
- It keeps the listing's **existing epoch stamp**: an edit never upgrades trust.
- **Concurrent local edits and in-flight fetches** (found while planning). An edit must bump the
  listing's invalidation generation, so a ListDir that sampled the server before the mutation
  can't insert its stale result afterwards. A bare gen check would then also make *sibling local
  edits* fail: two creates in one dir would drop the listing, and npm creates in parallel.
  - So `dirCache` counts edit-originated bumps per stripe. An edit is allowed when every gen bump
    since its token came from an edit.
  - Edits are serialized under one mutex.
  - The full algorithm is in the plan (Task 1).

**Race safety of mkdir-empty.**
- Mkdir captures `b.dir.token(p)` for the *new* dir before the RPC, then calls
  `putAtIf(p, nil, epoch, tok)`.
- If a remote client creates `p/x` and its event invalidates `p` before our reply is processed,
  the token check drops our "empty" listing.

**Fallback to invalidation when the reply is ambiguous:**
- nil reply attrs, because the entry needs `Ino` and `Mode` (`backend.DirEntry`);
- a non-OK status (today's behaviour: nothing changes);
- Rename over an existing target: remove the target's entry, then move;
- a directory rename: today's subtree invalidation of old and new paths still runs. Only the two
  *parents'* listings are edited in place.

**Remote events.** `subscriber.go` is unchanged: MUTATED, DELETED and RENAMED keep calling
`invalidatePathAndParent` (plus `invalidateSubtree`). Self-echo suppression is unchanged.

**WAL flush.** `InvalidatePath` (called per flushed op) still drops the parent listing.
Conservative and correct; not on the WAL-off hot path.

**Parent attr.** Create/Symlink keep `bumpParentEntryAdded`. Mkdir/Unlink/Rmdir/Rename keep
invalidating the parent *attr*: nlink and mtime change. Only the *listing* handling changes.
The listing's trust doesn't depend on the parent attr, because ListDir serves trusted listings
without consulting it.

## Behaviour sketch

```
Lookup(parent, name):
  attr hit → unchanged path (positive / negative / revalidate)
  attr miss →
     entries, hit, stamp := dir.lookup(parent)
     if hit && (trusted(stamp) || delegated(parent)) && name ∉ entries:
         metrics: cache hit "dir_negative"; return ENOENT           // no RPC
     else lookupFromInner (unchanged)
```

- **Builder's call:** don't also write a negative attr entry on the local-ENOENT path. The
  listing is the source of truth, and duplicating it would need its own invalidation.
- The scan is linear in listing size. That's fine for typical dirs. If profiling shows huge
  dirs (10k+ entries) hot, add a lazily built name set on `dirEntry`. Builder's call, not
  required for v1.

## Testing (TDD, suite methods per repo convention)

Unit tests in `pkg/client/backend/cache`, with a fake inner that counts Lookup RPCs:
- mkdir → lookup absent child → 0 RPCs; create it → listing contains it; lookup a second
  absent name → 0 RPCs; `ListDir` → served from cache with both entries.
- ListDir of an existing dir → lookup absent → 0 RPCs. A present-but-attr-evicted name
  → RPC, never ENOENT.
- Untrusted epoch (`markGlobalUnverified`) → absent lookup takes the RPC.
- Race tests:
  - remote invalidation of the parent between the mutation RPC and the edit → listing dropped,
    not edited;
  - remote invalidation of `p` during Mkdir → no empty listing.
- Unlink/Rmdir/Rename edit listings correctly; Rename overwriting a target; nil reply attrs
  → invalidation.
- Remote DELETED/RENAMED events still only invalidate.
- `TestSymlinkBumpsParentAndPrimes` changes: the parent listing is now *updated*, not dropped.

e2e:
- the existing fs, torture and two-client suites must pass unchanged;
- add a two-client case: client B creates `d/x` after A listed `d`; once B's event reaches A,
  A's lookup of `d/x` succeeds. This bounds staleness to event delivery, like `ls`.

Measurement:
- `task test:workload`: `tar-extract/wal-off` rpcs before and after; Bencher shows it on the PR;
- `GMOUNTIE_CHATTER_MEASURE=1` chatter suite: negative LOOKUP count.

## Left to the builder

- Naming and shape of `dirCache.mutateIf` and the metric label.
- Hard links: the backend has no `Link` op today. If one is added, it follows the same rules.
- The plan's task breakdown and commit granularity. Everything ships in one PR, with the spec
  folded into `docs/design/caching-and-consistency.md` (§ dir cache), the roadmap lever row
  removed, and this file and the plan removed.
