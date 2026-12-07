# Dir-completeness Negative-Lookup Caching Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Answer a Lookup of a name absent from a complete, trusted cached parent listing as local ENOENT, and keep listings current across the client's own mutations.

**Architecture:**
- `dirCache` gains an edit primitive (`editToken` + `mutate`) that applies a client-local change to a cached listing in place. It is race-safe against remote invalidations and in-flight fetches, and does not fail on sibling local edits.
- `cachedBackend.Lookup` consults the parent listing on an attr miss.
- Mkdir seeds an empty listing.
- Create/Mkdir/Symlink/Unlink/Rmdir/Rename edit the parent listing(s) instead of invalidating them.

**Tech Stack:** Go, testify suites, mockery mocks (`internal/mocks`), e2e FUSE harness (`test/e2e`).

**Spec:** `docs/superpowers/specs/2026-12-07-dir-completeness-design.md`

## Global Constraints

- The trust gate for a local ENOENT is exactly ListDir's: `b.validity.trusted(stamp) || (b.oracle != nil && b.oracle.IsDelegated(parent))`.
- Remote events (`subscriber.go`) only invalidate; they never add or remove listing entries. `subscriber.go` is not modified.
- An edit never changes a listing's epoch stamp. It never upgrades trust.
- Any ambiguity (nil reply attrs, edit refused, unknown source entry) falls back to today's `b.dir.invalidate(parent)`.
- Parent *attr* handling is unchanged (`bumpParentEntryAdded` for Create/Symlink, `attr.invalidate(parent)` for Mkdir/Unlink/Rmdir/Rename).
- No new config keys. Tests are methods on existing testify suites. No AI attribution in commits.
- Local gate: `go test ./pkg/client/backend/cache/...` plus `task lint`. The e2e suites need FUSE (run them in CI or on the VM, per memory).

## Review Focus

1. **Two concurrent creates in one dir** (npm's parallel extraction): both entries must end up in the listing. Neither edit may drop the listing because of the other's edit. → Task 1 `TestMutateSiblingEditsBothApply`.
2. **A ListDir in flight across a local create**: a listing sampled before the create must not be inserted after the edit (it would hide the new file). → Task 1 `TestMutateRejectsInFlightFetch`.
3. **A name present in the listing whose attr was evicted** must go to the server, never ENOENT. → Task 2 `TestLookupPresentNameEvictedAttrGoesToServer`.
4. **Rename onto an existing name in a listed dir**: the target entry is replaced, not duplicated. → Task 4 `TestRenameOverwriteReplacesTargetEntry`.
5. **Remote invalidation landing between a mutation RPC and its edit**: the listing must stay dropped, not be resurrected with the edit. → Task 1 `TestMutateRefusedAfterInvalidate`, Task 3 `TestCreateEditRefusedAfterRemoteInvalidate`.

---

### Task 1: dirCache edit primitive

**Files:**
- Modify: `pkg/client/backend/cache/dir.go`
- Test: `pkg/client/backend/cache/dir_test.go` (`DirCacheTestSuite`)

**Interfaces:**
- Produces:
  - `type editToken struct { gen genToken; edits uint64 }`
  - `func (c *dirCache) editToken(path string) editToken`: call BEFORE the mutation RPC.
  - `func (c *dirCache) mutate(path string, tok editToken, fn func([]backend.DirEntry) []backend.DirEntry) bool`: returns true if the edit applied; false means the caller must `invalidate(path)`.
  - `func (c *dirCache) putEmptyIf(path string, epoch uint64, tok genToken)`: thin wrapper over `putAtIf(path, nil, epoch, tok)`.
  - Helper funcs on entries: `withEntry(es []backend.DirEntry, e backend.DirEntry) []backend.DirEntry` (replaces a same-name entry, else appends) and `withoutName(es []backend.DirEntry, name string) []backend.DirEntry`.

**Algorithm (`mutate`, not determined by the signature):**

`dirCache` gets `editMu sync.Mutex` and `edits [invalGenStripes]atomic.Uint64`, using the same stripe hashing as `invalGen` (`xxh3.HashString(path) % invalGenStripes`). Under `editMu`:
1. Let `s := c.gen.stripeOf(path).Load()` and `ed := c.edits[stripe].Load()`. The edit is allowed only if `c.gen.prefix.Load() == tok.gen.prefix` and `s - tok.gen.stripe == ed - tok.edits`, meaning every gen bump since the token came from an edit, not an invalidation. Otherwise return false.
2. Get the entry from the store. If it's missing or expired, return false. A missing listing is not an error to heal: the caller invalidates, which is a no-op.
3. Bump `edits[stripe]`, then `c.gen.bump(path)`. Order matters: the edit counter first, so a concurrent token reader never sees gen ahead of edits. The gen bump rejects any in-flight `putAtIf` fetch that sampled before this edit.
4. Build a new `*dirEntry` with `fn(clone(entries))`, the same `expiresAt` and the same epoch. Insert it with `c.st.putChecked(path, de, size, func() bool { return c.gen.current(path, postTok) })`, where `postTok := c.gen.token(path)` is taken right after the bump. Return its result.

`editToken` reads `edits[stripe]` BEFORE `gen.token(path)`. With step 3's write order, the difference can only overstate invalidations, which makes the check conservative.

- [ ] **Step 1: Write the failing tests** in `DirCacheTestSuite`:
  - `TestMutateAppliesEdit`: put `/d` = [a]; tok := editToken("/d"); mutate adds b → true; `get("/d")` names == [a b].
  - `TestMutateRefusedAfterInvalidate`: put [a]; tok; `invalidate("/d")`; put [a] again (a refetch); mutate → false; listing still [a].
  - `TestMutateSiblingEditsBothApply`: put [] ; tokA := editToken, tokB := editToken; mutate(tokA, add a) → true; mutate(tokB, add b) → true; names == [a b].
  - `TestMutateRejectsInFlightFetch`: put [a]; fetchTok := c.token("/d"); tok := editToken; mutate add b → true; `putAtIf("/d", [a], 0, fetchTok)`; get == [a b].
  - `TestMutateMissingListingRefused`: no put; mutate → false; get misses.
  - `TestMutateKeepsEpoch`: `putAt("/d", [a], 7)`; mutate add b; `lookup` stamp == 7.
  - `TestWithEntryReplacesSameName`: withEntry([a(ino1)], a(ino2)) → one entry with ino 2.
- [ ] **Step 2: Run them and see them fail**: `go test ./pkg/client/backend/cache/ -run TestDirCacheTestSuite -v`. Expect a compile failure (undefined `editToken`).
- [ ] **Step 3: Implement** `editToken`, `mutate`, `putEmptyIf`, `withEntry`, `withoutName` and the `editMu`/`edits` fields in `dir.go`, per the algorithm. The `persist`-backed constructor needs no change: `putChecked` already writes through.
- [ ] **Step 4: Run them and see them pass**: same command → PASS. Also `go test -race ./pkg/client/backend/cache/ -run TestDirCacheTestSuite`.
- [ ] **Step 5: Commit**: `feat(cache): in-place dir listing edits race-safe against invalidation`

### Task 2: local ENOENT from a complete listing

**Files:**
- Modify: `pkg/client/backend/cache/backend.go` (`Lookup`, ~line 376)
- Test: `pkg/client/backend/cache/backend_test.go` (`CachedBackendTestSuite`; `SetupTest` uses `markTrustAll`. For untrusted cases, build a backend without it, as the `TestUnverified*` tests do)

**Interfaces:**
- Consumes: `dirCache.lookup(path) ([]backend.DirEntry, bool, uint64)` (existing).
- Produces: `func (b *cachedBackend) absentFromListing(parent, name string) bool`.

- [ ] **Step 1: Write the failing tests**:
  - `TestLookupAbsentInListingIsLocalENOENT`: `dir.put("/d", [a])`; `Lookup("/d","zz")` → FS_ENOENT. The strict mock has no `Lookup` expectation, which proves no RPC.
  - `TestLookupPresentNameEvictedAttrGoesToServer`: `dir.put("/d", [a])`, no attr for `/d/a`; expect `inner.Lookup("/d","a")` once → returns attr; result OK.
  - `TestLookupNoListingGoesToServer`: no listing; expect inner Lookup → ENOENT.
  - `TestLookupUntrustedListingGoesToServer`: backend without `markTrustAll`; `dir.putAt("/d", [a], 0)`; expect inner Lookup once.
  - `TestLookupDelegatedParentLocalENOENT`: untrusted backend with a fake oracle reporting `/d` delegated; `dir.putAt("/d", [a], 0)`; `Lookup("/d","zz")` → ENOENT, no RPC. Reuse the oracle fake from `delegation_skip_test.go`.
- [ ] **Step 2: Run them and see them fail**: `go test ./pkg/client/backend/cache/ -run 'TestCachedBackendTestSuite/TestLookup' -v`. The first test fails with an unexpected mock call.
- [ ] **Step 3: Implement.** In `Lookup`'s `fromInner` closure, before `lookupFromInner`: if `b.absentFromListing(parent, name)`, call `b.rec.CacheHitInc("memory", "dir_negative")` and return `nil, FS_ENOENT`. `absentFromListing` returns true iff the listing hits, passes the trust gate (Global Constraints) and no entry has `Name == name`. Use a linear scan. It must not write a negative attr entry.
- [ ] **Step 4: Run them and see them pass**: same command → PASS. Then the full package: `go test ./pkg/client/backend/cache/...`.
- [ ] **Step 5: Commit**: `feat(cache): answer absent names from complete dir listings locally`

### Task 3: additive mutations keep listings (Create, Symlink, Mkdir)

**Files:**
- Modify: `pkg/client/backend/cache/backend.go` (`Create` ~786, `Symlink` ~680, `Mkdir` ~915)
- Test: `pkg/client/backend/cache/backend_test.go`

**Interfaces:**
- Consumes: Task 1's `editToken`, `mutate`, `withEntry`, `putEmptyIf`.
- Produces: `func (b *cachedBackend) addToParent(parent string, tok editToken, name string, a *backend.Attr)`. It does `mutate(parent, tok, withEntry(DirEntry{Ino: a.Ino, Mode: a.Mode, Name: name}))`, or `dir.invalidate(parent)` when `a == nil` or mutate returns false.

Each op captures `ptok := b.dir.editToken(parent)` before the inner RPC, next to the existing `epoch`/`tok`, and replaces its `b.dir.invalidate(parent)` with `b.addToParent(...)`. In addition, Mkdir captures `ctok := b.dir.token(p)` before the RPC and, on success, calls `b.dir.putEmptyIf(p, epoch, ctok)`.

- [ ] **Step 1: Write the failing tests (and update existing ones)**:
  - `TestCreateAddsToParentListing`: `dir.put("/d", [])`; Create `/d/f` returns attr{Ino 9, Mode 0o100644} → `dir.get("/d")` == [f(9)]; `Lookup("/d","g")` → ENOENT with no RPC.
  - `TestCreateNilAttrsInvalidatesParentListing`: reply attr nil → `dir.get("/d")` misses.
  - `TestCreateEditRefusedAfterRemoteInvalidate`: in the inner Create mock `.Run(...)`, call `s.b.dir.invalidate("/d")` then `s.b.dir.put("/d", [])`; after Create, `/d` listing does NOT contain f. It must be gone or exactly [] (the put was a "refetch"); assert no f.
  - `TestMkdirSeedsEmptyListing`: Mkdir `/d/sub` → `dir.lookup("/d/sub")` hits with 0 entries and stamp == the epoch before the call; `Lookup("/d/sub","x")` → ENOENT, no RPC.
  - `TestMkdirEmptyListingRefusedAfterInvalidate`: in the Mkdir mock `.Run`, `s.b.dir.invalidate("/d/sub")` → no listing for `/d/sub` afterwards.
  - `TestMkdirAddsToParentListing`: parent listed [] → contains `sub` with the reply Ino/Mode.
  - Update `TestSymlinkBumpsParentAndPrimes`: the parent listing now *hits* and contains `lnk` (Ino 31). Fix its doc comment.
  - Update `TestCreateBumpsParentDirAndDropsNegative` and `TestMkdirInvalidatesParentAndDropsNegative` wherever they assert a listing miss: assert the in-place entry instead (rename the latter to `TestMkdirUpdatesParentAndDropsNegative`).
- [ ] **Step 2: Run them and see them fail**: `go test ./pkg/client/backend/cache/ -run 'TestCachedBackendTestSuite/(TestCreate|TestMkdir|TestSymlink)' -v`.
- [ ] **Step 3: Implement** `addToParent` and wire it into the three ops, plus Mkdir's `putEmptyIf`.
- [ ] **Step 4: Run them and see them pass**, then run the full package with `-race`.
- [ ] **Step 5: Commit**: `feat(cache): creates edit the parent listing in place; mkdir seeds an empty listing`

### Task 4: removals and renames keep listings (Unlink, Rmdir, Rename)

**Files:**
- Modify: `pkg/client/backend/cache/backend.go` (`Rmdir` ~932, `Unlink` ~950, `Rename` ~969)
- Test: `pkg/client/backend/cache/backend_test.go`

**Interfaces:**
- Consumes: Task 1's `editToken`, `mutate`, `withEntry`, `withoutName`; Task 3's `addToParent`.
- Produces: `func (b *cachedBackend) removeFromParent(parent string, tok editToken, name string)`. It does `mutate(parent, tok, withoutName(name))` or invalidates.

Rules:
- **Unlink and Rmdir:** call `removeFromParent(pathParent(p), ptok, base(p))`. Rmdir still invalidates `p`'s own listing.
- **Rename:** capture `optok` and `nptok` before the RPC, and capture the source entry from the old parent's cached listing *before the RPC* (`dir.get(oldParent)`, then find by name). Keep both `invalidateSubtree` calls and the open-handle move. Then:
  - Same parent and source entry known: a single `mutate` that does `withoutName(old)` then `withEntry(src renamed to new)`. This also covers overwriting an existing target.
  - Different parents: `removeFromParent(oldParent, …)`. In `newParent`, if the source entry is known, `mutate(withEntry(src renamed))`, else `invalidate(newParent)`.
  - **Ordering hazard:** `invalidateSubtree(oldPath)` / `invalidateSubtree(newPath)` call `bumpPrefix`, which would make every edit token stale. So do the parent edits BEFORE the subtree invalidations. The parents are not inside either subtree, but the prefix bump is global. Note this in a comment.
- [ ] **Step 1: Write the failing tests (and update existing ones)**:
  - `TestUnlinkRemovesFromParentListing`: `/d` = [a b]; Unlink `/d/a` → [b]; `Lookup("/d","a")` → ENOENT with no RPC. The negative attr also answers; assert the listing directly too.
  - `TestRmdirRemovesFromParentListing`: `/d` = [s]; Rmdir `/d/s` → `/d` == [], and the `/d/s` listing is gone.
  - `TestRenameSameParentMovesEntry`: `/d` = [a(ino5)]; Rename `/d/a`→`/d/b` → [b(ino5)].
  - `TestRenameOverwriteReplacesTargetEntry`: `/d` = [a(5) b(6)]; Rename a→b → exactly [b(5)].
  - `TestRenameAcrossParentsMovesEntry`: `/x` = [a(5)], `/y` = [] → `/x` == [], `/y` == [a(5)].
  - `TestRenameUnknownSourceInvalidatesNewParent`: `/x` not cached, `/y` = [] → `/y` misses.
  - Update `TestRenameInvalidatesBothPaths`, `TestUnlinkInvalidatesAndNegativesPath` and `TestRmdirInvalidatesAndNegativesPath` wherever they assert a parent listing miss.
- [ ] **Step 2: Run them and see them fail**: `go test ./pkg/client/backend/cache/ -run 'TestCachedBackendTestSuite/(TestUnlink|TestRmdir|TestRename)' -v`.
- [ ] **Step 3: Implement** `removeFromParent` and the Rename logic above.
- [ ] **Step 4: Run them and see them pass.** Full package with `-race`, then `task lint`.
- [ ] **Step 5: Commit**: `feat(cache): removals and renames edit parent listings in place`

### Task 5: e2e coverage, measurement, docs fold

**Files:**
- Test: `test/e2e/torture/torture_test.go` or the two-client cache suite it uses. Add next to `TestTwoClientsCache`, in that suite's style.
- Modify: `docs/design/caching-and-consistency.md` (§2.2 Directory cache, §2.5 Negative cache, §5 Invalidation: local mutations), `docs/roadmap.md` (remove the "Dir-completeness negative-lookup caching" section, ~line 313)
- Delete: `docs/superpowers/specs/2026-12-07-dir-completeness-design.md` and this plan

- [ ] **Step 1: Write the e2e test** `TestRemoteCreateVisibleAfterListing`. Mount A lists `d/` (`os.ReadDir`); mount B creates `d/x`; A polls `os.Stat(d/x)` with `s.Eventually` (5 s, 50 ms) → succeeds. A second test, `TestLocalCreatesInListedDirAllVisible`, runs on one mount: `os.ReadDir(d)`, create 50 files concurrently (goroutines), then `os.ReadDir(d)` has all 50 and `os.Stat` of each succeeds. This is the e2e version of Review Focus item 1.
- [ ] **Step 2: Run the e2e suites on a FUSE host**: `go test ./test/e2e/fs/... ./test/e2e/torture/... ./test/e2e/api/...`. Expect all PASS, including the unchanged `TestStaleRemoteDeleteDoesNotHideNewerLocalCreate`, `TestTwoClientsCache` and the restart/persisted tests. If no FUSE host is available locally, push the branch and rely on CI.
- [ ] **Step 3: Measure** with `task test:workload` (`tar-extract/wal-off` rpcs; baseline 1565) and `GMOUNTIE_CHATTER_MEASURE=1 go test ./test/e2e/fs/ -run Chatter -v` (count of negative LOOKUPs). Put the before and after numbers in the PR body only; per the doc rules, perf data stays out of the docs.
- [ ] **Step 4: Fold the docs.**
  - In §2.2, describe completeness (sources: full ListDir, own Mkdir), in-place edits, and the edit-counter race rule.
  - In §2.5, describe local ENOENT from listings and the Subscribe-off staleness bound (`dir_ttl`, same as `ls`).
  - In §5, update the mutation table from "invalidate parent listing" to "edit in place, invalidate on ambiguity".
  - Remove the roadmap section, and `git rm` the spec and this plan.
- [ ] **Step 5: Commit, push and open the PR.** Commit: `docs(cache): fold dir-completeness design; drop roadmap lever`. Push `feat/dir-completeness`. Open a PR with the measurements and merge only when all checks are green.
