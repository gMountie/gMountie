# Write Delegation and Recall

**Status:** **Experimental, off by default** — the server side is gated by `server.delegation.policy` (`off` | `exclusive` | `subtree`, default `off`) and the client side by `wal.enabled` (default `false`). `exclusive` — the single-writer mode, §10 — is the one being made supportable; `subtree` (multi-writer) stays experimental.
Phase 1 (delegation + recall coherence layer) shipped (2026-06-23). Phase 2 (WAL + deferred writes) shipped (2026-06-24). Handoff-correctness hardening shipped (2026-07-02). Read-path recall, transient-halt retry, and RecallAck abort signalling shipped (2026-07-03). Single-writer mode: policies (#212), torture harness (#213–#215), grant lifetime (#216), bounded resources (#217) shipped (2026-12).

This document covers gMountie's write-delegation and recall system: how clients
can hold a write-delegation over a subtree, how the server arbitrates grants and
forces a coherent handoff on contention, and how Phase 2 (the WAL) extends that
machinery to batch writes across files. §10 records the 2026-12 single-writer
mode: the policy split, grant lifetime and the resource bounds.

An earlier design used a volume-wide read-write-once (RWO) *lease* taken at
mount time. It was replaced by delegation + recall because a lease held for a
mount's lifetime turns every other client — even a reader — into an error or a
wait, and leaks on a holder that vanishes. A grant here is acquired lazily by
writing, held only while nobody else needs the region, and released by recall
the moment someone does; the `exclusive` policy (§10) is "whole volume, but
recallable", never a lock.

---

## 1. The problem

Small-file write workloads over WAN are round-trip-bound: `npm install`, build
trees, `git checkout` — thousands of `open → write → close` sequences, each
serialized at 60–150 ms per file. The coalescer already batches bytes within one
file; deferring `close()` across files requires the client to be provably alone
in the region it is writing to, so that deferred data cannot be observed by
another client in an inconsistent state.

Phase 1 ships the **coherence layer** that makes that isolation provable, with
`close()` still flushing durably (no deferral). Phase 2 adds the WAL that turns
the isolation into a write-speed win.

---

## 2. The model

- **The volume is always shared (RWX).** No mount is ever rejected; no client is
  locked out.
- **A client takes a write-delegation rooted at a subtree** — "I am provably
  alone under this path right now." While held, it may (eventually) batch and
  defer freely under that subtree. A single grant covers all files and nested
  directories created under the root: new children inherit it, so create-heavy
  workloads need no per-file grant.
- **Recall.** When another client accesses a path inside a delegated subtree the
  server recalls the holder: the holder synchronously flushes (Phase 2) or
  releases, and normal close-to-open consistency resumes. The contender waits one
  recall round-trip. The system **degrades gracefully on contention** — never
  forbids it, never loses data.
- **Framing.** Write-delegation is the symmetric extension of the existing
  coherence model: today the client caches reads and the server invalidates on
  remote change; this applies the same machinery to writes.

### 2.1 Granularity: subtree, not per-file and not whole-volume

Per-file delegation — one grant per file, acquired on open — costs one RTT per
file. The delegation is only the coherence umbrella that makes batching safe; the
WAL is what eliminates the per-file RTT. So the delegation must be coarse.

Volume-level exclusion (one writer locks the whole volume) conflicts with
gMountie's "mount anywhere, multi-client" identity and was explicitly rejected.

Subtree granularity gives two clients writing to disjoint subtrees
(`/teamA/…`, `/teamB/…`) independent delegations, batching simultaneously.

### 2.2 Subtree selection: client-driven, server-arbitrated

The delegated root is the lowest common ancestor of the client's active write
set. The client watches where writes land, requests a delegation at that LCA, and
promotes the root upward as writes spread to siblings. The server's role is
arbitration: grant the requested root if and only if it does not overlap another
client's delegation or a cooling subtree; otherwise recall the conflicting holder
first, or deny (client falls back to synchronous close-to-open).

Acquisition is demand-driven and piggybacked on an operation the client is
already sending — no extra RTT, no mount-time capability handshake.

### 2.3 "Writes scattered across the whole volume"

**Alone but scattered:** the LCA of "everywhere" is the mount root. The
delegation coarsens to a single root-level grant and batching works fine. On
the wire the volume root is written `.` (an empty root means "no request" /
"denied"); both sides map it to their internal whole-volume root.
Locality is irrelevant when alone — the common case (one client, one
volume).

**Contended everywhere:** recalls fire constantly; the delegation cannot stick;
the client degrades to today's synchronous behavior for the contended regions.
The scatter costs only speed, never correctness or data.

---

## 3. The one-principle recall rule

**A write-delegation is recalled the moment continuing to hold it would allow
another client to observe incoherent state.** One test, applied per case:

- **Remote write → always recalls (both phases).** A second writer invalidates
  the "provably alone" assumption regardless of deferral.
- **Remote read → recalls when the holder might have unflushed data.**
  **Shipped**, and deliberately conservative: the server has no cheap way to
  know, at a read's arbitration point, whether the holder actually has
  deferred WAL state under the recalled region, so it recalls on **any**
  foreign read into a delegated subtree. `GetAttr`/`GetAttrIfChanged`/
  `ReadDir`/`Readlink`/`Access`/xattr reads/`Open`/`Read`/`Lseek` all arbitrate
  against foreign delegations exactly like mutations (§4) — this is no longer
  aspirational. Self-access never recalls. A zero-grant atomic fast path
  (guarded by a pessimistic pre-insert floor on the grant counter, so the
  lock-free read can never observe a stale zero against a live grant) keeps
  read arbitration free when no delegations exist server-wide (the grant
  counter is global, not per-volume).
  - *Phase 2 (WAL):* the holder may have deferred creates or writes in its
    WAL; a reader (including `readdir`) would miss them without the recall.
  - *Phase 1 conceptually (no deferral):* `close()` already flushed, so a
    forced recall here only costs an RTT — no data was actually at risk. The
    server does not distinguish this case at arbitration time; teaching it to
    (a piggybacked "holder has pending data" hint) is a perf follow-up, not a
    correctness gap — see §7.7.

---

## 4. Server-mediated handoff

"Fall back to synchronous" is never the contender's unilateral decision for a
delegated region. The server's delegation table is authoritative:

1. Contender B's read or write hits the server.
2. The server sees the path under A's delegation and recalls A, **blocking B's
   operation** until A's flush is durably complete and acked.
3. The server serves B. The contended region is now delegation-free; both clients
   run synchronously there.

The barrier (step 2) is enforced at the server's per-region **arbitration lock**,
not by stream or message ordering. With recall running on a dedicated bidi stream,
A's flush, B's contending op, and the recall acknowledgment ride different
connections; the lock is the only reliable serialization point.

In Phase 1 there is no WAL flush, so the stall B observes is just the recall
RTT plus A's cache-invalidation time — a small, bounded cost. In Phase 2, the
stall extends to include the WAL prefix flush.

**Wire nuance — `GetAttrIfChanged`.** Every other read handler above signals a
failed recall in-band as `FS_EAGAIN` in its reply's `Status` field. The
`GetAttrIfChangedReply` message carries no `Status` field (proto-frozen for
this pass — no wire break), so its handler instead fails the RPC itself with
gRPC `codes.Unavailable`. That is exactly the code `retryOp` already treats as
transient for idempotent reads, so the client re-issues the whole call —
including arbitration — within `rpc.retry_window`. In practice the client's
revalidation path degrades to a direct `GetAttr` on retry, which does carry
`Status` and surfaces `FS_EAGAIN` in-band.

---

## 5. Server-side hysteresis

### 5.1 Cooldown table

On every recall the server marks the contended root or sub-path as
*recently-contended* with an `until` timestamp. Re-grant requests that overlap
a cooling path within the window are denied; the client stays synchronous.

- **Exponential + capped.** Repeated recalls on the same root extend its
  cooldown; a genuine ping-pong region gets stickier-synchronous and the server
  stops paying recalls. A one-off collision has near-zero cooldown, so A
  re-grants on its very next request.
- **Client spam is harmless.** The re-request is a piggybacked bool on an
  existing op. The server answers "denied, retry-after N" in the response it was
  already sending. Correctness never depends on the client honoring `retry-after`.

### 5.2 Narrower-than-requested grants

The client asks for `/dir`; the server grants `/dir` minus cooling sub-paths and
returns the actual granted root plus excluded paths. All carving policy is
server-side; the client honors what it receives.

### 5.3 Re-acquisition

Lost delegations are not restored automatically. The client re-pulls with the
same demand-based piggybacked request. When the contender goes idle without
acquiring a delegation, the arbiter's containment check passes on A's next write
and A is back on the fast path immediately.

---

## 6. Phase 1 scope (shipped)

Phase 1 ships the full coherence layer — grant, track, arbitrate, recall — with
`close()` still flushing durably. Nothing is deferred, so this phase **cannot
lose data**. The feature is purely infrastructural.

### 6.1 Honest value framing

**Steady-state read performance is already delivered by the verified cache.** Once
the Subscribe stream delivers its first HEARTBEAT, the `validityTracker` flips to
Verified and reads are served with no server round-trip (within TTL). Phase 1
does not change this. Three wins that Phase 1 does deliver:

1. **Protocol de-risk.** The recall bidi stream, arbiter, and delegation table
   are exercised end-to-end now — with no data at stake — so Phase 2 WAL builds
   on trusted machinery.
2. **Provable coherence for delegated subtrees.** The lock-enforced
   recall→invalidate→ack→handoff barrier closes the known memory-tier stale-read
   race for delegated subtrees. A remote writer is recalled before a delegated
   client's read could return stale data.
3. **Reconnect-window perf bonus.** While delegated, the client may skip
   `GetAttrIfChanged` even during Unverified windows (Subscribe stream down or
   reconnecting). On a flaky link, Unverified windows are more frequent, so the
   bonus scales with link flakiness. On a reliable link in steady state, the
   verified cache already covers this — the bonus is small.

**Write-side batching speedup is entirely Phase 2.** Phase 1 does not defer
closes; there is nothing to batch.

### 6.2 Components

**Server — `pkg/server/delegation/`** (in memory; the grant table is also persisted in the watermark store — see Grant lifetime below):

- **Delegation table** — delegated-root → `{session, identity, gen}`; path-trie
  indexed for containment and prefix lookup. The table is scoped per volume:
  containment (grants, carving, recall lookup — and the cooldown table below)
  never crosses volumes, so the same root on two volumes is two independent
  delegations. Non-durable: rebuilt from client re-requests on server restart.
- **Cooldown table** — recently-recalled root → `until`; TTL'd and LRU-capped.
- **Arbiter** — single authority: containment check vs delegation + cooldown
  tables → grant largest non-cooling sub-root, or deny. Holds the per-region
  arbitration lock that enforces the recall→flush→handoff barrier.
- **Recall registry** — coordinates in-flight recalls; coalesces concurrent
  recalls for the same region so at most one recall is in flight per region, and
  late contenders queue on the in-flight handoff.

Injected via `AppContext`. **Grant lifetime** — a grant belongs to the
client's WAL identity `(principal, volume, wal_epoch)`, not to a session:

- **Persisted.** Every grant-table change of a volume is saved in the watermark
  store (`SaveGrants`, durable before the grant is returned). A restarted
  server loads the table with every entry **dormant** (`dormantSince` = boot).
- **Reap detaches, does not revoke.** `ReleaseSession` (grace expiry or
  revocation: the client is gone) makes the session's entries dormant — same
  root, same gen. A server shutdown runs no hook at all
  (`SessionManager.BeginShutdown` before the gRPC drain, then `Stop`).
- **Reclaim.** A returning client names its WAL identity in a **hello** on
  every (re)opened Recall stream (`RecallAck{recall_id: 0, volume,
  wal_epoch}`); `Arbiter.Reclaim` re-binds that identity's entries to the new
  session. A piggybacked `DelegationRequest` and an `Apply` stream do the same,
  so the returning holder is never a contender of its own grant and keeps its
  gen (its pending ops stay valid). A mount opens the stream and waits for the
  hello's answer **before** the kernel's first request
  (`SingleVolumeMounterImpl.greet`): after a crash the server still holds the
  grant for the old session, and an unannounced request would be a stranger's. The server **answers the hello**
  (`RecallMsg{hello_reply, held_gens}`): any grant the client holds whose gen
  is missing was fenced while it was away and is dropped at once
  (`Manager.Confirm`) — not at its next, failing flush. The answer and every
  recall also name the grants that ended (`dead_gens`): a reply that was held up,
  or sent again after the reconnect, may still bring one, and the client then
  ignores it. During a recall the server grants nothing that overlaps the recalled
  root. An untagged client (no
  `wal_epoch`) never reclaims; its grants are fenced as soon as its session is
  reaped.
- **Contention with a dormant holder** does not recall (nobody would answer):
  the contender waits until `dormantSince + reclaim_wait` (default 30 s,
  bounded by the contender's RPC context; a retry waits out the rest). If the
  holder reclaims meanwhile, the normal recall follows — its pending writes
  land, then the contender's. Past the window, a contender of the same
  principal that has not sent its hello yet gets `helloGrace` (10 s from first
  being seen) — it may be the holder itself, back late with its hello in
  flight; without this a late holder fenced itself on its first read. If not,
  the grant is **fenced**: gen revoked
  (persist-before-handoff), entry dropped, contender proceeds. The holder's
  later replay is halted with `ESTALE`; the client logs the loss and drops the
  grant (`Manager.Fenced`, which also invalidates the subtree in its cache).
- **Clean leave.** An unmount whose final WAL flush succeeded calls
  `RpcFs.ReleaseDelegations`: the identity's grants are released (gens
  revoked) instead of going dormant, so the next client does not wait.
- **Bounded.** A dormant grant nobody reclaims or contends for is fenced after
  `dormant_ttl` (default 7 d).
- **Absorbed gens.** A wider grant of the same identity absorbs its narrower
  ones; their gens are kept on the wider entry (and persisted with it), fenced
  together with it and reported in `held_gens` — the holder may still have
  un-flushed ops tagged with them. On restart, a persisted grant whose gen is
  already revoked is dropped rather than restored as dormant.

Grant, fence and dedup-watermark keys all use the request's authenticated
principal (`walPrincipal`), so a reclaim or a fence always finds its grant.

**Wire — `RpcFs.Recall` bidi stream:**

- Delegation request = a field piggybacked on existing op RPCs; response carries
  `{granted_root, excluded_paths, retry_after}`.
- Recall = a dedicated server→client bidi stream (not the Subscribe channel —
  recall needs ordered ack/completion that fire-and-forget invalidation lacks):
  `Recall{root, recall_id}` → `RecallAck{recall_id, done, fserr}`. `done=false` is an explicit
  abort: the holder's recall-flush failed, and `fserr` carries the cause for
  diagnostics. The server fails the handoff **immediately** on an abort ack
  instead of waiting out the recall timeout (§7.4).

**Client — `pkg/client/backend/delegation/`:**

- **Manager + delegation layer** at the `posWritePath` slot in the backend chain.
  The `Manager` retains each grant's server-issued `Gen` (`DelegationGrant.Gen`)
  alongside its root and exclusions. Every deferred op is gen-stamped inside
  `RecordOp` (the WAL Coordinator), atomically with the durable append —
  `op.Gen = mgr.GenFor(op.Path)` runs under the same `recordMu` that appends to
  the log. This is what makes the server's revoked-gen fence (§7.3) actually
  fire end-to-end: a stale replay after a handoff carries the grant's old gen,
  the server rejects it, and the client halts with `FS_ESTALE` (loss reason
  `"gen-fenced"`) instead of silently re-applying data that belongs to a
  handoff that already completed.
- **Active-write-set tracker** — computes the LCA subtree to request, promotes
  upward as writes spread, piggybacks the request on outgoing ops via a
  `DelegationHook`.
- **Recall handler (`OnRecall`)** — on `Recall`: marks the recalled root
  **draining** first (§7.4), then flushes the WAL prefix (Coordinator-owned) —
  the flush invalidates the inner cache entry for each flushed path as it
  commits (`Coordinator.onFlushed`, before the grant is touched) — then drops
  the delegation grant(s) covering the root, then performs a final
  `InvalidateSubtree(root)` sweep to catch any cached entries the flush didn't
  touch (e.g. reads served under the delegation's skip-revalidation gate that
  were never written). The caller (the recall loop) sends `RecallAck` only
  after `OnRecall` returns, so all of the above — flush, per-path invalidate,
  grant drop, subtree sweep — completes before the ack, whatever their
  internal order.
- **Draining state.** Marking a root draining splits admission from
  readability: `IsWriteDelegated` goes false for the root the instant the
  recall starts (new mutating ops stop deferring — see "Admission is
  Coordinator-owned" below), while `IsDelegated` stays true (reads keep
  merging the pending overlay) until the recall flush actually clears it.
  Entries are refcounted (`drainEntry.n`), so a root with several concurrent
  in-flight recalls stays draining until the *last* one finishes, regardless
  of completion order. An op that loses the admission race parks in
  `Manager.WaitDrained` and retries once the drain ends — after a completed
  handoff the retry is refused again (grant gone) and the caller falls back
  synchronously; after a failed recall flush the grant is retained and the
  retry defers as before.
- **Admission is Coordinator-owned.** The defer-vs-forward decision is not
  made by the delegation layer's `IsDelegated` check alone — it is made inside
  `RecordOp` under the same `recordMu` that performs the durable append.
  `RecordOp` refuses with `ErrNotDelegated` when the path is not (still)
  write-delegated, and callers fall back to the synchronous path. This closes
  the recall/RecordOp TOCTOU: the recall's flush takes a barrier snapshot
  under the identical mutex (§7.4), so there is no window in which an op can
  be admitted for a region after the recall has already snapshotted it.
- **Cache `IsDelegated` oracle** — the cache layer consults this to decide
  whether to suppress `GetAttrIfChanged` during Unverified windows.

### 6.3 Corner cases (Phase 1)

| Case | Handling |
|---|---|
| Recall timeout | Server drops the delegation (no deferred data to lose); holder loses skip-revalidation and resumes revalidating |
| Cross-subtree rename/link | Forced synchronous; arbitrated against all involved subtrees; path lock-ordering (canonical order) prevents deadlock |
| Cache-invalidate on recall | Holder MUST invalidate read cache for affected paths before sending RecallAck — drop-without-invalidate is a stale-read bug |
| Recall coalescing | One recall per region at a time; additional contenders queue on the in-flight handoff |
| Self-access | Never recalls its own delegation; cooldown only triggers on a recall event |
| Draining a recalled root (Phase 2) | Write admission stops (`IsWriteDelegated` false) the instant the recall starts; reads keep merging the overlay (`IsDelegated` true) until the flush clears it. Refcounted across concurrent recalls for the same root — stays draining until the last one finishes. Racing ops — including the coalescer's `Drain` — park in `WaitDrained` and re-decide in a loop; each refusal is resolved from one atomic admission snapshot (`AdmissionState`): not-delegated + not-draining (grant gone — only a SUCCESSFUL recall flush drops it — so the handoff is complete) falls back synchronously; still-draining parks again; delegated but no longer draining (a drain that ended with the grant retained, e.g. a failed recall flush) re-defers rather than falling back — two separate oracle reads could misread that state as wire-safe while the retained deferred ops still sit in the WAL. Nothing wire-writes mid-drain: a synchronous write issued then would race the in-flight recall `Apply` stream carrying older deferred writes for the same path, and the server serializes the two arbitrarily (lost update) |
| Synthetic-handle lifecycle across flush/recall (Phase 2) | A synthetic (overlay-created) handle whose node was flushed away or recalled still has an open fd from the caller's point of view. Routing key: "does the overlay still fully own the node" (not tombstoned, not base-delta). If yes, reads/writes serve purely from the overlay. If no, reads go through a transient inner handle merged with any still-pending bytes (`readThrough`), and writes go through a transient inner handle after a completed handoff (`writeThrough`) |
| Rename of a delegated path (Phase 2) | Deferred via the WAL ONLY when the source is a full overlay-create node — keeps the atomic `create tmp → rename over` pattern fast. The ownership decision is made by `RecordOp` itself, under `recordMu`, atomically with the append (`ErrNotOwned` otherwise): an unlocked pre-check could race a concurrent flush clearing the node between decision and append, leaving a rename that tombstones the source and synthesizes nothing. A non-owned source cannot be re-homed by the overlay, so it renames synchronously against inner: an admission barrier (`BeginDrain`, the same refcounted entries recalls use) over both endpoints covers the flush-then-rename compound, and any pending state touching either endpoint's subtree is flushed first. This closes the stranding races; open handles follow the rename (§7.7 gap d) |
| Open handles vs deferred renames/unlinks | Deferred renames and unlinks never reach the cache and transport layers, whose open handles track their file's path (`LivePath`). The WAL announces each one to them (`backend.DeferredNamespaceListener`), so their handles follow the file, or detach when the name now means nothing or another file. A detached coalescing handle flushes to its own server fd instead of recording a write by name. Opens and creates resolve their path and register the new handle under a read lock that renames and unlinks take exclusively, so a handle cannot be registered just too late to follow a racing rename or unlink; an open whose name a racing deferred op tombstoned gets ENOENT instead of the server's stale object. Without these, concurrent churn recorded writes under freed or reused names: silent overwrites of an unrelated file, or replay halts that quarantined the paths (#279) |
| Hard-linked files | Pending state is keyed by path, so a change deferred through one name would be invisible through another name of the same file. Mutations of a pre-existing file with `nlink > 1` (truncate/chmod/utimes via `SetAttr`, xattr set/remove, and coalesced writes reaching `Drain`) are never deferred: the path is settled, then the op goes to the server synchronously. The client cannot create hard links, so overlay-created files always have a single name (#267) |

---

## 7. Phase 2 (shipped): WAL + write batching

Phase 2 adds the on-disk Write-Ahead Log that converts Phase 1's provable
isolation into a write-speed win. Under a held delegation, mutating ops defer
into the WAL and flush in pipelined batches via a single `Apply` streaming RPC,
collapsing the per-file `open→write→close` RTT that dominates small-file WAN
workloads.

### 7.1 The overlay model — WAL + pending overlay (read-your-own-writes)

Two co-managed structures, kept consistent in one step on every deferred op:

- **WAL** (`pkg/client/backend/wal/`) — the on-disk, ordered, sequence-numbered
  op-log per `(identity, volume)`. The **single source of truth for un-flushed
  state.** Backed by bbolt (already a dependency via the cache persist tier).
  Survives client-process restart.
- **Pending overlay** — an in-memory, `memfs`-shaped tree (path→pending node,
  **including tombstones** for deferred `unlink`/`rename`), rebuilt by scanning
  the WAL on startup.

Reads are served as **`server-acked base ⊕ pending overlay`**. The existing
two-tier cache accelerates the *base*; it never holds the only copy of pending
state — un-flushed state is never only in the evictable cache (this avoids the
dual-write / eviction hole). Byte-range reads of a partially-flushed file overlay
pending bytes over base bytes.

**This is correct precisely because of the delegation.** The client is provably
alone under the subtree, so the local view (base ⊕ pending) is authoritative; no
remote writer can change it without a recall first.

The WAL+overlay layer sits **outer of the cache** in the backend chain (a new
`posWAL` slot between `posObserver` and `posCache`). The cache holds only the
`base`; the overlay is the single source of truth for un-flushed state. The cache
has no write-through obligation toward pending state.

### 7.2 Handle-layer seam

Per-fd write state (`WriteCoalescer`) was lifted off the transport's
`grpcFileHandle` into a composable per-fd **`walHandle`** at the `posWritePath`
slot. The `walHandle` wraps the transport handle, participates in the `Unwrap()`
walk (so the transport resolves the leaf fd), and provides a drain seam the WAL
can target.

Two complementary tiers remain:
- **Coalescer** batches *bytes within one file*.
- **WAL** batches *ops across files*.

On the **delegated path**, the coalescer's drain target becomes "append a
write-op to the WAL" instead of `WriteAndFlush`-to-wire; `close`/`create`/
`rename`/`unlink`/metadata likewise defer into the WAL and update the overlay.
On the **un-delegated path** (no active delegation, or after recall/denial), the
coalescer drains synchronously via `WriteAndFlush` as today — the WAL activates
only when `IsDelegated` is true.

### 7.3 Sequence, generation, and replay (corruption-critical core)

Three durable concepts:

- **`seq`** — client-assigned, monotone per `(identity, volume)` (one seq space
  even across two disjoint delegations on the volume). Orders the WAL; drives
  dedup. Carried in the `WalOp` envelope.
- **`gen`** — the server stamps a generation on each granted delegation; the
  grant returns it. The client tags every WAL op with the gen it was deferred
  under. This is the fence, and it is live end-to-end: the `Manager` retains
  `DelegationGrant.Gen` per grant, `RecordOp` stamps it on every deferred op
  atomically with the durable append (§6.2), and the server's revoked-gen
  fence therefore actually rejects a stale replay rather than being dead
  wiring. Covered by an e2e test: a stale replay after an `ErrNoStream`
  handoff halts with `FS_ESTALE` and loss reason `"gen-fenced"`.
- **Watermark** — server-durable per `(identity, volume)`: the highest seq
  durably applied. Replay of any op `seq ≤ watermark` is a no-op (dedup).
  Stored **alongside the revoked-gen set in one store** — if they diverge,
  fencing breaks.

**`WatermarkStore` interface + bbolt default (`pkg/server/watermark/`):** stores
`{watermark, revoked_gens}` per `(identity, volume)`. The interface is injected
as an option of `server.Start` (`WithWatermarkStore`).
The default impl is embedded bbolt (self-contained OSS binary; file on the
server's local disk or a persistent volume; restart-safe). An embedding
application can inject a centralized (e.g. Postgres) impl through the same
Option without forking; single-node is sufficient today.

**Flush = a pipelined batch with one commit point.** A flush is a
**client-streaming RPC**: `RpcFs.Apply(stream WalOp) returns (ApplyAck)`. The
`WalOp` message is a `oneof` over the existing mutating request messages
(Create/Write/Mkdir/Rmdir/Rename/Unlink/Symlink/SetAttr/SetXAttr/RemoveXAttr
plus path-based WriteOp and ReleaseOp) **with `seq` and `gen` added**. The client
fire-hoses the batch, then half-closes; the server:

1. Applies each op **in seq order**, dispatching to shared helpers (`applyop.go`)
   that the unary handlers also call (no logic duplication).
2. Per op, in order: `seq ≤ watermark` → skip (dedup); `gen` revoked → reject
   (fenced — the fence outranks contention, since a fenced op belongs to a
   handoff that already completed). The revoked set is re-read whenever the
   arbiter's fence epoch moves, so a gen fenced *while* the stream applies
   stops it at its next op. Each op is applied bound to its own caller (a
   change of uid/gid within the batch re-binds the identity), and the
   watermark is checkpointed every 256 ops and best-effort when the stream
   breaks, so a cut-off batch is not replayed from its start. Otherwise **arbitrate the op's path(s) against
   FOREIGN delegations** (a rename arbitrates both endpoints), exactly like
   the unary mutating handlers. Normally this is a self-access no-op — a
   flushing client is applying into its own delegation — but it catches the
   abnormal paths: a stale startup replay into a region since delegated to
   someone else, or ops recorded during a recall race. A recall failure here
   halts the op with `FS_EAGAIN`, a transient ordered halt (see "Error
   mid-batch" below), not a permanent one. Otherwise apply + advance the
   in-memory watermark.
3. At stream end: **persist the watermark to the store, then return
   `ApplyAck{watermark}`**.

The **persist-before-ack invariant**: the client only drops WAL entries ≤ the
*acked* watermark; the server only acks what it durably recorded. **One RTT for
the whole batch** — the WAN win — with no per-op durable write.

**Replay on reconnect:** when a session resumes, the client re-streams its WAL
via `Apply`. Correctness and dedup come from the server's durable seq-watermark;
the server skips ops it has already applied regardless of which seq the client
starts from.

**Error mid-batch (ordered halt):** the WAL is one ordered seq-space, so the
server halts at first failure. `ApplyAck` carries `{committed_watermark,
failed_seq, fserr}`. Permanent failures (ENOSPC/EACCES/EIO) truncate the log's
committed prefix (seq ≤ `committed_watermark`), rebuild the overlay from the
surviving in-flight ops (seq beyond the sent batch), and discard the lost tail
(seq ≥ `failed_seq`) with the loud-loss log (§7.6) — the client does **not**
mark the subtree EIO or auto-release the delegation; the grant is retained and
ordinary deferral resumes for the rest of the subtree. (Releasing a
delegation is specifically what a *recall* handoff does, and only after its
own flush succeeds — §7.4.) **Transient (EAGAIN) → not a loss event.** The
committed prefix (seq ≤ `committed_watermark`) commits as above, but the
failed tail (seq ≥ `failed_seq`) is **retained** in the log and the overlay —
no truncation, no loud-loss log — for the next flush trigger (interval,
`fsync`, or recall) to retry from `committed_watermark + 1`. This is what the
design always specified for transient halts; an earlier build discarded the
tail on every ordered halt, transient or not. The WAL layer now branches on
`fserr` — `FS_EAGAIN` retains, anything else discards with the loud-loss log
above.

**Generation lifecycle + GC:** the server durably records a revoked gen in the
`WatermarkStore` *before* serving the contender on handoff. Revoked-gens are
bounded: a gen may be GC'd once `(identity, volume)`'s watermark passes the gen's
max seq, or after a TTL ≥ the max plausible reconnect window.

### 7.4 Recall-flush integration

On `Recall{root}` the holder (`Manager.OnRecall` → `Coordinator.FlushForRecall`):

1. Marks `root` **draining** (§6.2/§6.3) — write admission for the region
   stops before anything else happens.
2. **Takes one barrier snapshot** of the pending WAL prefix under the same
   `recordMu` that `RecordOp` uses for its admission check + append, then
   **flushes it in a single bounded flush** through the snapshot's max seq
   and waits for the watermark ack. (A large snapshot may itself be chunked
   into multiple bounded `Apply` streams — §7.3's `maxApplyOps`/`maxApplyBytes`
   — but it is still one flush of one snapshot, not repeated re-snapshotting.)
   This is a single flush, not a loop-until-empty: ops admitted for *other*,
   non-draining regions after the snapshot is taken are deliberately left
   deferred, so unrelated write traffic cannot stall the handoff indefinitely.
3. Clears the overlay for that subtree and drops the delegation.
4. Sends `RecallAck{done=true}`. (If the flush in step 2 failed instead, none
   of this happens — see "Recall-flush failure" below for the abort path.)

The server's handoff barrier now means *"the holder's WAL for this region is
durably applied"* — so when the contender is unblocked it sees the holder's
deferred writes.

**Contiguous-prefix flush:** the WAL is one ordered seq-space, and the watermark
is a single monotone value, so a non-contiguous subset cannot be applied. Recall
flushes the contiguous prefix up to the last op touching the recalled delegation.
It may incidentally flush another live delegation's earlier ops (harmless —
independent, server-bound anyway); that delegation keeps its post-prefix ops
deferred.

**Recall-flush failure — what actually ships.** A permanent apply failure
during a recall flush does **not** poison the holder's subtree with EIO. It
follows the same ordered-halt path as any other flush (§7.6): the lost tail is
discarded with the loud-loss log, but the **grant is retained** — the client
does not drop its delegation or clear the overlay on a failed flush. The
recall loop sends an explicit **abort `RecallAck{done=false, fserr}`** (§6.2)
instead of a clean `RecallAck{done=true}` — the server fails the handoff
**immediately** on the abort ack rather than waiting out the recall timeout
(the contender stays blocked or gets `EAGAIN` either way; the abort ack just
removes the dead wait). The *next* recall attempt retries the flush from where
the log now stands. This is self-healing and fail-closed (a contender never
observes a torn handoff), and there is no EIO poisoning of the holder's
subtree — an important correction from an earlier draft of this document.

One nuance on loss attribution: if a *concurrent* interval (or size-cap, or
fsync) flush suffers the ordered halt for the same or an overlapping prefix
while the recall flush is waiting on `flushMu`, the loss is attributed to
reason `"apply-failure"` — the reason `Flush` always passes to `processAck` —
rather than `"recall-flush-failure"`, since `FlushForRecall` calls the same
`Flush` path as every other trigger and does not distinguish the caller in the
loss reason it reports.

### 7.5 Flush triggers

| Trigger | Behavior |
|---|---|
| `fsync`/`fdatasync` | Hard barrier — flush the prefix covering that file, synchronous, returns the real error (the truth-point), **then make it durable on the server's disk**. This flushes pending WAL state for **any handle type** — synthetic (overlay-created) or transport-backed — whenever the file's path has pending overlay state (`coord.Has(path)`), not only synthetic handles. A flush alone only reaches the server's page cache (`Apply` writes and closes, it never fsyncs), so after it the server fsyncs the file: by path (`FsyncPath` RPC) for a synthetic handle — even when the WAL was already empty, since a background flush may have applied the data moments earlier — and through the existing fd `Fsync` for a transport-backed handle (it syncs the inode, whichever fd wrote the data). Before these fixes, `fsync` could return `FS_OK` with the data only in `wal.db`, or only in the server's page cache. |
| `fsync` on a directory | `FsyncPath` on the directory, after a full WAL flush, so the creates, renames and unlinks deferred beneath it are applied and then made durable. (Without write caching the FUSE node sends `FsyncPath` directly; before, `fsync(dir)` failed with `ENOTSUP` on Linux and silently did nothing on macOS.) |
| Recall | Flush the contiguous prefix for the recalled delegation before `RecallAck` (§7.4). |
| Size cap | WAL bytes/ops over threshold → flush; backpressure — when full, the next deferred op blocks on a drain (bounds memory; degrades toward synchronous under slow WAN; never OOMs). |
| Interval | Periodic background flush — bounds the un-`fsync`'d loss window in wall-clock time. |
| Release / unmount | Flush all, then release. |

**Loss-window is a knob.** Interval (time) + size (bytes) bound the machine-death
loss window, configurable like the cache TTLs. `fsync`'d data is never in the
window.

### 7.6 Loud data-loss logging (§5.1)

Deferral makes data loss asynchronous and potentially silent; the **loud,
file-naming log is the required mitigation** that makes any loss auditable and
hand-recoverable. On any event that discards un-flushed WAL data, the client
emits an **ERROR-level** `log.Log` that **enumerates the affected file paths**
(not a count, the actual paths), plus the cause, the seq range, and the
`(identity, volume)` / delegation. A `WalDataLost` metric (events counter +
files-lost counter) accompanies the log so the loss is alertable.

Events that emit this log:

| Event | Logged detail |
|---|---|
| Permanent apply-failure (ordered halt) | The failed op's path + `fserr` + seq, and every still-deferred path after it (stuck behind the halt, discarded when the lost tail is truncated) |
| Gen-fence discard on replay | Every fenced path + the revoked gen + seq range |
| Recall-window flush failure | Surfaces as `"apply-failure"` — `FlushForRecall` routes through the same `Flush`/`processAck` path as every other trigger and does not distinguish the caller in the loss reason (§7.4). The logged detail is the ordered-halt row above: the failed op's path + `fserr` + seq, and every still-deferred path behind the halt |
| WAL unreadable on startup (corrupt persist tier) | The WAL file + any entries recoverable enough to name |
| Corrupt WAL entry (unmarshal failure) | A single `wal.db` entry that fails to unmarshal is skipped with an **ERROR** log naming its `seq` — its payload is unrecoverable, so there is nothing else to name. This is a per-entry skip inside `Replay`/`Prefix`, not a whole-log failure: one bad record no longer wedges every flush path (interval, fsync, recall) the way an unhandled unmarshal error previously would have. Any knock-on failure (e.g. a write whose create was the lost entry) surfaces separately through the ordered-halt + loud-loss path above |

**Honest limit — machine-death loss is server-side and region-level only.** When
the client machine dies, its WAL dies with it; no client-side enumeration is
possible. The server logs (ERROR) that a reaped/fenced session's region was
handed off with un-acked WAL, but it cannot name the lost files (it never
received them).

### 7.7 Known gaps / follow-ups

> **Operational requirement — upgrade order for the `RecallAck` abort change.**
> The wire change in §6.2 (`RecallAck` gains `done`/`fserr`) is asymmetrically
> safe, and there is no capability negotiation by design (§9) to protect the
> dangerous direction:
>
> - **SAFE: new server, old client.** An old client only ever sends
>   `RecallAck{done=true}` — it has no `fserr`/abort concept. A failed flush on
>   an old client just falls back to the pre-abort behavior: the old client
>   sends nothing, the server's recall timeout expires, the handoff fails.
>   Worst case is the slower pre-abort failure mode, not corruption.
> - **DANGEROUS: new client, old server.** An old server does not read the
>   `done` field — it treats *any* received `RecallAck` as a clean, completed
>   handoff. A new client's abort ack (`done=false`, flush failed, grant
>   retained) is misread by an old server as "handoff complete": the server
>   unblocks the contender against a region the holder never actually flushed
>   — a silent false-clean handoff, exactly the corruption class this feature
>   exists to prevent.
>
> **Rule for v-next: upgrade servers before clients.** This is not a generic
> no-backwards-compatibility footnote — it is the specific operational
> ordering that keeps the abort-ack fix from reintroducing the bug it fixes.

These are correct-by-construction in the shipped implementation but are not yet
optimized or fully signaled:

**(a) Resume-watermark optimization unwired.** The replay protocol is
specified to resume from `watermark+1` by fetching the server's durable watermark
on session resume. The `SetVolume` call is not wired in the mount path, so the
client sends an empty Volume on resume — the server returns a zero watermark and
the client replays from seq 0. The server-side dedup (`seq ≤ watermark` → skip)
makes this **correct and data-safe**; it just re-streams more ops than necessary.
Wiring the resume-watermark is a follow-up optimization. **Scheduled:** the
flush-robustness follow-up PR wires the resume watermark into the mount path.

**(b) Per-op caller fidelity for non-squash mapping modes.** WAL ops carry a
mount-level `Caller` (the principal that established the mount). This is correct
for squash mode (the default — all ops map to one identity). For `passthrough` and
`system` mapping modes, where the per-op caller matters for identity resolution,
the WAL caller may not reflect the original caller's identity. Per-op caller
fidelity for non-squash modes is a follow-up. (Unchanged by this hardening pass.)

**(c) CLOSED — `RecallAck` abort signalling shipped.** Previously: when a
recall-flush failed, the client sent no `RecallAck` and the server relied on
the recall **timeout** to fail the handoff. `RecallAck` now carries
`done`/`fserr` (§6.2); a failed recall-flush sends an explicit abort ack
(`done=false`) and the server fails the handoff immediately (§7.4) instead of
waiting out the timeout. Retained here (marked closed, not deleted) so the
lettering of gap (d) below doesn't shift. See the mixed-version upgrade-order
note at the top of this section — the fix is asymmetrically safe and requires
upgrading servers before clients.

**(d) Path-capture on open handles — closed.** WAL ops are path-addressed, and
an fd opened before a rename used to keep recording under the moved-away path
(a later flush ENOENTed it: ordered-halt loss). Each layer that keys work by
path (transport, cache, WAL) now holds an open handle's *current* path
(`backend.LivePath`, moved by every successful rename in that layer); a handle
whose file was unlinked or replaced while open, or renamed by another client, is
*detached* — its path is only a hint where the server may find the file after a
restart; it bypasses the cache and the log, and (for an
overlay-created file) fails further I/O with `ESTALE` instead of writing into
whatever now has the name. Related ordering rule: a handle that streams bytes
straight to the server (a big write, a coalescer overflow) first applies the
file's pending WAL state (`WireGate.BeforeWire`), and a server-side fd op
(`fallocate`, `lseek`, `copy_file_range`) first drains the handle's buffered
writes and settles the file's pending state; on an overlay-created file it
runs on a transient handle of the materialised file.

**(e) Read-recall is unconditional, not dirty-holder-gated.** §3's read-recall
rule recalls on every foreign read into a delegated subtree, regardless of
whether the holder actually has unflushed WAL state for that region — the
server has no cheap way to know at arbitration time. A piggybacked
`has_pending` hint on the delegation grant (refreshed as the holder's WAL
drains, e.g. on flush completion) would let the arbiter skip the recall when
the holder is provably clean, cutting the cost of read-heavy contention on
subtrees that are mostly idle. Not implemented; a performance follow-up, not a
correctness gap — the current behavior is conservative-safe (§9).

**(f) Nested-recall timeout budget.** A recall-triggered flush that itself
contends with a third holder's delegation triggers a nested recall, and that
inner recall runs inside the OUTER recall's timeout window: the chain
converges (each hop strictly shrinks the set of dirty holders), but under
chained contention the outer contender can burn an extra timeout+retry cycle
before the region is clean. Accepted cost; no correctness impact (every hop is
the same fail-closed barrier).

---

## 8. Data-safety summary

| Scenario | Phase 1 | Phase 2 |
|---|---|---|
| `fsync`/`fdatasync` | Durable before return, always | Durable before return, always — on the server's disk, not only applied: true for synthetic handles (WAL flush + `FsyncPath`) and for transport-backed handles with a pending WAL tail (§7.5) |
| Remote contention | Recall flushes → coherent, no loss | Recall flushes WAL prefix → coherent, no loss |
| Client process dies, machine lives | No deferred data; close already durable | The next mount replays wal.db (bounded batches) and reclaims its grants (same gen); server-side dedup skips what already landed. wal.db is group-committed (`wal.commit_delay`, default 50 ms; always before an fsync, a flush or an unmount), so at most the last window of un-fsynced writes is lost — a suffix, never a hole |
| Client cut off / asleep, nobody else writes | No deferred data; no loss | Grant stays dormant (up to `dormant_ttl`, 7 d); on return the client reclaims it and flushes → zero loss |
| Client cut off, another client writes the region | No deferred data; no loss | The newcomer waits `reclaim_wait` (30 s) for a reclaim, then fences the absent holder: the holder's un-flushed ops are not applied — they are quarantined (`gmountie wal status`), never a silent overwrite of the newer data |
| Server restart (graceful or crash) | No deferred data; no loss | Grant table persisted; holders reclaim on reconnect (hello) → zero loss |
| The server permanently refuses a deferred write (e.g. its directory was removed) | n/a | Quarantined with its data (`gmountie wal status`), its paths go synchronous, the rest flushes → nothing silently dropped |
| Machine death (never comes back) | No deferred data; no loss | Its un-flushed WAL is lost — same as local-FS power loss; its grant is fenced on contention or after `dormant_ttl` |

---

## 9. What this intentionally does not do

- **Volume-level locking (RWO lease).** Rejected: a single writer *locking*
  the whole volume conflicts with the "mount anywhere, multi-client" identity.
  The `exclusive` policy grants the whole volume, but only while nobody else is
  mounted, and gives it up by recall the moment someone shows up.
- **Per-file delegation.** One grant per file = one RTT per file on acquisition;
  the RTT problem is not solved. Per-file delegation may return as a refinement
  for isolated contention on individual existing files.
- **Read-only-many (ROX) leases.** Out of scope; a later addition once the write
  delegation machinery is proven.
- **Mount-time negotiation.** No capability handshake. The client piggybacks
  delegation requests; a server that does not support them ignores the field.
- **Multi-replica HA for the watermark store.** Designed-for via the
  `WatermarkStore` interface and `WithWatermarkStore` option seam; an embedder
  supplies a shared impl, the OSS default (bbolt) is single-node.

---

## 10. Single-writer mode (2026-12)

### 10.1 Why

After Phase 2 the open defects clustered around one root cause — **grant
lifetime was tied to the server session, not to the client's WAL** — plus
unbounded resource use: a disconnect past the grace period or any server
restart revoked the holder's gen (its later flushes fenced, its cache still
trusting the dead grant); the grant table lived only in memory (a crash let a
second writer proceed with no recall, and the old holder's replay later
overwrote it); startup replay was one unbounded Apply stream (server OOM); no
caps, no flush deadlines.

The realistic use case is **one writer** — a laptop or workstation mounting a
home server over the internet — with occasional read-only or rarely-writing
peers. It needs the WAN metadata win and must be correct across sleep,
disconnects and server restarts; fine-grained multi-writer coherence is kept
for later, not removed.

### 10.2 Policies

One wire protocol and one client WAL; the server's grant policy is pluggable:

```
server.delegation.policy: off | exclusive | subtree     (default: off)
client wal.enabled:       false | true                  (default: false)
```

- **off** — no grants, no arbitration on any RPC, no watermark DB; `Apply`
  and `Recall` are refused (`FailedPrecondition`) and WAL clients write
  through.
- **exclusive** — whole-volume grants (wire root `.`) to a **sole** writer:
  refused while another session is subscribed to the volume (every mount
  holds one Subscribe stream; writers are counted per mount, not per
  principal). A newcomer's first RPC recalls the holder through the normal
  arbitration path.
- **subtree** — the per-subtree arbitration of §§2–7, experimental, still
  compiled in and covered by the unit tests and the torture harness.

### 10.3 Grant lifetime

A grant belongs to the client's **WAL identity** `(principal, volume,
wal_epoch)`; see "Grant lifetime" in §6.2 for the mechanics — persisted
table, dormant on reap, reclaim by hello / request / Apply, contention waits
`reclaim_wait` then fences, clean unmount releases, `dormant_ttl` bound.
Deviations from the approved design: no `reclaim_gen` / `reclaimed` wire
fields (`wal_epoch` already identifies one `wal.db`); the client's
"unconfirmed" state is replaced by the server's answer to the hello (`held_gens`)
plus a 10 s hello grace for a not-yet-introduced session of the holder's
principal.

### 10.4 Bounded resources

- `wal.max_pending_ops` (10000) / `wal.max_pending_bytes` (64 MiB): at the
  cap a write waits for a drain flush and fails `EIO` when the server takes
  nothing for `wal.flush_timeout` (60 s). It does **not** fall back to a synchronous op:
  that could reach the server ahead of the same path's older pending ops,
  which would then overwrite it on replay.
- Startup replay and every flush go through bounded Apply batches. Each may
  take `flush_timeout` plus the time of its bytes at 32 KiB/s, and their size
  follows the speed of the line (`applyBatch`); a flush as a whole has no limit
  while it makes progress. The log tracks pending ops / bytes /
  last seq instead of being scanned per fsync, tick or write.
- The server chart requires `statePersistence.enabled` with a policy set.
- **Refused ops are quarantined, not discarded (D8).** On a permanent ordered
  halt (any `FsError` but the `ESTALE` fence and the transient `EAGAIN`), the
  refused op and every queued op touching its paths move from `wal.db` to
  `<cache>/<volume>/wal-quarantine.jsonl` (durable, with their data); the
  rest of the log keeps flushing in the same flush. The quarantined paths are
  *poisoned*: `RecordOp` refuses to defer under them (`ErrNotDelegated`), so
  the client writes them synchronously and the server's verdict reaches the
  application. `gmountie wal status <volume>` lists the quarantine;
  `--clear` drops it (remount to lift the poison). A **fenced** replay
  (`ESTALE`: another client legitimately took the region over) is not applied
  either, but its ops — every op under the fenced gen — are quarantined too
  (reason `fenced`) rather than discarded, so the user can recover the work
  nobody else touched; the dead grant is dropped (`Manager.Fenced`).
- **A quarantined op is reported once per path** (`wal/refusals.go`), like a failed
  kernel writeback: by the next `fsync`, `close` or rename of the path, or by the
  `fsync` of a directory above it. A rename whose source was refused fails, so a broken
  file never replaces a good one.
- **A full client disk strands nothing.** Ops that can't be committed to `wal.db` stay in
  memory, new ones are refused, and a flush sends both kinds. Since the server can then be
  ahead of the log, the sequence jumps by `seqGap` at each start; a reused number would be
  dropped there as a duplicate. If the quarantine can't be written, the refused ops stay in
  the log and block it until there is room.
- **A server that dies mid-batch gets ops again that it applied but did not record.** The
  client marks them `maybe_applied`, and `superseded` where a later one of them removed or
  renamed the path. A repeated create empties the file it finds; a repeated op whose path is
  gone is skipped only if a later op explains that, else it is refused as usual and its data
  kept. Some orders would still end in the wrong file (`rename a b`, a new `a`, crash: the
  repeated rename moves the new `a`), so the server records its progress before or after
  those ops (`replayGuard`).
- **Locks on a deferred file** are taken on a server handle that is opened at the first lock
  and closed with the file (`syntheticHandle.locks`). The same handle serves the file if its
  name is unlinked or replaced after a flush, while it is still open.
- **A flush between a file's create and its rename** keeps the overlay node of the new name
  (`Overlay.Reset`), so a save by rename never shows the old content.

### 10.5 Proof gate

`test/e2e/torture` is the release gate: seeded random op streams on one or two
real FUSE mounts, checked against an in-memory model (every mount's view, the
peer's convergence after every op, the server's disk at the end), plus server
crash / graceful restarts and the reclaim scenarios (holder returns inside /
after the window, contender while the holder is away). All scenarios run in CI;
failures print a replayable seed. It found — and these PRs fixed — stale-cache
races in the default-on cache, overlay read-your-own-writes bugs, a shutdown
that revoked every client's gen, and the stale-session recovery bugs behind
most "server restart" failures.

### 10.6 Owner decisions (2026-12-03)

1. `reclaim_wait` = 30 s, `dormant_ttl` = 7 d (configurable).
2. Writers are counted per mount (session), not per principal: two mounts by
   the same user are two writers — the second triggers a recall.
3. `subtree` stays compiled in, gated by the policy, and keeps running in CI
   and the torture harness.
