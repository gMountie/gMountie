# Write caching: a supported single-writer mode, keeping multi-client for later

**Status:** proposal (2026-12-03), awaiting owner approval. Nothing implemented.
**Context:** the 2026-12-03 review (`review-out/2026-12-03-standard.md` §4). `wal.enabled` is
default-OFF and must stay off until this lands and passes the torture gate (§6).

## 1. Problem

The WAL + subtree delegation path was built for full multi-client coherence
(per-subtree grants, exclusions, cooldowns, contender recall on reads and
writes). After #181/#182 the remaining defects cluster around one root cause —
**grant lifetime is tied to the server session, not to the client's WAL** — plus
unbounded resource use:

| # | Defect | Effect |
|---|---|---|
| N1 | Client never drops a grant on session re-create / boot-epoch change / recall-stream reopen; server revokes the gen on every reap (grace expiry, graceful shutdown) | after any >60 s disconnect or server restart every later flush in the subtree is fenced → loud loss loop until remount; the cache oracle keeps skipping revalidation → silent stale reads |
| N1c | Server grant table is in memory | server crash → table lost → a second writer proceeds with no recall → the old holder later flushes over it: **silent lost update** |
| N2 | Startup replay carries the dead session's gen | crash recovery discards its own data unless it wins two races |
| N3 | A brief Recall-stream drop with a contender present = machine death | live holder fenced |
| 6/7/8/11 | No caps, unchunked Replay, no flush deadlines, full-log scans | client/server OOM on a crash backlog; wedged flushes |
| D8 | Permanent Apply failure discards the queue tail | data loss by design, undocumented |

The realistic post-cloud use case is **one writer** (a laptop or workstation
mounting a home server over the internet), occasionally with read-only or
rarely-writing peers. That case needs the WAN metadata win (5–56× on
create-heavy workloads at 1–20 ms RTT) and must be *correct across sleep,
disconnects and server restarts*. Fine-grained multi-writer coherence is not
needed now — but the owner wants to keep it for the future.

## 2. Decision

Keep ONE wire protocol and ONE client WAL; make the server's grant policy
pluggable, and fix grant lifetime in the shared core.

```
server.delegation.policy: off | exclusive | subtree     (default: off)
client wal.enabled:       false | true                  (default: false)
```

- **off** — no grants, no arbitration on any RPC, no watermark DB opened.
  The server-side kill switch that does not exist today (WAL/delegation
  surface is currently always on server-side).
- **exclusive** (the supported mode) — whole-volume grants to a *sole*
  writer; one coarse recall when anyone else shows up. §3.
- **subtree** — today's per-subtree recall arbitration, kept behind the flag,
  labelled experimental, still covered by unit tests + the torture harness.

The wire protocol already expresses both: `DelegationRequest{root, wal_epoch}`
/ `DelegationGrant{granted_root, excluded_paths, gen}` / `Recall` / `Apply`.
Exclusive is "granted_root = volume root, excluded_paths = ∅", so **no proto
change is needed for the policy split** (§4 adds two fields for reclaim).

## 3. Exclusive policy semantics

1. **Grant.** A `DelegationRequest` is granted for the whole volume iff no
   *other* session is active on the volume. "Active" = holds an attached
   Subscribe stream for the volume (every mount opens exactly one), or has
   issued an RPC on the volume within the last grace period. Otherwise deny
   with `retry_after_ms`.
2. **Contention.** The first RPC of a foreign session on a volume with an
   exclusive grant (read OR write, plus Subscribe registration) triggers one
   whole-volume recall of the holder and waits for its ack (the #182
   machinery with root = volume root). After a recall, no new grant is issued
   while >1 session is active; the cooldown table is unused.
3. **Read path.** Reads by the holder skip revalidation (oracle = whole
   volume). Reads by others never coexist with a live grant (2), so no
   per-path arbitration, containment walk or exclusion list is needed.

What this removes from the hot path vs `subtree`: per-path `ownerOf`
containment walks on every RPC, excluded-path carving, cooldown, coalesced
contenders. What it keeps: Apply + dedup watermark, gen fence, Recall stream.

## 4. Grant lifetime (shared core — fixes N1, N1c, N2, N3)

Key change: **a grant belongs to `(principal, volume, wal_epoch)`, not to a
session.** Sessions come and go; the WAL identity is what holds data.

Server:
- Persist the grant table in the watermark store (bbolt; already per
  volume, already fsynced on gen allocation) — `{volume → epoch, gen, root,
  principal, granted_at}`. A server restart reloads it (fixes N1c: a
  contender after a crash triggers a recall/fence instead of proceeding).
- Session reap (grace expiry, shutdown) **detaches** the grant from the
  session; it does **not** revoke the gen. A detached grant is *dormant*.
- A dormant grant is **reclaimed** when a session presents the same
  `(principal, volume, wal_epoch)` in a `DelegationRequest` with
  `reclaim_gen = <its gen>` (new field `DelegationRequest.reclaim_gen = 3`):
  server re-binds it to the new session and returns the **same gen**. Replay
  of pre-crash ops is then accepted (fixes N2).
- A contender against a dormant (or stream-less, N3) grant: the server waits
  up to `delegation.reclaim_wait` (default 30 s) for the holder to reattach;
  if it does not, **revoke the gen (persist-before-handoff, as today)** and
  proceed. The holder's later replay is fenced — loud, logged, metered
  (`gmountie_wal_data_lost_total` on the client) — never silent.
- `delegation.dormant_ttl` (default 7 d): a dormant grant nobody contends
  for simply persists; after the TTL it is revoked so the table is bounded.

Client:
- On session re-create, boot-epoch change, or Recall-stream reopen, the
  Manager marks every grant **unconfirmed**: the cache oracle stops trusting
  it (revalidation resumes), recording of new deferred ops pauses (writes go
  synchronous), and the next mutating RPC carries
  `DelegationRequest{root, wal_epoch, reclaim_gen}`.
- Reply `gen == reclaim_gen` → confirmed; resume deferral, then flush the
  backlog (StartupReplay included). Reply with a different/no gen → the
  server fenced us: surface the loss loudly, drop the grant, re-request.
- `DelegationGrant.reclaimed = 5` (new field) distinguishes "reclaimed" from
  "fresh grant" for logging/metrics.

## 5. Bounded resources (the never-started PR3 of the 2026-07-02 plan)

- Wire the existing (dead) `WithCapOps` backpressure option to new config
  keys `wal.max_pending_ops` (default 10 000) and `wal.max_pending_bytes`
  (64 MiB); at the cap, `RecordOp` blocks with a deadline then falls back to
  a synchronous op (never unbounded memory).
- Chunk `Replay`/`StartupReplay` through the same bounded Apply streams as
  Flush (a736d8c) — fixes the server OOM on a crash backlog.
- Deadlines on every flush context (`wal.flush_timeout`, default 60 s);
  tracked pending counters instead of `log.Replay` scans per fsync/tick/cap.
- D8 decision: a *permanent* Apply failure **poisons the affected subtree**
  (further deferral there goes synchronous, ops already queued are kept and
  surfaced via `gmountie wal status`) instead of silently discarding the
  tail. Documented in the design doc.
- Chart: `statePersistence.enabled` becomes required when
  `server.delegation.policy != off` (render-time `fail`), fixing N4.

## 6. Proof gate (must pass before `wal.enabled` is recommended)

A reusable torture harness (`test/e2e/torture/`, FUSE, CI-runnable with a
short profile and a long nightly profile):

- Model-checked random op streams (create/write/truncate/rename/unlink/
  mkdir/fsync) from 1–2 clients against an in-memory model; final-state
  equality + per-op read-your-writes checks.
- Fault injection: client kill -9 + remount before/after grace; server
  graceful restart and kill -9; Recall-stream drop with a live holder;
  netem latency/loss; wal.db wipe; watermark.db loss.
- Runs against `policy=exclusive` (gate) and `policy=subtree` (tracked,
  allowed to fail) so the dormant mode cannot silently rot.

## 7. Plan & estimate

| Step | Content | Est. |
|---|---|---|
| 1 | `server.delegation.policy` (off/exclusive/subtree), off = no arbiter, no watermark DB; exclusive grant rule + whole-volume recall | 3–4 d |
| 2 | Grant lifetime: persisted table, dormant/reclaim, client unconfirmed state; proto `reclaim_gen`, `reclaimed` | 4–5 d |
| 3 | Bounded resources (caps, chunked replay, deadlines, counters, D8 poison) | 3–4 d |
| 4 | Torture harness + CI wiring | 4–6 d |
| 5 | Docs (fold this spec into `docs/design/delegation-recall.md`, retire `rwo-wal.md`), roadmap, changelog | 1 d |

≈ 3 weeks. One PR per step; step 4 can start in parallel with 2–3.

## 8. Open questions for the owner

1. Default `delegation.reclaim_wait` 30 s and `dormant_ttl` 7 d — acceptable?
   (Trade-off: a contender waits up to `reclaim_wait` the first time it
   touches a volume whose writer is asleep.)
2. Should `exclusive` deny grants to a second *mount of the same principal*
   (two laptops, one user)? Proposed: yes — sessions, not principals, count.
3. Keep `subtree` compiled in, or behind a build tag to keep the default
   binary smaller? Proposed: compiled in, flag-gated.
