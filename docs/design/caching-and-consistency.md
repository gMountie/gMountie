# gMountie Client Cache & Consistency Model

**Status:** Living document

This document covers the client-side cache and the consistency model that
governs its freshness. It describes the Phase 4 subsystems; the underlying
wire protocol, sessions, and reliability primitives are documented in
[Architecture & protocol](architecture.md) and are not repeated here.

> **Note on architecture.md §9:** that document deliberately lists
> "No client-side cache" and "No bidirectional RPCs from server to client"
> among the things the original protocol did not do. Both of those gaps
> are closed by the subsystems described here.

## 1. Where the cache sits

The cache is a decorator inserted into the client's backend chain at mount
time. The `FileSystemBackend` interface was introduced as the seam for
exactly this purpose:

```
       go-fuse fs.Node*        (pkg/client/fuse/gofuse/node.go)
                 ↓
       backend.FileSystemBackend   (interface)
                 ↓
     ┌────────────────────────┐
     │  cache.cachedBackend   │   ← inserted when cfg.Cache.Enabled = true
     │  (pkg/client/backend/cache/) │
     └────────────────────────┘
                 ↓
       io.BackendClient        (gRPC translator, pkg/client/backend/)
                 ↓
       gRPC wire / server
```

When `Cache.Enabled = false` (opt-out), the chain is identical to the
pre-cache architecture: every FUSE op goes directly to the gRPC translator.
The decorator is constructed once at mount time:

```go
backend := io.NewBackendClient(client, volume)
if cfg.Cache.Enabled {
    backend = cache.NewCachedBackend(backend, cache.ConfigFromClient(cfg.Cache), p, grpcClient, volume)
}
```

`p` is a `*persist.Persist` (nil when `Cache.Path` is unset or persistence
is disabled for a particular test path). `grpcClient` is the live
`proto.RpcFsClient`; a nil client disables the Subscribe goroutine (test
scenarios, offline mode).

## 2. Cache tiers

There are five logical caches. Three are persistent (attr, dir, data); two
are memory-only (negative, xattr names).

### 2.1 Attribute cache

Caches the result of `Stat` and `Lookup` — the `io.Attr` struct that
corresponds to a `fuse.Attr`. Keyed by path string. Entries carry an
`expiresAt` timestamp from insert time.

- **TTL:** 30 seconds (`cache.attr_ttl`). Subscribe push is the primary
  freshness signal. TTL is the safety net for out-of-band changes and
  emit-path bugs.
- **Population:** read-through on `Stat` miss and `Lookup` miss. Also
  populated on successful `Create` (the returned `Attr` is cached immediately).
- **Invalidation:** on local mutations (see §5), on Subscribe MUTATED /
  DELETED / RENAMED events (§4.4), and on revalidation detecting a version
  change (§4.3).
- **Persistence:** yes — gob-encoded `persistedAttr{Attr, Version, ExpiresAt,
  Negative}` in the `attr` bbolt bucket.

**Hard-linked files are cached for one second at most.** The cache is keyed by path, and a
non-directory with more than one link has other names: a write, chmod or
unlink through one of them would leave this name's entry stale. So an attr
with `Nlink > 1` (directories aside) lives for `linkedAttrTTL` (1 s), and dies
at once with any local change or pushed event on *any* path
(`invalGen.total`). That is just enough for the stats that follow a listing:
without it, `ls -l` of 300 hard-linked files took 300 round trips. Such
entries are never edited in place, nor taken from a mutation's reply. The WAL layer writes these files through
for the same reason (`multiLinked`).

**A change drops a file under every name.** The news of a change can come under
a name that the file no longer has here: written through a descriptor that was
opened before a rename, on this client or another. So events carry the file's
identity (`SubscribeEvent.ino`, `generation`; see below), and an entry also
records when it was asked for. Every change of a file, pushed or local, moves
the file's generation on (`fileGen`, `cache/filegen.go`), and an entry from before
that is a miss, in memory and on disk. No index from files to names is needed.

The FUSE adapter keeps one go-fuse inode for every name of a hard-linked
file, and a node addresses the server by a path. When the inode has several
names, it checks them against the inode number before use (`resolvedPath`),
and drops a name another client deleted or renamed something over
(`KernelNotifier`). Otherwise an op could reach whatever file now holds a
stale name.

**A file replaced by a rename** (how most programs save) puts another file
under a name that is cached or being opened. An inode number does not tell the
two apart: file systems such as ext4 give the number of a deleted file to the
next new one. So the server sends a **generation** next to it (`Attr.generation`,
`OpenReply.generation`), a hash of the file's birth time, 0 where the file system
records none. Inode number and generation together are the `backend.FileID`:

- *Cache:* a read through a handle whose file is not the cached attr's goes to
  the server and is not cached; an open that finds another file drops the path's
  entries.
- *FUSE adapter:* the generation is part of the go-fuse inode, so the new file
  gets a kernel inode of its own. If an open by path reaches another file than
  the one the kernel looked up, it answers `ESTALE` and the kernel looks the name
  up again. The kernel does that once. If the file was replaced yet again
  meanwhile, the open succeeds without the page cache (`FOPEN_DIRECT_IO`), and
  `fstat` asks the open handle and not the path. Otherwise the new content would
  be cut at the old file's size.
  If another program has the old file itself open, `fstat` answers for that one,
  whose reads go through the page cache. If nothing is open and the path leads to
  another file by now, `fstat` answers `ESTALE` too.
  Other kernels do not retry, so there the check is off.
- *Size at open:* the kernel cuts every read at the size it was last told, and a
  read's reply cannot change that. So `OpenReply` carries the file's attributes.
  The cache stores them, and if the kernel was told another size or mtime, the
  adapter makes it ask again before the open returns. A file that stays open is
  brought up to date by the pushed event. The attributes are left out while this
  client still buffers writes to the file.
- *Changing attributes:* the kernel does not say whether a chmod came with a
  descriptor. While the inode is open here, `SetAttr` names the file it is meant
  for (`ino`, `generation`), the server refuses with `ESTALE` if the path leads to
  another one, and the change is made through the open handle.
- *Open files:* see §2.1.1.
- *Reconnect:* a handle is reopened as the same file or not at all; see
  [Reliability](./reliability-and-recovery.md), step 4 of the reclaim.

#### 2.1.1 Open files whose name another client changes

Events carry no order relative to this client's own operations, so a peer's
rename must not *move* the path of an open handle: the event may be older than
what this client did to the name since, and work recorded under the path (the
write log is path-addressed) would land in another file. Instead the handle is
**detached** (`OpenPaths.Remote`): reads and writes go straight to the open file on
the server, nothing is cached or logged under a name, and the path only stays as a
hint of where the file is. An event about another file than the open one changes
nothing.

What used to be found by path is found by identity too: the writes that other
descriptors of the file still buffer (`BackendClient.writersTo`), readahead, and the
open kernel inodes whose pages an event outdates (`openNodes` in the FUSE adapter).
A `stat` or `chmod` whose name leads nowhere is answered by the open handle.

### 2.2 Directory cache

Caches the `[]io.DirEntry` result of `ListDir`. Keyed by directory path.

- **TTL:** 30 seconds (`cache.dir_ttl`). Same policy as attr.
- **Population:** read-through on `ListDir` miss; and an **empty** listing for
  a directory this client just created with `Mkdir` (known empty).
- **Local mutations edit it in place.** A successful `Create`, `Symlink`,
  `Mkdir`, `Unlink`, `Rmdir` or `Rename` adds, removes or moves the dirent in
  the parent's cached listing instead of dropping it (see §5). The listing
  keeps its trust epoch; an edit never upgrades trust.
- **Invalidation:** on Subscribe events affecting the directory or its
  children (events only ever *drop* a listing, never edit it: they carry no
  ordering relative to this client's own ops), and on any local mutation
  whose in-place edit is refused (below).
- **Completeness.** A cached listing is *complete*: it was a full `ListDir` or
  a known-empty `Mkdir`, and every later local change was applied to it, so
  it answers absence too — see §2.5.
- **Local listings are not served to `ListDir`.** A listing seeded by `Mkdir`
  or edited in place is marked *local* and lives in memory only (writing a large
  listing to disk for every created file is costly). It answers
  absent-name lookups, but `ListDir` treats it as a miss and fetches a server
  listing — only that carries the per-entry attrs and xattr names that keep
  the follow-up `ls -la` (one `listxattr` per file) free. So a create burst
  followed by `ls` costs one `ReadDir`, as before.

**Edit race rules.** A mutation captures an *edit token* for the parent before
its RPC (the parent's invalidation generation plus a per-stripe count of
edit-originated generation bumps). After the RPC succeeds, the edit applies
only if every generation bump since the token came from another local edit —
any push invalidation, local invalidation or subtree invalidation refuses it,
and the caller drops the listing instead. The edit itself bumps the
generation, so a `ListDir` that sampled the server before the mutation cannot
insert its stale listing afterwards. Edits are serialized under one mutex
and claim the next generation with a compare-and-swap, so an invalidation
racing the edit fails it rather than being absorbed. The cached listing also
carries the generation it was inserted under, and is edited only if every
bump since then was an edit too: an invalidation that has bumped the
generation but not yet removed the entry cannot have it edited back to life.
An edit applies only to a listing that is currently trusted (or delegated) —
keeping an untrusted listing alive would let a later revalidation re-trust it.
It is also refused when the child path's attr was touched during the RPC
(reply order is not server order). Nil reply attrs (no ino/mode for the
dirent) or a rename source missing from the old parent's listing also fall
back to dropping the listing. A **failed** mutation drops the parent
listing(s) too: the transport can report an error after an ambiguous retry
whose op did run, and a client's own mutations are never echoed back.

**Re-trusting a listing.** `GetAttrIfChanged` on a directory re-trusts its
cached listing only when the listing and the dir attr carry the same epoch
stamp: within one epoch every change event reached both, so they agree;
across epochs an event may have been lost between the two fetches. Otherwise
the listing is dropped and refetched. A rename
edits the parents *before* its subtree invalidations, whose global prefix bump
would otherwise refuse the edit.
- **Persistence:** yes — gob-encoded `persistedDir{Entries, ExpiresAt}` in
  the `dir` bbolt bucket.

**Note:** when the cache is enabled, `ListDir` requests a *plus* listing
(streaming `ReadDir` with per-entry attrs — the READDIRPLUS pattern). Each
entry's full `Attr` primes the attr cache at the joined child path (standard
positive TTL), so the kernel's per-child LOOKUP after a readdir is served
with zero RPCs. The dir cache itself still stores only the dirent shape
(name + mode + ino); per-path attrs live exclusively in the attr cache so
invalidation has a single source of truth.

### 2.3 XAttr names cache

Per-entry xattr names are folded into the `ReadDir` reply when the cache is
enabled — gated by the `with_xattr` flag set in `ReadDirRequest`, which the
client backend sets only when `cache.enabled = true`. This means a cold
`ls -la` on a directory costs one `ReadDir` RPC instead of N per-file
`ListXAttr` calls, eliminating the O(N) RPC fan-out that is otherwise a
throughput cliff on high-latency links. The xattr names cache is
advisory/display-only: ACL enforcement remains server-side and kernel-native,
so the cache is served on TTL (`cache.xattr_ttl`, default 5 min) plus
Subscribe MUTATED/DELETED/RENAMED push invalidation — no per-path
revalidation is needed. The names cache stores names only; `GetXAttr` *values*
are cached separately (keyed `path → attribute → value`, on `cache.xattr_ttl`)
and, more importantly, it caches **negative** answers (`ENO_XATTR`/`ENOTSUP`).
This is what tames the getxattr flood: the kernel probes `security.capability`
(and `system.posix_acl_*`) on essentially every file before a write, and absent
a negative cache each probe is one WAN round-trip. On `Create`, a fresh file
provably has no file capabilities, so the client primes a negative
`security.capability` entry; together with `CAP_HANDLE_KILLPRIV_V2` (which marks
the inode `S_NOSEC` so the kernel performs the suid/sgid/cap strip via a server
`SetAttr` instead) the per-write killpriv getxattr never reaches the wire. The
net effect, measured against a real FUSE mount, is that a bulk create — a
`cp -a` or an `npm install` of thousands of files — issues **zero** `GetXAttr`
RPCs even though the kernel still issues roughly one getxattr per file. Positive
values above a small size cap are served through uncached. Because proto3 cannot distinguish an empty `repeated` field
from an unset one, each `ReadDir` entry carries an explicit `xattr_listed` bool
alongside `xattr_names`: the client primes the cache — including an empty
"no xattrs" list, which is a valid positive hit — only when that bool is set,
and falls back to a direct `ListXAttr` otherwise.

### 2.4 Data cache

Caches file content in fixed-size chunks keyed by `(path, chunkIndex)`.
Chunk size is configurable (`cache.chunk_size_bytes`, default 1 MiB). Reads
are chunk-aligned: a `Read(off, len)` is decomposed into the set of chunks
covering `[off, off+len)`.

- **TTL:** none. Data chunks have no time-based expiry; they are valid until
  explicitly invalidated by a local mutation, a Subscribe event, or a version
  change detected during revalidation.
- **Population:** read-through on chunk miss. The inner backend is called with
  a chunk-aligned request; the result is stored in memory and on disk (if
  persistence is enabled).
- **Invalidation:** on writes, truncates, and other mutations affecting content
  (see §5). Invalidation is range-aware for `Write` and `Allocate` (only
  chunks overlapping the modified range are dropped); a `SetAttr` carrying a
  size change conservatively drops all chunks for the path.
- **Persistence:** yes — chunk bytes stored content-addressed in `chunks/`
  tree; index entries in `data_idx` bbolt bucket (see §6).

### 2.5 Negative cache

Caches ENOENT results so subsequent `Stat`/`Lookup` on non-existent paths
return immediately without hitting the server.

- **TTL:** 30 seconds (`cache.negative_ttl`). Shorter than positive TTL
  because a negative entry masking a freshly-created file is more surprising
  to users than a stale positive entry.
- **Population:** when `Stat` or `Lookup` returns `ENOENT`; also when a
  local `Unlink`, `Rmdir`, or `Rename(src→dest, src side)` succeeds. Subscribe
  DELETED / RENAMED events only invalidate: an event may be delivered after
  this client's newer re-create of the same path, and a negative entry would
  then hide the new file.
- **Invalidation:** on `Create`, `Mkdir`, or a `Rename` into that path; also
  on TTL expiry.
- **Persistence:** no. Negative entries are memory-only. A restart defaults to
  a fresh pass to the server for previously-negative paths.

**Absence from complete listings (pre-create lookups).** Tools that create many
files (`cp -a`, `npm install`, `tar -x`) make the kernel resolve each new name
before its `Create` — a first-time lookup of a never-seen path, which the
per-path negative cache cannot absorb. Instead, a `Lookup` that misses the attr
cache is answered `ENOENT` locally when the parent's cached listing is complete
(§2.2), servable without revalidation by exactly `ListDir`'s gate (trusted in
the current epoch, or the parent is delegated), and lacks the name. Creating
files in a directory the client just made, or into one it has listed, then
costs no per-file lookup round trip. No negative attr entry is written; the
listing is the single source of truth. A name present in the listing whose
attr was evicted still goes to the server, never to `ENOENT`.

Staleness is never worse than `ls`: a local `ENOENT` is given only when a
`ListDir` at that moment would serve the same listing without the name. With
Subscribe disabled (TTL-only trust), that means an absence answer can be up to
`cache.dir_ttl` old, rather than `cache.negative_ttl` — the same bound `ls`
already has. After a Subscribe reconnect, listings from the previous epoch are
untrusted, so absent-name lookups go to the server until the directory is
listed again.

### 2.6 Write-through semantics

The cache is **not write-back**. Writes always go through to the server first;
only after a successful `inner.Write` does the cache invalidate the
now-stale chunks. The kernel may buffer writes before issuing FUSE `Write` ops
(kernel writeback), but that is a FUSE mount option at the VFS layer and is
separate from this cache. When kernel writeback is enabled, writes become
visible to other processes only on `flush` or `close`. This is covered by the
write performance documentation.

`Fsync` and `Flush` pass through to the inner backend unchanged; they do not
interact with the cache beyond what the preceding `Write` ops already
invalidated.

## 3. Shared accountant and memory LRU

All three persistent cache types share a single `accountant` that tracks total
in-memory bytes across all stores. When an insertion would push the total over
`cache.memory_max_bytes`, the accountant evicts the globally-least-recently-used
entry across all stores until under cap. This prevents any one cache type from
starving the others.

The disk tier has its own independent `diskAccountant` tracking `chunks/` bytes,
governed by `cache.disk_max_bytes`. The two budgets are independent:

- A memory eviction leaves the entry on disk; subsequent gets hit disk and
  (optionally) re-promote to memory.
- A disk eviction drops the corresponding memory entry too (disk is the source
  of truth; a memory entry pointing at a missing chunk would cause a read error).

**Current disk eviction policy:** FIFO by lexical key order (`data_idx.First()`
returns the lexically-smallest composite `path\x00chunkIndex` key). The
`lru` and `lru_pos` bbolt buckets are provisioned in the schema (§6.2) but
access-time ordering is not yet wired; that is future work.

## 4. Consistency model

### 4.1 The version token

Every `Attr` carries a `version uint64` (field 18 in `fs.proto`). The server
populates it via `VersionFromAttr` in `pkg/server/io/version.go`:

```
version = mtime_ns * p1 + ctime_ns * p2 + size * p3   (mod 2⁶⁴)
```

where `p1`, `p2`, `p3` are three distinct large odd constants. Odd multipliers
are invertible mod 2⁶⁴, so each field contributes a full-width mix regardless
of the others' values. Multiplying by distinct constants rather than XOR-ing
prevents equal-field cancellation: with XOR, `mtime_ns == ctime_ns` after a
write collapses the version to `size << 16`, making otherwise-distinguishable
attrs alias. This mix avoids that class of collision entirely. A result of zero
is mapped to one so the sentinel `version = 0` (nil attr or older server that
doesn't set the field) is never aliased by a real attr. Clients receiving
`version = 0` always trigger a revalidation rather than serving from cache.

The formula captures every observable change: content changes mtime and
usually size; permission or ownership changes ctime.

### 4.2 Trust epochs

Every `cachedBackend` carries a `validityTracker`. Trust is **per entry**, not
global: each cached attr entry and directory listing carries the *trust epoch*
it was fetched or last revalidated in, and is served without a server round-trip
only while that epoch is current.

The epoch advances on **every** Subscribe state transition — the stream going
down *and* the stream (re)establishing (first HEARTBEAT on a new stream). A
transition means events may have been missed (the stream has no resume cursor),
so every entry cached before it must be revalidated once via `GetAttrIfChanged`
before it is trusted again. Entries fetched or revalidated inside the current
epoch are trusted with zero extra RPCs; push invalidations keep them fresh.
Entries loaded from the disk tier carry no epoch (0) and are never trusted until
revalidated.

```
[constructed] random per-mount epoch base, stream not yet live
first HEARTBEAT on a stream → epoch+1 (pre-stream entries revalidate once)
stream drops               → epoch+1 (entries revalidate once per access)
```

The server sends a HEARTBEAT immediately when a subscription is registered
(then periodically), so the live epoch starts ~1 RTT after mount and entries
cached after that are never revalidated. Epoch stamps are persisted with
attr/dir entries, so an entry evicted from the memory tier and reloaded from
disk keeps its trust within the same epoch; the random per-mount base means a
previous mount's stamps never match.

An earlier design flipped a single global "verified" flag on the first
HEARTBEAT and trusted *every* cached entry from then on — including a previous
mount's disk tier and entries cached before a stream drop. Events emitted while
the client was offline were never replayed, so those entries were served stale
indefinitely.

**Data chunks are version-checked, not epoch-checked.** Every chunk records the
server attr `Version` it was read under (persisted in `ChunkRef.Version`). A
`Read` first pins the file's *trusted* attrs (one cached `Stat`, revalidated if
untrusted) and serves a chunk only if its version equals the trusted version —
and a short (EOF) chunk only if it ends exactly at the trusted size. Any
mismatch drops the path's chunks and refetches. A missed invalidation therefore
cannot surface stale bytes: the worst case is a refetch.

When `cache.subscribe_enabled = false`, the tracker is in *trust-all* mode at
construction. In this mode TTL is the sole freshness signal, equivalent to the
behavior before Subscribe push invalidation was added (data chunks are still
version-checked against the TTL-bounded attrs). This is an explicit design
choice: operators who disable Subscribe accept TTL-bounded staleness in exchange
for no persistent gRPC stream.

### 4.3 `GetAttrIfChanged` — lightweight revalidation

The RPC `RpcFs.GetAttrIfChanged(volume, path, known_version)` is a
shortcut revalidation call. If the server's current version matches
`known_version`, the server replies `not_modified = true` with no attrs
— a tiny reply that proves freshness at the cost of one small RTT. If the
version has changed, the server returns the fresh attrs.

The client's revalidation gate works as follows. When a read op (Stat,
Lookup, ListDir, Read) encounters a cached entry not stamped with the current
trust epoch:

1. Call `GetAttrIfChanged(path, cachedVersion)`.
2. **`not_modified`:** trust the cached entry; re-stamp it (and the path's
   listing, for a directory) with the current epoch. No other cache change.
3. **Version changed:** atomically invalidate attr + data chunks + parent dir
   entry for the path *before* returning, so a fast-following `Read` cannot
   race past and hit the stale data. Repopulate the attr cache with the fresh
   attrs from the reply.
4. **ENOENT:** the path is gone on the server. Invalidate + add a negative
   attr entry.
5. **RPC error:** fall through to the inner backend (full Stat/Read from server).

The epoch captured *before* the RPC is the one stamped, so a transition racing
the revalidation leaves the entry untrusted rather than trusting bytes sampled
before the transition.

### 4.4 The Subscribe stream

`RpcFs.Subscribe(volume)` is a server-streaming RPC. The server pushes
`SubscribeEvent` messages to every connected subscriber whenever a mutation
occurs on the named volume. The client opens one stream per mounted volume
and keeps it open in a background goroutine (`subscribeConsumer`).

**Event kinds:**

| Kind | Triggered by | Cache effect |
|---|---|---|
| `MUTATED` | Write, SetAttr, SetXAttr, Allocate, Create, Mkdir | Invalidate attr + all data chunks for `path`; invalidate dir + attr for `parent(path)` |
| `DELETED` | Unlink, Rmdir | Invalidate attr + all data chunks for `path`; invalidate dir + attr for `parent(path)` |
| `RENAMED` | Rename | Invalidate attr + data for both old and new paths; invalidate dirs + attrs for both parents |
| `HEARTBEAT` | Sent once immediately on subscribe, then by a per-volume ticker (server-side, every 10 s by default) | No path; no cache change. The first HEARTBEAT on a new stream starts a new trust epoch (§4.2) |

All but the heartbeat name the file as well as its path, and drop its attrs under
every name (§2.1). A subscriber gets an event only if it may search the directory
of the path. If that directory is gone by now, the event is sent without that name:
a file that is written through a descriptor opened there still has another one.

The HEARTBEAT has two roles: connection keepalive and "you have seen all
mutations up to this point." The client only treats the stream as live after
the first HEARTBEAT — not on stream establishment alone — because the server's emit-then-
broadcast pipeline could have queued events between the point the client
subscribed and the point the first event arrives.

**Server-side event bus:** the server uses a `localEventBus` with a
`sync.Map[volume → []*subscriber]`. Each subscriber gets a buffered channel
(size `server.subscribe_buffer_size`, default 256). Fan-out is non-blocking:
a full subscriber channel is closed, causing the `Subscribe` handler to
tear down that stream with a `ResourceExhausted` error. The client reconnects;
the drop and the reconnect each start a new trust epoch.

**Invalidation races.** Every attr/dir invalidation bumps a per-path
generation (hashed stripes, constant memory) before and after removing the
entry from both tiers; a fetch or disk load captures the generation first and
caches its result only if it is still current. Without this, a fetch that
sampled the server just before a push event — or a disk load that read the old
entry while the invalidation was deleting it — re-inserted stale data that was
then trusted indefinitely.

**Kernel caches.** The kernel keeps dentries and attrs for
`fuse.entry_timeout` / `fuse.attr_timeout`. After applying a push event the
cache tells the FUSE adapter, which invalidates the kernel's entry (and, for
content changes, the inode's attrs and page cache) for inodes the kernel has
looked up (go-fuse `NotifyEntry` / `NotifyContent`; Linux and macFUSE). Otherwise a stale dentry could route a local
open to an inode a peer had renamed elsewhere.

**Subscribe is self-emit only.** The server emits events for every mutation
made through gMountie. Out-of-band edits to the underlying directory (SSH into
the server host and write directly, another process writing to the volume root)
are not captured. These rely on the TTL safety net. Hybrid inotify watching is
a documented future enhancement (see §10).

**Client reconnect:** on any stream error, the consumer starts a new trust
epoch, sleeps with exponential backoff (1 s → 30 s cap), and reconnects.
The gRPC dial uses `WaitForReady(true)` so reconnections survive brief server
restarts without immediately returning an error.

### 4.5 Close-to-open semantics

"Close-to-open" is the POSIX-NFS consistency guarantee: writes made by one
client are visible to a second client that opens the file after the first
client closes it.

gMountie provides this property under normal operating conditions because:

1. Writes go through to the server immediately (write-through, not write-back).
2. Close/Flush is a no-op in the cache — it does not delay write visibility.
3. A subscribing second client receives a MUTATED event shortly after the
   first client's write lands on the server (within one heartbeat interval in
   steady state, or at next revalidation when Subscribe is down).

When kernel writeback is enabled on the writer's side, writes are visible to
the server only on `flush` or `close` — so the FUSE writeback mode is what
bounds write visibility, not this cache.

### 4.6 TTL as the safety net

With Subscribe push active, TTL is no longer the primary freshness mechanism;
it is the last line of defence for two cases Subscribe cannot cover:

1. **Out-of-band edits** on the server side (SSH in, `rsync` push directly to
   the volume root). Subscribe never emits for these. The TTL eventually expires
   the stale entry.
2. **Emit-path bugs** — if a server handler fails to call `eventBus.Emit`
   after a successful mutation. The TTL bounds the staleness window.

The defaults (30 s for attr, dir and negative) bound case 1, which is ordinary
use: a folder that a program on the server also writes to. An expired entry
costs one cheap round trip, and changes made through gMountie never wait for
it.

Setting a TTL to `0` disables time-based expiry for that tier entirely.
Operators who fully trust Subscribe (single-tenant servers, no out-of-band
edits expected) can set all three to `0` and rely purely on Subscribe plus
revalidation.

### 4.7 Cross-client write visibility

When two clients A and B are both mounted on the same volume:

1. Client A writes and closes the file. The server receives the write.
2. The server emits a MUTATED event on the volume's event bus.
3. Client B's Subscribe stream receives the event within milliseconds (or
   within the next heartbeat interval).
4. Client B's `subscribeConsumer` calls `invalidateAttr` + `invalidateData`
   for the path.
5. Client B's next `Read` for that path is a cache miss → fetches fresh bytes
   from the server.

If the Subscribe stream is down (network blip, reconnecting), step 3 does not
happen, so client B trusts nothing it has cached until the stream is back: each
use asks the server first (`GetAttrIfChanged`, one round trip), which detects the
version change before stale data is served. The first heartbeat of the new stream
starts a new trust epoch, so every entry is revalidated once more. The client
reopens the stream after 1 second, doubling up to 30 seconds while the server
stays away. Independently, every chunk is version-checked against the trusted
attrs (§4.2), so a missed event can at worst cost a refetch.

## 5. Invalidation: local mutations

Every mutating op invalidates the exact cache slices listed below. The rule is
"be conservative": if the right answer is ambiguous (e.g. a size change may
shrink or zero-extend), drop everything for that path. An extra cache miss on the next
read is preferable to a stale-data bug.

| Operation | Invalidates |
|---|---|
| `Write(fh, off, data)` | Data chunks overlapping `[off, off+len(data))` for `fh.path`; attr for `fh.path` (mtime and size may change) |
| `SetAttr(path, in)` | When `in.Valid` includes a size change: **all** data chunks for `path` (conservative drop, success or failure — size applies first server-side). Attr for `path` is re-primed from the reply's final attrs on success, invalidated otherwise |
| `Allocate(fh, off, size, mode)` | Data chunks overlapping `[off, off+size)` for `fh.path`; attr for `fh.path` (size may grow) |
| `Create(parent, name, ...)` | Parent listing **edited** (dirent added from the reply ino/mode); attr for `parent` mtime bumped in place; drops any negative attr for `joinPath(parent, name)` |
| `Symlink(target, path)` | Parent listing edited (dirent added); parent attr bumped in place; attr for `path` primed from the reply |
| `Mkdir(path, mode)` | Parent listing edited (dirent added); attr for parent; drops any negative attr for `path`; **seeds an empty listing** for `path` |
| `Unlink(path)` | Attr + all data for `path`; parent listing edited (dirent removed); parent attr bumped in place; **adds** negative attr for `path` |
| `Rmdir(path)` | Attr + dir for `path`; parent listing edited (dirent removed); adds negative attr for `path` |
| `Rename(old, new)` | Attr + data for both subtrees; parent listings edited (dirent moved, an overwritten target replaced); adds negative attr for `old`; drops any negative attr for `new` |
| `SetXAttr(path, attr, ...)` / `RemoveXAttr(path, attr)` | XAttr names + attr for `path`, on success only. An xattr write changes the inode's ctime, so the cached attr version is stale too |
| `Release(fh)` / `Flush(fh)` / `Fsync(fh)` | Nothing (no observable state change beyond what `Write` already invalidated) |
| `SetLk` / `SetLkw`, lock taken | Attr for `fh.path`, and the kernel's cached pages: the next read asks for the current version, so it sees what the previous holder wrote even if the push event is still on its way |
| `SetLk` / `SetLkw` unlocking, `GetLk` | Nothing (lock state is not cached) |

A listing edit that is refused (§2.2 race rules), or that lacks the dirent's
ino/mode, drops the listing instead — the pre-dir-completeness behaviour.

Read-only ops (`Stat`, `Lookup`, `ListDir`, `Read`, `ListXAttr`, `Access`,
`StatFs`, `Open`) **populate** the cache on a miss; they never invalidate.
(`GetXAttr` is read-only but a pure pass-through — values are not cached.)

Local mutations and Subscribe events share the same invalidation methods on
the sub-caches, with one asymmetry: a local mutation may *edit* a directory
listing in place (it knows exactly what it changed, and in what order
relative to its own other ops), while a Subscribe event — asynchronous, from
another client, unordered against this client's ops — only ever *drops* it.

## 6. Persistence layer

### 6.1 On-disk layout

The persistence layer lives in `pkg/client/backend/cache/persist/`. Each volume gets
its own directory under `cache.path`:

```
<cache.path>/<server>/          e.g. files.example.com_9449
└── <volume-name>/
    ├── LOCK              advisory flock; single-process ownership
    ├── meta.db           bbolt database (NoSync)
    └── chunks/
        ├── 00/
        │   └── 1f/<full-32-hex-char filename>   content-addressed chunk
        └── ...
```

The server's address is part of the path because two servers may both have a
volume with the same name. Directories are per-volume because:

- Wiping one volume's cache (e.g. after a stale-data incident) is a simple
  directory removal.
- The LOCK file scope is naturally per-volume — two mounts of different
  volumes on the same host do not conflict.
- Each volume gets its own bbolt file; write contention is bounded by the
  number of concurrent accessors to that single volume.

Chunk path layout: `chunks/<first-2-hex>/<next-2-hex>/<rest>`. This produces
65,536 leaf directories and keeps any single directory under a few thousand
files for typical cache sizes.

### 6.2 bbolt schema (`meta.db`)

| Bucket | Key | Value |
|---|---|---|
| `meta` | `format_version` | uvarint, currently `4` |
| `meta` | `created_at` | unix nanos (big-endian uint64) |
| `attr` | path bytes | gob `persistedAttr{Attr, Version, ExpiresAt, Negative}` |
| `dir` | path bytes | gob `persistedDir{Entries []DirEntry, ExpiresAt time.Time}` |
| `data_idx` | `path\x00uvarint(chunkIndex)` | gob `persistedChunkRef{Hash [16]byte, Size uint32, Version uint64}` |
| `chunk_refs` | hash bytes (16) | uvarint refcount |
| `lru` | uvarint counter | bucket-qualified key (reserved; not yet actively written) |
| `lru_pos` | bucket-qualified key | uvarint counter (reserved; not yet actively written) |

`persistedAttr.Version` and `persistedChunkRef.Version` store the
`Attr.version` token so revalidation after a restart can use `GetAttrIfChanged`
instead of a full `Stat`. The `Version` field was provisioned in the initial
persistence implementation (as zero) and is populated with real values once
the server's `VersionFromAttr` machinery is active.

**Serialization:** gob. Standard library, compact, no external dependency.
Struct evolution is handled by the `format_version` wipe-on-mismatch policy
(see §6.4) rather than field migrations, which is consistent with the project's
no-backwards-compatibility stance.

**`lru` / `lru_pos` buckets** are provisioned in the schema for future access-
time-ordered eviction. They are not yet actively written; current disk
eviction is FIFO by lexical key order (see §3).

### 6.3 Content-addressed chunk storage

Chunks are stored under their `xxh3-128(chunk_bytes)` hash (library:
`github.com/zeebo/xxh3`, pure-Go with AVX-512/NEON paths). The 128-bit
output is the hex filename under the two-level shard tree.

Properties that follow from content addressing:

- **Deduplication:** a chunk whose bytes already exist on disk is not written
  again — the index entry simply references the existing file. Rename and copy
  operations are free in the cache (only index entries change; chunk files stay
  put).
- **Atomic writes:** chunk files are written via a temp-file-then-rename
  (`chunks/.tmp-<rand>` → final path). A chunk file at its final path either
  has its full bytes or does not exist.
- **Refcounting:** the `chunk_refs` bucket tracks how many `data_idx` entries
  point at each hash. A chunk file is only unlinked when its refcount reaches
  zero. Refcount updates happen in the same bbolt transaction as the index
  change, so the index and refcount are always consistent from bbolt's
  perspective.

xxh3-128 throughput is ~30 GB/s single-threaded (~35 µs per 1 MiB chunk).
It is not cryptographic: it detects damage, not tampering by someone who can
write to the cache directory.

### 6.4 `format_version` and wipe-on-mismatch

On `persist.Open`, the code checks `meta.db`'s stored `format_version`
against the compiled-in constant (currently `4`). On mismatch:

1. Drop all buckets in `meta.db` and recreate the schema at the current
   version.
2. Remove the entire `chunks/` tree and recreate the directory.

No migration code. Release notes document the wipe when the version bumps.

**Damage.** bbolt panics on a damaged page, which would make every later mount
crash. So `persist.Open` first reads the whole index, with panics and memory
faults caught, and runs bbolt's own consistency check. If that fails, it logs a
warning and starts with an empty cache. A chunk's hash is checked whenever it is
read from disk; a damaged chunk is deleted and counts as a miss.

### 6.5 LOCK file and single-process ownership

`persist.Open` acquires an exclusive non-blocking `flock(LOCK_EX | LOCK_NB)`
on `<cache.path>/<server>/<volume>/LOCK`. The lock is held until `persist.Close()` or
process exit (the kernel releases `flock` locks on fd close).

On `EWOULDBLOCK`, `Open` retries on a 100 ms poll interval for up to
`DefaultLockAcquireTimeout = 5 s` before returning `ErrCacheLocked`. The
retry window is sized to survive the unmount-then-remount race: when a user
does `Ctrl-C` on a running mount, the prior process issues several
`fusermount3` retries (some of which may fail on a busy FUSE mount) plus a
lazy-unmount fallback before it can call `persist.Close()` and drop the flock.
A re-mount issued immediately after the Ctrl-C lands inside this window; the
5 s budget absorbs the latency. `ErrCacheLocked` is only returned after the
budget is exhausted, at which point it surfaces as a clear "another gMountie
mount is using this cache directory" message.

The `LockAcquireTimeout` option can be set negative to disable the retry
(single attempt), which is useful in tests that assert fast-fail semantics.

## 7. Crash safety and startup reconciliation

### 7.1 Crash consistency invariants

The cache is fully reconstructable from the server; user data is never held
exclusively in the cache. There is therefore no durability requirement stronger
than "best-effort" for the cache index. On an unclean crash bbolt rolls back
to the last synced state (a consistent older snapshot) and the following
consequences are possible:

| What was lost | Consequence | Resolution |
|---|---|---|
| A read-fill index entry (chunk arrived, index not yet flushed) | Cache miss on next access | Re-fetch from server (transparent) |
| An index entry whose chunk file was never written | Ghost entry: index exists, chunk file absent | `data.go` loader: treat as cache miss + clean up inline; also sampled ghost sweep at startup |
| A chunk file whose index entry was lost | Orphan chunk: file exists, no index reference | Background orphan sweep unlinks it |
| A real invalidation that was not flushed | Stale chunk survives; served from cache | See §8.3 for the real-invalidation sync that prevents this |

### 7.2 Startup reconciliation

After acquiring the LOCK and validating `format_version`, `persist.Open`
performs three reconciliation steps:

1. **Budget enforcement.** Sum `data_idx` value sizes; if the total exceeds
   `disk_max_bytes`, run FIFO eviction until under budget. This catches the
   case where the user lowered the budget in config between restarts.

2. **Sampled ghost sweep.** Sample 1% of `data_idx` entries; for each, `stat`
   the referenced chunk file. If missing, delete the index entry and decrement
   the refcount (queuing a chunk unlink when refcount hits zero). The 1%
   sample catches the common case (a single recent crash). The remaining 99%
   are handled lazily: if a `dataCache.get` finds an index entry but the chunk
   file is absent, it treats the result as a cache miss and cleans up the index
   entry inline.

3. **Background orphan sweep.** A goroutine walks the entire `chunks/` tree
   after Open returns; for each file, it checks `chunk_refs[hash] > 0`. If not
   referenced, the file is unlinked. The cache is usable during this sweep.
   Files newer than 60 seconds are skipped to guard against a race where a
   chunk file has been written but its `IncRef` has not yet been committed to
   the bbolt index.

Both sweeps are conservative: they only delete things that are demonstrably not
referenced. Over-aggression yields cache misses; under-aggression yields orphan
disk usage — both are tolerable.

### 7.3 Validity state on restart

When `cache.subscribe_enabled = true`, entries loaded from the disk tier carry
no trust epoch, so each accessed path costs one small `GetAttrIfChanged` before
it is served from disk — whether or not the Subscribe stream is already live —
but only one per epoch. A version mismatch drops the path's chunks (§4.2).

When `cache.subscribe_enabled = false`, the backend is in trust-all mode from
construction. Combined with the real-invalidation sync described in §8.3,
this remains safe: any invalidation that was flushed before the prior shutdown
is durable in bbolt; any invalidation that was not flushed results in a
potentially stale cache entry, but the real-invalidation sync ensures that any
entry deleted by an invalidation op was fsynced synchronously.

## 8. Durability tradeoffs: the NoSync optimization

### 8.1 Background

With the persistent cache enabled, every FUSE `Write` triggers two bbolt
transactions in the naïve implementation:

1. `InvalidateChunkRange` → `db.Update` over the written range.
2. `attr.invalidate` → `DeleteAttrBytes` → `db.Update`.

On a freshly written path (the common write-bench case), both transactions find
nothing to delete — they are no-ops. bbolt commits an `fdatasync` on every
writable transaction regardless, including empty ones. On a VM with a slow
fsync path (not uncommon on cloud block storage), this cut sequential write throughput to roughly a third of the cache-disabled rate — a regression attributable entirely to empty cache syncs.

### 8.2 No-op invalidation skip

Before opening a writable bbolt transaction, each invalidation function first
runs a read-only `db.View` scan over the target key range. If no keys are
present, the function returns immediately without opening an `Update`. This
is behavior-preserving: a no-op transaction deletes nothing whether or not
it commits.

Functions affected: `InvalidateChunkRange`, `InvalidatePathChunks` (in
`persist/dataidx.go`), `DeleteAttrBytes` and its dir-cache equivalent (in
`persist/kv.go`).

The cost of the read-only probe is a `db.View` cursor walk — on a path that
was never cached, the bucket will be empty and the walk terminates
immediately. This is microseconds, versus the milliseconds an `fdatasync` can cost on slow storage.

### 8.3 `NoSync` meta.db with periodic sync and real-invalidation sync

`meta.db` is opened with `bolt.Options{NoSync: true}`. This removes
per-commit `fdatasync` from all writable transactions, including the real
ones (cache populate, chunk index insert). Commits update the mmap in memory
and are flushed by:

- **Periodic sync:** a background goroutine calls `db.Sync()` every 1 second
  (`metaSyncInterval`). This bounds the loss window after an unclean crash to
  ~1 s of recently-populated entries.
- **Final sync at Close:** `persist.Close()` calls `db.Sync()` before
  `db.Close()`. This ensures that a clean shutdown (normal `Ctrl-C`, graceful
  unmount) leaves meta.db fully durable.
- **Sync after real invalidations (required correctness fallback):** when
  `subscribe_enabled = false`, `NewCachedBackend` puts the validity tracker
  in trust-all mode at construction. This bypasses the
  per-path `GetAttrIfChanged` revalidation gate entirely: a stale chunk that
  survived an unclean crash (because its invalidation was not fsynced) would
  be served as a trusted cache hit with no server round-trip to detect the
  staleness. To close this gap, each invalidation path in `persist/dataidx.go`
  and `persist/kv.go` calls `db.Sync()` immediately after a `db.Update` that
  actually deleted something. The no-op probe (§8.2) guarantees that `Update`
  only runs when at least one entry was present, so every successful `Update`
  is a real removal — the sync call fires on and only on real invalidations.
  This is not a belt-and-suspenders measure; it is the mechanism that makes
  subscribe-off mode correct under crash.

The net result is: the hot write path (invalidating a range that was never
cached) pays zero fsyncs. The read-fill path (populating the cache on first
read) pays zero per-entry fsyncs — the periodic sync flushes the index in the
background. Only real invalidations (a cached entry being overwritten) pay a
synchronous fsync. On the common sequential-write-bench workload (fresh file,
nothing cached), the cache write penalty is effectively eliminated.

`NoSync` is unconditional rather than behind a config flag. The cache is a
reconstructable index; per-commit durability is not required for correctness.
This is a behavior change from previous versions; release notes document it.

## 9. Configuration

### 9.1 Client config keys (`cache.*`)

All keys are under the `cache` prefix. Env vars use `GMOUNTIE_CACHE_*`.

| Key | Default | Description |
|---|---|---|
| `cache.enabled` | `true` | Insert the cache decorator at mount time. `false` disables the cache entirely. |
| `cache.subscribe_enabled` | `true` | Open a Subscribe stream for push invalidation. `false` = TTL-only mode (trust-all; data chunks still version-checked). |
| `cache.path` | `$XDG_CACHE_HOME/gmountie` | Base directory for the caches. Each server and volume gets its own subdirectory. |
| `cache.memory_max_bytes` | `268435456` (256 MiB) | In-memory tier byte cap across all sub-caches. `0` = unbounded. |
| `cache.disk_max_bytes` | `10737418240` (10 GiB) | On-disk `chunks/` byte cap. `0` = unbounded. |
| `cache.chunk_size_bytes` | `1048576` (1 MiB) | Data cache chunk granularity. Range: `[4096, 16777216]`. |
| `cache.attr_ttl` | `30s` | Positive attr cache TTL. `0` = no expiry. |
| `cache.dir_ttl` | `30s` | Dir listing cache TTL. `0` = no expiry. |
| `cache.negative_ttl` | `30s` | Negative (ENOENT) attr cache TTL. `0` = no expiry. |
| `cache.xattr_ttl` | `5m` | XAttr names cache TTL per entry. `0` = no expiry. |

### 9.2 Server config keys (`server.*`)

| Key | Default | Description |
|---|---|---|
| `server.subscribe_buffer_size` | `256` | Per-subscriber event channel buffer. A slow subscriber that fills this buffer is dropped. |
| `server.subscribe_heartbeat_interval` | `10s` | How often the server sends a HEARTBEAT to all volume subscribers. Also serves as the keepalive for the stream. |

## 10. What this intentionally does not do

- **Write-back caching.** Writes go through to the server immediately. The
  cache only holds data populated on reads. Dirty data is never held
  exclusively in the client cache.

- **Encrypted cache at rest.** The local disk cache is trusted. Encryption
  of the `meta.db` and `chunks/` tree is deferred; it would be purely an
  at-rest protection and adds complexity to the key management surface.

- **Cross-process shared cache.** The LOCK file enforces single-process
  ownership. Two mounts of the same volume from the same machine must use
  separate `cache.path` directories (or they will conflict at the lock step).
  A shared multi-process cache tier is a future phase.

- **Per-range invalidation.** Subscribe events carry `(path, new_version)`.
  The server's Write handler also knows the `(offset, length)` of the
  mutation, but this is not yet surfaced in the protocol. Per-chunk version
  tracking and range-selective invalidation would save round-trips on
  large-file, tiny-write workloads. Deferred until profiling shows this is
  a hot path.

- **Out-of-band change detection (inotify/fanotify).** The event bus is
  self-emit only. A hybrid inotify watcher per volume root (enabled via a
  future `server.subscribe_watch_external` flag) would catch direct edits to
  the underlying directory. Until then, TTL is the safety net for out-of-band
  changes.

- **Subscribe event replay ring.** For short disconnects the server could
  replay recent events on reconnect, removing the need for per-path
  `GetAttrIfChanged` calls during reconnection. Deferred until profiling
  shows the revalidation cost matters.

- **Access-time LRU eviction on disk.** The `lru`/`lru_pos` bbolt buckets
  are provisioned in the schema and the eviction loop exists; however,
  access-time tracking is not yet wired. Current disk eviction is FIFO
  by lexical key order.

- **`SetXAttr` / `RemoveXAttr` in the cache.** These operations are not yet
  on `FileSystemBackend`. When they are added, they will need invalidation
  entries in the table in §5. Note: xattr *names* (via `ListXAttr`) are now
  cached as of §2.3; it is xattr *write* operations that remain unimplemented.

- **XAttr value caching.** `GetXAttr` values are large and content-dependent;
  only the names list from `ListXAttr` is cached (§2.3). Value caching is
  deferred until profiling shows it is a hot path.

## 11. Glossary

- **Version** — a uint64 freshness token packed from `(mtime_ns, size, ctime_ns)` by `VersionFromAttr` in `pkg/server/io/version.go`. Carried in `Attr.version` (proto field 18). Zero means "no version known" (older server or uninitialized cache entry).

- **Trust epoch** — the `validityTracker` counter that advances on every Subscribe stream transition (down, or live again). A cached attr/listing is served without an RPC only if stamped with the current epoch; otherwise it is revalidated once with `GetAttrIfChanged`. Data chunks are instead checked against the file's trusted attr `Version`.

- **Chunk** — a fixed-size slice of a file's content, stored under its xxh3-128 hash in the `chunks/` tree. Default size 1 MiB. The unit of data cache storage and invalidation.

- **Ghost entry** — a `data_idx` bbolt entry that points at a chunk file that does not exist on disk. Arises from a crash between committing the index entry and completing the chunk file write. The loader detects and cleans these up inline; the startup sampled ghost sweep catches them in bulk.

- **Orphan chunk** — a chunk file in `chunks/` with no corresponding `chunk_refs` entry (or a zero refcount). Arises from a crash after a chunk file was written but before its refcount was committed, or after a refcount-zero commit but before the unlink syscall. The background orphan sweep removes these at startup.

- **`format_version`** — a uvarint stored in `meta.db`'s `meta` bucket. Mismatch between the running code's compiled constant and the stored value triggers a full cache wipe (meta.db + chunks/) and reinitialisation at the current version.

- **LOCK file** — `<cache.path>/<server>/<volume>/LOCK`. An `flock(LOCK_EX | LOCK_NB)` on this file enforces single-process ownership of the per-volume cache directory. Released on `persist.Close()` or process exit.

- **NoSync** — a bbolt database option that skips the per-commit `fdatasync`. meta.db is opened NoSync unconditionally; a periodic 1 s background sync and a final sync at Close bound the loss window. Real invalidation transactions perform an immediate `db.Sync()` as a safety measure (see §8.3).

- **Subscribe** — `RpcFs.Subscribe(volume)`, a server-streaming RPC that pushes `SubscribeEvent` messages to connected clients whenever a mutation occurs on the named volume. The primary freshness mechanism; TTL is the fallback.

- **HEARTBEAT** — a `SubscribeEvent` with `Kind = HEARTBEAT` sent by the server on a periodic ticker (default every 10 s). Has no path or payload; its role is to signal "the stream is alive and you have received all events up to this point." The first HEARTBEAT on a new stream starts a new trust epoch.
