# Changelog

All notable changes to gMountie. gMountie does not maintain backwards compatibility — wire format, config keys, and on-disk layout are versioned but not migrated — and every break is listed under **Breaking**.

From v0.35.0 on, the release workflow writes each section from the merged PR titles ([conventional commits](https://www.conventionalcommits.org), see `cliff.toml`); sections up to v0.35.0 were written by hand.

## [v0.36.0-alpha.1] — 2026-12-08

### Breaking

- move to go-fuse v3; the server has its own file system interface ([#319](https://github.com/gMountie/gMountie/pull/319))

### Added

- hard links (ln) through the mount ([#323](https://github.com/gMountie/gMountie/pull/323))

### Fixed

- **release:** load the git-cliff release notes (don't disable goreleaser's changelog) ([#318](https://github.com/gMountie/gMountie/pull/318))

## [v0.36.0-alpha.0] — 2026-12-08

### Added

- **cli:** show the server's version; warn on a client/server mismatch ([#316](https://github.com/gMountie/gMountie/pull/316))

## [v0.35.0] — 2026-12-08

First stable release. It carries the same changes as `v0.35.0-alpha.0`, plus the clean-up and versioning entries under "Platforms and build".

**Breaking — upgrade the client and the server together.** New RPCs (fd-based `FGetAttr`/`FSetAttr`, rename flags) mean an older client or server can't use the fixes below. On macOS, **FUSE-T is no longer supported**: install [macFUSE](https://macfuse.io). The `fuse.provider` and `fuse.fuset_backend` config keys are removed, and a client config that still sets either one fails to load — delete those lines.

### Fixed — data safety

- **Metadata ops on an open but deleted file hit the volume root.** `fchmod`, `futimes`, `fsetxattr` or `ftruncate` on a file that was unlinked while open (or whose directory was deleted) were applied to the volume root, or to an unrelated file that now had the old name. They now act on the open file itself.
- **Write caching: an open file could overwrite a different file.** After a rename onto its name, or a delete and re-create, writes through a still-open file landed in the *new* file. Open files now follow renames and deletes the write cache has not sent yet.
- **Write caching: pending writes could be replayed into another server.** A client cache dir reused against a second server with a same-named volume (two first-run servers are both called `shared`) applied the first server's unsent writes there. The server now refuses writes it never granted, and grant numbers are unique across servers.
- **Write caching: a hang after the server refused a write.** Once a deferred op was refused and its path set aside (quarantined), the next write to that path spun forever at 100% CPU.
- **Write caching: concurrent renames and deletes no longer make the server refuse writes.** Under heavy concurrent churn, ops were recorded under names a racing rename or delete had already moved, so the server refused them on replay and the result differed from what the mount showed.
- **`rename` with `RENAME_EXCHANGE` / `RENAME_NOREPLACE`** acted as a plain rename (an exchange lost a file). The flags now reach the server.
- **Appends from several clients overwrote each other.** `O_APPEND` writes now always land at the end of the file.
- **Write caching: `truncate -s 100G` could exhaust memory**, since the deferred file data was held densely. It is now sparse.
- **File names that are not valid UTF-8 work.** One such name made its whole directory unreadable (I/O error), and creating one failed.

### Fixed — correctness

- POSIX record locks (`fcntl`) now belong to the process, not the file descriptor: a process no longer conflicts with itself through a second fd, and closing any of its fds releases its locks.
- Write caching: a write through one hard-link name is visible through the other names at once.
- Write caching: operations whose result depends on the server — a `chmod` removing your own access, `setxattr` with `XATTR_CREATE`/`XATTR_REPLACE`, `chown` to another user — are no longer cached; the server decides and you get its answer.
- Write caching: an open file that was deleted stays readable and writable through its fd, as on a local disk.
- `stat` of a file no longer succeeds from cache after its directory loses search permission.
- `du` no longer shows 0 for files just written.
- `fstat` on an open, deleted file reports that file, not its parent directory.
- A non-root server's first-run volume can be mounted, and a mount that fails no longer leaves a dead mountpoint behind.
- `/readyz` fails when a volume's root directory was deleted and recreated under the running server.

### CLI and config

- `gmountie status` shows dead mounts (left by a killed mount process), and `gmountie mount` cleans one up before mounting over it.
- A negative cache TTL is rejected (it used to mean "never expire"); host/port validation errors and a missing password say what is wrong.

### Performance

- Creating files in a directory the client has fully listed no longer asks the server whether each name exists first: `cp -a` and `npm install` drop from about one lookup per file to one in total.

### Platforms and build

- The macOS client is cgo-free and built on Linux (CI and releases no longer need a Mac). It mounts through macFUSE only.
- `protoc` is pinned (29.3, digest-verified) and installed by `task setup:protoc`; the protos use edition 2023.
- Versioning: alpha releases now count up toward the next stable version (`v0.36.0-alpha.0`, `alpha.1`, … then `v0.36.0`) instead of starting a new minor version on every alpha.
- Library: `pkg/client/service` and `transport.WithCaller` are removed (`Volume().List` and the go-fuse request context replace them), and the client backend layers share one set of path helpers (`backend.JoinPath`, `ParentPath`, `BaseName`, `SplitPath`).

## [v0.34.0-alpha.4] — 2026-12-07

**Upgrade if you use write caching (`wal.enabled`) or run anything that fsyncs directories** (Postgres, SQLite, editors' atomic saves). No config or on-disk changes; one new RPC (`FsyncPath`), so the client and server must both be at this version for directory fsync and the write-caching fsync barrier.

### Fixed

- **With write caching, `fsync` now means "on the server's disk".** It flushed the write log and returned once the server had *applied* it, but the server never fsynced those writes, so a server crash right after a successful `fsync()` could lose the data. The server now fsyncs the file before `fsync` returns — also when a background flush had already sent the data.
- **Write caching: a fresh mount could drop its own delegation and read back an empty file.** When a mount's first write raced the server's answer to its reconnect handshake, the client mistook its brand-new delegation for one revoked while it was away and dropped it; until the next flush, files it had just written read back empty. The handshake now only judges the delegations it asked about.
- **`fsync(2)` on a directory works.** It failed with "operation not supported" on Linux and silently did nothing on macOS. It now makes the directory durable on the server (after flushing any write-cached creates, renames and deletes inside it).

### Releases

- The docs site is now published as part of each release instead of a separate manual deploy.

## [v0.34.0-alpha.3] — 2026-12-06

Docs site only — the binaries, server image and chart are functionally unchanged from v0.34.0-alpha.2.

### Docs site

- **Brand & design review fixes** ([docs.gmountie.dev](https://docs.gmountie.dev)). The colour-mode toggle labels the mode actually shown (it read "Light" on a dark page under the OS preference); diagrams follow dark mode; the performance page's chart description matches what the charts draw, and the charts no longer trap the scroll wheel. Wide tables scroll inside themselves on phones, small text and the search hint meet WCAG AA contrast in both themes, and a real 404 page points back into the docs.
- **The header carries the brand wordmark**, the design docs get short sidebar labels and readable link text, and link previews show the social card (PNG).
- **No analytics, no third-party requests.** Google Analytics is removed and the brand webfonts are self-hosted, so the docs set no cookies and load nothing from Google.

## [v0.34.0-alpha.2] — 2026-12-06

No config, wire or on-disk changes.

### Fixed

- **Data race on the XDG base directories.** Several code paths re-read `$XDG_*_HOME` by rewriting the `xdg` package's globals while others read them, so a mount's heartbeat writing its state file could race a path lookup on another goroutine. Every lookup now goes through one locked snapshot (`config.XDG()`).

### Performance tracking

- **Every pull request now runs real-world workloads** — `tar -x` of a 300-file tree, a git clone plus commits, `rm -rf` — with write caching off and on, over a simulated WAN, and fails if the round trips to the server rise more than 5%. Locally: `task test:workload`.
- All benchmarks moved from a dedicated self-hosted runner to GitHub-hosted runners (throughput weekly and on releases, as a trend). The [performance page](https://docs.gmountie.dev/performance) charts both, including the new workload round trips.

### Tests

- The end-to-end harness now mounts exactly like a user: production FUSE settings, the client cache on, and the production gRPC transport (connection pool, 16 MiB messages, HTTP/2 windows, keepalive). Previously it ran a hand-assembled subset of each.

## [v0.34.0-alpha.1] — 2026-12-06

Server image only — the binaries and the chart's values are unchanged from v0.34.0-alpha.0.

### Security

- **Server image: 28 base-image vulnerabilities → 0** (trivy; 7 were high). The image moves to Alpine 3.25, applies the base's latest package fixes at build time on every release, and no longer ships what the server never uses: OpenSSL, zlib, the `apk` package manager and busybox's HTTPS client. busybox (`getent`/`id` for identity mapping, `wget` for the health check), musl and the CA bundle stay. The compose demo's init container uses the same Alpine.

## [v0.34.0-alpha.0] — 2026-12-06

**Upgrade if you use write caching (`wal.enabled`).** No config, wire or on-disk changes.

### Fixed

- **Write caching: removing a non-empty directory reported success.** The removal was deferred without checking the server's entries; the server then refused it at flush and quarantined it together with every later change beneath that directory. `rmdir` now fails right away with `ENOTEMPTY` (or `ENOENT`/`ENOTDIR`), as on a local filesystem. git hits this constantly on its ref directories.

### Helm chart

- Published on [Artifact Hub](https://artifacthub.io/packages/search?repo=gmountie-server) with per-version change notes, the prerelease flag for alpha releases and the server image for security scanning.
- Release charts are signed with cosign (keyless), like the images. Verify with `cosign verify ghcr.io/gmountie/charts/gmountie-server:<version> --certificate-identity-regexp 'https://github.com/gMountie/gMountie/' --certificate-oidc-issuer https://token.actions.githubusercontent.com`.

### Tests

- End-to-end tests now run write caching with its shipped defaults (the group commit was never exercised before), plus a git clone/commit/gc/fsck workload and a working-directory-across-flush check.

## [v0.33.0-alpha.1] — 2026-12-06

**Upgrade if you use write caching (`wal.enabled`).** Since v0.32.0-alpha.0 a write could be persisted with the bytes of the write that followed it (silent data corruption). Every fix below was found by running git, rsync and tar on a write-caching mount at 40 ms RTT. No config, wire or on-disk changes.

### Fixed — write caching

- **Data corruption under group commit.** A write waiting for its log batch still referenced the FUSE request buffer, which is reused for the next request, so the log could store the next write's data instead (a cloned repo's `.git/config` came back holding part of a PNG). Writes now own their data.
- **Working directory lost after a flush.** A directory created with write caching changed inode number once it reached the server, and processes inside it lost their cwd (`git gc`: "Unable to read current working directory"). The kernel keeps the original inode.
- **Writes to read-only files refused.** git creates object files `0444` and writes them through the open handle; replaying those writes on the server failed with EACCES and the writes were quarantined. The server now lets the file's owner write them (the same owner override as the Linux NFS server).
- **Read-your-own-writes gaps:** readlink (`git commit`: "Stale file handle"), listxattr and access of not-yet-flushed entries are served locally.

### Fixed — multi-client coherence

- New symlinks (dangling ones especially) are pushed to other clients; they were filtered out of change notifications.
- Writes through a file that was renamed while open now invalidate other clients' view of the new name (they kept the old content).
- With write caching, listing a directory that holds pending changes beneath it includes them, and a flush is no longer cut short by an interrupted FUSE request (rare EIO on rename).

### Performance

- Client cache: invalidating a directory subtree uses an index instead of scanning every cached entry.
- Server: directory listings stream to the client instead of being built in memory first.
- Server: `getent` misses for unmapped ids log at debug level, not as warnings.

## [v0.33.0-alpha.0] — 2026-12-06

Helm chart only — the server and client are unchanged from v0.32.0-alpha.0.

### Helm chart

- **`identity.enforce: true`** renders the root preset for kernel-enforced identity mapping (read-only root, no privilege escalation, only SETUID/SETGID/CHOWN + the admin DAC caps) instead of a hand-copied `securityContext`.
- **⚠ `podSecurityContext` now defaults to `{}`.** The chart adds `fsGroup: 1000` (`fsGroupChangePolicy: OnRootMismatch`) only while the server runs non-root; under `identity.enforce` none is set, so the kubelet never chgrps a volume shared with other workloads. An explicit `podSecurityContext.fsGroup` still wins.
- **`persistence.existingClaim`** serves an existing PVC at the first volume's path (no chart PVC is created).
- **TLS wiring:** a keypair from `tls.existingSecret` or the chart-issued `gateway.certificate` Secret is mounted at `/etc/gmountie-tls` and becomes `server.tls.cert_file`/`key_file`; behind a re-encrypting Gateway `min_version` defaults to `"1.2"` (Envoy's upstream cap). Explicit config values win.
- Chart CI: `scripts/chart-test.sh` lints the chart and checks what the `ci/*-values.yaml` sets render.

## [v0.32.0-alpha.0] — 2026-12-06

### ⚠ Breaking changes

- **Client TLS default is now `auto`** (was `verify`). With a `ca_file`/`ca_pem` it is strict verification as before. Otherwise a certificate that chains to the system roots is accepted (never pinned), and anything else — a self-signed server, e.g. the quickstart — is trusted on first use and pinned in `known_hosts`; the pinned fingerprint is logged once and printed in the server's first-run banner. Set `server.tls.verify: verify` to keep strict verification without a CA file.
- **`gmountie fingerprint --verbose` is now `--details`** (the local flag shadowed the global `-v`).
- **Helm chart defaults:** `statePersistence.enabled`, `statePersistence.retain` and `persistence.retain` are now `true` (the self-signed certificate survives restarts; `helm uninstall` no longer deletes data). The readiness probe is an exec of `/readyz` on the ops loopback (TCP when ops auth is set).
- **Compose:** a `state-volume` holds the TLS certificate and write-caching state (the read-only root made the quickstart server exit at start).
- `gmountie unmount <path>` fails for a path that does not exist (it printed "Unmounted", rc 0).

### Performance

- **Write caching: the local write log is group-committed** (`wal.commit_delay`, default 50 ms; always committed before an fsync, a flush to the server or an unmount). 3000-file `tar x` at 40 ms RTT: **83 s → 4.5 s**. A client *crash* can lose at most the last window of writes nobody fsynced (a suffix). `0` restores one durable commit per operation.
- Client cache: invalidating a file no longer scans the whole data cache; the getxattr/access side caches are bounded. Server: the delegation gen fsync no longer holds the arbiter lock.

### Fixes — data integrity

- **Server (write caching):** a gen fenced while its Apply stream was running no longer lets the rest of the batch land; grants absorbed into a wider one keep their gens (fenced with it, reported in `held_gens`); a broken Apply stream records the ops it applied (and checkpoints every 256) so they are not replayed; each WAL op runs as its own caller; a restart no longer restores already-fenced grants; a recall to a holder that stopped reading no longer blocks forever.
- **Client:** open file handles follow renames (log rotation): writes, cache invalidations and an fd reopen after a server restart use the file's current name; a handle on an unlinked/replaced file is detached instead of touching whatever now has the name.
- **Client (write caching):** a rewritten file (`O_TRUNC` + large write) could be stored with its first MiB zeroed — direct wire writes overtook the deferred truncate; `fallocate`/`lseek`/`copy_file_range` on a file created under write caching failed with `EBADF`; a buffered write could land after a punched hole; `fsync` right after a server restart failed with `EIO` instead of retrying.
- **Client:** `fallocate` keep-size/punch-hole no longer inflates the cached size; a write racing `fsync` is no longer skipped by the close-time flush; a failed non-contiguous write is no longer sent later; a stale disk chunk read during an invalidation can no longer be re-cached.
- **Server:** graceful shutdown ends the mount-lifetime streams (it always ran into the deadline and hard-stopped); directory listings stat entries relative to the directory, not the server's working directory.

### UX

- CLI errors print once, without the usage text, as one actionable line — TLS failures get their own explanation (they read "unreachable — check the firewall"); client per-call log lines are debug-level.
- `mount` checks the mountpoint before prompting for a password; `ls -s host:port`; `config show --effective` resolves like the CLI and shows `<unset>` for empty secrets; `mount.type` may be omitted.
- Docs: TLS and macOS troubleshooting; the error catalog lists real strings.

### Observability

- Server metrics: `gmountie_server_fs_errors_total{volume,op,errno}` (filesystem errors returned in-band — a full or failing disk was invisible; ENOSPC/EIO/EROFS/… are also logged, rate-limited), `gmountie_delegation_fences_total{reason}`, `gmountie_delegation_recall_failures_total`, `gmountie_delegation_grants_dormant`, `gmountie_wal_applies_fenced_total`.
- `gmountie status` shows the cache, the write cache (pending ops/bytes and age, failing flush, quarantined writes) and each daemon's log; `--json`.
- Warnings when cached writes keep failing to reach the server, and when an operation retries for more than 10 s. `--daemon` mounts log to a per-mountpoint file, rotated at 10 MiB.

## [v0.31.0-alpha.0] — 2026-12-05

### Fixes — write caching (found dogfooding v0.30.0-alpha.0 over a 40 ms link)

- **Writes into new directories failed (`EACCES`) on squash-mapped volumes.** Files and directories created while their creation was still deferred showed as owned by `nobody`, so with `default_permissions` (squash mapping) the kernel refused the user's own creates inside them (`tar x` failed). Deferred creates now carry the identity the server will create them as.
- **An unmount could leave the last deferred writes unflushed** — and the next mount then lost them. Two causes: the unmount returned (and the CLI exited) while the final flush was still running in another goroutine; and writes drained from the kernel's late file releases arrived after the final flush's snapshot. The final flush now runs to an empty log before the delegation is released, and every unmount path waits for it and reports its error.
- **A holder whose Recall stream dropped was fenced at once** when another client showed up — even while it was still alive (e.g. finishing that final flush), discarding its writes. An unreachable holder now gets `server.delegation.reclaim_wait` to flush, release or reconnect, like a disconnected one.
- **Faster:** the kernel's `security.capability` probe before each write to a deferred file is answered locally (it cost one round trip per file).
- **A fenced client's writes are kept, not discarded.** When another client takes a volume over while a write-caching client is away (asleep, offline past `reclaim_wait`), the absent client's un-flushed writes still must not be applied — but they now go to its quarantine (`gmountie wal status`, reason `fenced`) with their data instead of being thrown away, so non-conflicting work can be recovered.

Measured (3000 files / 526 directories, `tar x`, 40 ms RTT): 580 s without write caching → **87 s** with it (6.7×), all data on the server 1.5 s after `tar` returned; a server `kill -9` mid-extract, a 90 s client freeze, and a laptop-sleep emulation (process frozen + link dropped past session grace and `reclaim_wait`) lost nothing — the sleeping client reclaimed its grant on wake; with a second client writing meanwhile, the second client's data won and the sleeper's writes were quarantined.

## [v0.30.0-alpha.0] — 2026-12-04

**Upgrade servers before clients** (wire changes: `Aborted` for unknown sessions, Recall-stream hello, `ReleaseDelegations`), and unmount write-caching clients before upgrading a server that has a delegation policy set.

### ⚠ Breaking changes

- **Server write caching is off by default.** New `server.delegation.policy` (`off` | `exclusive` | `subtree`, default `off`). With `off` the server issues no write delegations, does not open `watermark.db`, and refuses `Apply`/`Recall` — WAL-enabled clients write through (and stop reopening the Recall stream). Set `exclusive` (single writer: no grant while another mount is attached) or `subtree` (previous behaviour, experimental multi-writer) to enable it. A WAL client that still holds unflushed ops from before the switch keeps them (retried, never dropped) until the server enables a policy again — unmount WAL clients before switching a server to `off`.

### Fixes — client cache (found by the new torture harness)

- **A peer's change could be missed for good.** Two races let a stale attribute or listing back into a client's cache after a push invalidation, where it was then trusted indefinitely: a fetch that sampled the server just before the invalidation, and a disk-tier load that read the old entry while the invalidation was deleting it. Both are now guarded by a per-path invalidation generation — as are the other ways an entry reaches the cache: a directory listing priming its children, the attrs a create/mkdir/setattr returns, the negative entry after an unlink, revalidation re-stamps and in-place size/mtime bumps. An invalidation also now deletes the disk copy before the memory copy, so a lookup racing it can no longer reload and keep the old entry.
- **A create right after another client deleted the same name could fail** (`ENOENT`, or `EISDIR` when the name had been a directory): the kernel still used its cached dentry for the old object. On Linux, an operation addressed by path to an inode whose path has vanished on the server now returns `ESTALE`, which makes the kernel redo the path walk with a fresh lookup.
- **Writes could land on the wrong file after another client renamed it.** The kernel keeps name→inode entries for `fuse.entry_timeout`; after a peer renamed a file away, a local open of the old name could reach the moved inode and write to a different file. Push events now invalidate the kernel's dentry/attr/page caches too (Linux and macFUSE; FUSE-T still relies on the timeouts).

### Fixes — write caching

- A writer whose changes spread across the tree (common-ancestor = volume root) could never obtain a write delegation, so its WAL never deferred anything. The volume root is now requestable (sent as `.` on the wire).
- **A server restart discarded every client's unflushed writes.** Graceful shutdown ended each session through the client-death path, which revokes its delegation gens; after the restart the server fenced the reattached clients' pending ops (`ESTALE`) and the clients dropped them. Shutdown (including grace reaps of clients that detach during the drain) no longer releases delegations, so a restart now behaves like a crash: pending ops are replayed and deduplicated.
- **Read-your-own-writes after a truncate.** An extending truncate of a pending file read back short (the zero-filled tail was missing, also after renaming it); a shrinking truncate of a server file still served the server's bytes past the new end.
- **`ENOTDIR` after replacing a file with a directory.** With the unlink and mkdir both pending, lookups and listings under the new directory went to the server, which still had the file. Pending deletes and pending directories now hide the server's view beneath them. (Hardening: overlay inode numbers no longer overlap real ones or the root's.)
- A synchronous rename into a directory that existed only in the WAL failed `ENOENT` (the server had not seen the directory yet); it now flushes first.

### Write caching: grant lifetime (reclaim)

- **A returning client's replay could overwrite another client's newer writes.** After a server restart (or when a write-caching client was cut off), the server had forgotten which client held which region, so a second client could write there and the first one's later replay overwrote it. Delegations now belong to the client's WAL, not its session: the grant table is persisted, a client that comes back reclaims its grants (same generation, its pending writes stay valid), and another client that wants the region waits up to **`server.delegation.reclaim_wait`** (default 30 s) for it. If it does not return in time its delegation is fenced and its un-flushed writes are rejected — logged as data loss on that client — instead of silently overwriting the newer data.
- A session reap no longer revokes the client's delegation outright (it may only have been cut off): the grant stays dormant until it is reclaimed, contended, or **`server.delegation.dormant_ttl`** (default 7 days) expires.
- A clean unmount releases the client's delegations, so the next client does not wait. A reconnecting client learns at once (from the server's answer to its Recall-stream hello) which of its delegations were fenced while it was away, instead of at its next failed flush; a client returning after the window with nobody else around keeps its delegation.
- **Wire:** `RecallAck` gains `volume`/`wal_epoch` (a hello sent on every Recall-stream open) and `RecallMsg` gains `hello_reply`/`held_gens` (the answer); new `RpcFs.ReleaseDelegations`. Grant, fence and dedup keys now use the authenticated principal (they used the bound identity's, which is empty on a non-root server): pending write-cache ops recorded by older clients are not deduplicated against their earlier watermark — unmount write-caching clients before upgrading.

### Write caching: bounded resources

- **The deferred write log is bounded.** New client keys `wal.max_pending_ops` (10000) and `wal.max_pending_bytes` (64 MiB): at the cap a write waits for a flush, and fails with `EIO` after `wal.flush_timeout` (60 s) if the server is not draining the log — memory no longer grows without bound while a server is unreachable.
- **A crash backlog no longer OOMs the server**: the startup replay goes through the same bounded Apply batches as a normal flush (it sent one unbounded stream).
- Every background flush (interval, cap drain, unmount) is bounded by `wal.flush_timeout`; `fsync` reports `EIO` instead of success when the write log cannot be read; pending-state checks no longer scan the whole log on every fsync, tick and write.
- The server chart refuses to render with `config.server.delegation.policy` set but `statePersistence.enabled=false`.
- **Writes the server refuses are kept, not discarded.** If the server permanently rejects a deferred write (for example its directory was removed by someone else meanwhile), it and the queued writes on the same paths are quarantined with their data in `<cache.path>/<volume>/wal-quarantine.jsonl`, those paths are written synchronously from then on, and the rest of the queue still flushes. New command **`gmountie wal status <volume>`** lists them (`--clear` drops them).

### Fixes — reconnecting after a server restart

- **The first operations after a server restart could fail.** A request still carrying the old session id was refused with `NotFound`, which the client reported as `ENOENT` (a rename of an existing directory "not found"), or, for a mutation retried across the session change, `EIO`. An unknown session is now `Aborted` ("not executed"): the client retries it on its re-established session, for every kind of operation (path mutations only bail if an earlier attempt may already have executed). fd operations on a lost session reopen their fd instead of failing `ESTALE` (**wire contract change**).
- **Unmount right after a restart left writes behind.** The final write-cache flush failed while the session was still recovering, the writes stayed in `wal.db` for the next mount, and unmount reported success. The final flush now retries transient failures for up to 30 s, and unmount returns an error if writes still could not be flushed.
- Clients reconnect within 5 s of the server coming back (gRPC's default reconnect backoff grows to 2 minutes).

### Testing

- New model-checked torture harness (`test/e2e/torture`): seeded random op streams on one or two real mounts, checked against an in-memory model, plus server crash/graceful-restart scenarios. All scenarios run in CI.

## [v0.29.0-alpha.1] — 2026-12-03

(`v0.29.0-alpha.0` was withdrawn: its tag did not match the built commit. Use alpha.1.)

### ⚠ Breaking changes

- **Client cache format v3.** Cached chunks now record the server attr version they were read under; existing disk caches are wiped on first open.
- **Default identity mapping is no longer root.** A volume with no `mapping` block (or a `squash` block without `uid`/`gid`) now squashes to nobody (`65534`) instead of `uid 0`/`gid 0`. Mapping clients to root — `squash` to 0, or any `static` user with an omitted/zero `uid`/`gid` — is refused at startup unless the mapping sets `allow_root: true`. **Upgrading a root-run server whose volumes had no mapping:** either add `mapping: {mode: squash, uid: <owner uid>, gid: <owner gid>}` (recommended), or `allow_root: true` to keep the old behaviour, or `chown -R 65534:65534` the volume.
- **Wire (from #182): upgrade servers before clients.** `RecallAck` gained `done`/`fserr` (abort signalling) and the server arbitrates reads and `Apply` against delegations.
- **Compose requires an explicit image tag.** `GMOUNTIE_IMAGE_TAG` has no `latest` default anymore (only stable releases move `latest`, so it pointed at an old build).

### Fixes — client cache (default on)

- **Deletes and renames now invalidate other clients.** The server's per-subscriber access filter checked existence of the already-removed path, so every delete and rename event was dropped and peers served removed entries until the attr TTL expired.
- **Reconnects and remounts no longer trust stale cache.** The first Subscribe heartbeat used to mark the whole cache trusted — including a previous mount's disk tier and entries cached before a stream drop. Trust is now per entry (trust epochs); entries from before a stream transition revalidate once.
- **Chunks are version-checked.** Each cached chunk records the attr version it was read under and is served only while that version is current; a short tail chunk only marks EOF if it ends at the current size (fixes stale EOF after extending writes).
- **Rename-over (atomic save) no longer serves the replaced file** from the disk tier after memory eviction.
- **Read-your-writes across fds and correct `ftruncate`/`futimens` ordering.** Small coalesced writes are acknowledged before reaching the server; reads and `SetAttr` on the path now flush them first (no extra RPCs — `cp -a` RPC counts are unchanged, and its preserved mtime is no longer clobbered by a later flush).
- Stale re-insert of a chunk sampled before a concurrent invalidation (memory tier) closed; cache directory and chunk files are now private to the user (0700/0600).
- The server sends a heartbeat as soon as a subscription is registered, so a fresh mount trusts its cache within one RTT (npm install: ~2000 fewer revalidation RPCs).
- `gmountie serve` first run on a root server: the generated volume directory is handed to the default squash identity (nobody) and the mapping is written explicitly.

### Fixes — server hardening

- **Login floods are bounded.** argon2id verification (pre-authentication) runs in a bounded number of slots; excess attempts get `Unavailable`. Unknown usernames cost the same as wrong passwords (no timing oracle).
- **Sessions that never attach a Keepalive are reaped** after the grace period; a stale stream's late close can no longer reap a live session. New `server.session.max_open_files` (default 16384) caps fds per session (`EMFILE`).
- **ACL reload ends the sessions of deleted basic-auth users** (they kept working under `default_allow: true`).
- Metric volume labels are limited to configured volumes (`_unknown` otherwise). `gmountie serve -v` now enables debug logging.

### Maintenance

- Go 1.26.11, grpc 1.85, protobuf 1.36.12, `golang.org/x/*` updates (clears all govulncheck findings); Alpine 3.24 base image; go-task no longer a module dependency.
- The post-release perf run is opt-in (`run_perf` input on the release workflow).
- CI runs the identity-enforcement tests as root (`test-root` job).

## [v0.21.0-alpha.0 … v0.28.0-alpha.0] — 2026-06-18 … 2026-06-26

### Headline features

- **Write caching (experimental, default off).** Client write-ahead log with subtree write-delegation and server-mediated recall (`Recall` stream, `Apply` RPC, per-`wal_epoch` dedup watermark and generation fence). Gated behind `wal.enabled` (default `false`) — not yet recommended; see [Delegation & Recall](design/delegation-recall.md).
- **`--set key=value` config overrides** on `mount`/`ls`, plus `GMOUNTIE_<KEY>` env overrides for every client config key (struct-derived, validated).
- **macOS client:** cgofuse adapter for FUSE-T (incl. the FSKit backend, auto-selected on capable Macs), go-fuse for macFUSE, `fuse.auto_xattr`, and macOS→Linux xattr flag translation (Finder copies work).
- **WAN performance:** `rpc.connections` gRPC connection pool (default 4), `CAP_HANDLE_KILLPRIV_V2` (`fuse.handle_kill_priv`, default on), xattr-names priming from directory listings, the Access-RPC flood removed (`default_permissions` + access cache), and the npm-over-WAN metadata storm fixed.
- **Observability:** client metrics via `GMOUNTIE_METRICS_ADDR`; server counters for session reaps by reason, auth/authz denials, TLS reload failures; deeper `/readyz`.
- `--rpc-timeout-meta` / `--rpc-timeout-io` flags and a self-diagnosing mount-endpoint timeout.

### Fixes

- Async disk-persist could resurrect invalidated chunks (#141); rename now invalidates the whole subtree (#159); executables on a mount can be run (`__FMODE_EXEC` stripped).
- Chart: Gateway API exposure, config-merge fix, PVC sub-path, optional state PVC.

## [v0.17.0-alpha.0 … v0.20.0-alpha.0] — 2026-06-10 … 2026-06-14

### Headline features

- **Client certificate auto-renewal.** An opt-in `renew.*` config block (or a
  token-mode `GMOUNTIE_CREDENTIALS` bundle carrying just an endpoint and bearer
  token) enables automatic short-lived client certificates. On mount, the client
  performs a profile-fetch → CSR-generation → bearer-token exchange to mint an
  in-memory ECDSA cert; a background goroutine renews it before expiry (default
  lead time: 8 h) with exponential backoff. The private key never leaves process
  memory, and a failed renewal never tears down a running mount. Any HTTP service
  that accepts a CSR and returns a signed chain works as the exchange endpoint
  (`GET /profile`, `POST /renew`).
- **Server: volume-scoped client certificate SANs.** The server's mTLS verifier
  accepts `gmountie://vol/<volume-name>` and `gmountie://vol/*` URI SANs as
  the volume-scope claim in a client certificate. Policy is default-permissive
  (a cert with no `gmountie://vol/…` SAN may mount any volume); adding the SAN
  narrows access to the named volume only.

- **Single-RPC `SETATTR`.** A kernel `SETATTR` (`chmod`, `chown`, `truncate`, `touch`, or any combination) is now one `SetAttr` RPC carrying a FUSE-style `FATTR_*` bitmask and returning the final attrs — previously it fanned out into up to 4 serial per-field RPCs plus a trailing `GetAttr` (up to 5 RPCs → 1).
- **READDIRPLUS attr priming.** The new server-streaming `ReadDir` optionally carries per-entry attributes; the client primes its attr cache from the listing so the kernel's per-entry `LOOKUP`s are local hits. `ls -la` over N cold files: 1+N RPCs → 1.
- **Large directories no longer fail.** Directory listings were a single unary reply subject to the 16 MiB message cap — very large directories returned `EIO`. `ReadDir` streams the listing in batches with no ceiling.
- **Single-RTT `mkdir` and `ln -s`.** `MkdirReply` and `SymlinkReply` carry the new entry's attrs, eliminating the post-create `GetAttr`.
- **Retryable `WriteAndFlush` and `CopyFileRange`.** Both now carry a `request_id` and flow through the server's per-session idempotency cache, so a transient failure retries safely instead of risking a double execution.
- **Open files survive a server restart.** When a `gmountie serve` process restarts, open file descriptors no longer break: the client transparently reopens each handle against the new session and the application's reads/writes resume without an error — no external session database. To stay safe for multi-client volumes the server now mints a per-process **boot epoch** (`boot_epoch` on `SessionCreateReply`, an additive field): the client reclaims a handle only when the epoch changes (a true restart, where no other client could have mutated the file while the server was down) and fails cleanly when the same process merely reaped an idle session past its grace period. Reopen flags are sanitized (`O_CREAT`/`O_EXCL`/`O_TRUNC` stripped) so a reclaim never truncates the file being written, and the handle reopens under the original opener's identity. Byte-range locks are not re-asserted across a restart, and an unlinked-but-open file cannot be recovered (its path is gone). See [Reliability & Recovery](design/reliability-and-recovery.md).

### Fixes

- **SQLite WAL mode no longer `SIGBUS`es (and bricks) the database over a mount.** Opening a SQLite database in WAL mode used to crash with `Bus error` — SQLite `MAP_SHARED`-mmaps the `-shm` sidecar, which the kernel can't back over FUSE — and the leftover `-wal`/`-shm` pinned the DB in WAL so every subsequent open crashed too, leaving it unopenable until the sidecars were deleted on another filesystem. The client now opens `*-shm` sidecars with `FOPEN_DIRECT_IO`, so the kernel refuses that mmap with a clean error: SQLite returns a normal I/O error instead of bus-faulting, and the DB stays openable (data was never corrupted). A new `fuse.direct_io` knob (default off) forces direct-IO on every handle for general `MAP_SHARED` mmap workloads (LMDB, SQLite `mmap_size>0`). For a working journal on the mount use `PRAGMA journal_mode=DELETE`.
- **`gmountie status` shows session health (no more zombie "active" mounts).** When a mount's session could no longer authenticate (revoked/expired cert), every FS op returned `Permission denied` while `status` still reported the mount `active`. The running mount now heartbeats its session-liveness into its on-disk record, and `status` adds a `STATUS` column: `active`, `degraded` (process alive but session locked out / reconnecting), or `stale` (heartbeat stopped — daemon wedged). Old records with no heartbeat read as `active`.
- **`gmountie unmount` is now idempotent and honest about busy mounts.** A busy unmount (open files under the mount) used to wait 10 s and then fail with `rc=1` even though the lazy detach succeeded, and a second `unmount` of an already-detached path failed with `rc=1` (`not mounted`). Unmount now succeeds (`rc=0`) as soon as the mountpoint detaches — reporting that a background process is still draining open files — and treats an already-unmounted path as success. Only a mount still attached after the timeout is an error.
- **`gmountie mount --daemon` reports the real failure reason.** A background mount that failed on a local condition (e.g. the cache lock when the volume is already mounted) surfaced only as a generic `daemon child exited before signalling mount ready` timeout, with the real cause buried in `mount-daemon.log`. The child now sends its actual error up the ready pipe so the parent prints it directly; re-mounting an already-mounted path also fails fast with a clear message before any certificate is minted.
- **`GMOUNTIE_FUSE_*` environment variables were silently ignored** (no Viper env-mirror registration). Fixed. *(Since v0.28 every client key is overridable as `GMOUNTIE_<KEY>`, e.g. `GMOUNTIE_FUSE_ATTR_TIMEOUT=2s`; the `*_SECS` names are gone.)*

- **fd reap race eliminated.** A grace-expiry reap, revocation, or `Release` RPC could call `File.Release()` while a `Read`/`Write`/`CopyFileRange` handler was mid-`pread`/`pwrite` on the same fd — `EBADF` at best, fd-number reuse reading the wrong file at worst. `FileEntry` now carries an atomic refcount: the fd table holds one ref, each in-flight op holds one, and the underlying file closes only when the last ref drops. Removing an entry from the table is still immediate (so the open-files metric and the fd slot are freed promptly); only the `os.File.Close` is deferred.
- **`WaitForReady` on streaming Read/Write.** A server restart or transient network drop no longer burns the retry window: the stream-open call parks and waits for the connection to come back instead of returning `Unavailable` immediately.
- **Bounded `Connect()` during mount.** Session establishment in `gmountie mount` is now capped at 3× the metadata timeout; a half-open or unresponsive server at connect time can no longer hang the process indefinitely.
- **Per-call timeout on session recovery.** Each reattach attempt inside the reconnect loop runs its `Resume`/`Create` calls under a shared 5 s budget; a TCP-reachable but unresponsive server can no longer stall the recovery path for the full retry window.
- **Parent-directory attr invalidation on mutations.** Remote mutation events (`MUTATED`/`DELETED`/`RENAMED`) and local `unlink`/`rmdir`/`rename` ops now eagerly invalidate the parent directory's cached attributes, fixing stale mtime (up to the 5 min attr TTL) that broke mtime-sensitive tools like `make` and `rsync`.

### Improvements

- **`NewClient` readahead defaults fixed (library importers).** `NewClient` was populating `PerFileConfig` with hard-coded constants that were 16× smaller than the config defaults for `ReadaheadChunkBytes` and used 1 instead of 4 for `ReadaheadWindow`. Any `pkg/client` importer that relied on `NewClient` without explicit overrides got readahead that never fires in practice (1 MiB chunk at 3-read threshold → effective prefetch for sustained sequential reads, but only if the workload happened to exceed those constants) and a window that stalled the pipeline at one in-flight chunk. Now `NewClient` reads from the same `config.Default*` constants that the CLI uses.
- **Configurable FUSE attr/entry timeout knobs.** `fuse.attr_timeout` and `fuse.entry_timeout` are settable (default now 1 s).
- **WAN throughput: deeper default readahead window + pinned gRPC flow-control windows.** The default `rpc.readahead_window` is raised 4 → 16: a shallow window stutters under WAN RTT (the throughput investigation measured a window of 4 reaching only ~71% of a 100 Mbit / 50 ms link vs ~82% at 16), and 16 × 1 MiB in flight per sequential reader is harmless on LAN. Two new knobs, `rpc.initial_conn_window_bytes` (default 16 MiB) and `rpc.initial_stream_window_bytes` (default 8 MiB), pin the gRPC HTTP/2 connection- and stream-level flow-control windows so a single connection can fill a high-bandwidth-delay link that gRPC's BDP autotuner under-serves (a 1 Gbit / 50 ms single stream measured ~36 vs ~52 MiB/s raw TCP; pinning lifted it +31% and left a 100 Mbit link unchanged). Set both to `0` to restore gRPC BDP autotuning; setting either one nonzero disables autotuning globally, so set the two together.
- **Readahead partial-prefix serve; tail-only live fetch.** A FUSE read whose leading bytes are covered by warm prefetch chunks no longer discards that work: the covered prefix is served from cache and only the uncovered tail is fetched live, keeping the FUSE read result full-length (a short read signals EOF to the kernel). The Observe call is issued once for the combined cache+live extent so the sequential detector advances correctly and in-flight chunks overlapping the live tail are evicted cleanly.

- **`server.session.idempotency_cache_size` config knob; default raised 256 → 4096.** With kernel writeback the client keeps up to 64 `WRITE`s in flight per session, each retried with a stable `request_id`. At the old size the LRU could evict an in-flight entry and cause the retry to re-execute the write. 4096 entries ≈ 400 KiB/session; raise further when sustained per-session `WRITE` concurrency approaches a few thousand. Set via `server.session.idempotency_cache_size` (env `GMOUNTIE_SERVER_SESSION_IDEMPOTENCY_CACHE_SIZE`); `0` or unset delegates to the default.
- **`volumePeekStream` per-frame mutex fast-path.** Once a streaming RPC's volume is pinned, the per-`RecvMsg` mutex acquisition is skipped for the rest of the stream — no lock contention on the hot read path after the first frame.
- **Mutation events cost nothing when nobody listens.** Every successful mutation used to pay a post-mutation stat (the Write path: one `openat2`+`fstatat`+`close` per RPC) to seed the cache-invalidation event's version, even with zero subscribers on the volume. The emit helpers now skip both the stat and the emit when the volume has no `Subscribe` stream attached; a subscriber attaching mid-mutation starts Unverified and revalidates, so nothing is missed.
- **Per-op credential switch no longer re-reads baseline groups.** The server's own supplementary groups are constant for the process lifetime; they're now read once and cached instead of one `getgroups` syscall plus a slice allocation on every identity-switched operation.
- **Experimental, opt-in: pre-credentialed executor for constant-identity volumes.** `squash` and `static` volumes can route filesystem ops through a small pool of OS threads whose fs credentials were switched once at startup, instead of paying a thread pin + ~9 credential syscalls around every operation. One pool exists per distinct identity (uid/gid/groups/capability mode), shared across volumes and principals. **Off by default** (`server.identity.executor_workers: 0`): micro-benchmarks put the executor's dispatch overhead (~11.5 µs) well above the per-op switch it replaces (~1.2 µs stubbed; plausibly ~6 µs with real credential syscalls), so it ships disabled pending the release perf series; enable with a positive worker count (suggested: 4). `system` and `passthrough` modes always keep per-op switching (their identities can change between requests), as does any volume where pool startup fails (e.g. insufficient privilege).

### ⚠ Breaking changes (wire protocol)

Protocol v-next: **client and server must upgrade together** — a mixed pair fails with `Unimplemented` on the affected ops.

- **Removed RPCs (and their messages):** `OpenDir`, `Truncate`, `Chmod`, `Chown`, `Utimens`, and the `Compound` batch family. Directory listing goes through `ReadDir`; attribute changes through `SetAttr`. `Compound` never had a caller — READDIRPLUS covers the directory-walk case it was built for.
- **New RPCs:** `SetAttr` (unary, `FATTR_*` bitmask, returns final attrs) and `ReadDir` (server-streaming, optional per-entry attrs).
- **Message changes:** `MkdirReply` and `SymlinkReply` gained `attributes`; `WriteAndFlushRequest` and `CopyFileRangeRequest` gained `request_id`.
- **`server.compound_max_parallel` config knob removed** (the Compound dispatcher it bounded is gone).

---

## [v0.16.0-alpha.0] — 2026-06-09

### Headline features

- **Resilient mount retry.** Transient FS-RPC failures retry inside a wall-clock window (`rpc.retry_window`, default 60 s; `0` = fail-fast) with a fresh per-attempt deadline, exponential backoff, and `WaitForReady` dialing — a network blip no longer surfaces `EIO` to applications. A session-change guard keeps idempotent reads retrying across a reconnect while fd ops and path mutations stop immediately when the session was reaped.
- **`get.gmountie.dev` installer.** `curl -fsSL https://get.gmountie.dev | sh` installs the CLI from GitHub Releases (`website/static/install.sh`): resolves stable-then-newest-prerelease, verifies the archive against `checksums.txt`, optional cosign verification; covered by shellcheck + unit tests + a live smoke job in CI.

### ⚠ Breaking changes

- **`server.session.grace_period` default raised 30 s → 60 s** (and is now configurable). The grace period must stay ≥ the client's `rpc.retry_window` for transparent resume.
- Client retry behaviour changed: operations that previously failed on the first transient error now retry for up to `rpc.retry_window`. Set `rpc.retry_window: 0` for the old fail-fast behaviour.

## [v0.15.0-alpha.0] — 2026-06-07

### Headline features

- **Server-side `copy_file_range`.** Intra-volume copies execute entirely on the server — one RPC instead of streaming bytes through the client; reflink-capable filesystems (Btrfs, XFS, NFS 4.2) make large copies near-instant.
- **`lseek` `SEEK_DATA`/`SEEK_HOLE`.** Sparse-aware tools (`cp --sparse`, `rsync --sparse`, `tar -S`) can skip holes efficiently.
- **xattr writes** (`setxattr`/`removexattr`) behind a server-side namespace allowlist (`user.*` plus the four POSIX-ACL names); other namespaces get `EPERM`.
- **Server TLS leaf live-reload.** Both the gRPC and ops listeners pick up a renewed cert+key from disk at the next handshake (stat-stamped `GetCertificate`, fail-open to the last good pair) — cert-manager-style rotation no longer needs a restart, and existing sessions are never disturbed. Fingerprint-pinning setups: replacing the cert files changes the fingerprint clients must pin; nothing changes unless you replace the files.

## [v0.14.0-alpha.0] — 2026-06-04

- **Single-blob credential mount.** `gmountie mount` (and `ls`) accept a `--credentials` file or the `$GMOUNTIE_CREDENTIALS` env var carrying cert/key/CA/endpoint in one blob — cert-only (mTLS) auth with nothing else on the command line.
- `--volume` may be omitted: the client auto-resolves the volume when the server exposes exactly one.
- Go toolchain bumped to 1.26.4 for stdlib security fixes.

## [v0.13.0-alpha.0] — 2026-06-02

- **Config profiles.** Named client configs under `~/.config/gmountie/profiles/<name>.yaml`, selected with `--profile/-P` on `mount`/`ls`/`config show`; `gmountie profile list`. Secrets can come from `auth.password_command` or a 0600 `auth.password_file`.
- **CLI hardening.** New `gmountie status` and `gmountie unmount`; friendly config-validation errors; `config show` prints the file verbatim with secrets redacted, `--effective` shows the merged config; a foreground mount exits on external unmount.
- `/ops/acl/reload` echoes the loaded `revoked_serials`; release ldflags fixed after the module rename; SECURITY.md, CONTRIBUTING.md, and issue/PR templates added.

## [v0.12.0-alpha.0] — 2026-06-01

- **macOS client.** `gmountie mount` / `ls` build and run on darwin (via macFUSE or FUSE-T). The server stays Linux-only.

## [v0.11.0-alpha.2] — 2026-06-01

- Client accepts a hostname (not just an IP) as the server address; spurious keepalive-recovery noise fixed; chart probes default to a TCP dial of the gRPC port and `appProtocol` became configurable.

## [v0.11.0-alpha.1] — 2026-06-01

- Helm chart made deployable against the v0.11 server.

## [v0.11.0-alpha.0] — 2026-06-01

- **Inline TLS PEM config.** `tls.ca_pem` / `tls.cert_pem` / `tls.key_pem` accepted as alternatives to the `*_file` paths — container-native credential injection.

## [v0.10.0-alpha.0] — 2026-05-31

### Headline features

- **Mount-time referrals.** New `VolumeService.Resolve` RPC (ACL-checked, local by default); the client follows a referral to another endpoint at mount time.
- **Cert revocation without restart.** `auth.revoked_serials` cert-serial blocklist, `POST /ops/acl/reload` re-reads config / swaps the ACL snapshot / reaps revoked sessions, optional operator mTLS on the ops listener.

### ⚠ Breaking changes

- **Module renamed** `gmountie` → `go.gmountie.dev/gmountie` (vanity import). All library imports change.
- **`mount.type: vfs` removed.** The VFS multi-volume mounter and the desktop UI left the repo (future separate desktop repo). Only `type: single` is valid; `type: vfs` now fails with "invalid mount type".
- **`NewAppContext` signature changed (library users):** the `multiMountPath string` argument is gone.
- **`github.com/wailsapp/wails/v3` and `github.com/samber/slog-zap/v2` dropped from `go.mod`.** Downstream code that relied on them transitively must import them directly.

## [v0.9.0-alpha.0] — 2026-05-31

### Headline features

- **CLI/config UX overhaul.** sshfs-style shorthand `gmountie mount [user@]host[:port]/volume mountpoint`; interactive no-echo password prompt; `--daemon` background mounts; error remediation hints; new `gmountie ls` and `gmountie config show`; `gmountie fingerprint` emits a paste-ready client snippet; systemd units for serve and mount.
- Server/identity hot-path refactor (bound-FS wrapper cache, O(1) ACL, singleflight identity misses) plus a client reliability + cache-performance sweep (per-instance metrics dispatcher, binary chunk encoding, batched eviction).

### ⚠ Breaking changes (behavior)

- `gmountie serve` first run now **binds 0.0.0.0** (was 127.0.0.1), ships a working `shared` volume at `$XDG_DATA_HOME/gmountie/shared`, and generates a **random admin password printed once** (was the fixed `admin`). Rotate with `gmountie genpass`.
- The server **validates volume paths at startup** and refuses to start when a configured path is missing or not a directory (was: failed lazily at first I/O).
- Config files are written with 0600 permissions; `host:port` parsing is IPv6-correct.

## [v0.8.0-alpha.0] — 2026-05-30

- **Session ownership binding.** Sessions are bound to the caller identity at create; `Resume`/`Keepalive`/data RPCs from a different principal are rejected (closes cross-user `session_id` reuse under mTLS). Raw `session_id` values are redacted in logs (`session_fp` fingerprint instead).

## [v0.7.0-alpha.0] — 2026-05-29

- **Session-scoped authentication.** The argon2id password verify runs once per session; later RPCs authorize by `session_id` (fail-closed). Fixes the per-request-hashing throughput collapse under load; the client also stops re-sending basic-auth credentials once a session is live.

## [v0.6.0-alpha.0] — 2026-05-29

### Headline features

- **TLS everywhere (Phase 7).** Server TLS on every connection; zero-config self-signed cert auto-generation with fingerprint logging and `gmountie fingerprint`; client verification modes `verify` / `tofu` / `insecure` + `expected_fingerprint` pin.
- **Identity & kernel-native permission enforcement (Phase 1a/1b/2/3).** The authenticated principal — not the client-supplied uid/gid — is resolved through per-volume mapping modes (`squash` default / `static` / `system` / `passthrough`) and enforced by the kernel via per-op credential switching; `WhoAmI` RPC + client-side uid/gid rewriting (`--raw-ids` opts out); volume confinement via `openat2(RESOLVE_BENEATH)`; opt-in admin capabilities (`dac_read_search`, `dac_override`).
- **Per-user volume ACL** (`auth.users[].volumes`, `auth.default_allow`) and **mTLS auth** (`auth.type: mtls`, client-cert CN as principal).
- Failure-mode e2e suite (auth rejection, server killed mid-I/O, reconnect with open fds, ≥4 GiB files, concurrent clients); docs site migrated to Docusaurus; race-detector CI job + scheduled Trivy image scan.

### ⚠ Breaking changes

- **`auth: none` removed** — authentication is mandatory; unknown auth types fail closed.
- **Plaintext `auth.users[].password` removed** — only argon2id `password_hash` (PHC string) is accepted; generate with `gmountie genpass`. Startup fails on plaintext.
- **Client-supplied uid/gid is no longer trusted** for permission decisions (wire field is advisory); `AssumeUserMiddleware` deleted in favour of identity-bound filesystems.
- gRPC reflection is now opt-in (default off); ops endpoints bind loopback by default; per-connection DoS limits enforced.

## [v0.5.0-alpha.1] — 2026-05-27

- Release pipeline fix: upload SBOMs + signatures in a cosign-verifiable format.

## [v0.5.0-alpha.0] — 2026-05-27

- **Phase 6 — operations & packaging.** Hardened non-root container image (pinned base, healthcheck); compose credential hygiene; Helm `fsGroup` + default resources; SBOMs + keyless cosign signing on releases.
- **SP5 partial-consume pipelined readahead** — ≈2× sequential-read throughput on high-RTT links; new defaults `readahead_chunk_bytes: 1 MiB`, `readahead_window: 4`.
- **`Utimens` RPC** — `FATTR_ATIME`/`FATTR_MTIME` honored, writeback mtime fidelity.
- Server frame-buffer pooling on the streaming read path; declarative Bencher dashboard plots.

## [v0.4.0-alpha.0] — 2026-05-25

- **`WriteAndFlush` RPC (SP3)** fuses the small-file close tail (create-write-close 8→5 RPCs, ~1.9× faster); `Create` returns attributes so the post-create `Stat` is dropped; `Fsync` clears the dirty flag so a following close-`Flush` is a no-op.

## [v0.3.0-alpha.1] — 2026-05-25

- Interrupted FUSE metadata ops return `EINTR` (not `EIO`); idempotent metadata RPCs detached from FUSE-interrupt cancellation; redundant self-copy removed from streaming `Read`.

## [v0.3.0-alpha.0] — 2026-05-25

- **In-repo perf pipeline.** `perfbmf` CLI (bench parsing, substrate probes, BMF emit), release-gated Bencher upload, fio substrate job + named netem profiles, dedicated runner image. Fix: persist cache `Close` joins background sweeps.

## [v0.2.0-alpha.1] — 2026-05-25

- **Cache fsync reduction** — `meta.db` opened NoSync with periodic + close-time sync; no-op invalidation transactions skipped (~3× persistent-cache write throughput).

## [v0.2.0-alpha.0] — 2026-05-24

The Phase 1c–4d cycle, in one tag.

### Headline features

- **Persistent client-side cache (Phase 4).** Two-tier (memory + disk) cache that survives client restarts; bbolt index + content-addressable chunks; per-volume `LOCK` against dual mounts; LRU eviction under `cache.memory_max_bytes` / `cache.disk_max_bytes`. Client FUSE layer migrated from `pathfs` to go-fuse v2 `fs` (inode-based) behind a unified `FileSystemBackend` seam.
- **Push-driven invalidation.** Server emits `MUTATED`/`DELETED`/`RENAMED` events from every mutating handler; clients `Subscribe` per volume; `Attr.version` + `GetAttrIfChanged` give cheap revalidation when the stream is unhealthy.
- **Per-connection session + idempotency (Phase 1c).** `SessionService` (`Create`/`Resume`/`Keepalive`), per-session fd tables with grace-period reap, `request_id` idempotency LRU + singleflight — `Write` is safely retryable.
- **Streaming Read/Write + `Compound` batching (Phase 3).** No more unary frame cap; 100 metadata ops in one RTT; sequential readahead + small-write coalescing; compression became opt-in.
- **Observability (Phase 2).** Prometheus metrics on both sides, request-id log correlation, gRPC health protocol, `/healthz` `/readyz` `/version`.

### ⚠ Breaking changes

- **`cache.max_size_bytes` removed** — replaced by `cache.memory_max_bytes` (256 MiB default) and `cache.disk_max_bytes` (10 GiB default).
- **`cache.enabled` default flipped to `true`** (opt out explicitly); cache dir defaults to `$XDG_CACHE_HOME/gmountie`.
- **TTL defaults relaxed** — `attr_ttl`/`dir_ttl`/`negative_ttl` now 5 m / 5 m / 30 s with Subscribe push handling fast invalidation.
- Wire additions only: `Attr.version`, `GetAttrIfChanged`, `Subscribe`.

## [v0.1.0-alpha.0], [v0.1.0-alpha.1] — earlier alphas

## [v0.0.3], [v0.0.2], [v0.0.1] — initial development tags
