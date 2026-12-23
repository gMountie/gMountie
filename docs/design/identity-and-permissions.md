# Identity, Permissions, and Local Transparency

**Status:** Shipped (Phase 1a → 3, 2026-05-28)

This is the durable record of gMountie's identity model. The brainstorm
spec and per-phase implementation plans that drove the design have been
pruned now that the feature has shipped; this document is the durable
record, and the task-by-task history lives in the git log.

## 1. The one principle

The **authenticated principal is the identity boundary.** Whoever the gRPC
auth interceptor accepted is who the server runs ops as on Linux, by
assuming that principal's full credentials on the OS thread handling the
request. The kernel enforces permissions, mode bits, supplementary
groups, sticky bits, setgid dirs, and POSIX ACLs natively.

`proto.Caller.Owner` (the uid/gid the client claims it is) is **advisory**
in every mapped mode and **authoritative only in `passthrough`**.

## 2. Per-volume mapping modes

Each volume declares one mode. `squash` is the default when nothing is
configured.

| Mode | Principal → identity | When to use |
|---|---|---|
| `squash` *(default)* | everyone → one fixed `{uid, gid}` | shared appliance volume; safe default |
| `static` | principal → config table `{uid, gid, gids, caps}` | locked-down server with no OS accounts for these principals |
| `system` | principal name → real OS account via NSS (`getent`/`id`, honors LDAP/SSSD) | real multi-user box with admin'd accounts |
| `passthrough` | wire `{uid, gid}` verbatim | I control both ends / trusted LAN |

`passthrough` honors `root_squash` (default `true`): a wire `uid=0` is
remapped to `anon_uid` (default `65534` = nobody) unless explicitly
disabled. The server's own root (`uid=0`) is never a valid squash target;
the resolver falls back to nobody if `anon_uid` is left at `0`.

## 3. Server-side enforcement — kernel-native, per-thread

Per request, on a `runtime.LockOSThread`-pinned OS thread, the
identity-bound FS wrapper (`pkg/server/io/bound_fs.go`):

1. Snapshots the thread's current supplementary groups (for restore in
   step 5), then **raw `SYS_setgroups(id.Gids)`** — Go's
   `syscall.Setgroups` broadcasts across all threads, so we issue the
   syscall directly so only the pinned thread is affected.
2. `setfsgid(id.Gid)`.
3. `setfsuid(id.Uid)` — this also drops the fs-related capabilities,
   so the kernel enforces DAC normally for an unprivileged principal.
4. Runs the loopback op. The kernel checks owner/group/other bits, the
   full supplementary group set, sticky-bit unlink rules, setgid-dir
   inheritance, and POSIX ACLs.
5. On cleanup, restores the original creds before unlocking. Any restore
   failure logs and leaks the thread (it dies with the goroutine) — the
   pinned thread is **never** released to the runtime with stale creds.

Capability levels live on the resolved `Identity.Caps`:

- **no caps** → the path above (unprivileged kernel enforcement).
- **`dac_read_search`** → after step 1+2, **keep `fsuid=0`** and raw
  `SYS_capset` to drop `CAP_DAC_OVERRIDE`/`FOWNER`/`FSETID` from the
  **EFFECTIVE** set while keeping `CAP_DAC_READ_SEARCH` (and
  `CAP_SETUID`/`SETGID` for the restore path). PERMITTED is left
  untouched — it is monotonically non-increasing on Linux, so dropping
  from it would forfeit the ability to restore. Restore re-raises the
  saved EFFECTIVE.
- **`dac_override`** → after step 1+2, **keep `fsuid=0`** and keep all
  caps. After a successful `Create`/`Mkdir`/`Symlink`/`Mknod`/`Link`,
  the new entry is `fchown`ed to the principal so admin writes don't
  silently leave root-owned files. `fchown` failure logs and continues
  (admin-path edge for manual cleanup).

Both cap paths require the **server to run as root**. Non-root servers
silently ignore caps and run every principal unprivileged.

### Executor mode (experimental)

For volumes whose mapping resolves to a *constant* identity (`squash`,
`static`), the per-op switch above is in principle redundant: the
credentials never change, so a pool of OS threads switched **once** at
startup could run every op with zero per-op credential syscalls
(`pkg/server/io/identity_executor.go`, registry in
`executor_registry.go`; one pool per distinct identity tuple, shared
across volumes and principals).

It ships **opt-in and off by default**
(`server.identity.executor_workers: 0`; positive = enabled, suggested
4) because the honest numbers don't yet justify it. The committed
micro-benchmarks (stubbed credential syscalls, apples to apples)
measure channel dispatch to a worker at ~11.5 µs/op against ~1.2 µs/op
for the per-op switch machinery it replaces; ad-hoc probes put the
nine real credential syscalls at roughly 0.5 µs each, so the genuine
per-op cost is plausibly ~6 µs — still well below the dispatch hop.
On these numbers the executor is a net regression for sequential
metadata ops. What the micro-benchmarks cannot see is the systemic
cost of per-op `LockOSThread` churn under concurrent load (locked Ms
are discarded, not recycled), which was the original motivation — so
the real verdict is deferred to the VM/Bencher release perf series.
The flip-trigger for making it the constant-identity default is
Bencher showing per-op credential switching as a measurable cost in
the end-to-end series — until then, every mode pays the per-op switch.

## 4. Volume confinement

`pkg/server/io/confined.go` replaces the unconfined go-fuse loopback.
Every wire path is resolved beneath the volume root via
`openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_XDEV)`.
Absolute paths, leading `..`, and symlink targets outside the volume
all return `EXDEV` from the kernel, which the FS layer maps to
`EACCES`. Open/Create return confined fds so the data path inherits
the boundary without controller-layer changes.

Confinement gates the admin caps: a `dac_override` server over an
unconfined loopback would be a remote root-equivalent escape via a
planted symlink. Phase 2 ships before Phase 3 for exactly this reason.

`Access` and `Chmod` use the openat2 leaf-resolution pattern + a
`/proc/self/fd/N` reference for the syscall, because `Faccessat`/
`Fchmodat` with `flags=0` follow symlinks unguarded and would let a
symlink → /etc/passwd be access-checkable or chmod-able through the
volume.

## 5. Display fidelity — hybrid name rendering

`Owner` carries optional `user_name` and `group_name` (separately, `Identity`
carries `user_name` and a `group_names` map). The server fills these per the
**hybrid rule**:

- `user_name` is populated only for the caller's **own** identity.
- `group_name` is populated for groups the caller is a **member of** —
  shared-directory `ls -l` renders sensibly.
- Everyone and everything else renders as `nobody:nogroup` on the client.

Net effect: shared groups are visible (you can see the file is `developers`-
owned because you're in `developers`), but the server's full user list is
never leaked through attribute reads.

## 6. Client-side rendering

The server resolves identity per request; the client needs to know
"who am I on this volume" once at mount time so `ls -l` shows local
uids and FUSE-emitted Chown ops carry the right wire uid.

- `SessionService.WhoAmI(volume, caller)` returns the principal's
  resolved `Identity` (uid, gid, gids, user_name, group_names).
- `pkg/client/backend/identity/layer.go` translates inbound attrs (server-side
  uid/gid → local uid/gid for `ls -l`) and outbound `Chown` (local
  uid/gid → server-side).
- `--raw-ids` / config `mount.raw_ids: true` disables rewriting for
  backup tools or admin scripts that need to see the server's view.
- If `WhoAmI` fails, the mount succeeds with raw ids (graceful
  degradation — no rewrite is better than no mount).

## 7. Cache & subscribe — identity-scoped

- `GetAttrIfChangedRequest` carries `Caller` so passthrough cache
  revalidation uses the wire identity instead of anon-squashing.
- `SubscribeRequest` carries `Caller` so the event stream is filtered:
  for each event the server runs `Access(path, F_OK)` against the
  bound identity-FS and drops events for paths the principal cannot
  see. A path that no longer exists when the event is filtered (a
  delete, the old side of a rename) is checked as `Access(parent,
  X_OK)` — "could the principal look up names in that directory" —
  since the vanished leaf can't be resolved. Heartbeats always pass.
  Renames require both sides to be visible.

## 8. Symlinks

Server's confined FS implements `Readlink`/`Symlink`; the client
exposes them via go-fuse's `NodeReadlinker`/`NodeSymlinker` so the
kernel's standard symlink chase Just Works through the mount. Server-
side, `Readlink` is identity-bound but no session (read-only metadata);
`Symlink` uses the standard session + idempotency + MUTATED event
emit shape.

## 9. Resolver robustness — fail-closed, injection-safe, auth-required

- **Auth is mandatory for mapped modes.** A server configured with
  `mode: system` or `mode: static` refuses to start without an auth
  config — there is no authenticated principal to resolve, and silently
  squashing to anon would defeat the whole model. `squash` (fixed
  identity) and `passthrough` (wire identity) are the only modes valid
  without auth.
- **Injection-safe.** The `system` resolver invokes `getent`/`id` via
  argv (never a shell string), and validates the principal against a
  strict charset before use.
- **Fail closed.** A permanent unresolved principal returns `EACCES` —
  there is no fallback to squash, anon, or root. A transient resolver
  failure on a session whose identity is already cached serves the
  cached identity and retries refresh later; the session is not torn
  down.
- **Server-side identity cache.** Resolved identities are cached keyed
  by `{volume, principal}` with a TTL so a `getent` fork-storm across
  concurrent sessions never happens.

## 10. Deferred (still on the list)

- **POSIX advisory locks** (`SetLk`/`GetLk`) — needs a reconnect
  recovery story.
- **Readdirplus** — independent perf win; ships separately.
- **One mount, several identities** — `fuse.allow_other` lets other local
  users into a mount, but on the server everything happens as the identity
  that the mount logged in with.
- **Identity refresh on resume** — currently the client captures
  identity at mount time; long sessions don't see server-side group
  changes until remount.
- **`chown_any` capability** — superseded by `dac_override`.
- **POSIX ACL passthrough** — already covered by kernel-native
  enforcement (the kernel honors ACLs natively as long as the backing
  filesystem is mounted with `acl`).
- **Server-push identity invalidation** — TTL + auth-refresh covers
  the use cases we have.

## 11. Acceptance — alice writes, bob reads

The wire-level seam test (`test/e2e/api/`) authenticates as a real
principal over basic-auth and asserts:

- Per-principal kernel enforcement (alice's chmod 700 file is EACCES
  to bob even though both are mapped uids on the same volume).
- Confinement (escape paths over gRPC return `PermissionDenied`).
- Admin caps (a `dac_read_search` principal reads a 0o600 file owned
  by a third uid; a `dac_override` principal writes that same file and
  creates entries that land owned by the admin, not root).

These three together close the "feels remote" gap: the application sees
local Linux behavior, regardless of what credentials the client
process holds.
