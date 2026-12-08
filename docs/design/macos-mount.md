# macOS mount (go-fuse + macFUSE)

gMountie's client mounts through `hanwen/go-fuse` on every platform. On Linux it
talks to `/dev/fuse`; on macOS go-fuse's cgo-free macFUSE path
(`fuse/mount_darwin.go`) execs `mount_macfuse` with the osxfuse handshake. The
same FUSE adapter (`gMountieNode`, `pkg/client/fuse/gofuse`) serves both, over the
same FUSE-independent backend seam, so everything below the mount is shared.

```
        Linux                       macOS (macFUSE)
   ┌───────────────┐            ┌──────────────────────┐
   │ /dev/fuse     │            │ macFUSE kernel ext.  │
   └──────┬────────┘            └──────────┬───────────┘
          └──────────────┬─────────────────┘
                         ▼
             go-fuse · gMountieNode (fs.Node*)
                         ▼
          FileSystemBackend (identity → observer → WAL → cache → transport)
                         ▼
                   gRPC → server
```

The client is **cgo-free on both platforms**: the darwin binary is cross-compiled
on Linux (see [Build & release](#build--release)).

## macFUSE

macFUSE is the one supported macOS FUSE provider. A mount without it fails with an
actionable hint (`wrapMountError`, `pkg/client/mount/mount_error.go`): "FUSE driver
missing — install macFUSE". On Apple Silicon, loading the macFUSE kernel extension
needs third-party extensions enabled in Recovery Mode (see macFUSE's *Getting
Started*).

Mount options (`goFuseMacFUSEOptions` + go-fuse's `MountOptions`):

- `volname=<volume>` — names the volume so Finder renders it.
- `local` — makes Finder treat the mount as a browsable local device. This is the
  fix for "the terminal sees files but Finder doesn't."
- `noappledouble` / `auto_xattr` — macOS xattr handling, toggled by
  `fuse.auto_xattr` (default **false** = `noappledouble`). See
  [Finder copies and macOS xattrs](#finder-copies-and-macos-xattrs-setxattr-flag-translation).
- `iosize=N` — go-fuse emits it from `MountOptions.MaxWrite`. Without a large value
  the kernel fragments writes into small FUSE ops (2–20× slower).
- `DirectMount` is off: it is a Linux-only fast path (`mount(2)`); macFUSE must go
  through `mount_macfuse`.

macFUSE speaks FUSE protocol 7.19, so features newer than that (READDIRPLUS,
writeback cache, …) are unavailable on macOS and the client works without them.

## Finder copies and macOS xattrs (SETXATTR flag translation)

**Symptom.** A Finder drag-drop copy into a macFUSE volume fails with the opaque
**"The operation can't be completed because an unexpected error occurred
(error code -50)"**, while `cp`/`ditto` from a terminal succeed. macOS Finder
stamps FinderInfo on *every* copy via `setattrlist(ATTR_CMN_FNDRINFO)` (even when
the source has none); `cp`/`ditto` don't.

**Root cause (a gMountie bug, found via go-fuse op-level debug).** macFUSE
*does* forward that as a `SETXATTR "com.apple.FinderInfo"` to us — and gMountie
returned **EINVAL**. macOS `<sys/xattr.h>` flag values differ from Linux's, and
macOS adds bits Linux has none of: Finder's FinderInfo write carries
**`XATTR_NODEFAULT` (0x10)**. gMountie was passing the macOS flags straight to
the server's `unix.Setxattr`, where `0x10` is an invalid flag → EINVAL → Finder
-50. (The earlier RPC log hid this: the errno rides in the SetXAttr *reply body*,
not the gRPC status.)

**Fix.** Translate macOS SETXATTR flags to Linux on the darwin client before the
wire call (`gofuse/applexattr.go`, `appleXattrFlagsToBackend`): map
`XATTR_CREATE 0x2→0x1` and `XATTR_REPLACE 0x4→0x2`, drop the macOS-only bits
(`NOFOLLOW`/`NOSECURITY`/`NODEFAULT`/`SHOWCOMPRESSION`). darwin-only, like the
`com.apple.*` name remap. With this, Finder copies succeed on the **clean**
`noappledouble` path — `setattrlist(FNDRINFO)` returns 0, FinderInfo
round-trips **server-side**, and there are **no `._` files** (validated
end-to-end with a real Finder copy). No go-fuse change is needed.

**`fuse.auto_xattr` (default false).** An opt-in to mount `auto_xattr` instead of
`noappledouble`, making macFUSE store all xattrs in `._` AppleDouble files at the
kernel layer (the bindfs approach). Only useful for interop with tools that read
`._` files; it brings `._`/.DS_Store clutter and makes xattrs kernel-local rather
than server-side, so it is **not** the default — the flag translation makes the
clean path work without it. (`auto_xattr` and `noappledouble` conflict; the
toggle picks one.)

## Errno correctness

The `FileSystemBackend` seam returns `proto.FsError`; `node.go` maps it with
`fserr.ToErrno(st)`, which uses per-GOOS `syscall.E*` — so a darwin build yields
Darwin errno values, which go-fuse returns directly to macFUSE as
`syscall.Errno`. `fserr_darwin_test.go` covers the mapping table on a darwin
build without needing a Mac.

## Identity, locking, and timestamps

- **Identity is unchanged.** The macOS kernel reports the caller's uid/gid; the
  code stamps `proto.Caller` exactly as on Linux. Local macOS uids (e.g. 501) map
  **server-side** via the per-volume mapping mode (squash default). The per-thread
  `setfsuid/setfsgid/setgroups` enforcement is entirely server-side.
- **Byte-range locks.** macFUSE does not support POSIX record locks (`GETLK`/
  `SETLK`/`SETLKW` are unsupported in its protocol); `flock`-style locking is
  handled kernel-locally within the mount.
- **Timestamps.** `Setattr` honours `UTIME_OMIT`/`UTIME_NOW` as on Linux.

## Manual macFUSE verification (no CI — runners can't load the kext)

On a Mac with macFUSE installed, using a release build:

1. `gmountie mount -n <vol> /tmp/mnt` — succeeds, no error.
2. `ls -la /tmp/mnt` — lists entries; correct sizes/modes.
3. Read a file (`cat`), write a file (`echo x > /tmp/mnt/f`), re-read it.
4. `xattr -w user.test v /tmp/mnt/f && xattr -l /tmp/mnt/f` — shows `user.test`.
5. Trigger an error (e.g. `rmdir` a non-empty dir) — correct message (ENOTEMPTY), not a garbled errno.
6. **Finder**: the volume appears with its name and is browsable; a drag-drop copy succeeds.
7. `umount /tmp/mnt` (or `gmountie unmount`) — clean.

## Build & release

The darwin client is `CGO_ENABLED=0`, like Linux, so nothing needs a Mac:

- **CI** — the `build-nocgo` job cross-compiles the darwin client (amd64 and
  arm64) on Linux, vets the darwin packages, and compiles the darwin mount tests.
  That catches a Linux-only syscall leaking into the client.
- **Release** — goreleaser builds and archives darwin next to Linux (a separate
  `gMountie-darwin` build id, so the server image stays fed from the Linux build
  only); the darwin archives are in the single signed `checksums.txt`. See
  [Operations & packaging](operations-and-packaging.md). Gatekeeper
  signing/notarisation is a follow-on.

## History: FUSE-T (removed)

Until v0.34 the darwin client also mounted through **FUSE-T**, the kextless
provider, via a cgofuse adapter (`cgofs`), picked by `fuse.provider` with a
`fuse.fuset_backend` (NFS/FSKit) choice. It was removed because:

- cgofuse needs cgo, so the darwin client could only be built on a Mac runner —
  slow, often cancelled for lack of runners, and gating every release;
- FUSE-T's NFS backend amplified metadata RPCs over WAN (statfs on nearly every
  op, a GETATTR per write while a file grows, `._` sidecars), and the adapter
  lagged go-fuse's features (no xattr prime, no lock forwarding, `UTIME_OMIT`);
- it meant maintaining a cgofuse fork and a second FUSE adapter.

The kextless use case returns through go-fuse's own FSKit support (below).

## Not done here

- **FSKit (kextless macOS) via go-fuse v3.** go-fuse v3 mounts through macFUSE's
  user-space FSKit backend (macFUSE ≥ 5.3, macOS ≥ 15.4) without the kernel
  extension and without cgo. FSKit has no kernel notifications, so Subscribe
  invalidations cannot reach the kernel there: that path needs short attr/entry
  timeouts. gMountie is on go-fuse v3; the FSKit mount is not wired up yet.
- **Windows (WinFsp) via go-fuse v3.** go-fuse v3 also mounts on Windows through
  WinFsp, cgo-free. The client does not build for Windows today; a separate
  project now that gMountie is on v3.
- **Projection/sync model or an NFS-loopback server.** Rejected: both abandon the
  live-POSIX mount and the kernel-native identity model (NFS's `AUTH_UNIX`
  mismatch, locking/attr-cache gaps) and don't carry to Windows.
