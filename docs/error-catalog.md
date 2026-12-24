---
id: error-catalog
title: Error catalog
sidebar_label: Error catalog
description: Every well-known gMountie error string with what it means and what to check. Greppable, no invented messages — every entry comes from `pkg/`.
---

# Error catalog

If you saw an error and landed here from a search, jump to the section that matches the **phase** it surfaced in. Every string below is real (grepped from `pkg/`) — there are no invented messages. For symptoms instead of strings, see **[Troubleshooting](./troubleshooting.mdx)**.

## Startup and config

These errors show up before the server is serving or the client is connected — usually on the first run with a bad `config.yaml`.

| Error                                                             | Component             | What it means                                                                 | What to check                                                            |
| ----------------------------------------------------------------- | --------------------- | ----------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `auth: missing 'auth' section in config`                          | `pkg/server/config`   | The server config has no top-level `auth:` block. Anonymous mode was removed. | Add an `auth:` block with at least one `users` entry. See [Server config](./server/config.md#authentication-options). |
| `config error: … is not a known setting` | `pkg/common/config` | The file has a setting gMountie doesn't know, usually a typo or wrong indentation. | The message gives the line and the closest known setting. |
| ``auth.users[N] ("X"): has no `volumes` list`` | `pkg/server/config` | The user has no volumes assigned, and access is denied by default. | Add `volumes: [name]`, or `volumes: ["*"]` for all. See [Server config](./server/config.md#authentication-options). |
| `invalid auth type: "X" (only 'basic' and 'mtls' are supported)`  | `pkg/client/config`   | The client's `auth.type` isn't `basic` or `mtls`.                              | Set `auth.type: basic` (username/password) or `auth.type: mtls` (client cert under `server.tls`). The server-side equivalent string is `invalid auth type: "X" (supported: basic, mtls)`. |
| `invalid mount type: <X>`                                         | `pkg/client/config`   | `mount.type` isn't `single`.                                                   | Set `mount.type: single`. See [Client config](./client/config.md#mount-configuration). |
| `config is empty or auth config is empty`                         | `pkg/client/grpc`     | The client tried to build a gRPC connection with no auth populated.           | The CLI flags `-u/-p/-t basic` must be set, or a `client.yaml` with `auth:` must be passed with `-c`. |
| `config is empty`                                                 | `pkg/client/grpc`     | The client tried to build a gRPC connection from a nil/empty config.          | Supply a config: `-c client.yaml`, `--profile <name>`, the CLI flags, or `--credentials`. See [Client config](./client/config.md). |

## Connection and authentication

These show up after startup, when the client first talks to the server — or after a network blip.

| Error                                       | Component         | What it means                                                                                                                       | What to check                                                                                                                                                            |
| ------------------------------------------- | ----------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `server unreachable at <host:port> — …: dial tcp …: connect: connection refused` | `cmd/commands` | TCP couldn't connect.                                                                                                     | Server not running, or the address/port doesn't match where it's listening, or a firewall is in the way.                                                                  |
| `server unreachable at <host:port> — …: … i/o timeout` | `cmd/commands` | TCP connected too slowly (or not at all).                                                                                               | High RTT / firewall slow-drop. Check the network path; tune [`rpc.keepalive`](./client/config.md#keepalive).                                                              |
| `login refused by <host:port>` | `cmd/commands` | The server rejected the credentials.                                                                                                | `--username` / `--password` (or `auth.username` / `auth.password` in `client.yaml`) must match a server-side `auth.users` entry.                                          |
| `volume "<name>" not found on <host:port>` | `cmd/commands` | Logged in, and your user may use every volume, but the server has none with that name. | Check the name with `gmountie ls <user>@<host>:<port>`. A volume that was added to the config exists only after the server was restarted. |
| `no access to volume "<name>" on <host:port>` | `cmd/commands` | Logged in, but the volume doesn't exist or your user may not use it. | `gmountie ls <user>@<host>:<port>`; `volumes` of your user in the server's `auth.users`. |
| `<host:port> wants a username and password` / `accepts only clients with a certificate` | `cmd/commands` | The client's `auth.type` is not the server's. | Set `auth.type` to `basic` or `mtls`, as the server's admin tells you. |
| `<host:port> refused another mount` | `cmd/commands` | Your user has `server.session.max_per_user` mounts. | `gmountie unmount` one you don't need. A mount that crashed counts for another minute. |
| `<host:port> did not understand the login — it probably runs another version` | `cmd/commands` | Client and server are different releases. | `gmountie version user@host:9449` prints both; install the same release. |
| `the TLS certificate of <host:port> changed since it was first trusted` | `cmd/commands` / `pkg/client/tls` | The server's certificate differs from the one pinned on first use (`server cert fingerprint changed; …` underneath). | Server reinstalled / state lost / cert rotated? Check `gmountie fingerprint` on the server, then remove the old `known_hosts` entry. Otherwise don't connect. See [Troubleshooting → TLS](./troubleshooting.mdx#tls-errors). |
| `the TLS certificate of <host:port> is not signed by a trusted CA` | `cmd/commands` | Strict `verify` mode (or a `ca_file`) against a self-signed / other-CA certificate.                                                | Use the default `server.tls.verify: auto`, `tofu`, or `expected_fingerprint`; or fix `ca_file`.                                                                            |
| `the TLS certificate of <host:port> does not match the address you used` | `cmd/commands` | The certificate's names don't include the dialled host.                                                                  | Connect by a listed name, or set `server.tls.server_name`.                                                                                                                 |
| `<host:port> is not speaking TLS`           | `cmd/commands`    | A non-TLS service answered.                                                                                                          | TLS disabled on the server (loopback only), or wrong port.                                                                                                                 |
| `session handshake failed; client unusable` | `pkg/client/grpc` | The client connected but the post-handshake session setup (which establishes the session ID and the WhoAmI mapping) failed.         | Check the server log for the matching session-controller error. Usually a transient auth or `principal not found` issue; restart the client after fixing the server side. |

## Mount lifecycle

These are surfaced by `gmountie mount` while bringing up or tearing down the FUSE mount.

| Error                                          | Component            | What it means                                                                                  | What to check                                                                                                                                       |
| ---------------------------------------------- | -------------------- | ---------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mount fail: the server may not open the folder of volume "<name>" for you` | `pkg/client/mount` | The volume's folder on the **server** belongs to somebody else than the user your login acts as. | The server's admin: check the owner of the volume's `path` and its [`mapping`](./server/config.md); `gmountie serve --check` warns about it. |
| `mount fail: <reason>`                         | `pkg/client/mount`   | FUSE attach (the kernel-side mount step) failed.                                               | Inspect `<reason>` — usually `fusermount3` is missing, or the user lacks access to `/dev/fuse` or to the mountpoint. On macOS a missing-FUSE-provider error is annotated with a macFUSE install hint. |
| `regular unmount: <reason>; lazy unmount fallback: <reason>` | `pkg/client/mount` | FUSE detach failed on shutdown — both the regular unmount retries and the `fusermount3 -uz` lazy fallback. | Process holding files open in the mount? Use `lsof +D /mnt/...` to find it, kill, then `fusermount3 -uz /mnt/...` as a last resort. |
| `"<volume>" is already mounted at <path> (process N)` | `cmd/commands` | Another mount of this volume runs with the same cache. | Use that folder, or give this mount its own cache: `--set cache.path=<folder>`. |
| `another gmountie process still uses the cache of "<volume>"` | `cmd/commands` | Usually an earlier mount that was unmounted while programs had files or a shell open in it. | Close those programs and mount again, or use `--set cache.path=<folder>`. |
| `the address comes first: gmountie mount …` / `say where to mount it …` | `cmd/commands` | The arguments are swapped, or the folder is missing. | Use the command the message shows. |
| `Unmounted <path> (process N is still finishing …)` | `cmd/commands` | The folder is unmounted, but programs still have files or a shell open in it, or the server is slow to answer. | Close those programs; the process then ends by itself. |
| `open cache persist: <reason>`                 | `pkg/client/mount`   | The per-volume disk cache could not be opened — most commonly its `LOCK` file is held by another client process on the same cache dir. | One client process per cache dir: stop the other `gmountie mount`, or give this mount its own `cache.path` (profiles each get their own). |
| `volume X is already mounted`                  | `pkg/client/mount`   | A second `gmountie mount` was attempted for a volume already mounted in this client process.   | Tear the existing mount down first (`gmountie unmount <path>`, or `Ctrl-C` the running `gmountie mount`).                                            |
| `volume X is not mounted`                      | `pkg/client/mount`   | An unmount or volume-detach was requested for a volume the client doesn't know about.          | Confirm the volume name matches `mount.volume` (or the `--volume` flag).                                                                            |
| `mountpoint <path> does not exist (create it first: mkdir -p <path>)` | `cmd/commands` | The mountpoint directory is missing (checked before the password prompt).        | `mkdir -p <path>`, or pass an existing directory.                                                                                                    |
| `mountpoint <path> is not a directory`         | `cmd/commands`       | The mountpoint is a file.                                                                      | Pass a directory.                                                                                                                                    |
| `<path> does not exist (not a mountpoint)`     | `cmd/commands`       | `gmountie unmount` was given a path that doesn't exist.                                        | Check the path (`gmountie status` lists active mounts).                                                                                              |
| `fusermount3: command not found`               | host                 | The FUSE userspace helper isn't installed.                                                     | `apt install fuse3` (Debian/Ubuntu) or distro equivalent.                                                                                            |

## During a working mount (runtime)

These surface as syscall return codes inside the mounted directory, or as gRPC status codes in the `gmountie mount` log.

| Symptom                            | Underlying gRPC / errno      | What it means                                                                                                              | What to check                                                                                                                                                                                                              |
| ---------------------------------- | ---------------------------- | -------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Input/output error` from `read`   | `EIO`                        | The mount is up but the server can't satisfy the request (server gone past keepalive, fd revoked).                          | Check whether the server is still alive (`nc -zv host 9449`). If brief blip, reads should stall (not `EIO`) — confirm `rpc.keepalive` matches your network. See [Sessions & reconnect](./concepts/sessions-and-reconnect.mdx). |
| `Permission denied`                | `EACCES` / `PermissionDenied`| The **resolved server-side identity** for this volume doesn't have permission on the file. Local `ls -l` rewriting masks this. | Mount with `--raw-ids` to see the server's actual uid/gid; reconcile via the volume's `mapping` block or the underlying file mode. See [Identity & ownership](./concepts/identity.mdx).                                       |
| `Operation not permitted`          | `EPERM`                      | Same as above for ops that need ownership (chmod, chown).                                                                  | Same as above. Most clients can't chmod files they don't own server-side, regardless of how the file shows up locally.                                                                                                       |
| `No such file or directory`        | `ENOENT` / `NotFound`        | The server's volume directory doesn't contain that path.                                                                   | Confirm the path exists on the server's filesystem inside the volume's `path`. The negative-cache TTL (`cache.negative_ttl`, default 30 s) may briefly remember a 404 — wait it out or restart the mount.                       |
| `principal not found`              | `PermissionDenied`           | `static` or `system` mapping mode couldn't resolve the authenticated username.                                              | Add the user to the volume's `mapping.users` (static) or to the server's NSS (system). See [Identity — static / system](./concepts/identity.mdx).                                                                          |
| `server sent more bytes than requested` | `pkg/client/backend/transport` | A streaming Read returned more bytes than the client asked for — a protocol bug. Mount will recover but the read is aborted. | If reproducible, [open an issue](https://github.com/gMountie/gMountie/issues) with a verbose-log excerpt — this shouldn't happen.                                                                                            |

## Diagnostic checklist (when an error doesn't list here)

```bash
# 1. Verbose log from one mount session
gmountie mount -v -c client.yaml 2> /tmp/gmountie-mount.log

# 2. Reachability from the client
nc -zv <server-host> 9449

# 3. Server health endpoint (the ops server binds loopback — run it ON the server)
curl -fsS http://127.0.0.1:9090/readyz

# 4. Server-side log for the same request id
sudo journalctl -u gmountie --since '10 min ago' | grep <request-id>
```

If you've worked through this catalog and the matching [troubleshooting](./troubleshooting.mdx) entry and the mount still fails, [open an issue](https://github.com/gMountie/gMountie/issues) with the four artefacts above attached.

## See also

- [Troubleshooting](./troubleshooting.mdx) — symptom-first version of this catalog.
- [Sessions & reconnect](./concepts/sessions-and-reconnect.mdx) — how the keepalive + retry layer surfaces transient failures.
- [Identity & ownership](./concepts/identity.mdx) — for the whole `Permission denied` family.
