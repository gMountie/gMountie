---
title: Client CLI
sidebar_label: CLI
description: Flags for `gmountie mount` — the client entry point. CLI flags override the corresponding fields in client.yaml.
---

# Client CLI

`gmountie mount` connects to a server, opens a FUSE mount, and proxies every filesystem call to the server. CLI flags override the matching fields in **[client.yaml](./config.md)**, so you can keep the bulk of your settings in the config and override per-invocation. The mount call is identical on Linux and macOS; on macOS the client needs [macFUSE](https://macfuse.io) installed first.

## Basic Usage

The recommended shorthand form:

```bash
gmountie mount [user@]host[:port]/volume mountpoint
```

Or the explicit flag form (still supported):

```bash
gmountie mount mountpoint -s host:port -n volume -u username [flags]
```

Examples:

```bash
# Shorthand — prompts for password interactively (no echo)
gmountie mount admin@your-server.example:9449/shared ~/mnt/shared

# Default port 9449 can be omitted
gmountie mount admin@your-server.example/shared ~/mnt/shared

# Flag form
gmountie mount ~/mnt/shared -s your-server.example:9449 -n shared -u admin
```

The address may also be an IPv6 literal in brackets (`admin@[2001:db8::1]:9449/shared`). A username may contain `@`, such as an e-mail address. A password in the address is refused, because it would end up in your shell history.

## Command Flags

| Flag            | Short | Default        | Description                                                                            |
|-----------------|-------|----------------|----------------------------------------------------------------------------------------|
| `--server`      | `-s`  | 127.0.0.1:9449 | Server address and port.                                                               |
| `--volume`      | `-n`  | _(auto)_       | Volume name to mount. May be omitted when the config/profile sets `mount.volume` or the server exposes exactly one volume (auto-resolved). |
| `--auth-type`   | `-t`  | basic          | Authentication scheme: `basic` or `mtls` (mTLS takes the client cert/key from the config or a credentials blob). |
| `--username`    | `-u`  | _(required for basic)_ | Username for basic auth.                                                        |
| `--password`    | `-p`  | _(optional)_   | Password for basic auth (visible in shell history; prefer the prompt or `$GMOUNTIE_AUTH_PASSWORD`). |
| `--credentials` |       |                | Path to a single-blob mount credential (cert/key/CA/endpoint); `$GMOUNTIE_CREDENTIALS` is used when unset. |
| `--profile`     | `-P`  |                | Named profile under `~/.config/gmountie/profiles/`. Mutually exclusive with `--config`. |
| `--daemon`      |       | false          | Mount in the background; detaches after mount is ready. Logs go to `~/.local/state/gmountie/logs/`, one file per mount point. |
| `--raw-ids`     |       | false          | Expose the server's raw uid/gid on file metadata instead of mapping to the local user. |
| `--verbose`     | `-v`  | false          | Enable verbose (debug-level) logging.                                                   |
| `--config`      | `-c`  | `~/.config/gmountie/client.yaml`, if it exists | Path to client.yaml. CLI flags override fields in this file.                            |
| `--set`         |       |                | Override any config value: `--set key=value` (repeatable), e.g. `--set cache.enabled=false --set fuse.attr_timeout=5s`. Highest precedence (beats the file and env). Keys are struct-validated; see [Configuration § Overriding values](./config.md#overriding-values---set-and-environment-variables). |

### Password resolution

The password is never required on the command line. Resolution order (first non-empty wins):

1. `--password` flag
2. `$GMOUNTIE_AUTH_PASSWORD` environment variable
3. `auth.password_command` in the config/profile (stdout of a command run via `sh -c`)
4. `auth.password_file` in the config/profile (a 0600 file), or `$GMOUNTIE_AUTH_PASSWORD_FILE`
5. `auth.password` inline in the config/profile
6. Interactive no-echo prompt on the terminal

### `--raw-ids`

On mount, the client calls a `WhoAmI` RPC and learns which `(uid, gid)` the server resolves you to — the result of running the volume's [identity mapping](../concepts/identity.mdx) (squash · static · system · passthrough). By default, the client uses that answer to **rewrite file metadata** in `ls -l`: anything the server reports as your resolved uid renders as your **local** invoking user. The listing reads naturally.

`--raw-ids` disables the rewriting. You see exactly the uid/gid the server reports. Useful when:

- you're backing up the volume and need server-side ownership preserved literally,
- you're debugging "why does this file claim to be owned by `nobody`?" — the raw uid tells you what the server thinks,
- you've intentionally aligned uids on both ends and want the local user to be irrelevant.

For day-to-day mounts, leave it off.

## Authentication Types

The client supports two authentication methods:

1. **Basic** (username/password) — password is resolved as described above; never required on the CLI.
2. **mTLS** (`--auth-type mtls` or `auth.type: mtls`) — the verified client certificate is the identity; no username/password. The cert/key come from `server.tls.cert_file`/`key_file` (or inline `*_pem`) in the config, or from a single-blob credential passed via `--credentials` / `$GMOUNTIE_CREDENTIALS`.

## Examples

1. Mount with shorthand (interactive password prompt):
   ```bash
   gmountie mount admin@192.168.1.100:9449/shared /mnt/shared
   ```

2. Mount with shorthand using default port:
   ```bash
   gmountie mount admin@myserver.example/documents /home/user/docs
   ```

3. Mount in the background:
   ```bash
   gmountie mount admin@myserver.example:9449/shared /mnt/shared --daemon
   ```

4. Mount with verbose logging for troubleshooting:
   ```bash
   gmountie mount -v admin@server:9449/media /mnt/media
   ```

5. Mount from a config file (password from config or prompt):
   ```bash
   gmountie mount -c ~/.config/gmountie/client.yaml ~/mnt/shared
   ```

## Security Considerations

1. **Password:** Never pass passwords on the command line in production — they show up in `ps` output and shell history. Use the interactive prompt, `$GMOUNTIE_AUTH_PASSWORD`, or a config file instead.

2. **TLS:** The connection is TLS-encrypted. The default `server.tls.verify: auto` accepts a public-CA certificate and trusts a self-signed one (the default on first run) on first use, pinning its fingerprint — compare it with the server's first-run banner or `gmountie fingerprint`. Use `verify` with a `ca_file` (or `expected_fingerprint`) where first-use trust is not acceptable. See **[Client configuration → Server Options](./config.md#server-options)** and `gmountie fingerprint`.

## Unmounting

```bash
gmountie unmount /mountpoint   # any gMountie mount, foreground or --daemon
```

It signals the mount process, which flushes cached writes and detaches; a
path that is not mounted is reported as such (and a path that doesn't exist is
an error). Ctrl+C in the terminal of a foreground mount does the same. For a
dead mount use `fusermount3 -uz /mountpoint` (macOS: `diskutil unmount`).
`gmountie status` lists the active mounts.

## Write cache: refused writes (`gmountie wal status`)

With write caching (`wal.enabled`), writes are deferred and flushed in batches.
If the server permanently refuses one — say its directory was removed by
someone else in the meantime — or another client took the volume over while
this one was away (asleep or offline for longer than the server's
`reclaim_wait`), the writes are **not discarded**: they (and, for a refusal,
the queued writes on the same paths) are quarantined, with their data, in
`<cache.path>/<server>/<volume>/wal-quarantine.jsonl`, and those paths are written
synchronously from then on (so further errors reach the application). The
other queued writes still flush.

```bash
gmountie wal status data            # list quarantined writes for volume "data"
gmountie wal status data --clear    # drop them; remount to lift the sync mode
```

The file is JSON lines (one deferred op per line, `Data` base64-encoded) if you
need to recover a write by hand.

## Common Issues

1. Permission Denied
    - Verify user has proper permissions
    - Check authentication credentials
    - Ensure mountpoint directory exists and is empty

2. Connection Failed
    - Verify server address and port
    - Check network connectivity
    - Confirm server is running

3. Mount Failed
    - Ensure FUSE is installed
    - Verify user has permission to mount
    - Check if mountpoint is already in use

## See Also

- [Client Configuration](./config.md) - Detailed configuration file options
- [Quickstart Guide](../quickstart.mdx) - Getting started with gMountie
