---
id: cli-cheatsheet
title: CLI cheatsheet
sidebar_label: CLI cheatsheet
description: Every gMountie command and flag on one page. Copy-paste reference for serving, mounting, and unmounting.
---

# CLI cheatsheet

Every command, every flag, one page. The binary is `gmountie` — one binary, both roles.

## Commands

| Command               | What it does                                                              |
| --------------------- | ------------------------------------------------------------------------- |
| `gmountie serve`      | Start the server. Exposes the volumes in your config over a gRPC stream.  |
| `gmountie mount`      | Mount a server's volume locally via FUSE.                                 |
| `gmountie unmount`    | Unmount a gMountie volume (cleanly stops a `--daemon` mount). Alias: `umount`. |
| `gmountie status`     | List active gMountie mounts on this machine (mountpoint, server, volume, pid, uptime). |
| `gmountie ls`         | List the volumes a server exposes (same auth as `mount`).                 |
| `gmountie user`       | Add, change, list or remove users in the server config (`user add`, `user passwd`, `user list`, `user remove`). |
| `gmountie reload`     | Apply changed users and access rules to the running server.               |
| `gmountie wal status <volume>`    | List writes of the experimental write cache that are not on the server.  |
| `gmountie wal recover <volume> --to <folder>` | Turn those writes back into files.                             |
| `gmountie config show`| Print a config file (server or client) verbatim, with secrets redacted.   |
| `gmountie profile`    | Manage client config profiles (`profile list`).                            |
| `gmountie genpass`    | Read a password (no-echo) and print the argon2id PHC hash to paste into the server config. |
| `gmountie fingerprint`| Print the server's TLS cert fingerprint for TOFU pinning.                |
| `gmountie completion` | Print a shell completion script (`bash`, `zsh`, `fish`, `powershell`).    |
| `gmountie version`    | Print the build version. Name a server like `ls` does (`version -P home`, `version admin@host:9449`) to also print the version it runs; client and server must run the same release. |

## Global flags

These work on every subcommand:

| Flag             | Default                         | Meaning                                 |
| ---------------- | ------------------------------- | --------------------------------------- |
| `-c, --config`   | `~/.config/gmountie/server.yaml` or `client.yaml` | Path to the YAML config file. |
| `-v, --verbose`  | `false`                         | Enable verbose (debug-level) logging.   |

Without `-c`, `gmountie serve` writes a default config on its first run. The client needs no config file.

## `gmountie serve`

```bash
gmountie serve [-c path/to/server.yaml] [-v]
gmountie serve --check      # check the config file and exit
```

Everything else lives in the config file. See **[Server configuration](./server/config.md)** for every option.

## `gmountie mount`

```bash
# Shorthand (recommended):
gmountie mount [user@]host[:port]/volume mountpoint

# Flag form:
gmountie mount mountpoint -s host:port -n volume -u username [flags]
```

CLI flags override the corresponding fields in the client config. With `-c`, anything not set on the CLI falls back to the config.

| Flag                | Short | Default          | Meaning                                                                       |
| ------------------- | ----- | ---------------- | ----------------------------------------------------------------------------- |
| `--server`          | `-s`  | `127.0.0.1:9449` | Server `host:port`.                                                           |
| `--volume`          | `-n`  | _(auto)_         | Volume name to mount. May be omitted when the config/profile sets `mount.volume` or the server exposes exactly one volume. |
| `--auth-type`       | `-t`  | `basic`          | Authentication scheme: `basic` or `mtls`.                                     |
| `--username`        | `-u`  | _(required for basic)_ | Username for basic auth.                                                 |
| `--password`        | `-p`  | _(optional)_     | Password for basic auth (visible in shell history; prefer the prompt or `$GMOUNTIE_AUTH_PASSWORD`). |
| `--credentials`     |       | _(none)_         | Path to a single-blob mount credential (cert/key/CA/endpoint) for mTLS; `$GMOUNTIE_CREDENTIALS` is used when unset. Shared by `mount` and `ls`. |
| `--daemon`          |       | `false`          | Detach after mount is ready. Logs go to `~/.local/state/gmountie/logs/`, one file per mount point. |
| `--raw-ids`         |       | `false`          | Expose the server's raw uid/gid on file metadata, instead of mapping to the local user. Useful for backups and admin tooling. |
| `--profile`         | `-P`  | _(none)_         | Mount a saved profile from `~/.config/gmountie/profiles/`. Mutually exclusive with `--config`. |
| `--set`             |       | _(none)_         | Override any config value, repeatable: `--set cache.enabled=false --set fuse.attr_timeout=5s`. Highest precedence. |
| `--rpc-timeout-meta` |      | _(config)_       | Per-attempt deadline for metadata RPCs (incl. connect/resolve; overrides `rpc.timeout_meta`). |
| `--rpc-timeout-io`  |       | _(config)_       | Per-attempt deadline for data RPCs (overrides `rpc.timeout_io`). |

**Password resolution order** (first non-empty wins): `--password` flag → `$GMOUNTIE_AUTH_PASSWORD` → `auth.password_command` → `auth.password_file` / `$GMOUNTIE_AUTH_PASSWORD_FILE` → `auth.password` (inline) → interactive no-echo prompt.

The mountpoint is **required** unless `mount.path` is set in the config or profile — in that case it can be omitted.

See **[Client configuration](./client/config.md)** for every YAML field including RPC tuning, FUSE knobs, and the optional client-side cache.

## `gmountie unmount`

```bash
gmountie unmount <mountpoint>     # alias: gmountie umount <mountpoint>
```

Unmounts a gMountie volume. For a mount this machine started — including
`--daemon` mounts — it signals the mount process to unmount cleanly (the same
path as Ctrl-C). For a mount started some other way it falls back to
`fusermount3 -u` / `umount`.

## `gmountie status`

```bash
gmountie status
```

Lists the volumes currently mounted by gMountie (foreground and `--daemon`) with
their mountpoint, server, volume, pid, uptime, and whether they work. Entries whose process has
died are pruned automatically. Prints `No active gMountie mounts.` when there
are none.

## `gmountie ls`

```bash
gmountie ls [user@]host[:port]
gmountie ls -c client.yaml
```

Lists volumes the server exposes. Uses the same auth resolution as `mount`.

## `gmountie config show`

```bash
gmountie config show [--for server|client]
gmountie config show --effective [--for server|client]
```

By default, prints the chosen config file **verbatim**, with secrets (passwords
and inline private keys) redacted. It does not merge defaults — omitted fields
fall back to the documented defaults (see the client/server config docs).

Add `--effective` to instead print the **resolved** configuration — your file
merged with the built-in defaults and `GMOUNTIE_*` environment overrides — so
you can see every value gMountie will actually use. Secrets are still redacted.
With `--effective`, pass `--for server` to render a server config (it defaults
to client).

## Profiles

Save reusable targets as client config files under
`~/.config/gmountie/profiles/<name>.yaml` and select one with `--profile`:

```bash
gmountie mount --profile work /mnt/work     # connection + tuning from the profile
gmountie mount --profile work /mnt/work -v  # CLI flags still override the profile
gmountie ls --profile work                  # list a profile's server
gmountie config show --profile work --effective
gmountie profile list                       # names + address/volume
```

A profile is a normal client config, so it carries server, auth, cache, FUSE,
RPC and TLS settings plus `mount.volume` (and an optional `mount.path` default
mountpoint). `--profile` and `--config` are mutually exclusive.

Keep secrets out of the profile with `auth.password_command` (run a command,
e.g. a password manager) or `auth.password_file` (a 0600 file); inline
`auth.password` and the interactive prompt still work. Resolution order:
`--password` > `$GMOUNTIE_AUTH_PASSWORD` > `auth.password_command` >
`auth.password_file` > `auth.password` > prompt.

> **`--daemon` note:** when running in the background the mount process has no
> terminal, so `auth.password_command` must be non-interactive (e.g. `pass`,
> `op run`, or `cat` against a key-agent socket); a command that opens a TTY or
> an interactive prompt will fail once the process detaches.

## `gmountie completion`

```bash
gmountie completion bash | zsh | fish | powershell
```

Generates a shell completion script for the given shell. Load it once to get
tab-completion for commands and flags, e.g.:

```bash
# bash (current shell)
source <(gmountie completion bash)
# zsh (persist)
gmountie completion zsh > "${fpath[1]}/_gmountie"
```

Run `gmountie completion --help` for per-shell install instructions.

## Common recipes

```bash
# Zero-config first run (random password printed once)
gmountie serve

# List what a server exposes
gmountie ls admin@example.com:9449

# Mount shorthand — prompts for password interactively
gmountie mount admin@example.com:9449/shared /mnt/shared

# Mount in the background (detach after mount is ready)
gmountie mount admin@example.com:9449/shared /mnt/shared --daemon

# Mount from a config file (password from config or prompt — not in shell history)
gmountie mount -c ~/.config/gmountie/client.yaml /mnt/shared

# Mount with password from environment (for scripts)
GMOUNTIE_AUTH_PASSWORD=secret gmountie mount admin@example.com:9449/shared /mnt/shared

# Verbose logging for troubleshooting
gmountie mount -v -c client.yaml /mnt/shared

# Server with a custom config
gmountie serve -c /etc/gmountie/server.yaml

# Add a user, or change a password, then apply it without a restart
gmountie user add alice
gmountie user passwd admin
gmountie reload                     # with the same -c as `serve`, if you use one

# Print the server cert fingerprint for TOFU pinning on the client
gmountie fingerprint

# Show effective config (passwords redacted)
gmountie config show --for server

# See what's mounted
gmountie status

# Unmount (cleanly stops a --daemon mount; works for any gmountie mount)
gmountie unmount /mnt/shared
# …or press Ctrl-C in the terminal where a foreground gmountie mount is running,
# …or, for a dead mount: fusermount3 -uz /mnt/shared (macOS: diskutil unmount)
```

## Environment variables

| Variable                       | Effect                                                                                       |
| ------------------------------ | -------------------------------------------------------------------------------------------- |
| `GMOUNTIE_AUTH_PASSWORD`       | Password for basic auth — checked after `--password`, before the config file and the prompt. |
| `GMOUNTIE_AUTH_PASSWORD_FILE`  | Path to a 0600 password file — fallback when `auth.password_file` is not set in config.     |
| `GMOUNTIE_CREDENTIALS`         | Base64-encoded single-blob mount credential (cert/key/CA/endpoint) — fallback when `--credentials` is not given. Used by `mount` and `ls`. |
| `GMOUNTIE_PPROF_ADDR`          | If set (e.g. `127.0.0.1:6060`), the client serves `/debug/pprof/` on that address.         |
| `GMOUNTIE_METRICS_ADDR`        | If set (e.g. `127.0.0.1:9101`), the client serves Prometheus `/metrics` on that address.    |
| `GMOUNTIE_<KEY>`               | Any client config key, dotted path uppercased with `.`→`_` — e.g. `GMOUNTIE_CACHE_ENABLED=false`, `GMOUNTIE_RPC_CONNECTIONS=8`. Same key set as `--set`. |

Precedence: `--set` → `GMOUNTIE_<KEY>` → config file → default. `GMOUNTIE_AUTH_PASSWORD` is useful in scripts where an interactive prompt is not available.

## See also

- [Server configuration](./server/config.md) · [Client configuration](./client/config.md)
- [Troubleshooting](./troubleshooting.mdx)
