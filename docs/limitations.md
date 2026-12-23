---
title: Limits & FAQ
sidebar_label: Limits & FAQ
description: What gMountie does not do, what it does not protect you from, and short answers to common questions. Read this before you trust it with important files.
---

# Limits & FAQ

gMountie is alpha software. This page lists what to expect before you trust it with files you care about.

## Your data

- **Keep backups.** gMountie is not a backup: what you delete or overwrite through a mount is gone on the server too. See [what to back up](./recipes/upgrade-and-backup.md).
- **Written data reaches the server within about 2 seconds**, or right away when the program calls `fsync` or closes the file. If the client machine crashes before that, those last bytes are lost.
- **When the server is away, those bytes wait** and are sent when it is back. After more than a minute (`server.session.grace_period`) without a connection, files that were open have to be reopened: the program gets an error, and what it wrote in the meantime is lost.
- **An error on save or close is real.** It means that the server did not store everything, for example because its disk is full. Keep the original until the copy succeeded.
- **Every version may break the last one.** Run the same version on client and server, and read the release notes before you upgrade.

## Files and programs

| | |
|---|---|
| **Who can read a mount** | Only the user who made it, not even root, unless you set [`fuse.allow_other`](./client/config.md#fuse-options). |
| **Changes by other clients** | Pushed right away. |
| **Changes made on the server itself** | Seen within 30 seconds (`cache.attr_ttl` and `cache.dir_ttl`). |
| **File watching** (`inotify`, editors that reload) | Reports only changes made through the same mount. |
| **Locks** (`flock`, `fcntl`) | Held on the server, so they work between clients: whoever gets the lock sees what the previous holder wrote. A server restart drops them. |
| **Databases** | Not a good place for a busy database. SQLite works with `PRAGMA journal_mode=DELETE`; its WAL mode does not. |
| **A disk or bind mount inside a volume** | Listed, but nobody can open it: a volume is one file system. Share it as a volume of its own. The server names it in a warning at start. |
| **Shared writable `mmap`** | Can crash a program when the server is unreachable. [`fuse.direct_io`](./client/config.md#fuse-options) makes it fail cleanly instead. |
| **Pipes, sockets and device files** | Cannot be created on a mount. |
| **Files deleted while a program has them open** | Keep working, but not across a server restart: the program then gets an error. |
| **A file replaced by another client while you open it** | The open can fail with `Stale file handle`. Open it again. |
| **Two clients writing one file** | Without locks the last write wins. |
| **Offline use** | None. The cache speeds up reads, but the server must be reachable. |
| **Many tiny files** | Each new file needs a few round trips, so creating thousands over a slow link takes time. `rsync` onto a mount needs about four times as many as `cp`; for a first copy use `cp` or `tar`. |
| **Platforms** | Server: Linux. Client: Linux, and macOS with macFUSE. No Windows. |
| **Experimental** | The write cache (`wal.enabled`) and server delegation. Both are off by default. |

## Security

Traffic is encrypted, every request needs a login, and a user sees only the volumes you grant. gMountie does **not** protect you from these:

- **The server's owner can read everything.** Files are stored as ordinary files, without encryption by gMountie. The client's disk cache is not encrypted either.
- **The first connection is trusted.** With the server's own certificate, the client remembers what it sees first, like SSH. Compare it with `gmountie fingerprint` on the server, or use a certificate from a public CA.
- **Guessing passwords is slowed down, not blocked.** There is no lockout per user or address. Use a long password (the generated one is), or client certificates.
- **Floods.** Connections that haven't logged in are limited in number and in what they may send, but somebody with enough bandwidth can still slow the server down. A firewall or a [reverse proxy](./recipes/caddy-reverse-proxy.md) can limit them.
- **A server you don't trust.** It decides which files, names and programs you see. Only mount servers you trust.
- **Removed access and open files.** After you remove a user's access to a volume and reload, new requests are refused, but a file that is already open can stay usable until the client disconnects.
- **Per-user permissions need a server that runs as root.** Otherwise everything happens as the server's own user, and all your users have the same rights inside a volume. In `passthrough` mode the server believes the ids that the client sends. See [Identity & ownership](./concepts/identity.mdx).
- **Metrics and health** listen on the server machine only. Keep it that way, or add a login.

Found a hole? [Report it privately](https://github.com/gMountie/gMountie/security/policy).

## Questions

**Do I need a VPN?** No. Open the port (9449 by default) or put the server behind a reverse proxy.

**Can several people use one server?** Yes. Give each their own login and [volumes](./server/config.md). For separate file owners, read [Identity & ownership](./concepts/identity.mdx).

**What happens when the connection drops?** Programs wait, for about a minute by default, and continue when the server is back, with their files still open. After that they get an error. `gmountie status` shows why a mount is waiting.

**I lost or forgot the admin password.** On the server, run `gmountie user passwd admin` and then `gmountie reload`.

**Where is the cache, and can I delete it?** `~/.cache/gmountie`. Yes, while nothing is mounted. If you use the experimental write cache, make sure `gmountie wal status` shows nothing pending first.

**Is it faster than sshfs or NFS?** It depends. Reads over a slow link are its strong side, and repeated reads come from the cache. For one large upload sshfs can be faster. Try it with your own files.

**Can I use it on Windows?** No. WSL has not been tested.
