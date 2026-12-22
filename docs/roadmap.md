---
id: roadmap
title: Roadmap
sidebar_label: Roadmap
description: What gMountie is for, what is being worked on, what may come later, and what is not planned.
---

# Roadmap

gMountie wants to be what NFS is on a local network, for the internet: mount a folder from your own server from anywhere, without a VPN, as simply as a local share. Three things follow from that:

- **Distance must not hurt.** Every extra round trip per file operation counts as a bug.
- **Short outages must not break programs.** Open files survive a dropped connection or a quick server restart; programs just wait.
- **Safe on the public internet by default.** Encrypted, with a login, and no access that wasn't granted.

What changed in each version is on the [releases page](https://github.com/gMountie/gMountie/releases). How things work today is described in the design pages, starting with [Architecture & protocol](./design/architecture.md).

## Now

- **A first version for other people to try.** Setup guides that work as written, clear errors, honest [limits](./limitations.md).
- **Real use of the write cache.** Writing many small files over a slow link is where gMountie is weakest. The [write cache](./design/delegation-recall.md) (`wal.enabled`) fixes that for one client that writes, and is tested hard, but it stays experimental and off until it has proven itself in daily use.

## Next

- Mounts that other users of the same machine can read (`allow_other`).
- Limits for connections and login attempts per address.
- Passing on file changes to programs that watch folders, as far as FUSE allows it.
- Keeping locks across a server restart.
- go-fuse 3.0 once it is final. The client already runs on its release candidate.

## Later, maybe

- **Login through an identity provider** (OIDC/JWT) next to passwords and client certificates.
- **A cache server near many clients.** One gMountie process mounts the origin over the slow link and serves many machines beside it. The protocol already carries what it needs: file versions and pushed changes.
- **QUIC / HTTP/3**, once grpc-go supports it. It would keep a connection alive when the network changes.
- **Fewer copies while reading**, with a custom gRPC codec. See [Performance](./design/performance.md#52-zero-copy-codecv2-marshaling-serialization-win).

## Not planned

- **Sync or offline use.** Files stay on the server.
- **Replication or failover.** One server owns a volume.
- **A server for macOS or Windows.** The checks that keep clients inside a volume use Linux system calls.
- **A graphical client in this repository.** It is a command-line program and a Go library.
- **Compatibility between 0.x versions.** Client and server come from the same project, so a better design wins over an old format. Breaking changes are listed in the release notes.

## Have a say

[Open a discussion](https://github.com/gMountie/gMountie/discussions) or an [issue](https://github.com/gMountie/gMountie/issues). What people actually run into decides the order here.
