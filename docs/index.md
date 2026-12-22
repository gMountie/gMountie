---
id: home
title: gMountie
sidebar_label: Home
slug: /
description: A network filesystem that mounts remote storage anywhere over the internet. No VPN.
---

# gMountie

**Mount a directory from a remote server and use it like a local folder — over the public internet, no VPN, and without falling apart when the network hiccups.** gMountie is built on [FUSE](https://docs.kernel.org/filesystems/fuse/fuse.html) and [gRPC](https://grpc.io): a `gmountie serve` process exposes folders as named **volumes**, and a `gmountie mount` client mounts one locally and proxies every filesystem call to the server.

> **Alpha.** The server runs on Linux; the client on Linux and macOS. Traffic is encrypted and every request needs a login, so you can put it on the public internet. Keep backups, and read [Limits & FAQ](./limitations.md) before you trust it with important files.

## Start here

- **[Quickstart](./quickstart.mdx)** — serve a folder and mount it in two commands.
- **[Limits & FAQ](./limitations.md)** — what it does not do, and what it does not protect you from.
- **[Recipes](./recipes/index.md)** — systemd, Docker, reverse proxy, upgrades and backups.
- **Server reference** — [CLI](./server/cli.md) · [Configuration](./server/config.md)
- **Client reference** — [CLI](./client/cli.md) · [Configuration](./client/config.md)

## How it works

```mermaid
flowchart LR
  subgraph LOCAL["Your machine"]
    direction TB
    M["<b>gmountie mount</b><br/><span style='font-family:var(--font-mono);font-size:11px;color:var(--fg-meta)'>FUSE bridge + local cache</span>"]
  end
  subgraph REMOTE["Remote server"]
    direction TB
    S["<b>gmountie serve</b><br/><span style='font-family:var(--font-mono);font-size:11px;color:var(--fg-meta)'>real folders → named volumes</span>"]
  end
  M <-->|"gRPC over HTTP/2 · metadata · data · events"| S
  classDef primary stroke-width:1.5px
  class S primary
```

The client implements a FUSE filesystem and turns each syscall into a gRPC call against the server, which serves it from the configured volume's real directory. Metadata, file data, and cache-invalidation events travel over three separate gRPC services, so they can be routed and tuned independently.

## Design deep-dives

- [Architecture & Protocol](./design/architecture.md)
- [Caching & Consistency](./design/caching-and-consistency.md)
- [Performance](./design/performance.md)
- [Identity & Permissions](./design/identity-and-permissions.md)
- [Operations & Packaging](./design/operations-and-packaging.md)
