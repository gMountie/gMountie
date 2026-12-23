---
id: comparison
title: Compared to other ways of mounting remote storage
sidebar_label: Comparison
description: Where gMountie sits next to NFS, SMB, sshfs, Tailscale Drive, rclone and S3 mounts — a property matrix and when each makes sense.
---

# Compared to other ways of mounting remote storage

All of these mount files from another machine. They differ in what they need, what they do on a slow or unreliable link, and which programs work on them.

## Property matrix

| | gMountie | NFSv4 | SMB | sshfs | Tailscale Drive | rclone mount | s3fs / goofys |
|---|---|---|---|---|---|---|---|
| **Protocol** | gRPC over TLS | NFS over TCP | SMB 3 over TCP | SFTP over SSH | WebDAV in WireGuard | whatever the storage speaks | S3 API |
| **Over the internet** | directly, or behind a reverse proxy | in a VPN, or with NFS over TLS on recent kernels | in a VPN | directly | inside your tailnet | directly | directly |
| **Login** | password or client certificate | the machine, or Kerberos | password or Kerberos | SSH keys or password | your tailnet | the storage's own | access keys |
| **Client cache** | memory and disk, on by default; other clients' changes are pushed | memory; on disk with `fsc`; delegations | memory; on disk with `fsc` on Linux; leases | memory, for a short time | depends on the system | memory; on disk with `--vfs-cache-mode` | depends on the tool |
| **Connection drops** | waits about a minute and continues, open files included | waits until the server is back (`hard`) | waits or ends, depending on the system | ends, or reconnects with `-o reconnect` without the open files | per request | retries per request | retries per request |
| **Rename, locks** | atomic rename; locks work between clients | atomic rename; locks work between clients | atomic rename; locks work between clients | rename works; no locks between clients | basic file operations | depends on the storage | rename copies the object; no locks |
| **Server** | Linux | Linux, BSD, NAS devices and more | Windows, Samba, NAS devices | anything with SSH | anything with Tailscale | none: cloud storage and more | none: object storage |
| **Client** | Linux, macOS | Linux, macOS, Windows | Windows, macOS, Linux | Linux, macOS, Windows (third party) | Linux, macOS, Windows | Linux, macOS, Windows | Linux, macOS |
| **Maturity** | alpha | decades of production use | decades of production use | long established | new | mature | mature |

## When each makes sense

- **gMountie**: you want a folder on your own server to behave like a local one, over the internet, without a VPN. It fits machines that come and go, such as a rented GPU box that needs your dataset.
- **NFS**: the machines share a fast network or you already run a VPN. It is the proven choice there. Listing and opening many files gets slow as the distance grows.
- **SMB (Samba)**: Windows machines or a NAS on your home or office network. It works with everything there. Over the internet it needs a VPN: many providers block its port, and it was not made for long distances.
- **sshfs**: you have SSH access and want something now, with nothing to install on the server. It is also good at a single large upload.
- **Tailscale Drive**: everybody involved is on your tailnet and you want to share a folder of documents or media.
- **rclone mount**: your files are in cloud storage, of almost any kind. Turn on `--vfs-cache-mode full` for normal programs.
- **s3fs / goofys**: your data is in S3 and has to stay in S3 form.

## What gMountie isn't

- **Not a sync tool.** Files stay on the server, and you need a connection to use them. For offline access use Syncthing or similar.
- **Not a backup.** Deleting a file through the mount deletes it on the server.
- **Not a cluster.** One server serves many clients. There is no replication and no failover.

The full list is on [Limits & FAQ](./limitations.md).

## See also

- [Quickstart](./quickstart.mdx)
- [Cache & consistency](./concepts/cache.mdx)
- [Sessions & reconnect](./concepts/sessions-and-reconnect.mdx)
