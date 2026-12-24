---
title: Upgrade, back up, uninstall
sidebar_label: Upgrade & backup
description: How to upgrade a gMountie server and its clients, what to back up, and how to remove everything.
---

# Upgrade, back up, uninstall

## Upgrade

gMountie is still at version 0.x: a release may change the configuration or the way client and server talk to each other. **Run the same version on both sides.**

1. Read the [release notes](https://github.com/gMountie/gMountie/releases) of every version you skip. Changes that need your attention are listed as breaking.
2. Unmount the clients (`gmountie unmount <mountpoint>`).
3. Upgrade the server: replace the binary and restart, `docker compose pull && docker compose up -d`, or `helm upgrade`.
4. Upgrade the clients: run the installer again, or replace the binary. Mount again.

Image tags are written with a `v`, for example `v0.37.0`.

`gmountie version <user>@<host>:<port>` shows both versions. The server refuses to start with a setting it doesn't know, and names the line.

You can restart a server without unmounting. Clients wait for about a minute and then continue. Programs get an error if it takes longer.

## Back up

gMountie stores your files as ordinary files in the folders you share. It is **not a backup**: a deletion or an overwrite on a client happens on the server right away. Back up these on the server, with the tool you already use:

| What | Where |
|---|---|
| The shared folders | each volume's `path` |
| The configuration | the file you pass to `serve -c` |
| The certificate and state | `/var/lib/gmountie` (systemd recipe), `/state` (Docker), the `-state` PVC (Helm), otherwise `~/.local/state/gmountie` |

Back up the folders on the server itself, not through a mount. That is faster, and it keeps owners and permissions.

The state of a container is in a named volume. Copy it out and back in as a tar file, which keeps the owner of the files. The server cannot read them otherwise:

```bash
docker cp -a gmountie:/state - > state.tar      # back up
docker cp -a - gmountie:/ < state.tar           # restore, then: docker restart gmountie
```

**To restore a server**, put the folders, the configuration and the state back in their places with their owners, then start the same version of gMountie. Clients that were mounted continue or can mount again without a question about the certificate.

Without the old certificate everything still works, but each client reports a changed certificate until you [accept the new one](../troubleshooting.mdx).

## Uninstall

On a client:

```bash
gmountie status                       # lists what is mounted
gmountie unmount ~/shared
systemctl --user disable --now gmountie@shared   # if you mount at login
rm ~/.config/systemd/user/gmountie@.service
gmountie wal status shared            # only with the write cache, for each volume: is anything unsent?
rm "$(command -v gmountie)"           # with sudo when it is in /usr/local/bin
rm -rf ~/.cache/gmountie ~/.config/gmountie ~/.local/state/gmountie   # cache, settings and known servers
```

Writes that `gmountie wal status` lists are only in `~/.cache/gmountie`: mount that volume once more, or save them with `gmountie wal recover`, before you delete the folder. FUSE itself (`fuse3`, macFUSE) stays, since other programs may use it.

On a server with the systemd unit:

```bash
sudo systemctl disable --now gmountie
sudo rm /etc/systemd/system/gmountie.service /usr/local/bin/gmountie
sudo rm -r /etc/gmountie /var/lib/gmountie
sudo systemctl daemon-reload
sudo userdel gmountie                 # if you made that user
```

A server that you started by hand keeps its files in `~/.config/gmountie` and `~/.local/state/gmountie`. **Its first-run volume is `~/.local/share/gmountie/shared`**: move your files out before you delete that. Folders that you named yourself stay as they are.

With Docker Compose, `docker compose down` keeps the files and `down --volumes` deletes them. With Helm, `helm uninstall` keeps both PVCs until you delete them yourself.
