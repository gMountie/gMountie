---
title: Use a mount in a Docker container
sidebar_label: Mounts in containers
description: Let a media server, a backup job or any other container on the client read and write a mounted gMountie volume.
---

# Use a mount in a Docker container

**End state:** a container on your client machine works with the files of a gMountie volume, and keeps working when the mount is restarted.

By default only the user who mounted a volume can use it, not even root, and Docker is another user. It then fails with one of these:

```text
error while creating mount source path '/home/you/mnt/shared': mkdir /home/you/mnt/shared: file exists
invalid mount config for type "bind": stat /home/you/mnt/shared: permission denied
```

## 1. Open the mount to other users

```bash
echo user_allow_other | sudo tee -a /etc/fuse.conf      # once per machine
mkdir -p ~/mnt/shared
gmountie mount --set fuse.allow_other=true admin@host.example:9449/shared ~/mnt/shared
```

In a [profile](../client/config.md), the setting is:

```yaml
fuse:
  allow_other: true
```

Every user of the machine can now reach the mount, as far as the files' permission bits allow. Files that are yours on the server look like yours here too, so the simplest container is one that runs as you.

## 2. Give the container the folder above the mount

```bash
docker run --rm --user "$(id -u):$(id -g)" \
  -v ~/mnt:/data:rslave \
  alpine ls -l /data/shared
```

Or in a compose file:

```yaml
services:
  app:
    image: alpine
    user: "1000:1000"            # your uid and gid: id -u, id -g
    volumes:
      - type: bind
        source: /home/you/mnt    # the folder above the mount
        target: /data
        bind:
          propagation: rslave
```

- **The folder above, with `rslave`.** The container then sees a mount that is made or restarted later. With the mount itself (`~/mnt/shared:/data`), you have to mount before the container starts, and restart the container after every remount. Until then it gets `Transport endpoint is not connected`.
- **Nothing mounted looks like an empty folder.** A program that treats missing files as deleted, such as a sync or a media library that cleans up, should check for a file that is always there before it starts.
- **Docker Desktop** runs containers in a virtual machine, so this recipe is for Docker on Linux.

To have the volume mounted before anyone logs in, use the [boot unit](./systemd.md#mount-a-volume-at-boot).

## See also

- [Mount at login](./mount-at-login.md)
- [`fuse` options](../client/config.md#fuse-options)
