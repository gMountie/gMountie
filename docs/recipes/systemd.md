---
title: Run the server as a systemd unit
sidebar_label: systemd unit
description: Long-lived gMountie server on a Linux host, managed by systemd. Restart-on-crash, journald logging, runs as an unprivileged user. Also mounts a volume at boot on a client.
---

# Run the server as a systemd unit

**End state:** `gmountie serve` runs as an unprivileged user, starts at boot, restarts if it crashes, and logs to `journalctl`. About 5 minutes.

## What you need

- A Linux host with systemd (any modern distro).
- The `gmountie` binary on the host (`/usr/local/bin/gmountie` in this recipe).
- A directory you want to share (`/srv/shared` in this recipe).

## 1. Create a user for the server

The server does everything as the user it runs as. For a new share, give it an account of its own:

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin gmountie
sudo install -d -m 750 -g gmountie /etc/gmountie
sudo install -d -o gmountie -g gmountie /srv/shared      # only for a new, empty folder
```

**Sharing a folder that already has files?** Then run the server as the user who owns them, for example `alice`. Leave out the `useradd` and the last command, which would change the folder's owner and permissions. Use `alice` instead of `gmountie` in the other commands on this page, and set `User=alice` and `Group=alice` in the unit. New files then belong to `alice` too, and local programs keep working. To give each client user their own identity on the server instead, see [Identity & ownership](../concepts/identity.mdx).

## 2. Write the config

```yaml title="/etc/gmountie/server.yaml"
server:
  address: 0.0.0.0
  port: 9449
auth:
  type: basic
  users:
    - username: admin
      password_hash: $argon2id$v=19$m=19456,t=2,p=1$...   # output of: gmountie genpass
      volumes: ["*"]   # all volumes; or name them: [shared]
volumes:
  - name: shared
    path: /srv/shared
```

```bash
sudo chown root:gmountie /etc/gmountie/server.yaml
sudo chmod 640 /etc/gmountie/server.yaml   # it holds password hashes
```

## 3. The unit file

```ini title="/etc/systemd/system/gmountie.service"
[Unit]
Description=gMountie server
Documentation=https://docs.gmountie.dev
After=network-online.target
Wants=network-online.target
# Every volume's path. If one is on a disk of its own, the server then starts
# after that disk is mounted, and not on the empty folder below it.
RequiresMountsFor=/srv/shared

[Service]
# The owner of the shared files: everything clients do happens as this user.
User=gmountie
Group=gmountie
ExecStart=/usr/local/bin/gmountie serve -c /etc/gmountie/server.yaml
# Applies changed users, passwords and access rules without a restart. Other
# changes need `systemctl restart`. A file with a mistake fails the reload.
ExecReload=/usr/local/bin/gmountie reload --check -c /etc/gmountie/server.yaml
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=2s
# The server finishes running requests for up to 30s when it stops.
TimeoutStopSec=45s

# /var/lib/gmountie: the TLS certificate that clients pin, and session state.
StateDirectory=gmountie
StateDirectoryMode=0700
Environment=XDG_STATE_HOME=/var/lib

# Sandboxing. The file system is read-only except for the shared folders: list
# every volume's path here. With the "-", a missing folder is reported by the
# server itself and does not get in the way of a reload.
ProtectSystem=strict
ReadWritePaths=-/srv/shared
# Remove this line to share a folder under /home.
ProtectHome=true
PrivateTmp=true
NoNewPrivileges=true
CapabilityBoundingSet=
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
LockPersonality=true
MemoryDenyWriteExecute=true
RestrictRealtime=true
# Do not add RestrictSUIDSGID=: it blocks openat2(2), which the server uses to
# keep clients inside the shared folder. Every file operation would then fail.

[Install]
WantedBy=multi-user.target
```

When you add a volume with another path, add the path to `RequiresMountsFor=` and `ReadWritePaths=` too. A folder that is missing in `ReadWritePaths=` is read-only for the server.

## 4. Enable and start

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now gmountie
sudo systemctl status gmountie
```

If the status is `active (running)`, mount it from a client as in the [Quickstart](../quickstart.mdx).

## Change users and volumes

`gmountie user` edits the config for you. Pass `-c`, because the service's file is not in the default place:

```bash
sudo gmountie user add alice --volumes shared -c /etc/gmountie/server.yaml
sudo systemctl reload gmountie
```

A reload applies users, passwords and access rules, and people who stay connected don't notice. **A new or changed volume needs `sudo systemctl restart gmountie`**, and so does anything under `server:`. If the file has a mistake, the reload fails and the old settings stay; `systemctl status gmountie` names the line.

To compare the certificate that a client asks about, run `sudo gmountie fingerprint` on the server.

## Logs

```bash
sudo journalctl -u gmountie -f          # follow
sudo journalctl -u gmountie --since '15 min ago'
```

The log lines are JSON when they don't go to a terminal.

## Health and metrics

The server answers on `127.0.0.1:9090`, on the server machine only:

```bash
curl http://127.0.0.1:9090/readyz        # 200 = ready
curl http://127.0.0.1:9090/metrics       # Prometheus text format
```

See [ops endpoints](../server/config.md#ops-endpoints) to scrape it from another machine.

## Upgrading

```bash
sudo install -m 755 ./gmountie /usr/local/bin/gmountie   # replace the binary
sudo systemctl restart gmountie
```

Mounted clients wait and reconnect. Read [Upgrade, back up, uninstall](./upgrade-and-backup.md) first: client and server should run the same version.

## Mount a volume at boot

For your own user and without root, see [Mount at login](./mount-at-login.md). On a client, this unit keeps a volume mounted across reboots, and keeps trying while the server is unreachable. It ships as `packaging/systemd/gmountie-mount@.service`:

```ini title="/etc/systemd/system/gmountie-mount@.service"
[Unit]
Description=gMountie mount of %i
Documentation=https://docs.gmountie.dev
After=network-online.target
Wants=network-online.target
# Keep trying for as long as the server is unreachable.
StartLimitIntervalSec=0

[Service]
# Only the user that mounts can read the files: set the user who needs them.
User=alice
# SERVER, VOLUME, MOUNTPOINT and the password. systemd reads it as root.
EnvironmentFile=/etc/gmountie/%i.env
# Clear a mount that a crash left behind.
ExecStartPre=-/usr/bin/fusermount3 -uqz ${MOUNTPOINT}
ExecStart=/usr/local/bin/gmountie mount ${SERVER}/${VOLUME} ${MOUNTPOINT}
Restart=on-failure
RestartSec=10s

[Install]
WantedBy=multi-user.target
```

Set `User=` to the person who needs the files: **a mount is readable only by the user who made it**, not even by root. To let others in, see [`fuse.allow_other`](../client/config.md#fuse-options). Each mount has its own settings file:

```bash
sudo install -d /etc/gmountie                                 # unless it is there already
sudo install -m 600 /dev/null /etc/gmountie/shared.env        # readable by root only, before the password is in it
sudo nano /etc/gmountie/shared.env                            # or any other editor
```

```bash title="/etc/gmountie/shared.env"
# Settings for one mount: gmountie-mount@NAME.service reads /etc/gmountie/NAME.env.
# It holds the password, so keep it readable by root only (mode 600).
SERVER=admin@host.example:9449
VOLUME=shared
MOUNTPOINT=/mnt/shared
GMOUNTIE_AUTH_PASSWORD=replace-me
```

```bash
sudo install -d -o alice /mnt/shared                        # the mount point belongs to that user
sudo systemctl daemon-reload
sudo systemctl enable --now gmountie-mount@shared.service   # reads /etc/gmountie/shared.env
```

The first connection trusts the server's certificate and remembers it. To keep the password out of the settings file, use `auth.password_command` or `auth.password_file` in that user's [client configuration](../client/config.md).

## See also

- [Server CLI](../server/cli.md) · [Server configuration](../server/config.md)
- [Docker & Compose](./docker.md) for a container instead
- [Reverse proxy](./caddy-reverse-proxy.md) to put Caddy, nginx or Traefik in front
