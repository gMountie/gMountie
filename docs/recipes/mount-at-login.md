---
title: Mount a volume when you log in
sidebar_label: Mount at login
description: Mount a gMountie volume automatically for your own user, with a systemd user unit on Linux or a LaunchAgent on macOS.
---

# Mount a volume when you log in

**End state:** the volume is mounted whenever you are logged in, comes back after a crash or a network outage, and needs no root and no typed password. For a volume that should be there before anyone logs in, use the [boot unit](./systemd.md#mount-a-volume-at-boot).

## 1. Write a profile

```yaml title="~/.config/gmountie/profiles/shared.yaml"
server:
  address: host.example
  port: 9449
auth:
  type: basic
  username: admin
  password_command: secret-tool lookup service gmountie-shared   # prints the password
mount:
  type: single
  volume: shared
  path: ~/mnt/shared
```

`password_command` can be any command that prints the password:

| | Save the password once | `password_command` |
|---|---|---|
| GNOME, KDE | `secret-tool store --label gMountie service gmountie-shared` | `secret-tool lookup service gmountie-shared` |
| macOS | `security add-generic-password -a "$USER" -s gmountie-shared -w` | `security find-generic-password -s gmountie-shared -w` |

Without a keychain, use `password_file:` with a file that only you can read (`chmod 600`).

Mount it once by hand. This also stores the server's certificate:

```bash
mkdir -p ~/mnt/shared
gmountie mount --profile shared     # Ctrl-C unmounts
```

## 2. Linux: a systemd user unit

```ini title="~/.config/systemd/user/gmountie@.service"
[Unit]
Description=gMountie mount %i
Documentation=https://docs.gmountie.dev
# Keep trying for as long as the server is unreachable.
StartLimitIntervalSec=0

[Service]
# The path that `command -v gmountie` prints.
ExecStart=/usr/local/bin/gmountie mount --profile %i
Restart=on-failure
RestartSec=10s

[Install]
WantedBy=default.target
```

```bash
systemctl --user daemon-reload
systemctl --user enable --now gmountie@shared      # the profile's name
systemctl --user status gmountie@shared
journalctl --user -u gmountie@shared               # its log
```

The mount ends when you log out. `loginctl enable-linger` keeps it, but a keychain is usually locked until you log in, so use a `password_file:` with it.

## 2. macOS: a LaunchAgent

```xml title="~/Library/LaunchAgents/dev.gmountie.shared.plist"
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>             <string>dev.gmountie.shared</string>
  <key>ProgramArguments</key>
  <array>
    <!-- the path that `command -v gmountie` prints -->
    <string>/usr/local/bin/gmountie</string>
    <string>mount</string>
    <string>--profile</string>
    <string>shared</string>
  </array>
  <key>RunAtLoad</key>         <true/>
  <key>KeepAlive</key>         <dict><key>SuccessfulExit</key><false/></dict>
  <key>StandardErrorPath</key> <string>/tmp/gmountie-shared.log</string>
</dict>
</plist>
```

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/dev.gmountie.shared.plist
launchctl bootout gui/$(id -u)/dev.gmountie.shared      # to stop and unmount
```

## Check it

`gmountie status` lists the mount and says so when it has a problem, for example a changed password. If the mount is not listed, the log says why: `journalctl --user -u gmountie@shared` on Linux, `/tmp/gmountie-shared.log` on macOS.

## See also

- [Client configuration](../client/config.md)
- [Use a mount in a Docker container](./mount-in-containers.md)
