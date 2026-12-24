---
title: Server CLI
sidebar_label: CLI
description: Flags for `gmountie serve` — the server entry point. Most settings live in the config file; the CLI keeps to file selection and verbosity.
---

# Server CLI

`gmountie serve` starts the server: it loads a YAML config, opens the configured volumes, and listens on the configured port for gRPC connections. Everything tunable lives in the **[server config file](./config.md)** — the CLI keeps a tight surface.

## Basic Usage

The basic syntax for starting the server is:

```bash
gmountie serve [flags]
```

## Command Flags

| Flag      | Short | Default                        | Description                |
|-----------|-------|--------------------------------|----------------------------|
| --config  | -c    | ~/.config/gmountie/server.yaml | Path to configuration file |
| --verbose | -v    | false                          | Enable verbose logging     |
| --check   |       | false                          | Check the config file and exit without starting the server |

## Configuration File

A path given with `-c` must exist; the server never creates or overwrites it. If no configuration file is specified, gMountie will:

1. Look for a config file at `~/.config/gmountie/server.yaml`
2. If not found, generate one at that location with the following defaults:
   - `address: 0.0.0.0`, `port: 9449`
   - one volume `shared` whose path is auto-created at `$XDG_DATA_HOME/gmountie/shared`
   - one user `admin` with a **randomly generated password**, printed once to the console and stored as an argon2id hash
3. Print the generated admin password **once** — save it, it will not be shown again

To change the password later, run `gmountie user passwd admin`, then `gmountie reload`.

An illustrative default config looks like:

```yaml
server:
  address: 0.0.0.0
  port: 9449
  metrics: true
auth:
  type: basic
  users:
    - username: admin
      password_hash: $argon2id$v=19$m=19456,t=2,p=1$...  # randomly generated; change with: gmountie user passwd admin
      volumes: ["*"]   # all volumes; or name them: [shared]
volumes:
  - name: shared
    path: /home/user/.local/share/gmountie/shared
```

## Examples

1. Start server with default configuration:
   ```bash
   gmountie serve
   ```

2. Start server with custom config file:
   ```bash
   gmountie serve -c /path/to/config.yaml
   ```

3. Start server with verbose logging:
   ```bash
   gmountie serve -v
   ```

## Managing users

```bash
gmountie user add alice --volumes shared,photos   # asks for a password; '*' grants every volume
gmountie user passwd alice
gmountie user remove alice
gmountie user list
```

These edit the server config file and leave its comments and layout alone. Pass `-c` when the file is not in the default place. To write the hash yourself, `gmountie genpass` prints one.

A volume with [`static` mapping](../concepts/identity.mdx#static) also needs a uid and gid for each user. Add the name to the volume's `mapping.users` by hand first, then run `user add`. To remove someone, run `user remove`, then delete the mapping entry. Until then it does no harm; `gmountie serve --check` lists such entries.

## Applying changes without a restart

```bash
gmountie serve --check   # optional: is the file valid, and would the server start with it?
gmountie reload
```

`gmountie reload --check` only tells whether a reload would accept the file.

The running server re-reads its config and applies the `auth` section: users, passwords, volume grants and revoked certificates. Anyone who was removed, lost their last volume or got a new password is disconnected at once. Files that somebody has open on a volume they lost are closed. Everyone else keeps working. Changes to other sections need a restart, and the command names them. It also prints the file that the server read. With `-c` for the server, pass the same `-c` here. A file with a mistake is refused and changes nothing.

`gmountie reload` talks to the [ops endpoint](./config.md) on this machine. When that endpoint has its own credentials, send the server a SIGHUP instead (`systemctl reload gmountie`), which does the same and logs the result. The same helps when another program uses the port (9090): the server then logs at start that its ops listener is not running. Give it another port with `server.ops.addr`.

A user who lost one of several volumes stays connected, and files they already have open on it stay readable until closed.

## Security Considerations

1. The server ships with TLS enabled by default — a self-signed cert is auto-generated on first run. Run `gmountie fingerprint` on the server to get the fingerprint for TOFU pinning on the client.
2. Server credentials use argon2id hashing — the config field is `password_hash`, not `password`. `gmountie user` and `gmountie genpass` write valid ones.
3. The first-run default binds to `0.0.0.0`. This is intentional: the random generated password and auto-TLS make the zero-config default safe to expose. To restrict to a specific interface, set `server.address` in the config.

## See Also
- [Server Configuration](./config.md) - Detailed configuration file options
