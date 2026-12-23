---
title: Server configuration
sidebar_label: Configuration
description: Every server.yaml field — server, keepalive, session, tls, grpc, ops, log, auth, volumes — with types, defaults, and valid ranges.
---

# Server configuration

The server reads a YAML file. The main sections are **`server`** (listen address and transport tuning, including the `tls`, `grpc`, `ops`, `keepalive`, and `session` sub-blocks), **`auth`** (credentials and per-user volume access), **`volumes`** (the directories you're sharing), and an optional **`log`** block. If you don't pass `-c`, gMountie writes a default config to `~/.config/gmountie/server.yaml` on first run.

## Configuration File Structure

The configuration file has these main sections:

- Server configuration (`server`, with `tls` / `grpc` / `ops` / `keepalive` / `session` sub-blocks)
- Authentication configuration (`auth`)
- Volumes configuration (`volumes`)
- Logging configuration (`log`, optional)

Basic example:

```yaml
server:
  address: 0.0.0.0
  port: 9449
auth:
  type: basic
  users:
    - username: admin
      password_hash: $argon2id$v=19$m=19456,t=2,p=1$...  # output of: gmountie genpass
      volumes: ["*"]   # all volumes; or name them: [shared]
volumes:
  - name: shared
    path: /srv/shared
```

## Server Options

The `server` section configures the core server settings:

| Option                          | Type     | Default      | Description                                                                                  |
|---------------------------------|----------|--------------|----------------------------------------------------------------------------------------------|
| address                         | string   | "0\.0\.0\.0" | IP address the server listens on                                                             |
| port                            | integer  | 9449         | Port number for the gRPC server                                                              |
| metrics                         | boolean  | true         | Enable/disable the gRPC Prometheus interceptors (`grpc_server_*` series)                     |
| plain\_metrics\_addr            | string   | ""           | Extra **unauthenticated** plain-HTTP listener serving only `/metrics` ([details](#plain-metrics-listener)). Empty = disabled. |
| frame\_size\_bytes              | integer  | 1048576      | Chunk size for server-streamed reads (1 MiB). Range [4096, 16777216].                        |
| pprof                           | boolean  | false        | Expose `/debug/pprof/*` on the ops HTTP server                                               |
| subscribe\_buffer\_size         | integer  | 256          | Per-subscriber channel depth in the event bus. Minimum 1.                                    |
| subscribe\_heartbeat\_interval  | duration | 10s          | How often the event bus emits a HEARTBEAT to each live subscriber                            |

The inbound message-size cap lives under
[`server.grpc.limits.max_recv_message_size`](#grpc)
(default 16 MiB) — the legacy top-level `max_message_bytes` and the
deprecated `metrics_addr` keys were removed. The ops HTTP server address is
[`server.ops.addr`](#ops-endpoints). (`plain_metrics_addr` above is
**unrelated** to the removed `metrics_addr`, which configured the ops
listener — the new key starts a [separate scrape-only
listener](#plain-metrics-listener).)

Example:

```yaml
server:
  address: 192.168.1.100 # Listen on specific interface
  port: 8080 # Custom port
  metrics: false # Disable gRPC Prometheus interceptors
```

### Keepalive

The `server.keepalive` block tunes gRPC HTTP/2 keepalive pings. Defaults
make the server ping idle connections every 30s and tear them down 10s
after a missed ACK, so a dead client (or a half-open NAT path) surfaces
within ~40s instead of waiting on TCP timeouts.

| Option                          | Type     | Default | Description                                                      |
|---------------------------------|----------|---------|------------------------------------------------------------------|
| time                            | duration | 30s     | Interval between pings to an idle connection                     |
| timeout                         | duration | 10s     | Wait time for a ping ACK before closing the connection           |
| min\_time                       | duration | 10s     | Minimum interval the server tolerates between client pings       |
| permit\_without\_stream         | boolean  | true    | Allow client pings when no streams are in flight                 |

Example:

```yaml
server:
  keepalive:
    time: 15s
    timeout: 5s
    min_time: 5s
    permit_without_stream: true
```

### Session

The `server.session` block controls how long the server retains a
disconnected client's session before reaping it. A session holds an fd
table and an idempotency cache. Keeping it alive for a grace period lets
a reconnecting client resume its open file handles transparently, without
issuing fresh `Open` calls.

| Option                     | Type     | Default | Description                                                                                              |
|----------------------------|----------|---------|----------------------------------------------------------------------------------------------------------|
| grace\_period              | duration | 60s     | How long a disconnected session (fds + idempotency cache) is retained before reaping. Must be >= 1s.    |
| idempotency\_cache\_size   | int      | 4096    | Per-session LRU capacity for request-id deduplication. 0 uses the default. Raise if sustained write concurrency — in-flight plus retried mutations — approaches a few thousand. |
| max\_open\_files           | int      | 16384   | Maximum fds one client session may hold open; further opens fail with `EMFILE`. Bounds what a single client can pin. 0 uses the default. |
| max\_open\_files\_per\_user | int | _(half)_ | The same limit for all sessions of one user together. 0 is half of what the server process may open (`LimitNOFILE`). |
| max\_per\_user            | int      | 256     | Sessions one user may have at once. A mount is one session; a further one fails with "too many mounts for this user". Raise it when many machines share one user. |

`grace_period` should be **>= the client's `rpc.retry_window`** (default
60 s) so that a disconnect which the client is retrying transparently
stays within the grace window and the session is still resolvable when
the client calls `Resume`. A shorter grace period causes the server to
reap the session before the client's retries are exhausted, invalidating
all open fds.

**Cost:** a dropped client's fds and POSIX advisory locks are held in
server memory for the full grace duration. On a server with many short-
lived clients this adds up; reduce `grace_period` if the session
memory pressure outweighs the reconnect benefit.

Example:

```yaml
server:
  session:
    grace_period: 60s   # match or exceed the client rpc.retry_window
```

### Write caching (delegation)

The `server.delegation` block controls the server side of client write caching
(clients with `wal.enabled`; see [Delegation & Recall](../design/delegation-recall.md)).

| Option  | Type   | Default | Description |
|---------|--------|---------|-------------|
| policy  | string | off     | `off`: no write delegations; the watermark DB is not opened and the `Apply`/`Recall` RPCs are refused, so WAL-enabled clients write through. `exclusive`: grant only to a **sole** writer — refused while another mount is attached to the volume; a newcomer recalls the holder. `subtree`: experimental multi-writer mode — per-subtree grants with recall on contention. |
| reclaim_wait | duration | 30s | After a write-caching client loses its session (cut off, crashed, or the server restarted), how long another client that wants its region waits for it to come back. If it returns, it reclaims its delegation and is recalled normally (its pending writes land first); if not, its delegation is fenced and its un-flushed writes are rejected — loudly, on the client — when it eventually replays them. |
| dormant_ttl | duration | 168h | How long a delegation that nobody reclaims and nobody contends for is kept before it is fenced. |

`exclusive` detects other mounts by their cache-invalidation (Subscribe)
stream, which every mount opens unless its cache or `cache.subscribe_enabled`
is off. A mount without one is not seen by the grant check, but it is still
protected: its first contending operation recalls the holder.

A contender's operation blocks while it waits, so keep `reclaim_wait` well
below the clients' `rpc.retry_window` (default 60s), or that operation fails
`EIO` instead of proceeding.

Write caching is experimental; leave `policy: off` unless you are testing it.
With `exclusive` or `subtree`, keep the server state directory (`watermark.db`)
on persistent storage: it also holds the grant table, so a restarted server
still knows which client holds un-flushed writes for which region.

```yaml
server:
  delegation:
    policy: exclusive
```

### Identity

The `server.identity` block tunes the identity-enforcement machinery shared
by all volumes. It currently holds one **experimental, default-off** knob:
volumes whose mapping resolves to a *constant* identity (`squash`, `static`)
can route filesystem ops through a small pool of OS threads whose credentials
were switched once at startup, instead of paying the per-operation credential
switch. One pool exists per distinct identity (uid/gid/groups/capability
mode), shared across volumes and principals.

| Option              | Type | Default | Description                                                                                                                                                                                                                                                         |
|---------------------|------|---------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| executor\_workers   | int  | 0       | **Experimental.** 0 (default) disables the executor: every op switches credentials in place. A positive value (suggested: 4) enables it with that many threads per constant-identity pool, pinned for the process lifetime. Pending perf-series measurement.   |

Example:

```yaml
server:
  identity:
    executor_workers: 4   # opt in to the experimental pre-credentialed executor
```

Micro-benchmarks suggest the executor's dispatch overhead may exceed the
per-op credential switch it replaces; leave it off unless the perf series
shows per-op switching as a bottleneck for your workload.

### TLS

The `server.tls` block controls how the server presents TLS to connecting
clients. When `cert_file`/`key_file` are unset and `disabled` is `false`, the
server auto-generates a self-signed cert on first startup (the SSH host-key
pattern). Files that you configure are only read, never created: a wrong path is
an error at start and in `gmountie serve --check`. Setting `client_ca_file` enables client-cert verification (mTLS).

| Option            | Type    | Default | Description                                                                |
|-------------------|---------|---------|----------------------------------------------------------------------------|
| cert\_file        | string  | ""      | Server certificate. Empty → auto-generate a self-signed cert on first run. |
| key\_file         | string  | ""      | Server private key. Empty → auto-generate.                                 |
| client\_ca\_file  | string  | ""      | CA bundle to verify client certs. Set → enables mTLS.                      |
| min\_version      | string  | "1.3"   | Minimum TLS version. Validated to one of {"1.2", "1.3"}.                   |
| disabled          | boolean | false   | Dev-only escape: serve plaintext. The listener refuses any non-loopback bind. |

```yaml
server:
  tls:
    cert_file: /etc/gmountie/server.crt
    key_file: /etc/gmountie/server.key
    min_version: "1.3"
```

### gRPC

The `server.grpc` block tunes gRPC server behavior that isn't transport (TLS)
or routing. `limits` caps per-connection resource use to absorb a normal client
and refuse obviously hostile traffic.

| Option                            | Type     | Default  | Description                                                                  |
|-----------------------------------|----------|----------|------------------------------------------------------------------------------|
| reflection                        | boolean  | false    | Enable the gRPC reflection service. Off by default so production doesn't leak the service surface to anonymous callers. |
| limits.max\_recv\_message\_size   | integer  | 16777216 | Largest single gRPC message the server accepts, in bytes (16 MiB).           |
| limits.max\_concurrent\_streams   | integer  | 256      | Max in-flight streams per single connection.                                 |
| limits.max\_connection\_idle      | duration | 5m       | Close idle connections after this duration. 0 disables.                      |
| limits.max\_connection\_age       | duration | 0        | Hard cap on total connection lifetime. 0 = unlimited (the gMountie norm).    |
| limits.max\_pending\_connections | integer  | 256      | Max connections that have not logged in yet. Past it the oldest of them is closed. Each may send at most 2 MiB before its login. 0 disables both. Connections that logged in are never affected. |

```yaml
server:
  grpc:
    reflection: false
    limits:
      max_recv_message_size: 16777216
      max_concurrent_streams: 256
      max_connection_idle: 5m
      max_connection_age: 0
      max_pending_connections: 256
```

### Ops endpoints

The `server.ops` block controls the operational HTTP listener that serves
`/metrics`, `/healthz`, `/readyz`, `/version`, `/debug/pprof`, and
`/ops/acl/reload`. It binds `127.0.0.1:9090` by default so cluster ops reach it
via a sidecar / port-forward. Binding to a **non-loopback** address requires
`ops.auth.type` to be something other than `none` (enforced at startup).



| Option                  | Type   | Default            | Description                                                          |
|-------------------------|--------|--------------------|----------------------------------------------------------------------|
| addr                    | string | "127.0.0.1:9090"   | Address the ops HTTP listener binds.                                 |
| auth.type               | string | "none"             | Ops-listener auth: one of "none", "basic", "mtls".                   |
| auth.users              | array  | []                 | Basic-auth users (same shape as top-level `auth.users`) when `auth.type: basic`. |
| tls.cert\_file          | string | ""                 | Server cert for the ops listener. Empty → plain HTTP.                |
| tls.key\_file           | string | ""                 | Server key for the ops listener.                                     |
| tls.client\_ca\_file    | string | ""                 | CA bundle to verify operator client certs when `auth.type: mtls`.    |

```yaml
server:
  ops:
    addr: 127.0.0.1:9090
    auth:
      type: basic
      users:
        - username: ops
          password_hash: $argon2id$v=19$m=19456,t=2,p=1$...  # output of: gmountie genpass
    tls:
      cert_file: /etc/gmountie/ops.crt
      key_file: /etc/gmountie/ops.key
```

#### Metrics worth alerting on

| Metric | Meaning |
|---|---|
| `gmountie_server_fs_errors_total{volume,op,errno}` | Filesystem errors returned to clients inside a successful RPC. A rising `ENOSPC`, `EIO`, `EROFS` or `EDQUOT` means the volume's storage needs attention; those errnos are also logged (at most once a minute per volume and errno). `ENOENT`/`EEXIST`/`EACCES` are ordinary application outcomes. |
| `gmountie_server_rpc_errors_total{volume,op,code}` | RPCs that failed at the gRPC level. |
| `gmountie_delegation_fences_total{reason}` | Write-caching holders fenced: their un-flushed writes land in the client's quarantine. `handoff`/`unreachable_holder` = another client took the region over; `reclaim_timeout`/`dormant_ttl` = the holder stayed away; `released` = clean unmount (normal). |
| `gmountie_delegation_grants_dormant` | Grants whose holder is gone and has not come back yet (contenders wait `reclaim_wait` for it). |
| `gmountie_delegation_recall_failures_total` | Recalls that failed (the contender was told to retry). |
| `gmountie_wal_applies_fenced_total{volume}` | A client replayed writes under a fenced grant (it quarantines them). |

### Plain metrics listener

`server.plain_metrics_addr` starts an **additional** HTTP listener that serves
only `/metrics` — the same Prometheus registry the ops listener exposes — with
**no authentication and no TLS**. This is the node-exporter convention:
Prometheus-style scrapers generally can't present client certificates or
basic-auth credentials, while metrics are read-only telemetry. Empty (the
default) disables the listener entirely.

Everything privileged on the ops surface (`/debug/pprof`, `/ops/acl/reload`,
health endpoints) stays on the authenticated ops listener — the plain listener
serves nothing else, by design. Expose it only on cluster-internal networks.

```yaml
server:
  plain_metrics_addr: ":9091"   # e.g. scraped by an in-cluster Prometheus
```

The Helm chart wires this up via its `metrics.enabled` value, which also adds
the container/Service port and (optionally, `metrics.serviceMonitor.enabled`)
a Prometheus-Operator ServiceMonitor.

## Logging

The `log` block controls log output.

| Option | Type   | Description                                                                       |
|--------|--------|-----------------------------------------------------------------------------------|
| format | string | Encoder: `console` or `json`. Empty → `console` on a TTY, `json` otherwise.        |
| level  | string | Minimum level: `debug`, `info`, `warn`, or `error`. Empty → `info`.               |

```yaml
log:
  format: json
  level: info
```

## Authentication Options

The `auth` section configures user authentication:

| Option            | Type     | Required | Default | Description                                                              |
|-------------------|----------|----------|---------|--------------------------------------------------------------------------|
| type              | string   | yes      | —       | Authentication type: `basic` or `mtls`.                                  |
| users             | array    | yes      | —       | List of users (credentials + per-user volume allowlist).                |
| default\_allow    | boolean  | no       | false   | What someone without a `volumes` list may use. `false` = nothing. `true` = every volume, including anyone with a valid client certificate who is not listed in `users`. |
| revoked\_serials  | array    | no       | []      | Cert-serial blocklist (mTLS). Any hex format; normalized at load. Read at startup and on reload. |

Authentication is required. `basic` needs at least one user.

The server checks the whole file at startup and on reload and refuses to load it when something is wrong: unknown settings, a volume name in `volumes` that does not exist, a malformed hash, duplicate names. The message gives the line and, for a typo, the closest setting.

Each entry in `users` supports:

| Field            | Type     | Description                                                                                       |
|------------------|----------|---------------------------------------------------------------------------------------------------|
| username         | string   | Principal name. For `basic` this is the login; for `mtls` it must match the cert CN (or first DNS SAN). |
| password\_hash   | string   | argon2id PHC string. Required for `basic`; must be empty/omitted for `mtls`.                      |
| volumes          | array    | The volumes this user may access, by name; `["*"]` means all of them and `[]` none. Required unless `default_allow: true`. |

### Basic Authentication

Enables username/password authentication. The `password_hash` field must be an argon2id PHC string — the server rejects any value that doesn't start with `$argon2id$` and points you at `gmountie genpass`. Generate a hash with:

```bash
gmountie genpass
# Password: (enter password, no echo)
# $argon2id$v=19$... (copy this into password_hash)
```

```yaml
auth:
  type: basic
  users:
    - username: admin
      password_hash: $argon2id$v=19$m=19456,t=2,p=1$...  # output of: gmountie genpass
      volumes: ["*"]   # all volumes; or name them: [shared]
    - username: user1
      password_hash: $argon2id$v=19$m=19456,t=2,p=1$...  # output of: gmountie genpass
      volumes: [shared]   # user1 may only access the "shared" volume
```

### mTLS Authentication

With `auth.type: mtls`, the **verified client certificate** is the identity —
the server extracts the principal from the cert's CN (or first DNS SAN when CN
is empty). Enabling mTLS requires `server.tls.client_ca_file` to be set so the
server can verify presented client certs. mTLS users carry only `username` (to
match the cert) and an optional `volumes` allowlist; `password_hash` must be
empty.

```yaml
auth:
  type: mtls
  default_allow: false
  revoked_serials:
    - ab:cd:ef
  users:
    - username: alice            # must match the client cert CN / first DNS SAN
      volumes: [shared, media]
    - username: backup
      volumes: [backup]
```

### Volume-scoped client certs

A client certificate may carry URI SANs of the form
`gmountie://vol/<volume-name>` to declare that it is **scoped** to specific
volumes. The server enforces this scope before the per-user ACL, so a
scope-denied caller cannot distinguish "volume does not exist" from "cert not
scoped to this volume".

The URI SAN format:

| SAN value             | Meaning                                   |
|-----------------------|-------------------------------------------|
| `gmountie://vol/data` | Cert is restricted to volume `data`       |
| `gmountie://vol/logs` | Cert is restricted to volume `logs`       |
| `gmountie://vol/*`    | Explicitly unrestricted (all volumes)     |

A cert may carry multiple `gmountie://vol/…` SANs; access is granted to any
volume in the set. A cert with **no** such SANs is unrestricted — behaviour is
identical to today and existing certs continue to work without change.

There is no server config knob for volume scoping; it is driven entirely by
the SANs embedded in the client cert by the CA. Scope can only **narrow**
the ACL — a scoped cert still has to pass the per-user volume allowlist
(`auth.users[].volumes`) before access is granted.

```yaml
# No server-side config needed — the cert carries the scope.
# On the CA side, mint certs with URI SANs like:
#   gmountie://vol/data
#   gmountie://vol/*   (unrestricted)
```

## Volume Configuration

The `volumes` section defines shared directories. Each volume has a name, a path on the server, and (optionally) an identity-`mapping` block.

| Option    | Type    | Required | Description                                                          |
|-----------|---------|----------|----------------------------------------------------------------------|
| `name`    | string  | yes      | Unique volume identifier (clients reference this).                   |
| `path`    | string  | yes      | Absolute path on the server to the shared directory.                 |
| `mapping` | object  | no       | How the authenticated principal maps to a server-side identity. Defaults to `squash`. See below. |

Example with multiple volumes:

```yaml
volumes:
  - name: documents
    path: /srv/documents
  - name: media
    path: /srv/media
  - name: backup
    path: /srv/backup
```

The server validates every `path` at startup: if a volume's `path` does not exist or is not a directory, `gmountie serve` fails immediately with an error naming the offending volume, instead of surfacing a cryptic failure at the first file access.

### Identity mapping

Each volume picks **one** of four modes for `mapping.mode`. The mode decides which uid/gid the server uses when handling RPCs for that volume — i.e. the server-side identity that file-permission checks run against. See **[Concepts → Identity & ownership](../concepts/identity.mdx)** for the model.

| `mode`        | Extra fields                          | Behaviour                                                                                       |
|---------------|---------------------------------------|-------------------------------------------------------------------------------------------------|
| `squash`      | `uid`, `gid`                          | Every authenticated principal becomes one fixed `(uid, gid)`. Default if `mapping` is omitted.   |
| `static`      | `users{}`, `groups{}`                 | Lookup table: `username → {uid, gid, groups[]}` and `groupname → gid`.                          |
| `system`      | _(none)_                              | Resolve the principal against the server's NSS (`/etc/passwd`, `/etc/group`, LDAP/SSSD…).        |
| `passthrough` | `root_squash`, `anon_uid`             | Use the uid/gid the client claims. `root_squash` (default `true`) remaps uid 0 and gid 0 to `anon_uid`. |

#### Examples

```yaml title="squash — one identity for everyone"
volumes:
  - name: shared
    path: /srv/shared
    mapping:
      mode: squash
      uid: 1000
      gid: 1000
```

```yaml title="static — declared table of users"
volumes:
  - name: shared
    path: /srv/shared
    mapping:
      mode: static
      users:
        alice:
          uid: 1001
          gid: 1001
          groups: [editors]
        bob:
          uid: 1002
          gid: 1002
          groups: [editors, ops]
      groups:
        editors: 2000
        ops:     2001
```

```yaml title="system — resolve against the server's user database"
volumes:
  - name: home
    path: /home
    mapping:
      mode: system
```

```yaml title="passthrough — trust the client's uid/gid"
volumes:
  - name: backup
    path: /srv/backup
    mapping:
      mode: passthrough
      root_squash: true
      anon_uid: 65534
```

If you don't include `mapping`, the volume gets `mode: squash` with `uid: 65534` / `gid: 65534` (nobody); a `squash` block without `uid`/`gid` defaults to nobody too. Mapping clients to root (`uid`/`gid` 0, in `squash` or for any `static` user) is refused at startup unless the mapping sets `allow_root: true` — on a server running as root that gives every mapped client full root power over the volume (bypassing permissions, chown, setuid binaries).

#### Admin capabilities (`dac_read_search`, `dac_override`)

A principal can be granted one of two POSIX capabilities so service accounts can list/read or modify everything on a volume regardless of file ownership. Enforcement is kernel-native via per-thread `capset`. Both require the **server to run as root**.

| Capability         | Effect                                                                                          |
|--------------------|-------------------------------------------------------------------------------------------------|
| `dac_read_search`  | Read and traverse any path on the volume regardless of mode bits. **Cannot write**.             |
| `dac_override`     | Read, traverse, **and modify** any path. New entries created during the op are `fchown`ed to the principal so admin writes don't silently leave root-owned files. |

In `static` mode you grant caps per user:

```yaml title="static — per-user admin caps"
volumes:
  - name: shared
    path: /srv/shared
    mapping:
      mode: static
      users:
        alice:
          uid: 1001
          gid: 1001
        backup:
          uid: 1500
          gid: 1500
          caps: [dac_read_search]   # backup can read everything, can't modify
        ops-admin:
          uid: 1501
          gid: 1501
          caps: [dac_override]      # break-glass write access
```

In `system` mode you grant caps to **server-side group memberships**, so adding a user to a real OS group (e.g. `wheel`, `backup`) is enough:

```yaml title="system — admin caps via server group membership"
volumes:
  - name: team
    path: /srv/team
    mapping:
      mode: system
      admin_groups:
        dac_override:    [wheel]
        dac_read_search: [backup]
```

`squash` and `passthrough` ignore caps. See **[Concepts → Identity & ownership](../concepts/identity.mdx#admin-capabilities)** for the threat model.

## Example Configuration

Here's an example configuration file that enables basic authentication and
exposes two volumes:

```yaml
server:
  address: 0.0.0.0
  port: 9449
  metrics: true
auth:
  type: basic
  users:
    - username: admin
      password_hash: $argon2id$v=19$m=19456,t=2,p=1$...  # output of: gmountie genpass
      volumes: ["*"]   # all volumes; or name them: [shared]
volumes:
  - name: shared
    path: /srv/shared
  - name: private
    path: /srv/private
```

On **first run** (`gmountie serve` with no `-c`), gMountie auto-generates this config at `~/.config/gmountie/server.yaml` with a randomly generated admin password (printed once to the console) and a `shared` volume at `$XDG_DATA_HOME/gmountie/shared`.

## See also

- [Server CLI](./cli.md) — `gmountie serve` invocation.
- [Wire protocol](../concepts/wire-protocol.mdx) — what the server speaks on the wire.
- [Sessions & reconnect](../concepts/sessions-and-reconnect.mdx) — how keepalive, retries, and the session grace period cooperate.
- [Client config — RPC Options](../client/config.md#rpc-options) — `rpc.retry_window` and the per-attempt timeouts.
