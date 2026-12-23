<div align="center">
  <img src="assets/lockup-mascot-stack.png" alt="gMountie" width="300"/>

  <h3>Your Filesystem's Best Friend</h3>
  <p><i>Mount a folder from a remote server and use it like it's local — over the public internet, no VPN.</i></p>

  [![Release](https://img.shields.io/github/v/release/gMountie/gMountie?include_prereleases&sort=semver&label=release)](https://github.com/gMountie/gMountie/releases)
  [![Go](https://img.shields.io/github/go-mod/go-version/gMountie/gMountie)](go.mod)
  ![Platform](https://img.shields.io/badge/server-Linux-informational)
  ![Client](https://img.shields.io/badge/client-Linux%20%7C%20macOS-informational)
  ![Status](https://img.shields.io/badge/status-alpha-orange)
  [![Docs](https://img.shields.io/badge/docs-gmountie.dev-d9822b)](https://docs.gmountie.dev)
  [![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
</div>

---

**gMountie makes a remote directory behave like a local folder — built for the internet, not the LAN.** A `gmountie serve` process exposes folders as named **volumes**; a `gmountie mount` client mounts one over [FUSE](https://docs.kernel.org/filesystems/fuse/fuse.html) and proxies every filesystem call to the server over [gRPC](https://grpc.io). No VPN, no sync, no copying everything to disk first.

<div align="center">
  <img src="assets/demo.svg" alt="gmountie mount admin@fileserver:9449/photos ~/photos, then ls and du over the mounted volume" width="760"/>
</div>

<details>
<summary><b>Contents</b></summary>

- [Why gMountie](#why-gmountie)
- [How it fits](#how-it-fits)
- [Quick start](#quick-start)
- [How it works](#how-it-works)
- [Features](#features)
- [Documentation](#documentation)
- [Contributing](#contributing)
- [License](#license)

</details>

## <a id="why-gmountie"></a>Why gMountie? 🤔

Accessing files on a server across the internet usually means a VPN plus NFS/SMB (brittle once real latency shows up), or a sync tool that copies everything first. gMountie goes for the NFS *feel* — a real, live mounted filesystem — but designed for the internet from day one:

- **🚫 No VPN.** It's just a TLS gRPC connection. Expose the port or put it behind a reverse proxy, and mount from anywhere.
- **🔌 It survives short outages.** When the connection drops, your address changes or the server restarts, programs wait for up to a minute and then continue, with their files still open.
- **⚡ Reads get cheap after the first one.** The client keeps what it read in memory *and* on disk, and the server tells it about changes other clients make.
- **📦 One small binary.** The same `gmountie` is both the server and the client.

> [!WARNING]
> gMountie is **alpha**. Keep backups of the files you share, and run the same version on client and server: a new version may change both. The server runs on **Linux**, the client on **Linux and macOS**. Traffic is encrypted with TLS and every request needs a login. What it does not do, and does not protect you from: **[Limits & FAQ](docs/limitations.md)**.

**Good for:** reaching your own files on a server from anywhere, without a VPN: media, documents, datasets, project folders.

**Use something else if** you already run a VPN on a fast network (NFS), need your files offline (Syncthing), need Windows, or run a busy database.

## <a id="how-it-fits"></a>How it fits 🧭

<img src="assets/mascot-thinking.png" alt="" width="92" align="right"/>

Where gMountie sits next to the usual ways of mounting remote storage:

| | **gMountie** | NFS | sshfs | rclone mount |
|---|---|---|---|---|
| **Over the internet** | directly, over TLS | in a VPN, or NFS over TLS | directly, over SSH | directly, to cloud storage |
| **Connection drops** | waits, then continues with files open | waits | ends, or `-o reconnect` | retries |
| **Client cache** | memory + disk | memory, disk with `fsc` | memory, short | memory, disk as an option |
| **Locks between clients** | yes | yes | no | no |
| **Maturity** | alpha | decades | long established | mature |

<sub>Full matrix, with Tailscale Drive and S3 mounts, and "when each makes sense" → **[docs: comparison](docs/comparison.md)**.</sub>

## <a id="quick-start"></a>Quick start 🚀

<img src="assets/mascot-pointing.png" alt="" width="92" align="right"/>

> The **server** (Linux only) just exposes folders. The **client** mounts via FUSE: install `fuse3` (`/dev/fuse`) on Linux, or [**macFUSE**](https://macfuse.io) on macOS.

### 1. Install

On the server and on the client:

```bash
curl -fsSL https://get.gmountie.dev | sh
```

The script picks the newest stable release for your system and checks its checksum. You can [read it first](website/static/install.sh).

<details>
<summary>Other ways to install</summary>

- Download an archive from the [releases page](https://github.com/gMountie/gMountie/releases).
- Run the server as a container: `ghcr.io/gmountie/gmountie-server` ([guide](docs/recipes/docker.md)).
- Build it with Go 1.27 or newer:

  ```bash
  git clone https://github.com/gMountie/gMountie && cd gMountie
  go build -o gmountie ./cmd
  ```

</details>

### 2. Start a server

Zero-config: run `gmountie serve` with no arguments. On first start it writes `~/.config/gmountie/server.yaml` (binding `0.0.0.0:9449`), creates a `shared` volume, and prints a **random admin password once** — copy it.

<details>
<summary>Or write your own <code>server.yaml</code></summary>

```yaml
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
    path: /srv/shared        # the folder to expose
    mapping: {mode: squash, uid: 1000, gid: 1000}   # who owns the files; only matters when the server runs as root
```

```bash
gmountie serve -c server.yaml
```

`password_hash` must be a `$argon2id$` PHC string — the server rejects plaintext at startup. Generate one with `gmountie genpass`.

</details>

### 3. Mount it from a client

```bash
mkdir -p ~/mnt/shared
gmountie mount admin@your-server.example:9449/shared ~/mnt/shared
# Password: (the one printed on first server run)

# ...and use it like any other folder:
ls ~/mnt/shared
```

Without a prompt, set `$GMOUNTIE_AUTH_PASSWORD` or a `password_command` in the [client config](docs/client/config.md).

<details>
<summary>List volumes first, mount in the background, or use the flag form</summary>

```bash
# See what the server exposes before mounting:
gmountie ls admin@your-server.example:9449

# Mount in the background (detach once ready):
gmountie mount admin@your-server.example:9449/shared ~/mnt/shared --daemon

# The classic flag form still works:
gmountie mount ~/mnt/shared -s your-server.example:9449 -n shared -u admin
```

</details>

For TLS pinning (TOFU), reverse proxies, and the full `client.yaml` reference, see **[docs.gmountie.dev](https://docs.gmountie.dev)**.

## <a id="how-it-works"></a>How it works 🏗️

```
     your machine                                   remote server
┌─────────────────────┐       gRPC over HTTP/2     ┌─────────────────────┐
│   gmountie mount    │ ◀────────────────────────▶ │   gmountie serve    │
│  FUSE mount point   │  metadata · data · events  │  real folders       │
│  + local cache      │      (TLS, Snappy)         │  exposed as volumes │
└─────────────────────┘                            └─────────────────────┘
```

The client implements a FUSE filesystem and turns each syscall into a gRPC call against the server, which serves it from the volume's real directory. Metadata, file data, and cache-invalidation events travel over separate gRPC services, so they can be tuned independently.

Dig deeper: **[Architecture & Protocol](docs/design/architecture.md)** · **[Caching & Consistency](docs/design/caching-and-consistency.md)** · **[Performance](docs/design/performance.md)**

## <a id="features"></a>Features ✨

<details open>
<summary><b>Fast</b></summary>

- gRPC **streaming** Read/Write with a tunable frame size — no message-size ceiling on large files
- A **persistent client cache** for attributes, directory listings, and file data — in memory *and* on disk, kept coherent by server push
- **Readahead** and **write coalescing** for sequential I/O, **READDIRPLUS** attribute priming and single-RPC `SETATTR` to cut metadata round-trips, plus an optional **writeback** mode and **Snappy** compression for high-latency links

</details>

<details>
<summary><b>Resilient</b></summary>

- **Sessions + idempotent RPCs**: retries and reconnects are safe, and files opened before a short outage stay open
- **Push-based invalidation** (a server `Subscribe` stream) keeps clients coherent — close-to-open consistency across multiple clients

</details>

<details>
<summary><b>Secure &amp; observable</b></summary>

- Native **TLS** with an auto-generated cert + **TOFU** pinning, or **mTLS**; argon2id-hashed credentials; per-user volume ACLs
- **Prometheus** metrics, health/readiness endpoints, and structured logs
- One binary: `gmountie serve`, `gmountie mount`, `gmountie ls`, `gmountie config show`, `gmountie genpass`, and more

</details>

## <a id="documentation"></a>Documentation 📚

Full docs live at **[docs.gmountie.dev](https://docs.gmountie.dev)**. Highlights:

- [Quick Start](docs/quickstart.mdx) · [Limits & FAQ](docs/limitations.md) · [Recipes: systemd, Docker, reverse proxy](docs/recipes/index.md)
- [Compared to NFS / sshfs / rclone](docs/comparison.md)
- [Architecture & Protocol](docs/design/architecture.md) · [Caching & Consistency](docs/design/caching-and-consistency.md) · [Performance](docs/design/performance.md)
- Configuration & CLI — [server](docs/server/config.md) · [client](docs/client/config.md) · [Roadmap](docs/roadmap.md)

## <a id="contributing"></a>Contributing 🤝

Contributions of every kind are welcome — 🐛 bug reports, 💡 feature ideas, 📝 docs, and 🔧 code. See **[CONTRIBUTING.md](CONTRIBUTING.md)** to get set up, and **[SECURITY.md](SECURITY.md)** to report a vulnerability privately.

<details>
<summary>Naming &amp; branding 📛</summary>

The project name is written **`gMountie`** — lowercase `g`, capital `M`. The `g` is for **gRPC**, the wire protocol the client and server speak.

| Form | Use for |
| --- | --- |
| `gMountie` | Prose, docs, marketing, README, CLI help strings |
| `gmountie` | Go module path, binary name, package names, file/repo names, URLs |
| `GMOUNTIE_` | Environment variable prefix |

Please avoid `GMountie`, `Gmountie`, or other variants when contributing.

</details>

## <a id="license"></a>License 📜

gMountie is open source under the [Apache License 2.0](LICENSE).

---

<div align="center">
  <img src="assets/mascot-waving.png" alt="" width="96"/>
  <p><i>Happy mounting! 🎉</i></p>

  <sub>📫 <a href="https://github.com/gMountie/gMountie/issues">Issues</a> · ⭐ <a href="https://github.com/gMountie/gMountie">Star us</a> · 💖 <a href="https://github.com/sponsors/johnbuluba">Sponsor</a></sub>
</div>
