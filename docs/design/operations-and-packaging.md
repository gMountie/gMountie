# Operations & Packaging

How gMountie is built, packaged, and deployed: the container image, the Helm
chart, the docker-compose example, and the release supply chain. The goal is
that the artifacts we ship are deployable by a careful operator without
surprises.

## Container image

- **Pinned base.** The Alpine base is pinned by its multi-arch (amd64+arm64)
  digest, for reproducible builds. Renovate bumps it.
- **Non-root.** An unprivileged `gmountie` user (uid 1000) runs the binary.
  uid 1000 is deliberately the same across the image, the Helm
  `securityContext.runAsUser`, and the compose `user:` mapping, so data-dir
  ownership lines up everywhere.
- **Healthcheck.** A `wget`-based `HEALTHCHECK` hits the Phase 2 ops HTTP
  server (`/healthz` on the metrics port). Alpine keeps a shell, so this needs
  zero Go code — the reason we pin Alpine rather than distroless (which would
  need a dedicated `gMountie healthcheck` subcommand) or scratch (no in-image
  healthcheck at all).
  - *Known coupling:* the port (`9090`) is hardcoded in the healthcheck. A deploy
    that overrides the ops listener address (`server.ops.addr`, default
    `127.0.0.1:9090`) makes the Docker healthcheck stale; Kubernetes probes are
    unaffected because they read the port from the chart's values. (The legacy
    `server.metrics_addr` key was removed — see the server config reference.)
- **No build stage.** goreleaser supplies the prebuilt static binary
  (`CGO_ENABLED=0`), so the image just copies it in — there is no compile stage.
  OCI labels are set by goreleaser (`dockers_v2.labels`), not the Dockerfile.

## Helm chart (`deployments/charts/gmountie-server`)

- **`podSecurityContext.fsGroup: 1000` is required, not cosmetic.** The chart
  runs as `runAsUser: 1000`, but the ReadWriteOnce PVC is created root-owned, so
  without an `fsGroup` the non-root container cannot write its data directory.
  `fsGroup: 1000` makes the volume group-writable by the runtime user.
- **Conservative default resources.** `requests` cpu `100m` / memory `128Mi`,
  with a memory limit of `512Mi` and **no CPU limit** (CPU limits throttle
  rather than protect). Operators raise these per cluster; cache size drives
  memory.
- Already correct (not changed by Phase 6): liveness `/healthz` + readiness
  `/readyz` probes, a hardened `securityContext` (`runAsNonRoot`, `drop: [ALL]`,
  `allowPrivilegeEscalation: false`), and `image.tag` falling back to
  `Chart.AppVersion`.

## docker-compose example (`deployments/compose`)

- **No init container.** The image creates `/data` and `/state` owned by uid
  1000, and a fresh named volume takes over that ownership, so the server runs
  as `user: "1000:1000"` with every capability dropped from the first start.
- **Safe with the shipped login.** Users can only be set in `config/server.yaml` (there
  is no env override for `auth.users`), and it ships `demo`/`demo`. The port
  therefore binds loopback until `GRPC_BIND` is set in `.env`.
- **Tested in CI.** `scripts/image-test.sh` builds the image and starts this
  stack; `DocsSuite` keeps the copy in the Docker recipe identical, and does the
  same for the systemd units.

## Release & supply chain

Releases are cut by goreleaser from the `Release` workflow (`workflow_dispatch`,
gated on green CI).

- **Versioning.** gMountie stays on 0.x: it keeps no backwards compatibility,
  so on 1.x every break would be a new major. A cycle is a run of alphas toward
  the next stable version, then that version: `v0.36.0-alpha.0`, `alpha.1`, …,
  `v0.36.0`. svu (pinned v1) picks the cycle's version from conventional
  commits when its first alpha is cut (`feat:` or a breaking change → next
  minor, otherwise next patch) and it stays fixed: later alphas only count up,
  and `type=production` releases the cycle's version (`-alpha.N` dropped). A
  production release with no open cycle tags `svu next`.
- **Changelog.** The Release workflow generates the release's section with
  git-cliff (`cliff.toml`) from the conventional-commit subjects since the
  previous release (for a stable release, the previous stable one). It becomes
  the GitHub release notes and the chart's Artifact Hub changes; `CHANGELOG.md`
  only keeps the history up to v0.36.0-alpha.1.
- **Tagging.** The release tag goes on the master commit CI tested, and nothing
  is pushed to master, so its branch rules need no exception for releases. An
  alpha and the stable release it becomes may share a commit
  (`scripts/release-version.sh` handles that).

- **macOS artifacts build next to Linux.** The client is cgo-free on both
  platforms (go-fuse), so goreleaser cross-compiles darwin (amd64, arm64) on the
  Linux runner, in a separate `gMountie-darwin` build id that keeps the server
  image fed from the Linux build only. The darwin archives share the single
  signed `checksums.txt`.
- **Keyless signing (cosign + Sigstore/Fulcio).** Signed via the GitHub Actions
  OIDC identity and recorded in Rekor — no private key to manage. goreleaser
  signs both the container image/manifest list (`docker_signs`, `artifacts:
  all`) and the `checksums.txt` file (`signs` → `sign-blob`).
- **cosign is pinned to v2.5.2 in the workflow.** goreleaser's `signs` block
  uses `sign-blob --output-certificate/--output-signature`, which cosign **v3
  removed**. Do not bump `cosign-installer` without first migrating that block
  to v3's `--bundle` syntax.
- **SBOMs.** Per-archive SPDX SBOMs (goreleaser `sboms`, syft) are uploaded as
  release assets. The `release` block has **no `ids` filter** — an earlier
  `ids: [gMountie]` silently dropped the SBOMs and signatures from the upload.
- **No image SBOM attestation (deliberate).** `cosign attest --type spdx
  --predicate <syft-spdx>` mangles the SPDX predicate: cosign v2.5.2 embeds it
  as a JSON *string* (verifiable only by cosign v2.x), and `--new-bundle-format`
  produced an attestation no cosign version can verify; cosign v3's `attest`
  errors on the same input. Since the image is signed and the archive SBOMs
  ship, the in-registry image SBOM isn't worth the breakage. If it's wanted
  later, use [`actions/attest-sbom`](https://github.com/actions/attest-sbom),
  which embeds the SBOM as a proper predicate — not the `cosign attest` path.
- **Build flags:** `-trimpath` and `-buildvcs=true`.

**Verify a released image:**

```
cosign verify \
  --certificate-identity-regexp 'https://github.com/gMountie/gMountie/.github/workflows/release.yml@.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  ghcr.io/gmountie/gmountie-server:<tag>
```

## Install script (`get.gmountie.dev`)

`curl -fsSL https://get.gmountie.dev | sh` installs the public `gmountie` CLI
from GitHub Releases.

- **Source of truth is `website/static/install.sh`** — the published artifact
  *is* the canonical committed file. It's served at
  `https://docs.gmountie.dev/install.sh` by the docs Pages site; a Cloudflare
  Redirect Rule points `get.gmountie.dev` → that URL (302; `curl -L` follows).
  No Worker/compute in the install path.
- **Version resolution:** explicit `GMOUNTIE_VERSION` wins; else the stable
  channel (`releases/latest` redirect); else the newest prerelease from the
  releases API.
- **Integrity:** the archive name and expected SHA-256 are read from the
  release's `checksums.txt` (never reconstructed from the goreleaser name
  template), and the download is verified before extraction; cosign
  verification of `checksums.txt` runs when cosign is available.
- **Install dir:** `BIN_DIR` override, else `/usr/local/bin` (directly if
  writable, via sudo if available), else `~/.local/bin`.
- **CI:** shellcheck + unit tests + a live smoke install (including the cosign
  verify path) run on changes to the script.

## Platform support

The server is **Linux-only**; the client (`gmountie mount`) builds and runs on
**Linux and macOS** (`darwin/amd64` and `darwin/arm64`). It's a single
`gmountie` binary whose subcommand set is selected at build time:

| OS | Subcommands |
|---|---|
| `linux` | `serve`, `mount`, `version` |
| `darwin` | `mount`, `version` |

- **How `serve` is excluded on darwin.** `cmd/commands/serve.go` carries a
  `//go:build linux` tag. It's the only file in `cmd/` that imports
  `pkg/server`, and it self-registers its subcommand via `init()`, so excluding
  the file drops `serve` from the darwin binary cleanly — no `root.go` change.
  This keeps `pkg/server/io` (whose `bound_fs.go` uses Linux-only
  `setfsuid`/`setfsgid` and whose `confined.go` uses the Linux-only `openat2`
  `RESOLVE_BENEATH` API) out of the darwin build entirely, so no per-file stubs
  are needed. The tag is `linux` rather than `!darwin` because the server has
  always been Linux-only.
- **Runtime requirement.** macOS mounts through go-fuse against
  [macFUSE](https://macfuse.io) (kernel extension). FUSE-T is no longer
  supported (removed in v0.34; see [macOS mount](macos-mount.md#history-fuse-t-removed)).
- **Missing-driver UX.** `wrapMountError` turns a missing-macFUSE mount failure
  into an actionable "install macFUSE" error rather than a cryptic exec failure.
- **Shipping & CI.** No Mac is needed: CI's `build-nocgo` job cross-compiles and
  vets the darwin client on Linux, and the release builds it with goreleaser.
  The container image stays linux-only.

## Out of scope

macOS / Windows **server** builds, a Kubernetes operator, and desktop release
artifacts (the Wails desktop app was extracted to a future separate repo and
ships from there, not from this one). For the macOS
client specifically: no Homebrew tap, no Mac-runner integration test, no code
signing / notarization, and no universal (`lipo`) binary.
