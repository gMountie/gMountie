# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

gMountie is a network filesystem built on FUSE (via `github.com/hanwen/go-fuse/v3`) and gRPC. A server (`gmountie serve`) exposes configured local directories as named "volumes"; a client (`gmountie mount`) mounts a volume locally via FUSE and proxies syscalls to the server over gRPC. It ships as a single `gmountie` binary (server + single-volume CLI client) plus the importable `pkg/...` library — no desktop UI.

The server (`gmountie serve`) is Linux-only; the CLI client (`gmountie mount`/`ls`) also builds and runs on macOS (via macFUSE; cgo-free, cross-compiled from Linux) — see the `//go:build linux || darwin` tags in `cmd/commands/`.

## Commands

The repo uses [Task](https://taskfile.dev) (`go-task`) as the entrypoint for everything via `Taskfile.yaml` at the root.

CLI / server (root Taskfile):
- `task test` — `go test -failfast -v ./...`
- `task test:coverage` — coverage run; filters out `internal/mocks`, `test/`, and `pkg/proto` from `coverage.out`
- `task lint` — runs `golangci-lint` via `go run` (uses `.golangci.yaml`)
- `task build` — `goreleaser build --snapshot --clean`
- `task gen:grpc` — regenerates Go stubs from `api/proto/*.proto` with the digest-pinned protoc the Taskfile installs into `.tools/` (`task setup:protoc`; never a system protoc) and the `protoc-gen-go`/`protoc-gen-go-grpc` versions pinned in go.mod's tool block. The protos are edition 2023 with `utf8_validation = NONE`: names are bytes (#263)
- `task gen:mocks` — wipes `internal/mocks` and regenerates via mockery (config in `.mockery.yml`)

Run a single test: `go test -v -run TestName ./pkg/server/service/...` (Task has no single-test target).

E2E tests live in `test/e2e/` and spin up a real server + FUSE mount in-process (see `test/e2e/utils`). The `fs/` suite includes fio-based benchmarks and requires `fio` installed. `task test:workload` (`GMOUNTIE_WORKLOAD=1`) runs the real-world workload measurements (`test/e2e/workload`: tar/git/rm with write caching off/on, injected RTT; CI-gated on RPC counts via Bencher, see `.github/workflows/workload.yml`). `GMOUNTIE_CHATTER_MEASURE=1` enables the RPC-chatter measurement suite in `test/e2e/fs/copy_chatter_test.go` (cp / npm install / re-walk RPC counts) — use it to check metadata-RPC regressions. Identity-enforcement tests in `pkg/server/io` and `pkg/server/service` only run as root (CI job `test-root`). `test/e2e/torture` is a model-checked random-op torture harness (one/two mounts, server restarts); failures print a seed — replay with `GMOUNTIE_TORTURE_SEED=<seed>`, scale with `GMOUNTIE_TORTURE_OPS=<n>`. The op mix includes fd-holding ops (rename-while-open, punch-hole). `faults_test.go` checks the contract in `docs/design/promises.md`: two clients under random line cuts and server crashes; `GMOUNTIE_TORTURE_STRICT=1` includes the known gaps (or a list of `moved`, `linked`, `size`). `.github/workflows/torture.yml` runs it longer every night.

## Architecture

### Wire protocol
`api/proto/*.proto` (`common`, `file`, `fs`, `session`, `version`, `volume`) defines five gRPC services: `RpcFs` (incl. the `Subscribe`, `Recall`, `Apply` streams), `RpcFile`, `VolumeService`, `SessionService`, `VersionService`. Generated Go lives in `pkg/proto/` — regenerate with `task gen:grpc` after any `.proto` change. A Snappy codec (`pkg/common/grpc/snappy`) is available as an opt-in compressor (`rpc.compression: snappy`, default `none`).

### Server (`pkg/server/`)
Layered as `controller → service → io`:
- `controller/` — gRPC handlers (`fs.go`, `file.go`, `volume.go`, `session.go`, `version.go`, `subscribe.go`, plus the WAL handlers `apply.go`/`recall.go`) implementing the proto services. They resolve the session, apply idempotency, look up a volume by name on each request, and translate FUSE return codes to gRPC status.
- `service/` — `VolumeService` resolves volume name → filesystem, gated by the per-user ACL (`PrincipalCanAccess`) and bound to the caller's identity (`BindIdentity`); `AuthService` handles `basic` / `mtls` auth (session-scoped: the password is verified once per session — in bounded slots — and later RPCs authorize by `session_id`); `SessionManager` owns sessions, fd tables (capped per session), and grace-period reap (a session lives only while a Keepalive stream is attached); `resolver_{squash,static,system}.go` implement the per-volume identity mapping modes.
- `vfs/` — the server's own file system interface (`FileSystem`, `File`; go-fuse's `pathfs`/`nodefs` are gone in v3): the controllers and services call it, `io` implements it.
- `io/` — `ConfinedLoopbackFileSystem` (loopback FS confined via `openat2(RESOLVE_BENEATH)`) plus the identity-bound FS wrappers in `bound_fs.go`, which assume the resolved principal's credentials per OS thread (`setfsuid`/`setfsgid`/`setgroups`) so the kernel enforces permissions; `eventbus.go` fans out mutation events to Subscribe streams.
- `delegation/` + `watermark/` — server side of the experimental write caching (grant table, recall arbitration, per-`wal_epoch` dedup watermark + gen fence in bbolt). See `docs/design/delegation-recall.md`.
- `grpc/` — server bootstrap, auth interceptors, Prometheus metrics, TLS (with leaf live-reload via `pkg/server/tls.Reloader`). `ops/` — the ops HTTP server (`/healthz`, `/readyz`, `/metrics`, `/ops/acl/reload`, loopback by default). `principal/` — authenticated-principal context plumbing.
- Entry point: `server.Start(ctx, cfg, ...AppContextOption)` builds `AppContext`, registers the gRPC controllers (`GetGrpcServices`), and starts serving. Embedders extend it without a fork through the options.

### Client (`pkg/client/`)
One mount model; the FUSE adapter delegates every op to a layered `backend.FileSystemBackend` stack composed in `mount/compose.go` (outermost → innermost):
- `backend/identity` (uid/gid rewrite) → `backend/observer` (metrics) → `backend/wal` (write-ahead log, only when `wal.enabled`) → `backend/cache` (two-tier memory + disk cache with Subscribe push invalidation, trust epochs, version-checked chunks) → `backend/delegation` write-path hook (WAL only) → `backend/transport` (the gRPC leaf: `backend_grpc.go` + `namespace.go`/`file_io.go`/`locks.go`/`handle.go`; per-fd write coalescing in `wal_handle.go`, retries in a windowed `retryOp`).
- `fuse/gofuse` — the go-fuse v3 node adapter (Linux and macOS/macFUSE); `fuse/gofuse/locks.go` restores per-process POSIX lock owners at the raw layer.
- `mount/single.go` — `SingleVolumeMounter`, used by `gmountie mount`; `mount/establish_gofuse.go` mounts (go-fuse on both OSes; `gofuse_platform_*.go` hold the macFUSE tweaks).
- `grpc/` — gRPC client factory (TLS, auth, connection pool, optional snappy), session handshake/reattach; `config/` — client config (`--set` / `GMOUNTIE_<KEY>` overrides are struct-derived in `override.go`); `renew/` — optional client-cert auto-renewal against an external CSR endpoint.

### Config
Server and client configs both go through `pkg/common/config` (Viper + `go-playground/validator`). Default paths come from `adrg/xdg`. Env vars use the `GMOUNTIE_` prefix. `gmountie serve` writes a default config on first run if none is found.

### Mocks
`task gen:mocks` regenerates `internal/mocks/` from `.mockery.yml`. Tests import these as `go.gmountie.dev/gmountie/internal/mocks/...`. Don't hand-edit anything under `internal/mocks/` — it's blown away on every regen. The coverage task explicitly strips this directory from the profile.

## Conventions worth knowing

- The module path is `go.gmountie.dev/gmountie` (a vanity import, not a GitHub URL), so internal imports look like `go.gmountie.dev/gmountie/pkg/...`.
- Logging: use `go.gmountie.dev/gmountie/pkg/utils/log` (`log.Log`, a named zap logger) rather than `slog` or `fmt.Println` directly.
- Errors: wrap with `github.com/pkg/errors` (`errors.Wrap`) — already pervasive in the codebase.
- gRPC requests are volume-scoped: most RPCs carry a `volume` field and the server uses it to look up (and ACL-check + identity-bind) the correct `FileSystem` on every call; fd-carrying and mutating RPCs also carry `session_id` / `request_id`. New RPCs should follow the same pattern.
- `scripts/start-slow-loopback.sh` / `stop-slow-loopback.sh` use `tc netem` to throttle the loopback interface for realistic perf testing — handy when investigating client retry/timeout behavior.
