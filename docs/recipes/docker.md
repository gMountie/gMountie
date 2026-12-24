---
title: Run the server in Docker or Compose
sidebar_label: Docker & Compose
description: Run gMountie's published OCI image with a single `docker run` or a `docker compose` stack.
---

# Run the server in Docker or Compose

**End state:** `gmountie serve` running in a container, listening on `9449`, with the shared files and the server's certificate on the host.

The image is **`ghcr.io/gmountie/gmountie-server`** for amd64 and arm64. It runs as **uid 1000**, not root. `latest` is the newest stable release.

## `docker run`

Make a password hash. The command asks for the password:

```bash
docker run --rm -it ghcr.io/gmountie/gmountie-server genpass
```

Put it into a config file, in a folder of its own:

```yaml title="config/server.yaml"
server:
  address: 0.0.0.0
  port: 9449
auth:
  type: basic
  users:
    - username: admin
      password_hash: $argon2id$v=19$m=19456,t=2,p=1$...   # from genpass
      volumes: ["*"]   # all volumes; or name them: [shared]
volumes:
  - name: shared
    path: /data
```

Start the server with the folder you want to share:

```bash
docker run -d --name gmountie --restart unless-stopped \
  -p 9449:9449 \
  -v "$(pwd)/config:/config:ro" \
  -v /srv/shared:/data \
  -v gmountie-state:/state \
  ghcr.io/gmountie/gmountie-server
```

- **The user must match the folder's owner.** The server reads and writes as uid 1000. If `/srv/shared` belongs to somebody else, add `--user "$(stat -c %u:%g /srv/shared)"`, and use a folder instead of the named volume for `/state`, owned by that same user. If it belongs to root, give it to uid 1000 (`sudo chown 1000:1000 /srv/shared`). The server logs a warning at start when it may not write to a folder.
- **Mount the config folder, not the single file.** Editors and `gmountie user` replace the file, and a container with only the file mounted keeps the old one.
- **One volume per file system.** Another disk or bind mount *inside* `/data` shows up as a folder that nobody can open. Mount it next to `/data` and [share it as a volume of its own](../limitations.md#files-and-programs).
- **Keep `/state`.** It holds the TLS certificate that clients remember. With a new certificate they refuse to connect.

Then mount it from a client: `mkdir -p ~/shared && gmountie mount admin@<host>:9449/shared ~/shared`.

## Docker Compose

Take the folder [`deployments/compose/`](https://github.com/gMountie/gMountie/tree/master/deployments/compose) of the repository. It has the compose file, `config/server.yaml` and an example `.env`. The compose file, without its comments:

```yaml title="docker-compose.yaml"
name: gmountie

services:
  server:
    image: ghcr.io/gmountie/gmountie-server:${GMOUNTIE_IMAGE_TAG:-latest}
    user: "${GMOUNTIE_UID:-1000}:${GMOUNTIE_GID:-1000}"
    cap_drop: [ALL]
    security_opt: ["no-new-privileges:true"]
    read_only: true
    tmpfs: [/tmp]
    restart: unless-stopped
    volumes:
      - ${DATA_DIR:-data-volume}:/data
      - ${STATE_DIR:-state-volume}:/state      # TLS certificate and session state
      - ./config:/config:ro      # the folder, so that edits are seen
    ports:
      - "${GRPC_BIND:-127.0.0.1}:${GRPC_PORT:-9449}:9449"

volumes:
  data-volume:
  state-volume:
```

```yaml title="config/server.yaml"
server:
  address: 0.0.0.0
  port: 9449
auth:
  type: basic
  users:
    - username: admin
      password_hash: '$argon2id$...'   # of the password "demo": replace it
      volumes: ["*"]
volumes:
  - name: shared
    path: /data
```

```bash
docker compose up -d
docker compose ps            # "healthy" after a few seconds
mkdir -p ~/shared && gmountie mount admin@localhost:9449/shared ~/shared
```

As shipped, the login is `admin` / `demo`, and the port accepts connections from this machine only. To open it to other hosts:

1. Run `docker compose run --rm server genpass` and put the hash into `config/server.yaml`.
2. Set `GRPC_BIND=0.0.0.0` in a `.env` file next to the compose file.
3. `docker compose up -d --force-recreate`

To share a folder of the host, name it in `.env` together with its owner. `/state` then needs a folder of that owner too, because the Docker volume belongs to uid 1000:

```bash
mkdir state                      # as the owner of /srv/shared
cat >> .env <<END
DATA_DIR=/srv/shared
STATE_DIR=./state
GMOUNTIE_UID=$(stat -c %u /srv/shared)
GMOUNTIE_GID=$(stat -c %g /srv/shared)
END
docker compose up -d
```

`docker compose down` keeps both volumes; `docker compose down --volumes` deletes them, **with the files in them**.

## Change users

Run `gmountie user` in a container of its own that may write to the config folder, then tell the server to reload:

```bash
docker run --rm -it --user "$(id -u):$(id -g)" -v "$(pwd)/config:/config" \
  ghcr.io/gmountie/gmountie-server user add alice --volumes shared -c /config/server.yaml
docker exec gmountie gmountie reload -c /config/server.yaml
```

`user passwd`, `user remove` and `user list` work the same way, and so does editing the file by hand. With Compose the second command is `docker compose exec server gmountie reload -c /config/server.yaml`. A reload applies users, passwords and access rules; after other changes, restart the container.

## Health and metrics

The image has a health check, so `docker ps` shows `(healthy)`. The health and metrics port listens inside the container only, and publishing it does nothing:

```bash
docker exec gmountie wget -qO- http://127.0.0.1:9090/readyz
```

To let Prometheus scrape it, set [`server.plain_metrics_addr`](../server/config.md#plain-metrics-listener) and publish that port on a private network.

## Good to know

- **Server only.** Mounting needs the host's FUSE, so run the client on the host. Other containers can then [use the mount](./mount-in-containers.md).
- **Per-user identities** (`static`, `system` or `passthrough` [mapping](../concepts/identity.mdx)) need a server that runs as root: `--user 0 --cap-drop ALL --cap-add SETUID --cap-add SETGID --cap-add CHOWN --cap-add DAC_OVERRIDE`. The image's default user can't do that; every file belongs to the container's user.
- **A certificate that browsers and clients trust** needs a [reverse proxy](./caddy-reverse-proxy.md), or your own `server.tls.cert_file`.

## Kubernetes

There is a [Helm chart](https://github.com/gMountie/gMountie/tree/master/deployments/charts/gmountie-server):

```bash
helm install gmountie oci://ghcr.io/gmountie/charts/gmountie-server --values your-values.yaml
```

## See also

- [systemd unit](./systemd.md) to run on the host without a container
- [Upgrade, back up, uninstall](./upgrade-and-backup.md)
- [Server configuration](../server/config.md)
