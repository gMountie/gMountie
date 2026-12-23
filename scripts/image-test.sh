#!/usr/bin/env bash
# image-test.sh: build the server image from this checkout and start the compose
# stack the docs show, as a new user would. Run from the repo root; needs Go and
# Docker with compose.
set -euo pipefail
tmp=$(mktemp -d)
arch=$(go env GOARCH)
export COMPOSE_PROJECT_NAME=gmountie-image-test GMOUNTIE_IMAGE_TAG=image-test GRPC_PORT=19449
compose() { docker compose -f deployments/compose/docker-compose.yaml "$@"; }
trap 'docker rm -f "$COMPOSE_PROJECT_NAME-run" >/dev/null 2>&1 || true; compose down --volumes >/dev/null 2>&1 || true; rm -rf "$tmp"' EXIT

CGO_ENABLED=0 go build -o "$tmp/linux/$arch/gmountie" ./cmd
docker build -q --build-arg "TARGETPLATFORM=linux/$arch" -f Dockerfile \
  -t "ghcr.io/gmountie/gmountie-server:$GMOUNTIE_IMAGE_TAG" "$tmp"

echo "== genpass, as the docs tell people to run it"
printf 'secret-pw\nsecret-pw\n' | compose run --rm -T server genpass 2>/dev/null | grep -q '\$argon2id\$'

echo "== the stack becomes healthy"
compose up -d --wait --wait-timeout 60 || { compose logs server; exit 1; }

echo "== a client can log in and sees the volume"
export XDG_STATE_HOME=$tmp/x XDG_CONFIG_HOME=$tmp/x XDG_CACHE_HOME=$tmp/x
GMOUNTIE_AUTH_PASSWORD=demo "$tmp/linux/$arch/gmountie" ls "admin@localhost:$GRPC_PORT" | tee "$tmp/ls"
grep -q shared "$tmp/ls"

echo "== a user added as the docs show can log in after a reload"
cp -r deployments/compose/config "$tmp/config"
docker run -d --name "$COMPOSE_PROJECT_NAME-run" -p 127.0.0.1:19450:9449 -v "$tmp/config:/config:ro" \
  "ghcr.io/gmountie/gmountie-server:$GMOUNTIE_IMAGE_TAG" >/dev/null
printf 'a-long-password\na-long-password\n' | docker run --rm -i --user "$(id -u):$(id -g)" -v "$tmp/config:/config" \
  "ghcr.io/gmountie/gmountie-server:$GMOUNTIE_IMAGE_TAG" user add alice --volumes shared -c /config/server.yaml
docker exec "$COMPOSE_PROJECT_NAME-run" gmountie reload -c /config/server.yaml
GMOUNTIE_AUTH_PASSWORD=a-long-password "$tmp/linux/$arch/gmountie" ls alice@localhost:19450 | grep -q shared

echo "== a folder of the host, served as its owner"
mkdir "$tmp/shared" "$tmp/state"
compose down --volumes >/dev/null 2>&1
GMOUNTIE_UID=$(id -u) GMOUNTIE_GID=$(id -g) DATA_DIR=$tmp/shared STATE_DIR=$tmp/state \
  compose up -d --wait --wait-timeout 60 || { compose logs server; exit 1; }
[ -n "$(ls -A "$tmp/state")" ] || { echo "nothing in the state folder" >&2; exit 1; }
if compose logs server | grep -i 'may not write'; then exit 1; fi
echo "image OK"
