#!/usr/bin/env bash
# image-test.sh: build the server image from this checkout and start the compose
# stack the docs show, as a new user would. Run from the repo root; needs Go and
# Docker with compose.
set -euo pipefail
tmp=$(mktemp -d)
arch=$(go env GOARCH)
export COMPOSE_PROJECT_NAME=gmountie-image-test GMOUNTIE_IMAGE_TAG=image-test GRPC_PORT=19449
compose() { docker compose -f deployments/compose/docker-compose.yaml "$@"; }
trap 'compose down --volumes >/dev/null 2>&1 || true; rm -rf "$tmp"' EXIT

CGO_ENABLED=0 go build -o "$tmp/linux/$arch/gmountie" ./cmd
docker build -q --build-arg "TARGETPLATFORM=linux/$arch" -f Dockerfile \
  -t "ghcr.io/gmountie/gmountie-server:$GMOUNTIE_IMAGE_TAG" "$tmp"

echo "== genpass, as the docs tell people to run it"
printf 'secret-pw\nsecret-pw\n' | compose run --rm -T server genpass 2>/dev/null | grep -q '\$argon2id\$'

echo "== the stack becomes healthy"
compose up -d --wait --wait-timeout 60 || { compose logs server; exit 1; }

echo "== a client can log in and sees the volume"
export XDG_STATE_HOME=$tmp/x XDG_CONFIG_HOME=$tmp/x XDG_CACHE_HOME=$tmp/x
GMOUNTIE_AUTH_PASSWORD=demo "$tmp/linux/$arch/gmountie" ls "demo@localhost:$GRPC_PORT" | tee "$tmp/ls"
grep -q data "$tmp/ls"
echo "image OK"
