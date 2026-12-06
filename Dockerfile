# Pinned to a digest for reproducible builds. alpine:3.25 multi-arch index
# (linux/amd64 + linux/arm64). Dependabot's docker ecosystem bumps it.
FROM alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc AS server

ARG TARGETPLATFORM

# Run unprivileged. uid 1000 matches the Helm chart's securityContext.runAsUser
# and the compose `user:` mapping, so the same data dir ownership works
# everywhere. goreleaser supplies the prebuilt static binary, so there is no
# build stage to add.
#
# The server is a static Go binary: at runtime it needs only busybox (getent/id
# for identity mapping, wget for the HEALTHCHECK), musl and the CA bundle.
# Each release picks up the base's latest security fixes (apk upgrade), then
# drops what the server never uses — the package manager and the libraries
# only it and busybox's HTTPS client (ssl_client) link: OpenSSL and zlib were
# nearly all of the image's scanner findings. apk-tools removes itself last;
# the CA bundle is added explicitly so it isn't dropped as apk's orphan.
RUN adduser -D -u 1000 gmountie \
 && apk upgrade --no-cache \
 && apk add --no-cache ca-certificates-bundle \
 && apk del --no-cache --purge ssl_client \
 && apk del --no-cache --purge apk-tools libapk libssl3 libcrypto3 zlib \
 && rm -rf /etc/apk /lib/apk /var/cache/apk /usr/share/apk

COPY $TARGETPLATFORM/gmountie /opt/gmountie/gmountie

USER gmountie

# Liveness for `docker run` / compose. Hits the ops HTTP server on its default
# loopback bind. NOTE: 9090 is hardcoded; a deploy that overrides
# server.ops.addr makes this stale (k8s probes read the port from the
# chart's values, so they stay correct).
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -q -O- http://127.0.0.1:9090/healthz || exit 1

ENTRYPOINT ["/opt/gmountie/gmountie", "serve"]
