# gmountie-server Helm chart

Deploys the gMountie network-filesystem server (FUSE-over-gRPC): a
Deployment (Recreate — the data PVC is RWO), a ConfigMap for the server
config, a Secret for the auth credentials, a Service, and optionally a
PVC, an Ingress, and Gateway API exposure (GRPCRoute + BackendTLSPolicy).

## Installing

From the OCI registry (appVersion is stamped with the matching release):

```sh
helm install gmountie oci://ghcr.io/gmountie/charts/gmountie-server
```

Published charts are signed keylessly with cosign. To verify one before
installing:

```sh
cosign verify ghcr.io/gmountie/charts/gmountie-server:<version> \
  --certificate-identity-regexp 'https://github.com/gMountie/gMountie/' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

**From a repo checkout, `--set image.tag` is required.** The in-repo
`Chart.yaml` carries `appVersion: dev`, which is never published as an
image tag — without an explicit tag the pod lands in ImagePullBackOff:

```sh
helm install gmountie deployments/charts/gmountie-server \
  --set image.tag=<release>   # e.g. the newest from the releases page
```

## Credentials

The `config.auth` block is rendered into a chart-managed **Secret**
(never the ConfigMap) and concatenated with the rest of the config at
container start. The default values ship a published demo credential
(`demo`/`demo`); the chart **refuses to render** when that hash is still
present and the install is externally exposed (`service.type`
LoadBalancer/NodePort, `ingress.enabled`, `gateway.enabled`, or the
`exposedExternally` opt-in). Generate a real hash with `gmountie genpass`.

To keep credentials out of Helm values entirely, pre-create a Secret
with an `auth.yaml` key containing a top-level `auth:` block and set
`auth.existingSecret` (see `values.yaml` for the exact shape).

## Exposure

Three options (use one):

- **Service type** — `service.type: LoadBalancer` (or `NodePort`) for a
  raw L4 endpoint.
- **Ingress** — `ingress.enabled` for an nginx ingress. It needs a certificate
  (`ingress.tls.secretName`); the default annotations speak TLS to the server
  and lift nginx's 1 MiB upload limit.
- **Gateway API** — `gateway.enabled` attaches the ClusterIP Service to an
  existing Gateway via a **GRPCRoute** plus a **BackendTLSPolicy** that
  re-encrypts to the server's own TLS cert (gMountie refuses cleartext on a
  non-loopback bind). Set `gateway.parentRef` and `gateway.hostnames`, and
  provide the backend cert via `config.server.tls.cert_file/key_file` (mount
  it through `volumes`/`volumeMounts`, or let the chart issue it with
  `gateway.certificate.enabled`).

  Two things are **not** portable Gateway API and are handled separately:
  - gMountie's long-lived server streams (session keepalive, cache Subscribe)
    never complete, so a gateway's default per-request timeout resets them.
    GRPCRoute v1 has no timeout field. On **Envoy Gateway**, enable
    `gateway.envoy.backendTrafficPolicy` (renders a `BackendTrafficPolicy`
    with `requestTimeout: 0s`). Other implementations need their own equivalent.
  - HTTP/2 (h2) ALPN on the gateway **listener** is shared infrastructure for
    every route on it — configure it on the Gateway itself, not from this chart.

## Serving an existing volume with kernel-enforced identity

A common real deployment: an existing PVC shared with other workloads (a
media library), exposed through a Gateway, files created as the library's
owner. No post-renderers or hand-written volumes are needed:

```yaml
identity:
  enforce: true          # root + the per-request identity capability set
config:
  volumes:
    - name: music
      path: /music
      mapping: { mode: squash, uid: 5001, gid: 5001 }
persistence:
  existingClaim: music-prod-pvc   # mounted at the first volume's path
gateway:
  enabled: true
  parentRef: { name: my-gateway, namespace: gateway-system, sectionName: https }
  hostnames: [gmountie.example.com]
  envoy: { backendTrafficPolicy: { enabled: true } }
  certificate:
    enabled: true        # mounted and wired as the server's keypair
    issuerRef: { name: letsencrypt-prod, kind: ClusterIssuer }
```

- `identity.enforce` replaces `securityContext` with a root preset (read-only
  root, no privilege escalation, only SETUID/SETGID/CHOWN + the admin DAC caps).
- The pod gets `fsGroup: 1000` only while the server runs non-root; under
  `identity.enforce` none is set, so the kubelet never chgrps a shared volume.
- A keypair from `gateway.certificate` or `tls.existingSecret` is mounted at
  `/etc/gmountie-tls` and becomes `config.server.tls.cert_file/key_file`;
  behind a re-encrypting Gateway `min_version` defaults to `"1.2"` (Envoy's
  upstream TLS cap). Explicit config values always win.

`./scripts/chart-test.sh` (CI job `chart`) renders the `ci/*-values.yaml`
sets and checks these properties.

## Several volumes on one PVC

```yaml
config:
  volumes:
    - { name: docs, path: /data/docs }
    - { name: photos, path: /data/photos }
persistence:
  mountPath: /data   # the PVC; the volume folders in it are created
```

## Hardening

The pod runs non-root, drops all capabilities, and uses a **read-only root
filesystem** (`securityContext.readOnlyRootFilesystem`); HOME and the XDG base
dirs are redirected to a writable `state` emptyDir so the default self-signed
TLS path still works. The ServiceAccount token is **not** mounted by default
(`serviceAccount.automount: false`) — the server never calls the Kubernetes
API.

The data PVC and the state PVC are annotated `helm.sh/resource-policy: keep`
by default (`persistence.retain` / `statePersistence.retain`), so
`helm uninstall` leaves your files and the server's TLS certificate behind —
delete them by hand (`kubectl delete pvc`) when you really mean to. The state
PVC (`statePersistence.enabled`, on by default) keeps the self-signed
certificate across restarts, so clients that pinned it on first use keep
connecting after an upgrade.

The readiness probe fetches the ops server's `/readyz` over the pod's
loopback (it fails when a volume's directory is gone); with `config.server.ops.auth`
set it falls back to a TCP dial of the gRPC port. Set `readinessProbe` to
override.

On block-backed storage (ext4/xfs on RBD, rook-ceph-block, EBS, …) the
filesystem root carries a `lost+found` directory that would otherwise appear
inside the mounted volume (and clutter clients such as macOS Finder). Set
`persistence.subPath` to serve a subdirectory of the PVC instead — `lost+found`
stays at the unmounted filesystem root, out of view. Leave it empty for
directory-backed provisioners like local-path that have no `lost+found`.

## Ops endpoint (metrics/health)

`server.ops.addr` defaults to loopback: reachable with
`kubectl port-forward deploy/<name> 9090:9090` but not through the
Service (the chart omits the metrics Service/container ports in that
case). To scrape in-cluster, use the non-loopback `ops:` preset in
`values.yaml` — the server requires auth off loopback, and basic auth
off loopback additionally requires ops TLS.

## Identity / AssumeUser

The hardened default `securityContext` (non-root, drop ALL) disables
the identity feature: `system`/`static`/`passthrough` volume mapping
modes need the server to run as root with a small capability set. Use
the commented `securityContext` preset in `values.yaml` when a volume
configures one of those modes.

## Shutdown

`terminationGracePeriodSeconds` defaults to 45s — sized to the server's
own shutdown budget (30s drain + 5s session stop + 5s ops stop). Keep it
at least that large if overridden.
