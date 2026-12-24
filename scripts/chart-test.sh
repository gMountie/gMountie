#!/usr/bin/env bash
# chart-test.sh: lint the gmountie-server chart and check what each values set
# in ci/ renders. Run from the repo root; needs helm.
set -euo pipefail
C=deployments/charts/gmountie-server
render() { helm template t "$C" "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
has() { grep -qE -- "$2" <<<"$1" || fail "$3"; }
hasnt() { ! grep -qE -- "$2" <<<"$1" || fail "$3"; }

helm lint "$C"
for f in "$C"/ci/*-values.yaml; do helm lint "$C" -f "$f"; done

out=$(render)
has "$out" 'fsGroup: 1000' "default: a non-root server gets fsGroup 1000"
has "$out" 'runAsNonRoot: true' "default: non-root"
has "$out" 'helm.sh/resource-policy: keep' "default: PVCs are retained"
has "$out" '/readyz' "default: readiness probes /readyz"
hasnt "$out" 'cert_file: ' "default: no TLS keypair wired without a Secret"

out=$(render -f "$C/ci/identity-shared-claim-gateway-values.yaml")
hasnt "$out" 'fsGroup: ' "identity: no fsGroup (it would chgrp a shared volume)"
has "$out" 'runAsUser: 0' "identity: runs as root"
has "$out" '- SETUID' "identity: identity capability set"
has "$out" 'claimName: music-prod-pvc' "existingClaim: the shared PVC is mounted"
hasnt "$out" 'name: gmountie-music-data' "existingClaim: no data PVC created"
has "$out" 'cert_file: /etc/gmountie-tls/tls.crt' "gateway.certificate: keypair wired"
has "$out" 'secretName: gmountie-music-tls' "gateway.certificate: Secret mounted"
has "$out" 'min_version: "1.2"' "backendTLS: TLS 1.2 floor for Envoy re-encrypt"

out=$(render -f "$C/ci/tls-secret-values.yaml")
has "$out" 'secretName: my-gmountie-tls' "tls.existingSecret: Secret mounted"
has "$out" 'key_file: /etc/gmountie-tls/tls.key' "tls.existingSecret: keypair wired"
hasnt "$out" 'min_version: ' "no gateway: TLS floor untouched"

out=$(render -f "$C/ci/identity-shared-claim-gateway-values.yaml" --set config.server.tls.min_version=1.3 --set podSecurityContext.fsGroup=2000)
has "$out" 'min_version: "?1.3' "an explicit min_version wins"
has "$out" 'fsGroup: 2000' "an explicit fsGroup wins"

hasnt "$out" 'mkdir' "no mountPath: nothing is created"
out=$(render)
hasnt "$out" 'storageClassName' "default: the cluster's default StorageClass"
has "$out" 'mountPath: /data$' "default: the PVC sits at the first volume's path"

out=$(render -f "$C/ci/two-volumes-ingress-values.yaml")
has "$out" "mkdir -p '/data/docs' '/data/photos' '/data';" "mountPath: volume folders are created"
[ "$(grep -cE 'mountPath: /data($|/)' <<<"$out")" = 1 ] || fail "mountPath: one PVC mount"
has "$out" 'backend-protocol: GRPCS' "ingress: TLS to the server"
has "$out" 'proxy-body-size: "0"' "ingress: no upload limit"
has "$out" 'secretName: "gmountie-ingress-tls"' "ingress: certificate"
! render -f "$C/ci/two-volumes-ingress-values.yaml" --set ingress.tls.enabled=false >/dev/null 2>&1 || fail "ingress without TLS must not render"

refuses() { ! render "${@:2}" >/dev/null 2>&1 || fail "$1 must not render"; }
refuses "a misspelt value" --set persistance.enabled=false
refuses "two replicas" --set replicaCount=2
refuses "no storage for the volumes" --set persistence.enabled=false
refuses "an unknown volume in an access rule" --set 'config.auth.users[0].username=a' --set 'config.auth.users[0].volumes[0]=nope'
refuses "a user without volumes" --set 'config.auth.users[0].username=a'
has "$(render --set service.type=NodePort --set service.nodePort=30949 --set 'config.auth.users[0].username=a' --set 'config.auth.users[0].volumes[0]=shared')" \
  'nodePort: 30949' "service.nodePort is used"
out=$(render --set service.type=LoadBalancer --set service.loadBalancerIP=192.0.2.7 --set service.loadBalancerClass=example.com/lb \
  --set 'config.auth.users[0].username=a' --set 'config.auth.users[0].volumes[0]=shared')
has "$out" 'loadBalancerIP: "192.0.2.7"' "service.loadBalancerIP is used"
has "$out" 'loadBalancerClass: "example.com/lb"' "service.loadBalancerClass is used"
hasnt "$(render)" 'loadBalancer(IP|Class)' "default: no load balancer settings"

# Artifact Hub stamping (release.yml): the stamped chart must still lint and
# carry the newest CHANGELOG section as structured changes.
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
cp -r "$C" "$tmp/chart"
latest=$(grep -m1 -oE '^## \[v[^]]+\]' CHANGELOG.md | sed -E 's/^## \[(.*)\]/\1/')
scripts/chart-release-metadata.sh "$latest" "$tmp/chart"
helm lint "$tmp/chart" >/dev/null
meta=$(helm show chart "$tmp/chart")
has "$meta" "image: ghcr.io/gmountie/gmountie-server:$latest" "artifacthub: release image annotated"
has "$meta" 'artifacthub.io/changes: \|' "artifacthub: changes from the CHANGELOG section"
has "$meta" '- kind: (added|changed|fixed|removed|deprecated|security)' "artifacthub: structured change kinds"
echo "chart OK"
