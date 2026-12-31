#!/bin/sh
# Lints the chart, checks the peer names it renders and that it refuses invalid values. Needs helm.
set -eu

here="$(cd "$(dirname "$0")" && pwd)"
chart="$here/../hourwing"

render() {
    helm template t "$chart" --namespace ns --set peerTLS.existingSecret=tls "$@"
}

helm lint --strict "$chart" --set peerTLS.existingSecret=tls --set auth.allowAnonymous=true
helm lint --strict "$chart" -f "$here/values-kind.yaml"

config="$(render --set auth.existingSecret=tokens --set storage.replicas=5 --set gateway.enabled=true \
    --show-only templates/configmap.yaml)"
for want in \
    '"1": "t-hourwing-storage-0.t-hourwing-peers.ns.svc.cluster.local:9301"' \
    '"3": "t-hourwing-storage-2.t-hourwing-peers.ns.svc.cluster.local:9301"' \
    '"join_peers": {' \
    '"5": "t-hourwing-storage-4.t-hourwing-peers.ns.svc.cluster.local:9301"' \
    '"require_route_key": true'; do
    case "$config" in
    *"$want"*) ;;
    *) echo "the rendered cluster.json lacks $want" >&2; exit 1 ;;
    esac
done

refuses() {
    if render "$@" >/dev/null 2>&1; then
        echo "the chart accepted invalid values: $*" >&2
        exit 1
    fi
}

# Storage nodes and gateways read crl.pem through a symlink into the CRL ConfigMap volume.
for kind in statefulset gateway; do
    pod="$(render --set auth.allowAnonymous=true --set gateway.enabled=true \
        --show-only "templates/$kind.yaml")"
    for want in 'ln -s /etc/hourwing/crl/crl.pem /etc/hourwing/tls/crl.pem' \
        'mountPath: /etc/hourwing/crl' 'name: tls-crl' 'optional: true'; do
        case "$pod" in
        *"$want"*) ;;
        *) echo "the rendered $kind lacks $want" >&2; exit 1 ;;
        esac
    done
done
case "$(render --set auth.allowAnonymous=true --set peerTLS.crlConfigMap=revocations \
    --show-only templates/statefulset.yaml)" in
*'name: revocations'*) ;;
*) echo "the chart ignored peerTLS.crlConfigMap" >&2; exit 1 ;;
esac

# Default gateway httpPort aligns with service.port (9201) for Headless Service rewrite environments.
gw_default="$(render --set auth.allowAnonymous=true --set gateway.enabled=true \
    --show-only templates/gateway.yaml)"
for want in 'value: "0.0.0.0:9201"' 'containerPort: 9201'; do
    case "$gw_default" in
    *"$want"*) ;;
    *) echo "the rendered gateway lacks $want" >&2; exit 1 ;;
    esac
done

# Persistence annotations/labels render when set and cluster.extraConfig supports peer_allowed_cidrs.
sts_pvc="$(render --set auth.allowAnonymous=true \
    --set-string 'storage.persistence.labels.owner=team-a' \
    --set-string 'storage.persistence.annotations.volume\.kubernetes\.io/selected-node=node-1' \
    --show-only templates/statefulset.yaml)"
for want in 'owner: team-a' 'volume.kubernetes.io/selected-node: node-1'; do
    case "$sts_pvc" in
    *"$want"*) ;;
    *) echo "the rendered statefulset lacks PVC metadata $want" >&2; exit 1 ;;
    esac
done
cm_cidr="$(render --set auth.allowAnonymous=true \
    --set 'cluster.extraConfig.peer_allowed_cidrs={21.0.0.0/8}' \
    --show-only templates/configmap.yaml)"
case "$cm_cidr" in
*'"peer_allowed_cidrs": ['*'"21.0.0.0/8"'*) ;;
*) echo "the rendered cluster.json lacks peer_allowed_cidrs" >&2; exit 1 ;;
esac

if helm template t "$chart" --set auth.allowAnonymous=true >/dev/null 2>&1; then
    echo "the chart accepted values without peerTLS.existingSecret" >&2
    exit 1
fi
refuses
refuses --set auth.allowAnonymous=true --set auth.existingSecret=tokens
refuses --set auth.allowAnonymous=true --set storage.replicas=7
refuses --set auth.allowAnonymous=true --set storage.replicas=2
refuses --set auth.allowAnonymous=true --set cluster.genesisNodes=2
refuses --set auth.allowAnonymous=true --set cluster.genesisNodes=4 --set storage.replicas=3
refuses --set auth.allowAnonymous=true --set cluster.tablets=24
refuses --set auth.allowAnonymous=true --set storage.replicas=6 --set cluster.tablets=4
refuses --set auth.allowAnonymous=true --set cluster.extraConfig.tablets=8
# Package the chart and verify the unpacked archive is self-contained without a source tree.
pkg_tmp="$(mktemp -d)"
trap 'rm -rf "$pkg_tmp"' EXIT
helm package "$chart" --destination "$pkg_tmp/pkg" >/dev/null
mkdir -p "$pkg_tmp/unpack"
tar -xzf "$pkg_tmp/pkg"/hourwing-*.tgz -C "$pkg_tmp/unpack"
unpacked="$pkg_tmp/unpack/hourwing"
helm lint --strict "$unpacked" --set peerTLS.existingSecret=tls --set auth.existingSecret=hourwing-tokens >/dev/null
strict_rendered="$(helm template hourwing "$unpacked" --namespace monitoring \
    --set peerTLS.existingSecret=hourwing-peer-tls \
    --set auth.existingSecret=hourwing-tokens \
    --show-only templates/configmap.yaml --show-only templates/statefulset.yaml)"
for want in '"require_route_key": true' '"auth_tokens_file": "/etc/hourwing/auth/tokens.json"' \
    'secretName: hourwing-tokens' 'mountPath: /etc/hourwing/auth'; do
    case "$strict_rendered" in
    *"$want"*) ;;
    *) echo "unpacked chart strict render lacks $want" >&2; exit 1 ;;
    esac
done
if grep -n '](\.\.' "$unpacked/README.md" >&2; then
    echo "packaged chart README.md contains relative links escaping the chart archive" >&2
    exit 1
fi
for want in \
    '"bearer"' \
    '"principal"' \
    '"grants"' \
    '"route": "*"' \
    'kubectl create secret generic hourwing-tokens --namespace monitoring --from-file=tokens.json' \
    '--bearer-token-file' \
    'deploy/helm/create-peer-tls-secret.sh'; do
    case "$(cat "$unpacked/README.md")" in
    *"$want"*) ;;
    *) echo "packaged chart README.md lacks self-contained strict install guidance: $want" >&2; exit 1 ;;
    esac
done

# Render templates/NOTES.txt offline via Helm for strict/non-default and anonymous/default installs.
cp -R "$unpacked" "$pkg_tmp/notes-chart"
{
    printf 'apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: notes-probe\ndata:\n  NOTES.txt: |\n'
    sed 's/^/    /' "$unpacked/templates/NOTES.txt"
} > "$pkg_tmp/notes-chart/templates/notes-render.yaml"
strict_notes="$(helm template hourwing "$pkg_tmp/notes-chart" --namespace monitoring \
    --set peerTLS.existingSecret=hourwing-peer-tls \
    --set auth.existingSecret=hourwing-tokens \
    --show-only templates/notes-render.yaml)"
for want in \
    'kubectl -n monitoring rollout status' \
    'credentials_file: /path/to/route-writer.token' \
    '"route": "*"' \
    'hourwing status --url http://127.0.0.1:9201 --bearer-token-file /path/to/admin.token'; do
    case "$strict_notes" in
    *"$want"*) ;;
    *) echo "strict NOTES.txt lacks $want" >&2; exit 1 ;;
    esac
done
anon_notes="$(helm template hourwing "$pkg_tmp/notes-chart" \
    --set peerTLS.existingSecret=hourwing-peer-tls \
    --set auth.allowAnonymous=true \
    --show-only templates/notes-render.yaml)"
for want in \
    'kubectl -n default rollout status' \
    'hourwing status --url http://127.0.0.1:9201'; do
    case "$anon_notes" in
    *"$want"*) ;;
    *) echo "anonymous NOTES.txt lacks $want" >&2; exit 1 ;;
    esac
done
case "$anon_notes" in
*'--bearer-token-file'*) echo "anonymous NOTES.txt unexpectedly requires --bearer-token-file" >&2; exit 1 ;;
esac

echo "chart checks passed"
