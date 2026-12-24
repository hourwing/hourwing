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
echo "chart checks passed"
