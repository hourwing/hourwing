#!/bin/sh
# Creates or updates the peer TLS Secret that the Hourwing chart mounts (peerTLS.existingSecret)
# and the ConfigMap SECRET-crl with the CA's certificate revocation list (peerTLS.crlConfigMap).
#
#   create-peer-tls-secret.sh SECRET [NAMESPACE]
#
# Runs `hourwing cert` to create the cluster CA and the identities of storage nodes 1-6 and the
# gateway in $HOURWING_CA_DIR (default ./hourwing-peer-tls), then stores everything except the CA
# key in SECRET. Keep ca.key offline: it is only needed to issue replacement identities.
# After `hourwing cert --out $HOURWING_CA_DIR --revoke IDENTITY`, run the script again: it issues
# the replacement identity, updates SECRET and publishes the new list, which running pods reread.
# HOURWING names the hourwing command, for example:
#   HOURWING="docker run --rm -u $(id -u) -v $PWD:/w -w /w --entrypoint hourwing ghcr.io/hourwing/hourwing:0.1.0"
set -eu

secret="${1:?usage: create-peer-tls-secret.sh SECRET [NAMESPACE]}"
namespace="${2:-default}"
out="${HOURWING_CA_DIR:-hourwing-peer-tls}"

${HOURWING:-hourwing} cert --out "$out" --nodes 6

set -- --from-file=ca.pem="$out/ca.pem"
for identity in node-1 node-2 node-3 node-4 node-5 node-6 gateway; do
    set -- "$@" \
        --from-file="$identity.cert.pem=$out/$identity/cert.pem" \
        --from-file="$identity.key.pem=$out/$identity/key.pem"
done
kubectl --namespace "$namespace" create secret generic "$secret" "$@" --dry-run=client -o yaml |
    kubectl --namespace "$namespace" apply -f -
if [ -f "$out/crl.pem" ]; then
    kubectl --namespace "$namespace" create configmap "$secret-crl" \
        --from-file=crl.pem="$out/crl.pem" --dry-run=client -o yaml |
        kubectl --namespace "$namespace" apply -f -
fi
echo "secret $secret and configmap $secret-crl are current in namespace $namespace; the CA key is $out/ca.key"
