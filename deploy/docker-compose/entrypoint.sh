#!/bin/sh
set -eu

ROLE="${HOURWING_ROLE:-all}"
CONFIG_FILE="${HOURWING_CONFIG:-/etc/hourwing/cluster.json}"
LISTEN_ADDR="${HOURWING_LISTEN:-0.0.0.0:9201}"
THREADS="${HOURWING_THREADS:-2}"
ALLOW_ANONYMOUS="${HOURWING_ALLOW_ANONYMOUS:-}"
SELF_MON="${HOURWING_SELF_MONITORING:-}"
SELF_MON_INTERVAL="${HOURWING_SELF_MONITORING_INTERVAL:-}"

if [ "$ROLE" = "gateway" ]; then
    # Peer TLS identity created by `hourwing cert` (ca.pem, cert.pem, key.pem).
    TLS_DIR="${HOURWING_PEER_TLS_DIR:-/etc/hourwing/tls/gateway}"
    set -- \
        --role gateway \
        --tablet-config "$CONFIG_FILE" \
        --peer-tls-dir "$TLS_DIR" \
        --listen "$LISTEN_ADDR" \
        --threads "$THREADS"
else
    DATA_DIR="${HOURWING_DATA_DIR:-/var/lib/hourwing}"
    NODE_ID="${HOURWING_NODE_ID:?HOURWING_NODE_ID must match a storage node in cluster.json}"
    TLS_DIR="${HOURWING_PEER_TLS_DIR:-/etc/hourwing/tls/node-$NODE_ID}"
    RETENTION="${HOURWING_RETENTION_PERIOD:-}"

    mkdir -p "$DATA_DIR"

    set -- \
        --role "$ROLE" \
        --tablet-cluster-dir "$DATA_DIR" \
        --tablet-config "$CONFIG_FILE" \
        --peer-tls-dir "$TLS_DIR" \
        --tablet-node "$NODE_ID" \
        --listen "$LISTEN_ADDR" \
        --threads "$THREADS"

    if [ -n "$RETENTION" ]; then
        set -- "$@" --retention-period "$RETENTION"
    fi
    if [ -n "${HOURWING_PEER_LISTEN:-}" ]; then
        set -- "$@" --peer-listen "$HOURWING_PEER_LISTEN"
    fi

    # Automatically pass --tablet-bootstrap only on an uninitialized data directory.
    if [ ! -f "$DATA_DIR/tablet-enrolled" ]; then
        set -- "$@" --tablet-bootstrap
    fi
fi

if [ -n "${HOURWING_MEMORY_PERCENT:-}" ]; then
    set -- "$@" --memory-percent "$HOURWING_MEMORY_PERCENT"
fi
if [ -n "${HOURWING_MEMORY_BUDGET_MIB:-}" ]; then
    set -- "$@" --memory-budget-mib "$HOURWING_MEMORY_BUDGET_MIB"
fi
if [ -n "${HOURWING_LABEL_CACHE_MIB:-}" ]; then
    set -- "$@" --label-cache-mib "$HOURWING_LABEL_CACHE_MIB"
fi

if [ "$SELF_MON" = "true" ] || [ "$SELF_MON" = "1" ]; then
    set -- "$@" --self-monitoring
fi
if [ "$ALLOW_ANONYMOUS" = "true" ] || [ "$ALLOW_ANONYMOUS" = "1" ]; then
    set -- "$@" --allow-anonymous
fi
if [ -n "$SELF_MON_INTERVAL" ]; then
    set -- "$@" --self-monitoring-interval "$SELF_MON_INTERVAL"
fi

exec hourwing "$@"
