#!/bin/sh
set -eu

ROLE="${HOURWING_ROLE:-all}"
CONFIG_FILE="${HOURWING_CONFIG:-/etc/hourwing/cluster.json}"
KEY_FILE="${HOURWING_PEER_KEY_FILE:-/etc/hourwing/peer.key}"
LISTEN_ADDR="${HOURWING_LISTEN:-0.0.0.0:9201}"
THREADS="${HOURWING_THREADS:-2}"
SELF_MON="${HOURWING_SELF_MONITORING:-}"
SELF_MON_INTERVAL="${HOURWING_SELF_MONITORING_INTERVAL:-}"

if [ "$ROLE" = "gateway" ]; then
    set -- \
        --role gateway \
        --tablet-config "$CONFIG_FILE" \
        --tablet-peer-key-file "$KEY_FILE" \
        --listen "$LISTEN_ADDR" \
        --threads "$THREADS"
else
    DATA_DIR="${HOURWING_DATA_DIR:-/var/lib/hourwing}"
    NODE_ID="${HOURWING_NODE_ID:?HOURWING_NODE_ID must be set (1, 2, or 3)}"
    RETENTION="${HOURWING_RETENTION_PERIOD:-}"

    mkdir -p "$DATA_DIR"

    set -- \
        --role "$ROLE" \
        --tablet-cluster-dir "$DATA_DIR" \
        --tablet-config "$CONFIG_FILE" \
        --tablet-peer-key-file "$KEY_FILE" \
        --tablet-node "$NODE_ID" \
        --listen "$LISTEN_ADDR" \
        --threads "$THREADS"

    if [ -n "$RETENTION" ]; then
        set -- "$@" --retention-period "$RETENTION"
    fi

    # Automatically pass --tablet-bootstrap only on an uninitialized data directory.
    if [ ! -f "$DATA_DIR/tablet-enrolled" ]; then
        set -- "$@" --tablet-bootstrap
    fi
fi

if [ "$SELF_MON" = "true" ] || [ "$SELF_MON" = "1" ]; then
    set -- "$@" --self-monitoring
fi
if [ -n "$SELF_MON_INTERVAL" ]; then
    set -- "$@" --self-monitoring-interval "$SELF_MON_INTERVAL"
fi

exec hourwing "$@"
