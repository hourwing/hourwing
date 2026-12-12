# Hourwing Configuration Reference

This document is the authoritative reference for configuring Hourwing in single-binary distributed cluster mode (`--tablet-config`), stateless gateway mode (`--role gateway`), the single-process development cluster (`--tablet-cluster-dir` alone), and Docker containers.

---

## 1. CLI Modes & Flags

Hourwing ships as a single binary (`hourwing`) supporting multiple runtime roles and an operator CLI subcommand.

### Distributed Storage / All-in-One Node

```bash
hourwing \
  --tablet-cluster-dir /var/lib/hourwing \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/node-1 \
  --tablet-node 1 \
  --role all \
  --listen 0.0.0.0:9201 \
  --threads 4 \
  --tablet-bootstrap
```

### Stateless Compute / Query Gateway

Zero local disk, zero Raft voting, zero node ID — scale horizontally behind a load balancer:

```bash
hourwing \
  --role gateway \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/gateway \
  --listen 0.0.0.0:9200 \
  --threads 4
```

### Peer TLS Identities

```bash
hourwing cert --out DIR
```

Creates `DIR/ca.pem` and `DIR/ca.key` (a private ECDSA P-256 CA valid for 10 years) and one directory per identity: `node-1`, `node-2`, `node-3` and `gateway`, each holding `ca.pem`, `cert.pem` and `key.pem` (5-year certificates, keys written `0600`). Node certificates name `node-N.hourwing` and work as server and client; the shared gateway certificate names `gateway.hourwing` and works only as a client. Existing files are never overwritten. Deleting one identity directory and running the command again reissues that identity from the same CA, which is how a single certificate is rotated without restarting the other processes.

All peer RPC (Raft, replication, primary writes, reads, status) uses TLS 1.3 with mandatory client certificates from this CA. A client checks that the server is `node-<target>`, and a server takes the caller's identity from its certificate, so a request cannot name another sender. Gateways may only call client and status methods. At startup a process refuses a certificate that does not chain to its `ca.pem` or does not name exactly its own identity.

### Single-Process Development Cluster

```bash
hourwing --tablet-cluster-dir /tmp/hourwing-dev --listen 127.0.0.1:9201 --threads 4
```

Runs three in-process storage nodes (`--tablet-nodes`, default `3`) and `--tablet-count` tablets (default `8`) under one directory. Use it for local development and PromQL conformance replays; it is not a production topology. The removed single-node engine's `--data-dir` flag is rejected with an explanatory error.

### Operator Inspection CLI

```bash
hourwing status [--url http://127.0.0.1:9201] [--json] [--bearer-token-file /etc/hourwing/admin.token]
```

> **Note**: `hourwing status` connects over plain HTTP to the node's local listener and returns a non-zero exit code if the cluster reports unhealthy or fail-stop poisoned storage.

### Complete CLI Flag Reference

| Flag | Values / Format | Default | Scope | Description |
| --- | --- | --- | --- | --- |
| `--role` | `all` \| `storage` \| `gateway` | `all` | Cluster | `all`: storage + Raft voter + client HTTP; `storage`: dedicated storage + Raft voter; `gateway`: stateless HTTP/PromQL compute gateway (no disk, no `--tablet-node`, no `--retention-period`). |
| `--tablet-cluster-dir` | Path | — | `all`, `storage` | Persistent data directory for WAL, L0/L1 parts, catalogs, manifests, and Raft state. |
| `--tablet-config` | Path (`cluster.json`) | — | Cluster | Path to the JSON cluster manifest shared across all nodes and gateways. |
| `--tablet-node` | `1` \| `2` \| `3` | — | `all`, `storage` | Local storage node ID; must match a key in `cluster.json` `peers`. |
| `--peer-tls-dir` | Path | — | Cluster | This process's identity from `hourwing cert`: `ca.pem`, `cert.pem` and `key.pem` (`node-N` for storage node N, `gateway` for gateways). |
| `--tablet-bootstrap` | Boolean flag | `false` | `all`, `storage` | Required **only on first boot** of an empty `--tablet-cluster-dir` to initialize disk identity and Raft genesis. Omit on restarts. |
| `--retention-period` | Duration (`ms`/`s`/`m`/`h`/`d`/`w`) | From `cluster.json` (none = infinite) | `all`, `storage` | Overrides `retention_period` in `cluster.json`. Safe to change across restarts; expires parts atomically via manifest publication. |
| `--self-monitoring` | Boolean flag | From `cluster.json` (`false`) | Cluster | Enables built-in self-monitoring emission into the isolated `hourwing-internal` RouteKey. |
| `--self-monitoring-interval` | Duration (`>= 500ms`) | `15s` | Cluster | Overrides `self_monitoring_interval` in `cluster.json`. Minimum `500ms`. |
| `--listen` | `IP:PORT` | `127.0.0.1:9201` | All | HTTP listener address for Remote Write, PromQL, status, and `/metrics`. |
| `--allow-anonymous` | Boolean flag | `false` | All | Allows a non-loopback `--listen` while strict authentication is off. Without it, such a process exits at startup with `refusing anonymous HTTP access`. Use only when every client that can reach the listener is trusted, for example behind an authenticating proxy. |
| `--threads` | Positive integer | Available CPU cores (fallback `4`) | All | Tokio multi-thread worker count. |
| `--tablet-nodes` | Positive integer | `3` | Development | In-process node count for the single-process development cluster (only without `--tablet-config`). |
| `--tablet-count` | Power of two | `8` | Development | Tablet count for the single-process development cluster (only without `--tablet-config`). |

---

## 2. Cluster Manifest (`cluster.json`)

Every storage node and stateless gateway loads the same `cluster.json`. Unknown JSON keys are rejected (`deny_unknown_fields`) to catch configuration typos early.

### Full Annotated Example

```json
{
  "cluster": "prod-tsdb",
  "tablets": 32,
  "peers": {
    "1": "10.0.1.11:9301",
    "2": "10.0.1.12:9302",
    "3": "10.0.1.13:9303"
  },
  "retention_period": "30d",
  "self_monitoring": true,
  "self_monitoring_interval": "15s",
  "dead_node_delay": "5m",
  "require_route_key": true,
  "auth_tokens_file": "tokens.json",
  "route_key_shared_k": {
    "prod:high-volume": 32
  },
  "cardinality_quotas": {
    "scopes": {
      "checkout:staging": {
        "max_active_series": 100000,
        "max_new_series_per_hour": 500000,
        "new_series_burst": 20000
      }
    },
    "tenants": {
      "checkout": {
        "max_active_series": 1000000,
        "max_new_series_per_hour": 2000000,
        "new_series_burst": 100000
      }
    }
  }
}
```

### Field Reference & Mutability Rules

Hourwing persists topology identity in `tablet-identity.json` on first boot to prevent accidental cross-cluster disk mixing. Operational policies are stripped before identity checks so operators can tune them cleanly across restarts.

| Field | Required | Type | Mutable on Restart? | Validation & Behavior |
| --- | :---: | --- | :---: | --- |
| `cluster` | Yes | String | **Immutable** | Non-empty cluster name recorded in disk identity and status APIs. |
| `tablets` | Yes | Integer (`u16`) | **Immutable** | Power of two in `2..=4096` (e.g. `16`, `32`, `64`). `32` is recommended for 3-node clusters. |
| `peers` | Yes | Map `{"1".."3": "IP:PORT"}` | **Immutable** | Exactly three distinct private or loopback IPv4/IPv6 socket addresses (`port != 0`) for nodes `1`, `2`, and `3`. |
| `route_key_shared_k` | No | Map `RouteKey -> u16` | **Immutable** | Number of shared macro-segments (`1..=32`) assigned to a newly created user RouteKey. Default is `4`. Set to `32` for high-throughput keys that should stripe across all 32 tablets. |
| `retention_period` | No | Duration string | **Mutable** | Human-readable TTL (`ms`, `s`, `m`, `h`, `d`, `w`; e.g. `"7d"`, `"30d"`, `"15m"`). Omitting disables TTL expiration. Overridden by `--retention-period`. |
| `self_monitoring` | No | Boolean | **Mutable** | Default `false`. When `true`, nodes periodically emit runtime & storage metrics into `hourwing-internal`. Overridden by `--self-monitoring`. |
| `self_monitoring_interval` | No | Duration string | **Mutable** | Default `"15s"`, minimum `"500ms"`. Overridden by `--self-monitoring-interval`. |
| `dead_node_delay` | No | Duration string | **Mutable** | Default `"5m"`. How long a storage node may stay away before the interim replicas that replaced it copy the history it held. A node that returns sooner copies only the writes it missed and takes its tablets back. Read by the control-plane leader. |
| `require_route_key` | No | Boolean | **Mutable** | Default `false` (relaxed mode). When `true`, strict multi-tenant mode requires a valid RouteKey and Bearer token on every tenant API call (`auth_tokens_file` becomes mandatory). |
| `auth_tokens_file` | When strict | Path string | **Mutable** | Path to Bearer token credentials JSON (resolved relative to `cluster.json`'s parent directory). Rejected if `require_route_key` is `false`. |
| `cardinality_quotas` | No | Object (`scopes`, `tenants`) | **Mutable** | Per-RouteKey (`scopes`) and per-namespace (`tenants`) cardinality caps enforced on the storage primary. |

> **Security & Network Note**: Peer RPC is encrypted and mutually authenticated with the TLS identities above. Hourwing still requires private or loopback peer addresses; keep peer ports off untrusted networks and keep `ca.key` offline. Certificates are not part of the disk identity, so a cluster can move to a new CA by issuing new identities and restarting every process.

---

## 3. Multi-Tenant Routing (`RouteKey`) & Strict Authentication

### RouteKey Extraction Precedence

Clients specify their tenant scope using any of three standard mechanisms (evaluated in order):

1. URL path prefix: `/r/<route_key>/api/v1/...` (e.g. `POST /r/checkout:prod/api/v1/write`)
2. HTTP header: `X-Hourwing-Route-Key: <route_key>`
3. Prometheus/Mimir-compatible header: `X-Scope-OrgID: <route_key>`

A user `RouteKey` takes the form `<namespace>` or `<namespace>:<subkey>` (for example, `checkout` or `checkout:staging`). In relaxed mode (`require_route_key: false`), requests without an explicit RouteKey map to the `default` scope.

Relaxed mode accepts reads and writes without credentials, so a process serves it only on loopback listeners. A non-loopback `--listen` such as `0.0.0.0:9201` requires strict mode below or `--allow-anonymous`. Health and readiness probes stay public in both modes.

### Strict Mode (`require_route_key: true`) & `tokens.json`

When `require_route_key` is `true`, every client request must present `Authorization: Bearer <token>` matching an entry in `auth_tokens_file`:

```json
[
  {
    "bearer": "hw_live_admin_replace_with_random_secret",
    "principal": "platform-ops",
    "grants": [
      { "route": "*", "access": "read_write" }
    ]
  },
  {
    "bearer": "hw_live_checkout_writer_secret",
    "principal": "checkout-prom-agent",
    "grants": [
      { "route": "checkout:*", "access": "write" }
    ]
  },
  {
    "bearer": "hw_live_checkout_reader_secret",
    "principal": "checkout-grafana",
    "grants": [
      { "route": "checkout:prod", "access": "read" }
    ]
  }
]
```

- **`route` patterns**:
  - `"*"` — platform administrator grant across all scopes (also authorizes `/api/v1/status/cluster` and `hourwing status --bearer-token-file`).
  - `"<namespace>:*"` — wildcard grant matching `<namespace>` and `<namespace>:<subkey>` strictly on namespace boundaries (`acme:*` never matches `acme_corp`).
  - `"<namespace>"` or `"<namespace>:<subkey>"` — exact RouteKey grant.
- **`access` levels**: `"read"`, `"write"`, or `"read_write"`.
- Unauthorized or out-of-scope requests fail closed with HTTP `401` / `403` before topology lookup, preventing cross-tenant enumeration.

---

## 4. Cardinality Quotas

Each storage primary enforces cardinality limits per exact RouteKey (`scopes`) and per namespace (`tenants`):

- `max_active_series` — maximum concurrent active series (an identity remains active until 2 hours after its latest sample timestamp, rounded up to the next minute).
- `max_new_series_per_hour` — sustained token-bucket refill rate for newly created series.
- `new_series_burst` — maximum burst of newly created series.

**Product Defaults (per scope / tenant per storage node when omitted):**
- `max_active_series`: `2,000,000`
- `max_new_series_per_hour`: `10,000,000`
- `new_series_burst`: `2,000,000`

Exceeding any configured limit rejects the write batch with HTTP `429 Too Many Requests` without impacting other RouteKeys on the same node.

---

## 5. Durability & Fail-Closed Contract

- **Synchronous RF=2 Write ACK**: Every Remote Write returns HTTP `204 No Content` only after both the tablet primary and secondary durably append and `fdatasync` their shared group-commit WAL.
- **Under-Replicated Fail-Closed Behavior**: If a tablet lacks a second durable replica (for example, two nodes are down or a replacement replica is unreachable), writes touching that tablet fail closed (HTTP `503`) rather than silently downgrading to RF=1.
- **Replica Repair**: When a storage node stops sending heartbeats for 8 seconds, or announces a planned shutdown, the control-plane leader gives each tablet with a replica on it an interim replica on another live node. The interim replica holds no history but accepts new writes at once, so every acknowledgement still lands on two disks; the absent node keeps its data as a read-only donor. A node that returns within `dead_node_delay` copies only the writes it missed and takes its tablets back. After `dead_node_delay` the interim replica copies the history in bounded, resumable slices at up to 32 MiB/s per node and becomes a full replica. Reads of older data never use an interim replica; while the only full replica is unavailable they fail closed with a coverage error.
- **Planned Shutdown**: `SIGTERM` moves the node's primaries to their secondaries (revoking its leases first, so the switch does not wait for them to expire), sets up interim replicas, hands Raft leadership to another voter and drains HTTP requests before the process exits. A crash waits for failure detection and lease expiry instead.
- **Readiness (`/-/ready`)**: A storage node or gateway answers `200` only after it has seen every tablet served by a healthy primary that holds a valid lease. This covers the catalog bootstrap and the first lease heartbeats. A newly elected control-plane leader keeps renewing current leases during its post-election silence window, so readiness does not wait for it. Once it has answered `200`, a process stays ready while its storage is healthy and it can reach the control-plane catalog, so a later failover of single tablets does not withdraw every process from the load balancer. `/-/healthy` reports only local storage health.
- **Physical Fault Domains**: Deploying three processes or Docker volumes on one physical machine verifies protocol logic and process-crash recovery (`SIGKILL`/`SIGTERM`), not physical disk or host failure. Production RF=2 durability requires placing nodes `1`, `2`, and `3` on three independent hosts with separate physical disks.

---

## 6. Docker Container Environment Variables

The official container entrypoint ([`deploy/docker-compose/entrypoint.sh`](../deploy/docker-compose/entrypoint.sh)) maps environment variables directly to `hourwing` CLI flags and automatically passes `--tablet-bootstrap` only when `$HOURWING_DATA_DIR/tablet-enrolled` does not yet exist:

| Environment Variable | Default | Maps To |
| --- | --- | --- |
| `HOURWING_ROLE` | `all` | `--role` (`all`, `storage`, or `gateway`) |
| `HOURWING_NODE_ID` | *(required for `all`/`storage`)* | `--tablet-node` (`1`, `2`, or `3`) |
| `HOURWING_DATA_DIR` | `/var/lib/hourwing` | `--tablet-cluster-dir` |
| `HOURWING_CONFIG` | `/etc/hourwing/cluster.json` | `--tablet-config` |
| `HOURWING_PEER_TLS_DIR` | `/etc/hourwing/tls/node-$HOURWING_NODE_ID`, or `/etc/hourwing/tls/gateway` for gateways | `--peer-tls-dir` |
| `HOURWING_LISTEN` | `0.0.0.0:9201` | `--listen` |
| `HOURWING_ALLOW_ANONYMOUS` | *(unset)* | `--allow-anonymous` (`true` or `1`). Required with the default `HOURWING_LISTEN` unless `cluster.json` enables strict mode. |
| `HOURWING_THREADS` | `2` | `--threads` |
| `HOURWING_RETENTION_PERIOD` | *(unset — uses `cluster.json`)* | `--retention-period` |
| `HOURWING_SELF_MONITORING` | *(unset — uses `cluster.json`)* | `--self-monitoring` (`true` or `1`) |
| `HOURWING_SELF_MONITORING_INTERVAL` | *(unset — uses `cluster.json`)* | `--self-monitoring-interval` |

---

## 7. Build-Time Allocator Configuration

On Linux, `hourwing` enables `jemalloc` by default (`default = ["jemalloc"]` in `engine/crates/hourwing/Cargo.toml`), which reduced peak RSS by ~28–30% at 10M active series in `M1-P1` scale probes. To build with the system allocator instead:

```bash
cd engine
cargo build --release --locked --no-default-features -p hourwing --bin hourwing
```
