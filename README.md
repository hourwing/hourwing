# <img src="deploy/docker-compose/console/brand/hourwing-mark.svg" width="36" alt=""> Hourwing

**An open source time series database for Prometheus, written in Rust.** Run one binary as a single node or a cluster. Ingest metrics via Prometheus Remote Write or OpenTelemetry and query them with PromQL.

English | [简体中文](README.zh-CN.md)

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-0b6856.svg)](LICENSE)
[![CI](https://github.com/hourwing/hourwing/actions/workflows/ci.yml/badge.svg)](https://github.com/hourwing/hourwing/actions/workflows/ci.yml)
[![Rust 1.88.0](https://img.shields.io/badge/Rust-1.88.0-0b6856.svg)](engine/rust-toolchain.toml)
[![PromQL 3.16.0](https://img.shields.io/badge/PromQL%203.16.0%20Eval-2%2C434%2F2%2C434%20(100%25)-0b6856.svg)](engine/bench/promql/README.md)
[![Deployment](https://img.shields.io/badge/Deployment-Single%20node%20%7C%20Cluster-0b6856.svg)](docs/configuration.md)

[**Try PromQL**](https://hourwing.com/console/#query) · [Run locally](#quickstart) · [Benchmarks](https://hourwing.com/bench/) · [Documentation](docs/README.md) · [Roadmap](ROADMAP.md)

---

## Quickstart

Try the [hosted console](https://hourwing.com/console/), start the cluster with the native binary, or use Docker Compose for a local console and Grafana. Choose [single-node mode](#single-node-one-process-with-one-copy) for one local copy. Start a cluster if you need replication or plan to add nodes.

### Cluster: start on one host and add nodes

Run the [binary built from source](#building-from-source) in the foreground. If you plan to add **other machines**, set a reachable private `--peer IP:PORT` on the **first** start. The default peer addresses stay on loopback.

```bash
hourwing start --dir ./hourwing-data --wide-tenant large
```

In another terminal in the same directory, wait for `Hourwing ready`, then inspect the cluster or add a fourth local storage process.

```bash
hourwing status
hourwing join --cluster ./hourwing-data --node 4
```

This starts three storage processes, one gateway and 64 tablets. Use `http://127.0.0.1:9201/r/large/api/v1/write` and `/r/large/api/v1/query` throughout expansion. Repeat with node 5, then 6. Stop with Ctrl-C and restart with `hourwing start --dir ./hourwing-data`. Both replicas and all three voters initially share one host. Losing that machine takes the cluster offline. See [joining another machine](docs/configuration.md#add-a-storage-process-on-another-host) for credentials and network setup.

To move a local cluster, follow the [offline backup and restore guide](docs/offline-backup.md). Stop all processes before copying. Store the backup securely because it includes private keys. See [memory targets](docs/configuration.md#process-memory-targets) for query limits and how to measure temporary index pages.

### Single node: one process with one copy

For an evaluation or a small installation that accepts a single copy of the data, run one process instead:

```bash
hourwing start --single-node --dir ./hourwing-single
```

It keeps the only replica of every tablet and acknowledges a write after one local `fdatasync`, so **losing this disk loses acknowledged writes**. `hourwing status` prints a warning. The directory can never join or become a cluster. See [single-node mode](docs/configuration.md#single-node-mode).

### Docker Compose with the console

> If you want to keep a running Hourwing cluster while trying a fresh setup, use a [separate Docker environment](deploy/docker-compose/README.md#try-a-second-copy).

1. **Start the local cluster.** Start Docker and check that `docker info --format '{{.ServerVersion}}'` prints a version number.

   ```bash
   git clone https://github.com/hourwing/hourwing.git
   cd hourwing/deploy/docker-compose
   docker compose up -d --build --wait
   ```

   The first run downloads images and compiles Hourwing. This checkout includes the native console files, and Compose waits for both the console and Grafana to be available.

2. **Open the two interfaces.** Use the [native console](http://localhost:18381/console/) to view cluster nodes and run queries. Use the [Grafana dashboard](http://localhost:3000/d/hourwing-overview) to see metrics after Prometheus collects its first samples.

3. **Check the first query.** Open [PromQL](http://localhost:18381/console/#query) to run `hourwing_self_up`. After the first scrape, expect four rows with a value of `1`, one for the gateway and three for storage. Open **Overview** to check node load and select a tablet to inspect both replicas.

To manage the local Grafana, open the [sign-in page](http://localhost:3000/login). The initial username and password are both `admin`. After changing the password, go to **Connections → Data sources** to find the preconfigured Hourwing data source.

Run `docker compose stop` when you're done. See the [Docker Compose guide](deploy/docker-compose/README.md) for port conflicts, connecting your own Prometheus, and testing replication and failover.

---

## Why Hourwing?

Use your existing Prometheus remote write configuration and query the data with PromQL. OpenTelemetry SDKs and Collectors can [send OTLP metrics](docs/configuration.md#8-otlp-metrics--exemplars) directly, with the names Prometheus gives them, and Grafana can follow exemplars from a metric to its trace. In cluster mode, start with three storage nodes, then [add one node at a time](docs/configuration.md#online-storage-expansion). Hourwing moves active series and their history together. In the console, select a tablet to check which two nodes hold it and how far each has committed.

### Durability & Verification Boundary

| Deployment | Write acknowledgement | Failure boundary |
| --- | --- | --- |
| [Single node](docs/configuration.md#single-node-mode) | One local WAL sync | Losing that disk loses acknowledged writes. |
| [Cluster](docs/configuration.md#5-durability--fail-closed-contract) | Both replicas of each affected tablet sync their WALs | Two replicas on one host cannot protect against host loss. |

- In a cluster, if a tablet has no second durable copy available, writes to it return `HTTP 503`. Test this behavior in the [interactive illustration](https://hourwing.com/) without taking a node offline.
- [Bounded model checking](specs/tla/README.md) covers specific failure scenarios. Every failure measurement so far, including the timings in the table below, comes from three processes on one host ([failover probe](bench/product-path/failover-probe.py)). One host cannot show what happens when a machine, a disk or the network between machines fails.

Hourwing is a **developer preview**. Each report covers a specific build and workload.

- **Upgrades and recovery**. See the [compatibility policy](docs/compatibility.md). Returning nodes now [take their replicas back](docs/evidence/2026-12-13-planned-return.md). A [single-host upgrade rehearsal](docs/evidence/2026-12-13-rolling-upgrade.md) refused no writes during rolling restarts with one- and ten-second outages. Upgrades between published releases can only be tested after `v0.1`. The [Kubernetes run](docs/evidence/2026-12-12-helm-elasticity-on-kind.md) that left most primaries on one node predates replica return and still needs a rerun.
- **Failures and operations**. On one Linux host, [power cuts, network partitions and a slow disk](docs/evidence/2026-12-13-single-host-failure-gate.md) lost no acknowledged writes. Operators can [revoke a node or gateway certificate](docs/evidence/2026-12-13-certificate-revocation.md) without restarting the cluster.
- **Metrics and traces**. An [OTLP comparison](docs/evidence/2026-12-13-otlp-and-exemplars.md) checked the same inputs against Prometheus 3.17. The current engine persists [accepted exemplars](docs/configuration.md#8-otlp-metrics--exemplars) alongside samples in the WAL and data files. The links survive restart. Full traces live in an external backend.
- **Resource use**. The [latest shared WAL benchmark](docs/evidence/2026-12-15-engine-performance-and-catalog.md) passed 11 of 12 checks. With one writer, 32 tablets reached 94.8% of single-tablet throughput, below the 95% target. Both timed waves at two million series finished late. The earlier [four-hour disk comparison](docs/evidence/2026-12-13-product-path-disk-bytes.md) predates the catalog changes and needs a rerun.
- **Open work**. The [roadmap](ROADMAP.md) prioritizes [PromQL range queries and aggregation](docs/design-proposals/promql-execution.md) alongside [failure recovery and isolation of writes, queries and storage work](docs/design-proposals/availability-and-workload-isolation.md) under sustained load. The 10 million series test (G7) and three-to-six-host expansion (G8) still require independent machines before `v1.0`.

#### What clients see during cluster failures

| Response | Cause | What to do |
| --- | --- | --- |
| Write `503` | A tablet has no second durable copy, its primary is moving, the node is overloaded, or the outcome is unknown. After a storage node crashes, writes to tablets with a replica on it fail for about 8 s, until an interim replica takes over. A planned restart (`SIGTERM`, then start) refuses writes to its tablets for under 0.5 s twice: when it stops and when it takes its tablets back. | Retry the same request. Hourwing recognizes an exact retry, and resent samples only rewrite the same values at the same timestamps. |
| Connection closed without a reply | The write may or may not have been stored. | Retry the same request. |
| Write `429` | The tenant exceeded a write quota: active series, new series, samples or bytes per second. Remote Write 2.0 replies report how many samples were written. | Raise the quota. Prometheus drops rejected samples unless `retry_on_http_429` is set. |
| Write `400` or `413` | The payload is malformed or too large. | Fix the request. Retrying does not help. |
| Query `503` | No replica holds all of the requested history (`coverage gap`), too many queries are running, or the query timed out. Queries fail instead of returning partial results. | Retry. |
| Query `422` | The query exceeds a sample, series or memory budget (`cost_limit`). | Narrow the query or its time range. |

See the [fail-closed contract](docs/configuration.md#5-durability--fail-closed-contract) for how replicas are repaired.

### Online expansion under load

Revision 0aa1d76 ran in release mode on one Apple M4 Pro with 48 GiB of memory. The probe wrote the same 200,000 active series every five seconds and ran two dashboard queries per second while adding one storage process at a time.

| Stage | Write p99 | Query p99 | Replica pairs verified |
| --- | ---: | ---: | ---: |
| 3 nodes | 125.51 ms | 75.84 ms | 64 / 64 |
| 3 → 4 | 135.31 ms | 76.28 ms | 64 / 64 |
| 4 nodes | 182.24 ms | 97.14 ms | 64 / 64 |
| 4 → 5 | 431.37 ms | 195.84 ms | 64 / 64 |
| 5 nodes | 431.46 ms | 358.60 ms | 64 / 64 |
| 5 → 6 | 909.23 ms | 542.06 ms | 64 / 64 |
| 6 nodes | 354.33 ms | 292.92 ms | 64 / 64 |

Across the three joins, write p99 was **909.23 ms** and read p99 was **542.06 ms**. Of 26 scheduled cycles, 0 missed the deadline. No read or write requests failed. All 5,600,000 acknowledged samples matched on readback, including two warm-up cycles.

Offered load was fixed at 40,000 samples/s. Each stage had fewer than 100 requests of each type, so each stage’s p99 is its maximum. Peak multi-host throughput and the 10M-series target remain open. [Reproduce the run](docs/evidence/2026-12-12-release-expansion.md) · [Raw measurements](docs/evidence/2026-12-12-release-expansion.json)

---

## Core Capabilities

- **Prometheus 3.16.0 PromQL Eval Corpus (2,434/2,434) + Native Histograms**. Passes the upstream PromQL compliance tests (23,312 checks, 0 diffs, 0 skipped) with both exponential and custom-bucket native histograms (Remote Write 1.0 & 2.0). Storage nodes can compute subtotals for `sum(rate(requests_total[5m]))` and `sum by (instance) (rate(requests_total[5m]))`. See [eligibility and limits](docs/evidence/2026-12-12-mixed-scale.md).
- **First-Class Multi-Tenant Isolation (`RouteKey`)**: Route tenants via `/r/<tenant>/api/v1/...`, `X-Hourwing-Route-Key`, or `X-Scope-OrgID`, with optional strict Bearer-token RBAC (`require_route_key: true`) and per-scope/per-tenant cardinality quotas (`HTTP 429`). Each tenant has isolated L0 sections and single-scope L1 parts.
- **Cluster durability (RF=2)**. A cluster returns HTTP 204 after both replicas sync their write-ahead logs. Verified via [TLA+/TLC model checking](specs/tla/README.md) and a 23,000-seed deterministic fault matrix (`M1-G6`), with `#![forbid(unsafe_code)]` across all distributed storage and cluster crates.
- **Manifest-Atomic Retention TTL**: Configure `--retention-period 30d` or `retention_period` in `cluster.json` (mutable across restarts) to atomically expire and unlink old L0/L1 parts without write amplification.
- **Single Binary, Optional Compute/Storage Separation (`--role`)**: Start simple with `--role all` (default), or split stateless compute/query gateways (`--role gateway`, zero disk, zero Raft voter) from dedicated storage nodes (`--role storage`) using the exact same executable.
- **Built-In Self-Monitoring & Operator CLI**: Enable `--self-monitoring` (or `"self_monitoring": true`) to store telemetry in Hourwing's isolated `hourwing-internal` scope with zero external dependencies, inspect live Raft/tablet topology via `GET /api/v1/status/cluster` or `hourwing status`, and scrape `/metrics` from an independent external Prometheus.
- **Production Operations Built In**: `/-/healthy`, `/-/ready`, `/health`, Prometheus `/metrics`, graceful `SIGTERM` HTTP drain that hands Raft leadership to another voter, and zero external runtime dependencies.

---

## Installation & Building from Source

### Prebuilt Binaries & Container Images

Tagged releases (`v*.*.*`) publish archives for `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` and `aarch64-apple-darwin` with `SHA256SUMS` on [GitHub Releases](https://github.com/hourwing/hourwing/releases), and a `linux/amd64` and `linux/arm64` image at `ghcr.io/hourwing/hourwing:<version>` (see [`.github/workflows/release.yml`](.github/workflows/release.yml)). The Linux archives need glibc 2.31 or later: RHEL 9, Amazon Linux 2023, Debian 11 and Ubuntu 20.04 qualify. Run `hourwing --version` to check a binary before a [rolling upgrade](docs/compatibility.md).

### Kubernetes

The [Helm chart](deploy/helm/hourwing/README.md) runs three to six storage nodes in a StatefulSet and optional gateways in a Deployment. Peers find each other by the DNS names of their pods, so pods can be rescheduled. Raising `storage.replicas` adds storage nodes online. Each release also publishes the chart, at `oci://ghcr.io/hourwing/charts/hourwing`. To try it on one machine, follow the [kind test](deploy/helm/test/README.md).

### Building from Source

Requires Rust `1.88.0` (pinned by `engine/rust-toolchain.toml` and `engine/Cargo.lock`). Linux and macOS builds enable `jemalloc` by default (pass `--no-default-features` to build with the system allocator):

```bash
cd engine
cargo build --release --locked -p hourwing --bin hourwing
```

---

## Configuration & Native Cluster Deployment

For the complete schema, validation rules, strict Bearer RBAC (`tokens.json`), cardinality quotas, and Docker environment variables, see **[docs/configuration.md](docs/configuration.md)**.

### 1. Create Peer TLS Identities & `cluster.json`

Nodes and gateways talk to each other over mutual TLS 1.3. Create a cluster CA and one identity per process on a trusted machine:

```bash
hourwing cert --out ./hourwing-tls   # ca.pem, ca.key, crl.pem, node-1/, node-2/, node-3/, gateway/
```

Copy only `node-N/` to storage node N and `gateway/` to each gateway (each holds `ca.pem`, `cert.pem`, a `0600` `key.pem` and the revocation list `crl.pem`), and keep `ca.key` offline. If a key leaks, [revoke its certificate](docs/configuration.md#revoking-a-certificate): running processes reread `crl.pem` and cut the holder off without a restart. Then share one `cluster.json` across all nodes and gateways:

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
  "require_route_key": true,
  "auth_tokens_file": "tokens.json",
  "route_key_shared_k": {
    "prod:high-volume": 32
  },
  "cardinality_quotas": {
    "scopes": {
      "checkout:staging": { "max_active_series": 100000, "new_series_burst": 20000 }
    },
    "tenants": {
      "checkout": { "max_new_series_per_hour": 2000000 }
    }
  }
}
```

- **Immutable disk identity fields** include `cluster`, `tablets`, `peers` and `route_key_shared_k`. [New clusters](docs/configuration.md#fixed-size-storage-clusters) can start with three to six storage nodes and three voters. Four to six nodes are experimental. Existing clusters can [add one storage node at a time](docs/configuration.md#online-storage-expansion) through six using `join_peers`. Certificates can be rotated separately.
- **Restart-mutable policy fields**: `retention_period`, `self_monitoring`, `self_monitoring_interval`, `cardinality_quotas`, `require_route_key`, and `auth_tokens_file` (see [docs/configuration.md](docs/configuration.md#3-multi-tenant-routing-routekey--strict-authentication) for strict Bearer auth).
- **Client authentication**: `require_route_key` with `auth_tokens_file` requires a Bearer token on every client request ([`tokens.json` format](docs/configuration.md#3-multi-tenant-routing-routekey--strict-authentication)). Without it, a process serves anonymous clients only on a loopback `--listen` address and refuses to start on any other address unless run with `--allow-anonymous`.

### 2. Start Storage Nodes & Optional Stateless Gateways

Pass `--tablet-bootstrap` **only on the initial boot** of an empty data directory:

```bash
# Storage node (use --role all for converged mode, or --role storage for compute/storage separation)
hourwing \
  --tablet-cluster-dir /var/lib/hourwing \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/node-1 \
  --tablet-node 1 \
  --role storage \
  --listen 0.0.0.0:9201 \
  --threads 4 \
  --tablet-bootstrap

# Optional stateless compute/query gateway (zero disk, zero node ID, scale horizontally)
hourwing \
  --role gateway \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/gateway \
  --listen 0.0.0.0:9200 \
  --threads 4

# Inspect live cluster health, Raft leader, RF=2 tablet watermarks, and self-monitoring status
hourwing status --url http://127.0.0.1:9200
```

### Key CLI Flags

The [high-cardinality design](docs/design-proposals/high-cardinality.md) divides work by tablet, time range, access frequency and query operation. The goal is steady memory use at a fixed active load as historical identities accumulate. The engine can page large directories to disk. Memory use over long periods of series churn still needs verification.

Choose [local memory targets](docs/configuration.md#process-memory-targets) per process. The default sizes caches and request concurrency from 60% of visible capacity. On a shared host, divide that allowance among processes. Series directories and other allocations can push RSS above the target. See the [hot and historical workload](docs/evidence/2026-12-12-memory-tiers.md).

| Flag | Default | Description |
| --- | --- | --- |
| `--memory-percent N` | `60` | Use 1–90 percent of visible capacity to size local budgets. |
| `--memory-budget-mib N` | Unset | Lower the target in MiB. |
| `--label-cache-mib N` | Unset | Lower the shared label cache allowance. Zero uses time-index scans. |
| `--role all\|storage\|gateway` | `all` | Selects converged node, dedicated storage node, or stateless compute gateway. |
| `--tablet-cluster-dir DIR` | — | Persistent data directory (`all` / `storage` modes). |
| `--tablet-config FILE` | — | Shared `cluster.json` manifest path. |
| `--tablet-node ID` | — | Local storage node ID matching `peers` (`all` / `storage` modes). |
| `--peer-tls-dir DIR` | — | This process's peer TLS identity from `hourwing cert` (`ca.pem`, `cert.pem`, `key.pem`). |
| `--tablet-bootstrap` | `false` | First-boot disk & Raft genesis flag (omit on restarts). |
| `--retention-period DUR` | From `cluster.json` | Overrides `retention_period` (`ms`/`s`/`m`/`h`/`d`/`w`, e.g. `30d`). |
| `--self-monitoring` | From `cluster.json` | Enables built-in self-monitoring into `hourwing-internal`. |
| `--self-monitoring-interval DUR` | `15s` | Overrides self-monitoring interval (`>= 500ms`). |
| `--listen IP:PORT` | `127.0.0.1:9201` | Client HTTP listener address. |
| `--peer-listen IP:PORT` | Manifest address | Peer RPC listener of a storage node, such as `0.0.0.0:9301` when `peers` names hosts by DNS. |
| `--allow-anonymous` | `false` | Allows a non-loopback `--listen` without strict authentication. Use only when every client that can reach the listener is trusted, for example behind an authenticating proxy. |
| `--threads N` | CPU cores | Tokio worker thread count. |
| `hourwing status` | `--url http://127.0.0.1:9201` | Operator CLI (`--json`, `--bearer-token-file PATH`). |
| `hourwing cert --out DIR` | — | Creates the cluster CA and node/gateway identities; never overwrites, reissues a deleted identity from the same CA. |

---

## HTTP API Summary

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/write` · `POST /r/<tenant>/api/v1/write` | Prometheus Remote Write 1.0 & 2.0 (Snappy Protobuf; floats, native histograms and exemplars) |
| `POST /api/v1/otlp/v1/metrics` · `POST /r/<tenant>/api/v1/otlp/v1/metrics` | OTLP/HTTP metrics (protobuf or JSON; gzip, deflate or zstd) |
| `GET\|POST /api/v1/query`, `/api/v1/query_range` | Instant & range PromQL evaluation (also scoped under `/r/<tenant>/api/v1/...`) |
| `GET\|POST /api/v1/query_exemplars` | Exemplars of the selected series, as in Prometheus |
| `GET\|POST /api/v1/labels`, `/api/v1/label/<name>/values`, `/api/v1/series` | Label & series discovery |
| `GET /api/v1/metadata`, `/api/v1/status/tsdb`, `/api/v1/status/cluster` | Metric metadata, TSDB cardinality status, and live cluster/Raft/tablet topology |
| `GET /r/hourwing-internal/api/v1/query` | Built-in engine self-monitoring metrics (isolated from user tenants when `--self-monitoring` is enabled) |
| `GET /health`, `/-/healthy`, `/-/ready`, `/metrics` | Liveness, readiness, and external Prometheus scrape metrics |

---

## Repository Layout & Documentation

- `engine/`: Rust workspace (11 crates: `hourwing`, `hourwing-cluster`, `hourwing-tablet-store`, `hourwing-tablet-contract`, `hourwing-promql`, `hourwing-pacifica`, `hourwing-router`, `hourwing-faultfs`, `hourwing-encoding`, `hourwing-remote`, `hourwing-loadgen`). See [engine/README.md](engine/README.md).
- `deploy/docker-compose/`: One-command 3-node RF=2 cluster + stateless gateway + Prometheus + Grafana quickstart.
- `specs/tla/`: TLA+ formal specification and bounded TLC verification runner ([specs/tla/README.md](specs/tla/README.md)).
- `bench/`: Repeatable benchmark harnesses and product-path comparison scripts ([bench/product-path/README.md](bench/product-path/README.md)).
- `docs/`: [Documentation index](docs/README.md), [Configuration reference](docs/configuration.md), gate definitions ([docs/gates.json](docs/gates.json)), and evidence reports.
- `ROADMAP.md` & `CHANGELOG.md`: [Product roadmap](ROADMAP.md) and [release changelog](CHANGELOG.md).

---

## Contributing, Conduct & Security

- Read [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md) before opening a pull request.
- Report security issues privately per [SECURITY.md](SECURITY.md).
- Licensed under the [Apache License 2.0](LICENSE).
