# Hourwing

**A strong-durability, Prometheus-compatible distributed time series database written in Rust — packaged as a single binary.**

English | [简体中文](README.zh-CN.md)

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-0b6856.svg)](LICENSE)
[![CI](https://github.com/hourwing/hourwing/actions/workflows/ci.yml/badge.svg)](https://github.com/hourwing/hourwing/actions/workflows/ci.yml)
[![Rust 1.88.0](https://img.shields.io/badge/Rust-1.88.0-0b6856.svg)](engine/rust-toolchain.toml)
[![PromQL 3.16.0](https://img.shields.io/badge/PromQL%203.16.0%20Eval-2%2C434%2F2%2C434%20(100%25)-0b6856.svg)](engine/bench/promql/compatibility.md)
[![Durability](https://img.shields.io/badge/Durability-RF%3D2%20Dual--Disk%20fdatasync-0b6856.svg)](specs/tla/README.md)

**Live Demo & Benchmarks:** [Portal](https://hourwing.com/) · [Benchmark Report](https://hourwing.com/bench/) · [Native Console](https://hourwing.com/console/) · [Grafana Explore](https://hourwing.com/grafana/explore)

---

## Quickstart

Hourwing stores metrics collected by Prometheus. Try the [hosted console](https://hourwing.com/console/) in your browser or follow these steps to see it collect and query metrics on your machine.

> If you want to keep a running Hourwing cluster while trying a fresh setup, use a [separate Docker environment](deploy/docker-compose/README.md#try-a-second-copy).

1. **Start the local cluster.** Start Docker and check that `docker info --format '{{.ServerVersion}}'` prints a version number.

   ```bash
   git clone https://github.com/hourwing/hourwing.git
   cd hourwing/deploy/docker-compose
   docker compose up -d --build --wait
   ```

   The first run downloads images and compiles Hourwing. This checkout includes the native console files, and Compose waits for both the console and Grafana to be available.

2. **Open the two interfaces.** Use the [native console](http://localhost:18381/console/) to view cluster nodes and run queries. Use the [Grafana dashboard](http://localhost:3000/d/hourwing-overview) to see metrics after Prometheus collects its first samples.

3. **Run your first query.** In the native console, select `hourwing_self_up` and click **Run Query**. Expect four results with value `1`, one for the gateway and one for each of the three storage nodes.

To manage the local Grafana, open the [sign-in page](http://localhost:3000/login). The initial username and password are both `admin`. After changing the password, go to **Connections → Data sources** to find the preconfigured Hourwing data source.

Run `docker compose stop` when you're done. See the [Docker Compose guide](deploy/docker-compose/README.md) for port conflicts, connecting your own Prometheus, and testing replication and failover.

---

## Why Hourwing?

Hourwing combines an embedded OpenRaft control plane, PacificA RF=2 tablet replication, native PromQL, `RouteKey` multi-tenant isolation, and manifest-atomic retention TTL in one Rust executable. Every acknowledged Prometheus Remote Write (`HTTP 204`) waits until **both primary and secondary replicas durably `fdatasync` their shared group-commit WAL**.

### Durability & Verification Boundary

- **Write ACK contract**: `HTTP 204` is returned only after dual-replica WAL `fdatasync`. If a tablet lacks a second durable replica, writes touching that tablet fail closed (`HTTP 503`) rather than silently downgrading to RF=1.
- **What is verified today**: Bounded TLA+/TLC model checking ([`specs/tla/README.md`](specs/tla/README.md)), a 23,000-seed deterministic fault simulation matrix (`M1-G6`), single-host 3-process benchmarks against VictoriaMetrics `v1.158.0-cluster`, and 30-minute soak + `SIGKILL`/`SIGTERM` original-disk restart recovery.
- **What is next**: Tag `v0.1`: peers now negotiate their protocol version and share a replicated cluster version, so later upgrades no longer restart every process at once ([compatibility policy](docs/compatibility.md)). Then cut peak ingest memory so each node can hold its share of 10 million series, then finish the availability work that one host can verify: primaries moving back after restarts, and a rolling-upgrade test under writes from `v0.1`. Leader changes no longer pause writes, interim WAL replicas keep writes on two disks while a node is away, and when the control-plane leader's own node crashes, its tablets accept writes again after about 8 seconds. Experimental [online storage expansion](docs/configuration.md#online-storage-expansion) moves existing tablets under load. Independent-host scaling, drain and removal remain open. The `v1.0` release gates are the formal three-host, 10-million-series `M1-G7` and the `M1-G8` scale-out test, which grows a loaded cluster from three to six hosts one node at a time ([`ROADMAP.md`](ROADMAP.md)).

### Measured Highlights (Single-Host Linux Reference)

Hourwing `v8` and VictoriaMetrics `v1.158.0-cluster` ran on the same fixed Linux host with separate data directories on one ext4 SSD and a `12 GiB` cgroup memory limit. The 2M-series ingest comparison used a 4-vCPU quota (3 interleaved rounds, medians reported); the 10× multi-tenant isolation test used a 3-vCPU quota. Full structured results are also published at [hourwing.com/bench/api/evolution](https://hourwing.com/bench/api/evolution).

| Metric | Hourwing (RF=2, dual-replica WAL `fdatasync` before ACK) | VictoriaMetrics `v1.158.0-cluster` (RF=2, async memory ACK) | Result (this configuration & window) |
| --- | ---: | ---: | --- |
| 2M-series post-cold-write ingest, full 60 s | 529,467 samples/s | 429,733 samples/s | Hourwing +23.2% |
| Same run, trailing 30 s sub-window | 504,267 samples/s | 574,667 samples/s | Hourwing reached 87.7% of VM |
| Write p99, full 60 s | 301.9 ms | 3,462.9 ms | Hourwing p99 was 91.3% lower |
| CPU per sample (60 s window) | 6.80 µs | 9.06 µs | Hourwing used 24.9% less CPU |
| End-of-window RSS (3 processes) | 4.28 GiB | 4.90 GiB | Hourwing used 12.7% less memory |
| Prefilled 5m instant `sum()` p99 (5k series, `/api/v1/query`), alone → 10× neighbor | 12.86 → 13.79 ms (1.072×) | 55.08 → 55.41 ms (1.006×) | Hourwing met the `≤ 1.10×` query gate (4.28× faster baseline) |
| Write p99, tenant alone → 10× neighbor | 16.08 → 20.60 ms (1.281×) | 1.30 → 2.81 ms (2.173×) | Exceeded `1.10×` on shared single disk (less degradation than VM) |
| Prometheus 3.16.0 PromQL official eval corpus | 2,434 / 2,434 passed | — | 0 skipped, 23,312 checks |
| 30 min soak (100k series, 15m Retention TTL) | 12M samples ACKed, 43,723 / 44,011 queries OK (99.35%) | — | 255 non-fault HTTP 503s (0.58%), 33 disjoint fault-window errors (0.07%), 0 steady errors, 0 ledger mismatches |

> Full methodology, per-round receipts, caveats, and SHA-256 fingerprints live in [v8 Benchmark Report](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md), [30m Soak & Retention TTL Report](docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md), [docs/gates.json](docs/gates.json), and [bench/product-path/README.md](bench/product-path/README.md).

---

## Core Capabilities

- **Synchronous RF=2 Dual-Disk Durability**: Every Remote Write returns HTTP 204 only after both primary and secondary replicas durably `fdatasync` their shared group-commit WAL. Verified via [TLA+/TLC model checking](specs/tla/README.md) and a 23,000-seed deterministic fault matrix (`M1-G6`), with `#![forbid(unsafe_code)]` across all distributed storage and cluster crates.
- **Prometheus 3.16.0 PromQL Eval Corpus (2,434/2,434) + Native Histograms**. Passes the upstream PromQL compliance tests (23,312 checks, 0 diffs, 0 skipped) with both exponential and custom-bucket native histograms (Remote Write 1.0 & 2.0). Storage nodes can compute subtotals for `sum(rate(requests_total[5m]))` and `sum by (instance) (rate(requests_total[5m]))`. See [eligibility and limits](docs/evidence/2026-12-12-mixed-scale.md).
- **First-Class Multi-Tenant Isolation (`RouteKey`)**: Route tenants via `/r/<tenant>/api/v1/...`, `X-Hourwing-Route-Key`, or `X-Scope-OrgID`, with optional strict Bearer-token RBAC (`require_route_key: true`) and per-scope/per-tenant cardinality quotas (`HTTP 429`). Each tenant has isolated L0 sections and single-scope L1 parts.
- **Manifest-Atomic Retention TTL**: Configure `--retention-period 30d` or `retention_period` in `cluster.json` (mutable across restarts) to atomically expire and unlink old L0/L1 parts without write amplification.
- **Single Binary, Optional Compute/Storage Separation (`--role`)**: Start simple with `--role all` (default), or split stateless compute/query gateways (`--role gateway`, zero disk, zero Raft voter) from dedicated storage nodes (`--role storage`) using the exact same executable.
- **Built-In Self-Monitoring & Operator CLI**: Enable `--self-monitoring` (or `"self_monitoring": true`) to store telemetry in Hourwing's isolated `hourwing-internal` scope with zero external dependencies, inspect live Raft/tablet topology via `GET /api/v1/status/cluster` or `hourwing status`, and scrape `/metrics` from an independent external Prometheus.
- **Production Operations Built In**: `/-/healthy`, `/-/ready`, `/health`, Prometheus `/metrics`, graceful `SIGTERM` HTTP drain that hands Raft leadership to another voter, and zero external runtime dependencies.

---

## Installation & Building from Source

### Prebuilt Binaries & Container Images

Tagged releases (`v*.*.*`) publish verified archives (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `aarch64-apple-darwin`) with `SHA256SUMS` on [GitHub Releases](https://github.com/hourwing/hourwing/releases) and container images at `ghcr.io/hourwing/hourwing` (see [`.github/workflows/release.yml`](.github/workflows/release.yml)).

### Building from Source

Requires Rust `1.88.0` (pinned by `engine/rust-toolchain.toml` and `engine/Cargo.lock`). Linux release builds enable `jemalloc` by default (pass `--no-default-features` to build with the system allocator):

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
hourwing cert --out ./hourwing-tls   # ca.pem, ca.key, node-1/, node-2/, node-3/, gateway/
```

Copy only `node-N/` to storage node N and `gateway/` to each gateway (each holds `ca.pem`, `cert.pem` and a `0600` `key.pem`), and keep `ca.key` offline. Then share one `cluster.json` across all nodes and gateways:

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

The [high-cardinality design](docs/design-proposals/high-cardinality.md) divides work by tablet, time range, access frequency and query operation. The goal is steady memory use at a fixed active load as historical identities accumulate. Paging the series directory remains open.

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
| `--allow-anonymous` | `false` | Allows a non-loopback `--listen` without strict authentication. Use only when every client that can reach the listener is trusted, for example behind an authenticating proxy. |
| `--threads N` | CPU cores | Tokio worker thread count. |
| `hourwing status` | `--url http://127.0.0.1:9201` | Operator CLI (`--json`, `--bearer-token-file PATH`). |
| `hourwing cert --out DIR` | — | Creates the cluster CA and node/gateway identities; never overwrites, reissues a deleted identity from the same CA. |

---

## HTTP API Summary

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/write` · `POST /r/<tenant>/api/v1/write` | Prometheus Remote Write 1.0 & 2.0 (Snappy Protobuf; floats + native histograms) |
| `GET\|POST /api/v1/query`, `/api/v1/query_range` | Instant & range PromQL evaluation (also scoped under `/r/<tenant>/api/v1/...`) |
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
