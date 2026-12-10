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

## Why Hourwing?

Hourwing combines an embedded OpenRaft control plane, PacificA RF=2 tablet replication, native PromQL, `RouteKey` multi-tenant isolation, and manifest-atomic retention TTL in one Rust executable. Every acknowledged Prometheus Remote Write (`HTTP 204`) waits until **both primary and secondary replicas durably `fdatasync` their shared group-commit WAL**.

### Durability & Verification Boundary

- **Write ACK contract**: `HTTP 204` is returned only after dual-replica WAL `fdatasync`. If a tablet lacks a second durable replica, writes touching that tablet fail closed (`HTTP 503`) rather than silently downgrading to RF=1.
- **What is verified today**: Bounded TLA+/TLC model checking ([`specs/tla/README.md`](specs/tla/README.md)), a 23,000-seed deterministic fault simulation matrix (`M1-G6`), single-host 3-process benchmarks against VictoriaMetrics `v1.158.0-cluster`, and 30-minute soak + `SIGKILL`/`SIGTERM` original-disk restart recovery.
- **What is next**: Formal three-host (independent physical machines/disks), 10-million-series `M1-G7` failure and scale validation ([`ROADMAP.md`](ROADMAP.md)).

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
- **Prometheus 3.16.0 PromQL Eval Corpus (2,434/2,434) + Native Histograms**: Passes 100% of upstream PromQL compliance tests (23,312 checks, 0 diffs, 0 skipped) with distributed local `sum()` / `rate()` / `increase()` pushdown and both exponential and custom-bucket native histograms (Remote Write 1.0 & 2.0).
- **First-Class Multi-Tenant Isolation (`RouteKey`)**: Route tenants via `/r/<tenant>/api/v1/...`, `X-Hourwing-Route-Key`, or `X-Scope-OrgID`, with optional strict Bearer-token RBAC (`require_route_key: true`) and per-scope/per-tenant cardinality quotas (`HTTP 429`). Each tenant has isolated L0 sections and single-scope L1 parts.
- **Manifest-Atomic Retention TTL**: Configure `--retention-period 30d` or `retention_period` in `cluster.json` (mutable across restarts) to atomically expire and unlink old L0/L1 parts without write amplification.
- **Single Binary, Optional Compute/Storage Separation (`--role`)**: Start simple with `--role all` (default), or split stateless compute/query gateways (`--role gateway`, zero disk, zero Raft voter) from dedicated storage nodes (`--role storage`) using the exact same executable.
- **Built-In Self-Monitoring & Operator CLI**: Enable `--self-monitoring` (or `"self_monitoring": true`) to store telemetry in Hourwing's isolated `hourwing-internal` scope with zero external dependencies, inspect live Raft/tablet topology via `GET /api/v1/status/cluster` or `hourwing status`, and scrape `/metrics` from an independent external Prometheus.
- **Production Operations Built In**: `/-/healthy`, `/-/ready`, `/health`, Prometheus `/metrics`, graceful `SIGTERM` HTTP drain, and zero external runtime dependencies.

---

## 30-Second Quickstart (Local 3-Node RF=2 Evaluation)

Spin up a 3-node RF=2 Hourwing cluster (32 tablets, 7-day Retention TTL, built-in self-monitoring), a stateless `--role gateway`, Prometheus (Remote Writing to Node 1), and Grafana (querying Node 2 across nodes):

```bash
git clone https://github.com/hourwing/hourwing.git
cd hourwing/deploy/docker-compose
docker compose up -d --build
```

> **Note**: Local Docker Compose mounts three separate Docker volumes on a single host for rapid functional evaluation; production fault tolerance requires placing nodes 1–3 on separate physical hosts and disks.

Verify readiness, cross-entry RF=2 readback, tenant isolation, and crash survival:

```bash
# 1. Check all three storage nodes and the stateless gateway
curl -fsS http://localhost:9200/-/ready
curl -fsS http://localhost:9201/-/ready
curl -fsS http://localhost:9202/-/ready
curl -fsS http://localhost:9203/-/ready

# 2. Query metrics written to Node 1 directly from Node 2
curl -fsSG 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'

# 3. Verify tenant isolation (another RouteKey sees zero samples)
curl -fsSG 'http://localhost:9202/r/other-tenant/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'

# 4. Kill Node 3, confirm the two survivors continue serving, then rejoin its original disk
docker compose stop -t 0 hourwing-3
curl -fsSG --retry 10 --retry-delay 2 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'
docker compose start hourwing-3
```

Open Grafana at **http://localhost:3000** to inspect the pre-provisioned **Hourwing RF=2 Cluster Overview** dashboard. See [deploy/docker-compose/README.md](deploy/docker-compose/README.md) for full details.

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

### 1. Generate Shared Peer Key & `cluster.json`

Generate a 256-bit shared peer secret (`(umask 077 && openssl rand -hex 32 > /etc/hourwing/peer.key)`) and share one `cluster.json` across all nodes and gateways:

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

- **Immutable disk identity fields**: `cluster`, `tablets` (power of 2 in `2..=4096`), `peers` (nodes `1..=3` private/loopback sockets), `route_key_shared_k`, and `peer.key`.
- **Restart-mutable policy fields**: `retention_period`, `self_monitoring`, `self_monitoring_interval`, `cardinality_quotas`, `require_route_key`, and `auth_tokens_file` (see [docs/configuration.md](docs/configuration.md#3-multi-tenant-routing-routekey--strict-authentication) for strict Bearer auth).

### 2. Start Storage Nodes & Optional Stateless Gateways

Pass `--tablet-bootstrap` **only on the initial boot** of an empty data directory:

```bash
# Storage node (use --role all for converged mode, or --role storage for compute/storage separation)
hourwing \
  --tablet-cluster-dir /var/lib/hourwing \
  --tablet-config /etc/hourwing/cluster.json \
  --tablet-peer-key-file /etc/hourwing/peer.key \
  --tablet-node 1 \
  --role storage \
  --listen 0.0.0.0:9201 \
  --threads 4 \
  --tablet-bootstrap

# Optional stateless compute/query gateway (zero disk, zero node ID, scale horizontally)
hourwing \
  --role gateway \
  --tablet-config /etc/hourwing/cluster.json \
  --tablet-peer-key-file /etc/hourwing/peer.key \
  --listen 0.0.0.0:9200 \
  --threads 4

# Inspect live cluster health, Raft leader, RF=2 tablet watermarks, and self-monitoring status
hourwing status --url http://127.0.0.1:9200
```

### Key CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--role all\|storage\|gateway` | `all` | Selects converged node, dedicated storage node, or stateless compute gateway. |
| `--tablet-cluster-dir DIR` | — | Persistent data directory (`all` / `storage` modes). |
| `--tablet-config FILE` | — | Shared `cluster.json` manifest path. |
| `--tablet-node 1\|2\|3` | — | Local storage node ID matching `peers` (`all` / `storage` modes). |
| `--tablet-peer-key-file FILE` | — | Path to 256-bit hex peer key (`chmod 0600`). |
| `--tablet-bootstrap` | `false` | First-boot disk & Raft genesis flag (omit on restarts). |
| `--retention-period DUR` | From `cluster.json` | Overrides `retention_period` (`ms`/`s`/`m`/`h`/`d`/`w`, e.g. `30d`). |
| `--self-monitoring` | From `cluster.json` | Enables built-in self-monitoring into `hourwing-internal`. |
| `--self-monitoring-interval DUR` | `15s` | Overrides self-monitoring interval (`>= 500ms`). |
| `--listen IP:PORT` | `127.0.0.1:9201` | Client HTTP listener address. |
| `--threads N` | CPU cores | Tokio worker thread count. |
| `hourwing status` | `--url http://127.0.0.1:9201` | Operator CLI (`--json`, `--bearer-token-file PATH`). |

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

- `engine/`: Rust workspace (12 crates: `hourwing`, `hourwing-cluster`, `hourwing-tablet-store`, `hourwing-tablet-contract`, `hourwing-promql`, `hourwing-pacifica`, `hourwing-router`, `hourwing-faultfs`, `hourwing-engine`, `hourwing-encoding`, `hourwing-remote`, `hourwing-loadgen`). See [engine/README.md](engine/README.md) and [engine/DESIGN.md](engine/DESIGN.md).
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
