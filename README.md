# Hourwing

**A strong-durability, Prometheus-compatible distributed time series database written in Rust — packaged as a single binary.**

English | [简体中文](README.zh-CN.md)

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-0b6856.svg)](LICENSE)
[![PromQL 3.16.0](https://img.shields.io/badge/PromQL%203.16.0-2%2C434%2F2%2C434%20(100%25)-0b6856.svg)](engine/bench/promql/compatibility.md)
[![Durability](https://img.shields.io/badge/Durability-RF%3D2%20Dual--Disk%20fdatasync-0b6856.svg)](specs/tla/)

---

## Why Hourwing?

Hourwing runs an OpenRaft control plane, PacificA RF=2 tablet replication, PromQL, RouteKey tenant routing, and retention in one Rust executable. A successful Remote Write waits for both replicas to sync their WALs.

### Measured Highlights

Hourwing v8 and VictoriaMetrics v1.158.0-cluster ran on one Linux host with separate data directories on the same ext4 SSD. Each had a 12 GiB memory limit. The ingest comparison used four vCPUs and reports three-round medians. The tenant isolation test used a three-vCPU quota. The formal three-host, 10-million-series G7 run is still pending. [Gate definitions and results](docs/gates.json)

| Metric | Hourwing (RF=2, both replicas sync before ACK) | VictoriaMetrics v1.158.0-cluster (RF=2, async ACK) | Result |
| --- | ---: | ---: | --- |
| 2M-series ingest, full 60 s | 529,467 samples/s | 429,733 samples/s | Hourwing +23.2% |
| Same run, final 30 s | 504,267 samples/s | 574,667 samples/s | Hourwing reached 87.7% of VM throughput |
| Write p99, full 60 s | 301.9 ms | 3,462.9 ms | Hourwing p99 was 91.3% lower |
| CPU per sample | 6.80 µs | 9.06 µs | Hourwing used 24.9% less CPU |
| Steady-state RSS | 4.28 GiB | 4.90 GiB | Hourwing used 12.7% less memory |
| 5k-series query p99, tenant alone → 10× neighbor load | 12.86 → 13.79 ms (1.072×) | 55.08 → 55.41 ms (1.006×) | Hourwing met the 1.10× query target |
| Write p99, tenant alone → 10× neighbor load | 16.08 → 20.60 ms (1.281×) | 1.30 → 2.81 ms (2.173×) | Hourwing exceeded the 1.10× write target |
| Prometheus 3.16.0 PromQL replay | 2,434 / 2,434 passed | — | 23,312 checks |
| 30 min soak, 100k series and 15 min TTL | 12M samples acknowledged, 43,723 / 44,011 queries OK (99.35%) | — | 255 non-fault HTTP 503s (0.58%), 33 fault-window errors (0.07%, disjoint), 0 steady errors, 0 ledger mismatches |

> Full methodology, per-round receipts, caveats, and SHA-256 verification fingerprints live in [v8 Benchmark Report](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md), [30m Soak & Retention TTL Report](docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md), [docs/gates.json](docs/gates.json), and [bench/product-path/README.md](bench/product-path/README.md). Formal 3-CVM 10M-series `M1-G7` validation has not started yet.

---

## Core Capabilities

- **Zero Acknowledged Data Loss (`RF=2`)**: Every Remote Write returns HTTP 204 only after both primary and secondary replicas durably `fdatasync` their shared group-commit WAL. Verified via [TLA+/TLC model checking](specs/tla/) and a 23,000-seed deterministic fault simulation matrix (`M1-G6`).
- **100% Prometheus 3.16.0 PromQL + Native Histograms**: Passes all 2,434 upstream PromQL compliance tests (23,312 checks, 0 diffs) with distributed local `rate()` pushdown and both exponential and custom-bucket native histograms (Remote Write 1.0 & 2.0).
- **First-Class Multi-Tenant Isolation (`RouteKey`)**: Route tenants via `/r/<tenant>/api/v1/...`, `X-Hourwing-Route-Key`, or `X-Scope-OrgID`. Each tenant has isolated L0 sections and single-scope L1 parts. Under the measured 10× neighbor load, query p99 rose 7.2% and write p99 rose 28.1%.
- **Manifest-Atomic Retention TTL**: Configure `--retention-period 30d` (or `retention_period` in `cluster.json`, adjustable across restarts) to atomically expire and unlink old L0/L1 parts without write amplification.
- **Single Binary, Optional Compute/Storage Separation (`--role`)**: Start simple with `--role=all` (default), or split stateless compute/query gateways (`--role=gateway`, zero disk, zero Raft voter) from dedicated storage nodes (`--role=storage`) using the exact same executable — scaling query concurrency independently without maintaining separate microservice binaries.
- **Built-In Self-Monitoring & Operator CLI**: Enable `--self-monitoring` (or `"self_monitoring": true` in `cluster.json`) to store node & cluster telemetry in Hourwing's own isolated `hourwing-internal` scope with zero external dependencies, inspect topology via `GET /api/v1/status/cluster` or `hourwing status`, and scrape `/metrics` from an independent external Prometheus without circular dependencies.
- **Production Operations Built In**: `/-/healthy`, `/-/ready`, `/health`, Prometheus `/metrics`, graceful `SIGTERM` HTTP drain, and zero external runtime dependencies.

---

## 30-Second Quickstart (3-Node RF=2 Cluster)

Spin up a 3-node RF=2 Hourwing cluster (32 tablets, 7-day Retention TTL) alongside Prometheus (writing to Node 1) and Grafana (querying Node 2 across nodes):

```bash
cd deploy/docker-compose
docker compose up -d --build
```

Verify readiness, cross-entry RF=2 readback, tenant isolation, and crash survival:

```bash
# 1. Check all three nodes
curl -s http://localhost:9201/-/ready
curl -s http://localhost:9202/-/ready
curl -s http://localhost:9203/-/ready

# 2. Query metrics written to Node 1 directly from Node 2
curl -sG 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'

# 3. Verify tenant isolation (another RouteKey sees zero samples)
curl -sG 'http://localhost:9202/r/other-tenant/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'

# 4. Keep Node 3 offline until the two survivors serve the query, then rejoin its original disk.
docker compose stop -t 0 hourwing-3
curl -fsSG --retry 10 --retry-delay 2 'http://localhost:9202/r/quickstart/api/v1/query' \
  --data-urlencode 'query=sum(hourwing_write_requests)'
docker compose start hourwing-3
```

Open Grafana at **http://localhost:3000** to view the pre-provisioned **Hourwing RF=2 Cluster Overview** dashboard. See [deploy/docker-compose/README.md](deploy/docker-compose/README.md) for full details.

---

## Building from Source

Requires Rust `1.88.0` (`engine/Cargo.lock` locked):

```bash
cd engine
cargo build --release --locked -p hourwing --bin hourwing
```

### Running a 3-Node Cluster Natively

Generate a 256-bit shared peer secret (`openssl rand -hex 32 > peer.key && chmod 600 peer.key`) and create `cluster.json`:

```json
{
  "cluster": "prod-tsdb",
  "tablets": 32,
  "retention_period": "30d",
  "peers": {
    "1": "10.0.1.11:9301",
    "2": "10.0.1.12:9302",
    "3": "10.0.1.13:9303"
  }
}
```

Start each node (pass `--tablet-bootstrap` only on first boot of an empty data directory):

```bash
# Storage / All-in-One node (`--role all` default, or `--role storage` for strict separation)
hourwing \
  --tablet-cluster-dir /var/lib/hourwing \
  --tablet-config /etc/hourwing/cluster.json \
  --tablet-peer-key-file /etc/hourwing/peer.key \
  --tablet-node 1 \
  --role storage \
  --self-monitoring \
  --listen 0.0.0.0:9201 \
  --tablet-bootstrap

# Optional stateless compute/query gateway (zero disk, zero node ID, scale horizontally)
hourwing \
  --role gateway \
  --tablet-config /etc/hourwing/cluster.json \
  --tablet-peer-key-file /etc/hourwing/peer.key \
  --self-monitoring \
  --listen 0.0.0.0:9200

# Inspect live cluster health, Raft leader, RF=2 tablets, and self-monitoring policy
hourwing status --url http://127.0.0.1:9200
```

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

## Repository Layout

- `engine/`: Rust workspace (12 crates: `hourwing` CLI, `hourwing-cluster`, `hourwing-tablet-store`, `hourwing-tablet-contract`, `hourwing-promql`, `hourwing-pacifica`, `hourwing-router`, `hourwing-faultfs`, `hourwing-engine`, `hourwing-encoding`, `hourwing-remote`, `hourwing-loadgen`).
- `deploy/docker-compose/`: One-command 3-node RF=2 cluster + Prometheus + Grafana quickstart.
- `specs/tla/`: TLA+ formal specification and TLC verification runner for the tablet replication protocol.
- `bench/`: Repeatable benchmark harnesses and product-path comparison scripts.
- `docs/`: Architecture decisions (`D1–D12`), gates, evidence summaries, and roadmap.

---

## Contributing & Security

- Read [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request.
- Report security issues privately per [SECURITY.md](SECURITY.md).
- Licensed under the [Apache License 2.0](LICENSE).
