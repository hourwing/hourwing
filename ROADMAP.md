# Hourwing Product Roadmap

Hourwing is developed in milestone phases governed by verifiable engineering gates rather than calendar estimates. Each gate has explicit pass/fail criteria and machine-readable verification records tracked in [`docs/gates.json`](docs/gates.json) and [`docs/evidence/`](docs/evidence/).

---

## Current Milestone: M1 — 10M-Series Distributed Tablet Core

M1 delivers the unified single-binary distributed tablet architecture (embedded OpenRaft control plane + PacificA RF=2 dual-disk `fdatasync` replication + `RouteKey` multi-tenant isolation + Prometheus 3.16.0 PromQL compatibility).

| Gate | Scope | Status | Evidence |
| --- | --- | --- | --- |
| **M1-G0** | Architecture decisions `D1–D12` and `RouteKey` multi-tenant isolation spec | **Passed** | [`docs/gates.json`](docs/gates.json) |
| **M1-G1** | Tablet storage engine contract (`hourwing-tablet-contract`, 0 Clippy warnings) | **Passed** | [`docs/evidence/2026-11-30-m1-g1-g2-acceptance.md`](docs/evidence/2026-11-30-m1-g1-g2-acceptance.md) |
| **M1-G2** | TLA+ protocol specification and bounded TLC exhaustive BFS + 6 anti-vacuity mutations | **Passed** | [`specs/tla/README.md`](specs/tla/README.md) |
| **M1-G3** | Node-level shared group-commit WAL microbenchmark (16 & 32 tablets, Linux; measured on the removed legacy engine, tool in Git history at `29416b9`) | **Passed** | [`docs/evidence/2026-12-01-m1-g3-shared-wal-bench.md`](docs/evidence/2026-12-01-m1-g3-shared-wal-bench.md) |
| **M1-G4** | Single-tablet deterministic fault simulation (`hourwing-pacifica`, 1,000 seeds, 0 violations) | **Passed** | [`docs/evidence/2026-12-01-m1-g4-pacifica-sim-acceptance.md`](docs/evidence/2026-12-01-m1-g4-pacifica-sim-acceptance.md) |
| **M1-G5** | Multi-tablet single-node store (`hourwing-tablet-store`: FaultFs/CrashFs + zero cross-scope reads) | **Passed** | [`docs/evidence/2026-12-01-m1-g5-tablet-store-acceptance.md`](docs/evidence/2026-12-01-m1-g5-tablet-store-acceptance.md) |
| **M1-G6** | Three-node simulation & control plane: PromQL `2,434/2,434` (`G6-1`), 6-round adversarial review (`G6-2`), 23,000-seed / 820k-step matrix with 0 violations (`G6-3`) | **Passed** | [`docs/gates.json`](docs/gates.json) |
| **M1-P1** | Single-node 10M-series scale & allocator probe on the removed legacy engine (`jemalloc` reduces peak RSS by 28.4–29.7%, enabled as Linux default); the product engine is not yet measured at 10M series | **Passed** | [`docs/evidence/2026-12-02-m1-p1-allocator.md`](docs/evidence/2026-12-02-m1-p1-allocator.md) |
| **M1-G7 (Preflight)** | Fixed-host 3-process 2M-series benchmark vs VictoriaMetrics `v1.158.0-cluster`, 10× tenant isolation, and 30m soak + live Retention TTL | **Measured** | [`v8 Report`](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md) · [`v9 30m Soak`](docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md) |
| **M1-G7 (Formal)** | **Three independent physical hosts / disks**, 10M active series scale comparison vs VictoriaMetrics Cluster, power-loss cold replay, and independent-host failover RTO/RPO | **Deferred** | Scheduled after the single-host backlog below closes |

---

## Deployment Topology Evolution: 3-Node Starter → Elastic N-Node Cluster

Hourwing follows a unified two-stage architecture rather than separate single-purpose topologies:

- **Stage 1 (Current — M1 Production Hardening, N=3 Storage + Elastic Gateways)**: Minimal 3-node RF=2 strong-durability storage topology with horizontally scalable stateless query gateways (`--role=gateway`). Focuses on closing core storage, query-index, security, and observability fundamentals before expanding storage topology.
- **Stage 2 (Post-M1 — Elastic N-Node Storage Cluster)**: Builds directly on the formally verified D5 5-step `Learner` whole-tablet migration protocol to support dynamic storage node scale-out (`node join`), graceful scale-in (`node drain`/`remove`), and automated RF=2 repair without downtime or acknowledged data loss.

---

## Upcoming M1 Engineering Backlog

### Core Storage, Query & Security Hardening (Pre-G7 / Production Readiness)

- [x] **Legacy Stack Removal**: Deleted the single-node `hourwing-engine` crate, its server modes (`--data-dir`, shards, RF2 successor) and their harnesses; selector parsing and the metric metadata catalog moved into `hourwing-cluster`. Removed the encode/decode self-check from non-`rate()` pushdown.
- [x] **Product-Path Label Inverted Index**: Each tablet's series directory keeps an in-memory postings index per scope, label name and value (Roaring bitmaps, about 40 heap bytes per series). PromQL selections, `/api/v1/series` and `rate()` pushdown read only its candidate series, reuse decoded part page indexes from a 64 MiB cache and decode only candidate rows. On one host (loopback 3-process RF=2 cluster, 7-query dashboard mix), p99 at 40 QPS was 34 ms at 1M series and 108 ms at 3M series. The previous build needed 338 ms and 1,087 ms at 2 QPS, and returned HTTP 503 for 69% of requests at 40 QPS on 1M series. Answers were byte-identical, and ingest throughput and write p99 did not change. Startup rebuilds the index from the catalog, adding about 0.3 s at 1M series and 1 s at 3M ([report](docs/evidence/2026-12-11-m1-label-index-query-latency.md)).
- [ ] **10M-Series Single-Host Query Measurement**: Repeat the query-latency benchmark at 10M series on a host with at least 64 GiB of memory. The 3M-series ingest peaked at 11.7 GiB RSS across three processes and already pushed the 48 GiB development machine into swap.
- [x] **Peer RPC Mutual TLS**: All peer RPC (Raft, replication, primary writes, reads, status) runs over TLS 1.3 with client certificates from a per-cluster CA (`hourwing cert`, `--peer-tls-dir`). A server takes the caller's identity from its certificate, so frames carry no secret or claimed sender, and gateways can call only client and status methods. `serde_json` is at 1.0.157 (`RUSTSEC-2026-0649/0650`). Over six interleaved 1M-series ingest pairs, throughput stayed within run-to-run noise of the shared-key build (1.4% lower by mean, 0.9% higher by median), and query p99 and answers did not change ([report](docs/evidence/2026-12-11-m1-peer-mtls-and-readiness.md)).
- [x] **Readiness Gate**: `/-/ready` answers 200 only once every tablet has a healthy primary holding a lease, then latches. After restarts at Raft term 2, the previous build reported ready about 9.2 seconds before writes succeeded and refused 2,203–2,316 writes in that window. The gated build reported ready within one 20 ms poll of the first successful write and refused none.
- [x] **HTTP Client Auth Defaults**: The relaxed tenant policy (anonymous reads and writes on the default scope) is served only on loopback. Without `require_route_key`, a process refuses to start on any other `--listen` address unless run with `--allow-anonymous`, which the Compose quickstart sets because its published ports bind to the host's loopback.
- [x] **OpenRaft 0.10 Migration**: The control plane runs on `openraft` 0.10.2, which removes the unmaintained `chrono` (`RUSTSEC-2026-0543`). Storage implements the 0.10 log and state-machine traits over the same durable image, reports a write complete only after it is on disk and passes openraft's storage test suite. A test opens Raft state written by a 0.9 voter (snapshot, purged log, log tail, 20 route keys) and restarts on it, and a 0.9-written 1M-series cluster restarted with the new build reached readiness as before (12.4–13.1 s against 12.1–12.9 s at term 2, no refused writes) with identical query answers. Mixed 0.9 and 0.10 clusters and downgrades are not supported, so upgrades restart every process ([report](docs/evidence/2026-12-11-m1-peer-mux-and-openraft-0.10.md)).
- [x] **Peer RPC Multiplexing (`HWPEER04`)**: Each process keeps two long-lived TLS connections per peer (Raft and control plane, data plane) and runs every call as a stream with 64 KiB interleaving, per-lane memory budgets, grants for primary-write bodies, server-side cancellation and 1-second pings. During a 1M-series ingest the cluster held at most 8 peer connections and opened no new ones once all were open, instead of opening 2,664, and spent 5.4% less CPU per sample. Over five interleaved ingest pairs on a loaded laptop, throughput was 2.4% lower by median and 3.1% by mean, lower in four pairs and equal in one. Query latency, answers and restart readiness did not change ([report](docs/evidence/2026-12-11-m1-peer-mux-and-openraft-0.10.md)).
- [ ] **Peer Certificate Revocation**: Add certificate revocation or short-lived certificates. Today a leaked key requires a new CA and a restart of every process.
- [x] **Storage Codec & Compression**: L0/L1 parts (format version 2) use lossless columnar pages: delta-of-delta timestamps, exact decimal or byte-aligned XOR floats, and the full per-sample `OriginSeq` in integer columns. `ordinal` is the occurrence rank of a point within its sub-batch, so its column is omitted unless the batch rewrote a point. On a synthetic probe (960k samples, remote-write batching, bit-exact roundtrip), whole L1 part files went from 3.1–8.0 to 1.2–2.8 bytes/sample. A range-only origin would save another 0.01–0.5 B/sample on the remote-write models, and up to 1.0 when sequence steps are random. It stays out of scope because it cannot resolve cross-tier LWW or serve per-sample `seq_range` slice exports.
- [ ] **Product-Path Disk Bytes/Sample**: Report on-disk bytes/sample (parts, WAL, catalog) from the product-path benchmarks on real scrape data, not only the synthetic probe.
- [ ] **Structured Logging & Release Hygiene**: Wire `tracing` across storage, HTTP, and embedded OpenRaft (eliminating dropped consensus logs and raw `eprintln!`), add fuzz targets for untrusted inputs (Remote Write protobuf/Snappy, PromQL), and publish prebuilt release binaries / container images for fast quickstart.

### Validation, Multi-Tenancy & Operations

- [ ] **Dedicated-Group Tenant Promotion (`Shared` → `Dedicated`)**: The control plane and router already implement `promote_scope_to_dedicated` and seamless `T_switch` cutover without blocking writes or migrating historical blocks. Remaining work:
  1. Add an explicit operator entry point (`hourwing scope promote <route_key>` CLI and admin HTTP endpoint) to allocate a dedicated tablet group for high-volume tenants on demand.
  2. Add an optional automated promotion controller on the control-plane leader (configurable active-series threshold, hysteresis window, cluster headroom checks, or recommend-and-confirm mode).
- [ ] **Expanded PromQL Range & Operator Benchmark Suite**: Publish matched single-host and 3-host benchmarks covering `query_range`, `rate()` over multi-hour windows, vector matching, and native histogram aggregations alongside the existing 5k-series instant `sum()` isolation benchmark.
- [ ] **Backup, Restore & Rolling Upgrade Runbooks**: Ship reproducible end-to-end operator runbooks and automated verification for offline/online backup restore and rolling cluster upgrades.
- [ ] **Formal 3-Host `M1-G7` Validation (deferred until the items above close)**: Run the full product-path 10M-series ingest, long-running churn RSS, disk bytes/sample, and tenant isolation comparison against VictoriaMetrics Cluster, plus hard power-loss cold-read reconciliation against an external ACK ledger and independent-host failover timings.

---

## Post-M1 Phases (Design-Only Until M1 Closes)

### Long-Term Direction: From Durable TSDB to an AI-Era Observability Lakehouse

Hourwing intentionally wins its **v0.1–v0.2** wedge as a focused, single-binary, strong-durability Prometheus TSDB before expanding horizontally. Over the long term, the same durable tablet foundation (`OpenRaft + PacificA RF=2 WAL + RouteKey + immutable columnar parts`) is designed to evolve into a unified, entity-correlated observability substrate suited for both human operators and AI/SRE agents:

1. **Keep the Hot Path Fast and Self-Contained**: Real-time ingestion and alerting stay on local NVMe RF=2 WAL/L0/L1 with zero external write-path dependencies (no mandatory Kafka or object store on the write ACK path).
2. **Tier Cold Data to Object Storage (COS / S3)**: As immutable L1/L2 parts seal, asynchronously offload cold segments to S3-compatible / Tencent COS object storage with local NVMe read caching and open columnar formats (Parquet / Iceberg-compatible) to eliminate local-SSD long-term retention cost.
3. **Push Broad Signals & Entity Correlation Down to Storage**: Instead of forcing AIOps agents and operators to stitch fragmented silos (Prometheus + Loki + Tempo + CMDB) at the query layer, unify metrics, logs, traces, and change events on the same durable WAL/COS engine and anchor them on a first-class **temporal entity graph** so bounded cross-signal context can be retrieved directly from storage.

| Phase | Entry Condition | Scope | Out of Scope / Guardrails |
| --- | --- | --- | --- |
| **M1.5 — Elastic N-Node Storage & Fail-Closed Auto-Repair** | M1 hardened & formal 3-host `G7` passed | Decouple control-plane Raft voters (3/5) from dynamic storage node membership (`join`/`drain`/`remove`); hot-reloaded `PeerRpc` membership routing for storage and gateways; real-network D5 `Learner` tablet migration with bandwidth throttling, chunked streaming/resume, and rollback; automated RF=2 repair, disk-watermark protection, and fast node replacement so `fail-closed` remains low-friction in production; multi-host migration chaos verification. | Cross-region active-active replication. |
| **M2 — Object Storage Cold Tiering (COS / S3) & High-Cardinality Scale** | M1.5 passed | Asynchronous offload of sealed immutable parts to S3-compatible / Tencent COS object storage with local NVMe read cache and retention/tiering policies; cold-tier compaction into open columnar formats (Parquet / Iceberg-ready metadata); online dynamic tablet splitting, tiered cold-index compaction, and formal 50M–100M high-cardinality / high-churn series benchmarks against VictoriaMetrics Cluster. | Putting object storage on the synchronous hot write ACK path. |
| **M3 — Unified Observability Lakehouse (Multi-Signal Storage)** | M2 passed & stable `RouteKey` + COS boundaries | Extend the shared durable WAL, `RouteKey` isolation, and COS/Parquet lakehouse substrate to ingest and store logs, traces, exemplars (`trace_id` excluded from `SeriesID`), and operational events alongside metrics; expose PromQL for real-time metrics together with SQL / Arrow interfaces for historical lakehouse analytics; enforce strict per-tenant isolation and bounded fanout budgets so cross-signal load causes `≤ 5%` metric p99 impact. | Unbounded cross-signal full scans; weakening hot-path metric isolation. |
| **M4 — Native Temporal Entity Graph & AI-Ready Context Queries** | M3 passed | First-class time-bounded entity and relationship tables (`[valid_from, valid_until)` half-open validity intervals) anchoring metrics, logs, traces, and change events on canonical `entity_id`s without inflating Prometheus metric cardinality; bounded multi-hop topology + multi-signal context queries (with depth, fanout, cycle caps, and per-lookup tenant checks) plus structured agent / MCP-friendly retrieval interfaces for AI-assisted root-cause analysis. | Unverified black-box causal claims baked into the storage layer (the engine supplies deterministic, bounded, auditable evidence). |

See the [Tablet engine contract](docs/design-proposals/tablet-engine-contract.md), the [cluster architecture decisions](docs/design-proposals/cluster-architecture-decisions.md), the [entity correlation & open-collector design proposal](docs/design-proposals/entity-correlation-and-open-collectors.md), and [`engine/README.md`](engine/README.md) for the storage and long-term architecture, and [`CHANGELOG.md`](CHANGELOG.md) for shipped capabilities.
