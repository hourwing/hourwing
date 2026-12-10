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
| **M1-G3** | Node-level shared group-commit WAL microbenchmark (16 & 32 tablets, Linux) | **Passed** | [`docs/evidence/2026-12-01-m1-g3-shared-wal-bench.md`](docs/evidence/2026-12-01-m1-g3-shared-wal-bench.md) |
| **M1-G4** | Single-tablet deterministic fault simulation (`hourwing-pacifica`, 1,000 seeds, 0 violations) | **Passed** | [`docs/evidence/2026-12-01-m1-g4-pacifica-sim-acceptance.md`](docs/evidence/2026-12-01-m1-g4-pacifica-sim-acceptance.md) |
| **M1-G5** | Multi-tablet single-node store (`hourwing-tablet-store`: FaultFs/CrashFs + zero cross-scope reads) | **Passed** | [`docs/evidence/2026-12-01-m1-g5-tablet-store-acceptance.md`](docs/evidence/2026-12-01-m1-g5-tablet-store-acceptance.md) |
| **M1-G6** | Three-node simulation & control plane: PromQL `2,434/2,434` (`G6-1`), 6-round adversarial review (`G6-2`), 23,000-seed / 820k-step matrix with 0 violations (`G6-3`) | **Passed** | [`docs/gates.json`](docs/gates.json) |
| **M1-P1** | Single-node 10M-series scale & allocator probe (`jemalloc` reduces peak RSS by 28.4–29.7%, enabled as Linux default) | **Passed** | [`docs/evidence/2026-12-02-m1-p1-allocator.md`](docs/evidence/2026-12-02-m1-p1-allocator.md) |
| **M1-G7 (Preflight)** | Fixed-host 3-process 2M-series benchmark vs VictoriaMetrics `v1.158.0-cluster`, 10× tenant isolation, and 30m soak + live Retention TTL | **Measured** | [`v8 Report`](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md) · [`v9 30m Soak`](docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md) |
| **M1-G7 (Formal)** | **Three independent physical hosts / disks**, 10M active series scale comparison vs VictoriaMetrics Cluster, power-loss cold replay, and independent-host failover RTO/RPO | **Next Gate** | Pending 3-host cluster validation |

---

## Upcoming M1 Engineering Backlog

- [ ] **Formal 3-Host `M1-G7` Validation**: Run the full 10M-series ingest/churn/isolation comparison, hard machine power-loss cold-read reconciliation against an external ACK ledger, and node-replacement recovery timings across three independent physical hosts and disks.
- [ ] **Dedicated-Group Tenant Promotion (`Shared` → `Dedicated`)**: The control plane and router already implement `promote_scope_to_dedicated` and seamless `T_switch` cutover without blocking writes or migrating historical blocks. Remaining work:
  1. Add an explicit operator entry point (`hourwing scope promote <route_key>` CLI and admin HTTP endpoint) to allocate a dedicated tablet group for high-volume tenants on demand.
  2. Add an optional automated promotion controller on the control-plane leader (configurable active-series threshold, hysteresis window, cluster headroom checks, or recommend-and-confirm mode).
- [ ] **Expanded PromQL Range & Operator Benchmark Suite**: Publish matched single-host and 3-host benchmarks covering `query_range`, `rate()` over multi-hour windows, vector matching, and native histogram aggregations alongside the existing 5k-series instant `sum()` isolation benchmark.
- [ ] **Backup, Restore & Rolling Upgrade Runbooks**: Ship reproducible end-to-end operator runbooks and automated verification for offline/online backup restore and rolling cluster upgrades.

---

## Post-M1 Phases (Design-Only Until M1 Closes)

| Phase | Entry Condition | Scope | Out of Scope |
| --- | --- | --- | --- |
| **Scale (S) — 50M–100M Series & Online Tablet Split** | M1 passed | Online dynamic tablet splitting, tiered cold-index compaction, and formal 50M–100M active-series benchmarks against VictoriaMetrics Cluster. | — |
| **M2 — Bounded Cross-Signal Correlation** | M1 passed & stable `RouteKey` boundaries | Exemplar ingestion and lookup (`trace_id` excluded from `SeriesID`), federated metric → trace → log correlation with existing backends, strict per-tenant authorization and bounded fanout budgets so correlation load causes `≤ 5%` metric p99 impact. | Native trace/log storage; unbounded cross-signal table joins. |
| **M3 — Bounded Temporal Topology Queries** | M2 passed | Time-bounded entity/edge tables (`[valid_from, valid_until)` half-open validity intervals), bounded multi-hop topology + telemetry queries with cycle/depth/fanout caps and per-lookup tenant checks. | Automated causal inference from topology or time-window overlap alone. |

See [`engine/DESIGN.md`](engine/DESIGN.md) for the underlying storage architecture and prospective M2/M3 design sketches, and [`CHANGELOG.md`](CHANGELOG.md) for shipped capabilities.
