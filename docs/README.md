# Hourwing Documentation

Welcome to the Hourwing documentation index. Core user-facing documentation, configuration references, verification specs, and latest benchmark reports are **English-First**.

## Start Here

- **[Project Overview & Quickstart](../README.md)** ([简体中文](../README.zh-CN.md)) — Durability contract, measured single-host highlights, 30-second Docker Compose evaluation, and HTTP API summary.
- **[Configuration Reference](configuration.md)** — Complete CLI flags, `cluster.json` manifest schema (immutable disk identity vs restart-mutable policies), strict Bearer RBAC (`tokens.json`), cardinality quotas, `RouteKey` routing, and Docker environment variables.
- **[3-Node Docker Compose Quickstart](../deploy/docker-compose/README.md)** — Local RF=2 cluster + stateless gateway + Prometheus + Grafana walkthrough and failover test.
- **[Product Roadmap](../ROADMAP.md)** & **[Changelog](../CHANGELOG.md)** — Milestone gates (`M1-G0` through `M1-G7`), upcoming backlog, and shipped features.

## Architecture & Formal Verification

- **[Engine Design (`engine/DESIGN.md`)](../engine/DESIGN.md)** — Storage engine internals, WAL group commit, columnar encoding, generational head, and replication hooks.
- **[Engine Developer Guide (`engine/README.md`)](../engine/README.md)** — Crate map, PromQL API details, Remote Write 1.0/2.0, Remote Read, and regression test commands.
- **[TLA+ Formal Specification & TLC Model Checking](../specs/tla/README.md)** — `PacificATablet.tla`, 10 core safety invariants (`Inv1`–`Inv10`), exhaustive BFS state counts, and 6 anti-vacuity mutation checks.
- **[PromQL 3.16.0 Compatibility Report](../engine/bench/promql/compatibility.md)** — Upstream evaluation corpus methodology and reproduction instructions (`2,434/2,434`, 0 skipped).

## Benchmarks & Machine-Readable Evidence

- **[v8 Benchmark Report (2M-Series Ingest & 10× Tenant Isolation)](evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md)** — Three-round interleaved comparison against VictoriaMetrics `v1.158.0-cluster`, prefilled 5m instant `sum()` isolation, preflight fault recovery, and SHA-256 receipts.
- **[v9 30-Minute Soak & Live Retention TTL Report](evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md)** — Continuous 30-minute mixed workload with 15-minute Retention TTL, `SIGTERM`/`SIGKILL` recovery, exact ledger reconciliation, and mutually exclusive error accounting.
- **[Product-Path Benchmark Harness](../bench/product-path/README.md)** — Repeatable scripts for 2M-series baselines, isolation probes, and `soak_30m.py`.
- **[Gate Definitions & Receipts (`docs/gates.json`)](gates.json)** — Machine-readable English verification ledger for all milestone gates.

## Historical Engineering Archive

Earlier internal design proposals (`docs/design-proposals/`), glossary (`docs/GLOSSARY.md`), independent review logs (`docs/reviews/`), and milestone build receipts (`docs/evidence/2026-11-*` through `2026-12-07-*`) are preserved in their original Chinese alongside machine-readable English JSON summaries in [`docs/gates.json`](gates.json) for full audit traceability.
