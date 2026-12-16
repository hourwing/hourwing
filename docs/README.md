# Hourwing Documentation

Welcome to the Hourwing documentation index. Core user-facing documentation, configuration references, verification specs, and latest benchmark reports are **English-First**.

## Start Here

- **[Project Overview & Quickstart](../README.md)** ([简体中文](../README.zh-CN.md)) — High-cardinality workloads, single-node and cluster setup, Prometheus integration and measured results.
- **[Configuration Reference](configuration.md)** — Complete CLI flags, `cluster.json` manifest schema (immutable disk identity vs restart-mutable policies), strict Bearer RBAC (`tokens.json`), cardinality quotas, `RouteKey` routing, and Docker environment variables.
- **[3-Node Docker Compose Quickstart](../deploy/docker-compose/README.md)** — Local RF=2 cluster + stateless gateway + Prometheus + Grafana walkthrough and failover test.
- **[Helm Chart](../deploy/helm/hourwing/README.md)** — Storage StatefulSet, optional gateways, peer DNS names, online storage additions and upgrades on Kubernetes. The [kind test](../deploy/helm/test/README.md) runs the chart on one machine.
- **[Product Roadmap](../ROADMAP.md)** · **[Product Design (中文)](product-design.md)** · **[Changelog](../CHANGELOG.md)** — Deployment modes, current M1 gates, long-term direction and shipped features.
- [Offline backup and restore](offline-backup.md) for a stopped, locally managed cluster. The archive includes private keys.

## Architecture & Formal Verification

- **[Engine architecture and durability choices](design-proposals/ingestion-and-durability.md)** — Shared engine, high cardinality, product isolation and adaptive placement. Distinguishes current local WAL guarantees from proposed cluster RF choices and remote WAL research.
- **[High cardinality under a memory budget](design-proposals/high-cardinality.md)** — Growing history, active working sets, reuse of local index numbers and range-limited query work. Includes the current paging and identity guarantees.
- **[PromQL range execution](design-proposals/promql-execution.md)** — M1 P0 design for aggregation inside larger expressions, overlapping windows, query budgets and differential tests. Includes the P1 storage and cache plan.
- **[High availability and workload isolation](design-proposals/availability-and-workload-isolation.md)** — M1 P0 proposal for failure recovery, slow disks, separate ingest and query roles, resource scheduling inside storage and mixed-load experiments.
- **[Engine Developer Guide (`engine/README.md`)](../engine/README.md)** — Crate map, build and test commands, local three-process cluster, and PromQL conformance replay.
- **[Fuzz Targets](../engine/fuzz/README.md)** — Coverage-guided fuzzing of the inputs clients control (Remote Write 1.0 and 2.0, remote read, PromQL) with cargo-fuzz, how to reproduce a failing input, and the scheduled workflow.
- **[Tablet Engine Contract](design-proposals/tablet-engine-contract.md)** and **[Cluster Architecture Decisions (D1–D12)](design-proposals/cluster-architecture-decisions.md)** — Storage contract, replication protocol, and architecture rationale (Chinese).
- **[Temporal Entity Correlation & Open-Collector Design Proposal](design-proposals/entity-correlation-and-open-collectors.md)** — Post-M1 proposal for historical relationships across software and physical assets, time-based joins, native events, logs and traces, and profile research.
- **[Interim WAL Replicas & Streaming Backfill](design-proposals/interim-wal-replicas.md)** — M1 availability design, implemented: writes stay on two disks while a node is down, a returning node catches up without copying history, and backfill streams without freezing writes.
- **[Rolling Upgrades](design-proposals/rolling-upgrades.md)** — Per-connection peer protocol negotiation and the replicated cluster version: when the leader may raise it, what each build refuses, and the TLA+ model `ClusterVersion.tla`.
- **[Single-Node Mode](design-proposals/single-node-mode.md)** — One storage process with one replica on the same engine: what selects it, how the write path counts one local `fdatasync` as durable, and the guards that keep a cluster at two replicas.
- **[OTLP Metrics and Exemplars](design-proposals/otlp-and-exemplars.md)** — How OTLP metrics get Prometheus 3's names and take the remote write path, which points come back as a partial success, and how accepted exemplars persist alongside samples in the tablet WAL and on-disk parts.
- **[Compatibility and Upgrade Policy](compatibility.md)** — What each release promises about the next and previous ones: wire protocol, on-disk formats, HTTP API, configuration and downgrades.
- **[TLA+ Formal Specification & TLC Model Checking](../specs/tla/README.md)** — `PacificATablet.tla` with 10 core safety invariants (`Inv1`–`Inv10`), `ClusterVersion.tla` for rolling upgrades, exhaustive BFS state counts, 18 anti-vacuity mutation checks and reachability probes.
- **[PromQL 3.16.0 conformance](../engine/bench/promql/README.md)** — Distributed replay instructions for all 2,434 directives. The [standalone report](../engine/bench/promql/compatibility.md) covers the retired engine.

## Benchmarks & Machine-Readable Evidence

- [Retiring sealed label generations](evidence/2026-12-15-label-pages.md) and [measurements](evidence/2026-12-15-label-pages.json). Compare heap use, resident memory, scratch space and lookups as history grows.
- [Activity blocks and cold history](evidence/2026-12-15-history-memory.md) and [measurements](evidence/2026-12-15-history-memory.json). Separate backfill from recent churn and compare memory during and after writes.
- [Resident memory during continuous writes](evidence/2026-12-15-write-residency.md) and [RSS traces](evidence/2026-12-15-write-residency.json). Measure how cold index reads affect memory, throughput and write latency as the retained history grows.
- [Single-node and replicated backfill](evidence/2026-12-16-replica-memory.md) and [measurements](evidence/2026-12-16-replica-memory.json). Compare continuous write RSS at a fixed active count and check both copies on a local three-process cluster.
- [Local index generations and narrow reads](evidence/2026-12-15-index-generations.md) and [measurements](evidence/2026-12-15-index-generations.json). Two ordinal rollovers, lookup costs and the decision to skip a broad candidate list.
- [Short label postings under churn](evidence/2026-12-15-label-churn.md) and [measurements](evidence/2026-12-15-label-churn.json). Single-tablet fixed and rotating identities, exact lookups and intersections. Includes the incomplete cluster controls.

- [PromQL P0 results](evidence/2026-12-15-promql-p0.md) and [measurement record](evidence/2026-12-15-promql-p0.json). The 3.16.0 replay, paired single-node and local cluster comparisons, and write latency during long queries.
- [PromQL compatibility and paired range queries](evidence/2026-12-15-promql-compat.md) and [case IDs and counters](evidence/2026-12-15-promql-compat.json). Separate single-node and local cluster comparisons against Prometheus 3.15 with `promql-compat`. The 3.16.0 conformance replay remains the G6-1 requirement.
- [Shared WAL, catalog and fixed-host capacity](evidence/2026-12-15-engine-performance-and-catalog.md) and [receipts](evidence/2026-12-15-engine-performance-and-catalog.json). The product engine passed 11 of 12 M1-G3 checks. Both timed waves at two million series missed their deadlines.

- [Twelve-minute history baseline](evidence/2026-12-13-long-history.md) and [receipts](evidence/2026-12-13-long-history.json). Both 144-round runs hit the host pressure guard during verification. New cold IDs exceeded the RSS band.

- [Replica handoff, fixed and growing history](evidence/2026-12-13-handoff-and-memory.md) and [receipts](evidence/2026-12-13-handoff-and-memory.json). Includes the five passing short memory checks, two missed capacity deadlines, crash recovery and one missed wave during expansion.

- [Fixed and growing history under paging pressure](evidence/2026-12-13-paging-pressure.md) and [receipts](evidence/2026-12-13-paging-pressure.json). Five memory checks, a 48-round low-water trend, WAL counters and two missed collection deadlines.

- [Paged series membership and label IDs](evidence/2026-12-13-index-residency.md) and [receipts](evidence/2026-12-13-index-residency.json). Includes all four churn results, an interrupted run and a full two-million-series repeat.

- [Longer history and low-rate maintenance](evidence/2026-12-13-maintenance.md) and [receipts](evidence/2026-12-13-maintenance.json). Includes on-disk file counts, a 48-round memory miss and a two-million-series deadline miss.
- [Cold history under a 256 MiB node target](evidence/2026-12-13-history-budget.md) and [receipts](evidence/2026-12-13-history-budget.json). Includes two finite churn checks and a failed five-second deadline check at two million active series.

- [Long planned leader stops, rolling restarts and crash retries](evidence/2026-12-13-planned-return.md) and [receipts](evidence/2026-12-13-planned-return.json). A 20-second stop under writes, three sequential ten-second stops and two passes of identical retries after a forced exit.

- [Local memory pressure, online joins, replica reuse and offline restore](evidence/2026-12-13-local-pressure.md) and [receipts](evidence/2026-12-13-local-pressure.json). The one-million-ID short run met the scrape deadlines. Two million missed both deadlines. Both label-rotation workloads exceeded the RSS band.

- [Rolling upgrade gate](evidence/2026-12-13-rolling-upgrade.md) and [receipts](evidence/2026-12-13-rolling-upgrade.json). Since the planned-leader-stop fix, rolling restarts with one- and ten-second outages refuse no write; an upgrade between two development snapshots still refuses writes for up to 4.3 s. The gate runs before every release.

- [Structured logs and fuzzing](evidence/2026-12-13-structured-logs-and-fuzzing.md). What the logs show around a planned leader stop with the default filter, the noise that remains, and the first runs of the Remote Write, remote read and PromQL fuzz targets.

- [Single-host failure gate](evidence/2026-12-13-single-host-failure-gate.md) and [receipts](evidence/2026-12-13-single-host-failure-gate.json). Power cuts of every disk and of one disk with cold replay, network partitions and a slow disk on a Linux host, checked against an external ledger; includes the election after a healed partition and the cluster-wide slowdown from one slow disk.

- [Initial M1-G3 measurement on the product engine](evidence/2026-12-13-m1-g3-product-engine.md) and [receipts](evidence/2026-12-13-m1-g3-product-engine.json). The shared WAL microbenchmark through the storage pool's write path: 16 and 32 tablets miss the gate against one tablet, with the CPU cost per tablet under the pool lock.

- [Single-node mode](evidence/2026-12-13-single-node-mode.md) and [receipts](evidence/2026-12-13-single-node-mode.json). Crashes and a planned restart under continuous writes, the acknowledgement ledger and the refusal of a lost disk.
- [OTLP metrics and exemplars](evidence/2026-12-13-otlp-and-exemplars.md) and [receipts](evidence/2026-12-13-otlp-and-exemplars.json). The same OTLP and Remote Write requests sent to Prometheus 3.17 and Hourwing, the series, samples and exemplars each stored, the samples of an OpenTelemetry Collector exporting to both, two converter crashes the fuzz target found, and exemplars that survive a replica crash.
- [Peer certificate revocation](evidence/2026-12-13-certificate-revocation.md) and [receipts](evidence/2026-12-13-certificate-revocation.json). A gateway and then a storage node revoked while six writers continue: when each process applied the list, which connections closed, the writes refused per entry point, the failover without the revoked node and the replacement identities.
- [Product-path disk bytes per sample](evidence/2026-12-13-product-path-disk-bytes.md) and [receipts](evidence/2026-12-13-product-path-disk-bytes.json). The same four hours of real scrape data in Hourwing and a VictoriaMetrics cluster, both with two copies: bytes per sample by category and over time, and an earlier run whose 104,581 small files failed the final read.

- [Recovery, catalog I/O and capacity under dashboard traffic](evidence/2026-12-12-recovery-and-capacity.md) · [Measurements](evidence/2026-12-12-recovery-and-capacity.json). Includes failed deadlines and the host's resource stop.

- **[Earlier expansion run with fixed counters](evidence/2026-12-12-release-expansion.md)** · [Raw measurements](evidence/2026-12-12-release-expansion.json). Includes the source revision, per-stage request latencies, five-second deadlines, verified history and RF=2 replica positions for the three-to-six-node run.

### Earlier, revision-specific experiments

- **[Memory targets with hot and historical traffic](evidence/2026-12-12-memory-tiers.md)** — Compare full indexes, cached postings and time-index scans, including a restart and raw sample audit.

- **[Online expansion under mixed load](evidence/2026-12-12-online-scale.md)** — In-place joins, per-stage latencies, placement and raw sample reconciliation on one host.
- **[Five-second scrape latency during expansion](evidence/2026-12-12-online-scale-latency.md)** — Paired load tests, deadline misses and per-replica checks during live additions.

- **[Mixed reads and writes on fixed layouts](evidence/2026-12-12-mixed-scale.md)** — A 200,000-series hot metric, three vs six local processes, RF=2 checkpoint reconciliation and limits on capacity claims.
- **[v8 Benchmark Report (2M-Series Ingest & 10× Tenant Isolation)](evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md)** — Three-round interleaved comparison against VictoriaMetrics `v1.158.0-cluster`, prefilled 5m instant `sum()` isolation, preflight fault recovery, and SHA-256 receipts.
- **[v9 30-Minute Soak & Live Retention TTL Report](evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md)** — Continuous 30-minute mixed workload with 15-minute Retention TTL, `SIGTERM`/`SIGKILL` recovery, exact ledger reconciliation, and mutually exclusive error accounting.
- **[Label Inverted Index Query Latency Report](evidence/2026-12-11-m1-label-index-query-latency.md)** — Fixed-rate dashboard PromQL mix at 1M and 3M series on a single-host 3-process cluster, before/after A/B with identical answer hashes, ingest A/B, memory and startup cost.
- **[Peer Mutual TLS & Readiness Gate Report](evidence/2026-12-11-m1-peer-mtls-and-readiness.md)** — Certificate-bound peer RPC checks, shared-key vs TLS ingest and query A/B, and write availability around `/-/ready` after restarts.
- **[Peer RPC Multiplexing & OpenRaft 0.10 Report](evidence/2026-12-11-m1-peer-mux-and-openraft-0.10.md)** — Peer connection counts, ingest A/B with CPU per sample, query and restart A/B, and the upgrade from 0.9 Raft state.
- **[Leader Change Availability Report](evidence/2026-12-11-m1-leader-change-availability.md)** — Write availability while the control-plane leader or another node stops and restarts, before/after A/B, and 1M-series restart readiness.
- **[Interim WAL Replicas Report](evidence/2026-12-12-m1-interim-wal-replicas.md)** — Planned stops, crashes and long outages against the removed whole-tablet rebuild, TLA+ results and what remains.
- **[Leader-Node Crash Failover Report](evidence/2026-12-12-m1-leader-crash-failover.md)** — Election reports and storage-node presence, TLA+ results, and write availability when the control-plane leader's node crashes, before/after A/B with planned-stop and follower regressions.
- **[Version Negotiation Report](evidence/2026-12-12-m1-version-negotiation.md)** — Peer protocol negotiation and the cluster version: TLA+ results, a three-process rolling upgrade with rollback, and failover A/B against the previous build.
- **[Helm Chart Elasticity on kind](evidence/2026-12-12-helm-elasticity-on-kind.md)** · [Receipts](evidence/2026-12-12-helm-elasticity-on-kind.json) — Pod deletion with a new IP, process kills, a frozen Kubernetes node, growth from three to six storage nodes, more gateways and a rolling restart under continuous writes, with read-back of every acknowledged sample and placement after each step.
- **[Product-Path Benchmark Harness](../bench/product-path/README.md)** — Repeatable scripts for 2M-series baselines, isolation probes, `soak_30m.py`, query latency and restart readiness.
- **[Gate Definitions & Receipts (`docs/gates.json`)](gates.json)** — Machine-readable English verification ledger for all milestone gates.

## Historical Engineering Archive

Use the [glossary](GLOSSARY.md) for terminology and [gate records](gates.json) for current status. The [November 21 validation snapshot](validation-snapshot.json), [reviews](reviews/) and [evidence](evidence/) describe specific revisions and test environments.

The removed single-node engine (`hourwing-engine`), its design notes (`engine/DESIGN.md`, `engine/DESIGN-REVIEW.md`), benchmark harnesses and results (`engine/bench/`), and history replay tooling (`tools/history/`, `tools/powerloss/`) remain available at commit [`29416b9`](https://github.com/hourwing/hourwing/tree/29416b9111746173f263aa857f0b48970889c520). Evidence reports that link to those paths resolve at that commit.
