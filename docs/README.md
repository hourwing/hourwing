# Hourwing Documentation

## Start Here

- **[Overview and quickstart](../README.md)** ([简体中文](../README.zh-CN.md)) — single-node and cluster setup, Prometheus integration and measured results.
- **[能力选型与技术权衡](capability-selection.zh-CN.html)** — Hourwing and VictoriaMetrics under high cardinality and series churn, with an interactive example and benchmark caveats (中文). Open the HTML file locally in a browser. The file is self-contained and editable without a build step.
- **[Configuration reference](configuration.md)** — CLI flags, `cluster.json`, Bearer RBAC, cardinality quotas, `RouteKey` routing and Docker variables.
- **[Docker Compose quickstart](../deploy/docker-compose/README.md)** (includes the local native console at `http://localhost:18381/console/` and Grafana) and **[Helm chart](../deploy/helm/hourwing/README.md)** ([kind test](../deploy/helm/test/README.md)).
- **[Product progress](https://hourwing.com/roadmap/?lang=en)** ([中文](https://hourwing.com/roadmap/?lang=zh)) · **[Shared-cluster comparison (2026-12-30)](https://hourwing.com/?lang=en#cluster-comparison)** ([中文](https://hourwing.com/?lang=zh#cluster-comparison)) · [Release criteria](../ROADMAP.md#releases) · **[Product design (中文)](product-design.md)** · **[Changelog](../CHANGELOG.md)** · **[Compatibility policy](compatibility.md)** · **[Alerting guide](alerting.md)** · **[Online backup](online-backup.md)** · **[Offline backup](offline-backup.md)** · **[Glossary](GLOSSARY.md)**

## Design

| Topic | Document |
| --- | --- |
| Engine architecture and durability choices | [ingestion-and-durability](design-proposals/ingestion-and-durability.md) |
| High cardinality under a memory budget | [high-cardinality](design-proposals/high-cardinality.md) |
| Distributed query execution | [distributed-query-execution](design-proposals/distributed-query-execution.md) · [promql-execution](design-proposals/promql-execution.md) |
| Availability and workload isolation | [availability-and-workload-isolation](design-proposals/availability-and-workload-isolation.md) · [interim-wal-replicas](design-proposals/interim-wal-replicas.md) |
| Upgrades | [rolling-upgrades](design-proposals/rolling-upgrades.md) |
| Single node, OTLP and exemplars | [single-node-mode](design-proposals/single-node-mode.md) · [otlp-and-exemplars](design-proposals/otlp-and-exemplars.md) |
| Storage contract and architecture decisions (Chinese) | [tablet-engine-contract](design-proposals/tablet-engine-contract.md) · [cluster-architecture-decisions](design-proposals/cluster-architecture-decisions.md) |
| Entities, events, logs and traces (post-M1) | [entity-correlation-and-open-collectors](design-proposals/entity-correlation-and-open-collectors.md) |
| Formal verification and conformance | [TLA+ specs](../specs/tla/README.md) · [PromQL 3.16.0 replay](../engine/bench/promql/README.md) · [fuzz targets](../engine/fuzz/README.md) |
| Developer guide | [`engine/README.md`](../engine/README.md) · [product-path benchmarks](../bench/product-path/README.md) |

## Evidence

The [gate ledger](gates.json) records formal verdicts. The 2026-12-30 shared Linux Kubernetes comparison (five worker nodes: three storage, one frontend, one load generator; RF=2; 200,000 active series, client-paced at 20,000 samples/s; unranked overall, with paced writes, write latency, native `rate()` and CPU unranked) is published separately from the dated single-host and local-cluster reports below; neither substitutes for the independent-host `M1-G7` / `M1-G8` gates in [ROADMAP.md](../ROADMAP.md#independent-host-validation). Use the [reports](evidence/) below to check the tested revision, environment, workload and limitations for each historical result.

| Topic | Report / Record |
| --- | --- |
| Shared Linux Kubernetes cluster vs VictoriaMetrics (2026-12-30, `6ac49a7c` vs `v1.159.0-cluster`, 5 worker nodes, 3 storage, RF=2, 200,000 active series at 20,000 samples/s client-paced, unranked) | [Shared-cluster comparison](https://hourwing.com/?lang=en#cluster-comparison) · [中文](https://hourwing.com/?lang=zh#cluster-comparison) |
| 10M active series, 10× history and new-series rate | [Product-engine audit and paired runs](evidence/2026-12-18-w1-churn-baseline.md) · [receipts](evidence/2026-12-18-w1-churn-baseline.json) · [reproduce](../bench/product-path/README.md#fixed-hot-set-and-changing-history) |
| Backfill and sustained churn | [replica memory](evidence/2026-12-16-replica-memory.md) · [write residency](evidence/2026-12-15-write-residency.md) · [long history (144 rounds)](evidence/2026-12-13-long-history.md) |
| Cardinality & churn governance | [W8 churn governance](evidence/2026-12-20-w8-churn-governance.md) · [receipts](evidence/2026-12-20-w8-churn-governance.json) |
| Write path, catalog and 2M-series capacity | [engine performance and catalog](evidence/2026-12-15-engine-performance-and-catalog.md) |
| Disk bytes per sample & catalog vs VictoriaMetrics | [product-path disk bytes & W2c](evidence/2026-12-13-product-path-disk-bytes.md) · [receipts](evidence/2026-12-13-product-path-disk-bytes.json) |
| Distributed query execution & churn alerts | [W3 churn alerts](evidence/2026-12-20-w3-churn-alerts.md) · [storage windows](evidence/2026-12-16-storage-windows.md) · [node windows](evidence/2026-12-16-node-windows.md) · [paged extrema](evidence/2026-12-16-paged-extrema.md) |
| Tenant & product isolation | [W5 storage scheduler & isolation](evidence/2026-12-20-w5-tenant-isolation.md) |
| PromQL compatibility | [PromQL P0 (dual mode)](evidence/2026-12-15-promql-p0.md) · [receipts](evidence/2026-12-15-promql-p0.json) |
| Failures & recovery under load (one host) | [rolling upgrade & W6 recovery](evidence/2026-12-13-rolling-upgrade.md) · [single-host failure gate](evidence/2026-12-13-single-host-failure-gate.md) · [planned return](evidence/2026-12-13-planned-return.md) |
| Online expansion | [online scale](evidence/2026-12-12-online-scale.md) · [Helm on kind](evidence/2026-12-12-helm-elasticity-on-kind.md) |
| Earlier VictoriaMetrics comparisons | [v8 ingest and isolation](evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md) · [v9 soak](evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md) |

New results update the existing report for a topic. A new report is added only when a roadmap item closes or a gate is judged.

## History

The [November 21 snapshot](validation-snapshot.json), [reviews](reviews/) and older [evidence](evidence/) describe specific revisions. The removed single-node engine, its design notes and harnesses remain at commit [`29416b9`](https://github.com/hourwing/hourwing/tree/29416b9111746173f263aa857f0b48970889c520).
