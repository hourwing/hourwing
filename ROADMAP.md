# Hourwing Product Roadmap

Hourwing is an open source time series database for high-cardinality Prometheus workloads with frequent series churn. One Rust binary runs in [single-node or cluster mode](#deployment-modes). Both accept Prometheus Remote Write and OTLP metrics and serve PromQL.

**Govern series churn with entity identity.** Most churn is the same service, machine or device appearing under new labels after a restart, rollout or rescale. Near term, Hourwing makes churn cheap and visible: retained history can grow while memory follows the active working set, query cost follows the requested scope and time range, and operators can see which product and label create new series. Long term, [entity identity](#post-m1-phases-design-only-until-m1-closes) lets queries follow a service or device across label generations and answer with the relationships that held at the time.

Distributed query execution and tenant isolation support that goal: alerts over churning data return on time, and a busy product does not slow a quiet one. Durability, PromQL compatibility and recovery are requirements, not differentiators.

Milestones advance on evidence: [gate ledger](docs/gates.json), [verification reports](docs/evidence/) and the [product design in Chinese](docs/product-design.md). Shipped changes are in [`CHANGELOG.md`](CHANGELOG.md).

## Product Promise

1. **Respect the write contract.** A [single node](docs/configuration.md#single-node-mode) syncs one local WAL. A [cluster](docs/configuration.md#5-durability--fail-closed-contract) syncs both replicas of every affected tablet. No failure or timeout lowers that requirement.
2. **Return trustworthy answers.** Preserve timestamps, tenant and product scope, and Prometheus semantics. Return a complete answer or an explicit error.
3. **Make comparisons reproducible.** State the durability contract, failure domains, hardware and offered load, and verify acknowledged data after recovery.

## Releases

- **`v0.1` Developer Preview** is cut after the single-host P0 work below closes, before the independent-host runs. It is the first compatibility baseline: later releases must support a rolling upgrade from it.
- **`v1.0`** requires the formal three-host `M1-G7`, the `M1-G8` scale-out gate on independent hosts and a published wire and on-disk [compatibility policy](docs/compatibility.md). Adding machines to a running cluster is part of `1.0`.

No release has been tagged. Unreleased changes include several that require restarting the whole cluster or re-creating data directories ([`CHANGELOG.md`](CHANGELOG.md)).

## Current Milestone — M1 Gates

| Gate | Scope | Status | Evidence |
| --- | --- | --- | --- |
| **M1-G0** | Architecture decisions `D1–D12`, `RouteKey` isolation spec | Passed | [`gates.json`](docs/gates.json) |
| **M1-G1** | Tablet storage engine contract | Passed | [report](docs/evidence/2026-11-30-m1-g1-g2-acceptance.md) |
| **M1-G2** | TLA+ specification, bounded exhaustive TLC, anti-vacuity mutations | Passed | [`specs/tla`](specs/tla/README.md) |
| **M1-G3** | Node-level shared group-commit WAL, 16 and 32 tablets on Linux | **Failed, 11 of 12.** One writer on 32 tablets reached 0.948× of one tablet against 0.95× | [report](docs/evidence/2026-12-15-engine-performance-and-catalog.md) |
| **M1-G4** | Single-tablet deterministic fault simulation, 1,000 seeds | Passed | [report](docs/evidence/2026-12-01-m1-g4-pacifica-sim-acceptance.md) |
| **M1-G5** | Multi-tablet single-node store with FaultFs/CrashFs | Passed | [report](docs/evidence/2026-12-01-m1-g5-tablet-store-acceptance.md) |
| **M1-G6** | Three-node simulation and control plane: PromQL 2,434/2,434, adversarial review, 23,000-seed matrix | Passed | [`gates.json`](docs/gates.json) |
| **M1-P1** | 10M-series single-node RF=1 probe | Measured on the removed legacy engine | [RF=1 report](docs/evidence/2026-12-02-m1-p1-allocator.md) · [Separate RF=2 product test](docs/evidence/2026-12-18-w1-churn-baseline.md) |
| **M1-G7 (Preflight)** | Fixed host, three processes, 2M series vs VictoriaMetrics `v1.158.0-cluster`, tenant isolation, 30-minute soak | Measured | [v8](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md) · [v9](docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md) |
| **M1-G7 (Formal)** | Three independent hosts: 10M active series vs VictoriaMetrics Cluster, power-loss cold replay, failover RTO/RPO | `v1.0` gate | After `v0.1` |
| **M1-G8 (Scale-Out)** | Grow a loaded cluster from three to six independent hosts one node at a time with no refused write; after each step every node within 10% of the mean primaries and active series (old and new series separately); six nodes reach ≥1.7× three-node ingest | `v1.0` gate | Local 3 → 6: [report](docs/evidence/2026-12-12-online-scale.md) |

## Upcoming M1 Engineering Backlog

Everything in this section runs on one host or as several processes on one host, and closes before `v0.1`. Correctness and recovery regressions block progress regardless of throughput. Tail-latency tuning that only shows on a shared host waits for independent hosts.

### P0 — High Cardinality and Series Churn

Track the [four design goals](docs/design-proposals/high-cardinality.md#four-design-goals) separately and compare fixed, fresh and returning IDs at the same point rate.

- [x] **10M active series on one host.** The [product-engine audit](docs/evidence/2026-12-18-w1-churn-baseline.md) verified all 20M points before and after restart and records per-process steady and peak RSS. Independent hosts remain part of `M1-G7`.
- [ ] **Win three [frozen churn benchmarks](docs/design-proposals/high-cardinality.md#frozen-single-host-churn-benchmarks-2026-12-17) against VictoriaMetrics `v1.158.0-cluster`.** At 10× retired history with fixed active load, limit growth in RSS per active series, fixed-window candidates, page reads and p99 to 10%. [Both engines met deadlines at 80k new series/s](docs/evidence/2026-12-18-w1-churn-baseline.md). RSS missed the target and query work still needs verification.
- [ ] **Bounded memory during sustained churn.** Reach an RSS plateau with fixed and rotating IDs across at least three two-hour activity windows, during replica repair and through two restarts ([churn probe](bench/product-path/churn.md)). Keep peak ingest RSS within 1.5× of steady state. Extend admission to evaluator scratch and metadata merges.
- [ ] **Bounded cost of history.** Bound [page probes into old generations](docs/design-proposals/high-cardinality.md#retiring-a-sealed-label-generation) and [work outside the requested time range](docs/design-proposals/high-cardinality.md#query-work-within-a-time-range) as retired IDs accumulate, with identical results.

Done: [short postings](docs/evidence/2026-12-15-label-churn.md), [reusable local index numbers](docs/evidence/2026-12-15-index-generations.md), [paged sealed generations](docs/evidence/2026-12-15-label-pages.md), [paged cold tails](docs/evidence/2026-12-15-history-memory.md), [bounded cold reads during backfill](docs/evidence/2026-12-15-write-residency.md), [paging on both replica roles](docs/evidence/2026-12-16-replica-memory.md), paged directory and primary lookup, a shared query buffer budget. Open evidence: the [144-round history run](docs/evidence/2026-12-13-long-history.md) exceeded its RSS band with rotating IDs.

### P0 — Cardinality Governance

Make the source and cost of churn visible and controllable per product. Build on [RouteKey scopes](docs/configuration.md#routekey-extraction-precedence) and existing cardinality quotas.

- [ ] **Cardinality sources.** Top active series and new-series rates by tenant, product, metric and label, through an API and a console page.
- [ ] **Explained limits.** Per-product quotas whose refusals name the quota and its main contributors.
- [ ] **Churn attribution.** Attribute new series in a window to the labels that changed, such as `pod` or `instance`, and to the product.
- [ ] **Verified and cheap.** Match an independent count, and cost at most 3% of write throughput when enabled.

### P0 — Sustained Ingest and Compression

- [ ] **Meet the 2M-series write deadline.** Both timed waves missed five seconds by 17–52 ms in the [latest run](docs/evidence/2026-12-15-engine-performance-and-catalog.md).
- [ ] **Pass `M1-G3`.** Profile the single-writer cost on 32 tablets and rerun all 12 checks with unchanged durability and thresholds.
- [ ] **Catalog bytes per series.** The catalog used 6.8× VictoriaMetrics' index over [four hours](docs/evidence/2026-12-13-product-path-disk-bytes.md) and grew with a flat series count. Stop the growth, then reduce it. Bound open files during concurrent reads and compaction.
- [ ] **Mixed reads and writes up to 10M series.** Publish missed deadlines, acknowledged samples/s, p99 by query shape, imbalance and memory through churn ([plan](docs/evidence/2026-12-12-mixed-scale.md)). Compare CPU per point, sync p99 and bytes per sample across encodings under churn.

### P0 — Distributed Query Execution

The [design](docs/design-proposals/distributed-query-execution.md) assigns each operator to storage or the coordinator. Before `v0.1` the scope is [alerts over churning data](docs/design-proposals/distributed-query-execution.md#where-to-compete-with-victoriametrics): the queried metric keeps receiving writes and new series while the window advances.

- [ ] **Extend bounded aggregation.** Several grouping labels, long and skewed keys, range steps and cancellation, with whole-query fallback when any tablet cannot fit its state.
- [ ] **Cover common alert rules.** Counter windows and classic bucket sums inside larger expressions. Keep unsupported subtrees on the coordinator.
- [ ] **Protect reads and writes under load.** Bound fan-out, tenant queues, scratch memory and bytes in flight. Test cancellation, skew, handoff and mixed versions.
- [ ] **Single-host targets.** Strong reductions cut peer body bytes by at least 80% against ordinary reads. Sustainable mixed-load write throughput drops by at most 5% at equal completed query work. Alerts over churning data meet freshness and deadlines.

Done: [storage windows](docs/evidence/2026-12-16-storage-windows.md) (range-query peer bodies −97%), [feedback planning](docs/evidence/2026-12-16-window-planner.md), [node-level batches](docs/evidence/2026-12-16-node-windows.md) (53,300 groups, p50 −73.5% at width 32), [paged extrema](docs/evidence/2026-12-16-paged-extrema.md) (peer bytes −85%), [verified rolling alerts on the metric being written](docs/evidence/2026-12-16-node-windows.md#rolling-alerts-on-the-metric-being-written). Gateway and storage scheduling experiments: [tail](docs/evidence/2026-12-16-window-tail.md), [read isolation](docs/evidence/2026-12-16-read-isolation.md), [storage turns](docs/evidence/2026-12-16-storage-turns.md) (reverted), [gateway turns](docs/evidence/2026-12-17-gateway-turns.md) (1 ms hold reverted; compact extrema retained).

### P0 — PromQL Range Queries and Aggregation

Both modes pass the Prometheus 3.16.0 replay (2,434/2,434) and all 539 Compliance cases ([results](docs/evidence/2026-12-15-promql-p0.md), [design](docs/design-proposals/promql-execution.md)).

- [ ] **Resolve the remaining failures.** The value-derived label in case 195 and the intermittent cluster read-lease refusal in case 1025.
- [ ] **Measure write interference at equal completed work.** Hold write arrival fixed and compare write-only with identical successful query loads, including multi-hour `rate()`, vector matching and both histogram types ([probe](bench/product-path/promql-range.py)).

### P0 — Tenant and Product Isolation

See the [workload isolation design](docs/design-proposals/availability-and-workload-isolation.md#separate-ingest-query-and-storage).

- [ ] **Tenant and product boundaries.** With [RouteKey scopes](docs/configuration.md#routekey-extraction-precedence), keep product A fixed while B adds a 10× write burst or a broad scan. Check authorization, label discovery and quotas. Report nodes contacted, absolute and relative p99, successful work, refusals and backlog for both.
- [ ] **Isolate work inside storage.** Weighted queues under fixed CPU and I/O. Reserve capacity for heartbeats, replication and WAL progress, and give checkpoints and repair minimum progress under saturation.

### P0 — Recovery Under Load

- [ ] **Recovery in the G6 matrix.** Add planned shutdown, short outage with return and long outage with backfill through the product planner. Keep planned-restart write refusals below one second for every role under sustained load.
- [ ] **Raft pre-vote** through a new peer protocol version, so a partitioned voter cannot force an election when it returns (1.5–2.5 s of refused writes today).
- [ ] **Move replicas off a slow disk.** One disk with 50 ms writes slowed every cluster write about 35-fold in the [failure gate](docs/evidence/2026-12-13-single-host-failure-gate.md). Detect a slow replica that still answers heartbeats.

Done: [leader changes without write pauses](docs/evidence/2026-12-11-m1-leader-change-availability.md), [interim WAL replicas](docs/evidence/2026-12-12-m1-interim-wal-replicas.md), streaming backfill, [leader-node crash within the bound](docs/evidence/2026-12-12-m1-leader-crash-failover.md), [restored replica counts after a return](docs/evidence/2026-12-13-planned-return.md), [rolling-upgrade gate](docs/evidence/2026-12-13-rolling-upgrade.md), [single-host power, partition and slow-disk faults](docs/evidence/2026-12-13-single-host-failure-gate.md) with no lost acknowledged write.

### `v0.1` Readiness

- [ ] Commit all in-flight work and pass CI. The README states what an acknowledgement guarantees, which errors clients see during failures, and that failure evidence comes from one host.
- [ ] Publish binaries, `ghcr.io/hourwing/hourwing` images and the Helm chart through the release workflow with the rolling-upgrade gate.

## After `v0.1`: Independent Hosts and `v1.0`

### P1 — Scale-Out: Add Storage Nodes Under Load (`v1.0` Gate)

Tablet count and genesis placement stay fixed, and [online joins](docs/configuration.md#online-storage-expansion) move whole replicas. Use at least ten tablets per storage node so whole tablets can keep primaries within 10%.

- [ ] **Membership operations.** Drain, removal, disk watermarks and relocating the original three voters onto independent hosts, with verified coverage and quorum continuity.
- [ ] **`M1-G8`** on independent hosts, three to six, with the balance and throughput checks in the gate table.

Done: [fixed-size clusters with separate voters](docs/configuration.md#fixed-size-storage-clusters), [online additions through six local processes](docs/evidence/2026-12-12-online-scale.md), [`hourwing start` and `hourwing join`](docs/configuration.md#managed-cluster).

<a id="comparison-after-the-engine-p0-work"></a>

### Independent-host validation

- [ ] **Formal `M1-G7`.** 10M-series ingest, long churn RSS, bytes per sample and tenant isolation against VictoriaMetrics Cluster, hard power-loss cold reads against an external ACK ledger and failover timings.
- [ ] **Paired VictoriaMetrics comparison.** Reproduce the [December 8](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md) and [December 13](docs/evidence/2026-12-13-product-path-disk-bytes.md) workloads plus the query window suite. Publish both versions, hashes, configuration, topology and per-round data. Do not mix earlier VM runs with a new Hourwing build.
- [ ] **Distributed query across hosts.** At least 80% less inter-node query traffic for strong reductions, at most 5% lower mixed-load write throughput, query p99 at most half of VM's.

### Release and operations

- [ ] Alerting guide (vmalert or Grafana-managed rules) and the final compatibility policy.
- [ ] Online and independent-host backup with a consistent cross-node cut.
- [ ] Cross-process spans for one write and one query; exemplar formats under rolling upgrade and rollback.

## Later (not scheduled before `v1.0`)

- **Adaptive placement and product isolation**: hotspot detection, bounded moves and an operator entry point for [`Shared` → `Dedicated` promotion](docs/design-proposals/ingestion-and-durability.md#adaptive-placement).
- **Dedicated `ingest` and `query` roles**, only if the isolation measurements justify them.
- **Local WAL replica choice**: an [explicit RF=1 cluster](docs/design-proposals/ingestion-and-durability.md#proposed-local-wal-policy) for workloads with an independent replay source. RF=2 stays the default.
- **PromQL caching** of verified time slices and automated differential testing against pinned `promql-compat`.
- **General distributed operators** and cost-based plans for unseen dimensions, when alert workloads or independent-host traffic require them.
- **Recommendations** to aggregate or drop high-cardinality labels that no query uses.
- **Time-partitioned placement** to add nodes without copying history (Scale Track).

## Completed in M1

Legacy single-node engine removed (Git history at `29416b9`) · [product-path label index](docs/evidence/2026-12-11-m1-label-index-query-latency.md) · [peer mutual TLS and readiness gate](docs/evidence/2026-12-11-m1-peer-mtls-and-readiness.md) · [peer multiplexing and OpenRaft 0.10](docs/evidence/2026-12-11-m1-peer-mux-and-openraft-0.10.md) · storage codec v2 · [peer protocol negotiation and cluster version](docs/evidence/2026-12-12-m1-version-negotiation.md) · [rolling upgrades](docs/design-proposals/rolling-upgrades.md) · [Helm chart](deploy/helm/hourwing/README.md) ([kind run](docs/evidence/2026-12-12-helm-elasticity-on-kind.md)) · [single-node mode](docs/evidence/2026-12-13-single-node-mode.md) · [OTLP metrics and exemplars](docs/evidence/2026-12-13-otlp-and-exemplars.md) · [structured logs and fuzzing](docs/evidence/2026-12-13-structured-logs-and-fuzzing.md) · [certificate revocation](docs/evidence/2026-12-13-certificate-revocation.md) · [offline backup](docs/offline-backup.md).

## Deployment Modes

- **[Single node](docs/configuration.md#single-node-mode)**. One process with one local copy. Losing that disk loses acknowledged data. The directory cannot convert to a cluster.
- **[Cluster](docs/configuration.md#online-storage-expansion)**. Three to six storage nodes, three voters, RF=2 and optional stateless gateways. A cluster on one host shares one failure domain; [plan peer addresses at first start](docs/configuration.md#add-a-storage-process-on-another-host) to add other machines. Larger layouts and online additions still need independent-host tests.

## Post-M1 Phases (Design-Only Until M1 Closes)

**Reconstruct relationships at the time of an observation.** Which database served checkout during a latency spike? Which battery pack held a cell when its temperature rose? Stable identities, historical attributes and relationships with validity intervals answer both, and the same identities let a query follow a service across pod generations instead of expanding every historical label. The [entity model](docs/design-proposals/entity-correlation-and-open-collectors.md) is a proposal; metrics-only users need no entity catalog. All phases keep local WAL acknowledgement independent of Kafka, object storage and entity lookups.

**Validation before M3.** A one-week experiment on Kubernetes metrics (kube-state-metrics and `target_info`) compares entity-based queries across pod generations with ordinary label expansion: candidates, memory and p99, plus a point-in-time relationship query. It changes no disk format or default path. Its result decides the M3 entry conditions.

| Phase | Entry condition | Scope | Out of scope |
| --- | --- | --- | --- |
| **M2 — Object Storage Cold Tier** | `v1.0` | Asynchronous offload of sealed parts to S3-compatible storage with a local cache, so repair and migration move only hot data | Object storage on the write path |
| **Scale Track** | `M1-G8` passed | Time-partitioned placement, tiered cold series index, 30M and 100M active series against VictoriaMetrics Cluster | Cross-region active-active |
| **M3 — Records, Events and Entity Context** | M2 format fixed | Versioned entities, attributes, relationships and change events on shared tablets; `DataLink` bindings to external logs and traces; bounded context API | Unbounded graph walks, inferred causes |
| **M4 — Native Logs and Traces** | M3 and M2 in production use | OTLP logs and traces, Loki push, Grafana-compatible queries, trace-to-metric and log-to-entity links | Unbounded scans, weaker tenant isolation |

### Entity acceptance scenarios

- **M3** — Replay a service moving between hosts and a cell moving between battery packs. Verify identities, historical attributes and related samples before, at and after each change, in both modes.
- **M4** — Repeat the timeline queries with native logs and traces and report gaps and truncation within the caller's scope. Keep metric write and query p99 regression within 5% and cross-tenant leaks at zero under the [proposed gates](docs/design-proposals/entity-correlation-and-open-collectors.md#8-phased-implementation--verification-gates).

### Durability research

- [ ] **Optional remote WAL.** Compare a [Kafka-backed log](docs/design-proposals/ingestion-and-durability.md#optional-remote-wal-experiment) with local WAL only if intake must continue during a storage outage.
- [ ] **Alternative replication protocols.** Revisit [three copies with two durable acknowledgements](docs/design-proposals/availability-and-workload-isolation.md#replication-alternatives) only if a measured availability requirement warrants it.

See the [tablet engine contract](docs/design-proposals/tablet-engine-contract.md), [cluster architecture decisions](docs/design-proposals/cluster-architecture-decisions.md) and [`engine/README.md`](engine/README.md) for the architecture.
