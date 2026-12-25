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
- [ ] **Win three [frozen churn benchmarks](docs/design-proposals/high-cardinality.md#frozen-single-host-churn-benchmarks-2026-12-17) against VictoriaMetrics `v1.158.0-cluster` (single-host historical measurements, pending RC freeze & independent review).** Prior 3-pair 10× retired history measured `+7.06%` / `−0.11%` raw steady RSS (vs VM `+164.7%` / `+137.5%`), candidates `+0.000%`, part-page reads `+0.86% / −0.59%`, cold Q1–Q3 p99 `≤ +8.71%`, and `80k new series/s` ceiling (`3/3`) ([W1 report](docs/evidence/2026-12-18-w1-churn-baseline.md)).
- [ ] **Bounded memory during sustained churn (pending real-time 6h+6h soak).** Prior 144-round fixed and rotating ID runs stayed within the 64 MiB tail RSS band (`51.7 / 51.8 MiB`) across four restarts ([long-history report](docs/evidence/2026-12-13-long-history.md)), which does not substitute for two full real-time 6h fixed/rotating soaks.
- [x] **Bounded cost of history (single-host, pending independent review).** Anonymous paged LSM label runs (`≤ 6` runs/tablet) and complete `SlotLocalBounds` pruning kept warm old-generation label-page probes at `0.000%` and candidates at `0.000%` growth across 10× history ([W1 report](docs/evidence/2026-12-18-w1-churn-baseline.md)).

Done: [short postings](docs/evidence/2026-12-15-label-churn.md), [reusable local index numbers](docs/evidence/2026-12-15-index-generations.md), [paged sealed generations](docs/evidence/2026-12-15-label-pages.md), [paged cold tails](docs/evidence/2026-12-15-history-memory.md), [bounded cold reads during backfill](docs/evidence/2026-12-15-write-residency.md), [paging on both replica roles](docs/evidence/2026-12-16-replica-memory.md), paged directory and primary lookup, anonymous LSM label compaction, slot-local bounds pruning, pageable `RetryLedger`, shared query buffer budget.

### P0 — Cardinality Governance

Make the source and cost of churn visible and controllable per product. Build on [RouteKey scopes](docs/configuration.md#routekey-extraction-precedence) and existing cardinality quotas ([W8 report](docs/evidence/2026-12-20-w8-churn-governance.md)).

- [x] **Cardinality sources.** Global (`CARDINALITY_STATUS` RPC 34 with pagination and mixed-version coverage reporting) and tenant-scoped `GET /api/v1/status/cardinality` Top-N API and console `#governance` page.
- [x] **Explained limits.** Per-product `max_active_series` and `new_series_rate` `HTTP 429` refusals name the triggered quota and the rejecting node's 15-minute primary-shard top contributors (cluster-wide rankings via `/api/v1/status/cardinality`; quotas slice statically across reachable tablets).
- [x] **Churn attribution.** Sliding-window sketch attributes rotating-label new series to the changing labels (`pod`, `instance`, etc.) while keeping static labels out of pure-churn attribution (verified on the prior 2,500-series synthetic input).
- [ ] **Verified and cheap (pending RC multi-product overhead verification).** Prior single-product 3-pair median was `+0.13%` steady and `−0.45%` churn (single steady pair up to `+8.05%`); formal multi-product 32-route `W8(d)` overhead measurement remains open.

### P0 — Sustained Ingest and Compression

- [ ] **Meet the 2M-series write deadline.** Hot-mapped identity lookups cut `primary_resolve` by `74.5%` and write p50 by `13.8%` on macOS ([report §8](docs/evidence/2026-12-15-engine-performance-and-catalog.md#8-s2-w2ab-single-host-audit--hot-mapped-identity-lookup-improvement-2026-12-20)); Linux re-check / write-pipeline decision remains open.
- [ ] **Pass `M1-G3`.** `v0.1.0` disables `WalFrameKind::CoalescedBatch` (kind `6`) emission on the production write path while retaining read/recovery compatibility and runtime LSN/poison hardening (coalesced frame emission deferred until after `v0.1.0`; [report §9](docs/evidence/2026-12-15-engine-performance-and-catalog.md#9-multi-tablet-wal-super-frame-walframekindcoalescedbatch--6--fixed-linux-host-re-test-2026-12-21)); final post-hardening verification and independent acceptance remain open (`M1-G3` stays `failed` in `docs/gates.json`).
- [ ] **Catalog bytes per series (pending full 4h wall-clock total-catalog verification).** Prior runs measured 6,443-series `data_packs` at `46.4 B/series` RF=2 (`0.346×` VM `indexdb`, 4 logical hours) and 16-minute real-time total catalog at `148.8 B/series` (`1.104×` VM `indexdb`) ([disk-bytes report §6](docs/evidence/2026-12-13-product-path-disk-bytes.md#6-w2c-paired-re-measurement-after-adaptive-leaf-catalog-fix-2026-12-20)); full 4h wall-clock total-catalog run remains open.
- [ ] **Mixed reads and writes up to 10M series.** Independent-host scale measurements remain for `M1-G7` ([plan](docs/evidence/2026-12-12-mixed-scale.md)).

### P0 — Distributed Query Execution

The [design](docs/design-proposals/distributed-query-execution.md) assigns each operator to storage or the coordinator. Before `v0.1` the scope is [alerts over churning data](docs/design-proposals/distributed-query-execution.md#where-to-compete-with-victoriametrics): the queried metric keeps receiving writes and new series while the window advances ([W3 report](docs/evidence/2026-12-20-w3-churn-alerts.md)).

- [x] **Extend bounded aggregation.** Multi-label (`≤ 8`) grouping, `count`/`group`/`InstantSelector`, skewed keys, range steps and cancellation, with whole-query fallback when any tablet exceeds its budget.
- [x] **Cover common alert rules.** Counter windows (`rate`/`increase`) and instant/range classic histogram bucket sums (`HistogramSplit`) inside larger expressions; unsupported subtrees stay on the coordinator.
- [x] **Protect reads and writes under load.** Bounded fan-out, per-tenant fair queuing (`HTTP 429`), scratch memory, in-flight bytes, disconnect cancellation and bidirectional mixed-version fallback (`24/24`).
- [x] **Single-host targets (pending independent review).** Peer body bytes `−99.07%` (`108×` reduction), mixed-load write impact `+0.78%` (`≤ 5%`), and 20%-churn rolling alert freshness p50 `3.37 ms` with `100%` 1 s deadline compliance (`60/60` exact ledger match).

Done: [storage windows](docs/evidence/2026-12-16-storage-windows.md) (range-query peer bodies −97%), [feedback planning](docs/evidence/2026-12-16-window-planner.md), [node-level batches](docs/evidence/2026-12-16-node-windows.md) (53,300 groups, p50 −73.5% at width 32), [paged extrema](docs/evidence/2026-12-16-paged-extrema.md) (peer bytes −85%), [W3 churn alerts](docs/evidence/2026-12-20-w3-churn-alerts.md) (peer bodies −99.07%). Gateway and storage scheduling experiments: [tail](docs/evidence/2026-12-16-window-tail.md), [read isolation](docs/evidence/2026-12-16-read-isolation.md), [storage turns](docs/evidence/2026-12-16-storage-turns.md) (reverted), [gateway turns](docs/evidence/2026-12-17-gateway-turns.md) (1 ms hold reverted; compact extrema retained).

### P0 — PromQL Range Queries and Aggregation

Both single-node and distributed modes pass the Prometheus 3.16.0 replay (`2,434/2,434`, `23,312` checks, `121/121` commitments) and all `539/539` Compliance cases ([results](docs/evidence/2026-12-15-promql-p0.md), [design](docs/design-proposals/promql-execution.md)).

- [x] **Resolve the remaining failures.** Case `fuzz:1:195` traced via disassembly to arm64 Go `FMADDD` 1-ULP contraction (Hourwing keeps strict IEEE-754); case `fuzz:1:1025` resolved by W5 reserved replication lanes (`3/3` full + `8/8` concurrent zero lease refusals), with identical `promql-compat` scores across single-node and 3× RF=2 cluster repeats.
- [x] **Measure write interference at equal completed work.** Fixed `50 req/s` writes with `300/300` equal completed queries and write-only controls completed with `0` write failures in both modes.

### P0 — Tenant and Product Isolation

See the [workload isolation design](docs/design-proposals/availability-and-workload-isolation.md#separate-ingest-query-and-storage) and [W5 single-host report](docs/evidence/2026-12-20-w5-tenant-isolation.md).

- [ ] **Tenant and product boundaries (single host, open).** Both A write and query p99 must stay at or below `1.10×` of A alone in every case. The experimental admission and maintenance scheduler passed 4/4 with the switch on and 1/4 with it off. Both passed reserved lanes. B write p99 increased by 12.3% and 7.1%. The prototype stays off pending regression work and independent review. See §8 of the W5 report.
- [x] **Isolate work inside storage.** `StorageScheduler` reserves dedicated lanes for control/heartbeats (p99 `17.70 ms` under 12-way wide-scan saturation), replication (`peer_rpc` independent `replica_bytes`), WAL decode and maintenance, plus per-`ScopeId` weighted fair read queuing.

### P0 — Recovery Under Load

See the [rolling-upgrade and W6 report](docs/evidence/2026-12-13-rolling-upgrade.md#6-w6-recovery-under-sustained-load-2026-12-20).

- [x] **Recovery in the G6 matrix.** Added `Profile::V3` (`planned_stop`, `short_stop_return`, `long_stop_backfill`, `1,000 × 30` with `0` violations); sustained-write `rolling-upgrade.py` (`--down 1` and `--down 10`) refused `0` writes (`< 1 s` bound).
- [x] **Raft pre-vote.** Enabled `openraft` `enable_pre_vote` with side-effect-free `peer_rpc::PRE_VOTE` (`35`) and unknown-RPC rolling-upgrade fallback, blocking isolated-follower term inflation.
- [x] **Move replicas off a slow disk.** `SlowDiskMonitor` detects persistent peer-relative sync stalls via optional `StoragePresence.sync_health` and evacuates primaries (`5.87 s`) and secondaries (`40.6 s`) via existing `BeginRebalance` (`10.4×` throughput, `−93.7%` write p99 under 85 ms stall, `2,459/2,459` acked samples verified, `27.01 s` rebalance on heal).

Done: [leader changes without write pauses](docs/evidence/2026-12-11-m1-leader-change-availability.md), [interim WAL replicas](docs/evidence/2026-12-12-m1-interim-wal-replicas.md), streaming backfill, [leader-node crash within the bound](docs/evidence/2026-12-12-m1-leader-crash-failover.md), [restored replica counts after a return](docs/evidence/2026-12-13-planned-return.md), [rolling-upgrade gate & W6 recovery](docs/evidence/2026-12-13-rolling-upgrade.md), [single-host power, partition and slow-disk faults](docs/evidence/2026-12-13-single-host-failure-gate.md) with no lost acknowledged write.

### `v0.1` Readiness

- [ ] Commit all frozen RC work (engine + standalone UI) and verify same-SHA CI green before tagging. The README states what an acknowledgement guarantees, which errors clients see during failures, and that failure evidence comes from one host; the [compatibility policy](docs/compatibility.md) and rolling-upgrade gate in [`release.yml`](.github/workflows/release.yml) are in place.
- [ ] Publish binaries, `ghcr.io/hourwing/hourwing` images and the Helm chart through the release workflow with the rolling-upgrade gate (awaits explicit `v0.1.0` sign-off and tag).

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
