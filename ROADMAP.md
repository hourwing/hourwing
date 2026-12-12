# Hourwing Product Roadmap

Hourwing is developed in milestone phases governed by verifiable engineering gates rather than calendar estimates. Each gate has explicit pass/fail criteria and machine-readable verification records tracked in [`docs/gates.json`](docs/gates.json) and [`docs/evidence/`](docs/evidence/).

## Product Promise

Every phase keeps three properties:

1. **Acknowledged means durable**: in a cluster, a write is acknowledged only after both of its replicas have run `fdatasync` on it. The planned single-node mode keeps one copy, acknowledges after one local `fdatasync` and states that boundary.
2. **Complete or explicit**: a query returns the complete answer for its window or an explicit error, never a silently partial result.
3. **Provable**: both properties are backed by TLA+ models, deterministic simulation and reproducible public evidence.

Releases follow the milestones. `v0.1` is the first tagged release of the current engine and comes next: it is cut once the in-flight work is committed, CI passes and the peer handshake negotiates a protocol version. `v0.1` is the first compatibility baseline: `v0.2` must support a rolling upgrade from it. `v0.2` closes the single-host M1 backlog below: availability, memory headroom, scale-out mechanics, scale and failure checks. `v1.0` requires the formal three-host `M1-G7`, the `M1-G8` scale-out gate and a published wire and on-disk compatibility policy: adding machines to a running cluster is part of `1.0`, not a later phase.

---

## Current Milestone: M1 — Distributed Tablet Core: 10M Series and Scale-Out

M1 delivers the unified single-binary distributed tablet architecture (embedded OpenRaft control plane + PacificA RF=2 dual-disk `fdatasync` replication + `RouteKey` multi-tenant isolation + Prometheus 3.16.0 PromQL compatibility) and grows it by adding storage nodes under load.

The **[high-cardinality design](docs/design-proposals/high-cardinality.md)** divides work by tablet, time range, access frequency and query operation. At steady active load, growth in historical identities should primarily cost disk space. Verify that resident memory levels off under churn while reads stay complete and writes retain both durable copies. Paging the series directory is the next storage step.

| Gate | Scope | Status | Evidence |
| --- | --- | --- | --- |
| **M1-G0** | Architecture decisions `D1–D12` and `RouteKey` multi-tenant isolation spec | **Passed** | [`docs/gates.json`](docs/gates.json) |
| **M1-G1** | Tablet storage engine contract (`hourwing-tablet-contract`, 0 Clippy warnings) | **Passed** | [`docs/evidence/2026-11-30-m1-g1-g2-acceptance.md`](docs/evidence/2026-11-30-m1-g1-g2-acceptance.md) |
| **M1-G2** | TLA+ protocol specification and bounded TLC exhaustive BFS + 10 anti-vacuity mutations | **Passed** | [`specs/tla/README.md`](specs/tla/README.md) |
| **M1-G3** | Node-level shared group-commit WAL microbenchmark (16 & 32 tablets, Linux; tool in Git history at `29416b9`) | **Passed on the removed legacy engine**; re-measure pending | [`docs/evidence/2026-12-01-m1-g3-shared-wal-bench.md`](docs/evidence/2026-12-01-m1-g3-shared-wal-bench.md) |
| **M1-G4** | Single-tablet deterministic fault simulation (`hourwing-pacifica`, 1,000 seeds, 0 violations) | **Passed** | [`docs/evidence/2026-12-01-m1-g4-pacifica-sim-acceptance.md`](docs/evidence/2026-12-01-m1-g4-pacifica-sim-acceptance.md) |
| **M1-G5** | Multi-tablet single-node store (`hourwing-tablet-store`: FaultFs/CrashFs + zero cross-scope reads) | **Passed** | [`docs/evidence/2026-12-01-m1-g5-tablet-store-acceptance.md`](docs/evidence/2026-12-01-m1-g5-tablet-store-acceptance.md) |
| **M1-G6** | Three-node simulation & control plane: PromQL `2,434/2,434` (`G6-1`), 6-round adversarial review (`G6-2`), 23,000-seed / 820k-step matrix with 0 violations (`G6-3`) | **Passed** | [`docs/gates.json`](docs/gates.json) |
| **M1-P1** | Single-node 10M-series scale & allocator probe (`jemalloc` reduces peak RSS by 28.4–29.7%, enabled as Linux default) | **Measured on the removed legacy engine**; the product engine is not yet measured at 10M series | [`docs/evidence/2026-12-02-m1-p1-allocator.md`](docs/evidence/2026-12-02-m1-p1-allocator.md) |
| **M1-G7 (Preflight)** | Fixed-host 3-process 2M-series benchmark vs VictoriaMetrics `v1.158.0-cluster`, 10× tenant isolation, and 30m soak + live Retention TTL | **Measured** | [`v8 Report`](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md) · [`v9 30m Soak`](docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md) |
| **M1-G7 (Formal)** | **Three independent physical hosts / disks**, 10M active series scale comparison vs VictoriaMetrics Cluster, power-loss cold replay, and independent-host failover RTO/RPO | **`v1.0` release gate** | Scheduled after the single-host backlog below closes; needs approved hosts sized from the 10M memory measurement |
| **M1-G8 (Scale-Out)** | Grow a loaded three-node cluster on independent hosts one storage node at a time, from three to six. No write is refused during any change. After every addition completes, including the first (3 → 4), each node holds within 10% of the mean share of primaries and of active series, checked separately for series that existed before the addition and series first written after it. Ingest throughput at six nodes reaches at least 85% of linear (1.7× three nodes). Report the time from join to completed handoff against retained bytes per node. Node counts need not be multiples of three | **`v1.0` release gate** | Local 3 → 6 runs: [report](docs/evidence/2026-12-12-online-scale.md) · [latency follow-up](docs/evidence/2026-12-12-online-scale-latency.md); independent hosts need approval |

---

## Upcoming M1 Engineering Backlog

Work proceeds in this order: cut `v0.1`; give each node memory headroom for its share of 10M series; finish availability and membership operations on the existing whole-tablet moves; run the `M1-G8` functional and fault tests on one host; then run `M1-G7` and `M1-G8` on independent hosts. Memory comes before more scale-out mechanics, because balancing cannot help a node that cannot hold its share.

### Next — `v0.1` Developer Preview

No release has been tagged, and the unreleased changes include six that require restarting the whole cluster or re-creating data directories ([`CHANGELOG.md`](CHANGELOG.md)). The last of them, peer protocol negotiation, makes `v0.1` → `v0.2` the first rolling upgrade.

- [x] **Peer Protocol Version Negotiation** ([design](docs/design-proposals/rolling-upgrades.md), [compatibility policy](docs/compatibility.md), [report](docs/evidence/2026-12-12-m1-version-negotiation.md)): After a preface that never changes, each peer connection exchanges the protocol versions both ends speak and uses the highest common one; a server refuses a peer it cannot serve and logs why, and the client's error names both ranges. The control-plane catalog records a cluster version that the leader raises only once every storage node, Raft learners included, runs a build that supports it; until then nodes write only what the previous release reads and can roll back, and builds that cannot run the version in force stop instead of forking the state machine. Verified in TLA+ first (`ClusterVersion.tla`, mutations `MutV1`–`MutV8`) and on three processes, including a rollback before the raise.
- [x] **Test online joins across a version change.** A joining process can speak the peer protocol yet lack support for the active cluster version. The leader checks the joiner's announced build before Raft records the learner, only after applying its whole log, and proposes no raise until the membership change returns; TLA+ mutations `MutV7` and `MutV8` cover a join after a raise and a join checked by a leader that has not applied one. On four processes, a joiner of the previous release after a raise left membership and placement unchanged, and the same disk on the next release joined, with every historical sample readable and both copies of every tablet verified ([report](docs/evidence/2026-12-12-m1-version-negotiation.md)).
- [ ] **Cut `v0.1.0`**: Commit the in-flight work, pass CI on GitHub Actions, and publish binaries and `ghcr.io/hourwing/hourwing` images through the existing release workflow. The README states what an acknowledgement guarantees, which errors clients see during failures, and that the failure evidence so far comes from one host running three processes.

### P0 — Memory: Headroom for 10M Series

M1 promises 10M series, but the product engine has not yet run at that scale. At 3M series one node peaked at 4,762 MiB against 1,469 MiB steady, about 3.2×, and the ingest (11.7 GiB peak across three processes) pushed the 48 GiB development host into swap. A linear estimate puts the peak for 10M series on three nodes at about 15.5 GiB per node, nearly all of a 16 GiB host. The [process memory target](docs/configuration.md#process-memory-targets) is not yet a hard limit: with rotating series, a 256 MiB target reached 340.8 MiB ([report](docs/evidence/2026-12-12-memory-tiers.md)).

- [ ] **Peak Ingest Memory**: Keep peak RSS during ingest within 1.5× of steady state ([report](docs/evidence/2026-12-11-m1-label-index-query-latency.md)).
- [ ] **Bound memory during churn**. Start with [process memory targets and hot postings](docs/evidence/2026-12-12-memory-tiers.md). Next, page the series directory and primary identity map, protect pinned readers and replica recovery during reclamation, and account for staging, part metadata and background work. Require a plateau in sustained RSS across multiple active and retention windows with both fixed IDs and bounded active counts under label rotation. Check historical samples and both copies against the acknowledgement ledger.
- [ ] **Node-Wide Query Memory Budget**. HTTP and peer read slots now scale with the local target. Track actual retained bytes across concurrent coordinator and storage work under a shared limit, including pinned responses and temporary allocations.
- [ ] **10M Series on the Product Engine**: Run the 10M-series ingest and query benchmark on the 48 GiB development host, repeating the `M1-P1` scale probe on the product engine, and publish peak and steady RSS per node. The result sizes the `M1-G7` hosts.

### P0 — Availability: Writes Keep Flowing Through Restarts, Failures and Upgrades

A local failover probe (fresh loopback 3-process cluster, 32 tablets, six writers) found the largest gap between Hourwing and production use. Stopping the control-plane leader for 1 s refused every write for 10 s, because a newly elected leader denied all primary lease renewals during its 9.2 s silence window. Stopping a replica node for 20 s started whole-tablet rebuilds, refused writes to its tablets until 31.5 s after the stop and left the returning node with no tablets; a rebuild exported the whole tablet into memory and kept it quiescent until the copy completed, so the outage grew with data size. The first three items below closed both gaps, and the fourth closed the slower path when the crashed node leads the control plane. The probe ships as `bench/product-path/failover-probe.py`.

- [x] **Leader Changes Without Write Pauses**: A newly elected control-plane leader renews current primaries' leases during its silence window, which keeps guarding epoch changes, as in the TLA+ model. Non-leader nodes and gateways serve routing snapshots for as long as the leader vouches for them, storage keeps checking epochs and leases, and a stopping leader hands leadership to another voter. With one-second leader outages, no half-second bucket failed every write (10 seconds before) and only writes to tablets with a replica on the stopped node failed, while it was down; a full 1M-series restart became ready in 2.8–3.9 seconds instead of 12.1–12.4 ([report](docs/evidence/2026-12-11-m1-leader-change-availability.md)).
- [x] **Interim WAL Replicas** ([design](docs/design-proposals/interim-wal-replicas.md), [report](docs/evidence/2026-12-12-m1-interim-wal-replicas.md)): When the node holding one replica of a tablet stops answering, the control plane adds an interim replica on another live node. It accepts new writes at once, so every acknowledgement is still on two disks, but it holds no history: reads of older data use the full replica and fail closed with a coverage error when no full replica is available. The absent node keeps its data as a read-only donor. When it returns, it keeps the prefix it shares with the primary, copies only the writes it missed and takes its tablets back. Only after the dead-node delay (`dead_node_delay`, default 5 minutes) does the interim replica backfill history and become a full replica. A planned shutdown hands primaries to their secondaries, revoking leases with an acknowledgement, and sets up interim replicas before the process exits. Verified in TLA+ first (`PacificAInterimReplica`, three new mutations). A 20-second planned stop now refuses 14 writes in two blips of under half a second instead of 2,458 over 31.5 seconds.
- [x] **Streaming Backfill**: The whole-tablet rebuild is gone. Backfill copies logical slices of about 500,000 rows chosen by time window, decodes source parts outside the pool lock, writes part files outside the target's pool lock, holds the exclusive lock only to publish each slice, resumes at the first pending window after a restart and is limited to 32 MiB/s per node. Writes never stop for it.
- [x] **Leader-Node Crash Within the Bound** ([report](docs/evidence/2026-12-12-m1-leader-crash-failover.md)): Each voter reports, with its vote, how long ago a leader of an older term last counted it in a check-quorum, so a new leader waits one check-quorum window plus one lease (7.1 s) after the newest contact instead of 9.2 s after its election; storage nodes announce themselves to every voter, so the failure detector continues across the election; elections finish in about 3 s instead of 5; and routing snapshots outlive the election. Verified in TLA+ first (`EnableElectionReports`, mutation `Mut10`). A crash of the leader's node now refuses writes to its tablets until about 7.9 s instead of 14.4 s, no half-second bucket fails every write (1.5 s before), and the failure detector is the binding delay, as for any other node. Decoupling control-plane voters from storage nodes (P1) also keeps a storage crash from taking the leader with it.
- [ ] **Rebalance After Returns and G6 Coverage**: Move primaries back to a returning node with planned handoffs, reusing the placement plan of online additions, so rolling restarts do not concentrate primaries on one node, and add planned shutdown, short outage with return and long outage with backfill to the G6 matrix through the product planner.
- [ ] **Rolling Upgrades** ([design](docs/design-proposals/rolling-upgrades.md), [compatibility policy](docs/compatibility.md)): From `v0.1` on, keep wire and on-disk compatibility with the previous minor release through the negotiated peer protocol and the replicated cluster version, and test a rolling upgrade on a mixed-version cluster, replacing upgrades that restart every process at once. The mechanism is in place (see `v0.1` above). Remaining: the rolling-upgrade probe from `v0.1` under writes, as a release gate.

**Exit criteria** (one host, three processes, the failover probe):

- [x] A planned restart of any node, including the Raft leader, refuses writes for under 1 s and copies no history: two blips of under 0.5 s each.
- [x] An unplanned node crash refuses writes to the affected tablets for at most failure detection plus lease expiry (about 10 s), regardless of data size: about 8 s for any node, including the one that leads the control plane.
- [x] A node that returns within the dead-node delay copies no history and gets its tablets back.
- [ ] A rolling upgrade from `v0.1` meets the same bounds.

### P1 — Scale-Out: Add Storage Nodes Under Load (`v1.0` Gate)

Series hash to tablets, label indexes live inside tablets, and the control plane holds tablet-level state. Tablet count and genesis placement stay fixed. Experimental [online joins](docs/configuration.md#online-storage-expansion) move whole replicas while preserving the routing of existing series and their history. `M1-G8` uses these whole-tablet moves. In local runs from three to six processes they refused no write and kept primaries and existing series within 10% of the mean at every step ([report](docs/evidence/2026-12-12-online-scale.md)). At least ten tablets per storage node guarantee that whole tablets can keep primaries within 10%: 64 tablets reach six nodes, while the 32 recommended for three-node clusters miss the bound at six.

- [x] **Separate voters from storage at bootstrap**. [Fresh fixed-size clusters](docs/configuration.md#fixed-size-storage-clusters) can run three to six storage nodes with three control-plane voters. The additional nodes follow the catalog as Raft learners and own RF=2 data replicas, including primaries. Four to six nodes are experimental.
- [x] **Online additions through six storage processes**. Append one authenticated peer at a time, keep three voters and move existing active series. The replicated placement plan selects tablets by primary count and current series load. Stream history to each new secondary while writes continue. Require verified coverage and lease revocation before planned handoff. See the [local mixed-load evidence](docs/evidence/2026-12-12-online-scale.md) and [five-second latency follow-up](docs/evidence/2026-12-12-online-scale-latency.md).
- [x] **One host to a larger cluster**. [`hourwing start` and `hourwing join`](docs/configuration.md#managed-cluster) start three product storage processes with a gateway, then admit one storage learner at a time through six. Exercise the original gateway, repeated joins, a separate learner directory, both storage fences and an exact history read after restart in the [CLI regression](engine/crates/hourwing/tests/tablet_product/online/managed.rs).
- [ ] **Membership operations**. Support drain, removal, disk headroom checks and relocating the original three voters onto independent hosts. A single host still holds the entire voting quorum after adding storage. Require verified replica coverage and quorum continuity before retiring any original member. Measure foreground latency during backfill, including workloads skewed toward a few tablets.
- [ ] **Tablet-Count Guidance**: Measure the per-batch fanout cost of 64 tablets on three nodes, then recommend a bootstrap tablet count for the largest planned cluster, at least ten tablets per storage node.
- [ ] **Drain and History Moves**: `node drain` moves a node's tablets and their history with the D5 `Learner` migration over streaming backfill, throttled and resumable, using the placement plan of online additions. Disk watermarks stop new placement on nearly full disks.
- [ ] **`M1-G8` Scale-Out Gate**: Functional and fault tests with four to six processes on one host, adding nodes one at a time (3 → 4 → 5 → 6) and checking the balance of pre-existing and newly written series after each step, including a node join, drain and removal under write load in the G6 simulation matrix; the throughput gate runs on six independent hosts once they are approved.

**Deferred to the Scale Track: Time-Partitioned Placement** (TLA+ model first). A placement change would take effect at a future timestamp `T_switch`. From `T_switch`, part of each tablet's slot range writes to a new tablet on a new node, so adding one node to `N` moves about `1/(N+1)` of new writes to it without copying history, and the cluster can grow past its bootstrap tablet count. Earlier samples stay where they are and queries read both layouts until retention removes them or a background copy moves them. Active series that will move are registered on their new tablets before `T_switch`, and the router's existing `T_switch` split for `Shared` → `Dedicated` promotion generalizes to every tablet. Whole-tablet moves copy history first: with 1 TiB per node, a 3 → 4 step copies about 0.75 TiB to the new node, about seven hours at the 32 MiB/s repair budget. Time-partitioned placement returns to M1 only if the `M1-G8` runs show that handoff time or skewed tenants keep whole-tablet moves from meeting the gate.

### Scale, Efficiency & Evidence

- [ ] **Sustained mixed reads and writes**. Continue the [mixed-load measurements](bench/product-path/README.md#mixed-scale-probe) up to 10M active series, the `v1.0` scale; the 30M and 100M stages belong to the Scale Track. At each level publish scrape deadlines missed, offered and acknowledged samples/s, read errors and p99 by query shape, per-node imbalance, staging rows, closed WALs and memory through churn. Keep refreshing dashboards while writing, moving tablets and recovering a node. Count overload responses and incorrect or missing points as failures. See the [measurement plan and first results](docs/evidence/2026-12-12-mixed-scale.md).
- [ ] **Product-Path Disk Bytes/Sample**: Report on-disk bytes/sample (parts, WAL, catalog) from product-path runs on real scrape data, next to VictoriaMetrics on the same data and replication factor, not only the synthetic codec probe.
- [ ] **Re-measure `M1-G3`**: Repeat the `M1-G3` shared-WAL benchmark on the product engine.
- [ ] **Single-Host Failure Gate**: Run the failure half of the formal `M1-G7` on one host before three hosts are available: simulated power loss (LazyFS or `dm-flakey`) with cold replay against an external ACK ledger, network partitions between processes, and `fdatasync` latency metrics as the basis for slow-disk handling.

### Release, Ecosystem & Security (Parallel)

These run alongside the gates. Only the compatibility policy is required for `v1.0`; single-node mode and OTLP are larger than the other items and can ship after `v1.0`.

- [ ] **Helm Chart**: Package the storage and gateway roles for Kubernetes.
- [ ] **Single-Node Mode**: Run one storage process with a single replica on the same engine (local `fdatasync` before acknowledgement) for small installations and evaluation, without restoring the removed engine. Its documentation and `/api/v1/status/cluster` state that losing the disk loses acknowledged writes.
- [ ] **OTLP Metrics & Exemplars**: Accept OTLP metrics over HTTP and map resource attributes to `target_info`, so OpenTelemetry Collector pipelines, including `spanmetrics` and `servicegraph` output, connect directly. Store exemplars outside `SeriesID` and serve `/api/v1/query_exemplars`, so Grafana can jump from a metric to its trace.
- [ ] **Alerting & Compatibility Guide**: Document rule evaluation with vmalert or Grafana-managed alerts. The API, wire and on-disk [compatibility policy](docs/compatibility.md) that `v1.0` requires is published and binds releases from `v0.1` on.
- [ ] **Structured Logging & Fuzzing**: Wire `tracing` across storage, HTTP and embedded OpenRaft, replacing raw `eprintln!` (the 10 s leader-stop outage left no election or lease log), and add fuzz targets for untrusted inputs (Remote Write protobuf/Snappy, PromQL).
- [ ] **Peer Certificate Revocation**: Add certificate revocation or short-lived certificates. Today a leaked key requires a new CA and a restart of every process.

### Validation, Multi-Tenancy & Operations

- [ ] **Dedicated-Group Tenant Promotion (`Shared` → `Dedicated`)**: The control plane and router already implement `promote_scope_to_dedicated` and seamless `T_switch` cutover without blocking writes or migrating historical blocks. Remaining work:
  1. Add an explicit operator entry point (`hourwing scope promote <route_key>` CLI and admin HTTP endpoint) to allocate a dedicated tablet group for high-volume tenants on demand.
  2. Add an optional automated promotion controller on the control-plane leader (configurable active-series threshold, hysteresis window, cluster headroom checks, or recommend-and-confirm mode).
- [ ] **Expanded PromQL Range & Operator Benchmark Suite**: Publish matched single-host and 3-host benchmarks covering `query_range`, `rate()` over multi-hour windows, vector matching, and native histogram aggregations alongside the existing 5k-series instant `sum()` isolation benchmark.
- [ ] **Backup & Restore Runbooks**: Ship reproducible end-to-end operator runbooks and automated verification for offline and online backup and restore.
- [ ] **Formal 3-Host `M1-G7` Validation (`v1.0` release gate)**: Needs approved hardware: three independent hosts, and six for the `M1-G8` throughput run, with memory sized from the 10M product-engine measurement. Run the full product-path 10M-series ingest, long-running churn RSS, disk bytes/sample, and tenant isolation comparison against VictoriaMetrics Cluster, plus hard power-loss cold-read reconciliation against an external ACK ledger and independent-host failover timings.

### Completed in M1

- [x] **Legacy Stack Removal**: Deleted the single-node `hourwing-engine` crate, its server modes and their harnesses. The code remains in Git history at `29416b9`.
- [x] **Product-Path Label Inverted Index**: On one host, a 7-query dashboard mix at 40 QPS has a p99 of 34 ms at 1M series and 108 ms at 3M series; the previous build returned HTTP 503 for 69% of requests at 1M ([report](docs/evidence/2026-12-11-m1-label-index-query-latency.md)).
- [x] **Peer RPC Mutual TLS**: All peer RPC runs over TLS 1.3 with client certificates from a per-cluster CA (`hourwing cert`, `--peer-tls-dir`) ([report](docs/evidence/2026-12-11-m1-peer-mtls-and-readiness.md)).
- [x] **Readiness Gate**: `/-/ready` answers 200 only once every tablet has a healthy primary holding a lease.
- [x] **HTTP Client Auth Defaults**: Anonymous reads and writes are served only on loopback unless a process runs with `--allow-anonymous`.
- [x] **OpenRaft 0.10 Migration**: Removes the unmaintained `chrono` (`RUSTSEC-2026-0543`) and opens Raft state written by 0.9 builds ([report](docs/evidence/2026-12-11-m1-peer-mux-and-openraft-0.10.md)).
- [x] **Peer RPC Multiplexing (`HWPEER04`)**: Two long-lived TLS connections per peer pair; a 1M-series ingest held 8 peer connections instead of opening 2,664 ([report](docs/evidence/2026-12-11-m1-peer-mux-and-openraft-0.10.md)).
- [x] **Storage Codec v2**: Lossless columnar L0/L1 pages; whole L1 part files measured 1.2–2.8 bytes/sample on the synthetic probe, down from 3.1–8.0.

See [`CHANGELOG.md`](CHANGELOG.md) for the full details of completed work.

---

## Deployment Topology: 3-Node Starter → Elastic N-Node Cluster

- **Stage 1 (today)**. Three to six storage nodes with experimental one-at-a-time additions, three voters, RF=2 and optional stateless gateways (`--role=gateway`). The three-node deployment has the failure evidence above. Larger layouts and online additions still need independent-host failure and throughput tests.
- **Stage 2 (`v1.0`)**: storage nodes up to the limit set by the bootstrap tablet count, behind three or five control-plane voters. Nodes join one at a time or several at once, drain and leave under load, whole-tablet moves spread primaries and active series over added nodes, and RF=2 repair runs on interim replicas and streaming backfill with no acknowledged data loss. Time-partitioned placement, which avoids copying history and grows past the bootstrap tablet count, follows in the Scale Track.

---

## Post-M1 Phases (Design-Only Until M1 Closes)

### Long-Term Direction: From a Durable TSDB to a Provable Observability Backend

Hourwing wins its first users as a focused, single-binary, strong-durability Prometheus TSDB, then grows into a backend for every observability signal without giving up the product promise:

1. **Self-contained hot path**: ingestion and alerting stay on local disks with the RF=2 WAL. Kafka and object storage never sit on the acknowledgement path.
2. **Object storage for cold data**: sealed parts move to S3-compatible or Tencent COS storage, so local disks hold only the WAL and hot data, and repair and migration move only hot data.
3. **One record engine for events, logs, traces and entities**: a columnar engine for timestamped records with resource attributes runs on the same tablets, WAL and cold tier as metrics. Change events and entities come first; logs and traces follow once the cold tier exists, because their volume needs it.
4. **Correlation in storage**: signals are anchored on a temporal entity graph, and context queries return bounded, auditable evidence with explicit completeness, so operators and AI agents get cross-signal context in one call.
5. **Open collection**: data arrives through OpenTelemetry, Prometheus and existing open-source collectors. Hourwing ships no proprietary agent.

The README describes shipped capabilities only, so each phase reaches it when it ships.

| Phase | Entry Condition | Scope | Out of Scope / Guardrails |
| --- | --- | --- | --- |
| **M2 — Object Storage Cold Tier** | M1 closed (`v1.0`) | Asynchronous offload of sealed parts to S3-compatible or Tencent COS storage with a local read cache and retention policies, so repair and migration move only hot data and old placement layouts move to object storage instead of between nodes. Parts below a settled sequence cut keep only last-write-wins winners and drop per-sample `OriginSeq`, because any later write carries a higher sequence and still wins. The cold format follows the Prometheus community Parquet schema where practical. | Object storage on the synchronous write path. |
| **Scale Track** | `M1-G8` passed; the 10M mixed-load measurement stays in M1 | Time-partitioned placement (see P1), a tiered cold series index that keeps inactive series off the heap, splitting hot tablets if time-partitioned placement proves insufficient, and sustained mixed-load stages at 30M and 100M active series against VictoriaMetrics Cluster on independent hosts. | Cross-region active-active replication. |
| **M3 — Record Engine, Events & Entity Context** | M2 cold-tier format fixed | A columnar record engine on the same tablets, WAL and cold tier as metrics. First native record types: change events (deployments, configuration changes, Kubernetes events, alerts) and audit logs, under the same two-disk acknowledgement as metrics. A temporal entity, alias and edge store aligned with the OpenTelemetry entity data model; a bounded context API and a read-only MCP surface. Logs and traces held in existing stores (Loki, Tempo, VictoriaLogs, ClickHouse) join context queries through declarative `DataLink`s with per-source completeness flags. | Black-box causal claims in storage; unbounded graph traversal; cross-signal load above `5%` metric p99 impact. |
| **M4 — Native Logs & Traces** | M3 record engine and M2 cold tier in production use | OTLP logs and traces and Loki push ingest on the record engine. Object storage first: local disks keep the WAL and hot parts, and sealed data moves to the cold tier, releasing its local copies, under the same two-disk acknowledgement as metrics. Grafana-compatible query APIs for logs and traces plus SQL/Arrow; trace-to-metric and log-to-entity links; context queries over native signals report provable completeness, while `DataLink` federation remains for existing stores. | Unbounded full scans; cross-signal load above `5%` metric p99 impact; weaker tenant isolation for metrics. |

See the [Tablet engine contract](docs/design-proposals/tablet-engine-contract.md), the [cluster architecture decisions](docs/design-proposals/cluster-architecture-decisions.md), the [entity correlation & open-collector design proposal](docs/design-proposals/entity-correlation-and-open-collectors.md), and [`engine/README.md`](engine/README.md) for the storage and long-term architecture, and [`CHANGELOG.md`](CHANGELOG.md) for shipped capabilities.
