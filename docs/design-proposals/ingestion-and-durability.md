# Engine architecture and durability choices

**Design proposal, 2026-12-15.** Both deployment modes already use local write-ahead logs (WALs). The [running product](../configuration.md#5-durability--fail-closed-contract) supports one local copy on a single node and two synchronous copies in a cluster. There is no cluster replication-factor setting or Kafka backend today. This proposal keeps RF=2 as the cluster default. It does not authorize changing the [replication contract](cluster-architecture-decisions.md), disk format or release gates.

## What users should be able to choose

A team with a replayable source may prefer to spend less disk and network capacity per sample. A team whose only record is the database may accept slower writes to survive a disk loss. Both need the same PromQL results. Compare three properties separately.

- **Durability.** What can be recovered after the client receives success? State the failure domains and how long recovery data is retained.
- **Availability.** Can a write finish by the client deadline? Can a query return a complete answer while a node is missing? Measure those intervals separately.
- **Visibility and correctness.** Which acknowledged prefix of each shard is visible? A successful read must cover its requested window and promised prefix. If the engine cannot prove coverage, it must return an error. It must never silently omit a shard, double count a replay, mix tenants or substitute a newer entity relationship.

| Deployment and status | When a write may succeed | Consequence of a lost data disk |
| --- | --- | --- |
| Single node, available | One local WAL sync | A lost disk can lose acknowledged data. The directory cannot join a cluster in place. |
| Cluster with local WAL, RF=2, available and default | The current primary and secondary of every touched tablet sync the write | One surviving full copy can retain the data under the [single-failure assumptions](availability-and-workload-isolation.md#failure-domains-and-guarantees). The affected tablet needs a safe replacement before the next acknowledgement. A temporary log replica cannot serve missing history. |
| Cluster with local WAL, RF=1, proposed opt-in for rebuildable data | The sole authorized owner of every touched tablet syncs the write | A lost disk can destroy acknowledged data for those tablets. No other node can serve that history or automatically take over from an empty directory. |
| Cluster with a remote WAL, research only | The log confirms all records for the request under its own replication contract | A replacement needs an independently recoverable checkpoint and the entire log tail. Query visibility can lag acknowledgement. |

RF counts **data replicas per tablet**. It does not count control-plane voters, gateway processes or backup archives. A three-node cluster can place two copies of each tablet on different nodes. A single machine running those processes is still one host failure domain. The proposed RF=1 cluster trades redundancy for lower replication work. It could have lower write latency, but it also has **less** failover capacity. It cannot solve the RF=2 pause when a replica fails.

## One engine in both modes

Keep one implementation of parsing, type checking, timestamp handling, series identity, quotas, compression, retention, query execution and coverage checks. The single-node binary runs these functions in process. A cluster distributes work over tablets. Both can run without an external message broker.

```text
Remote Write / OTLP metrics
    -> authenticate, resolve tenant and product, validate, admit
    -> route by stable series identity and placement epoch
    -> commit each tablet batch under the selected policy
    -> acknowledge when every required batch is durable

PromQL / range and metadata queries
    -> authorize scope, plan time windows and reserve resources
    -> read eligible tablet views, filter, aggregate and merge
    -> validate coverage and read authority, then return the result
```

| Work | Design constraint | Test that reveals a failure |
| --- | --- | --- |
| High cardinality and churn | Keep hot series state in memory, page inactive identities from a durable directory and compare complete labels on collisions. Expiring a hot entry must preserve the history of that identity. | Hold active load and points per second fixed. Rotate identities, bring old ones back, insert late samples and restart twice. Track RSS, catalog bytes per identity and lookup p99. |
| Ingest and compression | Batch synchronization and compact immutable parts without delaying small writers indefinitely. Account for data, indexes, WAL, compaction and replicated traffic separately. | Report acknowledged points/s, missed scrapes, write p99, CPU, physical bytes per logical sample and write amplification at a stated durability level. |
| Prometheus compatibility and query speed | Keep one reference semantics for both modes. Bound range scans, window state, subqueries and result bytes. Run eligible partial aggregations near the data. | Compare output, labels, timestamps and warnings with the [reference replay](../../engine/bench/promql/README.md). Test sustained writes with equally many completed short, long and high-cardinality queries. |
| Isolation and placement | Preserve tenant and product identity through routing, storage, quotas and scheduling. Reserve resources for WAL progress and repair while queries run. | Measure read and write p99 for a quiet tenant beside a busy tenant, then repeat across products within one tenant. Observe queue ages, memory, I/O and recovery separately. |
| Historical entity context, later phases | Share physical disks and recovery facilities while keeping dataset identities, indexes and retention independent. Join through versioned relationships valid at the observation time. | Replay a service move and a battery-cell transfer with late data. Check both sides of the transition and deny cross-scope access. |

### Adaptive placement

Start with the current fixed tablet count and [whole-tablet moves](../configuration.md#online-storage-expansion). Collect active identities, new series per second, write rate, query CPU, queue age, free disk and estimated move bytes per tablet and scope. A hot tenant can need more CPU even when its active series count is stable.

First produce a placement recommendation and its expected cost. Before moving, check disk headroom, the required copy count, distinct failure domains and concurrent repair. Limit bytes in flight and use a cooldown to avoid moving the same tablet back and forth. Keep the old owner authoritative until the existing copy, catch-up, fencing and coverage checks succeed. On failure, stop the move without publishing two owners. Prefer promoting a persistently busy product into a dedicated group over moving every small tenant that shares its placement. Automated moves follow comparison with the static plan. Splitting a hot tablet changes routing and remains a separate [scale-track design](../../ROADMAP.md#post-m1-phases-design-only-until-m1-closes).

## Proposed local WAL policy

The first choice would apply to **one newly created cluster**. A deployment would select a named policy that binds placement, durable acknowledgements, recovery and status. Do not expose independent knobs for replica count, write acknowledgements or read consistency. The two candidate local policies are synchronous RF=2 and explicit RF=1. The first implementation should keep the current RF=2 path unchanged.

1. **Create.** Default to RF=2. For RF=1 require an explicit loss acknowledgement and show the recovery procedure before initialization. Retain the cluster control plane, authenticated routing, leases and epoch checks even with one data owner. Replication alone cannot replace backups.
2. **Persist.** Bind the policy to cluster identity and require compatible peer versions before creating a new layout. Interpret existing cluster state as RF=2 and existing single-node state as single-node. Reject conflicting restarts, incompatible joins, unknown policies and unsafe restore targets before opening for writes.
3. **Enforce.** Check the policy at admission, placement, replication, recovery and final acknowledgement. A failure, timeout, capacity shortage or operator restart must never lower the required copy count. A mixed-tablet request can have durable subsets after a failure. Preserve retry identity and make replay idempotent.
4. **Recover.** An RF=1 owner can replay its intact local disk. If it disappears, fail affected queries and writes explicitly. On permanent loss, record the gap in the catalog. Restore an independent checkpoint and replay the tail, or rebuild the entire retained history from a verified source. Reconcile the per-tablet write positions and check late samples, corrections and deletions before clearing the gap. The latest sample timestamp cannot prove completeness. Without that source the data can be unrecoverable. For planned moves, keep the original copy until the new owner is durable and verified.
5. **Observe.** Expose selected policy, required and healthy copies, coverage gaps, commit progress, last successful sync and repair backlog. Show the weaker guarantee next to RF=1 in status, backup metadata and alerts. Count acknowledged loss, unavailability and duplicate replay independently.

**Shared clusters follow the strongest requirement.** If one product has a replayable archive and another sends the only copy of device readings, keep RF=2 for the cluster. Consider RF=1 only when every product can demonstrate a complete rebuild and tolerate the outage. Include the replay source and recovery work in the cost comparison.

No per-request, product or tenant override, live RF change or automatic conversion between modes is planned for the first version. A later migration needs its own copy, catch-up, verification, cutover and rollback design. RF=1 results cannot satisfy RF=2 release gates. If RF=1 produces no material resource benefit or its recovery boundary cannot be made unambiguous, keep it out of the product.

## Optional remote WAL experiment

The question for a remote WAL is whether accepting writes during storage disruption justifies another service and delayed visibility. Test it separately from local RF selection. An upstream Kafka connector feeding the existing RF=2 engine still pays for both local syncs. To change the acknowledgement boundary, a replicated log would have to become the authoritative source for recent writes.

- **Ingest.** Validate identity, schema and enforceable quotas before acknowledging. Route by stable logical shard, with ordered records for each shard and a fenced placement epoch. Include series definitions, timestamps, type information and retry identity. Acknowledge only after every required record is committed. Bound queue age and size per scope. Reject work if the log is unavailable or the recoverable backlog would exceed its budget.
- **Replay.** A storage owner restores a verified checkpoint, consumes the log and records the applied position with the data it makes durable. Replaying after a crash must not duplicate points, lose metadata or overwrite a newer revision. Persist the ownership epoch and deduplication state. A consumer offset alone cannot prove that the corresponding data survived disk loss.
- **Read.** Distinguish the acknowledged log position, the position applied to queryable state and the checkpoint recoverable on another host. A read requiring prior writes captures a position per relevant partition, waits for those positions and verifies historical coverage. Return an explicit timeout or gap if it cannot catch up. A weaker freshness contract would require a separate API decision.
- **Recover.** Demonstrate restore from independently durable shared data plus the retained log tail, including late writes, retention changes and tombstones. Monitor time and byte headroom before log expiration. Backpressure alone cannot preserve old records in a time-limited log. Extend retention or establish a recoverable checkpoint before truncation. A detected gap blocks claims of complete recovery.
- **Compare.** Include broker resources, network bytes, checkpoint storage, operational dependencies, lag to visibility, replay throughput and time to drain a backlog. Test loss of a broker, owner, consumer progress, checkpoint access and the whole local disk. Do not count an append to the log as a completed query.

[Kafka topic settings](https://kafka.apache.org/41/configuration/topic-configs/) distinguish the minimum in-sync replica count from the replicas that must acknowledge an `acks=all` write. [Kafka's replication design](https://kafka.apache.org/41/design/design/) does not require a disk sync on every write. Document this difference from local synchronous WAL results. [Mimir's ingest storage](https://grafana.com/docs/mimir/latest/get-started/about-grafana-mimir-architecture/about-ingest-storage-architecture/) illustrates offset-based read barriers. [GreptimeDB region failover](https://docs.greptime.com/user-guide/deployments-administration/manage-data/region-failover/) illustrates recovery using a remote WAL plus shared storage.

## Decision order

1. **P0.** Ship engine improvements against the current single-node and RF=2 baselines. Protect existing recovery behavior and isolate reads, writes, compaction and repair. Reproduce the [observed write p99 increase](../evidence/2026-12-15-promql-p0.md#longer-run) with fixed arrivals, a write-only control and matched successful query work.
2. **P1.** Compare adaptive placement with static placement. Separately prototype the local RF=1 option for replayable inputs. Use identical hardware, active load, churn, deadlines and injected failures. Report avoided work, lost acknowledged data, read and write downtime, restore time and operator intervention by policy.
3. **Research.** Only pursue a remote WAL if local measurements show an unmet need for continued intake and users can operate a broker and recoverable shared storage. Revisit additional local replication protocols only against a named failure target and cost budget.

Any change to a replication protocol, disk identity, lease, fence or commit watermark requires a separate design, failure model, compatibility plan and independent review. The [current release gates](../gates.json) still apply to the current product.

---

## W2 Write-Path Latency & Shared WAL Coalescing Design Comparison (2026-12-20)

**Problem**: On `6a2caef1` single-host baselines (Apple M4 Pro, APFS; plus earlier fixed Linux `c649f37c` in [`2026-12-15-engine-performance-and-catalog.md`](../evidence/2026-12-15-engine-performance-and-catalog.md)):
1. **`W2(b)` (`M1-G3`)**: On macOS APFS (3 receipts), `c=1` passes 6/6 (`1.067×`, `1.002×`), while `c=8` misses on `16/32_wal` (`fsync` excess `+0.004/+0.008`, `p99 1.240/1.156`, `32_wal` throughput `0.927`) because 16/32 tablets issue `59–60` fsyncs vs `57` for 1 tablet (`0.230–0.234` vs `0.223 fsync/req`) when slower 32-tablet encoding leaves out-of-order LSN gaps in `WalIo::coord.ready` and `append_with_late_batch` picks up at most one late batch. On fixed Linux (`c649f37c`), `c=1 32_wal` was `0.948` vs `0.950` (`tmpfs` pure CPU `27.65M` vs `38.97M` sps).
2. **`W2(a)` (`capacity.py` 2M)**: Wave 1 warm unpaced runs at `893,655 sps` (`2.238 s`), yet paced 5 s Waves 2–3 (`400k sps`) miss by `3.75 ms` and `9.81 ms` because batch `#99` (`due=4.950 s`) needs `http ≤ 42 ms` while `http` p50 is `56.8–60.3 ms`. Server stage counters prove `primary_group` (`43.50 ms` avg) is dominated by: (i) single-threaded `PRIMARY_RESOLVE` (`6.09 ms` avg, `max 18.35 ms`) holding `pool.read()` across ~11 paged tablets and blocking concurrent `pool.write()` calls, and (ii) `~11.5 s` (`~10.8 ms/group`) of `colocated.rs` `collect_until` idle sleep (`APPEND_LIMIT = 26 ms`, `ADVANCE_LIMIT = 14 ms`) across `primary_flush` (`12.57 ms` avg) and `commit_flush` (`8.61 ms` avg) vs `5.08 ms` `sync_data`.

| Candidate | Source | Core Idea | Fit for Hourwing S2 | Cost & Risk | Prototype Check |
| --- | --- | --- | --- | --- | --- |
| **A. Multi-tablet super-frame WAL** | [TiKV `raft-engine`](https://github.com/tikv/raft-engine) | Coalesce 32 tablet sub-batches into one shared WAL frame header (`11.1` vs `12.85 B/sample`). | Changes on-disk WAL format; requires versioned recovery & independent gate review. Does not fix `W2(a)` `PRIMARY_RESOLVE` lock hold or `colocated.rs` idle sleep. | Medium–High (format & crash-recovery surface). | `shared_wal_bench` + `wal_recovery_barrier`. |
| **B. Autonomous per-core commit** | Nguyen et al., *Moving on From Group Commit*, SIGMOD 2025 ([10.1145/3725328](https://doi.org/10.1145/3725328)) | Decentralized per-thread NVMe logs + commit causality clocks replacing centralized group commit. | Conflicts with D12 single node-wide WAL and current recovery/fence contracts; disproportionate for `v0.1`. | High (storage engine & protocol rewrite). | New WAL prototype. |
| **C. Causality-guided WAL drain + lock-free parallel resolve** *(Recommended)* | Inspired by [RocksDB Pipelined Write](https://github.com/facebook/rocksdb/blob/master/wiki/Pipelined-Write.md) decoupling | (1) Track exact `reserved_lsn: AtomicU64` on `WalIo` so `flush_ready` waits up to a bounded micro-window (`≤ 250 µs`) **only** when another batch in this process already reserved `batch_end + 1` or sits behind an out-of-order LSN gap (0 ns at `c=1`), and drain **all** contiguous late batches before `sync_data`. (2) Reduce per-sub-batch encode/stage CPU overhead without changing WAL bytes. (3) Snapshot `Arc<PrimarySeriesAllocator>` + `Arc<ReplicaSeriesDirectory>` under a `~5 µs` `pool.read()`, drop the lock, and resolve/flatten tablets in parallel on `product.fanout`. (4) Tighten/verify loopback `colocated.rs` wait caps against `capacity.py` 2M & `sweep-dash`. | **Zero** disk, WAL, manifest, `SeriesId`, or replication protocol format changes; preserves RF=2 dual-sync durability and fail-stop poisoning identically. | Low–Medium; localized to `wal.rs`, `store_pool.rs`, `runtime.rs`, and `colocated.rs`. | 3-receipt `shared_wal_bench` (`g3_gate.py`) + `capacity.py` 2M + `./tools/check.sh`. |

**Recommendation**: Select **Candidate C** (zero format changes). Candidates A and B require on-disk WAL or replication protocol changes barred from routine S2 implementation without a separate compatibility/TLA+ review.

**Implementation & Empirical Pruning (2026-12-20)**:
- **Kept** (verified across 3 alternating `capacity.py` 2M pairs + `sweep-dash`, zero disk/WAL/protocol changes):
  1. Hot-mapped zero-`pread` identity lookup (`PageFile::is_mapping_touched()` in `hourwing-faultfs` + `Run::bucket_range`/`Run::find` in `hourwing-tablet-contract`): skips ~13k `pread()` syscalls/batch when a mapping is already pinned by `LabelSlabs`, keeping cold runs on `pread()`.
  2. Lock-free single-threaded `PRIMARY_RESOLVE` (`PersistentTabletPool::primary_resolve_snapshot` + dropping `pool.read()` before lookup/flatten in `runtime.rs`): cuts `pool.read()` hold from ~6 ms to ~5 µs (`primary_prepare_wait`/`replica_prepare_wait` `0.00 ms`).
  3. Zero-copy validated WAL header write (`TabletWalHeader::encode_validated_into` in `format.rs`/`wal.rs`).
- **Tested & Reverted** (per `hourwing-steer` §3 non-regression rule):
  - `FanoutPool` 4-thread parallel `PRIMARY_RESOLVE`: contended on kernel `pread`/CPU cores and regressed `capacity.py` write p50 (`64.7 -> 83.5 ms`) and read p50 (`27.3 -> 108.8 ms`).
  - `WalIo` `reserved_lsn` / `preparing` sibling wait and multi-late-batch `while` drain: boosted `c=8` `1_tablet` throughput (`+25%` to `+48%`) more than `32_tablets`, distorting the `M1-G3` `32_wal / 1_tablet` throughput ratio downward (`0.927 -> 0.801 / 0.667`).
  - `colocated.rs` disabled (`Collect::Off`), 2-hop star rewrite, or tightened `14/7 ms` limits: increased `sync_data` counts (`2,270 -> 2,514–3,011`) and regressed write p99 (`81.5 -> 99–165 ms`) on the 3-node loopback ring (`Node 1 -> Node 2 -> Node 3 -> Node 1`).
- **Remaining structural boundaries requiring §6 decision**:
  - `W2(b)` (`M1-G3`): Pure-CPU `prepare + finish` difference on `32_tablets` vs `1_tablet` is only `11.6 µs` (`18.23` vs `6.61 µs`); the remaining gap is the `+16.2%` per-tablet WAL header byte overhead (`12.85` vs `11.06 B/sample`), requiring Candidate A (multi-tablet WAL super-frame format change) and independent gate review if `c=1 32_wal` on Linux remains below `0.950`.
  - `W2(a)` (`capacity.py` 2M): On one shared APFS SSD (`5.1 ms` `F_FULLFSYNC`), the 3-node loopback ring executes 5 serial sync rounds (`~25.5 ms`) plus ~15 ms CPU/RPC (`primary_group = 40.96 ms`), leaving `1.7–7.7 ms` tail lag on batch `#99` (`due = 4.950 s`). Re-testing on Linux/ext4 (`~1.7 ms` `fdatasync`, where `c649f37c` missed by `16.78 ms` before our `-4.25 ms` `primary_resolve` speedup) or approving R-03 Step 3 write pipelining (TLA+ protocol change) is the next structural decision.
