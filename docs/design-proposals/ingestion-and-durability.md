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
