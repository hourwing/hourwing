# M1 proposal for high availability and workload isolation

**P0 scope, updated 2026-12-15.** Keep the current RF=2 cluster safe and responsive while improving [memory under churn](high-cardinality.md), ingestion, compression and [PromQL](promql-execution.md). Protect write progress from scans and repair, test handoff under load and measure the effects on other tenants. The [local WAL policy proposal](ingestion-and-durability.md#proposed-local-wal-policy) is a separate P1 decision. See the [roadmap](../../ROADMAP.md#upcoming-m1-engineering-backlog) and [中文产品设计](../product-design.md).

The original recovery design used `616fc775`. Measurements below identify their own builds. New roles, scheduling policies and selectable cluster replication remain proposals. The [current replication contract](cluster-architecture-decisions.md), [tablet invariants](tablet-engine-contract.md) and [formal gates](../gates.json) remain in force.

## What breaks today

| Observation | Design consequence |
| --- | --- |
| [Leader crash, one sample per request](../evidence/2026-12-12-m1-leader-crash-failover.md). Affected writes failed for up to 7.9 s in the candidate runs. No half-second bucket lost every write. | Measure affected and unrelated tablets separately. Aggregate throughput can hide an unavailable tenant. |
| [Single-host fault runs](../evidence/2026-12-13-single-host-failure-gate.md). With ten samples per request, one disk offline for 15 s produced 7.9–8.5 s without an ACK. With a slow disk, p99 reached 3.7–4.4 s and only 52–63 requests finished in 20 s, despite zero refusals. | Measure completed client batches and deadline misses. A live process with a blocked WAL can be as disruptive as a crash. |
| [Query credit probe](../evidence/2026-12-13-local-pressure.md). Oversized reads failed explicitly, released their budget and subsequent writes succeeded. | Test sustained competition for CPU and I/O separately from recovery after a rejection. |
| [50-round mixed run](../evidence/2026-12-15-promql-p0.md#longer-run). Both deployments completed 300 queries instead of 150. Write p99 rose 24% on a single node and 16% in the local cluster. | Measure the effect of finishing more work. Use fixed write arrivals and a second comparison with the same number and mix of completed queries. This same-tenant run does not measure G7-7. |

## High availability

### Failure domains and guarantees

One binary continues to support a single process with one replica and a cluster with two replicas per tablet. A single-node acknowledgement requires one local WAL sync. Disk loss can lose acknowledged data. An RF=2 cluster requires both members of the current tablet pair to sync before success. A control-plane majority authorizes placement changes. It cannot stand in for a missing data copy.

For host failure tolerance, spread three voters across independent hosts, place each pair on distinct hosts and disks, and provision a replacement on a third eligible host. Keep enough spare CPU, disk space, sync throughput and network capacity for the surviving nodes to carry the offered workload and repair. Provide at least two reachable instances per client-facing function behind health-aware routing. The two combined gateways may serve both functions. Starting all voters on one machine and adding storage later leaves that machine a single point of failure.

### Recovery decisions

| Event | Writes | Reads and return to service |
| --- | --- | --- |
| Planned stop | Stop new placement on the node. Check replacement capacity and historical coverage first. Transfer leadership if needed, revoke primary leases with acknowledgement and install the replacement through the existing control plane. Postpone the stop if the checks fail. | Drain in-flight work. Verify leases, pair health and coverage before stopping the next node. |
| Secondary disappears | Keep unrelated tablets moving. After safe reconfiguration, the primary and a new interim replica can acknowledge new writes while history catches up. | The healthy primary can still serve covered reads with a valid lease during detection. |
| Primary disappears or loses contact | Promote only an eligible survivor after the old lease is revoked or expires and the election safety window allows the change. Establish the second writer before acknowledging. | Strong reads wait or fail explicitly until a valid owner covers the requested range. |
| No quorum, no eligible second copy or insufficient disk | Refuse writes when authority or placement cannot be established. Never silently switch to RF=1. | Enforce the existing routing, lease, watermark and coverage checks even when a request is retried. |
| An interim member lacks history | The current pair can commit new writes. Keep the previous donor until both members have verified coverage. | Never fill an old gap with an empty result. A second failure before repair can make older data unavailable or permanently lost if the only complete copies are destroyed. |

**Slow disks need their own detection path.** Measure per-node WAL queue age, sync latency, replication delay and progress independently of heartbeats. Compare several windows against healthy peers under the same workload. Require a minimum sample count, sustained deviation and a healthy destination with spare capacity. A single spike triggers observation only. If all peers slow together, shed expensive reads and throttle background work before attempting moves.

1. Mark a suspect node ineligible for new placement. Keep its committed ownership in force. Distinguish network delay, a saturated worker pool and local sync stalls in diagnostics.
2. Trial a bounded set of moves using the [existing interim-replica transition](interim-wal-replicas.md). Recheck the epoch, lease, viable donor and destination capacity before each move. A timeout cannot revoke a lease. If a handoff cannot complete, stop new moves and report the blocking condition.
3. Stop expanding the move set if healthy-node queues grow or the write deadline worsens. Keep repair progressing. Re-admit after a longer healthy interval, verify the retained prefix, copy missing history, then rebalance gradually. Measure a flapping disk before choosing thresholds or enabling automatic moves.

**Bound retries at the ingress.** Keep one deadline per client request, cap queued bytes and attempts per tenant, refresh stale routes and back off with jitter. Retry only where the existing retry ledger preserves the original identity, payload, tenant and timestamps. Never replay a timed-out batch under a new identity or report success for a subset. Some writes can be visible after a timeout or 503. Expose an uncertain result, retain existing status semantics and verify exact retries. Do not retry malformed requests or turn quota rejection into a retry storm.

### Detection and handoff

Compare the current timeout with a detector that scores silence against recent heartbeat intervals. Run the new detector in observation mode first. Record both decisions, detection delay, false alarms, missed slow disks and time to clear suspicion under network jitter, worker saturation and restarts. Treat sparse history conservatively. Keep WAL queue age and replication progress visible even when heartbeats arrive on time.

Use a single active handoff per tablet. Check maintenance intent, current ownership and any in-progress move before scheduling a replacement. Coalesce duplicate triggers. After a timeout or leader change, read the committed epoch and transfer progress before retrying. Cancel a pending move only after verifying the original ownership, durable copies and coverage. After a committed change, resume from the current owner and preserve the donor until coverage is verified. A suspicion score cannot revoke a lease, authorize a promotion or reduce the required durable copies.

GreptimeDB's [heartbeat detector](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/meta-srv/src/failure_detector.rs#L104-L149) and [checks for maintenance and existing migrations](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/meta-srv/src/region/supervisor.rs#L587-L623) inform this experiment. Its [region recovery prerequisites](https://docs.greptime.com/user-guide/deployments-administration/manage-data/region-failover/) differ from Hourwing's local WAL and replica contract.

### Replication alternatives

**Keep the current RF=2 pair and on-demand interim replica for M1.** If a secondary disappears, its primary must wait for a replacement before acknowledging another write. A queue can hide this pause only when the client deadline exceeds the handoff time. Primary loss also requires safe leadership transfer. Prioritize healthy traffic, planned handoff and slow-disk isolation within this contract.

The [proposed local RF=1 cluster](ingestion-and-durability.md#proposed-local-wal-policy) would serve workloads that can rebuild lost data. It has no surviving peer for an unavailable tablet. Its results cannot count toward an RF=2 availability target. The [remote WAL experiment](ingestion-and-durability.md#optional-remote-wal-experiment) would change when writes are acknowledged and how reads catch up.

The following alternatives are deferred research. Reopen the comparison only for a specific unmet recovery goal. Match load, deadlines and fault schedules. Measure the fraction of batches completed on time, the worst acknowledgement gap, repair time, bytes stored and replicated per point, and steady-state write p99. Distinguish slow disks from failed members.

| Candidate | Benefit to test | Cost or counterexample |
| --- | --- | --- |
| Two complete copies plus on-demand interim WAL | Preserve the current storage cost and confirmation rule. | Detection and reconfiguration remain visible. The interim member cannot serve missing history. |
| Three complete copies, two durable acknowledgements | A slow follower could leave the fastest safe pair able to commit. | A third full copy costs disk and network. A newly elected primary must contain every committed prefix. Simply waiting for any two replies is unsafe. |
| Two complete copies plus a standing WAL-only member | Keep a third durable copy of recent writes without maintaining a third full index. | A vote or checksum cannot recover data. Prove log retention, replay, safe truncation, recovery of series definitions and retry state, and behavior when the log fills or the surviving full member fails. |

For either new protocol, model stale leaders, partitions, conflicting tails, interrupted recovery and rollback first. Require independent review of the proof, format compatibility and failure replays before adoption. No automatic one-copy fallback, new quorum setting or changed lease duration is proposed here.

## Separate ingest, query and storage

The [current CLI](../configuration.md#complete-cli-flag-reference) exposes `all`, `gateway` and `storage`. A gateway coordinates both reads and writes. Today operators can route those requests to different gateway pools at a proxy. Each gateway still accepts both kinds of traffic. The proposed `ingest` and `query` roles enforce the split inside the process.

```text
Remote Write / OTLP metrics        PromQL / metadata / exemplars
            |                                  |
     Ingest pool                         Query pool
     decode, admit, route                plan, merge, evaluate
            |                                  |
            +---------------+------------------+
                            |
                  Storage tablet owners
            WAL + replication | indexed scans
             checkpoint/merge | repair/backfill
                            |
                  Local disk and indexes

Embedded control plane -> placement, epochs and leases
```

| Proposed role | Client traffic and responsibilities | Scaling signal |
| --- | --- | --- |
| `ingest` | Accept writes, push and OTLP metrics. Authenticate, limit decoded bytes, route batches and aggregate outcomes. Storage retains final quota, ordering and commit authority. | Admission delay, oldest queued batch, decoded bytes and completed samples/s |
| `query` | Accept instant and range queries, Remote Read, labels, series, metadata, exemplars and exports. Plan bounded fanout, merge and evaluate. Charge export and large scans separately. | Time in queue, concurrent scans, bytes retained, deadline misses and p99 by query class |
| `storage` | Continue to reject direct client data traffic. Own WAL, indexes, read views, bounded pushdown, local maintenance and replication. | WAL sync p99, I/O backlog, scan bytes, free space and uncovered history |

Classify by API operation after resolving tenant paths and aliases. A POST can be a query. Reject wrong-role data requests with 403 before reading a large body or contacting storage. Preserve authentication and tenant authorization at each hop. Keep health and operational endpoints under their existing access policy. Role-specific readiness checks routing and serving capacity independently. A failed query pool must not remove healthy ingestion targets.

Keep `gateway` as the combined stateless role and `all` as the combined storage and client entry. New frontends carry no local durable state or votes. Deploy them alongside existing gateways, shift one traffic class at a time and route it back on regression. Do not forward between pools as an implicit fallback. Single-node mode retains one process and uses the same internal budgets without requiring new services.

### Contention inside storage

The existing [peer transport](../../engine/crates/hourwing-cluster/src/peer_rpc.rs) separates control and data connections. The [memory budgets](../configuration.md#process-memory-targets) already limit write credits and query buffers. Splitting frontend processes leaves the same CPU, cache, peer bandwidth and disk at storage.

| Work | Proposed scheduling policy | Overload response |
| --- | --- | --- |
| Control, leases and replication | Reserve workers and bounded RPC capacity. Keep bulk reads and history transfer out of the replication queue. | Stop accepting discretionary work before it exhausts control capacity. |
| Ingest and WAL | Reserve admission bytes, CPU time and sync opportunities. Bound outstanding work by tenant and tablet. | Backpressure early. Preserve existing 429 quota and 503 availability semantics. |
| Queries | Charge fanout, decoded bytes, evaluation scratch, output and pinned generations against node and tenant limits. Schedule bounded scan chunks fairly. | Cancel remote work on disconnect or timeout, release credits and fail explicitly. Preserve capacity for small queries during exports. |
| Checkpoint and compaction | Reserve minimum progress, cap concurrent I/O and account for temporary disk use. | When WAL or part debt grows, slow new admissions before space runs out. |
| Repair and balancing | Guarantee repair bandwidth. Limit bytes in flight per source and destination. Give missing coverage priority over optional moves. | Pause balancing first. Resume repair from verified progress after interruption. |

Size reservations within one node budget. Unused capacity can be borrowed until the next bounded work unit. A scheduler cannot preempt a blocking disk sync. Measure queue age and in-flight I/O separately, and isolate devices where software limits are insufficient. Pushdown stays subject to the same read budget as raw scans. Keep [strong-read selection](../../engine/crates/hourwing-router/src/planner.rs) intact. A secondary needs the required watermark and coverage to be eligible.

### Comparing schedulers

GreptimeDB [separates query and ingest runtimes on data nodes](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/common/runtime/src/global.rs#L299-L361) and offers an [optional weighted scheduler](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/common/runtime/src/global.rs#L41-L65). Compare three configurations on Hourwing under identical total CPU, memory, disk and network limits.

1. Keep the current workers and record queue age, in-flight bytes and completions by workload.
2. Give queries, writes and background compaction separate worker pools with bounded queues. Preserve independent capacity for heartbeats and replication.
3. Test weighted queues for bounded query and write tasks, allowing idle capacity to be borrowed while preserving the same control and repair reservations. Measure starvation and idle time before choosing weights.

Run the [paired histogram queries and one-hour window](../evidence/2026-12-15-promql-compat.md#paired-probes-outside-the-score) with and without local aggregation while writes continue. Repeat with a stalled disk and backfill. Check both process-local contention in single-node mode and the cost of moving work from gateways to storage in cluster mode. Additional frontend capacity cannot remove a device queue.

## Experiments and decision rules

These development comparisons use the current single-node and RF=2 contracts. Run failure and repair cases on the cluster. Do not attribute a change in tail latency to an execution plan when the two plans completed different amounts of work. These experiments do not close a formal gate.

1. **Fix the comparison.** Record commit and binary hash, topology and failure domains, CPU/RAM/I/O limits, series count, churn, batch width, deadlines and offered load. Compare combined gateways, separately routed gateways and dedicated roles under the same total budget. Repeat with and without storage scheduling. Keep RF, acknowledgement and query semantics identical. Run each case three times, preserve raw receipts, medians and failing runs.
2. **Measure interference both ways.** Establish write-only and read-only controls. Drive writes on a fixed schedule independent of acknowledgement latency. Run identical query arrivals, then match the mix and rate of successful queries within both engines' capacity. Report refusals, timeouts, sample counts, bytes and p99 separately. Add a large scan, a 10× noisy tenant, compaction and backfill individually and together. Repeat with fixed and rotating labels, between tenants and between two products in one tenant. Track time for queues and repair to return to baseline.
3. **Inject one fault at a time.** Use [failover](../../bench/product-path/failover-probe.py), [failure](../../bench/product-path/failure-gate.py), [mixed-load](../../bench/product-path/mixed-scale.py) and [query-budget](../../bench/product-path/query-budget.py) probes as starting points. Add planned stops, primary and secondary crashes, leader isolation, slow and flapping disks, loss of each frontend, failed handoff and interruption during repair. Include both narrow and multi-tablet writes. Repeat during sustained query load.
4. **Count service and safety separately.** Use fixed-rate arrivals so stalls remain visible. Record the longest interval without a successful ACK and the time to restore two full copies. From fault injection, time the first successful write and first complete read separately. Also report sustained recovery for each as the start of the first five consecutive one-second windows in which every scheduled probe of that kind succeeds within its deadline. Schedule at least one probe per window per class. Mark unfinished runs as unrecovered. This reporting convention sets no RTO threshold. Break out affected tablets, unrelated tablets and whole client batches. Reconcile every acknowledged point after failover and restart. Check missing, duplicate and wrong values, uncertain writes, exact retries, stale-owner rejection and both replicas' coverage. Exercise a second failure before backfill and require explicit errors for missing history.

| Decision | Evidence required |
| --- | --- |
| Continue the RF=2 recovery work | Preserve the existing local failover bounds for planned stops (under 1 s of refusals) and crashes (about 10 s). Aim for zero planned refusals. In the same slow-disk test, require more completed writes and lower p99 than baseline, without new timeouts, lost ACKs or stalled repairs. |
| Enable separate roles | Verify role routing, tenant isolation, cancellation, overload, independent scaling and rollback. With spare capacity and no shared storage fault, saturating or stopping one frontend pool must cause no failures in the other. |
| Rehearse before increasing load | Apply the [G7-7](../gates.json) shared-group comparison locally. Check tenant A write and query p99 separately against 1.10× A alone under 10× tenant B load. Repeat on independent hosts for formal acceptance. Report same-tenant interference separately. Show bounded backlogs and recovery to baseline after pressure ends. |

Single-host results only qualify a candidate for further testing. Formal G7 requires independent hosts, zero acknowledged loss under its single-host failure model and **separate measured read and write recovery times**. G7-2 has no approved numeric RTO yet. G8 retains its own expansion criteria. Independent review is required for formal decisions and changes to replication, fencing, leases, commit watermarks or storage formats.

---

## W5 Storage Weighted Scheduler & Multi-Tenant Isolation Comparison (2026-12-20)

- **Problem statement**: On `7120f02e`, `product.rs` dispatches control/heartbeat, `REPLICATE`, `READ`/`READ_PARTIAL_RATE`/`READ_WINDOW_NODE`, and `BACKFILL`/`ENROLL` onto the shared Tokio blocking pool; `peer_rpc.rs` gates `REPLICATE` and reads behind flat FIFO semaphores (`data`, `reads`, `read_waiters`); `PrimaryWrites` (`write.rs`) dequeues competing scopes FIFO; and `http_server.rs` keys `QuerySlots` only by `namespace` (not product `RouteKey`). Under 10× noisy-tenant writes (`v7` G7-7 pre-filled: `A_query` `1.063×`, `A_write` `1.232×` on shared single disk, [2026-12-08 report](../evidence/2026-12-08-m1-g7-v7-query-pushdown-and-vm158.md)) or heavy wide scans, a noisy tenant or sibling product can saturate storage read slots, starve quiet-tenant reads/writes, and share blocking workers with heartbeats and replication.

| Candidate | Source & Core Idea | Fit to Hourwing (`v0.1` Zero Format/Wire Changes) | Implementation Cost & Risk | Small-Prototype Verification |
| --- | --- | --- | --- | --- |
| **A. Hierarchical Reserved-Lane + Weighted Fair Storage Scheduler (Recommended)** | Combines **mClock/dmClock** reservations + proportional weights (Gulati et al., *OSDI 2010*), **2DFQ** multi-cost fair queuing (Mace et al., *SIGCOMM 2016*), **TiKV Resource Control** per-group storage priority queues ([PingCAP Design](https://github.com/pingcap/tidb/blob/master/docs/design/2022-11-25-global-resource-control.md)), and **ScyllaDB** scheduling groups. Reserves dedicated non-blocking worker lanes for `Control/Heartbeat`, `Replication`, and `WAL Writes` (`PrimaryWrites`), adds a work-conserving per-`ScopeId` weighted fair queue with quiet-scope headroom for storage reads (`READ`/`READ_PARTIAL_RATE`/`READ_WINDOW_NODE`) and low-weight lane for `Backfill/Maintenance`, adds scope-fair priority + write pacing in `PrimaryWrites` without breaking hybrid coalescing, and upgrades HTTP `QuerySlots` to two-level `(namespace, route_key)` fairness. | **High**: zero disk, WAL, manifest, or peer RPC wire changes (every read/write payload already carries `ScopeId`); 100% rolling-upgrade compatible; work-conserving so single-tenant workloads keep full width (`≤ 5%` regression). | **Medium** (~400–600 LOC in `hourwing-cluster`). Risk: over-throttling a single noisy tenant when idle or fragmenting WAL group commits (mitigated by keeping single-tenant 100% work-conserving and preserving cross-tenant WAL coalescing while prioritizing quiet scopes first in group claims). | Unit tests proving reserved lanes never block under 100% read/backfill saturation + `ScopeId` WFQ preemption + 3-node RF=2 `tenant-isolation.py` (`tenfold`, `wide_scan`, `reserved`). |
| **B. Centralized Reactive Control Plane (Retro-style)** | **Retro** (Mace et al., *NSDI 2015*) & **HARE** (*FAST 2026*): collect per-workflow slowdown / miss-ratio telemetry across nodes and dynamically push token-bucket rates from a central controller. | **Medium-Low for `v0.1`**: requires cross-node telemetry aggregation and feedback loops (`100–500 ms` control lag), cannot prevent sub-50 ms burst saturation of local storage read/blocking pools on its own. | **High** (control-plane feedback loop, tuning stability, oscillation risk). | Better suited as a `v1.0+` layer on top of Candidate A's local enforcement. |
| **C. Separate OS Processes / Dedicated `ingest` & `query` Frontend Roles Only** | Frontend role split (`availability-and-workload-isolation.md` above) + **CockroachDB Serverless** (*SIGMOD 2025*) virtualized gateway isolation. | **Insufficient alone**: separating HTTP frontends leaves shared storage threads, read semaphores, and `PrimaryWrites` queues unprotected against a noisy tenant reaching storage through a separate gateway. | **Medium**, parked in `HOURWING-PLAN.md` §5 until storage-side isolation (W5) proves insufficient. | Tested separately when frontend isolation is needed. |

- **Decision**: Adopt **Candidate A** — build `StorageScheduler` (dedicated reserved lanes for `Control/Heartbeat`, `Replication`, and bounded `Maintenance`; work-conserving per-`ScopeId` weighted fair read queue inside storage; scope-fair scheduling in `PrimaryWrites`; and two-level `(tenant, product)` fairness in `QuerySlots`). Measure baseline `7120f02e` + A/A noise floor first via `bench/product-path/tenant-isolation.py`, then measure paired before/after across 10× writes, wide scans (cross-tenant & same-tenant cross-product), and reserved-lane saturation.

---

### W5 follow-up on replicated writes (2026-12-21)

The [single-host traces](../evidence/2026-12-20-w5-tenant-isolation.md) show that B can start replication during A's final primary branch even when the local queue was clear at dispatch. A late arrival may also be a consequence of a slow A write. Measure which operation held the same filesystem session before choosing a remedy.

| Candidate | Fit and cost | Smallest useful test and risk |
| --- | --- | --- |
| Attribute barriers by activity, following [RocksDB I/O tagging](https://rocksdb.org/blog/2025/09/25/io-tagging.html) | High fit, low cost. Link primary, replica and maintenance spans to individual exclusive session holds. | Start here. Intersect wait and hold intervals in one process and session. Leave unobserved time unattributed. Tracing can perturb latency. |
| Account for receiver pressure at the sender, following [CockroachDB replication flow control](https://www.cockroachlabs.com/blog/admission-control-unexpected-overload/) | Medium fit, high cost if fresh peer feedback needs a protocol extension. | Replay the observed grant times against receiver occupancy first. A slow receiver can stall unrelated work. Keep replication itself independent of admission. |
| Coordinate foreground and background work, inspired by [HATS, FAST 2026](https://www.usenix.org/conference/fast26/presentation/ren) | Medium fit, medium cost. HATS coordinates reads and compaction. Applying bounded maintenance yields to small RF=2 writes is an unverified adaptation. | Only test this if maintenance holds explain the waits. Check backlog, memory, deadline and restart costs so that delayed work stays visible. |

Keep the existing write and query limits in all four cells. Keep the original burst, offered load, reserved lanes and durability checks.

## W6 Recovery Under Sustained Load Implementation Summary (2026-12-20)

Implemented without changing disk, WAL, manifest, or Raft-command formats (see [rolling-upgrade and W6 evidence](../evidence/2026-12-13-rolling-upgrade.md#6-w6-recovery-under-sustained-load-2026-12-20)):

1. **Raft Pre-Vote**: Enabled `openraft` `enable_pre_vote: Some(true)` and added side-effect-free `peer_rpc::PRE_VOTE` (`35`) with unknown-RPC fallback so mixed-version clusters remain rolling-upgrade compatible while blocking term inflation from isolated followers.
2. **Relative Slow-Disk Evacuation (`SlowDiskMonitor`)**: Attached optional `sync_health` deltas (`DATA_SYNC` / `FULL_SYNC`) to `StoragePresence` heartbeats. The leader flags a node only after `>= 3` consecutive windows with `avg_ms >= max(35 ms, 3× peer_median)` while `>= 2` healthy peers exist, then reuses `CpRequest::BeginRebalance` via `Transfer::choose_with_slow` (Priority 1 zero-copy primary handoff `<= 16`, Priority 2 bounded secondary evacuation `<= 4` with donor retention, Priority 3 gradual rebalance after healthy hysteresis and exponential idle cooldown).
3. **G6 `v3` Matrix & Sustained Rolling-Restart Verification**: Extended `SimCluster` and `g6_seed_matrix.rs` with `Profile::V3` (`planned_stop`, `short_stop_return`, `long_stop_backfill`, `1,000 × 30` with `0` violations), verified `w6_slow_disk_evacuates_primaries_and_secondaries_under_writes_with_zero_acked_loss`, and re-verified `rolling-upgrade.py` (`--down 1` and `--down 10`, `0` refusals).
