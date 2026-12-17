# Distributed query execution

**M1 P0 · 2026-12-16** · [Roadmap](../../ROADMAP.md#p0--distributed-query-execution) · [PromQL semantics](promql-execution.md) · [Workload isolation](availability-and-workload-isolation.md)

The coordinator owns the answer. Storage owns the complete histories needed to compute individual series. Move a computation to storage when it can return an equivalent, smaller result without delaying writes or repair. This choice applies to each eligible part of the expression. A single-node deployment can use the same kernels without a peer exchange.

## What runs today

| Path | Where raw samples travel | What runs there |
| --- | --- | --- |
| Ordinary read | The coordinator fetches the selected series and samples | The full evaluator or a [tablet plan](../../engine/crates/hourwing-promql/src/pushdown/plan.rs) over the fetched views. A local partial aggregation can save CPU and memory while still transferring the raw input |
| Existing storage rate | The owning primary scans locally | Five-minute `sum(rate(...))` on an exact `_total` name with at most one grouping label |
| Storage windows | Each stable primary sends group states and one read ticket per tablet | [Eligible window functions](promql-execution.md#p0--aggregate-windows-on-the-owning-primaries), ordinary label matchers, multiple grouping keys and signed offsets. The [coordinator](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate.rs) retains a whole-query fallback |
| [Node-level extrema](#co-located-extrema) | Remote primaries batch up to four tablet replies and can combine aligned groups | Float window minima and maxima. Independent receipts survive merging. Wider instant results qualify when the compact state is small enough relative to the inputs |

The [first local comparison](../evidence/2026-12-16-storage-windows.md) found lower CPU and fewer peer bytes when aggregating many series into a small number of groups. A single-ID selection and an almost unique grouping key both cost extra work. The [window planner](#window-placement-feedback) uses feedback to avoid repeating those costs. Broader first-read estimates, additional mergeable operators, new counter shapes and the three-host evaluation below remain P0 work. Verified result caching and automated external comparisons remain P1.

## Where to compete with VictoriaMetrics

**First optimize recurring alerts that read fresh data from many series and return few groups.** Use the normal query endpoint with no precomputed series. A user should be able to change a filter or grouping without creating a recording rule. Place the reduction before the expensive transfer whenever the complete series is available on one owner. Keep the cost of the storage work visible.

The historical comparison used VictoriaMetrics Cluster `v1.158.0-cluster`. Its [range cache](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.158.0-cluster/app/vmselect/promql/eval.go#L1699-L1745) can serve the full range or reuse a prefix. For uncached work, [vmselect builds a storage search](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.158.0-cluster/app/vmselect/promql/eval.go#L1747-L1789), [receives metric blocks](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.158.0-cluster/app/vmselect/netstorage/netstorage.go#L1759-L1846) and [decodes the data](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.158.0-cluster/app/vmselect/netstorage/netstorage.go#L703-L724). Its [incremental aggregation](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.158.0-cluster/app/vmselect/promql/eval.go#L1880-L1914) can combine series during parallel rollup. The opportunity is to reduce bytes **before** that exchange. Block encoding, cache hits and the number of groups determine whether this pays off. Recheck this path against the version selected for the eventual comparison.

| Priority workload | Vary one dimension at a time | What would demonstrate an advantage |
| --- | --- | --- |
| Rolling alerts and ad hoc drill-down | Advance the evaluation time with each new batch. Vary matchers and grouping on the same data. Compare first execution, moving windows and a repeated identical warm query separately | Fewer cross-host bytes and lower tail latency for correct answers while writers and replication keep up. Report cache hits and storage CPU as well as coordinator CPU |
| Short-lived IDs and narrow time ranges | Hold active series, write rate and the last five minutes constant. Add expired series earlier on the same day, then on earlier days. Separately widen the query across days | A flatter increase in candidate IDs, decoded points, resident memory and p99 as unrelated history grows. Include index bytes per new identity and write amplification |
| One product in a busy shared cluster | Fix product A's data and query mix. Increase unrelated products, then apply a 10× write burst and a broad scan to B separately. Repeat across tenants. Compare shared and dedicated placement at equal total resources | Contact fewer owners for A where placement permits. Keep A's absolute and relative p99, successful throughput and queue delay stable. Report B's completions and outstanding work to expose starvation |

**Measure freshness separately from query latency.** The [initial probe](../evidence/2026-12-16-storage-windows.md#writes-at-a-fixed-offered-rate) queried a fixed range while writing a different metric. In the next trial write to the queried metric, embed a known value that changes the expected aggregate each cycle and keep an independent input ledger. At scheduled evaluation times record missing updates, time from acknowledgement to a correct visible result and missed deadlines. For latency comparisons use a common closed input interval, account for offsets and compare every output point. A fast answer that omits a required update cannot count as a successful evaluation.

The second workload follows the [high-churn effects documented by VM](https://docs.victoriametrics.com/victoriametrics/faq/#what-is-high-churn-rate). Its [date-aware index](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.158.0-cluster/lib/storage/index_db.go#L1968-L2003) already narrows some searches by day. Separate same-day churn from older data to isolate the benefit of [finer time pruning](high-cardinality.md#query-work-within-a-time-range). For the third workload, VM's [cluster layout](https://docs.victoriametrics.com/victoriametrics/cluster-victoriametrics/#architecture-overview) distributes tenant data across storage nodes. Hourwing's [router](../../engine/crates/hourwing-router/src/planner.rs#L1075-L1132) derives tablets from scope and time. Those tablets can still span every host. Count actual recipients and measure isolation before claiming a benefit.

**Controls matter.** Include one-ID reads, nearly unique keys and 53,300 returned groups. Keep each product's normal cache settings in the main comparison. Compare cold and warm states separately and label any diagnostic run with caching disabled. Verify that both engines interpret every expression and timestamp identically. Publish semantic differences and failed requests separately. Track steady ingest, index size and compression even when query latency improves. Only claim a win for a workload measured on both versions under the same conditions.

## Window placement feedback

The [coordinator](../../engine/crates/hourwing-cluster/src/runtime/window_cost.rs) chooses between remote partials and ordinary reads for eligible float windows. It leaves the original five-minute rate path alone. Every request still plans the authorized read, checks coverage and validates read tickets. The planner learns during execution without an extra statistics request, index scan or result cache.

1. **Use relevant evidence on the first read.** A verified instant result grouped by one label can identify a dimension with at least 128 groups on one tablet. A new instant expression with a nonempty exact match on that dimension may try an ordinary read first. The planner checks the same scope, catalog version, metric, label and overlapping input time. It stores only a hash, interval and timestamp in 64 slots for at most 30 seconds. This predicts a narrow lookup without assuming that the label is unique. Feedback for the specific expression takes precedence. Without either hint, start on storage.
2. **Check sparse results.** A single output may represent either one input or many. When a required nonempty equality produces at most one group across multiple tablets, schedule one ordinary evaluation on the next matching request. Record only a successful, verified observation. If the input grows, the ordinary evaluation can select storage for the following request.
3. **Estimate both alternatives.** Reuse the ordinary evaluator's series, label-byte and row counts. Estimate input cost as 16 bytes per series, its label bytes and eight bytes per point. Estimate partial cost from the symbol dictionary, group keys and sparse states. A step costs 13 bytes for extrema or 46 bytes for a floating aggregate, including its step index. Add 128 byte equivalents per tablet for dispatch. These values model relative cost. They do not measure compressed wire traffic or CPU. Prefer ordinary reads if a tablet would decline or the estimated partial cost is at least the input cost.
4. **Bound reuse.** A separate process-local table holds at most 512 expression entries. The key hashes the scope, catalog version, expression and evaluation settings, including grid width and step. Only overlapping input ranges are eligible. Entries expire 30 seconds after the original observation even under continuous traffic. A miss, collision, busy table or restart returns to the first-read policy. The table retains no labels, raw queries, samples, owners or tickets.

`hourwing_window_plans_total` reports `storage`, `sample_raw`, `raw_bytes` and `raw_groups` decisions. Compare these attempts with `hourwing_window_declines_total`, completed `hourwing_storage_window_queries_total` and the [peer byte counters](promql-execution.md#p0--aggregate-windows-on-the-owning-primaries). A successful ordinary read may still aggregate the fetched samples locally.

An unseen dimension can still incur a failed dispatch, and changes in input density can make a recent estimate wrong. A full placement model must also account for local versus remote ownership, queue delay, memory pressure and measured CPU.

In the [paired measurements](../evidence/2026-12-16-window-planner.md), a single-ID lookup became faster on both synthetic data and a fixed demo interval. Grouping the demo interval by ID removed one redundant dispatch per warm query but saved only about 0.1% of peer body bytes. Measure the cost of materializing and encoding large results separately. Retain a high-reduction control where both builds make the same placement decision to expose variation unrelated to plan choice.

## Co-located extrema

The [node reader](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate/node.rs) accepts up to four planned tablet reads for the same owner in one optional read-only RPC (method 33). It shares the expression and evaluation grid. Each tablet still checks its own route, minimum committed sequence, coverage, scope and read lease. The deadline is shared. The coordinator keeps one in-flight request per member. The existing read admission and memory limits apply. A peer that reports an unknown method can serve the original per-tablet RPC (method 12). A malformed frame, timeout or bad ticket invalidates the attempt.

Successful replies carry length-delimited ticket records and binary partials. This avoids serializing the binary state as a JSON array of decimal byte values. The per-tablet cap stays at 1 MiB. For small aligned outputs the owner compares the actual label strings and step indexes, then combines minima or maxima before transmission. It ships the combined values in the first batch and empty states with the remaining tickets. Disjoint keys, mismatched steps, nonfinite values, zero ties, large batches and insufficient scratch space keep the separate states. Sums and averages retain their original merge order.

The coordinator validates every expected receipt, including those with empty states. It discards all work when an owner declines. Track `hourwing_window_node_batches_total`, `hourwing_window_node_merges_total` and `hourwing_window_first_raw_total` alongside bytes and completions. A batch can save an RPC even if it saves no group states.

For [single-label instant extrema](../../engine/crates/hourwing-promql/src/pushdown/merge.rs), the coordinator borrows the actual group strings while folding states in tablet order. It charges the same group and label costs as the general merger. A repeated key within a tablet remains an error. The HTTP encoder formats an instant vector's common timestamp once and preserves the spelling of negative zero and nonfinite values.

The [paired experiment](../evidence/2026-12-16-node-windows.md) counts output groups separately from merged batches. A query returning every ID can save bytes by sending a compact maximum per ID even when no keys match across tablets. A three-group query can combine keys and still take longer. Use elapsed time, CPU and write acknowledgements alongside the byte count.

### Bounded pages for a single grouping label

A tablet can return one extremum per ID while saving most input bytes. Its general in-memory representation stores a label vector and a sparse step vector for every group. The [concentrated control](../evidence/2026-12-16-node-windows.md#returning-53300-groups) needed at least 13,325 groups on one tablet. Those expanded groups exceeded the 1 MiB limit before encoding.

The [paged implementation](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate/extrema.rs) handles instant minima and maxima with one grouping label on the compact path. It reuses the same pinned cursor, selector filters, sample deduplication, shifted bounds and stale handling. For inner float minima and maxima, the paged and multi-label paths share a [direct reducer](../../engine/crates/hourwing-promql/src/pushdown/tablet.rs). Other eligible functions still materialize samples for the regular step evaluator. The scan keeps one cumulative work budget and one ticket. A page holds up to 256 distinct output keys. Each entry borrows the label text from the pinned directory and stores the winning float and a link. Hash collisions require an exact string comparison. A late contribution can update a key on an earlier page. Missing labels share the unlabelled group.

Before adding a key, the owner checks the page allocations, index and conservative encoded size together against 1 MiB. The scan and evaluator scratch have separate node reservations. If the partial no longer fits, discard it and let the coordinator retry the whole query within the original deadline. Only the complete set of winners is encoded. The byte-saving test for wide results still applies. There is no extra RPC or continuation cursor.

The [coordinator](../../engine/crates/hourwing-promql/src/pushdown/merge.rs) retains encoded frames under the normal query budget. It validates one frame's dictionary, keys and steps at a time, comparing label text across tablets in the original order. Duplicate keys within a tablet invalidate the result. This still requires space proportional to distinct results. Range queries, multiple grouping labels and other aggregate states keep their existing representation. See the [four- and 32-tablet comparison](../evidence/2026-12-16-paged-extrema.md).

### Returning many distinct groups

Once all winning values are known, the gateway can release the input frames before sending the response. For eligible single-label instant minima and maxima it stores the label name once, concatenates sorted UTF-8 values and records an end offset and a float per group. An empty key represents the group with no label. The encoder writes these entries directly, avoiding a label map and a copy of the label name per output. The wire format between servers is unchanged.

The full vector still counts toward the point limit. The result reservation covers the larger of the original logical vector cost and the packed buffers' capacities before applying the HTTP output limit. The [encoder](../../engine/crates/hourwing-cluster/src/runtime.rs) shares string escaping, number formatting, truncation warnings, deadline checks and response accounting with the general path. Regression tests compare complete JSON responses, including statistics, across both representations.

### Latency of small grouped results

Three output groups can still require every owner to evaluate hundreds of series. The [critical-path trace](../evidence/2026-12-16-window-tail.md) separates scheduling delay on the last owner from work on that owner, final merging and ticket verification. It also compares the node batch with the previous per-tablet method on the same executable.

The [coordinator](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate.rs) runs one owner on the requesting thread, preferring local work. It sends the remaining owners to the existing peer worker pool. The idle worker limit controls retention. Admission and peer concurrency limits still apply to bursts. All tasks share a snapshot, deadline, restart signal and memory charges. Each owner issues one read at a time. Wait for every task before deciding whether to merge, retry or decline. Sort by logical tablet order before merging and verify every receipt before release.

For eligible instant extrema with zero or multiple grouping labels, reuse the projection already checked by the storage cursor. The [direct fold](../../engine/crates/hourwing-promql/src/pushdown/tablet.rs) takes the inner extremum per series before applying the outer extremum. It keeps the regular group budget and wire encoder. The one-label path still uses pages. The ordinary step executor handles ranges and other functions. No result or group state survives a request.

### Sharing query slots

An HTTP gateway can admit several PromQL requests while only a subset can run. At a 512 MiB process target there are two execution slots. A FIFO queue makes a point lookup wait for all earlier large queries, even when the lookup needs very little execution time. Just running a lookup after large queries exercises a different case. There may be no waiters at all.

The [dispatcher](../../engine/crates/hourwing-cluster/src/http_server/query_slots.rs) uses successful local executions to recognize two classes. A short instant query returned at most 4 KiB in at most 10 ms of worker time. A large request returned at least 64 KiB. These are scheduling hints. Neither the reply size nor the previous running time predicts the full cost of scanning a new window.

The gateway holds 512 direct-mapped entries. Each stores a process-keyed digest, class and observation time. Include the route, headers, query parameters and request kind. Ignore only the instant evaluation time. Skip hints when the key input exceeds 16 KiB. Collisions replace entries and observations expire after 30 seconds. A slower response that remains small cannot extend an earlier short observation. Authorization, planning and execution run again for every request.

An idle slot serves any arrival. When all slots are occupied, the next release may pass a run of known large requests to the first known short request. An unclassified request keeps its place. After two consecutive priority handoffs the oldest live request goes next. No running request is preempted. A cancelled receiver gives its permit back, including when cancellation races a handoff. Successful HTTP bodies keep the permit until their bytes are released. The admission cap, memory limits and deadlines still apply.

Compare `hourwing_promql_queued_total` (entries into the wait queue) with `hourwing_promql_prioritized_total` (priority selections, including a possible cancellation during delivery). Both count requests across this gateway without query or tenant labels. The [isolation experiment](../evidence/2026-12-16-read-isolation.md) measures elapsed time, overlap and large-query throughput at equal completed work.

### Consecutive short requests

**Status (2026-12-17): Reverted; not active in the current build.** A 1 ms hold on one gateway execution slot (plus per-class queue-wait counters) was tested after a known short waiter returned a response of at most 4 KiB while only known large requests were waiting. The [paired experiment](../evidence/2026-12-17-gateway-turns.md) did not meet the retention bar (at least 10% gain with at most 5% regression elsewhere):

- In the scheduling-only comparison, shared-gateway steady point p99 fell 3.4% while wide p99 rose 8.3%; bursts recorded 662–664 holds with zero direct claims.
- In the combined comparison (with compact extrema enabled), split-gateway burst point p99 rose 12.5% (calls over 30 ms rose 40 → 72 across all three pairs) and post-wide point p99 increased in all three workloads.

The 1 ms hold, timer alarm and its `hourwing_promql_slot_holds_total`, `hourwing_promql_slot_reuses_total`, `hourwing_promql_queue_grants_total` and `hourwing_promql_queue_wait_nanoseconds_total` counters were reverted; the `CompactExtrema` result encoding from the same report was retained (see [Returning many distinct groups](#returning-many-distinct-groups)). The exact reverse patch stays in [the evidence record](../evidence/2026-12-17-gateway-turns.json).

### Sharing storage read slots

**Status (2026-12-17): Reverted; not active in the current build.** An inline turn scheduler (`engine/crates/hourwing-cluster/src/peer_rpc/read_turns.rs`) was tested so a batched window worker could serve up to two waiting short ordinary reads between complete tablets when the sender and full serialized request matched a recent observation within 4 KiB and 2 ms. The [paired replay](../evidence/2026-12-16-storage-turns.md) did not meet the retention bar:

- None of the four concurrent point p99 medians reached a 10% reduction (split steady −8.7%, split burst −7.1%, shared burst −9.0%).
- Shared-gateway steady point p99 rose 5.9% (reproduced in the follow-up diagnostic, +4.2%), shared post-wide point p99 rose 6.2%, and split-gateway burst wide p99 rose 9.7%.
- Hashing the full serialized RPC (including minimum watermark and time bounds) misses whenever watermarks advance or evaluation windows move.

The module, its callers and the `hourwing_storage_lookup_*` counters were removed; the exact reverse patch stays in [the evidence record](../evidence/2026-12-16-storage-turns.json). Future storage-side isolation uses weighted queues that also reserve capacity for heartbeats, replication and WAL.

## Pick a physical plan

1. **Preserve the query contract.** Resolve the authorized tenant and product, output grid, shifted input intervals including lookback, and a routing snapshot. Keep the original expression, annotation positions, timestamp rules, output type and deadline. Select a single complete owner per logical contribution. A series split by migration cannot be evaluated as two independent histories.
2. **Identify mergeable subexpressions.** Record the required input labels, time dependency, grouping key, state type, merge function and finalizer. Unknown state types, lost labels and operators that depend on complete global order stay on the coordinator. Run the remaining expression exactly once over the merged output.
3. **Compare eligible placements.** Estimate filtered series, decoded points and label bytes from time bounds and available index statistics. Estimate groups per step on each tablet and on each host. Compare ordinary reads, per-tablet aggregation, and a merge across tablets on the same host. Include the largest worker's queue delay, CPU, bytes in flight, coordinator merge cost and live memory. Reject plans over budget. When the expected gain is marginal, prefer the cheaper ordinary read. Avoid a full catalog scan just to choose a plan.
4. **Execute within one request.** Bound parallelism by node and scope. Resolve duplicate samples before evaluating a series. Retain input only while needed by the current window. Use a bounded dictionary of output labels. Transmit typed states keyed by evaluation step and full grouping labels. Validate state types, labels, and step bounds before merging.
5. **Prove completeness and finalize.** Match every expected tablet exactly once, including empty results. Check the authorized scope, epoch, committed coverage, shifted interval and read tickets. A node-level merge must retain that proof for every contributing tablet. Reject any attempt with gaps or duplicated contributions. Preserve empty steps, diagnostics, and the distinction between missing and zero.

For a single step, one million input series with 60 samples each require up to 60 million sample visits. Ten tablets with at most 1,000 groups each could send at most 10,000 group states. Steps, label dictionaries, tickets, retries and encoding all affect bytes. If a query returns 53,300 distinct groups, even the final answer has that many keys. Estimate the two shapes independently.

## Operator contracts

| P0 operator | Storage work | Coordinator work and checks |
| --- | --- | --- |
| Windows over floats, first implementation | Apply matchers, deduplicate, compute each complete window, project grouping labels and update state | Merge `sum`, `min`, `max` or `avg` at each output timestamp. Preserve counts and numeric state for `avg` so unequal partition sizes are weighted correctly |
| Instant selectors | Apply lookback, staleness and timestamp selection per series before aggregation | Merge contributions at the requested step. Compare missing labels, stale series, empty groups and metric name handling |
| Additional counter windows | Handle resets, start timestamps, extrapolation and signed offsets per complete series before summing | Merge rates and diagnostics. Compare resets in only one series, sparse endpoints and nonfinite inputs with the ordinary evaluator |
| Classic histograms inside larger expressions | Compute eligible per-series rates and retain `le` with the other grouping labels | Merge matching buckets across all owners, then run `histogram_quantile` once per distribution. Never average local quantiles |

Keep native or mixed histogram support, joins, arbitrary subqueries and global ranking on the ordinary path until equivalent handling of values, annotations and costs is demonstrated. Any future state or capability negotiation follows the [upgrade policy](../compatibility.md).

## Load and failure behavior

| Event | Required behavior |
| --- | --- |
| Tiny selection or almost unique groups | Use an existing narrow posting when safe. Prefer an ordinary read when partial state would be large. Count work already spent on declined attempts |
| Older peer or unsupported shape | An unknown node method may retry the original per-tablet method. If a reader declines the computation, discard the whole attempt. Replan with ordinary reads if the original deadline, coverage and remaining request budget allow it |
| Skewed tablet exceeds its share | A partial-plan allocation can yield to the ordinary pooled limits. A hard request limit still rejects the query. Repeated work must be charged to the request |
| Cutover, expired lease, missing owner, stale ticket or malformed reply | Discard every partial. Require a fresh, complete authorized read or return an explicit error. Never mix attempts, double-count RF=2 copies or publish a prefix |
| Saturation or cancellation | Limit active tasks and queued bytes per tenant and product. Keep WAL, replication and control traffic progressing. Stop scans and release reservations on all exits. Measure checkpoint and repair progress |

Instrument chosen plans, bounded fallback reasons, candidate and decoded rows, input series, groups, state bytes, retries, reservations, queue wait and CPU per role. Avoid tenant IDs and query strings as metric labels. The [initial counters](promql-execution.md#p0--aggregate-windows-on-the-owning-primaries) measure completed peer bodies. Use host-level measurements to capture framing, abandoned attempts and retransmission.

## Acceptance sequence

1. **Reproduce locally.** Use the [storage windows probe](../../bench/product-path/README.md) and compare every label, evaluation time and value against a deterministic oracle and equivalent ordinary queries. Cover positive and negative offsets, missing labels, sparse steps, unequal group sizes, near-unique keys, one matching ID and older readers. Replay the [reference corpus](../../engine/bench/promql/README.md). Count refusals and lost coverage separately.
2. **Protect writers.** Run write-only and mixed trials at fixed arrival rates and equal successful query work. Increase offered write load to find sustainable throughput under the same latency, error and backlog constraints. Check acknowledged points after the run. Add skew, a busy second tenant, compaction, repair, handoff, peer loss and client cancellation before rollout.
3. **Measure on three independent hosts.** Pin hardware, versions, placement, cache state, input, query mix and timeouts. Alternate plan order and retain every round. Separate query traffic from replication and background work. Count each transfer once at the sender. Report physical bytes per successful query, failures, latency distributions, CPU, memory and backlog recovery. Repeat for strong reductions, about 53,300 returned groups, near-unique keys and selective reads.
4. **Compare with VictoriaMetrics after engine optimization.** Rerun both products under the same workload and record versions, hashes, replication and acknowledgement semantics. Check answers before latency. Keep [earlier comparisons](../../ROADMAP.md#comparison-after-the-engine-p0-work) tied to their original versions.

| Proposed target | Denominator and scope |
| --- | --- |
| At least 80% less cross-host query traffic | New plan divided by ordinary Hourwing reads, at most 0.20 for high-reduction queries. Include discarded work |
| No more than 5% lower sustained write throughput | Mixed-load Hourwing with the new plan divided by the ordinary plan, at least 0.95 at equal completed query work. Also publish the write-only control |
| Query p99 at most half of VM's | Paired runs on the same three hosts after optimization. Report each workload separately, including the large-output control |

These engineering targets are unmeasured on independent hosts. They do not amend [G6, G7 or G8](../gates.json). A plan with incorrect or incomplete answers is ineligible regardless of speed.
