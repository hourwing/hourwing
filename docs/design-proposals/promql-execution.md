# PromQL range execution under bounded resources

**M1 proposal, updated 2026-12-16.** The [PromQL P0 tasks](../../ROADMAP.md#p0--promql-range-queries-and-aggregation) cover local aggregation inside larger expressions and overlapping windows. The [distributed execution P0](distributed-query-execution.md) covers where to evaluate each operator, starting with storage-side windows and extending to selectors, counters and classic buckets. Caching and automated differential testing follow at P1. The [Prometheus 3.16.0 replay](../../engine/bench/promql/README.md) remains the semantic requirement.

## Implementation status

The [first matched comparison](../evidence/2026-12-15-promql-p0.md) records the baseline, both candidate modes, remaining failures and a range benchmark during writes.

The [range planner](../../engine/crates/hourwing-promql/src/pushdown/plan.rs) can split a single classic bucket sum from its consumer. It requires an exact `_bucket` name, a constant quantile and an eligible `sum by` over `rate`. It can pass through selected unary functions and operations with literal parameters. The [coordinator](../../engine/crates/hourwing-cluster/src/runtime.rs) still plans all reads against the original expression. It runs the ordinary tablet eligibility and coverage checks and supplies merged sums at exact evaluation timestamps. A bucket missing at a step cannot reappear through instant lookback. The suffix retains the original AST and diagnostic positions.

The [window evaluator](../../engine/crates/hourwing-promql/src/eval/windows.rs) borrows slices from ordered, immutable series that the source has already admitted. The tablet and coordinator paths share the check for ordered float windows without counter resets. A stale marker or a start time that must be suppressed requires a normalized copy. Native or mixed inputs use the existing kernels. The coordinator rechecks coverage on each selector read. It retains aligned subquery steps only within the current window and scope, charges for revisiting their rows and releases its reservations when evaluation finishes or fails. Set `Evaluator::reuse_windows` to false in [differential tests](../../engine/crates/hourwing-promql/tests/window_reuse.rs) to force materialization.

Those evaluator changes left the peer path intact. The [first storage windows](#p0--aggregate-windows-on-the-owning-primaries) reuse the existing partial request without changing its format. Streaming ordinary reads in smaller blocks and measuring contention across independent hosts remain open.

## Execution paths at the baseline

The [baseline on c47c29b2](../evidence/2026-12-15-promql-compat.md) found the same 266 scored failures in each mode under a separate Prometheus 3.15 comparison. Of 256 cases that reached a budget, 169 contained this pattern. The 169 are candidates for investigation. Only two were probed as pairs.

```promql
histogram_quantile(0.9,
  sum by (le, instance) (
    rate(demo_api_request_duration_seconds_bucket{method="GET"}[10m])
  )
)
```

| Existing path | What it can do | What stops this query |
| --- | --- | --- |
| [Storage-side rate](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate.rs) | A narrow five-minute sum of rates over an exact `_total` name with at most one grouping label | The example uses a classic `_bucket` metric, a filter, two labels and a longer window |
| [General tablet aggregation](../../engine/crates/hourwing-promql/src/pushdown/plan.rs) | Compute partials over pinned tablet views and merge them | The planner expects an aggregate at the root. The outer call hides an eligible sum |
| [Full evaluator](../../engine/crates/hourwing-promql/src/eval.rs) | Evaluate the complete expression over selected series | A range selector can collect, copy and charge the same samples at successive steps |

At the baseline, both probed sums matched the reference and incremented the general pushdown counter. The dedicated storage-rate counter stayed at zero. With the outer call present, both reached the sample limit. Track these paths separately so a local optimization cannot be mistaken for lower network traffic.

## P0 — Split a safe inner aggregate

Start with classic cumulative buckets, a constant quantile, one authorized scope and `sum by` retaining `le`. Reuse the existing [tablet evaluator](../../engine/crates/hourwing-promql/src/pushdown/tablet.rs) and [merge state](../../engine/crates/hourwing-promql/src/pushdown/accum.rs). The first implementation needs no new peer message.

1. **Plan the entire expression.** Walk from the root to a supported inner aggregate. Keep the surrounding expression, source positions, evaluation grid, lookback, label semantics and output type. Require a single unambiguous split. Start with a direct histogram call. Add enclosing functions and scalar operators individually after comparing their labels, annotations and errors.
2. **Read each logical series once per step.** Pin the authorized read views, check ownership and history coverage, and resolve duplicate points in source order. Pick one eligible copy of each contribution. Compute `rate` on each complete counter history before summing so a reset in one series cannot be hidden by another.
3. **Merge equal buckets.** Emit partial sums keyed by step and the full grouping labels, including `le`. Merge all contributions for each key. For the example above, sums for identical `(step, instance, le)` meet first.
4. **Reconstruct each distribution.** Gather all bucket bounds for `(step, instance)`, preserving the bounds as inputs. Run the existing classic histogram function once per complete group and evaluate the remaining expression. Averaging per-tablet quantiles would give the wrong answer. A missing bucket in the source follows Prometheus semantics. A missing tablet is a coverage failure.
5. **Return one complete answer.** Revalidate required read tickets and preserve timestamps, metric names, warnings and ordering. Discard uncommitted output and release reservations on cancellation or failed validation.

Use the full plan for cross-scope reads, a query spanning a promotion cut, changes to routing labels, dynamic parameters, mixed native and classic histograms, or any shape without a proven equivalent split. Plan the fallback before emitting results. An unsupported optimization may fall back within the original deadline and remaining budget. A failed admission, lost coverage or expired deadline must never trigger an unbounded second attempt.

## P0 — Reuse overlapping windows

With a ten-second query step, consecutive one-hour windows share 3,590 seconds of input. The [tablet path](../../engine/crates/hourwing-promql/src/pushdown/tablet.rs) already advances a lower bound. Extend that approach to ordinary float range selectors in the full evaluator.

- Read ordered samples in bounded chunks. Keep the live suffix and advance two cursors over `(T - range, T]`. Pass borrowed slices or spans to a bounded batch of evaluation steps. Release old chunks once no pending step needs them. Retain enough information for resets across chunk boundaries.
- Preserve stale markers, duplicate resolution, start timestamps, lookback and any predecessor required by the operator. Reuse a reset index for counter functions only after comparison with per-window evaluation. Keep the original accumulation order and compensated sum for `sum_over_time`. Sharing storage can still require visiting every value in every window.
- Use the full evaluator for unsupported modifiers, subqueries, histogram inputs or non-monotonic time access until their boundary rules are tested. Keep a test switch to force the original path.

### Resource accounting

Keep the current configured limits for before-and-after tests. The [current runtime](../../engine/crates/hourwing-cluster/src/runtime.rs) limits the full evaluator to 2,000,000 sample points and 10,000,000 units of work. First report the existing counters alongside the proposed ones. Charge a sample when it enters a retained block. Borrowing that same sample for another step adds no input point, but any repeated arithmetic still consumes work. Rereading an evicted block charges its input again. Keep output and intermediate allocations bounded independently. Report changes in admission decisions even when a query now succeeds.

| Resource | Charge and release rule |
| --- | --- |
| Scan | Charge decoded input and upstream work at each actual read, including rereads. Limit concurrent tablet requests and bytes in flight |
| Live memory | Reserve before retaining chunks, labels, spans, reset indexes, aggregate state and output buffers. Count shared backing storage once while live. Release on last use, error or cancellation |
| Evaluation | Charge actual visits, merges, sorting and generated labels even when a window borrows samples. Check cancellation inside long loops |
| Output | Bound grid size, result points, histogram weight and encoded bytes before publishing a complete response |
| Time | Carry one request deadline through admission, remote reads, computation, fallback and serialization |

Enforce node and tenant limits inside the [storage scheduler](availability-and-workload-isolation.md#contention-inside-storage). Make sample, work, label, pushdown-memory, node-memory and deadline failures distinguishable. Record the selected plan and fallback reason with bounded labels. Keep raw expressions and tenant IDs out of metric labels.

## P0 — Aggregate windows on the owning primaries

The pinned-view path can aggregate by tablet after the coordinator has fetched labels and samples. A storage-side plan instead computes the local window and its group state on the selected primary. The [local RF=2 comparison](../evidence/2026-12-16-storage-windows.md) records both paths separately. This synthetic example exercises a common alert shape without depending on a private dashboard.

```promql
max by (cloud, host, device) (
  max_over_time(probe_gauge{env="prod",host=~"h[0-7]",missing!="skip"}[1m] offset -59s999ms)
)
```

At evaluation time T the sampled interval is (T − 1 ms, T + 59,999 ms]. Output remains at T. Selection, routing, coverage checks and the read ticket all refer to the shifted input. An absent filter label compares as the empty string. Missing grouping labels are omitted. A filter-only value is never interned in the grouping dictionary.

1. **Plan a single scope.** Accept one exact metric name and ordinary label matchers. Use a global reduction or up to eight explicit grouping labels. Keep `without`, metadata grouping, `@`, subqueries, time modifiers and ambiguous metric names on the existing path. The original counter path remains limited to its five-minute sum of rates.
2. **Read locally.** Use the same stable primary, scope, epoch, committed coverage and deadline checks as the [rate reader](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate.rs). Do not split a moving series across owners. Deduplicate rows before evaluating the window. Accept signed finite floats and stale markers. Decline unsupported types, incompatible metadata, aliases and unsafe start timestamps. No new result cache is enabled for these windows.
3. **Merge by timestamp and label set.** The first operators are `sum`, `avg`, `min` and `max` over the `sum`, `avg`, `min`, `max`, `count`, `present`, `first` and `last` variants of `*_over_time`. Use the existing compensated float and count state for an average. Averaging per-tablet averages would weight unequal groups incorrectly. Validate operator, keys, step indexes and state types before merging. Preserve missing steps. Recheck all tickets before returning.
4. **Discard incomplete plans.** An older reader that does not recognize the optional [node method](distributed-query-execution.md#co-located-extrema) can still serve per-tablet windows. A peer declining the computation invalidates the whole attempt. Restart with ordinary reads under the original deadline. A failed lease, changed ownership or invalid reply cannot contribute a result. Preserve the existing 1 MiB per-tablet partial bound and the request's memory and work limits.

Each primary divides the existing series, raw row and label byte limits by the number of tablets assigned to the scope. Charge every label on a matching input, including labels absent from the output. A skewed tablet can fall back to the pooled limits.

**Avoid work on narrow reads.** A required equality such as `id="129"` can identify a small set before the [storage scan](../../engine/crates/hourwing-tablet-store/src/store_pool/rate_read.rs). Look for a complete posting of at most 128 IDs without scanning a cold directory. A miss or an oversized result uses the previous metric or time index. An empty string also matches absent labels, so it cannot drive this shortcut. The cursor still validates the metric, scope, watermark and all matchers. Compact index collisions and queued IDs can only add candidates.

**Compare bytes when many groups survive.** A tablet with more than 32 groups and more than half as many groups as selected series normally declines. For a single grouping label the ordinary partial path can also decline early when the first 128 keys are distinct and eight sampled postings are singletons. For instant minima and maxima on the [compact node path](distributed-query-execution.md#co-located-extrema), even one output per series can replace many samples. Skip the prefix veto and retain a wide batch only when twice its encoded size plus twice the 128-byte dispatch estimate fits the input estimate of 16 bytes per series, all selected label bytes and eight bytes per point. With one grouping label, [pages of 256 winners](distributed-query-execution.md#bounded-pages-for-a-single-grouping-label) share the 1 MiB allowance with their index and encoded frame. A decline discards the entire attempt and never truncates the answer.

`hourwing_storage_window_queries_total` counts completed storage-side window queries. `hourwing_storage_rate_queries_total` still counts only the old counter shape. The coordinator exposes `hourwing_peer_read_body_bytes_total` with `kind` set to `raw`, `partial` or `verify`. Sum the deltas for a complete isolated read, including discarded replies. These are completed synchronous peer request and response bodies. They exclude local reads, abandoned exchanges, transport headers, encryption and replication. Verification calls from concurrent writers can also increment the counters. Confirm physical network traffic separately.

Test both strong reductions and near-unique output. A 50,000-series input producing a few groups and an alert **returning** 50,000 groups put different pressure on the network. Measure read CPU, pending work, query p99, write acknowledgements, timeouts and rejected requests. Test fixed-rate writers alone and with the same number of successful queries. For a later three-host comparison, investigate at least 80% less inter-node traffic than the previous Hourwing path for strong reductions, query p99 at most half of VM's and at most 5% less sustained write throughput under mixed load. These are experimental goals. They do not change [release criteria](../gates.json).

## P0 — Extend storage execution

**Storage execution.** Extend the [storage-side plan](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate.rs) one capability at a time. Compare classic bucket selection, label filters, additional grouping labels and different windows. Require a complete series history, matching scope, authorized route, valid lease and epoch, coverage and read-ticket checks. Reject duplicate or missing contributions. Use the existing compatible path when a peer lacks an optimization. Any new wire state follows the [upgrade policy](../compatibility.md). Measure bytes transferred per query, storage CPU, query latency, write acknowledgements and repair progress.

Follow the [operator contracts](distributed-query-execution.md#operator-contracts) for lookback, reset handling, numeric state and finalization order. Compare raw and partial paths with the cache disabled. Include a case where the planner must decline because the output is nearly as large as the input.

## P1 — Cache repeated dashboards

**Instant float extrema.** After selecting visible origin winners and checking all matchers, the compact reader can consume the projected labels and float pairs directly for `min` or `max` over `min_over_time` or `max_over_time`. Reduce each series separately over the shifted, left-open window, skip stale values, then update the group in scan order. This preserves mixed inner and outer operations and the first signed zero on ties. An empty series creates no group. A new group owns its key. A repeated group borrows the lookup key. The [tail experiment](../evidence/2026-12-16-window-tail.md) distinguishes this from reusing a previous response.

**Time-slice cache.** Start with mergeable partial states at aligned evaluation steps. A slice owns each output point exactly once. Include all input dependencies, even samples before the slice needed for lookback or counter resets. Key entries by authorized scope, expression semantics, grid alignment, relevant options and source visibility. Extend the existing [rate-window proof](../../engine/crates/hourwing-tablet-store/src/store_pool/rate_window.rs) only when every contributing tablet can prove unchanged input. Validate against the current read before reuse, including warnings. Recompute uncovered steps.

A late write inside the dependency window, retention cut, repair, promotion, changed ownership or missing proof invalidates the affected entry. Bypass caching if an entry cannot be validated or reserved. Bound resident bytes and per-tenant use. A cache miss, eviction or restart always has a complete read path. Age alone cannot establish freshness.

## Acceptance and rollout

| Stage | Comparison | Evidence to retain |
| --- | --- | --- |
| P0 paired probes | Reproduce cases 88 and 1384 with and without the outer call in both modes. Require both full queries to match the reference at 10 s steps under the baseline settings | Path counts, values, labels, annotations, limits and refusals. Then report the 97 direct and 72 wrapped cases separately |
| P0 windows | Recheck the one-hour sum at 10 s and 30 s steps, and rerun all 33 Compliance budget cases, including the nine histogram queries without a sum | Both step sizes must produce the expected complete answer for the sum. Explain remaining refusals. Verify deliberately excessive scans, output, labels and work still stop |
| P0 correctness | Compare optimized and forced full execution within their common budget. Use reference results when the original path refuses. Replay random chunk boundaries, resets, stale samples, missing buckets, infinities, mixed inputs, interrupted reads and cancellations | Preserve the 2,434 directives with zero differences or blocked cases. Check result equality, explicit errors and release of reservations |
| P0 interference | Run matched short and multi-hour queries during ingestion, compaction, backfill and failover. Include vector matching and native histograms even when they use the full path | Report correct completions, latency, RSS, CPU, scanned samples, peak reservations, write p99 and backlog recovery under fixed resources. Follow the [isolation experiments](availability-and-workload-isolation.md#experiments-and-decision-rules) |
| P0 distributed execution | Compare ordinary reads and remote partials through the [acceptance sequence](distributed-query-execution.md#acceptance-sequence) | Report output groups, remote bytes, fallback work, storage CPU, tail latency and sustainable write throughput |
| P1 cache | Compare cold vs warm and cached vs uncached after mutations. Disable each optimization independently | Report cache bytes, invalidations, memory pressure and any result differences |

Run the pinned [external comparison](../evidence/2026-12-15-promql-compat.md) after each P0 change. At P1, automate both modes, record tool and reference revisions, adapter, seeds, exclusions, per-suite denominators and all failed case IDs. Reduce new differences to fixtures. Keep version-specific expectations separate from resource refusals. The external suite does not replace [G6-1](../gates.json).

## Source notes

The [GreptimeDB beta](https://github.com/GreptimeTeam/greptimedb/releases/tag/v1.4.0-beta.1) has a separate experimental native PromQL path. Its [aggregate split](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/promql/src/native/split.rs#L61-L171), [bucket routing](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/promql/src/histogram_eval.rs#L48-L54), [window spans](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/promql/src/range_eval.rs#L104-L155) and [randomized comparisons](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/promql/src/range_eval/tests.rs#L906-L957) inform this proposal. The [frontend range cache](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/frontend/src/instance/promql_rollup_cache.rs#L382-L405) and [fingerprinted physical aggregation cache](https://github.com/GreptimeTeam/greptimedb/blob/4398648f0af2ce3cc2960014c860d06266adc942/src/query/src/optimizer/slice_agg_cache.rs#L15-L25) are distinct mechanisms. Hourwing needs a visibility proof for its own storage and read contract.
