# PromQL compatibility and paired range queries

On 2026-12-15, single-node Hourwing and a cluster on the same Mac produced identical scored failure IDs and categories. **256 of the 266 failures in each run reached a resource limit.** The [case IDs, counters and hashes](2026-12-15-promql-compat.json) support the [M1 execution proposal](../design-proposals/promql-execution.md). These are development measurements. [G6-1](../gates.json) still uses the separate [Prometheus 3.16.0 replay](../../engine/bench/promql/README.md).

## Scope and scoring

- Hourwing `c47c29b2`, debug build, Rust 1.88.0, macOS arm64. Run each mode separately in a new data directory with the default query budgets. Single-node runs one copy. The cluster runs one gateway and three storage processes with RF=2 on the same host.
- [GreptimeTeam/promql-compat at ef444b4](https://github.com/GreptimeTeam/promql-compat/tree/ef444b4403045200f64fd28d90c32c170c3d211b), Go 1.26.7, Prometheus module `v0.315.0`, eight workers, seed 1, 2,000 generated cases. The local target adapter used `/api/v1/write`, `/api/v1/query` and `/api/v1/query_range` with a fresh `X-Scope-OrgID` per dataset. The adapter selected the target and endpoints only. Native histogram samples were omitted as in the harness's Greptime target.
- Use the tool's strict scoring. Exclude a case once if any of its tags match the exclusions in the JSON. Count the worst check per case. Both sides returning an error with differing messages counts as a pass in this profile, including one Compliance case and 14 generated cases. The three suites have different exclusions and workloads. Report each separately.

| Suite | Single-node | Local cluster | Excluded per mode | Failed per mode |
| --- | ---: | ---: | ---: | ---: |
| Upstream corpus | 851/852 (99.88%) | 851/852 (99.88%) | 1,391 | 1 |
| Compliance | 506/539 (93.88%) | 506/539 (93.88%) | 0 | 33 |
| Generated | 1,767/1,999 (88.39%) | 1,767/1,999 (88.39%) | 1 | 232 |

Each mode had 255 budget-only failures, ten result-only failures and one case with both. A case can include several checks. The 265 budget refusals in each run affected 256 distinct cases. Grouping by case gives 245 sample limits, nine evaluation-work limits, one pushdown-memory limit and one generated-label limit. All 33 Compliance failures hit budgets, including nine `histogram_quantile(q, rate(...))` queries with no intermediate sum. A refusal leaves the result of that check unknown.

## Which expressions reached the sample limit?

Parse the original expression of each scored budget case with the pinned Prometheus parser. Find a `histogram_quantile` whose vector argument is a `sum by` retaining `le` over `rate` of a range selector. Unwrap parentheses. Count once per case. The JSON stores the numeric suffix of `fuzz:1:N` and `compliance:N` for the budget groups, and full IDs for the overlapping result-difference list.

- **97** generated cases have this histogram call at the root. Another **72** wrap it in a larger expression.
- For these 169 cases, all 338 instant checks passed and all 169 range checks reached the sample limit in each mode. Windows ranged from one to ten minutes. These counts describe inputs to test. They cannot predict how many cases an optimization will fix.

## Paired probes outside the score

Use the harness's [probe mode](https://github.com/GreptimeTeam/promql-compat/blob/ef444b4403045200f64fd28d90c32c170c3d211b/cmd/promql-compat/probe.go#L20-L66) on the seed-1 demo data with `--probe-time 40m..110m/10s` (421 steps). For cases `fuzz:1:88` and `fuzz:1:1384`, first pass the two sums below to `--probe` separated by `;;`. On a fresh instance, wrap each in `histogram_quantile(0.9, …)` and repeat. Exact expressions are in the JSON. The adapter and full raw reports were local to this experiment. Repeating the comparison with this upstream revision requires the target mapping above.

```promql
sum by (le) (rate(demo_api_request_duration_seconds_bucket[5m]))
sum by (le, instance) (rate(demo_api_request_duration_seconds_bucket{method="GET"}[10m]))
```

| Queries | Single-node | Local cluster | Successful pushdowns per mode | Dedicated storage-rate executions per mode |
| --- | --- | --- | ---: | ---: |
| Two sums | Both matched | Both matched | 4 | 0 |
| Two original histogram queries | Both reached sample limit | Both reached sample limit | 0 | 0 |

Each probe executes a comparison and fetches the response again for display. Two expressions produce four product requests. Use the individual check results for correctness. A zero exit code records completion. The [fallback counter](../../engine/crates/hourwing-cluster/src/runtime.rs) increments after a successful evaluation, so zero cannot exclude a failed attempt.

Host memory detection matters. An initial restricted run could not read the host capacity and fell back to 1 GiB. A repeat under that restriction showed a 21.75 MiB gateway query pool and node-memory refusals for both forms of case 88. The paired runs above detected 48 GiB and recorded zero node-memory refusals. No query limit was raised.

A separate single-node probe of `sum_over_time(demo_memory_usage_bytes[1h])` on the same time span reached the sample budget at 10 s steps and matched the reference at 30 s steps. The two step sizes request different output grids.

## Interpreting result differences

Generated cases 548 and 1800 exercise a positive infinite maximum. [Prometheus 3.15](https://github.com/prometheus/prometheus/blob/v3.15.0/promql/quantile.go#L717-L741) interpolates even at zero weight, yielding NaN in these cases. [Prometheus 3.16](https://github.com/prometheus/prometheus/blob/v3.16.0/promql/quantile.go#L713-L747) and [Hourwing](../../engine/crates/hourwing-promql/src/aggregate.rs) return the selected value directly. The expected series for `type_and_unit.test:265` also change between the two corpus versions. Retain the 3.15 scores and test version differences against the intended target.

Other observations concern hyperbolic functions, generated value labels, ranking and metric names. Their causes need individual confirmation. This comparison measures neither GreptimeDB performance nor independent-host behavior.
