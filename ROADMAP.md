# Hourwing product roadmap

**[Product progress and timeline](https://hourwing.com/roadmap/?lang=en) · [产品进展与路线](https://hourwing.com/roadmap/?lang=zh) · [Shared-cluster comparison (2026-12-30)](https://hourwing.com/?lang=en#cluster-comparison) · [共享集群对照（2026-12-30）](https://hourwing.com/?lang=zh#cluster-comparison)**

Follow the website for milestones, dated measurements and planned work. For a specific build, check the [gate ledger](docs/gates.json), [test reports](docs/README.md#evidence) and [changelog](CHANGELOG.md).

## Releases

- **v0.1.0** is the planned developer preview and first compatibility baseline. Unreleased builds can require a full restart or a new data directory. Check the [upgrade policy](docs/compatibility.md) before changing versions. Experimental tenant latency isolation is off by default and deferred past `v0.1.0`; if hosted macOS ARM64 runners are unavailable at release time, `v0.1.0` publishes Linux (`x86_64`/`aarch64`) artifacts only and marks prebuilt macOS (`aarch64-apple-darwin`) archives unverified (build from source on macOS).
- **v1.0** requires independent-host validation and a published compatibility policy for wire and storage formats.

## Deployment modes

A [single node](docs/configuration.md#single-node-mode) syncs one local WAL before acknowledging a write. Losing its disk loses that copy. A [cluster](docs/configuration.md#5-durability--fail-closed-contract) waits for both replicas of every affected tablet to sync. A timeout leaves the write outcome uncertain. Processes on one machine share a failure domain.

<a id="upcoming-m1-engineering-backlog"></a>
<a id="p0--distributed-query-execution"></a>
<a id="p0--promql-range-queries-and-aggregation"></a>

## How to read the results

Compare builds using the same workload, resources and acknowledgement guarantees. Check the [churn benchmarks](docs/design-proposals/high-cardinality.md#frozen-single-host-churn-benchmarks-2026-12-17), [distributed query criteria](docs/design-proposals/distributed-query-execution.md#acceptance-sequence) and [PromQL replay](docs/evidence/2026-12-15-promql-p0.md) for the scope of each result. A [planned restart](docs/evidence/2026-12-13-rolling-upgrade.md) must keep each write-refusal burst below one second. Rolling upgrades between released builds must meet the same bound. For the latest verified shared-cluster comparison (2026-12-30, Hourwing dev build `6ac49a7c` vs VictoriaMetrics `v1.159.0-cluster`, five Burstable worker nodes with three storage, one frontend and one load generator, RF=2, 200,000 active series client-paced at 20,000 samples/s, unranked overall with paced writes, write latency, native `rate()` and CPU unranked), see [hourwing.com/?lang=en#cluster-comparison](https://hourwing.com/?lang=en#cluster-comparison) ([中文](https://hourwing.com/?lang=zh#cluster-comparison)). Earlier single-host measurements remain archived by date and revision and are not mixed with shared-cluster runs.

<a id="comparison-after-the-engine-p0-work"></a>
<a id="p1--scale-out-add-storage-nodes-under-load-v10-gate"></a>

## Independent-host validation

- **M1-G7** covers ten million active series on three hosts, cold recovery after power loss against an external write ledger, and failover. Paired comparisons with VictoriaMetrics require matching runs and disclosure of durability differences.
- **M1-G8** grows a loaded cluster from three to six hosts, one at a time, with zero refused writes. After each step, each node must be within 10% of the mean for primaries and for old and new active series separately. Six hosts must sustain at least 1.7 times the three-host ingest rate. The [local expansion test](docs/evidence/2026-12-12-online-scale.md) covers a single host.

Neither the 2026-12-30 shared-cluster comparison (five Burstable worker nodes: three storage, one frontend and one load generator; RF=2; 200,000 active series client-paced at 20,000 samples/s; 200-series spot-check readback) nor earlier single-host tests satisfy **M1-G7** or **M1-G8**.

<a id="post-m1-phases-design-only-until-m1-closes"></a>

## Entity acceptance scenarios

The [design proposal](docs/design-proposals/entity-correlation-and-open-collectors.md#8-phased-implementation--verification-gates) separates cold storage (M2), historical entity relationships (M3), and native logs and traces (M4). Replay a service changing hosts or a cell moving between battery packs. Resolve each sample using the relationship at observation time and report gaps explicitly. Native cross-signal queries must also respect tenant scope and keep metrics write and query p99 regressions within 5%.

The [previous roadmap](https://github.com/hourwing/hourwing/blob/94e4d99f079f9dc989c81d3b9afdf0480d8cf9d6/ROADMAP.md) preserves the original workload definitions and historical evidence links.
