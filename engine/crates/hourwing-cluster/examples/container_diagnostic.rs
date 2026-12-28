// SPDX-License-Identifier: Apache-2.0
//! From engine/ run `cargo run --offline --locked -p hourwing-cluster --example container_diagnostic`.
//! Built-in observations only. The temporary local tablet and Pod history are disposable.
//! Append `-- --revoke` to request only the denied single-container read (nonzero exit, empty stdout).
//! Append `-- --batch` to compare app and sidecar in the same Pod via `read_batch`, or
//! `-- --batch --revoke` to deny the batch when the later container's restart grant is missing.
//! Append `-- --compare` to compare adjacent windows before and across the app restart via
//! `compare_batch`, or `-- --compare --revoke` to deny the comparison when the last required
//! grant is missing.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

#[path = "container_diagnostic/batch.rs"]
mod batch;
#[path = "container_diagnostic/compare.rs"]
mod compare;

use hourwing_cluster::entity_links::metrics::container::{
    ContainerAmount, ContainerGap, Observations,
};
use hourwing_cluster::entity_links::metrics::cpu::{CpuAmount, CpuBinding, CpuCounter};
use hourwing_cluster::entity_links::metrics::diagnostic::{
    DiagnosticGap, DiagnosticLinks, DiagnosticView, SourceGrant,
};
use hourwing_cluster::entity_links::metrics::{
    MetricBinding, MetricBudget, PodGrant, PodMetrics, Resource,
};
use hourwing_cluster::entity_links::LinkError;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{EntityHistory, EntityScope, PodPlacement};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SimClock, SlotId, SlotRange, SubBatchId,
    TabletId, TabletRegistration, TabletRole, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::collections::BTreeMap;
use std::error::Error;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Pool = PersistentTabletPool<RealFs, SimClock>;

const TABLET: TabletId = TabletId(1);
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("demo"),
    namespace: "shop",
};
const POD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "checkout",
    replica_set_uid: "checkout-rs",
    pod_uid: "pod-17",
    node_uid: "node-a",
    pod: "checkout-0",
    instance: "checkout-0:8080",
    from_ms: 0,
    until_ms: Some(40_000),
};
const CONTAINER: &str = "app";
const TIMES: [i64; 3] = [10_000, 20_000, 30_000];
const MIB: f64 = 1_048_576.0;

// The two CFS metrics must come from the same scraper. Each (source, metric)
// still needs its own grant, including the logical KSM limit and restart count.
const CPU: [CpuBinding<'static>; 3] = [
    CpuBinding {
        resource: CpuCounter::UsageSeconds,
        source_id: 1,
        metric: "container_cpu_usage_seconds_total",
        labels: &[("job", "cadvisor"), ("cpu", "total")],
    },
    CpuBinding {
        resource: CpuCounter::CfsPeriods,
        source_id: 1,
        metric: "container_cpu_cfs_periods_total",
        labels: &[("job", "cadvisor")],
    },
    CpuBinding {
        resource: CpuCounter::CfsThrottledPeriods,
        source_id: 1,
        metric: "container_cpu_cfs_throttled_periods_total",
        labels: &[("job", "cadvisor")],
    },
];
const RESOURCES: [MetricBinding<'static>; 3] = [
    MetricBinding {
        resource: Resource::WorkingSetBytes,
        source_id: 1,
        metric: "container_memory_working_set_bytes",
        labels: &[("job", "cadvisor")],
    },
    MetricBinding {
        resource: Resource::MemoryLimitBytes,
        source_id: 2,
        metric: "kube_pod_container_resource_limits",
        labels: &[("job", "ksm"), ("resource", "memory"), ("unit", "byte")],
    },
    MetricBinding {
        resource: Resource::RestartsTotal,
        source_id: 2,
        metric: "kube_pod_container_status_restarts_total",
        labels: &[("job", "ksm")],
    },
];

struct ContainerFixture<'a> {
    name: &'a str,
    runtime_id: &'a str,
    usage: [f64; 3],
    periods: [f64; 3],
    throttled: [f64; 3],
    working_set: [f64; 3],
    limit: [f64; 3],
    restarts: [f64; 3],
}

// Deliberately keep the reported runtime ID and increasing CPU counters.
// The independent restart observation alone must veto a continuous delta.
const APP_FIXTURE: ContainerFixture<'static> = ContainerFixture {
    name: CONTAINER,
    runtime_id: "containerd://demo",
    usage: [10.0, 12.5, 13.0],
    periods: [100.0, 200.0, 300.0],
    throttled: [4.0, 29.0, 30.0],
    working_set: [64.0 * MIB, 80.0 * MIB, 32.0 * MIB],
    limit: [128.0 * MIB, 0.0, 128.0 * MIB],
    restarts: [2.0, 2.0, 3.0],
};

fn replay_containers(
    root: &Path,
    containers: &[ContainerFixture<'_>],
) -> Result<(Pool, ReadWatermark)> {
    let mut pool = Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )?;
    let slots = SlotRange::new(0, 127)?;
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        Epoch::FIRST,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, Epoch::FIRST),
    ))?;

    let mut series_defs = Vec::new();
    let mut samples = Vec::new();
    for fixture in containers {
        let cpu = CPU.map(|b| {
            let values = match b.resource {
                CpuCounter::UsageSeconds => fixture.usage,
                CpuCounter::CfsPeriods => fixture.periods,
                CpuCounter::CfsThrottledPeriods => fixture.throttled,
            };
            (b.metric, b.labels, true, values)
        });
        let resources = RESOURCES.map(|b| {
            let values = match b.resource {
                Resource::WorkingSetBytes => fixture.working_set,
                Resource::MemoryLimitBytes => fixture.limit,
                Resource::RestartsTotal => fixture.restarts,
            };
            let runtime = b.resource == Resource::WorkingSetBytes;
            (b.metric, b.labels, runtime, values)
        });
        for (metric, filters, runtime, values) in cpu.into_iter().chain(resources) {
            let mut labels = BTreeMap::from([
                ("__name__", metric),
                ("cluster", OWNER.cluster.ok_or("missing cluster")?),
                ("container", fixture.name),
                ("namespace", OWNER.namespace),
                ("pod", POD.pod),
                ("pod_uid", POD.pod_uid),
            ]);
            labels.extend(filters.iter().copied());
            if runtime {
                labels.insert("container_id", fixture.runtime_id);
            }
            let labels = labels
                .into_iter()
                .map(|(k, v)| CanonicalLabel::new(k, v))
                .collect::<std::result::Result<_, _>>()?;
            let (def, _) =
                pool.allocate_series(TABLET, OWNER.scope, SlotId(1), labels, OriginSeq::ZERO)?;
            for (ms, value) in TIMES.into_iter().zip(values) {
                samples.push((def.series_id, ms, SampleValue::Float(value)));
            }
            series_defs.push(def);
        }
    }
    let mut batch = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs,
            samples,
            exemplars: vec![],
        }],
    });
    let receipt = batch.results.pop().ok_or("missing write receipt")??.receipt;
    pool.advance_committed_seq(TABLET, receipt.epoch, receipt.tablet_seq)?;
    Ok((pool, ReadWatermark::new(receipt.epoch, receipt.tablet_seq)))
}

fn grants_for(container: &'static str, window: TimeRange) -> [SourceGrant<'static>; 6] {
    let grant = PodGrant {
        owner: OWNER,
        tablet: TABLET,
        pod_uid: POD.pod_uid,
        container,
        window,
    };
    let [c0, c1, c2] = CPU;
    let [r0, r1, r2] = RESOURCES;
    [
        (c0.source_id, c0.metric),
        (c1.source_id, c1.metric),
        (c2.source_id, c2.metric),
        (r0.source_id, r0.metric),
        (r1.source_id, r1.metric),
        (r2.source_id, r2.metric),
    ]
    .map(|(source_id, metric)| SourceGrant {
        source_id,
        metric,
        grant,
    })
}

// Cross-check every authorized endpoint against a separate committed read of
// the same series. Never consult the raw reader to fill a diagnostic gap.
fn check_points<R: Copy, V>(
    raw: &impl CommittedReadView,
    metrics: &PodMetrics<'_, R, V>,
    container: &str,
    window: TimeRange,
    number: impl Fn(R, &V) -> Option<f64>,
) -> Result<()> {
    if metrics.owner != OWNER
        || metrics.tablet != TABLET
        || metrics.watermark != raw.watermark()
        || metrics.window != window
        || metrics.pod_uid != POD.pod_uid
        || metrics.container != container
        || metrics.sources.len() != 3
    {
        return Err("unexpected diagnostic scope or watermark".into());
    }
    for source in &metrics.sources {
        let [first, last] = source.samples.as_slice() else {
            return Err("expected two observations per metric".into());
        };
        let rows = raw.query_series_samples(first.series_id, window)?;
        if (first.timestamp_ms, last.timestamp_ms) != (window.min_ts, window.max_ts)
            || rows.len() != 2
        {
            return Err("expected both committed endpoints".into());
        }
        for (row, point) in rows.iter().zip(&source.samples) {
            let value = number(source.resource, &point.value).ok_or("invalid observation")?;
            if row.series_id != point.series_id
                || row.timestamp_ms != point.timestamp_ms
                || row.origin != point.origin
                || row.value != SampleValue::Float(value)
            {
                return Err("diagnostic point disagrees with committed sample".into());
            }
        }
    }
    Ok(())
}

fn check_view_points(
    raw: &impl CommittedReadView,
    view: &DiagnosticView<'_>,
    container: &str,
    window: TimeRange,
) -> Result<()> {
    check_points(raw, view.cpu(), container, window, |kind, v| {
        match (kind, v.amount) {
            (CpuCounter::UsageSeconds, CpuAmount::Seconds(s)) => Some(s),
            (CpuCounter::CfsPeriods | CpuCounter::CfsThrottledPeriods, CpuAmount::Periods(n)) => {
                Some(n as f64)
            }
            _ => None,
        }
    })?;
    check_points(raw, view.container(), container, window, |kind, v| {
        match (kind, v.amount) {
            (Resource::WorkingSetBytes | Resource::MemoryLimitBytes, ContainerAmount::Bytes(n))
            | (Resource::RestartsTotal, ContainerAmount::Restarts(n)) => Some(n as f64),
            _ => None,
        }
    })
}

enum Mode {
    Single,
    Batch,
    Compare,
}

fn run(args: &[String], out: impl Write) -> Result<()> {
    let (mode, revoke) = match args {
        [] => (Mode::Single, false),
        [flag] if flag == "--revoke" => (Mode::Single, true),
        [flag] if flag == "--batch" => (Mode::Batch, false),
        [flag] if flag == "--compare" => (Mode::Compare, false),
        [first, second]
            if (first == "--batch" && second == "--revoke")
                || (first == "--revoke" && second == "--batch") =>
        {
            (Mode::Batch, true)
        }
        [first, second]
            if (first == "--compare" && second == "--revoke")
                || (first == "--revoke" && second == "--compare") =>
        {
            (Mode::Compare, true)
        }
        _ => return Err("usage: container_diagnostic [--batch | --compare] [--revoke]".into()),
    };
    match mode {
        Mode::Batch => return batch::run(revoke, out),
        Mode::Compare => return compare::run(revoke, out),
        Mode::Single => {}
    }
    let [start, middle, end] = TIMES;
    let stable = TimeRange::inclusive(start, middle)?;
    let crossing = TimeRange::inclusive(middle, end)?;
    let grants = grants_for(CONTAINER, TimeRange::inclusive(start, end)?);
    let history = EntityHistory::build(OWNER, &[POD], 1 << 20)
        .map_err(|e| format!("invalid demo history: {e:?}"))?;
    let links = DiagnosticLinks::for_pods(OWNER, &history, &CPU, &RESOURCES)
        .map_err(|e| format!("registration failed: {e:?}"))?;
    let root = tempfile::tempdir()?;
    let (pool, watermark) = replay_containers(root.path(), &[APP_FIXTURE])?;

    // Remove the restart grant. Even an unexpected success must disclose nothing.
    let denied = links.read(&grants[..5], &pool, crossing, MetricBudget::MAX);
    if !matches!(denied, Err(LinkError::Forbidden)) {
        return Err("expected Forbidden for the whole diagnostic".into());
    }
    if revoke {
        return Err("Forbidden (missing restart grant)".into());
    }

    let read = |window| {
        links
            .read(&grants, &pool, window, MetricBudget::MAX)
            .map_err(|e| format!("diagnostic read failed: {e:?}"))
    };
    let before = read(stable)?;
    let across = read(crossing)?;
    let raw = pool.open_read_view(TABLET, OWNER.scope, watermark)?;
    if raw.scope_id() != OWNER.scope || raw.watermark() != watermark {
        return Err("write receipt is not fully committed".into());
    }
    for (view, window) in [(&before, stable), (&across, crossing)] {
        check_view_points(&raw, view, CONTAINER, window)?;
    }

    report(&before, &across, out)
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    run(&args, io::stdout().lock())
}

fn bytes(observation: Option<Observations<'_>>) -> Result<u64> {
    let [point] = observation.ok_or("missing memory source")?.samples else {
        return Err("expected a single memory sample".into());
    };
    match point.value.amount {
        ContainerAmount::Bytes(n) => Ok(n),
        _ => Err("expected bytes".into()),
    }
}

fn report(
    before: &DiagnosticView<'_>,
    across: &DiagnosticView<'_>,
    mut out: impl Write,
) -> Result<()> {
    let watermark = before.cpu().watermark;
    let stable = before.cpu().window;
    let cpu = before
        .cpu_delta
        .map_err(|gap| format!("unexpected gap: {gap:?}"))?;
    let (Ok(seconds), Ok(periods), Ok(throttled), Ok(fraction)) = (
        cpu.usage_seconds,
        cpu.periods,
        cpu.throttled_periods,
        cpu.throttled_fraction,
    ) else {
        return Err("missing stable CPU evidence".into());
    };
    if cpu.interval != stable || (seconds, periods, throttled, fraction) != (2.5, 100, 25, 0.25) {
        return Err("unexpected stable CPU or throttling delta".into());
    }
    let [first, last] = before
        .memory()
        .map_err(|e| format!("memory read failed: {e:?}"))?;
    let (low, high) = (bytes(first.working_set)?, bytes(last.working_set)?);
    let (limit, zero) = (bytes(first.limit)?, bytes(last.limit)?);
    let (Ok(ratio), Err(memory_gap)) = (first.fraction, last.fraction) else {
        return Err("expected one usable memory fraction".into());
    };
    if (first.timestamp_ms, last.timestamp_ms) != (stable.min_ts, stable.max_ts)
        || (low, high, limit, zero) != (64 << 20, 80 << 20, 128 << 20, 0)
        || ratio != 0.5
        || memory_gap != ContainerGap::ZeroLimit
    {
        return Err("unexpected working set or zero-limit interpretation".into());
    }
    let (Ok(steady), Ok(restarts), Err(gap)) =
        (before.restart_delta, across.restart_delta, across.cpu_delta)
    else {
        return Err("expected restart evidence and a CPU gap".into());
    };
    if (steady, restarts, gap) != (0, 1, DiagnosticGap::Restarted) {
        return Err("unexpected restart count or gap reason".into());
    }

    let [start, middle, end] = TIMES;
    writeln!(
        out,
        "Built-in demo | committed epoch={} seq={}",
        watermark.epoch.0, watermark.committed_seq.0
    )?;
    writeln!(
        out,
        "Stable [{start}, {middle}] ms | CPU +{seconds} s | \
         throttled {throttled}/{periods} periods ({:.0}%) | restarts +{steady}",
        fraction * 100.0
    )?;
    writeln!(
        out,
        "Working set {low} -> {high} bytes ({:+}) | limit {limit} -> {zero} bytes | \
         fraction {ratio} -> unavailable ({memory_gap:?})",
        high - low
    )?;
    writeln!(
        out,
        "Across restart [{middle}, {end}] ms | restarts +{restarts} | \
         CPU and throttling delta unavailable ({gap:?})"
    )?;
    writeln!(out, "Missing restart grant | Forbidden (entire read)")?;
    Ok(())
}
