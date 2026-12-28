// SPDX-License-Identifier: Apache-2.0
//! Same-Pod batch comparison of app and sidecar containers before and across an app restart.

use super::{
    bytes, check_view_points, grants_for, replay_containers, ContainerFixture, Pool, Result,
    APP_FIXTURE, CONTAINER, CPU, MIB, OWNER, POD, RESOURCES, TABLET, TIMES,
};
use hourwing_cluster::entity_links::metrics::container::ContainerGap;
use hourwing_cluster::entity_links::metrics::diagnostic::{
    DiagnosticGap, DiagnosticLinks, DiagnosticView, SourceGrant,
};
use hourwing_cluster::entity_links::metrics::MetricBudget;
use hourwing_cluster::entity_links::LinkError;
use hourwing_tablet_contract::series::entity::EntityHistory;
use hourwing_tablet_contract::{CommittedReadView, TabletStorageEngine, TimeRange};
use std::io::{self, Write};

pub(super) const SIDECAR: &str = "sidecar";
pub(super) const CONTAINERS: [&str; 2] = [CONTAINER, SIDECAR];

pub(super) const SIDECAR_FIXTURE: ContainerFixture<'static> = ContainerFixture {
    name: SIDECAR,
    runtime_id: "containerd://demo-sidecar",
    usage: [5.0, 6.25, 8.0],
    periods: [80.0, 160.0, 240.0],
    throttled: [4.0, 14.0, 34.0],
    working_set: [16.0 * MIB, 24.0 * MIB, 32.0 * MIB],
    limit: [64.0 * MIB, 64.0 * MIB, 64.0 * MIB],
    restarts: [1.0, 1.0, 1.0],
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct CpuSummary {
    usage_seconds: f64,
    periods: u64,
    throttled_periods: u64,
    throttled_fraction: f64,
    restarts: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct MemorySnapshot {
    first_working_set: u64,
    last_working_set: u64,
    first_limit: u64,
    last_limit: u64,
    first_fraction: std::result::Result<f64, ContainerGap>,
    last_fraction: std::result::Result<f64, ContainerGap>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct VerifiedPair {
    pub(super) before_app_cpu: CpuSummary,
    pub(super) before_app_mem: MemorySnapshot,
    pub(super) before_sidecar_cpu: CpuSummary,
    pub(super) before_sidecar_mem: MemorySnapshot,
    pub(super) app_restarts: u64,
    pub(super) app_gap: DiagnosticGap,
    pub(super) across_app_mem: MemorySnapshot,
    pub(super) across_sidecar_cpu: CpuSummary,
    pub(super) across_sidecar_mem: MemorySnapshot,
}

pub(super) fn run(revoke: bool, out: impl Write) -> Result<()> {
    let [start, middle, end] = TIMES;
    let full = TimeRange::inclusive(start, end)?;
    let stable = TimeRange::inclusive(start, middle)?;
    let crossing = TimeRange::inclusive(middle, end)?;
    let app_grants = grants_for(CONTAINER, full);
    let sidecar_grants = grants_for(SIDECAR, full);
    let history = EntityHistory::build(OWNER, &[POD], 1 << 20)
        .map_err(|e| format!("invalid demo history: {e:?}"))?;
    let links = DiagnosticLinks::for_pods(OWNER, &history, &CPU, &RESOURCES)
        .map_err(|e| format!("registration failed: {e:?}"))?;
    let root = tempfile::tempdir()?;
    let (pool, watermark) = replay_containers(root.path(), &[APP_FIXTURE, SIDECAR_FIXTURE])?;

    // Revoke the later container's restart grant while the first container keeps
    // all six grants. Even an unexpected success must disclose nothing.
    let denied = links.read_batch(
        &[&app_grants[..], &sidecar_grants[..5]],
        &pool,
        crossing,
        MetricBudget::MAX,
    );
    if !matches!(denied, Err(LinkError::Forbidden)) {
        return Err("expected Forbidden for the whole batch".into());
    }
    if revoke {
        return Err("Forbidden (missing sidecar restart grant)".into());
    }

    let raw = pool.open_read_view(TABLET, OWNER.scope, watermark)?;
    if raw.scope_id() != OWNER.scope || raw.watermark() != watermark {
        return Err("write receipt is not fully committed".into());
    }
    let groups = [&app_grants[..], &sidecar_grants[..]];
    let before = read_and_verify(&links, &pool, &raw, groups, stable)?;
    let across = read_and_verify(&links, &pool, &raw, groups, crossing)?;
    report(&before, &across, out)
}

pub(super) fn read_and_verify<'a>(
    links: &DiagnosticLinks<'a>,
    pool: &Pool,
    raw: &impl CommittedReadView,
    groups: [&[SourceGrant<'a>]; 2],
    window: TimeRange,
) -> Result<[DiagnosticView<'a>; 2]> {
    let watermark = raw.watermark();
    let views = links
        .read_batch(&groups, pool, window, MetricBudget::MAX)
        .map_err(|e| format!("batch diagnostic read failed: {e:?}"))?;
    let views: [DiagnosticView<'a>; 2] = views
        .try_into()
        .map_err(|_| "expected two container diagnostics in batch")?;
    for ((view, group), container) in views.iter().zip(groups).zip(CONTAINERS) {
        let single = links
            .read(group, pool, window, MetricBudget::MAX)
            .map_err(|e| format!("single diagnostic read failed for {container}: {e:?}"))?;
        if view != &single {
            return Err(format!("batch view diverged from single read for {container}").into());
        }
        if view.memory() != single.memory() {
            return Err(format!("batch memory diverged from single read for {container}").into());
        }
        if view.cpu().watermark != watermark
            || view.container().watermark != watermark
            || view.cpu().window != window
            || view.container().window != window
            || view.cpu().container != container
            || view.container().container != container
        {
            return Err(format!("unexpected batch cut or container for {container}").into());
        }
        check_view_points(raw, view, container, window)?;
    }
    Ok(views)
}

fn check_continuous(view: &DiagnosticView<'_>, expected: CpuSummary) -> Result<CpuSummary> {
    let window = view.cpu().window;
    let cpu = view
        .cpu_delta
        .map_err(|gap| format!("unexpected CPU gap: {gap:?}"))?;
    let (Ok(usage_seconds), Ok(periods), Ok(throttled_periods), Ok(throttled_fraction)) = (
        cpu.usage_seconds,
        cpu.periods,
        cpu.throttled_periods,
        cpu.throttled_fraction,
    ) else {
        return Err("missing continuous CPU evidence".into());
    };
    let Ok(restarts) = view.restart_delta else {
        return Err("missing restart evidence".into());
    };
    let actual = CpuSummary {
        usage_seconds,
        periods,
        throttled_periods,
        throttled_fraction,
        restarts,
    };
    if cpu.interval != window || actual != expected {
        return Err(format!("unexpected continuous CPU evidence: {actual:?}").into());
    }
    Ok(actual)
}

fn check_restarted(
    view: &DiagnosticView<'_>,
    expected_restarts: u64,
) -> Result<(u64, DiagnosticGap)> {
    let (Ok(restarts), Err(gap)) = (view.restart_delta, view.cpu_delta) else {
        return Err("expected restart delta and CPU gap".into());
    };
    if restarts != expected_restarts || gap != DiagnosticGap::Restarted {
        return Err(format!("unexpected restart count {restarts} or gap {gap:?}").into());
    }
    Ok((restarts, gap))
}

fn check_memory(view: &DiagnosticView<'_>, expected: MemorySnapshot) -> Result<MemorySnapshot> {
    let window = view.container().window;
    let [first, last] = view
        .memory()
        .map_err(|e| format!("memory read failed: {e:?}"))?;
    if (first.timestamp_ms, last.timestamp_ms) != (window.min_ts, window.max_ts) {
        return Err("unexpected memory timestamps".into());
    }
    let actual = MemorySnapshot {
        first_working_set: bytes(first.working_set)?,
        last_working_set: bytes(last.working_set)?,
        first_limit: bytes(first.limit)?,
        last_limit: bytes(last.limit)?,
        first_fraction: first.fraction,
        last_fraction: last.fraction,
    };
    if actual != expected {
        return Err(format!("unexpected memory evidence: {actual:?}").into());
    }
    Ok(actual)
}

fn format_fraction(fraction: std::result::Result<f64, ContainerGap>) -> String {
    match fraction {
        Ok(ratio) => format!("{ratio}"),
        Err(gap) => format!("unavailable ({gap:?})"),
    }
}

pub(super) fn write_continuous_line(
    mut out: impl Write,
    container: &str,
    cpu: CpuSummary,
) -> io::Result<()> {
    writeln!(
        out,
        "  {container} | CPU +{} s | throttled {}/{} periods ({:.1}%) | restarts +{}",
        cpu.usage_seconds,
        cpu.throttled_periods,
        cpu.periods,
        cpu.throttled_fraction * 100.0,
        cpu.restarts
    )
}

pub(super) fn write_memory_line(
    mut out: impl Write,
    container: &str,
    memory: MemorySnapshot,
) -> io::Result<()> {
    let delta = i128::from(memory.last_working_set) - i128::from(memory.first_working_set);
    let first_fraction = format_fraction(memory.first_fraction);
    let last_fraction = format_fraction(memory.last_fraction);
    writeln!(
        out,
        "  {container} | working set {} -> {} bytes ({delta:+}) | limit {} -> {} bytes | \
         fraction {first_fraction} -> {last_fraction}",
        memory.first_working_set, memory.last_working_set, memory.first_limit, memory.last_limit
    )
}

pub(super) fn verify_pair(
    before_app: &DiagnosticView<'_>,
    before_sidecar: &DiagnosticView<'_>,
    across_app: &DiagnosticView<'_>,
    across_sidecar: &DiagnosticView<'_>,
) -> Result<VerifiedPair> {
    let before_app_cpu = check_continuous(
        before_app,
        CpuSummary {
            usage_seconds: 2.5,
            periods: 100,
            throttled_periods: 25,
            throttled_fraction: 0.25,
            restarts: 0,
        },
    )?;
    let before_app_mem = check_memory(
        before_app,
        MemorySnapshot {
            first_working_set: 64 << 20,
            last_working_set: 80 << 20,
            first_limit: 128 << 20,
            last_limit: 0,
            first_fraction: Ok(0.5),
            last_fraction: Err(ContainerGap::ZeroLimit),
        },
    )?;
    let before_sidecar_cpu = check_continuous(
        before_sidecar,
        CpuSummary {
            usage_seconds: 1.25,
            periods: 80,
            throttled_periods: 10,
            throttled_fraction: 0.125,
            restarts: 0,
        },
    )?;
    let before_sidecar_mem = check_memory(
        before_sidecar,
        MemorySnapshot {
            first_working_set: 16 << 20,
            last_working_set: 24 << 20,
            first_limit: 64 << 20,
            last_limit: 64 << 20,
            first_fraction: Ok(0.25),
            last_fraction: Ok(0.375),
        },
    )?;

    let (app_restarts, app_gap) = check_restarted(across_app, 1)?;
    let across_app_mem = check_memory(
        across_app,
        MemorySnapshot {
            first_working_set: 80 << 20,
            last_working_set: 32 << 20,
            first_limit: 0,
            last_limit: 128 << 20,
            first_fraction: Err(ContainerGap::ZeroLimit),
            last_fraction: Ok(0.25),
        },
    )?;
    let across_sidecar_cpu = check_continuous(
        across_sidecar,
        CpuSummary {
            usage_seconds: 1.75,
            periods: 80,
            throttled_periods: 20,
            throttled_fraction: 0.25,
            restarts: 0,
        },
    )?;
    let across_sidecar_mem = check_memory(
        across_sidecar,
        MemorySnapshot {
            first_working_set: 24 << 20,
            last_working_set: 32 << 20,
            first_limit: 64 << 20,
            last_limit: 64 << 20,
            first_fraction: Ok(0.375),
            last_fraction: Ok(0.5),
        },
    )?;

    Ok(VerifiedPair {
        before_app_cpu,
        before_app_mem,
        before_sidecar_cpu,
        before_sidecar_mem,
        app_restarts,
        app_gap,
        across_app_mem,
        across_sidecar_cpu,
        across_sidecar_mem,
    })
}

fn report(
    before: &[DiagnosticView<'_>; 2],
    across: &[DiagnosticView<'_>; 2],
    mut out: impl Write,
) -> Result<()> {
    let verified = verify_pair(&before[0], &before[1], &across[0], &across[1])?;

    let before_wm = before[0].cpu().watermark;
    let across_wm = across[0].cpu().watermark;
    if before_wm != before[1].cpu().watermark
        || across_wm != across[1].cpu().watermark
        || before_wm != across_wm
    {
        return Err("unexpected watermark divergence across batch views".into());
    }

    let [start, middle, end] = TIMES;
    writeln!(
        out,
        "Built-in batch demo | pod={} | containers={CONTAINER},{SIDECAR} | committed epoch={} seq={}",
        POD.pod_uid, before_wm.epoch.0, before_wm.committed_seq.0
    )?;
    writeln!(
        out,
        "Window stable [{start}, {middle}] ms | watermark epoch={} seq={}",
        before_wm.epoch.0, before_wm.committed_seq.0
    )?;
    write_continuous_line(&mut out, CONTAINER, verified.before_app_cpu)?;
    write_memory_line(&mut out, CONTAINER, verified.before_app_mem)?;
    write_continuous_line(&mut out, SIDECAR, verified.before_sidecar_cpu)?;
    write_memory_line(&mut out, SIDECAR, verified.before_sidecar_mem)?;
    writeln!(
        out,
        "Window across app restart [{middle}, {end}] ms | watermark epoch={} seq={}",
        across_wm.epoch.0, across_wm.committed_seq.0
    )?;
    writeln!(
        out,
        "  {CONTAINER} | restarts +{} | CPU and throttling delta unavailable ({:?})",
        verified.app_restarts, verified.app_gap
    )?;
    write_memory_line(&mut out, CONTAINER, verified.across_app_mem)?;
    write_continuous_line(&mut out, SIDECAR, verified.across_sidecar_cpu)?;
    write_memory_line(&mut out, SIDECAR, verified.across_sidecar_mem)?;
    writeln!(
        out,
        "Cross-check | batch views matched single read() and committed samples for {CONTAINER} and \
         {SIDECAR} in both windows"
    )?;
    writeln!(
        out,
        "Missing {SIDECAR} restart grant | Forbidden (entire batch)"
    )?;
    Ok(())
}
