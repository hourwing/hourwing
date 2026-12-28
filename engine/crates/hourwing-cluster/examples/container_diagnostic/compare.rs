// SPDX-License-Identifier: Apache-2.0
//! Same-Pod adjacent-window comparison of app and sidecar containers via `compare_batch`.

use super::batch::{
    read_and_verify, verify_pair, write_continuous_line, write_memory_line, CONTAINERS, SIDECAR,
    SIDECAR_FIXTURE,
};
use super::{
    bytes, check_view_points, grants_for, replay_containers, Result, APP_FIXTURE, CONTAINER, CPU,
    OWNER, POD, RESOURCES, TABLET, TIMES,
};
use hourwing_cluster::entity_links::metrics::cpu::CpuCounter;
use hourwing_cluster::entity_links::metrics::diagnostic::{DiagnosticComparison, DiagnosticLinks};
use hourwing_cluster::entity_links::metrics::{MetricBudget, Resource};
use hourwing_cluster::entity_links::LinkError;
use hourwing_tablet_contract::series::entity::EntityHistory;
use hourwing_tablet_contract::{CommittedReadView, TabletStorageEngine, TimeRange};
use std::io::Write;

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

    // Revoke the last required grant (sidecar's restart grant) while app keeps
    // all six grants. Even an unexpected success must disclose nothing.
    let denied = links.compare_batch(
        &[&app_grants[..], &sidecar_grants[..5]],
        &pool,
        start,
        middle,
        end,
        MetricBudget::MAX,
    );
    if !matches!(denied, Err(LinkError::Forbidden)) {
        return Err("expected Forbidden for the whole comparison".into());
    }
    if revoke {
        return Err("Forbidden (missing sidecar restart grant)".into());
    }

    let raw = pool.open_read_view(TABLET, OWNER.scope, watermark)?;
    if raw.scope_id() != OWNER.scope || raw.watermark() != watermark {
        return Err("write receipt is not fully committed".into());
    }
    let groups = [&app_grants[..], &sidecar_grants[..]];
    let pairs = links
        .compare_batch(&groups, &pool, start, middle, end, MetricBudget::MAX)
        .map_err(|e| format!("compare_batch diagnostic read failed: {e:?}"))?;
    let pairs: [DiagnosticComparison<'_>; 2] = pairs
        .try_into()
        .map_err(|_| "expected two container comparisons in batch")?;

    // Cross-check every compared half against original single-window read(),
    // single-window read_batch(), and committed raw points at the same watermark.
    let single_before = read_and_verify(&links, &pool, &raw, groups, stable)?;
    let single_after = read_and_verify(&links, &pool, &raw, groups, crossing)?;
    for (index, container) in CONTAINERS.into_iter().enumerate() {
        let pair = &pairs[index];
        for (actual, expected, window) in [
            (&pair.before, &single_before[index], stable),
            (&pair.after, &single_after[index], crossing),
        ] {
            if actual != expected {
                return Err(format!(
                    "compare_batch view diverged from single-window read for {container}"
                )
                .into());
            }
            if actual.memory() != expected.memory() {
                return Err(format!(
                    "compare_batch memory diverged from single-window read for {container}"
                )
                .into());
            }
            if actual.cpu().watermark != watermark
                || actual.container().watermark != watermark
                || actual.cpu().window != window
                || actual.container().window != window
                || actual.cpu().container != container
                || actual.container().container != container
            {
                return Err(
                    format!("unexpected compare_batch cut or container for {container}").into(),
                );
            }
            check_view_points(&raw, actual, container, window)?;
        }
        check_shared_split(pair, middle, stable, crossing)?;
    }

    report(&pairs, out)
}

fn check_shared_split(
    pair: &DiagnosticComparison<'_>,
    split_ms: i64,
    before_window: TimeRange,
    after_window: TimeRange,
) -> Result<()> {
    for counter in [
        CpuCounter::UsageSeconds,
        CpuCounter::CfsPeriods,
        CpuCounter::CfsThrottledPeriods,
    ] {
        let before_rows = pair
            .before
            .cpu()
            .at(counter, split_ms)
            .map_err(|e| format!("before split CPU read failed: {e:?}"))?;
        let after_rows = pair
            .after
            .cpu()
            .at(counter, split_ms)
            .map_err(|e| format!("after split CPU read failed: {e:?}"))?;
        let ([b], [a]) = (before_rows, after_rows) else {
            return Err("expected one shared CPU reading at split".into());
        };
        if b.timestamp_ms != split_ms
            || a.timestamp_ms != split_ms
            || b.placement != before_window
            || a.placement != after_window
            || b.series_id != a.series_id
            || b.origin != a.origin
            || b.value != a.value
        {
            return Err("split CPU reading diverged across adjacent windows".into());
        }
    }
    for resource in [
        Resource::WorkingSetBytes,
        Resource::MemoryLimitBytes,
        Resource::RestartsTotal,
    ] {
        let before_rows = pair
            .before
            .container()
            .at(resource, split_ms)
            .map_err(|e| format!("before split container read failed: {e:?}"))?;
        let after_rows = pair
            .after
            .container()
            .at(resource, split_ms)
            .map_err(|e| format!("after split container read failed: {e:?}"))?;
        let ([b], [a]) = (before_rows, after_rows) else {
            return Err("expected one shared container reading at split".into());
        };
        if b.timestamp_ms != split_ms
            || a.timestamp_ms != split_ms
            || b.placement != before_window
            || a.placement != after_window
            || b.series_id != a.series_id
            || b.origin != a.origin
            || b.value != a.value
        {
            return Err("split container reading diverged across adjacent windows".into());
        }
    }
    let [_, before_split] = pair
        .before
        .memory()
        .map_err(|e| format!("before memory read failed: {e:?}"))?;
    let [after_split, _] = pair
        .after
        .memory()
        .map_err(|e| format!("after memory read failed: {e:?}"))?;
    if before_split.timestamp_ms != split_ms
        || after_split.timestamp_ms != split_ms
        || bytes(before_split.working_set)? != bytes(after_split.working_set)?
        || bytes(before_split.limit)? != bytes(after_split.limit)?
        || before_split.fraction != after_split.fraction
    {
        return Err("split memory reading diverged across adjacent windows".into());
    }
    Ok(())
}

fn report(pairs: &[DiagnosticComparison<'_>; 2], mut out: impl Write) -> Result<()> {
    let verified = verify_pair(
        &pairs[0].before,
        &pairs[1].before,
        &pairs[0].after,
        &pairs[1].after,
    )?;

    let wm = pairs[0].before.cpu().watermark;
    for pair in pairs {
        for view in [&pair.before, &pair.after] {
            if view.cpu().watermark != wm || view.container().watermark != wm {
                return Err("unexpected watermark divergence across compare_batch views".into());
            }
        }
    }

    let [start, middle, end] = TIMES;
    writeln!(
        out,
        "Built-in compare demo | pod={} | containers={CONTAINER},{SIDECAR} | split={middle} ms | \
         committed epoch={} seq={}",
        POD.pod_uid, wm.epoch.0, wm.committed_seq.0
    )?;
    writeln!(
        out,
        "Before split [{start}, {middle}] ms | watermark epoch={} seq={}",
        wm.epoch.0, wm.committed_seq.0
    )?;
    write_continuous_line(&mut out, CONTAINER, verified.before_app_cpu)?;
    write_memory_line(&mut out, CONTAINER, verified.before_app_mem)?;
    write_continuous_line(&mut out, SIDECAR, verified.before_sidecar_cpu)?;
    write_memory_line(&mut out, SIDECAR, verified.before_sidecar_mem)?;
    writeln!(
        out,
        "After split [{middle}, {end}] ms | watermark epoch={} seq={}",
        wm.epoch.0, wm.committed_seq.0
    )?;
    writeln!(
        out,
        "  {CONTAINER} | restarts +{} | CPU and throttling delta unavailable ({:?}; restart does \
         not continue)",
        verified.app_restarts, verified.app_gap
    )?;
    write_memory_line(&mut out, CONTAINER, verified.across_app_mem)?;
    write_continuous_line(&mut out, SIDECAR, verified.across_sidecar_cpu)?;
    write_memory_line(&mut out, SIDECAR, verified.across_sidecar_mem)?;
    writeln!(
        out,
        "Split semantics ({middle} ms) | shared endpoint reading reused as before end and after \
         baseline; {CONTAINER} restart does not continue ({:?}); {SIDECAR} stays continuous \
         across split",
        verified.app_gap
    )?;
    writeln!(
        out,
        "Cross-check | compare_batch views matched single-window read(), read_batch(), and \
         committed samples for {CONTAINER} and {SIDECAR} at epoch={} seq={}",
        wm.epoch.0, wm.committed_seq.0
    )?;
    writeln!(
        out,
        "Missing {SIDECAR} restart grant | Forbidden (entire compare_batch)"
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Result;
    use crate::run as cli_run;

    fn run_output(args: &[&str]) -> Result<String> {
        let owned: Vec<String> = args.iter().copied().map(str::to_owned).collect();
        let mut bytes = Vec::new();
        cli_run(&owned, &mut bytes)?;
        Ok(String::from_utf8(bytes)?)
    }

    #[test]
    fn compare_mode_reports_split_continuity_gaps_and_single_window_match() -> Result<()> {
        let output = run_output(&["--compare"])?;
        for expected in [
            "Built-in compare demo | pod=pod-17 | containers=app,sidecar | split=20000 ms | \
             committed epoch=1 seq=1",
            "Before split [10000, 20000] ms | watermark epoch=1 seq=1",
            "  app | CPU +2.5 s | throttled 25/100 periods (25.0%) | restarts +0",
            "  app | working set 67108864 -> 83886080 bytes (+16777216) | \
             limit 134217728 -> 0 bytes | fraction 0.5 -> unavailable (ZeroLimit)",
            "  sidecar | CPU +1.25 s | throttled 10/80 periods (12.5%) | restarts +0",
            "  sidecar | working set 16777216 -> 25165824 bytes (+8388608) | \
             limit 67108864 -> 67108864 bytes | fraction 0.25 -> 0.375",
            "After split [20000, 30000] ms | watermark epoch=1 seq=1",
            "  app | restarts +1 | CPU and throttling delta unavailable \
             (Restarted; restart does not continue)",
            "  app | working set 83886080 -> 33554432 bytes (-50331648) | \
             limit 0 -> 134217728 bytes | fraction unavailable (ZeroLimit) -> 0.25",
            "  sidecar | CPU +1.75 s | throttled 20/80 periods (25.0%) | restarts +0",
            "  sidecar | working set 25165824 -> 33554432 bytes (+8388608) | \
             limit 67108864 -> 67108864 bytes | fraction 0.375 -> 0.5",
            "Split semantics (20000 ms) | shared endpoint reading reused as before end and after \
             baseline; app restart does not continue (Restarted); sidecar stays continuous \
             across split",
            "Cross-check | compare_batch views matched single-window read(), read_batch(), and \
             committed samples for app and sidecar at epoch=1 seq=1",
            "Missing sidecar restart grant | Forbidden (entire compare_batch)",
        ] {
            assert!(
                output.contains(expected),
                "missing line in compare output:\nexpected: {expected}\nactual:\n{output}"
            );
        }
        Ok(())
    }

    #[test]
    fn compare_revoke_denies_entire_read_with_empty_stdout() {
        for args in [
            &["--compare", "--revoke"][..],
            &["--revoke", "--compare"][..],
        ] {
            let owned: Vec<String> = args.iter().copied().map(str::to_owned).collect();
            let mut out = Vec::new();
            assert!(
                cli_run(&owned, &mut out).is_err(),
                "expected error for {args:?}"
            );
            assert!(out.is_empty(), "expected empty stdout for {args:?}");
        }
    }

    #[test]
    fn existing_modes_and_invalid_args_preserve_semantics() -> Result<()> {
        let single = run_output(&[])?;
        assert!(single.contains("Built-in demo | committed epoch=1 seq=1"));
        assert!(single.contains("Missing restart grant | Forbidden (entire read)"));

        let batch = run_output(&["--batch"])?;
        assert!(batch.contains(
            "Built-in batch demo | pod=pod-17 | containers=app,sidecar | committed epoch=1 seq=1"
        ));
        assert!(batch.contains("Missing sidecar restart grant | Forbidden (entire batch)"));

        for denied in [
            &["--revoke"][..],
            &["--batch", "--revoke"][..],
            &["--revoke", "--batch"][..],
            &["--batch", "--compare"][..],
            &["--compare", "--batch"][..],
            &["--unknown"][..],
            &["--compare", "extra"][..],
        ] {
            let owned: Vec<String> = denied.iter().copied().map(str::to_owned).collect();
            let mut out = Vec::new();
            assert!(
                cli_run(&owned, &mut out).is_err(),
                "expected error for {denied:?}"
            );
            assert!(out.is_empty(), "expected empty stdout for {denied:?}");
        }
        Ok(())
    }
}
