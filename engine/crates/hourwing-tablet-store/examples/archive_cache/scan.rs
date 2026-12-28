// SPDX-License-Identifier: Apache-2.0

use super::{
    build_window_spec, diff_cache, ensure, open_reader, open_tier, verify_samples, CacheDelta,
    Pool, Result, RoundExpectation, Tier, WindowSpec, BLOCKS, MAX_PART_BYTES, SCOPE, TABLET,
};
use hourwing_tablet_contract::{Epoch, ReadWatermark, SingleScopePartMeta, TabletSeq};
use hourwing_tablet_store::l1_part::{
    cold::{
        ArchivedPart, ColdCacheStats, ColdObjectStats, ColdReadBudgetStats, ColdTier,
        DirectoryObjects,
    },
    tiered_read::{L1Window, L1WindowReader, TieredWindowOutcome},
};
use std::path::Path;

pub(super) struct ScanContext<'a> {
    pub(super) pool: &'a Pool,
    pub(super) store: &'a Path,
    pub(super) objects: &'a Path,
    pub(super) local: &'a Path,
    pub(super) parts: &'a [SingleScopePartMeta],
    pub(super) receipts: &'a [ArchivedPart],
    pub(super) part_bytes: [usize; 3],
    pub(super) single_part_budget: usize,
    pub(super) min_pair_bytes: usize,
    pub(super) grant: L1Window,
    pub(super) archive_obj_stats: ColdObjectStats,
}

struct ScanRunner<'r, 'a> {
    tier: &'r Tier,
    reader: &'r mut L1WindowReader<'a, DirectoryObjects>,
    budget_bytes: usize,
}

impl ScanRunner<'_, '_> {
    fn query(
        &mut self,
        stage: &str,
        spec: &WindowSpec<'_>,
        admit_on_miss: bool,
        expect: RoundExpectation,
    ) -> Result<(CacheDelta, TieredWindowOutcome, usize)> {
        let before = self.tier.cache_stats().ok_or("missing cache stats")?;
        let outcome = if admit_on_miss {
            self.reader.query_window(spec.window)?
        } else {
            self.reader.query_window_no_admit(spec.window)?
        };
        let after = self.tier.cache_stats().ok_or("missing cache stats")?;
        let obj_after = self.tier.object_stats().ok_or("missing object stats")?;
        let delta = diff_cache(before, after)?;
        let reconciled = verify_samples(stage, &outcome.samples, &spec.committed, &spec.points)?;
        for rows in outcome.samples.series_samples.values() {
            for row in rows {
                ensure(
                    row.origin.is_visible_at(spec.window.watermark),
                    format!(
                        "{stage}: sample origin {:?} exceeded watermark {:?}",
                        row.origin, spec.window.watermark
                    ),
                )?;
            }
        }
        ensure(
            outcome.exemplars.is_empty()
                && outcome.local_parts == 0
                && outcome.archived_parts == spec.archived_parts
                && outcome.backfill_bytes == spec.backfill_bytes,
            format!(
                "{stage}: outcome counts mismatch local={} archived={} backfill_bytes={} exemplars={}",
                outcome.local_parts,
                outcome.archived_parts,
                outcome.backfill_bytes,
                outcome.exemplars.len()
            ),
        )?;
        ensure(
            obj_after == ColdObjectStats::default(),
            format!("{stage}: cold read mutated archive/recovery object stats: {obj_after:?}"),
        )?;
        ensure(
            delta.after.budget_bytes == self.budget_bytes
                && delta.gets == expect.gets
                && delta.fetched_bytes == expect.fetched_bytes
                && delta.hot_hits == expect.hits
                && delta.total_hits == expect.hits
                && delta.evictions == expect.evictions
                && delta.evicted_bytes == expect.evicted_bytes
                && delta.bypasses == expect.bypasses
                && delta.bypassed_bytes == expect.bypassed_bytes
                && delta.after.resident_parts == expect.resident_parts
                && delta.after.resident_bytes == expect.resident_bytes
                && self.tier.cached_bytes() == expect.resident_bytes
                && delta.after.waiting_for_fill == 0,
            format!("{stage}: unexpected cache delta {delta:?}"),
        )?;
        Ok((delta, outcome, reconciled))
    }
}

fn ensure_cold_start(label: &str, tier: &Tier, budget_bytes: usize) -> Result<()> {
    let cache = tier.cache_stats().ok_or("missing cache stats")?;
    let obj = tier.object_stats().ok_or("missing object stats")?;
    ensure(
        cache
            == ColdCacheStats {
                budget_bytes,
                ..Default::default()
            }
            && tier.cached_bytes() == 0
            && obj == ColdObjectStats::default(),
        format!("{label}: tier did not start cold: cache={cache:?} object={obj:?}"),
    )
}

fn print_stage(
    stage: &str,
    path: &str,
    spec: &WindowSpec<'_>,
    delta: CacheDelta,
    reconciled_rows: usize,
) {
    println!(
        "{stage} path={path} window={} budget={} parts=0_local+{}_archived gets={} fetched_bytes={} hits={} evictions={} evicted_bytes={} bypasses={} cache_resident={}_parts/{}_bytes reconciled_samples={reconciled_rows}/{}",
        spec.label,
        delta.after.budget_bytes,
        spec.archived_parts,
        delta.gets,
        delta.fetched_bytes,
        delta.total_hits,
        delta.evictions,
        delta.evicted_bytes,
        delta.bypasses,
        delta.after.resident_parts,
        delta.after.resident_bytes,
        spec.points.len()
    );
}

pub(super) fn run(ctx: ScanContext<'_>) -> Result<()> {
    let [b0, b1, b2] = ctx.part_bytes;
    let b0_u64 = u64::try_from(b0)?;
    let b1_u64 = u64::try_from(b1)?;
    let b2_u64 = u64::try_from(b2)?;
    let bc_bytes = b1 + b2;
    let bc_bytes_u64 = u64::try_from(bc_bytes)?;
    let ab_bytes_u64 = u64::try_from(b0 + b1)?;
    let all_bytes_u64 = u64::try_from(b0 + b1 + b2)?;
    let single_part_budget = ctx.single_part_budget;
    let watermark = ctx.grant.watermark;

    ensure(
        ctx.parts.len() == 3
            && ctx.receipts.len() == 3
            && single_part_budget < ctx.min_pair_bytes
            && b0 <= single_part_budget
            && b1 <= single_part_budget
            && b2 <= single_part_budget,
        format!(
            "invalid scan geometry: parts={} receipts={} part_bytes={:?} single_part_budget={single_part_budget} min_pair_bytes={}",
            ctx.parts.len(),
            ctx.receipts.len(),
            ctx.part_bytes,
            ctx.min_pair_bytes
        ),
    )?;

    let window_a = build_window_spec(ctx.pool, "block_0", watermark, BLOCKS[0].to_vec(), 1, b0)?;
    let mut scan_points = Vec::with_capacity(4);
    scan_points.extend_from_slice(&BLOCKS[1]);
    scan_points.extend_from_slice(&BLOCKS[2]);
    let window_bc = build_window_spec(ctx.pool, "blocks_1_2", watermark, scan_points, 2, bc_bytes)?;

    println!(
        "scan_mode hot_window={} scan_window={} single_part_budget={single_part_budget} min_pair_bytes={} watermark=epoch:{}/seq:{}",
        window_a.label,
        window_bc.label,
        ctx.min_pair_bytes,
        watermark.epoch.0,
        watermark.committed_seq.0
    );

    // Path 1: ordinary `query_window` on its own cold-start tier with single-part budget.
    let normal_tier = open_tier(ctx.objects, single_part_budget)?;
    let mut normal_reader = open_reader(
        ctx.local,
        ctx.store,
        &normal_tier,
        ctx.parts,
        ctx.receipts,
        ctx.grant,
    )?;
    ensure_cold_start("normal", &normal_tier, single_part_budget)?;
    let mut normal = ScanRunner {
        tier: &normal_tier,
        reader: &mut normal_reader,
        budget_bytes: single_part_budget,
    };

    let (normal_warm, normal_warm_outcome, normal_warm_rows) = normal.query(
        "normal_warm_a",
        &window_a,
        true,
        RoundExpectation {
            gets: 1,
            fetched_bytes: b0_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    print_stage(
        "normal_warm_a",
        "query_window",
        &window_a,
        normal_warm,
        normal_warm_rows,
    );

    let (normal_scan, normal_scan_outcome, normal_scan_rows) = normal.query(
        "normal_scan_bc",
        &window_bc,
        true,
        RoundExpectation {
            gets: 2,
            fetched_bytes: bc_bytes_u64,
            hits: 0,
            evictions: 2,
            evicted_bytes: ab_bytes_u64,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b2,
        },
    )?;
    print_stage(
        "normal_scan_bc",
        "query_window",
        &window_bc,
        normal_scan,
        normal_scan_rows,
    );

    let (normal_reread, normal_reread_outcome, normal_reread_rows) = normal.query(
        "normal_reread_a",
        &window_a,
        true,
        RoundExpectation {
            gets: 1,
            fetched_bytes: b0_u64,
            hits: 0,
            evictions: 1,
            evicted_bytes: b2_u64,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    ensure(
        normal_reread_outcome == normal_warm_outcome,
        "normal_reread_a outcome diverged from normal_warm_a",
    )?;
    print_stage(
        "normal_reread_a",
        "query_window",
        &window_a,
        normal_reread,
        normal_reread_rows,
    );

    let normal_three_stage = normal_tier
        .cache_stats()
        .ok_or("missing normal three-stage cache stats")?;

    // Path 2: independent cold-start tier with equal single-part budget using `query_window_no_admit`
    // for the B/C scan so A remains cached for the subsequent reread.
    let scan_tier = open_tier(ctx.objects, single_part_budget)?;
    let mut scan_reader = open_reader(
        ctx.local,
        ctx.store,
        &scan_tier,
        ctx.parts,
        ctx.receipts,
        ctx.grant,
    )?;
    ensure_cold_start("no_admit", &scan_tier, single_part_budget)?;
    let mut no_admit = ScanRunner {
        tier: &scan_tier,
        reader: &mut scan_reader,
        budget_bytes: single_part_budget,
    };

    let (no_admit_warm, no_admit_warm_outcome, no_admit_warm_rows) = no_admit.query(
        "no_admit_warm_a",
        &window_a,
        true,
        RoundExpectation {
            gets: 1,
            fetched_bytes: b0_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    ensure(
        no_admit_warm_outcome == normal_warm_outcome,
        "no_admit_warm_a outcome diverged from ordinary path",
    )?;
    print_stage(
        "no_admit_warm_a",
        "query_window",
        &window_a,
        no_admit_warm,
        no_admit_warm_rows,
    );

    let (no_admit_scan, no_admit_scan_outcome, no_admit_scan_rows) = no_admit.query(
        "no_admit_scan_bc",
        &window_bc,
        false,
        RoundExpectation {
            gets: 2,
            fetched_bytes: bc_bytes_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    ensure(
        no_admit_scan_outcome == normal_scan_outcome,
        "no_admit_scan_bc outcome diverged from ordinary path",
    )?;
    print_stage(
        "no_admit_scan_bc",
        "query_window_no_admit",
        &window_bc,
        no_admit_scan,
        no_admit_scan_rows,
    );

    let (no_admit_reread, no_admit_reread_outcome, no_admit_reread_rows) = no_admit.query(
        "no_admit_reread_a",
        &window_a,
        true,
        RoundExpectation {
            gets: 0,
            fetched_bytes: 0,
            hits: 1,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    ensure(
        no_admit_reread_outcome == normal_reread_outcome,
        "no_admit_reread_a outcome diverged from ordinary path",
    )?;
    print_stage(
        "no_admit_reread_a",
        "query_window",
        &window_a,
        no_admit_reread,
        no_admit_reread_rows,
    );

    let no_admit_three_stage = scan_tier
        .cache_stats()
        .ok_or("missing no_admit three-stage cache stats")?;

    // Check 1: rescan B/C via `query_window_no_admit` to prove B/C were not retained while A stays hot.
    let (rescan_bc, rescan_bc_outcome, rescan_bc_rows) = no_admit.query(
        "no_admit_rescan_bc",
        &window_bc,
        false,
        RoundExpectation {
            gets: 2,
            fetched_bytes: bc_bytes_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    ensure(
        rescan_bc_outcome == normal_scan_outcome,
        "no_admit_rescan_bc outcome diverged from ordinary path",
    )?;
    print_stage(
        "no_admit_rescan_bc",
        "query_window_no_admit",
        &window_bc,
        rescan_bc,
        rescan_bc_rows,
    );

    // Check 2: narrower watermark cut over the same B/C time range hides C consistently on both paths.
    let cut_watermark = ReadWatermark::new(
        Epoch(ctx.parts[1].max_origin.epoch),
        TabletSeq(ctx.parts[1].max_origin.tablet_seq),
    );
    ensure(
        cut_watermark.epoch == watermark.epoch
            && cut_watermark.committed_seq < watermark.committed_seq
            && ctx.parts[1].max_origin.is_visible_at(cut_watermark)
            && !ctx.parts[2].min_origin.is_visible_at(cut_watermark),
        format!(
            "unexpected part origins for watermark cut: b={:?}..={:?} c={:?}..={:?} full={watermark:?}",
            ctx.parts[1].min_origin,
            ctx.parts[1].max_origin,
            ctx.parts[2].min_origin,
            ctx.parts[2].max_origin
        ),
    )?;
    let committed_cut = ctx.pool.lock().query_scope_window_with_quota(
        TABLET,
        SCOPE,
        cut_watermark,
        window_bc.window.range,
        1,
    )?;
    let cut_points = BLOCKS[1].to_vec();
    verify_samples(
        "watermark_cut_pool",
        &committed_cut,
        &committed_cut,
        &cut_points,
    )?;
    let cut_spec = WindowSpec {
        label: "blocks_1_2_at_b_watermark",
        window: L1Window {
            tablet_id: TABLET,
            scope_id: SCOPE,
            range: window_bc.window.range,
            watermark: cut_watermark,
        },
        committed: committed_cut,
        points: cut_points,
        archived_parts: 1,
        backfill_bytes: b1,
    };
    let (normal_cut, normal_cut_outcome, normal_cut_rows) = normal.query(
        "watermark_cut_normal",
        &cut_spec,
        true,
        RoundExpectation {
            gets: 1,
            fetched_bytes: b1_u64,
            hits: 0,
            evictions: 1,
            evicted_bytes: b0_u64,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b1,
        },
    )?;
    let (no_admit_cut, no_admit_cut_outcome, no_admit_cut_rows) = no_admit.query(
        "watermark_cut_no_admit",
        &cut_spec,
        false,
        RoundExpectation {
            gets: 1,
            fetched_bytes: b1_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    ensure(
        no_admit_cut_outcome == normal_cut_outcome && normal_cut_rows == no_admit_cut_rows,
        "watermark cut outcome diverged between query_window and query_window_no_admit",
    )?;
    let (no_admit_hot_a, no_admit_hot_a_outcome, _) = no_admit.query(
        "no_admit_reuse_cached_a",
        &window_a,
        false,
        RoundExpectation {
            gets: 0,
            fetched_bytes: 0,
            hits: 1,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    ensure(
        no_admit_hot_a_outcome == normal_warm_outcome,
        "no_admit_reuse_cached_a outcome diverged from ordinary path",
    )?;
    println!(
        "watermark_check cut_watermark=epoch:{}/seq:{} window={} visible_parts={} normal_gets={} no_admit_gets={} no_admit_reuse_a_hits={} no_admit_resident={}_parts/{}_bytes reconciled_samples={no_admit_cut_rows}/{} outcome_match=true",
        cut_watermark.epoch.0,
        cut_watermark.committed_seq.0,
        cut_spec.label,
        cut_spec.archived_parts,
        normal_cut.gets,
        no_admit_cut.gets,
        no_admit_hot_a.total_hits,
        no_admit_hot_a.after.resident_parts,
        no_admit_hot_a.after.resident_bytes,
        cut_spec.points.len()
    );

    // Check 3: explicit hard read-budget boundary — `query_window_no_admit` still reclaims idle A
    // when the hard body budget can hold only one encoded part at a time.
    let pressure_tier = ColdTier::start_with_read_budget(
        DirectoryObjects::open(ctx.objects)?,
        MAX_PART_BYTES,
        single_part_budget,
        single_part_budget,
    )?
    .with_object_stats();
    let mut pressure_reader = open_reader(
        ctx.local,
        ctx.store,
        &pressure_tier,
        ctx.parts,
        ctx.receipts,
        ctx.grant,
    )?;
    ensure_cold_start("hard_pressure", &pressure_tier, single_part_budget)?;
    ensure(
        pressure_tier.read_budget_stats()
            == Some(ColdReadBudgetStats {
                budget_bytes: single_part_budget,
                used_bytes: 0,
                rejections: 0,
            }),
        format!(
            "hard_pressure: unexpected initial read budget stats {:?}",
            pressure_tier.read_budget_stats()
        ),
    )?;
    let mut pressure = ScanRunner {
        tier: &pressure_tier,
        reader: &mut pressure_reader,
        budget_bytes: single_part_budget,
    };
    let (_, pressure_warm_outcome, _) = pressure.query(
        "hard_pressure_warm_a",
        &window_a,
        true,
        RoundExpectation {
            gets: 1,
            fetched_bytes: b0_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    ensure(
        pressure_warm_outcome == normal_warm_outcome
            && pressure_tier.read_budget_stats()
                == Some(ColdReadBudgetStats {
                    budget_bytes: single_part_budget,
                    used_bytes: b0,
                    rejections: 0,
                }),
        format!(
            "hard_pressure_warm_a: unexpected read budget stats {:?}",
            pressure_tier.read_budget_stats()
        ),
    )?;
    let (pressure_scan, pressure_scan_outcome, pressure_scan_rows) = pressure.query(
        "hard_pressure_scan_bc",
        &window_bc,
        false,
        RoundExpectation {
            gets: 2,
            fetched_bytes: bc_bytes_u64,
            hits: 0,
            evictions: 1,
            evicted_bytes: b0_u64,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 0,
            resident_bytes: 0,
        },
    )?;
    let pressure_budget_after_scan = pressure_tier
        .read_budget_stats()
        .ok_or("missing hard_pressure read budget stats")?;
    ensure(
        pressure_scan_outcome == normal_scan_outcome
            && pressure_budget_after_scan
                == ColdReadBudgetStats {
                    budget_bytes: single_part_budget,
                    used_bytes: 0,
                    rejections: 0,
                },
        format!(
            "hard_pressure_scan_bc: unexpected read budget stats {pressure_budget_after_scan:?}"
        ),
    )?;
    let (pressure_reread, pressure_reread_outcome, _) = pressure.query(
        "hard_pressure_reread_a",
        &window_a,
        true,
        RoundExpectation {
            gets: 1,
            fetched_bytes: b0_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 1,
            resident_bytes: b0,
        },
    )?;
    let pressure_budget_final = pressure_tier
        .read_budget_stats()
        .ok_or("missing final hard_pressure read budget stats")?;
    ensure(
        pressure_reread_outcome == normal_warm_outcome
            && pressure_budget_final
                == ColdReadBudgetStats {
                    budget_bytes: single_part_budget,
                    used_bytes: b0,
                    rejections: 0,
                },
        format!("hard_pressure_reread_a: unexpected read budget stats {pressure_budget_final:?}"),
    )?;
    println!(
        "hard_memory_pressure read_budget={} scan_gets={} scan_fetched_bytes={} scan_evictions={} scan_evicted_bytes={} scan_resident={}_parts/{}_bytes reread_a_gets={} reread_a_hits={} read_budget_used_after_scan={} rejections={} reconciled_samples={pressure_scan_rows}/{}",
        pressure_budget_after_scan.budget_bytes,
        pressure_scan.gets,
        pressure_scan.fetched_bytes,
        pressure_scan.evictions,
        pressure_scan.evicted_bytes,
        pressure_scan.after.resident_parts,
        pressure_scan.after.resident_bytes,
        pressure_reread.gets,
        pressure_reread.total_hits,
        pressure_budget_after_scan.used_bytes,
        pressure_budget_final.rejections,
        window_bc.points.len()
    );

    let saved_gets = normal_three_stage
        .object_gets
        .checked_sub(no_admit_three_stage.object_gets)
        .ok_or("no_admit path issued more GETs than ordinary path")?;
    let saved_bytes = normal_three_stage
        .fetched_bytes
        .checked_sub(no_admit_three_stage.fetched_bytes)
        .ok_or("no_admit path fetched more bytes than ordinary path")?;
    let extra_hits = no_admit_three_stage
        .total_hits()
        .checked_sub(normal_three_stage.total_hits())
        .ok_or("no_admit path had fewer hits than ordinary path")?;
    let avoided_evictions = normal_three_stage
        .evictions
        .checked_sub(no_admit_three_stage.evictions)
        .ok_or("no_admit path had more evictions than ordinary path")?;
    ensure(
        normal_three_stage.budget_bytes == single_part_budget
            && no_admit_three_stage.budget_bytes == single_part_budget
            && normal_three_stage.object_gets == 4
            && normal_three_stage.fetched_bytes == all_bytes_u64 + b0_u64
            && normal_three_stage.total_hits() == 0
            && normal_three_stage.evictions == 3
            && no_admit_three_stage.object_gets == 3
            && no_admit_three_stage.fetched_bytes == all_bytes_u64
            && no_admit_three_stage.total_hits() == 1
            && no_admit_three_stage.evictions == 0
            && no_admit_three_stage.budget_bypasses == 0
            && saved_gets == 1
            && saved_bytes == b0_u64
            && extra_hits == 1
            && avoided_evictions == 3
            && rescan_bc.gets == 2
            && rescan_bc.fetched_bytes == bc_bytes_u64
            && rescan_bc.total_hits == 0
            && rescan_bc.bypasses == 0,
        format!(
            "unexpected scan summary: normal={normal_three_stage:?} no_admit={no_admit_three_stage:?} rescan={rescan_bc:?}"
        ),
    )?;
    println!(
        "summary mode=scan single_part_budget={single_part_budget} normal_gets={} normal_fetched_bytes={} normal_hits={} normal_evictions={} no_admit_gets={} no_admit_fetched_bytes={} no_admit_hits={} no_admit_evictions={} saved_gets={saved_gets} saved_bytes={saved_bytes} extra_hits={extra_hits} avoided_evictions={avoided_evictions} rescan_bc_gets={} rescan_bc_fetched_bytes={} rescan_bc_hits={} archive_verify_gets={} archive_verify_bytes={}",
        normal_three_stage.object_gets,
        normal_three_stage.fetched_bytes,
        normal_three_stage.total_hits(),
        normal_three_stage.evictions,
        no_admit_three_stage.object_gets,
        no_admit_three_stage.fetched_bytes,
        no_admit_three_stage.total_hits(),
        no_admit_three_stage.evictions,
        rescan_bc.gets,
        rescan_bc.fetched_bytes,
        rescan_bc.total_hits,
        ctx.archive_obj_stats.archive_gets.attempts,
        ctx.archive_obj_stats.archive_verified_bytes
    );
    println!(
        "note scope=local DirectoryObjects GET counts and verified client body bytes only (not process RSS, OS allocator reclamation, or remote object-store latency, bandwidth, or billing)."
    );
    println!(
        "note memory_pressure=query_window_no_admit skips cache admission on miss without counting budget_bypasses, but hard body/read budgets (ColdTier::start_with_read_budget / start_with_shared_read_budget / start_with_shared_body_budget) still apply until each L1PartReader drops and can still evict idle cached entries or reject reads under pressure."
    );
    Ok(())
}
