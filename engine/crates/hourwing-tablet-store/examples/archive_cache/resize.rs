// SPDX-License-Identifier: Apache-2.0

use super::{
    diff_cache, ensure, read_and_check, CacheDelta, Result, RoundExpectation, Tier, WindowSpec,
};
use hourwing_tablet_store::l1_part::{
    cold::{ColdObjectStats, DirectoryObjects},
    tiered_read::L1WindowReader,
};

#[derive(Clone, Copy, Debug)]
struct ResizeExpectation {
    budget_before: usize,
    budget_after: usize,
    evictions: u64,
    evicted_bytes: u64,
    resident_parts: usize,
    resident_bytes: usize,
}

struct ResizeSession<'r, 'a, 'w> {
    tier: &'r Tier,
    reader: &'r mut L1WindowReader<'a, DirectoryObjects>,
    history: &'r WindowSpec<'w>,
    archive_obj_stats: ColdObjectStats,
}

impl ResizeSession<'_, '_, '_> {
    fn read_history(
        &mut self,
        stage: &str,
        expected_budget: usize,
        expect: RoundExpectation,
    ) -> Result<(CacheDelta, usize)> {
        let (delta, rows) = read_and_check(stage, self.tier, self.reader, self.history, expect)?;
        let obj_after = self.tier.object_stats().ok_or("missing object stats")?;
        ensure(
            delta.after.budget_bytes == expected_budget,
            format!(
                "{stage}: expected budget {expected_budget}, got {}",
                delta.after.budget_bytes
            ),
        )?;
        ensure(
            obj_after == self.archive_obj_stats,
            format!(
                "{stage}: cold read mutated archive object stats: {:?} -> {obj_after:?}",
                self.archive_obj_stats
            ),
        )?;
        Ok((delta, rows))
    }

    fn resize_budget(&self, stage: &str, expect: ResizeExpectation) -> Result<CacheDelta> {
        let before = self.tier.cache_stats().ok_or("missing cache stats")?;
        ensure(
            before.budget_bytes == expect.budget_before,
            format!(
                "{stage}: expected pre-resize budget {}, got {}",
                expect.budget_before, before.budget_bytes
            ),
        )?;
        self.tier.set_cache_budget(expect.budget_after);
        let after = self.tier.cache_stats().ok_or("missing cache stats")?;
        let obj_after = self.tier.object_stats().ok_or("missing object stats")?;
        let delta = diff_cache(before, after)?;
        ensure(
            obj_after == self.archive_obj_stats,
            format!(
                "{stage}: set_cache_budget mutated archive object stats: {:?} -> {obj_after:?}",
                self.archive_obj_stats
            ),
        )?;
        ensure(
            delta.gets == 0
                && delta.fetched_bytes == 0
                && delta.hot_hits == 0
                && delta.total_hits == 0
                && delta.evictions == expect.evictions
                && delta.evicted_bytes == expect.evicted_bytes
                && delta.bypasses == 0
                && delta.bypassed_bytes == 0
                && delta.after.budget_bytes == expect.budget_after
                && delta.after.resident_parts == expect.resident_parts
                && delta.after.resident_bytes == expect.resident_bytes
                && self.tier.cached_bytes() == expect.resident_bytes
                && delta.after.waiting_for_fill == 0,
            format!("{stage}: unexpected resize delta {delta:?}"),
        )?;
        Ok(delta)
    }

    fn print_read(&self, stage: &str, delta: CacheDelta, reconciled_rows: usize) {
        println!(
            "{stage} window={} budget={} parts=0_local+{}_archived gets={} fetched_bytes={} hits={} evictions={} bypasses={} bypassed_bytes={} cache_resident={}_parts/{}_bytes reconciled_samples={reconciled_rows}/{}",
            self.history.label,
            delta.after.budget_bytes,
            self.history.archived_parts,
            delta.gets,
            delta.fetched_bytes,
            delta.total_hits,
            delta.evictions,
            delta.bypasses,
            delta.bypassed_bytes,
            delta.after.resident_parts,
            delta.after.resident_bytes,
            self.history.points.len()
        );
    }

    fn print_resize(&self, stage: &str, budget_before: usize, delta: CacheDelta) {
        println!(
            "{stage} budget_before={budget_before} budget_after={} gets={} fetched_bytes={} evictions={} evicted_bytes={} bypasses={} cache_resident={}_parts/{}_bytes",
            delta.after.budget_bytes,
            delta.gets,
            delta.fetched_bytes,
            delta.evictions,
            delta.evicted_bytes,
            delta.bypasses,
            delta.after.resident_parts,
            delta.after.resident_bytes
        );
    }
}

pub(super) fn run(
    tier: &Tier,
    reader: &mut L1WindowReader<'_, DirectoryObjects>,
    history: &WindowSpec<'_>,
    cache_budget: usize,
    window_01_bytes: usize,
    archive_obj_stats: ColdObjectStats,
) -> Result<()> {
    let window_bytes_u64 = u64::try_from(window_01_bytes)?;
    let mut session = ResizeSession {
        tier,
        reader,
        history,
        archive_obj_stats,
    };

    println!(
        "resize_mode window={} initial_budget={cache_budget} shrink_budget=0 restored_budget={cache_budget}",
        session.history.label
    );

    // Stage 1: cold read populates the cache with the 2-part historical window.
    let (cold, cold_rows) = session.read_history(
        "cold_read",
        cache_budget,
        RoundExpectation {
            gets: 2,
            fetched_bytes: window_bytes_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 2,
            resident_bytes: window_01_bytes,
        },
    )?;
    session.print_read("cold_read", cold, cold_rows);

    // Stage 2: repeated read of the same window hits cache with zero GETs.
    let (warm, warm_rows) = session.read_history(
        "warm_hit",
        cache_budget,
        RoundExpectation {
            gets: 0,
            fetched_bytes: 0,
            hits: 2,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 2,
            resident_bytes: window_01_bytes,
        },
    )?;
    session.print_read("warm_hit", warm, warm_rows);

    // Stage 3: online shrink to 0 immediately drops cached residency with zero object I/O.
    let shrink = session.resize_budget(
        "resize_to_zero",
        ResizeExpectation {
            budget_before: cache_budget,
            budget_after: 0,
            evictions: 2,
            evicted_bytes: window_bytes_u64,
            resident_parts: 0,
            resident_bytes: 0,
        },
    )?;
    session.print_resize("resize_to_zero", cache_budget, shrink);

    // Stage 4: reading the same window at budget 0 fetches from DirectoryObjects and bypasses cache.
    let (bypass, bypass_rows) = session.read_history(
        "bypass_at_zero",
        0,
        RoundExpectation {
            gets: 2,
            fetched_bytes: window_bytes_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 2,
            bypassed_bytes: window_bytes_u64,
            resident_parts: 0,
            resident_bytes: 0,
        },
    )?;
    session.print_read("bypass_at_zero", bypass, bypass_rows);

    // Stage 5: restoring the budget issues no object I/O and leaves residency empty until read.
    let restore = session.resize_budget(
        "restore_budget",
        ResizeExpectation {
            budget_before: 0,
            budget_after: cache_budget,
            evictions: 0,
            evicted_bytes: 0,
            resident_parts: 0,
            resident_bytes: 0,
        },
    )?;
    session.print_resize("restore_budget", 0, restore);

    // Stage 6: first read after restoring the budget refills the cache from DirectoryObjects.
    let (refill, refill_rows) = session.read_history(
        "refill_after_restore",
        cache_budget,
        RoundExpectation {
            gets: 2,
            fetched_bytes: window_bytes_u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 2,
            resident_bytes: window_01_bytes,
        },
    )?;
    session.print_read("refill_after_restore", refill, refill_rows);

    // Stage 7: repeated read after refill hits cache again with zero GETs.
    let (rehit, rehit_rows) = session.read_history(
        "rehit_after_restore",
        cache_budget,
        RoundExpectation {
            gets: 0,
            fetched_bytes: 0,
            hits: 2,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 2,
            resident_bytes: window_01_bytes,
        },
    )?;
    session.print_read("rehit_after_restore", rehit, rehit_rows);

    let final_stats = session
        .tier
        .cache_stats()
        .ok_or("missing final cache stats")?;
    let final_obj = session
        .tier
        .object_stats()
        .ok_or("missing final object stats")?;
    let total_reconciled = cold_rows + warm_rows + bypass_rows + refill_rows + rehit_rows;
    let expected_total_rows = 5 * session.history.points.len();
    let post_restore_gets = refill.gets + rehit.gets;
    let post_restore_bytes = refill.fetched_bytes + rehit.fetched_bytes;
    let zero_two_reads_gets = bypass.gets * 2;
    let zero_two_reads_bytes = bypass.fetched_bytes * 2;
    let post_restore_saved_gets = zero_two_reads_gets
        .checked_sub(post_restore_gets)
        .ok_or("post-restore reads issued more GETs than zero-budget baseline")?;
    let post_restore_saved_bytes = zero_two_reads_bytes
        .checked_sub(post_restore_bytes)
        .ok_or("post-restore reads fetched more bytes than zero-budget baseline")?;
    let zero_five_reads_gets = bypass.gets * 5;
    let zero_five_reads_bytes = bypass.fetched_bytes * 5;
    let total_saved_gets = zero_five_reads_gets
        .checked_sub(final_stats.object_gets)
        .ok_or("resized tier issued more GETs than zero-budget baseline")?;
    let total_saved_bytes = zero_five_reads_bytes
        .checked_sub(final_stats.fetched_bytes)
        .ok_or("resized tier fetched more bytes than zero-budget baseline")?;

    ensure(
        final_obj == archive_obj_stats
            && total_reconciled == expected_total_rows
            && final_stats.budget_bytes == cache_budget
            && final_stats.resident_parts == 2
            && final_stats.resident_bytes == window_01_bytes
            && session.tier.cached_bytes() == window_01_bytes
            && final_stats.waiting_for_fill == 0
            && final_stats.total_failures() == 0
            && final_stats.object_gets == 6
            && final_stats.fetched_bytes == 3 * window_bytes_u64
            && final_stats.hot_hits == 4
            && final_stats.total_hits() == 4
            && final_stats.evictions == 2
            && final_stats.evicted_bytes == window_bytes_u64
            && final_stats.budget_bypasses == 2
            && final_stats.bypassed_bytes == window_bytes_u64
            && post_restore_gets == 2
            && post_restore_bytes == window_bytes_u64
            && post_restore_saved_gets == 2
            && post_restore_saved_bytes == window_bytes_u64
            && total_saved_gets == 4
            && total_saved_bytes == 2 * window_bytes_u64,
        format!(
            "unexpected resize summary: cache={final_stats:?} object={final_obj:?} reconciled={total_reconciled}/{expected_total_rows} post_restore_saved={post_restore_saved_gets}/{post_restore_saved_bytes} total_saved={total_saved_gets}/{total_saved_bytes}"
        ),
    )?;

    println!(
        "summary mode=resize total_reads=5 reconciled_samples={total_reconciled}/{expected_total_rows} total_gets={} total_fetched_bytes={} total_hits={} evictions={} evicted_bytes={} bypasses={} bypassed_bytes={} post_restore_gets={post_restore_gets} post_restore_bytes={post_restore_bytes} post_restore_vs_zero_saved_gets={post_restore_saved_gets} post_restore_vs_zero_saved_bytes={post_restore_saved_bytes} total_vs_zero_saved_gets={total_saved_gets} total_vs_zero_saved_bytes={total_saved_bytes} archive_verify_gets={} archive_verify_bytes={}",
        final_stats.object_gets,
        final_stats.fetched_bytes,
        final_stats.total_hits(),
        final_stats.evictions,
        final_stats.evicted_bytes,
        final_stats.budget_bypasses,
        final_stats.bypassed_bytes,
        archive_obj_stats.archive_gets.attempts,
        archive_obj_stats.archive_verified_bytes
    );
    println!(
        "note scope=local DirectoryObjects GET counts and verified client body bytes only (not process RSS, OS allocator reclamation, or remote object-store latency, bandwidth, or billing)."
    );
    println!(
        "note memory=set_cache_budget(0) drops ColdTier cache residency references only (resident_parts/resident_bytes -> 0); any caller still holding a live L1PartReader keeps its Arc-backed body pinned in memory until dropped (L1WindowReader drops each part reader after merging it)."
    );
    Ok(())
}
