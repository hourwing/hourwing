// SPDX-License-Identifier: Apache-2.0
//! M1-G4 1,000-seed deterministic simulation regression suite (`seed in 0..1000`).
//!
//! Exercises 3-, 4-, and 5-node clusters under packet loss, variable latency & reordering,
//! duplication, asymmetric partitions, `±10,000 ppm` opposing crystal drift, transient crashes,
//! single permanent disk losses, CP Raft leader failovers, D5 Learner migrations, concurrent
//! multi-scope writes, cross-failover retries, and strong reads while checking `Inv1`–`Inv10`
//! at every step.

use hourwing_pacifica::{run_seed_simulation, SimulationStats};

#[test]
fn smoke_twenty_deterministic_seeds() {
    let mut aggregate = SimulationStats::default();
    for seed in 0..20u64 {
        match run_seed_simulation(seed) {
            Ok(stats) => aggregate.accumulate(&stats),
            Err(failure) => panic!("{failure}"),
        }
    }
    assert_eq!(aggregate.seeds_run, 20);
    assert_eq!(aggregate.total_steps, 2_000);
}

#[test]
fn thousand_deterministic_seeds_preserve_all_ten_core_invariants() {
    let mut aggregate = SimulationStats::default();

    for seed in 0..1_000u64 {
        match run_seed_simulation(seed) {
            Ok(stats) => aggregate.accumulate(&stats),
            Err(failure) => panic!("{failure}"),
        }
        if (seed + 1) % 250 == 0 {
            println!("completed {}/1000 deterministic seeds...", seed + 1);
        }
    }

    assert_eq!(aggregate.seeds_run, 1_000);
    assert!(aggregate.total_steps >= 100_000);
    assert!(aggregate.client_writes_acked_204 > 1_000);
    assert!(aggregate.retry_ledger_hits > 100);
    assert!(aggregate.strong_reads_ok_200 > 1_000);
    assert!(aggregate.secondary_reads_ok_200 > 100);
    assert!(aggregate.crashes_injected > 100);
    assert!(aggregate.permanent_disk_losses_injected > 50);
    assert!(aggregate.asymmetric_partitions_injected > 100);
    assert!(aggregate.cp_leader_switches > 50);
    assert!(
        aggregate.primary_failovers_completed + aggregate.secondary_replacements_completed > 100
    );
    assert!(aggregate.migrations_completed > 20);
    assert!(aggregate.reorder_buffer_events > 0);

    println!(
        "M1-G4 1,000-seed simulation telemetry: seeds={} steps={} writes_204={} retry_hits={} reads_200={} sec_reads_200={} paused_expired_caught={} gap_reads={} crashes={} disk_losses={} partitions={} cp_switches={} failovers={} sec_replacements={} migrations_done={} reorder_events={} stale_rejects={} l0={} l1={}",
        aggregate.seeds_run,
        aggregate.total_steps,
        aggregate.client_writes_acked_204,
        aggregate.retry_ledger_hits,
        aggregate.strong_reads_ok_200,
        aggregate.secondary_reads_ok_200,
        aggregate.paused_reads_expired_caught,
        aggregate.fail_closed_gap_reads,
        aggregate.crashes_injected,
        aggregate.permanent_disk_losses_injected,
        aggregate.asymmetric_partitions_injected,
        aggregate.cp_leader_switches,
        aggregate.primary_failovers_completed,
        aggregate.secondary_replacements_completed,
        aggregate.migrations_completed,
        aggregate.reorder_buffer_events,
        aggregate.stale_epoch_rejections,
        aggregate.l0_checkpoints,
        aggregate.l1_compactions,
    );
}
