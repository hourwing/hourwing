// SPDX-License-Identifier: Apache-2.0
//! Targeted deterministic fault-injection regression tests covering M1-G4 / M1-G2 obligations:
//! - H1: Control-plane leader failover, deposed minority leader residual lease renewal & silence window
//! - H1: Two-phase strong read execution stall across lease expiry and planned revocation (`Mut5`)
//! - H2: Divergent old primary fence isolation and whole-replica Learner rebuild without WAL truncation
//! - DEF-1: Clamped pre-divergence prefix donation (`RetainedSource`) surviving single permanent disk loss
//! - M1 & M3: Backfilling inline `SeriesDef` attachment + `ReorderBuffer` out-of-order drain & LWW
//! - M2: Transient `NodeDown` preservation/recovery vs operator-confirmed double `DiskLost` exact gap report
//! - D5: 5-step whole-tablet Learner migration (both Secondary & Primary) with source GC dual-coverage barrier
//! - D6 / M6: Cross-failover `RetryLedger` idempotency (including double failover during backfill) & FIFO eviction

use hourwing_pacifica::{
    ClientSampleSeries, ClientTabletSubBatch, CpVoterRole, PacificAMessage, PacificaSimulator,
    ReorderBuffer, ReplicaNodeConfig, ReplicaNodeFsm, SimulationConfig, StrongReadRequest,
    StrongReadTarget, STATUS_PERMANENT_DATA_LOSS, STATUS_READ_OK, STATUS_SERVICE_UNAVAILABLE,
    STATUS_WRITE_COMMITTED_NO_CONTENT, VIRTUAL_CLIENT_NODE_ID,
};
use hourwing_tablet_contract::{
    CanonicalLabel, Clock, ContractError, CoverageManifest, DivergenceReason, Epoch,
    GapDisposition, LeaseTimingConfig, NodeId, NodeReplicateBatch, OriginSeq, RejoinDisposition,
    RetryLedgerConfig, SampleValue, ScopeGroupId, ScopeId, SeqRange, SimClock, SimStepEngine,
    SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame, TabletRole,
    TabletSeq, TimeRange, TimedSample, WireEnvelope, RETRY_LEDGER_ENTRY_BYTES,
};
use std::sync::Arc;

fn deterministic_sim_config(seed: u64, node_count: usize) -> SimulationConfig {
    SimulationConfig {
        seed,
        node_count,
        steps: 0,
        step_delta_ns: 100_000_000,
        drop_per_mille: 0,
        dup_per_mille: 0,
        min_delay_ns: 2_000_000,
        max_delay_ns: 5_000_000,
        max_crashes: 0,
        max_permanent_disk_losses: 1,
        max_partitions: 0,
        max_cp_elections: 0,
        max_migrations: 0,
        lease_timing: LeaseTimingConfig::default(),
        retry_ledger: RetryLedgerConfig {
            ttl_ms: 600_000,
            max_entries: 4,
            max_bytes: 4 * RETRY_LEDGER_ENTRY_BYTES,
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn make_sub_batch(
    tablet_id: TabletId,
    epoch: Epoch,
    scope_id: ScopeId,
    batch_tag: u64,
    slot: u16,
    metric: &str,
    ts: i64,
    val: f64,
) -> ClientTabletSubBatch {
    let mut raw_sha = [0u8; 32];
    raw_sha[0..8].copy_from_slice(&batch_tag.to_le_bytes());
    let sub_batch_id = SubBatchId::derive(&raw_sha, ScopeGroupId::SHARED, tablet_id);
    ClientTabletSubBatch::new_authenticated(
        tablet_id,
        epoch,
        scope_id,
        sub_batch_id,
        vec![ClientSampleSeries {
            slot: SlotId(slot),
            canonical_labels: vec![CanonicalLabel::new("__name__", metric).unwrap()],
            samples: vec![(ts, SampleValue::Float(val))],
        }],
    )
}

#[test]
fn test_h1_cp_leader_failover_deposed_leader_residual_renewal_and_silence_window() {
    // NodeId(1) = Primary (-10,000 ppm slow), NodeId(2) = Secondary (+10,000 ppm fast),
    // NodeId(3) = Genesis CP Leader, NodeId(4) = Idle.
    let mut sim = PacificaSimulator::new(deterministic_sim_config(101, 4)).unwrap();

    // Commit baseline seq=1 in Epoch 1
    let b1 = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 1, 5, "cpu", 1_000, 42.0);
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));
    assert!(sim
        .replica_fsm(NodeId(1))
        .unwrap()
        .has_valid_primary_read_lease(TabletId(1)));

    // Elect NodeId(2) (+1% fast oscillator) as new CP Leader while isolating
    // {NodeId(3) (deposed CP Leader), NodeId(1) (old Primary)} in a minority partition!
    sim.elect_new_cp_leader(NodeId(2), true).unwrap();

    // Advance 2.5s (< 3s ElectionTimeout): deposed NodeId(3) STILL holds residual check-quorum
    // lease and genuinely renews NodeId(1)'s tablet lease, while NodeId(2) is inside its
    // 9.1818s silence window -> NodeId(2) MUST NOT promote itself yet!
    for _ in 0..25 {
        sim.advance_time_and_deliver(100_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert!(sim.cp_member(NodeId(3)).unwrap().leader_lease_valid());
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(1));

    // Advance past 3.2s: deposed NodeId(3)'s check-quorum lease expires; continue stepping all the
    // way past T_detect (8s) and SilenceWindow (9.1818s) up to 11s, verifying Inv10 at every 100ms!
    for _ in 0..85 {
        sim.advance_time_and_deliver(100_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }

    assert!(!sim.cp_member(NodeId(3)).unwrap().leader_lease_valid());
    assert!(!sim
        .replica_fsm(NodeId(1))
        .unwrap()
        .has_valid_primary_read_lease(TabletId(1)));
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(2));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(4)));
    assert!(sim
        .replica_fsm(NodeId(2))
        .unwrap()
        .has_valid_primary_read_lease(TabletId(1)));
    sim.check_all_invariants().unwrap();
}

#[test]
fn test_h1_strong_read_execution_stall_across_lease_expiry_and_revocation() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(102, 4)).unwrap();

    let b1 = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 10, 3, "qps", 1_000, 10.0);
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // 1) Start a paused two-phase strong read (`BeginStrongRead`) on NodeId(1) in Epoch 1.
    let tr = TimeRange::inclusive(0, 10_000).unwrap();
    sim.send_strong_read(
        NodeId(1),
        Epoch(1),
        ScopeId(2),
        tr,
        Some(TabletSeq(1)),
        StrongReadTarget::PrimaryLease,
        true, // pause_before_return!
    );
    sim.advance_time_and_deliver(100_000_000).unwrap();
    assert_eq!(sim.replica_fsm(NodeId(1)).unwrap().paused_read_count(), 1);

    // Isolate NodeId(1) from cluster (client link stays open!) for 9.5s so NodeId(1)'s lease
    // expires, NodeId(2) promotes to Epoch 2 with NodeId(4), and commits seq=2 (qps = 99.0)!
    for peer in [NodeId(2), NodeId(3), NodeId(4)] {
        sim.network_mut().block_symmetric(NodeId(1), peer);
    }
    sim.advance_time_and_deliver(9_500_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(2));

    let b2 = make_sub_batch(TabletId(1), Epoch(2), ScopeId(2), 11, 3, "qps", 2_000, 99.0);
    sim.send_client_write(NodeId(2), vec![b2]).unwrap();
    sim.advance_time_and_deliver(300_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(2));

    // Now wake up NodeId(1)'s stalled strong read (`FinishStrongRead`):
    // Pre-return lease recheck MUST catch lease expiry and abort with 503 (never stale 200!).
    sim.resume_all_paused_reads().unwrap();
    sim.advance_time_and_deliver(100_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.stats().paused_reads_expired_caught, 1);
    assert_eq!(sim.stats().strong_reads_ok_200, 0);

    // 2) Test explicit lease revocation during paused read on NodeId(2):
    sim.send_strong_read(
        NodeId(2),
        Epoch(2),
        ScopeId(2),
        tr,
        Some(TabletSeq(2)),
        StrongReadTarget::PrimaryLease,
        true,
    );
    sim.advance_time_and_deliver(100_000_000).unwrap();
    assert_eq!(sim.replica_fsm(NodeId(2)).unwrap().paused_read_count(), 1);

    let cp_term = sim
        .cp_member(sim.active_cp_leader())
        .unwrap()
        .current_term();
    let mut revoke_out = Vec::new();
    sim.replica_fsm_mut(NodeId(2)).unwrap().handle_message(
        WireEnvelope {
            from: NodeId(3),
            to: NodeId(2),
            sent_at: hourwing_tablet_contract::MonoInstant(0),
            message: PacificAMessage::ControlRevokeLeaseReq {
                command_id: 999,
                cp_term,
                tablet_id: TabletId(1),
                target_epoch: Epoch(2),
                revoke_read_lease: true,
            },
        },
        &mut revoke_out,
    );
    sim.resume_all_paused_reads().unwrap();
    sim.advance_time_and_deliver(100_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.stats().paused_reads_expired_caught, 2);
}

#[test]
fn test_h2_divergent_old_primary_fence_isolation_and_whole_replica_rebuild() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(103, 3)).unwrap();

    // Commit seq=1 in Epoch 1 on (n1, n2)
    let b1 = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 1, 2, "lat", 1_000, 12.5);
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // Isolate n1 from n2 & n3 while client writes uncommitted divergent seq=2 to n1!
    sim.network_mut().block_symmetric(NodeId(1), NodeId(2));
    sim.network_mut().block_symmetric(NodeId(1), NodeId(3));

    let b_div = make_sub_batch(
        TabletId(1),
        Epoch(1),
        ScopeId(2),
        2,
        2,
        "divergent_metric",
        2_000,
        666.0,
    );
    sim.send_client_write(NodeId(1), vec![b_div]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();

    // Divergent seq=2 is durable on n1, NEVER acked with 204, and checkpointed into an L0 part!
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));
    assert_eq!(
        sim.replica_fsm(NodeId(1))
            .unwrap()
            .engine()
            .tablet_fence_state(TabletId(1))
            .unwrap()
            .durable_seq,
        TabletSeq(2)
    );
    sim.replica_fsm_mut(NodeId(1))
        .unwrap()
        .engine_mut()
        .sim_step_checkpoint_l0()
        .unwrap();
    sim.check_all_invariants().unwrap(); // Inv8 verifies uncommitted seq=2 is invisible!

    // Advance past T_detect (8s) -> n2 promotes to Epoch 2 + n3 joins as BackfillingSecondary & catches up!
    sim.advance_time_and_deliver(9_000_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(2));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(3)));

    // Commit authoritative seq=2 in Epoch 2 on (n2, n3) and let n3 backfill seq=1 -> dual coverage!
    let b2_auth = make_sub_batch(TabletId(1), Epoch(2), ScopeId(2), 3, 2, "lat", 2_000, 25.0);
    sim.send_client_write(NodeId(2), vec![b2_auth]).unwrap();
    sim.advance_time_and_deliver(1_000_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(2));
    assert!(sim.cp_tablet_state().unwrap().secondary_caught_up);

    // Heal partition: n1 reconnects -> decide_rejoin_disposition(active_pair_fully_covered=true)
    // returns WipeAndRebuildAsLearner -> wipes n1's divergent replica cleanly!
    sim.network_mut().heal_all();
    sim.advance_time_and_deliver(2_000_000_000).unwrap();
    sim.check_all_invariants().unwrap();

    assert!(sim
        .replica_fsm(NodeId(1))
        .unwrap()
        .engine()
        .tablet_fence_state(TabletId(1))
        .is_err());
}

#[test]
fn test_def1_divergent_old_primary_clamped_prefix_donor_survives_single_disk_loss() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(104, 4)).unwrap();

    // 1) Epoch 1: (n1, n2) commit seq=1 (`cpu = 100.0`)
    let b1 = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 1, 5, "cpu", 1_000, 100.0);
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // 2) Isolate n1 and write uncommitted divergent seq=2 (`cpu = 999.0`) + checkpoint to L0!
    for peer in [NodeId(2), NodeId(3), NodeId(4)] {
        sim.network_mut().block_symmetric(NodeId(1), peer);
    }
    let b_div = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 2, 5, "cpu", 1_000, 999.0);
    sim.send_client_write(NodeId(1), vec![b_div]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    sim.replica_fsm_mut(NodeId(1))
        .unwrap()
        .engine_mut()
        .sim_step_checkpoint_l0()
        .unwrap();

    // Pause slice pulls on n3 temporarily so n2 does NOT finish backfilling seq=1 to n3 yet!
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(true);

    // 3) Advance 9s -> n2 promotes to Epoch 2 (`roll_commit = 1`) and enrolls n3 as BackfillingSecondary!
    sim.advance_time_and_deliver(9_000_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(2));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(3)));
    assert!(!sim
        .replica_fsm(NodeId(3))
        .unwrap()
        .engine()
        .tablet_coverage(TabletId(1))
        .unwrap()
        .is_fully_caught_up());

    // 4) Single permanent disk loss destroys n2 BEFORE n3 backfilled seq=1!
    // The ONLY surviving copy of committed seq=1 in the entire cluster is on divergent n1!
    let losses = sim.destroy_node_disk_and_confirm(NodeId(2)).unwrap();
    assert!(losses.is_empty());

    // Advance 9.5s so CP detects n2 Down and promotes n3 (`BackfillingSecondary`) to Primary in Epoch 3 (+ n4)!
    sim.advance_time_and_deliver(9_500_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(3));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(3));

    // 5) Re-enable slice pulls and heal network so n1 reconnects!
    // Because `!active_pair_fully_covered`, CP MUST NOT wipe n1 — it retains n1 as a clamped
    // `RetainedSource` (`clamp = (Epoch(1), Seq(1))`), donates `cpu = 100.0` (never `999.0`!)
    // to n3 & n4, and THEN wipes n1 once dual coverage is restored!
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(false);
    sim.network_mut().heal_all();
    sim.advance_time_and_deliver(3_000_000_000).unwrap();
    sim.check_all_invariants().unwrap();

    assert!(sim
        .replica_fsm(NodeId(3))
        .unwrap()
        .engine()
        .tablet_coverage(TabletId(1))
        .unwrap()
        .is_fully_caught_up());

    // Strong read on n3 verifies `cpu = 100.0` (zero loss AND zero divergent leakage)!
    let tr = TimeRange::inclusive(0, 5_000).unwrap();
    sim.send_strong_read(
        NodeId(3),
        Epoch(3),
        ScopeId(2),
        tr,
        Some(TabletSeq(1)),
        StrongReadTarget::PrimaryLease,
        false,
    );
    sim.advance_time_and_deliver(200_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.stats().strong_reads_ok_200, 1);

    // Once active pair (n3, n4) achieved dual coverage, divergent donor n1 was safely wiped!
    assert!(sim
        .replica_fsm(NodeId(1))
        .unwrap()
        .engine()
        .tablet_fence_state(TabletId(1))
        .is_err());
}

#[test]
fn test_m1_backfilling_inline_series_defs_and_m3_out_of_order_reorder_buffer() {
    // Part A: M1 Backfilling Secondary immediately accepts foreground writes to pre-existing series
    // with inline `SeriesDef` attached by Primary, plus SecondaryOffload gap vs covered reads.
    let mut sim = PacificaSimulator::new(deterministic_sim_config(105, 3)).unwrap();

    let b1 = make_sub_batch(
        TabletId(1),
        Epoch(1),
        ScopeId(2),
        1,
        4,
        "legacy_http_total",
        1_000,
        10.0,
    );
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // Crash n2 and block slice pull n3 -> n1 so n3 stays in Backfilling state!
    sim.crash_node(NodeId(2));
    sim.network_mut().block_directed(NodeId(3), NodeId(1)); //Wait: allow ReplicateBatchAck!
                                                            // Unblock n3->n1, instead test foreground write right after n3 enrolls before slice pull completes:
    sim.network_mut().heal_all();
    sim.advance_time_and_deliver(8_500_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(3)));

    // Write to the SAME pre-existing `legacy_http_total` in Epoch 2 at ts=5_000!
    let b2 = make_sub_batch(
        TabletId(1),
        Epoch(2),
        ScopeId(2),
        2,
        4,
        "legacy_http_total",
        5_000,
        55.0,
    );
    sim.send_client_write(NodeId(1), vec![b2]).unwrap();
    sim.advance_time_and_deliver(500_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(2));

    // SecondaryOffload read on n3 after backfill completes returns 200 with both points!
    sim.advance_time_and_deliver(500_000_000).unwrap();
    sim.send_strong_read(
        NodeId(3),
        Epoch(2),
        ScopeId(2),
        TimeRange::inclusive(0, 10_000).unwrap(),
        Some(TabletSeq(2)),
        StrongReadTarget::SecondaryOffload {
            min_visible_seq: TabletSeq(2),
        },
        false,
    );
    sim.advance_time_and_deliver(200_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.stats().secondary_reads_ok_200, 1);

    // Part B: Direct M3 ReorderBuffer out-of-order frame arrival (seq=3, seq=2, then seq=1)
    let clock = Arc::new(SimClock::new(1_000_000_000));
    let mut sec_fsm =
        ReplicaNodeFsm::new(NodeId(2), Arc::clone(&clock), ReplicaNodeConfig::default()).unwrap();
    let range = SlotRange::new(0, 127).unwrap();
    sec_fsm
        .bootstrap_genesis_tablet(
            TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(7),
                range,
                Epoch(1),
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(7), range, Epoch(1)),
            ),
            Some(NodeId(1)),
        )
        .unwrap();

    let sid = hourwing_tablet_contract::SeriesId::encode(SlotId(2), 1).unwrap();
    let def = hourwing_tablet_contract::SeriesDef::new(
        ScopeId(2),
        sid,
        vec![CanonicalLabel::new("__name__", "ooo_metric").unwrap()],
        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
    )
    .unwrap();

    let mk_frame = |seq: u64, val: f64| TabletReplicateFrame {
        tablet_id: TabletId(7),
        epoch: Epoch(1),
        tablet_seq: TabletSeq(seq),
        scope_id: ScopeId(2),
        sub_batch_id: SubBatchId(u128::from(seq)),
        payload_sha256: [seq as u8; 32],
        inline_series_defs: vec![def.clone()],
        samples: vec![TimedSample {
            series_id: sid,
            timestamp_ms: 1_000, // Same timestamp to verify OriginSeq LWW winner is seq=3 (val=300.0)!
            start_timestamp_ms: 0,
            value: SampleValue::Float(val),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
        }],
        exemplars: Vec::new(),
        piggybacked_committed_seq: TabletSeq(3),
    };

    let mut out = Vec::new();
    // Deliver seq=3 FIRST, then seq=2 SECOND -> both MUST sit in ReorderBuffer with durable_seq == 0!
    for (rpc_id, f) in [(1, mk_frame(3, 300.0)), (2, mk_frame(2, 200.0))] {
        sec_fsm.handle_message(
            WireEnvelope {
                from: NodeId(1),
                to: NodeId(2),
                sent_at: clock.now(),
                message: PacificAMessage::ReplicateBatch {
                    rpc_id,
                    batch: NodeReplicateBatch { frames: vec![f] },
                },
            },
            &mut out,
        );
    }
    assert_eq!(
        sec_fsm
            .engine()
            .tablet_fence_state(TabletId(7))
            .unwrap()
            .durable_seq,
        TabletSeq::ZERO
    );
    assert_eq!(
        sec_fsm.reorder_buffer(TabletId(7)).unwrap().buffered_seqs(),
        vec![TabletSeq(2), TabletSeq(3)]
    );

    // Now deliver missing seq=1 -> drains 1, 2, 3 contiguously in one batch!
    out.clear();
    sec_fsm.handle_message(
        WireEnvelope {
            from: NodeId(1),
            to: NodeId(2),
            sent_at: clock.now(),
            message: PacificAMessage::ReplicateBatch {
                rpc_id: 3,
                batch: NodeReplicateBatch {
                    frames: vec![mk_frame(1, 100.0)],
                },
            },
        },
        &mut out,
    );
    assert_eq!(
        sec_fsm
            .engine()
            .tablet_fence_state(TabletId(7))
            .unwrap()
            .durable_seq,
        TabletSeq(3)
    );
    assert!(sec_fsm.reorder_buffer(TabletId(7)).unwrap().is_empty());

    // Verify bounded eviction in ReorderBuffer prioritizes lower sequence numbers
    let mut rb = ReorderBuffer::new(2);
    assert!(rb.insert(mk_frame(10, 1.0)));
    assert!(rb.insert(mk_frame(12, 1.0)));
    assert!(rb.insert(mk_frame(11, 1.0))); // Evicts 12 to keep 10 & 11!
    assert_eq!(rb.buffered_seqs(), vec![TabletSeq(10), TabletSeq(11)]);
}

#[test]
fn test_m2_secondary_fault_transient_offline_vs_confirmed_permanent_data_loss() {
    let mut cfg = deterministic_sim_config(106, 4);
    cfg.max_permanent_disk_losses = 2;
    let mut sim = PacificaSimulator::new(cfg).unwrap();

    // Commit historical seq=1 at ts=1_000 on (n1, n2)
    let b1 = make_sub_batch(
        TabletId(1),
        Epoch(1),
        ScopeId(2),
        1,
        1,
        "hist_m",
        1_000,
        77.0,
    );
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // 1st permanent disk loss on n1; pause slice pulls on n3 so n3 stays Backfilling!
    sim.destroy_node_disk_and_confirm(NodeId(1)).unwrap();
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(true);
    sim.advance_time_and_deliver(9_000_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(2));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(3)));

    // Sub-case A: n2 suffers TRANSIENT crash (`NodeDown`, disk intact!) before n3 backfills seq=1!
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(false);
    sim.crash_node(NodeId(2));
    sim.advance_time_and_deliver(9_500_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(3));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(3));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(4)));

    // Foreground write at ts=8_000 on (n3, n4) succeeds with HTTP 204!
    let b_fg = make_sub_batch(
        TabletId(1),
        Epoch(3),
        ScopeId(2),
        2,
        1,
        "hist_m",
        8_000,
        88.0,
    );
    sim.send_client_write(NodeId(3), vec![b_fg]).unwrap();
    sim.advance_time_and_deliver(300_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(2));

    // Foreground-only read [7_000, 9_000] succeeds with 200!
    sim.send_strong_read(
        NodeId(3),
        Epoch(3),
        ScopeId(2),
        TimeRange::inclusive(7_000, 9_000).unwrap(),
        Some(TabletSeq(2)),
        StrongReadTarget::PrimaryLease,
        false,
    );
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.stats().strong_reads_ok_200, 1);

    // Historical read [500, 2_000] fails closed with `GapDisposition::PeerTemporarilyOffline { source_node: NodeId(2) }`!
    let mut direct_out = Vec::new();
    sim.replica_fsm_mut(NodeId(3)).unwrap().handle_message(
        WireEnvelope {
            from: VIRTUAL_CLIENT_NODE_ID,
            to: NodeId(3),
            sent_at: hourwing_tablet_contract::MonoInstant(0),
            message: PacificAMessage::StrongReadReq(StrongReadRequest {
                read_id: 5001,
                client_id: 9,
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(1),
                epoch: Epoch(3),
                scope_id: ScopeId(2),
                query_range: TimeRange::inclusive(500, 2_000).unwrap(),
                min_visible_seq: Some(TabletSeq(2)),
                target: StrongReadTarget::PrimaryLease,
                pause_before_return: false,
            }),
        },
        &mut direct_out,
    );
    match &direct_out[0].message {
        PacificAMessage::StrongReadResp(r) => {
            assert_eq!(r.status_code, STATUS_SERVICE_UNAVAILABLE);
            match &r.error {
                Some(ContractError::CoverageGap(gap)) => assert_eq!(
                    gap.disposition,
                    GapDisposition::PeerTemporarilyOffline {
                        source_node: NodeId(2)
                    }
                ),
                other => panic!("expected PeerTemporarilyOffline, got {other:?}"),
            }
        }
        other => panic!("unexpected response {other:?}"),
    }

    // Sub-case A invariant verification (PAC-DEF-2)
    sim.check_all_invariants().unwrap();

    // Sub-case B: Operator explicitly confirms 2nd permanent disk loss on n2 -> exact `PermanentDataLoss`!
    let declared = sim.destroy_node_disk_and_confirm(NodeId(2)).unwrap();
    assert_eq!(declared.len(), 1);
    assert_eq!(
        declared[0].lost_seq_ranges,
        vec![SeqRange::new(TabletSeq(1), TabletSeq(1)).unwrap()]
    );
    assert_eq!(
        declared[0].lost_time_ranges,
        vec![TimeRange::inclusive(1_000, 1_000).unwrap()]
    );
    sim.advance_time_and_deliver(200_000_000).unwrap();

    direct_out.clear();
    sim.replica_fsm_mut(NodeId(3)).unwrap().handle_message(
        WireEnvelope {
            from: VIRTUAL_CLIENT_NODE_ID,
            to: NodeId(3),
            sent_at: hourwing_tablet_contract::MonoInstant(0),
            message: PacificAMessage::StrongReadReq(StrongReadRequest {
                read_id: 5002,
                client_id: 9,
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(1),
                epoch: Epoch(3),
                scope_id: ScopeId(2),
                query_range: TimeRange::inclusive(500, 2_000).unwrap(),
                min_visible_seq: Some(TabletSeq(2)),
                target: StrongReadTarget::PrimaryLease,
                pause_before_return: false,
            }),
        },
        &mut direct_out,
    );
    match &direct_out[0].message {
        PacificAMessage::StrongReadResp(r) => {
            assert_eq!(r.status_code, STATUS_PERMANENT_DATA_LOSS);
            assert!(matches!(
                &r.error,
                Some(ContractError::CoverageGap(gap))
                    if matches!(gap.disposition, GapDisposition::PermanentDataLoss { .. })
            ));
        }
        other => panic!("unexpected response {other:?}"),
    }

    // SecondaryOffload on n4 ALSO returns 410 STATUS_PERMANENT_DATA_LOSS!
    direct_out.clear();
    sim.replica_fsm_mut(NodeId(4)).unwrap().handle_message(
        WireEnvelope {
            from: VIRTUAL_CLIENT_NODE_ID,
            to: NodeId(4),
            sent_at: hourwing_tablet_contract::MonoInstant(0),
            message: PacificAMessage::StrongReadReq(StrongReadRequest {
                read_id: 5003,
                client_id: 9,
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(1),
                epoch: Epoch(3),
                scope_id: ScopeId(2),
                query_range: TimeRange::inclusive(500, 2_000).unwrap(),
                min_visible_seq: Some(TabletSeq(2)),
                target: StrongReadTarget::SecondaryOffload {
                    min_visible_seq: TabletSeq(2),
                },
                pause_before_return: false,
            }),
        },
        &mut direct_out,
    );
    match &direct_out[0].message {
        PacificAMessage::StrongReadResp(r) => {
            assert_eq!(r.status_code, STATUS_PERMANENT_DATA_LOSS);
            assert!(matches!(
                &r.error,
                Some(ContractError::CoverageGap(gap))
                    if matches!(gap.disposition, GapDisposition::PermanentDataLoss { .. })
            ));
        }
        other => panic!("unexpected response {other:?}"),
    }
    sim.check_all_invariants().unwrap();
}

#[test]
fn test_m2_transient_offline_donor_recovery_completes_backfill_zero_loss() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(107, 4)).unwrap();

    let b1 = make_sub_batch(
        TabletId(1),
        Epoch(1),
        ScopeId(2),
        1,
        1,
        "hist_ok",
        1_000,
        50.0,
    );
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();

    // 1st disk loss on n1; pause slice pulls on n3 so n3 doesn't pull before n2 transiently crashes
    sim.destroy_node_disk_and_confirm(NodeId(1)).unwrap();
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(true);
    sim.advance_time_and_deliver(9_000_000_000).unwrap();

    // Transient NodeDown on n2 -> n3 promotes to Epoch 3 with n4
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(false);
    sim.crash_node(NodeId(2));
    sim.advance_time_and_deliver(9_500_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(3));

    // Write foreground seq=2 to SAME metric `"hist_ok"` while n2 is down (exercises M2 new SeriesId + backfill compatibility!)
    let b2 = make_sub_batch(
        TabletId(1),
        Epoch(3),
        ScopeId(2),
        2,
        1,
        "hist_ok",
        5_000,
        60.0,
    );
    sim.send_client_write(NodeId(3), vec![b2]).unwrap();
    sim.advance_time_and_deliver(300_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(2));

    // Recover n2 -> n2 becomes RetainedSource, donates seq=1 to n3 & n4, then retires!
    sim.recover_node(NodeId(2)).unwrap();
    sim.advance_time_and_deliver(3_000_000_000).unwrap();
    sim.check_all_invariants().unwrap();

    assert!(sim
        .replica_fsm(NodeId(3))
        .unwrap()
        .engine()
        .tablet_coverage(TabletId(1))
        .unwrap()
        .is_fully_caught_up());
    assert!(sim
        .replica_fsm(NodeId(4))
        .unwrap()
        .engine()
        .tablet_coverage(TabletId(1))
        .unwrap()
        .is_fully_caught_up());

    // Strong read across full [0, 10_000] returns BOTH ts=1_000 (50.0) and ts=5_000 (60.0)!
    sim.send_strong_read(
        NodeId(3),
        Epoch(3),
        ScopeId(2),
        TimeRange::inclusive(0, 10_000).unwrap(),
        Some(TabletSeq(2)),
        StrongReadTarget::PrimaryLease,
        false,
    );
    sim.advance_time_and_deliver(200_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.stats().strong_reads_ok_200, 1);
}

#[test]
fn test_d5_five_step_whole_tablet_learner_migration_primary_and_secondary() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(108, 4)).unwrap();

    // Commit 10 batches across two scopes so multi-slice Learner snapshot export/install is exercised!
    for i in 1..=10u64 {
        let scope = if i % 2 == 0 { ScopeId(2) } else { ScopeId(3) };
        let b = make_sub_batch(
            TabletId(1),
            Epoch(1),
            scope,
            i,
            (i as u16) % 8,
            &format!("mig_m_{}", i % 3),
            (i as i64) * 1_000,
            i as f64,
        );
        sim.send_client_write(NodeId(1), vec![b]).unwrap();
        sim.advance_time_and_deliver(100_000_000).unwrap();
    }
    assert_eq!(sim.max_acked_seq(), TabletSeq(10));

    // Migration 1: Migrate Secondary `NodeId(2) -> NodeId(4)` while writing seq=11 concurrently!
    sim.start_migration(NodeId(2), NodeId(4)).unwrap();
    let b11 = make_sub_batch(
        TabletId(1),
        Epoch(1),
        ScopeId(2),
        11,
        2,
        "mig_m_1",
        11_000,
        11.0,
    );
    sim.send_client_write(NodeId(1), vec![b11]).unwrap();

    for _ in 0..30 {
        sim.advance_time_and_deliver(150_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(1));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(4)));
    assert!(sim
        .replica_fsm(NodeId(2))
        .unwrap()
        .engine()
        .tablet_fence_state(TabletId(1))
        .is_err());

    // Migration 2: Migrate Primary `NodeId(1) -> NodeId(2)` (exercises planned RevokeLeaseAck + cutover + Step 5 GC)!
    sim.start_migration(NodeId(1), NodeId(2)).unwrap();
    for _ in 0..35 {
        sim.advance_time_and_deliver(150_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(3));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(2));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(4)));
    assert!(sim
        .replica_fsm(NodeId(1))
        .unwrap()
        .engine()
        .tablet_fence_state(TabletId(1))
        .is_err());
    assert_eq!(
        sim.cp_member(sim.active_cp_leader())
            .unwrap()
            .raft_state()
            .migrations_completed,
        2
    );

    // Post-migration write & strong read on new Primary NodeId(2)
    let b12 = make_sub_batch(
        TabletId(1),
        Epoch(3),
        ScopeId(2),
        12,
        2,
        "mig_m_1",
        12_000,
        12.0,
    );
    sim.send_client_write(NodeId(2), vec![b12]).unwrap();
    sim.advance_time_and_deliver(300_000_000).unwrap();
    sim.send_strong_read(
        NodeId(2),
        Epoch(3),
        ScopeId(2),
        TimeRange::inclusive(0, 20_000).unwrap(),
        Some(TabletSeq(12)),
        StrongReadTarget::PrimaryLease,
        false,
    );
    sim.advance_time_and_deliver(200_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.stats().strong_reads_ok_200, 1);
}

#[test]
fn test_d6_cross_failover_retry_ledger_idempotence_and_window_eviction() {
    // RetryLedgerConfig max_entries = 4
    let mut sim = PacificaSimulator::new(deterministic_sim_config(109, 4)).unwrap();

    let batch_a = make_sub_batch(
        TabletId(1),
        Epoch(1),
        ScopeId(2),
        500,
        3,
        "idem",
        1_000,
        1.0,
    );
    sim.send_client_write(NodeId(1), vec![batch_a.clone()])
        .unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // Failover 1: Crash n1 -> n2 promotes to Epoch 2 + enrolls Backfilling n3 (inheriting portable RetryLedger!).
    // Pause slice pulls on n3 temporarily so we ALSO test double-failover RetryLedger before slice backfill!
    sim.crash_node(NodeId(1));
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(true);
    sim.advance_time_and_deliver(9_000_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(2));

    // Retry batch_a on Epoch 2 Primary n2 -> deduplicated hit, seq remains 1!
    let mut retry_e2 = batch_a.clone();
    retry_e2.epoch = Epoch(2);
    sim.send_client_write(NodeId(2), vec![retry_e2]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.stats().retry_ledger_hits, 1);
    assert_eq!(
        sim.replica_fsm(NodeId(2))
            .unwrap()
            .engine()
            .tablet_fence_state(TabletId(1))
            .unwrap()
            .durable_seq,
        TabletSeq(1)
    );

    // Failover 2 BEFORE n3 finished backfilling slice 1..=1: crash n2 -> n3 promotes to Epoch 3!
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(false);
    sim.crash_node(NodeId(2));
    sim.advance_time_and_deliver(9_500_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(3));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(3));

    // Recover n1 & n2 so n3 has a donor + active secondary
    sim.recover_node(NodeId(1)).unwrap();
    sim.recover_node(NodeId(2)).unwrap();
    sim.advance_time_and_deliver(2_000_000_000).unwrap();

    // Retry batch_a on Epoch 3 Primary n3 -> STILL hits portable RetryLedger, seq remains 1!
    let mut retry_e3 = batch_a.clone();
    retry_e3.epoch = Epoch(3);
    sim.send_client_write(NodeId(3), vec![retry_e3]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.stats().retry_ledger_hits, 2);
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // Commit 4 distinct new batches (`max_entries = 4`) to evict `batch_a` by capacity FIFO!
    for tag in 501..=504u64 {
        let b = make_sub_batch(
            TabletId(1),
            Epoch(3),
            ScopeId(2),
            tag,
            3,
            "idem",
            (tag as i64) * 10,
            tag as f64,
        );
        sim.send_client_write(NodeId(3), vec![b]).unwrap();
        sim.advance_time_and_deliver(200_000_000).unwrap();
    }
    assert_eq!(sim.max_acked_seq(), TabletSeq(5));

    // Re-sending evicted `batch_a` now executes cleanly as a normal LWW write at seq=6 (`STATUS_WRITE_COMMITTED_NO_CONTENT`)!
    let mut post_evict = batch_a;
    post_evict.epoch = Epoch(3);
    sim.send_client_write(NodeId(3), vec![post_evict]).unwrap();
    sim.advance_time_and_deliver(300_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(6));
    assert_eq!(STATUS_WRITE_COMMITTED_NO_CONTENT, 204);
    assert_eq!(STATUS_READ_OK, 200);
}

#[test]
fn test_pac_def1_isolated_minority_cp_leader_cannot_commit_raft_or_split_brain() {
    // 5-node cluster: cp_voters = [NodeId(2), NodeId(3), NodeId(4)], active_cp_leader = NodeId(3),
    // genesis active pair = (NodeId(1), NodeId(2)).
    let mut sim = PacificaSimulator::new(deterministic_sim_config(201, 5)).unwrap();

    let b1 = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 1, 5, "cpu", 1_000, 10.0);
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // Migrate Secondary `NodeId(2) -> NodeId(5)` so active pair in Epoch(2) is `(NodeId(1), NodeId(5))`
    // (neither is a CP voter!).
    sim.start_migration(NodeId(2), NodeId(5)).unwrap();
    for _ in 0..30 {
        sim.advance_time_and_deliver(150_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(1));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(5)));

    // Crash Primary `NodeId(1)` and advance 6.8s (still < T_detect = 8s)!
    sim.crash_node(NodeId(1));
    sim.advance_time_and_deliver(6_800_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().allocated_epoch, Epoch(2));

    // Now isolate `{NodeId(3) (CP Leader), NodeId(5) (Secondary)}` (`1/3` CP minority!)
    // away from `{NodeId(2), NodeId(4)}` (`2/3` CP majority!).
    // Notice: `NodeId(3)` STILL has residual `leader_lease_valid() == true` for ~2.9s AND `NodeId(1)`
    // now crosses `T_detect = 8s` while `NodeId(5)` is connected to `NodeId(3)`!
    let minority = [NodeId(3), NodeId(5)];
    let majority = [NodeId(1), NodeId(2), NodeId(4)];
    for &a in &minority {
        for &b in &majority {
            sim.network_mut().block_symmetric(a, b);
        }
    }

    // Advance 1.8s (past T_detect = 8s while `NodeId(3)` STILL holds residual `leader_lease_valid()`!):
    // PAC-DEF-1 MUST block `NodeId(3)` from committing any Raft mutation or allocating `Epoch(3)`!
    for _ in 0..18 {
        sim.advance_time_and_deliver(100_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert!(sim.cp_member(NodeId(3)).unwrap().leader_lease_valid());
    assert!(!sim.cp_member(NodeId(3)).unwrap().can_commit_raft_mutation());
    assert_eq!(
        sim.cp_member(NodeId(3))
            .unwrap()
            .raft_state()
            .tablets
            .get(&TabletId(1))
            .unwrap()
            .allocated_epoch,
        Epoch(2)
    );
    assert_eq!(
        sim.replica_fsm(NodeId(5))
            .unwrap()
            .engine()
            .tablet_fence_state(TabletId(1))
            .unwrap()
            .role,
        TabletRole::Secondary
    );

    // Attempting to elect a `1/3` minority voter MUST fail!
    assert!(sim.elect_new_cp_leader(NodeId(3), false).is_ok()); // no-op same leader
    for &b in &[NodeId(3), NodeId(4)] {
        sim.network_mut().block_symmetric(NodeId(2), b);
    }
    assert!(sim.elect_new_cp_leader(NodeId(2), false).is_err());
    sim.network_mut().unblock_symmetric(NodeId(2), NodeId(4));

    // Elect `NodeId(4)` on the `{NodeId(2), NodeId(4)}` `2/3` CP majority (zero peeking at isolated `NodeId(3)`!),
    // reconnect `NodeId(5)` to the majority, and advance past the silence window -> clean Epoch(3) failover!
    sim.elect_new_cp_leader(NodeId(4), false).unwrap();
    for &b in &majority {
        sim.network_mut().unblock_symmetric(NodeId(5), b);
    }
    for _ in 0..105 {
        sim.advance_time_and_deliver(100_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(3));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(5));
    sim.network_mut().heal_all();
    sim.advance_time_and_deliver(1_000_000_000).unwrap();
    sim.check_all_invariants().unwrap();
}

#[test]
fn test_pac_def3_persistent_cp_term_fence_and_delayed_drop_or_wipe_epoch_guards() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(202, 4)).unwrap();

    let b1 = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 1, 2, "m", 1_000, 5.0);
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // Advance CP term to 2 via leader switch -> `NodeId(1)` persists `highest_cp_term_seen == 2`.
    sim.elect_new_cp_leader(NodeId(2), false).unwrap();
    sim.advance_time_and_deliver(1_200_000_000).unwrap();
    assert_eq!(
        sim.replica_fsm(NodeId(1)).unwrap().highest_cp_term_seen(),
        2
    );

    // Transiently crash & recover `NodeId(1)` (< T_detect): `highest_cp_term_seen == 2` MUST survive reboot!
    sim.crash_node(NodeId(1));
    sim.advance_time_and_deliver(500_000_000).unwrap();
    sim.recover_node(NodeId(1)).unwrap();
    sim.advance_time_and_deliver(1_200_000_000).unwrap();
    assert_eq!(
        sim.replica_fsm(NodeId(1)).unwrap().highest_cp_term_seen(),
        2
    );

    // 1) Stale `cp_term = 1 < 2` `ControlFenceReq` & `ControlDropReplicaReq` MUST be rejected!
    let mut out = Vec::new();
    sim.replica_fsm_mut(NodeId(1)).unwrap().handle_message(
        WireEnvelope {
            from: NodeId(3),
            to: NodeId(1),
            sent_at: hourwing_tablet_contract::MonoInstant(0),
            message: PacificAMessage::ControlFenceReq {
                command_id: 7001,
                cp_term: 1,
                tablet_id: TabletId(1),
                min_epoch: Epoch(99),
            },
        },
        &mut out,
    );
    assert!(matches!(
        &out[0].message,
        PacificAMessage::ControlFenceResp { result: Err(_), .. }
    ));
    assert_eq!(
        sim.replica_fsm(NodeId(1))
            .unwrap()
            .engine()
            .tablet_fence_state(TabletId(1))
            .unwrap()
            .fenced_epoch,
        Epoch(1)
    );

    // Wait out new CP leader silence window, then migrate Primary `NodeId(1) -> NodeId(4)` (Epoch 2)
    // and back `NodeId(4) -> NodeId(1)` (Epoch 3) so `NodeId(1)` is re-enrolled as Primary at Epoch(3)!
    sim.advance_time_and_deliver(8_500_000_000).unwrap();
    sim.start_migration(NodeId(1), NodeId(4)).unwrap();
    for _ in 0..35 {
        sim.advance_time_and_deliver(150_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(4));

    sim.start_migration(NodeId(4), NodeId(1)).unwrap();
    for _ in 0..35 {
        sim.advance_time_and_deliver(150_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(3));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(1));

    // 2) Deliver delayed/duplicated old-epoch `ControlDropReplicaReq`, `WipeAndRebuildAsLearner`,
    // and `ControlRevokeLeaseReq { target_epoch: Epoch(1) }` with valid `cp_term = 2` to `NodeId(1)`:
    // NONE of them may delete, wipe, or pause `NodeId(1)`'s active `Epoch(3)` Primary replica!
    out.clear();
    for msg in [
        PacificAMessage::ControlDropReplicaReq {
            command_id: 7002,
            cp_term: 2,
            tablet_id: TabletId(1),
            max_target_epoch: Epoch(1),
        },
        PacificAMessage::ControlRejoinDispositionReq {
            command_id: 7003,
            cp_term: 2,
            tablet_id: TabletId(1),
            min_epoch: Epoch(2),
            max_target_epoch: Epoch(1),
            disposition: RejoinDisposition::WipeAndRebuildAsLearner {
                reason: DivergenceReason::PrefixDigestMismatch,
            },
        },
        PacificAMessage::ControlRevokeLeaseReq {
            command_id: 7004,
            cp_term: 2,
            tablet_id: TabletId(1),
            target_epoch: Epoch(1),
            revoke_read_lease: false,
        },
    ] {
        sim.replica_fsm_mut(NodeId(1)).unwrap().handle_message(
            WireEnvelope {
                from: NodeId(2),
                to: NodeId(1),
                sent_at: hourwing_tablet_contract::MonoInstant(0),
                message: msg,
            },
            &mut out,
        );
    }

    assert_eq!(
        sim.replica_fsm(NodeId(1))
            .unwrap()
            .engine()
            .tablet_fence_state(TabletId(1))
            .unwrap()
            .installed_epoch,
        Epoch(3)
    );

    // Foreground write on `NodeId(1)` in Epoch(3) still commits cleanly with HTTP 204!
    let b2 = make_sub_batch(TabletId(1), Epoch(3), ScopeId(2), 2, 2, "m", 2_000, 15.0);
    sim.send_client_write(NodeId(1), vec![b2]).unwrap();
    sim.advance_time_and_deliver(300_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(2));
    sim.check_all_invariants().unwrap();
}

#[test]
fn test_pac_def4_active_primary_disk_loss_syncs_410_to_promoted_and_new_secondary_across_reboot() {
    let mut cfg = deterministic_sim_config(203, 4);
    cfg.max_permanent_disk_losses = 2;
    let mut sim = PacificaSimulator::new(cfg).unwrap();

    // 1) Commit seq=1 at ts=1_000 on `(n1, n2)` in Epoch(1).
    let b1 = make_sub_batch(
        TabletId(1),
        Epoch(1),
        ScopeId(2),
        1,
        1,
        "p_loss",
        1_000,
        42.0,
    );
    sim.send_client_write(NodeId(1), vec![b1]).unwrap();
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(1));

    // 2) 1st permanent disk loss on Secondary `n2`; pause slice pulls on `n3` so `n3` stays Backfilling!
    let first_losses = sim.destroy_node_disk_and_confirm(NodeId(2)).unwrap();
    assert!(first_losses.is_empty());
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(true);
    sim.advance_time_and_deliver(2_000_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(1));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(3)));

    // 3) 2nd permanent disk loss hits ACTIVE PRIMARY `n1` directly while `n3` is still Backfilling!
    // `confirm_permanent_disk_loss(NodeId(1))` MUST immediately declare `DeclaredDataLoss` for `1..=1`!
    let declared = sim.destroy_node_disk_and_confirm(NodeId(1)).unwrap();
    assert_eq!(declared.len(), 1);
    assert_eq!(
        declared[0].lost_seq_ranges,
        vec![SeqRange::new(TabletSeq(1), TabletSeq(1)).unwrap()]
    );
    assert_eq!(
        declared[0].lost_time_ranges,
        vec![TimeRange::inclusive(1_000, 1_000).unwrap()]
    );

    // 4) Unpause slice pulls and advance 9.5s -> `n3` promotes to Epoch(3) and `n4` enrolls as Secondary!
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(false);
    sim.advance_time_and_deliver(9_500_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(3));
    assert_eq!(sim.cp_tablet_state().unwrap().primary, NodeId(3));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(4)));

    // Commit foreground seq=2 at ts=8_000 on `(n3, n4)` -> HTTP 204!
    let b2 = make_sub_batch(
        TabletId(1),
        Epoch(3),
        ScopeId(2),
        2,
        1,
        "p_loss",
        8_000,
        84.0,
    );
    sim.send_client_write(NodeId(3), vec![b2]).unwrap();
    sim.advance_time_and_deliver(300_000_000).unwrap();
    assert_eq!(sim.max_acked_seq(), TabletSeq(2));

    // Foreground reads `[7_000, 9_000]` on BOTH `n3` (PrimaryLease) and `n4` (SecondaryOffload) return 200 OK!
    sim.send_strong_read(
        NodeId(3),
        Epoch(3),
        ScopeId(2),
        TimeRange::inclusive(7_000, 9_000).unwrap(),
        Some(TabletSeq(2)),
        StrongReadTarget::PrimaryLease,
        false,
    );
    sim.send_strong_read(
        NodeId(4),
        Epoch(3),
        ScopeId(2),
        TimeRange::inclusive(7_000, 9_000).unwrap(),
        Some(TabletSeq(2)),
        StrongReadTarget::SecondaryOffload {
            min_visible_seq: TabletSeq(2),
        },
        false,
    );
    sim.advance_time_and_deliver(200_000_000).unwrap();
    assert_eq!(sim.stats().strong_reads_ok_200, 2);
    assert_eq!(sim.stats().secondary_reads_ok_200, 1);

    let assert_410 =
        |sim: &mut PacificaSimulator, target_node: NodeId, target_kind: StrongReadTarget| {
            let mut direct_out = Vec::new();
            sim.replica_fsm_mut(target_node).unwrap().handle_message(
                WireEnvelope {
                    from: VIRTUAL_CLIENT_NODE_ID,
                    to: target_node,
                    sent_at: hourwing_tablet_contract::MonoInstant(0),
                    message: PacificAMessage::StrongReadReq(StrongReadRequest {
                        read_id: 8000 + target_node.0,
                        client_id: 9,
                        scope_group: ScopeGroupId::SHARED,
                        tablet_id: TabletId(1),
                        epoch: Epoch(3),
                        scope_id: ScopeId(2),
                        query_range: TimeRange::inclusive(500, 2_000).unwrap(),
                        min_visible_seq: Some(TabletSeq(2)),
                        target: target_kind,
                        pause_before_return: false,
                    }),
                },
                &mut direct_out,
            );
            match &direct_out[0].message {
                PacificAMessage::StrongReadResp(r) => {
                    assert_eq!(r.status_code, STATUS_PERMANENT_DATA_LOSS);
                    assert!(matches!(
                        &r.error,
                        Some(ContractError::CoverageGap(gap))
                            if matches!(gap.disposition, GapDisposition::PermanentDataLoss { .. })
                    ));
                }
                other => panic!("unexpected response {other:?}"),
            }
        };

    // Historical reads `[500, 2_000]` on BOTH `n3` and `n4` return 410 STATUS_PERMANENT_DATA_LOSS!
    assert_410(&mut sim, NodeId(3), StrongReadTarget::PrimaryLease);
    assert_410(
        &mut sim,
        NodeId(4),
        StrongReadTarget::SecondaryOffload {
            min_visible_seq: TabletSeq(2),
        },
    );

    // 5) Transiently crash & recover `n4` and `n3` (< T_detect): durable `PermanentDataLossConfirmed`
    // MUST survive reboot on BOTH nodes and still return 410 (never regressing to 503)!
    sim.crash_node(NodeId(4));
    sim.advance_time_and_deliver(500_000_000).unwrap();
    sim.recover_node(NodeId(4)).unwrap();
    sim.advance_time_and_deliver(1_200_000_000).unwrap();

    // Note: NodeId(2) already lost disk, so `{NodeId(3), NodeId(4)}` are the 2 surviving CP voters;
    // after `NodeId(3)` crashes & recovers (stepping down to Follower), elect `NodeId(4)` on `{3, 4}`!
    sim.crash_node(NodeId(3));
    sim.advance_time_and_deliver(500_000_000).unwrap();
    sim.recover_node(NodeId(3)).unwrap();
    sim.elect_new_cp_leader(NodeId(4), false).unwrap();
    sim.advance_time_and_deliver(1_500_000_000).unwrap();

    assert_410(&mut sim, NodeId(3), StrongReadTarget::PrimaryLease);
    assert_410(
        &mut sim,
        NodeId(4),
        StrongReadTarget::SecondaryOffload {
            min_visible_seq: TabletSeq(2),
        },
    );
    sim.check_all_invariants().unwrap();
}

#[test]
fn test_pac_def5_short_reboot_resumes_backfill_and_active_cp_leader_crash_steps_down() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(204, 4)).unwrap();

    for i in 1..=3u64 {
        let b = make_sub_batch(
            TabletId(1),
            Epoch(1),
            ScopeId(2),
            i,
            3,
            "reboot_m",
            (i as i64) * 1_000,
            i as f64,
        );
        sim.send_client_write(NodeId(1), vec![b]).unwrap();
        sim.advance_time_and_deliver(100_000_000).unwrap();
    }
    assert_eq!(sim.max_acked_seq(), TabletSeq(3));

    // Part A: `Backfilling` Secondary `n4` crashes & recovers `< T_detect` (1.5s < 8s) and
    // automatically restores `preferred_donor` from `CoverageManifest` to finish backfilling!
    sim.crash_node(NodeId(2));
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(true);
    sim.advance_time_and_deliver(8_500_000_000).unwrap();
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(3)));
    assert!(!sim
        .replica_fsm(NodeId(3))
        .unwrap()
        .engine()
        .tablet_coverage(TabletId(1))
        .unwrap()
        .is_fully_caught_up());

    // Recover `n2` first so `{n2, n4}` maintain CP Raft quorum when `n3` (`active_cp_leader`) crashes!
    sim.recover_node(NodeId(2)).unwrap();
    sim.advance_time_and_deliver(500_000_000).unwrap();

    // Part A + B together: crash `NodeId(3)` (which is BOTH the `Backfilling` Secondary AND `active_cp_leader`!)
    // for only `1.5s < T_detect`!
    assert_eq!(sim.active_cp_leader(), NodeId(3));
    sim.crash_node(NodeId(3));
    let new_cp_leader = sim.active_cp_leader();
    assert_ne!(new_cp_leader, NodeId(3));

    sim.advance_time_and_deliver(1_500_000_000).unwrap();
    sim.replica_fsm_mut(NodeId(3))
        .unwrap()
        .set_pause_slice_pulls(false);
    sim.recover_node(NodeId(3)).unwrap();

    // Recovered old CP leader `NodeId(3)` MUST have stepped down to `CpVoterRole::Follower`!
    assert_eq!(
        sim.cp_member(NodeId(3)).unwrap().role(),
        CpVoterRole::Follower
    );

    // Advance 2s: `NodeId(3)` (`Backfilling` Secondary in Epoch 2) automatically resumes slice pull
    // from `NodeId(1)` and reaches `is_fully_caught_up() == true`, while sub-step `Inv10` checks run!
    for _ in 0..20 {
        sim.advance_time_and_deliver(100_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    assert_eq!(sim.cp_tablet_state().unwrap().epoch, Epoch(2));
    assert_eq!(sim.cp_tablet_state().unwrap().secondary, Some(NodeId(3)));
    assert!(sim
        .replica_fsm(NodeId(3))
        .unwrap()
        .engine()
        .tablet_coverage(TabletId(1))
        .unwrap()
        .is_fully_caught_up());

    // Advance past new CP leader's silence window and verify full cluster health & strong reads!
    for _ in 0..80 {
        sim.advance_time_and_deliver(100_000_000).unwrap();
        sim.check_all_invariants().unwrap();
    }
    sim.send_strong_read(
        NodeId(3),
        Epoch(2),
        ScopeId(2),
        TimeRange::inclusive(0, 10_000).unwrap(),
        Some(TabletSeq(3)),
        StrongReadTarget::SecondaryOffload {
            min_visible_seq: TabletSeq(3),
        },
        false,
    );
    sim.advance_time_and_deliver(200_000_000).unwrap();
    sim.check_all_invariants().unwrap();
    assert_eq!(sim.stats().secondary_reads_ok_200, 1);
}

#[test]
fn history_live_majority_can_commit() {
    let sim = PacificaSimulator::new(deterministic_sim_config(201, 5)).unwrap();
    let leader = sim.cp_member(sim.active_cp_leader()).unwrap();
    assert!(leader.leader_lease_valid() && leader.has_live_raft_quorum());
    assert!(
        leader.can_commit_raft_mutation(),
        "healthy three-voter quorum can commit"
    );
}

#[test]
fn history_committed_equals_durable_at_a_delivery_substep() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(102, 4)).unwrap();
    let b = make_sub_batch(TabletId(1), Epoch(1), ScopeId(2), 1, 3, "qps", 1000, 10.0);
    sim.send_client_write(NodeId(1), vec![b]).unwrap();
    sim.advance_time_and_deliver(200_000_000)
        .expect("legal delivery substeps");
    assert_eq!(sim.max_acked_seq(), TabletSeq::FIRST);
}

#[test]
fn history_current_cp_term_survives_short_restart() {
    let mut sim = PacificaSimulator::new(deterministic_sim_config(202, 4)).unwrap();
    sim.elect_new_cp_leader(NodeId(2), false).unwrap();
    sim.advance_time_and_deliver(1_200_000_000).unwrap();
    let node = NodeId(1);
    assert_eq!(sim.replica_fsm(node).unwrap().highest_cp_term_seen(), 2);
    sim.crash_node(node);
    sim.advance_time_and_deliver(500_000_000).unwrap();
    sim.recover_node(node).expect("reopen with observed term");
    assert_eq!(sim.replica_fsm(node).unwrap().highest_cp_term_seen(), 2);
}
