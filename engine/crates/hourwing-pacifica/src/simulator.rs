// SPDX-License-Identifier: Apache-2.0
//! Single-process deterministic random-seed scheduler, virtual network (loss, delay, reorder,
//! duplication, asymmetric partitions), per-node `±10,000 ppm` crystal-drift virtual clocks,
//! black-box client truth ledger, and step-by-step online verifier for all 10 Core Invariants
//! (`Inv1`–`Inv10`, Deliverable 3 / M1-G4).

use crate::control_plane::{
    ControlPlaneMemberFsm, CpReplicatedState, CpVoterRole, DeclaredDataLoss, TabletControlState,
};
use crate::protocol::{
    ClientSampleSeries, ClientTabletSubBatch, PacificAMessage, RouterWriteRequest,
    RouterWriteResponse, StrongReadRequest, StrongReadResponse, StrongReadTarget, STATUS_READ_OK,
    STATUS_WRITE_COMMITTED_NO_CONTENT,
};
use crate::replica_fsm::{ReplicaNodeConfig, ReplicaNodeFsm};
use hourwing_tablet_contract::{
    CanonicalLabel, Clock, CommittedReadView, ContractError, CoverageManifest, Epoch,
    LeaseTimingConfig, LineageHistory, MonoInstant, NodeId, OriginSeq, ReadWatermark, Result,
    RetryLedgerConfig, RetryLedgerKey, SampleValue, ScopeGroupId, ScopeId, SeriesId, SimStepEngine,
    SlotId, SlotRange, SubBatchId, TabletFenceState, TabletId, TabletRegistration, TabletRole,
    TabletSeq, TabletStorageEngine, TimeRange, WireEnvelope, RETRY_LEDGER_ENTRY_BYTES,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Virtual `NodeId` representing external stateless routers / clients in the simulator.
pub const VIRTUAL_CLIENT_NODE_ID: NodeId = NodeId(999);

/// Enumeration of the 10 mandatory Section 12 architectural invariants (`Inv1`–`Inv10`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CoreInvariant {
    /// 12.1: At most one primary per `(tablet_id, epoch)`; stale epochs rejected by storage fence.
    Inv1SinglePrimaryPerEpoch,
    /// 12.2: Dual-disk durability at HTTP 204 ACK & zero acknowledged data loss under single fault.
    Inv2DualDiskDurabilityZeroLoss,
    /// 12.3: Committed prefix completeness & roll-forward monotonicity across promotions.
    Inv3PrefixCompletenessAndRollForward,
    /// 12.4: Global `SeriesId` functional uniqueness & zero orphan samples across replicas/epochs.
    Inv4GlobalSeriesIdUniqueness,
    /// 12.5: Fail-closed read completeness, Read-Your-Writes, and cross-replica LWW equivalence.
    Inv5ReadCompletenessFailClosed,
    /// 12.6: Cross-failover idempotency within the bounded `RetryLedger` TTL/capacity window.
    Inv6CrossFailoverIdempotence,
    /// 12.7: Whole-tablet D5 migration dual-coverage source GC barrier & `ScopeId` part isolation.
    Inv7MigrationSafetyAndScopeIsolation,
    /// 12.8: Visibility strictly `<= committed_seq` & empty public ReadView on non-serving roles.
    Inv8CommittedOnlyVisibility,
    /// 12.9: Strong-read monotonicity & never observing later-revoked data.
    Inv9ReadMonotonicity,
    /// 12.10: Monotonic read lease mutual exclusion across all nodes, clocks, and epochs.
    Inv10LeaseMutualExclusion,
}

/// Reproducible failure report emitted immediately if any invariant `Inv1`–`Inv10` is violated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimulationFailure {
    pub seed: u64,
    pub step: usize,
    pub invariant: CoreInvariant,
    pub details: String,
    pub recent_events: Vec<String>,
}

impl fmt::Display for SimulationFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SimulationFailure(seed={}, step={}, invariant={:?}): {}\nRecent events:\n  {}",
            self.seed,
            self.step,
            self.invariant,
            self.details,
            self.recent_events.join("\n  ")
        )
    }
}

impl std::error::Error for SimulationFailure {}

/// Per-node deterministic monotonic clock with independent boot offset and `±10,000 ppm` crystal drift.
#[derive(Debug)]
pub struct DriftedNodeClock {
    nanos: AtomicU64,
    drift_ppm: i64,
    remainder_num: AtomicU64,
}

impl DriftedNodeClock {
    pub fn new(boot_offset_ns: u64, drift_ppm: i64) -> Result<Self> {
        if drift_ppm.unsigned_abs() > 10_000 {
            return Err(ContractError::InvalidArgument(
                "node crystal drift_ppm must be within [-10_000, +10_000]",
            ));
        }
        Ok(Self {
            nanos: AtomicU64::new(boot_offset_ns),
            drift_ppm,
            remainder_num: AtomicU64::new(0),
        })
    }

    #[inline]
    pub const fn drift_ppm(&self) -> i64 {
        self.drift_ppm
    }

    /// Advances this node's monotonic oscillator corresponding to `delta_real_ns` of true physical time.
    pub fn advance_real_ns(&self, delta_real_ns: u64) -> MonoInstant {
        if delta_real_ns == 0 {
            return self.now();
        }
        let rate_num = (1_000_000i64 + self.drift_ppm) as u128;
        let prev_rem = self.remainder_num.load(Ordering::SeqCst) as u128;
        let scaled = (delta_real_ns as u128) * rate_num + prev_rem;
        let local_delta = (scaled / 1_000_000u128) as u64;
        let new_rem = (scaled % 1_000_000u128) as u64;
        self.remainder_num.store(new_rem, Ordering::SeqCst);
        let prev = self.nanos.fetch_add(local_delta, Ordering::SeqCst);
        MonoInstant(prev.saturating_add(local_delta))
    }
}

impl Clock for DriftedNodeClock {
    #[inline]
    fn now(&self) -> MonoInstant {
        MonoInstant(self.nanos.load(Ordering::SeqCst))
    }
}

#[derive(Clone, Debug)]
struct InFlightPacket {
    deliver_at_real_ns: u64,
    order_seq: u64,
    envelope: WireEnvelope<PacificAMessage>,
}

impl PartialEq for InFlightPacket {
    fn eq(&self, other: &Self) -> bool {
        self.deliver_at_real_ns == other.deliver_at_real_ns && self.order_seq == other.order_seq
    }
}

impl Eq for InFlightPacket {}

impl PartialOrd for InFlightPacket {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for InFlightPacket {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        // Reverse ordering so `BinaryHeap::pop` extracts the earliest `(deliver_at_real_ns, order_seq)`.
        other
            .deliver_at_real_ns
            .cmp(&self.deliver_at_real_ns)
            .then_with(|| other.order_seq.cmp(&self.order_seq))
    }
}

/// Deterministic virtual network supporting loss, variable latency (reordering), duplication,
/// and arbitrary directed/asymmetric network partitions.
pub struct VirtualNetwork {
    drop_per_mille: u16,
    dup_per_mille: u16,
    min_delay_ns: u64,
    max_delay_ns: u64,
    blocked_links: BTreeSet<(NodeId, NodeId)>,
    queue: BinaryHeap<InFlightPacket>,
    next_order_seq: u64,
    pub total_sent: u64,
    pub total_dropped: u64,
    pub total_duplicated: u64,
    pub total_delivered: u64,
}

impl VirtualNetwork {
    pub fn new(
        drop_per_mille: u16,
        dup_per_mille: u16,
        min_delay_ns: u64,
        max_delay_ns: u64,
    ) -> Self {
        Self {
            drop_per_mille,
            dup_per_mille,
            min_delay_ns,
            max_delay_ns: max_delay_ns.max(min_delay_ns),
            blocked_links: BTreeSet::new(),
            queue: BinaryHeap::new(),
            next_order_seq: 1,
            total_sent: 0,
            total_dropped: 0,
            total_duplicated: 0,
            total_delivered: 0,
        }
    }

    pub fn block_directed(&mut self, from: NodeId, to: NodeId) {
        self.blocked_links.insert((from, to));
    }

    pub fn block_symmetric(&mut self, a: NodeId, b: NodeId) {
        self.block_directed(a, b);
        self.block_directed(b, a);
    }

    pub fn unblock_directed(&mut self, from: NodeId, to: NodeId) {
        self.blocked_links.remove(&(from, to));
    }

    pub fn unblock_symmetric(&mut self, a: NodeId, b: NodeId) {
        self.unblock_directed(a, b);
        self.unblock_directed(b, a);
    }

    pub fn heal_all(&mut self) {
        self.blocked_links.clear();
    }

    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked_links.contains(&(from, to))
    }

    pub fn set_loss_and_dup(&mut self, drop_per_mille: u16, dup_per_mille: u16) {
        self.drop_per_mille = drop_per_mille;
        self.dup_per_mille = dup_per_mille;
    }

    #[inline]
    pub fn peek_next_deliver_ns(&self) -> Option<u64> {
        self.queue.peek().map(|p| p.deliver_at_real_ns)
    }

    pub fn enqueue(
        &mut self,
        now_real_ns: u64,
        envelopes: Vec<WireEnvelope<PacificAMessage>>,
        rng: &mut StdRng,
    ) {
        for env in envelopes {
            self.total_sent = self.total_sent.saturating_add(1);
            if env.from != env.to && self.is_blocked(env.from, env.to) {
                self.total_dropped = self.total_dropped.saturating_add(1);
                continue;
            }
            // Local loopback never drops; cross-node traffic obeys `drop_per_mille`.
            if env.from != env.to
                && self.drop_per_mille > 0
                && rng.gen_range(0..1000u16) < self.drop_per_mille
            {
                self.total_dropped = self.total_dropped.saturating_add(1);
                continue;
            }

            // Enforce >= 1ms causal progression even on local loopback so 0-ns cycles cannot exist.
            let delay = if env.from == env.to {
                1_000_000
            } else if self.max_delay_ns > self.min_delay_ns {
                rng.gen_range(self.min_delay_ns..=self.max_delay_ns)
            } else {
                self.min_delay_ns
            };
            let seq = self.next_order_seq;
            self.next_order_seq = self.next_order_seq.saturating_add(1);
            self.queue.push(InFlightPacket {
                deliver_at_real_ns: now_real_ns.saturating_add(delay),
                order_seq: seq,
                envelope: env.clone(),
            });

            if env.from != env.to
                && self.dup_per_mille > 0
                && rng.gen_range(0..1000u16) < self.dup_per_mille
            {
                let extra_delay = delay.saturating_add(rng.gen_range(1_000_000..=30_000_000));
                let seq2 = self.next_order_seq;
                self.next_order_seq = self.next_order_seq.saturating_add(1);
                self.queue.push(InFlightPacket {
                    deliver_at_real_ns: now_real_ns.saturating_add(extra_delay),
                    order_seq: seq2,
                    envelope: env,
                });
                self.total_duplicated = self.total_duplicated.saturating_add(1);
            }
        }
    }

    pub fn pop_ready(&mut self, up_to_real_ns: u64) -> Vec<WireEnvelope<PacificAMessage>> {
        let mut ready = Vec::new();
        while self
            .queue
            .peek()
            .is_some_and(|p| p.deliver_at_real_ns <= up_to_real_ns)
        {
            let Some(pkt) = self.queue.pop() else {
                break;
            };
            if pkt.envelope.from != pkt.envelope.to
                && self.is_blocked(pkt.envelope.from, pkt.envelope.to)
            {
                self.total_dropped = self.total_dropped.saturating_add(1);
            } else {
                self.total_delivered = self.total_delivered.saturating_add(1);
                ready.push(pkt.envelope);
            }
        }
        ready
    }
}

/// Configuration for a single-seed deterministic simulation run.
#[derive(Clone, Debug)]
pub struct SimulationConfig {
    pub seed: u64,
    pub node_count: usize,
    pub steps: usize,
    pub step_delta_ns: u64,
    pub drop_per_mille: u16,
    pub dup_per_mille: u16,
    pub min_delay_ns: u64,
    pub max_delay_ns: u64,
    pub max_crashes: usize,
    pub max_permanent_disk_losses: usize,
    pub max_partitions: usize,
    pub max_cp_elections: usize,
    pub max_migrations: usize,
    pub lease_timing: LeaseTimingConfig,
    pub retry_ledger: RetryLedgerConfig,
}

impl Default for SimulationConfig {
    fn default() -> Self {
        Self {
            seed: 0,
            node_count: 4,
            steps: 100,
            step_delta_ns: 350_000_000, // 350ms per step -> 35.0s simulated timeline per seed
            drop_per_mille: 35,
            dup_per_mille: 25,
            min_delay_ns: 2_000_000,
            max_delay_ns: 80_000_000,
            max_crashes: 3,
            max_permanent_disk_losses: 1,
            max_partitions: 3,
            max_cp_elections: 2,
            max_migrations: 2,
            lease_timing: LeaseTimingConfig::default(),
            retry_ledger: RetryLedgerConfig {
                ttl_ms: 600_000,
                max_entries: 8, // Small bounded capacity exercises FIFO eviction + Inv6!
                max_bytes: 8 * RETRY_LEDGER_ENTRY_BYTES,
            },
        }
    }
}

/// Cumulative coverage telemetry returned after running one or many deterministic seeds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SimulationStats {
    pub seeds_run: usize,
    pub total_steps: u64,
    pub client_writes_sent: u64,
    pub client_writes_acked_204: u64,
    pub retry_writes_sent: u64,
    pub retry_ledger_hits: u64,
    pub strong_reads_sent: u64,
    pub strong_reads_ok_200: u64,
    pub secondary_reads_ok_200: u64,
    pub paused_reads_expired_caught: u64,
    pub fail_closed_gap_reads: u64,
    pub crashes_injected: u64,
    pub recoveries_injected: u64,
    pub permanent_disk_losses_injected: u64,
    pub asymmetric_partitions_injected: u64,
    pub cp_leader_switches: u64,
    pub primary_failovers_completed: u64,
    pub secondary_replacements_completed: u64,
    pub migrations_initiated: u64,
    pub migrations_completed: u64,
    pub reorder_buffer_events: u64,
    pub stale_epoch_rejections: u64,
    pub l0_checkpoints: u64,
    pub l1_compactions: u64,
}

impl SimulationStats {
    pub fn accumulate(&mut self, other: &Self) {
        self.seeds_run += other.seeds_run;
        self.total_steps += other.total_steps;
        self.client_writes_sent += other.client_writes_sent;
        self.client_writes_acked_204 += other.client_writes_acked_204;
        self.retry_writes_sent += other.retry_writes_sent;
        self.retry_ledger_hits += other.retry_ledger_hits;
        self.strong_reads_sent += other.strong_reads_sent;
        self.strong_reads_ok_200 += other.strong_reads_ok_200;
        self.secondary_reads_ok_200 += other.secondary_reads_ok_200;
        self.paused_reads_expired_caught += other.paused_reads_expired_caught;
        self.fail_closed_gap_reads += other.fail_closed_gap_reads;
        self.crashes_injected += other.crashes_injected;
        self.recoveries_injected += other.recoveries_injected;
        self.permanent_disk_losses_injected += other.permanent_disk_losses_injected;
        self.asymmetric_partitions_injected += other.asymmetric_partitions_injected;
        self.cp_leader_switches += other.cp_leader_switches;
        self.primary_failovers_completed += other.primary_failovers_completed;
        self.secondary_replacements_completed += other.secondary_replacements_completed;
        self.migrations_initiated += other.migrations_initiated;
        self.migrations_completed += other.migrations_completed;
        self.reorder_buffer_events += other.reorder_buffer_events;
        self.stale_epoch_rejections += other.stale_epoch_rejections;
        self.l0_checkpoints += other.l0_checkpoints;
        self.l1_compactions += other.l1_compactions;
    }
}

#[derive(Clone, Debug)]
struct PreparedTruthBatch {
    origin_epoch: Epoch,
    scope_id: ScopeId,
    sub_batch_id: SubBatchId,
    series: Vec<ClientSampleSeries>,
    committed_at_real_ms: Option<u64>,
}

#[derive(Clone, Debug)]
struct AckedClientBatch {
    origin_epoch: Epoch,
    emitter: NodeId,
    ack_epoch: Epoch,
    ack_step: usize,
    client_req_template: ClientTabletSubBatch,
}

#[derive(Clone, Debug)]
struct SentReadMeta {
    req: StrongReadRequest,
    min_expected_seq_at_start: TabletSeq,
    sequential_floor_seq: TabletSeq,
    is_paused_read: bool,
}

struct SimNode {
    id: NodeId,
    clock: Arc<DriftedNodeClock>,
    replica: ReplicaNodeFsm<DriftedNodeClock>,
    cp_voter: Option<ControlPlaneMemberFsm<DriftedNodeClock>>,
    is_up: bool,
    disk_destroyed: bool,
    crashed_at_step: Option<usize>,
}

/// Deterministic cluster simulator and black-box invariant verifier for M1-G4.
pub struct PacificaSimulator {
    config: SimulationConfig,
    rng: StdRng,
    tablet_id: TabletId,
    scope_group: ScopeGroupId,
    slot_range: SlotRange,
    now_real_ns: u64,
    current_step: usize,
    nodes: BTreeMap<NodeId, SimNode>,
    cp_voters: Vec<NodeId>,
    active_cp_leader: NodeId,
    network: VirtualNetwork,
    stats: SimulationStats,

    // Fault budgets used
    crashes_used: usize,
    disk_losses_used: usize,
    partitions_used: usize,
    cp_elections_used: usize,
    migrations_used: usize,
    partition_heal_at_step: Option<usize>,

    // Pure external black-box audit state (NEVER read by ReplicaNodeFsm or ControlPlaneMemberFsm!)
    next_client_req_id: u64,
    next_read_id: u64,
    next_batch_ordinal: u64,
    primary_by_epoch: BTreeMap<Epoch, NodeId>,
    prepared_truth: BTreeMap<(Epoch, TabletSeq), PreparedTruthBatch>,
    submitted_templates: BTreeMap<(ScopeId, SubBatchId), ClientTabletSubBatch>,
    auth_committed_log: BTreeMap<TabletSeq, PreparedTruthBatch>,
    last_seen_commit_by_key: BTreeMap<RetryLedgerKey, (TabletSeq, u64)>,
    inv6_verified_up_to_seq: TabletSeq,
    acked_by_seq: BTreeMap<TabletSeq, AckedClientBatch>,
    retry_candidates: Vec<ClientTabletSubBatch>,
    global_series_registry: BTreeMap<SeriesId, (ScopeId, Vec<CanonicalLabel>)>,
    sent_reads: BTreeMap<u64, SentReadMeta>,
    highest_sequential_strong_read_seq: TabletSeq,
    max_observed_strong_read_seq: TabletSeq,
    declared_lost_seqs: BTreeSet<TabletSeq>,
    declared_lost_time_ranges: Vec<TimeRange>,
    pre_loss_snapshots: BTreeMap<NodeId, (TabletFenceState, CoverageManifest)>,
    recent_events: VecDeque<String>,
}

impl PacificaSimulator {
    pub fn new(config: SimulationConfig) -> Result<Self> {
        if !(3..=5).contains(&config.node_count) {
            return Err(ContractError::InvalidArgument(
                "PacificaSimulator supports 3..=5 nodes",
            ));
        }
        config.lease_timing.validate()?;
        config.retry_ledger.validate()?;

        let mut rng = StdRng::seed_from_u64(config.seed);
        let tablet_id = TabletId(1);
        let scope_group = ScopeGroupId::SHARED;
        let slot_range = SlotRange::new(0, 127)?;

        let all_node_ids: Vec<NodeId> = (1..=config.node_count as u64).map(NodeId).collect();
        let cp_voters = if config.node_count >= 4 {
            vec![NodeId(2), NodeId(3), NodeId(4)]
        } else {
            vec![NodeId(1), NodeId(2), NodeId(3)]
        };
        let initial_cp_leader = NodeId(3);
        let initial_primary = NodeId(1);
        let initial_secondary = NodeId(2);

        let mut init_cp_state = CpReplicatedState {
            cp_term: 1,
            commit_index: 1,
            tablets: BTreeMap::new(),
            disk_lost_confirmed: BTreeSet::new(),
            failovers_completed: 0,
            secondary_replacements_completed: 0,
            migrations_completed: 0,
        };
        init_cp_state.tablets.insert(
            tablet_id,
            TabletControlState::new_genesis(
                scope_group,
                tablet_id,
                slot_range,
                Epoch(1),
                initial_primary,
                Some(initial_secondary),
            ),
        );

        let mut nodes = BTreeMap::new();
        for (idx, &nid) in all_node_ids.iter().enumerate() {
            // Distinct boot offsets (10s..500s) and crystal drifts in [-10_000, +10_000] ppm!
            let boot_offset_ns =
                ((idx as u64 + 1) * 50_000_000_000) + rng.gen_range(0..20_000_000_000u64);
            let drift_ppm: i64 = match idx {
                0 => -10_000, // Extremal slow oscillator (-1%)
                1 => 10_000,  // Extremal fast oscillator (+1%)
                _ => rng.gen_range(-10_000..=10_000i64),
            };
            let clock = Arc::new(DriftedNodeClock::new(boot_offset_ns, drift_ppm)?);
            let rep_cfg = ReplicaNodeConfig {
                lease_timing: config.lease_timing,
                retry_ledger: config.retry_ledger,
                reorder_buffer_capacity: 64,
                slice_pull_batch_seqs: 4,
                replicate_retry_interval_ns: 200_000_000,
                backfill_pull_interval_ns: 150_000_000,
                cp_voters: cp_voters.clone(),
            };
            let mut replica = ReplicaNodeFsm::new(nid, Arc::clone(&clock), rep_cfg)?;
            if nid == initial_primary {
                replica.bootstrap_genesis_tablet(
                    TabletRegistration::standard(
                        scope_group,
                        tablet_id,
                        slot_range,
                        Epoch(1),
                        TabletRole::Primary,
                        CoverageManifest::new_full(scope_group, tablet_id, slot_range, Epoch(1)),
                    ),
                    Some(initial_secondary),
                )?;
            } else if nid == initial_secondary {
                replica.bootstrap_genesis_tablet(
                    TabletRegistration::standard(
                        scope_group,
                        tablet_id,
                        slot_range,
                        Epoch(1),
                        TabletRole::Secondary,
                        CoverageManifest::new_full(scope_group, tablet_id, slot_range, Epoch(1)),
                    ),
                    Some(initial_primary),
                )?;
            }

            let cp_voter = if cp_voters.contains(&nid) {
                let role = if nid == initial_cp_leader {
                    CpVoterRole::Leader
                } else {
                    CpVoterRole::Follower
                };
                let mut cp = ControlPlaneMemberFsm::new(
                    nid,
                    Arc::clone(&clock),
                    cp_voters.clone(),
                    all_node_ids.clone(),
                    config.lease_timing,
                    role,
                    init_cp_state.clone(),
                )?;
                if nid == initial_cp_leader {
                    cp.grant_genesis_silence_bypass()?;
                }
                Some(cp)
            } else {
                None
            };

            nodes.insert(
                nid,
                SimNode {
                    id: nid,
                    clock,
                    replica,
                    cp_voter,
                    is_up: true,
                    disk_destroyed: false,
                    crashed_at_step: None,
                },
            );
        }

        let network = VirtualNetwork::new(
            config.drop_per_mille,
            config.dup_per_mille,
            config.min_delay_ns,
            config.max_delay_ns,
        );

        let mut primary_by_epoch = BTreeMap::new();
        primary_by_epoch.insert(Epoch(1), initial_primary);

        let mut sim = Self {
            config,
            rng,
            tablet_id,
            scope_group,
            slot_range,
            now_real_ns: 0,
            current_step: 0,
            nodes,
            cp_voters,
            active_cp_leader: initial_cp_leader,
            network,
            stats: SimulationStats {
                seeds_run: 1,
                ..SimulationStats::default()
            },
            crashes_used: 0,
            disk_losses_used: 0,
            partitions_used: 0,
            cp_elections_used: 0,
            migrations_used: 0,
            partition_heal_at_step: None,
            next_client_req_id: 1,
            next_read_id: 1,
            next_batch_ordinal: 1,
            primary_by_epoch,
            prepared_truth: BTreeMap::new(),
            submitted_templates: BTreeMap::new(),
            auth_committed_log: BTreeMap::new(),
            last_seen_commit_by_key: BTreeMap::new(),
            inv6_verified_up_to_seq: TabletSeq::ZERO,
            acked_by_seq: BTreeMap::new(),
            retry_candidates: Vec::new(),
            global_series_registry: BTreeMap::new(),
            sent_reads: BTreeMap::new(),
            highest_sequential_strong_read_seq: TabletSeq::ZERO,
            max_observed_strong_read_seq: TabletSeq::ZERO,
            declared_lost_seqs: BTreeSet::new(),
            declared_lost_time_ranges: Vec::new(),
            pre_loss_snapshots: BTreeMap::new(),
            recent_events: VecDeque::new(),
        };

        // Kick initial heartbeats so Genesis Primary acquires its initial monotonic read lease.
        sim.trigger_all_ticks()
            .map_err(|_| ContractError::InvalidArgument("genesis simulation tick failed"))?;
        sim.advance_time_and_deliver(50_000_000)
            .map_err(|_| ContractError::InvalidArgument("genesis simulation tick failed"))?;
        Ok(sim)
    }

    fn log_event(&mut self, msg: String) {
        if self.recent_events.len() >= 24 {
            self.recent_events.pop_front();
        }
        self.recent_events.push_back(format!(
            "[step={} t={}ms] {}",
            self.current_step,
            self.now_real_ns / 1_000_000,
            msg
        ));
    }

    fn fail(&self, invariant: CoreInvariant, details: impl Into<String>) -> SimulationFailure {
        SimulationFailure {
            seed: self.config.seed,
            step: self.current_step,
            invariant,
            details: details.into(),
            recent_events: self.recent_events.iter().cloned().collect(),
        }
    }

    #[inline]
    pub const fn tablet_id(&self) -> TabletId {
        self.tablet_id
    }

    #[inline]
    pub const fn slot_range(&self) -> SlotRange {
        self.slot_range
    }

    #[inline]
    pub const fn active_cp_leader(&self) -> NodeId {
        self.active_cp_leader
    }

    #[inline]
    pub const fn network_mut(&mut self) -> &mut VirtualNetwork {
        &mut self.network
    }

    #[inline]
    pub const fn stats(&self) -> &SimulationStats {
        &self.stats
    }

    pub fn cp_tablet_state(&self) -> Option<&TabletControlState> {
        self.nodes
            .get(&self.active_cp_leader)
            .and_then(|n| n.cp_voter.as_ref())
            .and_then(|cp| cp.raft_state().tablets.get(&self.tablet_id))
    }

    pub fn replica_fsm(&self, node_id: NodeId) -> Option<&ReplicaNodeFsm<DriftedNodeClock>> {
        self.nodes.get(&node_id).map(|n| &n.replica)
    }

    pub fn replica_fsm_mut(
        &mut self,
        node_id: NodeId,
    ) -> Option<&mut ReplicaNodeFsm<DriftedNodeClock>> {
        self.nodes.get_mut(&node_id).map(|n| &mut n.replica)
    }

    pub fn cp_member(&self, node_id: NodeId) -> Option<&ControlPlaneMemberFsm<DriftedNodeClock>> {
        self.nodes.get(&node_id).and_then(|n| n.cp_voter.as_ref())
    }

    pub fn max_acked_seq(&self) -> TabletSeq {
        self.acked_by_seq
            .keys()
            .next_back()
            .copied()
            .unwrap_or(TabletSeq::ZERO)
    }

    /// Runs the full configured seed schedule and returns cumulative [`SimulationStats`].
    pub fn run(&mut self) -> std::result::Result<SimulationStats, SimulationFailure> {
        for step in 1..=self.config.steps {
            self.current_step = step;
            self.stats.total_steps = self.stats.total_steps.saturating_add(1);

            self.step_scheduled_actions(step)?;
            self.advance_time_and_deliver(self.config.step_delta_ns)?;
            self.check_all_invariants()?;
        }

        // Collect final node-level stats
        let mut reorder_events = 0u64;
        let mut stale_rejects = 0u64;
        for node in self.nodes.values() {
            if let Some(rb) = node.replica.reorder_buffer(self.tablet_id) {
                reorder_events += rb.total_buffered_events();
            }
            stale_rejects += node.replica.stale_epoch_rejections();
        }
        self.stats.reorder_buffer_events = reorder_events;
        self.stats.stale_epoch_rejections = stale_rejects;
        let counts = self.cp_member(self.active_cp_leader).map(|cp| {
            let rs = cp.raft_state();
            (
                rs.failovers_completed,
                rs.secondary_replacements_completed,
                rs.migrations_completed,
            )
        });
        if let Some((f_cnt, s_cnt, m_cnt)) = counts {
            self.stats.primary_failovers_completed = f_cnt;
            self.stats.secondary_replacements_completed = s_cnt;
            self.stats.migrations_completed = m_cnt;
        }
        Ok(self.stats.clone())
    }

    fn step_scheduled_actions(
        &mut self,
        step: usize,
    ) -> std::result::Result<(), SimulationFailure> {
        // 1. Heal expired partitions & auto-recover transiently crashed nodes so cluster stays live
        if self.partition_heal_at_step == Some(step) {
            self.network.heal_all();
            self.partition_heal_at_step = None;
            self.refresh_cp_raft_quorum_flags();
            self.sync_cp_followers();
            self.log_event("healed all network partitions".to_string());
        }

        let crashed_ids: Vec<NodeId> = self
            .nodes
            .values()
            .filter(|n| {
                !n.is_up && !n.disk_destroyed && n.crashed_at_step.is_some_and(|s| step >= s + 12)
            })
            .map(|n| n.id)
            .collect();
        for nid in crashed_ids {
            let _ = self.recover_node(nid);
        }

        // Resume any paused strong reads from earlier steps (exercises H1 pre-return lease check!)
        self.resume_all_paused_reads()?;

        // Leave final 25% of steps as convergence/repair window without new destructive faults
        let allow_faults = step + (self.config.steps / 4) < self.config.steps;

        if allow_faults {
            let roll = self.rng.gen_range(0..100u32);
            if roll < 5 && self.crashes_used < self.config.max_crashes {
                let up_intact = self.up_intact_nodes();
                // Keep CP quorum >= 2 of 3 voters alive when injecting random crashes (including active_cp_leader!)
                if up_intact.len() >= 3 {
                    let pick = up_intact[self.rng.gen_range(0..up_intact.len())];
                    if self.can_crash_preserving_cp_quorum(pick) {
                        self.crash_node(pick);
                        self.crashes_used += 1;
                    }
                }
            } else if roll == 5 && self.disk_losses_used < self.config.max_permanent_disk_losses {
                // Inject single permanent disk loss on a storage node while preserving CP quorum
                let up_intact = self.up_intact_nodes();
                if up_intact.len() >= 3 {
                    let pick = up_intact[self.rng.gen_range(0..up_intact.len())];
                    if self.can_crash_preserving_cp_quorum(pick) {
                        self.destroy_node_disk_and_confirm(pick)?;
                    }
                }
            } else if (6..10).contains(&roll)
                && self.partitions_used < self.config.max_partitions
                && self.partition_heal_at_step.is_none()
            {
                self.inject_random_asymmetric_partition(step);
                self.partitions_used += 1;
            } else if roll == 10 && self.cp_elections_used < self.config.max_cp_elections {
                let quorum_size = (self.cp_voters.len() / 2) + 1;
                let cands: Vec<NodeId> = self
                    .cp_voters
                    .iter()
                    .copied()
                    .filter(|&v| {
                        v != self.active_cp_leader
                            && self.voter_connected_quorum_members(v).len() >= quorum_size
                    })
                    .collect();
                if !cands.is_empty() && self.up_cp_voter_count() >= quorum_size {
                    let new_leader = cands[self.rng.gen_range(0..cands.len())];
                    let isolate_old = self.rng.gen_bool(0.5);
                    if self.elect_new_cp_leader(new_leader, isolate_old).is_ok() {
                        if isolate_old {
                            self.partition_heal_at_step = Some(step + 10);
                        }
                        self.cp_elections_used += 1;
                    }
                }
            } else if (11..14).contains(&roll)
                && self.migrations_used < self.config.max_migrations
                && self.try_start_random_migration()
            {
                self.migrations_used += 1;
            }
        }

        // 2. Client write workload (fresh writes + cross-failover retries)
        let write_roll = self.rng.gen_range(0..100u32);
        if write_roll < 55 {
            self.issue_random_client_write()?;
        } else if write_roll < 75 && !self.retry_candidates.is_empty() {
            let idx = self.rng.gen_range(0..self.retry_candidates.len());
            let mut sub = self.retry_candidates[idx].clone();
            if let Some(t) = self.cp_tablet_state() {
                sub.epoch = t.epoch;
                let target = t.primary;
                self.send_client_write(target, vec![sub])?;
                self.stats.retry_writes_sent += 1;
            }
        }

        // 3. Strong reads (PrimaryLease, paused two-phase PrimaryLease, and SecondaryOffload)
        if self.rng.gen_bool(0.55) {
            self.issue_random_strong_read()?;
        }

        // 4. Independent per-node checkpoint L0 & compact L0->L1 (D8, H4)
        if self.rng.gen_bool(0.20) {
            let up = self.up_intact_nodes();
            if !up.is_empty() {
                let pick = up[self.rng.gen_range(0..up.len())];
                self.step_node_compaction(pick);
            }
        }

        Ok(())
    }

    fn up_intact_nodes(&self) -> Vec<NodeId> {
        self.nodes
            .values()
            .filter(|n| n.is_up && !n.disk_destroyed)
            .map(|n| n.id)
            .collect()
    }

    fn up_cp_voter_count(&self) -> usize {
        self.cp_voters
            .iter()
            .filter(|&&v| {
                self.nodes
                    .get(&v)
                    .is_some_and(|n| n.is_up && !n.disk_destroyed)
            })
            .count()
    }

    /// Returns all CP voters (including `candidate` itself) that are currently alive (`is_up`),
    /// disk-intact (`!disk_destroyed`), and bidirectionally connected to `candidate`.
    pub fn voter_connected_quorum_members(&self, candidate: NodeId) -> Vec<NodeId> {
        if !self.cp_voters.contains(&candidate) {
            return Vec::new();
        }
        let Some(cand_node) = self.nodes.get(&candidate) else {
            return Vec::new();
        };
        if !cand_node.is_up || cand_node.disk_destroyed {
            return Vec::new();
        }
        self.cp_voters
            .iter()
            .copied()
            .filter(|&v| {
                let alive = self
                    .nodes
                    .get(&v)
                    .is_some_and(|n| n.is_up && !n.disk_destroyed);
                alive
                    && (v == candidate
                        || (!self.network.is_blocked(candidate, v)
                            && !self.network.is_blocked(v, candidate)))
            })
            .collect()
    }

    fn refresh_cp_raft_quorum_flags(&mut self) {
        let quorum_size = (self.cp_voters.len() / 2) + 1;
        let flags: Vec<(NodeId, bool)> = self
            .cp_voters
            .iter()
            .map(|&v| {
                let has_quorum = self.voter_connected_quorum_members(v).len() >= quorum_size;
                (v, has_quorum)
            })
            .collect();
        for (v, has_quorum) in flags {
            if let Some(node) = self.nodes.get_mut(&v) {
                let alive = node.is_up && !node.disk_destroyed;
                if let Some(cp) = node.cp_voter.as_mut() {
                    cp.set_live_raft_quorum(
                        alive && cp.role() == CpVoterRole::Leader && has_quorum,
                    );
                }
            }
        }
    }

    fn can_crash_preserving_cp_quorum(&self, candidate: NodeId) -> bool {
        if !self.cp_voters.contains(&candidate) {
            return true;
        }
        let quorum_size = (self.cp_voters.len() / 2) + 1;
        // PAC-DEF-5: Allow crashing/losing ANY CP voter (including `active_cp_leader`!) as long as
        // at least one surviving CP voter maintains a live bidirectionally-connected Raft majority!
        self.cp_voters.iter().any(|&v| {
            v != candidate
                && self
                    .voter_connected_quorum_members(v)
                    .into_iter()
                    .filter(|&m| m != candidate)
                    .count()
                    >= quorum_size
        })
    }

    fn elect_surviving_cp_leader_if_needed(&mut self) {
        let quorum_size = (self.cp_voters.len() / 2) + 1;
        let cur_ok = self
            .voter_connected_quorum_members(self.active_cp_leader)
            .len()
            >= quorum_size
            && self
                .nodes
                .get(&self.active_cp_leader)
                .and_then(|n| n.cp_voter.as_ref())
                .is_some_and(|cp| cp.role() == CpVoterRole::Leader);
        if cur_ok {
            return;
        }
        let next_cand = self.cp_voters.iter().copied().find(|&v| {
            v != self.active_cp_leader
                && self.voter_connected_quorum_members(v).len() >= quorum_size
        });
        if let Some(new_leader) = next_cand {
            let _ = self.elect_new_cp_leader(new_leader, false);
        }
    }

    /// Injects a transient crash on `node_id` (`NodeDown`, preserving persistent disk state).
    /// If `node_id` was `active_cp_leader` and a surviving connected CP majority exists, elects a
    /// surviving CP voter via Raft quorum intersection with full silence window (`PAC-DEF-5`).
    pub fn crash_node(&mut self, node_id: NodeId) {
        let mut crashed = false;
        if let Some(node) = self.nodes.get_mut(&node_id) {
            if node.is_up {
                node.is_up = false;
                node.crashed_at_step = Some(self.current_step);
                self.stats.crashes_injected += 1;
                crashed = true;
            }
        }
        if crashed {
            self.log_event(format!("NodeCrash({node_id:?})"));
            self.refresh_cp_raft_quorum_flags();
            if node_id == self.active_cp_leader {
                self.elect_surviving_cp_leader_if_needed();
            }
        }
    }

    /// Recovers a transiently crashed node from its intact persistent storage.
    pub fn recover_node(&mut self, node_id: NodeId) -> std::result::Result<(), SimulationFailure> {
        let tid = self.tablet_id;
        let sg = self.scope_group;
        let mut outbox = Vec::new();
        let mut recover_err = None;
        if let Some(node) = self.nodes.get_mut(&node_id) {
            if !node.is_up && !node.disk_destroyed {
                match node.replica.crash_and_recover(&[(tid, sg)]) {
                    Ok(()) => {
                        if let Some(cp) = node.cp_voter.as_mut() {
                            cp.on_node_crash_recover();
                        }
                        node.is_up = true;
                        node.crashed_at_step = None;
                        node.replica.emit_heartbeat(&mut outbox);
                        self.stats.recoveries_injected += 1;
                    }
                    Err(err) => {
                        recover_err = Some(err);
                    }
                }
            }
        }
        if let Some(err) = recover_err {
            return Err(self.fail(
                CoreInvariant::Inv3PrefixCompletenessAndRollForward,
                format!("recover_node({node_id:?}) failed: {err}"),
            ));
        }
        self.refresh_cp_raft_quorum_flags();
        self.sync_cp_followers();
        if !outbox.is_empty() {
            self.log_event(format!("NodeRecover({node_id:?})"));
            self.enqueue_and_audit(outbox)?;
        }
        Ok(())
    }

    /// Destroys persistent disk on `node_id` (`DiskLost`) and explicitly confirms permanent loss on CP (M2).
    pub fn destroy_node_disk_and_confirm(
        &mut self,
        node_id: NodeId,
    ) -> std::result::Result<Vec<DeclaredDataLoss>, SimulationFailure> {
        let mut newly_destroyed = false;
        let tid = self.tablet_id;
        if let Some(node) = self.nodes.get_mut(&node_id) {
            if !node.disk_destroyed {
                newly_destroyed = true;
                if let (Ok(fence), Ok(cov)) = (
                    node.replica.engine().tablet_fence_state(tid),
                    node.replica.engine().tablet_coverage(tid),
                ) {
                    self.pre_loss_snapshots
                        .insert(node_id, (fence.clone(), cov.clone()));
                }
            }
            let _ = node.replica.destroy_disk();
            node.is_up = false;
            node.disk_destroyed = true;
            node.crashed_at_step = None;
        }
        if newly_destroyed {
            self.disk_losses_used += 1;
            self.stats.permanent_disk_losses_injected += 1;
        }
        self.log_event(format!("PermanentDiskLose({node_id:?})"));
        self.refresh_cp_raft_quorum_flags();
        if node_id == self.active_cp_leader {
            self.elect_surviving_cp_leader_if_needed();
        }
        self.refresh_cp_raft_quorum_flags();

        let mut outbox = Vec::new();
        let losses = if let Some(leader_node) = self.nodes.get_mut(&self.active_cp_leader) {
            if leader_node.is_up && !leader_node.disk_destroyed {
                if let Some(cp) = leader_node.cp_voter.as_mut() {
                    cp.confirm_permanent_disk_loss(node_id, &mut outbox)
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        for loss in &losses {
            for r in &loss.lost_seq_ranges {
                for s in r.start.0..=r.end_inclusive.0 {
                    self.declared_lost_seqs.insert(TabletSeq(s));
                }
            }
            self.declared_lost_time_ranges
                .extend(loss.lost_time_ranges.iter().copied());
        }
        self.sync_cp_followers();
        self.enqueue_and_audit(outbox)?;
        Ok(losses)
    }

    /// Elects `new_leader` as the authoritative Control-Plane Raft Leader strictly from a live,
    /// bidirectionally-connected CP voter majority (`PAC-DEF-1`: zero cross-partition peeking!).
    /// When `isolate_old_leader_with_primary == true`, creates an asymmetric minority partition
    /// `{old_cp_leader, cur_primary}` vs the rest of the cluster (exercising H1 / `Mut1`).
    pub fn elect_new_cp_leader(
        &mut self,
        new_leader: NodeId,
        isolate_old_leader_with_primary: bool,
    ) -> Result<()> {
        if !self.cp_voters.contains(&new_leader) {
            return Err(ContractError::InvalidArgument(
                "new_leader is not a CP voter",
            ));
        }
        if self
            .nodes
            .get(&new_leader)
            .is_none_or(|n| !n.is_up || n.disk_destroyed)
        {
            return Err(ContractError::InvalidArgument("new_leader is down"));
        }
        let old_leader = self.active_cp_leader;
        if old_leader == new_leader {
            return Ok(());
        }

        let quorum_size = (self.cp_voters.len() / 2) + 1;

        // Pre-verify that `new_leader` will have a live connected CP majority before mutating state!
        let pre_quorum_excluding_old = self
            .voter_connected_quorum_members(new_leader)
            .into_iter()
            .filter(|&v| !isolate_old_leader_with_primary || v != old_leader)
            .count();
        if pre_quorum_excluding_old < quorum_size {
            return Err(ContractError::ControlPlaneLeaderLeaseExpired);
        }

        if isolate_old_leader_with_primary {
            let known_primary = self
                .nodes
                .get(&new_leader)
                .and_then(|n| n.cp_voter.as_ref())
                .and_then(|cp| cp.raft_state().tablets.get(&self.tablet_id))
                .map(|t| t.primary);
            let mut minority: BTreeSet<NodeId> = BTreeSet::new();
            minority.insert(old_leader);
            if let Some(p) = known_primary {
                let remaining_connected = self
                    .voter_connected_quorum_members(new_leader)
                    .into_iter()
                    .filter(|&v| v != old_leader && v != p)
                    .count();
                if p != new_leader && remaining_connected >= quorum_size {
                    minority.insert(p);
                }
            }
            for &a in self.nodes.keys() {
                for &b in self.nodes.keys() {
                    if a != b && minority.contains(&a) != minority.contains(&b) {
                        self.network.block_symmetric(a, b);
                    }
                }
            }
            self.stats.asymmetric_partitions_injected += 1;
        }

        let quorum_members = self.voter_connected_quorum_members(new_leader);
        if quorum_members.len() < quorum_size {
            return Err(ContractError::ControlPlaneLeaderLeaseExpired);
        }

        // PAC-DEF-1: Reconstruct highest `(cp_term, commit_index)` strictly from `quorum_members` ONLY!
        let mut best_state: Option<CpReplicatedState> = None;
        let mut max_term_in_quorum: u64 = 0;
        for &member in &quorum_members {
            if let Some(cp) = self.nodes.get(&member).and_then(|n| n.cp_voter.as_ref()) {
                max_term_in_quorum = max_term_in_quorum.max(cp.current_term());
                let rs = cp.raft_state();
                max_term_in_quorum = max_term_in_quorum.max(rs.cp_term);
                let replace = best_state.as_ref().is_none_or(|cur| {
                    (rs.cp_term, rs.commit_index) > (cur.cp_term, cur.commit_index)
                });
                if replace {
                    best_state = Some(rs.clone());
                }
            }
        }
        let Some(committed_state) = best_state else {
            return Err(ContractError::InvalidArgument(
                "no CP voter state in quorum",
            ));
        };
        let new_term = max_term_in_quorum.saturating_add(1);
        let quorum_peers: Vec<NodeId> = quorum_members
            .iter()
            .copied()
            .filter(|&v| v != new_leader)
            .collect();

        if let Some(old_node) = self.nodes.get_mut(&old_leader) {
            if old_node.is_up && !old_node.disk_destroyed {
                if let Some(cp) = old_node.cp_voter.as_mut() {
                    cp.depose_into_minority();
                }
            }
        }

        if let Some(new_node) = self.nodes.get_mut(&new_leader) {
            if let Some(cp) = new_node.cp_voter.as_mut() {
                cp.become_leader(new_term, committed_state, &quorum_peers)?;
            }
        }

        self.active_cp_leader = new_leader;
        self.refresh_cp_raft_quorum_flags();
        self.sync_cp_followers();
        self.stats.cp_leader_switches += 1;
        self.log_event(format!(
            "CpFailover({old_leader:?} -> {new_leader:?}, term={new_term}, isolated={isolate_old_leader_with_primary})"
        ));
        Ok(())
    }

    fn sync_cp_followers(&mut self) {
        self.refresh_cp_raft_quorum_flags();
        let quorum_size = (self.cp_voters.len() / 2) + 1;
        let connected = self.voter_connected_quorum_members(self.active_cp_leader);
        if connected.len() < quorum_size {
            return;
        }
        let Some(state) = self
            .nodes
            .get(&self.active_cp_leader)
            .filter(|n| n.is_up && !n.disk_destroyed)
            .and_then(|n| n.cp_voter.as_ref())
            .filter(|cp| cp.role() == CpVoterRole::Leader)
            .map(|cp| cp.raft_state().clone())
        else {
            return;
        };
        for nid in connected {
            if nid == self.active_cp_leader {
                continue;
            }
            if let Some(node) = self.nodes.get_mut(&nid) {
                if node.is_up && !node.disk_destroyed {
                    if let Some(cp) = node.cp_voter.as_mut() {
                        if cp.role() != CpVoterRole::Leader {
                            cp.sync_follower_state(state.clone());
                        }
                    }
                }
            }
        }
    }

    fn inject_random_asymmetric_partition(&mut self, step: usize) {
        let Some(cur_primary) = self.cp_tablet_state().map(|t| t.primary) else {
            return;
        };
        if cur_primary == self.active_cp_leader {
            return;
        }
        // Ensure isolating `cur_primary` leaves `active_cp_leader` with a live CP Raft majority!
        let quorum_size = (self.cp_voters.len() / 2) + 1;
        let remaining_cp_quorum = self
            .voter_connected_quorum_members(self.active_cp_leader)
            .into_iter()
            .filter(|&v| v != cur_primary)
            .count();
        if remaining_cp_quorum < quorum_size {
            return;
        }
        // Classic PacificA / H2 asymmetric partition:
        // Isolate `cur_primary` from the control plane & peers while keeping `cur_primary <-> VIRTUAL_CLIENT_NODE_ID` open!
        for &other in self.nodes.keys() {
            if other != cur_primary {
                self.network.block_symmetric(cur_primary, other);
            }
        }
        self.refresh_cp_raft_quorum_flags();
        self.partition_heal_at_step = Some(step + 26); // ~9.1s > T_detect (8s), forcing failover & divergent tail!
        self.stats.asymmetric_partitions_injected += 1;
        self.log_event(format!(
            "AsymmetricPartition(isolated old primary {cur_primary:?}, client link open)"
        ));
    }

    fn try_start_random_migration(&mut self) -> bool {
        let (p, s) = match self.cp_tablet_state() {
            Some(t)
                if !t.has_in_flight_transition()
                    && t.primary_caught_up
                    && t.secondary_caught_up =>
            {
                match t.secondary {
                    Some(sec) => (t.primary, sec),
                    None => return false,
                }
            }
            _ => return false,
        };
        let idle_targets: Vec<NodeId> = self
            .up_intact_nodes()
            .into_iter()
            .filter(|&n| {
                n != p
                    && n != s
                    && self.nodes.get(&n).is_some_and(|sn| {
                        sn.replica
                            .engine()
                            .tablet_fence_state(self.tablet_id)
                            .is_err()
                    })
            })
            .collect();
        let Some(&target) = idle_targets.first() else {
            return false;
        };
        let source = if self.rng.gen_bool(0.5) { p } else { s };
        if self.start_migration(source, target).is_ok() {
            self.stats.migrations_initiated += 1;
            true
        } else {
            false
        }
    }

    /// Explicitly starts a 5-step D5 whole-tablet Learner migration from `source` to `target`.
    pub fn start_migration(&mut self, source: NodeId, target: NodeId) -> Result<()> {
        self.refresh_cp_raft_quorum_flags();
        let mut outbox = Vec::new();
        let res = if let Some(leader_node) = self.nodes.get_mut(&self.active_cp_leader) {
            if leader_node.is_up && !leader_node.disk_destroyed {
                if let Some(cp) = leader_node.cp_voter.as_mut() {
                    cp.start_migration(self.tablet_id, source, target, &mut outbox)
                } else {
                    Err(ContractError::ControlPlaneLeaderLeaseExpired)
                }
            } else {
                Err(ContractError::ControlPlaneLeaderLeaseExpired)
            }
        } else {
            Err(ContractError::ControlPlaneLeaderLeaseExpired)
        };
        if res.is_ok() {
            self.sync_cp_followers();
            self.log_event(format!("StartMigration({source:?} -> {target:?})"));
            self.enqueue_and_audit(outbox)
                .map_err(|_| ContractError::InvalidArgument("migration audit failed"))?;
        }
        res
    }

    fn step_node_compaction(&mut self, node_id: NodeId) {
        let Some(node) = self.nodes.get_mut(&node_id) else {
            return;
        };
        if !node.is_up || node.disk_destroyed {
            return;
        }
        let eng = node.replica.engine_mut();
        let _ = eng.sim_step_seal_head(Some(self.tablet_id));
        if let Ok(l0s) = eng.sim_step_checkpoint_l0() {
            if !l0s.is_empty() {
                self.stats.l0_checkpoints += l0s.len() as u64;
                for meta in l0s {
                    if let Ok(l1s) = eng.sim_step_compact_l0_to_l1(meta.part_id) {
                        self.stats.l1_compactions += l1s.len() as u64;
                    }
                }
            }
        }
    }

    fn issue_random_client_write(&mut self) -> std::result::Result<(), SimulationFailure> {
        let scopes = [ScopeId(2), ScopeId(3)];
        let scope_id = scopes[self.rng.gen_range(0..scopes.len())];
        let metric_idx = self.rng.gen_range(0..4u32);
        let metric_name = format!("metric_{metric_idx}");
        let slot = SlotId((metric_idx as u16) * 7 + (scope_id.0 as u16));
        let ts = 1_000 + (self.rng.gen_range(0..6i64) * 1_000); // Overlapping timestamps exercise M3 LWW!
        let val = SampleValue::Float((self.next_batch_ordinal as f64) * 1.5);

        let ord = self.next_batch_ordinal;
        self.next_batch_ordinal += 1;
        let mut req_sha = [0u8; 32];
        req_sha[0..8].copy_from_slice(&ord.to_le_bytes());
        let sub_batch_id = SubBatchId::derive(&req_sha, self.scope_group, self.tablet_id);

        // Occasionally send to an isolated old primary (if partitioned) to generate divergent uncommitted tails (H2/DEF-1)!
        let (target_node, epoch) = self.pick_write_target_and_epoch();
        let labels = match CanonicalLabel::new("__name__", metric_name) {
            Ok(l) => vec![l],
            Err(_) => return Ok(()),
        };
        let series = vec![ClientSampleSeries {
            slot,
            canonical_labels: labels,
            samples: vec![(ts, val)],
        }];
        let sub = ClientTabletSubBatch::new_authenticated(
            self.tablet_id,
            epoch,
            scope_id,
            sub_batch_id,
            series,
        );
        self.send_client_write(target_node, vec![sub]).map(|_| ())
    }

    fn pick_write_target_and_epoch(&mut self) -> (NodeId, Epoch) {
        if self.partition_heal_at_step.is_some() && self.rng.gen_bool(0.35) {
            for node in self.nodes.values() {
                if node.is_up && !node.disk_destroyed {
                    if let Ok(f) = node.replica.engine().tablet_fence_state(self.tablet_id) {
                        if f.role == TabletRole::Primary {
                            return (node.id, f.installed_epoch);
                        }
                    }
                }
            }
        }
        if let Some(t) = self.cp_tablet_state() {
            (t.primary, t.epoch)
        } else {
            (NodeId(1), Epoch(1))
        }
    }

    /// Sends a `RouterWriteRequest` from `VIRTUAL_CLIENT_NODE_ID` to `target_node`.
    pub fn send_client_write(
        &mut self,
        target_node: NodeId,
        sub_batches: Vec<ClientTabletSubBatch>,
    ) -> std::result::Result<u64, SimulationFailure> {
        let req_id = self.next_client_req_id;
        self.next_client_req_id += 1;
        self.stats.client_writes_sent += 1;

        for sub in &sub_batches {
            self.submitted_templates
                .entry((sub.scope_id, sub.sub_batch_id))
                .or_insert_with(|| sub.clone());
        }

        let env = WireEnvelope {
            from: VIRTUAL_CLIENT_NODE_ID,
            to: target_node,
            sent_at: MonoInstant(self.now_real_ns),
            message: PacificAMessage::RouterWriteReq(RouterWriteRequest {
                request_id: req_id,
                client_id: 1,
                sub_batches,
            }),
        };
        self.network
            .enqueue(self.now_real_ns, vec![env], &mut self.rng);
        Ok(req_id)
    }

    fn issue_random_strong_read(&mut self) -> std::result::Result<(), SimulationFailure> {
        let Some(t) = self.cp_tablet_state().cloned() else {
            return Ok(());
        };
        let scopes = [ScopeId(2), ScopeId(3)];
        let scope_id = scopes[self.rng.gen_range(0..scopes.len())];
        let query_range = match TimeRange::inclusive(0, 20_000) {
            Ok(r) => r,
            Err(_) => return Ok(()),
        };
        let min_vis = self.max_acked_seq();

        let mode = self.rng.gen_range(0..10u32);
        let (target_node, target_kind, pause_before_return) = if mode < 6 {
            (t.primary, StrongReadTarget::PrimaryLease, false)
        } else if mode < 8 {
            // Two-phase paused strong read exercising pre-return lease double check (H1 / Mut5)!
            (t.primary, StrongReadTarget::PrimaryLease, true)
        } else if let Some(sec) = t.secondary {
            (
                sec,
                StrongReadTarget::SecondaryOffload {
                    min_visible_seq: min_vis,
                },
                false,
            )
        } else {
            (t.primary, StrongReadTarget::PrimaryLease, false)
        };

        let _ = self.send_strong_read(
            target_node,
            t.epoch,
            scope_id,
            query_range,
            Some(min_vis),
            target_kind,
            pause_before_return,
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn send_strong_read(
        &mut self,
        target_node: NodeId,
        epoch: Epoch,
        scope_id: ScopeId,
        query_range: TimeRange,
        min_visible_seq: Option<TabletSeq>,
        target: StrongReadTarget,
        pause_before_return: bool,
    ) -> u64 {
        let read_id = self.next_read_id;
        self.next_read_id += 1;
        self.stats.strong_reads_sent += 1;

        let req = StrongReadRequest {
            read_id,
            client_id: 1,
            scope_group: self.scope_group,
            tablet_id: self.tablet_id,
            epoch,
            scope_id,
            query_range,
            min_visible_seq,
            target,
            pause_before_return,
        };
        let acked_now = self.max_acked_seq();
        self.sent_reads.insert(
            read_id,
            SentReadMeta {
                req: req.clone(),
                min_expected_seq_at_start: min_visible_seq.unwrap_or(acked_now).max(acked_now),
                sequential_floor_seq: self.highest_sequential_strong_read_seq,
                is_paused_read: pause_before_return,
            },
        );

        let env = WireEnvelope {
            from: VIRTUAL_CLIENT_NODE_ID,
            to: target_node,
            sent_at: MonoInstant(self.now_real_ns),
            message: PacificAMessage::StrongReadReq(req),
        };
        self.network
            .enqueue(self.now_real_ns, vec![env], &mut self.rng);
        read_id
    }

    pub fn resume_all_paused_reads(&mut self) -> std::result::Result<(), SimulationFailure> {
        let node_ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        let mut outbox = Vec::new();
        for nid in node_ids {
            if let Some(node) = self.nodes.get_mut(&nid) {
                if node.is_up && !node.disk_destroyed && node.replica.paused_read_count() > 0 {
                    node.replica.resume_paused_reads(&mut outbox);
                }
            }
        }
        self.enqueue_and_audit(outbox)
    }

    fn trigger_all_ticks(&mut self) -> std::result::Result<(), SimulationFailure> {
        self.refresh_cp_raft_quorum_flags();
        let mut outbox = Vec::new();
        let node_ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for nid in node_ids {
            if let Some(node) = self.nodes.get_mut(&nid) {
                if !node.is_up || node.disk_destroyed {
                    continue;
                }
                node.replica.tick(&mut outbox);
                if let Some(cp) = node.cp_voter.as_mut() {
                    cp.tick(&mut outbox);
                }
            }
        }
        self.sync_cp_followers();
        self.enqueue_and_audit(outbox)
    }

    /// Event-driven physical time progression up to `delta_real_ns`: jumps directly to the
    /// earliest in-flight packet arrival or `50 ms` timer tick boundary, advancing drifted node
    /// oscillators, delivering ready messages in strict causal order, and asserting real-time
    /// safety invariants (`Inv1`, `Inv8`, `Inv10`) on EVERY sub-step (`PAC-DEF-2`).
    pub fn advance_time_and_deliver(
        &mut self,
        delta_real_ns: u64,
    ) -> std::result::Result<(), SimulationFailure> {
        let end_real_ns = self.now_real_ns.saturating_add(delta_real_ns);
        let tick_interval_ns = 50_000_000u64;

        while self.now_real_ns < end_real_ns {
            if self.network.queue.len() > 4_096 {
                let sample_msgs: Vec<String> = self
                    .network
                    .queue
                    .iter()
                    .take(6)
                    .map(|p| {
                        format!(
                            "{:?}->{:?}:{:?}",
                            p.envelope.from,
                            p.envelope.to,
                            std::mem::discriminant(&p.envelope.message)
                        )
                    })
                    .collect();
                return Err(self.fail(
                    CoreInvariant::Inv1SinglePrimaryPerEpoch,
                    format!(
                        "Network queue explosion (len={}) at t={}ms; sample={:?}",
                        self.network.queue.len(),
                        self.now_real_ns / 1_000_000,
                        sample_msgs
                    ),
                ));
            }
            let next_tick_ns = ((self.now_real_ns / tick_interval_ns) + 1)
                .saturating_mul(tick_interval_ns)
                .min(end_real_ns);
            let next_pkt_ns = self
                .network
                .peek_next_deliver_ns()
                .map_or(end_real_ns, |t| t.max(self.now_real_ns.saturating_add(1)));
            let target_ns = next_tick_ns.min(next_pkt_ns);
            let step_ns = target_ns.saturating_sub(self.now_real_ns);
            self.now_real_ns = target_ns;

            for node in self.nodes.values() {
                node.clock.advance_real_ns(step_ns);
            }

            let mutated_mask = self.drain_ready_network()?;
            if self.now_real_ns >= next_tick_ns {
                self.trigger_all_ticks()?;
            }
            self.check_substep_realtime_invariants(mutated_mask)?;
        }
        Ok(())
    }

    fn drain_ready_network(&mut self) -> std::result::Result<u8, SimulationFailure> {
        let ready = self.network.pop_ready(self.now_real_ns);
        if ready.is_empty() {
            return Ok(0);
        }
        self.refresh_cp_raft_quorum_flags();
        let mut next_outbox = Vec::new();
        let mut cp_leader_touched = false;
        let mut mutated_mask: u8 = 0;

        for env in ready {
            if env.to == VIRTUAL_CLIENT_NODE_ID {
                self.handle_client_inbound(env)?;
                continue;
            }
            let target = env.to;
            let is_cp_msg = matches!(
                env.message,
                PacificAMessage::CpQuorumPing { .. }
                    | PacificAMessage::CpQuorumAck { .. }
                    | PacificAMessage::NodeHeartbeatReq(_)
                    | PacificAMessage::CoverageMilestoneMsg(_)
                    | PacificAMessage::ControlFenceResp { .. }
                    | PacificAMessage::ControlPromotePrimaryResp { .. }
                    | PacificAMessage::ControlReconfigureIncumbentResp { .. }
                    | PacificAMessage::ControlEnrollReplicaResp { .. }
                    | PacificAMessage::ControlPromoteLearnerResp { .. }
                    | PacificAMessage::ControlRevokeLeaseResp { .. }
                    | PacificAMessage::ControlRejoinDispositionResp { .. }
                    | PacificAMessage::ControlDropReplicaResp { .. }
            );
            let is_write_req = matches!(env.message, PacificAMessage::RouterWriteReq(_));
            let mut newly_persisted_truth = Vec::new();

            if let Some(node) = self.nodes.get_mut(&target) {
                if !node.is_up || node.disk_destroyed {
                    continue;
                }
                if is_cp_msg {
                    if let Some(cp) = node.cp_voter.as_mut() {
                        cp.handle_message(env, &mut next_outbox);
                        if target == self.active_cp_leader {
                            cp_leader_touched = true;
                        }
                    }
                } else {
                    let prev_durable = if is_write_req {
                        node.replica
                            .engine()
                            .tablet_fence_state(self.tablet_id)
                            .map_or(TabletSeq::ZERO, |f| f.durable_seq)
                    } else {
                        TabletSeq::ZERO
                    };
                    node.replica.handle_message(env, &mut next_outbox);
                    mutated_mask |= 1u8 << (target.0.min(7) as u8);
                    if is_write_req {
                        let cur_durable = node
                            .replica
                            .engine()
                            .tablet_fence_state(self.tablet_id)
                            .map_or(TabletSeq::ZERO, |f| f.durable_seq);
                        for seq_raw in (prev_durable.0 + 1)..=cur_durable.0 {
                            let seq = TabletSeq(seq_raw);
                            if let Some(rec) =
                                node.replica.persisted_wal_record(self.tablet_id, seq)
                            {
                                newly_persisted_truth.push((
                                    rec.origin_epoch,
                                    seq,
                                    rec.scope_id,
                                    rec.sub_batch_id,
                                ));
                            }
                        }
                    }
                }
            }

            for (origin_ep, seq, scope_id, sub_batch_id) in newly_persisted_truth {
                if let Some(tmpl) = self.submitted_templates.get(&(scope_id, sub_batch_id)) {
                    self.prepared_truth
                        .entry((origin_ep, seq))
                        .or_insert_with(|| PreparedTruthBatch {
                            origin_epoch: origin_ep,
                            scope_id,
                            sub_batch_id,
                            series: tmpl.series.clone(),
                            committed_at_real_ms: None,
                        });
                }
            }
        }
        if cp_leader_touched {
            self.sync_cp_followers();
        }
        if !next_outbox.is_empty() {
            self.enqueue_and_audit(next_outbox)?;
        }
        Ok(mutated_mask)
    }

    fn enqueue_and_audit(
        &mut self,
        outbox: Vec<WireEnvelope<PacificAMessage>>,
    ) -> std::result::Result<(), SimulationFailure> {
        // Audit HTTP 204 write responses & Step 5 source drops AT EMISSION MOMENT!
        for env in &outbox {
            if let PacificAMessage::ReplicateBatch { batch, .. } = &env.message {
                for frame in &batch.frames {
                    let origin_ep = frame
                        .samples
                        .first()
                        .map_or(frame.epoch, |s| Epoch(s.origin.epoch));
                    if let Some(tmpl) = self
                        .submitted_templates
                        .get(&(frame.scope_id, frame.sub_batch_id))
                    {
                        self.prepared_truth
                            .entry((origin_ep, frame.tablet_seq))
                            .or_insert_with(|| PreparedTruthBatch {
                                origin_epoch: origin_ep,
                                scope_id: frame.scope_id,
                                sub_batch_id: frame.sub_batch_id,
                                series: tmpl.series.clone(),
                                committed_at_real_ms: None,
                            });
                    }
                    for d in &frame.inline_series_defs {
                        if let Some(existing) = self.global_series_registry.get(&d.series_id) {
                            if existing.0 != d.scope_id || existing.1 != d.canonical_labels {
                                return Err(self.fail(
                                    CoreInvariant::Inv4GlobalSeriesIdUniqueness,
                                    format!(
                                        "SeriesId {:?} mapped to two different identities: {:?} vs {:?}",
                                        d.series_id,
                                        existing,
                                        (d.scope_id, &d.canonical_labels)
                                    ),
                                ));
                            }
                        }
                    }
                }
            }

            // PAC-DEF-2 (`Inv7`): Verify dual-replica engine coverage AT EMISSION MOMENT whenever
            // CP emits `ControlDropReplicaReq` toward a `RetainedSource` donor!
            if let PacificAMessage::ControlDropReplicaReq {
                tablet_id,
                max_target_epoch,
                ..
            } = &env.message
            {
                let drops_retained_source = self
                    .nodes
                    .get(&env.to)
                    .filter(|n| !n.disk_destroyed)
                    .and_then(|n| n.replica.engine().tablet_fence_state(*tablet_id).ok())
                    .is_some_and(|f| {
                        f.role == TabletRole::RetainedSource
                            && f.installed_epoch <= *max_target_epoch
                    });
                if drops_retained_source {
                    let dual_ok = self
                        .cp_member(env.from)
                        .and_then(|cp| cp.raft_state().tablets.get(tablet_id))
                        .is_some_and(|t| {
                            self.is_active_pair_engine_dual_covered(t.primary, t.secondary)
                        });
                    if !dual_ok {
                        return Err(self.fail(
                            CoreInvariant::Inv7MigrationSafetyAndScopeIsolation,
                            format!(
                                "ControlDropReplicaReq emitted by {:?} to RetainedSource {:?} (max_target_epoch={}) BEFORE active pair achieved dual coverage!",
                                env.from, env.to, max_target_epoch.0
                            ),
                        ));
                    }
                }
            }

            if let PacificAMessage::RouterWriteResp(resp) = &env.message {
                self.audit_emitted_write_response(env.from, resp)?;
            }
        }
        self.network
            .enqueue(self.now_real_ns, outbox, &mut self.rng);
        Ok(())
    }

    fn audit_emitted_write_response(
        &mut self,
        emitter: NodeId,
        resp: &RouterWriteResponse,
    ) -> std::result::Result<(), SimulationFailure> {
        for ack in &resp.results {
            if ack.status_code != STATUS_WRITE_COMMITTED_NO_CONTENT {
                continue;
            }
            let Some(receipt) = ack.receipt else {
                return Err(self.fail(
                    CoreInvariant::Inv2DualDiskDurabilityZeroLoss,
                    "HTTP 204 write response missing SubBatchReceipt",
                ));
            };
            if ack.deduplicated_from_ledger {
                self.stats.retry_ledger_hits += 1;
            }
            self.stats.client_writes_acked_204 += 1;

            if !self.acked_by_seq.contains_key(&receipt.tablet_seq) {
                let origin_ep = self
                    .nodes
                    .get(&emitter)
                    .and_then(|n| n.replica.engine().tablet_fence_state(self.tablet_id).ok())
                    .and_then(|f| f.lineage.epoch_of(receipt.tablet_seq))
                    .unwrap_or(receipt.epoch);

                // Inv2 check 1: At the exact instant HTTP 204 is emitted for a fresh commit,
                // at least 2 distinct physical disks MUST have durably fsynced `receipt.tablet_seq`
                // (accounting for an already-in-flight `ReplicateBatchAck` whose sender suffered
                // `DiskLost` while the ACK packet was on the wire), AND under `disk_losses_used <= 1`
                // at least 1 live intact disk MUST still hold it right now!
                let live_holders = self.intact_holders_of_seq(receipt.tablet_seq, origin_ep);
                let pre_loss_holders: Vec<NodeId> = self
                    .pre_loss_snapshots
                    .iter()
                    .filter(|(&nid, (f, c))| {
                        !live_holders.contains(&nid)
                            && Self::snapshot_holds_seq(f, c, receipt.tablet_seq, origin_ep)
                    })
                    .map(|(&nid, _)| nid)
                    .collect();
                let total_fsynced_disks = live_holders.len() + pre_loss_holders.len();
                if total_fsynced_disks < 2
                    || (self.disk_losses_used <= 1 && live_holders.is_empty())
                {
                    return Err(self.fail(
                        CoreInvariant::Inv2DualDiskDurabilityZeroLoss,
                        format!(
                            "HTTP 204 emitted for seq={} (origin_epoch={}) by {:?}, but total_fsynced_disks={} (live={:?}, pre_loss={:?})",
                            receipt.tablet_seq.0,
                            origin_ep.0,
                            emitter,
                            total_fsynced_disks,
                            live_holders,
                            pre_loss_holders
                        ),
                    ));
                }

                if let Some(tmpl) = self
                    .submitted_templates
                    .get(&(ack.scope_id, ack.sub_batch_id))
                    .cloned()
                {
                    let mut retry_tmpl = tmpl.clone();
                    retry_tmpl.epoch = receipt.epoch;
                    self.retry_candidates.push(retry_tmpl.clone());

                    let truth = PreparedTruthBatch {
                        origin_epoch: origin_ep,
                        scope_id: ack.scope_id,
                        sub_batch_id: ack.sub_batch_id,
                        series: tmpl.series.clone(),
                        committed_at_real_ms: Some(self.now_real_ns / 1_000_000),
                    };
                    self.prepared_truth
                        .entry((origin_ep, receipt.tablet_seq))
                        .or_insert_with(|| truth.clone());
                    self.record_authoritative_commit(receipt.tablet_seq, truth)?;

                    self.acked_by_seq.insert(
                        receipt.tablet_seq,
                        AckedClientBatch {
                            origin_epoch: origin_ep,
                            emitter,
                            ack_epoch: receipt.epoch,
                            ack_step: self.current_step,
                            client_req_template: retry_tmpl,
                        },
                    );
                    let _ = &self.acked_by_seq[&receipt.tablet_seq].client_req_template;
                }
            }
        }
        Ok(())
    }

    fn record_authoritative_commit(
        &mut self,
        seq: TabletSeq,
        mut entry: PreparedTruthBatch,
    ) -> std::result::Result<(), SimulationFailure> {
        if entry.committed_at_real_ms.is_none() {
            entry.committed_at_real_ms = Some(self.now_real_ns / 1_000_000);
        }
        if let Some(existing) = self.auth_committed_log.get(&seq) {
            if existing.origin_epoch != entry.origin_epoch
                || existing.scope_id != entry.scope_id
                || existing.sub_batch_id != entry.sub_batch_id
            {
                return Err(self.fail(
                    CoreInvariant::Inv3PrefixCompletenessAndRollForward,
                    format!(
                        "Authoritative committed log conflict at seq={}: existing=({:?}, {:?}) vs new=({:?}, {:?})",
                        seq.0,
                        existing.origin_epoch,
                        existing.sub_batch_id,
                        entry.origin_epoch,
                        entry.sub_batch_id
                    ),
                ));
            }
            return Ok(());
        }
        self.auth_committed_log.insert(seq, entry);
        Ok(())
    }

    fn handle_client_inbound(
        &mut self,
        env: WireEnvelope<PacificAMessage>,
    ) -> std::result::Result<(), SimulationFailure> {
        if let PacificAMessage::StrongReadResp(resp) = env.message {
            self.audit_strong_read_response(resp)?;
        }
        Ok(())
    }

    fn audit_strong_read_response(
        &mut self,
        resp: StrongReadResponse,
    ) -> std::result::Result<(), SimulationFailure> {
        let Some(meta) = self.sent_reads.get(&resp.read_id).cloned() else {
            return Ok(());
        };

        if resp.status_code != STATUS_READ_OK {
            if matches!(
                resp.error,
                Some(
                    ContractError::ReadLeaseExpiredDuringExecution { .. }
                        | ContractError::LeaseRevoked { .. }
                )
            ) {
                self.stats.paused_reads_expired_caught += 1;
            }
            if matches!(resp.error, Some(ContractError::CoverageGap(_))) {
                self.stats.fail_closed_gap_reads += 1;
            }
            return Ok(());
        }

        // Sync authoritative roll-forward commits before checking read view so newly promoted
        // primaries that rolled forward unacked WAL entries are reflected in `auth_committed_log`.
        self.sync_authoritative_committed_log()?;

        self.stats.strong_reads_ok_200 += 1;
        if matches!(meta.req.target, StrongReadTarget::SecondaryOffload { .. }) {
            self.stats.secondary_reads_ok_200 += 1;
        }

        let Some(wm) = resp.watermark else {
            return Err(self.fail(
                CoreInvariant::Inv5ReadCompletenessFailClosed,
                "HTTP 200 StrongReadResponse missing ReadWatermark",
            ));
        };

        // Inv5 Read-Your-Writes check:
        if self.disk_losses_used <= 1 && wm.committed_seq < meta.min_expected_seq_at_start {
            return Err(self.fail(
                CoreInvariant::Inv5ReadCompletenessFailClosed,
                format!(
                    "Read-Your-Writes violated on read_id={} served_by={:?}: watermark={:?} < expected_min={}",
                    resp.read_id, resp.served_by, wm, meta.min_expected_seq_at_start.0
                ),
            ));
        }

        // Inv9 Strong-Read Monotonicity check:
        if !meta.is_paused_read {
            if wm.committed_seq < meta.sequential_floor_seq {
                return Err(self.fail(
                    CoreInvariant::Inv9ReadMonotonicity,
                    format!(
                        "Sequential strong read watermark regressed: got {} < floor {}",
                        wm.committed_seq.0, meta.sequential_floor_seq.0
                    ),
                ));
            }
            if wm.committed_seq > self.highest_sequential_strong_read_seq {
                self.highest_sequential_strong_read_seq = wm.committed_seq;
            }
        }
        if wm.committed_seq > self.max_observed_strong_read_seq {
            self.max_observed_strong_read_seq = wm.committed_seq;
        }

        // Inv5 (PAC-DEF-4): NEVER bypass truth-ledger verification on HTTP 200 OK!
        // If a query overlaps any declared permanently lost range, valid behavior is strictly
        // Fail-Closed `410 STATUS_PERMANENT_DATA_LOSS` — returning `200 OK` is an immediate Inv5 violation!
        let overlaps_declared_loss = self
            .declared_lost_time_ranges
            .iter()
            .any(|lr| lr.intersect(meta.req.query_range).is_some());
        if overlaps_declared_loss {
            return Err(self.fail(
                CoreInvariant::Inv5ReadCompletenessFailClosed,
                format!(
                    "HTTP 200 OK returned on read_id={} served_by={:?} for query_range={:?} overlapping declared permanent data loss ranges {:?} (must fail closed with 410)!",
                    resp.read_id, resp.served_by, meta.req.query_range, self.declared_lost_time_ranges
                ),
            ));
        }

        let expected =
            self.expected_lww_points(meta.req.scope_id, wm.committed_seq, meta.req.query_range);
        let actual: BTreeMap<(Vec<CanonicalLabel>, i64), (SampleValue, OriginSeq)> = resp
            .points
            .iter()
            .map(|p| {
                (
                    (p.canonical_labels.clone(), p.timestamp_ms),
                    (p.value.clone(), p.origin),
                )
            })
            .collect();

        if actual != expected {
            return Err(self.fail(
                CoreInvariant::Inv5ReadCompletenessFailClosed,
                format!(
                    "HTTP 200 read_id={} served_by={:?} at wm={:?} scope={:?} disagrees with truth ledger: actual_len={} expected_len={}",
                    resp.read_id,
                    resp.served_by,
                    wm,
                    meta.req.scope_id,
                    actual.len(),
                    expected.len()
                ),
            ));
        }

        Ok(())
    }

    fn expected_lww_points(
        &self,
        scope_id: ScopeId,
        up_to_seq: TabletSeq,
        query_range: TimeRange,
    ) -> BTreeMap<(Vec<CanonicalLabel>, i64), (SampleValue, OriginSeq)> {
        let mut out: BTreeMap<(Vec<CanonicalLabel>, i64), (SampleValue, OriginSeq)> =
            BTreeMap::new();
        for (&seq, batch) in self.auth_committed_log.range(..=up_to_seq) {
            if batch.scope_id != scope_id {
                continue;
            }
            // Ordinal = occurrence rank of the point within its sub-batch (contract item 4).
            let mut occurrences: BTreeMap<(&[CanonicalLabel], i64), u32> = BTreeMap::new();
            for item in &batch.series {
                for (ts, val) in &item.samples {
                    let rank = occurrences
                        .entry((item.canonical_labels.as_slice(), *ts))
                        .or_insert(0);
                    let origin = OriginSeq::new(batch.origin_epoch, seq, *rank);
                    *rank += 1;
                    if *ts < query_range.min_ts || *ts > query_range.max_ts {
                        continue;
                    }
                    let key = (item.canonical_labels.clone(), *ts);
                    match out.get_mut(&key) {
                        Some(cur) if origin >= cur.1 => *cur = (val.clone(), origin),
                        None => {
                            out.insert(key, (val.clone(), origin));
                        }
                        _ => {}
                    }
                }
            }
        }
        out
    }

    fn snapshot_holds_seq(
        fence: &TabletFenceState,
        cov: &CoverageManifest,
        seq: TabletSeq,
        expected_origin_epoch: Epoch,
    ) -> bool {
        if matches!(fence.role, TabletRole::Learner) || seq > fence.durable_seq {
            return false;
        }
        if fence.donor_clamp.is_some_and(|c| seq > c.committed_seq) {
            return false;
        }
        if cov
            .pending_seq_ranges()
            .iter()
            .any(|r| r.start <= seq && seq <= r.end_inclusive)
        {
            return false;
        }
        if seq > fence.lineage.base_seq()
            && fence.lineage.epoch_of(seq) != Some(expected_origin_epoch)
        {
            return false;
        }
        true
    }

    fn intact_holders_of_seq(&self, seq: TabletSeq, expected_origin_epoch: Epoch) -> Vec<NodeId> {
        let mut holders = Vec::new();
        for (&nid, node) in &self.nodes {
            if node.disk_destroyed {
                continue;
            }
            let Ok(fence) = node.replica.engine().tablet_fence_state(self.tablet_id) else {
                continue;
            };
            let Ok(cov) = node.replica.engine().tablet_coverage(self.tablet_id) else {
                continue;
            };
            if Self::snapshot_holds_seq(fence, cov, seq, expected_origin_epoch) {
                holders.push(nid);
            }
        }
        holders
    }

    fn sync_authoritative_committed_log(&mut self) -> std::result::Result<(), SimulationFailure> {
        let Some(cp_t) = self.cp_tablet_state().cloned() else {
            return Ok(());
        };
        let p_id = cp_t.primary;
        let Some(p_fence) = self
            .nodes
            .get(&p_id)
            .filter(|n| !n.disk_destroyed)
            .and_then(|n| n.replica.engine().tablet_fence_state(self.tablet_id).ok())
            .cloned()
        else {
            return Ok(());
        };
        if p_fence.role != TabletRole::Primary || p_fence.installed_epoch != cp_t.epoch {
            return Ok(());
        }

        for seq_raw in 1..=p_fence.committed_seq.0 {
            let seq = TabletSeq(seq_raw);
            if self.auth_committed_log.contains_key(&seq) || self.declared_lost_seqs.contains(&seq)
            {
                continue;
            }
            let origin_ep = p_fence
                .lineage
                .epoch_of(seq)
                .or_else(|| cp_t.authoritative_lineage.epoch_of(seq))
                .unwrap_or(p_fence.installed_epoch);
            if let Some(prepared) = self.prepared_truth.get(&(origin_ep, seq)).cloned() {
                self.record_authoritative_commit(seq, prepared)?;
            } else {
                return Err(self.fail(
                    CoreInvariant::Inv3PrefixCompletenessAndRollForward,
                    format!(
                        "Authoritative Primary {:?} committed seq={} (origin_epoch={}) missing from prepared_truth ledger!",
                        p_id, seq.0, origin_ep.0
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Lightweight high-frequency real-time invariant verifier executed at EVERY physical time
    /// sub-step inside [`Self::advance_time_and_deliver`] (`PAC-DEF-2`): eliminates any sub-step
    /// blind spots for `Inv1`, `Inv8`, and `Inv10` across `±10,000 ppm` drifted oscillators!
    fn check_substep_realtime_invariants(
        &mut self,
        mutated_mask: u8,
    ) -> std::result::Result<(), SimulationFailure> {
        let mut first_lease_holder: Option<(NodeId, Epoch, MonoInstant)> = None;
        let wide_tr = TimeRange::inclusive(i64::MIN / 2, i64::MAX / 2).unwrap_or(TimeRange {
            min_ts: 0,
            max_ts: 0,
        });

        for (&nid, node) in &self.nodes {
            if node.disk_destroyed {
                continue;
            }
            if let Ok(fence) = node.replica.engine().tablet_fence_state(self.tablet_id) {
                if fence.installed_epoch > fence.fenced_epoch {
                    return Err(self.fail(
                        CoreInvariant::Inv1SinglePrimaryPerEpoch,
                        format!(
                            "Sub-step Inv1: Node {:?} installed_epoch {} > fenced_epoch {}",
                            nid, fence.installed_epoch.0, fence.fenced_epoch.0
                        ),
                    ));
                }
                if fence.committed_seq > fence.durable_seq {
                    return Err(self.fail(
                        CoreInvariant::Inv8CommittedOnlyVisibility,
                        format!(
                            "Sub-step Inv8: Node {:?} committed_seq {} > durable_seq {}",
                            nid, fence.committed_seq.0, fence.durable_seq.0
                        ),
                    ));
                }
                if fence.role == TabletRole::Primary {
                    if let Some(&existing_p) = self.primary_by_epoch.get(&fence.installed_epoch) {
                        if existing_p != nid {
                            return Err(self.fail(
                                CoreInvariant::Inv1SinglePrimaryPerEpoch,
                                format!(
                                    "Sub-step Split-brain Primary in Epoch {}: both {:?} and {:?}",
                                    fence.installed_epoch.0, existing_p, nid
                                ),
                            ));
                        }
                    } else {
                        self.primary_by_epoch.insert(fence.installed_epoch, nid);
                    }
                }

                // Inv10: Monotonic Read Lease Mutual Exclusion at this exact physical sub-step!
                if node.is_up && node.replica.has_valid_primary_read_lease(self.tablet_id) {
                    let cur_holder = (nid, fence.installed_epoch, node.clock.now());
                    if let Some(prev) = first_lease_holder {
                        return Err(self.fail(
                            CoreInvariant::Inv10LeaseMutualExclusion,
                            format!(
                                "Sub-step Inv10 Lease Overlap: both {prev:?} and {cur_holder:?} hold valid Primary read leases!"
                            ),
                        ));
                    }
                    first_lease_holder = Some(cur_holder);
                }

                // Inv8: Check ReadView committed-only visibility & role hiding whenever mutated!
                let bit = 1u8 << (nid.0.min(7) as u8);
                if (mutated_mask & bit) != 0 {
                    let eng = node.replica.engine();
                    let committed = fence.committed_seq.0;
                    let role = fence.role;
                    for scope_id in [ScopeId(2), ScopeId(3)] {
                        let Ok(view) = eng.open_read_view(
                            self.tablet_id,
                            scope_id,
                            ReadWatermark::new(Epoch(u64::MAX), TabletSeq(u64::MAX)),
                        ) else {
                            continue;
                        };
                        let defs = view.visible_series();
                        if matches!(
                            role,
                            TabletRole::FencedIsolate
                                | TabletRole::Learner
                                | TabletRole::RetainedSource
                        ) {
                            if !defs.is_empty() {
                                return Err(self.fail(
                                    CoreInvariant::Inv8CommittedOnlyVisibility,
                                    format!(
                                        "Sub-step Inv8: Replica {:?} in role {:?} exposed {} series on public ReadView!",
                                        nid,
                                        role,
                                        defs.len()
                                    ),
                                ));
                            }
                            continue;
                        }
                        for def in &defs {
                            if def.first_origin.tablet_seq > committed {
                                return Err(self.fail(
                                    CoreInvariant::Inv8CommittedOnlyVisibility,
                                    format!(
                                        "Sub-step Inv8: Uncommitted SeriesDef (seq={} > committed={}) visible on {:?}",
                                        def.first_origin.tablet_seq, committed, nid
                                    ),
                                ));
                            }
                            if let Ok(samples) = view.query_series_samples(def.series_id, wide_tr) {
                                for s in samples {
                                    if s.origin.tablet_seq > committed {
                                        return Err(self.fail(
                                            CoreInvariant::Inv8CommittedOnlyVisibility,
                                            format!(
                                                "Sub-step Inv8: Uncommitted sample (seq={} > committed={}) visible on {:?}",
                                                s.origin.tablet_seq, committed, nid
                                            ),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Online verifier checking ALL 10 Core Invariants (`Inv1`–`Inv10`) at the current simulation step!
    pub fn check_all_invariants(&mut self) -> std::result::Result<(), SimulationFailure> {
        self.sync_authoritative_committed_log()?;

        // --- Inv1: Single Primary per Epoch & Storage Fence Isolation ---
        for (&nid, node) in &self.nodes {
            if node.disk_destroyed {
                continue;
            }
            let Ok(fence) = node.replica.engine().tablet_fence_state(self.tablet_id) else {
                continue;
            };
            if fence.installed_epoch > fence.fenced_epoch {
                return Err(self.fail(
                    CoreInvariant::Inv1SinglePrimaryPerEpoch,
                    format!(
                        "Node {:?} installed_epoch {} > fenced_epoch {}",
                        nid, fence.installed_epoch.0, fence.fenced_epoch.0
                    ),
                ));
            }
            if fence.role == TabletRole::Primary {
                if let Some(&existing_p) = self.primary_by_epoch.get(&fence.installed_epoch) {
                    if existing_p != nid {
                        return Err(self.fail(
                            CoreInvariant::Inv1SinglePrimaryPerEpoch,
                            format!(
                                "Split-brain Primary in Epoch {}: both {:?} and {:?}",
                                fence.installed_epoch.0, existing_p, nid
                            ),
                        ));
                    }
                } else {
                    self.primary_by_epoch.insert(fence.installed_epoch, nid);
                }
            }
        }

        // --- Inv10: Monotonic Read Lease Mutual Exclusion across ALL nodes & drifted clocks ---
        let mut active_lease_holders = Vec::new();
        for (&nid, node) in &self.nodes {
            if node.is_up
                && !node.disk_destroyed
                && node.replica.has_valid_primary_read_lease(self.tablet_id)
            {
                let ep = node
                    .replica
                    .engine()
                    .tablet_fence_state(self.tablet_id)
                    .map_or(Epoch::ZERO, |f| f.installed_epoch);
                active_lease_holders.push((nid, ep, node.clock.now()));
            }
        }
        if active_lease_holders.len() > 1 {
            return Err(self.fail(
                CoreInvariant::Inv10LeaseMutualExclusion,
                format!(
                    "Multiple nodes simultaneously hold valid Primary read leases: {active_lease_holders:?}"
                ),
            ));
        }

        // --- Inv2 & Inv3: Dual-Disk Durability, Zero Single-Fault Loss & Prefix Completeness ---
        let max_acked = self.max_acked_seq();
        let cp_state = self.cp_tablet_state().cloned();

        // Pre-fetch intact node fence & coverage states once for O(1) holder checks across `acked_by_seq`.
        let mut intact_snaps = Vec::with_capacity(self.nodes.len());
        for (&nid, node) in &self.nodes {
            if node.disk_destroyed {
                continue;
            }
            if let (Ok(f), Ok(c)) = (
                node.replica.engine().tablet_fence_state(self.tablet_id),
                node.replica.engine().tablet_coverage(self.tablet_id),
            ) {
                intact_snaps.push((nid, f.clone(), c.clone()));
            }
        }

        let caught_up_pair_info: Option<(NodeId, NodeId, Epoch, TabletSeq)> =
            cp_state.as_ref().and_then(|t| {
                let sec = t.secondary?;
                let (_, pf, pc) = intact_snaps.iter().find(|(id, _, _)| *id == t.primary)?;
                let (_, sf, sc) = intact_snaps.iter().find(|(id, _, _)| *id == sec)?;
                if pf.role == TabletRole::Primary
                    && sf.role == TabletRole::Secondary
                    && pf.installed_epoch == t.epoch
                    && sf.installed_epoch == t.epoch
                    && pc.is_fully_caught_up()
                    && sc.is_fully_caught_up()
                {
                    Some((t.primary, sec, t.epoch, sf.committed_seq))
                } else {
                    None
                }
            });

        for (&seq, acked) in &self.acked_by_seq {
            if !self.auth_committed_log.contains_key(&seq) {
                return Err(self.fail(
                    CoreInvariant::Inv3PrefixCompletenessAndRollForward,
                    format!(
                        "HTTP 204 acked seq={} missing from auth_committed_log",
                        seq.0
                    ),
                ));
            }
            if self.disk_losses_used <= 1 {
                let mut holder_count = 0usize;
                let mut p_holds = false;
                let mut s_holds = false;
                for (nid, fence, cov) in &intact_snaps {
                    if matches!(fence.role, TabletRole::Learner) || seq > fence.durable_seq {
                        continue;
                    }
                    if fence.donor_clamp.is_some_and(|c| seq > c.committed_seq) {
                        continue;
                    }
                    if cov
                        .pending_seq_ranges()
                        .iter()
                        .any(|r| r.start <= seq && seq <= r.end_inclusive)
                    {
                        continue;
                    }
                    if seq > fence.lineage.base_seq()
                        && fence.lineage.epoch_of(seq) != Some(acked.origin_epoch)
                    {
                        continue;
                    }
                    holder_count += 1;
                    if let Some((cp_p, cp_s, _, _)) = caught_up_pair_info {
                        if *nid == cp_p {
                            p_holds = true;
                        }
                        if *nid == cp_s {
                            s_holds = true;
                        }
                    }
                }
                if holder_count == 0 {
                    return Err(self.fail(
                        CoreInvariant::Inv2DualDiskDurabilityZeroLoss,
                        format!(
                            "Zero-loss violated under disk_losses_used={}: acked seq={} (origin_epoch={}) lost from all intact nodes!",
                            self.disk_losses_used, seq.0, acked.origin_epoch.0
                        ),
                    ));
                }
                if let Some((cp_p, cp_s, _, sec_comm)) = caught_up_pair_info {
                    if sec_comm >= seq && (!p_holds || !s_holds) {
                        return Err(self.fail(
                            CoreInvariant::Inv2DualDiskDurabilityZeroLoss,
                            format!(
                                "Caught-up active pair ({:?}, {:?}) missing seq={} (p_holds={}, s_holds={})",
                                cp_p, cp_s, seq.0, p_holds, s_holds
                            ),
                        ));
                    }
                }
            }
        }

        if self.disk_losses_used <= 1 {
            if let Some(t) = &cp_state {
                if let Some((_, pf, _)) = intact_snaps.iter().find(|(id, _, _)| *id == t.primary) {
                    if pf.role == TabletRole::Primary
                        && pf.installed_epoch == t.epoch
                        && pf.committed_seq < max_acked
                    {
                        let ack_meta = self.acked_by_seq.get(&max_acked);
                        return Err(self.fail(
                            CoreInvariant::Inv3PrefixCompletenessAndRollForward,
                            format!(
                                "Authoritative Primary {:?} in Epoch {} has committed_seq={} (durable={}) < max_acked_seq={} (acked_meta={:?})",
                                t.primary, t.epoch.0, pf.committed_seq.0, pf.durable_seq.0, max_acked.0, ack_meta.map(|m| (m.emitter, m.ack_epoch, m.origin_epoch, m.ack_step))
                            ),
                        ));
                    }
                }
            }
        }

        // --- Inv4, Inv5 (caught-up pair LWW), Inv7 (part scope isolation) & Inv8 (Visibility & Role Hiding) ---
        let auth_lineage = cp_state
            .as_ref()
            .map(|t| t.authoritative_lineage.clone())
            .unwrap_or_else(LineageHistory::new);

        let sync_lww_pair: Option<(NodeId, NodeId, ReadWatermark)> =
            caught_up_pair_info.and_then(|(cp_p, cp_s, ep, sec_comm)| {
                let (_, pf, _) = intact_snaps.iter().find(|(id, _, _)| *id == cp_p)?;
                if pf.committed_seq == sec_comm {
                    Some((cp_p, cp_s, ReadWatermark::new(ep, pf.committed_seq)))
                } else {
                    None
                }
            });
        let mut p_lww_by_scope: BTreeMap<
            ScopeId,
            BTreeMap<(Vec<CanonicalLabel>, i64), SampleValue>,
        > = BTreeMap::new();
        let mut s_lww_by_scope: BTreeMap<
            ScopeId,
            BTreeMap<(Vec<CanonicalLabel>, i64), SampleValue>,
        > = BTreeMap::new();
        let wide_tr = TimeRange::inclusive(i64::MIN / 2, i64::MAX / 2).unwrap_or(TimeRange {
            min_ts: 0,
            max_ts: 0,
        });

        for (nid, fence, _) in &intact_snaps {
            let Some(node) = self.nodes.get(nid) else {
                continue;
            };
            let eng = node.replica.engine();

            // Inv7: Verify all L1+ parts obey single-scope isolation and valid metadata
            if let Ok(l1_parts) = eng.l1_parts(self.tablet_id) {
                for part in l1_parts {
                    if let Err(err) = part.validate() {
                        return Err(self.fail(
                            CoreInvariant::Inv7MigrationSafetyAndScopeIsolation,
                            format!("Invalid L1 part on {nid:?}: {err}"),
                        ));
                    }
                    if part.tablet_id != self.tablet_id {
                        return Err(self.fail(
                            CoreInvariant::Inv7MigrationSafetyAndScopeIsolation,
                            format!("Cross-tablet L1 part on {nid:?}"),
                        ));
                    }
                }
            }

            let is_non_divergent = matches!(
                hourwing_tablet_contract::evaluate_lineage(&fence.lineage, &auth_lineage),
                hourwing_tablet_contract::LineageVerdict::CleanPrefix { .. }
            );
            let collect_for_primary = sync_lww_pair.is_some_and(|(cp_p, _, _)| *nid == cp_p);
            let collect_for_secondary = sync_lww_pair.is_some_and(|(_, cp_s, _)| *nid == cp_s);

            for scope_id in [ScopeId(2), ScopeId(3)] {
                let Ok(view) = eng.open_read_view(
                    self.tablet_id,
                    scope_id,
                    ReadWatermark::new(Epoch(u64::MAX), TabletSeq(u64::MAX)),
                ) else {
                    continue;
                };
                let visible_defs = view.visible_series();

                // Inv8: FencedIsolate, Learner, and RetainedSource MUST expose an empty public ReadView!
                if matches!(
                    fence.role,
                    TabletRole::FencedIsolate | TabletRole::Learner | TabletRole::RetainedSource
                ) {
                    if !visible_defs.is_empty() {
                        return Err(self.fail(
                            CoreInvariant::Inv8CommittedOnlyVisibility,
                            format!(
                                "Replica {:?} in role {:?} exposed {} series on public ReadView!",
                                nid,
                                fence.role,
                                visible_defs.len()
                            ),
                        ));
                    }
                    continue;
                }

                let mut lww_acc: BTreeMap<(Vec<CanonicalLabel>, i64), (SampleValue, OriginSeq)> =
                    BTreeMap::new();

                for def in &visible_defs {
                    if def.scope_id != scope_id {
                        return Err(self.fail(
                            CoreInvariant::Inv7MigrationSafetyAndScopeIsolation,
                            format!("Cross-scope series leaked in ReadView on {nid:?}"),
                        ));
                    }
                    if def.series_id.validate_in_range(self.slot_range).is_err() {
                        return Err(self.fail(
                            CoreInvariant::Inv4GlobalSeriesIdUniqueness,
                            format!("Invalid SeriesId {:?} on {:?}", def.series_id, nid),
                        ));
                    }
                    if def.first_origin.tablet_seq > fence.committed_seq.0 {
                        return Err(self.fail(
                            CoreInvariant::Inv8CommittedOnlyVisibility,
                            format!(
                                "Uncommitted SeriesDef (seq={} > committed={}) visible on {:?}",
                                def.first_origin.tablet_seq, fence.committed_seq.0, nid
                            ),
                        ));
                    }
                    if is_non_divergent {
                        if let Some(existing) = self.global_series_registry.get(&def.series_id) {
                            if existing.0 != def.scope_id || existing.1 != def.canonical_labels {
                                return Err(self.fail(
                                    CoreInvariant::Inv4GlobalSeriesIdUniqueness,
                                    format!(
                                        "SeriesId {:?} drifted on {:?}: {:?} vs {:?}",
                                        def.series_id,
                                        nid,
                                        existing,
                                        (def.scope_id, &def.canonical_labels)
                                    ),
                                ));
                            }
                        } else {
                            self.global_series_registry.insert(
                                def.series_id,
                                (def.scope_id, def.canonical_labels.clone()),
                            );
                        }
                    }

                    if let Ok(samples) = view.query_series_samples(def.series_id, wide_tr) {
                        for s in samples {
                            if s.origin.tablet_seq > fence.committed_seq.0 {
                                return Err(self.fail(
                                    CoreInvariant::Inv8CommittedOnlyVisibility,
                                    format!(
                                        "Uncommitted sample (seq={} > committed={}) visible on {:?}",
                                        s.origin.tablet_seq, fence.committed_seq.0, nid
                                    ),
                                ));
                            }
                            if (collect_for_primary || collect_for_secondary)
                                && (0..=100_000).contains(&s.timestamp_ms)
                            {
                                let k = (def.canonical_labels.clone(), s.timestamp_ms);
                                match lww_acc.get_mut(&k) {
                                    Some(cur) if s.origin >= cur.1 => *cur = (s.value, s.origin),
                                    None => {
                                        lww_acc.insert(k, (s.value, s.origin));
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }

                if collect_for_primary {
                    p_lww_by_scope.insert(
                        scope_id,
                        lww_acc.into_iter().map(|(k, (v, _))| (k, v)).collect(),
                    );
                } else if collect_for_secondary {
                    s_lww_by_scope.insert(
                        scope_id,
                        lww_acc.into_iter().map(|(k, (v, _))| (k, v)).collect(),
                    );
                }
            }
        }

        if let Some((cp_p, cp_s, wm)) = sync_lww_pair {
            for scope_id in [ScopeId(2), ScopeId(3)] {
                if p_lww_by_scope.get(&scope_id) != s_lww_by_scope.get(&scope_id) {
                    return Err(self.fail(
                        CoreInvariant::Inv5ReadCompletenessFailClosed,
                        format!(
                            "Caught-up Primary {cp_p:?} and Secondary {cp_s:?} disagree on LWW view at wm={wm:?} scope={scope_id:?}"
                        ),
                    ));
                }
            }
        }

        // --- Inv6: Incremental Cross-Failover Idempotence Within Bounded RetryLedger Window ---
        let ledger_cap = self
            .config
            .retry_ledger
            .max_entries
            .min(self.config.retry_ledger.max_bytes / RETRY_LEDGER_ENTRY_BYTES);
        let next_unverified = TabletSeq(self.inv6_verified_up_to_seq.0.saturating_add(1));
        let newly_committed: Vec<(TabletSeq, RetryLedgerKey, u64)> = self
            .auth_committed_log
            .range(next_unverified..)
            .map(|(&seq, entry)| {
                (
                    seq,
                    RetryLedgerKey::new(entry.scope_id, entry.sub_batch_id),
                    entry.committed_at_real_ms.unwrap_or(0),
                )
            })
            .collect();

        for (seq, key, now_ms) in newly_committed {
            // Only advance monotonic cursor across contiguous prefix entries
            if seq.0 != self.inv6_verified_up_to_seq.0 + 1 {
                break;
            }
            if let Some(&(prev_seq, prev_ms)) = self.last_seen_commit_by_key.get(&key) {
                let intervening_distinct: BTreeSet<RetryLedgerKey> = self
                    .auth_committed_log
                    .range(TabletSeq(prev_seq.0 + 1)..seq)
                    .map(|(_, e)| RetryLedgerKey::new(e.scope_id, e.sub_batch_id))
                    .filter(|&k| k != key)
                    .collect();
                let ttl_floor = (self.config.retry_ledger.ttl_ms * 98) / 100;
                let evicted_by_ttl = now_ms.saturating_sub(prev_ms) >= ttl_floor;
                let evicted_by_cap = intervening_distinct.len() >= ledger_cap;
                if !evicted_by_ttl && !evicted_by_cap {
                    return Err(self.fail(
                        CoreInvariant::Inv6CrossFailoverIdempotence,
                        format!(
                            "Duplicate commit of {:?} at seq={} and seq={} within active RetryLedger window (intervening={}, cap={})",
                            key,
                            prev_seq.0,
                            seq.0,
                            intervening_distinct.len(),
                            ledger_cap
                        ),
                    ));
                }
            }
            self.last_seen_commit_by_key.insert(key, (seq, now_ms));
            self.inv6_verified_up_to_seq = seq;
        }

        // --- Inv7: D5 Migration Source GC Barrier ---
        if let Some(cp) = self.cp_member(self.active_cp_leader) {
            if let Some(t) = cp.raft_state().tablets.get(&self.tablet_id) {
                if let Some(mig) = t.active_migration() {
                    if matches!(
                        mig.step,
                        crate::control_plane::MigrationStep::Step5DropRetainedSource { .. }
                    ) {
                        let dual_ok =
                            self.is_active_pair_engine_dual_covered(t.primary, t.secondary);
                        if !dual_ok {
                            if let Some(src_node) = self
                                .nodes
                                .get(&mig.source_node)
                                .filter(|n| !n.disk_destroyed)
                            {
                                if src_node
                                    .replica
                                    .engine()
                                    .tablet_fence_state(self.tablet_id)
                                    .is_err()
                                {
                                    return Err(self.fail(
                                        CoreInvariant::Inv7MigrationSafetyAndScopeIsolation,
                                        format!(
                                            "Migration source {:?} prematurely dropped before dual-replica coverage!",
                                            mig.source_node
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        // --- Inv9: Strong-Read Observed History Never Disappears ---
        if self.disk_losses_used <= 1 {
            let auth_max = self
                .auth_committed_log
                .keys()
                .next_back()
                .copied()
                .unwrap_or(TabletSeq::ZERO);
            if self.max_observed_strong_read_seq > auth_max {
                return Err(self.fail(
                    CoreInvariant::Inv9ReadMonotonicity,
                    format!(
                        "Strong read observed seq={} which exceeds authoritative committed log max={}",
                        self.max_observed_strong_read_seq.0, auth_max.0
                    ),
                ));
            }
        }

        Ok(())
    }

    fn is_active_pair_engine_dual_covered(&self, p: NodeId, s: Option<NodeId>) -> bool {
        let Some(sec) = s else {
            return false;
        };
        let (Some(pn), Some(sn)) = (
            self.nodes.get(&p).filter(|n| !n.disk_destroyed),
            self.nodes.get(&sec).filter(|n| !n.disk_destroyed),
        ) else {
            return false;
        };
        let (Ok(pc), Ok(sc)) = (
            pn.replica.engine().tablet_coverage(self.tablet_id),
            sn.replica.engine().tablet_coverage(self.tablet_id),
        ) else {
            return false;
        };
        pc.is_fully_caught_up() && sc.is_fully_caught_up()
    }
}

/// Convenience helper running a single deterministic seed simulation (`3..=5` nodes varied by seed).
pub fn run_seed_simulation(seed: u64) -> std::result::Result<SimulationStats, SimulationFailure> {
    let node_count = 3 + ((seed % 3) as usize); // Deterministically exercises 3, 4, and 5 node clusters!
    let cfg = SimulationConfig {
        seed,
        node_count,
        ..SimulationConfig::default()
    };
    let mut sim = PacificaSimulator::new(cfg).map_err(|err| SimulationFailure {
        seed,
        step: 0,
        invariant: CoreInvariant::Inv1SinglePrimaryPerEpoch,
        details: format!("failed to initialize simulator: {err}"),
        recent_events: Vec::new(),
    })?;
    sim.run()
}
