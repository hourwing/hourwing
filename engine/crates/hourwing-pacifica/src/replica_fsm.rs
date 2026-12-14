// SPDX-License-Identifier: Apache-2.0
//! Sans-IO PacificA node data-plane and replication state machine (`ReplicaNodeFsm`),
//! bounded out-of-order `ReorderBuffer`, primary dual-disk commit pipeline, and
//! double-checked monotonic read lease execution (Deliverable 1; D2, D3, D6, D7, D8, D12, H1–H3, M1–M3).

use crate::protocol::{
    compute_sub_batch_payload_sha256, status_for_contract_error, ClientTabletSubBatch,
    NodeHeartbeatRequest, NodeHeartbeatResponse, PacificAMessage, PrimaryPromotionSnapshot,
    ReplicaHeartbeatReport, ResolvedSeriesPoint, RouterWriteRequest, RouterWriteResponse,
    StrongReadRequest, StrongReadResponse, StrongReadTarget, TabletSubBatchAck, STATUS_READ_OK,
    STATUS_SERVICE_UNAVAILABLE, STATUS_WRITE_COMMITTED_NO_CONTENT,
};
use hourwing_tablet_contract::{
    validate_canonical_labels, BackfillSourceState, CanonicalLabel, Clock, CommittedReadView,
    ContractError, CoverageCheck, CoverageManifest, CoverageMilestone, Epoch, LeaseTimingConfig,
    LogicalSliceSelector, MemTabletEngine, MonoInstant, MonotonicReadLease, NodeId,
    NodeReplicateBatch, NodeReplicateOutcome, NodeWriteBatch, OriginSeq, ReadExecutionTicket,
    ReadWatermark, RejoinDisposition, Result, RetryLedgerConfig, RetryLedgerKey, ScopeGroupId,
    ScopeId, SeqRange, SeriesDef, SimStepEngine, SlotRange, SubBatchId, SubBatchOrdinals,
    SubBatchReceipt, TabletEnrollment, TabletId, TabletRegistration, TabletReplicateAck,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch,
    TimeRange, TimedSample, WireEnvelope,
};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

/// Default capacity of [`ReorderBuffer`] per secondary/learner tablet (M3).
pub const DEFAULT_REORDER_BUFFER_CAPACITY: usize = 64;
/// Default maximum sequence span pulled per background logical slice RPC (D8).
pub const DEFAULT_SLICE_PULL_BATCH_SEQS: u64 = 8;
/// Retransmission interval for unacknowledged primary->secondary replication frames (`200 ms`).
pub const DEFAULT_REPLICATE_RETRY_INTERVAL_NS: u64 = 200_000_000;
/// Poll interval for background logical slice repair / Learner snapshot pulls (`150 ms`).
pub const DEFAULT_BACKFILL_PULL_INTERVAL_NS: u64 = 150_000_000;

/// Bounded out-of-order replication frame buffer enforcing strict `tablet_seq == durable_seq + 1`
/// application order on secondaries and learners (D2 rule 7, M3).
#[derive(Clone, Debug)]
pub struct ReorderBuffer {
    max_frames: usize,
    frames: BTreeMap<TabletSeq, TabletReplicateFrame>,
    total_buffered_events: u64,
    total_drained_frames: u64,
}

impl ReorderBuffer {
    pub fn new(max_frames: usize) -> Self {
        Self {
            max_frames: max_frames.max(1),
            frames: BTreeMap::new(),
            total_buffered_events: 0,
            total_drained_frames: 0,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.frames.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    #[inline]
    pub const fn total_buffered_events(&self) -> u64 {
        self.total_buffered_events
    }

    #[inline]
    pub const fn total_drained_frames(&self) -> u64 {
        self.total_drained_frames
    }

    pub fn buffered_seqs(&self) -> Vec<TabletSeq> {
        self.frames.keys().copied().collect()
    }

    pub fn clear(&mut self) {
        self.frames.clear();
    }

    /// Buffers an out-of-order frame (`frame.tablet_seq > durable_seq + 1`).
    ///
    /// When full, evicts the highest sequence number so lower missing sequences closer to
    /// `durable_seq + 1` are never starved by far-future frames.
    pub fn insert(&mut self, frame: TabletReplicateFrame) -> bool {
        let seq = frame.tablet_seq;
        if let Some(existing) = self.frames.get_mut(&seq) {
            if frame.epoch >= existing.epoch {
                existing.epoch = frame.epoch;
                existing.piggybacked_committed_seq = existing
                    .piggybacked_committed_seq
                    .max(frame.piggybacked_committed_seq);
                if existing.inline_series_defs.is_empty() && !frame.inline_series_defs.is_empty() {
                    existing.inline_series_defs = frame.inline_series_defs;
                }
            }
            return true;
        }

        if self.frames.len() >= self.max_frames {
            let Some((&highest_seq, _)) = self.frames.last_key_value() else {
                return false;
            };
            if seq >= highest_seq {
                return false;
            }
            self.frames.pop_last();
        }

        self.frames.insert(seq, frame);
        self.total_buffered_events = self.total_buffered_events.saturating_add(1);
        true
    }

    /// Drains contiguous buffered frames starting at `next_expected` matching `expected_epoch`.
    pub fn drain_contiguous(
        &mut self,
        mut next_expected: TabletSeq,
        expected_epoch: Epoch,
    ) -> Vec<TabletReplicateFrame> {
        let mut drained = Vec::new();
        while let Some((&seq, _)) = self.frames.first_key_value() {
            if seq > next_expected {
                break;
            }
            let Some(frame) = self.frames.remove(&seq) else {
                break;
            };
            if seq < next_expected || frame.epoch != expected_epoch {
                continue;
            }
            drained.push(frame);
            self.total_drained_frames = self.total_drained_frames.saturating_add(1);
            next_expected = TabletSeq(next_expected.0.saturating_add(1));
        }
        drained
    }
}

/// Persistent WAL frame record surviving transient `NodeCrash` (wiped on `PermanentDiskLose` or `remove_tablet`)
/// so a primary that reboots `< T_detect` without losing leadership can re-replicate uncommitted frames.
#[derive(Clone, Debug)]
pub struct PersistentWalRecord {
    pub tablet_id: TabletId,
    pub tablet_seq: TabletSeq,
    pub origin_epoch: Epoch,
    pub scope_id: ScopeId,
    pub sub_batch_id: SubBatchId,
    pub payload_sha256: [u8; 32],
    pub newly_allocated_defs: Vec<SeriesDef>,
    pub all_batch_defs: Vec<SeriesDef>,
    pub samples: Vec<TimedSample>,
}

/// Persistent disk image of one storage node (`MemTabletEngine`, WAL frame records,
/// persistent `highest_cp_term_seen` fence, and durable M2 `BackfillSourceState` overrides).
pub struct PersistentNodeStorage<C: Clock> {
    pub engine: MemTabletEngine<C>,
    pub wal_records: BTreeMap<(TabletId, TabletSeq), PersistentWalRecord>,
    pub highest_cp_term_seen: u64,
    pub durable_source_state: BTreeMap<TabletId, BackfillSourceState>,
}

impl<C: Clock> PersistentNodeStorage<C> {
    pub fn new(clock: Arc<C>, ledger_config: RetryLedgerConfig) -> Result<Self> {
        Ok(Self {
            engine: MemTabletEngine::new(clock, ledger_config)?,
            wal_records: BTreeMap::new(),
            highest_cp_term_seen: 0,
            durable_source_state: BTreeMap::new(),
        })
    }

    pub fn prune_tablet_wal_records(&mut self, tablet_id: TabletId) {
        self.wal_records.retain(|&(tid, _), _| tid != tablet_id);
    }
}

#[derive(Clone, Debug)]
struct TabletRuntimeState {
    scope_group: ScopeGroupId,
    slot_range: SlotRange,
    lease: MonotonicReadLease,
    reorder_buffer: ReorderBuffer,
    /// Active secondary peer when this replica is `Primary`.
    secondary: Option<NodeId>,
    secondary_is_backfilling: bool,
    secondary_acked_seq: TabletSeq,
    secondary_visible_committed_seq: TabletSeq,
    /// Optional D5 `Learner` peer receiving snapshot + WAL tail stream.
    learner: Option<NodeId>,
    learner_acked_seq: TabletSeq,
    learner_snapshot_target_seq: Option<TabletSeq>,
    /// True once primary read lease has been explicitly revoked for planned D5 Step 4 cutover.
    paused_for_planned_cutover: bool,
    /// Uncommitted/unstreamed primary WAL frames keyed by `tablet_seq`.
    unacked_frames: BTreeMap<TabletSeq, PersistentWalRecord>,
    /// Secondary/Primary backfill source state override (M2).
    source_state_override: Option<BackfillSourceState>,
    preferred_donor: Option<NodeId>,
    donor_max_seq_hint: Option<TabletSeq>,
    in_flight_pull_id: Option<u64>,
    last_replicate_sent_at: Option<MonoInstant>,
    last_backfill_pull_at: Option<MonoInstant>,
}

impl TabletRuntimeState {
    fn new(
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        lease_config: LeaseTimingConfig,
        reorder_capacity: usize,
    ) -> Result<Self> {
        Ok(Self {
            scope_group,
            slot_range,
            lease: MonotonicReadLease::new(tablet_id, epoch, lease_config)?,
            reorder_buffer: ReorderBuffer::new(reorder_capacity),
            secondary: None,
            secondary_is_backfilling: false,
            secondary_acked_seq: TabletSeq::ZERO,
            secondary_visible_committed_seq: TabletSeq::ZERO,
            learner: None,
            learner_acked_seq: TabletSeq::ZERO,
            learner_snapshot_target_seq: None,
            paused_for_planned_cutover: false,
            unacked_frames: BTreeMap::new(),
            source_state_override: None,
            preferred_donor: None,
            donor_max_seq_hint: None,
            in_flight_pull_id: None,
            last_replicate_sent_at: None,
            last_backfill_pull_at: None,
        })
    }
}

#[derive(Clone, Debug)]
enum SubBatchWaitState {
    Resolved(TabletSubBatchAck),
    WaitingCommit {
        tablet_id: TabletId,
        scope_id: ScopeId,
        sub_batch_id: SubBatchId,
        epoch: Epoch,
        required_seq: TabletSeq,
        deduplicated_from_ledger: bool,
    },
}

#[derive(Clone, Debug)]
struct PendingRouterWrite {
    from: NodeId,
    request_id: u64,
    client_id: u64,
    slots: Vec<SubBatchWaitState>,
}

#[derive(Clone, Debug)]
struct PausedStrongRead {
    from: NodeId,
    req: StrongReadRequest,
    ticket: ReadExecutionTicket,
    series_defs: Vec<SeriesDef>,
    points: Vec<ResolvedSeriesPoint>,
}

/// Configuration for [`ReplicaNodeFsm`].
#[derive(Clone, Debug)]
pub struct ReplicaNodeConfig {
    pub lease_timing: LeaseTimingConfig,
    pub retry_ledger: RetryLedgerConfig,
    pub reorder_buffer_capacity: usize,
    pub slice_pull_batch_seqs: u64,
    pub replicate_retry_interval_ns: u64,
    pub backfill_pull_interval_ns: u64,
    /// Control-plane voter node IDs receiving 1s storage heartbeats.
    pub cp_voters: Vec<NodeId>,
}

impl Default for ReplicaNodeConfig {
    fn default() -> Self {
        Self {
            lease_timing: LeaseTimingConfig::default(),
            retry_ledger: RetryLedgerConfig::default(),
            reorder_buffer_capacity: DEFAULT_REORDER_BUFFER_CAPACITY,
            slice_pull_batch_seqs: DEFAULT_SLICE_PULL_BATCH_SEQS,
            replicate_retry_interval_ns: DEFAULT_REPLICATE_RETRY_INTERVAL_NS,
            backfill_pull_interval_ns: DEFAULT_BACKFILL_PULL_INTERVAL_NS,
            cp_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
        }
    }
}

/// Pure Sans-IO PacificA Storage Node state machine driving all tablets hosted on one `NodeId`.
pub struct ReplicaNodeFsm<C: Clock> {
    node_id: NodeId,
    clock: Arc<C>,
    config: ReplicaNodeConfig,
    storage: PersistentNodeStorage<C>,
    tablets: BTreeMap<TabletId, TabletRuntimeState>,
    cp_leader_hint: Option<NodeId>,
    next_heartbeat_seq: u64,
    last_heartbeat_sent_at: Option<MonoInstant>,
    pending_heartbeats: BTreeMap<u64, MonoInstant>,
    next_rpc_id: u64,
    next_pull_id: u64,
    pending_writes: VecDeque<PendingRouterWrite>,
    paused_reads: VecDeque<PausedStrongRead>,
    pause_slice_pulls: bool,
    stale_epoch_rejections: u64,
}

impl<C: Clock> ReplicaNodeFsm<C> {
    /// Creates a fresh storage node state machine with empty persistent storage.
    pub fn new(node_id: NodeId, clock: Arc<C>, config: ReplicaNodeConfig) -> Result<Self> {
        if !node_id.is_valid() {
            return Err(ContractError::InvalidArgument("node_id must be >= 1"));
        }
        config.lease_timing.validate()?;
        config.retry_ledger.validate()?;
        let storage = PersistentNodeStorage::new(Arc::clone(&clock), config.retry_ledger)?;
        Ok(Self {
            node_id,
            clock,
            config,
            storage,
            tablets: BTreeMap::new(),
            cp_leader_hint: None,
            next_heartbeat_seq: 1,
            last_heartbeat_sent_at: None,
            pending_heartbeats: BTreeMap::new(),
            next_rpc_id: 1,
            next_pull_id: 1,
            pending_writes: VecDeque::new(),
            paused_reads: VecDeque::new(),
            pause_slice_pulls: false,
            stale_epoch_rejections: 0,
        })
    }

    /// Test/simulation hook to pause background `PullLogicalSliceReq` emissions so tests can
    /// deterministically hold a replica in `Backfilling` state across failovers (M1, M2, DEF-1).
    pub fn set_pause_slice_pulls(&mut self, paused: bool) {
        self.pause_slice_pulls = paused;
    }

    /// Simulates a transient node crash & reboot: preserves [`PersistentNodeStorage`] (`MemTabletEngine`,
    /// persisted WAL frames, `highest_cp_term_seen`, and `durable_source_state`) while wiping all volatile
    /// memory (`MonotonicReadLease`, `ReorderBuffer`, paused reads, and in-flight RPC wait queues).
    pub fn crash_and_recover(&mut self, known_tablets: &[(TabletId, ScopeGroupId)]) -> Result<()> {
        self.tablets.clear();
        self.cp_leader_hint = None;
        self.next_heartbeat_seq = 1;
        self.last_heartbeat_sent_at = None;
        self.pending_heartbeats.clear();
        self.pending_writes.clear();
        self.paused_reads.clear();

        for &(tid, default_group) in known_tablets {
            let Ok(fence) = self.storage.engine.tablet_fence_state(tid).cloned() else {
                continue;
            };
            let cov = self.storage.engine.tablet_coverage(tid).ok().cloned();
            let scope_group = cov.as_ref().map_or(default_group, |c| c.scope_group);
            let mut rt = TabletRuntimeState::new(
                scope_group,
                tid,
                fence.slot_range,
                fence.installed_epoch,
                self.config.lease_timing,
                self.config.reorder_buffer_capacity,
            )?;

            // Restore durable M2 source state (e.g. `PermanentDataLossConfirmed` -> 410) & `preferred_donor`
            // so `< T_detect` transient reboots automatically resume slice pulls and preserve 410 semantics!
            let durable_override = self.storage.durable_source_state.get(&tid).copied();
            rt.source_state_override = durable_override;
            let effective_src =
                durable_override.or_else(|| cov.as_ref().map(|c| c.backfill_source()));
            if let Some(BackfillSourceState::PeerHealthy { source_node }) = effective_src {
                if source_node.is_valid() && source_node != self.node_id {
                    rt.preferred_donor = Some(source_node);
                }
            }

            // Recover uncommitted WAL tail `(committed_seq + 1)..=durable_seq` from persistent WAL journal.
            if fence.role == TabletRole::Primary && fence.durable_seq > fence.committed_seq {
                for seq_raw in (fence.committed_seq.0 + 1)..=fence.durable_seq.0 {
                    let seq = TabletSeq(seq_raw);
                    if let Some(rec) = self.storage.wal_records.get(&(tid, seq)) {
                        rt.unacked_frames.insert(seq, rec.clone());
                    }
                }
            }
            self.tablets.insert(tid, rt);
        }
        Ok(())
    }

    /// Simulates permanent disk destruction (`DiskLost` / M2): wipes persistent storage and volatile state.
    pub fn destroy_disk(&mut self) -> Result<()> {
        self.storage =
            PersistentNodeStorage::new(Arc::clone(&self.clock), self.config.retry_ledger)?;
        self.tablets.clear();
        self.cp_leader_hint = None;
        self.last_heartbeat_sent_at = None;
        self.pending_heartbeats.clear();
        self.pending_writes.clear();
        self.paused_reads.clear();
        Ok(())
    }

    #[inline]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }

    #[inline]
    pub fn clock(&self) -> &Arc<C> {
        &self.clock
    }

    #[inline]
    pub fn engine(&self) -> &MemTabletEngine<C> {
        &self.storage.engine
    }

    #[inline]
    pub fn engine_mut(&mut self) -> &mut MemTabletEngine<C> {
        &mut self.storage.engine
    }

    #[inline]
    pub const fn stale_epoch_rejections(&self) -> u64 {
        self.stale_epoch_rejections
    }

    #[inline]
    pub const fn highest_cp_term_seen(&self) -> u64 {
        self.storage.highest_cp_term_seen
    }

    /// Read-only audit accessor for a persisted WAL frame record on this node.
    pub fn persisted_wal_record(
        &self,
        tablet_id: TabletId,
        seq: TabletSeq,
    ) -> Option<&PersistentWalRecord> {
        self.storage.wal_records.get(&(tablet_id, seq))
    }

    pub fn reorder_buffer(&self, tablet_id: TabletId) -> Option<&ReorderBuffer> {
        self.tablets.get(&tablet_id).map(|t| &t.reorder_buffer)
    }

    pub fn paused_read_count(&self) -> usize {
        self.paused_reads.len()
    }

    /// Returns `true` iff this node currently holds an active, unrevoked, unexpired monotonic read lease
    /// as `Primary` for `tablet_id` according to its own local injected [`Clock`] (used by `Inv10` audit).
    pub fn has_valid_primary_read_lease(&self, tablet_id: TabletId) -> bool {
        let Ok(fence) = self.storage.engine.tablet_fence_state(tablet_id) else {
            return false;
        };
        if fence.role != TabletRole::Primary {
            return false;
        }
        let Some(rt) = self.tablets.get(&tablet_id) else {
            return false;
        };
        rt.lease
            .check_before_read(
                fence.installed_epoch,
                fence.committed_seq,
                None,
                self.clock.as_ref(),
            )
            .is_ok()
    }

    /// Bootstraps a genesis tablet replica (`Primary` or `Secondary` in `Epoch(1)`).
    pub fn bootstrap_genesis_tablet(
        &mut self,
        registration: TabletRegistration,
        peer: Option<NodeId>,
    ) -> Result<()> {
        let tid = registration.tablet_id;
        let scope_group = registration.scope_group;
        let slot_range = registration.slot_range;
        let epoch = registration.epoch;
        let is_primary = matches!(
            registration.enrollment,
            TabletEnrollment::Standard {
                role: TabletRole::Primary
            }
        );

        self.storage.engine.register_tablet(registration)?;
        let mut rt = TabletRuntimeState::new(
            scope_group,
            tid,
            slot_range,
            epoch,
            self.config.lease_timing,
            self.config.reorder_buffer_capacity,
        )?;
        if is_primary {
            rt.secondary = peer;
            rt.secondary_is_backfilling = false;
        } else {
            rt.preferred_donor = peer;
        }
        self.tablets.insert(tid, rt);
        Ok(())
    }

    /// Periodic sans-IO timer tick: emits 1s storage heartbeats, retransmits unacked replication
    /// frames, sends commit-watermark heartbeats, and drives background logical slice pulls.
    pub fn tick(&mut self, outbox: &mut Vec<WireEnvelope<PacificAMessage>>) {
        let now = self.clock.now();

        // 1. Periodic 1s heartbeat to control plane
        let should_heartbeat = self.last_heartbeat_sent_at.is_none_or(|last| {
            now.0.saturating_sub(last.0) >= self.config.lease_timing.heartbeat_interval_ns
        });
        if should_heartbeat {
            self.emit_heartbeat(outbox);
        }

        let tablet_ids: Vec<TabletId> = self.tablets.keys().copied().collect();
        for tid in tablet_ids {
            self.tick_tablet(tid, now, outbox);
        }
    }

    /// Immediately triggers a heartbeat emission (e.g., on startup or right after epoch promotion).
    pub fn emit_heartbeat(&mut self, outbox: &mut Vec<WireEnvelope<PacificAMessage>>) {
        // Capture local monotonic Instant BEFORE transmitting the heartbeat RPC (Contract §10.1 rule 2).
        let sent_at = self.clock.now();
        let hb_seq = self.next_heartbeat_seq;
        self.next_heartbeat_seq = self.next_heartbeat_seq.saturating_add(1);
        self.last_heartbeat_sent_at = Some(sent_at);
        self.pending_heartbeats.insert(hb_seq, sent_at);
        while self.pending_heartbeats.len() > 32 {
            self.pending_heartbeats.pop_first();
        }

        let mut reports = Vec::new();
        for (&tid, rt) in &self.tablets {
            let Ok(fence) = self.storage.engine.tablet_fence_state(tid) else {
                continue;
            };
            let Ok(cov) = self.storage.engine.tablet_coverage(tid) else {
                continue;
            };
            reports.push(ReplicaHeartbeatReport {
                scope_group: rt.scope_group,
                tablet_id: tid,
                role: fence.role,
                fenced_epoch: fence.fenced_epoch,
                installed_epoch: fence.installed_epoch,
                durable_seq: fence.durable_seq,
                committed_seq: fence.committed_seq,
                fully_caught_up: cov.is_fully_caught_up(),
                pending_seq_ranges: cov.pending_seq_ranges().to_vec(),
                pending_time_ranges: cov.pending_time_ranges().to_vec(),
                covered_time_ranges: cov.covered_time_ranges().to_vec(),
                max_local_by_slot: fence.max_local_by_slot.clone(),
                lineage: fence.lineage.clone(),
            });
        }

        let req = PacificAMessage::NodeHeartbeatReq(NodeHeartbeatRequest {
            heartbeat_seq: hb_seq,
            sent_at,
            tablets: reports,
        });

        // Send to all configured CP voters so both active and residual deposed CP leaders
        // are exercised across asymmetric network partitions without any external oracle.
        for &voter in &self.config.cp_voters {
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: voter,
                sent_at,
                message: req.clone(),
            });
        }
    }

    fn tick_tablet(
        &mut self,
        tid: TabletId,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let Ok(fence) = self.storage.engine.tablet_fence_state(tid).cloned() else {
            return;
        };
        let Ok(cov) = self.storage.engine.tablet_coverage(tid).cloned() else {
            return;
        };

        if fence.role == TabletRole::Primary {
            let need_retry = self
                .tablets
                .get(&tid)
                .and_then(|rt| rt.last_replicate_sent_at)
                .is_none_or(|last| {
                    now.0.saturating_sub(last.0) >= self.config.replicate_retry_interval_ns
                });
            if need_retry {
                self.flush_primary_replication_for_tablet(tid, outbox);
            }
        }

        // Background historical slice pull for Backfilling Secondary/Primary or D5 Learner snapshot
        if self.pause_slice_pulls {
            return;
        }
        let should_pull = self
            .tablets
            .get(&tid)
            .and_then(|rt| rt.last_backfill_pull_at)
            .is_none_or(|last| {
                now.0.saturating_sub(last.0) >= self.config.backfill_pull_interval_ns
            });
        if !should_pull {
            return;
        }

        let Some(rt) = self.tablets.get_mut(&tid) else {
            return;
        };

        // Case A: D5 Learner snapshot phase (`durable_seq < snapshot_target_seq`)
        if fence.role == TabletRole::Learner {
            if let Some(target_seq) = rt.learner_snapshot_target_seq {
                if fence.durable_seq < target_seq {
                    if let Some(donor) = rt.preferred_donor {
                        let start = TabletSeq(fence.durable_seq.0.saturating_add(1));
                        let end = target_seq.min(TabletSeq(
                            start
                                .0
                                .saturating_add(self.config.slice_pull_batch_seqs - 1),
                        ));
                        if let Ok(seq_range) = SeqRange::new(start, end) {
                            if let Ok(time_range) = TimeRange::inclusive(i64::MIN / 2, i64::MAX / 2)
                            {
                                let pull_id = self.next_pull_id;
                                self.next_pull_id = self.next_pull_id.saturating_add(1);
                                rt.in_flight_pull_id = Some(pull_id);
                                rt.last_backfill_pull_at = Some(now);
                                outbox.push(WireEnvelope {
                                    from: self.node_id,
                                    to: donor,
                                    sent_at: now,
                                    message: PacificAMessage::PullLogicalSliceReq {
                                        pull_id,
                                        is_learner_snapshot: true,
                                        selector: LogicalSliceSelector {
                                            scope_group: rt.scope_group,
                                            tablet_id: tid,
                                            slot_range: rt.slot_range,
                                            scope_filter: None,
                                            seq_range,
                                            time_range,
                                        },
                                    },
                                });
                            }
                        }
                    }
                }
            }
            return;
        }

        // Case B: Backfilling Secondary or M2 Promoted Primary pulling missing historical slices
        if matches!(fence.role, TabletRole::Secondary | TabletRole::Primary)
            && !cov.is_fully_caught_up()
        {
            if matches!(
                rt.source_state_override,
                Some(
                    BackfillSourceState::PeerTemporarilyOffline { .. }
                        | BackfillSourceState::PermanentDataLossConfirmed { .. }
                )
            ) {
                return;
            }
            let Some(donor) = rt.preferred_donor else {
                return;
            };
            if donor == self.node_id {
                return;
            }
            let Some(first_pending) = cov.pending_seq_ranges().first().copied() else {
                return;
            };
            let mut end = if cov.pending_time_ranges().is_empty() {
                first_pending.end_inclusive.min(TabletSeq(
                    first_pending
                        .start
                        .0
                        .saturating_add(self.config.slice_pull_batch_seqs - 1),
                ))
            } else {
                // Pull the complete `first_pending` sequence span whenever `pending_time_ranges`
                // is tracking bounded historical timestamps so `install_backfill_slice` never
                // clears `pending_time_ranges` before all sequences in `first_pending` are durable!
                first_pending.end_inclusive
            };
            if let Some(hint) = rt.donor_max_seq_hint {
                if hint < first_pending.start
                    || (!cov.pending_time_ranges().is_empty() && hint < first_pending.end_inclusive)
                {
                    return;
                }
                end = end.min(hint);
            }
            if let Ok(seq_range) = SeqRange::new(first_pending.start, end) {
                if let Ok(time_range) = TimeRange::inclusive(i64::MIN / 2, i64::MAX / 2) {
                    let pull_id = self.next_pull_id;
                    self.next_pull_id = self.next_pull_id.saturating_add(1);
                    rt.in_flight_pull_id = Some(pull_id);
                    rt.last_backfill_pull_at = Some(now);
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: donor,
                        sent_at: now,
                        message: PacificAMessage::PullLogicalSliceReq {
                            pull_id,
                            is_learner_snapshot: false,
                            selector: LogicalSliceSelector {
                                scope_group: rt.scope_group,
                                tablet_id: tid,
                                slot_range: rt.slot_range,
                                scope_filter: None,
                                seq_range,
                                time_range,
                            },
                        },
                    });
                }
            }
        }
    }

    /// Resumes all paused two-phase strong reads (`FinishStrongRead`), running `check_before_return`
    /// against the current local monotonic clock and revocation state (D3, H1, Mut5).
    pub fn resume_paused_reads(&mut self, outbox: &mut Vec<WireEnvelope<PacificAMessage>>) {
        while let Some(paused) = self.paused_reads.pop_front() {
            let resp = self.finish_primary_strong_read(
                paused.req,
                paused.ticket,
                paused.series_defs,
                paused.points,
            );
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: paused.from,
                sent_at: self.clock.now(),
                message: PacificAMessage::StrongReadResp(resp),
            });
        }
    }

    /// Handles one inbound `WireEnvelope<PacificAMessage>`, appending any outbound responses/RPCs to `outbox`.
    pub fn handle_message(
        &mut self,
        envelope: WireEnvelope<PacificAMessage>,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let sender = envelope.from;
        match envelope.message {
            PacificAMessage::RouterWriteReq(req) => {
                self.handle_router_write_req(sender, req, outbox);
            }
            PacificAMessage::StrongReadReq(req) => {
                self.handle_strong_read_req(sender, req, outbox);
            }
            PacificAMessage::ReplicateBatch { rpc_id, batch } => {
                self.handle_replicate_batch(sender, rpc_id, batch, outbox);
            }
            PacificAMessage::ReplicateBatchAck { rpc_id, outcome } => {
                self.handle_replicate_batch_ack(sender, rpc_id, outcome, outbox);
            }
            PacificAMessage::CommitWatermarkHeartbeat {
                tablet_id,
                epoch,
                committed_seq,
            } => {
                self.handle_commit_watermark_heartbeat(tablet_id, epoch, committed_seq, outbox);
            }
            PacificAMessage::PullLogicalSliceReq {
                pull_id,
                is_learner_snapshot,
                selector,
            } => {
                self.handle_pull_slice_req(sender, pull_id, is_learner_snapshot, selector, outbox);
            }
            PacificAMessage::PullLogicalSliceResp {
                pull_id,
                tablet_id,
                is_learner_snapshot,
                result,
            } => {
                self.handle_pull_slice_resp(
                    sender,
                    pull_id,
                    tablet_id,
                    is_learner_snapshot,
                    result,
                    outbox,
                );
            }
            PacificAMessage::NodeHeartbeatResp(resp) => {
                self.handle_heartbeat_resp(sender, resp);
            }
            PacificAMessage::ControlFenceReq {
                command_id,
                cp_term,
                tablet_id,
                min_epoch,
            } => {
                let result = match self.check_and_observe_cp_term(sender, cp_term) {
                    Ok(()) => self.execute_fence_tablet(tablet_id, min_epoch, outbox),
                    Err(err) => Err(err),
                };
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: self.clock.now(),
                    message: PacificAMessage::ControlFenceResp {
                        command_id,
                        tablet_id,
                        result,
                    },
                });
            }
            PacificAMessage::ControlPromotePrimaryReq {
                command_id,
                cp_term,
                tablet_id,
                new_epoch,
                secondary,
                secondary_is_backfilling,
            } => {
                let term_ok = self.check_and_observe_cp_term(sender, cp_term);
                let result = match term_ok {
                    Ok(()) => self.execute_promote_primary(
                        tablet_id,
                        new_epoch,
                        secondary,
                        secondary_is_backfilling,
                        outbox,
                    ),
                    Err(err) => Err(err),
                };
                let ok_promoted = result.is_ok();
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: self.clock.now(),
                    message: PacificAMessage::ControlPromotePrimaryResp {
                        command_id,
                        tablet_id,
                        new_epoch,
                        result,
                    },
                });
                if ok_promoted {
                    self.emit_heartbeat(outbox);
                }
            }
            PacificAMessage::ControlReconfigureIncumbentReq {
                command_id,
                cp_term,
                tablet_id,
                new_epoch,
                expected_role,
                peer,
                peer_is_backfilling,
                learner,
            } => {
                let term_ok = self.check_and_observe_cp_term(sender, cp_term);
                let result = match term_ok {
                    Ok(()) => self.execute_reconfigure_incumbent(
                        tablet_id,
                        new_epoch,
                        expected_role,
                        peer,
                        peer_is_backfilling,
                        learner,
                        outbox,
                    ),
                    Err(err) => Err(err),
                };
                let ok_reconf = result.is_ok();
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: self.clock.now(),
                    message: PacificAMessage::ControlReconfigureIncumbentResp {
                        command_id,
                        tablet_id,
                        new_epoch,
                        result,
                    },
                });
                if ok_reconf {
                    self.emit_heartbeat(outbox);
                }
            }
            PacificAMessage::ControlAttachPeerNotice {
                cp_term,
                tablet_id,
                epoch,
                secondary,
                secondary_is_backfilling,
                learner,
                learner_snapshot_cut,
            } => {
                if self.check_and_observe_cp_term(sender, cp_term).is_ok() {
                    self.handle_attach_peer_notice(
                        tablet_id,
                        epoch,
                        secondary,
                        secondary_is_backfilling,
                        learner,
                        learner_snapshot_cut,
                        outbox,
                    );
                }
            }
            PacificAMessage::ControlEnrollReplicaReq {
                command_id,
                cp_term,
                registration,
                portable_retry_ledger,
                primary_node,
                preferred_donor,
                initial_source_state,
            } => {
                let tid = registration.tablet_id;
                let ep = registration.epoch;
                let result = match self.check_and_observe_cp_term(sender, cp_term) {
                    Ok(()) => self.execute_enroll_replica(
                        registration,
                        &portable_retry_ledger,
                        primary_node,
                        preferred_donor,
                        initial_source_state,
                        outbox,
                    ),
                    Err(err) => Err(err),
                };
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: self.clock.now(),
                    message: PacificAMessage::ControlEnrollReplicaResp {
                        command_id,
                        tablet_id: tid,
                        epoch: ep,
                        result,
                    },
                });
            }
            PacificAMessage::ControlPromoteLearnerReq {
                command_id,
                cp_term,
                tablet_id,
                learner_epoch,
                promote_to_primary_epoch,
                secondary,
                secondary_is_backfilling,
            } => {
                let final_epoch = promote_to_primary_epoch.unwrap_or(learner_epoch);
                let result = match self.check_and_observe_cp_term(sender, cp_term) {
                    Ok(()) => self.execute_promote_learner(
                        tablet_id,
                        learner_epoch,
                        promote_to_primary_epoch,
                        secondary,
                        secondary_is_backfilling,
                        outbox,
                    ),
                    Err(err) => Err(err),
                };
                let ok_promoted = result.is_ok();
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: self.clock.now(),
                    message: PacificAMessage::ControlPromoteLearnerResp {
                        command_id,
                        tablet_id,
                        final_epoch,
                        result,
                    },
                });
                if ok_promoted {
                    self.emit_heartbeat(outbox);
                }
            }
            PacificAMessage::ControlRevokeLeaseReq {
                command_id,
                cp_term,
                tablet_id,
                target_epoch,
                revoke_read_lease,
            } => {
                if self.check_and_observe_cp_term(sender, cp_term).is_err() {
                    return;
                }
                let (cur_installed_ep, frozen_durable_seq, frozen_committed_seq) = self
                    .storage
                    .engine
                    .tablet_fence_state(tablet_id)
                    .map_or((Epoch::ZERO, TabletSeq::ZERO, TabletSeq::ZERO), |f| {
                        (f.installed_epoch, f.durable_seq, f.committed_seq)
                    });
                let mut ack_opt = None;
                if let Some(rt) = self.tablets.get_mut(&tablet_id) {
                    // PAC-DEF-3: Only pause writes when `installed_epoch == target_epoch`; never
                    // pause a newly promoted higher-epoch Primary due to an out-of-order request!
                    if cur_installed_ep == target_epoch {
                        rt.paused_for_planned_cutover = true;
                    }
                    let ack = if revoke_read_lease && target_epoch.is_nonzero() {
                        rt.lease.revoke(target_epoch)
                    } else {
                        hourwing_tablet_contract::RevokeLeaseAck {
                            tablet_id,
                            revoked_up_to_epoch: Epoch::ZERO,
                        }
                    };
                    if cur_installed_ep <= target_epoch {
                        ack_opt = Some(ack);
                    }
                }
                if let Some(ack) = ack_opt {
                    self.flush_primary_replication_for_tablet(tablet_id, outbox);
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: sender,
                        sent_at: self.clock.now(),
                        message: PacificAMessage::ControlRevokeLeaseResp {
                            command_id,
                            ack,
                            frozen_durable_seq,
                            frozen_committed_seq,
                        },
                    });
                    self.emit_heartbeat(outbox);
                }
            }
            PacificAMessage::ControlRejoinDispositionReq {
                command_id,
                cp_term,
                tablet_id,
                min_epoch,
                max_target_epoch,
                disposition,
            } => {
                let result = match self.check_and_observe_cp_term(sender, cp_term) {
                    Ok(()) => self.execute_rejoin_disposition(
                        tablet_id,
                        min_epoch,
                        max_target_epoch,
                        disposition,
                        outbox,
                    ),
                    Err(err) => Err(err),
                };
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: self.clock.now(),
                    message: PacificAMessage::ControlRejoinDispositionResp {
                        command_id,
                        tablet_id,
                        result,
                    },
                });
            }
            PacificAMessage::ControlDropReplicaReq {
                command_id,
                cp_term,
                tablet_id,
                max_target_epoch,
            } => {
                let result = match self.check_and_observe_cp_term(sender, cp_term) {
                    Ok(()) => self.execute_drop_replica(tablet_id, max_target_epoch, outbox),
                    Err(err) => Err(err),
                };
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: self.clock.now(),
                    message: PacificAMessage::ControlDropReplicaResp {
                        command_id,
                        tablet_id,
                        result,
                    },
                });
            }
            PacificAMessage::ControlUpdateBackfillSource {
                cp_term,
                tablet_id,
                source_state,
                preferred_donor,
            } => {
                if self.check_and_observe_cp_term(sender, cp_term).is_ok() {
                    if matches!(source_state, BackfillSourceState::NoneNeeded) {
                        self.storage.durable_source_state.remove(&tablet_id);
                    } else {
                        self.storage
                            .durable_source_state
                            .insert(tablet_id, source_state);
                    }
                    if let Some(rt) = self.tablets.get_mut(&tablet_id) {
                        rt.source_state_override = Some(source_state);
                        rt.preferred_donor = preferred_donor;
                        rt.donor_max_seq_hint = None;
                    }
                }
            }
            // Responses consumed by clients / control plane if routed separately
            PacificAMessage::RouterWriteResp(_)
            | PacificAMessage::StrongReadResp(_)
            | PacificAMessage::CpQuorumPing { .. }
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
            | PacificAMessage::ControlDropReplicaResp { .. } => {}
        }
    }

    fn check_and_observe_cp_term(&mut self, cp_sender: NodeId, cp_term: u64) -> Result<()> {
        if cp_term < self.storage.highest_cp_term_seen {
            self.stale_epoch_rejections = self.stale_epoch_rejections.saturating_add(1);
            return Err(ContractError::InvalidArgument(
                "stale control-plane cp_term rejected by persistent storage fence",
            ));
        }
        self.storage.highest_cp_term_seen = cp_term;
        self.cp_leader_hint = Some(cp_sender);
        Ok(())
    }

    fn handle_router_write_req(
        &mut self,
        sender: NodeId,
        req: RouterWriteRequest,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        if req.sub_batches.is_empty() {
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: sender,
                sent_at: self.clock.now(),
                message: PacificAMessage::RouterWriteResp(RouterWriteResponse {
                    request_id: req.request_id,
                    client_id: req.client_id,
                    overall_status: STATUS_WRITE_COMMITTED_NO_CONTENT,
                    results: Vec::new(),
                }),
            });
            return;
        }

        let mut slots: Vec<Option<SubBatchWaitState>> = vec![None; req.sub_batches.len()];
        let mut submit_indices: Vec<usize> = Vec::new();
        let mut submit_batches: Vec<TabletWriteSubBatch> = Vec::new();
        let mut prepared_meta: Vec<Option<PersistentWalRecord>> = Vec::new();

        // Track next_seq per tablet across multiple sub-batches targeting the same tablet in one RPC.
        let mut next_seq_cursor: BTreeMap<TabletId, TabletSeq> = BTreeMap::new();

        for (idx, sub) in req.sub_batches.into_iter().enumerate() {
            match self.prepare_single_sub_batch(sub, &mut next_seq_cursor) {
                PrepareOutcome::ImmediateAck(ack) => {
                    if matches!(ack.error, Some(ContractError::StaleEpoch { .. })) {
                        self.stale_epoch_rejections = self.stale_epoch_rejections.saturating_add(1);
                    }
                    slots[idx] = Some(SubBatchWaitState::Resolved(ack));
                }
                PrepareOutcome::InFlightDuplicate(wait) => {
                    slots[idx] = Some(wait);
                }
                PrepareOutcome::SubmitToEngine {
                    write_sub,
                    wal_record,
                } => {
                    submit_indices.push(idx);
                    submit_batches.push(write_sub);
                    prepared_meta.push(wal_record);
                }
            }
        }

        let mut touched_tablets = Vec::new();
        if !submit_batches.is_empty() {
            let outcome = self.storage.engine.submit_node_write_batch(NodeWriteBatch {
                sub_batches: submit_batches,
            });
            let _ = self.storage.engine.sim_step_group_commit();

            for ((slot_idx, res), maybe_rec) in submit_indices
                .into_iter()
                .zip(outcome.results)
                .zip(prepared_meta)
            {
                match res {
                    Ok(ack) => {
                        let tid = ack.tablet_id;
                        let committed_now = self
                            .storage
                            .engine
                            .tablet_fence_state(tid)
                            .map_or(TabletSeq::ZERO, |f| f.committed_seq);
                        let (scope_id, sub_batch_id) = maybe_rec
                            .as_ref()
                            .map_or((ScopeId::DEFAULT, SubBatchId(0)), |r| {
                                (r.scope_id, r.sub_batch_id)
                            });

                        if ack.deduplicated_from_ledger {
                            if ack.receipt.tablet_seq <= committed_now {
                                slots[slot_idx] =
                                    Some(SubBatchWaitState::Resolved(TabletSubBatchAck {
                                        tablet_id: tid,
                                        scope_id,
                                        sub_batch_id,
                                        status_code: STATUS_WRITE_COMMITTED_NO_CONTENT,
                                        receipt: Some(ack.receipt),
                                        deduplicated_from_ledger: true,
                                        error: None,
                                    }));
                            } else {
                                slots[slot_idx] = Some(SubBatchWaitState::WaitingCommit {
                                    tablet_id: tid,
                                    scope_id,
                                    sub_batch_id,
                                    epoch: ack.receipt.epoch,
                                    required_seq: ack.receipt.tablet_seq,
                                    deduplicated_from_ledger: true,
                                });
                            }
                        } else if let Some(mut rec) = maybe_rec {
                            rec.tablet_seq = ack.receipt.tablet_seq;
                            for s in &mut rec.samples {
                                s.origin.tablet_seq = ack.receipt.tablet_seq.0;
                            }
                            for d in &mut rec.newly_allocated_defs {
                                d.first_origin.tablet_seq = ack.receipt.tablet_seq.0;
                            }
                            self.storage
                                .wal_records
                                .insert((tid, ack.receipt.tablet_seq), rec.clone());
                            if let Some(rt) = self.tablets.get_mut(&tid) {
                                rt.unacked_frames.insert(ack.receipt.tablet_seq, rec);
                            }
                            if !touched_tablets.contains(&tid) {
                                touched_tablets.push(tid);
                            }
                            slots[slot_idx] = Some(SubBatchWaitState::WaitingCommit {
                                tablet_id: tid,
                                scope_id,
                                sub_batch_id,
                                epoch: ack.receipt.epoch,
                                required_seq: ack.receipt.tablet_seq,
                                deduplicated_from_ledger: false,
                            });
                        }
                    }
                    Err(err) => {
                        if matches!(err, ContractError::StaleEpoch { .. }) {
                            self.stale_epoch_rejections =
                                self.stale_epoch_rejections.saturating_add(1);
                        }
                        let (tid, scope_id, sub_batch_id) = maybe_rec
                            .as_ref()
                            .map_or((TabletId::INVALID, ScopeId::DEFAULT, SubBatchId(0)), |r| {
                                (r.tablet_id, r.scope_id, r.sub_batch_id)
                            });
                        slots[slot_idx] = Some(SubBatchWaitState::Resolved(TabletSubBatchAck {
                            tablet_id: tid,
                            scope_id,
                            sub_batch_id,
                            status_code: status_for_contract_error(&err),
                            receipt: None,
                            deduplicated_from_ledger: false,
                            error: Some(err),
                        }));
                    }
                }
            }
        }

        let resolved_slots: Vec<SubBatchWaitState> = slots
            .into_iter()
            .map(|s| {
                s.unwrap_or(SubBatchWaitState::Resolved(TabletSubBatchAck {
                    tablet_id: TabletId::INVALID,
                    scope_id: ScopeId::DEFAULT,
                    sub_batch_id: SubBatchId(0),
                    status_code: STATUS_SERVICE_UNAVAILABLE,
                    receipt: None,
                    deduplicated_from_ledger: false,
                    error: Some(ContractError::InvalidArgument("missing sub-batch state")),
                }))
            })
            .collect();

        self.pending_writes.push_back(PendingRouterWrite {
            from: sender,
            request_id: req.request_id,
            client_id: req.client_id,
            slots: resolved_slots,
        });

        for tid in touched_tablets {
            self.flush_primary_replication_for_tablet(tid, outbox);
        }
        self.drain_ready_client_writes(outbox);
    }

    fn prepare_single_sub_batch(
        &mut self,
        sub: ClientTabletSubBatch,
        next_seq_cursor: &mut BTreeMap<TabletId, TabletSeq>,
    ) -> PrepareOutcome {
        let tid = sub.tablet_id;
        let scope_id = sub.scope_id;
        let sub_batch_id = sub.sub_batch_id;

        let fence = match self.storage.engine.tablet_fence_state(tid) {
            Ok(f) => f.clone(),
            Err(err) => {
                return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                    tablet_id: tid,
                    scope_id,
                    sub_batch_id,
                    status_code: status_for_contract_error(&err),
                    receipt: None,
                    deduplicated_from_ledger: false,
                    error: Some(err),
                });
            }
        };

        if let Err(err) = fence.check_epoch(sub.epoch) {
            return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                tablet_id: tid,
                scope_id,
                sub_batch_id,
                status_code: status_for_contract_error(&err),
                receipt: None,
                deduplicated_from_ledger: false,
                error: Some(err),
            });
        }

        if fence.role != TabletRole::Primary || sub.epoch != fence.installed_epoch {
            let err = ContractError::RoleMismatch {
                tablet_id: tid,
                expected: TabletRole::Primary.as_str(),
                actual: fence.role.as_str(),
            };
            return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                tablet_id: tid,
                scope_id,
                sub_batch_id,
                status_code: status_for_contract_error(&err),
                receipt: None,
                deduplicated_from_ledger: false,
                error: Some(err),
            });
        }

        if self
            .tablets
            .get(&tid)
            .is_some_and(|rt| rt.paused_for_planned_cutover)
        {
            let err = ContractError::LeaseRevoked {
                tablet_id: tid,
                revoked_epoch: sub.epoch,
            };
            return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                tablet_id: tid,
                scope_id,
                sub_batch_id,
                status_code: status_for_contract_error(&err),
                receipt: None,
                deduplicated_from_ledger: false,
                error: Some(err),
            });
        }

        let expected_sha = compute_sub_batch_payload_sha256(tid, scope_id, &sub.series);
        if expected_sha != sub.payload_sha256 {
            let err = ContractError::CorruptFormat("client sub-batch payload_sha256 mismatch");
            return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                tablet_id: tid,
                scope_id,
                sub_batch_id,
                status_code: status_for_contract_error(&err),
                receipt: None,
                deduplicated_from_ledger: false,
                error: Some(err),
            });
        }

        // 1. Check in-flight uncommitted WAL tail on this primary (`seq > committed_seq`).
        if let Some(rt) = self.tablets.get(&tid) {
            if let Some(existing) = rt.unacked_frames.values().find(|r| {
                r.tablet_seq > fence.committed_seq
                    && r.scope_id == scope_id
                    && r.sub_batch_id == sub_batch_id
            }) {
                if existing.payload_sha256 == sub.payload_sha256 {
                    return PrepareOutcome::InFlightDuplicate(SubBatchWaitState::WaitingCommit {
                        tablet_id: tid,
                        scope_id,
                        sub_batch_id,
                        epoch: sub.epoch,
                        required_seq: existing.tablet_seq,
                        deduplicated_from_ledger: true,
                    });
                }
                let err = ContractError::PayloadDigestMismatch(Box::new(
                    hourwing_tablet_contract::PayloadDigestMismatchError {
                        scope_id,
                        sub_batch_id,
                        expected_sha256: existing.payload_sha256,
                        actual_sha256: sub.payload_sha256,
                    },
                ));
                return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                    tablet_id: tid,
                    scope_id,
                    sub_batch_id,
                    status_code: status_for_contract_error(&err),
                    receipt: None,
                    deduplicated_from_ledger: false,
                    error: Some(err),
                });
            }
        }

        // 2. Check committed active RetryLedger BEFORE allocating any SeriesId so duplicate
        // retries or PayloadDigestMismatch errors never bump `max_local_id`.
        if let Ok(active_ledger) = self.storage.engine.export_portable_retry_ledger(tid) {
            let target_key = RetryLedgerKey::new(scope_id, sub_batch_id);
            if active_ledger.iter().any(|e| e.key == target_key) {
                return PrepareOutcome::SubmitToEngine {
                    write_sub: TabletWriteSubBatch {
                        tablet_id: tid,
                        epoch: sub.epoch,
                        scope_id,
                        sub_batch_id,
                        payload_sha256: sub.payload_sha256,
                        series_defs: Vec::new(),
                        samples: Vec::new(),
                        exemplars: Vec::new(),
                    },
                    wal_record: Some(PersistentWalRecord {
                        tablet_id: tid,
                        tablet_seq: TabletSeq::ZERO,
                        origin_epoch: sub.epoch,
                        scope_id,
                        sub_batch_id,
                        payload_sha256: sub.payload_sha256,
                        newly_allocated_defs: Vec::new(),
                        all_batch_defs: Vec::new(),
                        samples: Vec::new(),
                    }),
                };
            }
        }

        // 3. Validate all series labels & slots up front before mutating allocator.
        for item in &sub.series {
            if !fence.slot_range.contains(item.slot) {
                let err = ContractError::SlotOutOfRange {
                    slot: item.slot,
                    expected: fence.slot_range,
                };
                return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                    tablet_id: tid,
                    scope_id,
                    sub_batch_id,
                    status_code: status_for_contract_error(&err),
                    receipt: None,
                    deduplicated_from_ledger: false,
                    error: Some(err),
                });
            }
            if let Err(err) = validate_canonical_labels(&item.canonical_labels) {
                return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                    tablet_id: tid,
                    scope_id,
                    sub_batch_id,
                    status_code: status_for_contract_error(&err),
                    receipt: None,
                    deduplicated_from_ledger: false,
                    error: Some(err),
                });
            }
        }

        let base_seq = next_seq_cursor
            .get(&tid)
            .copied()
            .unwrap_or(fence.durable_seq);
        let tentative_seq = TabletSeq(base_seq.0.saturating_add(1));

        let mut newly_allocated_defs = Vec::new();
        let mut all_defs_by_id = BTreeMap::new();
        let mut raw_samples = Vec::new();
        let mut timed_samples = Vec::new();
        let mut ordinals = SubBatchOrdinals::with_capacity(0);

        for item in sub.series {
            let alloc_origin = OriginSeq::new(sub.epoch, tentative_seq, 0);
            let (def, newly_allocated) = match self.storage.engine.allocate_series(
                tid,
                scope_id,
                item.slot,
                item.canonical_labels,
                alloc_origin,
            ) {
                Ok(pair) => pair,
                Err(err) => {
                    return PrepareOutcome::ImmediateAck(TabletSubBatchAck {
                        tablet_id: tid,
                        scope_id,
                        sub_batch_id,
                        status_code: status_for_contract_error(&err),
                        receipt: None,
                        deduplicated_from_ledger: false,
                        error: Some(err),
                    });
                }
            };
            if newly_allocated {
                newly_allocated_defs.push(def.clone());
            }
            all_defs_by_id
                .entry(def.series_id)
                .or_insert_with(|| def.clone());

            for (ts, val) in item.samples {
                raw_samples.push((def.series_id, ts, val.clone()));
                timed_samples.push(TimedSample {
                    series_id: def.series_id,
                    timestamp_ms: ts,
                    start_timestamp_ms: 0,
                    value: val,
                    origin: OriginSeq::new(
                        sub.epoch,
                        tentative_seq,
                        ordinals.assign(def.series_id, ts),
                    ),
                });
            }
        }

        next_seq_cursor.insert(tid, tentative_seq);
        let all_batch_defs: Vec<SeriesDef> = all_defs_by_id.into_values().collect();

        PrepareOutcome::SubmitToEngine {
            write_sub: TabletWriteSubBatch {
                tablet_id: tid,
                epoch: sub.epoch,
                scope_id,
                sub_batch_id,
                payload_sha256: sub.payload_sha256,
                series_defs: newly_allocated_defs.clone(),
                samples: raw_samples,
                exemplars: Vec::new(),
            },
            wal_record: Some(PersistentWalRecord {
                tablet_id: tid,
                tablet_seq: tentative_seq,
                origin_epoch: sub.epoch,
                scope_id,
                sub_batch_id,
                payload_sha256: sub.payload_sha256,
                newly_allocated_defs,
                all_batch_defs,
                samples: timed_samples,
            }),
        }
    }

    fn flush_primary_replication_for_tablet(
        &mut self,
        tid: TabletId,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let Ok(fence) = self.storage.engine.tablet_fence_state(tid).cloned() else {
            return;
        };
        if fence.role != TabletRole::Primary {
            return;
        }
        let now = self.clock.now();
        let Some(rt) = self.tablets.get_mut(&tid) else {
            return;
        };
        rt.last_replicate_sent_at = Some(now);

        // 1. Replicate to active Secondary
        if let Some(sec_node) = rt.secondary {
            let attach_all_defs = rt.secondary_is_backfilling;
            let mut frames = Vec::new();
            for (&seq, rec) in rt
                .unacked_frames
                .range(TabletSeq(rt.secondary_acked_seq.0.saturating_add(1))..)
                .take(32)
            {
                let inline_series_defs = if attach_all_defs {
                    rec.all_batch_defs.clone()
                } else {
                    rec.newly_allocated_defs.clone()
                };
                frames.push(TabletReplicateFrame {
                    tablet_id: tid,
                    epoch: fence.installed_epoch,
                    tablet_seq: seq,
                    scope_id: rec.scope_id,
                    sub_batch_id: rec.sub_batch_id,
                    payload_sha256: rec.payload_sha256,
                    inline_series_defs,
                    samples: rec.samples.clone(),
                    exemplars: Vec::new(),
                    piggybacked_committed_seq: fence.committed_seq,
                });
            }

            if !frames.is_empty() {
                let rpc_id = self.next_rpc_id;
                self.next_rpc_id = self.next_rpc_id.saturating_add(1);
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sec_node,
                    sent_at: now,
                    message: PacificAMessage::ReplicateBatch {
                        rpc_id,
                        batch: NodeReplicateBatch { frames },
                    },
                });
            } else if rt.secondary_visible_committed_seq < fence.committed_seq {
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sec_node,
                    sent_at: now,
                    message: PacificAMessage::CommitWatermarkHeartbeat {
                        tablet_id: tid,
                        epoch: fence.installed_epoch,
                        committed_seq: fence.committed_seq,
                    },
                });
            }
        }

        // 2. Stream WAL tail to D5 Learner once snapshot cut has been reached
        let Some(rt2) = self.tablets.get(&tid) else {
            return;
        };
        if let (Some(learner_node), Some(snap_target)) =
            (rt2.learner, rt2.learner_snapshot_target_seq)
        {
            if rt2.learner_acked_seq >= snap_target && rt2.learner_acked_seq < fence.durable_seq {
                let next_needed = TabletSeq(rt2.learner_acked_seq.0.saturating_add(1));
                if !rt2.unacked_frames.contains_key(&next_needed)
                    && fence.committed_seq >= next_needed
                {
                    // Self-healing fallback: if frames were committed & pruned before AttachPeerNotice
                    // arrived, inform Learner to advance its snapshot pull target to `fence.committed_seq`.
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: learner_node,
                        sent_at: now,
                        message: PacificAMessage::CommitWatermarkHeartbeat {
                            tablet_id: tid,
                            epoch: fence.installed_epoch,
                            committed_seq: fence.committed_seq,
                        },
                    });
                } else {
                    let mut l_frames = Vec::new();
                    for (&seq, rec) in rt2.unacked_frames.range(next_needed..).take(32) {
                        l_frames.push(TabletReplicateFrame {
                            tablet_id: tid,
                            epoch: fence.installed_epoch,
                            tablet_seq: seq,
                            scope_id: rec.scope_id,
                            sub_batch_id: rec.sub_batch_id,
                            payload_sha256: rec.payload_sha256,
                            inline_series_defs: rec.all_batch_defs.clone(),
                            samples: rec.samples.clone(),
                            exemplars: Vec::new(),
                            piggybacked_committed_seq: fence.committed_seq,
                        });
                    }
                    if !l_frames.is_empty() {
                        let rpc_id = self.next_rpc_id;
                        self.next_rpc_id = self.next_rpc_id.saturating_add(1);
                        outbox.push(WireEnvelope {
                            from: self.node_id,
                            to: learner_node,
                            sent_at: now,
                            message: PacificAMessage::ReplicateBatch {
                                rpc_id,
                                batch: NodeReplicateBatch { frames: l_frames },
                            },
                        });
                    }
                }
            }
        }
    }

    fn handle_replicate_batch(
        &mut self,
        sender: NodeId,
        rpc_id: u64,
        batch: NodeReplicateBatch,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let mut results = Vec::with_capacity(batch.frames.len());
        let mut wal_sync_ops = 0u64;

        for frame in batch.frames {
            let tid = frame.tablet_id;
            let frame_epoch = frame.epoch;
            let frame_seq = frame.tablet_seq;
            let piggybacked = frame.piggybacked_committed_seq;

            let fence = match self.storage.engine.tablet_fence_state(tid) {
                Ok(f) => f.clone(),
                Err(err) => {
                    results.push(Err(err));
                    continue;
                }
            };

            if let Err(err) = fence.check_epoch(frame_epoch) {
                self.stale_epoch_rejections = self.stale_epoch_rejections.saturating_add(1);
                results.push(Err(err));
                continue;
            }
            if !matches!(fence.role, TabletRole::Secondary | TabletRole::Learner)
                || frame_epoch != fence.installed_epoch
            {
                results.push(Err(ContractError::RoleMismatch {
                    tablet_id: tid,
                    expected: "Secondary|Learner",
                    actual: fence.role.as_str(),
                }));
                continue;
            }

            if frame_seq <= fence.durable_seq {
                // Already durable: advance committed watermark monotonically and ACK current durable_seq.
                let vis = self
                    .storage
                    .engine
                    .advance_committed_seq(tid, frame_epoch, piggybacked)
                    .unwrap_or(fence.committed_seq);
                results.push(Ok(TabletReplicateAck {
                    tablet_id: tid,
                    epoch: frame_epoch,
                    durable_seq: fence.durable_seq,
                    visible_committed_seq: vis,
                }));
                continue;
            }

            let expected_next = TabletSeq(fence.durable_seq.0.saturating_add(1));
            if frame_seq > expected_next {
                // M3 Out-of-Order Buffering: buffer in ReorderBuffer, never append out of order!
                if let Some(rt) = self.tablets.get_mut(&tid) {
                    rt.reorder_buffer.insert(frame);
                }
                let vis = self
                    .storage
                    .engine
                    .advance_committed_seq(tid, frame_epoch, piggybacked)
                    .unwrap_or(fence.committed_seq);
                results.push(Ok(TabletReplicateAck {
                    tablet_id: tid,
                    epoch: frame_epoch,
                    durable_seq: fence.durable_seq,
                    visible_committed_seq: vis,
                }));
                continue;
            }

            // Contiguous `frame_seq == durable_seq + 1`: drain any consecutive buffered frames too!
            let mut to_apply = vec![frame];
            if let Some(rt) = self.tablets.get_mut(&tid) {
                let drained = rt
                    .reorder_buffer
                    .drain_contiguous(TabletSeq(expected_next.0.saturating_add(1)), frame_epoch);
                to_apply.extend(drained);
            }

            // Also persist WAL records locally so if this Secondary later promotes to Primary with
            // an uncommitted tail `(committed_seq + 1)..=durable_seq`, it has the exact WAL records.
            let wal_copies: Vec<PersistentWalRecord> = to_apply
                .iter()
                .map(|f| {
                    let origin_ep = f.samples.first().map_or(f.epoch, |s| Epoch(s.origin.epoch));
                    PersistentWalRecord {
                        tablet_id: f.tablet_id,
                        tablet_seq: f.tablet_seq,
                        origin_epoch: origin_ep,
                        scope_id: f.scope_id,
                        sub_batch_id: f.sub_batch_id,
                        payload_sha256: f.payload_sha256,
                        newly_allocated_defs: f.inline_series_defs.clone(),
                        all_batch_defs: f.inline_series_defs.clone(),
                        samples: f.samples.clone(),
                    }
                })
                .collect();

            let outcome = self
                .storage
                .engine
                .apply_node_replicate_batch(NodeReplicateBatch { frames: to_apply });
            let _ = self.storage.engine.sim_step_group_commit();
            wal_sync_ops = wal_sync_ops.saturating_add(outcome.wal_sync_ops);

            let mut final_res = Err(ContractError::InvalidArgument("empty replicate batch"));
            for (step_res, rec_copy) in outcome.results.into_iter().zip(wal_copies) {
                match step_res {
                    Ok(ack) => {
                        self.storage
                            .wal_records
                            .insert((tid, rec_copy.tablet_seq), rec_copy);
                        final_res = Ok(ack);
                    }
                    Err(err) => {
                        final_res = Err(err);
                        break;
                    }
                }
            }

            // If this is a D5 Learner that just caught up via WAL tail, emit CoverageMilestone
            if fence.role == TabletRole::Learner && final_res.is_ok() {
                if let (Ok(f_after), Ok(c_after)) = (
                    self.storage.engine.tablet_fence_state(tid),
                    self.storage.engine.tablet_coverage(tid),
                ) {
                    let ms = CoverageMilestone {
                        scope_group: c_after.scope_group,
                        tablet_id: tid,
                        epoch: f_after.installed_epoch,
                        committed_seq: f_after.durable_seq,
                        remaining_pending_time_ranges: Vec::new(),
                        fully_caught_up: c_after.is_fully_caught_up(),
                    };
                    self.emit_milestone_to_cp(ms, outbox);
                }
            }

            results.push(final_res);
        }

        outbox.push(WireEnvelope {
            from: self.node_id,
            to: sender,
            sent_at: self.clock.now(),
            message: PacificAMessage::ReplicateBatchAck {
                rpc_id,
                outcome: NodeReplicateOutcome {
                    results,
                    wal_sync_ops,
                },
            },
        });
    }

    fn handle_replicate_batch_ack(
        &mut self,
        sender: NodeId,
        rpc_id: u64,
        outcome: NodeReplicateOutcome,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let mut committed_advanced = false;
        for res in outcome.results {
            let Ok(ack) = res else {
                continue;
            };
            let tid = ack.tablet_id;
            let Ok(fence) = self.storage.engine.tablet_fence_state(tid).cloned() else {
                continue;
            };
            if fence.role != TabletRole::Primary || ack.epoch != fence.installed_epoch {
                continue;
            }

            let mut target_commit = None;
            let mut more_to_send = false;
            if let Some(rt) = self.tablets.get_mut(&tid) {
                if rt.secondary == Some(sender) {
                    let prev_acked = rt.secondary_acked_seq;
                    rt.secondary_acked_seq = rt.secondary_acked_seq.max(ack.durable_seq);
                    rt.secondary_visible_committed_seq = rt
                        .secondary_visible_committed_seq
                        .max(ack.visible_committed_seq);
                    let committable = fence.durable_seq.min(rt.secondary_acked_seq);
                    if committable > fence.committed_seq {
                        target_commit = Some(committable);
                    }
                    if rt.secondary_acked_seq > prev_acked
                        && rt.secondary_acked_seq < fence.durable_seq
                    {
                        more_to_send = true;
                    }
                } else if rt.learner == Some(sender) {
                    let prev_acked = rt.learner_acked_seq;
                    rt.learner_acked_seq = rt.learner_acked_seq.max(ack.durable_seq);
                    let snap_done = rt
                        .learner_snapshot_target_seq
                        .is_some_and(|cut| rt.learner_acked_seq >= cut);
                    if snap_done
                        && (rt.learner_acked_seq > prev_acked || rpc_id == 0)
                        && rt.learner_acked_seq < fence.durable_seq
                    {
                        more_to_send = true;
                    }
                }
            }

            if let Some(new_commit) = target_commit {
                if self
                    .storage
                    .engine
                    .advance_committed_seq(tid, fence.installed_epoch, new_commit)
                    .is_ok()
                {
                    committed_advanced = true;
                    self.prune_acked_frames(tid, new_commit);
                    // Promptly notify Secondary of newly committed watermark so Secondary reads stay fresh!
                    if let Some(sec_node) = self.tablets.get(&tid).and_then(|r| r.secondary) {
                        outbox.push(WireEnvelope {
                            from: self.node_id,
                            to: sec_node,
                            sent_at: self.clock.now(),
                            message: PacificAMessage::CommitWatermarkHeartbeat {
                                tablet_id: tid,
                                epoch: fence.installed_epoch,
                                committed_seq: new_commit,
                            },
                        });
                    }
                }
            }
            if more_to_send {
                self.flush_primary_replication_for_tablet(tid, outbox);
            }
        }

        if committed_advanced {
            self.drain_ready_client_writes(outbox);
            if self
                .tablets
                .values()
                .any(|rt| rt.paused_for_planned_cutover)
            {
                self.emit_heartbeat(outbox);
            }
        }
    }

    fn prune_acked_frames(&mut self, tid: TabletId, committed_seq: TabletSeq) {
        let Some(rt) = self.tablets.get_mut(&tid) else {
            return;
        };
        let keep_floor = match rt.learner {
            Some(_) => {
                let learner_floor = rt
                    .learner_snapshot_target_seq
                    .map_or(rt.learner_acked_seq, |cut| rt.learner_acked_seq.max(cut));
                committed_seq.min(learner_floor)
            }
            None => committed_seq,
        };
        rt.unacked_frames.retain(|&seq, _| seq > keep_floor);
        self.storage
            .wal_records
            .retain(|&(t, seq), _| t != tid || seq > keep_floor);
    }

    fn handle_commit_watermark_heartbeat(
        &mut self,
        tid: TabletId,
        epoch: Epoch,
        committed_seq: TabletSeq,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let Ok(fence) = self.storage.engine.tablet_fence_state(tid).cloned() else {
            return;
        };
        if fence.check_epoch(epoch).is_err() {
            self.stale_epoch_rejections = self.stale_epoch_rejections.saturating_add(1);
            return;
        }
        if fence.role == TabletRole::Learner
            && epoch == fence.installed_epoch
            && committed_seq > fence.durable_seq
        {
            let mut trigger_pull_now = false;
            if let Some(rt) = self.tablets.get_mut(&tid) {
                let target_advanced = rt
                    .learner_snapshot_target_seq
                    .is_none_or(|cur| committed_seq > cur);
                if target_advanced {
                    rt.learner_snapshot_target_seq = Some(committed_seq);
                    if rt.in_flight_pull_id.is_none() {
                        rt.last_backfill_pull_at = None;
                        trigger_pull_now = true;
                    }
                }
            }
            if trigger_pull_now {
                let now = self.clock.now();
                self.tick_tablet(tid, now, outbox);
            }
            return;
        }
        if matches!(fence.role, TabletRole::Secondary | TabletRole::Learner)
            && epoch == fence.installed_epoch
        {
            let _ = self
                .storage
                .engine
                .advance_committed_seq(tid, epoch, committed_seq);
        }
    }

    fn drain_ready_client_writes(&mut self, outbox: &mut Vec<WireEnvelope<PacificAMessage>>) {
        let mut remaining = VecDeque::with_capacity(self.pending_writes.len());
        let now = self.clock.now();

        while let Some(mut pw) = self.pending_writes.pop_front() {
            let mut all_done = true;
            for slot in &mut pw.slots {
                if let SubBatchWaitState::WaitingCommit {
                    tablet_id,
                    scope_id,
                    sub_batch_id,
                    epoch,
                    required_seq,
                    deduplicated_from_ledger,
                } = *slot
                {
                    match self.storage.engine.tablet_fence_state(tablet_id) {
                        Ok(fence) => {
                            if fence.role != TabletRole::Primary || fence.installed_epoch != epoch {
                                let err = ContractError::StaleEpoch {
                                    tablet_id,
                                    request_epoch: epoch,
                                    fenced_epoch: fence.fenced_epoch,
                                };
                                *slot = SubBatchWaitState::Resolved(TabletSubBatchAck {
                                    tablet_id,
                                    scope_id,
                                    sub_batch_id,
                                    status_code: status_for_contract_error(&err),
                                    receipt: None,
                                    deduplicated_from_ledger: false,
                                    error: Some(err),
                                });
                            } else if fence.committed_seq >= required_seq {
                                *slot = SubBatchWaitState::Resolved(TabletSubBatchAck {
                                    tablet_id,
                                    scope_id,
                                    sub_batch_id,
                                    status_code: STATUS_WRITE_COMMITTED_NO_CONTENT,
                                    receipt: Some(SubBatchReceipt {
                                        epoch,
                                        tablet_seq: required_seq,
                                    }),
                                    deduplicated_from_ledger,
                                    error: None,
                                });
                            } else {
                                all_done = false;
                            }
                        }
                        Err(err) => {
                            *slot = SubBatchWaitState::Resolved(TabletSubBatchAck {
                                tablet_id,
                                scope_id,
                                sub_batch_id,
                                status_code: status_for_contract_error(&err),
                                receipt: None,
                                deduplicated_from_ledger: false,
                                error: Some(err),
                            });
                        }
                    }
                }
            }

            if all_done {
                let mut overall_status = STATUS_WRITE_COMMITTED_NO_CONTENT;
                let mut results = Vec::with_capacity(pw.slots.len());
                for slot in pw.slots {
                    if let SubBatchWaitState::Resolved(ack) = slot {
                        if ack.status_code != STATUS_WRITE_COMMITTED_NO_CONTENT
                            && overall_status == STATUS_WRITE_COMMITTED_NO_CONTENT
                        {
                            overall_status = ack.status_code;
                        }
                        results.push(ack);
                    }
                }
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: pw.from,
                    sent_at: now,
                    message: PacificAMessage::RouterWriteResp(RouterWriteResponse {
                        request_id: pw.request_id,
                        client_id: pw.client_id,
                        overall_status,
                        results,
                    }),
                });
            } else {
                remaining.push_back(pw);
            }
        }

        self.pending_writes = remaining;
    }

    fn handle_strong_read_req(
        &mut self,
        sender: NodeId,
        req: StrongReadRequest,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let now = self.clock.now();
        match req.target {
            StrongReadTarget::PrimaryLease => match self.begin_primary_strong_read(&req) {
                Ok((ticket, series_defs, points)) => {
                    if req.pause_before_return {
                        self.paused_reads.push_back(PausedStrongRead {
                            from: sender,
                            req,
                            ticket,
                            series_defs,
                            points,
                        });
                    } else {
                        let resp =
                            self.finish_primary_strong_read(req, ticket, series_defs, points);
                        outbox.push(WireEnvelope {
                            from: self.node_id,
                            to: sender,
                            sent_at: now,
                            message: PacificAMessage::StrongReadResp(resp),
                        });
                    }
                }
                Err(err) => {
                    if matches!(err, ContractError::StaleEpoch { .. }) {
                        self.stale_epoch_rejections = self.stale_epoch_rejections.saturating_add(1);
                    }
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: sender,
                        sent_at: now,
                        message: PacificAMessage::StrongReadResp(StrongReadResponse {
                            read_id: req.read_id,
                            client_id: req.client_id,
                            tablet_id: req.tablet_id,
                            scope_id: req.scope_id,
                            status_code: status_for_contract_error(&err),
                            served_by: self.node_id,
                            watermark: None,
                            series_defs: Vec::new(),
                            points: Vec::new(),
                            error: Some(err),
                        }),
                    });
                }
            },
            StrongReadTarget::SecondaryOffload { min_visible_seq } => {
                let resp = self.execute_secondary_offload_read(req, min_visible_seq);
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: now,
                    message: PacificAMessage::StrongReadResp(resp),
                });
            }
        }
    }

    fn effective_coverage(&self, tid: TabletId) -> Result<CoverageManifest> {
        let mut cov = self.storage.engine.tablet_coverage(tid)?.clone();
        if let Some(rt) = self.tablets.get(&tid) {
            if let Some(st) = rt.source_state_override {
                cov.set_backfill_source_state(st);
            }
        }
        Ok(cov)
    }

    fn materialize_scoped_view(
        &self,
        tid: TabletId,
        scope_id: ScopeId,
        watermark: ReadWatermark,
        query_range: TimeRange,
    ) -> Result<(Vec<SeriesDef>, Vec<ResolvedSeriesPoint>)> {
        let view = self
            .storage
            .engine
            .open_read_view(tid, scope_id, watermark)?;
        let series_defs = view.visible_series();

        // Group across `(canonical_labels, timestamp_ms)` with strict `OriginSeq` LWW so even M2
        // multi-SeriesId historical backfills resolve bit-identically across all replicas (Inv5).
        let mut merged: BTreeMap<(Vec<CanonicalLabel>, i64), ResolvedSeriesPoint> = BTreeMap::new();
        for def in &series_defs {
            let samples = view.query_series_samples(def.series_id, query_range)?;
            for s in samples {
                let key = (def.canonical_labels.clone(), s.timestamp_ms);
                let candidate = ResolvedSeriesPoint {
                    canonical_labels: def.canonical_labels.clone(),
                    series_id: def.series_id,
                    timestamp_ms: s.timestamp_ms,
                    value: s.value,
                    origin: s.origin,
                };
                match merged.get_mut(&key) {
                    Some(cur) if candidate.origin >= cur.origin => *cur = candidate,
                    None => {
                        merged.insert(key, candidate);
                    }
                    _ => {}
                }
            }
        }

        Ok((series_defs, merged.into_values().collect()))
    }

    fn begin_primary_strong_read(
        &self,
        req: &StrongReadRequest,
    ) -> Result<(
        ReadExecutionTicket,
        Vec<SeriesDef>,
        Vec<ResolvedSeriesPoint>,
    )> {
        let tid = req.tablet_id;
        let fence = self.storage.engine.tablet_fence_state(tid)?;
        fence.check_epoch(req.epoch)?;
        if fence.role != TabletRole::Primary || fence.installed_epoch != req.epoch {
            return Err(ContractError::RoleMismatch {
                tablet_id: tid,
                expected: TabletRole::Primary.as_str(),
                actual: fence.role.as_str(),
            });
        }
        let rt = self
            .tablets
            .get(&tid)
            .ok_or(ContractError::UnknownTablet(tid))?;

        // Gate 1 of 2 (`BeginStrongRead`): verify monotonic read lease & min_visible_seq BEFORE reading.
        let ticket = rt.lease.check_before_read(
            req.epoch,
            fence.committed_seq,
            req.min_visible_seq,
            self.clock.as_ref(),
        )?;

        // Fail-closed logical coverage check (D7 / D8 / M2).
        let cov = self.effective_coverage(tid)?;
        cov.require_local_query_complete(ticket.watermark.committed_seq, req.query_range)?;

        let (series_defs, points) =
            self.materialize_scoped_view(tid, req.scope_id, ticket.watermark, req.query_range)?;
        Ok((ticket, series_defs, points))
    }

    fn finish_primary_strong_read(
        &self,
        req: StrongReadRequest,
        ticket: ReadExecutionTicket,
        series_defs: Vec<SeriesDef>,
        points: Vec<ResolvedSeriesPoint>,
    ) -> StrongReadResponse {
        let tid = req.tablet_id;
        let recheck = (|| -> Result<ReadWatermark> {
            let fence = self.storage.engine.tablet_fence_state(tid)?;
            fence.check_epoch(ticket.watermark.epoch)?;
            if fence.role != TabletRole::Primary || fence.installed_epoch != ticket.watermark.epoch
            {
                return Err(ContractError::RoleMismatch {
                    tablet_id: tid,
                    expected: TabletRole::Primary.as_str(),
                    actual: fence.role.as_str(),
                });
            }
            let rt = self
                .tablets
                .get(&tid)
                .ok_or(ContractError::UnknownTablet(tid))?;
            // Gate 2 of 2 (`FinishStrongRead`): recheck lease deadline & revocation BEFORE returning 200!
            rt.lease.check_before_return(&ticket, self.clock.as_ref())
        })();

        match recheck {
            Ok(wm) => StrongReadResponse {
                read_id: req.read_id,
                client_id: req.client_id,
                tablet_id: tid,
                scope_id: req.scope_id,
                status_code: STATUS_READ_OK,
                served_by: self.node_id,
                watermark: Some(wm),
                series_defs,
                points,
                error: None,
            },
            Err(err) => StrongReadResponse {
                read_id: req.read_id,
                client_id: req.client_id,
                tablet_id: tid,
                scope_id: req.scope_id,
                status_code: status_for_contract_error(&err),
                served_by: self.node_id,
                watermark: None,
                series_defs: Vec::new(),
                points: Vec::new(),
                error: Some(err),
            },
        }
    }

    fn execute_secondary_offload_read(
        &mut self,
        req: StrongReadRequest,
        min_visible_seq: TabletSeq,
    ) -> StrongReadResponse {
        let tid = req.tablet_id;
        let required_min = req
            .min_visible_seq
            .map_or(min_visible_seq, |m| m.max(min_visible_seq));

        let eval = (|| -> Result<(ReadWatermark, Vec<SeriesDef>, Vec<ResolvedSeriesPoint>)> {
            let fence = self.storage.engine.tablet_fence_state(tid)?;
            fence.check_epoch(req.epoch)?;
            if fence.role != TabletRole::Secondary || fence.installed_epoch != req.epoch {
                return Err(ContractError::RoleMismatch {
                    tablet_id: tid,
                    expected: TabletRole::Secondary.as_str(),
                    actual: fence.role.as_str(),
                });
            }
            if fence.committed_seq < required_min {
                return Err(ContractError::ReadWatermarkNotReached {
                    tablet_id: tid,
                    committed_seq: fence.committed_seq,
                    required_seq: required_min,
                });
            }
            let wm = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
            let cov = self.effective_coverage(tid)?;
            match cov.evaluate_query(wm.committed_seq, req.query_range) {
                CoverageCheck::Complete => {}
                CoverageCheck::WatermarkLagging {
                    committed_seq,
                    required_seq,
                } => {
                    return Err(ContractError::ReadWatermarkNotReached {
                        tablet_id: tid,
                        committed_seq,
                        required_seq,
                    });
                }
                CoverageCheck::Gap(gap) => {
                    return Err(ContractError::CoverageGap(Box::new(gap)));
                }
            }
            let (defs, pts) =
                self.materialize_scoped_view(tid, req.scope_id, wm, req.query_range)?;
            Ok((wm, defs, pts))
        })();

        match eval {
            Ok((wm, series_defs, points)) => StrongReadResponse {
                read_id: req.read_id,
                client_id: req.client_id,
                tablet_id: tid,
                scope_id: req.scope_id,
                status_code: STATUS_READ_OK,
                served_by: self.node_id,
                watermark: Some(wm),
                series_defs,
                points,
                error: None,
            },
            Err(err) => {
                if matches!(err, ContractError::StaleEpoch { .. }) {
                    self.stale_epoch_rejections = self.stale_epoch_rejections.saturating_add(1);
                }
                StrongReadResponse {
                    read_id: req.read_id,
                    client_id: req.client_id,
                    tablet_id: tid,
                    scope_id: req.scope_id,
                    status_code: status_for_contract_error(&err),
                    served_by: self.node_id,
                    watermark: None,
                    series_defs: Vec::new(),
                    points: Vec::new(),
                    error: Some(err),
                }
            }
        }
    }

    fn handle_pull_slice_req(
        &mut self,
        sender: NodeId,
        pull_id: u64,
        is_learner_snapshot: bool,
        selector: LogicalSliceSelector,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let tid = selector.tablet_id;
        let end_seq = selector.seq_range.end_inclusive;
        let result = self.storage.engine.export_logical_slice(&selector);
        if is_learner_snapshot && result.is_ok() {
            if let Some(rt) = self.tablets.get_mut(&tid) {
                if rt.learner == Some(sender) {
                    rt.learner_acked_seq = rt.learner_acked_seq.max(end_seq);
                }
            }
        }
        outbox.push(WireEnvelope {
            from: self.node_id,
            to: sender,
            sent_at: self.clock.now(),
            message: PacificAMessage::PullLogicalSliceResp {
                pull_id,
                tablet_id: tid,
                is_learner_snapshot,
                result,
            },
        });
    }

    fn handle_pull_slice_resp(
        &mut self,
        sender: NodeId,
        pull_id: u64,
        tid: TabletId,
        is_learner_snapshot: bool,
        result: Result<(
            hourwing_tablet_contract::LogicalSliceHeader,
            Vec<hourwing_tablet_contract::LogicalSliceChunk>,
        )>,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        if let Some(rt) = self.tablets.get_mut(&tid) {
            if rt.in_flight_pull_id == Some(pull_id) {
                rt.in_flight_pull_id = None;
            }
        } else {
            return;
        }

        let prev_durable = self
            .storage
            .engine
            .tablet_fence_state(tid)
            .map_or(TabletSeq::ZERO, |f| f.durable_seq);
        let prev_pending_len = self
            .storage
            .engine
            .tablet_coverage(tid)
            .map_or(0, |c| c.pending_seq_ranges().len());

        match result {
            Ok((header, chunks)) => {
                if let Ok(mut milestone) =
                    self.storage.engine.install_logical_slice(&header, &chunks)
                {
                    let cur_fence = self.storage.engine.tablet_fence_state(tid).ok().cloned();
                    let cur_pending_len = self
                        .storage
                        .engine
                        .tablet_coverage(tid)
                        .map_or(0, |c| c.pending_seq_ranges().len());
                    if let Some(ref fence) = cur_fence {
                        milestone.epoch = fence.installed_epoch;
                        milestone.committed_seq = fence.committed_seq;
                    }
                    if milestone.fully_caught_up {
                        self.storage.durable_source_state.remove(&tid);
                        if let Some(rt) = self.tablets.get_mut(&tid) {
                            rt.source_state_override = None;
                            rt.donor_max_seq_hint = None;
                        }
                    }
                    self.emit_milestone_to_cp(milestone.clone(), outbox);

                    let cur_durable = cur_fence.as_ref().map_or(prev_durable, |f| f.durable_seq);
                    let made_progress =
                        cur_durable > prev_durable || cur_pending_len < prev_pending_len;

                    if is_learner_snapshot {
                        let snap_target = self
                            .tablets
                            .get(&tid)
                            .and_then(|rt| rt.learner_snapshot_target_seq)
                            .unwrap_or(TabletSeq::ZERO);
                        if cur_durable < snap_target && made_progress {
                            let now = self.clock.now();
                            if let Some(rt) = self.tablets.get_mut(&tid) {
                                rt.last_backfill_pull_at = None;
                            }
                            self.tick_tablet(tid, now, outbox);
                        } else if let Some(fence) = cur_fence {
                            if fence.durable_seq >= snap_target {
                                outbox.push(WireEnvelope {
                                    from: self.node_id,
                                    to: sender,
                                    sent_at: self.clock.now(),
                                    message: PacificAMessage::ReplicateBatchAck {
                                        rpc_id: 0,
                                        outcome: NodeReplicateOutcome {
                                            results: vec![Ok(TabletReplicateAck {
                                                tablet_id: tid,
                                                epoch: fence.installed_epoch,
                                                durable_seq: fence.durable_seq,
                                                visible_committed_seq: fence.committed_seq,
                                            })],
                                            wal_sync_ops: 0,
                                        },
                                    },
                                });
                            }
                        }
                    } else if !milestone.fully_caught_up && made_progress {
                        let now = self.clock.now();
                        if let Some(rt) = self.tablets.get_mut(&tid) {
                            rt.last_backfill_pull_at = None;
                        }
                        self.tick_tablet(tid, now, outbox);
                    }
                }
            }
            Err(ContractError::ReadWatermarkNotReached { committed_seq, .. }) => {
                if let Some(rt) = self.tablets.get_mut(&tid) {
                    rt.donor_max_seq_hint = Some(committed_seq);
                }
            }
            Err(_) => {}
        }
    }

    fn emit_milestone_to_cp(
        &self,
        milestone: CoverageMilestone,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let now = self.clock.now();
        let msg = PacificAMessage::CoverageMilestoneMsg(milestone);
        if let Some(leader) = self.cp_leader_hint {
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: leader,
                sent_at: now,
                message: msg,
            });
        } else {
            for &voter in &self.config.cp_voters {
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: voter,
                    sent_at: now,
                    message: msg.clone(),
                });
            }
        }
    }

    fn handle_heartbeat_resp(&mut self, sender: NodeId, resp: NodeHeartbeatResponse) {
        if self
            .check_and_observe_cp_term(sender, resp.cp_term)
            .is_err()
        {
            return;
        }
        let Some(sent_at) = self.pending_heartbeats.get(&resp.heartbeat_seq).copied() else {
            return;
        };
        if !resp.cp_leader_lease_valid {
            return;
        }
        for renewal in resp.renewals {
            if renewal.heartbeat_sent_at != sent_at {
                continue;
            }
            let Ok(fence) = self.storage.engine.tablet_fence_state(renewal.tablet_id) else {
                continue;
            };
            if fence.role != TabletRole::Primary || fence.installed_epoch != renewal.epoch {
                continue;
            }
            if let Some(rt) = self.tablets.get_mut(&renewal.tablet_id) {
                if !rt.paused_for_planned_cutover {
                    let _ = rt.lease.grant_or_renew(
                        renewal.epoch,
                        sent_at,
                        renewal.cp_leader_lease_valid,
                        self.clock.as_ref(),
                    );
                }
            }
        }
    }

    fn execute_fence_tablet(
        &mut self,
        tid: TabletId,
        min_epoch: Epoch,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Result<Epoch> {
        let fenced = self.storage.engine.fence_tablet(tid, min_epoch)?;
        let role_after = self.storage.engine.tablet_fence_state(tid)?.role;
        if let Some(rt) = self.tablets.get_mut(&tid) {
            if role_after != TabletRole::Primary {
                let _ = rt.lease.revoke(fenced);
                rt.secondary = None;
                rt.learner = None;
                rt.reorder_buffer.clear();
            }
        }
        self.drain_ready_client_writes(outbox);
        Ok(fenced)
    }

    fn build_promotion_snapshot(&self, tid: TabletId) -> Result<PrimaryPromotionSnapshot> {
        let fence = self.storage.engine.tablet_fence_state(tid)?.clone();
        let cov = self.storage.engine.tablet_coverage(tid)?.clone();
        let portable_retry_ledger = self.storage.engine.export_portable_retry_ledger(tid)?;

        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        for r in cov
            .covered_time_ranges()
            .iter()
            .chain(cov.pending_time_ranges().iter())
        {
            min_ts = min_ts.min(r.min_ts);
            max_ts = max_ts.max(r.max_ts);
        }
        let historical_time_range = if min_ts <= max_ts {
            TimeRange::inclusive(min_ts, max_ts).ok()
        } else {
            None
        };

        Ok(PrimaryPromotionSnapshot {
            committed_seq: fence.committed_seq,
            durable_seq: fence.durable_seq,
            max_local_by_slot: fence.max_local_by_slot,
            portable_retry_ledger,
            historical_time_range,
            lineage: fence.lineage,
        })
    }

    fn execute_promote_primary(
        &mut self,
        tid: TabletId,
        new_epoch: Epoch,
        secondary: Option<NodeId>,
        secondary_is_backfilling: bool,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Result<PrimaryPromotionSnapshot> {
        if let Ok(cur) = self.storage.engine.tablet_fence_state(tid) {
            if cur.role == TabletRole::Primary && cur.installed_epoch == new_epoch {
                return self.build_promotion_snapshot(tid);
            }
        }
        let rolled_seq = self.storage.engine.promote_to_primary(tid, new_epoch)?;
        self.prune_acked_frames(tid, rolled_seq);
        if let Some(rt) = self.tablets.get_mut(&tid) {
            rt.reorder_buffer.clear();
            rt.secondary = secondary;
            rt.secondary_is_backfilling = secondary_is_backfilling;
            rt.secondary_acked_seq = if secondary_is_backfilling {
                rolled_seq
            } else {
                TabletSeq::ZERO
            };
            rt.secondary_visible_committed_seq = rt.secondary_acked_seq;
            rt.learner = None;
            rt.learner_acked_seq = TabletSeq::ZERO;
            rt.learner_snapshot_target_seq = None;
            rt.paused_for_planned_cutover = false;
            rt.unacked_frames.clear();
        }
        self.drain_ready_client_writes(outbox);
        self.build_promotion_snapshot(tid)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_reconfigure_incumbent(
        &mut self,
        tid: TabletId,
        new_epoch: Epoch,
        expected_role: TabletRole,
        peer: Option<NodeId>,
        peer_is_backfilling: bool,
        learner: Option<NodeId>,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Result<PrimaryPromotionSnapshot> {
        let cur_fence = self.storage.engine.tablet_fence_state(tid)?.clone();
        if cur_fence.role != expected_role {
            return Err(ContractError::RoleMismatch {
                tablet_id: tid,
                expected: expected_role.as_str(),
                actual: cur_fence.role.as_str(),
            });
        }
        if cur_fence.installed_epoch == new_epoch {
            return self.build_promotion_snapshot(tid);
        }
        self.storage
            .engine
            .advance_incumbent_epoch(tid, new_epoch)?;
        if let Some(rt) = self.tablets.get_mut(&tid) {
            rt.reorder_buffer.clear();
            rt.paused_for_planned_cutover = false;
            if expected_role == TabletRole::Primary {
                rt.secondary = peer;
                rt.secondary_is_backfilling = peer_is_backfilling;
                rt.secondary_acked_seq = cur_fence.committed_seq;
                rt.secondary_visible_committed_seq = cur_fence.committed_seq;
                rt.learner = learner;
                // Re-populate `unacked_frames` from persistent WAL records if needed.
                for seq_raw in (cur_fence.committed_seq.0 + 1)..=cur_fence.durable_seq.0 {
                    let seq = TabletSeq(seq_raw);
                    if let std::collections::btree_map::Entry::Vacant(e) =
                        rt.unacked_frames.entry(seq)
                    {
                        if let Some(rec) = self.storage.wal_records.get(&(tid, seq)) {
                            e.insert(rec.clone());
                        }
                    }
                }
            } else {
                rt.secondary = None;
                rt.learner = None;
                rt.preferred_donor = peer;
            }
        }
        if expected_role == TabletRole::Primary {
            self.flush_primary_replication_for_tablet(tid, outbox);
        }
        self.build_promotion_snapshot(tid)
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_attach_peer_notice(
        &mut self,
        tid: TabletId,
        epoch: Epoch,
        secondary: Option<NodeId>,
        secondary_is_backfilling: bool,
        learner: Option<NodeId>,
        learner_snapshot_cut: Option<TabletSeq>,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let Ok(fence) = self.storage.engine.tablet_fence_state(tid).cloned() else {
            return;
        };
        if fence.role != TabletRole::Primary || fence.installed_epoch != epoch {
            return;
        }
        if let Some(rt) = self.tablets.get_mut(&tid) {
            if rt.secondary != secondary {
                rt.secondary = secondary;
                rt.secondary_acked_seq = fence.committed_seq;
                rt.secondary_visible_committed_seq = fence.committed_seq;
            }
            rt.secondary_is_backfilling = secondary_is_backfilling;
            if rt.learner != learner {
                rt.learner = learner;
                let cut = learner_snapshot_cut.unwrap_or(fence.committed_seq);
                rt.learner_acked_seq = TabletSeq::ZERO;
                rt.learner_snapshot_target_seq = learner.map(|_| cut);
            }
            if learner.is_none() {
                rt.paused_for_planned_cutover = false;
            }
        }
        self.flush_primary_replication_for_tablet(tid, outbox);
    }

    fn execute_enroll_replica(
        &mut self,
        registration: TabletRegistration,
        portable_retry_ledger: &[hourwing_tablet_contract::ExportedRetryLedgerEntry],
        primary_node: NodeId,
        preferred_donor: Option<NodeId>,
        initial_source_state: Option<BackfillSourceState>,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Result<()> {
        let tid = registration.tablet_id;
        let scope_group = registration.scope_group;
        let slot_range = registration.slot_range;
        let epoch = registration.epoch;
        let is_learner = matches!(
            registration.enrollment,
            TabletEnrollment::Standard {
                role: TabletRole::Learner
            }
        );
        let expected_role = if is_learner {
            TabletRole::Learner
        } else {
            TabletRole::Secondary
        };
        if let Ok(cur) = self.storage.engine.tablet_fence_state(tid) {
            if cur.installed_epoch == epoch && cur.role == expected_role {
                return Ok(());
            }
        }
        let learner_snap_cut = registration.coverage.committed_seq;

        let mut reg = registration;
        if is_learner {
            // Learner starts empty at seq=0 and pulls `1..=learner_snap_cut` progressively.
            reg.coverage = CoverageManifest::new_full(scope_group, tid, slot_range, epoch);
        }

        self.storage.prune_tablet_wal_records(tid);
        self.storage.durable_source_state.remove(&tid);
        self.storage.engine.register_tablet(reg)?;
        if !portable_retry_ledger.is_empty() {
            self.storage
                .engine
                .install_portable_retry_ledger(tid, portable_retry_ledger)?;
        }

        let mut rt = TabletRuntimeState::new(
            scope_group,
            tid,
            slot_range,
            epoch,
            self.config.lease_timing,
            self.config.reorder_buffer_capacity,
        )?;
        rt.preferred_donor = preferred_donor.or(Some(primary_node));
        if let Some(st) = initial_source_state {
            if !matches!(st, BackfillSourceState::NoneNeeded) {
                self.storage.durable_source_state.insert(tid, st);
            }
            rt.source_state_override = Some(st);
            if matches!(st, BackfillSourceState::PermanentDataLossConfirmed { .. }) {
                rt.preferred_donor = None;
            }
        }
        if is_learner {
            rt.learner_snapshot_target_seq = Some(learner_snap_cut);
        }
        self.tablets.insert(tid, rt);

        if is_learner && learner_snap_cut == TabletSeq::ZERO {
            self.emit_milestone_to_cp(
                CoverageMilestone {
                    scope_group,
                    tablet_id: tid,
                    epoch,
                    committed_seq: TabletSeq::ZERO,
                    remaining_pending_time_ranges: Vec::new(),
                    fully_caught_up: true,
                },
                outbox,
            );
        }
        let now = self.clock.now();
        self.tick_tablet(tid, now, outbox);
        self.emit_heartbeat(outbox);
        Ok(())
    }

    fn execute_promote_learner(
        &mut self,
        tid: TabletId,
        learner_epoch: Epoch,
        promote_to_primary_epoch: Option<Epoch>,
        secondary: Option<NodeId>,
        secondary_is_backfilling: bool,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Result<TabletSeq> {
        let target_role = if promote_to_primary_epoch.is_some() {
            TabletRole::Primary
        } else {
            TabletRole::Secondary
        };
        let target_epoch = promote_to_primary_epoch.unwrap_or(learner_epoch);
        if let Ok(cur) = self.storage.engine.tablet_fence_state(tid) {
            if cur.role == target_role && cur.installed_epoch == target_epoch {
                return Ok(cur.committed_seq);
            }
        }
        self.storage
            .engine
            .promote_learner_to_secondary(tid, learner_epoch)?;
        let final_committed = if let Some(primary_epoch) = promote_to_primary_epoch {
            let seq = self.storage.engine.promote_to_primary(tid, primary_epoch)?;
            if let Some(rt) = self.tablets.get_mut(&tid) {
                rt.reorder_buffer.clear();
                rt.secondary = secondary;
                rt.secondary_is_backfilling = secondary_is_backfilling;
                rt.secondary_acked_seq = seq;
                rt.secondary_visible_committed_seq = seq;
                rt.learner = None;
                rt.learner_snapshot_target_seq = None;
                rt.paused_for_planned_cutover = false;
            }
            seq
        } else {
            let fence = self.storage.engine.tablet_fence_state(tid)?.clone();
            if let Some(rt) = self.tablets.get_mut(&tid) {
                rt.reorder_buffer.clear();
                rt.secondary = None;
                rt.learner = None;
                rt.learner_snapshot_target_seq = None;
                rt.paused_for_planned_cutover = false;
            }
            fence.committed_seq
        };
        self.drain_ready_client_writes(outbox);
        Ok(final_committed)
    }

    fn execute_rejoin_disposition(
        &mut self,
        tid: TabletId,
        min_epoch: Epoch,
        max_target_epoch: Epoch,
        disposition: RejoinDisposition,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Result<()> {
        // PAC-DEF-3: Never mutate or wipe a replica that has already re-enrolled at `installed_epoch > max_target_epoch`!
        if let Ok(cur_fence) = self.storage.engine.tablet_fence_state(tid) {
            if cur_fence.installed_epoch > max_target_epoch {
                return Ok(());
            }
        }

        match disposition {
            RejoinDisposition::RetainClampedPrefixDonor {
                clamp_watermark, ..
            } => {
                if !clamp_watermark.epoch.is_nonzero()
                    || clamp_watermark.committed_seq == TabletSeq::ZERO
                {
                    // Divergent from seq=1 (`committed_seq == 0`): zero valid prefix exists to donate,
                    // so safely wipe the divergent zero-prefix tablet immediately.
                    let _ = self.storage.engine.remove_tablet(tid);
                    self.storage.prune_tablet_wal_records(tid);
                    self.storage.durable_source_state.remove(&tid);
                    self.tablets.remove(&tid);
                } else {
                    self.storage.engine.fence_tablet(tid, min_epoch)?;
                    self.storage
                        .engine
                        .mark_retained_source(tid, Some(clamp_watermark))?;
                    if let Some(rt) = self.tablets.get_mut(&tid) {
                        let _ = rt.lease.revoke(min_epoch);
                        rt.secondary = None;
                        rt.learner = None;
                        rt.reorder_buffer.clear();
                        rt.unacked_frames.clear();
                    }
                }
            }
            RejoinDisposition::RetainAsReadOnlyDonor { .. } => {
                self.storage.engine.fence_tablet(tid, min_epoch)?;
                self.storage.engine.mark_retained_source(tid, None)?;
                if let Some(rt) = self.tablets.get_mut(&tid) {
                    let _ = rt.lease.revoke(min_epoch);
                    rt.secondary = None;
                    rt.learner = None;
                    rt.reorder_buffer.clear();
                    rt.unacked_frames.clear();
                }
            }
            RejoinDisposition::WipeAndRebuildAsLearner { .. }
            | RejoinDisposition::SafeToRetireOrCatchUp { .. } => {
                let _ = self.storage.engine.remove_tablet(tid);
                self.storage.prune_tablet_wal_records(tid);
                self.storage.durable_source_state.remove(&tid);
                self.tablets.remove(&tid);
            }
        }
        self.drain_ready_client_writes(outbox);
        self.emit_heartbeat(outbox);
        Ok(())
    }

    fn execute_drop_replica(
        &mut self,
        tid: TabletId,
        max_target_epoch: Epoch,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Result<()> {
        // PAC-DEF-3: If this node has already re-enrolled in a newer epoch (`> max_target_epoch`),
        // treat the delayed/duplicate old-epoch drop as idempotently complete without touching the active replica!
        if let Ok(cur_fence) = self.storage.engine.tablet_fence_state(tid) {
            if cur_fence.installed_epoch > max_target_epoch {
                return Ok(());
            }
        }
        let res = self.storage.engine.remove_tablet(tid);
        self.storage.prune_tablet_wal_records(tid);
        self.storage.durable_source_state.remove(&tid);
        self.tablets.remove(&tid);
        self.drain_ready_client_writes(outbox);
        self.emit_heartbeat(outbox);
        res
    }
}

enum PrepareOutcome {
    ImmediateAck(TabletSubBatchAck),
    InFlightDuplicate(SubBatchWaitState),
    SubmitToEngine {
        write_sub: TabletWriteSubBatch,
        wal_record: Option<PersistentWalRecord>,
    },
}
