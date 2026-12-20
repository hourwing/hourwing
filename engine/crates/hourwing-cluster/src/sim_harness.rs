// SPDX-License-Identifier: Apache-2.0
//! Three-node disk-backed `openraft` + `StatelessRouter` + `PersistentTabletPool<CrashFs, SimClock>`
//! cluster simulation & D5 whole-tablet `Learner` migration harness (Gate `M1-G6`).
//!
//! Wires together:
//! 1. Embedded 3-voter [`OpenRaftCluster`] / [`OpenRaftControlPlane`] (`crate::control_plane`),
//! 2. [`StatelessRouter`] (`hourwing_router`) with 32-macro-segment Shuffle Sharding & `T_switch` promotion,
//! 3. Three storage nodes (`NodeId(1)`, `NodeId(2)`, `NodeId(3)`) backed by real binary-format
//!    [`PersistentTabletPool`] (`HWTBWAL1`, `HWTBMAN1`, `HWTBL0P1`, `HWPART01`) over [`CrashFs`],
//! 4. Full D5 5-step `Learner` migration (both Primary and Secondary migration), `CrashFs` power-loss
//!    recovery, `BackfillingSecondary` foreground writes + background logical backfill, and online
//!    verification of Core Invariants `Inv1`–`Inv10`.

use crate::control_plane::{
    CpMigrationPhase, CpReplicatedCatalog, CpRetainedDonor, CpTabletRecord, OpenRaftCluster,
    OpenRaftClusterConfig, OpenRaftControlPlane,
};
use crate::types::{ControlPlaneError, ControlPlaneService, InitialTabletSpec, ReplicaWatermark};
use hourwing_faultfs::{CrashFs, CrashImage, CrashLimits, File as FaultFile, Fs, Open};
use hourwing_pacifica::ReorderBuffer;
use hourwing_router::{
    plan_decoded_write_batch, plan_query_fanout, stitch_cross_switch_instant_sample, AccessMode,
    AuthPolicy, IncomingWriteSeries, PlannedTabletRead, PlannedTabletSubBatch, QueryAstSummary,
    QueryScopeRequest, QuotaEnforcer, RouteKey, ScopeGrant, SelectedReadRole, StatelessRouter,
    TokenPrincipal, DEFAULT_SHARED_SHUFFLE_K,
};
use hourwing_tablet_contract::{
    CanonicalLabel, Clock, CommittedReadView, ContractError, CoverageCheck, CoverageManifest,
    CoverageMilestone, Epoch, LeaseTimingConfig, LogicalSliceChunk, LogicalSliceHeader,
    LogicalSliceSelector, MonoInstant, MonotonicReadLease, NodeId, NodeReplicateBatch,
    NodeWriteBatch, OriginSeq, ReadWatermark, RetryLedgerConfig, RetryLedgerKey, SampleValue,
    ScopeGroupId, ScopeId, SeqRange, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotRange,
    SubBatchId, SubBatchOrdinals, SubBatchReceipt, TabletEnrollment, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch,
    TimeRange, TimedSample, L0_PART_MAGIC, MANIFEST_MAGIC, PART_MAGIC, SLOTS_PER_GROUP, WAL_MAGIC,
};
use hourwing_tablet_store::{PersistentTabletPool, Rejoin, TabletPoolConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;
use std::sync::Arc;

type ScopedTablet = (ScopeId, ScopeGroupId, TabletId);
type ReadRow = (Vec<CanonicalLabel>, i64, SampleValue, OriginSeq);

/// Errors surfaced by [`DiskClusterSimHarness`].
#[derive(Debug)]
pub enum SimHarnessError {
    ControlPlane(ControlPlaneError),
    Contract(ContractError),
    Router(hourwing_router::RouterError),
    InvariantViolation {
        invariant: &'static str,
        details: String,
    },
}

impl fmt::Display for SimHarnessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ControlPlane(e) => write!(f, "control-plane error: {e}"),
            Self::Contract(e) => write!(f, "storage/contract error: {e}"),
            Self::Router(e) => write!(f, "router error: {e}"),
            Self::InvariantViolation { invariant, details } => {
                write!(f, "invariant {invariant} violated: {details}")
            }
        }
    }
}

impl std::error::Error for SimHarnessError {}

impl From<ControlPlaneError> for SimHarnessError {
    fn from(e: ControlPlaneError) -> Self {
        Self::ControlPlane(e)
    }
}

impl From<ContractError> for SimHarnessError {
    fn from(e: ContractError) -> Self {
        Self::Contract(e)
    }
}

impl From<hourwing_router::RouterError> for SimHarnessError {
    fn from(e: hourwing_router::RouterError) -> Self {
        Self::Router(e)
    }
}

/// Configuration for [`DiskClusterSimHarness`].
#[derive(Clone, Debug)]
pub struct SimClusterConfig {
    /// Number of contiguous tablets partitioning `0..=4095` per `ScopeGroupId` (default `4` = `1,024` slots/tablet).
    pub tablets_per_group: u16,
    pub shared_shuffle_k: u16,
    pub lease_timing: LeaseTimingConfig,
    pub pool_config: TabletPoolConfig,
    /// Capacity of each node's `CrashFs`; a full disk returns `ENOSPC`.
    pub disk_limits: CrashLimits,
}

impl Default for SimClusterConfig {
    fn default() -> Self {
        let pool_config = TabletPoolConfig {
            // Sized below `CrashFs` 64 KiB single-file cap so MANIFEST & WAL segment rotation run cleanly!
            ledger_config: RetryLedgerConfig {
                max_entries: 64,
                ..RetryLedgerConfig::default()
            },
            max_wal_segment_bytes: 28 * 1024,
            zstd_level: 1,
            ..TabletPoolConfig::default()
        };
        Self {
            tablets_per_group: 4,
            shared_shuffle_k: DEFAULT_SHARED_SHUFFLE_K,
            lease_timing: LeaseTimingConfig::default(),
            pool_config,
            disk_limits: CrashLimits {
                max_file_bytes: 64 * 1024,
                max_total_bytes: 16 * 1024 * 1024,
                max_nodes: 4096,
            },
        }
    }
}

/// Summary of a short-stop return verifying prefix reuse and tail-only catchup.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShortReturnStats {
    pub tablets_returned: usize,
    pub prefixes_kept: usize,
    pub tail_ranges_copied: usize,
}

/// Summary of binary magic headers verified directly on a node's [`CrashFs`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OnDiskFormatAudit {
    pub has_manifest_hwtbman1: bool,
    pub wal_hwtbwal1_segments: usize,
    pub l0_hwtbl0p1_parts: usize,
    pub l1_hwpart01_parts: usize,
}

/// Session descriptor returned by Step 1 of D5 whole-tablet `Learner` migration.
#[derive(Clone, Debug)]
pub struct MigrationSession {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    pub start_epoch: Epoch,
    pub source_node: NodeId,
    pub target_node: NodeId,
    pub companion_node: NodeId,
    pub migrating_primary: bool,
    pub snapshot_cut_seq: TabletSeq,
}

/// Write receipt returned by [`DiskClusterSimHarness::write_series_for_route_key`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterWriteReceipt {
    pub scope_id: ScopeId,
    pub node_rpcs_sent: usize,
    pub tablet_commits: Vec<(ScopeGroupId, TabletId, SubBatchReceipt, bool)>,
}

/// Query result returned by [`DiskClusterSimHarness::query_range_for_route_key`].
#[derive(Clone, Debug, PartialEq)]
pub struct ClusterQueryResult {
    pub scope_id: ScopeId,
    pub max_watermark_seq: TabletSeq,
    pub series_points: BTreeMap<Vec<CanonicalLabel>, Vec<(i64, SampleValue)>>,
}

#[derive(Clone, Debug)]
struct PreparedReplicationRecord {
    scope_id: ScopeId,
    sub_batch_id: SubBatchId,
    payload_sha256: [u8; 32],
    newly_allocated_defs: Vec<SeriesDef>,
    all_batch_defs: Vec<SeriesDef>,
    samples: Vec<TimedSample>,
}

struct TabletRuntimeMeta {
    scope_group: ScopeGroupId,
    lease: MonotonicReadLease,
    reorder_buffer: ReorderBuffer,
    secondary: Option<NodeId>,
    secondary_is_backfilling: bool,
    learner: Option<NodeId>,
    learner_snapshot_cut: Option<TabletSeq>,
    learner_durable_seq: TabletSeq,
    paused_for_cutover: bool,
    frame_journal: BTreeMap<TabletSeq, PreparedReplicationRecord>,
}

/// One storage node hosting [`PersistentTabletPool<CrashFs, SimClock>`] + PacificA lease/replication state.
pub struct DiskStorageNode {
    node_id: NodeId,
    clock: Arc<SimClock>,
    lease_timing: LeaseTimingConfig,
    pool_config: TabletPoolConfig,
    fs: CrashFs,
    pool: Option<PersistentTabletPool<CrashFs, SimClock>>,
    crashed_image: Option<CrashImage>,
    tablets: BTreeMap<TabletId, TabletRuntimeMeta>,
}

impl DiskStorageNode {
    fn open_fresh(
        node_id: NodeId,
        clock: Arc<SimClock>,
        lease_timing: LeaseTimingConfig,
        pool_config: TabletPoolConfig,
        disk_limits: CrashLimits,
    ) -> Result<Self, SimHarnessError> {
        let fs = CrashFs::with_limits(disk_limits);
        let pool = PersistentTabletPool::open(
            fs.clone(),
            Path::new("/store"),
            Arc::clone(&clock),
            pool_config,
        )?;
        Ok(Self {
            node_id,
            clock,
            lease_timing,
            pool_config,
            fs,
            pool: Some(pool),
            crashed_image: None,
            tablets: BTreeMap::new(),
        })
    }

    #[inline]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }

    #[inline]
    pub const fn is_online(&self) -> bool {
        self.pool.is_some()
    }

    pub fn pool(&self) -> Result<&PersistentTabletPool<CrashFs, SimClock>, SimHarnessError> {
        self.pool.as_ref().ok_or_else(|| {
            SimHarnessError::Contract(ContractError::StorageIo(format!(
                "storage node {:?} is offline (power-cut)",
                self.node_id
            )))
        })
    }

    pub fn pool_mut(
        &mut self,
    ) -> Result<&mut PersistentTabletPool<CrashFs, SimClock>, SimHarnessError> {
        self.pool.as_mut().ok_or_else(|| {
            SimHarnessError::Contract(ContractError::StorageIo(format!(
                "storage node {:?} is offline (power-cut)",
                self.node_id
            )))
        })
    }

    pub fn has_valid_primary_lease(&self, tablet_id: TabletId) -> bool {
        let Some(pool) = &self.pool else {
            return false;
        };
        let Ok(fence) = pool.tablet_fence_state(tablet_id) else {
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

    fn register_tablet_replica(
        &mut self,
        reg: TabletRegistration,
        secondary: Option<NodeId>,
        secondary_is_backfilling: bool,
    ) -> Result<(), SimHarnessError> {
        self.register_replica_with_snapshot(reg, secondary, secondary_is_backfilling, None)
    }

    fn register_replica_with_snapshot(
        &mut self,
        reg: TabletRegistration,
        secondary: Option<NodeId>,
        secondary_is_backfilling: bool,
        snapshot: Option<&(LogicalSliceHeader, Vec<LogicalSliceChunk>)>,
    ) -> Result<(), SimHarnessError> {
        let tid = reg.tablet_id;
        let sg = reg.scope_group;
        let ep = reg.epoch;
        let is_learner = matches!(
            reg.enrollment,
            TabletEnrollment::Standard {
                role: TabletRole::Learner
            }
        );
        if let Some((header, chunks)) = snapshot {
            self.pool_mut()?
                .register_secondary_from_slice(reg, header, chunks)?;
        } else {
            self.pool_mut()?.register_tablet(reg)?;
        }
        let lease = MonotonicReadLease::new(tid, ep, self.lease_timing)?;
        self.tablets.insert(
            tid,
            TabletRuntimeMeta {
                scope_group: sg,
                lease,
                reorder_buffer: ReorderBuffer::new(64),
                secondary,
                secondary_is_backfilling,
                learner: None,
                learner_snapshot_cut: is_learner.then_some(TabletSeq::ZERO),
                learner_durable_seq: TabletSeq::ZERO,
                paused_for_cutover: false,
                frame_journal: BTreeMap::new(),
            },
        );
        Ok(())
    }

    /// Audits raw on-disk binary magic headers (`HWTBMAN1`, `HWTBWAL1`, `HWTBL0P1`, `HWPART01`) directly on `CrashFs`.
    pub fn audit_on_disk_magic_headers(&self) -> Result<OnDiskFormatAudit, SimHarnessError> {
        let entries = self
            .fs
            .read_dir(Path::new("/store"))
            .map_err(|e| ContractError::StorageIo(format!("read_dir /store: {e}")))?;
        let mut audit = OnDiskFormatAudit::default();
        for de in entries {
            let f = self.fs.open(&de.path, Open::READ).map_err(|e| {
                ContractError::StorageIo(format!("open {}: {e}", de.path.display()))
            })?;
            let file_len = f
                .metadata()
                .map_err(|e| {
                    ContractError::StorageIo(format!("metadata {}: {e}", de.path.display()))
                })?
                .len;
            if file_len < 8 {
                continue;
            }
            let mut head_magic = [0u8; 8];
            let n = f.read_at(&mut head_magic, 0).map_err(|e| {
                ContractError::StorageIo(format!("read {}: {e}", de.path.display()))
            })?;
            if n == 8 {
                if &head_magic == MANIFEST_MAGIC {
                    audit.has_manifest_hwtbman1 = true;
                    continue;
                } else if &head_magic == WAL_MAGIC {
                    audit.wal_hwtbwal1_segments += 1;
                    continue;
                }
            }
            // L0 (`HWTBL0P1`) and L1 (`HWPART01`) carry their 8-byte magic in the 32B footer (`file_len - 16..file_len - 8`).
            if file_len >= 32 {
                let mut foot_magic = [0u8; 8];
                let fn_read = f.read_at(&mut foot_magic, file_len - 16).map_err(|e| {
                    ContractError::StorageIo(format!("read footer {}: {e}", de.path.display()))
                })?;
                if fn_read == 8 {
                    if &foot_magic == L0_PART_MAGIC {
                        audit.l0_hwtbl0p1_parts += 1;
                    } else if &foot_magic == PART_MAGIC {
                        audit.l1_hwpart01_parts += 1;
                    }
                }
            }
        }
        Ok(audit)
    }
}

#[derive(Clone, Debug)]
struct CommittedTruthSample {
    scope_id: ScopeId,
    canonical_labels: Vec<CanonicalLabel>,
    timestamp_ms: i64,
    value: SampleValue,
    origin: OriginSeq,
}

/// Complete 3-node disk-backed cluster & D5 migration simulation harness (`M1-G6`).
pub struct DiskClusterSimHarness {
    config: SimClusterConfig,
    clock: Arc<SimClock>,
    cp: OpenRaftControlPlane,
    router: StatelessRouter,
    nodes: BTreeMap<NodeId, DiskStorageNode>,
    next_tablet_id: u64,
    next_write_nonce: u64,

    // Black-box truth & invariant audit state
    primary_by_epoch: BTreeMap<(TabletId, Epoch), NodeId>,
    global_series_identities: BTreeMap<(TabletId, SeriesId), (ScopeId, Vec<CanonicalLabel>)>,
    truth_by_tablet_seq: BTreeMap<(TabletId, TabletSeq), Vec<CommittedTruthSample>>,
    acked_sub_batches: BTreeMap<(TabletId, RetryLedgerKey), SubBatchReceipt>,
    read_floors: BTreeMap<ScopedTablet, TabletSeq>,
    client_acks: BTreeMap<ScopedTablet, TabletSeq>,
    last_catalog_version: u64,
    last_epoch_by_tablet: BTreeMap<(u32, u64), u64>,
}

impl DiskClusterSimHarness {
    /// Bootstraps a 3-node (`NodeId(1..=3)`) `openraft` + `PersistentTabletPool<CrashFs, SimClock>`
    /// + `StatelessRouter` cluster with `SHARED` group tablets initialized and leased.
    pub fn bootstrap(config: SimClusterConfig) -> Result<Self, SimHarnessError> {
        if config.tablets_per_group == 0 || SLOTS_PER_GROUP % config.tablets_per_group != 0 {
            return Err(SimHarnessError::Contract(ContractError::InvalidArgument(
                "tablets_per_group must evenly divide 4096",
            )));
        }
        config.lease_timing.validate()?;
        config.pool_config.validate()?;

        let clock = Arc::new(SimClock::new(10_000_000_000));
        let storage_nodes = vec![NodeId(1), NodeId(2), NodeId(3)];

        let slots_per_tablet = SLOTS_PER_GROUP / config.tablets_per_group;
        let mut initial_specs = Vec::with_capacity(usize::from(config.tablets_per_group));
        let mut next_tablet_id = 1u64;
        for i in 0..config.tablets_per_group {
            let start = i * slots_per_tablet;
            let end_inclusive = start + slots_per_tablet - 1;
            let slot_range = SlotRange::new(start, end_inclusive)?;
            let tablet_id = TabletId(next_tablet_id);
            next_tablet_id += 1;
            let p = storage_nodes[usize::from(i) % storage_nodes.len()];
            let s = storage_nodes[(usize::from(i) + 1) % storage_nodes.len()];
            initial_specs.push(InitialTabletSpec {
                scope_group: ScopeGroupId::SHARED,
                tablet_id,
                slot_range,
                epoch: Epoch(1),
                primary: p,
                secondary: Some(s),
            });
        }

        let mut cp_clocks: BTreeMap<NodeId, Arc<dyn Clock>> = BTreeMap::new();
        for &nid in &storage_nodes {
            cp_clocks.insert(nid, Arc::clone(&clock) as Arc<dyn Clock>);
        }
        let raft_cluster = OpenRaftCluster::bootstrap_three_voter(
            OpenRaftClusterConfig {
                lease_timing: config.lease_timing,
                ..OpenRaftClusterConfig::default()
            },
            cp_clocks,
            &storage_nodes,
            config.shared_shuffle_k,
            &initial_specs,
        )?;
        let cp = OpenRaftControlPlane::new(raft_cluster);

        let mut nodes = BTreeMap::new();
        for &nid in &storage_nodes {
            nodes.insert(
                nid,
                DiskStorageNode::open_fresh(
                    nid,
                    Arc::clone(&clock),
                    config.lease_timing,
                    config.pool_config,
                    config.disk_limits,
                )?,
            );
        }

        let mut primary_by_epoch = BTreeMap::new();
        for spec in &initial_specs {
            primary_by_epoch.insert((spec.tablet_id, spec.epoch), spec.primary);
            if let Some(p_node) = nodes.get_mut(&spec.primary) {
                p_node.register_tablet_replica(
                    TabletRegistration::standard(
                        spec.scope_group,
                        spec.tablet_id,
                        spec.slot_range,
                        spec.epoch,
                        TabletRole::Primary,
                        CoverageManifest::new_full(
                            spec.scope_group,
                            spec.tablet_id,
                            spec.slot_range,
                            spec.epoch,
                        ),
                    ),
                    spec.secondary,
                    false,
                )?;
            }
            if let Some(sec_id) = spec.secondary {
                if let Some(s_node) = nodes.get_mut(&sec_id) {
                    s_node.register_tablet_replica(
                        TabletRegistration::standard(
                            spec.scope_group,
                            spec.tablet_id,
                            spec.slot_range,
                            spec.epoch,
                            TabletRole::Secondary,
                            CoverageManifest::new_full(
                                spec.scope_group,
                                spec.tablet_id,
                                spec.slot_range,
                                spec.epoch,
                            ),
                        ),
                        None,
                        false,
                    )?;
                }
            }
        }

        // Permissive default auth policy for multi-tenant routing + platform admin token `"admin-secret"`
        let mut auth_policy = AuthPolicy::relaxed();
        auth_policy.register_token(
            "admin-secret",
            TokenPrincipal::new(
                "platform-admin",
                vec![ScopeGrant::PlatformAdmin {
                    access: AccessMode::ReadWrite,
                }],
            ),
        );
        let snap = cp.routing_snapshot(clock.now())?;
        let router = StatelessRouter::new(
            auth_policy,
            (*snap).clone(),
            QuotaEnforcer::new(hourwing_router::QuotaLimits::default()),
        );

        let mut harness = Self {
            config,
            clock,
            cp,
            router,
            nodes,
            next_tablet_id,
            next_write_nonce: 1,
            primary_by_epoch,
            global_series_identities: BTreeMap::new(),
            truth_by_tablet_seq: BTreeMap::new(),
            acked_sub_batches: BTreeMap::new(),
            read_floors: BTreeMap::new(),
            client_acks: BTreeMap::new(),
            last_catalog_version: 0,
            last_epoch_by_tablet: BTreeMap::new(),
        };

        // Grant initial monotonic read leases via Leader-memory-only heartbeats (0 Raft log entries!).
        harness.send_all_heartbeats()?;
        harness.refresh_router()?;
        harness.verify_all_invariants()?;
        Ok(harness)
    }

    #[inline]
    pub fn clock(&self) -> &Arc<SimClock> {
        &self.clock
    }

    #[inline]
    pub fn control_plane(&self) -> &OpenRaftControlPlane {
        &self.cp
    }

    #[inline]
    pub fn router(&self) -> &StatelessRouter {
        &self.router
    }

    #[inline]
    pub fn router_mut(&mut self) -> &mut StatelessRouter {
        &mut self.router
    }

    pub fn storage_node(&self, node_id: NodeId) -> Result<&DiskStorageNode, SimHarnessError> {
        self.nodes
            .get(&node_id)
            .ok_or(SimHarnessError::Contract(ContractError::InvalidArgument(
                "unknown storage node_id",
            )))
    }

    pub fn storage_node_mut(
        &mut self,
        node_id: NodeId,
    ) -> Result<&mut DiskStorageNode, SimHarnessError> {
        self.nodes
            .get_mut(&node_id)
            .ok_or(SimHarnessError::Contract(ContractError::InvalidArgument(
                "unknown storage node_id",
            )))
    }

    /// Advances the simulation monotonic clock by `delta_ns`.
    pub fn advance_clock_ns(&self, delta_ns: u64) -> MonoInstant {
        self.clock.advance_ns(delta_ns)
    }

    /// Refreshes [`StatelessRouter`] with the latest [`RoutingTableSnapshot`] and scope quotas from `openraft`.
    pub fn refresh_router(&mut self) -> Result<(), SimHarnessError> {
        let now = self.clock.now();
        let snap = self.cp.routing_snapshot(now)?;
        self.router.update_snapshot((*snap).clone())?;
        for (sid, limits) in self.cp.scope_quotas()? {
            self.router
                .quotas_mut()
                .set_scope_limits(sid, limits, now.to_millis());
        }
        Ok(())
    }

    /// Sends 1s storage heartbeats from all online nodes strictly into Raft Leader volatile memory (`0` Raft entries).
    pub fn send_all_heartbeats(&mut self) -> Result<(), SimHarnessError> {
        let now = self.clock.now();
        let node_ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for nid in node_ids {
            let Some(node) = self.nodes.get(&nid) else {
                continue;
            };
            let Some(pool) = &node.pool else {
                continue;
            };
            let mut watermarks = Vec::new();
            let mut primary_tids = Vec::new();
            for (&tid, rt) in &node.tablets {
                if let Ok(fence) = pool.tablet_fence_state(tid) {
                    watermarks.push(ReplicaWatermark {
                        group: rt.scope_group,
                        tablet: tid,
                        committed: fence.committed_seq.0,
                        epoch: fence.installed_epoch,
                    });
                    if fence.role == TabletRole::Primary && !rt.paused_for_cutover {
                        primary_tids.push((rt.scope_group, tid, fence.installed_epoch));
                    }
                }
            }

            let grant = self
                .cp
                .process_heartbeat_in_memory(nid, now, now, &watermarks)?;
            if let Some(node_mut) = self.nodes.get_mut(&nid) {
                for (sg, tid, ep) in primary_tids {
                    if let Some(rt) = node_mut.tablets.get_mut(&tid) {
                        let authorized = grant.leader_quorum_valid
                            && grant.granted_local_lease_ns > 0
                            && grant.granted_tablets.contains(&(sg, tid, ep));
                        if authorized {
                            let _ = rt.lease.grant_or_renew(ep, now, true, self.clock.as_ref());
                        } else {
                            rt.lease.clear_grant();
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Registers a bearer token grant on `StatelessRouter`'s `AuthPolicy` if strict mode is used.
    pub fn register_tenant_token(&mut self, token: &str, pattern: &str, mode: AccessMode) {
        let _ = (token, pattern, mode);
    }

    /// Allocates uniform dedicated `ScopeGroupId` tablets across the 3 storage nodes and promotes
    /// `route_key` to `Promoted { old_shared_k, new_group, switch_ts_ms }` (`T_switch`) via `openraft`.
    pub fn promote_tenant_to_dedicated_group(
        &mut self,
        route_key: &RouteKey,
        dedicated_group: ScopeGroupId,
        switch_ts_ms: i64,
    ) -> Result<ScopeId, SimHarnessError> {
        let scope_id = self.cp.ensure_route_key(route_key)?;
        let storage_nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let slots_per_tablet = SLOTS_PER_GROUP / self.config.tablets_per_group;
        let mut specs = Vec::with_capacity(usize::from(self.config.tablets_per_group));

        for i in 0..self.config.tablets_per_group {
            let start = i * slots_per_tablet;
            let end_inclusive = start + slots_per_tablet - 1;
            let slot_range = SlotRange::new(start, end_inclusive)?;
            let tid = TabletId(self.next_tablet_id);
            self.next_tablet_id += 1;
            let p = storage_nodes[usize::from(i) % storage_nodes.len()];
            let s = storage_nodes[(usize::from(i) + 1) % storage_nodes.len()];
            specs.push(InitialTabletSpec {
                scope_group: dedicated_group,
                tablet_id: tid,
                slot_range,
                epoch: Epoch(1),
                primary: p,
                secondary: Some(s),
            });
        }

        // Register new dedicated tablets on Primary & Secondary `PersistentTabletPool`s BEFORE publishing route!
        for spec in &specs {
            self.primary_by_epoch
                .insert((spec.tablet_id, spec.epoch), spec.primary);
            self.storage_node_mut(spec.primary)?
                .register_tablet_replica(
                    TabletRegistration::standard(
                        spec.scope_group,
                        spec.tablet_id,
                        spec.slot_range,
                        spec.epoch,
                        TabletRole::Primary,
                        CoverageManifest::new_full(
                            spec.scope_group,
                            spec.tablet_id,
                            spec.slot_range,
                            spec.epoch,
                        ),
                    ),
                    spec.secondary,
                    false,
                )?;
            if let Some(sec) = spec.secondary {
                self.storage_node_mut(sec)?.register_tablet_replica(
                    TabletRegistration::standard(
                        spec.scope_group,
                        spec.tablet_id,
                        spec.slot_range,
                        spec.epoch,
                        TabletRole::Secondary,
                        CoverageManifest::new_full(
                            spec.scope_group,
                            spec.tablet_id,
                            spec.slot_range,
                            spec.epoch,
                        ),
                    ),
                    None,
                    false,
                )?;
            }
        }

        self.cp
            .promote_scope_to_dedicated(scope_id, dedicated_group, switch_ts_ms, specs)?;
        self.send_all_heartbeats()?;
        self.refresh_router()?;
        Ok(scope_id)
    }

    /// Routes and executes a multi-series write batch for `route_key` (with deterministic `request_tag`
    /// for D6 cross-failover idempotent retry testing!).
    pub fn write_series_for_route_key(
        &mut self,
        route_key: &RouteKey,
        request_tag: Option<u64>,
        series: &[IncomingWriteSeries],
        router_now_ms: i64,
    ) -> Result<ClusterWriteReceipt, SimHarnessError> {
        let scope_id = self.cp.ensure_route_key(route_key)?;
        if self.router.snapshot().resolve_scope_id(route_key).is_err() {
            self.refresh_router()?;
        }

        let tag = request_tag.unwrap_or_else(|| {
            let t = self.next_write_nonce;
            self.next_write_nonce += 1;
            t
        });
        let mut request_sha256 = [0u8; 32];
        request_sha256[0..4].copy_from_slice(&scope_id.0.to_le_bytes());
        request_sha256[8..16].copy_from_slice(&tag.to_le_bytes());

        let plan = plan_decoded_write_batch(
            scope_id,
            request_sha256,
            series,
            router_now_ms,
            self.router.snapshot(),
        )?;

        let mut tablet_commits = Vec::with_capacity(plan.total_tablet_sub_batches);
        for node_plan in &plan.node_plans {
            let batch_res =
                self.execute_coalesced_node_write(node_plan.target_node, &node_plan.sub_batches)?;
            tablet_commits.extend(batch_res);
        }

        let reply = ClusterWriteReceipt {
            scope_id,
            node_rpcs_sent: plan.node_plans.len(),
            tablet_commits,
        };
        // Only complete client replies advance read-after-write floors. A retry can refer
        // to an older sequence; internal commits of a failed request are not receipts.
        for &(group, tid, ack, _) in &reply.tablet_commits {
            let floor = self
                .client_acks
                .entry((reply.scope_id, group, tid))
                .or_default();
            *floor = (*floor).max(ack.tablet_seq);
        }
        Ok(reply)
    }

    /// A retry that hits a ledger entry durable only on the primary must not be acknowledged:
    /// the batch is not dual-disk committed until `committed_seq` covers it (`Inv2`).
    fn primary_only_retry_error(
        tid: TabletId,
        receipt: SubBatchReceipt,
        committed: TabletSeq,
    ) -> SimHarnessError {
        SimHarnessError::Contract(ContractError::StorageIo(format!(
            "retry of {tid:?} seq {} hit a primary-only record; committed_seq is {}",
            receipt.tablet_seq.0, committed.0
        )))
    }

    /// Completes replication and dual-disk commit for a primary-only pending batch when retrying
    /// in the same epoch after the secondary has come back online.
    fn try_finish_pending_retry_replication(
        &mut self,
        primary_id: NodeId,
        _scope_group: ScopeGroupId,
        tid: TabletId,
        epoch: Epoch,
        prev_committed: TabletSeq,
        hit_receipt: SubBatchReceipt,
    ) -> Result<Option<SubBatchReceipt>, SimHarnessError> {
        let (sec_id, learner_opt) = {
            let p_node = self.storage_node(primary_id)?;
            let Some(rt) = p_node.tablets.get(&tid) else {
                return Ok(None);
            };
            let Some(sec_id) = rt.secondary else {
                return Ok(None);
            };
            (sec_id, rt.learner)
        };

        let sec_dur = {
            let Some(sec_pool) = &self.storage_node(sec_id)?.pool else {
                return Ok(None);
            };
            let Ok(peer) = sec_pool.tablet_fence_state(tid) else {
                return Ok(None);
            };
            if peer.role != TabletRole::Secondary
                || peer.installed_epoch != epoch
                || peer.fenced_epoch != epoch
            {
                return Ok(None);
            }
            peer.durable_seq
        };

        let target_seq = hit_receipt.tablet_seq;
        let mut to_replicate: Vec<(TabletSeq, PreparedReplicationRecord)> = Vec::new();
        let mut to_commit_truth: Vec<(TabletSeq, PreparedReplicationRecord)> = Vec::new();
        {
            let p_node = self.storage_node(primary_id)?;
            let Some(rt) = p_node.tablets.get(&tid) else {
                return Ok(None);
            };
            for seq_u64 in sec_dur.0.saturating_add(1)..=target_seq.0 {
                let seq = TabletSeq(seq_u64);
                let Some(rec) = rt.frame_journal.get(&seq) else {
                    return Ok(None);
                };
                to_replicate.push((seq, rec.clone()));
            }
            for seq_u64 in prev_committed.0.saturating_add(1)..=target_seq.0 {
                let seq = TabletSeq(seq_u64);
                let Some(rec) = rt.frame_journal.get(&seq) else {
                    return Ok(None);
                };
                to_commit_truth.push((seq, rec.clone()));
            }
        }

        if !to_replicate.is_empty() {
            let mut sec_frames = Vec::with_capacity(to_replicate.len());
            let mut learner_frames = Vec::with_capacity(to_replicate.len());
            for (seq, rec) in &to_replicate {
                // Always attach all_batch_defs on retry catch-up so a freshly rebooted secondary
                // has every series definition needed to apply the pending sequence.
                let inline_defs = rec.all_batch_defs.clone();
                sec_frames.push(TabletReplicateFrame {
                    tablet_id: tid,
                    epoch,
                    tablet_seq: *seq,
                    scope_id: rec.scope_id,
                    sub_batch_id: rec.sub_batch_id,
                    payload_sha256: rec.payload_sha256,
                    inline_series_defs: inline_defs,
                    samples: rec.samples.clone(),
                    exemplars: Vec::new(),
                    piggybacked_committed_seq: prev_committed,
                });
                if learner_opt.is_some() {
                    learner_frames.push(TabletReplicateFrame {
                        tablet_id: tid,
                        epoch,
                        tablet_seq: *seq,
                        scope_id: rec.scope_id,
                        sub_batch_id: rec.sub_batch_id,
                        payload_sha256: rec.payload_sha256,
                        inline_series_defs: rec.all_batch_defs.clone(),
                        samples: rec.samples.clone(),
                        exemplars: Vec::new(),
                        piggybacked_committed_seq: prev_committed,
                    });
                }
            }

            let outcome = self
                .storage_node_mut(sec_id)?
                .pool_mut()?
                .apply_node_replicate_batch(NodeReplicateBatch { frames: sec_frames });
            let mut max_sec_dur = sec_dur;
            for r in outcome.results {
                let rep_ack = r?;
                if rep_ack.durable_seq > max_sec_dur {
                    max_sec_dur = rep_ack.durable_seq;
                }
            }
            if max_sec_dur < target_seq {
                return Ok(None);
            }
            if let Some(l_id) = learner_opt {
                self.deliver_frames_to_learner(primary_id, l_id, learner_frames)?;
            }
        }

        self.storage_node_mut(primary_id)?
            .pool_mut()?
            .advance_committed_seq(tid, epoch, target_seq)?;
        self.storage_node_mut(sec_id)?
            .pool_mut()?
            .advance_committed_seq(tid, epoch, target_seq)?;

        for (seq, rec) in to_commit_truth {
            let label_by_sid: BTreeMap<SeriesId, Vec<CanonicalLabel>> = rec
                .all_batch_defs
                .iter()
                .map(|d| (d.series_id, d.canonical_labels.clone()))
                .collect();
            let mut truth_pts = Vec::with_capacity(rec.samples.len());
            for s in &rec.samples {
                if let Some(lbls) = label_by_sid.get(&s.series_id) {
                    truth_pts.push(CommittedTruthSample {
                        scope_id: rec.scope_id,
                        canonical_labels: lbls.clone(),
                        timestamp_ms: s.timestamp_ms,
                        value: s.value.clone(),
                        origin: s.origin,
                    });
                }
            }
            self.truth_by_tablet_seq.insert((tid, seq), truth_pts);
            self.acked_sub_batches.insert(
                (tid, RetryLedgerKey::new(rec.scope_id, rec.sub_batch_id)),
                SubBatchReceipt {
                    epoch,
                    tablet_seq: seq,
                },
            );
        }

        Ok(Some(hit_receipt))
    }

    fn execute_coalesced_node_write(
        &mut self,
        primary_id: NodeId,
        sub_batches: &[PlannedTabletSubBatch],
    ) -> Result<Vec<(ScopeGroupId, TabletId, SubBatchReceipt, bool)>, SimHarnessError> {
        let mut immediate_dedup: Vec<(ScopeGroupId, TabletId, SubBatchReceipt, bool)> = Vec::new();
        let mut to_submit: Vec<TabletWriteSubBatch> = Vec::new();
        let mut submit_meta: Vec<(ScopeGroupId, TabletId, PreparedReplicationRecord)> = Vec::new();

        {
            for sb in sub_batches {
                let p_node = self.storage_node(primary_id)?;
                let tid = sb.tablet_id;
                let fence = p_node.pool()?.tablet_fence_state(tid)?.clone();
                fence.check_epoch(sb.epoch)?;
                if fence.role != TabletRole::Primary || fence.installed_epoch != sb.epoch {
                    return Err(SimHarnessError::Contract(ContractError::RoleMismatch {
                        tablet_id: tid,
                        expected: TabletRole::Primary.as_str(),
                        actual: fence.role.as_str(),
                    }));
                }
                if p_node
                    .tablets
                    .get(&tid)
                    .is_some_and(|rt| rt.paused_for_cutover)
                {
                    return Err(SimHarnessError::Contract(ContractError::LeaseRevoked {
                        tablet_id: tid,
                        revoked_epoch: sb.epoch,
                    }));
                }
                // D2: normal dual-disk writes do not depend on a live D3 read lease when the
                // active pair is unchanged, and an active quorum-backed Leader always rejects
                // writes for an epoch superseded by a primary OR secondary-only reconfiguration
                // even before storage fences arrive. When the control plane is partitioned with
                // no reachable quorum, fall back to the local D3 lease.
                let write_authorized = match self.cp.check_active_primary_for_write(
                    primary_id,
                    sb.scope_group,
                    tid,
                    sb.epoch,
                    self.clock.now(),
                ) {
                    Some(ok) => ok,
                    None => p_node.has_valid_primary_lease(tid),
                };
                if !write_authorized {
                    return Err(SimHarnessError::Contract(ContractError::LeaseRevoked {
                        tablet_id: tid,
                        revoked_epoch: sb.epoch,
                    }));
                }

                // Check committed RetryLedger BEFORE allocating SeriesIds (D6)!
                let ledger_entries = p_node.pool()?.export_portable_retry_ledger(tid)?;
                let target_key = RetryLedgerKey::new(sb.scope_id, sb.sub_batch_id);
                if let Some(hit) = ledger_entries.iter().find(|e| e.key == target_key) {
                    if hit.payload_sha256 != sb.payload_sha256 {
                        return Err(SimHarnessError::Contract(
                            ContractError::PayloadDigestMismatch(Box::new(
                                hourwing_tablet_contract::PayloadDigestMismatchError {
                                    scope_id: sb.scope_id,
                                    sub_batch_id: sb.sub_batch_id,
                                    expected_sha256: hit.payload_sha256,
                                    actual_sha256: sb.payload_sha256,
                                },
                            )),
                        ));
                    }
                    if hit.receipt.tablet_seq > fence.committed_seq {
                        // Pending primary-only batch from an earlier transient secondary failure:
                        // if we are still in the same epoch and the secondary has recovered,
                        // finish replicating the pending prefix under the original batch identity.
                        if hit.receipt.epoch == sb.epoch {
                            if let Some(committed_receipt) = self
                                .try_finish_pending_retry_replication(
                                    primary_id,
                                    sb.scope_group,
                                    tid,
                                    sb.epoch,
                                    fence.committed_seq,
                                    hit.receipt,
                                )?
                            {
                                immediate_dedup.push((
                                    sb.scope_group,
                                    tid,
                                    committed_receipt,
                                    true,
                                ));
                                continue;
                            }
                        }
                        return Err(Self::primary_only_retry_error(
                            tid,
                            hit.receipt,
                            fence.committed_seq,
                        ));
                    }
                    immediate_dedup.push((sb.scope_group, tid, hit.receipt, true));
                    continue;
                }

                // The directory can commit a replacement before its manifest reaches disk.
                // Keep that interval free of new primary-only WAL records.
                let secondary = p_node.tablets.get(&tid).and_then(|rt| rt.secondary).ok_or(
                    ContractError::InvalidArgument("RF=2 secondary installation pending"),
                )?;
                if let Some(pool) = &self.storage_node(secondary)?.pool {
                    let peer = pool.tablet_fence_state(tid)?;
                    if peer.role != TabletRole::Secondary
                        || peer.installed_epoch != sb.epoch
                        || peer.fenced_epoch != sb.epoch
                    {
                        return Err(ContractError::InvalidArgument(
                            "RF=2 secondary is not installed in the write epoch",
                        )
                        .into());
                    }
                }
                let p_node = self.storage_node_mut(primary_id)?;
                let tentative_seq = TabletSeq(fence.durable_seq.0.saturating_add(1));
                let mut newly_allocated_defs = Vec::new();
                let mut all_defs_by_id = BTreeMap::new();
                let mut raw_samples = Vec::new();
                let mut timed_samples = Vec::new();
                let mut ordinals = SubBatchOrdinals::with_capacity(0);

                for s_item in &sb.series {
                    let alloc_origin = OriginSeq::new(sb.epoch, tentative_seq, 0);
                    let (def, is_new) = p_node.pool_mut()?.allocate_series(
                        tid,
                        sb.scope_id,
                        s_item.slot,
                        s_item.canonical_labels.clone(),
                        alloc_origin,
                    )?;
                    if is_new {
                        newly_allocated_defs.push(def.clone());
                    }
                    all_defs_by_id
                        .entry(def.series_id)
                        .or_insert_with(|| def.clone());

                    for smp in &s_item.samples {
                        raw_samples.push((def.series_id, smp.timestamp_ms, smp.value.clone()));
                        timed_samples.push(TimedSample {
                            series_id: def.series_id,
                            timestamp_ms: smp.timestamp_ms,
                            start_timestamp_ms: smp.start_timestamp_ms,
                            value: smp.value.clone(),
                            origin: OriginSeq::new(
                                sb.epoch,
                                tentative_seq,
                                ordinals.assign(def.series_id, smp.timestamp_ms),
                            ),
                        });
                    }
                }

                let all_batch_defs: Vec<SeriesDef> = all_defs_by_id.into_values().collect();
                to_submit.push(TabletWriteSubBatch {
                    tablet_id: tid,
                    epoch: sb.epoch,
                    scope_id: sb.scope_id,
                    sub_batch_id: sb.sub_batch_id,
                    payload_sha256: sb.payload_sha256,
                    series_defs: newly_allocated_defs.clone(),
                    samples: raw_samples,
                    exemplars: Vec::new(),
                });
                submit_meta.push((
                    sb.scope_group,
                    tid,
                    PreparedReplicationRecord {
                        scope_id: sb.scope_id,
                        sub_batch_id: sb.sub_batch_id,
                        payload_sha256: sb.payload_sha256,
                        newly_allocated_defs,
                        all_batch_defs,
                        samples: timed_samples,
                    },
                ));
            }
        }

        if to_submit.is_empty() {
            return Ok(immediate_dedup);
        }

        // 1) Coalesced Primary shared-WAL group commit (`1` fsync across all tablets on `primary_id`!)
        let write_outcome = self
            .storage_node_mut(primary_id)?
            .pool_mut()?
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: to_submit,
            });

        let mut sec_frames_by_node: BTreeMap<NodeId, Vec<TabletReplicateFrame>> = BTreeMap::new();
        let mut learner_frames_by_node: BTreeMap<NodeId, Vec<TabletReplicateFrame>> =
            BTreeMap::new();
        let mut pending_commits = Vec::new();

        for (res, (sg, tid, rec)) in write_outcome.results.into_iter().zip(submit_meta) {
            let ack = res?;
            if ack.deduplicated_from_ledger {
                let committed = self
                    .storage_node(primary_id)?
                    .pool()?
                    .tablet_fence_state(tid)?
                    .committed_seq;
                if ack.receipt.tablet_seq > committed {
                    let installed_epoch = self
                        .storage_node(primary_id)?
                        .pool()?
                        .tablet_fence_state(tid)?
                        .installed_epoch;
                    if ack.receipt.epoch == installed_epoch {
                        if let Some(committed_receipt) = self.try_finish_pending_retry_replication(
                            primary_id,
                            sg,
                            tid,
                            installed_epoch,
                            committed,
                            ack.receipt,
                        )? {
                            immediate_dedup.push((sg, tid, committed_receipt, true));
                            continue;
                        }
                    }
                    return Err(Self::primary_only_retry_error(tid, ack.receipt, committed));
                }
                immediate_dedup.push((sg, tid, ack.receipt, true));
                continue;
            }
            let seq = ack.receipt.tablet_seq;
            let ep = ack.receipt.epoch;

            // Inv4 global SeriesId uniqueness registration
            for d in &rec.all_batch_defs {
                if let Some(existing) = self.global_series_identities.get(&(tid, d.series_id)) {
                    if existing.0 != d.scope_id || existing.1 != d.canonical_labels {
                        return Err(SimHarnessError::InvariantViolation {
                            invariant: "Inv4GlobalSeriesIdUniqueness",
                            details: format!(
                                "SeriesId {:?} on {:?} rebound from {:?} to {:?}",
                                d.series_id,
                                tid,
                                existing,
                                (d.scope_id, &d.canonical_labels)
                            ),
                        });
                    }
                } else {
                    self.global_series_identities
                        .insert((tid, d.series_id), (d.scope_id, d.canonical_labels.clone()));
                }
            }

            let (sec_opt, sec_backfilling, learner_opt, cur_comm) = {
                let p_node = self.storage_node_mut(primary_id)?;
                let cur_comm = p_node.pool()?.tablet_fence_state(tid)?.committed_seq;
                let rt = p_node
                    .tablets
                    .get_mut(&tid)
                    .ok_or(SimHarnessError::Contract(ContractError::UnknownTablet(tid)))?;
                rt.frame_journal.insert(seq, rec.clone());
                (
                    rt.secondary,
                    rt.secondary_is_backfilling,
                    rt.learner,
                    cur_comm,
                )
            };

            if let Some(sec_id) = sec_opt {
                let inline_defs = if sec_backfilling {
                    rec.all_batch_defs.clone()
                } else {
                    rec.newly_allocated_defs.clone()
                };
                sec_frames_by_node
                    .entry(sec_id)
                    .or_default()
                    .push(TabletReplicateFrame {
                        tablet_id: tid,
                        epoch: ep,
                        tablet_seq: seq,
                        scope_id: rec.scope_id,
                        sub_batch_id: rec.sub_batch_id,
                        payload_sha256: rec.payload_sha256,
                        inline_series_defs: inline_defs,
                        samples: rec.samples.clone(),
                        exemplars: Vec::new(),
                        piggybacked_committed_seq: cur_comm,
                    });
            }

            if let Some(l_id) = learner_opt {
                learner_frames_by_node
                    .entry(l_id)
                    .or_default()
                    .push(TabletReplicateFrame {
                        tablet_id: tid,
                        epoch: ep,
                        tablet_seq: seq,
                        scope_id: rec.scope_id,
                        sub_batch_id: rec.sub_batch_id,
                        payload_sha256: rec.payload_sha256,
                        inline_series_defs: rec.all_batch_defs.clone(),
                        samples: rec.samples.clone(),
                        exemplars: Vec::new(),
                        piggybacked_committed_seq: cur_comm,
                    });
            }

            pending_commits.push((sg, tid, ack.receipt, sec_opt, rec));
        }

        // 2) Replicate to Secondaries (`RF=2` dual-disk persistence BEFORE advancing `committed_seq`!)
        let mut sec_durable_acks: BTreeMap<(NodeId, TabletId), TabletSeq> = BTreeMap::new();
        for (sec_id, frames) in sec_frames_by_node {
            let outcome = self
                .storage_node_mut(sec_id)?
                .pool_mut()?
                .apply_node_replicate_batch(NodeReplicateBatch { frames });
            for r in outcome.results {
                let rep_ack = r?;
                sec_durable_acks.insert((sec_id, rep_ack.tablet_id), rep_ack.durable_seq);
            }
        }

        // Tee live WAL tail to any D5 Learner (buffered in ReorderBuffer if snapshot not yet installed!)
        for (l_id, frames) in learner_frames_by_node {
            self.deliver_frames_to_learner(primary_id, l_id, frames)?;
        }

        // 3) Advance `committed_seq` on Primary & Secondary ONLY once BOTH disks durably hold `seq` (`Inv2`)!
        let mut finalized = immediate_dedup;
        for (sg, tid, receipt, sec_opt, rec) in pending_commits {
            let Some(sec_id) = sec_opt else {
                return Err(SimHarnessError::Contract(ContractError::InvalidArgument(
                    "RF=2 tablet missing active secondary for commit",
                )));
            };
            let sec_dur = sec_durable_acks
                .get(&(sec_id, tid))
                .copied()
                .unwrap_or(TabletSeq::ZERO);
            if sec_dur < receipt.tablet_seq {
                return Err(SimHarnessError::Contract(ContractError::StorageIo(
                    format!(
                        "secondary {sec_id:?} did not durably ack {tid:?} seq {}",
                        receipt.tablet_seq.0
                    ),
                )));
            }

            self.storage_node_mut(primary_id)?
                .pool_mut()?
                .advance_committed_seq(tid, receipt.epoch, receipt.tablet_seq)?;
            self.storage_node_mut(sec_id)?
                .pool_mut()?
                .advance_committed_seq(tid, receipt.epoch, receipt.tablet_seq)?;

            // Record truth ledger for Inv2, Inv3, Inv5, Inv6!
            let label_by_sid: BTreeMap<SeriesId, Vec<CanonicalLabel>> = rec
                .all_batch_defs
                .iter()
                .map(|d| (d.series_id, d.canonical_labels.clone()))
                .collect();
            let mut truth_pts = Vec::with_capacity(rec.samples.len());
            for s in &rec.samples {
                if let Some(lbls) = label_by_sid.get(&s.series_id) {
                    truth_pts.push(CommittedTruthSample {
                        scope_id: rec.scope_id,
                        canonical_labels: lbls.clone(),
                        timestamp_ms: s.timestamp_ms,
                        value: s.value.clone(),
                        origin: s.origin,
                    });
                }
            }
            self.truth_by_tablet_seq
                .insert((tid, receipt.tablet_seq), truth_pts);
            self.acked_sub_batches.insert(
                (tid, RetryLedgerKey::new(rec.scope_id, rec.sub_batch_id)),
                receipt,
            );
            finalized.push((sg, tid, receipt, false));
        }

        Ok(finalized)
    }

    fn deliver_frames_to_learner(
        &mut self,
        primary_id: NodeId,
        learner_id: NodeId,
        frames: Vec<TabletReplicateFrame>,
    ) -> Result<(), SimHarnessError> {
        let mut ready_to_apply = Vec::new();
        {
            let l_node = self.storage_node_mut(learner_id)?;
            for f in frames {
                let tid = f.tablet_id;
                let cur_durable = l_node.pool()?.tablet_fence_state(tid)?.durable_seq;
                let cur_ep = l_node.pool()?.tablet_fence_state(tid)?.installed_epoch;
                let Some(rt) = l_node.tablets.get_mut(&tid) else {
                    continue;
                };
                let snap_ready = rt
                    .learner_snapshot_cut
                    .is_some_and(|cut| cur_durable >= cut);
                if !snap_ready || f.tablet_seq.0 > cur_durable.0 + 1 {
                    rt.reorder_buffer.insert(f);
                } else if f.tablet_seq.0 == cur_durable.0 + 1 {
                    ready_to_apply.push(f);
                    let next = TabletSeq(cur_durable.0 + 2);
                    let drained = rt.reorder_buffer.drain_contiguous(next, cur_ep);
                    ready_to_apply.extend(drained);
                }
            }
            if !ready_to_apply.is_empty() {
                let out = l_node
                    .pool_mut()?
                    .apply_node_replicate_batch(NodeReplicateBatch {
                        frames: ready_to_apply,
                    });
                for r in out.results {
                    let ack = r?;
                    if let Some(rt) = l_node.tablets.get_mut(&ack.tablet_id) {
                        rt.learner_durable_seq = ack.durable_seq;
                    }
                }
            }
        }

        // Sync learner_durable_seq view on primary metadata
        let updates: Vec<(TabletId, TabletSeq)> = self
            .storage_node(learner_id)?
            .tablets
            .iter()
            .map(|(&tid, rt)| (tid, rt.learner_durable_seq))
            .collect();
        if let Ok(p_node) = self.storage_node_mut(primary_id) {
            for (tid, dur) in updates {
                if let Some(prt) = p_node.tablets.get_mut(&tid) {
                    if prt.learner == Some(learner_id) {
                        prt.learner_durable_seq = dur;
                    }
                }
            }
        }
        Ok(())
    }

    /// Executes a strong-consistent range query `[start_ms, end_ms]` for `route_key` through
    /// [`StatelessRouter`] (`PrimaryLease` default, or `SecondaryOffload` when `min_visible_seq` is `Some`),
    /// verifying `Inv5`, `Inv8`, and `Inv9` against the black-box truth ledger!
    pub fn query_range_for_route_key(
        &mut self,
        route_key: &RouteKey,
        start_ms: i64,
        end_ms: i64,
        min_visible_seq: Option<TabletSeq>,
    ) -> Result<ClusterQueryResult, SimHarnessError> {
        self.send_all_heartbeats()?;
        self.refresh_router()?;

        let auth = self.router.auth_policy().authorize_read(
            &QueryScopeRequest::SingleRoute(Some(route_key.clone())),
            None,
            self.router.snapshot(),
        )?;
        let scope_id = auth.authorized_scopes[0];
        let plan = plan_query_fanout(
            &auth,
            start_ms,
            end_ms,
            0,
            min_visible_seq,
            &QueryAstSummary::raw_selector(),
            64 * 1024 * 1024,
            self.router.snapshot(),
        )?;

        let mut merged_lww: BTreeMap<(Vec<CanonicalLabel>, i64), (SampleValue, OriginSeq)> =
            BTreeMap::new();
        let mut observed = Vec::with_capacity(plan.tablet_reads.len());
        let mut max_wm = TabletSeq::ZERO;

        for tr_read in &plan.tablet_reads {
            let (wm, pts) = self.execute_single_tablet_read(tr_read, scope_id)?;
            observed.push((
                (scope_id, tr_read.scope_group, tr_read.tablet_id),
                wm.committed_seq,
            ));
            max_wm = max_wm.max(wm.committed_seq);
            for (lbls, ts, val, origin) in pts {
                match merged_lww.get_mut(&(lbls.clone(), ts)) {
                    Some(cur) if origin >= cur.1 => *cur = (val, origin),
                    None => {
                        merged_lww.insert((lbls, ts), (val, origin));
                    }
                    _ => {}
                }
            }
        }

        let mut series_points: BTreeMap<Vec<CanonicalLabel>, Vec<(i64, SampleValue)>> =
            BTreeMap::new();
        for ((lbls, ts), (val, _)) in merged_lww {
            series_points.entry(lbls).or_default().push((ts, val));
        }

        self.finish_read(observed)?;
        Ok(ClusterQueryResult {
            scope_id,
            max_watermark_seq: max_wm,
            series_points,
        })
    }

    /// Evaluates a PromQL instant lookback query across `T_switch` using `stitch_cross_switch_instant_sample`.
    pub fn query_instant_stitched_for_route_key(
        &mut self,
        route_key: &RouteKey,
        eval_ts_ms: i64,
        lookback_ms: i64,
    ) -> Result<BTreeMap<Vec<CanonicalLabel>, SampleValue>, SimHarnessError> {
        self.send_all_heartbeats()?;
        self.refresh_router()?;

        let auth = self.router.auth_policy().authorize_read(
            &QueryScopeRequest::SingleRoute(Some(route_key.clone())),
            None,
            self.router.snapshot(),
        )?;
        let scope_id = auth.authorized_scopes[0];
        let plan = plan_query_fanout(
            &auth,
            eval_ts_ms,
            eval_ts_ms,
            lookback_ms,
            None,
            &QueryAstSummary::raw_selector(),
            64 * 1024 * 1024,
            self.router.snapshot(),
        )?;

        let mut shared_by_series: BTreeMap<Vec<CanonicalLabel>, Vec<(i64, SampleValue)>> =
            BTreeMap::new();
        let mut dedicated_by_series: BTreeMap<Vec<CanonicalLabel>, Vec<(i64, SampleValue)>> =
            BTreeMap::new();

        let mut observed = Vec::with_capacity(plan.tablet_reads.len());
        for tr_read in &plan.tablet_reads {
            let (wm, pts) = self.execute_single_tablet_read(tr_read, scope_id)?;
            observed.push((
                (scope_id, tr_read.scope_group, tr_read.tablet_id),
                wm.committed_seq,
            ));
            let dest = if tr_read.scope_group.is_shared() {
                &mut shared_by_series
            } else {
                &mut dedicated_by_series
            };
            for (lbls, ts, val, _) in pts {
                dest.entry(lbls).or_default().push((ts, val));
            }
        }

        let mut all_keys: BTreeSet<Vec<CanonicalLabel>> = BTreeSet::new();
        all_keys.extend(shared_by_series.keys().cloned());
        all_keys.extend(dedicated_by_series.keys().cloned());

        let mut out = BTreeMap::new();
        for key in all_keys {
            let s_pts = shared_by_series.get(&key).map_or(&[][..], Vec::as_slice);
            let d_pts = dedicated_by_series.get(&key).map_or(&[][..], Vec::as_slice);
            if let Some(winner) =
                stitch_cross_switch_instant_sample(s_pts, d_pts, eval_ts_ms, lookback_ms)
            {
                out.insert(key, winner);
            }
        }
        self.finish_read(observed)?;
        Ok(out)
    }

    /// Validate the actual served watermarks as a unit before publishing a successful read.
    fn finish_read(
        &mut self,
        observed: Vec<(ScopedTablet, TabletSeq)>,
    ) -> Result<(), SimHarnessError> {
        for (key, seq) in &observed {
            if let Some(previous) = self.read_floors.get(key).filter(|previous| seq < *previous) {
                return Err(SimHarnessError::InvariantViolation {
                    invariant: "Inv9ReadMonotonicity",
                    details: format!("{key:?} served {seq:?} after {previous:?}"),
                });
            }
            if let Some(ack) = self.client_acks.get(key).filter(|ack| seq < *ack) {
                return Err(SimHarnessError::InvariantViolation {
                    invariant: "Inv5ReadCompletenessFailClosed",
                    details: format!("{key:?} served {seq:?} below client receipt {ack:?}"),
                });
            }
        }
        self.read_floors.extend(observed);
        Ok(())
    }

    fn execute_single_tablet_read(
        &self,
        planned: &PlannedTabletRead,
        scope_id: ScopeId,
    ) -> Result<(ReadWatermark, Vec<ReadRow>), SimHarnessError> {
        let node = self.storage_node(planned.target_node)?;
        let pool = node.pool()?;
        let tid = planned.tablet_id;
        let fence = pool.tablet_fence_state(tid)?;

        let wm = match planned.role {
            SelectedReadRole::PrimaryLease => {
                if fence.role != TabletRole::Primary {
                    return Err(SimHarnessError::Contract(ContractError::RoleMismatch {
                        tablet_id: tid,
                        expected: TabletRole::Primary.as_str(),
                        actual: fence.role.as_str(),
                    }));
                }
                let rt = node
                    .tablets
                    .get(&tid)
                    .ok_or(ContractError::UnknownTablet(tid))?;
                // Gate 1 of 2: check lease BEFORE opening disk ReadView!
                let ticket = rt.lease.check_before_read(
                    planned.watermark.epoch,
                    fence.committed_seq,
                    Some(planned.watermark.committed_seq),
                    self.clock.as_ref(),
                )?;
                let verified_wm = rt.lease.check_before_return(&ticket, self.clock.as_ref())?;
                verified_wm
            }
            SelectedReadRole::SecondaryOffload => {
                if fence.role != TabletRole::Secondary {
                    return Err(SimHarnessError::Contract(ContractError::RoleMismatch {
                        tablet_id: tid,
                        expected: TabletRole::Secondary.as_str(),
                        actual: fence.role.as_str(),
                    }));
                }
                fence.check_epoch(planned.watermark.epoch)?;
                if fence.committed_seq < planned.watermark.committed_seq {
                    return Err(SimHarnessError::Contract(
                        ContractError::ReadWatermarkNotReached {
                            tablet_id: tid,
                            committed_seq: fence.committed_seq,
                            required_seq: planned.watermark.committed_seq,
                        },
                    ));
                }
                ReadWatermark::new(fence.installed_epoch, fence.committed_seq)
            }
        };

        let cov = pool.tablet_coverage(tid)?;
        let mut collected = Vec::new();
        match cov.evaluate_query(wm.committed_seq, planned.effective_time_range) {
            CoverageCheck::Complete => {}
            CoverageCheck::WatermarkLagging {
                committed_seq,
                required_seq,
            } => {
                return Err(SimHarnessError::Contract(
                    ContractError::ReadWatermarkNotReached {
                        tablet_id: tid,
                        committed_seq,
                        required_seq,
                    },
                ));
            }
            CoverageCheck::Gap(gap) => {
                if let Some(fb) = &planned.historical_fallback {
                    let donor_pts = self.read_historical_from_donor(
                        fb.donor_node,
                        tid,
                        scope_id,
                        wm.committed_seq,
                        planned.effective_time_range,
                    )?;
                    collected.extend(donor_pts);
                } else {
                    return Err(SimHarnessError::Contract(ContractError::CoverageGap(
                        Box::new(gap),
                    )));
                }
            }
        }

        let view = pool.open_read_view(tid, scope_id, wm)?;
        for def in view.visible_series() {
            // Inv7 / Zero Cross-Tenant Leakage check!
            if def.scope_id != scope_id {
                return Err(SimHarnessError::InvariantViolation {
                    invariant: "Inv7ScopeIsolation",
                    details: format!(
                        "ReadView for {scope_id:?} leaked series from {:?}",
                        def.scope_id
                    ),
                });
            }
            if def.first_origin.tablet_seq > fence.committed_seq.0 {
                return Err(SimHarnessError::InvariantViolation {
                    invariant: "Inv8CommittedOnlyVisibility",
                    details: format!(
                        "uncommitted SeriesDef seq={} > committed={} visible on {:?}",
                        def.first_origin.tablet_seq, fence.committed_seq.0, planned.target_node
                    ),
                });
            }
            for s in view.query_series_samples(def.series_id, planned.effective_time_range)? {
                if s.origin.tablet_seq > wm.committed_seq.0 {
                    return Err(SimHarnessError::InvariantViolation {
                        invariant: "Inv8CommittedOnlyVisibility",
                        details: format!(
                            "uncommitted sample seq={} > wm={} visible on {:?}",
                            s.origin.tablet_seq, wm.committed_seq.0, planned.target_node
                        ),
                    });
                }
                collected.push((
                    def.canonical_labels.clone(),
                    s.timestamp_ms,
                    s.value,
                    s.origin,
                ));
            }
        }

        // Inv5 Exact per-tablet LWW check against black-box truth ledger up to `wm.committed_seq`!
        self.verify_tablet_read_against_truth(
            tid,
            scope_id,
            wm.committed_seq,
            planned.effective_time_range,
            &collected,
        )?;

        Ok((wm, collected))
    }

    fn read_historical_from_donor(
        &self,
        donor_id: NodeId,
        tablet_id: TabletId,
        scope_id: ScopeId,
        max_watermark_seq: TabletSeq,
        query_range: TimeRange,
    ) -> Result<Vec<ReadRow>, SimHarnessError> {
        let donor = self.storage_node(donor_id)?;
        let pool = donor.pool()?;
        let fence = pool.tablet_fence_state(tablet_id)?;
        let max_seq = fence.committed_seq.min(max_watermark_seq);
        if max_seq == TabletSeq::ZERO {
            return Ok(Vec::new());
        }
        let selector = LogicalSliceSelector {
            scope_group: donor
                .tablets
                .get(&tablet_id)
                .map_or(ScopeGroupId::SHARED, |rt| rt.scope_group),
            tablet_id,
            slot_range: fence.slot_range,
            scope_filter: Some(scope_id),
            seq_range: SeqRange::new(TabletSeq::FIRST, max_seq)?,
            time_range: query_range,
        };
        let (_, chunks) = pool.export_logical_slice(&selector)?;
        let mut pts = Vec::new();
        for c in chunks {
            if c.scope_id != scope_id {
                continue;
            }
            let defs_by_id: BTreeMap<SeriesId, Vec<CanonicalLabel>> = c
                .series_defs
                .into_iter()
                .map(|d| (d.series_id, d.canonical_labels))
                .collect();
            for s in c.samples {
                if let Some(lbls) = defs_by_id.get(&s.series_id) {
                    pts.push((lbls.clone(), s.timestamp_ms, s.value, s.origin));
                }
            }
        }
        Ok(pts)
    }

    fn verify_tablet_read_against_truth(
        &self,
        tablet_id: TabletId,
        scope_id: ScopeId,
        up_to_seq: TabletSeq,
        query_range: TimeRange,
        actual_raw: &[(Vec<CanonicalLabel>, i64, SampleValue, OriginSeq)],
    ) -> Result<(), SimHarnessError> {
        let mut expected: BTreeMap<(Vec<CanonicalLabel>, i64), (SampleValue, OriginSeq)> =
            BTreeMap::new();
        if up_to_seq >= TabletSeq::FIRST {
            for ((_, _), samples) in self
                .truth_by_tablet_seq
                .range((tablet_id, TabletSeq::FIRST)..=(tablet_id, up_to_seq))
            {
                for s in samples {
                    if s.scope_id != scope_id
                        || s.timestamp_ms < query_range.min_ts
                        || s.timestamp_ms > query_range.max_ts
                    {
                        continue;
                    }
                    let k = (s.canonical_labels.clone(), s.timestamp_ms);
                    match expected.get_mut(&k) {
                        Some(cur) if s.origin >= cur.1 => *cur = (s.value.clone(), s.origin),
                        None => {
                            expected.insert(k, (s.value.clone(), s.origin));
                        }
                        _ => {}
                    }
                }
            }
        }

        let mut actual: BTreeMap<(Vec<CanonicalLabel>, i64), (SampleValue, OriginSeq)> =
            BTreeMap::new();
        for (lbls, ts, val, origin) in actual_raw {
            let k = (lbls.clone(), *ts);
            match actual.get_mut(&k) {
                Some(cur) if *origin >= cur.1 => *cur = (val.clone(), *origin),
                None => {
                    actual.insert(k, (val.clone(), *origin));
                }
                _ => {}
            }
        }

        if actual != expected {
            return Err(SimHarnessError::InvariantViolation {
                invariant: "Inv5ReadCompletenessFailClosed",
                details: format!(
                    "tablet {tablet_id:?} scope {scope_id:?} read at seq={} disagrees with truth ledger: actual_len={} expected_len={}",
                    up_to_seq.0,
                    actual.len(),
                    expected.len()
                ),
            });
        }
        Ok(())
    }

    /// Triggers L0 checkpointing (`HWTBL0P1`) and L0->L1 single-scope compaction (`HWPART01`) across all online nodes.
    pub fn checkpoint_and_compact_all(&mut self) -> Result<(usize, usize), SimHarnessError> {
        let mut l0_created = 0usize;
        let mut l1_created = 0usize;
        let node_ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for nid in node_ids {
            let Some(node) = self.nodes.get_mut(&nid) else {
                continue;
            };
            let Some(pool) = node.pool.as_mut() else {
                continue;
            };
            pool.sim_step_seal_head(None)?;
            let l0s = pool.sim_step_checkpoint_l0()?;
            l0_created += l0s.len();
            let tids: Vec<TabletId> = l0s
                .iter()
                .map(|m| m.tablet_id)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            for tid in tids {
                let ids = pool.l0_part_ids(tid)?;
                if !ids.is_empty() {
                    let l1s = pool.compact_l0_batch_to_l1(tid, &ids)?;
                    l1_created += l1s.len();
                }
            }
        }
        Ok((l0_created, l1_created))
    }

    /// Checkpoints staging memory into `HWTBL0P1` L0 parts on `node_id` without compacting to L1 yet.
    pub fn checkpoint_l0_on_node(&mut self, node_id: NodeId) -> Result<usize, SimHarnessError> {
        let pool = self.storage_node_mut(node_id)?.pool_mut()?;
        pool.sim_step_seal_head(None)?;
        let metas = pool.sim_step_checkpoint_l0()?;
        Ok(metas.len())
    }

    // =======================================================================
    // D5 5-Step Whole-Tablet `Learner` Migration (Primary & Secondary!)
    // =======================================================================

    /// D5 Step 1: Registers migration intent in `openraft`, enrolls `target_node` as `Learner` on
    /// its `PersistentTabletPool`, and attaches live WAL-tail streaming from active Primary.
    pub fn migration_step1_register_learner(
        &mut self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        source_node: NodeId,
        target_node: NodeId,
    ) -> Result<MigrationSession, SimHarnessError> {
        let leader = self.cp.active_leader()?;
        let cat = leader.store().catalog_snapshot();
        let Some(t_rec) = cat.tablets.get(&(scope_group.0, tablet_id.0)) else {
            return Err(SimHarnessError::Contract(ContractError::UnknownTablet(
                tablet_id,
            )));
        };
        let primary_id = NodeId(t_rec.primary);
        let secondary_id = t_rec
            .secondary
            .map(NodeId)
            .ok_or(SimHarnessError::Contract(ContractError::InvalidArgument(
                "tablet has no secondary",
            )))?;
        let migrating_primary = source_node == primary_id;
        let companion_node = if migrating_primary {
            secondary_id
        } else {
            primary_id
        };

        let (slot_range, snapshot_cut_seq, portable_ledger) = {
            let p_pool = self.storage_node(primary_id)?.pool()?;
            let fence = p_pool.tablet_fence_state(tablet_id)?;
            let ledger = p_pool.export_portable_retry_ledger(tablet_id)?;
            (fence.slot_range, fence.committed_seq, ledger)
        };

        let (start_epoch, _) = leader.register_migration(
            scope_group,
            tablet_id,
            source_node,
            target_node,
            snapshot_cut_seq,
        )?;

        // Enroll `target_node` as `TabletRole::Learner` (`visible_series()` is strictly hidden by `Inv8`!)
        {
            let tgt = self.storage_node_mut(target_node)?;
            tgt.register_tablet_replica(
                TabletRegistration::standard(
                    scope_group,
                    tablet_id,
                    slot_range,
                    start_epoch,
                    TabletRole::Learner,
                    CoverageManifest::new_full(scope_group, tablet_id, slot_range, start_epoch),
                ),
                None,
                false,
            )?;
            if !portable_ledger.is_empty() {
                tgt.pool_mut()?
                    .install_portable_retry_ledger(tablet_id, &portable_ledger)?;
            }
            if let Some(rt) = tgt.tablets.get_mut(&tablet_id) {
                rt.learner_snapshot_cut = Some(snapshot_cut_seq);
            }
        }

        // Attach Learner to active Primary so concurrent foreground writes `(snapshot_cut_seq + 1)..`
        // stream into `target_node`'s `ReorderBuffer` during Step 2!
        if let Some(prt) = self
            .storage_node_mut(primary_id)?
            .tablets
            .get_mut(&tablet_id)
        {
            prt.learner = Some(target_node);
            prt.learner_snapshot_cut = Some(snapshot_cut_seq);
            prt.learner_durable_seq = TabletSeq::ZERO;
        }

        Ok(MigrationSession {
            scope_group,
            tablet_id,
            slot_range,
            start_epoch,
            source_node,
            target_node,
            companion_node,
            migrating_primary,
            snapshot_cut_seq,
        })
    }

    /// D5 Step 2: Exports a fixed-manifest logical slice (`1..=snapshot_cut_seq`) from `source_node`'s
    /// `PersistentTabletPool` (reading across `HWPART01` L1, `HWTBL0P1` L0, and WAL staging).
    pub fn migration_step2_export_slice(
        &self,
        session: &MigrationSession,
    ) -> Result<Option<(LogicalSliceHeader, Vec<LogicalSliceChunk>)>, SimHarnessError> {
        if session.snapshot_cut_seq == TabletSeq::ZERO {
            return Ok(None);
        }
        let selector = LogicalSliceSelector {
            scope_group: session.scope_group,
            tablet_id: session.tablet_id,
            slot_range: session.slot_range,
            scope_filter: None,
            seq_range: SeqRange::new(TabletSeq::FIRST, session.snapshot_cut_seq)?,
            time_range: CoverageManifest::ALL_TIME,
        };
        let exported = self
            .storage_node(session.source_node)?
            .pool()?
            .export_logical_slice(&selector)?;
        Ok(Some(exported))
    }

    /// D5 Step 3: Verifies `content_sha256` & installs the logical slice on `target_node`'s `Learner`,
    /// then drains/catches up all concurrent WAL tail writes `(snapshot_cut_seq + 1)..`.
    pub fn migration_step3_install_slice_and_catchup_tail(
        &mut self,
        session: &MigrationSession,
        slice: Option<&(LogicalSliceHeader, Vec<LogicalSliceChunk>)>,
    ) -> Result<CoverageMilestone, SimHarnessError> {
        let tid = session.tablet_id;
        let milestone = if let Some((header, chunks)) = slice {
            self.storage_node_mut(session.target_node)?
                .pool_mut()?
                .install_logical_slice(header, chunks)?
        } else {
            CoverageMilestone {
                scope_group: session.scope_group,
                tablet_id: tid,
                epoch: session.start_epoch,
                committed_seq: TabletSeq::ZERO,
                remaining_pending_time_ranges: Vec::new(),
                fully_caught_up: true,
            }
        };

        // Drain any concurrent WAL tail frames buffered in `ReorderBuffer` or Primary's `frame_journal`!
        let primary_id = if session.migrating_primary {
            session.source_node
        } else {
            session.companion_node
        };
        let tail_frames: Vec<TabletReplicateFrame> = {
            let l_dur = self
                .storage_node(session.target_node)?
                .pool()?
                .tablet_fence_state(tid)?
                .durable_seq;
            let p_node = self.storage_node(primary_id)?;
            let p_comm = p_node.pool()?.tablet_fence_state(tid)?.committed_seq;
            let mut frames = Vec::new();
            if let Some(prt) = p_node.tablets.get(&tid) {
                for (&seq, rec) in prt.frame_journal.range(TabletSeq(l_dur.0 + 1)..) {
                    frames.push(TabletReplicateFrame {
                        tablet_id: tid,
                        epoch: session.start_epoch,
                        tablet_seq: seq,
                        scope_id: rec.scope_id,
                        sub_batch_id: rec.sub_batch_id,
                        payload_sha256: rec.payload_sha256,
                        inline_series_defs: rec.all_batch_defs.clone(),
                        samples: rec.samples.clone(),
                        exemplars: Vec::new(),
                        piggybacked_committed_seq: p_comm,
                    });
                }
            }
            frames
        };
        if !tail_frames.is_empty() {
            self.deliver_frames_to_learner(primary_id, session.target_node, tail_frames)?;
        } else {
            // Also drain buffered contiguous frames if `install_logical_slice` bridged the gap!
            let drained = {
                let tgt = self.storage_node_mut(session.target_node)?;
                let fence = tgt.pool()?.tablet_fence_state(tid)?.clone();
                tgt.tablets
                    .get_mut(&tid)
                    .map(|rt| {
                        rt.reorder_buffer.drain_contiguous(
                            TabletSeq(fence.durable_seq.0 + 1),
                            fence.installed_epoch,
                        )
                    })
                    .unwrap_or_default()
            };
            if !drained.is_empty() {
                let out = self
                    .storage_node_mut(session.target_node)?
                    .pool_mut()?
                    .apply_node_replicate_batch(NodeReplicateBatch { frames: drained });
                for r in out.results {
                    let ack = r?;
                    if let Some(rt) = self
                        .storage_node_mut(session.target_node)?
                        .tablets
                        .get_mut(&ack.tablet_id)
                    {
                        rt.learner_durable_seq = ack.durable_seq;
                    }
                }
            }
        }

        Ok(milestone)
    }

    /// D5 Step 4: Revokes outgoing Primary's monotonic read lease (`RevokeLeaseAck` -> `confirm_lease_revoked`),
    /// commits atomic `Epoch` bump & configuration cutover in `openraft`, isolates `source_node` as
    /// `TabletRole::RetainedSource`, promotes `target_node`, and refreshes `StatelessRouter`.
    pub fn migration_step4_revoke_lease_and_cutover(
        &mut self,
        session: &MigrationSession,
    ) -> Result<Epoch, SimHarnessError> {
        let tid = session.tablet_id;
        let primary_id = if session.migrating_primary {
            session.source_node
        } else {
            session.companion_node
        };

        // 1) Pause Primary writes & revoke lease if migrating Primary
        let cutover_seq = {
            let p_node = self.storage_node_mut(primary_id)?;
            let fence = p_node.pool()?.tablet_fence_state(tid)?.clone();
            if let Some(rt) = p_node.tablets.get_mut(&tid) {
                rt.paused_for_cutover = true;
                if session.migrating_primary {
                    let ack = rt.lease.revoke(session.start_epoch);
                    let now = self.clock.now();
                    self.cp
                        .confirm_lease_revoked(primary_id, tid, ack.revoked_up_to_epoch, now)?;
                }
            }
            fence.committed_seq
        };

        // Ensure target Learner has caught up to `cutover_seq`
        let tgt_durable = self
            .storage_node(session.target_node)?
            .pool()?
            .tablet_fence_state(tid)?
            .durable_seq;
        if tgt_durable < cutover_seq {
            return Err(SimHarnessError::Contract(
                ContractError::ReadWatermarkNotReached {
                    tablet_id: tid,
                    committed_seq: tgt_durable,
                    required_seq: cutover_seq,
                },
            ));
        }

        // 2) Commit epoch bump & cutover in `openraft`
        let now = self.clock.now();
        let leader = self.cp.active_leader()?;
        let (new_epoch, _) = leader.cutover_migration(
            session.scope_group,
            tid,
            session.start_epoch,
            cutover_seq,
            now,
        )?;

        // 3) Isolate `source_node` into `TabletRole::RetainedSource` (keeping disk replica until Step 5!)
        {
            let src = self.storage_node_mut(session.source_node)?;
            src.pool_mut()?.fence_tablet(tid, new_epoch)?;
            src.pool_mut()?.mark_retained_source(tid, None)?;
            if let Some(rt) = src.tablets.get_mut(&tid) {
                let _ = rt.lease.revoke(new_epoch);
                rt.secondary = None;
                rt.learner = None;
                rt.paused_for_cutover = false;
            }
        }

        // 4) Reconfigure `companion_node` & promote `target_node` on `PersistentTabletPool`
        if session.migrating_primary {
            self.primary_by_epoch
                .insert((tid, new_epoch), session.target_node);
            {
                let comp = self.storage_node_mut(session.companion_node)?;
                comp.pool_mut()?.advance_incumbent_epoch(tid, new_epoch)?;
                if let Some(rt) = comp.tablets.get_mut(&tid) {
                    rt.secondary = None;
                    rt.learner = None;
                    rt.paused_for_cutover = false;
                }
            }
            {
                let tgt = self.storage_node_mut(session.target_node)?;
                tgt.pool_mut()?
                    .promote_learner_to_secondary(tid, session.start_epoch)?;
                let _ = tgt.pool_mut()?.promote_to_primary(tid, new_epoch)?;
                if let Some(rt) = tgt.tablets.get_mut(&tid) {
                    rt.secondary = Some(session.companion_node);
                    rt.secondary_is_backfilling = false;
                    rt.learner = None;
                    rt.learner_snapshot_cut = None;
                    rt.paused_for_cutover = false;
                }
            }
        } else {
            self.primary_by_epoch
                .insert((tid, new_epoch), session.companion_node);
            {
                let tgt = self.storage_node_mut(session.target_node)?;
                tgt.pool_mut()?
                    .promote_learner_to_secondary(tid, new_epoch)?;
                tgt.pool_mut()?
                    .advance_committed_seq(tid, new_epoch, cutover_seq)?;
                if let Some(rt) = tgt.tablets.get_mut(&tid) {
                    rt.secondary = None;
                    rt.learner = None;
                    rt.learner_snapshot_cut = None;
                    rt.paused_for_cutover = false;
                }
            }
            {
                let comp = self.storage_node_mut(session.companion_node)?;
                comp.pool_mut()?.advance_incumbent_epoch(tid, new_epoch)?;
                if let Some(rt) = comp.tablets.get_mut(&tid) {
                    rt.secondary = Some(session.target_node);
                    rt.secondary_is_backfilling = false;
                    rt.learner = None;
                    rt.learner_snapshot_cut = None;
                    rt.paused_for_cutover = false;
                }
            }
        }

        self.send_all_heartbeats()?;
        self.refresh_router()?;
        Ok(new_epoch)
    }

    /// D5 Step 5: Optionally records the new active pair's `CoverageMilestone` in `openraft`,
    /// verifies the `Inv7` dual-replica logical coverage barrier, and ONLY after `openraft` commits
    /// `CompleteMigrationReclaim` physically removes `source_node`'s replica (`remove_tablet`),
    /// releasing its `checkpoint_cut_seq` pin from `source_node.pool().wal_tracker()`.
    pub fn migration_step5_verify_coverage_and_reclaim_source(
        &mut self,
        session: &MigrationSession,
        record_coverage_milestones_first: bool,
    ) -> Result<(), SimHarnessError> {
        let tid = session.tablet_id;
        let leader = self.cp.active_leader()?;

        if record_coverage_milestones_first {
            let (new_p, new_s) = if session.migrating_primary {
                (session.target_node, session.companion_node)
            } else {
                (session.companion_node, session.target_node)
            };
            for member in [new_p, new_s] {
                let (ep, comm, caught_up) = {
                    let pool = self.storage_node(member)?.pool()?;
                    let f = pool.tablet_fence_state(tid)?;
                    let c = pool.tablet_coverage(tid)?;
                    (f.installed_epoch, f.committed_seq, c.is_fully_caught_up())
                };
                leader.record_coverage_milestone_for_replica(
                    member,
                    CoverageMilestone {
                        scope_group: session.scope_group,
                        tablet_id: tid,
                        epoch: ep,
                        committed_seq: comm,
                        remaining_pending_time_ranges: Vec::new(),
                        fully_caught_up: caught_up,
                    },
                )?;
            }
        }

        // Will return `Err(ControlPlaneError::InvalidMutation(...))` if dual coverage is NOT yet verified!
        leader.complete_migration_reclaim(session.scope_group, tid, session.source_node)?;

        // Physically reclaim `source_node`'s retained tablet replica on `PersistentTabletPool`!
        {
            let src = self.storage_node_mut(session.source_node)?;
            src.pool_mut()?.remove_tablet(tid)?;
            src.tablets.remove(&tid);
        }
        self.refresh_router()?;
        Ok(())
    }

    /// Convenience helper running all 5 D5 migration steps end-to-end.
    pub fn run_full_tablet_migration(
        &mut self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        source_node: NodeId,
        target_node: NodeId,
    ) -> Result<Epoch, SimHarnessError> {
        let s1 = self.migration_step1_register_learner(
            scope_group,
            tablet_id,
            source_node,
            target_node,
        )?;
        let slice = self.migration_step2_export_slice(&s1)?;
        self.migration_step3_install_slice_and_catchup_tail(&s1, slice.as_ref())?;
        let new_ep = self.migration_step4_revoke_lease_and_cutover(&s1)?;
        self.migration_step5_verify_coverage_and_reclaim_source(&s1, true)?;
        Ok(new_ep)
    }

    // =======================================================================
    // `CrashFs` Power-Loss Crash, Failover (`BackfillingSecondary`) & Reboot
    // =======================================================================

    /// Changes the capacity of a node's disk, e.g. to fill it up in a disk-full test.
    pub fn set_node_disk_limits(
        &mut self,
        node_id: NodeId,
        limits: CrashLimits,
    ) -> Result<(), SimHarnessError> {
        let node = self.storage_node_mut(node_id)?;
        if let Some(image) = &node.crashed_image {
            // Free space for a retry without opening the pool or consuming its durable image.
            let disk = image.recover();
            disk.set_limits(limits);
            node.crashed_image = Some(disk.crash_image());
        } else {
            node.fs.set_limits(limits);
        }
        Ok(())
    }

    /// Live disk usage `(file bytes, inodes)` of every online node.
    pub fn disk_usage(&self) -> BTreeMap<NodeId, (usize, usize)> {
        self.nodes
            .iter()
            .filter(|(_, n)| n.is_online())
            .map(|(&nid, n)| (nid, n.fs.usage()))
            .collect()
    }

    /// Simulates a sudden power cut on `node_id`: captures `CrashFs::crash_image()` (retaining ONLY
    /// fsynced durable bytes and dropping unsynced page-cache writes), drops the live pool session,
    /// and marks `node_id` DOWN in `openraft`.
    pub fn crash_node_power_loss(&mut self, node_id: NodeId) -> Result<(), SimHarnessError> {
        {
            let node = self.storage_node_mut(node_id)?;
            let durable_img = node.fs.crash_image();
            node.crashed_image = Some(durable_img);
            node.pool = None;
            node.tablets.clear();
        }
        self.cp.set_node_membership(node_id, false)?;
        self.refresh_router()?;
        Ok(())
    }

    /// Simulates a graceful planned stop (`SIGTERM` departure): revokes every primary lease held
    /// by `node_id` with the control-plane leader, snapshots its clean disk image, marks it DOWN,
    /// and immediately reconfigures its tablets onto the surviving nodes WITHOUT waiting out the
    /// unplanned 8-second lease timeout.
    pub fn planned_stop_node(
        &mut self,
        node_id: NodeId,
    ) -> Result<Vec<(TabletId, Epoch)>, SimHarnessError> {
        let now = self.clock.now();
        let cat = self.cp.active_leader()?.store().catalog_snapshot();
        for t in cat.tablets.values() {
            if t.primary == node_id.0 {
                let tid = TabletId(t.tablet_id);
                if let Some(rt) = self.storage_node_mut(node_id)?.tablets.get_mut(&tid) {
                    let _ = rt.lease.revoke(Epoch(t.epoch));
                }
                self.cp
                    .confirm_lease_revoked(node_id, tid, Epoch(t.epoch), now)?;
            }
        }
        {
            let node = self.storage_node_mut(node_id)?;
            let durable_img = node.fs.crash_image();
            node.crashed_image = Some(durable_img);
            node.pool = None;
            node.tablets.clear();
        }
        self.cp.set_node_membership(node_id, false)?;
        self.refresh_router()?;
        // Planned lease revocation allows immediate failover at the same clock instant.
        self.failover_tablets_from_crashed_node(node_id)
    }

    /// Reopens a briefly stopped node and returns it as secondary on tablets where an interim
    /// replica has not yet copied full history, keeping its local prefix via `rejoin_secondary`
    /// and copying ONLY the missing tail (`Inv5`, `Inv7`, return-prefix contract).
    pub fn short_stop_return_node(
        &mut self,
        node_id: NodeId,
    ) -> Result<ShortReturnStats, SimHarnessError> {
        self.reboot_crashed_node(node_id)?;
        let mut stats = ShortReturnStats::default();
        let cat = self.cp.active_leader()?.store().catalog_snapshot();

        for t in cat.tablets.values() {
            let Some(interim_raw) = t.secondary else {
                continue;
            };
            if t.secondary_caught_up
                || t.active_migration.is_some()
                || !t.primary_is_verified_through_committed()
                || t.primary == node_id.0
                || interim_raw == node_id.0
            {
                continue;
            }
            let Some(donor) = t.retained_donors.get(&node_id.0) else {
                continue;
            };
            if !donor.holds_history() || donor.is_migration_source {
                continue;
            }
            let sg = ScopeGroupId(t.scope_group);
            let tid = TabletId(t.tablet_id);
            let sr = SlotRange::new(t.slot_start, t.slot_end_inclusive)?;
            let primary = NodeId(t.primary);
            let interim = NodeId(interim_raw);

            // Capture returning node's pre-stop local committed prefix before rejoining.
            let local_committed = self
                .storage_node(node_id)?
                .pool()?
                .tablet_fence_state(tid)
                .ok()
                .map_or(TabletSeq::ZERO, |f| {
                    f.donor_clamp
                        .map_or(f.committed_seq, |c| c.committed_seq.min(f.committed_seq))
                });

            let (durable_cut, lineage, max_locals, ledger, hist_bounds) = {
                let p_pool = self.storage_node(primary)?.pool()?;
                let f = p_pool.tablet_fence_state(tid)?;
                let c = p_pool.tablet_coverage(tid)?;
                let ledger = p_pool.export_portable_retry_ledger(tid)?;
                let bounds = c.covered_time_ranges().first().map(|first| {
                    let lo = c
                        .covered_time_ranges()
                        .iter()
                        .map(|r| r.min_ts)
                        .min()
                        .unwrap_or(first.min_ts);
                    let hi = c
                        .covered_time_ranges()
                        .iter()
                        .map(|r| r.max_ts)
                        .max()
                        .unwrap_or(first.max_ts);
                    TimeRange {
                        min_ts: lo,
                        max_ts: hi,
                    }
                });
                (
                    f.durable_seq,
                    f.lineage.clone(),
                    f.max_local_by_slot.clone(),
                    ledger,
                    bounds,
                )
            };

            let now = self.clock.now();
            let interim_donor = (durable_cut > TabletSeq::ZERO).then_some(CpRetainedDonor {
                node_id: interim.0,
                max_donatable_seq: durable_cut.0,
                covered_time_bounds: hist_bounds.map(|r| (r.min_ts, r.max_ts)),
                is_migration_source: false,
                from_seq: t.secondary_backfill_cut_seq.saturating_add(1),
            });

            let leader = self.cp.active_leader()?;
            let (new_epoch, _) = leader.failover_tablet_unplanned(
                sg,
                tid,
                primary,
                Some(node_id),
                durable_cut,
                hist_bounds,
                Some(primary),
                interim_donor,
                now,
            )?;
            self.primary_by_epoch.insert((tid, new_epoch), primary);

            // Advance primary to new_epoch.
            {
                let p_node = self.storage_node_mut(primary)?;
                p_node.pool_mut()?.advance_incumbent_epoch(tid, new_epoch)?;
                if let Some(rt) = p_node.tablets.get_mut(&tid) {
                    rt.secondary = Some(node_id);
                    rt.secondary_is_backfilling = durable_cut > TabletSeq::ZERO;
                    rt.learner = None;
                    rt.paused_for_cutover = false;
                }
            }

            // Fence the displaced interim replica on disk so Inv2 donor fencing holds.
            if self.storage_node(interim).is_ok_and(|n| n.is_online()) {
                let i_node = self.storage_node_mut(interim)?;
                let i_pool = i_node.pool_mut()?;
                if let Ok(i_fence) = i_pool.tablet_fence_state(tid).cloned() {
                    if i_fence.installed_epoch < new_epoch {
                        i_pool.fence_tablet(tid, new_epoch)?;
                        let clamp = (i_fence.committed_seq > TabletSeq::ZERO).then_some(
                            ReadWatermark::new(
                                i_fence
                                    .lineage
                                    .epoch_of(i_fence.committed_seq)
                                    .unwrap_or(i_fence.installed_epoch),
                                i_fence.committed_seq,
                            ),
                        );
                        i_pool.mark_retained_source(tid, i_fence.donor_clamp.or(clamp))?;
                    }
                }
            }

            let updated_cat = self.cp.active_leader()?.store().catalog_snapshot();
            let updated_t = updated_cat
                .tablets
                .get(&(sg.0, tid.0))
                .ok_or(ContractError::UnknownTablet(tid))?
                .clone();

            // Rejoin returning replica preserving its shared local prefix!
            let rejoin = Rejoin {
                epoch: new_epoch,
                cut: durable_cut,
                authoritative: lineage,
                max_local_by_slot: max_locals.clone(),
                retry_ledger: ledger.clone(),
                source: primary,
            };
            let kept = {
                let r_node = self.storage_node_mut(node_id)?;
                let has_local = r_node.pool()?.tablet_fence_state(tid).is_ok();
                if has_local {
                    r_node.pool_mut()?.rejoin_secondary(tid, &rejoin)?
                } else {
                    false
                }
            };

            if kept {
                stats.prefixes_kept += 1;
                let pending = self
                    .storage_node(node_id)?
                    .pool()?
                    .tablet_coverage(tid)?
                    .pending_seq_ranges()
                    .to_vec();
                if local_committed > TabletSeq::ZERO {
                    if let Some(bad) = pending.iter().find(|r| r.start <= local_committed) {
                        return Err(SimHarnessError::InvariantViolation {
                            invariant: "ReturnPrefixPreserved",
                            details: format!(
                                "returning node {node_id:?} tablet {tid:?} requested {bad:?} overlapping kept prefix 1..={}",
                                local_committed.0
                            ),
                        });
                    }
                }
                stats.tail_ranges_copied += pending.len();
                if !pending.is_empty() {
                    self.repair_tablet_history(&updated_t, node_id, primary)?;
                }
            } else {
                // Fresh enrollment fallback when returning node held no pre-stop committed prefix.
                let cov = if durable_cut == TabletSeq::ZERO {
                    CoverageManifest::new_full(sg, tid, sr, new_epoch)
                } else {
                    CoverageManifest::new_enrolling_with_backfill(
                        sg,
                        tid,
                        sr,
                        new_epoch,
                        durable_cut,
                        hist_bounds,
                        primary,
                    )?
                };
                let reg = TabletRegistration::backfilling_secondary(
                    sg,
                    tid,
                    sr,
                    new_epoch,
                    durable_cut,
                    max_locals,
                    cov,
                );
                let snapshot = (durable_cut > TabletSeq::ZERO)
                    .then(|| {
                        self.export_repair_slice(
                            &updated_t,
                            primary,
                            SeqRange::new(TabletSeq::FIRST, durable_cut)?,
                        )
                    })
                    .transpose()?;
                let r_node = self.storage_node_mut(node_id)?;
                r_node.register_replica_with_snapshot(reg, None, false, snapshot.as_ref())?;
                if snapshot.is_none() && !ledger.is_empty() {
                    r_node
                        .pool_mut()?
                        .install_portable_retry_ledger(tid, &ledger)?;
                }
            }

            // Ensure runtime metadata exists on returning node and certify full coverage.
            {
                let r_node = self.storage_node_mut(node_id)?;
                let lease = MonotonicReadLease::new(tid, new_epoch, r_node.lease_timing)?;
                r_node.tablets.insert(
                    tid,
                    TabletRuntimeMeta {
                        scope_group: sg,
                        lease,
                        reorder_buffer: ReorderBuffer::new(64),
                        secondary: None,
                        secondary_is_backfilling: false,
                        learner: None,
                        learner_snapshot_cut: None,
                        learner_durable_seq: TabletSeq::ZERO,
                        paused_for_cutover: false,
                        frame_journal: BTreeMap::new(),
                    },
                );
            }

            self.record_full_disk_coverage(&updated_t, node_id)?;
            if !updated_t.primary_is_verified_through_committed() {
                self.record_full_disk_coverage(&updated_t, primary)?;
            }
            stats.tablets_returned += 1;
        }

        self.send_all_heartbeats()?;
        self.refresh_router()?;
        Ok(stats)
    }

    /// Simulates a long outage exceeding `DEFAULT_DEAD_NODE_DELAY_NS`: advances the clock in
    /// heartbeat steps while `offline_node` remains down, then runs full historical backfill onto
    /// the surviving interim secondaries so two complete copies exist before `offline_node` ever
    /// returns.
    pub fn long_stop_backfill_while_offline(
        &mut self,
        offline_node: NodeId,
    ) -> Result<usize, SimHarnessError> {
        if self.storage_node(offline_node)?.is_online() {
            return Err(ContractError::InvalidArgument(
                "long_stop_backfill_while_offline requires an offline node",
            )
            .into());
        }
        // Advance past the 5-minute dead-node delay while keeping surviving leases alive.
        for _ in 0..61 {
            self.advance_clock_ns(5_000_000_000);
            self.send_all_heartbeats()?;
        }
        let completed = self.run_background_backfill(None)?;
        let cat = self.cp.active_leader()?.store().catalog_snapshot();
        for t in cat.tablets.values() {
            if t.active_migration.is_none() && !(t.primary_caught_up && t.secondary_caught_up) {
                return Err(SimHarnessError::InvariantViolation {
                    invariant: "LongStopInterimBackfillComplete",
                    details: format!(
                        "tablet {:?} remained incomplete after long-stop backfill (primary_caught_up={}, secondary_caught_up={})",
                        t.tablet_id, t.primary_caught_up, t.secondary_caught_up
                    ),
                });
            }
        }
        self.refresh_router()?;
        Ok(completed)
    }

    /// Fails over all tablets affected by `crashed_node` onto the 2 surviving storage nodes:
    /// promotes surviving Secondary to Primary (rolling forward durable WAL) and enrolls the
    /// remaining healthy node as `BackfillingSecondary` (immediately accepting new foreground writes!).
    pub fn failover_tablets_from_crashed_node(
        &mut self,
        crashed_node: NodeId,
    ) -> Result<Vec<(TabletId, Epoch)>, SimHarnessError> {
        let leader = self.cp.active_leader()?;
        let cat = leader.store().catalog_snapshot();
        let survivors: Vec<NodeId> = [NodeId(1), NodeId(2), NodeId(3)]
            .into_iter()
            .filter(|&n| n != crashed_node && self.nodes.get(&n).is_some_and(|sn| sn.is_online()))
            .collect();
        if survivors.len() < 2 {
            return Err(SimHarnessError::Contract(ContractError::InvalidArgument(
                "need at least 2 surviving online nodes for RF=2 failover",
            )));
        }

        let mut transitioned = Vec::new();
        for t in cat.tablets.values() {
            let sg = ScopeGroupId(t.scope_group);
            let tid = TabletId(t.tablet_id);
            let sr = SlotRange::new(t.slot_start, t.slot_end_inclusive)?;

            let (new_primary, is_promotion) = if t.primary == crashed_node.0 {
                let Some(sec_raw) = t.secondary else {
                    continue;
                };
                (NodeId(sec_raw), true)
            } else if t.secondary == Some(crashed_node.0) {
                (NodeId(t.primary), false)
            } else {
                // A previous attempt may have committed this pair before installing its backup.
                // Finish that installation in the same epoch, leaving normal pending backfill alone.
                if t.active_migration.is_none() {
                    if let Some(sec) = t.secondary {
                        self.reconcile_secondary(t, NodeId(sec), None)?;
                    }
                }
                continue;
            };

            let Some(&new_secondary) = survivors.iter().find(|&&n| n != new_primary) else {
                continue;
            };

            let pool = self.storage_node(new_primary)?.pool()?;
            let fence = pool.tablet_fence_state(tid)?;
            let expected_role = if is_promotion {
                TabletRole::Secondary
            } else {
                TabletRole::Primary
            };
            if pool.is_poisoned()
                || fence.installed_epoch != Epoch(t.epoch)
                || fence.role != expected_role
                || fence.durable_seq < TabletSeq(t.committed_seq)
            {
                return Err(ContractError::InvalidArgument(
                    "surviving replica does not match the current tablet configuration",
                )
                .into());
            }
            // A backfilling replica's durable watermark includes its enrollment cut. Only its
            // coverage manifest can tell us whether the historical prefix is physically present.
            let reported_full = if is_promotion {
                t.secondary_is_verified_through_committed()
            } else {
                t.primary_is_verified_through_committed()
            };
            if !pool.tablet_coverage(tid)?.is_fully_caught_up() || !reported_full {
                self.repair_tablet_history(t, new_primary, new_secondary)?;
                self.record_full_disk_coverage(t, new_primary)?;
            }

            // Inspect surviving Primary/Secondary state before committing Raft transition
            let (durable_cut, max_locals, ledger, hist_bounds) = {
                let p_pool = self.storage_node(new_primary)?.pool()?;
                let f = p_pool.tablet_fence_state(tid)?;
                let c = p_pool.tablet_coverage(tid)?;
                let ledger = p_pool.export_portable_retry_ledger(tid)?;
                let bounds = c.covered_time_ranges().first().map(|first| {
                    let lo = c
                        .covered_time_ranges()
                        .iter()
                        .map(|r| r.min_ts)
                        .min()
                        .unwrap_or(first.min_ts);
                    let hi = c
                        .covered_time_ranges()
                        .iter()
                        .map(|r| r.max_ts)
                        .max()
                        .unwrap_or(first.max_ts);
                    TimeRange {
                        min_ts: lo,
                        max_ts: hi,
                    }
                });
                (f.durable_seq, f.max_local_by_slot.clone(), ledger, bounds)
            };

            // The failed secondary may itself lack the prefix. Its disk cannot be the
            // fallback for another primary loss. Replace the returning replica atomically
            // with a full snapshot while the incumbent still serves that history.
            let replacement_snapshot =
                if !is_promotion && !t.secondary_caught_up && durable_cut > TabletSeq::ZERO {
                    Some(self.export_repair_slice(
                        t,
                        new_primary,
                        SeqRange::new(TabletSeq::FIRST, durable_cut)?,
                    )?)
                } else {
                    None
                };
            // Capture the old directory's donation authority before the failover consumes it.
            let preserve_on_takeover =
                is_promotion && self.retained_history_overlaps(t, new_secondary, durable_cut)?;
            let now = self.clock.now();
            let retain_donor = (durable_cut > TabletSeq::ZERO).then_some(CpRetainedDonor {
                node_id: crashed_node.0,
                max_donatable_seq: durable_cut.0,
                covered_time_bounds: hist_bounds.map(|r| (r.min_ts, r.max_ts)),
                is_migration_source: false,
                from_seq: 1,
            });

            let (new_epoch, _) = leader.failover_tablet_unplanned(
                sg,
                tid,
                new_primary,
                Some(new_secondary),
                durable_cut,
                hist_bounds,
                Some(new_primary),
                retain_donor,
                now,
            )?;

            self.primary_by_epoch.insert((tid, new_epoch), new_primary);

            // Promote or advance epoch on `new_primary`'s `PersistentTabletPool`
            {
                let p_node = self.storage_node_mut(new_primary)?;
                if is_promotion {
                    let _ = p_node.pool_mut()?.promote_to_primary(tid, new_epoch)?;
                } else {
                    p_node.pool_mut()?.advance_incumbent_epoch(tid, new_epoch)?;
                }
                if let Some(rt) = p_node.tablets.get_mut(&tid) {
                    rt.secondary = None;
                    rt.secondary_is_backfilling = durable_cut > TabletSeq::ZERO;
                    rt.learner = None;
                    rt.paused_for_cutover = false;
                }
            }

            // Promotion rolls the surviving secondary's durable WAL forward. Only now can
            // the installed primary export that entire cut under its committed configuration.
            let current = (preserve_on_takeover || replacement_snapshot.is_some())
                .then(|| leader.store().catalog_snapshot());
            let snapshot_pair = current
                .as_ref()
                .map(|cat| {
                    cat.tablets
                        .get(&(t.scope_group, t.tablet_id))
                        .filter(|entry| {
                            entry.epoch == new_epoch.0
                                && entry.primary == new_primary.0
                                && entry.secondary == Some(new_secondary.0)
                        })
                        .ok_or(ContractError::InvalidArgument(
                            "replacement pair changed before snapshot installation",
                        ))
                })
                .transpose()?;
            let replacement_snapshot = match snapshot_pair {
                Some(installed) if preserve_on_takeover => Some(self.export_repair_slice(
                    installed,
                    new_primary,
                    SeqRange::new(TabletSeq::FIRST, durable_cut)?,
                )?),
                _ => replacement_snapshot,
            };

            // Enroll `new_secondary` as `BackfillingSecondary` on its `PersistentTabletPool`!
            {
                let cov = if durable_cut == TabletSeq::ZERO {
                    CoverageManifest::new_full(sg, tid, sr, new_epoch)
                } else {
                    CoverageManifest::new_enrolling_with_backfill(
                        sg,
                        tid,
                        sr,
                        new_epoch,
                        durable_cut,
                        hist_bounds,
                        new_primary,
                    )?
                };
                let reg = TabletRegistration::backfilling_secondary(
                    sg,
                    tid,
                    sr,
                    new_epoch,
                    durable_cut,
                    max_locals,
                    cov,
                );
                let s_node = self.storage_node_mut(new_secondary)?;
                s_node.register_replica_with_snapshot(
                    reg,
                    None,
                    false,
                    replacement_snapshot.as_ref(),
                )?;
                if replacement_snapshot.is_none() && !ledger.is_empty() {
                    s_node
                        .pool_mut()?
                        .install_portable_retry_ledger(tid, &ledger)?;
                }
            }

            if let Some(rt) = self.storage_node_mut(new_primary)?.tablets.get_mut(&tid) {
                rt.secondary = Some(new_secondary);
            }

            // Certify `new_primary`'s real physical disk in `new_epoch` when fully caught up.
            let post_failover_cat = leader.store().catalog_snapshot();
            if let Some(installed) = post_failover_cat.tablets.get(&(t.scope_group, t.tablet_id)) {
                if !installed.primary_is_verified_through_committed()
                    && self
                        .storage_node(new_primary)?
                        .pool()?
                        .tablet_coverage(tid)
                        .is_ok_and(|c| c.is_fully_caught_up())
                {
                    self.record_full_disk_coverage(installed, new_primary)?;
                }
            }

            if let Some(installed) = snapshot_pair {
                self.record_full_disk_coverage(installed, new_secondary)?;
            }

            transitioned.push((tid, new_epoch));
        }

        self.send_all_heartbeats()?;
        self.refresh_router()?;
        Ok(transitioned)
    }

    fn retained_history_overlaps(
        &self,
        t: &CpTabletRecord,
        node: NodeId,
        cut: TabletSeq,
    ) -> Result<bool, SimHarnessError> {
        let Some(donor) = t.retained_donors.get(&node.0) else {
            return Ok(false);
        };
        let authorized = cut.min(TabletSeq(donor.max_donatable_seq));
        if authorized == TabletSeq::ZERO {
            return Ok(false);
        }
        let pool = self.storage_node(node)?.pool()?;
        let tid = TabletId(t.tablet_id);
        let fence = match pool.tablet_fence_state(tid) {
            Ok(fence) => fence,
            Err(ContractError::UnknownTablet(_)) => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let coverage = pool.tablet_coverage(tid)?;
        if pool.is_poisoned()
            || fence.role != TabletRole::RetainedSource
            || coverage.scope_group != ScopeGroupId(t.scope_group)
            || coverage.slot_range != SlotRange::new(t.slot_start, t.slot_end_inclusive)?
            || fence.fenced_epoch > Epoch(t.epoch)
        {
            return Err(ContractError::InvalidArgument(
                "cannot certify the returning retained replica",
            )
            .into());
        }
        let mut end = authorized
            .min(fence.durable_seq)
            .min(fence.committed_seq)
            .min(coverage.committed_seq);
        if let Some(clamp) = fence.donor_clamp {
            end = end.min(clamp.committed_seq);
        }
        // The enrollment watermark alone can include holes. Only preserve ranges that
        // the disk manifest actually covers inside the authorized prefix 1..=end.
        Ok(coverage
            .covered_seqs()
            .iter()
            .any(|range| range.start <= end))
    }

    fn export_repair_slice(
        &self,
        t: &CpTabletRecord,
        source: NodeId,
        range: SeqRange,
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>), SimHarnessError> {
        let tid = TabletId(t.tablet_id);
        let pool = self.storage_node(source)?.pool()?;
        if pool.is_poisoned() {
            return Err(
                ContractError::StorageIo("repair source is fail-stop poisoned".into()).into(),
            );
        }
        let fence = pool.tablet_fence_state(tid)?;
        let mut ceiling = fence.committed_seq.min(fence.durable_seq);
        if let Some(donor) = t.retained_donors.get(&source.0) {
            if fence.role != TabletRole::RetainedSource {
                return Err(
                    ContractError::InvalidArgument("retained donor is not fenced on disk").into(),
                );
            }
            ceiling = ceiling.min(TabletSeq(donor.max_donatable_seq));
            if let Some(clamp) = fence.donor_clamp {
                ceiling = ceiling.min(clamp.committed_seq);
            }
        } else if t.primary != source.0
            || fence.role != TabletRole::Primary
            || fence.installed_epoch != Epoch(t.epoch)
        {
            return Err(ContractError::InvalidArgument(
                "repair source is neither the current primary nor a retained donor",
            )
            .into());
        }
        if range.end_inclusive > ceiling {
            return Err(ContractError::ReadWatermarkNotReached {
                tablet_id: tid,
                committed_seq: ceiling,
                required_seq: range.end_inclusive,
            }
            .into());
        }
        Ok(pool.export_logical_slice(&LogicalSliceSelector {
            scope_group: ScopeGroupId(t.scope_group),
            tablet_id: tid,
            slot_range: SlotRange::new(t.slot_start, t.slot_end_inclusive)?,
            scope_filter: None,
            seq_range: range,
            time_range: TimeRange::inclusive(i64::MIN, i64::MAX)?,
        })?)
    }

    fn repair_tablet_history(
        &mut self,
        t: &CpTabletRecord,
        target: NodeId,
        source: NodeId,
    ) -> Result<(), SimHarnessError> {
        let tid = TabletId(t.tablet_id);
        let pool = self.storage_node(target)?.pool()?;
        let fence = pool.tablet_fence_state(tid)?;
        if fence.installed_epoch != Epoch(t.epoch)
            || !((t.primary == target.0 && fence.role == TabletRole::Primary)
                || (t.secondary == Some(target.0) && fence.role == TabletRole::Secondary))
        {
            return Err(ContractError::InvalidArgument(
                "repair target is not an installed current replica",
            )
            .into());
        }
        for range in pool.tablet_coverage(tid)?.pending_seq_ranges().to_vec() {
            let (header, chunks) = self.export_repair_slice(t, source, range)?;
            self.storage_node_mut(target)?
                .pool_mut()?
                .install_logical_slice(&header, &chunks)?;
        }
        Ok(())
    }

    fn record_full_disk_coverage(
        &mut self,
        t: &CpTabletRecord,
        target: NodeId,
    ) -> Result<(), SimHarnessError> {
        let tid = TabletId(t.tablet_id);
        let pool = self.storage_node(target)?.pool()?;
        let fence = pool.tablet_fence_state(tid)?;
        let coverage = pool.tablet_coverage(tid)?;
        let committed = fence.committed_seq;
        if pool.is_poisoned()
            || !coverage.is_fully_caught_up()
            || (committed > TabletSeq::ZERO
                && !coverage.covered_seqs_contains(SeqRange::new(TabletSeq::FIRST, committed)?))
            || coverage.epoch != Epoch(t.epoch)
            || fence.installed_epoch != Epoch(t.epoch)
            || committed < TabletSeq(t.committed_seq)
            || coverage.committed_seq != committed
        {
            return Err(ContractError::InvalidArgument(
                "disk coverage does not certify the current tablet history",
            )
            .into());
        }
        self.cp
            .active_leader()?
            .record_coverage_milestone_for_replica(
                target,
                CoverageMilestone {
                    scope_group: ScopeGroupId(t.scope_group),
                    tablet_id: tid,
                    epoch: coverage.epoch,
                    committed_seq: committed,
                    remaining_pending_time_ranges: Vec::new(),
                    fully_caught_up: true,
                },
            )?;
        if t.secondary == Some(target.0) {
            if let Some(rt) = self
                .storage_node_mut(NodeId(t.primary))?
                .tablets
                .get_mut(&tid)
            {
                rt.secondary = Some(target);
                rt.secondary_is_backfilling = false;
            }
        }
        Ok(())
    }

    /// Reconciles the committed secondary with its disk. An installed replica keeps its
    /// foreground WAL and only pulls gaps when the caller supplies a backfill source.
    fn reconcile_secondary(
        &mut self,
        t: &CpTabletRecord,
        secondary: NodeId,
        backfill_source: Option<NodeId>,
    ) -> Result<bool, SimHarnessError> {
        let node = self.storage_node(secondary)?;
        if !node.is_online() {
            return Ok(false);
        }
        let tid = TabletId(t.tablet_id);
        let epoch = Epoch(t.epoch);
        let pool = node.pool()?;
        match pool.tablet_fence_state(tid) {
            Ok(f)
                if f.installed_epoch == epoch
                    && f.fenced_epoch == epoch
                    && f.role == TabletRole::Secondary =>
            {
                let primary = NodeId(t.primary);
                let unbound = self
                    .storage_node(primary)?
                    .tablets
                    .get(&tid)
                    .is_some_and(|rt| rt.secondary.is_none());
                if pool.tablet_coverage(tid)?.is_fully_caught_up() {
                    if t.secondary_is_verified_through_committed() && !unbound {
                        return Ok(false);
                    }
                    // The manifest was published but the coverage proposal was interrupted.
                } else if let Some(source) = backfill_source.or(unbound.then_some(primary)) {
                    self.repair_tablet_history(t, secondary, source)?;
                } else {
                    return Ok(false);
                }
            }
            Ok(f)
                if f.role == TabletRole::RetainedSource
                    && f.installed_epoch < epoch
                    && f.fenced_epoch <= epoch =>
            {
                let retained_cut = f
                    .donor_clamp
                    .map_or(f.committed_seq, |wm| wm.committed_seq.min(f.committed_seq));
                self.install_missing_secondary(t, secondary, retained_cut)?;
            }
            Err(ContractError::UnknownTablet(_)) => {
                self.install_missing_secondary(t, secondary, TabletSeq::ZERO)?
            }
            Err(e) => return Err(e.into()),
            Ok(_) => {
                return Err(ContractError::InvalidArgument(
                    "secondary installation conflicts with the local role or epoch",
                )
                .into())
            }
        }
        self.record_full_disk_coverage(t, secondary)?;
        // If secondary's real disk coverage advanced `t.committed_seq` (e.g. from foreground writes
        // after failover), also certify primary's real physical disk when online and caught up.
        let updated_cat = self.cp.active_leader()?.store().catalog_snapshot();
        if let Some(updated_t) = updated_cat.tablets.get(&(t.scope_group, t.tablet_id)) {
            let primary = NodeId(updated_t.primary);
            if !updated_t.primary_is_verified_through_committed()
                && self.storage_node(primary).is_ok_and(|n| n.is_online())
                && self
                    .storage_node(primary)?
                    .pool()?
                    .tablet_coverage(tid)
                    .is_ok_and(|c| c.is_fully_caught_up())
            {
                self.record_full_disk_coverage(updated_t, primary)?;
            }
        }
        Ok(true)
    }

    fn install_missing_secondary(
        &mut self,
        t: &CpTabletRecord,
        secondary: NodeId,
        retained_cut: TabletSeq,
    ) -> Result<(), SimHarnessError> {
        let tid = TabletId(t.tablet_id);
        let sg = ScopeGroupId(t.scope_group);
        let epoch = Epoch(t.epoch);
        let slots = SlotRange::new(t.slot_start, t.slot_end_inclusive)?;
        let primary = NodeId(t.primary);
        let pool = self.storage_node(primary)?.pool()?;
        let fence = pool.tablet_fence_state(tid)?;
        let manifest = pool.tablet_coverage(tid)?;
        let cut = fence.committed_seq;
        if t.secondary != Some(secondary.0)
            || primary == secondary
            || t.active_migration.is_some()
            || !t.primary_caught_up
            || pool.is_poisoned()
            || fence.role != TabletRole::Primary
            || fence.installed_epoch != epoch
            || fence.fenced_epoch != epoch
            || fence.slot_range != slots
        {
            return Err(ContractError::InvalidArgument(
                "replacement snapshot requires the installed current primary",
            )
            .into());
        }
        let required =
            retained_cut.max(TabletSeq(t.committed_seq.max(t.secondary_backfill_cut_seq)));
        if manifest.epoch != epoch
            || manifest.scope_group != sg
            || !manifest.is_fully_caught_up()
            || manifest.committed_seq != cut
            || fence.durable_seq != cut
            || cut < required
        {
            return Err(ContractError::InvalidArgument(
                "current primary cannot certify a complete replacement snapshot",
            )
            .into());
        }
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            sg, tid, slots, epoch, cut, None, primary,
        )?;
        let reg = TabletRegistration::backfilling_secondary(
            sg,
            tid,
            slots,
            epoch,
            cut,
            fence.max_local_by_slot.clone(),
            coverage,
        );
        let snapshot = if cut == TabletSeq::ZERO {
            None
        } else {
            Some(self.export_repair_slice(t, primary, SeqRange::new(TabletSeq::FIRST, cut)?)?)
        };
        self.storage_node_mut(secondary)?
            .register_replica_with_snapshot(reg, None, false, snapshot.as_ref())
    }

    /// Runs background D8 logical slice backfill for all `BackfillingSecondary` tablets across the cluster,
    /// pulling missing historical sequences from `donor_override` (if provided, e.g. a rebooted
    /// `RetainedSource` donor!) or the active Primary, and recording `CoverageMilestone`s in `openraft`.
    pub fn run_background_backfill(
        &mut self,
        donor_override: Option<NodeId>,
    ) -> Result<usize, SimHarnessError> {
        let leader = self.cp.active_leader()?;
        let cat = leader.store().catalog_snapshot();
        let mut completed_count = 0usize;

        for t in cat.tablets.values() {
            let Some(sec_raw) = t.secondary else {
                continue;
            };
            let sec_id = NodeId(sec_raw);
            let source = donor_override.unwrap_or(NodeId(t.primary));
            if self.reconcile_secondary(t, sec_id, Some(source))? {
                completed_count += 1;
            }
        }

        self.refresh_router()?;
        Ok(completed_count)
    }

    /// Reboots a previously power-cut node from its `CrashImage::recover()` filesystem image,
    /// reopening `PersistentTabletPool` (`HWTBMAN1` + `HWTBWAL1` + `HWTBL0P1` + `HWPART01` verification)
    /// and fencing any superseded local tablets into `TabletRole::RetainedSource` donors!
    pub fn reboot_crashed_node(
        &mut self,
        node_id: NodeId,
    ) -> Result<Vec<TabletId>, SimHarnessError> {
        let cat = self.cp.active_leader()?.store().catalog_snapshot();
        let recovered_tids = {
            let node = self.storage_node_mut(node_id)?;
            let Some(img) = &node.crashed_image else {
                return Err(SimHarnessError::Contract(ContractError::InvalidArgument(
                    "node does not have a crashed CrashImage to recover from",
                )));
            };
            let recovered_fs = img.recover();
            let mut pool = PersistentTabletPool::open(
                recovered_fs.clone(),
                Path::new("/store"),
                Arc::clone(&node.clock),
                node.pool_config,
            )?;

            let mut retained = Vec::new();
            for t in cat.tablets.values() {
                let tid = TabletId(t.tablet_id);
                let sg = ScopeGroupId(t.scope_group);
                let cur_epoch = Epoch(t.epoch);
                if let Ok(local_fence) = pool.tablet_fence_state(tid).cloned() {
                    let is_active = (t.primary == node_id.0 || t.secondary == Some(node_id.0))
                        && local_fence.installed_epoch == cur_epoch;
                    if !is_active {
                        pool.fence_tablet(tid, cur_epoch)?;
                        let clamp = (local_fence.committed_seq > TabletSeq::ZERO).then_some(
                            ReadWatermark::new(
                                local_fence
                                    .lineage
                                    .epoch_of(local_fence.committed_seq)
                                    .unwrap_or(local_fence.installed_epoch),
                                local_fence.committed_seq,
                            ),
                        );
                        pool.mark_retained_source(tid, local_fence.donor_clamp.or(clamp))?;
                        retained.push(tid);
                    }
                    let is_current_primary = is_active
                        && t.primary == node_id.0
                        && local_fence.role == TabletRole::Primary;
                    let lease = MonotonicReadLease::new(
                        tid,
                        local_fence.installed_epoch.max(cur_epoch),
                        node.lease_timing,
                    )?;
                    node.tablets.insert(
                        tid,
                        TabletRuntimeMeta {
                            scope_group: sg,
                            lease,
                            reorder_buffer: ReorderBuffer::new(64),
                            secondary: t.secondary.filter(|_| is_current_primary).map(NodeId),
                            secondary_is_backfilling: is_current_primary
                                && t.secondary.is_some()
                                && !t.secondary_caught_up,
                            learner: None,
                            learner_snapshot_cut: None,
                            learner_durable_seq: TabletSeq::ZERO,
                            paused_for_cutover: false,
                            frame_journal: BTreeMap::new(),
                        },
                    );
                }
            }

            node.crashed_image = None;
            node.fs = recovered_fs;
            node.pool = Some(pool);
            retained
        };

        self.cp.set_node_membership(node_id, true)?;
        self.send_all_heartbeats()?;
        self.refresh_router()?;
        Ok(recovered_tids)
    }

    /// Retires and physically removes a `RetainedSource` donor replica on `donor_node` ONLY after
    /// `openraft` confirms the active pair is fully caught up (`Inv7` / `DEF-1`).
    pub fn retire_and_reclaim_retained_donor(
        &mut self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        donor_node: NodeId,
    ) -> Result<(), SimHarnessError> {
        self.cp
            .active_leader()?
            .retire_retained_donor(scope_group, tablet_id, donor_node)?;
        let d_node = self.storage_node_mut(donor_node)?;
        d_node.pool_mut()?.remove_tablet(tablet_id)?;
        d_node.tablets.remove(&tablet_id);
        self.refresh_router()?;
        Ok(())
    }

    // =======================================================================
    // Comprehensive Online Invariant Checker (`Inv1`–`Inv10`)
    // =======================================================================

    pub fn verify_all_invariants(&mut self) -> Result<(), SimHarnessError> {
        let cat = self.cp.active_leader()?.store().catalog_snapshot();
        self.verify_catalog_invariants(&cat)?;
        let wide_tr = CoverageManifest::ALL_TIME;

        // Inv2: every online member of a tablet's active pair still holds that tablet's replica,
        // and no active member is simultaneously catalogued as a reclaimable `RetainedSource`.
        for t in cat.tablets.values() {
            let tid = TabletId(t.tablet_id);
            for member in std::iter::once(t.primary).chain(t.secondary) {
                if t.retained_donors.contains_key(&member) {
                    return Err(SimHarnessError::InvariantViolation {
                        invariant: "Inv2DualDiskDurabilityZeroLoss",
                        details: format!(
                            "active member NodeId({member}) of {tid:?} is also a retained donor"
                        ),
                    });
                }
                let Some(node) = self.nodes.get(&NodeId(member)) else {
                    continue;
                };
                let Some(pool) = &node.pool else {
                    continue;
                };
                if pool.tablet_fence_state(tid).is_err() {
                    return Err(SimHarnessError::InvariantViolation {
                        invariant: "Inv2DualDiskDurabilityZeroLoss",
                        details: format!(
                            "online active member NodeId({member}) lost its replica of {tid:?}"
                        ),
                    });
                }
            }
        }

        // Inv1 & Inv10: Single Primary per (TabletId, Epoch) & Monotonic Read Lease Mutual Exclusion
        let mut lease_holders_by_tablet: BTreeMap<TabletId, Vec<NodeId>> = BTreeMap::new();
        for (&nid, node) in &self.nodes {
            let Some(pool) = &node.pool else {
                continue;
            };
            for &tid in node.tablets.keys() {
                let Ok(fence) = pool.tablet_fence_state(tid) else {
                    continue;
                };
                if fence.installed_epoch > fence.fenced_epoch {
                    return Err(SimHarnessError::InvariantViolation {
                        invariant: "Inv1SinglePrimaryPerEpoch",
                        details: format!(
                            "{nid:?} {tid:?} installed_epoch {} > fenced_epoch {}",
                            fence.installed_epoch.0, fence.fenced_epoch.0
                        ),
                    });
                }
                if fence.committed_seq > fence.durable_seq {
                    return Err(SimHarnessError::InvariantViolation {
                        invariant: "Inv8CommittedOnlyVisibility",
                        details: format!(
                            "{nid:?} {tid:?} committed_seq {} > durable_seq {}",
                            fence.committed_seq.0, fence.durable_seq.0
                        ),
                    });
                }
                if fence.role == TabletRole::Primary {
                    if let Some(&prev) = self.primary_by_epoch.get(&(tid, fence.installed_epoch)) {
                        if prev != nid {
                            return Err(SimHarnessError::InvariantViolation {
                                invariant: "Inv1SinglePrimaryPerEpoch",
                                details: format!(
                                    "split-brain primary for {:?} in epoch {}: {:?} vs {:?}",
                                    tid, fence.installed_epoch.0, prev, nid
                                ),
                            });
                        }
                    } else {
                        self.primary_by_epoch
                            .insert((tid, fence.installed_epoch), nid);
                    }
                }
                if node.has_valid_primary_lease(tid) {
                    lease_holders_by_tablet.entry(tid).or_default().push(nid);
                }

                // Inv7: Verify all L1 parts on disk obey single-scope isolation
                for part in pool.l1_parts(tid)? {
                    part.validate()?;
                    if part.tablet_id != tid {
                        return Err(SimHarnessError::InvariantViolation {
                            invariant: "Inv7ScopeIsolation",
                            details: format!("cross-tablet L1 part on {nid:?}"),
                        });
                    }
                }

                // Inv4 & Inv8: Verify ReadView visibility & role hiding across all registered scopes
                for &sid_raw in cat.scope_placements.keys() {
                    let sid = ScopeId(sid_raw);
                    let view = pool.open_read_view(
                        tid,
                        sid,
                        ReadWatermark::new(Epoch(u64::MAX), TabletSeq(u64::MAX)),
                    )?;
                    let defs = view.visible_series();
                    if matches!(
                        fence.role,
                        TabletRole::Learner
                            | TabletRole::RetainedSource
                            | TabletRole::FencedIsolate
                    ) {
                        if !defs.is_empty() {
                            return Err(SimHarnessError::InvariantViolation {
                                invariant: "Inv8CommittedOnlyVisibility",
                                details: format!(
                                    "{nid:?} {tid:?} in role {:?} exposed {} series on public ReadView",
                                    fence.role,
                                    defs.len()
                                ),
                            });
                        }
                        continue;
                    }
                    for def in defs {
                        if def.scope_id != sid {
                            return Err(SimHarnessError::InvariantViolation {
                                invariant: "Inv7ScopeIsolation",
                                details: format!("ReadView cross-scope leak on {nid:?}"),
                            });
                        }
                        if let Some(expected_id) =
                            self.global_series_identities.get(&(tid, def.series_id))
                        {
                            if expected_id.0 != def.scope_id
                                || expected_id.1 != def.canonical_labels
                            {
                                return Err(SimHarnessError::InvariantViolation {
                                    invariant: "Inv4GlobalSeriesIdUniqueness",
                                    details: format!(
                                        "SeriesId {:?} drifted on {:?}",
                                        def.series_id, nid
                                    ),
                                });
                            }
                        }
                        for s in view.query_series_samples(def.series_id, wide_tr)? {
                            if s.origin.tablet_seq > fence.committed_seq.0 {
                                return Err(SimHarnessError::InvariantViolation {
                                    invariant: "Inv8CommittedOnlyVisibility",
                                    details: format!(
                                        "uncommitted sample seq={} > committed={} on {:?}",
                                        s.origin.tablet_seq, fence.committed_seq.0, nid
                                    ),
                                });
                            }
                        }
                    }
                }
            }
        }

        for (tid, holders) in lease_holders_by_tablet {
            if holders.len() > 1 {
                return Err(SimHarnessError::InvariantViolation {
                    invariant: "Inv10LeaseMutualExclusion",
                    details: format!("multiple primary lease holders for {tid:?}: {holders:?}"),
                });
            }
        }

        // Inv2 & Inv3: Every acknowledged (tid, seq) is preserved on >= 1 online intact disk!
        for &(tid, seq) in self.truth_by_tablet_seq.keys() {
            let mut intact_holders = 0usize;
            for node in self.nodes.values() {
                let Some(pool) = &node.pool else {
                    continue;
                };
                let (Ok(fence), Ok(cov)) =
                    (pool.tablet_fence_state(tid), pool.tablet_coverage(tid))
                else {
                    continue;
                };
                if matches!(fence.role, TabletRole::Learner) || seq > fence.durable_seq {
                    continue;
                }
                let in_hole = cov
                    .pending_seq_ranges()
                    .iter()
                    .any(|r| r.start <= seq && seq <= r.end_inclusive);
                if !in_hole {
                    intact_holders += 1;
                }
            }
            if intact_holders == 0 {
                return Err(SimHarnessError::InvariantViolation {
                    invariant: "Inv2DualDiskDurabilityZeroLoss",
                    details: format!(
                        "committed ({tid:?}, seq={}) lost from all online nodes!",
                        seq.0
                    ),
                });
            }
        }

        // Inv3: the catalogued primary of the current epoch has committed every acknowledged seq.
        let mut max_acked_by_tablet: BTreeMap<TabletId, TabletSeq> = BTreeMap::new();
        for &(tid, seq) in self.truth_by_tablet_seq.keys() {
            let entry = max_acked_by_tablet.entry(tid).or_insert(seq);
            if seq > *entry {
                *entry = seq;
            }
        }
        for t in cat.tablets.values() {
            let tid = TabletId(t.tablet_id);
            let Some(&max_acked) = max_acked_by_tablet.get(&tid) else {
                continue;
            };
            let Some(pool) = self
                .nodes
                .get(&NodeId(t.primary))
                .and_then(|n| n.pool.as_ref())
            else {
                continue;
            };
            let Ok(fence) = pool.tablet_fence_state(tid) else {
                continue;
            };
            if fence.role == TabletRole::Primary
                && fence.installed_epoch == Epoch(t.epoch)
                && fence.committed_seq < max_acked
            {
                return Err(SimHarnessError::InvariantViolation {
                    invariant: "Inv3PrefixCompletenessAndRollForward",
                    details: format!(
                        "primary NodeId({}) of {tid:?} epoch {} committed {} < acked {}",
                        t.primary, t.epoch, fence.committed_seq.0, max_acked.0
                    ),
                });
            }
        }

        // Inv6: Any committed RetryLedger entry on any online replica matches its original SubBatchReceipt!
        for (&nid, node) in &self.nodes {
            let Some(pool) = &node.pool else {
                continue;
            };
            for &tid in node.tablets.keys() {
                if let Ok(entries) = pool.export_portable_retry_ledger(tid) {
                    for e in entries {
                        if let Some(&orig) = self.acked_sub_batches.get(&(tid, e.key)) {
                            if e.receipt != orig {
                                return Err(SimHarnessError::InvariantViolation {
                                    invariant: "Inv6CrossFailoverIdempotency",
                                    details: format!(
                                        "{nid:?} {tid:?} ledger receipt {:?} != original {:?}",
                                        e.receipt, orig
                                    ),
                                });
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Catalog-only invariants that the replicated state machine must keep after every step.
    fn verify_catalog_invariants(
        &mut self,
        cat: &CpReplicatedCatalog,
    ) -> Result<(), SimHarnessError> {
        let violation = |invariant: &'static str, details: String| {
            Err(SimHarnessError::InvariantViolation { invariant, details })
        };
        if cat.catalog_version < self.last_catalog_version {
            return violation(
                "CatalogVersionMonotonic",
                format!(
                    "catalog_version went back from {} to {}",
                    self.last_catalog_version, cat.catalog_version
                ),
            );
        }
        self.last_catalog_version = cat.catalog_version;

        for (&key, t) in &cat.tablets {
            let tid = t.tablet_id;
            if t.epoch > t.allocated_epoch {
                return violation(
                    "Inv1SinglePrimaryPerEpoch",
                    format!(
                        "tablet {tid} epoch {} > allocated_epoch {}",
                        t.epoch, t.allocated_epoch
                    ),
                );
            }
            if let Some(&prev) = self.last_epoch_by_tablet.get(&key) {
                if t.epoch < prev {
                    return violation(
                        "Inv1SinglePrimaryPerEpoch",
                        format!("tablet {tid} epoch went back from {prev} to {}", t.epoch),
                    );
                }
            }
            self.last_epoch_by_tablet.insert(key, t.epoch);

            if t.primary == 0 || t.secondary == Some(t.primary) || t.secondary == Some(0) {
                return violation(
                    "CatalogActivePairDistinct",
                    format!(
                        "tablet {tid} has primary {} secondary {:?}",
                        t.primary, t.secondary
                    ),
                );
            }
            for member in std::iter::once(t.primary).chain(t.secondary) {
                if !cat.storage_nodes.contains_key(&member) {
                    return violation(
                        "CatalogMembersRegistered",
                        format!("tablet {tid} member {member} is not a storage node"),
                    );
                }
            }

            for (&node, donor) in &t.retained_donors {
                if donor.node_id != node {
                    return violation(
                        "CatalogDonorKeyConsistent",
                        format!(
                            "tablet {tid} donor key {node} holds node_id {}",
                            donor.node_id
                        ),
                    );
                }
                if donor.max_donatable_seq > t.committed_seq {
                    return violation(
                        "Inv8CommittedOnlyVisibility",
                        format!(
                            "tablet {tid} donor {node} may donate seq {} beyond committed {}",
                            donor.max_donatable_seq, t.committed_seq
                        ),
                    );
                }
            }

            if let Some(mig) = t.active_migration {
                let pair = [Some(t.primary), t.secondary];
                match mig.phase {
                    CpMigrationPhase::LearnerCatchingUp { .. } => {
                        let (src, companion) = if mig.migrating_primary {
                            (t.primary, t.secondary)
                        } else {
                            (t.secondary.unwrap_or(0), Some(t.primary))
                        };
                        if pair.contains(&Some(mig.target_node))
                            || mig.source_node != src
                            || Some(mig.companion_node) != companion
                            || mig.start_epoch != t.epoch
                        {
                            return violation(
                                "Inv7MigrationSafety",
                                format!("tablet {tid} learning migration {mig:?} disagrees with pair {pair:?} epoch {}", t.epoch),
                            );
                        }
                    }
                    CpMigrationPhase::CutoverAwaitingDualCoverage { cutover_epoch, .. } => {
                        if !pair.contains(&Some(mig.target_node))
                            || !pair.contains(&Some(mig.companion_node))
                            || pair.contains(&Some(mig.source_node))
                            || cutover_epoch != t.epoch
                        {
                            return violation(
                                "Inv7MigrationSafety",
                                format!("tablet {tid} cut-over migration {mig:?} disagrees with pair {pair:?} epoch {}", t.epoch),
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[inline]
    pub fn acked_sub_batches_len(&self) -> usize {
        self.acked_sub_batches.len()
    }

    pub fn shutdown(&self) -> Result<(), SimHarnessError> {
        self.cp.cluster().shutdown()?;
        Ok(())
    }
}
