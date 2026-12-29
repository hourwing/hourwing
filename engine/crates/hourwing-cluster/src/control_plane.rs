// SPDX-License-Identifier: Apache-2.0
//! Embedded 3-voter `openraft` (`v0.10`) consensus control plane and [`ControlPlaneService`]
//! implementation (Decisions D1, D3, D5, D8; Gate `M1-G6`).
//!
//! ### D1 Write-Amplification Boundary
//! - **Persisted in `openraft` log & snapshots**:
//!   - Cluster bootstrap & storage node `UP <-> DOWN` membership transitions,
//!   - `RouteKey -> ScopeId` allocations & zero-copy renames,
//!   - `T_switch` `SHARED -> Dedicated` scope promotions,
//!   - Tablet replica-group configurations, `Epoch` / `allocated_epoch` advances,
//!   - D5 5-step whole-tablet `Learner` migration state transitions (`RegisterMigration`,
//!     `CutoverMigration`, `CompleteMigrationReclaim`),
//!   - D8 logical coverage milestones & per-scope [`QuotaLimits`].
//! - **Strictly in Raft Leader volatile memory (`0` Raft log entries)**:
//!   - 1-second storage-node heartbeats (`process_heartbeat_in_memory`),
//!   - Monotonic primary read-lease grants/renewals (`T_lease * (1 - epsilon)`),
//!   - Planned lease revocation acknowledgements (`confirm_lease_revoked`),
//!   - Steady-state `committed_seq` watermark observations.
//!
//! ### Compatibility
//! Every type persisted in the Raft log, its snapshots or the catalog refuses unknown fields,
//! so a build never applies a command it only partly understands, which would fork the state
//! machine. A new field or command may be written only once the cluster version that
//! introduces it is in force ([`crate::version`]), and a new field is omitted while it holds
//! its default, so the previous release reads everything written before the raise.

pub(crate) mod disk_watermarks;
pub(crate) mod election;
mod expansion;
pub(crate) mod member_ops;
pub(crate) mod quota_ledger;
mod rebalance;
pub use disk_watermarks::{DiskWatermarkConfig, DiskWatermarkLevel};
pub use expansion::StorageExpansion;
pub(crate) use rebalance::RebalanceCandidate;
pub(crate) mod reachability;
pub(crate) mod repair;
pub(crate) mod slow_disk;
pub(crate) mod socket;
pub use socket::inspect_raft_state_file_for_backup;
mod upgrade;

use crate::types::{
    ControlPlaneError, ControlPlaneService, HeartbeatLeaseGrant, InitialTabletSpec,
    ReplicaWatermark,
};
use crate::version::{cluster_versions, VersionRange, FIRST_CLUSTER_VERSION};
use futures_util::StreamExt;
use hourwing_router::{
    PromotedScopePlacement, QuotaLimits, ReplicaRouteState, RouteKey, RoutingTableBuilder,
    RoutingTableSnapshot, ScopeGroupTopology, ScopePlacement, TabletRouteEntry,
    DEFAULT_SHARED_SHUFFLE_K,
};
use hourwing_tablet_contract::{
    BackfillSourceState, Clock, ControlPlaneEpochGate, CoverageManifest, CoverageMilestone, Epoch,
    LeaseTimingConfig, MonoInstant, NodeId, ScopeGroupId, ScopeId, SeqRange, SimClock, SlotRange,
    TabletId, TabletSeq, TimeRange,
};
use openraft::async_runtime::WatchReceiver;
use openraft::error::{
    ClientWriteError, LinearizableReadError, RPCError, RaftError, ReplicationClosed,
    StreamingError, Unreachable,
};
use openraft::network::{Backoff, RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{
    BasicNode, Config, EntryPayload, OptionalSend, Raft, RaftMetrics, ReadPolicy, ServerState,
    StoredMembership,
};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io;
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

openraft::declare_raft_types!(
    pub CpTypeConfig:
        D            = CpRequest,
        R            = CpResponse,
        NodeId       = u64,
        Node         = BasicNode,
        AsyncRuntime = openraft_rt_tokio::TokioRuntime,
);

/// The default advanced leader ID keeps every persisted log ID and vote readable across
/// releases: `{"leader_id":{"term":T,"node_id":N},"index":I}`.
pub type CpLogId = LogIdOf<CpTypeConfig>;
type CpVote = VoteOf<CpTypeConfig>;
type CpEntry = EntryOf<CpTypeConfig>;
type CpStoredMembership = StoredMembershipOf<CpTypeConfig>;
/// Snapshot metadata of the control-plane state machine.
pub type CpSnapshotMeta = SnapshotMetaOf<CpTypeConfig>;
/// Snapshot contents: the JSON [`PersistedSnapshotImage`] bytes.
type CpSnapshot = SnapshotOf<CpTypeConfig, Vec<u8>>;
/// A control-plane Raft node over the shared log and state-machine store.
pub type CpRaft = Raft<CpTypeConfig, CpRaftStore>;

/// Serializable tablet placement descriptor persisted in `openraft` log entries and snapshots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerTabletSpec {
    pub scope_group: u32,
    pub tablet_id: u64,
    pub slot_start: u16,
    pub slot_end_inclusive: u16,
    pub epoch: u64,
    pub primary: u64,
    pub secondary: Option<u64>,
}

impl From<&InitialTabletSpec> for SerTabletSpec {
    fn from(spec: &InitialTabletSpec) -> Self {
        Self {
            scope_group: spec.scope_group.0,
            tablet_id: spec.tablet_id.0,
            slot_start: spec.slot_range.start,
            slot_end_inclusive: spec.slot_range.end_inclusive,
            epoch: spec.epoch.0,
            primary: spec.primary.0,
            secondary: spec.secondary.map(|n| n.0),
        }
    }
}

/// Serializable per-scope [`QuotaLimits`] persisted in `openraft`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerQuotaLimits {
    pub max_active_series: u64,
    pub max_new_series_per_hour: u64,
    pub new_series_burst: u64,
    pub max_write_samples_per_sec: u64,
    pub write_samples_burst: u64,
    pub max_write_bytes_per_sec: u64,
    pub write_bytes_burst: u64,
    pub max_concurrent_queries: u32,
    pub max_query_scanned_series: u64,
    pub max_query_memory_bytes: usize,
}

impl From<QuotaLimits> for SerQuotaLimits {
    fn from(q: QuotaLimits) -> Self {
        Self {
            max_active_series: q.max_active_series,
            max_new_series_per_hour: q.max_new_series_per_hour,
            new_series_burst: q.new_series_burst,
            max_write_samples_per_sec: q.max_write_samples_per_sec,
            write_samples_burst: q.write_samples_burst,
            max_write_bytes_per_sec: q.max_write_bytes_per_sec,
            write_bytes_burst: q.write_bytes_burst,
            max_concurrent_queries: q.max_concurrent_queries,
            max_query_scanned_series: q.max_query_scanned_series,
            max_query_memory_bytes: q.max_query_memory_bytes,
        }
    }
}

impl From<SerQuotaLimits> for QuotaLimits {
    fn from(q: SerQuotaLimits) -> Self {
        Self {
            max_active_series: q.max_active_series,
            max_new_series_per_hour: q.max_new_series_per_hour,
            new_series_burst: q.new_series_burst,
            max_write_samples_per_sec: q.max_write_samples_per_sec,
            write_samples_burst: q.write_samples_burst,
            max_write_bytes_per_sec: q.max_write_bytes_per_sec,
            write_bytes_burst: q.write_bytes_burst,
            max_concurrent_queries: q.max_concurrent_queries,
            max_query_scanned_series: q.max_query_scanned_series,
            max_query_memory_bytes: q.max_query_memory_bytes,
        }
    }
}

/// Serializable D8 logical coverage milestone persisted in `openraft`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerCoverageMilestone {
    pub replica_node: Option<u64>,
    pub scope_group: u32,
    pub tablet_id: u64,
    pub epoch: u64,
    pub committed_seq: u64,
    pub remaining_pending_time_ranges: Vec<(i64, i64)>,
    pub fully_caught_up: bool,
}

impl SerCoverageMilestone {
    pub fn from_contract(replica_node: Option<NodeId>, ms: &CoverageMilestone) -> Self {
        Self {
            replica_node: replica_node.map(|n| n.0),
            scope_group: ms.scope_group.0,
            tablet_id: ms.tablet_id.0,
            epoch: ms.epoch.0,
            committed_seq: ms.committed_seq.0,
            remaining_pending_time_ranges: ms
                .remaining_pending_time_ranges
                .iter()
                .map(|r| (r.min_ts, r.max_ts))
                .collect(),
            fully_caught_up: ms.fully_caught_up,
        }
    }
}

/// Persisted D5 migration phase for one tablet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum CpMigrationPhase {
    /// Steps 1–3: Target enrolled as `Learner`, pulling snapshot `1..=snapshot_cut_seq` + WAL tail.
    LearnerCatchingUp { snapshot_cut_seq: u64 },
    /// Step 4 committed: `target_node` promoted in `cutover_epoch`; `source_node` held as `RetainedSource`
    /// awaiting dual-replica logical coverage verification before physical disk deletion (Step 5 / `Inv7`).
    CutoverAwaitingDualCoverage {
        cutover_epoch: u64,
        cutover_seq: u64,
        #[serde(default)]
        primary_verified_seq: Option<u64>,
        #[serde(default)]
        secondary_verified_seq: Option<u64>,
    },
}

/// Persisted D5 whole-tablet migration descriptor inside [`CpTabletRecord`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpMigrationRecord {
    pub source_node: u64,
    pub target_node: u64,
    pub companion_node: u64,
    pub migrating_primary: bool,
    pub start_epoch: u64,
    pub phase: CpMigrationPhase,
}

/// Persisted `RetainedSource` donor descriptor inside [`CpTabletRecord`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpRetainedDonor {
    pub node_id: u64,
    pub max_donatable_seq: u64,
    pub covered_time_bounds: Option<(i64, i64)>,
    pub is_migration_source: bool,
    /// First sequence the donor holds: `1` (or `0` in older catalogs) for a full replica, the
    /// enrollment cut plus one for an interim replica that never copied history.
    #[serde(default)]
    pub from_seq: u64,
}

/// One tablet reconfiguration: a new epoch with its primary, secondary and retained donor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpFailover {
    pub scope_group: u32,
    pub tablet_id: u64,
    pub new_epoch: u64,
    pub new_primary: u64,
    pub new_secondary: Option<u64>,
    pub backfill_cut_seq: u64,
    pub backfill_time_range: Option<(i64, i64)>,
    pub donor_node: Option<u64>,
    pub retain_old_donor: Option<CpRetainedDonor>,
}

/// Persisted scope placement inside [`CpReplicatedCatalog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum SerScopePlacement {
    Shared {
        k: u16,
    },
    Dedicated {
        group_id: u32,
    },
    Promoted {
        old_shared_k: u16,
        new_group: u32,
        switch_ts_ms: i64,
    },
}

impl From<SerScopePlacement> for ScopePlacement {
    fn from(s: SerScopePlacement) -> Self {
        match s {
            SerScopePlacement::Shared { k } => Self::Shared { k },
            SerScopePlacement::Dedicated { group_id } => Self::Dedicated {
                group_id: ScopeGroupId(group_id),
            },
            SerScopePlacement::Promoted {
                old_shared_k,
                new_group,
                switch_ts_ms,
            } => Self::Promoted(PromotedScopePlacement {
                old_shared_k,
                new_group: ScopeGroupId(new_group),
                switch_ts_ms,
            }),
        }
    }
}

/// Persisted tablet metadata record inside [`CpReplicatedCatalog`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpTabletRecord {
    pub scope_group: u32,
    pub tablet_id: u64,
    pub slot_start: u16,
    pub slot_end_inclusive: u16,
    pub epoch: u64,
    pub allocated_epoch: u64,
    /// The leader authorized the non-caught-up secondary to copy history from the primary.
    #[serde(default)]
    pub backfill_started: bool,
    pub primary: u64,
    pub secondary: Option<u64>,
    pub primary_caught_up: bool,
    pub secondary_caught_up: bool,
    #[serde(default)]
    pub primary_verified_seq: Option<u64>,
    #[serde(default)]
    pub secondary_verified_seq: Option<u64>,
    pub committed_seq: u64,
    pub primary_pending_time_ranges: Vec<(i64, i64)>,
    pub secondary_backfill_cut_seq: u64,
    pub secondary_pending_time_ranges: Vec<(i64, i64)>,
    pub backfill_donor_node: Option<u64>,
    pub covered_time_bounds: Option<(i64, i64)>,
    pub retained_donors: BTreeMap<u64, CpRetainedDonor>,
    pub active_migration: Option<CpMigrationRecord>,
}

impl CpTabletRecord {
    pub fn primary_is_verified_through_committed(&self) -> bool {
        self.primary_caught_up
            && self
                .primary_verified_seq
                .is_some_and(|s| s >= self.committed_seq)
    }

    pub fn secondary_is_verified_through_committed(&self) -> bool {
        self.secondary.is_some()
            && self.secondary_caught_up
            && self
                .secondary_verified_seq
                .is_some_and(|s| s >= self.committed_seq)
    }

    fn member_is_verified_through_committed(&self, node: u64) -> Option<bool> {
        if node == self.primary {
            Some(self.primary_is_verified_through_committed())
        } else if self.secondary == Some(node) {
            Some(self.secondary_is_verified_through_committed())
        } else {
            None
        }
    }

    /// Every check a reconfiguration must pass, run by the state machine and by the planner
    /// before it proposes one.
    pub(crate) fn validate_failover(&self, change: &CpFailover) -> Result<(), String> {
        let CpFailover {
            new_epoch,
            new_primary,
            new_secondary,
            backfill_cut_seq,
            retain_old_donor,
            ..
        } = *change;
        if new_epoch <= self.allocated_epoch {
            return Err(format!(
                "new_epoch {new_epoch} must exceed allocated_epoch {}",
                self.allocated_epoch
            ));
        }
        if new_primary == 0 || new_secondary == Some(new_primary) || new_secondary == Some(0) {
            return Err("invalid new_primary / new_secondary".into());
        }
        self.validate_failover_members(new_primary, new_secondary, backfill_cut_seq)?;
        if let Some(donor) = retain_old_donor {
            if donor.node_id == 0
                || donor.node_id == new_primary
                || new_secondary == Some(donor.node_id)
            {
                return Err(
                    "retain_old_donor must be a valid node distinct from new_primary and new_secondary"
                        .into(),
                );
            }
            let max_committed = self.committed_seq.max(backfill_cut_seq);
            if donor.max_donatable_seq > max_committed {
                return Err(format!(
                    "retain_old_donor max_donatable_seq {} exceeds committed cut {max_committed}",
                    donor.max_donatable_seq
                ));
            }
            if new_secondary.is_some() && backfill_cut_seq < donor.max_donatable_seq {
                return Err(format!(
                    "backfill_cut_seq {backfill_cut_seq} must be >= retain_old_donor max_donatable_seq {}",
                    donor.max_donatable_seq
                ));
            }
        }
        Ok(())
    }

    /// Both members hold the whole committed history.
    pub(crate) fn is_dual_covered(&self) -> bool {
        self.primary_is_verified_through_committed()
            && self.secondary_is_verified_through_committed()
    }

    fn validate_failover_members(
        &self,
        new_primary: u64,
        new_secondary: Option<u64>,
        backfill_cut: u64,
    ) -> Result<(), String> {
        let Some(caught_up) = self.member_is_verified_through_committed(new_primary) else {
            return Err(format!(
                "new_primary {new_primary} holds no active replica of tablet {}",
                self.tablet_id
            ));
        };
        if new_secondary.is_some() && backfill_cut < self.committed_seq {
            return Err(format!(
                "tablet {} replacement cut {backfill_cut} is below committed seq {}",
                self.tablet_id, self.committed_seq
            ));
        }
        if !caught_up && new_secondary.is_some_and(|sec| self.retained_donors.contains_key(&sec)) {
            return Err(format!(
                "tablet {} requires a coverage milestone for {new_primary} before reusing its retained donor",
                self.tablet_id
            ));
        }
        Ok(())
    }
}

mod serde_tablet_map {
    use super::{BTreeMap, CpTabletRecord};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(
        map: &BTreeMap<(u32, u64), CpTabletRecord>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let values: Vec<&CpTabletRecord> = map.values().collect();
        values.serialize(serializer)
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<BTreeMap<(u32, u64), CpTabletRecord>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let values = Vec::<CpTabletRecord>::deserialize(deserializer)?;
        let mut map = BTreeMap::new();
        for rec in values {
            map.insert((rec.scope_group, rec.tablet_id), rec);
        }
        Ok(map)
    }
}

/// Complete deterministic Raft-replicated catalog state machine (`D1`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CpReplicatedCatalog {
    pub catalog_version: u64,
    /// The cluster version in force: the newest Raft commands and on-disk formats any node may
    /// write. Catalogs written before cluster versions existed are at the first version.
    #[serde(default = "upgrade::first_cluster_version")]
    pub cluster_version: u16,
    pub next_scope_id: u32,
    pub default_shared_k: u16,
    pub storage_nodes: BTreeMap<u64, bool>,
    /// Storage nodes marked for graceful evacuation (Stage 2 S5-1). Excluded from new placements
    /// and evacuated in bounded batches onto healthy non-draining peers.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub draining_nodes: BTreeSet<u64>,
    /// Storage node IDs permanently removed via `RemoveStorageNode` (Stage 2 S5-2). Prevents
    /// automatic re-join of a retired node ID while preserving consecutive join allocation.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub removed_nodes: BTreeSet<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expansion: Option<StorageExpansion>,
    pub route_key_to_scope: BTreeMap<String, u32>,
    pub scope_to_route_key: BTreeMap<u32, String>,
    pub scope_placements: BTreeMap<u32, SerScopePlacement>,
    pub scope_quotas: BTreeMap<u32, SerQuotaLimits>,
    /// Replicated A1 dynamic quota ledger (cluster_version >= 2; omitted when `None` for v1 compat).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_ledger: Option<quota_ledger::CpQuotaLedger>,
    #[serde(with = "serde_tablet_map")]
    pub tablets: BTreeMap<(u32, u64), CpTabletRecord>,
    pub migrations_completed: u64,
    pub failovers_completed: u64,
    pub committed_client_mutations: u64,
}

impl Default for CpReplicatedCatalog {
    fn default() -> Self {
        let mut scope_placements = BTreeMap::new();
        scope_placements.insert(
            ScopeId::DEFAULT.0,
            SerScopePlacement::Shared {
                k: DEFAULT_SHARED_SHUFFLE_K,
            },
        );
        scope_placements.insert(
            ScopeId::PLATFORM.0,
            SerScopePlacement::Shared {
                k: DEFAULT_SHARED_SHUFFLE_K,
            },
        );
        Self {
            catalog_version: 1,
            cluster_version: FIRST_CLUSTER_VERSION,
            next_scope_id: ScopeId::FIRST_ALLOCATABLE.0,
            default_shared_k: DEFAULT_SHARED_SHUFFLE_K,
            storage_nodes: BTreeMap::new(),
            draining_nodes: BTreeSet::new(),
            removed_nodes: BTreeSet::new(),
            expansion: None,
            route_key_to_scope: BTreeMap::new(),
            scope_to_route_key: BTreeMap::new(),
            scope_placements,
            scope_quotas: BTreeMap::new(),
            quota_ledger: None,
            tablets: BTreeMap::new(),
            migrations_completed: 0,
            failovers_completed: 0,
            committed_client_mutations: 0,
        }
    }
}

/// Low-frequency consensus commands persisted in `openraft` log entries (`D1`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum CpRequest {
    BootstrapCluster {
        storage_nodes: Vec<u64>,
        shared_shuffle_k: u16,
        initial_tablets: Vec<SerTabletSpec>,
    },
    SetNodeMembership {
        node_id: u64,
        healthy: bool,
    },
    EnsureRouteKey {
        route_key: String,
        shared_k: Option<u16>,
    },
    RenameRouteKey {
        old_key: String,
        new_key: String,
    },
    SetScopeQuota {
        scope_id: u32,
        limits: SerQuotaLimits,
    },
    PromoteScopeToDedicated {
        scope_id: u32,
        dedicated_group: u32,
        switch_ts_ms: i64,
        dedicated_tablets: Vec<SerTabletSpec>,
    },
    RegisterMigration {
        scope_group: u32,
        tablet_id: u64,
        source_node: u64,
        target_node: u64,
        snapshot_cut_seq: u64,
    },
    CutoverMigration {
        scope_group: u32,
        tablet_id: u64,
        expected_start_epoch: u64,
        new_epoch: u64,
        cutover_seq: u64,
    },
    CompleteMigrationReclaim {
        scope_group: u32,
        tablet_id: u64,
        source_node: u64,
    },
    FailoverTablet {
        scope_group: u32,
        tablet_id: u64,
        new_epoch: u64,
        new_primary: u64,
        new_secondary: Option<u64>,
        backfill_cut_seq: u64,
        backfill_time_range: Option<(i64, i64)>,
        donor_node: Option<u64>,
        retain_old_donor: Option<CpRetainedDonor>,
    },
    /// One Raft entry for every tablet the leader reconfigures in one planning pass.
    ReconfigureTablets(Vec<CpFailover>),
    /// Authorizes the secondary of `epoch` to copy the history it lacks from its primary.
    StartBackfill {
        scope_group: u32,
        tablet_id: u64,
        epoch: u64,
    },
    RecordCoverageMilestone(SerCoverageMilestone),
    RetireRetainedDonor {
        scope_group: u32,
        tablet_id: u64,
        donor_node: u64,
    },
    /// Several requests applied in order as one Raft entry, each with its own response. A batch
    /// counts as one committed mutation and may not contain another batch.
    Batch(Vec<CpRequest>),
    BeginExpansion {
        version: u64,
        plan: StorageExpansion,
    },
    FinishExpansion {
        node: u64,
    },
    /// Reuse the existing copy / revoke / promote protocol without enrolling a new member.
    BeginRebalance {
        version: u64,
        plan: StorageExpansion,
    },
    /// Raises the cluster version by one (TLA+ `ProposeRaise`). `checked` names the storage
    /// nodes and Raft members whose builds the leader saw support `version`; the raise takes
    /// effect only if they include every current one. It is always an entry of its own.
    RaiseClusterVersion {
        version: u16,
        checked: BTreeSet<u64>,
    },
    /// Discard an evacuated rebalance at the observed catalog version.
    /// The distinct tag makes older readers reject it during decoding.
    CancelRebalance {
        version: u64,
        node: u64,
    },
    /// Mark or unmark a storage node for graceful tablet evacuation (`drain` / `undrain`).
    SetNodeDrain {
        node_id: u64,
        draining: bool,
    },
    /// Remove a drained, empty, non-voting storage node from the catalog (Stage 2 S5-2).
    /// Checked against the active Raft voter set on apply (TLA+ `MembershipRelocation`).
    RemoveStorageNode {
        node_id: u64,
    },
    /// Atomic A1 dynamic quota ledger mutation (gated by `cluster_version >= A1_QUOTA_CLUSTER_VERSION`).
    QuotaLedgerOp(quota_ledger::QuotaLedgerCommand),
}

impl CpRequest {
    fn changes_epoch(&self) -> bool {
        match self {
            Self::ReconfigureTablets(_)
            | Self::FailoverTablet { .. }
            | Self::CutoverMigration { .. } => true,
            Self::Batch(entries) => entries.iter().any(Self::changes_epoch),
            _ => false,
        }
    }
}

impl std::fmt::Display for CpRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::BootstrapCluster { .. } => "BootstrapCluster",
            Self::SetNodeMembership { .. } => "SetNodeMembership",
            Self::EnsureRouteKey { .. } => "EnsureRouteKey",
            Self::RenameRouteKey { .. } => "RenameRouteKey",
            Self::SetScopeQuota { .. } => "SetScopeQuota",
            Self::PromoteScopeToDedicated { .. } => "PromoteScopeToDedicated",
            Self::RegisterMigration { .. } => "RegisterMigration",
            Self::CutoverMigration { .. } => "CutoverMigration",
            Self::CompleteMigrationReclaim { .. } => "CompleteMigrationReclaim",
            Self::FailoverTablet { .. } => "FailoverTablet",
            Self::ReconfigureTablets(_) => "ReconfigureTablets",
            Self::StartBackfill { .. } => "StartBackfill",
            Self::RecordCoverageMilestone(_) => "RecordCoverageMilestone",
            Self::RetireRetainedDonor { .. } => "RetireRetainedDonor",
            Self::Batch(_) => "Batch",
            Self::BeginExpansion { .. } => "BeginExpansion",
            Self::FinishExpansion { .. } => "FinishExpansion",
            Self::BeginRebalance { .. } => "BeginRebalance",
            Self::RaiseClusterVersion { .. } => "RaiseClusterVersion",
            Self::CancelRebalance { .. } => "CancelRebalance",
            Self::SetNodeDrain { .. } => "SetNodeDrain",
            Self::RemoveStorageNode { .. } => "RemoveStorageNode",
            Self::QuotaLedgerOp(_) => "QuotaLedgerOp",
        };
        f.write_str(name)
    }
}

/// Deterministic application response returned by `CpRaftStore::apply_to_state_machine`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CpResponse {
    CatalogVersion(u64),
    ScopeAllocated {
        scope_id: u32,
        catalog_version: u64,
    },
    EpochTransition {
        epoch: u64,
        catalog_version: u64,
    },
    /// Per-change new epoch, in request order; `None` marks a rejected change.
    Reconfigured {
        epochs: Vec<Option<u64>>,
        catalog_version: u64,
    },
    /// One response per request of a [`CpRequest::Batch`], in order.
    Batch(Vec<CpResponse>),
    /// Deterministic result of applying [`CpRequest::QuotaLedgerOp`].
    QuotaLedger(quota_ledger::QuotaLedgerReply),
    Rejected(String),
}

impl CpReplicatedCatalog {
    fn insert_tablet_spec(&mut self, spec: &SerTabletSpec) -> Result<(), String> {
        let sr = SlotRange::new(spec.slot_start, spec.slot_end_inclusive)
            .map_err(|e| format!("invalid slot_range: {e}"))?;
        if spec.tablet_id == 0 || spec.epoch == 0 || spec.primary == 0 {
            return Err("tablet_id, epoch, and primary must be >= 1".to_string());
        }
        if spec.secondary == Some(spec.primary) {
            return Err("secondary cannot equal primary".to_string());
        }
        if self
            .tablets
            .contains_key(&(spec.scope_group, spec.tablet_id))
        {
            return Err(format!(
                "tablet ({}, {}) already exists",
                spec.scope_group, spec.tablet_id
            ));
        }
        self.storage_nodes.entry(spec.primary).or_insert(true);
        if let Some(sec) = spec.secondary {
            if sec == 0 {
                return Err("secondary node_id must be >= 1".to_string());
            }
            self.storage_nodes.entry(sec).or_insert(true);
        }
        self.tablets.insert(
            (spec.scope_group, spec.tablet_id),
            CpTabletRecord {
                scope_group: spec.scope_group,
                tablet_id: spec.tablet_id,
                slot_start: sr.start,
                slot_end_inclusive: sr.end_inclusive,
                epoch: spec.epoch,
                allocated_epoch: spec.epoch,
                backfill_started: false,
                primary: spec.primary,
                secondary: spec.secondary,
                primary_caught_up: true,
                secondary_caught_up: spec.secondary.is_some(),
                primary_verified_seq: Some(0),
                secondary_verified_seq: spec.secondary.map(|_| 0),
                committed_seq: 0,
                primary_pending_time_ranges: Vec::new(),
                secondary_backfill_cut_seq: 0,
                secondary_pending_time_ranges: Vec::new(),
                backfill_donor_node: None,
                covered_time_bounds: None,
                retained_donors: BTreeMap::new(),
                active_migration: None,
            },
        );
        Ok(())
    }

    fn apply_failover(&mut self, change: CpFailover) -> CpResponse {
        let CpFailover {
            scope_group,
            tablet_id,
            new_epoch,
            new_primary,
            new_secondary,
            backfill_cut_seq,
            backfill_time_range,
            donor_node,
            retain_old_donor,
        } = change;
        let Some(t) = self.tablets.get_mut(&(scope_group, tablet_id)) else {
            return CpResponse::Rejected(format!("unknown tablet ({scope_group}, {tablet_id})"));
        };
        if let Err(reason) = t.validate_failover(&change) {
            return CpResponse::Rejected(reason);
        }
        let (prior_verified_full, prior_verified_seq, prior_pending_ranges) =
            if new_primary == t.primary {
                (
                    t.primary_is_verified_through_committed(),
                    t.primary_verified_seq,
                    t.primary_pending_time_ranges.clone(),
                )
            } else {
                (
                    t.secondary_is_verified_through_committed(),
                    t.secondary_verified_seq,
                    t.secondary_pending_time_ranges.clone(),
                )
            };
        let new_committed = t.committed_seq.max(backfill_cut_seq);
        if !prior_verified_full {
            t.primary_caught_up = false;
            t.primary_verified_seq = None;
            t.primary_pending_time_ranges = prior_pending_ranges;
        } else {
            // Never fabricate a higher verified_seq on failover; carry over only
            // what new_primary actually verified prior to this transition.
            t.primary_caught_up = true;
            t.primary_verified_seq = prior_verified_seq;
            t.primary_pending_time_ranges.clear();
        }

        // A secondary that already holds the history (a returning donor, the former primary
        // after a handoff, or the same secondary at a new epoch) copies only the writes it
        // missed, so it starts at once; an interim replica waits for the dead-node delay.
        let returning = new_secondary.is_some_and(|sec| {
            t.retained_donors
                .get(&sec)
                .is_some_and(|d| d.holds_history() && !d.is_migration_source)
                || (sec == t.primary && t.primary_is_verified_through_committed())
                || (Some(sec) == t.secondary && t.secondary_is_verified_through_committed())
        });
        t.epoch = new_epoch;
        t.allocated_epoch = new_epoch;
        t.primary = new_primary;
        t.backfill_started = returning
            || self
                .expansion
                .as_ref()
                .is_some_and(|plan| Some(plan.node) == new_secondary && plan.includes(tablet_id));
        t.secondary = new_secondary;
        t.committed_seq = new_committed;
        t.active_migration = None;
        for donor in t.retained_donors.values_mut() {
            donor.is_migration_source = false;
        }
        if let Some(mut donor) = retain_old_donor {
            donor.is_migration_source = false;
            t.retained_donors.insert(donor.node_id, donor);
        }
        t.retained_donors.remove(&new_primary);
        if let Some(sec) = new_secondary {
            t.retained_donors.remove(&sec);
        }

        if let Some(sec) = new_secondary {
            self.storage_nodes.entry(sec).or_insert(true);
            let has_retained_donors = !t.retained_donors.is_empty();
            if backfill_cut_seq == 0 && new_committed == 0 && !has_retained_donors {
                t.secondary_caught_up = true;
                t.secondary_verified_seq = Some(0);
                t.secondary_backfill_cut_seq = 0;
                t.secondary_pending_time_ranges.clear();
                t.backfill_donor_node = None;
            } else {
                t.secondary_caught_up = false;
                t.secondary_verified_seq = None;
                t.secondary_backfill_cut_seq = backfill_cut_seq;
                t.secondary_pending_time_ranges = if backfill_cut_seq > 0 {
                    backfill_time_range
                        .or(t.covered_time_bounds)
                        .into_iter()
                        .collect()
                } else {
                    Vec::new()
                };
                t.backfill_donor_node = Some(donor_node.unwrap_or(new_primary));
            }
        } else {
            t.secondary_caught_up = false;
            t.secondary_verified_seq = None;
            t.secondary_backfill_cut_seq = 0;
            t.secondary_pending_time_ranges.clear();
        }
        self.failovers_completed = self.failovers_completed.saturating_add(1);
        self.catalog_version = self.catalog_version.saturating_add(1);
        CpResponse::EpochTransition {
            epoch: new_epoch,
            catalog_version: self.catalog_version,
        }
    }

    fn set_node_drain(&mut self, node_id: u64, draining: bool) -> CpResponse {
        if node_id == 0 || !self.storage_nodes.contains_key(&node_id) {
            return CpResponse::Rejected(format!("unknown storage node {node_id}"));
        }
        if draining {
            if self.draining_nodes.contains(&node_id) {
                return CpResponse::CatalogVersion(self.catalog_version);
            }
            let remaining = self
                .storage_nodes
                .keys()
                .filter(|&&id| id != node_id && !self.draining_nodes.contains(&id))
                .count();
            if remaining < 2 {
                return CpResponse::Rejected(format!(
                    "cannot drain node {node_id}: at least 2 non-draining storage nodes must remain for RF=2"
                ));
            }
            self.draining_nodes.insert(node_id);
            self.catalog_version = self.catalog_version.saturating_add(1);
            return CpResponse::CatalogVersion(self.catalog_version);
        }
        if self.draining_nodes.remove(&node_id) {
            self.catalog_version = self.catalog_version.saturating_add(1);
        }
        CpResponse::CatalogVersion(self.catalog_version)
    }

    pub(super) fn remove_storage_node(
        &mut self,
        node_id: u64,
        voters: &BTreeSet<u64>,
    ) -> CpResponse {
        if node_id == 0 || !self.storage_nodes.contains_key(&node_id) {
            return CpResponse::Rejected(format!("unknown storage node {node_id}"));
        }
        if voters.contains(&node_id) {
            return CpResponse::Rejected(format!(
                "cannot remove node {node_id}: node is an active Raft voter; relocate its voter role first"
            ));
        }
        if self.storage_nodes.len() <= 3 {
            return CpResponse::Rejected(format!(
                "cannot remove node {node_id}: at least 3 storage nodes must remain"
            ));
        }
        if self.expansion.is_some() {
            return CpResponse::Rejected(format!(
                "cannot remove node {node_id} while an expansion or rebalance is in progress"
            ));
        }
        if !self.draining_nodes.contains(&node_id) {
            return CpResponse::Rejected(format!(
                "cannot remove node {node_id}: node must be drained first"
            ));
        }
        let still_referenced = self.tablets.values().any(|t| {
            t.primary == node_id
                || t.secondary == Some(node_id)
                || t.retained_donors.contains_key(&node_id)
                || t.active_migration.as_ref().is_some_and(|m| {
                    m.source_node == node_id
                        || m.target_node == node_id
                        || m.companion_node == node_id
                })
        });
        if still_referenced {
            return CpResponse::Rejected(format!(
                "cannot remove node {node_id}: node still holds active tablets, donors, or migrations"
            ));
        }
        self.storage_nodes.remove(&node_id);
        self.draining_nodes.remove(&node_id);
        self.removed_nodes.insert(node_id);
        self.catalog_version = self.catalog_version.saturating_add(1);
        CpResponse::CatalogVersion(self.catalog_version)
    }

    fn apply_request(&mut self, req: CpRequest) -> CpResponse {
        self.committed_client_mutations = self.committed_client_mutations.saturating_add(1);
        match req {
            CpRequest::Batch(requests) => CpResponse::Batch(
                requests
                    .into_iter()
                    .map(|req| match req {
                        CpRequest::Batch(_) => CpResponse::Rejected("nested batch".into()),
                        req => self.apply_one(req),
                    })
                    .collect(),
            ),
            req => self.apply_one(req),
        }
    }

    fn apply_one(&mut self, req: CpRequest) -> CpResponse {
        match req {
            CpRequest::BeginExpansion { version, plan } => self.start_expansion(version, plan),
            CpRequest::FinishExpansion { node } => self.finish_expansion(node),
            CpRequest::BeginRebalance { version, plan } => self.start_rebalance(version, plan),
            CpRequest::CancelRebalance { version, node } => self.cancel_rebalance(version, node),
            CpRequest::SetNodeDrain { node_id, draining } => self.set_node_drain(node_id, draining),
            CpRequest::RemoveStorageNode { .. } => CpResponse::Rejected(
                "RemoveStorageNode must be applied as a top-level entry with Raft membership"
                    .into(),
            ),
            CpRequest::Batch(_) => CpResponse::Rejected("nested batch".into()),
            CpRequest::RaiseClusterVersion { .. } => {
                CpResponse::Rejected("a cluster version raise must be an entry of its own".into())
            }
            CpRequest::QuotaLedgerOp(_) => CpResponse::Rejected(
                "QuotaLedgerOp must be applied as a single atomic top-level entry".into(),
            ),
            CpRequest::ReconfigureTablets(changes) => {
                let epochs = changes
                    .into_iter()
                    .map(|change| match self.apply_failover(change) {
                        CpResponse::EpochTransition { epoch, .. } => Some(epoch),
                        _ => None,
                    })
                    .collect();
                CpResponse::Reconfigured {
                    epochs,
                    catalog_version: self.catalog_version,
                }
            }
            CpRequest::StartBackfill {
                scope_group,
                tablet_id,
                epoch,
            } => {
                let Some(t) = self.tablets.get_mut(&(scope_group, tablet_id)) else {
                    return CpResponse::Rejected(format!(
                        "unknown tablet ({scope_group}, {tablet_id})"
                    ));
                };
                if t.epoch != epoch || t.secondary_is_verified_through_committed() {
                    return CpResponse::Rejected(format!(
                        "tablet {tablet_id} epoch {epoch} has no secondary to backfill"
                    ));
                }
                t.backfill_started = true;
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::CatalogVersion(self.catalog_version)
            }
            CpRequest::BootstrapCluster {
                storage_nodes,
                shared_shuffle_k,
                initial_tablets,
            } => {
                if shared_shuffle_k == 0 || shared_shuffle_k > 32 {
                    return CpResponse::Rejected("shared_shuffle_k must be in 1..=32".to_string());
                }
                if !self.storage_nodes.is_empty() || !self.tablets.is_empty() {
                    return CpResponse::Rejected("cluster is already bootstrapped".to_string());
                }
                let mut trial = self.clone();
                trial.default_shared_k = shared_shuffle_k;
                trial.scope_placements.insert(
                    ScopeId::DEFAULT.0,
                    SerScopePlacement::Shared {
                        k: shared_shuffle_k,
                    },
                );
                trial.scope_placements.insert(
                    ScopeId::PLATFORM.0,
                    SerScopePlacement::Shared {
                        k: shared_shuffle_k,
                    },
                );
                for nid in storage_nodes {
                    if nid == 0 {
                        return CpResponse::Rejected("storage node_id must be >= 1".to_string());
                    }
                    trial.storage_nodes.insert(nid, true);
                }
                for spec in &initial_tablets {
                    if let Err(msg) = trial.insert_tablet_spec(spec) {
                        return CpResponse::Rejected(msg);
                    }
                }
                if let Err(e) = trial.build_routing_snapshot(&VolatileLeaderOverlay::default()) {
                    return CpResponse::Rejected(format!("invalid bootstrap topology: {e}"));
                }
                *self = trial;
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::CatalogVersion(self.catalog_version)
            }
            CpRequest::SetNodeMembership { node_id, healthy } => {
                if node_id == 0 {
                    return CpResponse::Rejected("node_id must be >= 1".to_string());
                }
                self.storage_nodes.insert(node_id, healthy);
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::CatalogVersion(self.catalog_version)
            }
            CpRequest::EnsureRouteKey {
                route_key,
                shared_k,
            } => {
                let parsed = match RouteKey::parse(&route_key) {
                    Ok(rk) => rk,
                    Err(e) => return CpResponse::Rejected(format!("invalid RouteKey: {e}")),
                };
                if parsed.as_str() == hourwing_router::RESERVED_PLATFORM_KEY {
                    return CpResponse::ScopeAllocated {
                        scope_id: ScopeId::PLATFORM.0,
                        catalog_version: self.catalog_version,
                    };
                }
                if parsed.is_reserved_system_namespace() {
                    return CpResponse::Rejected(format!(
                        "reserved system RouteKey '{}' cannot be dynamically allocated",
                        parsed.as_str()
                    ));
                }
                if let Some(&existing) = self.route_key_to_scope.get(parsed.as_str()) {
                    return CpResponse::ScopeAllocated {
                        scope_id: existing,
                        catalog_version: self.catalog_version,
                    };
                }
                let k = shared_k.unwrap_or(self.default_shared_k);
                if k == 0 || k > 32 {
                    return CpResponse::Rejected("shared_k must be in 1..=32".to_string());
                }
                let sid = self.next_scope_id;
                self.next_scope_id = self.next_scope_id.saturating_add(1);
                self.route_key_to_scope
                    .insert(parsed.as_str().to_owned(), sid);
                self.scope_to_route_key
                    .insert(sid, parsed.as_str().to_owned());
                self.scope_placements
                    .insert(sid, SerScopePlacement::Shared { k });
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::ScopeAllocated {
                    scope_id: sid,
                    catalog_version: self.catalog_version,
                }
            }
            CpRequest::RenameRouteKey { old_key, new_key } => {
                let (Ok(old_rk), Ok(new_rk)) =
                    (RouteKey::parse(&old_key), RouteKey::parse(&new_key))
                else {
                    return CpResponse::Rejected("invalid RouteKey in rename".to_string());
                };
                if old_rk.is_reserved_system_namespace() || new_rk.is_reserved_system_namespace() {
                    return CpResponse::Rejected(
                        "reserved system RouteKey cannot be renamed".to_string(),
                    );
                }
                let Some(&sid) = self.route_key_to_scope.get(old_rk.as_str()) else {
                    return CpResponse::Rejected(format!("unknown RouteKey '{}'", old_rk.as_str()));
                };
                if old_rk == new_rk {
                    return CpResponse::ScopeAllocated {
                        scope_id: sid,
                        catalog_version: self.catalog_version,
                    };
                }
                if self.route_key_to_scope.contains_key(new_rk.as_str()) {
                    return CpResponse::Rejected(format!(
                        "target RouteKey '{}' is already bound",
                        new_rk.as_str()
                    ));
                }
                self.route_key_to_scope.remove(old_rk.as_str());
                self.route_key_to_scope
                    .insert(new_rk.as_str().to_owned(), sid);
                self.scope_to_route_key
                    .insert(sid, new_rk.as_str().to_owned());
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::ScopeAllocated {
                    scope_id: sid,
                    catalog_version: self.catalog_version,
                }
            }
            CpRequest::SetScopeQuota { scope_id, limits } => {
                if !self.scope_placements.contains_key(&scope_id) {
                    return CpResponse::Rejected(format!("unknown ScopeId({scope_id})"));
                }
                self.scope_quotas.insert(scope_id, limits);
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::CatalogVersion(self.catalog_version)
            }
            CpRequest::PromoteScopeToDedicated {
                scope_id,
                dedicated_group,
                switch_ts_ms,
                dedicated_tablets,
            } => {
                if dedicated_group == ScopeGroupId::SHARED.0 {
                    return CpResponse::Rejected(
                        "dedicated_group cannot be ScopeGroupId::SHARED (0)".to_string(),
                    );
                }
                let Some(&cur_placement) = self.scope_placements.get(&scope_id) else {
                    return CpResponse::Rejected(format!("unknown ScopeId({scope_id})"));
                };
                let old_k = match cur_placement {
                    SerScopePlacement::Shared { k } => k,
                    _ => {
                        return CpResponse::Rejected(
                            "only a Shared scope can be promoted to Dedicated".to_string(),
                        )
                    }
                };
                if dedicated_tablets.is_empty() {
                    return CpResponse::Rejected(
                        "dedicated_tablets must partition 0..=4095".to_string(),
                    );
                }
                for spec in &dedicated_tablets {
                    if spec.scope_group != dedicated_group {
                        return CpResponse::Rejected(
                            "dedicated tablet spec scope_group mismatch".to_string(),
                        );
                    }
                }
                let mut trial = self.clone();
                for spec in &dedicated_tablets {
                    if let Err(msg) = trial.insert_tablet_spec(spec) {
                        return CpResponse::Rejected(msg);
                    }
                }
                trial.scope_placements.insert(
                    scope_id,
                    SerScopePlacement::Promoted {
                        old_shared_k: old_k,
                        new_group: dedicated_group,
                        switch_ts_ms,
                    },
                );
                if let Err(e) = trial.build_routing_snapshot(&VolatileLeaderOverlay::default()) {
                    return CpResponse::Rejected(format!("invalid dedicated group topology: {e}"));
                }
                *self = trial;
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::CatalogVersion(self.catalog_version)
            }
            CpRequest::RegisterMigration {
                scope_group,
                tablet_id,
                source_node,
                target_node,
                snapshot_cut_seq,
            } => {
                let Some(t) = self.tablets.get_mut(&(scope_group, tablet_id)) else {
                    return CpResponse::Rejected(format!(
                        "unknown tablet ({scope_group}, {tablet_id})"
                    ));
                };
                if t.active_migration.is_some() {
                    return CpResponse::Rejected("tablet already has an active migration".into());
                }
                if !t.primary_is_verified_through_committed()
                    || !t.secondary_is_verified_through_committed()
                {
                    return CpResponse::Rejected(format!(
                        "tablet must have both active members verified through committed_seq {} before starting D5 migration (primary={:?}, secondary={:?})",
                        t.committed_seq, t.primary_verified_seq, t.secondary_verified_seq
                    ));
                }
                if snapshot_cut_seq < t.committed_seq {
                    return CpResponse::Rejected(format!(
                        "snapshot_cut_seq {snapshot_cut_seq} must be >= tablet committed_seq {}",
                        t.committed_seq
                    ));
                }
                let Some(sec_node) = t.secondary else {
                    return CpResponse::Rejected("D5 migration requires RF=2 active pair".into());
                };
                if target_node == 0 || target_node == t.primary || target_node == sec_node {
                    return CpResponse::Rejected(
                        "migration target_node must be valid and distinct from active pair".into(),
                    );
                }
                let (migrating_primary, companion_node) = if source_node == t.primary {
                    (true, sec_node)
                } else if source_node == sec_node {
                    (false, t.primary)
                } else {
                    return CpResponse::Rejected(
                        "migration source_node is not an active member of tablet".into(),
                    );
                };
                self.storage_nodes.entry(target_node).or_insert(true);
                let start_epoch = t.epoch;
                t.active_migration = Some(CpMigrationRecord {
                    source_node,
                    target_node,
                    companion_node,
                    migrating_primary,
                    start_epoch,
                    phase: CpMigrationPhase::LearnerCatchingUp { snapshot_cut_seq },
                });
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::EpochTransition {
                    epoch: start_epoch,
                    catalog_version: self.catalog_version,
                }
            }
            CpRequest::CutoverMigration {
                scope_group,
                tablet_id,
                expected_start_epoch,
                new_epoch,
                cutover_seq,
            } => {
                let Some(t) = self.tablets.get_mut(&(scope_group, tablet_id)) else {
                    return CpResponse::Rejected(format!(
                        "unknown tablet ({scope_group}, {tablet_id})"
                    ));
                };
                let Some(mig) = t.active_migration else {
                    return CpResponse::Rejected("no active migration on tablet".into());
                };
                let CpMigrationPhase::LearnerCatchingUp { snapshot_cut_seq } = mig.phase else {
                    return CpResponse::Rejected(
                        "migration is not in LearnerCatchingUp phase".into(),
                    );
                };
                if t.epoch != expected_start_epoch || mig.start_epoch != expected_start_epoch {
                    return CpResponse::Rejected("migration start_epoch mismatch".into());
                }
                if new_epoch <= t.allocated_epoch {
                    return CpResponse::Rejected(format!(
                        "new_epoch {new_epoch} must exceed allocated_epoch {}",
                        t.allocated_epoch
                    ));
                }
                let min_cutover_seq = snapshot_cut_seq.max(t.committed_seq);
                if cutover_seq < min_cutover_seq {
                    return CpResponse::Rejected(format!(
                        "cutover_seq {cutover_seq} must be >= required cut {min_cutover_seq}"
                    ));
                }
                let (new_p, new_s) = if mig.migrating_primary {
                    (mig.target_node, mig.companion_node)
                } else {
                    (mig.companion_node, mig.target_node)
                };
                let prev_bounds = t.covered_time_bounds;
                t.epoch = new_epoch;
                t.allocated_epoch = new_epoch;
                t.primary = new_p;
                t.secondary = Some(new_s);
                t.backfill_started = false;
                // Require explicit post-cutover dual-coverage verification before Step 5 physical drop (`Inv7`).
                // Never fabricate a higher verified_seq for either member on cutover.
                if mig.migrating_primary {
                    let companion_verified = t.secondary_verified_seq;
                    t.primary_caught_up = false;
                    t.secondary_caught_up = true;
                    t.primary_verified_seq = None;
                    t.secondary_verified_seq = companion_verified;
                } else {
                    let companion_verified = t.primary_verified_seq;
                    t.primary_caught_up = true;
                    t.secondary_caught_up = false;
                    t.primary_verified_seq = companion_verified;
                    t.secondary_verified_seq = None;
                }
                t.committed_seq = t.committed_seq.max(cutover_seq);
                // A node rejoining the active pair supersedes any `RetainedSource` copy it held, so
                // its donor entry must go: retiring it later would delete a live replica.
                t.retained_donors.remove(&new_p);
                t.retained_donors.remove(&new_s);
                t.retained_donors.insert(
                    mig.source_node,
                    CpRetainedDonor {
                        node_id: mig.source_node,
                        max_donatable_seq: cutover_seq,
                        covered_time_bounds: prev_bounds,
                        is_migration_source: true,
                        from_seq: 1,
                    },
                );
                t.active_migration = Some(CpMigrationRecord {
                    phase: CpMigrationPhase::CutoverAwaitingDualCoverage {
                        cutover_epoch: new_epoch,
                        cutover_seq,
                        primary_verified_seq: None,
                        secondary_verified_seq: None,
                    },
                    ..mig
                });
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::EpochTransition {
                    epoch: new_epoch,
                    catalog_version: self.catalog_version,
                }
            }
            CpRequest::CompleteMigrationReclaim {
                scope_group,
                tablet_id,
                source_node,
            } => {
                let Some(t) = self.tablets.get_mut(&(scope_group, tablet_id)) else {
                    return CpResponse::Rejected(format!(
                        "unknown tablet ({scope_group}, {tablet_id})"
                    ));
                };
                let Some(mig) = t.active_migration else {
                    return CpResponse::Rejected("no active migration awaiting reclaim".into());
                };
                let CpMigrationPhase::CutoverAwaitingDualCoverage {
                    cutover_seq,
                    primary_verified_seq,
                    secondary_verified_seq,
                    ..
                } = mig.phase
                else {
                    return CpResponse::Rejected(
                        "migration has not completed Step 4 cutover yet".into(),
                    );
                };
                if mig.source_node != source_node {
                    return CpResponse::Rejected("migration source_node mismatch".into());
                }
                // Inv7 Hard Barrier: NEVER permit Step 5 physical source deletion until BOTH active
                // replicas in the new epoch have verified full logical coverage!
                if !t.primary_caught_up || !t.secondary_caught_up || t.committed_seq < cutover_seq {
                    return CpResponse::Rejected(format!(
                        "Inv7 dual-coverage barrier unsatisfied for tablet {}: primary_caught_up={}, secondary_caught_up={}, committed_seq={} (need >= {})",
                        tablet_id, t.primary_caught_up, t.secondary_caught_up, t.committed_seq, cutover_seq
                    ));
                }
                let required_seq = cutover_seq.max(t.committed_seq);
                if primary_verified_seq.is_none_or(|s| s < required_seq)
                    || secondary_verified_seq.is_none_or(|s| s < required_seq)
                {
                    return CpResponse::Rejected(format!(
                        "Inv7 dual-member migration coverage unsatisfied for tablet {tablet_id}: primary_verified_seq={primary_verified_seq:?}, secondary_verified_seq={secondary_verified_seq:?} (need >= {required_seq})"
                    ));
                }
                t.retained_donors.remove(&source_node);
                t.active_migration = None;
                self.migrations_completed = self.migrations_completed.saturating_add(1);
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::CatalogVersion(self.catalog_version)
            }
            CpRequest::FailoverTablet {
                scope_group,
                tablet_id,
                new_epoch,
                new_primary,
                new_secondary,
                backfill_cut_seq,
                backfill_time_range,
                donor_node,
                retain_old_donor,
            } => self.apply_failover(CpFailover {
                scope_group,
                tablet_id,
                new_epoch,
                new_primary,
                new_secondary,
                backfill_cut_seq,
                backfill_time_range,
                donor_node,
                retain_old_donor,
            }),
            CpRequest::RecordCoverageMilestone(ms) => {
                let Some(t) = self.tablets.get_mut(&(ms.scope_group, ms.tablet_id)) else {
                    return CpResponse::Rejected(format!(
                        "unknown tablet ({}, {})",
                        ms.scope_group, ms.tablet_id
                    ));
                };
                if ms.epoch < t.epoch {
                    return CpResponse::CatalogVersion(self.catalog_version);
                }
                if ms.epoch > t.epoch {
                    return CpResponse::Rejected(format!(
                        "coverage milestone epoch {} is ahead of tablet epoch {}",
                        ms.epoch, t.epoch
                    ));
                }
                let Some(reporting_node) = ms.replica_node else {
                    return CpResponse::Rejected(format!(
                        "coverage milestone for tablet {} must identify the reporting active member",
                        ms.tablet_id
                    ));
                };
                if reporting_node != t.primary && t.secondary != Some(reporting_node) {
                    return CpResponse::Rejected(format!(
                        "node {reporting_node} is not an active member of tablet {}",
                        ms.tablet_id
                    ));
                }
                let targets_primary = reporting_node == t.primary;
                let targets_secondary = t.secondary == Some(reporting_node);
                if ms.fully_caught_up {
                    let mut required = 0;
                    if let Some(CpMigrationRecord {
                        phase: CpMigrationPhase::CutoverAwaitingDualCoverage { cutover_seq, .. },
                        ..
                    }) = t.active_migration
                    {
                        required = cutover_seq.max(t.committed_seq);
                    }
                    if targets_primary && !t.primary_is_verified_through_committed() {
                        required = required.max(t.committed_seq);
                    }
                    if targets_secondary && !t.secondary_is_verified_through_committed() {
                        required = required
                            .max(t.secondary_backfill_cut_seq)
                            .max(t.committed_seq);
                    }
                    if ms.committed_seq < required {
                        return CpResponse::Rejected(format!(
                            "replica reports full coverage at seq {} but tablet {} needs {}",
                            ms.committed_seq, ms.tablet_id, required
                        ));
                    }
                }
                t.committed_seq = t.committed_seq.max(ms.committed_seq);

                if targets_primary {
                    if ms.fully_caught_up {
                        t.primary_caught_up = true;
                        t.primary_verified_seq = Some(
                            t.primary_verified_seq
                                .map_or(ms.committed_seq, |prev| prev.max(ms.committed_seq)),
                        );
                        t.primary_pending_time_ranges.clear();
                    } else {
                        t.primary_caught_up = false;
                        t.primary_verified_seq = None;
                        t.primary_pending_time_ranges = ms.remaining_pending_time_ranges.clone();
                    }
                }
                if targets_secondary {
                    if ms.fully_caught_up {
                        t.secondary_caught_up = true;
                        t.secondary_verified_seq = Some(
                            t.secondary_verified_seq
                                .map_or(ms.committed_seq, |prev| prev.max(ms.committed_seq)),
                        );
                        t.secondary_backfill_cut_seq = 0;
                        t.secondary_pending_time_ranges.clear();
                        if t.secondary_is_verified_through_committed() {
                            t.backfill_started = false;
                        }
                    } else {
                        t.secondary_caught_up = false;
                        t.secondary_verified_seq = None;
                        t.secondary_pending_time_ranges = ms.remaining_pending_time_ranges;
                    }
                }
                if let Some(CpMigrationRecord {
                    phase:
                        CpMigrationPhase::CutoverAwaitingDualCoverage {
                            cutover_epoch,
                            cutover_seq,
                            primary_verified_seq,
                            secondary_verified_seq,
                        },
                    ..
                }) = t.active_migration.as_mut()
                {
                    if ms.epoch == *cutover_epoch
                        && ms.fully_caught_up
                        && ms.committed_seq >= *cutover_seq
                    {
                        if targets_primary {
                            *primary_verified_seq = Some(
                                primary_verified_seq
                                    .map_or(ms.committed_seq, |prev| prev.max(ms.committed_seq)),
                            );
                        }
                        if targets_secondary {
                            *secondary_verified_seq = Some(
                                secondary_verified_seq
                                    .map_or(ms.committed_seq, |prev| prev.max(ms.committed_seq)),
                            );
                        }
                    } else if ms.epoch == *cutover_epoch && !ms.fully_caught_up {
                        if targets_primary {
                            *primary_verified_seq = None;
                        }
                        if targets_secondary {
                            *secondary_verified_seq = None;
                        }
                    }
                }
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::CatalogVersion(self.catalog_version)
            }
            CpRequest::RetireRetainedDonor {
                scope_group,
                tablet_id,
                donor_node,
            } => {
                let Some(t) = self.tablets.get_mut(&(scope_group, tablet_id)) else {
                    return CpResponse::Rejected(format!(
                        "unknown tablet ({scope_group}, {tablet_id})"
                    ));
                };
                if !t.primary_is_verified_through_committed()
                    || !t.secondary_is_verified_through_committed()
                {
                    return CpResponse::Rejected(
                        "cannot retire RetainedSource donor before active pair is dual-covered"
                            .into(),
                    );
                }
                let is_active_member = donor_node == t.primary
                    || t.secondary == Some(donor_node)
                    || t.active_migration
                        .is_some_and(|m| m.target_node == donor_node);
                if is_active_member {
                    return CpResponse::Rejected(format!(
                        "node {donor_node} is an active member of tablet {tablet_id}; refusing to retire it as a donor"
                    ));
                }
                let Some(donor) = t.retained_donors.get(&donor_node) else {
                    return CpResponse::Rejected(format!(
                        "node {donor_node} is not a retained donor of tablet {tablet_id}"
                    ));
                };
                if donor.is_migration_source {
                    return CpResponse::Rejected(format!(
                        "node {donor_node} is an active D5 migration source for tablet {tablet_id}; use CompleteMigrationReclaim"
                    ));
                }
                let donor_required_seq = t.committed_seq.max(donor.max_donatable_seq);
                if t.primary_verified_seq
                    .is_none_or(|s| s < donor_required_seq)
                    || t.secondary_verified_seq
                        .is_none_or(|s| s < donor_required_seq)
                {
                    return CpResponse::Rejected(format!(
                        "cannot retire donor {donor_node} until both active members verify seq >= {donor_required_seq}: primary={:?}, secondary={:?}",
                        t.primary_verified_seq, t.secondary_verified_seq
                    ));
                }
                if let Some(CpMigrationRecord {
                    phase:
                        CpMigrationPhase::CutoverAwaitingDualCoverage {
                            cutover_seq,
                            primary_verified_seq,
                            secondary_verified_seq,
                            ..
                        },
                    ..
                }) = t.active_migration
                {
                    let required_seq = cutover_seq.max(t.committed_seq);
                    if primary_verified_seq.is_none_or(|s| s < required_seq)
                        || secondary_verified_seq.is_none_or(|s| s < required_seq)
                    {
                        return CpResponse::Rejected(format!(
                            "cannot retire donor {donor_node} while migration dual-member coverage is unsatisfied for tablet {tablet_id}"
                        ));
                    }
                }
                t.retained_donors.remove(&donor_node);
                self.catalog_version = self.catalog_version.saturating_add(1);
                CpResponse::CatalogVersion(self.catalog_version)
            }
        }
    }

    fn build_routing_snapshot(
        &self,
        overlay: &VolatileLeaderOverlay,
    ) -> Result<RoutingTableSnapshot, ControlPlaneError> {
        let mut builder = RoutingTableBuilder::new(self.catalog_version);

        for (&sid_raw, &ser_p) in &self.scope_placements {
            let sid = ScopeId(sid_raw);
            let placement: ScopePlacement = ser_p.into();
            if sid.is_reserved() {
                builder
                    .set_builtin_placement(sid, placement)
                    .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
            } else if let Some(rk_str) = self.scope_to_route_key.get(&sid_raw) {
                let rk = RouteKey::parse(rk_str)
                    .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
                builder
                    .register_scope(rk, sid, placement)
                    .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
            }
        }

        let mut by_group: BTreeMap<ScopeGroupId, Vec<TabletRouteEntry>> = BTreeMap::new();
        for t in self.tablets.values() {
            let sg = ScopeGroupId(t.scope_group);
            let tid = TabletId(t.tablet_id);
            let sr = SlotRange::new(t.slot_start, t.slot_end_inclusive)
                .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
            let epoch = Epoch(t.epoch);

            let p_node = NodeId(t.primary);
            let p_healthy = self.is_node_healthy(t.primary, overlay);
            let live_wm = overlay
                .watermarks
                .get(&(sg, tid, p_node))
                .copied()
                .unwrap_or(t.committed_seq)
                .max(t.committed_seq);
            let p_comm = TabletSeq(live_wm);
            let p_lease_ok = t.epoch == t.allocated_epoch
                && p_healthy
                && overlay
                    .primary_lease_valid
                    .get(&(tid, epoch, p_node))
                    .copied()
                    .unwrap_or(overlay.default_genesis_lease_valid && t.epoch == 1);

            let p_cov = Self::build_replica_coverage(
                sg,
                tid,
                sr,
                epoch,
                p_comm,
                t.primary_caught_up,
                t.secondary_backfill_cut_seq.max(1),
                &t.primary_pending_time_ranges,
                t.covered_time_bounds,
                t.backfill_donor_node.map(NodeId),
                self,
                overlay,
            )?;

            let primary_state = ReplicaRouteState {
                node_id: p_node,
                healthy: p_healthy,
                read_lease_valid: p_lease_ok,
                committed_seq: p_comm,
                coverage: p_cov,
                backfill_started: !t.primary_caught_up,
            };

            let secondary_state = if let Some(sec_raw) = t.secondary {
                let s_node = NodeId(sec_raw);
                let s_healthy = self.is_node_healthy(sec_raw, overlay);
                let s_wm = overlay
                    .watermarks
                    .get(&(sg, tid, s_node))
                    .copied()
                    .unwrap_or(t.committed_seq);
                let s_comm = TabletSeq(s_wm);
                let donor = t.backfill_donor_node.unwrap_or(t.primary);
                let s_cov = Self::build_replica_coverage(
                    sg,
                    tid,
                    sr,
                    epoch,
                    s_comm,
                    t.secondary_caught_up,
                    t.secondary_backfill_cut_seq.max(1),
                    &t.secondary_pending_time_ranges,
                    t.covered_time_bounds,
                    Some(NodeId(donor)),
                    self,
                    overlay,
                )?;
                Some(ReplicaRouteState {
                    node_id: s_node,
                    healthy: s_healthy,
                    read_lease_valid: false,
                    committed_seq: s_comm,
                    coverage: s_cov,
                    backfill_started: t.backfill_started && !t.secondary_caught_up,
                })
            } else {
                None
            };

            let mut retained_donors = Vec::new();
            for d in t.retained_donors.values() {
                let d_node = NodeId(d.node_id);
                let d_healthy = self.is_node_healthy(d.node_id, overlay);
                let mut d_cov = CoverageManifest::new_full(sg, tid, sr, epoch);
                let d_seq = TabletSeq(d.max_donatable_seq);
                if d_seq > TabletSeq::ZERO && d.holds_history() {
                    let tr = d
                        .covered_time_bounds
                        .and_then(|(lo, hi)| TimeRange::inclusive(lo, hi).ok());
                    if let Ok(seq_r) = SeqRange::new(TabletSeq::FIRST, d_seq) {
                        let _ = d_cov.record_committed_write(seq_r, tr);
                    }
                }
                retained_donors.push(ReplicaRouteState {
                    node_id: d_node,
                    healthy: d_healthy,
                    read_lease_valid: false,
                    committed_seq: d_seq,
                    coverage: d_cov,
                    backfill_started: false,
                });
            }

            by_group.entry(sg).or_default().push(TabletRouteEntry {
                scope_group: sg,
                tablet_id: tid,
                slot_range: sr,
                epoch,
                primary: primary_state,
                secondary: secondary_state,
                retained_donors,
            });
        }

        for (sg, entries) in by_group {
            let topo = ScopeGroupTopology::new(sg, entries)
                .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
            builder.add_scope_group(topo);
        }

        builder
            .build()
            .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))
    }

    #[allow(clippy::too_many_arguments)]
    fn build_replica_coverage(
        sg: ScopeGroupId,
        tid: TabletId,
        sr: SlotRange,
        epoch: Epoch,
        committed_seq: TabletSeq,
        caught_up: bool,
        backfill_cut_raw: u64,
        pending_time_ranges: &[(i64, i64)],
        covered_bounds: Option<(i64, i64)>,
        donor_opt: Option<NodeId>,
        catalog: &Self,
        overlay: &VolatileLeaderOverlay,
    ) -> Result<CoverageManifest, ControlPlaneError> {
        if caught_up {
            let mut cov = CoverageManifest::new_full(sg, tid, sr, epoch);
            if committed_seq > TabletSeq::ZERO {
                let tr = covered_bounds.and_then(|(lo, hi)| TimeRange::inclusive(lo, hi).ok());
                if let Ok(seq_r) = SeqRange::new(TabletSeq::FIRST, committed_seq) {
                    let _ = cov.record_committed_write(seq_r, tr);
                }
            }
            return Ok(cov);
        }

        let donor = donor_opt.unwrap_or(NodeId(1));
        let hist_tr = pending_time_ranges
            .first()
            .and_then(|&(lo, hi)| TimeRange::inclusive(lo, hi).ok())
            .or(Some(CoverageManifest::ALL_TIME));
        let cut = TabletSeq(backfill_cut_raw.max(1));
        let mut cov =
            CoverageManifest::new_enrolling_with_backfill(sg, tid, sr, epoch, cut, hist_tr, donor)
                .map_err(|e| ControlPlaneError::Internal(e.to_string()))?;
        if committed_seq > cut {
            if let Ok(fg_range) = SeqRange::new(TabletSeq(cut.0 + 1), committed_seq) {
                let _ = cov.record_committed_write(fg_range, None);
            }
        }
        if !catalog.is_node_healthy(donor.0, overlay) {
            cov.set_backfill_source_state(BackfillSourceState::PeerTemporarilyOffline {
                source_node: donor,
            });
        }
        Ok(cov)
    }

    fn is_node_healthy(&self, node_raw: u64, overlay: &VolatileLeaderOverlay) -> bool {
        let raft_up = self.storage_nodes.get(&node_raw).copied().unwrap_or(true);
        let mem_up = overlay
            .heartbeat_healthy_override
            .get(&NodeId(node_raw))
            .copied()
            .unwrap_or(true);
        raft_up && mem_up
    }
}

#[derive(Default)]
struct VolatileLeaderOverlay {
    default_genesis_lease_valid: bool,
    heartbeat_healthy_override: BTreeMap<NodeId, bool>,
    watermarks: BTreeMap<(ScopeGroupId, TabletId, NodeId), u64>,
    primary_lease_valid: BTreeMap<(TabletId, Epoch, NodeId), bool>,
}

// ===========================================================================
// OpenRaft Storage (`RaftLogStorage` + `RaftStateMachine` over one durable image)
// ===========================================================================

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedSnapshotImage {
    meta: CpSnapshotMeta,
    catalog: CpReplicatedCatalog,
}

/// The whole voter state: log, vote, state machine and current snapshot. Every change is
/// persisted as one image before it becomes visible, so the log store and the state machine
/// always agree after a crash.
#[derive(Clone, Default, Serialize, Deserialize)]
struct CpStoreInner {
    vote: Option<CpVote>,
    committed: Option<CpLogId>,
    last_purged_log_id: Option<CpLogId>,
    log: BTreeMap<u64, CpEntry>,
    last_applied_log: Option<CpLogId>,
    /// A term-opening blank already durable with its commit. Live readers and snapshot
    /// builders still see the previous prefix until OpenRaft delivers the apply stream.
    #[serde(skip)]
    durable_term_blank: Option<CpLogId>,
    last_membership: CpStoredMembership,
    catalog: CpReplicatedCatalog,
    current_snapshot: Option<(CpSnapshotMeta, Vec<u8>)>,
    snapshots_built: u64,
    snapshots_installed: u64,
}

impl CpStoreInner {
    fn durable_applied(&self) -> Option<CpLogId> {
        self.durable_term_blank.or(self.last_applied_log)
    }
}

/// Thread-safe embedded `openraft` log + state-machine store for one Control-Plane voter.
#[derive(Clone)]
pub struct CpRaftStore {
    inner: Arc<RwLock<CpStoreInner>>,
    committed_mutations_atomic: Arc<AtomicU64>,
    disk: Option<Arc<socket::RaftDisk>>,
    /// Cluster versions this build runs (TLA+ `Supports`).
    versions: VersionRange,
    /// Why this store stopped: it reached a cluster version beyond its build.
    incompatible: Arc<Mutex<Option<String>>>,
}

impl std::fmt::Debug for CpRaftStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CpRaftStore")
            .field(
                "committed_mutations",
                &self.committed_mutations_atomic.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl CpRaftStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies `f` to a copy of the state and publishes it only after the disk image is durable.
    fn update<T>(
        &self,
        operation: &'static str,
        f: impl FnOnce(&mut CpStoreInner) -> io::Result<T>,
    ) -> io::Result<T> {
        // A disk sync and a second writer waiting for the same image can occupy both
        // Raft workers. Hand off scheduling before taking the lock, keeping the entire
        // transaction on the caller's stack through publication or error.
        if self.disk.is_some()
            && tokio::runtime::Handle::try_current().is_ok_and(|handle| {
                handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            })
        {
            tokio::task::block_in_place(|| self.update_inner(operation, f))
        } else {
            self.update_inner(operation, f)
        }
    }

    fn update_inner<T>(
        &self,
        operation: &'static str,
        f: impl FnOnce(&mut CpStoreInner) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut timing = self.disk.as_ref().and_then(|d| d.trace_image(operation));
        let (guard, out) = if let Some(disk) = &self.disk {
            // Serialize writers from snapshot through publication. Routing and lease
            // readers can still inspect the last durable image during the disk sync.
            let guard = self.inner.upgradable_read();
            if let Some(timing) = &mut timing {
                timing.writer_acquired();
            }
            let mut next = guard.clone();
            let out = f(&mut next)?;
            // Carry the durable cursor through intervening writes (e.g. a newer vote).
            // A normal apply batch or snapshot installation supplies its own cursor.
            let applied = next.last_applied_log;
            if applied != guard.last_applied_log {
                next.durable_term_blank = None;
            }
            next.last_applied_log = next.durable_applied();
            disk.persist(&next, timing.as_mut())?;
            next.last_applied_log = applied;
            let mut guard = parking_lot::RwLockUpgradableReadGuard::upgrade(guard);
            *guard = next;
            (guard, out)
        } else {
            let mut guard = self.inner.write();
            let out = f(&mut guard)?;
            (guard, out)
        };
        self.committed_mutations_atomic
            .store(guard.catalog.committed_client_mutations, Ordering::SeqCst);
        Ok(out)
    }

    #[inline]
    pub fn committed_mutation_count(&self) -> u64 {
        self.committed_mutations_atomic.load(Ordering::SeqCst)
    }

    pub fn catalog_snapshot(&self) -> CpReplicatedCatalog {
        self.inner.read().catalog.clone()
    }

    pub fn snapshots_built(&self) -> u64 {
        self.inner.read().snapshots_built
    }

    pub fn snapshots_installed(&self) -> u64 {
        self.inner.read().snapshots_installed
    }

    pub fn current_snapshot_meta(&self) -> Option<CpSnapshotMeta> {
        self.inner
            .read()
            .current_snapshot
            .as_ref()
            .map(|(m, _)| m.clone())
    }
}

impl RaftLogReader<CpTypeConfig> for CpRaftStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<CpEntry>> {
        let guard = self.inner.read();
        Ok(guard
            .log
            .range(range)
            .map(|(_, entry)| entry.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<CpVote>> {
        Ok(self.inner.read().vote)
    }
}

impl RaftLogStorage<CpTypeConfig> for CpRaftStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<CpTypeConfig>> {
        let guard = self.inner.read();
        let last_purged = guard.last_purged_log_id;
        let last_log = guard
            .log
            .values()
            .next_back()
            .map(|e| e.log_id)
            .or(last_purged);
        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id: last_log,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &CpVote) -> io::Result<()> {
        if self.inner.read().vote == Some(*vote) {
            return Ok(());
        }
        self.update("save_vote", |state| {
            state.vote = Some(*vote);
            Ok(())
        })
    }

    async fn save_committed(&mut self, committed: Option<CpLogId>) -> io::Result<()> {
        if self.inner.read().committed == committed {
            return Ok(());
        }
        self.update("save_committed", |state| {
            // OpenRaft saves the commit before queuing apply. The election blank's only
            // effect is its log ID, so one durable image suffices when its entire prefix
            // is already applied. Never infer this from the vote or term alone.
            if let (Some(prev), Some(id)) = (state.last_applied_log, committed) {
                if self.disk.is_some()
                    && state.committed == Some(prev)
                    && prev.index.checked_add(1) == Some(id.index)
                    && prev.leader_id.term < id.leader_id.term
                    && state
                        .vote
                        .is_some_and(|v| v.committed && v.leader_id == id.leader_id)
                    && state
                        .log
                        .get(&id.index)
                        .is_some_and(|e| e.log_id == id && matches!(e.payload, EntryPayload::Blank))
                {
                    state.durable_term_blank = Some(id);
                }
            }
            state.committed = committed;
            Ok(())
        })
    }

    async fn read_committed(&mut self) -> io::Result<Option<CpLogId>> {
        Ok(self.inner.read().committed)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<CpTypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = CpEntry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut entries = entries.into_iter().peekable();
        if entries.peek().is_some() {
            self.update("append", |guard| {
                for entry in entries {
                    guard.log.insert(entry.log_id.index, entry);
                }
                Ok(())
            })?;
        }
        // `update` returns after the image is durable.
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<CpLogId>) -> io::Result<()> {
        self.update("truncate_after", |guard| {
            match last_log_id {
                Some(id) => drop(guard.log.split_off(&(id.index + 1))),
                None => guard.log.clear(),
            }
            Ok(())
        })
    }

    async fn purge(&mut self, log_id: CpLogId) -> io::Result<()> {
        self.update("purge", |guard| {
            guard.last_purged_log_id = Some(log_id);
            guard.log.retain(|&index, _| index > log_id.index);
            Ok(())
        })
    }
}

impl RaftSnapshotBuilder<CpTypeConfig> for CpRaftStore {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> io::Result<CpSnapshot> {
        let (meta, bytes) = self.update("build_snapshot", |guard| {
            let meta = CpSnapshotMeta {
                last_log_id: guard.last_applied_log,
                last_membership: guard.last_membership.clone(),
            };
            let bytes = serde_json::to_vec(&PersistedSnapshotImage {
                meta: meta.clone(),
                catalog: guard.catalog.clone(),
            })?;
            guard.current_snapshot = Some((meta.clone(), bytes.clone()));
            guard.snapshots_built = guard.snapshots_built.saturating_add(1);
            Ok((meta, bytes))
        })?;
        Ok(CpSnapshot {
            meta,
            snapshot: bytes,
        })
    }
}

impl RaftStateMachine<CpTypeConfig> for CpRaftStore {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<CpLogId>, CpStoredMembership)> {
        let guard = self.inner.read();
        Ok((guard.last_applied_log, guard.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: futures_util::Stream<Item = io::Result<EntryResponder<CpTypeConfig>>>
            + Unpin
            + OptionalSend,
    {
        let mut batch = Vec::new();
        while let Some(item) = entries.next().await {
            batch.push(item?);
        }
        if batch.is_empty() {
            return Ok(());
        }
        // Only the exact, responder-free election blank can skip another disk sync.
        // Serialize with writers so a concurrent disk failure still stops publication.
        if let [(entry, None)] = batch.as_slice() {
            if matches!(entry.payload, EntryPayload::Blank) {
                let mut state = self.inner.write();
                if state.durable_term_blank == Some(entry.log_id)
                    && self.disk.as_ref().is_some_and(|disk| !disk.is_failed())
                {
                    state.last_applied_log = state.durable_term_blank.take();
                    return Ok(());
                }
            }
        }
        // One durable image per batch; responses leave only after it is on disk.
        let responses = self.update("apply", |guard| {
            let mut responses = Vec::with_capacity(batch.len());
            for (entry, _) in &batch {
                // Raft voters and learners at this position in the log.
                let members: BTreeSet<u64> = guard
                    .last_membership
                    .membership()
                    .nodes()
                    .map(|(&id, _)| id)
                    .collect();
                let voters: BTreeSet<u64> =
                    guard.last_membership.membership().voter_ids().collect();
                if let EntryPayload::Normal(req) = &entry.payload {
                    // TLA+ `Apply`: a build stops at a raise beyond it, before applying it.
                    self.check_runs(
                        guard.catalog.cluster_version_after(req, &members),
                        &format!("Raft entry {}", entry.log_id.index),
                    )?;
                }
                guard.last_applied_log = Some(entry.log_id);
                let response = match &entry.payload {
                    EntryPayload::Blank => {
                        CpResponse::CatalogVersion(guard.catalog.catalog_version)
                    }
                    EntryPayload::Normal(req) => {
                        guard.catalog.apply_entry(req.clone(), &members, &voters)
                    }
                    EntryPayload::Membership(mem) => {
                        guard.last_membership =
                            StoredMembership::new(Some(entry.log_id), mem.clone());
                        CpResponse::CatalogVersion(guard.catalog.catalog_version)
                    }
                };
                responses.push(response);
            }
            Ok(responses)
        })?;
        for ((_, responder), response) in batch.into_iter().zip(responses) {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &CpSnapshotMeta,
        snapshot: Vec<u8>,
    ) -> io::Result<()> {
        // TLA+ `InstallSnapshot`: never install state this build cannot read.
        self.check_runs(
            upgrade::probe_cluster_version(&snapshot)?,
            "the leader's snapshot",
        )?;
        let decoded: PersistedSnapshotImage = serde_json::from_slice(&snapshot)?;
        if &decoded.meta != meta {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot metadata mismatch",
            ));
        }
        self.update("install_snapshot", |guard| {
            guard.last_applied_log = meta.last_log_id;
            guard.last_membership = meta.last_membership.clone();
            guard.catalog = decoded.catalog;
            guard.current_snapshot = Some((meta.clone(), snapshot));
            guard.snapshots_installed = guard.snapshots_installed.saturating_add(1);
            Ok(())
        })
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<CpSnapshot>> {
        let guard = self.inner.read();
        Ok(guard
            .current_snapshot
            .as_ref()
            .map(|(meta, bytes)| CpSnapshot {
                meta: meta.clone(),
                snapshot: bytes.clone(),
            }))
    }
}

// ===========================================================================
// Controllable In-Memory Multi-Voter Raft Network (`RaftNetworkFactory`)
// ===========================================================================

/// Shared controllable in-memory Raft transport supporting per-link & per-node network partitions.
#[derive(Clone, Default)]
pub struct InMemoryRaftNetworkHub {
    peers: Arc<RwLock<BTreeMap<u64, CpRaft>>>,
    blocked_links: Arc<RwLock<BTreeSet<(u64, u64)>>>,
    isolated_nodes: Arc<RwLock<BTreeSet<u64>>>,
    contacts: Arc<RwLock<BTreeMap<u64, Arc<election::ContactLog>>>>,
}

impl InMemoryRaftNetworkHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_peer(&self, node_id: u64, raft: CpRaft) {
        self.peers.write().insert(node_id, raft);
    }

    fn register_contacts(&self, node_id: u64, log: Arc<election::ContactLog>) {
        self.contacts.write().insert(node_id, log);
    }

    fn touch_contact(&self, node_id: u64, term: u64) {
        if let Some(log) = self.contacts.read().get(&node_id) {
            log.touch(term);
        }
    }

    /// Passes the report of `voter`, which granted `candidate` its vote for `term`.
    fn report_vote(&self, candidate: u64, voter: u64, term: u64) {
        let contacts = self.contacts.read();
        if let (Some(voter_log), Some(candidate_log)) =
            (contacts.get(&voter), contacts.get(&candidate))
        {
            candidate_log.record_report(term, voter, voter_log.report(term));
        }
    }

    pub fn block_directed(&self, from: u64, to: u64) {
        self.blocked_links.write().insert((from, to));
    }

    pub fn block_symmetric(&self, a: u64, b: u64) {
        let mut g = self.blocked_links.write();
        g.insert((a, b));
        g.insert((b, a));
    }

    pub fn unblock_symmetric(&self, a: u64, b: u64) {
        let mut g = self.blocked_links.write();
        g.remove(&(a, b));
        g.remove(&(b, a));
    }

    pub fn isolate_node(&self, node_id: u64) {
        self.isolated_nodes.write().insert(node_id);
    }

    pub fn rejoin_node(&self, node_id: u64) {
        self.isolated_nodes.write().remove(&node_id);
    }

    pub fn heal_all(&self) {
        self.blocked_links.write().clear();
        self.isolated_nodes.write().clear();
    }

    pub fn is_link_blocked(&self, from: u64, to: u64) -> bool {
        if from == to {
            return false;
        }
        if self.isolated_nodes.read().contains(&from) || self.isolated_nodes.read().contains(&to) {
            return true;
        }
        self.blocked_links.read().contains(&(from, to))
    }

    fn lookup_reachable_peer(
        &self,
        from: u64,
        to: u64,
    ) -> Result<CpRaft, Unreachable<CpTypeConfig>> {
        if self.is_link_blocked(from, to) {
            let io_err = io::Error::new(
                io::ErrorKind::TimedOut,
                format!("simulated raft link partition {from} -> {to}"),
            );
            return Err(Unreachable::new(&io_err));
        }
        self.peers.read().get(&to).cloned().ok_or_else(|| {
            let io_err = io::Error::new(
                io::ErrorKind::NotConnected,
                format!("unknown raft voter {to}"),
            );
            Unreachable::new(&io_err)
        })
    }

    /// Drops the reply of a delivered request when the reverse link is partitioned.
    fn reply_path(&self, from: u64, to: u64) -> Result<(), Unreachable<CpTypeConfig>> {
        if self.is_link_blocked(to, from) {
            let io_err = io::Error::new(
                io::ErrorKind::TimedOut,
                format!("simulated reverse raft link partition {to} -> {from}"),
            );
            return Err(Unreachable::new(&io_err));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct InMemoryRaftNodeNetwork {
    from: u64,
    hub: InMemoryRaftNetworkHub,
}

pub struct InMemoryRaftConnection {
    from: u64,
    target: u64,
    hub: InMemoryRaftNetworkHub,
}

impl RaftNetworkFactory<CpTypeConfig> for InMemoryRaftNodeNetwork {
    type Network = InMemoryRaftConnection;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Self::Network {
        InMemoryRaftConnection {
            from: self.from,
            target,
            hub: self.hub.clone(),
        }
    }
}

impl RaftNetworkV2<CpTypeConfig> for InMemoryRaftConnection {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<CpTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<CpTypeConfig>, RPCError<CpTypeConfig>> {
        let peer = self.hub.lookup_reachable_peer(self.from, self.target)?;
        let resp = peer
            .append_entries(rpc)
            .await
            .map_err(|e| Unreachable::new(&e))?;
        self.hub.reply_path(self.from, self.target)?;
        Ok(resp)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<CpTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<CpTypeConfig>, RPCError<CpTypeConfig>> {
        let peer = self.hub.lookup_reachable_peer(self.from, self.target)?;
        let vote = rpc.vote;
        let resp = peer.vote(rpc).await.map_err(|e| Unreachable::new(&e))?;
        self.hub.reply_path(self.from, self.target)?;
        if resp.vote_granted && resp.vote == vote {
            self.hub
                .report_vote(self.from, self.target, vote.leader_id.term);
        }
        Ok(resp)
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<CpTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<CpTypeConfig>, RPCError<CpTypeConfig>> {
        let peer = self.hub.lookup_reachable_peer(self.from, self.target)?;
        let resp = peer.pre_vote(rpc).await.map_err(|e| Unreachable::new(&e))?;
        self.hub.reply_path(self.from, self.target)?;
        Ok(resp)
    }

    async fn full_snapshot(
        &mut self,
        vote: CpVote,
        snapshot: CpSnapshot,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<CpTypeConfig>, StreamingError<CpTypeConfig>> {
        let peer = self.hub.lookup_reachable_peer(self.from, self.target)?;
        let resp = peer
            .install_full_snapshot(vote, snapshot)
            .await
            .map_err(|e| Unreachable::new(&e))?;
        self.hub.reply_path(self.from, self.target)?;
        Ok(resp)
    }

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(Duration::from_millis(25))))
    }
}

// ===========================================================================
// Dedicated Runtime Executor (Safe from BOTH Sync Threads and Async Tasks!)
// ===========================================================================

struct DedicatedRaftExecutor {
    rt: Option<tokio::runtime::Runtime>,
}

impl DedicatedRaftExecutor {
    fn new() -> Result<Self, ControlPlaneError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("hourwing-openraft-cp")
            .enable_all()
            .build()
            .map_err(|e| ControlPlaneError::Internal(format!("build tokio runtime: {e}")))?;
        Ok(Self { rt: Some(rt) })
    }

    fn run_sync<F, T>(&self, fut: F) -> Result<T, ControlPlaneError>
    where
        F: std::future::Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let Some(rt) = &self.rt else {
            return Err(ControlPlaneError::Internal(
                "openraft executor already shut down".into(),
            ));
        };
        let (tx, rx) = mpsc::sync_channel(1);
        rt.handle().spawn(async move {
            let out = fut.await;
            let _ = tx.send(out);
        });
        rx.recv()
            .map_err(|e| ControlPlaneError::Internal(format!("openraft task cancelled: {e}")))
    }
}

impl Drop for DedicatedRaftExecutor {
    fn drop(&mut self) {
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}

// ===========================================================================
// Per-Voter Leader Volatile Memory State (D1 & D3 Check-Quorum + Silence Gate)
// ===========================================================================

#[derive(Clone, Copy, Debug)]
struct PrimaryLeaseEntry {
    holder: NodeId,
    epoch: Epoch,
    last_grant_mono: MonoInstant,
    revoked_at_mono: Option<MonoInstant>,
}

type LeaseKey = (TabletId, NodeId, Epoch);

/// The identity is local to one submission, including all tablets in a batch.
/// A late completion or barrier must never unlock another attempt at the same epoch.
#[derive(Clone)]
struct PendingTransfer {
    term: u64,
    group: ScopeGroupId,
    attempt: Arc<()>,
    uncertain: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LeaderRoutingKey {
    term: u64,
    last_applied_index: u64,
    catalog_version: u64,
    volatile_gen: u64,
}

#[derive(Clone)]
struct LeaderVolatileMemory {
    generation: u64,
    observed_leader_term: u64,
    /// When this voter first saw itself lead `observed_leader_term`.
    elected_at: MonoInstant,
    silence_bypassed: bool,
    epoch_gate: Option<ControlPlaneEpochGate>,
    quorum_ack_sent_mono: BTreeMap<u64, MonoInstant>,
    heartbeat_seen_mono: BTreeMap<NodeId, MonoInstant>,
    /// Explicit storage presence accepting placement in this leader's term. Never seeded
    /// from the failure detector or updated by a lease renewal.
    placement_seen_mono: BTreeMap<NodeId, MonoInstant>,
    watermarks: BTreeMap<(ScopeGroupId, TabletId, NodeId), u64>,
    primary_leases: BTreeMap<TabletId, PrimaryLeaseEntry>,
    /// A delayed or inherited revocation still forbids renewal but cannot
    /// prove that an intervening lease has already stopped serving.
    wait_for_expiry: BTreeSet<LeaseKey>,
    // At most one challenge per tablet. None can survive a change of leader.
    revoke_challenges: BTreeMap<TabletId, (NodeId, Epoch, [u64; 2])>,
    /// Temporary failure-detector suspicion, recomputed on every pass.
    draining: BTreeSet<LeaseKey>,
    /// A transfer that may still apply outlives the failure-detector suspicion.
    transfers: BTreeMap<LeaseKey, PendingTransfer>,
    /// Nodes that announced a planned shutdown.
    departing: BTreeSet<NodeId>,
    departure_seen: BTreeMap<NodeId, MonoInstant>,
    /// When this leader first saw each tablet with a secondary that lacks history.
    interim_since: BTreeMap<TabletId, (u64, MonoInstant)>,
    /// The epoch each node last reported installed for each tablet.
    installed: BTreeMap<(TabletId, NodeId), Epoch>,
}

impl LeaderVolatileMemory {
    fn new() -> Self {
        Self {
            generation: 0,
            observed_leader_term: 0,
            elected_at: MonoInstant::ZERO,
            silence_bypassed: false,
            epoch_gate: None,
            quorum_ack_sent_mono: BTreeMap::new(),
            heartbeat_seen_mono: BTreeMap::new(),
            placement_seen_mono: BTreeMap::new(),
            watermarks: BTreeMap::new(),
            primary_leases: BTreeMap::new(),
            wait_for_expiry: BTreeSet::new(),
            revoke_challenges: BTreeMap::new(),
            draining: BTreeSet::new(),
            transfers: BTreeMap::new(),
            departing: BTreeSet::new(),
            departure_seen: BTreeMap::new(),
            interim_since: BTreeMap::new(),
            installed: BTreeMap::new(),
        }
    }

    fn reset_on_step_down(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.observed_leader_term = 0;
        self.silence_bypassed = false;
        self.epoch_gate = None;
        self.quorum_ack_sent_mono.clear();
        self.heartbeat_seen_mono.clear();
        self.placement_seen_mono.clear();
        self.watermarks.clear();
        self.primary_leases
            .retain(|_, lease| lease.revoked_at_mono.is_some());
        self.wait_for_expiry.extend(
            self.primary_leases
                .iter()
                .map(|(&id, lease)| (id, lease.holder, lease.epoch)),
        );
        self.revoke_challenges.clear();
        self.draining.clear();
        self.departing.clear();
        self.departure_seen.clear();
        self.interim_since.clear();
        self.installed.clear();
    }

    fn begin_leader_term(&mut self, term: u64, now: MonoInstant, presence: &election::Presence) {
        self.generation = self.generation.wrapping_add(1);
        self.observed_leader_term = term;
        self.elected_at = now;
        // Term 1 is pristine cluster genesis (no prior leaseholders existed in earlier terms).
        self.silence_bypassed = term <= 1;
        self.quorum_ack_sent_mono.clear();
        // Follower observations continue the failure detector only.
        self.heartbeat_seen_mono = presence.snapshot();
        self.placement_seen_mono.clear();
        self.departing.clear();
        self.departure_seen.clear();
        self.draining.clear();
        self.watermarks.clear();
        self.installed.clear();
        self.primary_leases
            .retain(|_, lease| lease.revoked_at_mono.is_some());
        self.revoke_challenges.clear();
        self.wait_for_expiry = self
            .primary_leases
            .iter()
            .map(|(&id, lease)| (id, lease.holder, lease.epoch))
            .collect();
    }

    fn observe_heartbeat(
        &mut self,
        node: NodeId,
        received: MonoInstant,
        reports: &[ReplicaWatermark],
    ) {
        let seen = self.heartbeat_seen_mono.entry(node).or_insert(received);
        let current = received >= *seen;
        *seen = (*seen).max(received);
        for wm in reports {
            let seq = self
                .watermarks
                .entry((wm.group, wm.tablet, node))
                .or_insert(0);
            *seq = (*seq).max(wm.committed);
            // A delayed completion can raise a committed floor, but cannot
            // replace the installation reported by a newer heartbeat.
            if current {
                self.installed.insert((wm.tablet, node), wm.epoch);
            }
        }
    }

    /// Only this leader's applied log prefix can retire earlier terms. A
    /// role change, vote or quorum read alone says nothing about their tail.
    fn applied_as_leader(&mut self, voter: NodeId, log: Option<CpLogId>) -> bool {
        let term = self.observed_leader_term;
        if !applied_by(log, term, voter) {
            return false;
        }
        self.transfers.retain(|_, transfer| transfer.term >= term);
        true
    }

    /// Called under the same lock as the outgoing lease check, before submitting to Raft.
    fn reserve_transfers(
        &mut self,
        term: u64,
        outgoing: impl IntoIterator<Item = (ScopeGroupId, LeaseKey)>,
    ) -> Result<Arc<()>, ControlPlaneError> {
        if self.observed_leader_term != term {
            return Err(ControlPlaneError::NotLeader { leader_hint: None });
        }
        let outgoing: Vec<_> = outgoing.into_iter().collect();
        if outgoing
            .iter()
            .any(|(_, key)| self.transfers.contains_key(key))
        {
            return Err(ControlPlaneError::QuorumUnavailable(
                "previous primary transfer is unresolved".into(),
            ));
        }
        let attempt = Arc::new(());
        if !outgoing.is_empty() {
            self.generation = self.generation.wrapping_add(1);
        }
        for (group, key) in outgoing {
            self.transfers.insert(
                key,
                PendingTransfer {
                    term,
                    group,
                    attempt: attempt.clone(),
                    uncertain: false,
                },
            );
        }
        Ok(attempt)
    }

    fn record_transfer_result(
        &mut self,
        attempt: &Arc<()>,
        result: &Result<CpResponse, ControlPlaneError>,
    ) {
        // apply() publishes the durable catalog before sending any reply,
        // including rejection. ForwardToLeader is a pre-append refusal.
        let definitive = matches!(result, Ok(_) | Err(ControlPlaneError::NotLeader { .. }));
        self.finish_transfers(attempt, definitive);
    }

    fn finish_transfers(&mut self, attempt: &Arc<()>, definitive: bool) {
        let before = self.transfers.len();
        self.transfers.retain(|_, transfer| {
            if !Arc::ptr_eq(&transfer.attempt, attempt) {
                return true;
            }
            transfer.uncertain = !definitive;
            !definitive
        });
        if self.transfers.len() != before {
            self.generation = self.generation.wrapping_add(1);
        }
    }

    /// Snapshot only submissions whose send future has already finished or
    /// been dropped. A concurrent submission can still be behind our barrier.
    fn uncertain_transfers(&mut self, catalog: &CpReplicatedCatalog) -> Vec<Arc<()>> {
        self.transfers.retain(|&(tid, owner, epoch), transfer| {
            catalog
                .tablets
                .get(&(transfer.group.0, tid.0))
                .is_some_and(|t| t.primary == owner.0 && t.epoch == epoch.0)
        });
        let mut attempts = Vec::new();
        for transfer in self.transfers.values().filter(|t| t.uncertain) {
            if !attempts.iter().any(|a| Arc::ptr_eq(a, &transfer.attempt)) {
                attempts.push(transfer.attempt.clone());
            }
        }
        attempts
    }

    fn finish_transfer_barrier(
        &mut self,
        term: u64,
        voter: NodeId,
        log: CpLogId,
        attempts: &[Arc<()>],
    ) {
        if self.observed_leader_term == term && applied_by(Some(log), term, voter) {
            for attempt in attempts {
                self.finish_transfers(attempt, true);
            }
        }
    }

    fn revoke_primary(&mut self, key: LeaseKey, at: MonoInstant, wait: bool) {
        let (tablet, holder, epoch) = key;
        let Some(lease) = self.primary_leases.get_mut(&tablet) else {
            self.primary_leases.insert(
                tablet,
                PrimaryLeaseEntry {
                    holder,
                    epoch,
                    last_grant_mono: MonoInstant::ZERO,
                    revoked_at_mono: Some(at),
                },
            );
            self.generation = self.generation.wrapping_add(1);
            return;
        };
        if lease.epoch > epoch || (lease.epoch == epoch && lease.holder != holder) {
            return;
        }
        if lease.epoch < epoch {
            self.wait_for_expiry
                .remove(&(tablet, lease.holder, lease.epoch));
            lease.holder = holder;
            lease.epoch = epoch;
            lease.revoked_at_mono = None;
        }
        if lease.revoked_at_mono.is_none() && wait {
            self.wait_for_expiry.insert(key);
        }
        lease.revoked_at_mono.get_or_insert(at);
        self.generation = self.generation.wrapping_add(1);
    }

    /// A heartbeat or revoke can overtake the response from Raft. Never
    /// replace its newer timestamp, revocation, term or catalog assignment.
    fn seed_primary(
        &mut self,
        term: u64,
        current: Option<&CpTabletRecord>,
        owner: NodeId,
        epoch: Epoch,
        at: MonoInstant,
    ) {
        let Some(t) = current else { return };
        if self.observed_leader_term == term
            && t.primary == owner.0
            && t.epoch == epoch.0
            && t.epoch == t.allocated_epoch
            && self.renew_primary_lease(TabletId(t.tablet_id), owner, epoch, at)
        {
            self.generation = self.generation.wrapping_add(1);
        }
    }

    fn renew_primary_lease(
        &mut self,
        tablet: TabletId,
        holder: NodeId,
        epoch: Epoch,
        mut received: MonoInstant,
    ) -> bool {
        let key = (tablet, holder, epoch);
        if self.draining.contains(&key) || self.transfers.contains_key(&key) {
            return false;
        }
        if let Some(lease) = self.primary_leases.get_mut(&tablet) {
            if lease.epoch > epoch
                || (lease.epoch == epoch
                    && (lease.holder != holder || lease.revoked_at_mono.is_some()))
            {
                return false;
            }
            if lease.epoch == epoch {
                // A request can still be running on the server after its caller timed out.
                // A late completion must never shorten the leader's fence for a newer grant.
                lease.last_grant_mono = lease.last_grant_mono.max(received);
                return true;
            }
            // A secondary-only change keeps the same primary. A delayed
            // response must not shorten the bound on its last real grant.
            if lease.holder == holder {
                received = received.max(lease.last_grant_mono);
            }
            self.wait_for_expiry
                .remove(&(tablet, lease.holder, lease.epoch));
        }
        self.primary_leases.insert(
            tablet,
            PrimaryLeaseEntry {
                holder,
                epoch,
                last_grant_mono: received,
                revoked_at_mono: None,
            },
        );
        true
    }

    fn silence_remaining_ns(&self, now_mono: MonoInstant) -> u64 {
        if self.silence_bypassed {
            return 0;
        }
        self.epoch_gate
            .as_ref()
            .map_or(0, |g| g.silence_ready_at().0.saturating_sub(now_mono.0))
    }
}

fn applied_by(log: Option<CpLogId>, term: u64, voter: NodeId) -> bool {
    log.is_some_and(|id| id.leader_id.term == term && id.leader_id.node_id == voter.0)
}

/// Configuration for [`OpenRaftCluster`].
#[derive(Clone, Debug)]
pub struct OpenRaftClusterConfig {
    pub lease_timing: LeaseTimingConfig,
    pub raft_heartbeat_interval_ms: u64,
    pub raft_election_timeout_min_ms: u64,
    pub raft_election_timeout_max_ms: u64,
    pub max_in_snapshot_log_to_keep: u64,
    pub replication_lag_threshold: u64,
    /// Cluster versions the simulated voters' build runs.
    pub cluster_versions: VersionRange,
}

impl Default for OpenRaftClusterConfig {
    fn default() -> Self {
        Self {
            lease_timing: LeaseTimingConfig::default(),
            raft_heartbeat_interval_ms: 40,
            raft_election_timeout_min_ms: 140,
            raft_election_timeout_max_ms: 260,
            max_in_snapshot_log_to_keep: 0,
            replication_lag_threshold: 8,
            cluster_versions: cluster_versions(),
        }
    }
}

#[derive(Default)]
struct ProposalAdmissionState {
    closed_owner: Option<String>,
    closed_deadline: Option<Instant>,
    inflight: usize,
}

/// Lightweight leader-local proposal admission gate enforcing the §3.1 lock order:
/// `backup admission permit -> member_ops_gate -> version_gate -> short state read`.
///
/// Supports bounded `close_and_drain(owner, deadline)` / `reopen(owner)` for online backup V2
/// catalog barrier pauses, with automatic deadline expiration so a crashed coordinator cannot
/// wedge control-plane mutations indefinitely.
#[derive(Default)]
pub(crate) struct ProposalAdmissionGate {
    state: Mutex<ProposalAdmissionState>,
    drained: parking_lot::Condvar,
}

/// RAII permit representing one active control-plane proposal or member-operation critical
/// section. Nested calls reuse a borrowed `&ProposalAdmissionPermit` instead of re-entering.
pub(crate) struct ProposalAdmissionPermit {
    gate: Arc<ProposalAdmissionGate>,
}

impl Drop for ProposalAdmissionPermit {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock();
        state.inflight = state.inflight.saturating_sub(1);
        if state.inflight == 0 {
            self.gate.drained.notify_all();
        }
    }
}

impl ProposalAdmissionGate {
    fn expire_if_needed(state: &mut ProposalAdmissionState, now: Instant) {
        if state.closed_deadline.is_some_and(|d| now >= d) {
            state.closed_owner = None;
            state.closed_deadline = None;
        }
    }

    pub(crate) fn try_acquire(
        self: &Arc<Self>,
    ) -> Result<ProposalAdmissionPermit, ControlPlaneError> {
        let mut state = self.state.lock();
        Self::expire_if_needed(&mut state, Instant::now());
        if let Some(owner) = &state.closed_owner {
            return Err(ControlPlaneError::QuorumUnavailable(format!(
                "control-plane proposals temporarily paused by backup barrier ({owner}); retry"
            )));
        }
        state.inflight += 1;
        Ok(ProposalAdmissionPermit {
            gate: Arc::clone(self),
        })
    }

    /// Closes new proposal admission under `owner` until `deadline` and waits for all in-flight
    /// proposals to drain (`inflight == 0`). Reopens automatically on timeout.
    pub(crate) fn close_and_drain(
        &self,
        owner: &str,
        deadline: Instant,
    ) -> Result<(), ControlPlaneError> {
        if owner.is_empty() {
            return Err(ControlPlaneError::InvalidMutation(
                "backup proposal barrier owner must be non-empty".into(),
            ));
        }
        let mut state = self.state.lock();
        let now = Instant::now();
        Self::expire_if_needed(&mut state, now);
        if now >= deadline {
            return Err(ControlPlaneError::QuorumUnavailable(
                "backup proposal barrier deadline already elapsed".into(),
            ));
        }
        if let Some(active) = &state.closed_owner {
            if active != owner {
                return Err(ControlPlaneError::QuorumUnavailable(format!(
                    "control-plane proposals already paused by backup barrier ({active}); retry"
                )));
            }
        } else {
            state.closed_owner = Some(owner.to_owned());
            state.closed_deadline = Some(deadline);
        }
        while state.inflight > 0 {
            let now = Instant::now();
            if now >= deadline {
                if state.closed_owner.as_deref() == Some(owner) {
                    state.closed_owner = None;
                    state.closed_deadline = None;
                }
                return Err(ControlPlaneError::QuorumUnavailable(
                    "timed out draining in-flight control-plane proposals for backup barrier"
                        .into(),
                ));
            }
            let _ = self.drained.wait_until(&mut state, deadline);
        }
        let final_now = Instant::now();
        Self::expire_if_needed(&mut state, final_now);
        if state.closed_owner.as_deref() != Some(owner) || final_now >= deadline {
            return Err(ControlPlaneError::QuorumUnavailable(
                "backup proposal barrier expired before draining completed".into(),
            ));
        }
        Ok(())
    }

    /// Reopens proposal admission only when currently closed by `owner`.
    pub(crate) fn reopen(&self, owner: &str) -> bool {
        let mut state = self.state.lock();
        if state.closed_owner.as_deref() == Some(owner) {
            state.closed_owner = None;
            state.closed_deadline = None;
            true
        } else {
            false
        }
    }

    /// True if the gate is still actively closed by `owner` and has not reached its deadline.
    pub(crate) fn is_closed_by(&self, owner: &str) -> bool {
        let mut state = self.state.lock();
        Self::expire_if_needed(&mut state, Instant::now());
        state.closed_owner.as_deref() == Some(owner) && state.inflight == 0
    }

    #[cfg(test)]
    pub(crate) fn inflight(&self) -> usize {
        self.state.lock().inflight
    }
}

/// Callback invoked before removing a founding peer from the catalog to freeze metadata,
/// merge across the active founding majority, and re-apply to all remaining founding peers.
pub(crate) type MetadataReconcileHook =
    Arc<dyn Fn(&BTreeSet<u64>, &BTreeSet<u64>, u64) -> Result<(), ControlPlaneError> + Send + Sync>;

/// Canonical cross-language Raft log identifier included in V2 backup cut points `K`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupCutLogId {
    pub term: u64,
    pub node_id: u64,
    pub index: u64,
}

impl From<CpLogId> for BackupCutLogId {
    fn from(id: CpLogId) -> Self {
        Self {
            term: id.leader_id.term,
            node_id: id.leader_id.node_id,
            index: id.index,
        }
    }
}

impl BackupCutLogId {
    pub fn into_cp_log_id(self) -> CpLogId {
        CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId {
                term: self.term,
                node_id: self.node_id,
            },
            self.index,
        )
    }
}

/// Complete, recomputable V2 online backup consistency cut point `K` (§2.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupCutPointK {
    pub cluster_identity_digest: String,
    pub cluster_version: u16,
    pub catalog_version: u64,
    pub barrier_log_id: BackupCutLogId,
    pub membership_log_id: Option<BackupCutLogId>,
    pub membership_digest: String,
    pub catalog_digest: String,
    pub active_node_ids: Vec<u64>,
    pub topology_digest: String,
}

impl BackupCutPointK {
    /// Deterministic domain-separated SHA-256 hex digest of `K`.
    pub fn digest_sha256(&self) -> String {
        canonical_domain_sha256("cut-point-k", self)
    }
}

/// Expected per-tablet catalog assignment derived from `CpReplicatedCatalog` at cut point `K`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupExpectedTablet {
    pub scope_group: u32,
    pub tablet_id: u64,
    pub epoch: u64,
    pub allocated_epoch: u64,
    pub primary: u64,
    pub secondary: Option<u64>,
    pub committed_seq: u64,
}

/// Full control-plane backup cut inspection result, shared by live V2 cuts and offline
/// read-only `hourwing backup-inspect`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupRaftInspection {
    pub cut_point: BackupCutPointK,
    pub cut_point_sha256: String,
    pub expected_tablets: Vec<BackupExpectedTablet>,
    pub expected_tablets_sha256: String,
    pub rf: u8,
    pub genesis_peers: Vec<u64>,
    pub cluster_name: String,
    pub tablets: u16,
}

/// Domain-separated canonical JSON SHA-256 helper shared across Rust and Python verification.
/// Every serialized struct contains deterministic sorted keys / `BTreeMap`s / sorted `Vec`s.
pub(crate) fn canonical_domain_sha256<T: Serialize>(domain: &str, value: &T) -> String {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(value).expect("canonical backup JSON serialization");
    let mut hasher = Sha256::new();
    hasher.update(b"hourwing-backup-v2:");
    hasher.update(domain.as_bytes());
    hasher.update(b"\n");
    hasher.update(&bytes);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Computes `K`, `expected_tablets`, and validates all §2.1(1)–(3) control-plane invariants from
/// a single immutable `CpStoreInner` snapshot without mutating or starting Raft.
fn inspect_cp_store_inner_for_backup(
    state: &CpStoreInner,
    cluster_name: &str,
    tablets: u16,
    genesis_peers: &BTreeMap<u64, String>,
) -> Result<BackupRaftInspection, String> {
    if genesis_peers.is_empty() {
        return Err("genesis_peers must be non-empty".into());
    }
    let logical_tail = state
        .log
        .last_key_value()
        .map(|(_, entry)| entry.log_id)
        .or(state.last_purged_log_id);
    let l = match (state.last_applied_log, state.committed, logical_tail) {
        (Some(a), Some(c), Some(t)) if a == c && c == t => a,
        (a, c, t) => {
            return Err(format!(
                "Raft log is not settled at a clean cut point (applied={a:?}, committed={c:?}, tail={t:?})"
            ));
        }
    };

    // Validate purge anchor, retained log continuity, and snapshot position against L.
    if let Some(purged) = state.last_purged_log_id {
        if purged.index > l.index {
            return Err(format!(
                "last_purged_log_id ({purged}) is ahead of applied barrier L ({l})"
            ));
        }
    }
    if !state.log.is_empty() {
        let expected_first = state.last_purged_log_id.map_or_else(
            || *state.log.keys().next().unwrap_or(&0),
            |p| p.index.saturating_add(1),
        );
        let mut expected_idx = expected_first;
        for (&key, entry) in &state.log {
            if key != entry.log_id.index || key != expected_idx {
                return Err(format!(
                    "non-contiguous Raft log entry key={key} entry_index={} expected={expected_idx}",
                    entry.log_id.index
                ));
            }
            expected_idx = expected_idx.saturating_add(1);
        }
        if expected_idx.saturating_sub(1) != l.index {
            return Err(format!(
                "retained Raft log tail ({}) does not match barrier L ({})",
                expected_idx.saturating_sub(1),
                l.index
            ));
        }
    } else if state.last_purged_log_id != Some(l) {
        return Err(format!(
            "empty retained Raft log requires last_purged_log_id == L ({l}), found {:?}",
            state.last_purged_log_id
        ));
    }
    if let Some((snap_meta, _snap_bytes)) = &state.current_snapshot {
        if let Some(snap_last) = snap_meta.last_log_id {
            if snap_last.index > l.index {
                return Err(format!(
                    "Raft snapshot last_log_id ({snap_last}) is ahead of barrier L ({l})"
                ));
            }
            if let Some(purged) = state.last_purged_log_id {
                if snap_last.index < purged.index {
                    return Err(format!(
                        "Raft snapshot last_log_id ({snap_last}) trails last_purged_log_id ({purged})"
                    ));
                }
            }
        } else if state.last_purged_log_id.is_some() {
            return Err("Raft snapshot missing last_log_id despite purged log".into());
        }
    } else if state.last_purged_log_id.is_some() {
        // A purged log with no snapshot cannot rebuild state before the purge anchor.
        return Err(format!(
            "Raft log purged through {:?} without a persisted snapshot",
            state.last_purged_log_id
        ));
    }

    // Validate membership and catalog stability invariants (§2.1(2)).
    let membership = state.last_membership.membership();
    let voter_configs_raw = membership.get_joint_config();
    if voter_configs_raw.len() != 1 || voter_configs_raw[0].is_empty() {
        return Err(format!(
            "online backup requires a single stable voter configuration, found {} configs",
            voter_configs_raw.len()
        ));
    }
    let applied_nodes: BTreeSet<u64> = membership.nodes().map(|(&id, _)| id).collect();
    let catalog_nodes: BTreeSet<u64> = state.catalog.storage_nodes.keys().copied().collect();
    if catalog_nodes.is_empty() {
        return Err("catalog has no active storage nodes".into());
    }
    if applied_nodes != catalog_nodes {
        return Err(format!(
            "applied Raft membership nodes ({applied_nodes:?}) differ from catalog storage_nodes ({catalog_nodes:?})"
        ));
    }
    if let Some(&overlap) = state
        .catalog
        .removed_nodes
        .iter()
        .find(|id| catalog_nodes.contains(id) || applied_nodes.contains(id))
    {
        return Err(format!(
            "tombstoned node {overlap} is still present in active storage_nodes or Raft membership"
        ));
    }
    if state.catalog.expansion.is_some() {
        return Err(
            "refusing online backup while storage expansion/rebalance is in progress".into(),
        );
    }
    if state.catalog.tablets.is_empty() {
        return Err("refusing online backup of an empty tablet catalog".into());
    }
    // Metadata quorum invariant: active nodes must include a strict majority of founding peers.
    let active_founding_count = genesis_peers
        .keys()
        .filter(|id| catalog_nodes.contains(id))
        .count();
    if active_founding_count <= genesis_peers.len() / 2 {
        return Err(format!(
            "active storage nodes ({catalog_nodes:?}) do not retain a strict majority of founding peers ({:?})",
            genesis_peers.keys().copied().collect::<Vec<_>>()
        ));
    }

    let is_single_node = genesis_peers.len() == 1
        && catalog_nodes.len() == 1
        && catalog_nodes.contains(&1)
        && genesis_peers.contains_key(&1);
    let rf: u8 = if is_single_node { 1 } else { 2 };

    // Enumerate complete expected tablet table and verify unique tablet_ids & stable RF pairs.
    let mut seen_tablet_ids = BTreeSet::new();
    let mut expected_tablets = Vec::with_capacity(state.catalog.tablets.len());
    for (&(scope_group, tablet_id), rec) in &state.catalog.tablets {
        if rec.scope_group != scope_group || rec.tablet_id != tablet_id {
            return Err(format!(
                "tablet map key ({scope_group},{tablet_id}) mismatches record ({},{})",
                rec.scope_group, rec.tablet_id
            ));
        }
        if !seen_tablet_ids.insert(tablet_id) {
            return Err(format!(
                "duplicate tablet_id {tablet_id} across scope groups; cannot map watermarks unambiguously"
            ));
        }
        if rec.active_migration.is_some() {
            return Err(format!(
                "tablet {tablet_id} has an active migration during online backup"
            ));
        }
        if !rec.retained_donors.is_empty() {
            return Err(format!(
                "tablet {tablet_id} has uncollected retained_donors during online backup"
            ));
        }
        if rec.backfill_started && !rec.secondary_is_verified_through_committed() {
            return Err(format!(
                "tablet {tablet_id} has an active backfill during online backup"
            ));
        }
        if rec.epoch != rec.allocated_epoch {
            return Err(format!(
                "tablet {tablet_id} has uninstalled epoch (epoch={}, allocated_epoch={})",
                rec.epoch, rec.allocated_epoch
            ));
        }
        if !catalog_nodes.contains(&rec.primary) {
            return Err(format!(
                "tablet {tablet_id} primary node {} is not an active storage node",
                rec.primary
            ));
        }
        if !rec.primary_is_verified_through_committed() {
            return Err(format!(
                "tablet {tablet_id} primary node {} is not verified through committed_seq {}",
                rec.primary, rec.committed_seq
            ));
        }
        if rf == 1 {
            if rec.primary != 1 || rec.secondary.is_some() {
                return Err(format!(
                    "single-node tablet {tablet_id} must have primary=1 and secondary=None"
                ));
            }
        } else {
            let Some(sec) = rec.secondary else {
                return Err(format!(
                    "RF=2 tablet {tablet_id} is missing its secondary replica"
                ));
            };
            if sec == rec.primary || !catalog_nodes.contains(&sec) {
                return Err(format!(
                    "RF=2 tablet {tablet_id} has invalid secondary {sec} (primary={})",
                    rec.primary
                ));
            }
            if !rec.secondary_is_verified_through_committed() {
                return Err(format!(
                    "RF=2 tablet {tablet_id} secondary node {sec} is not verified through committed_seq {}",
                    rec.committed_seq
                ));
            }
        }
        expected_tablets.push(BackupExpectedTablet {
            scope_group,
            tablet_id,
            epoch: rec.epoch,
            allocated_epoch: rec.allocated_epoch,
            primary: rec.primary,
            secondary: rec.secondary,
            committed_seq: rec.committed_seq,
        });
    }

    #[derive(Serialize)]
    struct CanonicalIdentity<'a> {
        cluster: &'a str,
        genesis_peers: &'a BTreeMap<u64, String>,
        tablets: u16,
    }
    #[derive(Serialize)]
    struct CanonicalMembership {
        nodes: Vec<u64>,
        voter_configs: Vec<Vec<u64>>,
    }
    #[derive(Serialize)]
    struct CanonicalTopology<'a> {
        active_node_ids: &'a [u64],
        genesis_peers: &'a BTreeMap<u64, String>,
    }

    let active_node_ids: Vec<u64> = catalog_nodes.iter().copied().collect();
    let voter_configs: Vec<Vec<u64>> = voter_configs_raw
        .iter()
        .map(|cfg| cfg.iter().copied().collect())
        .collect();
    let cluster_identity_digest = canonical_domain_sha256(
        "cluster-identity",
        &CanonicalIdentity {
            cluster: cluster_name,
            genesis_peers,
            tablets,
        },
    );
    let membership_digest = canonical_domain_sha256(
        "membership",
        &CanonicalMembership {
            nodes: active_node_ids.clone(),
            voter_configs,
        },
    );
    let catalog_digest = canonical_domain_sha256("catalog", &state.catalog);
    let topology_digest = canonical_domain_sha256(
        "topology",
        &CanonicalTopology {
            active_node_ids: &active_node_ids,
            genesis_peers,
        },
    );
    let expected_tablets_sha256 = canonical_domain_sha256("expected-tablets", &expected_tablets);

    let cut_point = BackupCutPointK {
        cluster_identity_digest,
        cluster_version: state.catalog.cluster_version,
        catalog_version: state.catalog.catalog_version,
        barrier_log_id: BackupCutLogId::from(l),
        membership_log_id: state.last_membership.log_id().map(BackupCutLogId::from),
        membership_digest,
        catalog_digest,
        active_node_ids,
        topology_digest,
    };
    let cut_point_sha256 = cut_point.digest_sha256();

    Ok(BackupRaftInspection {
        cut_point,
        cut_point_sha256,
        expected_tablets,
        expected_tablets_sha256,
        rf,
        genesis_peers: genesis_peers.keys().copied().collect(),
        cluster_name: cluster_name.to_owned(),
        tablets,
    })
}

/// Handle to a single `openraft` voter (`NodeId(1..=N)`) implementing [`ControlPlaneService`].
#[derive(Clone)]
pub struct OpenRaftVoterHandle {
    voter_id: NodeId,
    genesis_voters: Vec<u64>,
    /// Founding metadata peers (`manifest.peers` keys in product mode; initial storage nodes in
    /// simulation). Used by M2 removal to enforce strict founding metadata majority.
    pub(crate) founding_peers: BTreeSet<u64>,
    /// Optional pre-removal hook invoked before retiring a founding peer to freeze metadata,
    /// merge across the active founding majority, and re-apply to remaining founding peers.
    pub(crate) metadata_reconcile_hook: Arc<RwLock<Option<MetadataReconcileHook>>>,
    raft: CpRaft,
    store: CpRaftStore,
    quorum_source: QuorumSource,
    clock: Arc<dyn Clock>,
    lease_timing: LeaseTimingConfig,
    /// Upper bound on leader check-quorum contact validity (strictly <= `election_timeout_min`
    /// in socket mode so a partitioned old leader steps down before any follower can win election).
    quorum_lease_window_ns: u64,
    volatile: Arc<Mutex<LeaderVolatileMemory>>,
    executor: Arc<DedicatedRaftExecutor>,
    /// When leaders could last count this voter, and what its voters reported while it campaigned.
    contacts: Arc<election::ContactLog>,
    /// When this voter last heard from each storage node.
    presence: election::Presence,
    /// Relative slow-disk telemetry and suspicion state shared across leadership handoffs.
    pub(crate) slow_disk: slow_disk::SlowDiskMonitor,
    /// Per-node filesystem disk-watermark telemetry and hysteresis state.
    pub(crate) disk_watermarks: disk_watermarks::DiskWatermarkMonitor,
    /// Outermost leader-local admission gate (Phase 2 backup barrier hook).
    pub(crate) backup_admission: Arc<ProposalAdmissionGate>,
    /// Serializes drain/undrain, voter relocation, node removal, auto learner join, and cluster
    /// version raises. Lock order: `backup_admission -> member_ops_gate -> version_gate -> state`.
    pub(crate) member_ops_gate: Arc<Mutex<()>>,
    /// Held while this leader raises the cluster version or adds a Raft learner, so that no
    /// raise lands between a join's check and its membership change (TLA+ `ProposeJoin`).
    version_gate: Arc<Mutex<()>>,
}

#[derive(Clone)]
enum QuorumSource {
    Simulation {
        stores: Arc<BTreeMap<u64, CpRaftStore>>,
        hub: InMemoryRaftNetworkHub,
    },
    Socket(socket::QuorumContacts),
}

// Each rejection category gets one warning per one-second bucket, without
// tracking individual requests or tablets.
pub(crate) fn sample_routing_rejection(last_second: &AtomicU64) -> bool {
    static START: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
    let second = START.elapsed().as_secs() + 1;
    last_second.fetch_max(second, Ordering::Relaxed) < second
}

impl OpenRaftVoterHandle {
    #[inline]
    pub const fn voter_id(&self) -> NodeId {
        self.voter_id
    }

    #[inline]
    pub fn store(&self) -> &CpRaftStore {
        &self.store
    }

    pub fn raft_metrics(&self) -> RaftMetrics<CpTypeConfig> {
        self.raft.metrics().borrow_watched().clone()
    }

    pub fn is_raft_leader(&self) -> bool {
        self.raft.metrics().borrow_watched().state == ServerState::Leader
    }

    /// Returns the active Raft voter configurations (one set in normal mode, two sets during
    /// joint consensus; falls back to `genesis_voters` before genesis initialization).
    pub(crate) fn voter_configs(&self) -> Vec<BTreeSet<u64>> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        self.voter_configs_from_metrics(&metrics)
    }

    fn voter_configs_from_metrics(
        &self,
        metrics: &RaftMetrics<CpTypeConfig>,
    ) -> Vec<BTreeSet<u64>> {
        let cfgs = metrics.membership_config.membership().get_joint_config();
        if cfgs.is_empty() || cfgs.iter().all(BTreeSet::is_empty) {
            vec![self.genesis_voters.iter().copied().collect()]
        } else {
            cfgs.clone()
        }
    }

    /// Returns the union of all voters across the active (or joint) Raft voter configurations.
    pub(crate) fn active_voters(&self) -> BTreeSet<u64> {
        self.voter_configs()
            .into_iter()
            .flat_map(BTreeSet::into_iter)
            .collect()
    }

    #[cfg(test)]
    pub(crate) async fn is_raft_initialized(&self) -> bool {
        self.raft.is_initialized().await.unwrap_or(false)
    }

    #[inline]
    pub const fn quorum_lease_budget_ns(&self) -> u64 {
        ((self.quorum_lease_window_ns as u128)
            * (1_000_000u64.saturating_sub(self.lease_timing.max_drift_ppm) as u128)
            / 1_000_000u128) as u64
    }

    pub fn current_term(&self) -> u64 {
        self.raft.metrics().borrow_watched().current_term
    }

    /// Whether this voter's durable vote is still its own committed leadership of `term`.
    fn holds_leader_vote(&self, term: u64) -> bool {
        let state = self.store.inner.read();
        applied_by(state.last_applied_log, term, self.voter_id) && self.owns_vote(state.vote, term)
    }

    fn owns_vote(&self, vote: Option<CpVote>, term: u64) -> bool {
        vote.is_some_and(|v| {
            v.committed && v.leader_id.term == term && v.leader_id.node_id == self.voter_id.0
        })
    }

    /// The age of this voter's newest contact by a leader of a term before `term`, for the
    /// reply to a vote for `term` that Raft already handled.
    pub(crate) fn vote_report(&self, term: u64) -> u64 {
        self.contacts.report(term)
    }

    /// Records that `node` announced itself, for the failure detector of a later leader.
    pub(crate) fn record_presence(&self, node: NodeId) {
        self.presence.record(node, self.clock.now());
    }

    /// Refreshes D3 leader term state & majority check-quorum contact timestamps against
    /// reachable peers that have NOT voted for any higher term.
    pub fn refresh_quorum_contact(&self, now_mono: MonoInstant) -> (bool, u64, u64) {
        self.refresh_quorum_contact_for(now_mono, None)
    }

    fn refresh_quorum_contact_for(
        &self,
        now_mono: MonoInstant,
        routing_stage: Option<&'static str>,
    ) -> (bool, u64, u64) {
        let (applied_in_term, fresh_quorum, term, silence_rem) =
            self.refresh_quorum_contact_detail(now_mono, routing_stage);
        (applied_in_term && fresh_quorum, term, silence_rem)
    }

    fn refresh_quorum_contact_detail(
        &self,
        now_mono: MonoInstant,
        routing_stage: Option<&'static str>,
    ) -> (bool, bool, u64, u64) {
        let mut vol = self.volatile.lock();
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader
            || self.store.disk.as_ref().is_some_and(|d| d.is_failed())
        {
            vol.reset_on_step_down();
            drop(vol);
            if let Some(stage) = routing_stage {
                static LAST: AtomicU64 = AtomicU64::new(0);
                if sample_routing_rejection(&LAST) {
                    tracing::warn!(
                        parent: None,
                        stage,
                        term = metrics.current_term,
                        reason = if metrics.state == ServerState::Leader {
                            "storage failed"
                        } else {
                            "stepped down"
                        },
                        "routing requires a current majority"
                    );
                }
            }
            return (false, false, metrics.current_term, 0);
        }

        let term = metrics.current_term;
        let voter_configs = self.voter_configs_from_metrics(&metrics);
        if vol.observed_leader_term != term {
            // A request may predate the election. Only sample the observation time
            // after taking the lock and reading the leader term.
            let observed_at = self.clock.now();
            vol.begin_leader_term(term, observed_at, &self.presence);

            // Every lease of an older term ends within one check-quorum window plus one lease of
            // the newest contact among a majority of voters. Without reports from a majority
            // (or across joint consensus), the election itself bounds every such contact.
            let newest = self
                .contacts
                .newest_contact_configs(term, self.voter_id.0, &voter_configs)
                .unwrap_or(observed_at);
            vol.epoch_gate = ControlPlaneEpochGate::after_last_contact(
                newest,
                self.quorum_lease_window_ns,
                self.lease_timing,
            )
            .ok();
            if matches!(self.quorum_source, QuorumSource::Socket(_)) {
                let heard = vol
                    .heartbeat_seen_mono
                    .iter()
                    .map(|(node, seen)| {
                        let ago = observed_at.0.saturating_sub(seen.0) as f64 / 1e9;
                        format!("{} {ago:.1} s ago", node.0)
                    })
                    .collect::<Vec<_>>();
                let heard = if heard.is_empty() {
                    "none".to_owned()
                } else {
                    heard.join(", ")
                };
                tracing::info!(
                    term,
                    epoch_change_wait_s =
                        (vol.silence_remaining_ns(observed_at) as f64 / 1e8).round() / 10.0,
                    storage_last_heard = %heard,
                    "leading the control plane"
                );
            }
        }

        match &self.quorum_source {
            QuorumSource::Simulation { stores, hub } => {
                let sent = self.clock.now();
                let active: BTreeSet<u64> = voter_configs
                    .iter()
                    .flat_map(|cfg| cfg.iter().copied())
                    .collect();
                for peer_id in active {
                    if peer_id == self.voter_id.0 {
                        continue;
                    }
                    if !hub.is_link_blocked(self.voter_id.0, peer_id)
                        && !hub.is_link_blocked(peer_id, self.voter_id.0)
                    {
                        // The peer records the contact before its vote is read, as a socket voter
                        // records an append before Raft accepts it.
                        hub.touch_contact(peer_id, term);
                        let peer_term_ok = stores
                            .get(&peer_id)
                            .and_then(|s| s.inner.read().vote)
                            .is_none_or(|v| v.leader_id.term <= term);
                        if peer_term_ok {
                            vol.quorum_ack_sent_mono.insert(peer_id, sent);
                        }
                    }
                }
            }
            QuorumSource::Socket(contacts) => {
                contacts.copy_term(term, &mut vol.quorum_ack_sent_mono)
            }
        }

        // Age ACKs after collecting them. A delayed request cannot revive an
        // expired majority, even when the leader term has not changed.
        let checked_at = self.clock.now().max(now_mono);
        vol.quorum_ack_sent_mono.insert(self.voter_id.0, checked_at);
        let silence_rem = vol.silence_remaining_ns(now_mono);
        let applied_in_term = vol.applied_as_leader(self.voter_id, metrics.last_applied);
        let fresh_quorum = self.fresh_quorum(&vol, checked_at, &voter_configs);
        if let Some(stage) = routing_stage.filter(|_| !applied_in_term || !fresh_quorum) {
            // Keep election warm-up and expired contacts independently visible.
            static LAST: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
            let reason = usize::from(applied_in_term) * 2 + usize::from(fresh_quorum);
            if sample_routing_rejection(&LAST[reason]) {
                // Same observation as the decision, including both sets during
                // relocation. Report send ages only, never voter addresses.
                let ack_ages = |cfg: &BTreeSet<u64>| {
                    cfg.iter()
                        .take(crate::product::VOTERS.len())
                        .map(|id| {
                            vol.quorum_ack_sent_mono
                                .get(id)
                                .map(|ack| checked_at.0.saturating_sub(ack.0))
                        })
                        .collect::<Vec<_>>()
                };
                let ack_ages_ns = voter_configs.first().map(ack_ages);
                let joint_ack_ages_ns = voter_configs.get(1).map(ack_ages);
                let observed_term_age_ns = checked_at.0.saturating_sub(vol.elected_at.0);
                drop(vol);
                // A later, nonblocking sample of the published store can show
                // apply progress not yet reflected in the Raft metrics.
                let stored_in_term = self
                    .store
                    .inner
                    .try_read()
                    .map(|s| applied_by(s.last_applied_log, term, self.voter_id));
                tracing::warn!(
                    parent: None,
                    stage,
                    term,
                    applied_in_term,
                    fresh_quorum,
                    committed_term = ?metrics.local_committed.map(|id| id.leader_id.term),
                    applied_term = ?metrics.last_applied.map(|id| id.leader_id.term),
                    stored_in_term = ?stored_in_term,
                    observed_term_age_ns,
                    request_age_ns = checked_at.0.saturating_sub(now_mono.0),
                    ack_budget_ns = self.quorum_lease_budget_ns(),
                    ack_ages_ns = ?ack_ages_ns,
                    joint_ack_ages_ns = ?joint_ack_ages_ns,
                    "routing requires a current majority"
                );
            }
        }
        (applied_in_term, fresh_quorum, term, silence_rem)
    }

    /// TLA+ `MembershipRelocation::QuorumForAll`: check-quorum requires a fresh majority of
    /// EVERY voter set in the active (single or joint) Raft membership configuration.
    fn fresh_quorum(
        &self,
        vol: &LeaderVolatileMemory,
        checked_at: MonoInstant,
        voter_configs: &[BTreeSet<u64>],
    ) -> bool {
        let lease_budget_ns = self.quorum_lease_budget_ns();
        !voter_configs.is_empty()
            && voter_configs.iter().all(|cfg| {
                !cfg.is_empty()
                    && cfg
                        .iter()
                        .filter(|&&vid| {
                            vol.quorum_ack_sent_mono.get(&vid).is_some_and(|&ack_at| {
                                checked_at.0.saturating_sub(ack_at.0) <= lease_budget_ns
                            })
                        })
                        .count()
                        * 2
                        > cfg.len()
            })
    }

    fn accept_heartbeat(
        &self,
        vol: &mut LeaderVolatileMemory,
        term: u64,
        quorum_valid: bool,
        node: NodeId,
        received: MonoInstant,
        reports: &[ReplicaWatermark],
    ) -> Result<(bool, CpReplicatedCatalog), ControlPlaneError> {
        // The first quorum check released volatile. Reject a change of leader
        // before recording observations, even when no grant was requested.
        let state = self.store.inner.read();
        let current = self.raft_metrics();
        if vol.observed_leader_term != term
            || current.state != ServerState::Leader
            || current.current_term != term
            || !self.owns_vote(state.vote, term)
            || self.store.disk.as_ref().is_some_and(|d| d.is_failed())
        {
            return Err(ControlPlaneError::NotLeader { leader_hint: None });
        }
        let catalog = state.catalog.clone();
        self.presence.record(node, received);
        vol.generation = vol.generation.wrapping_add(1);
        vol.observe_heartbeat(node, received, reports);

        // Keep the durable vote pinned through contact recording. Re-age
        // existing ACKs here without simulating another round or moving the grant.
        let voter_configs = self.voter_configs_from_metrics(&current);
        let grant = quorum_valid
            && self.contacts.touch_if(term, || {
                applied_by(state.last_applied_log, term, self.voter_id)
                    && self.fresh_quorum(vol, self.clock.now().max(received), &voter_configs)
                    && !self
                        .store
                        .disk
                        .as_ref()
                        .is_some_and(|disk| disk.is_failed())
            });
        Ok((grant, catalog))
    }

    fn leader_routing_probe(
        &self,
        now_mono: MonoInstant,
    ) -> Result<LeaderRoutingKey, ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: metrics.current_leader.map(NodeId),
            });
        }
        let product = matches!(self.quorum_source, QuorumSource::Socket(_));
        let (quorum_ok, term, _) =
            self.refresh_quorum_contact_for(now_mono, product.then_some("probe"));
        if product && !quorum_ok {
            return Err(ControlPlaneError::QuorumUnavailable(
                "routing requires a current majority".into(),
            ));
        }
        let (last_applied_index, catalog_version) = {
            let inner = self.store.inner.read();
            (
                inner.last_applied_log.map_or(0, |id| id.index),
                inner.catalog.catalog_version,
            )
        };
        let volatile_gen = self.volatile.lock().generation;
        Ok(LeaderRoutingKey {
            term,
            last_applied_index,
            catalog_version,
            volatile_gen,
        })
    }

    fn routing_state_with_deadline(
        &self,
        now_mono: MonoInstant,
    ) -> Result<
        (
            CpReplicatedCatalog,
            VolatileLeaderOverlay,
            LeaderRoutingKey,
            MonoInstant,
        ),
        ControlPlaneError,
    > {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: metrics.current_leader.map(NodeId),
            });
        }
        let product = matches!(self.quorum_source, QuorumSource::Socket(_));
        let (quorum_ok, term, _) =
            self.refresh_quorum_contact_for(now_mono, product.then_some("snapshot"));
        let (last_applied_index, catalog) = {
            let inner = self.store.inner.read();
            (
                inner.last_applied_log.map_or(0, |id| id.index),
                inner.catalog.clone(),
            )
        };

        if product && !quorum_ok {
            return Err(ControlPlaneError::QuorumUnavailable(
                "routing requires a current majority".into(),
            ));
        }
        let mut overlay = VolatileLeaderOverlay {
            default_genesis_lease_valid: quorum_ok && !product,
            ..VolatileLeaderOverlay::default()
        };

        let mut valid_until_ns = u64::MAX;
        let volatile_gen = {
            let vol = self.volatile.lock();
            for (&k, &seq) in &vol.watermarks {
                overlay.watermarks.insert(k, seq);
            }
            if product {
                overlay
                    .heartbeat_healthy_override
                    .extend(catalog.storage_nodes.keys().map(|&id| (NodeId(id), false)));
            }
            for (&nid, &seen_at) in &vol.heartbeat_seen_mono {
                let alive = now_mono.0.saturating_sub(seen_at.0) <= self.lease_timing.t_detect_ns;
                if alive {
                    valid_until_ns =
                        valid_until_ns.min(seen_at.0.saturating_add(self.lease_timing.t_detect_ns));
                }
                overlay.heartbeat_healthy_override.insert(nid, alive);
            }
            let grant_local = self.lease_timing.effective_local_lease_ns();
            for (&tid, le) in &vol.primary_leases {
                let deadline = le.last_grant_mono.0.saturating_add(grant_local);
                let active = quorum_ok
                    && le.revoked_at_mono.is_none()
                    && now_mono.0 <= deadline
                    && !vol.transfers.contains_key(&(tid, le.holder, le.epoch));
                if active {
                    valid_until_ns = valid_until_ns.min(deadline);
                }
                overlay
                    .primary_lease_valid
                    .insert((tid, le.epoch, le.holder), active);
            }
            vol.generation
        };

        let key = LeaderRoutingKey {
            term,
            last_applied_index,
            catalog_version: catalog.catalog_version,
            volatile_gen,
        };
        Ok((catalog, overlay, key, MonoInstant(valid_until_ns)))
    }

    fn routing_state(
        &self,
        now_mono: MonoInstant,
    ) -> Result<(CpReplicatedCatalog, VolatileLeaderOverlay), ControlPlaneError> {
        let (catalog, overlay, _, _) = self.routing_state_with_deadline(now_mono)?;
        Ok((catalog, overlay))
    }

    /// Returns the remaining D3 post-election silence window in nanoseconds (`0` once elapsed or in genesis `term == 1`).
    pub fn silence_window_remaining_ns(&self, now_mono: MonoInstant) -> u64 {
        let (_, _, rem) = self.refresh_quorum_contact(now_mono);
        rem
    }

    fn require_leader_with_quorum(&self, now_mono: MonoInstant) -> Result<u64, ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: metrics.current_leader.map(NodeId),
            });
        }
        let (applied_in_term, fresh_quorum, term, _) =
            self.refresh_quorum_contact_detail(now_mono, None);
        if !applied_in_term {
            return Err(ControlPlaneError::QuorumUnavailable(format!(
                "leader {:?} in term {} has not yet applied its current-term entry",
                self.voter_id, term
            )));
        }
        if !fresh_quorum {
            return Err(ControlPlaneError::QuorumUnavailable(format!(
                "leader {:?} in term {} lost check-quorum majority contact",
                self.voter_id, term
            )));
        }
        Ok(term)
    }

    pub(crate) fn try_acquire_proposal_permit(
        &self,
    ) -> Result<ProposalAdmissionPermit, ControlPlaneError> {
        self.backup_admission.try_acquire()
    }

    /// Closes leader-local proposal admission under `owner`, drains in-flight proposals, commits
    /// a `write_blank()` barrier entry `L` in the current term, and verifies `L` is settled
    /// (`last_applied == committed == logical_tail == L`) with the gate still held.
    pub(crate) fn begin_backup_barrier(
        &self,
        owner: &str,
        lease: Duration,
    ) -> Result<(u64, CpLogId), ControlPlaneError> {
        let deadline = Instant::now() + lease;
        let term = self.require_leader_with_quorum(self.clock.now())?;
        let _ = self.ensure_linearizable_leader()?;
        self.backup_admission.close_and_drain(owner, deadline)?;

        let result = (|| -> Result<(u64, CpLogId), ControlPlaneError> {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ControlPlaneError::QuorumUnavailable(
                    "backup barrier lease expired before write_blank".into(),
                ));
            }
            let raft = self.raft.clone();
            let write_res = self
                .executor
                .run_sync(async move { tokio::time::timeout(remaining, raft.write_blank()).await })?
                .map_err(|_| {
                    ControlPlaneError::QuorumUnavailable(
                        "timed out committing backup barrier write_blank".into(),
                    )
                })?;
            let resp = match write_res {
                Ok(resp) => resp,
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                    return Err(ControlPlaneError::NotLeader {
                        leader_hint: fwd.leader_id.map(NodeId),
                    });
                }
                Err(other) => return Err(ControlPlaneError::QuorumUnavailable(other.to_string())),
            };
            let barrier_log_id = resp.log_id;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ControlPlaneError::QuorumUnavailable(
                    "backup barrier lease expired before barrier applied".into(),
                ));
            }
            let raft = self.raft.clone();
            let idx = barrier_log_id.index;
            let _ = self.executor.run_sync(async move {
                let _ = raft
                    .wait(Some(remaining))
                    .applied_index_at_least(Some(idx), "wait for backup barrier L")
                    .await;
            });
            if self.require_leader_with_quorum(self.clock.now())? != term {
                return Err(ControlPlaneError::NotLeader {
                    leader_hint: self.raft_metrics().current_leader.map(NodeId),
                });
            }
            if !self.backup_admission.is_closed_by(owner) {
                return Err(ControlPlaneError::QuorumUnavailable(
                    "backup barrier gate closed/expired during write_blank".into(),
                ));
            }
            match self.settled_applied_log_id() {
                Some(settled) if settled == barrier_log_id => Ok((term, barrier_log_id)),
                other => Err(ControlPlaneError::QuorumUnavailable(format!(
                    "backup barrier L ({barrier_log_id}) did not match settled applied log ({other:?})"
                ))),
            }
        })();

        if result.is_err() {
            self.backup_admission.reopen(owner);
        }
        result
    }

    /// Confirms linearizable leadership (ReadIndex), term equality, active proposal barrier gate
    /// for `owner`, and unchanged settled applied log `L`.
    pub(crate) fn verify_backup_barrier(
        &self,
        owner: &str,
        expected_term: u64,
        expected_l: CpLogId,
    ) -> Result<CpLogId, ControlPlaneError> {
        let _ = self.ensure_linearizable_leader()?;
        if self.require_leader_with_quorum(self.clock.now())? != expected_term {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: self.raft_metrics().current_leader.map(NodeId),
            });
        }
        if !self.backup_admission.is_closed_by(owner) {
            return Err(ControlPlaneError::QuorumUnavailable(
                "backup proposal barrier expired or was released before final check".into(),
            ));
        }
        match self.settled_applied_log_id() {
            Some(settled) if settled == expected_l => Ok(settled),
            other => Err(ControlPlaneError::QuorumUnavailable(format!(
                "control-plane log moved during backup cut (expected={expected_l}, actual={other:?})"
            ))),
        }
    }

    pub(crate) fn release_backup_barrier(&self, owner: &str) -> bool {
        self.backup_admission.reopen(owner)
    }

    /// Waits boundedly for this local Raft node to apply at least `target` and reach a settled
    /// state matching `target`.
    pub(crate) fn wait_applied_log(
        &self,
        target: CpLogId,
        deadline: Instant,
    ) -> Result<(), String> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for local Raft log to catch up to barrier L".into());
        }
        let raft = self.raft.clone();
        let idx = target.index;
        let _ = self.executor.run_sync(async move {
            let _ = raft
                .wait(Some(remaining))
                .applied_index_at_least(Some(idx), "wait for local backup barrier L")
                .await;
        });
        match self.settled_applied_log_id() {
            Some(settled) if settled == target => Ok(()),
            other => Err(format!(
                "local Raft node did not settle at barrier L ({target}); current settled={other:?}"
            )),
        }
    }

    /// Computes the local node's cut point `K` and expected tablet table under a single read lock
    /// of `CpStoreInner`.
    pub(crate) fn local_backup_inspection(
        &self,
        cluster_name: &str,
        tablets: u16,
        genesis_peers: &BTreeMap<u64, String>,
    ) -> Result<BackupRaftInspection, String> {
        let state = self.store.inner.read();
        inspect_cp_store_inner_for_backup(&state, cluster_name, tablets, genesis_peers)
    }

    /// Returns the applied log ID if and only if `last_applied_log == committed == logical_tail`
    /// (non-empty and no uncommitted or unapplied tail remains).
    pub(crate) fn settled_applied_log_id(&self) -> Option<CpLogId> {
        let state = self.store.inner.read();
        let logical_tail = state
            .log
            .last_key_value()
            .map(|(_, entry)| entry.log_id)
            .or(state.last_purged_log_id);
        if state.last_applied_log.is_some()
            && state.last_applied_log == state.committed
            && state.committed == logical_tail
        {
            state.last_applied_log
        } else {
            None
        }
    }

    /// Confirms linearizable leadership for `term`, waits for the ReadIndex log to apply, and if
    /// an uncommitted tail still prevents `last_applied == committed == logical_tail`, orders it
    /// with a bounded blank entry in `term`.
    pub(crate) fn ensure_applied_settled(&self, term: u64) -> Result<CpLogId, ControlPlaneError> {
        let read_log_id = self.ensure_linearizable_leader()?;
        if let Some(l) = self.settled_applied_log_id() {
            if l.index >= read_log_id.index
                && self.require_leader_with_quorum(self.clock.now())? == term
            {
                return Ok(l);
            }
        }
        let raft = self.raft.clone();
        let target_index = read_log_id.index;
        let _ = self.executor.run_sync(async move {
            let _ = raft
                .wait(Some(Duration::from_secs(2)))
                .applied_index_at_least(Some(target_index), "wait for applied catalog")
                .await;
        });
        if let Some(l) = self.settled_applied_log_id() {
            if self.require_leader_with_quorum(self.clock.now())? == term {
                return Ok(l);
            }
        }
        let raft = self.raft.clone();
        let _ = self
            .executor
            .run_sync(async move {
                tokio::time::timeout(Duration::from_secs(2), raft.write_blank()).await
            })?
            .map_err(|_| {
                ControlPlaneError::QuorumUnavailable(
                    "timed out ordering uncommitted Raft tail".into(),
                )
            })?
            .map_err(|e| ControlPlaneError::QuorumUnavailable(e.to_string()))?;
        if self.require_leader_with_quorum(self.clock.now())? != term {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: self.raft_metrics().current_leader.map(NodeId),
            });
        }
        self.settled_applied_log_id().ok_or_else(|| {
            ControlPlaneError::QuorumUnavailable(
                "control-plane log has uncommitted or unapplied tail; retry".into(),
            )
        })
    }

    /// Proposes `requests` as one entry: nothing for none, the request itself for one, and a
    /// [`CpRequest::Batch`] otherwise.
    pub fn propose_all(&self, mut requests: Vec<CpRequest>) -> Result<(), ControlPlaneError> {
        match requests.len() {
            0 => Ok(()),
            1 => self.propose(requests.remove(0)).map(|_| ()),
            _ => self.propose(CpRequest::Batch(requests)).map(|_| ()),
        }
    }

    /// Conditionally proposes `requests` as one entry only while `term` still leads and
    /// `expected_last_log_id` is still the leader's last log ID.
    pub fn propose_all_if(
        &self,
        term: u64,
        expected_last_log_id: CpLogId,
        mut requests: Vec<CpRequest>,
    ) -> Result<(), ControlPlaneError> {
        match requests.len() {
            0 => Ok(()),
            1 => self
                .propose_if(term, expected_last_log_id, requests.remove(0))
                .map(|_| ()),
            _ => self
                .propose_if(term, expected_last_log_id, CpRequest::Batch(requests))
                .map(|_| ()),
        }
    }

    pub fn propose(&self, req: CpRequest) -> Result<CpResponse, ControlPlaneError> {
        let permit = self.try_acquire_proposal_permit()?;
        self.propose_with_permit(&permit, req)
    }

    pub(crate) fn propose_with_permit(
        &self,
        _permit: &ProposalAdmissionPermit,
        req: CpRequest,
    ) -> Result<CpResponse, ControlPlaneError> {
        // Epoch changes must go through the lease check and reservation. A
        // raw command (including one inside a batch) cannot bypass them.
        if req.changes_epoch() {
            return Err(ControlPlaneError::InvalidMutation(
                "epoch change requires a fenced proposal".into(),
            ));
        }
        let now_mono = self.clock.now();
        let _ = self.require_leader_with_quorum(now_mono)?;
        let raft = self.raft.clone();
        let write_res = self.executor.run_sync(async move {
            tokio::time::timeout(Duration::from_secs(4), raft.client_write(req)).await
        })?;

        match write_res {
            Ok(Ok(resp)) => match resp.data {
                CpResponse::Rejected(msg) => Err(ControlPlaneError::InvalidMutation(msg)),
                other => Ok(other),
            },
            // Rejected before its entry was appended: safe to send to the leader.
            Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)))) => {
                Err(ControlPlaneError::NotLeader {
                    leader_hint: fwd.leader_id.map(NodeId),
                })
            }
            // The entry may still commit through the next leader.
            Ok(Err(other)) => Err(ControlPlaneError::QuorumUnavailable(other.to_string())),
            Err(_) => Err(ControlPlaneError::QuorumUnavailable(
                "openraft client_write timed out waiting for majority quorum".into(),
            )),
        }
    }

    /// Proposes `req` only if this node is still the established Raft leader for `term` and its
    /// last log ID right before appending is still `expected_last_log_id`.
    pub fn propose_if(
        &self,
        term: u64,
        expected_last_log_id: CpLogId,
        req: CpRequest,
    ) -> Result<CpResponse, ControlPlaneError> {
        let permit = self.try_acquire_proposal_permit()?;
        self.propose_if_with_permit(&permit, term, expected_last_log_id, req)
    }

    pub(crate) fn propose_if_with_permit(
        &self,
        _permit: &ProposalAdmissionPermit,
        term: u64,
        expected_last_log_id: CpLogId,
        req: CpRequest,
    ) -> Result<CpResponse, ControlPlaneError> {
        if req.changes_epoch() {
            return Err(ControlPlaneError::InvalidMutation(
                "epoch change requires a fenced proposal".into(),
            ));
        }
        if self.require_leader_with_quorum(self.clock.now())? != term
            || !self.holds_leader_vote(term)
        {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: self.raft_metrics().current_leader.map(NodeId),
            });
        }
        let raft = self.raft.clone();
        let expected = openraft::impls::leader_id_adv::LeaderId {
            term,
            node_id: self.voter_id.0,
        };
        let option = openraft::raft::WriteOption::expect_leader(expected)
            .with_last_log_id(expected_last_log_id);
        let resp = self.executor.run_sync(async move {
            tokio::time::timeout(Duration::from_secs(4), async {
                let mut replies = raft
                    .client_write_many([req], option)
                    .await
                    .map_err(|e| ControlPlaneError::QuorumUnavailable(e.to_string()))?;
                match replies.next().await {
                    Some(Ok(Ok(reply))) => Ok(reply.response),
                    Some(Ok(Err(ClientWriteError::ForwardToLeader(fwd)))) => {
                        Err(ControlPlaneError::NotLeader {
                            leader_hint: fwd.leader_id.map(NodeId),
                        })
                    }
                    Some(Ok(Err(ClientWriteError::PreconditionFailed(pf)))) => {
                        Err(ControlPlaneError::InvalidMutation(format!(
                            "stale conditional write precondition: {pf}"
                        )))
                    }
                    Some(Ok(Err(e))) => Err(ControlPlaneError::QuorumUnavailable(e.to_string())),
                    Some(Err(e)) => Err(ControlPlaneError::QuorumUnavailable(e.to_string())),
                    None => Err(ControlPlaneError::QuorumUnavailable(
                        "missing conditional write result".into(),
                    )),
                }
            })
            .await
            .unwrap_or_else(|_| {
                Err(ControlPlaneError::QuorumUnavailable(
                    "openraft conditional write timed out".into(),
                ))
            })
        })??;
        match resp {
            CpResponse::Rejected(msg) => Err(ControlPlaneError::InvalidMutation(msg)),
            other => Ok(other),
        }
    }

    /// Admit the write only in the term that checked the leases. Checking
    /// metrics before enqueue alone misses a step-down and re-election
    /// between enqueue and RaftCore actually appending the entry.
    fn propose_epoch(
        &self,
        term: u64,
        attempt: &Arc<()>,
        req: CpRequest,
    ) -> Result<CpResponse, ControlPlaneError> {
        let result = self.write_epoch_in_term(term, req);
        self.volatile
            .lock()
            .record_transfer_result(attempt, &result);
        match result? {
            CpResponse::Rejected(msg) => Err(ControlPlaneError::InvalidMutation(msg)),
            response => Ok(response),
        }
    }

    fn write_epoch_in_term(
        &self,
        term: u64,
        req: CpRequest,
    ) -> Result<CpResponse, ControlPlaneError> {
        let _permit = self.try_acquire_proposal_permit()?;
        if self.require_leader_with_quorum(self.clock.now())? != term
            || !self.holds_leader_vote(term)
        {
            return Err(ControlPlaneError::NotLeader { leader_hint: None });
        }
        let raft = self.raft.clone();
        let expected = openraft::impls::leader_id_adv::LeaderId {
            term,
            node_id: self.voter_id.0,
        };
        self.executor.run_sync(async move {
            tokio::time::timeout(Duration::from_secs(4), async {
                let mut replies = raft
                    .client_write_many([req], openraft::raft::WriteOption::expect_leader(expected))
                    .await
                    .map_err(|e| ControlPlaneError::QuorumUnavailable(e.to_string()))?;
                match replies.next().await {
                    Some(Ok(Ok(reply))) => Ok(reply.response),
                    Some(Ok(Err(ClientWriteError::ForwardToLeader(fwd)))) => {
                        Err(ControlPlaneError::NotLeader {
                            leader_hint: fwd.leader_id.map(NodeId),
                        })
                    }
                    Some(Ok(Err(e))) => Err(ControlPlaneError::QuorumUnavailable(e.to_string())),
                    Some(Err(e)) => Err(ControlPlaneError::QuorumUnavailable(e.to_string())),
                    None => Err(ControlPlaneError::QuorumUnavailable(
                        "missing epoch write result".into(),
                    )),
                }
            })
            .await
            .unwrap_or_else(|_| {
                Err(ControlPlaneError::QuorumUnavailable(
                    "openraft epoch write timed out".into(),
                ))
            })
        })?
    }

    /// A timeout drops the submitting future before it is marked uncertain.
    /// Both writes use the same Raft API queue. A subsequently applied blank
    /// entry from this leader orders even an earlier uncommitted write; a
    /// ReadIndex could still name the prefix preceding that write.
    fn settle_transfers(&self, term: u64) -> Result<bool, ControlPlaneError> {
        let attempts = {
            let mut vol = self.volatile.lock();
            if vol.observed_leader_term != term {
                return Err(ControlPlaneError::NotLeader { leader_hint: None });
            }
            vol.uncertain_transfers(&self.store.inner.read().catalog)
        };
        if attempts.is_empty() {
            return Ok(false);
        }
        let raft = self.raft.clone();
        let applied = self
            .executor
            .run_sync(async move {
                tokio::time::timeout(Duration::from_secs(4), raft.write_blank()).await
            })?
            .map_err(|_| ControlPlaneError::QuorumUnavailable("epoch barrier timed out".into()))?
            .map_err(|e| ControlPlaneError::QuorumUnavailable(e.to_string()))?;
        self.volatile.lock().finish_transfer_barrier(
            term,
            self.voter_id,
            applied.log_id,
            &attempts,
        );
        // Discard pre-barrier plans and timestamps. The next pass starts fresh.
        Ok(true)
    }

    fn epoch_write_term(&self, now: MonoInstant) -> Result<u64, ControlPlaneError> {
        let term = self.require_leader_with_quorum(now)?;
        if self.settle_transfers(term)? {
            return Err(ControlPlaneError::QuorumUnavailable(
                "previous transfer ordered; retry against the current catalog".into(),
            ));
        }
        Ok(term)
    }

    /// Confirms linearizable Raft leadership with a ReadIndex round to a quorum.
    pub fn ensure_linearizable_leader(&self) -> Result<CpLogId, ControlPlaneError> {
        let raft = self.raft.clone();
        let res = self.executor.run_sync(async move {
            tokio::time::timeout(
                Duration::from_secs(3),
                raft.ensure_linearizable(ReadPolicy::ReadIndex),
            )
            .await
        })?;
        match res {
            Ok(Ok(read)) => Ok(*read.log_id()),
            Ok(Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(fwd)))) => {
                Err(ControlPlaneError::NotLeader {
                    leader_hint: fwd.leader_id.map(NodeId),
                })
            }
            Ok(Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(q)))) => {
                Err(ControlPlaneError::QuorumUnavailable(q.to_string()))
            }
            Ok(Err(RaftError::Fatal(f))) => Err(ControlPlaneError::Internal(f.to_string())),
            Err(_) => Err(ControlPlaneError::QuorumUnavailable(
                "ensure_linearizable timed out".into(),
            )),
        }
    }

    /// Triggers snapshot creation on this voter and optionally purges Raft log entries up to `purge_upto`.
    pub fn trigger_snapshot_and_purge(
        &self,
        purge_upto: Option<u64>,
    ) -> Result<Option<CpSnapshotMeta>, ControlPlaneError> {
        let raft = self.raft.clone();
        let store = self.store.clone();
        self.executor.run_sync(async move {
            let _ = raft.trigger().snapshot().await;
            for _ in 0..80 {
                if store.current_snapshot_meta().is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if let Some(upto) = purge_upto {
                let _ = raft.trigger().purge_log(upto).await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            Ok::<_, ControlPlaneError>(store.current_snapshot_meta())
        })?
    }

    /// Returns persisted per-scope [`QuotaLimits`] from the replicated state machine.
    pub fn scope_quotas(&self) -> BTreeMap<ScopeId, QuotaLimits> {
        self.store
            .catalog_snapshot()
            .scope_quotas
            .into_iter()
            .map(|(sid, q)| (ScopeId(sid), QuotaLimits::from(q)))
            .collect()
    }

    /// Renames `old_key -> new_key` in O(1) inside `ScopeDirectory` via Raft consensus.
    pub fn rename_route_key(
        &self,
        old_key: &RouteKey,
        new_key: &RouteKey,
    ) -> Result<ScopeId, ControlPlaneError> {
        match self.propose(CpRequest::RenameRouteKey {
            old_key: old_key.as_str().to_owned(),
            new_key: new_key.as_str().to_owned(),
        })? {
            CpResponse::ScopeAllocated { scope_id, .. } => Ok(ScopeId(scope_id)),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected rename response: {other:?}"
            ))),
        }
    }

    /// D5 Step 1: Registers whole-tablet `Learner` migration intent in `openraft`.
    pub fn register_migration(
        &self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        source_node: NodeId,
        target_node: NodeId,
        snapshot_cut_seq: TabletSeq,
    ) -> Result<(Epoch, u64), ControlPlaneError> {
        let catalog = self.store.catalog_snapshot();
        if let Some(t) = catalog.tablets.get(&(scope_group.0, tablet_id.0)) {
            let vol = self.volatile.lock();
            let p_wm = vol
                .watermarks
                .get(&(scope_group, tablet_id, NodeId(t.primary)))
                .copied()
                .unwrap_or(0);
            let s_wm = t
                .secondary
                .and_then(|s| {
                    vol.watermarks
                        .get(&(scope_group, tablet_id, NodeId(s)))
                        .copied()
                })
                .unwrap_or(0);
            let min_cut = t.committed_seq.max(p_wm).max(s_wm);
            if snapshot_cut_seq.0 < min_cut {
                return Err(ControlPlaneError::InvalidMutation(format!(
                    "snapshot_cut_seq {} must be >= required cut {min_cut}",
                    snapshot_cut_seq.0
                )));
            }
        }
        match self.propose(CpRequest::RegisterMigration {
            scope_group: scope_group.0,
            tablet_id: tablet_id.0,
            source_node: source_node.0,
            target_node: target_node.0,
            snapshot_cut_seq: snapshot_cut_seq.0,
        })? {
            CpResponse::EpochTransition {
                epoch,
                catalog_version,
            } => Ok((Epoch(epoch), catalog_version)),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected register_migration response: {other:?}"
            ))),
        }
    }

    /// D5 Step 4: Planned migration epoch cutover.
    ///
    /// Succeeds immediately once this leader has recorded the outgoing Primary's revocation ack
    /// for the start epoch, or if migrating a Secondary. Without that ack, a Primary move waits
    /// out the D3 post-election silence window (`SilenceWindowActive`), because a new leader has
    /// no record of grants issued by its predecessor, and then the lease hold bound
    /// (`OldPrimaryLeaseActive`).
    pub fn cutover_migration(
        &self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        expected_start_epoch: Epoch,
        cutover_seq: TabletSeq,
        now_mono: MonoInstant,
    ) -> Result<(Epoch, u64), ControlPlaneError> {
        let term = self.epoch_write_term(now_mono)?;
        let catalog = self.store.catalog_snapshot();
        let Some(t) = catalog.tablets.get(&(scope_group.0, tablet_id.0)) else {
            return Err(ControlPlaneError::InvalidMutation(format!(
                "unknown tablet ({scope_group:?}, {tablet_id:?})"
            )));
        };
        let Some(mig) = t.active_migration else {
            return Err(ControlPlaneError::InvalidMutation(
                "no active migration on tablet".into(),
            ));
        };
        let CpMigrationPhase::LearnerCatchingUp { snapshot_cut_seq } = mig.phase else {
            return Err(ControlPlaneError::InvalidMutation(
                "migration is not in LearnerCatchingUp phase".into(),
            ));
        };
        {
            let vol = self.volatile.lock();
            let p_wm = vol
                .watermarks
                .get(&(scope_group, tablet_id, NodeId(t.primary)))
                .copied()
                .unwrap_or(0);
            let s_wm = t
                .secondary
                .and_then(|s| {
                    vol.watermarks
                        .get(&(scope_group, tablet_id, NodeId(s)))
                        .copied()
                })
                .unwrap_or(0);
            let min_cut = snapshot_cut_seq.max(t.committed_seq).max(p_wm).max(s_wm);
            if cutover_seq.0 < min_cut {
                return Err(ControlPlaneError::InvalidMutation(format!(
                    "cutover_seq {} must be >= required cut {min_cut}",
                    cutover_seq.0
                )));
            }
        }

        // Check planned lease revocation / natural expiry if migrating Primary:
        let attempt = {
            let mut vol = self.volatile.lock();
            if mig.migrating_primary {
                let lease = vol.primary_leases.get(&tablet_id).filter(|le| {
                    le.holder == NodeId(mig.source_node) && le.epoch == expected_start_epoch
                });
                // Revocation survives re-election as a ban on renewal. A prior
                // term's acknowledgment cannot bypass this term's silence.
                let revoked = lease.is_some_and(|le| {
                    le.revoked_at_mono.is_some()
                        && !vol
                            .wait_for_expiry
                            .contains(&(tablet_id, le.holder, le.epoch))
                });
                if !revoked {
                    let silence_rem = vol.silence_remaining_ns(now_mono);
                    if silence_rem > 0 {
                        return Err(ControlPlaneError::SilenceWindowActive {
                            remaining_ns: silence_rem,
                        });
                    }
                    if let Some(le) = lease {
                        let hold_bound = self.lease_timing.planned_switch_lease_wait_ns();
                        if now_mono.0 < le.last_grant_mono.0.saturating_add(hold_bound) {
                            return Err(ControlPlaneError::OldPrimaryLeaseActive {
                                tablet_id,
                                holder: le.holder,
                            });
                        }
                    }
                }
            }
            vol.reserve_transfers(
                term,
                mig.migrating_primary
                    .then_some((scope_group, (tablet_id, NodeId(t.primary), Epoch(t.epoch)))),
            )?
        };
        let next_epoch = t.allocated_epoch.saturating_add(1);
        let resp = self.propose_epoch(
            term,
            &attempt,
            CpRequest::CutoverMigration {
                scope_group: scope_group.0,
                tablet_id: tablet_id.0,
                expected_start_epoch: expected_start_epoch.0,
                new_epoch: next_epoch,
                cutover_seq: cutover_seq.0,
            },
        )?;

        match resp {
            CpResponse::EpochTransition {
                epoch,
                catalog_version,
            } => {
                // Seed immediate primary lease for newly cut-over Primary at `now_mono`.
                let new_primary = if mig.migrating_primary {
                    NodeId(mig.target_node)
                } else {
                    NodeId(mig.companion_node)
                };
                let mut vol = self.volatile.lock();
                let state = self.store.inner.read();
                vol.seed_primary(
                    term,
                    state.catalog.tablets.get(&(scope_group.0, tablet_id.0)),
                    new_primary,
                    Epoch(epoch),
                    now_mono,
                );
                Ok((Epoch(epoch), catalog_version))
            }
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected cutover_migration response: {other:?}"
            ))),
        }
    }

    /// D5 Step 5: Verifies dual-replica logical coverage in `openraft` and releases `source_node`.
    pub fn complete_migration_reclaim(
        &self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        source_node: NodeId,
    ) -> Result<u64, ControlPlaneError> {
        match self.propose(CpRequest::CompleteMigrationReclaim {
            scope_group: scope_group.0,
            tablet_id: tablet_id.0,
            source_node: source_node.0,
        })? {
            CpResponse::CatalogVersion(v) => Ok(v),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected complete_migration_reclaim response: {other:?}"
            ))),
        }
    }

    /// Unplanned failover or secondary replacement: strictly enforces BOTH the D3 post-election
    /// bidirectional crystal-drift silence window (`SilenceWindowActive`) AND the outgoing
    /// primary's monotonic read-lease upper bound (`OldPrimaryLeaseActive`).
    #[allow(clippy::too_many_arguments)]
    pub fn failover_tablet_unplanned(
        &self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        new_primary: NodeId,
        new_secondary: Option<NodeId>,
        backfill_cut_seq: TabletSeq,
        backfill_time_range: Option<TimeRange>,
        donor_node: Option<NodeId>,
        retain_old_donor: Option<CpRetainedDonor>,
        now_mono: MonoInstant,
    ) -> Result<(Epoch, u64), ControlPlaneError> {
        let term = self.epoch_write_term(now_mono)?;
        let catalog = self.store.catalog_snapshot();
        let Some(t) = catalog.tablets.get(&(scope_group.0, tablet_id.0)) else {
            return Err(ControlPlaneError::InvalidMutation(format!(
                "unknown tablet ({scope_group:?}, {tablet_id:?})"
            )));
        };

        let changing_primary = new_primary.0 != t.primary;
        let attempt = {
            let mut vol = self.volatile.lock();
            let silence_rem = vol.silence_remaining_ns(now_mono);
            if silence_rem > 0 {
                return Err(ControlPlaneError::SilenceWindowActive {
                    remaining_ns: silence_rem,
                });
            }
            if new_secondary.is_some() {
                let p_wm = vol
                    .watermarks
                    .get(&(scope_group, tablet_id, NodeId(t.primary)))
                    .copied()
                    .unwrap_or(0);
                let s_wm = t
                    .secondary
                    .and_then(|s| {
                        vol.watermarks
                            .get(&(scope_group, tablet_id, NodeId(s)))
                            .copied()
                    })
                    .unwrap_or(0);
                let min_cut = t.committed_seq.max(p_wm).max(s_wm);
                if backfill_cut_seq.0 < min_cut {
                    return Err(ControlPlaneError::InvalidMutation(format!(
                        "backfill_cut_seq {} must be >= required cut {min_cut}",
                        backfill_cut_seq.0
                    )));
                }
            }
            if changing_primary {
                if let Some(le) = vol.primary_leases.get(&tablet_id) {
                    if le.holder == NodeId(t.primary)
                        && (le.revoked_at_mono.is_none()
                            || vol
                                .wait_for_expiry
                                .contains(&(tablet_id, le.holder, le.epoch)))
                    {
                        let hold_bound = self.lease_timing.planned_switch_lease_wait_ns();
                        if now_mono.0 < le.last_grant_mono.0.saturating_add(hold_bound) {
                            return Err(ControlPlaneError::OldPrimaryLeaseActive {
                                tablet_id,
                                holder: le.holder,
                            });
                        }
                    }
                }
            }
            t.validate_failover_members(
                new_primary.0,
                new_secondary.map(|n| n.0),
                backfill_cut_seq.0,
            )
            .map_err(ControlPlaneError::InvalidMutation)?;
            vol.reserve_transfers(
                term,
                changing_primary
                    .then_some((scope_group, (tablet_id, NodeId(t.primary), Epoch(t.epoch)))),
            )?
        };
        let next_epoch = t.allocated_epoch.saturating_add(1);
        let resp = self.propose_epoch(
            term,
            &attempt,
            CpRequest::FailoverTablet {
                scope_group: scope_group.0,
                tablet_id: tablet_id.0,
                new_epoch: next_epoch,
                new_primary: new_primary.0,
                new_secondary: new_secondary.map(|n| n.0),
                backfill_cut_seq: backfill_cut_seq.0,
                backfill_time_range: backfill_time_range.map(|r| (r.min_ts, r.max_ts)),
                donor_node: donor_node.map(|n| n.0),
                retain_old_donor,
            },
        )?;

        match resp {
            CpResponse::EpochTransition {
                epoch,
                catalog_version,
            } => {
                let mut vol = self.volatile.lock();
                let state = self.store.inner.read();
                vol.seed_primary(
                    term,
                    state.catalog.tablets.get(&(scope_group.0, tablet_id.0)),
                    new_primary,
                    Epoch(epoch),
                    now_mono,
                );
                Ok((Epoch(epoch), catalog_version))
            }
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected failover_tablet response: {other:?}"
            ))),
        }
    }

    pub fn retire_retained_donor(
        &self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        donor_node: NodeId,
    ) -> Result<u64, ControlPlaneError> {
        match self.propose(CpRequest::RetireRetainedDonor {
            scope_group: scope_group.0,
            tablet_id: tablet_id.0,
            donor_node: donor_node.0,
        })? {
            CpResponse::CatalogVersion(v) => Ok(v),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected retire_retained_donor response: {other:?}"
            ))),
        }
    }

    pub fn record_coverage_milestone_for_replica(
        &self,
        replica_node: NodeId,
        milestone: CoverageMilestone,
    ) -> Result<u64, ControlPlaneError> {
        match self.propose(CpRequest::RecordCoverageMilestone(
            SerCoverageMilestone::from_contract(Some(replica_node), &milestone),
        ))? {
            CpResponse::CatalogVersion(v) => Ok(v),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected coverage milestone response: {other:?}"
            ))),
        }
    }

    /// Checks in Leader memory (0 Raft entries, without extending the D3 read lease) whether
    /// `node_id` is still the active, healthy, unrevoked Primary for `(scope_group, tablet_id, epoch)`.
    /// Returns `None` if this voter is not currently a quorum-backed Leader.
    pub fn check_active_primary_for_write(
        &self,
        node_id: NodeId,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        epoch: Epoch,
        now_mono: MonoInstant,
    ) -> Option<bool> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return None;
        }
        let (quorum_valid, term, _) = self.refresh_quorum_contact(now_mono);
        let vol = self.volatile.lock();
        if !quorum_valid || vol.observed_leader_term != term {
            return None;
        }
        let catalog = self.store.catalog_snapshot();
        if !catalog
            .storage_nodes
            .get(&node_id.0)
            .copied()
            .unwrap_or(true)
        {
            return Some(false);
        }
        let Some(t) = catalog.tablets.get(&(scope_group.0, tablet_id.0)) else {
            return Some(false);
        };
        if t.primary != node_id.0 || t.epoch != epoch.0 || t.epoch != t.allocated_epoch {
            return Some(false);
        }
        let already_revoked = vol.primary_leases.get(&tablet_id).is_some_and(|cur| {
            cur.holder == node_id && cur.epoch == epoch && cur.revoked_at_mono.is_some()
        });
        Some(!already_revoked && !vol.transfers.contains_key(&(tablet_id, node_id, epoch)))
    }

    pub fn verify_active_primary_for_write(
        &self,
        node_id: NodeId,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        epoch: Epoch,
        now_mono: MonoInstant,
    ) -> bool {
        self.check_active_primary_for_write(node_id, scope_group, tablet_id, epoch, now_mono)
            .unwrap_or(false)
    }

    fn ensure_route_key_with_k(
        &self,
        route_key: &RouteKey,
        shared_k: Option<u16>,
    ) -> Result<ScopeId, ControlPlaneError> {
        if route_key.as_str() == hourwing_router::RESERVED_PLATFORM_KEY {
            return Ok(ScopeId::PLATFORM);
        }
        // Fast path: already committed in state machine -> 0 Raft log entries!
        if let Some(&sid) = self
            .store
            .catalog_snapshot()
            .route_key_to_scope
            .get(route_key.as_str())
        {
            return Ok(ScopeId(sid));
        }

        match self.propose(CpRequest::EnsureRouteKey {
            route_key: route_key.as_str().to_owned(),
            shared_k,
        })? {
            CpResponse::ScopeAllocated { scope_id, .. } => Ok(ScopeId(scope_id)),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected EnsureRouteKey response: {other:?}"
            ))),
        }
    }
}

impl ControlPlaneService for OpenRaftVoterHandle {
    fn routing_snapshot(
        &self,
        now_mono: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let (catalog, overlay) = self.routing_state(now_mono)?;
        Ok(Arc::new(catalog.build_routing_snapshot(&overlay)?))
    }

    fn ensure_route_key(&self, route_key: &RouteKey) -> Result<ScopeId, ControlPlaneError> {
        self.ensure_route_key_with_k(route_key, None)
    }

    fn set_node_membership(
        &self,
        node_id: NodeId,
        healthy: bool,
    ) -> Result<u64, ControlPlaneError> {
        match self.propose(CpRequest::SetNodeMembership {
            node_id: node_id.0,
            healthy,
        })? {
            CpResponse::CatalogVersion(v) => Ok(v),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected SetNodeMembership response: {other:?}"
            ))),
        }
    }

    fn set_scope_quota(
        &self,
        scope_id: ScopeId,
        limits: QuotaLimits,
    ) -> Result<u64, ControlPlaneError> {
        match self.propose(CpRequest::SetScopeQuota {
            scope_id: scope_id.0,
            limits: limits.into(),
        })? {
            CpResponse::CatalogVersion(v) => Ok(v),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected SetScopeQuota response: {other:?}"
            ))),
        }
    }

    fn promote_scope_to_dedicated(
        &self,
        scope_id: ScopeId,
        dedicated_group: ScopeGroupId,
        switch_ts_ms: i64,
        dedicated_tablets: Vec<InitialTabletSpec>,
    ) -> Result<u64, ControlPlaneError> {
        let ser_specs = dedicated_tablets.iter().map(SerTabletSpec::from).collect();
        match self.propose(CpRequest::PromoteScopeToDedicated {
            scope_id: scope_id.0,
            dedicated_group: dedicated_group.0,
            switch_ts_ms,
            dedicated_tablets: ser_specs,
        })? {
            CpResponse::CatalogVersion(v) => Ok(v),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected PromoteScopeToDedicated response: {other:?}"
            ))),
        }
    }

    fn record_coverage_milestone(
        &self,
        milestone: CoverageMilestone,
    ) -> Result<u64, ControlPlaneError> {
        match self.propose(CpRequest::RecordCoverageMilestone(
            SerCoverageMilestone::from_contract(None, &milestone),
        ))? {
            CpResponse::CatalogVersion(v) => Ok(v),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected RecordCoverageMilestone response: {other:?}"
            ))),
        }
    }

    fn process_heartbeat_in_memory(
        &self,
        node_id: NodeId,
        _sent_mono: MonoInstant,
        received_mono: MonoInstant,
        committed_watermarks: &[ReplicaWatermark],
    ) -> Result<HeartbeatLeaseGrant, ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: metrics.current_leader.map(NodeId),
            });
        }

        // Renewing keeps the current holder at the current epoch, so it needs no silence, as in
        // `RenewTabletLeaseFromCurrentCp`: an earlier leader changed an epoch only after every
        // lease of the older epoch had ended, so its live grants can name only the same holder.
        // The silence window keeps guarding every epoch change.
        let (quorum_valid, term, _) = self.refresh_quorum_contact(received_mono);
        if term != metrics.current_term {
            return Err(ControlPlaneError::NotLeader { leader_hint: None });
        }
        let mut vol = self.volatile.lock();
        let (quorum_valid, catalog) = self.accept_heartbeat(
            &mut vol,
            term,
            quorum_valid,
            node_id,
            received_mono,
            committed_watermarks,
        )?;

        let mut granted_tablets = Vec::new();
        let node_healthy = catalog
            .storage_nodes
            .get(&node_id.0)
            .copied()
            .unwrap_or(true);
        if quorum_valid && node_healthy {
            for t in catalog.tablets.values() {
                if t.primary == node_id.0 && t.epoch == t.allocated_epoch {
                    let sg = ScopeGroupId(t.scope_group);
                    let tid = TabletId(t.tablet_id);
                    let ep = Epoch(t.epoch);
                    if vol.renew_primary_lease(tid, node_id, ep, received_mono) {
                        granted_tablets.push((sg, tid, ep));
                    }
                }
            }
        }

        let granted_local_lease_ns = if quorum_valid && node_healthy {
            self.lease_timing.effective_local_lease_ns()
        } else {
            0
        };

        Ok(HeartbeatLeaseGrant {
            leader_node: self.voter_id,
            raft_term: term,
            leader_quorum_valid: quorum_valid && node_healthy,
            granted_local_lease_ns,
            granted_tablets,
        })
    }

    fn confirm_lease_revoked(
        &self,
        node_id: NodeId,
        tablet_id: TabletId,
        epoch: Epoch,
        at_mono: MonoInstant,
    ) -> Result<(), ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: metrics.current_leader.map(NodeId),
            });
        }
        let mut vol = self.volatile.lock();
        vol.revoke_primary((tablet_id, node_id, epoch), at_mono, false);
        Ok(())
    }

    fn committed_raft_mutation_count(&self) -> u64 {
        self.store.committed_mutation_count()
    }
}

// ===========================================================================
// 3-Voter `OpenRaftCluster` & Leader-Routing `OpenRaftControlPlane` Facade
// ===========================================================================

/// Embedded 3-voter `openraft` consensus cluster (`NodeId(1)`, `NodeId(2)`, `NodeId(3)`).
pub struct OpenRaftCluster {
    voter_ids: Vec<NodeId>,
    voters: BTreeMap<NodeId, OpenRaftVoterHandle>,
    hub: InMemoryRaftNetworkHub,
    executor: Arc<DedicatedRaftExecutor>,
}

impl OpenRaftCluster {
    /// Bootstraps a 3-voter `openraft` cluster with per-voter injected [`Clock`]s and optional
    /// genesis tablet placements.
    pub fn bootstrap_three_voter(
        config: OpenRaftClusterConfig,
        clocks: BTreeMap<NodeId, Arc<dyn Clock>>,
        storage_nodes: &[NodeId],
        shared_shuffle_k: u16,
        initial_tablets: &[InitialTabletSpec],
    ) -> Result<Arc<Self>, ControlPlaneError> {
        config
            .lease_timing
            .validate()
            .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;

        let executor = Arc::new(DedicatedRaftExecutor::new()?);
        let hub = InMemoryRaftNetworkHub::new();
        let raw_voters = vec![1u64, 2u64, 3u64];

        let raft_cfg = Config {
            cluster_name: "hourwing-cp".to_string(),
            heartbeat_interval: config.raft_heartbeat_interval_ms,
            election_timeout_min: config.raft_election_timeout_min_ms,
            election_timeout_max: config.raft_election_timeout_max_ms,
            max_in_snapshot_log_to_keep: config.max_in_snapshot_log_to_keep,
            replication_lag_threshold: config.replication_lag_threshold,
            purge_batch_size: 1,
            enable_pre_vote: Some(true),
            ..Config::default()
        };
        let validated_cfg = Arc::new(
            raft_cfg
                .validate()
                .map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?,
        );

        let mut stores_map = BTreeMap::new();
        for &vid in &raw_voters {
            stores_map.insert(vid, CpRaftStore::with_versions(config.cluster_versions));
        }
        let all_stores = Arc::new(stores_map);
        let voter_clock = |vid: u64| -> Arc<dyn Clock> {
            clocks
                .get(&NodeId(vid))
                .cloned()
                .unwrap_or_else(|| Arc::new(SimClock::new(1_000_000_000)))
        };
        let mut contact_logs = BTreeMap::new();
        for &vid in &raw_voters {
            let log = Arc::new(election::ContactLog::new(
                voter_clock(vid),
                config.lease_timing,
            ));
            hub.register_contacts(vid, Arc::clone(&log));
            contact_logs.insert(vid, log);
        }

        let hub_clone = hub.clone();
        let all_stores_clone = Arc::clone(&all_stores);
        let cfg_clone = Arc::clone(&validated_cfg);
        let raw_voters_clone = raw_voters.clone();

        let rafts: BTreeMap<u64, CpRaft> = executor.run_sync(async move {
            let mut created = BTreeMap::new();
            for &vid in &raw_voters_clone {
                let Some(store) = all_stores_clone.get(&vid).cloned() else {
                    return Err(ControlPlaneError::Internal("missing CpRaftStore".into()));
                };
                let net = InMemoryRaftNodeNetwork {
                    from: vid,
                    hub: hub_clone.clone(),
                };
                let raft = Raft::new(vid, Arc::clone(&cfg_clone), net, store.clone(), store)
                    .await
                    .map_err(|e| ControlPlaneError::Internal(e.to_string()))?;
                hub_clone.register_peer(vid, raft.clone());
                created.insert(vid, raft);
            }

            let mut init_members = BTreeMap::new();
            for &vid in &raw_voters_clone {
                init_members.insert(
                    vid,
                    BasicNode {
                        addr: format!("inmem://cp-voter-{vid}"),
                    },
                );
            }
            if let Some(r1) = created.get(&1) {
                r1.initialize(init_members)
                    .await
                    .map_err(|e| ControlPlaneError::Internal(format!("raft initialize: {e}")))?;
            }

            // Wait for initial Leader election and replication across all 3 voters.
            let mut elected_leader = None;
            for _ in 0..120 {
                for (&vid, r) in &created {
                    if r.metrics().borrow_watched().state == ServerState::Leader {
                        elected_leader = Some(vid);
                        break;
                    }
                }
                if elected_leader.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            if elected_leader.is_none() {
                return Err(ControlPlaneError::QuorumUnavailable(
                    "initial 3-voter openraft election did not converge".into(),
                ));
            }
            Ok(created)
        })??;

        let mut voters = BTreeMap::new();
        let mut voter_ids = Vec::new();
        for &vid in &raw_voters {
            let nid = NodeId(vid);
            voter_ids.push(nid);
            let clock = voter_clock(vid);
            let Some(raft) = rafts.get(&vid).cloned() else {
                return Err(ControlPlaneError::Internal("missing raft instance".into()));
            };
            let Some(store) = all_stores.get(&vid).cloned() else {
                return Err(ControlPlaneError::Internal("missing store instance".into()));
            };
            let founding_peers: BTreeSet<u64> = if storage_nodes.is_empty() {
                raw_voters.iter().copied().collect()
            } else {
                storage_nodes.iter().map(|n| n.0).collect()
            };
            voters.insert(
                nid,
                OpenRaftVoterHandle {
                    voter_id: nid,
                    genesis_voters: raw_voters.clone(),
                    founding_peers,
                    metadata_reconcile_hook: Arc::new(RwLock::new(None)),
                    raft,
                    store,
                    quorum_source: QuorumSource::Simulation {
                        stores: Arc::clone(&all_stores),
                        hub: hub.clone(),
                    },
                    clock,
                    lease_timing: config.lease_timing,
                    quorum_lease_window_ns: config.lease_timing.t_election_timeout_ns,
                    volatile: Arc::new(Mutex::new(LeaderVolatileMemory::new())),
                    executor: Arc::clone(&executor),
                    contacts: Arc::clone(&contact_logs[&vid]),
                    presence: election::Presence::default(),
                    slow_disk: slow_disk::SlowDiskMonitor::default(),
                    disk_watermarks: disk_watermarks::DiskWatermarkMonitor::default(),
                    backup_admission: Arc::default(),
                    member_ops_gate: Arc::default(),
                    version_gate: Arc::default(),
                },
            );
        }

        let cluster = Arc::new(Self {
            voter_ids,
            voters,
            hub,
            executor,
        });

        if !storage_nodes.is_empty() || !initial_tablets.is_empty() {
            let leader = cluster.wait_for_leader(Duration::from_secs(3))?;
            let _ = leader.propose(CpRequest::BootstrapCluster {
                storage_nodes: storage_nodes.iter().map(|n| n.0).collect(),
                shared_shuffle_k,
                initial_tablets: initial_tablets.iter().map(SerTabletSpec::from).collect(),
            })?;
            cluster.wait_for_log_convergence(Duration::from_secs(3))?;
        }

        Ok(cluster)
    }

    /// Convenience constructor using a shared [`SimClock`] across all 3 `openraft` voters.
    pub fn bootstrap_with_sim_clock(
        clock: Arc<SimClock>,
        storage_nodes: &[NodeId],
        shared_shuffle_k: u16,
        initial_tablets: &[InitialTabletSpec],
    ) -> Result<Arc<Self>, ControlPlaneError> {
        let mut clocks: BTreeMap<NodeId, Arc<dyn Clock>> = BTreeMap::new();
        for vid in [NodeId(1), NodeId(2), NodeId(3)] {
            clocks.insert(vid, Arc::clone(&clock) as Arc<dyn Clock>);
        }
        Self::bootstrap_three_voter(
            OpenRaftClusterConfig::default(),
            clocks,
            storage_nodes,
            shared_shuffle_k,
            initial_tablets,
        )
    }

    #[inline]
    pub fn voter_ids(&self) -> &[NodeId] {
        &self.voter_ids
    }

    #[inline]
    pub fn network_hub(&self) -> &InMemoryRaftNetworkHub {
        &self.hub
    }

    pub fn voter(&self, node_id: NodeId) -> Result<&OpenRaftVoterHandle, ControlPlaneError> {
        self.voters.get(&node_id).ok_or_else(|| {
            ControlPlaneError::InvalidMutation(format!("unknown CP voter {node_id:?}"))
        })
    }

    /// Returns the currently active `openraft` Leader among non-isolated voters, if any.
    pub fn current_leader_handle(&self) -> Option<OpenRaftVoterHandle> {
        let mut best: Option<(u64, OpenRaftVoterHandle)> = None;
        for handle in self.voters.values() {
            let m = handle.raft_metrics();
            if m.state == ServerState::Leader
                && applied_by(m.last_applied, m.current_term, handle.voter_id)
            {
                let connected_peers = self
                    .voter_ids
                    .iter()
                    .filter(|&&other| {
                        !self.hub.is_link_blocked(handle.voter_id.0, other.0)
                            && !self.hub.is_link_blocked(other.0, handle.voter_id.0)
                    })
                    .count();
                if connected_peers >= 2
                    && best
                        .as_ref()
                        .is_none_or(|(prev_t, _)| m.current_term > *prev_t)
                {
                    best = Some((m.current_term, handle.clone()));
                }
            }
        }
        best.map(|(_, h)| h)
    }

    /// Waits up to `timeout` for a majority-connected `openraft` Leader to be elected.
    pub fn wait_for_leader(
        &self,
        timeout: Duration,
    ) -> Result<OpenRaftVoterHandle, ControlPlaneError> {
        let voters: Vec<OpenRaftVoterHandle> = self.voters.values().cloned().collect();
        let hub = self.hub.clone();
        self.executor.run_sync(async move {
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let mut best: Option<(u64, OpenRaftVoterHandle)> = None;
                for h in &voters {
                    let m = h.raft_metrics();
                    if m.state == ServerState::Leader
                        && applied_by(m.last_applied, m.current_term, h.voter_id)
                    {
                        let connected = voters
                            .iter()
                            .filter(|o| {
                                !hub.is_link_blocked(h.voter_id.0, o.voter_id.0)
                                    && !hub.is_link_blocked(o.voter_id.0, h.voter_id.0)
                            })
                            .count();
                        if connected >= 2
                            && best
                                .as_ref()
                                .is_none_or(|(prev_t, _)| m.current_term > *prev_t)
                        {
                            best = Some((m.current_term, h.clone()));
                        }
                    }
                }
                if let Some((_, leader)) = best {
                    let now = leader.clock.now();
                    let _ = leader.refresh_quorum_contact(now);
                    return Ok(leader);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(ControlPlaneError::QuorumUnavailable(
                        "timed out waiting for majority-connected openraft leader".into(),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })?
    }

    /// Triggers an immediate election on `candidate` and waits for a new Leader in `term > prev_term`.
    pub fn trigger_election_on(&self, candidate: NodeId) -> Result<(), ControlPlaneError> {
        let h = self.voter(candidate)?.clone();
        self.executor.run_sync(async move {
            h.raft
                .trigger()
                .elect(false)
                .await
                .map_err(|e| ControlPlaneError::Internal(e.to_string()))
        })?
    }

    /// Waits until all reachable (non-isolated) voters have applied the current Leader's `last_log_index`.
    pub fn wait_for_log_convergence(&self, timeout: Duration) -> Result<(), ControlPlaneError> {
        let leader = self.wait_for_leader(timeout)?;
        let target_idx = leader.raft_metrics().last_log_index;
        let voters: Vec<OpenRaftVoterHandle> = self.voters.values().cloned().collect();
        let hub = self.hub.clone();
        let leader_id = leader.voter_id.0;

        self.executor.run_sync(async move {
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let all_caught_up = voters.iter().all(|v| {
                    if hub.is_link_blocked(leader_id, v.voter_id.0)
                        || hub.is_link_blocked(v.voter_id.0, leader_id)
                    {
                        return true;
                    }
                    v.raft_metrics().last_applied.map(|l| l.index) >= target_idx
                });
                if all_caught_up {
                    return Ok(());
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(ControlPlaneError::QuorumUnavailable(
                        "timed out waiting for openraft follower log/snapshot convergence".into(),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })?
    }

    /// Cleanly shuts down all 3 `openraft` voter tasks.
    pub fn shutdown(&self) -> Result<(), ControlPlaneError> {
        let rafts: Vec<CpRaft> = self.voters.values().map(|v| v.raft.clone()).collect();
        self.executor.run_sync(async move {
            for r in rafts {
                let _ = r.shutdown().await;
            }
            Ok(())
        })?
    }
}

/// High-level cluster [`ControlPlaneService`] facade automatically routing calls to the active
/// majority-connected `openraft` Leader across elections.
#[derive(Clone)]
pub struct OpenRaftControlPlane {
    cluster: Arc<OpenRaftCluster>,
}

impl OpenRaftControlPlane {
    pub fn new(cluster: Arc<OpenRaftCluster>) -> Self {
        Self { cluster }
    }

    /// Bootstraps a self-contained 3-voter `OpenRaftControlPlane` ready for `StatelessRouter` and `runtime`.
    pub fn bootstrap_default(
        clock: Arc<dyn Clock>,
        storage_nodes: &[NodeId],
        shared_shuffle_k: u16,
        initial_tablets: &[InitialTabletSpec],
    ) -> Result<Self, ControlPlaneError> {
        let mut clocks = BTreeMap::new();
        for vid in [NodeId(1), NodeId(2), NodeId(3)] {
            clocks.insert(vid, Arc::clone(&clock));
        }
        let cluster = OpenRaftCluster::bootstrap_three_voter(
            OpenRaftClusterConfig::default(),
            clocks,
            storage_nodes,
            shared_shuffle_k,
            initial_tablets,
        )?;
        Ok(Self { cluster })
    }

    #[inline]
    pub fn cluster(&self) -> &Arc<OpenRaftCluster> {
        &self.cluster
    }

    pub fn active_leader(&self) -> Result<OpenRaftVoterHandle, ControlPlaneError> {
        self.cluster
            .current_leader_handle()
            .or_else(|| {
                self.cluster
                    .wait_for_leader(Duration::from_millis(800))
                    .ok()
            })
            .ok_or_else(|| {
                ControlPlaneError::QuorumUnavailable("no active openraft leader available".into())
            })
    }

    pub fn check_active_primary_for_write(
        &self,
        node_id: NodeId,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        epoch: Epoch,
        now_mono: MonoInstant,
    ) -> Option<bool> {
        let leader = self.cluster.current_leader_handle()?;
        leader.check_active_primary_for_write(node_id, scope_group, tablet_id, epoch, now_mono)
    }

    pub fn verify_active_primary_for_write(
        &self,
        node_id: NodeId,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        epoch: Epoch,
        now_mono: MonoInstant,
    ) -> bool {
        self.active_leader().is_ok_and(|leader| {
            leader.verify_active_primary_for_write(node_id, scope_group, tablet_id, epoch, now_mono)
        })
    }

    pub fn scope_quotas(&self) -> Result<BTreeMap<ScopeId, QuotaLimits>, ControlPlaneError> {
        Ok(self.active_leader()?.scope_quotas())
    }
}

impl ControlPlaneService for OpenRaftControlPlane {
    fn routing_snapshot(
        &self,
        now_mono: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        self.active_leader()?.routing_snapshot(now_mono)
    }

    fn ensure_route_key(&self, route_key: &RouteKey) -> Result<ScopeId, ControlPlaneError> {
        self.active_leader()?.ensure_route_key(route_key)
    }

    fn set_node_membership(
        &self,
        node_id: NodeId,
        healthy: bool,
    ) -> Result<u64, ControlPlaneError> {
        self.active_leader()?.set_node_membership(node_id, healthy)
    }

    fn set_scope_quota(
        &self,
        scope_id: ScopeId,
        limits: QuotaLimits,
    ) -> Result<u64, ControlPlaneError> {
        self.active_leader()?.set_scope_quota(scope_id, limits)
    }

    fn promote_scope_to_dedicated(
        &self,
        scope_id: ScopeId,
        dedicated_group: ScopeGroupId,
        switch_ts_ms: i64,
        dedicated_tablets: Vec<InitialTabletSpec>,
    ) -> Result<u64, ControlPlaneError> {
        self.active_leader()?.promote_scope_to_dedicated(
            scope_id,
            dedicated_group,
            switch_ts_ms,
            dedicated_tablets,
        )
    }

    fn record_coverage_milestone(
        &self,
        milestone: CoverageMilestone,
    ) -> Result<u64, ControlPlaneError> {
        self.active_leader()?.record_coverage_milestone(milestone)
    }

    fn process_heartbeat_in_memory(
        &self,
        node_id: NodeId,
        sent_mono: MonoInstant,
        received_mono: MonoInstant,
        committed_watermarks: &[ReplicaWatermark],
    ) -> Result<HeartbeatLeaseGrant, ControlPlaneError> {
        // A storage node announces itself to every voter it can reach, as product nodes do.
        let hub = self.cluster.network_hub();
        for (&voter, handle) in &self.cluster.voters {
            if !hub.is_link_blocked(node_id.0, voter.0) {
                handle.record_presence(node_id);
            }
        }
        self.active_leader()?.process_heartbeat_in_memory(
            node_id,
            sent_mono,
            received_mono,
            committed_watermarks,
        )
    }

    fn confirm_lease_revoked(
        &self,
        node_id: NodeId,
        tablet_id: TabletId,
        epoch: Epoch,
        at_mono: MonoInstant,
    ) -> Result<(), ControlPlaneError> {
        self.active_leader()?
            .confirm_lease_revoked(node_id, tablet_id, epoch, at_mono)
    }

    fn committed_raft_mutation_count(&self) -> u64 {
        self.active_leader()
            .map_or(0, |l| l.committed_raft_mutation_count())
    }
}

#[cfg(test)]
mod quorum_contact_tests {
    use super::*;

    #[test]
    fn delayed_heartbeat_cannot_backdate_reported_contact() {
        check_delayed_heartbeat(true);
    }

    #[test]
    fn delayed_heartbeat_cannot_backdate_election_without_reports() {
        check_delayed_heartbeat(false);
    }

    fn check_delayed_heartbeat(with_reports: bool) {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let specs = crate::runtime::build_uniform_shared_specs(3, 1).unwrap();
        let cluster =
            OpenRaftCluster::bootstrap_with_sim_clock(clock.clone(), &nodes, 1, &specs).unwrap();
        let old = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        let old_term = old.current_term();
        let timing = old.lease_timing;
        let received = clock.now();
        let no_reports = Arc::new(election::ContactLog::new(clock.clone(), timing));

        // The request stalls before taking the lock. The old leader contacts both
        // followers much later, shortly before they elect a successor.
        let window = timing.contact_silence_duration_ns(old.quorum_lease_window_ns);
        let last = clock.advance_ns(window + 1);
        assert!(old.refresh_quorum_contact(last).0);
        let elected = clock.advance_ms(100);
        cluster.network_hub().isolate_node(old.voter_id().0);
        let mut leader = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        assert!(leader.current_term() > old_term);

        // wait_for_leader primes volatile state. Replay this first observation
        // on a private handle with the same Raft vote, clock and applied prefix.
        leader.volatile = Arc::new(Mutex::new(LeaderVolatileMemory::new()));
        let expected = if with_reports {
            window - timing.drift_deflated_ns(elected.0 - last.0)
        } else {
            leader.contacts = no_reports;
            window
        };
        let grant = leader
            .process_heartbeat_in_memory(NodeId(1), received, received, &[])
            .unwrap();
        assert!(grant.leader_quorum_valid);
        let failover = || {
            leader.failover_tablet_unplanned(
                ScopeGroupId::SHARED,
                TabletId(1),
                NodeId(2),
                Some(NodeId(3)),
                TabletSeq::ZERO,
                None,
                None,
                None,
                clock.now(),
            )
        };
        let result = failover();
        assert!(
            matches!(result, Err(ControlPlaneError::SilenceWindowActive { remaining_ns }) if remaining_ns == expected),
            "expected {expected} ns of silence, got {result:?}"
        );
        {
            let vol = leader.volatile.lock();
            assert_eq!(vol.elected_at, elected);
            assert_eq!(vol.primary_leases[&TabletId(1)].last_grant_mono, received);
        }
        clock.advance_ns(expected - 1);
        assert_eq!(leader.silence_window_remaining_ns(clock.now()), 1);
        clock.advance_ns(1);
        assert_eq!(failover().unwrap().0, Epoch(2));
        cluster.shutdown().unwrap();
    }

    #[test]
    fn delayed_refresh_cannot_reuse_expired_quorum_acks() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let cluster =
            OpenRaftCluster::bootstrap_with_sim_clock(clock.clone(), &[], 1, &[]).unwrap();
        let mut leader = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        let received = clock.now();
        assert!(leader.refresh_quorum_contact(received).0);
        // Keep the cached ACKs but supply no new ones, without racing a real election.
        leader.quorum_source = QuorumSource::Socket(socket::QuorumContacts::default());
        clock.advance_ns(leader.quorum_lease_budget_ns());
        assert!(leader.refresh_quorum_contact(received).0);
        clock.advance_ns(1);
        assert!(!leader.refresh_quorum_contact(received).0);
        let err = leader.require_leader_with_quorum(clock.now()).expect_err(
            "expired check-quorum majority contact must fail closed with QuorumUnavailable",
        );
        assert!(
            matches!(err, ControlPlaneError::QuorumUnavailable(ref msg) if msg.contains("lost check-quorum majority contact")),
            "expected lost check-quorum majority contact error, got {err:?}"
        );
        cluster.shutdown().unwrap();
    }

    #[test]
    fn routing_probe_and_rebuild_reject_expired_contacts_even_after_apply() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let cluster =
            OpenRaftCluster::bootstrap_with_sim_clock(clock.clone(), &[], 1, &[]).unwrap();
        let mut leader = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        let received = clock.now();
        assert!(leader.refresh_quorum_contact(received).0);
        leader.quorum_source = QuorumSource::Socket(socket::QuorumContacts::default());
        clock.advance_ns(leader.quorum_lease_budget_ns());
        assert!(leader.leader_routing_probe(received).is_ok());
        assert!(leader.routing_state_with_deadline(received).is_ok());

        clock.advance_ns(1);
        let (applied, fresh, _, _) = leader.refresh_quorum_contact_detail(received, None);
        assert!(applied && !fresh);
        for result in [
            leader.leader_routing_probe(received).map(|_| ()),
            leader.routing_state_with_deadline(received).map(|_| ()),
        ] {
            assert!(matches!(
                result,
                Err(ControlPlaneError::QuorumUnavailable(msg))
                    if msg == "routing requires a current majority"
            ));
        }
        cluster.shutdown().unwrap();
    }

    fn report(epoch: u64, committed: u64) -> ReplicaWatermark {
        ReplicaWatermark {
            group: ScopeGroupId::SHARED,
            tablet: TabletId(1),
            epoch: Epoch(epoch),
            committed,
        }
    }

    #[test]
    fn grant_rechecks_ack_age_after_refresh_but_keeps_same_term_reports() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let cluster =
            OpenRaftCluster::bootstrap_with_sim_clock(clock.clone(), &[], 1, &[]).unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        let node = NodeId(1);
        let received = clock.now();
        let (ok, term, _) = leader.refresh_quorum_contact(received);
        assert!(ok);
        // Two requests passed the first check. Resume one exactly at the
        // inclusive deadline, the other one nanosecond later.
        clock.advance_ns(leader.quorum_lease_budget_ns());
        let mut vol = leader.volatile.lock();
        assert!(
            leader
                .accept_heartbeat(&mut vol, term, ok, node, received, &[])
                .unwrap()
                .0
        );
        clock.advance_ns(1);
        assert!(
            !leader
                .accept_heartbeat(&mut vol, term, ok, node, received, &[report(2, 7)])
                .unwrap()
                .0
        );
        assert_eq!(leader.vote_report(term + 1), 1);
        assert_eq!(vol.installed[&(TabletId(1), node)], Epoch(2));
        assert_eq!(vol.heartbeat_seen_mono[&node], received);
        drop(vol);
        cluster.shutdown().unwrap();
    }

    #[test]
    fn disk_failure_between_heartbeat_observation_and_contact_blocks_a_grant() {
        struct FailAtGrant {
            now: MonoInstant,
            disk: Arc<socket::RaftDisk>,
        }
        impl Clock for FailAtGrant {
            fn now(&self) -> MonoInstant {
                self.disk
                    .persist(&CpStoreInner::default(), None)
                    .unwrap_err();
                self.now
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let disk = socket::RaftDisk::open_store(
            dir.path().join("raft-state.json"),
            false,
            cluster_versions(),
        )
        .unwrap()
        .disk
        .unwrap();
        // Make the next persist fail without touching the running cluster.
        dir.close().unwrap();
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let cluster =
            OpenRaftCluster::bootstrap_with_sim_clock(clock.clone(), &[], 1, &[]).unwrap();
        let mut leader = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        let now = clock.now();
        let (ok, term, _) = leader.refresh_quorum_contact(now);
        assert!(ok);
        leader.store.disk = Some(disk.clone());
        leader.clock = Arc::new(FailAtGrant {
            now,
            disk: disk.clone(),
        });
        assert!(!disk.is_failed());
        let mut vol = leader.volatile.lock();
        let (granted, _) = leader
            .accept_heartbeat(&mut vol, term, ok, NodeId(1), now, &[])
            .unwrap();
        assert!(disk.is_failed());
        assert!(!granted);
        drop(vol);
        cluster.shutdown().unwrap();
    }

    #[test]
    fn old_leader_completion_cannot_write_into_the_next_term() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let cluster =
            OpenRaftCluster::bootstrap_with_sim_clock(clock.clone(), &[], 1, &[]).unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        let node = NodeId(2);
        let now = clock.now();
        let (ok, term, _) = leader.refresh_quorum_contact(now);
        assert!(ok);
        let mut vol = leader.volatile.lock();
        // The durable vote can change before metrics and volatile notice.
        let mut lost = leader.clone();
        let mut state = leader.store.inner.read().clone();
        state.vote = None;
        lost.store.inner = Arc::new(RwLock::new(state));
        assert!(matches!(
            lost.accept_heartbeat(&mut vol, term, ok, node, now, &[report(1, 99)]),
            Err(ControlPlaneError::NotLeader { .. })
        ));
        assert!(!vol.heartbeat_seen_mono.contains_key(&node));

        vol.begin_leader_term(term + 1, now, &leader.presence);
        vol.observe_heartbeat(node, now, &[report(2, 7)]);
        let generation = vol.generation;
        assert!(matches!(
            leader.accept_heartbeat(&mut vol, term, ok, node, now, &[report(1, 99)]),
            Err(ControlPlaneError::NotLeader { .. })
        ));
        assert_eq!(vol.generation, generation);
        assert_eq!(vol.installed[&(TabletId(1), node)], Epoch(2));
        assert_eq!(
            vol.watermarks[&(ScopeGroupId::SHARED, TabletId(1), node)],
            7
        );
        assert!(!leader.presence.snapshot().contains_key(&node));
        drop(vol);
        cluster.shutdown().unwrap();
    }

    #[test]
    fn reordered_reports_keep_the_newest_installation_and_highest_commit() {
        let mut vol = LeaderVolatileMemory::new();
        let node = NodeId(1);
        vol.observe_heartbeat(node, MonoInstant(2), &[report(2, 7)]);
        vol.observe_heartbeat(node, MonoInstant(1), &[report(1, 8)]);
        assert_eq!(vol.installed[&(TabletId(1), node)], Epoch(2));
        assert_eq!(vol.heartbeat_seen_mono[&node], MonoInstant(2));
        assert_eq!(
            vol.watermarks[&(ScopeGroupId::SHARED, TabletId(1), node)],
            8
        );
        // Ordered calls can share a simulation clock tick.
        vol.observe_heartbeat(node, MonoInstant(2), &[report(3, 6)]);
        assert_eq!(vol.installed[&(TabletId(1), node)], Epoch(3));
    }

    #[test]
    fn pre_vote_blocks_term_inflation_from_isolated_follower_and_allows_real_failover() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let cluster =
            OpenRaftCluster::bootstrap_with_sim_clock(clock.clone(), &[], 1, &[]).unwrap();
        let initial_leader = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        let leader_id = initial_leader.voter_id();
        let initial_term = initial_leader.current_term();
        cluster
            .wait_for_log_convergence(Duration::from_secs(4))
            .unwrap();

        // Pick a follower and isolate it past multiple election timeouts (~3x election_timeout_max).
        let follower_id = [NodeId(1), NodeId(2), NodeId(3)]
            .into_iter()
            .find(|&n| n != leader_id)
            .unwrap();
        cluster.network_hub().isolate_node(follower_id.0);
        std::thread::sleep(Duration::from_millis(900));

        let follower = cluster.voter(follower_id).unwrap();
        assert_eq!(
            follower.current_term(),
            initial_term,
            "isolated follower must not inflate its term when Pre-Vote cannot reach a quorum"
        );

        // Heal partition: original leader keeps leadership in the exact same term without disruption.
        cluster.network_hub().heal_all();
        cluster
            .wait_for_log_convergence(Duration::from_secs(4))
            .unwrap();
        std::thread::sleep(Duration::from_millis(350));
        let after_heal = cluster.wait_for_leader(Duration::from_secs(4)).unwrap();
        assert_eq!(after_heal.voter_id(), leader_id);
        assert_eq!(after_heal.current_term(), initial_term);
        assert_eq!(follower.current_term(), initial_term);

        // Isolating the real leader still lets the 2-voter majority elect a successor automatically via Pre-Vote.
        cluster.network_hub().isolate_node(leader_id.0);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let new_leader = loop {
            if let Some(cur) = cluster.current_leader_handle() {
                if cur.voter_id() != leader_id && cur.current_term() > initial_term {
                    break cur;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "2-voter majority did not elect a new leader under Pre-Vote"
            );
            std::thread::sleep(Duration::from_millis(25));
        };
        assert_ne!(new_leader.voter_id(), leader_id);
        assert!(new_leader.current_term() > initial_term);
        cluster.shutdown().unwrap();
    }

    #[test]
    fn proposal_admission_gate_drains_inflight_and_blocks_until_reopen() {
        let gate = Arc::new(ProposalAdmissionGate::default());
        let permit = gate.try_acquire().expect("initial permit");
        assert_eq!(gate.inflight(), 1);

        let g2 = Arc::clone(&gate);
        let closer = std::thread::spawn(move || {
            g2.close_and_drain("att-1", Instant::now() + Duration::from_secs(2))
        });
        std::thread::sleep(Duration::from_millis(20));
        // New proposals are blocked immediately while draining.
        assert!(gate.try_acquire().is_err());
        drop(permit);
        closer.join().unwrap().expect("close_and_drain succeeds");
        assert!(gate.is_closed_by("att-1"));
        assert!(!gate.is_closed_by("other"));
        assert!(gate.try_acquire().is_err());

        // Wrong owner cannot reopen; right owner reopens and allows proposals again.
        assert!(!gate.reopen("other"));
        assert!(gate.is_closed_by("att-1"));
        assert!(gate.reopen("att-1"));
        let p2 = gate.try_acquire().expect("permit after reopen");
        drop(p2);
    }

    #[test]
    fn backup_barrier_and_cut_point_k_match_across_voters_and_reject_uncommitted_tail() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let clocks = [1, 2, 3]
            .into_iter()
            .map(|id| (NodeId(id), clock.clone() as Arc<dyn Clock>))
            .collect();
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        let cluster = OpenRaftCluster::bootstrap_three_voter(
            OpenRaftClusterConfig::default(),
            clocks,
            &nodes,
            2,
            &specs,
        )
        .unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
        let (term, barrier_l) = leader
            .begin_backup_barrier("att-cut-k", Duration::from_secs(5))
            .expect("begin barrier");
        // Proposals are blocked while barrier is held.
        assert!(leader
            .propose(CpRequest::SetNodeDrain {
                node_id: 1,
                draining: true,
            })
            .is_err());

        let genesis_peers = BTreeMap::from([
            (1u64, "127.0.0.1:9001".to_owned()),
            (2u64, "127.0.0.1:9002".to_owned()),
            (3u64, "127.0.0.1:9003".to_owned()),
        ]);
        let mut inspections = Vec::new();
        for nid in nodes {
            let voter = cluster.voter(nid).unwrap();
            voter
                .wait_applied_log(barrier_l, Instant::now() + Duration::from_secs(3))
                .expect("follower catches up to barrier L");
            inspections.push(
                voter
                    .local_backup_inspection("cut-k-test", 4, &genesis_peers)
                    .expect("valid cut point K"),
            );
        }
        assert_eq!(inspections[0].cut_point, inspections[1].cut_point);
        assert_eq!(inspections[1].cut_point, inspections[2].cut_point);
        assert_eq!(
            inspections[0].cut_point_sha256,
            inspections[2].cut_point_sha256
        );
        assert_eq!(inspections[0].rf, 2);
        assert_eq!(inspections[0].expected_tablets.len(), 4);

        // Verify barrier holds and rejects uncommitted tail on synthetic copy.
        assert_eq!(
            leader
                .verify_backup_barrier("att-cut-k", term, barrier_l)
                .unwrap(),
            barrier_l
        );
        let mut dirty = leader.store().inner.read().clone();
        let next_idx = barrier_l.index + 1;
        dirty.log.insert(
            next_idx,
            CpEntry {
                log_id: CpLogId::new(barrier_l.leader_id, next_idx),
                payload: EntryPayload::Blank,
            },
        );
        assert!(
            inspect_cp_store_inner_for_backup(&dirty, "cut-k-test", 4, &genesis_peers).is_err(),
            "uncommitted Raft tail must be rejected"
        );

        assert!(leader.release_backup_barrier("att-cut-k"));
        cluster.shutdown().unwrap();
    }

    #[test]
    fn backup_inspection_clears_backfill_flag_after_catchup_and_rejects_inflight_backfill() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let clocks = [1, 2, 3]
            .into_iter()
            .map(|id| (NodeId(id), clock.clone() as Arc<dyn Clock>))
            .collect();
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        let cluster = OpenRaftCluster::bootstrap_three_voter(
            OpenRaftClusterConfig::default(),
            clocks,
            &nodes,
            2,
            &specs,
        )
        .unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
        let genesis_peers = BTreeMap::from([
            (1u64, "127.0.0.1:9001".to_owned()),
            (2u64, "127.0.0.1:9002".to_owned()),
            (3u64, "127.0.0.1:9003".to_owned()),
        ]);

        // Start a real backfill on tablet 1 (primary=1, interim secondary=3, donor=2).
        let (orig_primary, orig_secondary) = {
            let state = leader.store().inner.read();
            let t = &state.catalog.tablets[&(0, 1)];
            (t.primary, t.secondary.unwrap())
        };
        let spare = [1u64, 2, 3]
            .into_iter()
            .find(|&id| id != orig_primary && id != orig_secondary)
            .unwrap();
        let silence = leader.silence_window_remaining_ns(clock.now());
        if silence > 0 {
            clock.advance_ns(silence);
        }
        assert!(leader.refresh_quorum_contact(clock.now()).0);
        let (new_epoch, _) = leader
            .failover_tablet_unplanned(
                ScopeGroupId::SHARED,
                TabletId(1),
                NodeId(orig_primary),
                Some(NodeId(spare)),
                TabletSeq(5),
                None,
                Some(NodeId(orig_primary)),
                Some(CpRetainedDonor {
                    node_id: orig_secondary,
                    max_donatable_seq: 5,
                    covered_time_bounds: None,
                    is_migration_source: false,
                    from_seq: 1,
                }),
                clock.now(),
            )
            .unwrap();
        assert_eq!(new_epoch, Epoch(2));
        assert!(matches!(
            leader
                .propose(CpRequest::StartBackfill {
                    scope_group: 0,
                    tablet_id: 1,
                    epoch: 2,
                })
                .unwrap(),
            CpResponse::CatalogVersion(_)
        ));

        // Security control group: genuine in-flight unverified backfill MUST fail closed (503).
        {
            let mut inflight = leader.store().inner.read().clone();
            let rec = inflight.catalog.tablets.get_mut(&(0, 1)).unwrap();
            assert!(rec.backfill_started);
            assert!(!rec.secondary_is_verified_through_committed());
            // Clear retained_donors to isolate the active backfill check specifically.
            rec.retained_donors.clear();
            let err =
                inspect_cp_store_inner_for_backup(&inflight, "backfill-test", 4, &genesis_peers)
                    .expect_err("in-flight unverified backfill must reject online backup");
            assert!(
                err.contains("active backfill during online backup"),
                "unexpected error for in-flight backfill: {err}"
            );
        }

        // Complete primary & secondary coverage verification and retire donor (rolling-restart /
        // recovery catch-up).
        for replica in [orig_primary, spare] {
            assert!(matches!(
                leader
                    .propose(CpRequest::RecordCoverageMilestone(SerCoverageMilestone {
                        replica_node: Some(replica),
                        scope_group: 0,
                        tablet_id: 1,
                        epoch: 2,
                        committed_seq: 5,
                        remaining_pending_time_ranges: Vec::new(),
                        fully_caught_up: true,
                    }))
                    .unwrap(),
                CpResponse::CatalogVersion(_)
            ));
        }
        assert!(matches!(
            leader
                .propose(CpRequest::RetireRetainedDonor {
                    scope_group: 0,
                    tablet_id: 1,
                    donor_node: orig_secondary,
                })
                .unwrap(),
            CpResponse::CatalogVersion(_)
        ));

        // 1. After secondary catch-up, backfill_started must be cleared and backup must succeed.
        {
            let state = leader.store().inner.read();
            let rec = &state.catalog.tablets[&(0, 1)];
            assert!(rec.secondary_is_verified_through_committed());
            assert!(
                !rec.backfill_started,
                "backfill_started must clear once secondary is verified through committed_seq"
            );
        }
        leader
            .local_backup_inspection("backfill-test", 4, &genesis_peers)
            .expect("online backup inspection must succeed after backfill catch-up");

        // 2. Historical snapshot compatibility: an existing snapshot carrying stale
        // backfill_started=true on an already verified secondary must still allow online backup.
        {
            let mut legacy_dirty = leader.store().inner.read().clone();
            let rec = legacy_dirty.catalog.tablets.get_mut(&(0, 1)).unwrap();
            rec.backfill_started = true;
            assert!(rec.secondary_is_verified_through_committed());
            inspect_cp_store_inner_for_backup(&legacy_dirty, "backfill-test", 4, &genesis_peers)
                .expect("stale backfill_started on verified secondary must not block backup");
        }

        // 3. Expansion backfill: moving a tablet secondary onto joining node 4 sets
        // backfill_started=true, and RecordCoverageMilestone clears it once node 4 catches up.
        {
            let mut catalog = leader.store().inner.read().catalog.clone();
            let plan = StorageExpansion::placement(&catalog, 4, &BTreeMap::new());
            let exp_tid = *plan.secondaries.iter().next().unwrap();
            let (exp_primary, exp_old_sec, exp_epoch) = {
                let t = &catalog.tablets[&(0, exp_tid)];
                (t.primary, t.secondary.unwrap(), t.epoch)
            };
            assert!(matches!(
                catalog.apply_request(CpRequest::BeginExpansion {
                    version: catalog.catalog_version,
                    plan,
                }),
                CpResponse::CatalogVersion(_)
            ));
            assert!(matches!(
                catalog.apply_request(CpRequest::FailoverTablet {
                    scope_group: 0,
                    tablet_id: exp_tid,
                    new_epoch: exp_epoch + 1,
                    new_primary: exp_primary,
                    new_secondary: Some(4),
                    backfill_cut_seq: 9,
                    backfill_time_range: None,
                    donor_node: Some(exp_primary),
                    retain_old_donor: Some(CpRetainedDonor {
                        node_id: exp_old_sec,
                        max_donatable_seq: 9,
                        covered_time_bounds: None,
                        is_migration_source: false,
                        from_seq: 1,
                    }),
                }),
                CpResponse::EpochTransition { .. }
            ));
            {
                let t = &catalog.tablets[&(0, exp_tid)];
                assert!(t.backfill_started);
                assert!(!t.secondary_is_verified_through_committed());
            }
            for replica in [exp_primary, 4] {
                assert!(matches!(
                    catalog.apply_request(CpRequest::RecordCoverageMilestone(
                        SerCoverageMilestone {
                            replica_node: Some(replica),
                            scope_group: 0,
                            tablet_id: exp_tid,
                            epoch: exp_epoch + 1,
                            committed_seq: 9,
                            remaining_pending_time_ranges: Vec::new(),
                            fully_caught_up: true,
                        },
                    )),
                    CpResponse::CatalogVersion(_)
                ));
            }
            let t = &catalog.tablets[&(0, exp_tid)];
            assert!(t.secondary_is_verified_through_committed());
            assert!(
                !t.backfill_started,
                "expansion secondary backfill_started must clear after catch-up"
            );
        }

        cluster.shutdown().unwrap();
    }
}
