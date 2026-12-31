// SPDX-License-Identifier: Apache-2.0
//! Clean Control-Plane trait boundary (Decision D1) decoupling data-plane / router consumers
//! from the embedded `openraft` implementation.

use hourwing_router::{QuotaLimits, RouteKey, RoutingTableSnapshot};
use hourwing_tablet_contract::{
    CoverageMilestone, Epoch, MonoInstant, MonoMillis, NodeId, ScopeGroupId, ScopeId, SlotRange,
    TabletId,
};
use std::fmt;
use std::sync::Arc;

/// What a storage node reports for one local replica in each heartbeat: its committed sequence
/// and the epoch it has installed, which tells the leader that a new member is in place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReplicaWatermark {
    pub group: ScopeGroupId,
    pub tablet: TabletId,
    pub committed: u64,
    pub epoch: Epoch,
}

/// Isolated RouteKey used by Hourwing's built-in engine self-monitoring (`--self-monitoring`).
/// Stores internal node/cluster observability metrics in Hourwing's own TSDB without polluting
/// default or user tenant scopes.
pub const SELF_MONITORING_ROUTE_KEY: &str = "hourwing-internal";

/// Default emission cadence for built-in self-monitoring (`15s`).
pub const DEFAULT_SELF_MONITORING_INTERVAL_MS: u64 = 15_000;

/// Single-binary deployment role controlling compute/storage separation (`--role=all|gateway|storage`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeRole {
    /// Combined compute and storage node. Its ID determines the Raft role.
    #[default]
    All,
    /// Stateless HTTP ingress + PromQL coordinator + RouteKey router (zero disk, zero Raft voter).
    Gateway,
    /// Dedicated storage node serving peer RPC, admin, metrics and health endpoints.
    /// External client data requests receive HTTP 403.
    Storage,
}

impl NodeRole {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "gateway" => Ok(Self::Gateway),
            "storage" => Ok(Self::Storage),
            other => Err(format!(
                "invalid --role '{other}': expected one of all, gateway, storage"
            )),
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Gateway => "gateway",
            Self::Storage => "storage",
        }
    }

    #[inline]
    pub const fn accepts_client_data(self) -> bool {
        matches!(self, Self::All | Self::Gateway)
    }

    #[inline]
    pub const fn has_storage(self) -> bool {
        matches!(self, Self::All | Self::Storage)
    }
}

impl fmt::Display for NodeRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Runtime configuration for built-in self-monitoring emission into [`SELF_MONITORING_ROUTE_KEY`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SelfMonitoringConfig {
    pub enabled: bool,
    pub interval_ms: u64,
}

impl Default for SelfMonitoringConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_ms: DEFAULT_SELF_MONITORING_INTERVAL_MS,
        }
    }
}

/// Initial placement of one contiguous-slot tablet within a [`ScopeGroupId`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitialTabletSpec {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    pub epoch: Epoch,
    pub primary: NodeId,
    pub secondary: Option<NodeId>,
}

/// Result of a Leader-memory-only node heartbeat (D1 & D3: never written to Raft log).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeartbeatLeaseGrant {
    pub leader_node: NodeId,
    pub raft_term: u64,
    /// `true` iff the Raft Leader holds a live majority check-quorum lease and has applied an
    /// entry of its term. Renewals continue through the D3 post-election silence window, which
    /// guards only epoch changes.
    pub leader_quorum_valid: bool,
    /// Local monotonic duration (`T_lease * (1 - epsilon)`) the node may apply from `sent_mono`.
    pub granted_local_lease_ns: u64,
    /// Exact `(scope_group, tablet_id, epoch)` tuples authorized for the heartbeating primary.
    /// Any local primary replica not listed here must not renew its monotonic lease.
    pub granted_tablets: Vec<(ScopeGroupId, TabletId, Epoch)>,
}

/// Errors surfaced by [`ControlPlaneService`].
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ControlPlaneError {
    NotLeader { leader_hint: Option<NodeId> },
    QuorumUnavailable(String),
    SilenceWindowActive { remaining_ns: u64 },
    OldPrimaryLeaseActive { tablet_id: TabletId, holder: NodeId },
    InvalidMutation(String),
    Internal(String),
}

impl fmt::Display for ControlPlaneError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeader { leader_hint } => {
                write!(
                    f,
                    "control plane node is not leader (hint: {leader_hint:?})"
                )
            }
            Self::QuorumUnavailable(msg) => write!(f, "control plane quorum unavailable: {msg}"),
            Self::SilenceWindowActive { remaining_ns } => write!(
                f,
                "control plane D3 leader silence window active ({remaining_ns}ns remaining)"
            ),
            Self::OldPrimaryLeaseActive { tablet_id, holder } => write!(
                f,
                "old primary {holder:?} lease still active for {tablet_id:?}"
            ),
            Self::InvalidMutation(msg) => write!(f, "invalid control plane mutation: {msg}"),
            Self::Internal(msg) => write!(f, "control plane internal error: {msg}"),
        }
    }
}

impl std::error::Error for ControlPlaneError {}

/// Clean synchronous/blocking facade over the consensus control plane (D1).
///
/// Implementations (such as `OpenRaftControlPlane` in `crate::control_plane`, or a future external
/// `etcd` adapter) persist ONLY low-frequency metadata transitions in the consensus log while
/// keeping 1s node heartbeats and monotonic primary leases strictly in Leader memory.
pub trait ControlPlaneService: Send + Sync {
    /// Returns the latest immutable [`RoutingTableSnapshot`] combining committed consensus metadata
    /// with live Leader-memory node health and lease validity.
    fn routing_snapshot(
        &self,
        now_mono: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError>;

    /// Looks up an existing `RouteKey -> ScopeId` mapping without touching Raft, or commits an
    /// idempotent allocation in the Raft log on first sight (`shared` group by default).
    fn ensure_route_key(&self, route_key: &RouteKey) -> Result<ScopeId, ControlPlaneError>;

    /// Persists a `UP <-> DOWN` node membership transition in the Raft log.
    fn set_node_membership(&self, node_id: NodeId, healthy: bool)
        -> Result<u64, ControlPlaneError>;

    /// Persists per-scope quota overrides in the Raft log.
    fn set_scope_quota(
        &self,
        scope_id: ScopeId,
        limits: QuotaLimits,
    ) -> Result<u64, ControlPlaneError>;

    /// Promotes a `shared` scope to its own dedicated `4,096`-slot `ScopeGroupId` at `switch_ts_ms` (`T_switch`).
    fn promote_scope_to_dedicated(
        &self,
        scope_id: ScopeId,
        dedicated_group: ScopeGroupId,
        switch_ts_ms: i64,
        dedicated_tablets: Vec<InitialTabletSpec>,
    ) -> Result<u64, ControlPlaneError>;

    /// Records a D8 logical coverage milestone in the Raft log.
    fn record_coverage_milestone(
        &self,
        milestone: CoverageMilestone,
    ) -> Result<u64, ControlPlaneError>;

    /// Processes a 1s storage-node heartbeat strictly in Raft Leader memory (**0 Raft log entries**).
    fn process_heartbeat_in_memory(
        &self,
        node_id: NodeId,
        sent_mono: MonoInstant,
        received_mono: MonoInstant,
        watermarks: &[ReplicaWatermark],
    ) -> Result<HeartbeatLeaseGrant, ControlPlaneError>;

    /// Marks a primary's monotonic read lease as explicitly revoked upon D5 step-4 / planned switchover ack.
    fn confirm_lease_revoked(
        &self,
        node_id: NodeId,
        tablet_id: TabletId,
        epoch: Epoch,
        at_mono: MonoInstant,
    ) -> Result<(), ControlPlaneError>;

    /// Returns the total number of client-proposed Raft log entries committed so far (for D1 write-amplification verification).
    fn committed_raft_mutation_count(&self) -> u64;

    /// Asks the next [`Self::routing_snapshot`] to consult the leader even if a cached snapshot
    /// is still valid, for example after storage refused a write because placement changed.
    fn invalidate_routing_cache(&self) {}

    /// Like [`Self::routing_snapshot`], but never answers with a cached snapshot: the result
    /// reflects every catalog change committed before the call. Fails when no leader answers.
    fn current_routing_snapshot(
        &self,
        now_mono: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        self.routing_snapshot(now_mono)
    }

    /// Returns an atomic `(routing_snapshot, applied_log_id, raft_status_json)` view captured
    /// under one state-machine read lock when this node is the active Raft leader.
    fn local_leader_status_and_routing(
        &self,
        _now_mono: MonoInstant,
    ) -> Option<(
        Arc<RoutingTableSnapshot>,
        Option<crate::control_plane::CpLogId>,
        serde_json::Value,
    )> {
        None
    }

    /// Convenience helper converting wall/monotonic ms if needed by callers.
    fn now_mono_millis(&self, mono: MonoInstant) -> MonoMillis {
        MonoMillis(mono.as_nanos() / 1_000_000)
    }
}
