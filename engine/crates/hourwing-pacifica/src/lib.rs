// SPDX-License-Identifier: Apache-2.0
//! Sans-IO PacificA tablet replication state machine, control-plane coordinator,
//! and deterministic random-seed simulator verifying all 10 Core Invariants (M1-G4).

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod control_plane;
pub mod protocol;
pub mod replica_fsm;
pub mod simulator;

pub use control_plane::{
    ActiveMigration, ControlPlaneMemberFsm, CpReplicatedState, CpVoterRole, DeclaredDataLoss,
    MigrationStep, NodeMembershipState, RetainedDonorRecord, TabletControlState,
    DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS, DEFAULT_CP_QUORUM_PING_INTERVAL_NS,
};
pub use protocol::{
    compute_sub_batch_payload_sha256, encode_sample_value_for_digest, status_for_contract_error,
    ClientSampleSeries, ClientTabletSubBatch, NodeHeartbeatRequest, NodeHeartbeatResponse,
    PacificAMessage, PrimaryPromotionSnapshot, ReplicaHeartbeatReport, ResolvedSeriesPoint,
    RouterWriteRequest, RouterWriteResponse, StrongReadRequest, StrongReadResponse,
    StrongReadTarget, TabletLeaseRenewal, TabletSubBatchAck, PACIFICA_PROTOCOL_VERSION,
    PACIFICA_WIRE_MAGIC, STATUS_BAD_REQUEST, STATUS_CONFLICT, STATUS_PERMANENT_DATA_LOSS,
    STATUS_READ_OK, STATUS_SERVICE_UNAVAILABLE, STATUS_WRITE_COMMITTED_NO_CONTENT,
};
pub use replica_fsm::{
    PersistentNodeStorage, PersistentWalRecord, ReorderBuffer, ReplicaNodeConfig, ReplicaNodeFsm,
    DEFAULT_BACKFILL_PULL_INTERVAL_NS, DEFAULT_REORDER_BUFFER_CAPACITY,
    DEFAULT_REPLICATE_RETRY_INTERVAL_NS, DEFAULT_SLICE_PULL_BATCH_SEQS,
};
pub use simulator::{
    run_seed_simulation, CoreInvariant, DriftedNodeClock, PacificaSimulator, SimulationConfig,
    SimulationFailure, SimulationStats, VirtualNetwork, VIRTUAL_CLIENT_NODE_ID,
};
