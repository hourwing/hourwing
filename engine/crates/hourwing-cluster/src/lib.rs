// SPDX-License-Identifier: Apache-2.0
//! Unified M1 distributed tablet cluster runtime (`M1-G6`):
//! - `control_plane`: Clean `ControlPlaneService` trait + embedded 3-voter `openraft` consensus
//!   state machine with Leader-memory-only 1s heartbeats and D3 monotonic crystal-drift leases.
//! - `sim_harness`: Deterministic 3-node multi-tablet cluster simulation over `PersistentTabletPool<CrashFs>`
//!   with `StatelessRouter` and D5 5-step whole-tablet Learner migration.
//! - `runtime`: Multi-node `RF=2` PacificA + `PersistentTabletPool<RealFs>` + `StatelessRouter`
//!   distributed read/write/pushdown execution engine.
//! - `http_server`: Unified Prometheus HTTP server (`/api/v1/write`, `/api/v1/query`, `/api/v1/query_range`,
//!   `/r/<route_key>/api/v1/...`, `X-Hourwing-Route-Key`, `X-Scope-OrgID`, metadata & series discovery).

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

#[cfg(not(all(any(target_os = "linux", target_os = "macos"), feature = "jemalloc")))]
pub use std::alloc::System as ProcessAllocator;
/// Process allocator selected for Hourwing executables.
#[cfg(all(any(target_os = "linux", target_os = "macos"), feature = "jemalloc"))]
pub use tikv_jemallocator::Jemalloc as ProcessAllocator;

/// Allocator linked by the M1 cluster process.
pub const ALLOCATOR_NAME: &str = if cfg!(all(
    any(target_os = "linux", target_os = "macos"),
    feature = "jemalloc"
)) {
    "jemalloc"
} else {
    "system"
};

pub use hourwing_tablet_store::parse_retention_duration_ms;
pub use peer_addr::{IpCidr, PeerAddrAllowlist, PEER_ALLOWED_CIDRS_ENV};
pub use types::{
    NodeRole, SelfMonitoringConfig, DEFAULT_SELF_MONITORING_INTERVAL_MS, SELF_MONITORING_ROUTE_KEY,
};

pub mod backup_inspect;
pub mod control_plane;
pub mod entity_context;
pub mod entity_links;
pub mod http_server;
mod latency;
pub mod logging;
pub mod memory;
pub mod runtime;
pub mod sim_harness;
pub mod types;
pub mod version;

mod metric_catalog;
mod peer_addr;
mod peer_rpc;
mod peer_tls;
pub mod product;
mod selector;
