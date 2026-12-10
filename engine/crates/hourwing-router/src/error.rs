// SPDX-License-Identifier: Apache-2.0
//! Structured router error types, tenant-redacted shard diagnostics, and HTTP client error responses.

use hourwing_remote::ProtoError;
use hourwing_tablet_contract::{
    protocol_digest, ContractError, Epoch, NodeId, ScopeGroupId, ScopeId, TabletId, TabletSeq,
    TimeRange,
};
use std::fmt;

/// Result alias for [`RouterError`].
pub type Result<T> = std::result::Result<T, RouterError>;

/// Canonical HTTP status codes produced by the stateless routing layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum HttpStatus {
    BadRequest = 400,
    Unauthorized = 401,
    Forbidden = 403,
    NotFound = 404,
    TooManyRequests = 429,
    InternalServerError = 500,
    ServiceUnavailable = 503,
}

impl HttpStatus {
    #[inline]
    pub const fn code(self) -> u16 {
        self as u16
    }

    #[inline]
    pub const fn reason_phrase(self) -> &'static str {
        match self {
            Self::BadRequest => "Bad Request",
            Self::Unauthorized => "Unauthorized",
            Self::Forbidden => "Forbidden",
            Self::NotFound => "Not Found",
            Self::TooManyRequests => "Too Many Requests",
            Self::InternalServerError => "Internal Server Error",
            Self::ServiceUnavailable => "Service Unavailable",
        }
    }
}

/// Entry-point channel from which a `RouteKey` or scope target was supplied (Spec §3.1, RTR-DEF-2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RouteKeySource {
    /// URL prefix `/r/<route_key>/...`.
    UrlPrefix,
    /// Native header `X-Hourwing-Route-Key`.
    HourwingHeader,
    /// Open-source multi-tenant standard header `X-Scope-OrgID`.
    ScopeOrgIdHeader,
    /// Explicit programmatic/query scope selector override (`wildcard_override`).
    QueryScopeOverride,
}

impl RouteKeySource {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UrlPrefix => "url:/r/<route_key>",
            Self::HourwingHeader => "header:X-Hourwing-Route-Key",
            Self::ScopeOrgIdHeader => "header:X-Scope-OrgID",
            Self::QueryScopeOverride => "query:scope_override",
        }
    }
}

/// One extracted `(source, raw_value)` pair reported on multi-entry conflict.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConflictingRouteKeyEntry {
    pub source: RouteKeySource,
    pub value: String,
}

/// Resource dimension checked by [`crate::quota::QuotaEnforcer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum QuotaDimension {
    ActiveSeries,
    NewSeriesRate,
    WriteSamplesRate,
    WriteBytesRate,
    ConcurrentQueries,
    QueryScannedSeries,
    QueryMemoryBudget,
    FairQueueDepth,
}

impl QuotaDimension {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ActiveSeries => "active_series",
            Self::NewSeriesRate => "new_series_rate",
            Self::WriteSamplesRate => "write_samples_rate",
            Self::WriteBytesRate => "write_bytes_rate",
            Self::ConcurrentQueries => "concurrent_queries",
            Self::QueryScannedSeries => "query_scanned_series",
            Self::QueryMemoryBudget => "query_memory_budget",
            Self::FairQueueDepth => "fair_queue_depth",
        }
    }
}

/// Computes a deterministic shard reference token:
/// - `PlatformAdmin`: `"group-<G>:tablet-<T>"`;
/// - Tenant / anonymous: domain-separated salted token `"shard-<8hex>"` keyed by `authorized_scopes`
///   so neither raw `(ScopeGroupId, TabletId)` nor cross-tenant shard correlations are exposed (RTR-DEF-4).
pub fn format_shard_partition_ref(
    is_platform_admin: bool,
    authorized_scopes: &[ScopeId],
    scope_group: ScopeGroupId,
    tablet_id: TabletId,
) -> String {
    if is_platform_admin {
        format!("group-{}:tablet-{}", scope_group.0, tablet_id.0)
    } else {
        let mut seed_buf = Vec::with_capacity(16 + authorized_scopes.len() * 4);
        for &s in authorized_scopes {
            seed_buf.extend_from_slice(&s.0.to_le_bytes());
        }
        seed_buf.push(0xff);
        seed_buf.extend_from_slice(&scope_group.0.to_le_bytes());
        seed_buf.extend_from_slice(&tablet_id.0.to_le_bytes());
        let digest = protocol_digest(b"tenant-redacted-shard-ref", &seed_buf);
        format!(
            "shard-{:02x}{:02x}{:02x}{:02x}",
            digest[0], digest[1], digest[2], digest[3]
        )
    }
}

/// Tenant-safe failure classification of a D7 [`hourwing_tablet_contract::CoverageGap`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SanitizedGapKind {
    /// Historical backfill is in progress; retryable if fallback peer was unreachable.
    RepairInProgress,
    /// Authoritative backfill source peer is temporarily offline; data is preserved on disk.
    TemporarilyUnavailable,
    /// Operator confirmed permanent disk destruction for the affected logical window.
    ConfirmedDataLoss,
}

/// Full cluster-internal gap diagnostics visible ONLY to `PlatformAdmin` callers (§3.3 ③).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminGapDiagnostics {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub source_node: Option<NodeId>,
    pub missing_seq_count: usize,
}

/// Full cluster-internal 503 replica/lease/watermark diagnostics visible ONLY to `PlatformAdmin` callers (RTR-DEF-4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminShardErrorDetail {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub epoch: Option<Epoch>,
    pub node_id: Option<NodeId>,
    pub committed_seq: Option<TabletSeq>,
    pub required_seq: Option<TabletSeq>,
}

/// Sanitized D7 coverage gap error safe to return to multi-tenant callers without leaking
/// cross-tenant `TabletSeq` write volumes, physical `NodeId`s, or unauthorized shard topology (§3.3 ③).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SanitizedCoverageGap {
    /// Opaque deterministic partition token scoped to the caller (`shard-<hex>`), never raw `NodeId`.
    pub partition_ref: String,
    /// Exact missing timestamp intervals intersected with the caller's owned query window.
    pub missing_time_ranges: Vec<TimeRange>,
    /// Tenant-safe disposition category.
    pub kind: SanitizedGapKind,
    /// Populated exclusively when the caller holds `PlatformAdmin` authorization.
    pub admin_diagnostics: Option<AdminGapDiagnostics>,
}

/// Viewer privilege passed to [`RouterError::to_client_response`] to enforce tenant error redaction (RTR-DEF-4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViewerPrivilege<'a> {
    /// Unauthenticated caller or normal tenant caller scoped to `authorized_scopes`.
    Tenant { authorized_scopes: &'a [ScopeId] },
    /// Verified `PlatformAdmin` caller permitted to inspect internal topology, epochs, and watermarks.
    PlatformAdmin,
}

impl<'a> ViewerPrivilege<'a> {
    #[inline]
    pub const fn is_platform_admin(self) -> bool {
        matches!(self, Self::PlatformAdmin)
    }

    #[inline]
    pub const fn scopes(self) -> &'a [ScopeId] {
        match self {
            Self::Tenant { authorized_scopes } => authorized_scopes,
            Self::PlatformAdmin => &[],
        }
    }
}

/// Sanitized HTTP error payload safe to serialize to external multi-tenant HTTP clients (RTR-DEF-4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientErrorResponse {
    pub status: HttpStatus,
    pub error_code: &'static str,
    pub message: String,
    pub gaps: Vec<SanitizedCoverageGap>,
    /// Populated ONLY when `viewer == ViewerPrivilege::PlatformAdmin`.
    pub admin_detail: Option<String>,
}

/// Stateless router errors across extraction, auth isolation, quota admission, and D6/D7/D12 planning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouterError {
    /// `RouteKey` violates `<namespace>` / `<namespace>:<subkey>` character, segment, or length rules (`400`).
    InvalidRouteKey { raw: String, reason: &'static str },
    /// URL path under `/r/<route_key>/...` is malformed or contains path traversal (`400`).
    InvalidRoutePath {
        raw_path: String,
        reason: &'static str,
    },
    /// Multiple `RouteKey` entry points (or `wildcard_override`) disagreed (`400`).
    ConflictingRouteKeys {
        entries: Vec<ConflictingRouteKeyEntry>,
    },
    /// External caller attempted to address a reserved system key such as `default` (`400`).
    ReservedRouteKey { key: String, reason: &'static str },
    /// Missing `RouteKey` or missing/invalid credentials under `require_route_key = true` (`401`).
    Unauthorized { reason: &'static str },
    /// Authenticated caller lacks permission for the target `RouteKey`, namespace wildcard, or `platform` (`403`).
    Forbidden { reason: &'static str },
    /// `RouteKey` is syntactically valid and authorized, but not registered in `RoutingTableSnapshot` (`404`).
    UnknownRouteKey { key: String },
    /// `ScopeId` has no placement entry in `RoutingTableSnapshot` (`404`).
    UnknownScopeId(ScopeId),
    /// Referenced `ScopeGroupId` is missing from `RoutingTableSnapshot` (`503`).
    UnknownScopeGroup(ScopeGroupId),
    /// Per-`ScopeId` or `<tenant>:*` aggregate quota exceeded (`429`).
    QuotaExceeded {
        scope_id: ScopeId,
        tenant_namespace: Option<String>,
        dimension: QuotaDimension,
        limit: u64,
        observed: u64,
    },
    /// Single-query streaming or merge memory exceeded its hard byte budget (`429`, M4).
    QueryMemoryBudgetExceeded {
        budget_bytes: usize,
        requested_bytes: usize,
    },
    /// Per-`ScopeId` or global fair-queue depth limit reached (`429`).
    FairQueueFull { scope_id: ScopeId, max_depth: usize },
    /// Series label set failed UTF-8, `__name__`, max-512 count, or uniqueness canonicalization (`400`).
    InvalidLabels { reason: &'static str },
    /// Remote Write protobuf / snappy payload failed decoding (`400`).
    RemoteDecode(ProtoError),
    /// Query `[start_ms, end_ms]` or `lookback_ms` is invalid (`400`).
    InvalidTimeWindow {
        start_ms: i64,
        end_ms: i64,
        lookback_ms: i64,
    },
    /// Query memory or series budget configuration is zero/invalid (`400`).
    InvalidQueryBudget { reason: &'static str },
    /// Target tablet primary does not currently hold a valid monotonic read lease (`503`, D3/D7, RTR-DEF-4).
    PrimaryLeaseUnavailable {
        partition_ref: String,
        admin_detail: Option<AdminShardErrorDetail>,
    },
    /// Target tablet primary is marked unhealthy/unreachable (`503`, RTR-DEF-4).
    PrimaryUnavailable {
        partition_ref: String,
        admin_detail: Option<AdminShardErrorDetail>,
    },
    /// Replica `committed_seq` has not yet reached required `min_visible_seq` (`503`, D7, RTR-DEF-4).
    ReadWatermarkNotReached {
        partition_ref: String,
        admin_detail: Option<AdminShardErrorDetail>,
    },
    /// Fail-closed D7 read coverage gap with tenant-isolated diagnostics (`503`).
    CoverageGap { gaps: Vec<SanitizedCoverageGap> },
    /// Control-plane topology snapshot invariant violation (`500`).
    TopologyInvalid(&'static str),
    /// Upstream tablet contract error (`400`/`500`/`503`).
    Contract(ContractError),
}

impl RouterError {
    /// Constructs a tenant-isolated or admin-detailed [`Self::PrimaryUnavailable`].
    pub fn primary_unavailable(
        is_platform_admin: bool,
        authorized_scopes: &[ScopeId],
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        node_id: NodeId,
    ) -> Self {
        Self::PrimaryUnavailable {
            partition_ref: format_shard_partition_ref(
                is_platform_admin,
                authorized_scopes,
                scope_group,
                tablet_id,
            ),
            admin_detail: is_platform_admin.then_some(AdminShardErrorDetail {
                scope_group,
                tablet_id,
                epoch: None,
                node_id: Some(node_id),
                committed_seq: None,
                required_seq: None,
            }),
        }
    }

    /// Constructs a tenant-isolated or admin-detailed [`Self::PrimaryLeaseUnavailable`].
    pub fn primary_lease_unavailable(
        is_platform_admin: bool,
        authorized_scopes: &[ScopeId],
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        epoch: Epoch,
    ) -> Self {
        Self::PrimaryLeaseUnavailable {
            partition_ref: format_shard_partition_ref(
                is_platform_admin,
                authorized_scopes,
                scope_group,
                tablet_id,
            ),
            admin_detail: is_platform_admin.then_some(AdminShardErrorDetail {
                scope_group,
                tablet_id,
                epoch: Some(epoch),
                node_id: None,
                committed_seq: None,
                required_seq: None,
            }),
        }
    }

    /// Constructs a tenant-isolated or admin-detailed [`Self::ReadWatermarkNotReached`].
    pub fn read_watermark_not_reached(
        is_platform_admin: bool,
        authorized_scopes: &[ScopeId],
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        committed_seq: TabletSeq,
        required_seq: TabletSeq,
    ) -> Self {
        Self::ReadWatermarkNotReached {
            partition_ref: format_shard_partition_ref(
                is_platform_admin,
                authorized_scopes,
                scope_group,
                tablet_id,
            ),
            admin_detail: is_platform_admin.then_some(AdminShardErrorDetail {
                scope_group,
                tablet_id,
                epoch: None,
                node_id: None,
                committed_seq: Some(committed_seq),
                required_seq: Some(required_seq),
            }),
        }
    }

    /// Returns a copy of `self` scrubbed for `viewer` (stripping any `admin_detail` or `admin_diagnostics`
    /// when `viewer` is not `PlatformAdmin`).
    pub fn sanitized_for(&self, viewer: ViewerPrivilege<'_>) -> Self {
        if viewer.is_platform_admin() {
            return self.clone();
        }
        let scopes = viewer.scopes();
        match self {
            Self::PrimaryUnavailable {
                partition_ref,
                admin_detail,
            } => Self::PrimaryUnavailable {
                partition_ref: match admin_detail {
                    Some(d) => {
                        format_shard_partition_ref(false, scopes, d.scope_group, d.tablet_id)
                    }
                    None => partition_ref.clone(),
                },
                admin_detail: None,
            },
            Self::PrimaryLeaseUnavailable {
                partition_ref,
                admin_detail,
            } => Self::PrimaryLeaseUnavailable {
                partition_ref: match admin_detail {
                    Some(d) => {
                        format_shard_partition_ref(false, scopes, d.scope_group, d.tablet_id)
                    }
                    None => partition_ref.clone(),
                },
                admin_detail: None,
            },
            Self::ReadWatermarkNotReached {
                partition_ref,
                admin_detail,
            } => Self::ReadWatermarkNotReached {
                partition_ref: match admin_detail {
                    Some(d) => {
                        format_shard_partition_ref(false, scopes, d.scope_group, d.tablet_id)
                    }
                    None => partition_ref.clone(),
                },
                admin_detail: None,
            },
            Self::CoverageGap { gaps } => Self::CoverageGap {
                gaps: gaps
                    .iter()
                    .map(|g| SanitizedCoverageGap {
                        partition_ref: match &g.admin_diagnostics {
                            Some(d) => format_shard_partition_ref(
                                false,
                                scopes,
                                d.scope_group,
                                d.tablet_id,
                            ),
                            None => g.partition_ref.clone(),
                        },
                        missing_time_ranges: g.missing_time_ranges.clone(),
                        kind: g.kind,
                        admin_diagnostics: None,
                    })
                    .collect(),
            },
            other => other.clone(),
        }
    }

    /// Converts `self` into a client-safe [`ClientErrorResponse`] enforcing strict multi-tenant
    /// redaction of `(ScopeGroupId, TabletId)`, `NodeId`, `Epoch`, `committed_seq`, `required_seq`,
    /// and internal `ScopeId`s unless `viewer == ViewerPrivilege::PlatformAdmin` (RTR-DEF-4).
    pub fn to_client_response(&self, viewer: ViewerPrivilege<'_>) -> ClientErrorResponse {
        let status = self.http_status();
        let is_admin = viewer.is_platform_admin();
        let scopes = viewer.scopes();

        match self {
            Self::InvalidRouteKey { reason, .. } => ClientErrorResponse {
                status,
                error_code: "invalid_route_key",
                message: format!("invalid RouteKey: {reason}"),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| self.to_string()),
            },
            Self::InvalidRoutePath { reason, .. } => ClientErrorResponse {
                status,
                error_code: "invalid_route_path",
                message: format!("invalid routed path: {reason}"),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| self.to_string()),
            },
            Self::ConflictingRouteKeys { entries } => ClientErrorResponse {
                status,
                error_code: "conflicting_route_keys",
                message: format!(
                    "conflicting RouteKey values across {} entry channels",
                    entries.len()
                ),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| format!("{entries:?}")),
            },
            Self::ReservedRouteKey { reason, .. } => ClientErrorResponse {
                status,
                error_code: "reserved_route_key",
                message: (*reason).to_owned(),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| self.to_string()),
            },
            Self::Unauthorized { reason } => ClientErrorResponse {
                status,
                error_code: "unauthorized",
                message: (*reason).to_owned(),
                gaps: Vec::new(),
                admin_detail: None,
            },
            Self::Forbidden { reason } => ClientErrorResponse {
                status,
                error_code: "forbidden",
                message: (*reason).to_owned(),
                gaps: Vec::new(),
                admin_detail: None,
            },
            Self::UnknownRouteKey { key } => ClientErrorResponse {
                status,
                error_code: "unknown_route_key",
                message: format!("unknown RouteKey '{key}'"),
                gaps: Vec::new(),
                admin_detail: None,
            },
            Self::UnknownScopeId(sid) => ClientErrorResponse {
                status,
                error_code: "unknown_scope",
                message: "target scope is not registered".to_owned(),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| format!("scope_id={}", sid.0)),
            },
            Self::UnknownScopeGroup(gid) => ClientErrorResponse {
                status,
                error_code: "routing_group_unavailable",
                message: "target shard group is temporarily unavailable".to_owned(),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| format!("scope_group={}", gid.0)),
            },
            Self::QuotaExceeded {
                scope_id,
                tenant_namespace,
                dimension,
                limit,
                observed,
            } => ClientErrorResponse {
                status,
                error_code: "quota_exceeded",
                message: format!("quota exceeded for {}: limit {limit}", dimension.as_str()),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| {
                    format!(
                        "scope_id={} tenant={:?} dimension={} observed={} limit={}",
                        scope_id.0,
                        tenant_namespace,
                        dimension.as_str(),
                        observed,
                        limit
                    )
                }),
            },
            Self::QueryMemoryBudgetExceeded { budget_bytes, .. } => ClientErrorResponse {
                status,
                error_code: "query_memory_budget_exceeded",
                message: format!(
                    "single-query memory budget exceeded (limit {budget_bytes} bytes)"
                ),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| self.to_string()),
            },
            Self::FairQueueFull {
                scope_id,
                max_depth,
            } => ClientErrorResponse {
                status,
                error_code: "fair_queue_full",
                message: format!("request queue is full (max_depth {max_depth})"),
                gaps: Vec::new(),
                admin_detail: is_admin
                    .then(|| format!("scope_id={} max_depth={max_depth}", scope_id.0)),
            },
            Self::InvalidLabels { reason } => ClientErrorResponse {
                status,
                error_code: "invalid_labels",
                message: (*reason).to_owned(),
                gaps: Vec::new(),
                admin_detail: None,
            },
            Self::RemoteDecode(err) => ClientErrorResponse {
                status,
                error_code: "remote_write_decode_error",
                message: err.to_string(),
                gaps: Vec::new(),
                admin_detail: None,
            },
            Self::InvalidTimeWindow { .. } => ClientErrorResponse {
                status,
                error_code: "invalid_time_window",
                message: "invalid query start, end, or lookback window".to_owned(),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| self.to_string()),
            },
            Self::InvalidQueryBudget { reason } => ClientErrorResponse {
                status,
                error_code: "invalid_query_budget",
                message: (*reason).to_owned(),
                gaps: Vec::new(),
                admin_detail: None,
            },
            Self::PrimaryUnavailable {
                partition_ref,
                admin_detail,
            } => {
                let token = match (is_admin, admin_detail) {
                    (false, Some(d)) => {
                        format_shard_partition_ref(false, scopes, d.scope_group, d.tablet_id)
                    }
                    _ => partition_ref.clone(),
                };
                ClientErrorResponse {
                    status,
                    error_code: "shard_unavailable",
                    message: format!("storage partition {token} is temporarily unavailable"),
                    gaps: Vec::new(),
                    admin_detail: is_admin.then(|| format!("{admin_detail:?}")),
                }
            }
            Self::PrimaryLeaseUnavailable {
                partition_ref,
                admin_detail,
            } => {
                let token = match (is_admin, admin_detail) {
                    (false, Some(d)) => {
                        format_shard_partition_ref(false, scopes, d.scope_group, d.tablet_id)
                    }
                    _ => partition_ref.clone(),
                };
                ClientErrorResponse {
                    status,
                    error_code: "shard_lease_unavailable",
                    message: format!(
                        "storage partition {token} read lease is refreshing; retry shortly"
                    ),
                    gaps: Vec::new(),
                    admin_detail: is_admin.then(|| format!("{admin_detail:?}")),
                }
            }
            Self::ReadWatermarkNotReached {
                partition_ref,
                admin_detail,
            } => {
                let token = match (is_admin, admin_detail) {
                    (false, Some(d)) => {
                        format_shard_partition_ref(false, scopes, d.scope_group, d.tablet_id)
                    }
                    _ => partition_ref.clone(),
                };
                ClientErrorResponse {
                    status,
                    error_code: "read_watermark_not_reached",
                    message: format!(
                        "storage partition {token} has not yet reached the requested visibility watermark"
                    ),
                    gaps: Vec::new(),
                    admin_detail: is_admin.then(|| format!("{admin_detail:?}")),
                }
            }
            Self::CoverageGap { gaps } => {
                let safe_gaps: Vec<SanitizedCoverageGap> = gaps
                    .iter()
                    .map(|g| SanitizedCoverageGap {
                        partition_ref: match (is_admin, &g.admin_diagnostics) {
                            (false, Some(d)) => format_shard_partition_ref(
                                false,
                                scopes,
                                d.scope_group,
                                d.tablet_id,
                            ),
                            _ => g.partition_ref.clone(),
                        },
                        missing_time_ranges: g.missing_time_ranges.clone(),
                        kind: g.kind,
                        admin_diagnostics: if is_admin {
                            g.admin_diagnostics.clone()
                        } else {
                            None
                        },
                    })
                    .collect();
                ClientErrorResponse {
                    status,
                    error_code: "coverage_gap",
                    message: format!(
                        "fail-closed read coverage gap across {} partition(s)",
                        safe_gaps.len()
                    ),
                    gaps: safe_gaps,
                    admin_detail: is_admin.then(|| format!("{gaps:?}")),
                }
            }
            Self::TopologyInvalid(msg) => ClientErrorResponse {
                status,
                error_code: "internal_routing_error",
                message: "internal routing configuration error".to_owned(),
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| (*msg).to_owned()),
            },
            Self::Contract(err) => ClientErrorResponse {
                status,
                error_code: if status == HttpStatus::BadRequest {
                    "invalid_request"
                } else if status == HttpStatus::ServiceUnavailable {
                    "storage_temporarily_unavailable"
                } else {
                    "internal_storage_error"
                },
                message: if status == HttpStatus::BadRequest {
                    "invalid request parameters".to_owned()
                } else {
                    "storage partition temporarily unavailable".to_owned()
                },
                gaps: Vec::new(),
                admin_detail: is_admin.then(|| err.to_string()),
            },
        }
    }

    /// Maps every router error deterministically to its HTTP status.
    pub const fn http_status(&self) -> HttpStatus {
        match self {
            Self::InvalidRouteKey { .. }
            | Self::InvalidRoutePath { .. }
            | Self::ConflictingRouteKeys { .. }
            | Self::ReservedRouteKey { .. }
            | Self::InvalidLabels { .. }
            | Self::RemoteDecode(_)
            | Self::InvalidTimeWindow { .. }
            | Self::InvalidQueryBudget { .. } => HttpStatus::BadRequest,
            Self::Unauthorized { .. } => HttpStatus::Unauthorized,
            Self::Forbidden { .. } => HttpStatus::Forbidden,
            Self::UnknownRouteKey { .. } | Self::UnknownScopeId(_) => HttpStatus::NotFound,
            Self::QuotaExceeded { .. }
            | Self::QueryMemoryBudgetExceeded { .. }
            | Self::FairQueueFull { .. } => HttpStatus::TooManyRequests,
            Self::UnknownScopeGroup(_)
            | Self::PrimaryLeaseUnavailable { .. }
            | Self::PrimaryUnavailable { .. }
            | Self::ReadWatermarkNotReached { .. }
            | Self::CoverageGap { .. } => HttpStatus::ServiceUnavailable,
            Self::TopologyInvalid(_) => HttpStatus::InternalServerError,
            Self::Contract(err) => match err {
                ContractError::InvalidArgument(_)
                | ContractError::SlotOutOfRange { .. }
                | ContractError::InvalidSeriesId(_) => HttpStatus::BadRequest,
                ContractError::CoverageGap(_)
                | ContractError::ReadWatermarkNotReached { .. }
                | ContractError::ReadLeaseUnavailable { .. }
                | ContractError::ReadLeaseExpiredDuringExecution { .. }
                | ContractError::LeaseRevoked { .. }
                | ContractError::StaleEpoch { .. } => HttpStatus::ServiceUnavailable,
                _ => HttpStatus::InternalServerError,
            },
        }
    }

    /// Numeric HTTP status code (`400`, `401`, `403`, `404`, `429`, `500`, `503`).
    #[inline]
    pub const fn http_status_code(&self) -> u16 {
        self.http_status().code()
    }
}

impl From<ProtoError> for RouterError {
    fn from(err: ProtoError) -> Self {
        Self::RemoteDecode(err)
    }
}

impl From<ContractError> for RouterError {
    fn from(err: ContractError) -> Self {
        Self::Contract(err)
    }
}

impl fmt::Display for RouterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRouteKey { raw, reason } => {
                write!(f, "invalid RouteKey '{raw}': {reason}")
            }
            Self::InvalidRoutePath { raw_path, reason } => {
                write!(f, "invalid routed URL path '{raw_path}': {reason}")
            }
            Self::ConflictingRouteKeys { entries } => {
                write!(
                    f,
                    "conflicting RouteKey values across {} entry points",
                    entries.len()
                )
            }
            Self::ReservedRouteKey { key, reason } => {
                write!(f, "reserved system RouteKey '{key}': {reason}")
            }
            Self::Unauthorized { reason } => write!(f, "unauthorized: {reason}"),
            Self::Forbidden { reason } => write!(f, "forbidden: {reason}"),
            Self::UnknownRouteKey { key } => write!(f, "unknown RouteKey '{key}'"),
            Self::UnknownScopeId(scope) => write!(f, "unknown scope_id {}", scope.0),
            Self::UnknownScopeGroup(group) => write!(f, "unknown scope_group {}", group.0),
            Self::QuotaExceeded {
                scope_id,
                tenant_namespace,
                dimension,
                limit,
                observed,
            } => match tenant_namespace {
                Some(ns) => write!(
                    f,
                    "quota exceeded on tenant '{ns}:*' (scope {}) for {}: observed {observed} > limit {limit}",
                    scope_id.0,
                    dimension.as_str()
                ),
                None => write!(
                    f,
                    "quota exceeded on scope {} for {}: observed {observed} > limit {limit}",
                    scope_id.0,
                    dimension.as_str()
                ),
            },
            Self::QueryMemoryBudgetExceeded {
                budget_bytes,
                requested_bytes,
            } => write!(
                f,
                "single-query memory budget exceeded: requested {requested_bytes} bytes > budget {budget_bytes} bytes"
            ),
            Self::FairQueueFull {
                scope_id,
                max_depth,
            } => write!(
                f,
                "fair queue full for scope {} (max_depth = {max_depth})",
                scope_id.0
            ),
            Self::InvalidLabels { reason } => write!(f, "invalid series labels: {reason}"),
            Self::RemoteDecode(err) => write!(f, "{err}"),
            Self::InvalidTimeWindow {
                start_ms,
                end_ms,
                lookback_ms,
            } => write!(
                f,
                "invalid query time window start={start_ms} end={end_ms} lookback={lookback_ms}"
            ),
            Self::InvalidQueryBudget { reason } => write!(f, "invalid query budget: {reason}"),
            Self::PrimaryLeaseUnavailable {
                partition_ref,
                admin_detail,
            } => match admin_detail {
                Some(d) => write!(
                    f,
                    "primary read lease unavailable on {partition_ref} (epoch={:?})",
                    d.epoch
                ),
                None => write!(f, "primary read lease unavailable on {partition_ref}"),
            },
            Self::PrimaryUnavailable {
                partition_ref,
                admin_detail,
            } => match admin_detail {
                Some(d) => write!(
                    f,
                    "primary replica unavailable on {partition_ref} (node={:?})",
                    d.node_id
                ),
                None => write!(f, "primary replica unavailable on {partition_ref}"),
            },
            Self::ReadWatermarkNotReached {
                partition_ref,
                admin_detail,
            } => match admin_detail {
                Some(d) => write!(
                    f,
                    "read watermark not reached on {partition_ref} (committed={:?}, required={:?})",
                    d.committed_seq, d.required_seq
                ),
                None => write!(
                    f,
                    "read visibility watermark not yet reached on {partition_ref}"
                ),
            },
            Self::CoverageGap { gaps } => {
                write!(
                    f,
                    "fail-closed read coverage gap across {} partition(s)",
                    gaps.len()
                )
            }
            Self::TopologyInvalid(msg) => write!(f, "invalid routing topology: {msg}"),
            Self::Contract(err) => write!(f, "tablet contract error: {err}"),
        }
    }
}

impl std::error::Error for RouterError {}
