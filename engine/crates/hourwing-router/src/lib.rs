// SPDX-License-Identifier: Apache-2.0
//! Hourwing stateless multi-tenant `RouteKey` router, strict authorization & diagnostic isolation gate,
//! versioned 32-macro-segment Shuffle Sharding topology (`T_switch` seamless promotion),
//! Deficit Round Robin quota scheduler, and node-coalesced `D6`/`D7`/`D12`/`M4` execution planner.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod auth;
pub mod error;
pub mod planner;
pub mod quota;
pub mod route_key;
pub mod topology;

pub use auth::{
    extract_bearer_token, AccessMode, AuthPolicy, AuthorizedReadContext, AuthorizedWriteContext,
    ClusterPhysicalInternals, DiagnosticFilter, QueryScopeRequest, RankedCardinalityStat,
    RawTsdbStatusReport, SanitizedTsdbStatusReport, ScopeGrant, ScopeResourceSummary,
    ScopedStatEntry, TokenPrincipal, HEADER_AUTHORIZATION,
};
pub use error::{
    format_shard_partition_ref, AdminGapDiagnostics, AdminShardErrorDetail, ClientErrorResponse,
    ConflictingRouteKeyEntry, HttpStatus, QuotaDimension, Result, RouteKeySource, RouterError,
    SanitizedCoverageGap, SanitizedGapKind, ViewerPrivilege,
};
pub use planner::{
    canonicalize_labels, canonicalize_remote_labels, classify_promql_pushdown,
    plan_decoded_write_batch, plan_query_fanout, plan_rw1_write_request, plan_rw2_write_request,
    stitch_cross_switch_instant_sample, FallbackReason, GroupingModifier, HistoricalFallbackTarget,
    IncomingSample, IncomingWriteSeries, InnerOperandClass, NodeQueryRpcPlan, NodeWriteRpcPlan,
    NonSeriesLocalKind, PartialAggKind, PlannedTabletRead, PlannedTabletSubBatch, PromqlAggOp,
    PushdownPlan, QueryAstSummary, QueryFanoutPlan, RoutedSeriesSamples, SelectedReadRole,
    WriteExecutionPlan, MAX_CANONICAL_LABELS_PER_SERIES,
};
pub use quota::{
    allocate_cluster_shard_budgets, distribute_u128_conservative, CardinalityCost,
    CardinalityRateEstimate, CardinalityRatePreview, HeldTokenBucket, QueryAdmissionPermit,
    QueryMemoryTracker, QuotaEnforcer, QuotaLimits, RateRecoveryReason, ScopeFairQueue,
    ShardBudgetSlice, WriteQuotaCost,
};
pub use route_key::{
    extract_http_route, extract_http_route_checked, validate_route_segment, ExtractedHttpRoute,
    RouteKey, HEADER_HOURWING_ROUTE_KEY, HEADER_SCOPE_ORG_ID, MAX_ROUTE_KEY_LEN,
    MAX_ROUTE_KEY_SEGMENT_LEN, RESERVED_DEFAULT_NAMESPACE, RESERVED_PLATFORM_KEY,
};
pub use topology::{
    PromotedScopePlacement, ReplicaRouteState, RoutedWriteTarget, RoutingTableBuilder,
    RoutingTableSnapshot, ScopeDirectory, ScopeGroupTopology, ScopePlacement, TabletRouteEntry,
    COMPACT_SHARED_SHUFFLE_K, DEFAULT_SHARED_SHUFFLE_K,
};

use hourwing_tablet_contract::{MonoMillis, TabletSeq};

/// End-to-end stateless HTTP write routing outcome combining extracted route, auth context,
/// auth-bound federation header, and node-coalesced plan.
#[derive(Clone, Debug, PartialEq)]
pub struct RoutedHttpWrite {
    pub extracted: ExtractedHttpRoute,
    pub auth: AuthorizedWriteContext,
    /// Auth-bound M2 federation passthrough `X-Scope-OrgID` (`Some` ONLY for verified user/tenant keys, RTR-DEF-2).
    pub passthrough_scope_org_id: Option<String>,
    pub plan: WriteExecutionPlan,
}

/// End-to-end stateless HTTP query routing outcome combining extracted route, auth context,
/// auth-bound federation header, quota permit, and fanout plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutedHttpQuery {
    pub extracted: ExtractedHttpRoute,
    pub auth: AuthorizedReadContext,
    /// Auth-bound M2 federation passthrough `X-Scope-OrgID` (`Some` ONLY for verified tenant route/wildcard, RTR-DEF-2).
    pub passthrough_scope_org_id: Option<String>,
    pub permit: QueryAdmissionPermit,
    pub plan: QueryFanoutPlan,
}

/// Unified stateless router pipeline combining 3-channel `RouteKey` extraction, `AuthPolicy` isolation,
/// `QuotaEnforcer` admission, and `RoutingTableSnapshot` node-coalesced write/query planning.
#[derive(Clone, Debug)]
pub struct StatelessRouter {
    auth_policy: AuthPolicy,
    snapshot: RoutingTableSnapshot,
    quotas: QuotaEnforcer,
}

impl StatelessRouter {
    pub fn new(
        auth_policy: AuthPolicy,
        snapshot: RoutingTableSnapshot,
        quotas: QuotaEnforcer,
    ) -> Self {
        Self {
            auth_policy,
            snapshot,
            quotas,
        }
    }

    #[inline]
    pub const fn auth_policy(&self) -> &AuthPolicy {
        &self.auth_policy
    }

    #[inline]
    pub const fn snapshot(&self) -> &RoutingTableSnapshot {
        &self.snapshot
    }

    #[inline]
    pub const fn quotas(&self) -> &QuotaEnforcer {
        &self.quotas
    }

    #[inline]
    pub fn quotas_mut(&mut self) -> &mut QuotaEnforcer {
        &mut self.quotas
    }

    /// Atomically swaps in a newer control-plane [`RoutingTableSnapshot`] (`catalog_version >= current`).
    pub fn update_snapshot(&mut self, next: RoutingTableSnapshot) -> Result<()> {
        if next.catalog_version() < self.snapshot.catalog_version() {
            return Err(RouterError::TopologyInvalid(
                "cannot install older RoutingTableSnapshot catalog_version",
            ));
        }
        self.snapshot = next;
        Ok(())
    }

    /// Full HTTP Remote Write 1.0 pipeline: 3-channel `RouteKey` extraction -> Bearer auth ->
    /// protobuf decode & node-coalesced split -> per-scope & `<tenant>:*` quota admission.
    pub fn route_http_rw1_write<H, K, V>(
        &mut self,
        raw_uri: &str,
        headers: H,
        decompressed_pb: &[u8],
        new_series_estimate: u64,
        now: MonoMillis,
    ) -> Result<RoutedHttpWrite>
    where
        H: IntoIterator<Item = (K, V)> + Clone,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        let extracted = extract_http_route(raw_uri, headers.clone())?;
        let bearer = extract_bearer_token(headers)?;
        let auth = self.auth_policy.authorize_write(
            extracted.route_key.as_ref(),
            bearer.as_deref(),
            &self.snapshot,
        )?;
        let viewer = auth.viewer_privilege();
        let plan = planner::plan_rw1_write_request_with_privilege(
            auth.scope_id,
            auth.is_platform_admin,
            decompressed_pb,
            now.0 as i64,
            &self.snapshot,
        )
        .map_err(|e| e.sanitized_for(viewer))?;
        self.quotas
            .admit_write(
                auth.scope_id,
                auth.tenant_namespace.as_deref(),
                WriteQuotaCost {
                    new_series: new_series_estimate,
                    samples: plan.total_samples as u64,
                    bytes: decompressed_pb.len() as u64,
                },
                now,
            )
            .map_err(|e| e.sanitized_for(viewer))?;
        let passthrough_scope_org_id = auth.passthrough_scope_org_id.clone();
        Ok(RoutedHttpWrite {
            extracted,
            auth,
            passthrough_scope_org_id,
            plan,
        })
    }

    /// Client-facing HTTP Remote Write 1.0 wrapper returning a tenant-redacted [`ClientErrorResponse`] on failure (RTR-DEF-4).
    pub fn route_http_rw1_write_client<H, K, V>(
        &mut self,
        raw_uri: &str,
        headers: H,
        decompressed_pb: &[u8],
        new_series_estimate: u64,
        now: MonoMillis,
    ) -> std::result::Result<RoutedHttpWrite, ClientErrorResponse>
    where
        H: IntoIterator<Item = (K, V)> + Clone,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        let anon_viewer = ViewerPrivilege::Tenant {
            authorized_scopes: &[],
        };
        let extracted = extract_http_route(raw_uri, headers.clone())
            .map_err(|e| e.to_client_response(anon_viewer))?;
        let bearer =
            extract_bearer_token(headers).map_err(|e| e.to_client_response(anon_viewer))?;
        let auth = self
            .auth_policy
            .authorize_write(
                extracted.route_key.as_ref(),
                bearer.as_deref(),
                &self.snapshot,
            )
            .map_err(|e| e.to_client_response(anon_viewer))?;
        let viewer = auth.viewer_privilege();
        let plan = planner::plan_rw1_write_request_with_privilege(
            auth.scope_id,
            auth.is_platform_admin,
            decompressed_pb,
            now.0 as i64,
            &self.snapshot,
        )
        .map_err(|e| e.to_client_response(viewer))?;
        self.quotas
            .admit_write(
                auth.scope_id,
                auth.tenant_namespace.as_deref(),
                WriteQuotaCost {
                    new_series: new_series_estimate,
                    samples: plan.total_samples as u64,
                    bytes: decompressed_pb.len() as u64,
                },
                now,
            )
            .map_err(|e| e.to_client_response(viewer))?;
        let passthrough_scope_org_id = auth.passthrough_scope_org_id.clone();
        Ok(RoutedHttpWrite {
            extracted,
            auth,
            passthrough_scope_org_id,
            plan,
        })
    }

    /// Full HTTP PromQL query pipeline: 3-channel `RouteKey` extraction -> override conflict check (`RTR-DEF-2`) ->
    /// Bearer auth -> concurrency & memory quota permit -> D7/M4 fanout & pushdown planning.
    #[allow(clippy::too_many_arguments)]
    pub fn route_http_query<H, K, V>(
        &mut self,
        raw_uri: &str,
        headers: H,
        wildcard_override: Option<QueryScopeRequest>,
        start_ms: i64,
        end_ms: i64,
        lookback_ms: i64,
        min_visible_seq: Option<TabletSeq>,
        ast: &QueryAstSummary,
        estimated_scanned_series: u64,
        requested_memory_bytes: Option<usize>,
    ) -> Result<RoutedHttpQuery>
    where
        H: IntoIterator<Item = (K, V)> + Clone,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        let extracted = extract_http_route(raw_uri, headers.clone())?;

        // RTR-DEF-2: When BOTH an HTTP entry channel supplied `extracted_rk` AND `wildcard_override` is `Some(...)`,
        // anything other than `SingleRoute(Some(extracted_rk))` is a cross-channel conflict (`400 Bad Request`).
        if let (Some(override_req), Some(extracted_rk)) = (&wildcard_override, &extracted.route_key)
        {
            if override_req != &QueryScopeRequest::SingleRoute(Some(extracted_rk.clone())) {
                let mut entries: Vec<ConflictingRouteKeyEntry> = extracted
                    .sources
                    .iter()
                    .map(|&source| ConflictingRouteKeyEntry {
                        source,
                        value: extracted_rk.as_str().to_owned(),
                    })
                    .collect();
                entries.push(ConflictingRouteKeyEntry {
                    source: RouteKeySource::QueryScopeOverride,
                    value: override_req.describe_target(),
                });
                return Err(RouterError::ConflictingRouteKeys { entries });
            }
        }

        let bearer = extract_bearer_token(headers)?;
        let scope_req = wildcard_override
            .unwrap_or_else(|| QueryScopeRequest::SingleRoute(extracted.route_key.clone()));
        let auth =
            self.auth_policy
                .authorize_read(&scope_req, bearer.as_deref(), &self.snapshot)?;
        let viewer = auth.viewer_privilege();
        let permit = self
            .quotas
            .admit_query(
                &auth.authorized_scopes,
                auth.tenant_namespace.as_deref(),
                estimated_scanned_series,
                requested_memory_bytes,
            )
            .map_err(|e| e.sanitized_for(viewer))?;
        let budget_bytes = permit.memory_tracker.hard_budget_bytes();
        match plan_query_fanout(
            &auth,
            start_ms,
            end_ms,
            lookback_ms,
            min_visible_seq,
            ast,
            budget_bytes,
            &self.snapshot,
        ) {
            Ok(plan) => {
                let passthrough_scope_org_id = auth.passthrough_scope_org_id.clone();
                Ok(RoutedHttpQuery {
                    extracted,
                    auth,
                    passthrough_scope_org_id,
                    permit,
                    plan,
                })
            }
            Err(err) => {
                self.quotas.release_query(permit);
                Err(err.sanitized_for(viewer))
            }
        }
    }

    /// Client-facing HTTP PromQL query wrapper returning a tenant-redacted [`ClientErrorResponse`] on failure (RTR-DEF-4).
    #[allow(clippy::too_many_arguments)]
    pub fn route_http_query_client<H, K, V>(
        &mut self,
        raw_uri: &str,
        headers: H,
        wildcard_override: Option<QueryScopeRequest>,
        start_ms: i64,
        end_ms: i64,
        lookback_ms: i64,
        min_visible_seq: Option<TabletSeq>,
        ast: &QueryAstSummary,
        estimated_scanned_series: u64,
        requested_memory_bytes: Option<usize>,
    ) -> std::result::Result<RoutedHttpQuery, ClientErrorResponse>
    where
        H: IntoIterator<Item = (K, V)> + Clone,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        let anon_viewer = ViewerPrivilege::Tenant {
            authorized_scopes: &[],
        };
        let extracted = extract_http_route(raw_uri, headers.clone())
            .map_err(|e| e.to_client_response(anon_viewer))?;
        if let (Some(override_req), Some(extracted_rk)) = (&wildcard_override, &extracted.route_key)
        {
            if override_req != &QueryScopeRequest::SingleRoute(Some(extracted_rk.clone())) {
                let mut entries: Vec<ConflictingRouteKeyEntry> = extracted
                    .sources
                    .iter()
                    .map(|&source| ConflictingRouteKeyEntry {
                        source,
                        value: extracted_rk.as_str().to_owned(),
                    })
                    .collect();
                entries.push(ConflictingRouteKeyEntry {
                    source: RouteKeySource::QueryScopeOverride,
                    value: override_req.describe_target(),
                });
                return Err(
                    RouterError::ConflictingRouteKeys { entries }.to_client_response(anon_viewer)
                );
            }
        }
        let bearer =
            extract_bearer_token(headers).map_err(|e| e.to_client_response(anon_viewer))?;
        let scope_req = wildcard_override
            .unwrap_or_else(|| QueryScopeRequest::SingleRoute(extracted.route_key.clone()));
        let auth = self
            .auth_policy
            .authorize_read(&scope_req, bearer.as_deref(), &self.snapshot)
            .map_err(|e| e.to_client_response(anon_viewer))?;
        let viewer = auth.viewer_privilege();
        let permit = self
            .quotas
            .admit_query(
                &auth.authorized_scopes,
                auth.tenant_namespace.as_deref(),
                estimated_scanned_series,
                requested_memory_bytes,
            )
            .map_err(|e| e.to_client_response(viewer))?;
        let budget_bytes = permit.memory_tracker.hard_budget_bytes();
        match plan_query_fanout(
            &auth,
            start_ms,
            end_ms,
            lookback_ms,
            min_visible_seq,
            ast,
            budget_bytes,
            &self.snapshot,
        ) {
            Ok(plan) => {
                let passthrough_scope_org_id = auth.passthrough_scope_org_id.clone();
                Ok(RoutedHttpQuery {
                    extracted,
                    auth,
                    passthrough_scope_org_id,
                    permit,
                    plan,
                })
            }
            Err(err) => {
                self.quotas.release_query(permit);
                Err(err.to_client_response(viewer))
            }
        }
    }
}
