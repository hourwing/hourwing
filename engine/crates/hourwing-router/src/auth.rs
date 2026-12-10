// SPDX-License-Identifier: Apache-2.0
//! Relaxed vs. multi-tenant strict authentication/authorization gate (`AuthPolicy`),
//! `<tenant>:*` fanout expansion, and §3.3 ③ diagnostic / D7 `CoverageGap` sanitization filters.

use crate::error::{
    format_shard_partition_ref, AdminGapDiagnostics, Result, RouterError, SanitizedCoverageGap,
    SanitizedGapKind, ViewerPrivilege,
};
use crate::route_key::{
    validate_route_segment, RouteKey, RESERVED_DEFAULT_NAMESPACE, RESERVED_PLATFORM_KEY,
};
use crate::topology::RoutingTableSnapshot;
use hashbrown::HashMap;
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageGap, GapDisposition, ScopeId, SeriesDef, TimeRange,
};
use std::collections::BTreeMap;

/// HTTP `Authorization` header name.
pub const HEADER_AUTHORIZATION: &str = "Authorization";

/// Allowed operation class on a [`ScopeGrant`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AccessMode {
    Read,
    Write,
    ReadWrite,
}

impl AccessMode {
    #[inline]
    pub const fn allows_read(self) -> bool {
        matches!(self, Self::Read | Self::ReadWrite)
    }

    #[inline]
    pub const fn allows_write(self) -> bool {
        matches!(self, Self::Write | Self::ReadWrite)
    }
}

/// Token-bound authorization rule (Spec §3.3 ② & ③).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScopeGrant {
    /// Exact single `RouteKey` grant (e.g. `acme:pay` or `cmdb`).
    Exact { key: RouteKey, access: AccessMode },
    /// Tenant namespace wildcard `<tenant>:*` covering `<tenant>` and all `<tenant>:<subkey>`.
    NamespaceWildcard {
        namespace: String,
        access: AccessMode,
    },
    /// Explicit cluster-wide / `ScopeId::PLATFORM (1)` administrator privilege.
    PlatformAdmin { access: AccessMode },
}

impl ScopeGrant {
    /// Constructs a validated `<tenant>:*` wildcard grant, rejecting reserved `default` / `platform` namespaces.
    pub fn namespace_wildcard(namespace: &str, access: AccessMode) -> Result<Self> {
        validate_route_segment(namespace, namespace)?;
        if namespace.eq_ignore_ascii_case(RESERVED_DEFAULT_NAMESPACE)
            || namespace.eq_ignore_ascii_case(RESERVED_PLATFORM_KEY)
        {
            return Err(RouterError::ReservedRouteKey {
                key: format!("{namespace}:*"),
                reason: "reserved system namespace cannot be used in a tenant wildcard grant",
            });
        }
        Ok(Self::NamespaceWildcard {
            namespace: namespace.to_owned(),
            access,
        })
    }

    #[inline]
    pub const fn access_mode(&self) -> AccessMode {
        match self {
            Self::Exact { access, .. }
            | Self::NamespaceWildcard { access, .. }
            | Self::PlatformAdmin { access } => *access,
        }
    }

    fn matches_route_key(&self, target: &RouteKey) -> bool {
        match self {
            Self::Exact { key, .. } => key == target,
            Self::NamespaceWildcard { namespace, .. } => {
                !target.is_reserved_system_namespace() && target.namespace() == namespace
            }
            Self::PlatformAdmin { .. } => true,
        }
    }

    fn matches_namespace_fanout(&self, target_namespace: &str) -> bool {
        match self {
            Self::Exact { .. } => false,
            Self::NamespaceWildcard { namespace, .. } => namespace == target_namespace,
            Self::PlatformAdmin { .. } => true,
        }
    }
}

/// Authenticated caller identity and attached [`ScopeGrant`] set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokenPrincipal {
    pub principal_id: String,
    pub grants: Vec<ScopeGrant>,
}

impl TokenPrincipal {
    pub fn new(principal_id: impl Into<String>, grants: Vec<ScopeGrant>) -> Self {
        Self {
            principal_id: principal_id.into(),
            grants,
        }
    }

    #[inline]
    pub fn has_platform_admin_read(&self) -> bool {
        self.grants
            .iter()
            .any(|g| matches!(g, ScopeGrant::PlatformAdmin { access } if access.allows_read()))
    }

    #[inline]
    pub fn has_platform_admin_write(&self) -> bool {
        self.grants
            .iter()
            .any(|g| matches!(g, ScopeGrant::PlatformAdmin { access } if access.allows_write()))
    }
}

/// Scope selector requested by a read / discovery / diagnostic query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueryScopeRequest {
    /// Uses the `Option<RouteKey>` extracted from the HTTP request (`None` -> `DEFAULT` in relaxed mode, `401` in strict mode).
    SingleRoute(Option<RouteKey>),
    /// Explicit `<tenant>:*` cross-subproject fanout strictly confined within `namespace`.
    NamespaceWildcard(String),
    /// Explicit cluster-wide cross-tenant query (`PlatformAdmin` only).
    ClusterWide,
}

impl QueryScopeRequest {
    /// Human-readable target label reported in [`RouterError::ConflictingRouteKeys`] when an override
    /// disagrees with an HTTP-extracted `RouteKey` (RTR-DEF-2).
    pub fn describe_target(&self) -> String {
        match self {
            Self::SingleRoute(Some(rk)) => rk.as_str().to_owned(),
            Self::SingleRoute(None) => "<none>".to_owned(),
            Self::NamespaceWildcard(ns) => format!("{ns}:*"),
            Self::ClusterWide => "*".to_owned(),
        }
    }
}

/// Verified write context for a single `ScopeId`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizedWriteContext {
    pub principal_id: Option<String>,
    pub scope_id: ScopeId,
    pub route_key: Option<RouteKey>,
    /// Top-level `<namespace>` for `<tenant>:*` aggregate quota enforcement (`None` for `DEFAULT`/`PLATFORM`).
    pub tenant_namespace: Option<String>,
    /// Auth-bound M2 federation passthrough `X-Scope-OrgID` (`Some` ONLY for verified user/tenant keys, `None` for `DEFAULT`/`PLATFORM`, RTR-DEF-2).
    pub passthrough_scope_org_id: Option<String>,
    pub is_platform_admin: bool,
}

impl AuthorizedWriteContext {
    #[inline]
    pub fn viewer_privilege(&self) -> ViewerPrivilege<'_> {
        if self.is_platform_admin {
            ViewerPrivilege::PlatformAdmin
        } else {
            ViewerPrivilege::Tenant {
                authorized_scopes: std::slice::from_ref(&self.scope_id),
            }
        }
    }
}

/// Verified read / discovery / diagnostic context holding the caller's exact authorized `ScopeId` set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizedReadContext {
    pub principal_id: Option<String>,
    /// Sorted, deduplicated `ScopeId`s this request is permitted to read.
    pub authorized_scopes: Vec<ScopeId>,
    /// Populated when scoped to a single tenant namespace (`Exact` user key or `NamespaceWildcard`).
    pub tenant_namespace: Option<String>,
    /// Auth-bound M2 federation passthrough `X-Scope-OrgID` (`Some(<route_key>)` or `Some(<tenant>)` ONLY after
    /// `AuthPolicy` verification; strictly `None` for `DEFAULT`, `PLATFORM`, and `ClusterWide`, RTR-DEF-2).
    pub passthrough_scope_org_id: Option<String>,
    pub is_platform_admin: bool,
}

impl AuthorizedReadContext {
    /// Returns `true` iff `scope_id` is in this request's `authorized_scopes` (O(log N) binary search).
    #[inline]
    pub fn allows_scope(&self, scope_id: ScopeId) -> bool {
        self.authorized_scopes.binary_search(&scope_id).is_ok()
    }

    #[inline]
    pub fn viewer_privilege(&self) -> ViewerPrivilege<'_> {
        if self.is_platform_admin {
            ViewerPrivilege::PlatformAdmin
        } else {
            ViewerPrivilege::Tenant {
                authorized_scopes: &self.authorized_scopes,
            }
        }
    }
}

/// Extracts a `Bearer <token>` secret from HTTP headers (case-insensitive `Authorization` header and `Bearer` scheme).
pub fn extract_bearer_token<H, K, V>(headers: H) -> Result<Option<String>>
where
    H: IntoIterator<Item = (K, V)>,
    K: AsRef<[u8]>,
    V: AsRef<[u8]>,
{
    let mut found: Option<String> = None;
    for (name_ref, value_ref) in headers {
        if !name_ref
            .as_ref()
            .eq_ignore_ascii_case(HEADER_AUTHORIZATION.as_bytes())
        {
            continue;
        }
        let raw =
            std::str::from_utf8(value_ref.as_ref()).map_err(|_| RouterError::Unauthorized {
                reason: "Authorization header is not valid UTF-8",
            })?;
        let trimmed = raw.trim_matches([' ', '\t']);
        let Some((scheme, rest)) = trimmed.split_once(' ') else {
            return Err(RouterError::Unauthorized {
                reason: "Authorization header must use 'Bearer <token>' format",
            });
        };
        if !scheme.eq_ignore_ascii_case("bearer") {
            return Err(RouterError::Unauthorized {
                reason: "unsupported Authorization scheme; expected Bearer",
            });
        }
        let token = rest.trim_matches([' ', '\t']);
        if token.is_empty() {
            return Err(RouterError::Unauthorized {
                reason: "Bearer token is empty",
            });
        }
        if let Some(prev) = &found {
            if prev != token {
                return Err(RouterError::Unauthorized {
                    reason: "multiple conflicting Authorization headers",
                });
            }
        } else {
            found = Some(token.to_owned());
        }
    }
    Ok(found)
}

/// Configurable authentication and multi-tenant isolation gate (`require_route_key: bool`, Spec §3.3 ②).
#[derive(Clone)]
pub struct AuthPolicy {
    pub require_route_key: bool,
    tokens: HashMap<String, TokenPrincipal>,
}

impl std::fmt::Debug for AuthPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthPolicy")
            .field("require_route_key", &self.require_route_key)
            .field("token_count", &self.tokens.len())
            .finish()
    }
}

impl AuthPolicy {
    /// Allows cluster-wide service diagnostics only to read administrators in strict mode.
    pub fn authorize_diagnostics(&self, token: Option<&str>) -> Result<()> {
        if self.require_route_key
            && !self
                .authenticate_token(token)?
                .is_some_and(TokenPrincipal::has_platform_admin_read)
        {
            return Err(RouterError::Forbidden {
                reason: "cluster diagnostics require platform read access",
            });
        }
        Ok(())
    }

    /// Relaxed single-organization default (`require_route_key = false`): missing `RouteKey` maps to `ScopeId::DEFAULT (0)`.
    pub fn relaxed() -> Self {
        Self {
            require_route_key: false,
            tokens: HashMap::new(),
        }
    }

    /// Strict multi-tenant mode (`require_route_key = true`): rejects missing `RouteKey` or missing token with `401`,
    /// and enforces token grant checks before any `ScopeId` resolution (`403` on unauthorized target).
    pub fn strict() -> Self {
        Self {
            require_route_key: true,
            tokens: HashMap::new(),
        }
    }

    pub fn new(require_route_key: bool) -> Self {
        Self {
            require_route_key,
            tokens: HashMap::new(),
        }
    }

    /// Registers a bearer token and its [`TokenPrincipal`] grants.
    pub fn register_token(
        &mut self,
        bearer_token: impl Into<String>,
        principal: TokenPrincipal,
    ) -> &mut Self {
        self.tokens.insert(bearer_token.into(), principal);
        self
    }

    fn authenticate_token(&self, bearer_token: Option<&str>) -> Result<Option<&TokenPrincipal>> {
        match bearer_token {
            Some(tok) => {
                let principal = self.tokens.get(tok).ok_or(RouterError::Unauthorized {
                    reason: "invalid or unknown Bearer token",
                })?;
                Ok(Some(principal))
            }
            None => {
                if self.require_route_key {
                    Err(RouterError::Unauthorized {
                        reason: "missing Bearer token in strict multi-tenant mode",
                    })
                } else {
                    Ok(None)
                }
            }
        }
    }

    /// Authorizes a write request and resolves its target `ScopeId` from `snapshot`.
    ///
    /// Security invariant: authorization is verified BEFORE `snapshot.resolve_scope_id` so an attacker
    /// cannot enumerate other tenants' `RouteKey`s by distinguishing `403 Forbidden` from `404 Not Found`.
    pub fn authorize_write(
        &self,
        route_key: Option<&RouteKey>,
        bearer_token: Option<&str>,
        snapshot: &RoutingTableSnapshot,
    ) -> Result<AuthorizedWriteContext> {
        let principal = self.authenticate_token(bearer_token)?;

        let Some(rk) = route_key else {
            if self.require_route_key {
                return Err(RouterError::Unauthorized {
                    reason: "missing RouteKey in strict multi-tenant mode",
                });
            }
            // Relaxed mode (`require_route_key = false`): if a token WAS supplied, require PlatformAdmin to write DEFAULT;
            // if anonymous internal scrape, route to `ScopeId::DEFAULT (0)`.
            if let Some(p) = principal {
                if !p.has_platform_admin_write() {
                    return Err(RouterError::Forbidden {
                        reason: "authenticated non-admin token must specify an authorized RouteKey",
                    });
                }
            }
            return Ok(AuthorizedWriteContext {
                principal_id: principal.map(|p| p.principal_id.clone()),
                scope_id: ScopeId::DEFAULT,
                route_key: None,
                tenant_namespace: None,
                passthrough_scope_org_id: None,
                is_platform_admin: principal.is_some_and(TokenPrincipal::has_platform_admin_write),
            });
        };

        let is_admin_write = principal.is_some_and(TokenPrincipal::has_platform_admin_write);
        rk.validate_external_access(is_admin_write)?;

        if let Some(p) = principal {
            let permitted = p
                .grants
                .iter()
                .any(|g| g.access_mode().allows_write() && g.matches_route_key(rk));
            if !permitted {
                return Err(RouterError::Forbidden {
                    reason: "token does not grant write access to target RouteKey",
                });
            }
        }

        let scope_id = snapshot.resolve_scope_id(rk)?;
        let is_user_key = !rk.is_reserved_system_namespace();
        let tenant_namespace = is_user_key.then(|| rk.namespace().to_owned());
        let passthrough_scope_org_id = is_user_key.then(|| rk.as_str().to_owned());

        Ok(AuthorizedWriteContext {
            principal_id: principal.map(|p| p.principal_id.clone()),
            scope_id,
            route_key: Some(rk.clone()),
            tenant_namespace,
            passthrough_scope_org_id,
            is_platform_admin: is_admin_write,
        })
    }

    /// Authorizes a read / discovery / diagnostic request and resolves the exact permitted `[ScopeId...]` fanout set.
    pub fn authorize_read(
        &self,
        request: &QueryScopeRequest,
        bearer_token: Option<&str>,
        snapshot: &RoutingTableSnapshot,
    ) -> Result<AuthorizedReadContext> {
        let principal = self.authenticate_token(bearer_token)?;
        let is_admin_read = principal.is_some_and(TokenPrincipal::has_platform_admin_read);

        match request {
            QueryScopeRequest::SingleRoute(None) => {
                if self.require_route_key {
                    return Err(RouterError::Unauthorized {
                        reason: "missing RouteKey in strict multi-tenant mode",
                    });
                }
                if let Some(p) = principal {
                    if !is_admin_read {
                        return Err(RouterError::Forbidden {
                            reason:
                                "authenticated non-admin token must specify an authorized RouteKey",
                        });
                    }
                    let _ = p;
                }
                Ok(AuthorizedReadContext {
                    principal_id: principal.map(|p| p.principal_id.clone()),
                    authorized_scopes: vec![ScopeId::DEFAULT],
                    tenant_namespace: None,
                    passthrough_scope_org_id: None,
                    is_platform_admin: is_admin_read,
                })
            }
            QueryScopeRequest::SingleRoute(Some(rk)) => {
                rk.validate_external_access(is_admin_read)?;
                if let Some(p) = principal {
                    let permitted = p
                        .grants
                        .iter()
                        .any(|g| g.access_mode().allows_read() && g.matches_route_key(rk));
                    if !permitted {
                        return Err(RouterError::Forbidden {
                            reason: "token does not grant read access to target RouteKey",
                        });
                    }
                }
                let scope_id = snapshot.resolve_scope_id(rk)?;
                let is_user_key = !rk.is_reserved_system_namespace();
                let tenant_namespace = is_user_key.then(|| rk.namespace().to_owned());
                let passthrough_scope_org_id = is_user_key.then(|| rk.as_str().to_owned());
                Ok(AuthorizedReadContext {
                    principal_id: principal.map(|p| p.principal_id.clone()),
                    authorized_scopes: vec![scope_id],
                    tenant_namespace,
                    passthrough_scope_org_id,
                    is_platform_admin: is_admin_read,
                })
            }
            QueryScopeRequest::NamespaceWildcard(ns) => {
                validate_route_segment(ns, ns)?;
                if ns.eq_ignore_ascii_case(RESERVED_DEFAULT_NAMESPACE)
                    || ns.eq_ignore_ascii_case(RESERVED_PLATFORM_KEY)
                {
                    return Err(RouterError::ReservedRouteKey {
                        key: format!("{ns}:*"),
                        reason: "reserved system namespace cannot be queried via wildcard fanout",
                    });
                }
                let Some(p) = principal else {
                    if self.require_route_key {
                        return Err(RouterError::Unauthorized {
                            reason: "namespace wildcard fanout requires Bearer token",
                        });
                    }
                    return Err(RouterError::Forbidden {
                        reason:
                            "namespace wildcard '<tenant>:*' fanout requires explicit token grant",
                    });
                };
                let permitted = p
                    .grants
                    .iter()
                    .any(|g| g.access_mode().allows_read() && g.matches_namespace_fanout(ns));
                if !permitted {
                    return Err(RouterError::Forbidden {
                        reason:
                            "token does not hold '<tenant>:*' wildcard grant for target namespace",
                    });
                }
                let scopes = snapshot.scopes_in_namespace(ns).to_vec();
                Ok(AuthorizedReadContext {
                    principal_id: Some(p.principal_id.clone()),
                    authorized_scopes: scopes,
                    tenant_namespace: Some(ns.clone()),
                    passthrough_scope_org_id: Some(ns.clone()),
                    is_platform_admin: is_admin_read,
                })
            }
            QueryScopeRequest::ClusterWide => {
                let Some(p) = principal else {
                    return if self.require_route_key {
                        Err(RouterError::Unauthorized {
                            reason: "cluster-wide query requires PlatformAdmin Bearer token",
                        })
                    } else {
                        Err(RouterError::Forbidden {
                            reason:
                                "cluster-wide cross-tenant query requires PlatformAdmin privilege",
                        })
                    };
                };
                if !is_admin_read {
                    return Err(RouterError::Forbidden {
                        reason: "cluster-wide cross-tenant query requires PlatformAdmin privilege",
                    });
                }
                Ok(AuthorizedReadContext {
                    principal_id: Some(p.principal_id.clone()),
                    authorized_scopes: snapshot.all_registered_scopes(),
                    tenant_namespace: None,
                    passthrough_scope_org_id: None,
                    is_platform_admin: true,
                })
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Diagnostic & Error Sanitization Filters (Spec §3.3 ③)
// ---------------------------------------------------------------------------

/// One per-scope cardinality contribution inside [`RawTsdbStatusReport`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedStatEntry {
    pub scope_id: ScopeId,
    pub name: String,
    pub count: u64,
}

/// Per-scope resource summary inside [`RawTsdbStatusReport`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScopeResourceSummary {
    pub active_series: u64,
    pub total_label_value_pairs: u64,
    pub head_memory_bytes: u64,
}

/// Cluster-internal physical storage metrics exposed ONLY to `PlatformAdmin` callers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterPhysicalInternals {
    pub total_nodes: usize,
    pub total_physical_parts: u64,
    pub shared_wal_segments: u64,
}

/// Unfiltered node/cluster `/tsdb-status` telemetry collected across tablets containing multiple tenants.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawTsdbStatusReport {
    pub per_scope_summary: BTreeMap<ScopeId, ScopeResourceSummary>,
    pub series_count_by_metric_name: Vec<ScopedStatEntry>,
    pub label_value_count_by_label_name: Vec<ScopedStatEntry>,
    pub series_count_by_label_value_pair: Vec<ScopedStatEntry>,
    pub physical_internals: Option<ClusterPhysicalInternals>,
}

/// Public `(name, count)` ranking entry after scope filtering and aggregation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedCardinalityStat {
    pub name: String,
    pub count: u64,
}

/// Tenant-isolated `/tsdb-status` response guaranteed free of cross-tenant metric names,
/// label values, series totals, or unauthorized physical shard internals (Spec §3.3 ③).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SanitizedTsdbStatusReport {
    pub total_series: u64,
    pub total_label_value_pairs: u64,
    pub head_memory_bytes: u64,
    pub series_count_by_metric_name: Vec<RankedCardinalityStat>,
    pub label_value_count_by_label_name: Vec<RankedCardinalityStat>,
    pub series_count_by_label_value_pair: Vec<RankedCardinalityStat>,
    /// Strictly `None` for every non-`PlatformAdmin` caller.
    pub physical_internals: Option<ClusterPhysicalInternals>,
}

fn aggregate_scoped_ranking(
    ctx: &AuthorizedReadContext,
    entries: &[ScopedStatEntry],
    top_n: usize,
) -> Vec<RankedCardinalityStat> {
    if top_n == 0 {
        return Vec::new();
    }
    let mut merged: BTreeMap<&str, u64> = BTreeMap::new();
    for item in entries {
        if ctx.allows_scope(item.scope_id) && item.count > 0 {
            let acc = merged.entry(item.name.as_str()).or_insert(0);
            *acc = acc.saturating_add(item.count);
        }
    }
    let mut ranked: Vec<RankedCardinalityStat> = merged
        .into_iter()
        .map(|(name, count)| RankedCardinalityStat {
            name: name.to_owned(),
            count,
        })
        .collect();
    // Deterministic Prometheus `/tsdb-status` order: descending count, then ascending lexicographic name.
    ranked.sort_unstable_by(|a, b| b.count.cmp(&a.count).then_with(|| a.name.cmp(&b.name)));
    ranked.truncate(top_n);
    ranked
}

/// Stateless hard-isolation filter for `/tsdb-status`, label/series discovery, and D7 `CoverageGap` errors (§3.3 ③).
pub struct DiagnosticFilter;

impl DiagnosticFilter {
    /// Filters and re-aggregates `/tsdb-status` strictly over `ctx.authorized_scopes`, stripping
    /// all metrics, label names/values, series counts, and physical internals of other tenants.
    pub fn sanitize_tsdb_status(
        ctx: &AuthorizedReadContext,
        raw: &RawTsdbStatusReport,
        top_n: usize,
    ) -> SanitizedTsdbStatusReport {
        let mut total_series = 0u64;
        let mut total_pairs = 0u64;
        let mut memory_bytes = 0u64;

        for (&scope_id, summary) in &raw.per_scope_summary {
            if ctx.allows_scope(scope_id) {
                total_series = total_series.saturating_add(summary.active_series);
                total_pairs = total_pairs.saturating_add(summary.total_label_value_pairs);
                memory_bytes = memory_bytes.saturating_add(summary.head_memory_bytes);
            }
        }

        SanitizedTsdbStatusReport {
            total_series,
            total_label_value_pairs: total_pairs,
            head_memory_bytes: memory_bytes,
            series_count_by_metric_name: aggregate_scoped_ranking(
                ctx,
                &raw.series_count_by_metric_name,
                top_n,
            ),
            label_value_count_by_label_name: aggregate_scoped_ranking(
                ctx,
                &raw.label_value_count_by_label_name,
                top_n,
            ),
            series_count_by_label_value_pair: aggregate_scoped_ranking(
                ctx,
                &raw.series_count_by_label_value_pair,
                top_n,
            ),
            physical_internals: if ctx.is_platform_admin {
                raw.physical_internals.clone()
            } else {
                None
            },
        }
    }

    /// Filters `SeriesDef` records from shared or dedicated tablets strictly to `ctx.authorized_scopes`
    /// and strips internal `(ScopeId, SeriesId, OriginSeq)` metadata for `/api/v1/series`.
    pub fn filter_series_discovery<'a, I>(
        ctx: &AuthorizedReadContext,
        defs: I,
    ) -> Vec<Vec<CanonicalLabel>>
    where
        I: IntoIterator<Item = &'a SeriesDef>,
    {
        let mut out: Vec<Vec<CanonicalLabel>> = defs
            .into_iter()
            .filter(|def| ctx.allows_scope(def.scope_id))
            .map(|def| def.canonical_labels.clone())
            .collect();
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Filters `(ScopeId, value)` pairs for `/api/v1/labels`, `/api/v1/label/<name>/values`, and `/api/v1/metadata`,
    /// returning sorted unique values strictly within `ctx.authorized_scopes`.
    pub fn filter_scoped_values<T, I>(ctx: &AuthorizedReadContext, items: I) -> Vec<T>
    where
        T: Ord,
        I: IntoIterator<Item = (ScopeId, T)>,
    {
        let mut out: Vec<T> = items
            .into_iter()
            .filter_map(|(scope_id, value)| ctx.allows_scope(scope_id).then_some(value))
            .collect();
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Sanitizes raw D7 `CoverageGap` reports according to `ctx` (§3.3 ③, RTR-DEF-4):
    /// 1. Computes the exact sub-intervals within `query_range` during which `ctx.authorized_scopes`
    ///    actually own `(gap.scope_group, gap.tablet_id)` (respecting `T_switch` promotion cutovers!),
    ///    dropping any gap on a tablet or timestamp sub-interval not owned by this caller;
    /// 2. Intersects `missing_time_ranges` with those owned sub-intervals and drops empty intersections;
    /// 3. Replaces raw `(ScopeGroupId, TabletId, Epoch, NodeId, missing_seq_ranges)` with an opaque
    ///    per-tenant `partition_ref` (`shard-<hex>`) for non-admin callers so cross-tenant write sequence
    ///    numbers and node topology are never leaked.
    pub fn sanitize_coverage_gaps(
        ctx: &AuthorizedReadContext,
        snapshot: &RoutingTableSnapshot,
        query_range: TimeRange,
        raw_gaps: &[CoverageGap],
    ) -> Vec<SanitizedCoverageGap> {
        let mut sanitized = Vec::new();
        for gap in raw_gaps {
            let owned_windows = if ctx.is_platform_admin {
                vec![query_range]
            } else {
                snapshot.owned_time_ranges_for_tablet(
                    gap.scope_group,
                    gap.tablet_id,
                    &ctx.authorized_scopes,
                    query_range,
                )
            };
            if owned_windows.is_empty() {
                continue;
            }

            let mut clipped_times: Vec<TimeRange> = Vec::new();
            for missing in &gap.missing_time_ranges {
                for owned in &owned_windows {
                    if let Some(inter) = missing.intersect(*owned) {
                        clipped_times.push(inter);
                    }
                }
            }
            if clipped_times.is_empty() {
                continue;
            }
            clipped_times.sort_unstable_by_key(|r| (r.min_ts, r.max_ts));
            let mut merged_times: Vec<TimeRange> = Vec::with_capacity(clipped_times.len());
            for r in clipped_times {
                if let Some(last) = merged_times.last_mut() {
                    if i128::from(last.max_ts) + 1 >= i128::from(r.min_ts) {
                        last.max_ts = last.max_ts.max(r.max_ts);
                        continue;
                    }
                }
                merged_times.push(r);
            }

            let (kind, source_node) = match &gap.disposition {
                GapDisposition::RepairInProgressCanFallback { source_node } => (
                    SanitizedGapKind::RepairInProgress,
                    source_node.is_valid().then_some(*source_node),
                ),
                GapDisposition::PeerTemporarilyOffline { source_node } => (
                    SanitizedGapKind::TemporarilyUnavailable,
                    source_node.is_valid().then_some(*source_node),
                ),
                GapDisposition::PermanentDataLoss { source_node, .. } => (
                    SanitizedGapKind::ConfirmedDataLoss,
                    source_node.is_valid().then_some(*source_node),
                ),
            };

            let partition_ref = format_shard_partition_ref(
                ctx.is_platform_admin,
                &ctx.authorized_scopes,
                gap.scope_group,
                gap.tablet_id,
            );

            let admin_diagnostics = ctx.is_platform_admin.then_some(AdminGapDiagnostics {
                scope_group: gap.scope_group,
                tablet_id: gap.tablet_id,
                epoch: gap.epoch,
                source_node,
                missing_seq_count: gap.missing_seq_ranges.len(),
            });

            sanitized.push(SanitizedCoverageGap {
                partition_ref,
                missing_time_ranges: merged_times,
                kind,
                admin_diagnostics,
            });
        }
        sanitized
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::topology::{RoutingTableBuilder, ScopeGroupTopology};
    use hourwing_tablet_contract::{Epoch, NodeId, ScopeGroupId, TabletSeq};

    #[test]
    fn bearer_extraction_rejects_non_bearer_empty_and_conflicting_headers() {
        assert_eq!(
            extract_bearer_token([("Authorization", "Basic dXNlcjpwYXNz")])
                .expect_err("basic")
                .http_status_code(),
            401
        );
        assert_eq!(
            extract_bearer_token([("Authorization", "Bearer    ")])
                .expect_err("empty")
                .http_status_code(),
            401
        );
        assert_eq!(
            extract_bearer_token([
                ("Authorization", "Bearer tok-1"),
                ("authorization", "Bearer tok-2"),
            ])
            .expect_err("conflict")
            .http_status_code(),
            401
        );
    }

    #[test]
    fn relaxed_mode_blocks_authenticated_non_admin_from_implicitly_hitting_default_scope() {
        let shared = ScopeGroupTopology::uniform(
            ScopeGroupId::SHARED,
            32,
            1,
            &[NodeId(1)],
            Epoch(1),
            TabletSeq(1),
        )
        .expect("shared");
        let mut b = RoutingTableBuilder::new(1);
        b.add_scope_group(shared);
        let snap = b.build().expect("snap");

        let mut policy = AuthPolicy::relaxed();
        policy.register_token(
            "tok-tenant",
            TokenPrincipal::new(
                "acme",
                vec![ScopeGrant::namespace_wildcard("acme", AccessMode::ReadWrite).expect("g")],
            ),
        );
        assert_eq!(
            policy
                .authorize_write(None, Some("tok-tenant"), &snap)
                .expect_err("non-admin default")
                .http_status_code(),
            403
        );
    }

    #[test]
    fn tsdb_status_ranking_sorts_by_count_desc_then_name_asc() {
        let ctx = AuthorizedReadContext {
            principal_id: None,
            authorized_scopes: vec![ScopeId(2), ScopeId(3)],
            tenant_namespace: Some("acme".to_owned()),
            passthrough_scope_org_id: Some("acme".to_owned()),
            is_platform_admin: false,
        };
        let raw = RawTsdbStatusReport {
            per_scope_summary: BTreeMap::new(),
            series_count_by_metric_name: vec![
                ScopedStatEntry {
                    scope_id: ScopeId(2),
                    name: "zeta".to_owned(),
                    count: 10,
                },
                ScopedStatEntry {
                    scope_id: ScopeId(3),
                    name: "alpha".to_owned(),
                    count: 10,
                },
                ScopedStatEntry {
                    scope_id: ScopeId(2),
                    name: "top_metric".to_owned(),
                    count: 15,
                },
                ScopedStatEntry {
                    scope_id: ScopeId(3),
                    name: "top_metric".to_owned(),
                    count: 10,
                },
            ],
            label_value_count_by_label_name: Vec::new(),
            series_count_by_label_value_pair: Vec::new(),
            physical_internals: None,
        };
        let sanitized = DiagnosticFilter::sanitize_tsdb_status(&ctx, &raw, 2);
        assert_eq!(
            sanitized.series_count_by_metric_name,
            vec![
                RankedCardinalityStat {
                    name: "top_metric".to_owned(),
                    count: 25,
                },
                RankedCardinalityStat {
                    name: "alpha".to_owned(),
                    count: 10,
                },
            ]
        );
    }
}
