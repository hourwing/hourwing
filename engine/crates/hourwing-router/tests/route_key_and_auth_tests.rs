// SPDX-License-Identifier: Apache-2.0
//! Unit tests for `RouteKey` syntax, 3-channel HTTP extraction, strict/relaxed `AuthPolicy`,
//! anti-enumeration, and Spec §3.3 ③ diagnostic & `CoverageGap` sanitization.

use hourwing_router::{
    extract_bearer_token, extract_http_route, extract_http_route_checked, AccessMode, AuthPolicy,
    ClusterPhysicalInternals, DiagnosticFilter, HttpStatus, QueryScopeRequest, RawTsdbStatusReport,
    RouteKey, RouteKeySource, RouterError, RoutingTableBuilder, SanitizedGapKind, ScopeGrant,
    ScopeGroupTopology, ScopePlacement, ScopeResourceSummary, ScopedStatEntry, TokenPrincipal,
};
use hourwing_tablet_contract::{
    BackfillSourceState, CanonicalLabel, CoverageCheck, CoverageManifest, Epoch, NodeId, OriginSeq,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SlotId, SlotRange, TabletId, TabletSeq, TimeRange,
};

fn build_test_snapshot() -> hourwing_router::RoutingTableSnapshot {
    let nodes = [NodeId(1), NodeId(2), NodeId(3)];
    let shared_group = ScopeGroupTopology::uniform(
        ScopeGroupId::SHARED,
        32,
        100,
        &nodes,
        Epoch(1),
        TabletSeq(50),
    )
    .expect("shared group");
    let beta_dedicated =
        ScopeGroupTopology::uniform(ScopeGroupId(1), 32, 200, &nodes, Epoch(1), TabletSeq(80))
            .expect("dedicated group");

    let mut builder = RoutingTableBuilder::new(1);
    builder
        .add_scope_group(shared_group)
        .add_scope_group(beta_dedicated);
    builder
        .register_scope(
            RouteKey::parse_user_key("acme").expect("acme"),
            ScopeId(10),
            ScopePlacement::shared_k4(),
        )
        .expect("reg acme");
    builder
        .register_scope(
            RouteKey::parse_user_key("acme:pay").expect("acme:pay"),
            ScopeId(11),
            ScopePlacement::shared_k2(),
        )
        .expect("reg acme:pay");
    builder
        .register_scope(
            RouteKey::parse_user_key("acme:search").expect("acme:search"),
            ScopeId(12),
            ScopePlacement::shared_k2(),
        )
        .expect("reg acme:search");
    builder
        .register_scope(
            RouteKey::parse_user_key("acmecorp:billing").expect("acmecorp"),
            ScopeId(20),
            ScopePlacement::shared_k2(),
        )
        .expect("reg acmecorp");
    builder
        .register_scope(
            RouteKey::parse_user_key("beta:core").expect("beta:core"),
            ScopeId(30),
            ScopePlacement::Dedicated {
                group_id: ScopeGroupId(1),
            },
        )
        .expect("reg beta");
    builder.build().expect("snapshot")
}

#[test]
fn route_key_syntax_validates_two_segment_grammar_and_blocks_traversal_and_reserved_keys() {
    for valid in [
        "cmdb",
        "pay",
        "acme:pay",
        "acme:search",
        "org_1-a.prod:svc_2-b.v1",
        "T9:sub0",
    ] {
        let rk = RouteKey::parse_user_key(valid).expect(valid);
        assert_eq!(rk.as_str(), valid);
    }

    let split = RouteKey::parse_user_key("acme:pay").expect("split");
    assert_eq!(split.namespace(), "acme");
    assert_eq!(split.subkey(), Some("pay"));

    let single = RouteKey::parse_user_key("cmdb").expect("single");
    assert_eq!(single.namespace(), "cmdb");
    assert_eq!(single.subkey(), None);

    // Reject empty, multiple colons, path traversal, leading/trailing punctuation, and oversized keys.
    let long_seg = "a".repeat(65);
    let long_total = format!("{}:{}", "a".repeat(64), "b".repeat(64));
    for bad in [
        "",
        ":",
        ":pay",
        "acme:",
        "acme:pay:extra",
        ".",
        "..",
        "../etc",
        "acme:../secret",
        "acme..evil:pay",
        "acme/pay",
        "acme\\pay",
        "acme%2fpay",
        "-acme",
        "_acme",
        ".acme",
        "acme.",
        "acme:pay.",
        "acme pay",
        "acme\tpay",
        &long_seg,
        &long_total,
    ] {
        let err = RouteKey::parse(bad).expect_err(bad);
        assert_eq!(err.http_status(), HttpStatus::BadRequest, "case={bad}");
    }

    // Reserved system keys: `default` and `platform` cannot be registered as user keys.
    for reserved in [
        "default",
        "DEFAULT",
        "Default:sub",
        "platform",
        "PLATFORM",
        "platform:metrics",
    ] {
        let err = RouteKey::parse_user_key(reserved).expect_err(reserved);
        assert!(matches!(err, RouterError::ReservedRouteKey { .. }));
        assert_eq!(err.http_status_code(), 400);
    }

    // Exact `platform` is allowed ONLY when `allow_platform == true`.
    let plat = RouteKey::parse("platform").expect("platform syntax");
    assert!(plat.is_exact_platform());
    assert_eq!(
        plat.validate_external_access(false)
            .expect_err("non-admin")
            .http_status(),
        HttpStatus::Forbidden
    );
    assert!(plat.validate_external_access(true).is_ok());
}

#[test]
fn three_channel_extractor_restores_paths_and_rejects_any_disagreement_with_400() {
    // 1. URL `/r/<route_key>/api/v1/...` with query string + case-insensitive agreeing headers
    let ext = extract_http_route(
        "/r/acme:pay/api/v1/query_range?query=up&step=15s",
        [
            ("x-hourwing-route-key", " acme:pay "),
            ("X-SCOPE-ORGID", "acme:pay\t"),
        ],
    )
    .expect("3 agreeing channels");
    assert_eq!(
        ext.route_key.as_ref().map(RouteKey::as_str),
        Some("acme:pay")
    );
    assert_eq!(ext.canonical_path, "/api/v1/query_range");
    assert_eq!(ext.canonical_uri(), "/api/v1/query_range?query=up&step=15s");
    assert_eq!(
        ext.sources,
        vec![
            RouteKeySource::UrlPrefix,
            RouteKeySource::HourwingHeader,
            RouteKeySource::ScopeOrgIdHeader,
        ]
    );

    // 2. Non-`/api/v1` diagnostic path `/r/<route_key>/tsdb-status`
    let diag = extract_http_route("/r/acme:search/tsdb-status", Vec::<(&str, &str)>::new())
        .expect("diagnostic url");
    assert_eq!(
        diag.route_key.as_ref().map(RouteKey::as_str),
        Some("acme:search")
    );
    assert_eq!(diag.canonical_path, "/tsdb-status");

    // 3. Standard endpoints starting with `/r` (`/ready`, `/reload`, `/rules`) are NOT confused with `/r/`
    for plain in ["/ready", "/reload", "/api/v1/write", "/tsdb-status"] {
        let res = extract_http_route(plain, Vec::<(&str, &str)>::new()).expect(plain);
        assert!(res.route_key.is_none());
        assert_eq!(res.canonical_path, plain);
    }

    // 4. Malformed `/r/...` paths and path traversal attempts fail with 400
    for bad_uri in [
        "/r",
        "/r/",
        "/r/acme",
        "/r/acme/",
        "/r//api/v1/query",
        "/r/acme//api/v1/query",
        "/r/acme/../secret",
        "/r/acme/api/v1/%2e%2e/admin",
        "/r/default/api/v1/query",
        "/r/platform:sub/api/v1/query",
    ] {
        let err = extract_http_route(bad_uri, Vec::<(&str, &str)>::new()).expect_err(bad_uri);
        assert_eq!(err.http_status_code(), 400, "uri={bad_uri}");
    }

    // 5. Pairwise & 3-way conflicts immediately return `ConflictingRouteKeys` (400 Bad Request)
    let conflict_url_vs_org = extract_http_route(
        "/r/acme:pay/api/v1/write",
        [("X-Scope-OrgID", "acme:search")],
    )
    .expect_err("url vs X-Scope-OrgID");
    assert!(matches!(
        conflict_url_vs_org,
        RouterError::ConflictingRouteKeys { .. }
    ));
    assert_eq!(conflict_url_vs_org.http_status_code(), 400);

    let conflict_hdrs = extract_http_route(
        "/api/v1/write",
        [
            ("X-Hourwing-Route-Key", "acme:pay"),
            ("x-scope-orgid", "beta:core"),
        ],
    )
    .expect_err("header vs header");
    assert!(matches!(
        conflict_hdrs,
        RouterError::ConflictingRouteKeys { .. }
    ));
    assert_eq!(conflict_hdrs.http_status_code(), 400);

    let conflict_dup_hdr = extract_http_route(
        "/api/v1/query",
        [("X-Scope-OrgID", "acme:pay"), ("X-Scope-OrgID", "evil")],
    )
    .expect_err("duplicate header mismatch");
    assert!(matches!(
        conflict_dup_hdr,
        RouterError::ConflictingRouteKeys { .. }
    ));

    // `extract_http_route_checked` enforces `allow_platform` directly
    assert_eq!(
        extract_http_route_checked("/r/platform/tsdb-status", Vec::<(&str, &str)>::new(), false)
            .expect_err("platform blocked")
            .http_status_code(),
        403
    );
    assert!(extract_http_route_checked(
        "/r/platform/tsdb-status",
        Vec::<(&str, &str)>::new(),
        true
    )
    .is_ok());
}

#[test]
fn relaxed_vs_strict_auth_enforces_401_403_anti_enumeration_and_segment_exact_wildcard() {
    let snapshot = build_test_snapshot();

    // --- Relaxed mode (`require_route_key = false`) ---
    let mut relaxed = AuthPolicy::relaxed();
    relaxed.register_token(
        "tok-admin",
        TokenPrincipal::new(
            "ops-root",
            vec![ScopeGrant::PlatformAdmin {
                access: AccessMode::ReadWrite,
            }],
        ),
    );
    // Missing RouteKey -> ScopeId::DEFAULT (0)
    let w_def = relaxed
        .authorize_write(None, None, &snapshot)
        .expect("relaxed default write");
    assert_eq!(w_def.scope_id, ScopeId::DEFAULT);

    // User RouteKey without token -> resolves ScopeId
    let rk_pay = RouteKey::parse("acme:pay").expect("rk");
    let w_pay = relaxed
        .authorize_write(Some(&rk_pay), None, &snapshot)
        .expect("relaxed user write");
    assert_eq!(w_pay.scope_id, ScopeId(11));

    // Reserved `platform` without admin token -> 403 Forbidden even in relaxed mode!
    let rk_plat = RouteKey::platform();
    assert_eq!(
        relaxed
            .authorize_write(Some(&rk_plat), None, &snapshot)
            .expect_err("anon platform")
            .http_status_code(),
        403
    );
    assert_eq!(
        relaxed
            .authorize_write(Some(&rk_plat), Some("tok-admin"), &snapshot)
            .expect("admin platform")
            .scope_id,
        ScopeId::PLATFORM
    );

    // --- Strict multi-tenant mode (`require_route_key = true`) ---
    let mut strict = AuthPolicy::strict();
    strict
        .register_token(
            "tok-acme-wild",
            TokenPrincipal::new(
                "tenant-acme",
                vec![ScopeGrant::namespace_wildcard("acme", AccessMode::ReadWrite).expect("grant")],
            ),
        )
        .register_token(
            "tok-acme-pay-ro",
            TokenPrincipal::new(
                "acme-pay-viewer",
                vec![ScopeGrant::Exact {
                    key: rk_pay.clone(),
                    access: AccessMode::Read,
                }],
            ),
        )
        .register_token(
            "tok-platform-admin",
            TokenPrincipal::new(
                "sre-admin",
                vec![ScopeGrant::PlatformAdmin {
                    access: AccessMode::ReadWrite,
                }],
            ),
        );

    let bearer =
        extract_bearer_token([("authorization", "Bearer tok-acme-wild")]).expect("parse bearer");
    assert_eq!(bearer.as_deref(), Some("tok-acme-wild"));

    // Missing token OR missing RouteKey -> 401 Unauthorized
    assert_eq!(
        strict
            .authorize_write(Some(&rk_pay), None, &snapshot)
            .expect_err("no token")
            .http_status_code(),
        401
    );
    assert_eq!(
        strict
            .authorize_write(Some(&rk_pay), Some("bad-token"), &snapshot)
            .expect_err("bad token")
            .http_status_code(),
        401
    );
    assert_eq!(
        strict
            .authorize_write(None, Some("tok-acme-wild"), &snapshot)
            .expect_err("missing route_key")
            .http_status_code(),
        401
    );
    assert_eq!(
        strict
            .authorize_read(
                &QueryScopeRequest::SingleRoute(None),
                Some("tok-acme-wild"),
                &snapshot
            )
            .expect_err("missing route_key read")
            .http_status_code(),
        401
    );

    // Read-only token attempting write -> 403 Forbidden; read succeeds
    assert_eq!(
        strict
            .authorize_write(Some(&rk_pay), Some("tok-acme-pay-ro"), &snapshot)
            .expect_err("ro write")
            .http_status_code(),
        403
    );
    assert_eq!(
        strict
            .authorize_read(
                &QueryScopeRequest::SingleRoute(Some(rk_pay.clone())),
                Some("tok-acme-pay-ro"),
                &snapshot
            )
            .expect("ro read")
            .authorized_scopes,
        vec![ScopeId(11)]
    );

    // Exact-only token attempting `<tenant>:*` wildcard fanout -> 403 Forbidden
    assert_eq!(
        strict
            .authorize_read(
                &QueryScopeRequest::NamespaceWildcard("acme".to_owned()),
                Some("tok-acme-pay-ro"),
                &snapshot
            )
            .expect_err("exact cannot wildcard")
            .http_status_code(),
        403
    );

    // Segment-exact boundary: `acme:*` NEVER matches `acmecorp:billing`!
    let rk_acmecorp = RouteKey::parse("acmecorp:billing").expect("acmecorp");
    assert_eq!(
        strict
            .authorize_read(
                &QueryScopeRequest::SingleRoute(Some(rk_acmecorp)),
                Some("tok-acme-wild"),
                &snapshot
            )
            .expect_err("prefix boundary")
            .http_status_code(),
        403
    );

    // Anti-enumeration invariant: `acme:*` probing NON-EXISTENT `beta:nonexistent` MUST get 403 (not 404!),
    // whereas probing own non-existent `acme:nonexistent` gets 404!
    let rk_beta_ghost = RouteKey::parse("beta:nonexistent").expect("beta ghost");
    assert_eq!(
        strict
            .authorize_read(
                &QueryScopeRequest::SingleRoute(Some(rk_beta_ghost)),
                Some("tok-acme-wild"),
                &snapshot
            )
            .expect_err("anti-enum foreign")
            .http_status_code(),
        403
    );
    let rk_acme_ghost = RouteKey::parse("acme:nonexistent").expect("acme ghost");
    assert_eq!(
        strict
            .authorize_read(
                &QueryScopeRequest::SingleRoute(Some(rk_acme_ghost)),
                Some("tok-acme-wild"),
                &snapshot
            )
            .expect_err("own missing")
            .http_status_code(),
        404
    );

    // `<tenant>:*` wildcard expands ONLY to `acme`, `acme:pay`, `acme:search` ([10, 11, 12])!
    let fanout = strict
        .authorize_read(
            &QueryScopeRequest::NamespaceWildcard("acme".to_owned()),
            Some("tok-acme-wild"),
            &snapshot,
        )
        .expect("acme fanout");
    assert_eq!(
        fanout.authorized_scopes,
        vec![ScopeId(10), ScopeId(11), ScopeId(12)]
    );

    // ClusterWide & `platform` rejected for `acme:*` (403), permitted for `PlatformAdmin`!
    assert_eq!(
        strict
            .authorize_read(
                &QueryScopeRequest::ClusterWide,
                Some("tok-acme-wild"),
                &snapshot
            )
            .expect_err("tenant clusterwide")
            .http_status_code(),
        403
    );
    let admin_all = strict
        .authorize_read(
            &QueryScopeRequest::ClusterWide,
            Some("tok-platform-admin"),
            &snapshot,
        )
        .expect("admin clusterwide");
    assert!(admin_all.is_platform_admin);
    assert!(admin_all.allows_scope(ScopeId::PLATFORM));
    assert!(admin_all.allows_scope(ScopeId(30)));
}

#[test]
fn diagnostic_and_coverage_gap_sanitization_strictly_isolates_tenants_v1() {
    let snapshot = build_test_snapshot();
    let mut strict = AuthPolicy::strict();
    strict
        .register_token(
            "tok-acme",
            TokenPrincipal::new(
                "acme",
                vec![ScopeGrant::namespace_wildcard("acme", AccessMode::Read).expect("g")],
            ),
        )
        .register_token(
            "tok-admin",
            TokenPrincipal::new(
                "admin",
                vec![ScopeGrant::PlatformAdmin {
                    access: AccessMode::Read,
                }],
            ),
        );

    let acme_ctx = strict
        .authorize_read(
            &QueryScopeRequest::NamespaceWildcard("acme".to_owned()),
            Some("tok-acme"),
            &snapshot,
        )
        .expect("acme ctx");
    let admin_ctx = strict
        .authorize_read(
            &QueryScopeRequest::ClusterWide,
            Some("tok-admin"),
            &snapshot,
        )
        .expect("admin ctx");

    // 1. `/tsdb-status`: Tenant B (`ScopeId(30)`) has 5,000,000 series and secret metric `beta_vault_keys_total`;
    //    Tenant A (`ScopeId(11)`) has 500 series.
    let mut raw_status = RawTsdbStatusReport::default();
    raw_status.per_scope_summary.insert(
        ScopeId(11),
        ScopeResourceSummary {
            active_series: 500,
            total_label_value_pairs: 1_500,
            head_memory_bytes: 64_000,
        },
    );
    raw_status.per_scope_summary.insert(
        ScopeId(30),
        ScopeResourceSummary {
            active_series: 5_000_000,
            total_label_value_pairs: 25_000_000,
            head_memory_bytes: 800_000_000,
        },
    );
    raw_status.series_count_by_metric_name = vec![
        ScopedStatEntry {
            scope_id: ScopeId(30),
            name: "beta_vault_keys_total".to_owned(),
            count: 4_000_000,
        },
        ScopedStatEntry {
            scope_id: ScopeId(30),
            name: "up".to_owned(),
            count: 1_000_000,
        },
        ScopedStatEntry {
            scope_id: ScopeId(11),
            name: "up".to_owned(),
            count: 300,
        },
        ScopedStatEntry {
            scope_id: ScopeId(11),
            name: "acme_checkout_latency".to_owned(),
            count: 200,
        },
    ];
    raw_status.physical_internals = Some(ClusterPhysicalInternals {
        total_nodes: 3,
        total_physical_parts: 9_420,
        shared_wal_segments: 18,
    });

    let acme_status = DiagnosticFilter::sanitize_tsdb_status(&acme_ctx, &raw_status, 10);
    assert_eq!(acme_status.total_series, 500);
    assert_eq!(acme_status.total_label_value_pairs, 1_500);
    assert_eq!(acme_status.head_memory_bytes, 64_000);
    assert!(acme_status.physical_internals.is_none());
    assert_eq!(acme_status.series_count_by_metric_name.len(), 2);
    assert_eq!(acme_status.series_count_by_metric_name[0].name, "up");
    assert_eq!(acme_status.series_count_by_metric_name[0].count, 300);
    assert!(acme_status
        .series_count_by_metric_name
        .iter()
        .all(|e| !e.name.contains("beta")));

    let admin_status = DiagnosticFilter::sanitize_tsdb_status(&admin_ctx, &raw_status, 10);
    assert_eq!(admin_status.total_series, 5_000_500);
    assert!(admin_status.physical_internals.is_some());

    // 2. Series & label discovery on a shared tablet holding both ScopeId(11) and ScopeId(20)
    let def_acme = SeriesDef::new(
        ScopeId(11),
        SeriesId::encode(SlotId(5), 1).expect("sid"),
        vec![
            CanonicalLabel::new("__name__", "http_requests_total").expect("l"),
            CanonicalLabel::new("service", "acme-pay").expect("l"),
        ],
        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
    )
    .expect("def_acme");
    let def_other = SeriesDef::new(
        ScopeId(20),
        SeriesId::encode(SlotId(5), 2).expect("sid"),
        vec![
            CanonicalLabel::new("__name__", "acmecorp_secret_metric").expect("l"),
            CanonicalLabel::new("service", "billing").expect("l"),
        ],
        OriginSeq::new(Epoch(1), TabletSeq(2), 0),
    )
    .expect("def_other");

    let discovered = DiagnosticFilter::filter_series_discovery(&acme_ctx, [&def_acme, &def_other]);
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0][0].value, "http_requests_total");

    let label_vals = DiagnosticFilter::filter_scoped_values(
        &acme_ctx,
        [
            (ScopeId(20), "acmecorp_secret_metric"),
            (ScopeId(11), "http_requests_total"),
            (ScopeId(12), "http_requests_total"),
        ],
    );
    assert_eq!(label_vals, vec!["http_requests_total"]);

    // 3. D7 CoverageGap sanitization:
    //    - Gap on beta's dedicated ScopeGroupId(1) MUST be completely invisible to acme;
    //    - Gap on acme's own shared macro tablet MUST redact NodeId, TabletId, Epoch, and SeqRange!
    let acme_shared_tablet = snapshot
        .resolve_query_tablets_for_scope(
            ScopeId(11),
            TimeRange::inclusive(1_000, 2_000).expect("t"),
        )
        .expect("tablets")[0]
        .1;

    let mut acme_cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        acme_shared_tablet.tablet_id,
        acme_shared_tablet.slot_range,
        Epoch(3),
        TabletSeq(500),
        Some(TimeRange::inclusive(1_000, 3_000).expect("hist")),
        NodeId(2),
    )
    .expect("cov");
    acme_cov.set_backfill_source_state(BackfillSourceState::PeerTemporarilyOffline {
        source_node: NodeId(2),
    });
    let CoverageCheck::Gap(acme_raw_gap) = acme_cov.evaluate_query(
        TabletSeq(500),
        TimeRange::inclusive(1_500, 2_500).expect("q"),
    ) else {
        panic!("expected gap");
    };

    let mut beta_cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId(1),
        TabletId(200),
        SlotRange::new(0, 127).expect("r"),
        Epoch(4),
        TabletSeq(999),
        Some(TimeRange::inclusive(1_000, 3_000).expect("hist")),
        NodeId(3),
    )
    .expect("beta cov");
    beta_cov.set_backfill_source_state(BackfillSourceState::PeerTemporarilyOffline {
        source_node: NodeId(3),
    });
    let CoverageCheck::Gap(beta_raw_gap) = beta_cov.evaluate_query(
        TabletSeq(999),
        TimeRange::inclusive(1_500, 2_500).expect("q"),
    ) else {
        panic!("expected beta gap");
    };

    let query_window = TimeRange::inclusive(1_800, 2_200).expect("window");
    let acme_gaps = DiagnosticFilter::sanitize_coverage_gaps(
        &acme_ctx,
        &snapshot,
        query_window,
        &[acme_raw_gap.clone(), beta_raw_gap.clone()],
    );
    assert_eq!(acme_gaps.len(), 1);
    assert!(acme_gaps[0].partition_ref.starts_with("shard-"));
    assert!(!acme_gaps[0]
        .partition_ref
        .contains(&acme_shared_tablet.tablet_id.0.to_string()));
    assert!(acme_gaps[0].admin_diagnostics.is_none());
    assert_eq!(acme_gaps[0].kind, SanitizedGapKind::TemporarilyUnavailable);
    assert_eq!(acme_gaps[0].missing_time_ranges, vec![query_window]);

    let admin_gaps = DiagnosticFilter::sanitize_coverage_gaps(
        &admin_ctx,
        &snapshot,
        query_window,
        &[acme_raw_gap, beta_raw_gap],
    );
    assert_eq!(admin_gaps.len(), 2);
    assert!(admin_gaps.iter().all(|g| g.admin_diagnostics.is_some()));
}
