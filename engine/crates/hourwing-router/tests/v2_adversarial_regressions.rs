// SPDX-License-Identifier: Apache-2.0
//! Adversarial regression test suite verifying `RTR-DEF-1`..`RTR-DEF-4` and `RTR-NOTE-1`..`RTR-NOTE-2`.

use hourwing_remote::histogram::STALE_NAN_BITS;
use hourwing_remote::{encode_series, Sample, SampleValue};
use hourwing_router::{
    canonicalize_labels, classify_promql_pushdown, plan_decoded_write_batch, plan_query_fanout,
    stitch_cross_switch_instant_sample, AccessMode, AuthPolicy, AuthorizedReadContext,
    DiagnosticFilter, FallbackReason, GroupingModifier, HttpStatus, IncomingSample,
    IncomingWriteSeries, NonSeriesLocalKind, PartialAggKind, PromqlAggOp, PushdownPlan,
    QueryAstSummary, QueryScopeRequest, QuotaEnforcer, QuotaLimits, ReplicaRouteState, RouteKey,
    RouterError, RoutingTableBuilder, ScopeGrant, ScopeGroupTopology, ScopePlacement,
    SelectedReadRole, StatelessRouter, TabletRouteEntry, TokenPrincipal, ViewerPrivilege,
    MAX_CANONICAL_LABELS_PER_SERIES,
};
use hourwing_tablet_contract::{
    BackfillSourceState, CommittedReadView, CoverageCheck, CoverageManifest, Epoch, MonoMillis,
    NodeId, NodeWriteBatch, OriginSeq, ReadWatermark, RetryLedgerConfig, ScopeGroupId, ScopeId,
    SimClock, SlotRange, TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange,
};
use std::collections::BTreeMap;
use std::sync::Arc;

#[test]
fn rtr_def_1_cross_t_switch_instant_aggs_force_raw_fallback_and_prevent_double_count_or_stale_leak()
{
    let budget = 8 * 1024 * 1024;
    // 1. Every instant aggregation (even WITHOUT inner range fn!) MUST fall back when crossing T_switch!
    for op in [
        PromqlAggOp::Sum,
        PromqlAggOp::Count,
        PromqlAggOp::Min,
        PromqlAggOp::Max,
        PromqlAggOp::TopK { k: 5 },
        PromqlAggOp::BottomK { k: 5 },
        PromqlAggOp::Group,
        PromqlAggOp::NativeHistogramBucketMerge,
    ] {
        let pure_instant_ast = QueryAstSummary::aggregation(op, GroupingModifier::None);
        assert_eq!(
            classify_promql_pushdown(&pure_instant_ast, true, budget).expect("cross switch"),
            PushdownPlan::RawSeriesStreamFallback {
                reason: FallbackReason::CrossPromotionRangeStitching,
                hard_memory_budget_bytes: budget,
            },
            "instant op {op:?} across T_switch must NOT push down partial agg"
        );
    }

    // 2. End-to-end dual-group counterexample on `MemTabletEngine`:
    //    - Series A (`az="gz-1"`): `10.0` at `t_switch - 1_000` (SHARED) and `12.0` at `t_switch + 1_000` (Dedicated G5)
    //      -> naive partial-agg pushdown would sum `10 + 12 = 22`; raw stitching selects latest `12.0`!
    //    - Series B (`az="gz-2"`): `50.0` at `t_switch - 1_000` (SHARED) and `StaleNaN` at `t_switch + 1_000` (Dedicated G5)
    //      -> naive partial-agg pushdown on SHARED would emit `50.0`; raw stitching suppresses Series B via `StaleNaN`!
    let nodes = [NodeId(1)];
    let shared =
        ScopeGroupTopology::uniform(ScopeGroupId::SHARED, 32, 1, &nodes, Epoch(1), TabletSeq(10))
            .expect("shared");
    let ded_g5 =
        ScopeGroupTopology::uniform(ScopeGroupId(5), 16, 200, &nodes, Epoch(1), TabletSeq(10))
            .expect("ded g5");

    let t_switch = 100_000i64;
    let mut builder = RoutingTableBuilder::new(1);
    builder.add_scope_group(shared.clone());
    builder
        .register_scope(
            RouteKey::parse_user_key("acme:orders").expect("rk"),
            ScopeId(50),
            ScopePlacement::shared_k2(),
        )
        .expect("reg");
    let snap = builder
        .build()
        .expect("snap")
        .promote_scope_to_dedicated(ScopeId(50), ded_g5.clone(), t_switch)
        .expect("promote");

    let clock = Arc::new(SimClock::new(1_000_000));
    let mut engine = hourwing_tablet_contract::MemTabletEngine::new(
        Arc::clone(&clock),
        RetryLedgerConfig::default(),
    )
    .expect("engine");

    for t in shared.tablets().iter().chain(ded_g5.tablets().iter()) {
        engine
            .register_tablet(TabletRegistration::standard(
                t.scope_group,
                t.tablet_id,
                t.slot_range,
                t.epoch,
                TabletRole::Primary,
                CoverageManifest::new_full(t.scope_group, t.tablet_id, t.slot_range, t.epoch),
            ))
            .expect("reg tablet");
    }

    let stale_nan = f64::from_bits(STALE_NAN_BITS);
    let write_batch = [
        IncomingWriteSeries {
            raw_labels: vec![
                (b"__name__".to_vec(), b"orders_total".to_vec()),
                (b"az".to_vec(), b"gz-1".to_vec()),
            ],
            samples: vec![
                IncomingSample::float(t_switch - 1_000, 10.0),
                IncomingSample::float(t_switch + 1_000, 12.0),
            ],
        },
        IncomingWriteSeries {
            raw_labels: vec![
                (b"__name__".to_vec(), b"orders_total".to_vec()),
                (b"az".to_vec(), b"gz-2".to_vec()),
            ],
            samples: vec![
                IncomingSample::float(t_switch - 1_000, 50.0),
                IncomingSample::float(t_switch + 1_000, stale_nan),
            ],
        },
    ];
    let w_plan = plan_decoded_write_batch(
        ScopeId(50),
        [0x55; 32],
        &write_batch,
        t_switch + 1_000,
        &snap,
    )
    .expect("w_plan");

    for np in &w_plan.node_plans {
        let mut subs = Vec::new();
        for sb in &np.sub_batches {
            let mut defs = Vec::new();
            let mut samples = Vec::new();
            for rs in &sb.series {
                let (def, _) = engine
                    .allocate_series(
                        sb.tablet_id,
                        sb.scope_id,
                        rs.slot,
                        rs.canonical_labels.clone(),
                        OriginSeq::new(sb.epoch, TabletSeq::FIRST, 0),
                    )
                    .expect("alloc");
                defs.push(def.clone());
                for smp in &rs.samples {
                    samples.push((def.series_id, smp.timestamp_ms, smp.value.clone()));
                }
            }
            subs.push(TabletWriteSubBatch {
                tablet_id: sb.tablet_id,
                epoch: sb.epoch,
                scope_id: sb.scope_id,
                sub_batch_id: sb.sub_batch_id,
                payload_sha256: sb.payload_sha256,
                series_defs: defs,
                samples,
                exemplars: Vec::new(),
            });
        }
        let out = engine.submit_node_write_batch(NodeWriteBatch { sub_batches: subs });
        for ack in out.results {
            let ack = ack.expect("ack");
            engine
                .advance_committed_seq(ack.tablet_id, ack.receipt.epoch, ack.receipt.tablet_seq)
                .expect("commit");
        }
    }

    // Plan instant query `sum(orders_total)` at `eval_ts = t_switch + 2_000` with `lookback = 300_000` (5m)
    let eval_ts = t_switch + 2_000;
    let lookback = 300_000;
    let ctx = AuthorizedReadContext {
        principal_id: Some("acme".to_owned()),
        authorized_scopes: vec![ScopeId(50)],
        tenant_namespace: Some("acme".to_owned()),
        passthrough_scope_org_id: Some("acme:orders".to_owned()),
        is_platform_admin: false,
    };
    let q_plan = plan_query_fanout(
        &ctx,
        eval_ts,
        eval_ts,
        lookback,
        None,
        &QueryAstSummary::aggregation(PromqlAggOp::Sum, GroupingModifier::None),
        budget,
        &snap,
    )
    .expect("q_plan");
    assert_eq!(
        q_plan.pushdown,
        PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::CrossPromotionRangeStitching,
            hard_memory_budget_bytes: budget,
        }
    );

    // Execute raw series streaming & router-side stitching per canonical label identity
    type GroupSamples = (Vec<(i64, SampleValue)>, Vec<(i64, SampleValue)>);
    let mut by_identity: BTreeMap<Vec<hourwing_tablet_contract::CanonicalLabel>, GroupSamples> =
        BTreeMap::new();
    for tr in &q_plan.tablet_reads {
        let view = engine
            .open_read_view(
                tr.tablet_id,
                ScopeId(50),
                ReadWatermark::new(Epoch(1), TabletSeq(10)),
            )
            .expect("view");
        for def in view.visible_series() {
            let rows = view
                .query_series_samples(def.series_id, tr.effective_time_range)
                .expect("samples");
            let entry = by_identity.entry(def.canonical_labels).or_default();
            let dst = if tr.scope_group == ScopeGroupId::SHARED {
                &mut entry.0
            } else {
                &mut entry.1
            };
            for r in rows {
                dst.push((r.timestamp_ms, r.value));
            }
        }
    }

    let mut stitched_sum = 0.0;
    let mut live_series = 0usize;
    for (old_s, new_s) in by_identity.values() {
        if let Some(SampleValue::Float(v)) =
            stitch_cross_switch_instant_sample(old_s, new_s, eval_ts, lookback)
        {
            stitched_sum += v;
            live_series += 1;
        }
    }
    assert_eq!(live_series, 1, "StaleNaN series gz-2 must be suppressed");
    assert_eq!(
        stitched_sum, 12.0,
        "gz-1 must evaluate to 12.0, never double-counted 22.0"
    );
}

#[test]
fn rtr_def_2_wildcard_override_rejects_conflicting_http_channels_and_binds_passthrough_to_auth() {
    let nodes = [NodeId(1), NodeId(2)];
    let shared =
        ScopeGroupTopology::uniform(ScopeGroupId::SHARED, 32, 1, &nodes, Epoch(1), TabletSeq(5))
            .expect("shared");
    let mut builder = RoutingTableBuilder::new(1);
    builder.add_scope_group(shared);
    builder
        .register_scope(
            RouteKey::parse_user_key("acme:pay").expect("rk"),
            ScopeId(10),
            ScopePlacement::shared_k2(),
        )
        .expect("reg acme")
        .register_scope(
            RouteKey::parse_user_key("victim:prod").expect("rk"),
            ScopeId(20),
            ScopePlacement::shared_k2(),
        )
        .expect("reg victim");
    let snap = builder.build().expect("snap");

    let mut strict = AuthPolicy::strict();
    strict
        .register_token(
            "tok-acme-wild",
            TokenPrincipal::new(
                "acme",
                vec![ScopeGrant::namespace_wildcard("acme", AccessMode::ReadWrite).expect("g")],
            ),
        )
        .register_token(
            "tok-admin",
            TokenPrincipal::new(
                "admin",
                vec![ScopeGrant::PlatformAdmin {
                    access: AccessMode::ReadWrite,
                }],
            ),
        );

    let mut router = StatelessRouter::new(strict, snap, QuotaEnforcer::new(QuotaLimits::default()));
    let sum_ast = QueryAstSummary::aggregation(PromqlAggOp::Sum, GroupingModifier::None);

    // Attack 1: `acme:*` token + `X-Scope-OrgID: victim:prod` + `wildcard_override = NamespaceWildcard("acme")`
    // MUST fail immediately with 400 ConflictingRouteKeys!
    let err1 = router
        .route_http_query(
            "/api/v1/query",
            [
                ("Authorization", "Bearer tok-acme-wild"),
                ("X-Scope-OrgID", "victim:prod"),
            ],
            Some(QueryScopeRequest::NamespaceWildcard("acme".to_owned())),
            1_000,
            2_000,
            0,
            None,
            &sum_ast,
            10,
            None,
        )
        .expect_err("spoofed X-Scope-OrgID + wildcard override must fail 400");
    assert!(matches!(err1, RouterError::ConflictingRouteKeys { .. }));
    assert_eq!(err1.http_status(), HttpStatus::BadRequest);

    // Attack 2: `acme:*` token + `/r/platform/api/v1/query` + `wildcard_override = NamespaceWildcard("acme")`
    // MUST fail immediately with 400 ConflictingRouteKeys!
    let err2 = router
        .route_http_query(
            "/r/platform/api/v1/query",
            [("Authorization", "Bearer tok-acme-wild")],
            Some(QueryScopeRequest::NamespaceWildcard("acme".to_owned())),
            1_000,
            2_000,
            0,
            None,
            &sum_ast,
            10,
            None,
        )
        .expect_err("/r/platform + wildcard override must fail 400");
    assert!(matches!(err2, RouterError::ConflictingRouteKeys { .. }));
    assert_eq!(err2.http_status_code(), 400);

    // Attack 3: `PlatformAdmin` + `X-Hourwing-Route-Key: victim:prod` + `wildcard_override = ClusterWide` -> 400!
    let err3 = router
        .route_http_query(
            "/api/v1/query",
            [
                ("Authorization", "Bearer tok-admin"),
                ("X-Hourwing-Route-Key", "victim:prod"),
            ],
            Some(QueryScopeRequest::ClusterWide),
            1_000,
            2_000,
            0,
            None,
            &sum_ast,
            10,
            None,
        )
        .expect_err("header + ClusterWide override must fail 400");
    assert!(matches!(err3, RouterError::ConflictingRouteKeys { .. }));

    // Attack 4: `X-Scope-OrgID: acme:pay` + `wildcard_override = SingleRoute(None)` -> 400!
    let err4 = router
        .route_http_query(
            "/api/v1/query",
            [
                ("Authorization", "Bearer tok-acme-wild"),
                ("X-Scope-OrgID", "acme:pay"),
            ],
            Some(QueryScopeRequest::SingleRoute(None)),
            1_000,
            2_000,
            0,
            None,
            &sum_ast,
            10,
            None,
        )
        .expect_err("header + SingleRoute(None) override must fail 400");
    assert!(matches!(err4, RouterError::ConflictingRouteKeys { .. }));

    // Legitimate wildcard query (no conflicting HTTP route key): auth-bound passthrough == Some("acme")
    let ok_wild = router
        .route_http_query(
            "/api/v1/query",
            [("Authorization", "Bearer tok-acme-wild")],
            Some(QueryScopeRequest::NamespaceWildcard("acme".to_owned())),
            1_000,
            2_000,
            0,
            None,
            &sum_ast,
            10,
            None,
        )
        .expect("clean wildcard");
    assert_eq!(ok_wild.passthrough_scope_org_id.as_deref(), Some("acme"));
    router.quotas_mut().release_query(ok_wild.permit);

    // Legitimate `platform` query by PlatformAdmin: passthrough_scope_org_id MUST be `None` (never leaks internal key)
    let ok_plat = router
        .route_http_query(
            "/r/platform/api/v1/query",
            [("Authorization", "Bearer tok-admin")],
            None,
            1_000,
            2_000,
            0,
            None,
            &sum_ast,
            10,
            None,
        )
        .expect("admin platform");
    assert_eq!(ok_plat.passthrough_scope_org_id, None);
    router.quotas_mut().release_query(ok_plat.permit);

    // Legitimate `ClusterWide` query by PlatformAdmin: passthrough_scope_org_id MUST be `None`
    let ok_cluster = router
        .route_http_query(
            "/api/v1/query",
            [("Authorization", "Bearer tok-admin")],
            Some(QueryScopeRequest::ClusterWide),
            1_000,
            2_000,
            0,
            None,
            &sum_ast,
            10,
            None,
        )
        .expect("admin clusterwide");
    assert_eq!(ok_cluster.passthrough_scope_org_id, None);
    router.quotas_mut().release_query(ok_cluster.permit);
}

#[test]
fn rtr_def_3_non_series_local_inner_operands_fail_closed_to_raw_fallback() {
    let budget = 4 * 1024 * 1024;

    // 1. `sum(metric_a / metric_b)` -> BinaryVectorJoin -> RawSeriesStreamFallback
    let join_ast = QueryAstSummary::aggregation_over_non_local(
        PromqlAggOp::Sum,
        GroupingModifier::None,
        NonSeriesLocalKind::BinaryVectorJoin,
    );
    assert_eq!(
        classify_promql_pushdown(&join_ast, false, budget).expect("join"),
        PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::NonSeriesLocalInnerExpr(NonSeriesLocalKind::BinaryVectorJoin),
            hard_memory_budget_bytes: budget,
        }
    );

    // 2. `sum(topk(3, x))` / `sum(avg by (az) (x))` / `sum(quantile(0.9, x))` -> NestedAggregation -> RawSeriesStreamFallback
    let nested_ast = QueryAstSummary::aggregation_over_non_local(
        PromqlAggOp::Sum,
        GroupingModifier::None,
        NonSeriesLocalKind::NestedAggregation,
    );
    assert_eq!(
        classify_promql_pushdown(&nested_ast, false, budget).expect("nested"),
        PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::NonSeriesLocalInnerExpr(NonSeriesLocalKind::NestedAggregation),
            hard_memory_budget_bytes: budget,
        }
    );

    // 3. `sum by (dst) (label_replace(x, ...))` -> LabelRewriteFn -> RawSeriesStreamFallback
    let label_rewrite_ast = QueryAstSummary::aggregation_over_non_local(
        PromqlAggOp::Sum,
        GroupingModifier::By(vec!["dst".to_owned()]),
        NonSeriesLocalKind::LabelRewriteFn,
    );
    assert_eq!(
        classify_promql_pushdown(&label_rewrite_ast, false, budget).expect("label_replace"),
        PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::NonSeriesLocalInnerExpr(NonSeriesLocalKind::LabelRewriteFn),
            hard_memory_budget_bytes: budget,
        }
    );

    // 4. `sum(absent(x))` -> SyntheticOrAbsentExpr -> RawSeriesStreamFallback
    let absent_ast = QueryAstSummary::aggregation_over_non_local(
        PromqlAggOp::Sum,
        GroupingModifier::None,
        NonSeriesLocalKind::SyntheticOrAbsentExpr,
    );
    assert_eq!(
        classify_promql_pushdown(&absent_ast, false, budget).expect("absent"),
        PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::NonSeriesLocalInnerExpr(
                NonSeriesLocalKind::SyntheticOrAbsentExpr
            ),
            hard_memory_budget_bytes: budget,
        }
    );

    // 5. Contrast: `sum by (ns) (rate(x[5m]))` (SeriesLocalRangeFn) inside a single group DOES push down!
    let local_rate_ast = QueryAstSummary::aggregation_over_range_fn(
        PromqlAggOp::Sum,
        GroupingModifier::By(vec!["ns".to_owned()]),
    );
    assert_eq!(
        classify_promql_pushdown(&local_rate_ast, false, budget).expect("local rate"),
        PushdownPlan::PartialAggPushdown {
            kind: PartialAggKind::Sum,
            grouping: GroupingModifier::By(vec!["ns".to_owned()]),
            hard_memory_budget_bytes: budget,
        }
    );
}

#[test]
fn rtr_def_4_503_errors_redact_watermark_node_tablet_epoch_and_clip_t_switch_gaps() {
    // Part A: Adversarial watermark / node / lease 503 probing on shared tablet
    let range_full = SlotRange::ALL;
    let secret_committed = TabletSeq(73_319);
    let secret_epoch = Epoch(42);
    let secret_node = NodeId(7);
    let secret_tablet = TabletId(888);

    let primary = ReplicaRouteState::healthy_primary(
        secret_node,
        ScopeGroupId::SHARED,
        secret_tablet,
        range_full,
        secret_epoch,
        secret_committed,
    );
    let shared_single = ScopeGroupTopology::new(
        ScopeGroupId::SHARED,
        vec![TabletRouteEntry {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: secret_tablet,
            slot_range: range_full,
            epoch: secret_epoch,
            primary: primary.clone(),
            secondary: None,
            retained_donors: Vec::new(),
        }],
    )
    .expect("shared");

    let mut b = RoutingTableBuilder::new(1);
    b.add_scope_group(shared_single);
    b.register_scope(
        RouteKey::parse_user_key("acme:probe").expect("rk"),
        ScopeId(10),
        ScopePlacement::shared_k2(),
    )
    .expect("reg");
    let snap = b.build().expect("snap");

    let mut strict = AuthPolicy::strict();
    strict
        .register_token(
            "tok-acme",
            TokenPrincipal::new(
                "acme",
                vec![ScopeGrant::Exact {
                    key: RouteKey::parse("acme:probe").expect("rk"),
                    access: AccessMode::ReadWrite,
                }],
            ),
        )
        .register_token(
            "tok-admin",
            TokenPrincipal::new(
                "admin",
                vec![ScopeGrant::PlatformAdmin {
                    access: AccessMode::ReadWrite,
                }],
            ),
        );
    let mut router = StatelessRouter::new(strict, snap, QuotaEnforcer::new(QuotaLimits::default()));
    let sum_ast = QueryAstSummary::aggregation(PromqlAggOp::Sum, GroupingModifier::None);

    // Tenant probes `min_visible_seq = Some(TabletSeq(u64::MAX))` -> MUST NOT echo 73319, u64::MAX, 888, 42, or 7!
    let tenant_err = router
        .route_http_query(
            "/r/acme:probe/api/v1/query",
            [("Authorization", "Bearer tok-acme")],
            None,
            1_000,
            2_000,
            0,
            Some(TabletSeq(u64::MAX)),
            &sum_ast,
            10,
            None,
        )
        .expect_err("probe must fail 503");
    assert_eq!(tenant_err.http_status_code(), 503);
    let client_resp = router
        .route_http_query_client(
            "/r/acme:probe/api/v1/query",
            [("Authorization", "Bearer tok-acme")],
            None,
            1_000,
            2_000,
            0,
            Some(TabletSeq(u64::MAX)),
            &sum_ast,
            10,
            None,
        )
        .expect_err("client probe must fail 503");
    assert_eq!(client_resp.status, HttpStatus::ServiceUnavailable);
    assert!(client_resp.admin_detail.is_none());

    for surface in [
        tenant_err.to_string(),
        format!("{tenant_err:?}"),
        client_resp.message.clone(),
    ] {
        for secret_token in ["73319", "18446744073709551615", "888", "node", "42"] {
            assert!(
                !surface.contains(secret_token),
                "leaked '{secret_token}' in tenant error surface: {surface}"
            );
        }
    }

    // PlatformAdmin running the exact same check DOES receive exact diagnostic coordinates!
    let admin_resp = router
        .route_http_query_client(
            "/r/acme:probe/api/v1/query",
            [("Authorization", "Bearer tok-admin")],
            None,
            1_000,
            2_000,
            0,
            Some(TabletSeq(u64::MAX)),
            &sum_ast,
            10,
            None,
        )
        .expect_err("admin probe 503");
    let admin_detail = admin_resp.admin_detail.expect("admin_detail present");
    assert!(admin_detail.contains("73319"));
    assert!(admin_detail.contains("888"));

    // Also verify write-side 503 PrimaryUnavailable redaction for tenants!
    let mut down_primary = primary;
    down_primary.healthy = false;
    let down_topo = ScopeGroupTopology::new(
        ScopeGroupId::SHARED,
        vec![TabletRouteEntry {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: secret_tablet,
            slot_range: range_full,
            epoch: secret_epoch,
            primary: down_primary,
            secondary: None,
            retained_donors: Vec::new(),
        }],
    )
    .expect("down topo");
    let mut b_down = RoutingTableBuilder::new(2);
    b_down.add_scope_group(down_topo);
    b_down
        .register_scope(
            RouteKey::parse_user_key("acme:probe").expect("rk"),
            ScopeId(10),
            ScopePlacement::shared_k2(),
        )
        .expect("reg");
    router
        .update_snapshot(b_down.build().expect("snap2"))
        .expect("swap snap2");

    let mut pb = Vec::new();
    encode_series(
        &mut pb,
        &[(&b"__name__"[..], &b"up"[..])],
        &[Sample {
            value: 1.0,
            timestamp: 1_000,
        }],
    );
    let write_client_err = router
        .route_http_rw1_write_client(
            "/r/acme:probe/api/v1/write",
            [("Authorization", "Bearer tok-acme")],
            &pb,
            1,
            MonoMillis(1_000),
        )
        .expect_err("down primary write 503");
    assert_eq!(write_client_err.status, HttpStatus::ServiceUnavailable);
    assert!(write_client_err.admin_detail.is_none());
    assert!(!write_client_err.message.contains("888"));
    assert!(!write_client_err.message.contains('7'));

    // Also verify `to_client_response` redacts internal `ScopeId` on QuotaExceeded
    let q_err = RouterError::QuotaExceeded {
        scope_id: ScopeId(999),
        tenant_namespace: Some("acme".to_owned()),
        dimension: hourwing_router::QuotaDimension::WriteSamplesRate,
        limit: 100,
        observed: 250,
    };
    let q_tenant_resp = q_err.to_client_response(ViewerPrivilege::Tenant {
        authorized_scopes: &[ScopeId(999)],
    });
    assert!(!q_tenant_resp.message.contains("999"));
    assert!(q_tenant_resp.admin_detail.is_none());

    // Part B: `is_tablet_owned_by_any_scope` & `sanitize_coverage_gaps` clip across `T_switch`!
    let nodes = [NodeId(1), NodeId(2)];
    let shared_32 = ScopeGroupTopology::uniform(
        ScopeGroupId::SHARED,
        32,
        100,
        &nodes,
        Epoch(1),
        TabletSeq(50),
    )
    .expect("shared 32");
    let ded_16 =
        ScopeGroupTopology::uniform(ScopeGroupId(6), 16, 600, &nodes, Epoch(1), TabletSeq(50))
            .expect("ded 16");

    let t_switch = 10_000i64;
    let mut b_prom = RoutingTableBuilder::new(1);
    b_prom.add_scope_group(shared_32);
    b_prom
        .register_scope(
            RouteKey::parse_user_key("growth:svc").expect("rk"),
            ScopeId(50),
            ScopePlacement::shared_k2(),
        )
        .expect("reg");
    let prom_snap = b_prom
        .build()
        .expect("snap")
        .promote_scope_to_dedicated(ScopeId(50), ded_16, t_switch)
        .expect("prom");

    let old_shared_tablet = prom_snap
        .resolve_query_tablets_for_scope(
            ScopeId(50),
            TimeRange::inclusive(1_000, 5_000).expect("r"),
        )
        .expect("old tablets")[0]
        .1
        .clone();

    // Post-switch query `[15_000, 25_000]` (`>= 10_000`): old SHARED tablet is NOT owned by ScopeId(50)!
    let post_switch_window = TimeRange::inclusive(15_000, 25_000).expect("post");
    assert!(!prom_snap.is_tablet_owned_by_any_scope(
        ScopeGroupId::SHARED,
        old_shared_tablet.tablet_id,
        &[ScopeId(50)],
        post_switch_window,
    ));

    // Gap `[12_000, 18_000]` (`>= T_switch`) on old SHARED tablet:
    // - Completely invisible during post-switch query `[15_000, 25_000]`;
    // - ALSO completely invisible during spanning query `[5_000, 25_000]` because ScopeId(50) only owns
    //   `[5_000, 9_999]` on SHARED!
    let mut shared_post_gap_cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        old_shared_tablet.tablet_id,
        old_shared_tablet.slot_range,
        Epoch(2),
        TabletSeq(50),
        Some(TimeRange::inclusive(12_000, 18_000).expect("post gap")),
        NodeId(2),
    )
    .expect("cov");
    shared_post_gap_cov.set_backfill_source_state(BackfillSourceState::PeerTemporarilyOffline {
        source_node: NodeId(2),
    });
    let CoverageCheck::Gap(post_gap) = shared_post_gap_cov.evaluate_query(
        TabletSeq(50),
        TimeRange::inclusive(5_000, 25_000).expect("span"),
    ) else {
        panic!("expected gap");
    };

    let prom_ctx = AuthorizedReadContext {
        principal_id: Some("growth".to_owned()),
        authorized_scopes: vec![ScopeId(50)],
        tenant_namespace: Some("growth".to_owned()),
        passthrough_scope_org_id: Some("growth:svc".to_owned()),
        is_platform_admin: false,
    };
    assert!(DiagnosticFilter::sanitize_coverage_gaps(
        &prom_ctx,
        &prom_snap,
        post_switch_window,
        std::slice::from_ref(&post_gap),
    )
    .is_empty());
    assert!(DiagnosticFilter::sanitize_coverage_gaps(
        &prom_ctx,
        &prom_snap,
        TimeRange::inclusive(5_000, 25_000).expect("span"),
        std::slice::from_ref(&post_gap),
    )
    .is_empty());

    // Straddling gap `[8_000, 14_000]` on old SHARED tablet during spanning query `[5_000, 25_000]`
    // MUST be clipped strictly to `[8_000, 9_999]`!
    let mut shared_straddle_cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        old_shared_tablet.tablet_id,
        old_shared_tablet.slot_range,
        Epoch(2),
        TabletSeq(50),
        Some(TimeRange::inclusive(8_000, 14_000).expect("straddle gap")),
        NodeId(2),
    )
    .expect("cov2");
    shared_straddle_cov.set_backfill_source_state(BackfillSourceState::PeerTemporarilyOffline {
        source_node: NodeId(2),
    });
    let CoverageCheck::Gap(straddle_gap) = shared_straddle_cov.evaluate_query(
        TabletSeq(50),
        TimeRange::inclusive(5_000, 25_000).expect("span"),
    ) else {
        panic!("expected straddle gap");
    };
    let clipped = DiagnosticFilter::sanitize_coverage_gaps(
        &prom_ctx,
        &prom_snap,
        TimeRange::inclusive(5_000, 25_000).expect("span"),
        &[straddle_gap],
    );
    assert_eq!(clipped.len(), 1);
    assert_eq!(
        clipped[0].missing_time_ranges,
        vec![TimeRange::inclusive(8_000, 9_999).expect("clipped to < t_switch")]
    );
}

#[test]
fn rtr_note_1_and_note_2_label_duplicate_with_empty_512_cap_and_secondary_coverage_watermark() {
    // 1. RTR-NOTE-1: Duplicate label name where one has an empty value MUST fail with 400 InvalidLabels!
    for dup_with_empty in [
        vec![
            (&b"__name__"[..], &b"up"[..]),
            (&b"env"[..], &b"prod"[..]),
            (&b"env"[..], &b""[..]),
        ],
        vec![
            (&b"__name__"[..], &b"up"[..]),
            (&b"env"[..], &b""[..]),
            (&b"env"[..], &b"prod"[..]),
        ],
        vec![
            (&b"__name__"[..], &b"up"[..]),
            (&b"env"[..], &b""[..]),
            (&b"env"[..], &b""[..]),
        ],
    ] {
        let err = canonicalize_labels(dup_with_empty).expect_err("duplicate label with empty");
        assert_eq!(err.http_status_code(), 400);
    }

    // Exact 512 non-empty labels (+ 5 elided uniquely-named empty labels) succeeds; 513 non-empty fails 400!
    let mut exact_512: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(520);
    exact_512.push((b"__name__".to_vec(), b"metric_512".to_vec()));
    for i in 0..(MAX_CANONICAL_LABELS_PER_SERIES - 1) {
        exact_512.push((format!("lbl_{i:04}").into_bytes(), b"v".to_vec()));
    }
    for j in 0..5 {
        exact_512.push((format!("empty_{j}").into_bytes(), Vec::new()));
    }
    let canon_512 =
        canonicalize_labels(exact_512.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
            .expect("exact 512 non-empty");
    assert_eq!(canon_512.len(), MAX_CANONICAL_LABELS_PER_SERIES);

    exact_512.push((b"lbl_overflow".to_vec(), b"v".to_vec()));
    let over_err = canonicalize_labels(exact_512.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
        .expect_err("513 non-empty must fail");
    assert_eq!(over_err.http_status_code(), 400);

    // 2. RTR-NOTE-2: Secondary has `sec.committed_seq = 95 >= req_seq (90)`,
    //    but `sec.coverage.committed_seq = 92 < 95` -> MUST NOT offload to secondary; falls back to Primary!
    let full = SlotRange::ALL;
    let primary = ReplicaRouteState::healthy_primary(
        NodeId(1),
        ScopeGroupId(1),
        TabletId(10),
        full,
        Epoch(1),
        TabletSeq(100),
    );
    let mut sec = ReplicaRouteState::healthy_secondary(
        NodeId(2),
        ScopeGroupId(1),
        TabletId(10),
        full,
        Epoch(1),
        TabletSeq(95),
    );
    sec.coverage.committed_seq = TabletSeq(92); // coverage manifest lags behind replica watermark 95!

    let group = ScopeGroupTopology::new(
        ScopeGroupId(1),
        vec![TabletRouteEntry {
            scope_group: ScopeGroupId(1),
            tablet_id: TabletId(10),
            slot_range: full,
            epoch: Epoch(1),
            primary,
            secondary: Some(sec),
            retained_donors: Vec::new(),
        }],
    )
    .expect("group");
    let shared = ScopeGroupTopology::uniform(
        ScopeGroupId::SHARED,
        32,
        100,
        &[NodeId(1), NodeId(2)],
        Epoch(1),
        TabletSeq(1),
    )
    .expect("shared");
    let mut b = RoutingTableBuilder::new(1);
    b.add_scope_group(shared).add_scope_group(group);
    b.register_scope(
        RouteKey::parse_user_key("acme:note2").expect("rk"),
        ScopeId(10),
        ScopePlacement::Dedicated {
            group_id: ScopeGroupId(1),
        },
    )
    .expect("reg");
    let snap = b.build().expect("snap");

    let ctx = AuthorizedReadContext {
        principal_id: Some("acme".to_owned()),
        authorized_scopes: vec![ScopeId(10)],
        tenant_namespace: Some("acme".to_owned()),
        passthrough_scope_org_id: Some("acme:note2".to_owned()),
        is_platform_admin: false,
    };
    let plan = plan_query_fanout(
        &ctx,
        1_000,
        2_000,
        0,
        Some(TabletSeq(90)),
        &QueryAstSummary::aggregation(PromqlAggOp::Sum, GroupingModifier::None),
        4096,
        &snap,
    )
    .expect("fallback to primary");
    assert_eq!(plan.tablet_reads[0].role, SelectedReadRole::PrimaryLease);
    assert_eq!(plan.tablet_reads[0].target_node, NodeId(1));
}

#[test]
fn history_authorized_namespace_returns_one_scope() {
    let mut builder = RoutingTableBuilder::new(1);
    builder.add_scope_group(
        ScopeGroupTopology::uniform(
            ScopeGroupId::SHARED,
            1,
            1,
            &[NodeId(1), NodeId(2)],
            Epoch(1),
            TabletSeq(1),
        )
        .unwrap(),
    );
    builder
        .register_scope(
            RouteKey::parse_user_key("demo:one").unwrap(),
            ScopeId(10),
            ScopePlacement::shared_k2(),
        )
        .unwrap();
    let snapshot = builder.build().unwrap();
    let mut auth = AuthPolicy::strict();
    auth.register_token(
        "fixture",
        TokenPrincipal::new(
            "demo",
            vec![ScopeGrant::namespace_wildcard("demo", AccessMode::Read).unwrap()],
        ),
    );
    let granted = auth
        .authorize_read(
            &QueryScopeRequest::NamespaceWildcard("demo".into()),
            Some("fixture"),
            &snapshot,
        )
        .expect("granted namespace");
    assert_eq!(granted.authorized_scopes, vec![ScopeId(10)]);
    assert_eq!(granted.passthrough_scope_org_id.as_deref(), Some("demo"));
}

#[test]
fn history_authorized_shared_range_includes_last_owned_millisecond() {
    let nodes = [NodeId(1), NodeId(2)];
    let group =
        ScopeGroupTopology::uniform(ScopeGroupId::SHARED, 1, 1, &nodes, Epoch(1), TabletSeq(1))
            .unwrap();
    let dedicated =
        ScopeGroupTopology::uniform(ScopeGroupId(7), 1, 2, &nodes, Epoch(1), TabletSeq(1)).unwrap();
    let scope = ScopeId(10);
    let mut b = RoutingTableBuilder::new(1);
    b.add_scope_group(group);
    let route = RouteKey::parse_user_key("demo:one").unwrap();
    b.register_scope(route.clone(), scope, ScopePlacement::shared_k2())
        .unwrap();
    let snap = b
        .build()
        .unwrap()
        .promote_scope_to_dedicated(scope, dedicated, 100)
        .unwrap();
    let grant = ScopeGrant::Exact {
        key: route.clone(),
        access: AccessMode::Read,
    };
    let mut auth = AuthPolicy::strict();
    auth.register_token("fixture", TokenPrincipal::new("demo", vec![grant]));
    let granted = auth
        .authorize_read(
            &QueryScopeRequest::SingleRoute(Some(route)),
            Some("fixture"),
            &snap,
        )
        .unwrap();
    let window = TimeRange::inclusive(95, 105).unwrap();
    let old = snap.owned_time_ranges_for_tablet(
        ScopeGroupId::SHARED,
        TabletId(1),
        &granted.authorized_scopes,
        window,
    );
    assert_eq!(old, vec![TimeRange::inclusive(95, 99).unwrap()]);
}
