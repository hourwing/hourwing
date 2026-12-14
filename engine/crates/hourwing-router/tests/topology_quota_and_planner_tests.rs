// SPDX-License-Identifier: Apache-2.0
//! Integration & unit tests for versioned `RoutingTableSnapshot`, zero-copy rename,
//! 32-macro-segment Shuffle Sharding collision bounds, `T_switch` promotion dual-group union,
//! DRR fair queuing, 32-tablet node coalescing (with `MemTabletEngine` single-WAL-sync proof),
//! D7 secondary offload / M2 donor fallback, and M4 `PushdownPlan` classification.

use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, Span};
use hourwing_remote::{encode_series, Sample, SampleValue};
use hourwing_router::{
    classify_promql_pushdown, plan_decoded_write_batch, plan_query_fanout, AccessMode, AuthPolicy,
    AuthorizedReadContext, FallbackReason, GroupingModifier, IncomingSample, IncomingWriteSeries,
    PartialAggKind, PromotedScopePlacement, PromqlAggOp, PushdownPlan, QueryAstSummary,
    QueryScopeRequest, QuotaDimension, QuotaEnforcer, QuotaLimits, ReplicaRouteState, RouteKey,
    RouterError, RoutingTableBuilder, ScopeFairQueue, ScopeGrant, ScopeGroupTopology,
    ScopePlacement, SelectedReadRole, StatelessRouter, TabletRouteEntry, TokenPrincipal,
    WriteQuotaCost,
};
use hourwing_tablet_contract::{
    encode_canonical_label_bytes, select_shared_macro_subset, BackfillSourceState, CanonicalLabel,
    CommittedReadView, CoverageManifest, Epoch, MonoMillis, NodeId, NodeWriteBatch, OriginSeq,
    ReadWatermark, RetryLedgerConfig, ScopeGroupId, ScopeId, SeqRange, SimClock, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange, DEFAULT_MACRO_SEGMENTS, SLOTS_PER_MACRO_SEGMENT,
};
use std::collections::BTreeSet;
use std::sync::Arc;

#[test]
fn zero_copy_route_key_rename_preserves_scope_id_placement_and_updates_namespace_index() {
    let nodes = [NodeId(1), NodeId(2), NodeId(3)];
    let shared =
        ScopeGroupTopology::uniform(ScopeGroupId::SHARED, 32, 1, &nodes, Epoch(1), TabletSeq(10))
            .expect("shared");

    let mut builder = RoutingTableBuilder::new(7);
    builder.add_scope_group(shared);
    let old_rk = RouteKey::parse_user_key("legacyorg:payments").expect("old");
    let keep_rk = RouteKey::parse_user_key("acme:search").expect("keep");
    builder
        .register_scope(old_rk.clone(), ScopeId(42), ScopePlacement::shared_k4())
        .expect("reg 42")
        .register_scope(keep_rk.clone(), ScopeId(43), ScopePlacement::shared_k2())
        .expect("reg 43");
    let snap_v7 = builder.build().expect("v7");

    let label_bytes = encode_canonical_label_bytes(&[
        CanonicalLabel::new("__name__", "tx_total").expect("l"),
        CanonicalLabel::new("region", "ap-gz").expect("l"),
    ]);
    let target_before = snap_v7
        .route_write_target(ScopeId(42), &label_bytes, 1_000)
        .expect("route before");

    // Rename across namespaces: `legacyorg:payments` -> `acme:payments`
    let new_rk = RouteKey::parse_user_key("acme:payments").expect("new");
    let (snap_v8, preserved_id) = snap_v7
        .rename_route_key(&old_rk, &new_rk)
        .expect("zero-copy rename");

    assert_eq!(preserved_id, ScopeId(42));
    assert_eq!(snap_v8.catalog_version(), 8);
    assert!(matches!(
        snap_v8.resolve_scope_id(&old_rk),
        Err(RouterError::UnknownRouteKey { .. })
    ));
    assert_eq!(snap_v8.resolve_scope_id(&new_rk), Ok(ScopeId(42)));
    assert_eq!(snap_v8.resolve_route_key(ScopeId(42)), Some(&new_rk));
    assert!(snap_v8.scopes_in_namespace("legacyorg").is_empty());
    assert_eq!(
        snap_v8.scopes_in_namespace("acme"),
        &[ScopeId(42), ScopeId(43)]
    );

    // Physical tablet & slot mapping for ScopeId(42) are 100% unchanged!
    let target_after = snap_v8
        .route_write_target(ScopeId(42), &label_bytes, 1_000)
        .expect("route after");
    assert_eq!(target_before.slot, target_after.slot);
    assert_eq!(
        target_before.tablet.tablet_id,
        target_after.tablet.tablet_id
    );
}

#[test]
fn macro_segment_shuffle_sharding_confines_blast_radius_and_bounds_pairwise_collisions() {
    let nodes = [NodeId(1), NodeId(2), NodeId(3)];
    let shared = ScopeGroupTopology::uniform(
        ScopeGroupId::SHARED,
        DEFAULT_MACRO_SEGMENTS,
        1000,
        &nodes,
        Epoch(1),
        TabletSeq(1),
    )
    .expect("shared 32");

    let mut builder = RoutingTableBuilder::new(1);
    builder.add_scope_group(shared);
    builder
        .register_scope(
            RouteKey::parse_user_key("small_k2").expect("k2"),
            ScopeId(100),
            ScopePlacement::shared_k2(),
        )
        .expect("reg k2")
        .register_scope(
            RouteKey::parse_user_key("small_k4").expect("k4"),
            ScopeId(101),
            ScopePlacement::shared_k4(),
        )
        .expect("reg k4");
    let snap = builder.build().expect("snap");

    // Verify k=2 touches AT MOST 2 contiguous 128-slot macro tablets out of 32, and k=4 touches AT MOST 4!
    for (sid, expected_k) in [(ScopeId(100), 2usize), (ScopeId(101), 4usize)] {
        let query_tablets = snap
            .resolve_query_tablets_for_scope(sid, TimeRange::inclusive(0, 10_000).expect("tr"))
            .expect("query tablets");
        assert_eq!(query_tablets.len(), expected_k);
        let allowed_ids: BTreeSet<TabletId> =
            query_tablets.iter().map(|(_, t)| t.tablet_id).collect();

        let mut hit_ids = BTreeSet::new();
        for i in 0..512u32 {
            let bytes = encode_canonical_label_bytes(&[
                CanonicalLabel::new("__name__", "cpu_seconds_total").expect("l"),
                CanonicalLabel::new("pod", format!("pod-{i}")).expect("l"),
            ]);
            let routed = snap.route_write_target(sid, &bytes, 1_000).expect("route");
            assert_eq!(routed.tablet.slot_range.len(), SLOTS_PER_MACRO_SEGMENT);
            assert!(allowed_ids.contains(&routed.tablet.tablet_id));
            hit_ids.insert(routed.tablet.tablet_id);
        }
        assert_eq!(hit_ids.len(), expected_k);
    }

    // Verify pairwise collision boundary across 200 unrelated small tenants for k=2 and k=4 in M=32:
    // Theoretical expected shared macros E[|A ∩ B|] = k^2 / 32 (0.125 for k=2, 0.50 for k=4).
    let tenant_count = 200u32;
    let total_pairs = (tenant_count as usize * (tenant_count as usize - 1)) / 2;

    let subsets_k2: Vec<Vec<u16>> = (2..2 + tenant_count)
        .map(|id| select_shared_macro_subset(ScopeId(id), 32, 2).expect("k2"))
        .collect();
    let mut overlap_sum_k2 = 0usize;
    let mut full_collision_k2 = 0usize;
    for i in 0..subsets_k2.len() {
        for j in (i + 1)..subsets_k2.len() {
            let inter = subsets_k2[i]
                .iter()
                .filter(|m| subsets_k2[j].contains(m))
                .count();
            overlap_sum_k2 += inter;
            if inter == 2 {
                full_collision_k2 += 1;
            }
        }
    }
    let mean_overlap_k2 = overlap_sum_k2 as f64 / total_pairs as f64;
    let full_collision_rate_k2 = full_collision_k2 as f64 / total_pairs as f64;
    // Must stay tightly bounded around 0.125 and full-subset collision ~ 1/496 (~0.0020) < 1%!
    assert!(
        (0.08..=0.18).contains(&mean_overlap_k2),
        "unexpected k=2 mean macro overlap: {mean_overlap_k2}"
    );
    assert!(
        full_collision_rate_k2 < 0.01,
        "unexpected k=2 full collision rate: {full_collision_rate_k2}"
    );

    let subsets_k4: Vec<Vec<u16>> = (1000..1000 + tenant_count)
        .map(|id| select_shared_macro_subset(ScopeId(id), 32, 4).expect("k4"))
        .collect();
    let mut overlap_sum_k4 = 0usize;
    let mut full_collision_k4 = 0usize;
    for i in 0..subsets_k4.len() {
        for j in (i + 1)..subsets_k4.len() {
            let inter = subsets_k4[i]
                .iter()
                .filter(|m| subsets_k4[j].contains(m))
                .count();
            overlap_sum_k4 += inter;
            if inter == 4 {
                full_collision_k4 += 1;
            }
        }
    }
    let mean_overlap_k4 = overlap_sum_k4 as f64 / total_pairs as f64;
    assert!(
        (0.40..=0.60).contains(&mean_overlap_k4),
        "unexpected k=4 mean macro overlap: {mean_overlap_k4}"
    );
    assert_eq!(
        full_collision_k4, 0,
        "C(32,4)=35960 => expected 0 full k=4 collisions"
    );
}

#[test]
fn promoted_scope_t_switch_routes_writes_and_plans_exact_dual_group_union_queries() {
    let nodes = [NodeId(1), NodeId(2), NodeId(3)];
    let shared = ScopeGroupTopology::uniform(
        ScopeGroupId::SHARED,
        32,
        100,
        &nodes,
        Epoch(1),
        TabletSeq(20),
    )
    .expect("shared");
    let dedicated_g5 =
        ScopeGroupTopology::uniform(ScopeGroupId(5), 16, 500, &nodes, Epoch(1), TabletSeq(5))
            .expect("dedicated 16");

    let mut builder = RoutingTableBuilder::new(1);
    builder.add_scope_group(shared);
    builder
        .register_scope(
            RouteKey::parse_user_key("growth:app").expect("rk"),
            ScopeId(50),
            ScopePlacement::shared_k4(),
        )
        .expect("reg");
    let snap_before = builder.build().expect("before");

    let t_switch: i64 = 1_700_000_000_000;
    let snap_promoted = snap_before
        .promote_scope_to_dedicated(ScopeId(50), dedicated_g5, t_switch)
        .expect("promote");

    assert_eq!(
        snap_promoted.scope_placement(ScopeId(50)).expect("p"),
        ScopePlacement::Promoted(PromotedScopePlacement {
            old_shared_k: 4,
            new_group: ScopeGroupId(5),
            switch_ts_ms: t_switch,
        })
    );

    // 1. Write batch straddling T_switch splits pre-switch samples to SHARED and >= T_switch samples to Group 5!
    let straddling_series = IncomingWriteSeries {
        raw_labels: vec![
            (b"__name__".to_vec(), b"orders_total".to_vec()),
            (b"az".to_vec(), b"gz-1".to_vec()),
        ],
        samples: vec![
            IncomingSample::float(t_switch - 1_000, 10.0),
            IncomingSample::float(t_switch, 11.0),
            IncomingSample::float(t_switch + 5_000, 12.0),
        ],
    };
    let write_plan = plan_decoded_write_batch(
        ScopeId(50),
        [0x44; 32],
        &[straddling_series],
        t_switch + 5_000,
        &snap_promoted,
    )
    .expect("straddling write");
    assert_eq!(write_plan.total_samples, 3);
    assert_eq!(write_plan.total_tablet_sub_batches, 2);

    let touched_groups: BTreeSet<ScopeGroupId> = write_plan
        .node_plans
        .iter()
        .flat_map(|np| np.sub_batches.iter().map(|sb| sb.scope_group))
        .collect();
    assert_eq!(
        touched_groups,
        BTreeSet::from([ScopeGroupId::SHARED, ScopeGroupId(5)])
    );

    let ctx = AuthorizedReadContext {
        principal_id: Some("growth".to_owned()),
        authorized_scopes: vec![ScopeId(50)],
        tenant_namespace: Some("growth".to_owned()),
        passthrough_scope_org_id: Some("growth:app".to_owned()),
        is_platform_admin: false,
    };
    let sum_ast = QueryAstSummary::aggregation(PromqlAggOp::Sum, GroupingModifier::None);

    // 2. Query strictly before T_switch -> ONLY 4 old SHARED macro tablets (pushdown eligible)!
    let q_before = plan_query_fanout(
        &ctx,
        t_switch - 60_000,
        t_switch - 1,
        30_000,
        None,
        &sum_ast,
        16 * 1024 * 1024,
        &snap_promoted,
    )
    .expect("q_before");
    assert!(!q_before.spans_promotion_switch);
    assert!(matches!(
        q_before.pushdown,
        PushdownPlan::PartialAggPushdown {
            kind: PartialAggKind::Sum,
            ..
        }
    ));
    assert_eq!(q_before.tablet_reads.len(), 4);
    assert!(q_before
        .tablet_reads
        .iter()
        .all(|r| r.scope_group == ScopeGroupId::SHARED));

    // 3. Query strictly >= T_switch (including lookback: start - lookback >= t_switch) -> ONLY 16 Group 5 tablets (pushdown eligible)!
    let q_after = plan_query_fanout(
        &ctx,
        t_switch + 60_000,
        t_switch + 120_000,
        60_000,
        None,
        &sum_ast,
        16 * 1024 * 1024,
        &snap_promoted,
    )
    .expect("q_after");
    assert!(!q_after.spans_promotion_switch);
    assert!(matches!(
        q_after.pushdown,
        PushdownPlan::PartialAggPushdown {
            kind: PartialAggKind::Sum,
            ..
        }
    ));
    assert_eq!(q_after.tablet_reads.len(), 16);
    assert!(q_after
        .tablet_reads
        .iter()
        .all(|r| r.scope_group == ScopeGroupId(5)));

    // 4. Query crossing T_switch (via `[start - lookback, end]`) -> EXACT UNION of 4 SHARED + 16 Group 5 = 20 tablets,
    //    AND unconditionally routes to `RawSeriesStreamFallback { reason: CrossPromotionRangeStitching }` even on pure `sum(orders_total)` (RTR-DEF-1)!
    let q_span = plan_query_fanout(
        &ctx,
        t_switch + 10_000,
        t_switch + 60_000,
        30_000, // effective_start = t_switch - 20_000 < t_switch!
        None,
        &sum_ast,
        16 * 1024 * 1024,
        &snap_promoted,
    )
    .expect("q_span");
    assert!(q_span.spans_promotion_switch);
    assert_eq!(
        q_span.pushdown,
        PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::CrossPromotionRangeStitching,
            hard_memory_budget_bytes: 16 * 1024 * 1024,
        }
    );
    assert_eq!(q_span.tablet_reads.len(), 4 + 16);
    assert_eq!(
        q_span
            .tablet_reads
            .iter()
            .filter(|r| r.scope_group == ScopeGroupId::SHARED)
            .count(),
        4
    );
    assert_eq!(
        q_span
            .tablet_reads
            .iter()
            .filter(|r| r.scope_group == ScopeGroupId(5))
            .count(),
        16
    );
}

#[test]
fn quota_enforcer_transactional_tenant_aggregate_and_drr_fair_queue_starvation_immunity() {
    let mut enforcer = QuotaEnforcer::new(QuotaLimits::default());
    let sub_limits = QuotaLimits {
        max_active_series: 1_000,
        max_new_series_per_hour: 500,
        new_series_burst: 500,
        max_write_samples_per_sec: 1_000,
        write_samples_burst: 1_000,
        max_write_bytes_per_sec: 100_000,
        write_bytes_burst: 100_000,
        max_concurrent_queries: 3,
        max_query_scanned_series: 5_000,
        max_query_memory_bytes: 4 * 1024 * 1024,
    };
    let tenant_cap = QuotaLimits {
        max_write_samples_per_sec: 1_200,
        write_samples_burst: 1_200,
        max_concurrent_queries: 2,
        ..sub_limits
    };

    let t0 = MonoMillis(10_000);
    enforcer.set_scope_limits(ScopeId(11), sub_limits, t0); // acme:pay
    enforcer.set_scope_limits(ScopeId(12), sub_limits, t0); // acme:search
    enforcer.set_scope_limits(ScopeId(30), sub_limits, t0); // beta:core
    enforcer.set_tenant_aggregate_limits("acme", tenant_cap, t0);

    // acme:pay consumes 800 samples -> OK (remaining acme:* burst = 400)
    enforcer
        .admit_write(
            ScopeId(11),
            Some("acme"),
            WriteQuotaCost {
                new_series: 100,
                samples: 800,
                bytes: 8_000,
            },
            t0,
        )
        .expect("acme:pay write");
    assert_eq!(enforcer.active_series(ScopeId(11)), 100);

    // acme:search tries 600 samples -> passes scope limit (600 <= 1000) MUST fail `acme:*` aggregate (800 + 600 > 1200)
    // WITHOUT mutating `acme:search` active_series!
    let err = enforcer
        .admit_write(
            ScopeId(12),
            Some("acme"),
            WriteQuotaCost {
                new_series: 50,
                samples: 600,
                bytes: 6_000,
            },
            t0,
        )
        .expect_err("acme aggregate exceeded");
    assert_eq!(err.http_status_code(), 429);
    assert!(matches!(
        err,
        RouterError::QuotaExceeded {
            dimension: QuotaDimension::WriteSamplesRate,
            tenant_namespace: Some(ref ns),
            ..
        } if ns == "acme"
    ));
    assert_eq!(enforcer.active_series(ScopeId(12)), 0);

    // Unrelated tenant `beta:core` is 100% unaffected!
    enforcer
        .admit_write(
            ScopeId(30),
            Some("beta"),
            WriteQuotaCost {
                new_series: 200,
                samples: 900,
                bytes: 9_000,
            },
            t0,
        )
        .expect("beta unaffected");

    // Advance clock 1 second -> token bucket refills!
    enforcer
        .admit_write(
            ScopeId(12),
            Some("acme"),
            WriteQuotaCost {
                new_series: 50,
                samples: 600,
                bytes: 6_000,
            },
            MonoMillis(11_000),
        )
        .expect("refilled after 1s");

    // Tenant-level query concurrency cap (max 2 across acme:*) + release
    let p1 = enforcer
        .admit_query(&[ScopeId(11)], Some("acme"), 1_000, None)
        .expect("q1");
    let p2 = enforcer
        .admit_query(&[ScopeId(12)], Some("acme"), 1_000, None)
        .expect("q2");
    assert_eq!(
        enforcer
            .admit_query(&[ScopeId(11)], Some("acme"), 1_000, None)
            .expect_err("q3 blocked")
            .http_status_code(),
        429
    );
    enforcer.release_query(p1);
    let p3 = enforcer
        .admit_query(&[ScopeId(11)], Some("acme"), 1_000, None)
        .expect("q3 after release");
    enforcer.release_query(p2);
    enforcer.release_query(p3);

    // --- Deficit Round Robin (DRR) Fair Queue anti-starvation & weight test ---
    let mut fq: ScopeFairQueue<&'static str> =
        ScopeFairQueue::new(100, 50, 1_000).expect("fair queue");
    let quiet_a = ScopeId(2);
    let noisy_b = ScopeId(99);
    let weighted_c = ScopeId(3);
    fq.set_scope_weight(weighted_c, 2).expect("weight 2");

    // Noisy B floods 50 items (hitting its per-scope cap; 51st rejected without harming quiet A!)
    for _ in 0..50 {
        fq.enqueue(noisy_b, 100, "noisy-b").expect("enq b");
    }
    assert!(matches!(
        fq.enqueue(noisy_b, 100, "overflow-b"),
        Err(RouterError::FairQueueFull {
            scope_id: ScopeId(99),
            ..
        })
    ));

    // Quiet A and Weighted C enqueue while B has 50 items ahead of them
    fq.enqueue(quiet_a, 100, "quiet-a").expect("enq a");
    for _ in 0..4 {
        fq.enqueue(weighted_c, 100, "weighted-c").expect("enq c");
    }

    // First 4 pops MUST serve 1 noisy-b, 1 quiet-a, and 2 weighted-c (2:1 weight, ZERO starvation!)
    let mut first_round = Vec::new();
    for _ in 0..4 {
        let (sid, tag, _) = fq.dequeue().expect("pop");
        first_round.push((sid, tag));
    }
    assert_eq!(
        first_round,
        vec![
            (noisy_b, "noisy-b"),
            (quiet_a, "quiet-a"),
            (weighted_c, "weighted-c"),
            (weighted_c, "weighted-c"),
        ]
    );

    // Oversized single item (`cost = 1_000_000` >> `quantum = 100`) fast-forwards in O(1)
    let mut jumbo_fq: ScopeFairQueue<u32> = ScopeFairQueue::new(100, 4, 16).expect("jumbo");
    jumbo_fq
        .enqueue(quiet_a, 1_000_000, 777)
        .expect("jumbo enq");
    assert_eq!(jumbo_fq.dequeue(), Some((quiet_a, 777, 1_000_000)));
}

#[test]
fn thirty_two_tablet_write_coalesces_to_three_node_rpcs_and_commits_in_one_wal_sync_per_node() {
    let nodes = [NodeId(1), NodeId(2), NodeId(3)];
    let shared = ScopeGroupTopology::uniform(
        ScopeGroupId::SHARED,
        32,
        1,
        &nodes,
        Epoch(1),
        TabletSeq::ZERO,
    )
    .expect("shared");
    let dedicated_32 =
        ScopeGroupTopology::uniform(ScopeGroupId(2), 32, 101, &nodes, Epoch(1), TabletSeq::ZERO)
            .expect("dedicated 32");

    let mut builder = RoutingTableBuilder::new(1);
    builder
        .add_scope_group(shared)
        .add_scope_group(dedicated_32.clone());
    builder
        .register_scope(
            RouteKey::parse_user_key("big:prod").expect("big"),
            ScopeId(20),
            ScopePlacement::Dedicated {
                group_id: ScopeGroupId(2),
            },
        )
        .expect("reg 20")
        .register_scope(
            RouteKey::parse_user_key("rival:prod").expect("rival"),
            ScopeId(21),
            ScopePlacement::Dedicated {
                group_id: ScopeGroupId(2),
            },
        )
        .expect("reg 21");
    let snap = builder.build().expect("snap");

    // Build a mixed RW1 protobuf payload + native histogram batch spanning ALL 32 tablets!
    let mut rw1_pb = Vec::new();
    for i in 0..400u32 {
        let host = format!("node-{i:04}");
        encode_series(
            &mut rw1_pb,
            &[
                (&b"host"[..], host.as_bytes()),
                (&b"__name__"[..], &b"rpc_duration_ms"[..]), // intentionally unsorted to test canonicalization!
                (&b"empty_drop"[..], &b""[..]),              // empty label dropped cleanly!
            ],
            &[Sample {
                value: f64::from(i) * 1.5,
                timestamp: 10_000 + i64::from(i),
            }],
        );
    }

    let mut strict = AuthPolicy::strict();
    strict
        .register_token(
            "tok-big",
            TokenPrincipal::new(
                "big",
                vec![ScopeGrant::Exact {
                    key: RouteKey::parse("big:prod").expect("rk"),
                    access: AccessMode::ReadWrite,
                }],
            ),
        )
        .register_token(
            "tok-rival",
            TokenPrincipal::new(
                "rival",
                vec![ScopeGrant::Exact {
                    key: RouteKey::parse("rival:prod").expect("rk"),
                    access: AccessMode::ReadWrite,
                }],
            ),
        );

    let mut router = StatelessRouter::new(
        strict,
        snap.clone(),
        QuotaEnforcer::new(QuotaLimits {
            max_write_bytes_per_sec: 128 * 1024 * 1024,
            write_bytes_burst: 128 * 1024 * 1024,
            ..QuotaLimits::default()
        }),
    );

    let routed_big = router
        .route_http_rw1_write(
            "/r/big:prod/api/v1/write",
            [("Authorization", "Bearer tok-big")],
            &rw1_pb,
            400,
            MonoMillis(10_000),
        )
        .expect("route big rw1");

    // 1. All 32 tablets in ScopeGroupId(2) are touched, yet coalesced into EXACTLY 3 NodeWriteRpcPlans!
    assert_eq!(routed_big.extracted.canonical_path, "/api/v1/write");
    assert_eq!(routed_big.plan.total_series, 400);
    assert_eq!(routed_big.plan.total_samples, 400);
    assert_eq!(routed_big.plan.total_tablet_sub_batches, 32);
    assert_eq!(routed_big.plan.node_plans.len(), 3);

    for np in &routed_big.plan.node_plans {
        for sb in &np.sub_batches {
            assert_eq!(sb.primary_node, np.target_node);
            assert_eq!(
                sb.sub_batch_id,
                SubBatchId::derive(
                    &routed_big.plan.request_sha256,
                    sb.scope_group,
                    sb.tablet_id
                )
            );
        }
    }

    // Also verify Native Histogram routing in decoded write batch
    let valid_hist = Histogram {
        schema: 0,
        zero_threshold: 0.001,
        sum: 12.5,
        reset_hint: ResetHint::No,
        positive_spans: vec![Span {
            offset: 1,
            length: 2,
        }],
        negative_spans: Vec::new(),
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count: 5,
            zero_count: 1,
            positive_deltas: vec![3, -2], // buckets: 3, 1 -> 3 + 1 + zero(1) = 5 == count!
            negative_deltas: Vec::new(),
        },
    };
    valid_hist.validate().expect("valid native histogram");
    let hist_plan = plan_decoded_write_batch(
        ScopeId(20),
        [0x99; 32],
        &[IncomingWriteSeries {
            raw_labels: vec![(b"__name__".to_vec(), b"req_hist".to_vec())],
            samples: vec![IncomingSample::histogram(20_000, valid_hist)],
        }],
        20_000,
        &snap,
    )
    .expect("hist plan");
    assert_eq!(hist_plan.total_samples, 1);
    assert!(matches!(
        hist_plan.node_plans[0].sub_batches[0].series[0].samples[0].value,
        SampleValue::Histogram(_)
    ));

    // 2. Rival tenant writes the EXACT SAME 400 metric+label series into the same dedicated/shared tablets:
    let routed_rival = router
        .route_http_rw1_write(
            "/api/v1/write",
            [
                ("X-Scope-OrgID", "rival:prod"),
                ("Authorization", "Bearer tok-rival"),
            ],
            &rw1_pb,
            400,
            MonoMillis(10_000),
        )
        .expect("route rival rw1");

    // 3. Execute both plans end-to-end on 3 `MemTabletEngine` node pools and verify:
    //    - Each NodeWriteRpcPlan performs `wal_sync_ops == 1` (single shared-WAL group commit for ~11 tablets!);
    //    - ScopeId(20) and ScopeId(21) remain 100% isolated in `open_read_view`!
    let clock = Arc::new(SimClock::new(1_000_000_000));
    let mut node_engines = [
        hourwing_tablet_contract::MemTabletEngine::new(
            Arc::clone(&clock),
            RetryLedgerConfig::default(),
        )
        .expect("n1"),
        hourwing_tablet_contract::MemTabletEngine::new(
            Arc::clone(&clock),
            RetryLedgerConfig::default(),
        )
        .expect("n2"),
        hourwing_tablet_contract::MemTabletEngine::new(
            Arc::clone(&clock),
            RetryLedgerConfig::default(),
        )
        .expect("n3"),
    ];

    for t in dedicated_32.tablets() {
        let p_idx = (t.primary.node_id.0 - 1) as usize;
        node_engines[p_idx]
            .register_tablet(TabletRegistration::standard(
                t.scope_group,
                t.tablet_id,
                t.slot_range,
                t.epoch,
                TabletRole::Primary,
                CoverageManifest::new_full(t.scope_group, t.tablet_id, t.slot_range, t.epoch),
            ))
            .expect("reg primary");
    }

    for plan in [&routed_big.plan, &routed_rival.plan] {
        for np in &plan.node_plans {
            let engine = &mut node_engines[(np.target_node.0 - 1) as usize];
            let mut contract_subs = Vec::with_capacity(np.sub_batches.len());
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
                        .expect("alloc series");
                    defs.push(def.clone());
                    for smp in &rs.samples {
                        samples.push((def.series_id, smp.timestamp_ms, smp.value.clone()));
                    }
                }
                contract_subs.push(TabletWriteSubBatch {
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
            let outcome = engine.submit_node_write_batch(NodeWriteBatch {
                sub_batches: contract_subs,
            });
            // D12 proof: 10–11 tablets on this node persisted in ONE single shared-WAL sync!
            assert_eq!(outcome.wal_sync_ops, 1);
            for ack_res in outcome.results {
                let ack = ack_res.expect("sub-batch durable");
                engine
                    .advance_committed_seq(ack.tablet_id, ack.receipt.epoch, ack.receipt.tablet_seq)
                    .expect("commit");
            }
        }
    }

    // Verify hard read isolation: reading ScopeId(20) across all 32 tablets returns exact 400 series
    // and never sees ScopeId(21)'s SeriesIds!
    let mut big_series_count = 0usize;
    for t in dedicated_32.tablets() {
        let engine = &node_engines[(t.primary.node_id.0 - 1) as usize];
        let wm = ReadWatermark::new(Epoch(1), TabletSeq(2));
        let view_big = engine
            .open_read_view(t.tablet_id, ScopeId(20), wm)
            .expect("view big");
        let view_rival = engine
            .open_read_view(t.tablet_id, ScopeId(21), wm)
            .expect("view rival");
        let s_big = view_big.visible_series();
        let s_rival = view_rival.visible_series();
        big_series_count += s_big.len();
        for b in &s_big {
            assert_eq!(b.scope_id, ScopeId(20));
            assert!(s_rival.iter().all(|r| r.series_id != b.series_id));
        }
    }
    // Also verify end-to-end StatelessRouter::route_http_query pipeline
    let routed_query = router
        .route_http_query(
            "/r/big:prod/api/v1/query?query=sum(rpc_duration_ms)",
            [("Authorization", "Bearer tok-big")],
            Some(QueryScopeRequest::SingleRoute(Some(
                RouteKey::parse("big:prod").expect("rk"),
            ))),
            10_000,
            20_000,
            5_000,
            None,
            &QueryAstSummary::aggregation(PromqlAggOp::Sum, GroupingModifier::None),
            400,
            Some(8 * 1024 * 1024),
        )
        .expect("route_http_query");
    assert_eq!(routed_query.extracted.canonical_path, "/api/v1/query");
    assert_eq!(routed_query.plan.tablet_reads.len(), 32);
    assert_eq!(routed_query.plan.node_plans.len(), 3);
    router.quotas_mut().release_query(routed_query.permit);

    assert_eq!(big_series_count, 400);
}

#[test]
fn d7_secondary_offload_m2_donor_fallback_and_m4_pushdown_classifier() {
    // 1. M4 PromQL Pushdown Classifier exhaustive verification
    let budget = 32 * 1024 * 1024;
    for (name, k, expected) in [
        ("sum", None, PartialAggKind::Sum),
        ("COUNT", None, PartialAggKind::Count),
        ("min", None, PartialAggKind::Min),
        ("max", None, PartialAggKind::Max),
        ("topk", Some(5), PartialAggKind::TopK { k: 5 }),
        ("bottomk", Some(3), PartialAggKind::BottomK { k: 3 }),
        ("group", None, PartialAggKind::Group),
        (
            "native_histogram_bucket_merge",
            None,
            PartialAggKind::NativeHistogramBucketMerge,
        ),
    ] {
        let op = PromqlAggOp::from_name(name, k).expect(name);
        let plan = classify_promql_pushdown(
            &QueryAstSummary::aggregation(op, GroupingModifier::By(vec!["ns".to_owned()])),
            false,
            budget,
        )
        .expect("classify");
        assert_eq!(
            plan,
            PushdownPlan::PartialAggPushdown {
                kind: expected,
                grouping: GroupingModifier::By(vec!["ns".to_owned()]),
                hard_memory_budget_bytes: budget,
            }
        );
    }

    // M4 non-mergeable aggregations MUST route to RawSeriesStreamFallback with hard memory budget!
    for non_mergeable in [
        "quantile",
        "count_values",
        "stddev",
        "stdvar",
        "avg",
        "limitk",
        "limit_ratio",
    ] {
        let op = PromqlAggOp::from_name(non_mergeable, Some(10)).expect(non_mergeable);
        let plan = classify_promql_pushdown(
            &QueryAstSummary::aggregation(op, GroupingModifier::None),
            false,
            budget,
        )
        .expect("classify fallback");
        assert_eq!(
            plan,
            PushdownPlan::RawSeriesStreamFallback {
                reason: FallbackReason::NonMergeableAggregation(op),
                hard_memory_budget_bytes: budget,
            }
        );
    }

    // Subquery & cross-T_switch range function also fall back to RawSeriesStreamFallback
    let mut subq_ast = QueryAstSummary::aggregation(PromqlAggOp::Sum, GroupingModifier::None);
    subq_ast.has_unpushable_subquery = true;
    assert_eq!(
        classify_promql_pushdown(&subq_ast, false, budget).expect("subq"),
        PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::UnpushableSubquery,
            hard_memory_budget_bytes: budget,
        }
    );

    let range_ast =
        QueryAstSummary::aggregation_over_range_fn(PromqlAggOp::Sum, GroupingModifier::None);
    assert_eq!(
        classify_promql_pushdown(&range_ast, true, budget).expect("cross switch range"),
        PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::CrossPromotionRangeStitching,
            hard_memory_budget_bytes: budget,
        }
    );

    // Zero memory budget is rejected!
    assert_eq!(
        classify_promql_pushdown(&range_ast, false, 0)
            .expect_err("zero budget")
            .http_status_code(),
        400
    );

    // 2. D7 Replica Selection: PrimaryLease vs SecondaryOffload vs M2 RetainedSource fallback
    let range_full = SlotRange::ALL;
    let primary_ok = ReplicaRouteState::healthy_primary(
        NodeId(1),
        ScopeGroupId(1),
        TabletId(10),
        range_full,
        Epoch(2),
        TabletSeq(100),
    );
    let secondary_caught_up = ReplicaRouteState::healthy_secondary(
        NodeId(2),
        ScopeGroupId(1),
        TabletId(10),
        range_full,
        Epoch(2),
        TabletSeq(95),
    );

    let build_snap = |tablet: TabletRouteEntry| {
        let group = ScopeGroupTopology::new(ScopeGroupId(1), vec![tablet]).expect("group");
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
            RouteKey::parse_user_key("acme:core").expect("rk"),
            ScopeId(10),
            ScopePlacement::Dedicated {
                group_id: ScopeGroupId(1),
            },
        )
        .expect("reg");
        b.build().expect("snap")
    };

    let snap = build_snap(TabletRouteEntry {
        scope_group: ScopeGroupId(1),
        tablet_id: TabletId(10),
        slot_range: range_full,
        epoch: Epoch(2),
        primary: primary_ok.clone(),
        secondary: Some(secondary_caught_up),
        retained_donors: Vec::new(),
    });

    let ctx = AuthorizedReadContext {
        principal_id: Some("acme".to_owned()),
        authorized_scopes: vec![ScopeId(10)],
        tenant_namespace: Some("acme".to_owned()),
        passthrough_scope_org_id: Some("acme:core".to_owned()),
        is_platform_admin: false,
    };
    let ast = QueryAstSummary::aggregation(PromqlAggOp::Quantile, GroupingModifier::None);

    // Without `min_visible_seq`: MUST default to PrimaryLease!
    let p_default =
        plan_query_fanout(&ctx, 1_000, 5_000, 0, None, &ast, 1024, &snap).expect("default");
    assert_eq!(
        p_default.tablet_reads[0].role,
        SelectedReadRole::PrimaryLease
    );
    assert_eq!(p_default.tablet_reads[0].target_node, NodeId(1));

    // With `min_visible_seq = Some(90)` (<= secondary's 95): offloads to SecondaryOffload!
    let mut p_sec = plan_query_fanout(
        &ctx,
        1_000,
        5_000,
        0,
        Some(TabletSeq(90)),
        &ast,
        1024,
        &snap,
    )
    .expect("offload");
    assert_eq!(
        p_sec.tablet_reads[0].role,
        SelectedReadRole::SecondaryOffload
    );
    assert_eq!(p_sec.tablet_reads[0].target_node, NodeId(2));

    // Verify M4 hard memory budget guard on the returned plan!
    p_sec.memory_tracker.try_reserve(800).expect("within 1024B");
    assert_eq!(
        p_sec
            .memory_tracker
            .try_reserve(300)
            .expect_err("exceeds 1024B")
            .http_status_code(),
        429
    );

    // With `min_visible_seq = Some(98)` (> secondary's 95, <= primary's 100): falls back to PrimaryLease!
    let p_lag = plan_query_fanout(
        &ctx,
        1_000,
        5_000,
        0,
        Some(TabletSeq(98)),
        &ast,
        1024,
        &snap,
    )
    .expect("fallback primary");
    assert_eq!(p_lag.tablet_reads[0].role, SelectedReadRole::PrimaryLease);
    assert_eq!(p_lag.tablet_reads[0].target_node, NodeId(1));

    // Primary with expired read lease -> fails closed with 503 PrimaryLeaseUnavailable!
    let mut primary_no_lease = primary_ok.clone();
    primary_no_lease.read_lease_valid = false;
    let snap_no_lease = build_snap(TabletRouteEntry {
        scope_group: ScopeGroupId(1),
        tablet_id: TabletId(10),
        slot_range: range_full,
        epoch: Epoch(2),
        primary: primary_no_lease,
        secondary: None,
        retained_donors: Vec::new(),
    });
    assert_eq!(
        plan_query_fanout(&ctx, 1_000, 5_000, 0, None, &ast, 1024, &snap_no_lease)
            .expect_err("no lease")
            .http_status_code(),
        503
    );

    // M2 Backfilling Primary + healthy RetainedSource donor on Node 3 -> succeeds via `historical_fallback`!
    let mut backfilling_cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId(1),
        TabletId(10),
        range_full,
        Epoch(3),
        TabletSeq(50),
        Some(TimeRange::inclusive(1_000, 3_000).expect("hist")),
        NodeId(3),
    )
    .expect("bf cov");
    backfilling_cov
        .record_committed_write(
            SeqRange::new(TabletSeq(51), TabletSeq(100)).expect("fg seq"),
            Some(TimeRange::inclusive(3_001, 5_000).expect("fg time")),
        )
        .expect("record fg");
    let mut primary_bf = primary_ok;
    primary_bf.coverage = backfilling_cov;
    let donor_node3 = ReplicaRouteState::healthy_secondary(
        NodeId(3),
        ScopeGroupId(1),
        TabletId(10),
        range_full,
        Epoch(2),
        TabletSeq(50),
    );
    let snap_donor = build_snap(TabletRouteEntry {
        scope_group: ScopeGroupId(1),
        tablet_id: TabletId(10),
        slot_range: range_full,
        epoch: Epoch(3),
        primary: primary_bf.clone(),
        secondary: None,
        retained_donors: vec![donor_node3],
    });
    let plan_with_donor = plan_query_fanout(&ctx, 1_500, 4_000, 0, None, &ast, 1024, &snap_donor)
        .expect("donor fallback");
    assert_eq!(
        plan_with_donor.tablet_reads[0]
            .historical_fallback
            .as_ref()
            .map(|f| f.donor_node),
        Some(NodeId(3))
    );

    // When donor Node 3 goes offline -> fails closed with 503 tenant-sanitized CoverageGap!
    let mut primary_offline_donor = primary_bf;
    primary_offline_donor.coverage.set_backfill_source_state(
        BackfillSourceState::PeerTemporarilyOffline {
            source_node: NodeId(3),
        },
    );
    let snap_gap = build_snap(TabletRouteEntry {
        scope_group: ScopeGroupId(1),
        tablet_id: TabletId(10),
        slot_range: range_full,
        epoch: Epoch(3),
        primary: primary_offline_donor,
        secondary: None,
        retained_donors: Vec::new(),
    });
    let gap_err = plan_query_fanout(&ctx, 1_500, 4_000, 0, None, &ast, 1024, &snap_gap)
        .expect_err("offline donor fails closed");
    assert_eq!(gap_err.http_status_code(), 503);
    match gap_err {
        RouterError::CoverageGap { gaps } => {
            assert_eq!(gaps.len(), 1);
            assert!(gaps[0].admin_diagnostics.is_none());
        }
        other => panic!("expected CoverageGap, got {other:?}"),
    }
}
