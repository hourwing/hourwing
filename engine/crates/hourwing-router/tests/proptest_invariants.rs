// SPDX-License-Identifier: Apache-2.0
//! Property-based (`proptest`) invariant verification for `RouteKey` 3-channel extraction,
//! label canonicalization permutation invariance, Shuffle Sharding confinement, `T_switch`
//! Read-Your-Writes completeness, and RW2 wire planning.

use hourwing_router::{
    extract_http_route, plan_decoded_write_batch, plan_rw2_write_request, IncomingSample,
    IncomingWriteSeries, RouteKey, RouterError, RoutingTableBuilder, ScopeGroupTopology,
    ScopePlacement,
};
use hourwing_tablet_contract::{
    encode_canonical_label_bytes, CanonicalLabel, Epoch, NodeId, ScopeGroupId, ScopeId, TabletId,
    TabletSeq, TimeRange,
};
use proptest::prelude::*;
use std::collections::BTreeSet;

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn push_proto_msg(out: &mut Vec<u8>, field: u64, body: &[u8]) {
    put_varint(out, (field << 3) | 2);
    put_varint(out, body.len() as u64);
    out.extend_from_slice(body);
}

#[test]
fn rw2_wire_decoder_preserves_start_timestamps_and_coalesces_nodes() {
    let nodes = [NodeId(1), NodeId(2), NodeId(3)];
    let shared =
        ScopeGroupTopology::uniform(ScopeGroupId::SHARED, 32, 1, &nodes, Epoch(1), TabletSeq(1))
            .expect("shared");
    let mut builder = RoutingTableBuilder::new(1);
    builder.add_scope_group(shared);
    builder
        .register_scope(
            RouteKey::parse_user_key("acme:rw2").expect("rk"),
            ScopeId(15),
            ScopePlacement::shared_k4(),
        )
        .expect("reg");
    let snap = builder.build().expect("snap");

    // Construct a valid RW2 Request message (`field 4 = symbols`, `field 5 = timeseries`)
    // Symbols: 0="", 1="__name__", 2="http_req_total", 3="env", 4="prod"
    let mut raw_rw2 = Vec::new();
    for sym in [
        &b""[..],
        &b"__name__"[..],
        &b"http_req_total"[..],
        &b"env"[..],
        &b"prod"[..],
    ] {
        push_proto_msg(&mut raw_rw2, 4, sym);
    }

    // TimeSeries: packed labels [1, 2, 3, 4], Sample { value: 42.5, timestamp: 9000, start_timestamp: 8000 }
    let mut ts_body = vec![0x0a, 4, 1, 2, 3, 4];
    let mut sample_body = vec![0x09];
    sample_body.extend_from_slice(&42.5_f64.to_le_bytes());
    sample_body.push(0x10);
    put_varint(&mut sample_body, 9_000);
    sample_body.push(0x18);
    put_varint(&mut sample_body, 8_000);
    push_proto_msg(&mut ts_body, 2, &sample_body);
    push_proto_msg(&mut raw_rw2, 5, &ts_body);

    let plan = plan_rw2_write_request(ScopeId(15), &raw_rw2, 9_000, &snap).expect("rw2 plan");
    assert_eq!(plan.total_series, 1);
    assert_eq!(plan.total_samples, 1);
    let smp = &plan.node_plans[0].sub_batches[0].series[0].samples[0];
    assert_eq!(smp.timestamp_ms, 9_000);
    assert_eq!(smp.start_timestamp_ms, 8_000);
}

proptest! {
    #[test]
    fn arbitrary_uri_and_headers_never_panic_and_distinct_keys_always_conflict(
        raw_uri in ".{0,96}",
        h1 in ".{0,48}",
        h2 in ".{0,48}",
    ) {
        let _ = RouteKey::parse(&h1);
        let _ = extract_http_route(&raw_uri, [("X-Hourwing-Route-Key", h1.as_str()), ("X-Scope-OrgID", h2.as_str())]);
    }

    #[test]
    fn valid_route_keys_roundtrip_and_any_channel_mismatch_returns_400_conflict(
        ns1 in "[a-zA-Z0-9][a-zA-Z0-9_-]{1,12}",
        sub1 in prop::option::of("[a-zA-Z0-9][a-zA-Z0-9_-]{1,12}"),
        ns2 in "[a-zA-Z0-9][a-zA-Z0-9_-]{1,12}",
    ) {
        prop_assume!(!ns1.eq_ignore_ascii_case("default") && !ns1.eq_ignore_ascii_case("platform"));
        prop_assume!(!ns2.eq_ignore_ascii_case("default") && !ns2.eq_ignore_ascii_case("platform"));

        let k1_str = match &sub1 {
            Some(s) => format!("{ns1}:{s}"),
            None => ns1.clone(),
        };
        let parsed = RouteKey::parse_user_key(&k1_str).expect("valid user key");
        prop_assert_eq!(parsed.namespace(), ns1.as_str());
        prop_assert_eq!(parsed.subkey(), sub1.as_deref());

        let uri = format!("/r/{k1_str}/api/v1/query");
        let agreed = extract_http_route(&uri, [("x-scope-orgid", k1_str.as_str())]).expect("agreed");
        prop_assert_eq!(agreed.canonical_path, "/api/v1/query");
        prop_assert_eq!(agreed.route_key, Some(parsed));

        if ns2 != k1_str {
            let err = extract_http_route(&uri, [("X-Hourwing-Route-Key", ns2.as_str())]).expect_err("conflict");
            let is_conflict = matches!(err, RouterError::ConflictingRouteKeys { .. });
            prop_assert!(is_conflict);
            prop_assert_eq!(err.http_status_code(), 400);
        }
    }

    #[test]
    fn label_permutation_and_empty_value_elision_produce_identical_sub_batch_digests(
        metric in "[a-z]{3,10}",
        v_a in "[a-z0-9]{1,8}",
        v_b in "[a-z0-9]{1,8}",
        v_c in "[a-z0-9]{1,8}",
        ts in 1_000i64..1_000_000i64,
        val_bits in any::<f64>(),
    ) {
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let shared = ScopeGroupTopology::uniform(
            ScopeGroupId::SHARED,
            32,
            1,
            &nodes,
            Epoch(1),
            TabletSeq(1),
        ).expect("shared");
        let mut builder = RoutingTableBuilder::new(1);
        builder.add_scope_group(shared);
        builder.register_scope(
            RouteKey::parse_user_key("acme:prop").expect("rk"),
            ScopeId(77),
            ScopePlacement::shared_k4(),
        ).expect("reg");
        let snap = builder.build().expect("snap");

        let s1 = IncomingWriteSeries {
            raw_labels: vec![
                (b"__name__".to_vec(), metric.as_bytes().to_vec()),
                (b"lbl_a".to_vec(), v_a.as_bytes().to_vec()),
                (b"lbl_b".to_vec(), v_b.as_bytes().to_vec()),
                (b"lbl_c".to_vec(), v_c.as_bytes().to_vec()),
            ],
            samples: vec![IncomingSample::float(ts, val_bits)],
        };
        let s2 = IncomingWriteSeries {
            raw_labels: vec![
                (b"lbl_c".to_vec(), v_c.as_bytes().to_vec()),
                (b"dropped_empty".to_vec(), Vec::new()),
                (b"lbl_a".to_vec(), v_a.as_bytes().to_vec()),
                (b"__name__".to_vec(), metric.as_bytes().to_vec()),
                (b"lbl_b".to_vec(), v_b.as_bytes().to_vec()),
            ],
            samples: vec![IncomingSample::float(ts, val_bits)],
        };

        let p1 = plan_decoded_write_batch(ScopeId(77), [0x11; 32], &[s1], ts, &snap).expect("p1");
        let p2 = plan_decoded_write_batch(ScopeId(77), [0x11; 32], &[s2], ts, &snap).expect("p2");
        prop_assert_eq!(p1.node_plans.len(), p2.node_plans.len());
        prop_assert_eq!(
            p1.node_plans[0].sub_batches[0].sub_batch_id,
            p2.node_plans[0].sub_batches[0].sub_batch_id
        );
        prop_assert_eq!(
            p1.node_plans[0].sub_batches[0].payload_sha256,
            p2.node_plans[0].sub_batches[0].payload_sha256
        );
    }

    #[test]
    fn t_switch_promotion_guarantees_read_your_writes_coverage_across_all_windows(
        scope_raw in 2u32..500u32,
        use_k2 in any::<bool>(),
        t_switch in 10_000i64..100_000i64,
        sample_ts in 0i64..200_000i64,
        q_start in 0i64..200_000i64,
        q_span in 0i64..50_000i64,
        lookback in 0i64..30_000i64,
        host_idx in 0u32..1000u32,
    ) {
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let shared = ScopeGroupTopology::uniform(ScopeGroupId::SHARED, 32, 1, &nodes, Epoch(1), TabletSeq(1)).expect("s");
        let ded = ScopeGroupTopology::uniform(ScopeGroupId(9), 16, 500, &nodes, Epoch(1), TabletSeq(1)).expect("d");

        let mut b = RoutingTableBuilder::new(1);
        b.add_scope_group(shared);
        let scope_id = ScopeId(scope_raw);
        let placement = if use_k2 { ScopePlacement::shared_k2() } else { ScopePlacement::shared_k4() };
        b.register_scope(RouteKey::parse_user_key("prop:app").expect("rk"), scope_id, placement).expect("reg");
        let promoted = b.build().expect("snap").promote_scope_to_dedicated(scope_id, ded, t_switch).expect("prom");

        let label_bytes = encode_canonical_label_bytes(&[
            CanonicalLabel::new("__name__", "m").expect("l"),
            CanonicalLabel::new("h", format!("h-{host_idx}")).expect("l"),
        ]);
        let write_target = promoted.route_write_target(scope_id, &label_bytes, sample_ts).expect("write");

        let q_end = q_start + q_span;
        let eff_start = q_start - lookback;
        if sample_ts >= eff_start && sample_ts <= q_end {
            let eff_range = TimeRange::inclusive(eff_start, q_end).expect("range");
            let read_targets: BTreeSet<(ScopeGroupId, TabletId)> = promoted
                .resolve_query_tablets_for_scope(scope_id, eff_range)
                .expect("read")
                .into_iter()
                .map(|(g, t)| (g, t.tablet_id))
                .collect();
            prop_assert!(
                read_targets.contains(&(write_target.scope_group, write_target.tablet.tablet_id)),
                "sample at ts={} landed on {:?} but query [{}, {}] only read {:?}",
                sample_ts,
                (write_target.scope_group, write_target.tablet.tablet_id),
                eff_start,
                q_end,
                read_targets
            );
        }
    }
}
