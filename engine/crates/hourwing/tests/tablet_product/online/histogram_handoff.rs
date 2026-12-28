// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 215): verify native histogram preservation, same-series
//! post-handoff continuation on the new primary, and same-disk restart across a real 3->4 RF=2
//! online storage expansion (`HOURWING-PLAN.md` §2.1 M1-G8).
//!
//! Scope & boundaries:
//! - Local single-host multi-process loopback functional regression only (3 founding storage
//!   voters + dynamically joined 4th storage learner). Does NOT substitute for formal six-host
//!   M1-G8 acceptance, cross-host fault tolerance, zero-refusal claims, or M4 native storage.
//! - Reuses `online::join`, `online::acknowledged_pairs`, existing cluster startup/status/same-disk
//!   restart helpers, and `crate::upgrade::native_histograms::{ConfirmedLedger, write_native_wave,
//!   verify_ledger_across_all_ingresses, remote_read_histograms, ensure_route,
//!   assert_rejected_rw1_custom, assert_rejected_rw2_invalid_counts}`.
//! - Deterministically pre-selects variable `phase` labels via real tenant `ScopeId`, canonical
//!   label encoding, shared-slot routing, and persisted Raft catalog slot ranges so every tablet
//!   receives both an RW1 exponential integer native histogram and an RW2 custom-bucket native
//!   histogram prior to expansion, then continues those exact series from node 4 after primary
//!   handoff with a strictly later distinct millisecond and distinct bucket counts/sum/count.

use super::*;
use crate::upgrade::native_histograms::{
    assert_rejected_rw1_custom, assert_rejected_rw2_invalid_counts, ensure_route,
    remote_read_histograms, verify_ledger_across_all_ingresses, write_native_wave, ConfirmedLedger,
    LabelSet, CUSTOM_RW2_METRIC, EXP_FLOAT_METRIC, EXP_INT_METRIC,
};
use hourwing_remote::histogram::{Histogram, HistogramCounts, CUSTOM_BUCKETS_SCHEMA};
use hourwing_tablet_contract::{DEFAULT_MACRO_SEGMENTS, SLOTS_PER_MACRO_SEGMENT};

const ROUTE_KEY: &str = "large";

#[derive(Clone, Debug)]
struct RoutedPhaseSeries {
    phase: String,
    exp_labels: LabelSet,
    custom_labels: LabelSet,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TabletPlacement {
    epoch: u64,
    primary: u64,
    secondary: u64,
}

fn phase_series_labels(metric: &str, stream: &str, phase: &str) -> LabelSet {
    BTreeMap::from([
        ("__name__".to_owned(), metric.to_owned()),
        ("kind".to_owned(), "phase_only".to_owned()),
        ("phase".to_owned(), phase.to_owned()),
        ("stream".to_owned(), stream.to_owned()),
    ])
}

fn scope_shared_subset(scope: ScopeId, state: &Value) -> Vec<u16> {
    let shared_k = u16::try_from(
        state["catalog"]["scope_placements"][scope.0.to_string()]["Shared"]["k"]
            .as_u64()
            .unwrap_or_else(|| {
                panic!(
                    "missing Shared placement width k for scope {}: {}",
                    scope.0, state["catalog"]["scope_placements"]
                )
            }),
    )
    .expect("shared_k fits u16");
    assert_eq!(
        shared_k, DEFAULT_MACRO_SEGMENTS,
        "expected full shared width {DEFAULT_MACRO_SEGMENTS} for {ROUTE_KEY:?}, got {shared_k}"
    );
    select_shared_macro_subset(scope, DEFAULT_MACRO_SEGMENTS, shared_k)
        .expect("select shared macro subset for registered tenant scope")
}

fn route_label_set_to_tablet(
    scope: ScopeId,
    subset: &[u16],
    tablets: &[Value],
    labels: &LabelSet,
) -> u64 {
    let canonical: Vec<CanonicalLabel> = labels
        .iter()
        .map(|(name, value)| CanonicalLabel::new(name, value).unwrap())
        .collect();
    let slot = route_shared_slot(
        scope,
        &encode_canonical_label_bytes(&canonical),
        subset,
        SLOTS_PER_MACRO_SEGMENT,
    )
    .expect("route canonical native histogram labels to shared slot")
    .0;
    tablets
        .iter()
        .find_map(|tablet| {
            let start = u16::try_from(tablet["slot_start"].as_u64()?).ok()?;
            let end = u16::try_from(tablet["slot_end_inclusive"].as_u64()?).ok()?;
            (start..=end)
                .contains(&slot)
                .then(|| tablet["tablet_id"].as_u64())
                .flatten()
        })
        .unwrap_or_else(|| panic!("no catalog tablet owns slot {slot}"))
}

/// Pre-selects one `phase` label value per tablet in `1..=TABLETS` where BOTH the RW1 exponential
/// integer `phase_only` series and the RW2 custom-bucket `phase_only` series written by
/// `write_native_wave` route to that exact tablet according to the persisted catalog.
fn select_phase_series_per_tablet(
    scope: ScopeId,
    state: &Value,
) -> BTreeMap<u64, RoutedPhaseSeries> {
    let subset = scope_shared_subset(scope, state);
    let tablets = state["catalog"]["tablets"].as_array().unwrap();
    assert_eq!(tablets.len(), usize::from(TABLETS));

    let mut by_tablet: BTreeMap<u64, RoutedPhaseSeries> = BTreeMap::new();
    for idx in 0..200_000usize {
        if by_tablet.len() == usize::from(TABLETS) {
            break;
        }
        let phase = format!("handoff_t{idx:05}");
        let exp_labels = phase_series_labels(EXP_INT_METRIC, "exp_int", &phase);
        let exp_tid = route_label_set_to_tablet(scope, &subset, tablets, &exp_labels);
        if by_tablet.contains_key(&exp_tid) {
            continue;
        }
        let custom_labels = phase_series_labels(CUSTOM_RW2_METRIC, "custom_rw2", &phase);
        let custom_tid = route_label_set_to_tablet(scope, &subset, tablets, &custom_labels);
        if custom_tid == exp_tid {
            by_tablet.insert(
                exp_tid,
                RoutedPhaseSeries {
                    phase,
                    exp_labels,
                    custom_labels,
                },
            );
        }
    }
    assert_eq!(
        by_tablet.len(),
        usize::from(TABLETS),
        "failed to pre-select matched RW1/RW2 phase series for every tablet in 1..={TABLETS}"
    );
    by_tablet
}

fn catalog_placements(state: &Value) -> BTreeMap<u64, TabletPlacement> {
    let tablets = state["catalog"]["tablets"].as_array().unwrap();
    assert_eq!(tablets.len(), usize::from(TABLETS));
    tablets
        .iter()
        .map(|tablet| {
            let tid = tablet["tablet_id"].as_u64().unwrap();
            let epoch = tablet["epoch"].as_u64().unwrap();
            let primary = tablet["primary"].as_u64().unwrap();
            let secondary = tablet["secondary"].as_u64().unwrap();
            assert_ne!(
                primary, secondary,
                "tablet {tid} primary and secondary collapsed onto node {primary}"
            );
            (
                tid,
                TabletPlacement {
                    epoch,
                    primary,
                    secondary,
                },
            )
        })
        .collect()
}

fn wait_for_catalog_synced(nodes: &[Node], min_version: u64, expected_storage_nodes: usize) {
    let label = format!(
        "all {expected_storage_nodes} storage nodes synced to catalog_version >= {min_version}"
    );
    eventually(&label, || {
        nodes
            .iter()
            .all(|node| {
                node.status().ok().is_some_and(|status| {
                    status["raft"]["catalog_version"]
                        .as_u64()
                        .is_some_and(|version| version >= min_version)
                        && status["raft"]["storage_nodes"]
                            .as_array()
                            .is_some_and(|members| members.len() == expected_storage_nodes)
                        && status["storage"]["poisoned"] == false
                })
            })
            .then_some(())
    });
}

/// Reuses `online::acknowledged_pairs` and additionally asserts that each target tablet's primary
/// and secondary replicas live on two distinct storage node IDs matching the persisted catalog
/// placement and epoch, with identical `committed == durable` watermarks.
fn verify_dual_replica_watermarks(
    nodes: &[Node],
    state: &Value,
    tablets: &BTreeSet<u64>,
) -> BTreeMap<u64, (u64, u64)> {
    let all_pairs = acknowledged_pairs(nodes);
    let mut replicas: BTreeMap<(u64, String), (u64, u64, u64, u64)> = BTreeMap::new();
    for node in nodes {
        let status = node.status().unwrap();
        assert_eq!(
            status["storage"]["poisoned"], false,
            "node {} storage poisoned",
            node.id
        );
        for tablet in status["storage"]["tablets"].as_array().unwrap() {
            let role = tablet["role"].as_str().unwrap().to_ascii_lowercase();
            if !matches!(role.as_str(), "primary" | "secondary") {
                continue;
            }
            let tid = tablet["tablet"].as_u64().unwrap();
            let epoch = tablet["epoch"].as_u64().unwrap();
            let committed = tablet["committed"].as_u64().unwrap();
            let durable = tablet["durable"].as_u64().unwrap();
            assert!(
                replicas
                    .insert((tid, role), (node.id, epoch, committed, durable))
                    .is_none(),
                "duplicate replica entry for tablet {tid} on node {}",
                node.id
            );
        }
    }
    for &tid in tablets {
        let cat = placement(state, tid);
        let cat_epoch = cat["epoch"].as_u64().unwrap();
        let cat_primary = cat["primary"].as_u64().unwrap();
        let cat_secondary = cat["secondary"].as_u64().unwrap();
        let &(p_node, p_epoch, p_committed, p_durable) = replicas
            .get(&(tid, "primary".to_owned()))
            .unwrap_or_else(|| panic!("missing primary replica for tablet {tid}"));
        let &(s_node, s_epoch, s_committed, s_durable) = replicas
            .get(&(tid, "secondary".to_owned()))
            .unwrap_or_else(|| panic!("missing secondary replica for tablet {tid}"));
        assert_ne!(
            p_node, s_node,
            "tablet {tid} primary and secondary collapsed onto node {p_node}"
        );
        assert_eq!((p_node, s_node), (cat_primary, cat_secondary));
        assert_eq!((p_epoch, s_epoch), (cat_epoch, cat_epoch));
        assert_eq!(p_durable, p_committed);
        assert_eq!(s_durable, s_committed);
        assert_eq!(p_committed, s_committed);
        assert_eq!(all_pairs[&tid], (cat_epoch, p_committed));
    }
    all_pairs
}

fn expected_series_count_on_tablets(
    scope: ScopeId,
    state: &Value,
    ledger: &ConfirmedLedger,
    target_tablets: &BTreeSet<u64>,
) -> u64 {
    let subset = scope_shared_subset(scope, state);
    let tablets = state["catalog"]["tablets"].as_array().unwrap();
    let mut count = 0u64;
    for metric in [EXP_INT_METRIC, EXP_FLOAT_METRIC, CUSTOM_RW2_METRIC] {
        for labels in ledger.metric_series(metric).keys() {
            let tid = route_label_set_to_tablet(scope, &subset, tablets, labels);
            if target_tablets.contains(&tid) {
                count += 1;
            }
        }
    }
    count
}

fn assert_phase_histogram_shape(metric: &str, hist: &Histogram, ctx: &str) {
    hist.validate()
        .unwrap_or_else(|e| panic!("{ctx}: invalid native histogram: {e}"));
    assert!(
        !hist.buckets().is_empty(),
        "{ctx}: native histogram has no buckets"
    );
    match metric {
        EXP_INT_METRIC => {
            assert_eq!(hist.schema, 0, "{ctx}: expected exponential schema 0");
            assert!(
                hist.zero_threshold > 0.0 && hist.zero_count() > 0.0,
                "{ctx}: missing exponential zero bucket"
            );
            assert!(
                hist.positive_spans.len() >= 2,
                "{ctx}: lost sparse multi-span positive buckets"
            );
            assert!(
                matches!(hist.counts, HistogramCounts::Integer { .. }),
                "{ctx}: expected integer histogram counts"
            );
        }
        CUSTOM_RW2_METRIC => {
            assert_eq!(
                hist.schema, CUSTOM_BUCKETS_SCHEMA,
                "{ctx}: expected custom bucket schema ({CUSTOM_BUCKETS_SCHEMA})"
            );
            assert!(
                !hist.custom_values.is_empty(),
                "{ctx}: missing custom bucket boundaries"
            );
            assert!(
                hist.positive_spans.len() >= 2,
                "{ctx}: lost sparse multi-span custom buckets"
            );
            assert!(
                matches!(hist.counts, HistogramCounts::Integer { .. }),
                "{ctx}: expected integer custom bucket counts"
            );
        }
        other => panic!("{ctx}: unexpected handed-off phase metric {other}"),
    }
}

/// Directly corroborates raw Remote Read (`POST /api/v1/read`) on every ingress for each handed-off
/// tablet's RW1 exponential and RW2 custom-bucket series, checking exact labels, millisecond
/// timestamps, buckets, count, sum, and distinct pre/post-handoff continuation points.
fn verify_handed_off_series_remote_read(
    nodes: &[Node],
    selected: &BTreeMap<u64, RoutedPhaseSeries>,
    handed_off_tablets: &BTreeSet<u64>,
    ledger: &ConfirmedLedger,
    expected_points: usize,
    stage: &str,
) {
    let start_ms = ledger.min_timestamp_ms() - 1_000;
    let end_ms = ledger.max_timestamp_ms() + 1_000;
    for node in nodes {
        for metric in [EXP_INT_METRIC, CUSTOM_RW2_METRIC] {
            let label = format!("{stage} node={} raw-remote-read({metric})", node.id);
            let got = remote_read_histograms(node, ROUTE, metric, start_ms, end_ms, &label);
            let expected_map = ledger.metric_series(metric);
            for &tid in handed_off_tablets {
                let routed = &selected[&tid];
                let series_labels = if metric == EXP_INT_METRIC {
                    &routed.exp_labels
                } else {
                    &routed.custom_labels
                };
                let expected_series = expected_map.get(series_labels).unwrap_or_else(|| {
                    panic!(
                        "{label}: handed-off tablet {tid} series missing from confirmed ledger: {series_labels:?}"
                    )
                });
                assert_eq!(
                    expected_series.len(),
                    expected_points,
                    "{label}: unexpected ledger point count for handed-off tablet {tid}"
                );
                let got_series = got.get(series_labels).unwrap_or_else(|| {
                    panic!(
                        "{label}: handed-off tablet {tid} series absent from raw Remote Read: {series_labels:?}"
                    )
                });
                assert_eq!(
                    got_series, expected_series,
                    "{label}: handed-off tablet {tid} raw Remote Read diverged for {series_labels:?}"
                );
                for (idx, (_, hist)) in got_series.iter().enumerate() {
                    assert_phase_histogram_shape(
                        metric,
                        hist,
                        &format!("{label} tablet={tid} point[{idx}]"),
                    );
                }
                if expected_points >= 2 {
                    let &(pre_ts, ref pre_hist) = &got_series[0];
                    let &(post_ts, ref post_hist) = &got_series[1];
                    assert!(
                        post_ts > pre_ts,
                        "{label}: tablet {tid} continuation timestamp did not advance ({pre_ts} -> {post_ts})"
                    );
                    assert_ne!(
                        post_ts % 1000,
                        pre_ts % 1000,
                        "{label}: tablet {tid} pre/post continuation must carry distinct millisecond offsets ({pre_ts} vs {post_ts})"
                    );
                    assert_ne!(
                        pre_hist, post_hist,
                        "{label}: tablet {tid} continuation histogram did not change"
                    );
                    assert_ne!(
                        pre_hist.buckets(),
                        post_hist.buckets(),
                        "{label}: tablet {tid} continuation buckets must differ from pre-handoff buckets"
                    );
                    assert_ne!(
                        pre_hist.count().to_bits(),
                        post_hist.count().to_bits(),
                        "{label}: tablet {tid} continuation total count must differ"
                    );
                    assert_ne!(
                        pre_hist.sum.to_bits(),
                        post_hist.sum.to_bits(),
                        "{label}: tablet {tid} continuation sum must differ"
                    );
                }
            }
        }
    }
}

#[test]
fn online_expansion_3_to_4_preserves_and_appends_native_histograms_across_handoff_and_restart() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, tls, config) = start_storage_cluster(
        root.path(),
        json!({
            "cluster": "online-histogram-handoff",
            "route_key_shared_k": {(ROUTE_KEY): DEFAULT_MACRO_SEGMENTS}
        }),
        3,
        TABLETS,
    );
    wait_for_ready_ingresses(&nodes);
    wait_for_dual_coverage(&nodes[0], "initial 3-node RF=2 coverage");
    ensure_route(&nodes[0], ROUTE);

    let (scope, initial_raft) = eventually("scope allocation and sync for /r/large", || {
        let state = raft_disk_state(&nodes[0]);
        let sid = state["catalog"]["route_key_to_scope"][ROUTE_KEY].as_u64()?;
        let version = state["catalog"]["catalog_version"].as_u64()?;
        let synced = nodes.iter().all(|node| {
            node.status()
                .ok()
                .and_then(|status| status["raft"]["catalog_version"].as_u64())
                .is_some_and(|v| v >= version)
        });
        synced.then_some((ScopeId(u32::try_from(sid).unwrap()), state))
    });

    let selected = select_phase_series_per_tablet(scope, &initial_raft);
    let pre_placements = catalog_placements(&initial_raft);
    assert!(
        pre_placements
            .values()
            .all(|p| (1..=3).contains(&p.primary) && (1..=3).contains(&p.secondary)),
        "expected initial 3-node placements on nodes 1..=3: {pre_placements:?}"
    );

    let base_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 600;
    let base_ms = base_secs * 1000;
    let mut ledger = ConfirmedLedger::default();

    // Stage 1 (pre-handoff): seed every tablet 1..=16 with confirmed RW1 exponential (int + float)
    // and RW2 custom-bucket native histograms via founding ingresses, using exact binary-fraction
    // `.250` milliseconds.
    for (ord, routed) in selected.values().enumerate() {
        let ts_ms = base_ms + (ord as i64) * 1_000 + 250;
        let rw1_ingress = &nodes[ord % 3];
        let rw2_ingress = &nodes[(ord + 1) % 3];
        write_native_wave(
            rw1_ingress,
            rw2_ingress,
            ROUTE,
            ord as u64,
            &routed.phase,
            ts_ms,
            &mut ledger,
        );
    }
    assert_rejected_rw1_custom(
        &nodes[0],
        ROUTE,
        base_ms + i64::from(TABLETS) * 1_000 + 500,
        "pre-handoff rejected RW1 custom-bucket write",
    );
    assert_rejected_rw2_invalid_counts(
        &nodes[1],
        ROUTE,
        base_ms + i64::from(TABLETS) * 1_000 + 750,
        "pre-handoff rejected RW2 invalid-count write",
    );

    let all_tablets: BTreeSet<u64> = (1..=u64::from(TABLETS)).collect();
    let pre_pairs = verify_dual_replica_watermarks(&nodes, &initial_raft, &all_tablets);
    for &tid in &all_tablets {
        assert!(
            pre_pairs[&tid].1 >= 1,
            "tablet {tid} committed/durable watermark did not advance on pre-handoff writes"
        );
    }
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage1-pre-handoff");

    // Stage 2 (3->4 online expansion): join storage node 4 without restarting founding nodes 1..=3.
    let original_pids: Vec<u32> = nodes
        .iter()
        .map(|node| node.child.as_ref().unwrap().id())
        .collect();
    nodes.push(join(root.path(), &tls, &config, 4));
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let state = raft_disk_state(&nodes[0]);
        let catalog = &state["catalog"];
        let ready_nodes = catalog["storage_nodes"]
            .as_object()
            .is_some_and(|members| members.len() == 4);
        let finished = catalog["expansion"].is_null();
        let took_primary = catalog["tablets"]
            .as_array()
            .is_some_and(|tablets| tablets.iter().any(|tablet| tablet["primary"] == 4));
        if ready_nodes && finished && took_primary {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "3->4 expansion stalled: {}",
            catalog["expansion"]
        );
        thread::sleep(Duration::from_millis(100));
    }
    wait_for_ready_ingresses(&nodes);
    let settled = wait_for_dual_coverage(&nodes[0], "RF=2 dual coverage after 3->4 expansion");
    let settled_version = settled["catalog"]["catalog_version"].as_u64().unwrap();
    wait_for_catalog_synced(&nodes, settled_version, 4);
    assert_eq!(
        original_pids,
        nodes[..3]
            .iter()
            .map(|node| node.child.as_ref().unwrap().id())
            .collect::<Vec<_>>(),
        "founding storage nodes must not restart during online 3->4 expansion"
    );
    for node in &nodes {
        let status = node.status().unwrap();
        assert_eq!(
            status["raft"]["members"],
            json!([1, 2, 3]),
            "node {}",
            node.id
        );
        assert_eq!(status["raft"]["learners"], json!([4]), "node {}", node.id);
    }

    // Prove real primary handoff onto node 4 with strictly advanced epoch and distinct secondary.
    let post_placements = catalog_placements(&settled);
    let handed_off_tablets: BTreeSet<u64> = all_tablets
        .iter()
        .copied()
        .filter(|&tid| pre_placements[&tid].primary != 4 && post_placements[&tid].primary == 4)
        .collect();
    assert!(
        !handed_off_tablets.is_empty(),
        "no tablet primary handed off to node 4: {post_placements:?}"
    );
    for &tid in &handed_off_tablets {
        assert!(
            (1..=3).contains(&pre_placements[&tid].primary),
            "handed-off tablet {tid} did not originate on a founding node: {:?}",
            pre_placements[&tid]
        );
        assert!(
            post_placements[&tid].epoch > pre_placements[&tid].epoch,
            "handed-off tablet {tid} did not advance epoch: before={:?}, after={:?}",
            pre_placements[&tid],
            post_placements[&tid]
        );
        assert!(
            post_placements[&tid].secondary != 4
                && (1..=3).contains(&post_placements[&tid].secondary),
            "handed-off tablet {tid} secondary must be a distinct founding node: {:?}",
            post_placements[&tid]
        );
    }

    let post_handoff_pairs = verify_dual_replica_watermarks(&nodes, &settled, &all_tablets);
    for &tid in &handed_off_tablets {
        assert!(
            post_handoff_pairs[&tid].0 > pre_pairs[&tid].0
                && post_handoff_pairs[&tid].1 >= pre_pairs[&tid].1,
            "handed-off tablet {tid} watermark regressed: before={:?}, after={:?}",
            pre_pairs[&tid],
            post_handoff_pairs[&tid]
        );
    }
    let expected_node4_active =
        expected_series_count_on_tablets(scope, &settled, &ledger, &handed_off_tablets);
    let node4_active = nodes[3].status().unwrap()["storage"]["active_series"]
        .as_u64()
        .unwrap();
    assert_eq!(
        node4_active, expected_node4_active,
        "node 4 active_series={node4_active} did not match routed migrated series count {expected_node4_active}"
    );

    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage2-post-handoff-pre-append");
    verify_handed_off_series_remote_read(
        &nodes,
        &selected,
        &handed_off_tablets,
        &ledger,
        1,
        "stage2-post-handoff-pre-append",
    );

    // Stage 3 (same-series continuation from node 4): append to the exact pre-selected `phase`
    // series on every handed-off tablet from the new storage node 4 with a strictly later `.750`
    // millisecond timestamp and higher wave index (producing distinct buckets, count, and sum).
    let mut last_post_ts_ms = None;
    for (idx, &tid) in handed_off_tablets.iter().enumerate() {
        let routed = &selected[&tid];
        let wave = u64::from(TABLETS) + idx as u64;
        let ts_ms = base_ms + 20_000 + (idx as i64) * 1_000 + 750;
        write_native_wave(
            &nodes[3],
            &nodes[3],
            ROUTE,
            wave,
            &routed.phase,
            ts_ms,
            &mut ledger,
        );
        last_post_ts_ms = Some(ts_ms);
    }
    let last_post_ts_ms = last_post_ts_ms.expect("at least one handed-off tablet continued");
    assert_rejected_rw1_custom(
        &nodes[3],
        ROUTE,
        last_post_ts_ms + 500,
        "post-handoff rejected RW1 custom-bucket write via node 4",
    );
    assert_rejected_rw2_invalid_counts(
        &nodes[3],
        ROUTE,
        last_post_ts_ms + 750,
        "post-handoff rejected RW2 invalid-count write via node 4",
    );

    let post_append_raft = raft_disk_state(&nodes[0]);
    let post_append_pairs = verify_dual_replica_watermarks(&nodes, &post_append_raft, &all_tablets);
    for &tid in &handed_off_tablets {
        assert!(
            post_append_pairs[&tid].0 >= post_handoff_pairs[&tid].0
                && post_append_pairs[&tid].1 > post_handoff_pairs[&tid].1,
            "handed-off tablet {tid} dual-replica watermark did not advance on post-handoff continuation: before={:?}, after={:?}",
            post_handoff_pairs[&tid],
            post_append_pairs[&tid]
        );
    }

    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage3-post-handoff-post-append");
    verify_handed_off_series_remote_read(
        &nodes,
        &selected,
        &handed_off_tablets,
        &ledger,
        2,
        "stage3-post-handoff-post-append",
    );

    // Stage 4 (same-disk restart of node 4): verify node 4 reopens its disk as a fresh process,
    // preserves dual-replica watermarks, and serves exact pre- and post-handoff native histograms
    // across all old and new ingresses with zero warnings or dropped points.
    let node4_pid_before_restart = nodes[3].child.as_ref().unwrap().id();
    nodes[3].kill();
    nodes[3].start(&config, false);

    wait_for_ready_ingresses(&nodes);
    let after_restart_raft = wait_for_dual_coverage(
        &nodes[0],
        "RF=2 dual coverage after node 4 same-disk restart",
    );
    let after_restart_version = after_restart_raft["catalog"]["catalog_version"]
        .as_u64()
        .unwrap();
    wait_for_catalog_synced(&nodes, after_restart_version, 4);

    let node4_pid_after_restart = nodes[3].child.as_ref().unwrap().id();
    assert_ne!(
        node4_pid_after_restart, node4_pid_before_restart,
        "node 4 must run as a fresh OS process after same-disk restart"
    );
    assert_eq!(
        original_pids,
        nodes[..3]
            .iter()
            .map(|node| node.child.as_ref().unwrap().id())
            .collect::<Vec<_>>(),
        "founding storage nodes must remain running across node 4 same-disk restart"
    );

    let after_restart_pairs =
        verify_dual_replica_watermarks(&nodes, &after_restart_raft, &all_tablets);
    for &tid in &all_tablets {
        assert!(
            after_restart_pairs[&tid].0 >= post_append_pairs[&tid].0
                && after_restart_pairs[&tid].1 >= post_append_pairs[&tid].1,
            "tablet {tid} watermark regressed across node 4 restart: before={:?}, after={:?}",
            post_append_pairs[&tid],
            after_restart_pairs[&tid]
        );
    }
    let after_restart_placements = catalog_placements(&after_restart_raft);
    let node4_status = nodes[3].status().unwrap();
    let node4_tablets = node4_status["storage"]["tablets"].as_array().unwrap();
    for &tid in &handed_off_tablets {
        let p = after_restart_placements[&tid];
        assert!(
            p.primary == 4 || p.secondary == 4,
            "restarted node 4 no longer holds handed-off tablet {tid}: {p:?}"
        );
        let replica = node4_tablets
            .iter()
            .find(|entry| entry["tablet"].as_u64() == Some(tid))
            .unwrap_or_else(|| {
                panic!(
                    "restarted node 4 storage missing handed-off tablet {tid}: {node4_tablets:?}"
                )
            });
        let epoch = replica["epoch"].as_u64().unwrap();
        let committed = replica["committed"].as_u64().unwrap();
        let durable = replica["durable"].as_u64().unwrap();
        assert_eq!(
            durable, committed,
            "node 4 reopened tablet {tid}: {replica}"
        );
        assert!(
            epoch >= post_append_pairs[&tid].0 && committed >= post_append_pairs[&tid].1,
            "node 4 reopened tablet {tid} watermark regressed: before={:?}, reopened={replica}",
            post_append_pairs[&tid]
        );
    }

    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage4-post-node4-restart");
    verify_handed_off_series_remote_read(
        &nodes,
        &selected,
        &handed_off_tablets,
        &ledger,
        2,
        "stage4-post-node4-restart",
    );
}
