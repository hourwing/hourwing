// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 198): verify online consistent backup V2 cut boundaries and
//! fresh-CA isolated restore for native histograms (`HOURWING-PLAN.md` §2.1,
//! `docs/online-backup.md`).
//!
//! Coverage & scope boundaries:
//! - Reuses item 190's confirmed native-histogram ledger, RW1/RW2 wave writers, and PromQL/Remote
//!   Read verifiers alongside `backup.rs`'s `ExportedCut`, `issue_fresh_ca`, `stop_source`,
//!   `start_restored`, and `assert_isolated_tls`.
//! - Drives one real three-process RF=2 cluster on local loopback sockets and appends to the same
//!   continuous series on both sides of a single V2 cut—including a pre-cut write and a post-cut
//!   write inside the exact same integer second at distinct sub-second milliseconds (`.250` vs
//!   `.750`)—covering RW1 exponential integer/float histograms (negative, zero, and sparse
//!   multi-span positive buckets) and RW2 custom-bucket histograms (`schema = -53`).
//! - Item 257 pairs RW2 histograms with and without a counter start on this same cut. Remote Read
//!   checks the raw buckets and observation times. PromQL checks both timestamps at shifted steps.
//! - Independent Remote Read queries on the restored fresh-CA cluster explicitly span beyond every
//!   post-cut timestamp so any missing pre-cut point/bucket, bucket discrepancy, or leaked post-cut
//!   sample/series fails closed rather than passing through a pre-cut-only query window.
//! - Local single-build loopback functional verification only; does NOT substitute for multi-host
//!   or independent release verification.

use super::*;
use crate::upgrade::native_histograms::{
    assert_rejected_rw1_custom, assert_rejected_rw2_invalid_counts, ensure_route,
    remote_read_histograms, verify_ledger_across_all_ingresses, write_native_wave, ConfirmedLedger,
    LabelSet, CUSTOM_RW2_METRIC, EXP_FLOAT_METRIC, EXP_INT_METRIC, REJECTED_RW1_CUSTOM_METRIC,
    REJECTED_RW2_INVALID_METRIC,
};
use hourwing_remote::histogram::{Histogram, HistogramCounts, CUSTOM_BUCKETS_SCHEMA};

#[path = "histogram_restore/starts.rs"]
mod starts;

const TABLETS: u16 = 8;
const ROUTE_NAME: &str = "bak:hist";
const ROUTE: &str = "/r/bak:hist";
const CUT_ID: &str = "v2-native-hist-cut-1";

// `PRE_CUT_2_TS_MS` (.250) and `POST_CUT_1_TS_MS` (.750) deliberately share integer second
// `TIME_MS / 1000 + 2` on the exact same continuous series across the V2 cut boundary.
// All timestamps use exact binary fractions (.25/.5/.75) to match item 190's bit-exact JSON
// timestamp assertions, and `POST_CUT_2_TS_MS` stays below `(PRE_CUT_2_TS_MS / 1000 + 4) * 1000`
// so PromQL instant-vector and raw-matrix evaluation windows also span both post-cut waves.
const PRE_CUT_1_TS_MS: i64 = TIME_MS + 1_250;
const PRE_CUT_2_TS_MS: i64 = TIME_MS + 2_250;
const POST_CUT_1_TS_MS: i64 = TIME_MS + 2_750;
const POST_CUT_2_TS_MS: i64 = TIME_MS + 5_500;
const POST_RESTORE_TS_MS: i64 = TIME_MS + 12_250;

const _: () = assert!(
    PRE_CUT_1_TS_MS < PRE_CUT_2_TS_MS
        && PRE_CUT_2_TS_MS < POST_CUT_1_TS_MS
        && POST_CUT_1_TS_MS < POST_CUT_2_TS_MS
        && POST_CUT_2_TS_MS < POST_RESTORE_TS_MS
);
const _: () = assert!(
    POST_CUT_2_TS_MS < (PRE_CUT_2_TS_MS / 1000 + 4) * 1000,
    "PromQL instant-vector and matrix windows must cover both post-cut waves"
);

const REJECTED_PRE_RW1_TS_MS: i64 = TIME_MS + 1_750;
const REJECTED_PRE_RW2_TS_MS: i64 = TIME_MS + 2_000;
const REJECTED_POST_RW1_TS_MS: i64 = TIME_MS + 3_250;
const REJECTED_POST_RW2_TS_MS: i64 = TIME_MS + 4_250;

const TRACKED_METRICS: [&str; 3] = [EXP_INT_METRIC, EXP_FLOAT_METRIC, CUSTOM_RW2_METRIC];
const REJECTED_METRICS: [&str; 2] = [REJECTED_RW1_CUSTOM_METRIC, REJECTED_RW2_INVALID_METRIC];

/// Waits via live peer `STATUS` RPC (compatible with both source and restored directory layouts)
/// until all three voters agree on leader, term, catalog version, membership, and applied state.
fn wait_for_converged_voters(nodes: &[Node], label: &str) -> u64 {
    assert_eq!(nodes.len(), 3);
    eventually(label, || {
        let statuses: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = statuses[0]["raft"]["leader"].as_u64()?;
        if !(1..=3).contains(&leader) {
            return None;
        }
        let term = statuses[0]["raft"]["term"].as_u64()?;
        let catalog_version = statuses[0]["raft"]["catalog_version"].as_u64()?;
        if catalog_version < 2 {
            return None;
        }
        let agreed = statuses.iter().all(|s| {
            s["raft"]["leader"] == leader
                && s["raft"]["term"] == term
                && s["raft"]["catalog_version"] == catalog_version
                && s["raft"]["members"] == json!([1, 2, 3])
                && s["raft"]["storage_nodes"] == json!([1, 2, 3])
                && s["raft"]["removed_nodes"] == json!([])
                && s["raft"]["draining_nodes"] == json!([])
                && s["raft"]["expansion"].is_null()
                && !s["raft"]["applied"].is_null()
                && s["raft"]["applied"] == s["raft"]["committed"]
                && s["storage"]["poisoned"] == false
        });
        agreed.then_some(leader)
    })
}

fn expected_series_at_timestamp(
    series: &BTreeMap<LabelSet, Vec<(i64, Histogram)>>,
    target_ts_ms: i64,
) -> BTreeMap<LabelSet, Vec<(i64, Histogram)>> {
    series
        .iter()
        .filter_map(|(labels, points)| {
            let matching: Vec<(i64, Histogram)> = points
                .iter()
                .filter(|&&(ts, _)| ts == target_ts_ms)
                .cloned()
                .collect();
            (!matching.is_empty()).then(|| (labels.clone(), matching))
        })
        .collect()
}

fn assert_native_histogram_payload_shape(
    metric: &str,
    series: &BTreeMap<LabelSet, Vec<(i64, Histogram)>>,
    expected_continuous_timestamps: &[i64],
    ctx: &str,
) {
    let continuous = series
        .iter()
        .find(|(labels, _)| labels.get("kind").map(String::as_str) == Some("continuous"))
        .unwrap_or_else(|| panic!("{ctx}: missing continuous series for {metric}"))
        .1;
    let got_timestamps: Vec<i64> = continuous.iter().map(|&(ts, _)| ts).collect();
    assert_eq!(
        got_timestamps, expected_continuous_timestamps,
        "{ctx}: continuous series millisecond timestamps mismatch for {metric}"
    );
    for (idx, (_, hist)) in continuous.iter().enumerate() {
        hist.validate()
            .unwrap_or_else(|e| panic!("{ctx}: {metric}[{idx}] failed validation: {e}"));
        assert!(
            !hist.buckets().is_empty(),
            "{ctx}: {metric}[{idx}] returned empty native buckets"
        );
        match metric {
            EXP_INT_METRIC => {
                assert_eq!(hist.schema, 0, "{ctx}: {metric}[{idx}] schema mismatch");
                assert!(
                    !hist.negative_spans.is_empty(),
                    "{ctx}: {metric}[{idx}] lost negative buckets"
                );
                assert!(
                    hist.zero_threshold > 0.0 && hist.zero_count() > 0.0,
                    "{ctx}: {metric}[{idx}] lost zero bucket"
                );
                assert!(
                    hist.positive_spans.len() >= 2,
                    "{ctx}: {metric}[{idx}] lost sparse multi-span positive buckets"
                );
                assert!(
                    matches!(hist.counts, HistogramCounts::Integer { .. }),
                    "{ctx}: {metric}[{idx}] lost integer bucket counts"
                );
            }
            EXP_FLOAT_METRIC => {
                assert_eq!(hist.schema, 0, "{ctx}: {metric}[{idx}] schema mismatch");
                assert!(
                    !hist.negative_spans.is_empty(),
                    "{ctx}: {metric}[{idx}] lost negative buckets"
                );
                assert!(
                    hist.zero_threshold > 0.0 && hist.zero_count() > 0.0,
                    "{ctx}: {metric}[{idx}] lost zero bucket"
                );
                assert!(
                    hist.positive_spans.len() >= 2,
                    "{ctx}: {metric}[{idx}] lost sparse multi-span positive buckets"
                );
                assert!(
                    matches!(hist.counts, HistogramCounts::Float { .. }),
                    "{ctx}: {metric}[{idx}] lost float bucket counts"
                );
            }
            CUSTOM_RW2_METRIC => {
                assert_eq!(
                    hist.schema, CUSTOM_BUCKETS_SCHEMA,
                    "{ctx}: {metric}[{idx}] lost custom-bucket schema (-53)"
                );
                assert!(
                    !hist.custom_values.is_empty(),
                    "{ctx}: {metric}[{idx}] lost custom bucket boundaries"
                );
                assert!(
                    hist.positive_spans.len() >= 2,
                    "{ctx}: {metric}[{idx}] lost sparse custom bucket spans"
                );
                assert!(
                    matches!(hist.counts, HistogramCounts::Integer { .. }),
                    "{ctx}: {metric}[{idx}] lost integer custom bucket counts"
                );
            }
            other => panic!("{ctx}: unexpected metric {other}"),
        }
    }
}

#[test]
fn v2_backup_native_histogram_cut_and_fresh_ca_restore() {
    assert_eq!(
        PRE_CUT_2_TS_MS / 1000,
        POST_CUT_1_TS_MS / 1000,
        "pre-cut and post-cut boundary writes must share one integer second"
    );

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, source_tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-native-hist-restore",
            "route_key_shared_k": {(ROUTE_NAME): TABLETS}
        }),
        3,
        TABLETS,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);
    let source_leader = wait_for_converged_voters(&nodes, "initial 3-node source convergence");
    let source_leader_idx = (source_leader - 1) as usize;

    ensure_route(&nodes[source_leader_idx], ROUTE);
    wait_for_dual_coverage(
        &nodes[source_leader_idx],
        "initial RF=2 dual coverage before pre-cut native histogram writes",
    );
    let source_route_scope =
        nodes[source_leader_idx].status().unwrap()["raft"]["routes"][ROUTE_NAME].clone();
    assert!(
        source_route_scope.as_u64().is_some(),
        "registered route key {ROUTE_NAME:?} missing from source Raft routes"
    );

    // 1. Pre-cut confirmed writes (RW1 exponential int/float + RW2 custom buckets) and rejected
    //    write guards, retaining an independent pre-cut confirmed ledger before taking the cut.
    let mut source_ledger = ConfirmedLedger::default();
    write_native_wave(
        &nodes[0],
        &nodes[1],
        ROUTE,
        0,
        "pre_cut_1",
        PRE_CUT_1_TS_MS,
        &mut source_ledger,
    );
    assert_rejected_rw1_custom(
        &nodes[0],
        ROUTE,
        REJECTED_PRE_RW1_TS_MS,
        "pre-cut rejected RW1 custom-bucket write via node 1",
    );
    assert_rejected_rw2_invalid_counts(
        &nodes[1],
        ROUTE,
        REJECTED_PRE_RW2_TS_MS,
        "pre-cut rejected RW2 invalid-count write via node 2",
    );
    write_native_wave(
        &nodes[1],
        &nodes[2],
        ROUTE,
        1,
        "pre_cut_2",
        PRE_CUT_2_TS_MS,
        &mut source_ledger,
    );

    let pre_cut_ledger = source_ledger.clone();
    let pre = starts::write(&nodes[2], &pre_cut_ledger, PRE_CUT_2_TS_MS, TIME_MS + 2_125);
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &pre_cut_ledger, "source-pre-cut");
    starts::verify(&nodes, &[&pre], "source-pre-cut");
    wait_for_dual_coverage(
        &nodes[source_leader_idx],
        "RF=2 dual coverage before unique V2 cut",
    );

    // 2. Single V2 online backup cut, export, assemble, independent verification (`online.py
    //    verify` + `hourwing backup-inspect` on all 3 nodes), and temporary snapshot cleanup.
    let cut_dir = root.join("v2-cut");
    fs::create_dir(&cut_dir).unwrap();
    let cut = ExportedCut::take(&cut_dir, &nodes, CUT_ID);
    let receipt: Value = serde_json::from_slice(&fs::read(&cut.receipt).unwrap()).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["cut_id"], CUT_ID);
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["check_passed"], true);
    assert_eq!(receipt["cut_point"]["active_node_ids"], json!([1, 2, 3]));
    let receipt_nodes = receipt["nodes"].as_array().expect("receipt nodes");
    assert_eq!(
        receipt_nodes.len(),
        3,
        "expected 3 nodes in V2 receipt: {receipt}"
    );
    let receipt_node_ids: BTreeSet<u64> = receipt_nodes
        .iter()
        .map(|entry| {
            assert_eq!(
                entry["cut_point_sha256"], receipt["cut_point_sha256"],
                "node cut_point_sha256 mismatch: {entry}"
            );
            assert_eq!(
                entry["complete_sha256"].as_str().map(str::len),
                Some(64),
                "invalid complete_sha256: {entry}"
            );
            assert!(entry["files"].as_u64().unwrap_or(0) > 0, "{entry}");
            assert!(entry["bytes"].as_u64().unwrap_or(0) > 0, "{entry}");
            entry["node_id"].as_u64().expect("receipt node_id")
        })
        .collect();
    assert_eq!(receipt_node_ids, BTreeSet::from([1u64, 2, 3]));

    let bin = config.with_file_name("hourwing-test-server");
    let bundle = cut_dir.join("bundle");
    let bundle_sha256 = backup_digest(&mut cut.assemble(&config, &bin, &bundle), "sha256=");
    assert!(
        !bundle.join("data/tls").exists(),
        "V2 backup bundle must never carry source TLS private keys"
    );

    let verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(verified_sha256, bundle_sha256);

    for node in &nodes {
        let mut inspect = Command::new(&bin);
        inspect
            .args(["backup-inspect", "--node-dir"])
            .arg(bundle.join(format!("data/node-{}", node.id)));
        let report: Value = serde_json::from_str(&checked_output(&mut inspect)).unwrap();
        assert_eq!(report["format"], "hourwing-backup-inspect-v2");
        assert_eq!(report["node_id"], node.id);
        assert_eq!(report["cut_point"], receipt["cut_point"]);
        assert_eq!(report["cut_point_sha256"], receipt["cut_point_sha256"]);
    }

    checked_output(&mut cut.cleanup(&bin, &bundle, &bundle_sha256));
    for node in &nodes {
        let snap_dir = node.dir.join("disk/backups-v2").join(CUT_ID);
        assert!(
            !snap_dir.exists(),
            "temporary V2 snapshot {} must be cleaned up on node {}",
            snap_dir.display(),
            node.id
        );
    }

    // 3. Post-cut writes on the exact same continuous series (starting in the same integer second
    //    as `PRE_CUT_2_TS_MS`), followed by full source verification across all 3 ingresses.
    write_native_wave(
        &nodes[2],
        &nodes[0],
        ROUTE,
        2,
        "post_cut_1",
        POST_CUT_1_TS_MS,
        &mut source_ledger,
    );
    let post = starts::write(&nodes[0], &source_ledger, POST_CUT_1_TS_MS, TIME_MS + 2_500);
    assert_rejected_rw1_custom(
        &nodes[2],
        ROUTE,
        REJECTED_POST_RW1_TS_MS,
        "post-cut rejected RW1 custom-bucket write via node 3",
    );
    assert_rejected_rw2_invalid_counts(
        &nodes[0],
        ROUTE,
        REJECTED_POST_RW2_TS_MS,
        "post-cut rejected RW2 invalid-count write via node 1",
    );
    write_native_wave(
        &nodes[0],
        &nodes[2],
        ROUTE,
        3,
        "post_cut_2",
        POST_CUT_2_TS_MS,
        &mut source_ledger,
    );

    verify_ledger_across_all_ingresses(&nodes, ROUTE, &source_ledger, "source-post-cut");
    starts::verify(&nodes, &[&pre, &post], "source-post-cut");
    for metric in TRACKED_METRICS {
        assert_native_histogram_payload_shape(
            metric,
            source_ledger.metric_series(metric),
            &[
                PRE_CUT_1_TS_MS,
                PRE_CUT_2_TS_MS,
                POST_CUT_1_TS_MS,
                POST_CUT_2_TS_MS,
            ],
            "source-post-cut ledger",
        );
        let expected_post_1 =
            expected_series_at_timestamp(source_ledger.metric_series(metric), POST_CUT_1_TS_MS);
        assert!(
            !expected_post_1.is_empty(),
            "source ledger must carry post_cut_1 points for {metric}"
        );
        let label = format!("source exact-ms post_cut_1 remote-read({metric})");
        let got_post_1 = remote_read_histograms(
            &nodes[1],
            ROUTE,
            metric,
            POST_CUT_1_TS_MS,
            POST_CUT_1_TS_MS,
            &label,
        );
        assert_eq!(
            got_post_1, expected_post_1,
            "{label}: source cluster must serve exact same-second post-cut native histograms"
        );
    }

    let re_verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(re_verified_sha256, bundle_sha256);

    // 4. Stop this test's source cluster, wipe source disks, issue a fresh CA, restore with B2
    //    isolation, and boot the restored 3-process cluster.
    stop_source(&mut nodes);
    for node in &nodes {
        fs::remove_dir_all(node.dir.join("disk")).unwrap();
    }

    let fresh_ca = root.join("fresh-ca");
    issue_fresh_ca(&fresh_ca, 3);
    let restored_dir = root.join("restored");
    let restore_sha256 = backup_digest(
        online_command("restore")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--out"])
            .arg(&restored_dir)
            .args(["--isolation", "source-stopped", "--new-tls-dir"])
            .arg(&fresh_ca)
            .args(["--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(restore_sha256, bundle_sha256);
    assert_isolated_tls(&source_tls, &restored_dir);

    let restored_nodes = start_restored(&nodes, &bin, &restored_dir, &fresh_ca, &[]);
    wait_for_ready_ingresses(&restored_nodes);
    let restored_leader =
        wait_for_converged_voters(&restored_nodes, "restored 3-node fresh-CA convergence");

    for node in &restored_nodes {
        assert!(
            node.status_as(&source_tls).is_err(),
            "restored node {} must reject source CA peer mTLS",
            node.id
        );
        let status = node.status().unwrap_or_else(|err| {
            panic!(
                "restored node {} must accept fresh CA peer mTLS: {err}",
                node.id
            )
        });
        assert_eq!(
            status["raft"]["routes"][ROUTE_NAME], source_route_scope,
            "restored node {} lost RouteKey {ROUTE_NAME:?} scope mapping",
            node.id
        );
    }

    // 5. Verify restored cluster across ALL 3 ingresses:
    //    - 190's full PromQL raw matrix, instant vector + `timestamp()`, Remote Read, and
    //      rejected-metric absence checks against `pre_cut_ledger`.
    //    - Independent Remote Read windows explicitly enclosing ALL post-cut timestamps so
    //      leaked post-cut points/series or altered bucket layouts cannot pass unnoticed.
    verify_ledger_across_all_ingresses(
        &restored_nodes,
        ROUTE,
        &pre_cut_ledger,
        "restored-pre-cut-only",
    );
    starts::verify(&restored_nodes, &[&pre], "restored-pre-cut-only");

    let full_start_ms = source_ledger.min_timestamp_ms() - 1_000;
    let full_end_ms = source_ledger.max_timestamp_ms() + 1_000;
    assert!(
        full_end_ms > POST_CUT_2_TS_MS && full_end_ms > pre_cut_ledger.max_timestamp_ms() + 1_000,
        "restored Remote Read window end ({full_end_ms}) must extend past every post-cut write"
    );

    for node in &restored_nodes {
        for metric in TRACKED_METRICS {
            let full_label = format!(
                "restored full-span remote-read({metric}) [{full_start_ms}, {full_end_ms}] node={}",
                node.id
            );
            let got_full = remote_read_histograms(
                node,
                ROUTE,
                metric,
                full_start_ms,
                full_end_ms,
                &full_label,
            );
            assert_eq!(
                got_full,
                *pre_cut_ledger.metric_series(metric),
                "{full_label}: restored native histograms must match pre-cut ledger bit-for-bit across post-cut-enclosing window"
            );
            assert_ne!(
                got_full,
                *source_ledger.metric_series(metric),
                "{full_label}: pre-cut ledger and full source ledger must differ"
            );
            assert_native_histogram_payload_shape(
                metric,
                &got_full,
                &[PRE_CUT_1_TS_MS, PRE_CUT_2_TS_MS],
                &full_label,
            );

            let post_span_label = format!(
                "restored post-cut-span remote-read({metric}) [{POST_CUT_1_TS_MS}, {full_end_ms}] node={}",
                node.id
            );
            let got_post_span = remote_read_histograms(
                node,
                ROUTE,
                metric,
                POST_CUT_1_TS_MS,
                full_end_ms,
                &post_span_label,
            );
            assert!(
                got_post_span.is_empty(),
                "{post_span_label}: post-cut native histograms leaked into restored cluster: {got_post_span:?}"
            );

            let pre_exact_label = format!(
                "restored same-second exact-ms pre_cut_2 remote-read({metric}) node={}",
                node.id
            );
            let expected_pre_2 =
                expected_series_at_timestamp(pre_cut_ledger.metric_series(metric), PRE_CUT_2_TS_MS);
            assert!(
                !expected_pre_2.is_empty(),
                "{pre_exact_label}: pre-cut ledger must carry pre_cut_2 points"
            );
            let got_pre_2 = remote_read_histograms(
                node,
                ROUTE,
                metric,
                PRE_CUT_2_TS_MS,
                PRE_CUT_2_TS_MS,
                &pre_exact_label,
            );
            assert_eq!(
                got_pre_2, expected_pre_2,
                "{pre_exact_label}: pre-cut boundary sample missing or altered"
            );

            let post_exact_label = format!(
                "restored same-second exact-ms post_cut_1 remote-read({metric}) node={}",
                node.id
            );
            let got_post_1 = remote_read_histograms(
                node,
                ROUTE,
                metric,
                POST_CUT_1_TS_MS,
                POST_CUT_1_TS_MS,
                &post_exact_label,
            );
            assert!(
                got_post_1.is_empty(),
                "{post_exact_label}: same-second post-cut sample leaked into restored cluster: {got_post_1:?}"
            );

            let default_scope_label = format!(
                "restored default-scope isolation remote-read({metric}) node={}",
                node.id
            );
            let got_default = remote_read_histograms(
                node,
                "",
                metric,
                full_start_ms,
                full_end_ms,
                &default_scope_label,
            );
            assert!(
                got_default.is_empty(),
                "{default_scope_label}: tenant native histogram leaked into default scope: {got_default:?}"
            );
        }

        for rejected in REJECTED_METRICS {
            let rej_label = format!(
                "restored full-span rejected remote-read({rejected}) node={}",
                node.id
            );
            let got_rejected = remote_read_histograms(
                node,
                ROUTE,
                rejected,
                full_start_ms,
                full_end_ms,
                &rej_label,
            );
            assert!(
                got_rejected.is_empty(),
                "{rej_label}: rejected native histogram leaked into restored cluster: {got_rejected:?}"
            );
        }
    }

    // 6. Confirm the restored fresh-CA cluster accepts new RW1 & RW2 native histogram writes
    //    while the cut-excluded post-cut interval remains strictly empty.
    let mut restored_ledger = pre_cut_ledger.clone();
    write_native_wave(
        &restored_nodes[2],
        &restored_nodes[0],
        ROUTE,
        4,
        "post_restore",
        POST_RESTORE_TS_MS,
        &mut restored_ledger,
    );
    let resumed = starts::write(
        &restored_nodes[0],
        &restored_ledger,
        POST_RESTORE_TS_MS,
        TIME_MS + 11_625,
    );
    assert!(pre.start_ms < post.start_ms && post.start_ms < resumed.start_ms);
    verify_ledger_across_all_ingresses(
        &restored_nodes,
        ROUTE,
        &restored_ledger,
        "restored-after-new-write",
    );
    starts::verify(
        &restored_nodes,
        &[&pre, &resumed],
        "restored-after-new-write",
    );
    for node in &restored_nodes {
        for metric in TRACKED_METRICS {
            let gap_label = format!(
                "restored-after-new-write post-cut gap remote-read({metric}) node={}",
                node.id
            );
            let gap = remote_read_histograms(
                node,
                ROUTE,
                metric,
                POST_CUT_1_TS_MS,
                POST_CUT_2_TS_MS,
                &gap_label,
            );
            assert!(
                gap.is_empty(),
                "{gap_label}: post-cut interval must stay empty after new writes: {gap:?}"
            );

            let after_label = format!(
                "restored-after-new-write full-span remote-read({metric}) node={}",
                node.id
            );
            let got_after = remote_read_histograms(
                node,
                ROUTE,
                metric,
                full_start_ms,
                POST_RESTORE_TS_MS + 1_000,
                &after_label,
            );
            assert_eq!(
                got_after,
                *restored_ledger.metric_series(metric),
                "{after_label}: post-restore ledger mismatch"
            );
            assert_native_histogram_payload_shape(
                metric,
                &got_after,
                &[PRE_CUT_1_TS_MS, PRE_CUT_2_TS_MS, POST_RESTORE_TS_MS],
                &after_label,
            );
        }
    }

    eprintln!(
        "local 3-process single-build loopback V2 backup native-histogram restore verified (not multi-host): cut_id={CUT_ID} receipt_sha256={} bundle_sha256={bundle_sha256} restored_leader={restored_leader}",
        cut.receipt_sha256
    );
}
