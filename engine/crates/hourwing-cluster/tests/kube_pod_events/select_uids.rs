// SPDX-License-Identifier: Apache-2.0
//! Regression tests for `--pod-uids UID1,UID2` explicit multi-UID selection in
//! `kube_pod_events`, wired directly to `Capture::read_by_pod_uids`.

use super::demo::events::{Grant, PodInput, MAX_POD_UIDS};
use super::demo::select_uids::{
    parse_pod_uids, read as read_selection, PodSelection, MAX_ARG_BYTES, MAX_UID_LEN,
};
use super::demo::watch_example;
use super::*;
use std::fs;
use std::path::{Path, PathBuf};

const NO_LOOKUPS: Budget = Budget {
    max_calls: 0,
    max_query_bytes: 0,
    max_samples: 0,
    ..MAX
};

fn existing_capture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/kube_entity_watch/capture.json")
}

fn allow<'a>(uids: &'a [&'a str]) -> Grant<'a> {
    let mut policy: Grant<'a> = grant();
    policy.timeline.allowed_pods = uids;
    policy
}

fn run_cli(args: &[&str]) -> Vec<u8> {
    let owned: Vec<String> = args.iter().copied().map(String::from).collect();
    let mut out = Vec::new();
    demo::run(&owned, &mut out).unwrap();
    assert_eq!(out.last(), Some(&b'\n'));
    out
}

fn assert_cli_err(args: &[&str]) {
    let owned: Vec<String> = args.iter().copied().map(String::from).collect();
    let mut out = Vec::new();
    assert!(demo::run(&owned, &mut out).is_err(), "{args:?}");
    assert!(out.is_empty(), "{args:?}");
}

fn event_uids(report: &Value) -> Vec<&str> {
    report["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["event_uid"].as_str().unwrap())
        .collect()
}

fn assert_no_raw_notes_or_private_tokens(bytes: &[u8]) {
    let text = std::str::from_utf8(bytes).unwrap();
    for delivery in demo::native_example::DELIVERIES {
        let raw: Value = serde_json::from_slice(delivery.event).unwrap();
        let note = raw["note"].as_str().unwrap();
        assert!(!note.is_empty());
        assert!(!text.contains(note), "leaked note: {note}");
    }
    for forbidden in [
        "private-note-",
        "hidden-annotation-",
        "checkout-pod",
        "192.0.2.",
        "node-a",
        "node-b",
        "kubelet",
        "z-9",
        "b-2",
    ] {
        assert!(!text.contains(forbidden), "unexpected token: {forbidden}");
    }
}

fn watch_segment() -> Value {
    let [segment]: [Value; 1] = serde_json::from_slice(watch_example::WATCH).unwrap();
    segment
}

fn watch_cut(end: i64) -> Value {
    json!({"continuous": true, "through_ms": end, "observed_ms": end + 1, "events": []})
}

fn stream_failures() -> [Value; 2] {
    let mut disconnected = watch_cut(23);
    disconnected["continuous"] = json!(false);
    let mut expired = watch_cut(23);
    expired["events"] = json!([{"type": "ERROR", "object": {"kind": "Status", "code": 410}}]);
    [disconnected, expired]
}

fn replacement_after_break(failure: Value) -> [Value; 2] {
    let mut before_break = watch_segment();
    let replacement_pod = before_break["watch"][2]["events"][2]["object"].clone();
    let replacement_bindings = before_break["watch"][2]["confirmed_bindings"].clone();
    let mod_pod_a = before_break["watch"][0].clone();
    let bookmark = before_break["watch"][1].clone();
    before_break["watch"] = json!([mod_pod_a, bookmark, failure, watch_cut(27)]);

    let mut after_relist = watch_segment();
    after_relist["requested_ms"] = json!(29);
    after_relist["observed_ms"] = json!(30);
    after_relist["lists"][0]["metadata"]["resourceVersion"] = json!("pods-relist");
    after_relist["lists"][0]["items"] = json!([replacement_pod]);
    after_relist["confirmed_bindings"] = replacement_bindings;
    after_relist["watch"] = json!([watch_cut(40)]);
    [before_break, after_relist]
}

#[test]
fn pod_uids_cli_matches_full_and_single_across_snapshot_native_and_watch_modes() {
    let capture_path = existing_capture_path();
    let capture_arg = capture_path.to_str().unwrap();
    let (root, mut pool, id) = setup();

    let snap_proj = Capture::import(OWNER, SOURCE, PODS, EVENTS).unwrap();
    let snap_native = demo::native_example::import().unwrap();
    let watch_proj = Capture::import_watch(OWNER, SOURCE, watch_example::WATCH, EVENTS).unwrap();
    let watch_native = Capture::import_native(
        OWNER,
        SOURCE,
        PodInput::Watch(watch_example::WATCH),
        demo::native_example::DELIVERIES,
    )
    .unwrap();

    let modes: [(&[&str], &Capture<'_>, Value); 6] = [
        (
            &["--enable"],
            &snap_proj,
            json!({"valid_ms": {"min_ts": 10, "max_ts": 19}, "phase": null}),
        ),
        (
            &["--enable", "--native-example"],
            &snap_native,
            json!({"valid_ms": {"min_ts": 10, "max_ts": 19}, "phase": null}),
        ),
        (
            &["--enable", "--watch-example"],
            &watch_proj,
            json!({"valid_ms": {"min_ts": 16, "max_ts": 19}, "phase": "Running"}),
        ),
        (
            &["--enable", "--watch-example", "--native-example"],
            &watch_native,
            json!({"valid_ms": {"min_ts": 16, "max_ts": 19}, "phase": "Running"}),
        ),
        (
            &["--enable", "--watch-file", capture_arg],
            &watch_proj,
            json!({"valid_ms": {"min_ts": 16, "max_ts": 19}, "phase": "Running"}),
        ),
        (
            &["--enable", "--watch-file", capture_arg, "--native-example"],
            &watch_native,
            json!({"valid_ms": {"min_ts": 16, "max_ts": 19}, "phase": "Running"}),
        ),
    ];

    for (base, capture, expected_a_attrs) in modes {
        for (bounds, window) in [
            (&[][..], full()),
            (&["8", "42"][..], full()),
            (&["19", "20"][..], TimeRange::half_open(19, 20).unwrap()),
            (&["25", "26"][..], TimeRange::half_open(25, 26).unwrap()),
            (&["30", "31"][..], TimeRange::half_open(30, 31).unwrap()),
            (&["35", "36"][..], TimeRange::half_open(35, 36).unwrap()),
        ] {
            let mut full_cmd = base.to_vec();
            full_cmd.extend_from_slice(bounds);
            let old_full = run_cli(&full_cmd);

            let expected_pair = capture
                .read_by_pod_uids(OWNER, grant(), &pool, &["pod-b", "pod-a"], window, MAX)
                .unwrap();
            assert_eq!(old_full, expected_pair, "{full_cmd:?}");

            for uids_arg in ["pod-b,pod-a", "pod-a,pod-b"] {
                let mut pair_cmd = base.to_vec();
                pair_cmd.extend_from_slice(&["--pod-uids", uids_arg]);
                pair_cmd.extend_from_slice(bounds);
                let out = run_cli(&pair_cmd);
                assert_eq!(out, expected_pair, "{pair_cmd:?}");
                assert_no_raw_notes_or_private_tokens(&out);
            }

            for uid in ["pod-a", "pod-b"] {
                let mut single_cmd = base.to_vec();
                single_cmd.extend_from_slice(&["--pod-uid", uid]);
                single_cmd.extend_from_slice(bounds);
                let old_single = run_cli(&single_cmd);

                let mut multi_one_cmd = base.to_vec();
                multi_one_cmd.extend_from_slice(&["--pod-uids", uid]);
                multi_one_cmd.extend_from_slice(bounds);
                let multi_one = run_cli(&multi_one_cmd);
                let direct_one = capture
                    .read_by_pod_uids(OWNER, grant(), &pool, &[uid], window, MAX)
                    .unwrap();
                assert_eq!(multi_one, old_single, "{multi_one_cmd:?}");
                assert_eq!(multi_one, direct_one, "{multi_one_cmd:?}");
                assert_no_raw_notes_or_private_tokens(&multi_one);
            }
        }

        // Verify full-window ordering, late-delivery attribution, gap, and envelope.
        let mut pair_full = base.to_vec();
        pair_full.extend_from_slice(&["--pod-uids", "pod-b,pod-a"]);
        let report: Value = serde_json::from_slice(&run_cli(&pair_full)).unwrap();
        assert_eq!(
            event_uids(&report),
            ["event-a", "event-b", "event-gap", "event-series"]
        );
        let late = event(&report, "event-a");
        assert_eq!(late["pod_uid"], "pod-a");
        assert_eq!(late["attributes"], expected_a_attrs);
        assert_eq!(
            late["metric_evidence"],
            json!({"status": "same_millisecond", "series_id": id, "timestamp_ms": 19})
        );
        assert_eq!(late["reports"][0]["observed"].as_array().unwrap().len(), 2);
        let replacement = event(&report, "event-b");
        assert_eq!(replacement["pod_uid"], "pod-b");
        assert_eq!(
            replacement["metric_evidence"],
            json!({"status": "same_millisecond", "series_id": id, "timestamp_ms": 30})
        );
        assert_eq!(status(&report, "event-gap"), "unknown_attributes");
        assert_eq!(status(&report, "event-series"), "aggregate");
        assert_eq!(
            event(&report, "event-series")["possible_ms"],
            json!({"min_ts": 10, "max_ts": 19})
        );

        // Partial window [19, 20) preserves event-series's full 10..=19 envelope.
        let mut edge_cmd = base.to_vec();
        edge_cmd.extend_from_slice(&["--pod-uids", "pod-b,pod-a", "19", "20"]);
        let edge_report: Value = serde_json::from_slice(&run_cli(&edge_cmd)).unwrap();
        assert_eq!(event_uids(&edge_report), ["event-a", "event-series"]);
        assert_eq!(
            event(&edge_report, "event-series")["possible_ms"],
            json!({"min_ts": 10, "max_ts": 19})
        );
    }

    // Flag order flexibility: --pod-uids may appear before --watch-example / --native-example.
    let reordered = run_cli(&[
        "--enable",
        "--pod-uids",
        "pod-b,pod-a",
        "--native-example",
        "--watch-example",
        "8",
        "42",
    ]);
    assert_eq!(
        reordered,
        run_cli(&[
            "--enable",
            "--watch-example",
            "--native-example",
            "--pod-uids",
            "pod-b,pod-a",
            "8",
            "42",
        ])
    );

    // Reopen the checkpointed local tablet and confirm identical multi-UID bytes.
    let pair = PodSelection::Many(parse_pod_uids("pod-b,pod-a").unwrap());
    let live_watch =
        read_selection(&watch_native, OWNER, grant(), &pool, &pair, full(), MAX).unwrap();
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    let reopened = open(root.path()).unwrap();
    let restored = watch_example::import(true).unwrap();
    assert_eq!(
        read_selection(&restored, OWNER, grant(), &reopened, &pair, full(), MAX).unwrap(),
        live_watch
    );
}

#[test]
fn pod_uids_watch_file_preserves_disconnect_relist_unbound_and_late_semantics() {
    let (_root, pool, id) = setup();
    let dir = tempfile::tempdir().unwrap();

    for (idx, failure) in stream_failures().into_iter().enumerate() {
        let mut pair = replacement_after_break(failure);
        let relist_bytes = serde_json::to_vec(&pair).unwrap();
        let relist_path = dir.path().join(format!("relist-{idx}.json"));
        fs::write(&relist_path, &relist_bytes).unwrap();
        let relist_arg = relist_path.to_str().unwrap();

        let projected = Capture::import_watch(OWNER, SOURCE, &relist_bytes, EVENTS).unwrap();
        let expected_pair = projected
            .read_by_pod_uids(OWNER, grant(), &pool, &["pod-b", "pod-a"], full(), MAX)
            .unwrap();
        assert_eq!(
            expected_pair,
            projected.read(OWNER, grant(), &pool, full(), MAX).unwrap()
        );

        for native in [false, true] {
            let mut cmd = vec!["--enable", "--watch-file", relist_arg];
            if native {
                cmd.push("--native-example");
            }
            cmd.extend_from_slice(&["--pod-uids", "pod-b,pod-a"]);
            let out = run_cli(&cmd);
            assert_eq!(out, expected_pair, "{cmd:?}");
            assert_no_raw_notes_or_private_tokens(&out);
        }

        let report: Value = serde_json::from_slice(&expected_pair).unwrap();
        assert_eq!(
            event_uids(&report),
            ["event-a", "event-b", "event-gap", "event-series"]
        );
        assert_eq!(
            event(&report, "event-a")["attributes"],
            json!({"valid_ms": {"min_ts": 16, "max_ts": 19}, "phase": "Running"})
        );
        assert_eq!(
            event(&report, "event-a")["metric_evidence"],
            json!({"status": "same_millisecond", "series_id": id, "timestamp_ms": 19})
        );
        assert_eq!(
            event(&report, "event-b")["attributes"],
            json!({"valid_ms": {"min_ts": 30, "max_ts": 39}, "phase": "Running"})
        );
        assert_eq!(
            event(&report, "event-b")["metric_evidence"],
            json!({"status": "same_millisecond", "series_id": id, "timestamp_ms": 30})
        );
        // The cut at 27 after the stream break cannot bridge the disconnect for event-gap at 25.
        assert_eq!(status(&report, "event-gap"), "unknown_attributes");
        assert!(event(&report, "event-gap")["attributes"].is_null());

        // Removing confirmed_bindings on the relist must leave pod-b uncertified
        // even when pod-b shares name and socket with pod-a.
        pair[1]["confirmed_bindings"] = json!([]);
        let unbound_bytes = serde_json::to_vec(&pair).unwrap();
        let unbound_path = dir.path().join(format!("unbound-{idx}.json"));
        fs::write(&unbound_path, &unbound_bytes).unwrap();
        let unbound_arg = unbound_path.to_str().unwrap();

        let projected_unbound =
            Capture::import_watch(OWNER, SOURCE, &unbound_bytes, EVENTS).unwrap();
        let cli_pair = run_cli(&[
            "--enable",
            "--watch-file",
            unbound_arg,
            "--native-example",
            "--pod-uids",
            "pod-b,pod-a",
        ]);
        assert_eq!(
            cli_pair,
            projected_unbound
                .read_by_pod_uids(OWNER, grant(), &pool, &["pod-b", "pod-a"], full(), MAX)
                .unwrap()
        );
        assert_no_raw_notes_or_private_tokens(&cli_pair);
        let unbound_report: Value = serde_json::from_slice(&cli_pair).unwrap();
        assert_eq!(status(&unbound_report, "event-a"), "same_millisecond");
        assert_eq!(status(&unbound_report, "event-b"), "unknown_attributes");
        assert!(event(&unbound_report, "event-b")["attributes"].is_null());

        let cli_only_b = run_cli(&[
            "--enable",
            "--watch-file",
            unbound_arg,
            "--native-example",
            "--pod-uids",
            "pod-b",
        ]);
        assert_eq!(
            cli_only_b,
            projected_unbound
                .read_by_pod_uid(OWNER, grant(), &pool, "pod-b", full(), MAX)
                .unwrap()
        );
        let only_b_report: Value = serde_json::from_slice(&cli_only_b).unwrap();
        assert_eq!(event_uids(&only_b_report), ["event-b"]);
        assert_eq!(status(&only_b_report, "event-b"), "unknown_attributes");
        assert!(only_b_report["watermark"].is_null());
    }
}

#[test]
fn pod_uids_rejects_bad_inputs_mixing_overlimit_wrong_uid_and_unauthorized_last_uid() {
    let (_root, pool, _) = setup();
    let dir = tempfile::tempdir().unwrap();
    let capture_path = existing_capture_path();
    let capture_arg = capture_path.to_str().unwrap();

    // 1. Direct parser bounds and syntax validation.
    let max_names: Vec<String> = (0..MAX_POD_UIDS).map(|i| format!("pod-{i}")).collect();
    let max_csv = max_names.join(",");
    let parsed_max = parse_pod_uids(&max_csv).unwrap();
    assert_eq!(parsed_max.len(), MAX_POD_UIDS);

    let over_fanout = format!("{max_csv},pod-extra");
    assert_eq!(
        parse_pod_uids(&over_fanout),
        Err(ContextError::Budget(Limit::Fanout))
    );

    let over_bytes = "a".repeat(MAX_ARG_BYTES + 1);
    assert_eq!(
        parse_pod_uids(&over_bytes),
        Err(ContextError::Budget(Limit::InputBytes))
    );

    let too_long_uid = format!("pod-a,{}", "a".repeat(MAX_UID_LEN + 1));
    for bad in [
        "",
        ",",
        "pod-a,",
        ",pod-a",
        "pod-a,,pod-b",
        "pod-a, pod-b",
        "pod-a,pod-a",
        "pod-b,pod-a,pod-b",
        "pod-a,pod-*",
        "pod-a,192.0.2.8:8080",
        too_long_uid.as_str(),
    ] {
        assert_eq!(
            parse_pod_uids(bad),
            Err(ContextError::InvalidInput),
            "{bad}"
        );
    }

    // 2. Watch file with an extra Pod pod-c still cannot expand the fixed host grant.
    let mut expanded = watch_segment();
    let mut extra_pod = expanded["lists"][0]["items"][0].clone();
    extra_pod["metadata"]["name"] = json!("extra-pod");
    extra_pod["metadata"]["uid"] = json!("pod-c");
    extra_pod["metadata"]["resourceVersion"] = json!("z-extra");
    extra_pod["status"]["podIP"] = json!("192.0.2.9");
    expanded["lists"][0]["items"]
        .as_array_mut()
        .unwrap()
        .push(extra_pod);
    expanded["confirmed_bindings"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "apiVersion": "v1",
            "kind": "Binding",
            "metadata": {"namespace": "prod", "name": "extra-pod", "uid": "pod-c"},
            "target": {"kind": "Node", "name": "worker", "uid": "node-a"}
        }));
    let expanded_path = dir.path().join("expanded.json");
    fs::write(&expanded_path, serde_json::to_vec(&[expanded]).unwrap()).unwrap();
    let expanded_arg = expanded_path.to_str().unwrap();

    // 3. CLI rejects all invalid, mixed, oversized, wrong-UID, and unauthorized-last-UID inputs
    //    without writing any output prefix (including on empty windows like [35, 36)).
    for bad in [
        &["--pod-uids", "pod-b,pod-a"][..],
        &["--pod-uids", "pod-b,pod-a", "--enable"][..],
        &["--enable", "--pod-uids"][..],
        &["--enable", "--pod-uids", ""][..],
        &["--enable", "--pod-uids", "pod-a,"][..],
        &["--enable", "--pod-uids", ",pod-a"][..],
        &["--enable", "--pod-uids", "pod-a,,pod-b"][..],
        &["--enable", "--pod-uids", "pod-a,pod-a"][..],
        &["--enable", "--pod-uids", "pod-b,pod-a,pod-b"][..],
        &["--enable", "--pod-uids", over_fanout.as_str()][..],
        &["--enable", "--pod-uids", over_bytes.as_str()][..],
        &["--enable", "--pod-uids", too_long_uid.as_str()][..],
        &["--enable", "--pod-uid", "pod-a", "--pod-uids", "pod-b"][..],
        &["--enable", "--pod-uids", "pod-b", "--pod-uid", "pod-a"][..],
        &["--enable", "--pod-uids", "pod-a", "--pod-uids", "pod-b"][..],
        &[
            "--enable",
            "--watch-example",
            "--pod-uid",
            "pod-a",
            "--pod-uids",
            "pod-b",
        ][..],
        &[
            "--enable",
            "--watch-file",
            capture_arg,
            "--pod-uids",
            "pod-b",
            "--pod-uid",
            "pod-a",
        ][..],
        &["--enable", "--pod-uids", "checkout-pod"][..],
        &["--enable", "--pod-uids", "pod-a,192.0.2.8"][..],
        &["--enable", "--pod-uids", "pod-a,pod-c"][..],
        &["--enable", "--pod-uids", "pod-a,pod-c", "35", "36"][..],
        &[
            "--enable",
            "--native-example",
            "--pod-uids",
            "pod-a,pod-c",
            "35",
            "36",
        ][..],
        &[
            "--enable",
            "--watch-example",
            "--native-example",
            "--pod-uids",
            "pod-a,pod-c",
            "35",
            "36",
        ][..],
        &[
            "--enable",
            "--watch-file",
            expanded_arg,
            "--native-example",
            "--pod-uids",
            "pod-a,pod-c",
            "35",
            "36",
        ][..],
        &["--enable", "--pod-uids", "pod-b,pod-c", "30", "31"][..],
    ] {
        assert_cli_err(bad);
    }

    // 4. Direct host helper rejects revoking the last UID even when the window has no events
    //    and zero lookup budget is supplied.
    let source = watch_example::import(true).unwrap();
    let pair = PodSelection::Many(parse_pod_uids("pod-a,pod-b").unwrap());
    let only_a = allow(&["pod-a"]);
    let mut wrong_source = grant();
    wrong_source.source_id += 1;
    let other_caller = EntityScope {
        namespace: "dev",
        ..OWNER
    };
    for (caller, policy) in [
        (OWNER, only_a),
        (OWNER, wrong_source),
        (other_caller, grant()),
    ] {
        for (window, budget) in [
            (full(), MAX),
            (full(), NO_LOOKUPS),
            (TimeRange::half_open(35, 36).unwrap(), NO_LOOKUPS),
        ] {
            assert_eq!(
                read_selection(&source, caller, policy, &pool, &pair, window, budget),
                Err(ContextError::Forbidden)
            );
        }
    }
}

#[test]
fn pod_uids_uses_single_shared_read_by_pod_uids_not_full_scan_or_per_uid_loop() {
    let (_root, mut pool, id) = setup();

    // Part A: Prove select_uids::read does NOT query all events and filter in CLI.
    // Adding an unauthorized pod-c event inside the window makes full `read` fail Forbidden,
    // while selecting `pod-b,pod-a` through `read_by_pod_uids` succeeds and preserves order
    // and full occurrence envelopes (including rejecting a clipped grant window on event-series).
    let mut notices: Vec<Value> = serde_json::from_slice(EVENTS).unwrap();
    notices.push(notice("event-c", "pod-c", 20_000_000));
    let capture = load(&notices).unwrap();
    let window = TimeRange::half_open(19, 31).unwrap();
    assert_eq!(
        capture.read(OWNER, grant(), &pool, window, MAX),
        Err(ContextError::Forbidden)
    );
    let pair = PodSelection::Many(parse_pod_uids("pod-b,pod-a").unwrap());
    let selected = read_selection(&capture, OWNER, grant(), &pool, &pair, window, MAX).unwrap();
    assert_eq!(
        selected,
        capture
            .read_by_pod_uids(OWNER, grant(), &pool, &["pod-b", "pod-a"], window, MAX)
            .unwrap()
    );
    let report: Value = serde_json::from_slice(&selected).unwrap();
    assert_eq!(
        event_uids(&report),
        ["event-a", "event-b", "event-gap", "event-series"]
    );
    let mut clipped = grant();
    clipped.timeline.window = window;
    assert_eq!(
        read_selection(&capture, OWNER, clipped, &pool, &pair, window, MAX),
        Err(ContextError::Forbidden)
    );

    // Part B: Prove select_uids::read does NOT call read_by_pod_uid in a per-UID loop.
    // Two matching groups (one on pod-a, one on pod-b) share one combined call/sample/query
    // budget and one committed watermark.
    let shared_source = load(&[
        notice("old", "pod-a", 19_000_000),
        notice("new", "pod-b", 31_000_000),
        notice("miss-a", "pod-a", 39_000_000),
        notice("miss-b", "pod-b", 40_000_000),
    ])
    .unwrap();
    let active = TimeRange::half_open(19, 32).unwrap();
    let before = read_selection(&shared_source, OWNER, grant(), &pool, &pair, active, MAX).unwrap();
    let seq = submit(&mut pool, vec![], &[(id, 31, 1.0)]).unwrap();
    assert_eq!(
        read_selection(&shared_source, OWNER, grant(), &pool, &pair, active, MAX).unwrap(),
        before
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    let after = read_selection(&shared_source, OWNER, grant(), &pool, &pair, active, MAX).unwrap();
    let after_report: Value = serde_json::from_slice(&after).unwrap();
    assert_eq!(after_report["watermark"]["committed_seq"], json!(seq));
    assert_eq!(status(&after_report, "new"), "same_millisecond");

    // 7 calls suffice for either UID alone, yet 13 calls fail for the combined two-UID read.
    for uid in ["pod-a", "pod-b"] {
        assert!(read_selection(
            &shared_source,
            OWNER,
            grant(),
            &pool,
            &PodSelection::One(uid),
            active,
            Budget {
                max_calls: 7,
                max_samples: 1,
                ..MAX
            },
        )
        .is_ok());
    }
    assert_two_group_limits(|budget| {
        read_selection(&shared_source, OWNER, grant(), &pool, &pair, active, budget)
    });

    // History misses split query bytes across both groups: 4 bytes pass each single UID alone,
    // fail the combined multi-UID read, and 8 bytes pass.
    let misses = TimeRange::half_open(39, 41).unwrap();
    let four = Budget {
        max_query_bytes: 4,
        ..MAX
    };
    for uid in ["pod-a", "pod-b"] {
        assert!(read_selection(
            &shared_source,
            OWNER,
            grant(),
            &pool,
            &PodSelection::One(uid),
            misses,
            four,
        )
        .is_ok());
    }
    assert_eq!(
        read_selection(&shared_source, OWNER, grant(), &pool, &pair, misses, four),
        Err(ContextError::Budget(Limit::InputBytes))
    );
    let eight = Budget {
        max_query_bytes: 8,
        ..MAX
    };
    assert!(read_selection(&shared_source, OWNER, grant(), &pool, &pair, misses, eight).is_ok());
}
