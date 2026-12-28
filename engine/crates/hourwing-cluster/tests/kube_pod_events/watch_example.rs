// SPDX-License-Identifier: Apache-2.0
//! Regression tests for the explicit Watch input mode (`--watch-example` and
//! `--watch-file`) and host helpers in `kube_pod_events`.

use super::demo::events::{pod_watch, PodInput};
use super::demo::watch_example;
use super::*;
use std::fs;
use std::path::{Path, PathBuf};

fn existing_capture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/kube_entity_watch/capture.json")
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

#[test]
fn watch_example_and_watch_file_match_projection_with_uid_selection_and_reopen() {
    let capture_path = existing_capture_path();
    assert_eq!(fs::read(&capture_path).unwrap(), watch_example::WATCH);
    let capture_arg = capture_path.to_str().unwrap();

    let (root, mut pool, id) = setup();
    let projected = Capture::import_watch(OWNER, SOURCE, watch_example::WATCH, EVENTS).unwrap();
    let native_direct = Capture::import_native(
        OWNER,
        SOURCE,
        PodInput::Watch(watch_example::WATCH),
        demo::native_example::DELIVERIES,
    )
    .unwrap();
    let host_native = watch_example::import(true).unwrap();

    // Original snapshot command keeps snapshot attributes (valid_ms 10..=19, phase null),
    // while Watch mode reflects the Watch revision window (16..=19, phase Running).
    let snapshot_report: Value = serde_json::from_slice(&run_cli(&["--enable"])).unwrap();
    assert_eq!(
        event(&snapshot_report, "event-a")["attributes"],
        json!({"valid_ms": {"min_ts": 10, "max_ts": 19}, "phase": null})
    );

    for (pod_uid, bounds, window) in [
        (None, &[][..], full()),
        (None, &["8", "42"][..], full()),
        (
            None,
            &["19", "20"][..],
            TimeRange::half_open(19, 20).unwrap(),
        ),
        (
            None,
            &["25", "26"][..],
            TimeRange::half_open(25, 26).unwrap(),
        ),
        (
            None,
            &["30", "31"][..],
            TimeRange::half_open(30, 31).unwrap(),
        ),
        (
            None,
            &["35", "36"][..],
            TimeRange::half_open(35, 36).unwrap(),
        ),
        (Some("pod-a"), &["8", "42"][..], full()),
        (
            Some("pod-a"),
            &["30", "31"][..],
            TimeRange::half_open(30, 31).unwrap(),
        ),
        (
            Some("pod-a"),
            &["35", "36"][..],
            TimeRange::half_open(35, 36).unwrap(),
        ),
        (Some("pod-b"), &["8", "42"][..], full()),
        (
            Some("pod-b"),
            &["19", "20"][..],
            TimeRange::half_open(19, 20).unwrap(),
        ),
    ] {
        let expected = match pod_uid {
            Some(uid) => projected
                .read_by_pod_uid(OWNER, grant(), &pool, uid, window, MAX)
                .unwrap(),
            None => projected.read(OWNER, grant(), &pool, window, MAX).unwrap(),
        };
        assert_eq!(
            watch_example::read_selected(
                &native_direct,
                OWNER,
                grant(),
                &pool,
                pod_uid,
                window,
                MAX
            )
            .unwrap(),
            expected
        );
        assert_eq!(
            watch_example::read_selected(&host_native, OWNER, grant(), &pool, pod_uid, window, MAX)
                .unwrap(),
            expected
        );

        let mut watch_proj = vec!["--enable", "--watch-example"];
        let mut watch_native = vec!["--enable", "--watch-example", "--native-example"];
        let mut native_watch = vec!["--enable", "--native-example", "--watch-example"];
        let mut file_proj = vec!["--enable", "--watch-file", capture_arg];
        let mut file_native = vec!["--enable", "--watch-file", capture_arg, "--native-example"];
        for cmd in [
            &mut watch_proj,
            &mut watch_native,
            &mut native_watch,
            &mut file_proj,
            &mut file_native,
        ] {
            if let Some(uid) = pod_uid {
                cmd.extend_from_slice(&["--pod-uid", uid]);
            }
            cmd.extend_from_slice(bounds);
            let out = run_cli(cmd);
            assert_eq!(out, expected, "{cmd:?}");
            assert_no_raw_notes_or_private_tokens(&out);
        }
    }

    let full_bytes = run_cli(&["--enable", "--watch-example", "--native-example"]);
    let full_report: Value = serde_json::from_slice(&full_bytes).unwrap();
    assert_eq!(full_report["source_id"], SOURCE);
    assert_eq!(
        full_report["watermark"],
        json!({"epoch": 1, "committed_seq": 1})
    );
    assert_eq!(full_report["events"].as_array().unwrap().len(), 4);

    let late = event(&full_report, "event-a");
    assert_eq!(late["pod_uid"], "pod-a");
    assert_eq!(late["event_time"], stamp(19_123_000, 1_000));
    assert_eq!(late["clock_error_ns"], 500);
    assert_eq!(
        late["reports"],
        json!([{
            "series": null,
            "observed": [stamp(35_000_100, 1), stamp(60_000_000, 1_000_000)]
        }])
    );
    assert_eq!(
        late["attributes"],
        json!({"valid_ms": {"min_ts": 16, "max_ts": 19}, "phase": "Running"})
    );
    assert_eq!(
        late["metric_evidence"],
        json!({"status": "same_millisecond", "series_id": id, "timestamp_ms": 19})
    );

    let replacement = event(&full_report, "event-b");
    assert_eq!(replacement["pod_uid"], "pod-b");
    assert_eq!(replacement["event_time"], stamp(30_000_000, 1_000_000));
    assert_eq!(
        replacement["attributes"],
        json!({"valid_ms": {"min_ts": 30, "max_ts": 39}, "phase": "Running"})
    );
    assert_eq!(
        replacement["metric_evidence"],
        json!({"status": "same_millisecond", "series_id": id, "timestamp_ms": 30})
    );

    assert_eq!(status(&full_report, "event-gap"), "unknown_attributes");
    assert!(event(&full_report, "event-gap")["attributes"].is_null());
    assert_eq!(status(&full_report, "event-series"), "aggregate");
    assert!(event(&full_report, "event-series")["attributes"].is_null());

    // Exact UID selection excludes the other generation and yields empty output on misses.
    let only_a_bytes = run_cli(&[
        "--enable",
        "--watch-example",
        "--native-example",
        "--pod-uid",
        "pod-a",
    ]);
    assert!(!std::str::from_utf8(&only_a_bytes)
        .unwrap()
        .contains("pod-b"));
    let only_b_bytes = run_cli(&[
        "--enable",
        "--watch-example",
        "--native-example",
        "--pod-uid",
        "pod-b",
    ]);
    assert!(!std::str::from_utf8(&only_b_bytes)
        .unwrap()
        .contains("pod-a"));
    let empty_receipt: Value = serde_json::from_slice(&run_cli(&[
        "--enable",
        "--watch-example",
        "--native-example",
        "--pod-uid",
        "pod-a",
        "35",
        "36",
    ]))
    .unwrap();
    assert_eq!(empty_receipt["events"], json!([]));
    assert!(empty_receipt["watermark"].is_null());

    // Reopen the real local tablet after checkpointing and verify identical bytes.
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    drop(host_native);
    let reopened = open(root.path()).unwrap();
    let restored = watch_example::import(true).unwrap();
    assert_eq!(
        watch_example::read_selected(&restored, OWNER, grant(), &reopened, None, full(), MAX)
            .unwrap(),
        full_bytes
    );
    assert_eq!(
        watch_example::read_selected(
            &restored,
            OWNER,
            grant(),
            &reopened,
            Some("pod-a"),
            full(),
            MAX
        )
        .unwrap(),
        only_a_bytes
    );
}

#[test]
fn watch_file_enforces_disconnect_relist_unconfirmed_binding_and_same_name_rules() {
    let (_root, pool, id) = setup();
    let dir = tempfile::tempdir().unwrap();

    for (idx, failure) in stream_failures().into_iter().enumerate() {
        let mut pair = replacement_after_break(failure);
        let relist_bytes = serde_json::to_vec(&pair).unwrap();
        let relist_path = dir.path().join(format!("relist-{idx}.json"));
        fs::write(&relist_path, &relist_bytes).unwrap();
        let relist_arg = relist_path.to_str().unwrap();

        let projected = Capture::import_watch(OWNER, SOURCE, &relist_bytes, EVENTS).unwrap();
        for pod_uid in [None, Some("pod-a"), Some("pod-b")] {
            let expected = match pod_uid {
                Some(uid) => projected
                    .read_by_pod_uid(OWNER, grant(), &pool, uid, full(), MAX)
                    .unwrap(),
                None => projected.read(OWNER, grant(), &pool, full(), MAX).unwrap(),
            };
            for native in [false, true] {
                let mut cmd = vec!["--enable", "--watch-file", relist_arg];
                if native {
                    cmd.push("--native-example");
                }
                if let Some(uid) = pod_uid {
                    cmd.extend_from_slice(&["--pod-uid", uid]);
                }
                let out = run_cli(&cmd);
                assert_eq!(out, expected, "{cmd:?}");
                assert_no_raw_notes_or_private_tokens(&out);
            }
        }

        let report: Value = serde_json::from_slice(&run_cli(&[
            "--enable",
            "--watch-file",
            relist_arg,
            "--native-example",
        ]))
        .unwrap();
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
        // The cut at 27 after the stream break cannot certify the committed point at 25.
        assert_eq!(status(&report, "event-gap"), "unknown_attributes");
        assert!(event(&report, "event-gap")["attributes"].is_null());
        assert_eq!(status(&report, "event-series"), "aggregate");

        // Removing confirmed_bindings on the relist must leave pod-b uncertified
        // despite matching name and socket on the tablet series.
        pair[1]["confirmed_bindings"] = json!([]);
        let unbound_bytes = serde_json::to_vec(&pair).unwrap();
        let unbound_path = dir.path().join(format!("unbound-{idx}.json"));
        fs::write(&unbound_path, &unbound_bytes).unwrap();
        let unbound_arg = unbound_path.to_str().unwrap();

        let projected_unbound =
            Capture::import_watch(OWNER, SOURCE, &unbound_bytes, EVENTS).unwrap();
        let cli_full = run_cli(&["--enable", "--watch-file", unbound_arg, "--native-example"]);
        assert_eq!(
            cli_full,
            projected_unbound
                .read(OWNER, grant(), &pool, full(), MAX)
                .unwrap()
        );
        assert_no_raw_notes_or_private_tokens(&cli_full);
        let unbound_report: Value = serde_json::from_slice(&cli_full).unwrap();
        assert_eq!(status(&unbound_report, "event-a"), "same_millisecond");
        assert_eq!(status(&unbound_report, "event-b"), "unknown_attributes");
        assert!(event(&unbound_report, "event-b")["attributes"].is_null());

        let cli_only_b = run_cli(&[
            "--enable",
            "--watch-file",
            unbound_arg,
            "--native-example",
            "--pod-uid",
            "pod-b",
        ]);
        assert_eq!(
            cli_only_b,
            projected_unbound
                .read_by_pod_uid(OWNER, grant(), &pool, "pod-b", full(), MAX)
                .unwrap()
        );
        let only_b_report: Value = serde_json::from_slice(&cli_only_b).unwrap();
        assert_eq!(only_b_report["events"].as_array().unwrap().len(), 1);
        assert_eq!(status(&only_b_report, "event-b"), "unknown_attributes");
        assert!(only_b_report["watermark"].is_null());
    }
}

#[test]
fn watch_mode_rejects_privilege_escalation_wrong_uid_revocation_and_budgets() {
    let (_root, pool, _) = setup();
    let dir = tempfile::tempdir().unwrap();

    // 1. Foreign owner in a Watch file cannot escalate privileges.
    for (field, value) in [
        ("scope", json!(3)),
        ("cluster", json!("west")),
        ("namespace", json!("dev")),
    ] {
        let mut foreign = watch_segment();
        foreign[field] = value;
        let bytes = serde_json::to_vec(&[foreign]).unwrap();
        let path = dir.path().join(format!("foreign-{field}.json"));
        fs::write(&path, &bytes).unwrap();
        let path_arg = path.to_str().unwrap();
        for native in [false, true] {
            assert_eq!(
                watch_example::import_bytes(&bytes, native).err(),
                Some(ContextError::Forbidden)
            );
            if native {
                assert_cli_err(&["--enable", "--watch-file", path_arg, "--native-example"]);
            } else {
                assert_cli_err(&["--enable", "--watch-file", path_arg]);
            }
        }
    }

    // 2. Snapshot JSON passed as Watch input fails closed without fallback.
    let snap_path = dir.path().join("snapshots.json");
    fs::write(&snap_path, PODS).unwrap();
    let snap_arg = snap_path.to_str().unwrap();
    for native in [false, true] {
        assert_eq!(
            watch_example::import_bytes(PODS, native).err(),
            Some(ContextError::InvalidInput)
        );
    }
    assert_cli_err(&["--enable", "--watch-file", snap_arg]);
    assert_cli_err(&["--enable", "--watch-file", snap_arg, "--native-example"]);

    // 3. Adding an extra Pod UID in the Watch file cannot expand the fixed grant.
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
    let expanded_bytes = serde_json::to_vec(&[expanded]).unwrap();
    let expanded_capture = watch_example::import_bytes(&expanded_bytes, true).unwrap();
    assert_eq!(
        watch_example::read_selected(
            &expanded_capture,
            OWNER,
            grant(),
            &pool,
            Some("pod-c"),
            full(),
            MAX
        ),
        Err(ContextError::Forbidden)
    );
    let expanded_path = dir.path().join("expanded.json");
    fs::write(&expanded_path, &expanded_bytes).unwrap();
    let expanded_arg = expanded_path.to_str().unwrap();
    assert_cli_err(&[
        "--enable",
        "--watch-file",
        expanded_arg,
        "--native-example",
        "--pod-uid",
        "pod-c",
    ]);

    // 4. Revocation, wrong caller/source/UID, and empty output with zero lookup budget.
    let zero_lookup = Budget {
        max_calls: 0,
        max_samples: 0,
        max_query_bytes: 0,
        ..MAX
    };
    let only_b_window = TimeRange::half_open(30, 31).unwrap();
    let receipt_window = TimeRange::half_open(35, 36).unwrap();

    for native in [false, true] {
        let capture = watch_example::import(native).unwrap();
        let mut wrong_source = grant();
        wrong_source.source_id += 1;
        let mut empty_pods = grant();
        empty_pods.timeline.allowed_pods = &[];
        let mut only_b_grant = grant();
        only_b_grant.timeline.allowed_pods = &["pod-b"];
        let other_caller = EntityScope {
            namespace: "dev",
            ..OWNER
        };

        for (caller, policy, pod_uid, window, budget) in [
            (other_caller, grant(), Some("pod-a"), full(), MAX),
            (OWNER, wrong_source, Some("pod-a"), full(), MAX),
            (OWNER, empty_pods, None, full(), MAX),
            (OWNER, only_b_grant, None, full(), MAX),
            (
                OWNER,
                only_b_grant,
                None,
                TimeRange::half_open(25, 26).unwrap(),
                MAX,
            ),
            (OWNER, only_b_grant, Some("pod-a"), full(), zero_lookup),
            (
                OWNER,
                only_b_grant,
                Some("pod-a"),
                only_b_window,
                zero_lookup,
            ),
            (OWNER, grant(), Some("pod-c"), receipt_window, zero_lookup),
            (
                OWNER,
                grant(),
                Some("checkout-pod"),
                receipt_window,
                zero_lookup,
            ),
            (
                OWNER,
                grant(),
                Some("192.0.2.8:8080"),
                receipt_window,
                zero_lookup,
            ),
        ] {
            assert_eq!(
                watch_example::read_selected(
                    &capture, caller, policy, &pool, pod_uid, window, budget
                ),
                Err(ContextError::Forbidden)
            );
        }

        // Authorized UID with zero matching events succeeds even under zero-lookup budget.
        let empty_bytes = watch_example::read_selected(
            &capture,
            OWNER,
            only_b_grant,
            &pool,
            Some("pod-b"),
            TimeRange::half_open(19, 20).unwrap(),
            zero_lookup,
        )
        .unwrap();
        let empty_report: Value = serde_json::from_slice(&empty_bytes).unwrap();
        assert_eq!(empty_report["events"], json!([]));
        assert!(empty_report["watermark"].is_null());

        // Authorized pod-b succeeds even when pod-a is revoked from the grant.
        let b_bytes = watch_example::read_selected(
            &capture,
            OWNER,
            only_b_grant,
            &pool,
            Some("pod-b"),
            full(),
            MAX,
        )
        .unwrap();
        assert_eq!(
            b_bytes,
            capture
                .read_by_pod_uid(OWNER, only_b_grant, &pool, "pod-b", full(), MAX)
                .unwrap()
        );

        // 5. Read budgets: selected single UID only pays for its own group (7 calls, 1 sample).
        let b_len = b_bytes.len();
        assert_eq!(
            watch_example::read_selected(
                &capture,
                OWNER,
                only_b_grant,
                &pool,
                Some("pod-b"),
                full(),
                Budget {
                    max_calls: 7,
                    max_samples: 1,
                    max_output_bytes: b_len,
                    ..MAX
                },
            )
            .unwrap(),
            b_bytes
        );
        for (budget, limit) in [
            (
                Budget {
                    max_calls: 6,
                    ..MAX
                },
                Limit::Fanout,
            ),
            (
                Budget {
                    max_samples: 0,
                    ..MAX
                },
                Limit::Samples,
            ),
            (
                Budget {
                    max_query_bytes: 1,
                    ..MAX
                },
                Limit::InputBytes,
            ),
            (
                Budget {
                    max_output_bytes: b_len - 1,
                    ..MAX
                },
                Limit::OutputBytes,
            ),
            (
                Budget {
                    timeout: Duration::ZERO,
                    ..MAX
                },
                Limit::Timeout,
            ),
        ] {
            assert_eq!(
                watch_example::read_selected(
                    &capture,
                    OWNER,
                    only_b_grant,
                    &pool,
                    Some("pod-b"),
                    full(),
                    budget,
                ),
                Err(ContextError::Budget(limit))
            );
        }

        // Combined Watch + Event input byte budget fails closed.
        let oversized = vec![b' '; pod_watch::MAX_INPUT_BYTES];
        assert_eq!(
            watch_example::import_bytes(&oversized, native).err(),
            Some(ContextError::Budget(Limit::InputBytes))
        );
    }

    // Oversized file fails bounded file read without emitting any output prefix.
    let huge_path = dir.path().join("oversized.json");
    fs::write(&huge_path, vec![b' '; pod_watch::MAX_INPUT_BYTES + 1]).unwrap();
    let huge_arg = huge_path.to_str().unwrap();
    assert!(watch_example::read_file(&huge_path).is_err());
    assert_cli_err(&["--enable", "--watch-file", huge_arg]);
    assert_cli_err(&["--enable", "--watch-file", huge_arg, "--native-example"]);
}

#[test]
fn watch_cli_is_opt_in_and_rejects_bad_flags_and_identifiers_without_prefix() {
    let capture_path = existing_capture_path();
    let capture_arg = capture_path.to_str().unwrap();
    let missing_path = capture_path.with_file_name("does-not-exist-watch.json");
    let missing_arg = missing_path.to_str().unwrap();

    for bad in [
        &["--watch-example"][..],
        &["--watch-example", "8", "42"][..],
        &["--watch-example", "--enable"][..],
        &["--watch-file", capture_arg][..],
        &["--enable", "--watch-file"][..],
        &["--enable", "--watch-file", ""][..],
        &["--enable", "--watch-file", missing_arg][..],
        &["--enable", "--watch-example", "--watch-example"][..],
        &[
            "--enable",
            "--watch-file",
            capture_arg,
            "--watch-file",
            capture_arg,
        ][..],
        &["--enable", "--watch-example", "--watch-file", capture_arg][..],
        &[
            "--enable",
            "--watch-example",
            "--native-example",
            "--native-example",
        ][..],
        &["--enable", "--watch-example", "--pod-uid"][..],
        &[
            "--enable",
            "--watch-example",
            "--pod-uid",
            "pod-a",
            "--pod-uid",
            "pod-b",
        ][..],
        &["--enable", "--watch-example", "8"][..],
        &["--enable", "--watch-example", "8", "42", "extra"][..],
        &["--enable", "--watch-example", "42", "8"][..],
        &["--enable", "--watch-example", "0", "42"][..],
        &["--enable", "--watch-example", "--pod-uid", "checkout-pod"][..],
        &["--enable", "--watch-example", "--pod-uid", "192.0.2.8"][..],
        &["--enable", "--watch-example", "--pod-uid", "192.0.2.8:8080"][..],
        &[
            "--enable",
            "--watch-example",
            "--pod-uid",
            "pod-c",
            "35",
            "36",
        ][..],
    ] {
        assert_cli_err(bad);
    }
}
