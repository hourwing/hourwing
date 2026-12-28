// SPDX-License-Identifier: Apache-2.0
//! Regression tests for the `--enable --native-example` CLI entrypoint.

use super::*;

fn run_cli(args: &[&str]) -> Vec<u8> {
    let owned: Vec<String> = args.iter().copied().map(String::from).collect();
    let mut out = Vec::new();
    demo::run(&owned, &mut out).unwrap();
    assert_eq!(out.last(), Some(&b'\n'));
    out
}

#[test]
fn native_example_cli_matches_projected_command_across_reuse_gap_and_receipt_windows() {
    for bounds in [
        &[][..],
        &["8", "42"][..],
        &["19", "20"][..],
        &["25", "26"][..],
        &["30", "31"][..],
        &["35", "36"][..],
    ] {
        let mut old_args = vec!["--enable"];
        old_args.extend_from_slice(bounds);
        let mut native_args = vec!["--enable", "--native-example"];
        native_args.extend_from_slice(bounds);
        assert_eq!(run_cli(&native_args), run_cli(&old_args));
    }

    let report: Value =
        serde_json::from_slice(&run_cli(&["--enable", "--native-example"])).unwrap();
    assert_eq!(report["source_id"], SOURCE);
    assert_eq!(report["watermark"], json!({"epoch": 1, "committed_seq": 1}));
    assert_eq!(report["events"].as_array().unwrap().len(), 4);

    let late = event(&report, "event-a");
    assert_eq!(late["pod_uid"], "pod-a");
    assert_eq!(late["event_time"], stamp(19_123_000, 1_000));
    assert_eq!(late["clock_error_ns"], 500);
    assert_eq!(
        late["reports"],
        json!([{
            "observed": [stamp(35_000_100, 1), stamp(60_000_000, 1_000_000)],
            "series": null
        }])
    );
    assert_eq!(
        late["attributes"]["valid_ms"],
        json!({"min_ts": 10, "max_ts": 19})
    );
    assert_eq!(status(&report, "event-a"), "same_millisecond");
    assert_eq!(late["metric_evidence"]["timestamp_ms"], 19);

    let replacement = event(&report, "event-b");
    assert_eq!(replacement["pod_uid"], "pod-b");
    assert_eq!(replacement["event_time"], stamp(30_000_000, 1_000_000));
    assert_eq!(
        replacement["attributes"]["valid_ms"],
        json!({"min_ts": 30, "max_ts": 39})
    );
    assert_eq!(status(&report, "event-b"), "same_millisecond");
    assert_eq!(replacement["metric_evidence"]["timestamp_ms"], 30);
    assert_eq!(
        late["metric_evidence"]["series_id"],
        replacement["metric_evidence"]["series_id"]
    );

    let gap = event(&report, "event-gap");
    assert_eq!(gap["pod_uid"], "pod-a");
    assert!(gap["attributes"].is_null());
    assert_eq!(status(&report, "event-gap"), "unknown_attributes");

    let series = event(&report, "event-series");
    assert_eq!(series["pod_uid"], "pod-a");
    assert!(series["attributes"].is_null());
    assert_eq!(status(&report, "event-series"), "aggregate");
    assert_eq!(series["reports"][0]["series"]["count"], 4);
    assert_eq!(
        series["reports"][0]["series"]["lastObservedTime"],
        stamp(19_000_000, 1_000)
    );

    let receipt_only: Value =
        serde_json::from_slice(&run_cli(&["--enable", "--native-example", "35", "36"])).unwrap();
    assert_eq!(receipt_only["events"], json!([]));
}

#[test]
fn native_example_drops_notes_keeps_offset_inputs_and_matches_reopened_pool() {
    let mut notes = Vec::new();
    let mut saw_positive_offset = false;
    let mut saw_negative_offset = false;
    let mut saw_series_offset = false;

    for delivery in demo::native_example::DELIVERIES {
        let raw: Value = serde_json::from_slice(delivery.event).unwrap();
        assert_eq!(raw["apiVersion"], "events.k8s.io/v1");
        assert_eq!(raw["kind"], "Event");
        let note = raw["note"].as_str().unwrap();
        assert!(!note.is_empty());
        notes.push(note.to_string());
        let event_time = raw["eventTime"].as_str().unwrap();
        if event_time.contains('+') {
            saw_positive_offset = true;
        }
        if event_time.ends_with("-03:30") {
            saw_negative_offset = true;
        }
        if raw["series"]["lastObservedTime"]
            .as_str()
            .is_some_and(|last| last.contains('+'))
        {
            saw_series_offset = true;
        }
    }
    assert!(saw_positive_offset);
    assert!(saw_negative_offset);
    assert!(saw_series_offset);

    let cli_bytes = run_cli(&["--enable", "--native-example"]);
    let text = std::str::from_utf8(&cli_bytes).unwrap();
    for note in &notes {
        assert!(!text.contains(note));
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
        "causal",
        "explanation",
    ] {
        assert!(!text.contains(forbidden), "unexpected token: {forbidden}");
    }

    let (root, mut pool, _) = setup();
    let capture = demo::native_example::import().unwrap();
    let live = capture.read(OWNER, grant(), &pool, full(), MAX).unwrap();
    assert_eq!(live, cli_bytes);
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    drop(capture);
    let reopened = open(root.path()).unwrap();
    let restored = demo::native_example::import().unwrap();
    assert_eq!(
        restored
            .read(OWNER, grant(), &reopened, full(), MAX)
            .unwrap(),
        cli_bytes
    );
}

#[test]
fn native_example_cli_is_opt_in_and_rejects_bad_args_without_prefix() {
    for bad in [
        &["--native-example"][..],
        &["--native-example", "8", "42"][..],
        &["--native-example", "--enable"][..],
        &["--enable", "--native-example", "8"][..],
        &["--enable", "--native-example", "8", "42", "extra"][..],
        &["--enable", "--native-example", "42", "8"][..],
        &["--enable", "--native-example", "0", "42"][..],
        &["--enable", "--unknown"][..],
    ] {
        let owned: Vec<String> = bad.iter().copied().map(String::from).collect();
        let mut out = Vec::new();
        assert!(demo::run(&owned, &mut out).is_err(), "{bad:?}");
        assert!(out.is_empty(), "{bad:?}");
    }
}
