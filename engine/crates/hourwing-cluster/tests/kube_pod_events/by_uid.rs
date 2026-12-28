// SPDX-License-Identifier: Apache-2.0
//! Exact Pod selection on the same captures and committed tablet as full reads.

use super::demo::events::PodInput;
use super::*;

#[test]
fn selected_groups_match_full_read_across_replacement_replay_and_gaps() {
    let (_root, pool, _) = setup();
    let watch = include_bytes!("../../examples/kube_entity_watch/capture.json");
    let mut allowed = grant();
    allowed.timeline.allowed_pods = &["pod-a"];
    for (pods, projected) in [
        (
            PodInput::Snapshots(PODS),
            Capture::import(OWNER, SOURCE, PODS, EVENTS),
        ),
        (
            PodInput::Watch(watch),
            Capture::import_watch(OWNER, SOURCE, watch, EVENTS),
        ),
    ] {
        let source = projected.unwrap();
        let native =
            Capture::import_native(OWNER, SOURCE, pods, demo::native_example::DELIVERIES).unwrap();
        assert_eq!(
            source.read(OWNER, allowed, &pool, full(), MAX),
            Err(ContextError::Forbidden)
        );
        let bytes = source
            .read_by_pod_uid(OWNER, allowed, &pool, "pod-a", full(), MAX)
            .unwrap();
        assert_eq!(
            native
                .read_by_pod_uid(OWNER, grant(), &pool, "pod-a", full(), MAX)
                .unwrap(),
            bytes
        );
        let mut expected = read(&source, &pool);
        expected["events"]
            .as_array_mut()
            .unwrap()
            .retain(|row| row["pod_uid"] == "pod-a");
        let report: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(report, expected);
        let late = event(&report, "event-a");
        assert_eq!(late["metric_evidence"]["timestamp_ms"], 19);
        assert_eq!(late["reports"][0]["observed"].as_array().unwrap().len(), 2);
        assert_eq!(status(&report, "event-gap"), "unknown_attributes");
        assert_eq!(status(&report, "event-series"), "aggregate");
    }
}

#[test]
fn current_grant_is_required_even_for_no_match_and_zero_lookup_budget() {
    let (_root, pool, _) = setup();
    let source = Capture::import(OWNER, SOURCE, PODS, EVENTS).unwrap();
    let budget = Budget {
        max_calls: 0,
        max_query_bytes: 0,
        max_samples: 0,
        ..MAX
    };
    let only_b = TimeRange::half_open(30, 31).unwrap();
    let mut access = grant();
    access.timeline.allowed_pods = &["pod-a"];
    let bytes = source
        .read_by_pod_uid(OWNER, access, &pool, "pod-a", only_b, budget)
        .unwrap();
    let empty: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(empty["events"], json!([]));
    assert_eq!(empty["watermark"], Value::Null);

    access.timeline.allowed_pods = &["pod-b"];
    let other = EntityScope {
        namespace: "dev",
        ..OWNER
    };
    let mut foreign = grant();
    foreign.source_id += 1;
    for (caller, policy, uid, window) in [
        (OWNER, access, "pod-a", full()),
        (OWNER, access, "pod-a", only_b),
        (OWNER, grant(), "pod-absent", full()),
        (other, grant(), "pod-a", only_b),
        (OWNER, foreign, "pod-a", only_b),
    ] {
        assert_eq!(
            source.read_by_pod_uid(caller, policy, &pool, uid, window, budget),
            Err(ContextError::Forbidden)
        );
    }
}

#[test]
fn overlap_keeps_the_whole_envelope_and_never_borrows_the_new_generation() {
    let (_root, pool, _) = setup();
    let mut across = notice("across", "pod-a", 19_999_000);
    across["clock_error_ns"] = json!(1);
    let source = load(&[
        across,
        notice("expired", "pod-a", 30_000_000),
        notice("replacement", "pod-b", 30_000_000),
    ])
    .unwrap();
    let select =
        |policy, window| source.read_by_pod_uid(OWNER, policy, &pool, "pod-a", window, MAX);
    let report: Value = serde_json::from_slice(&select(grant(), full()).unwrap()).unwrap();
    assert_eq!(status(&report, "expired"), "unknown_attributes");
    assert_eq!(status(&report, "across"), "unknown_attributes");
    assert_eq!(report["watermark"], Value::Null);

    let edge = TimeRange::half_open(20, 21).unwrap();
    let partial: Value = serde_json::from_slice(&select(grant(), edge).unwrap()).unwrap();
    assert_eq!(status(&partial, "across"), "partial_window");
    assert_eq!(
        event(&partial, "across")["possible_ms"],
        json!({"min_ts":19, "max_ts":20})
    );
    let mut restricted = grant();
    restricted.timeline.window = edge;
    assert_eq!(select(restricted, edge), Err(ContextError::Forbidden));
}

#[test]
fn only_selected_groups_consume_the_total_budget_and_read_committed_points() {
    let (_root, mut pool, id) = setup();
    let mut peer = notice("bad-neighbor", "pod-b", 30_000_000);
    peer["event"]["regarding"]["name"] = json!("other");
    let replay = notice("twice", "pod-a", 19_000_000);
    let source = load(&[
        peer,
        replay.clone(),
        replay,
        notice("pending", "pod-a", 18_000_000),
    ])
    .unwrap();
    assert_eq!(
        source.read(OWNER, grant(), &pool, full(), MAX),
        Err(ContextError::ConflictingHistory)
    );
    let select = |pool: &Pool, b| source.read_by_pod_uid(OWNER, grant(), pool, "pod-a", full(), b);
    let before = select(&pool, MAX).unwrap();
    let seq = submit(&mut pool, vec![], &[(id, 18, 1.0)]).unwrap();
    assert_eq!(select(&pool, MAX).unwrap(), before);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    let report: Value = serde_json::from_slice(&select(&pool, MAX).unwrap()).unwrap();
    assert_eq!(report["watermark"]["committed_seq"], json!(seq));
    assert_eq!(status(&report, "pending"), "same_millisecond");
    assert_two_group_limits(|b| select(&pool, b));
}

#[test]
fn cli_uses_the_fixed_grant_for_projected_and_native_events() {
    let run = |args: &[&str], out: &mut Vec<u8>| {
        let args: Vec<_> = args.iter().copied().map(String::from).collect();
        demo::run(&args, out)
    };
    let mut projected = Vec::new();
    run(&["--enable", "--pod-uid", "pod-b"], &mut projected).unwrap();
    let mut native = Vec::new();
    let flags = [
        "--enable",
        "--native-example",
        "--pod-uid",
        "pod-b",
        "8",
        "42",
    ];
    run(&flags, &mut native).unwrap();
    assert_eq!(native, projected);
    let report: Value = serde_json::from_slice(&native).unwrap();
    assert_eq!(report["events"].as_array().unwrap().len(), 1);
    assert_eq!(status(&report, "event-b"), "same_millisecond");
    let text = std::str::from_utf8(&native).unwrap();
    for token in ["private-note", "pod-a", "event-a"] {
        assert!(!text.contains(token));
    }
    for bad in [
        &["--enable", "--pod-uid"][..],
        &["--enable", "--pod-uid", "pod-a", "--pod-uid", "pod-b"],
        &["--enable", "--pod-uid", "checkout-pod"],
        &["--enable", "--pod-uid", "pod-c", "35", "36"],
    ] {
        let mut out = Vec::new();
        assert!(run(bad, &mut out).is_err());
        assert!(out.is_empty());
    }
}
