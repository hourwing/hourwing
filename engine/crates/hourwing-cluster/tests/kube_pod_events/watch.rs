// SPDX-License-Identifier: Apache-2.0
//! Replay the native LIST/WATCH fixture against the example's local tablet.

#[path = "watch/native.rs"]
mod native;

use super::demo::events::pod_watch;
use super::*;

const WATCH: &[u8] = include_bytes!("../../examples/kube_entity_watch/capture.json");

fn segment() -> Value {
    let [segment]: [Value; 1] = serde_json::from_slice(WATCH).unwrap();
    segment
}

fn cut(end: i64) -> Value {
    json!({"continuous":true, "through_ms":end, "observed_ms":end + 1, "events":[]})
}

fn import(watch: &[u8], notices: &[Value]) -> Result<Capture<'static>, ContextError> {
    Capture::import_watch(OWNER, SOURCE, watch, &serde_json::to_vec(notices).unwrap())
}

#[test]
fn late_replays_keep_the_original_uid_after_name_and_socket_reuse_and_reopen() {
    let source = Capture::import_watch(OWNER, SOURCE, WATCH, EVENTS).unwrap();
    let (root, mut pool, id) = setup();
    let answer = read(&source, &pool);
    assert_eq!(answer["watermark"], json!({"epoch":1,"committed_seq":1}));
    assert_eq!(answer["events"].as_array().unwrap().len(), 4);
    let old = event(&answer, "event-a");
    assert_eq!(old["event_time"], stamp(19_123_000, 1_000));
    assert_eq!(
        old["reports"],
        json!([{"series":null, "observed":[stamp(35_000_100, 1), stamp(60_000_000, 1_000_000)]}])
    );
    // Even the label-only revision before 16 rules out the earlier path.
    for (uid, pod, start, end, ms) in [
        ("event-a", "pod-a", 16, 19, 19),
        ("event-b", "pod-b", 30, 39, 30),
    ] {
        let row = event(&answer, uid);
        assert_eq!(row["pod_uid"], pod);
        assert_eq!(
            row["attributes"],
            json!({"valid_ms":{"min_ts":start,"max_ts":end}, "phase":"Running"})
        );
        assert_eq!(
            row["metric_evidence"],
            json!({"status":"same_millisecond","series_id":id,"timestamp_ms":ms})
        );
    }
    assert_eq!(status(&answer, "event-gap"), "unknown_attributes");
    assert_eq!(status(&answer, "event-series"), "aggregate");
    let receipt = TimeRange::half_open(35, 36).unwrap();
    let bytes = source.read(OWNER, grant(), &pool, receipt, MAX).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["events"],
        json!([])
    );

    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    drop(source);
    let restored = Capture::import_watch(OWNER, SOURCE, WATCH, EVENTS).unwrap();
    assert_eq!(read(&restored, &open(root.path()).unwrap()), answer);
}

#[test]
fn version_gaps_and_wrong_generations_differ_from_missing_phase_series_or_sample() {
    let notices = [
        notice("changed", "pod-a", 10_000_000),
        notice("empty", "pod-a", 18_000_000),
        notice("old", "pod-a", 19_000_000),
        notice("future", "pod-b", 19_000_000),
        notice("stale", "pod-a", 30_000_000),
        notice("new", "pod-b", 30_000_000),
        notice("end", "pod-b", 40_000_000),
    ];
    let (_root, pool, _) = setup();
    let source = import(WATCH, &notices).unwrap();
    let answer = read(&source, &pool);
    for uid in ["changed", "future", "stale", "end"] {
        assert_eq!(status(&answer, uid), "unknown_attributes");
        assert!(event(&answer, uid)["attributes"].is_null());
    }
    assert_eq!(status(&answer, "empty"), "no_sample");
    assert_eq!(event(&answer, "empty")["attributes"]["phase"], "Running");
    let mut missing = grant();
    missing.timeline.metric = "missing_metric";
    let bytes = source.read(OWNER, missing, &pool, full(), MAX).unwrap();
    let answer: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status(&answer, "old"), "no_series");
    assert_eq!(status(&answer, "stale"), "unknown_attributes");

    // The preceding LIST has phase Running. Never copy it to a newer version.
    let mut s = segment();
    s["watch"][0]["events"][0]["object"]["status"]
        .as_object_mut()
        .unwrap()
        .remove("phase");
    let source = import(&serde_json::to_vec(&[s]).unwrap(), &notices).unwrap();
    let answer = read(&source, &pool);
    assert_eq!(status(&answer, "old"), "same_millisecond");
    assert_eq!(
        event(&answer, "old")["attributes"],
        json!({"valid_ms":{"min_ts":16,"max_ts":19}, "phase":null})
    );
    assert_eq!(event(&answer, "new")["attributes"]["phase"], "Running");
}

#[test]
fn broken_stream_ignores_later_cuts_and_needs_new_list_and_binding() {
    let (_root, pool, _) = setup();
    let times = [19_i64, 20, 25, 30, 39, 40];
    let mut notices: Vec<_> = times
        .into_iter()
        .map(|ms| notice(&ms.to_string(), "pod-a", ms * 1_000_000))
        .collect();
    // Both ends (19 and 31) resolve to the same UID and revision after a
    // relist. The entire clock envelope must fit one uninterrupted interval.
    let mut spanning = notice("spanning", "pod-a", 25_000_000);
    spanning["clock_error_ns"] = json!(6_000_000);
    notices.push(spanning);
    let project = |segments: &[Value]| {
        let source = import(&serde_json::to_vec(segments).unwrap(), &notices).unwrap();
        read(&source, &pool)
    };
    let mut first = segment();
    first["watch"] = json!([cut(41)]);
    let continuous = project(std::slice::from_ref(&first));
    for ms in times {
        assert_eq!(status(&continuous, &ms.to_string()), "same_millisecond");
    }
    assert_eq!(status(&continuous, "spanning"), "uncertain_time");

    let mut fresh = segment();
    fresh["requested_ms"] = json!(29);
    fresh["observed_ms"] = json!(30);
    fresh["watch"] = json!([cut(40)]);
    let mut disconnected = cut(23);
    disconnected["continuous"] = json!(false);
    let mut expired = cut(23);
    expired["events"] = json!([{"type":"ERROR","object":{"kind":"Status","code":410}}]);
    for failure in [disconnected, expired] {
        // The apparently healthy cut at 27 cannot restore the sample at 25.
        first["watch"] = json!([cut(20), failure, cut(27)]);
        let mut pair = [first.clone(), fresh.clone()];
        let answer = project(&pair);
        for uid in ["19", "30", "39"] {
            assert_eq!(status(&answer, uid), "same_millisecond");
        }
        for uid in ["20", "25", "40", "spanning"] {
            assert_eq!(status(&answer, uid), "unknown_attributes");
            assert!(event(&answer, uid)["attributes"].is_null());
        }
        pair[1]["confirmed_bindings"] = json!([]);
        let unbound = project(&pair);
        assert_eq!(status(&unbound, "19"), "same_millisecond");
        assert_eq!(status(&unbound, "30"), "unknown_attributes");
    }
}

#[test]
fn restored_phase_and_transient_ip_reuse_leave_a_gap_between_equal_states() {
    let (_root, pool, _) = setup();
    let notices = [
        notice("before", "pod-a", 19_000_000),
        notice("during", "pod-a", 25_000_000),
        notice("after", "pod-a", 30_000_000),
    ];
    let mut s = segment();
    let back = s["watch"][0]["events"][0].take();
    let mut away = back.clone();
    away["object"]["metadata"]["resourceVersion"] = json!("intermediate");
    away["object"]["status"]["phase"] = json!("Pending");
    let mut other = s["watch"][2]["events"][2]["object"].take();
    other["metadata"]["name"] = json!("another-pod");
    for changes in [
        json!([away, back]),
        json!([{"type":"ADDED","object":other}, {"type":"DELETED","object":other}]),
    ] {
        s["watch"] = json!([cut(20), cut(28), cut(40)]);
        s["watch"][1]["events"] = changes;
        let data = serde_json::to_vec(std::slice::from_ref(&s)).unwrap();
        let answer = read(&import(&data, &notices).unwrap(), &pool);
        for uid in ["before", "after"] {
            assert_eq!(status(&answer, uid), "same_millisecond");
            assert_eq!(event(&answer, uid)["attributes"]["phase"], "Running");
        }
        assert_eq!(status(&answer, "during"), "unknown_attributes");
        assert!(event(&answer, "during")["attributes"].is_null());
    }
}

#[test]
fn clock_envelopes_and_same_bucket_summaries_cannot_prove_an_exact_point() {
    let mut inside = notice("inside", "pod-a", 18_999_000);
    inside["clock_error_ns"] = json!(1);
    let mut across = notice("across", "pod-a", 19_999_000);
    across["clock_error_ns"] = json!(1);
    let first = notice("summary", "pod-a", 19_000_000);
    let mut update = first.clone();
    update["event"]["metadata"]["resourceVersion"] = json!("new-version");
    update["event"]["series"] = json!({"count":2, "lastObservedTime":stamp(19_010_000, 1_000)});
    let source = import(
        WATCH,
        &[inside, across, update.clone(), first, update.clone()],
    )
    .unwrap();
    let (_root, pool, _) = setup();
    let answer = read(&source, &pool);
    assert!(answer["watermark"].is_null());
    assert_eq!(status(&answer, "inside"), "uncertain_time");
    assert_eq!(event(&answer, "inside")["attributes"]["phase"], "Running");
    assert_eq!(status(&answer, "across"), "unknown_attributes");
    assert!(event(&answer, "across")["attributes"].is_null());
    assert_eq!(status(&answer, "summary"), "aggregate");
    let reports = &event(&answer, "summary")["reports"];
    assert_eq!(reports.as_array().unwrap().len(), 2);
    assert_eq!(reports[0]["observed"].as_array().unwrap().len(), 2);
    let narrow = TimeRange::half_open(19, 20).unwrap();
    let bytes = source.read(OWNER, grant(), &pool, narrow, MAX).unwrap();
    let partial: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status(&partial, "across"), "partial_window");
    let mut restricted = grant();
    restricted.timeline.window = narrow;
    assert_eq!(
        source.read(OWNER, restricted, &pool, narrow, MAX),
        Err(ContextError::Forbidden)
    );
    let mut conflict = update.clone();
    conflict["event"]["series"]["count"] = json!(3);
    assert_eq!(
        import(WATCH, &[update, conflict]).err(),
        Some(ContextError::ConflictingHistory)
    );
}

#[test]
fn reject_foreign_inputs_and_recheck_the_grant_even_for_an_expired_uid() {
    let mut foreign = segment();
    foreign["namespace"] = json!("dev");
    let data = serde_json::to_vec(&[foreign]).unwrap();
    for (source, watch) in [(SOURCE, data.as_slice()), (0, WATCH), (SOURCE + 1, WATCH)] {
        assert_eq!(
            Capture::import_watch(OWNER, source, watch, EVENTS).err(),
            Some(ContextError::Forbidden)
        );
    }
    // No fallback to snapshots or placement-only decoding on corrupt state.
    let mut bad = segment();
    bad["lists"][0]["items"][0]["status"]["phase"] = json!({"unknown":true});
    let data = serde_json::to_vec(&[bad]).unwrap();
    for invalid in [PODS, data.as_slice()] {
        assert_eq!(
            Capture::import_watch(OWNER, SOURCE, invalid, EVENTS).err(),
            Some(ContextError::InvalidInput)
        );
    }
    let source = import(
        WATCH,
        &[
            notice("live", "pod-b", 30_000_000),
            notice("stale", "pod-a", 30_000_000),
        ],
    )
    .unwrap();
    let (_root, pool, _) = setup();
    let answer = read(&source, &pool);
    assert_eq!(status(&answer, "live"), "same_millisecond");
    assert_eq!(status(&answer, "stale"), "unknown_attributes");
    let mut wrong = grant();
    wrong.source_id += 1;
    let mut revoked = grant();
    revoked.timeline.allowed_pods = &["pod-b"];
    for denied in [wrong, revoked] {
        assert_eq!(
            source.read(OWNER, denied, &pool, full(), MAX),
            Err(ContextError::Forbidden)
        );
    }
}

#[test]
fn combined_capture_and_read_limits_apply_before_returning_any_prefix() {
    let n = notice("repeat", "pod-a", 19_000_000);
    assert_eq!(
        import(WATCH, &vec![n.clone(); MAX_NOTICES + 1]).err(),
        Some(ContextError::Budget(Limit::Fanout))
    );
    assert_eq!(
        Capture::import_watch(OWNER, SOURCE, WATCH, &vec![b' '; MAX_EVENT_BYTES + 1]).err(),
        Some(ContextError::Budget(Limit::InputBytes))
    );
    let oversized = vec![b' '; pod_watch::MAX_INPUT_BYTES];
    assert_eq!(
        Capture::import_watch(OWNER, SOURCE, &oversized, b"[]").err(),
        Some(ContextError::Budget(Limit::InputBytes))
    );
    let source = import(WATCH, &[n.clone(), n, notice("other", "pod-b", 30_000_000)]).unwrap();
    check_two_event_budget(&source);
}
