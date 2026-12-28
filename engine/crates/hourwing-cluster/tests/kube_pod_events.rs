// SPDX-License-Identifier: Apache-2.0
//! Exercise the example itself, including snapshot and Watch indexes, timeline,
//! real local WAL and a reopened PersistentTabletPool. No external inputs.

#![forbid(unsafe_code)]

#[path = "kube_pod_events/by_uid.rs"]
mod by_uid;
#[path = "kube_pod_events/by_uids.rs"]
mod by_uids;
#[path = "../examples/kube_pod_events/main.rs"]
pub mod demo;
#[path = "kube_pod_events/native.rs"]
mod native;
#[path = "kube_pod_events/native_example.rs"]
mod native_example;
#[path = "kube_pod_events/select_uids.rs"]
mod select_uids;
#[path = "kube_pod_events/watch.rs"]
mod watch;
#[path = "kube_pod_events/watch_example.rs"]
mod watch_example;

use demo::events::{pods, Budget, Capture, MAX_EVENT_BYTES, MAX_NOTICES};
use demo::{grant, open, replay, submit, Pool, EVENTS, OWNER, PODS, SOURCE, TABLET};
use hourwing_cluster::entity_context::{ContextError, Limit};
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CanonicalLabel, Epoch, OriginSeq, ScopeId, SeriesId, SimStepEngine, SlotId, TabletId,
    TabletStorageEngine, TimeRange,
};
use serde_json::{json, Value};
use std::time::Duration;

const MAX: Budget = Budget::MAX;

fn setup() -> (tempfile::TempDir, Pool, SeriesId) {
    let root = tempfile::tempdir().unwrap();
    let mut pool = open(root.path()).unwrap();
    let id = replay(&mut pool).unwrap();
    (root, pool, id)
}

fn full() -> TimeRange {
    grant().timeline.window
}

fn stamp(ns: i64, precision: u32) -> Value {
    json!({"unix_ns": ns, "precision_ns": precision})
}

fn notice(uid: &str, pod: &str, ns: i64) -> Value {
    let mut notices: Vec<Value> = serde_json::from_slice(EVENTS).unwrap();
    let mut n = notices.remove(0);
    n["event"]["metadata"]["uid"] = json!(uid);
    n["event"]["regarding"]["uid"] = json!(pod);
    n["event"]["eventTime"] = stamp(ns, 1_000);
    n["observed"] = stamp(70_123_456, 1);
    n
}

fn load(notices: &[Value]) -> Result<Capture<'static>, ContextError> {
    Capture::import(OWNER, SOURCE, PODS, &serde_json::to_vec(notices).unwrap())
}

fn read(capture: &Capture<'_>, pool: &Pool) -> Value {
    let data = capture.read(OWNER, grant(), pool, full(), MAX).unwrap();
    serde_json::from_slice(&data).unwrap()
}

fn event<'a>(answer: &'a Value, uid: &str) -> &'a Value {
    answer["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["event_uid"] == uid)
        .unwrap()
}

fn status<'a>(answer: &'a Value, uid: &str) -> &'a str {
    event(answer, uid)["metric_evidence"]["status"]
        .as_str()
        .unwrap()
}

#[test]
fn late_delivery_and_replay_preserve_two_clocks_across_reuse_and_reopen() {
    let source = Capture::import(OWNER, SOURCE, PODS, EVENTS).unwrap();
    let (root, mut pool, id) = setup();
    let answer = read(&source, &pool);
    assert_eq!(answer["source_id"], SOURCE);
    assert_eq!(answer["watermark"], json!({"epoch":1,"committed_seq":1}));
    assert_eq!(answer["events"].as_array().unwrap().len(), 4);
    let old = event(&answer, "event-a");
    assert_eq!(old["pod_uid"], "pod-a");
    assert_eq!(old["event_time"], stamp(19_123_000, 1000));
    assert_eq!(old["clock_error_ns"], 500);
    assert_eq!(
        old["reports"],
        json!([{
            "observed": [stamp(35_000_100, 1), stamp(60_000_000, 1_000_000)],
            "series": null
        }])
    );
    assert_eq!(
        old["attributes"]["valid_ms"],
        json!({"min_ts":10,"max_ts":19})
    );
    assert_eq!(
        old["metric_evidence"],
        json!({
            "status":"same_millisecond","series_id":id,"timestamp_ms":19
        })
    );
    let new = event(&answer, "event-b");
    assert_eq!(new["pod_uid"], "pod-b");
    assert_eq!(new["event_time"], stamp(30_000_000, 1_000_000));
    assert_eq!(
        new["attributes"]["valid_ms"],
        json!({"min_ts":30,"max_ts":39})
    );
    assert_eq!(
        new["metric_evidence"],
        json!({
            "status":"same_millisecond","series_id":id,"timestamp_ms":30
        })
    );
    // There is a committed sample at 25, but no certified Pod there.
    assert_eq!(status(&answer, "event-gap"), "unknown_attributes");
    assert!(event(&answer, "event-gap")["attributes"].is_null());
    assert_eq!(status(&answer, "event-series"), "aggregate");
    let series = event(&answer, "event-series");
    assert_eq!(series["reports"][0]["series"]["count"], 4);
    assert_eq!(
        series["reports"][0]["series"]["lastObservedTime"],
        stamp(19_000_000, 1000)
    );
    assert!(series["attributes"].is_null());
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    drop(source);
    let restored = Capture::import(OWNER, SOURCE, PODS, EVENTS).unwrap();
    assert_eq!(answer, read(&restored, &open(root.path()).unwrap()));
}

#[test]
fn exact_bucket_uses_committed_winner_and_keeps_events_without_a_witness() {
    let source = load(&[
        notice("left", "pod-a", 10_000_000),
        notice("empty", "pod-a", 18_999_000),
        notice("right", "pod-a", 19_999_000),
        notice("end", "pod-a", 20_000_000),
        notice("old", "pod-a", 30_000_000),
        notice("future", "pod-b", 19_000_000),
        notice("gone", "pod-b", 40_000_000),
    ])
    .unwrap();
    let (root, mut pool, id) = setup();
    let before = read(&source, &pool);
    assert_eq!(status(&before, "left"), "same_millisecond");
    assert_eq!(status(&before, "empty"), "no_sample");
    assert_eq!(status(&before, "right"), "same_millisecond");
    for uid in ["end", "old", "future", "gone"] {
        assert_eq!(status(&before, uid), "unknown_attributes");
    }
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let seq = submit(&mut pool, vec![], &[(id, 18, 0.0), (id, 19, stale)]).unwrap();
    assert_eq!(read(&source, &pool), before);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    let after = read(&source, &pool);
    assert_eq!(after["watermark"]["committed_seq"], json!(seq));
    assert_eq!(status(&after, "empty"), "same_millisecond");
    assert_eq!(status(&after, "right"), "no_sample");
    assert!(!event(&after, "right")["attributes"].is_null());
    let mut missing = grant();
    missing.timeline.metric = "no_such_metric";
    let bytes = source.read(OWNER, missing, &pool, full(), MAX).unwrap();
    let answer: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status(&answer, "left"), "no_series");
    assert_eq!(status(&answer, "old"), "unknown_attributes");
    drop(pool);
    let reopened = open(root.path()).unwrap();
    assert_eq!(read(&source, &reopened), after);
    assert_eq!(
        source.read(OWNER, missing, &reopened, full(), MAX).unwrap(),
        bytes
    );
}

#[test]
fn precision_and_clock_error_cannot_bridge_a_gap_or_be_clipped_into_a_match() {
    let mut across = notice("across", "pod-a", 19_999_000);
    across["clock_error_ns"] = json!(1);
    let mut wide = notice("wide", "pod-a", 18_999_000);
    wide["clock_error_ns"] = json!(1);
    let mut prior = notice("prior", "pod-b", 30_000_000);
    prior["clock_error_ns"] = json!(1);
    let source = load(&[across, wide, prior]).unwrap();
    let (_root, pool, _) = setup();
    let answer = read(&source, &pool);
    assert_eq!(status(&answer, "across"), "unknown_attributes");
    assert_eq!(
        event(&answer, "across")["possible_ms"],
        json!({"min_ts":19,"max_ts":20})
    );
    assert_eq!(status(&answer, "prior"), "unknown_attributes");
    assert_eq!(status(&answer, "wide"), "uncertain_time");
    assert!(!event(&answer, "wide")["attributes"].is_null());
    assert!(answer["watermark"].is_null());

    let narrow = TimeRange::half_open(19, 20).unwrap();
    let bytes = source.read(OWNER, grant(), &pool, narrow, MAX).unwrap();
    let partial: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status(&partial, "wide"), "partial_window");
    assert_eq!(status(&partial, "across"), "partial_window");
    let mut restricted = grant();
    restricted.timeline.window = narrow;
    assert_eq!(
        source.read(OWNER, restricted, &pool, narrow, MAX),
        Err(ContextError::Forbidden)
    );
}

#[test]
fn multiple_versions_do_not_turn_a_summary_into_a_sequence_or_reveal_notes() {
    let mut first = notice("one", "pod-a", 10_000_000);
    first["event"]["metadata"]["resourceVersion"] = json!("z-secret");
    first["event"]["metadata"]["annotations"] = json!({"hidden":"private data"});
    first["event"]["note"] = json!("private data");
    first["event"]["reason"] = json!("private data");
    let mut update = first.clone();
    update["event"]["metadata"]["resourceVersion"] = json!("a-secret");
    update["event"]["series"] = json!({"count":9,"lastObservedTime":stamp(19_000_000, 1000)});
    let source = load(&[update.clone(), first.clone(), update.clone()]).unwrap();
    let (_root, pool, _) = setup();
    let answer = read(&source, &pool);
    assert_eq!(answer["events"].as_array().unwrap().len(), 1);
    assert_eq!(status(&answer, "one"), "aggregate");
    let row = event(&answer, "one");
    assert_eq!(row["reason"], "Other");
    assert_eq!(row["reports"].as_array().unwrap().len(), 2);
    assert_eq!(row["reports"][0]["observed"].as_array().unwrap().len(), 2);
    assert_eq!(row["reports"][0]["series"]["count"], 9);
    for text in ["private", "secret", "checkout-pod", "192.0.2.", "node-a"] {
        assert!(!answer.to_string().contains(text));
    }

    let mut conflict = update.clone();
    conflict["event"]["series"]["count"] = json!(10);
    assert_eq!(
        load(&[conflict, update.clone()]).err(),
        Some(ContextError::ConflictingHistory)
    );
    first["event"]["regarding"]["uid"] = json!("pod-b");
    assert_eq!(
        load(&[first, update]).err(),
        Some(ContextError::ConflictingHistory)
    );
}

#[test]
fn late_snapshot_correction_recomputes_attributes_without_rewriting_the_event() {
    let (_root, pool, _) = setup();
    let n = notice("correction", "pod-a", 19_000_000);
    let data = serde_json::to_vec(&[n]).unwrap();
    let mut shots: Value = serde_json::from_slice(PODS).unwrap();
    for i in [0usize, 1] {
        shots[i]["objects"][0]["status"]["phase"] = json!("Running");
    }
    let project = |shots: &Value| {
        let source =
            Capture::import(OWNER, SOURCE, &serde_json::to_vec(shots).unwrap(), &data).unwrap();
        read(&source, &pool)
    };
    let known = project(&shots);
    let before = event(&known, "correction");
    assert_eq!(before["attributes"]["phase"], "Running");
    assert_eq!(status(&known, "correction"), "same_millisecond");
    shots[1]["objects"][0]["metadata"]["resourceVersion"] = json!("a-previously-unseen");
    shots[1]["objects"][0]["status"]["phase"] = json!("Failed");
    let corrected = project(&shots);
    assert_eq!(status(&corrected, "correction"), "unknown_attributes");
    assert_eq!(
        before["event_time"],
        event(&corrected, "correction")["event_time"]
    );
    assert_eq!(
        before["reports"],
        event(&corrected, "correction")["reports"]
    );
}

#[test]
fn import_requires_a_trusted_issuer_and_an_actual_occurrence_clock() {
    let n = notice("check", "pod-a", 19_000_000);
    for (path, value) in [
        ("/source_id", json!(8)),
        ("/scope", json!(3)),
        ("/cluster", json!("west")),
        ("/event/metadata/namespace", json!("dev")),
        ("/event/regarding/namespace", json!("dev")),
    ] {
        let mut other = n.clone();
        *other.pointer_mut(path).unwrap() = value;
        assert_eq!(
            load(&[n.clone(), other]).err(),
            Some(ContextError::Forbidden)
        );
    }
    let mut shots: Value = serde_json::from_slice(PODS).unwrap();
    shots[0]["scope"] = json!(3);
    assert_eq!(
        Capture::import(OWNER, SOURCE, &serde_json::to_vec(&shots).unwrap(), EVENTS).err(),
        Some(ContextError::Forbidden)
    );
    assert_eq!(
        Capture::import(OWNER, 0, PODS, EVENTS).err(),
        Some(ContextError::Forbidden)
    );
    for (path, value) in [
        ("/event/apiVersion", json!("v1")),
        ("/event/regarding/kind", json!("Node")),
        ("/event/regarding/uid", json!("")),
        ("/event/metadata/uid", json!("pod-a")),
        ("/event/metadata/resourceVersion", json!(" ")),
        ("/event/eventTime", Value::Null),
        ("/event/eventTime", stamp(19_000_001, 1000)),
        ("/event/eventTime", stamp(19_000_000, 1)),
        ("/event/eventTime", stamp(19_000_000, 0)),
        ("/observed", stamp(18_000_000, 1000)),
        ("/clock_error_ns", json!(-1)),
    ] {
        let mut bad = n.clone();
        *bad.pointer_mut(path).unwrap() = value;
        assert_eq!(
            load(&[bad]).err(),
            Some(ContextError::InvalidInput),
            "{path}"
        );
    }
    let mut missing = n.clone();
    missing["event"]
        .as_object_mut()
        .unwrap()
        .remove("eventTime");
    assert_eq!(load(&[missing]).err(), Some(ContextError::InvalidInput));
    for (count, end) in [(1, 20_000_000), (2, 18_000_000)] {
        let mut bad = n.clone();
        bad["event"]["series"] = json!({"count":count,"lastObservedTime":stamp(end, 1000)});
        assert_eq!(load(&[bad]).err(), Some(ContextError::InvalidInput));
    }
}

#[test]
fn current_grant_checks_unresolved_events_as_well_as_visible_points() {
    let (_root, pool, _) = setup();
    let source = Capture::import(OWNER, SOURCE, PODS, EVENTS).unwrap();
    for caller in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            namespace: "dev",
            ..OWNER
        },
    ] {
        assert_eq!(
            source.read(caller, grant(), &pool, full(), MAX),
            Err(ContextError::Forbidden)
        );
        let mut other = grant();
        other.timeline.owner = caller;
        assert_eq!(
            source.read(OWNER, other, &pool, full(), MAX),
            Err(ContextError::Forbidden)
        );
    }
    let mut denied = grant();
    denied.source_id += 1;
    assert_eq!(
        source.read(OWNER, denied, &pool, full(), MAX),
        Err(ContextError::Forbidden)
    );
    let mut revoked = grant();
    revoked.timeline.allowed_pods = &[];
    assert_eq!(
        source.read(OWNER, revoked, &pool, full(), MAX),
        Err(ContextError::Forbidden)
    );
    revoked.timeline.allowed_pods = &["pod-b"];
    for window in [
        full(),
        TimeRange::half_open(25, 26).unwrap(),
        TimeRange::half_open(10, 11).unwrap(),
    ] {
        assert_eq!(
            source.read(OWNER, revoked, &pool, window, MAX),
            Err(ContextError::Forbidden)
        );
    }
    assert!(source
        .read(
            OWNER,
            revoked,
            &pool,
            TimeRange::half_open(30, 31).unwrap(),
            MAX
        )
        .is_ok());
    assert_eq!(
        source.read(
            OWNER,
            grant(),
            &pool,
            TimeRange::half_open(7, 42).unwrap(),
            MAX
        ),
        Err(ContextError::Forbidden)
    );
    let mut unavailable = grant();
    unavailable.timeline.tablet = TabletId(99);
    assert_eq!(
        source.read(OWNER, unavailable, &pool, full(), MAX),
        Err(ContextError::Unavailable)
    );
    let mut bad_name = notice("mismatch", "pod-a", 19_000_000);
    bad_name["event"]["regarding"]["name"] = json!("other");
    let conflict = load(&[bad_name]).unwrap();
    assert_eq!(
        conflict.read(OWNER, grant(), &pool, full(), MAX),
        Err(ContextError::ConflictingHistory)
    );
}

#[test]
fn foreign_metric_and_contradictory_uid_never_become_evidence() {
    let (_root, mut pool, _) = setup();
    let source = load(&[notice("isolated", "pod-a", 17_000_000)]).unwrap();
    for (scope, uid_key) in [
        (ScopeId(3), "pod_uid"),
        (OWNER.scope, "pod_uid"),
        (OWNER.scope, "k8s_pod_uid"),
    ] {
        let mut labels = [
            ("__name__", "http_requests_total"),
            ("cluster", "east"),
            ("instance", "192.0.2.8:8080"),
            ("namespace", "prod"),
            ("pod", "checkout-pod"),
            (
                uid_key,
                if scope == OWNER.scope {
                    "pod-b"
                } else {
                    "pod-a"
                },
            ),
        ];
        labels.sort_unstable();
        let labels = labels
            .into_iter()
            .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
            .collect();
        let (def, _) = pool
            .allocate_series(TABLET, scope, SlotId(1), labels, OriginSeq::ZERO)
            .unwrap();
        let id = def.series_id;
        let seq = submit(&mut pool, vec![def], &[(id, 17, 99.0)]).unwrap();
        pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
            .unwrap();
        if uid_key == "k8s_pod_uid" {
            assert_eq!(
                source.read(OWNER, grant(), &pool, full(), MAX),
                Err(ContextError::ConflictingHistory)
            );
        } else {
            assert_eq!(status(&read(&source, &pool), "isolated"), "no_sample");
        }
    }
}

#[test]
fn budget_covers_replays_combined_input_all_lookups_and_complete_json() {
    let n = notice("repeat", "pod-a", 19_000_000);
    assert_eq!(
        load(&vec![n.clone(); MAX_NOTICES + 1]).err(),
        Some(ContextError::Budget(Limit::Fanout))
    );
    assert_eq!(
        Capture::import(OWNER, SOURCE, PODS, &vec![b' '; MAX_EVENT_BYTES + 1]).err(),
        Some(ContextError::Budget(Limit::InputBytes))
    );
    assert_eq!(
        Capture::import(OWNER, SOURCE, &vec![b' '; pods::MAX_INPUT_BYTES], b"[]").err(),
        Some(ContextError::Budget(Limit::InputBytes))
    );
    let source = load(&[n.clone(), n, notice("different", "pod-b", 30_000_000)]).unwrap();
    check_two_event_budget(&source);
}

fn check_two_event_budget(source: &Capture<'_>) {
    let (_root, pool, _) = setup();
    assert_two_group_limits(|b| source.read(OWNER, grant(), &pool, full(), b));
}

fn assert_two_group_limits(check: impl Fn(Budget) -> Result<Vec<u8>, ContextError>) {
    let full_bytes = check(MAX).unwrap();
    let len = full_bytes.len();
    assert_eq!(full_bytes.last(), Some(&b'\n'));
    assert_eq!(
        check(Budget {
            max_calls: 14,
            max_samples: 2,
            max_output_bytes: len,
            ..MAX
        })
        .unwrap(),
        full_bytes
    );
    for (budget, limit) in [
        (
            Budget {
                max_calls: 13,
                ..MAX
            },
            Limit::Fanout,
        ),
        (
            Budget {
                max_samples: 1,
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
                max_output_bytes: len - 1,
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
        assert_eq!(check(budget), Err(ContextError::Budget(limit)));
    }
}

#[test]
fn cli_is_opt_in_and_does_not_select_by_receipt_time() {
    let mut out = Vec::new();
    assert!(demo::run(&[], &mut out).is_err());
    assert!(demo::run(&["--enable".into(), "0".into(), "42".into()], &mut out).is_err());
    assert!(out.is_empty());
    for (from, until, count) in [(30, 31, 1), (35, 36, 0)] {
        out.clear();
        demo::run(
            &["--enable".into(), from.to_string(), until.to_string()],
            &mut out,
        )
        .unwrap();
        let result: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(result["events"].as_array().unwrap().len(), count);
        if count == 1 {
            assert_eq!(status(&result, "event-b"), "same_millisecond");
            assert_eq!(
                event(&result, "event-b")["attributes"]["valid_ms"],
                result["window_ms"]
            );
        }
    }
}
