// SPDX-License-Identifier: Apache-2.0
//! Exercise the offline adapter through ServiceHistory and the independent
//! snapshot importer's PodHistory, including the serialized CLI result.

#![forbid(unsafe_code)]

#[path = "kube_service_watch/availability.rs"]
mod availability;
#[path = "kube_service_watch/compare.rs"]
mod compare;
#[path = "../examples/kube_service_watch/main.rs"]
pub mod demo;
#[path = "kube_service_watch/pod_watch.rs"]
mod pod_watch;

use demo::import::history::{Budget, ServiceHistory};
use demo::import::{import_watch, Limits, Source, MAX_INPUT_BYTES};
use demo::{lookup, Query};
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use serde_json::{json, Value};

const CAPTURE: &[u8] = include_bytes!("../examples/kube_service_watch/capture.json");
const PODS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");
const SOURCE: Source<'static> = Source {
    issuer: "local",
    owner: EntityScope {
        scope: ScopeId(2),
        cluster: Some("east"),
        namespace: "prod",
    },
};
const VIP: &str = "10.96.0.42:80";
const BYTES: usize = 1 << 20;

fn capture() -> Vec<Value> {
    serde_json::from_slice(CAPTURE).unwrap()
}

fn first() -> Value {
    capture().remove(0)
}

fn query(from_ms: i64, until_ms: i64) -> Query {
    Query {
        vip: VIP.parse().unwrap(),
        from_ms,
        until_ms,
    }
}

fn load(input: &[Value], limits: Limits) -> Result<ServiceHistory<'static>, EntityError> {
    import_watch(SOURCE, &serde_json::to_vec(input).unwrap(), limits)
}

fn rows(input: &[Value], from: i64, until: i64) -> Value {
    let bytes = serde_json::to_vec(input).unwrap();
    let report = lookup(SOURCE, &bytes, PODS, query(from, until), BYTES).unwrap();
    let mut result: Value = serde_json::from_slice(&report).unwrap();
    result["segments"].take()
}

fn unknown(from: i64, until: i64) -> Value {
    json!({"from_ms":from, "until_ms":until, "status":"unknown"})
}

fn known(from: i64, until: i64, service: &str, slice: &str, pod: Option<&str>) -> Value {
    let backends = match pod {
        None => json!([]),
        Some(uid) => json!([{"pod":"checkout-pod", "pod_uid":uid, "instance":"192.0.2.8:8080"}]),
    };
    json!({
        "from_ms":from, "until_ms":until, "status":"known",
        "service":"checkout", "service_uid":service, "slice_uids":[slice],
        "inferred_via":"endpoint_slice", "backends":backends
    })
}

fn original(from: i64, until: i64) -> Value {
    known(from, until, "svc-a", "slice-a", Some("pod-a"))
}

fn cut(end: i64) -> Value {
    let stream = json!({"continuous":true, "through_ms":end, "observed_ms":end, "events":[]});
    json!({"services":stream, "endpoint_slices":stream})
}

fn object(segment: &Value, stream: &str) -> Value {
    let list = &segment[stream]["list"];
    let mut item = list["items"][0].clone();
    item["apiVersion"] = list["apiVersion"].clone();
    item["kind"] = json!(list["kind"].as_str().unwrap().strip_suffix("List").unwrap());
    item
}

fn event(kind: &str, object: &Value) -> Value {
    json!({"type":kind, "object":object})
}

fn args() -> Vec<String> {
    [
        "--enable",
        "local",
        "2",
        "east",
        "prod",
        VIP,
        "8",
        "42",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/kube_entity_history/snapshots.json"
        ),
    ]
    .map(String::from)
    .to_vec()
}

#[test]
fn offline_entry_reuses_the_address_across_generations_and_reports_empty_separately() {
    let mut out = Vec::new();
    demo::run(&args(), CAPTURE, &mut out).unwrap();
    let report: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(
        report,
        json!({
            "scope":2, "cluster":"east", "namespace":"prod", "vip":VIP, "protocol":"TCP",
            "segments":[
                unknown(8,10), original(10,20), unknown(20,30),
                known(30,33,"svc-b","slice-b",Some("pod-b")), unknown(33,37),
                known(37,40,"svc-b","slice-b",None), unknown(40,42)
            ]
        })
    );

    // A stale Pod reference with the very same IP and name cannot match.
    let mut stale = capture();
    stale[1]["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["targetRef"]["uid"] =
        json!("pod-a");
    assert_eq!(rows(&stale, 30, 33), json!([unknown(30, 33)]));
    let mut absent = first();
    absent["endpoint_slices"]["list"]["items"] = json!([]);
    assert_eq!(rows(&[absent], 10, 20), json!([unknown(10, 20)]));
}

#[test]
fn the_whole_inventory_needs_coverage_even_when_one_slice_would_resolve() {
    let mut s = first();
    let mut extra = object(&s, "endpoint_slices");
    extra["metadata"]["name"] = json!("checkout-2");
    extra["metadata"]["uid"] = json!("slice-extra");
    s["endpoint_slices"]["list"]["items"]
        .as_array_mut()
        .unwrap()
        .push(extra);
    let mut complete = original(10, 20);
    complete["slice_uids"] = json!(["slice-a", "slice-extra"]);
    assert_eq!(rows(std::slice::from_ref(&s), 10, 20), json!([complete]));

    let second = &mut s["endpoint_slices"]["list"]["items"][1]["endpoints"][0];
    second["addresses"] = json!(["192.0.2.9"]);
    second["targetRef"]["uid"] = json!("unseen");
    second["targetRef"]["name"] = json!("peer");
    assert_eq!(rows(&[s], 10, 20), json!([unknown(10, 20)]));
}

#[test]
fn every_change_loses_the_batch_even_when_the_same_inventory_returns() {
    for stream in ["services", "endpoint_slices"] {
        let mut s = first();
        let mut before = object(&s, stream);
        let mut changed = before.clone();
        if stream == "services" {
            changed["spec"]["ports"][0]["port"] = json!(81);
        } else {
            changed["endpoints"] = json!([]);
        }
        // Opaque versions descend lexically and collide across kinds.
        changed["metadata"]["resourceVersion"] = json!("b");
        before["metadata"]["resourceVersion"] = json!("a");
        let mut middle = cut(14);
        middle["services"]["observed_ms"] = json!(15);
        middle["endpoint_slices"]["observed_ms"] = json!(16);
        middle[stream]["events"] = json!([event("MODIFIED", &changed), event("MODIFIED", &before)]);
        let mut last = cut(19);
        last["endpoint_slices"]["through_ms"] = json!(18);
        s["watch"] = json!([cut(12), middle, last]);
        assert_eq!(
            rows(&[s], 10, 20),
            json!([
                original(10, 12),
                unknown(12, 16),
                original(16, 18),
                unknown(18, 20)
            ])
        );
    }

    // An extra Slice exists only between two cuts. Its DELETED event
    // carries the final live object verbatim.
    let mut s = first();
    let mut extra = object(&s, "endpoint_slices");
    extra["metadata"]["name"] = json!("checkout-extra");
    extra["metadata"]["uid"] = json!("transient");
    let mut middle = cut(16);
    middle["endpoint_slices"]["events"] = json!([event("ADDED", &extra), event("DELETED", &extra)]);
    s["watch"] = json!([cut(12), middle, cut(20)]);
    assert_eq!(
        rows(&[s], 10, 20),
        json!([original(10, 12), unknown(12, 16), original(16, 20)])
    );
}

#[test]
fn a_stale_slice_never_attaches_to_the_service_recreated_under_its_name() {
    let mut s = first();
    let old = object(&s, "services");
    let mut new = old.clone();
    new["metadata"]["uid"] = json!("svc-new");
    let mut replace = cut(13);
    replace["services"]["events"] = json!([event("DELETED", &old), event("ADDED", &new)]);
    let slice = object(&s, "endpoint_slices");
    let mut successor = slice.clone();
    successor["metadata"]["uid"] = json!("slice-new");
    successor["metadata"]["ownerReferences"][0]["uid"] = json!("svc-new");
    let mut repair = cut(16);
    repair["endpoint_slices"]["events"] =
        json!([event("DELETED", &slice), event("ADDED", &successor)]);
    s["watch"] = json!([cut(12), replace, cut(15), repair, cut(20)]);
    assert_eq!(
        rows(&[s], 10, 20),
        json!([
            original(10, 12),
            unknown(12, 16),
            known(16, 20, "svc-new", "slice-new", Some("pod-a"))
        ])
    );
}

#[test]
fn either_stream_can_break_progress_and_only_a_new_pair_of_lists_can_restart_it() {
    let mut fresh = first();
    fresh["requested_ms"] = json!(17);
    fresh["observed_ms"] = json!(18);
    fresh["watch"] = json!([cut(20)]);
    let expired = json!({"type":"ERROR","object":{
        "apiVersion":"v1", "kind":"Status", "code":410, "reason":"Expired", "message":"private"
    }});
    for stream in ["services", "endpoint_slices"] {
        for (field, value) in [
            ("continuous", json!(false)),
            ("continuous", Value::Null),
            ("through_ms", Value::Null),
            ("through_ms", json!(11)),
            ("observed_ms", Value::Null),
            ("observed_ms", json!(12)),
            ("events", json!([expired])),
        ] {
            let mut s = first();
            let mut gap = cut(14);
            gap[stream][field] = value;
            s["watch"] = json!([cut(11), gap, cut(16)]);
            assert_eq!(
                rows(&[s, fresh.clone()], 10, 20),
                json!([original(10, 11), unknown(11, 18), original(18, 20)]),
                "{stream} {field}"
            );
        }
        let mut missing = first();
        let mut gap = cut(14);
        gap.as_object_mut().unwrap().remove(stream);
        missing["watch"] = json!([cut(11), gap, cut(16)]);
        assert_eq!(
            rows(&[missing], 10, 20),
            json!([original(10, 11), unknown(11, 20)])
        );
    }
}

#[test]
fn identical_lists_and_bookmarks_cannot_prove_wall_clock_coverage() {
    let mut left = first();
    let mut right = left.clone();
    left["watch"] = json!([]);
    right["requested_ms"] = json!(14);
    right["observed_ms"] = json!(15);
    right["watch"] = json!([]);
    assert_eq!(rows(&[left, right], 10, 20), json!([unknown(10, 20)]));

    let mut s = first();
    s["watch"][0]["services"]
        .as_object_mut()
        .unwrap()
        .remove("through_ms");
    assert_eq!(rows(&[s], 10, 20), json!([unknown(10, 20)]));
}

#[test]
fn replayed_events_or_an_impossible_uid_transition_stop_continuity() {
    let s = first();
    let old = object(&s, "services");
    let mut wrong = old.clone();
    wrong["metadata"]["uid"] = json!("unknown");
    let mut changed = old.clone();
    changed["metadata"]["resourceVersion"] = json!("a");
    for events in [
        json!([event("ADDED", &old)]),
        json!([event("MODIFIED", &wrong)]),
        json!([event("DELETED", &wrong)]),
        json!([event("MODIFIED", &changed), event("MODIFIED", &old)]),
        json!([event("DELETED", &old), event("ADDED", &changed)]),
    ] {
        let mut broken = s.clone();
        let mut middle = cut(16);
        middle["services"]["events"] = events;
        broken["watch"] = json!([cut(12), middle, cut(20)]);
        assert_eq!(
            rows(&[broken], 10, 20),
            json!([original(10, 12), unknown(12, 20)])
        );
    }

    let mut repeated = first();
    repeated["requested_ms"] = json!(25);
    repeated["observed_ms"] = json!(26);
    repeated["watch"] = json!([]);
    repeated["services"]["list"]["items"][0]["spec"]["ports"][0]["port"] = json!(81);
    assert!(matches!(
        load(&[s, repeated], Limits::MAX),
        Err(EntityError::AmbiguousHistory)
    ));
}

#[test]
fn partial_wrong_kind_or_wrong_cursor_lists_never_certify_an_interval() {
    for (pointer, value) in [
        ("/read_consistency", json!("cached")),
        ("/requested_ms", json!(10)),
        ("/services/complete", json!(false)),
        ("/services/watch_from", json!("slices-k")),
        ("/services/list/metadata/continue", json!("more")),
        (
            "/endpoint_slices/list/metadata/remainingItemCount",
            json!(1),
        ),
        ("/endpoint_slices/list/kind", json!("ServiceList")),
        ("/services/list/items/0/kind", json!("EndpointSlice")),
        ("/services/list/items/0/spec/ports/0/protocol", json!("UDP")),
        ("/services/list/items/0/metadata/resourceVersion", json!("")),
        ("/services/list/items/0/metadata/name", json!("free text")),
    ] {
        let mut s = first();
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        s.pointer_mut(parent).unwrap()[key] = value;
        assert!(
            matches!(load(&[s], Limits::MAX), Err(EntityError::InvalidInput)),
            "{pointer}"
        );
    }
    let mut pair = capture();
    pair[1]["requested_ms"] = json!(24);
    assert!(matches!(
        load(&pair, Limits::MAX),
        Err(EntityError::InvalidInput)
    ));
    let mut segment = first();
    let duplicate = segment["services"]["list"]["items"][0].clone();
    segment["services"]["list"]["items"]
        .as_array_mut()
        .unwrap()
        .push(duplicate);
    assert!(matches!(
        load(&[segment], Limits::MAX),
        Err(EntityError::AmbiguousHistory)
    ));
}

#[test]
fn reject_foreign_sources_even_in_an_ignored_tail_and_in_the_independent_pod_export() {
    for (pointer, foreign) in [
        ("/scope", json!(3)),
        ("/cluster", json!("west")),
        ("/namespace", json!("dev")),
        ("/services/issuer", json!("elsewhere")),
        ("/endpoint_slices/issuer", json!("elsewhere")),
        ("/services/list/items/0/metadata/namespace", json!("dev")),
        (
            "/endpoint_slices/list/items/0/endpoints/0/targetRef/namespace",
            json!("dev"),
        ),
    ] {
        let mut segments = capture();
        *segments[1].pointer_mut(pointer).unwrap() = foreign;
        assert!(matches!(
            load(&segments, Limits::MAX),
            Err(EntityError::ScopeMismatch)
        ));
    }
    let mut s = first();
    let mut tail = cut(25);
    let mut foreign = object(&s, "endpoint_slices");
    foreign["metadata"]["ownerReferences"][0]["namespace"] = json!("dev");
    tail["endpoint_slices"]["events"] = json!([event("MODIFIED", &foreign)]);
    s["watch"].as_array_mut().unwrap().push(tail);
    assert!(matches!(
        load(&[s], Limits::MAX),
        Err(EntityError::ScopeMismatch)
    ));

    let mut pods: Value = serde_json::from_slice(PODS).unwrap();
    pods[0]["cluster"] = json!("west");
    let bytes = serde_json::to_vec(&pods).unwrap();
    assert_eq!(
        lookup(SOURCE, CAPTURE, &bytes, query(8, 42), BYTES),
        Err(EntityError::ScopeMismatch)
    );
}

#[test]
fn bounded_replay_query_and_report_fail_without_a_partial_answer() {
    let max = Limits::MAX;
    for limits in [
        Limits {
            max_objects: 2,
            ..max
        },
        Limits {
            max_frames: 2,
            ..max
        },
        Limits {
            max_history_bytes: 256,
            ..max
        },
    ] {
        assert!(matches!(
            import_watch(SOURCE, CAPTURE, limits),
            Err(EntityError::Budget)
        ));
    }
    let large = vec![b' '; MAX_INPUT_BYTES + 1];
    assert!(matches!(
        import_watch(SOURCE, &large, max),
        Err(EntityError::Budget)
    ));

    // One segment, two batches and two live objects at each cut. The two
    // certified cuts coalesce into one frame but both consume work.
    let mut s = first();
    s["watch"] = json!([cut(12), cut(20)]);
    let input = [s];
    assert!(matches!(
        load(
            &input,
            Limits {
                max_visits: 6,
                ..max
            }
        ),
        Err(EntityError::Budget)
    ));
    let history = load(
        &input,
        Limits {
            max_visits: 7,
            ..max
        },
    )
    .unwrap();
    let pods = demo::pods::import_history(SOURCE.owner, PODS, BYTES, Some(BYTES))
        .unwrap()
        .1
        .unwrap();
    let vip = VIP.parse().unwrap();
    let denied = EntityScope {
        namespace: "dev",
        ..SOURCE.owner
    };
    assert_eq!(
        history.query(denied, &pods, vip, 10, 20, Budget::MAX),
        Err(EntityError::ScopeMismatch)
    );
    let tiny = Budget {
        max_items: 1,
        ..Budget::MAX
    };
    assert_eq!(
        history.query(SOURCE.owner, &pods, vip, 10, 20, tiny),
        Err(EntityError::Budget)
    );
    let q = query(8, 42);
    let complete = lookup(SOURCE, CAPTURE, PODS, q, BYTES).unwrap();
    assert_eq!(
        lookup(SOURCE, CAPTURE, PODS, q, complete.len() - 1),
        Err(EntityError::Budget)
    );
    let mut out = Vec::new();
    assert!(demo::run(&args(), large.as_slice(), &mut out).is_err());
    assert!(out.is_empty());
}

#[test]
fn opt_in_only_and_no_native_free_text_in_output_or_errors() {
    let mut s = first();
    let secret = "do-not-echo";
    s["services"]["list"]["items"][0]["metadata"]["annotations"] = json!({"token":secret});
    s["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["hostname"] = json!(secret);
    s["watch"][2]["services"]["events"] = json!([{"type":"ERROR","object":{"message":secret}}]);
    let mut records = [s];
    let mut out = Vec::new();
    let input = serde_json::to_vec(&records).unwrap();
    let mut disabled = args();
    disabled[0] = "--disabled".into();
    assert!(demo::run(&disabled, input.as_slice(), &mut out).is_err());
    assert!(out.is_empty());
    demo::run(&args(), input.as_slice(), &mut out).unwrap();
    assert!(!std::str::from_utf8(&out).unwrap().contains(secret));
    out.clear();
    records[0]["watch"][0]["services"]["events"][0]["type"] = json!(secret);
    let bad = serde_json::to_vec(&records).unwrap();
    let err = demo::run(&args(), bad.as_slice(), &mut out).unwrap_err();
    assert!(!err.to_string().contains(secret));
    assert!(out.is_empty());
}
