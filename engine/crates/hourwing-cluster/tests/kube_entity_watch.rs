// SPDX-License-Identifier: Apache-2.0
//! Exercise the offline consumer through the real pinned entity selection.

#![forbid(unsafe_code)]

#[path = "kube_entity_watch/compare.rs"]
mod compare;
#[path = "../examples/kube_entity_watch/export.rs"]
mod export;
#[path = "../examples/kube_entity_watch/import.rs"]
mod import;
#[path = "../examples/kube_entity_watch/owners.rs"]
mod owners;
#[path = "kube_entity_watch/owners.rs"]
mod owners_tests;
#[path = "kube_entity_watch/summary.rs"]
mod summary;
#[path = "../examples/kube_entity_watch/uid_histories.rs"]
mod uid_histories;
#[path = "kube_entity_watch/uid_histories.rs"]
mod uid_histories_tests;
#[path = "../examples/kube_entity_watch/uid_history.rs"]
mod uid_history;
#[path = "kube_entity_watch/uid_history.rs"]
mod uid_history_tests;

use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope,
};
use hourwing_tablet_contract::{
    Epoch, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesDef, SeriesId, SlotRange,
    TabletId, TabletSeq, TimeRange,
};
use import::{import_watch, Error, MAX_INPUT_BYTES};
use serde_json::{json, Value};

const CAPTURE: &[u8] = include_bytes!("../examples/kube_entity_watch/capture.json");
const DIRECTORY: &[u8] = include_bytes!("../examples/kube_entity_history/directory.json");
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const WM: ReadWatermark = ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST);
const BUDGET: usize = 1 << 20;
const ID: SeriesId = SeriesId(1);
const ENDPOINT: &str = "192.0.2.8:8080";

fn segment() -> Value {
    let mut captures: Vec<Value> = serde_json::from_slice(CAPTURE).unwrap();
    captures.remove(0)
}

fn cut(end: i64) -> Value {
    json!({"continuous": true, "through_ms": end, "observed_ms": end + 1, "events": []})
}

fn load(segments: &[Value]) -> Result<EntityHistory, Error> {
    import_watch(OWNER, &serde_json::to_vec(segments).unwrap(), BUDGET)
}

fn query(entity: Entity<&str>) -> EntityQuery<'_> {
    EntityQuery {
        entity,
        metric: "http_requests_total",
        labels: &[],
        max_bytes: BUDGET,
    }
}

fn directory() -> ReplicaSeriesDirectory {
    let export: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let mut dir = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
    // The very same aliases can identify different tenants or clusters.
    for (id, scope, cluster, ns) in [
        (1, 2, "east", "prod"),
        (2, 3, "east", "prod"),
        (3, 2, "west", "prod"),
        (4, 2, "east", "dev"),
    ] {
        let mut def: SeriesDef = serde_json::from_value(export["series"][0].clone()).unwrap();
        def.series_id = SeriesId(id);
        def.scope_id = ScopeId(scope);
        for label in &mut def.canonical_labels {
            match label.name.as_str() {
                "cluster" => label.value = cluster.into(),
                "namespace" => label.value = ns.into(),
                _ => {}
            }
        }
        dir.apply_series_def(def).unwrap();
    }
    dir
}

fn assert_paths(segments: &[Value], expected: &[(i64, i64, &str)]) {
    let history = load(segments).unwrap();
    let dir = directory();
    let all = TimeRange::inclusive(0, 100).unwrap();
    for entity in [Entity::PodName("checkout-pod"), Entity::Instance(ENDPOINT)] {
        let selection = history
            .select(&dir, OWNER.scope, WM, None, all, query(entity))
            .unwrap();
        let ids: &[SeriesId] = if expected.is_empty() { &[] } else { &[ID] };
        assert_eq!(selection.ids(), ids);
        let windows: Vec<_> = expected
            .iter()
            .map(|&(from, until, _)| TimeRange::half_open(from, until).unwrap())
            .collect();
        assert_eq!(selection.windows(ID).collect::<Vec<_>>(), windows);
        for &(from, until, uid) in expected {
            for ts in [from, until - 1] {
                let p = selection.placement_at(ID, ts).unwrap();
                assert_eq!((p.owner, p.pod_uid, p.instance), (OWNER, uid, ENDPOINT));
                assert_eq!((p.from_ms, p.until_ms), (from, Some(until)));
            }
            assert!(selection.placement_at(ID, from - 1).is_none());
            assert!(selection.placement_at(ID, until).is_none());
        }
    }
}

#[test]
fn continuous_native_events_reuse_name_and_ip_without_reusing_the_pod_uid() {
    // Pod RV "z" -> "a" is a label-only change. The other Pod also has
    // RV "a". Neither lexicographic order nor cross-UID equality is time.
    assert_paths(&[segment()], &[(10, 20, "pod-a"), (30, 40, "pod-b")]);
    let history = import_watch(OWNER, CAPTURE, BUDGET).unwrap();
    let dir = directory();
    let all = TimeRange::inclusive(0, 100).unwrap();
    for entity in [
        Entity::Pod("pod-b"),
        Entity::Node("node-a"),
        Entity::ReplicaSet("rs-a"),
        Entity::Deployment("deployment-a"),
    ] {
        let selection = history
            .select(&dir, OWNER.scope, WM, None, all, query(entity))
            .unwrap();
        assert_eq!(selection.ids(), [ID]);
        assert_eq!(selection.placement_at(ID, 39).unwrap().pod_uid, "pod-b");
        assert_eq!(
            selection.placement_at(ID, 19).is_some(),
            entity != Entity::Pod("pod-b")
        );
        assert!(selection.placement_at(ID, 24).is_none());
    }
}

#[test]
fn expired_disconnected_or_unbounded_stream_requires_a_new_list_and_receipts() {
    let expired = json!({"type": "ERROR", "object": {
        "apiVersion": "v1", "kind": "Status", "status": "Failure",
        "message": "too old resource version", "reason": "Expired", "code": 410
    }});
    for gap in [
        json!({"continuous": false, "observed_ms": 31, "events": []}),
        json!({"continuous": false, "through_ms": 20, "observed_ms": 31, "events": []}),
        json!({"continuous": true, "observed_ms": 31, "events": []}),
        json!({"continuous": true, "through_ms": 30, "observed_ms": 31, "events": [expired]}),
    ] {
        let mut first = segment();
        first["watch"][2] = gap;
        // A later apparently healthy batch must not resurrect the old stream.
        let mut fresh = segment();
        fresh["requested_ms"] = json!(49);
        fresh["observed_ms"] = json!(50);
        fresh["lists"][0]["items"][0]["metadata"]["resourceVersion"] = json!("a");
        fresh["watch"] = json!([cut(60)]);
        let mut pair = [first, fresh];
        assert_paths(&pair, &[(10, 20, "pod-a"), (50, 60, "pod-a")]);
        pair[1]["confirmed_bindings"] = json!([]);
        assert_paths(&pair, &[(10, 20, "pod-a")]);
    }
}

#[test]
fn a_fresh_list_may_repeat_the_last_version_but_not_revert_it_or_change_its_identity() {
    let mut first = segment();
    first["watch"].as_array_mut().unwrap().truncate(2);
    let mut fresh = segment();
    fresh["requested_ms"] = json!(49);
    fresh["observed_ms"] = json!(50);
    fresh["watch"] = json!([cut(60)]);
    let mut pair = [first, fresh];
    // "z" is known to precede "a" only because both were already seen
    // for this same UID, in that order, in a continuous stream.
    assert!(load(&pair).is_err());
    pair[1]["lists"][0]["items"][0]["metadata"]["resourceVersion"] = json!("a");
    assert_paths(&pair, &[(10, 20, "pod-a"), (50, 60, "pod-a")]);
    for (field, value) in [
        ("/lists/0/items/0/status/podIP", json!("192.0.2.9")),
        ("/lists/0/items/0/metadata/name", json!("different-name")),
        ("/confirmed_bindings/0/target/uid", json!("different-node")),
    ] {
        let mut conflict = pair.clone();
        *conflict[1].pointer_mut(field).unwrap() = value;
        assert!(load(&conflict).is_err(), "{field}");
    }
}

#[test]
fn neither_list_receipt_nor_bookmark_observation_sets_a_wall_clock_endpoint() {
    let mut s = segment();
    let mut bookmark = s["watch"][1].clone();
    s["watch"] = json!([]);
    assert_paths(std::slice::from_ref(&s), &[]);
    bookmark.as_object_mut().unwrap().remove("through_ms");
    s["watch"] = json!([bookmark, cut(40)]);
    assert_paths(&[s], &[]);
}

#[test]
fn transient_changes_do_not_disappear_between_two_matching_states() {
    for (field, value) in [
        ("/status/podIP", json!("192.0.2.9")),
        ("/metadata/ownerReferences/0/uid", json!("another-rs")),
        ("/spec/containers/0/ports/0/containerPort", json!(8081)),
    ] {
        let mut s = segment();
        let mut reverted = s["watch"][0]["events"][0].clone();
        let mut changed = reverted.clone();
        changed["object"]["metadata"]["resourceVersion"] = json!("changed");
        *changed["object"].pointer_mut(field).unwrap() = value;
        reverted["object"]["metadata"]["resourceVersion"] = json!("restored");
        s["watch"][2]["events"] = json!([changed, reverted]);
        s["watch"][2]["confirmed_bindings"] = json!([]);
        assert_paths(&[s], &[(10, 20, "pod-a"), (30, 40, "pod-a")]);
    }
}

#[test]
fn unbound_pod_contesting_the_ip_also_invalidates_the_other_placement() {
    let mut s = segment();
    let mut other = s["watch"][2]["events"][2]["object"].clone();
    other["metadata"]["name"] = json!("different-pod");
    other["spec"]["containers"] = json!([]);
    s["watch"][2]["events"] = json!([{"type": "ADDED", "object": other}]);
    s["watch"][2]["confirmed_bindings"] = json!([]);
    other["metadata"]["resourceVersion"] = json!("deleted");
    let mut delete = cut(49);
    delete["events"] = json!([{"type": "DELETED", "object": other}]);
    s["watch"].as_array_mut().unwrap().extend([delete, cut(60)]);
    assert_paths(&[s], &[(10, 20, "pod-a"), (50, 60, "pod-a")]);
}

#[test]
fn a_late_receipt_does_not_backdate_placement_and_both_uids_are_required() {
    let mut s = segment();
    let receipts = s["confirmed_bindings"].take();
    s["confirmed_bindings"] = json!([]);
    s["watch"][0]["confirmed_bindings"] = receipts;
    assert_paths(&[s], &[(16, 20, "pod-a"), (30, 40, "pod-b")]);
    for (path, value) in [
        ("/metadata/uid", Value::Null),
        ("/metadata/name", json!("other")),
        ("/target/uid", Value::Null),
        ("/target/uid", json!("old-node-same-name")),
        ("/target/name", json!("wrong-node")),
    ] {
        let mut s = segment();
        *s["confirmed_bindings"][0].pointer_mut(path).unwrap() = value;
        assert_paths(&[s], &[(30, 40, "pod-b")]);
    }
}

#[test]
fn a_recreated_node_needs_its_own_binding_even_when_node_name_is_unchanged() {
    let mut s = segment();
    let mut old = s["lists"][3]["items"][0].clone();
    old["apiVersion"] = json!("v1");
    old["kind"] = json!("Node");
    let mut new = old.clone();
    new["metadata"]["uid"] = json!("node-b");
    s["watch"][1]["events"] = json!([
        {"type": "DELETED", "object": old}, {"type": "ADDED", "object": new}
    ]);
    s["watch"][2]["confirmed_bindings"][0]["target"]["uid"] = json!("node-b");
    assert_paths(
        std::slice::from_ref(&s),
        &[(10, 15, "pod-a"), (30, 40, "pod-b")],
    );
    let history = load(&[s]).unwrap();
    let dir = directory();
    let q = query(Entity::Node("node-b"));
    let selection = history
        .select(
            &dir,
            OWNER.scope,
            WM,
            None,
            TimeRange::inclusive(0, 60).unwrap(),
            q,
        )
        .unwrap();
    assert_eq!(selection.placement_at(ID, 30).unwrap().pod_uid, "pod-b");
    assert!(selection.placement_at(ID, 10).is_none());
}

#[test]
fn controller_transfer_splits_the_same_pod_across_two_deployments() {
    let mut s = segment();
    let mut rs = s["lists"][1]["items"][0].clone();
    rs["apiVersion"] = json!("apps/v1");
    rs["kind"] = json!("ReplicaSet");
    rs["metadata"]["resourceVersion"] = json!("transferred");
    rs["metadata"]["ownerReferences"][0]["name"] = json!("new-owner");
    rs["metadata"]["ownerReferences"][0]["uid"] = json!("deployment-b");
    // Delivery across two independent watches need not have a global order.
    s["watch"][2]["events"] = json!([
        {"type": "MODIFIED", "object": rs},
        {"type": "ADDED", "object": {
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"namespace": "prod", "name": "new-owner",
                         "uid": "deployment-b", "resourceVersion": "another-stream"}
        }}
    ]);
    s["watch"][2]["confirmed_bindings"] = json!([]);
    let history = load(&[s]).unwrap();
    let dir = directory();
    let all = TimeRange::inclusive(0, 100).unwrap();
    for (uid, start, end) in [("deployment-a", 10, 20), ("deployment-b", 30, 40)] {
        let q = query(Entity::Deployment(uid));
        let selection = history.select(&dir, OWNER.scope, WM, None, all, q).unwrap();
        assert_eq!(
            selection.windows(ID).collect::<Vec<_>>(),
            [TimeRange::half_open(start, end).unwrap()]
        );
        assert_eq!(selection.placement_at(ID, start).unwrap().pod_uid, "pod-a");
    }
}

#[test]
fn missing_owner_deletion_or_unsupported_endpoint_cannot_certify_a_path() {
    for (path, value) in [
        (
            "/lists/1/items/0/metadata/ownerReferences/0/controller",
            json!(false),
        ),
        (
            "/lists/1/items/0/metadata/ownerReferences/0/uid",
            json!("missing"),
        ),
        ("/lists/2/items", json!([])),
        ("/lists/3/items", json!([])),
    ] {
        let mut s = segment();
        *s.pointer_mut(path).unwrap() = value;
        assert_paths(&[s], &[]);
    }
    for hop in 0..4 {
        let mut s = segment();
        s["lists"][hop]["items"][0]["metadata"]["deletionTimestamp"] =
            json!("2026-12-26T00:00:00Z");
        s["watch"] = json!([cut(20)]);
        assert_paths(&[s], &[]);
    }
    let mut s = segment();
    s["lists"][0]["items"][0]["spec"]["hostNetwork"] = json!(true);
    s["watch"] = json!([cut(20)]);
    assert_paths(&[s], &[]);
}

#[test]
fn stale_versions_uid_mismatches_and_tombstones_break_continuity() {
    for kind in ["ADDED", "MODIFIED", "DELETED"] {
        let mut s = segment();
        let stale = s["watch"][0]["events"][0]["object"].clone();
        s["watch"][3]["events"] = json!([{"type": kind, "object": stale}]);
        s["watch"].as_array_mut().unwrap().push(cut(50));
        assert_paths(&[s], &[(10, 20, "pod-a")]);
    }
    let mut s = segment();
    let mut replay = s["watch"][0]["events"][0].clone();
    replay["object"]["metadata"]["resourceVersion"] = json!("z");
    s["watch"][1]["events"] = json!([replay]);
    assert_paths(&[s], &[(10, 15, "pod-a")]);

    let mut s = segment();
    let mut stale = s["watch"][0]["events"][0].clone();
    stale["object"]["metadata"]["resourceVersion"] = json!("late");
    s["watch"][0]["events"][0]["object"]["metadata"]["deletionTimestamp"] =
        json!("2026-12-26T00:00:00Z");
    s["watch"][1]["events"] = json!([stale]);
    s["watch"][2] = cut(30);
    assert_paths(&[s], &[]);
}

#[test]
fn owner_is_pinned_independently_of_captures_and_all_directory_labels() {
    let tenant = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    let mut other = segment();
    other["scope"] = json!(3);
    let history = import_watch(tenant, &serde_json::to_vec(&[&other]).unwrap(), BUDGET).unwrap();
    let dir = directory();
    let all = TimeRange::inclusive(0, 100).unwrap();
    let q = query(Entity::Instance(ENDPOINT));
    let selection = history
        .select(&dir, tenant.scope, WM, None, all, q)
        .unwrap();
    assert_eq!(selection.ids(), [SeriesId(2)]);
    assert!(matches!(
        history.select(&dir, OWNER.scope, WM, None, all, q),
        Err(EntityError::ScopeMismatch)
    ));
    for (field, value) in [
        ("/scope", json!(3)),
        ("/cluster", json!("west")),
        ("/namespace", json!("dev")),
        ("/watch/2/events/1/object/metadata/namespace", json!("dev")),
        (
            "/watch/2/confirmed_bindings/0/metadata/namespace",
            json!("dev"),
        ),
    ] {
        let mut s = segment();
        *s.pointer_mut(field).unwrap() = value;
        assert!(
            matches!(load(&[s]), Err(Error::Entity(EntityError::ScopeMismatch))),
            "{field}"
        );
    }
    assert!(matches!(
        load(&[segment(), other]),
        Err(Error::Entity(EntityError::ScopeMismatch))
    ));
}

#[test]
fn reject_incomplete_lists_bad_bounds_conflicts_and_over_budget_without_a_prefix() {
    for (field, value) in [
        ("/read_consistency", json!("cached")),
        ("/lists/0/metadata/resourceVersion", json!("")),
        ("/lists/0/kind", json!("NodeList")),
        ("/lists/1/items/0/metadata/uid", json!("pod-a")),
        ("/watch/1/through_ms", json!(16)),
        ("/watch/1/observed_ms", json!(19)),
        ("/watch/2/events/0/type", json!("UNKNOWN")),
        (
            "/watch/2/events/1/object/metadata/resourceVersion",
            json!(""),
        ),
    ] {
        let mut s = segment();
        *s.pointer_mut(field).unwrap() = value;
        assert!(load(&[s]).is_err(), "{field}");
    }
    let mut s = segment();
    s["lists"][0]["metadata"]["continue"] = json!("more");
    assert!(load(&[s]).is_err());
    let mut s = segment();
    let mut conflicting = s["confirmed_bindings"][0].clone();
    conflicting["target"]["uid"] = json!("other-node");
    s["watch"][1]["confirmed_bindings"] = json!([conflicting]);
    assert!(load(&[s]).is_err());
    assert!(load(&[]).is_err());
    assert!(matches!(
        import_watch(OWNER, CAPTURE, 0),
        Err(Error::Entity(EntityError::Budget))
    ));
    assert!(matches!(
        import_watch(OWNER, &vec![b' '; MAX_INPUT_BYTES + 1], BUDGET),
        Err(Error::Entity(EntityError::Budget))
    ));
}

const METRIC: &str = "http_requests_total";
const RAW: &str = concat!(
    r#"{"metric":{"__name__":"http_requests_total","cluster":"east","instance":"192.0.2.8:8080","#,
    r#""namespace":"prod","pod":"checkout-pod"},"values":[1,2.5,null,4,5,6,7,8,9],"#,
    r#""timestamps":[15,16,17,19,20,29,30,39,40]}"#
);

fn exported(
    binding: &str,
    dir: &[u8],
    raw: &str,
) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    let bytes = raw.as_bytes();
    let query = export::Query::points(binding);
    let data = export::report(OWNER, METRIC, query, dir, CAPTURE, bytes, BUDGET)?;
    Ok(std::str::from_utf8(&data)?
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect())
}

#[test]
fn export_keeps_raw_points_and_only_the_paired_watch_intervals() {
    assert!(exported("pod", DIRECTORY, "").unwrap().is_empty());
    let row: Value = serde_json::from_str(RAW).unwrap();
    let points = exported("pod", DIRECTORY, RAW).unwrap();
    assert_eq!(points.len(), 9);
    for (i, p) in points.iter().enumerate() {
        assert_eq!(p["at_ms"], row["timestamps"][i]);
        assert_eq!(p["value"], row["values"][i]);
        assert_eq!(p["watermark"], json!(WM));
        match i {
            1 | 3 | 6 | 7 => {
                let (uid, start, end) = if i < 4 {
                    ("pod-a", 16, 20)
                } else {
                    ("pod-b", 30, 40)
                };
                assert_eq!(p["evidence"], "PodName");
                assert_eq!(p["pod_uid"], uid);
                assert_eq!(p["instance"], ENDPOINT);
                assert_eq!(p["node_uid"], "node-a");
                assert_eq!(p["deployment_uid"], "deployment-a");
                assert_eq!(p["from_ms"], start);
                assert_eq!(p["until_ms"], end);
            }
            _ => {
                let reason = if i == 2 { "NaNOrStale" } else { "HistoryGap" };
                assert_eq!(p["reason"], reason);
                assert!(p.get("pod_uid").is_none());
            }
        }
    }
}

#[test]
fn export_uid_cannot_follow_a_reused_alias_or_bypass_the_directory_cut() {
    let mut dir: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let mut uid = dir["series"][0].clone();
    uid["series_id"] = json!(2);
    uid["canonical_labels"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"pod_uid","value":"pod-a"}));
    dir["series"].as_array_mut().unwrap().push(uid);
    let mut row: Value = serde_json::from_str(RAW).unwrap();
    row["metric"]["pod_uid"] = json!("pod-a");
    row["timestamps"] = json!([19, 30]);
    row["values"] = json!(["Infinity", "-Infinity"]);
    let raw = format!("{RAW}\n{row}\n");
    let points = exported("pod", &serde_json::to_vec(&dir).unwrap(), &raw).unwrap();
    assert_eq!(points[9]["line"], 2);
    assert_eq!(points[9]["value"], "Infinity");
    assert_eq!(points[9]["evidence"], "PodUid");
    assert_eq!(points[10]["match"], "conflict");
    assert_eq!(points[10]["reason"], "PodUidConflict");
    assert!(points[10].get("pod_uid").is_none());

    dir["series"][1]["first_origin"]["tablet_seq"] = json!(2);
    let later = serde_json::to_vec(&dir).unwrap();
    assert!(exported("pod", &later, &raw).is_err());
}

#[test]
fn export_needs_explicit_direct_socket_trust_and_rejects_a_vip_binding() {
    let mut dir: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let mut row: Value = serde_json::from_str(RAW).unwrap();
    let labels = &mut dir["series"][0]["canonical_labels"];
    assert_eq!(labels.as_array_mut().unwrap().pop().unwrap()["name"], "pod");
    row["metric"].as_object_mut().unwrap().remove("pod");
    let bytes = serde_json::to_vec(&dir).unwrap();
    let raw = row.to_string();
    let ordinary = exported("pod", &bytes, &raw).unwrap();
    assert_eq!(ordinary[1]["reason"], "NoTrustedIdentity");
    let direct = exported("direct-pod", &bytes, &raw).unwrap();
    assert_eq!(direct[1]["evidence"], "DirectEndpoint");
    assert_eq!(direct[1]["pod_uid"], "pod-a");
    assert_eq!(direct[4]["reason"], "HistoryGap");
    assert_eq!(direct[6]["pod_uid"], "pod-b");

    dir["series"][0]["canonical_labels"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"service_vip","value":ENDPOINT}));
    row["metric"]["service_vip"] = json!(ENDPOINT);
    let bytes = serde_json::to_vec(&dir).unwrap();
    let raw = row.to_string();
    let vip = exported("pod", &bytes, &raw).unwrap();
    assert_eq!(vip[1]["reason"], "NoTrustedIdentity");
    assert!(exported("direct-pod", &bytes, &raw).is_err());
}

#[test]
fn export_rejects_foreign_malformed_or_over_budget_input_without_a_prefix() {
    let mut foreign: Value = serde_json::from_slice(DIRECTORY).unwrap();
    foreign["series"][0]["scope_id"] = json!(3);
    assert!(exported("pod", &serde_json::to_vec(&foreign).unwrap(), RAW).is_err());
    for bad in [
        format!("{RAW}\n{{"),
        format!("{RAW}\n{RAW}"),
        RAW.replace("east", "west"),
        RAW.replace("prod", "dev"),
        RAW.replace(METRIC, "other_metric"),
        RAW.replace(r#""cluster""#, r#""cluster":"west","cluster""#),
        RAW.replace("15,16", "16,16"),
        RAW.replace("15,16", "15.5,16"),
        RAW.replace("2.5,", ""),
        RAW.replace("2.5", "true"),
    ] {
        assert!(exported("pod", DIRECTORY, &bad).is_err(), "{bad}");
    }
    let run = |raw: &[u8], limit| {
        let query = export::Query::points("pod");
        export::report(OWNER, METRIC, query, DIRECTORY, CAPTURE, raw, limit)
    };
    assert!(run(&vec![b' '; MAX_INPUT_BYTES + 1], BUDGET).is_err());
    let size = run(RAW.as_bytes(), BUDGET).unwrap().len();
    assert!(run(RAW.as_bytes(), size - 1).is_err());
}
