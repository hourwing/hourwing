// SPDX-License-Identifier: Apache-2.0
//! Exercise the real offline importer and its opt-in history on Kubernetes JSON.

#![forbid(unsafe_code)]

#[path = "../examples/kube_entity_history/import.rs"]
mod import;

use hourwing_tablet_contract::entity_events::{
    ChangeKind, PodChange, PodHistory, PodQuery, PodVersion,
};
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope,
};
use hourwing_tablet_contract::{
    Epoch, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesDef, SeriesId, SlotRange,
    TabletId, TabletSeq, TimeRange,
};
use import::{import_history, import_snapshots, Error};
use serde_json::{json, Value};
use std::mem::size_of;

const SHOTS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");
const DIRECTORY: &[u8] = include_bytes!("../examples/kube_entity_history/directory.json");
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const BUDGET: usize = 1 << 20;
const ENDPOINT: &str = "192.0.2.8:8080";

fn snapshots() -> Vec<Value> {
    serde_json::from_slice(SHOTS).unwrap()
}

fn window(first: i64, last: i64) -> TimeRange {
    TimeRange::inclusive(first, last).unwrap()
}

fn query(uid: &str) -> PodQuery<'_> {
    PodQuery {
        owner: OWNER,
        pod_uid: uid,
        max_bytes: BUDGET,
    }
}

fn load(shots: &[Value]) -> Result<(EntityHistory, PodHistory), Error> {
    let data = serde_json::to_vec(shots).unwrap();
    let (placements, versions) = import_history(OWNER, &data, BUDGET, Some(BUDGET))?;
    Ok((placements, versions.unwrap()))
}

fn same_uid() -> Vec<Value> {
    let source = snapshots().remove(0);
    // Opaque revisions deliberately sort in the opposite order to the reads.
    [
        (9, "z-7", "Pending"),
        (20, "z-7", "Pending"),
        (29, "a-2", "Running"),
        (40, "a-2", "Running"),
    ]
    .into_iter()
    .map(|(start, revision, phase)| {
        let mut shot = source.clone();
        shot["requested_ms"] = json!(start);
        shot["received_ms"] = json!(start + 1);
        shot["objects"][0]["metadata"]["resourceVersion"] = json!(revision);
        shot["objects"][0]["status"]["phase"] = json!(phase);
        shot
    })
    .collect()
}

fn compare_placements(history: &EntityHistory, versions: &PodHistory) {
    let export: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let def: SeriesDef = serde_json::from_value(export["series"][0].clone()).unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
    directory.apply_series_def(def).unwrap();
    let selection = history
        .select(
            &directory,
            OWNER.scope,
            ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST),
            None,
            window(0, 50),
            EntityQuery {
                entity: Entity::Instance(ENDPOINT),
                metric: "http_requests_total",
                labels: &[],
                max_bytes: BUDGET,
            },
        )
        .unwrap();
    for ms in 0..=50 {
        let path = selection.placement_at(SeriesId(1), ms);
        for uid in ["pod-a", "pod-b"] {
            let actual = versions
                .at(query(uid), ms)
                .unwrap()
                .and_then(PodVersion::placement);
            assert_eq!(actual, path.filter(|p| p.pod_uid == uid), "{uid} at {ms}");
        }
    }
}

#[test]
fn phase_changes_use_read_time_and_late_replays_add_no_witness_or_event() {
    let mut shots = same_uid();
    let (_, baseline) = load(&shots).unwrap();
    let mut replay = shots[2].clone();
    replay["objects"].as_array_mut().unwrap().reverse();
    shots.reverse();
    shots.push(replay);
    let (history, versions) = load(&shots).unwrap();
    compare_placements(&history, &versions);
    let q = query("pod-a");
    let all = window(i64::MIN, i64::MAX);
    let rows = versions.observations(q, all).unwrap();
    assert_eq!(rows, baseline.observations(q, all).unwrap());
    assert_eq!(
        rows.iter().map(|v| v.read.max_ts).collect::<Vec<_>>(),
        [10, 21, 30, 41]
    );
    assert_eq!(rows[0].read, window(9, 10));
    assert_eq!(rows[0].valid_until_ms, Some(20));
    assert_eq!(rows[1].placement(), None);
    assert_eq!(rows[2].valid_until_ms, Some(40));
    assert_eq!(rows[3].placement(), None);
    assert_eq!(versions.at(q, 10).unwrap(), Some(rows[0]));
    assert_eq!(
        versions.at(q, 19).unwrap().unwrap().attributes.phase,
        Some("Pending")
    );
    assert_eq!(
        versions.at(q, 30).unwrap().unwrap().attributes.phase,
        Some("Running")
    );
    for ms in [i64::MIN, 9, 20, 21, 29, 40, 41, i64::MAX] {
        assert_eq!(versions.at(q, ms).unwrap(), None);
    }
    assert_eq!(versions.observations(q, window(21, 21)).unwrap(), [rows[1]]);
    assert!(versions.changes(q, window(0, 29)).unwrap().is_empty());
    let changes = versions.changes(q, window(30, 30)).unwrap();
    assert_eq!(changes, baseline.changes(q, all).unwrap());
    assert_eq!(changes.len(), 1);
    let change = changes[0];
    assert_eq!(change.kind, ChangeKind::Attributes);
    assert!(!change.skipped_snapshots);
    assert_eq!((change.before, change.after), (rows[1], rows[2]));
    assert_eq!(
        (change.before.versions.pod, change.after.versions.pod),
        ("z-7", "a-2")
    );
}

#[test]
fn replacement_and_reused_socket_are_differences_not_a_deletion_clock() {
    let (history, versions) = load(&snapshots()).unwrap();
    compare_placements(&history, &versions);
    for uid in ["pod-a", "pod-b"] {
        let q = query(uid);
        let events = versions.changes(q, window(30, 30)).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].kind, ChangeKind::PodNameReused);
        assert_eq!(events[1].kind, ChangeKind::InstanceReused);
        for event in events {
            assert!(event.skipped_snapshots);
            assert_eq!(
                (event.before.pod_uid, event.after.pod_uid),
                ("pod-a", "pod-b")
            );
            assert_eq!(
                (event.before.read.max_ts, event.after.read.max_ts),
                (21, 30)
            );
            assert_eq!(event.before.attributes.node_uid, "node-a");
            assert_eq!(event.after.attributes.node_uid, "node-b");
            assert_eq!(event.before.attributes.instance, ENDPOINT);
            assert_eq!(event.after.attributes.instance, ENDPOINT);
        }
        assert!(versions.observations(q, window(22, 29)).unwrap().is_empty());
        assert!(versions.changes(q, window(20, 29)).unwrap().is_empty());
        for ms in 20..30 {
            assert_eq!(versions.at(q, ms).unwrap(), None);
        }
    }
    assert_eq!(versions.at(query("pod-a"), 30).unwrap(), None);
    assert_eq!(versions.at(query("pod-b"), 19).unwrap(), None);
    for alias in [ENDPOINT, "checkout-pod", "deployment-a"] {
        assert_eq!(versions.at(query(alias), 19).unwrap(), None);
        assert!(versions
            .changes(query(alias), window(0, 50))
            .unwrap()
            .is_empty());
    }
}

#[test]
fn a_name_and_a_socket_are_distinct_aliases() {
    for expected in [ChangeKind::InstanceReused, ChangeKind::PodNameReused] {
        let mut shots = snapshots();
        for shot in &mut shots[3..] {
            if expected == ChangeKind::InstanceReused {
                shot["objects"][0]["metadata"]["name"] = json!("checkout-canary");
                shot["confirmed_bindings"][0]["metadata"]["name"] = json!("checkout-canary");
            } else {
                shot["objects"][0]["status"]["podIP"] = json!("192.0.2.99");
            }
        }
        let (_, versions) = load(&shots).unwrap();
        let changes = versions.changes(query("pod-b"), window(0, 50)).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].kind, expected);
    }
}

#[test]
fn concurrent_pods_can_share_a_revision_string_and_have_different_coverage() {
    let mut shots = same_uid();
    for shot in &mut shots {
        let mut peer = shot["objects"][0].clone();
        let mut binding = shot["confirmed_bindings"][0].clone();
        for object in [&mut peer, &mut binding] {
            object["metadata"]["uid"] = json!("pod-c");
            object["metadata"]["name"] = json!("checkout-peer");
        }
        peer["metadata"]["resourceVersion"] = json!("z-7");
        peer["status"]["phase"] = json!("Running");
        peer["status"]["podIP"] = json!("192.0.2.9");
        shot["objects"].as_array_mut().unwrap().push(peer);
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(binding);
    }
    let (_, versions) = load(&shots).unwrap();
    assert_eq!(versions.at(query("pod-a"), 22).unwrap(), None);
    let peer = versions.at(query("pod-c"), 22).unwrap().unwrap();
    assert_eq!(peer.attributes.instance, "192.0.2.9:8080");
    assert_eq!(peer.attributes.phase, Some("Running"));
    assert_eq!(peer.valid_until_ms, Some(29));
    assert!(versions
        .changes(query("pod-c"), window(0, 50))
        .unwrap()
        .is_empty());
    assert_eq!(
        versions
            .changes(query("pod-a"), window(0, 50))
            .unwrap()
            .len(),
        1
    );

    // A simultaneous collision is ambiguous, not sequential reuse.
    shots[0]["objects"][4]["status"]["podIP"] = json!("192.0.2.8");
    assert!(matches!(
        load(&shots),
        Err(Error::Entity(EntityError::AmbiguousHistory))
    ));
}

#[test]
fn changed_hop_alone_never_certifies_a_placement_or_fabricates_an_attribute_change() {
    for hop in 0..4 {
        let mut shots = same_uid();
        shots.truncate(2);
        shots[1]["objects"][hop]["metadata"]["resourceVersion"] = json!("different");
        let data = serde_json::to_vec(&shots).unwrap();
        assert!(matches!(
            import_snapshots(OWNER, &data, BUDGET),
            Err(Error::Evidence(_))
        ));
        let (history, versions) = load(&shots).unwrap();
        compare_placements(&history, &versions);
        let q = query("pod-a");
        assert_eq!(versions.at(q, 10).unwrap(), None);
        let rows = versions.observations(q, window(0, 50)).unwrap();
        assert_eq!(rows.len(), 2);
        assert_ne!(rows[0].versions, rows[1].versions);
        assert!(versions.changes(q, window(0, 50)).unwrap().is_empty());
    }
}

#[test]
fn an_empty_or_terminating_read_breaks_proof_even_when_the_surrounding_versions_match() {
    for terminating in [false, true] {
        let mut shots = same_uid();
        shots.truncate(2);
        let mut middle = snapshots().remove(2);
        if terminating {
            middle = shots[0].clone();
            middle["objects"][0]["metadata"]["resourceVersion"] = json!("terminating");
            middle["objects"][0]["metadata"]["deletionTimestamp"] = json!("1970-01-01T00:00:01Z");
        }
        middle["requested_ms"] = json!(13);
        middle["received_ms"] = json!(15);
        shots.insert(1, middle);
        let (_, versions) = load(&shots).unwrap();
        let q = query("pod-a");
        assert_eq!(versions.observations(q, window(0, 50)).unwrap().len(), 2);
        assert!(versions.changes(q, window(0, 50)).unwrap().is_empty());
        for ms in [10, 12, 13, 15, 19, 20, 21] {
            assert_eq!(versions.at(q, ms).unwrap(), None);
        }
    }
    let mut shots = same_uid();
    shots.insert(2, snapshots().remove(2));
    let (_, index) = load(&shots).unwrap();
    let changes = index.changes(query("pod-a"), window(30, 30)).unwrap();
    assert_eq!(changes.len(), 1);
    assert!(changes[0].skipped_snapshots);
    assert_eq!(changes[0].before.placement(), None);
}

#[test]
fn placement_only_keeps_its_projection_and_conflicting_extended_evidence_fails_closed() {
    let mut shots = same_uid();
    // A phase-only contradiction for one Pod revision was outside the old projection.
    shots[1]["objects"][0]["status"]["phase"] = json!("Failed");
    let data = serde_json::to_vec(&shots).unwrap();
    assert!(import_snapshots(OWNER, &data, BUDGET).is_ok());
    assert!(import_history(OWNER, &data, BUDGET, None)
        .unwrap()
        .1
        .is_none());
    assert!(matches!(load(&shots), Err(Error::Evidence(_))));

    let mut shots = same_uid();
    let mut conflict = shots[0].clone();
    conflict["objects"][0]["metadata"]["resourceVersion"] = json!("other");
    shots.push(conflict);
    assert!(matches!(load(&shots), Err(Error::Evidence(_))));
    for (path, invalid) in [
        ("/read_consistency", json!("cached")),
        ("/objects/0/metadata/namespace", json!("foreign")),
        ("/objects/1/metadata/resourceVersion", Value::Null),
        ("/confirmed_bindings/0/target/uid", json!("wrong-node")),
        (
            "/objects/0/metadata/ownerReferences/0/controller",
            json!(false),
        ),
        ("/requested_ms", json!(10)),
    ] {
        let mut shots = same_uid();
        *shots[1].pointer_mut(path).unwrap() = invalid;
        assert!(load(&shots).is_err(), "accepted {path}");
    }
    let shot = same_uid().remove(0);
    assert!(load(&[shot.clone(), shot]).is_err());
}

#[test]
fn scope_cluster_and_namespace_are_checked_before_every_lookup_and_on_import() {
    let (_, index) = load(&snapshots()).unwrap();
    let all = window(0, 50);
    for foreign in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            cluster: None,
            ..OWNER
        },
        EntityScope {
            namespace: "dev",
            ..OWNER
        },
    ] {
        let q = PodQuery {
            owner: foreign,
            ..query("pod-a")
        };
        assert_eq!(index.at(q, 10), Err(EntityError::ScopeMismatch));
        assert_eq!(index.observations(q, all), Err(EntityError::ScopeMismatch));
        assert_eq!(index.changes(q, all), Err(EntityError::ScopeMismatch));
        assert!(import_history(foreign, SHOTS, BUDGET, Some(BUDGET)).is_err());
    }

    let mut mixed = snapshots();
    mixed[2]["scope"] = json!(3);
    assert!(matches!(
        load(&mixed),
        Err(Error::Entity(EntityError::ScopeMismatch))
    ));
    let mut other = snapshots();
    for shot in &mut other {
        shot["scope"] = json!(3);
    }
    let tenant = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    let data = serde_json::to_vec(&other).unwrap();
    let (_, second) = import_history(tenant, &data, BUDGET, Some(BUDGET)).unwrap();
    let second = second.unwrap();
    assert_eq!(
        second.at(query("pod-a"), 10),
        Err(EntityError::ScopeMismatch)
    );
    let q = PodQuery {
        owner: tenant,
        ..query("pod-a")
    };
    assert_eq!(second.at(q, 10).unwrap().unwrap().owner, tenant);
    assert!(second
        .changes(q, all)
        .unwrap()
        .iter()
        .all(|c| { c.before.owner == tenant && c.after.owner == tenant }));
}

#[test]
fn budgets_bound_the_two_indexes_and_complete_answers_including_strings() {
    for (paths, changes) in [
        (0, BUDGET),
        (BUDGET, 0),
        (BUDGET, 4 * size_of::<PodVersion<'_>>()),
    ] {
        assert!(matches!(
            import_history(OWNER, SHOTS, paths, Some(changes)),
            Err(Error::Entity(EntityError::Budget))
        ));
    }
    let (_, index) = load(&snapshots()).unwrap();
    let all = window(0, 50);
    let mut q = query("pod-a");
    q.max_bytes = 0;
    assert_eq!(index.at(q, 10), Err(EntityError::Budget));
    assert_eq!(index.observations(q, all), Err(EntityError::Budget));
    assert_eq!(index.changes(q, all), Err(EntityError::Budget));
    q.max_bytes = size_of::<PodVersion<'_>>();
    assert_eq!(index.at(q, 10), Err(EntityError::Budget));
    q.max_bytes *= 2;
    assert_eq!(index.observations(q, window(10, 10)).unwrap().len(), 1);
    assert_eq!(index.observations(q, all), Err(EntityError::Budget));
    q.max_bytes = 2 * size_of::<PodChange<'_>>();
    assert_eq!(index.changes(q, all), Err(EntityError::Budget));
    let inverted = TimeRange {
        min_ts: 10,
        max_ts: 9,
    };
    assert_eq!(
        index.observations(q, inverted),
        Err(EntityError::InvalidInput)
    );
    assert_eq!(index.changes(q, inverted), Err(EntityError::InvalidInput));
    assert_eq!(index.at(query(""), 10), Err(EntityError::InvalidInput));
}

#[test]
fn a_claimed_interval_requires_its_exact_right_witness() {
    let (_, versions) = load(&same_uid()).unwrap();
    let mut rows = versions
        .observations(query("pod-a"), window(0, 50))
        .unwrap();
    assert!(matches!(
        PodHistory::build(OWNER, &rows[..1], BUDGET),
        Err(EntityError::InvalidInput)
    ));
    rows[0].valid_until_ms = Some(19);
    assert!(matches!(
        PodHistory::build(OWNER, &rows, BUDGET),
        Err(EntityError::InvalidInput)
    ));
    rows[0].valid_until_ms = Some(20);
    rows[1].valid_until_ms = Some(29);
    assert!(matches!(
        PodHistory::build(OWNER, &rows, BUDGET),
        Err(EntityError::InvalidInput)
    ));
    rows[1].valid_until_ms = None;
    rows[1].owner.scope = ScopeId(3);
    assert!(matches!(
        PodHistory::build(OWNER, &rows, BUDGET),
        Err(EntityError::ScopeMismatch)
    ));
}
