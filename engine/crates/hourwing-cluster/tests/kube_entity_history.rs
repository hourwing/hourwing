// SPDX-License-Identifier: Apache-2.0
//! Exercise the offline adapter against the product directory and committed reader.

#![forbid(unsafe_code)]

#[path = "../examples/kube_entity_history/import.rs"]
mod import;
#[path = "kube_entity_history/owners.rs"]
mod owner_history;
#[path = "../examples/kube_entity_history/owners.rs"]
mod owners;
#[path = "../examples/kube_entity_history/uid_history.rs"]
mod uid_history;
#[path = "kube_entity_history/uid_history.rs"]
mod uid_history_tests;

use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope,
};
use hourwing_tablet_contract::{
    CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, ReplicaSeriesDirectory,
    SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SlotId, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use import::{import_snapshots, Error};
use serde_json::{json, Value};
use std::sync::Arc;

const SHOTS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");
const DIRECTORY: &[u8] = include_bytes!("../examples/kube_entity_history/directory.json");
const A: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const B: EntityScope<'static> = EntityScope {
    scope: ScopeId(3),
    ..A
};
const TABLET: TabletId = TabletId(1);
const WM: ReadWatermark = ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST);
const BUDGET: usize = 1 << 20;
const ENDPOINT: &str = "192.0.2.8:8080";

fn snapshots() -> Vec<Value> {
    serde_json::from_slice(SHOTS).unwrap()
}

fn load(shots: &[Value]) -> Result<EntityHistory, Error> {
    import_snapshots(A, &serde_json::to_vec(shots).unwrap(), BUDGET)
}

fn series() -> SeriesDef {
    let directory: Value = serde_json::from_slice(DIRECTORY).unwrap();
    serde_json::from_value(directory["series"][0].clone()).unwrap()
}

fn query(entity: Entity<&str>) -> EntityQuery<'_> {
    EntityQuery {
        entity,
        metric: "http_requests_total",
        labels: &[],
        max_bytes: BUDGET,
    }
}

#[test]
fn reordered_and_replayed_snapshots_attribute_committed_points_across_a_deletion_gap() {
    let mut shots = snapshots();
    shots.swap(0, 4);
    let mut replay = shots[1].clone();
    replay["objects"].as_array_mut().unwrap().reverse();
    shots.push(replay);
    let history = load(&shots).unwrap();

    let mut pool = PersistentTabletPool::open(
        CrashFs::new(),
        "/kube-entity-history",
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let slots = SlotRange::new(0, 127).unwrap();
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        WM.epoch,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, WM.epoch),
    ))
    .unwrap();
    // One physical series with no UID label survives both Pod generations.
    let (def, fresh) = pool
        .allocate_series(
            TABLET,
            A.scope,
            SlotId(1),
            series().canonical_labels,
            OriginSeq::ZERO,
        )
        .unwrap();
    assert!(fresh);
    let id = def.series_id;
    let samples = [9, 10, 19, 20, 24, 29, 30, 39, 40]
        .into_iter()
        .map(|ts| (id, ts, SampleValue::Float(ts as f64)))
        .collect();
    let write = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: WM.epoch,
            scope_id: A.scope,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs: vec![def],
            samples,
            exemplars: vec![],
        }],
    });
    assert!(matches!(write.results.as_slice(), [Ok(_)]), "{write:?}");
    pool.advance_committed_seq(TABLET, WM.epoch, WM.committed_seq)
        .unwrap();
    let range = TimeRange::inclusive(9, 40).unwrap();
    let mut rows = Vec::new();
    pool.open_selected_read_view(TABLET, A.scope, WM, &[range])
        .unwrap()
        .visit_entity_series(
            &history,
            query(Entity::Instance(ENDPOINT)),
            |p, def, row| {
                assert_eq!((row.series_id, def.series_id, p.owner), (id, id, A));
                let (rs, deployment, node, start, end) = match p.pod_uid {
                    "pod-a" => ("rs-a", "deployment-a", "node-a", 10, 20),
                    "pod-b" => ("rs-b", "deployment-b", "node-b", 30, 40),
                    other => panic!("unexpected Pod {other}"),
                };
                assert_eq!(
                    (p.replica_set_uid, p.deployment_uid, p.node_uid),
                    (rs, deployment, node)
                );
                assert_eq!((p.from_ms, p.until_ms), (start, Some(end)));
                rows.push((row.timestamp_ms, p.pod_uid));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(
        rows,
        [(10, "pod-a"), (19, "pod-a"), (30, "pod-b"), (39, "pod-b")]
    );
}

#[test]
fn same_name_ip_and_uid_are_local_to_the_pinned_scope_cluster_and_namespace() {
    let mut shots = snapshots();
    for shot in &mut shots {
        shot["scope"] = json!(3);
    }
    let a = import_snapshots(A, SHOTS, BUDGET).unwrap();
    let b = import_snapshots(B, &serde_json::to_vec(&shots).unwrap(), BUDGET).unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TABLET, SlotRange::new(0, 127).unwrap());
    for (id, scope, cluster, namespace) in [
        (1, A.scope, "east", "prod"),
        (2, B.scope, "east", "prod"),
        (3, A.scope, "west", "prod"),
        (4, A.scope, "east", "dev"),
    ] {
        let mut def = series();
        def.series_id = SeriesId(id);
        def.scope_id = scope;
        for label in &mut def.canonical_labels {
            match label.name.as_str() {
                "cluster" => label.value = cluster.into(),
                "namespace" => label.value = namespace.into(),
                _ => {}
            }
        }
        directory.apply_series_def(def).unwrap();
    }
    let range = TimeRange::inclusive(19, 30).unwrap();
    for (history, owner, id) in [(&a, A, SeriesId(1)), (&b, B, SeriesId(2))] {
        for entity in [Entity::PodName("checkout-pod"), Entity::Instance(ENDPOINT)] {
            let result = history
                .select(&directory, owner.scope, WM, None, range, query(entity))
                .unwrap();
            assert_eq!(result.ids(), [id]);
            assert_eq!(result.placement_at(id, 19).unwrap().pod_uid, "pod-a");
            assert!(result.placement_at(id, 20).is_none());
            assert!(result.placement_at(id, 29).is_none());
            assert_eq!(result.placement_at(id, 30).unwrap().pod_uid, "pod-b");
        }
    }
    assert!(matches!(
        a.select(
            &directory,
            B.scope,
            WM,
            None,
            range,
            query(Entity::Pod("pod-a"))
        ),
        Err(EntityError::ScopeMismatch)
    ));
    assert!(matches!(
        load(&shots),
        Err(Error::Entity(EntityError::ScopeMismatch))
    ));
}

#[test]
fn a_changed_version_on_any_hop_leaves_that_window_unknown() {
    let mut directory = ReplicaSeriesDirectory::new(TABLET, SlotRange::new(0, 127).unwrap());
    directory.apply_series_def(series()).unwrap();
    let range = TimeRange::inclusive(0, 40).unwrap();
    for hop in 0..4 {
        let mut shots = snapshots();
        shots[1]["objects"][hop]["metadata"]["resourceVersion"] = json!("another-version");
        let history = load(&shots).unwrap();
        let q = query(Entity::Instance(ENDPOINT));
        let selection = history
            .select(&directory, A.scope, WM, None, range, q)
            .unwrap();
        assert_eq!(
            selection.windows(SeriesId(1)).collect::<Vec<_>>(),
            [TimeRange::half_open(30, 40).unwrap()]
        );
        assert!(load(&shots[..2]).is_err());
    }
}

#[test]
fn a_deletion_request_cannot_extend_an_interval_or_certify_a_new_one() {
    let mut shots = snapshots();
    let mut deleting = shots[1].clone();
    deleting["requested_ms"] = json!(23);
    deleting["received_ms"] = json!(24);
    let metadata = &mut deleting["objects"][0]["metadata"];
    metadata["resourceVersion"] = json!("terminating");
    metadata["deletionTimestamp"] = json!("1970-01-01T00:00:01Z");
    let mut still_deleting = deleting.clone();
    still_deleting["requested_ms"] = json!(26);
    still_deleting["received_ms"] = json!(27);
    shots.splice(2..3, [deleting, still_deleting]);

    let history = load(&shots).unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TABLET, SlotRange::new(0, 127).unwrap());
    directory.apply_series_def(series()).unwrap();
    let range = TimeRange::inclusive(0, 40).unwrap();
    let q = query(Entity::Deployment("deployment-a"));
    let selection = history
        .select(&directory, A.scope, WM, None, range, q)
        .unwrap();
    assert_eq!(
        selection.windows(SeriesId(1)).collect::<Vec<_>>(),
        [TimeRange::half_open(10, 20).unwrap()]
    );
}

#[test]
fn missing_or_foreign_evidence_cannot_fall_back_to_names_or_ip() {
    for (field, invalid) in [
        ("/scope", json!(3)),
        ("/cluster", json!("west")),
        ("/namespace", json!("other")),
        ("/read_consistency", json!("cached")),
        ("/received_ms", Value::Null),
        ("/requested_ms", json!(10)),
        ("/objects/0/metadata/uid", Value::Null),
        ("/objects/0/metadata/namespace", json!("other")),
        (
            "/objects/0/metadata/ownerReferences/0/controller",
            json!(false),
        ),
        (
            "/objects/0/metadata/ownerReferences/0/uid",
            json!("unknown"),
        ),
        ("/objects/1/metadata/ownerReferences/0/uid", json!("")),
        ("/objects/2/metadata/resourceVersion", Value::Null),
        ("/objects/3/metadata/uid", json!("")),
        ("/objects/0/spec/nodeName", json!("different")),
        ("/objects/0/spec/containers/0/ports", json!([])),
        ("/objects/0/status/podIP", json!("bad-ip")),
        ("/confirmed_bindings/0/metadata/uid", json!("pod-b")),
        ("/confirmed_bindings/0/target/uid", Value::Null),
        ("/confirmed_bindings/0/target/uid", json!("node-b")),
        ("/confirmed_bindings", json!([])),
    ] {
        let mut shots = snapshots();
        *shots[1].pointer_mut(field).unwrap() = invalid;
        assert!(load(&shots).is_err(), "accepted {field}");
    }
}

#[test]
fn duplicate_or_conflicting_evidence_does_not_create_coverage() {
    let mut shots = snapshots();
    assert!(load(&shots[..1]).is_err());
    assert!(load(&[shots[0].clone(), shots[0].clone()]).is_err());
    shots[1]["objects"][0]["status"]["podIP"] = json!("192.0.2.9");
    assert!(load(&shots).is_err());
    let mut shots = snapshots();
    let mut pod = shots[0]["objects"][0].clone();
    let mut binding = shots[0]["confirmed_bindings"][0].clone();
    for item in [&mut pod, &mut binding] {
        item["metadata"]["uid"] = json!("another-pod");
        item["metadata"]["name"] = json!("another-name");
    }
    shots[0]["objects"].as_array_mut().unwrap().push(pod);
    shots[0]["confirmed_bindings"]
        .as_array_mut()
        .unwrap()
        .push(binding);
    assert!(matches!(
        load(&shots),
        Err(Error::Entity(EntityError::AmbiguousHistory))
    ));
    assert!(matches!(
        import_snapshots(A, SHOTS, 0),
        Err(Error::Entity(EntityError::Budget))
    ));
}
