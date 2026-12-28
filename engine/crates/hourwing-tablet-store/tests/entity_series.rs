// SPDX-License-Identifier: Apache-2.0
//! Compare entity reads with primary-assigned IDs and ordinary committed reads.
use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesId, SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId,
    TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch,
    TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::sync::Arc;

const A: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    namespace: "prod",
    cluster: None,
};
const B: EntityScope<'static> = EntityScope {
    scope: ScopeId(3),
    ..A
};
const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const BYTES: usize = 1 << 20;
const METRIC: &str = "http_requests_total";
const IP: &str = "10.24.0.1:8080";
const OLD: PodPlacement<'static> = PodPlacement {
    owner: A,
    deployment_uid: "checkout",
    replica_set_uid: "rs-148",
    pod_uid: "pod-148",
    node_uid: "k8s-node-04",
    pod: "checkout-0094a1b2-r08x0",
    instance: IP,
    from_ms: 10,
    until_ms: Some(20),
};
const NEXT: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-149",
    pod_uid: "pod-149",
    node_uid: "k8s-node-07",
    pod: "checkout-0095a1b2-r08x0",
    instance: "10.24.0.2:8080",
    from_ms: 20,
    until_ms: Some(30),
    ..OLD
};
const REUSED: PodPlacement<'static> = PodPlacement {
    deployment_uid: "svc-010",
    replica_set_uid: "rs-other",
    pod_uid: "pod-other",
    node_uid: "k8s-node-02",
    pod: "svc-010-0095a1b2-r09x3",
    instance: IP,
    ..NEXT
};
const CANARY: PodPlacement<'static> = PodPlacement {
    deployment_uid: "checkout-canary",
    replica_set_uid: "rs-canary",
    pod_uid: "pod-canary",
    pod: "checkout-canary-0094a1b2-r08x0",
    instance: "10.24.0.3:8080",
    ..OLD
};

type Pool = PersistentTabletPool<CrashFs, SimClock>;
type Row<'a> = (SeriesId, i64, PodPlacement<'a>);

fn pool() -> Pool {
    let mut pool = Pool::open(
        CrashFs::new(),
        "/entity-series",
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
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, EPOCH),
    ))
    .unwrap();
    pool
}

type Labels = Vec<(&'static str, &'static str)>;

fn metric(p: PodPlacement<'static>) -> Labels {
    vec![
        ("__name__", METRIC),
        ("instance", p.instance),
        ("namespace", p.owner.namespace),
        ("pod", p.pod),
        ("status", "200"),
    ]
}

fn write(pool: &mut Pool, scope: ScopeId, series: Vec<Labels>) -> Vec<SeriesId> {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let mut defs = Vec::new();
    let mut samples = Vec::new();
    let mut ids = Vec::new();
    for labels in series {
        let mut labels: Vec<_> = labels
            .into_iter()
            .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
            .collect();
        labels.sort_unstable();
        let (def, new) = pool
            .allocate_series(TABLET, scope, SlotId(1), labels, OriginSeq::ZERO)
            .unwrap();
        assert!(new);
        ids.push(def.series_id);
        // Deliberately include points outside the actual Pod lifetime.
        for ts in [9, 10, 19, 20, 29, 30] {
            samples.push((def.series_id, ts, SampleValue::Float(ts as f64)));
        }
        defs.push(def);
    }
    let outcome = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples,
            exemplars: Vec::new(),
        }],
    });
    assert!(matches!(outcome.results.as_slice(), [Ok(_)]), "{outcome:?}");
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq))
        .unwrap();
    ids
}

fn query(entity: Entity<&str>) -> EntityQuery<'_> {
    EntityQuery {
        entity,
        metric: METRIC,
        labels: &[("status", "200")],
        max_bytes: BYTES,
    }
}

fn read<'a>(
    pool: &Pool,
    history: &'a EntityHistory,
    scope: ScopeId,
    query: EntityQuery<'_>,
    start: i64,
    end: i64,
) -> Result<Vec<Row<'a>>, EntityError> {
    let wm = ReadWatermark::new(
        EPOCH,
        pool.tablet_fence_state(TABLET).unwrap().committed_seq,
    );
    let range = TimeRange::inclusive(start, end).unwrap();
    let mut rows = Vec::new();
    pool.open_selected_read_view(TABLET, scope, wm, &[range])
        .unwrap()
        .visit_entity_series(history, query, |path, def, row| {
            assert_eq!(def.scope_id, scope);
            assert_eq!(row.series_id, def.series_id);
            assert_eq!(row.value, SampleValue::Float(row.timestamp_ms as f64));
            rows.push((def.series_id, row.timestamp_ms, path));
            Ok(())
        })?;
    Ok(rows)
}

#[test]
fn historical_paths_match_storage_before_and_after_checkpoint() {
    let mut pool = pool();
    let mut wrong_status = metric(OLD);
    *wrong_status.last_mut().unwrap() = ("status", "500");
    let mut wrong_metric = metric(OLD);
    wrong_metric[0] = ("__name__", "target_info");
    let mut wrong_namespace = metric(OLD);
    wrong_namespace[2] = ("namespace", "staging");
    let mut other_cluster = metric(OLD);
    other_cluster.push(("cluster", "east"));
    let mut wrong_uid = metric(OLD);
    wrong_uid.push(("pod_uid", NEXT.pod_uid));
    let ids = write(
        &mut pool,
        A.scope,
        vec![
            metric(OLD),
            metric(NEXT),
            metric(REUSED),
            metric(CANARY),
            wrong_status,
            wrong_metric,
            wrong_namespace,
            other_cluster,
            wrong_uid,
        ],
    );
    let other = write(&mut pool, B.scope, vec![metric(OLD)])[0];
    assert!(!ids.contains(&other));
    let history = EntityHistory::build(A, &[NEXT, REUSED, CANARY, OLD], BYTES).unwrap();
    let b = PodPlacement { owner: B, ..OLD };
    let tenant_b = EntityHistory::build(B, &[b], BYTES).unwrap();
    let east = EntityScope {
        cluster: Some("east"),
        ..A
    };
    let e = PodPlacement { owner: east, ..OLD };
    let cluster_east = EntityHistory::build(east, &[e], BYTES).unwrap();
    let check = |pool: &Pool| {
        let deployment = query(Entity::Deployment("checkout"));
        let actual = read(pool, &history, A.scope, deployment, 9, 30).unwrap();
        assert_eq!(
            actual,
            [
                (ids[0], 10, OLD),
                (ids[0], 19, OLD),
                (ids[1], 20, NEXT),
                (ids[1], 29, NEXT),
            ]
        );
        // Independent full read. Select the expected allocated IDs and
        // time spans directly, bypassing entity and label lookup.
        let range = TimeRange::inclusive(9, 30).unwrap();
        let wm = ReadWatermark::new(EPOCH, TabletSeq(2));
        let mut truth = Vec::new();
        pool.open_selected_read_view(TABLET, A.scope, wm, &[range])
            .unwrap()
            .visit_series(
                &[range],
                |_, windows| windows.push(range),
                |e| e,
                |def, rows| {
                    for row in rows {
                        let ts = row.timestamp_ms;
                        if def.series_id == ids[0] && (10..20).contains(&ts) {
                            truth.push((def.series_id, ts, OLD));
                        }
                        if def.series_id == ids[1] && (20..30).contains(&ts) {
                            truth.push((def.series_id, ts, NEXT));
                        }
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(actual, truth);
        for entity in [
            Entity::Deployment("checkout"),
            Entity::ReplicaSet("rs-149"),
            Entity::Pod("pod-149"),
            Entity::Node("k8s-node-07"),
        ] {
            assert_eq!(
                read(pool, &history, A.scope, query(entity), 20, 20).unwrap(),
                [(ids[1], 20, NEXT)]
            );
        }
        assert_eq!(
            read(pool, &history, A.scope, query(Entity::Instance(IP)), 19, 20).unwrap(),
            [(ids[0], 19, OLD), (ids[2], 20, REUSED)]
        );
        assert!(read(
            pool,
            &history,
            A.scope,
            query(Entity::Deployment("check")),
            9,
            30
        )
        .unwrap()
        .is_empty());
        assert_eq!(
            read(pool, &history, B.scope, deployment, 10, 10),
            Err(EntityError::ScopeMismatch)
        );
        assert_eq!(
            read(pool, &tenant_b, B.scope, deployment, 10, 10).unwrap(),
            [(other, 10, b)]
        );
        assert_eq!(
            read(pool, &cluster_east, A.scope, deployment, 10, 10).unwrap(),
            [(ids[7], 10, e)]
        );
    };
    check(&pool);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    check(&pool);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    check(&pool);
}

#[test]
fn reused_physical_ids_resolve_each_sample_at_the_half_open_boundary() {
    let mut pool = pool();
    let mut endpoint = metric(OLD);
    endpoint.retain(|(key, _)| *key != "pod");
    let ids = write(&mut pool, A.scope, vec![metric(OLD), endpoint]);
    // A new Pod has exactly the same name and endpoint. No UID label is
    // available, so the physical SeriesId stays the same across generations.
    let replacement = PodPlacement {
        pod_uid: "replacement",
        replica_set_uid: "rs-replacement",
        from_ms: 20,
        until_ms: None,
        ..OLD
    };
    let history = EntityHistory::build(A, &[replacement, OLD], BYTES).unwrap();
    assert_eq!(
        read(
            &pool,
            &history,
            A.scope,
            query(Entity::Instance(IP)),
            19,
            20
        )
        .unwrap(),
        [
            (ids[0], 19, OLD),
            (ids[0], 20, replacement),
            (ids[1], 19, OLD),
            (ids[1], 20, replacement),
        ]
    );
    assert_eq!(
        read(
            &pool,
            &history,
            A.scope,
            query(Entity::Pod(OLD.pod_uid)),
            19,
            20
        )
        .unwrap(),
        [(ids[0], 19, OLD)]
    );
    assert_eq!(
        read(
            &pool,
            &history,
            A.scope,
            query(Entity::Pod("replacement")),
            19,
            30
        )
        .unwrap(),
        [
            (ids[0], 20, replacement),
            (ids[0], 29, replacement),
            (ids[0], 30, replacement)
        ]
    );
    let delayed = PodPlacement {
        from_ms: 21,
        ..replacement
    };
    let gap = EntityHistory::build(A, &[OLD, delayed], BYTES).unwrap();
    assert!(
        read(&pool, &gap, A.scope, query(Entity::Instance(IP)), 20, 20)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn older_watermark_cannot_see_a_new_definition() {
    let mut pool = pool();
    let id = write(&mut pool, A.scope, vec![metric(OLD)])[0];
    write(&mut pool, A.scope, vec![metric(NEXT)]);
    let history = EntityHistory::build(A, &[OLD, NEXT], BYTES).unwrap();
    let range = TimeRange::inclusive(19, 20).unwrap();
    let wm = ReadWatermark::new(EPOCH, TabletSeq::FIRST);
    let mut ids = Vec::new();
    pool.open_selected_read_view(TABLET, A.scope, wm, &[range])
        .unwrap()
        .visit_entity_series(
            &history,
            query(Entity::Deployment("checkout")),
            |_, def, row| {
                ids.push((def.series_id, row.timestamp_ms));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(ids, [(id, 19)]);
}

#[test]
fn pages_preserve_long_intervals_and_budget_failure_emits_no_prefix() {
    let mut pool = pool();
    let id = write(&mut pool, A.scope, vec![metric(OLD)])[0];
    // An earlier page has one interval spanning all later pages.
    let spanning = PodPlacement {
        from_ms: -1000,
        until_ms: None,
        deployment_uid: OLD.deployment_uid,
        ..CANARY
    };
    let canary = write(&mut pool, A.scope, vec![metric(spanning)])[0];
    let mut records = vec![spanning];
    for ts in (-300..=30).rev() {
        records.push(PodPlacement {
            from_ms: ts,
            until_ms: Some(ts + 1),
            ..OLD
        });
    }
    let history = EntityHistory::build(A, &records, BYTES).unwrap();
    let deployment = query(Entity::Deployment("checkout"));
    assert_eq!(
        read(&pool, &history, A.scope, deployment, 30, 30).unwrap(),
        [(id, 30, records[1]), (canary, 30, spanning)]
    );
    assert!(matches!(
        EntityHistory::build(A, &records, 256),
        Err(EntityError::Budget)
    ));
    let range = TimeRange::inclusive(-300, 30).unwrap();
    let wm = ReadWatermark::new(EPOCH, TabletSeq(2));
    for max_bytes in [0, 4096] {
        let small = EntityQuery {
            max_bytes,
            ..deployment
        };
        let result = pool
            .open_selected_read_view(TABLET, A.scope, wm, &[range])
            .unwrap()
            .visit_entity_series(&history, small, |_, _, _| panic!("partial result"));
        assert_eq!(result, Err(EntityError::Budget));
    }
}

#[test]
fn mixed_scopes_empty_intervals_and_ambiguous_aliases_fail_closed() {
    let foreign = PodPlacement { owner: B, ..NEXT };
    assert!(matches!(
        EntityHistory::build(A, &[OLD, foreign], BYTES),
        Err(EntityError::ScopeMismatch)
    ));
    let empty = PodPlacement {
        until_ms: Some(OLD.from_ms),
        ..OLD
    };
    assert!(matches!(
        EntityHistory::build(A, &[empty], BYTES),
        Err(EntityError::InvalidInput)
    ));
    for conflict in [
        PodPlacement {
            replica_set_uid: OLD.replica_set_uid,
            ..CANARY
        },
        PodPlacement {
            from_ms: 19,
            ..REUSED
        },
        PodPlacement {
            pod: OLD.pod,
            ..CANARY
        },
        PodPlacement {
            pod_uid: OLD.pod_uid,
            ..CANARY
        },
    ] {
        assert!(matches!(
            EntityHistory::build(A, &[OLD, conflict], BYTES),
            Err(EntityError::AmbiguousHistory)
        ));
    }
}
