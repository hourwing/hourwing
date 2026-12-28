// SPDX-License-Identifier: Apache-2.0
//! Disk-backed reads of one paged history across exact metric names.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, Histogram, HistogramCounts, LabelTerm, NodeWriteBatch,
    OriginSeq, ReadWatermark, ResetHint, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId,
    SimClock, SimStepEngine, SlotId, SlotRange, Span, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange, ValueSelector,
};
use hourwing_tablet_store::store_pool::SelectedReadView;
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Sample = (SeriesId, i64, SampleValue);

const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const CUT: ReadWatermark = ReadWatermark::new(EPOCH, TabletSeq(1));
const BYTES: usize = 1 << 20;
const PAGE: usize = 16;
const WINDOW: TimeRange = TimeRange {
    min_ts: 9,
    max_ts: 31,
};
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "api",
    replica_set_uid: "rs-1",
    pod_uid: "uid-1",
    node_uid: "node-1",
    pod: "api-0",
    instance: "10.0.0.1:80",
    from_ms: 10,
    until_ms: Some(20),
};
const NEXT: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-2",
    pod_uid: "uid-2",
    node_uid: "node-2",
    from_ms: 20,
    until_ms: Some(30),
    ..OLD
};
// No owner at 30. A different Pod takes only the address at 31.
const REUSED: PodPlacement<'static> = PodPlacement {
    deployment_uid: "worker",
    replica_set_uid: "rs-3",
    pod_uid: "uid-3",
    pod: "worker-0",
    from_ms: 31,
    until_ms: None,
    ..OLD
};
const BATCHES: &[&[PodPlacement<'static>]] = &[&[NEXT], &[OLD, REUSED]];
const API: Entity<&str> = Entity::Deployment(OLD.deployment_uid);
const IP: Entity<&str> = Entity::Instance(OLD.instance);

fn nodes() -> BTreeSet<&'static str> {
    BTreeSet::from([OLD.node_uid, NEXT.node_uid])
}

fn grants() -> BTreeSet<&'static str> {
    BTreeSet::from(["address", "cpu", "empty", "memory"])
}

fn open(root: &Path, label_cache_bytes: Option<usize>) -> Pool {
    Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1)),
        TabletPoolConfig {
            label_cache_bytes,
            ..Default::default()
        },
    )
    .unwrap()
}

fn setup(cache: Option<usize>) -> (tempfile::TempDir, Pool) {
    let root = tempfile::tempdir().unwrap();
    let mut pool = open(root.path(), cache);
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
    (root, pool)
}

fn define(pool: &mut Pool, metric: &str, extra: &[(&str, &str)]) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", metric),
        ("cluster", "east"),
        ("instance", OLD.instance),
        ("namespace", OWNER.namespace),
    ]);
    if metric != "address" {
        labels.insert("pod", OLD.pod);
    }
    labels.extend(extra.iter().copied());
    let labels = labels
        .into_iter()
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    let (def, fresh) = pool
        .allocate_series(TABLET, OWNER.scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    assert!(fresh);
    def
}

fn write(pool: &mut Pool, defs: Vec<SeriesDef>, samples: Vec<Sample>, commit: bool) {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let outcome = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples,
            exemplars: vec![],
        }],
    });
    assert!(matches!(outcome.results.as_slice(), [Ok(_)]), "{outcome:?}");
    if commit {
        pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq))
            .unwrap();
    }
}

fn pin(pool: &Pool, window: TimeRange) -> SelectedReadView<RealFs> {
    pool.open_selected_read_view(TABLET, OWNER.scope, CUT, &[window])
        .unwrap()
}

fn point(id: SeriesId, ts: i64) -> Sample {
    (id, ts, SampleValue::Float(ts as f64))
}

// Use the ordinary dictionary and the non-bitmap path for each metric.
// Compare the whole winner, including its origin and start timestamp.
fn compare(pool: &Pool, entity: Entity<&str>, window: TimeRange) -> Vec<(SeriesId, i64)> {
    let ordinary = EntityHistory::build(OWNER, &[OLD, NEXT, REUSED], BYTES).unwrap();
    let mut expected = Vec::new();
    for metric in ["address", "cpu", "empty", "memory"] {
        let query = EntityQuery {
            entity,
            metric,
            labels: &[],
            max_bytes: BYTES,
        };
        pin(pool, window)
            .visit_entity_series(&ordinary, query, |path, _, sample| {
                expected.push((metric, path, sample));
                Ok(())
            })
            .unwrap();
    }

    let plan = pin(pool, window)
        .paged_entity_metrics(pool, (TABLET, CUT), OWNER, BATCHES, PAGE, BYTES)
        .unwrap();
    let result = plan
        .read(
            entity,
            &["memory", "address", "empty", "cpu"],
            &grants(),
            &nodes(),
            4,
            32,
        )
        .unwrap();
    assert_eq!(result.window, window);
    assert_eq!(result.watermark, CUT);
    assert_eq!(result.metrics, ["address", "cpu", "empty", "memory"]);
    assert_eq!(result.pages.input_words, 20);
    assert_eq!(result.pages.symbols, 15);
    assert!(result.pages.string_pages > 1);
    assert!(result.pages.text_bytes < result.pages.borrowed_text_bytes);
    assert_eq!(result.points.len(), expected.len());
    let mut keys = Vec::new();
    for (row, (metric, path, sample)) in result.points.iter().zip(expected) {
        assert_eq!(row.metric, metric);
        assert_eq!(row.placement, path);
        assert_eq!(row.sample, sample);
        let ts = row.sample.timestamp_ms;
        let truth = match ts {
            10..=19 => OLD,
            20..=29 => NEXT,
            31 => REUSED,
            _ => panic!("point outside the ownership intervals at {ts}"),
        };
        assert_eq!(row.placement, truth);
        if ts == 19 && metric == "cpu" {
            assert_eq!(sample.value, SampleValue::Float(-19.0));
        }
        keys.push((sample.series_id, ts));
    }
    keys
}

#[test]
fn one_history_matches_ordinary_disk_reads_across_replacement_and_reopen() {
    let (root, mut pool) = setup(None);
    let defs = vec![
        define(&mut pool, "cpu", &[]),
        define(&mut pool, "cpu", &[("pod_uid", NEXT.pod_uid)]),
        define(&mut pool, "memory", &[]),
        define(&mut pool, "address", &[]),
        define(&mut pool, "cpu", &[("namespace", "foreign")]),
        define(&mut pool, "memory", &[("cluster", "west")]),
    ];
    let ids: Vec<_> = defs.iter().map(|def| def.series_id).collect();
    let (cpu, next, mem, ip) = (ids[0], ids[1], ids[2], ids[3]);
    let mut samples = Vec::new();
    for id in ids {
        for ts in [9, 10, 19, 20, 29, 30, 31, 32] {
            samples.push(point(id, ts));
        }
    }
    samples.push((cpu, 19, SampleValue::Float(-19.0)));
    write(&mut pool, defs, samples, true);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    let check = |pool: &Pool| {
        let api = vec![
            (cpu, 10),
            (cpu, 19),
            (cpu, 20),
            (cpu, 29),
            (next, 20),
            (next, 29),
            (mem, 10),
            (mem, 19),
            (mem, 20),
            (mem, 29),
        ];
        assert_eq!(compare(pool, API, WINDOW), api);
        let mut endpoint = vec![(ip, 10), (ip, 19), (ip, 20), (ip, 29), (ip, 31)];
        endpoint.extend(api);
        assert_eq!(compare(pool, IP, WINDOW), endpoint);
        let instant = |ts| TimeRange::inclusive(ts, ts).unwrap();
        assert_eq!(
            compare(pool, Entity::Pod(OLD.pod_uid), instant(19)),
            [(cpu, 19), (mem, 19)]
        );
        assert!(compare(pool, Entity::Pod(OLD.pod_uid), instant(20)).is_empty());
        assert_eq!(
            compare(pool, IP, instant(20)),
            [(ip, 20), (cpu, 20), (next, 20), (mem, 20)]
        );
        assert!(compare(pool, IP, instant(30)).is_empty());
        assert_eq!(compare(pool, IP, instant(31)), [(ip, 31)]);
    };
    check(&pool);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    check(&pool);
    let stale = pin(&pool, WINDOW);
    drop(pool);
    let reopened = open(root.path(), None);
    assert!(matches!(
        stale.paged_entity_metrics(&reopened, (TABLET, CUT), OWNER, BATCHES, PAGE, BYTES),
        Err(EntityError::InvalidInput)
    ));
    check(&reopened);
}

#[test]
fn one_hot_posting_serves_both_metrics_and_a_cold_miss_never_scans() {
    let (_root, mut pool) = setup(Some(2048));
    let padding = "x".repeat(4096);
    let a = define(&mut pool, "cpu", &[("padding", &padding)]);
    let b = define(&mut pool, "memory", &[("padding", &padding)]);
    let ids = [a.series_id, b.series_id];
    let rows = vec![point(ids[0], 19), point(ids[1], 20)];
    write(&mut pool, vec![a, b], rows, true);
    assert!(pool
        .tablet_directory_with_gen(TABLET)
        .unwrap()
        .0
        .label_index_demoted());
    let plan = pin(&pool, WINDOW)
        .paged_entity_metrics(&pool, (TABLET, CUT), OWNER, BATCHES, PAGE, BYTES)
        .unwrap();
    let read = || plan.read(API, &["cpu", "memory"], &grants(), &nodes(), 2, 2);
    let before = pool.label_cache_stats().unwrap();
    assert_eq!(read(), Err(EntityError::PostingUnavailable));
    assert_eq!(
        pool.label_cache_stats().unwrap().inspected_definitions,
        before.inspected_definitions
    );

    // Only the ordinary label lookup may warm the cache.
    let terms = [vec![LabelTerm::Require {
        name: b"pod",
        values: ValueSelector::Exact(OLD.pod.as_bytes()),
    }]];
    assert_eq!(pin(&pool, WINDOW).label_candidates(&terms).unwrap(), ids);
    let warm = pool.label_cache_stats().unwrap();
    let result = read().unwrap();
    assert_eq!(result.points.len(), 2);
    let first = result.points[0].placement;
    let second = result.points[1].placement;
    assert_eq!((first, second), (OLD, NEXT));
    assert!(std::ptr::eq(first.instance, second.instance));
    assert!(std::ptr::eq(first.deployment_uid, second.deployment_uid));
    let after = pool.label_cache_stats().unwrap();
    assert_eq!(after.hits, warm.hits + 1);
    assert_eq!(after.inspected_definitions, warm.inspected_definitions);
}

fn histogram() -> SampleValue {
    SampleValue::Histogram(Arc::new(Histogram {
        schema: 0,
        zero_threshold: 0.001,
        sum: 1.0,
        reset_hint: ResetHint::No,
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: 1,
            zero_count: 0,
            positive_deltas: vec![1],
            negative_deltas: vec![],
        },
    }))
}

#[test]
fn limits_are_cumulative_including_the_last_histogram_and_empty_metrics() {
    let (_root, mut pool) = setup(None);
    let a = define(&mut pool, "cpu", &[]);
    let b = define(&mut pool, "memory", &[]);
    let rows = vec![
        point(a.series_id, 19),
        (b.series_id, 20, histogram()),
        (b.series_id, 21, histogram()),
    ];
    write(&mut pool, vec![a, b], rows, true);
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    let read = |names: &[&str], max_metrics, max_points, bytes| {
        let plan = pin(&pool, WINDOW).paged_entity_metrics(
            &pool,
            (TABLET, CUT),
            OWNER,
            BATCHES,
            PAGE,
            bytes,
        )?;
        let result = plan.read(API, names, &grants(), &nodes(), max_metrics, max_points)?;
        if names.contains(&"memory") {
            assert_eq!(result.points.last().unwrap().sample.value, histogram());
        }
        Ok::<_, EntityError>(result.charged_bytes)
    };
    let both = &["cpu", "memory"];
    let total = read(both, 2, 3, BYTES).unwrap();
    assert_eq!(read(both, 2, 3, total), Ok(total));
    let short = total - 1;
    for &name in both {
        assert!(read(&[name], 1, 3, short).is_ok());
    }
    // Each alone fits. A failure on the last retained point loses the
    // entire batch, including the already buffered first metric.
    for (max_metrics, max_points, bytes) in [
        (1, 3, BYTES),
        (2, 2, BYTES),
        (2, 0, BYTES),
        (2, usize::MAX, BYTES),
        (2, 3, short),
        (2, 3, PAGE - 1),
    ] {
        assert_eq!(
            read(both, max_metrics, max_points, bytes),
            Err(EntityError::Budget)
        );
    }
    let all = &["cpu", "empty", "memory"];
    assert_eq!(read(all, 2, 3, BYTES), Err(EntityError::Budget));
    assert_eq!(read(all, 3, 3, total), Err(EntityError::Budget));
    let extra = read(all, 3, 3, BYTES).unwrap() - total;
    assert!(extra > std::mem::size_of::<&str>() + "empty".len());
}

#[test]
fn conflicting_histories_labels_and_missing_grants_fail_closed() {
    let (_root, mut pool) = setup(None);
    let a = define(&mut pool, "cpu", &[]);
    let b = define(&mut pool, "memory", &[("node_uid", OLD.node_uid)]);
    let rows = vec![point(a.series_id, 19), point(b.series_id, 20)];
    write(&mut pool, vec![a, b], rows, true);
    let prepare = |owner, batches: &[&[PodPlacement<'_>]]| {
        pin(&pool, WINDOW).paged_entity_metrics(&pool, (TABLET, CUT), owner, batches, PAGE, BYTES)
    };
    let overlap = PodPlacement {
        from_ms: 19,
        ..NEXT
    };
    assert!(matches!(
        prepare(OWNER, &[&[OLD], &[overlap]]),
        Err(EntityError::AmbiguousHistory)
    ));
    for foreign in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            namespace: "other",
            ..OWNER
        },
        EntityScope {
            cluster: None,
            ..OWNER
        },
    ] {
        assert!(matches!(
            prepare(foreign, BATCHES),
            Err(EntityError::ScopeMismatch)
        ));
    }
    let plan = prepare(OWNER, BATCHES).unwrap();
    let names = &["cpu", "memory"];
    assert_eq!(
        plan.read(API, names, &grants(), &nodes(), 2, 2),
        Err(EntityError::AmbiguousHistory)
    );
    assert_eq!(
        plan.read(API, names, &BTreeSet::from(["cpu"]), &nodes(), 2, 2),
        Err(EntityError::ScopeMismatch)
    );
    assert_eq!(
        plan.read(API, names, &grants(), &BTreeSet::from([OLD.node_uid]), 2, 2),
        Err(EntityError::ScopeMismatch)
    );
    assert_eq!(
        plan.read(Entity::Node("other"), &["cpu"], &grants(), &nodes(), 2, 2),
        Err(EntityError::ScopeMismatch)
    );
    for bad in [&[][..], &["cpu", ""], &["cpu", "cpu"]] {
        assert_eq!(
            plan.read(API, bad, &grants(), &nodes(), 2, 2),
            Err(EntityError::InvalidInput)
        );
    }
}

#[test]
fn clamped_or_obsolete_cuts_and_multiple_windows_are_rejected() {
    let (_root, mut pool) = setup(None);
    let a = define(&mut pool, "cpu", &[]);
    let id = a.series_id;
    write(&mut pool, vec![a], vec![point(id, 19)], true);
    let pending = define(&mut pool, "memory", &[]);
    let rows = vec![
        (id, 19, SampleValue::Float(-1.0)),
        point(pending.series_id, 19),
    ];
    write(&mut pool, vec![pending], rows, false);
    let future = ReadWatermark::new(EPOCH, TabletSeq(2));
    let stale = pin(&pool, WINDOW);
    {
        let plan = pin(&pool, WINDOW)
            .paged_entity_metrics(&pool, (TABLET, CUT), OWNER, BATCHES, PAGE, BYTES)
            .unwrap();
        let result = plan
            .read(API, &["cpu", "memory"], &grants(), &nodes(), 2, 2)
            .unwrap();
        assert_eq!(result.points.len(), 1);
        assert_eq!(result.points[0].sample.value, SampleValue::Float(19.0));
        assert_eq!(result.points[0].sample.origin.tablet_seq, 1);
    }
    for (cut, windows) in [
        (future, &[WINDOW][..]),
        (ReadWatermark::new(Epoch(2), TabletSeq(1)), &[WINDOW]),
        (CUT, &[]),
        (CUT, &[WINDOW, WINDOW]),
    ] {
        let view = pool
            .open_selected_read_view(TABLET, OWNER.scope, cut, windows)
            .unwrap();
        assert!(matches!(
            view.paged_entity_metrics(&pool, (TABLET, cut), OWNER, BATCHES, PAGE, BYTES),
            Err(EntityError::InvalidInput)
        ));
    }
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(2))
        .unwrap();
    assert!(matches!(
        stale.paged_entity_metrics(&pool, (TABLET, CUT), OWNER, BATCHES, PAGE, BYTES),
        Err(EntityError::InvalidInput)
    ));
}
