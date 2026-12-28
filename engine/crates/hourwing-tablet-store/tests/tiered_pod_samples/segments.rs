// SPDX-License-Identifier: Apache-2.0
//! Replay the same directory, committed cut and history through the ordinary
//! entity visitor and the empty-projection, zero-cache tiered reader.

use super::*;
use hourwing_tablet_store::store_pool::cold_index::window::entity::{
    segments::{ColdPodSegmentBudget, ColdPodSegmentError as Error},
    ColdPodBudget,
};

const NEXT: PodPlacement<'static> = PodPlacement {
    pod_uid: OLD.pod_uid,
    ..NEW
};
const BUDGET: ColdPodSegmentBudget = ColdPodSegmentBudget {
    build: ColdPodBudget {
        index: ColdIndexBudget {
            max_catalog_parts: 8,
            max_index_bytes: 1 << 16,
        },
        max_staging_rows: 32,
        max_entity_bytes: ENTITY_BYTES,
    },
    query: ColdQueryBudget {
        max_candidates: 16,
        max_examined_parts: 32,
        ..QUERY
    },
    window: WindowLimits {
        max_parts: 16,
        max_selected_rows: 128,
        max_series_quota: 32,
        ..LIMITS
    },
    max_segments: 8,
    max_scan_bytes: 16 * LIMITS.max_part_bytes,
    max_backfill_parts: 8,
    max_samples: 32,
    deadline: DEADLINE,
};

fn with_paths(paths: &[PodPlacement<'_>]) -> Store {
    let mut store = Store::new();
    store.history = EntityHistory::build(OWNER, paths, ENTITY_BYTES).unwrap();
    store
}

fn check_ordinary<'p, 's>(
    store: &Store,
    request: ColdPodRequest<'_>,
    segments: impl Iterator<Item = (PodPlacement<'p>, &'s [TimedSample])>,
) {
    let window = request.window;
    let view = store
        .pool
        .lock()
        .open_selected_read_view(TABLET, OWNER.scope, window.watermark, &[window.range])
        .unwrap();
    let query = EntityQuery {
        entity: Entity::Pod(request.pod_uid),
        metric: request.metric,
        labels: &[],
        max_bytes: ENTITY_BYTES,
    };
    let mut expected = Vec::new();
    view.visit_entity_series(&store.history, query, |path, def, row| {
        assert_eq!(def.scope_id, OWNER.scope);
        assert_eq!(def.series_id, row.series_id);
        assert!(def.first_origin.is_visible_at(window.watermark));
        assert!(row.origin.is_visible_at(window.watermark));
        assert_eq!(path.pod_uid, request.pod_uid);
        expected.push((path, row));
        Ok(())
    })
    .unwrap();
    // The ordinary visitor groups by physical ID. Only reorder the oracle.
    expected.sort_unstable_by_key(|(_, row)| row.timestamp_ms);
    let actual: Vec<_> = segments
        .flat_map(|(path, rows)| rows.iter().cloned().map(move |row| (path, row)))
        .collect();
    assert!(actual
        .windows(2)
        .all(|pair| pair[0].1.timestamp_ms < pair[1].1.timestamp_ms));
    assert_eq!(actual, expected);
}

#[test]
fn adjacent_paths_match_one_ordinary_scan_at_each_committed_cut() {
    let store = with_paths(&[NEXT, OLD]);
    let mut request = store.request(OLD.pod_uid);
    let latest = store.index(request.window.watermark);
    assert_eq!(
        store.samples(&latest, &store.history, request).unwrap_err(),
        ColdPodError::MultipleIntervals
    );
    assert!(store.take_gets().is_empty());

    for seq in 1..=5 {
        request.window.watermark = ReadWatermark::new(EPOCH, TabletSeq(seq));
        let out = store
            .index(request.window.watermark)
            .query_tiered_pod_segments(
                &store.pool,
                &store.history,
                request,
                store.source(),
                BUDGET,
                store.clock.as_ref(),
            )
            .unwrap();
        assert_eq!(out.request.window.range, request.window.range);
        assert_eq!(out.manifest_seq, store.pool.lock().manifest_seq());
        assert_eq!(
            out.directory_reset_gen,
            store
                .pool
                .lock()
                .tablet_directory_reset_gen(TABLET)
                .unwrap()
        );
        assert_eq!(out.segments.len(), 2);
        assert_eq!(
            out.unconfirmed_ranges().collect::<Vec<_>>(),
            [range(9, 9), range(30, 30)]
        );
        check_ordinary(
            &store,
            request,
            out.segments
                .iter()
                .map(|s| (s.placement, s.series.samples.as_slice())),
        );
        let gets = store.take_gets();
        assert_eq!(store.tier.cached_bytes(), 0);
        if seq != 5 {
            continue;
        }
        // At 12 the second archive wins, at 14 L0 wins and at 19 staging
        // wins over both L1 parts and L0. Durable frame 6 is still invisible.
        let a = store.receipts.first_key_value().unwrap().1;
        let b = store.receipts.last_key_value().unwrap().1;
        assert_eq!(gets, [a.clone(), b.clone(), a.clone()]);
        for (s, (path, covered, staged, parts, bytes, points)) in out.segments.iter().zip([
            (
                OLD,
                range(10, 19),
                2,
                2,
                a.bytes() + b.bytes(),
                vec![
                    (10, 1),
                    (11, 1),
                    (12, 2),
                    (13, 2),
                    (14, 4),
                    (15, 4),
                    (16, 5),
                    (19, 5),
                ],
            ),
            (
                NEXT,
                range(20, 29),
                1,
                1,
                a.bytes(),
                vec![(20, 1), (21, 4), (22, 5), (29, 1)],
            ),
        ]) {
            assert_eq!(s.placement, path);
            assert_eq!(s.covered, covered);
            assert_eq!(s.request.window.range, covered);
            assert_eq!(s.request.window.watermark, request.window.watermark);
            let series = &s.series;
            assert_eq!(series.watermark, request.window.watermark);
            assert_eq!(series.series_id, SHARED);
            assert_eq!(series.staging_rows, staged);
            assert_eq!(series.l0_parts, 1);
            assert!(series.l0_pages > 0);
            assert_eq!(series.l1.touched_parts, parts);
            assert_eq!(series.l1.archive_bindings, parts);
            assert_eq!(series.l1.archived_parts, parts);
            assert_eq!(series.l1.local_parts, 0);
            assert_eq!(series.l1.backfill_bytes, bytes);
            assert_eq!(
                series.samples,
                points
                    .into_iter()
                    .map(|(ts, n)| point(SHARED, ts, n))
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn reused_address_unconfirmed_gaps_and_a_confirmed_empty_millisecond_stay_distinct() {
    let first = PodPlacement {
        until_ms: Some(12),
        ..OLD
    };
    let other = PodPlacement {
        from_ms: 12,
        until_ms: Some(16),
        ..NEW
    };
    let empty = PodPlacement {
        from_ms: 17,
        until_ms: Some(18),
        ..OLD
    };
    let unbound = PodPlacement {
        instance: "10.0.0.3:80",
        from_ms: 18,
        until_ms: Some(19),
        ..OLD
    };
    let tail = PodPlacement {
        from_ms: 19,
        until_ms: None,
        ..NEXT
    };
    let store = with_paths(&[tail, unbound, empty, other, first]);
    let mut request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    let read = |req| {
        index.query_tiered_pod_segments(
            &store.pool,
            &store.history,
            req,
            store.source(),
            BUDGET,
            store.clock.as_ref(),
        )
    };
    request.window.range = range(11, i64::MAX);
    let out = read(request).unwrap();
    check_ordinary(
        &store,
        request,
        out.segments
            .iter()
            .map(|s| (s.placement, s.series.samples.as_slice())),
    );
    assert_eq!(
        out.segments.iter().map(|s| s.covered).collect::<Vec<_>>(),
        [range(11, 11), range(17, 17), range(19, i64::MAX)]
    );
    assert_eq!(
        out.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(12, 16), range(18, 18)]
    );
    assert_eq!(out.segments[0].series.samples, [point(SHARED, 11, 1)]);
    assert_eq!(out.segments[1].placement, empty);
    assert!(out.segments[1].series.samples.is_empty());
    assert_eq!(out.segments[2].placement, tail);
    assert_eq!(
        out.segments[2].series.samples.last(),
        Some(&point(SHARED, 30, 1))
    );

    // 18 has placement history but no matching series. At 16 there is a
    // staging sample but no owner. Only 17 is a confirmed empty grant.
    for gap in [range(18, 18), range(12, 16)] {
        request.window.range = gap;
        assert_eq!(
            read(request).unwrap_err(),
            Error::Pod(ColdPodError::UnknownBinding)
        );
    }
    request.window.range = range(12, 16);
    request.pod_uid = other.pod_uid;
    let middle = read(request).unwrap();
    assert_eq!(middle.segments[0].placement, other);
    assert_eq!(
        middle.segments[0].series.samples,
        store.ordinary(request, other)
    );
    assert_eq!(middle.segments[0].series.samples.len(), 4);
    assert_eq!(
        middle.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(16, 16)]
    );
}

#[test]
fn the_earlier_path_can_have_a_higher_physical_id() {
    let former = PodPlacement {
        pod: "api-before",
        instance: "10.0.0.2:80",
        from_ms: 8,
        until_ms: Some(10),
        ..OLD
    };
    let store = with_paths(&[OLD, former]);
    let id = SeriesId(11);
    let seq = TabletSeq(7);
    let labels = [
        ("__name__", "requests"),
        ("cluster", "east"),
        ("instance", former.instance),
        ("namespace", OWNER.namespace),
        ("pod", former.pod),
        ("pod_uid", former.pod_uid),
    ]
    .map(|(name, value)| CanonicalLabel::new(name, value).unwrap());
    let def = SeriesDef::new(
        OWNER.scope,
        id,
        labels.into(),
        OriginSeq::new(EPOCH, seq, 0),
    )
    .unwrap();
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id: OWNER.scope,
        sub_batch_id: SubBatchId(seq.0.into()),
        payload_sha256: [7; 32],
        inline_series_defs: vec![def],
        samples: vec![point(id, 9, 7), point(id, 10, 7)],
        exemplars: vec![],
        piggybacked_committed_seq: seq,
    };
    let ack = store
        .pool
        .lock()
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame],
        });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    let mut request = store.request(OLD.pod_uid);
    request.window.range = range(9, 10);
    let out = store
        .index(request.window.watermark)
        .query_tiered_pod_segments(
            &store.pool,
            &store.history,
            request,
            store.source(),
            BUDGET,
            store.clock.as_ref(),
        )
        .unwrap();
    check_ordinary(
        &store,
        request,
        out.segments
            .iter()
            .map(|s| (s.placement, s.series.samples.as_slice())),
    );
    assert_eq!(out.segments.len(), 2);
    assert_eq!(out.segments[0].series.samples, [point(id, 9, 7)]);
    assert_eq!(out.segments[1].series.samples, [point(SHARED, 10, 1)]);
    assert_eq!(out.segments[0].series.staging_rows, 1);
    assert_eq!(out.segments[1].series.l1.archived_parts, 1);
    assert_eq!(out.unconfirmed_ranges().next(), None);
}

#[test]
fn rejects_overlapping_ids_and_inconsistent_ownership_before_any_get() {
    // The explicit node label for "contradiction" agrees only on the first path.
    let first = PodPlacement {
        node_uid: NEW.node_uid,
        ..OLD
    };
    let last = PodPlacement {
        node_uid: OLD.node_uid,
        ..NEXT
    };
    let store = with_paths(&[first, last]);
    let original = store.request(OLD.pod_uid);
    let index = store.index(original.window.watermark);
    let reject = |req| {
        index
            .query_tiered_pod_segments(
                &store.pool,
                &store.history,
                req,
                store.source(),
                BUDGET,
                store.clock.as_ref(),
            )
            .unwrap_err()
    };
    let mut request = original;
    request.metric = "cpu";
    assert_eq!(reject(request), Error::Pod(ColdPodError::MultipleSeries));
    request.metric = "contradiction";
    assert_eq!(reject(request), Error::from(EntityError::AmbiguousHistory));
    for metric in ["requests.*", "future"] {
        request.metric = metric;
        assert_eq!(reject(request), Error::Pod(ColdPodError::UnknownBinding));
    }
    for alias in [OLD.pod, OLD.instance] {
        assert_eq!(
            reject(store.request(alias)),
            Error::Pod(ColdPodError::UnknownBinding)
        );
    }
    request = original;
    request.owner.namespace = "other";
    assert_eq!(reject(request), Error::from(EntityError::ScopeMismatch));
    request = original;
    request.window.scope_id = OTHER;
    assert_eq!(reject(request), Error::from(EntityError::ScopeMismatch));
    request.owner.scope = OTHER;
    assert_eq!(reject(request), Error::from(EntityError::ScopeMismatch));
    request = original;
    request.window.watermark = ReadWatermark::new(EPOCH, TabletSeq(4));
    assert_eq!(
        reject(request),
        Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
            ColdIndexError::StaleIndex
        )))
    );
    for cut in [
        ReadWatermark::new(EPOCH, TabletSeq(6)),
        ReadWatermark::new(Epoch(2), TabletSeq(5)),
    ] {
        request.window.watermark = cut;
        assert_eq!(reject(request), Error::Pod(ColdPodError::StaleSnapshot));
    }
    assert!(store.take_gets().is_empty());
}

#[test]
fn require_complete_storage_inside_the_later_grant_but_not_in_a_history_gap() {
    // with_gap(Some(_)) starts after the backfill cut. The first two appends
    // are archived, then the foreign and shared L0 writes precede staging.
    let backfill_cut = TabletSeq::FIRST.0;
    let archived_seq = backfill_cut + 1;
    let staged_seq = backfill_cut + 5;
    for gap in [range(20, 21), range(22, 22)] {
        let mut store = Store::with_gap(Some(gap));
        let later = PodPlacement {
            from_ms: 22,
            ..NEXT
        };
        store.history = EntityHistory::build(OWNER, &[OLD, later], ENTITY_BYTES).unwrap();
        let request = store.request(OLD.pod_uid);
        assert_eq!(
            request.window.watermark,
            ReadWatermark::new(EPOCH, TabletSeq(staged_seq))
        );
        let result = store
            .index(request.window.watermark)
            .query_tiered_pod_segments(
                &store.pool,
                &store.history,
                request,
                store.source(),
                BUDGET,
                store.clock.as_ref(),
            );
        if gap.min_ts == 22 {
            assert!(matches!(
                result,
                Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
                    WindowQueryError::Contract(ContractError::CoverageGap(_))
                ))))
            ));
        } else {
            let out = result.unwrap();
            assert_eq!(out.segments.len(), 2);
            assert_eq!(
                out.unconfirmed_ranges().collect::<Vec<_>>(),
                [range(9, 9), gap, range(30, 30)]
            );
            assert_eq!(
                out.segments[1].series.samples,
                [
                    point(SHARED, 22, staged_seq),
                    point(SHARED, 29, archived_seq)
                ]
            );
        }
    }
}

#[test]
fn a_later_missing_receipt_bad_archive_or_missing_l0_discards_the_whole_read() {
    let first = PodPlacement {
        until_ms: Some(12),
        ..OLD
    };
    let last = PodPlacement {
        from_ms: 12,
        ..NEXT
    };
    let store = with_paths(&[first, last]);
    let request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    let mut partial = store.receipts.clone();
    let (_, b) = partial.pop_last().unwrap();
    let a = partial.first_key_value().unwrap().1.clone();
    let read = |root, receipts| {
        index.query_tiered_pod_segments(
            &store.pool,
            &store.history,
            request,
            ColdWindowSource {
                local_root: root,
                tier: &store.tier,
                receipts,
            },
            BUDGET,
            store.clock.as_ref(),
        )
    };
    let local = store.root.path();
    let projection = store.projection.path();
    assert_eq!(
        read(local, &partial).unwrap_err(),
        Error::Pod(ColdPodError::MissingReceipt)
    );
    assert!(store.take_gets().is_empty());
    assert!(matches!(
        read(projection, &partial),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument(_))
        ))))
    ));
    assert_eq!(store.take_gets(), [a.clone()]);
    let path = store.objects.path().join(b.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert!(matches!(
        read(projection, &store.receipts),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        ))))
    ));
    let both = [a.clone(), a.clone(), b];
    assert_eq!(store.take_gets(), both);
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        read(projection, &store.receipts),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::StorageIo(_))
        ))))
    ));
    assert_eq!(store.take_gets(), both);

    // The L0 section starts at 14. Only the second grant needs its file.
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
    assert_eq!(read(projection, &store.receipts).unwrap().segments.len(), 2);
    assert_eq!(store.take_gets(), both);
    let part = store.pool.lock().l0_parts(TABLET).unwrap()[0].part_id;
    fs::remove_file(local.join(l0_part_filename(part))).unwrap();
    assert!(matches!(
        read(projection, &store.receipts),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::StorageIo(_))
        ))))
    ));
    assert_eq!(store.take_gets(), [a]);
}

#[test]
fn a_publication_during_the_last_get_invalidates_the_first_grant_too() {
    // Arm the real object observer only after the first grant's two GETs.
    // It also asserts that the pool lock is free on each GET.
    struct Arm<'a>(&'a Store, u64);
    impl Clock for Arm<'_> {
        fn now(&self) -> MonoInstant {
            let mut probe = self.0.probe.lock();
            if probe.gets.len() == 2 && probe.change.is_none() {
                probe.change = Some(Change::SealL0(self.1));
            }
            self.0.clock.now()
        }
    }
    let store = with_paths(&[OLD, NEXT]);
    let request = store.request(OLD.pod_uid);
    let manifest = store.pool.lock().manifest_seq();
    let id = store.pool.lock().l0_parts(TABLET).unwrap()[0].part_id;
    let result = store
        .index(request.window.watermark)
        .query_tiered_pod_segments(
            &store.pool,
            &store.history,
            request,
            store.source(),
            BUDGET,
            &Arm(&store, id),
        );
    assert_eq!(
        result.unwrap_err(),
        Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
            ColdIndexError::StaleIndex
        )))
    );
    assert_eq!(store.take_gets().len(), 3);
    assert_ne!(store.pool.lock().manifest_seq(), manifest);
    assert_eq!(
        store.request(OLD.pod_uid).window.watermark,
        request.window.watermark
    );
}

#[test]
fn a_directory_fork_between_grants_or_after_the_last_inner_check_is_stale() {
    struct Fork<'a>(&'a Store, usize);
    impl Clock for Fork<'_> {
        fn now(&self) -> MonoInstant {
            let mut probe = self.0.probe.lock();
            if probe.gets.len() == self.1 {
                probe.gets.clear();
                drop(probe);
                let mut guard = self
                    .0
                    .pool
                    .try_lock()
                    .expect("inner reader still holds pool");
                append(&mut guard, OWNER.scope, &[FORK], &[(FORK, 18)], false);
            }
            self.0.clock.now()
        }
    }
    for after in [2, 3] {
        let store = with_paths(&[OLD, NEXT]);
        let request = store.request(OLD.pod_uid);
        let directory = store
            .pool
            .lock()
            .secondary_directory(TABLET, EPOCH)
            .unwrap();
        let result = store
            .index(request.window.watermark)
            .query_tiered_pod_segments(
                &store.pool,
                &store.history,
                request,
                store.source(),
                BUDGET,
                &Fork(&store, after),
            );
        assert_eq!(result.unwrap_err(), Error::Pod(ColdPodError::StaleSnapshot));
        assert!(store.take_gets().is_empty());
        assert_eq!(
            store.request(OLD.pod_uid).window.watermark,
            request.window.watermark
        );
        assert!(!Arc::ptr_eq(
            &directory,
            &store
                .pool
                .lock()
                .secondary_directory(TABLET, EPOCH)
                .unwrap()
        ));
    }
}

#[test]
fn repeated_files_planner_work_and_samples_share_one_allowance() {
    let store = with_paths(&[OLD, NEXT]);
    let request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    let read = |budget| {
        index.query_tiered_pod_segments(
            &store.pool,
            &store.history,
            request,
            store.source(),
            budget,
            store.clock.as_ref(),
        )
    };
    let baseline = read(BUDGET).unwrap();
    let first = baseline.segments[0].series.l1;
    let second = baseline.segments[1].series.l1;
    assert_eq!(store.take_gets().len(), 3);
    assert!(first.index_blocks > 0 && second.index_blocks > 0);
    // Two L0 reads and three L1 reads, even though there are only three
    // distinct files in the pool. Each individual grant fits smaller limits.
    let mut exact = BUDGET;
    exact.max_segments = 2;
    exact.query.max_examined_parts = first.examined_parts + second.examined_parts;
    exact.query.max_index_blocks = first.index_blocks + second.index_blocks;
    exact.query.max_candidates = 3;
    exact.window.max_parts = 5;
    exact.max_scan_bytes = 5 * exact.window.max_part_bytes;
    exact.max_backfill_parts = 3;
    exact.window.max_backfill_bytes = first.backfill_bytes + second.backfill_bytes;
    exact.max_samples = 12;
    assert_eq!(read(exact).unwrap().segments.len(), 2);
    assert_eq!(store.take_gets().len(), 3);

    let mut coarse = exact;
    coarse.query.max_index_blocks = first.index_blocks;
    let out = read(coarse).unwrap();
    assert_eq!(out.segments[1].series.l1.index_blocks, 0);
    assert_eq!(out.segments[1].series.l1.unverified_parts, 1);
    assert_eq!(
        out.segments[1].series.samples,
        baseline.segments[1].series.samples
    );
    assert_eq!(store.take_gets().len(), 3);

    let mut short = exact;
    short.max_samples -= 1;
    assert_eq!(read(short).unwrap_err(), Error::SampleLimit);
    assert_eq!(store.take_gets().len(), 3);
    let mut headers = exact;
    headers.query.max_examined_parts -= 1;
    let mut candidates = exact;
    candidates.query.max_candidates -= 1;
    let mut parts = exact;
    parts.window.max_parts -= 1;
    let mut scans = exact;
    scans.max_scan_bytes -= 1;
    for budget in [headers, candidates, parts, scans] {
        assert_eq!(
            read(budget).unwrap_err(),
            Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
                ColdIndexError::QueryBudget
            )))
        );
        assert_eq!(store.take_gets().len(), 2);
    }
    let mut gets = exact;
    gets.max_backfill_parts -= 1;
    let mut bytes = exact;
    bytes.window.max_backfill_bytes -= 1;
    for budget in [gets, bytes] {
        assert!(matches!(
            read(budget),
            Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
                WindowQueryError::Contract(ContractError::InvalidArgument(_))
            ))))
        ));
        assert_eq!(store.take_gets().len(), 2);
    }
}

#[test]
fn admission_hidden_costs_and_absolute_deadline_apply_to_the_whole_read() {
    let store = with_paths(&[OLD, NEXT]);
    let request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    let reject = |budget| {
        index
            .query_tiered_pod_segments(
                &store.pool,
                &store.history,
                request,
                store.source(),
                budget,
                store.clock.as_ref(),
            )
            .unwrap_err()
    };
    let mut short = BUDGET;
    short.max_segments = 1;
    assert_eq!(reject(short), Error::SegmentLimit);
    short = BUDGET;
    short.build.max_entity_bytes = 0;
    assert_eq!(reject(short), Error::from(EntityError::Budget));
    let mut index_bytes = BUDGET;
    index_bytes.build.index.max_index_bytes = index.bytes() - 1;
    let mut catalog = BUDGET;
    catalog.build.index.max_catalog_parts = 2;
    let mut staging = BUDGET;
    staging.build.max_staging_rows = 0;
    for budget in [index_bytes, catalog, staging] {
        assert_eq!(
            reject(budget),
            Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
                ColdIndexError::BuildBudget
            )))
        );
    }
    let mut rows = BUDGET;
    rows.window.max_selected_rows = 40;
    let mut payload = BUDGET;
    payload.window.max_payload_bytes = 1;
    for budget in [rows, payload] {
        assert_eq!(
            reject(budget),
            Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
                ColdIndexError::QueryBudget
            )))
        );
    }
    assert!(store.take_gets().is_empty());
    short = BUDGET;
    short.window.max_series_quota = 8;
    assert!(matches!(
        reject(short),
        Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        )))
    ));
    assert!(!store.take_gets().is_empty());

    // One nanosecond per real GET. Expire at admission, after the first
    // grant and after the last GET, including the exact deadline instant.
    for n in [0, 2, 3] {
        let mut timed = BUDGET;
        timed.deadline = store.clock.now().saturating_add_ns(n);
        assert_eq!(reject(timed), Error::DeadlineExceeded);
        assert_eq!(store.take_gets().len() as u64, n);
    }
}
