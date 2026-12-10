use super::*;
use std::sync::mpsc;

fn rows<F: Fs + Clone + 'static>(
    view: &ReadView<F>,
    range: std::ops::RangeInclusive<i64>,
    budget: &mut ExportBudget,
) -> Result<Vec<(u64, i64, f64, i64)>> {
    let mut out = Vec::new();
    let matchers = parse_selector(r#"{job="j", absent=""}"#).unwrap();
    view.export_with_start_timestamps_bounded(
        &matchers,
        *range.start(),
        *range.end(),
        budget,
        |series, timestamps, values, starts| {
            let mut labels = Vec::new();
            series.labels(&mut labels);
            assert!(labels.contains(&(b"job".as_slice(), b"j".as_slice())));
            for ((&time, value), &start) in timestamps.iter().zip(values).zip(starts) {
                let SampleValue::Float(value) = value else {
                    panic!("expected float")
                };
                out.push((series.id(), time, *value, start));
            }
            Ok(())
        },
    )?;
    Ok(out)
}

#[test]
fn successive_read_views_pin_their_own_winner() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), dir.path(), cfg_manual()).unwrap();
    let mut acked = Oracle::new();
    write(&store, &[(0, T0, 1.0)], &mut acked).unwrap();
    let first = store.read_view();
    write(&store, &[(0, T0, 2.0)], &mut acked).unwrap();
    let second = store.read_view();
    let read = |view| rows(view, T0..=T0, &mut ExportBudget::new(1, 2)).unwrap();
    assert_eq!(read(&first), [(0, T0, 1.0, 0)]);
    assert_eq!(
        read(&second),
        [(0, T0, 2.0, 0)],
        "fresh view sees latest write"
    );
}

#[test]
fn pinned_read_view_counts_rows_and_present_series_across_handoffs() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), dir.path(), cfg_manual()).unwrap();
    let empty = store.read_view();
    let mut oracle = Oracle::new();
    write(
        &store,
        &[(0, T0, 1.0), (1, T0 - 1, 11.0), (1, T0 + 1, 12.0)],
        &mut oracle,
    )
    .unwrap();
    store.checkpoint().unwrap();
    write(&store, &[(0, T0, 2.0)], &mut oracle).unwrap();
    store.checkpoint().unwrap();
    let disk_pages: u64 = store
        .persisted_part_view()
        .iter()
        .map(|p| p.page_count)
        .sum();
    write(&store, &[(0, T0, 3.0)], &mut oracle).unwrap();
    store.seal().unwrap();
    write(
        &store,
        &[(0, T0, 4.0), (2, T0 - 1, 20.0), (2, T0 + 2, 21.0)],
        &mut oracle,
    )
    .unwrap();

    let view = std::thread::scope(|scope| {
        let wait = Duration::from_secs(10);
        let (entered, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let db = &store;
        let seal = scope.spawn(move || {
            AFTER_SEAL_CUT.set(Some(Box::new(move || {
                entered.send(()).unwrap();
                resume.recv_timeout(wait).unwrap();
            })));
            db.seal().unwrap();
        });
        ready.recv_timeout(wait).unwrap();

        let labels = labels_of(0);
        let mut batch = Batch::default();
        batch
            .push_mixed_series_with_starts(
                labels.iter().map(|(n, v)| (n.as_slice(), v.as_slice())),
                [(T0, 5.0)],
                [],
                &[T0 - 10],
            )
            .unwrap();
        store.ingest(&mut batch).unwrap();
        write(&store, &[(3, T0 + 1, 30.0), (3, T0 - 2, 31.0)], &mut oracle).unwrap();
        let view = store.read_view();
        release.send(()).unwrap();
        seal.join().unwrap();
        view
    });

    // Five stored versions across disk, memory, sealing and staging consume
    // one series slot and return one sample with the winning start timestamp.
    let expected = [(0, T0, 5.0, T0 - 10)];
    assert_eq!(
        rows(&view, T0..=T0, &mut ExportBudget::new(1, 5)).unwrap(),
        expected
    );
    assert!(matches!(
        rows(&view, T0..=T0, &mut ExportBudget::new(1, 4)),
        Err(Error::ReadLimit(
            "too many sample rows in the selected range"
        ))
    ));
    assert!(matches!(
        rows(&view, T0..=T0 + 1, &mut ExportBudget::new(1, 10)),
        Err(Error::ReadLimit("too many selected series"))
    ));
    assert_eq!(
        rows(&view, T0 + 1..=T0 + 1, &mut ExportBudget::new(2, 2)).unwrap(),
        [(1, T0 + 1, 12.0, 0), (3, T0 + 1, 30.0, 0)]
    );
    assert!(rows(&view, T0 + 3..=T0 + 3, &mut ExportBudget::new(0, 0))
        .unwrap()
        .is_empty());

    // The older Store API still limits candidate series for its callers.
    let matchers = parse_selector(r#"{job="j"}"#).unwrap();
    assert!(matches!(
        store.export_typed_bounded(
            &matchers,
            T0,
            T0,
            &mut ExportBudget::new(1, 5),
            |_, _, _| unreachable!()
        ),
        Err(Error::ReadLimit("too many selected series"))
    ));

    // Both a late write to an existing ID and a new series are excluded. An
    // old disk part also remains readable after the live store unlinks it.
    write(&store, &[(0, T0, 6.0), (4, T0, 40.0)], &mut oracle).unwrap();
    store.checkpoint().unwrap();
    assert_eq!(store.merge(true).unwrap(), 1);

    let empty = empty.head_status();
    assert_eq!((empty.min_time, empty.max_time), (i64::MAX, i64::MIN));
    assert_eq!(empty.posting_count(b"job", b"j"), 0);
    assert_eq!(empty.postings().count(), 0);
    let status = view.head_status();
    // Staging and the in-flight seal supply the extrema. Only the disk parts
    // and the one published memory part contribute pages at this cut.
    assert_eq!((status.min_time, status.max_time), (T0 - 2, T0 + 2));
    assert_eq!(status.page_count, disk_pages + 1);
    assert_eq!(status.num_series, 4);
    assert_eq!(status.posting_count(b"job", b"j"), 4);
    assert_eq!(status.posting_count(b"series_id", b"4"), 0);
    assert_eq!(status.posting_count(b"job", b""), 0);
    assert_eq!(status.posting_count(b"", b"j"), 0);
    assert!(!status
        .postings()
        .any(|(name, value, _)| name == b"series_id" && value == b"4"));
    assert_eq!(store.head_status().posting_count(b"job", b"j"), 5);

    assert_eq!(
        rows(&view, T0..=T0, &mut ExportBudget::new(1, 5)).unwrap(),
        expected
    );
    assert_eq!(
        rows(&store.read_view(), T0..=T0, &mut ExportBudget::new(2, 2)).unwrap(),
        [(0, T0, 6.0, 0), (4, T0, 40.0, 0)]
    );

    // ID 1 gains its first sample at T0 after the cut. ID 4 only exists in
    // the live head, and ID 2 still has a real sample in the pinned seal.
    write(&store, &[(1, T0, 13.0)], &mut oracle).unwrap();
    store.seal().unwrap();
    let at = |ts| {
        let selection = view
            .discover_metadata(&[], ts..=ts, &mut DiscoveryBudget::new(4, 20))
            .unwrap();
        selection.values(b"series_id")
    };
    assert_eq!(at(T0), [b"0".to_vec()]);
    assert_eq!(at(T0 - 1), [b"1".to_vec(), b"2".to_vec()]);
}

#[test]
fn pinned_discovery_shares_candidate_and_row_limits_across_stores() {
    let store_a = Store::open(CrashFs::new(), Path::new("/a"), cfg_manual()).unwrap();
    let store_b = Store::open(CrashFs::new(), Path::new("/b"), cfg_manual()).unwrap();
    let mut oracle = Oracle::new();
    write(&store_a, &[(0, T0, 1.0), (0, T0 + 3, 2.0)], &mut oracle).unwrap();
    store_a.seal().unwrap();
    write(&store_b, &[(9, T0, 3.0)], &mut oracle).unwrap();
    let a = store_a.read_view();
    let b = store_b.read_view();
    let selectors = [
        parse_selector(r#"{job="j", absent=""}"#).unwrap(),
        parse_selector(r#"{series_id="0"}"#).unwrap(),
    ];
    let discover = |view: &ReadView<CrashFs>, budget: &mut DiscoveryBudget| {
        view.discover_metadata(&selectors, T0..=T0, budget)
    };

    let mut budget = DiscoveryBudget::new(1, 3);
    discover(&a, &mut budget).unwrap();
    assert!(matches!(
        discover(&b, &mut budget),
        Err(Error::ReadLimit("too many discovery candidates"))
    ));
    let mut budget = DiscoveryBudget::new(2, 2);
    discover(&a, &mut budget).unwrap();
    assert!(matches!(
        discover(&b, &mut budget),
        Err(Error::ReadLimit("too many rows visited by discovery"))
    ));
    let mut budget = DiscoveryBudget::new(2, 3);
    let selected_a = discover(&a, &mut budget).unwrap();
    let selected_b = discover(&b, &mut budget).unwrap();
    assert_eq!(
        selected_a.iter().map(SeriesRef::id).collect::<Vec<_>>(),
        [0]
    );
    assert_eq!(
        selected_b.iter().map(SeriesRef::id).collect::<Vec<_>>(),
        [0]
    );
    assert_eq!(selected_a.values(b"series_id"), [b"0".to_vec()]);
    assert_eq!(selected_b.values(b"series_id"), [b"9".to_vec()]);
}

#[test]
fn pinned_read_view_uses_the_captured_retired_catalog_prefix() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let store = Store::open(fs.clone(), root, cfg_manual()).unwrap();
    let mut oracle = Oracle::new();
    write(&store, &[(0, T0, 1.0), (1, T0, 2.0)], &mut oracle).unwrap();
    store.checkpoint().unwrap();
    let resident = store.read_view();
    evict_checkpointed_head(&store);
    let retired = store.read_view();

    // ID 0 now exists in both the resident head and the catalog, and ID 2
    // first exists only in the resident head. Retire the index again before
    // loading either pin's cold catalog.
    write(&store, &[(0, T0, 4.0), (2, T0, 3.0)], &mut oracle).unwrap();
    let reentered = store.read_view();
    store.checkpoint().unwrap();
    evict_checkpointed_head(&store);

    let status = resident.head_status();
    assert_eq!(status.posting_count(b"job", b"j"), 2);
    assert_eq!(status.posting_count(b"series_id", b"1"), 1);
    assert_eq!(status.posting_count(b"series_id", b"2"), 0);
    let status = retired.head_status();
    assert_eq!(status.num_series, 0);
    assert_eq!(status.posting_count(b"job", b"j"), 0);
    assert_eq!((status.min_time, status.max_time), (T0, T0));
    let status = reentered.head_status();
    assert_eq!(status.posting_count(b"series_id", b"1"), 0);
    assert_eq!(status.posting_count(b"series_id", b"2"), 1);

    for view in [&resident, &retired] {
        assert_eq!(
            rows(view, T0..=T0, &mut ExportBudget::new(2, 2)).unwrap(),
            [(0, T0, 1.0, 0), (1, T0, 2.0, 0)]
        );
    }
    assert_eq!(
        rows(&reentered, T0..=T0, &mut ExportBudget::new(3, 4)).unwrap(),
        [(0, T0, 4.0, 0), (1, T0, 2.0, 0), (2, T0, 3.0, 0)]
    );

    let discover = |view: &ReadView<CrashFs>, candidates, rows| {
        view.discover_metadata(&[], T0..=T0, &mut DiscoveryBudget::new(candidates, rows))
    };
    for view in [&resident, &retired] {
        let selection = discover(view, 2, 2).unwrap();
        assert_eq!(
            selection.values(b"series_id"),
            [b"0".to_vec(), b"1".to_vec()]
        );
        assert_eq!(selection.iter().count(), 2);
    }
    let selection = discover(&reentered, 3, 4).unwrap();
    assert_eq!(
        selection.values(b"series_id"),
        [b"0".to_vec(), b"1".to_vec(), b"2".to_vec()]
    );
    assert_eq!(selection.iter().count(), 3);
    assert!(matches!(
        discover(&reentered, 2, 10),
        Err(Error::ReadLimit("too many discovery candidates"))
    ));
    // Reusing this retired identity needs just one samples frame and survives a fresh open.
    let before = store.stats().next_lsn;
    write(&store, &[(0, T0 + 1, 22.0)], &mut oracle).unwrap();
    assert_eq!(store.stats().next_lsn - before, 1);
    let reopened = Store::open(fs.crash_image().recover(), root, cfg_manual()).unwrap();
    assert_eq!(read_all(&reopened), oracle);
    let points = rows(
        &reopened.read_view(),
        T0 + 1..=T0 + 1,
        &mut ExportBudget::new(1, 1),
    )
    .unwrap();
    assert_eq!(points, [(0, T0 + 1, 22.0, 0)]);
}

#[test]
fn p1_only_present_series_uses_last_slot() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), dir.path(), cfg_manual()).unwrap();
    write(
        &store,
        &[(0, T0, 5.0), (1, T0 - 1, 2.0)],
        &mut Oracle::new(),
    )
    .unwrap();
    let view = store.read_view();
    let result = rows(&view, T0..=T0, &mut ExportBudget::new(1, 2)).expect("one present series");
    assert_eq!(result, [(0, T0, 5.0, 0)]);
}
