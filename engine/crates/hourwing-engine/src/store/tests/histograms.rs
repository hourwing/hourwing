use super::replica::{enrollment, identity};
use super::*;
use crate::part::PAGE_MAX_SAMPLES;
use hourwing_remote::histogram::{
    HistogramCounts, ResetHint, Span, CUSTOM_BUCKETS_SCHEMA, STALE_NAN_BITS,
};

fn integer() -> Histogram {
    // Above the exact integer range of f64, with independent deltas on each side.
    let n = (1 << 53) + 3;
    Histogram {
        schema: 2,
        zero_threshold: 0.125,
        sum: -0.0,
        reset_hint: ResetHint::No,
        positive_spans: vec![Span {
            offset: -2,
            length: 2,
        }],
        negative_spans: vec![Span {
            offset: 1,
            length: 1,
        }],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: n as u64 + 12,
            zero_count: 3,
            positive_deltas: vec![n, -n + 4],
            negative_deltas: vec![5],
        },
    }
}

fn custom() -> Histogram {
    Histogram {
        schema: CUSTOM_BUCKETS_SCHEMA,
        zero_threshold: 0.0,
        sum: f64::from_bits(STALE_NAN_BITS),
        reset_hint: ResetHint::Gauge,
        positive_spans: vec![Span {
            offset: 0,
            length: 3,
        }],
        negative_spans: vec![],
        custom_values: vec![0.25, 10.0],
        counts: HistogramCounts::Float {
            count: 6.25,
            zero_count: -0.0,
            positive_counts: vec![1.25, 3.5, 1.5],
            negative_counts: vec![],
        },
    }
}

fn labels_ref(labels: &[(Vec<u8>, Vec<u8>)]) -> impl Iterator<Item = Label<'_>> {
    labels.iter().map(|(k, v)| (&k[..], &v[..]))
}

fn wire(ts: i64, histogram: &Histogram) -> Vec<u8> {
    let mut out = Vec::new();
    encode_sample(ts, histogram, &mut out);
    out
}

#[derive(Debug, PartialEq)]
enum Exact {
    Float(u64),
    Histogram(Vec<u8>),
}

fn hist(ts: i64, histogram: &Histogram) -> Exact {
    Exact::Histogram(wire(ts, histogram))
}

type ExactExport = BTreeMap<Vec<(Vec<u8>, Vec<u8>)>, BTreeMap<i64, Exact>>;

fn typed<F: Fs + Clone + 'static>(store: &Store<F>) -> ExactExport {
    let mut found = BTreeMap::new();
    store
        .export_typed_bounded(
            &[],
            i64::MIN,
            i64::MAX,
            &mut ExportBudget::new(64, 100_000),
            |series, ts, values| {
                let mut labels = Vec::new();
                series.labels(&mut labels);
                let key = labels
                    .iter()
                    .map(|&(k, v)| (k.to_vec(), v.to_vec()))
                    .collect::<Vec<_>>();
                let run = ts
                    .iter()
                    .zip(values)
                    .map(|(&t, value)| {
                        (
                            t,
                            match value {
                                SampleValue::Float(v) => Exact::Float(v.to_bits()),
                                SampleValue::Histogram(h) => hist(t, h),
                            },
                        )
                    })
                    .collect::<BTreeMap<_, _>>();
                assert_eq!(run.len(), ts.len());
                assert!(found.insert(key, run).is_none());
                Ok(())
            },
        )
        .unwrap();
    found
}

fn samples_with_starts<F: Fs + Clone + 'static>(store: &Store<F>) -> Vec<(i64, Exact, i64)> {
    let mut found = Vec::new();
    store
        .export_with_start_timestamps_bounded(
            &[],
            i64::MIN,
            i64::MAX,
            &mut ExportBudget::new(1, 64),
            |_, times, values, starts| {
                assert_eq!(times.len(), values.len());
                assert_eq!(times.len(), starts.len());
                found.extend(
                    times
                        .iter()
                        .zip(values)
                        .zip(starts)
                        .map(|((&ts, value), &start)| {
                            let value = match value {
                                SampleValue::Float(value) => Exact::Float(value.to_bits()),
                                SampleValue::Histogram(h) => hist(ts, h),
                            };
                            (ts, value, start)
                        }),
                );
                Ok(())
            },
        )
        .unwrap();
    found
}

fn submit<F: Fs + Clone + 'static>(store: &Store<F>, batch: &mut Batch<'_>) {
    let lsn = store.ingest(batch).unwrap().unwrap();
    store.wait_durable(lsn).unwrap();
}

#[test]
fn discovery_checks_interior_timestamps_in_columnar_and_typed_pages() {
    let store = Store::open(CrashFs::new(), Path::new("/db"), cfg_manual()).unwrap();
    let (a, b, c) = (labels_of(0), labels_of(1), labels_of(2));
    let mut batch = Batch::default();
    let center = -1_000;
    let floats = [(center - 4, 1.0), (center, 2.0), (center + 4, 3.0)];
    batch.push_series(labels_ref(&a), floats);
    batch.push_series(labels_ref(&b), floats);
    batch
        .push_mixed_series_with_starts(
            labels_ref(&c),
            [(center - 4, 1.0), (center + 4, 3.0)],
            [(center, integer())],
            &[center - 10; 3],
        )
        .unwrap();
    submit(&store, &mut batch);
    assert!(store.checkpoint().unwrap());
    let view = store.read_view();
    let selectors = [
        parse_selector(r#"{series_id=~"0|1"}"#).unwrap(),
        parse_selector(r#"{series_id=~"1|2"}"#).unwrap(),
    ];

    assert!(matches!(
        view.discover_metadata(&selectors, center..=center, &mut DiscoveryBudget::new(3, 8)),
        Err(Error::ReadLimit("too many rows visited by discovery"))
    ));
    for endpoint in [center - 4, center, center + 4] {
        let found = view
            .discover_metadata(
                &selectors,
                endpoint..=endpoint,
                &mut DiscoveryBudget::new(3, 9),
            )
            .unwrap();
        assert_eq!(
            found.values(b"series_id"),
            [b"0".to_vec(), b"1".to_vec(), b"2".to_vec()]
        );
    }
    let gap = view
        .discover_metadata(
            &selectors,
            center + 1..=center + 3,
            &mut DiscoveryBudget::new(3, 9),
        )
        .unwrap();
    assert_eq!(gap.iter().count(), 0);
}

#[test]
fn mixed_values_are_indexed_and_last_write_wins_across_staging_seal_and_merge() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), tmp.path(), cfg_manual()).unwrap();
    let mut old = Oracle::new();
    write(&store, &[(0, T0, 1.0), (0, T0 + 1, 2.0)], &mut old).unwrap();
    assert!(store.checkpoint().unwrap());
    let old_part = &store.persisted_parts()[0];
    assert_eq!(
        (
            old_part.version,
            old_part.num_float_samples,
            old_part.num_histogram_samples
        ),
        (1, 2, 0)
    );

    let (a, b) = (labels_of(0), labels_of(1));
    let mut batch = Batch::default();
    batch.push_mixed_series(
        labels_ref(&a),
        [(T0, 8.0), (T0 + 1, 9.0), (T0 + 3, -0.0)],
        [
            (T0, custom()),
            (T0, integer()),
            (T0 + 1, custom()),
            (T0 + 2, custom()),
        ],
    );
    batch.push_series(
        labels_ref(&a),
        [(T0 + 1, f64::from_bits(0x7ff8_0000_0000_0042))],
    );
    batch.push_mixed_series(labels_ref(&b), [], [(T0 + 6, integer())]);
    assert_eq!(batch.n_samples(), 9);
    submit(&store, &mut batch);
    batch.clear();
    assert_eq!(batch.n_samples(), 0);
    assert!(!batch.has_histograms());

    let expected = BTreeMap::from([
        (
            a.clone(),
            BTreeMap::from([
                (T0, hist(T0, &integer())),
                (T0 + 1, Exact::Float(0x7ff8_0000_0000_0042)),
                (T0 + 2, hist(T0 + 2, &custom())),
                (T0 + 3, Exact::Float((-0.0_f64).to_bits())),
            ]),
        ),
        (
            b.clone(),
            BTreeMap::from([(T0 + 6, hist(T0 + 6, &integer()))]),
        ),
    ]);
    for stage in 0..3 {
        assert_eq!(typed(&store), expected);
        let float = read_all(&store);
        assert_eq!(
            float.len(),
            1,
            "histogram-only series must not yield a float callback"
        );
        assert_eq!(
            float[&a],
            BTreeMap::from([
                (T0 + 1, 0x7ff8_0000_0000_0042),
                (T0 + 3, (-0.0_f64).to_bits())
            ])
        );
        let select = parse_selector(r#"{series_id="1"}"#).unwrap();
        let found = store
            .discover_metadata(&[select], T0 + 6..=T0 + 6, 2, 64)
            .unwrap();
        assert_eq!(found.iter().count(), 1);
        assert_eq!(store.head_status().max_time, T0 + 6);
        match stage {
            0 => assert!(store.seal().unwrap()),
            1 => assert!(store.checkpoint().unwrap()),
            _ => {}
        }
    }
    assert!(matches!(
        store.export_typed_bounded(
            &[],
            T0,
            T0,
            &mut ExportBudget::new(2, 1),
            |_, _, _| unreachable!()
        ),
        Err(Error::ReadLimit(_))
    ));

    batch.push_series(labels_ref(&a), [(T0, 100.0)]);
    submit(&store, &mut batch);
    batch.clear();
    batch.push_mixed_series(labels_ref(&a), [], [(T0 + 1, integer())]);
    submit(&store, &mut batch);
    assert!(store.checkpoint().unwrap());
    assert_eq!(store.stats().disk_parts, 3);
    assert_eq!(store.merge(true).unwrap(), 1);
    let mut expected = expected;
    expected
        .get_mut(&a)
        .unwrap()
        .insert(T0, Exact::Float(100.0_f64.to_bits()));
    expected
        .get_mut(&a)
        .unwrap()
        .insert(T0 + 1, hist(T0 + 1, &integer()));
    assert_eq!(typed(&store), expected);
    assert_eq!(read_all(&store)[&a].len(), 2);
    let parts = store.persisted_parts();
    assert_eq!(parts.len(), 1);
    let p = &parts[0];
    assert_eq!(
        (
            p.version,
            p.num_series,
            p.num_samples,
            p.num_float_samples,
            p.num_histogram_samples
        ),
        (2, 2, 5, 2, 3)
    );
    assert_eq!((p.min_time, p.max_time), (T0, T0 + 6));
    assert_eq!(store.stats().disk_histograms, 3);
    store.close().unwrap();
    drop(store);

    let store = Store::open(RealFs::default(), tmp.path(), cfg_manual()).unwrap();
    assert_eq!(store.stats().staged_rows, 0);
    assert_eq!(store.stats().mem_generations, 0);
    assert_eq!(typed(&store), expected);
    assert_eq!(
        store.inner.state.lock().disk.values().next().unwrap()[0]
            .verify()
            .unwrap(),
        5
    );
}

#[test]
fn typed_series_spanning_pages_and_days_preserves_bounds() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), tmp.path(), cfg_manual()).unwrap();
    let start = (T0 / MS_PER_DAY) * MS_PER_DAY;
    let labels = labels_of(0);
    let mut batch = Batch::default();
    batch.push_mixed_series(
        labels_ref(&labels),
        [(start + MS_PER_DAY, 999.0)],
        (0..PAGE_MAX_SAMPLES + 2).map(|i| (start + i as i64, integer())),
    );
    submit(&store, &mut batch);
    store.checkpoint().unwrap();
    let parts = store.persisted_parts();
    assert_eq!(parts.len(), 2);
    assert_eq!((parts[0].version, parts[0].page_count), (2, 2));
    assert_eq!((parts[1].version, parts[1].page_count), (1, 1));
    let t = start + PAGE_MAX_SAMPLES as i64;
    let mut checked = 0;
    store
        .export_typed_bounded(
            &[],
            t,
            t + 1,
            &mut ExportBudget::new(1, 2),
            |_, ts, values| {
                assert_eq!(ts, &[t, t + 1]);
                for (&ts, value) in ts.iter().zip(values) {
                    let SampleValue::Histogram(h) = value else {
                        panic!("missing histogram")
                    };
                    assert_eq!(wire(ts, h), wire(ts, &integer()));
                    checked += 1;
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(checked, 2);
}

#[test]
fn mixed_validation_failure_leaves_no_rows_definitions_or_wal() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = cfg_manual();
    cfg.wal.max_body_bytes = 512;
    let store = Store::open(RealFs::default(), tmp.path(), cfg).unwrap();
    let a = labels_of(0);
    let before = store.stats().next_lsn;
    let invalid_histogram = Histogram {
        schema: i32::MAX,
        ..integer()
    };
    let mut batch = Batch::default();
    batch.push_series(labels_ref(&a), [(T0, 1.0)]);
    batch.push_mixed_series(labels_ref(&a), [], [(T0 + 1, invalid_histogram)]);
    assert!(store.ingest(&mut batch).unwrap_err().is_invalid());
    batch.clear();
    batch.push_mixed_series(labels_ref(&a), [(T0, 1.0)], [(T0 + 1, integer())]);
    batch.push_series([(b"job".as_slice(), b"".as_slice())], [(T0 + 1, 1.0)]);
    assert!(store.ingest(&mut batch).unwrap_err().is_invalid());
    batch.clear();
    batch.push_mixed_series(
        labels_ref(&a),
        [(T0, 1.0)],
        (1..30).map(|i| (T0 + i, integer())),
    );
    assert!(store.ingest(&mut batch).unwrap_err().is_invalid());
    assert_eq!(store.stats().next_lsn, before);
    assert_eq!(store.stats().series, 0);
    assert!(typed(&store).is_empty());
}

#[test]
fn mixed_frame_admits_exact_byte_limit_and_rejects_one_byte_less() {
    for starts in [[0, 0], [i64::MIN, -1]] {
        for key in [None, Some(identity(31))] {
            check_mixed_frame_limit(starts, key);
        }
    }
}

fn check_mixed_frame_limit(starts: [i64; 2], key: Option<ReplicaBatch>) {
    let labels = labels_of(0);
    let contract = enrollment(ReplicaRole::Secondary);
    let mut payload = Vec::new();
    if let Some(id) = key {
        id.encode(&mut payload);
    }
    put_uvarint(&mut payload, 2);
    payload.extend(0u64.to_le_bytes());
    put_float(&mut payload, -1, 1.0, starts[0]);
    payload.extend(0u64.to_le_bytes());
    put_histogram(&mut payload, &wire(1, &integer()), starts[1]);
    let body_size = BODY_HEADER_LEN + payload.len();
    for limit in [body_size - 1, body_size] {
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = cfg_manual();
        cfg.wal.max_body_bytes = limit;
        let store = if key.is_some() {
            Store::create_replica(RealFs::default(), tmp.path(), cfg.clone(), contract)
        } else {
            Store::open(RealFs::default(), tmp.path(), cfg.clone())
        }
        .unwrap();
        let mut batch = Batch::default();
        batch
            .push_mixed_series_with_starts(
                labels_ref(&labels),
                [(-1, 1.0)],
                [(1, integer())],
                &starts,
            )
            .unwrap();
        let before = store.stats().next_lsn;
        let result = match key {
            Some(id) => store.ingest_prepared_replica(&mut batch, id, 0),
            None => store.ingest(&mut batch).map(Option::unwrap),
        };
        if limit == body_size {
            let original = result.unwrap();
            store.wait_durable(original).unwrap();
            assert_eq!(store.stats().staged_rows, 2);
            if let Some(id) = key {
                store.close().unwrap();
                drop(store);
                cfg.wal.max_body_bytes -= 1;
                let reopened =
                    Store::open_replica(RealFs::default(), tmp.path(), cfg, contract).unwrap();
                let next = reopened.stats().next_lsn;
                assert_eq!(
                    reopened.ingest_prepared_replica(&mut batch, id, 1).unwrap(),
                    original
                );
                assert_eq!(reopened.stats().next_lsn, next);
            }
        } else {
            assert!(result.unwrap_err().is_invalid());
            assert_eq!(store.stats().next_lsn, before);
            assert_eq!(store.stats().series, 0);
            if let Some(id) = key {
                assert!(store.replica_history(id).unwrap().is_empty());
            }
        }
    }
}

#[test]
fn invalid_start_count_keeps_the_previous_batch_intact() {
    let mut batch = Batch::default();
    let a = labels_of(0);
    let b = labels_of(1);
    batch
        .push_mixed_series_with_starts(labels_ref(&a), [(T0, 5.0)], [], &[-7])
        .unwrap();
    for starts in [&[][..], &[-1, -2, -3][..]] {
        let result = batch.push_mixed_series_with_starts(
            labels_ref(&b),
            [(T0 + 1, 1.0)],
            [(T0 + 2, integer())],
            starts,
        );
        assert!(result.unwrap_err().is_invalid());
        assert_eq!(batch.n_samples(), 1);
        assert_eq!(batch.series.len(), 1);
        assert_eq!(batch.labels, labels_ref(&a).collect::<Vec<_>>());
        assert_eq!(batch.start_timestamps, [-7]);
    }
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), tmp.path(), cfg_manual()).unwrap();
    submit(&store, &mut batch);
    assert_eq!(
        samples_with_starts(&store),
        [(T0, Exact::Float(5.0_f64.to_bits()), -7)]
    );
}

#[test]
fn starts_survive_wal_replay_parts_and_merge_with_older_formats() {
    let fs = CrashFs::new();
    let root = Path::new("/starts");
    let store = Store::open(fs.clone(), root, cfg_manual()).unwrap();
    let labels = labels_of(0);
    let mut batch = Batch::default();

    // A float batch with only zero starts uses the old WAL and part format.
    batch
        .push_mixed_series_with_starts(labels_ref(&labels), [(T0, 5.0), (T0 + 6, 6.0)], [], &[0, 0])
        .unwrap();
    submit(&store, &mut batch);
    assert!(store.checkpoint().unwrap());
    assert_eq!(store.persisted_parts()[0].version, 1);
    batch.clear();
    batch.push_mixed_series(labels_ref(&labels), [], [(T0 + 1, custom())]);
    submit(&store, &mut batch);
    assert!(store.checkpoint().unwrap());
    assert_eq!(store.persisted_parts()[1].version, 2);

    // Leave an older typed frame in the WAL alongside the new typed frame.
    batch.clear();
    batch.push_mixed_series(labels_ref(&labels), [], [(T0 + 8, integer())]);
    submit(&store, &mut batch);
    batch.clear();
    batch
        .push_mixed_series_with_starts(
            labels_ref(&labels),
            [(T0, -0.0), (T0 + 2, 2.0), (T0 + 4, 4.0), (T0 + 7, 7.0)],
            [(T0 + 2, integer()), (T0 + 3, custom()), (T0 + 5, integer())],
            &[i64::MIN, -20, -40, 0, -22, -30, T0 - 1],
        )
        .unwrap();
    batch
        .push_mixed_series_with_starts(labels_ref(&labels), [(T0 + 3, 3.0)], [], &[-33])
        .unwrap();
    batch.push_mixed_series(labels_ref(&labels), [], [(T0 + 4, custom())]);
    submit(&store, &mut batch);

    let expected = [
        (T0, Exact::Float((-0.0_f64).to_bits()), i64::MIN),
        (T0 + 1, hist(T0 + 1, &custom()), 0),
        (T0 + 2, hist(T0 + 2, &integer()), -22),
        (T0 + 3, Exact::Float(3.0_f64.to_bits()), -33),
        (T0 + 4, hist(T0 + 4, &custom()), 0),
        (T0 + 5, hist(T0 + 5, &integer()), T0 - 1),
        (T0 + 6, Exact::Float(6.0_f64.to_bits()), 0),
        (T0 + 7, Exact::Float(7.0_f64.to_bits()), 0),
        (T0 + 8, hist(T0 + 8, &integer()), 0),
    ];
    assert_eq!(samples_with_starts(&store), expected);
    let fs = fs.crash_image().recover();
    drop(store);
    let store = Store::open(fs.clone(), root, cfg_manual()).unwrap();
    assert_eq!(store.stats().staged_rows, 7);
    assert_eq!(samples_with_starts(&store), expected);
    assert!(matches!(
        store.export_with_start_timestamps_bounded(
            &[],
            T0,
            T0,
            &mut ExportBudget::new(1, 1),
            |_, _, _, _| unreachable!()
        ),
        Err(Error::ReadLimit(_))
    ));
    assert!(store.checkpoint().unwrap());
    assert_eq!(
        store
            .persisted_parts()
            .iter()
            .map(|p| p.version)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(store.merge(true).unwrap(), 1);
    let parts = store.persisted_parts();
    assert_eq!(
        (
            parts[0].version,
            parts[0].num_samples,
            parts[0].num_histogram_samples
        ),
        (3, 9, 5)
    );
    assert_eq!(samples_with_starts(&store), expected);
    store.close().unwrap();
    drop(store);

    let store = Store::open(fs, root, cfg_manual()).unwrap();
    assert_eq!(store.stats().staged_rows, 0);
    assert_eq!(samples_with_starts(&store), expected);
    assert_eq!(read_all(&store)[&labels].len(), 4);
    let state = store.inner.state.lock();
    let part = &state.disk.values().next().unwrap()[0];
    assert_eq!(part.verify().unwrap(), 9);
    assert_eq!(part.meta.n_start_timestamps, 4);
}

#[test]
fn replacing_the_last_started_float_with_an_unstarted_float_restores_v1() {
    let tmp = tempfile::tempdir().unwrap();
    let labels = labels_of(0);
    let store = Store::open(RealFs::default(), tmp.path(), cfg_manual()).unwrap();
    let mut batch = Batch::default();
    batch
        .push_mixed_series_with_starts(labels_ref(&labels), [(T0, 1.0)], [], &[-1])
        .unwrap();
    submit(&store, &mut batch);
    assert!(store.checkpoint().unwrap());
    let part = &store.persisted_parts()[0];
    assert_eq!(
        (
            part.version,
            part.num_float_samples,
            part.num_histogram_samples
        ),
        (3, 1, 0)
    );
    assert_eq!(
        samples_with_starts(&store),
        [(T0, Exact::Float(1.0_f64.to_bits()), -1)]
    );
    batch.clear();
    batch.push_series(labels_ref(&labels), [(T0, 2.0)]);
    submit(&store, &mut batch);
    assert_eq!(
        samples_with_starts(&store),
        [(T0, Exact::Float(2.0_f64.to_bits()), 0)]
    );
    assert!(store.checkpoint().unwrap());
    assert_eq!(store.merge(true).unwrap(), 1);
    assert_eq!(store.persisted_parts()[0].version, 1);
    assert_eq!(
        samples_with_starts(&store),
        [(T0, Exact::Float(2.0_f64.to_bits()), 0)]
    );
}

#[test]
fn mixed_rf2_keeps_membership_history_and_retry_checks_across_checkpoints() {
    let tmp = tempfile::tempdir().unwrap();
    let contract = enrollment(ReplicaRole::Secondary);
    let store =
        Store::create_replica(RealFs::default(), tmp.path(), cfg_manual(), contract).unwrap();
    let id = identity(31);
    let labels = labels_of(0);
    let mut batch = Batch::default();
    batch
        .push_mixed_series_with_starts(
            labels_ref(&labels),
            [(T0, 1.0)],
            [(T0, integer())],
            &[0, -1],
        )
        .unwrap();
    let before = store.stats().next_lsn;
    assert!(store
        .ingest_stream(&mut batch, contract.stream, contract.epoch)
        .is_err());
    assert!(store
        .ingest_prepared_replica(&mut batch, identity(32), 0)
        .is_err());
    assert!(store.ingest_prepared_replica(&mut batch, id, 2).is_err());
    assert_eq!(store.stats().next_lsn, before);
    assert_eq!(store.stats().series, 0);
    assert!(store.replica_history(id).unwrap().is_empty());

    let original = store.ingest_prepared_replica(&mut batch, id, 0).unwrap();
    store.wait_durable(original).unwrap();
    assert_eq!(
        samples_with_starts(&store),
        [(T0, hist(T0, &integer()), -1)]
    );
    assert!(store.checkpoint().unwrap());
    // A later float with its own start wins at this timestamp across keys and types.
    let mut next_id = id;
    next_id.key.sequence += 1;
    next_id.digest = [9; 32];
    let mut later = Batch::default();
    later
        .push_mixed_series_with_starts(labels_ref(&labels), [(T0, -0.0)], [], &[-2])
        .unwrap();
    let later_lsn = store
        .ingest_prepared_replica(&mut later, next_id, 1)
        .unwrap();
    store.wait_durable(later_lsn).unwrap();
    assert!(store.checkpoint().unwrap());
    assert_eq!(store.merge(true).unwrap(), 1);
    store.close().unwrap();
    drop(store);

    let store = Store::open_replica(RealFs::default(), tmp.path(), cfg_manual(), contract).unwrap();
    assert_eq!(
        store.replica_history(id).unwrap(),
        [
            ReplicaReceipt {
                batch: id,
                last_lsn: original
            },
            ReplicaReceipt {
                batch: next_id,
                last_lsn: later_lsn
            },
        ]
    );
    let next = store.stats().next_lsn;
    assert_eq!(
        store.ingest_prepared_replica(&mut batch, id, 2).unwrap(),
        original
    );
    let conflict = ReplicaBatch {
        digest: [10; 32],
        ..id
    };
    assert!(store
        .ingest_prepared_replica(&mut batch, conflict, 2)
        .is_err());
    assert_eq!(store.stats().next_lsn, next);
    store
        .fence_stream(contract.stream, contract.epoch + 1)
        .unwrap();
    let next = store.stats().next_lsn;
    assert!(store.ingest_prepared_replica(&mut batch, id, 2).is_err());
    assert_eq!(store.stats().next_lsn, next);
    assert_eq!(
        samples_with_starts(&store),
        [(T0, Exact::Float((-0.0_f64).to_bits()), -2)]
    );
}

#[test]
fn torn_typed_replica_frame_recovers_all_rows_starts_and_key_together() {
    let fs = CrashFs::new();
    let root = Path::new("/typed-replica");
    let contract = enrollment(ReplicaRole::Secondary);
    let store = Store::create_replica(fs.clone(), root, cfg_manual(), contract).unwrap();
    let labels = labels_of(0);
    let mut batch = Batch::default();
    batch.push_series(labels_ref(&labels), [(T0, 4.0)]);
    let id = identity(31);
    let mut old = id;
    old.key.sequence -= 1;
    let lsn = store.ingest_replica(&mut batch, old).unwrap();
    store.wait_durable(lsn).unwrap();
    let prior = samples_with_starts(&store);

    batch.clear();
    batch
        .push_mixed_series_with_starts(
            labels_ref(&labels),
            [(T0, -0.0)],
            [(T0 + 1, integer()), (T0 + 2, custom())],
            &[i64::MIN, 0, -2],
        )
        .unwrap();
    fs.start_recording(32).unwrap();
    let original = store.ingest_prepared_replica(&mut batch, id, 1).unwrap();
    store.wait_durable(original).unwrap();
    let expected = [
        (T0, Exact::Float((-0.0_f64).to_bits()), i64::MIN),
        (T0 + 1, hist(T0 + 1, &integer()), 0),
        (T0 + 2, hist(T0 + 2, &custom()), -2),
    ];
    let steps = fs.steps();
    let mut frames = steps
        .iter()
        .filter(|s| s.op == Op::WriteAt && s.path.starts_with(root.join("wal")));
    let frame = frames.next().unwrap();
    assert!(frames.next().is_none());
    let (mut incomplete, mut complete) = (0, 0);
    for image in frame.crash_images(4096).unwrap() {
        let store = Store::open_replica(image.recover(), root, cfg_manual(), contract).unwrap();
        let history = store.replica_history(id).unwrap();
        assert_eq!(
            history[0],
            ReplicaReceipt {
                batch: old,
                last_lsn: lsn
            }
        );
        let next = store.stats().next_lsn;
        match history.len() {
            1 => {
                incomplete += 1;
                assert_eq!(samples_with_starts(&store), prior);
                assert_eq!(next, original);
            }
            2 => {
                complete += 1;
                assert_eq!(
                    history[1],
                    ReplicaReceipt {
                        batch: id,
                        last_lsn: original
                    }
                );
                assert_eq!(samples_with_starts(&store), expected);
                assert_eq!(next, original + 1);
            }
            _ => panic!("unexpected receipt count {}", history.len()),
        }
        assert_eq!(
            store
                .ingest_prepared_replica(&mut batch, id, history.len())
                .unwrap(),
            original
        );
        assert_eq!(store.stats().next_lsn, original + 1);
        assert_eq!(samples_with_starts(&store), expected);
    }
    assert!(incomplete > 0 && complete > 0);
    println!("typed replica frame: {incomplete} incomplete images, {complete} complete images");
}

#[test]
fn incomplete_wal_frame_cannot_recover_only_one_type() {
    for starts in [[0, 0], [i64::MIN, -1]] {
        check_incomplete_mixed_wal_frame(starts);
    }
}

fn check_incomplete_mixed_wal_frame(starts: [i64; 2]) {
    let fs = CrashFs::new();
    let root = Path::new("/mixed");
    let store = Store::open(fs.clone(), root, cfg_manual()).unwrap();
    write(&store, &[(0, T0, 4.0)], &mut Oracle::new()).unwrap();
    let prior = samples_with_starts(&store);
    let labels = labels_of(0);
    let mut batch = Batch::default();
    batch
        .push_mixed_series_with_starts(
            labels_ref(&labels),
            [(T0, 5.0)],
            [(T0 + 1, integer())],
            &starts,
        )
        .unwrap();
    fs.start_recording(32).unwrap();
    submit(&store, &mut batch);
    let complete = samples_with_starts(&store);
    let steps = fs.steps();
    let mut writes = steps
        .iter()
        .filter(|step| step.op == Op::WriteAt && step.path.starts_with(root.join("wal")));
    let frame = writes.next().unwrap();
    assert!(
        writes.next().is_none(),
        "known series must take one atomic mixed frame"
    );
    let (mut absent, mut present) = (0, 0);
    for image in frame.crash_images(4096).unwrap() {
        let recovered = Store::open(image.recover(), root, cfg_manual()).unwrap();
        let rows = samples_with_starts(&recovered);
        if rows == prior {
            absent += 1;
        } else {
            assert_eq!(rows, complete);
            present += 1;
        }
    }
    assert!(absent > 0 && present > 0);
}

#[test]
fn sigkill_child() {
    let Some(root) = std::env::var_os("HOURWING_TEST_TYPED_KILL_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let store = Store::open(RealFs::default(), &root.join("store"), cfg_manual()).unwrap();
    let a = unicode_labels("沪");
    let b = unicode_labels("京");
    let mut batch = Batch::default();
    // Like RW2, the float and histogram rows arrive in separate spans. The
    // order of labels does not create a new series or change the winner.
    batch.push_series(a.into_iter().rev(), [(T0, 5.0), (T0 + 3, -0.0)]);
    batch.push_mixed_series(
        a,
        [],
        [(T0, custom()), (T0 + 1, integer()), (T0 + 2, integer())],
    );
    batch.push_series(a, [(T0 + 1, 22.0)]);
    batch.push_mixed_series(b, [], [(T0 + 1, custom())]);
    assert_eq!(batch.n_samples(), 7);
    submit(&store, &mut batch);
    assert_eq!(store.stats().staged_rows, 5);
    std::fs::write(root.join("ready"), b"durable").unwrap();
    loop {
        std::thread::park();
    }
}

fn unicode_labels(location: &str) -> [Label<'_>; 3] {
    [
        (b"0zone", b"edge"),
        (b"__name__", "请求.时延".as_bytes()),
        ("集群.名".as_bytes(), location.as_bytes()),
    ]
}

#[test]
fn acknowledged_mixed_write_recovers_after_sigkill_before_checkpoint() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("store");
    {
        let store = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
        let mut batch = Batch::default();
        batch.push_series(unicode_labels("沪"), [(T0, 4.0)]);
        submit(&store, &mut batch);
        store.close().unwrap();
    }
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "store::tests::histograms::sigkill_child"])
        .env("HOURWING_TEST_TYPED_KILL_ROOT", tmp.path())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let ready = loop {
        if tmp.path().join("ready").is_file() {
            break true;
        }
        if child.try_wait().unwrap().is_some() || Instant::now() >= deadline {
            break false;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let _ = child.kill();
    let exit = child.wait().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert!(ready);
    assert_eq!(exit.signal(), Some(libc::SIGKILL));
    let store = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(store.stats().disk_parts, 1);
    assert_eq!(store.stats().staged_rows, 5);
    assert_eq!(store.stats().series, 2);
    let expected = BTreeMap::from([
        (
            labels::LabelSet::from_borrowed(&unicode_labels("沪")).0,
            BTreeMap::from([
                (T0, hist(T0, &custom())),
                (T0 + 1, Exact::Float(22.0_f64.to_bits())),
                (T0 + 2, hist(T0 + 2, &integer())),
                (T0 + 3, Exact::Float((-0.0_f64).to_bits())),
            ]),
        ),
        (
            labels::LabelSet::from_borrowed(&unicode_labels("京")).0,
            BTreeMap::from([(T0 + 1, hist(T0 + 1, &custom()))]),
        ),
    ]);
    assert_eq!(typed(&store), expected);
    let selector = parse_selector(r#"{__name__="请求.时延", "集群.名"="京"}"#).unwrap();
    let selectors = [selector];
    let range = T0 + 1..=T0 + 1;
    assert!(matches!(
        store.discover_metadata(&selectors, range.clone(), 2, 4),
        Err(Error::ReadLimit(_))
    ));
    let found = store
        .discover_metadata(&selectors, range.clone(), 2, 5)
        .unwrap();
    assert_eq!(found.iter().count(), 1);
    assert!(store.checkpoint().unwrap());
    assert_eq!(store.stats().disk_samples, 6);
    assert_eq!(store.merge(true).unwrap(), 1);
    assert_eq!(
        (store.stats().disk_samples, store.stats().disk_histograms),
        (5, 3)
    );
    assert_eq!(typed(&store), expected);
    store.close().unwrap();
    drop(store);

    let store = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    assert_eq!(store.stats().staged_rows, 0);
    assert_eq!(typed(&store), expected);
    assert_eq!(
        store
            .discover_metadata(&selectors, range, 2, 1)
            .unwrap()
            .iter()
            .count(),
        1
    );
    assert_eq!(
        store.inner.state.lock().disk.values().next().unwrap()[0]
            .verify()
            .unwrap(),
        5
    );
}

#[test]
fn opens_real_pre_histogram_float_store_and_can_append() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let fixture = |path, bytes: &[u8]| std::fs::write(root.join(path), bytes).unwrap();
    std::fs::create_dir(root.join("data")).unwrap();
    std::fs::create_dir(root.join("wal")).unwrap();
    fixture(
        "MANIFEST",
        include_bytes!("../../../tests/fixtures/float-v1/MANIFEST"),
    );
    fixture(
        "data/cat-0000000000000001.cdc",
        include_bytes!("../../../tests/fixtures/float-v1/data/cat-0000000000000001.cdc"),
    );
    fixture(
        "data/part-0000000000000000.cdp",
        include_bytes!("../../../tests/fixtures/float-v1/data/part-0000000000000000.cdp"),
    );
    fixture(
        "wal/0000000000000001.wal",
        include_bytes!("../../../tests/fixtures/float-v1/wal/0000000000000001.wal"),
    );
    let store = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
    assert_eq!(store.persisted_parts()[0].version, 1);
    let original = typed(&store);
    assert_eq!(original.len(), 1);
    let (labels, rows) = original.first_key_value().unwrap();
    assert!(labels
        .iter()
        .any(|(k, v)| k == b"__name__" && v == b"hourwing_churn_pilot"));
    let t = 1_795_488_000_000;
    assert_eq!(
        *rows,
        BTreeMap::from([
            (t, Exact::Float((-0.0_f64).to_bits())),
            (t + 1000, Exact::Float(1.0000000000000002_f64.to_bits())),
        ])
    );
    let mut batch = Batch::default();
    batch.push_mixed_series(labels_ref(labels), [], [(t + 1001, integer())]);
    submit(&store, &mut batch);
    store.checkpoint().unwrap();
    assert_eq!(
        typed(&store)[labels][&(t + 1001)],
        hist(t + 1001, &integer())
    );
}
