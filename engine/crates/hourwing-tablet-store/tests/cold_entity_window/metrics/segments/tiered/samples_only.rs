// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::store_pool::cold_index::window::entity::metrics::segments::ColdPodMetricsTieredEstimate;

// Part 1 spans three grants. Its two samples are in different grants,
// with only SHARED's exemplar between them. Part 4 serves both moved IDs.
const REPEATED: &[(SeriesId, i64)] = &[(SHARED, 10), (SIMILAR, 18)];
const SAMPLE_GETS: &[usize] = &[1, 1, 2, 4];

fn measured(data: &Tiered, entry: &str, parts: &[usize], query: ObjectReads) {
    let calls = data.store.calls.lock();
    let observed = ObjectReads {
        gets: calls.gets.len() as u64,
        bytes: calls.gets.iter().map(|(_, len)| *len as u64).sum(),
    };
    println!(
        "{entry} gets={} bytes={} key_bytes={:?}",
        observed.gets, observed.bytes, calls.gets
    );
    drop(calls);
    data.store.expect_gets(parts);
    assert_eq!(query, observed);
}

fn compare<'a>(
    case: &str,
    data: &Tiered,
    history: &'a EntityHistory,
    limits: ColdPodMetricsSegmentBudget,
    original: &[usize],
    samples: &[usize],
) -> (ColdPodMetricsSegments<'a>, ColdPodMetricsTieredEstimate) {
    let pool = &data.store.pool;
    let (req, _) = at_cut(6);
    let cut = req.window.watermark;
    let view = pool
        .lock()
        .open_read_view(TABLET, OWNER.scope, cut)
        .unwrap();
    assert_eq!(view.watermark(), cut);
    println!("case={case} cut={cut:?}");
    let old = data.read(history, limits).unwrap();
    measured(data, "read_tiered", original, old.query);
    let plan = data.plan(history, limits).unwrap();
    let preview = plan.estimate_tiered(pool, data.receipts.len()).unwrap();
    data.store.expect_gets(&[]);
    let new = plan.read_tiered_samples_only(pool, data.source()).unwrap();
    measured(data, "read_tiered_samples_only", samples, new.query);
    assert!(new.query.gets <= preview.archive.total.gets);
    assert!(new.query.bytes <= preview.archive.total.bytes);
    assert_eq!(new.manifest_seq, old.manifest_seq);
    assert_eq!(new.directory_reset_gen, old.directory_reset_gen);
    assert_eq!(new.recovery, ObjectReads::default());
    assert_eq!(old.request.window.watermark, cut);
    assert_eq!(new.request.window.watermark, cut);
    assert!(old.unconfirmed_ranges().eq(new.unconfirmed_ranges()));
    assert_eq!(
        new.unconfirmed_ranges().collect::<Vec<_>>(),
        [
            TimeRange::inclusive(9, 9).unwrap(),
            window(NEW).range,
            TimeRange::inclusive(40, 40).unwrap(),
        ]
    );
    let paths = [FIRST, EMPTY, MIDDLE, MOVED];
    assert_eq!(old.segments.len(), paths.len());
    assert_eq!(new.segments.len(), paths.len());
    for ((before, after), path) in old.segments.iter().zip(&new.segments).zip(paths) {
        assert_eq!(before.placement, path);
        assert_eq!(after.placement, path);
        let range = window(path).range;
        for batch in [&before.batch, &after.batch] {
            assert_eq!(batch.covered_l1.watermark, cut);
            assert_eq!(batch.covered_l1.range, range);
            assert_eq!(batch.metrics.len(), req.metrics.len());
        }
        assert_eq!(after.batch.access.exemplar_additions, 0);
        let metrics = before.batch.metrics.iter().zip(&after.batch.metrics);
        for ((a, b), &name) in metrics.zip(req.metrics) {
            assert_eq!(a.metric, name);
            assert_eq!((b.metric, b.series_id), (name, a.series_id));
            assert_eq!(a.samples, b.samples);
            assert_eq!(
                b.samples,
                view.query_series_samples(b.series_id, range).unwrap()
            );
        }
    }
    (new, preview)
}

#[test]
fn skip_exemplar_supplements_but_keep_mixed_and_repeated_sample_parts() {
    let history = timeline();
    let original = &[1, 2, 4];
    let only = Tiered::with_first_samples(&[]);
    let (out, _) = compare(
        "exemplar-only",
        &only,
        &history,
        budget(),
        original,
        &[2, 4],
    );
    assert_eq!(out.segments[1].batch.query, ObjectReads::default());

    // A sample at the exemplar timestamp must survive.
    let mixed = Tiered::with_first_samples(&[(SHARED, 13)]);
    let (out, _) = compare("mixed", &mixed, &history, budget(), original, original);
    assert_eq!(out.segments[1].batch.metrics[1].samples[0].timestamp_ms, 13);

    let repeated = Tiered::with_first_samples(REPEATED);
    let (out, _) = compare(
        "repeated",
        &repeated,
        &history,
        budget(),
        READS,
        SAMPLE_GETS,
    );
    let parts: [&[usize]; 4] = [&[1], &[], &[1, 2], &[4]];
    for (segment, ids) in out.segments.iter().zip(parts) {
        assert_eq!(segment.batch.query, repeated.reads(ids));
        assert_eq!(segment.batch.access.archive_bindings, ids.len());
    }
}

#[test]
fn hot_probe_spending_can_exceed_the_sample_preview() {
    let history = timeline();
    // Part 1 has an unrelated sample at 10 and SHARED's exemplar at 13.
    // The staging winner at 11 spends one of the first grant's two probes
    // checking quota overlap. One cold ID must then retain the header.
    let data = Tiered::with_first_samples(&[(DIFFERENT_POD, 10)]);
    let mut limits = budget();
    limits.metrics.receipts.batch.query.max_index_blocks = 8;
    let (out, preview) = compare(
        "hot-probes",
        &data,
        &history,
        limits,
        &[1, 1, 2, 4],
        &[1, 2, 4],
    );
    assert_eq!(preview.samples.total, data.reads(&[2, 4]));
    assert_eq!(preview.samples.segments[0].query, ObjectReads::default());
    let first = &out.segments[0].batch;
    assert_eq!(first.query, data.reads(&[1]));
    assert_eq!(first.access.unverified_parts, 1);
    assert!(out.query.bytes > preview.samples.total.bytes);
}

#[test]
fn repeated_gets_spend_one_budget_and_a_last_get_fork_discards_every_segment() {
    let history = timeline();
    let data = Tiered::with_first_samples(REPEATED);
    let read = |limits| {
        data.plan(&history, limits)?
            .read_tiered_samples_only(&data.store.pool, data.source())
    };
    let mut exact = budget();
    exact.metrics.receipts.batch.window.max_backfill_bytes = data.reads(SAMPLE_GETS).bytes as usize;
    assert_eq!(read(exact).unwrap().query, data.reads(SAMPLE_GETS));
    data.store.expect_gets(SAMPLE_GETS);
    let mut short = exact;
    short.metrics.receipts.batch.window.max_backfill_bytes -= 1;
    assert_eq!(
        read(short).unwrap_err(),
        Error::from(ContractError::InvalidArgument("L1 window backfill limit"))
    );
    data.store.expect_gets(&SAMPLE_GETS[..3]);
    let mut short = exact;
    short.max_samples -= 1;
    assert_eq!(read(short).unwrap_err(), Error::SampleLimit);
    data.store.expect_gets(SAMPLE_GETS);

    data.store.calls.lock().after = Some((
        SAMPLE_GETS.len(),
        Box::new(|pool| append(pool, OWNER.scope, &[LATER], &[(LATER, 31)], false)),
    ));
    assert_eq!(
        read(exact).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    data.store.expect_gets(SAMPLE_GETS);
}

#[test]
fn corrupt_selected_mixed_object_is_rejected_with_the_local_original_intact() {
    let data = Tiered::with_first_samples(&[(SHARED, 13)]);
    let history = timeline();
    let path = data.store.objects.path().join(&data.store.expected[0].0);
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
    let plan = data.plan(&history, budget()).unwrap();
    assert!(matches!(
        plan.read_tiered_samples_only(&data.store.pool, data.source()),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        ))))
    ));
    data.store.expect_gets(&[1]);
}
