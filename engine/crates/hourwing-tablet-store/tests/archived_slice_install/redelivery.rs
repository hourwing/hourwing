// SPDX-License-Identifier: Apache-2.0
//! Lose the install reply after publication, then redeliver the same whole slice.

use super::*;
use hourwing_faultfs::{Fs, Open};
use hourwing_tablet_contract::SeriesId;
use hourwing_tablet_store::{
    compute_logical_slice_digest, inspect_store_readonly, l1_part_filename, L1PartReader,
};

#[derive(Debug, PartialEq)]
struct Physical {
    manifest: u64,
    part_ids: Vec<u64>,
    samples: Vec<(ScopeId, TimedSample)>,
    exemplars: Vec<(ScopeId, TimedExemplar)>,
}

// Count exact extra copies, including origin. The two versions at 100 are distinct.
fn duplicates<T: PartialEq>(rows: &[T]) -> usize {
    rows.iter()
        .enumerate()
        .filter(|&(i, row)| rows[..i].contains(row))
        .count()
}

fn physical(pool: &Pool, stage: &str) -> Physical {
    let disk = inspect_store_readonly(pool.root()).unwrap();
    assert_eq!(disk.manifest_seq, pool.manifest_seq());
    assert!(pool.l0_parts(T).unwrap().is_empty());
    let fs = RealFs::default();
    let mut state = Physical {
        manifest: disk.manifest_seq,
        part_ids: Vec::new(),
        samples: Vec::new(),
        exemplars: Vec::new(),
    };
    for part in pool.l1_parts(T).unwrap() {
        let name = l1_part_filename(part.part_id);
        assert!(disk.referenced_files.contains(&name));
        let file = fs.open(&pool.root().join(name), Open::READ).unwrap();
        let reader = L1PartReader::open(file).unwrap();
        assert_eq!(reader.meta(), &part);
        let samples = reader.read_all_samples().unwrap();
        let exemplars = reader.read_all_exemplars().unwrap();
        assert_eq!(samples.len() as u64, part.sample_count);
        assert_eq!(exemplars.len() as u64, part.exemplar_count);
        state.part_ids.push(part.part_id);
        state
            .samples
            .extend(samples.into_iter().map(|s| (part.scope_id, s)));
        state
            .exemplars
            .extend(exemplars.into_iter().map(|e| (part.scope_id, e)));
    }
    let unreferenced = disk
        .extra_files
        .iter()
        .filter(|name| name.ends_with(".part"))
        .collect::<Vec<_>>();
    eprintln!(
        "whole_slice {stage} manifest={} l1_parts={} ids={:?} sample_rows={} exemplar_rows={} \
         duplicate_samples={} duplicate_exemplars={} unreferenced_parts={unreferenced:?}",
        state.manifest,
        state.part_ids.len(),
        state.part_ids,
        state.samples.len(),
        state.exemplars.len(),
        duplicates(&state.samples),
        duplicates(&state.exemplars),
    );
    assert!(unreferenced.is_empty(), "{stage}");
    state
}

#[test]
fn lost_install_reply_then_redelivery_preserves_committed_history() {
    let donor = Donor::new();
    let selector = donor.selector();
    let (header, chunks) = donor.rebuild(&selector, &donor.objects).unwrap();
    assert_eq!(
        header,
        donor.pool.export_logical_slice(&selector).unwrap().0
    );
    assert_eq!(header.retry_ledger_entries, donor.enrollment.retry_ledger);
    let cold_wm = ReadWatermark::new(E, donor.committed[1].receipt.tablet_seq);
    let wm = ReadWatermark::new(E, donor.enrollment.cut);
    let cold = read(&donor.pool, cold_wm);
    let committed = read(&donor.pool, wm);
    assert_eq!(
        committed
            .each_ref()
            .map(|r| (r.samples.len(), r.exemplars.len())),
        [(3, 4), (1, 1)]
    );
    let root = tempdir().unwrap();
    let mut target = donor.enroll(&root);
    let enrolled = target.manifest_seq();
    let fence = target.tablet_fence_state(T).unwrap().clone();
    drop(donor);

    // Discard the successful reply. Only persisted state can establish completion.
    target.install_logical_slice(&header, &chunks).unwrap();
    let coverage = target.tablet_coverage(T).unwrap().clone();
    assert!(coverage.is_fully_caught_up());
    assert_eq!(coverage.epoch, E);
    assert_eq!(coverage.committed_seq, wm.committed_seq);
    assert_eq!(coverage.covered_seqs(), &[selector.seq_range]);
    assert_eq!(coverage.covered_time_ranges(), &[ALL]);
    assert_eq!(coverage.backfill_cursor(), None);
    let check = |pool: &Pool, stage: &str| {
        let state = physical(pool, stage);
        assert_eq!(pool.tablet_fence_state(T).unwrap(), &fence);
        assert_eq!(pool.tablet_coverage(T).unwrap(), &coverage);
        assert_eq!(
            pool.export_portable_retry_ledger(T).unwrap(),
            header.retry_ledger_entries
        );
        assert_eq!(read(pool, cold_wm), cold);
        assert_eq!(read(pool, wm), committed);
        assert_eq!(pool.export_logical_slice(&selector).unwrap().0, header);
        state
    };
    let first = check(&target, "installed");
    assert_eq!(first.manifest, enrolled + 1);
    assert_eq!(first.part_ids.len(), chunks.len());
    assert_eq!(first.samples.len(), 5);
    assert_eq!(first.exemplars.len(), 5);
    assert_eq!(duplicates(&first.samples), 0);
    assert_eq!(duplicates(&first.exemplars), 0);
    drop(target);

    let mut target = open(&root, Arc::new(SimClock::new(0)));
    assert_eq!(check(&target, "reopened"), first);
    let result = target.install_logical_slice(&header, &chunks);
    let after = check(&target, "redelivered");
    // A reply retry may publish metadata. Both historical cuts still share
    // the exact same five physical rows of each kind.
    assert!(after.manifest >= first.manifest);
    assert_eq!(after.part_ids, first.part_ids);
    assert_eq!(after.samples, first.samples);
    assert_eq!(after.exemplars, first.exemplars);
    if result.is_err() || after.manifest == first.manifest {
        assert_eq!(after, first);
    }
    drop(target);
    let target = open(&root, Arc::new(SimClock::new(0)));
    assert_eq!(check(&target, "final_reopen"), after);

    // Same valid full slice, epoch and cut. No stale page cursor or write retry.
    let reply = result.unwrap();
    assert_eq!(reply.scope_group, G);
    assert_eq!(reply.tablet_id, T);
    assert_eq!(reply.epoch, E);
    assert_eq!(reply.committed_seq, wm.committed_seq);
    assert!(reply.fully_caught_up);
    assert!(reply.remaining_pending_time_ranges.is_empty());
}

#[test]
fn a_repeated_page_tail_still_advances_the_original_cursor() {
    let donor = Donor::new();
    let full = donor.selector();
    let root = tempdir().unwrap();
    let mut pool = donor.enroll(&root);
    // The first two keys are (99, seq 3) and (100, seq 1), each with
    // a sample and a trace. Preinstall the latter and its sibling at 102.
    let mut prefix = full.clone();
    prefix.seq_range = SeqRange::new(TabletSeq::FIRST, TabletSeq::FIRST).unwrap();
    let (header, chunks) = donor.pool.export_logical_slice(&prefix).unwrap();
    pool.install_logical_slice(&header, &chunks).unwrap();
    let (header, chunks, more) = donor
        .pool
        .prepare_slice_export(&full)
        .unwrap()
        .run_page(4, BYTES, None)
        .unwrap();
    assert!(more);
    let series = chunks[0].samples[0].series_id;
    let staged = pool
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write_backfill_page(&header, &chunks, None, more)
        .unwrap();
    let milestone = pool
        .install_backfill_page(&header, &chunks, staged, None, more)
        .unwrap();
    assert!(!milestone.fully_caught_up);
    let cursor = pool.tablet_coverage(T).unwrap().backfill_cursor().unwrap();
    assert_eq!(cursor.after, (A, series, 100, E.0, 1));
    let partial = physical(&pool, "mixed_page");
    assert_eq!((partial.samples.len(), partial.exemplars.len()), (3, 3));
    drop(pool);

    let mut pool = open(&root, Arc::new(SimClock::new(0)));
    assert_eq!(
        pool.tablet_coverage(T).unwrap().backfill_cursor(),
        Some(cursor)
    );
    let stale = pool
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write_backfill_page(&header, &chunks, None, more)
        .unwrap();
    assert!(pool
        .install_backfill_page(&header, &chunks, stale, None, more)
        .is_err());
    assert_eq!(physical(&pool, "stale_page"), partial);
    let (header, chunks, more) = donor
        .pool
        .prepare_slice_export(&full)
        .unwrap()
        .run_page(64, BYTES, Some(cursor.after))
        .unwrap();
    assert!(!more);
    let staged = pool
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write_backfill_page(&header, &chunks, Some(cursor), more)
        .unwrap();
    assert!(
        pool.install_backfill_page(&header, &chunks, staged, Some(cursor), more)
            .unwrap()
            .fully_caught_up
    );
    let complete = physical(&pool, "completed_page");
    assert_eq!((complete.samples.len(), complete.exemplars.len()), (5, 5));
    assert_eq!(pool.tablet_coverage(T).unwrap().backfill_cursor(), None);
    let wm = ReadWatermark::new(E, donor.enrollment.cut);
    assert_eq!(read(&pool, wm), read(&donor.pool, wm));
}

// A small registered secondary with two visible epochs. Sign every variant
// independently, so a digest failure cannot masquerade as conflict handling.
const CURRENT: Epoch = Epoch(2);

fn replica(root: &TempDir) -> Pool {
    let mut pool = open(root, Arc::new(SimClock::new(0)));
    pool.register_tablet(TabletRegistration::standard(
        G,
        T,
        slots(),
        CURRENT,
        TabletRole::Secondary,
        CoverageManifest::new_full(G, T, slots(), CURRENT),
    ))
    .unwrap();
    pool
}

fn point(value: f64) -> TimedSample {
    TimedSample {
        series_id: SeriesId::encode(SlotId(1), 1).unwrap(),
        timestamp_ms: 100,
        start_timestamp_ms: 10,
        value: SampleValue::Float(value),
        origin: OriginSeq::new(E, TabletSeq::FIRST, 0),
    }
}

fn signed(
    samples: Vec<TimedSample>,
    exemplars: Vec<TimedExemplar>,
) -> (LogicalSliceHeader, [LogicalSliceChunk; 1]) {
    let first = point(0.0);
    let selector = LogicalSliceSelector {
        scope_group: G,
        tablet_id: T,
        slot_range: slots(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq::FIRST, TabletSeq(2)).unwrap(),
        time_range: ALL,
    };
    let def = SeriesDef::new(
        A,
        first.series_id,
        vec![CanonicalLabel::new("__name__", "versions").unwrap()],
        first.origin,
    )
    .unwrap();
    let chunks = [LogicalSliceChunk {
        scope_id: A,
        series_defs: vec![def],
        samples,
        exemplars,
    }];
    let header = LogicalSliceHeader {
        content_sha256: compute_logical_slice_digest(&selector, &chunks),
        selector,
        source_epoch: CURRENT,
        max_local_by_slot: BTreeMap::from([(SlotId(1), 1)]),
        retry_ledger_entries: Vec::new(),
        chunk_count: 1,
    };
    (header, chunks)
}

fn winner(pool: &Pool, epoch: Epoch, cut: u64) -> TimedSample {
    let view = pool
        .open_read_view(T, A, ReadWatermark::new(epoch, TabletSeq(cut)))
        .unwrap();
    let [sample]: [TimedSample; 1] = view
        .query_series_samples(point(0.0).series_id, ALL)
        .unwrap()
        .try_into()
        .unwrap();
    sample
}

#[test]
fn equal_origin_corrections_keep_file_and_input_order() {
    let root = tempdir().unwrap();
    let mut pool = replica(&root);
    let (header, original) = signed(vec![point(0.0)], vec![]);
    pool.install_logical_slice(&header, &original).unwrap();
    let (twice, copies) = signed(vec![point(0.0); 2], vec![]);
    pool.install_logical_slice(&twice, &copies).unwrap();
    assert_eq!(physical(&pool, "same_input_tie").samples.len(), 1);
    let (changed, negative) = signed(vec![point(-0.0)], vec![]);
    assert!(pool.install_logical_slice(&header, &negative).is_err());
    pool.install_logical_slice(&changed, &negative).unwrap();
    let bits = |pool: &Pool| match winner(pool, E, 1).value {
        SampleValue::Float(value) => value.to_bits(),
        _ => panic!("expected scalar"),
    };
    assert_eq!(bits(&pool), (-0.0_f64).to_bits());
    drop(pool);

    // The first part still contains +0. Its presence cannot suppress this
    // correction of the -0 winner in the second part.
    let mut pool = open(&root, Arc::new(SimClock::new(0)));
    let staged = pool
        .slice_part_writer(T, CURRENT, &original)
        .unwrap()
        .write(&header, &original)
        .unwrap();
    pool.install_staged_slice(&header, &original, staged)
        .unwrap();
    assert_eq!(bits(&pool), 0.0_f64.to_bits());
    assert_eq!(physical(&pool, "corrected").samples.len(), 3);
    let mut corrected = point(0.0);
    corrected.start_timestamp_ms = 11;
    let (header, rows) = signed(vec![corrected.clone()], vec![]);
    pool.install_logical_slice(&header, &rows).unwrap();
    assert_eq!(winner(&pool, E, 1), corrected);

    let other = tempdir().unwrap();
    let mut pool = replica(&other);
    pool.install_logical_slice(&header, &rows).unwrap();
    let (both, rows) = signed(vec![point(1.0), corrected.clone()], vec![]);
    pool.install_logical_slice(&both, &rows).unwrap();
    assert_eq!(winner(&pool, E, 1), corrected);
    assert_eq!(physical(&pool, "incoming_tie").samples.len(), 3);
}

#[test]
fn an_earlier_reservation_cannot_overtake_a_later_replay() {
    let root = tempdir().unwrap();
    let mut pool = replica(&root);
    let (header, original) = signed(vec![point(1.0)], vec![]);
    pool.install_logical_slice(&header, &original).unwrap();
    let (changed, rows) = signed(vec![point(2.0)], vec![]);
    let older = pool
        .slice_part_writer(T, CURRENT, &rows)
        .unwrap()
        .write(&changed, &rows)
        .unwrap();
    pool.install_logical_slice(&header, &original).unwrap();
    pool.install_staged_slice(&changed, &rows, older).unwrap();
    drop(pool);
    let pool = open(&root, Arc::new(SimClock::new(0)));
    assert_eq!(physical(&pool, "out_of_order").samples.len(), 3);
    assert_eq!(winner(&pool, E, 1), point(1.0));
}

#[test]
fn an_incomplete_scan_cannot_use_an_earlier_match() {
    let root = tempdir().unwrap();
    let mut pool = replica(&root);
    let (header, rows) = signed(vec![point(1.0)], vec![]);
    pool.install_logical_slice(&header, &rows).unwrap();
    let (changed, many) = signed(
        vec![point(2.0); 5 * hourwing_tablet_store::MAX_SAMPLES_PER_PAGE],
        vec![],
    );
    pool.install_logical_slice(&changed, &many).unwrap();
    assert_eq!(winner(&pool, E, 1), point(2.0));
    // The second input is larger than the entire overlap row budget.
    pool.install_logical_slice(&header, &rows).unwrap();
    assert_eq!(winner(&pool, E, 1), point(1.0));
    assert_eq!(pool.l1_parts(T).unwrap().len(), 3);
}

#[test]
fn a_probe_io_error_drops_the_unpublished_file_and_preserves_the_manifest() {
    let root = tempdir().unwrap();
    let mut pool = replica(&root);
    let (header, rows) = signed(vec![point(1.0)], vec![]);
    pool.install_logical_slice(&header, &rows).unwrap();
    let before = physical(&pool, "before_read_error");
    let staged = pool
        .slice_part_writer(T, CURRENT, &rows)
        .unwrap()
        .write(&header, &rows)
        .unwrap();
    let path = pool.root().join(l1_part_filename(before.part_ids[0]));
    let parked = root.path().join("parked");
    fs::rename(&path, &parked).unwrap();
    let result = pool.install_staged_slice(&header, &rows, staged);
    fs::rename(&parked, &path).unwrap();
    assert!(matches!(result, Err(ContractError::StorageIo(_))));
    assert_eq!(physical(&pool, "after_read_error"), before);
}

#[test]
fn old_cuts_ordinals_and_distinct_exemplars_survive_a_partial_replay() {
    let root = tempdir().unwrap();
    let mut pool = replica(&root);
    let marker = 0x7ff0_0000_0000_0002;
    let old = point(f64::from_bits(marker));
    let hot = TimedSample {
        origin: OriginSeq::new(E, TabletSeq(2), 0),
        ..old.clone()
    };
    let higher = TimedSample {
        origin: OriginSeq::new(E, TabletSeq(2), 1),
        ..old.clone()
    };
    let newer_epoch = TimedSample {
        origin: OriginSeq::new(CURRENT, TabletSeq::FIRST, 0),
        ..old.clone()
    };
    let trace = |origin, value, label| TimedExemplar {
        series_id: old.series_id,
        timestamp_ms: old.timestamp_ms,
        value,
        labels: vec![CanonicalLabel::new("trace_id", label).unwrap()],
        origin,
    };
    let a = trace(old.origin, 0.0, "a");
    let b = trace(OriginSeq::new(E, TabletSeq::FIRST, 1), 0.0, "b");
    let c = trace(OriginSeq::new(E, TabletSeq::FIRST, 2), -0.0, "a");
    let later = trace(hot.origin, 0.0, "a");
    let (header, rows) = signed(vec![hot.clone()], vec![a.clone()]);
    pool.install_logical_slice(&header, &rows).unwrap();
    let (header, rows) = signed(
        vec![old.clone(), hot, higher.clone(), newer_epoch.clone()],
        vec![a.clone(), b.clone(), c.clone(), later.clone()],
    );
    pool.install_logical_slice(&header, &rows).unwrap();
    let staged = pool
        .slice_part_writer(T, CURRENT, &rows)
        .unwrap()
        .write(&header, &rows)
        .unwrap();
    pool.install_staged_slice(&header, &rows, staged).unwrap();
    drop(pool);

    let pool = open(&root, Arc::new(SimClock::new(0)));
    let disk = physical(&pool, "versions");
    assert_eq!((disk.samples.len(), disk.exemplars.len()), (4, 4));
    assert!(disk.exemplars.contains(&(A, later)));
    for (epoch, cut, expected) in [(E, 1, &old), (E, 2, &higher), (CURRENT, 2, &newer_epoch)] {
        let s = winner(&pool, epoch, cut);
        assert_eq!(s.origin, expected.origin);
        assert!(matches!(s.value, SampleValue::Float(v) if v.to_bits() == marker));
    }
    let visible = pool
        .open_read_view(T, A, ReadWatermark::new(CURRENT, TabletSeq(2)))
        .unwrap()
        .query_series_exemplars(old.series_id, ALL)
        .unwrap();
    assert_eq!(visible.len(), 3);
    for (actual, expected) in visible.iter().zip([c, a, b]) {
        assert!(actual.same_point(&expected));
        assert_eq!(actual.origin, expected.origin);
    }
}

#[test]
fn same_origin_trace_changes_are_additive_and_sample_start_is_significant() {
    let root = tempdir().unwrap();
    let mut pool = replica(&root);
    let mut row = point(1.0);
    let mut trace = TimedExemplar {
        series_id: row.series_id,
        timestamp_ms: row.timestamp_ms,
        value: 0.0,
        labels: vec![CanonicalLabel::new("trace_id", "a").unwrap()],
        origin: row.origin,
    };
    let (header, rows) = signed(vec![row.clone()], vec![trace.clone()]);
    pool.install_logical_slice(&header, &rows).unwrap();
    row.start_timestamp_ms += 1;
    trace.value = -0.0;
    let (header, rows) = signed(vec![row.clone()], vec![trace.clone()]);
    pool.install_logical_slice(&header, &rows).unwrap();
    assert_eq!(winner(&pool, E, 1), row);
    trace.labels[0] = CanonicalLabel::new("trace_id", "b").unwrap();
    let (header, rows) = signed(vec![], vec![trace]);
    pool.install_logical_slice(&header, &rows).unwrap();
    let disk = physical(&pool, "changed_payload");
    assert_eq!((disk.samples.len(), disk.exemplars.len()), (2, 3));
    let traces = pool
        .open_read_view(T, A, ReadWatermark::new(CURRENT, TabletSeq(2)))
        .unwrap()
        .query_series_exemplars(row.series_id, ALL)
        .unwrap();
    assert_eq!(traces.len(), 3);
    assert_eq!(traces[0].value.to_bits(), (-0.0_f64).to_bits());
    assert_eq!(traces[1].labels[0].value, "b");
    assert_eq!(traces[2].value.to_bits(), 0.0_f64.to_bits());
}

#[test]
fn a_repeated_histogram_still_installs_an_earlier_definition_and_slot_maximum() {
    use hourwing_tablet_contract::{Histogram, HistogramCounts, ResetHint};

    let row = |sum| TimedSample {
        value: SampleValue::Histogram(Arc::new(Histogram {
            schema: 0,
            zero_threshold: 0.125,
            sum,
            reset_hint: ResetHint::No,
            positive_spans: vec![],
            negative_spans: vec![],
            custom_values: vec![],
            counts: HistogramCounts::Integer {
                count: 1,
                zero_count: 1,
                positive_deltas: vec![],
                negative_deltas: vec![],
            },
        })),
        origin: OriginSeq::new(E, TabletSeq(2), 0),
        ..point(0.0)
    };
    let root = tempdir().unwrap();
    let mut pool = replica(&root);
    let (mut initial, mut chunks) = signed(vec![row(0.0)], vec![]);
    chunks[0].series_defs[0].first_origin = row(0.0).origin;
    initial.content_sha256 = compute_logical_slice_digest(&initial.selector, &chunks);
    pool.install_logical_slice(&initial, &chunks).unwrap();
    let early = ReadWatermark::new(E, TabletSeq::FIRST);
    assert!(pool
        .open_read_view(T, A, early)
        .unwrap()
        .visible_series()
        .is_empty());
    let (mut replay, rows) = signed(vec![row(0.0)], vec![]);
    replay.max_local_by_slot.insert(SlotId(1), 7);
    pool.install_logical_slice(&replay, &rows).unwrap();
    drop(pool);

    let mut pool = open(&root, Arc::new(SimClock::new(0)));
    assert_eq!(physical(&pool, "same_histogram").samples.len(), 1);
    assert_eq!(
        pool.tablet_fence_state(T).unwrap().max_local_by_slot[&SlotId(1)],
        7
    );
    assert_eq!(
        pool.open_read_view(T, A, early).unwrap().visible_series(),
        rows[0].series_defs
    );
    let (changed, rows) = signed(vec![row(-0.0)], vec![]);
    pool.install_logical_slice(&changed, &rows).unwrap();
    assert_eq!(physical(&pool, "changed_histogram").samples.len(), 2);
    assert_eq!(winner(&pool, E, 2), row(-0.0));
}
