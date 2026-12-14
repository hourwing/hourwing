// SPDX-License-Identifier: Apache-2.0
//! A logical slice can contain origins whose epoch and sequence orders disagree.

use hourwing_faultfs::{CrashFs, Fs, Open};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, LogicalSliceChunk,
    LogicalSliceHeader, LogicalSliceSelector, NodeId, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeqRange, SeriesDef, SeriesId, SimClock, SlotId, SlotRange, TabletId,
    TabletRegistration, TabletSeq, TabletStorageEngine, TimeRange, TimedSample,
};
use hourwing_tablet_store::{
    compute_logical_slice_digest, l1_part_filename, L1PartReader, PersistentTabletPool,
    TabletPoolConfig,
};
use std::path::Path;
use std::sync::Arc;

type Pool = PersistentTabletPool<CrashFs, SimClock>;
const ROOT: &str = "/mixed";
const TABLET: TabletId = TabletId(1);
const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
const SCOPE: ScopeId = ScopeId(2);
const ALL: TimeRange = CoverageManifest::ALL_TIME;

fn id() -> SeriesId {
    SeriesId::encode(SlotId(1), 1).unwrap()
}

fn selector(start: u64, end: u64) -> LogicalSliceSelector {
    LogicalSliceSelector {
        scope_group: GROUP,
        tablet_id: TABLET,
        slot_range: SlotRange::new(0, 127).unwrap(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq(start), TabletSeq(end)).unwrap(),
        time_range: ALL,
    }
}

fn row(epoch: u64, seq: u64) -> TimedSample {
    TimedSample {
        series_id: id(),
        timestamp_ms: 100 * seq as i64,
        start_timestamp_ms: 0,
        value: SampleValue::Float(seq as f64),
        origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), 0),
    }
}

fn open(fs: &CrashFs) -> Pool {
    Pool::open(
        fs.clone(),
        ROOT,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

// Use the real part writer, manifest and install checks. Keep the definition
// visible at every tested cut so it cannot mask a row visibility error.
fn install(fs: &CrashFs, rows: Vec<TimedSample>) {
    let epoch = Epoch(rows.iter().map(|s| s.origin.epoch).max().unwrap());
    let cut = TabletSeq(rows.len() as u64);
    let selector = selector(1, cut.0);
    let slots = selector.slot_range;
    let maxima = [(id().slot(), id().local())].into_iter().collect();
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        TABLET,
        slots,
        epoch,
        cut,
        Some(ALL),
        NodeId(1),
    )
    .unwrap();
    let mut pool = open(fs);
    pool.enable_catalog_v2();
    pool.register_tablet(TabletRegistration::backfilling_secondary(
        GROUP, TABLET, slots, epoch, cut, maxima, coverage,
    ))
    .unwrap();
    let def = SeriesDef::new(
        SCOPE,
        id(),
        vec![CanonicalLabel::new("__name__", "mixed").unwrap()],
        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
    )
    .unwrap();
    let chunks = vec![LogicalSliceChunk {
        scope_id: SCOPE,
        series_defs: vec![def],
        samples: rows,
        exemplars: Vec::new(),
    }];
    let header = LogicalSliceHeader {
        content_sha256: compute_logical_slice_digest(&selector, &chunks),
        selector,
        source_epoch: epoch,
        max_local_by_slot: [(id().slot(), id().local())].into_iter().collect(),
        retry_ledger_entries: Vec::new(),
        chunk_count: 1,
    };
    let staged = pool
        .slice_part_writer(TABLET, epoch, &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    let milestone = pool
        .install_backfill_page(&header, &chunks, staged, None, false)
        .unwrap();
    assert!(milestone.fully_caught_up);
}

fn selected(
    pool: &Pool,
    wm: ReadWatermark,
    windows: &[TimeRange],
    latest: bool,
) -> Vec<TimedSample> {
    let mut found = Vec::new();
    pool.open_selected_read_view(TABLET, SCOPE, wm, windows)
        .unwrap()
        .visit_series_selected(
            windows,
            None,
            |_, ranges| {
                ranges.extend_from_slice(windows);
                latest
            },
            std::convert::identity,
            |_, rows| {
                found.extend(rows);
                Ok(())
            },
        )
        .unwrap();
    found
}

#[test]
fn crossed_bounds_filter_whole_part_page_selected_reads_and_inspection_after_reopen() {
    let disk = CrashFs::new();
    let visible = row(2, 1);
    let hidden = row(1, 2);
    install(&disk, vec![visible.clone(), hidden.clone()]);
    let fs = disk.crash_image().recover();
    let pool = open(&fs);
    let meta = pool.l1_parts(TABLET).unwrap().pop().unwrap();
    let path = Path::new(ROOT).join(l1_part_filename(meta.part_id));
    let reader = L1PartReader::open(fs.open(&path, Open::READ).unwrap()).unwrap();
    assert_eq!(reader.pages().len(), 1);
    assert_eq!(reader.pages()[0].min_origin, hidden.origin);
    assert_eq!(reader.pages()[0].max_origin, visible.origin);
    let wm = ReadWatermark::new(Epoch(2), TabletSeq(1));
    assert!(!meta.is_fully_visible_at(wm));
    assert!(!reader.meta().is_fully_visible_at(wm));
    let expected = vec![visible.clone()];
    assert_eq!(reader.query_series(id(), wm, ALL).unwrap(), expected);
    let outcome = reader.query_window(wm, ALL, 1).unwrap();
    assert_eq!(outcome.series_samples[&id()], expected);
    let late = TimeRange::inclusive(200, 200).unwrap();
    assert_eq!(
        reader
            .query_window(wm, late, 1)
            .unwrap()
            .active_series_in_window,
        0
    );
    let view = pool.open_read_view(TABLET, SCOPE, wm).unwrap();
    assert_eq!(view.query_series_samples(id(), ALL).unwrap(), expected);
    assert_eq!(selected(&pool, wm, &[ALL], false), expected);
    assert_eq!(selected(&pool, wm, &[ALL], true), expected);
    let early = TimeRange::inclusive(100, 100).unwrap();
    assert_eq!(selected(&pool, wm, &[early, late], true), expected);
    let inspected = pool
        .open_inspection_read(TABLET, SCOPE, wm, Some(ALL))
        .unwrap()
        .read()
        .unwrap();
    assert_eq!(inspected.len(), 1);
    assert_eq!(inspected[0].1, Some(early));
    let other = ReadWatermark::new(Epoch(1), TabletSeq(2));
    assert_eq!(selected(&pool, other, &[ALL], false), vec![hidden.clone()]);
    let full = ReadWatermark::new(Epoch(2), TabletSeq(2));
    assert_eq!(selected(&pool, full, &[ALL], false), vec![visible, hidden]);
}

#[test]
fn export_finds_each_sequence_even_when_neither_endpoint_bounds_it() {
    for rows in [
        vec![row(2, 1), row(1, 2)],
        // Lexicographic endpoints (1, 2) and (3, 3) hide both seq 1 and seq 4.
        vec![row(2, 1), row(1, 2), row(3, 3), row(2, 4)],
    ] {
        let fs = CrashFs::new();
        install(&fs, rows.clone());
        let pool = open(&fs.crash_image().recover());
        // The planner budgets the entire overlapping part before row filtering.
        // Pruning it by the two sequence endpoints would leave this window uncut.
        let window = TimeRange::inclusive(100, rows.last().unwrap().timestamp_ms).unwrap();
        let first = pool
            .plan_slice_window(TABLET, selector(1, 1).seq_range, window, 1)
            .unwrap();
        assert_eq!(first.min_ts, window.min_ts);
        assert!(first.max_ts < window.max_ts);
        for expected in rows {
            let seq = expected.origin.tablet_seq;
            let request = selector(seq, seq);
            let (header, chunks, more) = pool
                .prepare_slice_export(&request)
                .unwrap()
                .run_page(1, 64 * 1024, None)
                .unwrap();
            assert!(!more);
            assert_eq!(header.selector, request);
            assert_eq!(chunks.len(), 1);
            assert_eq!(chunks[0].samples, vec![expected]);
        }
    }
}
