// SPDX-License-Identifier: Apache-2.0
//! Exercise the store side of a secondary change with a committed row between two holes.

use super::{selector, slots, G, S, T, TS};
use hourwing_faultfs::{Fs, Open, RealFs};
use hourwing_tablet_contract::{
    protocol_digest, CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, NodeId,
    NodeReplicateBatch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue, SimClock, SlotId,
    SubBatchId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimedExemplar, TimedSample, WriteExemplar,
};
use hourwing_tablet_store::{
    decode_logical_slice, encode_logical_slice, l0_part_filename, l1_part_filename, CatalogChange,
    L0PartReader, L1PartReader, PersistentTabletPool, Rejoin, TabletPoolConfig,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use tempfile::{tempdir, TempDir};

type Pool = PersistentTabletPool<RealFs, SimClock>;

fn open(dir: &TempDir) -> Pool {
    let mut pool = Pool::open_product(
        RealFs::default(),
        dir.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    pool.enable_catalog_v2();
    pool
}

fn confirm(a: &mut Pool, peer: &mut Pool, n: u64) -> (TimedSample, TimedExemplar) {
    let epoch = a.tablet_fence_state(T).unwrap().installed_epoch;
    let (def, fresh) = a
        .allocate_series(
            T,
            S,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "rejoin").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let id = def.series_id;
    let timestamp_ms = TS + n as i64;
    let value = (11 * n) as f64;
    let labels = vec![CanonicalLabel::new("trace_id", n.to_string()).unwrap()];
    let write = a.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: T,
            epoch,
            scope_id: S,
            sub_batch_id: SubBatchId(n.into()),
            payload_sha256: protocol_digest(b"rejoin", &n.to_le_bytes()),
            series_defs: if fresh { vec![def] } else { vec![] },
            samples: vec![(id, timestamp_ms, SampleValue::Float(value))],
            exemplars: vec![WriteExemplar {
                series_id: id,
                timestamp_ms,
                value,
                labels: labels.clone(),
            }],
        }],
    });
    assert_eq!(write.results.len(), 1);
    let ack = write.results[0].as_ref().unwrap();
    assert!(!ack.deduplicated_from_ledger);
    assert_eq!(
        (ack.receipt.epoch, ack.receipt.tablet_seq),
        (epoch, TabletSeq(n))
    );

    // Use the primary's actual WAL frame, including its inline definition and commit watermark.
    let frames = a.pending_primary_replication(T, epoch).unwrap();
    assert_eq!(frames.len(), 1);
    let frame = &frames[0];
    assert_eq!(frame.tablet_seq, ack.receipt.tablet_seq);
    assert_eq!((frame.samples.len(), frame.exemplars.len()), (1, 1));
    let sample = frame.samples[0].clone();
    let exemplar = frame.exemplars[0].clone();
    assert_eq!(sample.origin, OriginSeq::new(epoch, frame.tablet_seq, 0));
    assert_eq!(exemplar.origin, sample.origin);
    assert_eq!((sample.series_id, sample.timestamp_ms), (id, timestamp_ms));
    assert_eq!(sample.value, SampleValue::Float(value));
    assert_eq!(
        (exemplar.series_id, exemplar.timestamp_ms),
        (id, timestamp_ms)
    );
    assert_eq!((exemplar.value, &exemplar.labels), (value, &labels));
    let applied = peer.apply_node_replicate_batch(NodeReplicateBatch { frames });
    assert_eq!(applied.results.len(), 1);
    let replica = applied.results[0].as_ref().unwrap();
    assert_eq!((replica.epoch, replica.durable_seq), (epoch, TabletSeq(n)));
    assert_eq!(replica.visible_committed_seq, replica.durable_seq);
    let committed = a
        .advance_committed_seq(T, epoch, replica.durable_seq)
        .unwrap();
    println!("rejoin_overlap primary={ack:?} secondary={replica:?} committed={committed:?}");
    assert_eq!(committed, ack.receipt.tablet_seq);
    (sample, exemplar)
}

fn enroll(a: &mut Pool, peer: &mut Pool, cut: u64, keep: Option<u64>) {
    let epoch = Epoch(cut + 1);
    a.advance_incumbent_epoch(T, epoch).unwrap();
    let enrollment = a.export_enrollment(T, epoch).unwrap();
    assert_eq!(enrollment.cut, TabletSeq(cut));
    let source = NodeId(1);
    let rejoin = peer.tablet_ids().contains(&T).then(|| {
        Box::new(Rejoin {
            epoch,
            cut: enrollment.cut,
            authoritative: enrollment.lineage.clone(),
            max_local_by_slot: enrollment.max_local_by_slot.clone(),
            retry_ledger: enrollment.retry_ledger.clone(),
            source,
        })
    });
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        G,
        T,
        slots(),
        epoch,
        enrollment.cut,
        Some(CoverageManifest::ALL_TIME),
        source,
    )
    .unwrap();
    let fresh = TabletRegistration::backfilling_secondary(
        G,
        T,
        slots(),
        epoch,
        enrollment.cut,
        enrollment.max_local_by_slot,
        coverage,
    )
    .with_retry_ledger(enrollment.retry_ledger);
    let report = peer
        .apply_catalog_changes_with_report(vec![CatalogChange::Enroll {
            rejoin,
            fresh: Box::new(fresh),
        }])
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
    println!(
        "rejoin_overlap epoch={epoch:?} cut={:?} {report:?}",
        enrollment.cut
    );
    assert_eq!(report.kept_through, keep.map(TabletSeq));
}

// Check every stored version against the confirmed payload and count physical copies.
fn counts<R: PartialEq + std::fmt::Debug>(
    rows: &[R],
    confirmed: &[R],
    seq: impl Fn(&R) -> u64,
) -> BTreeMap<u64, usize> {
    let mut by_seq = BTreeMap::new();
    for row in rows {
        assert!(confirmed.contains(row), "unexpected physical row {row:?}");
        *by_seq.entry(seq(row)).or_insert(0) += 1;
    }
    assert_eq!(by_seq.len(), confirmed.len());
    by_seq
}

fn observe(
    phase: &str,
    pool: &Pool,
    role: TabletRole,
    samples: &[TimedSample],
    exemplars: &[TimedExemplar],
) {
    let fence = pool.tablet_fence_state(T).unwrap();
    let coverage = pool.tablet_coverage(T).unwrap();
    let wm = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
    let view = pool.open_read_view(T, S, wm).unwrap();
    let id = samples[0].series_id;
    let points = view
        .query_series_samples(id, CoverageManifest::ALL_TIME)
        .unwrap();
    let traces = view
        .query_series_exemplars(id, CoverageManifest::ALL_TIME)
        .unwrap();
    println!(
        "rejoin_overlap {phase} role={:?} manifest={} watermark={wm:?} durable={:?} checkpoint={:?} \
         covered={:?} pending={:?} dedup_samples={points:?} dedup_exemplars={traces:?}",
        fence.role,
        pool.manifest_seq(),
        fence.durable_seq,
        fence.checkpoint_cut_seq,
        coverage.covered_seqs(),
        coverage.pending_seq_ranges(),
    );
    assert_eq!(fence.role, role);
    assert_eq!(wm, ReadWatermark::new(Epoch(4), TabletSeq(3)));
    assert_eq!(view.watermark(), wm);
    assert_eq!(fence.durable_seq, wm.committed_seq);
    assert_eq!(
        (coverage.epoch, coverage.committed_seq),
        (wm.epoch, wm.committed_seq)
    );
    assert_eq!(points, samples);
    assert_eq!(traces, exemplars);
    assert!(coverage.backfill_cursor().is_none());
    assert_eq!(coverage.is_fully_caught_up(), samples.len() == 3);
    if samples.len() == 3 {
        assert_eq!(coverage.covered_seqs(), &[selector(1, 3).seq_range]);
    }
    if role == TabletRole::Primary {
        return;
    }

    // Rejoin checkpointed both row kinds. Reject any remaining WAL suffix instead of
    // counting historical WAL frames again or treating the read view as a physical scan.
    let staging = pool.maintenance_backlog().0;
    assert_eq!(fence.checkpoint_cut_seq, fence.durable_seq);
    assert_eq!(staging, 0);
    let l0 = pool.l0_parts(T).unwrap();
    let l1 = pool.l1_parts(T).unwrap();
    let mut raw_samples = Vec::new();
    let mut raw_exemplars = Vec::new();
    for meta in &l0 {
        let path = pool.root().join(l0_part_filename(meta.part_id));
        let reader = L0PartReader::open(pool.fs().open(&path, Open::READ).unwrap()).unwrap();
        assert_eq!((reader.tablet_id(), reader.part_id()), (T, meta.part_id));
        assert_eq!(reader.section_summaries().len(), 1);
        assert_eq!(reader.section_summaries()[0].scope_id, S);
        raw_samples.extend(reader.read_all_scope_samples(S).unwrap());
        raw_exemplars.extend(reader.read_all_scope_exemplars(S).unwrap());
    }
    for meta in &l1 {
        let path = pool.root().join(l1_part_filename(meta.part_id));
        let reader = L1PartReader::open(pool.fs().open(&path, Open::READ).unwrap()).unwrap();
        assert_eq!(
            (reader.meta().tablet_id, reader.meta().part_id),
            (T, meta.part_id)
        );
        assert_eq!(reader.meta().scope_id, S);
        raw_samples.extend(reader.read_all_samples().unwrap());
        raw_exemplars.extend(reader.read_all_exemplars().unwrap());
    }
    let samples_by_seq = counts(&raw_samples, samples, |s| s.origin.tablet_seq);
    let exemplars_by_seq = counts(&raw_exemplars, exemplars, |e| e.origin.tablet_seq);
    println!(
        "rejoin_overlap {phase} l0={} l1={} staging_samples={staging} \
         physical_samples={} samples_by_seq={:?} physical_exemplars={} exemplars_by_seq={:?}",
        l0.len(),
        l1.len(),
        raw_samples.len(),
        samples_by_seq,
        raw_exemplars.len(),
        exemplars_by_seq,
    );
    assert_eq!(raw_samples.len(), samples.len(), "{phase}");
    assert_eq!(raw_exemplars.len(), exemplars.len(), "{phase}");
    assert_eq!(samples_by_seq.get(&2), Some(&1), "{phase}");
    assert_eq!(exemplars_by_seq.get(&2), Some(&1), "{phase}");
}

fn pair(ad: &TempDir, bd: &TempDir) -> (Pool, Pool) {
    let (mut a, mut b) = (open(ad), open(bd));
    for (pool, role) in [
        (&mut a, TabletRole::Primary),
        (&mut b, TabletRole::Secondary),
    ] {
        pool.register_tablet(TabletRegistration::standard(
            G,
            T,
            slots(),
            Epoch(1),
            role,
            CoverageManifest::new_full(G, T, slots(), Epoch(1)),
        ))
        .unwrap();
    }
    (a, b)
}

#[test]
fn a_committed_wal_pair_needs_no_second_copy_on_replay() {
    let (ad, bd) = (tempdir().unwrap(), tempdir().unwrap());
    let (mut a, mut b) = pair(&ad, &bd);
    let (sample, exemplar) = confirm(&mut a, &mut b, 1);
    let (header, chunks) = a.export_logical_slice(&selector(1, 1)).unwrap();
    let fence = b.tablet_fence_state(T).unwrap().clone();
    assert_eq!(fence.checkpoint_cut_seq, TabletSeq::ZERO);
    b.install_logical_slice(&header, &chunks).unwrap();
    assert!(b.l1_parts(T).unwrap().is_empty());
    drop(b);
    let b = open(&bd);
    assert_eq!(b.tablet_fence_state(T).unwrap(), &fence);
    assert_eq!(b.maintenance_backlog().0, 1);
    assert!(b.l0_parts(T).unwrap().is_empty());
    assert!(b.l1_parts(T).unwrap().is_empty());
    let view = b
        .open_read_view(T, S, ReadWatermark::new(Epoch(1), TabletSeq::FIRST))
        .unwrap();
    let id = sample.series_id;
    let all = CoverageManifest::ALL_TIME;
    assert_eq!(view.query_series_samples(id, all).unwrap(), [sample]);
    assert_eq!(view.query_series_exemplars(id, all).unwrap(), [exemplar]);
}

#[test]
fn rejoined_secondary_fills_two_gaps_around_one_confirmed_write() {
    let (ad, bd, cd) = (tempdir().unwrap(), tempdir().unwrap(), tempdir().unwrap());
    let (mut a, mut b) = pair(&ad, &bd);
    // A stays primary. Neither replacement gets a history page during foreground writes.
    let (s1, e1) = confirm(&mut a, &mut b, 1);
    drop(b);
    let mut c = open(&cd);
    enroll(&mut a, &mut c, 1, None);
    let (s2, e2) = confirm(&mut a, &mut c, 2);
    drop(c);
    let mut b = open(&bd);
    enroll(&mut a, &mut b, 2, Some(1));
    let (s3, e3) = confirm(&mut a, &mut b, 3);
    drop(b);
    let mut c = open(&cd);
    enroll(&mut a, &mut c, 3, Some(2));
    let samples = [s1, s2, s3];
    let exemplars = [e1, e2, e3];
    observe("A", &a, TabletRole::Primary, &samples, &exemplars);
    observe(
        "before",
        &c,
        TabletRole::Secondary,
        &samples[1..2],
        &exemplars[1..2],
    );

    // Product BACKFILL spans the first and last holes in one shared time window.
    const SLICE_ROWS: u64 = 500_000;
    const SLICE_ROWS_HARD: usize = 4 * SLICE_ROWS as usize;
    const PAGE_BYTES: usize = (96 << 20) - 8; // BACKFILL reply limit less the MORE_PAGES marker.
    let coverage = c.tablet_coverage(T).unwrap();
    let pending = coverage.pending_seq_ranges();
    assert_eq!(
        pending,
        &[selector(1, 1).seq_range, selector(3, 3).seq_range]
    );
    assert_eq!(coverage.covered_seqs(), &[selector(2, 2).seq_range]);
    let cursor = coverage.backfill_cursor();
    let mut request = selector(
        pending.first().unwrap().start.0,
        pending.last().unwrap().end_inclusive.0,
    );
    let window = coverage
        .pending_time_ranges()
        .first()
        .copied()
        .unwrap_or(CoverageManifest::ALL_TIME);
    request.time_range = a
        .plan_slice_window(T, request.seq_range, window, SLICE_ROWS)
        .unwrap();
    let (header, chunks, more) = a
        .prepare_slice_export(&request)
        .unwrap()
        .run_page(SLICE_ROWS_HARD, PAGE_BYTES, cursor.map(|c| c.after))
        .unwrap();
    let wire = encode_logical_slice(&header, &chunks);
    let (header, chunks) = decode_logical_slice(&wire).unwrap();
    println!(
        "rejoin_overlap page={:?} source_epoch={:?} more={more} bytes={} chunks={chunks:?}",
        header.selector,
        header.source_epoch,
        wire.len(),
    );
    assert_eq!(header.selector, request);
    assert_eq!(
        header.source_epoch,
        a.tablet_fence_state(T).unwrap().installed_epoch
    );
    assert!(!more);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].scope_id, S);
    assert_eq!(chunks[0].samples, samples);
    assert_eq!(chunks[0].exemplars, exemplars);
    let epoch = c.tablet_fence_state(T).unwrap().installed_epoch;
    let staged = c
        .slice_part_writer(T, epoch, &chunks)
        .unwrap()
        .write_backfill_page(&header, &chunks, cursor, more)
        .unwrap();
    let milestone = c
        .try_install_backfill_page(&header, &chunks, staged, cursor, more)
        .unwrap()
        .expect("backfill page was not published");
    assert!(milestone.fully_caught_up);
    observe("installed", &c, TabletRole::Secondary, &samples, &exemplars);
    let published = c.manifest_seq();
    drop(c);
    let c = open(&cd);
    assert_eq!(c.manifest_seq(), published);
    observe("reopened", &c, TabletRole::Secondary, &samples, &exemplars);
}
