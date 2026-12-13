// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::compaction::{l0_part_filename, l1_part_filename};
use crate::l0_part::write_l0_part_file;
use crate::l1_part::{write_l1_part_file, L1PartBuildParams};
use crate::manifest::{
    is_catalog_file_name, publish_manifest_v2, read_manifest_generation, CatalogEdit,
    CatalogPublication, CatalogRoot,
};
use hourwing_faultfs::{write_all_at, Action, CrashFs, FaultFs, Op, PathMatch, RealFs, Rule};
use hourwing_tablet_contract::engine::TimedSample;
use hourwing_tablet_contract::ids::{OriginSeq, SeriesId};
use hourwing_tablet_contract::{CanonicalLabel, SampleValue};

const TABLET: TabletId = TabletId(1);

fn legacy_coverage_times(count: usize, pending: &[TimeRange]) -> Vec<u8> {
    let mut bytes = Vec::new();
    put_uvarint(&mut bytes, u64::from(ScopeGroupId::SHARED.0));
    put_uvarint(&mut bytes, TABLET.0);
    bytes.extend_from_slice(&0_u16.to_le_bytes());
    bytes.extend_from_slice(&127_u16.to_le_bytes());
    put_uvarint(&mut bytes, 1);
    put_uvarint(&mut bytes, 2);
    let first = if pending.is_empty() {
        TabletSeq(1)
    } else {
        TabletSeq(2)
    };
    encode_seq_ranges(&mut bytes, &[SeqRange::new(first, TabletSeq(2)).unwrap()]);
    put_uvarint(&mut bytes, count as u64);
    for tick in 0..count {
        let ts = tick as i64 * 5_000;
        put_varint(&mut bytes, ts);
        put_varint(&mut bytes, ts);
    }
    if pending.is_empty() {
        encode_seq_ranges(&mut bytes, &[]);
        encode_time_ranges(&mut bytes, &[]);
        bytes.extend_from_slice(&[0, 0]);
    } else {
        encode_seq_ranges(&mut bytes, &[SeqRange::single(TabletSeq(1)).unwrap()]);
        encode_time_ranges(&mut bytes, pending);
        bytes.extend_from_slice(&[0, 1, 1]);
    }
    bytes
}

#[test]
fn recover_more_than_a_million_scrapes_without_rebuilding_a_per_scrape_table() {
    let last = 1 << 20;
    let bytes = legacy_coverage_times(last + 1, &[]);
    let mut reader = Reader::new(&bytes);
    let restored = decode_coverage_manifest(&mut reader).unwrap();
    assert!(reader.is_empty());
    assert_eq!(
        restored.covered_time_ranges(),
        &[TimeRange::inclusive(0, last as i64 * 5000).unwrap()]
    );
    assert!(restored.is_fully_caught_up());
    let mut compact = Vec::new();
    encode_coverage_manifest(&mut compact, &restored);
    assert!(compact.len() < 64);
    assert_eq!(
        decode_coverage_manifest(&mut Reader::new(&compact)).unwrap(),
        restored
    );
}

#[test]
fn compact_legacy_hints_only_after_validation_and_preserve_backfill_gaps() {
    let count = CoverageManifest::MAX_COVERED_TIME_RANGES + 1;
    let pending = [
        TimeRange::inclusive(-10, 4999).unwrap(),
        TimeRange::inclusive(5001, 9000).unwrap(),
    ];
    let bytes = legacy_coverage_times(count, &pending);
    let restored = decode_coverage_manifest(&mut Reader::new(&bytes)).unwrap();
    assert_eq!(restored.pending_time_ranges(), pending);
    assert_eq!(restored.covered_time_ranges().len(), 1);
    assert!(!restored.is_fully_caught_up());
    let mut compact = Vec::new();
    encode_coverage_manifest(&mut compact, &restored);
    assert_eq!(
        decode_coverage_manifest(&mut Reader::new(&compact)).unwrap(),
        restored
    );

    // The old evidence contains 5000 but not 5001. Bounding the hints before
    // checking this gap would silently accept a corrupt snapshot.
    let invalid = [pending[0], TimeRange::inclusive(5002, 9000).unwrap()];
    let invalid = legacy_coverage_times(count, &invalid);
    assert!(decode_coverage_manifest(&mut Reader::new(&invalid)).is_err());
    let mut unordered = Vec::new();
    for tick in [2, 0] {
        put_varint(&mut unordered, tick);
        put_varint(&mut unordered, tick);
    }
    assert!(decode_covered_times(&mut Reader::new(&unordered), 2).is_err());
}

#[test]
fn timestamp_only_cursor_replays_the_whole_unfinished_window() {
    let slots = SlotRange::new(0, 127).unwrap();
    let window = TimeRange::inclusive(10, 20).unwrap();
    let mut coverage = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        Epoch(2),
        TabletSeq(3),
        Some(window),
        NodeId(1),
    )
    .unwrap();
    let mut legacy = Vec::new();
    encode_coverage_manifest(&mut legacy, &coverage);
    // No flags, healthy source, node one. Insert the pre-version cursor.
    assert!(legacy.ends_with(&[0, 1, 1]));
    legacy.truncate(legacy.len() - 3);
    let flags = legacy.len();
    legacy.push(2);
    let series = SeriesId::encode(SlotId(7), 1).unwrap();
    put_varint(&mut legacy, 10);
    put_varint(&mut legacy, 20);
    put_uvarint(&mut legacy, 1);
    put_uvarint(&mut legacy, series.0);
    put_varint(&mut legacy, 14);
    legacy.extend_from_slice(&[1, 1]);
    let decoded = decode_coverage_manifest(&mut Reader::new(&legacy)).unwrap();
    assert_eq!(decoded, coverage);
    assert!(!decoded.is_fully_caught_up());
    assert_eq!(decoded.pending_time_ranges(), &[window]);
    assert_eq!(decoded.backfill_cursor(), None);
    legacy[flags] = 6;
    assert!(decode_coverage_manifest(&mut Reader::new(&legacy)).is_err());
    coverage
        .record_backfill_page(BackfillCursor {
            window,
            after: (ScopeId(1), series, 14, 1, 2),
        })
        .unwrap();
    let mut current = Vec::new();
    encode_coverage_manifest(&mut current, &coverage);
    assert_eq!(
        decode_coverage_manifest(&mut Reader::new(&current)).unwrap(),
        coverage
    );
}

#[test]
fn rejoin_at_higher_cut_preserves_overlapping_covered_and_pending_times() {
    let old_cut = TabletSeq(1);
    let new_cut = TabletSeq(2);
    let all_time = CoverageManifest::ALL_TIME;
    let mut coverage = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        TABLET,
        SlotRange::new(0, 127).unwrap(),
        Epoch(1),
        old_cut,
        Some(all_time),
        NodeId(1),
    )
    .unwrap();
    let prefix = TimeRange::inclusive(i64::MIN, 100).unwrap();
    coverage.install_backfill_slice(None, prefix).unwrap();
    let mut rejoined = coverage
        .rejoin(Epoch(2), old_cut, old_cut, new_cut, NodeId(1))
        .unwrap();
    assert!(rejoined.covered_seqs().is_empty());
    assert_eq!(rejoined.covered_time_ranges(), &[prefix]);
    assert_eq!(rejoined.pending_time_ranges(), &[all_time]);

    let check_recovery = |expected: &CoverageManifest| {
        let mut bytes = Vec::new();
        encode_coverage_manifest(&mut bytes, expected);
        let decoded = decode_coverage_manifest(&mut Reader::new(&bytes)).unwrap();
        assert_eq!(&decoded, expected);
        assert!(matches!(
            decoded.evaluate_query(new_cut, prefix),
            CoverageCheck::Gap(_)
        ));
    };
    check_recovery(&rejoined);

    // The first page of the new copy can end inside the old prefix.
    let series = SeriesId::encode(SlotId(7), 1).unwrap();
    rejoined
        .record_backfill_page(BackfillCursor {
            window: prefix,
            after: (ScopeId(1), series, 100, 1, 1),
        })
        .unwrap();
    check_recovery(&rejoined);
}

fn snapshot(generation: u64) -> NodeManifestSnapshot {
    let slots = SlotRange::new(0, 127).expect("slots");
    let mut snapshot = NodeManifestSnapshot::empty();
    snapshot.manifest_seq = generation;
    snapshot.manifest_node_lsn = generation * 10;
    snapshot.tablets.push(TabletManifestEntry {
        scope_group: ScopeGroupId::SHARED,
        fence: TabletFenceState::new(TABLET, slots, Epoch(1), TabletRole::Primary).expect("fence"),
        coverage: CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, Epoch(1)),
        series_defs: Vec::new(),
        retry_ledger_entries: Vec::new(),
        l0_parts: Vec::new(),
        l1_parts: Vec::new(),
    });
    snapshot
}

fn def(slot: u16, local: u64, seq: u64) -> SeriesDef {
    SeriesDef::new(
        ScopeId(1),
        SeriesId::encode(SlotId(slot), local).expect("series ID"),
        vec![CanonicalLabel::new("__name__", format!("metric_{slot}_{local}")).expect("label")],
        OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
    )
    .expect("definition")
}

fn directory() -> (CrashFs, &'static Path) {
    let fs = CrashFs::new();
    let dir = Path::new("/pool");
    fs.mkdir(dir).expect("mkdir");
    fs.sync_dir(Path::new("/")).expect("sync parent");
    (fs, dir)
}

fn definitions(fs: &impl Fs, dir: &Path, root: &CatalogRoot) -> Vec<SeriesDef> {
    let mut definitions = Vec::new();
    root.visit_tablet_defs(fs, dir, TABLET, |def| {
        definitions.push(def);
        Ok(())
    })
    .expect("read definitions");
    definitions
}

fn live(fs: &impl Fs, dir: &Path, root: &CatalogRoot) -> BTreeSet<PathBuf> {
    let mut paths = BTreeSet::new();
    root.visit_live_files(fs, dir, |path| {
        assert!(is_catalog_file_name(
            path.file_name().expect("name").to_str().expect("UTF-8")
        ));
        assert!(paths.insert(path.to_owned()));
        Ok(())
    })
    .expect("visit live files");
    paths
}

#[test]
fn v1_migration_reuses_packs_and_retires_only_unreferenced_packs() {
    let (fs, dir) = directory();
    let original = [def(0, 1, 10), def(1, 1, 10)];
    let mut v1 = snapshot(1);
    v1.tablets[0].series_defs = original.to_vec();
    publish_manifest_ordered(&fs, dir, &v1, &[], &[], 1).expect("publish v1");
    let legacy = read_manifest_generation(&fs, dir)
        .expect("read v1")
        .expect("v1");
    assert!(legacy.catalog.is_none());
    assert_eq!(legacy.snapshot, v1);

    let first: CatalogPublication = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(2),
        None,
        [(
            TABLET,
            CatalogEdit::Replace(Box::new(original.iter().cloned())),
        )],
        &[],
        1,
    )
    .expect("migrate");
    let before = first.catalog;
    // Two slots and their index paths share a single immutable data pack.
    assert_eq!(live(&fs, dir, &before).len(), 2);
    assert_eq!(definitions(&fs, dir, &before), original);

    let same = publish_manifest_v2(&fs, dir, &snapshot(3), Some(&before), [], &[], 1)
        .expect("publish sample-only state");
    assert_eq!(same.catalog.roots, before.roots);
    assert_eq!(same.retired_packs, [before.metadata.pack]);

    let changed = [def(0, 1, 2), def(0, 256, 30)];
    let second = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(4),
        Some(&same.catalog),
        [(
            TABLET,
            CatalogEdit::Upsert(Box::new(changed.iter().cloned())),
        )],
        &[],
        1,
    )
    .expect("incremental upsert");
    assert_eq!(second.retired_packs, [same.catalog.metadata.pack]);
    second
        .visit_obsolete_catalog_files(&fs, dir, |path| {
            fs.unlink(path).expect("remove retired metadata pack");
            Ok(())
        })
        .expect("retired files");
    fs.sync_dir(dir).expect("sync cleanup");
    let opened = read_manifest_generation(&fs, dir)
        .expect("read v2")
        .expect("v2");
    assert_eq!(opened.snapshot, snapshot(4));
    let reopened = opened.catalog.expect("catalog");
    assert_eq!(
        definitions(&fs, dir, &reopened),
        [changed[0].clone(), changed[1].clone(), original[1].clone()]
    );
    assert_eq!(live(&fs, dir, &reopened).len(), 3);

    let replacement = [def(2, 1, 5)];
    let replaced = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(5),
        Some(&reopened),
        [(
            TABLET,
            CatalogEdit::Replace(Box::new(replacement.iter().cloned())),
        )],
        &[],
        1,
    )
    .expect("replace tablet");
    assert_eq!(replaced.retired_packs.len(), 3);
    assert_eq!(definitions(&fs, dir, &replaced.catalog), replacement);

    let mut empty = snapshot(6);
    empty.tablets.clear();
    let removed = publish_manifest_v2(
        &fs,
        dir,
        &empty,
        Some(&replaced.catalog),
        [(TABLET, CatalogEdit::Remove)],
        &[],
        1,
    )
    .expect("remove tablet");
    assert_eq!(removed.retired_packs.len(), 2);
    let opened = read_manifest_generation(&fs, dir)
        .expect("reopen removal")
        .expect("root");
    assert_eq!(opened.snapshot, empty);
    assert_eq!(live(&fs, dir, &opened.catalog.expect("catalog")).len(), 1);
}

#[test]
fn crash_images_select_complete_old_or_new_generation() {
    let (fs, dir) = directory();
    let old = [def(0, 1, 1)];
    let new = [def(1, 1, 2)];
    let first = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(1),
        None,
        [(TABLET, CatalogEdit::Replace(Box::new(old.iter().cloned())))],
        &[],
        1,
    )
    .expect("first generation");
    fs.start_recording(128).expect("record publication");
    publish_manifest_v2(
        &fs,
        dir,
        &snapshot(2),
        Some(&first.catalog),
        [(TABLET, CatalogEdit::Upsert(Box::new(new.iter().cloned())))],
        &[],
        1,
    )
    .expect("second generation");
    let mut observed = BTreeSet::new();
    for step in fs.steps() {
        for state in step.namespace_images(128).expect("namespace boundaries") {
            let fresh = state.recover();
            let opened = read_manifest_generation(&fresh, dir)
                .expect("crash reopen")
                .expect("root");
            let root = opened.catalog.expect("catalog");
            let defs = definitions(&fresh, dir, &root);
            observed.insert(opened.snapshot.manifest_seq);
            let expected = match opened.snapshot.manifest_seq {
                1 => old.to_vec(),
                2 => [old[0].clone(), new[0].clone()].to_vec(),
                generation => panic!("unexpected generation {generation}"),
            };
            assert_eq!(defs, expected);
            assert_eq!(
                opened.snapshot.manifest_node_lsn,
                opened.snapshot.manifest_seq * 10
            );
            live(&fresh, dir, &root);
        }
    }
    assert_eq!(observed, BTreeSet::from([1, 2]));
}

#[test]
fn failed_pack_sync_leaves_the_previous_root_and_offers_no_reclaim_receipt() {
    let (fs, dir) = directory();
    let base = [def(0, 1, 1)];
    let first = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(1),
        None,
        [(TABLET, CatalogEdit::Replace(Box::new(base.iter().cloned())))],
        &[],
        1,
    )
    .expect("first generation");
    let fault = FaultFs::new(
        fs.clone(),
        1,
        vec![Rule::once(
            Op::SyncAll,
            PathMatch::Exact(dir.join("catalog-0000000000000002-0000000000000001.hwc")),
            Action::SyncFailure,
        )],
    )
    .expect("inject pack sync failure");
    let added = [def(1, 1, 2)];
    assert!(publish_manifest_v2(
        &fault,
        dir,
        &snapshot(2),
        Some(&first.catalog),
        [(TABLET, CatalogEdit::Upsert(Box::new(added.iter().cloned())))],
        &[],
        1,
    )
    .is_err());

    let recovered = fs.crash_image().recover();
    let opened = read_manifest_generation(&recovered, dir)
        .expect("reopen after sync failure")
        .expect("old root");
    assert_eq!(opened.snapshot, snapshot(1));
    assert_eq!(
        definitions(&recovered, dir, &opened.catalog.expect("old catalog")),
        base
    );
}

#[test]
fn small_radix_paths_share_one_buffered_pack_write_and_one_read_window() {
    let (fs, dir) = directory();
    let path = PathMatch::Exact(dir.join("catalog-0000000000000001-0000000000000001.hwc"));
    let fail_second = |op| Rule {
        op,
        path: path.clone(),
        action: Action::Eio,
        nth: Some(2),
        one_in: 1,
    };
    let output = FaultFs::new(fs.clone(), 1, vec![fail_second(Op::WriteAt)]).unwrap();
    let defs: Vec<_> = (0..16).map(|slot| def(slot, 1, 1)).collect();
    let first = publish_manifest_v2(
        &output,
        dir,
        &snapshot(1),
        None,
        [(TABLET, CatalogEdit::Replace(Box::new(defs.iter().cloned())))],
        &[],
        1,
    )
    .unwrap();
    let input = FaultFs::new(
        fs.clone(),
        1,
        vec![fail_second(Op::Open), fail_second(Op::ReadAt)],
    )
    .unwrap();
    assert_eq!(definitions(&input, dir, &first.catalog), defs);
    // A separate walk must re-open and re-validate the object.
    assert!(first
        .catalog
        .visit_tablet_defs(&input, dir, TABLET, |_| Ok(()))
        .is_err());
    let failure = FaultFs::new(
        fs.clone(),
        1,
        vec![Rule::once(
            Op::WriteAt,
            PathMatch::Exact(dir.join("catalog-0000000000000002-0000000000000001.hwc")),
            Action::Enospc,
        )],
    )
    .unwrap();
    let update = [def(1, 2, 2)];
    assert!(publish_manifest_v2(
        &failure,
        dir,
        &snapshot(2),
        Some(&first.catalog),
        [(TABLET, CatalogEdit::Upsert(Box::new(update.into_iter())))],
        &[],
        1
    )
    .is_err());
    let recovered = fs.crash_image().recover();
    let restored = read_manifest_generation(&recovered, dir).unwrap().unwrap();
    assert_eq!(restored.snapshot, snapshot(1));
    assert_eq!(
        definitions(&recovered, dir, &restored.catalog.unwrap()),
        defs
    );
}

#[test]
fn an_immutable_pack_is_synced_once_for_many_objects() {
    // CrashFs deliberately limits pending write fragments between syncs. Use
    // the real file backend to exercise a pack larger than that model limit.
    let tmp = tempfile::tempdir().expect("pack directory");
    let dir = tmp.path();
    // A second sync on the same packed file would fail this publication.
    let fault = FaultFs::new(
        RealFs::default(),
        1,
        vec![Rule {
            op: Op::SyncAll,
            path: PathMatch::Exact(dir.join("catalog-0000000000000001-0000000000000001.hwc")),
            action: Action::SyncFailure,
            nth: Some(2),
            one_in: 1,
        }],
    )
    .expect("reject second pack sync");
    let defs: Vec<_> = (0..40).map(|slot| def(slot, 1, 1)).collect();
    let published = publish_manifest_v2(
        &fault,
        dir,
        &snapshot(1),
        None,
        [(TABLET, CatalogEdit::Replace(Box::new(defs.iter().cloned())))],
        &[],
        1,
    )
    .expect("publish with one data pack sync");
    assert_eq!(published.catalog.packs.len(), 2);
    let pack = published.catalog.roots[&TABLET].pack;
    assert!(published.catalog.packs[&pack].count > defs.len() as u64);
    assert_eq!(definitions(&fault, dir, &published.catalog), defs);
}

fn mixed_parts() -> (CrashFs, &'static Path, NodeManifestSnapshot, TimedSample) {
    let (fs, dir) = directory();
    let row = TimedSample {
        series_id: def(0, 1, 1).series_id,
        timestamp_ms: 6000,
        start_timestamp_ms: 0,
        value: SampleValue::Float(4.0),
        origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
    };
    let l0_path = dir.join(l0_part_filename(1));
    let l1_path = dir.join(l1_part_filename(2));
    let scope = ScopeId(1);
    let l0 = write_l0_part_file(
        &fs,
        &l0_path,
        1,
        TABLET,
        BTreeMap::from([(scope, vec![row.clone()])]),
        1,
    )
    .expect("write L0 part");
    let l1 = write_l1_part_file(
        &fs,
        &l1_path,
        L1PartBuildParams {
            part_id: 2,
            level: 1,
            tablet_id: TABLET,
            scope_id: scope,
            hash_shard: (0, 0),
            zstd_level: 1,
        },
        vec![row.clone()],
    )
    .expect("write L1 part");
    let mut snapshot = snapshot(1);
    snapshot.next_part_id = 3;
    snapshot.tablets[0].l0_parts.push(l0);
    snapshot.tablets[0].l1_parts.push(l1);
    (fs, dir, snapshot, row)
}

fn project_parts(snapshot: &mut NodeManifestSnapshot) {
    for tablet in &mut snapshot.tablets {
        *tablet = TabletManifestEntry::for_catalog(
            tablet.scope_group,
            &tablet.fence,
            &tablet.coverage,
            tablet.retry_ledger_entries.clone(),
            tablet.l0_parts.iter(),
            tablet.l1_parts.iter(),
        );
    }
}

#[test]
fn projected_l1_parts_share_only_the_empty_bitmap() {
    let (_, _, mut snapshot, _) = mixed_parts();
    let mut other = snapshot.tablets[0].l1_parts[0].clone();
    other.part_id = 3;
    other.scope_id = ScopeId(2);
    snapshot.next_part_id = 4;
    snapshot.tablets[0].l1_parts.push(other);
    project_parts(&mut snapshot);

    let parts = &mut snapshot.tablets[0].l1_parts;
    let stamp =
        |part: &SingleScopePartMeta| part.series_bitmap.index_stamp(&part.series_time_bounds);
    assert_eq!(stamp(&parts[0]), stamp(&parts[1]));
    assert_eq!((parts[1].part_id, parts[1].scope_id), (3, ScopeId(2)));
    assert!(parts[0].series_bitmap.is_empty());
    parts[0].series_bitmap.insert(SeriesId(1));
    assert!(parts[1].series_bitmap.is_empty());
}

#[test]
fn projected_part_references_produce_identical_root_and_pack_bytes() {
    let publish = |project: bool| {
        let (fs, dir, mut snapshot, _) = mixed_parts();
        if project {
            project_parts(&mut snapshot);
        }
        publish_manifest_v2(
            &fs,
            dir,
            &snapshot,
            None,
            [(TABLET, CatalogEdit::Replace(Box::new(std::iter::empty())))],
            &[dir.join(l0_part_filename(1)), dir.join(l1_part_filename(2))],
            1,
        )
        .unwrap();
        let files = fs.crash_image().files();
        assert!(files.contains_key(&dir.join(MANIFEST_FILENAME)));
        files
    };
    assert_eq!(publish(true), publish(false));
}

#[test]
fn projected_part_references_reject_invalid_membership_before_replacing_root() {
    let (fs, dir, mut original, _) = mixed_parts();
    let first = publish_manifest_v2(
        &fs,
        dir,
        &original,
        None,
        [(TABLET, CatalogEdit::Replace(Box::new(std::iter::empty())))],
        &[dir.join(l0_part_filename(1)), dir.join(l1_part_filename(2))],
        1,
    )
    .unwrap();
    let image = fs.crash_image();
    let previous = original.clone();
    original.manifest_seq += 1;
    for case in 0..4 {
        let fs = image.recover();
        let mut bad = original.clone();
        let tablet = &mut bad.tablets[0];
        match case {
            0 => tablet.l0_parts[0].tablet_id = TabletId(2),
            1 => tablet.l1_parts[0].tablet_id = TabletId(2),
            2 => tablet.l0_parts.push(tablet.l0_parts[0].clone()),
            _ => tablet.l1_parts[0].part_id = bad.next_part_id,
        }
        project_parts(&mut bad);
        assert!(matches!(
            publish_manifest_v2(&fs, dir, &bad, Some(&first.catalog), [], &[], 1),
            Err(ContractError::CorruptFormat(_))
        ));
        let reopened = read_manifest_generation(&fs.crash_image().recover(), dir)
            .unwrap()
            .unwrap();
        assert_eq!(reopened.snapshot, previous);
    }
}

#[test]
fn part_references_restore_verified_metadata() {
    let (fs, dir, snapshot, row) = mixed_parts();
    let l0_path = dir.join(l0_part_filename(1));
    let l1_path = dir.join(l1_part_filename(2));
    let mut projected = snapshot.clone();
    project_parts(&mut projected);
    publish_manifest_v2(
        &fs,
        dir,
        &projected,
        None,
        [(TABLET, CatalogEdit::Replace(Box::new(std::iter::empty())))],
        &[l0_path, l1_path.clone()],
        1,
    )
    .expect("publish references");
    assert_eq!(
        read_manifest_generation(&fs, dir)
            .expect("recover")
            .expect("root")
            .snapshot,
        snapshot
    );
    fs.unlink(&l1_path).expect("remove referenced L1");
    assert!(read_manifest_generation(&fs, dir).is_err());
    write_l1_part_file(
        &fs,
        &l1_path,
        L1PartBuildParams {
            part_id: 2,
            level: 1,
            tablet_id: TABLET,
            scope_id: ScopeId(2),
            hash_shard: (0, 0),
            zstd_level: 1,
        },
        vec![row],
    )
    .expect("substitute valid part with different scope ownership");
    assert!(matches!(
        read_manifest_generation(&fs, dir),
        Err(ContractError::CorruptFormat(
            "V2 L1 part reference mismatch"
        ))
    ));
}

#[test]
fn leaf_merge_validates_unchanged_records_across_frames_and_buckets() {
    let (fs, dir) = directory();
    let row = |local, seq| {
        let mut item = def(0, local, seq);
        item.canonical_labels
            .push(CanonicalLabel::new("city", "東京".repeat(900)).unwrap());
        item
    };
    let original = (1..=265)
        .filter(|local| local % 2 == 0)
        .map(|local| row(local, 5));
    let first = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(1),
        None,
        [(TABLET, CatalogEdit::Replace(Box::new(original)))],
        &[],
        1,
    )
    .unwrap();
    let updates = (1..=265)
        .filter(|local| local % 2 != 0 || [4, 88, 256].contains(local))
        .map(|local| row(local, if local == 88 { 9 } else { 2 }));
    let second = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(2),
        Some(&first.catalog),
        [(TABLET, CatalogEdit::Upsert(Box::new(updates)))],
        &[],
        1,
    )
    .unwrap();
    let expected: Vec<_> = (1..=265)
        .map(|local| {
            row(
                local,
                if local % 2 != 0 || matches!(local, 4 | 256) {
                    2
                } else {
                    5
                },
            )
        })
        .collect();
    assert_eq!(definitions(&fs, dir, &second.catalog), expected);
    assert_eq!(definitions(&fs, dir, &first.catalog).len(), 132);
    for changed_scope in [false, true] {
        let fs = fs.crash_image().recover();
        let mut conflict = row(240, 1);
        if changed_scope {
            conflict.scope_id = ScopeId(2);
        } else {
            conflict.canonical_labels[1].value.push('x');
        }
        let result = publish_manifest_v2(
            &fs,
            dir,
            &snapshot(3),
            Some(&second.catalog),
            [(
                TABLET,
                CatalogEdit::Upsert(Box::new(std::iter::once(conflict))),
            )],
            &[],
            1,
        );
        let error = result.err().expect("conflicting definition accepted");
        assert!(
            matches!(error, ContractError::SeriesDefinitionConflict { .. }),
            "{error:?}"
        );
        let reopened = read_manifest_generation(&fs, dir).unwrap().unwrap();
        assert_eq!(reopened.snapshot, snapshot(2));
        assert_eq!(definitions(&fs, dir, &reopened.catalog.unwrap()), expected);
    }
}

#[test]
fn packed_definition_frames_cross_the_v1_raw_limit_and_check_crc() {
    let tmp = tempfile::tempdir().expect("temp directory");
    let fs = RealFs::default();
    let dir = tmp.path();
    let definitions: Vec<_> = (1..=257)
        .map(|local| {
            let mut series = def(0, local, 1);
            series.canonical_labels[0].value = "a".repeat(260 * 1024);
            series
        })
        .collect();
    assert!(
        definitions.len() * definitions[0].canonical_labels[0].value.len()
            > MAX_DECOMPRESSED_META_BYTES
    );
    let publication = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(1),
        None,
        [(
            TABLET,
            CatalogEdit::Replace(Box::new(definitions.iter().cloned())),
        )],
        &[],
        1,
    )
    .expect("publish more than 64 MiB of raw definitions");
    let opened = read_manifest_generation(&fs, dir)
        .expect("reopen")
        .expect("root");
    let root = opened.catalog.expect("catalog");
    let mut iter = definitions.iter();
    root.visit_tablet_defs(&fs, dir, TABLET, |d| {
        assert_eq!(Some(&d), iter.next());
        Ok(())
    })
    .expect("stream large catalog");
    assert!(iter.next().is_none());

    // The first object in the data pack is the first leaf. Corrupt the first
    // length-prefixed frame's compressed payload without changing pack length.
    let pack = publication.catalog.roots[&TABLET].pack;
    let file = fs
        .open(&dir.join(pack.filename()), Open::RW)
        .expect("open pack");
    let body = 53 + 4 + 4;
    let mut byte = [0; 1];
    read_exact_at(&file, &mut byte, body).expect("read frame");
    byte[0] ^= 1;
    write_all_at(&file, &byte, body).expect("damage payload");
    assert!(root
        .visit_tablet_defs(&fs, dir, TABLET, |_| Ok(()))
        .is_err());
    let mut update = definitions[200].clone();
    update.first_origin = OriginSeq::ZERO;
    assert!(publish_manifest_v2(
        &fs,
        dir,
        &snapshot(2),
        Some(&root),
        [(
            TABLET,
            CatalogEdit::Upsert(Box::new(std::iter::once(update)))
        )],
        &[],
        1,
    )
    .is_err());
    assert_eq!(
        read_manifest_generation(&fs, dir)
            .unwrap()
            .unwrap()
            .snapshot,
        snapshot(1)
    );
    file.set_len(body).expect("truncate a referenced pack");
    assert!(matches!(
        read_manifest_generation(&fs, dir),
        Err(ContractError::CorruptFormat("catalog pack length mismatch"))
    ));
}
