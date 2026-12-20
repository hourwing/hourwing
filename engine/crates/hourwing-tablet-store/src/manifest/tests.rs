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
use std::collections::BTreeSet;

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
    snapshot_with_tablets(generation, &[TABLET])
}

fn snapshot_with_tablets(generation: u64, tablets: &[TabletId]) -> NodeManifestSnapshot {
    let slots = SlotRange::new(0, 127).expect("slots");
    let mut snapshot = NodeManifestSnapshot::empty();
    snapshot.manifest_seq = generation;
    snapshot.manifest_node_lsn = generation * 10;
    for &tablet in tablets {
        snapshot.tablets.push(TabletManifestEntry {
            scope_group: ScopeGroupId::SHARED,
            fence: TabletFenceState::new(tablet, slots, Epoch(1), TabletRole::Primary)
                .expect("fence"),
            coverage: CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, Epoch(1)),
            series_defs: Vec::new(),
            retry_ledger_entries: Vec::new(),
            l0_parts: Vec::new(),
            l1_parts: Vec::new(),
        });
    }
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
    tablet_definitions(fs, dir, root, TABLET)
}

fn tablet_definitions(
    fs: &impl Fs,
    dir: &Path,
    root: &CatalogRoot,
    tablet: TabletId,
) -> Vec<SeriesDef> {
    let mut definitions = Vec::new();
    root.visit_tablet_defs(fs, dir, tablet, |def| {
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
    let mut padded_slot1 = def(1, 1, 10);
    // Exceed the 64 KiB adaptive leaf threshold across slots 0 and 1 so slot 1
    // remains in its own reusable leaf pack while slot 0 is updated.
    padded_slot1
        .canonical_labels
        .push(CanonicalLabel::new("pad", "p".repeat(66 << 10)).unwrap());
    let original = [def(0, 1, 10), padded_slot1];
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
fn repack_production_threshold_retires_small_packs_and_preserves_history() {
    let (fs, dir) = directory();
    let threshold = repack::LIMITS.soft;
    let generations = threshold as u64 + 16;
    fs.set_limits(hourwing_faultfs::CrashLimits {
        max_file_bytes: 1 << 20,
        max_total_bytes: 256 << 20,
        max_nodes: 4 * threshold + 256,
    });
    let padded = |generation: u64| {
        let mut row = def(0, generation * 256, 1);
        row.canonical_labels
            .push(CanonicalLabel::new("pad", "x".repeat(66 << 10)).unwrap());
        row
    };
    let mut prior = None;
    let mut peak = 0;
    let mut merged = 0;
    for generation in 1..=generations {
        let rows = Box::new(std::iter::once(padded(generation)));
        let edit = if generation == 1 {
            CatalogEdit::Replace(rows)
        } else {
            CatalogEdit::Upsert(rows)
        };
        let cut = publish_manifest_v2(
            &fs,
            dir,
            &snapshot(generation),
            prior.as_ref(),
            [(TABLET, edit)],
            &[],
            1,
        )
        .unwrap();
        let count = cut.catalog.packs.len();
        peak = peak.max(count);
        if cut.retired_packs.len() > 1 {
            assert!(peak >= threshold);
            assert!(count < threshold);
            merged += 1;
        }
        cut.visit_obsolete_catalog_files(&fs, dir, |path| {
            fs.unlink(path).unwrap();
            Ok(())
        })
        .unwrap();
        fs.sync_dir(dir).unwrap();
        prior = Some(cut.catalog);
    }
    assert_eq!(peak, threshold);
    assert!(merged > 0);
    let recovered = fs.crash_image().recover();
    let root = read_manifest_generation(&recovered, dir)
        .unwrap()
        .unwrap()
        .catalog
        .unwrap();
    let remaining = live(&recovered, dir, &root).len();
    assert!(remaining < threshold);
    assert!(definitions(&recovered, dir, &root)
        .into_iter()
        .eq((1..=generations).map(padded)));
}

#[test]
fn repack_bounds_live_packs_while_appending_full_radix_leaves() {
    let (fs, dir) = directory();
    // CrashFs charges even unlinked inodes. Size the simulated disk for all
    // 64 generations independently of the compression ratio.
    fs.set_limits(hourwing_faultfs::CrashLimits {
        max_file_bytes: 256 << 10,
        max_total_bytes: 16 << 20,
        ..Default::default()
    });
    let mut prior = None;
    let mut partial = false;
    for generation in 1..=64 {
        // Every generation fills a NEW 256-ID bucket. No ordinary upsert
        // retires any of the old leaf references.
        let start = generation * 256;
        let rows = Box::new((start..start + 256).map(|id| def(0, id, 1)));
        let edit = if generation == 1 {
            CatalogEdit::Replace(rows)
        } else {
            CatalogEdit::Upsert(rows)
        };
        let published = publish_with_limits(
            (&fs, dir),
            &snapshot(generation),
            prior.as_ref(),
            [(TABLET, edit)],
            &[],
            1,
            repack::Limits {
                soft: 6,
                leaves: 16,
                ..repack::LIMITS
            },
        )
        .unwrap();
        let paths = live(&fs, dir, &published.catalog);
        // Check live pack references, including the small cuts waiting to merge.
        assert!(paths.len() <= 13, "generation {generation}: {paths:?}");
        partial |= published.catalog.repack_cursor.is_some();
        published
            .visit_obsolete_catalog_files(&fs, dir, |path| {
                assert!(!paths.contains(path));
                fs.unlink(path).unwrap();
                Ok(())
            })
            .unwrap();
        fs.sync_dir(dir).unwrap();
        prior = Some(published.catalog);
    }
    assert!(partial);
    let recovered = fs.crash_image().recover();
    let opened = read_manifest_generation(&recovered, dir).unwrap().unwrap();
    let root = opened.catalog.unwrap();
    assert_eq!(root.repack_cursor, None);
    live(&recovered, dir, &root);
    assert!(definitions(&recovered, dir, &root)
        .into_iter()
        .eq((256..65 * 256).map(|id| def(0, id, 1))));
}

#[test]
fn repack_merges_dirty_buckets_and_skips_removed_and_replaced_tablets() {
    let (fs, dir) = directory();
    let [removed, replaced, idle, changed] = [TABLET, TabletId(2), TabletId(3), TabletId(4)];
    let tablets = [removed, replaced, idle, changed];
    let original = [def(0, 256, 5), def(0, 768, 5)];
    let first = publish_manifest_v2(
        &fs,
        dir,
        &snapshot_with_tablets(1, &tablets),
        None,
        tablets.map(|id| (id, CatalogEdit::Replace(Box::new(original.iter().cloned())))),
        &[],
        1,
    )
    .unwrap();
    let replacement = [def(1, 1, 1)];
    // Dirty keys before, within, between and after the forced buckets.
    let updates = [
        def(0, 1, 1),
        def(0, 256, 2),
        def(0, 257, 3),
        def(0, 512, 3),
        def(0, 768, 9),
        def(1, 1, 4),
    ];
    let second = publish_with_limits(
        (&fs, dir),
        &snapshot_with_tablets(2, &[replaced, idle, changed]),
        Some(&first.catalog),
        [
            (
                changed,
                CatalogEdit::Upsert(Box::new(updates.iter().cloned())),
            ),
            (
                replaced,
                CatalogEdit::Replace(Box::new(replacement.iter().cloned())),
            ),
            (removed, CatalogEdit::Remove),
        ],
        &[],
        1,
        repack::Limits {
            soft: 2,
            leaves: 4,
            ..repack::LIMITS
        },
    )
    .unwrap();
    assert_eq!(second.retired_packs.len(), 2);
    assert_eq!(live(&fs, dir, &second.catalog).len(), 2);
    assert_eq!(definitions(&fs, dir, &first.catalog), original);
    let root = read_manifest_generation(&fs, dir)
        .unwrap()
        .unwrap()
        .catalog
        .unwrap();
    assert!(!root.roots.contains_key(&removed));
    assert_eq!(tablet_definitions(&fs, dir, &root, replaced), replacement);
    assert_eq!(tablet_definitions(&fs, dir, &root, idle), original);
    let mut expected = updates;
    expected[4] = original[1].clone();
    assert_eq!(tablet_definitions(&fs, dir, &root, changed), expected);
}

#[test]
fn repack_group_tracks_only_live_keys_across_removal_replacement_and_upsert() {
    let (fs, dir) = directory();
    let [idle, changed, replaced, removed] = [TABLET, TabletId(2), TabletId(3), TabletId(4)];
    let all = [idle, changed, replaced, removed];
    let limits = repack::Limits {
        soft: 2,
        full: 3,
        ..repack::LIMITS
    };
    let original = [def(0, 256, 5), def(0, 512, 5)];
    let first = publish_manifest_v2(
        &fs,
        dir,
        &snapshot_with_tablets(1, &all),
        None,
        all.map(|id| (id, CatalogEdit::Replace(Box::new(original.iter().cloned())))),
        &[],
        1,
    )
    .unwrap();
    // Capture a complete group, including a change in an existing bucket.
    let second = publish_with_limits(
        (&fs, dir),
        &snapshot_with_tablets(2, &all),
        Some(&first.catalog),
        [(
            changed,
            CatalogEdit::Upsert(Box::new(std::iter::once(def(0, 257, 3)))),
        )],
        &[],
        1,
        limits,
    )
    .unwrap();
    assert!(second.catalog.recent.is_some());
    let snapshot = |generation| snapshot_with_tablets(generation, &[idle, changed, replaced]);
    let third = publish_with_limits(
        (&fs, dir),
        &snapshot(3),
        Some(&second.catalog),
        [(removed, CatalogEdit::Remove)],
        &[],
        1,
        limits,
    )
    .unwrap();
    assert_eq!(third.retired_packs, [second.catalog.metadata.pack]);
    assert!(third.catalog.recent.is_some());
    let next = [def(0, 256, 2), def(0, 257, 8), def(0, 768, 4)];
    let replacement = [def(1, 1, 1)];
    let fourth = publish_with_limits(
        (&fs, dir),
        &snapshot(4),
        Some(&third.catalog),
        [
            (changed, CatalogEdit::Upsert(Box::new(next.iter().cloned()))),
            (
                replaced,
                CatalogEdit::Replace(Box::new(replacement.iter().cloned())),
            ),
        ],
        &[],
        1,
        limits,
    )
    .unwrap();
    let root = &fourth.catalog;
    assert_eq!(fourth.retired_packs.len(), 2);
    assert_eq!(live(&fs, dir, root).len(), 2);
    assert_eq!(tablet_definitions(&fs, dir, root, idle), original);
    assert_eq!(tablet_definitions(&fs, dir, root, replaced), replacement);
    assert!(!root.roots.contains_key(&removed));
    assert_eq!(
        tablet_definitions(&fs, dir, root, changed),
        [
            def(0, 256, 2),
            def(0, 257, 3),
            def(0, 512, 5),
            def(0, 768, 4)
        ]
    );
    assert_eq!(
        tablet_definitions(&fs, dir, &second.catalog, removed),
        original
    );

    // Corrupt a forced-only leaf. Knowing its cost must not bypass the CRC.
    assert!(root.recent.is_some());
    let pack = root.roots[&idle].pack;
    let file = fs.open(&dir.join(pack.filename()), Open::RW).unwrap();
    let body = 53 + 4 + 4;
    let mut byte = [0; 1];
    read_exact_at(&file, &mut byte, body).unwrap();
    byte[0] ^= 1;
    write_all_at(&file, &byte, body).unwrap();
    assert!(publish_with_limits(
        (&fs, dir),
        &snapshot(5),
        Some(root),
        [(
            changed,
            CatalogEdit::Upsert(Box::new(std::iter::once(def(0, 1024, 1))))
        )],
        &[],
        1,
        limits,
    )
    .is_err());
    assert_eq!(
        read_manifest_generation(&fs, dir)
            .unwrap()
            .unwrap()
            .snapshot,
        snapshot(4)
    );
}

#[test]
fn repack_oversize_leaf_advances_once_and_metadata_only_preserves_cursor() {
    let (fs, dir) = directory();
    let mut original = [def(0, 1, 1), def(0, 2, 1), def(1, 1, 1)];
    for row in &mut original[..2] {
        row.canonical_labels
            .push(CanonicalLabel::new("wide", "w".repeat(files::TARGET_RAW_BYTES)).unwrap());
    }
    let first = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(1),
        None,
        [(
            TABLET,
            CatalogEdit::Replace(Box::new(original.iter().cloned())),
        )],
        &[],
        1,
    )
    .unwrap();
    let initial_pack = first.catalog.roots[&TABLET].pack;
    let add = |slot| {
        [(
            TABLET,
            CatalogEdit::Upsert(Box::new(std::iter::once(def(slot, 1, 1)))),
        )]
    };
    let tiny = || repack::Limits {
        soft: 2,
        bytes: 1,
        ..repack::LIMITS
    };
    let mut root = publish_with_limits(
        (&fs, dir),
        &snapshot(2),
        Some(&first.catalog),
        add(4),
        &[],
        1,
        tiny(),
    )
    .unwrap()
    .catalog;
    let last = (TABLET, original[2].series_id.0 >> 8);
    assert_eq!(root.repack_cursor, Some((last, last)));
    assert!(root.packs.contains_key(&initial_pack));
    for generation in 3..=4 {
        let empty =
            (generation == 4).then(|| (TABLET, CatalogEdit::Upsert(Box::new(std::iter::empty()))));
        let cut = publish_with_limits(
            (&fs, dir),
            &snapshot(generation),
            Some(&root),
            empty,
            &[],
            1,
            repack::Limits { full: 2, ..tiny() },
        )
        .unwrap();
        assert_eq!(cut.retired_packs, [root.metadata.pack]);
        assert_eq!(cut.catalog.roots, root.roots);
        assert_eq!(cut.catalog.repack_cursor, root.repack_cursor);
        root = cut.catalog;
    }
    // Move the shared ancestors to another pack. The previous data pack now
    // contains only slots 0 and 4, outside the cursor and the one-leaf budget.
    let outside = root.roots[&TABLET].pack;
    let middle = publish_manifest_v2(&fs, dir, &snapshot(5), Some(&root), add(2), &[], 1)
        .unwrap()
        .catalog;
    let fault = FaultFs::new(
        fs.clone(),
        1,
        vec![Rule::once(
            Op::Open,
            PathMatch::Exact(dir.join(outside.filename())),
            Action::Eio,
        )],
    )
    .unwrap();
    let next = publish_with_limits(
        (&fault, dir),
        &snapshot(6),
        Some(&middle),
        add(3),
        &[],
        1,
        tiny(),
    )
    .unwrap()
    .catalog;
    // The sweep ends at its original last key. Slots 2, 3 and 4 arrived
    // later and must not keep this sweep running.
    assert_eq!(next.repack_cursor, None);
    assert!(!next.packs.contains_key(&initial_pack));
    assert!(next.packs.contains_key(&outside));
    live(&fs, dir, &next);
    assert!(definitions(&fs, dir, &next)
        .into_iter()
        .eq(original
            .into_iter()
            .chain([def(2, 1, 1), def(3, 1, 1), def(4, 1, 1)])));
}

#[test]
fn repack_charges_all_raw_frames_of_compressible_leaves() {
    for rows in [48_u64, 256] {
        let (fs, dir) = directory();
        fs.set_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 256 << 10,
            max_total_bytes: 2 << 20,
            ..Default::default()
        });
        // Each leaf has multiple frames. Two smaller leaves fit in 2 MiB,
        // while one full leaf alone is over 4 MiB before compression.
        let original = (1_u64..=3).flat_map(move |bucket| {
            (0..rows).map(move |i| {
                let mut row = def(0, bucket * 256 + i, 1);
                row.canonical_labels
                    .push(CanonicalLabel::new("pad", "z".repeat(16 << 10)).unwrap());
                row
            })
        });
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
        let limits = repack::Limits {
            soft: 2,
            full: 3,
            ..repack::LIMITS
        };
        let old = first.catalog.roots[&TABLET].pack;
        assert!(first.catalog.packs[&old].len < limits.bytes);
        let cut = publish_with_limits(
            (&fs, dir),
            &snapshot(2),
            Some(&first.catalog),
            [(
                TABLET,
                CatalogEdit::Upsert(Box::new(std::iter::once(def(0, 1024, 1)))),
            )],
            &[],
            1,
            limits,
        )
        .unwrap();
        // The group path cannot keep an oversized leaf as part of a batch.
        assert_eq!(cut.catalog.recent.is_some(), rows == 48);
        // Measure actual decoded output, independently of the cost probe.
        let mut rewritten = Vec::new();
        let mut raw_bytes = 0u64;
        catalog::visit_leaf_refs(
            &mut PackReaders::new(&fs, dir),
            TABLET,
            catalog::ROOT_DEPTH,
            0,
            cut.catalog.roots[&TABLET],
            0,
            &mut |readers, leaf| {
                if leaf.bucket < 4 && leaf.file.pack != old {
                    rewritten.push(leaf.bucket);
                    let key = files::FileKey {
                        kind: if leaf.depth == 0 {
                            0
                        } else {
                            files::ADAPTIVE_LEAF_KIND_BASE + leaf.depth
                        },
                        tablet: TABLET,
                        key: leaf.prefix,
                    };
                    let mut input = readers.open(leaf.file, key)?;
                    while let Some(raw) = input.frame(MAX_DECOMPRESSED_META_BYTES)? {
                        raw_bytes += raw.len() as u64;
                    }
                }
                Ok(true)
            },
        )
        .unwrap();
        if rows == 48 {
            assert_eq!(rewritten, [1, 2]);
            assert!((1_500_000..=limits.raw_bytes).contains(&raw_bytes));
        } else {
            assert_eq!(rewritten, [1]);
            assert!(raw_bytes > 4 << 20);
        }
        assert_eq!(
            cut.catalog.repack_cursor,
            Some(((TABLET, rewritten.len() as u64 + 1), (TABLET, 3)))
        );
        assert_eq!(
            definitions(&fs, dir, &cut.catalog).len(),
            (3 * rows + 1) as usize
        );
        live(&fs, dir, &cut.catalog);
    }
}

#[test]
fn repack_full_scan_step_still_allows_small_packs_to_merge() {
    let (fs, dir) = directory();
    let fixed_depth = repack::Limits {
        adaptive_leaf_bytes: 0,
        ..repack::LIMITS
    };
    let first = publish_with_limits(
        (&fs, dir),
        &snapshot(1),
        None,
        [(
            TABLET,
            CatalogEdit::Replace(Box::new((1..=130).map(|i| def(0, 256 * i, 1)))),
        )],
        &[],
        1,
        fixed_depth,
    )
    .unwrap();
    let append = |generation| {
        [(
            TABLET,
            CatalogEdit::Upsert(Box::new(std::iter::once(def(
                0,
                (129 + generation) * 256,
                1,
            )))),
        )]
    };
    let mut root = publish_with_limits(
        (&fs, dir),
        &snapshot(2),
        Some(&first.catalog),
        append(2),
        &[],
        1,
        fixed_depth,
    )
    .unwrap()
    .catalog;
    let limits = repack::Limits {
        soft: 2,
        ..fixed_depth
    };
    for generation in 3..=9 {
        let cut = publish_with_limits(
            (&fs, dir),
            &snapshot(generation),
            Some(&root),
            append(generation),
            &[],
            1,
            limits,
        )
        .unwrap();
        root = cut.catalog;
        live(&fs, dir, &root);
        // 128 old leaves plus one new leaf exceed the hint capacity.
        // The next four small packs should merge without touching the
        // cold range. Then the sweep must finish at the old high key.
        if generation < 9 {
            assert_eq!(root.repack_cursor, Some(((TABLET, 129), (TABLET, 131))));
        }
        if generation == 8 {
            assert_eq!(cut.retired_packs.len(), 5);
        }
    }
    assert_eq!(root.repack_cursor, None);
    assert_eq!(root.packs.len(), 4);
    assert!(definitions(&fs, dir, &root)
        .into_iter()
        .eq((1..=138).map(|i| def(0, 256 * i, 1))));
}

#[test]
fn repack_groups_new_packs_when_appends_keep_pace_with_the_sweep() {
    let (fs, dir) = directory();
    // CrashFs retains unlinked inodes, including replaced MANIFEST files.
    fs.set_limits(hourwing_faultfs::CrashLimits {
        max_nodes: 768,
        max_total_bytes: 8 << 20,
        ..Default::default()
    });
    let mut prior = None;
    let mut cold = None;
    let mut merged = 0;
    // Continue past the 128-leaf group limit. A new small cut must not
    // lose its eligibility just because its predecessor filled the group.
    for generation in 1..=192 {
        let rows = Box::new(std::iter::once(def(0, 256 * generation, 1)));
        let edit = if generation == 1 {
            CatalogEdit::Replace(rows)
        } else {
            CatalogEdit::Upsert(rows)
        };
        // Discover just one cold leaf per step. A group of previously
        // discovered keys has its own 128-leaf cap and the same byte caps.
        let cut = publish_with_limits(
            (&fs, dir),
            &snapshot(generation),
            prior.as_ref(),
            [(TABLET, edit)],
            &[],
            1,
            repack::Limits {
                soft: 2,
                full: 5,
                leaves: 1,
                adaptive_leaf_bytes: 0,
                ..repack::LIMITS
            },
        )
        .unwrap();
        // Count actual referenced files, not open handles. A fixed cold
        // pack surviving the entire run rules out a disguised full rewrite.
        let paths = live(&fs, dir, &cut.catalog);
        assert!(paths.len() < 5, "generation {generation}: {paths:?}");
        if generation == 3 {
            cold = Some(cut.catalog.roots[&TABLET].pack);
        }
        if let Some(pack) = cold {
            assert!(
                cut.catalog.packs.contains_key(&pack),
                "generation {generation}"
            );
        }
        if cut.retired_packs.len() >= 3 {
            merged += 1;
        }
        cut.visit_obsolete_catalog_files(&fs, dir, |path| {
            assert!(!paths.contains(path));
            fs.unlink(path).unwrap();
            Ok(())
        })
        .unwrap();
        fs.sync_dir(dir).unwrap();
        prior = Some(cut.catalog);
    }
    assert!(merged > 20);
    let recovered = fs.crash_image().recover();
    let root = read_manifest_generation(&recovered, dir)
        .unwrap()
        .unwrap()
        .catalog
        .unwrap();
    assert!(root.recent.is_none());
    assert!(live(&recovered, dir, &root).len() < 5);
    assert!(definitions(&recovered, dir, &root)
        .into_iter()
        .eq((1..=192).map(|g| def(0, 256 * g, 1))));
}

#[test]
fn repack_rebuilds_after_repeated_cursor_loss() {
    let (fs, dir) = directory();
    let mut rebuilt = false;
    for generation in 1..=12 {
        let prior = read_manifest_generation(&fs, dir)
            .unwrap()
            .and_then(|opened| opened.catalog);
        let rows = Box::new(std::iter::once(def(0, 256 * generation, 1)));
        let edit = if generation == 1 {
            CatalogEdit::Replace(rows)
        } else {
            CatalogEdit::Upsert(rows)
        };
        let cut = publish_with_limits(
            (&fs, dir),
            &snapshot(generation),
            prior.as_ref(),
            [(TABLET, edit)],
            &[],
            1,
            repack::Limits {
                soft: 2,
                full: 5,
                leaves: 1,
                adaptive_leaf_bytes: 0,
                ..repack::LIMITS
            },
        )
        .unwrap();
        if prior.is_some_and(|old| old.packs.len() == 5) {
            assert_eq!(cut.retired_packs.len(), 5);
            assert_eq!(cut.catalog.packs.len(), 2);
            assert_eq!(cut.catalog.repack_cursor, None);
            rebuilt = true;
        }
        assert!(live(&fs, dir, &cut.catalog).len() <= 5);
        assert!(definitions(&fs, dir, &cut.catalog)
            .into_iter()
            .eq((1..=generation).map(|g| def(0, 256 * g, 1))));
    }
    assert!(rebuilt);
}

#[test]
fn crash_images_select_complete_old_or_new_generation() {
    for limits in [
        repack::LIMITS,
        repack::Limits {
            soft: 2,
            ..repack::LIMITS
        },
        repack::Limits {
            soft: 2,
            full: 2,
            ..repack::LIMITS
        },
    ] {
        check_crash_images(limits);
    }
}

fn check_crash_images(limits: repack::Limits) {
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
    let published = publish_with_limits(
        (&fs, dir),
        &snapshot(2),
        Some(&first.catalog),
        [(TABLET, CatalogEdit::Upsert(Box::new(new.iter().cloned())))],
        &[],
        1,
        limits,
    )
    .expect("second generation");
    published
        .visit_obsolete_catalog_files(&fs, dir, |path| {
            fs.unlink(path).unwrap();
            Ok(())
        })
        .unwrap();
    fs.sync_dir(dir).unwrap();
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
    let defs: Vec<_> = (0..40)
        .map(|slot| {
            let mut row = def(slot, 1, 1);
            row.canonical_labels
                .push(CanonicalLabel::new("pad", "k".repeat(4 << 10)).unwrap());
            row
        })
        .collect();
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

#[test]
fn adaptive_leaf_shrinks_6443_series_catalog_far_below_1_mib() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs = RealFs::default();
    let dir = tmp.path();
    let tablet_count = 32u64;
    let slots_per_tablet = 128u16;
    let mut snap = NodeManifestSnapshot::empty();
    snap.manifest_seq = 1;
    snap.manifest_node_lsn = 10;
    for t in 0..tablet_count {
        let tid = TabletId(t + 1);
        let slots = SlotRange::new(
            (t as u16) * slots_per_tablet,
            (t as u16 + 1) * slots_per_tablet - 1,
        )
        .unwrap();
        snap.tablets.push(TabletManifestEntry {
            scope_group: ScopeGroupId::SHARED,
            fence: TabletFenceState::new(tid, slots, Epoch(1), TabletRole::Primary).unwrap(),
            coverage: CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, Epoch(1)),
            series_defs: Vec::new(),
            retry_ledger_entries: Vec::new(),
            l0_parts: Vec::new(),
            l1_parts: Vec::new(),
        });
    }

    // 6,443 realistic Prometheus series spread across all 4,096 slots (32 tablets).
    let mut by_tablet: BTreeMap<TabletId, Vec<SeriesDef>> = BTreeMap::new();
    let mut next_local = [1u64; 4096];
    for idx in 0..6443usize {
        let slot = (idx * 37) % 4096;
        let tid = TabletId((slot / slots_per_tablet as usize) as u64 + 1);
        let local = next_local[slot];
        next_local[slot] += 1;
        let row = SeriesDef::new(
            ScopeId(1),
            SeriesId::encode(SlotId(slot as u16), local).unwrap(),
            vec![
                CanonicalLabel::new("__name__", format!("node_cpu_seconds_total_{}", idx % 120))
                    .unwrap(),
                CanonicalLabel::new("instance", format!("127.0.0.1:{}", 9100 + (idx % 12)))
                    .unwrap(),
                CanonicalLabel::new("job", "hourwing_scrape").unwrap(),
                CanonicalLabel::new("mode", format!("mode_{}", idx % 8)).unwrap(),
            ],
            OriginSeq::new(Epoch(1), TabletSeq(1), idx as u32),
        )
        .unwrap();
        by_tablet.entry(tid).or_default().push(row);
    }
    for defs in by_tablet.values_mut() {
        defs.sort_by_key(|d| d.series_id);
    }

    let edits = by_tablet
        .iter()
        .map(|(&tid, defs)| (tid, CatalogEdit::Replace(Box::new(defs.iter().cloned()))));
    let published = publish_manifest_v2(&fs, dir, &snap, None, edits, &[], 1).unwrap();

    // Every tablet (~201 series, ~20 KiB raw) collapses into a single adaptive root leaf.
    let data_pack = published.catalog.roots[&TabletId(1)].pack;
    assert_eq!(published.catalog.packs[&data_pack].count, tablet_count);
    let total_pack_bytes: u64 = published.catalog.packs.values().map(|p| p.len).sum();
    assert!(
        total_pack_bytes < 256 << 10,
        "expected 6,443-series catalog pack < 256 KiB, got {total_pack_bytes} bytes"
    );

    let reopened = read_manifest_generation(&fs, dir)
        .unwrap()
        .unwrap()
        .catalog
        .unwrap();
    live(&fs, dir, &reopened);
    for (&tid, expected) in &by_tablet {
        assert_eq!(&tablet_definitions(&fs, dir, &reopened, tid), expected);
    }
}

#[test]
fn adaptive_leaf_keeps_realistic_multi_label_6443_series_collapsed_and_compact() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs = RealFs::default();
    let dir = tmp.path();
    let tablet_count = 32u64;
    let slots_per_tablet = 128u16;
    let mut snap = NodeManifestSnapshot::empty();
    snap.manifest_seq = 1;
    snap.manifest_node_lsn = 1;
    for t in 0..tablet_count {
        let start = (t as u16) * slots_per_tablet;
        let end = start + slots_per_tablet - 1;
        snap.tablets.push(TabletManifestEntry {
            scope_group: ScopeGroupId::SHARED,
            fence: TabletFenceState::new(
                TabletId(t + 1),
                SlotRange::new(start, end).unwrap(),
                Epoch(1),
                TabletRole::Primary,
            )
            .unwrap(),
            coverage: CoverageManifest::new_full(
                ScopeGroupId::SHARED,
                TabletId(t + 1),
                SlotRange::new(start, end).unwrap(),
                Epoch(1),
            ),
            series_defs: Vec::new(),
            retry_ledger_entries: Vec::new(),
            l0_parts: Vec::new(),
            l1_parts: Vec::new(),
        });
    }

    // Realistic ~155 B raw multi-label series (6,443 series across 32 tablets = ~31 KiB raw/tablet).
    // Previously this crossed the 24 KiB adaptive cap and shattered into 128 tiny per-slot leaves.
    let mut by_tablet: BTreeMap<TabletId, Vec<SeriesDef>> = BTreeMap::new();
    let mut next_local: BTreeMap<u16, u64> = BTreeMap::new();
    for i in 0..6_443u64 {
        let slot = (i as u16) % (tablet_count as u16 * slots_per_tablet);
        let tid = TabletId(u64::from(slot / slots_per_tablet) + 1);
        let local = {
            let entry = next_local.entry(slot).or_insert(0);
            *entry += 1;
            *entry
        };
        let row = SeriesDef::new(
            ScopeId(2),
            SeriesId::encode(SlotId(slot), local).unwrap(),
            vec![
                CanonicalLabel::new("__name__", "http_request_duration_seconds_bucket").unwrap(),
                CanonicalLabel::new("handler", format!("/api/v1/resource/{:02}", i % 24)).unwrap(),
                CanonicalLabel::new(
                    "instance",
                    format!("10.24.{}.{}:8080", (i / 256) % 32, (i % 256) + 1),
                )
                .unwrap(),
                CanonicalLabel::new("job", "api-gateway").unwrap(),
                CanonicalLabel::new("le", format!("{:.3}", (i % 11) as f64 * 0.25)).unwrap(),
                CanonicalLabel::new("method", "GET").unwrap(),
                CanonicalLabel::new("series_seq", format!("{i}")).unwrap(),
                CanonicalLabel::new("service", format!("svc-{:02}", i % 16)).unwrap(),
            ],
            OriginSeq::new(Epoch(1), TabletSeq::FIRST, 0),
        )
        .unwrap();
        by_tablet.entry(tid).or_default().push(row);
    }
    for defs in by_tablet.values_mut() {
        defs.sort_by_key(|d| d.series_id);
    }

    let edits = by_tablet
        .iter()
        .map(|(&tid, defs)| (tid, CatalogEdit::Replace(Box::new(defs.iter().cloned()))));
    let published = publish_manifest_v2(&fs, dir, &snap, None, edits, &[], 1).unwrap();

    // Every tablet (~31 KiB raw) stays collapsed in one adaptive root leaf (32 objects total).
    let data_pack = published.catalog.roots[&TabletId(1)].pack;
    assert_eq!(published.catalog.packs[&data_pack].count, tablet_count);
    let data_pack_bytes = published.catalog.packs[&data_pack].len;
    assert!(
        data_pack_bytes < 200 << 10,
        "expected realistic 6,443-series data pack < 200 KiB (< 32 B/series per copy), got {data_pack_bytes} bytes"
    );

    let reopened = read_manifest_generation(&fs, dir)
        .unwrap()
        .unwrap()
        .catalog
        .unwrap();
    live(&fs, dir, &reopened);
    for (&tid, expected) in &by_tablet {
        assert_eq!(&tablet_definitions(&fs, dir, &reopened, tid), expected);
    }
}

#[test]
fn adaptive_leaf_splits_smoothly_across_threshold_and_reads_legacy_trees() {
    let (fs, dir) = directory();
    // 1. Start as a legacy fixed-depth tree (adaptive_leaf_bytes = 0).
    let legacy_rows = [def(0, 1, 10), def(1, 1, 10)];
    let legacy = publish_with_limits(
        (&fs, dir),
        &snapshot(1),
        None,
        [(
            TABLET,
            CatalogEdit::Replace(Box::new(legacy_rows.iter().cloned())),
        )],
        &[],
        1,
        repack::Limits {
            adaptive_leaf_bytes: 0,
            ..repack::LIMITS
        },
    )
    .unwrap();
    assert_eq!(definitions(&fs, dir, &legacy.catalog), legacy_rows);

    // 2. Incrementally update the legacy tree with adaptive leaves enabled.
    let added = [def(0, 1, 5), def(2, 1, 11)];
    let updated = publish_manifest_v2(
        &fs,
        dir,
        &snapshot(2),
        Some(&legacy.catalog),
        [(TABLET, CatalogEdit::Upsert(Box::new(added.iter().cloned())))],
        &[],
        1,
    )
    .unwrap();
    assert_eq!(
        definitions(&fs, dir, &updated.catalog),
        [def(0, 1, 5), def(1, 1, 10), def(2, 1, 11)]
    );

    // 3. Start fresh as a single adaptive root leaf and grow across the split
    //    threshold while recording CrashFs namespace images.
    let (fs2, dir2) = directory();
    let initial = [def(0, 1, 1), def(1, 1, 1)];
    let small = publish_manifest_v2(
        &fs2,
        dir2,
        &snapshot(1),
        None,
        [(
            TABLET,
            CatalogEdit::Replace(Box::new(initial.iter().cloned())),
        )],
        &[],
        1,
    )
    .unwrap();
    let small_pack = small.catalog.roots[&TABLET].pack;
    assert_eq!(small.catalog.packs[&small_pack].count, 1);

    let mut big_rows = Vec::new();
    for slot in 0..8u16 {
        let mut row = def(slot, 2, 2);
        row.canonical_labels
            .push(CanonicalLabel::new("pad", "v".repeat(12 << 10)).unwrap());
        big_rows.push(row);
    }
    big_rows.sort_by_key(|d| d.series_id);

    fs2.start_recording(128).unwrap();
    let split = publish_manifest_v2(
        &fs2,
        dir2,
        &snapshot(2),
        Some(&small.catalog),
        [(
            TABLET,
            CatalogEdit::Upsert(Box::new(big_rows.iter().cloned())),
        )],
        &[],
        1,
    )
    .unwrap();
    let split_pack = split.catalog.roots[&TABLET].pack;
    // Root split into branches + 8 slot adaptive leaves (far fewer than 7*8 fixed nodes).
    assert!(split.catalog.packs[&split_pack].count >= 10);
    assert!(split.catalog.packs[&split_pack].count < 20);

    let mut expected: Vec<_> = initial.into_iter().chain(big_rows).collect();
    expected.sort_by_key(|d| d.series_id);
    for step in fs2.steps() {
        for state in step.namespace_images(128).unwrap() {
            let fresh = state.recover();
            let opened = read_manifest_generation(&fresh, dir2).unwrap().unwrap();
            let root = opened.catalog.unwrap();
            live(&fresh, dir2, &root);
            let actual = definitions(&fresh, dir2, &root);
            if opened.snapshot.manifest_seq == 1 {
                assert_eq!(actual, [def(0, 1, 1), def(1, 1, 1)]);
            } else {
                assert_eq!(actual, expected);
            }
        }
    }
}

#[test]
fn adaptive_leaf_repack_handles_split_with_nonzero_high_slot() {
    let (fs, dir) = directory();
    let high_slots = SlotRange::new(256, 383).unwrap();
    let snap = |generation: u64| {
        let mut s = NodeManifestSnapshot::empty();
        s.manifest_seq = generation;
        s.manifest_node_lsn = generation * 10;
        for (tid, slots) in [
            (TabletId(1), SlotRange::new(0, 127).unwrap()),
            (TabletId(2), high_slots),
        ] {
            s.tablets.push(TabletManifestEntry {
                scope_group: ScopeGroupId::SHARED,
                fence: TabletFenceState::new(tid, slots, Epoch(1), TabletRole::Primary).unwrap(),
                coverage: CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, Epoch(1)),
                series_defs: Vec::new(),
                retry_ledger_entries: Vec::new(),
                l0_parts: Vec::new(),
                l1_parts: Vec::new(),
            });
        }
        s
    };
    let limits = repack::Limits {
        soft: 2,
        full: 3,
        ..repack::LIMITS
    };
    let t1_base = [def(0, 1, 1)];
    let t2_base = [def(256, 1, 1)];
    let first = publish_with_limits(
        (&fs, dir),
        &snap(1),
        None,
        [
            (
                TabletId(1),
                CatalogEdit::Replace(Box::new(t1_base.iter().cloned())),
            ),
            (
                TabletId(2),
                CatalogEdit::Replace(Box::new(t2_base.iter().cloned())),
            ),
        ],
        &[],
        1,
        limits,
    )
    .unwrap();

    // Update TabletId(2) while still a depth-7 adaptive leaf so `recent` records
    // `(TabletId(2), 0)` even though every series lives in slot >= 256 (digit 1).
    let t2_mid = [def(257, 1, 2)];
    let second = publish_with_limits(
        (&fs, dir),
        &snap(2),
        Some(&first.catalog),
        [(
            TabletId(2),
            CatalogEdit::Upsert(Box::new(t2_mid.iter().cloned())),
        )],
        &[],
        1,
        limits,
    )
    .unwrap();
    assert!(second.catalog.recent.is_some());

    // Push TabletId(2) over 64 KiB so its depth-7 leaf splits into a branch with
    // only digit=1 (no digit=0), then trigger repack with the pending `recent` batch.
    let mut t2_big = def(258, 1, 3);
    t2_big
        .canonical_labels
        .push(CanonicalLabel::new("pad", "q".repeat(70 << 10)).unwrap());
    let third = publish_with_limits(
        (&fs, dir),
        &snap(3),
        Some(&second.catalog),
        [(
            TabletId(2),
            CatalogEdit::Upsert(Box::new(std::iter::once(t2_big.clone()))),
        )],
        &[],
        1,
        limits,
    )
    .unwrap();

    let fourth = publish_with_limits(
        (&fs, dir),
        &snap(4),
        Some(&third.catalog),
        [(
            TabletId(1),
            CatalogEdit::Upsert(Box::new(std::iter::once(def(1, 1, 4)))),
        )],
        &[],
        1,
        limits,
    )
    .unwrap();
    live(&fs, dir, &fourth.catalog);
    assert_eq!(
        tablet_definitions(&fs, dir, &fourth.catalog, TabletId(1)),
        [def(0, 1, 1), def(1, 1, 4)]
    );
    assert_eq!(
        tablet_definitions(&fs, dir, &fourth.catalog, TabletId(2)),
        [def(256, 1, 1), def(257, 1, 2), t2_big]
    );
}
