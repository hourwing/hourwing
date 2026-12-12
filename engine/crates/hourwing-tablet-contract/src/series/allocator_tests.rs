// SPDX-License-Identifier: Apache-2.0
//! Allocator scratch representation, including collision and re-freeze paths.
use super::*;
use hourwing_faultfs::{Fs, RealFs};

#[test]
fn a_value_can_move_from_inline_to_interned_without_changing_old_records() {
    let mut arena = CompactLabelArena::default();
    for index in 0..CompactLabelArena::EAGER_VALUES {
        assert_eq!(arena.intern_value(&index.to_string()), Some(index as u32));
    }
    let labels = vec![CanonicalLabel::new("host", "new-host").unwrap()];
    let inline = arena.push_labels(&labels).unwrap();
    assert_eq!(
        arena.value_offsets.len(),
        CompactLabelArena::EAGER_VALUES + 1
    );
    let shared = arena.push_labels(&labels).unwrap();
    assert!(shared.2 < inline.2);
    assert_eq!(arena.decode_labels(inline.0, inline.1, inline.2), labels);
    assert_eq!(arena.decode_labels(shared.0, shared.1, shared.2), labels);

    // Force a false positive in the admission sketch.
    let other = vec![CanonicalLabel::new("host", "other-host").unwrap()];
    let hash = hash_str("other-host");
    let recent = arena.recent_values.as_mut().unwrap();
    recent[hash as usize % 512] = (hash >> 32) as u32 | 1;
    let admitted = arena.push_labels(&other).unwrap();
    assert_eq!(
        arena.decode_labels(admitted.0, admitted.1, admitted.2),
        other
    );
    assert_eq!(arena.decode_labels(shared.0, shared.1, shared.2), labels);
}

#[test]
fn long_unique_names_and_values_cannot_fill_an_unbounded_resident_dictionary() {
    let mut arena = CompactLabelArena::default();
    for number in 0..900 {
        let key = format!("name_{number:0110}");
        let labels = vec![CanonicalLabel::new(&key, &key).unwrap()];
        for _ in 0..2 {
            let (slab, offset, len) = arena.push_labels(&labels).unwrap();
            assert_eq!(arena.decode_labels(slab, offset, len), labels);
        }
    }
    for bytes in [arena.name_str.len(), arena.value_str.len()] {
        assert!(bytes <= CompactLabelArena::MAX_DICTIONARY_BYTES);
        assert!(bytes > CompactLabelArena::MAX_DICTIONARY_BYTES - 128);
    }
}

fn writer() -> PageWriter {
    RealFs::default()
        .page_writer(&std::env::temp_dir())
        .unwrap()
        .unwrap()
}

#[test]
fn frozen_width_boundaries_preserve_every_field() {
    let mut file = writer();
    let mut expected = Vec::new();
    for (scope, epoch, seq, ordinal, width) in [
        (0, 0, 0, 0, 32),
        (255, 255, u32::MAX as u64, 65535, 32),
        (256, 1, 1, 0, 40),
        (1, 256, 1, 0, 40),
        (1, 1, 1, 65536, 40),
        (u32::MAX, u32::MAX as u64, u32::MAX as u64, u32::MAX, 40),
        (1, 1, u32::MAX as u64 + 1, 0, 48),
        (1, u32::MAX as u64 + 1, 1, 0, 48),
        (u32::MAX, u64::MAX, u64::MAX, u32::MAX, 48),
    ] {
        for durable in [false, true] {
            let entry = FlatIdentityEntry {
                fingerprint: u64::MAX,
                series_id: SeriesId::encode(SlotId(4095), SeriesId::MAX_LOCAL_ID).unwrap(),
                origin_epoch: epoch,
                origin_seq: seq,
                origin_ordinal: ordinal,
                scope_id: ScopeId(scope),
                arena_meta: pack_arena_meta(
                    ARENA_MAX_SLAB,
                    ARENA_MAX_OFFSET,
                    ARENA_MAX_LEN,
                    durable,
                )
                .unwrap(),
            };
            let start = file.position();
            entry.store_in(&mut file).unwrap();
            assert_eq!(file.position() - start, width);
            expected.push(entry);
        }
    }
    let page = file.seal().unwrap();
    let mut rows = frozen_rows(page.as_ref()).map(FlatIdentityEntry::read_from);
    for entry in expected {
        let decoded = rows.next().unwrap();
        assert_eq!(decoded.fingerprint, entry.fingerprint);
        assert_eq!(decoded.series_id, entry.series_id);
        assert_eq!(decoded.scope_id, entry.scope_id);
        assert_eq!(decoded.first_origin(), entry.first_origin());
        assert_eq!(decoded.arena_meta, entry.arena_meta);
    }
    assert!(rows.next().is_none());
}

fn labels(host: &str) -> Vec<CanonicalLabel> {
    vec![
        CanonicalLabel::new("__name__", "node_cpu_seconds_total").unwrap(),
        CanonicalLabel::new("host", host).unwrap(),
        CanonicalLabel::new("zone", "shared-zone").unwrap(),
    ]
}

#[test]
fn sparse_strides_do_not_expand_dense_columns_in_either_index() {
    let slots = SlotRange::new(1, 2).unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TabletId(1), slots);
    let mut allocator =
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap();
    for n in 1..=512 {
        for (slot, local) in [(1, n * 4097), (2, n)] {
            let def = SeriesDef {
                series_id: SeriesId::encode(SlotId(slot), local).unwrap(),
                scope_id: ScopeId(1),
                canonical_labels: labels(&format!("{slot}-{n}")),
                first_origin: OriginSeq::ZERO,
            };
            allocator.restore_existing_ref(&def).unwrap();
            directory.apply_series_def(def).unwrap();
        }
    }
    for table in [&allocator.flat.by_id, &directory.store.slots] {
        assert_eq!(table.len, 1024);
        assert_eq!(table.by_slot[0].tail.capacity(), 0);
        assert_eq!(table.by_slot[1].len(), 512);
        assert_eq!(table.overflow.iter().count(), 512);
        assert_eq!(table.dense_holes, 0);
        assert!(table.buffer_bytes() <= 1024 * SLOT);
    }
    for def in directory.all_defs() {
        assert_eq!(allocator.get(def.series_id), Some(def));
    }
}

#[test]
fn dense_columns_share_one_hole_limit_and_reuse_backfilled_space() {
    let mut table = DenseSlotTable::new(SlotRange::new(1, 2).unwrap());
    let entry = CompactSeriesSlot::new(ScopeId(1), OriginSeq::ZERO, 0, 0, 1).unwrap();
    let sid = |slot, local| SeriesId::encode(SlotId(slot), local).unwrap();
    let rows = MAX_DENSE_HOLES as u64 * 4;
    for local in 1..=rows {
        table.insert(sid(1, local), entry);
    }
    table.insert(sid(1, rows + MAX_DENSE_HOLES as u64 + 1), entry);
    assert_eq!(table.dense_holes, MAX_DENSE_HOLES);
    assert_eq!(table.buffer_bytes(), (table.len + MAX_DENSE_HOLES) * SLOT);
    table.insert(sid(2, 2), entry);
    assert_eq!(table.by_slot[1].len(), 0);
    assert!(table.overflow.get(&sid(2, 2)).is_some());
    table.insert(sid(1, rows + 1), entry);
    assert_eq!(table.dense_holes, MAX_DENSE_HOLES - 1);
    // Another jump would have to copy the entire column a second time.
    table.insert(sid(1, rows + MAX_DENSE_HOLES as u64 + 3), entry);
    assert_eq!(table.dense_holes, MAX_DENSE_HOLES - 1);
    assert_eq!(table.gap_copies, rows as usize);
    table.insert(sid(1, rows + 1), entry);
    assert_eq!(table.dense_holes, MAX_DENSE_HOLES - 1);
    table.insert(sid(2, 1), entry);
    assert_eq!(table.by_slot[1].len(), 1);
}

#[test]
fn dense_holes_survive_freezing_backfill_and_sparse_overlap() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
    let row = |local| SeriesDef {
        series_id: SeriesId::encode(SlotId(1), local).unwrap(),
        scope_id: ScopeId(1),
        canonical_labels: labels(&local.to_string()),
        first_origin: OriginSeq::new(Epoch(1), TabletSeq(local), 0),
    };
    let freeze = |dir: &mut Arc<ReplicaSeriesDirectory>| {
        let prepared = dir.page_plan(1).unwrap().prepare(writer()).unwrap();
        assert!(prepared.install(dir, None));
    };
    for local in [1, 3, 13] {
        Arc::make_mut(&mut directory)
            .apply_series_def(row(local))
            .unwrap();
    }
    freeze(&mut directory);
    assert_eq!(directory.store.slots.dense_holes, 1);
    assert_eq!(directory.store.slots.by_slot[0].prefix_len(), 3);
    let snapshot = directory.definitions_snapshot();
    Arc::make_mut(&mut directory)
        .apply_series_def(row(2))
        .unwrap();
    assert!(!snapshot.contains_series(row(2).series_id));
    assert!(snapshot.all_defs().eq([1, 3, 13].map(row)));
    drop(snapshot);
    Arc::make_mut(&mut directory).flush_fast_index_if_unique();
    assert_eq!(directory.store.slots.dense_holes, 0);
    // Extending past a sparse ID leaves its dense position unoccupied.
    for local in (4..=12).chain([14]) {
        Arc::make_mut(&mut directory)
            .apply_series_def(row(local))
            .unwrap();
    }
    let mut earlier = row(13);
    earlier.first_origin = OriginSeq::ZERO;
    Arc::make_mut(&mut directory)
        .apply_series_def(earlier.clone())
        .unwrap();
    freeze(&mut directory);
    assert_eq!(directory.store.slots.dense_holes, 1);
    assert_eq!(directory.store.slots.overflow.iter().count(), 1);
    assert_eq!(directory.get(earlier.series_id), Some(earlier));
    assert!(directory
        .all_defs()
        .map(|def| def.series_id.local())
        .eq(1..=14));
}

#[test]
fn small_tenant_demotion_preserves_paged_sparse_and_pinned_reads() {
    let cache = Arc::new(LabelCache::new(8192));
    let mut directory = Arc::new(ReplicaSeriesDirectory::with_label_cache(
        TabletId(1),
        SlotRange::new(1, 1).unwrap(),
        Some(cache.clone()),
    ));
    let row = |scope: u32| SeriesDef {
        series_id: SeriesId::encode(SlotId(1), u64::from(scope) * 4097).unwrap(),
        scope_id: ScopeId(scope),
        canonical_labels: vec![CanonicalLabel::new("__name__", "m").unwrap()],
        first_origin: OriginSeq::ZERO,
    };
    Arc::make_mut(&mut directory)
        .apply_series_def(row(1))
        .unwrap();
    let pages = directory.page_plan(1).unwrap().prepare(writer()).unwrap();
    assert!(pages.install(&mut directory, None));
    drop(pages);
    let pinned = directory.clone();
    for scope in 2..=32 {
        Arc::make_mut(&mut directory)
            .apply_series_def(row(scope))
            .unwrap();
    }
    assert_eq!(cache.stats().demotions, 1);
    assert_eq!(cache.stats().eager_bytes, 0);
    let terms = [vec![LabelTerm::Require {
        name: b"__name__",
        values: crate::ValueSelector::Exact(b"m"),
    }]];
    for scope in [1, 32] {
        assert_eq!(
            directory.label_candidates(ScopeId(scope), &terms),
            Some(vec![row(scope).series_id])
        );
    }
    assert_eq!(pinned.label_candidates(ScopeId(32), &terms), Some(vec![]));
    assert_eq!(
        pinned.label_candidates(ScopeId(1), &terms),
        Some(vec![row(1).series_id])
    );
}

#[test]
fn packed_keys_share_nearby_literals_and_compare_every_byte() {
    let mut arena = PackedArena::default();
    let mut saved = Vec::new();
    let mut raw = 0;
    for host in ["机器甲", "机器申", "机器申", "机器申-extra", "机器"] {
        let labels = labels(host);
        let packed = encode_canonical_label_bytes(&labels);
        let (slab, offset, len) = arena.push(&packed).unwrap();
        assert_eq!(offset & PackedArena::SHARED != 0, raw != 0);
        raw += packed.len();
        assert!(arena.matches(slab, offset, len, &packed));
        assert!(arena.eq_labels(slab, offset, len, &labels));
        assert!(!arena.matches(slab, offset, len, &packed[..packed.len() - 1]));
        for i in 0..packed.len() {
            let mut changed = packed.clone();
            changed[i] ^= 1;
            assert!(!arena.matches(slab, offset, len, &changed));
        }
        saved.push((slab, offset, len, labels));
    }
    assert!(arena.slabs[0].len() < raw / 2);
    // A distant anchor must be replaced even within the same writable slab.
    let within_slab = vec![42; PackedArena::WINDOW / 2 + 1];
    let first = arena.push(&within_slab).unwrap();
    let second = arena.push(&within_slab).unwrap();
    assert_eq!(first.0, second.0);
    assert_eq!(second.1 & PackedArena::SHARED, 0);
    let large = vec![42; PackedArena::SLAB_BYTES + 1];
    let (slab, offset, len) = arena.push(&large).unwrap();
    assert_eq!(offset, 0);
    assert!(arena.matches(slab, offset, len, &large));
    let (next, offset, _) = arena.push(b"another literal").unwrap();
    assert!(next > slab);
    assert_eq!(offset, 0);
    for (slab, offset, len, labels) in saved {
        assert_eq!(arena.decode_labels(slab, offset, len), labels);
    }
}

#[test]
fn colliding_keys_survive_paging_alias_promotion_and_repacking() {
    let slots = SlotRange::new(1, 8).unwrap();
    let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
    let mut allocator = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let fp = 42;
    let row = |local, scope, host: &str, epoch| SeriesDef {
        series_id: SeriesId::encode(SlotId(3), local).unwrap(),
        scope_id: ScopeId(scope),
        canonical_labels: labels(host),
        first_origin: OriginSeq::new(Epoch(epoch), TabletSeq(local), 0),
    };
    let a = row(1, 1, "host-001", 1);
    let b = row(2, 1, "host-002", 256);
    let other = row(3, 2, "host-002", u64::MAX);
    let alias = row(500_000, 1, "host-002", 5);
    let insert = |alloc: &mut Arc<PrimarySeriesAllocator>, def: &SeriesDef, durable| {
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        Arc::make_mut(alloc).upsert_identity_and_def(fp, &packed, def, durable);
    };
    let lookup = |alloc: &PrimarySeriesAllocator, def: &SeriesDef| {
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        alloc
            .lookup_packed_entry(fp, def.scope_id, &packed)
            .unwrap()
    };
    let mut freeze = |alloc: &mut Arc<PrimarySeriesAllocator>| {
        let plan = alloc.page_plan(1).unwrap().with_filter_budget(64);
        let prepared = plan.prepare(writer()).unwrap();
        assert!(prepared.install(&mut directory, Some(alloc)));
    };
    insert(&mut allocator, &a, true);
    insert(&mut allocator, &b, false);
    insert(&mut allocator, &other, true);
    freeze(&mut allocator);
    assert_eq!(
        allocator.flat.cold.as_ref().unwrap().data.len(),
        32 + 40 + 48
    );
    assert!(!lookup(&allocator, &b).durable);
    let old = allocator.clone();
    insert(&mut allocator, &alias, true);
    assert_eq!(lookup(&old, &b).series_id, b.series_id);
    assert_eq!(lookup(&allocator, &b).series_id, alias.series_id);
    drop(old);
    Arc::make_mut(&mut allocator).flush_fast_index_if_unique();
    // A lookup-only correction must not replace the by-ID definition.
    Arc::make_mut(&mut allocator).upsert_identity(
        fp,
        a.scope_id,
        &encode_canonical_label_bytes(&a.canonical_labels),
        a.series_id,
        OriginSeq::ZERO,
        true,
    );
    freeze(&mut allocator);
    assert_eq!(
        allocator.flat.cold.as_ref().unwrap().data.len(),
        32 + 32 + 48
    );
    for def in [&a, &b, &other, &alias] {
        assert_eq!(allocator.get(def.series_id).as_ref(), Some(def));
    }
    let corrected = lookup(&allocator, &a);
    assert_eq!(corrected.series_id, a.series_id);
    assert_eq!(corrected.first_origin, OriginSeq::ZERO);
    assert!(corrected.durable);
    for def in [&other, &alias] {
        let hit = lookup(&allocator, def);
        assert_eq!(hit.series_id, def.series_id);
        assert_eq!(hit.first_origin, def.first_origin);
        assert!(hit.durable);
    }
    let mut conflict = b.clone();
    conflict.canonical_labels = labels("host-009");
    assert!(matches!(
        Arc::make_mut(&mut allocator).restore_existing_ref(&conflict),
        Err(ContractError::SeriesDefinitionConflict { .. })
    ));
    let missing = encode_canonical_label_bytes(&conflict.canonical_labels);
    assert!(allocator
        .lookup_packed_entry(fp, b.scope_id, &missing)
        .is_none());
}
