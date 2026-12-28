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
                arena_meta: pack_arena_meta(ARENA_MAX_SLAB, 0, ARENA_MAX_LEN, durable).unwrap(),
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
        assert!(arena.match_labels(slab, offset, len, &labels, |bytes| {
            assert_eq!(bytes, packed.as_slice());
        }));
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

// Match hourwing-loadgen's sorted, non-churning Avalanche label set.
fn loadgen_labels(target: u64, metric: u64, series: u64) -> Vec<CanonicalLabel> {
    let name = if metric < 400 {
        format!("avalanche_gauge_metric_mmmmm_0_{metric}")
    } else {
        format!("avalanche_counter_metric_mmmmm_0_{}_total", metric - 400)
    };
    let mut labels = vec![
        CanonicalLabel::new("__name__", name).unwrap(),
        CanonicalLabel::new("cycle_id", "0").unwrap(),
        CanonicalLabel::new("instance", format!("avalanche-{target}:9001")).unwrap(),
        CanonicalLabel::new("job", "avalanche").unwrap(),
    ];
    for i in 0..10 {
        labels.push(
            CanonicalLabel::new(
                format!("label_key_kkkkk_{i}"),
                format!("label_val_vvvvv_{i}"),
            )
            .unwrap(),
        );
    }
    labels.push(CanonicalLabel::new("series_id", series.to_string()).unwrap());
    labels
}

#[test]
fn packed_middle_loadgen_bytes_against_end_only_sharing() {
    use crate::ids::{route_shared_slot, DEFAULT_MACRO_SEGMENTS, SLOTS_PER_MACRO_SEGMENT};

    // Sample 16 gauges and 4 counters across decimal width changes, keeping
    // the generator order, all targets, 100 series/metric and shared routing.
    let subset: Vec<_> = (0..DEFAULT_MACRO_SEGMENTS).collect();
    let mut arenas = vec![(PackedArena::default(), PackedArena::default()); subset.len()];
    let mut raw = 0;
    for target in 0..4 {
        for metric in (92..108).chain(408..412) {
            for series in 0..100 {
                let labels = loadgen_labels(target, metric, series);
                let mut key = encode_canonical_label_bytes(&labels);
                let slot =
                    route_shared_slot(ScopeId(1), &key, &subset, SLOTS_PER_MACRO_SEGMENT).unwrap();
                let (arena, ends) = &mut arenas[usize::from(slot.macro_segment())];
                let (slab, offset, len) = arena.push(&key).unwrap();
                assert!(arena.matches(slab, offset, len, &key));
                raw += key.len();

                // A bijection on this alphabet preserves every prefix/suffix
                // length. Hide the separator to run the end-only control with
                // its own literal selection, window and slab resets.
                assert!(!key.contains(&0));
                for byte in &mut key {
                    if *byte == 0xff {
                        *byte = 0;
                    }
                }
                ends.push(&key).unwrap();
            }
        }
    }
    let encoded: usize = arenas.iter().map(|(a, _)| a.slabs.tail_bytes()).sum();
    let prior: usize = arenas.iter().map(|(_, a)| a.slabs.tail_bytes()).sum();
    eprintln!("8,000 allocator keys raw={raw}, end-only={prior}, with-middle={encoded}");
    assert!(encoded < prior / 2);
}

#[test]
fn packed_middle_utf8_and_cold_read_boundaries() {
    let limit = PackedArena::COLD_READ - PackedArena::HEADER;
    for size in [
        limit,
        limit + 1,
        PackedArena::WINDOW / 2,
        PackedArena::WINDOW / 2 + 1,
        PackedArena::SLAB_BYTES,
        PackedArena::SLAB_BYTES + 1,
    ] {
        let (mut dir, mut alloc) = paging_tests::indexes();
        let row = |id, name| {
            let mut def = run_row(id);
            def.canonical_labels = vec![
                CanonicalLabel::new("__name__", name).unwrap(),
                CanonicalLabel::new("group", "x").unwrap(),
                CanonicalLabel::new("series_id", id.to_string()).unwrap(),
            ];
            let padding = size - encode_canonical_label_bytes(&def.canonical_labels).len();
            def.canonical_labels[1].value.push_str(&"x".repeat(padding));
            def
        };
        // U+00E9 and U+0129 end in the same UTF-8 continuation byte.
        let literal = row(1, "aé");
        let shared = row(2, "bĩ");
        for def in [&literal, &shared] {
            Arc::make_mut(&mut alloc).restore_existing_ref(def).unwrap();
        }
        let slot = alloc.flat.by_id.get(shared.series_id).unwrap();
        let (slab, offset, len) = (slot.slab_idx(), slot.offset(), slot.len());
        assert_eq!(len as usize, size);
        assert_eq!(
            offset & PackedArena::SHARED != 0,
            size * 2 <= PackedArena::WINDOW
        );
        let arena = &alloc.flat.arena;
        let mut key = encode_canonical_label_bytes(&shared.canonical_labels);
        assert_eq!(arena.parts(slab, offset, len).concat(), key);
        if size == limit {
            assert_eq!(arena.parts(slab, offset, len)[1].first(), Some(&0xa9));
            for i in 0..size {
                key[i] ^= 1;
                assert!(!arena.matches(slab, offset, len, &key));
                key[i] ^= 1;
            }
        }
        let pages = alloc.page_plan(1).unwrap().prepare(writer()).unwrap();
        assert!(pages.install(&mut dir, Some(&mut alloc)));
        let arena = &alloc.flat.arena;
        // Last row of the slab: a short prefetch must still cover both ends.
        assert!(arena.matches(slab, offset, len, &key));
        for i in [0, size / 2, size - 2] {
            key[i] ^= 1;
            assert!(!arena.matches(slab, offset, len, &key));
            key[i] ^= 1;
        }
        assert!(!arena.slabs.is_slab_hot(slab as usize));
        assert_eq!(alloc.get(shared.series_id), Some(shared));
    }
}

#[test]
fn packed_middle_collisions_survive_page_merges_and_directory_rebuild() {
    let (mut dir, mut alloc) = paging_tests::indexes();
    let collision = 77;
    for (first, last, runs) in [(1, 12, 1), (13, 16, 2), (17, 20, 1)] {
        for local in first..=last {
            let n = local.min(19);
            let def = SeriesDef {
                scope_id: ScopeId(if local == 20 { 2 } else { 1 }),
                canonical_labels: loadgen_labels(n % 4, n, n),
                ..run_row(local)
            };
            let key = encode_canonical_label_bytes(&def.canonical_labels);
            let primary = Arc::make_mut(&mut alloc);
            primary.bind_validated(&def, collision, key.as_slice());
            let bytes = primary.flat.arena.slabs.tail_bytes();
            primary.bind_validated(&def, collision, key.as_slice());
            assert_eq!(primary.flat.arena.slabs.tail_bytes(), bytes);
            Arc::make_mut(&mut dir).apply_series_def(def).unwrap();
        }
        paging_tests::seal_indexes(&mut dir, &mut alloc, runs);
    }
    let slabs = &alloc.flat.arena.slabs;
    assert_eq!(slabs.len(), 3);
    for budget in [0, u64::MAX] {
        for def in dir.all_defs() {
            let mut key = encode_canonical_label_bytes(&def.canonical_labels);
            let lookup = |bytes: &[u8]| {
                alloc.lookup_packed_entry_with_budget(collision, def.scope_id, bytes, budget)
            };
            let hit = lookup(&key).unwrap();
            assert_eq!(hit.series_id, def.series_id);
            assert_eq!(hit.first_origin, def.first_origin);
            assert!(hit.durable);
            let middle = key.len() / 2;
            key[middle] ^= 1;
            assert!(lookup(&key).is_none());
        }
        assert!((0..slabs.len()).all(|i| slabs.is_slab_hot(i) == (budget != 0)));
    }
    // Re-seed as on promotion, with real fingerprints and no scratch image.
    let mut rebuilt = PrimarySeriesAllocator::from_max_local_ids(
        TabletId(1),
        SlotRange::new(1, 1).unwrap(),
        dir.max_local_by_slot(),
    )
    .unwrap();
    for def in dir.all_defs() {
        rebuilt.restore_existing_ref(&def).unwrap();
        assert!(!rebuilt.needs_restore(&def).unwrap());
        let found = rebuilt
            .find_existing(def.scope_id, SlotId(1), &def.canonical_labels)
            .unwrap();
        assert_eq!(found, Some(def));
    }
    assert_eq!(alloc.as_ref(), &rebuilt);
}

#[test]
fn wal_registration_reuses_the_verified_flat_key_across_retries() {
    let slots = SlotRange::new(1, 1).unwrap();
    for (padding, seal) in [(0, false), (400, true)] {
        let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        let mut primary = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let mut reserve = |suffix: &str| {
            let host = format!("{}{suffix}", "机".repeat(padding));
            let packed = encode_canonical_label_bytes(&labels(&host));
            let (_, _, def, fresh) = PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
                &mut primary,
                ScopeId(1),
                SlotId(1),
                &packed,
                OriginSeq::ZERO,
                None,
                &directory,
            )
            .unwrap();
            assert!(fresh);
            def.unwrap()
        };
        // The common prefix ends inside the final UTF-8 character. The long
        // pair crosses the stack packing threshold but fits the sharing window.
        let literal = reserve("甲");
        let shared = reserve("申");
        if seal {
            let pages = primary.page_plan(1).unwrap().prepare(writer()).unwrap();
            assert!(pages.install(&mut directory, Some(&mut primary)));
            assert_eq!(primary.paged_identities(), 2);
        }
        let slot = primary.flat.by_id.get(shared.series_id).unwrap();
        assert_ne!(slot.offset() & PackedArena::SHARED, 0);
        let reserved = primary.clone();
        let original = directory.clone();
        for conflict in [
            SeriesDef {
                scope_id: ScopeId(2),
                ..shared.clone()
            },
            SeriesDef {
                canonical_labels: literal.canonical_labels.clone(),
                ..shared.clone()
            },
        ] {
            assert!(matches!(
                directory.apply_wal_definition(&conflict, Some(&mut primary)),
                Err(ContractError::SeriesDefinitionConflict { .. })
            ));
            assert!(Arc::ptr_eq(&primary, &reserved));
            assert!(Arc::ptr_eq(&directory, &original));
        }

        // Discard the first candidate as on a failed WAL append. A new candidate
        // for the same ID must use its own origin and leave the reservation intact.
        for (row, seq, packs) in [(&shared, 7, 1), (&shared, 9, 1), (&literal, 10, 0)] {
            let mut staged = reserved.clone();
            let mut next = original.clone();
            let mut def = row.clone();
            def.first_origin = OriginSeq::new(Epoch(2), TabletSeq(seq), 0);
            LABEL_PACKS.set(0);
            assert_eq!(
                next.apply_wal_definition(&def, Some(&mut staged)).unwrap(),
                DefinitionChange::Appended
            );
            assert_eq!(LABEL_PACKS.get(), packs);
            let id = def.series_id;
            let key = &next.delta[&id].packed;
            assert_eq!(
                key.as_ref(),
                encode_canonical_label_bytes(&def.canonical_labels)
            );
            assert!(Arc::ptr_eq(
                key,
                &staged.pending_definition(id).unwrap().packed
            ));
            assert_eq!(next.get(id).as_ref(), Some(&def));
            assert_eq!(staged.get(id), Some(def));
            assert_eq!(reserved.get(id).as_ref(), Some(row));
            assert!(original.get(id).is_none());
        }
    }
}

#[test]
fn primary_registration_shares_verified_bytes_and_keeps_each_origin() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
    let mut primary = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let old_directory = directory.clone();
    let old_primary = primary.clone();
    let mut fresh = run_row(1);
    fresh.first_origin = OriginSeq::new(Epoch(2), TabletSeq(10), 0);
    fresh.canonical_labels = labels(&"wide".repeat(2048));
    let packed = encode_canonical_label_bytes(&fresh.canonical_labels);
    let (id, _, _, allocated) = PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
        &mut primary,
        fresh.scope_id,
        fresh.series_id.slot(),
        &packed,
        OriginSeq::ZERO,
        None,
        &directory,
    )
    .unwrap();
    assert!(allocated);
    assert_eq!(id, fresh.series_id);
    let reserved = primary.clone();
    let key = &reserved.pending_definition(id).unwrap().packed;
    let mut conflict = fresh.clone();
    conflict.canonical_labels[1].value.push('x');
    assert!(matches!(
        directory.apply_wal_definition(&conflict, Some(&mut primary)),
        Err(ContractError::SeriesDefinitionConflict { .. })
    ));
    assert!(Arc::ptr_eq(&old_directory, &directory));
    assert!(Arc::ptr_eq(&reserved, &primary));
    LABEL_PACKS.set(0);
    assert_eq!(
        directory
            .apply_wal_definition(&fresh, Some(&mut primary))
            .unwrap(),
        DefinitionChange::Appended
    );
    assert_eq!(LABEL_PACKS.get(), 0);
    assert!(Arc::ptr_eq(key, &directory.delta[&id].packed));
    assert!(Arc::ptr_eq(
        key,
        &primary.pending_definition(id).unwrap().packed
    ));
    assert_eq!(primary.get(id), Some(fresh.clone()));
    assert_eq!(reserved.get(id).unwrap().first_origin, OriginSeq::ZERO);
    assert!(old_primary.get(id).is_none());
    assert!(old_directory.get(id).is_none());
    let pinned = directory.clone();
    let inconsistent = SeriesDef {
        first_origin: OriginSeq::new(Epoch(1), TabletSeq(11), 0),
        ..fresh.clone()
    };
    assert!(matches!(
        directory.apply_wal_definition(&inconsistent, Some(&mut primary)),
        Err(ContractError::SeriesDefinitionConflict { .. })
    ));
    assert!(Arc::ptr_eq(&pinned, &directory));
    let alias = SeriesDef {
        canonical_labels: fresh.canonical_labels.clone(),
        first_origin: OriginSeq::new(Epoch(2), TabletSeq(11), 0),
        ..run_row(3)
    };
    let earlier = SeriesDef {
        first_origin: OriginSeq::new(Epoch(1), TabletSeq(7), 0),
        ..fresh.clone()
    };
    for def in [&alias, &earlier, &fresh] {
        directory
            .apply_wal_definition(def, Some(&mut primary))
            .unwrap();
    }
    assert!(directory.has_label_aliases());
    assert_eq!(directory.get(id), Some(earlier.clone()));
    assert_eq!(primary.get(id), Some(earlier));
    assert_eq!(pinned.get(id), Some(fresh));
    assert_eq!(
        primary
            .find_existing(alias.scope_id, id.slot(), &alias.canonical_labels)
            .unwrap(),
        Some(alias)
    );
    let durable = primary.clone();
    let installed = directory.clone();
    let repeated = directory.get(id).unwrap();
    assert_eq!(
        directory
            .apply_wal_definition(&repeated, Some(&mut primary))
            .unwrap(),
        DefinitionChange::Unchanged
    );
    assert!(matches!(
        directory.apply_wal_definition(&run_row(3), Some(&mut primary)),
        Err(ContractError::SeriesDefinitionConflict { .. })
    ));
    assert!(Arc::ptr_eq(&primary, &durable));
    assert!(Arc::ptr_eq(&directory, &installed));
}

#[test]
fn draining_an_identity_preserves_independent_by_id_corrections() {
    let slots = SlotRange::new(1, 1).unwrap();
    let reserved = OriginSeq::new(Epoch(2), TabletSeq(17), 0);
    let earlier = OriginSeq::new(Epoch(2), TabletSeq(16), 0);
    for (origin, durable) in [(reserved, false), (earlier, false), (reserved, true)] {
        let mut allocator =
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap();
        let pin = Arc::clone(&allocator.flat);
        let (def, _) = allocator
            .get_or_allocate(ScopeId(1), SlotId(1), labels("cold"), reserved)
            .unwrap();
        // Leave the forward reservation unchanged. Either field alone can
        // require a second pass over the reverse index.
        allocator
            .edits()
            .by_id
            .modify(&def.series_id, |row| {
                row.first_origin = origin;
                row.durable = durable;
            })
            .unwrap();
        assert!(allocator.pending.by_id.payload_bytes() > 0);
        drop(pin);
        allocator.flush_fast_index_if_unique();
        assert_eq!(allocator.pending.payload_bytes(), 0);
        let slot = allocator.flat.by_id.get(def.series_id).unwrap();
        assert_eq!((slot.first_origin(), slot.durable()), (origin, durable));
    }
}

#[test]
fn singleton_identity_buckets_preserve_snapshot_charges_and_fingerprint_order() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut allocator =
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap();
    let pin = Arc::clone(&allocator.flat);
    let add = |target: &mut PrimarySeriesAllocator, fp, local| {
        let def = run_row(local);
        let bytes = encode_canonical_label_bytes(&def.canonical_labels);
        target.upsert_identity_and_def(fp, bytes.as_slice(), &def, true);
        size_of::<DeltaIdentityEntry>() + size_of::<PendingDefinition>() + 2 * bytes.len()
    };
    let mut charge = 0;
    for id in (1..=64).rev() {
        charge += add(&mut allocator, id, id);
    }
    let mut fork = allocator.clone();
    let extra = add(&mut fork, 17, 65) + add(&mut fork, 17, 66);
    let mut conflict = run_row(65);
    conflict.canonical_labels = labels("other");
    assert!(matches!(
        fork.restore_existing_ref(&conflict),
        Err(ContractError::SeriesDefinitionConflict { .. })
    ));
    assert_eq!(fork.identity_mutation_bytes(), (charge + extra, 0));

    // Check the live buckets before cloning can discard spare capacity.
    let buckets = &fork.pending.identities;
    assert_eq!(buckets.len(), 64);
    for (expected, (&fp, bucket)) in (1..=64).zip(buckets.iter()) {
        assert_eq!(fp, expected);
        assert_eq!(bucket.spilled(), fp == 17);
        let ids: Vec<_> = bucket.iter().map(|e| e.series_id.local()).collect();
        if fp == 17 {
            assert_eq!(ids, [17, 65, 66]);
        } else {
            assert_eq!(ids, [fp]);
        }
    }
    // Model one survivor returned by a partial drain.
    let mut retry = fork.pending.identities.clone();
    let mut retained = DeltaIdentityBucket::new();
    retained.push(retry[&17][0].clone());
    retry.insert(17, retained);
    assert!(!retry[&17].spilled());
    assert_eq!(
        retry.payload_bytes(),
        allocator.pending.identities.payload_bytes()
    );
    drop(fork);
    assert!(allocator.pending.identities.values().all(|b| !b.spilled()));
    assert_eq!(allocator.identity_mutation_bytes(), (charge, 0));
    assert!(allocator.get(run_row(65).series_id).is_none());
    drop(pin);
    allocator.flush_fast_index_if_unique();
    assert_eq!(allocator.identity_mutation_bytes(), (0, 0));
    for id in 1..=64 {
        let def = run_row(id);
        assert_eq!(allocator.get(def.series_id), Some(def));
    }
}

#[test]
fn pending_aliases_share_packed_labels_without_sharing_origins() {
    let slots = SlotRange::new(1, 8).unwrap();
    let mut allocator =
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap();
    let previous = allocator.clone();
    let fingerprint = 27;
    let reservation = SeriesDef {
        series_id: SeriesId::encode(SlotId(3), 2).unwrap(),
        scope_id: ScopeId(1),
        canonical_labels: labels(&"wide".repeat(2048)),
        first_origin: OriginSeq::ZERO,
    };
    let promoted = SeriesDef {
        first_origin: OriginSeq::new(Epoch(2), TabletSeq(7), 3),
        ..reservation.clone()
    };
    let older = SeriesDef {
        series_id: SeriesId::encode(SlotId(3), 1).unwrap(),
        first_origin: OriginSeq::new(Epoch(1), TabletSeq(2), 0),
        ..reservation.clone()
    };
    let collision = SeriesDef {
        series_id: SeriesId::encode(SlotId(3), 3).unwrap(),
        canonical_labels: labels("different"),
        ..promoted.clone()
    };
    let insert = |target: &mut PrimarySeriesAllocator, def: &SeriesDef, durable| {
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        target.upsert_identity_and_def(fingerprint, packed.as_slice(), def, durable);
    };
    insert(&mut allocator, &reservation, false);
    let pinned = allocator.clone();
    let bytes = &pinned.pending.by_id[&reservation.series_id].packed;
    let charged = allocator.identity_mutation_bytes();
    insert(&mut allocator, &promoted, true);
    assert_eq!(allocator.identity_mutation_bytes(), charged);
    insert(&mut allocator, &collision, true);
    insert(&mut allocator, &older, true);
    assert_eq!(allocator.pending.identities[&fingerprint].len(), 2);
    assert!(Arc::ptr_eq(
        bytes,
        &allocator.pending.identities[&fingerprint][0].packed
    ));
    for def in [&older, &promoted] {
        assert!(Arc::ptr_eq(
            bytes,
            &allocator.pending.by_id[&def.series_id].packed
        ));
        assert_eq!(allocator.get(def.series_id).as_ref(), Some(def));
    }
    assert!(!Arc::ptr_eq(
        bytes,
        &allocator.pending.by_id[&collision.series_id].packed
    ));
    assert!(previous.get(promoted.series_id).is_none());
    assert_eq!(pinned.get(promoted.series_id).as_ref(), Some(&reservation));
    let conflict = SeriesDef {
        series_id: older.series_id,
        ..collision.clone()
    };
    assert!(matches!(
        allocator.restore_existing_ref(&conflict),
        Err(ContractError::SeriesDefinitionConflict { .. })
    ));
    let verify = |target: &PrimarySeriesAllocator| {
        for def in [&older, &promoted, &collision] {
            let packed = encode_canonical_label_bytes(&def.canonical_labels);
            assert_eq!(target.get(def.series_id).as_ref(), Some(def));
            let hit = target
                .lookup_packed_entry(fingerprint, def.scope_id, &packed)
                .unwrap();
            assert!(hit.durable);
            assert_eq!(hit.series_id, def.series_id.max(promoted.series_id));
        }
    };
    verify(&allocator);
    drop((pinned, previous));
    allocator.flush_fast_index_if_unique();
    assert_eq!(allocator.identity_mutation_bytes(), (0, 0));
    verify(&allocator);
}

#[test]
fn allocator_seal_preserves_pending_reservations_without_a_large_locked_clone() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
    let mut allocator = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let row = |local, host: &str| SeriesDef {
        series_id: SeriesId::encode(SlotId(1), local).unwrap(),
        scope_id: ScopeId(1),
        canonical_labels: labels(host),
        first_origin: OriginSeq::new(Epoch(1), TabletSeq(local), 0),
    };
    let original = row(1, "hot");
    Arc::make_mut(&mut allocator)
        .restore_existing_ref(&original)
        .unwrap();
    let pages = allocator.page_plan(1).unwrap().prepare(writer()).unwrap();
    let wide = row(2, &"w".repeat(80 << 10));
    Arc::make_mut(&mut allocator)
        .restore_existing_ref(&wide)
        .unwrap();
    let reader = allocator.clone();
    assert!(!allocator.can_detach_for_paging());
    assert!(!pages.install(&mut directory, Some(&mut allocator)));
    assert!(Arc::ptr_eq(&reader, &allocator));
    drop(reader);
    assert!(pages.install(&mut directory, Some(&mut allocator)));
    assert_eq!(allocator.paged_identities(), 1);
    assert_eq!(allocator.get(wide.series_id).as_ref(), Some(&wide));
    assert_eq!(allocator.max_local_id(SlotId(1)).unwrap(), 2);
    assert!(!pages.install(&mut directory, Some(&mut allocator)));
    drop(pages);
    Arc::make_mut(&mut allocator).flush_fast_index_if_unique();
    assert!(allocator.can_detach_for_paging());
    assert_eq!(allocator.get(wide.series_id), Some(wide));
    assert_eq!(allocator.get(original.series_id), Some(original));
}

#[test]
fn a_large_promotion_batch_seals_durable_rows_without_shadowing_all_history() {
    check_large_promotion(false)
}

#[test]
fn the_cut_limit_does_not_split_a_reservation_from_its_durable_promotion() {
    check_large_promotion(true)
}

fn check_large_promotion(saturated: bool) {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut primary = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let historic = SeriesDef {
        series_id: SeriesId::encode(SlotId(1), 1).unwrap(),
        scope_id: ScopeId(4),
        canonical_labels: labels("historic"),
        first_origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
    };
    Arc::make_mut(&mut primary)
        .restore_existing_ref(&historic)
        .unwrap();
    let initial =
        PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
            .unwrap();
    assert!(initial.install(&mut primary).is_some());
    drop(initial);
    let old = primary.clone();
    let mut readers = Vec::new();
    let padding = if saturated {
        PrimarySeriesAllocator::CUT_MAPS as u64 - 1
    } else {
        0
    };
    for id in 0..padding {
        readers.push(primary.clone());
        let def = SeriesDef {
            series_id: SeriesId::encode(SlotId(1), 2 + id).unwrap(),
            canonical_labels: labels(&format!("{id}{}", "x".repeat(66 << 10))),
            ..historic.clone()
        };
        Arc::make_mut(&mut primary)
            .restore_existing_ref(&def)
            .unwrap();
    }
    readers.push(primary.clone());
    let reservations = (2..=2050)
        .map(|local| {
            let (reserved, new) = Arc::make_mut(&mut primary)
                .get_or_allocate(
                    ScopeId(4),
                    SlotId(1),
                    labels(&format!("new-{local}")),
                    OriginSeq::new(Epoch(1), TabletSeq(2), 0),
                )
                .unwrap();
            assert!(new);
            reserved
        })
        .collect::<Vec<_>>();
    let waiting = primary.clone();
    for def in &reservations {
        Arc::make_mut(&mut primary)
            .publish_reserved_definition(def)
            .unwrap();
    }
    let cut =
        PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
            .unwrap();
    let committed = primary.clone();
    assert!(cut.install(&mut primary).is_some());
    let check = |alloc: &PrimarySeriesAllocator, durable| {
        for def in &reservations {
            let packed = encode_canonical_label_bytes(&def.canonical_labels);
            let hit = alloc
                .lookup_packed_entry(
                    fingerprint_packed_labels(def.scope_id, &packed),
                    def.scope_id,
                    &packed,
                )
                .unwrap();
            assert_eq!(hit.durable, durable);
            assert_eq!(hit.series_id, def.series_id);
            assert_eq!(hit.first_origin, def.first_origin);
        }
    };
    check(&waiting, false);
    check(&committed, true);
    check(&primary, true);
    assert_eq!(old.get(historic.series_id), Some(historic));
    drop((cut, committed));
    Arc::make_mut(&mut primary).flush_fast_index_if_unique();
    assert!(!primary.flat.cold.as_ref().unwrap().shadowed);
    if saturated {
        let retry =
            PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
                .unwrap();
        assert!(retry.install(&mut primary).is_some());
    }
    assert_eq!(primary.paged_identities() as u64, 2050 + padding);
    assert_eq!(primary.identity_buffers().1, 0);
    check(&primary, true);
}

#[test]
fn repeated_overlapping_wal_writes_bound_the_private_suffix_until_a_delayed_seal() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut primary = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let mut snapshots = Vec::new();
    let mut plan = None;
    let def = |local| SeriesDef {
        series_id: SeriesId::encode(SlotId(1), local).unwrap(),
        scope_id: ScopeId(4),
        canonical_labels: labels(&format!("host{local}")),
        first_origin: OriginSeq::new(Epoch(1), TabletSeq(local), 0),
    };
    const WIDTH: u64 = 2049;
    const BATCHES: u64 = 35;
    for round in 0..BATCHES {
        snapshots.push(primary.clone());
        for id in round * WIDTH + 1..=(round + 1) * WIDTH {
            Arc::make_mut(&mut primary)
                .restore_existing_ref(&def(id))
                .unwrap();
        }
        if round == 0 {
            plan = Some(
                PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || {
                    Ok(Some(writer()))
                })
                .unwrap(),
            );
        }
        assert_eq!(primary.pending.by_id.len() as u64, WIDTH);
        let full = PrimarySeriesAllocator::CUT_MAPS;
        let overflow = (round as usize).saturating_sub(full);
        assert_eq!(
            primary.frozen.len(),
            full.min(round as usize) + overflow.count_ones() as usize
        );
    }
    assert!(plan.unwrap().install(&mut primary).is_some());
    assert_eq!(primary.paged_identities() as u64, WIDTH);
    for (index, snap) in snapshots.iter().enumerate() {
        let last = index as u64 * WIDTH;
        assert_eq!(snap.max_local_id(SlotId(1)).unwrap(), last);
        assert!(snap.get(def(last + 1).series_id).is_none());
        if last != 0 {
            assert_eq!(snap.get(def(last).series_id), Some(def(last)));
        }
    }
    drop(snapshots);
    Arc::make_mut(&mut primary).flush_fast_index_if_unique();
    assert_eq!(primary.identity_buffers().1, 0);
    for id in 1..=BATCHES * WIDTH {
        let def = def(id);
        assert_eq!(primary.get(def.series_id).as_ref(), Some(&def));
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        let hit = primary
            .lookup_packed_entry(
                fingerprint_packed_labels(def.scope_id, &packed),
                def.scope_id,
                &packed,
            )
            .unwrap();
        assert_eq!(hit.series_id, def.series_id);
        assert_eq!(hit.first_origin, def.first_origin);
        assert!(hit.durable);
    }
}

#[test]
fn saturated_cuts_make_progress_and_reject_other_branches_with_the_same_first_map() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut primary = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let def = |local| SeriesDef {
        series_id: SeriesId::encode(SlotId(1), local).unwrap(),
        scope_id: ScopeId(1),
        canonical_labels: labels(&format!("{local}{}", "x".repeat(66 << 10))),
        first_origin: OriginSeq::new(Epoch(2), TabletSeq(local), 0),
    };
    let mut readers = Vec::new();
    let cap = PrimarySeriesAllocator::CUT_MAPS as u64;
    for id in 1..=cap + 1 {
        readers.push(primary.clone());
        Arc::make_mut(&mut primary)
            .restore_existing_ref(&def(id))
            .unwrap();
    }
    let mut fork = readers[1].clone();
    for id in cap + 4..=cap * 2 + 3 {
        readers.push(fork.clone());
        Arc::make_mut(&mut fork)
            .restore_existing_ref(&def(id))
            .unwrap();
    }
    assert_eq!(primary.frozen.len() as u64, cap);
    assert_eq!(fork.frozen.len() as u64, cap);
    assert!(Arc::ptr_eq(&primary.flat, &fork.flat));
    assert!(Arc::ptr_eq(&primary.frozen[0], &fork.frozen[0]));
    let cut =
        PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
            .unwrap();
    for id in cap + 2..=cap + 3 {
        readers.push(primary.clone());
        Arc::make_mut(&mut primary)
            .restore_existing_ref(&def(id))
            .unwrap();
    }
    assert!(cut.install(&mut fork).is_none());
    assert!(cut.install(&mut readers[2]).is_none());
    assert_eq!(primary.frozen.len() as u64, cap + 1);
    assert!(cut.install(&mut primary).is_some());
    assert_eq!(primary.paged_identities() as u64, cap);
    assert_eq!(primary.identity_buffers().1, 3);
    assert_eq!(primary.max_local_id(SlotId(1)).unwrap(), cap + 3);
    for id in 1..=cap + 3 {
        assert_eq!(primary.get(def(id).series_id), Some(def(id)));
    }
    assert_eq!(fork.get(def(cap + 4).series_id), Some(def(cap + 4)));
    assert!(fork.get(def(cap + 1).series_id).is_none());
}

#[test]
fn a_packed_miss_survives_an_older_cut_and_a_newer_alias_in_the_overflow() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut primary = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let directory = ReplicaSeriesDirectory::new(TabletId(1), slots);
    let limit = PrimarySeriesAllocator::CUT_MAPS as u64;
    let mut readers = Vec::new();
    // Leave ID 1 for a delayed backfill. Hold every previous WAL tip.
    for local in 2..=limit + 1 {
        let mut def = run_row(local);
        def.canonical_labels = labels(&format!("{local}{}", "x".repeat(66 << 10)));
        readers.push(primary.clone());
        Arc::make_mut(&mut primary)
            .restore_existing_ref(&def)
            .unwrap();
    }
    let prepare = |snapshot| {
        PreparedAllocatorFold::prepare(snapshot, 1, (1, 0), 4096, || Ok(Some(writer()))).unwrap()
    };
    let cut = prepare(primary.clone());
    let reserved = run_row(limit + 2);
    let key = encode_canonical_label_bytes(&reserved.canonical_labels);
    let lookup = |state: &mut Arc<PrimarySeriesAllocator>| {
        PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
            state,
            reserved.scope_id,
            SlotId(1),
            &key,
            reserved.first_origin,
            Some(TabletSeq(limit + 8)),
            &directory,
        )
        .unwrap()
    };
    let id = reserved.series_id;
    assert_eq!(
        lookup(&mut primary),
        (id, reserved.first_origin, Some(reserved.clone()), true)
    );
    let mut saved = primary.clone();
    let alias = |local| SeriesDef {
        canonical_labels: reserved.canonical_labels.clone(),
        ..run_row(local)
    };
    let first = alias(1);
    let latest = alias(limit + 3);
    for def in [&first, &latest, &reserved, &run_row(limit + 4)] {
        readers.push(primary.clone());
        Arc::make_mut(&mut primary)
            .restore_existing_ref(def)
            .unwrap();
    }
    assert_eq!(primary.frozen.len(), PrimarySeriesAllocator::CUT_MAPS + 1);
    assert!(cut.install(&mut primary).is_some());
    assert_eq!(primary.frozen.len(), 1);
    assert!(prepare(primary.clone()).install(&mut primary).is_some());
    for def in [&first, &reserved, &latest] {
        assert_eq!(primary.get(def.series_id).as_ref(), Some(def));
        assert!(!primary.needs_restore(def).unwrap());
    }
    assert_eq!(
        lookup(&mut primary),
        (latest.series_id, latest.first_origin, None, false)
    );
    let fp = fingerprint_packed_labels(reserved.scope_id, &key);
    let index = primary.flat.cold.as_ref().unwrap();
    assert!(primary.flat.identity_table.is_empty());
    assert_eq!(
        index
            .runs
            .iter()
            .flat_map(|run| frozen_rows(run.bucket(fp)))
            .filter(|row| word(row, 0) == fp)
            .count(),
        1
    );
    assert_eq!(
        lookup(&mut saved),
        (id, reserved.first_origin, Some(reserved), false)
    );
    assert!(saved.get(latest.series_id).is_none());
}

#[test]
fn overflow_keeps_collisions_and_each_alias_across_reservations_and_promotions() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut primary = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let mut readers = Vec::new();
    let key = 47;
    let origin = |id| OriginSeq::new(Epoch(2), TabletSeq(id), 0);
    let mut write = |primary: &mut Arc<PrimarySeriesAllocator>, id, name: &str, durable| {
        readers.push(primary.clone());
        let def = SeriesDef {
            series_id: SeriesId::encode(SlotId(1), id).unwrap(),
            scope_id: ScopeId(3),
            canonical_labels: labels(name),
            first_origin: if durable { origin(id) } else { OriginSeq::ZERO },
        };
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        Arc::make_mut(primary).upsert_identity_and_def(key, packed.as_slice(), &def, durable);
        def
    };
    let prefix = "x".repeat(66 << 10);
    for id in 1..=PrimarySeriesAllocator::CUT_MAPS as u64 {
        write(&mut primary, id, &format!("{prefix}{id}"), true);
    }
    write(&mut primary, 101, "web", false);
    let first = write(&mut primary, 101, "web", true);
    let other = write(&mut primary, 102, "db", true);
    let highest = write(&mut primary, 104, "web", true);
    let lower = write(&mut primary, 103, "web", true);
    let check = |primary: &PrimarySeriesAllocator| {
        for def in [&first, &other, &lower, &highest] {
            assert_eq!(primary.get(def.series_id).as_ref(), Some(def));
        }
        for def in [&highest, &other] {
            let bytes = encode_canonical_label_bytes(&def.canonical_labels);
            let hit = primary
                .lookup_packed_entry(key, def.scope_id, &bytes)
                .unwrap();
            assert_eq!(hit.series_id, def.series_id);
            assert_eq!(hit.first_origin, def.first_origin);
            assert!(hit.durable);
        }
    };
    check(&primary);
    for _ in 0..2 {
        let cut =
            PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
                .unwrap();
        assert!(cut.install(&mut primary).is_some());
        check(&primary);
    }
    assert_eq!(primary.identity_buffers().1, 0);
    let previous = &readers[PrimarySeriesAllocator::CUT_MAPS + 1];
    let bytes = encode_canonical_label_bytes(&first.canonical_labels);
    assert!(
        !previous
            .lookup_packed_entry(key, first.scope_id, &bytes)
            .unwrap()
            .durable
    );
    assert!(previous.get(other.series_id).is_none());
}

#[test]
fn frozen_allocator_prefix_preserves_promotions_aliases_and_colliding_newer_edits() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut allocator = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let empty = allocator.clone();
    let key = 27;
    let base = SeriesDef {
        scope_id: ScopeId(4),
        series_id: SeriesId::encode(SlotId(1), 4).unwrap(),
        canonical_labels: labels(&"t".repeat(80 << 10)),
        first_origin: OriginSeq::ZERO,
    };
    let write = |to: &mut Arc<PrimarySeriesAllocator>, def: &SeriesDef, durable| {
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        Arc::make_mut(to).upsert_identity_and_def(key, packed.as_slice(), def, durable);
    };
    let check = |to: &PrimarySeriesAllocator, def: &SeriesDef, durable| {
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        let hit = to.lookup_packed_entry(key, def.scope_id, &packed).unwrap();
        assert_eq!(hit.series_id, def.series_id);
        assert_eq!(hit.first_origin, def.first_origin);
        assert_eq!(hit.durable, durable);
        assert_eq!(to.get(def.series_id).as_ref(), Some(def));
    };
    write(&mut allocator, &base, false);
    let old = allocator.clone();
    let first = PreparedAllocatorFold::prepare(old.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
        .unwrap();
    let promoted = SeriesDef {
        first_origin: OriginSeq::new(Epoch(2), TabletSeq(19), 1),
        ..base.clone()
    };
    write(&mut allocator, &promoted, true);
    assert!(Arc::ptr_eq(allocator.frozen.first().unwrap(), &old.pending));
    let fork = allocator.clone();
    let collision = SeriesDef {
        series_id: SeriesId::encode(SlotId(1), 7).unwrap(),
        canonical_labels: labels("collision"),
        ..promoted.clone()
    };
    write(&mut allocator, &collision, true);
    let older = SeriesDef {
        series_id: SeriesId::encode(SlotId(1), 1).unwrap(),
        ..promoted.clone()
    };
    write(&mut allocator, &older, true);
    check(&allocator, &promoted, true);
    check(&allocator, &collision, true);
    let commit_tip = allocator.clone();
    assert!(first.install(&mut allocator).is_some());
    assert_eq!(allocator.frozen.len(), 1);
    assert!(Arc::ptr_eq(&allocator.frozen[0], &fork.pending));
    assert!(first.install(&mut allocator).is_none());
    check(&allocator, &promoted, true);
    assert_eq!(allocator.get(older.series_id), Some(older.clone()));
    let next =
        PreparedAllocatorFold::prepare(allocator.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
            .unwrap();
    let alias = SeriesDef {
        series_id: SeriesId::encode(SlotId(1), 8).unwrap(),
        first_origin: OriginSeq::new(Epoch(3), TabletSeq(20), 0),
        ..base.clone()
    };
    write(&mut allocator, &alias, true);
    assert!(next.install(&mut allocator).is_some());
    check(&allocator, &alias, true);
    check(&allocator, &collision, true);
    assert_eq!(allocator.get(promoted.series_id), Some(promoted.clone()));
    check(&commit_tip, &promoted, true);
    check(&fork, &promoted, true);
    assert!(fork.get(collision.series_id).is_none());
    check(&old, &base, false);
    assert!(empty.get(base.series_id).is_none());
    drop((old, first, next, commit_tip, fork, empty));
    Arc::make_mut(&mut allocator).flush_fast_index_if_unique();
    assert_eq!(allocator.identity_buffers().1, 0);
    check(&allocator, &alias, true);
    check(&allocator, &collision, true);
    assert_eq!(allocator.get(older.series_id), Some(older));
}

#[test]
fn a_newer_alias_does_not_hide_a_pending_lower_id_at_publication() {
    let slots = SlotRange::new(1, 1).unwrap();
    for (pin, seal) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut primary = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let reader = pin.then(|| primary.clone());
        let (reserved, new) = Arc::make_mut(&mut primary)
            .get_or_allocate(
                ScopeId(7),
                SlotId(1),
                labels("same"),
                OriginSeq::new(Epoch(2), TabletSeq(17), 0),
            )
            .unwrap();
        assert!(new);
        let higher = SeriesDef {
            series_id: SeriesId::encode(SlotId(1), 2).unwrap(),
            first_origin: OriginSeq::new(Epoch(2), TabletSeq(16), 0),
            ..reserved.clone()
        };
        Arc::make_mut(&mut primary)
            .restore_existing_ref(&higher)
            .unwrap();
        let fold = |to: &mut Arc<PrimarySeriesAllocator>| {
            let cut =
                PreparedAllocatorFold::prepare(to.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
                    .unwrap();
            assert!(cut.install(to).is_some());
        };
        if seal {
            fold(&mut primary);
        }
        let before = primary.clone();
        let actual = SeriesDef {
            first_origin: OriginSeq::new(Epoch(2), TabletSeq(18), 0),
            ..reserved.clone()
        };
        let later = SeriesDef {
            first_origin: OriginSeq::new(Epoch(2), TabletSeq(19), 0),
            ..reserved.clone()
        };
        for def in [&actual, &later] {
            Arc::make_mut(&mut primary)
                .publish_reserved_definition(def)
                .unwrap();
            assert_eq!(primary.get(reserved.series_id).as_ref(), Some(&actual));
            fold(&mut primary);
            assert_eq!(primary.get(reserved.series_id).as_ref(), Some(&actual));
            assert_eq!(primary.get(higher.series_id).as_ref(), Some(&higher));
            assert_eq!(
                primary
                    .find_existing(higher.scope_id, SlotId(1), &higher.canonical_labels)
                    .unwrap()
                    .as_ref(),
                Some(&higher)
            );
        }
        assert_eq!(before.get(reserved.series_id), Some(reserved));
        if let Some(reader) = reader {
            assert!(reader.get(actual.series_id).is_none());
        }
    }
}

#[test]
fn covered_sequence_does_not_hide_an_unpublished_reservation() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut primary = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let mut directory = ReplicaSeriesDirectory::new(TabletId(1), slots);
    let bytes = encode_canonical_label_bytes(&labels("unpublished"));
    let read = |state: &mut Arc<PrimarySeriesAllocator>, seq, dir: &ReplicaSeriesDirectory| {
        PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
            state,
            ScopeId(7),
            SlotId(1),
            &bytes,
            OriginSeq::new(Epoch(2), TabletSeq(seq), 0),
            Some(TabletSeq(17)),
            dir,
        )
        .unwrap()
    };
    let (id, origin, def, fresh) = read(&mut primary, 17, &directory);
    assert!(fresh);
    let def = def.unwrap();
    for sealed in [false, true] {
        if sealed {
            let fold = PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || {
                Ok(Some(writer()))
            })
            .unwrap();
            assert!(fold.install(&mut primary).is_some());
        }
        assert_eq!(
            read(&mut primary, 18, &directory),
            (id, origin, Some(def.clone()), false)
        );
    }
    directory.apply_series_def(def).unwrap();
    assert_eq!(
        read(&mut primary, 18, &directory),
        (id, origin, None, false)
    );
}

#[test]
fn allocator_equality_respects_publication_across_indexes() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut reserved = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let (def, _) = Arc::make_mut(&mut reserved)
        .get_or_allocate(
            ScopeId(7),
            SlotId(1),
            labels("publication"),
            OriginSeq::new(Epoch(2), TabletSeq(17), 0),
        )
        .unwrap();
    let mut published = reserved.clone();
    Arc::make_mut(&mut published)
        .publish_reserved_definition(&def)
        .unwrap();
    assert_ne!(reserved, published);
    let before = published.clone();
    for state in [&mut reserved, &mut published] {
        let fold =
            PreparedAllocatorFold::prepare(state.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
                .unwrap();
        assert!(fold.install(state).is_some());
    }
    assert_ne!(reserved, published);
    assert_eq!(before, published);
}

#[test]
fn folding_a_pinned_allocator_does_not_turn_a_reservation_into_a_durable_definition() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut primary = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let before = primary.clone();
    let scope = ScopeId(7);
    let origin = OriginSeq::new(Epoch(2), TabletSeq(17), 0);
    let (reservation, new) = Arc::make_mut(&mut primary)
        .get_or_allocate(scope, SlotId(1), labels("reserved"), origin)
        .unwrap();
    assert!(new);
    let read = |current: &PrimarySeriesAllocator| {
        let bytes = encode_canonical_label_bytes(&reservation.canonical_labels);
        current
            .lookup_packed_entry(fingerprint_packed_labels(scope, &bytes), scope, &bytes)
            .unwrap()
    };
    let reserved = primary.clone();
    let fold =
        PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
            .unwrap();
    let mut published = primary.clone();
    Arc::make_mut(&mut published)
        .publish_reserved_definition(&reservation)
        .unwrap();
    assert!(read(&published).durable);
    assert!(fold.install(&mut published).is_none());
    assert!(fold.install(&mut primary).is_some());
    assert_eq!(primary.paged_identities(), 1);
    assert!(!read(&primary).durable);
    assert!(!read(&reserved).durable);
    assert_eq!(read(&primary).first_origin, origin);
    assert_eq!(before.max_local_id(SlotId(1)).unwrap(), 0);
    drop(fold);
    let mut actual = reservation.clone();
    actual.first_origin = OriginSeq::new(Epoch(2), TabletSeq(18), 0);
    Arc::make_mut(&mut primary)
        .publish_reserved_definition(&actual)
        .unwrap();
    assert!(read(&primary).durable);
    assert_eq!(read(&primary).first_origin, actual.first_origin);
    assert_eq!(primary.get(actual.series_id), Some(actual.clone()));
    let mut later = actual.clone();
    later.first_origin = OriginSeq::new(Epoch(2), TabletSeq(19), 0);
    Arc::make_mut(&mut primary)
        .publish_reserved_definition(&later)
        .unwrap();
    assert_eq!(read(&primary).first_origin, actual.first_origin);
    assert_eq!(primary.get(actual.series_id), Some(actual));
    assert_eq!(read(&reserved).first_origin, origin);
    assert!(!read(&reserved).durable);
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
        Arc::make_mut(alloc).upsert_identity_and_def(fp, packed.as_slice(), def, durable);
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
        allocator.flat.cold.as_ref().unwrap().sealed().data.len(),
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
        allocator.flat.cold.as_ref().unwrap().sealed().data.len(),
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

fn run_row(local: u64) -> SeriesDef {
    SeriesDef {
        series_id: SeriesId::encode(SlotId(1), local).unwrap(),
        scope_id: ScopeId(1),
        canonical_labels: labels(&format!("server-{local:05}")),
        first_origin: OriginSeq::new(Epoch(2), TabletSeq(local), 1),
    }
}

#[test]
fn a_reverse_identity_without_its_id_definition_cannot_allocate_a_replacement() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut primary =
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap();
    let row = run_row(1);
    let packed = encode_canonical_label_bytes(&row.canonical_labels);
    let key = fingerprint_packed_labels(row.scope_id, &packed);
    primary.upsert_identity(
        key,
        row.scope_id,
        &packed,
        row.series_id,
        row.first_origin,
        true,
    );
    let result = primary.get_or_allocate(
        row.scope_id,
        SlotId(1),
        row.canonical_labels,
        OriginSeq::ZERO,
    );
    assert!(
        matches!(result,Err(ContractError::UnknownSeriesId {series_id,..}) if series_id==row.series_id)
    );
    assert_eq!(primary.max_local_id(SlotId(1)).unwrap(), 0);
}

#[test]
fn each_new_id_checks_the_sealed_runs_once_even_with_a_pinned_base() {
    let slots = SlotRange::new(1, 1).unwrap();
    let directory = ReplicaSeriesDirectory::new(TabletId(1), slots);
    for pinned in [false, true] {
        let mut primary = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        Arc::make_mut(&mut primary)
            .restore_existing_ref(&run_row(1))
            .unwrap();
        let cut =
            PreparedAllocatorFold::prepare(primary.clone(), 1, (1, 0), 4096, || Ok(Some(writer())))
                .unwrap();
        assert!(cut.install(&mut primary).is_some());
        drop(cut);
        let prior = pinned.then(|| primary.clone());
        for local in 2..=500 {
            let def = run_row(local);
            let packed = encode_canonical_label_bytes(&def.canonical_labels);
            let before = paging_tests::BUCKET_VISITS.get();
            let (id, _, definition, new) =
                PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
                    &mut primary,
                    def.scope_id,
                    SlotId(1),
                    &packed,
                    OriginSeq::ZERO,
                    None,
                    &directory,
                )
                .unwrap();
            assert!(new);
            assert_eq!(id, def.series_id);
            assert_eq!(definition.unwrap().canonical_labels, def.canonical_labels);
            if local % 2 == 0 {
                Arc::make_mut(&mut primary)
                    .publish_reserved_definition(&def)
                    .unwrap();
            }
            assert_eq!(
                paging_tests::BUCKET_VISITS.get() - before,
                1,
                "pinned: {pinned}"
            );
        }
        if let Some(snapshot) = prior {
            assert_eq!(snapshot.get(run_row(1).series_id), Some(run_row(1)));
            assert!(snapshot.get(run_row(2).series_id).is_none());
        }
        let before_flush = paging_tests::BUCKET_VISITS.get();
        Arc::make_mut(&mut primary).flush_fast_index_if_unique();
        assert_eq!(
            paging_tests::BUCKET_VISITS.get(),
            before_flush,
            "reprobed the sealed prefix on publication"
        );
        assert_eq!(primary.identity_buffers().1, 0);
        for local in 2..=500 {
            let def = run_row(local);
            let hit = primary
                .find_existing(def.scope_id, SlotId(1), &def.canonical_labels)
                .unwrap()
                .unwrap();
            assert_eq!(hit.series_id, def.series_id);
            assert_eq!(
                hit.first_origin,
                if local % 2 == 0 {
                    def.first_origin
                } else {
                    OriginSeq::ZERO
                }
            );
            assert_eq!(primary.needs_restore(&def).unwrap(), local % 2 != 0);
        }
    }
}

#[test]
fn mapped_buckets_skip_absent_keys_even_with_no_heap_filter() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
    let mut allocator = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    for local in 1..=8192 {
        let def = run_row(local);
        Arc::make_mut(&mut allocator)
            .restore_existing_ref(&def)
            .unwrap();
        Arc::make_mut(&mut directory).apply_series_def(def).unwrap();
    }
    for plan in [directory.page_plan(1), allocator.page_plan(1)] {
        let plan = plan.unwrap().with_filter_budget(0);
        let estimate = plan.image_bytes();
        let pages = plan.prepare(writer()).unwrap();
        assert!(pages.install(&mut directory, Some(&mut allocator)));
        assert!(pages.seal_bytes().0 as usize <= estimate);
    }
    for index in [&allocator.flat.cold, &directory.fast_identities.cold] {
        let run = index.as_ref().unwrap().sealed();
        assert_eq!(run.filter_bytes(), 0);
        let probes = (0..20_000u64).map(|n| xxhash_rust::xxh3::xxh3_64(&n.to_le_bytes()));
        let opened = probes
            .filter(|&probe| !run.bucket(probe).is_empty())
            .count();
        assert!(opened < 5000, "read {opened} of 20000 unrelated buckets");
    }
    for local in 1..=8192 {
        let def = run_row(local);
        let bytes = encode_canonical_label_bytes(&def.canonical_labels);
        let key = fingerprint_packed_labels(def.scope_id, &bytes);
        let hit = allocator
            .lookup_packed_entry(key, def.scope_id, &bytes)
            .unwrap();
        assert_eq!(hit.series_id, def.series_id);
        assert_eq!(hit.first_origin, def.first_origin);
        assert!(hit.durable);
        assert!(directory.has_matching_identity(
            def.series_id,
            def.scope_id,
            &def.canonical_labels
        ));
        let alias = directory.fast_identities.cold.as_ref().unwrap();
        assert!(alias.alias_matches(key, |id| *id == def.series_id));
    }
}

#[test]
fn append_only_cuts_share_old_files_bound_filters_and_merge_sorted_runs() {
    const BUDGET: usize = 4096;
    let slots = SlotRange::new(1, 4).unwrap();
    let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
    let mut allocator = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let mut total = 0;
    let mut first_size = 0;
    for (added, expected) in [
        (4500, 1),
        (1000, 2),
        (200, 3),
        (48, 4),
        (12, 5),
        (3, 6),
        (2, 6),
        (6000, 1),
    ] {
        for local in total + 1..=total + added {
            let def = run_row(local);
            Arc::make_mut(&mut allocator)
                .restore_existing_ref(&def)
                .unwrap();
            Arc::make_mut(&mut directory).apply_series_def(def).unwrap();
        }
        total += added;
        let plans = [
            directory.page_plan(1).unwrap(),
            allocator.page_plan(1).unwrap(),
        ];
        let old = directory.definitions_snapshot();
        for (i, plan) in plans.into_iter().enumerate() {
            let plan = plan.with_filter_budget(BUDGET);
            let predicted = plan.image_bytes();
            let prepared = plan.prepare(writer()).unwrap();
            assert!(prepared.install(&mut directory, Some(&mut allocator)));
            let index = if i == 0 {
                &directory.fast_identities.cold
            } else {
                &allocator.flat.cold
            };
            let pages = index.as_ref().unwrap();
            assert_eq!(pages.runs.len(), expected, "after {total} rows");
            assert!(pages.runs.iter().map(Run::filter_bytes).sum::<usize>() <= BUDGET);
            assert!(pages.sealed().file_size() <= predicted);
            let (written, replaced, kept) = prepared.seal_bytes();
            assert_eq!(written as usize, pages.sealed().file_size());
            assert_eq!(kept > 0, expected > 1);
            if total == 5500 {
                assert_eq!(replaced, 0);
            }
            if total == 11765 {
                assert!(replaced > 0);
            }
            if i == 0 {
                assert_eq!(pages.sealed().file_size(), predicted);
                match total {
                    4500 => first_size = predicted,
                    5500 => assert!(predicted < first_size / 2),
                    _ => {}
                }
            }
        }
        let rows = [1, total - added + 1, total];
        for local in rows {
            let def = run_row(local);
            assert_eq!(directory.get(def.series_id).as_ref(), Some(&def));
            assert_eq!(old.get(def.series_id).as_ref(), Some(&def));
            assert_eq!(allocator.get(def.series_id).as_ref(), Some(&def));
        }
        let shared = (expected > 1).then(|| {
            let mut pages = Arc::get_mut(&mut directory)
                .unwrap()
                .unpin_identity_pages()
                .unwrap();
            assert!(!pages.unpin(), "old reader still owns the first run");
            let first = run_row(1);
            assert_eq!(old.get(first.series_id).as_ref(), Some(&first));
            pages
        });
        drop(old);
        if let Some(mut pages) = shared {
            assert!(pages.unpin(), "dropped reader left a run pinned");
        }
        // There are three empty columns per run. IDs in the populated
        // column must still resolve at every previous split point.
        for local in 1..=total {
            let def = run_row(local);
            let packed = encode_canonical_label_bytes(&def.canonical_labels);
            let key = fingerprint_packed_labels(def.scope_id, &packed);
            let hit = allocator
                .lookup_packed_entry(key, def.scope_id, &packed)
                .unwrap();
            assert_eq!(hit.series_id, def.series_id);
            assert_eq!(hit.first_origin, def.first_origin);
            assert!(hit.durable);
            assert_eq!(directory.get(def.series_id).as_ref(), Some(&def));
        }
        assert_eq!(
            directory.definitions_snapshot().all_defs().count(),
            total as usize
        );
        assert!(!directory.has_label_aliases());
        // §4A cold short-read path keeps newly probed allocator runs cold;
        // retire any run touched by earlier full-decode checks cleanly.
        let mut alloc_retired = 0usize;
        while let Some(mut pages) = Arc::get_mut(&mut allocator).unwrap().unpin_identity_pages() {
            assert!(pages.unpin());
            alloc_retired += 1;
        }
        assert!(alloc_retired <= expected);
        for _ in 0..expected {
            let mut pages = Arc::get_mut(&mut directory)
                .unwrap()
                .unpin_identity_pages()
                .unwrap();
            assert!(pages.unpin());
        }
    }
}

#[test]
fn a_growing_suffix_keeps_the_first_image_until_its_filter_no_longer_fits() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
    let mut allocator = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    let mut first_bytes = [0; 2];
    let mut prior = 0;
    for (total, budget, expected_runs) in [
        (1024, 4096, 1),
        (2048, 4096, 2),
        (4096, 4096, 2),
        (8192, 4096, 2),
        (16384, 512, 1),
    ] {
        for local in prior + 1..=total {
            let def = run_row(local);
            Arc::make_mut(&mut allocator)
                .restore_existing_ref(&def)
                .unwrap();
            Arc::make_mut(&mut directory).apply_series_def(def).unwrap();
        }
        let before = directory.definitions_snapshot();
        let plans = [directory.page_plan(1), allocator.page_plan(1)];
        for (which, plan) in plans.into_iter().enumerate() {
            let plan = plan.unwrap().with_filter_budget(budget);
            let predicted = plan.image_bytes();
            let prepared = plan.prepare(writer()).unwrap();
            assert!(prepared.install(&mut directory, Some(&mut allocator)));
            let pages = if which == 0 {
                directory.fast_identities.cold.as_ref().unwrap()
            } else {
                allocator.flat.cold.as_ref().unwrap()
            };
            let (written, replaced, kept) = prepared.seal_bytes();
            assert!(written as usize <= predicted);
            assert_eq!(pages.runs.len(), expected_runs);
            assert!(pages.runs.iter().map(Run::filter_bytes).sum::<usize>() <= budget);
            if prior == 0 {
                first_bytes[which] = written;
                assert_ne!(written, 0);
            } else if expected_runs == 2 {
                assert_eq!(kept, first_bytes[which]);
                assert_eq!(pages.runs[0].sealed, 1024);
            } else {
                assert_eq!(kept, 0);
                assert!(replaced >= first_bytes[which]);
            }
        }
        for local in [1, 1024, prior + 1, total] {
            let def = run_row(local);
            let packed = encode_canonical_label_bytes(&def.canonical_labels);
            let key = fingerprint_packed_labels(def.scope_id, &packed);
            let hit = allocator
                .lookup_packed_entry(key, def.scope_id, &packed)
                .unwrap();
            assert_eq!(hit.series_id, def.series_id);
            assert_eq!(hit.first_origin, def.first_origin);
            assert_eq!(directory.get(def.series_id).as_ref(), Some(&def));
            assert_eq!(before.get(def.series_id).as_ref(), Some(&def));
        }
        prior = total;
    }
}

#[test]
fn a_promoted_alias_folds_every_run_even_when_old_slots_are_unchanged() {
    let slots = SlotRange::new(1, 1).unwrap();
    let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
    let mut allocator = Arc::new(
        PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new()).unwrap(),
    );
    // Force one bucket, including unrelated keys in three different runs.
    let insert = |allocator: &mut Arc<PrimarySeriesAllocator>, def: &SeriesDef| {
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        Arc::make_mut(allocator).upsert_identity_and_def(77, packed.as_slice(), def, true);
    };
    for (start, end, runs) in [(1, 180, 1), (181, 210, 2), (211, 218, 3), (219, 220, 1)] {
        for local in start..=end {
            let mut def = run_row(local);
            if local == 220 {
                def.canonical_labels = run_row(2).canonical_labels;
            }
            insert(&mut allocator, &def);
        }
        let plan = allocator.page_plan(1).unwrap();
        let pages = plan.prepare(writer()).unwrap();
        assert!(pages.install(&mut directory, Some(&mut allocator)));
        assert_eq!(allocator.flat.cold.as_ref().unwrap().runs.len(), runs);
    }
    for local in 1..220 {
        let def = run_row(local);
        let packed = encode_canonical_label_bytes(&def.canonical_labels);
        let hit = allocator
            .lookup_packed_entry(77, def.scope_id, &packed)
            .unwrap();
        let latest = if local == 2 { 220 } else { local };
        assert_eq!(hit.series_id, run_row(latest).series_id);
        assert_eq!(hit.first_origin, run_row(latest).first_origin);
        assert_eq!(allocator.get(def.series_id).as_ref(), Some(&def));
    }
}

#[test]
fn empty_columns_and_corrections_cross_old_section_boundaries() {
    let mut column = Column::default();
    for end in [0, 2, 2, 5, 7, 7] {
        let size = (end - column.prefix_len()) * SLOT;
        column.sections.push(Section {
            end,
            bytes: Slab::Heap(vec![0; size]),
        });
    }
    for index in [0, 1, 2, 4, 5, 6] {
        column.existing_mut(index).origin_ordinal = index as u32 + 1;
    }
    let mut file = writer();
    column.append_suffix(&mut file, 0, &mut Vec::new()).unwrap();
    let bytes = file.seal().unwrap();
    for (index, row) in bytes.as_ref().chunks_exact(SLOT).enumerate() {
        assert_eq!(
            CompactSeriesSlot::read_from(row).origin_ordinal,
            column.get(index).unwrap().origin_ordinal
        );
    }
    assert!(column.get(7).is_none());
}
