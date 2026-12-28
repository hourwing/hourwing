// SPDX-License-Identifier: Apache-2.0
//! Exercise the opt-in layout through the same history and replica directory
//! used by committed entity selections and bitmaps.

use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, Epoch, OriginSeq, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesDef,
    SeriesId, SlotId, SlotRange, TabletId, TabletSeq, TimeRange,
};
use std::collections::BTreeSet;
use std::mem::size_of;
use std::sync::Arc;

const BYTES: usize = 1 << 20;
const CUT: ReadWatermark = ReadWatermark::new(Epoch(1), TabletSeq(7));
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(738),
    cluster: Some("east-2"),
    namespace: "tenant-0738-payments",
};
const BASE: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "44cf95ae-4cb3-45ef-89dc-5efa84bdfe40",
    replica_set_uid: "88a1f5b3-6d29-4e6e-8e52-ded0139389ad",
    pod_uid: "0243766f-85ce-433a-b687-275b7d62dc5e",
    node_uid: "03e2bd0a-e221-4eca-b0c4-af59c626c509",
    pod: "checkout-784bc994fd-8jp5b",
    instance: "10.42.1.101:9100",
    from_ms: 0,
    until_ms: None,
};

fn uid(i: usize) -> String {
    format!("018ab120-b9fc-4b85-93d1-{i:012x}")
}

fn directory() -> ReplicaSeriesDirectory {
    ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap())
}

fn define(
    dir: &mut ReplicaSeriesDirectory,
    owner: EntityScope<'_>,
    seq: u64,
    aliases: &[(&str, &str)],
) -> SeriesId {
    let id = SeriesId::encode(SlotId(1), dir.len() as u64 + 1).unwrap();
    let mut labels = vec![
        CanonicalLabel::new("__name__", "load").unwrap(),
        CanonicalLabel::new("namespace", owner.namespace).unwrap(),
    ];
    if let Some(cluster) = owner.cluster {
        labels.push(CanonicalLabel::new("cluster", cluster).unwrap());
    }
    for &(key, value) in aliases {
        labels.push(CanonicalLabel::new(key, value).unwrap());
    }
    labels.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    let origin = OriginSeq::new(Epoch(1), TabletSeq(seq), 0);
    let def = SeriesDef::new(owner.scope, id, labels, origin).unwrap();
    dir.apply_series_def(def).unwrap();
    id
}

fn query(entity: Entity<&str>) -> EntityQuery<'_> {
    EntityQuery {
        entity,
        metric: "load",
        labels: &[],
        max_bytes: BYTES,
    }
}

#[test]
fn churn_across_batches_has_stable_symbol_order_and_a_reproducible_budget() {
    let source: Vec<_> = (0..521)
        .map(|i| {
            (
                uid(i),
                format!("checkout-784bc994fd-{i:05x}"),
                format!("10.42.{}.{}:9100", i / 250, i % 250 + 1),
            )
        })
        .collect();
    let records: Vec<_> = source
        .iter()
        .map(|(pod_uid, pod, instance)| PodPlacement {
            pod_uid,
            pod,
            instance,
            ..BASE
        })
        .collect();
    let batches: Vec<_> = records.chunks(31).rev().collect();
    let history = EntityHistory::build_paged(OWNER, &batches, 97, BYTES).unwrap();
    let stats = history.page_stats().unwrap();
    eprintln!("rotating tenant history {stats:?}");
    let mut inputs = vec![OWNER.namespace, OWNER.cluster.unwrap()];
    for p in &records {
        inputs.extend([
            p.deployment_uid,
            p.replica_set_uid,
            p.pod_uid,
            p.node_uid,
            p.pod,
            p.instance,
        ]);
    }
    assert_eq!(stats.input_words, inputs.len());
    assert_eq!(
        stats.borrowed_text_bytes,
        inputs.iter().map(|w| w.len()).sum::<usize>()
    );
    let unique: BTreeSet<_> = inputs.into_iter().collect();
    assert_eq!(stats.symbols, unique.len());
    assert_eq!(
        stats.text_bytes,
        unique.iter().map(|w| w.len()).sum::<usize>()
    );
    assert!(stats.string_pages > 128);
    assert_eq!(stats.reference_pages, (records.len() * 6).div_ceil(128));
    assert!(stats.page_max_bytes >= stats.reference_pages * size_of::<i64>());
    assert!(stats.sort_bytes >= stats.input_words * size_of::<&str>());
    assert!(stats.offset_bytes >= stats.symbols * size_of::<[u32; 3]>());
    assert!(stats.page_table_bytes >= stats.string_pages * size_of::<String>());
    assert!(stats.tail_bytes > 0);
    assert_eq!(
        stats.text_bytes + stats.tail_bytes,
        stats.page_bytes * stats.string_pages
    );
    assert!(stats.page_capacity_bytes >= stats.text_bytes + stats.tail_bytes);
    let base = size_of::<EntityHistory>()
        + stats.page_table_bytes
        + stats.offset_bytes
        + stats.page_capacity_bytes;
    let index = stats.path_bytes + stats.entry_bytes + stats.page_max_bytes;
    assert_eq!(stats.retained_bytes, base + index);
    assert_eq!(stats.build_peak_bytes, base + index.max(stats.sort_bytes));
    let exact = EntityHistory::build_paged(OWNER, &[&records], 97, stats.build_peak_bytes).unwrap();
    assert_eq!(exact.page_stats(), Some(stats));
    assert!(matches!(
        EntityHistory::build_paged(OWNER, &batches, 97, stats.build_peak_bytes - 1),
        Err(EntityError::Budget)
    ));
    let mut actual = Vec::new();
    for i in 0..stats.string_pages {
        let page: Vec<_> = history.string_page(i, BYTES).unwrap().collect();
        assert!(!page.is_empty());
        assert!(page.iter().map(|w| w.len()).sum::<usize>() <= 97);
        assert!(exact
            .string_page(i, BYTES)
            .unwrap()
            .eq(page.iter().copied()));
        actual.extend(page);
    }
    assert!(actual.into_iter().eq(unique));
    assert!(matches!(
        history.string_page(stats.string_pages, BYTES),
        Err(EntityError::PostingUnavailable)
    ));
}

#[test]
fn sort_workspace_and_read_allowance_are_enforced_even_without_placements() {
    let owner = EntityScope {
        cluster: None,
        ..OWNER
    };
    let history = EntityHistory::build_paged(owner, &[], 64, BYTES).unwrap();
    let stats = history.page_stats().unwrap();
    assert_eq!(
        (stats.input_words, stats.symbols, stats.string_pages),
        (1, 1, 1)
    );
    assert_eq!(stats.reference_pages, 0);
    assert_eq!(
        stats.build_peak_bytes,
        stats.retained_bytes + stats.sort_bytes
    );
    assert!(EntityHistory::build_paged(owner, &[], 64, stats.build_peak_bytes).is_ok());
    assert!(matches!(
        EntityHistory::build_paged(owner, &[], 64, stats.build_peak_bytes - 1),
        Err(EntityError::Budget)
    ));
    let read = stats.page_capacity_bytes + size_of::<String>() + size_of::<[u32; 3]>();
    assert!(history.string_page(0, read).unwrap().eq([owner.namespace]));
    assert!(matches!(
        history.string_page(0, read - 1),
        Err(EntityError::Budget)
    ));
    let boxed = EntityHistory::build(owner, &[], BYTES).unwrap();
    assert_eq!(boxed.page_stats(), None);
    assert!(matches!(
        boxed.string_page(0, BYTES),
        Err(EntityError::PostingUnavailable)
    ));
}

#[test]
fn a_long_utf8_word_is_never_split_copied_per_reference_or_borrowed_after_build() {
    let history = {
        let long = "节点🛰".repeat(8193);
        let duplicate = long.clone();
        let first = PodPlacement {
            pod_uid: &long,
            node_uid: &long,
            until_ms: Some(10),
            ..BASE
        };
        let next = PodPlacement {
            pod_uid: &duplicate,
            node_uid: &duplicate,
            from_ms: 10,
            until_ms: None,
            ..first
        };
        let batches: &[&[PodPlacement<'_>]] = &[&[next], &[first]];
        assert!(matches!(
            EntityHistory::build_paged(OWNER, batches, long.len() - 1, BYTES),
            Err(EntityError::Budget)
        ));
        assert!(matches!(
            EntityHistory::build_paged(OWNER, batches, long.len(), long.len() - 1),
            Err(EntityError::Budget)
        ));
        EntityHistory::build_paged(OWNER, batches, long.len(), BYTES).unwrap()
    };
    let expected = "节点🛰".repeat(8193);
    let stats = history.page_stats().unwrap();
    eprintln!("long UTF-8 history {stats:?}");
    assert_eq!(stats.symbols, 7);
    assert_eq!(stats.string_pages, 2);
    assert!(stats.borrowed_text_bytes > 4 * expected.len());
    assert!(stats.text_bytes < 2 * expected.len());
    let word = history.string_page(1, BYTES).unwrap().next().unwrap();
    assert_eq!(word, expected);
    let mut dir = directory();
    let id = define(&mut dir, OWNER, 1, &[("pod", BASE.pod)]);
    let window = TimeRange::inclusive(0, 20).unwrap();
    let q = query(Entity::Pod(&expected));
    let selection = history
        .select(&dir, OWNER.scope, CUT, None, window, q)
        .unwrap();
    assert_eq!(selection.ids(), &[id]);
    for ts in [9, 10] {
        let placement = selection.placement_at(id, ts).unwrap();
        assert!(std::ptr::eq(placement.pod_uid, word));
        assert!(std::ptr::eq(placement.node_uid, word));
    }
    let mut different = expected;
    assert_eq!(different.pop(), Some('🛰'));
    different.push('🚀');
    let missing = query(Entity::Pod(&different));
    let absent = history
        .select(&dir, OWNER.scope, CUT, None, window, missing)
        .unwrap();
    assert!(absent.ids().is_empty());
}

#[test]
fn uid_alias_and_bitmap_selections_match_the_boxed_history_across_reused_addresses() {
    let uids: Vec<_> = (0..259).map(uid).collect();
    let rows: Vec<_> = uids
        .iter()
        .enumerate()
        .map(|(i, uid)| PodPlacement {
            pod_uid: uid,
            from_ms: 2 * i as i64,
            until_ms: Some(2 * i as i64 + 1),
            ..BASE
        })
        .collect();
    let batches: Vec<_> = rows.chunks(19).rev().collect();
    let paged = EntityHistory::build_paged(OWNER, &batches, 64, BYTES).unwrap();
    let boxed = EntityHistory::build(OWNER, &rows, BYTES).unwrap();
    let target = rows[128];
    let mut dir = directory();
    let aliases = [("pod", BASE.pod), ("instance", BASE.instance)];
    let shared = define(&mut dir, OWNER, 1, &aliases);
    let endpoint = define(&mut dir, OWNER, 1, &[aliases[1]]);
    let pinned = define(
        &mut dir,
        OWNER,
        1,
        &[
            aliases[0],
            aliases[1],
            ("uid", target.pod_uid),
            ("pod_uid", target.pod_uid),
        ],
    );
    define(
        &mut dir,
        OWNER,
        1,
        &[
            aliases[0],
            ("uid", target.pod_uid),
            ("pod_uid", rows[0].pod_uid),
        ],
    );
    define(&mut dir, OWNER, 8, &[aliases[0], ("uid", rows[0].pod_uid)]);
    define(
        &mut dir,
        EntityScope {
            scope: ScopeId(739),
            ..OWNER
        },
        1,
        &aliases,
    );
    define(
        &mut dir,
        EntityScope {
            namespace: "tenant-0738-dev",
            ..OWNER
        },
        1,
        &aliases,
    );
    let dir = Arc::new(dir);
    let window = TimeRange::inclusive(0, 518).unwrap();
    let both = [shared, pinned];
    let by_ip = [shared, endpoint, pinned];
    for (entity, expected) in [
        (Entity::Pod(target.pod_uid), &both[..]),
        (Entity::PodName(BASE.pod), &both[..]),
        (Entity::Instance(BASE.instance), &by_ip[..]),
        (Entity::Deployment(BASE.deployment_uid), &both[..]),
        (Entity::ReplicaSet(BASE.replica_set_uid), &both[..]),
        (Entity::Node(BASE.node_uid), &both[..]),
        (Entity::Pod("unknown"), &[][..]),
    ] {
        let q = query(entity);
        let regular = boxed
            .select(&dir, OWNER.scope, CUT, None, window, q)
            .unwrap();
        let selected = paged
            .select(&dir, OWNER.scope, CUT, None, window, q)
            .unwrap();
        assert_eq!(regular.ids(), expected);
        assert_eq!(selected.ids(), expected);
        let original = boxed
            .build_bitmap(&dir, OWNER.scope, CUT, window, entity, BYTES)
            .unwrap();
        let bitmap = paged
            .build_bitmap(&dir, OWNER.scope, CUT, window, entity, BYTES)
            .unwrap();
        assert!(bitmap.ids().eq(original.ids()));
        assert_eq!(
            bitmap
                .select_ids(&dir, OWNER.scope, CUT, window, q)
                .unwrap(),
            expected
        );
        for &id in expected {
            assert!(bitmap.contains(id));
            assert!(selected.windows(id).eq(regular.windows(id)));
            assert!(bitmap.windows(id).eq(selected.windows(id)));
            for ts in [0, 1, 254, 255, 256, 257, 258, 516, 517] {
                let placement = regular.placement_at(id, ts);
                assert_eq!(selected.placement_at(id, ts), placement);
                assert_eq!(bitmap.placement_at(id, ts), placement);
            }
            assert_eq!(bitmap.placement_at(id, 256), Some(target));
            assert_eq!(bitmap.placement_at(id, 257), None);
        }
        let small = EntityQuery {
            max_bytes: bitmap.read_bytes() - 1,
            ..q
        };
        assert_eq!(
            bitmap.select_ids(&dir, OWNER.scope, CUT, window, small),
            Err(EntityError::Budget)
        );
    }
    let small = EntityQuery {
        max_bytes: 1,
        ..query(Entity::PodName(BASE.pod))
    };
    assert!(matches!(
        paged.select(&dir, OWNER.scope, CUT, None, window, small),
        Err(EntityError::Budget)
    ));
    assert!(matches!(
        paged.build_bitmap(&dir, OWNER.scope, CUT, window, small.entity, 1),
        Err(EntityError::Budget)
    ));
}

#[test]
fn oversized_alias_postings_do_not_become_empty_or_copy_an_unbudgeted_key() {
    let long = "容器".repeat(256);
    let mut dir = directory();
    for i in 0..48 {
        let shard = i.to_string();
        define(&mut dir, OWNER, 1, &[("pod", &long), ("shard", &shard)]);
    }
    let row = PodPlacement { pod: &long, ..BASE };
    let history = EntityHistory::build_paged(OWNER, &[&[row]], long.len(), BYTES).unwrap();
    let window = TimeRange::inclusive(0, 1).unwrap();
    let full = query(Entity::PodName(&long));
    let small = EntityQuery {
        max_bytes: 1024,
        ..full
    };
    // The eager posting exceeds the allowed ID count. Even the fallback's
    // cache key alone would be larger than the entire query budget.
    assert!(matches!(
        history.select(&dir, OWNER.scope, CUT, None, window, small),
        Err(EntityError::Budget)
    ));
    let selected = history
        .select(&dir, OWNER.scope, CUT, None, window, full)
        .unwrap();
    assert_eq!(selected.ids().len(), 48);
}

#[test]
fn invalid_or_conflicting_later_batches_never_publish_a_prefix() {
    let foreign = EntityScope {
        scope: ScopeId(739),
        ..OWNER
    };
    for (later, error) in [
        (
            PodPlacement {
                owner: foreign,
                ..BASE
            },
            EntityError::ScopeMismatch,
        ),
        (
            PodPlacement {
                instance: "",
                ..BASE
            },
            EntityError::InvalidInput,
        ),
        (
            PodPlacement {
                until_ms: Some(0),
                ..BASE
            },
            EntityError::InvalidInput,
        ),
        (
            PodPlacement {
                pod_uid: "reused",
                ..BASE
            },
            EntityError::AmbiguousHistory,
        ),
    ] {
        assert!(matches!(
            EntityHistory::build_paged(OWNER, &[&[BASE], &[], &[later]], 64, BYTES),
            Err(actual) if actual == error
        ));
    }
    assert!(matches!(
        EntityHistory::build_paged(OWNER, &[&[BASE]], 0, BYTES),
        Err(EntityError::InvalidInput)
    ));
    assert!(matches!(
        EntityHistory::build_paged(OWNER, &[&[BASE]], usize::MAX, BYTES),
        Err(EntityError::Budget)
    ));
}
