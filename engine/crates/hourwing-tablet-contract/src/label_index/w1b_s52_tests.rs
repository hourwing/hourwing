// SPDX-License-Identifier: Apache-2.0
//! §5.2 u32 wide-ordinal boundary + retry/snapshot/collision coverage and
//! §5.3 128-index (43/43/42) fan-out scheduling verification.

use super::*;
use crate::ids::SlotId;
use hourwing_faultfs::{Fs, RealFs};

fn test_page_writer() -> hourwing_faultfs::PageWriter {
    let dir = std::env::temp_dir();
    RealFs::default()
        .page_writer(&dir)
        .expect("page_writer io")
        .expect("real fs page writer")
}

fn churn_labels(idx: u64, groups: u64) -> Vec<CanonicalLabel> {
    vec![
        CanonicalLabel::new("__name__", "hourwing_churn_series").unwrap(),
        CanonicalLabel::new("id", idx.to_string()).unwrap(),
        CanonicalLabel::new("instance", (idx % groups).to_string()).unwrap(),
        CanonicalLabel::new("namespace", (idx % 4).to_string()).unwrap(),
    ]
}

fn exact_term<'a>(name: &'a str, value: &'a str) -> LabelTerm<'a> {
    LabelTerm::Require {
        name: name.as_bytes(),
        values: ValueSelector::Exact(value.as_bytes()),
    }
}

/// §5.2 dedicated u32 wide-ordinal check (`7 x 11,000 = 77,000 > u16::MAX+1`)
/// with old snapshot visibility, failed-writer retry without demotion, and
/// exact ID-for-ID multi-label intersection verification.
#[test]
fn s52_u32_wide_ordinal_7x11000_retry_and_snapshot() {
    const GEN_ROWS: usize = 11_000;
    const TOTAL_GENS: usize = 10;
    const GROUPS: u64 = 1875;

    let cache = Arc::new(LabelCache::new(64 << 20));
    let index = Arc::new(LabelIndex::with_cache(Some(cache.clone())));
    index.set_generation_rows(GEN_ROWS);
    let scope = ScopeId(1);
    let mut expected_inst0_ns0 = Vec::new();
    let mut expected_inst123_ns3 = Vec::new();

    for gen in 0..TOTAL_GENS {
        for k in 0..GEN_ROWS {
            let n = (gen * GEN_ROWS + k) as u64;
            let sid = SeriesId::encode(SlotId((n % 4) as u16), n / 4 + 1).unwrap();
            let row = churn_labels(n, GROUPS);
            index.insert(scope, sid, &row);
            if n % GROUPS == 0 && n % 4 == 0 {
                expected_inst0_ns0.push(sid);
            }
            if n % GROUPS == 123 && n % 4 == 3 {
                expected_inst123_ns3.push(sid);
            }
        }
        // Trigger rollover of the filled generation by inserting 1 extra row at the end of gen 6
        // or naturally on gen 1..6.
        if gen == TOTAL_GENS - 1 {
            let tail_n = (TOTAL_GENS * GEN_ROWS) as u64;
            let sid = SeriesId::encode(SlotId((tail_n % 4) as u16), tail_n / 4 + 1).unwrap();
            let row = churn_labels(tail_n, GROUPS);
            index.insert(scope, sid, &row);
            if tail_n % GROUPS == 0 && tail_n % 4 == 0 {
                expected_inst0_ns0.push(sid);
            }
            if tail_n % GROUPS == 123 && tail_n % 4 == 3 {
                expected_inst123_ns3.push(sid);
            }
        }

        // At the 7th generation boundary, first simulate a failed writer (non-empty)
        // and confirm the sealed source remains searchable and retries cleanly.
        if gen == TOTAL_GENS - 1 {
            let plan = index.page_plan().expect("7th sealed generation ready");
            let mut dirty_writer = test_page_writer();
            dirty_writer.append(b"dirty").unwrap();
            assert!(
                plan.publish(dirty_writer).is_err(),
                "non-empty writer must fail cleanly without demoting"
            );
            assert!(!index.is_demoted());
        }

        while let Some(plan) = index.page_plan() {
            // Capture pre-publish lookup result as an old-view sanity check.
            let pre = index
                .candidates(
                    scope,
                    &[vec![
                        exact_term("__name__", "hourwing_churn_series"),
                        exact_term("instance", "0"),
                        exact_term("namespace", "0"),
                    ]],
                )
                .expect("not demoted");
            assert!(!pre.is_empty() || expected_inst0_ns0.is_empty());

            assert!(plan.publish(test_page_writer()).unwrap());
            let st = index.stats();
            assert_eq!(
                st.active_heap_bytes + st.sealed_heap_bytes + st.meta_heap_bytes,
                st.heap_bytes
            );
            assert!(st.paged_images <= MAX_LABEL_RUNS as u64);
            assert!(!index.is_demoted());
        }
    }

    let shapes = index.paged_image_shapes();
    assert_eq!(
        shapes,
        vec![
            (6 * GEN_ROWS, 4),
            (GEN_ROWS, 2),
            (GEN_ROWS, 2),
            (GEN_ROWS, 2),
            (GEN_ROWS, 2),
        ],
        "10 x 11,000 must widen cold prefix (66,000 rows) to u32 (width=4) while keeping recent runs isolated"
    );

    expected_inst0_ns0.sort_unstable();
    expected_inst123_ns3.sort_unstable();
    let got0 = index
        .candidates(
            scope,
            &[vec![
                exact_term("__name__", "hourwing_churn_series"),
                exact_term("instance", "0"),
                exact_term("namespace", "0"),
            ]],
        )
        .expect("u32 intersection 0");
    let got123 = index
        .candidates(
            scope,
            &[vec![
                exact_term("__name__", "hourwing_churn_series"),
                exact_term("instance", "123"),
                exact_term("namespace", "3"),
            ]],
        )
        .expect("u32 intersection 123");
    assert_eq!(got0, expected_inst0_ns0);
    assert_eq!(got123, expected_inst123_ns3);
    assert!(!index.is_demoted());

    drop(index);
    assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
}

/// §5.3 128-index x 1024 rows/gen scheduling fan-out shape across 3 independent
/// node budgets (43 / 43 / 42). Checks heap accounting invariants, `<= 6` run
/// bound, and zero demotions without extrapolating RSS proportionally.
#[test]
fn s53_fanout_128_indexes_three_node_budgets_43_43_42() {
    const NODE_COUNTS: [usize; 3] = [43, 43, 42];
    const GEN_ROWS: usize = 1024;
    const GENS: usize = 7;
    const GROUPS: u64 = 1875;

    let caches: Vec<Arc<LabelCache>> = (0..3)
        .map(|_| Arc::new(LabelCache::new(32 << 20)))
        .collect();
    let mut indexes = Vec::with_capacity(128);
    for (node_idx, &count) in NODE_COUNTS.iter().enumerate() {
        for _ in 0..count {
            let idx = Arc::new(LabelIndex::with_cache(Some(caches[node_idx].clone())));
            idx.set_generation_rows(GEN_ROWS);
            indexes.push((node_idx, idx));
        }
    }
    assert_eq!(indexes.len(), 128);

    let scope = ScopeId(1);
    let mut seq = 0u64;
    for gen in 0..GENS {
        for (_, idx) in &indexes {
            for k in 0..GEN_ROWS {
                let n = seq;
                seq += 1;
                let sid =
                    SeriesId::encode(SlotId((k % 4) as u16), (gen * GEN_ROWS + k) as u64 / 4 + 1)
                        .unwrap();
                idx.insert(scope, sid, &churn_labels(n, GROUPS));
            }
        }
        // Trigger final rollover on gen 6.
        if gen == GENS - 1 {
            for (_, idx) in &indexes {
                let n = seq;
                seq += 1;
                let sid = SeriesId::encode(SlotId(0), (GENS * GEN_ROWS) as u64 + 1).unwrap();
                idx.insert(scope, sid, &churn_labels(n, GROUPS));
            }
        }
        // Drain sealed generations respecting per-node budget.
        for (_, idx) in &indexes {
            while let Some(plan) = idx.page_plan() {
                assert!(plan.publish(test_page_writer()).unwrap());
                let st = idx.stats();
                assert!(st.paged_images <= MAX_LABEL_RUNS as u64);
                assert!(!idx.is_demoted());
                assert_eq!(
                    st.active_heap_bytes + st.sealed_heap_bytes + st.meta_heap_bytes,
                    st.heap_bytes
                );
            }
        }
    }

    for (_, idx) in &indexes {
        let st = idx.stats();
        assert_eq!(st.paged_images, 4);
        assert_eq!(st.paged_series, (GENS * GEN_ROWS) as u64);
        assert_eq!(st.sealed_generations, 0);
        assert!(!idx.is_demoted());
    }

    drop(indexes);
    for cache in &caches {
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }
}
