// SPDX-License-Identifier: Apache-2.0
//! Compare one bounded ID scan with the generation ledger and full selection
//! on the same reopened directory. No second store or accumulated page list.

use super::{
    generate, paged_history, write_and_reopen, EntityQuery, Expected, Lookup, ReadWatermark,
    SeriesId, TimeRange, END_MS, GENERATION_MS, HTTP, OWNER, QUERY_BUDGET, REPLICAS, REUSED,
    SCRAPES, SWITCH, TABLET, TARGET,
};
use hourwing_tablet_contract::series::entity::EntityBitmap;
use hourwing_tablet_contract::ReplicaSeriesDirectory;
use std::mem::size_of;
use std::sync::Arc;

const PAGE_IDS: usize = 3;
const MAX_SCAN: usize = 16;

#[test]
#[ignore = "manual E1 bitmap paging replay, run alone with 1 GiB free"]
fn e1_bitmap_pages_157500() {
    const DEPLOYMENTS: usize = 50;
    let pods = generate(DEPLOYMENTS, 150);
    assert_eq!(pods.len(), 30_000);
    let root = tempfile::tempdir().unwrap();
    let (pool, watermark, ledger) = write_and_reopen(root.path(), &pods, DEPLOYMENTS);
    assert_eq!((ledger.len(), ledger.len() * SCRAPES), (157_500, 472_500));
    let history = paged_history(&pods, DEPLOYMENTS);
    let (fence, _, directory, _) = pool.primary_resolve_snapshot(TABLET).unwrap();
    assert_eq!(
        watermark,
        ReadWatermark::new(fence.installed_epoch, fence.committed_seq)
    );
    eprintln!("E1 pages {watermark:?} query_budget_bytes={QUERY_BUDGET} max_scan={MAX_SCAN}");

    let check = |lookup: Lookup<'_>, window: TimeRange| {
        let entity = lookup.entity();
        let bitmap = pool
            .open_selected_read_view(TABLET, OWNER.scope, watermark, &[window])
            .unwrap()
            .entity_bitmap(&history, entity, QUERY_BUDGET)
            .unwrap_or_else(|e| {
                panic!("E1 bitmap {entity:?} {window:?} budget={QUERY_BUDGET} error={e:?}")
            });
        let candidates = Expected::from_ledger(&ledger, lookup, window).candidates;
        assert!(
            bitmap.ids().eq(candidates.keys().copied()),
            "{entity:?} {window:?}"
        );

        let query = EntityQuery {
            entity,
            metric: HTTP,
            labels: &[],
            max_bytes: QUERY_BUDGET,
        };
        let http = candidates
            .keys()
            .map(|&id| (ledger[&id].metric() == HTTP).then_some(id));
        let dense = check_pages(&bitmap, &directory, watermark, window, query, http);

        // The instance moves from checkout to svc-010. Match the deployment
        // name in the ledger independently of the UID resolved by the bitmap.
        let targets = |service: &str| {
            let query = EntityQuery {
                metric: TARGET,
                labels: &[("instance", REUSED), ("service_name", service)],
                ..query
            };
            let expected = candidates.iter().map(|(&id, (path, _))| {
                let series = ledger[&id];
                (series.metric() == TARGET
                    && path.instance == REUSED
                    && series.pod.deployment == service)
                    .then_some(id)
            });
            check_pages(&bitmap, &directory, watermark, window, query, expected)
        };
        (dense, targets("checkout"), targets("svc-010"))
    };

    let all = TimeRange::half_open(pods[0].placement().from_ms, END_MS).unwrap();
    let last_12m = TimeRange::half_open(SWITCH - GENERATION_MS, END_MS).unwrap();
    for pod in pods[..DEPLOYMENTS * REPLICAS].iter().step_by(REPLICAS) {
        let deployment = Lookup::Deployment(pod);
        let old = usize::from(pod.deployment == "checkout");
        let new = usize::from(pod.deployment == "svc-010");
        assert_eq!(check(deployment, all), (1_800, old, new));
        assert_eq!(check(deployment, last_12m), (24, old, new));
    }
    let ip = Lookup::ReusedAddress;
    let instant = |ts| TimeRange::inclusive(ts, ts).unwrap();
    assert_eq!(check(ip, last_12m), (6, 1, 1));
    // ID eligibility follows ownership even between scrapes.
    assert_eq!(check(ip, instant(SWITCH - 1)), (3, 1, 0));
    assert_eq!(check(ip, instant(SWITCH)), (3, 0, 1));
    assert_eq!(check(ip, instant(END_MS)), (0, 0, 0));
}

fn check_pages(
    bitmap: &EntityBitmap<'_>,
    directory: &Arc<ReplicaSeriesDirectory>,
    watermark: ReadWatermark,
    window: TimeRange,
    query: EntityQuery<'_>,
    mut expected: impl ExactSizeIterator<Item = Option<SeriesId>>,
) -> usize {
    // The ledger and full reference result belong to the test. The paged
    // read charges the bitmap and one buffer each for IDs and windows.
    let candidates = expected.len();
    let retained = bitmap.retained_bytes();
    let windows = bitmap.max_windows() * size_of::<TimeRange>();
    let full_bytes = bitmap.read_bytes();
    assert_eq!(
        full_bytes,
        retained + windows + candidates * size_of::<SeriesId>()
    );
    assert!(
        full_bytes <= QUERY_BUDGET,
        "{query:?} {window:?} full_bytes={full_bytes}"
    );
    let full = bitmap
        .select_ids(directory, OWNER.scope, watermark, window, query)
        .unwrap_or_else(|e| panic!("E1 full {query:?} {window:?} error={e:?}"));

    let mut page = Vec::with_capacity(PAGE_IDS);
    let capacity = page.capacity();
    assert_eq!(capacity, PAGE_IDS);
    let buffer = capacity * size_of::<SeriesId>();
    let charge = bitmap.page_read_bytes(capacity);
    assert_eq!(charge, retained + windows + buffer);
    assert!(
        charge <= QUERY_BUDGET,
        "{query:?} {window:?} charge={charge}"
    );
    let filter = EntityQuery {
        max_bytes: charge,
        ..query
    };
    let mut next = bitmap
        .select_id_pages(directory, OWNER.scope, watermark, window, filter, MAX_SCAN)
        .unwrap_or_else(|e| panic!("E1 pages {filter:?} {window:?} error={e:?}"));
    let (mut pages, mut empty, mut scanned, mut matched) = (0usize, 0, 0, 0);
    let mut max_len = 0;
    loop {
        let n = next(&mut page)
            .unwrap_or_else(|e| panic!("E1 {filter:?} {window:?} pages={pages} error={e:?}"));
        assert_eq!(page.capacity(), capacity);
        assert!(page.len() <= n && n <= MAX_SCAN);
        if n == 0 {
            break;
        }
        pages += 1;
        empty += usize::from(page.is_empty());
        max_len = max_len.max(page.len());
        scanned += n;
        assert!(
            scanned <= candidates,
            "{filter:?} {window:?} scanned={scanned}"
        );
        assert!(page.len() == capacity || n == MAX_SCAN || scanned == candidates);
        // A miss still consumes one ledger entry. Compare in order across
        // page boundaries, including positive scans that returned no IDs.
        assert!(
            page.iter().copied().eq(expected.by_ref().take(n).flatten()),
            "ledger {filter:?} {window:?} page={pages} scanned={scanned} ids={page:?}"
        );
        let end = matched + page.len();
        assert_eq!(
            full.get(matched..end),
            Some(page.as_slice()),
            "full {filter:?} {window:?} page={pages}"
        );
        matched = end;
    }
    assert_eq!(scanned, candidates, "{filter:?} {window:?}");
    assert_eq!(matched, full.len(), "{filter:?} {window:?}");
    eprintln!(
        "E1 {filter:?} {window:?} pages={pages} empty_pages={empty} scanned={scanned} ids={matched} \
         max_page_len={max_len} max_page_capacity_ids={capacity} bitmap_retained_bytes={retained} \
         id_buffer_bytes={buffer} window_buffer_bytes={windows} \
         page_read_bytes_including_retained={charge} full_read_bytes_including_retained={full_bytes}"
    );
    matched
}
