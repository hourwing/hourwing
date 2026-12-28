// SPDX-License-Identifier: Apache-2.0
//! Reconcile E1 against one real, reopened tablet. This checks original floats
//! at scrape instants, without a rate calculation, interpolation or timing.
//!
//! Run the ignored case alone with --ignored --exact and --test-threads=1.
//! Reserve 1 GiB free for one disposable store (512 MiB logical file checks,
//! allowing headroom for publication). No concurrent copies. At most 450
//! batches, one L0 checkpoint and one reopen. History and each query have
//! separate limits. The storage directory, 16 MiB page cache, fixture inputs,
//! expected rows, grants and allocator overhead are outside those charges.

#[path = "entity_e1/bitmap_pages.rs"]
mod bitmap_pages;
#[path = "entity_e1/fixture.rs"]
mod fixture;

use fixture::{
    generate, write_and_reopen, Ledger, Pod, Pool, Series, END_MS, GENERATION_MS, HTTP, OWNER,
    POD_INFO, REPLICAS, REUSED, RS_OWNER, SCRAPES, STEP_MS, TABLET, TARGET,
};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{Entity, EntityHistory, EntityQuery, PodPlacement};
use hourwing_tablet_contract::{ReadWatermark, SampleValue, SeriesId, TimeRange, TimedSample};
use hourwing_tablet_store::store_pool::SelectedReadView;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;

const PAGE_BYTES: usize = 4096;
const HISTORY_BUDGET: usize = 16 << 20;
const QUERY_BUDGET: usize = 1 << 20;
const SWITCH: i64 = END_MS - GENERATION_MS;

#[test]
fn e1_committed_smoke() {
    // Smallest deployment set retaining svc-010, plus a generation before the window.
    reconcile(14, 3, 882, 2_646);
}

#[test]
#[ignore = "manual E1 disk replay, run alone with 1 GiB free"]
fn e1_committed_157500() {
    reconcile(50, 150, 157_500, 472_500);
}

fn reconcile(deployments: usize, generations: usize, series: usize, samples: usize) {
    let pods = generate(deployments, generations);
    assert_eq!(pods.len(), deployments * generations * REPLICAS);
    let reuse: Vec<_> = pods
        .iter()
        .filter(|p| p.placement().instance == REUSED)
        .collect();
    assert_eq!(reuse.len(), 2);
    assert_eq!(reuse[0].deployment, "checkout");
    assert_eq!(reuse[1].deployment, "svc-010");
    assert_eq!(reuse[0].placement().from_ms, SWITCH - GENERATION_MS);
    assert_eq!(reuse[0].placement().until_ms, Some(SWITCH));
    assert_eq!(reuse[1].placement().from_ms, SWITCH);
    assert_eq!(reuse[1].placement().until_ms, Some(END_MS));
    if generations == 150 {
        assert_eq!(reuse[0].placement().pod, "checkout-0094a1b2-r08x0");
        assert_eq!(reuse[0].node, "k8s-node-04");
        assert_eq!(reuse[1].placement().pod, "svc-010-0095a1b2-r09x3");
        assert_eq!(reuse[1].node, "k8s-node-02");
    }
    eprintln!(
        "E1 deployments={deployments} generations={generations} replicas={REPLICAS} pods={} \
         generation_ms={GENERATION_MS} step_ms={STEP_MS} last_12m=[{}, {END_MS})",
        pods.len(),
        END_MS - 720_000,
    );
    eprintln!(
        "E1 {REUSED} old={:?} new={:?}",
        reuse[0].placement(),
        reuse[1].placement()
    );
    let root = tempfile::tempdir().unwrap();
    let (pool, watermark, ledger) = write_and_reopen(root.path(), &pods, deployments);
    assert_eq!(ledger.len(), series);
    assert_eq!(ledger.len() * SCRAPES, samples);

    let history = paged_history(&pods, deployments);
    let read = Snapshot {
        pool: &pool,
        watermark,
        history: &history,
        ledger: &ledger,
        nodes: pods.iter().map(|p| p.placement().node_uid).collect(),
    };
    let all = TimeRange::half_open(pods[0].placement().from_ms, END_MS).unwrap();
    let last_12m = TimeRange::half_open(END_MS - 720_000, END_MS).unwrap();
    let instant = |ts| TimeRange::inclusive(ts, ts).unwrap();
    for d in 0..deployments {
        let lookup = Lookup::Deployment(&pods[d * REPLICAS]);
        let http_ids = generations * REPLICAS * 3;
        assert_eq!(read.check(lookup, all), (http_ids, http_ids * SCRAPES));
        assert_eq!(read.check(lookup, last_12m), (24, 72));
        if matches!(d, 0..=2 | 13) {
            assert_eq!(read.check(lookup, instant(SWITCH - 1)), (12, 0));
            assert_eq!(read.check(lookup, instant(SWITCH)), (12, 12));
        }
    }
    let ip = Lookup::ReusedAddress;
    assert_eq!(read.check(ip, last_12m), (6, 18));
    assert_eq!(read.check(ip, instant(SWITCH - STEP_MS)), (3, 3));
    assert_eq!(read.check(ip, instant(SWITCH - 1)), (3, 0));
    assert_eq!(read.check(ip, instant(SWITCH)), (3, 3));
    assert_eq!(read.check(ip, instant(END_MS)), (0, 0));
    eprintln!(
        "E1 reconciled full history and last 12m for {deployments} deployment UIDs, \
         including per-scrape HTTP node counts and sums. Reused endpoint switch_ms={SWITCH}"
    );
}

fn paged_history(pods: &[Pod], deployments: usize) -> EntityHistory {
    let paths: Vec<_> = pods.iter().map(Pod::placement).collect();
    let batches: Vec<_> = paths.chunks(deployments * REPLICAS).collect();
    let history = EntityHistory::build_paged(OWNER, &batches, PAGE_BYTES, HISTORY_BUDGET).unwrap();
    let s = history.page_stats().expect("paged E1 history");
    eprintln!("E1 history_budget_bytes={HISTORY_BUDGET} history={s:?}");
    eprintln!(
        "E1 borrowed_text_bytes counts repeated input references. External inputs, storage \
         caches, grants, test buffers and allocator overhead are excluded. Charges are not RSS."
    );
    assert_eq!(s.input_words, 1 + 6 * pods.len());
    assert_eq!(s.page_bytes, PAGE_BYTES);
    assert!(s.string_pages > 1 && s.reference_pages > 1);
    assert_eq!(s.text_bytes + s.tail_bytes, s.string_pages * PAGE_BYTES);
    assert!(s.page_capacity_bytes >= s.string_pages * PAGE_BYTES);
    let dictionary =
        size_of::<EntityHistory>() + s.page_capacity_bytes + s.page_table_bytes + s.offset_bytes;
    let index = s.path_bytes + s.entry_bytes + s.page_max_bytes;
    assert_eq!(s.retained_bytes, dictionary + index);
    assert_eq!(s.build_peak_bytes, dictionary + index.max(s.sort_bytes));
    assert!(s.build_peak_bytes <= HISTORY_BUDGET);
    history
}

#[derive(Clone, Copy)]
enum Lookup<'a> {
    Deployment(&'a Pod),
    ReusedAddress,
}

impl<'a> Lookup<'a> {
    fn entity(self) -> Entity<&'a str> {
        match self {
            Self::Deployment(p) => Entity::Deployment(p.placement().deployment_uid),
            Self::ReusedAddress => Entity::Instance(REUSED),
        }
    }

    // Independent of the UID sent to the reader. E1 owner rows have no Pod
    // alias and kube_pod_info carries a bare pod_ip, not an instance endpoint.
    fn includes(self, series: Series<'_>) -> bool {
        match self {
            Self::Deployment(p) => {
                series.pod.deployment == p.deployment && series.metric() != RS_OWNER
            }
            Self::ReusedAddress => {
                series.pod.placement().instance == REUSED
                    && matches!(series.metric(), HTTP | TARGET)
            }
        }
    }
}

type NodeTotals<'a> = BTreeMap<(i64, &'a str), (usize, f64)>;

struct Expected<'a> {
    candidates: BTreeMap<SeriesId, (PodPlacement<'a>, TimeRange)>,
    points: BTreeMap<(SeriesId, i64), (&'static str, TimedSample)>,
    groups: NodeTotals<'a>,
    http_ids: usize,
    http_points: usize,
}

impl<'a> Expected<'a> {
    // The only data source is the generation ledger. At the last millisecond
    // before a rollout there is an owner but no scrape.
    fn from_ledger(ledger: &Ledger<'a>, lookup: Lookup<'_>, window: TimeRange) -> Self {
        let mut candidates = BTreeMap::new();
        let mut points = BTreeMap::new();
        let mut groups = NodeTotals::new();
        let mut http_ids = 0;
        let mut http_points = 0;
        for (&id, &series) in ledger {
            if !lookup.includes(series) {
                continue;
            }
            let path = series.pod.placement();
            let start = path.from_ms.max(window.min_ts);
            let end = (path.from_ms + GENERATION_MS - 1).min(window.max_ts);
            if end < start {
                continue;
            }
            candidates.insert(id, (path, TimeRange::inclusive(start, end).unwrap()));
            if series.metric() == HTTP {
                http_ids += 1;
            }
            for step in 0..SCRAPES {
                let row = series.sample(id, step);
                let ts = row.timestamp_ms;
                if !(start..=end).contains(&ts) {
                    continue;
                }
                if series.metric() == HTTP {
                    http_points += 1;
                    let SampleValue::Float(value) = &row.value else {
                        panic!("E1 counter must be a float");
                    };
                    let group = groups.entry((ts, path.node_uid)).or_default();
                    group.0 += 1;
                    group.1 += *value;
                }
                assert!(points.insert((id, ts), (series.metric(), row)).is_none());
            }
        }
        Self {
            candidates,
            points,
            groups,
            http_ids,
            http_points,
        }
    }
}

struct Snapshot<'a> {
    pool: &'a Pool,
    watermark: ReadWatermark,
    history: &'a EntityHistory,
    ledger: &'a Ledger<'a>,
    nodes: BTreeSet<&'a str>,
}

impl Snapshot<'_> {
    fn view(&self, window: TimeRange) -> SelectedReadView<RealFs> {
        self.pool
            .open_selected_read_view(TABLET, OWNER.scope, self.watermark, &[window])
            .unwrap()
    }

    fn check(&self, lookup: Lookup<'_>, window: TimeRange) -> (usize, usize) {
        let mut expected = Expected::from_ledger(self.ledger, lookup, window);
        self.check_bitmap(lookup, window, &mut expected);
        if let Entity::Deployment(uid) = lookup.entity() {
            self.check_groups(uid, window, expected.groups, expected.http_points);
        }
        (expected.http_ids, expected.http_points)
    }

    fn check_bitmap(&self, lookup: Lookup<'_>, window: TimeRange, expected: &mut Expected<'_>) {
        let entity = lookup.entity();
        let candidates = &expected.candidates;
        let points = &mut expected.points;
        let bitmap = self
            .view(window)
            .entity_bitmap(self.history, entity, QUERY_BUDGET)
            .unwrap();
        let mut ids = bitmap.ids();
        for (&id, &(path, span)) in candidates {
            assert_eq!(ids.next(), Some(id), "{entity:?} {window:?}");
            assert!(bitmap.contains(id));
            assert!(bitmap.windows(id).eq([span]), "{entity:?} {id:?}");
            for ts in [span.min_ts, span.max_ts] {
                assert_eq!(bitmap.placement_at(id, ts), Some(path), "{id:?} {ts}");
            }
            for ts in [span.min_ts - 1, span.max_ts + 1] {
                assert_eq!(bitmap.placement_at(id, ts), None, "{id:?} {ts}");
            }
        }
        assert_eq!(ids.next(), None, "{entity:?} {window:?}");
        assert_eq!(bitmap.max_windows(), usize::from(!candidates.is_empty()));
        let retained = bitmap.retained_bytes();
        let read = bitmap.read_bytes();
        assert_eq!(
            read,
            retained
                + candidates.len() * size_of::<SeriesId>()
                + bitmap.max_windows() * size_of::<TimeRange>()
        );
        assert!(read <= QUERY_BUDGET);
        for metric in [HTTP, POD_INFO, TARGET] {
            let query = EntityQuery {
                entity,
                metric,
                labels: &[],
                max_bytes: read,
            };
            self.view(window)
                .visit_entity_bitmap(&bitmap, query, |path, def, row| {
                    let id = def.series_id;
                    let key = (id, row.timestamp_ms);
                    let (expected_metric, expected) = points.remove(&key).unwrap_or_else(|| {
                        panic!("unexpected or duplicate {entity:?} {metric} {key:?}")
                    });
                    assert_eq!(metric, expected_metric);
                    assert_eq!(def.scope_id, OWNER.scope);
                    assert_eq!(path, candidates[&id].0);
                    assert_eq!(row, expected);
                    Ok(())
                })
                .unwrap();
        }
        assert!(
            points.is_empty(),
            "{entity:?} missing {:?}",
            points.keys().next()
        );
        let name = match lookup {
            Lookup::Deployment(p) => p.deployment.as_str(),
            Lookup::ReusedAddress => REUSED,
        };
        eprintln!(
            "E1 {name} {entity:?} {window:?} ids={} http_ids={} http_points={} \
             bitmap_retained_bytes={retained} bitmap_read_bytes_including_retained={read} \
             query_budget_bytes={QUERY_BUDGET}",
            candidates.len(),
            expected.http_ids,
            expected.http_points,
        );
    }

    fn check_groups(&self, uid: &str, window: TimeRange, totals: NodeTotals<'_>, samples: usize) {
        let query = EntityQuery {
            entity: Entity::Deployment(uid),
            metric: HTTP,
            labels: &[],
            max_bytes: QUERY_BUDGET,
        };
        let result = self
            .view(window)
            .confirmed_deployment_node_groups(
                self.history,
                query,
                OWNER,
                &self.nodes,
                samples.max(1),
                totals.len().max(1),
            )
            .unwrap();
        if totals.is_empty() {
            assert!(result.is_none(), "{uid} {window:?}");
            return;
        }
        let result = result.expect("missing committed E1 node groups");
        assert_eq!(result.owner, OWNER);
        assert_eq!(result.deployment_uid, uid);
        assert_eq!(result.metric, HTTP);
        assert_eq!(result.requested_window, window);
        assert_eq!(result.watermark, self.watermark);
        assert_eq!(result.groups.len(), totals.len());
        for (group, ((ts, node), (count, sum))) in result.groups.iter().zip(totals) {
            assert_eq!((group.timestamp_ms, group.node_uid), (ts, node), "{uid}");
            assert_eq!(
                (group.sample_count, group.sum),
                (count, sum),
                "{uid} {ts} {node}"
            );
        }
    }
}
