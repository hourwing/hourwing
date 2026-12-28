// SPDX-License-Identifier: Apache-2.0
//! Drop all publication state, then compare real object reads to the
//! reopened pool's full committed view, without using its entity filters.

#[path = "metrics/estimate.rs"]
mod estimate;
#[path = "metrics/segments.rs"]
mod segments;

use super::*;
use hourwing_tablet_contract::CommittedReadView;
use hourwing_tablet_store::{
    l1_part::cold::ArchiveBudget,
    store_pool::cold_index::{
        receipts::{batch::BatchReceiptLimits, ObjectReads, ReceiptSource},
        window::{
            batch::ColdBatchLimits,
            entity::metrics::{
                ColdPodMetricSamples, ColdPodMetrics, ColdPodMetricsBudget, ColdPodMetricsRead,
                ColdPodMetricsRequest,
            },
        },
    },
};
use std::mem::size_of;

const BUDGET: ColdPodMetricsBudget = ColdPodMetricsBudget {
    build: BUILD,
    receipts: BatchReceiptLimits {
        batch: ColdBatchLimits {
            max_series: 4,
            query: QUERY,
            window: LIMITS,
        },
        total: ColdQueryBudget {
            max_examined_parts: 256,
            max_index_blocks: 256,
            max_candidates: 128,
        },
        max_snapshot_parts: 64,
        recovery: ArchiveBudget {
            parts: 8,
            bytes: 1 << 20,
        },
    },
    objects: ArchiveBudget {
        parts: 16,
        bytes: 2 << 20,
    },
};

fn history() -> EntityHistory {
    EntityHistory::build(OWNER, &[NEW, OLD], BUILD.max_entity_bytes).unwrap()
}

fn window(path: PodPlacement<'_>) -> L1Window {
    L1Window {
        tablet_id: TABLET,
        scope_id: OWNER.scope,
        watermark: ReadWatermark::new(EPOCH, TabletSeq(4)),
        range: TimeRange::half_open(path.from_ms, path.until_ms.unwrap()).unwrap(),
    }
}

fn request(path: PodPlacement<'static>) -> ColdPodMetricsRequest<'static> {
    ColdPodMetricsRequest {
        window: window(path),
        owner: OWNER,
        pod_uid: path.pod_uid,
        metrics: &["requests_total", "requests"],
    }
}

fn policy(path: PodPlacement<'static>) -> [ColdPodRequest<'static>; 2] {
    // The authority supplies names in a different order, with no physical IDs.
    ["requests", "requests_total"].map(|metric| ColdPodRequest {
        owner: OWNER,
        pod_uid: path.pod_uid,
        window: window(path),
        metric,
    })
}

type Hook = Box<dyn FnOnce(&mut Pool) + Send>;

#[derive(Default)]
struct Calls {
    gets: Vec<(String, usize)>,
    after: Option<(usize, Hook)>,
}

struct Metered {
    objects: DirectoryObjects,
    pool: Weak<Mutex<Pool>>,
    calls: Arc<Mutex<Calls>>,
}

impl PartObjects for Metered {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected publication after restart")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let pool = self.pool.upgrade().unwrap();
        assert!(pool.try_lock().is_some(), "GET under the pool lock");
        let mut calls = self.calls.lock();
        calls.gets.push((part.object_name(), dst.len()));
        self.objects.get(part, dst)?;
        if calls
            .after
            .as_ref()
            .is_some_and(|(n, _)| *n == calls.gets.len())
        {
            let (_, change) = calls.after.take().unwrap();
            drop(calls);
            change(&mut pool.try_lock().unwrap());
        }
        Ok(())
    }
}

fn restore(root: &TempDir) -> Pool {
    Pool::open(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

struct Restart {
    pool: Arc<Mutex<Pool>>,
    tier: ColdTier<Metered>,
    root: TempDir,
    projection: TempDir,
    objects: TempDir,
    expected: [(String, usize); 4],
    calls: Arc<Mutex<Calls>>,
}

impl Restart {
    fn new() -> Self {
        Self::from_store(Store::new())
    }

    fn from_store(published: Store) -> Self {
        let (root, objects, expected) = {
            let store = published;
            let expected = [1, 2, 3, 4].map(|seq| {
                let receipt = &store.receipts[&store.part(seq)];
                (receipt.object_name(), receipt.bytes())
            });
            (store.root, store.objects, expected)
        };
        // Only directories and the test oracle's names and lengths survived.
        let pool = Arc::new(Mutex::new(restore(&root)));
        assert_eq!(pool.lock().l1_parts(TABLET).unwrap().len(), 4);
        assert!(pool.lock().l0_parts(TABLET).unwrap().is_empty());
        assert_eq!(pool.lock().maintenance_backlog().0, 0);
        let calls = Arc::new(Mutex::new(Calls::default()));
        let backend = Metered {
            objects: DirectoryObjects::open(objects.path()).unwrap(),
            pool: Arc::downgrade(&pool),
            calls: calls.clone(),
        };
        Self {
            pool,
            tier: ColdTier::start_with_cache_stats(backend, LIMITS.max_part_bytes, 0).unwrap(),
            root,
            projection: tempdir().unwrap(),
            objects,
            expected,
            calls,
        }
    }

    fn read<'a>(
        &mut self,
        plan: ColdPodMetricsRead<'a>,
    ) -> Result<ColdPodMetrics<'a>, ColdPodError> {
        plan.read(
            &self.pool,
            ReceiptSource {
                local_root: self.projection.path(),
                tier: &mut self.tier,
            },
        )
    }

    fn query<'a>(
        &mut self,
        history: &'a EntityHistory,
        policy: &[ColdPodRequest<'_>],
        request: ColdPodMetricsRequest<'a>,
        budget: ColdPodMetricsBudget,
    ) -> Result<ColdPodMetrics<'a>, ColdPodError> {
        let plan = ColdPodMetricsRead::prepare(&self.pool, history, policy, request, budget)?;
        self.read(plan)
    }

    fn expect_gets(&self, seqs: &[usize]) {
        let expected: Vec<_> = seqs
            .iter()
            .map(|&seq| self.expected[seq - 1].clone())
            .collect();
        assert_eq!(std::mem::take(&mut self.calls.lock().gets), expected);
    }

    fn compare<'a>(
        &mut self,
        history: &'a EntityHistory,
        path: PodPlacement<'static>,
        range: TimeRange,
        seqs: &[usize],
        budget: ColdPodMetricsBudget,
    ) -> ColdPodMetrics<'a> {
        let mut req = request(path);
        req.window.range = range;
        let cut = req.window.watermark;
        let view = self
            .pool
            .lock()
            .open_read_view(TABLET, OWNER.scope, cut)
            .unwrap();
        assert_eq!(view.watermark(), cut);
        let before = self.tier.cache_stats().unwrap();
        let out = self.query(history, &policy(path), req, budget).unwrap();
        let after = self.tier.cache_stats().unwrap();
        assert_eq!(out.owner, path.owner);
        assert_eq!(out.pod_uid, path.pod_uid);
        assert_eq!(out.covered_l1.tablet_id, TABLET);
        assert_eq!(out.covered_l1.scope_id, OWNER.scope);
        assert_eq!(out.covered_l1.range, range);
        assert_eq!(out.covered_l1.watermark, cut);
        assert_eq!(out.metrics.len(), 2);
        for ((name, id), row) in [("requests_total", SIMILAR), ("requests", SHARED)]
            .into_iter()
            .zip(&out.metrics)
        {
            // Exhaustive by design. No other labels or exemplar payload.
            let ColdPodMetricSamples {
                metric,
                series_id,
                samples,
            } = row;
            assert_eq!((*metric, *series_id), (name, id));
            assert_eq!(*samples, view.query_series_samples(id, range).unwrap());
        }
        self.expect_gets(&seqs.repeat(2));
        let reads = ObjectReads {
            gets: seqs.len() as u64,
            bytes: seqs
                .iter()
                .map(|&seq| self.expected[seq - 1].1 as u64)
                .sum(),
        };
        assert_eq!(out.recovery, reads);
        assert_eq!(out.query, reads);
        assert_eq!(after.object_gets - before.object_gets, reads.gets);
        assert_eq!(after.fetched_bytes - before.fetched_bytes, reads.bytes);
        assert_eq!(self.tier.cached_bytes(), 0);
        assert_eq!(out.access.local_parts, 0);
        assert_eq!(out.access.touched_parts, seqs.len());
        assert_eq!(out.access.archive_bindings, seqs.len());
        assert_eq!(out.access.archived_parts, seqs.len());
        assert_eq!(out.access.backfill_bytes, reads.bytes as usize);
        out
    }
}

#[test]
fn shared_part_is_fetched_once_per_phase_and_address_reuse_stays_disjoint() {
    let mut store = Restart::new();
    let history = history();
    let old = store.compare(&history, OLD, window(OLD).range, &[1, 2], BUDGET);
    // Both definitions have samples in part 1. Part 2 adds a late point
    // and overwrites the point at 19 in just the second requested metric.
    assert_eq!(old.work.candidates, 3 * old.work.selections);
    assert_eq!(old.metrics[0].samples.len(), 1);
    assert_eq!(old.metrics[0].samples[0].timestamp_ms, 11);
    assert_eq!(old.metrics[1].samples.len(), 3);
    let last = &old.metrics[1].samples[2];
    assert_eq!(last.timestamp_ms, 19);
    assert_eq!(last.origin.tablet_seq, 2);
    assert_eq!(last.value, SampleValue::Float(1219.0));

    let new = store.compare(&history, NEW, window(NEW).range, &[1, 3], BUDGET);
    assert!(new.metrics[0].samples.is_empty());
    assert_eq!(new.metrics[1].samples[0].timestamp_ms, 20);
    assert_eq!(new.metrics[1].series_id, old.metrics[1].series_id);
    let range = TimeRange::inclusive(12, 13).unwrap();
    let view = store
        .pool
        .lock()
        .open_read_view(TABLET, OWNER.scope, window(OLD).watermark)
        .unwrap();
    assert_eq!(
        view.query_series_samples(DIFFERENT_POD, range)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(view.query_series_exemplars(SHARED, range).unwrap().len(), 1);
    let empty = store.compare(&history, OLD, range, &[1], BUDGET);
    assert!(empty.metrics.iter().all(|row| row.samples.is_empty()));
}

#[test]
fn one_missing_or_inexact_grant_rejects_every_metric_before_get() {
    let mut store = Restart::new();
    let history = history();
    let req = request(OLD);
    // Omit even an authorized-but-empty definition from the policy.
    let mut empty = request(NEW);
    empty.window.range = TimeRange::inclusive(20, 20).unwrap();
    assert_eq!(
        store
            .query(&history, &policy(NEW)[..1], empty, BUDGET)
            .unwrap_err(),
        ColdPodError::Entity(EntityError::ScopeMismatch)
    );
    for case in 0..10 {
        let mut grants = policy(OLD);
        let second = &mut grants[0];
        match case {
            0 => second.pod_uid = NEW.pod_uid,
            1 => second.owner.namespace = "staging",
            2 => second.owner.cluster = None,
            3 => second.owner.scope = OTHER,
            4 => second.window.scope_id = OTHER,
            5 => second.window.tablet_id = TabletId(2),
            6 => second.window.watermark.epoch = Epoch(2),
            7 => second.window.watermark.committed_seq = TabletSeq(3),
            8 => second.window.range = TimeRange::inclusive(10, 18).unwrap(),
            _ => second.metric = "requests.*",
        }
        assert_eq!(
            store.query(&history, &grants, req, BUDGET).unwrap_err(),
            ColdPodError::Entity(EntityError::ScopeMismatch),
            "case {case}"
        );
    }
    let [a, b] = policy(OLD);
    assert!(store.query(&history, &[a, b, a], req, BUDGET).is_err());
    for names in [&[][..], &["", "requests"], &["requests", "requests"]] {
        let invalid = ColdPodMetricsRequest {
            metrics: names,
            ..req
        };
        assert!(store.query(&history, &[a, b], invalid, BUDGET).is_err());
    }
    store.expect_gets(&[]);
}

#[test]
fn policy_cannot_create_a_binding_or_join_two_pod_paths() {
    let mut store = Restart::new();
    let history = history();
    for uid in [OLD.instance, OLD.pod, "unknown", NEW.pod_uid] {
        let mut req = request(OLD);
        req.pod_uid = uid;
        let grants = policy(OLD).map(|g| ColdPodRequest { pod_uid: uid, ..g });
        assert_eq!(
            store.query(&history, &grants, req, BUDGET).unwrap_err(),
            ColdPodError::UnknownBinding
        );
    }
    for (metric, error) in [
        ("cpu", ColdPodError::MultipleSeries),
        ("requests.*", ColdPodError::UnknownBinding),
        ("later", ColdPodError::UnknownBinding),
    ] {
        let names = ["requests_total", metric];
        let req = ColdPodMetricsRequest {
            metrics: &names,
            ..request(OLD)
        };
        let mut grants = policy(OLD);
        grants[0].metric = metric;
        assert_eq!(
            store.query(&history, &grants, req, BUDGET).unwrap_err(),
            error
        );
    }
    let mut both = request(OLD);
    both.window.range = TimeRange::inclusive(19, 20).unwrap();
    let grants = policy(OLD).map(|g| ColdPodRequest {
        window: both.window,
        ..g
    });
    assert_eq!(
        store.query(&history, &grants, both, BUDGET).unwrap_err(),
        ColdPodError::UnknownBinding
    );
    let split = [
        PodPlacement {
            until_ms: Some(15),
            ..OLD
        },
        PodPlacement {
            node_uid: "moved",
            from_ms: 15,
            ..OLD
        },
    ];
    let split = EntityHistory::build(OWNER, &split, BUILD.max_entity_bytes).unwrap();
    assert_eq!(
        store
            .query(&split, &policy(OLD), request(OLD), BUDGET)
            .unwrap_err(),
        ColdPodError::MultipleIntervals
    );
    store.expect_gets(&[]);
}

#[test]
fn a_visible_metric_with_a_conflicting_upstream_uid_denies_the_batch() {
    let mut store = Restart::new();
    let history = history();
    let seq = TabletSeq(5);
    let origin = OriginSeq::new(EPOCH, seq, 0);
    let mut def = definition(OWNER.scope, LATER, origin);
    def.canonical_labels.extend([
        CanonicalLabel::new("pod_uid", OLD.pod_uid).unwrap(),
        CanonicalLabel::new("node_uid", NEW.node_uid).unwrap(),
    ]);
    def.canonical_labels.sort_unstable();
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id: OWNER.scope,
        sub_batch_id: SubBatchId(seq.0.into()),
        payload_sha256: [5; 32],
        inline_series_defs: vec![def],
        samples: vec![TimedSample {
            series_id: LATER,
            timestamp_ms: 11,
            start_timestamp_ms: 0,
            origin,
            value: SampleValue::Float(1.0),
        }],
        exemplars: Vec::new(),
        piggybacked_committed_seq: seq,
    };
    let ack = store
        .pool
        .lock()
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame],
        });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    let mut req = request(OLD);
    req.metrics = &["requests", "later"];
    req.window.watermark.committed_seq = seq;
    let mut grants = policy(OLD);
    grants[1].metric = "later";
    for grant in &mut grants {
        grant.window = req.window;
    }
    assert_eq!(
        store.query(&history, &grants, req, BUDGET).unwrap_err(),
        ColdPodError::Entity(EntityError::AmbiguousHistory)
    );
    store.expect_gets(&[]);
}

#[test]
fn a_reopen_or_an_uncommitted_directory_fork_invalidates_the_whole_plan() {
    let mut store = Restart::new();
    let history = history();
    let req = request(OLD);
    let plan =
        ColdPodMetricsRead::prepare(&store.pool, &history, &policy(OLD), req, BUDGET).unwrap();
    let spare = tempdir().unwrap();
    {
        let mut pool = store.pool.lock();
        let original = pool.l1_parts(TABLET).unwrap();
        drop(std::mem::replace(&mut *pool, restore(&spare)));
        *pool = restore(&store.root);
        assert_eq!(pool.l1_parts(TABLET).unwrap(), original);
    }
    assert_eq!(store.read(plan).unwrap_err(), ColdPodError::StaleSnapshot);
    store.expect_gets(&[]);

    // A previously unknown definition arrives during the final reader GET.
    // Neither the L1 catalog nor the committed cut changes.
    store.calls.lock().after = Some((
        4,
        Box::new(|pool| {
            append(pool, OWNER.scope, &[LATER], &[(LATER, 11)], false);
        }),
    ));
    assert!(store.query(&history, &policy(OLD), req, BUDGET).is_err());
    store.expect_gets(&[1, 2, 1, 2]);
    assert_eq!(
        store
            .pool
            .lock()
            .tablet_fence_state(TABLET)
            .unwrap()
            .committed_seq,
        req.window.watermark.committed_seq
    );
    let names = ["requests", "later"];
    let mut grants = policy(OLD);
    grants[1].metric = "later";
    let later = ColdPodMetricsRequest {
        metrics: &names,
        ..req
    };
    assert_eq!(
        store.query(&history, &grants, later, BUDGET).unwrap_err(),
        ColdPodError::UnknownBinding
    );
    store.expect_gets(&[]);
}

#[test]
fn changed_cut_epoch_or_manifest_cannot_reuse_an_existing_metric_plan() {
    let mut store = Restart::new();
    let history = history();
    let mut req = request(OLD);
    let mut grants = policy(OLD);
    let plan = ColdPodMetricsRead::prepare(&store.pool, &history, &grants, req, BUDGET).unwrap();
    append(
        &mut store.pool.lock(),
        OWNER.scope,
        &[],
        &[(SIMILAR, 18)],
        true,
    );
    assert_eq!(store.read(plan).unwrap_err(), ColdPodError::StaleSnapshot);
    assert_eq!(
        store.query(&history, &grants, req, BUDGET).unwrap_err(),
        ColdPodError::StaleSnapshot
    );
    req.window.watermark.committed_seq = TabletSeq(5);
    for grant in &mut grants {
        grant.window.watermark = req.window.watermark;
    }
    let plan = ColdPodMetricsRead::prepare(&store.pool, &history, &grants, req, BUDGET).unwrap();
    let before = store.pool.lock().manifest_seq();
    store.pool.lock().sim_step_checkpoint_l0().unwrap();
    assert_ne!(store.pool.lock().manifest_seq(), before);
    assert_eq!(store.read(plan).unwrap_err(), ColdPodError::StaleSnapshot);
    store.expect_gets(&[]);

    // A fresh read at the later cut does not pull the new L0 point into L1.
    let only_sealed = store.query(&history, &grants, req, BUDGET).unwrap();
    assert_eq!(only_sealed.metrics[0].samples.len(), 1);
    assert_eq!(only_sealed.metrics[0].samples[0].timestamp_ms, 11);
    store.expect_gets(&[1, 2, 1, 2]);
    let plan = ColdPodMetricsRead::prepare(&store.pool, &history, &grants, req, BUDGET).unwrap();
    store
        .pool
        .lock()
        .promote_to_primary(TABLET, Epoch(2))
        .unwrap();
    assert_eq!(store.read(plan).unwrap_err(), ColdPodError::StaleSnapshot);
    store.expect_gets(&[]);
}

#[test]
fn corruption_in_either_phase_discards_the_batch_without_local_fallback() {
    let mut store = Restart::new();
    let history = history();
    let grants = policy(OLD);
    let req = request(OLD);
    let second = store.objects.path().join(&store.expected[1].0);
    let original = fs::read(&second).unwrap();
    let mut bad = original.clone();
    bad[0] ^= 1;
    fs::write(&second, &bad).unwrap();
    assert!(matches!(
        store.query(&history, &grants, req, BUDGET),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        )))
    ));
    store.expect_gets(&[1, 2]);
    assert_eq!(fs::read(&second).unwrap(), bad);

    fs::write(&second, &original).unwrap();
    // The recovery GET already returned good bytes. Damage the same object
    // just before readback and verify the first metric cannot escape alone.
    store.calls.lock().after = Some((2, Box::new(move |_| fs::write(second, bad).unwrap())));
    assert!(store.query(&history, &grants, req, BUDGET).is_err());
    store.expect_gets(&[1, 2, 1, 2]);
    let id = store.pool.lock().l1_parts(TABLET).unwrap()[1].part_id;
    let path = store.root.path().join(l1_part_filename(id));
    assert_eq!(fs::read(&path).unwrap(), original);
    fs::remove_file(path).unwrap();
    assert!(store.query(&history, &grants, req, BUDGET).is_err());
    store.expect_gets(&[]);
}

#[test]
fn a_projection_file_or_positive_cache_is_rejected_before_get() {
    let mut store = Restart::new();
    let history = history();
    let req = request(OLD);
    let grants = policy(OLD);
    fs::write(store.projection.path().join("unexpected"), b"local").unwrap();
    assert!(store.query(&history, &grants, req, BUDGET).is_err());
    store.projection = tempdir().unwrap();
    let backend = Metered {
        objects: DirectoryObjects::open(store.objects.path()).unwrap(),
        pool: Arc::downgrade(&store.pool),
        calls: store.calls.clone(),
    };
    store.tier = ColdTier::start_with_cache_stats(backend, LIMITS.max_part_bytes, 1 << 20).unwrap();
    assert!(store.query(&history, &grants, req, BUDGET).is_err());
    store.expect_gets(&[]);
}

#[test]
fn the_bitmap_is_shared_but_every_metric_lookup_must_fit_the_budget() {
    let mut store = Restart::new();
    let history = history();
    let req = request(OLD);
    let grants = policy(OLD);
    let view = store
        .pool
        .lock()
        .open_selected_read_view(
            TABLET,
            OWNER.scope,
            req.window.watermark,
            &[req.window.range],
        )
        .unwrap();
    let bitmap = view
        .entity_bitmap(&history, Entity::Pod(OLD.pod_uid), BUILD.max_entity_bytes)
        .unwrap();
    // Sufficient for one complete scan and both entries, short of the
    // second scan. No receipts or series IDs are passed to the product.
    let entry = size_of::<SeriesId>()
        + size_of::<(SeriesId, L1Window)>()
        + size_of::<ColdPodMetricSamples<'_>>();
    let mut budget = BUDGET;
    budget.build.max_entity_bytes = bitmap.read_bytes() + 2 * entry;
    drop(bitmap);
    drop(view);
    let one = ColdPodMetricsRequest {
        metrics: &["requests"],
        ..req
    };
    assert!(ColdPodMetricsRead::prepare(&store.pool, &history, &grants, one, budget).is_ok());
    assert_eq!(
        store.query(&history, &grants, req, budget).unwrap_err(),
        ColdPodError::Entity(EntityError::Budget)
    );
    store.expect_gets(&[]);
}

#[test]
fn aggregate_limits_charge_shared_references_and_both_uncached_phases() {
    let mut store = Restart::new();
    let history = history();
    let req = request(OLD);
    let grants = policy(OLD);
    let baseline = store.compare(&history, OLD, req.window.range, &[1, 2], BUDGET);
    let work = baseline.work;
    let mut exact = BUDGET;
    exact.receipts.total = ColdQueryBudget {
        max_examined_parts: work.examined_parts,
        max_index_blocks: work.index_blocks,
        max_candidates: work.candidates,
    };
    exact.receipts.max_snapshot_parts = work.snapshot_parts;
    exact.receipts.batch.max_series = 2;
    exact.receipts.batch.query.max_candidates = 3;
    exact.receipts.batch.window.max_parts = 2;
    exact.receipts.batch.window.max_selected_rows = store.pool.lock().l1_parts(TABLET).unwrap()
        [..2]
        .iter()
        .map(|p| p.sample_count + p.exemplar_count)
        .sum();
    exact.receipts.batch.window.max_backfill_bytes = baseline.query.bytes as usize;
    exact.receipts.recovery = ArchiveBudget {
        parts: 2,
        bytes: baseline.recovery.bytes as usize,
    };
    exact.objects = ArchiveBudget {
        parts: 4,
        bytes: (baseline.recovery.bytes + baseline.query.bytes) as usize,
    };
    let result = store.compare(&history, OLD, req.window.range, &[1, 2], exact);
    assert_eq!(result.work, work);
    for case in 0..13 {
        let mut short = exact;
        match case {
            0 => short.objects.parts -= 1,
            1 => short.objects.bytes -= 1,
            2 => short.receipts.total.max_candidates -= 1,
            3 => short.receipts.total.max_examined_parts -= 1,
            4 => short.receipts.max_snapshot_parts -= 1,
            5 => short.receipts.recovery.parts -= 1,
            6 => short.receipts.recovery.bytes -= 1,
            7 => short.receipts.batch.query.max_candidates -= 1,
            8 => short.receipts.batch.window.max_backfill_bytes -= 1,
            9 => short.receipts.batch.window.max_selected_rows -= 1,
            10 => short.receipts.batch.window.max_parts -= 1,
            11 => short.receipts.batch.max_series -= 1,
            _ => short.receipts.total.max_index_blocks -= 1,
        }
        assert!(
            store.query(&history, &grants, req, short).is_err(),
            "case {case}"
        );
        store.expect_gets(&[]);
    }
    // A quota on visible rows can only be checked while decoding.
    let mut short = exact;
    short.receipts.batch.window.max_series_quota = 1;
    assert!(matches!(
        store.query(&history, &grants, req, short),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        )))
    ));
    store.expect_gets(&[1, 2, 1]);
}
