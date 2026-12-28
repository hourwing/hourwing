// SPDX-License-Identifier: Apache-2.0
//! Real local object GETs, with the complete primary as an independent oracle.

use super::*;
use history::{
    tiered::{prepare, Error, Limits, PackGrant, Prepared, Reading},
    Interval, Record,
};
use hourwing_tablet_contract::{
    CommittedReadView, ContractError, CoverageManifest, ReadWatermark, ScopeGroupId, SeriesId,
    SlotRange, TabletRegistration, TabletRole, TabletSeq, TimeRange, TimedSample,
};
use hourwing_tablet_store::{
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::WindowLimits,
    },
    store_pool::cold_index::{
        window::ColdWindowError, ColdIndexBudget, ColdIndexError, ColdQueryBudget,
    },
    WindowQueryError,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::time::Duration;
use std::{fs, io};
use tempfile::{tempdir, TempDir};

const GRANTS: [PackGrant<'static>; 2] = [
    PackGrant {
        pack: A,
        valid: interval(WINDOW.from_ms, NOON),
    },
    PackGrant {
        pack: B,
        valid: interval(NOON, WINDOW.until_ms),
    },
];

const STORAGE: Limits = Limits {
    history: LIMITS,
    max_pack_grants: 2,
    index: ColdIndexBudget {
        max_catalog_parts: 2,
        max_index_bytes: 1 << 16,
    },
    query: ColdQueryBudget {
        max_examined_parts: 2,
        max_candidates: 2,
        max_index_blocks: 16,
    },
    window: WindowLimits {
        max_parts: 3,
        max_part_bytes: 1 << 20,
        max_backfill_bytes: 1 << 20,
        max_selected_rows: 64,
        max_payload_bytes: 1 << 20,
        max_series_quota: 1,
    },
};

fn commit(pool: &mut Pool, points: &[(i64, f64)]) -> SeriesId {
    let (id, seq) = append(pool, C.scope, C.temperature_labels().unwrap(), points).unwrap();
    pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
    id
}

fn seal(pool: &mut Pool) {
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(parts.len(), 1);
    let sealed = pool.sim_step_compact_l0_to_l1(parts[0].part_id).unwrap();
    assert_eq!(sealed.len(), 1);
    assert!(sealed[0].time_window.max_ts < NOON);
}

struct Store {
    pool: Arc<Mutex<Pool>>,
    binding: Binding<'static>,
    tier: ColdTier<DirectoryObjects>,
    receipts: BTreeMap<u64, ArchivedPart>,
    root: TempDir,
    objects: TempDir,
}

impl Store {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let objects = tempdir().unwrap();
        let clock = Arc::new(SimClock::new((NOON - 1) as u64 * 1_000_000));
        let mut pool = open(root.path(), clock.clone(), TabletPoolConfig::default()).unwrap();
        let group = ScopeGroupId::SHARED;
        let slots = SlotRange::new(0, 127).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            group,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(group, TABLET, slots, EPOCH),
        ))
        .unwrap();

        let series_id = commit(
            &mut pool,
            &[(WINDOW.from_ms - 1, 19.0), (WINDOW.from_ms, 20.0)],
        );
        seal(&mut pool);
        let older = [
            (NOON - 2 * MINUTE, 22.0),
            (NOON - MINUTE, 24.0),
            (NOON - 1, 25.0),
        ];
        assert_eq!(commit(&mut pool, &older), series_id);
        seal(&mut pool);
        let publisher = ColdTier::start(
            DirectoryObjects::open(objects.path()).unwrap(),
            STORAGE.window.max_part_bytes,
            0,
        )
        .unwrap();
        let mut receipts = BTreeMap::new();
        for part in pool.l1_parts(TABLET).unwrap() {
            let id = part.part_id;
            let receipt = publisher
                .try_archive(root.path(), part)
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap();
            receipts.insert(id, receipt);
        }
        assert_eq!(receipts.len(), 2);
        drop(publisher);
        drop(pool);

        // Both late corrections arrive after the move. The last millisecond
        // before noon has three competing versions, one in each layer.
        clock
            .set_ns((NOON + 3 * MINUTE) as u64 * 1_000_000)
            .unwrap();
        let mut pool = open(root.path(), clock.clone(), TabletPoolConfig::default()).unwrap();
        let l0 = [(NOON - MINUTE, 29.0), (NOON - 1, 30.0), (NOON, 26.0)];
        assert_eq!(commit(&mut pool, &l0), series_id);
        assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
        clock.set_ns(WINDOW.until_ms as u64 * 1_000_000).unwrap();
        let staged = [(NOON - 1, 31.0), (NOON + 1, 27.0), (WINDOW.until_ms, 28.0)];
        assert_eq!(commit(&mut pool, &staged), series_id);
        let tier = ColdTier::start_with_cache_stats(
            DirectoryObjects::open(objects.path()).unwrap(),
            STORAGE.window.max_part_bytes,
            0,
        )
        .unwrap();
        Self {
            pool: Arc::new(Mutex::new(pool)),
            binding: Binding {
                cell: C,
                series_id,
                valid: WINDOW,
            },
            tier,
            receipts,
            root,
            objects,
        }
    }

    fn request(&self, limits: Limits) -> Result<Prepared<'static>, Error> {
        prepare(&self.pool, self.binding, WINDOW, &HISTORY, &GRANTS, limits)
    }

    fn query(&mut self, limits: Limits) -> Result<Reading<'static>, Error> {
        self.request(limits)?
            .read(&self.pool, &mut self.tier, &self.receipts)
    }

    fn ordinary(&self, window: Interval) -> (ReadWatermark, Vec<TimedSample>) {
        let pool = self.pool.lock();
        let fence = pool.tablet_fence_state(TABLET).unwrap();
        let cut = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        let view = pool.open_read_view(TABLET, C.scope, cut).unwrap();
        assert_eq!(view.watermark(), cut);
        let range = TimeRange::half_open(window.from_ms, window.until_ms).unwrap();
        (
            cut,
            view.query_series_samples(self.binding.series_id, range)
                .unwrap(),
        )
    }

    fn compare(
        &mut self,
        window: Interval,
        records: &[Record<'static>],
        grants: &[PackGrant<'_>],
    ) -> Reading<'static> {
        let (cut, expected) = self.ordinary(window);
        let local = read(&self.pool.lock(), self.binding, window, records, LIMITS).unwrap();
        let request = prepare(&self.pool, self.binding, window, records, grants, STORAGE).unwrap();
        let result = request
            .read(&self.pool, &mut self.tier, &self.receipts)
            .unwrap();
        assert_eq!(result.watermark, cut);
        assert_eq!(result.segments, local);
        assert!(result
            .segments
            .iter()
            .flat_map(|s| &s.samples)
            .eq(&expected));
        result
    }
}

#[test]
fn archived_l0_and_staged_rows_join_once_at_observation_time() {
    let mut store = Store::new();
    let result = store.compare(WINDOW, &HISTORY, &GRANTS);
    assert_eq!(result.watermark, ReadWatermark::new(EPOCH, TabletSeq(4)));
    assert_eq!((result.l0_parts, result.staging_rows), (1, 2));
    assert!(result.l0_pages > 0);
    let l1 = result.l1;
    assert_eq!(
        (l1.touched_parts, l1.archive_bindings, l1.archived_parts),
        (2, 2, 2)
    );
    assert_eq!(l1.local_parts, 0);
    assert_eq!(
        l1.backfill_bytes,
        store
            .receipts
            .values()
            .map(ArchivedPart::bytes)
            .sum::<usize>()
    );
    assert_eq!(result.object_gets, 2);
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!(
        (
            stats.successful_gets(),
            stats.total_hits(),
            stats.resident_bytes
        ),
        (2, 0, 0)
    );
    let [old, new] = result.segments.as_slice() else {
        panic!("expected one move");
    };
    assert_eq!(
        (old.valid, old.pack, old.inspection),
        (GRANTS[0].valid, Known(A), Known(Status::Pending))
    );
    assert_eq!(
        (new.valid, new.pack, new.inspection),
        (GRANTS[1].valid, Known(B), Known(Status::Cleared))
    );
    let points = |rows: &[TimedSample]| {
        rows.iter()
            .map(|row| {
                assert_eq!(row.series_id, store.binding.series_id);
                (row.timestamp_ms, row.value.clone(), row.origin.tablet_seq)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        points(&old.samples),
        [
            (WINDOW.from_ms, SampleValue::Float(20.0), 1),
            (NOON - 2 * MINUTE, SampleValue::Float(22.0), 2),
            (NOON - MINUTE, SampleValue::Float(29.0), 3),
            (NOON - 1, SampleValue::Float(31.0), 4),
        ]
    );
    assert_eq!(
        points(&new.samples),
        [
            (NOON, SampleValue::Float(26.0), 3),
            (NOON + 1, SampleValue::Float(27.0), 4),
        ]
    );
    for (segment, grant) in result.segments.iter().zip(&GRANTS) {
        let part = store.compare(segment.valid, &HISTORY, std::slice::from_ref(grant));
        assert_eq!(part.segments.as_slice(), std::slice::from_ref(segment));
    }
}

#[test]
fn missing_conflicting_and_empty_periods_survive_without_granting_a_pack() {
    let mut store = Store::new();
    let mut facts = HISTORY.to_vec();
    facts[0].valid.until_ms = NOON - MINUTE;
    facts.push(installed(A, interval(NOON, NOON + 1)));
    facts[2].valid.until_ms = NOON + 1;
    facts[3].valid.until_ms = NOON + 2;
    assert!(matches!(
        prepare(&store.pool, store.binding, WINDOW, &facts, &GRANTS, STORAGE),
        Err(Error::UnauthorizedPack)
    ));
    let mut grants = GRANTS;
    grants[0].valid.until_ms = NOON + 1;
    let result = store.compare(WINDOW, &facts, &grants);
    let [_, gap, conflict, new, empty] = result.segments.as_slice() else {
        panic!("expected five periods");
    };
    assert_eq!(gap.valid, interval(NOON - MINUTE, NOON));
    assert_eq!(
        (gap.pack, gap.inspection),
        (Unknown, Known(Status::Pending))
    );
    assert_eq!(gap.samples.len(), 2);
    assert_eq!((conflict.pack, conflict.inspection), (Conflict, Conflict));
    assert_eq!(conflict.samples.len(), 1);
    assert_eq!(conflict.samples[0].timestamp_ms, NOON);
    assert_eq!(new.pack, Known(B));
    assert_eq!(new.samples.len(), 1);
    assert_eq!((empty.pack, empty.inspection), (Known(B), Unknown));
    assert!(empty.samples.is_empty());
    assert_eq!(result.object_gets, 2);
    let miss = store.compare(empty.valid, &HISTORY, &GRANTS[1..]);
    assert!(miss.segments[0].samples.is_empty());
    assert_eq!(miss.segments[0].inspection, Known(Status::Cleared));
    assert_eq!(miss.object_gets, 0);
}

#[test]
fn durable_corrections_require_a_new_committed_cut() {
    let mut store = Store::new();
    let (id, pending) = append(
        &mut store.pool.lock(),
        C.scope,
        C.temperature_labels().unwrap(),
        &[(NOON - 1, 41.0), (NOON, 42.0)],
    )
    .unwrap();
    assert_eq!(id, store.binding.series_id);
    let before = store.compare(WINDOW, &HISTORY, &GRANTS);
    assert!(before.watermark.committed_seq < pending);
    assert_eq!(
        before.segments[0].samples[3].value,
        SampleValue::Float(31.0)
    );
    assert_eq!(
        before.segments[1].samples[0].value,
        SampleValue::Float(26.0)
    );
    let old = store.request(STORAGE).unwrap();
    store
        .pool
        .lock()
        .advance_committed_seq(TABLET, EPOCH, pending)
        .unwrap();
    assert_eq!(
        old.read(&store.pool, &mut store.tier, &store.receipts),
        Err(Error::Stale)
    );
    assert_eq!(store.tier.cache_stats().unwrap().object_gets, 2);
    let after = store.compare(WINDOW, &HISTORY, &GRANTS);
    assert_eq!(after.watermark.committed_seq, pending);
    assert_eq!(after.segments[0].samples[3].value, SampleValue::Float(41.0));
    assert_eq!(after.segments[1].samples[0].value, SampleValue::Float(42.0));
}

#[test]
fn same_names_extra_labels_uncommitted_definitions_and_ungranted_packs_are_rejected() {
    let store = Store::new();
    let mut pool = store.pool.lock();
    let foreign = Asset {
        scope: ScopeId(3),
        ..C
    };
    let (foreign_id, _) = append(
        &mut pool,
        foreign.scope,
        foreign.temperature_labels().unwrap(),
        &[(NOON, 70.0)],
    )
    .unwrap();
    let mut extra = C.temperature_labels().unwrap();
    extra.push(CanonicalLabel::new("probe", "second").unwrap());
    let (extra_id, seq) = append(&mut pool, C.scope, extra, &[(NOON, 71.0)]).unwrap();
    pool.advance_committed_seq(TABLET, EPOCH, seq).unwrap();
    let other = Asset { serial: "D", ..C };
    let (pending, _) = append(
        &mut pool,
        C.scope,
        other.temperature_labels().unwrap(),
        &[(NOON, 72.0)],
    )
    .unwrap();
    drop(pool);

    // Even an empty slice must prove the exact committed directory entry.
    let miss = interval(NOON + 2, NOON + 3);
    for (cell, series_id) in [
        (foreign, store.binding.series_id),
        (C, foreign_id),
        (C, extra_id),
        (other, pending),
        (
            Asset {
                issuer: "factory-2",
                ..C
            },
            store.binding.series_id,
        ),
    ] {
        let wrong = Binding {
            cell,
            series_id,
            ..store.binding
        };
        assert!(matches!(
            prepare(&store.pool, wrong, miss, &[], &[], STORAGE),
            Err(Error::History(ReadError::Series))
        ));
    }
    let mut facts = HISTORY.to_vec();
    facts.push(installed(
        Asset {
            serial: "third",
            ..A
        },
        miss,
    ));
    assert!(matches!(
        prepare(&store.pool, store.binding, WINDOW, &facts, &GRANTS, STORAGE),
        Err(Error::UnauthorizedPack)
    ));
    facts[4] = installed(foreign, miss);
    assert!(matches!(
        prepare(&store.pool, store.binding, WINDOW, &facts, &GRANTS, STORAGE),
        Err(Error::History(ReadError::Identity))
    ));
    let narrow = Binding {
        valid: GRANTS[0].valid,
        ..store.binding
    };
    assert!(matches!(
        prepare(&store.pool, narrow, WINDOW, &HISTORY, &GRANTS, STORAGE),
        Err(Error::History(ReadError::Interval))
    ));
    assert_eq!(store.tier.cache_stats().unwrap().object_gets, 0);
}

#[test]
fn independent_history_and_storage_limits_cover_the_entire_window() {
    let mut store = Store::new();
    let mut exact = STORAGE;
    exact.history = Budget {
        records: 4,
        candidates: 1,
        samples: 6,
    };
    // All five sealed rows, three in L0, three staged. Includes duplicates
    // and both points outside the half-open window.
    exact.window.max_selected_rows = 11;
    exact.window.max_backfill_bytes = store.receipts.values().map(ArchivedPart::bytes).sum();
    assert_eq!(store.query(exact).unwrap().object_gets, 2);
    let short: &[fn(&mut Limits)] = &[
        |l| l.history.records -= 1,
        |l| l.history.candidates = 0,
        |l| l.max_pack_grants -= 1,
        |l| l.index.max_catalog_parts -= 1,
        |l| l.index.max_index_bytes = 1,
        |l| l.query.max_candidates -= 1,
        |l| l.query.max_examined_parts -= 1,
        |l| l.window.max_parts -= 1,
        |l| l.window.max_selected_rows -= 1,
        |l| l.window.max_part_bytes = 1,
        |l| l.window.max_payload_bytes = 1,
        |l| l.window.max_backfill_bytes -= 1,
    ];
    for reduce in short {
        let mut limits = exact;
        reduce(&mut limits);
        assert!(store.query(limits).is_err(), "{limits:?}");
    }
    assert_eq!(store.tier.cache_stats().unwrap().object_gets, 2);
    let mut output = exact;
    output.history.samples -= 1;
    assert_eq!(store.query(output), Err(Error::History(ReadError::Budget)));
    exact.window.max_series_quota = 0;
    assert!(matches!(
        store.query(exact),
        Err(Error::Cold(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        )))
    ));
}

#[test]
fn no_unverified_cache_missing_receipt_or_wrong_receipt_can_supply_a_part() {
    let mut store = Store::new();
    let directory = DirectoryObjects::open(store.objects.path()).unwrap();
    let max = STORAGE.window.max_part_bytes;
    for mut tier in [
        ColdTier::start(directory.clone(), max, 0).unwrap(),
        ColdTier::start_with_cache_stats(directory, max, 1).unwrap(),
    ] {
        let request = store.request(STORAGE).unwrap();
        assert_eq!(
            request.read(&store.pool, &mut tier, &store.receipts),
            Err(Error::Archive)
        );
    }
    let (last, _) = store.receipts.pop_last().unwrap();
    assert!(matches!(
        store.query(STORAGE),
        Err(Error::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument(_))
        )))
    ));
    let first = store.receipts.values().next().unwrap().clone();
    store.receipts.insert(last, first);
    assert!(matches!(
        store.query(STORAGE),
        Err(Error::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        )))
    ));
    assert_eq!(store.tier.cache_stats().unwrap().object_gets, 0);
}

#[test]
fn failure_on_the_last_real_get_discards_even_the_hot_rows_and_first_object() {
    let mut store = Store::new();
    let original = store.ordinary(WINDOW);
    let last = store.receipts.values().next_back().unwrap();
    let path = store.objects.path().join(last.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        store.query(STORAGE),
        Err(Error::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        )))
    ));
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!(
        (
            stats.object_gets,
            stats.successful_gets(),
            stats.verify_failures
        ),
        (2, 1, 1)
    );
    fs::remove_file(path).unwrap();
    assert!(matches!(
        store.query(STORAGE),
        Err(Error::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::StorageIo(_))
        )))
    ));
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!(
        (
            stats.object_gets,
            stats.successful_gets(),
            stats.get_failures
        ),
        (4, 2, 1)
    );
    assert_eq!(store.ordinary(WINDOW), original);
}

#[test]
fn reopening_identical_files_invalidates_an_empty_window_too() {
    let mut store = Store::new();
    let miss = interval(NOON + 2, NOON + 3);
    let old = prepare(&store.pool, store.binding, miss, &HISTORY, &GRANTS, STORAGE).unwrap();
    let generation = store
        .pool
        .lock()
        .tablet_directory_reset_gen(TABLET)
        .unwrap();
    drop(store.pool);
    let clock = Arc::new(SimClock::new(WINDOW.until_ms as u64 * 1_000_000));
    let reopened = open(
        store.root.path(),
        clock.clone(),
        TabletPoolConfig::default(),
    )
    .unwrap();
    assert_ne!(
        reopened.tablet_directory_reset_gen(TABLET).unwrap(),
        generation
    );
    store.pool = Arc::new(Mutex::new(reopened));
    assert_eq!(
        old.read(&store.pool, &mut store.tier, &store.receipts),
        Err(Error::Stale)
    );
    assert_eq!(store.compare(miss, &HISTORY, &GRANTS).object_gets, 0);

    drop(store.pool);
    let cached = Mutex::new(
        open(
            store.root.path(),
            clock,
            TabletPoolConfig {
                label_cache_bytes: Some(1 << 20),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    assert!(matches!(
        prepare(&cached, store.binding, WINDOW, &HISTORY, &GRANTS, STORAGE),
        Err(Error::History(ReadError::IndexRequired))
    ));
}

// Both pools have the same IDs, labels, cut, inventory and file numbers.
// Replace the live pool only after the last directory object was actually read.
struct SwapOnGet {
    objects: DirectoryObjects,
    last: ArchivedPart,
    live: Arc<Mutex<Pool>>,
    other: Arc<Mutex<Pool>>,
}

impl PartObjects for SwapOnGet {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected archive publication")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.objects.get(part, dst)?;
        let mut live = self.live.try_lock().expect("pool lock held during GET");
        if part == &self.last {
            std::mem::swap(&mut *live, &mut *self.other.lock());
        }
        Ok(())
    }
}

#[test]
fn switching_pools_before_or_during_object_io_never_returns_a_result() {
    let store = Store::new();
    let other = Store::new();
    assert_eq!(store.ordinary(WINDOW), other.ordinary(WINDOW));
    let replacement = other.pool.lock().fence_snapshot();
    let objects = SwapOnGet {
        objects: DirectoryObjects::open(store.objects.path()).unwrap(),
        last: store.receipts.values().next_back().unwrap().clone(),
        live: store.pool.clone(),
        other: other.pool.clone(),
    };
    let mut tier =
        ColdTier::start_with_cache_stats(objects, STORAGE.window.max_part_bytes, 0).unwrap();
    let request = store.request(STORAGE).unwrap();
    assert_eq!(
        request.read(&other.pool, &mut tier, &store.receipts),
        Err(Error::Stale)
    );
    assert_eq!(tier.cache_stats().unwrap().object_gets, 0);

    let request = store.request(STORAGE).unwrap();
    assert_eq!(
        request.read(&store.pool, &mut tier, &store.receipts),
        Err(Error::Cold(ColdWindowError::Index(
            ColdIndexError::StaleIndex
        )))
    );
    assert_eq!(tier.cache_stats().unwrap().successful_gets(), 2);
    assert!(Arc::ptr_eq(
        &store.pool.lock().fence_snapshot(),
        &replacement
    ));
}

#[path = "tiered/events.rs"]
mod events;
