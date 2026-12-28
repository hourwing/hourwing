// SPDX-License-Identifier: Apache-2.0

use hourwing_faultfs::{Fs, Open, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeWriteBatch,
    OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesId, SimClock,
    SimStepEngine, SingleScopePartMeta, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
    TimedExemplar, TimedSample,
};
use hourwing_tablet_store::{
    l1_part::cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
    l1_part_filename, write_l1_part_file_with_exemplars, L1PartBuildParams, L1PartReader,
    PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
};
use std::time::Duration;
use std::{fs, io};
use tempfile::tempdir;

const LIMIT: usize = 1 << 20;
const TABLET: TabletId = TabletId(1);
const SCOPE: ScopeId = ScopeId(2);
const EPOCH: Epoch = Epoch(1);
const TIMEOUT: Duration = Duration::from_secs(10);

fn seal(root: &Path, id: u64) -> SingleScopePartMeta {
    let series_id = SeriesId::encode(SlotId(1), 1).unwrap();
    let samples = [1, 2].map(|seq| TimedSample {
        series_id,
        timestamp_ms: seq as i64 * 10,
        start_timestamp_ms: 0,
        value: SampleValue::Float(id as f64 + seq as f64),
        origin: OriginSeq::new(EPOCH, TabletSeq(seq), 0),
    });
    write_l1_part_file_with_exemplars(
        &RealFs::default(),
        &root.join(l1_part_filename(id)),
        L1PartBuildParams {
            part_id: id,
            tablet_id: TABLET,
            scope_id: SCOPE,
            level: 1,
            hash_shard: (0, 0),
            zstd_level: 1,
        },
        samples.to_vec(),
        vec![TimedExemplar {
            series_id,
            timestamp_ms: 20,
            origin: samples[1].origin,
            value: 2.0,
            labels: vec![CanonicalLabel::new("trace_id", "abc").unwrap()],
        }],
    )
    .unwrap()
}

fn archive(
    tier: &ColdTier<impl PartObjects>,
    root: &Path,
    meta: &SingleScopePartMeta,
) -> Result<ArchivedPart, ContractError> {
    tier.try_archive(root, meta.clone())?
        .recv_timeout(TIMEOUT)
        .unwrap()
}

#[test]
fn concurrent_publish_and_restart_preserve_one_object_and_l1_visibility() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let meta = seal(store.path(), 1);
    let source = store.path().join(l1_part_filename(1));
    let original = fs::read(&source).unwrap();
    let new_tier = || {
        ColdTier::start(
            DirectoryObjects::open(objects.path()).unwrap(),
            LIMIT,
            LIMIT,
        )
        .unwrap()
    };
    let a = new_tier();
    let b = new_tier();
    let first = a.try_archive(store.path(), meta.clone()).unwrap();
    let second = b.try_archive(store.path(), meta.clone()).unwrap();
    let key = first.recv_timeout(TIMEOUT).unwrap().unwrap();
    assert_eq!(second.recv_timeout(TIMEOUT).unwrap().unwrap(), key);
    let path = objects.path().join(key.object_name());
    assert_eq!(fs::read(&path).unwrap(), original);
    let inode = path.metadata().unwrap().ino();
    assert_ne!(inode, source.metadata().unwrap().ino());
    drop((a, b));
    let tier = new_tier();
    assert_eq!(archive(&tier, store.path(), &meta).unwrap(), key);
    assert_eq!(path.metadata().unwrap().ino(), inode);
    assert_eq!(fs::read_dir(objects.path()).unwrap().count(), 1);
    assert_eq!(tier.cached_bytes(), 0);
    let mut wrong = meta.clone();
    wrong.scope_id = ScopeId(3);
    assert!(tier.open(&key, &wrong).is_err());
    assert_eq!(tier.cached_bytes(), 0);
    let local = L1PartReader::open(RealFs::default().open(&source, Open::READ).unwrap()).unwrap();
    let cold = tier.open(&key, &meta).unwrap();
    let rows = local.read_all_samples().unwrap();
    assert_eq!(cold.read_all_samples().unwrap(), rows);
    assert_eq!(
        cold.read_all_exemplars().unwrap(),
        local.read_all_exemplars().unwrap()
    );
    assert_eq!(
        cold.query_series(
            rows[0].series_id,
            ReadWatermark::new(EPOCH, TabletSeq(1)),
            meta.time_window
        )
        .unwrap(),
        rows[..1]
    );
    assert_eq!(fs::read(source).unwrap(), original);
}

#[test]
fn corrupt_source_page_exemplar_or_stale_catalog_never_publishes() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let tier = ColdTier::start(
        DirectoryObjects::open(objects.path()).unwrap(),
        LIMIT,
        LIMIT,
    )
    .unwrap();
    let meta = seal(store.path(), 1);
    let source = store.path().join(l1_part_filename(1));
    let original = fs::read(&source).unwrap();
    let mut stale = meta.clone();
    stale.scope_id = ScopeId(9);
    assert!(archive(&tier, store.path(), &stale).is_err());
    let reader = L1PartReader::open(RealFs::default().open(&source, Open::READ).unwrap()).unwrap();
    let (_, _, exemplar_start, _) = reader.into_parts();
    for at in [0, exemplar_start as usize, original.len() - 1] {
        let mut damaged = original.clone();
        damaged[at] ^= 1;
        fs::write(&source, &damaged).unwrap();
        assert!(archive(&tier, store.path(), &meta).is_err());
        assert_eq!(fs::read(&source).unwrap(), damaged);
        assert_eq!(fs::read_dir(objects.path()).unwrap().count(), 0);
    }
}

#[test]
fn corrupt_winner_is_neither_served_nor_replaced() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let tier = ColdTier::start(
        DirectoryObjects::open(objects.path()).unwrap(),
        LIMIT,
        LIMIT,
    )
    .unwrap();
    let meta = seal(store.path(), 1);
    let source = store.path().join(l1_part_filename(1));
    let original = fs::read(&source).unwrap();
    let key = archive(&tier, store.path(), &meta).unwrap();
    let path = objects.path().join(key.object_name());
    let mut wrong = original.clone();
    wrong[0] ^= 1;
    for damaged in [
        wrong,
        original[1..].to_vec(),
        [original.as_slice(), &[1]].concat(),
    ] {
        fs::write(&path, &damaged).unwrap();
        assert!(tier.open(&key, &meta).is_err());
        assert_eq!(tier.cached_bytes(), 0);
        assert!(archive(&tier, store.path(), &meta).is_err());
        assert_eq!(fs::read(&path).unwrap(), damaged);
        assert_eq!(fs::read(&source).unwrap(), original);
    }
}

#[test]
fn budget_evicts_without_invalidating_readers_and_hot_hits_survive_outage() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let dir = DirectoryObjects::open(objects.path()).unwrap();
    let a = seal(store.path(), 1);
    let b = seal(store.path(), 2);
    let no_cache = ColdTier::start(dir.clone(), LIMIT, 0).unwrap();
    let ka = archive(&no_cache, store.path(), &a).unwrap();
    let kb = archive(&no_cache, store.path(), &b).unwrap();
    let budget = ka.bytes().max(kb.bytes());
    let tier = ColdTier::start(dir.clone(), LIMIT, budget).unwrap();
    let pinned = tier.open(&ka, &a).unwrap();
    assert_eq!(tier.cached_bytes(), ka.bytes());
    let expected = tier.open(&kb, &b).unwrap().read_all_samples().unwrap();
    assert_eq!(tier.cached_bytes(), kb.bytes());
    let small = ColdTier::start(dir.clone(), LIMIT, ka.bytes() - 1).unwrap();
    small.open(&ka, &a).unwrap();
    assert_eq!(small.cached_bytes(), 0);
    let limited = ColdTier::start(dir, ka.bytes() - 1, LIMIT).unwrap();
    assert!(archive(&limited, store.path(), &a).is_err());
    assert!(limited.open(&ka, &a).is_err());
    objects.close().unwrap();
    assert_eq!(
        tier.open(&kb, &b).unwrap().read_all_samples().unwrap(),
        expected
    );
    assert!(tier.open(&ka, &a).is_err());
    assert!(no_cache.open(&kb, &b).is_err());
    assert!(small.open(&ka, &a).is_err());
    assert_eq!(pinned.read_all_samples().unwrap().len(), 2);
}

struct LostResponse {
    dir: DirectoryObjects,
    calls: Arc<AtomicUsize>,
}

impl PartObjects for LostResponse {
    fn put_if_absent(&self, key: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.dir.put_if_absent(key, bytes)?;
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }
    fn get(&self, key: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.dir.get(key, dst)
    }
}

#[test]
fn lost_create_response_retries_the_same_key_once() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = LostResponse {
        dir: DirectoryObjects::open(objects.path()).unwrap(),
        calls: calls.clone(),
    };
    let tier = ColdTier::start(backend, LIMIT, LIMIT).unwrap();
    let meta = seal(store.path(), 1);
    let key = archive(&tier, store.path(), &meta).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(fs::read_dir(objects.path()).unwrap().count(), 1);
    assert_eq!(
        tier.open(&key, &meta)
            .unwrap()
            .read_all_samples()
            .unwrap()
            .len(),
        2
    );
}

// Hold the first upload while the test changes the source or object directory.
// No timing threshold is used to infer that a write finished before release.
struct StalledDirectory {
    dir: DirectoryObjects,
    entered: mpsc::Sender<()>,
    release: Mutex<Option<mpsc::Receiver<()>>>,
}

impl PartObjects for StalledDirectory {
    fn put_if_absent(&self, key: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        if let Some(wait) = self.release.lock().take() {
            self.entered.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        }
        self.dir.put_if_absent(key, bytes)
    }
    fn get(&self, key: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.dir.get(key, dst)
    }
}

#[test]
fn stalled_and_failed_archive_leave_real_pool_ack_and_local_reads_independent() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let mut pool = PersistentTabletPool::open(
        RealFs::default(),
        store.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
    ))
    .unwrap();
    let (def, _) = pool
        .allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "cold_l1").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let sid = def.series_id;
    let write = |pool: &mut PersistentTabletPool<RealFs, SimClock>, seq: u8| {
        let ack = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TABLET,
                epoch: EPOCH,
                scope_id: SCOPE,
                sub_batch_id: SubBatchId(seq.into()),
                payload_sha256: [seq; 32],
                series_defs: if seq == 1 { vec![def.clone()] } else { vec![] },
                samples: vec![(sid, i64::from(seq), SampleValue::Float(f64::from(seq)))],
                exemplars: vec![],
            }],
        });
        assert_eq!(ack.wal_sync_ops, 1);
        assert!(ack.results[0].is_ok());
        pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq.into()))
            .unwrap();
    };
    write(&mut pool, 1);
    let l0 = pool.sim_step_checkpoint_l0().unwrap().pop().unwrap();
    pool.sim_step_compact_l0_to_l1(l0.part_id).unwrap();
    let meta = pool.l1_parts(TABLET).unwrap().pop().unwrap();
    let source = store.path().join(l1_part_filename(meta.part_id));
    let original = fs::read(&source).unwrap();
    let (entered, started) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let backend = StalledDirectory {
        dir: DirectoryObjects::open(objects.path()).unwrap(),
        entered,
        release: Mutex::new(Some(wait)),
    };
    let tier = ColdTier::start(backend, LIMIT, LIMIT).unwrap();
    let active = tier.try_archive(store.path(), meta.clone()).unwrap();
    started.recv_timeout(TIMEOUT).unwrap();
    let queued = tier.try_archive(store.path(), meta.clone()).unwrap();
    assert!(matches!(
        tier.try_archive(store.path(), meta),
        Err(ContractError::StorageIo(_))
    ));
    objects.close().unwrap();
    write(&mut pool, 2);
    let read = |pool: &PersistentTabletPool<RealFs, SimClock>| {
        let view = pool
            .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, TabletSeq(2)))
            .unwrap();
        let rows = view
            .query_series_samples(sid, TimeRange::inclusive(1, 2).unwrap())
            .unwrap();
        assert_eq!(rows.len(), 2);
        for (seq, row) in [1, 2].into_iter().zip(rows) {
            assert_eq!(row.timestamp_ms, seq);
            assert_eq!(row.value, SampleValue::Float(seq as f64));
        }
    };
    read(&pool);
    release.send(()).unwrap();
    for job in [active, queued] {
        assert!(matches!(
            job.recv_timeout(TIMEOUT).unwrap(),
            Err(ContractError::StorageIo(_))
        ));
    }
    read(&pool);
    assert_eq!(fs::read(source).unwrap(), original);
}

#[test]
fn queued_archive_uses_the_pinned_file_after_path_replacement() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let a = seal(store.path(), 1);
    let b = seal(store.path(), 2);
    let (entered, started) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let backend = StalledDirectory {
        dir: DirectoryObjects::open(objects.path()).unwrap(),
        entered,
        release: Mutex::new(Some(wait)),
    };
    let tier = ColdTier::start(backend, LIMIT, LIMIT).unwrap();
    let active = tier.try_archive(store.path(), a).unwrap();
    started.recv_timeout(TIMEOUT).unwrap();
    let queued = tier.try_archive(store.path(), b.clone()).unwrap();
    let source = store.path().join(l1_part_filename(2));
    let retained = store.path().join("retained");
    fs::rename(&source, &retained).unwrap();
    fs::write(&source, b"replacement").unwrap();
    release.send(()).unwrap();
    active.recv_timeout(TIMEOUT).unwrap().unwrap();
    let key = queued.recv_timeout(TIMEOUT).unwrap().unwrap();
    assert_eq!(
        fs::read(objects.path().join(key.object_name())).unwrap(),
        fs::read(retained).unwrap()
    );
    assert_eq!(fs::read(&source).unwrap(), b"replacement");
    assert!(archive(&tier, store.path(), &b).is_err());
    assert_eq!(tier.open(&key, &b).unwrap().meta(), &b);
}
