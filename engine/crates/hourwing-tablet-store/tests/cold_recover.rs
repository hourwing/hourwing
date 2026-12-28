// SPDX-License-Identifier: Apache-2.0

use hourwing_faultfs::{Fs, Open, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SimClock, SimStepEngine,
    SingleScopePartMeta, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletRole,
    TabletSeq, TabletStorageEngine, TabletWriteSubBatch, WriteExemplar,
};
use hourwing_tablet_store::{
    encode_l1_part_bytes_with_exemplars,
    l1_part::cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
    l1_part_filename, L1PartBuildParams, L1PartReader, PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::path::Path;
use std::process::Command;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
};
use std::time::Duration;
use std::{env, fs, io, thread};
use tempfile::tempdir;

const TABLET: TabletId = TabletId(1);
const SCOPE: ScopeId = ScopeId(7);
const EPOCH: Epoch = Epoch(1);
const LIMIT: usize = 1 << 20;
const TIMEOUT: Duration = Duration::from_secs(10);
type Pool = PersistentTabletPool<RealFs, SimClock>;

fn open_pool(store: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        store,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn write(pool: &mut Pool, seq: u8) {
    let (def, new) = pool
        .allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "cold_recover").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let series_id = def.series_id;
    let timestamp_ms = i64::from(seq);
    let value = f64::from(seq);
    let ack = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq; 32],
            series_defs: if new { vec![def] } else { vec![] },
            samples: vec![(series_id, timestamp_ms, SampleValue::Float(value))],
            exemplars: vec![WriteExemplar {
                series_id,
                timestamp_ms,
                value,
                labels: vec![CanonicalLabel::new("trace_id", "abc").unwrap()],
            }],
        }],
    });
    assert_eq!(ack.wal_sync_ops, 1);
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq.into()))
        .unwrap();
}

fn publish(root: &Path) -> (SingleScopePartMeta, ArchivedPart) {
    let store = root.join("store");
    let objects = root.join("objects");
    fs::create_dir(&store).unwrap();
    fs::create_dir(&objects).unwrap();
    let mut pool = open_pool(&store);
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
    write(&mut pool, 1);
    write(&mut pool, 2);
    let l0 = pool.sim_step_checkpoint_l0().unwrap().pop().unwrap();
    pool.sim_step_compact_l0_to_l1(l0.part_id).unwrap();
    let meta = pool.l1_parts(TABLET).unwrap().pop().unwrap();
    let tier = ColdTier::start(DirectoryObjects::open(&objects).unwrap(), LIMIT, 0).unwrap();
    let part = tier
        .try_archive(&store, meta.clone())
        .unwrap()
        .recv_timeout(TIMEOUT)
        .unwrap()
        .unwrap();
    (meta, part)
}

#[derive(Default)]
struct Requests {
    gets: AtomicUsize,
    puts: AtomicUsize,
}

impl Requests {
    fn assert_read_only(&self, gets: usize) {
        assert_eq!(self.puts.load(Ordering::SeqCst), 0);
        assert_eq!(self.gets.load(Ordering::SeqCst), gets);
    }
}

struct Observed {
    dir: DirectoryObjects,
    requests: Arc<Requests>,
    after_get: Box<dyn Fn() -> io::Result<()> + Send + Sync>,
}

impl PartObjects for Observed {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        self.requests.puts.fetch_add(1, Ordering::SeqCst);
        Err(io::ErrorKind::PermissionDenied.into())
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.requests.gets.fetch_add(1, Ordering::SeqCst);
        self.dir.get(part, dst)?;
        (self.after_get)()
    }
}

fn reopen(
    root: &Path,
    limit: usize,
    cache: usize,
    after_get: impl Fn() -> io::Result<()> + Send + Sync + 'static,
) -> (ColdTier<Observed>, Arc<Requests>) {
    let requests = Arc::new(Requests::default());
    let backend = Observed {
        dir: DirectoryObjects::open(&root.join("objects")).unwrap(),
        requests: requests.clone(),
        after_get: Box::new(after_get),
    };
    (ColdTier::start(backend, limit, cache).unwrap(), requests)
}

#[test]
fn recover_after_publisher_process_exits() {
    // Only the temporary directory crosses the process boundary. In particular
    // the parent never receives the key, the catalog entry or a cache handle.
    const PUBLISH: &str = "HOURWING_TEST_COLD_RECOVER_PUBLISH";
    if let Some(root) = env::var_os(PUBLISH) {
        publish(Path::new(&root));
        return;
    }
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    let output = Command::new(env::current_exe().unwrap())
        .args(["--exact", "recover_after_publisher_process_exits"])
        .env(PUBLISH, root)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");

    let store = root.join("store");
    let pool = open_pool(&store);
    let meta = pool.l1_parts(TABLET).unwrap().pop().unwrap();
    let fence = pool.tablet_fence_state(TABLET).unwrap();
    assert!(meta.is_fully_visible_at(ReadWatermark::new(
        fence.installed_epoch,
        fence.committed_seq,
    )));
    let source = store.join(l1_part_filename(meta.part_id));
    let original = fs::read(&source).unwrap();
    let local = L1PartReader::open(RealFs::default().open(&source, Open::READ).unwrap()).unwrap();
    let (tier, requests) = reopen(root, original.len(), 0, || Ok(()));
    let part = tier.recover_receipt(&store, &meta).unwrap();
    requests.assert_read_only(1);
    assert_eq!(part.bytes(), original.len());
    assert_eq!(
        fs::read(root.join("objects").join(part.object_name())).unwrap(),
        original
    );
    let cold = tier.open(&part, &meta).unwrap();
    let rows = local.read_all_samples().unwrap();
    assert_eq!(rows.len(), 2);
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
    requests.assert_read_only(2);
    assert_eq!(tier.cached_bytes(), 0);
    assert_eq!(fs::read(source).unwrap(), original);
}

#[test]
fn invalid_or_over_budget_sources_fail_before_any_object_io() {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    let (meta, part) = publish(root);
    let store = root.join("store");
    let source = store.join(l1_part_filename(meta.part_id));
    let original = fs::read(&source).unwrap();
    let (small, requests) = reopen(root, part.bytes() - 1, LIMIT, || Ok(()));
    assert!(matches!(
        small.recover_receipt(&store, &meta),
        Err(ContractError::InvalidArgument(_))
    ));
    requests.assert_read_only(0);

    let (tier, requests) = reopen(root, part.bytes(), LIMIT, || Ok(()));
    let mut stale = meta.clone();
    stale.level += 1;
    assert!(tier.recover_receipt(&store, &stale).is_err());
    let mut foreign = meta.clone();
    foreign.scope_id = ScopeId(8);
    assert!(tier.recover_receipt(&store, &foreign).is_err());
    let local = L1PartReader::open(RealFs::default().open(&source, Open::READ).unwrap()).unwrap();
    let (_, _, exemplar, _) = local.into_parts();
    assert!(meta.exemplar_count > 0);
    for at in [0, exemplar as usize, original.len() - 1] {
        let mut damaged = original.clone();
        damaged[at] ^= 1;
        fs::write(&source, &damaged).unwrap();
        assert!(tier.recover_receipt(&store, &meta).is_err());
        assert_eq!(fs::read(&source).unwrap(), damaged);
    }
    fs::remove_file(&source).unwrap();
    assert!(matches!(
        tier.recover_receipt(&store, &meta),
        Err(ContractError::StorageIo(_))
    ));
    requests.assert_read_only(0);
    assert_eq!(tier.cached_bytes(), 0);
    assert_eq!(
        fs::read(root.join("objects").join(part.object_name())).unwrap(),
        original
    );
}

#[test]
fn equal_catalog_metadata_with_different_sample_bytes_cannot_recover_the_old_key() {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    let (meta, part) = publish(root);
    let store = root.join("store");
    let source = store.join(l1_part_filename(meta.part_id));
    let original = fs::read(&source).unwrap();
    let local = L1PartReader::open(RealFs::default().open(&source, Open::READ).unwrap()).unwrap();
    let mut rows = local.read_all_samples().unwrap();
    rows[0].value = SampleValue::Float(99.0);
    let (replacement, other) = encode_l1_part_bytes_with_exemplars(
        L1PartBuildParams {
            part_id: meta.part_id,
            tablet_id: meta.tablet_id,
            scope_id: meta.scope_id,
            level: meta.level,
            hash_shard: meta.hash_shard,
            zstd_level: 1,
        },
        rows,
        local.read_all_exemplars().unwrap(),
    )
    .unwrap();
    assert_eq!(other, meta);
    assert_ne!(replacement, original);
    let (tier, requests) = reopen(root, LIMIT, LIMIT, || Ok(()));
    assert_eq!(tier.recover_receipt(&store, &meta).unwrap(), part);
    fs::write(&source, &replacement).unwrap();
    assert!(matches!(
        tier.recover_receipt(&store, &meta),
        Err(ContractError::StorageIo(_))
    ));
    requests.assert_read_only(2);
    assert_eq!(fs::read(source).unwrap(), replacement);
    assert_eq!(
        fs::read(root.join("objects").join(part.object_name())).unwrap(),
        original
    );
}

#[test]
fn warm_cache_cannot_mask_corrupt_short_long_or_missing_objects() {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    let (meta, part) = publish(root);
    let store = root.join("store");
    let path = root.join("objects").join(part.object_name());
    let original = fs::read(&path).unwrap();
    let (tier, requests) = reopen(root, LIMIT, LIMIT, || Ok(()));
    tier.open(&part, &meta).unwrap();
    assert_eq!(tier.cached_bytes(), part.bytes());
    let mut corrupt = original.clone();
    corrupt[0] ^= 1;
    for damaged in [
        corrupt,
        original[1..].to_vec(),
        [original.as_slice(), &[1]].concat(),
    ] {
        fs::write(&path, &damaged).unwrap();
        assert!(matches!(
            tier.recover_receipt(&store, &meta),
            Err(ContractError::CorruptFormat(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), damaged);
    }
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        tier.recover_receipt(&store, &meta),
        Err(ContractError::StorageIo(_))
    ));
    assert!(!path.exists());
    tier.open(&part, &meta).unwrap();
    requests.assert_read_only(5);
    assert_eq!(
        fs::read(store.join(l1_part_filename(meta.part_id))).unwrap(),
        original
    );
}

#[test]
fn source_replacement_or_in_place_damage_during_get_invalidates_the_receipt() {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    let (meta, part) = publish(root);
    let store = root.join("store");
    let source = store.join(l1_part_filename(meta.part_id));
    let original = fs::read(&source).unwrap();
    for replace in [true, false] {
        let path = source.clone();
        let (tier, requests) = reopen(root, LIMIT, LIMIT, move || {
            if replace {
                // Same bytes, different inode. The next attempt starts on the new file.
                let other = path.with_extension("replacement");
                fs::copy(&path, &other)?;
                fs::rename(other, &path)
            } else {
                // Same inode and length, different bytes.
                let mut bytes = fs::read(&path)?;
                bytes[0] ^= 1;
                fs::write(&path, bytes)
            }
        });
        assert!(matches!(
            tier.recover_receipt(&store, &meta),
            Err(ContractError::CorruptFormat(_))
        ));
        requests.assert_read_only(1);
        assert_eq!(tier.cached_bytes(), 0);
    }
    assert_eq!(
        fs::read(root.join("objects").join(part.object_name())).unwrap(),
        original
    );
}

#[test]
fn stalled_get_allows_wal_commit_and_lost_response_does_not_issue_a_receipt() {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    publish(root);
    let store = root.join("store");
    let mut pool = open_pool(&store);
    let meta = pool.l1_parts(TABLET).unwrap().pop().unwrap();
    let source = store.join(l1_part_filename(meta.part_id));
    let original = fs::read(&source).unwrap();
    let (entered, started) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let (tier, requests) = reopen(root, LIMIT, LIMIT, move || {
        entered.send(()).unwrap();
        wait.lock().recv_timeout(TIMEOUT).unwrap();
        Err(io::ErrorKind::TimedOut.into())
    });
    thread::scope(|scope| {
        let job = scope.spawn(|| tier.recover_receipt(&store, &meta));
        started.recv_timeout(TIMEOUT).unwrap();
        write(&mut pool, 3);
        release.send(()).unwrap();
        assert!(matches!(
            job.join().unwrap(),
            Err(ContractError::StorageIo(_))
        ));
    });
    requests.assert_read_only(1);
    assert_eq!(tier.cached_bytes(), 0);
    assert_eq!(fs::read(source).unwrap(), original);
}
