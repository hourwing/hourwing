// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::manifest::MANIFEST_FILENAME;
use hourwing_faultfs::{
    read_exact_at, write_all_at, Action, CrashFs, DirEntry, FaultFs, Metadata, Op, PageWriter,
    PathMatch, RealFs, Rule,
};
use hourwing_tablet_contract::lease::SimClock;
use hourwing_tablet_contract::{SampleValue, SubBatchId};
use std::io;

const ROOT: &str = "/store";
const ORPHAN: &str = "catalog-0000000000000003-0000000000000001.hwc";
const DATA: &str = "catalog-0000000000000002-0000000000000001.hwc";
const TABLET: TabletId = TabletId(1);
const COUNT: u64 = 1100;

fn path(name: &str) -> PathBuf {
    Path::new(ROOT).join(name)
}

fn config() -> TabletPoolConfig {
    TabletPoolConfig {
        label_cache_bytes: Some(0),
        ..TabletPoolConfig::default()
    }
}

fn clock() -> Arc<SimClock> {
    Arc::new(SimClock::new(1000))
}

fn def(id: u64) -> SeriesDef {
    SeriesDef::new(
        ScopeId(1),
        SeriesId::encode(SlotId(1), id).unwrap(),
        vec![CanonicalLabel::new("id", id.to_string()).unwrap()],
        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
    )
    .unwrap()
}

fn sample(id: u64, seq: u64) -> TimedSample {
    TimedSample {
        series_id: def(id).series_id,
        timestamp_ms: seq as i64,
        start_timestamp_ms: 0,
        value: SampleValue::Float(1.0),
        origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
    }
}

fn secondary() -> TabletRegistration {
    let slots = SlotRange::new(1, 1).unwrap();
    TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        Epoch(1),
        TabletRole::Secondary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, Epoch(1)),
    )
}

fn first_batch(count: u64) -> NodeReplicateBatch {
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: Epoch(1),
        tablet_seq: TabletSeq(1),
        scope_id: ScopeId(1),
        sub_batch_id: SubBatchId(1),
        payload_sha256: [1; 32],
        piggybacked_committed_seq: TabletSeq(1),
        inline_series_defs: (1..=count).map(def).collect(),
        samples: vec![sample(1, 1)],
        exemplars: Vec::new(),
    };
    NodeReplicateBatch {
        frames: vec![frame],
    }
}

fn seed(v2: bool) -> CrashFs {
    let fs = CrashFs::new();
    let mut pool = PersistentTabletPool::open(fs.clone(), ROOT, clock(), config()).unwrap();
    if v2 {
        pool.enable_catalog_v2();
    }
    pool.register_tablet(secondary()).unwrap();
    assert!(pool.apply_node_replicate_batch(first_batch(COUNT)).results[0].is_ok());
    pool.publish_manifest_with_files(pool.tablets.clone(), None, pool.next_part_id, &[], &[], &[])
        .unwrap();
    drop(pool);
    for name in [ORPHAN, "catalog-backup.hwc", "pending.tmp"] {
        let file = fs.open(&path(name), Open::NEW).unwrap();
        write_all_at(&file, b"unpublished", 0).unwrap();
        file.sync_all().unwrap();
    }
    fs.sync_dir(Path::new(ROOT)).unwrap();
    fs.crash_image().recover()
}

// Use a checksum-valid frame, including for semantic replay failures that a
// standalone WAL scan would miss.
fn tail(fs: &CrashFs, id: u64, inline_series_defs: Vec<SeriesDef>) {
    let record = WalRecordPayload::SecondaryReplicate {
        recorded_at: MonoMillis(1000),
        sub_batch_id: SubBatchId(2),
        payload_sha256: [2; 32],
        piggybacked_committed_seq: TabletSeq(2),
        inline_series_defs,
        samples: vec![sample(id, 2)],
        exemplars: Vec::new(),
    };
    let (header, body) = record
        .encode_with_lsn(2, TABLET, Epoch(1), TabletSeq(2), ScopeId(1))
        .unwrap();
    let mut bytes = Vec::new();
    header.encode_frame(&body, &mut bytes).unwrap();
    let file = fs.open(&path(&wal_segment_filename(1)), Open::RW).unwrap();
    write_all_at(&file, &bytes, file.metadata().unwrap().len).unwrap();
    file.sync_all().unwrap();
}

// CrashFs is single-opener. Model a disk on which scratch fails only while
// the abandoned pack still occupies space. Observe the actual recovery order.
#[derive(Clone)]
struct Disk {
    fs: FaultFs<CrashFs>,
    scratch_error: Option<io::ErrorKind>,
    reopened: Arc<AtomicBool>,
    blocked: Arc<AtomicU64>,
}

impl Disk {
    fn new(fs: &CrashFs, rules: Vec<Rule>) -> Self {
        Self {
            fs: FaultFs::new(fs.clone(), 7, rules).unwrap(),
            scratch_error: Some(io::ErrorKind::StorageFull),
            reopened: Arc::new(AtomicBool::new(false)),
            blocked: Arc::new(AtomicU64::new(0)),
        }
    }

    fn recover(&self) -> Result<PersistentTabletPool<Self, SimClock>> {
        PersistentTabletPool::open_product(self.clone(), ROOT, clock(), config())
    }
}

impl Fs for Disk {
    type File = <FaultFs<CrashFs> as Fs>::File;

    fn page_writer(&self, _: &Path) -> io::Result<Option<PageWriter>> {
        if let Some(kind) = self.scratch_error {
            if self.fs.metadata(&path(ORPHAN)).is_ok() {
                self.blocked.fetch_add(1, Ordering::Relaxed);
                return Err(kind.into());
            }
        }
        Ok(None)
    }

    fn open(&self, p: &Path, flags: Open) -> io::Result<Self::File> {
        if p == path(MANIFEST_FILENAME) && self.fs.metadata(&path(ORPHAN)).is_err() {
            // Only the pack may be reclaimed before the ordinary pass.
            assert!(self.fs.metadata(&path("pending.tmp")).is_ok());
            self.reopened.store(true, Ordering::Relaxed);
        }
        self.fs.open(p, flags)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.fs.rename(from, to)
    }
    fn unlink(&self, p: &Path) -> io::Result<()> {
        self.fs.unlink(p)
    }
    fn mkdir(&self, p: &Path) -> io::Result<()> {
        self.fs.mkdir(p)
    }
    fn read_dir(&self, p: &Path) -> io::Result<Vec<DirEntry>> {
        self.fs.read_dir(p)
    }
    fn sync_dir(&self, p: &Path) -> io::Result<()> {
        self.fs.sync_dir(p)
    }
    fn metadata(&self, p: &Path) -> io::Result<Metadata> {
        self.fs.metadata(p)
    }
}

#[test]
fn full_disk_reclaims_only_unreachable_packs_before_full_rebuild() {
    let fs = seed(true);
    tail(&fs, 1, vec![]); // Known replica ID supplied only by the selected root.
    let disk = Disk::new(&fs, vec![]);
    let pool = disk.recover().unwrap();
    assert!(disk.reopened.load(Ordering::Relaxed));
    // Only the space probe failed. Materializing COUNT IDs before reclaim
    // would have triggered at least one more attempt at the 1024-row cut.
    assert_eq!(disk.blocked.load(Ordering::Relaxed), 1);
    let state = &pool.tablets[&TABLET];
    assert_eq!(state.fence.committed_seq, TabletSeq(2));
    assert!(state.directory.all_defs().eq((1..=COUNT).map(def)));
    assert!(fs.metadata(&path("catalog-backup.hwc")).is_ok());
    assert!(fs.metadata(&path("pending.tmp")).is_err());
    drop(pool);
    let cold = fs.crash_image().recover();
    assert!(cold.metadata(&path(ORPHAN)).is_err());
    let pool = PersistentTabletPool::open_product(cold, ROOT, clock(), config()).unwrap();
    assert_eq!(pool.tablets[&TABLET].directory.len(), COUNT as usize);
}

#[test]
fn low_level_v1_and_healthy_opens_keep_late_cleanup() {
    for (v2, product, error) in [
        (false, true, Some(io::ErrorKind::StorageFull)),
        (true, false, Some(io::ErrorKind::StorageFull)),
        (true, true, None),
        (true, true, Some(io::ErrorKind::Other)),
    ] {
        let fs = seed(v2);
        // CrashFs returns the entire segment in one read. No projection
        // should scan it a second time on the ordinary path.
        let mut disk = Disk::new(
            &fs,
            vec![Rule {
                nth: Some(2),
                ..Rule::once(
                    Op::ReadAt,
                    PathMatch::Exact(path(&wal_segment_filename(1))),
                    Action::Eio,
                )
            }],
        );
        disk.scratch_error = error;
        let pool = if product {
            disk.recover()
        } else {
            PersistentTabletPool::open(disk.clone(), ROOT, clock(), config())
        }
        .unwrap();
        assert_eq!(pool.tablets[&TABLET].directory.len(), COUNT as usize);
        assert!(disk.fs.faults().is_empty());
        assert!(!disk.reopened.load(Ordering::Relaxed));
        assert!(fs.metadata(&path(ORPHAN)).is_err());
    }
}

#[test]
fn a_rotation_gap_is_rejected_before_opening_the_disconnected_segment() {
    let fs = seed(true);
    let third = path(&wal_segment_filename(3));
    // Longer than the only header that recovery may inspect for a torn
    // rotation. Fail the open itself instead of allocating a huge test WAL.
    let file = fs.open(&third, Open::NEW).unwrap();
    write_all_at(&file, &[0; WAL_SEGMENT_HEADER_LEN + 1], 0).unwrap();
    file.sync_all().unwrap();
    drop(file);
    fs.sync_dir(Path::new(ROOT)).unwrap();
    let image = fs.crash_image();
    for pressure in [true, false] {
        let fs = image.recover();
        let mut disk = Disk::new(
            &fs,
            vec![Rule::once(
                Op::Open,
                PathMatch::Exact(third.clone()),
                Action::Eio,
            )],
        );
        if !pressure {
            disk.scratch_error = None;
        }
        assert!(matches!(
            disk.recover(),
            Err(ContractError::CorruptFormat(
                "missing WAL segment in active rotation chain"
            ))
        ));
        assert!(disk.fs.faults().is_empty());
        assert_eq!(fs.crash_image().files(), image.files());
        assert!(fs.metadata(&path(ORPHAN)).is_ok());
    }
}

#[test]
fn torn_tail_is_repaired_only_by_ordinary_recovery() {
    let fs = seed(true);
    let wal = path(&wal_segment_filename(1));
    let file = fs.open(&wal, Open::RW).unwrap();
    let valid = file.metadata().unwrap().len;
    write_all_at(&file, &[1, 2, 3], valid).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let disk = Disk::new(&fs, vec![]);
    let pool = disk.recover().unwrap();
    assert!(!disk.reopened.load(Ordering::Relaxed));
    assert_eq!(fs.metadata(&wal).unwrap().len, valid);
    assert_eq!(pool.tablets[&TABLET].directory.len(), COUNT as usize);
}

#[test]
fn failed_replay_does_not_authorize_early_unlink() {
    let fs = seed(true);
    tail(&fs, COUNT + 1, vec![]);
    assert!(matches!(
        Disk::new(&fs, vec![]).recover(),
        Err(ContractError::UnknownSeriesId { .. })
    ));
    assert!(fs.metadata(&path(ORPHAN)).is_ok());

    let fs = seed(true);
    let conflict = SeriesDef {
        series_id: def(COUNT).series_id,
        ..def(1)
    };
    tail(&fs, 1, vec![conflict]);
    assert!(matches!(
        Disk::new(&fs, vec![]).recover(),
        Err(ContractError::SeriesDefinitionConflict { .. })
    ));
    assert!(fs.metadata(&path(ORPHAN)).is_ok());
}

#[test]
fn a_bad_root_reference_leaf_or_wal_preserves_all_files() {
    let base = seed(true).crash_image();
    for (name, bad_count) in [
        (MANIFEST_FILENAME.to_owned(), false),
        (MANIFEST_FILENAME.to_owned(), true),
        (DATA.to_owned(), false),
        (wal_segment_filename(1), false),
    ] {
        let fs = base.recover();
        let file = fs.open(&path(&name), Open::RW).unwrap();
        let mut bytes = vec![0; file.metadata().unwrap().len as usize];
        read_exact_at(&file, &mut bytes, 0).unwrap();
        if bad_count {
            // One tablet root. Increment the first pack's refcount, keeping
            // the root checksum valid so reference reconciliation must run.
            bytes[64 + 40 + 24] += 1;
            let end = bytes.len() - 4;
            let crc = crc32c::crc32c(&bytes[..end]);
            bytes[end..].copy_from_slice(&crc.to_le_bytes());
        } else {
            // The first object in the data pack is a leaf, not a branch.
            bytes[0] ^= 1;
        }
        write_all_at(&file, &bytes, 0).unwrap();
        file.sync_all().unwrap();
        let before = fs.crash_image().files();
        let result = Disk::new(&fs, vec![]).recover();
        assert!(result.is_err(), "{name}");
        if bad_count {
            assert!(matches!(
                result,
                Err(ContractError::CorruptFormat(
                    "catalog pack counts disagree with tree"
                ))
            ));
        }
        assert_eq!(fs.crash_image().files(), before);
        assert!(fs.metadata(&path(ORPHAN)).is_ok());
    }
}

#[test]
fn recovery_barriers_precede_unlink_and_cleanup_is_restartable() {
    let base = seed(true).crash_image();
    for (op, target) in [
        (Op::SyncAll, path(MANIFEST_FILENAME)),
        (Op::SyncDir, PathBuf::from(ROOT)),
        (Op::SyncAll, path(&wal_segment_filename(1))),
    ] {
        let fs = base.recover();
        let disk = Disk::new(
            &fs,
            vec![Rule::once(
                op,
                PathMatch::Exact(target),
                Action::SyncFailure,
            )],
        );
        assert!(disk.recover().is_err());
        assert_eq!(disk.fs.faults().len(), 1);
        assert!(fs.metadata(&path(ORPHAN)).is_ok());
        assert_eq!(fs.crash_image().files(), base.files());
    }
    // First root barrier stabilizes MANIFEST, second stabilizes WAL,
    // third makes the early unlink durable. Never serve past a failed sync.
    let fs = base.recover();
    let disk = Disk::new(
        &fs,
        vec![Rule {
            nth: Some(3),
            ..Rule::once(
                Op::SyncDir,
                PathMatch::Exact(PathBuf::from(ROOT)),
                Action::SyncFailure,
            )
        }],
    );
    assert!(disk.recover().is_err());
    assert!(fs.metadata(&path(ORPHAN)).is_err());
    assert!(!disk.reopened.load(Ordering::Relaxed));
    for reopened in [fs.process_restart(), fs.crash_image().recover()] {
        let pool = PersistentTabletPool::open_product(reopened, ROOT, clock(), config()).unwrap();
        assert!(pool.tablets[&TABLET]
            .directory
            .all_defs()
            .eq((1..=COUNT).map(def)));
    }
}

#[test]
fn rename_without_directory_sync_reclaims_relative_to_the_stabilized_root() {
    use crate::manifest::{publish_manifest_v2, read_manifest_generation};

    let fs = seed(true);
    let root = Path::new(ROOT);
    fs.unlink(&path(ORPHAN)).unwrap();
    fs.sync_dir(root).unwrap();
    let opened = read_manifest_generation(&fs, root).unwrap().unwrap();
    let mut next = opened.snapshot;
    next.manifest_seq += 1;
    // Publish a metadata-only generation. Its data pack is still from
    // generation 2. Fail after rename, before the new root is durable.
    let fault = FaultFs::new(
        fs.clone(),
        9,
        vec![Rule {
            nth: Some(2),
            ..Rule::once(
                Op::SyncDir,
                PathMatch::Exact(root.to_owned()),
                Action::SyncFailure,
            )
        }],
    )
    .unwrap();
    assert!(
        publish_manifest_v2(&fault, root, &next, opened.catalog.as_ref(), [], &[], 1,).is_err()
    );
    assert_eq!(fault.faults().len(), 1);
    for (image, generation) in [(fs.process_restart(), 3), (fs.crash_image().recover(), 2)] {
        let pool = Disk::new(&image, vec![]).recover().unwrap();
        assert_eq!(pool.manifest_seq, generation);
        assert!(pool.tablets[&TABLET]
            .directory
            .all_defs()
            .eq((1..=COUNT).map(def)));
        drop(pool);
        let durable = image.crash_image().recover();
        assert!(durable.metadata(&path(DATA)).is_ok());
        // The very same third-generation file is live on process restart
        // and unreferenced on the old durable image.
        assert_eq!(durable.metadata(&path(ORPHAN)).is_ok(), generation == 3);
        assert_eq!(
            durable
                .metadata(&path("catalog-0000000000000002-0000000000000002.hwc"))
                .is_ok(),
            generation == 2
        );
        let pool = PersistentTabletPool::open_product(durable, ROOT, clock(), config()).unwrap();
        assert_eq!(pool.tablets[&TABLET].directory.len(), COUNT as usize);
    }
}

#[test]
fn detached_flush_keeps_the_product_lock_until_synced_or_abandoned() {
    for sync in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let open =
            || PersistentTabletPool::open_product(RealFs::default(), dir.path(), clock(), config());
        let mut pool = open().unwrap();
        pool.enable_catalog_v2();
        pool.register_tablet(secondary()).unwrap();
        let PreparedReplicateBatch::Pending { flush, .. } =
            pool.prepare_node_replicate_batch(first_batch(1))
        else {
            panic!("expected a pending replica WAL frame");
        };
        drop(pool);
        // Otherwise the new opener could acknowledge a different frame at
        // the same LSN and offset before the old flush overwrites it.
        assert!(matches!(open(), Err(ContractError::StorageIo(message))
            if message.starts_with("lock tablet pool ")));
        if sync {
            flush.flush_durable().unwrap();
        } else {
            drop(flush);
        }
        let reopened = open().unwrap();
        let state = &reopened.tablets[&TABLET];
        let expected = if sync { TabletSeq(1) } else { TabletSeq::ZERO };
        assert_eq!(state.fence.durable_seq, expected);
        assert_eq!(state.fence.committed_seq, expected);
        assert_eq!(state.directory.get(def(1).series_id), sync.then(|| def(1)));
    }
}

#[test]
fn another_product_open_cannot_reap_an_inflight_pack() {
    let dir = tempfile::tempdir().unwrap();
    let open =
        || PersistentTabletPool::open_product(RealFs::default(), dir.path(), clock(), config());
    let pool = open().unwrap();
    let inflight = dir.path().join(ORPHAN);
    let file = RealFs::default().open(&inflight, Open::NEW).unwrap();
    assert!(matches!(open(), Err(ContractError::StorageIo(_))));
    assert!(inflight.exists());
    drop(file);
    drop(pool);
    drop(open().unwrap());
    assert!(!inflight.exists());
}
