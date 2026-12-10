use super::*;
use crate::replica_batch::MAX_REPLICA_RECEIPTS;

fn write_receipt<F: Fs + Clone + 'static>(db: &Store<F>, sequence: u64) -> ReplicaReceipt {
    let mut batch = identity(db.store_id());
    batch.key.sequence = sequence;
    batch.digest[..8].copy_from_slice(&sequence.to_le_bytes());
    let labels = labels_of(0);
    let mut rows = Batch::default();
    rows.push_series(
        labels.iter().map(|(k, v)| (k.as_slice(), v.as_slice())),
        [(T0 + sequence as i64, sequence as f64)],
    );
    let last_lsn = db.ingest_replica(&mut rows, batch).unwrap();
    db.wait_durable(last_lsn).unwrap();
    ReplicaReceipt { batch, last_lsn }
}

#[test]
fn continuous_upgrades_a_full_fixed_disk_and_preserves_every_receipt() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let contract = enrollment(ReplicaRole::Secondary);
    let fixed = Store::create_replica(fs.clone(), root, cfg_manual(), contract).unwrap();
    let max = MAX_REPLICA_RECEIPTS as u64;
    let mut original: Vec<_> = (1..max).map(|seq| write_receipt(&fixed, seq)).collect();
    assert!(fixed.checkpoint().unwrap());
    original.push(write_receipt(&fixed, max));
    let next = ReplicaBatch {
        key: ReplicaKey {
            sequence: max + 1,
            ..original[0].batch.key
        },
        ..original[0].batch
    };
    assert!(
        matches!(fixed.replica_history(next), Err(Error::Failed(message)) if message.contains("capacity"))
    );
    assert!(
        matches!(append(&fixed, next), Err(Error::Failed(message)) if message.contains("capacity"))
    );
    assert_eq!(fixed.replica_receipts().unwrap(), original);
    let full_including_wal = fs.crash_image();
    assert!(fixed.checkpoint().unwrap());
    let full_in_manifest = fs.crash_image();
    assert_eq!(full_in_manifest.files()[&root.join("MANIFEST")][16], 4);
    let old_rows = read_all(&fixed);

    for image in [full_including_wal, full_in_manifest] {
        let disk = image.recover();
        let db =
            Store::open_continuous_replica(disk.clone(), root, cfg_manual(), contract).unwrap();
        assert_eq!(disk.crash_image().files()[&root.join("MANIFEST")][16], 9);
        assert_eq!(read_all(&db), old_rows);
        assert_eq!(db.replica_history(next).unwrap(), original);

        // Both a later live checkpoint and cold WAL replay cross the old limit.
        let mut expected = original.clone();
        expected.extend((max + 1..=max + 9).map(|seq| write_receipt(&db, seq)));
        assert!(db.checkpoint().unwrap());
        expected.extend((max + 10..=max + 40).map(|seq| write_receipt(&db, seq)));
        assert_eq!(db.replica_receipts().unwrap(), expected);
        let expected_rows = read_all(&db);
        let cold = disk.crash_image().recover();
        let reopened =
            Store::open_continuous_replica(cold.clone(), root, cfg_manual(), contract).unwrap();
        assert_eq!(reopened.replica_receipts().unwrap(), expected);
        assert_eq!(read_all(&reopened), expected_rows);
        let before = reopened.stats().next_lsn;
        assert_eq!(
            append(&reopened, original[0].batch).unwrap(),
            original[0].last_lsn
        );
        let mut conflict = original[0].batch;
        conflict.digest[0] ^= 1;
        assert!(
            matches!(append(&reopened, conflict), Err(Error::Failed(message)) if message.contains("different payload"))
        );
        assert_eq!(reopened.stats().next_lsn, before);

        assert!(reopened.checkpoint().unwrap());
        let installed = cold.crash_image();
        let files = installed.files();
        let manifest = Manifest::decode(&files[&root.join("MANIFEST")]).unwrap();
        assert!(manifest.replica_receipts.is_empty());
        assert_eq!(manifest.replica_receipt_cut.unwrap().count, max + 40);
        let segment_sizes: Vec<_> = files
            .iter()
            .filter(|(path, _)| {
                path.file_name()
                    .unwrap()
                    .to_str()
                    .is_some_and(replica_receipts::is_segment_name)
            })
            .map(|(_, bytes)| bytes.len())
            .collect();
        assert_eq!(
            segment_sizes,
            [256 * 48, 256 * 48, 256 * 48, 256 * 48, 40 * 48]
        );
        let installed =
            Store::open_continuous_replica(installed.recover(), root, cfg_manual(), contract)
                .unwrap();
        assert_eq!(installed.replica_receipts().unwrap(), expected);
        assert_eq!(read_all(&installed), expected_rows);
    }
}

#[test]
fn migration_recovers_at_segment_and_manifest_publication() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let contract = enrollment(ReplicaRole::Secondary);
    let fixed = Store::create_replica(fs.clone(), root, cfg_manual(), contract).unwrap();
    let first = write_receipt(&fixed, 10);
    assert!(fixed.checkpoint().unwrap());
    let second = write_receipt(&fixed, 3);
    fixed.wait_durable(second.last_lsn).unwrap();
    let old = fs.crash_image();
    let disk = old.recover();

    // A wrong enrollment and a create attempt cannot replace the old disk.
    let mut wrong = contract;
    wrong.primary.incarnation += 1;
    assert!(Store::open_continuous_replica(disk.clone(), root, cfg_manual(), wrong).is_err());
    assert!(Store::create_continuous_replica(disk.clone(), root, cfg_manual(), contract).is_err());
    assert_eq!(disk.crash_image().files(), old.files());

    let torn = old.recover();
    let temp_segment = root.join("data/receipts.tmp");
    let faulty = FaultFs::new(
        torn.clone(),
        0,
        vec![Rule::once(
            Op::WriteAt,
            PathMatch::Exact(temp_segment.clone()),
            Action::TornWrite(11),
        )],
    )
    .unwrap();
    assert!(matches!(
        Store::open_continuous_replica(faulty, root, cfg_manual(), contract),
        Err(Error::Io(message)) if message.contains("publish replica receipt segment")
    ));
    let torn = torn.process_restart();
    assert_eq!(torn.metadata(&temp_segment).unwrap().len, 11);
    let repaired = Store::open_continuous_replica(torn, root, cfg_manual(), contract).unwrap();
    assert_eq!(repaired.replica_receipts().unwrap(), [first, second]);
    assert_eq!(read_all(&repaired), read_all(&fixed));

    disk.start_recording(128).unwrap();
    let upgraded =
        Store::open_continuous_replica(disk.clone(), root, cfg_manual(), contract).unwrap();
    let expected_rows = read_all(&fixed);
    assert_eq!(upgraded.replica_receipts().unwrap(), [first, second]);
    let manifest_path = root.join("MANIFEST");
    let mut versions = std::collections::BTreeSet::new();
    let mut transitions = 0;
    for step in disk.steps().iter().filter(|step| {
        step.op == Op::Rename
            && (step.path == root.join("data/receipts.tmp")
                || step.path == root.join("MANIFEST.tmp"))
    }) {
        transitions += 1;
        for image in step.namespace_images(4096).unwrap() {
            versions.insert(image.files()[&manifest_path][16]);
            let recovered =
                Store::open_continuous_replica(image.recover(), root, cfg_manual(), contract)
                    .unwrap();
            assert_eq!(recovered.replica_receipts().unwrap(), [first, second]);
            assert_eq!(read_all(&recovered), expected_rows);
        }
    }
    assert_eq!(transitions, 2);
    assert_eq!(versions, [4, 9].into_iter().collect());
}

#[test]
fn a_newer_receipt_tail_preserves_the_previous_continuous_cut() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let contract = enrollment(ReplicaRole::Secondary);
    let db = Store::create_continuous_replica(fs.clone(), root, cfg_manual(), contract).unwrap();
    let first = write_receipt(&db, 7);
    assert!(db.checkpoint().unwrap());
    let second = write_receipt(&db, 1);
    db.wait_durable(second.last_lsn).unwrap();
    let old_cut = db.stats().replay_from;
    let expected_rows = read_all(&db);
    fs.start_recording(128).unwrap();
    assert!(db.checkpoint().unwrap());

    let data = root.join("data");
    let segment = data.join("receipts-0000000000000000.seg");
    let step = fs
        .steps()
        .into_iter()
        .find(|step| step.op == Op::Rename && step.path == data.join("receipts.tmp"))
        .unwrap();
    let mut lengths = std::collections::BTreeSet::new();
    for image in step.namespace_images(4096).unwrap() {
        lengths.insert(image.files()[&segment].len());
        let recovered =
            Store::open_continuous_replica(image.recover(), root, cfg_manual(), contract).unwrap();
        assert_eq!(recovered.stats().replay_from, old_cut);
        assert_eq!(recovered.replica_receipts().unwrap(), [first, second]);
        assert_eq!(read_all(&recovered), expected_rows);
        assert!(recovered.checkpoint().unwrap());
    }
    assert_eq!(lengths, [48, 96].into_iter().collect());
}

#[test]
fn continuous_reopen_rejects_missing_or_changed_committed_receipts() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let contract = enrollment(ReplicaRole::Secondary);
    let db = Store::create_continuous_replica(fs.clone(), root, cfg_manual(), contract).unwrap();
    let first = write_receipt(&db, 1);
    assert!(db.checkpoint().unwrap());
    db.fence_stream(STREAM, INSTALLED + 1).unwrap();
    assert!(db.replica_history(first.batch).is_err());
    assert_eq!(db.replica_receipts().unwrap(), [first]);

    let image = fs.crash_image();
    let fixed = image.recover();
    assert!(matches!(
        Store::open_replica(fixed.clone(), root, cfg_manual(), contract),
        Err(Error::Invalid(message)) if message.contains("explicit continuous open")
    ));
    assert_eq!(fixed.crash_image().files(), image.files());

    let path = root.join("data/receipts-0000000000000000.seg");
    for missing in [true, false] {
        let broken = image.recover();
        if missing {
            broken.unlink(&path).unwrap();
            broken.sync_dir(&root.join("data")).unwrap();
        } else {
            let file = broken.open(&path, Open::RW).unwrap();
            hourwing_faultfs::write_all_at(&file, &[0xff], 16).unwrap();
            file.sync_all().unwrap();
        }
        let before = broken.crash_image().files();
        let message = if missing {
            "missing checkpointed receipt segment"
        } else {
            "checksum mismatch"
        };
        assert!(matches!(
            Store::open_continuous_replica(broken.clone(), root, cfg_manual(), contract),
            Err(Error::Corrupt(reason)) if reason.contains(message)
        ));
        assert_eq!(broken.crash_image().files(), before);
    }
}
