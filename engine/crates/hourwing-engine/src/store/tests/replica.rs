use super::*;
use crate::replica_batch::{ReplicaKey, ReplicaMember};

mod continuous;
mod membership;

pub(super) fn enrollment(role: ReplicaRole) -> ReplicaEnrollment {
    let key = identity(31).key;
    ReplicaEnrollment {
        stream: key.stream,
        epoch: key.epoch,
        primary: key.primary,
        secondary: key.secondary,
        role,
    }
}

pub(super) fn identity(store_id: u64) -> ReplicaBatch {
    ReplicaBatch {
        key: ReplicaKey {
            stream: STREAM,
            epoch: INSTALLED,
            sequence: 19,
            primary: ReplicaMember {
                node: 1,
                incarnation: 3,
                store_id: store_id ^ u64::MAX,
            },
            secondary: ReplicaMember {
                node: 2,
                incarnation: 4,
                store_id,
            },
        },
        digest: [7; 32],
    }
}

fn append<F: Fs + Clone + 'static>(db: &Store<F>, id: ReplicaBatch) -> Result<u64> {
    let labels = labels_of(0);
    let mut batch = Batch::default();
    batch.push_series(
        labels.iter().map(|(k, v)| (&k[..], &v[..])),
        [(T0 + 1, -0.0), (T0 + 2, 41.0)],
    );
    let lsn = db.ingest_replica(&mut batch, id)?;
    db.wait_durable(lsn)?;
    Ok(lsn)
}

fn seed(db: &Store<CrashFs>) {
    let mut id = identity(db.store_id());
    id.key.sequence -= 1;
    id.digest = [6; 32];
    let labels = labels_of(0);
    let mut batch = Batch::default();
    batch.push_series(labels.iter().map(|(k, v)| (&k[..], &v[..])), [(T0, 1.0)]);
    let lsn = db.ingest_replica(&mut batch, id).unwrap();
    db.wait_durable(lsn).unwrap();
}

#[test]
fn torn_replica_frame_recovers_both_rows_and_key_or_neither() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let contract = enrollment(ReplicaRole::Secondary);
    let db = Store::create_replica(fs.clone(), root, cfg_manual(), contract).unwrap();
    seed(&db);
    let prior = read_all(&db);
    let identity = identity(db.store_id());
    fs.start_recording(32).unwrap();
    let original = append(&db, identity).unwrap();
    let complete = read_all(&db);
    assert_eq!(complete[&labels_of(0)].len(), 3);
    let steps = fs.steps();
    let mut writes = steps
        .iter()
        .filter(|s| s.op == Op::WriteAt && s.path.starts_with(root.join("wal")));
    let frame = writes.next().unwrap();
    assert!(writes.next().is_none(), "one new frame over known series");
    let mut absent = 0;
    let mut present = 0;
    for image in frame.crash_images(4096).unwrap() {
        let recovered = Store::open_replica(image.recover(), root, cfg_manual(), contract).unwrap();
        let rows = read_all(&recovered);
        let before = recovered.stats().next_lsn;
        assert_eq!(append(&recovered, identity).unwrap(), original);
        let after = recovered.stats().next_lsn;
        if rows == prior {
            absent += 1;
            assert_eq!(
                after,
                before + 1,
                "partial frame must not leave behind a key"
            );
        } else {
            present += 1;
            assert_eq!(rows, complete);
            assert_eq!(after, before, "complete frame must also restore the key");
        }
        assert_eq!(read_all(&recovered), complete);
    }
    assert!(absent > 0 && present > 0);
    println!("replica frame {original}: {absent} incomplete images, {present} complete images");
}

#[test]
fn checkpoint_manifest_rename_preserves_original_replica_lsn() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let contract = enrollment(ReplicaRole::Secondary);
    let db = Store::create_replica(fs.clone(), root, cfg_manual(), contract).unwrap();
    let identity = identity(db.store_id());
    let original = append(&db, identity).unwrap();
    let expected = read_all(&db);
    fs.start_recording(128).unwrap();
    assert!(db.checkpoint().unwrap());
    let steps = fs.steps();
    let rename = steps
        .iter()
        .find(|s| s.op == Op::Rename && s.path == root.join("MANIFEST.tmp"))
        .unwrap();
    let mut cuts = std::collections::BTreeSet::new();
    for image in rename.namespace_images(4096).unwrap() {
        let recovered = Store::open_replica(image.recover(), root, cfg_manual(), contract).unwrap();
        cuts.insert(recovered.stats().checkpoints);
        let next = recovered.stats().next_lsn;
        assert_eq!(append(&recovered, identity).unwrap(), original);
        assert_eq!(recovered.stats().next_lsn, next);
        assert_eq!(read_all(&recovered), expected);
    }
    assert_eq!(cuts, [0, 1].into_iter().collect());
}

#[test]
fn concurrent_replica_retries_publish_one_frame() {
    let fs = CrashFs::new();
    let db = Store::create_replica(
        fs,
        Path::new("/db"),
        cfg_manual(),
        enrollment(ReplicaRole::Secondary),
    )
    .unwrap();
    seed(&db);
    let identity = identity(db.store_id());
    let first = db.stats().next_lsn;
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let write = || {
            barrier.wait();
            append(&db, identity).unwrap()
        };
        let a = scope.spawn(write);
        let b = scope.spawn(write);
        assert_eq!(a.join().unwrap(), first);
        assert_eq!(b.join().unwrap(), first);
    });
    assert_eq!(db.stats().next_lsn, first + 1);
}

#[test]
fn legacy_stream_with_samples_cannot_guess_a_retry_identity() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let db = Store::open_stream(fs.clone(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    stream_sample(&db, INSTALLED, 0, T0, 1.0).unwrap();
    let wal_only = fs.crash_image();
    assert!(db.checkpoint().unwrap());
    let identity = identity(db.store_id());
    let expected = read_all(&db);
    for image in [wal_only, fs.crash_image()] {
        let reopened =
            Store::open_stream(image.recover(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
        let before = reopened.stats().next_lsn;
        assert!(matches!(append(&reopened, identity), Err(Error::Failed(_))));
        assert_eq!(reopened.stats().next_lsn, before);
        assert_eq!(read_all(&reopened), expected);
    }
}

#[test]
fn full_receipt_index_keeps_old_results_and_rejects_new_keys() {
    use crate::replica_batch::MAX_REPLICA_RECEIPTS;
    let mut batch = identity(31);
    let mut index = ReplicaIndex::default();
    for sequence in 1..=MAX_REPLICA_RECEIPTS as u64 {
        batch.key.sequence = sequence;
        assert_eq!(index.lookup(batch).unwrap(), None);
        index.record(ReplicaReceipt {
            batch,
            last_lsn: sequence + 100,
        });
    }
    batch.key.sequence += 1;
    assert!(matches!(index.lookup(batch), Err(Error::Failed(ref why)) if why.contains("capacity")));
    batch.key.sequence = 1;
    assert_eq!(index.lookup(batch).unwrap(), Some(101));
    batch.digest[0] ^= 1;
    assert!(
        matches!(index.lookup(batch), Err(Error::Failed(ref why)) if why.contains("different payload"))
    );
}
