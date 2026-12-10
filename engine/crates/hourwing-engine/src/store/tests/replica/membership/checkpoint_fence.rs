use super::*;

#[test]
fn checkpointed_v4_fence_preserves_receipt_without_reauthorizing_writes() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let wal = root.join("wal");
    let contract = enrollment(ReplicaRole::Secondary);
    let db = Store::create_replica(fs.clone(), root, cfg_manual(), contract).unwrap();
    let acked = identity(db.store_id());
    let receipt = ReplicaReceipt {
        batch: acked,
        last_lsn: append(&db, acked).unwrap(),
    };
    db.check_stream_epoch(STREAM, INSTALLED).unwrap();
    let fence_lsn = db.stats().next_lsn;
    assert_eq!(append(&db, acked).unwrap(), receipt.last_lsn);
    assert_eq!(db.replica_history(acked).unwrap(), [receipt]);
    assert_eq!(db.stats().next_lsn, fence_lsn);

    // The two epochs have identical low 32 bits. The durable WAL position is exclusive.
    db.fence_stream(STREAM, FENCED).unwrap();
    let cut = fence_lsn + 1;
    assert_eq!(db.stats().durable_lsn, cut);
    let old_segments = fs.read_dir(&wal).unwrap();
    assert!(!old_segments.is_empty());
    let replay = fs.crash_image().recover();
    drop(db);

    // Recovery opens a fresh segment. The checkpoint must now retire *every* segment
    // present when the replica batch and fence were durable, including the active tail.
    let db = Store::open_replica(replay.clone(), root, cfg_manual(), contract).unwrap();
    assert_eq!(db.stats().checkpoints, 0);
    assert!(db.checkpoint().unwrap());
    let image = replay.crash_image();
    let files = image.files();
    for entry in old_segments {
        assert!(
            !files.contains_key(&entry.path),
            "retained {:?}",
            entry.path
        );
    }
    let bytes = &files[&root.join("MANIFEST")];
    assert_eq!(bytes[16], 4);
    let manifest = Manifest::decode(bytes).unwrap();
    assert_eq!(manifest.replay_from, cut);
    assert_eq!(manifest.replica_enrollment, Some(contract));
    assert_eq!(
        manifest.stream_epoch,
        Some(StreamEpoch {
            stream: STREAM,
            installed: INSTALLED,
            minimum: FENCED,
        })
    );
    assert_eq!(manifest.replica_receipts, [receipt]);
    drop(db);

    let claimed = ReplicaEnrollment {
        epoch: FENCED,
        ..contract
    };
    assert_rejected_before_wal(&image, root, |fs| {
        Store::open_replica(fs, root, cfg_manual(), claimed)
    });
    assert_rejected_before_wal(&image, root, |fs| {
        Store::create_replica(fs, root, cfg_manual(), claimed)
    });

    let db = Store::open_replica(image.recover(), root, cfg_manual(), contract).unwrap();
    db.check_replica_enrollment(contract).unwrap();
    assert_eq!(db.stats().next_lsn, cut);
    assert_eq!(db.stats().disk_samples, 2);
    assert!(db.replica_history(acked).is_err());
    assert!(matches!(append(&db, acked), Err(Error::Invalid(_))));

    let labels = labels_of(1);
    for epoch in [INSTALLED, FENCED] {
        assert!(db.check_stream_epoch(STREAM, epoch).is_err());
        let new_key = ReplicaBatch {
            key: ReplicaKey {
                epoch,
                sequence: acked.key.sequence + 1,
                ..acked.key
            },
            digest: [8; 32],
        };
        let mut batch = Batch::default();
        batch.push_series(
            labels.iter().map(|(k, v)| (&k[..], &v[..])),
            [(T0 + 3, 99.0)],
        );
        assert!(matches!(
            db.ingest_replica(&mut batch, new_key),
            Err(Error::Invalid(_))
        ));
    }
    assert_eq!(db.stats().next_lsn, cut);
    assert_eq!(db.stats().staged_rows, 0);
    let expected = BTreeMap::from([(
        labels_of(0),
        BTreeMap::from([(T0 + 1, (-0.0f64).to_bits()), (T0 + 2, 41.0f64.to_bits())]),
    )]);
    assert_eq!(read_all(&db), expected);
}
