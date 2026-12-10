use super::*;
use hourwing_faultfs::CrashImage;

mod checkpoint_fence;
mod real_lock;

#[test]
fn real_empty_replica_requires_its_original_ordered_members() {
    let td = tempfile::tempdir().unwrap();
    let root = td.path().join("db");
    let a = enrollment(ReplicaRole::Primary);
    let db = Store::create_replica(RealFs::default(), &root, cfg_manual(), a).unwrap();
    assert_eq!(db.store_id(), a.primary.store_id);
    let next = db.stats().next_lsn;
    drop(db);

    // Wal::open starts a fresh segment, so compare the actual names and bytes as well as LSN.
    let wal_files = || -> BTreeMap<_, _> {
        std::fs::read_dir(root.join("wal"))
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                let bytes = std::fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect()
    };
    let wal = wal_files();
    assert!(!wal.is_empty());
    let manifest = std::fs::read(root.join("MANIFEST")).unwrap();
    let c = ReplicaMember {
        node: 8,
        incarnation: 11,
        store_id: 48,
    };
    for wrong in [
        ReplicaEnrollment { secondary: c, ..a },
        // Swap roles AND endpoints: the local disk still belongs to A.
        ReplicaEnrollment {
            primary: a.secondary,
            secondary: a.primary,
            role: ReplicaRole::Secondary,
            ..a
        },
        ReplicaEnrollment {
            role: ReplicaRole::Secondary,
            ..a
        },
        ReplicaEnrollment {
            secondary: ReplicaMember {
                node: c.node,
                ..a.secondary
            },
            ..a
        },
        ReplicaEnrollment {
            primary: ReplicaMember {
                incarnation: c.incarnation,
                ..a.primary
            },
            ..a
        },
        ReplicaEnrollment {
            secondary: ReplicaMember {
                incarnation: c.incarnation,
                ..a.secondary
            },
            ..a
        },
        ReplicaEnrollment {
            secondary: ReplicaMember {
                store_id: c.store_id,
                ..a.secondary
            },
            ..a
        },
        ReplicaEnrollment {
            stream: a.stream + 1,
            ..a
        },
        ReplicaEnrollment {
            epoch: a.epoch + 1,
            ..a
        },
    ] {
        assert!(
            matches!(
                Store::open_replica(RealFs::default(), &root, cfg_manual(), wrong),
                Err(Error::Invalid(_))
            ),
            "{wrong:?}"
        );
        assert!(
            matches!(
                Store::create_replica(RealFs::default(), &root, cfg_manual(), wrong),
                Err(Error::Invalid(_))
            ),
            "{wrong:?}"
        );
        assert_eq!(wal_files(), wal, "{wrong:?}");
        assert_eq!(
            std::fs::read(root.join("MANIFEST")).unwrap(),
            manifest,
            "{wrong:?}"
        );
    }

    let db = Store::open_replica(RealFs::default(), &root, cfg_manual(), a).unwrap();
    assert_eq!(db.stats().next_lsn, next);
    assert!(read_all(&db).is_empty());
    let mut batch = identity(a.secondary.store_id);
    assert!(db.replica_history(batch).unwrap().is_empty());
    batch.key.secondary = c;
    assert!(db.replica_history(batch).is_err());
    assert!(append(&db, batch).is_err());
    assert_eq!(db.stats().next_lsn, next);
    assert!(read_all(&db).is_empty());
}

// Each attempt starts at its own cold image. Even a repaired or truncated WAL would
// be too late. Check recorded filesystem calls as well as the durable file contents.
fn assert_rejected_before_wal(
    image: &CrashImage,
    root: &Path,
    attempt: impl FnOnce(CrashFs) -> Result<Store<CrashFs>>,
) {
    let fs = image.recover();
    fs.start_recording(128).unwrap();
    assert!(matches!(attempt(fs.clone()), Err(Error::Invalid(_))));
    let steps = fs.steps();
    assert!(steps.len() < 128);
    assert!(!steps.iter().any(|s| s.path.starts_with(root.join("wal"))));
    assert!(!steps.iter().any(|s| matches!(
        s.op,
        Op::WriteAt | Op::Append | Op::SetLen | Op::Unlink | Op::Rename
    )));
    assert_eq!(fs.crash_image().files(), image.files());
}

#[test]
fn initial_membership_survives_power_loss_before_first_wal_access() {
    let fs = CrashFs::new();
    let root = Path::new("/db");
    let a = enrollment(ReplicaRole::Primary);
    let wrong = ReplicaEnrollment {
        secondary: ReplicaMember {
            node: 5,
            ..a.secondary
        },
        ..a
    };
    fs.start_recording(128).unwrap();
    let db = Store::create_replica(fs.clone(), root, cfg_manual(), a).unwrap();
    let next = db.stats().next_lsn;
    let steps = fs.steps();
    assert!(steps.len() < 128);
    let first_wal = steps
        .iter()
        .position(|s| s.path.starts_with(root.join("wal")))
        .unwrap();
    let path = root.join("MANIFEST");
    let rename = steps[..first_wal]
        .iter()
        .position(|s| s.op == Op::Rename && s.path == root.join("MANIFEST.tmp"))
        .unwrap();
    let publication = steps[rename + 1..first_wal]
        .iter()
        .find(|s| s.op == Op::SyncDir && s.path == root)
        .unwrap();

    // At rename, a cold restart can see either namespace. Open-only admission must
    // never create membership where publication was lost. A visible contract is binding.
    let mut saw_missing = false;
    let mut saw_published = false;
    for image in steps[rename].namespace_images(4096).unwrap() {
        if image.files().contains_key(&path) {
            saw_published = true;
            assert_rejected_before_wal(&image, root, |fs| {
                Store::open_replica(fs, root, cfg_manual(), wrong)
            });
            Store::open_replica(image.recover(), root, cfg_manual(), a).unwrap();
        } else {
            saw_missing = true;
            assert_rejected_before_wal(&image, root, |fs| {
                Store::open_replica(fs, root, cfg_manual(), a)
            });
        }
    }
    assert!(saw_missing && saw_published);

    let image = publication.durable_image();
    assert!(image.files().contains_key(&path));
    assert!(image.recover().metadata(&root.join("wal")).is_err());
    assert_rejected_before_wal(&image, root, |fs| {
        Store::open_replica(fs, root, cfg_manual(), wrong)
    });
    assert_rejected_before_wal(&image, root, |fs| {
        Store::create_replica(fs, root, cfg_manual(), wrong)
    });
    let reopened = Store::open_replica(image.recover(), root, cfg_manual(), a).unwrap();
    assert_eq!(reopened.stats().next_lsn, next);
    assert!(reopened
        .replica_history(identity(a.secondary.store_id))
        .unwrap()
        .is_empty());
}

#[test]
fn legacy_scoped_manifests_never_bootstrap_replica_membership() {
    let root = Path::new("/db");
    let empty = CrashFs::new();
    let old = Store::open_stream(empty.clone(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    let batch = identity(old.store_id());
    let next = old.stats().next_lsn;
    assert!(append(&old, batch).is_err());
    assert_eq!(old.stats().next_lsn, next);
    let v2 = empty.crash_image();
    let a = ReplicaEnrollment {
        primary: batch.key.primary,
        secondary: batch.key.secondary,
        ..enrollment(ReplicaRole::Secondary)
    };

    // Build a v3 image with the very pair the caller requests: history is valid
    // diagnostic evidence but cannot authorize this old directory to join the pair.
    let checkpointed = CrashFs::new();
    let db = Store::create_replica(checkpointed.clone(), root, cfg_manual(), a).unwrap();
    append(&db, batch).unwrap();
    assert!(db.checkpoint().unwrap());
    let expected = read_all(&db);
    assert_eq!(
        expected[&labels_of(0)],
        BTreeMap::from([(T0 + 1, (-0.0f64).to_bits()), (T0 + 2, 41.0f64.to_bits())])
    );
    drop(db);
    let path = root.join("MANIFEST");
    let mut old_manifest = Manifest::decode(&checkpointed.crash_image().files()[&path]).unwrap();
    assert_eq!(old_manifest.replica_receipts.len(), 1);
    old_manifest.replica_enrollment = None;
    atomic_replace(
        &checkpointed,
        &root.join("MANIFEST.tmp"),
        &path,
        &old_manifest.encode(),
    )
    .unwrap();
    let v3 = checkpointed.crash_image();

    for (version, image) in [(2, &v2), (3, &v3)] {
        assert_eq!(image.files()[&path][16], version);
        assert_rejected_before_wal(image, root, |fs| {
            Store::open_replica(fs, root, cfg_manual(), a)
        });
        assert_rejected_before_wal(image, root, |fs| {
            Store::create_replica(fs, root, cfg_manual(), a)
        });
    }
    let diagnostic =
        Store::open_stream(v3.recover(), root, cfg_manual(), STREAM, INSTALLED).unwrap();
    assert_eq!(read_all(&diagnostic), expected);
}
