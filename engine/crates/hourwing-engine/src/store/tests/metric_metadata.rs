use super::{cfg_manual, ReplicaRole, Store};
use crate::metric_metadata::{record_bytes, Updates, FILE_NAME, TEMP_NAME};
use crate::Error;
use hourwing_faultfs::{Action, CrashFs, FaultFs, Fs, Op, PathMatch, RealFs, Rule};
use hourwing_remote::MetricMetadata;
use std::path::Path;
use std::sync::Arc;

fn record<'a>(family: &'a str, help: &'a str) -> MetricMetadata<'a> {
    MetricMetadata {
        family,
        kind: "counter",
        help,
        unit: "seconds",
    }
}

fn updates<'a>(records: impl IntoIterator<Item = MetricMetadata<'a>>) -> Updates {
    let mut updates = Updates::default();
    for record in records {
        updates.push(record);
    }
    updates
}

#[test]
fn standalone_reopen_keeps_order_and_retries_do_not_write() {
    let root = Path::new("/db");
    let fs = CrashFs::new();
    drop(Store::open(fs.clone(), root, cfg_manual()).unwrap());
    assert!(!fs.crash_image().files().contains_key(&root.join(FILE_NAME)));

    let store = Store::open(fs.clone(), root, cfg_manual()).unwrap();
    let empty = store.metric_metadata().unwrap();
    let z = record("z", "elapsed time");
    let batch = updates([
        z,
        record("a", "débit"),
        MetricMetadata { kind: "gauge", ..z },
        MetricMetadata {
            unit: "milliseconds",
            ..z
        },
        record("z", "total time"),
        z,
    ]);
    store.record_metric_metadata(&batch).unwrap();
    let snapshot = store.metric_metadata().unwrap();
    assert!(empty.families().is_empty());
    assert_eq!(
        snapshot
            .families()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["a", "z"]
    );
    let variants = &snapshot.families()["z"];
    assert_eq!(
        variants
            .iter()
            .map(|info| (info.kind, info.help.as_str(), info.unit.as_str()))
            .collect::<Vec<_>>(),
        [
            ("counter", "elapsed time", "seconds"),
            ("gauge", "elapsed time", "seconds"),
            ("counter", "elapsed time", "milliseconds"),
            ("counter", "total time", "seconds"),
        ]
    );
    fs.start_recording(8).unwrap();
    store.record_metric_metadata(&batch).unwrap();
    store.record_metric_metadata(&Updates::default()).unwrap();
    assert!(Arc::ptr_eq(&snapshot, &store.metric_metadata().unwrap()));
    assert_eq!(fs.steps().len(), 1, "only the recording baseline");
    drop(store);

    let recovered = Store::open(fs.crash_image().recover(), root, cfg_manual()).unwrap();
    assert_eq!(recovered.metric_metadata().unwrap(), snapshot);
}

#[test]
fn enrolled_store_recovers_concurrent_additions() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let contract = super::replica::enrollment(ReplicaRole::Primary);
    let store = Store::create_replica(RealFs::default(), root, cfg_manual(), contract).unwrap();
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for i in 0..8 {
            let (store, barrier) = (&store, &barrier);
            scope.spawn(move || {
                let family = format!("family_{i}");
                let batch = updates([record(&family, "unique"), record("shared", "deduplicated")]);
                barrier.wait();
                store.record_metric_metadata(&batch).unwrap();
            });
        }
    });
    let expected = store.metric_metadata().unwrap();
    assert_eq!(expected.families().len(), 9);
    assert_eq!(expected.families()["shared"].len(), 1);
    assert_eq!(
        expected.bytes(),
        8 * record_bytes(record("family_0", "unique"))
            + record_bytes(record("shared", "deduplicated"))
    );
    drop(store);
    let reopened = Store::open_replica(RealFs::default(), root, cfg_manual(), contract).unwrap();
    assert_eq!(reopened.metric_metadata().unwrap(), expected);
}

#[test]
fn admission_enforces_request_record_family_and_store_budgets() {
    // CrashFs caps each file at 64 KiB, below the size of a full catalog.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
    let exact = "a".repeat((8 << 10) - record_bytes(record("m000", "")));
    let oversized = format!("{exact}a");
    assert!(updates([record("m000", &oversized)]).is_empty());
    for group in 0..16 {
        let families = (0..9)
            .map(|i| format!("m{:03}", group * 9 + i))
            .collect::<Vec<_>>();
        let batch = updates(families.iter().map(|f| record(f, &exact)));
        assert_eq!(batch.iter().count(), 8);
        store.record_metric_metadata(&batch).unwrap();
    }
    let full = store.metric_metadata().unwrap();
    assert_eq!(full.bytes(), 1 << 20);
    assert_eq!(full.families().len(), 128);
    store
        .record_metric_metadata(&updates([record("overflow", "")]))
        .unwrap();
    assert!(Arc::ptr_eq(&store.metric_metadata().unwrap(), &full));
    drop(store);
    let store = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
    assert_eq!(store.metric_metadata().unwrap(), full);

    let root = Path::new("/variants");
    let store = Store::open(CrashFs::new(), root, cfg_manual()).unwrap();
    let variants = (0..9).map(|i| i.to_string()).collect::<Vec<_>>();
    let batch = updates(variants.iter().map(|help| record("variant", help)));
    store.record_metric_metadata(&batch).unwrap();
    let catalog = store.metric_metadata().unwrap();
    assert_eq!(catalog.families()["variant"].len(), 8);
    assert_eq!(catalog.families()["variant"][7].help, "7");
    let novel = record("two", "");
    assert!(!catalog.can_admit(novel, record_bytes(novel) - 1));
    assert!(catalog.can_admit(novel, record_bytes(novel)));
}

#[test]
fn crash_cuts_recover_only_complete_old_or_new_catalog() {
    let root = Path::new("/db");
    let fs = CrashFs::new();
    let store = Store::open(fs.clone(), root, cfg_manual()).unwrap();
    for family in ["first", "second"] {
        let old = store.metric_metadata().unwrap();
        fs.start_recording(16).unwrap();
        store
            .record_metric_metadata(&updates([record(family, "one"), record(family, "two")]))
            .unwrap();
        let new = store.metric_metadata().unwrap();
        let steps = fs.steps();
        assert_eq!(steps.last().unwrap().op, Op::SyncDir);
        for (i, step) in steps.iter().enumerate() {
            for image in step.crash_images(512).unwrap() {
                let recovered = Store::open(image.recover(), root, cfg_manual()).unwrap();
                let actual = recovered.metric_metadata().unwrap();
                assert!(
                    actual == new || (i + 1 < steps.len() && actual == old),
                    "{:?}",
                    step.op
                );
                assert!(recovered.inner.fs.metadata(&root.join(TEMP_NAME)).is_err());
            }
        }
    }
}

#[test]
fn failed_publication_requires_reopen_before_reads_or_retries() {
    for after_rename in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let initial = updates([record("confirmed", "")]);
        let incoming = updates([record("new", "")]);
        let store = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
        store.record_metric_metadata(&initial).unwrap();
        drop(store);

        let rule = if after_rename {
            // MANIFEST, catalog, data dir and WAL dir each sync root once on open.
            Rule {
                nth: Some(5),
                ..Rule::once(
                    Op::SyncDir,
                    PathMatch::Exact(root.into()),
                    Action::SyncFailure,
                )
            }
        } else {
            Rule::once(
                Op::WriteAt,
                PathMatch::Exact(root.join(TEMP_NAME)),
                Action::TornWrite(5),
            )
        };
        let fs = FaultFs::new(RealFs::default(), 0, vec![rule]).unwrap();
        let store = Store::open(fs.clone(), root, cfg_manual()).unwrap();
        assert!(fs.faults().is_empty());
        let snapshot = store.metric_metadata().unwrap();
        assert!(matches!(
            store.record_metric_metadata(&incoming),
            Err(Error::Io(_))
        ));
        assert_eq!(fs.faults().len(), 1);
        assert_eq!(root.join(TEMP_NAME).exists(), !after_rename);
        assert!(!snapshot.families().contains_key("new"));
        assert!(matches!(store.metric_metadata(), Err(Error::Failed(_))));
        for retry in [&initial, &incoming, &Updates::default()] {
            assert!(matches!(
                store.record_metric_metadata(retry),
                Err(Error::Failed(_))
            ));
        }
        drop(store);

        let recovered = Store::open(RealFs::default(), root, cfg_manual()).unwrap();
        let current = recovered.metric_metadata().unwrap();
        assert!(current.families().contains_key("confirmed"));
        assert_eq!(current.families().contains_key("new"), after_rename);
        assert!(!root.join(TEMP_NAME).exists());
        recovered.record_metric_metadata(&incoming).unwrap();
        assert!(recovered
            .metric_metadata()
            .unwrap()
            .families()
            .contains_key("new"));
    }
}

#[test]
fn open_rejects_corrupt_oversized_and_foreign_catalogs() {
    let dir = tempfile::tempdir().unwrap();
    let (root, other) = (dir.path().join("one"), dir.path().join("two"));
    let store = Store::open(RealFs::default(), &root, cfg_manual()).unwrap();
    store
        .record_metric_metadata(&updates([record("some", "")]))
        .unwrap();
    let id = store.store_id();
    drop(store);
    let store = Store::open(RealFs::default(), &other, cfg_manual()).unwrap();
    assert_ne!(store.store_id(), id);
    drop(store);
    let path = root.join(FILE_NAME);
    let valid = std::fs::read(&path).unwrap();
    std::fs::write(other.join(FILE_NAME), &valid).unwrap();
    assert!(matches!(
        Store::open(RealFs::default(), &other, cfg_manual()),
        Err(Error::Corrupt(_))
    ));

    let mut future_version = valid.clone();
    future_version[7] = b'2';
    std::fs::write(&path, future_version).unwrap();
    assert!(matches!(
        Store::open(RealFs::default(), &root, cfg_manual()),
        Err(Error::Corrupt(message)) if message.contains("version")
    ));

    let mut corrupted = valid;
    corrupted[16] ^= 1;
    std::fs::write(&path, corrupted).unwrap();
    assert!(matches!(
        Store::open(RealFs::default(), &root, cfg_manual()),
        Err(Error::Corrupt(_))
    ));
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(2 << 20)
        .unwrap();
    let fs = FaultFs::new(
        RealFs::default(),
        0,
        vec![Rule::once(Op::ReadAt, PathMatch::Exact(path), Action::Eio)],
    )
    .unwrap();
    assert!(matches!(
        Store::open(fs.clone(), &root, cfg_manual()),
        Err(Error::Corrupt(_))
    ));
    assert!(fs.faults().is_empty(), "oversized file reached the read");
}
