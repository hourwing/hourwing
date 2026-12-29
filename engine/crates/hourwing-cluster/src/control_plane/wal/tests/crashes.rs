// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_faultfs::CrashFs;

fn inject(op: Op, nth: u64, action: Action) -> FaultFs<RealFs> {
    let mut rule = Rule::once(op, PathMatch::Any, action);
    rule.nth = Some(nth);
    FaultFs::new(RealFs::default(), 0, vec![rule]).unwrap()
}

#[tokio::test]
async fn torn_append_never_acknowledges_and_only_startup_can_trim_the_prefix() {
    for prefix in [1, 15, 31, 32, 39] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(MANIFEST);
        let segment = segment_path(&path, 1).unwrap();
        let mut store = fresh(&path);
        let vote = CpVote::new_committed(1, 1);
        store.save_vote(&vote).await.unwrap();
        let first = entry(1, 0);
        store.blocking_append([first.clone()]).await.unwrap();
        store.save_committed(Some(first.log_id)).await.unwrap();
        apply(&mut store, vec![first]).await.unwrap();
        let before = store.durable_image().unwrap();
        let intact = fs::read(&segment).unwrap();
        let fs = inject(Op::WriteAt, 1, Action::TornWrite(prefix));
        let mut broken =
            RaftDisk::open_with_faults(fs, path.clone(), true, cluster_versions()).unwrap();
        let (tx, response) = CpTypeConfig::oneshot();
        let next = entry(1, 1);
        assert!(broken
            .append([next.clone()], IOFlushed::signal(tx))
            .await
            .is_err());
        assert!(!matches!(response.await, Ok(Ok(()))));
        assert!(broken.durable_image().is_err());
        assert!(!broken.inner.read().log.contains_key(&1));
        assert!(broken.save_vote(&vote).await.is_err());
        assert!(broken.save_vote(&CpVote::new(2, 1)).await.is_err());
        assert!(broken
            .save_committed(Some(entry(1, 0).log_id))
            .await
            .is_err());
        let torn = fs::read(&segment).unwrap();
        assert_eq!(torn.len(), intact.len() + prefix);
        assert!(read_raft_state_image(&path)
            .unwrap_err()
            .contains("incomplete"));
        assert_eq!(fs::read(&segment).unwrap(), torn);
        let mut recovered = open(&path);
        assert_eq!(recovered.durable_image().unwrap(), before);
        assert_eq!(fs::read(&segment).unwrap(), intact);
        recovered.blocking_append([next]).await.unwrap();
        assert_same(&path, &recovered);
    }
}

#[tokio::test]
async fn complete_but_failed_sync_stops_publication_even_when_bytes_are_visible() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MANIFEST);
    let mut store = fresh(&path);
    let committed = entry(1, 0);
    store.blocking_append([committed.clone()]).await.unwrap();
    store.save_committed(Some(committed.log_id)).await.unwrap();
    // Open stabilizes the segment and manifest. Fail the next barrier (apply).
    let fs = inject(Op::SyncAll, 3, Action::SyncFailure);
    let mut failed =
        RaftDisk::open_with_faults(fs.clone(), path.clone(), true, cluster_versions()).unwrap();
    assert!(apply(&mut failed, vec![committed.clone()]).await.is_err());
    assert_eq!(fs.faults().len(), 1);
    assert_eq!(failed.applied_state().await.unwrap().0, None);
    assert_eq!(failed.committed_mutation_count(), 0);
    assert!(failed.durable_image().is_err());
    assert!(failed.build_snapshot().await.is_err());
    assert!(failed.truncate_after(None).await.is_err());
    let visible: CpStoreInner =
        serde_json::from_slice(&read_raft_state_image(&path).unwrap()).unwrap();
    assert_eq!(visible.last_applied_log, Some(committed.log_id));
    assert_eq!(visible.catalog.committed_client_mutations, 1);
    // A process restart has to reestablish durability before serving this frame.
    assert!(RaftDisk::open_with_faults(
        inject(Op::SyncAll, 1, Action::SyncFailure),
        path.clone(),
        true,
        cluster_versions()
    )
    .is_err());
    let mut resumed = open(&path);
    assert_eq!(
        resumed.applied_state().await.unwrap().0,
        Some(committed.log_id)
    );
    assert_eq!(resumed.committed_mutation_count(), 1);
    let fs = inject(Op::SyncAll, 3, Action::SyncFailure);
    let mut failed =
        RaftDisk::open_with_faults(fs, path.clone(), true, cluster_versions()).unwrap();
    let (tx, response) = CpTypeConfig::oneshot();
    assert!(failed
        .append([entry(1, 1)], IOFlushed::signal(tx))
        .await
        .is_err());
    assert!(!matches!(response.await, Ok(Ok(()))));
    assert!(failed.durable_image().is_err());
    assert!(failed.try_get_log_entries(1..).await.unwrap().is_empty());
}

#[test]
fn interrupted_legacy_migration_never_uses_a_segment_without_its_intent() {
    for (op, nth, action) in [
        (Op::WriteAt, 1, Action::TornWrite(5)),
        (Op::SyncAll, 2, Action::SyncFailure),
        (Op::SyncDir, 2, Action::SyncFailure),
        (Op::WriteAt, 2, Action::TornWrite(12)),
        (Op::SyncAll, 3, Action::SyncFailure),
        (Op::SyncDir, 3, Action::SyncFailure),
        (Op::Rename, 1, Action::Eio),
        (Op::SyncDir, 4, Action::SyncFailure),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(MANIFEST);
        fs::write(&path, OLD).unwrap();
        let image = read_raft_state_image(&path).unwrap();
        let fs = inject(op, nth, action);
        assert!(
            RaftDisk::open_with_faults(fs.clone(), path.clone(), true, cluster_versions()).is_err()
        );
        assert_eq!(fs.faults().len(), 1);
        if op == Op::SyncDir && nth == 4 {
            assert_eq!(read_raft_state_image(&path).unwrap(), image);
        } else {
            assert_eq!(fs::read(&path).unwrap(), OLD);
            let before = inventory(&path);
            assert!(read_raft_state_image(&path).is_err());
            assert_eq!(before, inventory(&path));
        }
        if op == Op::Rename {
            // Fail again while discarding a pending segment. The proof of its
            // origin must survive until removal has become durable.
            assert!(RaftDisk::open_with_faults(
                inject(Op::SyncDir, 2, Action::SyncFailure),
                path.clone(),
                true,
                cluster_versions()
            )
            .is_err());
            assert!(path.with_extension("tmp").exists());
        }
        assert_eq!(open(&path).durable_image().unwrap(), image);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
        assert_eq!(read_raft_state_image(&path).unwrap(), image);
    }
    println!("migration injected_phases=8 cleanup_interruptions=1");
}

#[tokio::test]
async fn cluster_version_switch_never_reclaims_the_old_segment_before_publication() {
    for (op, nth, action, installed) in [
        (Op::WriteAt, 1, Action::Enospc, false),
        (Op::SyncAll, 3, Action::SyncFailure, false),
        (Op::SyncDir, 2, Action::SyncFailure, false),
        (Op::WriteAt, 2, Action::TornWrite(9), false),
        (Op::SyncAll, 4, Action::SyncFailure, false),
        (Op::SyncDir, 3, Action::SyncFailure, false),
        (Op::Rename, 1, Action::Eio, false),
        (Op::SyncDir, 4, Action::SyncFailure, true),
        (Op::Unlink, 1, Action::Eio, true),
        (Op::SyncDir, 5, Action::SyncFailure, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(MANIFEST);
        let mut store = fresh(&path);
        let mut raise = entry(1, 0);
        raise.payload = EntryPayload::Normal(CpRequest::RaiseClusterVersion {
            version: 2,
            checked: BTreeSet::new(),
        });
        store.blocking_append([raise.clone()]).await.unwrap();
        store.save_committed(Some(raise.log_id)).await.unwrap();
        let before = store.durable_image().unwrap();
        let fs = inject(op, nth, action);
        let mut failed = RaftDisk::open_with_faults(fs.clone(), path.clone(), true, NEXT).unwrap();
        assert!(apply(&mut failed, vec![raise.clone()]).await.is_err());
        assert_eq!(fs.faults().len(), 1, "{op:?} {nth}");
        assert_eq!(failed.applied_state().await.unwrap().0, None);
        assert!(failed.durable_image().is_err());
        let old = segment_path(&path, 1).unwrap();
        let new = segment_path(&path, 2).unwrap();
        if !installed || nth != 5 {
            assert!(old.exists(), "{op:?} {nth}");
        }
        if installed {
            let evidence = inventory(&path);
            assert!(
                RaftDisk::open_store(path.clone(), true, VersionRange { min: 1, max: 1 })
                    .unwrap_err()
                    .contains("raft-state.json is at cluster version 2")
            );
            assert!(read_raft_state_image(&path).is_err());
            assert_eq!(evidence, inventory(&path));
            assert!(new.exists());
            assert_eq!(
                recovery::inspect(&RealFs::default(), &path, NEXT)
                    .unwrap()
                    .catalog
                    .cluster_version,
                2
            );
        }
        let mut recovered = RaftDisk::open_store(path.clone(), true, NEXT).unwrap();
        assert_eq!(
            recovered.read_committed().await.unwrap(),
            Some(raise.log_id)
        );
        if !installed {
            assert_eq!(recovered.durable_image().unwrap(), before);
            assert!(!new.exists());
            apply(&mut recovered, vec![raise.clone()]).await.unwrap();
        }
        assert_eq!(
            recovered.applied_state().await.unwrap().0,
            Some(raise.log_id)
        );
        assert_eq!(recovered.catalog_snapshot().cluster_version, 2);
        assert_eq!(recovered.committed_mutation_count(), 1);
        assert!(!old.exists() && new.exists());
        recovered
            .save_vote(&CpVote::new_committed(2, 1))
            .await
            .unwrap();
        let reopened = RaftDisk::open_store(path.clone(), true, NEXT).unwrap();
        assert_eq!(
            reopened.durable_image().unwrap(),
            recovered.durable_image().unwrap()
        );
    }
    println!("rotation injected_phases=10");
}

#[test]
fn every_bounded_cold_crash_image_preserves_the_acknowledged_prefix() {
    let fs = CrashFs::new();
    let path = PathBuf::from("/raft-state.json");
    let vote = CpVote::new_committed(1, 1);
    let mut legacy = CpStoreInner {
        vote: Some(vote),
        ..Default::default()
    };
    let old = serde_json::to_vec(&legacy).unwrap();
    protocol::atomic_replace(&fs, Path::new("/old.tmp"), &path, &old).unwrap();
    fs.start_recording(128).unwrap();
    let (mut wal, _) = Wal::open(fs.clone(), path.clone(), true, NEXT).unwrap();
    let mut counts = [0; 3];
    for step in fs.steps() {
        for image in step.crash_images(4096).unwrap() {
            let (_, state) = Wal::open(image.recover(), path.clone(), true, NEXT).unwrap();
            assert_eq!(serde_json::to_vec(&state).unwrap(), old);
            counts[0] += 1;
        }
    }
    fs.start_recording(128).unwrap();
    let next = CpVote::new(2, 2);
    legacy.vote = Some(next);
    wal.persist(&Record::Vote(next), &legacy, None).unwrap();
    for step in fs.steps() {
        for image in step.crash_images(4096).unwrap() {
            let (_, state) = Wal::open(image.recover(), path.clone(), true, NEXT).unwrap();
            assert!([Some(vote), Some(next)].contains(&state.vote));
            if step.op == Op::SyncAll {
                assert_eq!(state.vote, Some(next));
            }
            counts[1] += 1;
        }
    }
    fs.start_recording(128).unwrap();
    legacy.catalog.cluster_version = 2;
    let _segment = Wal::checkpoint(&fs, &path, Some(&wal.active), &legacy, None).unwrap();
    for step in fs.steps() {
        for image in step.crash_images(4096).unwrap() {
            let disk = image.recover();
            let (_, state) = Wal::open(disk.clone(), path.clone(), true, NEXT).unwrap();
            assert_eq!(state.vote, Some(next));
            assert!([1, 2].contains(&state.catalog.cluster_version));
            let (_, reopened) =
                Wal::open(disk.crash_image().recover(), path.clone(), true, NEXT).unwrap();
            assert_eq!(
                serde_json::to_vec(&reopened).unwrap(),
                serde_json::to_vec(&state).unwrap()
            );
            counts[2] += 1;
        }
    }
    assert!(counts.iter().all(|n| *n > 10));
    println!(
        "cold_crash_images migration={} append={} rotation={}",
        counts[0], counts[1], counts[2]
    );
}
