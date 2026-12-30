// SPDX-License-Identifier: Apache-2.0

mod crashes;

use super::*;
use crate::control_plane::socket::RaftDisk;
use hourwing_faultfs::{Action, FaultFs, Op, PathMatch, Rule};
use openraft::storage::RaftLogStorageExt;
use openraft::type_config::TypeConfigExt;
use std::fs;

const OLD: &[u8] = include_bytes!("../testdata/openraft-0.9-raft-state.json");
const NEXT: VersionRange = VersionRange { min: 1, max: 2 };

fn open(path: &Path) -> CpRaftStore {
    RaftDisk::open_store(path.to_owned(), true, cluster_versions()).unwrap()
}

fn fresh(path: &Path) -> CpRaftStore {
    RaftDisk::open_store(path.to_owned(), false, cluster_versions()).unwrap()
}

fn entry(term: u64, index: u64) -> CpEntry {
    CpEntry {
        log_id: CpLogId::new(CpVote::new_committed(term, 1).leader_id, index),
        payload: EntryPayload::Normal(CpRequest::EnsureRouteKey {
            route_key: format!("route{term}x{index}"),
            shared_k: None,
        }),
    }
}

async fn apply(store: &mut CpRaftStore, entries: Vec<CpEntry>) -> io::Result<()> {
    store
        .apply(futures_util::stream::iter(
            entries.into_iter().map(|e| Ok((e, None))),
        ))
        .await
}

fn assert_same(path: &Path, store: &CpRaftStore) {
    let expected = store.durable_image().unwrap();
    assert_eq!(read_raft_state_image(path).unwrap(), expected);
    assert_eq!(open(path).durable_image().unwrap(), expected);
}

fn monitor(ops: &[Op]) -> FaultFs<RealFs> {
    let rules = ops
        .iter()
        .map(|&op| Rule {
            op,
            path: PathMatch::Any,
            action: Action::Delay(Duration::ZERO),
            nth: None,
            one_in: 1,
        })
        .collect();
    FaultFs::new(RealFs::default(), 0, rules).unwrap()
}

#[tokio::test]
async fn ordinary_operations_write_one_small_synced_frame_and_never_publish_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MANIFEST);
    fs::write(&path, OLD).unwrap();
    let fs = monitor(&[
        Op::WriteAt,
        Op::SyncAll,
        Op::SyncData,
        Op::Rename,
        Op::SyncDir,
        Op::SetLen,
        Op::Unlink,
        Op::Open,
        Op::Append,
    ]);
    let mut store =
        RaftDisk::open_with_faults(fs.clone(), path.clone(), true, cluster_versions()).unwrap();
    let start = fs.faults().len();
    let manifest = fs::read(&path).unwrap();
    let segment = segment_path(&path, 1).unwrap();
    let mut end = fs::metadata(&segment).unwrap().len();
    let mut totals = [0u64; 5];
    let mut largest = 0;
    let image_size = store.durable_image().unwrap().len() as u64;
    let mut record = |kind: usize| {
        let next = fs::metadata(&segment).unwrap().len();
        let bytes = next - end;
        assert!(
            bytes > 0 && bytes < image_size / 4,
            "operation {kind}: {bytes} vs {image_size}"
        );
        largest = largest.max(bytes);
        totals[kind] += bytes;
        end = next;
    };
    for i in 1..=32 {
        let change = entry(1, 22 + i);
        let id = change.log_id;
        store.blocking_append([change.clone()]).await.unwrap();
        record(0);
        store.save_committed(Some(id)).await.unwrap();
        record(1);
        apply(&mut store, vec![change]).await.unwrap();
        record(2);
        if i % 16 == 0 {
            let snapshot = store.build_snapshot().await.unwrap();
            assert_eq!(snapshot.meta.last_log_id, Some(id));
            record(3);
            store.purge(id).await.unwrap();
            record(4);
        }
    }
    let events = fs.faults();
    let operations = &events[start..];
    assert_eq!(operations.len(), 2 * (32 * 3 + 4));
    for pair in operations.chunks_exact(2) {
        assert_eq!(pair[0].op, Op::WriteAt);
        assert_eq!(pair[1].op, Op::SyncAll);
        assert!(pair.iter().all(|e| e.path == segment));
    }
    assert_eq!(fs::read(&path).unwrap(), manifest);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    assert_eq!(store.catalog_snapshot().route_key_to_scope.len(), 52);
    println!("ordinary append=32 commit=32 apply=32 build=2 purge=2 writes={} syncs={} renames=0 dir_syncs=0 bytes={totals:?} largest={largest} initial_image={image_size}", operations.len()/2, operations.len()/2);
    assert_same(&path, &store);
}

#[tokio::test]
async fn rotation_is_bounded_and_can_restart_without_the_previous_generation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MANIFEST);
    let fs = monitor(&[Op::Rename, Op::Unlink, Op::SyncDir]);
    let mut store =
        RaftDisk::open_with_faults(fs.clone(), path.clone(), false, cluster_versions()).unwrap();
    let old_manifest = fs::read(&path).unwrap();
    let first = segment_path(&path, 1).unwrap();
    let second = segment_path(&path, 2).unwrap();
    let start = fs.faults().len();
    for term in 1..=MAX_RECORDS {
        store.save_vote(&CpVote::new(term, 2)).await.unwrap();
    }
    assert_eq!(fs.faults().len(), start);
    let bytes = fs::read(&first).unwrap();
    assert_same(&path, &store);
    let newest = CpVote::new_committed(MAX_RECORDS + 1, 2);
    store.save_vote(&newest).await.unwrap();
    store
        .blocking_append([entry(MAX_RECORDS + 1, 0)])
        .await
        .unwrap();
    let events = fs.faults();
    let ops: Vec<_> = events[start..].iter().map(|e| e.op).collect();
    assert_eq!(
        ops,
        [
            Op::SyncDir,
            Op::SyncDir,
            Op::Rename,
            Op::SyncDir,
            Op::Unlink,
            Op::SyncDir
        ]
    );
    println!("rotation records_before={MAX_RECORDS} checkpoint_renames=1 reclaimed=1 dir_syncs=4");
    assert!(!first.exists() && second.exists());
    assert_same(&path, &store);
    let mut resumed = open(&path);
    assert_eq!(resumed.read_vote().await.unwrap(), Some(newest));
    assert!(resumed.save_vote(&CpVote::new(1, 1)).await.is_err());
    assert_eq!(resumed.read_vote().await.unwrap(), Some(newest));
    assert_same(&path, &resumed);

    // A stale manifest must never select a retired generation. A genuine
    // leftover may be reclaimed only after validating the active generation.
    let current = fs::read(&path).unwrap();
    fs::write(&path, &old_manifest).unwrap();
    reject(&path);
    fs::write(&first, &bytes).unwrap();
    reject(&path);
    fs::write(&path, &current).unwrap();
    let active = fs::read(&second).unwrap();
    fs::write(&second, &bytes).unwrap();
    reject(&path);
    fs::write(&second, active).unwrap();
    assert_eq!(
        read_raft_state_image(&path).unwrap(),
        resumed.durable_image().unwrap()
    );
    assert!(first.exists());
    assert_same(&path, &resumed);
    assert!(!first.exists());
}

#[tokio::test]
async fn suffix_replacement_membership_install_and_purge_replay_the_exact_image() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MANIFEST);
    let mut store = fresh(&path);
    let voters = BTreeSet::from([1, 2, 3]);
    let mut membership = entry(1, 0);
    membership.payload = EntryPayload::Membership(openraft::Membership::new_with_defaults(
        vec![voters.clone()],
        voters,
    ));
    let committed = entry(1, 1);
    let discarded = entry(1, 2);
    store.save_vote(&CpVote::new_committed(1, 1)).await.unwrap();
    store
        .blocking_append([membership.clone(), committed.clone(), discarded.clone()])
        .await
        .unwrap();
    store.save_committed(Some(committed.log_id)).await.unwrap();
    assert_same(&path, &store);
    let mut store = open(&path);
    assert_eq!(store.applied_state().await.unwrap().0, None);
    apply(&mut store, vec![membership.clone(), committed.clone()])
        .await
        .unwrap();
    store.truncate_after(Some(committed.log_id)).await.unwrap();
    assert_same(&path, &store);
    let mut store = open(&path);
    assert_eq!(
        store.try_get_log_entries(0..).await.unwrap(),
        [membership, committed]
    );
    store.save_vote(&CpVote::new_committed(2, 1)).await.unwrap();
    let replacement = entry(2, 2);
    store.blocking_append([replacement.clone()]).await.unwrap();
    store
        .save_committed(Some(replacement.log_id))
        .await
        .unwrap();
    apply(&mut store, vec![replacement.clone()]).await.unwrap();
    let snapshot = store.build_snapshot().await.unwrap();
    store.purge(replacement.log_id).await.unwrap();
    assert_same(&path, &store);
    let catalog = open(&path).catalog_snapshot();
    assert!(!catalog.route_key_to_scope.contains_key("route1x2"));
    assert!(catalog.route_key_to_scope.contains_key("route2x2"));

    let peer_dir = tempfile::tempdir().unwrap();
    let peer_path = peer_dir.path().join(MANIFEST);
    let mut peer = fresh(&peer_path);
    peer.install_snapshot(&snapshot.meta, snapshot.snapshot.clone())
        .await
        .unwrap();
    peer.purge(replacement.log_id).await.unwrap();
    assert_same(&peer_path, &peer);
    let mut restarted = open(&peer_path);
    assert_eq!(restarted.snapshots_installed(), 1);
    assert_eq!(restarted.catalog_snapshot(), catalog);
    assert_eq!(
        restarted
            .get_current_snapshot()
            .await
            .unwrap()
            .unwrap()
            .snapshot,
        snapshot.snapshot
    );
    assert_eq!(
        restarted.applied_state().await.unwrap(),
        store.applied_state().await.unwrap()
    );
    assert_eq!(
        restarted.get_log_state().await.unwrap().last_purged_log_id,
        Some(replacement.log_id)
    );
}

#[test]
fn migration_is_one_way_and_inspection_does_not_create_or_replace_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MANIFEST);
    fs::write(&path, OLD).unwrap();
    let legacy = read_raft_state_image(&path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), OLD);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    let store = open(&path);
    assert_eq!(store.durable_image().unwrap(), legacy);
    let manifest = fs::read(&path).unwrap();
    let segment = segment_path(&path, 1).unwrap();
    let file = fs::read(&segment).unwrap();
    // The pre-WAL loader probes the top-level catalog before decoding.
    assert!(upgrade::probe_cluster_version(&manifest).is_err());
    assert!(serde_json::from_slice::<CpStoreInner>(&manifest).is_err());
    assert_eq!(read_raft_state_image(&path).unwrap(), legacy);
    assert_eq!(fs::read(&path).unwrap(), manifest);
    assert_eq!(fs::read(&segment).unwrap(), file);

    fs::write(&path, OLD).unwrap();
    reject(&path);
    fs::remove_file(&path).unwrap();
    assert!(RaftDisk::open_store(path.clone(), false, cluster_versions()).is_err());
    fs::write(&path, &manifest).unwrap();
    fs::remove_file(&segment).unwrap();
    reject(&path);
    fs::write(&segment, &file).unwrap();
    for name in [
        "raft-wal-1.log",
        "raft-wal-invalid",
        "RAFT-WAL-00000000000000000008.LOG",
        "Raft-State.pending",
        "raft-state.next",
        "raft-wal-00000000000000000009.log",
    ] {
        let unknown = dir.path().join(name);
        fs::write(&unknown, &file).unwrap();
        reject(&path);
        fs::remove_file(unknown).unwrap();
    }
    for key in [
        "hourwing_raft_wal",
        "generation",
        "catalog",
        "path",
        "checkpoint",
    ] {
        let mut value: serde_json::Value = serde_json::from_slice(&manifest).unwrap();
        value[key] = match key {
            "hourwing_raft_wal" => 2.into(),
            "generation" => 0.into(),
            "path" => "../untrusted".into(),
            _ => "invalid".into(),
        };
        fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        reject(&path);
    }
    fs::write(&path, &manifest).unwrap();
    let mut mixed: serde_json::Value = serde_json::from_slice(OLD).unwrap();
    mixed["hourwing_raft_wal"] = 1.into();
    fs::write(&path, serde_json::to_vec(&mixed).unwrap()).unwrap();
    reject(&path);
    fs::write(&path, manifest).unwrap();
    assert_same(&path, &store);
}

fn reject(path: &Path) {
    let before = inventory(path);
    assert!(read_raft_state_image(path).is_err());
    assert!(
        recovery::inspect_live(&RealFs::default(), path, cluster_versions(), || {
            panic!("corruption must not request a new sample")
        })
        .is_err()
    );
    assert_eq!(inventory(path), before);
    assert!(RaftDisk::open_store(path.to_owned(), true, cluster_versions()).is_err());
    assert_eq!(inventory(path), before);
}

fn inventory(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|e| {
            let path = e.unwrap().path();
            let bytes = if path.is_symlink() {
                fs::read_link(&path)
                    .unwrap()
                    .as_os_str()
                    .as_encoded_bytes()
                    .to_vec()
            } else {
                fs::read(&path).unwrap()
            };
            (path, bytes)
        })
        .collect()
}

#[cfg(unix)]
#[test]
fn no_node_manifest_or_segment_symlinks_and_no_caller_chosen_basename() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let external = tempfile::tempdir().unwrap();
    let path = dir.path().join(MANIFEST);
    let store = fresh(&path);
    let link = external.path().join("node");
    symlink(dir.path(), &link).unwrap();
    assert!(read_raft_state_image(&link.join(MANIFEST)).is_err());
    let other = dir.path().join("other.json");
    fs::write(&other, OLD).unwrap();
    assert!(read_raft_state_image(&other).is_err());
    for file in [&path, &segment_path(&path, 1).unwrap()] {
        let target = external.path().join("target");
        fs::rename(file, &target).unwrap();
        symlink(&target, file).unwrap();
        reject(&path);
        fs::remove_file(file).unwrap();
        fs::rename(&target, file).unwrap();
        fs::hard_link(file, &target).unwrap();
        assert!(read_raft_state_image(&path).is_err());
        fs::remove_file(&target).unwrap();
    }
    assert_same(&path, &store);
}

#[tokio::test]
async fn bad_checksums_missing_middle_frames_and_foreign_segments_are_fatal_even_at_eof() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MANIFEST);
    let segment = segment_path(&path, 1).unwrap();
    let mut store = fresh(&path);
    let mut offsets = vec![HEADER];
    for term in 1..=3 {
        store.save_vote(&CpVote::new(term, 2)).await.unwrap();
        offsets.push(fs::metadata(&segment).unwrap().len() as usize);
    }
    let original = fs::read(&segment).unwrap();
    // Header version, length, CRC, body in the middle, body at the end.
    for at in [
        0,
        offsets[2] + 16,
        offsets[2] + 30,
        offsets[2] - 1,
        offsets[3] - 1,
    ] {
        let mut data = original.clone();
        data[at] ^= 1;
        fs::write(&segment, data).unwrap();
        reject(&path);
    }
    let mut gap = original.clone();
    gap.drain(offsets[1]..offsets[2]);
    fs::write(&segment, gap).unwrap();
    reject(&path);
    let mut duplicate = original.clone();
    duplicate.extend_from_slice(&original[offsets[2]..]);
    fs::write(&segment, duplicate).unwrap();
    reject(&path);
    let other = tempfile::tempdir().unwrap();
    let peer = other.path().join(MANIFEST);
    fresh(&peer).save_vote(&CpVote::new(1, 2)).await.unwrap();
    let foreign = fs::read(segment_path(&peer, 1).unwrap()).unwrap();
    fs::write(&segment, &foreign).unwrap();
    reject(&path);
    fs::write(&segment, [&original[..HEADER], &foreign[HEADER..]].concat()).unwrap();
    reject(&path);
    fs::write(&segment, original).unwrap();
    assert_same(&path, &store);
}
