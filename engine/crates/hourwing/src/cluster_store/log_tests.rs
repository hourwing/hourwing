use super::*;
use crate::shards::metadata;
use hourwing_faultfs::{Action, FaultFs, Op, PathMatch, Rule};
use hourwing_remote::{encode_series, Sample};
use std::os::unix::fs::MetadataExt;

fn config(member: Member) -> ClusterConfig {
    ClusterConfig::new(927, member)
}

fn witness_record(
    config: ClusterConfig,
    previous: Digest,
    sequence: u64,
    raw_len: usize,
) -> CommitRecord {
    let digest = hash(b"cluster-segment-test-input", &[&sequence.to_be_bytes()]);
    let plan = WritePlan {
        layout: config.layout(),
        epoch: 1,
        sequence,
        previous,
        digest,
        protocol: WriteProtocol::V1,
        raw_len,
        shards: std::array::from_fn(|shard| {
            let mut write = ShardWrite {
                floats: 1,
                histograms: 0,
                metadata_indices: Vec::new(),
                digest: GENESIS,
            };
            write.digest = write.calculate_digest(shard, digest);
            write
        }),
    };
    let receipt = |member: Member| MemberReceipt {
        member,
        epoch: plan.epoch,
        sequence,
        digest,
        shards: std::array::from_fn(|shard| ShardReceipt {
            store_id: config.store_ids[member.index()][shard],
            last_lsn: Some(sequence),
            durable_exclusive: Some(sequence + 1),
            metadata_bytes: 0,
            metadata_digest: metadata::fingerprint(&Catalog::default()),
            shard_digest: plan.shards[shard].digest,
        }),
    };
    let (primary, replica) = (receipt(Member::B), receipt(Member::A));
    CommitRecord::new(plan, primary, replica)
}

fn witness_prefix(config: ClusterConfig, count: usize, raw_len: usize) -> Vec<CommitRecord> {
    let mut previous = GENESIS;
    (1..=count as u64)
        .map(|sequence| {
            let record = witness_record(config, previous, sequence, raw_len);
            previous = record.chain;
            record
        })
        .collect()
}

fn legacy_witness(root: &Path, count: usize) -> Vec<CommitRecord> {
    let config = config(Member::C);
    ClusterStore::initialize(root, config).unwrap();
    let records = witness_prefix(config, count, 17);
    let legacy = Snapshot {
        format: 1,
        config,
        epoch: 1,
        commits: Cow::Borrowed(&records),
        pending: None,
        fence: None,
        sealed_through: None,
        sealed_digest: None,
        state_digest: None,
    };
    fs::write(root.join(STATE), serde_json::to_vec(&legacy).unwrap()).unwrap();
    records
}

fn segment(root: &Path, start: u64) -> PathBuf {
    root.join(DIR).join(segment_name(start))
}

#[test]
fn full_legacy_witness_crosses_old_limit_and_seals_each_segment_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("C");
    let config = config(Member::C);
    let legacy = legacy_witness(&root, MAX_LEGACY_COMMITS);
    let mut node = ClusterStore::open(&root, config).unwrap();
    assert_eq!(node.status().sequence, 1024);
    assert_eq!(fs::read_dir(root.join(DIR)).unwrap().count(), 0);
    assert_eq!(node.committed_certificate(1).unwrap().unwrap(), legacy[0]);

    let mut previous = legacy.last().unwrap().chain;
    let mut first_sealed = None;
    for sequence in 1025..=1090 {
        let record = witness_record(config, previous, sequence, 17);
        previous = record.chain;
        assert_eq!(node.record_commit(&record).unwrap(), record);
        if sequence == 1025 {
            let bytes = fs::read(segment(&root, 1)).unwrap();
            let inode = fs::metadata(segment(&root, 1)).unwrap().ino();
            first_sealed = Some((bytes, inode));
        }
    }
    let (bytes, inode) = first_sealed.unwrap();
    assert_eq!(fs::read(segment(&root, 1)).unwrap(), bytes);
    assert_eq!(fs::metadata(segment(&root, 1)).unwrap().ino(), inode);
    assert_eq!(fs::read_dir(root.join(DIR)).unwrap().count(), 17);
    let snapshot_bytes = fs::read(root.join(STATE)).unwrap();
    let active: Snapshot<'_> = serde_json::from_slice(&snapshot_bytes).unwrap();
    assert_eq!(active.format, 2);
    assert_eq!(active.sealed_through, Some(1088));
    assert_eq!(active.commits.len(), 2);
    assert_eq!(active.commits[0].plan.sequence, 1089);
    assert_eq!(node.record_commit(&legacy[0]).unwrap(), legacy[0]);
    assert_eq!(fs::read(root.join(STATE)).unwrap(), snapshot_bytes);
    let fence = node.journal.fence_at_head();
    assert_eq!(node.record_fence(&fence).unwrap(), fence);
    assert_eq!(
        ClusterStore::status_at(&root, config).unwrap().sequence,
        1090
    );

    node.close().unwrap();
    drop(node);
    let node = ClusterStore::open(&root, config).unwrap();
    assert_eq!(node.status().fence, Some(fence));
    assert_eq!(node.journal.local_committed_logical_bytes(), 0);
    for through in [0, 63, 64, 65, 1024, 1088, 1090] {
        let totals = node.journal.history_totals(through).unwrap();
        assert_eq!(
            (totals.batches, totals.raw_bytes, totals.points),
            (through, through * 17, through * 2)
        );
    }
    assert!(node.journal.history_totals(1091).is_none());
    assert_eq!(
        node.committed_certificate(1024).unwrap().unwrap(),
        legacy[1023]
    );
}

#[test]
fn interrupted_segment_publication_recovers_the_authoritative_cut() {
    for cut in [0, 1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("C");
        let config = config(Member::C);
        let records = legacy_witness(&root, SEGMENT_COMMITS);
        let record = witness_record(config, records.last().unwrap().chain, 65, 17);
        let fs = RealFs::default();
        let journal = read(&fs, &root, config).unwrap();
        prepare_directory(&fs, &root).unwrap();
        let rule = match cut {
            0 => Rule::once(
                Op::WriteAt,
                PathMatch::Exact(root.join(DIR).join(SEGMENT_TMP)),
                Action::TornWrite(11),
            ),
            1 => Rule::once(
                Op::Rename,
                PathMatch::Exact(root.join(STATE_TMP)),
                Action::Eio,
            ),
            _ => Rule::once(
                Op::SyncDir,
                PathMatch::Exact(root.clone()),
                Action::SyncFailure,
            ),
        };
        let failed = FaultFs::new(fs, 0, vec![rule]).unwrap();
        assert!(publish(&failed, &root, &journal, journal.state(), Some(&record)).is_err());
        let sealed_inode = fs::metadata(segment(&root, 1)).ok().map(|meta| meta.ino());
        assert_eq!(sealed_inode.is_some(), cut != 0);

        let mut recovered = ClusterStore::open(&root, config).unwrap();
        assert_eq!(recovered.status().sequence, if cut == 2 { 65 } else { 64 });
        assert_eq!(
            recovered.committed_certificate(64).unwrap().unwrap(),
            records[63]
        );
        assert_eq!(
            recovered.committed_certificate(65).unwrap().as_ref(),
            (cut == 2).then_some(&record)
        );
        assert!(!root.join(STATE_TMP).exists());
        assert!(!root.join(DIR).join(SEGMENT_TMP).exists());
        assert_eq!(recovered.record_commit(&record).unwrap(), record);
        if let Some(inode) = sealed_inode {
            assert_eq!(fs::metadata(segment(&root, 1)).unwrap().ino(), inode);
        }
        recovered.close().unwrap();
        drop(recovered);
        let reopened = ClusterStore::open(&root, config).unwrap();
        assert_eq!(reopened.committed_certificate(65).unwrap(), Some(record));
    }
}

#[test]
fn lost_swapped_and_corrupt_segments_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("C");
    let config = config(Member::C);
    let records = legacy_witness(&root, SEGMENT_COMMITS * 2);
    let mut node = ClusterStore::open(&root, config).unwrap();
    let record = witness_record(config, records.last().unwrap().chain, 129, 17);
    node.record_commit(&record).unwrap();
    node.close().unwrap();
    drop(node);

    let first = segment(&root, 1);
    let second = segment(&root, 65);
    let first_bytes = fs::read(&first).unwrap();
    let second_bytes = fs::read(&second).unwrap();
    let reject = || {
        assert!(ClusterStore::status_at(&root, config).is_err());
        assert!(ClusterStore::open(&root, config).is_err());
    };
    fs::remove_file(&first).unwrap();
    reject();
    fs::write(&first, &second_bytes).unwrap();
    reject();
    let mut wrong_member: Segment<'_> = serde_json::from_slice(&first_bytes).unwrap();
    wrong_member.member = Member::A;
    fs::write(&first, serde_json::to_vec(&wrong_member).unwrap()).unwrap();
    reject();
    fs::write(&first, &first_bytes).unwrap();
    let mut wrong_bytes = second_bytes.clone();
    wrong_bytes.push(b' ');
    fs::write(&second, wrong_bytes).unwrap();
    reject();
    fs::write(&second, &second_bytes).unwrap();

    // A coherent old snapshot can be inspected while a writer stages a segment.
    // Opening exclusively rejects an orphan that cannot come from that snapshot.
    let orphan = segment(&root, 129);
    fs::write(&orphan, &second_bytes).unwrap();
    assert_eq!(
        ClusterStore::status_at(&root, config).unwrap().sequence,
        129
    );
    assert!(ClusterStore::open(&root, config).is_err());
    assert_eq!(fs::read(&orphan).unwrap(), second_bytes);
    fs::remove_file(orphan).unwrap();

    let node = ClusterStore::open(&root, config).unwrap();
    let moved = root.join("moved-log");
    fs::rename(root.join(DIR), &moved).unwrap();
    fs::create_dir(root.join(DIR)).unwrap();
    assert!(node.checked_status().is_err());
    fs::remove_dir(root.join(DIR)).unwrap();
    fs::rename(moved, root.join(DIR)).unwrap();
    assert_eq!(node.committed_certificate(129).unwrap(), Some(record));
}

fn raw(sequence: i64) -> RawWrite {
    let mut data = Vec::new();
    for name in ["route_0", "route_1"] {
        encode_series(
            &mut data,
            &[("__name__", name)],
            &[Sample {
                timestamp: sequence,
                value: sequence as f64,
            }],
        );
    }
    RawWrite {
        protocol: WriteProtocol::V1,
        payload: data.into(),
    }
}

fn prepare_on_b(node: &mut ClusterStore, raw: &RawWrite) -> CommitRecord {
    let plan = node.begin_write(1, raw).unwrap();
    assert_eq!(plan.shards.each_ref().map(|shard| shard.floats), [1, 1]);
    // This test isolates B's two disks and recovery. Supply matching remote evidence.
    let mut a = node
        .journal
        .pending
        .as_ref()
        .unwrap()
        .local
        .clone()
        .unwrap();
    a.member = Member::A;
    for (shard, store_id) in a
        .shards
        .iter_mut()
        .zip(node.journal.config.store_ids[Member::A.index()])
    {
        shard.store_id = store_id;
    }
    node.prepare_commit(&plan, &a).unwrap()
}

#[test]
fn pending_across_rotation_requires_raw_and_recovers_with_exact_old_retry() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("B");
    let config = config(Member::B);
    ClusterStore::initialize(&root, config).unwrap();
    let mut node = ClusterStore::open(&root, config).unwrap();
    let first = prepare_on_b(&mut node, &raw(1));
    node.finish_commit(&first, &first).unwrap();
    for sequence in 2..=64 {
        let record = prepare_on_b(&mut node, &raw(sequence));
        node.finish_commit(&record, &record).unwrap();
    }
    assert_eq!(fs::read_dir(root.join(DIR)).unwrap().count(), 0);
    let prepared = prepare_on_b(&mut node, &raw(65));
    assert_eq!(node.status().sequence, 64);
    node.close().unwrap();
    drop(node);

    let state_path = root.join(STATE);
    let valid = fs::read(&state_path).unwrap();
    let mut corrupted: Snapshot<'_> = serde_json::from_slice(&valid).unwrap();
    corrupted.pending = None;
    fs::write(&state_path, serde_json::to_vec(&corrupted).unwrap()).unwrap();
    assert!(ClusterStore::status_at(&root, config).is_err());
    assert!(ClusterStore::open(&root, config).is_err());
    fs::write(&state_path, valid).unwrap();

    let path = root.join(disk::RAW).join(disk::raw_name(65));
    let moved = dir.path().join("pending-body");
    fs::rename(&path, &moved).unwrap();
    assert!(ClusterStore::open(&root, config).is_err());
    fs::rename(&moved, &path).unwrap();

    let mut node = ClusterStore::open(&root, config).unwrap();
    assert_eq!(
        node.pending_write().unwrap(),
        Some((prepared.plan.clone(), raw(65)))
    );
    assert_eq!(node.prepared_commit(), Some(prepared.clone()));
    assert_eq!(node.committed_retry(1, &raw(1)).unwrap(), Some(first));
    assert!(node.committed_retry(1, &raw(65)).unwrap().is_none());
    assert_eq!(node.finish_commit(&prepared, &prepared).unwrap(), prepared);
    node.close().unwrap();
    drop(node);
    let node = ClusterStore::open(&root, config).unwrap();
    assert_eq!(node.committed_retry(1, &raw(65)).unwrap(), Some(prepared));
    assert!(node.pending_write().unwrap().is_none());
}

#[test]
fn replay_keeps_the_separate_one_gib_raw_limit() {
    let config = config(Member::B);
    let count = (MAX_LOGICAL_ARCHIVE_BYTES / MAX_RAW_BYTES as u64) as usize;
    let mut records = witness_prefix(config, count, MAX_RAW_BYTES);
    let state = Journal::new(config).state().clone();
    let recovered = Journal::replay(
        config,
        state.clone(),
        Seal::default(),
        [Ok(records.clone())],
    )
    .unwrap();
    assert_eq!(
        recovered.local_committed_logical_bytes(),
        MAX_LOGICAL_ARCHIVE_BYTES
    );
    let extra = witness_record(config, records.last().unwrap().chain, count as u64 + 1, 1);
    let mut pending = state.clone();
    pending.pending = Some(Intent {
        plan: extra.plan.clone(),
        local: None,
        prepared: None,
    });
    assert!(Journal::replay(config, pending, Seal::default(), [Ok(records.clone())]).is_err());
    records.push(extra);
    assert!(Journal::replay(config, state, Seal::default(), [Ok(records)]).is_err());
}

#[test]
fn ac_destination_round_trips_in_a_sealed_witness_journal() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("C");
    let config = config(Member::C);
    let records = legacy_witness(&root, SEGMENT_COMMITS);
    let mut c = ClusterStore::open(&root, config).unwrap();
    let fence = c.journal.fence_at_head_to(3);
    c.record_fence_to(3, &fence).unwrap();
    c.close().unwrap();
    drop(c);

    let bytes = fs::read(root.join(STATE)).unwrap();
    let snapshot: Snapshot<'_> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(snapshot.format, 2);
    assert_eq!(snapshot.sealed_through, Some(SEGMENT_COMMITS as u64));
    assert_eq!(snapshot.fence, Some(fence.clone()));
    let c = ClusterStore::open(&root, config).unwrap();
    assert_eq!(c.status().fence, Some(fence));
    assert_eq!(c.status().epoch, 3);
    assert_eq!(
        c.committed_certificate(SEGMENT_COMMITS as u64)
            .unwrap()
            .as_ref(),
        records.last()
    );
    assert!(!c.status().coverage.complete_history);
}
