use super::*;
use crate::cluster_store::{ClusterConfig, ClusterStore, CommitRecord, Member};
use crate::WriteProtocol;
use hourwing_faultfs::{protocol::ensure_dir_durable, Action, FaultFs, Op, PathMatch, Rule};
use hourwing_remote::{encode_series, Sample};
use std::os::unix::fs::symlink;

fn protobuf() -> RawWrite {
    let mut payload = Vec::new();
    encode_series(
        &mut payload,
        &[("__name__", "archive_sample")],
        &[Sample {
            timestamp: 1,
            value: 2.0,
        }],
    );
    // Unknown protobuf field 15 with a 128 KiB body. Re-encoding the known
    // fields would lose these bytes, so replay has to retain the original body.
    payload.extend([0x7a, 0x80, 0x80, 0x08]);
    payload.resize(payload.len() + 128 * 1024, b'x');
    RawWrite {
        protocol: WriteProtocol::V1,
        payload: payload.into(),
    }
}

struct Fixture {
    root: tempfile::TempDir,
    paths: Paths,
    raw: RawWrite,
    plan: WritePlan,
    journal: Journal,
}

impl Fixture {
    fn new(raw: RawWrite) -> Self {
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        ensure_dir_durable(&fs, &root.path().join(disk::RAW)).unwrap();
        let config = ClusterConfig::new(41, Member::B);
        let mut journal = Journal::new(config);
        let decoded = disk::Decoded::new(&raw).unwrap();
        let plan = decoded.plan(&journal, &raw, &Default::default()).unwrap();
        disk::write_raw(&fs, root.path(), &plan, &raw).unwrap();
        let paths = Paths::new(&fs, root.path(), plan.sequence).unwrap();
        let receipt = |member: Member| crate::cluster_store::MemberReceipt {
            member,
            epoch: plan.epoch,
            sequence: plan.sequence,
            digest: plan.digest,
            shards: std::array::from_fn(|shard| crate::cluster_store::ShardReceipt {
                store_id: config.store_ids[member as usize][shard],
                last_lsn: None,
                durable_exclusive: None,
                metadata_bytes: 0,
                metadata_digest: [0; 32],
                shard_digest: plan.shards[shard].digest,
            }),
        };
        let record = CommitRecord::new(plan.clone(), receipt(Member::B), receipt(Member::A));
        journal.install(journal.state().clone(), journal.seal, Some(record));
        Self {
            root,
            paths,
            raw,
            plan,
            journal,
        }
    }

    fn compact(&self) -> Result<CompactOutcome> {
        compact(
            &RealFs::default(),
            self.root.path(),
            &self.journal,
            &self.plan,
        )
    }

    fn read(&self, plan: &WritePlan) -> Result<RawWrite> {
        disk::read_raw(&RealFs::default(), self.root.path(), plan)
    }
}

#[test]
fn names_accept_only_canonical_nonzero_sequences() {
    for (name, expected) in [
        ("00000000000000000001.pb", Some(RawName::Loose(1))),
        ("00000000000000000001.pb.zst", Some(RawName::Compressed(1))),
        ("00000000000000000001.pb.zst.tmp", Some(RawName::Staged(1))),
        (
            "18446744073709551615.pb.zst",
            Some(RawName::Compressed(u64::MAX)),
        ),
        ("raw.tmp", Some(RawName::WriteTemp)),
        ("00000000000000000000.pb", None),
        ("18446744073709551616.pb", None),
        ("+0000000000000000001.pb", None),
        ("1.pb.zst", None),
        ("00000000000000000001.pb.zst.bak", None),
    ] {
        assert_eq!(parse_name(OsStr::new(name)), expected, "{name}");
    }
}

#[test]
fn compression_recovers_at_each_publication_boundary() {
    for cut in 0..7 {
        let fixture = Fixture::new(protobuf());
        let Paths {
            dir,
            loose,
            compressed,
            staged,
        } = &fixture.paths;
        let (op, path, action) = match cut {
            0 => (Op::WriteAt, staged, Action::TornWrite(5)),
            1 => (Op::ReadAt, staged, Action::Eio),
            2 => (Op::SyncAll, staged, Action::SyncFailure),
            3 => (Op::Rename, staged, Action::Eio),
            4 => (Op::SyncDir, dir, Action::SyncFailure),
            5 => (Op::Unlink, loose, Action::Eio),
            _ => (Op::SyncDir, dir, Action::SyncFailure),
        };
        let mut rule = Rule::once(op, PathMatch::Exact(path.clone()), action);
        if cut == 6 {
            rule.nth = Some(2);
        }
        let fault = FaultFs::new(RealFs::default(), 0, vec![rule]).unwrap();
        assert!(compact_raw(&fault, fixture.root.path(), &fixture.plan).is_err());
        assert_eq!(fault.faults().len(), 1);
        assert_eq!(loose.exists(), cut < 6, "cut {cut}");
        assert_eq!(compressed.exists(), cut >= 4, "cut {cut}");
        assert_eq!(staged.exists(), cut < 4, "cut {cut}");
        assert_eq!(fixture.read(&fixture.plan).unwrap(), fixture.raw);
        let outcome = fixture.compact().unwrap();
        if cut < 6 {
            let CompactOutcome::Compacted { loose, compressed } = outcome else {
                panic!("cut {cut}: {outcome:?}");
            };
            assert!(compressed.len < loose.len);
            assert!(compressed.allocated < loose.allocated);
        } else {
            assert_eq!(outcome, CompactOutcome::AlreadyCompressed);
        }
        assert_eq!(fixture.read(&fixture.plan).unwrap(), fixture.raw);
        assert!(!loose.exists());
        assert!(!staged.exists());
        assert_eq!(
            fixture.compact().unwrap(),
            CompactOutcome::AlreadyCompressed
        );
    }
}

#[test]
fn published_corruption_fails_even_with_an_intact_loose_copy() {
    let fixture = Fixture::new(protobuf());
    let valid = encode(&fixture.raw.payload).unwrap();
    let mut bad_checksum = valid.clone();
    *bad_checksum.last_mut().unwrap() ^= 1;
    let mut trailing = valid.clone();
    trailing.push(0);
    let mut concatenated = valid.clone();
    concatenated.extend(encode(&[]).unwrap());
    let mut skippable_prefix = vec![0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0];
    skippable_prefix.extend(&valid);
    let mut other_payload = fixture.raw.payload.to_vec();
    *other_payload.last_mut().unwrap() ^= 1;
    for encoded in [
        bad_checksum,
        trailing,
        concatenated,
        skippable_prefix,
        valid[..valid.len() - 1].to_vec(),
        encode(&other_payload).unwrap(),
    ] {
        fs::write(&fixture.paths.compressed, &encoded).unwrap();
        assert!(fixture.read(&fixture.plan).is_err());
        assert!(fixture.compact().is_err());
        assert_eq!(fs::read(&fixture.paths.compressed).unwrap(), encoded);
        assert_eq!(
            fs::read(&fixture.paths.loose).unwrap().as_slice(),
            &fixture.raw.payload[..]
        );
    }
    fs::write(&fixture.paths.compressed, &valid).unwrap();
    fs::write(&fixture.paths.loose, b"damaged loose copy").unwrap();
    assert!(fixture.read(&fixture.plan).is_err());
    assert!(fixture.compact().is_err());
    assert!(fixture.paths.loose.exists());
}

#[test]
fn compressed_input_length_window_and_protocol_are_checked() {
    let fixture = Fixture::new(RawWrite {
        protocol: WriteProtocol::V1,
        payload: Vec::from([0x78, 0x01]).into(),
    });
    fs::remove_file(&fixture.paths.loose).unwrap();
    // Normal frame with a four-byte content size and a raw last block. Alter
    // only the exponent/mantissa to exceed the window while keeping output tiny.
    let mut encoded = ZSTD_MAGIC.to_vec();
    encoded.extend([
        0x80,
        WINDOW_DESCRIPTOR_MAX,
        2,
        0,
        0,
        0,
        0x11,
        0,
        0,
        0x78,
        0x01,
    ]);
    fs::write(&fixture.paths.compressed, &encoded).unwrap();
    assert_eq!(fixture.read(&fixture.plan).unwrap(), fixture.raw);
    let wrong_protocol = WritePlan {
        protocol: WriteProtocol::V2,
        ..fixture.plan.clone()
    };
    assert!(fixture.read(&wrong_protocol).is_err());
    for raw_len in [0, 1, 3, MAX_RAW_BYTES + 1] {
        let wrong_length = WritePlan {
            raw_len,
            ..fixture.plan.clone()
        };
        assert!(fixture.read(&wrong_length).is_err());
    }
    encoded[5] += 1;
    fs::write(&fixture.paths.compressed, &encoded).unwrap();
    assert!(fixture.read(&fixture.plan).is_err());
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&fixture.paths.compressed)
        .unwrap();
    file.set_len(MAX_RAW_BYTES as u64 + 1).unwrap();
    assert!(fixture.read(&fixture.plan).is_err());
}

#[test]
fn unrelated_temporary_and_nonregular_files_are_preserved() {
    let fixture = Fixture::new(protobuf());
    let staged = &fixture.paths.staged;
    let compressed = &fixture.paths.compressed;
    let user_bytes = b"unrelated temporary file";
    fs::write(staged, user_bytes).unwrap();
    assert_eq!(fixture.read(&fixture.plan).unwrap(), fixture.raw);
    assert!(fixture.compact().is_err());
    assert_eq!(fs::read(staged).unwrap(), user_bytes);
    fs::remove_file(staged).unwrap();
    symlink(&fixture.paths.loose, staged).unwrap();
    assert!(fixture.compact().is_err());
    assert!(fs::symlink_metadata(staged).unwrap().is_symlink());
    symlink(&fixture.paths.loose, compressed).unwrap();
    assert!(fixture.read(&fixture.plan).is_err());
    assert!(fixture.compact().is_err());
    assert!(fs::symlink_metadata(compressed).unwrap().is_symlink());
    assert!(fixture.paths.loose.exists());
}

#[test]
fn no_logical_or_allocated_savings_leaves_loose_file() {
    for payload in [vec![0x78, 0x01], [0x78, 0x01].repeat(100)] {
        let fixture = Fixture::new(RawWrite {
            protocol: WriteProtocol::V1,
            payload: payload.into(),
        });
        let before = sizes(fixture.root.path(), fixture.plan.sequence).unwrap();
        let inode = fs::metadata(&fixture.paths.loose).unwrap().ino();
        assert_eq!(fixture.compact().unwrap(), CompactOutcome::NoSavings);
        assert_eq!(
            sizes(fixture.root.path(), fixture.plan.sequence).unwrap(),
            before
        );
        assert_eq!(fs::metadata(&fixture.paths.loose).unwrap().ino(), inode);
        assert!(!fixture.paths.staged.exists());
    }
    let fixture = Fixture::new(protobuf());
    fs::hard_link(
        &fixture.paths.loose,
        fixture.root.path().join("other-user-link"),
    )
    .unwrap();
    assert_eq!(fixture.compact().unwrap(), CompactOutcome::NoSavings);
    assert!(fixture.paths.loose.exists());
    assert!(!fixture.paths.compressed.exists());
}

#[test]
fn pending_and_witness_only_records_are_ineligible() {
    let fixture = Fixture::new(protobuf());
    let mut pending = Journal::new(fixture.journal.config);
    let mut state = pending.state().clone();
    state.pending = Some(crate::cluster_store::Intent {
        plan: fixture.plan.clone(),
        local: Some(fixture.journal.commits[0].primary.clone()),
        prepared: Some(fixture.journal.commits[0].clone()),
    });
    pending.install(state, pending.seal, None);
    let mut witness = Journal::new(ClusterConfig {
        member: Member::C,
        ..fixture.journal.config
    });
    witness.install(
        witness.state().clone(),
        witness.seal,
        Some(fixture.journal.commits[0].clone()),
    );
    for journal in [&pending, &witness] {
        assert_eq!(
            compact(
                &RealFs::default(),
                fixture.root.path(),
                journal,
                &fixture.plan
            )
            .unwrap(),
            CompactOutcome::Ineligible,
        );
    }
    let mut forged = fixture.plan.clone();
    forged.digest[0] ^= 1;
    assert_eq!(
        compact(
            &RealFs::default(),
            fixture.root.path(),
            &fixture.journal,
            &forged
        )
        .unwrap(),
        CompactOutcome::Ineligible,
    );
    assert!(fixture.paths.loose.exists());
    assert!(!fixture.paths.compressed.exists());
    assert!(!fixture.paths.staged.exists());
}

#[test]
fn stopped_b_archive_reopens_for_normal_reads_and_fenced_c_backfill() {
    let dir = tempfile::tempdir().unwrap();
    let open = |member| {
        let root = dir.path().join(format!("{member:?}"));
        let config = ClusterConfig::new(53, member);
        ClusterStore::initialize(&root, config).unwrap();
        ClusterStore::open(&root, config).unwrap()
    };
    let [mut a, mut b, mut c] = [Member::A, Member::B, Member::C].map(open);
    let raw = protobuf();
    let plan = b.begin_write(1, &raw).unwrap();
    let replica = a.replicate(&plan, &raw).unwrap();
    let record = b.prepare_commit(&plan, &replica).unwrap();
    a.publish(&record).unwrap();
    let witnessed = c.record_commit(&record).unwrap();
    b.finish_commit(&record, &witnessed).unwrap();
    let fence = b.begin_fence().unwrap();
    let witnessed = c.record_fence(&fence).unwrap();
    b.finish_fence(&fence, &witnessed).unwrap();
    b.close().unwrap();
    drop(b);

    let root = dir.path().join("B");
    let config = ClusterConfig::new(53, Member::B);
    let real = RealFs::default();
    let lock = real.lock_exclusive(&root.join("LOCK")).unwrap();
    let journal = disk::read_journal(&root, config).unwrap();
    assert!(matches!(
        compact(&real, &root, &journal, &plan).unwrap(),
        CompactOutcome::Compacted { .. }
    ));
    let paths = Paths::new(&real, &root, plan.sequence).unwrap();
    assert!(!paths.loose.exists());
    // Ordinary open may see a leftover staging file alongside a valid publication.
    fs::write(&paths.staged, b"retain staging evidence").unwrap();
    drop(lock);

    let b = ClusterStore::open(&root, config).unwrap();
    assert_eq!(b.committed_retry(2, &raw).unwrap(), Some(record.clone()));
    assert_eq!(fs::read(&paths.staged).unwrap(), b"retain staging evidence");
    let source = b.history_source(plan.sequence).unwrap();
    let backfill = source.read().unwrap();
    assert_eq!(backfill, raw);
    c.enable_history_repair().unwrap();
    let step = c.history_step().unwrap().unwrap();
    let repair = c.history_repair().unwrap();
    repair.apply(step, Some((fence, record, backfill))).unwrap();
    assert_eq!(repair.progress().unwrap(), plan.sequence);
    drop(repair);

    c.close().unwrap();
    drop(c);
    let c_root = dir.path().join("C");
    let c_config = ClusterConfig::new(53, Member::C);
    let lock = real.lock_exclusive(&c_root.join("LOCK")).unwrap();
    let journal = disk::read_journal(&c_root, c_config).unwrap();
    let projection =
        crate::cluster_store::history_disk::Projection::open_existing(&c_root, &journal)
            .unwrap()
            .unwrap();
    let projection_root = projection.archive_root();
    assert_eq!(
        compact_history(&real, projection_root, &journal, &plan, 0).unwrap(),
        CompactOutcome::Ineligible,
    );
    assert!(matches!(
        compact_history(
            &real,
            projection_root,
            &journal,
            &plan,
            projection.progress.through_sequence
        )
        .unwrap(),
        CompactOutcome::Compacted { .. }
    ));
    projection.close().unwrap();
    drop(projection);
    drop(lock);

    let mut c = ClusterStore::open(&c_root, c_config).unwrap();
    c.enable_history_repair().unwrap();
    assert_eq!(
        c.history_repair().unwrap().progress().unwrap(),
        plan.sequence
    );
    b.close().unwrap();
    c.close().unwrap();
    a.close().unwrap();
}
