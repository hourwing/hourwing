use super::*;
use crate::receipts::Instance;
use crate::replica::Member;
use hourwing_engine::manifest::{Manifest, StreamEpoch};
use hourwing_engine::store::SuccessorBinding;
use sha2::{Digest, Sha256};

#[cfg(debug_assertions)]
fn cross_shard(timestamp: usize) -> Vec<u8> {
    let mut raw = sample(timestamp);
    encode_series(
        &mut raw,
        &[(b"__name__", b"route_1")],
        &[Sample {
            timestamp: timestamp as i64,
            value: timestamp as f64,
        }],
    );
    raw
}

fn prepare(root: &Path, packets: &[Vec<u8>]) -> Value {
    ShardSet::initialize(root).unwrap();
    let shards = ShardSet::open(root).unwrap();
    for packet in packets {
        shards.write(WriteProtocol::V1, packet, None).unwrap();
    }
    shards.close().unwrap();
    drop(shards);

    let proof = ShardSet::fence_secondary(root, 0, 2).unwrap();
    let source = disk_path(root, 0, ReplicaRole::Secondary);
    let mut manifest = Manifest::decode(&fs::read(source.join("MANIFEST")).unwrap()).unwrap();
    let ids = read_layout(&RealFs::default(), root).unwrap().ids;
    let fresh = (1..).find(|id| !ids.contains(id)).unwrap();
    let install = Installation {
        epoch: 2,
        primary: installation(0, ids).secondary,
        secondary: Member {
            instance: Instance {
                node: 5,
                incarnation: 1,
            },
            store_id: fresh,
        },
        stream: 0,
    };

    let covered: Vec<_> = proof["receipts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|receipt| receipt["sha256"].as_str().unwrap())
        .collect();
    let cut = if covered.is_empty() {
        manifest.successor_empty_seed = true;
        proof["durable_exclusive"].as_u64().unwrap()
    } else {
        manifest.replay_from
    };
    let seed = crate::fence::hex(&[0x2a; 32]);
    let genesis = crate::fence::hex(&[0x1b; 32]);
    let hashes = serde_json::to_string(&covered).unwrap();
    let primary = ids[1];
    // Match the operator's exact canonical wire bytes independently of the layout parser.
    let proposal = format!(
        "{{\"covered\":{hashes},\"cut\":{cut},\"genesis_sha256\":\"{genesis}\",\
         \"new_epoch\":2,\"old_epoch\":1,\"primary\":{{\"incarnation\":1,\"node\":2,\"store\":{primary}}},\
         \"replica\":{{\"incarnation\":1,\"node\":5,\"store\":{fresh}}},\"root_sha256\":\"{seed}\",\"stream\":0}}\n"
    );
    let binding = SuccessorBinding {
        committed_config: Sha256::digest(proposal.as_bytes()).into(),
        seed: [0x2a; 32],
    };
    manifest.successor = Some(binding);
    manifest.replica_receipts.clear();
    manifest.replay_from = cut;
    manifest.successor_seed_cut = cut;
    manifest.stream_epoch = Some(StreamEpoch {
        stream: 0,
        installed: 2,
        minimum: 2,
    });
    for (role, id) in [
        (ReplicaRole::Primary, primary),
        (ReplicaRole::Secondary, fresh),
    ] {
        let path = successor_path(root, 0, role);
        let data = path.join("data");
        fs::create_dir_all(&data).unwrap();
        for entry in fs::read_dir(source.join("data")).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), data.join(entry.file_name())).unwrap();
        }
        manifest.store_id = id;
        let enrollment = install.enrollment(role);
        manifest.replica_enrollment = Some(enrollment);
        fs::write(path.join("MANIFEST"), manifest.encode()).unwrap();
        Disk::open_successor(
            RealFs::default(),
            &path,
            StoreConfig::default(),
            enrollment,
            binding,
        )
        .unwrap()
        .close()
        .unwrap();
    }
    json!({
        "format": 2, "routing": routing_identity(), "store_ids": ids,
        "successors": [{
            "epoch": 2, "primary": [2, 1, primary], "secondary": [5, 1, fresh],
            "config_sha256": crate::fence::hex(&binding.committed_config), "seed_sha256": seed,
            "genesis_sha256": genesis, "cut": cut, "covered": covered,
        }, null],
    })
}

fn publish(root: &Path, layout: &Value) {
    atomic_replace(
        &RealFs::default(),
        &root.join("layout-v1.tmp"),
        &root.join(LAYOUT),
        &serde_json::to_vec(layout).unwrap(),
    )
    .unwrap();
}

#[cfg(debug_assertions)]
#[test]
fn inherited_cross_shard_batch_stays_deduplicated_after_pending_reopen() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    let inherited = cross_shard(10);
    let layout = prepare(&root, &[inherited.clone(), sample(20)]);
    let legacy = ShardSet::open(&root).unwrap();
    assert!(legacy.write(WriteProtocol::V1, &inherited, None).is_err());
    drop(legacy);
    publish(&root, &layout);
    let shards = ShardSet::open(&root).unwrap();
    assert_eq!(shards.available_pair(0).unwrap().install.epoch, 2);
    assert_eq!(shards.available_pair(1).unwrap().install.epoch, 1);

    let fresh = sample(30);
    shards.coverage.write().unwrap().fault_after = Some(1);
    assert!(shards.write(WriteProtocol::V1, &fresh, None).is_err());
    drop(shards);
    let shards = ShardSet::open(&root).unwrap();
    assert!(shards
        .with_committed::<(), Error>(|_| unreachable!())
        .is_err());
    assert_eq!(
        shards.write(WriteProtocol::V1, &fresh, None).unwrap(),
        (1, 0)
    );
    let committed = read_control(&shards.fs, &root).unwrap().committed;
    assert_eq!(committed[0], Some(fingerprint(WriteProtocol::V1, &fresh)));

    // Only the epoch-1 shard's retry enters the write path for this old packet.
    shards.coverage.write().unwrap().fault_after = Some(1);
    assert!(shards.write(WriteProtocol::V1, &inherited, None).is_err());
    drop(shards);
    let shards = ShardSet::open(&root).unwrap();
    assert_eq!(
        shards.write(WriteProtocol::V1, &inherited, None).unwrap(),
        (2, 0)
    );
    assert_eq!(
        shards.write(WriteProtocol::V1, &sample(20), None).unwrap(),
        (1, 0)
    );
    assert_eq!(
        read_control(&shards.fs, &root).unwrap().committed,
        committed
    );
    for disk in [
        &shards.available_pair(0).unwrap().primary,
        &shards.available_pair(0).unwrap().secondary,
    ] {
        disk.checkpoint().unwrap();
        assert_eq!(disk.stats().disk_samples, 3);
    }
    shards.close().unwrap();
}

#[test]
fn cold_open_checks_signed_ordered_history_and_active_generation() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    let first = sample(10);
    let layout = prepare(&root, &[first.clone(), sample(20)]);
    let mut modified = layout.clone();
    modified["successors"][0]["covered"][0] = json!("aa".repeat(32));
    publish(&root, &modified);
    let error = ShardSet::open(&root)
        .err()
        .expect("reject modified non-tail digest");
    assert!(error.to_string().contains("config digest"));

    publish(&root, &layout);
    let real = successor_path(&root, 0, ReplicaRole::Secondary);
    let spare = root.join("spare");
    fs::rename(&real, &spare).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    assert!(shards.write(WriteProtocol::V1, &first, None).is_err());
    assert!(shards.available_pair(1).is_ok());
    drop(shards);
    fs::rename(&spare, &real).unwrap();

    let primary = successor_path(&root, 0, ReplicaRole::Primary);
    fs::rename(&real, &spare).unwrap();
    fs::rename(&primary, &real).unwrap();
    fs::rename(&spare, &primary).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    assert!(shards
        .available_pair(0)
        .err()
        .unwrap()
        .to_string()
        .contains("membership"));
    drop(shards);
    fs::rename(&real, &spare).unwrap();
    fs::rename(&primary, &real).unwrap();
    fs::rename(&spare, &primary).unwrap();

    let manifest_file = real.join("MANIFEST");
    let raw = fs::read(&manifest_file).unwrap();
    let original = Manifest::decode(&raw).unwrap();
    for binding in [
        SuccessorBinding {
            seed: [4; 32],
            ..original.successor.unwrap()
        },
        SuccessorBinding {
            committed_config: [5; 32],
            ..original.successor.unwrap()
        },
    ] {
        let mut manifest = original.clone();
        manifest.successor = Some(binding);
        fs::write(&manifest_file, manifest.encode()).unwrap();
        let shards = ShardSet::open(&root).unwrap();
        assert!(shards
            .available_pair(0)
            .err()
            .unwrap()
            .to_string()
            .contains("commit or seed"));
    }
    fs::write(&manifest_file, raw).unwrap();

    let fs = RealFs::default();
    let committed = read_control(&fs, &root).unwrap();
    let mut old_anchor = committed;
    old_anchor.committed[0] = Some(fingerprint(WriteProtocol::V1, &first));
    save_control(&fs, &root, old_anchor).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    assert!(shards
        .available_pair(0)
        .err()
        .unwrap()
        .to_string()
        .contains("anchor"));
    drop(shards);
    save_control(&fs, &root, committed).unwrap();

    let part = fs::read_dir(real.join("data"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|suffix| suffix == "cdp"))
        .unwrap();
    let mut bytes = fs::read(&part).unwrap();
    bytes[0] ^= 1;
    fs::write(part, bytes).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    assert!(shards.available_pair(0).is_err());
    drop(shards);
    assert!(ShardSet::fence_secondary(&root, 0, 3)
        .unwrap_err()
        .to_string()
        .contains("unsupported"));
    assert!(ShardSet::fence_secondary(&root, 1, 2).is_ok());
}

#[cfg(debug_assertions)]
#[test]
fn unused_successor_recovers_pending_metadata_and_checks_committed_bytes() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    let layout = prepare(&root, &[]);
    publish(&root, &layout);
    let shards = ShardSet::open(&root).unwrap();
    let mut request = sample(30);
    append_metadata(&mut request, b"route_0", b"new help");
    shards.coverage.write().unwrap().fault_after = Some(3);
    assert!(shards.write(WriteProtocol::V1, &request, None).is_err());
    drop(shards);

    let shards = ShardSet::open(&root).unwrap();
    assert_eq!(
        shards.write(WriteProtocol::V1, &request, None).unwrap(),
        (1, 0)
    );
    let catalogs = shards.metric_metadata().unwrap();
    assert_eq!(catalogs[0].families()["route_0"][0].help, "new help");
    shards.close().unwrap();
    drop(shards);

    let fs = RealFs::default();
    let mut stale = read_control(&fs, &root).unwrap();
    stale.metadata_bytes[0] = 0;
    save_control(&fs, &root, stale).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    let error = shards
        .available_pair(0)
        .err()
        .expect("reject stale committed metadata");
    assert!(error.to_string().contains("metadata byte count"));
}

fn prepare_progressive(root: &Path) -> (SuccessorBinding, u64, Vec<u8>) {
    use hourwing_engine::part::Part;
    use hourwing_engine::successor_history::{HistorySeed, FILE_NAME};

    // Both requests are checkpointed by the fence. One inherited part covers
    // the middle interval, independently of the new epoch's sample times.
    let mut published = prepare(root, &[sample(10), sample(20)]);
    let record = &mut published["successors"][0];
    let primary = successor_path(root, 0, ReplicaRole::Primary);
    let manifest = Manifest::decode(&fs::read(primary.join("MANIFEST")).unwrap()).unwrap();
    let file_hash = |bytes: &[u8]| crate::fence::hex(&Sha256::digest(bytes));
    let part_path = |root: &Path, seq| root.join("data").join(format!("part-{seq:016x}.cdp"));
    let mut part_bytes = None;
    let parts: Vec<_> = manifest
        .parts
        .iter()
        .map(|entry| {
            let bytes = fs::read(part_path(&primary, entry.seq)).unwrap();
            let hash = file_hash(&bytes);
            let part = Part::<<RealFs as Fs>::File>::from_mem(bytes.clone()).unwrap();
            part_bytes = Some((entry.seq, bytes));
            json!({
                "seq": entry.seq, "day": entry.day, "gen_lo": entry.gen_lo, "gen_hi": entry.gen_hi,
                "size": entry.size, "n_samples": entry.n_samples, "sha256": hash,
                "min_time": part.meta.min_ts, "max_time": part.meta.max_ts,
            })
        })
        .collect();
    assert_eq!(parts.len(), 1);
    let catalogs: Vec<_> = manifest.catalogs.iter().map(|entry| {
        let bytes = fs::read(primary.join("data").join(format!("cat-{:016x}.cdc", entry.seq))).unwrap();
        json!({"seq": entry.seq, "size": entry.size, "n_series": entry.n_series, "sha256": file_hash(&bytes)})
    }).collect();
    let canonical = |value: Value| format!("{value}\n");
    let descriptor = canonical(json!({
        "schema": 4, "stream": 0, "old_epoch": 1, "floor": 2,
        "checkpoint": manifest.checkpoint, "replay_from": manifest.replay_from,
        "next_gen": manifest.next_gen, "next_local": manifest.next_local,
        "next_file_seq": manifest.next_file_seq, "parts": parts, "catalogs": catalogs,
    }));
    let seed = file_hash(descriptor.as_bytes());
    let proposal = canonical(json!({
        "covered": record["covered"], "cut": record["cut"], "genesis_sha256": record["genesis_sha256"],
        "new_epoch": 2, "old_epoch": 1, "primary": {"node": 2, "incarnation": 1, "store": record["primary"][2]},
        "replica": {"node": 5, "incarnation": 1, "store": record["secondary"][2]},
        "root_sha256": seed, "stream": 0, "seed_schema": 4,
    }));
    let binding = SuccessorBinding {
        committed_config: Sha256::digest(proposal.as_bytes()).into(),
        seed: Sha256::digest(descriptor.as_bytes()).into(),
    };
    record["config_sha256"] = json!(crate::fence::hex(&binding.committed_config));
    record["seed_sha256"] = json!(seed);
    record["seed_schema"] = json!(4);

    let (seq, bytes) = part_bytes.unwrap();
    for role in [ReplicaRole::Primary, ReplicaRole::Secondary] {
        let path = successor_path(root, 0, role);
        let old = Manifest::decode(&fs::read(path.join("MANIFEST")).unwrap()).unwrap();
        let history = HistorySeed::decode(
            descriptor.as_bytes(),
            old.replica_enrollment.unwrap(),
            binding,
        )
        .unwrap();
        let deferred = role == ReplicaRole::Secondary;
        fs::write(
            path.join("MANIFEST"),
            history.initial_manifest(deferred).encode(),
        )
        .unwrap();
        fs::write(path.join(FILE_NAME), descriptor.as_bytes()).unwrap();
        if deferred {
            fs::remove_file(part_path(&path, seq)).unwrap();
        }
    }
    publish(root, &published);
    (binding, seq, bytes)
}

#[test]
fn progressive_pair_commits_writes_and_a_proven_secondary_reads_only_covered_windows() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    let (binding, seq, bytes) = prepare_progressive(&root);
    let shards = ShardSet::open(&root).unwrap();
    let primary = successor_path(&root, 0, ReplicaRole::Primary);
    let parked = base.path().join("parked");
    let pair = shards.available_pair(0).unwrap();
    assert_eq!(pair.secondary.missing_history().len(), 1);

    let mut late = sample(8);
    append_metadata(&mut late, b"route_0", b"late sample");
    for packet in [sample(30), late] {
        assert_eq!(
            shards.write(WriteProtocol::V1, &packet, None).unwrap(),
            (1, 0)
        );
    }
    let committed = read_control(&shards.fs, &root).unwrap();
    let proof = committed.proofs[0].unwrap();
    let anchor = committed.committed[0].unwrap();
    let identity = crate::replica::identity(pair.install, request_sequence(anchor), anchor);
    for disk in [&pair.primary, &pair.secondary] {
        assert_eq!(disk.replica_history(identity).unwrap().len(), 2);
    }
    assert_ne!(proof.receipts, [0; 32]);
    assert_ne!(proof.metadata, [0; 32]);
    shards
        .with_read_windows(&[15..=15], |[store, _]| {
            assert_eq!(store.store_id(), pair.primary.store_id());
            Ok::<_, Error>(())
        })
        .unwrap();

    fs::rename(&primary, &parked).unwrap();
    let (pinned, gaps) = shards
        .with_query_coverage(|[store, _], gaps| {
            assert_eq!(store.store_id(), pair.secondary.store_id());
            Ok::<_, Error>((store.read_view(), gaps))
        })
        .unwrap();
    assert_eq!(pinned.missing_history().len(), 1);
    assert!(ReadGap::check(&gaps, &(8..=8)).is_ok());
    assert!(ReadGap::check(&gaps, &(30..=30)).is_ok());
    assert!(ReadGap::check(&gaps, &(15..=15))
        .unwrap_err()
        .to_string()
        .contains("shard 0 missing history at 15..=15"));
    let coverage = shards.coverage_status().unwrap();
    assert_eq!(coverage["shards"][0]["replicas"][0]["available"], false);
    assert_eq!(
        coverage["shards"][0]["replicas"][1]["missing_history"][0]["seq"],
        seq
    );
    assert!(shards
        .with_read_windows(&[8..=8, 30..=30], |_| Ok::<_, Error>(()))
        .is_ok());
    assert!(shards
        .with_committed::<(), Error>(|_| unreachable!())
        .is_err());
    assert!(shards.metric_metadata().unwrap()[0]
        .families()
        .contains_key("route_0"));
    assert!(shards.write(WriteProtocol::V1, &sample(40), None).is_err());
    assert!(read_control(&shards.fs, &root).unwrap().pending.is_none());

    fs::create_dir(&primary).unwrap();
    assert!(shards
        .with_read_windows(&[30..=30], |_| Ok::<_, Error>(()))
        .is_err());
    assert!(shards.write(WriteProtocol::V1, &sample(40), None).is_err());
    fs::remove_dir(&primary).unwrap();

    let wrong = SuccessorBinding {
        seed: [0x44; 32],
        ..binding
    };
    assert!(shards
        .history_repair_size(0, seq, wrong)
        .unwrap_err()
        .is_invalid());
    assert_eq!(
        shards.history_repair_size(0, seq, binding).unwrap(),
        bytes.len()
    );
    let mut bad = bytes.clone();
    bad[0] ^= 1;
    assert!(shards
        .repair_history_part(0, seq, binding, bad)
        .unwrap_err()
        .is_invalid());
    assert!(shards
        .repair_history_part(0, seq, binding, bytes.clone())
        .unwrap());
    assert!(!shards.repair_history_part(0, seq, binding, bytes).unwrap());
    assert_eq!(pinned.missing_history().len(), 1);
    drop(pinned); // A live read view still owns the on-disk store lock.
    shards
        .with_committed(|[store, _]| {
            assert!(store.missing_history().is_empty());
            Ok::<_, Error>(())
        })
        .unwrap();
    drop(shards);

    let fs = RealFs::default();
    let mut forged = committed;
    forged.proofs[0].as_mut().unwrap().receipts = [0; 32];
    save_control(&fs, &root, forged).unwrap();
    let reopened = ShardSet::open(&root).unwrap();
    assert!(reopened
        .with_committed::<(), Error>(|_| unreachable!())
        .unwrap_err()
        .to_string()
        .contains("receipt prefix"));
    drop(reopened);
    save_control(&fs, &root, committed).unwrap();

    let reopened = ShardSet::open(&root).unwrap();
    assert!(reopened.with_committed(|_| Ok::<_, Error>(())).is_ok());
    fs::rename(&parked, &primary).unwrap();
    assert!(reopened
        .with_committed::<(), Error>(|_| unreachable!())
        .is_err());
    drop(reopened);
    let reopened = ShardSet::open(&root).unwrap();
    assert_eq!(
        reopened
            .write(WriteProtocol::V1, &sample(40), None)
            .unwrap(),
        (1, 0)
    );
}
