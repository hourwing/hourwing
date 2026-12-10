use super::*;
use hourwing_engine::metric_metadata::{record_bytes, MAX_CATALOG_BYTES};
use hourwing_engine::replica_batch::MAX_REPLICA_RECEIPTS;
use hourwing_engine::store::ExportBudget;
use hourwing_remote::{encode_series, Sample};

mod successor;

fn sample(seq: usize) -> Vec<u8> {
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[(b"__name__", b"route_0")],
        &[Sample {
            timestamp: seq as i64,
            value: seq as f64,
        }],
    );
    raw
}

fn append_metadata(raw: &mut Vec<u8>, family: &[u8], help: &[u8]) {
    fn message(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
        out.push(tag);
        let mut len = body.len();
        while len >= 128 {
            out.push((len as u8 & 0x7f) | 0x80);
            len >>= 7;
        }
        out.push(len as u8);
        out.extend_from_slice(body);
    }
    let mut record = vec![8, 2];
    message(&mut record, 0x12, family);
    message(&mut record, 0x22, help);
    message(raw, 0x1a, &record);
}

#[cfg(debug_assertions)]
#[test]
fn metadata_retry_restores_the_secondary_after_reopen() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    ShardSet::initialize(&root).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    let mut raw = Vec::new();
    append_metadata(&mut raw, b"route_1", b"requests");
    append_metadata(&mut raw, b"route_0", b"temperature");
    // Shard 0 finishes both copies; shard 1 finishes only its primary.
    shards.coverage.write().unwrap().fault_after = Some(3);
    let error = shards.write(WriteProtocol::V1, &raw, None).unwrap_err();
    assert!(error.to_string().contains("test fault"));
    assert_eq!(
        read_control(&shards.fs, &root).unwrap().metadata_bytes,
        [0, 0]
    );
    assert!(shards.metric_metadata().is_err());
    shards.close().unwrap();
    drop(shards);

    let shards = ShardSet::open(&root).unwrap();
    assert!(shards.metric_metadata().is_err());
    let right = shards.available_pair(1).unwrap();
    assert!(right
        .primary
        .metric_metadata()
        .unwrap()
        .families()
        .contains_key("route_1"));
    assert!(right
        .secondary
        .metric_metadata()
        .unwrap()
        .families()
        .is_empty());
    let error = shards
        .write(WriteProtocol::V1, &sample(1), None)
        .unwrap_err();
    assert!(error.to_string().contains("retry the incomplete"));
    assert_eq!(shards.write(WriteProtocol::V1, &raw, None).unwrap(), (0, 0));

    let [left, right] = shards.metric_metadata().unwrap();
    assert_eq!(left.families().keys().collect::<Vec<_>>(), ["route_0"]);
    assert_eq!(right.families().keys().collect::<Vec<_>>(), ["route_1"]);
    assert_eq!(right.families()["route_1"][0].help, "requests");
    let control = read_control(&shards.fs, &root).unwrap();
    assert_eq!(control.committed, [None, None]);
    assert_eq!(control.metadata_bytes, [left.bytes(), right.bytes()]);
    shards.coverage.write().unwrap().fault_after = Some(1);
    assert_eq!(shards.write(WriteProtocol::V1, &raw, None).unwrap(), (0, 0));
    assert_eq!(shards.coverage.write().unwrap().fault_after.take(), Some(1));

    // Sample placement is independent of the owner of the advertised family.
    let mut mixed = sample(1);
    append_metadata(&mut mixed, b"route_1", b"updated help");
    assert_eq!(
        shards.write(WriteProtocol::V1, &mixed, None).unwrap(),
        (1, 0)
    );
    let [left, right] = shards.metric_metadata().unwrap();
    assert_eq!(left.families().len(), 1);
    assert_eq!(right.families()["route_1"][1].help, "updated help");
    shards.close().unwrap();
}

#[test]
fn metadata_refuses_divergent_committed_copies() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    ShardSet::initialize(&root).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    // Prime the equality check with the initial snapshots before changing one copy.
    assert!(shards.metric_metadata().unwrap()[1].families().is_empty());
    let pair = shards.available_pair(1).unwrap();
    let mut updates = Updates::default();
    updates.push(MetricMetadata {
        family: "route_1",
        kind: "gauge",
        help: "requests",
        unit: "",
    });
    pair.primary.record_metric_metadata(&updates).unwrap();
    let error = shards.metric_metadata().unwrap_err();
    assert!(error.to_string().contains("catalogs disagree"));
    shards.close().unwrap();
    drop(shards);

    let shards = ShardSet::open(&root).unwrap();
    let error = shards.metric_metadata().unwrap_err();
    assert!(error.to_string().contains("catalogs disagree"));
    let mut raw = Vec::new();
    append_metadata(&mut raw, b"route_1", b"requests");
    assert!(shards.write(WriteProtocol::V1, &raw, None).is_err());
    assert!(read_control(&shards.fs, &root).unwrap().pending.is_none());
    assert_eq!(
        shards.write(WriteProtocol::V1, &sample(1), None).unwrap(),
        (1, 0)
    );
    shards.close().unwrap();
}

#[test]
fn healthy_shard_admits_metadata_using_the_offline_shards_committed_charge() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    ShardSet::initialize(&root).unwrap();
    let shards = ShardSet::open(&root).unwrap();

    let record = MetricMetadata {
        family: "route_0",
        kind: "gauge",
        help: "fits",
        unit: "",
    };
    let spare = record_bytes(record);
    let target = MAX_CATALOG_BYTES - spare;
    // Populate shard 1 with real metadata until there is room for exactly one small record.
    const RECORD_LIMIT: usize = 8 << 10;
    let help = "x".repeat(RECORD_LIMIT);
    let mut filled = 0;
    let mut records = 0;
    let mut raw = Vec::new();
    for index in 0.. {
        let family = format!("seed_{index}");
        if shard_for(&[(b"__name__", family.as_bytes())]) != 1 {
            continue;
        }
        let overhead = record_bytes(MetricMetadata {
            family: &family,
            help: "",
            ..record
        });
        let charge = (target - filled).min(RECORD_LIMIT);
        append_metadata(
            &mut raw,
            family.as_bytes(),
            &help.as_bytes()[..charge - overhead],
        );
        filled += charge;
        records += 1;
        if records % 8 == 0 || filled == target {
            assert_eq!(shards.write(WriteProtocol::V1, &raw, None).unwrap(), (0, 0));
            raw.clear();
        }
        if filled == target {
            break;
        }
    }
    let committed = read_control(&shards.fs, &root).unwrap();
    assert_eq!(committed.metadata_bytes, [0, target]);
    assert_eq!(shards.metric_metadata().unwrap()[1].bytes(), target);
    shards.close().unwrap();
    drop(shards);

    std::fs::rename(root.join("shard-1/secondary"), root.join("offline")).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    let mut wrong_owner = sample(1);
    append_metadata(&mut wrong_owner, b"route_1", b"x");
    let error = shards
        .write(WriteProtocol::V1, &wrong_owner, None)
        .unwrap_err();
    assert!(error.to_string().contains("shard 1 unavailable"));
    let control = read_control(&shards.fs, &root).unwrap();
    assert!(control.pending.is_none());
    assert_eq!(control.committed, [None, None]);

    let mut healthy = sample(2);
    append_metadata(&mut healthy, b"route_0", b"fits");
    append_metadata(&mut healthy, b"route_0", b"over budget");
    assert_eq!(
        shards.write(WriteProtocol::V1, &healthy, None).unwrap(),
        (1, 0)
    );
    let control = read_control(&shards.fs, &root).unwrap();
    assert_eq!(control.metadata_bytes, [spare, target]);
    assert!(control.committed[0].is_some());
    assert!(control.pending.is_none());
    assert!(shards
        .metric_metadata()
        .unwrap_err()
        .to_string()
        .contains("shard 1 unavailable"));
    let pair = shards.available_pair(0).unwrap();
    for store in [&pair.primary, &pair.secondary] {
        let catalog = store.metric_metadata().unwrap();
        let family = &catalog.families()["route_0"];
        assert_eq!(family.len(), 1);
        assert_eq!(family[0].help, "fits");
    }
    shards.close().unwrap();
    drop(shards);

    std::fs::rename(root.join("offline"), root.join("shard-1/secondary")).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    assert_eq!(
        shards
            .metric_metadata()
            .unwrap()
            .map(|catalog| catalog.bytes()),
        [spare, target]
    );
    shards.close().unwrap();
}

#[test]
fn committed_metadata_only_coverage_detects_two_missing_catalogs() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    ShardSet::initialize(&root).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    let mut raw = Vec::new();
    append_metadata(&mut raw, b"route_0", b"confirmed");
    assert_eq!(shards.write(WriteProtocol::V1, &raw, None).unwrap(), (0, 0));
    let control = read_control(&shards.fs, &root).unwrap();
    assert_eq!(control.committed, [None, None]);
    assert_ne!(control.metadata_bytes[0], 0);
    shards.close().unwrap();
    drop(shards);

    for role in [ReplicaRole::Primary, ReplicaRole::Secondary] {
        std::fs::remove_file(disk_path(&root, 0, role).join("METRIC_METADATA")).unwrap();
    }
    let shards = ShardSet::open(&root).unwrap();
    assert!(shards
        .metric_metadata()
        .unwrap_err()
        .to_string()
        .contains("metadata byte count"));
    assert!(shards
        .write(WriteProtocol::V1, &raw, None)
        .unwrap_err()
        .to_string()
        .contains("metadata byte count"));
    assert!(read_control(&shards.fs, &root).unwrap().pending.is_none());
    shards.close().unwrap();
}

#[test]
fn shard_control_rejects_invalid_metadata_charges() {
    let root = tempfile::tempdir().unwrap();
    let fs = RealFs::default();
    for charges in [json!([-1, 0]), json!([0]), json!([MAX_CATALOG_BYTES, 1])] {
        std::fs::write(
            root.path().join(CONTROL),
            json!([null, null, charges, null]).to_string(),
        )
        .unwrap();
        assert!(read_control(&fs, root.path()).is_err());
    }
}

#[test]
fn full_shard_keeps_reads_and_old_request_retries_after_reopen() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    ShardSet::initialize(&root).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    let pair = shards.available_pair(0).unwrap();
    // Seed durable receipts through the same WAL append API, but use one final
    // WAL barrier per disk to keep this capacity-boundary test small.
    let mut committed = None;
    let mut last = [0; 2];
    for n in 0..MAX_REPLICA_RECEIPTS {
        let raw = sample(n);
        let digest = fingerprint(WriteProtocol::V1, &raw);
        let identity = crate::replica::identity(pair.install, request_sequence(digest), digest);
        let [mut batch, other] = partition(WriteProtocol::V1, &raw, None).unwrap();
        assert_eq!(other.n_samples(), 0);
        last[0] = pair.primary.ingest_replica(&mut batch, identity).unwrap();
        last[1] = pair.secondary.ingest_replica(&mut batch, identity).unwrap();
        committed = Some(digest);
    }
    pair.primary.wait_durable(last[0]).unwrap();
    pair.secondary.wait_durable(last[1]).unwrap();
    save_control(
        &shards.fs,
        &root,
        Control {
            committed: [committed, None],
            ..Control::default()
        },
    )
    .unwrap();
    shards.close().unwrap();
    drop(shards);

    let shards = ShardSet::open(&root).unwrap();
    shards
        .with_committed(|[full, _]| {
            let mut rows = 0;
            let mut budget = ExportBudget::new(1, MAX_REPLICA_RECEIPTS);
            full.export_typed_bounded(&[], 0, i64::MAX, &mut budget, |_, times, _| {
                rows += times.len();
                Ok(())
            })?;
            assert_eq!(rows, MAX_REPLICA_RECEIPTS);
            Ok::<_, Error>(())
        })
        .unwrap();
    assert_eq!(
        shards.write(WriteProtocol::V1, &sample(0), None).unwrap(),
        (1, 0)
    );
    let error = shards
        .write(WriteProtocol::V1, &sample(MAX_REPLICA_RECEIPTS), None)
        .unwrap_err();
    assert!(error.to_string().contains("capacity"));
    assert_eq!(
        shards.coverage.read().unwrap().control.committed[0],
        committed
    );
    assert!(shards.coverage.read().unwrap().control.pending.is_none());
    shards.close().unwrap();
}

#[test]
fn label_order_and_symbol_indices_do_not_change_placement() {
    // RW1 permits any label order. RW2 has sorted names, with arbitrary symbol
    // indices. The same label set must always occupy only one shard.
    let left = [
        (b"__name__".as_slice(), b"metric".as_slice()),
        (b"job", b"worker"),
    ];
    let right = [left[1], left[0]];
    let mut rw1 = Vec::new();
    for labels in [left, right] {
        encode_series(
            &mut rw1,
            &labels,
            &[Sample {
                value: 0.0,
                timestamp: 0,
            }],
        );
    }
    let shard = shard_for(&left);
    let write1 = partition(WriteProtocol::V1, &rw1, None).unwrap();
    assert_eq!(write1[shard].n_samples(), 2);
    assert_eq!(write1[1 - shard].n_samples(), 0);

    for (symbols, refs) in [
        (["", "__name__", "metric", "job", "worker"], [1, 2, 3, 4]),
        (["", "worker", "job", "metric", "__name__"], [4, 3, 2, 1]),
    ] {
        let mut rw2 = Vec::new();
        for symbol in symbols {
            rw2.extend_from_slice(&[0x22, symbol.len() as u8]);
            rw2.extend_from_slice(symbol.as_bytes());
        }
        rw2.extend_from_slice(&[
            0x2a, 8, 0x0a, 4, refs[0], refs[1], refs[2], refs[3], 0x12, 0,
        ]);
        let write2 = partition(WriteProtocol::V2, &rw2, None).unwrap();
        assert_eq!(write2[shard].n_samples(), 1);
        assert_eq!(write2[1 - shard].n_samples(), 0);
    }
}

#[test]
fn route_slots_match_independent_c_xxh3_vectors() {
    for (name, slot) in [
        ("route_0", 1196),
        ("route_1", 3623),
        ("left", 2635),
        ("right", 1458),
    ] {
        let labels = [(b"__name__".as_slice(), name.as_bytes())];
        assert_eq!(slot_for(&labels), slot, "{name}");
        assert_eq!(shard_for(&labels), slot / 2048, "{name}");
    }
    for (name, job, slot) in [
        ("sender_temperature", "sender-native", 3153),
        ("sender_mixed", "sender-native", 4043),
        ("sender_exponential", "sender-native", 1239),
        ("sender_exponential_float", "sender-native", 1131),
        ("sender_classic", "sender-classic", 3889),
        ("sender_start_events_total", "sender-native", 384),
        ("sender_start_exponential", "sender-native", 3097),
        ("sender_start_custom", "sender-classic", 349),
    ] {
        let labels = [
            (b"__name__".as_slice(), name.as_bytes()),
            (b"instance", b"fixture"),
            (b"job", job.as_bytes()),
        ];
        assert_eq!(slot_for(&labels), slot, "{name}");
        assert_eq!(shard_for(&labels), slot / 2048, "{name}");
    }
}

#[test]
fn refuses_legacy_and_incompatible_layouts_before_opening_stores() {
    let root = tempfile::tempdir().unwrap();
    let layout_path = root.path().join(LAYOUT);
    let fs = RealFs::default();
    let ids = [11_u64, 22, 33, 44];
    let matching = json!({ "format": 1, "routing": routing_identity(), "store_ids": ids });
    std::fs::write(&layout_path, matching.to_string()).unwrap();
    assert_eq!(read_layout(&fs, root.path()).unwrap().ids, ids);

    let mut different_hash = matching.clone();
    different_hash["routing"]["hash"] = json!("sha256");
    let mut different_map = matching.clone();
    different_map["routing"]["shard_starts"] = json!([0, 1024]);
    let mut different_format = matching;
    different_format["format"] = json!(2);
    for incompatible in [json!(ids), different_hash, different_map, different_format] {
        std::fs::write(&layout_path, incompatible.to_string()).unwrap();
        let error = ShardSet::open(root.path()).err().expect("reject layout");
        assert!(error.to_string().contains("incompatible shard layout"));
    }
}
