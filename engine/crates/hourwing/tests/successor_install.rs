//! CLI regression of actual catalog/part encodings, data publication and recovery.
#![cfg(any(target_os = "linux", target_os = "macos"))]

use hourwing_engine::catalog::CatalogWriter;
use hourwing_engine::manifest::Manifest;
use hourwing_engine::metric_metadata::{SeedMetadata, Updates, FILE_NAME, MAX_FILE_BYTES};
use hourwing_engine::part::PartBuilder;
use hourwing_engine::query::parse_selector;
use hourwing_engine::replica_batch::{
    ReplicaBatch, ReplicaEnrollment, ReplicaKey, ReplicaMember, ReplicaRole,
};
use hourwing_engine::store::{Batch, Store, StoreConfig, SuccessorBinding};
use hourwing_engine::successor_history;
use hourwing_faultfs::{write_all_at, CrashFs, File as _, Fs, Open, RealFs};
use hourwing_remote::MetricMetadata;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use tempfile::{tempdir, TempDir};

const PORTABLE: &str = "data/metric-metadata.bin";
const RECORD: &[u8] = b"\x02\x0bseed_metric\x04Help\x07seconds";
const SECOND_RECORD: &[u8] = b"\x02\x05zseed\x05Other\x00";
const NEW_VARIANT: &[u8] = b"\x02\x0bseed_metric\x08New help\x07seconds";
const EARLIER_FAMILY: &[u8] = b"\x01\x08a_metric\x05Early\x00";
const B: ReplicaMember = ReplicaMember {
    node: 22,
    incarnation: 4,
    store_id: 202,
};
const C: ReplicaMember = ReplicaMember {
    node: 33,
    incarnation: 5,
    store_id: 303,
};

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn metadata_file(store_id: u64, records: &[u8]) -> Vec<u8> {
    let mut bytes = b"HWMETA01".to_vec();
    bytes.extend_from_slice(&store_id.to_le_bytes());
    bytes.extend_from_slice(records);
    let mut crc = u32::MAX;
    for &byte in &bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0x82f6_3b78 } else { 0 };
        }
    }
    bytes.extend_from_slice(&(!crc).to_le_bytes());
    bytes
}

fn descriptor_bytes(doc: &Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(doc).unwrap();
    bytes.push(b'\n');
    bytes
}

struct Fixture {
    tmp: TempDir,
    seed: PathBuf,
    generation: PathBuf,
    contract: PathBuf,
    root: String,
}

impl Fixture {
    fn new(part_sid: u64, corrupt_page: bool) -> Self {
        let tmp = tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let parent = tmp.path().canonicalize().unwrap();
        let seed = parent.join("seed");
        let data = seed.join("data");
        fs::create_dir_all(&data).unwrap();
        let mut bytes = Vec::new();
        let mut part = PartBuilder::new(0, 0, 0, 1);
        part.add_run(&mut bytes, part_sid, &[10, 20], &[1.0, -0.0])
            .unwrap();
        part.finish(&mut bytes).unwrap();
        if corrupt_page {
            // The page starts at byte zero. Footer, metadata and index CRC remain valid.
            bytes[0] ^= 1;
        }
        fs::write(data.join("part-0000000000000000.cdp"), &bytes).unwrap();
        let cat_path = data.join("cat-0000000000000001.cdc");
        let cat_file = RealFs::default().open(&cat_path, Open::NEW).unwrap();
        let mut catalog = CatalogWriter::new(&cat_file, 1).unwrap();
        catalog
            .add(0, &[(b"__name__".as_slice(), b"seed_metric".as_slice())])
            .unwrap();
        catalog.finish().unwrap();
        drop(cat_file);
        let cat = fs::read(&cat_path).unwrap();
        let meta = json!({
            "schema":1,"stream":3,"old_epoch":7,"floor":8,"checkpoint":1,"replay_from":3,
            "next_gen":1,"next_local":2,"next_file_seq":2,
            "parts":[{"seq":0,"day":0,"gen_lo":0,"gen_hi":0,"size":bytes.len(),
                      "n_samples":2,"sha256":hash(&bytes)}],
            "catalogs":[{"seq":1,"size":cat.len(),"n_series":1,"sha256":hash(&cat)}],
        });
        let raw = descriptor_bytes(&meta);
        fs::write(seed.join("seed.json"), &raw).unwrap();
        let root = hash(&raw);
        let contract = parent.join("contract");
        fs::write(&contract, "3 8 22 4 202 33 5 303\n").unwrap();
        let generation = parent.join("generation");
        Self {
            tmp,
            seed,
            generation,
            contract,
            root,
        }
    }

    fn run(&self, mode: &str, commit: &str) -> Output {
        self.run_for(mode, commit, &self.generation, "primary")
    }

    fn run_for(&self, mode: &str, commit: &str, generation: &Path, role: &str) -> Output {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_hourwing-rf2-successor"));
        cmd.arg(mode);
        if matches!(mode, "install" | "install-deferred") {
            cmd.arg(&self.seed);
        }
        cmd.arg(generation)
            .arg(&self.contract)
            .arg(role)
            .arg(commit)
            .arg(&self.root)
            .output()
            .unwrap()
    }

    fn with_metadata(&mut self, bytes: &[u8]) {
        fs::write(self.seed.join(PORTABLE), bytes).unwrap();
        self.edit_descriptor(|doc| {
            doc["schema"] = json!(2);
            doc["metric_metadata"] = json!({"size": bytes.len(), "sha256": hash(bytes)});
        });
    }

    fn edit_descriptor(&mut self, edit: impl FnOnce(&mut Value)) {
        let path = self.seed.join("seed.json");
        let mut doc = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        edit(&mut doc);
        let bytes = descriptor_bytes(&doc);
        self.root = hash(&bytes);
        fs::write(path, bytes).unwrap();
    }

    fn binding(&self) -> SuccessorBinding {
        SuccessorBinding {
            committed_config: [0x11; 32],
            seed: Sha256::digest(fs::read(self.seed.join("seed.json")).unwrap()).into(),
        }
    }
}

fn open_generation(
    root: &Path,
    role: ReplicaRole,
    binding: SuccessorBinding,
) -> hourwing_engine::Result<Store<RealFs>> {
    let cfg = StoreConfig {
        background: false,
        ..Default::default()
    };
    let contract = ReplicaEnrollment {
        stream: 3,
        epoch: 8,
        primary: B,
        secondary: C,
        role,
    };
    Store::open_successor(RealFs::default(), root, cfg, contract, binding)
}

fn open_deferred(root: &Path, binding: SuccessorBinding) -> hourwing_engine::Result<Store<RealFs>> {
    Store::open_successor_deferred(
        RealFs::default(),
        root,
        StoreConfig {
            background: false,
            ..Default::default()
        },
        ReplicaEnrollment {
            stream: 3,
            epoch: 8,
            primary: B,
            secondary: C,
            role: ReplicaRole::Secondary,
        },
        binding,
    )
}

fn ingest_late(store: &Store<RealFs>, sequence: u64, rows: &[(i64, f64)]) {
    let mut batch = Batch::default();
    batch.push_series(
        [(b"__name__".as_slice(), b"seed_metric".as_slice())],
        rows.iter().copied(),
    );
    let replica = ReplicaBatch {
        key: ReplicaKey {
            stream: 3,
            epoch: 8,
            primary: B,
            secondary: C,
            sequence,
        },
        digest: [sequence as u8; 32],
    };
    let lsn = store.ingest_replica(&mut batch, replica).unwrap();
    store.wait_durable(lsn).unwrap();
    assert!(store.checkpoint().unwrap());
}

fn seed_points(store: &Store<RealFs>) -> Vec<(i64, u64)> {
    let mut points = Vec::new();
    store
        .export(
            &parse_selector(r#"{__name__="seed_metric"}"#).unwrap(),
            i64::MIN,
            i64::MAX,
            |s, ts, vals| {
                assert_eq!(s.id(), 0, "old catalog ID must be reused for a late sample");
                points.extend(ts.iter().copied().zip(vals.iter().map(|v| v.to_bits())));
                Ok(())
            },
        )
        .unwrap();
    points
}

#[test]
fn deferred_repair_preserves_new_and_late_points_across_checkpoints_merge_and_reopen() {
    let mut f = Fixture::new(0, false);
    f.with_metadata(&metadata_file(0, RECORD));
    let first = f.seed.join("data/part-0000000000000000.cdp");
    let last = f.seed.join("data/part-0000000000000002.cdp");
    let mut last_bytes = Vec::new();
    let mut part = PartBuilder::new(0, 1, 1, 1);
    part.add_run(&mut last_bytes, 0, &[25, 26], &[2.5, 2.6])
        .unwrap();
    part.finish(&mut last_bytes).unwrap();
    fs::write(&last, &last_bytes).unwrap();
    f.edit_descriptor(|doc| {
        doc["schema"] = json!(4);
        doc["next_gen"] = json!(2);
        doc["next_file_seq"] = json!(3);
        doc["parts"][0]["min_time"] = json!(10);
        doc["parts"][0]["max_time"] = json!(20);
        doc["parts"].as_array_mut().unwrap().push(json!({
            "seq":2,"day":0,"gen_lo":1,"gen_hi":1,"size":last_bytes.len(),
            "n_samples":2,"sha256":hash(&last_bytes),"min_time":25,"max_time":26,
        }));
    });
    let commit = "11".repeat(32);
    let secondary = f.tmp.path().canonicalize().unwrap().join("secondary");
    let bounds = Command::new(env!("CARGO_BIN_EXE_hourwing-rf2-successor"))
        .args(["bounds"])
        .arg(&first)
        .output()
        .unwrap();
    assert!(bounds.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&bounds.stdout).unwrap(),
        json!({"min_time":10,"max_time":20})
    );
    success(f.run("install", &commit));
    success(f.run("check", &commit));

    let first_bytes = fs::read(&first).unwrap();
    fs::remove_file(&first).unwrap();
    fs::remove_file(&last).unwrap();
    success(f.run_for("install-deferred", &commit, &secondary, "secondary"));
    success(f.run_for("install-deferred", &commit, &secondary, "secondary"));
    success(f.run_for("check-partial", &commit, &secondary, "secondary"));
    refusal(
        f.run_for("check", &commit, &secondary, "secondary"),
        "history is incomplete",
    );
    let manifest_path = secondary.join("MANIFEST");
    let initial = Manifest::decode(&fs::read(&manifest_path).unwrap()).unwrap();
    assert!(initial.successor_progressive && initial.parts.is_empty());
    assert_eq!(
        (initial.next_gen, initial.next_file_seq, initial.next_local),
        (2, 3, 2)
    );
    assert!(Store::open(RealFs::default(), &secondary, StoreConfig::default()).is_err());
    assert!(open_generation(&secondary, ReplicaRole::Secondary, f.binding()).is_err());

    let store = open_deferred(&secondary, f.binding()).unwrap();
    assert!(!store.metric_metadata().unwrap().families().is_empty());
    let ranges = |store: &Store<RealFs>| {
        store
            .missing_history()
            .iter()
            .map(|gap| (gap.seq, gap.min_time, gap.max_time))
            .collect::<Vec<_>>()
    };
    assert_eq!(ranges(&store), [(0, 10, 20), (2, 25, 26)]);
    checkpoint_first_sample(&store);
    ingest_late(&store, 2, &[(15, 1.5), (20, 20.0), (40, 4.0)]);
    assert_eq!(store.merge(true).unwrap(), 1);
    assert!(store.repair_history_part(0, b"invalid".to_vec()).is_err());
    let view = store.read_view();
    assert!(store.repair_history_part(2, last_bytes.clone()).unwrap());
    assert!(!store.repair_history_part(2, last_bytes).unwrap());
    assert_eq!(view.missing_history().len(), 2);
    assert_eq!(ranges(&store), [(0, 10, 20)]);
    assert_eq!(store.merge(true).unwrap(), 0);
    let before_first = fs::read(&manifest_path).unwrap();
    assert!(store.repair_history_part(0, first_bytes.clone()).unwrap());
    assert!(store.missing_history().is_empty());
    assert_eq!(store.merge(true).unwrap(), 0);
    let expected = [
        (10, 1.0_f64),
        (15, 1.5),
        (20, 20.0),
        (25, 2.5),
        (26, 2.6),
        (40, 4.0),
    ]
    .map(|(ts, value)| (ts, value.to_bits()));
    assert_eq!(seed_points(&store), expected);
    let mut fresh_id = None;
    store
        .export(
            &parse_selector(r#"{__name__="post_install_metric"}"#).unwrap(),
            0,
            100,
            |s, _, _| {
                fresh_id = Some(s.id());
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(fresh_id, Some(2));
    store.close().unwrap();
    drop((store, view));

    let inventory = secondary.join(successor_history::FILE_NAME);
    let genuine = fs::read(&inventory).unwrap();
    fs::remove_file(&inventory).unwrap();
    assert!(open_deferred(&secondary, f.binding()).is_err());
    fs::write(&inventory, b"{}\n").unwrap();
    assert!(open_deferred(&secondary, f.binding()).is_err());
    fs::write(&inventory, genuine).unwrap();

    // A rolled-back coverage publication cannot erase an exact durable repaired file.
    fs::write(&manifest_path, before_first).unwrap();
    let store = open_deferred(&secondary, f.binding()).unwrap();
    assert!(store.missing_history().is_empty());
    assert_eq!(seed_points(&store), expected);
    assert!(!store.repair_history_part(0, first_bytes).unwrap());
    store.close().unwrap();
    drop(store);
    success(f.run_for("check", &commit, &secondary, "secondary"));
    assert!(secondary.join("data/part-0000000000000000.cdp").is_file());
    assert!(secondary.join("data/part-0000000000000002.cdp").is_file());
    fs::remove_file(secondary.join("data/part-0000000000000000.cdp")).unwrap();
    assert!(
        open_deferred(&secondary, f.binding()).is_err(),
        "omitted published part must fail closed"
    );
}

#[test]
fn schema4_rejects_declared_bounds_outside_decoded_samples() {
    let mut f = Fixture::new(0, false);
    f.edit_descriptor(|doc| {
        doc["schema"] = json!(4);
        doc["parts"][0]["min_time"] = json!(9);
        doc["parts"][0]["max_time"] = json!(20);
    });
    let commit = "11".repeat(32);
    refusal(
        f.run("install", &commit),
        "history part bounds differ from seed",
    );
    assert!(!f.generation.exists());
}

#[test]
fn progressive_primary_rejects_inherited_omission_and_manifest_downgrade() {
    let mut f = Fixture::new(0, false);
    f.edit_descriptor(|doc| {
        doc["schema"] = json!(4);
        doc["parts"][0]["min_time"] = json!(10);
        doc["parts"][0]["max_time"] = json!(20);
    });
    let commit = "11".repeat(32);
    success(f.run("install", &commit));
    success(f.run("check-progressive", &commit));
    let inventory = f.generation.join(successor_history::FILE_NAME);
    assert_eq!(
        fs::read(&inventory).unwrap(),
        fs::read(f.seed.join("seed.json")).unwrap()
    );

    let store = open_generation(&f.generation, ReplicaRole::Primary, f.binding()).unwrap();
    assert!(store.missing_history().is_empty());
    checkpoint_first_sample(&store);
    ingest_late(&store, 2, &[(15, 1.5)]);
    assert_eq!(
        store.merge(true).unwrap(),
        1,
        "merge only the successor's new parts"
    );
    store.close().unwrap();
    drop(store);
    success(f.run("check-progressive", &commit));

    let path = f.generation.join("MANIFEST");
    let genuine = fs::read(&path).unwrap();
    assert_eq!(genuine[16], 8);
    let mut omitted = Manifest::decode(&genuine).unwrap();
    omitted.parts.retain(|part| part.seq != 0);
    assert!(!omitted.parts.is_empty());
    let valid_crc = omitted.encode();
    Manifest::decode(&valid_crc).unwrap();
    fs::write(&path, valid_crc).unwrap();
    // Even a valid authentic file left on disk cannot repair the primary's missing reference.
    assert!(f
        .generation
        .join("data/part-0000000000000000.cdp")
        .is_file());
    for mode in ["check", "check-progressive", "install"] {
        refusal(
            f.run(mode, &commit),
            "progressive primary manifest omitted an inherited part",
        );
    }
    fs::remove_file(f.generation.join("data/part-0000000000000000.cdp")).unwrap();
    refusal(
        f.run("check-progressive", &commit),
        "progressive primary manifest omitted an inherited part",
    );

    omitted.successor_progressive = false;
    fs::write(&path, omitted.encode()).unwrap();
    refusal(f.run("check-progressive", &commit), "must both be present");
    fs::remove_file(&inventory).unwrap();
    refusal(
        f.run("check-progressive", &commit),
        "expected an installed progressive successor",
    );
    refusal(
        f.run("install", &commit),
        "expected an installed progressive successor",
    );
}

#[test]
fn repair_crash_boundaries_preserve_authenticated_signed_ranges() {
    let mut f = Fixture::new(0, false);
    let mut bytes = Vec::new();
    let mut part = PartBuilder::new(-1, 0, 0, 1);
    part.add_run(&mut bytes, 0, &[-20, -10], &[1.0, 2.0])
        .unwrap();
    part.finish(&mut bytes).unwrap();
    let source = f.seed.join("data/part-0000000000000000.cdp");
    fs::write(&source, &bytes).unwrap();
    f.edit_descriptor(|doc| {
        doc["schema"] = json!(4);
        let entry = &mut doc["parts"][0];
        entry["day"] = json!(-1);
        entry["min_time"] = json!(-20);
        entry["max_time"] = json!(-10);
        entry["size"] = json!(bytes.len());
        entry["sha256"] = json!(hash(&bytes));
    });
    let bounds = Command::new(env!("CARGO_BIN_EXE_hourwing-rf2-successor"))
        .args(["bounds"])
        .arg(&source)
        .output()
        .unwrap();
    assert!(bounds.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&bounds.stdout).unwrap(),
        json!({"min_time":-20,"max_time":-10})
    );
    success(f.run_for(
        "install-deferred",
        &"11".repeat(32),
        &f.generation,
        "secondary",
    ));

    let fs = CrashFs::new();
    let root = Path::new("/generation");
    let data = root.join("data");
    fs.mkdir(root).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();
    fs.mkdir(&data).unwrap();
    for relative in [
        "MANIFEST",
        successor_history::FILE_NAME,
        "data/cat-0000000000000001.cdc",
    ] {
        let file = fs.open(&root.join(relative), Open::NEW).unwrap();
        write_all_at(
            &file,
            &std::fs::read(f.generation.join(relative)).unwrap(),
            0,
        )
        .unwrap();
        file.sync_all().unwrap();
    }
    fs.sync_dir(&data).unwrap();
    fs.sync_dir(root).unwrap();
    let contract = ReplicaEnrollment {
        stream: 3,
        epoch: 8,
        primary: B,
        secondary: C,
        role: ReplicaRole::Secondary,
    };
    let open = |fs| {
        Store::open_successor_deferred(
            fs,
            root,
            StoreConfig {
                background: false,
                ..Default::default()
            },
            contract,
            f.binding(),
        )
        .unwrap()
    };
    let store = open(fs.clone());
    let gap = store.missing_history()[0];
    assert_eq!((gap.seq, gap.min_time, gap.max_time), (0, -20, -10));
    fs.start_recording(128).unwrap();
    assert!(store.repair_history_part(0, bytes.clone()).unwrap());
    let steps = fs.steps();
    store.close().unwrap();
    drop(store);

    let final_path = data.join("part-0000000000000000.cdp");
    let mut found = [false; 2];
    for step in steps {
        for image in step.namespace_images(64).unwrap() {
            let has_file = image.files().contains_key(&final_path);
            found[usize::from(has_file)] = true;
            let recovered = open(image.recover());
            assert_eq!(
                recovered.missing_history().is_empty(),
                has_file,
                "{:?} {:?}",
                step.op,
                step.path
            );
            assert_eq!(
                recovered.repair_history_part(0, bytes.clone()).unwrap(),
                !has_file
            );
            assert!(recovered.missing_history().is_empty());
            recovered.close().unwrap();
        }
    }
    assert_eq!(found, [true, true]);
}

fn append_metadata(store: &Store<RealFs>) {
    let mut updates = Updates::default();
    updates.push(MetricMetadata {
        family: "seed_metric",
        kind: "gauge",
        help: "New help",
        unit: "seconds",
    });
    updates.push(MetricMetadata {
        family: "a_metric",
        kind: "counter",
        help: "Early",
        unit: "",
    });
    store.record_metric_metadata(&updates).unwrap();
}

fn checkpoint_first_sample(store: &Store<RealFs>) -> (ReplicaBatch, u64) {
    let mut batch = Batch::default();
    batch.push_series(
        [(b"__name__".as_slice(), b"post_install_metric".as_slice())],
        [(30, 3.0)],
    );
    let replica = ReplicaBatch {
        key: ReplicaKey {
            stream: 3,
            epoch: 8,
            primary: B,
            secondary: C,
            sequence: 1,
        },
        digest: [7; 32],
    };
    let lsn = store.ingest_replica(&mut batch, replica).unwrap();
    store.wait_durable(lsn).unwrap();
    assert!(store.checkpoint().unwrap());
    (replica, lsn)
}

fn success(out: Output) {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn refusal(out: Output, why: &str) {
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(why),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn assert_no_stage(dir: &Path) {
    assert!(!fs::read_dir(dir).unwrap().any(|r| r
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".rf2-")));
}

#[test]
fn stale_stage_and_same_binding_retry_leave_prior_data_intact() {
    let f = Fixture::new(0, false);
    let stale = f.tmp.path().join(".generation.installing");
    fs::create_dir(&stale).unwrap();
    fs::write(stale.join("owner"), b"abandoned").unwrap();
    let interrupted = f.tmp.path().join(".rf2-0123456789abcdef0123456789abcdef");
    fs::create_dir(&interrupted).unwrap();
    fs::write(interrupted.join("partial"), b"earlier process").unwrap();
    let commit = "1".repeat(64);
    success(f.run("install", &commit));
    let original = fs::read(f.generation.join("MANIFEST")).unwrap();
    assert_eq!(original[16], 5);
    assert!(!f.generation.join(FILE_NAME).exists());
    success(f.run("install", &commit));
    success(f.run("check", &commit));
    refusal(
        f.run("install", &"2".repeat(64)),
        "different contract or binding",
    );
    assert_eq!(fs::read(f.generation.join("MANIFEST")).unwrap(), original);
    assert_eq!(fs::read(stale.join("owner")).unwrap(), b"abandoned");
    assert_eq!(
        fs::read(interrupted.join("partial")).unwrap(),
        b"earlier process"
    );
    assert_eq!(
        fs::read_dir(f.tmp.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|r| r.file_name().to_string_lossy().starts_with(".rf2-"))
            .count(),
        1
    );

    let store = open_generation(&f.generation, ReplicaRole::Primary, f.binding()).unwrap();
    assert!(store.metric_metadata().unwrap().families().is_empty());
    append_metadata(&store);
    assert_eq!(
        fs::read(f.generation.join(FILE_NAME)).unwrap(),
        metadata_file(B.store_id, &[EARLIER_FAMILY, NEW_VARIANT].concat())
    );
    store.close().unwrap();
    drop(store);
    success(f.run("check", &commit));
    assert_eq!(fs::read(f.generation.join("MANIFEST")).unwrap(), original);
}

#[test]
fn matching_seed_digest_cannot_publish_a_corrupt_page() {
    let f = Fixture::new(0, true);
    refusal(f.run("install", &"1".repeat(64)), "page checksum mismatch");
    assert!(!f.generation.exists());
    assert_no_stage(f.tmp.path());
}

#[test]
fn matching_seed_digest_cannot_publish_an_unmapped_series() {
    let f = Fixture::new(1, false);
    refusal(f.run("install", &"1".repeat(64)), "undefined series");
    assert!(!f.generation.exists());
    assert_no_stage(f.tmp.path());
}

#[test]
fn portable_metadata_binds_each_disk_and_survives_successor_checkpoint_and_retry() {
    let mut f = Fixture::new(0, false);
    let records = [RECORD, SECOND_RECORD].concat();
    let portable = metadata_file(0, &records);
    f.with_metadata(&portable);
    let binding = f.binding();
    let commit = "1".repeat(64);
    let secondary = f.generation.with_file_name("secondary");

    for (path, role, local) in [(&f.generation, "primary", B), (&secondary, "secondary", C)] {
        success(f.run_for("install", &commit, path, role));
        assert_eq!(
            fs::read(path.join(FILE_NAME)).unwrap(),
            metadata_file(local.store_id, &records)
        );
        assert!(!path.join(PORTABLE).exists());
        let manifest = fs::read(path.join("MANIFEST")).unwrap();
        assert_eq!(manifest[16], 6);
        assert_eq!(
            Manifest::decode(&manifest).unwrap().successor_seed_metadata,
            Some(SeedMetadata {
                size: portable.len() as u64,
                sha256: Sha256::digest(&portable).into(),
            })
        );
    }
    assert_eq!(fs::read(f.seed.join(PORTABLE)).unwrap(), portable);
    fs::rename(&f.seed, f.seed.with_file_name("sent-seed")).unwrap();

    let store = open_generation(&f.generation, ReplicaRole::Primary, binding).unwrap();
    assert_eq!(
        store.metric_metadata().unwrap().families()["seed_metric"][0].help,
        "Help"
    );
    append_metadata(&store);
    assert_eq!(
        fs::read(f.generation.join(FILE_NAME)).unwrap(),
        metadata_file(
            B.store_id,
            &[records.as_slice(), NEW_VARIANT, EARLIER_FAMILY].concat(),
        )
    );
    let (replica, lsn) = checkpoint_first_sample(&store);
    store.close().unwrap();
    drop(store);

    success(f.run("install", &commit));
    success(f.run("check", &commit));
    success(f.run_for("install", &commit, &secondary, "secondary"));
    let store = open_generation(&f.generation, ReplicaRole::Primary, binding).unwrap();
    let snapshot = store.metric_metadata().unwrap();
    let descriptions: Vec<_> = snapshot.families()["seed_metric"]
        .iter()
        .map(|info| info.help.as_str())
        .collect();
    assert_eq!(descriptions, ["Help", "New help"]);
    assert_eq!(snapshot.families()["a_metric"][0].help, "Early");
    assert_eq!(snapshot.families()["zseed"][0].help, "Other");
    assert_eq!(store.replica_history(replica).unwrap()[0].last_lsn, lsn);
    store.close().unwrap();
    drop(store);

    // Reopen after a manifest rewrite still requires the catalog.
    fs::remove_file(f.generation.join(FILE_NAME)).unwrap();
    refusal(
        f.run("check", &commit),
        "required seed METRIC_METADATA is missing",
    );
}

#[test]
fn metadata_only_seed_starts_at_the_fence_and_can_checkpoint_its_first_sample() {
    let mut f = Fixture::new(0, false);
    let commit = "1".repeat(64);
    for path in fs::read_dir(f.seed.join("data")).unwrap() {
        fs::remove_file(path.unwrap().path()).unwrap();
    }
    f.edit_descriptor(|doc| {
        for field in ["checkpoint", "next_gen", "next_local", "next_file_seq"] {
            doc[field] = json!(0);
        }
        doc["parts"] = json!([]);
        doc["catalogs"] = json!([]);
        doc["replay_from"] = json!(1);
    });
    refusal(f.run("install", &commit), "invalid watermarks");
    f.with_metadata(&metadata_file(0, RECORD));
    f.edit_descriptor(|doc| doc["replay_from"] = json!(0));
    refusal(f.run("install", &commit), "invalid WAL cut");
    f.edit_descriptor(|doc| doc["replay_from"] = json!(1));
    success(f.run("install", &commit));
    success(f.run("check", &commit));

    let binding = f.binding();
    let store = open_generation(&f.generation, ReplicaRole::Primary, binding).unwrap();
    assert_eq!(store.stats().next_lsn, 1);
    assert_eq!(store.stats().series, 0);
    assert_eq!(
        store.metric_metadata().unwrap().families()["seed_metric"][0].help,
        "Help"
    );
    let (replica, lsn) = checkpoint_first_sample(&store);
    assert!(lsn >= 1);
    store.close().unwrap();
    drop(store);

    success(f.run("install", &commit));
    let store = open_generation(&f.generation, ReplicaRole::Primary, binding).unwrap();
    assert_eq!(store.stats().series, 1);
    assert_eq!(store.replica_history(replica).unwrap()[0].last_lsn, lsn);
    assert_eq!(
        store.metric_metadata().unwrap().families()["seed_metric"][0].help,
        "Help"
    );
    store.close().unwrap();
}

#[test]
fn unused_seed_requires_schema_three_and_survives_first_writes_and_merge() {
    let mut f = Fixture::new(0, false);
    let commit = "1".repeat(64);
    f.edit_descriptor(|doc| doc["schema"] = json!(3));
    refusal(f.run("install", &commit), "empty seed has data entries");
    for entry in fs::read_dir(f.seed.join("data")).unwrap() {
        fs::remove_file(entry.unwrap().path()).unwrap();
    }
    f.edit_descriptor(|doc| {
        doc["replay_from"] = json!(1);
        doc["parts"] = json!([]);
        doc["catalogs"] = json!([]);
        for field in ["checkpoint", "next_gen", "next_local", "next_file_seq"] {
            doc[field] = json!(0);
        }
    });
    f.edit_descriptor(|doc| doc["schema"] = json!(1));
    refusal(f.run("install", &commit), "invalid watermarks");
    f.edit_descriptor(|doc| doc["schema"] = json!(2));
    refusal(f.run("install", &commit), "unexpected seed keys");
    f.edit_descriptor(|doc| {
        doc["schema"] = json!(3);
        doc["replay_from"] = json!(0);
    });
    refusal(f.run("install", &commit), "invalid WAL cut");
    f.edit_descriptor(|doc| {
        doc["replay_from"] = json!(1);
        doc["next_local"] = json!(1);
    });
    refusal(
        f.run("install", &commit),
        "empty seed has nonzero watermarks",
    );
    f.edit_descriptor(|doc| doc["next_local"] = json!(0));
    fs::write(f.seed.join("data/unexpected"), []).unwrap();
    refusal(f.run("install", &commit), "unexpected data inventory");
    fs::remove_file(f.seed.join("data/unexpected")).unwrap();

    success(f.run("install", &commit));
    success(f.run("check", &commit));
    let manifest_path = f.generation.join("MANIFEST");
    let raw = fs::read(&manifest_path).unwrap();
    assert_eq!(raw[16], 7);
    let mut legacy = Manifest::decode(&raw).unwrap();
    assert!(legacy.successor_empty_seed);
    legacy.successor_empty_seed = false;
    assert!(Manifest::decode(&legacy.encode()).is_err());
    assert!(!f.generation.join(FILE_NAME).exists());

    let binding = f.binding();
    let store = open_generation(&f.generation, ReplicaRole::Primary, binding).unwrap();
    assert_eq!(store.stats().next_lsn, 1);
    assert_eq!(store.stats().series, 0);
    assert!(store.metric_metadata().unwrap().families().is_empty());
    let (replica, lsn) = checkpoint_first_sample(&store);
    let next = ReplicaBatch {
        key: ReplicaKey {
            sequence: 2,
            ..replica.key
        },
        digest: [8; 32],
    };
    let mut batch = Batch::default();
    batch.push_series(
        [(b"__name__".as_slice(), b"post_install_metric".as_slice())],
        [(40, 4.0)],
    );
    let next_lsn = store.ingest_replica(&mut batch, next).unwrap();
    store.wait_durable(next_lsn).unwrap();
    store.checkpoint().unwrap();
    assert_eq!(store.merge(true).unwrap(), 1);
    store.close().unwrap();
    drop(store);

    let mut manifest = Manifest::decode(&fs::read(manifest_path).unwrap()).unwrap();
    assert!(manifest.successor_empty_seed);
    manifest.parts.clear();
    manifest.catalogs.clear();
    for metadata in [
        None,
        Some(SeedMetadata {
            size: 32,
            sha256: [1; 32],
        }),
    ] {
        let mut legacy = manifest.clone();
        legacy.successor_empty_seed = false;
        legacy.successor_seed_metadata = metadata;
        assert!(Manifest::decode(&legacy.encode()).is_err());
    }
    assert!(Manifest::decode(&manifest.encode()).is_err());

    let store = open_generation(&f.generation, ReplicaRole::Primary, binding).unwrap();
    assert_eq!(store.stats().disk_samples, 2);
    assert_eq!(store.stats().disk_parts, 1);
    assert_eq!(
        store
            .replica_history(replica)
            .unwrap()
            .iter()
            .map(|r| r.last_lsn)
            .collect::<Vec<_>>(),
        [lsn, next_lsn]
    );
    store.close().unwrap();
}

#[test]
fn installed_generation_rejects_invalid_metadata_and_valid_seed_replacements() {
    let mut f = Fixture::new(0, false);
    let records = [RECORD, SECOND_RECORD].concat();
    f.with_metadata(&metadata_file(0, &records));
    let commit = "1".repeat(64);
    success(f.run("install", &commit));
    let manifest = fs::read(f.generation.join("MANIFEST")).unwrap();
    let path = f.generation.join(FILE_NAME);
    let original = fs::read(&path).unwrap();
    let old_snapshot = metadata_file(B.store_id, RECORD);
    let changed_record = b"\x02\x0bseed_metric\x04Gone\x07seconds".as_slice();
    let replacement = metadata_file(B.store_id, &[changed_record, SECOND_RECORD].concat());
    assert_eq!(replacement.len(), original.len());
    let mut damaged = original.clone();
    damaged[18] ^= 1;
    fs::remove_file(&path).unwrap();

    for (bytes, reason) in [
        (None, "required seed METRIC_METADATA is missing"),
        (Some(damaged), "checksum mismatch"),
        (
            Some(metadata_file(B.store_id, &[])),
            "shorter than the committed seed",
        ),
        (Some(metadata_file(C.store_id, &records)), "different store"),
        (Some(old_snapshot), "shorter than the committed seed"),
        (Some(replacement), "seed prefix digest mismatch"),
    ] {
        if let Some(bytes) = bytes {
            fs::write(&path, bytes).unwrap();
        }
        refusal(f.run("install", &commit), reason);
        refusal(f.run("check", &commit), reason);
        let err = open_generation(&f.generation, ReplicaRole::Primary, f.binding())
            .err()
            .unwrap();
        assert!(err.to_string().contains(reason), "{err}");
        assert_eq!(fs::read(f.generation.join("MANIFEST")).unwrap(), manifest);
    }
    fs::write(path, original).unwrap();
    success(f.run("check", &commit));
    assert_no_stage(f.tmp.path());
}

#[test]
fn bad_portable_catalog_never_publishes_a_generation() {
    let mut f = Fixture::new(0, false);
    let commit = "1".repeat(64);
    for (bytes, reason) in [
        (metadata_file(B.store_id, RECORD), "different store"),
        (
            metadata_file(0, &[]),
            "invalid seed METRIC_METADATA commitment size",
        ),
        (metadata_file(0, &[8]), "invalid METRIC_METADATA type"),
        (
            metadata_file(0, &[RECORD, RECORD].concat()),
            "duplicate or over-limit",
        ),
    ] {
        f.with_metadata(&bytes);
        refusal(f.run("install", &commit), reason);
        assert!(!f.generation.exists());
        assert_no_stage(f.tmp.path());
    }

    f.with_metadata(&metadata_file(0, RECORD));
    let extra = f.seed.join("data/extra");
    fs::create_dir(&extra).unwrap();
    refusal(f.run("install", &commit), "unexpected data inventory");
    fs::remove_dir(extra).unwrap();
    f.edit_descriptor(|doc| doc["metric_metadata"]["sha256"] = json!("a".repeat(64)));
    refusal(
        f.run("install", &commit),
        "metric metadata contents mismatch",
    );
    f.edit_descriptor(|doc| doc["metric_metadata"]["size"] = json!(MAX_FILE_BYTES + 1));
    refusal(f.run("install", &commit), "invalid metric metadata size");
    f.with_metadata(&metadata_file(0, RECORD));
    f.edit_descriptor(|doc| doc["parts"] = json!([]));
    refusal(f.run("install", &commit), "invalid seed entries");
    // Empty lists with historical watermarks may have omitted checkpointed data.
    f.edit_descriptor(|doc| doc["catalogs"] = json!([]));
    refusal(f.run("install", &commit), "incomplete successor seed");
    assert!(!f.generation.exists());
    assert_no_stage(f.tmp.path());
}
