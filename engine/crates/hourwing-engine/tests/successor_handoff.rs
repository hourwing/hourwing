//! Linux integration test using real v4 stores, the fenced data-only seed tools and the v5 installer.
//! Build the hourwing-rf2-successor binary first; HOURWING_RF2_SUCCESSOR_BIN can name its exact path.
//! HOURWING_RF2_STAGE and HOURWING_RF2_SEED can locate the reviewed scripts outside the checkout layout.
//! The commit pin is an engine fixture. A membership proof and its voters are tested above this layer.
//! From worktree/engine run:
//! cargo +1.88.0 build --offline --locked -j1 -p hourwing --bin hourwing-rf2-successor
//! cargo +1.88.0 test --offline --locked -j1 -p hourwing-engine --test successor_handoff -- --include-ignored --test-threads=1
#![cfg(target_os = "linux")]

use hourwing_engine::manifest::Manifest;
use hourwing_engine::query::parse_selector;
use hourwing_engine::replica_batch::{
    ReplicaBatch, ReplicaEnrollment, ReplicaKey, ReplicaMember, ReplicaReceipt, ReplicaRole,
};
use hourwing_engine::store::{Batch, Store, StoreConfig, SuccessorBinding};
use hourwing_faultfs::RealFs;
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

const A: ReplicaMember = ReplicaMember {
    node: 11,
    incarnation: 2,
    store_id: 101,
};
const B: ReplicaMember = ReplicaMember {
    node: 22,
    incarnation: 4,
    store_id: 202,
};
const C: ReplicaMember = ReplicaMember {
    node: 33,
    incarnation: 6,
    store_id: 303,
};
const STREAM: u32 = 3;
const OLD: u64 = 7;
const NEW: u64 = 8;
type Snapshot = BTreeMap<String, (u64, BTreeMap<i64, u64>)>;

fn cfg() -> StoreConfig {
    StoreConfig {
        background: false,
        ..StoreConfig::default()
    }
}

fn pair(
    primary: ReplicaMember,
    secondary: ReplicaMember,
    epoch: u64,
    role: ReplicaRole,
) -> ReplicaEnrollment {
    ReplicaEnrollment {
        stream: STREAM,
        epoch,
        primary,
        secondary,
        role,
    }
}

fn key(c: ReplicaEnrollment, seq: u64, digest: u8) -> ReplicaBatch {
    ReplicaBatch {
        key: ReplicaKey {
            stream: c.stream,
            epoch: c.epoch,
            primary: c.primary,
            secondary: c.secondary,
            sequence: seq,
        },
        digest: [digest; 32],
    }
}

fn points(rows: &[(&'static str, i64, f64)]) -> Batch<'static> {
    let mut b = Batch::default();
    for &(series, t, v) in rows {
        b.push_series(
            [
                (b"__name__".as_slice(), b"handoff_points".as_slice()),
                (b"series".as_slice(), series.as_bytes()),
            ],
            [(t, v)],
        );
    }
    b
}

fn raw(db: &Store<RealFs>) -> Snapshot {
    let mut result = Snapshot::new();
    let selectors = parse_selector(r#"{__name__="handoff_points"}"#).unwrap();
    db.export(&selectors, i64::MIN, i64::MAX, |s, ts, vs| {
        let mut labels = vec![];
        s.labels(&mut labels);
        assert_eq!(labels.len(), 2);
        assert!(labels.contains(&(b"__name__".as_slice(), b"handoff_points".as_slice())));
        let (_, value) = labels.iter().find(|(k, _)| *k == b"series").unwrap();
        let series = std::str::from_utf8(value).unwrap().to_owned();
        let (id, rows) = result
            .entry(series)
            .or_insert_with(|| (s.id(), BTreeMap::new()));
        assert_eq!(*id, s.id(), "one full label set must retain one ID");
        assert_eq!(ts.len(), vs.len());
        for (&t, &v) in ts.iter().zip(vs) {
            assert_eq!(
                rows.insert(t, v.to_bits()),
                None,
                "duplicate exported point"
            );
        }
        Ok(())
    })
    .unwrap();
    result
}

fn checked(cmd: &mut Command) -> String {
    let output = cmd
        .output()
        .unwrap_or_else(|e| panic!("could not execute {cmd:?}: {e}"));
    assert!(
        output.status.success(),
        "{cmd:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn tool(var: &str, legacy_var: &str, fallback: PathBuf) -> PathBuf {
    let path = env::var_os(var)
        .or_else(|| env::var_os(legacy_var))
        .map(PathBuf::from)
        .unwrap_or(fallback);
    assert!(path.is_file(), "{var} missing: {}", path.display());
    path
}

fn hex_bytes(s: &str) -> [u8; 32] {
    assert_eq!(s.len(), 64);
    let mut bytes = [0; 32];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap();
    }
    bytes
}

#[test]
fn matching_v4_members_and_nonzero_pins_cannot_upgrade_a_source_disk() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("old-b");
    let enrolled = pair(A, B, OLD, ReplicaRole::Secondary);
    let old = Store::create_replica(RealFs::default(), &root, cfg(), enrolled).unwrap();
    let receipt = key(enrolled, 1, 0x47);
    let lsn = old
        .ingest_replica(&mut points(&[("keep", 12, 10.25)]), receipt)
        .unwrap();
    old.wait_durable(lsn).unwrap();
    old.close().unwrap();
    drop(old);
    let manifest = fs::read(root.join("MANIFEST")).unwrap();
    let original_wal = fs::read_dir(root.join("wal")).unwrap().count();
    let pins = SuccessorBinding {
        committed_config: [1; 32],
        seed: [2; 32],
    };
    assert!(Store::open_successor(RealFs::default(), &root, cfg(), enrolled, pins).is_err());
    assert_eq!(fs::read(root.join("MANIFEST")).unwrap(), manifest);
    assert_eq!(
        fs::read_dir(root.join("wal")).unwrap().count(),
        original_wal
    );
    let unchanged = Store::open_replica(RealFs::default(), &root, cfg(), enrolled).unwrap();
    assert_eq!(
        unchanged.replica_history(receipt).unwrap(),
        [ReplicaReceipt {
            batch: receipt,
            last_lsn: lsn
        }]
    );
    assert_eq!(
        raw(&unchanged)["keep"].1,
        BTreeMap::from([(12, 10.25f64.to_bits())])
    );
    unchanged.close().unwrap();
}

#[test]
#[ignore = "Linux handoff gate requires the sibling Hourwing installer and both reviewed seed scripts"]
fn real_seed_preserves_ids_and_first_successor_receipts_across_checkpoint() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let project = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .unwrap();
    let stage = tool(
        "HOURWING_RF2_STAGE",
        "CDB_RF2_STAGE",
        project.join("rf2-acceptance/three-host/recovery/stage.py"),
    );
    let seed = tool(
        "HOURWING_RF2_SEED",
        "CDB_RF2_SEED",
        project.join("rf2-successor/recovery/seed.py"),
    );
    let test_bin = env::current_exe().unwrap();
    let install = tool(
        "HOURWING_RF2_SUCCESSOR_BIN",
        "CDB_RF2_SUCCESSOR_BIN",
        test_bin
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("hourwing-rf2-successor"),
    );

    let a_dir = root.join("a-old");
    let b_dir = root.join("b-old");
    let old_b = pair(A, B, OLD, ReplicaRole::Secondary);
    let before = key(old_b, 1, 0x25);
    let existing = [("keep", -11, -0.0), ("cold", 17, f64::from_bits(1))];
    let mut source = None;
    let mut old_receipt_lsn = None;
    for (path, role) in [
        (&a_dir, ReplicaRole::Primary),
        (&b_dir, ReplicaRole::Secondary),
    ] {
        let db =
            Store::create_replica(RealFs::default(), path, cfg(), pair(A, B, OLD, role)).unwrap();
        let lsn = db
            .ingest_prepared_replica(&mut points(&existing), before, 0)
            .unwrap();
        db.wait_durable(lsn).unwrap();
        assert!(db.checkpoint().unwrap());
        let exported = raw(&db);
        assert_eq!(exported.len(), 2);
        assert_eq!(
            exported["keep"].1,
            BTreeMap::from([(-11, (-0.0f64).to_bits())])
        );
        assert_eq!(exported["cold"].1, BTreeMap::from([(17, 1)]));
        assert_ne!(exported["keep"].0, exported["cold"].0);
        if let Some(first) = &source {
            assert_eq!(first, &exported);
        } else {
            source = Some(exported);
        }
        db.fence_stream(STREAM, NEW).unwrap();
        db.checkpoint().unwrap();
        db.close().unwrap();
        if role == ReplicaRole::Secondary {
            old_receipt_lsn = Some(lsn);
        }
    }
    let source = source.unwrap();
    let old_contract = root.join("old-contract");
    let new_contract = root.join("new-contract");
    fs::write(&old_contract, "3 7 11 2 101 22 4 202\n").unwrap();
    fs::write(&new_contract, "3 8 22 4 202 33 6 303\n").unwrap();
    let cut = root.join("cut");
    // A with the same rows and pair contract cannot pose as B's disk or emit B's seed.
    let refused = Command::new("python3")
        .arg("-I")
        .arg(&stage)
        .arg("pack")
        .arg(&a_dir)
        .arg(&old_contract)
        .arg("8")
        .arg(&cut)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("expected v4 B disk"));
    assert!(!cut.exists());
    checked(
        Command::new("python3")
            .arg("-I")
            .arg(&stage)
            .arg("pack")
            .arg(&b_dir)
            .arg(&old_contract)
            .arg("8")
            .arg(&cut),
    );
    let cut_sha = checked(Command::new("sha256sum").arg(&cut))
        .split_whitespace()
        .next()
        .unwrap()
        .to_owned();
    let quarantine = root.join(format!("{cut_sha}.quarantine"));
    fs::rename(&cut, &quarantine).unwrap();
    let bundle = root.join("b-proof");
    let seed_sha = checked(
        Command::new("python3")
            .arg("-I")
            .arg(&seed)
            .arg("emit")
            .arg(&quarantine)
            .arg(&cut_sha)
            .arg(&old_contract)
            .arg("8")
            .arg(&bundle)
            .arg("--stage")
            .arg(&stage),
    );
    checked(
        Command::new("python3")
            .arg("-I")
            .arg(&seed)
            .arg("receive")
            .arg(&seed_sha)
            .args(["3", "7", "8"])
            .arg(&root)
            .stdin(Stdio::from(
                fs::File::open(bundle.join("seed.wire")).unwrap(),
            )),
    );
    let seed_dir = root.join(&seed_sha);
    let seed_binding = hex_bytes(&seed_sha);
    // This fixture pins only an opaque digest. No one-voter or two-voter assertion can be made here.
    let config_hex = "41".repeat(32);
    let bind = SuccessorBinding {
        committed_config: hex_bytes(&config_hex),
        seed: seed_binding,
    };

    let incomplete = root.join("uninstalled");
    let try_install = |dest: &Path, role: &str, commit: &str, seed_digest: &str| {
        Command::new(&install)
            .arg("install")
            .arg(&seed_dir)
            .arg(dest)
            .arg(&new_contract)
            .arg(role)
            .arg(commit)
            .arg(seed_digest)
            .output()
            .unwrap()
    };
    for (commit, seed_pin, reason) in [
        (
            "00".repeat(32),
            seed_sha.clone(),
            "missing commit or seed digest",
        ),
        (
            config_hex.clone(),
            "21".repeat(32),
            "wrong seed descriptor digest",
        ),
    ] {
        let rejected = try_install(&incomplete, "secondary", &commit, &seed_pin);
        assert!(!rejected.status.success());
        assert!(String::from_utf8_lossy(&rejected.stderr).contains(reason));
    }
    assert!(!incomplete.exists());
    let next_b = pair(B, C, NEW, ReplicaRole::Primary);
    let next_c = pair(B, C, NEW, ReplicaRole::Secondary);
    let fresh = key(next_b, 1, 0x83);
    let new_rows = [("keep", 20, 2.25), ("new", 21, 17.0)];
    let b_new = root.join("b-new");
    let c_new = root.join("c-new");
    for (path, role) in [(&b_new, "primary"), (&c_new, "secondary")] {
        let result = try_install(path, role, &config_hex, &seed_sha);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    let open =
        |p: &Path, c, binding| Store::open_successor(RealFs::default(), p, cfg(), c, binding);
    assert!(open(&b_dir, next_c, bind).is_err());
    assert!(Store::open_replica(RealFs::default(), &c_new, cfg(), next_c).is_err());
    assert!(open(&c_new, next_b, bind).is_err());
    assert!(open(&c_new, old_b, bind).is_err());
    assert!(open(
        &c_new,
        next_c,
        SuccessorBinding {
            committed_config: [0x42; 32],
            ..bind
        }
    )
    .is_err());
    assert!(open(
        &c_new,
        next_c,
        SuccessorBinding {
            seed: [0x21; 32],
            ..bind
        }
    )
    .is_err());

    // Reject a valid-CRC, correct-new-member receipt that claims an old B LSN as a new C receipt.
    let manifest_path = c_new.join("MANIFEST");
    let genuine = fs::read(&manifest_path).unwrap();
    let mut forged = Manifest::decode(&genuine).unwrap();
    assert_eq!(forged.store_id, C.store_id);
    assert!(forged.replica_receipts.is_empty());
    forged.replica_receipts.push(ReplicaReceipt {
        batch: fresh,
        last_lsn: old_receipt_lsn.unwrap(),
    });
    fs::write(&manifest_path, forged.encode()).unwrap();
    assert!(Manifest::decode(&fs::read(&manifest_path).unwrap())
        .unwrap_err()
        .to_string()
        .contains("invalid checkpointed replica receipt"));
    assert!(open(&c_new, next_c, bind).is_err());
    fs::write(&manifest_path, genuine).unwrap();

    let b = open(&b_new, next_b, bind).unwrap();
    let c = open(&c_new, next_c, bind).unwrap();
    assert_eq!((b.store_id(), c.store_id()), (B.store_id, C.store_id));
    for db in [&b, &c] {
        assert_eq!(raw(db), source);
        assert!(db.replica_history(fresh).unwrap().is_empty());
        let wal = db.stats().next_lsn;
        assert!(db.replica_history(before).is_err());
        assert!(db
            .ingest_prepared_replica(&mut points(&existing), before, 0)
            .is_err());
        let stale = ReplicaBatch {
            key: ReplicaKey {
                epoch: OLD,
                ..fresh.key
            },
            ..fresh
        };
        assert!(db.check_stream_epoch(STREAM, OLD).is_err());
        assert!(db
            .ingest_prepared_replica(&mut points(&new_rows), stale, 0)
            .is_err());
        db.check_stream_epoch(STREAM, NEW).unwrap();
        assert_eq!(db.stats().next_lsn, wal);
    }
    let lsn_b = b
        .ingest_prepared_replica(&mut points(&new_rows), fresh, 0)
        .unwrap();
    b.wait_durable(lsn_b).unwrap();
    assert!(c.replica_history(fresh).unwrap().is_empty());
    assert_eq!(raw(&c), source);
    let lsn_c = c
        .ingest_prepared_replica(&mut points(&new_rows), fresh, 0)
        .unwrap();
    c.wait_durable(lsn_c).unwrap();
    for (db, lsn) in [(&b, lsn_b), (&c, lsn_c)] {
        assert_eq!(
            db.replica_history(fresh).unwrap(),
            [ReplicaReceipt {
                batch: fresh,
                last_lsn: lsn
            }]
        );
        assert!(db.checkpoint().unwrap());
        db.close().unwrap();
    }
    drop((b, c));
    let mut expected = source.clone();
    expected
        .get_mut("keep")
        .unwrap()
        .1
        .insert(20, 2.25f64.to_bits());
    let mut first_new_id = None;
    for (path, contract, lsn) in [(&b_new, next_b, lsn_b), (&c_new, next_c, lsn_c)] {
        let cold = open(path, contract, bind).unwrap();
        let snapshot = raw(&cold);
        let new_id = snapshot["new"].0;
        assert!(!source.values().any(|(id, _)| *id == new_id));
        if let Some(other) = first_new_id {
            assert_eq!(new_id, other);
        }
        first_new_id = Some(new_id);
        expected.insert(
            "new".into(),
            (new_id, BTreeMap::from([(21, 17.0f64.to_bits())])),
        );
        assert_eq!(snapshot, expected);
        assert_eq!(
            cold.replica_history(fresh).unwrap(),
            [ReplicaReceipt {
                batch: fresh,
                last_lsn: lsn
            }]
        );
        let wal = cold.stats().next_lsn;
        assert_eq!(
            cold.ingest_prepared_replica(&mut points(&new_rows), fresh, 1)
                .unwrap(),
            lsn
        );
        assert!(cold
            .ingest_prepared_replica(&mut points(&new_rows), key(next_b, 1, 0xff), 1)
            .is_err());
        assert!(cold.ingest_replica(&mut points(&existing), before).is_err());
        assert_eq!(cold.stats().next_lsn, wal);
        assert_eq!(raw(&cold), expected);
        cold.close().unwrap();
    }
}
