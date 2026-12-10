use super::*;
use crate::replica_batch::ReplicaKey;
use crate::store::{Batch, Store, StoreConfig};
use hourwing_faultfs::RealFs;
use std::fs;

// All fixture identities use one-byte varints. The body starts with a version,
// an 8-byte little-endian store ID, and three scope varints before the ordered pair.
const PAIR_START: usize = 12;
const PAIR_AND_ROLE: [u8; 7] = [11, 12, 13, 21, 22, 23, 0];
const KEY: [u8; 9] = [7, 9, 11, 12, 13, 21, 22, 23, 1];
const CONTRACT: ReplicaEnrollment = ReplicaEnrollment {
    stream: 7,
    epoch: 9,
    primary: ReplicaMember {
        node: 11,
        incarnation: 12,
        store_id: 13,
    },
    secondary: ReplicaMember {
        node: 21,
        incarnation: 22,
        store_id: 23,
    },
    role: ReplicaRole::Primary,
};

fn config() -> StoreConfig {
    StoreConfig {
        background: false,
        ..Default::default()
    }
}

// Independent reflected Castagnoli calculation. Reframe each mutated body so
// even the size-changing legacy fixtures must get past header and CRC validation.
fn frame_with_magic(magic: &[u8; 8], body: &[u8]) -> Vec<u8> {
    let mut crc = u32::MAX;
    for &byte in body {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0x82f6_3b78 } else { 0 };
        }
    }
    let mut file = magic.to_vec();
    file.extend_from_slice(&u32::try_from(body.len()).unwrap().to_le_bytes());
    file.extend_from_slice(&(!crc).to_le_bytes());
    file.extend_from_slice(body);
    file
}

fn frame(body: &[u8]) -> Vec<u8> {
    frame_with_magic(b"HWMAN001", body)
}

fn legacy_frame(body: &[u8]) -> Vec<u8> {
    frame_with_magic(b"CDBMAN01", body)
}

// Capture bytes emitted by both actual installation paths.
fn manifest_bodies() -> [Vec<u8>; 2] {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("MANIFEST");
    let db = Store::create_replica(RealFs::default(), dir.path(), config(), CONTRACT).unwrap();
    let initial = fs::read(&path).unwrap();
    let identity = ReplicaBatch {
        key: ReplicaKey {
            stream: CONTRACT.stream,
            epoch: CONTRACT.epoch,
            primary: CONTRACT.primary,
            secondary: CONTRACT.secondary,
            sequence: 1,
        },
        digest: [0x5a; 32],
    };
    let mut batch = Batch::default();
    batch.push_series([(&b"__name__"[..], &b"crc_fixture"[..])], [(1000, 1.25)]);
    let lsn = db.ingest_replica(&mut batch, identity).unwrap();
    db.wait_durable(lsn).unwrap();
    assert!(db.checkpoint().unwrap());
    let checkpoint = fs::read(path).unwrap();
    let empty = Manifest::decode(&initial).unwrap();
    assert_eq!(empty.checkpoint, 0);
    assert!(empty.parts.is_empty() && empty.replica_receipts.is_empty());
    let installed = Manifest::decode(&checkpoint).unwrap();
    assert_eq!(installed.checkpoint, 1);
    assert_eq!(installed.parts.len(), 1);
    assert_eq!(
        installed.replica_receipts,
        [ReplicaReceipt {
            batch: identity,
            last_lsn: lsn
        }]
    );
    assert!(lsn < 128, "fixture locator assumes a one-byte LSN");
    [initial, checkpoint].map(|file| {
        assert_eq!(&file[..8], MAGIC);
        let body = &file[16..];
        assert_eq!(
            frame(body),
            file,
            "independent framing must reproduce canonical bytes"
        );
        assert_eq!(
            Manifest::decode(&legacy_frame(body)).unwrap(),
            Manifest::decode(&file).unwrap()
        );
        assert_eq!(body[0], 4);
        assert_eq!(
            &body[PAIR_START..PAIR_START + PAIR_AND_ROLE.len()],
            &PAIR_AND_ROLE
        );
        assert_eq!(
            Manifest::decode(&file).unwrap().replica_enrollment,
            Some(CONTRACT)
        );
        body.to_vec()
    })
}

fn receipt_key_offset(body: &[u8]) -> usize {
    // The last checkpoint record is key | digest[32] | original LSN.
    let offset = body.len() - (KEY.len() + 32 + 1);
    assert_eq!(&body[offset..offset + KEY.len()], &KEY);
    offset
}

fn assert_corrupt(body: &[u8], case: &str) {
    for framed in [frame(body), legacy_frame(body)] {
        match Manifest::decode(&framed) {
            Err(Error::Corrupt(reason)) => {
                assert!(
                    !reason.contains("checksum")
                        && !reason.contains("header")
                        && !reason.contains("length mismatch"),
                    "{case}: {reason}"
                );
            }
            other => panic!("{case}: expected corrupt manifest, got {other:?}"),
        }
    }
}

#[test]
fn valid_crc_rejects_v4_field_and_version_mismatches() {
    let [initial, checkpoint] = manifest_bodies();
    for body in [&initial, &checkpoint] {
        for (case, offset, replacement) in [
            ("local store differs from primary", 1, 14),
            ("role points at other store", PAIR_START + 6, 1),
            ("unknown role", PAIR_START + 6, 2),
            ("duplicate member store", PAIR_START + 5, 13),
            ("v4 fields under v3 tag", 0, 3),
            ("unknown version", 0, 5),
        ] {
            let mut bad = body.to_vec();
            assert_ne!(bad[offset], replacement);
            bad[offset] = replacement;
            assert_corrupt(&bad, case);
        }
    }
    assert_eq!(initial.last(), Some(&0));
    assert_corrupt(
        &initial[..initial.len() - 1],
        "v4 missing its receipt count",
    );
    let key = receipt_key_offset(&checkpoint);
    let mut no_receipts = checkpoint[..key].to_vec();
    assert_eq!(no_receipts.pop(), Some(1));
    no_receipts.push(0);
    assert_corrupt(&no_receipts, "checkpoint has parts and zero receipts");
    for (field, offset) in [
        ("primary node", 2),
        ("primary incarnation", 3),
        ("primary store", 4),
        ("secondary node", 5),
        ("secondary incarnation", 6),
        ("secondary store", 7),
    ] {
        let mut bad = checkpoint.clone();
        bad[key + offset] = 99; // Still a valid member in isolation.
        assert_corrupt(&bad, field);
    }
}

fn assert_open_denied(body: &[u8]) {
    for bytes in [frame(body), legacy_frame(body)] {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("MANIFEST");
        fs::write(&manifest, &bytes).unwrap();
        assert!(matches!(
            Store::open_replica(RealFs::default(), dir.path(), config(), CONTRACT),
            Err(Error::Invalid(reason)) if reason.contains("membership")
        ));
        assert_eq!(fs::read(manifest).unwrap(), bytes);
        assert!(!dir.path().join("data").exists());
        assert!(!dir.path().join("wal").exists());
    }
}

#[test]
fn valid_crc_cannot_authorize_a_legacy_or_replaced_contract() {
    let [initial, checkpoint] = manifest_bodies();
    for (body, receipt_key) in [
        (&initial, None),
        (&checkpoint, Some(receipt_key_offset(&checkpoint))),
    ] {
        // A different peer consistently recorded in the contract and history is
        // structurally valid. Only the trusted contract comparison can reject it.
        let mut other = body.to_vec();
        other[PAIR_START + 4] = 99; // secondary incarnation
        if let Some(key) = receipt_key {
            other[key + 6] = 99;
        }
        let actual = Manifest::decode(&frame(&other))
            .unwrap()
            .replica_enrollment
            .unwrap();
        assert_eq!(actual.secondary.incarnation, 99);
        assert_open_denied(&other);
    }

    // V3 has the same checkpoint tail but no enrolled members or local role.
    let mut legacy = checkpoint;
    legacy.drain(PAIR_START..PAIR_START + PAIR_AND_ROLE.len());
    legacy[0] = 3;
    let old = Manifest::decode(&frame(&legacy)).unwrap();
    assert_eq!(Manifest::decode(&legacy_frame(&legacy)).unwrap(), old);
    assert_eq!(old.replica_enrollment, None);
    assert_eq!(old.replica_receipts.len(), 1);
    assert_open_denied(&legacy);
    legacy[0] = 4;
    assert_corrupt(&legacy, "v3 fields under v4 tag");
}

#[test]
fn legacy_cdbman01_manifest_reopens_and_upgrades_to_hwman001() {
    let [initial, _] = manifest_bodies();
    let dir = tempfile::tempdir().unwrap();
    let manifest_path = dir.path().join("MANIFEST");
    let legacy_bytes = legacy_frame(&initial);
    assert_eq!(&legacy_bytes[..8], LEGACY_MAGIC);
    fs::write(&manifest_path, &legacy_bytes).unwrap();

    let db = Store::open_replica(RealFs::default(), dir.path(), config(), CONTRACT).unwrap();
    let identity = ReplicaBatch {
        key: ReplicaKey {
            stream: CONTRACT.stream,
            epoch: CONTRACT.epoch,
            primary: CONTRACT.primary,
            secondary: CONTRACT.secondary,
            sequence: 1,
        },
        digest: [0x3c; 32],
    };
    let mut batch = Batch::default();
    batch.push_series([(&b"__name__"[..], &b"upgrade_fixture"[..])], [(2000, 3.5)]);
    let lsn = db.ingest_replica(&mut batch, identity).unwrap();
    db.wait_durable(lsn).unwrap();
    assert!(db.checkpoint().unwrap());
    db.close().unwrap();
    drop(db);

    let upgraded = fs::read(&manifest_path).unwrap();
    assert_eq!(&upgraded[..8], MAGIC);
    assert_eq!(Manifest::decode(&upgraded).unwrap().checkpoint, 1);
    let reopened = Store::open_replica(RealFs::default(), dir.path(), config(), CONTRACT).unwrap();
    assert_eq!(reopened.stats().checkpoints, 1);
}
