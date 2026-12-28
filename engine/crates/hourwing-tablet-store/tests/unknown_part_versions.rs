// SPDX-License-Identifier: Apache-2.0
//! Unknown numeric versions must fail before recovery can rewrite or reclaim any files.

use hourwing_encoding::varint::Reader;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeWriteBatch,
    OriginSeq, ReadWatermark, Result, SampleValue, ScopeGroupId, ScopeId, SimClock, SimStepEngine,
    SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq,
    TabletStorageEngine, TabletWriteSubBatch, L0_PART_MAGIC, MANIFEST_MAGIC, PART_MAGIC,
};
use hourwing_tablet_store::{
    codec::{compress_framed_block, decompress_framed_block},
    inspect_store_readonly, l0_part_filename, l1_part_filename, PersistentTabletPool,
    TabletPoolConfig, L0_FOOTER_LEN, L1_FOOTER_LEN, MANIFEST_FILENAME, MANIFEST_HEADER_LEN,
    MANIFEST_TEMP_FILENAME,
};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

const TABLET: TabletId = TabletId(1);
const SCOPE: ScopeId = ScopeId(2);
const EPOCH: Epoch = Epoch(1);
type Pool = PersistentTabletPool<RealFs, SimClock>;

fn open(root: &Path) -> Result<Pool> {
    Pool::open_product(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
}

fn register(root: &Path, catalog_v2: bool) -> Pool {
    let mut pool = open(root).unwrap();
    if catalog_v2 {
        pool.enable_catalog_v2();
    }
    let slots = SlotRange::new(0, 127).unwrap();
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, EPOCH),
    ))
    .unwrap();
    pool
}

fn snapshot(root: &Path) -> BTreeMap<OsString, (u64, SystemTime, Vec<u8>)> {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            let bytes = fs::read(entry.path()).unwrap();
            (
                entry.file_name(),
                (meta.ino(), meta.modified().unwrap(), bytes),
            )
        })
        .collect()
}

fn rejected(path: &Path, bytes: &[u8]) -> ContractError {
    let root = path.parent().unwrap();
    fs::write(path, bytes).unwrap();
    // Successful recovery would delete this orphan. Both failures must leave it in place.
    fs::write(root.join(MANIFEST_TEMP_FILENAME), b"pending").unwrap();
    let before = snapshot(root);
    let error = inspect_store_readonly(root).unwrap_err();
    assert_eq!(snapshot(root), before);
    assert_eq!(open(root).err(), Some(error.clone()));
    assert_eq!(snapshot(root), before);
    error
}

fn unknown(path: &Path, bytes: &[u8], format: &'static str, found: u32) {
    let error = rejected(path, bytes);
    assert_eq!(error, ContractError::UnsupportedFormat { format, found });
    assert_eq!(error.to_string(), format!("unsupported {format}: {found}"));
}

fn corrupt(path: &Path, bytes: &[u8]) {
    let error = rejected(path, bytes);
    assert!(
        matches!(error, ContractError::CorruptFormat(_)),
        "{error:?}"
    );
}

fn seal(header: &mut [u8]) {
    let crc = crc32c::crc32c(&header[..28]);
    header[28..32].copy_from_slice(&crc.to_le_bytes());
}

#[derive(Clone, Copy)]
enum Part {
    L0,
    L1,
}

impl Part {
    fn footer_len(self) -> usize {
        match self {
            Self::L0 => L0_FOOTER_LEN,
            Self::L1 => L1_FOOTER_LEN,
        }
    }

    fn with_version(self, file: &[u8], version: u32) -> Vec<u8> {
        let (body, footer) = file.split_at(file.len() - self.footer_len());
        let offset = u64::from_le_bytes(footer[..8].try_into().unwrap()) as usize;
        let (pages, index) = body.split_at(offset);
        let mut raw = match self {
            Self::L0 => {
                assert_eq!(&footer[16..24], L0_PART_MAGIC);
                index.to_vec()
            }
            Self::L1 => {
                assert_eq!(&footer[16..24], PART_MAGIC);
                decompress_framed_block(index).unwrap()
            }
        };
        let mut r = Reader::new(&raw);
        assert_eq!(r.u32_le().unwrap(), 3);
        if version == 2 {
            // Before v3 there were no exemplar fields. Locate them in this single-scope
            // fixture using the encoded varints, independent of compressed page sizes.
            r.uvarint().unwrap(); // part ID
            match self {
                Self::L0 => {
                    r.uvarint().unwrap(); // tablet ID
                    assert_eq!(r.uvarint().unwrap(), 1); // section count
                    for _ in 0..5 {
                        r.uvarint().unwrap(); // scope, page offset/len, index offset/len
                    }
                }
                Self::L1 => {
                    r.u8().unwrap(); // level
                    r.uvarint().unwrap(); // tablet ID
                    r.uvarint().unwrap(); // scope
                    r.bytes(3).unwrap(); // shard and fanout
                    r.varint().unwrap(); // min timestamp
                    r.varint().unwrap(); // max timestamp
                    r.uvarint().unwrap(); // sample count
                }
            }
            let start = r.pos();
            assert_eq!(r.uvarint().unwrap(), offset as u64);
            assert_eq!(r.uvarint().unwrap(), 0);
            assert_eq!(r.uvarint().unwrap(), 0);
            let end = r.pos();
            raw.drain(start..end);
        }
        raw[..4].copy_from_slice(&version.to_le_bytes());
        let index = match self {
            Self::L0 => raw,
            Self::L1 => compress_framed_block(&raw, 1).unwrap(),
        };
        let mut footer = footer.to_vec();
        footer[8..12].copy_from_slice(&(index.len() as u32).to_le_bytes());
        footer[12..16].copy_from_slice(&crc32c::crc32c(&index).to_le_bytes());
        seal(&mut footer);
        [pages, &index, &footer].concat()
    }
}

fn check_part(part: Part, catalog_v2: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut pool = register(root, catalog_v2);
    let (def, _) = pool
        .allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "temperature").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let series = def.series_id;
    let write = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs: vec![def],
            samples: vec![(series, 10, SampleValue::Float(23.0))],
            exemplars: Vec::new(),
        }],
    });
    write.results[0].as_ref().unwrap();
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(1))
        .unwrap();
    let l0 = pool.sim_step_checkpoint_l0().unwrap()[0].part_id;
    let (name, format) = match part {
        Part::L0 => (l0_part_filename(l0), "HWTBL0P1 L0 part format_version"),
        Part::L1 => {
            let l1 = pool.sim_step_compact_l0_to_l1(l0).unwrap()[0].part_id;
            (l1_part_filename(l1), "HWPART01 L1 part format_version")
        }
    };
    drop(pool);
    let path = root.join(name);
    let current = fs::read(&path).unwrap();
    for bytes in [&current, &part.with_version(&current, 2)] {
        fs::write(&path, bytes).unwrap();
        assert_eq!(
            inspect_store_readonly(root).unwrap().is_v2_catalog,
            catalog_v2
        );
        let pool = open(root).unwrap();
        let view = pool
            .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, TabletSeq(1)))
            .unwrap();
        let rows = view
            .query_series_samples(series, CoverageManifest::ALL_TIME)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].timestamp_ms, 10);
        assert_eq!(rows[0].value, SampleValue::Float(23.0));
        assert_eq!(fs::read(&path).unwrap(), *bytes);
    }
    for found in [1, 4, 0xfedc_ba98] {
        unknown(&path, &part.with_version(&current, found), format, found);
    }

    let mut bad_tail = current.clone();
    *bad_tail.last_mut().unwrap() ^= 1;
    corrupt(&path, &bad_tail);
    // Reseal the footer with either a bad index CRC or an unknown magic.
    for field in [12, 16] {
        let mut bad = part.with_version(&current, 4);
        let start = bad.len() - part.footer_len();
        bad[start + field] ^= 1;
        seal(&mut bad[start..]);
        corrupt(&path, &bad);
    }
    if let Part::L1 = part {
        // Only the inner zstd frame checksum is wrong. Neither outer CRC may mask it.
        let mut bad = part.with_version(&current, 4);
        let start = bad.len() - L1_FOOTER_LEN;
        let (body, footer) = bad.split_at_mut(start);
        let offset = u64::from_le_bytes(footer[..8].try_into().unwrap()) as usize;
        *body.last_mut().unwrap() ^= 1;
        footer[12..16].copy_from_slice(&crc32c::crc32c(&body[offset..]).to_le_bytes());
        seal(footer);
        corrupt(&path, &bad);
    }
}

#[test]
fn l0_part_versions() {
    for catalog_v2 in [false, true] {
        check_part(Part::L0, catalog_v2);
    }
}

#[test]
fn l1_part_versions() {
    for catalog_v2 in [false, true] {
        check_part(Part::L1, catalog_v2);
    }
}

#[test]
fn hwtbman1_versions() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    drop(register(root, false));
    let path = root.join(MANIFEST_FILENAME);
    let current = fs::read(&path).unwrap();
    assert_eq!(&current[..8], MANIFEST_MAGIC);
    assert_eq!(&current[8..12], &2u32.to_le_bytes());
    let with_version = |version: u32| {
        let mut bytes = current.clone();
        bytes[8..12].copy_from_slice(&version.to_le_bytes());
        seal(&mut bytes[..MANIFEST_HEADER_LEN]);
        bytes
    };
    // The two HWTBMAN1 versions differ only in part fields. No parts are registered yet.
    for bytes in [&current, &with_version(1)] {
        fs::write(&path, bytes).unwrap();
        let pool = open(root).unwrap();
        assert_eq!(
            pool.tablet_fence_state(TABLET).unwrap().installed_epoch,
            EPOCH
        );
        assert_eq!(fs::read(&path).unwrap(), *bytes);
    }
    for found in [0, 3, 0xfedc_ba98] {
        unknown(
            &path,
            &with_version(found),
            "HWTBMAN1 manifest format_version",
            found,
        );
    }

    let mut bad_header = with_version(3);
    bad_header[28] ^= 1;
    corrupt(&path, &bad_header);
    let mut bad_magic = with_version(3);
    bad_magic[0] ^= 1;
    seal(&mut bad_magic[..MANIFEST_HEADER_LEN]);
    corrupt(&path, &bad_magic);
    let mut bad_tail = current;
    *bad_tail.last_mut().unwrap() ^= 1;
    corrupt(&path, &bad_tail);
}
