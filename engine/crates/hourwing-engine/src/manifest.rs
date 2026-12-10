//! Store manifest (DESIGN.md 5.4): the durable list of installed files and the WAL replay cut.
//!
//! ```text
//! file = magic "HWMAN001" (legacy "CDBMAN01" on read) | body_len u32 | crc32c(body) u32 | body
//! ```

use crate::error::{Error, Result};
use crate::metric_metadata::SeedMetadata;
use crate::replica_batch::{
    ReplicaBatch, ReplicaEnrollment, ReplicaMember, ReplicaReceipt, ReplicaRole,
    MAX_REPLICA_RECEIPTS,
};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};

pub const MAGIC: &[u8; 8] = b"HWMAN001";
pub const LEGACY_MAGIC: &[u8; 8] = b"CDBMAN01";
const LOCAL_VERSION: u64 = 1;
const STREAM_VERSION: u64 = 2;
const RECEIPT_VERSION: u64 = 3;
const ENROLLED_VERSION: u64 = 4;
const SUCCESSOR_VERSION: u64 = 5;
// The v5 body followed by the portable metadata size (uvarint) and SHA-256 (32 bytes).
const SUCCESSOR_METADATA_VERSION: u64 = 6;
// The v5 body with a distinct version for a verified, entirely unused source.
const SUCCESSOR_EMPTY_SEED_VERSION: u64 = 7;
// Progressive successors carry an authenticated history inventory outside the manifest.
const SUCCESSOR_PROGRESSIVE_VERSION: u64 = 8;
// Enrolled standalone replica with a checkpointed external receipt prefix.
const CONTINUOUS_REPLICA_VERSION: u64 = 9;

/// The committed prefix of a continuous replica's receipt segments.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplicaReceiptCut {
    pub(crate) count: u64,
    pub(crate) digest: [u8; 32],
}

/// Commit and exact data-only seed verified by the trusted membership supervisor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SuccessorBinding {
    pub committed_config: [u8; 32],
    pub seed: [u8; 32],
}

impl SuccessorBinding {
    pub fn valid(self) -> bool {
        self.committed_config != [0; 32] && self.seed != [0; 32]
    }
}

/// One fixed installation per directory. Raising the floor fences this installation;
/// a higher floor alone never confers authority to write at the new epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamEpoch {
    pub stream: u32,
    pub installed: u64,
    pub minimum: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartEntry {
    pub seq: u64,
    pub day: i32,
    pub gen_lo: u64,
    pub gen_hi: u64,
    pub size: u64,
    pub n_samples: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogEntry {
    pub seq: u64,
    pub size: u64,
    pub n_series: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Manifest {
    pub store_id: u64,
    pub stream_epoch: Option<StreamEpoch>,
    pub replica_enrollment: Option<ReplicaEnrollment>,
    pub successor: Option<SuccessorBinding>,
    /// First LSN available for a local successor frame; never a source receipt.
    pub successor_seed_cut: u64,
    /// The installed successor seed's portable metric metadata commitment.
    pub successor_seed_metadata: Option<SeedMetadata>,
    /// The source cut had no series, samples, receipts, or metadata.
    pub successor_empty_seed: bool,
    pub successor_progressive: bool,
    pub checkpoint: u64,
    /// Every effect of every WAL frame below this LSN is in the files listed here.
    pub replay_from: u64,
    /// Generations below this are installed.
    pub next_gen: u64,
    /// Series ids below this may have been issued.
    pub next_local: u64,
    /// File sequence numbers below this may have been used.
    pub next_file_seq: u64,
    /// Parts in (day, generation) order.
    pub parts: Vec<PartEntry>,
    pub catalogs: Vec<CatalogEntry>,
    pub replica_receipts: Vec<ReplicaReceipt>,
    pub replica_receipt_cut: Option<ReplicaReceiptCut>,
}

impl Manifest {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        let version = if self.replica_receipt_cut.is_some() {
            debug_assert!(self.replica_enrollment.is_some() && self.successor.is_none());
            debug_assert!(self.replica_receipts.is_empty());
            CONTINUOUS_REPLICA_VERSION
        } else if self.successor.is_some() {
            if self.successor_progressive {
                SUCCESSOR_PROGRESSIVE_VERSION
            } else if self.successor_empty_seed {
                SUCCESSOR_EMPTY_SEED_VERSION
            } else if self.successor_seed_metadata.is_some() {
                SUCCESSOR_METADATA_VERSION
            } else {
                SUCCESSOR_VERSION
            }
        } else if self.replica_enrollment.is_some() {
            ENROLLED_VERSION
        } else if !self.replica_receipts.is_empty() {
            RECEIPT_VERSION
        } else if self.stream_epoch.is_some() {
            STREAM_VERSION
        } else {
            LOCAL_VERSION
        };
        put_uvarint(&mut b, version);
        b.extend_from_slice(&self.store_id.to_le_bytes());
        if let Some(scope) = self.stream_epoch {
            put_uvarint(&mut b, u64::from(scope.stream));
            put_uvarint(&mut b, scope.installed);
            put_uvarint(&mut b, scope.minimum);
        }
        if let Some(contract) = self.replica_enrollment {
            // The preceding stream and installed epoch are also the immutable pair scope.
            contract.primary.encode(&mut b);
            contract.secondary.encode(&mut b);
            let local_role = match contract.role {
                ReplicaRole::Primary => 0,
                ReplicaRole::Secondary => 1,
            };
            put_uvarint(&mut b, local_role);
        }
        if let Some(binding) = self.successor {
            b.extend_from_slice(&binding.committed_config);
            b.extend_from_slice(&binding.seed);
            put_uvarint(&mut b, self.successor_seed_cut);
        }
        for v in [
            self.checkpoint,
            self.replay_from,
            self.next_gen,
            self.next_local,
            self.next_file_seq,
        ] {
            put_uvarint(&mut b, v);
        }
        put_uvarint(&mut b, self.parts.len() as u64);
        for p in &self.parts {
            put_uvarint(&mut b, p.seq);
            put_varint(&mut b, i64::from(p.day));
            put_uvarint(&mut b, p.gen_lo);
            put_uvarint(&mut b, p.gen_hi);
            put_uvarint(&mut b, p.size);
            put_uvarint(&mut b, p.n_samples);
        }
        put_uvarint(&mut b, self.catalogs.len() as u64);
        for c in &self.catalogs {
            put_uvarint(&mut b, c.seq);
            put_uvarint(&mut b, c.size);
            put_uvarint(&mut b, c.n_series);
        }
        if let Some(cut) = self.replica_receipt_cut {
            put_uvarint(&mut b, cut.count);
            b.extend_from_slice(&cut.digest);
        } else if version >= RECEIPT_VERSION {
            put_uvarint(&mut b, self.replica_receipts.len() as u64);
            for receipt in &self.replica_receipts {
                receipt.batch.encode(&mut b);
                put_uvarint(&mut b, receipt.last_lsn);
            }
        }
        if version == SUCCESSOR_PROGRESSIVE_VERSION {
            put_uvarint(&mut b, u64::from(self.successor_seed_metadata.is_some()));
        }
        if let Some(metadata) = self.successor_seed_metadata {
            put_uvarint(&mut b, metadata.size);
            b.extend_from_slice(&metadata.sha256);
        }
        let mut out = Vec::with_capacity(b.len() + 16);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        out.extend_from_slice(&b);
        out
    }

    pub fn decode(file: &[u8]) -> Result<Manifest> {
        if file.len() < 16 || (&file[0..8] != MAGIC && &file[0..8] != LEGACY_MAGIC) {
            return Err(Error::corrupt("bad manifest header"));
        }
        let len = u32::from_le_bytes(file[8..12].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(file[12..16].try_into().unwrap());
        if file.len() != 16 + len {
            return Err(Error::corrupt("manifest length mismatch"));
        }
        let body = &file[16..];
        if crc32c::crc32c(body) != crc {
            return Err(Error::corrupt("manifest checksum mismatch"));
        }
        let mut r = Reader::new(body);
        let version = r.uvarint()?;
        if !(LOCAL_VERSION..=CONTINUOUS_REPLICA_VERSION).contains(&version) {
            return Err(Error::corrupt("unknown manifest version"));
        }
        let store_id = r.u64_le()?;
        let stream_epoch = if version >= STREAM_VERSION {
            let stream =
                u32::try_from(r.uvarint()?).map_err(|_| Error::corrupt("invalid stream id"))?;
            let installed = r.uvarint()?;
            let minimum = r.uvarint()?;
            if installed == 0 || minimum < installed {
                return Err(Error::corrupt("invalid installed or minimum write epoch"));
            }
            Some(StreamEpoch {
                stream,
                installed,
                minimum,
            })
        } else {
            None
        };
        let replica_enrollment = if version >= ENROLLED_VERSION {
            let scope =
                stream_epoch.ok_or_else(|| Error::corrupt("replica manifest has no stream"))?;
            let contract = ReplicaEnrollment {
                stream: scope.stream,
                epoch: scope.installed,
                primary: ReplicaMember::decode(&mut r)?,
                secondary: ReplicaMember::decode(&mut r)?,
                role: match r.uvarint()? {
                    0 => ReplicaRole::Primary,
                    1 => ReplicaRole::Secondary,
                    _ => return Err(Error::corrupt("invalid local replica role")),
                },
            };
            if !contract.valid() || contract.local_store_id() != store_id {
                return Err(Error::corrupt(
                    "invalid enrolled replica members or local store identity",
                ));
            }
            Some(contract)
        } else {
            None
        };
        let successor = if (SUCCESSOR_VERSION..=SUCCESSOR_PROGRESSIVE_VERSION).contains(&version) {
            let binding = SuccessorBinding {
                committed_config: r.bytes(32)?.try_into().unwrap(),
                seed: r.bytes(32)?.try_into().unwrap(),
            };
            if !binding.valid() {
                return Err(Error::corrupt("empty successor commitment"));
            }
            Some(binding)
        } else {
            None
        };
        let successor_seed_cut = if successor.is_some() { r.uvarint()? } else { 0 };
        let mut m = Manifest {
            store_id,
            stream_epoch,
            replica_enrollment,
            successor,
            successor_seed_cut,
            successor_empty_seed: version == SUCCESSOR_EMPTY_SEED_VERSION,
            successor_progressive: version == SUCCESSOR_PROGRESSIVE_VERSION,
            checkpoint: r.uvarint()?,
            replay_from: r.uvarint()?,
            next_gen: r.uvarint()?,
            next_local: r.uvarint()?,
            next_file_seq: r.uvarint()?,
            ..Default::default()
        };
        let n = r.uvarint()? as usize;
        if n > body.len() {
            return Err(Error::corrupt("manifest part count"));
        }
        for _ in 0..n {
            m.parts.push(PartEntry {
                seq: r.uvarint()?,
                day: i32::try_from(r.varint()?).map_err(|_| Error::corrupt("manifest day"))?,
                gen_lo: r.uvarint()?,
                gen_hi: r.uvarint()?,
                size: r.uvarint()?,
                n_samples: r.uvarint()?,
            });
        }
        let n = r.uvarint()? as usize;
        if n > body.len() {
            return Err(Error::corrupt("manifest catalog count"));
        }
        for _ in 0..n {
            m.catalogs.push(CatalogEntry {
                seq: r.uvarint()?,
                size: r.uvarint()?,
                n_series: r.uvarint()?,
            });
        }
        if version == CONTINUOUS_REPLICA_VERSION {
            let count = r.uvarint()?;
            let digest = r.bytes(32)?.try_into().unwrap();
            if count > m.replay_from || (count == 0 && (!m.parts.is_empty() || digest != [0; 32])) {
                return Err(Error::corrupt("invalid continuous replica receipt cut"));
            }
            m.replica_receipt_cut = Some(ReplicaReceiptCut { count, digest });
        } else if version >= RECEIPT_VERSION {
            let count = r.uvarint()?;
            let needs_receipts = version == RECEIPT_VERSION
                || (version == ENROLLED_VERSION && !m.parts.is_empty())
                || (version >= SUCCESSOR_VERSION && m.replay_from > m.successor_seed_cut);
            if (count == 0 && needs_receipts) || count > MAX_REPLICA_RECEIPTS as u64 {
                return Err(Error::corrupt("replica manifest receipt count"));
            }
            let mut keys = std::collections::BTreeSet::new();
            let mut previous = None;
            for _ in 0..count {
                let batch = ReplicaBatch::decode(&mut r)?;
                let last_lsn = r.uvarint()?;
                if !batch.matches_store(store_id, stream_epoch)
                    || replica_enrollment.is_some_and(|c| !c.accepts(batch.key))
                    || !keys.insert(batch.key)
                    || last_lsn < m.successor_seed_cut
                    || last_lsn >= m.replay_from
                    || previous.is_some_and(|lsn| lsn >= last_lsn)
                {
                    return Err(Error::corrupt("invalid checkpointed replica receipt"));
                }
                previous = Some(last_lsn);
                m.replica_receipts.push(ReplicaReceipt { batch, last_lsn });
            }
        }
        let has_metadata = version == SUCCESSOR_METADATA_VERSION
            || (version == SUCCESSOR_PROGRESSIVE_VERSION
                && match r.uvarint()? {
                    0 => false,
                    1 => true,
                    _ => {
                        return Err(Error::corrupt(
                            "invalid progressive seed METRIC_METADATA flag",
                        ))
                    }
                });
        if has_metadata {
            if r.is_empty() {
                return Err(Error::corrupt(
                    "successor manifest is missing its seed METRIC_METADATA commitment",
                ));
            }
            let metadata = SeedMetadata {
                size: r.uvarint()?,
                sha256: r.bytes(32)?.try_into().unwrap(),
            };
            metadata.records_len()?;
            m.successor_seed_metadata = Some(metadata);
        }
        if !r.is_empty() {
            return Err(Error::corrupt("trailing bytes in manifest"));
        }
        m.validate()?;
        Ok(m)
    }

    fn validate(&self) -> Result<()> {
        if self.successor.is_some() {
            let deferred = self.successor_progressive
                && self
                    .replica_enrollment
                    .is_some_and(|c| c.role == ReplicaRole::Secondary);
            // A verified seed without samples starts at the exclusive fence LSN,
            // with every ordinary data watermark still initial.
            let initial_sampleless_seed = (self.successor_seed_metadata.is_some()
                || self.successor_empty_seed)
                && self.parts.is_empty()
                && self.catalogs.is_empty()
                && self.replica_receipts.is_empty()
                && self.checkpoint == 0
                && self.next_gen == 0
                && self.next_local == 0
                && self.next_file_seq == 0
                && self.replay_from < u64::MAX
                && self.replay_from == self.successor_seed_cut;
            if self.successor_seed_cut == 0
                || self.successor_seed_cut > self.replay_from
                || (!initial_sampleless_seed
                    && ((!deferred && self.parts.is_empty()) || self.catalogs.is_empty()))
                || (self.successor_empty_seed
                    && !initial_sampleless_seed
                    && self.replay_from == self.successor_seed_cut)
            {
                return Err(Error::corrupt(
                    "incomplete successor seed or invalid WAL cut",
                ));
            }
        }
        let mut seqs = std::collections::BTreeSet::new();
        for p in &self.parts {
            if p.gen_lo > p.gen_hi
                || p.gen_hi >= self.next_gen
                || p.seq >= self.next_file_seq
                || !seqs.insert(p.seq)
            {
                return Err(Error::corrupt(format!(
                    "manifest part entry {p:?} is inconsistent"
                )));
            }
        }
        for c in &self.catalogs {
            if c.seq >= self.next_file_seq || !seqs.insert(c.seq) {
                return Err(Error::corrupt(format!(
                    "manifest catalog entry {c:?} is inconsistent"
                )));
            }
        }
        // Parts of one day must have disjoint, ordered generation ranges.
        let mut by_day: std::collections::BTreeMap<i32, Vec<&PartEntry>> = Default::default();
        for p in &self.parts {
            by_day.entry(p.day).or_default().push(p);
        }
        for v in by_day.values() {
            for w in v.windows(2) {
                if w[1].gen_lo <= w[0].gen_hi {
                    return Err(Error::corrupt(
                        "manifest parts of one day overlap in generations",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_corruption() {
        let m = Manifest {
            store_id: 0xdead_beef,
            stream_epoch: None,
            replica_enrollment: None,
            successor: None,
            successor_seed_cut: 0,
            successor_seed_metadata: None,
            successor_empty_seed: false,
            successor_progressive: false,
            checkpoint: 7,
            replay_from: 12345,
            next_gen: 20,
            next_local: 1 << 40,
            next_file_seq: 9,
            parts: vec![
                PartEntry {
                    seq: 3,
                    day: 19000,
                    gen_lo: 0,
                    gen_hi: 5,
                    size: 100,
                    n_samples: 10,
                },
                PartEntry {
                    seq: 5,
                    day: 19000,
                    gen_lo: 6,
                    gen_hi: 9,
                    size: 50,
                    n_samples: 4,
                },
                PartEntry {
                    seq: 4,
                    day: -1,
                    gen_lo: 0,
                    gen_hi: 19,
                    size: 1,
                    n_samples: 1,
                },
            ],
            replica_receipts: vec![],
            replica_receipt_cut: None,
            catalogs: vec![CatalogEntry {
                seq: 8,
                size: 77,
                n_series: 2,
            }],
        };
        let b = m.encode();
        assert_eq!(&b[..8], b"HWMAN001");
        assert_eq!(&b[..8], MAGIC);
        assert_eq!(Manifest::decode(&b).unwrap(), m);
        for i in 0..b.len() {
            let mut bad = b.clone();
            bad[i] ^= 1;
            assert!(Manifest::decode(&bad).is_err(), "flip {i}");
        }
        assert!(Manifest::decode(&b[..b.len() - 1]).is_err());
        let mut legacy = b.clone();
        legacy[..8].copy_from_slice(LEGACY_MAGIC);
        assert_eq!(&legacy[..8], b"CDBMAN01");
        assert_eq!(Manifest::decode(&legacy).unwrap(), m);
        for bad_magic in [b"HWMAN00\0", b"CDBMAN0\0", b"HWMAN002", b"CDBMAN02"] {
            let mut bad = b.clone();
            bad[..8].copy_from_slice(bad_magic);
            assert!(Manifest::decode(&bad).is_err(), "bad magic {bad_magic:?}");
        }
        let mut overlap = m.clone();
        overlap.parts[1].gen_lo = 5;
        assert!(Manifest::decode(&overlap.encode()).is_err());
    }
}

#[cfg(test)]
mod v4_tests;
