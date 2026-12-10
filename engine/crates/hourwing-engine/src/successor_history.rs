//! The schema-4 inventory is retained byte-for-byte on a deferred successor.
//! Its digest is supplied by the committed configuration, independently of MANIFEST.

use crate::manifest::{CatalogEntry, Manifest, PartEntry, StreamEpoch, SuccessorBinding};
use crate::metric_metadata::{self, SeedMetadata};
use crate::part::{day_of, Part};
use crate::replica_batch::{ReplicaEnrollment, ReplicaRole};
use crate::{Error, Result};
use hourwing_faultfs::{read_exact_at, File};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const FILE_NAME: &str = "SUCCESSOR_HISTORY";
pub const MAX_DESCRIPTOR: u64 = 1 << 20;
const MAX_DATA: u64 = 256 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingHistoryPart {
    pub seq: u64,
    pub min_time: i64,
    pub max_time: i64,
}

pub struct HistoryPart {
    pub entry: PartEntry,
    pub sha256: [u8; 32],
    pub range: MissingHistoryPart,
}

pub struct HistoryCatalog {
    pub entry: CatalogEntry,
    pub sha256: [u8; 32],
}

pub struct HistorySeed {
    initial: Manifest,
    pub parts: BTreeMap<u64, HistoryPart>,
    pub catalogs: Vec<HistoryCatalog>,
}

fn require(ok: bool, detail: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::corrupt(detail))
    }
}

fn keys(row: &Value, expected: &[&str]) -> Result<()> {
    require(
        row.as_object().is_some_and(|obj| {
            obj.len() == expected.len() && expected.iter().all(|key| obj.contains_key(*key))
        }),
        "unexpected schema-4 seed keys",
    )
}

fn unsigned(row: &Value, key: &str) -> Result<u64> {
    row[key]
        .as_u64()
        .ok_or_else(|| Error::corrupt(format!("invalid unsigned seed field {key}")))
}

fn signed(row: &Value, key: &str) -> Result<i64> {
    row[key]
        .as_i64()
        .ok_or_else(|| Error::corrupt(format!("invalid signed seed field {key}")))
}

fn hash(row: &Value) -> Result<[u8; 32]> {
    let hex = row["sha256"]
        .as_str()
        .ok_or_else(|| Error::corrupt("missing seed SHA-256"))?;
    require(
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "invalid seed SHA-256",
    )?;
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16)
            .map_err(|_| Error::corrupt("invalid seed SHA-256"))?;
    }
    Ok(digest)
}

fn entries<'a>(doc: &'a Value, key: &str) -> Result<&'a [Value]> {
    let rows = doc[key]
        .as_array()
        .ok_or_else(|| Error::corrupt(format!("missing seed {key}")))?;
    require(
        (1..=4096).contains(&rows.len()),
        "invalid schema-4 seed entry count",
    )?;
    Ok(rows)
}

fn file_size(row: &Value, remaining: &mut u64) -> Result<u64> {
    let size = unsigned(row, "size")?;
    require(
        size != 0 && size <= *remaining,
        "invalid schema-4 seed file size",
    )?;
    *remaining -= size;
    Ok(size)
}

impl HistorySeed {
    pub fn decode(
        raw: &[u8],
        contract: ReplicaEnrollment,
        binding: SuccessorBinding,
    ) -> Result<Self> {
        require(
            raw.len() as u64 <= MAX_DESCRIPTOR
                && <[u8; 32]>::from(Sha256::digest(raw)) == binding.seed,
            "wrong schema-4 seed descriptor digest",
        )?;
        let doc: Value =
            serde_json::from_slice(raw).map_err(|e| Error::corrupt(format!("seed JSON: {e}")))?;
        let mut canonical =
            serde_json::to_vec(&doc).map_err(|e| Error::corrupt(format!("seed JSON: {e}")))?;
        canonical.push(b'\n');
        require(canonical == raw, "seed must be canonical JSON")?;
        let mut expected = vec![
            "schema",
            "stream",
            "old_epoch",
            "floor",
            "checkpoint",
            "replay_from",
            "next_gen",
            "next_local",
            "next_file_seq",
            "parts",
            "catalogs",
        ];
        let metadata = doc.get("metric_metadata");
        if metadata.is_some() {
            expected.push("metric_metadata");
        }
        keys(&doc, &expected)?;
        let old_epoch = unsigned(&doc, "old_epoch")?;
        let floor = unsigned(&doc, "floor")?;
        require(
            unsigned(&doc, "schema")? == 4
                && unsigned(&doc, "stream")? == u64::from(contract.stream)
                && old_epoch > 0
                && old_epoch < floor
                && floor == contract.epoch,
            "wrong schema-4 seed scope or fence",
        )?;

        let mut initial = Manifest {
            store_id: contract.local_store_id(),
            stream_epoch: Some(StreamEpoch {
                stream: contract.stream,
                installed: floor,
                minimum: floor,
            }),
            replica_enrollment: Some(contract),
            successor: Some(binding),
            successor_seed_cut: unsigned(&doc, "replay_from")?,
            checkpoint: unsigned(&doc, "checkpoint")?,
            replay_from: unsigned(&doc, "replay_from")?,
            next_gen: unsigned(&doc, "next_gen")?,
            next_local: unsigned(&doc, "next_local")?,
            next_file_seq: unsigned(&doc, "next_file_seq")?,
            ..Default::default()
        };
        require(
            [
                initial.replay_from,
                initial.checkpoint,
                initial.next_gen,
                initial.next_local,
                initial.next_file_seq,
            ]
            .iter()
            .all(|n| (1..u64::MAX).contains(n)),
            "invalid schema-4 seed watermarks",
        )?;

        let mut remaining = MAX_DATA;
        let mut parts = BTreeMap::new();
        for row in entries(&doc, "parts")? {
            keys(
                row,
                &[
                    "seq",
                    "day",
                    "gen_lo",
                    "gen_hi",
                    "size",
                    "n_samples",
                    "sha256",
                    "min_time",
                    "max_time",
                ],
            )?;
            let seq = unsigned(row, "seq")?;
            let min_time = signed(row, "min_time")?;
            let max_time = signed(row, "max_time")?;
            let entry = PartEntry {
                seq,
                day: signed(row, "day")?
                    .try_into()
                    .map_err(|_| Error::corrupt("invalid seed part day"))?,
                gen_lo: unsigned(row, "gen_lo")?,
                gen_hi: unsigned(row, "gen_hi")?,
                size: file_size(row, &mut remaining)?,
                n_samples: unsigned(row, "n_samples")?,
            };
            require(
                entry.n_samples != 0
                    && min_time <= max_time
                    && day_of(min_time) == entry.day
                    && day_of(max_time) == entry.day,
                "invalid schema-4 seed part bounds",
            )?;
            initial.parts.push(entry.clone());
            parts.insert(
                seq,
                HistoryPart {
                    entry,
                    sha256: hash(row)?,
                    range: MissingHistoryPart {
                        seq,
                        min_time,
                        max_time,
                    },
                },
            );
        }
        let mut catalogs = Vec::new();
        for row in entries(&doc, "catalogs")? {
            keys(row, &["seq", "size", "n_series", "sha256"])?;
            let entry = CatalogEntry {
                seq: unsigned(row, "seq")?,
                size: file_size(row, &mut remaining)?,
                n_series: unsigned(row, "n_series")?,
            };
            require(
                (1..=initial.next_local).contains(&entry.n_series),
                "invalid seed catalog count",
            )?;
            initial.catalogs.push(entry.clone());
            catalogs.push(HistoryCatalog {
                entry,
                sha256: hash(row)?,
            });
        }
        if let Some(row) = metadata {
            keys(row, &["size", "sha256"])?;
            let size = file_size(row, &mut remaining)?;
            require(
                size <= metric_metadata::MAX_FILE_BYTES as u64,
                "invalid seed METRIC_METADATA size",
            )?;
            initial.successor_seed_metadata = Some(SeedMetadata {
                size,
                sha256: hash(row)?,
            });
        }
        Manifest::decode(&initial.encode())?;
        Ok(Self {
            initial,
            parts,
            catalogs,
        })
    }

    pub fn initial_manifest(&self, deferred: bool) -> Manifest {
        let mut manifest = self.initial.clone();
        manifest.successor_progressive = true;
        if deferred {
            manifest.parts.clear();
        }
        manifest
    }

    pub(crate) fn next_generation(&self) -> u64 {
        self.initial.next_gen
    }

    pub(crate) fn reserved_local(&self) -> u64 {
        self.initial.next_local
    }

    pub(crate) fn check_manifest(&self, m: &Manifest) -> Result<()> {
        let s = &self.initial;
        require(
            m.successor_progressive
                && m.successor_seed_cut == s.successor_seed_cut
                && m.successor_seed_metadata == s.successor_seed_metadata
                && m.checkpoint >= s.checkpoint
                && m.next_gen >= s.next_gen
                && m.next_local >= s.next_local
                && m.next_file_seq >= s.next_file_seq,
            "progressive manifest no longer matches its seed cut",
        )?;
        require(
            m.catalogs.starts_with(&s.catalogs)
                && m.catalogs[s.catalogs.len()..]
                    .iter()
                    .all(|c| c.seq >= s.next_file_seq),
            "progressive manifest omitted or changed a seed catalog",
        )?;
        let mut installed = 0;
        for entry in &m.parts {
            if entry.seq < s.next_file_seq {
                require(
                    self.parts
                        .get(&entry.seq)
                        .is_some_and(|p| p.entry == *entry),
                    "progressive manifest changed a seed part",
                )?;
                installed += 1;
            } else {
                require(
                    entry.gen_lo >= s.next_gen,
                    "progressive manifest merged across the seed cut",
                )?;
            }
        }
        if s.replica_enrollment
            .is_some_and(|c| c.role == ReplicaRole::Primary)
        {
            require(
                installed == self.parts.len(),
                "progressive primary manifest omitted an inherited part",
            )?;
        }
        Ok(())
    }
}

impl HistoryPart {
    pub fn verify(
        &self,
        part: &Part<impl File>,
        check_series: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let e = &self.entry;
        require(
            part.size == e.size
                && part.meta.day == e.day
                && part.meta.gen_lo == e.gen_lo
                && part.meta.gen_hi == e.gen_hi
                && part.meta.n_samples == e.n_samples,
            "history part does not match its seed entry",
        )?;
        let bounds = part.verify_bounds_with_series(check_series)?;
        require(
            bounds == (self.range.min_time, self.range.max_time),
            "history part bounds differ from seed",
        )
    }
}

pub(crate) fn verify_file(file: &impl File, size: u64, expected: [u8; 32]) -> Result<()> {
    let meta = file
        .metadata()
        .map_err(|e| Error::io("stat history file", e))?;
    require(meta.len == size, "history file size differs from seed")?;
    let mut buffer = [0; 65536];
    let mut hash = Sha256::new();
    let mut offset = 0;
    while offset < size {
        let n = (size - offset).min(buffer.len() as u64) as usize;
        let bytes = &mut buffer[..n];
        read_exact_at(file, bytes, offset).map_err(|e| Error::io("read history file", e))?;
        hash.update(bytes);
        offset += n as u64;
    }
    require(
        <[u8; 32]>::from(hash.finalize()) == expected,
        "history file SHA-256 differs from seed",
    )
}
