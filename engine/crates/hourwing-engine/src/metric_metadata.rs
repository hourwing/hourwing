//! Bounded sender-advertised metric family metadata.

use crate::{Error, Result};
use hourwing_encoding::varint::{put_len_bytes, Reader};
use hourwing_faultfs::protocol::{atomic_replace, stabilize_manifest};
use hourwing_faultfs::{read_exact_at, Fs, Open};
use hourwing_remote::MetricMetadata;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::Path;

const MAX_UPDATE_BYTES: usize = 64 << 10;
/// Maximum charged bytes in a metric metadata catalog.
pub const MAX_CATALOG_BYTES: usize = 1 << 20;
const MAX_PER_FAMILY: usize = 8;
const MAX_RECORD_BYTES: usize = 8 << 10;
// Allow for the records, map and vector allocations as well as the text.
const RECORD_OVERHEAD: usize = 128;

/// Name of the disk-bound catalog in the store root.
pub const FILE_NAME: &str = "METRIC_METADATA";
pub(crate) const TEMP_NAME: &str = "METRIC_METADATA.tmp";
const MAGIC: &[u8; 8] = b"HWMETA01";
const RECORDS_START: usize = MAGIC.len() + 8;
// Magic, store ID and CRC32C. Per-record encoding overhead fits in the record charge.
const OVERHEAD: usize = RECORDS_START + 4;
/// Maximum serialized size of a disk-bound or portable catalog.
pub const MAX_FILE_BYTES: usize = MAX_CATALOG_BYTES + OVERHEAD;

/// The exact portable catalog (zero store ID, including its CRC32C) committed in the seed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeedMetadata {
    pub size: u64,
    pub sha256: [u8; 32],
}

impl SeedMetadata {
    pub(crate) fn records_len(self) -> Result<usize> {
        if self.size <= OVERHEAD as u64 || self.size > MAX_FILE_BYTES as u64 {
            return Err(Error::corrupt(
                "invalid seed METRIC_METADATA commitment size",
            ));
        }
        Ok(self.size as usize - OVERHEAD)
    }

    fn verify_prefix(self, records: &[u8]) -> Result<()> {
        let prefix = records
            .get(..self.records_len()?)
            .ok_or_else(|| Error::corrupt("METRIC_METADATA is shorter than the committed seed"))?;
        // Hash the original portable catalog, with its own CRC and zero store ID.
        let mut header = [0; RECORDS_START];
        header[..MAGIC.len()].copy_from_slice(MAGIC);
        let crc = crc32c::crc32c_append(crc32c::crc32c(&header), prefix);
        let mut hash = Sha256::new();
        hash.update(header);
        hash.update(prefix);
        hash.update(crc.to_le_bytes());
        if <[u8; 32]>::from(hash.finalize()) != self.sha256 {
            return Err(Error::corrupt(
                "METRIC_METADATA seed prefix digest mismatch",
            ));
        }
        Ok(())
    }
}

// On-disk codes follow the remote-write enum. Keep these values stable.
const KINDS: [&str; 8] = [
    "unknown",
    "counter",
    "gauge",
    "histogram",
    "gaugehistogram",
    "summary",
    "info",
    "stateset",
];

fn kind_code(kind: &str) -> Option<u8> {
    KINDS.iter().position(|&name| name == kind).map(|i| i as u8)
}

pub fn record_bytes(record: MetricMetadata<'_>) -> usize {
    RECORD_OVERHEAD
        .saturating_add(record.family.len())
        .saturating_add(record.help.len())
        .saturating_add(record.unit.len())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricInfo {
    pub kind: &'static str,
    pub help: String,
    pub unit: String,
}

impl MetricInfo {
    fn new(record: MetricMetadata<'_>) -> Self {
        Self {
            kind: record.kind,
            help: record.help.to_owned(),
            unit: record.unit.to_owned(),
        }
    }

    fn as_record<'a>(&'a self, family: &'a str) -> MetricMetadata<'a> {
        MetricMetadata {
            family,
            kind: self.kind,
            help: &self.help,
            unit: &self.unit,
        }
    }

    fn matches(&self, record: MetricMetadata<'_>) -> bool {
        self.kind == record.kind && self.help == record.help && self.unit == record.unit
    }
}

#[derive(Default)]
pub struct Updates {
    records: Vec<(String, MetricInfo)>,
    bytes: usize,
}

impl Updates {
    pub fn push(&mut self, record: MetricMetadata<'_>) {
        let bytes = record_bytes(record);
        if bytes <= MAX_RECORD_BYTES && bytes <= MAX_UPDATE_BYTES - self.bytes {
            self.records
                .push((record.family.to_owned(), MetricInfo::new(record)));
            self.bytes += bytes;
        }
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = MetricMetadata<'_>> + '_ {
        self.records
            .iter()
            .map(|(family, info)| info.as_record(family))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Catalog {
    families: BTreeMap<String, Vec<MetricInfo>>,
    bytes: usize,
    // Successor catalogs keep exact seed bytes and append new records in arrival order.
    record_payload: Option<Vec<u8>>,
}

impl Catalog {
    pub fn families(&self) -> &BTreeMap<String, Vec<MetricInfo>> {
        &self.families
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Checks for a novel entry that fits both this catalog and the caller's remaining budget.
    pub fn can_admit(&self, record: MetricMetadata<'_>, remaining_global_bytes: usize) -> bool {
        let bytes = record_bytes(record);
        bytes <= MAX_RECORD_BYTES
            && bytes <= remaining_global_bytes
            && bytes <= MAX_CATALOG_BYTES - self.bytes
            && kind_code(record.kind).is_some()
            && self.families.get(record.family).is_none_or(|entries| {
                entries.len() < MAX_PER_FAMILY && !entries.iter().any(|info| info.matches(record))
            })
    }

    /// Adds an admitted entry in arrival order within its family.
    pub fn insert(&mut self, record: MetricMetadata<'_>) {
        if self.can_admit(record, MAX_CATALOG_BYTES) {
            self.insert_admitted(record);
        }
    }

    fn insert_admitted(&mut self, record: MetricMetadata<'_>) {
        if let Some(entries) = self.families.get_mut(record.family) {
            entries.push(MetricInfo::new(record));
        } else {
            self.families
                .insert(record.family.to_owned(), vec![MetricInfo::new(record)]);
        }
        self.bytes += record_bytes(record);
        if let Some(payload) = &mut self.record_payload {
            encode_record(payload, record);
        }
    }

    /// Clones the snapshot only when the first admissible record changes it.
    pub(crate) fn apply(&self, updates: &Updates) -> Option<Self> {
        let mut next = None;
        for record in updates.iter() {
            if next
                .as_ref()
                .unwrap_or(self)
                .can_admit(record, MAX_CATALOG_BYTES)
            {
                next.get_or_insert_with(|| self.clone())
                    .insert_admitted(record);
            }
        }
        next
    }

    // V1: magic, little-endian store ID, records through EOF, then CRC32C over all
    // preceding bytes. A record is a kind byte and three length-prefixed UTF-8 strings.
    fn encode(&self, store_id: u64) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&store_id.to_le_bytes());
        if let Some(payload) = &self.record_payload {
            bytes.extend_from_slice(payload);
        } else {
            for (family, entries) in &self.families {
                for info in entries {
                    encode_record(&mut bytes, info.as_record(family));
                }
            }
        }
        let checksum = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8], store_id: u64) -> Result<Self> {
        if !(OVERHEAD..=MAX_FILE_BYTES).contains(&bytes.len()) || !bytes.starts_with(MAGIC) {
            return Err(Error::corrupt("invalid METRIC_METADATA version or size"));
        }
        let (payload, checksum) = bytes.split_at(bytes.len() - 4);
        if crc32c::crc32c(payload).to_le_bytes() != checksum {
            return Err(Error::corrupt("METRIC_METADATA checksum mismatch"));
        }
        let mut reader = Reader::new(&payload[MAGIC.len()..]);
        if reader.u64_le()? != store_id {
            return Err(Error::corrupt(
                "METRIC_METADATA belongs to a different store",
            ));
        }

        let mut catalog = Self::default();
        while !reader.is_empty() {
            let kind = *KINDS
                .get(reader.u8()? as usize)
                .ok_or_else(|| Error::corrupt("invalid METRIC_METADATA type"))?;
            let record = MetricMetadata {
                family: read_text(&mut reader)?,
                kind,
                help: read_text(&mut reader)?,
                unit: read_text(&mut reader)?,
            };
            if !catalog.can_admit(record, MAX_CATALOG_BYTES) {
                return Err(Error::corrupt(
                    "duplicate or over-limit METRIC_METADATA record",
                ));
            }
            catalog.insert_admitted(record);
        }
        Ok(catalog)
    }
}

fn encode_record(bytes: &mut Vec<u8>, record: MetricMetadata<'_>) {
    bytes.push(kind_code(record.kind).expect("admitted metadata kind"));
    put_len_bytes(bytes, record.family.as_bytes());
    put_len_bytes(bytes, record.help.as_bytes());
    put_len_bytes(bytes, record.unit.as_bytes());
}

fn read_text<'a>(reader: &mut Reader<'a>) -> Result<&'a str> {
    std::str::from_utf8(reader.len_bytes()?)
        .map_err(|_| Error::corrupt("invalid METRIC_METADATA UTF-8"))
}

/// Validates the portable, zero-store-ID catalog and binds it to the destination disk.
pub fn rebind_portable(bytes: &[u8], store_id: u64) -> Result<Vec<u8>> {
    if store_id == 0 {
        return Err(Error::invalid(
            "missing destination store ID for METRIC_METADATA",
        ));
    }
    let catalog = Catalog::decode(bytes, 0)?;
    if catalog.bytes() == 0 {
        return Err(Error::corrupt("empty seed METRIC_METADATA catalog"));
    }

    let mut rebound = bytes.to_vec();
    rebound[MAGIC.len()..RECORDS_START].copy_from_slice(&store_id.to_le_bytes());
    let (payload, checksum) = rebound.split_at_mut(bytes.len() - 4);
    checksum.copy_from_slice(&crc32c::crc32c(payload).to_le_bytes());
    Ok(rebound)
}

pub(crate) fn load(
    fs: &impl Fs,
    root: &Path,
    store_id: u64,
    seed: Option<SeedMetadata>,
) -> Result<Catalog> {
    let path = root.join(FILE_NAME);
    // Check the size and file type before opening the inventoried path.
    let stat = fs
        .metadata(&path)
        .map_err(|e| Error::io("stat METRIC_METADATA", e))?;
    if stat.is_dir || !(OVERHEAD as u64..=MAX_FILE_BYTES as u64).contains(&stat.len) {
        return Err(Error::corrupt("invalid METRIC_METADATA file size"));
    }
    let file = fs
        .open(&path, Open::READ)
        .map_err(|e| Error::io("open METRIC_METADATA", e))?;
    let mut bytes = vec![0; stat.len as usize];
    read_exact_at(&file, &mut bytes, 0).map_err(|e| Error::io("read METRIC_METADATA", e))?;
    let mut catalog = Catalog::decode(&bytes, store_id)?;
    if let Some(seed) = seed {
        let records = &bytes[RECORDS_START..bytes.len() - 4];
        seed.verify_prefix(records)?;
        catalog.record_payload = Some(records.to_vec());
    }
    // A process reopen can see a replacement whose final directory barrier failed.
    stabilize_manifest(fs, &path).map_err(|e| Error::io("stabilize METRIC_METADATA", e))?;
    Ok(catalog)
}

pub(crate) fn persist(fs: &impl Fs, root: &Path, store_id: u64, catalog: &Catalog) -> Result<()> {
    atomic_replace(
        fs,
        &root.join(TEMP_NAME),
        &root.join(FILE_NAME),
        &catalog.encode(store_id),
    )
    .map_err(|e| Error::io("publish METRIC_METADATA", e))
}
