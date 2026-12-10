//! Checkpointed receipt prefixes for continuous enrolled replicas.
//!
//! Segment N stores receipts [256*N, 256*(N+1)) in WAL order. A record is
//! sequence (u64 LE), last LSN (u64 LE), and the 32-byte batch digest. The
//! enrolled placement supplies the rest of the key. MANIFEST binds the
//! committed count and SHA-256 chain over exactly that prefix.
//!
//! A checkpoint atomically replaces only the partial final segment and creates
//! newly reached segments before publishing the manifest. The old manifest
//! remains usable because the committed bytes at each name are still a prefix.
use crate::error::{Error, Result};
use crate::manifest::ReplicaReceiptCut;
use crate::replica_batch::{ReplicaBatch, ReplicaEnrollment, ReplicaKey, ReplicaReceipt};
use hourwing_encoding::varint::put_uvarint;
use hourwing_faultfs::{protocol::atomic_replace, read_exact_at, File, Fs, Open};
use sha2::{Digest, Sha256};
use std::path::Path;

const RECORDS_PER_SEGMENT: usize = 256;
const RECORD_BYTES: usize = 48;

pub(crate) const TEMP_NAME: &str = "receipts.tmp";

fn segment_name(segment: u64) -> String {
    format!("receipts-{segment:016x}.seg")
}

pub(crate) fn is_segment_name(name: &str) -> bool {
    name.strip_prefix("receipts-")
        .and_then(|name| name.strip_suffix(".seg"))
        .is_some_and(|id| {
            id.len() == 16
                && id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

fn initial_digest(contract: ReplicaEnrollment) -> [u8; 32] {
    let mut encoded = b"hourwing-replica-receipts-v1".to_vec();
    put_uvarint(&mut encoded, u64::from(contract.stream));
    put_uvarint(&mut encoded, contract.epoch);
    contract.primary.encode(&mut encoded);
    contract.secondary.encode(&mut encoded);
    put_uvarint(&mut encoded, contract.local_store_id());
    Sha256::digest(&encoded).into()
}

fn extend_digest(previous: [u8; 32], record: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(previous);
    digest.update(record);
    digest.finalize().into()
}

fn read_prefix(fs: &impl Fs, data: &Path, segment: u64, count: usize) -> Result<Vec<u8>> {
    let path = data.join(segment_name(segment));
    let file = fs.open(&path, Open::READ).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::corrupt(format!(
                "missing checkpointed receipt segment {}",
                path.display()
            ))
        } else {
            Error::io(format!("open receipt segment {}", path.display()), e)
        }
    })?;
    let wanted = count * RECORD_BYTES;
    let size = file
        .metadata()
        .map_err(|e| Error::io("stat receipt segment", e))?
        .len;
    if size < wanted as u64 || size > (RECORDS_PER_SEGMENT * RECORD_BYTES) as u64 {
        return Err(Error::corrupt(format!(
            "invalid receipt segment length: {}",
            path.display()
        )));
    }
    let mut bytes = vec![0; wanted];
    read_exact_at(&file, &mut bytes, 0).map_err(|e| Error::io("read receipt segment", e))?;
    Ok(bytes)
}

impl ReplicaReceiptCut {
    pub(crate) fn load(
        self,
        fs: &impl Fs,
        data: &Path,
        contract: ReplicaEnrollment,
        replay_from: u64,
        mut restore: impl FnMut(ReplicaReceipt) -> Result<()>,
    ) -> Result<()> {
        if self.count == 0 {
            return Ok(());
        }

        let mut previous_lsn = None;
        let mut digest = initial_digest(contract);
        let mut remaining = self.count;
        let mut segment = 0;
        while remaining > 0 {
            let count = remaining.min(RECORDS_PER_SEGMENT as u64) as usize;
            let bytes = read_prefix(fs, data, segment, count)?;
            for record in bytes.chunks_exact(RECORD_BYTES) {
                let sequence = u64::from_le_bytes(record[..8].try_into().unwrap());
                let last_lsn = u64::from_le_bytes(record[8..16].try_into().unwrap());
                if sequence == 0
                    || last_lsn >= replay_from
                    || previous_lsn.is_some_and(|lsn| lsn >= last_lsn)
                {
                    return Err(Error::corrupt("invalid checkpointed replica receipt"));
                }
                restore(ReplicaReceipt {
                    batch: ReplicaBatch {
                        key: ReplicaKey {
                            stream: contract.stream,
                            epoch: contract.epoch,
                            primary: contract.primary,
                            secondary: contract.secondary,
                            sequence,
                        },
                        digest: record[16..].try_into().unwrap(),
                    },
                    last_lsn,
                })?;
                digest = extend_digest(digest, record);
                previous_lsn = Some(last_lsn);
            }
            remaining -= count as u64;
            segment += 1;
        }
        if digest != self.digest {
            return Err(Error::corrupt(
                "checkpointed receipt prefix checksum mismatch",
            ));
        }
        Ok(())
    }

    pub(crate) fn append(
        &mut self,
        fs: &impl Fs,
        data: &Path,
        contract: ReplicaEnrollment,
        receipts: impl Iterator<Item = ReplicaReceipt>,
    ) -> Result<()> {
        let mut receipts = receipts.peekable();
        let mut digest = if self.count == 0 {
            initial_digest(contract)
        } else {
            self.digest
        };
        while receipts.peek().is_some() {
            let segment = self.count / RECORDS_PER_SEGMENT as u64;
            let used = (self.count % RECORDS_PER_SEGMENT as u64) as usize;
            let mut bytes = if used == 0 {
                Vec::new()
            } else {
                read_prefix(fs, data, segment, used)?
            };
            for receipt in receipts.by_ref().take(RECORDS_PER_SEGMENT - used) {
                let start = bytes.len();
                bytes.extend_from_slice(&receipt.batch.key.sequence.to_le_bytes());
                bytes.extend_from_slice(&receipt.last_lsn.to_le_bytes());
                bytes.extend_from_slice(&receipt.batch.digest);
                digest = extend_digest(digest, &bytes[start..]);
                self.count = self
                    .count
                    .checked_add(1)
                    .ok_or_else(|| Error::corrupt("replica receipt count overflow"))?;
            }
            atomic_replace(
                fs,
                &data.join(TEMP_NAME),
                &data.join(segment_name(segment)),
                &bytes,
            )
            .map_err(|e| Error::io("publish replica receipt segment", e))?;
            self.digest = digest;
        }
        Ok(())
    }
}
