//! A replica batch and its samples share one checksummed WAL frame. The checkpoint
//! carries the original frame LSN with the installed rows at the same manifest cut.
use crate::error::{Error, Result};
use crate::manifest::StreamEpoch;
use hourwing_encoding::varint::{put_uvarint, Reader};
use std::collections::BTreeMap;

/// A fixed installation stops admitting new keys at capacity; retries remain available.
pub const MAX_REPLICA_RECEIPTS: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ReplicaMember {
    pub node: u64,
    pub incarnation: u64,
    pub store_id: u64,
}

impl ReplicaMember {
    pub(crate) fn encode(self, out: &mut Vec<u8>) {
        put_uvarint(out, self.node);
        put_uvarint(out, self.incarnation);
        put_uvarint(out, self.store_id);
    }

    pub(crate) fn decode(r: &mut Reader<'_>) -> Result<Self> {
        Ok(Self {
            node: r.uvarint()?,
            incarnation: r.uvarint()?,
            store_id: r.uvarint()?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicaRole {
    Primary,
    Secondary,
}

/// Immutable installation supplied by a trusted supervisor, before either peer connects.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplicaEnrollment {
    pub stream: u32,
    pub epoch: u64,
    pub primary: ReplicaMember,
    pub secondary: ReplicaMember,
    pub role: ReplicaRole,
}

impl ReplicaEnrollment {
    pub(crate) fn valid(self) -> bool {
        self.epoch != 0
            && self.primary.node != self.secondary.node
            && self.primary.store_id != 0
            && self.secondary.store_id != 0
            && self.primary.store_id != self.secondary.store_id
    }

    pub(crate) fn local_store_id(self) -> u64 {
        match self.role {
            ReplicaRole::Primary => self.primary.store_id,
            ReplicaRole::Secondary => self.secondary.store_id,
        }
    }

    pub(crate) fn accepts(self, key: ReplicaKey) -> bool {
        key.sequence != 0
            && key.stream == self.stream
            && key.epoch == self.epoch
            && key.primary == self.primary
            && key.secondary == self.secondary
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ReplicaKey {
    pub stream: u32,
    pub epoch: u64,
    pub primary: ReplicaMember,
    pub secondary: ReplicaMember,
    pub sequence: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplicaBatch {
    pub key: ReplicaKey,
    pub digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplicaReceipt {
    pub batch: ReplicaBatch,
    pub last_lsn: u64,
}

impl ReplicaBatch {
    pub(crate) fn matches_store(self, store_id: u64, scope: Option<StreamEpoch>) -> bool {
        let key = self.key;
        scope.is_some_and(|s| s.stream == key.stream && s.installed == key.epoch)
            && key.sequence != 0
            && (key.primary.store_id == store_id || key.secondary.store_id == store_id)
            && key.secondary.store_id != 0
            && key.primary.store_id != 0
            && key.primary.store_id != key.secondary.store_id
            && key.primary.node != key.secondary.node
    }

    pub(crate) fn encode(self, out: &mut Vec<u8>) {
        put_uvarint(out, u64::from(self.key.stream));
        put_uvarint(out, self.key.epoch);
        self.key.primary.encode(out);
        self.key.secondary.encode(out);
        put_uvarint(out, self.key.sequence);
        out.extend_from_slice(&self.digest);
    }

    pub(crate) fn decode(r: &mut Reader<'_>) -> Result<Self> {
        let stream = u32::try_from(r.uvarint()?).map_err(|_| Error::corrupt("replica stream"))?;
        let epoch = r.uvarint()?;
        let key = ReplicaKey {
            stream,
            epoch,
            primary: ReplicaMember::decode(r)?,
            secondary: ReplicaMember::decode(r)?,
            sequence: r.uvarint()?,
        };
        Ok(Self {
            key,
            digest: r.bytes(32)?.try_into().unwrap(),
        })
    }
}

/// Protected by the write head's replica mutex. Lookup/reservation through WAL append
/// is serialized across sessions. Seal takes the outer gate exclusively before draining.
#[derive(Default)]
pub(crate) struct ReplicaIndex {
    by_key: BTreeMap<ReplicaKey, ReplicaReceipt>,
    legacy_rows: bool,
    continuous: bool,
    pub(crate) pending: Vec<ReplicaReceipt>,
}

impl ReplicaIndex {
    pub(crate) fn from_manifest(receipts: &[ReplicaReceipt], has_parts: bool) -> Self {
        Self {
            by_key: receipts.iter().map(|r| (r.batch.key, *r)).collect(),
            legacy_rows: receipts.is_empty() && has_parts,
            continuous: false,
            pending: Vec::new(),
        }
    }

    pub(crate) fn enable_continuous(&mut self) {
        self.continuous = true;
    }

    pub(crate) fn restore(&mut self, receipt: ReplicaReceipt) -> Result<()> {
        match self.by_key.entry(receipt.batch.key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(receipt);
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(_) => {
                Err(Error::corrupt("repeated checkpointed replica key"))
            }
        }
    }

    pub(crate) fn lookup(&self, batch: ReplicaBatch) -> Result<Option<u64>> {
        if self.legacy_rows {
            return Err(Error::Failed(
                "existing stream samples have no recoverable replica keys".into(),
            ));
        }
        match self.by_key.get(&batch.key) {
            Some(r) if r.batch.digest == batch.digest => Ok(Some(r.last_lsn)),
            Some(_) => Err(Error::Failed(
                "replica sequence reused with different payload".into(),
            )),
            None if !self.continuous && self.by_key.len() >= MAX_REPLICA_RECEIPTS => {
                Err(Error::Failed("replica receipt capacity reached".into()))
            }
            None => Ok(None),
        }
    }

    pub(crate) fn ordered_history(&self, proposed: ReplicaBatch) -> Result<Vec<ReplicaReceipt>> {
        let _ = self.lookup(proposed)?;
        let entries = self.receipts();
        if entries.iter().any(|r| {
            let k = ReplicaKey {
                sequence: proposed.key.sequence,
                ..r.batch.key
            };
            k != proposed.key
        }) {
            return Err(Error::Failed(
                "replica history belongs to another placement".into(),
            ));
        }
        Ok(entries)
    }

    pub(crate) fn receipts(&self) -> Vec<ReplicaReceipt> {
        let mut entries: Vec<_> = self.by_key.values().copied().collect();
        entries.sort_unstable_by_key(|r| r.last_lsn);
        entries
    }

    pub(crate) fn check_length(&self, expected: Option<usize>) -> Result<()> {
        if expected.is_some_and(|n| self.by_key.len() != n) {
            return Err(Error::Failed(
                "replica history changed after preparation".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn check_unkeyed(&self) -> Result<()> {
        if self.by_key.is_empty() {
            Ok(())
        } else {
            Err(Error::Failed(
                "receipt-bearing stream requires keyed batches".into(),
            ))
        }
    }

    pub(crate) fn record_unkeyed(&mut self) {
        self.legacy_rows = true;
    }

    pub(crate) fn record(&mut self, receipt: ReplicaReceipt) {
        self.by_key.insert(receipt.batch.key, receipt);
        self.pending.push(receipt);
    }
}
