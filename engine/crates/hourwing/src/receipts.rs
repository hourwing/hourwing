//! Pair receipt validation shared by the HTTP boundary and the supervised transport.
use crate::WriteProtocol;
use bytes::Bytes;
use hourwing_engine::Error;
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Instance {
    pub node: u64,
    pub incarnation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Placement {
    pub shard: u64,
    pub epoch: u64,
    pub owners: [Instance; 2],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchId {
    pub ingress: Instance,
    pub sequence: u64,
    pub protocol: WriteProtocol,
    // Exact uncompressed protobuf bytes admitted by the write path.
    pub payload: Bytes,
}

impl BatchId {
    /// SHA-256 of the raw protobuf for RW1. For RW2, hash the domain prefix
    /// `b"\0hourwing-remote-write-v2\0"` followed by the raw protobuf.
    pub fn fingerprint(&self) -> [u8; 32] {
        fingerprint(self.protocol, &self.payload)
    }
}

pub(crate) fn fingerprint(protocol: WriteProtocol, raw: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    if protocol == WriteProtocol::V2 {
        // Field number zero is invalid in protobuf, so this domain cannot
        // overlap with any admitted RW1 payload. Keep the original RW1 hash.
        hash.update(b"\0hourwing-remote-write-v2\0");
    }
    hash.update(raw);
    hash.finalize().into()
}

#[derive(Clone)]
pub struct DurableReceipt {
    pub origin: Instance,
    pub shard: u64,
    pub epoch: u64,
    pub batch: BatchId,
    pub last_lsn: u64,
    pub durable_exclusive: u64,
}

// The caller supplies the current ACTIVE placement under the authority's read guard.
// None represents a fenced or unavailable placement. Receipt order has no significance.
pub fn verify_pair(
    admitted: Placement,
    active: Option<&Placement>,
    batch: &BatchId,
    receipts: [DurableReceipt; 2],
) -> Result<(), Error> {
    let [a, b] = admitted.owners;
    let origins = [receipts[0].origin, receipts[1].origin];
    if active != Some(&admitted) || a.node == b.node {
        return Err(Error::Failed(
            "placement is inactive or has no distinct pair".into(),
        ));
    }
    if origins != [a, b] && origins != [b, a] {
        return Err(Error::Failed(
            "receipts do not cover both active node instances".into(),
        ));
    }
    for receipt in receipts {
        if receipt.shard != admitted.shard
            || receipt.epoch != admitted.epoch
            || receipt.batch != *batch
            || receipt.durable_exclusive <= receipt.last_lsn
        {
            return Err(Error::Failed(
                "receipt does not cover the admitted durable batch".into(),
            ));
        }
    }
    Ok(())
}
