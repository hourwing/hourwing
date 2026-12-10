//! Fixed same-process pair. The owning shard set serializes all writes and committed reads.
use super::*;
use std::collections::BTreeSet;

type Disk = Store<RealFs>;

pub(crate) struct LocalPair {
    pub install: Installation,
    pub primary: Disk,
    pub secondary: Disk,
}

pub(crate) struct PreparedPair {
    left: Preparation,
    right: Preparation,
    proposal: ReplicaBatch,
    pub latest: bool,
}

pub(crate) fn request_sequence(digest: [u8; 32]) -> u64 {
    u64::from_be_bytes(digest[..8].try_into().unwrap()).max(1)
}

pub(crate) fn receipt_digest(entries: &[ReplicaBatch]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"hourwing-shard-local-receipts-v1");
    for batch in entries {
        // Both the key's placement and the sequence derived from the digest are
        // checked when the ordered history is recovered.
        hash.update(batch.digest);
    }
    hash.finalize().into()
}

pub(crate) fn member_coverage(
    store: &Disk,
    install: Installation,
    covered: Option<[u8; 32]>,
    retry: Option<[u8; 32]>,
    inherited: Option<&BTreeSet<[u8; 32]>>,
    progressive: bool,
) -> Result<(Vec<ReplicaBatch>, bool), Error> {
    let anchor = covered.or(retry).unwrap_or_default();
    let proposal = identity(install, request_sequence(anchor), anchor);
    let mut entries = store.replica_history(proposal)?;
    if let Some(inherited) = inherited {
        if entries.iter().any(|r| {
            r.batch.key.sequence != request_sequence(r.batch.digest)
                || inherited.contains(&r.batch.digest)
        }) {
            return Err(refused("invalid local receipt in shard successor history"));
        }
        if !progressive
            && entries.is_empty()
            && inherited.is_empty() != (store.stats().disk_samples == 0)
        {
            return Err(refused(
                "successor seed rows disagree with inherited coverage",
            ));
        }
    }
    let has_pending = entries
        .last()
        .is_some_and(|r| Some(r.batch.digest) == retry && retry != covered);
    if has_pending {
        entries.pop();
    }
    if entries.last().map(|r| r.batch.digest) != covered {
        return Err(refused("disk is missing committed shard history"));
    }
    Ok((entries.into_iter().map(|r| r.batch).collect(), has_pending))
}

impl LocalPair {
    pub(crate) fn preflight(&self, digest: [u8; 32]) -> Result<PreparedPair, Error> {
        let proposal = identity(self.install, request_sequence(digest), digest);
        let left = prepare(&self.primary, self.install, proposal)?;
        let right = prepare(&self.secondary, self.install, proposal)?;
        if left.basis != right.basis {
            return Err(refused(
                "ordered pair histories disagree; isolate installation",
            ));
        }
        Ok(PreparedPair {
            latest: left.proposal_is_latest,
            left,
            right,
            proposal,
        })
    }

    pub(crate) fn validate_coverage(
        &self,
        covered: Option<[u8; 32]>,
        retry: Option<[u8; 32]>,
        inherited: Option<&BTreeSet<[u8; 32]>>,
        progressive: bool,
    ) -> Result<[u8; 32], Error> {
        let history = |disk: &Disk| {
            member_coverage(disk, self.install, covered, retry, inherited, progressive)
        };
        let (primary, primary_pending) = history(&self.primary)?;
        let (secondary, secondary_pending) = history(&self.secondary)?;
        if primary != secondary || (inherited.is_some() && secondary_pending && !primary_pending) {
            return Err(refused(
                "ordered pair histories disagree; isolate installation",
            ));
        }
        Ok(receipt_digest(&primary))
    }

    pub(crate) fn write(
        &self,
        batch: &BatchId,
        prepared: PreparedPair,
        decoded: &mut Batch<'_>,
        mut after_durable: impl FnMut() -> Result<(), Error>,
    ) -> Result<(), Error> {
        let placement = self.install.placement();
        let certify = |disk: &Disk, role, ready: &Preparation| {
            disk.check_replica_enrollment(self.install.enrollment(role))?;
            let origin = match role {
                ReplicaRole::Primary => self.install.primary.instance,
                ReplicaRole::Secondary => self.install.secondary.instance,
            };
            let (last_lsn, durable_exclusive) = persist(disk, prepared.proposal, ready, decoded)?;
            Ok::<_, Error>(DurableReceipt {
                origin,
                shard: placement.shard,
                epoch: placement.epoch,
                batch: batch.clone(),
                last_lsn,
                durable_exclusive,
            })
        };
        let mut certify = certify;
        let left = certify(&self.primary, ReplicaRole::Primary, &prepared.left)?;
        after_durable()?;
        let right = certify(&self.secondary, ReplicaRole::Secondary, &prepared.right)?;
        after_durable()?;
        verify_pair(placement, Some(&placement), batch, [left, right])
    }
}
