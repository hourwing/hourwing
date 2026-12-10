use super::history::HistoryTotals;
use super::*;
use crate::shards::metadata;
use hourwing_engine::metric_metadata::MAX_CATALOG_BYTES;
use hourwing_engine::store::MAX_SAMPLES_PER_FRAME;
use std::collections::HashMap;

pub(super) const MAX_METADATA_RECORDS: usize = 512;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Intent {
    pub plan: WritePlan,
    pub local: Option<MemberReceipt>,
    pub prepared: Option<CommitRecord>,
}

#[derive(Clone)]
pub(super) struct JournalState {
    pub epoch: u64,
    pub pending: Option<Intent>,
    pub fence: Option<Fence>,
}

pub(super) struct Journal {
    pub config: ClusterConfig,
    pub commits: Vec<CommitRecord>,
    pub seal: super::log::Seal,
    state: JournalState,
    by_digest: HashMap<Digest, u64>,
    local_committed_logical_bytes: u64,
    totals: HistoryTotals,
    block_totals: Vec<HistoryTotals>,
    first_local: [Option<u64>; 3],
    last_local: [Option<u64>; 3],
    sample_lsns: [[Option<u64>; 2]; 3],
}

impl std::ops::Deref for Journal {
    type Target = JournalState;

    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl Journal {
    pub fn new(config: ClusterConfig) -> Self {
        Self {
            config,
            commits: Vec::new(),
            seal: super::log::Seal::default(),
            state: JournalState {
                epoch: 1,
                pending: None,
                fence: None,
            },
            by_digest: HashMap::new(),
            local_committed_logical_bytes: 0,
            totals: HistoryTotals::default(),
            block_totals: vec![HistoryTotals::default()],
            first_local: [None; 3],
            last_local: [None; 3],
            sample_lsns: [[None; 2]; 3],
        }
    }

    pub fn state(&self) -> &JournalState {
        &self.state
    }

    pub fn len(&self) -> usize {
        self.commits.len()
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &CommitRecord> + ExactSizeIterator {
        self.commits.iter()
    }

    pub fn committed(&self, sequence: u64) -> Option<&CommitRecord> {
        let index = usize::try_from(sequence.checked_sub(1)?).ok()?;
        self.commits.get(index)
    }

    pub fn by_digest(&self, digest: Digest) -> Option<&CommitRecord> {
        self.by_digest.get(&digest).and_then(|&n| self.committed(n))
    }

    pub fn install(
        &mut self,
        state: JournalState,
        seal: super::log::Seal,
        record: Option<CommitRecord>,
    ) {
        if let Some(record) = record {
            self.push(record);
        }
        self.state = state;
        self.seal = seal;
    }

    fn push(&mut self, record: CommitRecord) {
        let plan = &record.plan;
        self.by_digest.insert(plan.digest, plan.sequence);
        for receipt in [&record.primary, &record.replica] {
            let member = receipt.member.index();
            self.first_local[member].get_or_insert(plan.sequence);
            self.last_local[member] = Some(plan.sequence);
            for (last, shard) in self.sample_lsns[member].iter_mut().zip(&receipt.shards) {
                if let Some(lsn) = shard.last_lsn {
                    *last = Some(lsn);
                }
            }
        }
        if record.local(self.config.member).is_some() {
            self.local_committed_logical_bytes += plan.raw_len as u64;
        }
        self.totals.add(&record);
        self.commits.push(record);
        if self.len() % super::log::SEGMENT_COMMITS == 0 {
            self.block_totals.push(self.totals);
        }
    }

    pub fn fencing(&self) -> bool {
        self.epoch == 1 && self.fence.is_some()
    }

    pub fn fence_at_head(&self) -> Fence {
        self.fence_at_head_to(bc_epoch())
    }

    pub fn fence_at_head_to(&self, target_epoch: u64) -> Fence {
        Fence {
            layout: self.config.layout(),
            sequence: self.len() as u64,
            chain: self.commits.last().map_or(GENESIS, |record| record.chain),
            target_epoch,
        }
    }

    pub fn status(&self) -> ClusterStatus {
        let member = self.config.member;
        let head = self.fence_at_head();
        let last = self.last_local[member.index()].and_then(|n| self.committed(n));
        let missing = (member == Member::C)
            .then(|| {
                self.fence
                    .as_ref()
                    .map_or(head.sequence, |fence| fence.sequence)
            })
            .filter(|n| *n != 0);
        ClusterStatus {
            member,
            layout: self.config.layout(),
            store_ids: self.config.store_ids[member.index()],
            epoch: self.epoch,
            sequence: head.sequence,
            chain: head.chain,
            pending: self.pending.as_ref().map(|intent| intent.plan.clone()),
            prepared: self
                .pending
                .as_ref()
                .and_then(|intent| intent.prepared.clone()),
            fence: self.fence.clone(),
            fencing: self.fencing(),
            coverage: DataCoverage {
                complete_history: missing.is_none(),
                missing_through: missing,
                first_data_sequence: self.first_local[member.index()],
                through_sequence: self.last_local[member.index()],
            },
            shard_watermarks: last
                .and_then(|r| r.local(member))
                .map_or([None, None], |r| r.shards.clone().map(Some)),
            sample_watermarks: self.sample_lsns[member.index()],
            history_repair: None,
        }
    }

    pub fn local_committed_logical_bytes(&self) -> u64 {
        self.local_committed_logical_bytes
    }

    pub(super) fn history_totals(&self, through: u64) -> Option<HistoryTotals> {
        let end = usize::try_from(through).ok()?;
        let block = end / super::log::SEGMENT_COMMITS;
        let tail = self.commits.get(block * super::log::SEGMENT_COMMITS..end)?;
        let mut totals = self.block_totals[block];
        for record in tail {
            totals.add(record);
        }
        Some(totals)
    }

    pub fn check_next(&self, plan: &WritePlan) -> Result<()> {
        plan.validate(self.config)?;
        let head = self.fence_at_head();
        if plan.epoch != self.epoch
            || Some(plan.sequence) != head.sequence.checked_add(1)
            || plan.previous != head.chain
        {
            return Err(unavailable(
                "write does not extend the active epoch and commit head",
            ));
        }
        if self.by_digest.contains_key(&plan.digest) {
            return Err(unavailable("committed request cannot be appended again"));
        }
        Ok(())
    }

    pub fn intent(&self, plan: &WritePlan) -> Result<&Intent> {
        self.pending
            .as_ref()
            .filter(|intent| intent.plan == *plan)
            .ok_or_else(|| unavailable("write does not match durable intent"))
    }

    pub fn check_receipt(
        &self,
        plan: &WritePlan,
        receipt: &MemberReceipt,
        member: Member,
    ) -> Result<()> {
        receipt.validate(self.config, plan, member)?;
        let prior = self.last_local[member.index()]
            .and_then(|n| self.committed(n))
            .and_then(|r| r.local(member));
        for (shard, evidence) in receipt.shards.iter().enumerate() {
            if let Some(lsn) = evidence.last_lsn {
                if self.sample_lsns[member.index()][shard].is_some_and(|last| lsn <= last) {
                    return Err(unavailable(
                        "sample receipt did not extend the native WAL order",
                    ));
                }
            }
            let previous = prior.map(|r| &r.shards[shard]);
            let before = previous.map_or(0, |s| s.metadata_bytes);
            let indices = &plan.shards[shard].metadata_indices;
            let valid_metadata = if indices.is_empty() {
                let digest = previous.map_or_else(
                    || metadata::fingerprint(&Catalog::default()),
                    |s| s.metadata_digest,
                );
                evidence.metadata_bytes == before && evidence.metadata_digest == digest
            } else {
                evidence.metadata_bytes > before
            };
            if !valid_metadata {
                return Err(unavailable(
                    "metadata receipt disagrees with its previous cut",
                ));
            }
        }
        Ok(())
    }

    pub fn check_record(&self, record: &CommitRecord) -> Result<()> {
        self.check_next(&record.plan)?;
        self.check_receipt(
            &record.plan,
            &record.primary,
            Member::primary(record.plan.epoch)?,
        )?;
        self.check_receipt(
            &record.plan,
            &record.replica,
            Member::replica(record.plan.epoch)?,
        )?;
        if record.plan.epoch == 1
            && record
                .primary
                .shards
                .iter()
                .zip(&record.replica.shards)
                .any(|(b, a)| {
                    a.metadata_bytes != b.metadata_bytes || a.metadata_digest != b.metadata_digest
                })
        {
            return Err(unavailable("AB catalog evidence disagrees"));
        }
        if record.chain != record.calculate_chain() {
            return Err(unavailable("commit chain digest mismatch"));
        }
        Ok(())
    }

    pub fn replay(
        config: ClusterConfig,
        state: JournalState,
        seal: super::log::Seal,
        blocks: impl IntoIterator<Item = Result<Vec<CommitRecord>>>,
    ) -> Result<Self> {
        config.validate()?;
        let valid_fence = match &state.fence {
            None => state.epoch == 1,
            Some(fence) => Member::successor_primary(fence.target_epoch).is_ok_and(|primary| {
                (state.epoch == 1 && config.member == primary)
                    || (state.epoch == fence.target_epoch
                        && (config.member == Member::C || config.member == primary))
            }),
        };
        if !valid_fence {
            return Err(ClusterError::corrupt(
                "invalid durable cluster epoch and fence",
            ));
        }
        let mut prefix = Self::new(config);
        let fence_cut = state.fence.as_ref().map(|f| f.sequence);
        for block in blocks {
            for record in block? {
                if state.epoch != 1 && fence_cut == Some(prefix.len() as u64) {
                    prefix.check_fence(&state)?;
                    prefix.state.epoch = state.epoch;
                }
                prefix.check_record(&record)?;
                prefix.push(record);
                if prefix.local_committed_logical_bytes() > MAX_LOGICAL_ARCHIVE_BYTES {
                    return Err(ClusterError::corrupt("oversized cluster raw archive"));
                }
            }
        }
        if state.fence.is_some() && prefix.epoch == 1 {
            prefix.check_fence(&state)?;
            prefix.state.epoch = state.epoch;
        }
        if let Some(intent) = &state.pending {
            if config.member != Member::primary(state.epoch)?
                && config.member != Member::replica(state.epoch)?
            {
                return Err(ClusterError::corrupt(
                    "witness has a data intent before the fence",
                ));
            }
            prefix.check_next(&intent.plan)?;
            if let Some(local) = &intent.local {
                prefix.check_receipt(&intent.plan, local, config.member)?;
            }
            if let Some(prepared) = &intent.prepared {
                if config.member != Member::primary(state.epoch)?
                    || prepared.plan != intent.plan
                    || Some(&prepared.primary) != intent.local.as_ref()
                {
                    return Err(ClusterError::corrupt(
                        "prepared certificate disagrees with its local intent",
                    ));
                }
                prefix.check_record(prepared)?;
            }
        }
        if prefix.local_committed_logical_bytes()
            + state.pending.as_ref().map_or(0, |i| i.plan.raw_len as u64)
            > MAX_LOGICAL_ARCHIVE_BYTES
        {
            return Err(ClusterError::corrupt("oversized cluster raw archive"));
        }
        prefix.install(state, seal, None);
        Ok(prefix)
    }

    fn check_fence(&self, state: &JournalState) -> Result<()> {
        let fence = state.fence.as_ref().expect("validated fence");
        if *fence != self.fence_at_head_to(fence.target_epoch) {
            return Err(ClusterError::corrupt(
                "fence disagrees with the AB commit cut",
            ));
        }
        Ok(())
    }
}

impl WritePlan {
    pub(super) fn validate(&self, config: ClusterConfig) -> Result<()> {
        Member::replica(self.epoch)?;
        if self.layout != config.layout() || self.sequence == 0 || self.raw_len > MAX_RAW_BYTES {
            return Err(ClusterError::invalid(
                "invalid write plan layout, sequence, or length",
            ));
        }
        let mut seen = [false; MAX_METADATA_RECORDS];
        for (index, shard) in self.shards.iter().enumerate() {
            if shard
                .floats
                .checked_add(shard.histograms)
                .is_none_or(|rows| rows > MAX_SAMPLES_PER_FRAME)
                || shard.digest != shard.calculate_digest(index, self.digest)
                || !shard
                    .metadata_indices
                    .windows(2)
                    .all(|pair| pair[0] < pair[1])
            {
                return Err(ClusterError::invalid("invalid shard plan"));
            }
            for &ordinal in &shard.metadata_indices {
                let ordinal = seen
                    .get_mut(usize::from(ordinal))
                    .ok_or_else(|| ClusterError::invalid("metadata index out of range"))?;
                if std::mem::replace(ordinal, true) {
                    return Err(ClusterError::invalid("duplicate shard metadata index"));
                }
            }
        }
        Ok(())
    }
}

impl ShardWrite {
    pub(super) fn calculate_digest(&self, shard: usize, raw: Digest) -> Digest {
        let mut digest = Sha256::new();
        digest.update(b"hourwing-cluster-shard-input-v1");
        digest.update(raw);
        digest.update([shard as u8]);
        digest.update((self.floats as u64).to_be_bytes());
        digest.update((self.histograms as u64).to_be_bytes());
        for index in &self.metadata_indices {
            digest.update(index.to_be_bytes());
        }
        digest.finalize().into()
    }
}

impl MemberReceipt {
    fn validate(&self, config: ClusterConfig, plan: &WritePlan, member: Member) -> Result<()> {
        if self.member != member
            || self.epoch != plan.epoch
            || self.sequence != plan.sequence
            || self.digest != plan.digest
        {
            return Err(unavailable(
                "receipt has wrong member, epoch, sequence, or raw digest",
            ));
        }
        for (shard, evidence) in self.shards.iter().enumerate() {
            let input = &plan.shards[shard];
            let valid_lsn = match (evidence.last_lsn, evidence.durable_exclusive) {
                (Some(last), Some(exclusive)) => {
                    input.floats + input.histograms != 0 && last.checked_add(1) == Some(exclusive)
                }
                (None, None) => input.floats + input.histograms == 0,
                _ => false,
            };
            if evidence.store_id != config.store_ids[member.index()][shard]
                || !valid_lsn
                || evidence.shard_digest != input.digest
                || evidence.metadata_bytes > MAX_CATALOG_BYTES
            {
                return Err(unavailable(
                    "receipt does not cover the expected Store and shard input",
                ));
            }
        }
        metadata::remaining(self.shards.each_ref().map(|s| s.metadata_bytes))?;
        Ok(())
    }
}

impl CommitRecord {
    pub(super) fn new(plan: WritePlan, primary: MemberReceipt, replica: MemberReceipt) -> Self {
        let mut record = Self {
            plan,
            primary,
            replica,
            chain: GENESIS,
        };
        record.chain = record.calculate_chain();
        record
    }

    fn calculate_chain(&self) -> Digest {
        let bytes = serde_json::to_vec(&(&self.plan, &self.primary, &self.replica))
            .expect("fixed JSON structure");
        hash(b"hourwing-cluster-commit-v1", &[&bytes])
    }

    pub(super) fn local(&self, member: Member) -> Option<&MemberReceipt> {
        if self.primary.member == member {
            Some(&self.primary)
        } else if self.replica.member == member {
            Some(&self.replica)
        } else {
            None
        }
    }
}
