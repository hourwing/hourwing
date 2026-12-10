// FROZEN (2026-11-30): Fixed A/B/C cluster protocol retired by cluster-architecture-decisions.md (D1-D12).
// Only fix build/test blockers here; all new distributed work goes into hourwing-cluster (Tablet/PacificA).
//! Storage for the opt-in A/B → B/C deployment. B orders writes and the transport
//! authenticates each receipt. C can rebuild a certified complete read projection.
use crate::receipts::fingerprint;
use crate::WriteProtocol;
use bytes::Bytes;
use hourwing_engine::metric_metadata::Catalog;
use hourwing_engine::store::Store;
use hourwing_faultfs::{LockGuard, RealFs};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod archive;
mod archive_maintenance;
mod disk;
mod history;
mod history_disk;
mod journal;
mod log;

use disk::Decoded;
use journal::{Intent, Journal, JournalState};

pub use archive_maintenance::ArchiveCompactionReport;
pub use history::{HistoryRepair, HistorySource, HistoryStatus, HistoryStep};
pub use hourwing_engine::Error as ClusterError;
type Result<T> = std::result::Result<T, ClusterError>;
type Digest = [u8; 32];
const GENESIS: Digest = [0; 32];
pub const MAX_RAW_BYTES: usize = 8 << 20;
// Preserve the backfill bound across B and C. Physical archive compaction does
// not change the amount of original input C may need to install from B.
const MAX_LOGICAL_ARCHIVE_BYTES: u64 = 1 << 30;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Member {
    A,
    B,
    C,
}

impl Member {
    fn index(self) -> usize {
        self as usize
    }

    pub fn primary(epoch: u64) -> Result<Self> {
        match epoch {
            1 | 2 => Ok(Self::B),
            3 => Ok(Self::A),
            _ => Err(ClusterError::invalid("unknown cluster epoch")),
        }
    }

    pub fn replica(epoch: u64) -> Result<Self> {
        match epoch {
            1 => Ok(Self::A),
            2 | 3 => Ok(Self::C),
            _ => Err(ClusterError::invalid("unknown cluster epoch")),
        }
    }

    fn successor_primary(target: u64) -> Result<Self> {
        match target {
            2 | 3 => Self::primary(target),
            _ => Err(ClusterError::invalid("invalid successor epoch")),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    pub cluster_id: u64,
    pub member: Member,
    pub store_ids: [[u64; 2]; 3],
    pub topology: Digest,
}

impl ClusterConfig {
    pub fn new(cluster_id: u64, member: Member) -> Self {
        let topology = hash(b"hourwing-cluster-id-v1", &[&cluster_id.to_be_bytes()]);
        Self {
            cluster_id,
            ..Self::for_topology(topology, member)
        }
    }

    pub fn for_topology(topology: Digest, member: Member) -> Self {
        let id = |index: u8| {
            let digest = hash(b"hourwing-cluster-store-id-v1", &[&topology, &[index]]);
            u64::from_be_bytes(digest[..8].try_into().expect("eight bytes"))
        };
        Self {
            cluster_id: u64::from_be_bytes(topology[..8].try_into().expect("eight bytes")).max(1),
            member,
            store_ids: std::array::from_fn(|node| {
                std::array::from_fn(|shard| id((2 * node + shard) as u8))
            }),
            topology,
        }
    }

    fn validate(self) -> Result<()> {
        let ids: std::collections::BTreeSet<_> = self.store_ids.into_iter().flatten().collect();
        if self.cluster_id == 0 || self.topology == GENESIS || ids.len() != 6 || ids.contains(&0) {
            return Err(ClusterError::invalid("invalid cluster or disk identities"));
        }
        Ok(())
    }

    fn layout(self) -> Digest {
        let mut digest = Sha256::new();
        digest.update(b"hourwing-cluster-layout-v1");
        digest.update(self.cluster_id.to_be_bytes());
        digest.update(self.topology);
        for id in self.store_ids.into_iter().flatten() {
            digest.update(id.to_be_bytes());
        }
        digest.finalize().into()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RawWrite {
    pub protocol: WriteProtocol,
    /// Exact decoded Protobuf body, before partitioning or normalization.
    pub payload: Bytes,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ShardWrite {
    pub floats: usize,
    pub histograms: usize,
    /// Ordinals in the bounded wire-order metadata updates. The primary chooses these
    /// against its complete catalogs. C applies the same updates to its native catalogs.
    pub metadata_indices: Vec<u16>,
    pub digest: Digest,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WritePlan {
    pub layout: Digest,
    pub epoch: u64,
    pub sequence: u64,
    pub previous: Digest,
    pub digest: Digest,
    pub protocol: WriteProtocol,
    pub raw_len: usize,
    pub shards: [ShardWrite; 2],
}

impl WritePlan {
    pub fn counts(&self) -> (usize, usize) {
        (
            self.shards.iter().map(|s| s.floats).sum(),
            self.shards.iter().map(|s| s.histograms).sum(),
        )
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ShardReceipt {
    pub store_id: u64,
    /// Native WAL receipt for the shard's sample frame. Empty and metadata-only shards
    /// have no sample frame. Catalog bytes and digest attest the durable metadata cut.
    pub last_lsn: Option<u64>,
    pub durable_exclusive: Option<u64>,
    pub metadata_bytes: usize,
    pub metadata_digest: Digest,
    pub shard_digest: Digest,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemberReceipt {
    pub member: Member,
    pub epoch: u64,
    pub sequence: u64,
    pub digest: Digest,
    pub shards: [ShardReceipt; 2],
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CommitRecord {
    pub plan: WritePlan,
    pub primary: MemberReceipt,
    pub replica: MemberReceipt,
    pub chain: Digest,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Fence {
    pub layout: Digest,
    pub sequence: u64,
    pub chain: Digest,
    /// Legacy BC fences encoded this destination implicitly.
    #[serde(default = "bc_epoch", skip_serializing_if = "is_bc_epoch")]
    pub target_epoch: u64,
}

fn bc_epoch() -> u64 {
    2
}

fn is_bc_epoch(epoch: &u64) -> bool {
    *epoch == bc_epoch()
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DataCoverage {
    pub complete_history: bool,
    /// Once C seals AB, these commits are directory-only on C.
    pub missing_through: Option<u64>,
    pub first_data_sequence: Option<u64>,
    pub through_sequence: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterStatus {
    pub member: Member,
    pub layout: Digest,
    pub store_ids: [u64; 2],
    pub epoch: u64,
    pub sequence: u64,
    pub chain: Digest,
    pub pending: Option<WritePlan>,
    pub prepared: Option<CommitRecord>,
    pub fence: Option<Fence>,
    pub fencing: bool,
    pub coverage: DataCoverage,
    pub shard_watermarks: [Option<ShardReceipt>; 2],
    pub sample_watermarks: [Option<u64>; 2],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_repair: Option<HistoryStatus>,
}

pub struct ClusterStore {
    root: PathBuf,
    directories: disk::BoundDirectories,
    fs: RealFs,
    stores: [Store<RealFs>; 2],
    catalogs: [Arc<Catalog>; 2],
    journal: Journal,
    poisoned: bool,
    history: Option<HistoryRepair>,
    certified_history: Option<Fence>,
    _lock: Arc<LockGuard>,
}

impl ClusterStore {
    pub fn initialize(root: &Path, config: ClusterConfig) -> Result<()> {
        disk::initialize(root, config)
    }

    /// Reopen an enrolled node and verify its journal, archived input and native store receipts.
    pub fn open(root: &Path, config: ClusterConfig) -> Result<Self> {
        disk::open(root, config)
    }

    /// Capture just the durable journal. This can run alongside the server.
    pub fn status_at(root: &Path, config: ClusterConfig) -> Result<ClusterStatus> {
        let root = disk::root_path(root)?;
        disk::check_directory(&root)?;
        // The projection only advances from committed journal records. Read
        // its snapshot first so concurrent advancement cannot make it ahead
        // of the journal snapshot captured for status.
        let progress = if config.member == Member::C {
            history_disk::progress_at(&root)?
        } else {
            None
        };
        let journal = disk::read_journal(&root, config)?;
        let mut status = journal.status();
        if let Some(progress) = progress {
            progress.validate(&journal)?;
            status.history_repair = Some(HistoryStatus::new(&journal, &progress, None, None));
        }
        Ok(status)
    }

    pub fn status(&self) -> ClusterStatus {
        let mut status = self.journal.status();
        if let Some(history) = &self.history {
            status.history_repair =
                Some(history.status(&self.journal, self.certified_history.as_ref()));
        }
        status
    }

    pub fn checked_status(&self) -> Result<ClusterStatus> {
        self.healthy()?;
        Ok(self.status())
    }

    pub fn close(&self) -> Result<()> {
        self.directories.verify()?;
        let [left, right] = &self.stores;
        let native = left.close().and(right.close());
        native.and(self.history.as_ref().map_or(Ok(()), HistoryRepair::close))
    }

    /// Check the authenticated C reply under the same node lock used to capture the Stores.
    pub fn with_stores_at<R>(
        &self,
        witness: &ClusterStatus,
        f: impl FnOnce(&[Store<RealFs>; 2]) -> R,
    ) -> Result<R> {
        self.require(Member::primary(self.journal.epoch)?)?;
        let head = self.journal.fence_at_head();
        if witness.member != Member::C
            || witness.layout != head.layout
            || witness.store_ids != self.journal.config.store_ids[Member::C.index()]
            || witness.epoch != self.journal.epoch
            || witness.sequence != head.sequence
            || witness.chain != head.chain
            || witness.fence != self.journal.fence
            || witness.fencing
        {
            return Err(unavailable(
                "primary and C have different durable cluster heads",
            ));
        }
        if self.journal.pending.is_some() || self.journal.fencing() {
            return Err(unavailable("cluster read blocked by incomplete write"));
        }
        if disk::catalogs(&self.stores)? != self.catalogs {
            return Err(unavailable(
                "cluster read blocked by unexpected Store metadata",
            ));
        }
        Ok(f(&self.stores))
    }

    pub fn committed_certificate(&self, sequence: u64) -> Result<Option<CommitRecord>> {
        self.healthy()?;
        Ok(self.journal.committed(sequence).cloned())
    }

    pub fn prepared_commit(&self) -> Option<CommitRecord> {
        self.journal.pending.as_ref()?.prepared.clone()
    }

    pub fn committed_retry(&self, epoch: u64, raw: &RawWrite) -> Result<Option<CommitRecord>> {
        self.require(Member::primary(epoch)?)?;
        self.admit_epoch(epoch)?;
        if raw.payload.len() > MAX_RAW_BYTES {
            return Err(ClusterError::invalid("cluster raw request exceeds 8 MiB"));
        }
        let digest = fingerprint(raw.protocol, &raw.payload);
        let Some(record) = self.journal.by_digest(digest) else {
            return Ok(None);
        };
        if self.archived(&record.plan)? != *raw {
            return Err(unavailable("digest matches a different archived request"));
        }
        Ok(Some(record.clone()))
    }

    pub fn pending_write(&self) -> Result<Option<(WritePlan, RawWrite)>> {
        self.healthy()?;
        self.journal
            .pending
            .as_ref()
            .map(|intent| Ok((intent.plan.clone(), self.archived(&intent.plan)?)))
            .transpose()
    }

    /// Hold the original request on disk before touching either local Store.
    pub fn begin_write(&mut self, epoch: u64, raw: &RawWrite) -> Result<WritePlan> {
        if let Some(record) = self.committed_retry(epoch, raw)? {
            return Ok(record.plan);
        }
        let mut decoded = Decoded::new(raw)?;
        let plan = if let Some(intent) = &self.journal.pending {
            if self.archived(&intent.plan)? != *raw {
                return Err(unavailable("retry the incomplete cluster request first"));
            }
            intent.plan.clone()
        } else {
            let plan = decoded.plan(&self.journal, raw, &self.catalogs)?;
            self.begin_intent(&plan, raw)?;
            plan
        };
        self.apply(&plan, &mut decoded)?;
        Ok(plan)
    }

    pub fn replicate(&mut self, plan: &WritePlan, raw: &RawWrite) -> Result<MemberReceipt> {
        let member = self.journal.config.member;
        self.require(Member::replica(plan.epoch)?)?;
        self.admit_epoch(plan.epoch)?;
        plan.validate(self.journal.config)?;
        let mut decoded = Decoded::new(raw)?;
        decoded.check(plan, raw)?;
        if let Some(record) = self.journal.committed(plan.sequence) {
            if record.plan != *plan || self.archived(plan)? != *raw {
                return Err(unavailable("conflicting already committed replica request"));
            }
            return Ok(record.replica.clone());
        }
        self.journal.check_next(plan)?;
        decoded.catalogs(plan, &self.catalogs, member != Member::C)?;
        if let Some(intent) = &self.journal.pending {
            if intent.plan != *plan || self.archived(plan)? != *raw {
                return Err(unavailable("conflicting pending replica request"));
            }
        } else {
            self.begin_intent(plan, raw)?;
        }
        self.apply(plan, &mut decoded)
    }

    pub fn prepare_commit(
        &mut self,
        plan: &WritePlan,
        replica: &MemberReceipt,
    ) -> Result<CommitRecord> {
        self.require(Member::primary(plan.epoch)?)?;
        self.admit_epoch(plan.epoch)?;
        let intent = self.journal.intent(plan)?;
        if let Some(record) = &intent.prepared {
            if record.replica == *replica {
                return Ok(record.clone());
            }
            return Err(unavailable(
                "replica receipt changed after commit preparation",
            ));
        }
        self.journal
            .check_receipt(plan, replica, Member::replica(plan.epoch)?)?;
        let primary = if let Some(local) = &intent.local {
            local.clone()
        } else {
            let raw = self.archived(plan)?;
            let mut decoded = Decoded::new(&raw)?;
            decoded.check(plan, &raw)?;
            self.apply(plan, &mut decoded)?
        };
        let record = CommitRecord::new(plan.clone(), primary, replica.clone());
        self.journal.check_record(&record)?;
        let mut next = self.journal.state().clone();
        next.pending
            .as_mut()
            .expect("validated pending intent")
            .prepared = Some(record.clone());
        self.save(next, None)?;
        Ok(record)
    }

    /// A records its own published AB prefix before B asks C to witness that prefix.
    pub fn publish(&mut self, record: &CommitRecord) -> Result<CommitRecord> {
        self.require(Member::A)?;
        self.admit_epoch(1)?;
        if record.plan.epoch != 1 {
            return Err(unavailable("A can publish only an active AB certificate"));
        }
        self.accept_record(record)
    }

    /// C witnesses an AB certificate or publishes successor commits with its native receipts.
    pub fn record_commit(&mut self, record: &CommitRecord) -> Result<CommitRecord> {
        self.require(Member::C)?;
        self.accept_record(record)
    }

    pub fn finish_commit(
        &mut self,
        record: &CommitRecord,
        witnessed: &CommitRecord,
    ) -> Result<CommitRecord> {
        self.require(Member::primary(record.plan.epoch)?)?;
        if record != witnessed {
            return Err(unavailable(
                "witnessed certificate does not match the prepared commit",
            ));
        }
        self.accept_record(record)
    }

    pub fn begin_fence(&mut self) -> Result<Fence> {
        self.begin_fence_to(2)
    }

    pub fn begin_fence_to(&mut self, target: u64) -> Result<Fence> {
        self.require(Member::successor_primary(target)?)?;
        if let Some(fence) = &self.journal.fence {
            return if fence.target_epoch == target {
                Ok(fence.clone())
            } else {
                Err(unavailable("local fence has a different destination"))
            };
        }
        self.admit_epoch(1)?;
        let fence = self.journal.fence_at_head_to(target);
        let mut next = self.journal.state().clone();
        next.fence = Some(fence.clone());
        self.save(next, None)?;
        Ok(fence)
    }

    pub fn record_fence(&mut self, fence: &Fence) -> Result<Fence> {
        self.record_fence_to(2, fence)
    }

    pub fn record_fence_to(&mut self, target: u64, fence: &Fence) -> Result<Fence> {
        self.require(Member::C)?;
        Member::successor_primary(target)?;
        if fence.target_epoch != target {
            return Err(unavailable("C fence has a different destination"));
        }
        if self.journal.epoch == target && self.journal.fence.as_ref() == Some(fence) {
            return Ok(fence.clone());
        }
        if self.journal.epoch != 1
            || self.journal.pending.is_some()
            || *fence != self.journal.fence_at_head_to(target)
        {
            return Err(unavailable("C has no matching unsealed epoch-1 cut"));
        }
        let mut next = self.journal.state().clone();
        next.fence = Some(fence.clone());
        next.epoch = target;
        self.save(next, None)?;
        Ok(fence.clone())
    }

    pub fn finish_fence(&mut self, fence: &Fence, witnessed: &Fence) -> Result<Fence> {
        self.finish_fence_to(2, fence, witnessed)
    }

    pub fn finish_fence_to(
        &mut self,
        target: u64,
        fence: &Fence,
        witnessed: &Fence,
    ) -> Result<Fence> {
        self.require(Member::successor_primary(target)?)?;
        if fence.target_epoch != target
            || fence != witnessed
            || self.journal.fence.as_ref() != Some(fence)
        {
            return Err(unavailable(
                "C fence does not match the durable local fence",
            ));
        }
        if self.journal.epoch == target {
            return Ok(fence.clone());
        }
        if self.journal.epoch != 1 {
            return Err(unavailable(
                "local epoch cannot activate the witnessed fence",
            ));
        }
        let mut next = self.journal.state().clone();
        next.epoch = target;
        // Keep the native batch key. The successor epoch must certify the same
        // intent against C, even when the old epoch already applied it locally.
        if let Some(intent) = &mut next.pending {
            intent.plan.epoch = target;
            intent.local = None;
            intent.prepared = None;
        }
        self.save(next, None)?;
        Ok(fence.clone())
    }

    fn admit_epoch(&self, epoch: u64) -> Result<()> {
        if epoch != self.journal.epoch || self.journal.fencing() {
            return Err(unavailable("cluster epoch fenced or inactive"));
        }
        Ok(())
    }

    fn healthy(&self) -> Result<()> {
        if self.poisoned {
            return Err(unavailable("cluster publication failed; reopen to recover"));
        }
        self.directories.verify()
    }

    fn require(&self, member: Member) -> Result<()> {
        self.healthy()?;
        if self.journal.config.member != member {
            return Err(unavailable("operation rejected on this cluster member"));
        }
        Ok(())
    }

    fn archived(&self, plan: &WritePlan) -> Result<RawWrite> {
        disk::read_raw(&self.fs, &self.root, plan)
    }

    fn save(&mut self, next: JournalState, commit: Option<&CommitRecord>) -> Result<()> {
        self.healthy()?;
        let publication = log::publish(&self.fs, &self.root, &self.journal, &next, commit)
            .and_then(|seal| self.directories.verify().map(|()| seal));
        let seal = match publication {
            Ok(seal) => seal,
            Err(error) => {
                self.poisoned = true;
                return Err(error);
            }
        };
        // A later native intent cannot be acknowledged before C commits it. It
        // does not change the independently materialized certified prefix.
        if next.epoch != self.journal.epoch || next.fence != self.journal.fence || commit.is_some()
        {
            self.certified_history = None;
        }
        self.journal.install(next, seal, commit.cloned());
        Ok(())
    }

    fn begin_intent(&mut self, plan: &WritePlan, raw: &RawWrite) -> Result<()> {
        self.journal.check_next(plan)?;
        if self.journal.local_committed_logical_bytes() + raw.payload.len() as u64
            > MAX_LOGICAL_ARCHIVE_BYTES
        {
            return Err(unavailable("cluster raw archive capacity reached"));
        }
        if let Err(error) = disk::write_raw(&self.fs, &self.root, plan, raw) {
            self.poisoned = true;
            return Err(error);
        }
        let mut next = self.journal.state().clone();
        next.pending = Some(Intent {
            plan: plan.clone(),
            local: None,
            prepared: None,
        });
        self.save(next, None)
    }

    fn apply(&mut self, plan: &WritePlan, decoded: &mut Decoded<'_>) -> Result<MemberReceipt> {
        let intent = self.journal.intent(plan)?;
        if let Some(receipt) = &intent.local {
            return Ok(receipt.clone());
        }
        let receipt = disk::apply(self, plan, decoded)?;
        let mut next = self.journal.state().clone();
        next.pending
            .as_mut()
            .expect("validated pending intent")
            .local = Some(receipt.clone());
        self.save(next, None)?;
        Ok(receipt)
    }

    fn accept_record(&mut self, record: &CommitRecord) -> Result<CommitRecord> {
        if let Some(existing) = self.journal.committed(record.plan.sequence) {
            return if existing == record {
                Ok(existing.clone())
            } else {
                Err(unavailable("conflicting committed certificate"))
            };
        }
        self.journal.check_record(record)?;
        let member = self.journal.config.member;
        let catalogs = if let Some(local) = record.local(member) {
            let intent = self.journal.intent(&record.plan)?;
            if intent.local.as_ref() != Some(local)
                || (record.primary.member == member && intent.prepared.as_ref() != Some(record))
            {
                return Err(unavailable(
                    "certificate does not match local durable evidence",
                ));
            }
            Some(disk::catalogs(&self.stores)?)
        } else {
            None
        };
        let mut next = self.journal.state().clone();
        next.pending = None;
        if self.journal.fencing() {
            // Only B can finish an old commit after pinning. A blocks further
            // AB publication so its cut is stable while C decides.
            if member != Member::B {
                return Err(unavailable("published commit cannot advance a pinned cut"));
            }
            next.fence = None;
        }
        self.save(next, Some(record))?;
        if let Some(catalogs) = catalogs {
            self.catalogs = catalogs;
        }
        Ok(record.clone())
    }
}

fn unavailable(message: &'static str) -> ClusterError {
    ClusterError::Failed(message.into())
}

fn hash(domain: &[u8], parts: &[&[u8]]) -> Digest {
    let mut hash = Sha256::new();
    hash.update(domain);
    for part in parts {
        hash.update(part);
    }
    hash.finalize().into()
}

#[cfg(test)]
mod tests;
