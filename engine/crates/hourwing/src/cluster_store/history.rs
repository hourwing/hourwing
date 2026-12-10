use super::*;
use history_disk::{Progress, Projection};
use std::sync::{Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

/// An immutable archive lookup obtained under the primary's journal lock. Reading the
/// body does not hold that lock or the live write order gate.
pub struct HistorySource {
    pub fence: Fence,
    pub record: CommitRecord,
    archive: Archive,
    plan: WritePlan,
}

impl HistorySource {
    pub fn read(self) -> Result<RawWrite> {
        self.archive.read(&self.plan)
    }
}

struct Archive {
    root: PathBuf,
    directories: disk::BoundDirectories,
    // An outstanding original-body lookup can outlive the live Store handle.
    _root_lock: Arc<LockGuard>,
}

impl Archive {
    fn read(&self, plan: &WritePlan) -> Result<RawWrite> {
        self.directories.verify()?;
        let raw = disk::read_raw(&RealFs::default(), &self.root, plan)?;
        self.directories.verify()?;
        Ok(raw)
    }
}

/// The next locally witnessed record. The private snapshot binds it to the
/// originating repair handle and to C's exact journal contents.
pub struct HistoryStep {
    pub fence: Fence,
    pub record: CommitRecord,
    expected: (Fence, CommitRecord),
    repair: HistoryRepair,
    archive: Archive,
    started_unix_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryTotals {
    pub batches: u64,
    /// Cumulative decoded request bytes, independent of the archive format.
    pub raw_bytes: u64,
    pub points: u64,
}

impl HistoryTotals {
    pub(super) fn add(&mut self, record: &CommitRecord) {
        let (floats, histograms) = record.plan.counts();
        self.batches += 1;
        self.raw_bytes += record.plan.raw_len as u64;
        self.points += (floats + histograms) as u64;
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryStatus {
    pub fence: Option<Fence>,
    pub through_sequence: u64,
    pub through_chain: Digest,
    pub planned_ab: HistoryTotals,
    pub installed_ab: HistoryTotals,
    pub started_unix_ms: Option<u64>,
    pub first_installed_unix_ms: Option<u64>,
    pub last_installed_unix_ms: Option<u64>,
    pub completed_unix_ms: Option<u64>,
    pub complete: bool,
    pub read_ready: bool,
    pub store_ids: [u64; 2],
    pub sample_watermarks: [Option<u64>; 2],
    pub error: Option<String>,
}

impl HistoryStatus {
    pub(super) fn new(
        journal: &Journal,
        progress: &Progress,
        certified: Option<&Fence>,
        error: Option<String>,
    ) -> Self {
        let head = journal.fence_at_head();
        let fence = journal.fence.clone().filter(|_| journal.epoch != 1);
        let ab = fence.as_ref().map_or(0, |fence| fence.sequence);
        let complete = fence
            .as_ref()
            .is_some_and(|fence| error.is_none() && progress.covers(fence, &head));
        Self {
            fence,
            through_sequence: progress.through_sequence,
            through_chain: progress.through_chain,
            planned_ab: journal.history_totals(ab).expect("validated fence"),
            installed_ab: journal
                .history_totals(ab.min(progress.through_sequence))
                .expect("prefix of validated fence"),
            started_unix_ms: progress.started_unix_ms,
            first_installed_unix_ms: progress.first_installed_unix_ms,
            last_installed_unix_ms: progress.last_installed_unix_ms,
            completed_unix_ms: progress.completed_unix_ms,
            complete,
            read_ready: complete && certified == Some(&head),
            store_ids: history_disk::store_ids(journal.config),
            sample_watermarks: progress.sample_watermarks,
            error,
        }
    }
}

struct Shared {
    projection: Mutex<Projection>,
    snapshot: RwLock<(Progress, Option<String>)>,
    // An outstanding repair task must finish before the member can reopen.
    _root_lock: Arc<LockGuard>,
}

#[derive(Clone)]
pub struct HistoryRepair(Arc<Shared>);

impl HistoryRepair {
    pub fn progress(&self) -> Result<u64> {
        let snapshot = self.0.snapshot.read().expect("repair status lock");
        match &snapshot.1 {
            Some(error) => Err(ClusterError::Failed(error.clone().into())),
            None => Ok(snapshot.0.through_sequence),
        }
    }

    /// Serialize only repair publications. Validate any supplied AB response
    /// against C's record; read successor bodies from C's immutable local archive.
    pub fn apply(
        &self,
        step: HistoryStep,
        backfill: Option<(Fence, CommitRecord, RawWrite)>,
    ) -> Result<()> {
        if !Arc::ptr_eq(&self.0, &step.repair.0)
            || step.fence != step.expected.0
            || step.record != step.expected.1
        {
            return Err(unavailable(
                "repair step does not match C's committed directory",
            ));
        }
        let raw = match backfill {
            Some((fence, record, raw))
                if step.record.plan.epoch == 1 && fence == step.fence && record == step.record =>
            {
                raw
            }
            None if step.record.plan.epoch == step.fence.target_epoch => {
                step.archive.read(&step.record.plan)?
            }
            _ => {
                return Err(unavailable(
                    "repair source does not match C's exact fenced commit",
                ))
            }
        };
        let mut decoded = Decoded::new(&raw)?;
        decoded.check(&step.record.plan, &raw)?;
        step.archive.directories.verify()?;
        let mut projection = self.0.projection.lock().expect("repair worker lock");
        let result = projection.install(
            &step.fence,
            &step.record,
            &raw,
            &mut decoded,
            step.started_unix_ms,
        );
        *self.0.snapshot.write().expect("repair status lock") = (
            projection.progress.clone(),
            projection.failed.then(|| match &result {
                Err(error) => error.to_string(),
                Ok(()) => String::from("history repair failed; reopen to recover"),
            }),
        );
        result
    }

    pub(super) fn status(&self, journal: &Journal, certified: Option<&Fence>) -> HistoryStatus {
        let snapshot = self.0.snapshot.read().expect("repair status lock");
        HistoryStatus::new(journal, &snapshot.0, certified, snapshot.1.clone())
    }

    pub(super) fn close(&self) -> Result<()> {
        self.0
            .projection
            .lock()
            .expect("repair worker lock")
            .close()
    }

    #[cfg(test)]
    pub(super) fn test_stage_first(&self, step: &HistoryStep, raw: &RawWrite) {
        self.0
            .projection
            .lock()
            .unwrap()
            .test_stage_first(&step.fence, &step.record, raw);
    }
}

impl ClusterStore {
    pub fn history_source(&self, sequence: u64) -> Result<HistorySource> {
        self.require(Member::primary(self.journal.epoch)?)?;
        let fence = self
            .journal
            .fence
            .as_ref()
            .filter(|fence| self.journal.epoch != 1 && sequence > 0 && sequence <= fence.sequence)
            .ok_or_else(|| {
                unavailable("history requested outside the primary's published AB fence")
            })?;
        let record = self
            .journal
            .committed(sequence)
            .filter(|record| record.plan.epoch == 1)
            .ok_or_else(|| unavailable("history requested for an uncommitted AB sequence"))?;
        Ok(HistorySource {
            fence: fence.clone(),
            record: record.clone(),
            archive: self.history_archive(),
            plan: record.plan.clone(),
        })
    }

    pub fn enable_history_repair(&mut self) -> Result<()> {
        self.require(Member::C)?;
        if self.history.is_none() {
            let projection = Projection::open_or_create(&self.root, &self.journal)?;
            let snapshot = RwLock::new((projection.progress.clone(), None));
            self.history = Some(HistoryRepair(Arc::new(Shared {
                projection: Mutex::new(projection),
                snapshot,
                _root_lock: self._lock.clone(),
            })));
        }
        Ok(())
    }

    pub fn history_repair(&self) -> Result<HistoryRepair> {
        self.require(Member::C)?;
        self.history
            .clone()
            .ok_or_else(|| unavailable("C history repair is disabled"))
    }

    pub fn history_step(&self) -> Result<Option<HistoryStep>> {
        let repair = self.history_repair()?;
        if self.journal.epoch == 1 {
            return Ok(None);
        }
        let fence = self.journal.fence.as_ref().expect("active successor fence");
        let sequence = repair.progress()? + 1;
        Ok(self.journal.committed(sequence).map(|record| HistoryStep {
            fence: fence.clone(),
            record: record.clone(),
            expected: (fence.clone(), record.clone()),
            repair,
            archive: self.history_archive(),
            started_unix_ms: now_ms(),
        }))
    }

    /// The transport supplies a fresh authenticated response from the primary. Keep
    /// this authority process-local so an isolated restart on an older disk
    /// cannot present that disk as the current cluster head.
    pub fn certify_history(&mut self, status: &ClusterStatus) -> Result<()> {
        self.history_repair()?;
        let head = self.journal.fence_at_head();
        let epoch = self.journal.epoch;
        let primary = Member::primary(epoch)?;
        if epoch == 1
            || status.member != primary
            || status.store_ids != self.journal.config.store_ids[primary.index()]
            || status.layout != head.layout
            || status.epoch != epoch
            || status.sequence != head.sequence
            || status.chain != head.chain
            || status.fence != self.journal.fence
            || status.fencing
            || status.pending.is_some()
            || status.prepared.is_some()
            || self.journal.pending.is_some()
        {
            return Err(unavailable(
                "primary has not certified C's exact committed read cut",
            ));
        }
        self.certified_history = Some(head);
        Ok(())
    }

    /// The transport invalidates an unsafe authenticated probe after checking
    /// that no newer acknowledgement has replaced the observed authority.
    pub fn clear_history_certification(&mut self) {
        self.certified_history = None;
    }

    /// Pin immutable Store views while the caller serializes against incoming
    /// commits. Keep query evaluation outside both the node and repair locks.
    pub fn with_repaired_stores<R>(&self, f: impl FnOnce(&[Store<RealFs>; 2]) -> R) -> Result<R> {
        let repair = self.history_repair()?;
        let fence = self
            .journal
            .fence
            .as_ref()
            .filter(|_| self.journal.epoch != 1)
            .ok_or_else(|| unavailable("C has no stable fenced read cut"))?;
        let head = self.journal.fence_at_head();
        if self.certified_history.as_ref() != Some(&head) {
            return Err(unavailable("C has no current primary certification"));
        }
        let projection = repair
            .0
            .projection
            .try_lock()
            .map_err(|_| unavailable("C is still publishing repaired history"))?;
        if !projection.progress.covers(fence, &head) {
            return Err(unavailable(
                "C history does not cover the certified read cut",
            ));
        }
        projection.verify_ready()?;
        Ok(f(&projection.stores))
    }

    /// Offline audit can inspect the complete projection together with the
    /// independently validated native receipt stores. This does not certify a
    /// public read or grant authority to a restarted member.
    pub fn with_audited_history<R>(
        &self,
        f: impl FnOnce(&[Store<RealFs>; 2], &[Store<RealFs>; 2]) -> R,
    ) -> Result<R> {
        let repair = self.history_repair()?;
        let fence = self
            .journal
            .fence
            .as_ref()
            .filter(|_| self.journal.epoch != 1 && self.journal.pending.is_none())
            .ok_or_else(|| unavailable("C has no stable fenced history cut"))?;
        let projection = repair
            .0
            .projection
            .try_lock()
            .map_err(|_| unavailable("C is still publishing repaired history"))?;
        if !projection
            .progress
            .covers(fence, &self.journal.fence_at_head())
        {
            return Err(unavailable(
                "C history audit requires the complete local commit prefix",
            ));
        }
        projection.verify_ready()?;
        Ok(f(&projection.stores, &self.stores))
    }

    fn history_archive(&self) -> Archive {
        Archive {
            root: self.root.clone(),
            directories: self.directories.clone(),
            _root_lock: self._lock.clone(),
        }
    }
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}
