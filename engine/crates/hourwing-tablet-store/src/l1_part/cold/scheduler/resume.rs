// SPDX-License-Identifier: Apache-2.0

use super::super::recover::RetainedSource;
use super::{
    storage_error, ArchiveScheduler, ArchivedPart, ColdTier, PartObjects, Stamp, MAX_PENDING,
    MAX_RECENT,
};
use crate::{l1_part_filename, SharedPoolLock, L1_FOOTER_LEN};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{Clock, ContractError, Epoch, Result, SingleScopePartMeta};
use std::path::PathBuf;

// Equal decoded metadata can belong to a reopened catalog or a different
// inode. The stamp identifies both the index allocation and the local file.
#[derive(PartialEq, Eq)]
struct Candidate {
    path: PathBuf,
    epoch: Epoch,
    stamp: Stamp,
    meta: SingleScopePartMeta,
}

impl Candidate {
    fn pin(&self) -> Result<RetainedSource<'_>> {
        let source = RetainedSource::open(&self.path)?;
        if source.at_open.len != self.stamp.len
            || source.at_open.inode != self.stamp.inode
            || !source.matches_descriptor()?
        {
            return Err(ContractError::StorageIo("cold L1 source changed".into()));
        }
        Ok(source)
    }

    fn recover<S: PartObjects>(
        &self,
        tier: &ColdTier<S>,
        source: &RetainedSource<'_>,
    ) -> Result<ArchivedPart> {
        let _fill = tier.fill.lock();
        // A previous miss may have stalled since admission. Reject replacements
        // and in-place growth before allocating the local file buffer.
        if Stamp::read(&self.path, &self.meta).map_err(storage_error)? != self.stamp
            || !source.matches_descriptor()?
        {
            return Err(ContractError::CorruptFormat("cold L1 reservation changed"));
        }
        tier.recover_locked(source, &self.meta, self.stamp.len as usize)
    }
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveScheduler<'_, S, C, L> {
    fn resume_candidate(&self, part_id: u64, through_ms: i64) -> Result<Candidate> {
        const OUTSIDE: ContractError =
            ContractError::InvalidArgument("cold resume part outside committed route or window");
        let pool = self
            .pool
            .try_lock_exclusive()
            .ok_or_else(|| ContractError::StorageIo("cold archive pool busy".into()))?;
        // Preserve this entry point's UnknownTablet error before the poison check.
        let epoch = pool.tablet_fence_state(self.tablet)?.installed_epoch;
        let mut window = self.archive_window(&pool, through_ms)?.ok_or(OUTSIDE)?;
        let meta = pool.l1_part_by_id(self.tablet, part_id)?.cloned();
        let root = pool.root().to_owned();
        drop(pool);
        let meta = meta
            .filter(|part| self.includes_part(&mut window, part))
            .ok_or(OUTSIDE)?;
        let path = root.join(l1_part_filename(part_id));
        let stamp = Stamp::read(&path, &meta).map_err(storage_error)?;
        Ok(Candidate {
            path,
            epoch,
            stamp,
            meta,
        })
    }

    /// Explicit, blocking restart probe for one retained part. Call on a background
    /// thread outside the pool lock. Uses the same committed windows as
    /// [`Self::try_schedule`] without advancing its cursor. Never queues an upload.
    ///
    /// The exclusive borrow reserves one slot and the selected file's encoded
    /// length alongside all uncollected uploads. Both catalog probes use a try-lock.
    /// The uncached GET shares [`ColdTier::recover_receipt`]'s fill slot outside
    /// the pool lock. After waiting, recheck the pinned source and enforce its
    /// admitted length before allocating the local read buffer.
    /// Errors leave the caller free to retry or schedule normally.
    ///
    /// A successful recheck refreshes one entry in the same 128-success FIFO as
    /// uploads. Ordinary scan hits do not refresh it. Eviction or scheduler restart
    /// permits a later PUT. The returned snapshot and receipt never authorize
    /// removal of the original or prove continued visibility.
    pub fn resume_part(
        &mut self,
        part_id: u64,
        through_ms: i64,
    ) -> Result<(SingleScopePartMeta, ArchivedPart)> {
        if self.pending.iter().any(|job| job.meta.part_id == part_id) {
            return Err(ContractError::InvalidArgument("cold archive part pending"));
        }
        let used = self.in_flight();
        if used.parts >= self.limit.parts.min(MAX_PENDING) {
            return Err(ContractError::InvalidArgument(
                "cold archive part budget exhausted",
            ));
        }
        let remaining = (self.limit.bytes - used.bytes).min(self.tier.max_part_bytes);
        let too_large = ContractError::InvalidArgument("cold resume exceeds available byte budget");
        if remaining < L1_FOOTER_LEN {
            return Err(too_large);
        }
        let candidate = self.resume_candidate(part_id, through_ms)?;
        if candidate.stamp.len > remaining as u64 {
            return Err(too_large);
        }
        if candidate.stamp.len < L1_FOOTER_LEN as u64 {
            return Err(ContractError::CorruptFormat("short cold L1 source"));
        }

        // A failed explicit recheck must not leave an older success masking the
        // same missing or damaged object. Keep the admitted inode pinned until
        // the final catalog check, including across the wait for the fill slot.
        self.recent.retain(|stamp| *stamp != candidate.stamp);
        let source = candidate.pin()?;
        let receipt = candidate.recover(self.tier, &source)?;
        let current = self.resume_candidate(part_id, through_ms)?;
        if current != candidate || receipt.bytes() as u64 != candidate.stamp.len {
            return Err(ContractError::StorageIo(
                "cold resume candidate changed".into(),
            ));
        }
        drop(source);

        if self.recent.len() == MAX_RECENT {
            self.recent.pop_front();
        }
        self.recent.push_back(candidate.stamp);
        Ok((candidate.meta, receipt))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{encode_l1_part_bytes, L1PartBuildParams};
    use hourwing_tablet_contract::{
        OriginSeq, SampleValue, ScopeId, SeriesId, SlotId, TabletId, TabletSeq, TimedSample,
    };
    use std::sync::mpsc;
    use std::time::Duration;
    use std::{fs, io, thread};

    struct NoObjectAccess;

    impl PartObjects for NoObjectAccess {
        fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
            panic!("unexpected PUT during recovery")
        }

        fn get(&self, _: &ArchivedPart, _: &mut [u8]) -> io::Result<()> {
            panic!("changed reservation reached GET")
        }
    }

    fn same_catalog_files() -> (Vec<u8>, Vec<u8>, SingleScopePartMeta) {
        let params = L1PartBuildParams {
            part_id: 1,
            tablet_id: TabletId(1),
            scope_id: ScopeId(7),
            level: 1,
            hash_shard: (0, 0),
            zstd_level: 1,
        };
        let epoch = Epoch(1);
        let series_id = SeriesId::encode(SlotId(1), 1).unwrap();
        let mut samples: Vec<_> = (1..=128)
            .map(|seq| TimedSample {
                series_id,
                timestamp_ms: seq as i64,
                start_timestamp_ms: 0,
                value: SampleValue::Float(0.0),
                origin: OriginSeq::new(epoch, TabletSeq(seq), 0),
            })
            .collect();
        let (small, meta) = encode_l1_part_bytes(params, samples.clone()).unwrap();
        for row in &mut samples {
            row.value = SampleValue::Float(1.0 / row.timestamp_ms as f64);
        }
        let (large, other) = encode_l1_part_bytes(params, samples).unwrap();
        assert_eq!(meta, other);
        assert!(small.len() < large.len());
        (small, large, meta)
    }

    #[test]
    fn growth_while_waiting_for_fill_is_rejected_before_the_source_read() {
        let store = tempfile::tempdir().unwrap();
        let (small, large, meta) = same_catalog_files();
        let tier = ColdTier::start(NoObjectAccess, large.len(), 0).unwrap();
        for replace in [true, false] {
            let path = store.path().join(l1_part_filename(meta.part_id));
            fs::write(&path, &small).unwrap();
            let candidate = Candidate {
                stamp: Stamp::read(&path, &meta).unwrap(),
                path,
                epoch: Epoch(1),
                meta: meta.clone(),
            };
            let fill = tier.fill.lock();
            let (admitted, ready) = mpsc::channel();
            thread::scope(|scope| {
                let job = scope.spawn(|| {
                    let source = candidate.pin().unwrap();
                    admitted.send(source.at_open.len).unwrap();
                    candidate.recover(&tier, &source)
                });
                // The descriptor is pinned and the slot stays unavailable
                // until after the larger, equally valid L1 file is in place.
                let len = ready.recv_timeout(Duration::from_secs(10)).unwrap();
                assert_eq!(len, small.len() as u64);
                if replace {
                    let next = candidate.path.with_extension("next");
                    fs::write(&next, &large).unwrap();
                    fs::rename(next, &candidate.path).unwrap();
                } else {
                    fs::write(&candidate.path, &large).unwrap();
                }
                drop(fill);
                assert_eq!(
                    job.join().unwrap(),
                    Err(ContractError::CorruptFormat("cold L1 reservation changed"))
                );
            });
        }
    }

    #[test]
    fn growth_after_the_last_stamp_check_is_capped_before_allocation() {
        let store = tempfile::tempdir().unwrap();
        let (small, large, meta) = same_catalog_files();
        let path = store.path().join(l1_part_filename(meta.part_id));
        fs::write(&path, &small).unwrap();
        let tier = ColdTier::start(NoObjectAccess, large.len(), 0).unwrap();
        let _fill = tier.fill.lock();
        let source = RetainedSource::open(&path).unwrap();
        // Enter the shared read step immediately after growing the same inode.
        // Only verified_source's pre-allocation limit can reject it this early.
        fs::write(&path, &large).unwrap();
        assert_eq!(
            tier.recover_locked(&source, &meta, small.len()),
            Err(ContractError::InvalidArgument(
                "cold part exceeds byte limit"
            ))
        );
    }
}
