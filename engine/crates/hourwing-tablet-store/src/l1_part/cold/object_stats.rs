// SPDX-License-Identifier: Apache-2.0

use super::{buffer, download, get_verified, ArchivedPart, ColdTier, LoadFetchError, PartObjects};
use parking_lot::Mutex;
use std::io;
use std::sync::Arc;

/// Calls at the [`PartObjects`] boundary. An attempt is visible while the
/// request is in flight. Its outcome is recorded only after the call and any
/// GET body verification finish.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColdObjectRequests {
    /// Includes retries. Excludes local preflight, reservation and allocation failures.
    pub attempts: u64,
    /// Conditional PUTs returning Ok, or GETs passing length and digest checks.
    pub successes: u64,
    /// Errors other than [`io::ErrorKind::InvalidData`].
    pub io_failures: u64,
    /// InvalidData from the backend or a failed GET body check.
    pub verify_failures: u64,
}

/// One tier's cumulative, saturating archive and recovery counters. Byte
/// counts describe client bodies, not network traffic, billing or new storage.
/// Calls made internally by a backend are outside this boundary. Ordinary
/// [`ColdTier::open`] reads belong exclusively to [`ColdTier::cache_stats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColdObjectStats {
    /// Verified archive jobs, once per receipt produced, even if the receiver left.
    pub archive_receipts: u64,
    /// Receipts passing the tier's final local source recheck. A scheduler may
    /// still reject a changed catalog after this point.
    pub recovery_receipts: u64,
    /// Conditional PUT calls. Success may mean the object already existed.
    pub archive_puts: ColdObjectRequests,
    /// Sum of input lengths for all conditional PUT attempts, including retries.
    pub put_request_bytes: u64,
    /// Input lengths for PUTs that returned Ok, including duplicate keys.
    pub acknowledged_put_bytes: u64,
    /// Uncached readbacks after acknowledged conditional PUTs.
    pub archive_gets: ColdObjectRequests,
    /// Readback bytes passing length and digest verification.
    pub archive_verified_bytes: u64,
    /// Uncached receipt recovery GETs, including scheduler resume.
    pub recovery_gets: ColdObjectRequests,
    /// Verified object bytes, even if a later local source recheck fails.
    pub recovery_verified_bytes: u64,
}

impl<S: PartObjects> ColdTier<S> {
    /// Enable object statistics on any tier without changing cache or body
    /// budget settings. Only jobs submitted after opt-in are counted. Calling
    /// this again preserves existing counters.
    #[must_use]
    pub fn with_object_stats(mut self) -> Self {
        self.object_stats.0.get_or_insert_with(Arc::default);
        self
    }

    /// A consistent snapshot, or None unless [`Self::with_object_stats`] was
    /// used. Takes only the counter mutex, never held across object I/O.
    pub fn object_stats(&self) -> Option<ColdObjectStats> {
        self.object_stats.0.as_ref().map(|stats| *stats.lock())
    }
}

#[derive(Clone, Default)]
pub(super) struct ObjectStatsTracker(Option<Arc<Mutex<ColdObjectStats>>>);

#[derive(Clone, Copy)]
pub(super) enum GetPurpose {
    Archive,
    Recovery,
}

impl ColdObjectRequests {
    fn begin(&mut self) {
        self.attempts = self.attempts.saturating_add(1);
    }

    fn finish(&mut self, result: &io::Result<()>) {
        let count = match result {
            Ok(()) => &mut self.successes,
            Err(e) if e.kind() == io::ErrorKind::InvalidData => &mut self.verify_failures,
            Err(_) => &mut self.io_failures,
        };
        *count = count.saturating_add(1);
    }
}

impl ColdObjectStats {
    fn get_counters(&mut self, purpose: GetPurpose) -> (&mut ColdObjectRequests, &mut u64) {
        match purpose {
            GetPurpose::Archive => (&mut self.archive_gets, &mut self.archive_verified_bytes),
            GetPurpose::Recovery => (&mut self.recovery_gets, &mut self.recovery_verified_bytes),
        }
    }
}

impl ObjectStatsTracker {
    pub(super) fn put_if_absent(
        &self,
        objects: &impl PartObjects,
        part: &ArchivedPart,
        bytes: &[u8],
    ) -> io::Result<()> {
        let len = bytes.len() as u64;
        if let Some(stats) = &self.0 {
            let mut stats = stats.lock();
            stats.archive_puts.begin();
            stats.put_request_bytes = stats.put_request_bytes.saturating_add(len);
        }
        let result = objects.put_if_absent(part, bytes);
        if let Some(stats) = &self.0 {
            let mut stats = stats.lock();
            stats.archive_puts.finish(&result);
            if result.is_ok() {
                stats.acknowledged_put_bytes = stats.acknowledged_put_bytes.saturating_add(len);
            }
        }
        result
    }

    pub(super) fn download(
        &self,
        objects: &impl PartObjects,
        part: &ArchivedPart,
        purpose: GetPurpose,
    ) -> io::Result<Vec<u8>> {
        let Some(stats) = &self.0 else {
            return download(objects, part);
        };
        let mut bytes = buffer(part.bytes())?;
        stats.lock().get_counters(purpose).0.begin();
        let result = get_verified(objects, part, &mut bytes).map_err(LoadFetchError::into_io);
        {
            let mut stats = stats.lock();
            let (requests, verified) = stats.get_counters(purpose);
            requests.finish(&result);
            if result.is_ok() {
                *verified = verified.saturating_add(bytes.len() as u64);
            }
        }
        result.map(|()| bytes)
    }

    pub(super) fn archive_receipt(&self) {
        if let Some(stats) = &self.0 {
            let mut stats = stats.lock();
            stats.archive_receipts = stats.archive_receipts.saturating_add(1);
        }
    }

    pub(super) fn recovery_receipt(&self) {
        if let Some(stats) = &self.0 {
            let mut stats = stats.lock();
            stats.recovery_receipts = stats.recovery_receipts.saturating_add(1);
        }
    }
}
