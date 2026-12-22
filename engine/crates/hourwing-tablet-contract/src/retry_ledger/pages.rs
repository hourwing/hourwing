// SPDX-License-Identifier: Apache-2.0
//! Anonymous scratch-file paging for cold [`RetryLedger`] segments.
//!
//! Preserves exact D6/M6 10-minute TTL semantics, `RETRY_LEDGER_ENTRY_BYTES`
//! logical accounting, duplicate SHA-256 verification, and chronological
//! eviction while keeping resident RAM bounded when sustained writes push
//! thousands of unexpired receipts into the 10-minute window.
//!
//! Layout per segment inside a shared anonymous [`PageFile`]:
//! - `[chrono_offset .. chrono_offset + count * PACKED_ENTRY_BYTES)`:
//!   packed 92-byte entries in strict ascending `(expires_at, insert_seq, key)` order.
//! - `[index_offset .. index_offset + count * INDEX_ENTRY_BYTES)`:
//!   `(key_hash: u64, chrono_idx: u32)` pairs sorted ascending by `key_hash`.
//!
//! All reads use positional [`PageFile::copy_at`] behind a ~2 B/entry Bloom
//! filter, avoiding `mmap` fault storms and OS `RssFile` growth.

use super::*;
use crate::ids::TabletId;
use crate::series::FingerprintFilter;
use hashbrown::HashSet;
use hourwing_faultfs::{PageFile, PageWriter};
use std::hash::BuildHasher;
use std::io;

pub(super) const PACKED_ENTRY_BYTES: usize = 92;
const INDEX_ENTRY_BYTES: usize = 12;
const READ_BUF_ENTRIES: usize = 44; // 44 * 92 = 4048 bytes (~4 KiB stack buffer)
const MIN_FILTER_BYTES: usize = 64;
const MAX_SEGMENT_FILTER_BYTES: usize = 64 << 10;

fn encode_packed(key: IndexKey, entry: &IndexedEntry) -> [u8; PACKED_ENTRY_BYTES] {
    let mut buf = [0u8; PACKED_ENTRY_BYTES];
    buf[0..4].copy_from_slice(&key.scope.0.to_le_bytes());
    buf[4..20].copy_from_slice(&key.batch);
    buf[20..52].copy_from_slice(&entry.payload_sha256);
    buf[52..60].copy_from_slice(&entry.receipt.epoch.0.to_le_bytes());
    buf[60..68].copy_from_slice(&entry.receipt.tablet_seq.0.to_le_bytes());
    buf[68..76].copy_from_slice(&entry.recorded_at.0.to_le_bytes());
    buf[76..84].copy_from_slice(&entry.expires_at.0.to_le_bytes());
    buf[84..92].copy_from_slice(&entry.insert_seq.to_le_bytes());
    buf
}

fn decode_packed(buf: &[u8]) -> (IndexKey, IndexedEntry) {
    let scope = ScopeId(u32::from_le_bytes(
        buf[0..4].try_into().expect("scope_id bytes"),
    ));
    let mut batch = [0u8; 16];
    batch.copy_from_slice(&buf[4..20]);
    let mut payload_sha256 = [0u8; 32];
    payload_sha256.copy_from_slice(&buf[20..52]);
    let epoch = Epoch(u64::from_le_bytes(
        buf[52..60].try_into().expect("epoch bytes"),
    ));
    let tablet_seq = TabletSeq(u64::from_le_bytes(
        buf[60..68].try_into().expect("tablet_seq bytes"),
    ));
    let recorded_at = MonoMillis(u64::from_le_bytes(
        buf[68..76].try_into().expect("recorded_at bytes"),
    ));
    let expires_at = MonoMillis(u64::from_le_bytes(
        buf[76..84].try_into().expect("expires_at bytes"),
    ));
    let insert_seq = u64::from_le_bytes(buf[84..92].try_into().expect("insert_seq bytes"));
    let key = IndexKey { scope, batch };
    let entry = IndexedEntry {
        expires_at,
        insert_seq,
        payload_sha256,
        receipt: SubBatchReceipt { epoch, tablet_seq },
        recorded_at,
    };
    (key, entry)
}

#[derive(Clone, Debug)]
pub(super) struct PagedSegment {
    file: PageFile,
    chrono_offset: usize,
    index_offset: usize,
    count: usize,
    head: usize,
    front_key: ExpiryKey,
    max_expires_at: MonoMillis,
    filter: FingerprintFilter,
    hasher: foldhash::fast::RandomState,
}

impl PagedSegment {
    #[inline]
    pub(super) fn remaining(&self) -> usize {
        self.count.saturating_sub(self.head)
    }

    #[inline]
    pub(super) fn max_expires_at(&self) -> MonoMillis {
        self.max_expires_at
    }

    #[inline]
    pub(super) fn front_key(&self) -> ExpiryKey {
        self.front_key
    }

    fn read_entry(&self, idx: usize) -> (IndexKey, IndexedEntry) {
        let mut buf = [0u8; PACKED_ENTRY_BYTES];
        self.file
            .copy_at(self.chrono_offset + idx * PACKED_ENTRY_BYTES, &mut buf);
        decode_packed(&buf)
    }

    fn read_index_slot(&self, idx: usize) -> (u64, u32) {
        let mut buf = [0u8; INDEX_ENTRY_BYTES];
        self.file
            .copy_at(self.index_offset + idx * INDEX_ENTRY_BYTES, &mut buf);
        let hash = u64::from_le_bytes(buf[0..8].try_into().expect("index hash bytes"));
        let chrono_idx = u32::from_le_bytes(buf[8..12].try_into().expect("chrono idx bytes"));
        (hash, chrono_idx)
    }

    pub(super) fn get(
        &self,
        key: &IndexKey,
        deleted: &HashSet<(IndexKey, u64)>,
    ) -> Option<IndexedEntry> {
        if self.head >= self.count {
            return None;
        }
        let target = self.hasher.hash_one(key);
        if !self.filter.may_contain(target) {
            return None;
        }
        let (mut lo, mut hi) = (0usize, self.count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (h, _) = self.read_index_slot(mid);
            if h < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        while lo < self.count {
            let (h, chrono_idx) = self.read_index_slot(lo);
            if h != target {
                break;
            }
            if (chrono_idx as usize) >= self.head {
                let (k, entry) = self.read_entry(chrono_idx as usize);
                if k == *key && !deleted.contains(&(k, entry.insert_seq)) {
                    return Some(entry);
                }
            }
            lo += 1;
        }
        None
    }

    pub(super) fn has_exact(&self, key: &IndexKey, seq: u64) -> bool {
        if self.head >= self.count {
            return false;
        }
        let target = self.hasher.hash_one(key);
        if !self.filter.may_contain(target) {
            return false;
        }
        let (mut lo, mut hi) = (0usize, self.count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (h, _) = self.read_index_slot(mid);
            if h < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        while lo < self.count {
            let (h, chrono_idx) = self.read_index_slot(lo);
            if h != target {
                break;
            }
            if (chrono_idx as usize) >= self.head {
                let (k, entry) = self.read_entry(chrono_idx as usize);
                if k == *key && entry.insert_seq == seq {
                    return true;
                }
            }
            lo += 1;
        }
        false
    }

    /// Advance `head` past any tombstones in `deleted` (removing them as passed).
    /// Returns `true` if at least one live entry remains.
    pub(super) fn skip_deleted_front(&mut self, deleted: &mut HashSet<(IndexKey, u64)>) -> bool {
        if deleted.is_empty() {
            return self.head < self.count;
        }
        while self.head < self.count {
            let (_, seq, key) = self.front_key;
            if !deleted.remove(&(key, seq)) {
                return true;
            }
            self.head += 1;
            if self.head < self.count {
                let (k, e) = self.read_entry(self.head);
                self.front_key = (e.expires_at, e.insert_seq, k);
            }
        }
        false
    }

    pub(super) fn peek_first_live(&self, deleted: &HashSet<(IndexKey, u64)>) -> Option<ExpiryKey> {
        if self.head >= self.count {
            return None;
        }
        if deleted.is_empty() {
            return Some(self.front_key);
        }
        let (_, seq, key) = self.front_key;
        if !deleted.contains(&(key, seq)) {
            return Some(self.front_key);
        }
        for idx in (self.head + 1)..self.count {
            let (k, e) = self.read_entry(idx);
            if !deleted.contains(&(k, e.insert_seq)) {
                return Some((e.expires_at, e.insert_seq, k));
            }
        }
        None
    }

    pub(super) fn pop_first_live(
        &mut self,
        deleted: &mut HashSet<(IndexKey, u64)>,
    ) -> Option<ExpiryKey> {
        if !self.skip_deleted_front(deleted) {
            return None;
        }
        let item = self.front_key;
        self.head += 1;
        if self.head < self.count {
            let (k, e) = self.read_entry(self.head);
            self.front_key = (e.expires_at, e.insert_seq, k);
        }
        Some(item)
    }

    /// Find the first index in `head..count` whose `ExpiryKey > cursor`.
    fn first_idx_after(&self, cursor: ExpiryKey) -> usize {
        if self.head >= self.count {
            return self.count;
        }
        if self.front_key > cursor {
            return self.head;
        }
        let (mut lo, mut hi) = (self.head, self.count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (k, e) = self.read_entry(mid);
            let key = (e.expires_at, e.insert_seq, k);
            if key <= cursor {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }
}

pub(super) struct PagedChainIter<'a> {
    segments: &'a VecDeque<PagedSegment>,
    deleted: &'a HashSet<(IndexKey, u64)>,
    seg_idx: usize,
    entry_idx: usize,
    cursor: Option<ExpiryKey>,
    buf: [u8; READ_BUF_ENTRIES * PACKED_ENTRY_BYTES],
    buf_base: usize,
    buf_len: usize,
}

impl<'a> PagedChainIter<'a> {
    pub(super) fn new(
        segments: &'a VecDeque<PagedSegment>,
        deleted: &'a HashSet<(IndexKey, u64)>,
        cursor: Option<ExpiryKey>,
    ) -> Self {
        let mut iter = Self {
            segments,
            deleted,
            seg_idx: 0,
            entry_idx: 0,
            cursor,
            buf: [0u8; READ_BUF_ENTRIES * PACKED_ENTRY_BYTES],
            buf_base: 0,
            buf_len: 0,
        };
        iter.position_segment();
        iter
    }

    fn position_segment(&mut self) {
        self.buf_base = 0;
        self.buf_len = 0;
        while let Some(seg) = self.segments.get(self.seg_idx) {
            let start = match self.cursor {
                Some(c) => seg.first_idx_after(c),
                None => seg.head,
            };
            if start < seg.count {
                self.entry_idx = start;
                return;
            }
            self.seg_idx += 1;
        }
    }
}

impl Iterator for PagedChainIter<'_> {
    type Item = (ExpiryKey, IndexedEntry);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let seg = self.segments.get(self.seg_idx)?;
            if self.entry_idx >= seg.count {
                self.seg_idx += 1;
                self.position_segment();
                continue;
            }
            if self.entry_idx < self.buf_base || self.entry_idx >= self.buf_base + self.buf_len {
                let take = (seg.count - self.entry_idx).min(READ_BUF_ENTRIES);
                let byte_off = seg.chrono_offset + self.entry_idx * PACKED_ENTRY_BYTES;
                seg.file
                    .copy_at(byte_off, &mut self.buf[..take * PACKED_ENTRY_BYTES]);
                self.buf_base = self.entry_idx;
                self.buf_len = take;
            }
            let pos = (self.entry_idx - self.buf_base) * PACKED_ENTRY_BYTES;
            let (key, entry) = decode_packed(&self.buf[pos..pos + PACKED_ENTRY_BYTES]);
            self.entry_idx += 1;
            if self.deleted.contains(&(key, entry.insert_seq)) {
                continue;
            }
            let ek = (entry.expires_at, entry.insert_seq, key);
            if self.cursor.is_some_and(|c| ek <= c) {
                continue;
            }
            return Some((ek, entry));
        }
    }
}

/// Captured immutable snapshot of a tablet's `RetryLedgerBase` ready to spill
/// its cold prefix into an anonymous scratch `PageFile` outside all pool locks.
pub struct RetryLedgerPagePlan {
    base_snapshot: Arc<RetryLedgerBase>,
    seal_count: usize,
}

impl RetryLedgerPagePlan {
    pub fn seal_count(&self) -> usize {
        self.seal_count
    }
}

/// Prepared replacement base ready for O(1) swap under the pool lock.
pub struct PreparedRetrySegment {
    pub(super) base_snapshot: Arc<RetryLedgerBase>,
    pub(super) new_base: Arc<RetryLedgerBase>,
    pub(super) sealed_entries: usize,
}

impl PreparedRetrySegment {
    pub fn sealed_entries(&self) -> usize {
        self.sealed_entries
    }
}

/// Batches cold retry-ledger segments from multiple tablets into one shared
/// anonymous `PageFile` per maintenance step.
#[derive(Default)]
pub struct RetryLedgerPageBatch {
    plans: Vec<(TabletId, RetryLedgerPagePlan)>,
}

impl RetryLedgerPageBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, tablet: TabletId, plan: RetryLedgerPagePlan) {
        self.plans.push((tablet, plan));
    }

    pub fn is_empty(&self) -> bool {
        self.plans.is_empty()
    }

    pub fn total_entries(&self) -> usize {
        self.plans.iter().map(|(_, p)| p.seal_count).sum()
    }

    /// Encode all planned cold prefixes into one shared `PageFile` off-lock.
    pub fn seal(self, mut writer: PageWriter) -> io::Result<Vec<(TabletId, PreparedRetrySegment)>> {
        if self.plans.is_empty() {
            return Ok(Vec::new());
        }
        if writer.position() != 0 {
            return Err(io::Error::other(
                "retry ledger pages require an empty scratch file",
            ));
        }
        let total_entries = self.total_entries();
        let expected = total_entries.saturating_mul(PACKED_ENTRY_BYTES + INDEX_ENTRY_BYTES);
        writer.preflight(expected)?;

        struct PendingMeta {
            tablet: TabletId,
            plan: RetryLedgerPagePlan,
            chrono_offset: usize,
            index_offset: usize,
            count: usize,
            front_key: ExpiryKey,
            max_expires_at: MonoMillis,
            filter: FingerprintFilter,
            hasher: foldhash::fast::RandomState,
        }

        let mut metas = Vec::with_capacity(self.plans.len());
        let mut buf = Vec::with_capacity(32 << 10);
        let mut index_pairs: Vec<(u64, u32)> = Vec::new();

        for (tablet, plan) in self.plans {
            let base = &plan.base_snapshot;
            let ordered = &base.chronological.ordered;
            let count = plan.seal_count.min(ordered.len());
            if count == 0 {
                continue;
            }
            let hasher = foldhash::fast::RandomState::default();
            // ~2 bytes/entry (~16 bits/entry -> <0.05% Bloom FP rate) bounded per segment.
            let filter_bytes =
                ((count * 2).clamp(MIN_FILTER_BYTES, MAX_SEGMENT_FILTER_BYTES) / 8) * 8;
            let mut filter = FingerprintFilter::new(count, filter_bytes);
            let chrono_offset = writer.position();
            let mut front_key = None;
            let mut max_expires_at = MonoMillis(0);
            let mut actual_count = 0usize;
            index_pairs.clear();
            index_pairs.reserve(count);
            {
                let mut mark = filter.inserter();
                for &ek in ordered.iter().take(count) {
                    let (exp, seq, key) = ek;
                    let Some(entry) = base.by_key.get(&key) else {
                        continue;
                    };
                    if entry.insert_seq != seq {
                        continue;
                    }
                    if front_key.is_none() {
                        front_key = Some(ek);
                    }
                    if exp > max_expires_at {
                        max_expires_at = exp;
                    }
                    let packed = encode_packed(key, entry);
                    buf.extend_from_slice(&packed);
                    if buf.len() >= 32 << 10 {
                        writer.append(&buf)?;
                        buf.clear();
                    }
                    let h = hasher.hash_one(key);
                    mark(h);
                    index_pairs.push((h, actual_count as u32));
                    actual_count += 1;
                }
            }
            if !buf.is_empty() {
                writer.append(&buf)?;
                buf.clear();
            }
            let Some(front_key) = front_key else {
                continue;
            };
            index_pairs.sort_unstable_by_key(|&(h, _)| h);
            let index_offset = writer.position();
            for &(h, idx) in &index_pairs {
                buf.extend_from_slice(&h.to_le_bytes());
                buf.extend_from_slice(&idx.to_le_bytes());
                if buf.len() >= 32 << 10 {
                    writer.append(&buf)?;
                    buf.clear();
                }
            }
            if !buf.is_empty() {
                writer.append(&buf)?;
                buf.clear();
            }
            metas.push(PendingMeta {
                tablet,
                plan,
                chrono_offset,
                index_offset,
                count: actual_count,
                front_key,
                max_expires_at,
                filter,
                hasher,
            });
        }
        drop(buf);
        drop(index_pairs);
        if metas.is_empty() {
            return Ok(Vec::new());
        }
        let file = writer.seal_with_kind(hourwing_faultfs::PageKind::Retry)?;
        let mut ready = Vec::with_capacity(metas.len());
        for meta in metas {
            let old_base = &meta.plan.base_snapshot;
            let skip = meta
                .plan
                .seal_count
                .min(old_base.chronological.ordered.len());
            let remaining = old_base.chronological.ordered.len() - skip;
            let mut new_chronological = ExpiryOrder::default();
            new_chronological.reserve(remaining);
            let mut new_by_key = HashMap::with_capacity(remaining);
            for &ek in old_base.chronological.ordered.iter().skip(skip) {
                let (_, seq, key) = ek;
                if let Some(&entry) = old_base.by_key.get(&key) {
                    if entry.insert_seq == seq {
                        new_chronological.insert(ek);
                        new_by_key.insert(key, entry);
                    }
                }
            }
            let mut new_paged = old_base.paged.clone();
            new_paged.push_back(PagedSegment {
                file: file.clone(),
                chrono_offset: meta.chrono_offset,
                index_offset: meta.index_offset,
                count: meta.count,
                head: 0,
                front_key: meta.front_key,
                max_expires_at: meta.max_expires_at,
                filter: meta.filter,
                hasher: meta.hasher,
            });
            let new_base = Arc::new(RetryLedgerBase {
                chronological: new_chronological,
                by_key: new_by_key,
                paged: new_paged,
                paged_live_len: old_base.paged_live_len + meta.count,
                deleted_in_paged: old_base.deleted_in_paged.clone(),
            });
            ready.push((
                meta.tablet,
                PreparedRetrySegment {
                    base_snapshot: meta.plan.base_snapshot,
                    new_base,
                    sealed_entries: meta.count,
                },
            ));
        }
        Ok(ready)
    }
}

impl RetryLedger {
    /// Plan spilling the cold chronological prefix of `self.base` when hot
    /// resident entries reach at least `min_hot`, leaving `keep_hot` newest
    /// entries in RAM. Returns `None` when no spill is needed or safe.
    pub fn page_plan(&self, min_hot: usize, keep_hot: usize) -> Option<RetryLedgerPagePlan> {
        if !self.added_by_key.is_empty()
            || !self.removed_base.is_empty()
            || self.base_min_cursor.is_some()
        {
            return None;
        }
        if !self.base.chronological.unordered.is_empty() {
            return None;
        }
        let hot_len = self.base.chronological.ordered.len();
        if hot_len < min_hot || hot_len <= keep_hot {
            return None;
        }
        // Only spill when `ordered` is chronologically clean with respect to
        // existing paged segments (i.e. hot front >= last paged max_expires_at).
        if let (Some(last_paged), Some(&(hot_first_exp, _, _))) = (
            self.base.paged.back(),
            self.base.chronological.ordered.front(),
        ) {
            if hot_first_exp < last_paged.max_expires_at() {
                return None;
            }
        }
        let seal_count = hot_len - keep_hot;
        if seal_count == 0 {
            return None;
        }
        Some(RetryLedgerPagePlan {
            base_snapshot: Arc::clone(&self.base),
            seal_count,
        })
    }

    /// Install a prepared paged segment in O(1) if `self.base` has not been
    /// replaced or cursor-advanced since planning. Concurrent overlay mutations
    /// remain valid and are immediately flushed if `self.base` is now unique.
    pub fn install_paged(&mut self, prepared: &PreparedRetrySegment) -> bool {
        if self.base_min_cursor.is_some() || !Arc::ptr_eq(&self.base, &prepared.base_snapshot) {
            return false;
        }
        self.base = Arc::clone(&prepared.new_base);
        self.flush_if_unique();
        true
    }

    /// Number of currently live entries backed by anonymous scratch pages.
    #[inline]
    pub fn paged_entries(&self) -> usize {
        self.base.paged_live_len
    }
}
