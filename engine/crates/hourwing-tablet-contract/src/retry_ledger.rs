// SPDX-License-Identifier: Apache-2.0
//! Bounded idempotency ledger (`RetryLedger`) with TTL window, chronological/byte dual eviction,
//! and clock-skew-safe relative `age_ms` snapshot export/import (Contract Item 5, D6, M6, DEF-4).

use crate::error::{ContractError, PayloadDigestMismatchError, Result};
use crate::fence::LineageHistory;
use crate::ids::{Epoch, ReadWatermark, ScopeId, SubBatchId, TabletSeq};
use hashbrown::{HashMap, HashSet};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;
use std::sync::Arc;

mod pages;
pub use pages::{PreparedRetrySegment, RetryLedgerPageBatch, RetryLedgerPagePlan};

/// Default retry ledger validity window: 10 minutes (`600,000 ms`, D6 / M6).
pub const DEFAULT_RETRY_LEDGER_TTL_MS: u64 = 600_000;
/// Default maximum active entries per tablet retry ledger.
pub const DEFAULT_RETRY_LEDGER_MAX_ENTRIES: usize = 65_536;
/// Default maximum memory/snapshot byte budget per tablet retry ledger (`8 MiB`).
pub const DEFAULT_RETRY_LEDGER_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Deterministic accounted byte footprint of one [`RetryLedgerEntry`] (`80` bytes).
pub const RETRY_LEDGER_ENTRY_BYTES: usize = 80;

/// A primary can owe at most one write group on a tablet. Retain that
/// much local evidence independently of client TTL or quota eviction.
/// Never export these receipts as client idempotency entries.
pub const REPLICA_REPLAY_WINDOW: usize = 32;

/// Monotonic clock instant in nanoseconds (never derived from `std::time::SystemTime` or uninjected `Instant::now`).
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
pub struct MonoInstant(pub u64);

impl MonoInstant {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_nanos(ns: u64) -> Self {
        Self(ns)
    }

    #[inline]
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms.saturating_mul(1_000_000))
    }

    #[inline]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    #[inline]
    pub const fn to_millis(self) -> MonoMillis {
        MonoMillis(self.0 / 1_000_000)
    }

    #[inline]
    pub const fn saturating_add_ns(self, delta_ns: u64) -> Self {
        Self(self.0.saturating_add(delta_ns))
    }
}

/// Monotonic timestamp in milliseconds used by [`RetryLedger`] TTL accounting.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MonoMillis(pub u64);

impl MonoMillis {
    #[inline]
    pub const fn saturating_sub(self, earlier: Self) -> u64 {
        self.0.saturating_sub(earlier.0)
    }
}

/// Composite key `(scope_id, sub_batch_id)` isolating tenant/product retry namespaces.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetryLedgerKey {
    pub scope_id: ScopeId,
    pub sub_batch_id: SubBatchId,
}

impl RetryLedgerKey {
    #[inline]
    pub const fn new(scope_id: ScopeId, sub_batch_id: SubBatchId) -> Self {
        Self {
            scope_id,
            sub_batch_id,
        }
    }
}

/// Durable receipt returned for an acknowledged tablet sub-batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubBatchReceipt {
    pub epoch: Epoch,
    pub tablet_seq: TabletSeq,
}

/// Configuration for [`RetryLedger`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryLedgerConfig {
    /// Active validity window `[recorded_at, recorded_at + ttl_ms)`.
    pub ttl_ms: u64,
    /// Hard upper bound on live entries before oldest-first eviction.
    pub max_entries: usize,
    /// Hard upper bound on accounted bytes (`len * RETRY_LEDGER_ENTRY_BYTES`) before oldest-first eviction.
    pub max_bytes: usize,
}

impl Default for RetryLedgerConfig {
    fn default() -> Self {
        Self {
            ttl_ms: DEFAULT_RETRY_LEDGER_TTL_MS,
            max_entries: DEFAULT_RETRY_LEDGER_MAX_ENTRIES,
            max_bytes: DEFAULT_RETRY_LEDGER_MAX_BYTES,
        }
    }
}

impl RetryLedgerConfig {
    pub fn validate(self) -> Result<()> {
        if self.ttl_ms == 0 {
            return Err(ContractError::InvalidArgument(
                "retry_ledger ttl_ms must be >= 1",
            ));
        }
        if self.max_entries == 0 {
            return Err(ContractError::InvalidArgument(
                "retry_ledger max_entries must be >= 1",
            ));
        }
        if self.max_bytes < RETRY_LEDGER_ENTRY_BYTES {
            return Err(ContractError::InvalidArgument(
                "retry_ledger max_bytes must fit at least one entry",
            ));
        }
        Ok(())
    }
}

/// Outcome of probing [`RetryLedger::check`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LedgerLookup {
    /// Key is not present in the active window (never seen, or evicted by TTL/capacity); execute as a normal write.
    Fresh,
    /// Key is active with an identical `payload_sha256`; return the original receipt without advancing `tablet_seq`.
    DuplicateHit(SubBatchReceipt),
}

/// Node-local ledger entry (for local checkpoint inspection). Cross-node snapshots MUST use [`ExportedRetryLedgerEntry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryLedgerEntry {
    pub key: RetryLedgerKey,
    pub payload_sha256: [u8; 32],
    pub receipt: SubBatchReceipt,
    pub recorded_at: MonoMillis,
}

/// Clock-independent cross-node snapshot entry carrying relative `age_ms` instead of raw `MonoMillis` (DEF-4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExportedRetryLedgerEntry {
    pub key: RetryLedgerKey,
    pub payload_sha256: [u8; 32],
    pub receipt: SubBatchReceipt,
    /// Elapsed age `source_now_ms - recorded_at_ms` (`< ttl_ms`) at export time.
    pub age_ms: u64,
}

// Avoid u128 alignment padding in the two resident indexes. Big-endian
// bytes preserve the public key's numeric order, including expiry ties.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct IndexKey {
    scope: ScopeId,
    batch: [u8; 16],
}

impl From<RetryLedgerKey> for IndexKey {
    fn from(key: RetryLedgerKey) -> Self {
        Self {
            scope: key.scope_id,
            batch: key.sub_batch_id.0.to_be_bytes(),
        }
    }
}

impl From<IndexKey> for RetryLedgerKey {
    fn from(key: IndexKey) -> Self {
        Self::new(key.scope, SubBatchId(u128::from_be_bytes(key.batch)))
    }
}

type ExpiryKey = (MonoMillis, u64, IndexKey);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct IndexedEntry {
    /// Exact local monotonic expiration timestamp `recorded_at + ttl_ms` (or `target_now + (ttl_ms - age_ms)`).
    /// Ordering by `expires_at` preserves exact chronological age even when `target_now < age_ms` on a freshly booted peer!
    expires_at: MonoMillis,
    insert_seq: u64,
    payload_sha256: [u8; 32],
    receipt: SubBatchReceipt,
    recorded_at: MonoMillis,
}

impl IndexedEntry {
    fn with_key(&self, key: IndexKey) -> RetryLedgerEntry {
        RetryLedgerEntry {
            key: key.into(),
            payload_sha256: self.payload_sha256,
            receipt: self.receipt,
            recorded_at: self.recorded_at,
        }
    }
}

/// Chronological expiry index optimized for monotonic foreground writes (`VecDeque` push_back /
/// pop_front in O(1)) while keeping a `BTreeSet` fallback for rare out-of-order backfill/imports.
#[derive(Clone, Debug, Default)]
struct ExpiryOrder {
    ordered: VecDeque<ExpiryKey>,
    unordered: BTreeSet<ExpiryKey>,
}

impl ExpiryOrder {
    #[cfg(test)]
    #[inline]
    fn is_empty(&self) -> bool {
        self.ordered.is_empty() && self.unordered.is_empty()
    }

    #[inline]
    fn reserve(&mut self, additional: usize) {
        self.ordered.reserve(additional);
    }

    #[inline]
    fn insert(&mut self, item: ExpiryKey) {
        match self.ordered.back() {
            None => self.ordered.push_back(item),
            Some(&last) if last < item => self.ordered.push_back(item),
            Some(&last) if last == item => {}
            Some(_) => {
                self.unordered.insert(item);
            }
        }
    }

    #[inline]
    fn first(&self) -> Option<&ExpiryKey> {
        match (self.ordered.front(), self.unordered.first()) {
            (Some(a), Some(b)) => Some(if a <= b { a } else { b }),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    #[inline]
    fn pop_first(&mut self) -> Option<ExpiryKey> {
        match (
            self.ordered.front().copied(),
            self.unordered.first().copied(),
        ) {
            (Some(a), Some(b)) => {
                if a < b {
                    self.ordered.pop_front()
                } else if b < a {
                    self.unordered.pop_first()
                } else {
                    self.ordered.pop_front();
                    self.unordered.pop_first()
                }
            }
            (Some(_), None) => self.ordered.pop_front(),
            (None, Some(_)) => self.unordered.pop_first(),
            (None, None) => None,
        }
    }

    fn remove(&mut self, item: &ExpiryKey) {
        if !self.unordered.is_empty() && self.unordered.remove(item) {
            return;
        }
        if let Ok(idx) = self.ordered.binary_search(item) {
            self.ordered.remove(idx);
        }
    }

    fn iter_after(&self, cursor: Option<ExpiryKey>) -> ExpiryOrderIter<'_> {
        let start = match cursor {
            Some(c) => self.ordered.partition_point(|x| *x <= c),
            None => 0,
        };
        let ordered = self.ordered.range(start..).peekable();
        let unordered = match cursor {
            Some(c) => self
                .unordered
                .range((Bound::Excluded(c), Bound::Unbounded))
                .peekable(),
            None => self.unordered.range(..).peekable(),
        };
        ExpiryOrderIter { ordered, unordered }
    }

    fn drain_all(self) -> impl Iterator<Item = ExpiryKey> {
        self.ordered.into_iter().chain(self.unordered)
    }
}

struct ExpiryOrderIter<'a> {
    ordered: std::iter::Peekable<std::collections::vec_deque::Iter<'a, ExpiryKey>>,
    unordered: std::iter::Peekable<std::collections::btree_set::Range<'a, ExpiryKey>>,
}

impl<'a> Iterator for ExpiryOrderIter<'a> {
    type Item = &'a ExpiryKey;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match (self.ordered.peek(), self.unordered.peek()) {
            (Some(&a), Some(&b)) => {
                if a <= b {
                    if a == b {
                        self.unordered.next();
                    }
                    self.ordered.next()
                } else {
                    self.unordered.next()
                }
            }
            (Some(_), None) => self.ordered.next(),
            (None, Some(_)) => self.unordered.next(),
            (None, None) => None,
        }
    }
}

/// Bounded chronological + TTL idempotency ledger for one tablet replica.
///
#[derive(Clone, Debug, Default)]
struct RetryLedgerBase {
    chronological: ExpiryOrder,
    by_key: HashMap<IndexKey, IndexedEntry>,
    paged: VecDeque<pages::PagedSegment>,
    paged_live_len: usize,
    deleted_in_paged: HashSet<(IndexKey, u64)>,
}

impl RetryLedgerBase {
    #[inline]
    fn live_len(&self) -> usize {
        self.by_key.len() + self.paged_live_len
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.live_len() == 0
    }

    fn get_paged(&self, key: &IndexKey) -> Option<IndexedEntry> {
        for seg in self.paged.iter().rev() {
            if let Some(entry) = seg.get(key, &self.deleted_in_paged) {
                return Some(entry);
            }
        }
        None
    }

    #[inline]
    fn get(&self, key: &IndexKey) -> Option<IndexedEntry> {
        if let Some(&entry) = self.by_key.get(key) {
            return Some(entry);
        }
        if self.paged.is_empty() {
            return None;
        }
        self.get_paged(key)
    }

    #[inline]
    fn contains_key(&self, key: &IndexKey) -> bool {
        self.by_key.contains_key(key) || (!self.paged.is_empty() && self.get_paged(key).is_some())
    }

    fn delete_key(&mut self, key: IndexKey, exp: MonoMillis, seq: u64) -> bool {
        if self
            .by_key
            .get(&key)
            .is_some_and(|cur| cur.insert_seq == seq)
        {
            self.by_key.remove(&key);
            self.chronological.remove(&(exp, seq, key));
            return true;
        }
        if !self.paged.is_empty()
            && self.paged.iter().rev().any(|s| s.has_exact(&key, seq))
            && self.deleted_in_paged.insert((key, seq))
        {
            self.paged_live_len = self.paged_live_len.saturating_sub(1);
            return true;
        }
        false
    }

    fn peek_first_paged(&self) -> Option<ExpiryKey> {
        for seg in &self.paged {
            if let Some(ek) = seg.peek_first_live(&self.deleted_in_paged) {
                return Some(ek);
            }
        }
        None
    }

    fn peek_first(&self) -> Option<ExpiryKey> {
        let hot = self.chronological.first().copied();
        if self.paged.is_empty() {
            return hot;
        }
        let paged = self.peek_first_paged();
        match (paged, hot) {
            (Some(p), Some(h)) => Some(if p <= h { p } else { h }),
            (Some(p), None) => Some(p),
            (None, Some(h)) => Some(h),
            (None, None) => None,
        }
    }

    fn evict_expired_paged_segments(&mut self, now: MonoMillis) -> usize {
        if self.paged.is_empty() || !self.deleted_in_paged.is_empty() {
            return 0;
        }
        let mut evicted = 0usize;
        while self
            .paged
            .front()
            .is_some_and(|seg| now >= seg.max_expires_at())
        {
            let seg = self.paged.pop_front().expect("checked front segment");
            let count = seg.remaining();
            self.paged_live_len = self.paged_live_len.saturating_sub(count);
            evicted += count;
        }
        evicted
    }

    fn pop_first(&mut self) -> Option<ExpiryKey> {
        loop {
            while let Some(seg) = self.paged.front_mut() {
                if seg.skip_deleted_front(&mut self.deleted_in_paged) {
                    break;
                }
                self.paged.pop_front();
            }
            let paged_front = self.paged.front().map(|s| s.front_key());
            let hot_front = self.chronological.first().copied();
            let take_paged = match (paged_front, hot_front) {
                (Some(p), Some(h)) => p <= h,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => return None,
            };
            if take_paged {
                let seg = self.paged.front_mut().expect("checked front segment");
                let item = seg.pop_first_live(&mut self.deleted_in_paged);
                if seg.remaining() == 0 {
                    self.paged.pop_front();
                }
                if let Some(item) = item {
                    self.paged_live_len = self.paged_live_len.saturating_sub(1);
                    return Some(item);
                }
            } else if let Some(item) = self.chronological.pop_first() {
                let (_, seq, key) = item;
                if let Some(cur) = self.by_key.get(&key) {
                    if cur.insert_seq == seq {
                        self.by_key.remove(&key);
                        return Some(item);
                    }
                }
            } else {
                return None;
            }
        }
    }

    fn iter_after(&self, cursor: Option<ExpiryKey>) -> BaseChronoIter<'_> {
        BaseChronoIter {
            paged: pages::PagedChainIter::new(&self.paged, &self.deleted_in_paged, cursor)
                .peekable(),
            hot: self.chronological.iter_after(cursor).peekable(),
            by_key: &self.by_key,
        }
    }
}

struct BaseChronoIter<'a> {
    paged: std::iter::Peekable<pages::PagedChainIter<'a>>,
    hot: std::iter::Peekable<ExpiryOrderIter<'a>>,
    by_key: &'a HashMap<IndexKey, IndexedEntry>,
}

impl BaseChronoIter<'_> {
    fn next_hot(&mut self) -> Option<(ExpiryKey, IndexedEntry)> {
        for &item in self.hot.by_ref() {
            let (_, seq, key) = item;
            let Some(&cur) = self.by_key.get(&key) else {
                continue;
            };
            if cur.insert_seq == seq {
                return Some((item, cur));
            }
        }
        None
    }

    fn peek_hot(&mut self) -> Option<ExpiryKey> {
        while let Some(&&item) = self.hot.peek() {
            let (_, seq, key) = item;
            if self
                .by_key
                .get(&key)
                .is_some_and(|cur| cur.insert_seq == seq)
            {
                return Some(item);
            }
            self.hot.next();
        }
        None
    }
}

impl Iterator for BaseChronoIter<'_> {
    type Item = (ExpiryKey, IndexedEntry);

    fn next(&mut self) -> Option<Self::Item> {
        let p = self.paged.peek().map(|&(ek, _)| ek);
        let h = self.peek_hot();
        match (p, h) {
            (Some(pe), Some(he)) if pe <= he => self.paged.next(),
            (Some(_), Some(_)) => self.next_hot(),
            (Some(_), None) => self.paged.next(),
            (None, Some(_)) => self.next_hot(),
            (None, None) => None,
        }
    }
}

/// Orders entries by `(expires_at, insert_seq, key)` so
/// out-of-order historical backfill entries installed after newer foreground writes are always evicted
/// strictly oldest-first by both TTL and capacity (DEF-4).
///
/// Uses an `Arc<RetryLedgerBase>` plus a small copy-on-write overlay for staged clones so WAL staging
/// never clones the full index while avoiding third-party `unsafe` persistent collections.
#[derive(Clone, Debug)]
pub struct RetryLedger {
    config: RetryLedgerConfig,
    next_insert_seq: u64,
    base: Arc<RetryLedgerBase>,
    added_chronological: ExpiryOrder,
    added_by_key: HashMap<IndexKey, IndexedEntry>,
    removed_base: BTreeMap<IndexKey, (MonoMillis, u64)>,
    base_min_cursor: Option<ExpiryKey>,
    min_expires_at: Option<MonoMillis>,
    live_len: usize,
    local_replications: VecDeque<RetryLedgerEntry>,
}

impl RetryLedger {
    pub fn new(config: RetryLedgerConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            next_insert_seq: 1,
            base: Arc::new(RetryLedgerBase::default()),
            added_chronological: ExpiryOrder::default(),
            added_by_key: HashMap::new(),
            removed_base: BTreeMap::new(),
            base_min_cursor: None,
            min_expires_at: None,
            live_len: 0,
            local_replications: VecDeque::new(),
        })
    }

    #[inline]
    pub const fn config(&self) -> RetryLedgerConfig {
        self.config
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.live_len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.live_len == 0
    }

    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.live_len * RETRY_LEDGER_ENTRY_BYTES
    }

    /// Node-local checkpoint evidence. Portable imports do not populate
    /// this queue. Rejoining a truncated lineage discards its tail.
    pub fn local_replications(&self) -> impl ExactSizeIterator<Item = &RetryLedgerEntry> {
        self.local_replications.iter()
    }

    /// Discard evidence when a logical import replaces the entire local
    /// lineage. The imported client retry history has a separate lifetime.
    pub fn clear_local_replications(&mut self) {
        self.local_replications.clear();
    }

    /// Record the next validated, locally replicated WAL position. A primary
    /// can reuse an expired client key before this replica's later delivery
    /// time expires. In that case the client index must follow the new
    /// position both on append and on WAL recovery. Retain both local proofs.
    /// Portable imports and duplicate lookups never use this path.
    pub fn install_replication(&mut self, entry: RetryLedgerEntry, now: MonoMillis) -> Result<()> {
        self.check_replication_order(&entry)?;
        self.install_wal_write(entry, now)?;
        self.push_replication(entry);
        Ok(())
    }

    /// Called only after checking the local data record against the durable
    /// sequence. A restarted clock can make a previous client generation
    /// from a checkpoint appear live during WAL recovery.
    pub fn install_wal_write(&mut self, entry: RetryLedgerEntry, now: MonoMillis) -> Result<()> {
        self.retire_earlier_generation(entry.key, entry.payload_sha256, entry.receipt);
        self.install_entries(&[entry], now)
    }

    // Replaying the same position must not refresh its TTL. A conflicting
    // digest must still be checked by the ordinary insert path.
    fn retire_earlier_generation(
        &mut self,
        key: RetryLedgerKey,
        digest: [u8; 32],
        receipt: SubBatchReceipt,
    ) {
        let key = IndexKey::from(key);
        if let Some(prior) = self.get_live(&key) {
            if prior.payload_sha256 == digest
                && prior.receipt.tablet_seq < receipt.tablet_seq
                && prior.receipt.epoch <= receipt.epoch
            {
                self.remove_live_key(key, prior.expires_at, prior.insert_seq);
            }
        }
    }

    /// Add only after validating a local SecondaryReplicate WAL record or
    /// restoring its corresponding local manifest. A prior lineage may never
    /// authorize an acknowledgement at a reused sequence.
    pub fn remember_replication(&mut self, entry: RetryLedgerEntry) -> Result<()> {
        self.check_replication_order(&entry)?;
        self.push_replication(entry);
        Ok(())
    }

    fn check_replication_order(&self, entry: &RetryLedgerEntry) -> Result<()> {
        if entry.receipt.tablet_seq == TabletSeq::ZERO
            || !entry.receipt.epoch.is_nonzero()
            || self
                .local_replications
                .back()
                .is_some_and(|prior| prior.receipt.tablet_seq >= entry.receipt.tablet_seq)
        {
            return Err(ContractError::CorruptFormat(
                "unordered local replication receipts",
            ));
        }
        Ok(())
    }

    fn push_replication(&mut self, entry: RetryLedgerEntry) {
        if self.local_replications.len() == REPLICA_REPLAY_WINDOW {
            self.local_replications.pop_front();
        }
        self.local_replications.push_back(entry);
    }

    /// For an authenticated replay of an already committed local frame,
    /// the sequence and key must both match. The caller still verifies
    /// epoch, local lineage, sample origins and definitions.
    pub fn replication_receipt(
        &self,
        seq: TabletSeq,
        key: RetryLedgerKey,
        digest: &[u8; 32],
    ) -> Result<Option<SubBatchReceipt>> {
        let Some(entry) = self
            .local_replications
            .iter()
            .rev()
            .find(|item| item.receipt.tablet_seq == seq)
        else {
            return Ok(None);
        };
        if entry.key != key {
            return Err(ContractError::CorruptFormat(
                "replicated sequence has another batch key",
            ));
        }
        if &entry.payload_sha256 != digest {
            return Err(ContractError::PayloadDigestMismatch(Box::new(
                PayloadDigestMismatchError {
                    scope_id: key.scope_id,
                    sub_batch_id: key.sub_batch_id,
                    expected_sha256: entry.payload_sha256,
                    actual_sha256: *digest,
                },
            )));
        }
        Ok(Some(entry.receipt))
    }

    /// Merges any staged overlay mutations back into `base` in place once no other clone shares `base`.
    pub fn flush_if_unique(&mut self) {
        if self.added_by_key.is_empty() && self.removed_base.is_empty() {
            self.base_min_cursor = None;
            return;
        }
        if let Some(base) = Arc::get_mut(&mut self.base) {
            if !self.removed_base.is_empty() {
                for (key, (exp, seq)) in std::mem::take(&mut self.removed_base) {
                    base.delete_key(key, exp, seq);
                }
            }
            if !self.added_by_key.is_empty() {
                for (key, entry) in std::mem::take(&mut self.added_by_key) {
                    base.by_key.insert(key, entry);
                }
                for item in std::mem::take(&mut self.added_chronological).drain_all() {
                    base.chronological.insert(item);
                }
            }
            self.base_min_cursor = None;
            self.live_len = base.live_len();
        }
    }

    #[inline]
    fn get_live(&self, key: &IndexKey) -> Option<IndexedEntry> {
        if self.added_by_key.is_empty() && self.removed_base.is_empty() {
            return self.base.get(key);
        }
        if let Some(&entry) = self.added_by_key.get(key) {
            return Some(entry);
        }
        if self.removed_base.contains_key(key) {
            return None;
        }
        self.base.get(key)
    }

    fn peek_base_min(&self) -> Option<ExpiryKey> {
        if self.removed_base.is_empty() && self.base_min_cursor.is_none() {
            return self.base.peek_first();
        }
        for (item, _) in self.base.iter_after(self.base_min_cursor) {
            let (_, seq, key) = item;
            if let Some(&(_, rem_seq)) = self.removed_base.get(&key) {
                if rem_seq == seq {
                    continue;
                }
            }
            return Some(item);
        }
        None
    }

    fn peek_min_live(&self) -> Option<ExpiryKey> {
        let base_min = self.peek_base_min();
        let added_min = self.added_chronological.first().copied();
        match (base_min, added_min) {
            (Some(b), Some(a)) => Some(if b <= a { b } else { a }),
            (Some(b), None) => Some(b),
            (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }

    fn pop_min_live(&mut self) -> Option<ExpiryKey> {
        self.flush_if_unique();
        if self.added_by_key.is_empty() && self.removed_base.is_empty() {
            if let Some(base) = Arc::get_mut(&mut self.base) {
                let item = base.pop_first();
                self.live_len = base.live_len();
                return item;
            }
        }

        let base_min = self.peek_base_min();
        let added_min = self.added_chronological.first().copied();
        let take_added = match (base_min, added_min) {
            (Some(b), Some(a)) => a < b,
            (None, Some(_)) => true,
            _ => false,
        };
        if take_added {
            while let Some(item) = self.added_chronological.pop_first() {
                let (_, seq, key) = item;
                if let Some(cur) = self.added_by_key.get(&key) {
                    if cur.insert_seq == seq {
                        self.added_by_key.remove(&key);
                        self.live_len = self.live_len.saturating_sub(1);
                        return Some(item);
                    }
                }
            }
            return None;
        }
        if let Some(item) = base_min {
            let (exp, seq, key) = item;
            self.base_min_cursor = Some(item);
            if self.removed_base.insert(key, (exp, seq)).is_none() {
                self.live_len = self.live_len.saturating_sub(1);
            }
            return Some(item);
        }
        None
    }

    fn remove_live_key(&mut self, key: IndexKey, exp: MonoMillis, seq: u64) {
        self.flush_if_unique();
        if self.added_by_key.is_empty() && self.removed_base.is_empty() {
            if let Some(base) = Arc::get_mut(&mut self.base) {
                if base.delete_key(key, exp, seq) {
                    self.live_len = base.live_len();
                }
                return;
            }
        }
        if self.added_by_key.remove(&key).is_some() {
            self.added_chronological.remove(&(exp, seq, key));
            self.live_len = self.live_len.saturating_sub(1);
        } else if self.base.contains_key(&key)
            && self.removed_base.insert(key, (exp, seq)).is_none()
        {
            self.live_len = self.live_len.saturating_sub(1);
        }
    }

    /// Purges all entries whose TTL window has elapsed (`now >= expires_at`) in strict chronological order.
    pub fn evict_expired(&mut self, now: MonoMillis) -> usize {
        if self.min_expires_at.is_none_or(|min_exp| now < min_exp) {
            return 0;
        }
        let mut evicted = 0usize;
        self.flush_if_unique();
        if self.added_by_key.is_empty() && self.removed_base.is_empty() {
            if let Some(base) = Arc::get_mut(&mut self.base) {
                evicted += base.evict_expired_paged_segments(now);
                self.live_len = base.live_len();
            }
        }
        while let Some((expires_at, _, _)) = self.peek_min_live() {
            if expires_at > now {
                self.min_expires_at = Some(expires_at);
                return evicted;
            }
            if self.pop_min_live().is_some() {
                evicted += 1;
            } else {
                break;
            }
        }
        self.min_expires_at = self.peek_min_live().map(|(exp, _, _)| exp);
        evicted
    }

    /// Idle maintenance only. Each turn removes at most `limit` index pairs,
    /// including deletions staged while a snapshot held the base. Never flush
    /// an entire overlay or create new tombstones under the pool lock.
    pub fn trim_expired_if_unique(&mut self, now: MonoMillis, limit: usize) {
        if self.is_empty() && self.removed_base.is_empty() {
            return;
        }
        let Some(base) = Arc::get_mut(&mut self.base) else {
            return;
        };
        for _ in 0..limit {
            // A deleted base key may already have a replacement in the overlay.
            // Its deletion was counted in live_len when originally staged.
            if let Some((key, (exp, seq))) = self.removed_base.pop_first() {
                base.delete_key(key, exp, seq);
                if self.removed_base.is_empty() {
                    self.removed_base = BTreeMap::new();
                    self.base_min_cursor = None;
                }
                if base.is_empty() && base.deleted_in_paged.is_empty() {
                    *base = RetryLedgerBase::default();
                }
                continue;
            }

            let base_front = base.peek_first();
            let added_front = self.added_chronological.first().copied();
            let take_base = match (base_front, added_front) {
                (Some(b), Some(a)) => b <= a,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            if take_base {
                let Some((expires_at, _, _)) = base_front else {
                    break;
                };
                if expires_at > now {
                    break;
                }
                if base.pop_first().is_some() {
                    self.live_len = self.live_len.saturating_sub(1);
                }
                if base.is_empty() && base.deleted_in_paged.is_empty() {
                    *base = RetryLedgerBase::default();
                }
            } else {
                let Some((expires_at, _, key)) = added_front else {
                    break;
                };
                if expires_at > now {
                    break;
                }
                self.added_chronological.pop_first();
                self.added_by_key.remove(&key);
                self.live_len = self.live_len.saturating_sub(1);
                if self.added_by_key.is_empty() {
                    self.added_chronological = ExpiryOrder::default();
                    self.added_by_key = HashMap::new();
                }
            }
            if self.live_len == 0 {
                self.min_expires_at = None;
            }
        }
    }

    /// Returns true if inserting `extra` entries cannot trigger capacity or byte eviction.
    #[inline]
    pub fn has_headroom_for(&self, extra: usize) -> bool {
        let projected = self.live_len.saturating_add(extra);
        projected < self.config.max_entries
            && projected.saturating_mul(RETRY_LEDGER_ENTRY_BYTES) <= self.config.max_bytes
    }

    /// Read-only duplicate check that treats entries with `now >= expires_at` as fresh
    /// without mutating or cloning the ledger.
    pub fn check_readonly(
        &self,
        key: RetryLedgerKey,
        payload_sha256: &[u8; 32],
        now: MonoMillis,
    ) -> Result<LedgerLookup> {
        let compact = IndexKey::from(key);
        let Some(indexed) = self.get_live(&compact) else {
            return Ok(LedgerLookup::Fresh);
        };
        if now >= indexed.expires_at {
            return Ok(LedgerLookup::Fresh);
        }
        if &indexed.payload_sha256 == payload_sha256 {
            Ok(LedgerLookup::DuplicateHit(indexed.receipt))
        } else {
            Err(ContractError::PayloadDigestMismatch(Box::new(
                PayloadDigestMismatchError {
                    scope_id: key.scope_id,
                    sub_batch_id: key.sub_batch_id,
                    expected_sha256: indexed.payload_sha256,
                    actual_sha256: *payload_sha256,
                },
            )))
        }
    }

    /// Checks whether `key` is already committed within the active window at `now`.
    ///
    /// Evicts all expired entries BEFORE comparing `payload_sha256` so an expired entry re-sent
    /// with a repacked digest returns [`LedgerLookup::Fresh`] rather than `PayloadDigestMismatch` (DEF-4).
    pub fn check(
        &mut self,
        key: RetryLedgerKey,
        payload_sha256: &[u8; 32],
        now: MonoMillis,
    ) -> Result<LedgerLookup> {
        self.evict_expired(now);
        let compact = IndexKey::from(key);
        let Some(indexed) = self.get_live(&compact) else {
            return Ok(LedgerLookup::Fresh);
        };
        if now >= indexed.expires_at {
            self.remove_live_key(compact, indexed.expires_at, indexed.insert_seq);
            return Ok(LedgerLookup::Fresh);
        }
        if &indexed.payload_sha256 == payload_sha256 {
            Ok(LedgerLookup::DuplicateHit(indexed.receipt))
        } else {
            Err(ContractError::PayloadDigestMismatch(Box::new(
                PayloadDigestMismatchError {
                    scope_id: key.scope_id,
                    sub_batch_id: key.sub_batch_id,
                    expected_sha256: indexed.payload_sha256,
                    actual_sha256: *payload_sha256,
                },
            )))
        }
    }

    fn insert_with_expiry(
        &mut self,
        key: RetryLedgerKey,
        payload_sha256: [u8; 32],
        receipt: SubBatchReceipt,
        recorded_at: MonoMillis,
        expires_at: MonoMillis,
        evict_now: MonoMillis,
    ) -> Result<()> {
        self.evict_expired(evict_now);
        if evict_now >= expires_at {
            return Ok(());
        }

        let compact = IndexKey::from(key);
        // Fast path: unique base with empty overlay and headroom uses one hash probe instead of two.
        if self.added_by_key.is_empty()
            && self.removed_base.is_empty()
            && self.live_len < self.config.max_entries
            && self.used_bytes() + RETRY_LEDGER_ENTRY_BYTES <= self.config.max_bytes
        {
            if let Some(base) = Arc::get_mut(&mut self.base) {
                if !base.paged.is_empty() {
                    if let Some(existing) = base.get_paged(&compact) {
                        if existing.payload_sha256 != payload_sha256 {
                            return Err(ContractError::PayloadDigestMismatch(Box::new(
                                PayloadDigestMismatchError {
                                    scope_id: key.scope_id,
                                    sub_batch_id: key.sub_batch_id,
                                    expected_sha256: existing.payload_sha256,
                                    actual_sha256: payload_sha256,
                                },
                            )));
                        }
                        return Ok(());
                    }
                }
                if base.by_key.is_empty() {
                    let initial = 256
                        .min(self.config.max_entries)
                        .min(self.config.max_bytes / RETRY_LEDGER_ENTRY_BYTES.max(1));
                    if initial > 0 {
                        base.by_key.reserve(initial);
                        base.chronological.reserve(initial);
                    }
                }
                match base.by_key.entry(compact) {
                    hashbrown::hash_map::Entry::Occupied(existing) => {
                        if existing.get().payload_sha256 != payload_sha256 {
                            return Err(ContractError::PayloadDigestMismatch(Box::new(
                                PayloadDigestMismatchError {
                                    scope_id: key.scope_id,
                                    sub_batch_id: key.sub_batch_id,
                                    expected_sha256: existing.get().payload_sha256,
                                    actual_sha256: payload_sha256,
                                },
                            )));
                        }
                        return Ok(());
                    }
                    hashbrown::hash_map::Entry::Vacant(vacant) => {
                        let seq = self.next_insert_seq;
                        self.next_insert_seq = self.next_insert_seq.saturating_add(1);
                        let indexed = IndexedEntry {
                            expires_at,
                            insert_seq: seq,
                            payload_sha256,
                            receipt,
                            recorded_at,
                        };
                        self.min_expires_at = if self.live_len == 0 {
                            Some(expires_at)
                        } else {
                            Some(
                                self.min_expires_at
                                    .map_or(expires_at, |min_exp| min_exp.min(expires_at)),
                            )
                        };
                        base.chronological.insert((expires_at, seq, compact));
                        vacant.insert(indexed);
                        self.live_len = base.live_len();
                        return Ok(());
                    }
                }
            }
        }

        if let Some(existing) = self.get_live(&compact) {
            if existing.payload_sha256 != payload_sha256 {
                return Err(ContractError::PayloadDigestMismatch(Box::new(
                    PayloadDigestMismatchError {
                        scope_id: key.scope_id,
                        sub_batch_id: key.sub_batch_id,
                        expected_sha256: existing.payload_sha256,
                        actual_sha256: payload_sha256,
                    },
                )));
            }
            return Ok(());
        }

        while self.live_len >= self.config.max_entries
            || self.used_bytes() + RETRY_LEDGER_ENTRY_BYTES > self.config.max_bytes
        {
            if self.pop_min_live().is_none() {
                break;
            }
        }

        let seq = self.next_insert_seq;
        self.next_insert_seq = self.next_insert_seq.saturating_add(1);
        let key = compact;
        let indexed = IndexedEntry {
            expires_at,
            insert_seq: seq,
            payload_sha256,
            receipt,
            recorded_at,
        };
        self.flush_if_unique();
        self.min_expires_at = if self.live_len == 0 {
            Some(expires_at)
        } else {
            Some(
                self.min_expires_at
                    .map_or(expires_at, |min_exp| min_exp.min(expires_at)),
            )
        };
        if self.added_by_key.is_empty() && self.removed_base.is_empty() {
            if let Some(base) = Arc::get_mut(&mut self.base) {
                base.chronological.insert((expires_at, seq, key));
                base.by_key.insert(key, indexed);
                self.live_len = base.live_len();
                return Ok(());
            }
        }
        self.added_chronological.insert((expires_at, seq, key));
        self.added_by_key.insert(key, indexed);
        self.live_len += 1;
        Ok(())
    }

    /// Records a newly assigned `receipt` for `key` at `now`, evicting oldest entries on TTL or capacity limits.
    pub fn record(
        &mut self,
        key: RetryLedgerKey,
        payload_sha256: [u8; 32],
        receipt: SubBatchReceipt,
        now: MonoMillis,
    ) -> Result<()> {
        let expires_at = MonoMillis(now.0.saturating_add(self.config.ttl_ms));
        self.insert_with_expiry(key, payload_sha256, receipt, now, expires_at, now)
    }

    /// Records a batch of primary receipts for the same tablet in one fast pass when
    /// the base ledger is uniquely owned, has no staged overlay, and has headroom.
    pub fn record_primary_batch(
        &mut self,
        entries: &[(RetryLedgerKey, [u8; 32], SubBatchReceipt, MonoMillis)],
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let ttl_ms = self.config.ttl_ms;
        let count = entries.len();
        if ttl_ms > 0
            && self.added_by_key.is_empty()
            && self.removed_base.is_empty()
            && self.live_len.saturating_add(count) <= self.config.max_entries
            && self
                .live_len
                .saturating_add(count)
                .saturating_mul(RETRY_LEDGER_ENTRY_BYTES)
                <= self.config.max_bytes
            && self
                .min_expires_at
                .is_none_or(|min_exp| entries.iter().all(|e| e.3 < min_exp))
        {
            if let Some(base) = Arc::get_mut(&mut self.base) {
                if base.by_key.is_empty() {
                    let initial = 256
                        .max(count)
                        .min(self.config.max_entries)
                        .min(self.config.max_bytes / RETRY_LEDGER_ENTRY_BYTES.max(1));
                    if initial > 0 {
                        base.by_key.reserve(initial);
                        base.chronological.reserve(initial);
                    }
                }
                for &(key, payload_sha256, receipt, now) in entries {
                    let expires_at = MonoMillis(now.0.saturating_add(ttl_ms));
                    if now >= expires_at {
                        continue;
                    }
                    let compact = IndexKey::from(key);
                    if !base.paged.is_empty() {
                        if let Some(existing) = base.get_paged(&compact) {
                            if existing.payload_sha256 != payload_sha256 {
                                self.live_len = base.live_len();
                                return Err(ContractError::PayloadDigestMismatch(Box::new(
                                    PayloadDigestMismatchError {
                                        scope_id: key.scope_id,
                                        sub_batch_id: key.sub_batch_id,
                                        expected_sha256: existing.payload_sha256,
                                        actual_sha256: payload_sha256,
                                    },
                                )));
                            }
                            continue;
                        }
                    }
                    match base.by_key.entry(compact) {
                        hashbrown::hash_map::Entry::Occupied(existing) => {
                            let expected_sha256 = existing.get().payload_sha256;
                            if expected_sha256 != payload_sha256 {
                                self.live_len = base.live_len();
                                return Err(ContractError::PayloadDigestMismatch(Box::new(
                                    PayloadDigestMismatchError {
                                        scope_id: key.scope_id,
                                        sub_batch_id: key.sub_batch_id,
                                        expected_sha256,
                                        actual_sha256: payload_sha256,
                                    },
                                )));
                            }
                        }
                        hashbrown::hash_map::Entry::Vacant(vacant) => {
                            let seq = self.next_insert_seq;
                            self.next_insert_seq = self.next_insert_seq.saturating_add(1);
                            let indexed = IndexedEntry {
                                expires_at,
                                insert_seq: seq,
                                payload_sha256,
                                receipt,
                                recorded_at: now,
                            };
                            self.min_expires_at = Some(
                                self.min_expires_at
                                    .map_or(expires_at, |min_exp| min_exp.min(expires_at)),
                            );
                            base.chronological.insert((expires_at, seq, compact));
                            vacant.insert(indexed);
                        }
                    }
                }
                self.live_len = base.live_len();
                return Ok(());
            }
        }
        for &(key, payload_sha256, receipt, now) in entries {
            self.record(key, payload_sha256, receipt, now)?;
        }
        Ok(())
    }

    fn for_each_live_in_order(&self, mut visit: impl FnMut(IndexKey, &IndexedEntry)) {
        // Keep the matching receipt in the merge cursor. A snapshot needs
        // one tree lookup per live key and no second copy of the key per value.
        let mut base = self
            .base
            .iter_after(self.base_min_cursor)
            .filter(|&(item, _)| {
                let (_, seq, key) = item;
                self.removed_base
                    .get(&key)
                    .is_none_or(|&(_, removed)| removed != seq)
            })
            .peekable();
        let mut added = self
            .added_chronological
            .iter_after(None)
            .filter_map(|&item| {
                let (_, seq, key) = item;
                let value = *self.added_by_key.get(&key)?;
                (value.insert_seq == seq).then_some((item, value))
            })
            .peekable();

        loop {
            let next = match (base.peek(), added.peek()) {
                (Some((first, _)), Some((second, _))) if first > second => added.next(),
                (Some(_), _) => base.next(),
                (None, Some(_)) => added.next(),
                (None, None) => break,
            };
            let ((_, _, key), value) = next.expect("peeked ledger entry");
            visit(key, &value);
        }
    }

    /// Exports active local entries in chronological order (for local single-node inspection/recovery).
    pub fn export_entries(&self) -> Vec<RetryLedgerEntry> {
        let mut out = Vec::with_capacity(self.live_len);
        self.for_each_live_in_order(|key, indexed| out.push(indexed.with_key(key)));
        out
    }

    /// Installs local-clock entries at `now` (supports out-of-order `recorded_at <= now` properly!).
    pub fn install_entries(&mut self, entries: &[RetryLedgerEntry], now: MonoMillis) -> Result<()> {
        self.evict_expired(now);
        for item in entries {
            let age_ms = now.saturating_sub(item.recorded_at);
            if age_ms < self.config.ttl_ms {
                let remaining = self.config.ttl_ms - age_ms;
                let expires_at = MonoMillis(now.0.saturating_add(remaining));
                self.insert_with_expiry(
                    item.key,
                    item.payload_sha256,
                    item.receipt,
                    item.recorded_at,
                    expires_at,
                    now,
                )?;
            }
        }
        self.evict_expired(now);
        Ok(())
    }

    /// Visits unexpired local entries and their portable age in eviction order.
    /// An imported entry can be older than local uptime, so only its expiry
    /// preserves the remaining TTL when `recorded_at` has saturated to zero.
    pub fn for_each_unexpired_with_age(
        &self,
        source_now: MonoMillis,
        mut visit: impl FnMut(&RetryLedgerEntry, u64),
    ) {
        self.visit_unexpired(source_now, |entry, age, _| visit(entry, age));
    }

    fn visit_unexpired(
        &self,
        source_now: MonoMillis,
        mut visit: impl FnMut(&RetryLedgerEntry, u64, usize),
    ) {
        let mut count = self.live_len;
        self.for_each_live_in_order(|key, indexed| {
            if source_now >= indexed.expires_at {
                count -= 1;
                return;
            }
            let remaining_ms = indexed.expires_at.0 - source_now.0;
            let age_ms = self.config.ttl_ms.saturating_sub(remaining_ms);
            if age_ms < self.config.ttl_ms {
                visit(&indexed.with_key(key), age_ms, count);
            }
        });
    }

    /// Expired entries form a prefix, so the first survivor gives the exact
    /// allocation size without a second traversal. An expired ledger allocates nothing.
    pub fn collect_unexpired_with_age<T>(
        &self,
        source_now: MonoMillis,
        map: impl FnMut(&RetryLedgerEntry, u64) -> T,
    ) -> Vec<T> {
        self.collect_with_reserve(source_now, 0, map)
    }

    /// Reserve the space needed for the local proof suffix in the same
    /// allocation as the live client entries. Exports use no extra space.
    pub fn collect_for_checkpoint<T>(
        &self,
        now: MonoMillis,
        map: impl FnMut(&RetryLedgerEntry, u64) -> T,
    ) -> Vec<T> {
        self.collect_with_reserve(now, self.local_replications.len(), map)
    }

    fn collect_with_reserve<T>(
        &self,
        source_now: MonoMillis,
        extra: usize,
        mut map: impl FnMut(&RetryLedgerEntry, u64) -> T,
    ) -> Vec<T> {
        let mut out = Vec::new();
        self.visit_unexpired(source_now, |entry, age, count| {
            if out.is_empty() {
                out.reserve_exact(count.saturating_add(extra));
            }
            out.push(map(entry, age));
        });
        out
    }

    /// Exports active entries with clock-independent relative `age_ms` for cross-node snapshots (DEF-4).
    pub fn export_portable_entries(&self, source_now: MonoMillis) -> Vec<ExportedRetryLedgerEntry> {
        self.collect_unexpired_with_age(source_now, |entry, age_ms| ExportedRetryLedgerEntry {
            key: entry.key,
            payload_sha256: entry.payload_sha256,
            receipt: entry.receipt,
            age_ms,
        })
    }

    /// Installs cross-node portable entries onto a target node with arbitrary local `target_now` (DEF-4).
    pub fn install_portable_entries(
        &mut self,
        entries: &[ExportedRetryLedgerEntry],
        target_now: MonoMillis,
    ) -> Result<()> {
        self.merge_portable_entries(entries, target_now, false)
    }

    /// Only the primary's enrollment or an authenticated history slice may
    /// advance a client receipt to a later position in the committed prefix.
    /// Never create local replication proof when importing history.
    pub fn install_committed_entries(
        &mut self,
        entries: &[ExportedRetryLedgerEntry],
        target_now: MonoMillis,
        cut: ReadWatermark,
        lineage: &LineageHistory,
    ) -> Result<()> {
        for item in entries {
            let SubBatchReceipt { epoch, tablet_seq } = item.receipt;
            if !epoch.is_nonzero()
                || tablet_seq == TabletSeq::ZERO
                || epoch > cut.epoch
                || tablet_seq > cut.committed_seq
                || lineage
                    .epoch_of(tablet_seq)
                    .is_some_and(|known| known != epoch)
            {
                return Err(ContractError::InvalidArgument(
                    "receipt outside committed history",
                ));
            }
        }
        self.merge_portable_entries(entries, target_now, true)
    }

    fn merge_portable_entries(
        &mut self,
        entries: &[ExportedRetryLedgerEntry],
        target_now: MonoMillis,
        committed: bool,
    ) -> Result<()> {
        self.evict_expired(target_now);
        for item in entries {
            if item.age_ms >= self.config.ttl_ms {
                continue;
            }
            if committed {
                self.retire_earlier_generation(item.key, item.payload_sha256, item.receipt);
            }
            let remaining_ms = self.config.ttl_ms - item.age_ms;
            let expires_at = MonoMillis(target_now.0.saturating_add(remaining_ms));
            let target_recorded_at = MonoMillis(
                target_now
                    .0
                    .saturating_sub(item.age_ms.min(self.config.ttl_ms)),
            );
            self.insert_with_expiry(
                item.key,
                item.payload_sha256,
                item.receipt,
                target_recorded_at,
                expires_at,
                target_now,
            )?;
        }
        self.evict_expired(target_now);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(tag: u8) -> [u8; 32] {
        [tag; 32]
    }

    #[test]
    fn only_a_verified_newer_position_can_replace_a_live_client_receipt() {
        let mut lineage = LineageHistory::new();
        lineage.record_seq(Epoch(1), TabletSeq(1)).unwrap();
        lineage.record_seq(Epoch(2), TabletSeq(2)).unwrap();
        lineage.record_seq(Epoch(2), TabletSeq(3)).unwrap();
        let cut = ReadWatermark::new(Epoch(2), TabletSeq(2));
        let mut ledger = RetryLedger::new(RetryLedgerConfig::default()).unwrap();
        let key = RetryLedgerKey::new(ScopeId(2), SubBatchId(43));
        let old = ExportedRetryLedgerEntry {
            key,
            receipt: SubBatchReceipt {
                epoch: Epoch(1),
                tablet_seq: TabletSeq(1),
            },
            payload_sha256: digest(10),
            age_ms: DEFAULT_RETRY_LEDGER_TTL_MS - 500,
        };
        let next = ExportedRetryLedgerEntry {
            receipt: SubBatchReceipt {
                epoch: Epoch(2),
                tablet_seq: TabletSeq(2),
            },
            age_ms: 10_000,
            ..old
        };
        let now = MonoMillis(10);
        ledger.install_portable_entries(&[old, next], now).unwrap();
        assert_eq!(ledger.export_portable_entries(now), vec![old]);
        for (epoch, seq) in [(0, 2), (1, 2), (2, 0), (2, 3), (3, 2)] {
            let invalid = ExportedRetryLedgerEntry {
                receipt: SubBatchReceipt {
                    epoch: Epoch(epoch),
                    tablet_seq: TabletSeq(seq),
                },
                ..next
            };
            assert!(ledger
                .install_committed_entries(&[next, invalid], now, cut, &lineage)
                .is_err());
            assert_eq!(ledger.export_portable_entries(now), vec![old]);
        }
        let changed = ExportedRetryLedgerEntry {
            payload_sha256: digest(11),
            ..next
        };
        assert!(matches!(
            ledger.install_committed_entries(&[changed], now, cut, &lineage),
            Err(ContractError::PayloadDigestMismatch(_))
        ));
        let expired = ExportedRetryLedgerEntry {
            age_ms: DEFAULT_RETRY_LEDGER_TTL_MS,
            ..next
        };
        ledger
            .install_committed_entries(&[expired], now, cut, &lineage)
            .unwrap();
        assert_eq!(ledger.export_portable_entries(now), vec![old]);
        ledger
            .install_committed_entries(&[next], now, cut, &lineage)
            .unwrap();
        assert_eq!(ledger.export_portable_entries(now), vec![next]);
        let later = MonoMillis(now.0 + 1_000);
        let repeated = ExportedRetryLedgerEntry { age_ms: 0, ..next };
        ledger
            .install_committed_entries(&[old, repeated], later, cut, &lineage)
            .unwrap();
        assert_eq!(
            ledger.export_portable_entries(later),
            vec![ExportedRetryLedgerEntry {
                age_ms: 11_000,
                ..next
            }]
        );
        assert_eq!(ledger.local_replications().len(), 0);
        assert_eq!(
            ledger.check(
                key,
                &digest(10),
                MonoMillis(now.0 + DEFAULT_RETRY_LEDGER_TTL_MS - 10_000)
            ),
            Ok(LedgerLookup::Fresh)
        );
    }

    #[test]
    fn local_replication_history_is_bounded_and_never_extends_client_ttl() {
        let mut ledger = RetryLedger::new(RetryLedgerConfig::default()).unwrap();
        let key = RetryLedgerKey::new(ScopeId(2), SubBatchId(43));
        let mut entry = RetryLedgerEntry {
            key,
            receipt: SubBatchReceipt {
                epoch: Epoch(4),
                tablet_seq: TabletSeq::ZERO,
            },
            payload_sha256: digest(3),
            recorded_at: MonoMillis(2),
        };
        for sequence in 1..=REPLICA_REPLAY_WINDOW as u64 + 1 {
            entry.receipt.tablet_seq = TabletSeq(sequence);
            ledger.remember_replication(entry).unwrap();
        }
        assert!(ledger.remember_replication(entry).is_err());
        assert_eq!(ledger.local_replications().len(), REPLICA_REPLAY_WINDOW);
        assert!(ledger
            .replication_receipt(TabletSeq(1), key, &digest(3))
            .unwrap()
            .is_none());
        assert!(ledger
            .replication_receipt(TabletSeq(2), key, &digest(3))
            .unwrap()
            .is_some());
        assert!(ledger
            .replication_receipt(TabletSeq(2), key, &digest(4))
            .is_err());
        assert!(ledger.export_portable_entries(MonoMillis(10)).is_empty());
        assert_eq!(
            ledger.check(key, &digest(3), MonoMillis(10)).unwrap(),
            LedgerLookup::Fresh
        );
    }

    #[test]
    fn compact_receipts_preserve_full_keys_and_order_when_ties_span_a_snapshot() {
        use std::mem::size_of;
        assert_eq!(size_of::<IndexKey>(), 20);
        assert!(size_of::<IndexedEntry>() <= 72);
        assert!(size_of::<ExpiryKey>() <= 40);

        let mut ledger = RetryLedger::new(RetryLedgerConfig::default()).unwrap();
        ledger.next_insert_seq = u64::MAX;
        let mut expected = Vec::new();
        let mut pin = None;
        for (index, (scope, batch)) in [
            (u32::MAX, 0),
            (1, 256),
            (1, u128::MAX),
            (0, u128::MAX),
            (1, 255),
            (1, 1 << 64),
            (1, u128::from(u64::MAX)),
            (1, 0),
        ]
        .into_iter()
        .enumerate()
        {
            let key = RetryLedgerKey::new(ScopeId(scope), SubBatchId(batch));
            let receipt = SubBatchReceipt {
                epoch: Epoch(3),
                tablet_seq: TabletSeq(index as u64 + 1),
            };
            let payload_sha256 = digest(index as u8);
            let recorded_at = MonoMillis(7);
            if index == 3 {
                pin = Some(ledger.clone());
            }
            ledger
                .record(key, payload_sha256, receipt, recorded_at)
                .unwrap();
            expected.push(RetryLedgerEntry {
                key,
                payload_sha256,
                receipt,
                recorded_at,
            });
        }
        expected.sort_by_key(|entry| entry.key);
        assert_eq!(ledger.export_entries(), expected);
        assert_eq!(
            ledger.used_bytes(),
            expected.len() * RETRY_LEDGER_ENTRY_BYTES
        );
        assert_eq!(pin.as_ref().unwrap().len(), 3);
        drop(pin);
        ledger.flush_if_unique();
        assert_eq!(ledger.export_entries(), expected);
        for entry in expected {
            assert_eq!(
                ledger
                    .check(entry.key, &entry.payload_sha256, MonoMillis(8))
                    .unwrap(),
                LedgerLookup::DuplicateHit(entry.receipt)
            );
        }
    }

    #[test]
    fn retry_snapshot_preserves_saturated_expiry_and_local_timestamp() {
        let mut ledger = RetryLedger::new(RetryLedgerConfig {
            ttl_ms: 100,
            ..RetryLedgerConfig::default()
        })
        .unwrap();
        let key = RetryLedgerKey::new(ScopeId(1), SubBatchId(2));
        let receipt = SubBatchReceipt {
            epoch: Epoch(1),
            tablet_seq: TabletSeq(3),
        };
        let recorded = MonoMillis(u64::MAX - 4);
        ledger.record(key, digest(7), receipt, recorded).unwrap();
        // The saturated expiry leaves only four milliseconds at insertion.
        for (at, age) in [
            (0, Some(0_u64)),
            (recorded.0, Some(96)),
            (u64::MAX - 1, Some(99)),
            (u64::MAX, None),
        ] {
            let mut seen = Vec::new();
            ledger.for_each_unexpired_with_age(MonoMillis(at), |entry, age_ms| {
                seen.push((entry.recorded_at, age_ms));
            });
            assert_eq!(seen.as_slice(), age.map(|ms| (recorded, ms)).as_slice());
            let portable = ledger.export_portable_entries(MonoMillis(at));
            assert!(portable.iter().map(|entry| entry.age_ms).eq(age));
        }
        assert_eq!(ledger.len(), 1);
    }

    #[test]
    fn idle_retry_trim_budgets_tombstones_and_preserves_reused_keys() {
        let mut ledger = RetryLedger::new(RetryLedgerConfig {
            ttl_ms: 10,
            ..RetryLedgerConfig::default()
        })
        .unwrap();
        let key = |n: u64| RetryLedgerKey::new(ScopeId(1), SubBatchId(n.into()));
        let receipt = SubBatchReceipt {
            epoch: Epoch(1),
            tablet_seq: TabletSeq(7),
        };
        for n in 1..=3 {
            ledger
                .record(key(n), digest(1), receipt, MonoMillis(n))
                .unwrap();
        }
        let pin = ledger.clone();
        ledger
            .record(key(1), digest(2), receipt, MonoMillis(11))
            .unwrap();
        let now = MonoMillis(13);
        ledger.trim_expired_if_unique(now, 8);
        assert!(Arc::ptr_eq(&pin.base, &ledger.base));
        assert_eq!(ledger.len(), 3);
        drop(pin);

        // The first turn retires the old key(1), without folding its replacement.
        for remaining in [3, 2, 1] {
            ledger.trim_expired_if_unique(now, 1);
            assert_eq!(ledger.len(), remaining);
            assert_eq!(ledger.base.by_key.len(), remaining - 1);
            assert_eq!(ledger.added_by_key.len(), 1);
        }
        assert_eq!(
            ledger.check(key(1), &digest(2), MonoMillis(20)),
            Ok(LedgerLookup::DuplicateHit(receipt))
        );
        ledger.trim_expired_if_unique(MonoMillis(21), 1);
        assert!(ledger.is_empty());
        assert!(ledger.added_chronological.is_empty());
        assert!(ledger.removed_base.is_empty());
    }

    #[test]
    fn staged_ledger_shares_indexes_and_keeps_snapshot_order_after_eviction() {
        let mut ledger = RetryLedger::new(RetryLedgerConfig {
            ttl_ms: 10,
            max_entries: 3,
            max_bytes: 2 * RETRY_LEDGER_ENTRY_BYTES,
        })
        .unwrap();
        let first = RetryLedgerKey::new(ScopeId(2), SubBatchId(2));
        let second = RetryLedgerKey::new(ScopeId(2), SubBatchId(1));
        let new = RetryLedgerKey::new(ScopeId(2), SubBatchId(3));
        let receipt = SubBatchReceipt {
            epoch: Epoch(1),
            tablet_seq: TabletSeq(7),
        };
        // Same expiry, reversed key order: insertion order breaks the tie.
        ledger
            .record(first, digest(1), receipt, MonoMillis(100))
            .unwrap();
        ledger
            .record(second, digest(2), receipt, MonoMillis(100))
            .unwrap();
        let mut staged = ledger.clone();
        assert!(Arc::ptr_eq(&ledger.base, &staged.base));

        assert_eq!(
            staged.check(first, &digest(1), MonoMillis(101)).unwrap(),
            LedgerLookup::DuplicateHit(receipt)
        );
        assert!(Arc::ptr_eq(&ledger.base, &staged.base));

        staged
            .record(new, digest(3), receipt, MonoMillis(101))
            .unwrap();
        assert!(Arc::ptr_eq(&ledger.base, &staged.base));
        assert!(staged
            .export_entries()
            .iter()
            .map(|entry| entry.key)
            .eq([second, new]));
        assert_eq!(staged.used_bytes(), 2 * RETRY_LEDGER_ENTRY_BYTES);
        assert_eq!(staged.evict_expired(MonoMillis(110)), 1);
        assert!(staged
            .export_entries()
            .iter()
            .map(|entry| entry.key)
            .eq([new]));
        assert!(ledger
            .export_portable_entries(MonoMillis(109))
            .iter()
            .map(|entry| (entry.key, entry.age_ms))
            .eq([(first, 9), (second, 9)]));
        // Dropping original snapshot lets `staged.flush_if_unique()` merge overlay into `base` in place.
        drop(ledger);
        staged.flush_if_unique();
        assert!(staged.added_by_key.is_empty());
        assert!(staged.removed_base.is_empty());
        assert!(staged
            .export_entries()
            .iter()
            .map(|entry| entry.key)
            .eq([new]));
    }

    #[test]
    fn duplicate_within_ttl_returns_original_receipt_and_mismatched_digest_fails() {
        let mut ledger = RetryLedger::new(RetryLedgerConfig::default()).expect("ledger");
        let key = RetryLedgerKey::new(ScopeId(2), SubBatchId(1001));
        let receipt = SubBatchReceipt {
            epoch: Epoch(1),
            tablet_seq: TabletSeq(7),
        };

        assert_eq!(
            ledger.check(key, &digest(0xaa), MonoMillis(1_000)),
            Ok(LedgerLookup::Fresh)
        );
        ledger
            .record(key, digest(0xaa), receipt, MonoMillis(1_000))
            .expect("record");

        // Same digest right before 600_000ms TTL boundary -> DuplicateHit
        assert_eq!(
            ledger.check(key, &digest(0xaa), MonoMillis(600_999)),
            Ok(LedgerLookup::DuplicateHit(receipt))
        );

        // Same key with different payload digest inside window -> PayloadDigestMismatch
        assert_eq!(
            ledger.check(key, &digest(0xbb), MonoMillis(200_000)),
            Err(ContractError::PayloadDigestMismatch(Box::new(
                PayloadDigestMismatchError {
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(1001),
                    expected_sha256: digest(0xaa),
                    actual_sha256: digest(0xbb),
                }
            )))
        );

        // At 1_000 + 600_000 = 601_000ms -> expired, evicted, allowed to re-write as Fresh (LWW)
        assert_eq!(
            ledger.check(key, &digest(0xbb), MonoMillis(601_000)),
            Ok(LedgerLookup::Fresh)
        );
        assert!(ledger.is_empty());
    }

    #[test]
    fn fifo_eviction_enforces_both_max_entries_and_max_bytes_without_rejecting_new_writes() {
        let cfg = RetryLedgerConfig {
            ttl_ms: DEFAULT_RETRY_LEDGER_TTL_MS,
            max_entries: 3,
            max_bytes: 2 * RETRY_LEDGER_ENTRY_BYTES,
        };
        let mut ledger = RetryLedger::new(cfg).expect("ledger");

        let k1 = RetryLedgerKey::new(ScopeId(1), SubBatchId(1));
        let k2 = RetryLedgerKey::new(ScopeId(1), SubBatchId(2));
        let k3 = RetryLedgerKey::new(ScopeId(1), SubBatchId(3));

        ledger
            .record(
                k1,
                digest(1),
                SubBatchReceipt {
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(1),
                },
                MonoMillis(10),
            )
            .expect("k1");
        ledger
            .record(
                k2,
                digest(2),
                SubBatchReceipt {
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(2),
                },
                MonoMillis(20),
            )
            .expect("k2");
        assert_eq!(ledger.len(), 2);

        ledger
            .record(
                k3,
                digest(3),
                SubBatchReceipt {
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(3),
                },
                MonoMillis(30),
            )
            .expect("k3");
        assert_eq!(ledger.len(), 2);
        assert_eq!(
            ledger.check(k1, &digest(1), MonoMillis(40)),
            Ok(LedgerLookup::Fresh)
        );
        assert_eq!(
            ledger.check(k2, &digest(2), MonoMillis(40)),
            Ok(LedgerLookup::DuplicateHit(SubBatchReceipt {
                epoch: Epoch(1),
                tablet_seq: TabletSeq(2),
            }))
        );
        assert_eq!(
            ledger.check(k3, &digest(3), MonoMillis(40)),
            Ok(LedgerLookup::DuplicateHit(SubBatchReceipt {
                epoch: Epoch(1),
                tablet_seq: TabletSeq(3),
            }))
        );
    }

    #[test]
    fn portable_snapshot_handles_large_bidirectional_monotonic_clock_offsets() {
        // Direction A: Source clock = 5_000ms -> Target clock = 1_000_000ms (must NOT prematurely evict!)
        let mut src_a = RetryLedger::new(RetryLedgerConfig::default()).expect("src_a");
        let k_a = RetryLedgerKey::new(ScopeId(2), SubBatchId(77));
        let r_a = SubBatchReceipt {
            epoch: Epoch(1),
            tablet_seq: TabletSeq(12),
        };
        src_a
            .record(k_a, digest(0x11), r_a, MonoMillis(2_000))
            .expect("rec_a");
        let exported_a = src_a.export_portable_entries(MonoMillis(5_000));
        assert_eq!(exported_a.len(), 1);
        assert_eq!(exported_a[0].age_ms, 3_000);

        let mut dst_a = RetryLedger::new(RetryLedgerConfig::default()).expect("dst_a");
        dst_a
            .install_portable_entries(&exported_a, MonoMillis(1_000_000))
            .expect("install_a");
        // Remaining TTL is 600_000 - 3_000 = 597_000ms -> active at 1_596_999ms, expires at 1_597_000ms!
        assert_eq!(
            dst_a.check(k_a, &digest(0x11), MonoMillis(1_596_999)),
            Ok(LedgerLookup::DuplicateHit(r_a))
        );
        assert_eq!(
            dst_a.check(k_a, &digest(0x11), MonoMillis(1_597_000)),
            Ok(LedgerLookup::Fresh)
        );

        // Direction B: Source clock = 10 days (864_000_000ms) -> Target freshly booted at 10_000ms
        // (must NOT stay stuck for 10 days!)
        let ten_days_ms = 10 * 86_400_000;
        let mut src_b = RetryLedger::new(RetryLedgerConfig::default()).expect("src_b");
        let k_b = RetryLedgerKey::new(ScopeId(2), SubBatchId(88));
        let r_b = SubBatchReceipt {
            epoch: Epoch(3),
            tablet_seq: TabletSeq(99),
        };
        // Entry recorded 50_000ms before export -> remaining TTL = 550_000ms
        src_b
            .record(k_b, digest(0x22), r_b, MonoMillis(ten_days_ms - 50_000))
            .expect("rec_b");
        let exported_b = src_b.export_portable_entries(MonoMillis(ten_days_ms));
        assert_eq!(exported_b.len(), 1);
        assert_eq!(exported_b[0].age_ms, 50_000);

        let mut dst_b = RetryLedger::new(RetryLedgerConfig::default()).expect("dst_b");
        dst_b
            .install_portable_entries(&exported_b, MonoMillis(10_000))
            .expect("install_b");
        // Expires at exact 10_000 + 550_000 = 560_000ms!
        assert_eq!(
            dst_b.check(k_b, &digest(0x22), MonoMillis(559_999)),
            Ok(LedgerLookup::DuplicateHit(r_b))
        );
        assert_eq!(
            dst_b.check(k_b, &digest(0x99), MonoMillis(560_000)),
            Ok(LedgerLookup::Fresh)
        );
    }

    #[test]
    fn out_of_order_backfill_install_evicts_older_entry_first_and_returns_fresh_on_mismatched_expired_digest(
    ) {
        let mut ledger = RetryLedger::new(RetryLedgerConfig {
            ttl_ms: 600_000,
            max_entries: 2,
            max_bytes: 10 * RETRY_LEDGER_ENTRY_BYTES,
        })
        .expect("ledger");

        let k_fg = RetryLedgerKey::new(ScopeId(2), SubBatchId(200));
        let k_hist = RetryLedgerKey::new(ScopeId(2), SubBatchId(100));
        let k_third = RetryLedgerKey::new(ScopeId(2), SubBatchId(300));

        // 1) Foreground write recorded FIRST at t = 100_000ms (expires at 700_000ms)
        ledger
            .record(
                k_fg,
                digest(0xaa),
                SubBatchReceipt {
                    epoch: Epoch(2),
                    tablet_seq: TabletSeq(51),
                },
                MonoMillis(100_000),
            )
            .expect("fg");

        // 2) Historical backfill slice installed SECOND at t = 100_000ms carrying older entry from t = 50_000ms (age = 50_000ms, expires at 650_000ms)
        ledger
            .install_portable_entries(
                &[ExportedRetryLedgerEntry {
                    key: k_hist,
                    payload_sha256: digest(0xbb),
                    receipt: SubBatchReceipt {
                        epoch: Epoch(1),
                        tablet_seq: TabletSeq(10),
                    },
                    age_ms: 50_000,
                }],
                MonoMillis(100_000),
            )
            .expect("install hist");

        // 3) At t = 650_000ms, k_hist has expired while k_fg is still alive (700_000ms).
        // Re-sending k_hist with a REPACKED DIFFERENT digest MUST return Fresh, NOT PayloadDigestMismatch!
        assert_eq!(
            ledger.check(k_hist, &digest(0xff), MonoMillis(650_000)),
            Ok(LedgerLookup::Fresh)
        );
        assert_eq!(
            ledger.check(k_fg, &digest(0xaa), MonoMillis(650_000)),
            Ok(LedgerLookup::DuplicateHit(SubBatchReceipt {
                epoch: Epoch(2),
                tablet_seq: TabletSeq(51),
            }))
        );

        // 4) Re-install another older entry (age = 400_000ms at t = 650_000ms -> expires at 850_000ms? No: 650k + 200k = 850k > 700k;
        // test capacity eviction: k_older has age = 580_000ms at t = 650_000ms -> expires at 670_000ms < k_fg's 700_000ms!)
        let k_older = RetryLedgerKey::new(ScopeId(2), SubBatchId(90));
        ledger
            .install_portable_entries(
                &[ExportedRetryLedgerEntry {
                    key: k_older,
                    payload_sha256: digest(0xcc),
                    receipt: SubBatchReceipt {
                        epoch: Epoch(1),
                        tablet_seq: TabletSeq(9),
                    },
                    age_ms: 580_000,
                }],
                MonoMillis(650_000),
            )
            .expect("install k_older");
        assert_eq!(ledger.len(), 2);

        // Inserting k_third at t = 655_000ms hits max_entries=2 -> MUST evict k_older (670_000ms) rather than k_fg (700_000ms)!
        ledger
            .record(
                k_third,
                digest(0xdd),
                SubBatchReceipt {
                    epoch: Epoch(2),
                    tablet_seq: TabletSeq(52),
                },
                MonoMillis(655_000),
            )
            .expect("k_third");
        assert_eq!(
            ledger.check(k_older, &digest(0xcc), MonoMillis(655_000)),
            Ok(LedgerLookup::Fresh)
        );
        assert_eq!(
            ledger.check(k_fg, &digest(0xaa), MonoMillis(655_000)),
            Ok(LedgerLookup::DuplicateHit(SubBatchReceipt {
                epoch: Epoch(2),
                tablet_seq: TabletSeq(51),
            }))
        );
    }

    #[test]
    fn shared_overlay_eviction_reinsert_and_flush_matches_unshared_oracle() {
        let cfg = RetryLedgerConfig {
            ttl_ms: 50,
            max_entries: 16,
            max_bytes: 16 * RETRY_LEDGER_ENTRY_BYTES,
        };
        let mut shared = RetryLedger::new(cfg).expect("shared");
        let mut oracle = RetryLedger::new(cfg).expect("oracle");

        for step in 0..200u64 {
            let now = MonoMillis(1_000 + step * 5);
            let key = RetryLedgerKey::new(ScopeId(1), SubBatchId(u128::from((step % 24) + 1)));
            let d = digest((step % 251) as u8);
            let receipt = SubBatchReceipt {
                epoch: Epoch(1),
                tablet_seq: TabletSeq(step + 1),
            };

            // Keep an immutable snapshot alive on alternate steps to force overlay sharing.
            let snap = if step % 2 == 0 {
                Some(shared.clone())
            } else {
                None
            };
            let snap_before = snap.as_ref().map(|s| s.export_entries());

            let r_shared = shared.check(key, &d, now);
            let r_oracle = oracle.check(key, &d, now);
            assert_eq!(r_shared.is_ok(), r_oracle.is_ok());
            if let (Ok(LedgerLookup::Fresh), Ok(LedgerLookup::Fresh)) = (r_shared, r_oracle) {
                shared.record(key, d, receipt, now).expect("shared record");
                oracle.record(key, d, receipt, now).expect("oracle record");
            }

            if let (Some(s), Some(before)) = (&snap, &snap_before) {
                // Immutable snapshot must remain untouched while `shared` mutates its overlay.
                assert_eq!(s.export_entries(), *before);
            }
            drop(snap);
            if step % 5 == 0 {
                shared.flush_if_unique();
                assert!(shared.added_by_key.is_empty());
                assert!(shared.removed_base.is_empty());
            }

            assert_eq!(shared.len(), oracle.len());
            assert_eq!(shared.export_entries(), oracle.export_entries());
            assert_eq!(
                shared.export_portable_entries(now),
                oracle.export_portable_entries(now)
            );
        }
    }

    #[test]
    fn paged_retry_ledger_matches_unpaged_oracle_across_overlays_retires_and_expiry() {
        use hourwing_faultfs::{Fs, RealFs};

        let cfg = RetryLedgerConfig {
            ttl_ms: 10_000,
            max_entries: 4096,
            max_bytes: 4096 * RETRY_LEDGER_ENTRY_BYTES,
        };
        let mut paged = RetryLedger::new(cfg).expect("paged");
        let mut oracle = RetryLedger::new(cfg).expect("oracle");

        let spill = |ledger: &mut RetryLedger| -> bool {
            ledger.flush_if_unique();
            let Some(plan) = ledger.page_plan(128, 32) else {
                return false;
            };
            let mut batch = RetryLedgerPageBatch::new();
            batch.push(crate::ids::TabletId(1), plan);
            let writer = RealFs::default()
                .page_writer(&std::env::temp_dir())
                .unwrap()
                .unwrap();
            let ready = batch.seal(writer).unwrap();
            assert_eq!(ready.len(), 1);
            ledger.install_paged(&ready[0].1)
        };

        // 1. Insert 600 entries in batches, spilling periodically and verifying
        //    concurrent overlay writes while a spill plan is in flight.
        for i in 1..=600u64 {
            let now = MonoMillis(1_000 + i * 10);
            let key = RetryLedgerKey::new(ScopeId((i % 3) as u32 + 1), SubBatchId(u128::from(i)));
            let d = digest((i % 251) as u8);
            let receipt = SubBatchReceipt {
                epoch: Epoch(1),
                tablet_seq: TabletSeq(i),
            };
            if i == 300 {
                // Capture plan off-lock, perform concurrent overlay write, then install!
                paged.flush_if_unique();
                let plan = paged.page_plan(128, 32).expect("plan at 300");
                let mut batch = RetryLedgerPageBatch::new();
                batch.push(crate::ids::TabletId(1), plan);
                let writer = RealFs::default()
                    .page_writer(&std::env::temp_dir())
                    .unwrap()
                    .unwrap();
                let ready = batch.seal(writer).unwrap();
                // Concurrent write while plan held base_snapshot:
                paged.record(key, d, receipt, now).unwrap();
                oracle.record(key, d, receipt, now).unwrap();
                assert!(paged.install_paged(&ready[0].1));
            } else {
                paged.record(key, d, receipt, now).unwrap();
                oracle.record(key, d, receipt, now).unwrap();
                if matches!(i, 160 | 480 | 600) {
                    assert!(spill(&mut paged));
                }
            }
        }
        assert!(paged.paged_entries() >= 400);
        assert_eq!(paged.len(), oracle.len());
        assert_eq!(paged.used_bytes(), oracle.used_bytes());
        assert_eq!(paged.export_entries(), oracle.export_entries());

        // 2. Verify DuplicateHit, PayloadDigestMismatch, and Fresh inside paged & hot.
        let check_now = MonoMillis(7_500);
        for probe in [1u64, 50, 200, 300, 450, 600] {
            let key = RetryLedgerKey::new(
                ScopeId((probe % 3) as u32 + 1),
                SubBatchId(u128::from(probe)),
            );
            let d = digest((probe % 251) as u8);
            let bad = digest(((probe + 1) % 251) as u8);
            assert_eq!(
                paged.check(key, &d, check_now).unwrap(),
                oracle.check(key, &d, check_now).unwrap()
            );
            assert!(matches!(
                paged.check(key, &bad, check_now),
                Err(ContractError::PayloadDigestMismatch(_))
            ));
            assert!(matches!(
                oracle.check(key, &bad, check_now),
                Err(ContractError::PayloadDigestMismatch(_))
            ));
        }
        let fresh_key = RetryLedgerKey::new(ScopeId(1), SubBatchId(999_999));
        assert_eq!(
            paged.check(fresh_key, &digest(7), check_now).unwrap(),
            LedgerLookup::Fresh
        );

        // 3. Test retire_earlier_generation on a key inside a PagedSegment, then re-insert!
        let retired_key = RetryLedgerKey::new(ScopeId(2), SubBatchId(1));
        let retired_entry = RetryLedgerEntry {
            key: retired_key,
            payload_sha256: digest(1),
            receipt: SubBatchReceipt {
                epoch: Epoch(2),
                tablet_seq: TabletSeq(700),
            },
            recorded_at: check_now,
        };
        paged.install_wal_write(retired_entry, check_now).unwrap();
        oracle.install_wal_write(retired_entry, check_now).unwrap();
        assert_eq!(paged.len(), oracle.len());
        assert_eq!(paged.export_entries(), oracle.export_entries());
        assert_eq!(
            paged.export_portable_entries(check_now),
            oracle.export_portable_entries(check_now)
        );

        // 4. Test out-of-order portable import older than paged segments.
        let ooo = ExportedRetryLedgerEntry {
            key: RetryLedgerKey::new(ScopeId(1), SubBatchId(88_888)),
            payload_sha256: digest(99),
            receipt: SubBatchReceipt {
                epoch: Epoch(1),
                tablet_seq: TabletSeq(701),
            },
            age_ms: 9_500, // expires at check_now + 500 = 8_000 (older than all entries!)
        };
        paged.install_portable_entries(&[ooo], check_now).unwrap();
        oracle.install_portable_entries(&[ooo], check_now).unwrap();
        assert_eq!(paged.export_entries(), oracle.export_entries());

        // 5. Partial expiry, trim_expired_if_unique, and full whole-segment expiry.
        for t in [8_000u64, 12_500, 14_500, 18_000] {
            let now = MonoMillis(t);
            if t == 12_500 {
                paged.trim_expired_if_unique(now, 64);
                oracle.trim_expired_if_unique(now, 64);
            }
            assert_eq!(paged.evict_expired(now), oracle.evict_expired(now));
            assert_eq!(paged.len(), oracle.len());
            assert_eq!(paged.used_bytes(), oracle.used_bytes());
            assert_eq!(paged.export_entries(), oracle.export_entries());
        }
        assert_eq!(paged.len(), 0);
        assert_eq!(paged.paged_entries(), 0);
    }
}
