// SPDX-License-Identifier: Apache-2.0
//! Core identifiers, slot ranges, Shuffle Sharding helpers, `SeriesId`, `OriginSeq`, and `ReadWatermark`.

use crate::error::{ContractError, Result};
use crate::format::PROTOCOL_DOMAIN;
use ring::digest::{Context, SHA256};
use xxhash_rust::xxh3::{xxh3_128, xxh3_64_with_seed};

/// Number of logical slots per scope group (D4).
pub const SLOTS_PER_GROUP: u16 = 4096;
/// Maximum valid [`SlotId`] (`4095`).
pub const MAX_SLOT_ID: u16 = SLOTS_PER_GROUP - 1;
/// Default number of macro-segments in the `shared` scope group (`M = 32`, 128 slots each).
pub const DEFAULT_MACRO_SEGMENTS: u16 = 32;
/// Default contiguous slots per macro-segment (`4096 / 32 = 128`).
pub const SLOTS_PER_MACRO_SEGMENT: u16 = SLOTS_PER_GROUP / DEFAULT_MACRO_SEGMENTS;

/// Scope group identifier (`0 = shared` Shuffle Sharding pool, `>= 1` dedicated large-scope group).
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
pub struct ScopeGroupId(pub u32);

impl ScopeGroupId {
    /// Shared pool hosting small `ScopeId`s via Macro-Segment Shuffle Sharding.
    pub const SHARED: Self = Self(0);

    #[inline]
    pub const fn is_shared(self) -> bool {
        self.0 == Self::SHARED.0
    }
}

/// Flat, immutable 4-byte tenant / product isolation key (`RouteKey -> ScopeId`, Spec §3.2–§3.3).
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
pub struct ScopeId(pub u32);

impl ScopeId {
    /// Default scope (`scope_id = 0`) used when `require_route_key = false` and no `RouteKey` is supplied.
    pub const DEFAULT: Self = Self(0);
    /// Built-in platform self-monitoring scope (`scope_id = 1`).
    pub const PLATFORM: Self = Self(1);
    /// First `ScopeId` dynamically allocatable by the control plane for user `RouteKey`s.
    pub const FIRST_ALLOCATABLE: Self = Self(2);

    #[inline]
    pub const fn is_reserved(self) -> bool {
        self.0 < Self::FIRST_ALLOCATABLE.0
    }
}

/// Logical tablet identifier (`>= 1` for valid tablets).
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
pub struct TabletId(pub u64);

impl TabletId {
    pub const INVALID: Self = Self(0);

    #[inline]
    pub const fn is_valid(self) -> bool {
        self.0 != 0
    }
}

/// Physical / logical storage node identifier (`>= 1` for valid nodes).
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
pub struct NodeId(pub u64);

impl NodeId {
    pub const INVALID: Self = Self(0);

    #[inline]
    pub const fn is_valid(self) -> bool {
        self.0 != 0
    }
}

/// Monotonically increasing configuration/leadership term of a tablet (`>= 1` when active).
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
pub struct Epoch(pub u64);

impl Epoch {
    pub const ZERO: Self = Self(0);
    pub const FIRST: Self = Self(1);

    #[inline]
    pub const fn is_nonzero(self) -> bool {
        self.0 != 0
    }

    pub fn checked_next(self) -> Result<Self> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(ContractError::InvalidArgument("epoch u64 overflow"))
    }
}

/// Per-tablet contiguous 1-based write sequence number across epochs.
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
pub struct TabletSeq(pub u64);

impl TabletSeq {
    /// Empty prefix or non-data control/fence frame marker.
    pub const ZERO: Self = Self(0);
    /// First valid data sequence number of a tablet.
    pub const FIRST: Self = Self(1);

    pub fn checked_next(self) -> Result<Self> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(ContractError::InvalidArgument("tablet_seq u64 overflow"))
    }
}

/// Deterministic 128-bit idempotency key for a per-tablet sub-batch (D6).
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
pub struct SubBatchId(pub u128);

impl SubBatchId {
    /// Derives `sub_batch_id = Trunc128(SHA256(PROTOCOL_DOMAIN || "sub-batch-id" || req_sha256 || scope_group || tablet_id))`.
    pub fn derive(
        request_sha256: &[u8; 32],
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
    ) -> Self {
        let mut hasher = Context::new(&SHA256);
        hasher.update(PROTOCOL_DOMAIN);
        hasher.update(b":sub-batch-id:");
        hasher.update(request_sha256);
        hasher.update(&scope_group.0.to_le_bytes());
        hasher.update(&tablet_id.0.to_le_bytes());
        let digest = hasher.finish();
        let mut raw = [0u8; 16];
        raw.copy_from_slice(&digest.as_ref()[..16]);
        Self(u128::from_le_bytes(raw))
    }

    #[inline]
    pub const fn to_le_bytes(self) -> [u8; 16] {
        self.0.to_le_bytes()
    }

    #[inline]
    pub const fn from_le_bytes(bytes: [u8; 16]) -> Self {
        Self(u128::from_le_bytes(bytes))
    }
}

/// Logical slot within a 4,096-slot scope group (`0..4096`).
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
pub struct SlotId(pub u16);

impl SlotId {
    pub fn new(raw: u16) -> Result<Self> {
        if raw >= SLOTS_PER_GROUP {
            return Err(ContractError::InvalidArgument("slot_id must be < 4096"));
        }
        Ok(Self(raw))
    }

    #[inline]
    pub const fn is_valid(self) -> bool {
        self.0 < SLOTS_PER_GROUP
    }

    #[inline]
    pub const fn macro_segment(self) -> u16 {
        self.0 / SLOTS_PER_MACRO_SEGMENT
    }
}

/// Non-empty contiguous inclusive slot interval `[start, end_inclusive]` owned by one tablet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SlotRange {
    pub start: u16,
    pub end_inclusive: u16,
}

impl SlotRange {
    pub fn new(start: u16, end_inclusive: u16) -> Result<Self> {
        if start > end_inclusive || end_inclusive >= SLOTS_PER_GROUP {
            return Err(ContractError::InvalidArgument(
                "slot_range requires start <= end_inclusive < 4096",
            ));
        }
        Ok(Self {
            start,
            end_inclusive,
        })
    }

    /// Full 4,096-slot range (`0..=4095`).
    pub const ALL: Self = Self {
        start: 0,
        end_inclusive: MAX_SLOT_ID,
    };

    #[inline]
    pub const fn contains(self, slot: SlotId) -> bool {
        slot.0 >= self.start && slot.0 <= self.end_inclusive
    }

    #[inline]
    pub const fn len(self) -> u16 {
        self.end_inclusive - self.start + 1
    }

    #[inline]
    pub const fn is_empty(self) -> bool {
        false
    }

    #[inline]
    pub const fn overlaps(self, other: Self) -> bool {
        self.start <= other.end_inclusive && other.start <= self.end_inclusive
    }

    /// Midpoint split `[L, R] -> ([L, mid], [mid + 1, R])` reserved for S-stage dynamic tablet split (D5).
    pub fn midpoint_split(self) -> Result<(Self, Self)> {
        if self.len() < 2 {
            return Err(ContractError::InvalidArgument(
                "cannot split single-slot range",
            ));
        }
        let mid = self.start + (self.end_inclusive - self.start) / 2;
        Ok((
            Self {
                start: self.start,
                end_inclusive: mid,
            },
            Self {
                start: mid + 1,
                end_inclusive: self.end_inclusive,
            },
        ))
    }
}

/// Maximum valid 48-bit local series ID (`2^48 - 1`).
pub const MAX_LOCAL_SERIES_ID: u64 = (1u64 << 48) - 1;

/// Primary-allocated 64-bit series identifier `[slot:16][local:48]` (`local >= 1`, D2/D4).
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct SeriesId(pub u64);

impl SeriesId {
    pub const LOCAL_BITS: u32 = 48;
    pub const LOCAL_MASK: u64 = MAX_LOCAL_SERIES_ID;
    pub const MAX_LOCAL_ID: u64 = MAX_LOCAL_SERIES_ID;

    /// Encodes `(slot, local)` into `[slot:16][local:48]`, rejecting `slot >= 4096` and `local == 0` or `> 2^48 - 1`.
    pub fn encode(slot: SlotId, local: u64) -> Result<Self> {
        if !slot.is_valid() {
            return Err(ContractError::InvalidArgument(
                "series_id slot must be < 4096",
            ));
        }
        if local == 0 || local > Self::MAX_LOCAL_ID {
            return Err(ContractError::InvalidSeriesId(
                (u64::from(slot.0) << Self::LOCAL_BITS) | (local & Self::LOCAL_MASK),
            ));
        }
        Ok(Self((u64::from(slot.0) << Self::LOCAL_BITS) | local))
    }

    /// Validates a raw 64-bit `SeriesId` (`slot < 4096` and `local != 0`).
    pub fn try_from_raw(raw: u64) -> Result<Self> {
        let slot_raw = (raw >> Self::LOCAL_BITS) as u16;
        let local = raw & Self::LOCAL_MASK;
        if slot_raw >= SLOTS_PER_GROUP || local == 0 {
            return Err(ContractError::InvalidSeriesId(raw));
        }
        Ok(Self(raw))
    }

    #[inline]
    pub const fn slot(self) -> SlotId {
        SlotId((self.0 >> Self::LOCAL_BITS) as u16)
    }

    #[inline]
    pub const fn local(self) -> u64 {
        self.0 & Self::LOCAL_MASK
    }

    /// Validates both structural validity (`local >= 1`, `slot < 4096`) and membership in `expected`.
    pub fn validate_in_range(self, expected: SlotRange) -> Result<()> {
        let checked = Self::try_from_raw(self.0)?;
        let slot = checked.slot();
        if !expected.contains(slot) {
            return Err(ContractError::SlotOutOfRange { slot, expected });
        }
        Ok(())
    }
}

/// Fixed read watermark for `visibility <= committed_seq` (Contract Item 2, D2 rule 5, Invariant 8).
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
pub struct ReadWatermark {
    pub epoch: Epoch,
    pub committed_seq: TabletSeq,
}

impl ReadWatermark {
    #[inline]
    pub const fn new(epoch: Epoch, committed_seq: TabletSeq) -> Self {
        Self {
            epoch,
            committed_seq,
        }
    }
}

/// Total-order conflict-resolution version `(epoch, tablet_seq, ordinal)` replacing local WAL `lsn` (D2 rule 7, M3).
///
/// Derived `Ord` compares `(epoch, tablet_seq, ordinal)` lexicographically so Last-Write-Wins on
/// identical `(SeriesId, timestamp_ms)` produces bit-identical winners across independently compacted replicas.
/// `ordinal` is assigned by [`SubBatchOrdinals`].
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
pub struct OriginSeq {
    pub epoch: u64,
    pub tablet_seq: u64,
    pub ordinal: u32,
}

impl OriginSeq {
    pub const ZERO: Self = Self {
        epoch: 0,
        tablet_seq: 0,
        ordinal: 0,
    };

    #[inline]
    pub const fn new(epoch: Epoch, tablet_seq: TabletSeq, ordinal: u32) -> Self {
        Self {
            epoch: epoch.0,
            tablet_seq: tablet_seq.0,
            ordinal,
        }
    }

    /// Returns `true` iff this record is within `watermark` (`tablet_seq <= committed_seq` AND `epoch <= watermark.epoch`).
    ///
    /// Component-wise checking prevents an entry from an older epoch with a higher `tablet_seq`
    /// from ever passing a lexicographic comparison against a newer epoch watermark with a lower `committed_seq`.
    #[inline]
    pub const fn is_visible_at(self, watermark: ReadWatermark) -> bool {
        self.tablet_seq <= watermark.committed_seq.0 && self.epoch <= watermark.epoch.0
    }
}

/// Assigns [`OriginSeq::ordinal`] to the rows of one sub-batch, in row order.
///
/// The ordinal is the 0-based occurrence rank of the row's `(SeriesId, timestamp_ms)` within the
/// sub-batch, so a point written once gets ordinal 0. All rows of a sub-batch share
/// `(epoch, tablet_seq)` and LWW only compares rows of the same point, so ranking repeated writes
/// by occurrence picks the same winner as ranking them by row position: the last write wins.
/// Visibility and sequence-range selection do not read the ordinal.
pub struct SubBatchOrdinals {
    seen: hashbrown::HashMap<(SeriesId, i64), u32, foldhash::fast::RandomState>,
}

impl SubBatchOrdinals {
    pub fn with_capacity(rows: usize) -> Self {
        Self {
            seen: hashbrown::HashMap::with_capacity_and_hasher(rows, Default::default()),
        }
    }

    /// Returns the ordinal of the next row of the sub-batch.
    pub fn assign(&mut self, series_id: SeriesId, timestamp_ms: i64) -> u32 {
        let count = self.seen.entry((series_id, timestamp_ms)).or_insert(0);
        let ordinal = *count;
        *count = count.saturating_add(1);
        ordinal
    }
}

// Keep short keys off the heap without retaining large tenant labels between calls.
// The hash input is exactly scope LE32 followed by packed labels, with no padding.
const ROUTE_KEY_STACK_BYTES: usize = 256;

#[inline]
fn with_route_key<T>(scope_id: ScopeId, labels: &[u8], hash: impl FnOnce(&[u8]) -> T) -> T {
    let scope = scope_id.0.to_le_bytes();
    let len = scope.len() + labels.len();
    if len <= ROUTE_KEY_STACK_BYTES {
        let mut buf = [0u8; ROUTE_KEY_STACK_BYTES];
        buf[..scope.len()].copy_from_slice(&scope);
        buf[scope.len()..len].copy_from_slice(labels);
        hash(&buf[..len])
    } else {
        let mut buf = Vec::with_capacity(len);
        buf.extend_from_slice(&scope);
        buf.extend_from_slice(labels);
        hash(&buf)
    }
}

/// Deterministic slot mapping for a dedicated scope group: `hash(scope_id, canonical_labels) mod 4096` (D4).
pub fn route_dedicated_slot(scope_id: ScopeId, canonical_label_bytes: &[u8]) -> SlotId {
    with_route_key(scope_id, canonical_label_bytes, dedicated_key_slot)
}

#[inline]
fn dedicated_key_slot(key: &[u8]) -> SlotId {
    SlotId((xxh3_128(key) % u128::from(SLOTS_PER_GROUP)) as u16)
}

/// Hash an already packed D4 key for the given scope. The prefix must match
/// the routing plan even when the label buffer is reused across requests.
#[inline]
pub fn route_prefixed_slot(
    scope_id: ScopeId,
    key: &[u8],
    shared_subset: Option<&[u16]>,
) -> Result<SlotId> {
    route_prefixed_slot_with_hash(scope_id, key, shared_subset).map(|(slot, _)| slot)
}

/// Same as [`route_prefixed_slot`], also returning a 64-bit hash derived from the already-computed
/// XXH3 digest so callers can deduplicate keys without hashing the label bytes again.
#[inline]
pub fn route_prefixed_slot_with_hash(
    scope_id: ScopeId,
    key: &[u8],
    shared_subset: Option<&[u16]>,
) -> Result<(SlotId, u64)> {
    let prefix = scope_id.0.to_le_bytes();
    if key.len() <= prefix.len() || !key.starts_with(&prefix) {
        return Err(ContractError::InvalidArgument("invalid scoped routing key"));
    }
    match shared_subset {
        Some(set) => {
            if set.is_empty() {
                return Err(ContractError::InvalidArgument(
                    "macro_subset and slots_per_macro must be non-empty",
                ));
            }
            let (h1, h2) = shared_hashes(key);
            let macro_id = set[(h1 as usize) % set.len()];
            let offset = (h2 % u64::from(SLOTS_PER_MACRO_SEGMENT)) as u16;
            let raw_slot = macro_id
                .checked_mul(SLOTS_PER_MACRO_SEGMENT)
                .and_then(|base| base.checked_add(offset))
                .ok_or(ContractError::InvalidArgument("computed slot overflow"))?;
            Ok((SlotId::new(raw_slot)?, h1 ^ h2.rotate_left(17)))
        }
        None => {
            let h128 = xxh3_128(key);
            let slot = SlotId((h128 % u128::from(SLOTS_PER_GROUP)) as u16);
            Ok((slot, (h128 as u64) ^ ((h128 >> 64) as u64)))
        }
    }
}

/// Deterministic `k`-of-`M` macro-segment subset selection for `shared` Shuffle Sharding (D4).
pub fn select_shared_macro_subset(scope_id: ScopeId, macro_count: u16, k: u16) -> Result<Vec<u16>> {
    if macro_count == 0 || k == 0 || k > macro_count {
        return Err(ContractError::InvalidArgument(
            "shuffle sharding requires 1 <= k <= macro_count",
        ));
    }
    // Partial Fisher-Yates using deterministic per-step xxh3_64 seeds keyed by `scope_id`.
    let mut pool: Vec<u16> = (0..macro_count).collect();
    let k_usize = usize::from(k);
    let total = usize::from(macro_count);
    let scope_bytes = scope_id.0.to_le_bytes();
    for i in 0..k_usize {
        let seed = 0x4857_5348_5546_0000u64 ^ (i as u64);
        let h = xxh3_64_with_seed(&scope_bytes, seed);
        let pick = i + (h as usize % (total - i));
        pool.swap(i, pick);
    }
    pool.truncate(k_usize);
    pool.sort_unstable();
    Ok(pool)
}

/// Routes `(scope_id, canonical_label_bytes)` into a contiguous macro-segment slot in `shared` group (D4).
pub fn route_shared_slot(
    scope_id: ScopeId,
    canonical_label_bytes: &[u8],
    macro_subset: &[u16],
    slots_per_macro: u16,
) -> Result<SlotId> {
    shared_key_slot(macro_subset, slots_per_macro, || {
        with_route_key(scope_id, canonical_label_bytes, shared_hashes)
    })
}

#[inline]
fn shared_hashes(key: &[u8]) -> (u64, u64) {
    (
        xxh3_64_with_seed(key, 0x4857_4d41_4352_4f31),
        xxh3_64_with_seed(key, 0x4857_534c_4f54_3032),
    )
}

#[inline]
fn shared_key_slot(
    macro_subset: &[u16],
    slots_per_macro: u16,
    hashes: impl FnOnce() -> (u64, u64),
) -> Result<SlotId> {
    if macro_subset.is_empty() || slots_per_macro == 0 {
        return Err(ContractError::InvalidArgument(
            "macro_subset and slots_per_macro must be non-empty",
        ));
    }
    let (h1, h2) = hashes();
    let macro_id = macro_subset[(h1 as usize) % macro_subset.len()];
    let offset = (h2 % u64::from(slots_per_macro)) as u16;
    let raw_slot = macro_id
        .checked_mul(slots_per_macro)
        .and_then(|base| base.checked_add(offset))
        .ok_or(ContractError::InvalidArgument("computed slot overflow"))?;
    SlotId::new(raw_slot)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_id_reserved_constants_align_with_spec() {
        assert_eq!(ScopeId::DEFAULT, ScopeId(0));
        assert_eq!(ScopeId::PLATFORM, ScopeId(1));
        assert_eq!(ScopeId::FIRST_ALLOCATABLE, ScopeId(2));
        assert!(ScopeId::DEFAULT.is_reserved());
        assert!(ScopeId::PLATFORM.is_reserved());
        assert!(!ScopeId::FIRST_ALLOCATABLE.is_reserved());
    }

    #[test]
    fn series_id_layout_roundtrip_and_zero_local_rejection() {
        let range = SlotRange::new(128, 255).expect("valid range");
        let sid = SeriesId::encode(SlotId(200), 0x1234_5678_9abc).expect("valid series_id");
        assert_eq!(sid.slot(), SlotId(200));
        assert_eq!(sid.local(), 0x1234_5678_9abc);
        assert!(sid.validate_in_range(range).is_ok());

        let max_sid = SeriesId::encode(SlotId(4095), SeriesId::MAX_LOCAL_ID).expect("max valid");
        assert_eq!(max_sid.slot(), SlotId(4095));
        assert_eq!(max_sid.local(), SeriesId::MAX_LOCAL_ID);

        // local == 0 must fail
        assert_eq!(
            SeriesId::encode(SlotId(200), 0),
            Err(ContractError::InvalidSeriesId(200u64 << 48))
        );
        assert!(SeriesId::try_from_raw(0).is_err());

        // local > 48 bits must fail
        assert!(SeriesId::encode(SlotId(1), SeriesId::MAX_LOCAL_ID + 1).is_err());

        // slot >= 4096 must fail
        let bad_slot_raw = (4096u64 << 48) | 1;
        assert_eq!(
            SeriesId::try_from_raw(bad_slot_raw),
            Err(ContractError::InvalidSeriesId(bad_slot_raw))
        );

        // outside tablet slot range must fail with SlotOutOfRange
        let other = SeriesId::encode(SlotId(127), 1).expect("valid sid");
        assert_eq!(
            other.validate_in_range(range),
            Err(ContractError::SlotOutOfRange {
                slot: SlotId(127),
                expected: range,
            })
        );
    }

    #[test]
    fn origin_seq_total_order_and_watermark_visibility() {
        let a = OriginSeq::new(Epoch(1), TabletSeq(10), 0);
        let b = OriginSeq::new(Epoch(1), TabletSeq(10), 1);
        let c = OriginSeq::new(Epoch(1), TabletSeq(11), 0);
        let d = OriginSeq::new(Epoch(2), TabletSeq(1), 0);
        assert!(a < b && b < c && c < d);

        let wm = ReadWatermark::new(Epoch(2), TabletSeq(10));
        assert!(a.is_visible_at(wm));
        assert!(b.is_visible_at(wm));
        // Critical cross-epoch safety: epoch 1 < 2, but tablet_seq 11 > committed_seq 10 => NOT visible!
        assert!(!c.is_visible_at(wm));

        let wm_e1 = ReadWatermark::new(Epoch(1), TabletSeq(10));
        assert!(!d.is_visible_at(wm_e1));
    }

    #[test]
    fn sub_batch_ordinals_rank_repeated_points() {
        let s1 = SeriesId::encode(SlotId(1), 1).expect("s1");
        let s2 = SeriesId::encode(SlotId(1), 2).expect("s2");
        let mut ordinals = SubBatchOrdinals::with_capacity(5);
        let rows = [(s1, 10), (s2, 10), (s1, 10), (s1, 20), (s1, 10)];
        let assigned: Vec<u32> = rows
            .iter()
            .map(|&(sid, ts)| ordinals.assign(sid, ts))
            .collect();
        assert_eq!(assigned, [0, 0, 1, 0, 2]);
    }

    /// Occurrence-rank ordinals pick the same LWW winner as positional ordinals for every point and
    /// every watermark, across sub-batches from several epochs.
    #[test]
    fn sub_batch_ordinals_preserve_positional_lww_winners() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for _ in 0..200 {
            // (row id, series, timestamp, positional origin, occurrence origin)
            let mut rows = Vec::new();
            for seq in 1..=1 + next(6) {
                let epoch = Epoch(1 + next(2));
                let len = 1 + next(12) as usize;
                let mut ordinals = SubBatchOrdinals::with_capacity(len);
                for position in 0..len {
                    let sid = SeriesId::encode(SlotId(0), 1 + next(3)).expect("sid");
                    let ts = next(4) as i64;
                    let positional = OriginSeq::new(epoch, TabletSeq(seq), position as u32);
                    let rank = OriginSeq::new(epoch, TabletSeq(seq), ordinals.assign(sid, ts));
                    rows.push((rows.len(), sid, ts, positional, rank));
                }
            }
            let watermarks = [
                None,
                Some(ReadWatermark::new(Epoch(1), TabletSeq(next(7)))),
                Some(ReadWatermark::new(Epoch(2), TabletSeq(next(7)))),
            ];
            for watermark in watermarks {
                let winners =
                    |pick: fn(&(usize, SeriesId, i64, OriginSeq, OriginSeq)) -> OriginSeq| {
                        let mut best = std::collections::BTreeMap::new();
                        for row in rows
                            .iter()
                            .filter(|row| watermark.is_none_or(|wm| pick(row).is_visible_at(wm)))
                        {
                            best.entry((row.1, row.2))
                                .and_modify(|cur: &mut (OriginSeq, usize)| {
                                    if pick(row) >= cur.0 {
                                        *cur = (pick(row), row.0);
                                    }
                                })
                                .or_insert((pick(row), row.0));
                        }
                        best.into_iter()
                            .map(|(key, (_, id))| (key, id))
                            .collect::<Vec<_>>()
                    };
                assert_eq!(winners(|row| row.3), winners(|row| row.4));
            }
        }
    }

    #[test]
    fn routing_matches_legacy_vec_keys_and_slots() {
        let labels: Vec<_> = (0..=u8::MAX).cycle().take(16_385).collect();
        let packed = b"__name__\xffdashboard_requests_total\xffid\xff12345\xffinstance\xff7\xffnamespace\xff3\xff";
        for scope in [
            ScopeId::DEFAULT,
            ScopeId::PLATFORM,
            ScopeId::FIRST_ALLOCATABLE,
            ScopeId(0x0102_80ff),
            ScopeId(u32::MAX),
        ] {
            let all = select_shared_macro_subset(scope, 32, 32).unwrap();
            let layouts: &[(&[u16], u16)] = &[
                (&[31], 128),
                (&[0, 5, 11, 30], 128),
                (&[17, 3, 9], 73),
                (&all, 128),
            ];
            // Cover every short length, both sides of the stack boundary and long inputs.
            let cases = (0..=ROUTE_KEY_STACK_BYTES + 1)
                .chain([511, 1024, 4097, labels.len()])
                .map(|len| &labels[..len])
                .chain([packed.as_slice()]);
            for bytes in cases {
                let mut old = Vec::with_capacity(4 + bytes.len());
                old.extend_from_slice(&scope.0.to_le_bytes());
                old.extend_from_slice(bytes);
                // Check exact bytes too. Different keys can map to the same slot.
                with_route_key(scope, bytes, |key| assert_eq!(key, old.as_slice()));
                if !bytes.is_empty() {
                    assert_eq!(
                        route_prefixed_slot(scope, &old, None),
                        Ok(route_dedicated_slot(scope, bytes))
                    );
                    assert_eq!(
                        route_prefixed_slot(scope, &old, Some(&all)),
                        route_shared_slot(scope, bytes, &all, SLOTS_PER_MACRO_SEGMENT)
                    );
                }
                assert_eq!(
                    route_dedicated_slot(scope, bytes),
                    SlotId((xxh3_128(&old) % 4096) as u16)
                );
                let h1 = xxh3_64_with_seed(&old, 0x4857_4d41_4352_4f31);
                let h2 = xxh3_64_with_seed(&old, 0x4857_534c_4f54_3032);
                for &(subset, width) in layouts {
                    let segment = subset[h1 as usize % subset.len()];
                    let offset = (h2 % u64::from(width)) as u16;
                    assert_eq!(
                        route_shared_slot(scope, bytes, subset, width),
                        Ok(SlotId(segment * width + offset))
                    );
                }
            }
        }
    }

    #[test]
    fn shared_routing_preserves_invalid_layout_errors() {
        let route =
            |subset: &[u16], width| route_shared_slot(ScopeId(42), b"id\xff1\xff", subset, width);
        let empty = Err(ContractError::InvalidArgument(
            "macro_subset and slots_per_macro must be non-empty",
        ));
        assert_eq!(route(&[], 128), empty);
        assert_eq!(route(&[0], 0), empty);
        assert_eq!(
            route(&[u16::MAX], 2),
            Err(ContractError::InvalidArgument("computed slot overflow"))
        );
        assert_eq!(
            route(&[32], 128),
            Err(ContractError::InvalidArgument("slot_id must be < 4096"))
        );
    }

    #[test]
    fn macro_shuffle_sharding_stays_within_assigned_contiguous_macros() {
        let subset = select_shared_macro_subset(ScopeId(42), 32, 4).expect("subset");
        assert_eq!(subset.len(), 4);
        assert!(subset.windows(2).all(|w| w[0] < w[1]));

        for idx in 0..256u32 {
            let mut label_bytes = b"__name__\xffcpu_usage\xffhost\xff".to_vec();
            label_bytes.extend_from_slice(format!("node-{idx}").as_bytes());
            label_bytes.push(0xff);
            let slot = route_shared_slot(ScopeId(42), &label_bytes, &subset, 128).expect("slot");
            assert!(slot.is_valid());
            assert!(subset.contains(&slot.macro_segment()));
        }
    }

    #[test]
    fn slot_range_midpoint_split_covers_exact_union() {
        let r = SlotRange::new(128, 255).expect("range");
        let (left, right) = r.midpoint_split().expect("split");
        assert_eq!(
            left,
            SlotRange {
                start: 128,
                end_inclusive: 191
            }
        );
        assert_eq!(
            right,
            SlotRange {
                start: 192,
                end_inclusive: 255
            }
        );
        assert!(!left.overlaps(right));
        assert_eq!(left.len() + right.len(), r.len());
    }
}
