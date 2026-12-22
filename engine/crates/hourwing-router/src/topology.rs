// SPDX-License-Identifier: Apache-2.0
//! Versioned immutable `RoutingTableSnapshot`, `ScopeDirectory` with O(1) zero-copy rename,
//! 32-macro-segment Shuffle Sharding (`shared`), and `T_switch` seamless scope promotion (`§4`, `D4`).

use crate::error::{Result, RouterError};
use crate::route_key::RouteKey;
use hashbrown::HashMap;
use hourwing_tablet_contract::ids::{route_prefixed_slot, route_prefixed_slot_with_hash};
use hourwing_tablet_contract::{
    route_dedicated_slot, route_shared_slot, select_shared_macro_subset, CoverageManifest, Epoch,
    NodeId, ScopeGroupId, ScopeId, SlotId, SlotRange, TabletId, TabletSeq, TimeRange,
    DEFAULT_MACRO_SEGMENTS, SLOTS_PER_GROUP, SLOTS_PER_MACRO_SEGMENT,
};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Default macro-segment subset width `k = 4` out of `M = 32` (`512` slots across `4` contiguous macro-segments).
pub const DEFAULT_SHARED_SHUFFLE_K: u16 = 4;
/// Compact macro-segment subset width `k = 2` out of `M = 32` (`256` slots across `2` contiguous macro-segments).
pub const COMPACT_SHARED_SHUFFLE_K: u16 = 2;

/// Health, lease, watermark, and logical coverage state of one replica endpoint in a tablet group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaRouteState {
    pub node_id: NodeId,
    /// Reachability flag reported by control-plane heartbeats (`UP` vs `DOWN`).
    pub healthy: bool,
    /// For a primary replica, whether it currently holds a valid D3 monotonic read lease.
    pub read_lease_valid: bool,
    /// Latest control-plane / heartbeat observed `committed_seq` watermark.
    pub committed_seq: TabletSeq,
    /// Logical coverage manifest used for D7 fail-closed read verification and secondary offload.
    pub coverage: CoverageManifest,
    pub backfill_started: bool,
}

impl ReplicaRouteState {
    /// Creates a healthy, caught-up primary replica holding an active monotonic read lease.
    pub fn healthy_primary(
        node_id: NodeId,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        committed_seq: TabletSeq,
    ) -> Self {
        let mut coverage = CoverageManifest::new_full(scope_group, tablet_id, slot_range, epoch);
        coverage.committed_seq = committed_seq;
        Self {
            node_id,
            healthy: true,
            read_lease_valid: true,
            committed_seq,
            coverage,
            backfill_started: false,
        }
    }

    /// Creates a healthy, caught-up secondary replica.
    pub fn healthy_secondary(
        node_id: NodeId,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        committed_seq: TabletSeq,
    ) -> Self {
        let mut coverage = CoverageManifest::new_full(scope_group, tablet_id, slot_range, epoch);
        coverage.committed_seq = committed_seq;
        Self {
            node_id,
            healthy: true,
            read_lease_valid: false,
            committed_seq,
            coverage,
            backfill_started: false,
        }
    }
}

/// Control-plane routing descriptor for one contiguous-slot tablet within a [`ScopeGroupTopology`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletRouteEntry {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    pub epoch: Epoch,
    pub primary: ReplicaRouteState,
    pub secondary: Option<ReplicaRouteState>,
    /// Optional read-only `RetainedSource` donor replicas available for M2 historical fallback during backfill.
    pub retained_donors: Vec<ReplicaRouteState>,
}

/// Validated 4,096-slot partition table for one [`ScopeGroupId`] with O(1) `SlotId -> TabletRouteEntry` indexing.
#[derive(Clone, Debug)]
pub struct ScopeGroupTopology {
    scope_group: ScopeGroupId,
    tablets: Vec<TabletRouteEntry>,
    /// Dense 8 KiB lookup table mapping every `slot in 0..4096` to its owning index in `tablets`.
    slot_to_tablet_idx: Box<[u16; SLOTS_PER_GROUP as usize]>,
}

impl PartialEq for ScopeGroupTopology {
    fn eq(&self, other: &Self) -> bool {
        self.scope_group == other.scope_group && self.tablets == other.tablets
    }
}

impl Eq for ScopeGroupTopology {}

impl ScopeGroupTopology {
    /// Validates that `tablets` form a complete, non-overlapping partition of `0..=4095` with unique `TabletId`s.
    pub fn new(scope_group: ScopeGroupId, mut tablets: Vec<TabletRouteEntry>) -> Result<Self> {
        if tablets.is_empty() {
            return Err(RouterError::TopologyInvalid(
                "ScopeGroupTopology requires at least one tablet",
            ));
        }
        tablets.sort_unstable_by_key(|t| t.slot_range.start);

        let mut seen_ids = HashMap::with_capacity(tablets.len());
        let mut expected_start: u32 = 0;
        let mut slot_lut = Box::new([0u16; SLOTS_PER_GROUP as usize]);

        for (idx, tablet) in tablets.iter().enumerate() {
            if tablet.scope_group != scope_group {
                return Err(RouterError::TopologyInvalid(
                    "tablet scope_group mismatches ScopeGroupTopology.scope_group",
                ));
            }
            if !tablet.tablet_id.is_valid() || !tablet.epoch.is_nonzero() {
                return Err(RouterError::TopologyInvalid(
                    "tablet_id and epoch must be >= 1",
                ));
            }
            if !tablet.primary.node_id.is_valid() {
                return Err(RouterError::TopologyInvalid(
                    "tablet primary node_id must be >= 1",
                ));
            }
            if let Some(sec) = &tablet.secondary {
                if !sec.node_id.is_valid() || sec.node_id == tablet.primary.node_id {
                    return Err(RouterError::TopologyInvalid(
                        "secondary node_id must be valid and distinct from primary node_id",
                    ));
                }
            }
            if seen_ids.insert(tablet.tablet_id, ()).is_some() {
                return Err(RouterError::TopologyInvalid(
                    "duplicate TabletId inside ScopeGroupTopology",
                ));
            }
            if u32::from(tablet.slot_range.start) != expected_start {
                return Err(RouterError::TopologyInvalid(
                    "tablet slot_ranges must contiguously partition 0..=4095 without gaps or overlaps",
                ));
            }
            let idx_u16 = u16::try_from(idx)
                .map_err(|_| RouterError::TopologyInvalid("tablet index exceeds u16"))?;
            for slot in tablet.slot_range.start..=tablet.slot_range.end_inclusive {
                slot_lut[usize::from(slot)] = idx_u16;
            }
            expected_start = u32::from(tablet.slot_range.end_inclusive) + 1;
        }

        if expected_start != u32::from(SLOTS_PER_GROUP) {
            return Err(RouterError::TopologyInvalid(
                "tablet slot_ranges do not reach slot 4095",
            ));
        }

        Ok(Self {
            scope_group,
            tablets,
            slot_to_tablet_idx: slot_lut,
        })
    }

    /// Builds an evenly partitioned `tablet_count`-way topology (`4096 % tablet_count == 0`, e.g. `16` or `32` tablets)
    /// placing primaries and RF=2 secondaries round-robin across `nodes` (or RF=1 when `nodes.len() == 1`).
    pub fn uniform(
        scope_group: ScopeGroupId,
        tablet_count: u16,
        first_tablet_id: u64,
        nodes: &[NodeId],
        epoch: Epoch,
        committed_seq: TabletSeq,
    ) -> Result<Self> {
        if tablet_count == 0 || SLOTS_PER_GROUP % tablet_count != 0 {
            return Err(RouterError::TopologyInvalid(
                "uniform tablet_count must evenly divide 4096",
            ));
        }
        if nodes.is_empty() || nodes.iter().any(|n| !n.is_valid()) {
            return Err(RouterError::TopologyInvalid(
                "nodes list must be non-empty with valid NodeIds",
            ));
        }
        let slots_per_tablet = SLOTS_PER_GROUP / tablet_count;
        let mut tablets = Vec::with_capacity(usize::from(tablet_count));
        for i in 0..tablet_count {
            let start = i * slots_per_tablet;
            let end_inclusive = start + slots_per_tablet - 1;
            let slot_range = SlotRange::new(start, end_inclusive)?;
            let tablet_id = TabletId(first_tablet_id + u64::from(i));
            let primary_node = nodes[usize::from(i) % nodes.len()];
            let primary = ReplicaRouteState::healthy_primary(
                primary_node,
                scope_group,
                tablet_id,
                slot_range,
                epoch,
                committed_seq,
            );
            let secondary = if nodes.len() >= 2 {
                let sec_node = nodes[(usize::from(i) + 1) % nodes.len()];
                Some(ReplicaRouteState::healthy_secondary(
                    sec_node,
                    scope_group,
                    tablet_id,
                    slot_range,
                    epoch,
                    committed_seq,
                ))
            } else {
                None
            };
            tablets.push(TabletRouteEntry {
                scope_group,
                tablet_id,
                slot_range,
                epoch,
                primary,
                secondary,
                retained_donors: Vec::new(),
            });
        }
        Self::new(scope_group, tablets)
    }

    #[inline]
    pub const fn scope_group(&self) -> ScopeGroupId {
        self.scope_group
    }

    #[inline]
    pub fn tablets(&self) -> &[TabletRouteEntry] {
        &self.tablets
    }

    /// O(1) lookup of the tablet owning `slot`.
    #[inline]
    pub fn tablet_for_slot(&self, slot: SlotId) -> Result<&TabletRouteEntry> {
        if !slot.is_valid() {
            return Err(RouterError::TopologyInvalid("slot_id >= 4096"));
        }
        let idx = usize::from(self.slot_to_tablet_idx[usize::from(slot.0)]);
        self.tablets
            .get(idx)
            .ok_or(RouterError::TopologyInvalid("corrupt slot lookup table"))
    }

    /// Returns all unique tablets whose `slot_range` intersects `range`, in ascending slot order.
    pub fn tablets_overlapping(&self, range: SlotRange) -> Vec<&TabletRouteEntry> {
        let first_idx = usize::from(self.slot_to_tablet_idx[usize::from(range.start)]);
        let last_idx = usize::from(self.slot_to_tablet_idx[usize::from(range.end_inclusive)]);
        self.tablets[first_idx..=last_idx].iter().collect()
    }
}

/// Seamless promotion descriptor when a `shared` `ScopeId` graduates to a dedicated `ScopeGroupId`
/// at `switch_ts_ms` without blocking foreground writes or moving historical blocks (Spec §4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PromotedScopePlacement {
    /// Original macro-segment subset size (`k`) in `ScopeGroupId::SHARED` holding data `< switch_ts_ms`.
    pub old_shared_k: u16,
    /// Newly allocated dedicated scope group (`>= 1`) receiving writes `>= switch_ts_ms`.
    pub new_group: ScopeGroupId,
    /// Cutover timestamp `T_switch` in milliseconds.
    pub switch_ts_ms: i64,
}

/// Two-tier routing placement of a `ScopeId` (`shared` Shuffle Sharding, dedicated 4096-slot group, or `T_switch` transition).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScopePlacement {
    /// Small scope assigned `k` deterministic macro-segments (`128` contiguous slots each) in `ScopeGroupId::SHARED`.
    Shared { k: u16 },
    /// Large scope owning all `4,096` slots of dedicated `group_id` (`>= 1`).
    Dedicated { group_id: ScopeGroupId },
    /// Scope promoted from `SHARED(old_shared_k)` to `new_group` at `switch_ts_ms`.
    Promoted(PromotedScopePlacement),
}

impl ScopePlacement {
    #[inline]
    pub const fn shared_k2() -> Self {
        Self::Shared {
            k: COMPACT_SHARED_SHUFFLE_K,
        }
    }

    #[inline]
    pub const fn shared_k4() -> Self {
        Self::Shared {
            k: DEFAULT_SHARED_SHUFFLE_K,
        }
    }

    pub fn validate(self) -> Result<()> {
        match self {
            Self::Shared { k } => {
                if k == 0 || k > DEFAULT_MACRO_SEGMENTS {
                    return Err(RouterError::TopologyInvalid(
                        "shared shuffle sharding k must satisfy 1 <= k <= 32",
                    ));
                }
                Ok(())
            }
            Self::Dedicated { group_id } => {
                if group_id.is_shared() {
                    return Err(RouterError::TopologyInvalid(
                        "dedicated placement cannot target ScopeGroupId::SHARED (0)",
                    ));
                }
                Ok(())
            }
            Self::Promoted(p) => {
                if p.old_shared_k == 0 || p.old_shared_k > DEFAULT_MACRO_SEGMENTS {
                    return Err(RouterError::TopologyInvalid(
                        "promoted old_shared_k must satisfy 1 <= old_shared_k <= 32",
                    ));
                }
                if p.new_group.is_shared() {
                    return Err(RouterError::TopologyInvalid(
                        "promoted new_group cannot be ScopeGroupId::SHARED (0)",
                    ));
                }
                Ok(())
            }
        }
    }
}

/// Bidirectional `RouteKey <-> ScopeId` directory and `<namespace>:*` prefix index (Spec §3.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeDirectory {
    key_to_scope: HashMap<String, ScopeId>,
    scope_to_key: HashMap<ScopeId, RouteKey>,
    namespace_to_scopes: HashMap<String, Vec<ScopeId>>,
}

impl Default for ScopeDirectory {
    fn default() -> Self {
        Self::new()
    }
}

impl ScopeDirectory {
    /// Creates a new directory pre-populated with built-in `"platform" <-> ScopeId::PLATFORM (1)`.
    /// (`ScopeId::DEFAULT (0)` is anonymous-only in relaxed mode and intentionally unbound to any external key.)
    pub fn new() -> Self {
        let mut key_to_scope = HashMap::new();
        let mut scope_to_key = HashMap::new();
        let platform_key = RouteKey::platform();
        key_to_scope.insert(platform_key.as_str().to_owned(), ScopeId::PLATFORM);
        scope_to_key.insert(ScopeId::PLATFORM, platform_key);
        Self {
            key_to_scope,
            scope_to_key,
            namespace_to_scopes: HashMap::new(),
        }
    }

    /// Registers a user `RouteKey` (`scope_id >= ScopeId::FIRST_ALLOCATABLE`).
    pub fn register_user_scope(&mut self, key: RouteKey, scope_id: ScopeId) -> Result<()> {
        if scope_id.is_reserved() {
            return Err(RouterError::TopologyInvalid(
                "user RouteKey cannot bind to reserved ScopeId 0 or 1",
            ));
        }
        if key.is_reserved_system_namespace() {
            return Err(RouterError::ReservedRouteKey {
                key: key.as_str().to_owned(),
                reason: "reserved system namespace cannot be registered as user scope",
            });
        }
        if self.key_to_scope.contains_key(key.as_str()) {
            return Err(RouterError::TopologyInvalid(
                "duplicate RouteKey in ScopeDirectory",
            ));
        }
        if self.scope_to_key.contains_key(&scope_id) {
            return Err(RouterError::TopologyInvalid(
                "duplicate ScopeId in ScopeDirectory",
            ));
        }

        let ns = key.namespace().to_owned();
        self.key_to_scope.insert(key.as_str().to_owned(), scope_id);
        self.scope_to_key.insert(scope_id, key);
        let list = self.namespace_to_scopes.entry(ns).or_default();
        if let Err(pos) = list.binary_search(&scope_id) {
            list.insert(pos, scope_id);
        }
        Ok(())
    }

    /// Resolves `RouteKey -> ScopeId` in O(1).
    #[inline]
    pub fn resolve_scope_id(&self, key: &RouteKey) -> Option<ScopeId> {
        self.key_to_scope.get(key.as_str()).copied()
    }

    /// Resolves `ScopeId -> RouteKey` in O(1) (`None` for `ScopeId::DEFAULT` or unknown IDs).
    #[inline]
    pub fn resolve_route_key(&self, scope_id: ScopeId) -> Option<&RouteKey> {
        self.scope_to_key.get(&scope_id)
    }

    /// Returns all sorted `ScopeId`s under `<namespace>` (`<namespace>` and `<namespace>:<subkey>`).
    #[inline]
    pub fn scopes_in_namespace(&self, namespace: &str) -> &[ScopeId] {
        self.namespace_to_scopes
            .get(namespace)
            .map_or(&[], Vec::as_slice)
    }

    /// Returns all registered user `ScopeId`s sorted ascending (excludes `DEFAULT` and `PLATFORM`).
    pub fn all_user_scopes(&self) -> Vec<ScopeId> {
        let mut out: Vec<ScopeId> = self
            .scope_to_key
            .keys()
            .copied()
            .filter(|s| !s.is_reserved())
            .collect();
        out.sort_unstable();
        out
    }

    /// Atomically renames `old_key` to `new_key` in O(1) hash operations without changing `ScopeId`
    /// or rewriting any engine blocks (Spec §3.2 zero-copy rename).
    pub fn rename_in_place(&mut self, old_key: &RouteKey, new_key: &RouteKey) -> Result<ScopeId> {
        if old_key.is_reserved_system_namespace() || new_key.is_reserved_system_namespace() {
            return Err(RouterError::ReservedRouteKey {
                key: if old_key.is_reserved_system_namespace() {
                    old_key.as_str().to_owned()
                } else {
                    new_key.as_str().to_owned()
                },
                reason: "reserved system RouteKey cannot be renamed",
            });
        }
        let Some(scope_id) = self.key_to_scope.get(old_key.as_str()).copied() else {
            return Err(RouterError::UnknownRouteKey {
                key: old_key.as_str().to_owned(),
            });
        };
        if old_key == new_key {
            return Ok(scope_id);
        }
        if self.key_to_scope.contains_key(new_key.as_str()) {
            return Err(RouterError::TopologyInvalid(
                "cannot rename RouteKey: target RouteKey is already bound",
            ));
        }

        self.key_to_scope.remove(old_key.as_str());
        self.key_to_scope
            .insert(new_key.as_str().to_owned(), scope_id);
        self.scope_to_key.insert(scope_id, new_key.clone());

        if old_key.namespace() != new_key.namespace() {
            if let Some(old_list) = self.namespace_to_scopes.get_mut(old_key.namespace()) {
                if let Ok(pos) = old_list.binary_search(&scope_id) {
                    old_list.remove(pos);
                }
                if old_list.is_empty() {
                    self.namespace_to_scopes.remove(old_key.namespace());
                }
            }
            let new_list = self
                .namespace_to_scopes
                .entry(new_key.namespace().to_owned())
                .or_default();
            if let Err(pos) = new_list.binary_search(&scope_id) {
                new_list.insert(pos, scope_id);
            }
        }

        Ok(scope_id)
    }
}

#[derive(Clone, Debug)]
struct CachedScopeEntry {
    placement: ScopePlacement,
    /// Precomputed sorted `k`-of-`32` macro-segment IDs when `Shared` or `Promoted`.
    shared_macro_subset: Option<Arc<[u16]>>,
}

/// Concrete target resolved for one series sample write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutedWriteTarget<'a> {
    pub scope_group: ScopeGroupId,
    pub slot: SlotId,
    pub tablet: &'a TabletRouteEntry,
}

/// Routing resolved once for one scope in one immutable snapshot. A promotion
/// can use both groups in the same request, even at the same local slot.
pub struct ScopeWriteRoutes<'a> {
    scope_id: ScopeId,
    initial: &'a ScopeGroupTopology,
    shared_subset: Option<&'a [u16]>,
    promotion: Option<(i64, &'a ScopeGroupTopology)>,
}

impl<'a> ScopeWriteRoutes<'a> {
    /// At most two groups, each partitioning 4096 nonempty slots.
    pub fn tablet_count(&self) -> usize {
        self.initial.tablets.len() + self.promotion.map_or(0, |(_, group)| group.tablets.len())
    }

    pub fn switch_ts_ms(&self) -> Option<i64> {
        self.promotion.map(|(cut, _)| cut)
    }

    pub fn shared_slots(&self) -> Option<u16> {
        self.shared_subset
            .map(|set| set.len() as u16 * SLOTS_PER_MACRO_SEGMENT)
    }

    /// The dense index is valid only for this plan and lies in 0..tablet_count().
    /// Durable IDs and network requests always use the real group and tablet.
    #[inline]
    pub fn resolve(
        &self,
        canonical_label_bytes: &[u8],
        at_ts_ms: i64,
    ) -> Result<(usize, RoutedWriteTarget<'a>)> {
        self.resolve_with(at_ts_ms, |subset| match subset {
            Some(set) => route_shared_slot(
                self.scope_id,
                canonical_label_bytes,
                set,
                SLOTS_PER_MACRO_SEGMENT,
            ),
            None => Ok(route_dedicated_slot(self.scope_id, canonical_label_bytes)),
        })
    }

    /// Resolve a canonical label key prefixed with this plan's little-endian scope.
    #[inline]
    pub fn resolve_prefixed(
        &self,
        key: &[u8],
        at_ts_ms: i64,
    ) -> Result<(usize, RoutedWriteTarget<'a>)> {
        self.resolve_with(at_ts_ms, |subset| {
            route_prefixed_slot(self.scope_id, key, subset)
        })
    }

    /// Resolve a prefixed key and return a 64-bit routing hash to avoid rehashing labels during dedup.
    #[inline]
    pub fn resolve_prefixed_with_hash(
        &self,
        key: &[u8],
        at_ts_ms: i64,
    ) -> Result<(usize, RoutedWriteTarget<'a>, u64)> {
        let (offset, group, subset) = match self.promotion {
            Some((cut, promoted)) if at_ts_ms >= cut => {
                (self.initial.tablets.len(), promoted, None)
            }
            _ => (0, self.initial, self.shared_subset),
        };
        let (slot, hash) = route_prefixed_slot_with_hash(self.scope_id, key, subset)?;
        let tablet = group.tablet_for_slot(slot)?;
        let index = usize::from(group.slot_to_tablet_idx[usize::from(slot.0)]);
        Ok((
            offset + index,
            RoutedWriteTarget {
                scope_group: group.scope_group(),
                slot,
                tablet,
            },
            hash,
        ))
    }

    #[inline]
    fn resolve_with(
        &self,
        at_ts_ms: i64,
        slot_for: impl FnOnce(Option<&[u16]>) -> hourwing_tablet_contract::Result<SlotId>,
    ) -> Result<(usize, RoutedWriteTarget<'a>)> {
        let (offset, group, subset) = match self.promotion {
            Some((cut, promoted)) if at_ts_ms >= cut => {
                (self.initial.tablets.len(), promoted, None)
            }
            _ => (0, self.initial, self.shared_subset),
        };
        let slot = slot_for(subset)?;
        let tablet = group.tablet_for_slot(slot)?;
        let index = usize::from(group.slot_to_tablet_idx[usize::from(slot.0)]);
        Ok((
            offset + index,
            RoutedWriteTarget {
                scope_group: group.scope_group(),
                slot,
                tablet,
            },
        ))
    }
}

/// Builder for constructing a validated immutable [`RoutingTableSnapshot`].
#[derive(Clone, Debug)]
pub struct RoutingTableBuilder {
    catalog_version: u64,
    directory: ScopeDirectory,
    placements: HashMap<ScopeId, ScopePlacement>,
    groups: BTreeMap<ScopeGroupId, Arc<ScopeGroupTopology>>,
}

impl RoutingTableBuilder {
    pub fn new(catalog_version: u64) -> Self {
        let mut placements = HashMap::new();
        // Built-in DEFAULT (0) and PLATFORM (1) default to shared Shuffle Sharding (k = 4) unless overridden.
        placements.insert(ScopeId::DEFAULT, ScopePlacement::shared_k4());
        placements.insert(ScopeId::PLATFORM, ScopePlacement::shared_k4());
        Self {
            catalog_version,
            directory: ScopeDirectory::new(),
            placements,
            groups: BTreeMap::new(),
        }
    }

    pub fn add_scope_group(&mut self, topology: ScopeGroupTopology) -> &mut Self {
        self.groups
            .insert(topology.scope_group(), Arc::new(topology));
        self
    }

    pub fn set_builtin_placement(
        &mut self,
        scope_id: ScopeId,
        placement: ScopePlacement,
    ) -> Result<&mut Self> {
        if !scope_id.is_reserved() {
            return Err(RouterError::TopologyInvalid(
                "set_builtin_placement only accepts ScopeId::DEFAULT or ScopeId::PLATFORM",
            ));
        }
        placement.validate()?;
        self.placements.insert(scope_id, placement);
        Ok(self)
    }

    pub fn register_scope(
        &mut self,
        route_key: RouteKey,
        scope_id: ScopeId,
        placement: ScopePlacement,
    ) -> Result<&mut Self> {
        placement.validate()?;
        self.directory.register_user_scope(route_key, scope_id)?;
        self.placements.insert(scope_id, placement);
        Ok(self)
    }

    pub fn build(self) -> Result<RoutingTableSnapshot> {
        let mut cached_scopes = HashMap::with_capacity(self.placements.len());
        for (scope_id, placement) in self.placements {
            placement.validate()?;
            let shared_macro_subset = match placement {
                ScopePlacement::Shared { k } => {
                    if !self.groups.contains_key(&ScopeGroupId::SHARED) {
                        return Err(RouterError::UnknownScopeGroup(ScopeGroupId::SHARED));
                    }
                    let subset = select_shared_macro_subset(scope_id, DEFAULT_MACRO_SEGMENTS, k)?;
                    Some(Arc::from(subset.into_boxed_slice()))
                }
                ScopePlacement::Dedicated { group_id } => {
                    if !self.groups.contains_key(&group_id) {
                        return Err(RouterError::UnknownScopeGroup(group_id));
                    }
                    None
                }
                ScopePlacement::Promoted(p) => {
                    if !self.groups.contains_key(&ScopeGroupId::SHARED) {
                        return Err(RouterError::UnknownScopeGroup(ScopeGroupId::SHARED));
                    }
                    if !self.groups.contains_key(&p.new_group) {
                        return Err(RouterError::UnknownScopeGroup(p.new_group));
                    }
                    let subset = select_shared_macro_subset(
                        scope_id,
                        DEFAULT_MACRO_SEGMENTS,
                        p.old_shared_k,
                    )?;
                    Some(Arc::from(subset.into_boxed_slice()))
                }
            };
            cached_scopes.insert(
                scope_id,
                CachedScopeEntry {
                    placement,
                    shared_macro_subset,
                },
            );
        }

        Ok(RoutingTableSnapshot {
            catalog_version: self.catalog_version,
            directory: Arc::new(self.directory),
            scopes: Arc::new(cached_scopes),
            groups: Arc::new(self.groups),
        })
    }
}

/// Immutable, versioned control-plane routing table snapshot subscribed by stateless router nodes.
#[derive(Clone, Debug)]
pub struct RoutingTableSnapshot {
    catalog_version: u64,
    directory: Arc<ScopeDirectory>,
    scopes: Arc<HashMap<ScopeId, CachedScopeEntry>>,
    groups: Arc<BTreeMap<ScopeGroupId, Arc<ScopeGroupTopology>>>,
}

impl RoutingTableSnapshot {
    #[inline]
    pub const fn catalog_version(&self) -> u64 {
        self.catalog_version
    }

    #[inline]
    pub fn directory(&self) -> &ScopeDirectory {
        &self.directory
    }

    #[inline]
    pub fn resolve_scope_id(&self, key: &RouteKey) -> Result<ScopeId> {
        self.directory
            .resolve_scope_id(key)
            .ok_or_else(|| RouterError::UnknownRouteKey {
                key: key.as_str().to_owned(),
            })
    }

    #[inline]
    pub fn resolve_route_key(&self, scope_id: ScopeId) -> Option<&RouteKey> {
        self.directory.resolve_route_key(scope_id)
    }

    #[inline]
    pub fn scopes_in_namespace(&self, namespace: &str) -> &[ScopeId] {
        self.directory.scopes_in_namespace(namespace)
    }

    /// Returns all active `ScopeId`s registered in this snapshot (including `DEFAULT` and `PLATFORM`), sorted.
    pub fn all_registered_scopes(&self) -> Vec<ScopeId> {
        let mut ids: Vec<ScopeId> = self.scopes.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    #[inline]
    pub fn scope_placement(&self, scope_id: ScopeId) -> Result<ScopePlacement> {
        self.scopes
            .get(&scope_id)
            .map(|e| e.placement)
            .ok_or(RouterError::UnknownScopeId(scope_id))
    }

    /// Returns the deterministic `k`-of-`32` `shared` macro-segment subset assigned to `scope_id`
    /// (`Some(&[u16])` when `Shared` or `Promoted`, `None` when `Dedicated`).
    pub fn shared_macro_subset(&self, scope_id: ScopeId) -> Result<Option<&[u16]>> {
        let entry = self
            .scopes
            .get(&scope_id)
            .ok_or(RouterError::UnknownScopeId(scope_id))?;
        Ok(entry.shared_macro_subset.as_deref())
    }

    #[inline]
    pub fn group_topology(&self, group_id: ScopeGroupId) -> Result<&ScopeGroupTopology> {
        self.groups
            .get(&group_id)
            .map(Arc::as_ref)
            .ok_or(RouterError::UnknownScopeGroup(group_id))
    }

    /// Returns all registered [`ScopeGroupId`]s in deterministic sorted order.
    #[inline]
    pub fn scope_group_ids(&self) -> Vec<ScopeGroupId> {
        self.groups.keys().copied().collect()
    }

    /// Enumerates all actual reachable `(scope_group, tablet_id, reachable_slot_count)` tuples for
    /// `scope_id` in deterministic ascending `(scope_group, tablet_id)` order.
    ///
    /// Tablets in `ScopeGroupId::SHARED` that do not overlap `scope_id`'s deterministic `k`-of-32
    /// shuffle-sharding macro-segment subset are excluded (weight 0).
    pub fn reachable_tablets_for_scope(
        &self,
        scope_id: ScopeId,
    ) -> Result<Vec<(ScopeGroupId, TabletId, u64)>> {
        self.reachable_tablets_for_scope_with_promoted(scope_id, true)
    }

    /// Same as [`Self::reachable_tablets_for_scope`], with explicit control over whether a
    /// `Promoted` scope includes its `new_group` tablets (static A0 freezes promotion expansion
    /// until old-group allocations are released; A1 tracks both groups).
    pub fn reachable_tablets_for_scope_with_promoted(
        &self,
        scope_id: ScopeId,
        include_promoted_new_group: bool,
    ) -> Result<Vec<(ScopeGroupId, TabletId, u64)>> {
        let entry = self
            .scopes
            .get(&scope_id)
            .ok_or(RouterError::UnknownScopeId(scope_id))?;
        let mut weights: BTreeMap<(ScopeGroupId, TabletId), u64> = BTreeMap::new();
        let add_shared_subset =
            |weights: &mut BTreeMap<(ScopeGroupId, TabletId), u64>, subset: &[u16]| -> Result<()> {
                let group = self.group_topology(ScopeGroupId::SHARED)?;
                for &macro_seg in subset {
                    let seg_start = macro_seg.saturating_mul(SLOTS_PER_MACRO_SEGMENT);
                    let seg_end = seg_start
                        .saturating_add(SLOTS_PER_MACRO_SEGMENT)
                        .saturating_sub(1);
                    let seg_range = SlotRange::new(seg_start, seg_end)?;
                    for tablet in group.tablets_overlapping(seg_range) {
                        let lo = tablet.slot_range.start.max(seg_range.start);
                        let hi = tablet
                            .slot_range
                            .end_inclusive
                            .min(seg_range.end_inclusive);
                        if hi >= lo {
                            let overlap = u64::from(hi - lo) + 1;
                            *weights
                                .entry((ScopeGroupId::SHARED, tablet.tablet_id))
                                .or_default() += overlap;
                        }
                    }
                }
                Ok(())
            };
        let add_dedicated_group =
            |weights: &mut BTreeMap<(ScopeGroupId, TabletId), u64>,
             group_id: ScopeGroupId|
             -> Result<()> {
                let group = self.group_topology(group_id)?;
                for tablet in group.tablets() {
                    let slots =
                        u64::from(tablet.slot_range.end_inclusive - tablet.slot_range.start) + 1;
                    *weights.entry((group_id, tablet.tablet_id)).or_default() += slots;
                }
                Ok(())
            };

        match entry.placement {
            ScopePlacement::Shared { .. } => {
                if let Some(subset) = entry.shared_macro_subset.as_deref() {
                    add_shared_subset(&mut weights, subset)?;
                }
            }
            ScopePlacement::Dedicated { group_id } => {
                add_dedicated_group(&mut weights, group_id)?;
            }
            ScopePlacement::Promoted(p) => {
                if let Some(subset) = entry.shared_macro_subset.as_deref() {
                    add_shared_subset(&mut weights, subset)?;
                }
                if include_promoted_new_group {
                    add_dedicated_group(&mut weights, p.new_group)?;
                }
            }
        }
        Ok(weights
            .into_iter()
            .filter(|(_, w)| *w > 0)
            .map(|((g, t), w)| (g, t, w))
            .collect())
    }

    /// Enumerates all logical `(scope_group, tablet_id, slot_count)` shards potentially reachable
    /// by tenant `namespace`, independent of how many shared products are registered under it.
    ///
    /// Includes all tablets of `ScopeGroupId::SHARED` (when present) plus any dedicated groups
    /// owned by scopes in `namespace`, sorted deterministically by `(scope_group, tablet_id)`.
    pub fn reachable_tablets_for_namespace(
        &self,
        namespace: &str,
    ) -> Result<Vec<(ScopeGroupId, TabletId, u64)>> {
        let mut group_ids: std::collections::BTreeSet<ScopeGroupId> =
            std::collections::BTreeSet::new();
        if self.groups.contains_key(&ScopeGroupId::SHARED) {
            group_ids.insert(ScopeGroupId::SHARED);
        }
        for &sid in self.scopes_in_namespace(namespace) {
            if let Some(entry) = self.scopes.get(&sid) {
                match entry.placement {
                    ScopePlacement::Shared { .. } => {
                        group_ids.insert(ScopeGroupId::SHARED);
                    }
                    ScopePlacement::Dedicated { group_id } => {
                        group_ids.insert(group_id);
                    }
                    ScopePlacement::Promoted(p) => {
                        group_ids.insert(ScopeGroupId::SHARED);
                        group_ids.insert(p.new_group);
                    }
                }
            }
        }
        let mut weights: BTreeMap<(ScopeGroupId, TabletId), u64> = BTreeMap::new();
        for gid in group_ids {
            let group = self.group_topology(gid)?;
            for tablet in group.tablets() {
                let slots =
                    u64::from(tablet.slot_range.end_inclusive - tablet.slot_range.start) + 1;
                *weights.entry((gid, tablet.tablet_id)).or_default() += slots;
            }
        }
        Ok(weights
            .into_iter()
            .filter(|(_, w)| *w > 0)
            .map(|((g, t), w)| (g, t, w))
            .collect())
    }

    /// Produces a new snapshot version with `old_key` renamed to `new_key` in O(1) without
    /// mutating `ScopeId`, `ScopePlacement`, macro subsets, or `ScopeGroupTopology` (`Arc`-shared zero-copy).
    pub fn rename_route_key(
        &self,
        old_key: &RouteKey,
        new_key: &RouteKey,
    ) -> Result<(Self, ScopeId)> {
        let mut next_dir = (*self.directory).clone();
        let preserved_scope_id = next_dir.rename_in_place(old_key, new_key)?;
        let next_snapshot = Self {
            catalog_version: self.catalog_version.saturating_add(1),
            directory: Arc::new(next_dir),
            scopes: Arc::clone(&self.scopes),
            groups: Arc::clone(&self.groups),
        };
        Ok((next_snapshot, preserved_scope_id))
    }

    /// Produces a new snapshot version promoting a `Shared { k }` scope to `Promoted { old_shared_k: k, new_group, switch_ts_ms }`
    /// without blocking foreground writes or moving historical `shared` blocks (Spec §4).
    pub fn promote_scope_to_dedicated(
        &self,
        scope_id: ScopeId,
        new_group_topology: ScopeGroupTopology,
        switch_ts_ms: i64,
    ) -> Result<Self> {
        let new_group = new_group_topology.scope_group();
        if new_group.is_shared() {
            return Err(RouterError::TopologyInvalid(
                "promoted dedicated group cannot be ScopeGroupId::SHARED",
            ));
        }
        let existing = self
            .scopes
            .get(&scope_id)
            .ok_or(RouterError::UnknownScopeId(scope_id))?;
        let old_k = match existing.placement {
            ScopePlacement::Shared { k } => k,
            _ => {
                return Err(RouterError::TopologyInvalid(
                    "only a Shared scope can transition to Promoted",
                ))
            }
        };
        let promoted = ScopePlacement::Promoted(PromotedScopePlacement {
            old_shared_k: old_k,
            new_group,
            switch_ts_ms,
        });
        promoted.validate()?;

        let mut next_groups = (*self.groups).clone();
        next_groups.insert(new_group, Arc::new(new_group_topology));

        let mut next_scopes = (*self.scopes).clone();
        next_scopes.insert(
            scope_id,
            CachedScopeEntry {
                placement: promoted,
                shared_macro_subset: existing.shared_macro_subset.clone(),
            },
        );

        Ok(Self {
            catalog_version: self.catalog_version.saturating_add(1),
            directory: Arc::clone(&self.directory),
            scopes: Arc::new(next_scopes),
            groups: Arc::new(next_groups),
        })
    }

    /// Resolve all group lookups once before decoding a request.
    pub fn scope_write_routes(&self, scope_id: ScopeId) -> Result<ScopeWriteRoutes<'_>> {
        let entry = self
            .scopes
            .get(&scope_id)
            .ok_or(RouterError::UnknownScopeId(scope_id))?;
        let shared = || {
            entry
                .shared_macro_subset
                .as_deref()
                .ok_or(RouterError::TopologyInvalid("missing cached macro subset"))
        };
        let (initial, shared_subset, promotion) = match entry.placement {
            ScopePlacement::Shared { .. } => (ScopeGroupId::SHARED, Some(shared()?), None),
            ScopePlacement::Dedicated { group_id } => (group_id, None, None),
            ScopePlacement::Promoted(placement) => (
                ScopeGroupId::SHARED,
                Some(shared()?),
                Some((
                    placement.switch_ts_ms,
                    self.group_topology(placement.new_group)?,
                )),
            ),
        };
        Ok(ScopeWriteRoutes {
            scope_id,
            initial: self.group_topology(initial)?,
            shared_subset,
            promotion,
        })
    }

    /// Routes one series write `(scope_id, canonical_label_bytes, at_ts_ms)` to its exact `(ScopeGroupId, SlotId, TabletRouteEntry)`.
    ///
    /// For `PromotedScopePlacement`, timestamps `>= switch_ts_ms` route to `new_group` while pre-cutover
    /// timestamps `< switch_ts_ms` route to the original `shared` macro subset, preserving exact Read-Your-Writes across `T_switch`.
    pub fn route_write_target<'a>(
        &'a self,
        scope_id: ScopeId,
        canonical_label_bytes: &[u8],
        at_ts_ms: i64,
    ) -> Result<RoutedWriteTarget<'a>> {
        let (_, target) = self
            .scope_write_routes(scope_id)?
            .resolve(canonical_label_bytes, at_ts_ms)?;
        Ok(target)
    }

    fn append_shared_subset_tablets<'a>(
        &'a self,
        subset: &[u16],
        out: &mut Vec<(ScopeGroupId, &'a TabletRouteEntry)>,
    ) -> Result<()> {
        let shared_group = self.group_topology(ScopeGroupId::SHARED)?;
        let mut last_pushed: Option<TabletId> = None;
        for &macro_id in subset {
            let start = macro_id
                .checked_mul(SLOTS_PER_MACRO_SEGMENT)
                .ok_or(RouterError::TopologyInvalid("macro_id slot overflow"))?;
            let end_inclusive = start + SLOTS_PER_MACRO_SEGMENT - 1;
            let macro_range = SlotRange::new(start, end_inclusive)?;
            for tablet in shared_group.tablets_overlapping(macro_range) {
                if last_pushed != Some(tablet.tablet_id) {
                    out.push((ScopeGroupId::SHARED, tablet));
                    last_pushed = Some(tablet.tablet_id);
                }
            }
        }
        Ok(())
    }

    /// Resolves all target tablets for `scope_id` over `effective_range` (`[start - lookback, end]`).
    ///
    /// - `Shared { k }`: returns ONLY the `k` macro-segment tablets in `ScopeGroupId::SHARED`.
    /// - `Dedicated { group_id }`: returns all tablets in `group_id`.
    /// - `Promoted { old_shared_k, new_group, switch_ts_ms }`:
    ///   - `max_ts < switch_ts_ms`: ONLY `old_shared_k` tablets in `ScopeGroupId::SHARED`;
    ///   - `min_ts >= switch_ts_ms`: ONLY tablets in `new_group`;
    ///   - `min_ts < switch_ts_ms && max_ts >= switch_ts_ms`: **exact union** of old `SHARED` subset AND `new_group`!
    pub fn resolve_query_tablets_for_scope(
        &self,
        scope_id: ScopeId,
        effective_range: TimeRange,
    ) -> Result<Vec<(ScopeGroupId, &TabletRouteEntry)>> {
        let entry = self
            .scopes
            .get(&scope_id)
            .ok_or(RouterError::UnknownScopeId(scope_id))?;

        let mut out = Vec::new();
        match entry.placement {
            ScopePlacement::Shared { .. } => {
                let subset = entry
                    .shared_macro_subset
                    .as_deref()
                    .ok_or(RouterError::TopologyInvalid("missing cached macro subset"))?;
                self.append_shared_subset_tablets(subset, &mut out)?;
            }
            ScopePlacement::Dedicated { group_id } => {
                let group = self.group_topology(group_id)?;
                for tablet in group.tablets() {
                    out.push((group_id, tablet));
                }
            }
            ScopePlacement::Promoted(p) => {
                if effective_range.min_ts < p.switch_ts_ms {
                    let subset = entry
                        .shared_macro_subset
                        .as_deref()
                        .ok_or(RouterError::TopologyInvalid("missing cached macro subset"))?;
                    self.append_shared_subset_tablets(subset, &mut out)?;
                }
                if effective_range.max_ts >= p.switch_ts_ms {
                    let group = self.group_topology(p.new_group)?;
                    for tablet in group.tablets() {
                        out.push((p.new_group, tablet));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Computes the coalesced sub-intervals within `query_range` during which ANY scope in
    /// `authorized_scopes` actually maps onto `(scope_group, tablet_id)` (RTR-DEF-4).
    ///
    /// Respects `T_switch` promotion boundaries:
    /// - For `Promoted { switch_ts_ms, .. }`, old `SHARED` macro tablets only own `[min_ts, switch_ts_ms - 1]`,
    ///   and `new_group` tablets only own `[switch_ts_ms, max_ts]`.
    pub fn owned_time_ranges_for_tablet(
        &self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        authorized_scopes: &[ScopeId],
        query_range: TimeRange,
    ) -> Vec<TimeRange> {
        let mut ranges: Vec<TimeRange> = Vec::new();
        for &scope_id in authorized_scopes {
            let Some(entry) = self.scopes.get(&scope_id) else {
                continue;
            };
            let candidate_window = match entry.placement {
                ScopePlacement::Shared { .. } => {
                    (scope_group == ScopeGroupId::SHARED).then_some(query_range)
                }
                ScopePlacement::Dedicated { group_id } => {
                    (scope_group == group_id).then_some(query_range)
                }
                ScopePlacement::Promoted(p) => {
                    if scope_group == ScopeGroupId::SHARED {
                        if p.switch_ts_ms > i64::MIN {
                            query_range.intersect(TimeRange {
                                min_ts: i64::MIN,
                                max_ts: p.switch_ts_ms - 1,
                            })
                        } else {
                            None
                        }
                    } else if scope_group == p.new_group {
                        query_range.intersect(TimeRange {
                            min_ts: p.switch_ts_ms,
                            max_ts: i64::MAX,
                        })
                    } else {
                        None
                    }
                }
            };

            let Some(sub_window) = candidate_window else {
                continue;
            };
            if let Ok(targets) = self.resolve_query_tablets_for_scope(scope_id, sub_window) {
                if targets
                    .iter()
                    .any(|&(g, t)| g == scope_group && t.tablet_id == tablet_id)
                {
                    ranges.push(sub_window);
                }
            }
        }

        if ranges.len() <= 1 {
            return ranges;
        }
        ranges.sort_unstable_by_key(|r| (r.min_ts, r.max_ts));
        let mut merged: Vec<TimeRange> = Vec::with_capacity(ranges.len());
        for r in ranges {
            if let Some(last) = merged.last_mut() {
                if i128::from(last.max_ts) + 1 >= i128::from(r.min_ts) {
                    last.max_ts = last.max_ts.max(r.max_ts);
                    continue;
                }
            }
            merged.push(r);
        }
        merged
    }

    /// Returns `true` iff `(scope_group, tablet_id)` is owned by ANY scope in `authorized_scopes`
    /// within the effective `query_range` (clipping across `T_switch`, RTR-DEF-4).
    #[inline]
    pub fn is_tablet_owned_by_any_scope(
        &self,
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        authorized_scopes: &[ScopeId],
        query_range: TimeRange,
    ) -> bool {
        !self
            .owned_time_ranges_for_tablet(scope_group, tablet_id, authorized_scopes, query_range)
            .is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topology_rejects_gaps_overlaps_duplicate_ids_and_colocated_replicas() {
        let r1 = SlotRange::new(0, 2000).expect("r1");
        let r2_gap = SlotRange::new(2002, 4095).expect("r2_gap");
        let t1 = TabletRouteEntry {
            scope_group: ScopeGroupId(1),
            tablet_id: TabletId(1),
            slot_range: r1,
            epoch: Epoch(1),
            primary: ReplicaRouteState::healthy_primary(
                NodeId(1),
                ScopeGroupId(1),
                TabletId(1),
                r1,
                Epoch(1),
                TabletSeq(1),
            ),
            secondary: None,
            retained_donors: Vec::new(),
        };
        let t2 = TabletRouteEntry {
            scope_group: ScopeGroupId(1),
            tablet_id: TabletId(2),
            slot_range: r2_gap,
            epoch: Epoch(1),
            primary: ReplicaRouteState::healthy_primary(
                NodeId(2),
                ScopeGroupId(1),
                TabletId(2),
                r2_gap,
                Epoch(1),
                TabletSeq(1),
            ),
            secondary: None,
            retained_donors: Vec::new(),
        };
        assert!(ScopeGroupTopology::new(ScopeGroupId(1), vec![t1.clone(), t2]).is_err());

        // Primary and secondary on the same node must fail validation
        let full = SlotRange::ALL;
        let colocated = TabletRouteEntry {
            scope_group: ScopeGroupId(1),
            tablet_id: TabletId(1),
            slot_range: full,
            epoch: Epoch(1),
            primary: ReplicaRouteState::healthy_primary(
                NodeId(1),
                ScopeGroupId(1),
                TabletId(1),
                full,
                Epoch(1),
                TabletSeq(1),
            ),
            secondary: Some(ReplicaRouteState::healthy_secondary(
                NodeId(1),
                ScopeGroupId(1),
                TabletId(1),
                full,
                Epoch(1),
                TabletSeq(1),
            )),
            retained_donors: Vec::new(),
        };
        assert!(ScopeGroupTopology::new(ScopeGroupId(1), vec![colocated]).is_err());
        let _ = t1;
    }

    #[test]
    fn dense_write_positions_keep_both_sides_of_a_promotion_distinct() {
        let shared = ScopeGroupId::SHARED;
        let dedicated = ScopeGroupId(7);
        let tenant = ScopeId::DEFAULT;
        let mut builder = RoutingTableBuilder::new(2);
        // Reuse the same tablet numbers. Positions must also distinguish groups.
        for group in [shared, dedicated] {
            builder.add_scope_group(
                ScopeGroupTopology::uniform(
                    group,
                    8,
                    100,
                    &[NodeId(1), NodeId(2)],
                    Epoch(3),
                    TabletSeq(6),
                )
                .unwrap(),
            );
        }
        builder
            .set_builtin_placement(
                tenant,
                ScopePlacement::Promoted(PromotedScopePlacement {
                    old_shared_k: 4,
                    new_group: dedicated,
                    switch_ts_ms: -1,
                }),
            )
            .unwrap();
        builder
            .set_builtin_placement(
                ScopeId::PLATFORM,
                ScopePlacement::Dedicated {
                    group_id: dedicated,
                },
            )
            .unwrap();
        let snapshot = builder.build().unwrap();
        let routes = snapshot.scope_write_routes(tenant).unwrap();
        let all = snapshot.scope_write_routes(ScopeId::PLATFORM).unwrap();
        assert_eq!(routes.tablet_count(), 16);
        assert_eq!(routes.shared_slots(), Some(4 * SLOTS_PER_MACRO_SEGMENT));
        assert_eq!(routes.switch_ts_ms(), Some(-1));
        assert_eq!(all.tablet_count(), 8);
        assert_eq!(all.shared_slots(), None);
        assert_eq!(all.switch_ts_ms(), None);
        let subset = snapshot.shared_macro_subset(tenant).unwrap().unwrap();
        let prefix = tenant.0.to_le_bytes();
        for len in 0..=prefix.len() {
            assert!(routes.resolve_prefixed(&prefix[..len], -2).is_err());
        }
        for index in 0..1024u32 {
            let labels = index.to_le_bytes();
            let key = [prefix, labels].concat();
            assert!(all.resolve_prefixed(&key, -1).is_err());
            for timestamp in [i64::MIN, -2, -1, i64::MAX] {
                let (position, target) = routes.resolve(&labels, timestamp).unwrap();
                assert_eq!(
                    routes.resolve_prefixed(&key, timestamp).unwrap(),
                    (position, target.clone())
                );
                let (group, base, slot) = if timestamp < -1 {
                    (
                        shared,
                        0,
                        route_shared_slot(tenant, &labels, subset, SLOTS_PER_MACRO_SEGMENT)
                            .unwrap(),
                    )
                } else {
                    (dedicated, 8, route_dedicated_slot(tenant, &labels))
                };
                assert_eq!((target.scope_group, target.slot), (group, slot));
                let topology = snapshot.group_topology(group).unwrap();
                assert_eq!(target.tablet, topology.tablet_for_slot(slot).unwrap());
                assert_eq!(target.tablet, &topology.tablets()[position - base]);
                let (index, target) = all.resolve(&labels, timestamp).unwrap();
                assert_eq!(
                    target.slot,
                    route_dedicated_slot(ScopeId::PLATFORM, &labels)
                );
                assert_eq!(target.scope_group, dedicated);
                assert_eq!(
                    target.tablet,
                    &snapshot.group_topology(dedicated).unwrap().tablets()[index]
                );
            }
        }
    }

    #[test]
    fn non_uniform_midpoint_split_tablets_route_and_overlap_accurately() {
        // Simulate an S-stage midpoint split of macro-segment 0 (`0..=127` -> `0..=63` + `64..=127`)
        let base = ScopeGroupTopology::uniform(
            ScopeGroupId::SHARED,
            32,
            1,
            &[NodeId(1), NodeId(2)],
            Epoch(1),
            TabletSeq(1),
        )
        .expect("base");
        let mut custom_tablets: Vec<TabletRouteEntry> = base.tablets()[1..].to_vec();
        let (left_r, right_r) = base.tablets()[0]
            .slot_range
            .midpoint_split()
            .expect("split");
        custom_tablets.push(TabletRouteEntry {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(900),
            slot_range: left_r,
            epoch: Epoch(2),
            primary: ReplicaRouteState::healthy_primary(
                NodeId(1),
                ScopeGroupId::SHARED,
                TabletId(900),
                left_r,
                Epoch(2),
                TabletSeq(5),
            ),
            secondary: None,
            retained_donors: Vec::new(),
        });
        custom_tablets.push(TabletRouteEntry {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(901),
            slot_range: right_r,
            epoch: Epoch(2),
            primary: ReplicaRouteState::healthy_primary(
                NodeId(2),
                ScopeGroupId::SHARED,
                TabletId(901),
                right_r,
                Epoch(2),
                TabletSeq(5),
            ),
            secondary: None,
            retained_donors: Vec::new(),
        });

        let split_topo =
            ScopeGroupTopology::new(ScopeGroupId::SHARED, custom_tablets).expect("split topo");
        assert_eq!(
            split_topo
                .tablet_for_slot(SlotId(63))
                .expect("63")
                .tablet_id,
            TabletId(900)
        );
        assert_eq!(
            split_topo
                .tablet_for_slot(SlotId(64))
                .expect("64")
                .tablet_id,
            TabletId(901)
        );
        let macro0 = split_topo.tablets_overlapping(SlotRange::new(0, 127).expect("m0"));
        assert_eq!(macro0.len(), 2);
        assert_eq!(macro0[0].tablet_id, TabletId(900));
        assert_eq!(macro0[1].tablet_id, TabletId(901));
    }

    #[test]
    fn reachable_tablets_respect_shuffle_subset_and_keep_namespace_weights_stable() {
        let mut builder = RoutingTableBuilder::new(1);
        builder.add_scope_group(
            ScopeGroupTopology::uniform(
                ScopeGroupId::SHARED,
                16,
                1,
                &[NodeId(1), NodeId(2), NodeId(3)],
                Epoch(1),
                TabletSeq::ZERO,
            )
            .expect("uniform 16"),
        );
        let s1 = ScopeId(2);
        builder
            .register_scope(
                RouteKey::parse("acme:payments").expect("rk1"),
                s1,
                ScopePlacement::Shared { k: 2 },
            )
            .expect("reg1");
        let snap1 = builder.clone().build().expect("snap1");

        // Scope s1 has k=2 macro-segments -> 256 total reachable slots across at most 2 tablets.
        let s1_reachable = snap1.reachable_tablets_for_scope(s1).expect("s1 reachable");
        assert!(!s1_reachable.is_empty());
        assert!(s1_reachable.len() <= 2);
        let total_slots: u64 = s1_reachable.iter().map(|(_, _, w)| *w).sum();
        assert_eq!(total_slots, 256);

        // Namespace "acme" enumerates all 16 tablets of SHARED (4096 slots).
        let ns_before = snap1
            .reachable_tablets_for_namespace("acme")
            .expect("ns before");
        assert_eq!(ns_before.len(), 16);
        assert_eq!(ns_before.iter().map(|(_, _, w)| *w).sum::<u64>(), 4096);

        // Registering another shared product in "acme" must NOT alter namespace tablet weights!
        builder
            .register_scope(
                RouteKey::parse("acme:orders").expect("rk2"),
                ScopeId(3),
                ScopePlacement::Shared { k: 4 },
            )
            .expect("reg2");
        let snap2 = builder.build().expect("snap2");
        let ns_after = snap2
            .reachable_tablets_for_namespace("acme")
            .expect("ns after");
        assert_eq!(ns_before, ns_after);
    }
}
