// SPDX-License-Identifier: Apache-2.0

use super::*;
use hashbrown::hash_map::Entry as FastEntry;
use hashbrown::{HashMap as FastHashMap, HashSet as FastHashSet};
use hourwing_router::CardinalityCost;
use hourwing_tablet_contract::MonoMillis;
use std::time::{SystemTime, UNIX_EPOCH};

const ACTIVE_WINDOW_MS: i64 = 2 * 60 * 60 * 1000;
const EXPIRY_BUCKET_MS: i64 = 60 * 1000;
type Identity = (TabletId, SeriesId);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CardinalityConfig {
    pub scopes: BTreeMap<String, CardinalityLimits>,
    pub tenants: BTreeMap<String, CardinalityLimits>,
}

impl CardinalityConfig {
    pub(crate) fn validate(&self) -> Result<(), String> {
        for scope in self.scopes.keys() {
            if scope != "default" && scope != "platform" {
                RouteKey::parse_user_key(scope)
                    .map_err(|e| format!("cardinality scope {scope:?}: {e}"))?;
            }
        }
        for namespace in self.tenants.keys() {
            let key = RouteKey::parse_user_key(namespace)
                .map_err(|e| format!("cardinality tenant {namespace:?}: {e}"))?;
            if key.subkey().is_some() {
                return Err(format!(
                    "cardinality tenant {namespace:?} must be a namespace"
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CardinalityLimits {
    max_active_series: Option<u64>,
    max_new_series_per_hour: Option<u64>,
    new_series_burst: Option<u64>,
}

impl CardinalityLimits {
    fn apply(self, defaults: QuotaLimits) -> QuotaLimits {
        QuotaLimits {
            max_active_series: self.max_active_series.unwrap_or(defaults.max_active_series),
            max_new_series_per_hour: self
                .max_new_series_per_hour
                .unwrap_or(defaults.max_new_series_per_hour),
            new_series_burst: self.new_series_burst.unwrap_or(defaults.new_series_burst),
            ..defaults
        }
    }
}

pub(crate) struct PrimaryCardinality {
    config: CardinalityConfig,
    defaults: QuotaLimits,
    enforcer: QuotaEnforcer,
    empty_at: Option<MonoMillis>,
    active: FastHashMap<Identity, (ScopeId, i64)>,
    expiry: BTreeMap<i64, FastHashSet<Identity>>,
    active_by_scope: FastHashMap<ScopeId, u64>,
    active_by_tablet: FastHashMap<TabletId, u64>,
    /// In-flight reservations across concurrent disjoint-tablet primary write groups so
    /// per-scope and per-tenant quotas remain strictly enforced while WAL flushes run in parallel.
    in_flight_by_scope: FastHashMap<ScopeId, Projected>,
    wall_ms: i64,
}

impl PrimaryCardinality {
    pub(crate) fn new(
        defaults: QuotaLimits,
        config: CardinalityConfig,
        empty_at: Option<MonoMillis>,
    ) -> Self {
        Self {
            config,
            defaults,
            enforcer: QuotaEnforcer::new(defaults),
            empty_at,
            active: FastHashMap::new(),
            expiry: BTreeMap::new(),
            active_by_scope: FastHashMap::new(),
            active_by_tablet: FastHashMap::new(),
            in_flight_by_scope: FastHashMap::new(),
            wall_ms: 0,
        }
    }

    pub(super) fn recover(&mut self, pool: &PersistentTabletPool<RealFs, SystemMonoClock>) {
        self.expire();
        pool.visit_primary_series_since(
            self.wall_ms - ACTIVE_WINDOW_MS - EXPIRY_BUCKET_MS,
            |tablet, scope, id, ts| {
                let expiry = expiry_of(ts);
                if expiry > self.wall_ms {
                    self.mark_active((tablet, id), scope, expiry);
                }
            },
        );
    }

    // A returning old primary may have recovered these identities from its disk.
    // Fencing or installing it as a secondary transfers accounting to the new primary.
    pub(super) fn forget_tablets(&mut self, tablets: &FastHashSet<TabletId>) {
        for tablet in tablets {
            self.active_by_tablet.remove(tablet);
        }
        self.active.retain(|id, (scope, expiry)| {
            if !tablets.contains(&id.0) {
                return true;
            }
            if let Some(bucket) = self.expiry.get_mut(expiry) {
                bucket.remove(id);
            }
            if let FastEntry::Occupied(mut count) = self.active_by_scope.entry(*scope) {
                *count.get_mut() -= 1;
                if *count.get() == 0 {
                    count.remove();
                }
            }
            false
        });
        self.expiry.retain(|_, bucket| !bucket.is_empty());
    }

    pub(crate) fn active_series_total(&self) -> u64 {
        self.active.len() as u64
    }

    pub(super) fn tablet_loads(&self) -> BTreeMap<u64, u64> {
        self.active_by_tablet
            .iter()
            .map(|(id, &count)| (id.0, count))
            .collect()
    }

    pub(crate) fn active_series_by_scope(&self) -> BTreeMap<u32, u64> {
        self.active_by_scope
            .iter()
            .filter(|(_, &count)| count > 0)
            .map(|(scope, &count)| (scope.0, count))
            .collect()
    }

    pub(in crate::runtime) fn expire(&mut self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        self.wall_ms = self
            .wall_ms
            .max(i64::try_from(now.as_millis()).unwrap_or(i64::MAX));
        while self
            .expiry
            .first_key_value()
            .is_some_and(|(&expiry, _)| expiry <= self.wall_ms)
        {
            let Some((_, identities)) = self.expiry.pop_first() else {
                break;
            };
            for identity in identities {
                if let Some((scope, _)) = self.active.remove(&identity) {
                    if let FastEntry::Occupied(mut count) = self.active_by_tablet.entry(identity.0)
                    {
                        *count.get_mut() -= 1;
                        if *count.get() == 0 {
                            count.remove();
                        }
                    }
                    if let FastEntry::Occupied(mut count) = self.active_by_scope.entry(scope) {
                        *count.get_mut() -= 1;
                        if *count.get() == 0 {
                            count.remove();
                        }
                    }
                }
            }
        }
    }

    fn mark_active(&mut self, id: Identity, scope: ScopeId, expiry: i64) {
        match self.active.entry(id) {
            FastEntry::Occupied(mut entry) => {
                let (_, previous) = *entry.get();
                if expiry <= previous {
                    return;
                }
                entry.insert((scope, expiry));
                if let Some(bucket) = self.expiry.get_mut(&previous) {
                    bucket.remove(&id);
                    if bucket.is_empty() {
                        self.expiry.remove(&previous);
                    }
                }
            }
            FastEntry::Vacant(entry) => {
                entry.insert((scope, expiry));
                *self.active_by_scope.entry(scope).or_default() += 1;
                *self.active_by_tablet.entry(id.0).or_default() += 1;
            }
        }
        self.expiry.entry(expiry).or_default().insert(id);
    }

    pub(in crate::runtime) fn change(
        &self,
        id: Identity,
        new: bool,
        ts: i64,
    ) -> Option<SeriesChange> {
        let expiry = expiry_of(ts);
        let active_until = (expiry > self.wall_ms
            && self
                .active
                .get(&id)
                .is_none_or(|&(_, current)| expiry > current))
        .then_some(expiry);
        (new || active_until.is_some()).then_some(SeriesChange {
            id,
            new,
            active_until,
        })
    }
}

// A series with max sample time T is active until T + 2h, rounded up to a minute.
// This conservatively keeps an identity for up to one extra minute. Future samples
// count on admission; backfill older than the window uses only the new-series bucket.
// The unit is a storage identity (tablet and SeriesID), including any physical aliases.
fn expiry_of(ts: i64) -> i64 {
    let end = ts.saturating_add(ACTIVE_WINDOW_MS);
    if end.rem_euclid(EXPIRY_BUCKET_MS) == 0 {
        end
    } else {
        end.saturating_add(EXPIRY_BUCKET_MS - end.rem_euclid(EXPIRY_BUCKET_MS))
    }
}

pub(in crate::runtime) struct SeriesChange {
    id: Identity,
    new: bool,
    active_until: Option<i64>,
}

#[derive(Default, Clone, Copy)]
struct Projected {
    active: u64,
    new: u64,
}

/// Preview the whole node WAL group against a single view of the local buckets.
/// Settlement charges only fresh, locally durable receipts. The primary still owes
/// replication for a durable tail, so an RPC failure never refunds that tail's charge.
#[derive(Default)]
pub(in crate::runtime) struct CardinalityGroup {
    new: FastHashSet<Identity>,
    active: FastHashSet<Identity>,
    by_scope: FastHashMap<ScopeId, Projected>,
}

impl CardinalityGroup {
    pub(in crate::runtime) fn reserve(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        changes: &[SeriesChange],
        now: MonoMillis,
    ) -> Result<(), ClusterHttpError> {
        let mut delta = Projected::default();
        for change in changes {
            delta.new += u64::from(change.new && !self.new.contains(&change.id));
            delta.active += u64::from(
                change.active_until.is_some()
                    && !state.active.contains_key(&change.id)
                    && !self.active.contains(&change.id),
            );
        }
        if delta.new == 0 && delta.active == 0 {
            return Ok(());
        }
        let route = snapshot.resolve_route_key(scope);
        if route.is_none() && !scope.is_reserved() {
            return Err(ClusterHttpError::unavailable(
                "primary quota route unavailable",
            ));
        }
        let ns = route
            .filter(|key| !key.is_reserved_system_namespace())
            .map(RouteKey::namespace);
        let scope_key = if scope == ScopeId::DEFAULT {
            Some("default")
        } else {
            route.map(RouteKey::as_str)
        };
        let scope_limits = scope_key
            .and_then(|key| state.config.scopes.get(key))
            .copied()
            .unwrap_or_default()
            .apply(state.defaults);
        let tenant_limits = ns.map(|ns| {
            (
                ns,
                state
                    .config
                    .tenants
                    .get(ns)
                    .copied()
                    .unwrap_or_default()
                    .apply(state.defaults),
            )
        });
        state
            .enforcer
            .init_cardinality(scope, scope_limits, tenant_limits, state.empty_at);

        let cost_for = |scopes: &[ScopeId]| {
            let mut active = delta.active;
            let mut new_series = delta.new;
            for scope in scopes {
                // `state.in_flight_by_scope` already includes `self.by_scope` as well as any
                // concurrent primary write workers currently flushing WAL outside the lock.
                let pending = state
                    .in_flight_by_scope
                    .get(scope)
                    .copied()
                    .unwrap_or_default();
                active += pending.active + state.active_by_scope.get(scope).copied().unwrap_or(0);
                new_series += pending.new;
            }
            CardinalityCost {
                projected_active: (delta.active != 0).then_some(active),
                new_series,
            }
        };
        state
            .enforcer
            .check_cardinality(
                scope,
                cost_for(&[scope]),
                ns.map(|ns| (ns, cost_for(snapshot.scopes_in_namespace(ns)))),
                now,
            )
            .map_err(|error| {
                ClusterHttpError::from_client_error(error.to_client_response(
                    ViewerPrivilege::Tenant {
                        authorized_scopes: &[scope],
                    },
                ))
            })?;
        let total = self.by_scope.entry(scope).or_default();
        total.new += delta.new;
        total.active += delta.active;
        let in_flight = state.in_flight_by_scope.entry(scope).or_default();
        in_flight.new += delta.new;
        in_flight.active += delta.active;
        for change in changes {
            if change.new {
                self.new.insert(change.id);
            }
            if change.active_until.is_some() && !state.active.contains_key(&change.id) {
                self.active.insert(change.id);
            }
        }
        Ok(())
    }

    pub(in crate::runtime) fn release_reservations(&mut self, state: &mut PrimaryCardinality) {
        for (scope, reserved) in self.by_scope.drain() {
            if let FastEntry::Occupied(mut entry) = state.in_flight_by_scope.entry(scope) {
                let cur = entry.get_mut();
                cur.new = cur.new.saturating_sub(reserved.new);
                cur.active = cur.active.saturating_sub(reserved.active);
                if cur.new == 0 && cur.active == 0 {
                    entry.remove();
                }
            }
        }
    }

    pub(in crate::runtime) fn settle(
        &mut self,
        state: &mut PrimaryCardinality,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        changes: Vec<SeriesChange>,
        now: MonoMillis,
    ) {
        let mut new = 0;
        for change in changes {
            new += u64::from(change.new && self.new.remove(&change.id));
            if let Some(expiry) = change.active_until {
                state.mark_active(change.id, scope, expiry);
            }
        }
        if new != 0 {
            let tenant = snapshot
                .resolve_route_key(scope)
                .filter(|key| !key.is_reserved_system_namespace())
                .map(RouteKey::namespace);
            state.enforcer.record_new_series(scope, tenant, new, now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fencing_then_expiry_removes_each_tablet_identity_once() {
        let mut card = PrimaryCardinality::new(QuotaLimits::default(), Default::default(), None);
        card.expire();
        let expiry = card.wall_ms + ACTIVE_WINDOW_MS;
        let tid = TabletId(1);
        let scope = ScopeId(7);
        card.mark_active((tid, SeriesId(1)), scope, expiry);
        card.mark_active((tid, SeriesId(2)), ScopeId(8), expiry);
        card.mark_active((TabletId(2), SeriesId(1)), scope, expiry);
        assert_eq!(card.tablet_loads(), BTreeMap::from([(1, 2), (2, 1)]));
        let demoted = FastHashSet::from([tid]);
        card.forget_tablets(&demoted);
        card.forget_tablets(&demoted);
        assert_eq!(card.tablet_loads(), BTreeMap::from([(2, 1)]));
        assert_eq!(card.active_series_total(), 1);
        assert_eq!(
            card.active_series_by_scope(),
            BTreeMap::from([(scope.0, 1)])
        );
        // Reusing the fenced identity in another scope must not inherit its old expiry.
        card.mark_active((tid, SeriesId(1)), ScopeId(8), expiry + 60_000);
        card.wall_ms = expiry;
        card.expire();
        assert_eq!(card.active_series_total(), 1);
        assert_eq!(card.active_series_by_scope(), BTreeMap::from([(8, 1)]));
        assert_eq!(card.tablet_loads(), BTreeMap::from([(1, 1)]));
    }
}
