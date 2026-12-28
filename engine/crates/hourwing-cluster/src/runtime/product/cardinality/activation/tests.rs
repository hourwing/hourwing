// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::control_plane::quota_ledger::{CpBudgetKey, QuotaLedgerCommand, QuotaLedgerReply};
use crate::control_plane::{
    CpReplicatedCatalog, CpRequest, CpResponse, OpenRaftCluster, OpenRaftClusterConfig,
};
use crate::version::{VersionRange, A1_QUOTA_CLUSTER_VERSION, FIRST_CLUSTER_VERSION};
use hourwing_tablet_contract::SimClock;
use std::sync::OnceLock;

const PRODUCT: &str = "acme:hard-cap";
const A: &str = "nslim:prod-a";
const B: &str = "nslim:prod-b";
const PROMOTED: &str = "dedicated:metrics";
const HOT: CpShardId = CpShardId {
    scope_group: 0,
    tablet_id: 1,
};
const COLD: CpShardId = CpShardId {
    scope_group: 0,
    tablet_id: 2,
};
const NOW: MonoMillis = MonoMillis(1000);

#[derive(Clone)]
struct View {
    routing: Arc<RoutingTableSnapshot>,
    catalog: CpReplicatedCatalog,
}

// Capture the real committed directory and RF=2 placements on either side of the barrier.
// Subsequent commands run on private catalog copies only, never on a product node.
fn views() -> &'static (View, View) {
    static VIEWS: OnceLock<(View, View)> = OnceLock::new();
    VIEWS.get_or_init(|| {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let clocks = nodes
            .into_iter()
            .map(|id| (id, clock.clone() as Arc<dyn Clock>))
            .collect();
        let specs = crate::runtime::build_uniform_shared_specs(3, 2).unwrap();
        let config = OpenRaftClusterConfig {
            cluster_versions: VersionRange {
                min: FIRST_CLUSTER_VERSION,
                max: A1_QUOTA_CLUSTER_VERSION,
            },
            ..Default::default()
        };
        let cluster =
            OpenRaftCluster::bootstrap_three_voter(config, clocks, &nodes, 32, &specs).unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
        for key in [PRODUCT, A, B] {
            leader
                .ensure_route_key(&RouteKey::parse_user_key(key).unwrap())
                .unwrap();
        }
        let allocation = leader
            .propose(CpRequest::EnsureRouteKey {
                route_key: PROMOTED.into(),
                shared_k: Some(1),
            })
            .unwrap();
        let CpResponse::ScopeAllocated { scope_id, .. } = allocation else {
            panic!("unexpected route allocation {allocation:?}")
        };
        let mut dedicated = crate::runtime::build_uniform_shared_specs(3, 1).unwrap();
        dedicated[0].scope_group = ScopeGroupId(7);
        dedicated[0].tablet_id = TabletId(3);
        leader
            .promote_scope_to_dedicated(ScopeId(scope_id), ScopeGroupId(7), 0, dedicated)
            .unwrap();
        let capture = || {
            let routing = leader.current_routing_snapshot(clock.now()).unwrap();
            let catalog = leader.store().catalog_snapshot();
            assert_eq!(routing.catalog_version(), catalog.catalog_version);
            View { routing, catalog }
        };
        let mixed = capture();
        assert_eq!(mixed.catalog.cluster_version, FIRST_CLUSTER_VERSION);
        for id in nodes {
            leader.record_build(id, cluster.voter(id).unwrap().build_report());
        }
        assert_eq!(
            leader.raise_cluster_version_if_ready().unwrap(),
            Some(A1_QUOTA_CLUSTER_VERSION)
        );
        let raised = capture();
        cluster.shutdown().unwrap();
        (mixed, raised)
    })
}

fn state(active: u64, burst: u64, rate: u64) -> RwLock<PrimaryCardinality> {
    let limits = json!({
        "max_active_series": active,
        "new_series_burst": burst,
        "max_new_series_per_hour": rate,
    });
    let config: CardinalityConfig = serde_json::from_value(json!({
        "scopes": {(PRODUCT): limits, "default": {"max_active_series": 1}},
        "tenants": {"nslim": limits},
    }))
    .unwrap();
    config.validate().unwrap();
    let defaults = ClusterRuntimeConfig::new("").quota_limits;
    RwLock::new(PrimaryCardinality::new(defaults, config, None))
}

impl View {
    fn scope(&self, route: &str) -> ScopeId {
        self.routing
            .resolve_scope_id(&RouteKey::parse_user_key(route).unwrap())
            .unwrap()
    }

    fn inspect(&self, card: &RwLock<PrimaryCardinality>, scope: ScopeId) -> BlockedActivation {
        inspect(
            card,
            &self.routing,
            scope,
            NodeId(1),
            self.catalog.cluster_version,
            self.catalog.quota_ledger.as_ref(),
        )
        .unwrap()
    }

    fn apply(&mut self, req: CpRequest) -> CpResponse {
        let nodes = BTreeSet::from([1, 2, 3]);
        self.catalog.apply_entry(req, &nodes, &nodes)
    }

    fn commit(&mut self, op: QuotaLedgerCommand) -> QuotaLedgerReply {
        let reply = self.apply(CpRequest::QuotaLedgerOp(op));
        let CpResponse::QuotaLedger(reply) = reply else {
            panic!("quota command failed with {reply:?}")
        };
        self.catalog
            .quota_ledger
            .as_ref()
            .unwrap()
            .verify_invariants()
            .unwrap();
        reply
    }

    // PublishPolicy replaces the whole table. Build every entry from the same preflight
    // as the product, including unconfigured routes and each sibling namespace just once.
    fn publication(&self, card: &RwLock<PrimaryCardinality>) -> QuotaLedgerCommand {
        let mut policies = BTreeMap::new();
        for scope in self.routing.all_registered_scopes() {
            for audit in self.inspect(card, scope).budgets {
                if let Some(old) = policies.insert(audit.policy.key.clone(), audit.policy.clone()) {
                    assert_eq!(old, audit.policy);
                }
            }
        }
        QuotaLedgerCommand::PublishPolicy {
            expected_policy_version: self
                .catalog
                .quota_ledger
                .as_ref()
                .map_or(0, |l| l.policy_version),
            policies: policies.into_values().collect(),
        }
    }
}

fn reserve(
    card: &mut PrimaryCardinality,
    view: &View,
    scope: ScopeId,
    id: u64,
) -> Result<(CardinalityGroup, Vec<SeriesChange>), ClusterHttpError> {
    let changes = vec![card
        .for_tablet(TabletId(1))
        .change(SeriesId(id), true, card.current_wall_ms())
        .unwrap()];
    let mut group = CardinalityGroup::default();
    group.reserve(card, &view.routing, scope, &changes, NOW)?;
    Ok((group, changes))
}

#[test]
fn committed_routes_match_static_slices_and_mixed_version_hard_ceilings() {
    let (old, next) = views();
    let mut v1 = old.clone();
    let mut card = state(4, 4, 6);
    let product = old.scope(PRODUCT);
    let a = old.scope(A);
    let b = old.scope(B);
    let cmd = old.publication(&card);
    assert!(matches!(
        v1.apply(CpRequest::QuotaLedgerOp(cmd)),
        CpResponse::Rejected(_)
    ));
    assert!(v1.catalog.quota_ledger.is_none());
    assert!(old
        .inspect(&card, product)
        .gaps
        .contains(&Gap::ClusterVersionTooOld));
    let builtin = next.inspect(&card, ScopeId::DEFAULT);
    assert_eq!(builtin.budgets.len(), 1);
    assert_eq!(builtin.budgets[0].policy.limits.active, 1);
    assert_eq!(next.inspect(&card, ScopeId::PLATFORM).budgets.len(), 1);
    for scope in [product, a, b] {
        let audit = next.inspect(&card, scope);
        assert!(audit.gaps.contains(&Gap::NoAtomicStaticHandoff));
        assert!(!audit.gaps.contains(&Gap::ClusterVersionTooOld));
        assert_eq!(audit.budgets.len(), 2);
        for check in &audit.budgets {
            assert!(check.gaps.contains(&Gap::MissingPolicy));
            assert_eq!(check.shards.len(), 2);
            assert!(check.shards[&COLD].local.is_none());
            assert!(check.shards[&HOT]
                .local
                .as_ref()
                .unwrap()
                .materialized
                .is_none());
            let key = from_cp_budget_key(&check.policy.key);
            let limits = QuotaLimits {
                max_active_series: check.policy.limits.active,
                new_series_burst: check.policy.limits.burst,
                max_new_series_per_hour: check.policy.limits.rate_per_hour,
                ..card.get_mut().defaults()
            };
            for (&id, shard) in &check.shards {
                assert_eq!(shard.weight, 2048);
                let (slice, count) = card.get_mut().resolve_shard_budget(
                    &next.routing,
                    &key,
                    limits,
                    from_cp_shard(id),
                );
                assert_eq!(count, 2);
                assert_eq!(amounts(slice), shard.static_grant);
            }
        }
    }
    assert_eq!(
        next.inspect(&card, a).budgets[0].policy.limits.active,
        2_000_000
    );
    assert_eq!(
        next.inspect(&card, a).budgets[1],
        next.inspect(&card, b).budgets[1]
    );

    // Two product slots and two shared namespace slots are all this half can spend.
    let mut groups = Vec::new();
    for (i, scope) in [product, product, a, b].into_iter().enumerate() {
        let (group, _) = reserve(card.get_mut(), old, scope, i as u64 + 1).unwrap();
        groups.push(group);
    }
    for view in [old, next] {
        for (scope, index) in [(product, 0), (a, 1), (b, 1)] {
            let audit = view.inspect(&card, scope);
            let check = &audit.budgets[index];
            assert!(check.gaps.contains(&Gap::LocalReservations));
            let charged = check.shards[&HOT].local.as_ref().unwrap();
            assert_eq!(charged.charges.pending_active, 2);
            assert_eq!(charged.charges.pending_new, 2);
            assert_eq!(charged.held_tokens, 2);
            assert_eq!(charged.free_burst_units, Some(0));
            assert_eq!(charged.materialized, Some(check.shards[&HOT].static_grant));
            let err = reserve(card.get_mut(), view, scope, 99).err().unwrap();
            assert_eq!(err.status_code, 429);
        }
    }
    assert!(card.get_mut().a1_shard_overrides.is_empty());
    assert!(!card.get_mut().a1_state.is_active());
    for mut group in groups {
        group.release_reservations(card.get_mut());
    }
    assert_eq!(
        next.inspect(&card, a).budgets[1].local_totals,
        Charges::default()
    );
}

#[test]
fn inspection_never_replenishes_a_spent_zero_refill_burst() {
    let (old, next) = views();
    for (route, retry, index) in [(PRODUCT, PRODUCT, 0), (A, B, 1)] {
        let mut card = state(16, 2, 0);
        let scope = old.scope(route);
        let (mut group, changes) = reserve(card.get_mut(), old, scope, 1).unwrap();
        group.settle(card.get_mut(), &old.routing, scope, changes, NOW);
        group.release_reservations(card.get_mut());
        for view in [old, next] {
            let probe = view.scope(retry);
            let audit = view.inspect(&card, probe);
            let hot = &audit.budgets[index].shards[&HOT];
            let local = hot.local.as_ref().unwrap();
            assert_eq!(local.free_burst_units, Some(0));
            assert_eq!(local.held_tokens, 0);
            assert!(local.charges.active < hot.static_grant.active);
            let rejected = reserve(card.get_mut(), view, probe, 2).err().unwrap();
            assert_eq!(rejected.status_code, 429);
        }
    }
}

#[test]
fn publication_and_partial_allocation_expose_a_still_spendable_static_shard() {
    let mut v = views().1.clone();
    let mut card = state(16, 40, 600);
    let scope = v.scope(PRODUCT);
    let publish = v.publication(&card);
    let batch = v.apply(CpRequest::Batch(vec![CpRequest::QuotaLedgerOp(
        publish.clone(),
    )]));
    assert!(matches!(batch, CpResponse::Batch(r) if matches!(r[0], CpResponse::Rejected(_))));
    assert!(v.catalog.quota_ledger.is_none());
    v.commit(publish.clone());
    let first = v.inspect(&card, scope);
    let check = &first.budgets[0];
    assert_eq!(check.ledger_idle, check.policy.limits);
    assert_eq!(check.unaccounted_static, check.policy.limits);
    assert!(check.gaps.contains(&Gap::UnaccountedStaticSlice));
    assert!(matches!(
        v.apply(CpRequest::QuotaLedgerOp(publish)),
        CpResponse::Rejected(_)
    ));
    assert_eq!(v.inspect(&card, scope), first);

    // An isolated counterexample. Reconcile only the published table. Reactivating known
    // series charges L but no new-series tokens. The failed reservation itself supplies
    // the demand, including the actual dimension the writer would request on RPC 38.
    let hot_node = card.get_mut();
    hot_node.reconcile_from_a1_ledger(
        v.catalog.cluster_version,
        v.catalog.quota_ledger.as_ref(),
        &BTreeSet::from([TabletId(1)]),
        NOW,
    );
    let renewals = |tablet, n| {
        (1..=n)
            .map(|id| SeriesChange {
                id: (TabletId(tablet), SeriesId(id)),
                new: false,
                active_until: Some(i64::MAX),
                label_span: None,
            })
            .collect::<Vec<_>>()
    };
    let hot_batch = renewals(1, check.policy.limits.active);
    let mut group = CardinalityGroup::default();
    let denied = group
        .reserve(hot_node, &v.routing, scope, &hot_batch, NOW)
        .unwrap_err();
    assert_eq!(denied.status_code, 429);
    let (key, target, requested) = hot_node.a1_state.borrow_queue.drain_batch(1).pop().unwrap();
    assert_eq!(requested.active, check.policy.limits.active);
    assert_eq!((requested.burst, requested.rate_per_hour), (0, 0));
    let grant = scheduler::build_borrow_command(
        v.catalog.cluster_version,
        v.catalog.quota_ledger.as_ref(),
        first.policy_version,
        to_cp_budget_key(&key),
        to_cp_shard(target),
        check.shards[&HOT].epoch.0,
        requested,
        Some(hot_node.a1_state.local_boot_id.clone()),
        &BTreeSet::new(),
    )
    .unwrap();
    let granted = v.commit(grant.clone());
    assert_eq!(v.commit(grant), granted);
    let QuotaLedgerReply::AllocationUpdated { issued, .. } = granted else {
        panic!("expected an idle allocation, got {granted:?}")
    };
    hot_node.apply_a1_shard_budget(key, target, scheduler::amounts_to_slice(issued), NOW);
    group
        .reserve(hot_node, &v.routing, scope, &hot_batch, NOW)
        .unwrap();
    let mut cold_node = state(16, 40, 600);
    let cold_batch = renewals(2, check.shards[&COLD].static_grant.active);
    let mut cold_group = CardinalityGroup::default();
    cold_group
        .reserve(cold_node.get_mut(), &v.routing, scope, &cold_batch, NOW)
        .unwrap();
    let partial = v.inspect(&card, scope);
    let hot = &partial.budgets[0];
    assert_eq!(hot.ledger_idle.active, 0);
    assert_eq!(hot.unaccounted_static.active, 8);
    assert_eq!(hot.unaccounted_static.burst, 40);
    assert_eq!(hot.unaccounted_static.rate_per_hour, 600);
    assert_eq!(hot.ledger_idle.burst, hot.policy.limits.burst);
    assert_eq!(
        hot.ledger_idle.rate_per_hour,
        hot.policy.limits.rate_per_hour
    );
    assert!(hot.gaps.contains(&Gap::AllocationMismatch));
    assert!(hot.gaps.contains(&Gap::UnaccountedStaticSlice));
    assert!(hot.gaps.contains(&Gap::InitialBurstAlreadyBound));
    assert_eq!(hot.shards[&HOT].issued, Some(requested));
    assert!(hot.shards[&COLD].issued.is_none());
    let cold = inspect(
        &cold_node,
        &v.routing,
        scope,
        NodeId(2),
        v.catalog.cluster_version,
        v.catalog.quota_ledger.as_ref(),
    )
    .unwrap();
    let reserved = hot.local_totals.pending_active + cold.budgets[0].local_totals.pending_active;
    assert_eq!(reserved, 24);
    assert!(reserved > hot.policy.limits.active);
    group.release_reservations(card.get_mut());
    cold_group.release_reservations(cold_node.get_mut());
}

#[test]
fn even_exact_initial_slices_have_no_atomic_handoff_or_restart_proof() {
    let mut v = views().1.clone();
    let mut card = state(17, 5, 13);
    let scope = v.scope(A);
    v.commit(QuotaLedgerCommand::AdvanceMinEffectiveMinute { minute: 100 });
    let empty = v.inspect(&card, scope);
    assert!(empty.budgets[1].gaps.contains(&Gap::MissingPolicy));
    let publish = v.publication(&card);
    v.commit(publish);
    let initial = v.inspect(&card, scope);
    assert_eq!(
        initial.budgets[1].policy.key,
        CpBudgetKey::Namespace("nslim".into())
    );
    for check in &initial.budgets {
        let mut sum = CpQuotaAmounts::default();
        for (&to, shard) in &check.shards {
            let amount = shard.static_grant;
            sum = sum.checked_add(amount).unwrap();
            v.commit(QuotaLedgerCommand::AllocateFromIdle {
                policy_version: initial.policy_version,
                key: check.policy.key.clone(),
                to,
                amount,
                boot_id: None,
            });
        }
        assert_eq!(sum, check.policy.limits);
    }
    let exact = v.inspect(&card, scope);
    for check in &exact.budgets {
        assert_eq!(check.issued, check.policy.limits);
        assert!(check.unaccounted_static.is_zero());
        assert!(check.ledger_idle.is_zero());
        assert!(check.gaps.is_empty(), "{check:?}");
    }
    assert!(exact.gaps.contains(&Gap::NoAtomicStaticHandoff));
    assert!(exact.gaps.contains(&Gap::UnverifiedPrimaryDrain));
    assert!(exact.gaps.contains(&Gap::UnverifiedBucketContinuity));

    // Recovery consumes the committed amounts without manufacturing a new burst.
    let primaries = BTreeSet::from([TabletId(1)]);
    let before = v.catalog.quota_ledger.clone();
    card.get_mut().on_tablets_promoted(&primaries, NOW);
    assert!(v.inspect(&card, scope).gaps.contains(&Gap::StaleLocalView));
    card.get_mut().reconcile_from_a1_ledger(
        v.catalog.cluster_version,
        before.as_ref(),
        &primaries,
        NOW,
    );
    let mut recovered = v.inspect(&card, scope);
    assert!(!recovered.gaps.contains(&Gap::StaleLocalView));
    assert!(recovered.gaps.contains(&Gap::NoAtomicStaticHandoff));
    for check in &recovered.budgets {
        assert!(check.gaps.contains(&Gap::LocalOverride));
        assert_eq!(
            check.shards[&HOT].local.as_ref().unwrap().free_burst_units,
            Some(0)
        );
    }
    recovered.check_local_fences(&v.routing, NodeId(1), &TabletFenceSnapshot::default());
    assert!(recovered.budgets[1]
        .gaps
        .contains(&Gap::StaleOwnerOrGeneration));

    // Limits can change on restart. Publishing a smaller table does not shrink old grants.
    let tightened = state(8, 2, 6);
    assert!(v.inspect(&tightened, scope).budgets[1]
        .gaps
        .contains(&Gap::PolicyMismatch));
    let shrink = v.publication(&tightened);
    v.commit(shrink);
    let stale = v.inspect(&card, scope);
    assert!(stale.gaps.contains(&Gap::StaleLocalView));
    assert!(stale.budgets[1].gaps.contains(&Gap::AllocationMismatch));
    let stale_grant = QuotaLedgerCommand::AllocateFromIdle {
        policy_version: initial.policy_version,
        key: initial.budgets[1].policy.key.clone(),
        to: COLD,
        amount: initial.budgets[1].shards[&COLD].static_grant,
        boot_id: None,
    };
    assert!(matches!(v.apply(CpRequest::QuotaLedgerOp(stale_grant)),
        CpResponse::Rejected(reason) if reason.contains("stale policy_version")));
}

#[test]
fn pending_idle_and_donor_capacity_have_distinct_custody_and_survive_replay() {
    let mut v = views().1.clone();
    let card = state(16, 40, 600);
    let scope = v.scope(B);
    let publish = v.publication(&card);
    v.commit(publish);
    let audit = v.inspect(&card, scope);
    let ns = &audit.budgets[1];
    let half = ns.shards[&HOT].static_grant;
    let key = ns.policy.key.clone();
    let unbound = QuotaLedgerCommand::AllocateFromIdle {
        policy_version: audit.policy_version,
        key: key.clone(),
        to: HOT,
        amount: half,
        boot_id: None,
    };
    v.commit(unbound.clone());
    // With no boot binding, a retry consumes the *other* half, even for the same target.
    let mut retry = v.clone();
    retry.commit(unbound);
    let replayed = retry.inspect(&card, scope);
    assert_eq!(replayed.budgets[1].unaccounted_static, half);
    assert!(replayed.budgets[1].ledger_idle.is_zero());
    assert!(replayed.budgets[1]
        .gaps
        .contains(&Gap::NotInitialGeneration));
    for (from, epoch, generation) in [
        (CpTransferParty::IdlePool, 0, 0),
        (CpTransferParty::Shard(HOT), ns.shards[&HOT].epoch.0, 1),
    ] {
        v.commit(QuotaLedgerCommand::BeginTransfer {
            policy_version: audit.policy_version,
            key: key.clone(),
            from,
            to: COLD,
            source_owner_epoch: epoch,
            expected_source_generation: generation,
            amount: half,
        });
    }
    let pending = v.inspect(&card, scope);
    let check = &pending.budgets[1];
    assert_eq!(check.pending_from_idle, half);
    assert_eq!(check.pending_from_shards, half);
    assert_eq!(check.issued, half);
    assert!(check.ledger_idle.is_zero());
    assert!(check.gaps.contains(&Gap::PendingTransfer));
    assert!(!check.gaps.contains(&Gap::AllocationMismatch));
    assert!(!check.gaps.contains(&Gap::StaleOwnerOrGeneration));
    let image = serde_json::to_vec(&v.catalog).unwrap();
    v.catalog = serde_json::from_slice(&image).unwrap();
    assert_eq!(v.inspect(&card, scope), pending);
    let republish = v.publication(&card);
    v.commit(republish);
    assert!(v.inspect(&card, scope).budgets[1]
        .gaps
        .contains(&Gap::StaleTransferPolicy));
}

#[test]
fn held_renewals_and_detached_groups_never_count_as_idle() {
    let view = &views().1;
    let mut card = state(4, 4, 0);
    let a = view.scope(A);
    let b = view.scope(B);
    let (mut group, changes) = reserve(card.get_mut(), view, a, 1).unwrap();
    let expiry = changes[0].active_until.unwrap();
    group.settle(card.get_mut(), &view.routing, a, changes, NOW);
    group.release_reservations(card.get_mut());
    assert_eq!(view.inspect(&card, b).budgets[1].local_totals.active, 1);

    let renew = SeriesChange {
        id: (TabletId(1), SeriesId(1)),
        new: false,
        active_until: Some(expiry + EXPIRY_BUCKET_MS),
        label_span: None,
    };
    group
        .reserve(card.get_mut(), &view.routing, a, &[renew], NOW)
        .unwrap();
    let pinned = view.inspect(&card, a);
    assert!(pinned.budgets[0].gaps.contains(&Gap::LocalTabletRenewals));
    assert_eq!(pinned.budgets[0].local_totals.held_expiry, 0);
    card.get_mut().wall_ms = expiry;
    card.get_mut().expire();
    let (mut outstanding, _) = reserve(card.get_mut(), view, b, 2).unwrap();
    let held = view.inspect(&card, a);
    let ns = &held.budgets[1];
    assert_eq!(
        ns.local_totals,
        Charges {
            active: 0,
            held_expiry: 1,
            pending_active: 1,
            pending_new: 1
        }
    );
    assert_eq!(ns.shards[&HOT].local.as_ref().unwrap().held_tokens, 1);
    assert!(ns.gaps.contains(&Gap::LocalReservations));
    assert_eq!(
        reserve(card.get_mut(), view, a, 3)
            .err()
            .unwrap()
            .status_code,
        429
    );
    card.get_mut()
        .forget_tablets(&FastHashSet::from([TabletId(1)]));
    let detached = view.inspect(&card, a);
    assert_eq!(detached.budgets[1].local_totals.pending_new, 1);
    assert!(detached.budgets[1]
        .gaps
        .contains(&Gap::LocalAccountingMismatch));
    group.release_reservations(card.get_mut());
    outstanding.release_reservations(card.get_mut());
    assert_eq!(
        view.inspect(&card, b).budgets[1].local_totals,
        Charges::default()
    );
}

#[test]
fn namespace_rename_cannot_hide_a_siblings_outstanding_charge() {
    let view = &views().1;
    let mut card = state(4, 4, 0);
    let (mut group, _) = reserve(card.get_mut(), view, view.scope(A), 1).unwrap();
    let (renamed, _) = view
        .routing
        .rename_route_key(
            &RouteKey::parse_user_key(A).unwrap(),
            &RouteKey::parse_user_key("moved:prod-a").unwrap(),
        )
        .unwrap();
    let report = inspect(
        &card,
        &renamed,
        view.scope(B),
        NodeId(1),
        view.catalog.cluster_version,
        view.catalog.quota_ledger.as_ref(),
    )
    .unwrap();
    let ns = &report.budgets[1];
    assert!(ns.gaps.contains(&Gap::StaleLocalView));
    assert_eq!(ns.local_totals.pending_active, 1);
    assert_eq!(ns.local_totals.pending_new, 1);
    group.release_reservations(card.get_mut());
}

#[test]
fn invalid_limits_unknown_routes_and_busy_state_fail_closed() {
    let view = &views().1;
    let card = state(8, 0, 1);
    let probe = |scope| {
        inspect(
            &card,
            &view.routing,
            scope,
            NodeId(1),
            view.catalog.cluster_version,
            None,
        )
    };
    assert!(probe(view.scope(PRODUCT))
        .unwrap_err()
        .contains("zero burst"));
    assert!(probe(view.scope(A)).unwrap_err().contains("zero burst"));
    assert!(probe(ScopeId(u32::MAX)).unwrap_err().contains("route"));
    let _writer = card.write();
    assert!(probe(view.scope(A)).unwrap_err().contains("busy"));
}

#[test]
fn promotion_preserves_a0_weights_and_a_zero_burst_shard_never_refills() {
    let view = &views().1;
    let card = state(u64::MAX, 1, u64::MAX);
    let pair = view.inspect(&card, view.scope(PRODUCT));
    let slices = &pair.budgets[0].shards;
    assert_eq!(slices[&HOT].static_grant.rate_per_hour, u64::MAX);
    assert_eq!(slices[&COLD].static_grant.rate_per_hour, 0);
    assert_eq!(slices[&COLD].static_grant.burst, 0);
    let promoted = view.inspect(&card, view.scope(PROMOTED));
    let old_group = &promoted.budgets[0].shards;
    assert_eq!(old_group.len(), 1);
    assert_eq!(old_group.first_key_value().unwrap().0.scope_group, 0);
    assert_eq!(promoted.budgets[1].shards.len(), 3);
    let oversized = CpQuotaLedger {
        policies: vec![pair.budgets[0].policy.clone(); MAX_LEDGER_ROWS + 1],
        ..Default::default()
    };
    let refusal = inspect(
        &card,
        &view.routing,
        view.scope(PRODUCT),
        NodeId(1),
        view.catalog.cluster_version,
        Some(&oversized),
    )
    .unwrap_err();
    assert!(refusal.contains("bound"));
}
