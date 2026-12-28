// SPDX-License-Identifier: Apache-2.0
//! Ephemeral placement evidence. Nothing here is replicated, grants a lease,
//! authorizes a write, or substitutes for a durable receipt.
use super::*;
use crate::peer_rpc::STATUS;
use crate::product::MAX_STORAGE_NODES;

const PROBE: Duration = Duration::from_millis(150);
const PASS: Duration = Duration::from_millis(400);
// Across concurrent planners, never wait for a worker or borrow a Raft or RPC worker.
static EXTRA_PROBERS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(MAX_STORAGE_NODES - 1);

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct Member {
    group: u32,
    tablet: u64,
    epoch: u64,
    primary: u64,
    secondary: Option<u64>,
}

impl From<&CpTabletRecord> for Member {
    fn from(t: &CpTabletRecord) -> Self {
        Self {
            group: t.scope_group,
            tablet: t.tablet_id,
            epoch: t.epoch,
            primary: t.primary,
            secondary: t.secondary,
        }
    }
}

#[derive(Default)]
pub(crate) struct Failures {
    pending: Mutex<BTreeMap<(u32, u64), Member>>,
    pub(crate) ready: tokio::sync::Notify,
}

impl Failures {
    pub(crate) fn record(&self, group: u32, tablet: u64, epoch: u64, primary: u64, target: u64) {
        let mut pending = self.pending.lock();
        if pending
            .get(&(group, tablet))
            .is_none_or(|old| old.epoch < epoch)
        {
            pending.insert(
                (group, tablet),
                Member {
                    group,
                    tablet,
                    epoch,
                    primary,
                    secondary: Some(target),
                },
            );
            self.ready.notify_one();
        }
    }
}

// One probe per direction, regardless of how many tablets share the path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Challenge {
    term: u64,
    version: u64,
    source: u64,
    target: u64,
    reverse: bool,
    members: BTreeSet<Member>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Proof {
    path: Challenge,
    instance: u128,
    connection: u64,
}

fn needs_reverse(c: &CpReplicatedCatalog, t: &CpTabletRecord, target: u64) -> bool {
    c.expansion
        .as_ref()
        .is_some_and(|p| p.node == target && p.primaries.contains(&t.tablet_id))
}

#[derive(Default, Serialize, Deserialize)]
struct Status {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data_probe: Option<Challenge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data_proof: Option<Proof>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    data_failures: Vec<Member>,
}

type PathKey = (u64, u64, bool);
type Requests = BTreeMap<PathKey, Challenge>;
type Links = BTreeMap<PathKey, (u128, u64)>;

#[derive(Default)]
pub(super) struct Paths {
    requests: Requests,
    failures: BTreeSet<Member>,
}

impl Paths {
    fn add(&mut self, term: u64, version: u64, t: &CpTabletRecord, target: u64, both: bool) {
        for reverse in [false, true].into_iter().take(if both { 2 } else { 1 }) {
            let (source, target) = if reverse {
                (target, t.primary)
            } else {
                (t.primary, target)
            };
            self.requests
                .entry((source, target, reverse))
                .or_insert_with(|| Challenge {
                    term,
                    version,
                    source,
                    target,
                    reverse,
                    members: Default::default(),
                })
                .members
                .insert(t.into());
        }
    }

    pub(super) fn for_plan(
        catalog: &CpReplicatedCatalog,
        term: u64,
        plan: &StorageExpansion,
    ) -> Self {
        let mut paths = Self::default();
        for t in catalog
            .tablets
            .values()
            .filter(|t| plan.includes(t.tablet_id) && t.primary != plan.node)
        {
            paths.add(
                term,
                catalog.catalog_version,
                t,
                plan.node,
                plan.primaries.contains(&t.tablet_id),
            );
        }
        paths
    }
}

// Failed directions are diagnostic only. Only requests retained in `paths` can
// authorize a move, and only within this pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PathBlock {
    NoPass,
    Expired,
    Forward(&'static str),
    Reverse(&'static str),
}

#[derive(Default)]
pub(super) struct Checked {
    paths: Paths,
    missed: BTreeMap<PathKey, (Challenge, &'static str)>,
    expires: Option<Instant>,
}

/// Both directions passed. The last remote answer can still arrive after the
/// local answer has gone stale. Consume this once at the lease decision.
pub(crate) struct HandoffProof<'a> {
    voter: &'a OpenRaftVoterHandle,
    target: u64,
    checked: Checked,
}

impl HandoffProof<'_> {
    pub(crate) fn current(self, candidates: &[(ScopeGroupId, TabletId, Epoch)]) -> bool {
        // Match assignments(): followers need not have the leader's disk
        // reports. Sample local telemetry before taking the catalog read.
        let v = self.voter;
        let disk = v
            .disk_watermarks
            .snapshot(&BTreeSet::from([self.target]), v.clock.now());
        if !disk.high_or_critical.is_empty() || v.slow_disk.is_suspect(self.target) {
            return false;
        }
        let state = v.store.inner.read();
        let c = &state.catalog;
        let Some(plan) = &c.expansion else {
            return false;
        };
        if plan.node != self.target || c.draining_nodes.contains(&self.target) || !c.stable_pairs()
        {
            return false;
        }
        let term = v.current_term();
        candidates.iter().all(|&(group, tablet, epoch)| {
            c.tablets.get(&(group.0, tablet.0)).is_some_and(|t| {
                t.epoch == epoch.0
                    && t.primary == v.voter_id.0
                    && plan.needs_handoff(t)
                    && self.checked.check(term, c, t, self.target).is_ok()
            })
        })
    }
}

impl Checked {
    // Re-challenge after all initial dials. A different process or connection
    // never counts as a confirmation.
    fn probe(mut paths: Paths, end: Instant, mut round: impl FnMut(&Requests) -> Links) -> Self {
        let mut missed = BTreeMap::new();
        let mut retain = |stage, first: Option<&Links>| {
            let links = round(&paths.requests);
            paths.requests.retain(|key, q| {
                if let Some(link) = links.get(key) {
                    if first.is_none_or(|old| old.get(key) == Some(link)) {
                        // A reverse link cannot serve any tablet without its
                        // forward link. The forward link may also serve copies
                        // that never needed the reverse direction.
                        return !q.reverse || links.contains_key(&(q.target, q.source, false));
                    }
                    tracing::debug!(?key, "Data preflight process or connection changed");
                }
                let request = Challenge {
                    members: std::mem::take(&mut q.members),
                    ..*q
                };
                missed.insert(*key, (request, stage));
                false
            });
            links
        };
        let first = retain("first_unproven", None);
        if !first.is_empty() {
            retain("recheck_unproven", Some(&first));
        }
        Self {
            paths,
            missed,
            expires: Some(end),
        }
    }

    fn fresh(&self) -> bool {
        self.expires.is_some_and(|end| Instant::now() < end)
    }

    pub(super) fn failed(&self, t: &CpTabletRecord) -> bool {
        self.paths.failures.contains(&Member::from(t))
    }

    // Sample freshness once. An unevaluated reverse check cannot explain a
    // refusal on the forward path.
    pub(super) fn check(
        &self,
        term: u64,
        catalog: &CpReplicatedCatalog,
        t: &CpTabletRecord,
        target: u64,
    ) -> Result<(), PathBlock> {
        let both = needs_reverse(catalog, t, target);
        let validate = |q: &Challenge| {
            if q.term != term {
                Err("term_changed")
            } else if q.version != catalog.catalog_version {
                Err("catalog_version_changed")
            } else if !q.members.contains(&Member::from(t)) {
                Err("not_included")
            } else {
                Ok(())
            }
        };
        let direction = |key| {
            if let Some(q) = self.paths.requests.get(&key) {
                return validate(q);
            }
            if let Some((q, stage)) = self.missed.get(&key) {
                validate(q)?;
                return Err(*stage);
            }
            Err("not_included")
        };
        if !self.fresh() {
            return Err(if self.expires.is_some() {
                PathBlock::Expired
            } else {
                PathBlock::NoPass
            });
        }
        direction((t.primary, target, false)).map_err(PathBlock::Forward)?;
        if both {
            direction((target, t.primary, true)).map_err(PathBlock::Reverse)?;
        }
        Ok(())
    }
}

impl socket::SocketControlPlane {
    // Legacy callers send null, legacy servers ignore the request and return
    // their normal STATUS. Absence of a proof never counts as success.
    pub(crate) fn data_status(&self, peer: u64, body: &[u8]) -> Option<serde_json::Value> {
        let req: Status = serde_json::from_slice(body).ok()?;
        if req.data_probe.is_none() && req.data_failures.is_empty() {
            return None;
        }
        if !req.data_failures.is_empty() && self.voter.is_raft_leader() {
            let state = self.voter.store.inner.read();
            for m in req.data_failures {
                if peer == m.primary
                    && state
                        .catalog
                        .tablets
                        .get(&(m.group, m.tablet))
                        .is_some_and(|t| Member::from(t) == m)
                {
                    if let Some(target) = m.secondary {
                        self.rpc
                            .failures
                            .record(m.group, m.tablet, m.epoch, peer, target);
                    }
                }
            }
        }
        let data_proof = req.data_probe.and_then(|q| self.answer(peer, q, None));
        Some(serde_json::json!(Status {
            data_proof,
            ..Default::default()
        }))
    }

    fn answer(&self, peer: u64, path: Challenge, end: Option<Instant>) -> Option<Proof> {
        let (source, target) = (path.source, path.target);
        let (primary, secondary) = if path.reverse {
            (target, source)
        } else {
            (source, target)
        };
        let diagnose = tracing::enabled!(tracing::Level::DEBUG);
        let current = |connection: Option<u64>| {
            let metrics = self.voter.raft_metrics();
            let state = self.voter.store.inner.read();
            let c = &state.catalog;
            let mut reason = if metrics.current_term != path.term {
                Some("term_changed")
            } else if c.catalog_version != path.version {
                Some("catalog_version_changed")
            } else if source != self.rpc.id {
                Some("wrong_source")
            } else if source == target {
                Some("self_target")
            } else if path.members.is_empty() {
                Some("empty_members")
            } else if !c.storage_nodes.contains_key(&target) {
                Some("unknown_target")
            } else {
                None
            };
            // Keep the first refusal. Only diagnostics need to distinguish a stale
            // catalog with unchanged members from a different placement.
            let mut members_match = !path.members.is_empty();
            for m in &path.members {
                if metrics.current_leader != Some(peer)
                    && (peer != m.primary || m.secondary != Some(secondary))
                {
                    reason.get_or_insert("unauthorized_peer");
                } else if m.primary != primary {
                    reason.get_or_insert("wrong_primary");
                }
                if reason.is_some() && !diagnose {
                    return false;
                }
                if c.tablets
                    .get(&(m.group, m.tablet))
                    .is_none_or(|t| Member::from(t) != *m)
                {
                    members_match = false;
                    reason.get_or_insert("member_changed");
                    break;
                }
            }
            let Some(reason) = reason else { return true };
            let local_version = c.catalog_version;
            drop(state);
            tracing::debug!(
                source,
                target,
                peer,
                reverse = path.reverse,
                term = path.term,
                version = path.version,
                local_term = metrics.current_term,
                local_version,
                leader = ?metrics.current_leader,
                members = path.members.len(),
                members_match,
                reason,
                ?connection,
                "{}",
                if connection.is_some() {
                    "Data preflight invalidated"
                } else {
                    "Data preflight rejected"
                }
            );
            false
        };
        if !current(None) {
            return None;
        }
        let timeout = end.map_or(PROBE, |end| {
            PROBE.min(end.saturating_duration_since(Instant::now()))
        });
        if timeout.is_zero() {
            tracing::debug!(source, target, "Data preflight budget spent");
            return None;
        }
        let (instance, connection) = self
            .rpc
            .warm_data(target, timeout)
            .inspect_err(|error| {
                tracing::debug!(source, target, %error, "Data preflight failed");
            })
            .ok()?;
        tracing::debug!(
            source,
            target,
            connection,
            term = path.term,
            version = path.version,
            "Data preflight link warmed"
        );
        if !current(Some(connection)) {
            return None;
        }
        Some(Proof {
            path,
            instance,
            connection,
        })
    }

    fn ask_path(&self, q: &Challenge, deadline: Instant) -> Option<(u128, u64)> {
        let (source, target) = (q.source, q.target);
        if Instant::now() >= deadline {
            tracing::debug!(source, target, "Data preflight budget spent");
            return None;
        }
        let proof = if source == self.rpc.id {
            self.answer(source, q.clone(), Some(deadline))?
        } else {
            // Earlier STATUS calls on this lane may have outlived the
            // caller's catalog. Skip only a known mismatch, never wait for
            // the store or infer a version from a peer's missing proof.
            if self
                .voter
                .store
                .inner
                .try_read()
                .is_some_and(|state| state.catalog.catalog_version != q.version)
            {
                return None;
            }
            let request = Status {
                data_probe: Some(q.clone()),
                ..Default::default()
            };
            let remaining = deadline.checked_duration_since(Instant::now())?;
            let status = self
                .rpc
                .call_with_timeout::<_, Status>(source, STATUS, &request, remaining.min(PROBE * 2))
                .inspect_err(|error| {
                    tracing::debug!(source, target, kind = ?error.kind(), %error, "Data preflight STATUS failed");
                })
                .ok()?;
            let Some(proof) = status.data_proof else {
                tracing::debug!(
                    source,
                    target,
                    peer = self.rpc.id,
                    reverse = q.reverse,
                    term = q.term,
                    version = q.version,
                    members = q.members.len(),
                    "Data preflight STATUS returned no proof"
                );
                return None;
            };
            proof
        };
        if proof.path != *q || proof.connection == 0 || proof.instance == 0 {
            tracing::debug!(source, target, "Invalid Data preflight proof");
            return None;
        }
        Some((proof.instance, proof.connection))
    }

    fn probe_sources(&self, requests: &Requests, end: Instant) -> Links {
        if requests.is_empty() || Instant::now() >= end {
            return Links::new();
        }
        // The map is ordered by source. A source shares one STATUS lane, so
        // keep its requests serial and overlap only independent sources.
        let work: Vec<_> = requests.iter().collect();
        let groups: Vec<_> = work.chunk_by(|a, b| a.1.source == b.1.source).collect();
        let workers = groups.len().min(MAX_STORAGE_NODES);
        let queue = Mutex::new(groups.into_iter());
        let links = Mutex::new(Links::new());
        let run = || {
            // Drop the queue guard before any network wait.
            for group in std::iter::from_fn(|| queue.lock().next()) {
                for &(key, q) in group {
                    if let Some(link) = self.ask_path(q, end) {
                        links.lock().insert(*key, link);
                    }
                }
            }
        };
        std::thread::scope(|scope| {
            for _ in 1..workers {
                let Ok(permit) = EXTRA_PROBERS.try_acquire() else {
                    break;
                };
                let run = &run;
                if std::thread::Builder::new()
                    .spawn_scoped(scope, move || {
                        let _permit = permit;
                        run();
                    })
                    .is_err()
                {
                    break;
                }
            }
            run();
        });
        links.into_inner()
    }

    fn check_paths(&self, paths: Paths) -> Checked {
        let end = Instant::now() + PASS;
        Checked::probe(paths, end, |requests| self.probe_sources(requests, end))
    }

    fn complete_paths(&self, paths: Paths) -> Option<Checked> {
        let count = paths.requests.len();
        let checked = self.check_paths(paths);
        (count > 0 && checked.fresh() && checked.paths.requests.len() == count).then_some(checked)
    }

    pub(super) fn plan_reachable(&self, paths: Paths) -> bool {
        self.complete_paths(paths).is_some()
    }

    pub(crate) fn probe_handoffs(
        &self,
        handoffs: &BTreeSet<(TabletId, Epoch)>,
    ) -> Option<HandoffProof<'_>> {
        if handoffs.is_empty() {
            return None;
        }
        let mut paths = Paths::default();
        let target = {
            let state = self.voter.store.inner.read();
            let c = &state.catalog;
            let plan = c.expansion.as_ref()?;
            let term = self.voter.current_term();
            let mut matched = BTreeSet::new();
            for t in c.tablets.values() {
                let key = (TabletId(t.tablet_id), Epoch(t.epoch));
                if !handoffs.contains(&key) {
                    continue;
                }
                if !plan.needs_handoff(t) || t.primary != self.rpc.id || !matched.insert(key) {
                    return None;
                }
                paths.add(term, c.catalog_version, t, plan.node, true);
            }
            if matched.len() != handoffs.len() {
                return None;
            }
            plan.node
        };
        Some(HandoffProof {
            voter: &self.voter,
            target,
            checked: self.complete_paths(paths)?,
        })
    }

    pub(super) fn repair_paths(&self) -> Checked {
        let pending = std::mem::take(&mut *self.rpc.failures.pending.lock());
        if !self.voter.is_raft_leader() {
            if !pending.is_empty() {
                if let Some(leader) = self.current_leader().filter(|n| *n != self.rpc.id) {
                    let request = Status {
                        data_failures: pending
                            .into_values()
                            .filter(|m| m.primary == self.rpc.id)
                            .collect(),
                        ..Default::default()
                    };
                    let _ = self
                        .rpc
                        .call_with_timeout::<_, Status>(leader, STATUS, &request, PROBE);
                }
            }
            return Checked::default();
        }
        let term = self.voter.current_term();
        let mut paths = Paths::default();
        {
            let now = self.voter.clock.now();
            let vol = self.voter.volatile.lock();
            let state = self.voter.store.inner.read();
            let c = &state.catalog;
            let up = vol.up_nodes(c, now, self.voter.lease_timing.t_detect_ns);
            if up.len() != c.storage_nodes.len() && pending.is_empty() {
                // Never wait on a speculative dial during emergency failover.
                return Checked::default();
            }
            let can_start_copies = c.ready_placement(&up).is_some();
            for (key, t) in &c.tablets {
                if !up.contains(&t.primary) || !t.secondary.is_some_and(|n| up.contains(&n)) {
                    continue;
                }
                // Joining a learner has its own durable, resumable placement
                // intent. Its interrupted copy must still fail closed until
                // recovery or ordinary failure detection replaces the member.
                let joining = c
                    .expansion
                    .as_ref()
                    .is_some_and(|p| !p.is_rebalance() && p.includes(t.tablet_id));
                // Repair can need the same target even when the planned copy is
                // blocked. Keep the reverse proof for a future primary in that case.
                let probe = |paths: &mut Paths, target| {
                    paths.add(
                        term,
                        c.catalog_version,
                        t,
                        target,
                        needs_reverse(c, t, target),
                    );
                };
                if !joining && pending.get(key) == Some(&Member::from(t)) {
                    paths.failures.insert(t.into());
                    for &n in &up {
                        if n != t.primary && Some(n) != t.secondary {
                            probe(&mut paths, n);
                        }
                    }
                }
                if !t.secondary_caught_up && !t.backfill_started {
                    for d in t.retained_donors.values().filter(|d| {
                        d.holds_history() && !d.is_migration_source && up.contains(&d.node_id)
                    }) {
                        probe(&mut paths, d.node_id);
                    }
                }
                // All initial probes share PASS with the same-link rechecks.
                // A copy without both installed epochs cannot use a proof yet.
                // A revoked handoff can still need a decision during repair.
                if let Some(p) = c.expansion.as_ref().filter(|p| {
                    p.needs_handoff(t)
                        || (can_start_copies && p.needs_copy(t) && vol.pair_installed(t))
                }) {
                    probe(&mut paths, p.node);
                }
            }
        }
        self.check_paths(paths)
    }
}

#[cfg(test)]
impl socket::SocketControlPlane {
    // The storage tests use one metadata voter. Replicate its real catalog
    // to the second Data endpoint so STATUS can answer the reverse challenge.
    pub(crate) async fn add_handoff_test_learner(&self, id: u64, addr: std::net::SocketAddr) {
        self.rpc
            .extend_directory(&BTreeMap::from([(id, addr.into())]));
        self.voter
            .raft
            .add_learner(
                id,
                BasicNode {
                    addr: addr.to_string(),
                },
                false,
            )
            .await
            .unwrap();
    }
}

#[cfg(test)]
impl Checked {
    pub(super) fn test_join_paths(
        c: &CpReplicatedCatalog,
        mut link: impl FnMut(bool) -> Option<u64>,
    ) -> Self {
        let paths = Paths::for_plan(c, 0, c.expansion.as_ref().unwrap());
        Self::probe(paths, Instant::now() + PASS, |requests| {
            requests
                .iter()
                .filter_map(|(&key, q)| Some((key, (1, link(q.reverse)?))))
                .collect()
        })
    }

    pub(super) fn test_path(
        c: &CpReplicatedCatalog,
        source: &CpTabletRecord,
        target: u64,
        both: bool,
        failed: bool,
    ) -> Self {
        let mut paths = Paths::default();
        paths.add(0, c.catalog_version, source, target, both);
        if failed {
            paths.failures.insert(source.into());
        }
        Self {
            paths,
            missed: BTreeMap::new(),
            expires: Some(Instant::now() + PASS),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_preflight_expiry_precedes_direction_checks() {
        let mut c = CpReplicatedCatalog::default();
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        c.insert_tablet_spec(&SerTabletSpec::from(&specs[0]))
            .unwrap();
        let t = &c.tablets[&(0, 1)];
        let mut checked = Checked::test_path(&c, t, 3, false, false);
        assert_eq!(checked.check(0, &c, t, 3), Ok(()));
        assert_eq!(
            checked.check(1, &c, t, 3),
            Err(PathBlock::Forward("term_changed"))
        );
        checked.expires = Some(Instant::now());
        assert_eq!(checked.check(1, &c, t, 3), Err(PathBlock::Expired));
        assert_eq!(
            Checked::default().check(0, &c, t, 3),
            Err(PathBlock::NoPass)
        );
    }

    #[test]
    fn data_preflight_rejects_a_reused_connection_number_after_restart() {
        let mut c = CpReplicatedCatalog::default();
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        c.insert_tablet_spec(&SerTabletSpec::from(&specs[0]))
            .unwrap();
        let t = &c.tablets[&(0, 1)];
        let mut paths = Paths::default();
        paths.add(1, c.catalog_version, t, 3, false);
        let mut instance = 0;
        let checked = Checked::probe(paths, Instant::now() + PASS, |requests| {
            instance += 1;
            requests.keys().map(|&key| (key, (instance, 1))).collect()
        });
        assert_eq!(instance, 2);
        assert_eq!(
            checked.check(1, &c, t, 3),
            Err(PathBlock::Forward("recheck_unproven"))
        );
    }

    #[test]
    fn legacy_status_has_no_proof_and_extensions_are_optional() {
        let old: Status =
            serde_json::from_str(r#"{"raft":{},"storage":{},"topology":null}"#).unwrap();
        assert!(old.data_proof.is_none());
        assert_eq!(serde_json::to_string(&old).unwrap(), "{}");
        assert!(serde_json::from_slice::<Status>(b"null").is_err());
    }

    #[tokio::test]
    async fn data_failure_wakes_planner_and_coalesces_by_current_epoch() {
        let failures = Failures::default();
        failures.record(0, 1, 3, 2, 1);
        failures.record(0, 1, 2, 2, 3);
        tokio::time::timeout(PASS, failures.ready.notified())
            .await
            .unwrap();
        let pending = failures.pending.lock();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[&(0, 1)].epoch, 3);
        assert_eq!(pending[&(0, 1)].secondary, Some(1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn uninstalled_copies_do_not_starve_ready_drain_path() {
        drain_with_stalled_sources(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn data_preflight_stalled_sources_do_not_starve_installed_copies() {
        drain_with_stalled_sources(true).await;
    }

    async fn drain_with_stalled_sources(all_installed: bool) {
        use crate::peer_rpc::{self, PeerRpc};

        // One Raft voter, five storage members. 1 -> 2 works over mTLS.
        // 3 accepts STATUS but never replies, 4 stalls in the handshake.
        let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow3 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow4 = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr: std::net::SocketAddr = ([127, 0, 0, 1], 1).into();
        let rpc = PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1, addr)])));
        rpc.extend_directory(&BTreeMap::from([
            (2, target.local_addr().unwrap().into()),
            (3, slow3.local_addr().unwrap().into()),
            (4, slow4.local_addr().unwrap().into()),
        ]));
        let probes = Arc::new(AtomicU64::new(0));
        let observed = probes.clone();
        let server = tokio::spawn(rpc.with_id(2).serve(target, move |from, method, body| {
            assert_eq!((from, method), (1, peer_rpc::REPLICATE));
            assert_eq!(&*body, b"[]");
            observed.fetch_add(1, Ordering::Relaxed);
            async { peer_rpc::reply(Ok(Vec::<u8>::new())).map_err(|e| e.to_string()) }
        }));
        let statuses = Arc::new(AtomicU64::new(0));
        let observed = statuses.clone();
        let stalled = tokio::spawn(rpc.with_id(3).serve(slow3, move |from, method, body| {
            assert_eq!((from, method), (1, STATUS));
            let q = serde_json::from_slice::<Status>(&body)
                .unwrap()
                .data_probe
                .unwrap();
            assert_eq!((q.source, q.target, q.reverse), (3, 2, false));
            observed.fetch_add(1, Ordering::Relaxed);
            std::future::pending()
        }));
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let control = socket::SocketControlPlane::open(
            rpc,
            clock.clone(),
            dir.path().join("raft-state.json"),
            false,
            BTreeMap::new(),
            repair::DEFAULT_DEAD_NODE_DELAY_NS,
            disk_watermarks::LocalDiskState::new(dir.path().to_owned(), Default::default()),
        )
        .unwrap();
        control.initialize_genesis_voter().await.unwrap();
        let voter = &control.voter;
        voter
            .raft
            .wait(Some(Duration::from_secs(5)))
            .metrics(
                |m| {
                    m.state == ServerState::Leader
                        && applied_by(m.last_applied, m.current_term, NodeId(1))
                },
                "applied leader entry",
            )
            .await
            .unwrap();
        let mut specs = crate::runtime::build_uniform_shared_specs(4, 8).unwrap();
        for index in [0, 2, 3, 4] {
            specs[index].secondary = Some(NodeId(5));
        }
        voter
            .propose(CpRequest::BootstrapCluster {
                storage_nodes: vec![1, 2, 3, 4, 5],
                shared_shuffle_k: DEFAULT_SHARED_SHUFFLE_K,
                initial_tablets: specs.iter().map(SerTabletSpec::from).collect(),
            })
            .unwrap();
        voter
            .propose(CpRequest::SetNodeDrain {
                node_id: 5,
                draining: true,
            })
            .unwrap();
        voter
            .propose(CpRequest::BeginRebalance {
                version: control.applied_catalog_version(),
                plan: StorageExpansion {
                    node: 2,
                    primaries: BTreeSet::new(),
                    secondaries: BTreeSet::from([1, 3, 4, 5]),
                },
            })
            .unwrap();

        // The recovering leader may lack the primary epoch for 3 and the
        // secondary epochs for 4 and 5, despite hearing from every node.
        let now = clock.advance_ms(1);
        let term = voter.current_term();
        for id in 1..=5 {
            let node = NodeId(id);
            let reports: Vec<_> = specs
                .iter()
                .filter(|s| s.primary == node || s.secondary == Some(node))
                .filter(|s| all_installed || !matches!((id, s.tablet_id.0), (3, 3) | (5, 4 | 5)))
                .map(|s| ReplicaWatermark {
                    group: s.scope_group,
                    tablet: s.tablet_id,
                    epoch: s.epoch,
                    committed: 1,
                })
                .collect();
            voter.disk_watermarks.record(
                node,
                now,
                disk_watermarks::DiskUsageReport {
                    total_bytes: 100,
                    available_bytes: 90,
                },
            );
            let mut vol = voter.volatile.lock();
            vol.observe_heartbeat(node, now, &reports);
            vol.record_placement_presence(node, Some(term), now);
        }
        control.rpc.warm_data(2, Duration::from_secs(2)).unwrap();
        probes.store(0, Ordering::Relaxed);
        let before = voter.store.catalog_snapshot();
        if all_installed {
            // Serial control on the same eligible directions and links: 3
            // consumes 2 * PROBE, 4 the rest of PASS. No time to recheck 1.
            let all = Paths::for_plan(&before, term, before.expansion.as_ref().unwrap());
            assert_eq!(all.requests.len(), 3);
            assert_eq!(all.requests[&(1, 2, false)].members.len(), 2);
            let end = Instant::now() + PASS;
            let blocked = Checked::probe(all, end, |requests| {
                requests
                    .iter()
                    .filter_map(|(&key, q)| Some((key, control.ask_path(q, end)?)))
                    .collect()
            });
            assert_eq!(probes.swap(0, Ordering::Relaxed), 1);
            assert_eq!(statuses.swap(0, Ordering::Relaxed), 1);
            assert_eq!(
                blocked.check(term, &before, &before.tablets[&(0, 1)], 2),
                Err(PathBlock::Expired)
            );
        }

        control.plan_tablet_repairs().unwrap();
        assert_eq!(
            probes.load(Ordering::Relaxed),
            2,
            "initial dial and recheck"
        );
        if !all_installed {
            voter.volatile.lock().observe_heartbeat(
                NodeId(5),
                now,
                &[ReplicaWatermark {
                    group: ScopeGroupId::SHARED,
                    tablet: TabletId(5),
                    epoch: Epoch(1),
                    committed: 1,
                }],
            );
        }
        // Tablet 1 still needs coverage. No further copies may start.
        control.plan_tablet_repairs().unwrap();
        let catalog = voter.store.catalog_snapshot();
        if all_installed {
            // Replay the old placement against the applied move. Neither a stale
            // catalog nor a stale member may dial the working 1 -> 2 link again.
            use std::io::Seek;
            let old = before.catalog_version;
            let new = catalog.catalog_version;
            let moved = &catalog.tablets[&(0, 1)];
            let previous = &before.tablets[&(0, 1)];
            // The move also invalidates queued STATUS calls for unchanged
            // tablets. Source 3 would accept the call and stall.
            let unchanged = &catalog.tablets[&(0, 3)];
            assert_eq!(
                Member::from(unchanged),
                Member::from(&before.tablets[&(0, 3)])
            );
            let queued = Paths::for_plan(&before, term, before.expansion.as_ref().unwrap());
            let checked = control.check_paths(queued);
            assert_eq!(
                checked.check(term, &catalog, unchanged, 2),
                Err(PathBlock::Forward("catalog_version_changed"))
            );
            assert_eq!(statuses.load(Ordering::Relaxed), 1);
            for (request_term, version, tablet, reason, matches) in [
                (term + 1, new, moved, "term_changed", true),
                (term, old, moved, "catalog_version_changed", true),
                (term, old, previous, "catalog_version_changed", false),
                (term, new, previous, "member_changed", false),
            ] {
                let mut paths = Paths::default();
                paths.add(request_term, version, tablet, 2, false);
                let q = &paths.requests[&(1, 2, false)];
                let mut log = tempfile::tempfile().unwrap();
                let subscriber = tracing_subscriber::fmt()
                    .json()
                    .with_max_level(tracing::Level::DEBUG)
                    .with_writer(log.try_clone().unwrap())
                    .finish();
                tracing::subscriber::with_default(subscriber, || {
                    assert!(control.ask_path(q, Instant::now() + PASS).is_none());
                });
                log.rewind().unwrap();
                let event: serde_json::Value = serde_json::from_reader(log).unwrap();
                let fields = &event["fields"];
                assert_eq!(fields["message"], "Data preflight rejected");
                assert_eq!(fields["source"], q.source);
                assert_eq!(fields["target"], q.target);
                assert_eq!(fields["reverse"], q.reverse);
                assert_eq!(fields["members"], q.members.len());
                assert_eq!(fields["reason"], reason);
                assert_eq!(fields["term"], request_term);
                assert_eq!(fields["version"], version);
                assert_eq!(fields["local_term"], term);
                assert_eq!(fields["local_version"], new);
                assert_eq!(fields["members_match"], matches);
            }
        }
        voter.raft.shutdown().await.unwrap();
        server.abort();
        stalled.abort();
        assert_eq!(statuses.load(Ordering::Relaxed), u64::from(all_installed));
        assert_eq!(probes.load(Ordering::Relaxed), 2);
        let moved = &catalog.tablets[&(0, 1)];
        assert_eq!((moved.epoch, moved.secondary), (2, Some(2)));
        assert!(moved.backfill_started && moved.retained_donors.contains_key(&5));
        assert!(!moved.secondary_caught_up && catalog.expansion.is_some());
        for tid in [3, 4, 5] {
            let t = &catalog.tablets[&(0, tid)];
            if all_installed && tid == 5 {
                assert_eq!((t.epoch, t.secondary), (2, Some(2)));
            } else {
                assert_eq!((t.epoch, t.secondary), (1, Some(5)));
            }
        }
    }
}
