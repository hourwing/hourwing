// SPDX-License-Identifier: Apache-2.0
//! Ephemeral placement evidence. Nothing here is replicated, grants a lease,
//! authorizes a write, or substitutes for a durable receipt.
use super::*;
use crate::peer_rpc::STATUS;

const PROBE: Duration = Duration::from_millis(150);
const PASS: Duration = Duration::from_millis(400);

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

#[derive(Default, Serialize, Deserialize)]
struct Status {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data_probe: Option<Challenge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data_proof: Option<Proof>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    data_failures: Vec<Member>,
}

#[derive(Default)]
pub(super) struct Paths {
    requests: BTreeMap<(u64, u64, bool), Challenge>,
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

#[derive(Default)]
pub(super) struct Checked {
    paths: Paths,
    expires: Option<Instant>,
}

impl Checked {
    fn covers(&self, term: u64, version: u64, t: &CpTabletRecord, target: u64, both: bool) -> bool {
        let valid = |key| {
            self.paths.requests.get(&key).is_some_and(|q| {
                q.term == term && q.version == version && q.members.contains(&Member::from(t))
            })
        };
        self.fresh()
            && valid((t.primary, target, false))
            && (!both || valid((target, t.primary, true)))
    }

    fn fresh(&self) -> bool {
        self.expires.is_some_and(|end| Instant::now() < end)
    }

    pub(super) fn failed(&self, t: &CpTabletRecord) -> bool {
        self.paths.failures.contains(&Member::from(t))
    }

    pub(super) fn allows(
        &self,
        term: u64,
        catalog: &CpReplicatedCatalog,
        t: &CpTabletRecord,
        target: u64,
    ) -> bool {
        let both = catalog
            .expansion
            .as_ref()
            .is_some_and(|p| p.node == target && p.primaries.contains(&t.tablet_id));
        self.covers(term, catalog.catalog_version, t, target, both)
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
        let data_proof = req.data_probe.and_then(|q| self.answer(peer, q));
        Some(serde_json::json!(Status {
            data_proof,
            ..Default::default()
        }))
    }

    fn answer(&self, peer: u64, path: Challenge) -> Option<Proof> {
        let current = || {
            let metrics = self.voter.raft_metrics();
            let state = self.voter.store.inner.read();
            let c = &state.catalog;
            metrics.current_term == path.term
                && c.catalog_version == path.version
                && path.source == self.rpc.id
                && path.source != path.target
                && !path.members.is_empty()
                && c.storage_nodes.contains_key(&path.target)
                && path.members.iter().all(|m| {
                    (metrics.current_leader == Some(peer)
                        || (peer == m.primary
                            && m.secondary
                                == Some(if path.reverse {
                                    path.source
                                } else {
                                    path.target
                                })))
                        && m.primary
                            == if path.reverse {
                                path.target
                            } else {
                                path.source
                            }
                        && c.tablets
                            .get(&(m.group, m.tablet))
                            .is_some_and(|t| Member::from(t) == *m)
                })
        };
        if !current() {
            return None;
        }
        let (instance, connection) = self.rpc.warm_data(path.target, PROBE)
            .inspect_err(|error| {
                tracing::debug!(source = path.source, target = path.target, %error, "Data preflight failed");
            }).ok()?;
        tracing::debug!(
            source = path.source,
            target = path.target,
            connection,
            term = path.term,
            version = path.version,
            "Data preflight confirmed"
        );
        current().then_some(Proof {
            path,
            instance,
            connection,
        })
    }

    fn ask_path(&self, q: &Challenge, deadline: Instant) -> Option<Proof> {
        let remaining = deadline.checked_duration_since(Instant::now())?;
        let proof = if q.source == self.rpc.id {
            self.answer(self.rpc.id, q.clone())?
        } else {
            let request = Status {
                data_probe: Some(q.clone()),
                ..Default::default()
            };
            self.rpc
                .call_with_timeout::<_, Status>(
                    q.source,
                    STATUS,
                    &request,
                    remaining.min(PROBE * 2),
                )
                .ok()?
                .data_proof?
        };
        (proof.path == *q && proof.connection != 0 && proof.instance != 0).then_some(proof)
    }

    // Re-challenge after all initial dials. Any loss, restart, replacement
    // link or new placement invalidates that direction. Never cache across passes.
    fn check_paths(&self, mut paths: Paths) -> Checked {
        let end = Instant::now() + PASS;
        let mut first = BTreeMap::new();
        for (key, q) in &paths.requests {
            if let Some(proof) = self.ask_path(q, end) {
                first.insert(*key, proof);
            }
        }
        paths.requests.retain(|key, q| {
            first
                .get(key)
                .is_some_and(|p| self.ask_path(q, end).as_ref() == Some(p))
        });
        Checked {
            paths,
            expires: Some(end),
        }
    }

    pub(super) fn plan_reachable(&self, paths: Paths) -> bool {
        let count = paths.requests.len();
        let checked = self.check_paths(paths);
        count > 0 && checked.fresh() && checked.paths.requests.len() == count
    }

    pub(crate) fn handoff_reachable(&self, handoffs: &BTreeSet<(TabletId, Epoch)>) -> bool {
        let term = self.voter.current_term();
        let mut paths = Paths::default();
        {
            let state = self.voter.store.inner.read();
            let c = &state.catalog;
            let Some(plan) = &c.expansion else {
                return false;
            };
            let mut matched = 0;
            for t in c
                .tablets
                .values()
                .filter(|t| handoffs.contains(&(TabletId(t.tablet_id), Epoch(t.epoch))))
            {
                if !plan.needs_handoff(t) || t.primary != self.rpc.id {
                    return false;
                }
                paths.add(term, c.catalog_version, t, plan.node, true);
                matched += 1;
            }
            if matched != handoffs.len() {
                return false;
            }
        }
        self.plan_reachable(paths)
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
                if !joining && pending.get(key) == Some(&Member::from(t)) {
                    paths.failures.insert(t.into());
                    for &n in &up {
                        if n != t.primary && Some(n) != t.secondary {
                            paths.add(term, c.catalog_version, t, n, false);
                        }
                    }
                }
                if !t.secondary_caught_up && !t.backfill_started {
                    for d in t.retained_donors.values().filter(|d| {
                        d.holds_history() && !d.is_migration_source && up.contains(&d.node_id)
                    }) {
                        paths.add(term, c.catalog_version, t, d.node_id, false);
                    }
                }
                if let Some(p) = c
                    .expansion
                    .as_ref()
                    .filter(|p| p.needs_copy(t) || p.needs_handoff(t))
                {
                    paths.add(
                        term,
                        c.catalog_version,
                        t,
                        p.node,
                        p.primaries.contains(&t.tablet_id),
                    );
                }
            }
        }
        self.check_paths(paths)
    }
}

#[cfg(test)]
impl Checked {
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
            expires: Some(Instant::now() + PASS),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
