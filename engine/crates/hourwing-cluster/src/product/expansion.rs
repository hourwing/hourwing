// SPDX-License-Identifier: Apache-2.0
//! Append-only mTLS peer discovery. Genesis placement never depends on the join list.
use super::*;

type Addresses = BTreeMap<u64, PeerAddr>;

pub(super) fn validate_additions(
    base: &Manifest,
    additions: &Addresses,
    allowlist: &PeerAddrAllowlist,
) -> Result<(), String> {
    if additions.is_empty() {
        return Ok(());
    }
    let count = base.peers.len() + additions.len();
    let mut sockets: BTreeSet<_> = base.peers.values().collect();
    if count > MAX_STORAGE_NODES
        || count > usize::from(base.tablets)
        || additions
            .keys()
            .copied()
            .ne((base.peers.len() + 1) as u64..=count as u64)
        || additions
            .values()
            .any(|addr| !addr.is_allowed_with(allowlist) || !sockets.insert(addr))
    {
        return Err("join_peers must append consecutive, distinct allowed private peers within the tablet and storage node limits".into());
    }
    Ok(())
}

pub(super) fn load_additions(path: &Path) -> Result<Addresses, String> {
    serde_json::from_slice(&std::fs::read(path).map_err(|error| error.to_string())?)
        .map_err(|error| format!("read persisted join_peers: {error}"))
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Proposal {
    cluster: String,
    tablets: u16,
    genesis: Addresses,
    shared_k: BTreeMap<String, u16>,
    additions: Addresses,
}

#[derive(Serialize, Deserialize)]
struct Ready {
    learner_applied: bool,
    loads: BTreeMap<u64, u64>,
}

type StablePlacement = (crate::control_plane::RebalanceCandidate, std::time::Instant);

#[derive(Clone)]
pub(super) struct PeerExpansion(Arc<Settings>);

struct Settings {
    path: PathBuf,
    persisted: Option<PathBuf>,
    base: Manifest,
    allowlist: Arc<PeerAddrAllowlist>,
    follow_voters: Mutex<bool>,
    stable_since: Mutex<Option<StablePlacement>>,
}

impl PeerExpansion {
    pub(super) fn new(
        path: &Path,
        base: &Manifest,
        dir: Option<&Path>,
        allowlist: Arc<PeerAddrAllowlist>,
    ) -> Self {
        Self(Arc::new(Settings {
            path: path.to_owned(),
            persisted: dir.map(|dir| dir.join("tablet-joins.json")),
            base: base.clone(),
            allowlist,
            follow_voters: Mutex::new(false),
            stable_since: Mutex::new(None),
        }))
    }

    pub(super) fn install(&self, rpc: &PeerRpc, joins: &Addresses) -> Result<(), String> {
        validate_additions(&self.0.base, joins, &self.0.allowlist)?;
        let mut existing = rpc.addresses();
        existing.retain(|id, _| !rpc.peers.contains_key(id));
        if let Some(path) = &self.0.persisted {
            if existing.is_empty() && path.try_exists().map_err(|error| error.to_string())? {
                existing = load_additions(path)?;
            }
        }
        if !joins.iter().take(existing.len()).eq(&existing) {
            return Err("join_peers cannot remove or readdress previously accepted nodes".into());
        }
        if let Some(path) = &self.0.persisted {
            if *joins != existing {
                let bytes = serde_json::to_vec(joins).map_err(|error| error.to_string())?;
                publish(path, &RealFs::default(), &bytes).map_err(|error| error.to_string())?;
            }
        }
        rpc.extend_directory(joins);
        Ok(())
    }

    fn refresh(&self, rpc: &PeerRpc) -> Result<(), String> {
        let bytes = std::fs::read(&self.0.path).map_err(|error| error.to_string())?;
        let manifest: Manifest =
            serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
        let base = &self.0.base;
        if manifest.cluster != base.cluster
            || manifest.tablets != base.tablets
            || manifest.peers != base.peers
            || manifest.route_key_shared_k != base.route_key_shared_k
        {
            return Err(
                "cannot change cluster, genesis peers, tablets or route widths online".into(),
            );
        }
        if manifest.join_peers.is_empty() && rpc.addresses().len() == base.peers.len() {
            return Ok(());
        }
        self.install(rpc, &manifest.join_peers)
    }

    fn proposal(&self, rpc: &PeerRpc, target: u64) -> Proposal {
        let base = &self.0.base;
        Proposal {
            cluster: base.cluster.clone(),
            tablets: base.tablets,
            genesis: base.peers.clone(),
            shared_k: base.route_key_shared_k.clone(),
            additions: rpc
                .addresses()
                .into_iter()
                .filter(|(id, _)| !base.peers.contains_key(id) && *id <= target)
                .collect(),
        }
    }

    pub(super) fn follow_voters(&self) {
        *self.0.follow_voters.lock() = true;
    }

    /// Only a managed learner has a writable, private manifest. A probe from one
    /// voter is a hint. Require independent mTLS confirmation from a second voter
    /// before the ordinary directory watcher can install a longer address list.
    fn confirm_extension(
        &self,
        rpc: &PeerRpc,
        voters: &BTreeSet<u64>,
        sender: u64,
        proposal: &Proposal,
    ) -> Result<(), String> {
        let enabled = self.0.follow_voters.lock();
        if !*enabled || voters.contains(&rpc.id) || !proposal.additions.contains_key(&rpc.id) {
            return Err("waiting for identical join configuration".into());
        }
        let mut manifest: Manifest = serde_json::from_slice(
            &std::fs::read(&self.0.path).map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())?;
        validate_additions(&self.0.base, &proposal.additions, &self.0.allowlist)?;
        if proposal.cluster != manifest.cluster
            || proposal.tablets != manifest.tablets
            || proposal.genesis != manifest.peers
            || proposal.shared_k != manifest.route_key_shared_k
            || proposal.additions.len() <= manifest.join_peers.len()
            || !proposal
                .additions
                .iter()
                .take(manifest.join_peers.len())
                .eq(&manifest.join_peers)
        {
            return Err("waiting for matching append-only topology".into());
        }
        let confirmed = voters
            .iter()
            .copied()
            .filter(|id| *id != sender)
            .any(|voter| {
                rpc.call_with_timeout::<_, serde_json::Value>(
                    voter,
                    peer_rpc::STATUS,
                    &(),
                    Duration::from_millis(350),
                )
                .ok()
                .and_then(|mut status| {
                    serde_json::from_value::<Proposal>(status["topology"].take()).ok()
                })
                .is_some_and(|other| other == *proposal)
            });
        if !confirmed {
            return Err("waiting for two voters to agree on the next learner".into());
        }
        manifest.join_peers = proposal.additions.clone();
        let bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| error.to_string())?;
        publish(&self.0.path, &RealFs::default(), &bytes).map_err(|error| error.to_string())
    }

    pub(super) fn status_topology(&self, rpc: &PeerRpc) -> impl Serialize {
        self.proposal(rpc, MAX_STORAGE_NODES as u64)
    }

    pub(super) fn probe(
        &self,
        control: &SocketControlPlane,
        runtime: &ClusterRuntime,
        sender: u64,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        let voters = control.voter.active_voters();
        if !voters.contains(&sender) {
            return Err("expansion probe requires a voter".into());
        }
        let proposal: Proposal = serde_json::from_slice(body).map_err(|error| error.to_string())?;
        let target = proposal
            .additions
            .keys()
            .next_back()
            .copied()
            .unwrap_or(control.peer_rpc().peers.len() as u64);
        if proposal != self.proposal(control.peer_rpc(), target) {
            self.confirm_extension(control.peer_rpc(), &voters, sender, &proposal)?;
            return Err("waiting for identical join configuration".into());
        }
        peer_rpc::reply(Ok(Ready {
            learner_applied: control.has_learner(target),
            loads: runtime.expansion_loads()?,
        }))
        .map_err(|error| error.to_string())
    }

    fn admit(
        &self,
        rpc: &PeerRpc,
        control: &SocketControlPlane,
        runtime: &ClusterRuntime,
    ) -> Result<(), String> {
        let addresses = rpc.addresses();
        let joining = control
            .next_join()
            .and_then(|target| addresses.get(&target).cloned().map(|addr| (target, addr)));
        let candidate = if joining.is_none() {
            control.rebalance_candidate()
        } else {
            None
        };
        let target = if let Some((target, _)) = &joining {
            *self.0.stable_since.lock() = None;
            *target
        } else {
            let mut stable = self.0.stable_since.lock();
            let Some(expected) = candidate else {
                *stable = None;
                return Ok(());
            };
            if !stable.is_some_and(|(previous, _)| previous == expected) {
                *stable = Some((expected, std::time::Instant::now()));
                return Ok(());
            }
            let debounce = if expected.urgent_evacuation {
                Duration::from_secs(1)
            } else {
                Duration::from_secs(4)
            };
            if stable.is_some_and(|(_, since)| since.elapsed() < debounce) {
                return Ok(());
            }
            expected.storage_nodes as u64
        };
        let mut probe_ids: BTreeSet<u64> = control.active_storage_nodes().into_iter().collect();
        if let Some((join_id, _)) = &joining {
            probe_ids.insert(*join_id);
        }
        let proposal_target = probe_ids.iter().copied().max().unwrap_or(target);
        let proposal = self.proposal(rpc, proposal_target);
        let mut loads = runtime.expansion_loads()?;
        let mut applied = control.has_learner(target);
        for id in probe_ids.into_iter().filter(|&id| id != rpc.id) {
            let ready: Ready = rpc
                .call_with_timeout(
                    id,
                    peer_rpc::EXPANSION_PROBE,
                    &proposal,
                    Duration::from_secs(1),
                )
                .map_err(|error| format!("waiting for storage peer {id}: {error}"))?;
            applied &= ready.learner_applied;
            for (tablet, weight) in ready.loads {
                if loads.insert(tablet, weight).is_some() {
                    return Err("waiting for the previous primary to release series".into());
                }
            }
        }
        if let Some(expected) = candidate {
            return control.begin_rebalance(expected, &loads);
        }
        if let Some((_, addr)) = joining.filter(|_| !applied) {
            return control.add_storage_learner(target, addr);
        }
        control.begin_expansion(target, &loads)
    }

    pub(super) fn watch(
        &self,
        rpc: PeerRpc,
        local: Option<(Arc<SocketControlPlane>, Arc<ClusterRuntime>)>,
    ) -> AbortOnDrop {
        let config = self.clone();
        let task = tokio::spawn(async move {
            let mut previous = None;
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let (config, rpc, local) = (config.clone(), rpc.clone(), local.clone());
                let outcome = tokio::task::spawn_blocking(move || {
                    if let Some((control, runtime)) = local {
                        // Reconcile pending joint-consensus finalization, leadership handoff, or
                        // tombstoned learner cleanup BEFORE manifest refresh or new placement
                        // admission so refresh errors or learner barriers cannot starve recovery.
                        control.reconcile_membership_once()?;
                        config.refresh(&rpc)?;
                        config.admit(&rpc, &control, &runtime)?;
                    } else {
                        config.refresh(&rpc)?;
                    }
                    Ok::<_, String>(())
                })
                .await;
                let error = outcome.unwrap_or_else(|error| Err(error.to_string())).err();
                if error != previous {
                    if let Some(reason) = &error {
                        tracing::warn!(%reason, "online expansion waiting");
                    }
                    previous = error;
                }
            }
        });
        AbortOnDrop(task.abort_handle())
    }
}
