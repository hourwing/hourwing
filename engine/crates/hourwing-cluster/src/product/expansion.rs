// SPDX-License-Identifier: Apache-2.0
//! Append-only mTLS peer discovery. Genesis placement never depends on the join list.
use super::*;

type Addresses = BTreeMap<u64, SocketAddr>;

pub(super) fn validate_additions(base: &Manifest, additions: &Addresses) -> Result<(), String> {
    if additions.is_empty() {
        return Ok(());
    }
    let count = base.peers.len() + additions.len();
    let mut sockets: BTreeSet<_> = base.peers.values().copied().collect();
    if count > MAX_STORAGE_NODES
        || count > usize::from(base.tablets)
        || additions
            .keys()
            .copied()
            .ne((base.peers.len() + 1) as u64..=count as u64)
        || additions
            .values()
            .any(|addr| addr.port() == 0 || !private(addr.ip()) || !sockets.insert(*addr))
    {
        return Err("join_peers must append consecutive, distinct private peers within the tablet and storage node limits".into());
    }
    Ok(())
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

#[derive(Clone)]
pub(super) struct PeerExpansion(Arc<Settings>);

struct Settings {
    path: PathBuf,
    persisted: Option<PathBuf>,
    base: Manifest,
}

impl PeerExpansion {
    pub(super) fn new(path: &Path, base: &Manifest, dir: Option<&Path>) -> Self {
        Self(Arc::new(Settings {
            path: path.to_owned(),
            persisted: dir.map(|dir| dir.join("tablet-joins.json")),
            base: base.clone(),
        }))
    }

    pub(super) fn install(&self, rpc: &PeerRpc, joins: &Addresses) -> Result<(), String> {
        validate_additions(&self.0.base, joins)?;
        let mut existing = rpc.addresses();
        existing.retain(|id, _| !rpc.peers.contains_key(id));
        if let Some(path) = &self.0.persisted {
            if existing.is_empty() && path.try_exists().map_err(|error| error.to_string())? {
                existing = serde_json::from_slice(
                    &std::fs::read(path).map_err(|error| error.to_string())?,
                )
                .map_err(|error| format!("read persisted join_peers: {error}"))?;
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

    pub(super) fn probe(
        &self,
        control: &SocketControlPlane,
        runtime: &ClusterRuntime,
        sender: u64,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        if !VOTERS.contains(&sender) {
            return Err("expansion probe requires a voter".into());
        }
        let proposal: Proposal = serde_json::from_slice(body).map_err(|error| error.to_string())?;
        let target = *proposal
            .additions
            .keys()
            .next_back()
            .ok_or("missing join peer")?;
        if proposal != self.proposal(control.peer_rpc(), target) {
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
        let Some(target) = control.next_join() else {
            return Ok(());
        };
        let Some(addr) = rpc.addresses().get(&target).copied() else {
            return Ok(());
        };
        let proposal = self.proposal(rpc, target);
        let mut loads = runtime.expansion_loads()?;
        let mut applied = control.has_learner(target);
        for id in (1..=target).filter(|&id| id != rpc.id) {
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
        if !applied {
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
                    config.refresh(&rpc)?;
                    if let Some((control, runtime)) = local {
                        config.admit(&rpc, &control, &runtime)?;
                    }
                    Ok::<_, String>(())
                })
                .await;
                let error = outcome.unwrap_or_else(|error| Err(error.to_string())).err();
                if error != previous {
                    if let Some(reason) = &error {
                        eprintln!("hourwing: online expansion: {reason}");
                    }
                    previous = error;
                }
            }
        });
        AbortOnDrop(task.abort_handle())
    }
}
