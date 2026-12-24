// SPDX-License-Identifier: Apache-2.0
//! On-disk launcher for ordinary product nodes. Only the operator that owns the
//! private host directory may extend the manifest. HTTP cannot enroll a peer.
use super::*;
use crate::memory::MemoryBudget;
use hourwing_faultfs::LockGuard;
use serde_json::json;
use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

pub const LOCAL_SLOTS: usize = MAX_STORAGE_NODES + 1;

#[derive(Default)]
pub struct Options {
    pub peer: Option<SocketAddr>,
    pub listen: Option<SocketAddr>,
    pub tablets: Option<u16>,
    pub retention: Option<String>,
    pub memory_percent: Option<u8>,
    pub memory_mib: Option<u64>,
    pub wide_tenant: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub listen: SocketAddr,
    pub first_peer: SocketAddr,
    pub tablets: u16,
    pub retention: Option<String>,
    pub memory_percent: u8,
    pub memory_mib: Option<u64>,
    pub cluster: String,
    pub wide_tenant: Option<String>,
}

impl Settings {
    fn resolve(options: Options, old: Option<&Self>) -> Result<Self, String> {
        let default = Self {
            listen: ([127, 0, 0, 1], 9201).into(),
            first_peer: ([127, 0, 0, 1], 9301).into(),
            tablets: 64,
            retention: None,
            memory_percent: 60,
            memory_mib: None,
            wide_tenant: None,
            cluster: format!(
                "hourwing-{:x}",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|error| error.to_string())?
                    .as_nanos()
            ),
        };
        let mut settings = old.unwrap_or(&default).clone();
        settings.listen = options.listen.unwrap_or(settings.listen);
        settings.first_peer = options.peer.unwrap_or(settings.first_peer);
        settings.tablets = options.tablets.unwrap_or(settings.tablets);
        settings.retention = options.retention.or(settings.retention);
        settings.memory_percent = options.memory_percent.unwrap_or(settings.memory_percent);
        settings.memory_mib = options.memory_mib.or(settings.memory_mib);
        settings.wide_tenant = options.wide_tenant.or(settings.wide_tenant);
        if let Some(key) = &settings.wide_tenant {
            RouteKey::parse_user_key(key).map_err(|e| format!("invalid --wide-tenant: {e}"))?;
        }
        if old.is_some_and(|original| original != &settings) {
            return Err(
                "start arguments conflict with the saved host settings. Restart with --dir only"
                    .into(),
            );
        }
        if !settings.listen.ip().is_loopback() || settings.listen.port() == 0 {
            return Err("managed --listen must be a loopback address with a nonzero port".into());
        }
        let allowlist = PeerAddrAllowlist::from_process_env()?;
        if !allowlist.allows(settings.first_peer.ip())
            || settings.first_peer.port() == 0
            || settings.first_peer.port() > u16::MAX - (MAX_STORAGE_NODES as u16 - 1)
        {
            return Err(
                "--peer needs a private, loopback, or allowed CIDR address and room for six consecutive ports"
                    .into(),
            );
        }
        if !(8..=4096).contains(&settings.tablets) || !settings.tablets.is_power_of_two() {
            return Err("--tablet-count must be a power of two in 8..=4096".into());
        }
        if let Some(spec) = &settings.retention {
            parse_retention_duration_ms(spec).map_err(|e| e.to_string())?;
        }
        if (1..=MAX_STORAGE_NODES as u64).any(|id| settings.local_peer(id) == settings.listen) {
            return Err("gateway listener overlaps the reserved peer ports".into());
        }
        settings.process_budget_mib()?;
        Ok(settings)
    }

    fn local_peer(&self, id: u64) -> SocketAddr {
        SocketAddr::new(
            self.first_peer.ip(),
            self.first_peer.port() + (id - 1) as u16,
        )
    }

    /// Only literal listeners are assigned by the supervisor. The serialized
    /// directory can use a richer peer address type than a local bind socket.
    fn peer_entry<Peer: From<SocketAddr>>(&self, id: u64, remote: Option<SocketAddr>) -> Peer {
        remote.unwrap_or_else(|| self.local_peer(id)).into()
    }

    pub fn process_budget_mib(&self) -> Result<usize, String> {
        let budget = MemoryBudget::detect(self.memory_percent, self.memory_mib)?;
        let share = budget.target / LOCAL_SLOTS / (1 << 20);
        if share < 16 {
            return Err(
                "host memory target must allow at least 16 MiB per managed process (112 MiB total)"
                    .into(),
            );
        }
        Ok(share)
    }

    fn genesis(&self) -> Result<Manifest, String> {
        let peers: BTreeMap<_, _> = VOTERS
            .into_iter()
            .map(|id| (id, self.local_peer(id)))
            .collect();
        let shared: BTreeMap<_, _> = self.wide_tenant.iter().map(|key| (key, 32_u16)).collect();
        serde_json::from_value(json!({
            "cluster": self.cluster, "peers": peers, "tablets": self.tablets,
            "route_key_shared_k": shared,
            "retention_period": self.retention, "self_monitoring": true,
        }))
        .map_err(|e| e.to_string())
    }
}

fn directory(path: &Path) -> Result<(), String> {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(|e| format!("create private directory {}: {e}", path.display()))
}

fn check_private(path: &Path) -> Result<(), String> {
    let info = fs::symlink_metadata(path).map_err(|e| format!("{}: {e}", path.display()))?;
    if !info.is_dir() || info.permissions().mode() & 0o077 != 0 {
        return Err(format!(
            "expected a private directory with mode 0700 at {}",
            path.display()
        ));
    }
    Ok(())
}

fn load<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    let bytes = fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display()))
}

fn save(path: &Path, value: &impl Serialize) -> Result<(), String> {
    let data = serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?;
    publish(path, &RealFs::default(), &data).map_err(|e| format!("publish {}: {e}", path.display()))
}

fn lock(path: &Path) -> Result<LockGuard, String> {
    RealFs::default()
        .lock_exclusive(path)
        .map_err(|e| format!("cannot lock {}: {e}", path.display()))
}

pub struct Host {
    pub dir: PathBuf,
    pub settings: Settings,
    _lock: LockGuard,
}

impl Host {
    pub fn start(dir: &Path, options: Options) -> Result<Self, String> {
        if !dir.try_exists().map_err(|e| e.to_string())? {
            directory(dir)?;
        }
        check_private(dir)?;
        let guard = lock(&dir.join("host.lock"))?;
        let target = dir.join("state");
        let receipt = dir.join("initialized.json");
        if !target.try_exists().map_err(|e| e.to_string())? {
            let staging = dir.join(".initializing");
            for item in fs::read_dir(dir).map_err(|e| e.to_string())? {
                let name = item.map_err(|e| e.to_string())?.file_name();
                if name != "host.lock" && name != ".initializing" {
                    return Err("refusing to initialize a nonempty host directory".into());
                }
            }
            let settings_file = staging.join("host.json");
            let previous = if staging.exists() {
                check_private(&staging)?;
                Some(load(&settings_file)?)
            } else {
                None
            };
            let settings = Settings::resolve(options, previous.as_ref())?;
            if previous.is_none() {
                let _reserved = std::iter::once(settings.listen)
                    .chain(VOTERS.into_iter().map(|id| settings.local_peer(id)))
                    .map(|address| {
                        std::net::TcpListener::bind(address)
                            .map_err(|error| format!("bind {address}: {error}"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if previous.is_none() {
                directory(&staging)?;
                save(&settings_file, &settings)?;
            }
            create_peer_certificates_for_nodes(&staging.join("tls"), MAX_STORAGE_NODES)?;
            for id in VOTERS {
                reserve_disk(&staging, id)?;
            }
            save(&staging.join("cluster.json"), &settings.genesis()?)?;
            fs::rename(&staging, &target).map_err(|e| e.to_string())?;
            RealFs::default().sync_dir(dir).map_err(|e| e.to_string())?;
            save(&receipt, &settings.cluster)?;
            return Ok(Self {
                dir: target,
                settings,
                _lock: guard,
            });
        }
        check_private(&target)?;
        let saved = load(&target.join("host.json"))?;
        let settings = Settings::resolve(options, Some(&saved))?;
        if receipt.try_exists().map_err(|e| e.to_string())? {
            if load::<String>(&receipt)? != settings.cluster {
                return Err("host state belongs to another cluster".into());
            }
        } else {
            save(&receipt, &settings.cluster)?;
        }
        let host = Self {
            dir: target,
            settings,
            _lock: guard,
        };
        host.local_nodes()?;
        Ok(host)
    }

    pub fn manifest(&self) -> PathBuf {
        self.dir.join("cluster.json")
    }

    pub fn local_address(&self, id: u64) -> Result<SocketAddr, String> {
        if !(1..=MAX_STORAGE_NODES as u64).contains(&id) {
            return Err(format!(
                "managed storage node id must be in 1..={MAX_STORAGE_NODES}"
            ));
        }
        Ok(self.settings.local_peer(id))
    }

    fn read_manifest(&self) -> Result<Manifest, String> {
        let mut actual: Manifest = load(&self.manifest())?;
        let joins = std::mem::take(&mut actual.join_peers);
        let peer_allowed_cidrs = std::mem::take(&mut actual.peer_allowed_cidrs);
        let allowlist = PeerAddrAllowlist::from_manifest_and_process_env(&peer_allowed_cidrs)?;
        if actual != self.settings.genesis()? {
            return Err("managed cluster manifest differs from the original host settings".into());
        }
        expansion::validate_additions(&actual, &joins, &allowlist)?;
        let known = self.dir.join("node-1/tablet-joins.json");
        if known.try_exists().map_err(|e| e.to_string())? {
            let persisted = expansion::load_additions(&known)?;
            if !joins.iter().take(persisted.len()).eq(&persisted) {
                return Err(
                    "managed membership cannot remove or readdress an enrolled peer".into(),
                );
            }
        }
        actual.join_peers = joins;
        actual.peer_allowed_cidrs = peer_allowed_cidrs;
        Ok(actual)
    }

    pub fn local_nodes(&self) -> Result<Vec<u64>, String> {
        let config = self.read_manifest()?;
        let mut local = VOTERS.to_vec();
        for (id, address) in &config.join_peers {
            if *address == self.settings.local_peer(*id) {
                local.push(*id);
            }
        }
        for &id in &local {
            disk(&self.dir, id)?;
        }
        Ok(local)
    }

    /// Serialize operator requests, independently of the long-lived supervisor lock.
    pub fn operator(dir: &Path) -> Result<Self, String> {
        check_private(dir)?;
        let state = dir.join("state");
        check_private(&state)?;
        let guard = lock(&state.join("membership.lock"))?;
        let saved = load(&state.join("host.json"))?;
        let settings = Settings::resolve(Options::default(), Some(&saved))?;
        Ok(Self {
            dir: state,
            settings,
            _lock: guard,
        })
    }

    pub fn count(&self) -> Result<u64, String> {
        let config = self.read_manifest()?;
        Ok((config.peers.len() + config.join_peers.len()) as u64)
    }

    pub fn add(&self, id: u64, external: Option<(SocketAddr, &Path)>) -> Result<(), String> {
        let mut config = self.read_manifest()?;
        let next = (config.peers.len() + config.join_peers.len() + 1) as u64;
        if !(4..=MAX_STORAGE_NODES as u64).contains(&id) || id > next {
            return Err(format!(
                "add storage nodes consecutively from 4 to {MAX_STORAGE_NODES}, next is {next}"
            ));
        }
        if id < next && external.is_none() {
            return Ok(());
        }
        let address = self.settings.peer_entry(id, external.map(|(peer, _)| peer));
        if config
            .join_peers
            .get(&id)
            .is_some_and(|previous| *previous != address)
        {
            return Err("cannot readdress an existing node".into());
        }
        config.join_peers.insert(id, address);
        let allowlist =
            PeerAddrAllowlist::from_manifest_and_process_env(&config.peer_allowed_cidrs)?;
        expansion::validate_additions(&config, &config.join_peers, &allowlist)?;
        if let Some((address, output)) = external {
            if self.settings.first_peer.ip().is_loopback() && !address.ip().is_loopback() {
                return Err("loopback genesis peers are unreachable from other hosts. Use a routable private --peer at first start".into());
            }
            if address.ip().is_loopback() != self.settings.first_peer.ip().is_loopback()
                || address == self.settings.listen
                || (1..=MAX_STORAGE_NODES as u64).any(|n| self.settings.local_peer(n) == address)
            {
                return Err("choose an external peer on the same type of network, outside the host's reserved ports".into());
            }
            if output
                .parent()
                .unwrap_or(Path::new(""))
                .join(".")
                .canonicalize()
                .map_err(|error| error.to_string())?
                .starts_with(self.dir.canonicalize().map_err(|error| error.to_string())?)
            {
                return Err("keep the invitation outside the private state directory".into());
            }
            export_node(&self.dir, id, &config, output)?;
        } else if id == next {
            reserve_disk(&self.dir, id)?;
        }
        if id == next {
            save(&self.manifest(), &config)?;
        }
        Ok(())
    }
}

fn reserve_disk(root: &Path, id: u64) -> Result<(), String> {
    let dir = root.join(format!("node-{id}"));
    if !dir.exists() {
        directory(&dir)?;
    }
    check_private(&dir)?;
    if fs::read_dir(&dir)
        .map_err(|e| e.to_string())?
        .next()
        .is_some()
    {
        return Err(format!("refusing to initialize nonempty node-{id}"));
    }
    save(&root.join(format!("bootstrap-{id}.json")), &id)
}

/// A missing directory or enrollment marker after first boot is a disk loss,
/// never permission to initialize an empty replacement.
pub fn disk(root: &Path, id: u64) -> Result<(PathBuf, bool), String> {
    let dir = root.join(format!("node-{id}"));
    check_private(&dir)?;
    let pending = root.join(format!("bootstrap-{id}.json"));
    if dir
        .join("tablet-enrolled")
        .try_exists()
        .map_err(|e| e.to_string())?
    {
        if pending.try_exists().map_err(|e| e.to_string())? {
            match fs::remove_file(&pending) {
                Ok(()) => RealFs::default()
                    .sync_dir(root)
                    .map_err(|e| e.to_string())?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        return Ok((dir, false));
    }
    if load::<u64>(&pending)? != id {
        return Err(format!("node-{id} has no valid first-start marker"));
    }
    Ok((dir, true))
}

fn export_node(root: &Path, id: u64, config: &Manifest, output: &Path) -> Result<(), String> {
    directory(output)?;
    let identity = output.join("identity");
    directory(&identity)?;
    let source = root.join("tls").join(format!("node-{id}"));
    for name in ["ca.pem", "cert.pem", "key.pem"] {
        let path = identity.join(name);
        fs::copy(source.join(name), &path).map_err(|e| format!("copy node identity: {e}"))?;
        fs::File::open(path)
            .and_then(|file| file.sync_all())
            .map_err(|e| e.to_string())?;
    }
    RealFs::default()
        .sync_dir(&identity)
        .map_err(|e| e.to_string())?;
    save(&output.join("cluster.json"), config)?;
    save(&output.join("member.json"), &id)
}

pub fn join_node(
    bundle: &Path,
    dir: &Path,
    options: ProductOpenOptions,
) -> Result<ProductNode, String> {
    check_private(bundle)?;
    let id: u64 = load(&bundle.join("member.json"))?;
    let manifest = bundle.join("cluster.json");
    let config: Manifest = load(&manifest)?;
    if !config.join_peers.contains_key(&id)
        || config.peers.len() != VOTERS.len()
        || config.auth_tokens_file.is_some()
        || config.require_route_key.is_some()
    {
        return Err("invalid node invitation".into());
    }
    let allowlist = PeerAddrAllowlist::from_manifest_and_process_env(&config.peer_allowed_cidrs)?;
    expansion::validate_additions(&config, &config.join_peers, &allowlist)?;
    if !dir.exists() {
        directory(dir)?;
    }
    check_private(dir)?;
    let _guard = lock(&dir.join("join.lock"))?;
    let settings = dir.join("member.json");
    if !settings.exists() {
        for item in fs::read_dir(dir).map_err(|e| e.to_string())? {
            let name = item.map_err(|e| e.to_string())?.file_name();
            if name == "cluster.json" && load::<Manifest>(&dir.join("cluster.json"))? == config {
                continue;
            }
            if name != "join.lock"
                && name != format!("node-{id}").as_str()
                && name != format!("bootstrap-{id}.json").as_str()
            {
                return Err("new member requires an empty data directory".into());
            }
        }
        reserve_disk(dir, id)?;
        save(&dir.join("cluster.json"), &config)?;
        save(&settings, &id)?;
    } else if load::<u64>(&settings)? != id {
        return Err("data directory belongs to another node".into());
    }
    let (data, bootstrap) = disk(dir, id)?;
    let local = dir.join("cluster.json");
    let mut disk_config: Manifest = load(&local)?;
    if !disk_config
        .join_peers
        .iter()
        .take(config.join_peers.len())
        .eq(&config.join_peers)
    {
        return Err("invitation conflicts with the stored addresses".into());
    }
    disk_config.join_peers.clone_from(&config.join_peers);
    if disk_config != config {
        return Err("invitation conflicts with this node's original cluster".into());
    }
    let node = ProductNode::open_with_options(
        data,
        &local,
        &bundle.join("identity"),
        id,
        bootstrap,
        options,
    )?;
    disk(dir, id)?;
    node.expansion.follow_voters();
    Ok(node)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_placement_and_process_targets_do_not_drift() {
        let settings = Settings::resolve(
            Options {
                wide_tenant: Some("large".into()),
                memory_mib: Some(896),
                ..Options::default()
            },
            None,
        )
        .unwrap();
        let manifest = settings.genesis().unwrap();
        assert_eq!(manifest.peers.len(), 3);
        assert!(manifest.join_peers.is_empty());
        assert_eq!(manifest.route_key_shared_k["large"], 32);
        assert!(settings.process_budget_mib().unwrap() * LOCAL_SLOTS <= 896);
        assert_eq!(
            Settings::resolve(Options::default(), Some(&settings)).unwrap(),
            settings
        );
        for option in [
            Options {
                peer: Some("127.0.0.1:9311".parse().unwrap()),
                ..Options::default()
            },
            Options {
                tablets: Some(16),
                ..Options::default()
            },
            Options {
                wide_tenant: Some("different".into()),
                ..Options::default()
            },
        ] {
            assert!(Settings::resolve(option, Some(&settings)).is_err());
        }
        for option in [
            Options {
                peer: Some("127.0.0.1:65531".parse().unwrap()),
                ..Options::default()
            },
            Options {
                listen: Some("0.0.0.0:9201".parse().unwrap()),
                ..Options::default()
            },
            Options {
                listen: Some("127.0.0.1:9306".parse().unwrap()),
                ..Options::default()
            },
            Options {
                memory_mib: Some(111),
                ..Options::default()
            },
            Options {
                tablets: Some(4),
                ..Options::default()
            },
        ] {
            assert!(Settings::resolve(option, None).is_err());
        }
    }

    #[test]
    fn a_lost_disk_cannot_be_reinitialized() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        reserve_disk(root, 2).unwrap();
        let (path, first) = disk(root, 2).unwrap();
        assert!(first);
        fs::write(path.join("tablet-enrolled"), b"hourwing-tablet-v1\n").unwrap();
        assert!(!disk(root, 2).unwrap().1);
        fs::rename(&path, root.join("detached")).unwrap();
        assert!(disk(root, 2).is_err());
        directory(&path).unwrap();
        assert!(disk(root, 2).is_err());
        let host = root.join("host");
        directory(&host).unwrap();
        save(&host.join("initialized.json"), &"existing").unwrap();
        assert!(Host::start(&host, Options::default()).is_err());
        assert!(!host.join("state").exists());
    }

    #[test]
    fn invalid_joins_do_not_publish_a_new_membership() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().to_owned();
        let host = Host {
            settings: Settings::resolve(Options::default(), None).unwrap(),
            _lock: lock(&dir.join("membership.lock")).unwrap(),
            dir,
        };
        let path = host.manifest();
        let genesis = host.settings.genesis().unwrap();
        save(&path, &genesis).unwrap();
        let invite = host.dir.join("invite");
        for addr in ["192.168.10.2:9301", "127.0.0.1:9201", "127.0.0.1:9306"] {
            assert!(host.add(4, Some((addr.parse().unwrap(), &invite))).is_err());
        }
        assert!(!invite.exists());
        assert!(host.add(5, None).is_err());
        assert_eq!(host.read_manifest().unwrap(), genesis);
        host.add(4, None).unwrap();
        let next = host.read_manifest().unwrap();
        assert!(host
            .add(4, Some(("127.0.0.1:9401".parse().unwrap(), &invite)))
            .is_err());
        host.add(4, None).unwrap();
        assert_eq!(host.read_manifest().unwrap(), next);
        directory(&host.dir.join("node-1")).unwrap();
        save(&host.dir.join("node-1/tablet-joins.json"), &next.join_peers).unwrap();
        save(&path, &genesis).unwrap();
        assert!(host.read_manifest().is_err());
    }
}
