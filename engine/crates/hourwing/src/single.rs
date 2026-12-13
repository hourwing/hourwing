// SPDX-License-Identifier: Apache-2.0
//! `hourwing start --single-node`: one storage process that keeps the only replica of every
//! tablet. The private directory follows `hourwing start`: `host.lock`, a `state/` directory
//! published by one rename with the one-peer manifest, the TLS identities and `node-1/`, and an
//! `initialized.json` receipt. Node 1 bootstraps only while its first-start marker exists, so a
//! directory that lost its data is never reinitialized as an empty replacement.
use hourwing_cluster::memory::MemoryBudget;
use hourwing_cluster::product::{
    create_peer_certificates_for_nodes, ProductNode, ProductOpenOptions,
};
use hourwing_cluster::NodeRole;
use hourwing_faultfs::{Fs, LockGuard, RealFs};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) const USAGE: &str =
    "usage: hourwing start --single-node [--dir ./hourwing-data] [--listen 127.0.0.1:9201]
                     [--peer 127.0.0.1:9301] [--tablet-count 8] [--retention-period DUR]
                     [--memory-percent 60] [--memory-budget-mib N] [--threads N] [--allow-anonymous]
                     [--log-format text|json] [--log-level FILTER]
Single-node mode runs one storage process that keeps the only replica of every tablet: a write
is acknowledged after one local fdatasync, and losing this disk loses acknowledged writes. The
directory can never join or become a cluster. --peer (the mutual-TLS peer RPC address) and
--tablet-count are fixed on first start; a later --retention-period overrides the saved period
for that run.";

const STAGING: &str = ".initializing-single";

struct Args {
    dir: PathBuf,
    listen: SocketAddr,
    peer: Option<SocketAddr>,
    tablets: Option<u16>,
    retention: Option<String>,
    memory_percent: u8,
    memory_mib: Option<u64>,
    threads: usize,
    allow_anonymous: bool,
    log_format: Option<String>,
    log_level: Option<String>,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("./hourwing-data"),
            listen: ([127, 0, 0, 1], 9201).into(),
            peer: None,
            tablets: None,
            retention: None,
            memory_percent: 60,
            memory_mib: None,
            threads: std::thread::available_parallelism().map_or(4, |n| n.get()),
            allow_anonymous: false,
            log_format: None,
            log_level: None,
        }
    }
}

fn parse<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String> {
    value
        .parse()
        .map_err(|_| format!("invalid {flag}: {value}"))
}

/// Parses the arguments after `start`. Returns `None` for `--help`.
fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Option<Args>, String> {
    let mut parsed = Args::default();
    let mut seen = BTreeSet::new();
    while let Some(arg) = args.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag.to_owned(), Some(value.to_owned())),
            None => (arg, None),
        };
        if !seen.insert(flag.clone()) {
            return Err(format!("repeated {flag}"));
        }
        match flag.as_str() {
            "--help" | "-h" => return Ok(None),
            "--single-node" if inline.is_none() => continue,
            "--allow-anonymous" if inline.is_none() => {
                parsed.allow_anonymous = true;
                continue;
            }
            _ => {}
        }
        let value = match inline {
            Some(value) => value,
            None => args.next().unwrap_or_default(),
        };
        if value.is_empty() || value.starts_with("--") {
            return Err(format!("missing value for {flag}"));
        }
        match flag.as_str() {
            "--dir" => parsed.dir = PathBuf::from(value),
            "--listen" => parsed.listen = parse(&flag, &value)?,
            "--peer" => parsed.peer = Some(parse(&flag, &value)?),
            "--tablet-count" => parsed.tablets = Some(parse(&flag, &value)?),
            "--retention-period" => parsed.retention = Some(value),
            "--memory-percent" => parsed.memory_percent = parse(&flag, &value)?,
            "--memory-budget-mib" => parsed.memory_mib = Some(parse(&flag, &value)?),
            "--threads" => parsed.threads = parse(&flag, &value)?,
            "--log-format" => parsed.log_format = Some(value),
            "--log-level" => parsed.log_level = Some(value),
            _ => return Err(format!("unexpected {flag}\n{USAGE}")),
        }
    }
    if parsed.listen.port() == 0 {
        return Err("--listen needs a nonzero port".into());
    }
    Ok(Some(parsed))
}

pub(super) fn run(args: impl Iterator<Item = String>) -> Result<(), String> {
    let Some(args) = parse_args(args)? else {
        println!("{USAGE}");
        return Ok(());
    };
    hourwing_cluster::logging::init(args.log_format.as_deref(), args.log_level.as_deref())?;
    let memory = MemoryBudget::detect(args.memory_percent, args.memory_mib)?;
    let retention_override_ms = args
        .retention
        .as_deref()
        .map(hourwing_cluster::parse_retention_duration_ms)
        .transpose()?;
    let layout = Layout::open(&args)?;
    let node = ProductNode::open_with_options(
        layout.state.join("node-1"),
        &layout.state.join("cluster.json"),
        &layout.state.join("tls").join("node-1"),
        1,
        layout.first_start,
        ProductOpenOptions {
            role: NodeRole::All,
            memory,
            retention_override_ms,
            allow_anonymous: args.allow_anonymous,
            ..ProductOpenOptions::default()
        },
    )?;
    layout.enrolled()?;
    let runtime = crate::runtime(args.threads);
    let result = runtime.block_on(node.serve(&args.listen.to_string()));
    drop(runtime);
    result.and(node.close())
}

/// Refuses `hourwing start` without `--single-node`, and `hourwing join`, on a single-node
/// directory before they touch it.
pub(super) fn refuse_cluster_use(dir: &Path) -> Result<(), String> {
    match load(&dir.join("state").join("cluster.json")) {
        Ok(manifest) if manifest["peers"].as_object().is_some_and(|p| p.len() == 1) => Err(format!(
            "{} runs single-node mode, which keeps one replica and can never join or become a cluster. Restart it with hourwing start --single-node --dir {}",
            dir.display(),
            dir.display()
        )),
        _ => Ok(()),
    }
}

/// An open single-node directory, locked while the node runs.
struct Layout {
    state: PathBuf,
    first_start: bool,
    _lock: LockGuard,
}

impl Layout {
    fn open(args: &Args) -> Result<Self, String> {
        let dir = &args.dir;
        if !dir.try_exists().map_err(|e| e.to_string())? {
            private_directory(dir)?;
        }
        check_private(dir)?;
        let lock = RealFs::default()
            .lock_exclusive(&dir.join("host.lock"))
            .map_err(|e| format!("cannot lock {}: {e}", dir.display()))?;
        let state = dir.join("state");
        if !state.try_exists().map_err(|e| e.to_string())? {
            initialize(dir, &state, args)?;
        }
        check_private(&state)?;
        let manifest = load(&state.join("cluster.json"))?;
        check_saved(&manifest, args)?;
        let receipt = dir.join("initialized.json");
        if !receipt.try_exists().map_err(|e| e.to_string())? {
            save(&receipt, &manifest["cluster"])?;
        } else if load(&receipt)? != manifest["cluster"] {
            return Err("the state directory belongs to another cluster".into());
        }
        Ok(Self {
            first_start: first_start(&state)?,
            state,
            _lock: lock,
        })
    }

    /// Clears the first-start marker once node 1 has enrolled.
    fn enrolled(&self) -> Result<(), String> {
        if first_start(&self.state)? {
            return Err("node 1 did not enroll".into());
        }
        Ok(())
    }
}

/// Publishes `state/` with one rename. Only an interrupted first start leaves the staging
/// directory, which holds nothing but new identities and an empty node directory.
fn initialize(dir: &Path, state: &Path, args: &Args) -> Result<(), String> {
    for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
        let name = entry.map_err(|e| e.to_string())?.file_name();
        if name != "host.lock" && name != STAGING {
            return Err(format!(
                "refusing to initialize {}: the directory is not empty, and a directory that lost its state is never reinitialized",
                dir.display()
            ));
        }
    }
    let manifest = genesis(args)?;
    let staging = dir.join(STAGING);
    if staging.try_exists().map_err(|e| e.to_string())? {
        fs::remove_dir_all(&staging).map_err(|e| format!("remove {}: {e}", staging.display()))?;
    }
    private_directory(&staging)?;
    create_peer_certificates_for_nodes(&staging.join("tls"), 1)?;
    private_directory(&staging.join("node-1"))?;
    save(&staging.join("bootstrap-1.json"), &json!(1))?;
    save(&staging.join("cluster.json"), &manifest)?;
    fs::rename(&staging, state).map_err(|e| format!("publish {}: {e}", state.display()))?;
    sync_dir(dir)
}

fn private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
    }
}

/// The one-peer manifest of a new directory.
fn genesis(args: &Args) -> Result<Value, String> {
    let peer = args.peer.unwrap_or(([127, 0, 0, 1], 9301).into());
    if !private(peer.ip()) || peer.port() == 0 {
        return Err("--peer needs a private or loopback address with a nonzero port".into());
    }
    let tablets = args.tablets.unwrap_or(8);
    if !(2..=4096).contains(&tablets) || !tablets.is_power_of_two() {
        return Err("--tablet-count must be a power of two in 2..=4096".into());
    }
    // Fail before publishing a directory whose fixed peer address cannot be served.
    let _reserved = [args.listen, peer]
        .into_iter()
        .map(|address| TcpListener::bind(address).map_err(|e| format!("bind {address}: {e}")))
        .collect::<Result<Vec<_>, _>>()?;
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_nanos();
    let mut manifest = json!({
        "cluster": format!("hourwing-{created:x}"),
        "peers": {"1": peer},
        "tablets": tablets,
        "self_monitoring": true,
    });
    if let Some(period) = &args.retention {
        manifest["retention_period"] = json!(period);
    }
    Ok(manifest)
}

/// A restart may change runtime options only: the manifest is part of the disk identity.
fn check_saved(manifest: &Value, args: &Args) -> Result<(), String> {
    let peers = manifest["peers"].as_object().map_or(0, |peers| peers.len());
    if peers != 1 {
        return Err(format!(
            "this directory holds a {peers}-node cluster; start it without --single-node"
        ));
    }
    let saved_peer = manifest["peers"]["1"].as_str().unwrap_or_default();
    if let Some(peer) = args.peer.filter(|peer| peer.to_string() != saved_peer) {
        return Err(format!(
            "--peer {peer} differs from {saved_peer}, which is fixed on first start"
        ));
    }
    let saved_tablets = manifest["tablets"].as_u64().unwrap_or_default();
    if let Some(tablets) = args
        .tablets
        .filter(|&tablets| u64::from(tablets) != saved_tablets)
    {
        return Err(format!(
            "--tablet-count {tablets} differs from {saved_tablets}, which is fixed on first start"
        ));
    }
    if args.listen.to_string() == saved_peer {
        return Err(format!("--listen {saved_peer} is the peer RPC address"));
    }
    Ok(())
}

/// Whether node 1 has yet to enroll. Once it has, a missing directory or enrollment marker is a
/// lost disk, never permission to start an empty replacement.
fn first_start(state: &Path) -> Result<bool, String> {
    let data = state.join("node-1");
    let marker = state.join("bootstrap-1.json");
    let pending = marker.try_exists().map_err(|e| e.to_string())?;
    let enrolled = data
        .join("tablet-enrolled")
        .try_exists()
        .map_err(|e| e.to_string())?;
    if !enrolled && !pending {
        return Err(format!(
            "{} lost its data after the first start. Single-node mode keeps no other replica, so it never starts an empty replacement: restore the directory, or start a new one",
            data.display()
        ));
    }
    check_private(&data)?;
    if enrolled && pending {
        fs::remove_file(&marker).map_err(|e| format!("remove {}: {e}", marker.display()))?;
        sync_dir(state)?;
    }
    Ok(!enrolled)
}

fn private_directory(path: &Path) -> Result<(), String> {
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

fn sync_dir(path: &Path) -> Result<(), String> {
    RealFs::default()
        .sync_dir(path)
        .map_err(|e| format!("sync {}: {e}", path.display()))
}

fn load(path: &Path) -> Result<Value, String> {
    let bytes = fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display()))
}

/// Replaces `path` durably: write and sync a temporary file, rename it, sync the directory.
fn save(path: &Path, value: &Value) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?;
    let tmp = path.with_extension("tmp");
    let mut file = fs::File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("{}: {e}", tmp.display()))?;
    fs::rename(&tmp, path).map_err(|e| format!("{}: {e}", path.display()))?;
    sync_dir(path.parent().ok_or("a saved file needs a directory")?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(args: &[&str]) -> impl Iterator<Item = String> {
        args.iter()
            .map(|arg| (*arg).to_owned())
            .collect::<Vec<_>>()
            .into_iter()
    }

    /// Arguments for `dir` with two free loopback ports.
    fn args(dir: &Path) -> Args {
        let sockets = [
            TcpListener::bind("127.0.0.1:0").unwrap(),
            TcpListener::bind("127.0.0.1:0").unwrap(),
        ];
        Args {
            dir: dir.to_owned(),
            listen: sockets[0].local_addr().unwrap(),
            peer: Some(sockets[1].local_addr().unwrap()),
            ..Args::default()
        }
    }

    #[test]
    fn arguments_keep_defaults_and_reject_repeats_and_other_modes() {
        let parsed = parse_args(strings(&["--single-node"])).unwrap().unwrap();
        assert_eq!(parsed.dir, PathBuf::from("./hourwing-data"));
        assert_eq!(parsed.listen, "127.0.0.1:9201".parse().unwrap());
        assert!(parsed.peer.is_none() && parsed.tablets.is_none() && !parsed.allow_anonymous);
        let parsed = parse_args(strings(&[
            "--dir",
            "data",
            "--single-node",
            "--listen=0.0.0.0:9300",
            "--allow-anonymous",
            "--tablet-count",
            "16",
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(parsed.dir, PathBuf::from("data"));
        assert_eq!(parsed.listen, "0.0.0.0:9300".parse().unwrap());
        assert_eq!(parsed.tablets, Some(16));
        assert!(parsed.allow_anonymous);
        assert!(parse_args(strings(&["--single-node", "--help"]))
            .unwrap()
            .is_none());
        for bad in [
            &["--dir", "a", "--dir", "b"][..],
            &["--dir"],
            &["--dir", "--single-node"],
            &["--wide-tenant", "acme"],
            &["--node", "2"],
            &["--single-node=yes"],
            &["--listen", "127.0.0.1:0"],
            &["--tablet-count", "many"],
        ] {
            assert!(parse_args(strings(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_first_start_publishes_one_peer_and_a_lost_disk_is_never_reinitialized() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("data");
        let first = args(&dir);
        let layout = Layout::open(&first).unwrap();
        assert!(layout.first_start);
        let error = Layout::open(&first).err().unwrap();
        assert!(error.contains("cannot lock"), "{error}");
        let state = dir.join("state");
        let manifest = load(&state.join("cluster.json")).unwrap();
        assert_eq!(manifest["peers"], json!({"1": first.peer.unwrap()}));
        assert_eq!(manifest["tablets"], 8);
        assert_eq!(manifest["self_monitoring"], true);
        assert_eq!(
            load(&dir.join("initialized.json")).unwrap(),
            manifest["cluster"]
        );
        assert!(state.join("tls/node-1/cert.pem").exists());
        assert!(state.join("tls/gateway/cert.pem").exists());
        assert!(!state.join("tls/node-2").exists());
        check_private(&state.join("node-1")).unwrap();
        drop(layout);

        // Until node 1 enrolls, every start bootstraps it.
        let layout = Layout::open(&first).unwrap();
        assert!(layout.first_start);
        assert_eq!(layout.enrolled().unwrap_err(), "node 1 did not enroll");
        fs::write(
            state.join("node-1/tablet-enrolled"),
            b"hourwing-tablet-v1\n",
        )
        .unwrap();
        layout.enrolled().unwrap();
        assert!(!state.join("bootstrap-1.json").exists());
        drop(layout);

        // Runtime options may change; the manifest may not.
        let mut restart = args(&dir);
        restart.peer = first.peer;
        restart.retention = Some("30d".into());
        assert!(!Layout::open(&restart).unwrap().first_start);
        for (peer, tablets) in [(None, Some(16)), (Some(args(&dir).listen), None)] {
            let changed = Args {
                dir: dir.clone(),
                peer: peer.or(first.peer),
                tablets,
                ..args(&dir)
            };
            let error = Layout::open(&changed).err().unwrap();
            assert!(error.contains("fixed on first start"), "{error}");
        }
        let overlapping = Args {
            dir: dir.clone(),
            listen: first.peer.unwrap(),
            peer: None,
            ..Args::default()
        };
        assert!(Layout::open(&overlapping).is_err());

        // A wiped or missing node directory is a lost disk.
        fs::rename(state.join("node-1"), temp.path().join("lost")).unwrap();
        let error = Layout::open(&restart).err().unwrap();
        assert!(error.contains("lost its data"), "{error}");
        private_directory(&state.join("node-1")).unwrap();
        let error = Layout::open(&restart).err().unwrap();
        assert!(error.contains("lost its data"), "{error}");
        assert!(!state.join("bootstrap-1.json").exists());

        // So is a missing state directory under an initialized one.
        fs::rename(&state, temp.path().join("lost-state")).unwrap();
        let error = Layout::open(&restart).err().unwrap();
        assert!(error.contains("refusing to initialize"), "{error}");
        assert!(!state.exists());
    }

    #[test]
    fn an_interrupted_first_start_restarts_from_scratch_and_clusters_are_refused() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("data");
        private_directory(&dir).unwrap();
        private_directory(&dir.join(STAGING)).unwrap();
        fs::write(dir.join(STAGING).join("cluster.json"), b"{").unwrap();
        assert!(Layout::open(&args(&dir)).unwrap().first_start);
        assert!(!dir.join(STAGING).exists());

        let cluster = temp.path().join("cluster");
        private_directory(&cluster).unwrap();
        private_directory(&cluster.join("state")).unwrap();
        let peers = json!({"1": "127.0.0.1:9301", "2": "127.0.0.1:9302", "3": "127.0.0.1:9303"});
        save(
            &cluster.join("state/cluster.json"),
            &json!({"cluster": "three", "peers": peers, "tablets": 64}),
        )
        .unwrap();
        let error = Layout::open(&args(&cluster)).err().unwrap();
        assert!(error.contains("3-node cluster"), "{error}");
        refuse_cluster_use(&cluster).unwrap();
        assert!(refuse_cluster_use(&dir)
            .unwrap_err()
            .contains("runs single-node mode"));
        refuse_cluster_use(&temp.path().join("missing")).unwrap();

        let other = temp.path().join("other");
        private_directory(&other).unwrap();
        fs::write(other.join("notes.txt"), b"mine").unwrap();
        assert!(Layout::open(&args(&other)).is_err());
        assert!(!other.join("state").exists());
    }
}
