// SPDX-License-Identifier: Apache-2.0
//! Foreground supervisor for a local gateway and independent product processes.
use crate::status_cli::fetch_cluster_status;
use hourwing_cluster::memory::MemoryBudget;
use hourwing_cluster::product::{
    managed::{self, Host, Options},
    ProductOpenOptions,
};
use hourwing_cluster::NodeRole;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub(super) const USAGE:&str="usage: hourwing start [--dir ./hourwing-data] [--peer 127.0.0.1:9301] [--listen 127.0.0.1:9201]
                     [--tablet-count 64] [--wide-tenant NAME] [--retention-period DUR]
                     [--memory-percent 60] [--memory-budget-mib N]
       hourwing join --cluster HOST_DIR --node N [--peer ADDR --out NEW_BUNDLE_DIR]
       hourwing join --cluster BUNDLE_DIR --dir DATA_DIR [--memory-percent N] [--memory-budget-mib N]
Start runs three RF=2 storage processes and one loopback gateway. For cross-host joins,
supply a routable private --peer on first start. Adding storage does not move the three voters.
For one process that keeps one replica instead, see hourwing start --single-node --help.";

fn parse<T: std::str::FromStr>(key: &str, value: &str) -> Result<T, String> {
    value.parse().map_err(|_| format!("invalid {key}: {value}"))
}

pub(super) fn run(mut args: impl Iterator<Item = String>) -> Result<(), String> {
    let start = args.next().as_deref() == Some("start");
    let mut cluster = None;
    let mut dir = None;
    let mut node = None;
    let mut out = None;
    let mut options = Options::default();
    let mut seen = BTreeSet::new();
    while let Some(arg) = args.next() {
        if matches!(arg.as_str(), "--help" | "-h") {
            println!("{USAGE}");
            return Ok(());
        }
        let (flag, value) = match arg.split_once('=') {
            Some((flag, value)) => (flag, value.to_string()),
            None => (
                arg.as_str(),
                args.next()
                    .ok_or_else(|| format!("missing value for {arg}"))?,
            ),
        };
        if !seen.insert(flag.to_owned()) || value.is_empty() || value.starts_with("--") {
            return Err(format!("invalid or repeated {flag}"));
        }
        match flag {
            "--dir" => dir = Some(PathBuf::from(value)),
            "--peer" => options.peer = Some(parse(flag, &value)?),
            "--memory-percent" => options.memory_percent = Some(parse(flag, &value)?),
            "--memory-budget-mib" => options.memory_mib = Some(parse(flag, &value)?),
            "--tablet-count" if start => options.tablets = Some(parse(flag, &value)?),
            "--retention-period" if start => options.retention = Some(value),
            "--wide-tenant" if start => options.wide_tenant = Some(value),
            "--listen" if start => options.listen = Some(parse(flag, &value)?),
            "--node" if !start => node = Some(parse(flag, &value)?),
            "--cluster" if !start => cluster = Some(PathBuf::from(value)),
            "--out" if !start => out = Some(PathBuf::from(value)),
            _ => return Err(format!("unexpected {flag}\n{USAGE}")),
        }
    }
    if start {
        let dir = dir.unwrap_or_else(|| PathBuf::from("./hourwing-data"));
        crate::single::refuse_cluster_use(&dir)?;
        let host = Host::start(&dir, options)?;
        return supervise(host);
    }
    let cluster = cluster.ok_or("join requires --cluster HOST_DIR or --cluster BUNDLE_DIR")?;
    crate::single::refuse_cluster_use(&cluster)?;
    if let Some(dir) = dir {
        if options.peer.is_some() || out.is_some() || node.is_some() {
            return Err(USAGE.into());
        }
        crate::single::refuse_cluster_use(&dir)?;
        hourwing_cluster::logging::init(None, None)?;
        let memory =
            MemoryBudget::detect(options.memory_percent.unwrap_or(60), options.memory_mib)?;
        let member = managed::join_node(
            &cluster,
            &dir,
            ProductOpenOptions {
                role: NodeRole::Storage,
                memory,
                ..Default::default()
            },
        )?;
        let runtime = crate::runtime(2);
        let result = runtime.block_on(member.serve("127.0.0.1:0"));
        drop(runtime);
        return result.and(member.close());
    }
    if out.is_some() != options.peer.is_some()
        || options.memory_percent.is_some()
        || options.memory_mib.is_some()
    {
        return Err(USAGE.into());
    }
    add(
        &cluster,
        node.ok_or("specify the intended --node (4, 5 or 6) so retries cannot add an extra node")?,
        options.peer.zip(out.as_deref()),
    )
}

fn status(host: &Host) -> Result<Value, String> {
    let url = format!("http://{}", host.settings.listen);
    let (code, bytes) = fetch_cluster_status(&url, None)?;
    if code != 200 {
        return Err(format!("gateway HTTP {code}"));
    }
    let mut value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    let data = value["data"].take();
    if data["mode"] != "product" || data["cluster"] != host.settings.cluster {
        return Err("gateway does not serve this host directory".into());
    }
    Ok(data)
}

fn covered(data: &Value, expected: u64, tablets: u16) -> bool {
    let raft = &data["raft"];
    let Some(nodes) = data["nodes"].as_array() else {
        return false;
    };
    let Some(pairs) = data["tablets"].as_array() else {
        return false;
    };
    let Some(members) = raft["storage_nodes"].as_array() else {
        return false;
    };
    let node_ids: BTreeSet<_> = nodes
        .iter()
        .filter_map(|node| node["node_id"].as_u64())
        .collect();
    let tablet_ids: BTreeSet<_> = pairs
        .iter()
        .filter_map(|pair| pair["tablet_id"].as_u64())
        .collect();
    raft.get("expansion") == Some(&Value::Null)
        && raft["members"] == serde_json::json!([1, 2, 3])
        && members.len() == expected as usize
        && members.iter().filter_map(Value::as_u64).eq(1..=expected)
        && raft["learners"] == serde_json::json!((4..=expected).collect::<Vec<_>>())
        && nodes.len() == expected as usize
        && node_ids.iter().copied().eq(1..=expected)
        && nodes.iter().all(|node| {
            node["healthy"] == true
                && node["reachable"] == true
                && node["primary_tablets"]
                    .as_u64()
                    .is_some_and(|count| count > 0)
        })
        && pairs.len() == usize::from(tablets)
        && tablet_ids.len() == pairs.len()
        && pairs.iter().all(|pair| {
            pair["primary_healthy"] == true
                && pair["secondary_healthy"] == true
                && pair["primary_lease_valid"] == true
                && pair["primary_caught_up"] == true
                && pair["secondary_caught_up"] == true
                && pair["primary_node"]
                    .as_u64()
                    .is_some_and(|id| node_ids.contains(&id))
                && pair["secondary_node"]
                    .as_u64()
                    .is_some_and(|id| node_ids.contains(&id))
                && pair["primary_node"] != pair["secondary_node"]
        })
}

fn add(dir: &Path, target: u64, remote: Option<(SocketAddr, &Path)>) -> Result<(), String> {
    let host = Host::operator(dir)?;
    let count = host.count()?;
    let current = status(&host)?;
    if target > count && !covered(&current, count, host.settings.tablets) {
        return Err("wait for all existing nodes, primary leases and verified dual coverage before adding a node".into());
    }
    if target > count && remote.is_none() {
        let address = host.local_address(target)?;
        let _available =
            TcpListener::bind(address).map_err(|e| format!("cannot reserve {address}: {e}"))?;
    }
    host.add(target, remote)?;
    if let Some((_, out)) = remote {
        println!(
            "Prepared node {target}. Transfer only {} privately to the new host.",
            out.display()
        );
        println!("On that host run: hourwing join --cluster BUNDLE_DIR --dir DATA_DIR");
        println!("Admission is pending. Confirm dual coverage with hourwing status.");
        return Ok(());
    }
    eprintln!("hourwing: waiting for node {target} and verified dual coverage");
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if status(&host).is_ok_and(|data| covered(&data, count.max(target), host.settings.tablets))
        {
            println!("node {target} is online with RF=2 coverage");
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("node {target} is still pending. No rollback was attempted. Check hourwing status and retry with --node {target}"));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn spawn(host: &Host, id: u64) -> Result<Child, String> {
    let mut cmd = Command::new(std::env::current_exe().map_err(|e| e.to_string())?);
    use std::os::unix::process::CommandExt;
    cmd.process_group(0);
    cmd.stdin(Stdio::piped())
        .arg("--supervised")
        .arg("--tablet-config")
        .arg(host.manifest())
        .arg("--threads")
        .arg("2")
        .arg("--memory-percent")
        .arg(host.settings.memory_percent.to_string())
        .arg("--memory-budget-mib")
        .arg(host.settings.process_budget_mib()?.to_string());
    let tls = host.dir.join("tls");
    if id == 0 {
        cmd.args(["--role", "gateway", "--peer-tls-dir"])
            .arg(tls.join("gateway"))
            .arg("--listen")
            .arg(host.settings.listen.to_string());
    } else {
        let (data, bootstrap) = managed::disk(&host.dir, id)?;
        cmd.args(["--role", "storage", "--peer-tls-dir"])
            .arg(tls.join(format!("node-{id}")))
            .arg("--tablet-node")
            .arg(id.to_string())
            .arg("--tablet-cluster-dir")
            .arg(data)
            .args(["--listen", "127.0.0.1:0"]);
        if bootstrap {
            cmd.arg("--tablet-bootstrap");
        }
    }
    cmd.spawn().map_err(|e| format!("start child {id}: {e}"))
}

#[derive(Default)]
struct Processes(BTreeMap<u64, Child>);

impl Drop for Processes {
    fn drop(&mut self) {
        for child in self.0.values_mut() {
            drop(child.stdin.take());
        }
        let until = Instant::now() + Duration::from_secs(18);
        for child in self.0.values_mut() {
            while Instant::now() < until && matches!(child.try_wait(), Ok(None)) {
                std::thread::sleep(Duration::from_millis(50));
            }
            if !matches!(child.try_wait(), Ok(Some(_))) {
                let _ = child.kill();
            }
            let _ = child.wait();
        }
    }
}

fn supervise(host: Host) -> Result<(), String> {
    let mut initial = Vec::new();
    let mut addresses = vec![host.settings.listen];
    for id in host.local_nodes()? {
        addresses.push(host.local_address(id)?);
    }
    for address in addresses {
        initial.push(TcpListener::bind(address).map_err(|e| format!("bind {address}: {e}"))?);
    }
    drop(initial);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    rt.block_on(monitor(&host))
}

async fn monitor(host: &Host) -> Result<(), String> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut processes = Processes::default();
    let mut terminate = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|e| e.to_string())?;
    let mut started = false;
    let mut next_status = Instant::now();
    let mut previous_error = None;
    let mut attempts: BTreeMap<u64, (u8, Instant)> = BTreeMap::new();
    let mut next_warning = Instant::now() + Duration::from_secs(30);
    loop {
        tokio::select! {
            _ = terminate.recv() => return Ok(()),
            _ = interrupt.recv() => return Ok(()),
            _ = tokio::time::sleep(Duration::from_millis(250)) => {}
        }
        let local = match host.local_nodes() {
            Ok(local) => {
                previous_error = None;
                local
            }
            Err(error) if started => {
                if previous_error.as_ref() != Some(&error) {
                    eprintln!("hourwing: {error}");
                    previous_error = Some(error);
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        for id in local.into_iter().chain([0]) {
            if let Some(child) = processes.0.get_mut(&id) {
                let Some(status) = child.try_wait().map_err(|e| e.to_string())? else {
                    continue;
                };
                if !started {
                    return Err(format!("child {id} exited during startup ({status})"));
                }
                processes.0.remove(&id);
                eprintln!("hourwing: child {id} exited ({status})");
            }
            let (retry, next) = attempts.entry(id).or_insert((0, Instant::now()));
            if Instant::now() < *next {
                continue;
            }
            if Instant::now().saturating_duration_since(*next) > Duration::from_secs(60) {
                *retry = 0;
            }
            let delay = Duration::from_secs(1 << (*retry).min(5));
            *next = Instant::now() + delay;
            *retry = retry.saturating_add(1);
            match spawn(host, id) {
                Ok(child) => {
                    processes.0.insert(id, child);
                }
                Err(error) if started => {
                    eprintln!("hourwing: child {id}: {error}. Retrying in {delay:?}")
                }
                Err(error) => return Err(error),
            }
        }
        if !started && Instant::now() >= next_status {
            let count = host.count()?;
            if status(host).is_ok_and(|data| covered(&data, count, host.settings.tablets)) {
                println!(
                    "Hourwing ready at http://{} · RF=2 · {} tablets · {} MiB target per process",
                    host.settings.listen,
                    host.settings.tablets,
                    host.settings.process_budget_mib()?
                );
                started = true;
            } else if Instant::now() >= next_warning {
                eprintln!("hourwing: still waiting for all configured peers and RF=2 coverage. Check hourwing status --url http://{}",host.settings.listen);
                next_warning = Instant::now() + Duration::from_secs(30);
            }
            next_status = Instant::now() + Duration::from_millis(750);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn readiness_requires_the_whole_membership_and_verified_pairs() {
        let nodes: Vec<_> = (1..=4)
            .map(|id| {
                json!({
                    "node_id":id, "reachable":true, "healthy":true,"primary_tablets":1
                })
            })
            .collect();
        let pairs: Vec<_> = (1..=4)
            .map(|id| {
                json!({
                    "tablet_id":id, "primary_node":id, "secondary_node":id%4+1,
                    "primary_healthy":true, "secondary_healthy":true, "primary_lease_valid":true,
                    "primary_caught_up":true,"secondary_caught_up":true
                })
            })
            .collect();
        let good = json!({
            "nodes":nodes, "tablets":pairs,
            "raft":{"members":[1,2,3],"learners":[4],"storage_nodes":[1,2,3,4],"expansion":null}
        });
        assert!(covered(&good, 4, 4));
        for (path, value) in [
            ("/raft/expansion", json!({"target":4})),
            ("/raft/learners", json!([])),
            ("/nodes/3/node_id", json!(2)),
            ("/nodes/3/healthy", json!(false)),
            ("/tablets/0/tablet_id", json!(3)),
            ("/tablets/2/secondary_node", json!(3)),
            ("/tablets/2/secondary_node", json!(5)),
            ("/tablets/1/primary_lease_valid", json!(false)),
            ("/tablets/0/secondary_caught_up", json!(false)),
        ] {
            let mut bad = good.clone();
            *bad.pointer_mut(path).unwrap() = value;
            assert!(!covered(&bad, 4, 4), "{path}");
        }
        assert!(!covered(&good, 4, 8));
        assert!(!covered(&good, 5, 4));
    }
}
