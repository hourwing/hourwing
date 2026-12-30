// SPDX-License-Identifier: Apache-2.0
//! Run the installed CLI's supervisor, invitation, learner and original gateway.
use super::*;
use std::io::{BufRead, BufReader};

fn managed_log_filter() -> String {
    format!(
        "{},hourwing_cluster::read_coverage=debug",
        write_log_filter()
    )
}

struct Task {
    process: Child,
    log: PathBuf,
}

impl Task {
    fn run(root: &Path, label: &str, args: &[&str]) -> Self {
        Self::run_with_env(root, label, args, &[])
    }
    fn run_with_env(root: &Path, label: &str, args: &[&str], env: &[(&str, &str)]) -> Self {
        let log = root.join(format!("{label}.log"));
        let output = File::create(&log).unwrap();
        let process = spawn(
            Command::new(root.join("hourwing-test-server"))
                .current_dir(root)
                .env("HOURWING_LOG", managed_log_filter())
                .env("HOURWING_LOG_FORMAT", "text")
                .envs(env.iter().copied())
                .args(args)
                .stdout(output.try_clone().unwrap())
                .stderr(output),
        );
        Self { process, log }
    }
    fn output(&self) -> String {
        fs::read_to_string(&self.log).unwrap()
    }
    // Keep addresses and invitation details from the process logs out of test failures.
    fn diagnostic(&self) -> String {
        format!(
            "{} (pid {})",
            self.log.file_stem().unwrap().to_string_lossy(),
            self.process.id()
        )
    }
    fn completed(&mut self, success: bool) -> bool {
        let Some(status) = self.process.try_wait().unwrap() else {
            return false;
        };
        assert_eq!(status.success(), success, "{}: {status}", self.diagnostic());
        true
    }
    fn wait(&mut self, success: bool) {
        eventually("CLI command", || self.completed(success).then_some(()));
    }
    fn ready(&mut self) {
        eventually("supervisor reported all RF=2 leases", || {
            assert!(!self.completed(false), "{}", self.diagnostic());
            self.output().contains("Hourwing ready").then_some(())
        });
    }
    fn assert_storage_serving(&self, node: u64) {
        // This lifecycle event is synchronous, unlike the queued write attempts.
        let id = format!("node={node}");
        let pid = format!("pid={}", self.process.id());
        assert!(
            self.output().lines().any(|line| {
                line.contains("INFO hourwing_cluster::product: storage node serving ")
                    && line.split_ascii_whitespace().any(|field| field == id)
                    && line.split_ascii_whitespace().any(|field| field == pid)
            }),
            "missing local serving event for node {node}"
        );
    }
    fn terminate(&mut self) {
        assert!(Command::new("kill")
            .arg("-TERM")
            .arg(self.process.id().to_string())
            .status()
            .unwrap()
            .success());
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        if self.process.try_wait().ok().flatten().is_none() {
            let _ = self.process.kill();
            let _ = self.process.wait();
        }
        // The temporary root is removed during unwinding. Only preserve the
        // typed read diagnostics, never the supervisor's invitation or addresses.
        if thread::panicking() {
            if let Ok(log) = File::open(&self.log) {
                for line in BufReader::new(log).lines().map_while(Result::ok) {
                    if line.split_ascii_whitespace().nth(2)
                        == Some("hourwing_cluster::read_coverage:")
                    {
                        eprintln!("{} {line}", self.diagnostic());
                    }
                }
            }
        }
    }
}

fn contiguous() -> Vec<TcpListener> {
    // The last two listeners start after many outbound connections. Using
    // ephemeral ports here can leave a future listen address in TIME_WAIT.
    // Probe a complete block below the default Linux and Darwin ephemeral
    // ranges, with a distinct starting block for concurrent test processes.
    let mut block = (std::process::id() % 2000) as u16;
    eventually("eight consecutive free supervisor ports", || {
        let base = 11000 + 8 * block;
        block = (block + 1) % 2000;
        (base..base + 8)
            .map(|port| TcpListener::bind(("127.0.0.1", port)).ok())
            .collect()
    })
}

fn pids(nodes: &[Node]) -> Vec<u64> {
    nodes
        .iter()
        .map(|node| node.status().unwrap()["storage"]["pid"].as_u64().unwrap())
        .collect()
}

/// Self-monitoring keeps writing during inspection. If we sampled the two
/// sides of its commit at different times, take a fresh set of disk fences.
fn check_disks(nodes: &[Node]) {
    eventually("all physical RF=2 fences agree", || {
        let mut pairs = BTreeMap::new();
        for node in nodes {
            let status = node.status().ok()?;
            for tablet in status["storage"]["tablets"].as_array()? {
                let primary = match tablet["role"].as_str()?.to_ascii_lowercase().as_str() {
                    "primary" => true,
                    "secondary" => false,
                    _ => continue,
                };
                let id = tablet["tablet"].as_u64()?;
                let epoch = tablet["epoch"].as_u64()?;
                let committed = tablet["committed"].as_u64()?;
                if tablet["durable"] != committed {
                    return None;
                }
                assert!(pairs
                    .insert((id, primary), (node.id, epoch, committed))
                    .is_none());
            }
        }
        for id in 1..=u64::from(TABLETS) {
            let (first, epoch, sequence) = pairs.get(&(id, true))?;
            let (second, other_epoch, other_sequence) = pairs.get(&(id, false))?;
            assert_ne!(first, second);
            if (epoch, sequence) != (other_epoch, other_sequence) {
                return None;
            }
        }
        Some(())
    });
}

#[test]
fn start_join_and_restart_preserve_series_and_follow_voters() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::copy(
        env!("CARGO_BIN_EXE_hourwing"),
        root.join("hourwing-test-server"),
    )
    .unwrap();
    let sockets = contiguous();
    let external = sockets[6].local_addr().unwrap();
    let nodes: Vec<_> = (1..=6)
        .map(|id| Node {
            id,
            external,
            peer: sockets[if id == 4 { 7 } else { id as usize - 1 }]
                .local_addr()
                .unwrap(),
            tls: root.join("host/state/tls"),
            dir: root.join(format!("host/state/node-{id}")),
            child: None,
        })
        .collect();
    drop(sockets);
    let mut host = Task::run(
        root,
        "first",
        &[
            "start",
            "--dir",
            "host",
            "--listen",
            &external.to_string(),
            "--peer",
            &nodes[0].peer.to_string(),
            "--tablet-count",
            "16",
            "--memory-budget-mib",
            "896",
            "--wide-tenant",
            "large",
        ],
    );
    host.ready();
    let originals = pids(&nodes[..3]);
    assert_eq!(originals.iter().collect::<BTreeSet<_>>().len(), 3);
    let mut duplicate = Task::run(root, "duplicate", &["start", "--dir", "host"]);
    duplicate.wait(false);
    assert!(duplicate.output().contains("cannot lock"));
    Task::run(root, "skip", &["join", "--cluster", "host", "--node", "5"]).wait(false);
    let gateway = &nodes[0];
    let names: Vec<_> = (0..SERIES).map(|id| id.to_string()).collect();
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 3600;
    let mut times = Vec::new();
    let wave = |times: &mut Vec<i64>, target, phase| {
        let index = times.len();
        let time = (start + index as i64) * 1000;
        let data: Vec<_> = names
            .iter()
            .enumerate()
            .map(|(id, name)| {
                (
                    "online_total",
                    name.as_str(),
                    time,
                    (index * SERIES + id) as f64,
                )
            })
            .collect();
        // All six Node handles use the original supervisor's gateway (sender 0).
        push_wave(root, (gateway, 0), phase, target, index, &data);
        times.push(time);
        let expected = index * SERIES * SERIES + SERIES * (SERIES - 1) / 2;
        assert_eq!(
            values(gateway, ROUTE, "sum(online_total)", time / 1000),
            [expected.to_string()]
        );
        if index > 0 {
            let end = time / 1000;
            let params = form_urlencoded::Serializer::new(String::new())
                .append_pair("query", "sum(rate(online_total[5m]))")
                .append_pair("start", &(end - 1).to_string())
                .append_pair("end", &end.to_string())
                .append_pair("step", "1")
                .finish();
            let (status, reply) = gateway
                .http("GET", &format!("{ROUTE}/api/v1/query_range?{params}"), &[])
                .unwrap();
            assert_eq!(
                status,
                200,
                "range wave {index}: {}",
                String::from_utf8_lossy(&reply)
            );
            let result: Value = serde_json::from_slice(&reply).unwrap();
            let rows = result["data"]["result"].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            let samples = rows[0]["values"].as_array().unwrap();
            assert_eq!(samples.len(), index.min(2));
            for (offset, sample) in samples.iter().rev().enumerate() {
                let wave = index - offset;
                assert_eq!(sample[0].as_f64().unwrap(), (end - offset as i64) as f64);
                let rate = sample[1].as_str().unwrap().parse::<f64>().unwrap();
                // For a gap of at least two seconds, rate extrapolates half
                // a sample interval on the left, stopping at counter zero.
                let expected_rate = match wave {
                    1..=298 => {
                        (0..SERIES)
                            .map(|id| wave * SERIES + id.min(SERIES / 2))
                            .sum::<usize>() as f64
                            / 300.0
                    }
                    299 => (wave * SERIES * SERIES + SERIES * (SERIES - 1) / 2) as f64 / 300.0,
                    _ => (SERIES * SERIES) as f64,
                };
                assert!(
                    (rate - expected_rate).abs() <= expected_rate * 1e-9,
                    "wave {wave}: {rate} vs {expected_rate}"
                );
            }
        }
    };
    let history = |phase: &str, members: usize, times: &[i64]| {
        eprintln!(
            "export online_total phase={phase} members={members} waves={} start_ms={}",
            times.len(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        assert_metric_history(gateway, times, "online_total");
    };
    wave(&mut times, 3, "managed-initial");
    let invite = [
        "join",
        "--cluster",
        "host",
        "--node",
        "4",
        "--peer",
        &nodes[3].peer.to_string(),
        "--out",
        "invite",
    ];
    Task::run(root, "issue", &invite).wait(true);
    let identity = root.join("invite/identity");
    assert_eq!(fs::read_dir(&identity).unwrap().count(), 3);
    for file in ["ca.pem", "cert.pem", "key.pem"] {
        assert_eq!(
            fs::read(identity.join(file)).unwrap(),
            fs::read(nodes[0].tls.join("node-4").join(file)).unwrap()
        );
    }
    assert!(!root.join("invite/ca.key").exists());
    assert!(!root.join("host/state/node-4").exists());
    Task::run(
        root,
        "pending",
        &["join", "--cluster", "host", "--node", "5"],
    )
    .wait(false);
    assert!(!root.join("host/state/node-5").exists());
    wave(&mut times, 4, "managed-invited");
    let incoming = [
        "join",
        "--cluster",
        "invite",
        "--dir",
        "other",
        "--memory-budget-mib",
        "192",
    ];
    let mut invalid = Task::run_with_env(
        root,
        "invalid-log",
        &incoming,
        &[("HOURWING_LOG", "invalid-level")],
    );
    invalid.wait(false);
    assert!(invalid.output().contains("hourwing: log filter"));
    assert!(!root.join("other").exists());

    let filter = format!("{},hourwing_cluster::product=info", managed_log_filter());
    let logging = [
        ("HOURWING_LOG", filter.as_str()),
        ("HOURWING_LOG_FORMAT", "text"),
    ];
    let mut learner = Task::run_with_env(root, "learner", &incoming, &logging);
    for count in 4..=6 {
        let target = count.to_string();
        let args = ["join", "--cluster", "host", "--node", &target];
        let mut join = Task::run(root, &format!("wait-{count}"), &args);
        let until = Instant::now() + Duration::from_secs(75);
        while !join.completed(true) {
            assert!(
                Instant::now() < until,
                "waiting for {count} nodes with {}, {}, {}",
                join.diagnostic(),
                host.diagnostic(),
                learner.diagnostic()
            );
            wave(&mut times, count as u64, "managed-joining");
            thread::sleep(Duration::from_millis(180));
        }
        Task::run(root, &format!("again-{count}"), &args).wait(true);
        if count == 4 {
            learner.assert_storage_serving(4);
        }
        let members = &nodes[..count];
        assert_eq!(originals, pids(&nodes[..3]));
        for node in members {
            let status = node.status().unwrap();
            assert_eq!(status["raft"]["members"], json!([1, 2, 3]));
            assert_eq!(
                status["raft"]["storage_nodes"].as_array().unwrap().len(),
                count
            );
            assert!(
                status["storage"]["active_series"].as_u64().unwrap() > 0,
                "node {} at {count} members",
                node.id
            );
        }
        check_disks(members);
        history("joined", count, &times);
    }
    let original: Value =
        serde_json::from_slice(&fs::read(root.join("invite/cluster.json")).unwrap()).unwrap();
    let followed: Value =
        serde_json::from_slice(&fs::read(root.join("other/cluster.json")).unwrap()).unwrap();
    assert_eq!(original["join_peers"].as_object().unwrap().len(), 1);
    assert_eq!(followed["join_peers"].as_object().unwrap().len(), 3);
    assert_eq!(followed["route_key_shared_k"]["large"], 32);
    host.terminate();
    learner.terminate();
    host.wait(true);
    learner.wait(true);
    for node in &nodes {
        assert!(TcpStream::connect_timeout(&node.peer, Duration::from_millis(100)).is_err());
    }
    assert!(TcpStream::connect_timeout(&external, Duration::from_millis(100)).is_err());
    Task::run(
        root,
        "conflict",
        &["start", "--dir", "host", "--tablet-count", "64"],
    )
    .wait(false);
    let mut second = Task::run(root, "restart", &["start", "--dir", "host"]);
    let mut fourth = Task::run_with_env(root, "restart-other", &incoming, &logging);
    second.ready();
    fourth.assert_storage_serving(4);
    history("restarted-before-write", nodes.len(), &times);
    wave(&mut times, 6, "managed-restarted");
    history("restarted-after-write", nodes.len(), &times);
    check_disks(&nodes);
    eprintln!(
        "verified {} points across 3→4→5→6 and restart",
        times.len() * SERIES
    );
    second.terminate();
    fourth.terminate();
    second.wait(true);
    fourth.wait(true);
}
