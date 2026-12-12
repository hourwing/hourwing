// SPDX-License-Identifier: Apache-2.0
//! Run the installed CLI's supervisor, invitation, learner and original gateway.
use super::*;

struct Task {
    process: Child,
    log: PathBuf,
}

impl Task {
    fn run(root: &Path, label: &str, args: &[&str]) -> Self {
        let log = root.join(format!("{label}.log"));
        let output = File::create(&log).unwrap();
        let process = spawn(
            Command::new(root.join("hourwing-test-server"))
                .current_dir(root)
                .args(args)
                .stdout(output.try_clone().unwrap())
                .stderr(output),
        );
        Self { process, log }
    }
    fn output(&self) -> String {
        fs::read_to_string(&self.log).unwrap()
    }
    fn completed(&mut self, success: bool) -> bool {
        let Some(status) = self.process.try_wait().unwrap() else {
            return false;
        };
        assert_eq!(status.success(), success, "{status}: {}", self.output());
        true
    }
    fn wait(&mut self, success: bool) {
        eventually("CLI command", || self.completed(success).then_some(()));
    }
    fn ready(&mut self) {
        eventually("supervisor reported all RF=2 leases", || {
            assert!(!self.completed(false), "{}", self.output());
            self.output().contains("Hourwing ready").then_some(())
        });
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
    }
}

fn contiguous() -> Vec<TcpListener> {
    eventually("six consecutive free peer ports", || {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = first.local_addr().unwrap().port();
        let mut sockets = vec![first];
        for offset in 1..6 {
            sockets.push(TcpListener::bind(("127.0.0.1", base.checked_add(offset)?)).ok()?);
        }
        Some(sockets)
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
    let mut sockets = contiguous();
    sockets.push(TcpListener::bind("127.0.0.1:0").unwrap());
    sockets.push(TcpListener::bind("127.0.0.1:0").unwrap());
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
    let wave = |times: &mut Vec<i64>| {
        let index = times.len();
        let time = (start + index as i64) * 1000;
        let data: Vec<_> = names
            .iter()
            .enumerate()
            .map(|(id, name)| ("online", name.as_str(), time, (index * SERIES + id) as f64))
            .collect();
        let (status, body) = push(gateway, ROUTE, &data).unwrap();
        assert_eq!(
            status,
            204,
            "wave {index}: {}",
            String::from_utf8_lossy(&body)
        );
        times.push(time);
        let expected = index * SERIES * SERIES + SERIES * (SERIES - 1) / 2;
        assert_eq!(
            values(gateway, ROUTE, "sum(online)", time / 1000),
            [expected.to_string()]
        );
    };
    wave(&mut times);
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
    wave(&mut times);
    let incoming = [
        "join",
        "--cluster",
        "invite",
        "--dir",
        "other",
        "--memory-budget-mib",
        "192",
    ];
    let mut learner = Task::run(root, "learner", &incoming);
    for count in 4..=6 {
        let target = count.to_string();
        let args = ["join", "--cluster", "host", "--node", &target];
        let mut join = Task::run(root, &format!("wait-{count}"), &args);
        let until = Instant::now() + Duration::from_secs(75);
        while !join.completed(true) {
            assert!(
                Instant::now() < until,
                "{}\n{}\n{}",
                join.output(),
                host.output(),
                learner.output()
            );
            wave(&mut times);
            thread::sleep(Duration::from_millis(180));
        }
        Task::run(root, &format!("again-{count}"), &args).wait(true);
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
        assert_history(gateway, &times);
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
    let mut fourth = Task::run(root, "restart-other", &incoming);
    second.ready();
    assert_history(gateway, &times);
    wave(&mut times);
    assert_history(gateway, &times);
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
