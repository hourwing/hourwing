// SPDX-License-Identifier: Apache-2.0
//! Single-node mode: `hourwing start --single-node` runs one storage process that keeps the only
//! replica of every tablet.

use super::*;
use std::os::unix::fs::DirBuilderExt;

#[cfg(unix)]
#[path = "single/equipment_history.rs"]
mod equipment_history;

#[cfg(unix)]
#[path = "single/service_history.rs"]
mod service_history;

/// A `hourwing start --single-node` process for `root/data`, not yet started.
fn single_node(root: &Path) -> (Node, PathBuf) {
    // Start and restart from one copy, as `start_storage_cluster_named` does.
    let server = root.join("hourwing-test-server");
    fs::copy(env!("CARGO_BIN_EXE_hourwing"), &server).unwrap();
    let sockets = [
        TcpListener::bind("127.0.0.1:0").unwrap(),
        TcpListener::bind("127.0.0.1:0").unwrap(),
    ];
    let dir = root.join("data");
    let node = Node {
        id: 1,
        external: sockets[0].local_addr().unwrap(),
        peer: sockets[1].local_addr().unwrap(),
        tls: dir.join("state").join("tls"),
        dir,
        child: None,
    };
    (node, server)
}

fn single_command(node: &Node, server: &Path, log: &str) -> Command {
    let log = File::create(node.dir.with_file_name(log)).unwrap();
    let mut cmd = Command::new(server);
    cmd.args(["start", "--single-node", "--threads", "2", "--dir"])
        .arg(&node.dir)
        .arg("--listen")
        .arg(node.external.to_string())
        .arg("--peer")
        .arg(node.peer.to_string())
        .stdout(Stdio::null())
        .stderr(log);
    cmd
}

fn launch(node: &mut Node, server: &Path, log: &str) {
    node.child = Some(spawn(&mut single_command(node, server, log)));
}

/// Waits for the first acknowledged write after a restart and returns how long it took.
fn first_write(node: &Node, id: &str, since: Instant) -> Duration {
    eventually(&format!("the first write of {id}"), || {
        push(node, "", &[("single_probe", id, TIME_MS - 1_000, 2.0)])
            .ok()
            .filter(|(status, _)| *status == 204)
    });
    since.elapsed()
}

/// One process acknowledges writes after its own `fdatasync`, states RF=1 in its status, keeps
/// every acknowledged sample across `SIGKILL` and `SIGTERM`, leaves at once on `SIGTERM` because
/// its tablets have nowhere to go, and never starts an empty replacement for a lost disk.
#[cfg(unix)]
#[test]
fn single_node_mode_keeps_acknowledged_writes_and_never_reinitializes_a_lost_disk() {
    let temp = tempfile::tempdir().unwrap();
    let (mut node, server) = single_node(temp.path());
    launch(&mut node, &server, "first.log");
    wait_for_ready_ingresses(std::slice::from_ref(&node));

    let (status, body) = node.http("GET", "/api/v1/status/cluster", &[]).unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let data = serde_json::from_slice::<Value>(&body).unwrap()["data"].take();
    assert_eq!(data["replication_factor"], 1);
    let durability = data["durability"].as_str().unwrap();
    assert!(
        durability.contains("losing this disk loses acknowledged writes"),
        "{durability}"
    );
    assert_eq!(data["raft"]["members"], json!([1]));
    let tablets = data["tablets"].as_array().unwrap();
    assert_eq!(tablets.len(), 8);
    assert!(
        tablets
            .iter()
            .all(|t| t["primary_node"] == 1 && t["secondary_node"].is_null()),
        "{tablets:?}"
    );

    let ids: Vec<String> = (0..200).map(|i| i.to_string()).collect();
    for chunk in ids.chunks(20) {
        let samples: Vec<_> = chunk
            .iter()
            .map(|id| ("single_probe", id.as_str(), TIME_MS, 1.0))
            .collect();
        let (status, body) = push(&node, "", &samples).unwrap();
        assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
    }
    wait_for_query_readiness(&node, "", "count(single_probe)", &["200"]);

    node.kill();
    let restarted = Instant::now();
    launch(&mut node, &server, "killed.log");
    let writable = first_write(&node, "after-kill", restarted);
    eprintln!("single node: SIGKILL, then the first acknowledged write after {writable:?}");
    wait_for_query_readiness(&node, "", "count(single_probe)", &["201"]);

    let mut child = node.child.take().unwrap();
    let stopping = Instant::now();
    let signal = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(signal.success());
    let exit = child.wait().unwrap();
    let stopped = stopping.elapsed();
    assert!(exit.success(), "{exit:?}");
    eprintln!("single node: SIGTERM exit after {stopped:?}");
    assert!(stopped < Duration::from_secs(10), "{stopped:?}");
    let restarted = Instant::now();
    launch(&mut node, &server, "stopped.log");
    let writable = first_write(&node, "after-stop", restarted);
    eprintln!("single node: SIGTERM, then the first acknowledged write after {writable:?}");
    wait_for_query_readiness(&node, "", "count(single_probe)", &["202"]);

    node.kill();
    let disk = node.dir.join("state").join("node-1");
    fs::rename(&disk, temp.path().join("lost-node-1")).unwrap();
    fs::DirBuilder::new().mode(0o700).create(&disk).unwrap();
    let mut refused = spawn(&mut single_command(&node, &server, "lost.log"));
    let deadline = Instant::now() + Duration::from_secs(10);
    let exit = loop {
        if let Some(exit) = refused.try_wait().unwrap() {
            break exit;
        }
        if Instant::now() > deadline {
            let _ = refused.kill();
            panic!("single node started on a lost disk");
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert!(!exit.success());
    let log = fs::read_to_string(temp.path().join("lost.log")).unwrap();
    assert!(log.contains("lost its data"), "{log}");
    assert!(fs::read_dir(&disk).unwrap().next().is_none());
}
