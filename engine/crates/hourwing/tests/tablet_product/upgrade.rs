// SPDX-License-Identifier: Apache-2.0
//! A rolling upgrade on three real processes. Debug builds let a process act as the next
//! release through `HOURWING_TEST_VERSIONS`, which speaks peer protocol 1..=2 and runs cluster
//! versions 1..=2.

use super::*;

#[cfg(all(unix, debug_assertions))]
#[path = "upgrade/learner_raise.rs"]
mod learner_raise;

#[cfg(all(unix, debug_assertions))]
#[path = "upgrade/native_histograms.rs"]
pub(super) mod native_histograms;

const NEXT: &str = "peer=1..=2,cluster=1..=2";
const OBSERVE_DIR: &str = "HOURWING_TEST_RAFT_OBSERVE_DIR";
const OBSERVE_LIVE: &str = "HOURWING_TEST_RAFT_OBSERVE_LIVE";

// The version range is cached per process. Select NEXT before the first read
// in an isolated copy of this test binary, without retrying a failed v1 read.
fn read_next_raft_disk_state(dir: &Path, live: bool) -> Result<Value, String> {
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "upgrade::raft_readers_reject_corrupt_state",
            "--nocapture",
        ])
        .env("HOURWING_TEST_VERSIONS", NEXT)
        .env(OBSERVE_DIR, dir)
        .env(OBSERVE_LIVE, if live { "1" } else { "0" })
        .output()
        .expect("start NEXT Raft observer");
    assert!(
        output.status.success(),
        "NEXT Raft observer exited with {}",
        output.status
    );
    // libtest writes its own output to stdout. Keep the image in the private
    // stderr pipe and distinguish a reader error from a missing/broken child.
    serde_json::from_slice(&output.stderr).expect("expected one NEXT Raft observation")
}

#[test]
fn raft_readers_reject_corrupt_state() {
    if let Some(dir) = std::env::var_os(OBSERVE_DIR) {
        assert_eq!(hourwing_cluster::version::cluster_versions().max, 2);
        let dir = Path::new(&dir);
        #[cfg(debug_assertions)]
        let result = if std::env::var(OBSERVE_LIVE).as_deref() == Ok("1") {
            hourwing_cluster::control_plane::read_live_raft_state_image_for_test(
                &dir.join("raft-state.json"),
                || thread::sleep(Duration::from_millis(125)),
            )
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).map_err(|e| e.to_string()))
        } else {
            read_raft_disk_state(dir)
        };
        #[cfg(not(debug_assertions))]
        let result = read_raft_disk_state(dir);
        let encoded = serde_json::to_vec(&result).unwrap();
        std::io::stderr().write_all(&encoded).unwrap();
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raft-state.json");
    fs::write(&path, b"{").unwrap();
    assert!(read_raft_disk_state(dir.path()).is_err());
    assert!(read_next_raft_disk_state(dir.path(), false).is_err());
    assert!(read_next_raft_disk_state(dir.path(), true).is_err());
    assert_eq!(fs::read(path).unwrap(), b"{");
}

#[cfg(unix)]
fn next_raft_disk_state(node: &Node) -> Value {
    read_next_raft_disk_state(&node.dir.join("disk"), node.child.is_some())
        .unwrap_or_else(|err| panic!("node {} NEXT Raft state: {err}", node.id))
}

#[cfg(unix)]
pub(super) fn wait_for_next_dual_coverage(node: &Node, label: &str) -> Value {
    wait_for_dual_coverage_with(label, || next_raft_disk_state(node))
}

/// Starts `node` on its existing disk as this release (`None`) or as the one `versions` names.
fn start_release(node: &mut Node, config: &Path, versions: Option<&str>) {
    start_release_with(node, config, versions, &[]);
}

fn start_release_with(node: &mut Node, config: &Path, versions: Option<&str>, args: &[&str]) {
    let log = File::options()
        .create(true)
        .append(true)
        .open(node.dir.join("restart.log"))
        .unwrap();
    let mut cmd = Command::new(config.with_file_name("hourwing-test-server"));
    cmd.arg("--tablet-cluster-dir")
        .arg(node.dir.join("disk"))
        .arg("--tablet-config")
        .arg(config)
        .arg("--peer-tls-dir")
        .arg(node.tls.join(format!("node-{}", node.id)))
        .arg("--tablet-node")
        .arg(node.id.to_string())
        .arg("--listen")
        .arg(node.external.to_string())
        .args(["--threads", "2"])
        .args(args)
        .env_remove("HOURWING_TEST_VERSIONS")
        .stdout(Stdio::null())
        .stderr(log);
    if let Some(versions) = versions {
        cmd.env("HOURWING_TEST_VERSIONS", versions);
    }
    node.child = Some(spawn(&mut cmd));
}

/// A planned stop: `SIGTERM`, and the process must exit cleanly.
fn stop(node: &mut Node) {
    let mut child = node.child.take().unwrap();
    let signal = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(signal.success());
    let exit = child.wait().unwrap();
    assert!(exit.success(), "node {} exit: {exit:?}", node.id);
}

fn ready(nodes: &[Node]) {
    eventually("every ingress ready", || {
        nodes
            .iter()
            .all(|n| n.http("GET", "/-/ready", &[]).is_ok_and(|r| r.0 == 200))
            .then_some(())
    });
}

/// The cluster version each node has applied.
fn applied_versions(nodes: &[Node]) -> Option<Vec<u64>> {
    nodes
        .iter()
        .map(|n| n.status().ok()?["raft"]["cluster_version"].as_u64())
        .collect()
}

fn write_series(nodes: &[Node], ids: std::ops::Range<u32>) {
    let ids: Vec<String> = ids.map(|id| id.to_string()).collect();
    let samples: Vec<_> = ids
        .iter()
        .map(|id| ("upgrade_probe", id.as_str(), TIME_MS, 1.0))
        .collect();
    eventually("acknowledged write", || {
        let (status, body) = push(&nodes[0], "", &samples).ok()?;
        if status == 503 {
            return None;
        }
        assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
        Some(())
    });
}

#[cfg(debug_assertions)]
#[test]
fn tablet_product_version_flag_names_the_release_and_the_versions_it_runs() {
    let output = Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .arg("--version")
        .env("HOURWING_TEST_VERSIONS", NEXT)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!(
            "hourwing {} (peer protocol 1..=2, cluster versions 1..=2)\n",
            hourwing_cluster::version::RELEASE
        )
    );
}

#[cfg(all(unix, debug_assertions))]
#[test]
fn tablet_product_rolling_upgrade_raises_the_cluster_version_after_the_last_node() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = start_nodes(temp.path(), json!({"cluster": "rolling-upgrade"}));
    ready(&nodes);
    assert_eq!(
        eventually("cluster versions", || applied_versions(&nodes)),
        [1, 1, 1]
    );
    write_series(&nodes, 0..8);

    for index in 0..3 {
        stop(&mut nodes[index]);
        start_release(&mut nodes[index], &config, Some(NEXT));
        ready(&nodes);
        if index == 0 {
            // Until the cluster version is raised, a node may roll back to this release.
            stop(&mut nodes[0]);
            start_release(&mut nodes[0], &config, None);
            ready(&nodes);
            write_series(&nodes, 8..12);
            stop(&mut nodes[0]);
            start_release(&mut nodes[0], &config, Some(NEXT));
            ready(&nodes);
        }
        if index < 2 {
            // A node still on this release holds the cluster version back.
            thread::sleep(Duration::from_secs(2));
            assert_eq!(applied_versions(&nodes).unwrap(), [1, 1, 1]);
            let leader = nodes[0].status().unwrap()["raft"]["leader"]
                .as_u64()
                .unwrap();
            let builds = nodes[leader as usize - 1].status().unwrap()["raft"]["builds"].clone();
            assert_eq!(
                builds["3"]["build"]["cluster_versions"],
                json!({"min": 1, "max": 1}),
                "{builds}"
            );
        }
    }
    eventually("cluster version 2 everywhere", || {
        (applied_versions(&nodes)? == [2, 2, 2]).then_some(())
    });
    write_series(&nodes, 12..16);

    // After the raise, this release no longer starts on any disk of the cluster.
    stop(&mut nodes[1]);
    start_release(&mut nodes[1], &config, None);
    let exit = nodes[1].child.take().unwrap().wait().unwrap();
    assert!(!exit.success());
    let log = fs::read_to_string(nodes[1].dir.join("restart.log")).unwrap();
    assert!(
        log.contains(
            "raft-state.json is at cluster version 2, and this build runs cluster versions 1"
        ),
        "{log}"
    );
    start_release(&mut nodes[1], &config, Some(NEXT));
    ready(&nodes);
    wait_for_query_readiness(&nodes[2], "", "count(upgrade_probe)", &["16"]);
}

/// Appends `id` to the join list and returns its node, not yet started.
fn joiner(root: &Path, tls: &Path, config: &Path, id: u64) -> Node {
    issue_for_nodes(&config.with_file_name("hourwing-test-server"), tls, id);
    let dir = root.join(format!("process-{id}"));
    fs::create_dir(&dir).unwrap();
    let sockets = [0, 1].map(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let node = Node {
        id,
        external: sockets[0].local_addr().unwrap(),
        peer: sockets[1].local_addr().unwrap(),
        dir,
        tls: tls.to_owned(),
        child: None,
    };
    let mut topology: Value = serde_json::from_slice(&fs::read(config).unwrap()).unwrap();
    topology["join_peers"][id.to_string()] = json!(node.peer);
    let staged = root.join("next.json");
    fs::write(&staged, serde_json::to_vec(&topology).unwrap()).unwrap();
    fs::rename(staged, config).unwrap();
    drop(sockets);
    node
}

fn learners(node: &Node) -> Option<Value> {
    Some(node.status().ok()?["raft"]["learners"].clone())
}

/// Each tablet's epoch and members in the observed catalog.
fn members(state: &Value) -> Vec<(u64, u64, u64, u64)> {
    state["catalog"]["tablets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let field = |name: &str| t[name].as_u64().unwrap();
            (
                field("tablet_id"),
                field("epoch"),
                field("primary"),
                field("secondary"),
            )
        })
        .collect()
}

/// After a raise, a storage node that joins on the previous release must not enter Raft: the
/// leader checks its announced build before it adds the learner. Membership and placement stay
/// unchanged until the same disk restarts on a build that runs the raised version.
#[cfg(all(unix, debug_assertions))]
#[test]
fn tablet_product_join_needs_a_build_that_runs_the_cluster_version() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, tls, config) =
        start_storage_cluster(temp.path(), json!({"cluster": "versioned-join"}), 3, 16);
    ready(&nodes);
    for index in 0..nodes.len() {
        stop(&mut nodes[index]);
        start_release(&mut nodes[index], &config, Some(NEXT));
        ready(&nodes);
    }
    eventually("cluster version 2 everywhere", || {
        (applied_versions(&nodes)? == [2, 2, 2]).then_some(())
    });
    write_series(&nodes, 0..8);
    let covered = wait_for_next_dual_coverage(&nodes[0], "both copies verified after the upgrade");
    let before = members(&covered);

    // The joiner runs this release, which cannot run cluster version 2. Running processes read
    // the new join list from the manifest.
    let mut late = joiner(temp.path(), &tls, &config, 4);
    start_release_with(&mut late, &config, None, &["--tablet-bootstrap"]);
    let leader = eventually("a leader that heard the joiner", || {
        let leader = nodes[0].status().ok()?["raft"]["leader"].as_u64()?;
        let status = nodes[leader as usize - 1].status().ok()?;
        (status["raft"]["builds"]["4"]["build"]["cluster_versions"] == json!({"min": 1, "max": 1}))
            .then_some(leader)
    });
    thread::sleep(Duration::from_secs(3));
    for node in &nodes {
        assert_eq!(learners(node).unwrap(), json!([]), "node {}", node.id);
    }
    let state = next_raft_disk_state(&nodes[leader as usize - 1]);
    assert_eq!(
        state["catalog"]["storage_nodes"].as_object().unwrap().len(),
        3
    );
    assert!(state["catalog"]["expansion"].is_null());
    assert_eq!(members(&state), before);
    let log = fs::read_to_string(nodes[leader as usize - 1].dir.join("restart.log")).unwrap();
    assert!(
        log.contains("node 4 has not announced a build that runs cluster version 2"),
        "{log}"
    );

    // The same disk joins once it runs a build of the raised version.
    late.kill();
    start_release(&mut late, &config, Some(NEXT));
    nodes.push(late);
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let catalog = next_raft_disk_state(&nodes[0])["catalog"].clone();
        if learners(&nodes[0]) == Some(json!([4]))
            && catalog["expansion"].is_null()
            && catalog["storage_nodes"].as_object().unwrap().len() == 4
        {
            break;
        }
        assert!(Instant::now() < deadline, "node 4 did not join: {catalog}");
        thread::sleep(Duration::from_millis(250));
    }
    ready(&nodes);
    wait_for_next_dual_coverage(&nodes[0], "both copies verified after the join");
    assert_eq!(applied_versions(&nodes).unwrap(), [2, 2, 2, 2]);
    write_series(&nodes, 8..16);
    wait_for_query_readiness(&nodes[3], "", "count(upgrade_probe)", &["16"]);
}
