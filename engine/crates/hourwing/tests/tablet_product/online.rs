// SPDX-License-Identifier: Apache-2.0

use super::*;

#[path = "online/managed.rs"]
mod managed;

#[path = "online/exemplar_handoff.rs"]
mod exemplar_handoff;

#[path = "online/tenant_metadata.rs"]
mod tenant_metadata;

#[cfg(all(unix, debug_assertions))]
#[path = "online/histogram_handoff.rs"]
mod histogram_handoff;

#[path = "online/quota_handoff.rs"]
mod quota_handoff;

const ROUTE: &str = "/r/large";
const SERIES: usize = 1024;
const TABLETS: u16 = 16;

fn join(root: &Path, tls: &Path, config: &Path, id: u64) -> Node {
    issue_for_nodes(&root.join("hourwing-test-server"), tls, id);
    let dir = root.join(format!("process-{id}"));
    fs::create_dir(&dir).unwrap();
    let sockets = [0, 1].map(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let mut node = Node {
        id,
        external: sockets[0].local_addr().unwrap(),
        peer: sockets[1].local_addr().unwrap(),
        dir,
        tls: tls.to_owned(),
        child: None,
    };
    let mut topology: Value = serde_json::from_slice(&fs::read(config).unwrap()).unwrap();
    assert_eq!(topology["peers"].as_object().unwrap().len(), 3);
    topology["join_peers"][id.to_string()] = json!(node.peer);
    let staged = root.join("next.json");
    fs::write(&staged, serde_json::to_vec(&topology).unwrap()).unwrap();
    fs::rename(staged, config).unwrap();
    drop(sockets);
    node.start(config, true);
    node
}

/// Read local storage fences directly. A catalog coverage flag alone does not prove
/// that two different disks contain the acknowledged prefix at the same epoch.
fn acknowledged_pairs(nodes: &[Node]) -> BTreeMap<u64, (u64, u64)> {
    let mut pairs = BTreeMap::new();
    let mut roles = BTreeSet::new();
    for node in nodes {
        let status = node.status().unwrap();
        for tablet in status["storage"]["tablets"].as_array().unwrap() {
            let role = tablet["role"].as_str().unwrap().to_ascii_lowercase();
            if !matches!(role.as_str(), "primary" | "secondary") {
                continue;
            }
            let id = tablet["tablet"].as_u64().unwrap();
            let epoch = tablet["epoch"].as_u64().unwrap();
            let committed = tablet["committed"].as_u64().unwrap();
            assert_eq!(tablet["durable"], committed, "node {}: {tablet}", node.id);
            assert!(roles.insert((id, role)), "duplicate role: {tablet}");
            if let Some(peer) = pairs.insert(id, (epoch, committed)) {
                assert_eq!(peer, (epoch, committed), "replica disagreement: {tablet}");
            }
        }
    }
    assert_eq!(pairs.len(), usize::from(TABLETS));
    assert_eq!(roles.len(), pairs.len() * 2);
    pairs
}

fn assert_history(ingress: &Node, times: &[i64]) {
    assert_metric_history(ingress, times, "online");
}

fn assert_metric_history(ingress: &Node, times: &[i64], name: &str) {
    let path = format!("{ROUTE}/api/v1/export?match%5B%5D={name}");
    let (status, bytes) = ingress.http("GET", &path, &[]).unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
    let mut seen = BTreeSet::new();
    for line in String::from_utf8(bytes).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let id: usize = row["metric"]["id"].as_str().unwrap().parse().unwrap();
        assert!(id < SERIES && seen.insert(id));
        assert_eq!(row["timestamps"], json!(times), "series {id}");
        let values = row["values"].as_array().unwrap();
        assert_eq!(values.len(), times.len());
        for (wave, value) in values.iter().enumerate() {
            assert_eq!(value.as_f64().unwrap(), (wave * SERIES + id) as f64);
        }
    }
    assert_eq!(seen.len(), SERIES);
}

#[test]
fn online_expansion_preserves_existing_series_through_every_epoch_and_restart() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, tls, config) = start_storage_cluster(
        root.path(),
        json!({"cluster": "online", "route_key_shared_k": {"large": 32}}),
        3,
        TABLETS,
    );
    wait_for_ready_ingresses(&nodes);
    let gateway = scale::gateway(root.path(), &config, &tls);
    wait_for_ready_ingresses(std::slice::from_ref(&gateway));
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 3600;
    let names: Vec<_> = (0..SERIES).map(|index| index.to_string()).collect();
    let archive = start - 2 * 86_400;
    let old: Vec<_> = names
        .iter()
        .map(|name| ("archive", name.as_str(), archive * 1000, 1.0))
        .collect();
    assert_eq!(push(&gateway, ROUTE, &old).unwrap().0, 204);
    let mut times = Vec::new();
    let wave = |ingress: &Node, times: &mut Vec<i64>| {
        let index = times.len();
        let timestamp = 1000 * (start + index as i64);
        let batch: Vec<_> = names
            .iter()
            .enumerate()
            .map(|(id, name)| {
                (
                    "online",
                    name.as_str(),
                    timestamp,
                    (index * SERIES + id) as f64,
                )
            })
            .collect();
        let (status, body) = push(ingress, ROUTE, &batch).unwrap();
        assert_eq!(
            status,
            204,
            "wave {index}: {}",
            String::from_utf8_lossy(&body)
        );
        times.push(timestamp);
    };
    wave(&gateway, &mut times);
    wave(&nodes[0], &mut times);
    let original: Vec<_> = nodes
        .iter()
        .map(|node| node.child.as_ref().unwrap().id())
        .collect();
    for count in 4..=6 {
        nodes.push(join(root.path(), &tls, &config, count));
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let ingress = if times.len() % 2 == 0 {
                &gateway
            } else {
                &nodes[1]
            };
            wave(ingress, &mut times);
            for index in [0, times.len() - 1] {
                let expected = index * SERIES * SERIES + SERIES * (SERIES - 1) / 2;
                assert_eq!(
                    values(&gateway, ROUTE, "sum(online)", times[index] / 1000),
                    [expected.to_string()]
                );
            }
            let state = raft_disk_state(&nodes[0]);
            let catalog = &state["catalog"];
            if catalog["storage_nodes"].as_object().unwrap().len() == count as usize
                && catalog["expansion"].is_null()
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "stalled at {count}: {}",
                catalog["expansion"]
            );
            thread::sleep(Duration::from_millis(100));
        }
        wait_for_ready_ingresses(&nodes);
        wait_for_dual_coverage(&nodes[0], "both copies verified after expansion");
        assert_eq!(
            original,
            nodes[..3]
                .iter()
                .map(|node| node.child.as_ref().unwrap().id())
                .collect::<Vec<_>>()
        );
        let mut total = 0;
        for node in &nodes {
            let status = node.status().unwrap();
            assert_eq!(status["raft"]["members"], json!([1, 2, 3]));
            assert_eq!(
                status["raft"]["learners"],
                json!((4..=count).collect::<Vec<_>>())
            );
            let storage = &status["storage"];
            let primary = storage["tablets"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|tablet| {
                    tablet["role"]
                        .as_str()
                        .unwrap()
                        .eq_ignore_ascii_case("primary")
                })
                .count();
            assert!((primary as f64 - f64::from(TABLETS) / count as f64).abs() < 1.0);
            let active = storage["active_series"].as_u64().unwrap();
            assert!(active > 0, "node {} received no existing series", node.id);
            total += active;
        }
        assert_eq!(total, SERIES as u64);
        let newest = nodes.last().unwrap();
        let before = acknowledged_pairs(&nodes);
        assert_eq!(push(newest, ROUTE, &old).unwrap().0, 204);
        assert_eq!(
            acknowledged_pairs(&nodes),
            before,
            "pre-join retry appended again"
        );
        assert_eq!(
            values(newest, ROUTE, "sum(archive)", archive),
            [SERIES.to_string()]
        );
        let delayed = [(
            "archive",
            "0",
            (archive - count as i64) * 1000,
            count as f64,
        )];
        assert_eq!(push(newest, ROUTE, &delayed).unwrap().0, 204);
        wave(newest, &mut times);
        assert_history(newest, &times);
    }
    let confirmed = acknowledged_pairs(&nodes);
    for node in &mut nodes {
        node.kill();
    }
    for node in &mut nodes {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes);
    assert_eq!(acknowledged_pairs(&nodes), confirmed);
    assert_history(&nodes[5], &times);
    assert_eq!(
        values(&nodes[5], ROUTE, "sum(archive)", archive),
        [SERIES.to_string()]
    );
    for count in 4..=6 {
        assert_eq!(
            values(&nodes[4], ROUTE, "archive{id=\"0\"}", archive - count),
            [count.to_string()]
        );
    }
    wave(&nodes[0], &mut times);
    assert_history(&gateway, &times);
}

#[test]
fn online_expansion_resumes_after_joiner_crashes_before_handoff() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, tls, config) = start_storage_cluster(
        root.path(),
        json!({"cluster": "interrupted", "route_key_shared_k": {"large": 32}}),
        3,
        TABLETS,
    );
    wait_for_ready_ingresses(&nodes);
    let names: Vec<_> = (0..SERIES).map(|index| index.to_string()).collect();
    let send = |node: &Node, wave: usize| {
        let batch: Vec<_> = names
            .iter()
            .enumerate()
            .map(|(id, name)| {
                (
                    "online",
                    name.as_str(),
                    TIME_MS + wave as i64 * 1000,
                    (wave * SERIES + id) as f64,
                )
            })
            .collect();
        push(node, ROUTE, &batch).unwrap().0
    };
    assert_eq!(send(&nodes[0], 0), 204);
    nodes.push(join(root.path(), &tls, &config, 4));
    let deadline = Instant::now() + Duration::from_secs(35);
    let intended = loop {
        let state = raft_disk_state(&nodes[0]);
        let catalog = &state["catalog"];
        if catalog["tablets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tablet| tablet["secondary"] == 4 && tablet["secondary_caught_up"] == false)
        {
            break catalog["expansion"]["primaries"]
                .as_array()
                .unwrap()
                .clone();
        }
        assert!(Instant::now() < deadline, "no expansion in progress");
        thread::sleep(Duration::from_millis(10));
    };
    nodes[3].kill();
    // Every tablet is represented in this wave. A partial write to the old primary
    // must not produce a success while the new secondary is unavailable.
    assert_eq!(send(&nodes[0], 1), 503);
    nodes[3].start(&config, false);
    eventually("resume the original placement", || {
        let state = raft_disk_state(&nodes[0]);
        (state["catalog"]["expansion"].is_null()
            && intended
                .iter()
                .all(|id| placement(&state, id.as_u64().unwrap())["primary"] == 4))
        .then_some(())
    });
    wait_for_dual_coverage(&nodes[0], "restarted joiner has a verified pair");
    assert_eq!(send(&nodes[3], 1), 204);
    acknowledged_pairs(&nodes);
    assert_history(&nodes[2], &[TIME_MS, TIME_MS + 1000]);
}
