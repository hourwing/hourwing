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

fn write_log_filter() -> String {
    let base = std::env::var("HOURWING_LOG")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| hourwing_cluster::logging::DEFAULT_FILTER.to_owned());
    format!("{base},hourwing_cluster::write_attempt=trace")
}

fn join(root: &Path, tls: &Path, config: &Path, id: u64) -> Node {
    join_with_env(root, tls, config, id, &[])
}

fn join_with_env(root: &Path, tls: &Path, config: &Path, id: u64, env: &[(&str, &str)]) -> Node {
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
    node.start_with_options_and_env(config, true, &[], env);
    node
}

// Product writes return Full<Bytes>: a bodyless 204 or a length-delimited
// rejection. A complete frame still has to pass the original EOF check.
fn complete_write_reply(bytes: &[u8]) -> Option<(u16, &[u8])> {
    let sep = bytes.windows(4).position(|x| x == b"\r\n\r\n")?;
    let header = std::str::from_utf8(&bytes[..sep]).ok()?;
    let status = header.split_whitespace().nth(1)?.parse().ok()?;
    let body = &bytes[sep + 4..];
    let length: usize = if status == 204 {
        0
    } else {
        header
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))?
            .1
            .trim()
            .parse()
            .ok()?
    };
    (body.len() == length).then_some((status, body))
}

#[test]
fn online_write_framing_separates_incomplete_reply_from_waiting_for_eof() {
    for (bytes, status) in [
        (b"HTTP/1.1 204 No Content\r\n\r\n".as_slice(), 204),
        (
            b"HTTP/1.1 503 Unavailable\r\ncontent-length: 3\r\n\r\nerr".as_slice(),
            503,
        ),
    ] {
        for end in 0..bytes.len() {
            assert!(complete_write_reply(&bytes[..end]).is_none());
        }
        assert_eq!(complete_write_reply(bytes).unwrap().0, status);
    }
}

fn wave_tag(bytes: &[u8]) -> u64 {
    let hash = hourwing_tablet_contract::protocol_digest(b"write-observation", bytes);
    u64::from_be_bytes(hash[..8].try_into().unwrap())
}

// The tempdir goes away on unwind. Keep just the final matching trace events,
// including a primary rejection that a periodic log collector could miss.
fn report_wave_trace(root: &Path, target: u64, port: Option<u16>, body: &[u8], tag: u64) {
    use hourwing_tablet_contract::{protocol_digest, ScopeGroupId, SubBatchId, TabletId};
    use std::io::{BufRead, BufReader};

    let digest = protocol_digest(b"remote-write-request-body-v1", body);
    let mut keys = BTreeSet::from([format!("tag={tag}")]);
    if let Some(port) = port {
        keys.insert(format!("client_port={port}"));
    }
    for tablet in 1..=TABLETS {
        let id = SubBatchId::derive(&digest, ScopeGroupId::SHARED, TabletId(u64::from(tablet)));
        keys.insert(format!("job={}", wave_tag(&id.0.to_le_bytes())));
    }
    let logs = [
        "gateway.log",
        "first.log",
        "learner.log",
        "restart.log",
        "restart-other.log",
    ]
    .into_iter()
    .map(PathBuf::from)
    .chain((1..=target).flat_map(|id| {
        ["first", "restart"].map(|name| PathBuf::from(format!("process-{id}/{name}.log")))
    }));
    for path in logs {
        let Ok(log) = File::open(root.join(&path)) else {
            continue;
        };
        let mut tail = std::collections::VecDeque::new();
        for line in BufReader::new(log).lines().map_while(Result::ok) {
            let mut fields = line.split_ascii_whitespace().skip(1);
            if fields.next() == Some("TRACE")
                && fields.next() == Some("hourwing_cluster::write_attempt:")
                && fields.any(|field| keys.contains(field))
            {
                if tail.len() == 8 {
                    tail.pop_front();
                }
                tail.push_back(line);
            }
        }
        for event in tail {
            eprintln!("{} {event}", path.display());
        }
    }
}

fn push_wave(
    root: &Path,
    (ingress, ingress_id): (&Node, u64),
    phase: &str,
    target: u64,
    wave: usize,
    batch: &[(&str, &str, i64, f64)],
) {
    let body = push_body(batch);
    let start_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let start = Instant::now();
    let mut stage = "connect";
    let mut port = None;
    let mut connected_us = None;
    let mut sent_us = None;
    let mut first_us = None;
    let mut complete_us = None;
    let mut bytes = Vec::new();
    let result = (|| -> std::io::Result<()> {
        let mut stream = ingress.send_request(
            "POST",
            &format!("{ROUTE}/api/v1/write"),
            &body,
            None,
            |socket| {
                connected_us = Some(start.elapsed().as_micros());
                port = socket.local_addr().ok().map(|addr| addr.port());
                stage = "write_packet";
            },
        )?;
        sent_us = Some(start.elapsed().as_micros());
        stage = "wait_first_byte";
        let mut buf = [0; 8192];
        loop {
            match stream.read(&mut buf) {
                Ok(0) if complete_write_reply(&bytes).is_some() => {
                    stage = "eof";
                    return Ok(());
                }
                Ok(0) => {
                    stage = "early_eof";
                    return Err(std::io::ErrorKind::UnexpectedEof.into());
                }
                Ok(n) => {
                    first_us.get_or_insert_with(|| start.elapsed().as_micros());
                    bytes.extend_from_slice(&buf[..n]);
                    stage = if complete_write_reply(&bytes).is_some() {
                        complete_us = Some(start.elapsed().as_micros());
                        "wait_eof"
                    } else {
                        "read_response"
                    };
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    })();
    let reply = complete_write_reply(&bytes);
    if result.is_err() || !matches!(reply, Some((204, _))) {
        let elapsed_us = start.elapsed().as_micros();
        let tag = wave_tag(&body);
        let reason = match reply.map(|(_, body)| body) {
            Some(b"primary RPC: RF=2 write placement unavailable") => {
                "primary RPC: RF=2 write placement unavailable"
            }
            Some(b"RF=2 write placement unavailable") => "RF=2 write placement unavailable",
            Some(b"write admission timed out") => "write admission timed out",
            _ => "other",
        };
        eprintln!(
            "wave={wave} phase={phase} target={target} ingress={} listen_port={} client_port={port:?} run={:?} sample_ms={} start_ms={start_ms} tag={tag} stage={stage} connected_us={connected_us:?} sent_us={sent_us:?} first_us={first_us:?} complete_us={complete_us:?} elapsed_us={elapsed_us} received={} status={:?} reason={reason}",
            ingress_id, ingress.external.port(), root.file_name(), batch[0].2, bytes.len(), reply.map(|(code, _)| code)
        );
        report_wave_trace(root, target, port, &body, tag);
    }
    result.unwrap();
    assert_eq!(reply.unwrap().0, 204, "wave {wave}");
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
    let filter = write_log_filter();
    let env = [("HOURWING_LOG", filter.as_str())];
    let (mut nodes, tls, config) = prepare_storage_cluster_named(
        root.path(),
        json!({"cluster": "online", "route_key_shared_k": {"large": 32}}),
        3,
        TABLETS,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start_with_options_and_env(&config, true, &[], &env);
    }
    wait_for_ready_ingresses(&nodes);
    let gateway = scale::gateway_with_env(root.path(), &config, &tls, &env);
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
    let wave = |ingress: &Node, times: &mut Vec<i64>, target, phase| {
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
        push_wave(
            root.path(),
            (ingress, ingress.id),
            phase,
            target,
            index,
            &batch,
        );
        times.push(timestamp);
    };
    wave(&gateway, &mut times, 3, "initial");
    wave(&nodes[0], &mut times, 3, "initial");
    let original: Vec<_> = nodes
        .iter()
        .map(|node| node.child.as_ref().unwrap().id())
        .collect();
    for count in 4..=6 {
        nodes.push(join_with_env(root.path(), &tls, &config, count, &env));
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let ingress = if times.len() % 2 == 0 {
                &gateway
            } else {
                &nodes[1]
            };
            wave(ingress, &mut times, count, "joining");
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
        wave(newest, &mut times, count, "joined");
        assert_history(newest, &times);
    }
    let confirmed = acknowledged_pairs(&nodes);
    for node in &mut nodes {
        node.kill();
    }
    for node in &mut nodes {
        node.start_with_options_and_env(&config, false, &[], &env);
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
    wave(&nodes[0], &mut times, 6, "restarted");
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
