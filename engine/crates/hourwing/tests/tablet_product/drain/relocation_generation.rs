// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 141): ABA-safe Raft voter relocation generation protection
//! (`expected_membership_log_id`, `expected_voters`) through real 4-node product CLI and HTTP
//! entrypoints.
//!
//! Scope boundary:
//! - Exercises a self-built 4-process RF=2 cluster on real loopback sockets and mTLS to verify
//!   forward relocation (`1 -> 4`), same-generation idempotent retries, reverse relocation
//!   (`4 -> 1`), and stale-generation rejection (`HTTP 409 conflict`) after the voter set returns
//!   to its original value (`A -> B -> A`), without `remove` or founding metadata changes.
//! - This is a local multi-process functional regression, not a cross-host migration proof.

use super::*;

const ROUTE: &str = "/r/v1:relocgen";
const METRIC: &str = "v1_reloc_gen_metric";
const TABLETS: usize = 8;
const SERIES: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
struct MembershipGen {
    term: u64,
    node_id: u64,
    index: u64,
}

impl MembershipGen {
    fn parse(val: &Value) -> Option<Self> {
        Some(Self {
            term: val["leader_id"]["term"].as_u64()?,
            node_id: val["leader_id"]["node_id"].as_u64()?,
            index: val["index"].as_u64()?,
        })
    }

    fn to_json(&self) -> Value {
        json!({
            "leader_id": {
                "term": self.term,
                "node_id": self.node_id,
            },
            "index": self.index,
        })
    }

    fn to_cli_token(&self) -> String {
        format!("{}:{}:{}", self.term, self.node_id, self.index)
    }
}

#[derive(Debug)]
struct RelocateReceipt {
    config_completed: bool,
    handoff_status: String,
    already_satisfied: bool,
    leader: Option<u64>,
    membership_log_id: MembershipGen,
    applied_voter_configs: Value,
    members: Value,
    learners: Value,
}

impl RelocateReceipt {
    fn parse(doc: &Value) -> Self {
        assert_eq!(doc["status"], "success", "expected success receipt: {doc}");
        let data = &doc["data"];
        let handoff_status = data["handoff_status"]
            .as_str()
            .expect("handoff_status string")
            .to_owned();
        assert!(
            matches!(handoff_status.as_str(), "completed" | "pending"),
            "unexpected handoff_status in relocate receipt: {doc}"
        );
        Self {
            config_completed: data["config_completed"]
                .as_bool()
                .expect("config_completed bool"),
            handoff_status,
            already_satisfied: data["already_satisfied"]
                .as_bool()
                .expect("already_satisfied bool"),
            leader: data["leader"].as_u64(),
            membership_log_id: MembershipGen::parse(&data["membership_log_id"])
                .expect("membership_log_id in relocate receipt"),
            applied_voter_configs: data["applied_voter_configs"].clone(),
            members: data["members"].clone(),
            learners: data["learners"].clone(),
        }
    }
}

fn post_json_admin(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(25)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    let mut out = Vec::new();
    stream.read_to_end(&mut out)?;
    let sep = out
        .windows(4)
        .position(|x| x == b"\r\n\r\n")
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "no HTTP header"))?;
    let header = std::str::from_utf8(&out[..sep]).unwrap_or("");
    let status = header
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    Ok((status, out[sep + 4..].to_vec()))
}

fn is_transient_503(status: u16, body: &[u8]) -> bool {
    if status != 503 {
        return false;
    }
    let Ok(doc) = serde_json::from_slice::<Value>(body) else {
        return true;
    };
    doc.get("errorType").and_then(Value::as_str) == Some("unavailable")
}

/// Submits `POST /api/v1/cluster/voters/relocate` with explicit precondition fields, retrying
/// only transport failures or transient HTTP 503 (`unavailable`). Returns `(status, json, attempts)`
/// on the first non-503 definitive response (never retrying 200, 400, or 409).
fn post_relocate_until_settled(
    node: &Node,
    old_voter: u64,
    new_voter: u64,
    expected_gen: &MembershipGen,
    expected_voters: &[u64],
) -> (u16, Value, usize) {
    let payload = json!({
        "old_voter": old_voter,
        "new_voter": new_voter,
        "expected_membership_log_id": expected_gen.to_json(),
        "expected_voters": expected_voters,
    })
    .to_string();
    let mut attempts = 0usize;
    let label = format!(
        "relocate {old_voter}->{new_voter} via node {} with gen {}",
        node.id,
        expected_gen.to_cli_token()
    );
    eventually(&label, || {
        attempts += 1;
        let Ok((status, body)) = post_json_admin(
            node.external,
            "/api/v1/cluster/voters/relocate",
            payload.as_bytes(),
        ) else {
            return None;
        };
        if is_transient_503(status, &body) {
            return None;
        }
        let doc: Value = serde_json::from_slice(&body).unwrap_or_else(|e| {
            panic!(
                "{label}: non-JSON HTTP {status} body ({e}): {}",
                String::from_utf8_lossy(&body)
            )
        });
        Some((status, doc, attempts))
    })
}

fn run_relocate_cli_once(
    bin: &Path,
    url: &str,
    old_voter: u64,
    new_voter: u64,
    precondition: Option<(&MembershipGen, &str)>,
) -> std::process::Output {
    let from_arg = old_voter.to_string();
    let to_arg = new_voter.to_string();
    let mut cmd = Command::new(bin);
    cmd.args(["relocate-voter", "--from", &from_arg, "--to", &to_arg]);
    if let Some((generation, voters_csv)) = precondition {
        cmd.args([
            "--expected-membership-log-id",
            &generation.to_cli_token(),
            "--expected-voters",
            voters_csv,
        ]);
    }
    cmd.args(["--url", url]);
    cmd.output().expect("run hourwing relocate-voter")
}

fn cli_failed_with_transient_503(out: &std::process::Output) -> bool {
    if out.status.success() {
        return false;
    }
    let stderr = String::from_utf8_lossy(&out.stderr);
    stderr.contains("HTTP 503") && stderr.contains("unavailable")
}

fn run_status_cli_json(bin: &Path, url: &str) -> Value {
    let out = Command::new(bin)
        .args(["status", "--url", url, "--json"])
        .output()
        .expect("run hourwing status --json");
    assert!(
        out.status.success(),
        "hourwing status --json failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: Value = serde_json::from_slice(&out.stdout).expect("parse hourwing status JSON");
    assert_eq!(
        doc["status"], "success",
        "unexpected status envelope: {doc}"
    );
    doc["data"].clone()
}

/// Waits until `/api/v1/status/cluster` and every node's peer RPC `STATUS` converge on the
/// expected single voter configuration, no pending leadership handoff, healthy caught-up tablets,
/// and a fresh build announcement on the current leader for `require_build_for`.
fn wait_for_converged_membership(
    nodes: &[Node],
    ingress: &Node,
    expected_voters: &[u64],
    expected_learner: u64,
    min_index_exclusive: Option<u64>,
    require_build_for: u64,
) -> (MembershipGen, Value) {
    let voters_json = json!(expected_voters);
    let configs_json = json!([expected_voters]);
    let learners_json = json!([expected_learner]);
    let build_key = require_build_for.to_string();
    let label = format!(
        "converged membership voters={expected_voters:?} learner={expected_learner} build_for={require_build_for}"
    );
    eventually(&label, || {
        let st = cluster_status(ingress).ok()?;
        let raft = &st["raft"];
        let leader = raft["leader"].as_u64()?;
        if !expected_voters.contains(&leader) {
            return None;
        }
        if raft["applied_voter_configs"] != configs_json
            || raft["members"] != voters_json
            || raft["learners"] != learners_json
            || raft["storage_nodes"] != json!([1, 2, 3, 4])
            || raft["removed_nodes"] != json!([])
            || raft["pending_removals"] != json!([])
            || raft["pending_handoff"].as_bool() != Some(false)
        {
            return None;
        }
        let generation = MembershipGen::parse(&raft["membership_log_id"])?;
        if min_index_exclusive.is_some_and(|prev| generation.index <= prev) {
            return None;
        }
        let tablets = st["tablets"].as_array()?;
        if tablets.len() != TABLETS
            || !tablets.iter().all(|t| {
                t["primary_caught_up"].as_bool() == Some(true)
                    && t["secondary_caught_up"].as_bool() == Some(true)
            })
        {
            return None;
        }
        let status_nodes = st["nodes"].as_array()?;
        if status_nodes.len() != nodes.len()
            || !status_nodes.iter().all(|n| {
                n["healthy"].as_bool() == Some(true)
                    && n["poisoned"].as_bool() == Some(false)
                    && n["draining"].as_bool() == Some(false)
            })
        {
            return None;
        }
        for node in nodes {
            let peer_st = node.status().ok()?;
            let peer_raft = &peer_st["raft"];
            if peer_raft["applied_voter_configs"] != configs_json
                || peer_raft["members"] != voters_json
                || peer_raft["learners"] != learners_json
                || peer_raft["pending_handoff"].as_bool() != Some(false)
                || MembershipGen::parse(&peer_raft["membership_log_id"]).as_ref()
                    != Some(&generation)
            {
                return None;
            }
            if node.id == leader && peer_raft["builds"].get(&build_key).is_none() {
                return None;
            }
        }
        Some((generation, st))
    })
}

/// Reads physical RF=2 storage fences directly from every node's peer RPC `STATUS`, ensuring
/// each tablet has one primary and one secondary on distinct nodes with `durable == committed`
/// and identical `(epoch, committed)`.
fn acknowledged_watermarks(nodes: &[Node]) -> BTreeMap<u64, (u64, u64)> {
    eventually("RF=2 storage watermarks agree across all 4 nodes", || {
        let mut by_role: BTreeMap<(u64, bool), (u64, u64, u64)> = BTreeMap::new();
        for node in nodes {
            let status = node.status().ok()?;
            for tablet in status["storage"]["tablets"].as_array()? {
                let is_primary = match tablet["role"].as_str()?.to_ascii_lowercase().as_str() {
                    "primary" => true,
                    "secondary" => false,
                    _ => continue,
                };
                let id = tablet["tablet"].as_u64()?;
                let epoch = tablet["epoch"].as_u64()?;
                let committed = tablet["committed"].as_u64()?;
                let durable = tablet["durable"].as_u64()?;
                if durable != committed {
                    return None;
                }
                if by_role
                    .insert((id, is_primary), (node.id, epoch, committed))
                    .is_some()
                {
                    return None;
                }
            }
        }
        let mut pairs = BTreeMap::new();
        for id in 1..=(TABLETS as u64) {
            let (p_node, p_epoch, p_seq) = *by_role.get(&(id, true))?;
            let (s_node, s_epoch, s_seq) = *by_role.get(&(id, false))?;
            if p_node == s_node || (p_epoch, p_seq) != (s_epoch, s_seq) {
                return None;
            }
            pairs.insert(id, (p_epoch, p_seq));
        }
        Some(pairs)
    })
}

fn write_wave(ingress: &Node, wave_idx: usize, ts_ms: i64) {
    let ids: Vec<String> = (0..SERIES).map(|id| id.to_string()).collect();
    let samples: Vec<(&str, &str, i64, f64)> = ids
        .iter()
        .enumerate()
        .map(|(id, label)| (METRIC, label.as_str(), ts_ms, (wave_idx * 100 + id) as f64))
        .collect();
    let label = format!("write wave {wave_idx} via node {}", ingress.id);
    eventually(&label, || match push(ingress, ROUTE, &samples) {
        Ok((204, _)) => Some(()),
        Ok((status, body)) if is_transient_503(status, &body) => None,
        Ok((status, body)) => panic!(
            "{label} failed with HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        ),
        Err(_) => None,
    });
}

fn assert_export_parity(ingress: &Node, wave_times: &[i64]) {
    let path = format!("{ROUTE}/api/v1/export?match%5B%5D={METRIC}");
    let label = format!("export parity via node {}", ingress.id);
    let bytes = eventually(&label, || match ingress.http("GET", &path, &[]) {
        Ok((200, body)) => Some(body),
        Ok((status, body)) if is_transient_503(status, &body) => None,
        Ok((status, body)) => panic!(
            "{label} failed with HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        ),
        Err(_) => None,
    });
    let mut seen = BTreeSet::new();
    for line in String::from_utf8(bytes).expect("export UTF-8").lines() {
        let row: Value = serde_json::from_str(line).expect("export JSONL row");
        assert_eq!(row["metric"]["__name__"], METRIC);
        let id: usize = row["metric"]["id"]
            .as_str()
            .expect("series id label")
            .parse()
            .expect("numeric series id");
        assert!(
            id < SERIES && seen.insert(id),
            "unexpected or duplicate series id {id} in export from node {}",
            ingress.id
        );
        assert_eq!(
            row["timestamps"],
            json!(wave_times),
            "series {id} timestamps mismatch on node {}",
            ingress.id
        );
        let vals = row["values"].as_array().expect("export values array");
        assert_eq!(vals.len(), wave_times.len(), "series {id} wave count");
        for (wave_idx, val) in vals.iter().enumerate() {
            assert_eq!(
                val.as_f64(),
                Some((wave_idx * 100 + id) as f64),
                "series {id} wave {wave_idx} value mismatch on node {}",
                ingress.id
            );
        }
    }
    assert_eq!(
        seen.len(),
        SERIES,
        "missing exported series on node {}",
        ingress.id
    );
}

fn assert_sum_query(ingress: &Node, seconds: i64, expected_sum: usize) {
    let expr = format!("sum({METRIC})");
    let label = format!("PromQL sum via node {} at {seconds}", ingress.id);
    let got = eventually(&label, || match query(ingress, ROUTE, &expr, seconds) {
        Ok((status, body)) if is_transient_503(status, &body) => None,
        Ok(reply) => Some(query_values(ingress, ROUTE, &expr, seconds, reply)),
        Err(_) => None,
    });
    assert_eq!(got, vec![expected_sum.to_string()], "{label}");
}

#[test]
fn v1_voter_relocation_roundtrip_rejects_stale_generation_and_preserves_data() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v1-reloc-gen",
            "route_key_shared_k": {"v1:relocgen": TABLETS}
        }),
        4,
        TABLETS as u16,
        |peer| json!(peer),
    );
    let manifest_initial = fs::read(&config).expect("read initial manifest");
    let cli_bin = config.with_file_name("hourwing-test-server");
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    eventually("RouteKey registration", || {
        match push(&nodes[1], ROUTE, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    // Phase 0: Baseline generation A0 = ([1, 2, 3], learner=[4]).
    let (gen_a0, status_a0) =
        wait_for_converged_membership(&nodes, &nodes[1], &[1, 2, 3], 4, None, 4);
    let url_n2 = format!("http://{}", nodes[1].external);
    let cli_status_a0 = run_status_cli_json(&cli_bin, &url_n2);
    assert_eq!(
        MembershipGen::parse(&cli_status_a0["raft"]["membership_log_id"]).as_ref(),
        Some(&gen_a0)
    );
    assert_eq!(
        cli_status_a0["raft"]["applied_voter_configs"],
        json!([[1, 2, 3]])
    );
    assert_eq!(cli_status_a0["raft"]["pending_handoff"], json!(false));

    let t0 = TIME_MS;
    write_wave(&nodes[1], 0, t0);
    assert_export_parity(&nodes[1], &[t0]);
    let wm_a0 = acknowledged_watermarks(&nodes);
    eprintln!(
        "phase0 A0: gen={} leader={} voters={} learner={} pending_handoff={} tablets={}",
        gen_a0.to_cli_token(),
        status_a0["raft"]["leader"],
        status_a0["raft"]["members"],
        status_a0["raft"]["learners"],
        status_a0["raft"]["pending_handoff"],
        wm_a0.len()
    );

    // Phase 1: Forward relocation 1 -> 4 via CLI (auto-acquiring token A0, retrying with the
    // printed token only on transient HTTP 503).
    let expected_a0_token_flag = format!(
        "--expected-membership-log-id {} --expected-voters 1,2,3",
        gen_a0.to_cli_token()
    );
    let first_cli = run_relocate_cli_once(&cli_bin, &url_n2, 1, 4, None);
    let first_stderr = String::from_utf8_lossy(&first_cli.stderr).into_owned();
    assert!(
        first_stderr.contains(&expected_a0_token_flag),
        "expected CLI to print reusable precondition token '{expected_a0_token_flag}'; stderr:\n{first_stderr}"
    );
    let forward_cli = if cli_failed_with_transient_503(&first_cli) {
        eventually("forward CLI retry with printed A0 token", || {
            let out = run_relocate_cli_once(&cli_bin, &url_n2, 1, 4, Some((&gen_a0, "1,2,3")));
            (!cli_failed_with_transient_503(&out)).then_some(out)
        })
    } else {
        first_cli
    };
    assert!(
        forward_cli.status.success(),
        "forward CLI relocate-voter 1->4 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&forward_cli.stdout),
        String::from_utf8_lossy(&forward_cli.stderr)
    );
    let forward_stdout = String::from_utf8_lossy(&forward_cli.stdout);
    assert!(
        forward_stdout.contains("config_completed=true")
            && (forward_stdout.contains("handoff=completed")
                || forward_stdout.contains("handoff=pending")),
        "expected config_completed and handoff status in CLI stdout:\n{forward_stdout}"
    );

    let (gen_b1, status_b1) =
        wait_for_converged_membership(&nodes, &nodes[1], &[2, 3, 4], 1, Some(gen_a0.index), 1);
    assert_ne!(gen_b1, gen_a0);
    eprintln!(
        "phase1 B1: gen={} leader={} voters={} learner={} pending_handoff={} cli_stdout={}",
        gen_b1.to_cli_token(),
        status_b1["raft"]["leader"],
        status_b1["raft"]["members"],
        status_b1["raft"]["learners"],
        status_b1["raft"]["pending_handoff"],
        forward_stdout.trim()
    );

    // Same-generation idempotent retry (A0 -> B1) MUST return success with already_satisfied=true
    // and ZERO new membership log writes, over both HTTP and CLI.
    let (idem_fwd_code, idem_fwd_doc, _) =
        post_relocate_until_settled(&nodes[1], 1, 4, &gen_a0, &[1, 2, 3]);
    assert_eq!(
        idem_fwd_code, 200,
        "same-generation idempotent retry 1->4 must succeed, got HTTP {idem_fwd_code}: {idem_fwd_doc}"
    );
    let idem_fwd = RelocateReceipt::parse(&idem_fwd_doc);
    assert!(idem_fwd.config_completed);
    assert!(
        idem_fwd.already_satisfied,
        "expected already_satisfied=true on same-generation retry: {idem_fwd:?}"
    );
    assert_eq!(
        idem_fwd.membership_log_id, gen_b1,
        "idempotent retry must not append a new membership log entry"
    );
    assert_eq!(idem_fwd.applied_voter_configs, json!([[2, 3, 4]]));
    assert_eq!(idem_fwd.members, json!([2, 3, 4]));
    assert_eq!(idem_fwd.learners, json!([1]));
    eprintln!(
        "phase1 idempotent retry: already_satisfied={} handoff_status={} leader={:?} gen={}",
        idem_fwd.already_satisfied,
        idem_fwd.handoff_status,
        idem_fwd.leader,
        idem_fwd.membership_log_id.to_cli_token()
    );

    let idem_fwd_cli = eventually("CLI idempotent retry 1->4 with A0 token", || {
        let out = run_relocate_cli_once(&cli_bin, &url_n2, 1, 4, Some((&gen_a0, "1,2,3")));
        (!cli_failed_with_transient_503(&out)).then_some(out)
    });
    assert!(
        idem_fwd_cli.status.success(),
        "CLI same-generation idempotent retry must succeed: stdout={} stderr={}",
        String::from_utf8_lossy(&idem_fwd_cli.stdout),
        String::from_utf8_lossy(&idem_fwd_cli.stderr)
    );

    // Write Wave 1 while voters are [2, 3, 4] and verify export parity on both voter 4 and learner 1.
    let t1 = TIME_MS + 10_000;
    write_wave(&nodes[3], 1, t1);
    assert_export_parity(&nodes[3], &[t0, t1]);
    assert_export_parity(&nodes[0], &[t0, t1]);
    let wm_b1 = acknowledged_watermarks(&nodes);
    for tid in 1..=(TABLETS as u64) {
        assert!(
            wm_b1[&tid].1 >= wm_a0[&tid].1,
            "tablet {tid} watermark regressed across 1->4: before={:?} after={:?}",
            wm_a0[&tid],
            wm_b1[&tid]
        );
    }

    // Phase 2: Reverse relocation 4 -> 1 (B1 -> A2) via HTTP with explicit B1 preconditions.
    let (rev_code, rev_doc, rev_attempts) =
        post_relocate_until_settled(&nodes[1], 4, 1, &gen_b1, &[2, 3, 4]);
    assert_eq!(
        rev_code, 200,
        "reverse relocation 4->1 failed with HTTP {rev_code}: {rev_doc}"
    );
    let rev_receipt = RelocateReceipt::parse(&rev_doc);
    assert!(rev_receipt.config_completed);
    if rev_attempts == 1 {
        assert!(
            !rev_receipt.already_satisfied,
            "first reverse relocation 4->1 must not be already_satisfied: {rev_receipt:?}"
        );
    }
    assert_eq!(rev_receipt.applied_voter_configs, json!([[1, 2, 3]]));
    assert_eq!(rev_receipt.members, json!([1, 2, 3]));
    assert_eq!(rev_receipt.learners, json!([4]));
    assert!(
        rev_receipt.membership_log_id.index > gen_b1.index,
        "reverse relocation must advance membership_log_id beyond B1: b1={gen_b1:?} rev={:?}",
        rev_receipt.membership_log_id
    );

    let (gen_a2, status_a2) =
        wait_for_converged_membership(&nodes, &nodes[1], &[1, 2, 3], 4, Some(gen_b1.index), 4);
    assert_eq!(gen_a2, rev_receipt.membership_log_id);
    assert_ne!(gen_a2, gen_a0);
    assert!(gen_a2.index > gen_b1.index && gen_b1.index > gen_a0.index);
    eprintln!(
        "phase2 A2: gen={} leader={} voters={} learner={} pending_handoff={} rev_handoff={} attempts={}",
        gen_a2.to_cli_token(),
        status_a2["raft"]["leader"],
        status_a2["raft"]["members"],
        status_a2["raft"]["learners"],
        status_a2["raft"]["pending_handoff"],
        rev_receipt.handoff_status,
        rev_attempts
    );

    // Same-generation idempotent retry of reverse move (4 -> 1 with B1 token) MUST still succeed
    // with already_satisfied=true and leave membership_log_id pinned at gen_a2.
    let (idem_rev_code, idem_rev_doc, _) =
        post_relocate_until_settled(&nodes[1], 4, 1, &gen_b1, &[2, 3, 4]);
    assert_eq!(
        idem_rev_code, 200,
        "same-generation idempotent retry 4->1 must succeed, got HTTP {idem_rev_code}: {idem_rev_doc}"
    );
    let idem_rev = RelocateReceipt::parse(&idem_rev_doc);
    assert!(idem_rev.config_completed && idem_rev.already_satisfied);
    assert_eq!(idem_rev.membership_log_id, gen_a2);
    assert_eq!(idem_rev.applied_voter_configs, json!([[1, 2, 3]]));

    let wm_before_stale = acknowledged_watermarks(&nodes);

    // Phase 3: Voter set is back to A = [1, 2, 3], but generation is now M2 != M0.
    // Replaying the original A0 precondition token MUST be rejected with HTTP 409 conflict
    // across HTTP ingresses and CLI, without altering membership or watermarks.
    for (ingress, old_v, new_v, desc) in [
        (&nodes[1], 1u64, 4u64, "HTTP replay 1->4 via voter 2"),
        (
            &nodes[0],
            1u64,
            4u64,
            "HTTP replay 1->4 via restored voter 1",
        ),
        (&nodes[3], 2u64, 4u64, "HTTP replay 2->4 via learner 4"),
    ] {
        let (code, doc, _) =
            post_relocate_until_settled(ingress, old_v, new_v, &gen_a0, &[1, 2, 3]);
        assert_eq!(
            code, 409,
            "{desc}: stale A0 token must be rejected with HTTP 409 conflict, got HTTP {code}: {doc}"
        );
        assert_eq!(doc["status"], "error", "{desc}: {doc}");
        assert_eq!(doc["errorType"], "conflict", "{desc}: {doc}");
        let err_msg = doc["error"].as_str().unwrap_or("");
        assert!(
            err_msg.contains("stale voter relocation precondition"),
            "{desc}: expected stale precondition error message, got: {doc}"
        );
        eprintln!("phase3 rejected ({desc}): http={code} error={err_msg}");
    }

    // CLI stale replay using the original A0 token printed in Phase 1 MUST fail non-zero with 409.
    let stale_cli = eventually("CLI stale A0 replay rejection", || {
        let out = run_relocate_cli_once(&cli_bin, &url_n2, 1, 4, Some((&gen_a0, "1,2,3")));
        (!cli_failed_with_transient_503(&out)).then_some(out)
    });
    assert!(
        !stale_cli.status.success(),
        "CLI stale A0 token replay must exit non-zero; stdout={} stderr={}",
        String::from_utf8_lossy(&stale_cli.stdout),
        String::from_utf8_lossy(&stale_cli.stderr)
    );
    let stale_cli_stderr = String::from_utf8_lossy(&stale_cli.stderr);
    assert!(
        stale_cli_stderr.contains("HTTP 409")
            && stale_cli_stderr.contains("stale voter relocation precondition"),
        "expected HTTP 409 stale precondition rejection in CLI stderr:\n{stale_cli_stderr}"
    );

    // Legacy payload omitting precondition fields remains rejected with HTTP 400.
    let (legacy_code, legacy_body) = post_json_admin(
        nodes[1].external,
        "/api/v1/cluster/voters/relocate",
        br#"{"old_voter":1,"new_voter":4}"#,
    )
    .expect("legacy relocate payload");
    let legacy_text = String::from_utf8_lossy(&legacy_body);
    assert_eq!(
        legacy_code, 400,
        "legacy payload without precondition must return HTTP 400: {legacy_text}"
    );
    assert!(
        legacy_text.contains("expected_membership_log_id"),
        "expected missing precondition field in HTTP 400 body: {legacy_text}"
    );

    // Phase 4: Verify membership, generation, founding manifest, watermarks, and data parity
    // remain completely intact and writable after every stale rejection.
    let status_after_stale = run_status_cli_json(&cli_bin, &url_n2);
    assert_eq!(
        status_after_stale["raft"]["applied_voter_configs"],
        json!([[1, 2, 3]])
    );
    assert_eq!(status_after_stale["raft"]["members"], json!([1, 2, 3]));
    assert_eq!(status_after_stale["raft"]["learners"], json!([4]));
    assert_eq!(
        status_after_stale["raft"]["storage_nodes"],
        json!([1, 2, 3, 4])
    );
    assert_eq!(status_after_stale["raft"]["removed_nodes"], json!([]));
    assert_eq!(status_after_stale["raft"]["pending_removals"], json!([]));
    assert_eq!(status_after_stale["raft"]["pending_handoff"], json!(false));
    assert_eq!(
        MembershipGen::parse(&status_after_stale["raft"]["membership_log_id"]).as_ref(),
        Some(&gen_a2),
        "stale rejections must not advance membership_log_id"
    );
    let leader_after = status_after_stale["raft"]["leader"]
        .as_u64()
        .expect("leader after stale rejections");
    assert!(
        matches!(leader_after, 1..=3),
        "leader must remain inside [1, 2, 3], got {leader_after}"
    );
    for node in &nodes {
        let peer_st = node.status().expect("peer status after stale rejections");
        assert_eq!(
            peer_st["raft"]["applied_voter_configs"],
            json!([[1, 2, 3]]),
            "node {} voter configs diverged",
            node.id
        );
        assert_eq!(
            peer_st["raft"]["members"],
            json!([1, 2, 3]),
            "node {} members diverged",
            node.id
        );
        assert_eq!(
            peer_st["raft"]["learners"],
            json!([4]),
            "node {} learners diverged",
            node.id
        );
        assert_eq!(
            peer_st["raft"]["pending_handoff"],
            json!(false),
            "node {} pending_handoff diverged",
            node.id
        );
        assert_eq!(
            MembershipGen::parse(&peer_st["raft"]["membership_log_id"]).as_ref(),
            Some(&gen_a2),
            "node {} membership_log_id diverged",
            node.id
        );
    }
    assert_eq!(
        fs::read(&config).expect("read final manifest"),
        manifest_initial,
        "founding cluster manifest must remain unchanged"
    );

    let wm_after_stale = acknowledged_watermarks(&nodes);
    for tid in 1..=(TABLETS as u64) {
        let (ep_before, seq_before) = wm_before_stale[&tid];
        let (ep_after, seq_after) = wm_after_stale[&tid];
        assert!(
            ep_after >= ep_before && seq_after >= seq_before,
            "tablet {tid} watermark regressed after stale rejections: before=({ep_before},{seq_before}) after=({ep_after},{seq_after})"
        );
    }

    // Write Wave 2 through restored voter node 1 and verify watermarks advance + full export and
    // PromQL parity across voter 1, voter 2, and learner 4.
    let t2 = TIME_MS + 20_000;
    write_wave(&nodes[0], 2, t2);
    let wm_after_wave2 = acknowledged_watermarks(&nodes);
    let mut total_before = 0u64;
    let mut total_after = 0u64;
    for tid in 1..=(TABLETS as u64) {
        assert!(
            wm_after_wave2[&tid].1 >= wm_after_stale[&tid].1,
            "tablet {tid} watermark regressed after Wave 2"
        );
        total_before += wm_after_stale[&tid].1;
        total_after += wm_after_wave2[&tid].1;
    }
    assert!(
        total_after > total_before,
        "Wave 2 must advance committed storage watermarks: before={total_before} after={total_after}"
    );

    let all_times = [t0, t1, t2];
    for ingress in [&nodes[0], &nodes[1], &nodes[3]] {
        assert_export_parity(ingress, &all_times);
    }
    let expected_wave2_sum: usize = (0..SERIES).map(|id| 200 + id).sum();
    assert_sum_query(&nodes[0], t2 / 1000, expected_wave2_sum);
    assert_sum_query(&nodes[3], t2 / 1000, expected_wave2_sum);
}
