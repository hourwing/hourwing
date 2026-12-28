// SPDX-License-Identifier: Apache-2.0
//! Operator CLI subcommand `hourwing status [--url URL] [--json] [--bearer-token-file PATH]`.
//!
//! Queries `GET /api/v1/status/cluster` over plain HTTP/1.1 without external client crates
//! and renders a clean cluster topology, Raft consensus, node health, tablet placement (RF=2, or
//! RF=1 in single-node mode, which the output warns about), and self-monitoring summary.

mod move_preflight;

use serde_json::Value;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

const DEFAULT_URL: &str = "http://127.0.0.1:9201";
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_STATUS_BYTES: usize = 8 << 20;
const DEFAULT_DRAIN_TIMEOUT_SECS: u64 = 120;
const SUBMIT_RETRY_BACKOFF: Duration = Duration::from_millis(200);

/// Returns true only for explicit transient server-side unavailability (HTTP 503) where the
/// admin request was rejected before admission (e.g. leader handoff, check-quorum contact refresh,
/// current-term entry not yet applied, or transient admin concurrency limit).
/// Non-transient 4xx (400/401/403/404/409/412/422), 500, and JSON 503 responses whose `errorType`
/// is missing, non-string, or anything other than `"unavailable"` are NEVER retried.
fn is_retryable_transient_503(status_code: u16, body: &[u8]) -> bool {
    if status_code != 503 {
        return false;
    }
    let Ok(doc) = serde_json::from_slice::<Value>(body) else {
        return true;
    };
    doc.get("errorType").and_then(Value::as_str) == Some("unavailable")
}

/// Submits an idempotent admin HTTP request, retrying transient HTTP 503 responses only when
/// `wait_deadline` is `Some` (explicit `--wait` mode) and positive budget remains both before
/// sending and after backoff.
fn submit_with_wait_retry<F>(
    wait_deadline: Option<Instant>,
    retry_backoff: Duration,
    mut send: F,
) -> Result<(u16, Vec<u8>), String>
where
    F: FnMut(Option<Instant>) -> Result<(u16, Vec<u8>), String>,
{
    let mut last_503: Option<(u16, Vec<u8>)> = None;
    loop {
        if let Some(deadline) = wait_deadline {
            if deadline
                .checked_duration_since(Instant::now())
                .is_none_or(|rem| rem.is_zero())
            {
                if let Some(prev) = last_503 {
                    return Ok(prev);
                }
                return Err("timed out before drain request could be submitted".into());
            }
        }
        let (status_code, body) = match send(wait_deadline) {
            Ok(res) => res,
            Err(err) => {
                if let Some((prev_code, prev_body)) = last_503 {
                    let prev_snippet = String::from_utf8_lossy(&prev_body);
                    return Err(format!(
                        "{err} (after prior HTTP {prev_code}: {}; latest retry outcome is unknown)",
                        prev_snippet.trim()
                    ));
                }
                return Err(err);
            }
        };
        let Some(deadline) = wait_deadline else {
            return Ok((status_code, body));
        };
        if Instant::now() > deadline {
            if is_retryable_transient_503(status_code, &body) {
                return Ok((status_code, body));
            }
            if let Some((prev_code, prev_body)) = last_503 {
                let prev_snippet = String::from_utf8_lossy(&prev_body);
                return Err(format!(
                    "timed out after receiving HTTP {status_code}: {} (after prior HTTP {prev_code}: {}; latest retry outcome is unknown)",
                    String::from_utf8_lossy(&body).trim(),
                    prev_snippet.trim()
                ));
            }
            return Err(format!(
                "timed out after receiving HTTP {status_code}: {}",
                String::from_utf8_lossy(&body).trim()
            ));
        }
        if !is_retryable_transient_503(status_code, &body) {
            return Ok((status_code, body));
        }
        last_503 = Some((status_code, body));
        // Only sleep and retry if positive budget will still remain to send another attempt.
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or(Duration::ZERO);
        if remaining <= retry_backoff {
            return Ok(last_503.unwrap());
        }
        std::thread::sleep(retry_backoff);
    }
}

fn load_bearer_token(token_file: Option<String>) -> Result<Option<String>, String> {
    let token = token_file
        .map(std::fs::read_to_string)
        .transpose()
        .map_err(|e| format!("read bearer token file: {e}"))?;
    let trimmed = token.map(|s| s.trim_end_matches(['\r', '\n']).to_owned());
    if trimmed
        .as_deref()
        .is_some_and(|s| s.is_empty() || !s.bytes().all(|b| b.is_ascii_graphic()))
    {
        return Err("invalid bearer token file".into());
    }
    Ok(trimmed)
}

/// Keep only counts and flags from the last status poll, never the response or its strings.
fn drain_observation(node_id: u64, body: &[u8]) -> Option<(bool, String)> {
    fn show(value: Option<impl std::fmt::Display>) -> String {
        value.map_or_else(|| "unknown".to_owned(), |v| v.to_string())
    }

    let doc: Value = serde_json::from_slice(body).ok()?;
    let data = doc.get("data")?.as_object()?;
    let node = data
        .get("nodes")?
        .as_array()?
        .iter()
        .find(|node| node["node_id"].as_u64() == Some(node_id));
    let primaries = node.and_then(|n| n["primary_tablets"].as_u64());
    let secondaries = node.and_then(|n| n["secondary_tablets"].as_u64());
    let raft = data.get("raft");
    let expansion = raft.and_then(|r| r.get("expansion")).map(|e| !e.is_null());
    let catalog = raft.and_then(|r| r["catalog_version"].as_u64());
    let tablets = data.get("tablets").and_then(Value::as_array);
    // A failed routing snapshot can still return HTTP 200 with zero node counts and
    // an empty tablet list. No observed pairs means catch-up is unknown.
    let not_caught_up = tablets.filter(|ts| !ts.is_empty()).map(|ts| {
        ts.iter()
            .filter(|t| {
                t["primary_caught_up"].as_bool() != Some(true)
                    || t["secondary_caught_up"].as_bool() != Some(true)
            })
            .count()
    });
    let drained = primaries == Some(0)
        && secondaries == Some(0)
        && expansion == Some(false)
        && not_caught_up == Some(0);
    let summary = format!(
        "primaries={}, secondaries={}, tablets={}, not_caught_up={}, expansion={}, snapshot_catalog_version={}",
        show(primaries),
        show(secondaries),
        show(tablets.map(Vec::len)),
        show(not_caught_up),
        show(expansion),
        show(catalog),
    );
    Some((drained, summary))
}

pub fn run_drain(mut args: impl Iterator<Item = String>, draining: bool) -> Result<(), String> {
    let cmd = if draining { "drain" } else { "undrain" };
    let mut url = DEFAULT_URL.to_owned();
    let mut node_id: Option<u64> = None;
    let mut wait = false;
    let mut timeout_secs = DEFAULT_DRAIN_TIMEOUT_SECS;
    let mut token_file = None;

    while let Some(arg) = args.next() {
        let (key, val_opt) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v.to_owned())),
            None => (arg.as_str(), None),
        };
        match key {
            "--node" => {
                let raw = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --node".to_owned())?;
                node_id = Some(
                    raw.parse::<u64>()
                        .map_err(|_| format!("invalid --node '{raw}': expected integer >= 1"))?,
                );
            }
            "--url" => {
                url = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --url".to_owned())?;
            }
            "--bearer-token-file" => {
                token_file = Some(
                    val_opt
                        .or_else(|| args.next())
                        .ok_or_else(|| "missing value for --bearer-token-file".to_owned())?,
                );
            }
            "--wait" if draining && val_opt.is_none() => wait = true,
            "--timeout" if draining => {
                let raw = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --timeout".to_owned())?;
                timeout_secs = raw
                    .parse::<u64>()
                    .map_err(|_| format!("invalid --timeout '{raw}': expected seconds"))?;
            }
            "-h" | "--help" => {
                if draining {
                    eprintln!("usage: hourwing drain --node ID [--url http://127.0.0.1:9201] [--wait] [--timeout SECS] [--bearer-token-file PATH]");
                } else {
                    eprintln!("usage: hourwing undrain --node ID [--url http://127.0.0.1:9201] [--bearer-token-file PATH]");
                }
                return Ok(());
            }
            other => {
                return Err(format!("unknown {cmd} flag '{other}'"));
            }
        }
    }

    let node_id = node_id
        .filter(|&id| id >= 1)
        .ok_or_else(|| format!("hourwing {cmd} requires --node ID (>= 1)"))?;
    let token = load_bearer_token(token_file)?;
    let endpoint = format!("/api/v1/cluster/nodes/{node_id}/{cmd}");
    let deadline = wait.then(|| Instant::now() + Duration::from_secs(timeout_secs));
    let (status_code, body) =
        submit_with_wait_retry(deadline, SUBMIT_RETRY_BACKOFF, |req_deadline| {
            http_request_with_deadline("POST", &url, &endpoint, token.as_deref(), b"", req_deadline)
        })?;
    if status_code != 200 {
        let snippet = String::from_utf8_lossy(&body);
        return Err(format!(
            "POST {url}{endpoint} returned HTTP {status_code}: {}",
            snippet.trim()
        ));
    }
    let doc: Value =
        serde_json::from_slice(&body).map_err(|e| format!("parse {cmd} response JSON: {e}"))?;
    let catalog_ver = doc["data"]["catalog_version"].as_u64().unwrap_or(0);
    println!("node-{node_id}: {cmd} committed (catalog_version={catalog_ver})");
    let Some(deadline) = deadline else {
        return Ok(());
    };

    let mut last_status = "status unavailable".to_owned();
    let timeout_error = |last: &str| {
        format!(
            "timed out after {timeout_secs}s waiting for node-{node_id} to finish draining (drain already committed at catalog_version={catalog_ver}), last observation: {last}"
        )
    };
    loop {
        if deadline
            .checked_duration_since(Instant::now())
            .is_none_or(|rem| rem.is_zero())
        {
            return Err(timeout_error(&last_status));
        }
        let (code, status_body) = match fetch_cluster_status_with_deadline(
            &url,
            token.as_deref(),
            Some(deadline),
        ) {
            Ok(res) => res,
            Err(err) if Instant::now() >= deadline || err.contains("deadline exceeded") => {
                return Err(timeout_error(&last_status));
            }
            Err(err) => {
                return Err(format!(
                        "node-{node_id} drain committed (catalog_version={catalog_ver}), but status poll failed: {err}"
                    ));
            }
        };
        if Instant::now() > deadline {
            return Err(timeout_error(&last_status));
        }
        if code == 200 {
            if let Some((drained, summary)) = drain_observation(node_id, &status_body) {
                last_status = summary;
                if drained && Instant::now() < deadline {
                    println!("node-{node_id}: drained (0 primaries, 0 secondaries)");
                    return Ok(());
                }
            }
        }
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or(Duration::ZERO);
        if remaining.is_zero() {
            return Err(timeout_error(&last_status));
        }
        std::thread::sleep(Duration::from_millis(500).min(remaining));
    }
}

pub fn run_remove(mut args: impl Iterator<Item = String>) -> Result<(), String> {
    let mut url = DEFAULT_URL.to_owned();
    let mut node_id: Option<u64> = None;
    let mut token_file = None;

    while let Some(arg) = args.next() {
        let (key, val_opt) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v.to_owned())),
            None => (arg.as_str(), None),
        };
        match key {
            "--node" => {
                let raw = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --node".to_owned())?;
                node_id = Some(
                    raw.parse::<u64>()
                        .map_err(|_| format!("invalid --node '{raw}': expected integer >= 1"))?,
                );
            }
            "--url" => {
                url = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --url".to_owned())?;
            }
            "--bearer-token-file" => {
                token_file = Some(
                    val_opt
                        .or_else(|| args.next())
                        .ok_or_else(|| "missing value for --bearer-token-file".to_owned())?,
                );
            }
            "-h" | "--help" => {
                eprintln!("usage: hourwing remove --node ID [--url http://127.0.0.1:9201] [--bearer-token-file PATH]");
                return Ok(());
            }
            other => return Err(format!("unknown remove flag '{other}'")),
        }
    }

    let node_id = node_id
        .filter(|&id| id >= 1)
        .ok_or_else(|| "hourwing remove requires --node ID (>= 1)".to_owned())?;
    let token = load_bearer_token(token_file)?;
    let endpoint = format!("/api/v1/cluster/nodes/{node_id}/remove");
    let (status_code, body) = http_request("POST", &url, &endpoint, token.as_deref(), b"")?;
    if status_code != 200 {
        let snippet = String::from_utf8_lossy(&body);
        return Err(format!(
            "POST {url}{endpoint} returned HTTP {status_code}: {}",
            snippet.trim()
        ));
    }
    let doc: Value =
        serde_json::from_slice(&body).map_err(|e| format!("parse remove response JSON: {e}"))?;
    let catalog_ver = doc["data"]["catalog_version"].as_u64().unwrap_or(0);
    println!(
        "node-{node_id}: removed from storage and Raft membership (catalog_version={catalog_ver})"
    );
    Ok(())
}

fn parse_membership_log_id_token(raw: &str) -> Result<Value, String> {
    let trimmed = raw.trim();
    if trimmed.starts_with('{') {
        let v: Value = serde_json::from_str(trimmed)
            .map_err(|e| format!("invalid --expected-membership-log-id JSON: {e}"))?;
        let term = v["leader_id"]["term"]
            .as_u64()
            .ok_or_else(|| "missing leader_id.term in --expected-membership-log-id".to_owned())?;
        let node_id = v["leader_id"]["node_id"].as_u64().ok_or_else(|| {
            "missing leader_id.node_id in --expected-membership-log-id".to_owned()
        })?;
        let index = v["index"]
            .as_u64()
            .ok_or_else(|| "missing index in --expected-membership-log-id".to_owned())?;
        return Ok(serde_json::json!({
            "leader_id": { "term": term, "node_id": node_id },
            "index": index,
        }));
    }
    let parts: Vec<&str> = trimmed.split(':').collect();
    if parts.len() != 3 {
        return Err(format!(
            "invalid --expected-membership-log-id '{raw}': expected TERM:NODE_ID:INDEX or JSON"
        ));
    }
    let term = parts[0]
        .parse::<u64>()
        .map_err(|_| format!("invalid term in --expected-membership-log-id '{raw}'"))?;
    let node_id = parts[1]
        .parse::<u64>()
        .map_err(|_| format!("invalid node_id in --expected-membership-log-id '{raw}'"))?;
    let index = parts[2]
        .parse::<u64>()
        .map_err(|_| format!("invalid index in --expected-membership-log-id '{raw}'"))?;
    Ok(serde_json::json!({
        "leader_id": { "term": term, "node_id": node_id },
        "index": index,
    }))
}

fn format_membership_log_id_token(val: &Value) -> Result<String, String> {
    let term = val["leader_id"]["term"]
        .as_u64()
        .ok_or_else(|| "cluster status raft.membership_log_id missing leader_id.term".to_owned())?;
    let node_id = val["leader_id"]["node_id"].as_u64().ok_or_else(|| {
        "cluster status raft.membership_log_id missing leader_id.node_id".to_owned()
    })?;
    let index = val["index"]
        .as_u64()
        .ok_or_else(|| "cluster status raft.membership_log_id missing index".to_owned())?;
    Ok(format!("{term}:{node_id}:{index}"))
}

fn parse_expected_voters_csv(raw: &str) -> Result<Vec<u64>, String> {
    let mut voters = std::collections::BTreeSet::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let id = trimmed
            .parse::<u64>()
            .map_err(|_| format!("invalid node ID '{trimmed}' in --expected-voters"))?;
        if id == 0 {
            return Err("voter IDs in --expected-voters must be >= 1".to_owned());
        }
        voters.insert(id);
    }
    if voters.len() < 3 {
        return Err("--expected-voters must specify at least 3 distinct voter IDs".to_owned());
    }
    Ok(voters.into_iter().collect())
}

pub fn run_relocate_voter(mut args: impl Iterator<Item = String>) -> Result<(), String> {
    let mut url = DEFAULT_URL.to_owned();
    let mut old_voter: Option<u64> = None;
    let mut new_voter: Option<u64> = None;
    let mut token_file = None;
    let mut expected_membership_log_id_arg: Option<String> = None;
    let mut expected_voters_arg: Option<String> = None;

    while let Some(arg) = args.next() {
        let (key, val_opt) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v.to_owned())),
            None => (arg.as_str(), None),
        };
        match key {
            "--from" => {
                let raw = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --from".to_owned())?;
                old_voter = Some(
                    raw.parse::<u64>()
                        .map_err(|_| format!("invalid --from '{raw}': expected integer >= 1"))?,
                );
            }
            "--to" => {
                let raw = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --to".to_owned())?;
                new_voter = Some(
                    raw.parse::<u64>()
                        .map_err(|_| format!("invalid --to '{raw}': expected integer >= 1"))?,
                );
            }
            "--expected-membership-log-id" => {
                expected_membership_log_id_arg =
                    Some(val_opt.or_else(|| args.next()).ok_or_else(|| {
                        "missing value for --expected-membership-log-id".to_owned()
                    })?);
            }
            "--expected-voters" => {
                expected_voters_arg = Some(
                    val_opt
                        .or_else(|| args.next())
                        .ok_or_else(|| "missing value for --expected-voters".to_owned())?,
                );
            }
            "--url" => {
                url = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --url".to_owned())?;
            }
            "--bearer-token-file" => {
                token_file = Some(
                    val_opt
                        .or_else(|| args.next())
                        .ok_or_else(|| "missing value for --bearer-token-file".to_owned())?,
                );
            }
            "-h" | "--help" => {
                eprintln!(
                    "usage: hourwing relocate-voter --from OLD_ID --to NEW_ID [--expected-membership-log-id TERM:NODE:INDEX --expected-voters ID1,ID2,ID3] [--url http://127.0.0.1:9201] [--bearer-token-file PATH]"
                );
                return Ok(());
            }
            other => return Err(format!("unknown relocate-voter flag '{other}'")),
        }
    }

    let old_voter = old_voter
        .filter(|&id| id >= 1)
        .ok_or_else(|| "hourwing relocate-voter requires --from OLD_ID (>= 1)".to_owned())?;
    let new_voter = new_voter
        .filter(|&id| id >= 1)
        .ok_or_else(|| "hourwing relocate-voter requires --to NEW_ID (>= 1)".to_owned())?;
    if expected_membership_log_id_arg.is_some() != expected_voters_arg.is_some() {
        return Err(
            "provide both --expected-membership-log-id and --expected-voters together when retrying with a saved precondition token"
                .to_owned(),
        );
    }
    let token = load_bearer_token(token_file)?;

    let (expected_membership_log_id, expected_voters) = match (
        expected_membership_log_id_arg,
        expected_voters_arg,
    ) {
        (Some(raw_log_id), Some(raw_voters)) => (
            parse_membership_log_id_token(&raw_log_id)?,
            parse_expected_voters_csv(&raw_voters)?,
        ),
        _ => {
            let (st_code, st_body) = fetch_cluster_status(&url, token.as_deref())?;
            if st_code != 200 {
                let snippet = String::from_utf8_lossy(&st_body);
                return Err(format!(
                    "GET {url}/api/v1/status/cluster returned HTTP {st_code} while acquiring precondition token: {}",
                    snippet.trim()
                ));
            }
            let st_doc: Value = serde_json::from_slice(&st_body)
                .map_err(|e| format!("parse cluster status JSON: {e}"))?;
            let raft = &st_doc["data"]["raft"];
            let mem_log_id = raft["membership_log_id"].clone();
            if mem_log_id.is_null() {
                return Err(
                    "cluster status does not expose raft.membership_log_id; upgrade cluster nodes before relocating voters"
                        .to_owned(),
                );
            }
            let configs = raft["applied_voter_configs"].as_array().ok_or_else(|| {
                "cluster status does not expose raft.applied_voter_configs; upgrade cluster nodes before relocating voters"
                    .to_owned()
            })?;
            let base_voters: Vec<u64> = configs
                .first()
                .and_then(Value::as_array)
                .ok_or_else(|| "empty raft.applied_voter_configs in cluster status".to_owned())?
                .iter()
                .filter_map(Value::as_u64)
                .collect();
            if base_voters.len() < 3 {
                return Err(format!(
                    "voter relocation requires >= 3 applied voters (found {base_voters:?})"
                ));
            }
            let log_id_str = format_membership_log_id_token(&mem_log_id)?;
            let voters_csv = base_voters
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(",");
            eprintln!(
                "relocate-voter precondition token (reuse on retry): --expected-membership-log-id {log_id_str} --expected-voters {voters_csv}"
            );
            (mem_log_id, base_voters)
        }
    };

    let endpoint = "/api/v1/cluster/voters/relocate";
    let payload = serde_json::json!({
        "old_voter": old_voter,
        "new_voter": new_voter,
        "expected_membership_log_id": expected_membership_log_id,
        "expected_voters": expected_voters,
    })
    .to_string();
    let (status_code, body) =
        http_request("POST", &url, endpoint, token.as_deref(), payload.as_bytes())?;
    if status_code != 200 {
        let snippet = String::from_utf8_lossy(&body);
        return Err(format!(
            "POST {url}{endpoint} returned HTTP {status_code}: {}",
            snippet.trim()
        ));
    }
    let doc: Value = serde_json::from_slice(&body)
        .map_err(|e| format!("parse relocate-voter response JSON: {e}"))?;
    let data = &doc["data"];
    let config_completed = data["config_completed"].as_bool().unwrap_or(false);
    let handoff_status = data["handoff_status"].as_str().unwrap_or("pending");
    let leader = &data["leader"];
    let members = &data["members"];
    if config_completed && handoff_status == "completed" {
        println!(
            "relocated Raft voter node-{old_voter} -> node-{new_voter}: config_completed=true, handoff=completed (leader={leader}, voters={members}); safe to drain/stop node-{old_voter}"
        );
    } else {
        println!(
            "relocated Raft voter node-{old_voter} -> node-{new_voter}: config_completed={config_completed}, handoff={handoff_status} (leader={leader}, voters={members}); do NOT repeat swap or stop node-{old_voter} until leader is inside {members} and pending_handoff=false"
        );
    }
    Ok(())
}

pub fn run(mut args: impl Iterator<Item = String>) -> Result<(), String> {
    let mut url = DEFAULT_URL.to_owned();
    let mut url_explicit = false;
    let mut json_output = false;
    let mut token_file = None;
    let mut move_preflight_node: Option<u64> = None;
    let mut status_file: Option<String> = None;
    let mut redact = false;

    while let Some(arg) = args.next() {
        let (key, val_opt) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v.to_owned())),
            None => (arg.as_str(), None),
        };
        match key {
            "--url" => {
                url = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --url".to_owned())?;
                url_explicit = true;
            }
            "--bearer-token-file" => {
                token_file = Some(
                    val_opt
                        .or_else(|| args.next())
                        .ok_or_else(|| "missing value for --bearer-token-file".to_owned())?,
                );
            }
            "--json" if val_opt.is_none() => json_output = true,
            "--move-preflight-node" => {
                if move_preflight_node.is_some() {
                    return Err("duplicate --move-preflight-node flag".to_owned());
                }
                let raw = val_opt
                    .or_else(|| args.next())
                    .ok_or_else(|| "missing value for --move-preflight-node".to_owned())?;
                let id = raw.parse::<u64>().map_err(|_| {
                    format!("invalid --move-preflight-node '{raw}': expected integer >= 1")
                })?;
                if id == 0 {
                    return Err(format!(
                        "invalid --move-preflight-node '{raw}': expected integer >= 1"
                    ));
                }
                move_preflight_node = Some(id);
            }
            "--status-file" => {
                if status_file.is_some() {
                    return Err("duplicate --status-file flag".to_owned());
                }
                status_file = Some(
                    val_opt
                        .or_else(|| args.next())
                        .ok_or_else(|| "missing value for --status-file".to_owned())?,
                );
            }
            "--redact" if val_opt.is_none() => redact = true,
            "-h" | "--help" => {
                eprintln!(
                    "usage: hourwing status [--url http://127.0.0.1:9201] [--json] [--bearer-token-file PATH]"
                );
                eprintln!(
                    "       hourwing status --move-preflight-node ID [--url http://127.0.0.1:9201] [--bearer-token-file PATH] [--status-file PATH] [--redact] [--json]"
                );
                eprintln!(
                    "  --move-preflight-node ID  Read-only preflight check for moving active voter node ID one host at a time."
                );
                eprintln!(
                    "                            Uses only GET /api/v1/status/cluster (or offline --status-file), never mutates"
                );
                eprintln!(
                    "                            cluster state or runs DNS probes, and never issues an unconditional go."
                );
                eprintln!(
                    "  --status-file PATH        Evaluate an existing status JSON snapshot offline (requires --move-preflight-node)."
                );
                eprintln!(
                    "  --redact                  Redact source URL/path, cluster name, and peer endpoints in preflight output."
                );
                return Ok(());
            }
            other => {
                return Err(format!(
                    "unknown status flag '{other}'; expected --url URL, --json, --bearer-token-file PATH, --move-preflight-node ID, --status-file PATH or --redact"
                ));
            }
        }
    }

    if let Some(target_node_id) = move_preflight_node {
        if status_file.is_some() && (url_explicit || token_file.is_some()) {
            return Err(
                "--status-file cannot be combined with --url or --bearer-token-file".to_owned(),
            );
        }
        let (doc, source) = if let Some(path) = status_file {
            let bytes = move_preflight::read_status_file(&path, MAX_STATUS_BYTES)?;
            let doc: Value = serde_json::from_slice(&bytes)
                .map_err(|e| format!("parse status JSON from '{path}': {e}"))?;
            (doc, format!("file://{path}"))
        } else {
            let token = load_bearer_token(token_file)?;
            let (status_code, body) = fetch_cluster_status(&url, token.as_deref())?;
            if status_code != 200 {
                let snippet = String::from_utf8_lossy(&body);
                let target_label = if redact { "<redacted>" } else { url.as_str() };
                return Err(format!(
                    "GET {target_label}/api/v1/status/cluster returned HTTP {status_code}: {}",
                    snippet.trim()
                ));
            }
            let doc: Value = serde_json::from_slice(&body)
                .map_err(|e| format!("parse cluster status JSON: {e}"))?;
            (
                doc,
                format!("{}/api/v1/status/cluster", url.trim_end_matches('/')),
            )
        };

        let report =
            move_preflight::evaluate_move_preflight(&doc, target_node_id, &source, redact)?;
        if json_output {
            let pretty = serde_json::to_string_pretty(&report.to_json())
                .map_err(|e| format!("format move preflight JSON: {e}"))?;
            println!("{pretty}");
        } else {
            print!("{}", report.format_human());
        }
        return report.exit_result();
    }

    if status_file.is_some() {
        return Err("--status-file requires --move-preflight-node ID".to_owned());
    }
    if redact {
        return Err("--redact requires --move-preflight-node ID".to_owned());
    }

    let token = load_bearer_token(token_file)?;
    let (status_code, body) = fetch_cluster_status(&url, token.as_deref())?;
    if status_code != 200 {
        let snippet = String::from_utf8_lossy(&body);
        return Err(format!(
            "GET {url}/api/v1/status/cluster returned HTTP {status_code}: {}",
            snippet.trim()
        ));
    }

    let doc: Value =
        serde_json::from_slice(&body).map_err(|e| format!("parse cluster status JSON: {e}"))?;

    if json_output {
        let pretty = serde_json::to_string_pretty(&doc)
            .map_err(|e| format!("format cluster status JSON: {e}"))?;
        println!("{pretty}");
    } else {
        print_human_status(&url, &doc);
    }

    let data = &doc["data"];
    let self_healthy = data["self"]["healthy"].as_bool().unwrap_or(false);
    let self_poisoned = data["self"]["storage_poisoned"].as_bool().unwrap_or(false);
    let any_node_poisoned = data["nodes"].as_array().is_some_and(|nodes| {
        nodes
            .iter()
            .any(|n| n["poisoned"].as_bool().unwrap_or(false))
    });
    if !self_healthy || self_poisoned || any_node_poisoned {
        return Err("cluster reported unhealthy or fail-stop poisoned storage".into());
    }
    Ok(())
}

fn parse_http_url(raw: &str, endpoint: &str) -> Result<(String, u16, String), String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let rest = if let Some(s) = trimmed.strip_prefix("http://") {
        s
    } else if trimmed.starts_with("https://") {
        return Err(
            "hourwing CLI connects over plain HTTP; pass the node's local HTTP listener (e.g. http://127.0.0.1:9201)".into(),
        );
    } else {
        trimmed
    };
    let (authority, prefix) = match rest.split_once('/') {
        Some((a, p)) => (a, format!("/{}", p.trim_end_matches('/'))),
        None => (rest, String::new()),
    };
    if authority.is_empty() {
        return Err(format!("invalid --url '{raw}': missing host"));
    }
    let (host, port) = if let Some(after_bracket) = authority.strip_prefix('[') {
        let (ipv6, tail) = after_bracket
            .split_once(']')
            .ok_or_else(|| format!("invalid IPv6 host in '{raw}'"))?;
        let port = match tail.strip_prefix(':') {
            Some(p) => p
                .parse::<u16>()
                .map_err(|_| format!("invalid port in '{raw}'"))?,
            None if tail.is_empty() => 80,
            None => return Err(format!("invalid authority in '{raw}'")),
        };
        (format!("[{ipv6}]"), port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        let port = p
            .parse::<u16>()
            .map_err(|_| format!("invalid port in '{raw}'"))?;
        (h.to_owned(), port)
    } else {
        (authority.to_owned(), 80)
    };
    let path = format!("{prefix}{endpoint}");
    Ok((host, port, path))
}

pub(super) fn fetch_cluster_status(
    url: &str,
    token: Option<&str>,
) -> Result<(u16, Vec<u8>), String> {
    fetch_cluster_status_with_deadline(url, token, None)
}

fn fetch_cluster_status_with_deadline(
    url: &str,
    token: Option<&str>,
    deadline: Option<Instant>,
) -> Result<(u16, Vec<u8>), String> {
    http_request_with_deadline("GET", url, "/api/v1/status/cluster", token, b"", deadline)
}

fn remaining_io_timeout(deadline: Option<Instant>) -> Result<Duration, String> {
    let Some(deadline) = deadline else {
        return Ok(HTTP_TIMEOUT);
    };
    match deadline.checked_duration_since(Instant::now()) {
        Some(rem) if !rem.is_zero() => Ok(HTTP_TIMEOUT.min(rem)),
        _ => Err("deadline exceeded".into()),
    }
}

pub(super) fn http_request(
    method: &str,
    url: &str,
    endpoint: &str,
    token: Option<&str>,
    body: &[u8],
) -> Result<(u16, Vec<u8>), String> {
    http_request_with_deadline(method, url, endpoint, token, body, None)
}

fn http_request_with_deadline(
    method: &str,
    url: &str,
    endpoint: &str,
    token: Option<&str>,
    body: &[u8],
    deadline: Option<Instant>,
) -> Result<(u16, Vec<u8>), String> {
    let (host, port, path) = parse_http_url(url, endpoint)?;
    let addr_str = format!("{host}:{port}");
    let addr = addr_str
        .to_socket_addrs()
        .map_err(|e| format!("resolve {addr_str}: {e}"))?
        .next()
        .ok_or_else(|| format!("no address resolved for {addr_str}"))?;
    let connect_timeout = remaining_io_timeout(deadline)?;
    let mut stream = TcpStream::connect_timeout(&addr, connect_timeout)
        .map_err(|e| format!("connect to {addr_str}: {e}"))?;
    let write_timeout = remaining_io_timeout(deadline)?;
    let _ = stream.set_write_timeout(Some(write_timeout));
    let authorization = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let content_headers = if body.is_empty() {
        if method == "POST" {
            "Content-Length: 0\r\n".to_owned()
        } else {
            String::new()
        }
    } else {
        format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        )
    };
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\nAccept: application/json\r\n{authorization}{content_headers}\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request to {addr_str}: {e}"))?;
    if !body.is_empty() {
        let body_timeout = remaining_io_timeout(deadline)?;
        let _ = stream.set_write_timeout(Some(body_timeout));
        stream
            .write_all(body)
            .map_err(|e| format!("write body to {addr_str}: {e}"))?;
    }
    let mut raw = Vec::new();
    let mut chunk = [0u8; 8192];
    while raw.len() < MAX_STATUS_BYTES {
        let read_timeout = remaining_io_timeout(deadline)?;
        let _ = stream.set_read_timeout(Some(read_timeout));
        let max_read = (MAX_STATUS_BYTES - raw.len()).min(chunk.len());
        match stream.read(&mut chunk[..max_read]) {
            Ok(0) => break,
            Ok(n) => raw.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("read response from {addr_str}: {e}")),
        }
    }
    if let Some(deadline) = deadline {
        if Instant::now() > deadline {
            return Err("deadline exceeded".into());
        }
    }
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response: missing header terminator".to_owned())?;
    let header_text = String::from_utf8_lossy(&raw[..sep]);
    let status_code = header_text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| "malformed HTTP status line".to_owned())?;
    let is_chunked = header_text.lines().any(|line| {
        let lower = line.to_ascii_lowercase();
        lower.starts_with("transfer-encoding:") && lower.contains("chunked")
    });
    let raw_body = &raw[sep + 4..];
    let body = if is_chunked {
        decode_chunked(raw_body)?
    } else {
        raw_body.to_vec()
    };
    Ok((status_code, body))
}

fn decode_chunked(mut input: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let Some(crlf) = input.windows(2).position(|w| w == b"\r\n") else {
            return Err("truncated chunked HTTP response".into());
        };
        let size_line = std::str::from_utf8(&input[..crlf])
            .map_err(|_| "invalid UTF-8 in chunk size".to_owned())?;
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let len =
            usize::from_str_radix(hex, 16).map_err(|_| format!("invalid chunk size '{hex}'"))?;
        input = &input[crlf + 2..];
        if len == 0 {
            break;
        }
        if input.len() < len + 2 {
            return Err("truncated chunk payload".into());
        }
        out.extend_from_slice(&input[..len]);
        input = &input[len + 2..];
    }
    Ok(out)
}

fn fmt_bytes(bytes: Option<u64>) -> String {
    match bytes {
        Some(b) if b >= 1024 * 1024 * 1024 => format!("{:.2} GiB", b as f64 / 1_073_741_824.0),
        Some(b) if b >= 1024 * 1024 => format!("{:.1} MiB", b as f64 / 1_048_576.0),
        Some(b) if b >= 1024 => format!("{:.1} KiB", b as f64 / 1024.0),
        Some(b) => format!("{b} B"),
        None => "-".into(),
    }
}

fn fmt_duration_ms(ms: Option<u64>) -> String {
    match ms {
        None => "infinite".into(),
        Some(v) if v % 86_400_000 == 0 => format!("{}d", v / 86_400_000),
        Some(v) if v % 3_600_000 == 0 => format!("{}h", v / 3_600_000),
        Some(v) if v % 60_000 == 0 => format!("{}m", v / 60_000),
        Some(v) if v % 1_000 == 0 => format!("{}s", v / 1_000),
        Some(v) => format!("{v}ms"),
    }
}

fn print_human_status(url: &str, doc: &Value) {
    let data = &doc["data"];
    let cluster = data["cluster"].as_str().unwrap_or("unknown");
    let mode = data["mode"].as_str().unwrap_or("unknown");
    let allocator = data["allocator"].as_str().unwrap_or("unknown");
    let self_v = &data["self"];
    let role = self_v["role"].as_str().unwrap_or("all");
    let node_id = self_v["node_id"].as_u64().unwrap_or(0);
    let pid = self_v["pid"].as_u64().unwrap_or(0);
    let uptime = self_v["uptime_seconds"].as_u64().unwrap_or(0);
    let healthy = self_v["healthy"].as_bool().unwrap_or(false);
    let sm_enabled = self_v["self_monitoring"]["enabled"]
        .as_bool()
        .unwrap_or(false);
    let sm_route = self_v["self_monitoring"]["route_key"]
        .as_str()
        .unwrap_or("hourwing-internal");
    let sm_interval = self_v["self_monitoring"]["interval_ms"].as_u64();

    println!("Hourwing Cluster: {cluster} ({mode}) | Target: {url} | Allocator: {allocator}");
    println!(
        "  Endpoint : node={node_id} role={role} pid={pid} uptime={uptime}s rss={} state={}",
        fmt_bytes(self_v["rss_bytes"].as_u64()),
        if healthy { "HEALTHY" } else { "UNHEALTHY" }
    );
    println!(
        "  Policy   : retention={} | self-monitoring={}",
        fmt_duration_ms(self_v["retention_period_ms"].as_u64()),
        if sm_enabled {
            format!(
                "enabled ({}, /r/{sm_route}/api/v1/query)",
                fmt_duration_ms(sm_interval)
            )
        } else {
            "disabled".into()
        }
    );

    let raft = &data["raft"];
    let leader = raft["leader"]
        .as_u64()
        .map_or_else(|| "none".into(), |v| format!("node-{v}"));
    let term = raft["term"]
        .as_u64()
        .map_or_else(|| "-".into(), |v| v.to_string());
    let catalog_ver = raft["catalog_version"].as_u64().unwrap_or(0);
    let cluster_ver = raft["cluster_version"]
        .as_u64()
        .map_or_else(|| "-".into(), |v| v.to_string());
    let summary = &data["summary"];
    let active_series = summary["total_active_series"].as_u64().unwrap_or(0);
    let sh = &summary["storage_host"];
    let storage_spec = format!(
        "{} vCPU / {} RAM ({})",
        sh["vcpus"].as_u64().unwrap_or(0),
        fmt_bytes(sh["memory_total_bytes"].as_u64()),
        sh["arch"].as_str().unwrap_or("-"),
    );
    println!("  Storage  : host={storage_spec} | active_series={active_series}");
    if let Some(durability) = data["durability"].as_str() {
        let rf = data["replication_factor"].as_u64().unwrap_or(2);
        let warning = if rf == 1 { " | WARNING" } else { "" };
        println!("  Replicas : RF={rf}{warning} | {durability}");
    }
    println!(
        "  Raft     : leader={leader} term={term} catalog_version={catalog_ver} cluster_version={cluster_ver}"
    );

    let m = &self_v["metrics"];
    println!(
        "  Counters : writes={} (err={}, rej={}) samples={} queries={} (err={}, pushdown={})",
        m["write_requests"].as_u64().unwrap_or(0),
        m["write_errors"].as_u64().unwrap_or(0),
        m["write_rejected"].as_u64().unwrap_or(0),
        m["samples_ingested"].as_u64().unwrap_or(0),
        m["query_requests"].as_u64().unwrap_or(0),
        m["query_errors"].as_u64().unwrap_or(0),
        m["pushdown_queries_executed"].as_u64().unwrap_or(0),
    );

    if let Some(nodes) = data["nodes"].as_array() {
        println!();
        println!(
            "  {:<8} {:<9} {:<9} {:<7} {:<9} {:<11} {:<10} {:<8} {:<8} {:<20}",
            "NODE",
            "ROLE",
            "STATE",
            "LEADER",
            "PRI/SEC",
            "SERIES",
            "RSS",
            "COMPACT",
            "TTL-EXP",
            "PEER"
        );
        for n in nodes {
            let nid = n["node_id"].as_u64().unwrap_or(0);
            let nrole = n["role"].as_str().unwrap_or("-");
            let state = if n["poisoned"].as_bool().unwrap_or(false) {
                "POISONED"
            } else if n["draining"].as_bool().unwrap_or(false) {
                "DRAINING"
            } else if n["disk"]["state"].as_str() == Some("critical") {
                "DISK-CRIT"
            } else if n["disk"]["state"].as_str() == Some("high") {
                "DISK-HIGH"
            } else if n["healthy"].as_bool().unwrap_or(false) {
                "UP"
            } else if n["reachable"].as_bool().unwrap_or(false) {
                "DEGRADED"
            } else {
                "DOWN"
            };
            let ldr = if n["is_raft_leader"].as_bool().unwrap_or(false) {
                "*"
            } else {
                "-"
            };
            let pri = n["primary_tablets"].as_u64().unwrap_or(0);
            let sec = n["secondary_tablets"].as_u64().unwrap_or(0);
            let series = n["active_series"].as_u64().unwrap_or(0);
            let rss = fmt_bytes(n["rss_bytes"].as_u64());
            let compact = n["maintenance"]["compactions"]
                .as_u64()
                .map_or_else(|| "-".into(), |v| v.to_string());
            let expired = n["maintenance"]["expired_parts"]
                .as_u64()
                .map_or_else(|| "-".into(), |v| v.to_string());
            let addr = n["peer_addr"].as_str().unwrap_or("-");
            println!(
                "  {:<8} {:<9} {:<9} {:<7} {:<9} {:<11} {:<10} {:<8} {:<8} {:<20}",
                format!("node-{nid}"),
                nrole,
                state,
                ldr,
                format!("{pri}/{sec}"),
                series,
                rss,
                compact,
                expired,
                addr
            );
        }
    }

    if let Some(tablets) = data["tablets"].as_array() {
        let total = tablets.len();
        let leases_ok = tablets
            .iter()
            .filter(|t| t["primary_lease_valid"].as_bool().unwrap_or(false))
            .count();
        let max_seq = tablets
            .iter()
            .filter_map(|t| t["primary_committed_seq"].as_u64())
            .max()
            .unwrap_or(0);
        println!();
        let rf = data["replication_factor"].as_u64().unwrap_or(2);
        println!(
            "  Tablets  : {total} RF={rf} tablets | active_primary_leases={leases_ok}/{total} | max_committed_seq={max_seq}"
        );
    }

    if let Some(routes) = data["routes"].as_array() {
        let names: Vec<&str> = routes
            .iter()
            .filter_map(|r| r["route_key"].as_str())
            .collect();
        println!(
            "  Routes   : default (ScopeId 0){}",
            if names.is_empty() {
                String::new()
            } else {
                format!(", {}", names.join(", "))
            }
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relocate_precondition_token_round_trips_compact_and_json_formats() {
        let parsed = parse_membership_log_id_token("2:1:17").unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({"leader_id": {"term": 2, "node_id": 1}, "index": 17})
        );
        assert_eq!(format_membership_log_id_token(&parsed).unwrap(), "2:1:17");
        let parsed_json =
            parse_membership_log_id_token(r#"{"leader_id":{"term":3,"node_id":2},"index":41}"#)
                .unwrap();
        assert_eq!(
            format_membership_log_id_token(&parsed_json).unwrap(),
            "3:2:41"
        );
        assert!(parse_membership_log_id_token("bad-token").is_err());

        assert_eq!(parse_expected_voters_csv("3,1,2").unwrap(), vec![1, 2, 3]);
        assert!(parse_expected_voters_csv("1,2").is_err());
        assert!(parse_expected_voters_csv("0,1,2").is_err());
    }

    #[test]
    fn wait_submit_retries_transient_503_but_fails_closed_on_4xx_500_and_non_wait() {
        let body_503 = br#"{"error":"control plane quorum unavailable: leader NodeId(2) in term 2 lost check-quorum majority contact","errorType":"unavailable","status":"error"}"#;
        let body_200 = br#"{"status":"success","data":{"catalog_version":7}}"#;

        // 1. With --wait deadline: first two 503s retry and 3rd attempt succeeds (200).
        let mut attempts = 0usize;
        let (code, body) = submit_with_wait_retry(
            Some(Instant::now() + Duration::from_secs(2)),
            Duration::from_millis(5),
            |_| {
                attempts += 1;
                if attempts < 3 {
                    Ok((503, body_503.to_vec()))
                } else {
                    Ok((200, body_200.to_vec()))
                }
            },
        )
        .unwrap();
        assert_eq!(
            (attempts, code, body.as_slice()),
            (3, 200, body_200.as_slice())
        );

        // 1b. Non-JSON 503 is treated as transient proxy/readiness 503 and retries.
        let mut non_json_attempts = 0usize;
        let (code, _) = submit_with_wait_retry(
            Some(Instant::now() + Duration::from_secs(2)),
            Duration::from_millis(5),
            |_| {
                non_json_attempts += 1;
                if non_json_attempts == 1 {
                    Ok((503, b"Service Unavailable".to_vec()))
                } else {
                    Ok((200, body_200.to_vec()))
                }
            },
        )
        .unwrap();
        assert_eq!((non_json_attempts, code), (2, 200));

        // 2. Without --wait: 503 fails immediately on attempt 1 with zero retries.
        let mut no_wait_attempts = 0usize;
        let (code, _) = submit_with_wait_retry(None, Duration::from_millis(5), |_| {
            no_wait_attempts += 1;
            Ok((503, body_503.to_vec()))
        })
        .unwrap();
        assert_eq!((no_wait_attempts, code), (1, 503));

        // 3. With --wait: non-transient 400/401/403/404/409/412/422/500 fail immediately on attempt 1
        // even when body carries `"errorType":"unavailable"`.
        for bad_code in [400u16, 401, 403, 404, 409, 412, 422, 500] {
            let mut bad_attempts = 0usize;
            let (code, _) = submit_with_wait_retry(
                Some(Instant::now() + Duration::from_secs(2)),
                Duration::from_millis(5),
                |_| {
                    bad_attempts += 1;
                    Ok((bad_code, body_503.to_vec()))
                },
            )
            .unwrap();
            assert_eq!(
                (bad_attempts, code),
                (1, bad_code),
                "HTTP {bad_code} must never be retried"
            );
        }

        // 3b. Valid JSON 503 with missing, null, numeric, or non-unavailable errorType MUST NOT retry.
        for bad_json_503 in [
            br#"{"error":"not classified"}"#.as_slice(),
            br#"{"errorType":null,"error":"not classified"}"#.as_slice(),
            br#"{"errorType":7,"error":"not classified"}"#.as_slice(),
            br#"{"errorType":"bad_data","error":"original"}"#.as_slice(),
            br#"{"errorType":[],"error":"not classified"}"#.as_slice(),
        ] {
            let mut json_attempts = 0usize;
            let (code, returned) = submit_with_wait_retry(
                Some(Instant::now() + Duration::from_secs(2)),
                Duration::from_millis(5),
                |_| {
                    json_attempts += 1;
                    Ok((503, bad_json_503.to_vec()))
                },
            )
            .unwrap();
            assert_eq!(
                (json_attempts, code, returned.as_slice()),
                (1, 503, bad_json_503),
                "unclassified JSON 503 must fail immediately without retry"
            );
        }

        // 4. With --wait and persistent 503: stops BEFORE exceeding deadline and never sends after deadline.
        let start = Instant::now();
        let deadline = start + Duration::from_millis(60);
        let mut expired_attempts = 0usize;
        let (code, _) = submit_with_wait_retry(Some(deadline), Duration::from_millis(20), |_| {
            assert!(
                Instant::now() <= deadline,
                "must never send a retry past deadline"
            );
            expired_attempts += 1;
            Ok((503, body_503.to_vec()))
        })
        .unwrap();
        assert_eq!(code, 503);
        assert!(expired_attempts >= 2, "expected retries before deadline");
    }

    #[test]
    fn run_drain_with_wait_enforces_hard_deadline_on_slow_submit_slow_poll_and_after_backoff() {
        use std::net::TcpListener;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc, Mutex,
        };

        // Helper that serves scripted responses and records (verb, elapsed) for every received request.
        fn run_scripted_drain_with_polls(
            delays_ms: Vec<u64>,
            post_failures: usize,
            timeout_secs: &str,
            mut polls: impl Iterator<Item = &'static str> + Send + 'static,
        ) -> (Result<(), String>, Duration, Vec<(String, Duration)>) {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let _ = listener.set_nonblocking(true);
            let seen = Arc::new(Mutex::new(Vec::<(String, Duration)>::new()));
            let seen_srv = Arc::clone(&seen);
            let stop = Arc::new(AtomicUsize::new(0));
            let stop_srv = Arc::clone(&stop);
            let start = Instant::now();

            let server = std::thread::spawn(move || {
                while stop_srv.load(Ordering::Relaxed) == 0 {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                            let mut buf = [0u8; 2048];
                            let Ok(n) = stream.read(&mut buf) else {
                                continue;
                            };
                            let req = String::from_utf8_lossy(&buf[..n]);
                            let verb = req.split_whitespace().next().unwrap_or("").to_owned();
                            let idx = {
                                let mut guard = seen_srv.lock().unwrap();
                                let idx = guard.len();
                                guard.push((verb.clone(), start.elapsed()));
                                idx
                            };
                            if let Some(&delay) = delays_ms.get(idx) {
                                if delay > 0 {
                                    std::thread::sleep(Duration::from_millis(delay));
                                }
                            }
                            let (status, body) = if verb == "GET" {
                                (
                                    "200 OK",
                                    polls.next().unwrap_or(
                                        r#"{"status":"success","data":{"nodes":[{"node_id":1,"primary_tablets":0,"secondary_tablets":0}],"raft":{"expansion":null},"tablets":[{"primary_caught_up":true,"secondary_caught_up":true}]}}"#,
                                    ),
                                )
                            } else if idx < post_failures {
                                (
                                    "503 Service Unavailable",
                                    r#"{"errorType":"unavailable","error":"handoff"}"#,
                                )
                            } else {
                                (
                                    "200 OK",
                                    r#"{"status":"success","data":{"catalog_version":8}}"#,
                                )
                            };
                            let resp = format!(
                                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes());
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            });

            let url = format!("http://{addr}");
            let args = [
                "--node".to_owned(),
                "1".to_owned(),
                "--url".to_owned(),
                url,
                "--wait".to_owned(),
                "--timeout".to_owned(),
                timeout_secs.to_owned(),
            ];
            let res = run_drain(args.into_iter(), true);
            let elapsed = start.elapsed();
            stop.store(1, Ordering::Relaxed);
            server.join().unwrap();
            let recorded = seen.lock().unwrap().clone();
            (res, elapsed, recorded)
        }

        let run_scripted_drain = |delays, failures, timeout| {
            run_scripted_drain_with_polls(delays, failures, timeout, std::iter::empty())
        };

        // Case A: after-backoff (910ms 503 -> remaining < 200ms -> no second POST past 1s).
        let (res, elapsed, seen) = run_scripted_drain(vec![910, 450], 1, "1");
        assert!(res.is_err(), "after-backoff must fail with 503");
        assert!(elapsed < Duration::from_millis(1150), "elapsed={elapsed:?}");
        assert_eq!(
            seen.len(),
            1,
            "must not issue a second POST past deadline: {seen:?}"
        );
        assert!(seen.iter().all(|(_, t)| *t < Duration::from_secs(1)));

        // Case B: slow-submit (POST delayed 1450ms -> aborted at 1s timeout, zero GET).
        let (res, elapsed, seen) = run_scripted_drain(vec![1450], 0, "1");
        assert!(res.is_err(), "slow-submit must fail at 1s deadline");
        assert!(elapsed < Duration::from_millis(1150), "elapsed={elapsed:?}");
        assert_eq!(
            seen.len(),
            1,
            "must not poll after slow-submit timeout: {seen:?}"
        );

        // Case C: slow-poll (POST succeeds, GET delayed 1450ms -> aborted at 1s, preserves committed info).
        let (res, elapsed, seen) = run_scripted_drain(vec![0, 1450], 0, "1");
        let err = res.expect_err("slow-poll must fail at 1s deadline");
        assert!(
            err.contains("catalog_version=8"),
            "timeout error after committed drain must retain catalog_version: {err}"
        );
        assert!(elapsed < Duration::from_millis(1150), "elapsed={elapsed:?}");
        assert!(seen.iter().all(|(_, t)| *t < Duration::from_secs(1)));

        // Case D: persistent 503s -> all POSTs strictly before 1s, total < 1.15s.
        let (res, elapsed, seen) = run_scripted_drain(vec![], 999, "1");
        let err = res.expect_err("persistent 503 must fail");
        assert!(err.contains("HTTP 503"), "err={err}");
        assert!(elapsed < Duration::from_millis(1150), "elapsed={elapsed:?}");
        assert!(
            seen.iter().all(|(_, t)| *t < Duration::from_secs(1)),
            "no request may be issued at/after 1s: {seen:?}"
        );

        // A failed snapshot still returns zero placement counts. Keep polling the
        // committed drain without resubmitting it, and report the empty observation.
        const EMPTY: &str = r#"{"status":"success","data":{
            "nodes":[{"node_id":1,"primary_tablets":0,"secondary_tablets":0}],
            "raft":{"catalog_version":0,"expansion":null},"tablets":[]}}"#;
        let (res, _, seen) =
            run_scripted_drain_with_polls(vec![], 0, "1", std::iter::repeat(EMPTY));
        let err = res.expect_err("zero counts without any tablets cannot prove a drain");
        assert!(
            err.starts_with(
                "timed out after 1s waiting for node-1 to finish draining (drain already committed at catalog_version=8)"
            ),
            "{err}"
        );
        assert!(err.contains("tablets=0, not_caught_up=unknown"), "{err}");
        assert!(err.contains("snapshot_catalog_version=0"), "{err}");
        assert_eq!(seen.iter().filter(|(verb, _)| verb == "POST").count(), 1);

        // A subsequent nonempty snapshot with both replicas caught up is sufficient.
        let (res, _, seen) = run_scripted_drain_with_polls(vec![], 0, "5", std::iter::once(EMPTY));
        res.expect("the second status poll proves completion");
        assert_eq!(
            seen.iter()
                .map(|(verb, _)| verb.as_str())
                .collect::<Vec<_>>(),
            ["POST", "GET", "GET"]
        );

        // Unreadable later polls must not discard the last counts or expose status data.
        let busy = r#"{"status":"success","data":{
            "nodes":[{"node_id":1,"primary_tablets":1,"secondary_tablets":2}],
            "raft":{"catalog_version":10,"expansion":{"detail":"private-value"}},
            "tablets":[{"primary_caught_up":true,"secondary_caught_up":true},
                       {"primary_caught_up":true,"secondary_caught_up":false}]}}"#;
        let polls = std::iter::once(busy).chain(std::iter::repeat("private-error"));
        let (res, _, _) = run_scripted_drain_with_polls(vec![], 0, "1", polls);
        let err = res.expect_err("a pending migration cannot prove a drain");
        assert!(
            err.contains("primaries=1, secondaries=2, tablets=2, not_caught_up=1"),
            "{err}"
        );
        assert!(
            err.contains("expansion=true, snapshot_catalog_version=10"),
            "{err}"
        );
        assert!(!err.contains("private"), "{err}");
    }

    #[test]
    fn run_drain_with_wait_recovers_after_two_transient_503s_over_http() {
        use std::net::TcpListener;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let post_hits = Arc::new(AtomicUsize::new(0));
        let post_hits_srv = Arc::clone(&post_hits);

        let server = std::thread::spawn(move || {
            for _ in 0..4 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let (status, body) = if req.starts_with("POST /api/v1/cluster/nodes/1/drain ") {
                    let hit = post_hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    if hit <= 2 {
                        (
                            "503 Service Unavailable",
                            r#"{"error":"control plane quorum unavailable: leader NodeId(2) in term 2 lost check-quorum majority contact","errorType":"unavailable","status":"error"}"#,
                        )
                    } else {
                        (
                            "200 OK",
                            r#"{"status":"success","data":{"catalog_version":9}}"#,
                        )
                    }
                } else {
                    (
                        "200 OK",
                        r#"{"status":"success","data":{"nodes":[{"node_id":1,"primary_tablets":0,"secondary_tablets":0}],"raft":{"expansion":null},"tablets":[{"primary_caught_up":true,"secondary_caught_up":true}]}}"#,
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).unwrap();
            }
        });

        let url = format!("http://{addr}");
        let args = [
            "--node".to_owned(),
            "1".to_owned(),
            "--url".to_owned(),
            url,
            "--wait".to_owned(),
            "--timeout".to_owned(),
            "5".to_owned(),
        ];
        run_drain(args.into_iter(), true).expect("drain --wait should succeed on 3rd POST");
        server.join().unwrap();
        assert_eq!(post_hits.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn run_drain_with_wait_reports_disconnect_after_transient_503_with_prior_context_and_unknown_outcome(
    ) {
        use std::net::TcpListener;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let post_hits = Arc::new(AtomicUsize::new(0));
        let post_hits_srv = Arc::clone(&post_hits);

        let server = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf);
                let hit = post_hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
                if hit == 1 {
                    let body = r#"{"errorType":"unavailable","error":"first-handoff"}"#;
                    let resp = format!(
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes());
                } else {
                    // Close immediately without sending a response on retry attempt #2.
                    drop(stream);
                }
            }
        });

        let url = format!("http://{addr}");
        let args = [
            "--node".to_owned(),
            "1".to_owned(),
            "--url".to_owned(),
            url,
            "--wait".to_owned(),
            "--timeout".to_owned(),
            "3".to_owned(),
        ];
        let err = run_drain(args.into_iter(), true)
            .expect_err("disconnect on 2nd POST after transient 503 must fail");
        server.join().unwrap();

        assert_eq!(
            post_hits.load(Ordering::SeqCst),
            2,
            "must not issue extra retries after transport disconnect"
        );
        assert!(
            err.contains("malformed HTTP response"),
            "primary error must report latest attempt disconnect/EOF: {err}"
        );
        assert!(
            err.contains("503") && err.contains("first-handoff"),
            "error must retain prior 503 context: {err}"
        );
        assert!(
            err.to_ascii_lowercase().contains("unknown"),
            "error must explicitly state latest retry outcome may be unknown: {err}"
        );
    }
}
