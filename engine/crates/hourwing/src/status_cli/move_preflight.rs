// SPDX-License-Identifier: Apache-2.0
//! Read-only preflight check for moving a voting node host one at a time
//! (`hourwing status --move-preflight-node ID [--status-file PATH] [--redact] [--json]`).
//!
//! Evaluates only existing `GET /api/v1/status/cluster` fields (or a saved status JSON file)
//! without mutating cluster state, triggering drains/relocations, or performing DNS probes.
//! Never emits an unconditional go: external isolation, auto-restart suppression, endpoint/DNS
//! cutover, physical failure-domain separation, and founding-peer vs. `relocate-voter` boundaries
//! are always listed as mandatory manual confirmations.

use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CheckStatus {
    Passed,
    InsufficientEvidence,
    Blocked,
}

impl CheckStatus {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::InsufficientEvidence => "insufficient_evidence",
            Self::Blocked => "blocked",
        }
    }

    const fn tag(self) -> &'static str {
        match self {
            Self::Passed => "[PASS]",
            Self::InsufficientEvidence => "[INSUFFICIENT]",
            Self::Blocked => "[BLOCKED]",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PreflightVerdict {
    Blocked,
    InsufficientEvidence,
    StatusChecksPassedManualConfirmRequired,
}

impl PreflightVerdict {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Blocked => "blocked",
            Self::InsufficientEvidence => "insufficient_evidence",
            Self::StatusChecksPassedManualConfirmRequired => {
                "status_checks_passed_manual_confirm_required"
            }
        }
    }

    fn human_banner(self, target_node_id: u64) -> String {
        match self {
            Self::Blocked => format!("BLOCKED (do NOT move node-{target_node_id})"),
            Self::InsufficientEvidence => format!(
                "INSUFFICIENT-EVIDENCE (cannot verify move prerequisites for node-{target_node_id})"
            ),
            Self::StatusChecksPassedManualConfirmRequired => {
                "STATUS-CHECKS-PASSED (MANUAL CONFIRMATION REQUIRED; NOT UNCONDITIONAL GO)"
                    .to_owned()
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CheckItem {
    pub(super) id: &'static str,
    pub(super) status: CheckStatus,
    pub(super) summary: String,
    pub(super) detail: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ManualConfirmationItem {
    pub(super) id: &'static str,
    pub(super) summary: String,
    pub(super) detail: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ObservedSummary {
    mode: Option<String>,
    replication_factor: Option<u64>,
    raft_leader: Option<u64>,
    raft_term: Option<u64>,
    membership_log_id: Option<String>,
    applied_voter_configs: Option<Vec<Vec<u64>>>,
    target_is_active_voter: Option<bool>,
    target_is_raft_leader: Option<bool>,
    target_peer_addr: Option<String>,
    target_primary_tablets: Option<u64>,
    target_secondary_tablets: Option<u64>,
    remaining_healthy_voters: Option<Vec<u64>>,
    required_quorum: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct MovePreflightReport {
    pub(super) redacted: bool,
    pub(super) source: String,
    pub(super) cluster: String,
    pub(super) target_node_id: u64,
    pub(super) verdict: PreflightVerdict,
    pub(super) observed: ObservedSummary,
    pub(super) checks: Vec<CheckItem>,
    pub(super) manual_confirmations: Vec<ManualConfirmationItem>,
}

impl MovePreflightReport {
    fn counts(&self) -> (usize, usize, usize, usize) {
        let mut passed = 0usize;
        let mut insufficient = 0usize;
        let mut blocked = 0usize;
        for c in &self.checks {
            match c.status {
                CheckStatus::Passed => passed += 1,
                CheckStatus::InsufficientEvidence => insufficient += 1,
                CheckStatus::Blocked => blocked += 1,
            }
        }
        (
            passed,
            insufficient,
            blocked,
            self.manual_confirmations.len(),
        )
    }

    pub(super) fn to_json(&self) -> Value {
        let (passed, insufficient, blocked, manual_count) = self.counts();
        let checks: Vec<Value> = self
            .checks
            .iter()
            .map(|c| {
                json!({
                    "id": c.id,
                    "status": c.status.as_str(),
                    "summary": c.summary,
                    "detail": c.detail,
                })
            })
            .collect();
        let manual: Vec<Value> = self
            .manual_confirmations
            .iter()
            .map(|m| {
                json!({
                    "id": m.id,
                    "status": "manual_confirm_required",
                    "summary": m.summary,
                    "detail": m.detail,
                })
            })
            .collect();
        json!({
            "schema_version": 1,
            "kind": "founding_voter_move_preflight",
            "read_only": true,
            "redacted": self.redacted,
            "source": self.source,
            "cluster": self.cluster,
            "target_node_id": self.target_node_id,
            "verdict": self.verdict.as_str(),
            "status_checks_passed": self.verdict == PreflightVerdict::StatusChecksPassedManualConfirmRequired,
            "unconditional_go": false,
            "manual_confirmation_required": true,
            "counts": {
                "passed": passed,
                "insufficient_evidence": insufficient,
                "blocked": blocked,
                "manual_confirmations": manual_count,
            },
            "observed": {
                "mode": self.observed.mode,
                "replication_factor": self.observed.replication_factor,
                "raft_leader": self.observed.raft_leader,
                "raft_term": self.observed.raft_term,
                "membership_log_id": self.observed.membership_log_id,
                "applied_voter_configs": self.observed.applied_voter_configs,
                "target_is_active_voter": self.observed.target_is_active_voter,
                "target_is_raft_leader": self.observed.target_is_raft_leader,
                "target_peer_addr": self.observed.target_peer_addr,
                "target_primary_tablets": self.observed.target_primary_tablets,
                "target_secondary_tablets": self.observed.target_secondary_tablets,
                "remaining_healthy_voters": self.observed.remaining_healthy_voters,
                "required_quorum": self.observed.required_quorum,
            },
            "checks": checks,
            "manual_confirmations": manual,
        })
    }

    pub(super) fn format_human(&self) -> String {
        let (passed, insufficient, blocked, manual_count) = self.counts();
        let mut out = String::new();
        out.push_str("Hourwing Founding-Voter Move Preflight (READ-ONLY)\n");
        out.push_str(&format!(
            "  Cluster  : {} | Source: {} | Redacted: {}\n",
            self.cluster,
            self.source,
            if self.redacted { "yes" } else { "no" }
        ));
        let voter_str = match self.observed.target_is_active_voter {
            Some(true) => "yes",
            Some(false) => "no",
            None => "unknown",
        };
        let leader_str = match self.observed.target_is_raft_leader {
            Some(true) => "yes",
            Some(false) => "no",
            None => "unknown",
        };
        let peer_str = self.observed.target_peer_addr.as_deref().unwrap_or("-");
        let tablets_str = match (
            self.observed.target_primary_tablets,
            self.observed.target_secondary_tablets,
        ) {
            (Some(p), Some(s)) => format!("{p}P/{s}S"),
            _ => "unknown".to_owned(),
        };
        out.push_str(&format!(
            "  Target   : node-{} (active_voter={}, raft_leader={}, peer_addr={}, tablets={})\n",
            self.target_node_id, voter_str, leader_str, peer_str, tablets_str
        ));
        let voters_str = match &self.observed.applied_voter_configs {
            Some(cfgs) if cfgs.len() == 1 => format_u64_list(&cfgs[0]),
            Some(cfgs) => format!("{cfgs:?}"),
            None => "unknown".to_owned(),
        };
        let remaining_str = match (
            &self.observed.remaining_healthy_voters,
            self.observed.required_quorum,
        ) {
            (Some(rem), Some(q)) => format!("{} (quorum>={q})", format_u64_list(rem)),
            (None, Some(q)) => format!("unknown (quorum>={q})"),
            _ => "unknown".to_owned(),
        };
        let mem_str = self.observed.membership_log_id.as_deref().unwrap_or("-");
        out.push_str(&format!(
            "  Topology : voters={voters_str} | remaining_healthy_voters={remaining_str} | membership={mem_str}\n"
        ));
        out.push_str(&format!(
            "  Verdict  : {}\n",
            self.verdict.human_banner(self.target_node_id)
        ));
        out.push_str(&format!(
            "  Summary  : {passed} passed, {insufficient} insufficient_evidence, {blocked} blocked, {manual_count} manual_confirm_required\n"
        ));
        out.push_str("\n  Status Checks:\n");
        for c in &self.checks {
            out.push_str(&format!(
                "    {:<14} {:<38} {}\n",
                c.status.tag(),
                c.id,
                c.summary
            ));
            out.push_str(&format!("                   {}\n", c.detail));
        }
        out.push_str(
            "\n  Manual Confirmations Required (cannot be proven from /api/v1/status/cluster):\n",
        );
        for m in &self.manual_confirmations {
            out.push_str(&format!(
                "    {:<14} {:<38} {}\n",
                "[CONFIRM]", m.id, m.summary
            ));
            out.push_str(&format!("                   {}\n", m.detail));
        }
        out
    }

    pub(super) fn exit_result(&self) -> Result<(), String> {
        let (_, insufficient, blocked, _) = self.counts();
        match self.verdict {
            PreflightVerdict::Blocked => Err(format!(
                "move preflight blocked for node-{} ({blocked} blocked, {insufficient} insufficient_evidence)",
                self.target_node_id
            )),
            PreflightVerdict::InsufficientEvidence => Err(format!(
                "move preflight has insufficient evidence for node-{} ({insufficient} insufficient_evidence)",
                self.target_node_id
            )),
            PreflightVerdict::StatusChecksPassedManualConfirmRequired => Ok(()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ParsedPeerAddr {
    InProcess,
    LoopbackIp { host: String, port: u16 },
    UnspecifiedIp { host: String, port: u16 },
    FixedIp { host: String, port: u16 },
    LoopbackHostname { host: String, port: u16 },
    Hostname { host: String, port: u16 },
}

impl ParsedPeerAddr {
    fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("empty peer_addr".to_owned());
        }
        if trimmed == "in-process" {
            return Ok(Self::InProcess);
        }
        if let Ok(sock) = trimmed.parse::<SocketAddr>() {
            let port = sock.port();
            if port == 0 {
                return Err("peer_addr port must be >= 1".to_owned());
            }
            let canonical_ip = match sock.ip() {
                IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                    Some(v4) => IpAddr::V4(v4),
                    None => IpAddr::V6(v6),
                },
                IpAddr::V4(v4) => IpAddr::V4(v4),
            };
            let host = canonical_ip.to_string();
            if canonical_ip.is_loopback() {
                return Ok(Self::LoopbackIp { host, port });
            }
            if canonical_ip.is_unspecified() {
                return Ok(Self::UnspecifiedIp { host, port });
            }
            return Ok(Self::FixedIp { host, port });
        }
        let (host_raw, port_raw) = trimmed
            .rsplit_once(':')
            .ok_or_else(|| "peer_addr is neither IP:port nor host:port".to_owned())?;
        let port = port_raw
            .parse::<u16>()
            .map_err(|_| "invalid port in peer_addr".to_owned())?;
        if port == 0 {
            return Err("peer_addr port must be >= 1".to_owned());
        }
        let stripped = host_raw.strip_suffix('.').unwrap_or(host_raw);
        if !is_rfc1123_hostname(stripped) {
            return Err("invalid hostname in peer_addr".to_owned());
        }
        let host = stripped.to_ascii_lowercase();
        if host == "localhost" || host.ends_with(".localhost") {
            return Ok(Self::LoopbackHostname { host, port });
        }
        Ok(Self::Hostname { host, port })
    }

    fn canonical_host_key(&self) -> &str {
        match self {
            Self::InProcess => "in-process",
            Self::LoopbackIp { host, .. }
            | Self::UnspecifiedIp { host, .. }
            | Self::FixedIp { host, .. }
            | Self::LoopbackHostname { host, .. }
            | Self::Hostname { host, .. } => host.as_str(),
        }
    }
}

fn is_rfc1123_hostname(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        })
        && host
            .rsplit('.')
            .next()
            .is_some_and(|last| !last.bytes().all(|b| b.is_ascii_digit()))
}

struct Redactor {
    redacted: bool,
    ip_aliases: BTreeMap<String, String>,
    host_aliases: BTreeMap<String, String>,
}

impl Redactor {
    fn new(redacted: bool, parsed_nodes: &BTreeMap<u64, Option<ParsedPeerAddr>>) -> Self {
        let mut ip_aliases = BTreeMap::new();
        let mut host_aliases = BTreeMap::new();
        if redacted {
            for parsed_opt in parsed_nodes.values() {
                let Some(parsed) = parsed_opt else {
                    continue;
                };
                match parsed {
                    ParsedPeerAddr::FixedIp { host, .. } => {
                        let next_id = ip_aliases.len() + 1;
                        ip_aliases
                            .entry(host.clone())
                            .or_insert_with(|| format!("<redacted-ip-{next_id}>"));
                    }
                    ParsedPeerAddr::Hostname { host, .. } => {
                        let next_id = host_aliases.len() + 1;
                        host_aliases
                            .entry(host.clone())
                            .or_insert_with(|| format!("<redacted-host-{next_id}>"));
                    }
                    ParsedPeerAddr::InProcess
                    | ParsedPeerAddr::LoopbackIp { .. }
                    | ParsedPeerAddr::UnspecifiedIp { .. }
                    | ParsedPeerAddr::LoopbackHostname { .. } => {}
                }
            }
        }
        Self {
            redacted,
            ip_aliases,
            host_aliases,
        }
    }

    fn source(&self, raw: &str) -> String {
        if self.redacted {
            "<redacted>".to_owned()
        } else {
            raw.to_owned()
        }
    }

    fn cluster(&self, raw: &str) -> String {
        if self.redacted {
            "<redacted-cluster>".to_owned()
        } else {
            raw.to_owned()
        }
    }

    fn peer_addr(&self, raw: &str, parsed: Option<&ParsedPeerAddr>) -> String {
        if !self.redacted {
            return raw.trim().to_owned();
        }
        match parsed {
            Some(ParsedPeerAddr::InProcess) => "in-process".to_owned(),
            Some(ParsedPeerAddr::LoopbackIp { port, .. }) => format!("loopback-ip:{port}"),
            Some(ParsedPeerAddr::UnspecifiedIp { port, .. }) => format!("unspecified-ip:{port}"),
            Some(ParsedPeerAddr::LoopbackHostname { port, .. }) => {
                format!("loopback-host:{port}")
            }
            Some(ParsedPeerAddr::FixedIp { host, port }) => {
                let alias = self
                    .ip_aliases
                    .get(host)
                    .map_or("<redacted-ip>", String::as_str);
                format!("{alias}:{port}")
            }
            Some(ParsedPeerAddr::Hostname { host, port }) => {
                let alias = self
                    .host_aliases
                    .get(host)
                    .map_or("<redacted-host>", String::as_str);
                format!("{alias}:{port}")
            }
            None => "<redacted-peer-addr>".to_owned(),
        }
    }

    fn host_label(&self, parsed: &ParsedPeerAddr) -> String {
        if !self.redacted {
            return parsed.canonical_host_key().to_owned();
        }
        match parsed {
            ParsedPeerAddr::InProcess => "in-process".to_owned(),
            ParsedPeerAddr::LoopbackIp { .. } => "loopback-ip".to_owned(),
            ParsedPeerAddr::UnspecifiedIp { .. } => "unspecified-ip".to_owned(),
            ParsedPeerAddr::LoopbackHostname { .. } => "loopback-host".to_owned(),
            ParsedPeerAddr::FixedIp { host, .. } => self
                .ip_aliases
                .get(host)
                .cloned()
                .unwrap_or_else(|| "<redacted-ip>".to_owned()),
            ParsedPeerAddr::Hostname { host, .. } => self
                .host_aliases
                .get(host)
                .cloned()
                .unwrap_or_else(|| "<redacted-host>".to_owned()),
        }
    }
}

struct NodeRecord<'a> {
    node_id: u64,
    peer_addr_raw: Option<&'a str>,
    peer_addr_parsed: Option<ParsedPeerAddr>,
    reachable: Option<bool>,
    healthy: Option<bool>,
    draining: Option<bool>,
    poisoned: Option<bool>,
    disk_state: Option<&'a str>,
    maintenance_failed: Option<bool>,
    stalled_installations: usize,
    primary_tablets: Option<u64>,
    secondary_tablets: Option<u64>,
}

enum FieldParse<T> {
    Present(T),
    MissingOrNull(String),
    Invalid(String),
}

fn format_u64_list(ids: &[u64]) -> String {
    let inner = ids
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    format!("[{inner}]")
}

fn format_u64_set(ids: &BTreeSet<u64>) -> String {
    let vec: Vec<u64> = ids.iter().copied().collect();
    format_u64_list(&vec)
}

fn parse_u64_array(val: &Value, field: &str) -> Result<Vec<u64>, String> {
    let arr = val
        .as_array()
        .ok_or_else(|| format!("{field} must be a JSON array"))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(id) = item.as_u64() else {
            return Err(format!("{field} contains a non-integer entry"));
        };
        out.push(id);
    }
    Ok(out)
}

fn parse_applied_voter_configs(raft: &Value) -> FieldParse<Vec<Vec<u64>>> {
    let Some(raw) = raft.get("applied_voter_configs") else {
        return FieldParse::MissingOrNull(
            "raft.applied_voter_configs is absent from status".to_owned(),
        );
    };
    if raw.is_null() {
        return FieldParse::MissingOrNull(
            "raft.applied_voter_configs is null (older node or uninitialized control plane)"
                .to_owned(),
        );
    }
    let Some(outer) = raw.as_array() else {
        return FieldParse::Invalid("raft.applied_voter_configs is not an array".to_owned());
    };
    let mut configs = Vec::with_capacity(outer.len());
    for (idx, cfg_val) in outer.iter().enumerate() {
        let Some(inner) = cfg_val.as_array() else {
            return FieldParse::Invalid(format!(
                "raft.applied_voter_configs[{idx}] is not an array"
            ));
        };
        let mut cfg = Vec::with_capacity(inner.len());
        let mut seen = BTreeSet::new();
        for item in inner {
            let Some(id) = item.as_u64().filter(|&v| v >= 1) else {
                return FieldParse::Invalid(format!(
                    "raft.applied_voter_configs[{idx}] contains an invalid node ID"
                ));
            };
            if !seen.insert(id) {
                return FieldParse::Invalid(format!(
                    "raft.applied_voter_configs[{idx}] contains duplicate node ID {id}"
                ));
            }
            cfg.push(id);
        }
        configs.push(cfg);
    }
    FieldParse::Present(configs)
}

fn parse_membership_log_id_str(raft: &Value) -> FieldParse<String> {
    let Some(raw) = raft.get("membership_log_id") else {
        return FieldParse::MissingOrNull(
            "raft.membership_log_id is absent from status".to_owned(),
        );
    };
    if raw.is_null() {
        return FieldParse::MissingOrNull(
            "raft.membership_log_id is null (older node or uninitialized membership)".to_owned(),
        );
    }
    let (Some(term), Some(node_id), Some(index)) = (
        raw.get("leader_id")
            .and_then(|v| v.get("term"))
            .and_then(Value::as_u64),
        raw.get("leader_id")
            .and_then(|v| v.get("node_id"))
            .and_then(Value::as_u64),
        raw.get("index").and_then(Value::as_u64),
    ) else {
        return FieldParse::Invalid(
            "raft.membership_log_id is missing leader_id.term, leader_id.node_id, or index"
                .to_owned(),
        );
    };
    FieldParse::Present(format!("{term}:{node_id}:{index}"))
}

pub(super) fn read_status_file(path: &str, max_bytes: usize) -> Result<Vec<u8>, String> {
    let meta = std::fs::metadata(path).map_err(|e| format!("stat status file '{path}': {e}"))?;
    if meta.len() > max_bytes as u64 {
        return Err(format!(
            "status file '{path}' exceeds maximum size ({} > {max_bytes} bytes)",
            meta.len()
        ));
    }
    std::fs::read(path).map_err(|e| format!("read status file '{path}': {e}"))
}

pub(super) fn evaluate_move_preflight(
    doc: &Value,
    target_node_id: u64,
    source: &str,
    redact: bool,
) -> Result<MovePreflightReport, String> {
    if target_node_id == 0 {
        return Err("target node ID must be >= 1".to_owned());
    }
    if let Some(status_str) = doc.get("status").and_then(Value::as_str) {
        if status_str != "success" {
            return Err(format!(
                "cluster status envelope reported status={status_str:?} instead of \"success\""
            ));
        }
    }
    let data = doc
        .get("data")
        .filter(|v| v.is_object())
        .ok_or_else(|| "cluster status JSON missing 'data' object".to_owned())?;

    let raw_cluster = data
        .get("cluster")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let mode = data.get("mode").and_then(Value::as_str).map(str::to_owned);
    let replication_factor = data.get("replication_factor").and_then(Value::as_u64);
    let raft = data.get("raft");

    let mut nodes_by_id: BTreeMap<u64, NodeRecord<'_>> = BTreeMap::new();
    let mut duplicate_node_ids: BTreeSet<u64> = BTreeSet::new();
    let mut nodes_array_missing = false;
    let mut node_missing_id_count = 0usize;
    let mut parsed_for_redactor: BTreeMap<u64, Option<ParsedPeerAddr>> = BTreeMap::new();

    if let Some(nodes_arr) = data.get("nodes").and_then(Value::as_array) {
        for n in nodes_arr {
            let Some(nid) = n.get("node_id").and_then(Value::as_u64).filter(|&v| v >= 1) else {
                node_missing_id_count += 1;
                continue;
            };
            let peer_addr_raw = n.get("peer_addr").and_then(Value::as_str);
            let peer_addr_parsed = peer_addr_raw.and_then(|s| ParsedPeerAddr::parse(s).ok());
            let stalled_installations = n
                .get("repair")
                .and_then(|r| r.get("stalled_installations"))
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            let record = NodeRecord {
                node_id: nid,
                peer_addr_raw,
                peer_addr_parsed: peer_addr_parsed.clone(),
                reachable: n.get("reachable").and_then(Value::as_bool),
                healthy: n.get("healthy").and_then(Value::as_bool),
                draining: n.get("draining").and_then(Value::as_bool),
                poisoned: n.get("poisoned").and_then(Value::as_bool),
                disk_state: n
                    .get("disk")
                    .and_then(|d| d.get("state"))
                    .and_then(Value::as_str),
                maintenance_failed: n
                    .get("maintenance")
                    .and_then(|m| m.get("failed"))
                    .and_then(Value::as_bool),
                stalled_installations,
                primary_tablets: n.get("primary_tablets").and_then(Value::as_u64),
                secondary_tablets: n.get("secondary_tablets").and_then(Value::as_u64),
            };
            match nodes_by_id.entry(nid) {
                std::collections::btree_map::Entry::Occupied(_) => {
                    duplicate_node_ids.insert(nid);
                }
                std::collections::btree_map::Entry::Vacant(entry) => {
                    parsed_for_redactor.insert(nid, peer_addr_parsed);
                    entry.insert(record);
                }
            }
        }
    } else {
        nodes_array_missing = true;
    }

    let redactor = Redactor::new(redact, &parsed_for_redactor);

    // Parse common raft fields once for cross-check reuse.
    let applied_configs_parse = raft.map_or_else(
        || FieldParse::MissingOrNull("data.raft is absent from status".to_owned()),
        parse_applied_voter_configs,
    );
    let membership_log_id_parse = raft.map_or_else(
        || FieldParse::MissingOrNull("data.raft is absent from status".to_owned()),
        parse_membership_log_id_str,
    );
    let raft_leader_field = raft.and_then(|r| r.get("leader"));
    let raft_leader = raft_leader_field.and_then(Value::as_u64);
    let raft_term = raft.and_then(|r| r.get("term")).and_then(Value::as_u64);

    let removed_nodes: BTreeSet<u64> = raft
        .and_then(|r| r.get("removed_nodes"))
        .and_then(|v| parse_u64_array(v, "raft.removed_nodes").ok())
        .into_iter()
        .flatten()
        .collect();
    let storage_nodes_opt: Option<BTreeSet<u64>> = raft
        .and_then(|r| r.get("storage_nodes"))
        .and_then(|v| parse_u64_array(v, "raft.storage_nodes").ok())
        .map(|v| v.into_iter().collect());

    let applied_voter_configs_val: Option<Vec<Vec<u64>>> = match &applied_configs_parse {
        FieldParse::Present(cfgs) => Some(cfgs.clone()),
        _ => None,
    };
    let single_voters: Option<BTreeSet<u64>> = match &applied_configs_parse {
        FieldParse::Present(cfgs) if cfgs.len() == 1 && !cfgs[0].is_empty() => {
            Some(cfgs[0].iter().copied().collect())
        }
        _ => None,
    };

    let mut checks = Vec::with_capacity(9);

    // Check 1: Cluster mode and replication factor.
    checks.push(check_cluster_mode_and_rf(
        mode.as_deref(),
        replication_factor,
    ));

    // Check 2: Observer health, fail-stop storage poison, and node liveness.
    checks.push(check_cluster_health_and_poison(
        data,
        target_node_id,
        &nodes_by_id,
        nodes_array_missing,
        &duplicate_node_ids,
        node_missing_id_count,
    ));

    // Check 3: Actual applied voter set, joint consensus, leader alignment, and target membership.
    checks.push(check_voter_membership_and_joint_consensus(
        raft,
        target_node_id,
        &applied_configs_parse,
        &membership_log_id_parse,
        raft_leader_field,
        &removed_nodes,
        storage_nodes_opt.as_ref(),
        &nodes_by_id,
    ));

    // Check 4: Strict Raft majority after taking target_node_id offline.
    let (quorum_check, remaining_healthy_voters, required_quorum) =
        check_quorum_after_single_voter_loss(
            target_node_id,
            &applied_configs_parse,
            &nodes_by_id,
            nodes_array_missing,
        );
    checks.push(quorum_check);

    // Check 5: No in-flight membership, expansion, rebalance, drain, or handoff operations.
    checks.push(check_member_operations_idle(
        raft,
        data.get("tablets"),
        target_node_id,
        &nodes_by_id,
    ));

    // Check 6: RF=2 dual-replica health, catch-up coverage, active leases, and stalled installs.
    checks.push(check_replica_health_and_catchup(
        data.get("tablets"),
        target_node_id,
        &nodes_by_id,
        &removed_nodes,
    ));

    // Check 7: Surviving storage peer count, slow-disk status, and disk watermarks.
    checks.push(check_surviving_storage_peers(
        raft,
        target_node_id,
        &nodes_by_id,
        nodes_array_missing,
    ));

    // Check 8: Target peer address movability (fixed IP / loopback vs re-pointable hostname).
    checks.push(check_peer_address_movability(
        target_node_id,
        &nodes_by_id,
        &redactor,
    ));

    // Check 9: Endpoint co-location across voters, target, and RF=2 tablet pairs.
    checks.push(check_endpoint_colocation(
        target_node_id,
        &applied_configs_parse,
        data.get("tablets"),
        &nodes_by_id,
        nodes_array_missing,
        &redactor,
    ));

    let verdict = if checks.iter().any(|c| c.status == CheckStatus::Blocked) {
        PreflightVerdict::Blocked
    } else if checks
        .iter()
        .any(|c| c.status == CheckStatus::InsufficientEvidence)
    {
        PreflightVerdict::InsufficientEvidence
    } else {
        PreflightVerdict::StatusChecksPassedManualConfirmRequired
    };

    let target_rec = nodes_by_id.get(&target_node_id);
    let target_peer_addr = target_rec.and_then(|r| {
        r.peer_addr_raw
            .map(|raw| redactor.peer_addr(raw, r.peer_addr_parsed.as_ref()))
    });
    let target_is_active_voter = single_voters.as_ref().map(|v| v.contains(&target_node_id));
    let target_is_raft_leader = raft_leader.map(|l| l == target_node_id);
    let membership_log_id = match membership_log_id_parse {
        FieldParse::Present(s) => Some(s),
        _ => None,
    };

    let manual_confirmations = build_manual_confirmations(
        target_node_id,
        target_is_raft_leader,
        target_peer_addr.as_deref(),
        single_voters.as_ref(),
    );

    Ok(MovePreflightReport {
        redacted: redact,
        source: redactor.source(source),
        cluster: redactor.cluster(raw_cluster),
        target_node_id,
        verdict,
        observed: ObservedSummary {
            mode,
            replication_factor,
            raft_leader,
            raft_term,
            membership_log_id,
            applied_voter_configs: applied_voter_configs_val,
            target_is_active_voter,
            target_is_raft_leader,
            target_peer_addr,
            target_primary_tablets: target_rec.and_then(|r| r.primary_tablets),
            target_secondary_tablets: target_rec.and_then(|r| r.secondary_tablets),
            remaining_healthy_voters,
            required_quorum,
        },
        checks,
        manual_confirmations,
    })
}

fn check_cluster_mode_and_rf(mode: Option<&str>, rf: Option<u64>) -> CheckItem {
    let mut blockers = Vec::new();
    let mut missing = Vec::new();
    match mode {
        Some("product") => {}
        Some(other) => blockers.push(format!(
            "cluster mode is {other:?}; single-host voter moves require multi-process \"product\" mode"
        )),
        None => missing.push("data.mode is missing"),
    }
    match rf {
        Some(r) if r >= 2 => {}
        Some(r) => blockers.push(format!(
            "replication_factor is {r}; moving a node without data loss requires RF >= 2"
        )),
        None => missing.push("data.replication_factor is missing"),
    }
    if !blockers.is_empty() {
        return CheckItem {
            id: "cluster_mode_and_rf",
            status: CheckStatus::Blocked,
            summary: "cluster mode or replication factor does not support host moves".to_owned(),
            detail: blockers.join("; "),
        };
    }
    if !missing.is_empty() {
        return CheckItem {
            id: "cluster_mode_and_rf",
            status: CheckStatus::InsufficientEvidence,
            summary: "missing mode or replication_factor in status".to_owned(),
            detail: missing.join("; "),
        };
    }
    CheckItem {
        id: "cluster_mode_and_rf",
        status: CheckStatus::Passed,
        summary: format!("product mode with RF={}", rf.unwrap_or(2)),
        detail: format!(
            "cluster reports mode=\"product\" and replication_factor={}",
            rf.unwrap_or(2)
        ),
    }
}

fn check_cluster_health_and_poison(
    data: &Value,
    target_node_id: u64,
    nodes_by_id: &BTreeMap<u64, NodeRecord<'_>>,
    nodes_array_missing: bool,
    duplicate_node_ids: &BTreeSet<u64>,
    node_missing_id_count: usize,
) -> CheckItem {
    let mut blockers = Vec::new();
    let mut missing = Vec::new();

    if let Some(self_obj) = data.get("self").filter(|v| v.is_object()) {
        match self_obj.get("healthy").and_then(Value::as_bool) {
            Some(true) => {}
            Some(false) => blockers.push("status endpoint reports self.healthy=false".to_owned()),
            None => missing.push("data.self.healthy is missing".to_owned()),
        }
        match self_obj.get("storage_poisoned").and_then(Value::as_bool) {
            Some(false) => {}
            Some(true) => {
                blockers.push("status endpoint reports self.storage_poisoned=true".to_owned())
            }
            None => missing.push("data.self.storage_poisoned is missing".to_owned()),
        }
    } else {
        missing.push("data.self object is missing".to_owned());
    }

    if nodes_array_missing || nodes_by_id.is_empty() {
        missing.push("data.nodes array is missing or empty".to_owned());
    }
    if !duplicate_node_ids.is_empty() {
        blockers.push(format!(
            "contradictory status: duplicate node_id entries in data.nodes: {}",
            format_u64_set(duplicate_node_ids)
        ));
    }
    if node_missing_id_count > 0 {
        missing.push(format!(
            "{node_missing_id_count} entry(ies) in data.nodes lack a valid node_id"
        ));
    }

    let mut poisoned_nodes = Vec::new();
    let mut unhealthy_nodes = Vec::new();
    let mut maint_failed_nodes = Vec::new();
    let mut incomplete_nodes = Vec::new();
    for (&nid, rec) in nodes_by_id {
        if rec.poisoned == Some(true) {
            poisoned_nodes.push(nid);
        }
        if rec.reachable == Some(false) || rec.healthy == Some(false) {
            unhealthy_nodes.push(nid);
        }
        if rec.maintenance_failed == Some(true) {
            maint_failed_nodes.push(nid);
        }
        if rec.poisoned.is_none() || rec.reachable.is_none() || rec.healthy.is_none() {
            incomplete_nodes.push(nid);
        }
    }
    if !poisoned_nodes.is_empty() {
        blockers.push(format!(
            "fail-stop poisoned storage reported on nodes {}",
            format_u64_list(&poisoned_nodes)
        ));
    }
    if !unhealthy_nodes.is_empty() {
        blockers.push(format!(
            "unhealthy or unreachable nodes reported: {} (target=node-{target_node_id})",
            format_u64_list(&unhealthy_nodes)
        ));
    }
    if !maint_failed_nodes.is_empty() {
        blockers.push(format!(
            "storage maintenance failure reported on nodes {}",
            format_u64_list(&maint_failed_nodes)
        ));
    }
    if !incomplete_nodes.is_empty() {
        missing.push(format!(
            "nodes {} are missing reachable/healthy/poisoned booleans",
            format_u64_list(&incomplete_nodes)
        ));
    }

    if !blockers.is_empty() {
        return CheckItem {
            id: "cluster_health_and_poison",
            status: CheckStatus::Blocked,
            summary: "unhealthy, unreachable, or fail-stop poisoned node detected".to_owned(),
            detail: blockers.join("; "),
        };
    }
    if !missing.is_empty() {
        return CheckItem {
            id: "cluster_health_and_poison",
            status: CheckStatus::InsufficientEvidence,
            summary: "incomplete node or observer health telemetry".to_owned(),
            detail: missing.join("; "),
        };
    }
    CheckItem {
        id: "cluster_health_and_poison",
        status: CheckStatus::Passed,
        summary: format!(
            "observer and all {} reported storage nodes are healthy and unpoisoned",
            nodes_by_id.len()
        ),
        detail: "self.healthy=true, self.storage_poisoned=false, and every reported node is reachable, healthy, and unpoisoned".to_owned(),
    }
}

#[allow(clippy::too_many_arguments)]
fn check_voter_membership_and_joint_consensus(
    raft: Option<&Value>,
    target_node_id: u64,
    applied_configs_parse: &FieldParse<Vec<Vec<u64>>>,
    membership_log_id_parse: &FieldParse<String>,
    raft_leader_field: Option<&Value>,
    removed_nodes: &BTreeSet<u64>,
    storage_nodes_opt: Option<&BTreeSet<u64>>,
    nodes_by_id: &BTreeMap<u64, NodeRecord<'_>>,
) -> CheckItem {
    let mut blockers = Vec::new();
    let mut missing = Vec::new();

    if raft.is_none() {
        return CheckItem {
            id: "voter_membership_and_joint_consensus",
            status: CheckStatus::InsufficientEvidence,
            summary: "missing data.raft section in status".to_owned(),
            detail: "cannot inspect applied_voter_configs, leader, or membership_log_id".to_owned(),
        };
    }
    let raft = raft.unwrap();

    if removed_nodes.contains(&target_node_id) {
        blockers.push(format!(
            "node-{target_node_id} is tombstoned in raft.removed_nodes"
        ));
    }
    if let Some(storage_nodes) = storage_nodes_opt {
        for &id in removed_nodes {
            if storage_nodes.contains(&id) {
                blockers.push(format!(
                    "contradictory catalog state: node-{id} appears in both storage_nodes and removed_nodes"
                ));
            }
        }
        if !storage_nodes.is_empty() && !storage_nodes.contains(&target_node_id) {
            blockers.push(format!(
                "node-{target_node_id} is not in active raft.storage_nodes {}",
                format_u64_set(storage_nodes)
            ));
        }
    }

    let leader_id = match raft_leader_field {
        None => {
            missing.push("raft.leader is absent from status".to_owned());
            None
        }
        Some(v) if v.is_null() => {
            blockers.push("no current Raft leader (raft.leader=null)".to_owned());
            None
        }
        Some(v) => match v.as_u64().filter(|&id| id >= 1) {
            Some(id) => Some(id),
            None => {
                blockers.push("raft.leader is not a valid node ID".to_owned());
                None
            }
        },
    };

    let mem_token = match membership_log_id_parse {
        FieldParse::Present(tok) => Some(tok.as_str()),
        FieldParse::MissingOrNull(reason) => {
            missing.push(reason.clone());
            None
        }
        FieldParse::Invalid(reason) => {
            blockers.push(reason.clone());
            None
        }
    };

    let single_voters: Option<BTreeSet<u64>> = match applied_configs_parse {
        FieldParse::Present(cfgs) => {
            if cfgs.len() > 1 {
                blockers.push(format!(
                    "Raft joint consensus is active (applied_voter_configs={cfgs:?}); wait for membership change to finalize before moving any host"
                ));
                None
            } else if cfgs.is_empty() || cfgs[0].is_empty() {
                blockers.push("raft.applied_voter_configs is empty".to_owned());
                None
            } else {
                let voter_set: BTreeSet<u64> = cfgs[0].iter().copied().collect();
                if let Some(members_val) = raft.get("members") {
                    match parse_u64_array(members_val, "raft.members") {
                        Ok(members) => {
                            let member_set: BTreeSet<u64> = members.into_iter().collect();
                            if member_set != voter_set {
                                blockers.push(format!(
                                    "raft.members {} disagrees with raft.applied_voter_configs {}",
                                    format_u64_set(&member_set),
                                    format_u64_set(&voter_set)
                                ));
                            }
                        }
                        Err(e) => blockers.push(e),
                    }
                }
                if !voter_set.contains(&target_node_id) {
                    let is_learner = raft
                        .get("learners")
                        .and_then(|v| parse_u64_array(v, "raft.learners").ok())
                        .is_some_and(|learners| learners.contains(&target_node_id));
                    if is_learner {
                        blockers.push(format!(
                            "node-{target_node_id} is a non-voting Raft learner, not in active voters {} (this preflight targets active Raft voters)",
                            format_u64_set(&voter_set)
                        ));
                    } else {
                        blockers.push(format!(
                            "node-{target_node_id} is not in active Raft voters {}",
                            format_u64_set(&voter_set)
                        ));
                    }
                }
                if let Some(l) = leader_id {
                    if !voter_set.contains(&l) {
                        blockers.push(format!(
                            "current Raft leader node-{l} is outside active voter set {}; leadership handoff has not completed",
                            format_u64_set(&voter_set)
                        ));
                    }
                }
                Some(voter_set)
            }
        }
        FieldParse::MissingOrNull(reason) => {
            missing.push(reason.clone());
            None
        }
        FieldParse::Invalid(reason) => {
            blockers.push(reason.clone());
            None
        }
    };

    if !nodes_by_id.is_empty() && !nodes_by_id.contains_key(&target_node_id) {
        blockers.push(format!(
            "target node-{target_node_id} is missing from data.nodes"
        ));
    }

    if !blockers.is_empty() {
        return CheckItem {
            id: "voter_membership_and_joint_consensus",
            status: CheckStatus::Blocked,
            summary: "voter membership or joint-consensus guard failed".to_owned(),
            detail: blockers.join("; "),
        };
    }
    if !missing.is_empty() {
        return CheckItem {
            id: "voter_membership_and_joint_consensus",
            status: CheckStatus::InsufficientEvidence,
            summary: "cannot verify applied voter configuration or membership generation"
                .to_owned(),
            detail: missing.join("; "),
        };
    }

    let voter_set = single_voters.unwrap();
    let leader_note = match leader_id {
        Some(l) if l == target_node_id => format!(
            "target node-{target_node_id} currently leads Raft (stopping it will trigger leadership handoff)"
        ),
        Some(l) => format!("current Raft leader is node-{l} inside active voter set"),
        None => "leader verified".to_owned(),
    };
    let origin_note = if target_node_id <= 3 {
        "founding voter slot (1..=3); host move is distinct from relocate-voter"
    } else {
        "relocated active voter (> 3); remember founding peers still govern cluster_meta.json majority"
    };
    CheckItem {
        id: "voter_membership_and_joint_consensus",
        status: CheckStatus::Passed,
        summary: format!(
            "single applied voter config {} includes node-{target_node_id}",
            format_u64_set(&voter_set)
        ),
        detail: format!(
            "membership_log_id={}, {leader_note}; {origin_note}",
            mem_token.unwrap_or("-")
        ),
    }
}

fn check_quorum_after_single_voter_loss(
    target_node_id: u64,
    applied_configs_parse: &FieldParse<Vec<Vec<u64>>>,
    nodes_by_id: &BTreeMap<u64, NodeRecord<'_>>,
    nodes_array_missing: bool,
) -> (CheckItem, Option<Vec<u64>>, Option<usize>) {
    let configs = match applied_configs_parse {
        FieldParse::Present(cfgs) if !cfgs.is_empty() => cfgs,
        FieldParse::Present(_) => {
            return (
                CheckItem {
                    id: "quorum_after_single_voter_loss",
                    status: CheckStatus::Blocked,
                    summary: "empty applied voter configuration cannot sustain Raft majority"
                        .to_owned(),
                    detail: "raft.applied_voter_configs is empty".to_owned(),
                },
                None,
                None,
            );
        }
        FieldParse::MissingOrNull(reason) => {
            return (
                CheckItem {
                    id: "quorum_after_single_voter_loss",
                    status: CheckStatus::InsufficientEvidence,
                    summary: "cannot compute post-loss Raft majority without applied voter set"
                        .to_owned(),
                    detail: reason.clone(),
                },
                None,
                None,
            );
        }
        FieldParse::Invalid(reason) => {
            return (
                CheckItem {
                    id: "quorum_after_single_voter_loss",
                    status: CheckStatus::Blocked,
                    summary: "malformed applied voter configuration".to_owned(),
                    detail: reason.clone(),
                },
                None,
                None,
            );
        }
    };

    if configs.len() > 1 {
        return (
            CheckItem {
                id: "quorum_after_single_voter_loss",
                status: CheckStatus::Blocked,
                summary: "joint consensus requires majority in every voter config simultaneously"
                    .to_owned(),
                detail: format!(
                    "applied_voter_configs={configs:?}; finalize joint consensus before taking node-{target_node_id} offline"
                ),
            },
            None,
            None,
        );
    }

    let voters = &configs[0];
    let total_voters = voters.len();
    let quorum = total_voters / 2 + 1;

    if total_voters < 3 {
        return (
            CheckItem {
                id: "quorum_after_single_voter_loss",
                status: CheckStatus::Blocked,
                summary: format!(
                    "{total_voters}-voter cluster loses Raft majority if one voter stops"
                ),
                detail: format!(
                    "applied voters {} (size={total_voters}, strict majority={quorum}); taking node-{target_node_id} offline leaves {} voter(s)",
                    format_u64_list(voters),
                    total_voters.saturating_sub(1)
                ),
            },
            Some(Vec::new()),
            Some(quorum),
        );
    }

    if nodes_array_missing {
        return (
            CheckItem {
                id: "quorum_after_single_voter_loss",
                status: CheckStatus::InsufficientEvidence,
                summary: "missing data.nodes; cannot verify remaining voter health".to_owned(),
                detail: format!(
                    "need >= {quorum} healthy surviving voters from {} excluding node-{target_node_id}",
                    format_u64_list(voters)
                ),
            },
            None,
            Some(quorum),
        );
    }

    let mut remaining_healthy = Vec::new();
    let mut remaining_unhealthy = Vec::new();
    let mut remaining_unknown = Vec::new();
    for &vid in voters {
        if vid == target_node_id {
            continue;
        }
        match nodes_by_id.get(&vid) {
            None => remaining_unknown.push(vid),
            Some(rec) => match (rec.reachable, rec.healthy, rec.poisoned) {
                (Some(true), Some(true), Some(false)) => remaining_healthy.push(vid),
                (Some(false), _, _) | (_, Some(false), _) | (_, _, Some(true)) => {
                    remaining_unhealthy.push(vid)
                }
                _ => remaining_unknown.push(vid),
            },
        }
    }

    // Even if all unknown voters turned out healthy, can quorum still be reached?
    if remaining_healthy.len() + remaining_unknown.len() < quorum {
        return (
            CheckItem {
                id: "quorum_after_single_voter_loss",
                status: CheckStatus::Blocked,
                summary: format!(
                    "stopping node-{target_node_id} loses Raft majority ({} healthy < {quorum})",
                    remaining_healthy.len()
                ),
                detail: format!(
                    "applied voters={}, remaining_healthy={}, remaining_unhealthy={}, remaining_unknown={}; strict majority requires >= {quorum}",
                    format_u64_list(voters),
                    format_u64_list(&remaining_healthy),
                    format_u64_list(&remaining_unhealthy),
                    format_u64_list(&remaining_unknown),
                ),
            },
            Some(remaining_healthy),
            Some(quorum),
        );
    }

    if !remaining_unknown.is_empty() {
        return (
            CheckItem {
                id: "quorum_after_single_voter_loss",
                status: CheckStatus::InsufficientEvidence,
                summary: "cannot confirm health of every surviving voter".to_owned(),
                detail: format!(
                    "surviving voter(s) {} lack complete reachable/healthy/poisoned status in data.nodes",
                    format_u64_list(&remaining_unknown)
                ),
            },
            Some(remaining_healthy),
            Some(quorum),
        );
    }

    let margin = remaining_healthy.len().saturating_sub(quorum);
    let tolerance_note = if margin == 0 {
        "zero additional voter loss tolerated while target is offline".to_owned()
    } else {
        format!("{margin} additional voter fault(s) tolerated while target is offline")
    };
    let extra_unhealthy = if remaining_unhealthy.is_empty() {
        String::new()
    } else {
        format!(
            "; warning: surviving voter(s) {} already unhealthy",
            format_u64_list(&remaining_unhealthy)
        )
    };
    (
        CheckItem {
            id: "quorum_after_single_voter_loss",
            status: CheckStatus::Passed,
            summary: format!(
                "{}/{total_voters} voters remain healthy without node-{target_node_id} (quorum>={quorum})",
                remaining_healthy.len()
            ),
            detail: format!(
                "remaining healthy voters={}; {tolerance_note}{extra_unhealthy}",
                format_u64_list(&remaining_healthy)
            ),
        },
        Some(remaining_healthy),
        Some(quorum),
    )
}

fn check_member_operations_idle(
    raft: Option<&Value>,
    tablets_val: Option<&Value>,
    target_node_id: u64,
    nodes_by_id: &BTreeMap<u64, NodeRecord<'_>>,
) -> CheckItem {
    let mut blockers = Vec::new();
    let mut missing = Vec::new();

    let Some(raft) = raft else {
        return CheckItem {
            id: "member_operations_idle",
            status: CheckStatus::InsufficientEvidence,
            summary: "missing data.raft section; cannot verify member operations are idle"
                .to_owned(),
            detail: "raft.expansion, pending_handoff, pending_removals, draining_nodes, and blocked_reason are unavailable".to_owned(),
        };
    };

    match raft.get("expansion") {
        None => missing.push("raft.expansion is absent".to_owned()),
        Some(v) if v.is_null() => {}
        Some(v) => {
            let kind = v.get("kind").and_then(Value::as_str).unwrap_or("active");
            let node = v
                .get("node")
                .and_then(Value::as_u64)
                .map_or_else(|| "unknown".to_owned(), |id| format!("node-{id}"));
            blockers.push(format!(
                "placement transition in progress (raft.expansion.kind={kind}, node={node})"
            ));
        }
    }

    match raft.get("pending_handoff") {
        None => missing.push("raft.pending_handoff is absent".to_owned()),
        Some(v) if v.is_null() => missing.push("raft.pending_handoff is null".to_owned()),
        Some(v) => match v.as_bool() {
            Some(false) => {}
            Some(true) => blockers
                .push("Raft leadership handoff is pending (pending_handoff=true)".to_owned()),
            None => blockers.push("raft.pending_handoff is not a boolean".to_owned()),
        },
    }

    match raft.get("pending_removals") {
        None => missing.push("raft.pending_removals is absent".to_owned()),
        Some(v) if v.is_null() => missing.push("raft.pending_removals is null".to_owned()),
        Some(v) => match parse_u64_array(v, "raft.pending_removals") {
            Ok(ids) if ids.is_empty() => {}
            Ok(ids) => blockers.push(format!(
                "tombstoned learner removal(s) still pending in Raft membership: {}",
                format_u64_list(&ids)
            )),
            Err(e) => blockers.push(e),
        },
    }

    match raft.get("blocked_reason") {
        None => missing.push("raft.blocked_reason is absent".to_owned()),
        Some(v) if v.is_null() => {}
        Some(v) => {
            let reason = v.as_str().unwrap_or("non-null blocked_reason");
            blockers.push(format!("control plane reports placement blocked: {reason}"));
        }
    }

    let mut draining_set: BTreeSet<u64> = BTreeSet::new();
    match raft.get("draining_nodes") {
        None => missing.push("raft.draining_nodes is absent".to_owned()),
        Some(v) if v.is_null() => missing.push("raft.draining_nodes is null".to_owned()),
        Some(v) => match parse_u64_array(v, "raft.draining_nodes") {
            Ok(ids) => draining_set.extend(ids),
            Err(e) => blockers.push(e),
        },
    }
    for (&nid, rec) in nodes_by_id {
        if rec.draining == Some(true) {
            draining_set.insert(nid);
        }
    }

    let other_draining: Vec<u64> = draining_set
        .iter()
        .copied()
        .filter(|&id| id != target_node_id)
        .collect();
    if !other_draining.is_empty() {
        blockers.push(format!(
            "other node(s) are currently draining: {}",
            format_u64_list(&other_draining)
        ));
    }

    let mut target_drained_note = false;
    if draining_set.contains(&target_node_id) {
        let tablet_refs_target = tablets_val
            .and_then(Value::as_array)
            .is_some_and(|tablets| {
                tablets.iter().any(|t| {
                    t.get("primary_node").and_then(Value::as_u64) == Some(target_node_id)
                        || t.get("secondary_node").and_then(Value::as_u64) == Some(target_node_id)
                })
            });
        match nodes_by_id.get(&target_node_id) {
            Some(rec) => match (rec.primary_tablets, rec.secondary_tablets) {
                (Some(0), Some(0)) if !tablet_refs_target => {
                    target_drained_note = true;
                }
                (Some(p), Some(s)) => {
                    blockers.push(format!(
                        "target node-{target_node_id} is draining but still holds tablets (primary={p}, secondary={s}); wait for drain to complete"
                    ));
                }
                _ if tablet_refs_target => {
                    blockers.push(format!(
                        "target node-{target_node_id} is draining but still referenced in data.tablets"
                    ));
                }
                _ => {
                    missing.push(format!(
                        "target node-{target_node_id} is draining but primary_tablets/secondary_tablets counts are missing"
                    ));
                }
            },
            None => {
                missing.push(format!(
                    "target node-{target_node_id} is draining but missing from data.nodes"
                ));
            }
        }
    }

    if !blockers.is_empty() {
        return CheckItem {
            id: "member_operations_idle",
            status: CheckStatus::Blocked,
            summary: "active membership, drain, handoff, or placement operation detected"
                .to_owned(),
            detail: blockers.join("; "),
        };
    }
    if !missing.is_empty() {
        return CheckItem {
            id: "member_operations_idle",
            status: CheckStatus::InsufficientEvidence,
            summary: "missing membership operation state in status".to_owned(),
            detail: missing.join("; "),
        };
    }

    let detail = if target_drained_note {
        format!(
            "expansion=null, pending_handoff=false, pending_removals=[], blocked_reason=null; target node-{target_node_id} is already fully drained (0 primaries, 0 secondaries) — run `hourwing undrain --node {target_node_id}` after host return if returning it to tablet placement"
        )
    } else {
        "expansion=null, pending_handoff=false, pending_removals=[], draining_nodes=[], blocked_reason=null".to_owned()
    };
    CheckItem {
        id: "member_operations_idle",
        status: CheckStatus::Passed,
        summary: "no in-flight membership, handoff, drain, or rebalance operations".to_owned(),
        detail,
    }
}

fn check_replica_health_and_catchup(
    tablets_val: Option<&Value>,
    target_node_id: u64,
    nodes_by_id: &BTreeMap<u64, NodeRecord<'_>>,
    removed_nodes: &BTreeSet<u64>,
) -> CheckItem {
    let mut blockers = Vec::new();
    let mut missing = Vec::new();

    let stalled_nodes: Vec<String> = nodes_by_id
        .values()
        .filter(|r| r.stalled_installations > 0)
        .map(|r| format!("node-{} ({})", r.node_id, r.stalled_installations))
        .collect();
    if !stalled_nodes.is_empty() {
        blockers.push(format!(
            "stalled replica installations reported on {}",
            stalled_nodes.join(", ")
        ));
    }

    let Some(tablets) = tablets_val.and_then(Value::as_array) else {
        if !blockers.is_empty() {
            return CheckItem {
                id: "replica_health_and_catchup",
                status: CheckStatus::Blocked,
                summary: "stalled replica installations detected and data.tablets missing"
                    .to_owned(),
                detail: blockers.join("; "),
            };
        }
        return CheckItem {
            id: "replica_health_and_catchup",
            status: CheckStatus::InsufficientEvidence,
            summary: "data.tablets array is missing from status".to_owned(),
            detail: "cannot verify RF=2 replica health, catch-up coverage, or primary leases"
                .to_owned(),
        };
    };

    if tablets.is_empty() {
        if !blockers.is_empty() {
            return CheckItem {
                id: "replica_health_and_catchup",
                status: CheckStatus::Blocked,
                summary: "stalled replica installations detected and data.tablets is empty"
                    .to_owned(),
                detail: blockers.join("; "),
            };
        }
        return CheckItem {
            id: "replica_health_and_catchup",
            status: CheckStatus::InsufficientEvidence,
            summary: "data.tablets is empty; cannot verify RF=2 replica catch-up".to_owned(),
            detail: "status returned 0 tablets".to_owned(),
        };
    }

    let mut missing_secondary = Vec::new();
    let mut same_owner = Vec::new();
    let mut unhealthy_replicas = Vec::new();
    let mut uncaught_up = Vec::new();
    let mut backfill_active = Vec::new();
    let mut invalid_leases = Vec::new();
    let mut removed_owner = Vec::new();
    let mut unknown_owner = Vec::new();
    let mut incomplete_tablets = Vec::new();
    let mut target_primaries = 0usize;
    let mut target_secondaries = 0usize;

    for (idx, t) in tablets.iter().enumerate() {
        let tid = t
            .get("tablet_id")
            .and_then(Value::as_u64)
            .unwrap_or((idx + 1) as u64);
        let p_node = t.get("primary_node").and_then(Value::as_u64);
        let p_healthy = t.get("primary_healthy").and_then(Value::as_bool);
        let p_caught = t.get("primary_caught_up").and_then(Value::as_bool);
        let p_lease = t.get("primary_lease_valid").and_then(Value::as_bool);

        let sec_field = t.get("secondary_node");
        let s_node = sec_field.and_then(Value::as_u64);
        let s_healthy = t.get("secondary_healthy").and_then(Value::as_bool);
        let s_caught = t.get("secondary_caught_up").and_then(Value::as_bool);
        let s_backfill = t.get("secondary_backfill_started").and_then(Value::as_bool);

        if p_node == Some(target_node_id) {
            target_primaries += 1;
        }
        if s_node == Some(target_node_id) {
            target_secondaries += 1;
        }

        if sec_field.is_some_and(Value::is_null) {
            missing_secondary.push(tid);
        }
        if let (Some(p), Some(s)) = (p_node, s_node) {
            if p == s {
                same_owner.push(tid);
            }
        }
        for owner in [p_node, s_node].into_iter().flatten() {
            if removed_nodes.contains(&owner) {
                removed_owner.push((tid, owner));
            } else if !nodes_by_id.is_empty() && !nodes_by_id.contains_key(&owner) {
                unknown_owner.push((tid, owner));
            }
        }
        if p_healthy == Some(false) || s_healthy == Some(false) {
            unhealthy_replicas.push(tid);
        }
        if p_caught == Some(false) || s_caught == Some(false) {
            uncaught_up.push(tid);
        }
        if s_backfill == Some(true) {
            backfill_active.push(tid);
        }
        if p_lease == Some(false) {
            invalid_leases.push(tid);
        }
        if p_node.is_none()
            || sec_field.is_none()
            || p_healthy.is_none()
            || p_caught.is_none()
            || p_lease.is_none()
            || (s_node.is_some() && (s_healthy.is_none() || s_caught.is_none()))
        {
            incomplete_tablets.push(tid);
        }
    }

    if !missing_secondary.is_empty() {
        blockers.push(format!(
            "{} tablet(s) lack a secondary replica (degraded RF=1): {}",
            missing_secondary.len(),
            format_u64_list(&missing_secondary)
        ));
    }
    if !same_owner.is_empty() {
        blockers.push(format!(
            "{} tablet(s) place primary and secondary on the same node: {}",
            same_owner.len(),
            format_u64_list(&same_owner)
        ));
    }
    if !removed_owner.is_empty() {
        let items: Vec<String> = removed_owner
            .iter()
            .map(|(tid, nid)| format!("tablet-{tid}->node-{nid}"))
            .collect();
        blockers.push(format!(
            "tablet(s) still reference removed node(s): {}",
            items.join(", ")
        ));
    }
    if !unhealthy_replicas.is_empty() {
        blockers.push(format!(
            "{} tablet(s) have an unhealthy primary or secondary replica: {}",
            unhealthy_replicas.len(),
            format_u64_list(&unhealthy_replicas)
        ));
    }
    if !uncaught_up.is_empty() {
        blockers.push(format!(
            "{} tablet(s) have a replica not caught up: {}",
            uncaught_up.len(),
            format_u64_list(&uncaught_up)
        ));
    }
    if !backfill_active.is_empty() {
        blockers.push(format!(
            "{} tablet(s) have secondary backfill in progress: {}",
            backfill_active.len(),
            format_u64_list(&backfill_active)
        ));
    }
    if !invalid_leases.is_empty() {
        blockers.push(format!(
            "{} tablet(s) lack an active primary read lease: {}",
            invalid_leases.len(),
            format_u64_list(&invalid_leases)
        ));
    }
    if !unknown_owner.is_empty() {
        let items: Vec<String> = unknown_owner
            .iter()
            .map(|(tid, nid)| format!("tablet-{tid}->node-{nid}"))
            .collect();
        missing.push(format!(
            "tablet(s) reference node(s) absent from data.nodes: {}",
            items.join(", ")
        ));
    }
    if !incomplete_tablets.is_empty() {
        missing.push(format!(
            "{} tablet(s) are missing required health/catch-up/lease fields: {}",
            incomplete_tablets.len(),
            format_u64_list(&incomplete_tablets)
        ));
    }

    if !blockers.is_empty() {
        return CheckItem {
            id: "replica_health_and_catchup",
            status: CheckStatus::Blocked,
            summary: "RF=2 dual-replica health, catch-up, or lease check failed".to_owned(),
            detail: blockers.join("; "),
        };
    }
    if !missing.is_empty() {
        return CheckItem {
            id: "replica_health_and_catchup",
            status: CheckStatus::InsufficientEvidence,
            summary: "incomplete tablet replica telemetry".to_owned(),
            detail: missing.join("; "),
        };
    }

    CheckItem {
        id: "replica_health_and_catchup",
        status: CheckStatus::Passed,
        summary: format!(
            "all {} tablets have two healthy caught-up replicas and valid primary leases",
            tablets.len()
        ),
        detail: format!(
            "target node-{target_node_id} currently hosts {target_primaries} primary and {target_secondaries} secondary tablet replica(s); zero stalled installations reported"
        ),
    }
}

fn check_surviving_storage_peers(
    raft: Option<&Value>,
    target_node_id: u64,
    nodes_by_id: &BTreeMap<u64, NodeRecord<'_>>,
    nodes_array_missing: bool,
) -> CheckItem {
    let mut blockers = Vec::new();
    let mut missing = Vec::new();

    if nodes_array_missing || nodes_by_id.is_empty() {
        return CheckItem {
            id: "surviving_storage_peers",
            status: CheckStatus::InsufficientEvidence,
            summary: "data.nodes is missing or empty; cannot verify surviving storage peers"
                .to_owned(),
            detail: "need >= 2 healthy surviving storage nodes for RF=2 headroom".to_owned(),
        };
    }

    let mut healthy_surviving: BTreeSet<u64> = BTreeSet::new();
    let mut unknown_health_surviving: BTreeSet<u64> = BTreeSet::new();
    let mut node_disk_critical: BTreeSet<u64> = BTreeSet::new();
    let mut node_disk_high: BTreeSet<u64> = BTreeSet::new();

    for (&nid, rec) in nodes_by_id {
        if nid == target_node_id {
            continue;
        }
        match (rec.reachable, rec.healthy, rec.poisoned) {
            (Some(true), Some(true), Some(false)) if rec.draining != Some(true) => {
                healthy_surviving.insert(nid);
            }
            (None, _, _) | (_, None, _) | (_, _, None) => {
                unknown_health_surviving.insert(nid);
            }
            _ => {}
        }
        match rec.disk_state {
            Some("critical") => {
                node_disk_critical.insert(nid);
                node_disk_high.insert(nid);
            }
            Some("high") => {
                node_disk_high.insert(nid);
            }
            _ => {}
        }
    }

    if healthy_surviving.len() + unknown_health_surviving.len() < 2 {
        blockers.push(format!(
            "only {} healthy non-draining surviving storage peer(s) {} remain without node-{target_node_id}; RF=2 requires >= 2",
            healthy_surviving.len(),
            format_u64_set(&healthy_surviving)
        ));
    } else if !unknown_health_surviving.is_empty() {
        missing.push(format!(
            "surviving storage peer(s) {} lack complete health booleans",
            format_u64_set(&unknown_health_surviving)
        ));
    }

    let mut slow_suspects = BTreeSet::new();
    let mut disk_critical = node_disk_critical;
    let mut disk_high = node_disk_high;
    let mut disk_unknown = BTreeSet::new();

    if let Some(raft) = raft {
        match raft.get("slow_disk") {
            None => missing.push("raft.slow_disk is absent".to_owned()),
            Some(v) if v.is_null() => missing.push("raft.slow_disk is null".to_owned()),
            Some(sd) => {
                if let Some(arr) = sd.get("suspect_nodes") {
                    match parse_u64_array(arr, "raft.slow_disk.suspect_nodes") {
                        Ok(ids) => slow_suspects.extend(ids),
                        Err(e) => blockers.push(e),
                    }
                } else {
                    missing.push("raft.slow_disk.suspect_nodes is absent".to_owned());
                }
                if let Some(arr) = sd.get("evacuating_nodes") {
                    match parse_u64_array(arr, "raft.slow_disk.evacuating_nodes") {
                        Ok(ids) => slow_suspects.extend(ids),
                        Err(e) => blockers.push(e),
                    }
                } else {
                    missing.push("raft.slow_disk.evacuating_nodes is absent".to_owned());
                }
            }
        }

        match raft.get("disk_watermarks") {
            None => missing.push("raft.disk_watermarks is absent".to_owned()),
            Some(v) if v.is_null() => missing.push("raft.disk_watermarks is null".to_owned()),
            Some(dw) => {
                for (field, dest) in [
                    ("critical_nodes", &mut disk_critical),
                    ("high_nodes", &mut disk_high),
                    ("unknown_nodes", &mut disk_unknown),
                ] {
                    if let Some(arr) = dw.get(field) {
                        match parse_u64_array(arr, &format!("raft.disk_watermarks.{field}")) {
                            Ok(ids) => dest.extend(ids),
                            Err(e) => blockers.push(e),
                        }
                    } else {
                        missing.push(format!("raft.disk_watermarks.{field} is absent"));
                    }
                }
            }
        }
    } else {
        missing.push("data.raft is absent; cannot inspect slow_disk or disk_watermarks".to_owned());
    }

    if !slow_suspects.is_empty() {
        blockers.push(format!(
            "slow-disk suspicion/evacuation active on node(s) {}",
            format_u64_set(&slow_suspects)
        ));
    }

    let surviving_critical: BTreeSet<u64> = disk_critical
        .iter()
        .copied()
        .filter(|&id| id != target_node_id)
        .collect();
    if !surviving_critical.is_empty() {
        blockers.push(format!(
            "surviving storage node(s) {} are at critical disk watermark",
            format_u64_set(&surviving_critical)
        ));
    }

    let eligible_after_high: BTreeSet<u64> = healthy_surviving
        .iter()
        .copied()
        .filter(|id| !disk_high.contains(id) && !disk_critical.contains(id))
        .collect();
    if healthy_surviving.len() >= 2 && eligible_after_high.len() < 2 {
        let high_surviving: BTreeSet<u64> = disk_high
            .iter()
            .copied()
            .filter(|&id| id != target_node_id)
            .collect();
        blockers.push(format!(
            "surviving disk headroom insufficient: {} non-high healthy surviving peer(s) {} (need >= 2; high/critical={})",
            eligible_after_high.len(),
            format_u64_set(&eligible_after_high),
            format_u64_set(&high_surviving)
        ));
    }

    let surviving_unknown_disk: BTreeSet<u64> = disk_unknown
        .iter()
        .copied()
        .filter(|&id| id != target_node_id)
        .collect();
    let eligible_known_disk: BTreeSet<u64> = eligible_after_high
        .iter()
        .copied()
        .filter(|id| !surviving_unknown_disk.contains(id))
        .collect();
    if eligible_after_high.len() >= 2 && eligible_known_disk.len() < 2 {
        missing.push(format!(
            "disk watermark usage unknown/stale for surviving peer(s) {}; fewer than 2 surviving peers have confirmed disk headroom",
            format_u64_set(&surviving_unknown_disk)
        ));
    }

    if !blockers.is_empty() {
        return CheckItem {
            id: "surviving_storage_peers",
            status: CheckStatus::Blocked,
            summary: "surviving storage peer health, slow-disk, or disk headroom check failed"
                .to_owned(),
            detail: blockers.join("; "),
        };
    }
    if !missing.is_empty() {
        return CheckItem {
            id: "surviving_storage_peers",
            status: CheckStatus::InsufficientEvidence,
            summary: "missing slow-disk or disk-watermark telemetry for surviving peers".to_owned(),
            detail: missing.join("; "),
        };
    }

    CheckItem {
        id: "surviving_storage_peers",
        status: CheckStatus::Passed,
        summary: format!(
            "{} healthy surviving storage peers with normal disk and sync status",
            eligible_known_disk.len()
        ),
        detail: format!(
            "eligible surviving peers={}; slow_disk suspects=[], critical/high/unknown surviving disk exclusions=[]",
            format_u64_set(&eligible_known_disk)
        ),
    }
}

fn check_peer_address_movability(
    target_node_id: u64,
    nodes_by_id: &BTreeMap<u64, NodeRecord<'_>>,
    redactor: &Redactor,
) -> CheckItem {
    let Some(rec) = nodes_by_id.get(&target_node_id) else {
        return CheckItem {
            id: "peer_address_movability",
            status: CheckStatus::InsufficientEvidence,
            summary: format!("node-{target_node_id} not present in data.nodes"),
            detail: "cannot inspect target peer_addr".to_owned(),
        };
    };
    let Some(raw) = rec.peer_addr_raw else {
        return CheckItem {
            id: "peer_address_movability",
            status: CheckStatus::InsufficientEvidence,
            summary: format!("node-{target_node_id} is missing peer_addr in status"),
            detail: "cannot determine whether peer_addr is a fixed IP, loopback, or DNS hostname"
                .to_owned(),
        };
    };
    let shown = redactor.peer_addr(raw, rec.peer_addr_parsed.as_ref());
    match &rec.peer_addr_parsed {
        None => CheckItem {
            id: "peer_address_movability",
            status: CheckStatus::InsufficientEvidence,
            summary: format!("node-{target_node_id} has unparseable peer_addr"),
            detail: format!("cannot classify peer_addr {shown:?} as IP:port or RFC-1123 host:port"),
        },
        Some(ParsedPeerAddr::InProcess) => CheckItem {
            id: "peer_address_movability",
            status: CheckStatus::Blocked,
            summary: "in-process peer cannot move across hosts".to_owned(),
            detail: format!("node-{target_node_id} uses peer_addr={shown}"),
        },
        Some(ParsedPeerAddr::LoopbackIp { .. } | ParsedPeerAddr::LoopbackHostname { .. }) => {
            CheckItem {
                id: "peer_address_movability",
                status: CheckStatus::Blocked,
                summary: "loopback peer_addr blocks cross-host migration".to_owned(),
                detail: format!(
                    "node-{target_node_id} uses loopback peer_addr {shown}; loopback endpoints are unreachable from another host"
                ),
            }
        }
        Some(ParsedPeerAddr::UnspecifiedIp { .. }) => CheckItem {
            id: "peer_address_movability",
            status: CheckStatus::Blocked,
            summary: "unspecified peer_addr is not a routable host endpoint".to_owned(),
            detail: format!("node-{target_node_id} reports peer_addr={shown}"),
        },
        Some(ParsedPeerAddr::FixedIp { .. }) => CheckItem {
            id: "peer_address_movability",
            status: CheckStatus::Blocked,
            summary: "fixed literal IP peer_addr blocks host move without IP reuse".to_owned(),
            detail: format!(
                "node-{target_node_id} uses fixed IP peer_addr {shown}; cluster.json peers and on-disk DiskIdentity pin peer addresses immutably (cannot readdress online). Use DNS-named peers or verify an external floating-IP/VIP reassignment procedure before migrating"
            ),
        },
        Some(ParsedPeerAddr::Hostname { .. }) => CheckItem {
            id: "peer_address_movability",
            status: CheckStatus::Passed,
            summary: "non-loopback DNS hostname peer_addr (static format check passed)".to_owned(),
            detail: format!(
                "node-{target_node_id} uses hostname peer_addr {shown}; no DNS lookup was performed — operator must still confirm DNS cutover, TTL, CIDR allowlist, and --peer-listen externally"
            ),
        },
    }
}

fn check_endpoint_colocation(
    target_node_id: u64,
    applied_configs_parse: &FieldParse<Vec<Vec<u64>>>,
    tablets_val: Option<&Value>,
    nodes_by_id: &BTreeMap<u64, NodeRecord<'_>>,
    nodes_array_missing: bool,
    redactor: &Redactor,
) -> CheckItem {
    if nodes_array_missing || nodes_by_id.is_empty() {
        return CheckItem {
            id: "endpoint_colocation",
            status: CheckStatus::InsufficientEvidence,
            summary: "data.nodes is missing or empty; cannot check endpoint co-location".to_owned(),
            detail: "peer_addr values are required to detect shared endpoint hosts".to_owned(),
        };
    }

    let mut blockers = Vec::new();
    let mut missing = Vec::new();

    let mut in_process_nodes = Vec::new();
    let mut unparseable_nodes = Vec::new();
    let mut by_host: BTreeMap<String, (String, Vec<u64>)> = BTreeMap::new();

    for (&nid, rec) in nodes_by_id {
        match &rec.peer_addr_parsed {
            Some(ParsedPeerAddr::InProcess) => in_process_nodes.push(nid),
            Some(parsed) => {
                let key = parsed.canonical_host_key().to_owned();
                let label = redactor.host_label(parsed);
                by_host
                    .entry(key)
                    .or_insert_with(|| (label, Vec::new()))
                    .1
                    .push(nid);
            }
            None => unparseable_nodes.push(nid),
        }
    }

    if !in_process_nodes.is_empty() {
        blockers.push(format!(
            "nodes {} share an in-process single-host runtime",
            format_u64_list(&in_process_nodes)
        ));
    }

    let voter_union: BTreeSet<u64> = match applied_configs_parse {
        FieldParse::Present(cfgs) => cfgs.iter().flatten().copied().collect(),
        _ => BTreeSet::new(),
    };

    for (label, ids) in by_host.values() {
        if ids.len() < 2 {
            continue;
        }
        let colocated_voters: Vec<u64> = ids
            .iter()
            .copied()
            .filter(|id| voter_union.contains(id))
            .collect();
        if colocated_voters.len() >= 2 {
            blockers.push(format!(
                "Raft voters {} share peer_addr host {label}; a single host outage loses multiple votes",
                format_u64_list(&colocated_voters)
            ));
        } else if ids.contains(&target_node_id) {
            let peers: Vec<u64> = ids
                .iter()
                .copied()
                .filter(|&id| id != target_node_id)
                .collect();
            blockers.push(format!(
                "target node-{target_node_id} shares peer_addr host {label} with node(s) {}; stopping this host takes down multiple storage nodes simultaneously",
                format_u64_list(&peers)
            ));
        }
    }

    if let Some(tablets) = tablets_val.and_then(Value::as_array) {
        let mut colocated_tablets = Vec::new();
        for (idx, t) in tablets.iter().enumerate() {
            let tid = t
                .get("tablet_id")
                .and_then(Value::as_u64)
                .unwrap_or((idx + 1) as u64);
            let (Some(p), Some(s)) = (
                t.get("primary_node").and_then(Value::as_u64),
                t.get("secondary_node").and_then(Value::as_u64),
            ) else {
                continue;
            };
            if p == s {
                continue;
            }
            if let (Some(p_host), Some(s_host)) = (
                nodes_by_id
                    .get(&p)
                    .and_then(|r| r.peer_addr_parsed.as_ref())
                    .map(ParsedPeerAddr::canonical_host_key),
                nodes_by_id
                    .get(&s)
                    .and_then(|r| r.peer_addr_parsed.as_ref())
                    .map(ParsedPeerAddr::canonical_host_key),
            ) {
                if p_host == s_host {
                    colocated_tablets.push(tid);
                }
            }
        }
        if !colocated_tablets.is_empty() {
            blockers.push(format!(
                "{} tablet(s) place both RF=2 replicas on the same peer_addr host: {}",
                colocated_tablets.len(),
                format_u64_list(&colocated_tablets)
            ));
        }
    }

    if !unparseable_nodes.is_empty() {
        missing.push(format!(
            "node(s) {} have missing or unparseable peer_addr; cannot prove endpoints are distinct",
            format_u64_list(&unparseable_nodes)
        ));
    }
    let missing_voter_nodes: Vec<u64> = voter_union
        .iter()
        .copied()
        .filter(|id| !nodes_by_id.contains_key(id))
        .collect();
    if !missing_voter_nodes.is_empty() {
        missing.push(format!(
            "active voter(s) {} are absent from data.nodes; cannot verify endpoint separation",
            format_u64_list(&missing_voter_nodes)
        ));
    }

    if !blockers.is_empty() {
        return CheckItem {
            id: "endpoint_colocation",
            status: CheckStatus::Blocked,
            summary: "co-located peer_addr host detected across voters or RF=2 replicas".to_owned(),
            detail: blockers.join("; "),
        };
    }
    if !missing.is_empty() {
        return CheckItem {
            id: "endpoint_colocation",
            status: CheckStatus::InsufficientEvidence,
            summary: "cannot verify endpoint host separation for every node".to_owned(),
            detail: missing.join("; "),
        };
    }

    CheckItem {
        id: "endpoint_colocation",
        status: CheckStatus::Passed,
        summary: format!(
            "no duplicate peer_addr host strings across {} reported nodes",
            nodes_by_id.len()
        ),
        detail: "distinct peer_addr host strings do NOT prove physical host or failure-domain separation (confirm DNS targets and physical hosts externally)".to_owned(),
    }
}

fn build_manual_confirmations(
    target_node_id: u64,
    target_is_raft_leader: Option<bool>,
    target_peer_addr: Option<&str>,
    single_voters: Option<&BTreeSet<u64>>,
) -> Vec<ManualConfirmationItem> {
    let endpoint_hint = target_peer_addr
        .map(|addr| format!(" (observed peer_addr={addr})"))
        .unwrap_or_default();
    let leader_hint = match target_is_raft_leader {
        Some(true) => format!(
            " Target node-{target_node_id} is currently the Raft leader: use a graceful stop and verify leadership transfers cleanly before moving disk/identity."
        ),
        _ => String::new(),
    };
    let voter_hint = match single_voters {
        Some(v) => format!(" Current observed voter set: {}.", format_u64_set(v)),
        None => String::new(),
    };

    vec![
        ManualConfirmationItem {
            id: "external_isolation_and_fencing",
            summary: format!(
                "Confirm external stop and fencing of source host for node-{target_node_id}"
            ),
            detail: format!(
                "/api/v1/status/cluster cannot prove the old process has exited or been fenced (volume detached, network/TLS isolated) so two processes with identity node-{target_node_id} never run concurrently.{leader_hint}"
            ),
        },
        ManualConfirmationItem {
            id: "auto_restart_disabled",
            summary: format!(
                "Confirm auto-restart is disabled on the source host for node-{target_node_id}"
            ),
            detail: "Status cannot inspect systemd, Kubernetes, supervisor, or cron policies. Disable automatic restart on the source host before stopping the process so it cannot respawn during or after cutover.".to_owned(),
        },
        ManualConfirmationItem {
            id: "endpoint_drift_dns_and_peer_listen",
            summary: "Confirm DNS/VIP endpoint cutover, TTL, CIDR allowlist, and --peer-listen"
                .to_owned(),
            detail: format!(
                "Preflight performs no DNS lookups or external network probes{endpoint_hint}. Verify externally that peers and gateways will resolve the target endpoint to the new host's allowed private IP without stale IP pinning, and pass --peer-listen on the new host if DNS may briefly return the old IP."
            ),
        },
        ManualConfirmationItem {
            id: "physical_host_and_failure_domain_separation",
            summary: "Confirm distinct physical hosts and failure domains for all voters and target"
                .to_owned(),
            detail: "Status reports only peer_addr strings and generic CPU/RAM specs, not physical host IDs, hypervisors, racks, or DNS A/AAAA targets. Confirm surviving voters and the replacement host sit on independent physical failure domains.".to_owned(),
        },
        ManualConfirmationItem {
            id: "founding_move_vs_voter_relocation_boundary",
            summary: "Confirm one-by-one host move procedure (do not conflate with relocate-voter)"
                .to_owned(),
            detail: format!(
                "Moving a founding voter host is NOT equivalent to `hourwing relocate-voter` (which swaps a Raft vote to an enrolled learner and does not migrate a founding peer's disk/identity or remove the fixed founding `peers` / cluster_meta.json majority requirement). Transfer the full node-{target_node_id} data directory, mTLS identity, and unchanged cluster.json, start WITHOUT --tablet-bootstrap, verify target disk/RAM headroom, and move strictly one voter host at a time.{voter_hint}"
            ),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn healthy_dns_status() -> Value {
        json!({
            "status": "success",
            "data": {
                "cluster": "prod-east",
                "mode": "product",
                "replication_factor": 2,
                "durability": "two replicas: a write is acknowledged after fdatasync on two storage nodes",
                "allocator": "jemalloc",
                "self": {
                    "node_id": 2,
                    "role": "all",
                    "pid": 1002,
                    "uptime_seconds": 3600,
                    "rss_bytes": 536870912u64,
                    "host": {"vcpus": 8, "memory_total_bytes": 34359738368u64, "arch": "x86_64"},
                    "healthy": true,
                    "storage_poisoned": false
                },
                "raft": {
                    "leader": 2,
                    "term": 7,
                    "catalog_version": 19,
                    "cluster_version": 1,
                    "members": [1, 2, 3],
                    "learners": [],
                    "storage_nodes": [1, 2, 3],
                    "draining_nodes": [],
                    "removed_nodes": [],
                    "expansion": null,
                    "slow_disk": {
                        "suspect_nodes": [],
                        "evacuating_nodes": [],
                        "migrations_triggered": 0
                    },
                    "disk_watermarks": {
                        "high_percent": 80,
                        "critical_percent": 90,
                        "high_nodes": [],
                        "critical_nodes": [],
                        "unknown_nodes": [],
                        "evacuations_triggered": 0
                    },
                    "blocked_reason": null,
                    "applied_voter_configs": [[1, 2, 3]],
                    "membership_log_id": {"leader_id": {"term": 7, "node_id": 2}, "index": 42},
                    "pending_removals": [],
                    "pending_handoff": false
                },
                "nodes": [
                    {
                        "node_id": 1,
                        "peer_addr": "hw-voter-1.internal:9301",
                        "role": "all",
                        "reachable": true,
                        "healthy": true,
                        "draining": false,
                        "is_raft_leader": false,
                        "poisoned": false,
                        "disk": {"total_bytes": 1000, "available_bytes": 700, "used_percent": 30.0, "state": "ok"},
                        "primary_tablets": 2,
                        "secondary_tablets": 2,
                        "maintenance": {"failed": false},
                        "repair": {"stalled_installations": []}
                    },
                    {
                        "node_id": 2,
                        "peer_addr": "hw-voter-2.internal:9301",
                        "role": "all",
                        "reachable": true,
                        "healthy": true,
                        "draining": false,
                        "is_raft_leader": true,
                        "poisoned": false,
                        "disk": {"total_bytes": 1000, "available_bytes": 700, "used_percent": 30.0, "state": "ok"},
                        "primary_tablets": 2,
                        "secondary_tablets": 2,
                        "maintenance": {"failed": false},
                        "repair": {"stalled_installations": []}
                    },
                    {
                        "node_id": 3,
                        "peer_addr": "hw-voter-3.internal:9301",
                        "role": "all",
                        "reachable": true,
                        "healthy": true,
                        "draining": false,
                        "is_raft_leader": false,
                        "poisoned": false,
                        "disk": {"total_bytes": 1000, "available_bytes": 700, "used_percent": 30.0, "state": "ok"},
                        "primary_tablets": 2,
                        "secondary_tablets": 2,
                        "maintenance": {"failed": false},
                        "repair": {"stalled_installations": []}
                    }
                ],
                "tablets": [
                    {
                        "scope_group": 0,
                        "tablet_id": 1,
                        "primary_node": 1,
                        "primary_healthy": true,
                        "primary_caught_up": true,
                        "primary_lease_valid": true,
                        "primary_committed_seq": 100,
                        "secondary_node": 2,
                        "secondary_healthy": true,
                        "secondary_caught_up": true,
                        "secondary_backfill_started": false,
                        "secondary_committed_seq": 100
                    },
                    {
                        "scope_group": 0,
                        "tablet_id": 2,
                        "primary_node": 2,
                        "primary_healthy": true,
                        "primary_caught_up": true,
                        "primary_lease_valid": true,
                        "primary_committed_seq": 100,
                        "secondary_node": 3,
                        "secondary_healthy": true,
                        "secondary_caught_up": true,
                        "secondary_backfill_started": false,
                        "secondary_committed_seq": 100
                    },
                    {
                        "scope_group": 0,
                        "tablet_id": 3,
                        "primary_node": 3,
                        "primary_healthy": true,
                        "primary_caught_up": true,
                        "primary_lease_valid": true,
                        "primary_committed_seq": 100,
                        "secondary_node": 1,
                        "secondary_healthy": true,
                        "secondary_caught_up": true,
                        "secondary_backfill_started": false,
                        "secondary_committed_seq": 100
                    }
                ]
            }
        })
    }

    fn check_status(report: &MovePreflightReport, id: &str) -> CheckStatus {
        report
            .checks
            .iter()
            .find(|c| c.id == id)
            .unwrap_or_else(|| panic!("missing check {id}"))
            .status
    }

    #[test]
    fn healthy_dns_cluster_passes_status_checks_but_still_requires_manual_confirmations() {
        let doc = healthy_dns_status();
        let report = evaluate_move_preflight(
            &doc,
            1,
            "http://127.0.0.1:9201/api/v1/status/cluster",
            false,
        )
        .unwrap();
        assert_eq!(
            report.verdict,
            PreflightVerdict::StatusChecksPassedManualConfirmRequired
        );
        assert!(report.exit_result().is_ok());
        assert!(report
            .checks
            .iter()
            .all(|c| c.status == CheckStatus::Passed));
        assert_eq!(report.manual_confirmations.len(), 5);
        let j = report.to_json();
        assert_eq!(j["unconditional_go"], json!(false));
        assert_eq!(j["manual_confirmation_required"], json!(true));
        assert_eq!(j["read_only"], json!(true));
        let human = report.format_human();
        assert!(human.contains("NOT UNCONDITIONAL GO"));
        assert!(human.contains("external_isolation_and_fencing"));
        assert!(human.contains("auto_restart_disabled"));
        assert!(human.contains("endpoint_drift_dns_and_peer_listen"));
    }

    #[test]
    fn fixed_ip_and_colocation_are_reported_as_blockers_and_redacted_cleanly() {
        let mut doc = healthy_dns_status();
        doc["data"]["nodes"][0]["peer_addr"] = json!("10.20.30.1:9301");
        doc["data"]["nodes"][1]["peer_addr"] = json!("[::ffff:10.20.30.1]:9302");
        doc["data"]["nodes"][2]["peer_addr"] = json!("10.20.30.3:9301");

        let report = evaluate_move_preflight(
            &doc,
            1,
            "http://10.20.30.99:9201/api/v1/status/cluster",
            true,
        )
        .unwrap();
        assert_eq!(report.verdict, PreflightVerdict::Blocked);
        assert!(report.exit_result().is_err());
        assert_eq!(
            check_status(&report, "peer_address_movability"),
            CheckStatus::Blocked
        );
        assert_eq!(
            check_status(&report, "endpoint_colocation"),
            CheckStatus::Blocked
        );

        let rendered_json = serde_json::to_string(&report.to_json()).unwrap();
        let rendered_human = report.format_human();
        for leaked in ["10.20.30.1", "10.20.30.3", "10.20.30.99", "prod-east"] {
            assert!(
                !rendered_json.contains(leaked),
                "JSON leaked {leaked}: {rendered_json}"
            );
            assert!(
                !rendered_human.contains(leaked),
                "human output leaked {leaked}: {rendered_human}"
            );
        }
        assert!(rendered_json.contains("<redacted-ip-1>"));
    }

    #[test]
    fn missing_applied_voter_configs_and_disk_watermarks_yield_insufficient_evidence() {
        let mut doc = healthy_dns_status();
        doc["data"]["raft"]["applied_voter_configs"] = Value::Null;
        doc["data"]["raft"]["disk_watermarks"] = Value::Null;

        let report = evaluate_move_preflight(&doc, 1, "file://snapshot.json", false).unwrap();
        assert_eq!(report.verdict, PreflightVerdict::InsufficientEvidence);
        assert!(report.exit_result().is_err());
        assert_eq!(
            check_status(&report, "voter_membership_and_joint_consensus"),
            CheckStatus::InsufficientEvidence
        );
        assert_eq!(
            check_status(&report, "quorum_after_single_voter_loss"),
            CheckStatus::InsufficientEvidence
        );
        assert_eq!(
            check_status(&report, "surviving_storage_peers"),
            CheckStatus::InsufficientEvidence
        );
    }

    #[test]
    fn peer_addr_parser_handles_ips_v4_mapped_loopback_and_hostnames() {
        assert_eq!(
            ParsedPeerAddr::parse("127.0.0.1:9301").unwrap(),
            ParsedPeerAddr::LoopbackIp {
                host: "127.0.0.1".into(),
                port: 9301
            }
        );
        assert_eq!(
            ParsedPeerAddr::parse("[::ffff:10.0.0.5]:9302").unwrap(),
            ParsedPeerAddr::FixedIp {
                host: "10.0.0.5".into(),
                port: 9302
            }
        );
        assert_eq!(
            ParsedPeerAddr::parse("Node-1.Cluster.Internal.:9301").unwrap(),
            ParsedPeerAddr::Hostname {
                host: "node-1.cluster.internal".into(),
                port: 9301
            }
        );
        assert!(matches!(
            ParsedPeerAddr::parse("localhost:9301").unwrap(),
            ParsedPeerAddr::LoopbackHostname { .. }
        ));
        assert!(ParsedPeerAddr::parse("not-a-valid-addr").is_err());
        assert!(ParsedPeerAddr::parse("10.0.0.1:0").is_err());
    }
}
