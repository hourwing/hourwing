// SPDX-License-Identifier: Apache-2.0
//! On-demand evidence for stopping one node. Never part of regular cluster status.

use crate::control_plane::CpLogId;
use crate::product::{genesis_voters, MAX_STORAGE_NODES};
use crate::runtime::{ClusterHttpError, ClusterRuntime};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

type Nodes = BTreeSet<u64>;
type Replies = BTreeMap<u64, Option<Value>>;
type Gaps = BTreeSet<&'static str>;

impl ClusterRuntime {
    /// Collect one blocking, read-only round of product STATUS for a hypothetical
    /// stop of `target`. The target is still sampled. No node operation is issued.
    ///
    /// The local window bounds independent observations, including the local
    /// storage sample (observer is null on a gateway). STATUS has no per-peer
    /// capture times, log tail, or read barrier. Even identical full log IDs do
    /// not establish catch-up, an atomic snapshot, or a linearizable read.
    ///
    /// `after_stop` counts identified STATUS replies only. Applied voter counts
    /// require a common membership generation among respondents. In joint
    /// consensus each configuration would independently need its majority.
    /// The metadata denominator always includes every founding peer. Neither
    /// count proves that an operation can succeed or authorizes a host move.
    /// A zero `status_shortfall` only covers the number of STATUS responses.
    pub fn move_evidence_json(&self, target: u64) -> Result<Value, ClusterHttpError> {
        let product = self.product()?;
        let rpc = &product.rpc;
        let founders = rpc.peers.keys().copied().collect();
        let started = Instant::now();
        let started_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|d| d.as_millis());
        let directory_before = rpc.addresses().into_keys().collect();
        let replies = self.collect_product_peer_statuses(product);
        let directory_after = rpc.addresses().into_keys().collect();
        let window = Window {
            observer: self.node_role.has_storage().then_some(rpc.id),
            started_unix_ms,
            elapsed_us: started.elapsed().as_micros(),
            directory_before,
            directory_after,
        };
        Ok(report(target, &founders, &window, &replies))
    }
}

#[derive(Default, Serialize)]
struct Window {
    observer: Option<u64>,
    started_unix_ms: Option<u128>,
    elapsed_us: u128,
    directory_before: Nodes,
    directory_after: Nodes,
}

#[derive(Default, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    #[default]
    NotSampled,
    NoReply,
    MissingIdentity,
    IdentityMismatch,
    Observed,
}

// Allow-list scalar fields. Never forward a peer's JSON, even on decode errors.
#[derive(Default, Serialize)]
struct Sample {
    node: u64,
    status: Status,
    poisoned: Option<bool>,
    identity_paused: Option<bool>,
    leader: Option<u64>,
    term: Option<u64>,
    committed: Option<CpLogId>,
    applied: Option<CpLogId>,
    membership_log_id: Option<CpLogId>,
    applied_voter_configs: Option<Vec<Nodes>>,
    pending_handoff: Option<bool>,
}

fn node_id(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .filter(|id| (1..=MAX_STORAGE_NODES as u64).contains(id))
}

fn log_id(value: &Value) -> Option<CpLogId> {
    if !value["leader_id"]["term"].is_u64()
        || !value["leader_id"]["node_id"].is_u64()
        || !value["index"].is_u64()
    {
        return None;
    }
    CpLogId::deserialize(value).ok()
}

fn voter_configs(value: &Value, voter_count: usize) -> Option<Vec<Nodes>> {
    // Product relocation replaces one voter at a time. Truncated sets and
    // duplicates could silently lower the required majority.
    let configs = value.as_array()?;
    if !(1..=2).contains(&configs.len()) {
        return None;
    }
    configs
        .iter()
        .map(|config| {
            let ids = config.as_array()?;
            if ids.len() != voter_count {
                return None;
            }
            let voters: Nodes = ids.iter().map(node_id).collect::<Option<_>>()?;
            (voters.len() == ids.len()).then_some(voters)
        })
        .collect()
}

fn sample(node: u64, replies: &Replies, voter_count: usize) -> Sample {
    let missing = |status| Sample {
        node,
        status,
        ..Sample::default()
    };
    let Some(reply) = replies.get(&node) else {
        return missing(Status::NotSampled);
    };
    let Some(reply) = reply else {
        return missing(Status::NoReply);
    };
    match node_id(&reply["storage"]["node"]) {
        None => return missing(Status::MissingIdentity),
        Some(id) if id != node => return missing(Status::IdentityMismatch),
        _ => {}
    }
    let raft = &reply["raft"];
    Sample {
        node,
        status: Status::Observed,
        poisoned: reply["storage"]["poisoned"].as_bool(),
        identity_paused: reply["storage"]["identity_paused"].as_bool(),
        leader: node_id(&raft["leader"]),
        term: raft["term"].as_u64(),
        committed: log_id(&raft["committed"]),
        applied: log_id(&raft["applied"]),
        membership_log_id: log_id(&raft["membership_log_id"]),
        applied_voter_configs: voter_configs(&raft["applied_voter_configs"], voter_count),
        pending_handoff: raft["pending_handoff"].as_bool(),
    }
}

fn counts(members: &Nodes, target: u64, respondents: &Nodes) -> Value {
    let required = members.len() / 2 + 1;
    let mut remaining = members.clone();
    remaining.remove(&target);
    let observed: Vec<_> = remaining.intersection(respondents).copied().collect();
    json!({
        "members": members,
        "required": required,
        "remaining": remaining,
        "status_respondents": observed,
        "status_shortfall": required.saturating_sub(observed.len()),
    })
}

// A missing reply reduces coverage. A reply without the applied membership
// fields (e.g. an older binary) prevents summarizing the responding views.
fn applied_counts(
    samples: &[Sample],
    genesis: &Nodes,
    target: u64,
    respondents: &Nodes,
    gaps: &mut Gaps,
) -> Option<Vec<Value>> {
    let mut common = None;
    let mut incomplete = false;
    for s in samples.iter().filter(|s| s.status == Status::Observed) {
        let (Some(id), Some(configs)) = (s.membership_log_id, &s.applied_voter_configs) else {
            gaps.insert("missing_or_invalid_membership");
            incomplete = true;
            continue;
        };
        if s.applied.is_some_and(|applied| {
            id.index > applied.index || (id.index == applied.index && id != applied)
        }) {
            gaps.insert("membership_inconsistent_with_applied");
            incomplete = true;
        }
        if configs.len() > 1 {
            gaps.insert("joint_membership");
        }
        if configs.iter().any(|v| v != genesis) {
            gaps.insert("voters_differ_from_genesis");
        }
        if configs.iter().any(|v| !v.contains(&target)) {
            gaps.insert("target_outside_voter_config");
        }
        if s.leader
            .is_some_and(|l| !configs.iter().any(|v| v.contains(&l)))
        {
            gaps.insert("leader_outside_voter_configs");
        }
        let view = (id, configs);
        if *common.get_or_insert(view) != view {
            gaps.insert("applied_membership_disagreement");
            incomplete = true;
        }
    }
    if incomplete {
        return None;
    }
    let (_, configs) = common?;
    Some(
        configs
            .iter()
            .map(|v| counts(v, target, respondents))
            .collect(),
    )
}

fn check_positions(samples: &[Sample], target: u64, respondents: &Nodes, gaps: &mut Gaps) {
    let mut leader_view = None;
    let mut position = None;
    let mut by_index = BTreeMap::new();
    for s in samples.iter().filter(|s| s.status == Status::Observed) {
        if s.poisoned != Some(false) || s.identity_paused != Some(false) {
            gaps.insert("storage_fault_or_unknown");
        }
        let view = s.leader.zip(s.term);
        if let Some((leader, term)) = view {
            if *leader_view.get_or_insert((leader, term)) != (leader, term) {
                gaps.insert("leader_view_disagreement");
            }
            if !respondents.contains(&leader) {
                gaps.insert("leader_unobserved");
            }
            if leader == target {
                gaps.insert("target_is_reported_leader");
            }
        } else {
            gaps.insert("missing_leader_or_term");
        }
        match s.pending_handoff {
            Some(true) => {
                gaps.insert("pending_handoff");
            }
            None => {
                gaps.insert("missing_handoff_state");
            }
            Some(false) => {}
        }
        for id in [s.committed, s.applied] {
            let Some(id) = id else {
                gaps.insert("missing_or_invalid_log_id");
                continue;
            };
            if *position.get_or_insert(id) != id {
                gaps.insert("log_positions_differ");
            }
            if view.is_some_and(|v| v != (id.leader_id.node_id, id.leader_id.term)) {
                gaps.insert("log_outside_reported_leader_term");
            }
        }
        // An index can expose a contradiction. It can never establish equality.
        for id in [s.committed, s.applied, s.membership_log_id]
            .into_iter()
            .flatten()
        {
            if *by_index.entry(id.index).or_insert(id) != id {
                gaps.insert("log_id_conflict");
            }
        }
    }
}

fn report(target: u64, founders: &Nodes, window: &Window, replies: &Replies) -> Value {
    let genesis: Nodes = genesis_voters(founders.len()).iter().copied().collect();
    let mut ids = founders.clone();
    ids.extend(&window.directory_before);
    ids.extend(&window.directory_after);
    ids.extend(replies.keys());
    ids.insert(target);
    let mut samples: Vec<_> = ids
        .iter()
        .map(|&id| sample(id, replies, genesis.len()))
        .collect();
    // A newer membership may mention a voter outside our local directory.
    // Record the missing sample without contacting any additional node.
    let voters: Nodes = samples
        .iter()
        .filter_map(|s| s.applied_voter_configs.as_ref())
        .flatten()
        .flatten()
        .copied()
        .collect();
    for &id in voters.difference(&ids) {
        samples.push(sample(id, replies, genesis.len()));
    }
    samples.sort_by_key(|s| s.node);
    let respondents: Nodes = samples
        .iter()
        .filter(|s| s.status == Status::Observed)
        .map(|s| s.node)
        .collect();
    let mut gaps = Gaps::new();
    if window.directory_before != window.directory_after {
        gaps.insert("directory_changed");
    }
    if !founders.contains(&target) {
        gaps.insert("target_not_founding_peer");
    }
    if !respondents.contains(&target) {
        gaps.insert("target_unobserved");
    }
    if respondents.len() != samples.len() {
        gaps.insert("incomplete_status_coverage");
    }
    check_positions(&samples, target, &respondents, &mut gaps);
    let voters = applied_counts(&samples, &genesis, target, &respondents, &mut gaps);
    json!({
        "target": target,
        "window": window,
        "scope": {
            "source": "independent_status_samples",
            "per_node_times_known": false,
            "atomic": false,
            "linearizable": false,
            "not_proven": [
                "log_catch_up", "raft_commit_availability", "metadata_read_write_availability",
                "metadata_content_equality", "external_fencing", "move_authorization"
            ],
        },
        "nodes": samples,
        "after_stop": {
            "applied_voters": voters,
            "founding_metadata": counts(founders, target, &respondents),
        },
        "gaps": gaps,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(term: u64, node: u64, index: u64) -> Value {
        json!({"leader_id": {"term": term, "node_id": node}, "index": index})
    }

    fn reply(node: u64, configs: Value) -> Value {
        json!({
            "storage": {
                "node": node, "poisoned": false, "identity_paused": false,
                "directory": "private-path",
            },
            "raft": {
                "leader": 3, "term": 7, "committed": log(7, 3, 20), "applied": log(7, 3, 20),
                "membership_log_id": log(6, 1, 10), "applied_voter_configs": configs,
                "members": [1, 2, 3], "pending_handoff": false,
                "routes": {"private-route": 1}, "snapshot": {"token": "private-token"},
            },
            "topology": {"peers": ["private-address"]},
        })
    }

    fn observe(replies: Replies) -> Value {
        let directory: Nodes = replies.keys().copied().collect();
        let window = Window {
            directory_before: directory.clone(),
            directory_after: directory,
            ..Window::default()
        };
        report(2, &Nodes::from([1, 2, 3]), &window, &replies)
    }

    fn assert_gap(doc: &Value, gap: &str) {
        assert!(
            doc["gaps"].as_array().expect("gaps").contains(&json!(gap)),
            "{doc}"
        );
    }

    #[test]
    fn relocated_vote_never_replaces_a_founding_metadata_peer() {
        let status = |id| Some(reply(id, json!([[2, 3, 4]])));
        let doc = observe(Replies::from([
            (1, None),
            (2, status(2)),
            (3, status(3)),
            (4, status(4)),
        ]));
        let voters = &doc["after_stop"]["applied_voters"][0];
        let metadata = &doc["after_stop"]["founding_metadata"];
        assert_eq!(voters["members"], json!([2, 3, 4]));
        assert_eq!(voters["status_respondents"], json!([3, 4]));
        assert_eq!(voters["status_shortfall"], 0);
        assert_eq!(metadata["members"], json!([1, 2, 3]));
        assert_eq!(metadata["required"], 2);
        assert_eq!(metadata["status_respondents"], json!([3]));
        assert_eq!(metadata["status_shortfall"], 1);
        assert_gap(&doc, "voters_differ_from_genesis");
        assert!(!doc.to_string().contains("private-"));
    }

    #[test]
    fn all_three_votes_can_move_without_moving_the_metadata_quorum() {
        let mut replies = Replies::from([(1, None), (3, None)]);
        for id in [2, 4, 5, 6] {
            let mut status = reply(id, json!([[4, 5, 6]]));
            status["raft"]["leader"] = json!(4);
            status["raft"]["committed"] = log(7, 4, 20);
            status["raft"]["applied"] = log(7, 4, 20);
            replies.insert(id, Some(status));
        }
        let doc = observe(replies);
        let voters = &doc["after_stop"]["applied_voters"][0];
        let metadata = &doc["after_stop"]["founding_metadata"];
        assert_eq!(voters["status_respondents"], json!([4, 5, 6]));
        assert_eq!(metadata["members"], json!([1, 2, 3]));
        assert_eq!(metadata["status_respondents"], json!([]));
        assert_eq!(metadata["status_shortfall"], 2);
        assert_gap(&doc, "target_outside_voter_config");
    }

    #[test]
    fn founding_learner_counts_for_metadata_but_directory_additions_do_not() {
        let founders = Nodes::from([1, 2, 3, 4]);
        let window = Window {
            directory_before: founders.clone(),
            directory_after: Nodes::from([1, 2, 3, 4, 5]),
            ..Window::default()
        };
        let replies = (1..=4)
            .map(|id| (id, Some(reply(id, json!([[1, 2, 3]])))))
            .collect();
        let doc = report(2, &founders, &window, &replies);
        let voters = &doc["after_stop"]["applied_voters"][0];
        let metadata = &doc["after_stop"]["founding_metadata"];
        assert_eq!(voters["required"], 2);
        assert_eq!(voters["status_respondents"], json!([1, 3]));
        assert_eq!(metadata["members"], json!([1, 2, 3, 4]));
        assert_eq!(metadata["required"], 3);
        assert_eq!(metadata["status_respondents"], json!([1, 3, 4]));
        assert_eq!(doc["nodes"][4]["status"], "not_sampled");
        assert_gap(&doc, "directory_changed");
    }

    #[test]
    fn conflicting_or_truncated_sets_cannot_lower_the_voting_threshold() {
        for configs in [json!([[1, 2, 4]]), json!([[1, 2]]), json!([[1, 2, 2]])] {
            let doc = observe(Replies::from([
                (1, Some(reply(1, json!([[1, 2, 3]])))),
                (2, Some(reply(2, configs))),
                (3, None),
            ]));
            assert!(doc["after_stop"]["applied_voters"].is_null());
            assert_eq!(doc["after_stop"]["founding_metadata"]["required"], 2);
        }
    }

    #[test]
    fn joint_sets_are_counted_separately_even_when_a_voter_is_outside_the_directory() {
        let status = |id| Some(reply(id, json!([[1, 2, 3], [2, 3, 4]])));
        let doc = observe(Replies::from([
            (1, status(1)),
            (2, status(2)),
            (3, status(3)),
        ]));
        let configs = &doc["after_stop"]["applied_voters"];
        assert_eq!(configs[0]["status_respondents"], json!([1, 3]));
        assert_eq!(configs[1]["status_respondents"], json!([3]));
        assert_eq!(configs[1]["status_shortfall"], 1);
        assert_eq!(doc["nodes"][3]["node"], 4);
        assert_eq!(doc["nodes"][3]["status"], "not_sampled");
        assert_gap(&doc, "joint_membership");
        assert_gap(&doc, "incomplete_status_coverage");
    }

    #[test]
    fn same_index_and_term_cannot_hide_a_different_log_or_membership_identity() {
        let first = reply(1, json!([[1, 2, 3]]));
        let mut second = reply(2, json!([[1, 2, 3]]));
        second["raft"]["membership_log_id"] = log(6, 2, 10);
        second["raft"]["committed"] = log(7, 2, 20);
        second["raft"]["leader"] = json!(2);
        second["raft"]["pending_handoff"] = json!(true);
        let doc = observe(Replies::from([(1, Some(first)), (2, Some(second))]));
        assert_eq!(doc["nodes"][1]["committed"], log(7, 2, 20));
        assert_eq!(doc["nodes"][1]["applied"], log(7, 3, 20));
        assert!(doc["after_stop"]["applied_voters"].is_null());
        assert_gap(&doc, "applied_membership_disagreement");
        assert_gap(&doc, "log_id_conflict");
        assert_gap(&doc, "leader_view_disagreement");
        assert_gap(&doc, "pending_handoff");
        assert_gap(&doc, "target_is_reported_leader");
    }

    #[test]
    fn skew_and_leader_term_change_do_not_yield_a_synthetic_watermark() {
        let first = reply(1, json!([[1, 2, 3]]));
        let mut second = reply(2, json!([[1, 2, 3]]));
        second["raft"]["term"] = json!(8);
        second["raft"]["committed"] = log(8, 3, 22);
        second["raft"]["applied"] = log(7, 3, 21);
        let doc = observe(Replies::from([(1, Some(first)), (2, Some(second))]));
        assert_eq!(doc["nodes"][0]["committed"], log(7, 3, 20));
        assert_eq!(doc["nodes"][1]["applied"], log(7, 3, 21));
        assert_gap(&doc, "log_positions_differ");
        assert_gap(&doc, "log_outside_reported_leader_term");
        assert_gap(&doc, "leader_view_disagreement");
        assert_gap(&doc, "leader_unobserved");
        assert!(doc.get("watermark").is_none());
    }

    #[test]
    fn partial_status_and_wrong_identity_cannot_supply_missing_evidence() {
        let mut legacy = reply(1, Value::Null);
        legacy["raft"]["committed"] = json!({"index": 20, "leader_id": {"term": 7}});
        legacy["raft"]
            .as_object_mut()
            .expect("raft status")
            .remove("applied_voter_configs");
        let doc = observe(Replies::from([
            (1, Some(legacy)),
            (2, Some(reply(3, json!([[1, 2, 3]])))),
            (3, Some(reply(3, json!([[1, 2, 3]])))),
        ]));
        assert!(doc["nodes"][0]["committed"].is_null());
        assert_eq!(doc["nodes"][0]["applied"], log(7, 3, 20));
        assert_eq!(doc["nodes"][1]["status"], "identity_mismatch");
        assert!(doc["nodes"][1]["applied"].is_null());
        assert!(doc["after_stop"]["applied_voters"].is_null());
        assert_gap(&doc, "missing_or_invalid_membership");
        assert_gap(&doc, "missing_or_invalid_log_id");
        assert_gap(&doc, "target_unobserved");
    }
}
