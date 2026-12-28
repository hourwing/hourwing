// SPDX-License-Identifier: Apache-2.0
//! Exercise the directory-free command with the native LIST/WATCH capture.

use super::*;
use uid_history::Error as HistoryError;

const ARGS: [&str; 7] = ["--pod-uid-history", "2", "east", "prod", "pod-a", "8", "42"];

fn run(args: [&str; 7], capture: &[u8], budget: usize) -> Result<Value, HistoryError> {
    let args = args.map(str::to_owned);
    let (owner, query) = uid_history::parse(&args)?.expect("UID command");
    let bytes = uid_history::report(owner, query, capture, budget)?;
    assert_eq!(bytes.last(), Some(&b'\n'));
    Ok(serde_json::from_slice(&bytes).unwrap())
}

fn unknown(from: i64, until: i64) -> Value {
    json!({"from_ms": from, "until_ms": until})
}

fn placement(from: i64, until: i64) -> Value {
    json!({
        "from_ms": from, "until_ms": until, "placement_via": "confirmed_binding",
        "pod": "checkout-pod", "pod_ip": "192.0.2.8", "instance": ENDPOINT,
        "node_uid": "node-a", "replica_set_uid": "rs-a", "deployment_uid": "deployment-a",
        "phase": "Running"
    })
}

#[test]
fn exact_uid_keeps_reused_names_and_ips_separate_and_the_handoff_unknown() {
    // The initial label revision prevents crediting [10,16) to pod-a,
    // although the legacy instance lookup can still resolve that path.
    for (uid, from, until) in [("pod-a", 16, 20), ("pod-b", 30, 40)] {
        let mut args = ARGS;
        args[4] = uid;
        assert_eq!(
            run(args, CAPTURE, BUDGET).unwrap(),
            json!({
                "scope": 2, "cluster": "east", "namespace": "prod",
                "pod_uid": uid, "from_ms": 8, "until_ms": 42,
                "proven_intervals": [placement(from, until)],
                "unknown_intervals": [unknown(8, from), unknown(until, 42)]
            })
        );
        args[5] = "20";
        args[6] = "30";
        let gap = run(args, CAPTURE, BUDGET).unwrap();
        assert_eq!(gap["proven_intervals"], json!([]));
        assert_eq!(gap["unknown_intervals"], json!([unknown(20, 30)]));
    }
    for alias in ["checkout-pod", "192.0.2.8", ENDPOINT] {
        let mut args = ARGS;
        args[4] = alias;
        let missing = run(args, CAPTURE, BUDGET).unwrap();
        assert_eq!(missing["proven_intervals"], json!([]));
        assert_eq!(missing["unknown_intervals"], json!([unknown(8, 42)]));
    }
}

#[test]
fn relisting_the_same_revision_needs_fresh_binding_and_cannot_bridge_a_disconnect() {
    let mut first = segment();
    first["watch"][2]["continuous"] = json!(false);
    let mut fresh = segment();
    fresh["requested_ms"] = json!(49);
    fresh["observed_ms"] = json!(50);
    fresh["lists"][0]["items"][0]["metadata"]["resourceVersion"] = json!("a");
    fresh["watch"] = json!([cut(60)]);
    let mut pair = [first, fresh];
    let mut args = ARGS;
    args[5] = "18";
    args[6] = "55";
    let query =
        |segments: &[Value]| run(args, &serde_json::to_vec(segments).unwrap(), BUDGET).unwrap();
    let restored = query(&pair);
    assert_eq!(
        restored["proven_intervals"],
        json!([placement(18, 20), placement(50, 55)])
    );
    assert_eq!(restored["unknown_intervals"], json!([unknown(20, 50)]));

    pair[1]["confirmed_bindings"] = json!([]);
    let unbound = query(&pair);
    assert_eq!(unbound["proven_intervals"], json!([placement(18, 20)]));
    assert_eq!(unbound["unknown_intervals"], json!([unknown(20, 55)]));
}

#[test]
fn transient_unbound_peer_on_another_port_breaks_ip_evidence() {
    let mut s = segment();
    let mut peer = s["watch"][2]["events"][2]["object"].take();
    peer["metadata"]["name"] = json!("other-name");
    peer["spec"]["containers"][0]["ports"][0]["containerPort"] = json!(9090);
    s["watch"][2]["events"] = json!([
        {"type": "ADDED", "object": peer},
        {"type": "DELETED", "object": peer}
    ]);
    s["watch"][2]["confirmed_bindings"] = json!([]);
    let mut args = ARGS;
    args[5] = "16";
    args[6] = "40";
    let out = run(args, &serde_json::to_vec(&[s]).unwrap(), BUDGET).unwrap();
    assert_eq!(
        out["proven_intervals"],
        json!([placement(16, 20), placement(30, 40)])
    );
    assert_eq!(out["unknown_intervals"], json!([unknown(20, 30)]));
    assert!(!out.to_string().contains("pod-b"));
}

#[test]
fn uid_command_preserves_scope_window_and_budget_checks() {
    let mut args = ARGS;
    args[1] = "3";
    assert_eq!(
        run(args, CAPTURE, BUDGET),
        Err(HistoryError::Entity(EntityError::ScopeMismatch))
    );
    args = ARGS;
    args[5] = "42";
    assert!(matches!(
        run(args, CAPTURE, BUDGET),
        Err(HistoryError::InvalidInput(_))
    ));
    let oversized = vec![0; MAX_INPUT_BYTES + 1];
    for (capture, budget) in [(CAPTURE, 1), (oversized.as_slice(), BUDGET)] {
        assert_eq!(
            run(ARGS, capture, budget),
            Err(HistoryError::Entity(EntityError::Budget))
        );
    }
}
