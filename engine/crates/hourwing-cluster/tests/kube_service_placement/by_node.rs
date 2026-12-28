// SPDX-License-Identifier: Apache-2.0
//! Exact Node UID reads against the snapshot and Watch tablet fixtures.

use super::demo::placement::watch::Limits;
use super::demo::watch_example::{export, grant as watch_grant, POD_WATCH, SERVICE_WATCH};
use super::*;

// Only the test oracle filters a complete read. Compare the entire report,
// including the watermark, clipped segment boundaries and absence of peers.
fn assert_projection(bytes: &[u8], full: &Value, uid: &str) {
    assert_eq!(bytes.last(), Some(&b'\n'));
    assert!(full.get("node_uid").is_none());
    let mut expected = full.clone();
    expected["node_uid"] = json!(uid);
    for segment in expected["segments"].as_array_mut().unwrap() {
        if segment["status"] != "candidates" {
            continue;
        }
        let nodes = segment["nodes"].as_array_mut().unwrap();
        nodes.retain(|node| node["node_uid"] == uid);
        if nodes.is_empty() {
            *segment = json!({
                "from_ms":segment["from_ms"], "until_ms":segment["until_ms"],
                "service_uid":segment["service_uid"], "inferred_via":"endpoint_slice",
                "status":"no_match_on_node"
            });
        }
    }
    assert_eq!(serde_json::from_slice::<Value>(bytes).unwrap(), expected);
}

#[test]
fn snapshots_follow_the_binding_uid_across_reused_names_ip_and_series() {
    let (source, mut auth) = recreated();
    let (_root, mut pool, id) = setup();
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let seq = submit(&mut pool, vec![], &[(id, 30, stale), (id, 32, 1.0)]).unwrap();
    // Both Node objects are named worker. The same series witnesses a
    // different Pod on each side of the gap, at the current committed cut.
    let check = |pool: &Pool, committed, at| {
        let full = read(&source, &auth, pool, 19, 33);
        assert_eq!(
            full["watermark"],
            json!(ReadWatermark::new(Epoch::FIRST, committed))
        );
        assert_eq!(
            full["segments"][2]["nodes"][0]["pods"][0],
            witnessed("pod-b", id, at)
        );
        for uid in ["node-a", "node-b"] {
            let bytes = source
                .read_by_node_uid(CALLER, &auth, pool, uid, (19, 33), MAX)
                .unwrap();
            assert_projection(&bytes, &full, uid);
        }
    };
    check(&pool, TabletSeq::FIRST, 30);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    check(&pool, seq, 32);

    // A later generation is mandatory even when its Node is not requested.
    auth.tablet = TabletId(99);
    let query = |caller, grant: &Grant<'_>, bounds| {
        source.read_by_node_uid(caller, grant, &pool, "node-a", bounds, MAX)
    };
    assert_eq!(
        query(CALLER, &auth, (19, 33)),
        Err(ContextError::Unavailable)
    );
    let other = Principal {
        subject: "peer",
        ..CALLER
    };
    assert_eq!(query(other, &auth, (19, 33)), Err(ContextError::Forbidden));
    assert_eq!(query(CALLER, &auth, (7, 33)), Err(ContextError::Forbidden));
    auth.principal.owner.scope = ScopeId(3);
    assert_eq!(
        query(auth.principal, &auth, (19, 33)),
        Err(ContextError::Forbidden)
    );
    auth.principal = CALLER;
    auth.generations.remove("service-2");
    assert_eq!(query(CALLER, &auth, (19, 33)), Err(ContextError::Forbidden));
}

#[test]
fn watch_distinguishes_gaps_empty_inventory_and_no_match_and_rechecks_access() {
    let source =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let mut auth = watch_grant().unwrap();
    let (_root, pool, _) = setup();
    // The granted UID happens to be the name of node-a. It must not
    // select that Node, even with a binding and a committed sample.
    let absent = ("pod-z", "worker");
    auth.generations.get_mut("svc-b").unwrap().insert(absent);
    let full = read(&source, &auth, &pool, 8, 42);
    let matched = source
        .read_by_node_uid(CALLER, &auth, &pool, "node-a", (8, 42), MAX)
        .unwrap();
    assert_projection(&matched, &full, "node-a");
    let no_metrics = Budget {
        max_series: 0,
        max_points: 0,
        ..MAX
    };
    let query = |grant: &Grant<'_>, uid: &str, bounds| {
        source.read_by_node_uid(CALLER, grant, &pool, uid, bounds, no_metrics)
    };
    let bytes = query(&auth, "worker", (8, 42)).unwrap();
    assert_projection(&bytes, &full, "worker");
    let report: Value = serde_json::from_slice(&bytes).unwrap();
    let segments = &report["segments"];
    assert_eq!(segments[0], unknown(8, 16));
    assert_eq!(segments[1]["status"], "no_match_on_node");
    assert_eq!(segments[5]["status"], "known_empty");

    auth.tablet = TabletId(99);
    assert_eq!(
        query(&auth, "worker", (37, 40)),
        Err(ContextError::Unavailable)
    );
    auth.generations.get_mut("svc-b").unwrap().remove(&absent);
    for bounds in [(20, 30), (37, 40), (30, 33)] {
        for uid in ["node-z", "worker", "192.0.2.8", "NODE-A"] {
            assert_eq!(query(&auth, uid, bounds), Err(ContextError::Forbidden));
        }
    }
}

#[test]
fn overlap_checks_every_path_but_only_reads_selected_metrics() {
    let (source, mut auth) = rollout();
    let (_root, mut pool, a) = setup();
    let peer = define(
        &mut pool,
        OWNER.scope,
        &[("pod", "peer"), ("instance", "192.0.2.9:8080")],
    );
    let next = define(
        &mut pool,
        OWNER.scope,
        &[("pod", "next"), ("instance", "192.0.2.10:8080")],
    );
    let (c, d) = (peer.series_id, next.series_id);
    commit(
        &mut pool,
        vec![peer, next],
        &[
            (a, 12, 1.0),
            (c, 13, 1.0),
            (c, 14, 1.0),
            (d, 14, 1.0),
            (d, 15, 1.0),
        ],
    );
    // A+C, then C+D. D needs both points in one metric read, even
    // though four paths must be resolved and authorized up front.
    let full = read(&source, &auth, &pool, 12, 16);
    let exact = Budget {
        max_fanout: 2,
        max_paths: 4,
        max_series: 1,
        max_points: 2,
        ..MAX
    };
    let query =
        |uid: &str, budget| source.read_by_node_uid(CALLER, &auth, &pool, uid, (12, 16), budget);
    let bytes = query("node-d", exact).unwrap();
    assert_projection(&bytes, &full, "node-d");
    assert!(matches!(
        source.read(CALLER, &auth, &pool, 12, 16, exact),
        Err(ContextError::Budget(_))
    ));
    let colocated = Budget {
        max_series: 3,
        max_points: 3,
        ..exact
    };
    assert_projection(&query("node-a", colocated).unwrap(), &full, "node-a");
    assert_eq!(
        query(
            "node-a",
            Budget {
                max_series: 2,
                ..colocated
            }
        ),
        Err(ContextError::Budget(Limit::Fanout))
    );
    for low in [
        Budget {
            max_paths: 3,
            ..exact
        },
        Budget {
            max_fanout: 1,
            ..exact
        },
        Budget {
            max_points: 1,
            ..exact
        },
        Budget {
            max_query_bytes: 1,
            ..exact
        },
        Budget {
            max_output_bytes: bytes.len() - 1,
            ..exact
        },
        Budget {
            timeout: Duration::ZERO,
            ..exact
        },
    ] {
        assert!(matches!(query("node-d", low), Err(ContextError::Budget(_))));
    }

    // A contradictory label on A must fail its own read, but cannot
    // determine placement or trigger a conflict probe when selecting D.
    let bad = define(&mut pool, OWNER.scope, &[("node_uid", "node-d")]);
    let id = bad.series_id;
    commit(&mut pool, vec![bad], &[(id, 12, 1.0)]);
    let selected = |grant: &Grant<'_>, uid: &str| {
        source.read_by_node_uid(CALLER, grant, &pool, uid, (12, 16), MAX)
    };
    assert_eq!(selected(&auth, "node-a"), Err(ContextError::Forbidden));
    assert!(selected(&auth, "node-d").is_ok());
    auth.tablet = TabletId(99);
    auth.generations
        .get_mut("service-1")
        .unwrap()
        .remove(&("pod-c", "node-a"));
    assert_eq!(selected(&auth, "node-d"), Err(ContextError::Forbidden));
}
