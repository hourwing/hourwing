// SPDX-License-Identifier: Apache-2.0
//! Feed both real history importers. Assertions cover the serialized report
//! so a Pod appearing only as an API candidate cannot masquerade as a hit.

#![forbid(unsafe_code)]

#[path = "../examples/kube_flow_history/compare.rs"]
pub mod compare;
#[path = "kube_flow_history/compare.rs"]
mod compare_tests;
#[path = "../examples/kube_flow_history/history.rs"]
pub mod history;
#[path = "../examples/kube_flow_history/summary.rs"]
pub mod summary;
#[path = "kube_flow_history/summary.rs"]
mod summary_tests;
#[path = "../examples/kube_flow_history/watch.rs"]
pub mod watch;
#[path = "kube_flow_history/watch.rs"]
mod watch_tests;

use history::services::ServiceHistory;
use history::{pods, resolve, Grant};
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use serde_json::{json, Value};

const SERVICES: &[u8] = include_bytes!("../examples/kube_service_history/history.json");
const PODS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");
const OBSERVATIONS: &[u8] = include_bytes!("../examples/kube_flow_history/observations.json");
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const GRANT: Grant<'static> = Grant {
    owner: OWNER,
    source: "export-a",
    from_ms: 10,
    until_ms: 40,
    callers: &["pod-a", "pod-b"],
    services: &["service-1", "service-2"],
    slices: &["slice-1", "slice-2"],
    backends: &["pod-a", "pod-b", "pod-c"],
};

fn rows(bytes: &[u8]) -> Vec<Value> {
    serde_json::from_slice(bytes).unwrap()
}

fn indexes(
    owner: EntityScope<'static>,
    frames: &[Value],
    shots: &[Value],
) -> (ServiceHistory<'static>, PodHistory) {
    let services = ServiceHistory::import(owner, &serde_json::to_vec(frames).unwrap()).unwrap();
    let (_, pods) = pods::import_history(
        owner,
        &serde_json::to_vec(shots).unwrap(),
        1 << 20,
        Some(1 << 20),
    )
    .unwrap();
    (services, pods.unwrap())
}

fn standard() -> (ServiceHistory<'static>, PodHistory) {
    indexes(OWNER, &rows(SERVICES), &rows(PODS))
}

fn report(
    grant: Grant<'_>,
    services: &ServiceHistory<'_>,
    pods: &PodHistory,
    events: &[Value],
) -> Result<Value, EntityError> {
    let output = resolve(grant, services, pods, &serde_json::to_vec(events).unwrap())?;
    Ok(serde_json::to_value(output).unwrap())
}

#[test]
fn original_time_separates_reused_sockets_and_the_unwitnessed_gap() {
    let (services, pods) = standard();
    let findings = resolve(GRANT, &services, &pods, OBSERVATIONS).unwrap();
    let output = serde_json::to_value(findings).unwrap();
    let mut replay = rows(OBSERVATIONS);
    replay.reverse();
    replay.push(replay[0].clone());
    assert_eq!(report(GRANT, &services, &pods, &replay).unwrap(), output);
    for (event, finding) in rows(OBSERVATIONS).iter().zip(output.as_array().unwrap()) {
        for key in [
            "source",
            "scope",
            "cluster",
            "namespace",
            "event_id",
            "at_ms",
        ] {
            assert_eq!(finding["observation"][key], event[key]);
        }
    }
    assert_eq!(output.as_array().unwrap().len(), 5);
    assert_eq!(output[0]["path"], "vip_only");
    assert_eq!(
        output[0]["api_membership"]["backends"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        output[0]["observed_backend"],
        json!({"status":"not_observed"})
    );
    assert_eq!(output[1]["path"], "observed_via_service");
    assert_eq!(output[1]["observed_backend"]["pod_uid"], "pod-a");
    // At 20 the Service frame is still present but the Pod interval ended.
    assert_eq!(output[2]["path"], "unknown_service");
    assert_eq!(output[2]["api_membership"], json!({"status":"unknown"}));
    assert_eq!(output[2]["caller_pod"]["status"], "unknown_placement");
    assert_eq!(output[2]["observed_backend"]["status"], "unknown_placement");
    assert_eq!(output[3]["path"], "observed_via_service");
    assert_eq!(output[3]["observed_backend"]["pod_uid"], "pod-b");
    assert_eq!(output[4]["path"], "backend_uid_conflict");
    assert_eq!(output[4]["observed_backend"]["status"], "unknown_placement");
    assert_eq!(
        output[4]["api_membership"]["backends"][0]["pod_uid"],
        "pod-b"
    );
    assert!(!output.to_string().contains("node-a"));
}

// A second Pod shares the controller but has its own socket and binding.
// Only the first two reads certify it. Its EndpointSlice says ready=false.
fn with_peer() -> (Vec<Value>, Vec<Value>) {
    let mut shots = rows(PODS);
    for shot in &mut shots[..2] {
        let mut pod = shot["objects"][0].clone();
        pod["metadata"]["name"] = json!("peer");
        pod["metadata"]["uid"] = json!("pod-c");
        pod["metadata"]["resourceVersion"] = json!("peer-v1");
        pod["status"]["podIP"] = json!("192.0.2.9");
        shot["objects"].as_array_mut().unwrap().push(pod);
        let mut binding = shot["confirmed_bindings"][0].clone();
        binding["metadata"]["name"] = json!("peer");
        binding["metadata"]["uid"] = json!("pod-c");
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(binding);
    }
    let mut frames = rows(SERVICES);
    let slices = frames[0]["endpoint_slices"].as_array_mut().unwrap();
    let mut peer = slices[0].clone();
    peer["metadata"]["name"] = json!("checkout-peer");
    peer["metadata"]["uid"] = json!("slice-2");
    let endpoint = &mut peer["endpoints"][0];
    endpoint["addresses"] = json!(["192.0.2.9"]);
    endpoint["targetRef"]["name"] = json!("peer");
    endpoint["targetRef"]["uid"] = json!("pod-c");
    endpoint["conditions"]["ready"] = json!(false);
    slices.push(peer);
    (frames, shots)
}

fn paired() -> Value {
    let mut event = rows(OBSERVATIONS).remove(1);
    event["backend"] = json!({"pod_uid":"pod-c", "instance":"192.0.2.9:8080"});
    event
}

#[test]
fn vip_never_selects_a_backend_and_an_observation_can_hit_an_unready_member() {
    let (frames, shots) = with_peer();
    let (services, pods) = indexes(OWNER, &frames, &shots);
    let events = [rows(OBSERVATIONS).remove(0), paired()];
    let out = report(GRANT, &services, &pods, &events).unwrap();
    let api = &out[0]["api_membership"];
    assert_eq!(api, &out[1]["api_membership"]);
    assert_eq!(api["inferred_via"], "endpoint_slice");
    assert_eq!(api["slice_uids"], json!(["slice-1", "slice-2"]));
    assert_eq!(api["backends"].as_array().unwrap().len(), 2);
    assert_eq!(out[0]["path"], "vip_only");
    assert_eq!(out[0]["observed_backend"], json!({"status":"not_observed"}));
    assert_eq!(out[1]["caller_pod"]["pod_uid"], "pod-a");
    assert_eq!(out[1]["path"], "observed_via_service");
    assert_eq!(
        out[1]["observed_backend"],
        json!({
            "status":"verified", "pod_uid":"pod-c", "pod":"peer", "instance":"192.0.2.9:8080"
        })
    );
    // Both UIDs are valid at this instant. The observed socket belongs
    // to the other one. Neither the UID nor the address can win alone.
    let mut swapped = paired();
    swapped["backend"]["pod_uid"] = json!("pod-a");
    let conflict = report(GRANT, &services, &pods, &[swapped]).unwrap();
    assert_eq!(conflict[0]["path"], "backend_uid_conflict");
    assert_eq!(conflict[0]["observed_backend"]["status"], "socket_conflict");

    // Direct evidence survives both a conflicting membership and a missing
    // frame. Neither justifies a verified Service path.
    for (frames, reason) in [
        (rows(SERVICES), "backend_outside_membership"),
        (vec![], "unknown_service"),
    ] {
        let (services, pods) = indexes(OWNER, &frames, &shots);
        let out = report(GRANT, &services, &pods, &[paired()]).unwrap();
        assert_eq!(out[0]["observed_backend"]["pod_uid"], "pod-c");
        assert_eq!(out[0]["path"], reason);
    }
}

#[test]
fn witnessed_empty_membership_differs_from_a_missing_slice() {
    let mut frames = rows(SERVICES);
    frames[0]["endpoint_slices"][0]["endpoints"] = json!([]);
    let (services, pods) = indexes(OWNER, &frames, &rows(PODS));
    let events = rows(OBSERVATIONS);
    let known = report(GRANT, &services, &pods, &events[..2]).unwrap();
    assert_eq!(known[0]["api_membership"]["status"], "known");
    assert_eq!(known[0]["api_membership"]["backends"], json!([]));
    assert_eq!(known[0]["observed_backend"]["status"], "not_observed");
    assert_eq!(known[1]["path"], "backend_outside_membership");
    assert_eq!(known[1]["observed_backend"]["status"], "verified");
    frames[0]["endpoint_slices"] = json!([]);
    let (services, pods) = indexes(OWNER, &frames, &rows(PODS));
    let missing = report(GRANT, &services, &pods, &events[..2]).unwrap();
    assert_eq!(missing[0]["api_membership"], json!({"status":"unknown"}));
    assert_eq!(missing[1]["path"], "unknown_service");
}

#[test]
fn unrelated_halves_stay_separate_even_at_the_same_millisecond() {
    let (services, pods) = standard();
    let mut vip = rows(OBSERVATIONS).remove(0);
    let mut direct = rows(OBSERVATIONS).remove(1);
    direct.as_object_mut().unwrap().remove("service");
    for at in [18, 19] {
        vip["at_ms"] = json!(at);
        let out = report(GRANT, &services, &pods, &[vip.clone(), direct.clone()]).unwrap();
        assert_eq!(out.as_array().unwrap().len(), 2);
        for event in out.as_array().unwrap() {
            if event["observation"]["event_id"] == "vip-only" {
                assert_eq!(event["path"], "vip_only");
                assert_eq!(event["observed_backend"]["status"], "not_observed");
            } else {
                assert_eq!(event["path"], "observed_direct");
                assert!(event["api_membership"].is_null());
            }
        }
    }
    vip["event_id"] = direct["event_id"].clone();
    assert_eq!(
        report(GRANT, &services, &pods, &[vip, direct]),
        Err(EntityError::AmbiguousHistory)
    );
}

#[test]
fn rebuilt_service_requires_the_new_uid_and_a_fresh_grant() {
    let mut frames = rows(SERVICES);
    frames[1]["services"][0]["metadata"]["uid"] = json!("service-2");
    let slice = &mut frames[1]["endpoint_slices"][0]["metadata"];
    slice["uid"] = json!("slice-2");
    slice["ownerReferences"][0]["uid"] = json!("service-2");
    let (services, pods) = indexes(OWNER, &frames, &rows(PODS));
    let mut event = rows(OBSERVATIONS).remove(3);
    let old = Grant {
        services: &["service-1"],
        ..GRANT
    };
    let check = |grant, event: &Value| report(grant, &services, &pods, std::slice::from_ref(event));
    // The event itself names an allowed UID. The same VIP now resolves
    // to a different, unauthorized UID, so even its name must not escape.
    assert_eq!(check(old, &event), Err(EntityError::ScopeMismatch));
    let stale = check(GRANT, &event).unwrap();
    assert_eq!(stale[0]["path"], "service_uid_conflict");
    assert_eq!(stale[0]["api_membership"]["service_uid"], "service-2");
    event["service"]["service_uid"] = json!("service-2");
    assert_eq!(
        check(GRANT, &event).unwrap()[0]["path"],
        "observed_via_service"
    );
}

#[test]
fn missing_or_conflicting_identity_never_falls_back_to_an_alias() {
    let (services, pods) = standard();
    let check = |event: Value| report(GRANT, &services, &pods, &[event]).unwrap()[0].clone();
    let original = rows(OBSERVATIONS).remove(1);
    let mut event = original.clone();
    event["backend"]["pod_uid"] = Value::Null;
    let out = check(event);
    assert_eq!(out["path"], "unverified_backend");
    assert_eq!(out["observed_backend"]["status"], "missing_uid");
    let mut event = original.clone();
    event["service"]["service_uid"] = Value::Null;
    assert_eq!(check(event)["path"], "missing_service_uid");
    let mut event = original.clone();
    event["caller"]["pod_uid"] = json!("pod-b");
    assert_eq!(check(event)["path"], "unverified_caller");
    let mut event = original.clone();
    event["caller"] = Value::Null;
    assert_eq!(check(event)["caller_pod"]["status"], "not_observed");
    for side in ["caller", "backend"] {
        for socket in ["192.0.2.9:8080", "192.0.2.8:8081"] {
            let mut event = original.clone();
            event[side]["instance"] = json!(socket);
            let out = check(event);
            let key = if side == "caller" {
                "caller_pod"
            } else {
                "observed_backend"
            };
            assert_eq!(out[key]["status"], "socket_conflict");
            assert_ne!(out["path"], "observed_via_service");
        }
    }
    let mut event = original;
    event["service"]["vip"] = json!("10.96.0.42:81");
    assert_eq!(check(event)["path"], "unknown_service");
}

#[test]
fn authorization_is_per_hop_and_never_returns_a_prefix_or_filtered_set() {
    let (frames, shots) = with_peer();
    let (services, pods) = indexes(OWNER, &frames, &shots);
    let events = [rows(OBSERVATIONS).remove(0), paired()];
    for grant in [
        Grant {
            callers: &["pod-b"],
            ..GRANT
        },
        Grant {
            services: &["service-2"],
            ..GRANT
        },
        Grant {
            slices: &["slice-1"],
            ..GRANT
        },
        Grant {
            backends: &["pod-a"],
            ..GRANT
        },
        Grant {
            backends: &["pod-c"],
            ..GRANT
        },
        Grant {
            source: "unrelated",
            ..GRANT
        },
        Grant {
            until_ms: 19,
            ..GRANT
        },
    ] {
        assert_eq!(
            report(grant, &services, &pods, &events),
            Err(EntityError::ScopeMismatch)
        );
    }
    // No backend claim was submitted. Every inferred candidate still
    // needs a grant, including the unready one.
    let partial = Grant {
        backends: &["pod-a"],
        ..GRANT
    };
    assert_eq!(
        report(partial, &services, &pods, &events[..1]),
        Err(EntityError::ScopeMismatch)
    );
    for (key, value) in [
        ("scope", json!(3)),
        ("cluster", json!("west")),
        ("namespace", json!("dev")),
        ("source", json!("other")),
        ("at_ms", json!(40)),
    ] {
        let mut batch = events.clone();
        batch[1][key] = value;
        assert_eq!(
            report(GRANT, &services, &pods, &batch),
            Err(EntityError::ScopeMismatch)
        );
    }
    let mut other_frames = frames;
    let mut other_shots = shots;
    for item in other_frames.iter_mut().chain(&mut other_shots) {
        item["cluster"] = json!("west");
    }
    let west = EntityScope {
        cluster: Some("west"),
        ..OWNER
    };
    let (other_services, other_pods) = indexes(west, &other_frames, &other_shots);
    assert_eq!(
        report(GRANT, &other_services, &pods, &events),
        Err(EntityError::ScopeMismatch)
    );
    assert_eq!(
        report(GRANT, &services, &other_pods, &events),
        Err(EntityError::ScopeMismatch)
    );
}

#[test]
fn reject_noncanonical_tcp_sockets_and_attempts_to_mix_event_provenance() {
    let (services, pods) = standard();
    let reject = |event: Value| {
        assert_eq!(
            report(GRANT, &services, &pods, &[event]),
            Err(EntityError::InvalidInput)
        );
    };
    let original = rows(OBSERVATIONS).remove(1);
    for address in [
        "example.invalid:80",
        "192.0.2.8:08080",
        "192.0.2.8:0",
        "0.0.0.0:80",
        "224.0.0.1:80",
        "[::ffff:192.0.2.8]:8080",
        "[fd00:0::42]:80",
        "[fd00::42%1]:80",
    ] {
        for (side, key) in [
            ("caller", "instance"),
            ("service", "vip"),
            ("backend", "instance"),
        ] {
            let mut event = original.clone();
            event[side][key] = json!(address);
            reject(event);
        }
    }
    for key in ["event_id", "at_ms", "scope", "source"] {
        let mut event = original.clone();
        event["backend"][key] = event[key].clone();
        reject(event);
    }
    let mut event = original.clone();
    event["protocol"] = json!("UDP");
    reject(event);
    let mut event = original;
    event.as_object_mut().unwrap().remove("event_id");
    reject(event);
    for owner in [
        EntityScope {
            scope: ScopeId::PLATFORM,
            ..OWNER
        },
        EntityScope {
            cluster: None,
            ..OWNER
        },
        EntityScope {
            namespace: "*",
            ..OWNER
        },
    ] {
        assert_eq!(
            report(Grant { owner, ..GRANT }, &services, &pods, &[]),
            Err(EntityError::InvalidInput)
        );
    }
}

#[test]
fn byte_count_and_time_limits_are_hard_even_for_replays() {
    let (services, pods) = standard();
    let event = rows(OBSERVATIONS).remove(0);
    let repeated = vec![event; history::MAX_EVENTS + 1];
    assert_eq!(
        report(GRANT, &services, &pods, &repeated),
        Err(EntityError::Budget)
    );
    assert!(matches!(
        resolve(
            GRANT,
            &services,
            &pods,
            &vec![b' '; history::MAX_INPUT_BYTES + 1]
        ),
        Err(EntityError::Budget)
    ));
    let huge = Grant {
        from_ms: i64::MIN,
        until_ms: i64::MAX,
        ..GRANT
    };
    assert_eq!(
        report(huge, &services, &pods, &[]),
        Err(EntityError::Budget)
    );
    let reversed = Grant {
        until_ms: GRANT.from_ms,
        ..GRANT
    };
    assert_eq!(
        report(reversed, &services, &pods, &[]),
        Err(EntityError::InvalidInput)
    );
    let roster = vec!["pod-a"; history::MAX_UIDS + 1];
    assert_eq!(
        report(
            Grant {
                callers: &roster,
                ..GRANT
            },
            &services,
            &pods,
            &[]
        ),
        Err(EntityError::Budget)
    );
}

#[test]
fn candidate_limits_cover_one_instant_and_the_whole_report() {
    let mut frames = rows(SERVICES);
    let endpoints = frames[0]["endpoint_slices"][0]["endpoints"]
        .as_array_mut()
        .unwrap();
    for i in 1..=history::MAX_FANOUT {
        let mut next = endpoints[0].clone();
        next["addresses"] = json!([format!("198.51.100.{i}")]);
        next["targetRef"]["name"] = json!(format!("peer-{i}"));
        next["targetRef"]["uid"] = json!(format!("pod-{i}"));
        endpoints.push(next);
    }
    let (services, pods) = indexes(OWNER, &frames, &rows(PODS));
    let event = rows(OBSERVATIONS).remove(0);
    assert_eq!(
        report(GRANT, &services, &pods, std::slice::from_ref(&event)),
        Err(EntityError::Budget)
    );

    // Three distinct slice UIDs and two Pods per event. Duplicated
    // endpoint declarations must not duplicate the Pod in the set.
    let (mut frames, shots) = with_peer();
    let slices = frames[0]["endpoint_slices"].as_array_mut().unwrap();
    let mut copy = slices[0].clone();
    copy["metadata"]["name"] = json!("checkout-copy");
    copy["metadata"]["uid"] = json!("slice-3");
    slices.push(copy);
    let (services, pods) = indexes(OWNER, &frames, &shots);
    let grant = Grant {
        slices: &["slice-1", "slice-2", "slice-3"],
        ..GRANT
    };
    let mut events = Vec::new();
    for i in 0..=history::MAX_MEMBERS / 5 {
        let mut next = event.clone();
        next["event_id"] = json!(format!("vip-{i}"));
        events.push(next);
    }
    assert!(events.len() <= history::MAX_EVENTS);
    assert!(report(grant, &services, &pods, &events[..events.len() - 1]).is_ok());
    assert_eq!(
        report(grant, &services, &pods, &events),
        Err(EntityError::Budget)
    );
}
