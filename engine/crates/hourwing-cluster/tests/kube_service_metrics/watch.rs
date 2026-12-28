// SPDX-License-Identifier: Apache-2.0
//! Only the collector inputs are fixtures. Write even the unassignable
//! samples to one UID-less series on the same real tablet.

use super::metrics::watch::{Capture, Limits, Source};
use super::*;
use std::ops::Range;

const SERVICE_WATCH: &[u8] = include_bytes!("../../examples/kube_service_watch/capture.json");
const POD_WATCH: &[u8] = include_bytes!("../../examples/kube_entity_watch/capture.json");

fn capture(bytes: &[u8]) -> Capture<'static, '_> {
    Capture {
        source: Source {
            owner: OWNER,
            issuer: "local",
        },
        sample_clock: "tablet-clock",
        bytes,
    }
}

fn replay(services: &[u8], pods: &[u8]) -> ServiceMetrics<'static> {
    ServiceMetrics::import_watch(capture(services), capture(pods), Limits::MAX).unwrap()
}

fn watch_grant() -> Grant<'static> {
    Grant {
        generations: BTreeMap::from([
            ("svc-a", BTreeSet::from(["pod-a"])),
            ("svc-b", BTreeSet::from(["pod-b"])),
        ]),
        ..grant()
    }
}

fn populate(pool: &mut Pool, times: impl Iterator<Item = i64>) -> SeriesId {
    let def = define(pool, OWNER.scope, &[]);
    let id = def.series_id;
    let points: Vec<_> = times.map(|ms| (id, ms, ms as f64)).collect();
    write(pool, vec![def], &points, true);
    id
}

#[test]
fn vip_and_ip_reuse_follow_the_committed_winner_at_sample_time_through_reopen() {
    let source = replay(SERVICE_WATCH, POD_WATCH);
    let auth = watch_grant();
    let (root, mut pool) = setup();
    let id = populate(&mut pool, (8..=42).filter(|ms| !(30..33).contains(ms)));
    // Late corrections, including points in gaps and the witnessed empty set.
    write(
        &mut pool,
        vec![],
        &[
            (id, 19, 119.0),
            (id, 20, 120.0),
            (id, 29, 129.0),
            (id, 30, 0.0),
            (id, 32, 132.0),
            (id, 33, 133.0),
            (id, 37, 137.0),
        ],
        false,
    );
    let read = |pool: &Pool, max_points| {
        let budget = Budget {
            max_queries: 2,
            max_points,
            ..MAX
        };
        source.read(&auth, pool, 8, 42, budget).unwrap()
    };
    let before = read(&pool, 4);
    assert_eq!(before.watermark.committed_seq, TabletSeq::FIRST);
    assert_eq!(known(&before, 19, "svc-a")[0].at(19)[0].value, 19.0);
    assert_eq!(known(&before, 30, "svc-b")[0].evidence, Evidence::Missing);
    assert_eq!(before.at(29), Some(&Members::Unknown));
    assert!(known(&before, 37, "svc-b").is_empty());

    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = read(&pool, 6);
    assert_eq!(after.watermark.committed_seq, TabletSeq(2));
    assert_eq!(after.at(7), None);
    assert_eq!(after.at(42), None);
    for ms in 8..42 {
        let (service, pod, value, seq) = match ms {
            // The Pod's label-only revision loses [10,16), even though
            // the coarser placement-only importer could span that change.
            16..=18 => ("svc-a", "pod-a", ms as f64, 1),
            19 => ("svc-a", "pod-a", 119.0, 2),
            30 => ("svc-b", "pod-b", 0.0, 2),
            31 => {
                assert!(known(&after, ms, "svc-b")[0].at(ms).is_empty());
                let one = source.read(&auth, &pool, ms, ms + 1, MAX).unwrap();
                assert_eq!(known(&one, ms, "svc-b")[0].evidence, Evidence::Missing);
                continue;
            }
            32 => ("svc-b", "pod-b", 132.0, 2),
            37..=39 => {
                assert!(known(&after, ms, "svc-b").is_empty());
                continue;
            }
            _ => {
                assert_eq!(after.at(ms), Some(&Members::Unknown), "at {ms}");
                continue;
            }
        };
        let [backend] = known(&after, ms, service) else {
            panic!("expected one backend at {ms}");
        };
        assert_eq!(backend.pod_uid, pod);
        let [point] = backend.at(ms) else {
            panic!("expected one winner at {ms}");
        };
        assert_eq!(
            (point.series_id, point.timestamp_ms, point.value),
            (id, ms, value)
        );
        assert_eq!(point.origin.tablet_seq, seq);
        assert!(point.origin.is_visible_at(after.watermark));
    }
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    assert_eq!(read(&open(root.path()), 6), after);
}

fn first(bytes: &[u8]) -> Value {
    serde_json::from_slice::<Vec<Value>>(bytes)
        .unwrap()
        .remove(0)
}

fn cut(end: i64) -> Value {
    json!({"continuous":true, "through_ms":end, "observed_ms":end+1, "events":[]})
}

fn service_cut(end: i64) -> Value {
    json!({"services":cut(end), "endpoint_slices":cut(end)})
}

// Each millisecond has a committed sample. A gap must cost zero pins and
// return Unknown, even if the same UID appears immediately on both sides.
fn assert_coverage(pool: &Pool, services: &[Value], pods: &[Value], expected: &[Range<i64>]) {
    let source = replay(
        &serde_json::to_vec(services).unwrap(),
        &serde_json::to_vec(pods).unwrap(),
    );
    let budget = Budget {
        max_queries: expected.len(),
        max_points: expected.iter().map(|r| (r.end - r.start) as usize).sum(),
        ..MAX
    };
    let report = source.read(&watch_grant(), pool, 8, 42, budget).unwrap();
    for ms in 8..42 {
        if expected.iter().any(|range| range.contains(&ms)) {
            let [backend] = known(&report, ms, "svc-a") else {
                panic!("expected one backend at {ms}");
            };
            assert_eq!(backend.pod_uid, "pod-a");
            let [point] = backend.at(ms) else {
                panic!("expected one sample at {ms}");
            };
            assert_eq!(point.value, ms as f64);
        } else {
            assert_eq!(report.at(ms), Some(&Members::Unknown), "at {ms}");
        }
    }
}

#[test]
fn staggered_disconnects_need_independent_relists_and_fresh_binding() {
    let (_root, mut pool) = setup();
    populate(&mut pool, 8..42);
    let mut pods = [first(POD_WATCH), first(POD_WATCH)];
    let mut lost = cut(26);
    lost["continuous"] = json!(false);
    pods[0]["watch"] = json!([cut(24), lost, cut(28)]);
    pods[1]["requested_ms"] = json!(30);
    pods[1]["observed_ms"] = json!(31);
    pods[1]["watch"] = json!([cut(40)]);

    for stream in ["services", "endpoint_slices"] {
        let mut services = [first(SERVICE_WATCH), first(SERVICE_WATCH)];
        let mut gap = service_cut(16);
        gap[stream]["continuous"] = json!(false);
        services[0]["watch"] = json!([service_cut(14), gap, service_cut(18)]);
        services[1]["requested_ms"] = json!(20);
        services[1]["observed_ms"] = json!(21);
        services[1]["watch"] = json!([service_cut(38)]);
        assert_coverage(&pool, &services, &pods, &[10..14, 21..24, 31..38]);

        let mut missing = pods.clone();
        missing[1]["confirmed_bindings"] = json!([]);
        assert_coverage(&pool, &services, &missing, &[10..14, 21..24]);
    }
}

fn transient(mut object: Value, api: &str, kind: &str) -> Value {
    object["apiVersion"] = json!(api);
    object["kind"] = json!(kind);
    object["metadata"]["name"] = json!("temporary");
    object["metadata"]["uid"] = json!(format!("temporary-{kind}"));
    json!([{"type":"ADDED","object":object}, {"type":"DELETED","object":object}])
}

#[test]
fn transient_slice_ip_contention_and_reverted_service_port_each_lose_their_own_batch() {
    let (_root, mut pool) = setup();
    populate(&mut pool, 8..42);
    let mut services = first(SERVICE_WATCH);
    let mut slice = services["endpoint_slices"]["list"]["items"][0].clone();
    slice["endpoints"][0]["targetRef"]["uid"] = json!("other");
    let mut middle = service_cut(15);
    middle["endpoint_slices"]["events"] = transient(slice, "discovery.k8s.io/v1", "EndpointSlice");
    let mut restored = services["services"]["list"]["items"][0].clone();
    restored["apiVersion"] = json!("v1");
    restored["kind"] = json!("Service");
    restored["metadata"]["resourceVersion"] = json!("a");
    let mut moved = restored.clone();
    moved["metadata"]["resourceVersion"] = json!("b");
    moved["spec"]["ports"][0]["port"] = json!(81);
    let mut reverted = service_cut(30);
    reverted["services"]["events"] = json!([
        {"type":"MODIFIED","object":moved}, {"type":"MODIFIED","object":restored}
    ]);
    services["watch"] = json!([
        service_cut(13),
        middle,
        service_cut(28),
        reverted,
        service_cut(38)
    ]);

    let mut pods = first(POD_WATCH);
    let mut contest = cut(23);
    contest["events"] = transient(pods["lists"][0]["items"][0].clone(), "v1", "Pod");
    pods["watch"] = json!([cut(20), contest, cut(40)]);
    assert_coverage(
        &pool,
        &[services],
        &[pods],
        &[10..13, 16..20, 24..28, 31..38],
    );
}

#[test]
fn neither_receipt_times_nor_matching_versions_can_replace_progress() {
    let (_root, mut pool) = setup();
    populate(&mut pool, 8..42);
    let mut services = first(SERVICE_WATCH);
    services["watch"] = json!([service_cut(40)]);
    let mut pods = first(POD_WATCH);
    pods["watch"] = json!([cut(40)]);
    let mut unbounded = pods.clone();
    unbounded["watch"][0]["through_ms"] = Value::Null;
    assert_coverage(&pool, std::slice::from_ref(&services), &[unbounded], &[]);
    services["watch"][0]["services"]["through_ms"] = Value::Null;
    assert_coverage(&pool, &[services], &[pods], &[]);
}

#[test]
fn grants_and_query_limits_cover_the_entire_pair_before_delivery() {
    let source = replay(SERVICE_WATCH, POD_WATCH);
    let (_root, mut pool) = setup();
    populate(&mut pool, 8..42);
    let mut auth = watch_grant();
    let exact = Budget {
        max_endpoints: 1,
        max_queries: 2,
        max_points: 7,
        ..MAX
    };
    let report = source.read(&auth, &pool, 8, 42, exact).unwrap();
    assert_eq!(known(&report, 32, "svc-b")[0].at(32)[0].value, 32.0);
    for low in [
        Budget {
            max_queries: 1,
            ..exact
        },
        Budget {
            max_points: 6,
            ..exact
        },
    ] {
        assert_eq!(source.read(&auth, &pool, 8, 42, low), Err(Error::Budget));
    }
    // A valid prefix cannot authorize a new Service, even an empty one.
    auth.generations.remove("svc-b");
    assert!(source.read(&auth, &pool, 16, 20, exact).is_ok());
    assert_eq!(
        source.read(&auth, &pool, 8, 42, exact),
        Err(Error::Forbidden)
    );
    assert_eq!(
        source.read(&auth, &pool, 37, 40, exact),
        Err(Error::Forbidden)
    );
    auth.generations.insert("svc-b", BTreeSet::from(["pod-a"]));
    assert_eq!(
        source.read(&auth, &pool, 8, 42, exact),
        Err(Error::Forbidden)
    );
    auth = watch_grant();
    auth.owner.scope = ScopeId(3);
    assert_eq!(
        source.read(&auth, &pool, 8, 42, exact),
        Err(Error::Forbidden)
    );
}

#[test]
fn host_attestations_and_both_wire_scopes_must_agree_even_after_a_valid_prefix() {
    fn reject(s: Capture<'_, '_>, p: Capture<'_, '_>) {
        assert_eq!(
            ServiceMetrics::import_watch(s, p, Limits::MAX).err(),
            Some(Error::Forbidden)
        );
    }

    let services = capture(SERVICE_WATCH);
    let pods = capture(POD_WATCH);
    let mut other = pods;
    other.source.issuer = "other";
    reject(services, other);
    other = pods;
    other.sample_clock = "collector-local";
    reject(services, other);
    other = pods;
    other.source.owner.cluster = Some("west");
    reject(services, other);
    let mut blank = services;
    blank.sample_clock = "";
    other = pods;
    other.sample_clock = "";
    assert_eq!(
        ServiceMetrics::import_watch(blank, other, Limits::MAX).err(),
        Some(Error::InvalidInput)
    );

    let mut foreign: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
    foreign[1]["endpoint_slices"]["issuer"] = json!("other");
    let bytes = serde_json::to_vec(&foreign).unwrap();
    reject(capture(&bytes), pods);
    let mut tail = first(POD_WATCH);
    tail["watch"][2]["confirmed_bindings"][0]["metadata"]["namespace"] = json!("dev");
    let bytes = serde_json::to_vec(&[tail]).unwrap();
    reject(services, capture(&bytes));

    // Even complete agreement between the host and both exports cannot
    // admit a reserved tenant.
    let mut service = first(SERVICE_WATCH);
    let mut pod = first(POD_WATCH);
    service["scope"] = json!(1);
    pod["scope"] = json!(1);
    let s = serde_json::to_vec(&[service]).unwrap();
    let p = serde_json::to_vec(&[pod]).unwrap();
    let mut a = capture(&s);
    let mut b = capture(&p);
    a.source.owner.scope = ScopeId::PLATFORM;
    b.source.owner.scope = ScopeId::PLATFORM;
    reject(a, b);
}

#[test]
fn paired_import_bounds_combined_input_both_builds_and_elapsed_time() {
    let services = capture(SERVICE_WATCH);
    let pods = capture(POD_WATCH);
    let exact = Limits {
        max_input_bytes: SERVICE_WATCH.len() + POD_WATCH.len(),
        ..Limits::MAX
    };
    assert!(ServiceMetrics::import_watch(services, pods, exact).is_ok());
    for limits in [
        Limits {
            max_input_bytes: exact.max_input_bytes - 1,
            ..exact
        },
        Limits {
            max_history_bytes: 5 * 256,
            ..exact
        },
        Limits {
            timeout: Duration::ZERO,
            ..exact
        },
    ] {
        assert_eq!(
            ServiceMetrics::import_watch(services, pods, limits).err(),
            Some(Error::Budget)
        );
    }
    // An empty frame list fits, but the independent Pod observations cannot.
    let mut empty = first(SERVICE_WATCH);
    empty["watch"] = json!([]);
    let bytes = serde_json::to_vec(&[empty]).unwrap();
    let small = Limits {
        max_history_bytes: 5 * 256,
        ..exact
    };
    assert_eq!(
        ServiceMetrics::import_watch(capture(&bytes), pods, small).err(),
        Some(Error::Budget)
    );
}
