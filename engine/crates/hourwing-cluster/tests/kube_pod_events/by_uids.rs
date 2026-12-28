// SPDX-License-Identifier: Apache-2.0
//! Read a bounded subset of Pod generations from one committed tablet.

use super::demo::events::{Grant, MAX_POD_UIDS};
use super::demo::watch_example::WATCH;
use super::*;

const PAIR: &[&str] = &["pod-b", "pod-a"];
const NO_LOOKUPS: Budget = Budget {
    max_calls: 0,
    max_query_bytes: 0,
    max_samples: 0,
    ..MAX
};

fn allow<'a>(uids: &'a [&'a str]) -> Grant<'a> {
    let mut policy: Grant<'a> = grant();
    policy.timeline.allowed_pods = uids;
    policy
}

#[test]
fn authorized_subset_matches_event_order_and_full_envelopes_across_replacement() {
    let (_root, pool, _) = setup();
    let mut notices: Vec<Value> = serde_json::from_slice(EVENTS).unwrap();
    notices[0]["event"]["note"] = json!("private-note");
    notices.push(notice("expired", "pod-a", 30_000_000));
    notices.push(notice("event-aa", "pod-a-copy", 19_000_000));
    let data = serde_json::to_vec(&notices).unwrap();
    let mut unbound: Value = serde_json::from_slice(WATCH).unwrap();
    unbound[0]["watch"][2]["confirmed_bindings"] = json!([]);
    let unbound = serde_json::to_vec(&unbound).unwrap();
    let broad = allow(&["pod-a", "pod-b", "pod-a-copy"]);
    let window = TimeRange::half_open(19, 31).unwrap();
    let snapshots = Capture::import(OWNER, SOURCE, PODS, &data);
    let watch = |pods: &[u8]| Capture::import_watch(OWNER, SOURCE, pods, &data);
    for (capture, replacement) in [
        (snapshots, "same_millisecond"),
        (watch(WATCH), "same_millisecond"),
        (watch(&unbound), "unknown_attributes"),
    ] {
        let source = capture.unwrap();
        assert_eq!(
            source.read(OWNER, grant(), &pool, window, MAX),
            Err(ContextError::Forbidden)
        );
        let all = source.read(OWNER, broad, &pool, window, MAX).unwrap();
        let mut expected: Value = serde_json::from_slice(&all).unwrap();
        expected["events"]
            .as_array_mut()
            .unwrap()
            .retain(|row| row["pod_uid"] != "pod-a-copy");
        let select = |policy, uids: &[&str]| {
            source.read_by_pod_uids(OWNER, policy, &pool, uids, window, MAX)
        };
        let bytes = select(grant(), PAIR).unwrap();
        assert_eq!(select(broad, &["pod-a", "pod-b"]).unwrap(), bytes);
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(!text.contains("private-note"));
        let report: Value = serde_json::from_str(text).unwrap();
        assert_eq!(report, expected);
        assert_eq!(status(&report, "event-a"), "same_millisecond");
        assert_eq!(status(&report, "event-b"), replacement);
        assert_eq!(status(&report, "expired"), "unknown_attributes");
        assert_eq!(status(&report, "event-series"), "aggregate");
        // The series starts at 10 and only its last bucket overlaps the query.
        let mut clipped = grant();
        clipped.timeline.window = window;
        assert_eq!(select(clipped, PAIR), Err(ContextError::Forbidden));
    }
}

#[test]
fn validate_the_roster_before_matching_even_at_zero_lookup_budget() {
    let (_root, pool, _) = setup();
    let source = Capture::import(OWNER, SOURCE, PODS, EVENTS).unwrap();
    let names: Vec<_> = (0..=MAX_POD_UIDS).map(|i| format!("absent-{i}")).collect();
    let uids: Vec<_> = names.iter().map(String::as_str).collect();
    let policy = allow(&uids[..MAX_POD_UIDS]);
    let select =
        |ids: &[&str]| source.read_by_pod_uids(OWNER, policy, &pool, ids, full(), NO_LOOKUPS);
    let bytes = select(policy.timeline.allowed_pods).unwrap();
    let empty: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(empty["events"], json!([]));
    assert!(empty["watermark"].is_null());
    assert_eq!(select(&uids), Err(ContextError::Budget(Limit::Fanout)));
    let long = "a".repeat(254);
    for bad in [
        &[][..],
        &[uids[0], uids[1], uids[0]],
        &[uids[0], ""],
        &[uids[0], "pod-*"],
        &[uids[0], long.as_str()],
    ] {
        assert_eq!(select(bad), Err(ContextError::InvalidInput));
    }
}

#[test]
fn revoking_the_last_uid_denies_the_whole_read_even_without_events() {
    let (_root, pool, _) = setup();
    let source = Capture::import(OWNER, SOURCE, PODS, EVENTS).unwrap();
    let prior = allow(&["pod-a", "pod-b", "absent"]);
    let ids: &[&str] = &["pod-a", "absent"];
    let one = source
        .read_by_pod_uid(OWNER, grant(), &pool, "pod-a", full(), MAX)
        .unwrap();
    for uids in [ids, &["pod-a"]] {
        let bytes = source
            .read_by_pod_uids(OWNER, prior, &pool, uids, full(), MAX)
            .unwrap();
        assert_eq!(bytes, one);
    }
    let mut foreign = prior;
    foreign.source_id += 1;
    let other = EntityScope {
        namespace: "dev",
        ..OWNER
    };
    for (caller, policy, uids) in [
        (OWNER, grant(), ids),
        (OWNER, allow(&["pod-b"]), PAIR),
        (OWNER, foreign, PAIR),
        (other, prior, PAIR),
    ] {
        for (window, budget) in [
            (full(), MAX),
            (full(), NO_LOOKUPS),
            (TimeRange::half_open(35, 36).unwrap(), NO_LOOKUPS),
        ] {
            assert_eq!(
                source.read_by_pod_uids(caller, policy, &pool, uids, window, budget),
                Err(ContextError::Forbidden)
            );
        }
    }
}

#[test]
fn only_matching_groups_share_calls_samples_bytes_deadline_and_watermark() {
    let (_root, mut pool, id) = setup();
    let old = notice("old", "pod-a", 19_000_000);
    let source = load(&[
        old.clone(),
        old,
        notice("new", "pod-b", 31_000_000),
        notice("other", "pod-a-copy", 19_000_000),
        notice("expired", "pod-a", 39_000_000),
        notice("end", "pod-b", 40_000_000),
    ])
    .unwrap();
    let access = allow(&["pod-a", "pod-b", "pod-a-copy", "absent"]);
    let ids = &["pod-b", "absent", "pod-a"];
    let select = |pool: &Pool, window, budget| {
        source.read_by_pod_uids(OWNER, access, pool, ids, window, budget)
    };
    let window = TimeRange::half_open(19, 32).unwrap();
    let before = select(&pool, window, MAX).unwrap();
    let seq = submit(&mut pool, vec![], &[(id, 31, 1.0)]).unwrap();
    assert_eq!(select(&pool, window, MAX).unwrap(), before);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    let after: Value = serde_json::from_slice(&select(&pool, window, MAX).unwrap()).unwrap();
    assert_eq!(after["watermark"]["committed_seq"], json!(seq));
    assert_eq!(status(&after, "new"), "same_millisecond");
    assert_two_group_limits(|budget| select(&pool, window, budget));

    // A history miss needs a nonzero quarter-share. Four query bytes suffice
    // for either miss alone, but splitting four across both must fail.
    let misses = TimeRange::half_open(39, 41).unwrap();
    let four = Budget {
        max_query_bytes: 4,
        ..MAX
    };
    for &uid in PAIR {
        source
            .read_by_pod_uid(OWNER, access, &pool, uid, misses, four)
            .unwrap();
    }
    assert_eq!(
        select(&pool, misses, four),
        Err(ContextError::Budget(Limit::InputBytes))
    );
    let eight = Budget {
        max_query_bytes: 8,
        ..MAX
    };
    assert!(select(&pool, misses, eight).is_ok());
}
