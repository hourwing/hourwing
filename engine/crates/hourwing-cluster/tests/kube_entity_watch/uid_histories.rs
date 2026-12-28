// SPDX-License-Identifier: Apache-2.0
//! Exercise the batch command with the same native capture as the single lookup.

use super::*;
use uid_histories::MAX_UIDS;
use uid_history::Error as HistoryError;

const ARGS: [&str; 7] = [
    "--pod-uids-history",
    "2",
    "east",
    "prod",
    "pod-b,pod-a",
    "8",
    "42",
];
const OVER_BUDGET: HistoryError = HistoryError::Entity(EntityError::Budget);
const WRONG_SCOPE: HistoryError = HistoryError::Entity(EntityError::ScopeMismatch);

fn run(args: [&str; 7], capture: &[u8], budget: usize) -> Result<Vec<u8>, HistoryError> {
    let args = args.map(str::to_owned);
    let (owner, batch) = uid_histories::parse(&args)?.expect("batch command");
    uid_histories::report(owner, batch, capture, budget)
}

fn single(mut args: [&str; 7]) -> Vec<u8> {
    args[0] = "--pod-uid-history";
    let args = args.map(str::to_owned);
    let (owner, query) = uid_history::parse(&args).unwrap().unwrap();
    uid_history::report(owner, query, CAPTURE, BUDGET).unwrap()
}

#[test]
fn reused_ip_in_reverse_order_matches_two_single_reports_byte_for_byte() {
    let mut args = ARGS;
    let min = i64::MIN.to_string();
    let max = i64::MAX.to_string();
    for (from, until) in [("8", "42"), ("19", "31"), (min.as_str(), max.as_str())] {
        args[5] = from;
        args[6] = until;
        let batch = run(args, CAPTURE, BUDGET).unwrap();
        let mut expected = Vec::new();
        for uid in ["pod-b", "pod-a"] {
            let mut one = args;
            one[4] = uid;
            expected.extend(single(one));
        }
        assert_eq!(batch, expected);
    }
    // Only the new flag interprets the comma as a separator.
    let literal: Value = serde_json::from_slice(&single(ARGS)).unwrap();
    assert_eq!(literal["pod_uid"], "pod-b,pod-a");
    assert_eq!(literal["proven_intervals"], json!([]));
}

#[test]
fn transient_ip_conflict_and_relist_require_new_evidence_per_uid() {
    let mut first = segment();
    let mut peer = first["watch"][2]["events"][2]["object"].take();
    peer["metadata"]["name"] = json!("other-name");
    peer["spec"]["containers"][0]["ports"][0]["containerPort"] = json!(9090);
    first["watch"][2]["events"] = json!([
        {"type": "ADDED", "object": peer},
        {"type": "DELETED", "object": peer}
    ]);
    first["watch"][2]["confirmed_bindings"] = json!([]);
    let mut fresh = segment();
    fresh["requested_ms"] = json!(49);
    fresh["observed_ms"] = json!(50);
    fresh["lists"][0]["items"][0]["metadata"]["resourceVersion"] = json!("a");
    fresh["watch"] = json!([cut(60)]);
    let mut args = ARGS;
    args[5] = "18";
    args[6] = "55";
    for (confirmed, end) in [(true, 50), (false, 55)] {
        if !confirmed {
            fresh["confirmed_bindings"] = json!([]);
        }
        let capture = serde_json::to_vec(&[&first, &fresh]).unwrap();
        let bytes = run(args, &capture, BUDGET).unwrap();
        let rows: Vec<Value> = std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["pod_uid"], "pod-b");
        assert_eq!(rows[0]["proven_intervals"], json!([]));
        assert_eq!(
            rows[0]["unknown_intervals"],
            json!([{"from_ms": 18, "until_ms": 55}])
        );
        assert_eq!(rows[1]["pod_uid"], "pod-a");
        assert_eq!(
            rows[1]["unknown_intervals"],
            json!([{"from_ms": 20, "until_ms": 30}, {"from_ms": 40, "until_ms": end}])
        );
    }
}

#[test]
fn reject_invalid_tail_or_foreign_scope_without_returning_a_prefix() {
    let overlong = format!("pod-a,{}", "x".repeat(254));
    for (i, bad) in [
        (4, ""),
        (4, ",pod-a"),
        (4, "pod-a,"),
        (4, "pod-a,,pod-b"),
        (4, "pod-a,pod-b,pod-a"),
        (4, "pod-a, bad"),
        (4, "pod-a,other/uid"),
        (4, overlong.as_str()),
        (5, "42"),
        (6, "bad"),
    ] {
        let mut args = ARGS;
        args[i] = bad;
        assert!(matches!(
            run(args, CAPTURE, BUDGET),
            Err(HistoryError::InvalidInput(_))
        ));
    }
    for (i, bad) in [(1, "1"), (1, "3"), (2, "west"), (3, "dev")] {
        let mut args = ARGS;
        args[i] = bad;
        assert_eq!(run(args, CAPTURE, BUDGET), Err(WRONG_SCOPE));
    }
    let mut foreign = segment();
    foreign["scope"] = json!(3);
    let tail = serde_json::to_vec(&[segment(), foreign]).unwrap();
    assert_eq!(run(ARGS, &tail, BUDGET), Err(WRONG_SCOPE));
    let oversized = vec![0; MAX_INPUT_BYTES + 1];
    assert_eq!(run(ARGS, &oversized, BUDGET), Err(OVER_BUDGET));
}

#[test]
fn work_and_output_are_bounded_across_the_whole_roster() {
    let mut args = ARGS;
    args[5] = "19";
    args[6] = "31";
    // Each UID needs just one observed row in this clipped window. The
    // combined interval vectors exhaust the shared scratch allowance.
    let tight = 16 << 10;
    for uid in ["pod-b", "pod-a"] {
        let mut one = args;
        one[4] = uid;
        assert!(run(one, CAPTURE, tight).is_ok());
    }
    assert!(run(args, CAPTURE, BUDGET).unwrap().len() < tight / 4);
    assert_eq!(run(args, CAPTURE, tight), Err(OVER_BUDGET));

    // Unknown UIDs need no observation rows. Isolate the output limit down
    // to the very last newline, with the maximum permitted number of UIDs.
    let mut names: Vec<_> = (0..MAX_UIDS).map(|i| format!("absent-{i}")).collect();
    let roster = names.join(",");
    args[4] = &roster;
    let bytes = run(args, CAPTURE, BUDGET).unwrap();
    assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), MAX_UIDS);
    assert_eq!(run(args, CAPTURE, 4 * bytes.len()).unwrap(), bytes);
    assert_eq!(run(args, CAPTURE, 4 * (bytes.len() - 1)), Err(OVER_BUDGET));
    names.push("one-more".into());
    let over = names.join(",");
    args[4] = &over;
    assert_eq!(run(args, CAPTURE, BUDGET), Err(OVER_BUDGET));
}
