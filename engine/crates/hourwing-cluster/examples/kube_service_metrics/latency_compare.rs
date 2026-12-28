// SPDX-License-Identifier: Apache-2.0
//! Explicit `--latency-compare` mode over the same committed classic buckets,
//! disposable local tablet pool and authorized Kubernetes history as `--latency`.
//! Calls `ServiceMetrics::compare_latency` on adjacent half-open windows
//! `[from_ms, split_ms)` and `[split_ms, until_ms)` at one shared committed cut.

use super::latency_example::replay;
use super::metrics::latency::LatencyComparison;
use super::{write_json, Budget, Grant, Pool, ServiceMetrics};
use serde::Serialize;
use std::error::Error;
use std::io::Write;

const DEFAULT_FROM_MS: i64 = 10;
const DEFAULT_UNTIL_MS: i64 = 40;
const DEFAULT_WINDOWS: [[i64; 3]; 3] = [[10, 16, 20], [30, 36, 40], [10, 20, 40]];

const INTERPRETATION: &str = "Historical backends are candidates, including unready Pods. \
    Each comparison calls compare_latency over [from_ms, split_ms) and [split_ms, until_ms) \
    at one shared committed watermark on the same local tablet. \
    Counts and P99 estimates stay per Pod UID with no VIP traffic attribution, \
    no Service-level P99 rollup, and no continuity inferred across membership or scrape gaps.";

#[derive(Serialize)]
struct CompareWindow<'a> {
    from_ms: i64,
    split_ms: i64,
    until_ms: i64,
    #[serde(flatten)]
    comparison: LatencyComparison<'a>,
}

#[derive(Serialize)]
struct Example<'a> {
    interpretation: &'static str,
    comparisons: Vec<CompareWindow<'a>>,
}

pub(super) fn default_window(split_ms: i64) -> [i64; 3] {
    [DEFAULT_FROM_MS, split_ms, DEFAULT_UNTIL_MS]
}

pub(super) fn run(
    source: &ServiceMetrics<'_>,
    grant: &Grant<'_>,
    pool: &mut Pool,
    window: Option<[i64; 3]>,
    out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let (a, b) = replay(pool)?;
    let links = [a.link(), b.link()];
    let windows: &[[i64; 3]] = match window.as_ref() {
        Some(bounds) => std::slice::from_ref(bounds),
        None => &DEFAULT_WINDOWS,
    };
    let mut comparisons = Vec::with_capacity(windows.len());
    for &[from_ms, split_ms, until_ms] in windows {
        let comparison = source
            .compare_latency(
                &links,
                &links,
                grant,
                pool,
                [from_ms, split_ms, until_ms],
                Budget::MAX,
            )
            .map_err(|e| format!("compare failed: {e:?}"))?;
        comparisons.push(CompareWindow {
            from_ms,
            split_ms,
            until_ms,
            comparison,
        });
    }
    let example = Example {
        interpretation: INTERPRETATION,
        comparisons,
    };
    write_json(&example, out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::latency_example::METRIC;
    use crate::{grant_for, import_source, open, run as cli_run, SERVICE_UID};
    use serde_json::{json, Value};

    fn output(args: &[&str]) -> Result<Value, Box<dyn Error>> {
        let owned: Vec<String> = args.iter().copied().map(str::to_owned).collect();
        let mut bytes = Vec::new();
        cli_run(&owned, &mut bytes)?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    fn assert_matches_single_reads(
        comparison: &Value,
        bounds: [i64; 3],
    ) -> Result<(), Box<dyn Error>> {
        let [from_ms, split_ms, until_ms] = bounds;
        assert_eq!(comparison["from_ms"], from_ms);
        assert_eq!(comparison["split_ms"], split_ms);
        assert_eq!(comparison["until_ms"], until_ms);
        assert!(comparison.get("p99_seconds").is_none());

        let source = import_source()?;
        let grant = grant_for(METRIC)?;
        let root = tempfile::tempdir()?;
        let mut pool = open(root.path())?;
        let (a, b) = replay(&mut pool)?;

        for (side, lo, hi) in [("before", from_ms, split_ms), ("after", split_ms, until_ms)] {
            let reports = comparison[side]
                .as_array()
                .ok_or_else(|| format!("missing {side} array"))?;
            let expected = vec![
                serde_json::to_value(a.read(&source, &grant, &pool, lo, hi)?)?,
                serde_json::to_value(b.read(&source, &grant, &pool, lo, hi)?)?,
            ];
            assert_eq!(reports, &expected);
        }
        Ok(())
    }

    #[test]
    fn default_comparisons_match_single_reads_and_preserve_gaps() -> Result<(), Box<dyn Error>> {
        let report = output(&["--latency-compare"])?;
        assert!(report["interpretation"]
            .as_str()
            .is_some_and(|text| !text.is_empty()));
        assert!(report.get("p99_seconds").is_none());
        let comparisons = report["comparisons"]
            .as_array()
            .ok_or("missing comparisons")?;
        let [pod_a_split, pod_b_split, cross_gap] = comparisons.as_slice() else {
            return Err("expected three default comparisons".into());
        };

        for (comparison, bounds) in [
            (pod_a_split, [10, 16, 20]),
            (pod_b_split, [30, 36, 40]),
            (cross_gap, [10, 20, 40]),
        ] {
            assert_matches_single_reads(comparison, bounds)?;
        }

        // [10, 16, 20]: pod-a has a proven P99 estimate before the split and
        // preserves raw counts with insufficient_samples at the same watermark after.
        let a_before = &pod_a_split["before"][0];
        let a_after = &pod_a_split["after"][0];
        assert_eq!(a_before["service_uid"], SERVICE_UID);
        assert_eq!(a_before["pod_uid"], "pod-a");
        assert_eq!(a_before["watermark"]["committed_seq"], 1);
        assert_eq!(a_after["watermark"], a_before["watermark"]);
        assert_eq!(a_before["buckets"][0]["delta"], 50);
        assert_eq!(a_before["buckets"][1]["delta"], 51);
        assert_eq!(a_before["buckets"][2]["delta"], 51);
        assert_eq!(a_before["observation"]["status"], "interval");
        assert_eq!(a_before["observation"]["first_ms"], 11);
        assert_eq!(a_before["observation"]["last_ms"], 15);
        assert_eq!(a_before["observation"]["count"], 51);
        assert_eq!(a_before["observation"]["quantile"]["status"], "estimated");
        assert_eq!(
            a_after["observation"],
            json!({"status": "gap", "reason": "insufficient_samples"})
        );
        assert_eq!(a_after["buckets"][2]["samples"][0]["timestamp_ms"], 19);
        assert_eq!(a_after["buckets"][2]["samples"][0]["value"]["float"], 125.0);
        assert!(pod_a_split["before"][1]["watermark"].is_null());
        assert_eq!(
            pod_a_split["before"][1]["observation"],
            json!({"status": "gap", "reason": "unproven_membership"})
        );

        // [30, 36, 40]: pod-b has a proven P99 estimate before the split and
        // preserves raw counts with missing_bucket at the same watermark after.
        let b_before = &pod_b_split["before"][1];
        let b_after = &pod_b_split["after"][1];
        assert_eq!(b_before["service_uid"], SERVICE_UID);
        assert_eq!(b_before["pod_uid"], "pod-b");
        assert_eq!(b_before["watermark"]["committed_seq"], 1);
        assert_eq!(b_after["watermark"], b_before["watermark"]);
        assert_eq!(
            b_before["observation"],
            json!({
                "status": "interval",
                "first_ms": 31,
                "last_ms": 35,
                "count": 200,
                "quantile": {"status": "estimated", "p99_seconds": 0.875}
            })
        );
        assert_eq!(
            b_after["observation"],
            json!({"status": "gap", "reason": "missing_bucket"})
        );
        assert_eq!(b_after["buckets"][0]["samples"][0]["value"]["float"], 230.0);
        assert_eq!(b_after["buckets"][1]["samples"], json!([]));
        assert_eq!(b_after["buckets"][2]["samples"][0]["value"]["float"], 250.0);

        // [10, 20, 40]: pod-a is proven in [10, 20); [20, 40) crosses the [20, 30)
        // empty membership hole so neither backend fabricates continuity.
        let cross_before = &cross_gap["before"][0];
        assert_eq!(cross_before["watermark"]["committed_seq"], 1);
        assert_eq!(
            cross_before["observation"],
            json!({
                "status": "interval",
                "first_ms": 11,
                "last_ms": 19,
                "count": 100,
                "quantile": {"status": "estimated", "p99_seconds": 0.75}
            })
        );
        for backend in cross_gap["after"]
            .as_array()
            .ok_or("missing cross_gap after")?
        {
            assert!(backend["watermark"].is_null());
            assert_eq!(
                backend["observation"],
                json!({"status": "gap", "reason": "unproven_membership"})
            );
        }
        Ok(())
    }

    #[test]
    fn explicit_split_and_window_match_single_reads() -> Result<(), Box<dyn Error>> {
        for (args, bounds) in [
            (&["--latency-compare", "20"][..], [10, 20, 40]),
            (&["--latency-compare", "30"][..], [10, 30, 40]),
            (&["--latency-compare", "10", "30", "36"][..], [10, 30, 36]),
            (&["--latency-compare", "30", "35", "40"][..], [30, 35, 40]),
            (&["--latency-compare", "8", "25", "42"][..], [8, 25, 42]),
        ] {
            let report = output(args)?;
            let comparisons = report["comparisons"]
                .as_array()
                .ok_or("missing comparisons")?;
            let [comparison] = comparisons.as_slice() else {
                return Err("expected one comparison".into());
            };
            assert_matches_single_reads(comparison, bounds)?;
        }

        // Verify explicit split at 30 exposes missing_scrape on pod-b in [30, 40).
        let at_30 = output(&["--latency-compare", "30"])?;
        let comparison = &at_30["comparisons"][0];
        assert_eq!(
            comparison["before"][0]["observation"],
            json!({"status": "gap", "reason": "unproven_membership"})
        );
        assert_eq!(comparison["after"][1]["watermark"]["committed_seq"], 1);
        assert_eq!(
            comparison["after"][1]["observation"],
            json!({"status": "gap", "reason": "missing_scrape"})
        );

        // Verify explicit window [10, 30, 36] yields proven pod-b after the split.
        let at_10_30_36 = output(&["--latency-compare", "10", "30", "36"])?;
        assert_eq!(
            at_10_30_36["comparisons"][0]["after"][1]["observation"],
            json!({
                "status": "interval",
                "first_ms": 31,
                "last_ms": 35,
                "count": 200,
                "quantile": {"status": "estimated", "p99_seconds": 0.875}
            })
        );
        Ok(())
    }

    #[test]
    fn invalid_split_or_window_fails_closed_with_empty_stdout() {
        for bad in [
            &["--latency-compare", "10"][..],
            &["--latency-compare", "40"][..],
            &["--latency-compare", "8"][..],
            &["--latency-compare", "42"][..],
            &["--latency-compare", "bad"][..],
            &["--latency-compare", "10", "20"][..],
            &["--latency-compare", "10", "10", "20"][..],
            &["--latency-compare", "10", "20", "20"][..],
            &["--latency-compare", "10", "25", "20"][..],
            &["--latency-compare", "20", "15", "10"][..],
            &["--latency-compare", "7", "20", "40"][..],
            &["--latency-compare", "10", "20", "43"][..],
            &["--latency-compare", "10", "20", "30", "40"][..],
        ] {
            let owned: Vec<String> = bad.iter().copied().map(str::to_owned).collect();
            let mut out = Vec::new();
            assert!(
                cli_run(&owned, &mut out).is_err(),
                "expected error for {bad:?}"
            );
            assert!(out.is_empty(), "expected empty stdout for {bad:?}");
        }
    }
}
