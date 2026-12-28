// SPDX-License-Identifier: Apache-2.0
//! Explicit `--backend-health-compare [SPLIT_MS | FROM_MS SPLIT_MS UNTIL_MS]`
//! mode over the same disposable local tablet pool, committed request/error
//! counters, classic latency buckets and authorized Kubernetes history as
//! `--backend-health`. Calls `ServiceMetrics::compare_backend_health` across
//! adjacent half-open windows `[from_ms, split_ms)` and `[split_ms, until_ms)`.

use super::backend_health_example::{default_grants, replay, Fixture, DEFAULT_WINDOW};
use super::metrics::backend_health::BackendHealthComparison;
use super::{write_json, Budget, Grant, Pool, ServiceMetrics};
use serde::Serialize;
use std::error::Error;
use std::io::Write;

const DEFAULT_WINDOWS: [[i64; 3]; 3] = [[10, 25, 36], [30, 36, 40], [8, 25, 42]];

const INTERPRETATION: &str = "Historical backends are candidates, including unready Pods. \
    Each comparison calls compare_backend_health over adjacent half-open [from_ms, split_ms) \
    and [split_ms, until_ms) windows at one shared committed watermark on the same disposable \
    local tablet. Request and error counters (period_ms=4, phase_ms=2) and classic latency \
    buckets (period_ms=4, phase_ms=3) are scraped asynchronously; even equal sample bounds \
    or counts cannot establish that both sides observed the same batch of requests, attribute \
    traffic to the Service VIP, or produce a Service-level P99 rollup. Generations and gaps \
    are never spliced across Pod UIDs or unknown membership intervals: in [30, 36, 40], \
    pod-b has complete evidence before the split while [36, 40) lacks the le=1 bucket \
    (missing_bucket); in [8, 25, 42], pod-b lacks the le=1 scrape at 39 ms (missing_scrape) \
    while its committed counter deltas and error ratio remain available.";

#[derive(Serialize)]
struct CompareWindow<'a> {
    from_ms: i64,
    split_ms: i64,
    until_ms: i64,
    #[serde(flatten)]
    comparison: BackendHealthComparison<'a>,
}

#[derive(Serialize)]
struct Example<'a> {
    interpretation: &'static str,
    comparisons: Vec<CompareWindow<'a>>,
}

pub(super) fn default_window(split_ms: i64) -> [i64; 3] {
    [DEFAULT_WINDOW[0], split_ms, DEFAULT_WINDOW[1]]
}

fn write_comparisons(
    source: &ServiceMetrics<'_>,
    fixture: &Fixture,
    grants: &[Grant<'_>; 3],
    pool: &Pool,
    windows: &[[i64; 3]],
    out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let links = fixture.links();
    let mut comparisons = Vec::with_capacity(windows.len());
    for &[from_ms, split_ms, until_ms] in windows {
        let comparison = source
            .compare_backend_health(
                &fixture.counters,
                &links,
                grants.each_ref(),
                pool,
                [from_ms, split_ms, until_ms],
                Budget::MAX,
            )
            .map_err(|e| format!("backend health compare failed: {e:?}"))?;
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

pub(super) fn run(
    source: &ServiceMetrics<'_>,
    pool: &mut Pool,
    window: Option<[i64; 3]>,
    out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let grants = default_grants()?;
    let fixture = replay(pool)?;
    let windows: &[[i64; 3]] = match window.as_ref() {
        Some(bounds) => std::slice::from_ref(bounds),
        None => &DEFAULT_WINDOWS,
    };
    write_comparisons(source, &fixture, &grants, pool, windows, out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend_health_example::{COUNTER_PERIOD_MS, COUNTER_PHASE_MS};
    use crate::metrics::Error as MetricsError;
    use crate::{import_source, open, run as cli_run, SERVICE_UID, TABLET};
    use hourwing_tablet_contract::{Epoch, TabletStorageEngine};
    use serde_json::{json, Value};

    fn output(args: &[&str]) -> Result<Value, Box<dyn Error>> {
        let owned: Vec<String> = args.iter().copied().map(str::to_owned).collect();
        let mut bytes = Vec::new();
        cli_run(&owned, &mut bytes)?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    fn assert_matches_single_window_reads(
        comparison: &Value,
        bounds: [i64; 3],
    ) -> Result<(), Box<dyn Error>> {
        let [from_ms, split_ms, until_ms] = bounds;
        assert_eq!(comparison["from_ms"], from_ms);
        assert_eq!(comparison["split_ms"], split_ms);
        assert_eq!(comparison["until_ms"], until_ms);
        assert!(comparison.get("p99_seconds").is_none());

        let source = import_source()?;
        let grants = default_grants()?;
        let root = tempfile::tempdir()?;
        let mut pool = open(root.path())?;
        let fixture = replay(&mut pool)?;
        let links = fixture.links();

        let expected_before = source
            .read_backend_health(
                &fixture.counters,
                &links,
                grants.each_ref(),
                &pool,
                [from_ms, split_ms],
                Budget::MAX,
            )
            .map_err(|e| format!("before read failed: {e:?}"))?;
        let expected_after = source
            .read_backend_health(
                &fixture.counters,
                &links,
                grants.each_ref(),
                &pool,
                [split_ms, until_ms],
                Budget::MAX,
            )
            .map_err(|e| format!("after read failed: {e:?}"))?;
        assert_eq!(
            expected_before.requests.watermark,
            expected_after.requests.watermark
        );
        assert_eq!(
            comparison["before"],
            serde_json::to_value(&expected_before)?
        );
        assert_eq!(comparison["after"], serde_json::to_value(&expected_after)?);
        assert!(comparison["before"].get("p99_seconds").is_none());
        assert!(comparison["after"].get("p99_seconds").is_none());
        assert_eq!(comparison["before"]["counter_period_ms"], COUNTER_PERIOD_MS);
        assert_eq!(comparison["before"]["counter_phase_ms"], COUNTER_PHASE_MS);
        assert_eq!(comparison["after"]["counter_period_ms"], COUNTER_PERIOD_MS);
        assert_eq!(comparison["after"]["counter_phase_ms"], COUNTER_PHASE_MS);
        Ok(())
    }

    #[test]
    fn default_comparisons_cover_generation_change_one_sided_gaps_and_match_single_reads(
    ) -> Result<(), Box<dyn Error>> {
        let report = output(&["--backend-health-compare"])?;
        assert!(report["interpretation"]
            .as_str()
            .is_some_and(|text| !text.is_empty()));
        assert!(report.get("p99_seconds").is_none());
        let comparisons = report["comparisons"]
            .as_array()
            .ok_or("missing comparisons")?;
        let [generation_switch, pod_b_missing_bucket, full_window_gap] = comparisons.as_slice()
        else {
            return Err("expected three default comparisons".into());
        };

        for (comparison, bounds) in [
            (generation_switch, [10, 25, 36]),
            (pod_b_missing_bucket, [30, 36, 40]),
            (full_window_gap, [8, 25, 42]),
        ] {
            assert_matches_single_window_reads(comparison, bounds)?;
        }

        let watermark = &generation_switch["before"]["requests"]["watermark"];
        assert_eq!(watermark["epoch"], 1);
        assert_eq!(watermark["committed_seq"], 1);
        assert_eq!(
            &generation_switch["before"]["errors"]["watermark"],
            watermark
        );
        assert_eq!(
            &generation_switch["after"]["requests"]["watermark"],
            watermark
        );
        assert_eq!(
            &generation_switch["after"]["errors"]["watermark"],
            watermark
        );

        // [10, 25, 36]: pod-a before and pod-b after are separated by the
        // [20, 30) unknown membership hole without splicing across generations.
        let gen_before_segments = generation_switch["before"]["requests"]["segments"]
            .as_array()
            .ok_or("missing generation before segments")?;
        assert_eq!(gen_before_segments.len(), 2);
        assert_eq!(gen_before_segments[0]["status"], "known");
        assert_eq!(gen_before_segments[1]["status"], "unknown");
        assert_eq!(gen_before_segments[1]["from_ms"], 20);
        assert_eq!(gen_before_segments[1]["until_ms"], 25);

        let gen_before = &generation_switch["before"]["intervals"][0];
        assert_eq!(
            generation_switch["before"]["intervals"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert_eq!(gen_before["counters"]["service_uid"], SERVICE_UID);
        assert_eq!(gen_before["counters"]["pod_uid"], "pod-a");
        assert_eq!(gen_before["counters"]["from_ms"], 10);
        assert_eq!(gen_before["counters"]["until_ms"], 20);
        assert_eq!(
            gen_before["counters"]["observation"],
            json!({
                "status": "sampled",
                "evidence": {
                    "first_ms": 10,
                    "last_ms": 18,
                    "request_delta": 64,
                    "error_delta": 4,
                    "requests_per_second": 8000.0,
                    "error_ratio": 0.0625
                }
            })
        );
        assert_eq!(&gen_before["latency"]["watermark"], watermark);
        assert_eq!(gen_before["latency"]["service_uid"], SERVICE_UID);
        assert_eq!(gen_before["latency"]["pod_uid"], "pod-a");
        assert_eq!(gen_before["latency"]["buckets"][0]["delta"], 98);
        assert_eq!(gen_before["latency"]["buckets"][1]["delta"], 100);
        assert_eq!(gen_before["latency"]["buckets"][2]["delta"], 100);
        assert_eq!(
            gen_before["latency"]["observation"],
            json!({
                "status": "interval",
                "first_ms": 11,
                "last_ms": 19,
                "count": 100,
                "quantile": {"status": "estimated", "p99_seconds": 0.75}
            })
        );
        assert_eq!(gen_before["sample_bounds"], "different");
        assert_eq!(
            generation_switch["before"]["unproven_latency"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert_eq!(
            generation_switch["before"]["unproven_latency"][0]["pod_uid"],
            "pod-b"
        );
        assert!(generation_switch["before"]["unproven_latency"][0]["watermark"].is_null());
        assert_eq!(
            generation_switch["before"]["unproven_latency"][0]["observation"],
            json!({"status": "gap", "reason": "unproven_membership"})
        );

        let gen_after_segments = generation_switch["after"]["requests"]["segments"]
            .as_array()
            .ok_or("missing generation after segments")?;
        assert_eq!(gen_after_segments.len(), 2);
        assert_eq!(gen_after_segments[0]["status"], "unknown");
        assert_eq!(gen_after_segments[0]["from_ms"], 25);
        assert_eq!(gen_after_segments[0]["until_ms"], 30);
        assert_eq!(gen_after_segments[1]["status"], "known");

        let gen_after = &generation_switch["after"]["intervals"][0];
        assert_eq!(
            generation_switch["after"]["intervals"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert_eq!(gen_after["counters"]["service_uid"], SERVICE_UID);
        assert_eq!(gen_after["counters"]["pod_uid"], "pod-b");
        assert_eq!(gen_after["counters"]["from_ms"], 30);
        assert_eq!(gen_after["counters"]["until_ms"], 36);
        assert_eq!(
            gen_after["counters"]["observation"],
            json!({
                "status": "sampled",
                "evidence": {
                    "first_ms": 30,
                    "last_ms": 34,
                    "request_delta": 128,
                    "error_delta": 16,
                    "requests_per_second": 32000.0,
                    "error_ratio": 0.125
                }
            })
        );
        assert_eq!(&gen_after["latency"]["watermark"], watermark);
        assert_eq!(gen_after["latency"]["service_uid"], SERVICE_UID);
        assert_eq!(gen_after["latency"]["pod_uid"], "pod-b");
        assert_eq!(gen_after["latency"]["buckets"][0]["delta"], 192);
        assert_eq!(gen_after["latency"]["buckets"][1]["delta"], 200);
        assert_eq!(gen_after["latency"]["buckets"][2]["delta"], 200);
        assert_eq!(
            gen_after["latency"]["observation"],
            json!({
                "status": "interval",
                "first_ms": 31,
                "last_ms": 35,
                "count": 200,
                "quantile": {"status": "estimated", "p99_seconds": 0.875}
            })
        );
        assert_eq!(gen_after["sample_bounds"], "different");
        assert_eq!(
            generation_switch["after"]["unproven_latency"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert_eq!(
            generation_switch["after"]["unproven_latency"][0]["pod_uid"],
            "pod-a"
        );
        assert!(generation_switch["after"]["unproven_latency"][0]["watermark"].is_null());

        // [30, 36, 40]: pod-b has complete asynchronous evidence before the
        // split and a one-sided missing_bucket latency gap (empty le=1) after.
        let b_before = &pod_b_missing_bucket["before"]["intervals"][0];
        let b_after = &pod_b_missing_bucket["after"]["intervals"][0];
        assert_eq!(b_before["counters"]["pod_uid"], "pod-b");
        assert_eq!(b_before["sample_bounds"], "different");
        assert_eq!(
            b_before["latency"]["observation"],
            json!({
                "status": "interval",
                "first_ms": 31,
                "last_ms": 35,
                "count": 200,
                "quantile": {"status": "estimated", "p99_seconds": 0.875}
            })
        );
        assert_eq!(b_after["counters"]["service_uid"], SERVICE_UID);
        assert_eq!(b_after["counters"]["pod_uid"], "pod-b");
        assert_eq!(b_after["counters"]["from_ms"], 36);
        assert_eq!(b_after["counters"]["until_ms"], 40);
        assert_eq!(
            b_after["counters"]["observation"],
            json!({"status": "gap", "evidence": "insufficient_samples"})
        );
        let after_req_samples = pod_b_missing_bucket["after"]["requests"]["segments"][0]
            ["backends"][0]["samples"]
            .as_array()
            .ok_or("missing after request samples")?;
        assert_eq!(after_req_samples.len(), 1);
        assert_eq!(after_req_samples[0]["timestamp_ms"], 38);
        assert_eq!(after_req_samples[0]["value"], 266.0);
        let after_err_samples = pod_b_missing_bucket["after"]["errors"]["segments"][0]["backends"]
            [0]["samples"]
            .as_array()
            .ok_or("missing after error samples")?;
        assert_eq!(after_err_samples.len(), 1);
        assert_eq!(after_err_samples[0]["timestamp_ms"], 38);
        assert_eq!(after_err_samples[0]["value"], 33.0);
        assert_eq!(&b_after["latency"]["watermark"], watermark);
        assert_eq!(
            b_after["latency"]["observation"],
            json!({"status": "gap", "reason": "missing_bucket"})
        );
        let b_after_buckets = b_after["latency"]["buckets"]
            .as_array()
            .ok_or("missing pod-b after buckets")?;
        assert!(b_after_buckets
            .iter()
            .all(|b| b.get("delta") == Some(&Value::Null)));
        assert_eq!(b_after_buckets[0]["samples"][0]["timestamp_ms"], 39);
        assert_eq!(b_after_buckets[0]["samples"][0]["value"]["float"], 230.0);
        assert_eq!(b_after_buckets[1]["samples"], json!([]));
        assert_eq!(b_after_buckets[2]["samples"][0]["timestamp_ms"], 39);
        assert_eq!(b_after_buckets[2]["samples"][0]["value"]["float"], 250.0);
        assert_eq!(b_after["sample_bounds"], "incomplete");

        // [8, 25, 42]: full default window split inside the [20, 30) unknown
        // gap; pod-b retains committed counter deltas and error ratio while
        // latency reports missing_scrape at 39 ms.
        assert_eq!(
            full_window_gap["before"]["requests"]["segments"]
                .as_array()
                .map(Vec::len),
            Some(3)
        );
        assert_eq!(
            full_window_gap["after"]["requests"]["segments"]
                .as_array()
                .map(Vec::len),
            Some(3)
        );
        let full_after = &full_window_gap["after"]["intervals"][0];
        assert_eq!(full_after["counters"]["pod_uid"], "pod-b");
        assert_eq!(
            full_after["counters"]["observation"],
            json!({
                "status": "sampled",
                "evidence": {
                    "first_ms": 30,
                    "last_ms": 38,
                    "request_delta": 256,
                    "error_delta": 32,
                    "requests_per_second": 32000.0,
                    "error_ratio": 0.125
                }
            })
        );
        assert_eq!(&full_after["latency"]["watermark"], watermark);
        assert_eq!(
            full_after["latency"]["observation"],
            json!({"status": "gap", "reason": "missing_scrape"})
        );
        let full_after_buckets = full_after["latency"]["buckets"]
            .as_array()
            .ok_or("missing full after buckets")?;
        assert!(full_after_buckets
            .iter()
            .all(|b| b.get("delta") == Some(&Value::Null)));
        assert_eq!(
            full_after_buckets[1]["samples"]
                .as_array()
                .ok_or("missing le=1 samples")?
                .len(),
            2
        );
        assert_eq!(full_after_buckets[2]["samples"][2]["timestamp_ms"], 39);
        assert_eq!(full_after_buckets[2]["samples"][2]["value"]["float"], 250.0);
        assert_eq!(full_after["sample_bounds"], "incomplete");
        Ok(())
    }

    #[test]
    fn explicit_split_and_window_match_single_window_reads() -> Result<(), Box<dyn Error>> {
        for (args, bounds) in [
            (&["--backend-health-compare", "25"][..], [8, 25, 42]),
            (&["--backend-health-compare", "36"][..], [8, 36, 42]),
            (
                &["--backend-health-compare", "10", "16", "20"][..],
                [10, 16, 20],
            ),
            (
                &["--backend-health-compare", "10", "25", "36"][..],
                [10, 25, 36],
            ),
            (
                &["--backend-health-compare", "20", "25", "30"][..],
                [20, 25, 30],
            ),
        ] {
            let report = output(args)?;
            let comparisons = report["comparisons"]
                .as_array()
                .ok_or("missing comparisons")?;
            let [comparison] = comparisons.as_slice() else {
                return Err("expected one comparison".into());
            };
            assert_matches_single_window_reads(comparison, bounds)?;
        }

        // Split at 36 over [8, 42): both pod-a and pod-b are complete before,
        // while after exposes missing_bucket on pod-b with pod-a unproven.
        let at_36 = output(&["--backend-health-compare", "36"])?;
        let comparison_36 = &at_36["comparisons"][0];
        assert_eq!(
            comparison_36["before"]["intervals"]
                .as_array()
                .map(Vec::len),
            Some(2)
        );
        assert_eq!(comparison_36["before"]["unproven_latency"], json!([]));
        assert_eq!(
            comparison_36["after"]["intervals"][0]["latency"]["observation"],
            json!({"status": "gap", "reason": "missing_bucket"})
        );
        assert_eq!(
            comparison_36["after"]["unproven_latency"][0]["pod_uid"],
            "pod-a"
        );

        // Explicit [10, 16, 20]: pod-a has sampled counters and estimated P99
        // before, and insufficient_samples on both sides after.
        let pod_a_split = output(&["--backend-health-compare", "10", "16", "20"])?;
        let a_before = &pod_a_split["comparisons"][0]["before"]["intervals"][0];
        let a_after = &pod_a_split["comparisons"][0]["after"]["intervals"][0];
        assert_eq!(
            a_before["counters"]["observation"],
            json!({
                "status": "sampled",
                "evidence": {
                    "first_ms": 10,
                    "last_ms": 14,
                    "request_delta": 32,
                    "error_delta": 2,
                    "requests_per_second": 8000.0,
                    "error_ratio": 0.0625
                }
            })
        );
        assert_eq!(a_before["latency"]["observation"]["status"], "interval");
        assert_eq!(a_before["latency"]["observation"]["first_ms"], 11);
        assert_eq!(a_before["latency"]["observation"]["last_ms"], 15);
        assert_eq!(a_before["latency"]["observation"]["count"], 51);
        assert_eq!(
            a_before["latency"]["observation"]["quantile"]["status"],
            "estimated"
        );
        assert_eq!(a_before["sample_bounds"], "different");
        assert_eq!(
            a_after["counters"]["observation"],
            json!({"status": "gap", "evidence": "insufficient_samples"})
        );
        assert_eq!(
            a_after["latency"]["observation"],
            json!({"status": "gap", "reason": "insufficient_samples"})
        );
        assert_eq!(a_after["sample_bounds"], "incomplete");

        // Explicit [20, 25, 30]: both windows lie inside the unknown hole.
        let unknown_split = output(&["--backend-health-compare", "20", "25", "30"])?;
        for side in ["before", "after"] {
            let half = &unknown_split["comparisons"][0][side];
            assert_eq!(half["intervals"], json!([]));
            assert_eq!(half["requests"]["segments"][0]["status"], "unknown");
            assert_eq!(half["unproven_latency"].as_array().map(Vec::len), Some(2));
        }
        Ok(())
    }

    #[test]
    fn revoking_last_backend_grant_fails_closed_with_empty_stdout() -> Result<(), Box<dyn Error>> {
        let source = import_source()?;
        let root = tempfile::tempdir()?;
        let mut pool = open(root.path())?;
        let fixture = replay(&mut pool)?;
        let links = fixture.links();
        let full = default_grants()?;

        for fenced in [false, true] {
            if fenced {
                pool.fence_tablet(TABLET, Epoch(2))?;
                assert_eq!(
                    source.compare_backend_health(
                        &fixture.counters,
                        &links,
                        full.each_ref(),
                        &pool,
                        [8, 25, 42],
                        Budget::MAX,
                    ),
                    Err(MetricsError::Unavailable)
                );
                for split in [7, 8, 42, 43] {
                    assert_eq!(
                        source.compare_backend_health(
                            &fixture.counters,
                            &links,
                            full.each_ref(),
                            &pool,
                            [8, split, 42],
                            Budget::MAX,
                        ),
                        Err(MetricsError::InvalidInput)
                    );
                }
                let mut out = Vec::new();
                assert!(write_comparisons(
                    &source,
                    &fixture,
                    &full,
                    &pool,
                    &DEFAULT_WINDOWS,
                    &mut out
                )
                .is_err());
                assert!(out.is_empty());
            }

            for i in 0..3 {
                let mut revoked = default_grants()?;
                let removed = revoked[i]
                    .generations
                    .get_mut(SERVICE_UID)
                    .is_some_and(|pods| pods.remove("pod-b"));
                assert!(removed);
                assert_eq!(
                    source.compare_backend_health(
                        &fixture.counters,
                        &links[..1],
                        revoked.each_ref(),
                        &pool,
                        [8, 25, 42],
                        Budget::MAX,
                    ),
                    Err(MetricsError::Forbidden)
                );
                assert_eq!(
                    source.compare_backend_health(
                        &fixture.counters,
                        &links,
                        revoked.each_ref(),
                        &pool,
                        [8, 25, 42],
                        Budget::MAX,
                    ),
                    Err(MetricsError::Forbidden)
                );
                let mut out = Vec::new();
                assert!(write_comparisons(
                    &source,
                    &fixture,
                    &revoked,
                    &pool,
                    &DEFAULT_WINDOWS,
                    &mut out,
                )
                .is_err());
                assert!(out.is_empty());
                let mut late_out = Vec::new();
                assert!(write_comparisons(
                    &source,
                    &fixture,
                    &revoked,
                    &pool,
                    &[[10, 16, 20], [30, 36, 40]],
                    &mut late_out,
                )
                .is_err());
                assert!(late_out.is_empty());
            }
        }
        Ok(())
    }

    #[test]
    fn invalid_split_or_window_fails_closed_with_empty_stdout() {
        for bad in [
            &["--backend-health-compare", "8"][..],
            &["--backend-health-compare", "42"][..],
            &["--backend-health-compare", "7"][..],
            &["--backend-health-compare", "43"][..],
            &["--backend-health-compare", "bad"][..],
            &["--backend-health-compare", "10", "20"][..],
            &["--backend-health-compare", "10", "10", "20"][..],
            &["--backend-health-compare", "10", "20", "20"][..],
            &["--backend-health-compare", "10", "25", "20"][..],
            &["--backend-health-compare", "20", "15", "10"][..],
            &["--backend-health-compare", "7", "25", "42"][..],
            &["--backend-health-compare", "8", "25", "43"][..],
            &["--backend-health-compare", "8", "bad", "42"][..],
            &["--backend-health-compare", "10", "20", "30", "40"][..],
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
