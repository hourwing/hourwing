// SPDX-License-Identifier: Apache-2.0
//! Explicit `--backend-health [FROM_MS UNTIL_MS]` mode over the same
//! disposable local tablet pool, authorized Kubernetes history and classic
//! latency buckets as `--latency`, augmented with committed request and error
//! counters. Calls `ServiceMetrics::read_backend_health` directly.

use super::latency_example::{self, Histogram, StagedHistograms};
use super::metrics::backend_health::BackendHealth;
use super::metrics::counters::{CounterLink, Source};
use super::metrics::latency::LatencyLink;
use super::{
    commit, grant_for, template_labels, write_json, Budget, Grant, Pool, ServiceMetrics, OWNER,
    SERVICE_UID, TABLET,
};
use hourwing_tablet_contract::{CanonicalLabel, OriginSeq, SampleValue, SeriesId, SlotId};
use serde::Serialize;
use std::collections::BTreeMap;
use std::error::Error;
use std::io::Write;

pub(super) const DEFAULT_WINDOW: [i64; 2] = [8, 42];
const REQUESTS_METRIC: &str = "http_requests_total";
const ERRORS_METRIC: &str = "http_errors_total";
pub(super) const COUNTER_PERIOD_MS: i64 = 4;
pub(super) const COUNTER_PHASE_MS: i64 = 2;
const INCARNATION_LABEL: &str = "counter_run";

const INTERPRETATION: &str = "Historical backends are candidates, including unready Pods. \
    Calls read_backend_health over one half-open [from_ms, until_ms) window at one shared \
    committed watermark on the same disposable local tablet. Request and error counters \
    (period_ms=4, phase_ms=2) and classic latency buckets (period_ms=4, phase_ms=3) are \
    scraped asynchronously; even equal sample bounds or counts cannot establish that both \
    sides observed the same batch of requests, attribute traffic to the Service VIP, or \
    produce a Service-level P99 rollup. Gaps stay local to a Pod UID, membership segment, \
    and metric side: in [30, 40), pod-b lacks the le=1 bucket sample at 39 ms \
    (missing_scrape), leaving its latency deltas and P99 unknown while its committed \
    request/error deltas and error ratio remain available.";

type CounterScrape = (i64, u32, u32);

pub(super) struct Fixture {
    pub(super) counters: CounterLink<'static>,
    pub(super) histograms: [Histogram; 2],
}

impl Fixture {
    pub(super) fn links(&self) -> [LatencyLink<'_>; 2] {
        [self.histograms[0].link(), self.histograms[1].link()]
    }
}

#[derive(Serialize)]
struct Example<'a> {
    interpretation: &'static str,
    from_ms: i64,
    until_ms: i64,
    #[serde(flatten)]
    health: BackendHealth<'a>,
}

pub(super) fn default_grants() -> Result<[Grant<'static>; 3], Box<dyn Error>> {
    Ok([
        grant_for(REQUESTS_METRIC)?,
        grant_for(ERRORS_METRIC)?,
        grant_for(latency_example::METRIC)?,
    ])
}

pub(super) fn replay(pool: &mut Pool) -> Result<Fixture, Box<dyn Error>> {
    let StagedHistograms {
        histograms,
        mut defs,
        mut samples,
    } = latency_example::stage(pool)?;
    let mut base = template_labels()?;
    base.retain(|label| label.name != "__name__");
    base.push(CanonicalLabel::new("service_uid", SERVICE_UID)?);

    let mut allocate_counter =
        |metric: &str, pod_uid: &str, counter_run: &str| -> Result<SeriesId, Box<dyn Error>> {
            let mut labels = base.clone();
            labels.push(CanonicalLabel::new("__name__", metric)?);
            labels.push(CanonicalLabel::new(INCARNATION_LABEL, counter_run)?);
            labels.push(CanonicalLabel::new("pod_uid", pod_uid)?);
            labels.sort_unstable();
            let (def, _) =
                pool.allocate_series(TABLET, OWNER.scope, SlotId(1), labels, OriginSeq::ZERO)?;
            let series_id = def.series_id;
            defs.push(def);
            Ok(series_id)
        };

    let mut sources = BTreeMap::new();
    let schedules: [&[CounterScrape]; 2] = [
        &[(10, 20, 1), (14, 52, 3), (18, 84, 5)],
        &[(30, 10, 1), (34, 138, 17), (38, 266, 33)],
    ];
    for (histogram, scrapes) in histograms.iter().zip(schedules) {
        let pod_uid = histogram.pod_uid();
        let counter_run = histogram.counter_run();
        let requests = allocate_counter(REQUESTS_METRIC, pod_uid, counter_run)?;
        let errors = allocate_counter(ERRORS_METRIC, pod_uid, counter_run)?;
        for &(ms, req_count, err_count) in scrapes {
            samples.push((requests, ms, SampleValue::Float(f64::from(req_count))));
            samples.push((errors, ms, SampleValue::Float(f64::from(err_count))));
        }
        sources.insert(
            (SERVICE_UID, pod_uid),
            Source {
                requests,
                errors,
                incarnation: (INCARNATION_LABEL, counter_run),
            },
        );
    }

    commit(pool, defs, samples)?;
    Ok(Fixture {
        counters: CounterLink {
            owner: OWNER,
            tablet: TABLET,
            requests: REQUESTS_METRIC,
            errors: ERRORS_METRIC,
            period_ms: COUNTER_PERIOD_MS,
            phase_ms: COUNTER_PHASE_MS,
            sources,
        },
        histograms,
    })
}

fn write_health(
    source: &ServiceMetrics<'_>,
    fixture: &Fixture,
    grants: &[Grant<'_>; 3],
    pool: &Pool,
    window: [i64; 2],
    out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let links = fixture.links();
    let health = source
        .read_backend_health(
            &fixture.counters,
            &links,
            grants.each_ref(),
            pool,
            window,
            Budget::MAX,
        )
        .map_err(|e| format!("backend health read failed: {e:?}"))?;
    let example = Example {
        interpretation: INTERPRETATION,
        from_ms: window[0],
        until_ms: window[1],
        health,
    };
    write_json(&example, out)
}

pub(super) fn run(
    source: &ServiceMetrics<'_>,
    pool: &mut Pool,
    window: [i64; 2],
    out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let grants = default_grants()?;
    let fixture = replay(pool)?;
    write_health(source, &fixture, &grants, pool, window, out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Error as MetricsError;
    use crate::{import_source, open, run as cli_run};
    use hourwing_tablet_contract::{Epoch, TabletStorageEngine};
    use serde_json::{json, Value};

    fn output(args: &[&str]) -> Result<Value, Box<dyn Error>> {
        let owned: Vec<String> = args.iter().copied().map(str::to_owned).collect();
        let mut bytes = Vec::new();
        cli_run(&owned, &mut bytes)?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    fn histogram_for<'a>(
        fixture: &'a Fixture,
        pod_uid: &str,
    ) -> Result<&'a Histogram, Box<dyn Error>> {
        fixture
            .histograms
            .iter()
            .find(|h| h.pod_uid() == pod_uid)
            .ok_or_else(|| format!("missing histogram for {pod_uid}").into())
    }

    fn assert_matches_standalone_reads(
        report: &Value,
        window: [i64; 2],
    ) -> Result<(), Box<dyn Error>> {
        let [from_ms, until_ms] = window;
        assert_eq!(report["from_ms"], from_ms);
        assert_eq!(report["until_ms"], until_ms);
        assert!(report.get("p99_seconds").is_none());
        assert!(report["interpretation"]
            .as_str()
            .is_some_and(|text| !text.is_empty()));

        let source = import_source()?;
        let grants = default_grants()?;
        let root = tempfile::tempdir()?;
        let mut pool = open(root.path())?;
        let fixture = replay(&mut pool)?;

        let raw_requests = source
            .read(&grants[0], &pool, from_ms, until_ms, Budget::MAX)
            .map_err(|e| format!("requests read failed: {e:?}"))?;
        let raw_errors = source
            .read(&grants[1], &pool, from_ms, until_ms, Budget::MAX)
            .map_err(|e| format!("errors read failed: {e:?}"))?;
        assert_eq!(raw_requests.watermark, raw_errors.watermark);
        assert_eq!(report["requests"], serde_json::to_value(&raw_requests)?);
        assert_eq!(report["errors"], serde_json::to_value(&raw_errors)?);

        let plain_counters = source
            .read_counters(
                &fixture.counters,
                [&grants[0], &grants[1]],
                &pool,
                from_ms,
                until_ms,
                Budget::MAX,
            )
            .map_err(|e| format!("counters read failed: {e:?}"))?;
        assert_eq!(
            report["requests"],
            serde_json::to_value(&plain_counters.requests)?
        );
        assert_eq!(
            report["errors"],
            serde_json::to_value(&plain_counters.errors)?
        );
        assert_eq!(report["counter_period_ms"], plain_counters.period_ms);
        assert_eq!(report["counter_phase_ms"], plain_counters.phase_ms);

        let intervals = report["intervals"].as_array().ok_or("missing intervals")?;
        assert_eq!(intervals.len(), plain_counters.intervals.len());
        for (interval, expected_counter) in intervals.iter().zip(&plain_counters.intervals) {
            assert_eq!(
                interval["counters"],
                serde_json::to_value(expected_counter)?
            );
            let histogram = histogram_for(&fixture, expected_counter.pod_uid)?;
            let expected_latency = histogram.read(
                &source,
                &grants[2],
                &pool,
                expected_counter.from_ms,
                expected_counter.until_ms,
            )?;
            assert_eq!(expected_latency.watermark, Some(raw_requests.watermark));
            assert_eq!(
                interval["latency"],
                serde_json::to_value(&expected_latency)?
            );
        }

        let unproven = report["unproven_latency"]
            .as_array()
            .ok_or("missing unproven_latency")?;
        for entry in unproven {
            let pod_uid = entry["pod_uid"]
                .as_str()
                .ok_or("missing unproven pod_uid")?;
            let histogram = histogram_for(&fixture, pod_uid)?;
            let expected_unproven =
                histogram.read(&source, &grants[2], &pool, from_ms, until_ms)?;
            assert!(entry["watermark"].is_null());
            assert_eq!(
                entry["observation"],
                json!({"status": "gap", "reason": "unproven_membership"})
            );
            assert_eq!(entry, &serde_json::to_value(&expected_unproven)?);
        }
        Ok(())
    }

    #[test]
    fn default_backend_health_matches_raw_and_split_readers_and_preserves_one_sided_gap(
    ) -> Result<(), Box<dyn Error>> {
        let report = output(&["--backend-health"])?;
        assert_matches_standalone_reads(&report, DEFAULT_WINDOW)?;

        let watermark = &report["requests"]["watermark"];
        assert_eq!(watermark["epoch"], 1);
        assert_eq!(watermark["committed_seq"], 1);
        assert_eq!(&report["errors"]["watermark"], watermark);
        assert_eq!(report["counter_period_ms"], COUNTER_PERIOD_MS);
        assert_eq!(report["counter_phase_ms"], COUNTER_PHASE_MS);
        assert_eq!(report["unproven_latency"], json!([]));

        let req_segments = report["requests"]["segments"]
            .as_array()
            .ok_or("missing request segments")?;
        let err_segments = report["errors"]["segments"]
            .as_array()
            .ok_or("missing error segments")?;
        assert_eq!(req_segments.len(), 5);
        assert_eq!(err_segments.len(), 5);
        for (segments, expected_samples) in [
            (
                req_segments,
                [
                    [(10, 20.0), (14, 52.0), (18, 84.0)],
                    [(30, 10.0), (34, 138.0), (38, 266.0)],
                ],
            ),
            (
                err_segments,
                [
                    [(10, 1.0), (14, 3.0), (18, 5.0)],
                    [(30, 1.0), (34, 17.0), (38, 33.0)],
                ],
            ),
        ] {
            for idx in [0, 2, 4] {
                assert_eq!(segments[idx]["status"], "unknown");
            }
            for ((idx, uid), expected) in [(1, "pod-a"), (3, "pod-b")]
                .into_iter()
                .zip(expected_samples)
            {
                assert_eq!(segments[idx]["status"], "known");
                assert_eq!(segments[idx]["service_uid"], SERVICE_UID);
                let backend = &segments[idx]["backends"][0];
                assert_eq!(backend["pod_uid"], uid);
                assert_eq!(backend["evidence"], "observed");
                let samples = backend["samples"].as_array().ok_or("missing raw samples")?;
                assert_eq!(samples.len(), expected.len());
                for (sample, (ms, value)) in samples.iter().zip(expected) {
                    assert_eq!(sample["timestamp_ms"], ms);
                    assert_eq!(sample["value"], value);
                }
            }
        }

        let intervals = report["intervals"].as_array().ok_or("missing intervals")?;
        let [pod_a, pod_b] = intervals.as_slice() else {
            return Err("expected two backend health intervals".into());
        };

        // pod-a in [10, 20): both counter and latency evidence are complete,
        // with distinct asynchronous scrape bounds [10, 18] vs [11, 19].
        assert_eq!(pod_a["counters"]["service_uid"], SERVICE_UID);
        assert_eq!(pod_a["counters"]["pod_uid"], "pod-a");
        assert_eq!(pod_a["counters"]["from_ms"], 10);
        assert_eq!(pod_a["counters"]["until_ms"], 20);
        assert_eq!(
            pod_a["counters"]["observation"],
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
        assert_eq!(&pod_a["latency"]["watermark"], watermark);
        assert_eq!(pod_a["latency"]["service_uid"], SERVICE_UID);
        assert_eq!(pod_a["latency"]["pod_uid"], "pod-a");
        assert_eq!(pod_a["latency"]["from_ms"], 10);
        assert_eq!(pod_a["latency"]["until_ms"], 20);
        assert_eq!(pod_a["latency"]["buckets"][0]["delta"], 98);
        assert_eq!(pod_a["latency"]["buckets"][1]["delta"], 100);
        assert_eq!(pod_a["latency"]["buckets"][2]["delta"], 100);
        assert_eq!(
            pod_a["latency"]["observation"],
            json!({
                "status": "interval",
                "first_ms": 11,
                "last_ms": 19,
                "count": 100,
                "quantile": {"status": "estimated", "p99_seconds": 0.75}
            })
        );
        assert_eq!(pod_a["sample_bounds"], "different");

        // pod-b in [30, 40): latency misses the le=1 sample at 39 ms
        // (missing_scrape) while committed counters stay usable on the same cut.
        assert_eq!(pod_b["counters"]["service_uid"], SERVICE_UID);
        assert_eq!(pod_b["counters"]["pod_uid"], "pod-b");
        assert_eq!(pod_b["counters"]["from_ms"], 30);
        assert_eq!(pod_b["counters"]["until_ms"], 40);
        assert_eq!(
            pod_b["counters"]["observation"],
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
        assert_eq!(&pod_b["latency"]["watermark"], watermark);
        assert_eq!(pod_b["latency"]["service_uid"], SERVICE_UID);
        assert_eq!(pod_b["latency"]["pod_uid"], "pod-b");
        assert_eq!(pod_b["latency"]["from_ms"], 30);
        assert_eq!(pod_b["latency"]["until_ms"], 40);
        assert_eq!(
            pod_b["latency"]["observation"],
            json!({"status": "gap", "reason": "missing_scrape"})
        );
        let buckets = pod_b["latency"]["buckets"]
            .as_array()
            .ok_or("missing pod-b latency buckets")?;
        assert!(buckets.iter().all(|b| b.get("delta") == Some(&Value::Null)));
        assert_eq!(
            buckets[1]["samples"]
                .as_array()
                .ok_or("missing le=1 samples")?
                .len(),
            2
        );
        assert_eq!(buckets[2]["samples"][2]["timestamp_ms"], 39);
        assert_eq!(buckets[2]["samples"][2]["value"]["float"], 250.0);
        assert_eq!(pod_b["sample_bounds"], "incomplete");
        Ok(())
    }

    #[test]
    fn explicit_subwindows_match_standalone_reads_and_preserve_unproven_latency(
    ) -> Result<(), Box<dyn Error>> {
        let b_complete = output(&["--backend-health", "30", "36"])?;
        assert_matches_standalone_reads(&b_complete, [30, 36])?;
        assert_eq!(b_complete["intervals"].as_array().map(Vec::len), Some(1));
        assert_eq!(b_complete["intervals"][0]["counters"]["pod_uid"], "pod-b");
        assert_eq!(
            b_complete["intervals"][0]["counters"]["observation"],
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
        assert_eq!(
            b_complete["intervals"][0]["latency"]["observation"],
            json!({
                "status": "interval",
                "first_ms": 31,
                "last_ms": 35,
                "count": 200,
                "quantile": {"status": "estimated", "p99_seconds": 0.875}
            })
        );
        assert_eq!(b_complete["intervals"][0]["sample_bounds"], "different");
        assert_eq!(
            b_complete["unproven_latency"].as_array().map(Vec::len),
            Some(1)
        );
        assert_eq!(b_complete["unproven_latency"][0]["pod_uid"], "pod-a");

        let unknown_gap = output(&["--backend-health", "20", "30"])?;
        assert_matches_standalone_reads(&unknown_gap, [20, 30])?;
        assert_eq!(unknown_gap["intervals"], json!([]));
        assert_eq!(unknown_gap["requests"]["segments"][0]["status"], "unknown");
        assert_eq!(
            unknown_gap["unproven_latency"].as_array().map(Vec::len),
            Some(2)
        );

        let a_partial = output(&["--backend-health", "10", "15"])?;
        assert_matches_standalone_reads(&a_partial, [10, 15])?;
        assert_eq!(
            a_partial["intervals"][0]["counters"]["observation"]["status"],
            "sampled"
        );
        assert_eq!(
            a_partial["intervals"][0]["latency"]["observation"],
            json!({"status": "gap", "reason": "insufficient_samples"})
        );
        assert_eq!(a_partial["intervals"][0]["sample_bounds"], "incomplete");
        assert_eq!(a_partial["unproven_latency"][0]["pod_uid"], "pod-b");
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
                    source.read_backend_health(
                        &fixture.counters,
                        &links,
                        full.each_ref(),
                        &pool,
                        DEFAULT_WINDOW,
                        Budget::MAX,
                    ),
                    Err(MetricsError::Unavailable)
                );
                let mut out = Vec::new();
                assert!(
                    write_health(&source, &fixture, &full, &pool, DEFAULT_WINDOW, &mut out)
                        .is_err()
                );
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
                    source.read_backend_health(
                        &fixture.counters,
                        &links,
                        revoked.each_ref(),
                        &pool,
                        DEFAULT_WINDOW,
                        Budget::MAX,
                    ),
                    Err(MetricsError::Forbidden)
                );
                let mut out = Vec::new();
                assert!(
                    write_health(&source, &fixture, &revoked, &pool, DEFAULT_WINDOW, &mut out)
                        .is_err()
                );
                assert!(out.is_empty());
            }
        }
        Ok(())
    }

    #[test]
    fn invalid_args_or_out_of_grant_window_fail_closed_with_empty_stdout() {
        for bad in [
            &["--backend-health", "10"][..],
            &["--backend-health", "bad", "40"][..],
            &["--backend-health", "10", "bad"][..],
            &["--backend-health", "10", "10"][..],
            &["--backend-health", "40", "30"][..],
            &["--backend-health", "7", "42"][..],
            &["--backend-health", "8", "43"][..],
            &["--backend-health", "10", "20", "30"][..],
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
