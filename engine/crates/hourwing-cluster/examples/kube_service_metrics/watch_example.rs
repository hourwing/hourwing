// SPDX-License-Identifier: Apache-2.0
//! Explicit `--watch-example [FROM_MS UNTIL_MS]` mode for raw scalar reads in
//! `kube_service_metrics`.
//!
//! Calls `ServiceMetrics::import_watch` and `ServiceMetrics::read` directly
//! over the existing Pod and Service LIST/WATCH captures under a fixed host
//! grant, issuer and shared sample clock, reusing the same disposable local
//! `PersistentTabletPool`, UID-less scalar series and committed points as the
//! default snapshot mode.
//!
//! Each segment reports only actual committed points or missing evidence.
//! Gap points remain unattributed; IP reuse and unready endpoints never bridge
//! `svc-a`/`pod-a` and `svc-b`/`pod-b`; nothing here infers VIP traffic or
//! fills missing evidence.

use super::metrics::watch::{Capture, Limits, Source};
use super::{replay, write_json, Budget, Grant, Pool, ServiceMetrics, OWNER, TABLET};
use hourwing_tablet_contract::TimeRange;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::io::Write;

pub(super) const DEFAULT_WINDOW: [i64; 2] = [8, 42];
const ISSUER: &str = "local";
const SAMPLE_CLOCK: &str = "tablet-clock";
const METRIC: &str = "http_requests_total";
const SERVICE_WATCH: &[u8] = include_bytes!("../kube_service_watch/capture.json");
const POD_WATCH: &[u8] = include_bytes!("../kube_entity_watch/capture.json");

fn capture(bytes: &[u8]) -> Capture<'static, '_> {
    Capture {
        source: Source {
            owner: OWNER,
            issuer: ISSUER,
        },
        sample_clock: SAMPLE_CLOCK,
        bytes,
    }
}

fn import_source() -> Result<ServiceMetrics<'static>, Box<dyn Error>> {
    ServiceMetrics::import_watch(capture(SERVICE_WATCH), capture(POD_WATCH), Limits::MAX)
        .map_err(|e| format!("watch capture rejected: {e:?}").into())
}

fn watch_grant() -> Result<Grant<'static>, Box<dyn Error>> {
    Ok(Grant {
        owner: OWNER,
        tablet: TABLET,
        window: TimeRange::half_open(DEFAULT_WINDOW[0], DEFAULT_WINDOW[1])?,
        service: "checkout",
        tcp_vip: "10.96.0.42:80".parse()?,
        generations: BTreeMap::from([
            ("svc-a", BTreeSet::from(["pod-a"])),
            ("svc-b", BTreeSet::from(["pod-b"])),
        ]),
        metric: METRIC,
    })
}

fn write_read(
    source: &ServiceMetrics<'_>,
    grant: &Grant<'_>,
    pool: &Pool,
    [from_ms, until_ms]: [i64; 2],
    out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let report = source
        .read(grant, pool, from_ms, until_ms, Budget::MAX)
        .map_err(|e| format!("watch read failed: {e:?}"))?;
    write_json(&report, out)
}

pub(super) fn run(
    pool: &mut Pool,
    window: [i64; 2],
    out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let source = import_source()?;
    let grant = watch_grant()?;
    replay(pool)?;
    write_read(&source, &grant, pool, window, out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::{Error as MetricsError, Members};
    use crate::{open, run as cli_run};
    use hourwing_tablet_contract::{Epoch, ReadWatermark, ScopeId, TabletSeq};
    use serde_json::{json, Value};

    fn output(args: &[&str]) -> Result<Value, Box<dyn Error>> {
        let owned: Vec<String> = args.iter().copied().map(str::to_owned).collect();
        let mut bytes = Vec::new();
        cli_run(&owned, &mut bytes)?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    fn assert_cli_rejected(args: &[&str]) {
        let owned: Vec<String> = args.iter().copied().map(str::to_owned).collect();
        let mut bytes = Vec::new();
        assert!(
            cli_run(&owned, &mut bytes).is_err(),
            "args {args:?} should fail"
        );
        assert!(bytes.is_empty(), "args {args:?} must emit no output");
    }

    fn segment_bounds(report: &Value) -> Result<Vec<(i64, i64)>, Box<dyn Error>> {
        let segments = report["segments"]
            .as_array()
            .ok_or("missing segments array")?;
        segments
            .iter()
            .map(|segment| {
                let from = segment["from_ms"].as_i64().ok_or("missing from_ms")?;
                let until = segment["until_ms"].as_i64().ok_or("missing until_ms")?;
                Ok((from, until))
            })
            .collect()
    }

    fn attributed_samples(
        report: &Value,
    ) -> Result<Vec<(String, String, i64, f64)>, Box<dyn Error>> {
        let segments = report["segments"]
            .as_array()
            .ok_or("missing segments array")?;
        let mut out = Vec::new();
        for segment in segments {
            if segment["status"] != "known" {
                continue;
            }
            let service_uid = segment["service_uid"]
                .as_str()
                .ok_or("missing service_uid")?;
            let backends = segment["backends"]
                .as_array()
                .ok_or("missing backends array")?;
            for backend in backends {
                if backend["evidence"] != "observed" {
                    continue;
                }
                let pod_uid = backend["pod_uid"].as_str().ok_or("missing pod_uid")?;
                let samples = backend["samples"]
                    .as_array()
                    .ok_or("missing samples array")?;
                for sample in samples {
                    let ts = sample["timestamp_ms"]
                        .as_i64()
                        .ok_or("missing timestamp_ms")?;
                    let value = sample["value"].as_f64().ok_or("missing value")?;
                    out.push((service_uid.to_owned(), pod_uid.to_owned(), ts, value));
                }
            }
        }
        Ok(out)
    }

    #[test]
    fn watch_example_matches_direct_import_watch_and_read() -> Result<(), Box<dyn Error>> {
        let default_json = output(&["--watch-example"])?;
        let explicit_json = output(&["--watch-example", "8", "42"])?;
        assert_eq!(default_json, explicit_json);

        // Cross-check directly against the tests/kube_service_metrics/watch.rs
        // ServiceMetrics::import_watch + read path over the unchanged replay fixture.
        let source =
            ServiceMetrics::import_watch(capture(SERVICE_WATCH), capture(POD_WATCH), Limits::MAX)
                .map_err(|e| format!("direct watch import failed: {e:?}"))?;
        let grant = watch_grant()?;
        let root = tempfile::tempdir()?;
        let mut pool = open(root.path())?;
        replay(&mut pool)?;
        let direct = source
            .read(&grant, &pool, 8, 42, Budget::MAX)
            .map_err(|e| format!("direct watch read failed: {e:?}"))?;
        assert_eq!(default_json, serde_json::to_value(&direct)?);

        assert_eq!(
            direct.watermark,
            ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
        );
        assert_eq!(direct.at(7), None);
        assert_eq!(direct.at(42), None);
        for gap_ms in [8, 10, 15, 20, 29, 33, 36, 40, 41] {
            assert_eq!(direct.at(gap_ms), Some(&Members::Unknown), "at {gap_ms}");
        }
        let Some(Members::Known {
            service_uid,
            inferred_via,
            backends,
        }) = direct.at(39)
        else {
            return Err("expected witnessed empty set at 39".into());
        };
        assert_eq!(*service_uid, "svc-b");
        assert_eq!(*inferred_via, "endpoint_slice");
        assert!(backends.is_empty());

        assert_eq!(default_json["scope"], 2);
        assert_eq!(default_json["cluster"], "east");
        assert_eq!(default_json["namespace"], "prod");
        assert_eq!(default_json["tablet"], 1);
        assert_eq!(default_json["service"], "checkout");
        assert_eq!(default_json["tcp_vip"], "10.96.0.42:80");
        assert_eq!(default_json["metric"], METRIC);
        assert_eq!(
            default_json["watermark"],
            json!({"epoch": 1, "committed_seq": 1})
        );
        assert_eq!(
            segment_bounds(&default_json)?,
            vec![
                (8, 16),
                (16, 20),
                (20, 30),
                (30, 33),
                (33, 37),
                (37, 40),
                (40, 42),
            ]
        );
        assert_eq!(
            attributed_samples(&default_json)?,
            vec![
                ("svc-a".to_owned(), "pod-a".to_owned(), 19, 42.0),
                ("svc-b".to_owned(), "pod-b".to_owned(), 30, 1.0),
            ]
        );

        let segments = default_json["segments"]
            .as_array()
            .ok_or("missing segments array")?;
        assert_eq!(segments[0]["status"], "unknown");
        assert_eq!(segments[1]["service_uid"], "svc-a");
        assert_eq!(segments[1]["inferred_via"], "endpoint_slice");
        assert_eq!(segments[1]["backends"][0]["pod_uid"], "pod-a");
        assert_eq!(segments[1]["backends"][0]["evidence"], "observed");
        assert_eq!(
            segments[1]["backends"][0]["samples"][0]["origin"]["tablet_seq"],
            1
        );
        assert_eq!(segments[2]["status"], "unknown");
        assert_eq!(segments[3]["service_uid"], "svc-b");
        assert_eq!(segments[3]["inferred_via"], "endpoint_slice");
        assert_eq!(segments[3]["backends"][0]["pod_uid"], "pod-b");
        assert_eq!(segments[3]["backends"][0]["evidence"], "observed");
        assert_eq!(
            segments[3]["backends"][0]["samples"][0]["origin"]["tablet_seq"],
            1
        );
        assert_eq!(segments[4]["status"], "unknown");
        assert_eq!(segments[5]["status"], "known");
        assert_eq!(segments[5]["service_uid"], "svc-b");
        assert_eq!(segments[5]["inferred_via"], "endpoint_slice");
        assert_eq!(segments[5]["backends"], json!([]));
        assert_eq!(segments[6]["status"], "unknown");
        Ok(())
    }

    #[test]
    fn same_window_snapshot_and_watch_evidence_differ() -> Result<(), Box<dyn Error>> {
        let snapshot_full = output(&[])?;
        let watch_full = output(&["--watch-example"])?;
        assert_ne!(snapshot_full["segments"], watch_full["segments"]);
        assert_eq!(
            segment_bounds(&snapshot_full)?,
            vec![(8, 10), (10, 20), (20, 30), (30, 40), (40, 42)]
        );
        assert_eq!(
            attributed_samples(&snapshot_full)?,
            vec![
                ("service-1".to_owned(), "pod-a".to_owned(), 10, 0.0),
                ("service-1".to_owned(), "pod-a".to_owned(), 19, 42.0),
                ("service-1".to_owned(), "pod-b".to_owned(), 30, 1.0),
                ("service-1".to_owned(), "pod-b".to_owned(), 39, 2.0),
            ]
        );
        assert_eq!(
            attributed_samples(&watch_full)?,
            vec![
                ("svc-a".to_owned(), "pod-a".to_owned(), 19, 42.0),
                ("svc-b".to_owned(), "pod-b".to_owned(), 30, 1.0),
            ]
        );

        // In [10, 20), snapshot attributes both 10 and 19 to service-1/pod-a;
        // Watch loses [10, 16) to the label-only Pod revision and attributes only 19.
        let snapshot_first = output(&["10", "20"])?;
        let watch_first = output(&["--watch-example", "10", "20"])?;
        assert_eq!(segment_bounds(&snapshot_first)?, vec![(10, 20)]);
        assert_eq!(segment_bounds(&watch_first)?, vec![(10, 16), (16, 20)]);
        assert_eq!(watch_first["segments"][0]["status"], "unknown");
        assert_eq!(
            attributed_samples(&snapshot_first)?,
            vec![
                ("service-1".to_owned(), "pod-a".to_owned(), 10, 0.0),
                ("service-1".to_owned(), "pod-a".to_owned(), 19, 42.0),
            ]
        );
        assert_eq!(
            attributed_samples(&watch_first)?,
            vec![("svc-a".to_owned(), "pod-a".to_owned(), 19, 42.0)]
        );

        // In [30, 40), snapshot spans service-1/pod-b across 30 and 39;
        // Watch splits at the slice mutation and records [37, 40) as witnessed empty.
        let snapshot_second = output(&["30", "40"])?;
        let watch_second = output(&["--watch-example", "30", "40"])?;
        assert_eq!(segment_bounds(&snapshot_second)?, vec![(30, 40)]);
        assert_eq!(
            segment_bounds(&watch_second)?,
            vec![(30, 33), (33, 37), (37, 40)]
        );
        assert_eq!(watch_second["segments"][1]["status"], "unknown");
        assert_eq!(watch_second["segments"][2]["service_uid"], "svc-b");
        assert_eq!(watch_second["segments"][2]["backends"], json!([]));
        assert_eq!(
            attributed_samples(&snapshot_second)?,
            vec![
                ("service-1".to_owned(), "pod-b".to_owned(), 30, 1.0),
                ("service-1".to_owned(), "pod-b".to_owned(), 39, 2.0),
            ]
        );
        assert_eq!(
            attributed_samples(&watch_second)?,
            vec![("svc-b".to_owned(), "pod-b".to_owned(), 30, 1.0)]
        );

        // Even on [30, 31) where both observe (30, 1.0), Service UIDs differ.
        let snapshot_one = output(&["30", "31"])?;
        let watch_one = output(&["--watch-example", "30", "31"])?;
        assert_eq!(snapshot_one["segments"][0]["service_uid"], "service-1");
        assert_eq!(watch_one["segments"][0]["service_uid"], "svc-b");
        assert_eq!(
            watch_one["segments"][0]["backends"][0]["samples"][0]["value"],
            1.0
        );
        Ok(())
    }

    #[test]
    fn relist_disconnect_and_short_windows_never_bridge_or_fill_missing_evidence(
    ) -> Result<(), Box<dyn Error>> {
        // Relist disconnect [20, 30): sample at 20 stays unattributed.
        let gap = output(&["--watch-example", "20", "30"])?;
        assert_eq!(segment_bounds(&gap)?, vec![(20, 30)]);
        assert_eq!(gap["segments"][0]["status"], "unknown");
        assert!(attributed_samples(&gap)?.is_empty());

        // Across [19, 31), same Pod name/IP and unready pod-b never splice svc-a and svc-b.
        let across = output(&["--watch-example", "19", "31"])?;
        assert_eq!(segment_bounds(&across)?, vec![(19, 20), (20, 30), (30, 31)]);
        assert_eq!(across["segments"][0]["service_uid"], "svc-a");
        assert_eq!(across["segments"][1]["status"], "unknown");
        assert_eq!(across["segments"][2]["service_uid"], "svc-b");
        assert_eq!(
            attributed_samples(&across)?,
            vec![
                ("svc-a".to_owned(), "pod-a".to_owned(), 19, 42.0),
                ("svc-b".to_owned(), "pod-b".to_owned(), 30, 1.0),
            ]
        );

        // Short windows inside certified intervals without a committed sample report missing.
        for (from, until, service_uid, pod_uid) in [
            ("16", "19", "svc-a", "pod-a"),
            ("31", "33", "svc-b", "pod-b"),
        ] {
            let short = output(&["--watch-example", from, until])?;
            assert_eq!(
                segment_bounds(&short)?,
                vec![(from.parse::<i64>()?, until.parse::<i64>()?)]
            );
            assert_eq!(short["segments"][0]["status"], "known");
            assert_eq!(short["segments"][0]["service_uid"], service_uid);
            assert_eq!(
                short["segments"][0]["backends"],
                json!([{"pod_uid": pod_uid, "evidence": "missing"}])
            );
            assert!(attributed_samples(&short)?.is_empty());
        }

        // Short window inside witnessed empty slice [37, 40) leaves 39 unattributed.
        let empty = output(&["--watch-example", "37", "40"])?;
        assert_eq!(segment_bounds(&empty)?, vec![(37, 40)]);
        assert_eq!(empty["segments"][0]["status"], "known");
        assert_eq!(empty["segments"][0]["service_uid"], "svc-b");
        assert_eq!(empty["segments"][0]["backends"], json!([]));
        assert!(attributed_samples(&empty)?.is_empty());

        // Dropping pod-b's fresh confirmed Binding across the relist leaves [20, 37) Unknown.
        let mut pods: Vec<Value> = serde_json::from_slice(POD_WATCH)?;
        pods[0]["watch"][2]["confirmed_bindings"] = json!([]);
        let pod_bytes = serde_json::to_vec(&pods)?;
        let unbound =
            ServiceMetrics::import_watch(capture(SERVICE_WATCH), capture(&pod_bytes), Limits::MAX)
                .map_err(|e| format!("unbound watch import failed: {e:?}"))?;
        let root = tempfile::tempdir()?;
        let mut pool = open(root.path())?;
        replay(&mut pool)?;
        let report = unbound
            .read(&watch_grant()?, &pool, 8, 42, Budget::MAX)
            .map_err(|e| format!("unbound watch read failed: {e:?}"))?;
        assert_eq!(report.at(30), Some(&Members::Unknown));
        let Some(Members::Known {
            service_uid,
            backends,
            ..
        }) = report.at(19)
        else {
            return Err("expected svc-a at 19".into());
        };
        assert_eq!(*service_uid, "svc-a");
        assert_eq!(backends.len(), 1);
        assert_eq!(backends[0].pod_uid, "pod-a");
        let [point] = backends[0].at(19) else {
            return Err("expected one committed sample at 19".into());
        };
        assert_eq!((point.timestamp_ms, point.value), (19, 42.0));
        Ok(())
    }

    #[test]
    fn revoking_last_generation_or_host_attestation_emits_no_output() -> Result<(), Box<dyn Error>>
    {
        let source = import_source()?;
        let root = tempfile::tempdir()?;
        let mut pool = open(root.path())?;
        replay(&mut pool)?;

        // Revoking the final generation ("svc-b") allows a prefix-only window [16, 20),
        // but rejects both the full window [8, 42) and the witnessed empty tail [37, 40)
        // with zero output bytes.
        let mut revoked = watch_grant()?;
        revoked.generations.remove("svc-b");

        let mut prefix_out = Vec::new();
        write_read(&source, &revoked, &pool, [16, 20], &mut prefix_out)?;
        let prefix: Value = serde_json::from_slice(&prefix_out)?;
        assert_eq!(
            attributed_samples(&prefix)?,
            vec![("svc-a".to_owned(), "pod-a".to_owned(), 19, 42.0)]
        );

        for window in [[8, 42], [30, 33], [37, 40]] {
            let mut denied_out = Vec::new();
            assert!(write_read(&source, &revoked, &pool, window, &mut denied_out).is_err());
            assert!(
                denied_out.is_empty(),
                "revoked window {window:?} must emit no output"
            );
            assert_eq!(
                source.read(&revoked, &pool, window[0], window[1], Budget::MAX),
                Err(MetricsError::Forbidden)
            );
        }

        // Authorizing svc-b with pod-a instead of pod-b also rejects [8, 42) with no output.
        let mut wrong_pod = watch_grant()?;
        wrong_pod
            .generations
            .insert("svc-b", BTreeSet::from(["pod-a"]));
        let mut wrong_out = Vec::new();
        assert!(write_read(&source, &wrong_pod, &pool, [8, 42], &mut wrong_out).is_err());
        assert!(wrong_out.is_empty());
        assert_eq!(
            source.read(&wrong_pod, &pool, 8, 42, Budget::MAX),
            Err(MetricsError::Forbidden)
        );

        // Host attestation mismatches (issuer, sample_clock, owner scope) are rejected.
        let services = capture(SERVICE_WATCH);
        let pods = capture(POD_WATCH);
        let mut bad_issuer = pods;
        bad_issuer.source.issuer = "other";
        assert_eq!(
            ServiceMetrics::import_watch(services, bad_issuer, Limits::MAX).err(),
            Some(MetricsError::Forbidden)
        );
        let mut bad_clock = pods;
        bad_clock.sample_clock = "collector-local";
        assert_eq!(
            ServiceMetrics::import_watch(services, bad_clock, Limits::MAX).err(),
            Some(MetricsError::Forbidden)
        );
        let mut bad_scope = pods;
        bad_scope.source.owner.scope = ScopeId(3);
        assert_eq!(
            ServiceMetrics::import_watch(services, bad_scope, Limits::MAX).err(),
            Some(MetricsError::Forbidden)
        );

        // Out-of-grant windows and malformed CLI forms fail with zero output.
        for bad_args in [
            &["--watch-example", "30"][..],
            &["--watch-example", "30", "30"][..],
            &["--watch-example", "31", "30"][..],
            &["--watch-example", "7", "42"][..],
            &["--watch-example", "8", "43"][..],
            &["--watch-example", "30", "31", "32"][..],
        ] {
            assert_cli_rejected(bad_args);
        }
        Ok(())
    }

    #[test]
    fn default_latency_and_backend_health_modes_remain_intact() -> Result<(), Box<dyn Error>> {
        let scalar = output(&[])?;
        assert_eq!(scalar["metric"], METRIC);
        assert_eq!(scalar["segments"][1]["service_uid"], "service-1");

        let scalar_one = output(&["30", "31"])?;
        assert_eq!(scalar_one["segments"][0]["service_uid"], "service-1");
        assert_eq!(
            scalar_one["segments"][0]["backends"][0]["samples"][0]["value"],
            1.0
        );

        let latency = output(&["--latency"])?;
        assert_eq!(latency["windows"].as_array().map(Vec::len), Some(3));

        let latency_compare = output(&["--latency-compare"])?;
        assert_eq!(
            latency_compare["comparisons"].as_array().map(Vec::len),
            Some(3)
        );

        let health = output(&["--backend-health"])?;
        assert_eq!(health["from_ms"], 8);
        assert_eq!(health["until_ms"], 42);
        assert_eq!(health["requests"]["metric"], METRIC);
        assert_eq!(health["errors"]["metric"], "http_errors_total");

        let health_compare = output(&["--backend-health-compare"])?;
        assert_eq!(
            health_compare["comparisons"].as_array().map(Vec::len),
            Some(3)
        );
        Ok(())
    }
}
