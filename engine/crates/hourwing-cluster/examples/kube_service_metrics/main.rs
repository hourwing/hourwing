// SPDX-License-Identifier: Apache-2.0
//! From engine/ run `cargo run --offline --locked -p hourwing-cluster --example kube_service_metrics`.
//! Optionally append `-- FROM_MS UNTIL_MS`, e.g. `-- 30 31` for one millisecond.
//! Append `-- --watch-example [FROM_MS UNTIL_MS]` to replay the existing Pod
//! and Service LIST/WATCH captures via `ServiceMetrics::import_watch` and
//! `read` under a fixed host grant and shared sample clock over the same
//! UID-less Pod series and committed points.
//! Append `-- --latency` instead for classic buckets across two Pod lifetimes.
//! Append `-- --latency-compare [SPLIT_MS | FROM_MS SPLIT_MS UNTIL_MS]` to run
//! `compare_latency` across adjacent half-open windows on the same buckets.
//! Append `-- --backend-health [FROM_MS UNTIL_MS]` to run `read_backend_health`
//! with committed request/error counters alongside the same latency buckets.
//! Append `-- --backend-health-compare [SPLIT_MS | FROM_MS SPLIT_MS UNTIL_MS]`
//! to run `compare_backend_health` across adjacent half-open windows on the
//! same committed counters and latency buckets.
//! By default we replay one UID-less Pod series in a disposable local tablet.
//! Its samples at 20 and 40 fall outside the certified lifetimes. The metric
//! describes each Pod independently of traffic through the Service VIP.
//! Hosts with an existing pool call ServiceMetrics::import_watch, read,
//! read_latency, compare_latency, read_backend_health or
//! compare_backend_health directly.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod backend_health_compare;
mod backend_health_example;
mod latency_compare;
mod latency_example;
pub mod metrics;
mod watch_example;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, SampleValue, ScopeGroupId,
    ScopeId, SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use metrics::{Budget, Grant, ServiceMetrics};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const TABLET: TabletId = TabletId(1);
const SERVICE_UID: &str = "service-1";

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Sample = (SeriesId, i64, SampleValue);

#[derive(Deserialize)]
struct Template {
    series: [SeriesDef; 1],
}

fn open(root: &Path) -> Result<Pool, Box<dyn Error>> {
    let mut pool = Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )?;
    let slots = SlotRange::new(0, 127)?;
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        Epoch::FIRST,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, Epoch::FIRST),
    ))?;
    Ok(pool)
}

fn template_labels() -> Result<Vec<CanonicalLabel>, Box<dyn Error>> {
    // Only take the labels from the fixture. Allocate the ID here and use
    // the real write receipt, never the directory export's watermark.
    let Template { series: [template] } =
        serde_json::from_slice(include_bytes!("../kube_entity_history/directory.json"))?;
    Ok(template.canonical_labels)
}

fn replay(pool: &mut Pool) -> Result<(), Box<dyn Error>> {
    let (def, _) = pool.allocate_series(
        TABLET,
        OWNER.scope,
        SlotId(1),
        template_labels()?,
        OriginSeq::ZERO,
    )?;
    let samples = [
        (10, 0.0),
        (19, 42.0),
        (20, 43.0),
        (30, 1.0),
        (39, 2.0),
        (40, 3.0),
    ]
    .into_iter()
    .map(|(ms, value)| (def.series_id, ms, SampleValue::Float(value)))
    .collect();
    commit(pool, vec![def], samples)
}

fn commit(
    pool: &mut Pool,
    series_defs: Vec<SeriesDef>,
    samples: Vec<Sample>,
) -> Result<(), Box<dyn Error>> {
    let mut outcome = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs,
            samples,
            exemplars: vec![],
        }],
    });
    let ack = outcome.results.pop().ok_or("missing receipt")??;
    pool.advance_committed_seq(TABLET, Epoch::FIRST, ack.receipt.tablet_seq)?;
    Ok(())
}

enum Mode {
    Scalar(i64, i64),
    WatchExample([i64; 2]),
    Latency,
    LatencyCompare(Option<[i64; 3]>),
    BackendHealth([i64; 2]),
    BackendHealthCompare(Option<[i64; 3]>),
}

fn import_source() -> Result<ServiceMetrics<'static>, Box<dyn Error>> {
    ServiceMetrics::import(
        OWNER,
        include_bytes!("../kube_service_history/history.json"),
        include_bytes!("../kube_entity_history/snapshots.json"),
    )
    .map_err(|e| format!("capture rejected: {e:?}").into())
}

fn grant_for(metric: &'static str) -> Result<Grant<'static>, Box<dyn Error>> {
    Ok(Grant {
        owner: OWNER,
        tablet: TABLET,
        window: TimeRange::half_open(8, 42)?,
        service: "checkout",
        tcp_vip: "10.96.0.42:80".parse()?,
        generations: BTreeMap::from([(SERVICE_UID, BTreeSet::from(["pod-a", "pod-b"]))]),
        metric,
    })
}

fn run(args: &[String], out: impl Write) -> Result<(), Box<dyn Error>> {
    let mode = match args {
        [] => Mode::Scalar(8, 42),
        [flag] if flag == "--watch-example" => Mode::WatchExample(watch_example::DEFAULT_WINDOW),
        [flag, from, until] if flag == "--watch-example" => {
            Mode::WatchExample([from.parse()?, until.parse()?])
        }
        [flag] if flag == "--latency" => Mode::Latency,
        [flag] if flag == "--latency-compare" => Mode::LatencyCompare(None),
        [flag, split] if flag == "--latency-compare" => {
            Mode::LatencyCompare(Some(latency_compare::default_window(split.parse()?)))
        }
        [flag, from, split, until] if flag == "--latency-compare" => {
            Mode::LatencyCompare(Some([from.parse()?, split.parse()?, until.parse()?]))
        }
        [flag] if flag == "--backend-health" => {
            Mode::BackendHealth(backend_health_example::DEFAULT_WINDOW)
        }
        [flag, from, until] if flag == "--backend-health" => {
            Mode::BackendHealth([from.parse()?, until.parse()?])
        }
        [flag] if flag == "--backend-health-compare" => Mode::BackendHealthCompare(None),
        [flag, split] if flag == "--backend-health-compare" => {
            Mode::BackendHealthCompare(Some(backend_health_compare::default_window(split.parse()?)))
        }
        [flag, from, split, until] if flag == "--backend-health-compare" => {
            Mode::BackendHealthCompare(Some([from.parse()?, split.parse()?, until.parse()?]))
        }
        [from, until] => Mode::Scalar(from.parse()?, until.parse()?),
        _ => {
            return Err(
                "usage: kube_service_metrics [FROM_MS UNTIL_MS | --watch-example [FROM_MS UNTIL_MS] | --latency | --latency-compare [SPLIT_MS | FROM_MS SPLIT_MS UNTIL_MS] | --backend-health [FROM_MS UNTIL_MS] | --backend-health-compare [SPLIT_MS | FROM_MS SPLIT_MS UNTIL_MS]]"
                    .into(),
            )
        }
    };
    let root = tempfile::tempdir()?;
    let mut pool = open(root.path())?;
    match mode {
        Mode::WatchExample(window) => watch_example::run(&mut pool, window, out),
        Mode::Latency => {
            let source = import_source()?;
            let grant = grant_for(latency_example::METRIC)?;
            latency_example::run(&source, &grant, &mut pool, out)
        }
        Mode::LatencyCompare(window) => {
            let source = import_source()?;
            let grant = grant_for(latency_example::METRIC)?;
            latency_compare::run(&source, &grant, &mut pool, window, out)
        }
        Mode::BackendHealth(window) => {
            let source = import_source()?;
            backend_health_example::run(&source, &mut pool, window, out)
        }
        Mode::BackendHealthCompare(window) => {
            let source = import_source()?;
            backend_health_compare::run(&source, &mut pool, window, out)
        }
        Mode::Scalar(from, until) => {
            let source = import_source()?;
            let grant = grant_for("http_requests_total")?;
            replay(&mut pool)?;
            let report = source
                .read(&grant, &pool, from, until, Budget::MAX)
                .map_err(|e| format!("read failed: {e:?}"))?;
            write_json(&report, out)
        }
    }
}

fn write_json(report: &impl Serialize, mut out: impl Write) -> Result<(), Box<dyn Error>> {
    // Fail before writing any prefix if the serialized result is too large.
    let mut buffer = vec![0; 8 << 20];
    let mut writer = io::Cursor::new(buffer.as_mut_slice());
    serde_json::to_writer(&mut writer, report)?;
    writer.write_all(b"\n")?;
    let len = writer.position() as usize;
    out.write_all(&buffer[..len])?;
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    run(&args, io::stdout().lock())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn output(args: &[String]) -> Result<Value, Box<dyn Error>> {
        let mut bytes = Vec::new();
        run(args, &mut bytes)?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    #[test]
    fn scalar_modes_stay_separate_from_latency() -> Result<(), Box<dyn Error>> {
        let all = output(&[])?;
        assert_eq!(all["metric"], "http_requests_total");
        assert_eq!(all["segments"][0]["from_ms"], 8);
        assert_eq!(all["segments"][4]["until_ms"], 42);
        let one = output(&["30".into(), "31".into()])?;
        let member = &one["segments"][0]["backends"][0];
        assert_eq!(member["pod_uid"], "pod-b");
        assert_eq!(member["samples"][0]["value"], 1.0);
        let mut out = Vec::new();
        assert!(run(&["--latency".into(), "30".into(), "31".into()], &mut out).is_err());
        assert!(out.is_empty());
        Ok(())
    }

    #[test]
    fn latency_gap_preserves_counts_but_has_no_estimate() -> Result<(), Box<dyn Error>> {
        let report = output(&["--latency".into()])?;
        let windows = report["windows"].as_array().ok_or("missing windows")?;
        let [a, b, gap] = windows.as_slice() else {
            return Err("expected three windows".into());
        };
        for (window, uid, from, until) in [
            (a, "pod-a", 10, 20),
            (b, "pod-b", 30, 36),
            (gap, "pod-b", 30, 40),
        ] {
            assert_eq!(window["service_uid"], "service-1");
            assert_eq!(window["pod_uid"], uid);
            assert_eq!(window["from_ms"], from);
            assert_eq!(window["until_ms"], until);
            assert_eq!(window["watermark"]["committed_seq"], 1);
        }
        for (window, first, last, lower, count, p99) in
            [(a, 11, 19, 98, 100, 0.75), (b, 31, 35, 192, 200, 0.875)]
        {
            assert_eq!(window["buckets"][0]["delta"], lower);
            assert_eq!(window["buckets"][1]["delta"], count);
            assert_eq!(window["buckets"][2]["delta"], count);
            assert_eq!(
                window["observation"],
                json!({
                    "status": "interval", "first_ms": first, "last_ms": last, "count": count,
                    "quantile": {"status": "estimated", "p99_seconds": p99}
                })
            );
        }
        assert_eq!(
            gap["observation"],
            json!({"status": "gap", "reason": "missing_scrape"})
        );
        let buckets = gap["buckets"].as_array().ok_or("missing buckets")?;
        assert!(buckets.iter().all(|b| b.get("delta") == Some(&Value::Null)));
        assert_eq!(buckets[1]["samples"], b["buckets"][1]["samples"]);
        assert_eq!(buckets[2]["samples"][2]["timestamp_ms"], 39);
        assert_eq!(buckets[2]["samples"][2]["value"]["float"], 250.0);
        Ok(())
    }
}
