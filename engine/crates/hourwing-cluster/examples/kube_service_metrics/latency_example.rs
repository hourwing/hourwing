// SPDX-License-Identifier: Apache-2.0
//! Replay synthetic cumulative counters for the two historical checkout Pods.
//! The name and address are reused. Each UID has its own producer and series.

use super::metrics::latency::{Bucket, LatencyLink, LatencyReport};
use super::{
    commit, template_labels, write_json, Budget, Grant, Pool, Sample, ServiceMetrics, OWNER,
    SERVICE_UID, TABLET,
};
use hourwing_tablet_contract::{CanonicalLabel, OriginSeq, SampleValue, SeriesDef, SlotId};
use serde::Serialize;
use std::error::Error;
use std::io::Write;

pub(super) const METRIC: &str = "http_request_duration_seconds_bucket";
const BOUNDS: [&str; 3] = ["0.5", "1", "+Inf"];
type Scrape = (i64, [Option<u32>; BOUNDS.len()]);

pub(super) struct Histogram {
    pod_uid: &'static str,
    counter_run: &'static str,
    buckets: Vec<Bucket<'static>>,
}

impl Histogram {
    pub(super) fn pod_uid(&self) -> &'static str {
        self.pod_uid
    }

    pub(super) fn counter_run(&self) -> &'static str {
        self.counter_run
    }

    pub(super) fn link(&self) -> LatencyLink<'_> {
        LatencyLink {
            owner: OWNER,
            tablet: TABLET,
            metric: METRIC,
            service_uid: SERVICE_UID,
            pod_uid: self.pod_uid,
            counter_run: self.counter_run,
            buckets: &self.buckets,
            period_ms: 4,
            phase_ms: 3,
        }
    }

    pub(super) fn read<'a>(
        &'a self,
        source: &ServiceMetrics<'_>,
        grant: &Grant<'a>,
        pool: &Pool,
        from_ms: i64,
        until_ms: i64,
    ) -> Result<LatencyReport<'a>, Box<dyn Error>> {
        let link = self.link();
        source
            .read_latency(&link, grant, pool, from_ms, until_ms, Budget::MAX)
            .map_err(|e| format!("read failed: {e:?}").into())
    }
}

pub(super) struct StagedHistograms {
    pub(super) histograms: [Histogram; 2],
    pub(super) defs: Vec<SeriesDef>,
    pub(super) samples: Vec<Sample>,
}

pub(super) fn stage(pool: &mut Pool) -> Result<StagedHistograms, Box<dyn Error>> {
    let mut base = template_labels()?;
    base.retain(|label| label.name != "__name__");
    base.push(CanonicalLabel::new("__name__", METRIC)?);
    base.push(CanonicalLabel::new("service_uid", SERVICE_UID)?);
    let mut defs = Vec::new();
    let mut samples = Vec::new();
    let mut register = |pod_uid: &'static str,
                        counter_run: &'static str,
                        scrapes: &[Scrape]|
     -> Result<Histogram, Box<dyn Error>> {
        let mut buckets = Vec::new();
        for (i, le) in BOUNDS.into_iter().enumerate() {
            let mut labels = base.clone();
            labels.push(CanonicalLabel::new("counter_run", counter_run)?);
            labels.push(CanonicalLabel::new("le", le)?);
            labels.push(CanonicalLabel::new("pod_uid", pod_uid)?);
            labels.sort_unstable();
            let (def, _) =
                pool.allocate_series(TABLET, OWNER.scope, SlotId(1), labels, OriginSeq::ZERO)?;
            let series_id = def.series_id;
            buckets.push(Bucket { le, series_id });
            defs.push(def);
            for &(ms, counts) in scrapes {
                if let Some(count) = counts[i] {
                    samples.push((series_id, ms, SampleValue::Float(f64::from(count))));
                }
            }
        }
        Ok(Histogram {
            pod_uid,
            counter_run,
            buckets,
        })
    };

    let a = register(
        "pod-a",
        "run-a",
        &[
            (11, [Some(10), Some(20), Some(25)]),
            (15, [Some(60), Some(71), Some(76)]),
            (19, [Some(108), Some(120), Some(125)]),
        ],
    )?;
    let b = register(
        "pod-b",
        "run-b",
        &[
            (31, [Some(4), Some(8), Some(10)]),
            (35, [Some(196), Some(208), Some(210)]),
            (39, [Some(230), None, Some(250)]),
        ],
    )?;
    Ok(StagedHistograms {
        histograms: [a, b],
        defs,
        samples,
    })
}

pub(super) fn replay(pool: &mut Pool) -> Result<(Histogram, Histogram), Box<dyn Error>> {
    let StagedHistograms {
        histograms: [a, b],
        defs,
        samples,
    } = stage(pool)?;
    commit(pool, defs, samples)?;
    Ok((a, b))
}

#[derive(Serialize)]
struct Example<'a> {
    interpretation: &'static str,
    windows: [LatencyReport<'a>; 3],
}

pub(super) fn run(
    source: &ServiceMetrics<'_>,
    grant: &Grant<'_>,
    pool: &mut Pool,
    out: impl Write,
) -> Result<(), Box<dyn Error>> {
    let (a, b) = replay(pool)?;
    let example = Example {
        interpretation: "Historical backends are candidates, including unready Pods. \
            These synthetic Pod counts cannot attribute traffic to the VIP. \
            Samples are cumulative. The +Inf delta counts observations between scrapes. \
            P99 is interpolated per Pod. The last window lacks the le=1 sample at 39 ms, \
            leaving all deltas and P99 unknown.",
        windows: [
            a.read(source, grant, pool, 10, 20)?,
            b.read(source, grant, pool, 30, 36)?,
            b.read(source, grant, pool, 30, 40)?,
        ],
    };
    write_json(&example, out)
}
