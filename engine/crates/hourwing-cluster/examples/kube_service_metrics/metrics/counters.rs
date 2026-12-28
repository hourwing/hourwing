// SPDX-License-Identifier: Apache-2.0
//! Opt-in, local comparison of two registered Pod counters. Each result is
//! confined to one EndpointSlice membership segment. There is no Service
//! rollup or attribution of requests to the VIP. A sampled change describes
//! the recorded endpoints only. A shared counter start may predate membership.
//! It never extends the sampled span or supplies a synthetic initial value.
//! If neither series reports a start anywhere in this segment, continuity
//! still relies on the registered producer incarnation. Monotone values alone
//! cannot rule out a hidden reset. No reset correction, extrapolation or
//! PromQL rate semantics.

use super::{
    metric_name, Budget, Error, Evidence, Grant, Members, Meter, Point, Report, Result,
    ServiceMetrics,
};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    Clock, OriginSeq, ReplicaSeriesDirectory, SampleValue, SeriesDef, SeriesId, TabletId,
    TimeRange, TimedSample,
};
use hourwing_tablet_store::PersistentTabletPool;
use serde::Serialize;
use std::collections::BTreeMap;
use std::io::{self, Write};

/// A trusted host registers cumulative integer counts with a common origin.
/// Errors must count a subset of requests. The two metric grants are still
/// required independently. The schedule is t mod period_ms == phase_ms.
pub struct CounterLink<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub requests: &'a str,
    pub errors: &'a str,
    pub period_ms: i64,
    pub phase_ms: i64,
    /// One explicitly comparable pair per (Service UID, Pod UID) on this tablet.
    pub sources: BTreeMap<(&'a str, &'a str), Source<'a>>,
}

/// The issuer must supply a label identifying this particular producer run
/// (e.g. a collector-assigned counter incarnation UUID). A Pod UID or scrape
/// address alone cannot attest to counter continuity. Omit an uncertain pair.
#[derive(Clone, Copy)]
pub struct Source<'a> {
    pub requests: SeriesId,
    pub errors: SeriesId,
    pub incarnation: (&'a str, &'a str),
}

#[derive(Debug, PartialEq, Serialize)]
pub struct CounterReport<'a> {
    /// Both raw reports retain unknown intervals, witnessed empty sets,
    /// missing evidence and every authorized finite point, even on a gap.
    pub requests: Report<'a>,
    pub errors: Report<'a>,
    pub period_ms: i64,
    pub phase_ms: i64,
    pub intervals: Vec<BackendInterval<'a>>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct BackendInterval<'a> {
    pub service_uid: &'a str,
    pub pod_uid: &'a str,
    /// Half-open membership bounds. The sampled span can be shorter.
    pub from_ms: i64,
    pub until_ms: i64,
    pub observation: Observation,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "status", content = "evidence", rename_all = "snake_case")]
pub enum Observation {
    Sampled(SampledChange),
    Gap(Gap),
}

#[derive(Debug, PartialEq, Serialize)]
pub struct SampledChange {
    pub first_ms: i64,
    pub last_ms: i64,
    pub request_delta: u64,
    pub error_delta: u64,
    pub requests_per_second: f64,
    pub error_ratio: f64,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Gap {
    Unregistered,
    MissingOrStale,
    MixedSeries,
    SourceMismatch,
    Stale {
        series_id: SeriesId,
        timestamp_ms: i64,
        origin: OriginSeq,
    },
    /// Only some of the paired samples carried a counter start.
    MissingStart {
        series_id: SeriesId,
        timestamp_ms: i64,
    },
    InvalidStart {
        series_id: SeriesId,
        timestamp_ms: i64,
        start_timestamp_ms: i64,
    },
    StartChanged {
        series_id: SeriesId,
        timestamp_ms: i64,
        first_start_ms: i64,
        start_timestamp_ms: i64,
    },
    /// Each series was internally stable, but the starts disagree.
    StartMismatch {
        requests_start_ms: i64,
        errors_start_ms: i64,
    },
    Unaligned,
    MissingScrape,
    InsufficientSamples,
    InvalidCount,
    Reset,
    ExcessErrors,
    ZeroRequests,
}

impl ServiceMetrics<'_> {
    /// Grants are ordered [requests, errors]. A denial on either side or a
    /// storage/budget failure rejects the whole query. If any point declares
    /// a nonzero start, every point in both series in this membership segment
    /// must declare the same start at or before its own timestamp. Source or
    /// start disagreements leave both authorized raw reports available.
    pub fn read_counters<'q, F: Fs, C: Clock>(
        &'q self,
        link: &CounterLink<'_>,
        [requests, errors]: [&Grant<'q>; 2],
        pool: &PersistentTabletPool<F, C>,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
    ) -> Result<CounterReport<'q>> {
        // Split before either read. Each member costs two entity pins and
        // at most one two-ID replay (including stale rows). Count every
        // visited point again on replay. No phase gets a fresh deadline.
        let bytes = budget.max_bytes.min(Budget::MAX.max_bytes);
        let points = budget.max_points.min(Budget::MAX.max_points);
        let mut meter = Meter::new(Budget {
            max_bytes: bytes / 3,
            max_points: points / 2,
            ..budget
        });
        let share = Budget {
            max_queries: budget.max_queries.min(Budget::MAX.max_queries) / 3,
            max_points: points / 4,
            max_bytes: bytes / 3,
            ..budget
        };
        if !metric_name(link.requests)
            || !metric_name(link.errors)
            || link.requests == link.errors
            || !(1..=86_400_000).contains(&link.period_ms)
            || !(0..link.period_ms).contains(&link.phase_ms)
        {
            return Err(Error::InvalidInput);
        }
        if requests.owner != link.owner
            || requests.tablet != link.tablet
            || requests.metric != link.requests
            || errors.metric != link.errors
            || requests.owner != errors.owner
            || requests.tablet != errors.tablet
            || requests.tcp_vip != errors.tcp_vip
            || requests.service != errors.service
        {
            return Err(Error::Forbidden);
        }
        // read() preflights the request grant before its first storage call.
        // Preflight the other grant too, including all later generations.
        drop(self.plan(errors, from_ms, until_ms, share, &meter)?);
        let read = |grant: &Grant<'q>| {
            self.read(
                grant,
                pool,
                from_ms,
                until_ms,
                Budget {
                    timeout: meter.remaining()?,
                    ..share
                },
            )
        };
        let requests = read(requests)?;
        let errors = read(errors)?;
        let intervals = link.intervals(pool, &requests, &errors, &mut meter)?;
        let report = CounterReport {
            requests,
            errors,
            period_ms: link.period_ms,
            phase_ms: link.phase_ms,
            intervals,
        };
        // Borrowed strings and JSON escaping can exceed the heap accounting.
        // Check the actual compact encoding without retaining another copy.
        serde_json::to_writer(
            OutputLimit {
                left: bytes,
                meter: &meter,
            },
            &report,
        )
        .map_err(|_| Error::Budget)?;
        meter.remaining()?;
        Ok(report)
    }
}

impl CounterLink<'_> {
    pub(super) fn intervals<'a, F: Fs, C: Clock>(
        &self,
        pool: &PersistentTabletPool<F, C>,
        requests: &Report<'a>,
        errors: &Report<'a>,
        meter: &mut Meter,
    ) -> Result<Vec<BackendInterval<'a>>> {
        if requests.watermark != errors.watermark
            || requests.segments.len() != errors.segments.len()
        {
            return Err(Error::Unavailable);
        }

        let mut intervals = Vec::new();
        let count = requests
            .segments
            .iter()
            .map(|s| match &s.membership {
                Members::Known { backends, .. } => backends.len(),
                Members::Unknown => 0,
            })
            .sum();
        meter.reserve(&mut intervals, count)?;
        for (left, right) in requests.segments.iter().zip(&errors.segments) {
            meter.remaining()?;
            let (from_ms, until_ms) = (left.from_ms, left.until_ms);
            if (from_ms, until_ms) != (right.from_ms, right.until_ms) {
                return Err(Error::Unavailable);
            }
            let (service_uid, totals, failures) = match (&left.membership, &right.membership) {
                (Members::Unknown, Members::Unknown) => continue,
                (
                    Members::Known {
                        service_uid,
                        backends: a,
                        ..
                    },
                    Members::Known {
                        service_uid: other,
                        backends: b,
                        ..
                    },
                ) if service_uid == other && a.len() == b.len() => (*service_uid, a, b),
                _ => return Err(Error::Unavailable),
            };
            for (total, failed) in totals.iter().zip(failures) {
                meter.remaining()?;
                if total.pod_uid != failed.pod_uid {
                    return Err(Error::Unavailable);
                }
                let pod_uid = total.pod_uid;
                let observation = match (
                    self.sources.get(&(service_uid, pod_uid)),
                    &total.evidence,
                    &failed.evidence,
                ) {
                    (None, _, _) => Err(Gap::Unregistered),
                    (Some(source), Evidence::Observed(a), Evidence::Observed(b)) => {
                        let pair = Pair {
                            source: *source,
                            service_uid,
                            pod_uid,
                            range: TimeRange::half_open(from_ms, until_ms)
                                .map_err(|_| Error::InvalidInput)?,
                            requests: a,
                            errors: b,
                        };
                        match pair.verify(pool, requests, self, meter)? {
                            Some(gap) => Err(gap),
                            None => pair.change(self),
                        }
                    }
                    _ => Err(Gap::MissingOrStale),
                };
                intervals.push(BackendInterval {
                    service_uid,
                    pod_uid,
                    from_ms,
                    until_ms,
                    observation: match observation {
                        Ok(change) => Observation::Sampled(change),
                        Err(reason) => Observation::Gap(reason),
                    },
                });
            }
        }
        Ok(intervals)
    }
}

struct Pair<'a> {
    source: Source<'a>,
    service_uid: &'a str,
    pod_uid: &'a str,
    range: TimeRange,
    requests: &'a [Point],
    errors: &'a [Point],
}

/// One membership segment. Keep the first known start per series and
/// witnesses for gaps, regardless of which series the store visits first.
#[derive(Default)]
struct Starts {
    requests: i64,
    errors: i64,
    missing: Option<(SeriesId, i64)>,
    conflict: Option<Gap>,
}

impl Starts {
    fn observe(&mut self, requests: SeriesId, row: &TimedSample) {
        let series_id = row.series_id;
        let timestamp_ms = row.timestamp_ms;
        let start_timestamp_ms = row.start_timestamp_ms;
        let first = if series_id == requests {
            &mut self.requests
        } else {
            &mut self.errors
        };
        // Only zero is unset. Signed starts at or before the sample are valid.
        if start_timestamp_ms == 0 {
            self.missing.get_or_insert((series_id, timestamp_ms));
        } else if start_timestamp_ms > timestamp_ms {
            self.conflict.get_or_insert(Gap::InvalidStart {
                series_id,
                timestamp_ms,
                start_timestamp_ms,
            });
        } else if *first == 0 {
            *first = start_timestamp_ms;
        } else if *first != start_timestamp_ms {
            self.conflict.get_or_insert(Gap::StartChanged {
                series_id,
                timestamp_ms,
                first_start_ms: *first,
                start_timestamp_ms,
            });
        }
    }

    fn gap(self) -> Option<Gap> {
        if let Some(conflict) = self.conflict {
            return Some(conflict);
        }
        if self.requests == 0 && self.errors == 0 {
            return None;
        }
        if let Some((series_id, timestamp_ms)) = self.missing {
            return Some(Gap::MissingStart {
                series_id,
                timestamp_ms,
            });
        }
        (self.requests != self.errors).then_some(Gap::StartMismatch {
            requests_start_ms: self.requests,
            errors_start_ms: self.errors,
        })
    }
}

impl Pair<'_> {
    /// Compare canonical labels directly, including any unrecognized labels.
    /// Never export them or rely on the metric name or a hash for identity.
    fn same_source(&self, directory: &ReplicaSeriesDirectory, errors: &SeriesDef) -> bool {
        let (key, value) = self.source.incarnation;
        if value.trim().is_empty()
            || key.trim().is_empty()
            || matches!(
                key,
                "__name__"
                    | "pod"
                    | "instance"
                    | "cluster"
                    | "namespace"
                    | "service"
                    | "uid"
                    | "pod_uid"
                    | "k8s_pod_uid"
                    | "k8s.pod.uid"
                    | "service_uid"
                    | "k8s_service_uid"
                    | "k8s.service.uid"
            )
        {
            return false;
        }
        let mut other = errors
            .canonical_labels
            .iter()
            .filter(|l| l.name != "__name__")
            .map(|l| (l.name.as_str(), l.value.as_str()));
        let (mut pod, mut service, mut run, mut equal) = (false, false, false, true);
        let found = directory.visit_labels(self.source.requests, |k, v| {
            if k == "__name__" {
                return true;
            }
            let consistent = match k {
                "uid" | "pod_uid" | "k8s_pod_uid" | "k8s.pod.uid" => {
                    pod = true;
                    v == self.pod_uid
                }
                "service_uid" | "k8s_service_uid" | "k8s.service.uid" => {
                    service = true;
                    v == self.service_uid
                }
                _ => true,
            };
            run |= (k, v) == (key, value);
            equal = consistent && other.next() == Some((k, v));
            equal
        });
        found && equal && other.next().is_none() && pod && service && run
    }

    /// The scalar reader intentionally suppresses stale winners. Replay
    /// only the two IDs already witnessed in this authorized member window,
    /// including between scheduled scrapes, before trusting the endpoints.
    fn verify<F: Fs, C: Clock>(
        &self,
        pool: &PersistentTabletPool<F, C>,
        report: &Report<'_>,
        link: &CounterLink<'_>,
        meter: &mut Meter,
    ) -> Result<Option<Gap>> {
        let Source {
            requests, errors, ..
        } = self.source;
        if requests == errors
            || self.requests.iter().any(|p| p.series_id != requests)
            || self.errors.iter().any(|p| p.series_id != errors)
        {
            return Ok(Some(Gap::MixedSeries));
        }
        let (directory, _) = pool
            .tablet_directory_with_gen(report.tablet)
            .map_err(|_| Error::Unavailable)?;
        for (id, metric) in [(requests, link.requests), (errors, link.errors)] {
            if !directory.matches_metric_visible(id, report.scope, report.watermark, metric) {
                return Err(Error::Unavailable);
            }
        }
        let mut ids = [requests, errors];
        ids.sort_unstable();
        let windows = [self.range];
        meter.remaining()?;
        let view = pool
            .open_selected_read_view(report.tablet, report.scope, report.watermark, &windows)
            .map_err(|_| Error::Unavailable)?;
        let mut remaining = meter.points;
        let mut seen = 0;
        let mut gap = None;
        let mut starts = Starts::default();
        view.visit_series_selected_with_stop(
            &windows,
            Some(&ids),
            |def, selected| {
                if ids.contains(&def.series_id) {
                    selected.push(self.range);
                }
                false
            },
            || meter.remaining().err().map(Error::from),
            |_| Error::Unavailable,
            |def, rows| {
                remaining = remaining.checked_sub(rows.len()).ok_or(Error::Budget)?;
                seen += 1;
                let mut expected = if def.series_id == requests {
                    self.requests.iter()
                } else if def.series_id == errors {
                    if !self.same_source(directory, def) {
                        gap = Some(Gap::SourceMismatch);
                    }
                    self.errors.iter()
                } else {
                    return Err(Error::Unavailable);
                };
                for row in rows {
                    meter.remaining()?;
                    if row.series_id != def.series_id || !row.origin.is_visible_at(report.watermark)
                        || !(self.range.min_ts..=self.range.max_ts).contains(&row.timestamp_ms)
                    {
                        return Err(Error::Unavailable);
                    }
                    let stale = match &row.value {
                        SampleValue::Float(v) => v.to_bits() == hourwing_promql::STALE_NAN,
                        SampleValue::Histogram(h) => h.is_stale(),
                    };
                    if stale {
                        gap.get_or_insert(Gap::Stale {
                            series_id: row.series_id,
                            timestamp_ms: row.timestamp_ms,
                            origin: row.origin,
                        });
                        continue;
                    }
                    let point = expected.next().ok_or(Error::Unavailable)?;
                    if row.timestamp_ms != point.timestamp_ms || row.origin != point.origin
                        || !matches!(row.value, SampleValue::Float(v) if v.to_bits() == point.value.to_bits())
                    {
                        return Err(Error::Unavailable);
                    }
                    starts.observe(requests, &row);
                }
                if expected.next().is_some() {
                    return Err(Error::Unavailable);
                }
                Ok(())
            },
        )?;
        meter.points = remaining;
        if seen != 2 {
            return Err(Error::Unavailable);
        }
        // Finish checking both series even after a start conflict. Source
        // and stale evidence take precedence, and every replayed row counts.
        Ok(gap.or_else(|| starts.gap()))
    }

    fn change(&self, link: &CounterLink<'_>) -> std::result::Result<SampledChange, Gap> {
        if self.requests.len() != self.errors.len() {
            return Err(Gap::Unaligned);
        }
        let mut first = None;
        let mut previous = None;
        for (total, failed) in self.requests.iter().zip(self.errors) {
            let ms = total.timestamp_ms;
            if ms != failed.timestamp_ms || ms.rem_euclid(link.period_ms) != link.phase_ms {
                return Err(Gap::Unaligned);
            }
            let requests = count(total.value)?;
            let errors = count(failed.value)?;
            if errors > requests {
                return Err(Gap::ExcessErrors);
            }
            if let Some((at, prev_total, prev_errors)) = previous {
                if ms - at != link.period_ms {
                    return Err(Gap::MissingScrape);
                }
                if requests < prev_total || errors < prev_errors {
                    return Err(Gap::Reset);
                }
                if errors - prev_errors > requests - prev_total {
                    return Err(Gap::ExcessErrors);
                }
            }
            first.get_or_insert((ms, requests, errors));
            previous = Some((ms, requests, errors));
        }
        let (first_ms, start_total, start_errors) = first.ok_or(Gap::InsufficientSamples)?;
        let (last_ms, end_total, end_errors) = previous.ok_or(Gap::InsufficientSamples)?;
        if first_ms - self.range.min_ts >= link.period_ms
            || self.range.max_ts - last_ms >= link.period_ms
        {
            return Err(Gap::MissingScrape);
        }
        if last_ms == first_ms {
            return Err(Gap::InsufficientSamples);
        }
        let request_delta = end_total - start_total;
        let error_delta = end_errors - start_errors;
        if request_delta == 0 {
            return Err(Gap::ZeroRequests);
        }
        Ok(SampledChange {
            first_ms,
            last_ms,
            request_delta,
            error_delta,
            requests_per_second: request_delta as f64 * 1000.0 / (last_ms - first_ms) as f64,
            error_ratio: error_delta as f64 / request_delta as f64,
        })
    }
}

// Counts above the safe integer range cannot distinguish adjacent events.
fn count(value: f64) -> std::result::Result<u64, Gap> {
    if !(0.0..9_007_199_254_740_992.0).contains(&value) || value.fract() != 0.0 {
        return Err(Gap::InvalidCount);
    }
    Ok(value as u64)
}

struct OutputLimit<'a> {
    left: usize,
    meter: &'a Meter,
}

impl Write for OutputLimit<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.left || self.meter.remaining().is_err() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.left -= buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
