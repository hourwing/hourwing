// SPDX-License-Identifier: Apache-2.0
//! Local, opt-in comparison of *attribution* for one Remote Write 1.0 or 2.0 request
//! and one OTLP Metrics request. The authority supplies both authenticated
//! issuers, the metric mapping and the exact pairs for these immutable inputs.
//! Neither a shared UID nor equal names, times or values establish provenance.
//!
//! Replay the original requests and declarations on a new [MetricHistory] for
//! late evidence, withdrawals or corrections. This is a full query-time read,
//! including previously resolved points. No pending queue, label promotion,
//! conversion, write acknowledgement, deduplication or aggregation is implied.

use crate::entity_events::{PodHistory, PodVersion};
use crate::series::entity::{EntityError, EntityScope, PodPlacement};
use crate::series::otlp_entity::{self as otlp, OtlpEntityHistory};
use crate::series::prom_entity::{self as prom, PromBinding, PromEntityResolver};
use crate::{ReadWatermark, ReplicaSeriesDirectory};
use hourwing_remote::{for_each_series, otlp as metrics, ProtoError, SeriesBuf};
use std::mem::size_of;

mod rw2;
pub use rw2::Rw2Report;

const MAX_INPUT_BYTES: usize = 256 << 10;
const MAX_POINTS: usize = 8192;
const MAX_SERIES: usize = 256;

/// The only source of both the UID history and the OTLP/alias intervals.
/// Supply one authorized, validated capture in snapshot order. The caller
/// retains its backing strings and allocates each build and read budget.
pub struct MetricHistory<'a> {
    owner: EntityScope<'a>,
    versions: PodHistory,
    placements: Vec<PodPlacement<'a>>,
}

impl<'a> MetricHistory<'a> {
    /// Charge the projection and PodHistory build together. A last observation
    /// without a right witness contributes no open-ended placement.
    pub fn build(
        owner: EntityScope<'a>,
        observations: &[PodVersion<'a>],
        mut max_bytes: usize,
    ) -> Result<Self, EntityError> {
        if owner.scope.is_reserved() || owner.cluster.is_none() {
            return Err(EntityError::InvalidInput);
        }
        let witnessed = observations
            .iter()
            .filter(|v| v.valid_until_ms.is_some())
            .count();
        let mut placements = Vec::new();
        reserve(&mut placements, witnessed, &mut max_bytes)?;
        let versions = PodHistory::build(owner, observations, max_bytes)?;
        placements.extend(
            observations
                .iter()
                .copied()
                .filter_map(PodVersion::placement),
        );
        Ok(Self {
            owner,
            versions,
            placements,
        })
    }
}

/// Authenticated outside both decoders. Labels and resource attributes can
/// contradict this authority but cannot supply it.
#[derive(Clone, Copy)]
pub struct Authorized<'a, T> {
    pub owner: EntityScope<'a>,
    pub input: T,
}

#[derive(Clone, Copy)]
pub enum OtlpInput<'a> {
    Protobuf(&'a [u8]),
    Json(&'a [u8]),
}

/// Zero-based positions in the original two requests, supplied by the
/// authority for this call only. The series ordinal includes empty series.
/// A sample and a native histogram have separate index spaces.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeclaredPair {
    pub series_index: usize,
    pub source: prom::Source,
    pub resource_index: usize,
    pub scope_index: usize,
    pub metric_index: usize,
    pub point_index: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Combined uncompressed payload bytes, additionally capped at 256 KiB.
    /// Decoder scratch and decoded objects are bounded by the input cap,
    /// separately from the resolution budget below.
    pub max_input_bytes: usize,
    /// Combined points, including unmapped and unpaired points. At most
    /// 8,192 points and 256 Remote Write series (including empty series).
    pub max_points: usize,
    /// Result capacities and transient resolver storage. The pinned directory,
    /// capture, registration indexes and caller-owned declarations are separate.
    pub max_bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompareError {
    Disabled,
    Entity(EntityError),
    InvalidRemoteWrite(ProtoError),
    InvalidOtlp,
    /// Index of the first declaration referencing a nonexistent coordinate.
    UnknownCoordinate(usize),
    /// Index of a declaration reusing either coordinate.
    ReusedCoordinate(usize),
}

impl From<EntityError> for CompareError {
    fn from(error: EntityError) -> Self {
        Self::Entity(error)
    }
}

/// Only SamePod affirms matching attribution, conditional on the declaration.
/// It makes no assertion about instrument type, unit, value or write success.
/// Every outcome keeps the two original resolver answers independently.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    SamePod,
    UidConflict,
    PrometheusOnly,
    OtlpOnly,
    NeitherResolved,
    UnmappedMetric,
    InvalidOtlpTime,
    DifferentTime,
    /// Same millisecond bucket, but not the same representable instant.
    Submillisecond,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PairCheck {
    pub declaration_index: usize,
    /// Row in the other side of this report.
    pub peer_index: usize,
    pub outcome: Outcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PromObservation<'a> {
    pub series_index: usize,
    pub point: prom::PointResolution<'a>,
    pub registered_metric: bool,
    /// None always means undeclared, even if there is exactly one candidate.
    pub pair: Option<PairCheck>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OtlpObservation<'a> {
    pub point: otlp::PointResolution<'a>,
    /// The independent OTLP resolver can identify a Pod even for an unmapped
    /// metric. Such evidence cannot confirm any cross-source attribution.
    pub registered_metric: bool,
    pub pair: Option<PairCheck>,
}

/// Complete point coverage in each decoder's original order. Rows with
/// `pair == None` have no declared counterpart. Metadata, exemplars, empty
/// metrics and synthesized conversion series are outside the point set.
/// No prefix is published on invalid declarations, budget exhaustion or
/// decode failure.
#[derive(Debug, Eq, PartialEq)]
pub struct Report<'a> {
    pub owner: EntityScope<'a>,
    pub prometheus: Vec<PromObservation<'a>>,
    pub otlp: Vec<OtlpObservation<'a>>,
}

struct Registration<'a> {
    binding: PromBinding<'a>,
    otlp_metric: &'a str,
    history: &'a MetricHistory<'a>,
    directory: &'a ReplicaSeriesDirectory,
    watermark: ReadWatermark,
    otlp: OtlpEntityHistory<'a>,
}

/// Disabled by default. Registration binds one issuer, one exact pair of
/// original metric names and a pinned directory to the same validated history.
#[derive(Default)]
pub struct MetricResolver<'a>(Option<Registration<'a>>);

impl<'a> MetricResolver<'a> {
    /// `index_bytes` covers the shared EntityHistory and both OTLP indexes.
    /// The Prometheus metric name is in `binding`. No OTLP name conversion,
    /// suffix stripping or fuzzy matching is performed.
    pub fn register(
        history: &'a MetricHistory<'a>,
        binding: PromBinding<'a>,
        otlp_metric: &'a str,
        directory: &'a ReplicaSeriesDirectory,
        watermark: ReadWatermark,
        index_bytes: usize,
    ) -> Result<Self, EntityError> {
        if binding.owner != history.owner {
            return Err(EntityError::ScopeMismatch);
        }
        if otlp_metric.is_empty() || otlp_metric.len() > 1024 {
            return Err(EntityError::InvalidInput);
        }
        let registration = Registration {
            binding,
            otlp_metric,
            history,
            directory,
            watermark,
            otlp: OtlpEntityHistory::build(history.owner, &history.placements, index_bytes)?,
        };
        registration.prometheus()?;
        Ok(Self(Some(registration)))
    }

    /// Pass the decompressed Remote Write protobuf and the original OTLP
    /// payload. An empty declaration list returns only independent evidence.
    pub fn compare(
        &self,
        prometheus: Authorized<'_, &[u8]>,
        otlp: Authorized<'_, OtlpInput<'_>>,
        declarations: &[DeclaredPair],
        mut limits: Limits,
    ) -> Result<Report<'_>, CompareError> {
        let reg = self.prepare(prometheus, otlp, declarations, &mut limits)?;
        let mut report = Report {
            owner: reg.binding.owner,
            prometheus: reg.resolve_prometheus(prometheus.input, &mut limits)?,
            otlp: reg.resolve_otlp(otlp.input, &mut limits)?,
        };
        for (index, pair) in declarations.iter().enumerate() {
            report.check(index, *pair)?;
        }
        Ok(report)
    }

    fn prepare(
        &self,
        prometheus: Authorized<'_, &[u8]>,
        otlp: Authorized<'_, OtlpInput<'_>>,
        declarations: &[DeclaredPair],
        limits: &mut Limits,
    ) -> Result<&Registration<'a>, CompareError> {
        let reg = self.0.as_ref().ok_or(CompareError::Disabled)?;
        let owner = reg.binding.owner;
        if prometheus.owner != owner || otlp.owner != owner {
            return Err(EntityError::ScopeMismatch.into());
        }

        let otlp_bytes = match otlp.input {
            OtlpInput::Protobuf(b) | OtlpInput::Json(b) => b.len(),
        };
        limits.max_points = limits.max_points.min(MAX_POINTS);
        if prometheus.input.len().saturating_add(otlp_bytes)
            > limits.max_input_bytes.min(MAX_INPUT_BYTES)
            || declarations.len() > limits.max_points / 2
        {
            return Err(EntityError::Budget.into());
        }
        Ok(reg)
    }
}

impl Registration<'_> {
    fn registered_metric(&self, series: &SeriesBuf<'_>) -> bool {
        series
            .labels
            .iter()
            .filter(|label| label.name == b"__name__")
            .map(|label| label.value)
            .eq([self.binding.metric.as_bytes()])
    }

    fn prometheus(&self) -> Result<PromEntityResolver<'_>, EntityError> {
        PromEntityResolver::register(
            self.binding,
            &self.history.versions,
            self.otlp.history(),
            self.directory,
            self.watermark,
        )
    }

    fn resolve_prometheus(
        &self,
        input: &[u8],
        limits: &mut Limits,
    ) -> Result<Vec<PromObservation<'_>>, CompareError> {
        let resolver = self.prometheus()?;
        let mut rows = Vec::new();
        let mut series_index = 0;
        let mut append = |series: &SeriesBuf<'_>| -> Result<(), EntityError> {
            if series_index >= MAX_SERIES {
                return Err(EntityError::Budget);
            }
            let count = series.samples.len() + series.histograms.len();
            limits.max_points = limits
                .max_points
                .checked_sub(count)
                .ok_or(EntityError::Budget)?;
            reserve(&mut rows, count, &mut limits.max_bytes)?;
            let points = resolver.resolve_series(self.binding.owner, series, limits.max_bytes)?;
            let registered_metric = self.registered_metric(series);
            rows.extend(points.into_iter().map(|point| PromObservation {
                series_index,
                point,
                registered_metric,
                pair: None,
            }));
            series_index += 1;
            Ok(())
        };

        // The decoder's callback can only return ProtoError. Stop immediately
        // on a resolver failure and preserve its exact error for the caller.
        let mut failure = None;
        let decoded = for_each_series(input, &mut SeriesBuf::default(), |series| {
            append(series).map_err(|error| {
                failure = Some(error);
                ProtoError("entity resolution stopped")
            })
        });
        if let Some(error) = failure {
            return Err(error.into());
        }
        decoded.map_err(CompareError::InvalidRemoteWrite)?;
        Ok(rows)
    }

    fn resolve_otlp(
        &self,
        input: OtlpInput<'_>,
        limits: &mut Limits,
    ) -> Result<Vec<OtlpObservation<'_>>, CompareError> {
        let request = match input {
            OtlpInput::Protobuf(b) => {
                metrics::decode_protobuf(b).map_err(|_| CompareError::InvalidOtlp)?
            }
            OtlpInput::Json(b) => metrics::decode_json(b).map_err(|_| CompareError::InvalidOtlp)?,
        };
        let budget = limits
            .max_bytes
            .min(limits.max_points * size_of::<otlp::PointResolution<'_>>());
        let points = self
            .otlp
            .resolve(self.binding.owner.scope, &request, budget)?;
        limits.max_bytes = limits
            .max_bytes
            .checked_sub(points.capacity() * size_of::<otlp::PointResolution<'_>>())
            .ok_or(EntityError::Budget)?;
        let mut rows = Vec::new();
        reserve(&mut rows, points.len(), &mut limits.max_bytes)?;
        for point in points {
            // Coordinates were produced by resolve on this immutable request.
            let metric = &request.resource_metrics[point.resource_index].scope_metrics
                [point.scope_index]
                .metrics[point.metric_index];
            rows.push(OtlpObservation {
                point,
                registered_metric: metric.name == self.otlp_metric,
                pair: None,
            });
        }
        Ok(rows)
    }
}

// Charge extra capacity, including any over-allocation. The same balance pays
// for resolver scratch while the report vectors remain live.
fn reserve<T>(rows: &mut Vec<T>, count: usize, remaining: &mut usize) -> Result<(), EntityError> {
    let before = rows.capacity();
    let extra = count.saturating_sub(before - rows.len());
    if extra > *remaining / size_of::<T>() {
        return Err(EntityError::Budget);
    }
    rows.try_reserve_exact(count)
        .map_err(|_| EntityError::Budget)?;
    *remaining = remaining
        .checked_sub((rows.capacity() - before) * size_of::<T>())
        .ok_or(EntityError::Budget)?;
    Ok(())
}

fn prom_key(series: usize, source: prom::Source) -> (usize, bool, usize) {
    match source {
        prom::Source::Sample(i) => (series, false, i),
        prom::Source::Histogram(i) => (series, true, i),
    }
}

impl Report<'_> {
    fn check(&mut self, index: usize, pair: DeclaredPair) -> Result<(), CompareError> {
        // Decoder order makes both lookups logarithmic, independent of time
        // order. No cross-product or implicit pairing within a millisecond.
        let pi = self
            .prometheus
            .binary_search_by_key(&prom_key(pair.series_index, pair.source), |row| {
                prom_key(row.series_index, row.point.source)
            })
            .map_err(|_| CompareError::UnknownCoordinate(index))?;
        let oi = self
            .otlp
            .binary_search_by_key(
                &(
                    pair.resource_index,
                    pair.scope_index,
                    pair.metric_index,
                    pair.point_index,
                ),
                |row| {
                    let p = row.point;
                    (
                        p.resource_index,
                        p.scope_index,
                        p.metric_index,
                        p.point_index,
                    )
                },
            )
            .map_err(|_| CompareError::UnknownCoordinate(index))?;
        let prom = &mut self.prometheus[pi];
        let otlp = &mut self.otlp[oi];
        if prom.pair.is_some() || otlp.pair.is_some() {
            return Err(CompareError::ReusedCoordinate(index));
        }
        let outcome = compare_points(prom, otlp);
        prom.pair = Some(PairCheck {
            declaration_index: index,
            peer_index: oi,
            outcome,
        });
        otlp.pair = Some(PairCheck {
            declaration_index: index,
            peer_index: pi,
            outcome,
        });
        Ok(())
    }
}

fn compare_points(prom: &PromObservation<'_>, otlp: &OtlpObservation<'_>) -> Outcome {
    if !prom.registered_metric || !otlp.registered_metric {
        return Outcome::UnmappedMetric;
    }
    let Ok(ns) = i64::try_from(otlp.point.time_unix_nano) else {
        return Outcome::InvalidOtlpTime;
    };
    if ns == 0 {
        return Outcome::InvalidOtlpTime;
    }
    if ns / 1_000_000 != prom.point.timestamp_ms {
        return Outcome::DifferentTime;
    }
    if ns % 1_000_000 != 0 {
        return Outcome::Submillisecond;
    }
    match (prom.point.placement, otlp.point.placement) {
        (Ok((_, path)), Ok(other)) if path == *other => Outcome::SamePod,
        (Ok(_), Ok(_))
        | (Err(prom::Unresolved::PodUidConflict), _)
        | (_, Err(otlp::Unresolved::PodUidConflict)) => Outcome::UidConflict,
        (Ok(_), Err(_)) => Outcome::PrometheusOnly,
        (Err(_), Ok(_)) => Outcome::OtlpOnly,
        (Err(_), Err(_)) => Outcome::NeitherResolved,
    }
}
