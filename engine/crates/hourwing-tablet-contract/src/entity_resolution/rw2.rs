// SPDX-License-Identifier: Apache-2.0
//! Explicit, offline Remote Write 2.0 and OTLP attribution comparison.

use super::{
    prom, reserve, Authorized, CompareError, DeclaredPair, EntityError, Limits, MetricResolver,
    OtlpInput, PromObservation, ProtoError, Registration, Report, SeriesBuf, MAX_SERIES,
};
use hourwing_remote::v2::visit_series_and_metadata;

const MAX_LOOKUPS: usize = 65_536;
// OTLP checks the UID and may consult the name index to disprove a match.
const OTLP_LOOKUPS_PER_POINT: usize = 2;

/// The original comparison rows plus the RW2 starts in Prometheus row order.
#[derive(Debug, Eq, PartialEq)]
pub struct Rw2Report<'a> {
    pub report: Report<'a>,
    /// Entry `i` belongs to `report.prometheus[i]`. Zero means unset. A start
    /// can predate the observed Pod and conveys no interval ownership.
    pub start_timestamp_ms: Vec<i64>,
}

impl MetricResolver<'_> {
    /// Compare a decompressed RW2 protobuf and an original OTLP Metrics payload.
    /// Only declared coordinates are compared, at the observation instant.
    /// Replay both inputs and declarations against a new history for corrections.
    ///
    /// [Limits] covers both inputs together, including unpaired rows. The
    /// shared history lookup allowance is capped at 65,536. Reserve two per
    /// OTLP point, then apply the remaining allowance to the entire RW2 request
    /// (UID reads, alias selections and candidate probes). Coordinate searches
    /// are bounded separately by the declaration and point limits.
    pub fn compare_rw2(
        &self,
        prometheus: Authorized<'_, &[u8]>,
        otlp: Authorized<'_, OtlpInput<'_>>,
        declarations: &[DeclaredPair],
        mut limits: Limits,
        max_lookups: usize,
    ) -> Result<Rw2Report<'_>, CompareError> {
        let reg = self.prepare(prometheus, otlp, declarations, &mut limits)?;
        let (registered, count) = reg.rw2_metrics(prometheus.input, &mut limits)?;

        // Limit OTLP before its first history read. Its resolver charges both
        // the temporary point capacity and the resulting observation rows.
        let max_lookups = max_lookups.min(MAX_LOOKUPS);
        limits.max_points = limits.max_points.min(max_lookups / OTLP_LOOKUPS_PER_POINT);
        let otlp = reg.resolve_otlp(otlp.input, &mut limits)?;
        let mut rows = Vec::new();
        let mut starts = Vec::new();
        reserve(&mut rows, count, &mut limits.max_bytes)?;
        reserve(&mut starts, count, &mut limits.max_bytes)?;

        // The RW2 resolver charges its own output and lookup scratch against
        // the balance. Never grow either final vector beyond its reservation.
        let points = reg.prometheus()?.resolve_rw2_request(
            prometheus.owner,
            prometheus.input,
            prom::rw2::Limits {
                max_input_bytes: limits.max_input_bytes,
                max_points: count,
                max_lookups: max_lookups
                    .checked_sub(otlp.len() * OTLP_LOOKUPS_PER_POINT)
                    .ok_or(EntityError::Budget)?,
                max_bytes: limits.max_bytes,
            },
        )?;
        if points.len() != count {
            return Err(EntityError::InvalidInput.into());
        }
        for row in points {
            rows.push(PromObservation {
                series_index: row.series_index,
                point: row.point,
                registered_metric: *registered
                    .get(row.series_index)
                    .ok_or(EntityError::InvalidInput)?,
                pair: None,
            });
            starts.push(row.start_timestamp_ms);
        }
        let mut report = Report {
            owner: reg.binding.owner,
            prometheus: rows,
            otlp,
        };
        for (index, pair) in declarations.iter().enumerate() {
            report.check(index, *pair)?;
        }
        Ok(Rw2Report {
            report,
            start_timestamp_ms: starts,
        })
    }
}

impl Registration<'_> {
    // A conflicting UID or invalid label can mask a metric mismatch in the
    // point's unresolved reason. Check the original name independently, once
    // per wire series (including empty series), using the same RW2 decoder.
    fn rw2_metrics(
        &self,
        input: &[u8],
        limits: &mut Limits,
    ) -> Result<(Vec<bool>, usize), CompareError> {
        let mut registered = Vec::new();
        let available = limits.max_points;
        let mut exhausted = false;
        let decoded = visit_series_and_metadata(
            input,
            &mut SeriesBuf::default(),
            |series| {
                let count = series.samples.len() + series.histograms.len();
                if registered.len() >= MAX_SERIES
                    || count > limits.max_points
                    || reserve(&mut registered, 1, &mut limits.max_bytes).is_err()
                {
                    exhausted = true;
                    return Err(ProtoError("RW2 comparison budget exceeded"));
                }
                limits.max_points -= count;
                registered.push(self.registered_metric(series));
                Ok(())
            },
            None,
        );
        if exhausted {
            return Err(EntityError::Budget.into());
        }
        decoded.map_err(CompareError::InvalidRemoteWrite)?;
        Ok((registered, available - limits.max_points))
    }
}
