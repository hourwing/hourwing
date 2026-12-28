// SPDX-License-Identifier: Apache-2.0
//! Opt-in, read-only Pod attribution for a decompressed Remote Write 2.0 request.
//! Retain the original request to replay it against a later trusted capture.
//! A match concerns only the observation instant. It says nothing about the
//! owner of an accumulation interval or whether a write was accepted.

use super::{
    EntityError, EntityScope, PointResolution, PromEntityResolver, MAX_POINTS, MAX_PROBES,
};
use hourwing_remote::{v2::visit_series_and_metadata, ProtoError, SeriesBuf};

const MAX_INPUT_BYTES: usize = 256 << 10;
const MAX_SERIES: usize = 256;

/// Per-request bounds, supplied by the caller on every read.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Decompressed wire bytes, capped at 256 KiB. Decoder scratch is bounded
    /// separately from resolver memory by this cap and the decoder's limits.
    pub max_input_bytes: usize,
    /// All floats and native histograms, including stale markers, up to 8,192.
    pub max_points: usize,
    /// Up to 65,536. Reserve one UID read per point and two alias selections
    /// per nonempty series, then charge each candidate ID probed across them.
    pub max_lookups: usize,
    /// All output capacity plus peak working memory for the current series'
    /// selections and UID read. Pinned histories and directory are separate.
    pub max_bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Observation<'a> {
    /// Zero-based wire ordinal, counting even series with no points.
    pub series_index: usize,
    /// Decoded verbatim. Zero means unset. Never used as identity evidence.
    pub start_timestamp_ms: i64,
    /// Original sample or histogram index, observation time and evidence.
    pub point: PointResolution<'a>,
}

impl<'a> PromEntityResolver<'a> {
    /// Supply the currently authorized issuer and the original **decompressed**
    /// RW2 protobuf bytes. At most 256 series, with 64 KiB of expanded labels
    /// per series and 256 KiB in total. Empty series, metadata and exemplars
    /// contribute no rows. Malformed requests return [EntityError::InvalidInput].
    /// No prefix escapes a decoding, budget or lookup failure.
    pub fn resolve_rw2_request(
        &self,
        caller: EntityScope<'_>,
        raw: &[u8],
        limits: Limits,
    ) -> Result<Vec<Observation<'a>>, EntityError> {
        self.authorize(caller)?;
        if raw.len() > limits.max_input_bytes.min(MAX_INPUT_BYTES) {
            return Err(EntityError::Budget);
        }

        // Validate the entire message before any history read. Symbol references
        // can repeatedly expand the same bytes, including in empty series.
        let mut labels_left = MAX_INPUT_BYTES;
        let mut count = 0usize;
        let mut probes = limits.max_lookups.min(MAX_PROBES);
        visit(raw, |index, series| {
            if index >= MAX_SERIES {
                return Err(EntityError::Budget);
            }
            let (points, labels) = Self::series_size(series)?;
            if series.start_timestamps.len() != points {
                return Err(EntityError::InvalidInput);
            }
            labels_left = labels_left.checked_sub(labels).ok_or(EntityError::Budget)?;
            count = count
                .checked_add(points)
                .filter(|&n| n <= limits.max_points.min(MAX_POINTS))
                .ok_or(EntityError::Budget)?;
            if points != 0 {
                probes = probes.checked_sub(points + 2).ok_or(EntityError::Budget)?;
            }
            Ok(())
        })?;

        // Decode the same immutable bytes again, retaining only the final rows.
        // RW2 forbids mixing sample kinds in a series, so starts align with
        // the single populated array. The RW1 start-timestamp guard stays intact.
        let (mut out, lookup_bytes) = Self::reserve_output(count, limits.max_bytes)?;
        visit(raw, |series_index, series| {
            if series.start_timestamps.is_empty() {
                return Ok(());
            }
            let mut starts = series.start_timestamps.iter();
            probes = self.resolve_points(series, lookup_bytes, probes, |point| {
                out.push(Observation {
                    series_index,
                    start_timestamp_ms: *starts.next().ok_or(EntityError::InvalidInput)?,
                    point,
                });
                Ok(())
            })?;
            Ok(())
        })?;
        Ok(out)
    }
}

// Keep the decoder's callback read-only and preserve resolver failures across
// its ProtoError-only boundary. Even ignored metadata is validated by RW2.
fn visit(
    raw: &[u8],
    mut process: impl FnMut(usize, &SeriesBuf<'_>) -> Result<(), EntityError>,
) -> Result<(), EntityError> {
    let mut failure = EntityError::InvalidInput;
    let mut index = 0;
    visit_series_and_metadata(
        raw,
        &mut SeriesBuf::default(),
        |series| {
            process(index, series).map_err(|error| {
                failure = error;
                ProtoError("RW2 entity resolution stopped")
            })?;
            index += 1;
            Ok(())
        },
        None,
    )
    .map_err(|_| failure)
}
