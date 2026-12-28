// SPDX-License-Identifier: Apache-2.0

use super::{L1Window, TieredWindowOutcome, WindowLimits};
use crate::codec::upsert_lww;
use crate::{decode_samples_page, L1PartReader, WindowQueryError, WindowQueryOutcome};
use hourwing_faultfs::{read_exact_at, File};
use hourwing_tablet_contract::{
    ContractError, Result, SampleValue, SeriesId, TimedExemplar, TimedSample,
};
use std::collections::BTreeMap;
use std::mem::{size_of, size_of_val};

pub(super) struct WindowMerge {
    request: L1Window,
    max_series_quota: usize,
    payload_left: usize,
    lww: BTreeMap<(SeriesId, i64), TimedSample>,
    out: TieredWindowOutcome,
}

impl WindowMerge {
    pub(super) fn new(request: L1Window, limits: WindowLimits) -> Self {
        Self {
            request,
            max_series_quota: limits.max_series_quota,
            payload_left: limits.max_payload_bytes,
            lww: BTreeMap::new(),
            out: TieredWindowOutcome {
                samples: WindowQueryOutcome {
                    active_series_in_window: 0,
                    touched_parts: 0,
                    decoded_pages: 0,
                    series_samples: BTreeMap::new(),
                },
                exemplars: BTreeMap::new(),
                local_parts: 0,
                archived_parts: 0,
                backfill_bytes: 0,
            },
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.payload_left = self
            .payload_left
            .checked_sub(bytes)
            .ok_or(ContractError::InvalidArgument("L1 window payload limit"))?;
        Ok(())
    }

    pub(super) fn append(
        &mut self,
        reader: L1PartReader<impl File>,
        backfill_bytes: Option<usize>,
    ) -> std::result::Result<(), WindowQueryError> {
        let request = self.request;
        let range = request.range.min_ts..=request.range.max_ts;
        // Exemplar-only parts and series have no sample time bounds or bitmap.
        reader.visit_exemplars(|ex| {
            if range.contains(&ex.timestamp_ms) && ex.origin.is_visible_at(request.watermark) {
                let labels = size_of_val(ex.labels.as_slice())
                    + ex.labels
                        .iter()
                        .map(|l| l.name.len() + l.value.len())
                        .sum::<usize>();
                self.charge(size_of::<TimedExemplar>() + labels)?;
                self.out.exemplars.entry(ex.series_id).or_default().push(ex);
            }
            Ok(())
        })?;

        // The L1 reader validated the page spans. Use its public index and
        // checksummed page decoder so a large part cannot materialize all its
        // variable-sized histograms before the payload budget is checked.
        let (meta, pages, _, file) = reader.into_parts();
        let index = meta.series_time_bounds.view();
        let mut frame = Vec::new();
        for page in pages {
            if !page.overlaps_time(request.range)
                || !request.may_see(page.min_origin, page.max_origin)
            {
                continue;
            }
            frame.resize(page.byte_len as usize, 0);
            read_exact_at(&file, &mut frame, page.rel_offset)
                .map_err(|e| ContractError::StorageIo(format!("read L1 window page: {e}")))?;
            self.out.samples.decoded_pages += 1;
            for sample in decode_samples_page(&page, &frame)? {
                if !index.lookup(sample.series_id).is_some_and(|bounds| {
                    (bounds.min_ts..=bounds.max_ts).contains(&sample.timestamp_ms)
                }) {
                    return Err(ContractError::CorruptFormat(
                        "L1 window sample outside series index",
                    )
                    .into());
                }
                if !range.contains(&sample.timestamp_ms)
                    || !sample.origin.is_visible_at(request.watermark)
                {
                    continue;
                }
                self.charge(sample_bytes(&sample))?;
                let series = &mut self.out.samples.series_samples;
                series.entry(sample.series_id).or_default();
                if series.len() > self.max_series_quota {
                    return Err(WindowQueryError::SeriesQuotaExceeded {
                        scope_id: request.scope_id,
                        query_window: request.range,
                        active_series: series.len(),
                        max_series_quota: self.max_series_quota,
                    });
                }
                upsert_lww(&mut self.lww, sample);
            }
        }
        self.out.samples.touched_parts += 1;
        if let Some(bytes) = backfill_bytes {
            self.out.archived_parts += 1;
            self.out.backfill_bytes += bytes;
        } else {
            self.out.local_parts += 1;
        }
        Ok(())
    }

    pub(super) fn finish(mut self) -> TieredWindowOutcome {
        let samples = &mut self.out.samples;
        for ((sid, _), sample) in self.lww {
            samples.series_samples.entry(sid).or_default().push(sample);
        }
        samples.active_series_in_window = samples.series_samples.len();
        for list in self.out.exemplars.values_mut() {
            list.sort_by(TimedExemplar::cmp_order);
            list.dedup_by(|a, b| a.same_point(b));
        }
        self.out
    }
}

fn sample_bytes(sample: &TimedSample) -> usize {
    size_of::<TimedSample>()
        + match &sample.value {
            SampleValue::Float(_) => 0,
            SampleValue::Histogram(h) => {
                // Both integer deltas and float counts occupy eight bytes.
                size_of_val(h.as_ref())
                    + size_of_val(h.positive_spans.as_slice())
                    + size_of_val(h.negative_spans.as_slice())
                    + size_of_val(h.custom_values.as_slice())
                    + h.bucket_count() * size_of::<u64>()
            }
        }
}
