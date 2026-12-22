// SPDX-License-Identifier: Apache-2.0
//! Heap payloads retained by cluster reads. Tree entries use their inline
//! sizes, excluding allocator overhead and spare capacity in tree nodes.

use super::*;
use hourwing_remote::histogram::HistogramCounts;
use std::collections::btree_map::Entry;
use std::collections::HashSet;
use std::mem::size_of;

pub(super) fn vec_bytes<T>(v: &Vec<T>) -> usize {
    v.capacity().saturating_mul(size_of::<T>())
}

/// Account for spare slots too. Grow only when the next element needs space.
pub(super) fn reserve_one<T>(v: &mut Vec<T>, held: &mut QueryReservation) -> Result<(), QueryBusy> {
    if v.len() == v.capacity() {
        let extra = v.len().max(1);
        held.add(extra.saturating_mul(size_of::<T>()))?;
        v.reserve_exact(extra);
    }
    Ok(())
}

pub(super) fn label_bytes(labels: &Vec<CanonicalLabel>) -> usize {
    vec_bytes(labels)
        + labels
            .iter()
            .map(|l| l.name.capacity() + l.value.capacity())
            .sum::<usize>()
}

pub(super) fn histogram_bytes(value: &SampleValue) -> usize {
    let SampleValue::Histogram(h) = value else {
        return 0;
    };
    let counts = match &h.counts {
        HistogramCounts::Integer {
            positive_deltas,
            negative_deltas,
            ..
        } => vec_bytes(positive_deltas) + vec_bytes(negative_deltas),
        HistogramCounts::Float {
            positive_counts,
            negative_counts,
            ..
        } => vec_bytes(positive_counts) + vec_bytes(negative_counts),
    };
    size_of::<hourwing_remote::Histogram>()
        + counts
        + vec_bytes(&h.positive_spans)
        + vec_bytes(&h.negative_spans)
        + vec_bytes(&h.custom_values)
}

pub(super) fn row_bytes(rows: &Vec<TimedSample>) -> usize {
    vec_bytes(rows)
        + rows
            .iter()
            .map(|s| histogram_bytes(&s.value))
            .sum::<usize>()
}

fn prom_labels(labels: &PromLabels) -> usize {
    labels
        .iter()
        .map(|(name, value)| {
            size_of_val(name) + name.as_bytes().len() + size_of::<String>() + value.capacity()
        })
        .sum()
}

// Each address is present only while a retained sample owns the Arc. A pinned
// view already pays for the payload, but its identity still matters to PromQL.
struct HistogramRefs {
    count: usize,
    bytes: usize,
}

pub(super) struct SeriesMemory {
    pub(super) held: QueryReservation,
    histograms: HashMap<usize, HistogramRefs>,
}

impl SeriesMemory {
    pub(super) fn new(held: QueryReservation) -> Self {
        Self {
            held,
            histograms: HashMap::new(),
        }
    }

    fn retain(&mut self, value: &SampleValue, pinned: bool) -> usize {
        let SampleValue::Histogram(h) = value else {
            return 0;
        };
        let entry = self
            .histograms
            .entry(Arc::as_ptr(h) as usize)
            .or_insert_with(|| HistogramRefs {
                count: 0,
                bytes: if pinned { 0 } else { histogram_bytes(value) },
            });
        entry.count += 1;
        if entry.count == 1 {
            entry.bytes
        } else {
            0
        }
    }

    fn remove(&mut self, value: &SampleValue) -> usize {
        let SampleValue::Histogram(h) = value else {
            return 0;
        };
        let key = Arc::as_ptr(h) as usize;
        let entry = self.histograms.get_mut(&key).expect("retained histogram");
        entry.count -= 1;
        if entry.count == 0 {
            let bytes = entry.bytes;
            self.histograms.remove(&key);
            return bytes;
        }
        0
    }

    pub(super) fn retain_rows(
        &mut self,
        rows: &[TimedSample],
        pinned: bool,
    ) -> Result<(), QueryBusy> {
        for chunk in rows.chunks(128) {
            let bytes = chunk
                .iter()
                .map(|row| self.retain(&row.value, pinned))
                .sum();
            self.held.add(bytes)?;
        }
        Ok(())
    }

    pub(super) fn finish_remote_series(&mut self, consumed: usize, values: Vec<SampleValue>) {
        let mut released = consumed;
        if !self.histograms.is_empty() {
            released += values.iter().map(|v| self.remove(v)).sum::<usize>();
        }
        drop(values);
        self.held.release(released);
    }

    pub(super) fn reserve_result(&self, value: &Value) -> Result<QueryReservation, QueryBusy> {
        let mut result = self.held.temporary();
        let mut seen = HashSet::new();
        let bytes = value_bytes(value, |v| {
            let SampleValue::Histogram(h) = v else {
                return 0;
            };
            // Only shared results need an identity lookup. An unrelated Arc
            // outside the query never exempts a payload from admission.
            if Arc::strong_count(h) == 1 {
                return histogram_bytes(v);
            }
            let key = Arc::as_ptr(h) as usize;
            if self.histograms.contains_key(&key) || !seen.insert(key) {
                return 0;
            }
            histogram_bytes(v)
        });
        result.add(bytes)?;
        Ok(result)
    }
}

fn value_bytes(value: &Value, mut payload: impl FnMut(&SampleValue) -> usize) -> usize {
    match value {
        Value::Scalar(_) => 0,
        Value::String(s) => s.capacity(),
        Value::Vector(v) => {
            vec_bytes(v)
                + v.iter()
                    .map(|s| prom_labels(&s.labels) + payload(&s.value))
                    .sum::<usize>()
        }
        Value::Matrix(m) => {
            vec_bytes(m)
                + m.iter()
                    .map(|s| {
                        prom_labels(&s.labels)
                            + vec_bytes(&s.samples)
                            + s.samples.iter().map(|p| payload(&p.value)).sum::<usize>()
                    })
                    .sum::<usize>()
        }
    }
}

pub(super) type Stitched = BTreeMap<(ScopeId, Vec<CanonicalLabel>), BTreeMap<i64, TimedSample>>;

/// Only new keys grow the merge. Origin arbitration can replace a sample
/// without retaining another entry. Product rows share their pinned histogram Arc.
pub(super) fn stitch(
    merged: &mut Stitched,
    memory: &mut SeriesMemory,
    scope: ScopeId,
    labels: Vec<CanonicalLabel>,
    samples: Vec<TimedSample>,
    pinned_rows: bool,
) -> Result<(), QueryBusy> {
    let rows = match merged.entry((scope, labels)) {
        Entry::Occupied(e) => e.into_mut(),
        Entry::Vacant(e) => {
            memory.held.add(stitched_bytes(&e.key().1, 0))?;
            e.insert(BTreeMap::new())
        }
    };
    let mut added = 0usize;
    let mut removed = 0usize;
    let count = samples.len();
    for (index, s) in samples.into_iter().enumerate() {
        match rows.entry(s.timestamp_ms) {
            Entry::Occupied(mut e) if s.origin >= e.get().origin => {
                removed += memory.remove(&e.get().value);
                added += memory.retain(&s.value, pinned_rows);
                e.insert(s);
            }
            Entry::Vacant(e) => {
                added += size_of::<(i64, TimedSample)>() + memory.retain(&s.value, pinned_rows);
                e.insert(s);
            }
            _ => {}
        }
        // Bound a single very long series without an atomic update per point.
        if index % 128 == 127 || index + 1 == count {
            memory.held.replace(removed, added)?;
            added = 0;
            removed = 0;
        }
    }
    Ok(())
}

/// Inline map payload and owned label data released when a series is consumed.
pub(super) fn stitched_bytes(labels: &Vec<CanonicalLabel>, rows: usize) -> usize {
    size_of::<(ScopeId, Vec<CanonicalLabel>)>()
        + label_bytes(labels)
        + size_of::<BTreeMap<i64, TimedSample>>()
        + rows * size_of::<(i64, TimedSample)>()
}

pub(super) fn query_rpc_error(context: &str, err: impl std::fmt::Display) -> ClusterHttpError {
    let msg = err.to_string();
    if msg == QUERY_BUSY {
        QueryBusy.into()
    } else if msg == "peer RPC cancelled" || msg == "query cancelled" {
        ClusterHttpError::cancelled()
    } else {
        ClusterHttpError::unavailable(format!("{context}: {msg}"))
    }
}

// SamplesResponse keeps a reusable per-result buffer alongside the assembled
// protobuf. Its capacities are private, so count the two live wire lengths.
fn varint_bytes(value: u64) -> usize {
    (64 - (value | 1).leading_zeros() as usize).div_ceil(7)
}

pub(super) fn message_bytes(body: usize) -> usize {
    1 + varint_bytes(body as u64) + body
}

pub(super) fn remote_series_bytes(
    labels: &[(&[u8], &[u8])],
    times: &[i64],
    values: &[SampleValue],
) -> usize {
    let labels = labels
        .iter()
        .map(|(k, v)| message_bytes(message_bytes(k.len()) + message_bytes(v.len())))
        .sum::<usize>();
    let points = times
        .iter()
        .zip(values)
        .map(|(&t, value)| {
            message_bytes(match value {
                SampleValue::Float(_) => 10 + varint_bytes(t as u64),
                SampleValue::Histogram(h) => hourwing_remote::histogram::sample_len(t, h),
            })
        })
        .sum::<usize>();
    message_bytes(labels + points)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_promql::{InstantSample, RangeSeries};
    use hourwing_remote::histogram::{Histogram, ResetHint, Span};

    fn histogram() -> SampleValue {
        SampleValue::Histogram(Arc::new(Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum: 1.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            negative_spans: Vec::new(),
            custom_values: Vec::new(),
            counts: HistogramCounts::Integer {
                count: 1,
                zero_count: 0,
                positive_deltas: vec![1],
                negative_deltas: Vec::new(),
            },
        }))
    }

    fn row(value: SampleValue) -> TimedSample {
        TimedSample {
            series_id: hourwing_tablet_contract::SeriesId::encode(SlotId(0), 1).unwrap(),
            timestamp_ms: 42,
            start_timestamp_ms: 0,
            value,
            origin: OriginSeq::ZERO,
        }
    }

    #[test]
    fn range_result_shares_source_but_charges_each_new_histogram_once() {
        let input = histogram();
        let computed = histogram();
        let payload = histogram_bytes(&input);
        let samples: Vec<_> = [input.clone(), input.clone(), computed.clone(), computed]
            .into_iter()
            .enumerate()
            .map(|(i, value)| PromSample {
                timestamp: i as i64,
                start_timestamp: 0,
                value,
            })
            .collect();
        let samples_bytes = vec_bytes(&samples);
        let matrix = vec![RangeSeries {
            drop_name: false,
            labels: PromLabels::new(),
            samples,
            window_start: 0,
            window_end: 3,
        }];
        let limit = vec_bytes(&matrix) + samples_bytes + 2 * payload;
        let value = Value::Matrix(matrix);
        for pinned in [false, true] {
            let pool = QueryMemory::new(limit);
            let mut pin = pool.reservation();
            if pinned {
                pin.add(payload).unwrap();
            }
            let mut source = SeriesMemory::new(pool.reservation());
            let rows = [row(input.clone()), row(input.clone())];
            source.retain_rows(&rows, pinned).unwrap();
            assert_eq!(pool.used(), payload);
            let result = source.reserve_result(&value).unwrap();
            assert_eq!(pool.used(), limit);
            drop(result);
            assert_eq!(pool.used(), payload);
            drop(source);
            assert_eq!(pool.used(), if pinned { payload } else { 0 });
            drop(pin);
            assert_eq!(pool.used(), 0);
        }
    }

    #[test]
    fn distinct_vector_histograms_still_return_typed_memory_error() {
        let first = histogram();
        let second = histogram();
        let payload = histogram_bytes(&first);
        let vector = Vec::from([first, second].map(|value| InstantSample {
            labels: PromLabels::new(),
            value,
            drop_name: false,
        }));
        let pool = QueryMemory::new(vec_bytes(&vector) + 2 * payload - 1);
        let memory = SeriesMemory::new(pool.reservation());
        let value = Value::Vector(vector);
        assert!(matches!(memory.reserve_result(&value), Err(QueryBusy)));
        let error = encode_promql_success(
            &memory,
            value,
            0,
            0,
            None,
            (Vec::new(), Vec::new()),
            Instant::now() + Duration::from_secs(5),
        )
        .err()
        .unwrap();
        assert_eq!(error.status_code, 503);
        assert_eq!(error.error_type, "query_memory");
        assert_eq!(error.message, QUERY_BUSY);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn stitched_replacement_keeps_only_the_winner_charged_in_promql() {
        let labels = vec![CanonicalLabel::new("__name__", "latency").unwrap()];
        let inline = stitched_bytes(&labels, 1);
        let old = row(histogram());
        let winner = TimedSample {
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            ..row(histogram())
        };
        let payload = histogram_bytes(&winner.value);
        let pool = QueryMemory::new(inline + payload);
        let mut memory = SeriesMemory::new(pool.reservation());
        let mut merged = Stitched::new();
        for sample in [old.clone(), winner, old] {
            stitch(
                &mut merged,
                &mut memory,
                ScopeId::DEFAULT,
                labels.clone(),
                vec![sample],
                false,
            )
            .unwrap();
            assert_eq!(pool.used(), inline + payload);
        }
        let rows = merged.into_values().next().unwrap();
        let sample = rows.into_values().next().unwrap();
        assert_ne!(sample.origin, OriginSeq::ZERO);
        memory.held.release(inline);
        let vector = vec![InstantSample {
            labels: PromLabels::new(),
            value: sample.value.clone(),
            drop_name: false,
        }];
        let expected = payload + vec_bytes(&vector);
        let value = Value::Vector(vector);
        let result = memory.reserve_result(&value).unwrap();
        assert_eq!(pool.used(), expected);
        drop(result);
        drop(memory);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn remote_series_release_last_shared_payload_and_leave_pins_alone() {
        let shared = histogram();
        let payload = histogram_bytes(&shared);
        let labels = |name: &str| vec![CanonicalLabel::new("__name__", name).unwrap()];
        let inline = stitched_bytes(&labels("a"), 1);
        let first = stitched_bytes(&labels("a"), 2);
        for pinned in [false, true] {
            let limit = first + inline + 2 * payload;
            let pool = QueryMemory::new(limit);
            let mut pin = pool.reservation();
            if pinned {
                pin.add(2 * payload).unwrap();
            }
            let mut memory = SeriesMemory::new(pool.reservation());
            let mut merged = Stitched::new();
            for name in ["a", "b"] {
                let mut rows = vec![row(shared.clone())];
                if name == "a" {
                    rows.push(TimedSample {
                        timestamp_ms: 43,
                        ..row(histogram())
                    });
                }
                stitch(
                    &mut merged,
                    &mut memory,
                    ScopeId::DEFAULT,
                    labels(name),
                    rows,
                    pinned,
                )
                .unwrap();
            }
            assert_eq!(pool.used(), limit);
            for (i, ((_, labels), rows)) in merged.into_iter().enumerate() {
                let consumed = stitched_bytes(&labels, rows.len());
                let values: Vec<_> = rows.into_values().map(|s| s.value).collect();
                memory.finish_remote_series(consumed, values);
                let remaining = match (i, pinned) {
                    (0, false) => inline + payload,
                    (0, true) => inline + 2 * payload,
                    (_, false) => 0,
                    (_, true) => 2 * payload,
                };
                assert_eq!(pool.used(), remaining);
            }
            assert!(memory.histograms.is_empty());
            drop(pin);
            assert_eq!(pool.used(), 0);
        }
    }

    #[test]
    fn remote_wire_charge_matches_encoder_across_varint_boundaries() {
        let labels: &[(&[u8], &[u8])] = &[(b"__name__", b"counter"), (b"id", &[b'x'; 128])];
        let times = [-1, 127, 128, 16_384];
        let values = vec![SampleValue::Float(1.0); times.len()];
        let mut response = SamplesResponse::new(4096);
        response.push_mixed_series(labels, &times, &values).unwrap();
        response.finish_result().unwrap();
        assert_eq!(
            message_bytes(remote_series_bytes(labels, &times, &values)),
            response.into_bytes().len()
        );
    }

    #[test]
    fn duplicate_origin_charges_once_and_failed_merge_releases_all() {
        let labels = vec![CanonicalLabel::new("__name__", "counter").unwrap()];
        let bytes = stitched_bytes(&labels, 1);
        let pool = QueryMemory::new(bytes);
        let sample = row(SampleValue::Float(1.0));
        {
            let mut held = SeriesMemory::new(pool.reservation());
            let mut map = Stitched::new();
            for _ in 0..2 {
                stitch(
                    &mut map,
                    &mut held,
                    ScopeId::DEFAULT,
                    labels.clone(),
                    vec![sample.clone()],
                    false,
                )
                .unwrap();
                assert_eq!(pool.used(), bytes);
            }
            let next = TimedSample {
                timestamp_ms: 43,
                ..sample
            };
            assert!(stitch(
                &mut map,
                &mut held,
                ScopeId::DEFAULT,
                labels,
                vec![next],
                false
            )
            .is_err());
        }
        assert_eq!(pool.used(), 0);
    }
}
