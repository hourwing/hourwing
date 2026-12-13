//! Decoder for Prometheus 3.16's Remote Write 2.0 RC5 request message.

use std::collections::HashSet;

use crate::{
    histogram, limits, metadata::metric_kind, parse_sample_fields, Cur, Exemplar, Label, Limits,
};
use crate::{ExemplarBudget, MetricMetadata, ProtoError, SeriesBuf};

/// Visit each time series and any metadata in a decompressed RW2 request.
///
/// Symbol strings are borrowed from `raw` and validated before visiting. A
/// request with only a symbol table or a labeled series with no samples can
/// succeed. RW2 reserves top-level fields 1–3, including the RW1 payload fields.
///
/// On each successful visit, the sample and histogram counts are the lengths of
/// their vectors in `scratch`. Start timestamps align with those values. The
/// caller decides whether to accept nonzero starts. Exemplars are decoded into
/// `scratch.exemplars`, with their labels in `scratch.exemplar_labels`.
/// Callers must stage callback effects until the whole request succeeds.
pub fn visit_series_and_metadata<'a, F>(
    raw: &'a [u8],
    scratch: &mut SeriesBuf<'a>,
    visit_series: F,
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
) -> Result<(), ProtoError>
where
    F: FnMut(&mut SeriesBuf<'a>) -> Result<(), ProtoError>,
{
    visit(
        raw,
        scratch,
        visit_series,
        metadata,
        &mut ExemplarBudget::default(),
    )
}

/// RW2 equivalent of [`crate::visit_series_with_exemplar_budget`]. Symbol
/// references are checked even when the label cannot be retained.
pub fn visit_series_with_exemplar_budget<'a>(
    raw: &'a [u8],
    visit_series: impl FnMut(&mut SeriesBuf<'a>) -> Result<(), ProtoError>,
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    mut reserve: impl FnMut(usize) -> bool,
) -> Result<usize, ProtoError> {
    let mut budget = ExemplarBudget::new(&mut reserve);
    visit(
        raw,
        &mut SeriesBuf::default(),
        visit_series,
        metadata,
        &mut budget,
    )?;
    Ok(budget.limited)
}

fn visit<'a>(
    raw: &'a [u8],
    scratch: &mut SeriesBuf<'a>,
    mut visit_series: impl FnMut(&mut SeriesBuf<'a>) -> Result<(), ProtoError>,
    mut metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    budget: &mut ExemplarBudget<'_>,
) -> Result<(), ProtoError> {
    // A field-5 series may appear before any or all of the field-4 symbols.
    let (symbols, first_series) = read_symbols(raw)?;
    let Some(first_series) = first_series else {
        return Ok(());
    };
    let mut cursor = Cur {
        b: raw,
        p: first_series,
    };
    let limits = limits();
    while !cursor.eof() {
        match cursor.key()? {
            (5, 2) => {
                let record = parse_series(cursor.len_delim()?, &symbols, scratch, limits, budget)?;
                visit_series(scratch)?;
                if let (Some(visit), Some(record)) = (&mut metadata, record) {
                    visit(record);
                }
            }
            (_, wire) => cursor.skip(wire)?,
        }
    }
    Ok(())
}

fn read_symbols(raw: &[u8]) -> Result<(Vec<&str>, Option<usize>), ProtoError> {
    let mut cursor = Cur { b: raw, p: 0 };
    let mut symbols = Vec::new();
    let mut seen = HashSet::new();
    let mut first_series = None;
    while !cursor.eof() {
        let start = cursor.p;
        match cursor.key()? {
            (4, 2) => {
                let symbol = cursor.string()?;
                if symbols.is_empty() && !symbol.is_empty() {
                    return Err(ProtoError("first RW2 symbol must be empty"));
                }
                if !seen.insert(symbol) {
                    return Err(ProtoError("duplicate RW2 symbol"));
                }
                symbols.push(symbol);
            }
            (5, 2) => {
                first_series.get_or_insert(start);
                cursor.len_delim()?;
            }
            (1..=3, _) => {
                return Err(ProtoError(
                    "reserved RW2 Request field; expected RW2 payload",
                ))
            }
            (4 | 5, _) => return Err(ProtoError("wrong wire type for RW2 Request field")),
            (_, wire) => cursor.skip(wire)?,
        }
    }
    if symbols.is_empty() {
        return Err(ProtoError("missing RW2 symbol table"));
    }
    Ok((symbols, first_series))
}

fn symbol<'a>(cursor: &mut Cur<'_>, symbols: &[&'a str]) -> Result<&'a str, ProtoError> {
    let index = u32::try_from(cursor.varint()?)
        .map_err(|_| ProtoError("RW2 symbol reference exceeds uint32"))?;
    symbols
        .get(index as usize)
        .copied()
        .ok_or(ProtoError("RW2 symbol reference out of bounds"))
}

fn push_label_ref<'a>(
    part: &'a str,
    name: &mut Option<&'a str>,
    labels: &mut Vec<Label<'a>>,
    max_labels: usize,
) -> Result<(), ProtoError> {
    if part.is_empty() {
        return Err(ProtoError("empty RW2 label name or value"));
    }
    match name.take() {
        None => {
            if labels.len() >= max_labels {
                return Err(ProtoError("too many labels in one series"));
            }
            *name = Some(part);
        }
        Some(name) => {
            let name = name.as_bytes();
            if labels.last().is_some_and(|previous| previous.name >= name) {
                return Err(ProtoError("RW2 label names must be unique and sorted"));
            }
            labels.push(Label {
                name,
                value: part.as_bytes(),
            });
        }
    }
    Ok(())
}

fn parse_series<'a>(
    body: &[u8],
    symbols: &[&'a str],
    out: &mut SeriesBuf<'a>,
    limits: Limits,
    budget: &mut ExemplarBudget<'_>,
) -> Result<Option<MetricMetadata<'a>>, ProtoError> {
    out.clear();
    let mut exemplars = 0;
    let mut cursor = Cur { b: body, p: 0 };
    let mut label_name = None;
    let mut metadata = None;
    while !cursor.eof() {
        match cursor.key()? {
            (1, 0) => push_label_ref(
                symbol(&mut cursor, symbols)?,
                &mut label_name,
                &mut out.labels,
                limits.max_labels,
            )?,
            (1, 2) => {
                let mut refs = Cur {
                    b: cursor.len_delim()?,
                    p: 0,
                };
                while !refs.eof() {
                    push_label_ref(
                        symbol(&mut refs, symbols)?,
                        &mut label_name,
                        &mut out.labels,
                        limits.max_labels,
                    )?;
                }
            }
            (field @ (2 | 3), 2) => {
                if out.samples.len() + out.histograms.len() >= limits.max_samples {
                    return Err(ProtoError("too many samples in one series"));
                }
                let body = cursor.len_delim()?;
                let start = if field == 2 {
                    let (sample, start) = parse_sample_fields::<true>(body)?;
                    out.samples.push(sample);
                    start
                } else {
                    let (timestamp, histogram, start) =
                        histogram::decode_sample_fields::<true>(body)?;
                    out.histograms.push((timestamp, histogram));
                    start
                };
                out.start_timestamps.push(start);
            }
            (4, 2) => {
                if exemplars >= limits.max_samples {
                    return Err(ProtoError("too many exemplars in one series"));
                }
                exemplars += 1;
                parse_exemplar(cursor.len_delim()?, symbols, out, limits, budget)?;
            }
            (5, 2) => {
                // Protobuf merges repeated occurrences of the singular message.
                let record = metadata.get_or_insert(MetricMetadata {
                    family: "",
                    kind: "unknown",
                    help: "",
                    unit: "",
                });
                merge_metadata(cursor.len_delim()?, symbols, record)?;
            }
            (1..=5, _) => return Err(ProtoError("wrong wire type for RW2 TimeSeries field")),
            (_, wire) => cursor.skip(wire)?,
        }
    }
    if label_name.is_some() {
        return Err(ProtoError("odd number of RW2 label references"));
    }
    let metric_name = out
        .labels
        .iter()
        .find(|label| label.name == b"__name__")
        .ok_or(ProtoError("missing RW2 __name__ label"))?;
    if !out.samples.is_empty() && !out.histograms.is_empty() {
        return Err(ProtoError(
            "RW2 time series contains both samples and histograms",
        ));
    }
    if let Some(record) = &mut metadata {
        // Label values are slices of the already validated symbol strings.
        record.family = std::str::from_utf8(metric_name.value).expect("validated RW2 symbol");
    }
    Ok(metadata)
}

/// `Exemplar { repeated uint32 labels_refs = 1; double value = 2; int64 timestamp = 3; }`
fn parse_exemplar<'a>(
    body: &[u8],
    symbols: &[&'a str],
    out: &mut SeriesBuf<'a>,
    limits: Limits,
    budget: &mut ExemplarBudget<'_>,
) -> Result<(), ProtoError> {
    let start = out.exemplar_labels.len();
    let mut labels = 0;
    let mut cursor = Cur { b: body, p: 0 };
    let (mut value, mut timestamp) = (0.0, 0);
    let mut name: Option<&str> = None;
    let mut push = |part: &'a str, out: &mut SeriesBuf<'a>| -> Result<(), ProtoError> {
        match name.take() {
            None if part.is_empty() => Err(ProtoError("empty RW2 exemplar label name")),
            None if labels >= limits.max_labels => {
                Err(ProtoError("too many labels in one exemplar"))
            }
            None => {
                name = Some(part);
                Ok(())
            }
            Some(label) => {
                let label = Label {
                    name: label.as_bytes(),
                    value: part.as_bytes(),
                };
                budget.label(out, start, &mut labels, label);
                Ok(())
            }
        }
    };
    while !cursor.eof() {
        match cursor.key()? {
            (1, 0) => push(symbol(&mut cursor, symbols)?, out)?,
            (1, 2) => {
                let mut refs = Cur {
                    b: cursor.len_delim()?,
                    p: 0,
                };
                while !refs.eof() {
                    push(symbol(&mut refs, symbols)?, out)?;
                }
            }
            (2, 1) => value = f64::from_le_bytes(cursor.bytes(8)?.try_into().unwrap()),
            (3, 0) => timestamp = cursor.varint()? as i64,
            (1..=3, _) => return Err(ProtoError("wrong wire type for RW2 Exemplar field")),
            (_, wire) => cursor.skip(wire)?,
        }
    }
    if name.is_some() {
        return Err(ProtoError("odd number of RW2 exemplar label references"));
    }
    let exemplar = Exemplar {
        labels: start..out.exemplar_labels.len(),
        value,
        timestamp,
    };
    budget.finish(out, exemplar, labels);
    Ok(())
}

fn merge_metadata<'a>(
    body: &[u8],
    symbols: &[&'a str],
    record: &mut MetricMetadata<'a>,
) -> Result<(), ProtoError> {
    let mut cursor = Cur { b: body, p: 0 };
    while !cursor.eof() {
        match cursor.key()? {
            (1, 0) => record.kind = metric_kind(cursor.varint()?),
            (3, 0) => record.help = symbol(&mut cursor, symbols)?,
            (4, 0) => record.unit = symbol(&mut cursor, symbols)?,
            (1 | 3 | 4, _) => return Err(ProtoError("wrong wire type for RW2 Metadata field")),
            (_, wire) => cursor.skip(wire)?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::histogram::{HistogramCounts, CUSTOM_BUCKETS_SCHEMA};
    use crate::put_varint;

    const LABELS: &[u8] = &[0x0a, 2, 1, 2];
    const SYMBOLS: &[&[u8]] = &[b"", b"__name__", b"latency", b"job", b"edge"];

    fn message(out: &mut Vec<u8>, field: u64, body: &[u8]) {
        put_varint(out, field << 3 | 2);
        put_varint(out, body.len() as u64);
        out.extend_from_slice(body);
    }

    fn request(symbols: &[&[u8]], series: &[&[u8]]) -> Vec<u8> {
        let mut raw = Vec::new();
        for body in series {
            message(&mut raw, 5, body);
        }
        for s in symbols {
            message(&mut raw, 4, s);
        }
        raw
    }

    fn decode(raw: &[u8]) -> Result<(), ProtoError> {
        visit_series_and_metadata(raw, &mut SeriesBuf::default(), |_| Ok(()), None)
    }

    #[test]
    fn reordered_symbols_metadata_and_mixed_label_packing() {
        // A label pair crosses the packed field boundary and the two Metadata
        // fragments merge. An empty Sample is the protobuf default (0, 0).
        let mut series = vec![0x2a, 4, 0x08, 2, 0x18, 5, 0x08, 1, 0x12, 0];
        series.extend([0x0a, 3, 2, 3, 4, 0x2a, 2, 0x20, 6]);
        let mut raw = request(&SYMBOLS[..1], &[]);
        let mut symbol_table = SYMBOLS[1..].to_vec();
        symbol_table.extend(["延迟".as_bytes(), b"seconds"]);
        raw.extend(request(&symbol_table, &[&series, LABELS]));

        let mut counts = Vec::new();
        let mut records = Vec::new();
        visit_series_and_metadata(
            &raw,
            &mut SeriesBuf::default(),
            |s| {
                counts.push((s.samples.len(), s.histograms.len()));
                if let [sample] = s.samples.as_slice() {
                    assert_eq!((sample.timestamp, sample.value.to_bits()), (0, 0));
                    assert_eq!(s.start_timestamps, [0]);
                    assert_eq!(
                        s.labels[1],
                        Label {
                            name: b"job",
                            value: b"edge"
                        }
                    );
                } else {
                    assert!(s.start_timestamps.is_empty());
                }
                assert_eq!(
                    s.labels[0],
                    Label {
                        name: b"__name__",
                        value: b"latency"
                    }
                );
                Ok(())
            },
            Some(&mut |r| records.push((r.family, r.kind, r.help, r.unit))),
        )
        .unwrap();
        assert_eq!(counts, [(1, 0), (0, 0)]);
        assert_eq!(records, [("latency", "gauge", "延迟", "seconds")]);
    }

    #[test]
    fn visits_starts_and_custom_bounds_at_the_pinned_field_numbers() {
        let mut sample = vec![0x09];
        sample.extend((-0.0_f64).to_le_bytes());
        sample.extend([0x10, 42, 0x18]);
        put_varint(&mut sample, -11_i64 as u64);
        let mut float_series = LABELS.to_vec();
        message(&mut float_series, 2, &sample);
        message(&mut float_series, 2, &[0x10, 43]);

        let mut histogram = vec![0x08, 1, 0x20, 105, 0x5a, 2, 0x10, 1, 0x60, 2, 0x78, 44];
        message(&mut histogram, 16, &1.5_f64.to_le_bytes());
        histogram.extend([0x88, 1, 40]); // Histogram.start_timestamp = 17.
        let mut histogram_series = LABELS.to_vec();
        message(&mut histogram_series, 3, &histogram);

        let raw = request(SYMBOLS, &[&float_series, &histogram_series]);
        let mut counts = Vec::new();
        visit_series_and_metadata(
            &raw,
            &mut SeriesBuf::default(),
            |s| {
                counts.push((s.samples.len(), s.histograms.len()));
                if let [(timestamp, h)] = s.histograms.as_slice() {
                    assert_eq!(*timestamp, 44);
                    assert_eq!(h.schema, CUSTOM_BUCKETS_SCHEMA);
                    assert_eq!(h.custom_values, [1.5]);
                    assert!(matches!(
                        h.counts,
                        HistogramCounts::Integer { count: 1, .. }
                    ));
                    assert_eq!(s.start_timestamps, [40]);
                } else {
                    assert_eq!(s.samples[0].value.to_bits(), (-0.0_f64).to_bits());
                    assert_eq!(s.samples[0].timestamp, 42);
                    assert_eq!(s.start_timestamps, [-11, 0]);
                }
                Ok(())
            },
            None,
        )
        .unwrap();
        assert_eq!(counts, [(2, 0), (0, 1)]);

        // The shared RW1/Remote Read histogram codec still reads field 16.
        let (_, h) = histogram::decode_sample(&histogram).unwrap();
        assert_eq!(h.custom_values, [1.5]);
    }

    #[test]
    fn empty_and_metadata_only_requests_require_rw2_framing() {
        let raw = request(&[b""], &[]);
        visit_series_and_metadata(
            &raw,
            &mut SeriesBuf::default(),
            |_| panic!("no series"),
            None,
        )
        .unwrap();

        let mut series = LABELS.to_vec();
        message(&mut series, 5, &[0x08, 1]);
        let raw = request(SYMBOLS, &[&series]);
        let mut record = None;
        visit_series_and_metadata(
            &raw,
            &mut SeriesBuf::default(),
            |s| {
                assert!(s.samples.is_empty() && s.histograms.is_empty());
                Ok(())
            },
            Some(&mut |r| record = Some(r)),
        )
        .unwrap();
        let record = record.unwrap();
        assert_eq!(
            (record.family, record.kind, record.help, record.unit),
            ("latency", "counter", "", "")
        );

        for raw in [
            &[][..],
            &[0x30, 0],
            &[0x0a, 0],
            &[0x1a, 0],
            &[0x2a, 0],
            &[0x22, 0, 0x0a, 0],
        ] {
            assert!(decode(raw).is_err(), "accepted {raw:02x?}");
        }
        assert!(crate::for_each_series(&raw, &mut SeriesBuf::default(), |_| Ok(())).is_err());
    }

    #[test]
    fn rejects_invalid_symbols_labels_and_nested_fields() {
        for symbols in [[b"".as_slice(), &[0xff]], [b"", b""], [b"first", b"next"]] {
            assert!(decode(&request(&symbols, &[])).is_err());
        }
        // Even a late, unreferenced symbol must fail before any series callback.
        let raw = request(&[b"", b"__name__", b"latency", &[0xff]], &[LABELS]);
        assert!(visit_series_and_metadata(
            &raw,
            &mut SeriesBuf::default(),
            |_| panic!("invalid symbols"),
            None
        )
        .is_err());

        for body in [
            &[0x0a, 1, 1][..],                              // odd number of refs
            &[0x0a, 2, 1, 99],                              // out of bounds
            &[0x0a, 2, 0, 2],                               // empty label name
            &[0x0a, 2, 1, 0],                               // empty label value
            &[0x0a, 2, 3, 4],                               // missing metric name
            &[0x0a, 4, 3, 4, 1, 2],                         // unsorted labels
            &[0x0a, 4, 1, 2, 1, 4],                         // duplicate label name
            &[0x0a, 1, 0x80, 0x08, 2], // packed varint crosses its field boundary
            &[0x08, 0x81, 0x80, 0x80, 0x80, 0x10, 0x08, 2], // uint32 overflow
            &[0x0d, 1, 0, 0, 0],       // wrong wire for labels
            &[0x0a, 2, 1, 2, 0x2a, 2, 0x18, 99], // bad metadata ref without a visitor
            &[0x0a, 2, 1, 2, 0x2a, 2, 0x20, 99], // bad unit ref
            &[0x0a, 2, 1, 2, 0x2a, 2, 0x1a, 0], // bad metadata wire
            &[0x0a, 2, 1, 2, 0x12, 2, 0x1a, 0], // bad sample start wire
            &[0x0a, 2, 1, 2, 0x1a, 3, 0x8a, 1, 0], // bad histogram start wire
            &[0x0a, 2, 1, 2, 0x12, 0, 0x1a, 0], // mixed value types per series
            &[0x0a, 2, 1, 2, 0x12, 1], // bad length
        ] {
            assert!(
                decode(&request(SYMBOLS, &[body])).is_err(),
                "accepted {body:02x?}"
            );
        }
        for raw in [
            &[0x20, 0][..],
            &[0x22, 0, 0x28, 0],
            &[0x22, 1],
            &[0x22, 0, 0x2a, 1],
        ] {
            assert!(decode(raw).is_err(), "accepted {raw:02x?}");
        }
    }

    #[test]
    fn label_and_value_limits_include_all_repeated_fields() {
        let limits = Limits {
            max_labels: 1,
            max_samples: 1,
        };
        let symbols = ["", "__name__", "latency", "job", "edge"];
        let mut scratch = SeriesBuf::default();
        let mut budget = ExemplarBudget::default();
        for tag in [0x12, 0x1a] {
            let mut series = LABELS.to_vec();
            series.extend([tag, 0]);
            assert!(parse_series(&series, &symbols, &mut scratch, limits, &mut budget).is_ok());
            series.extend([tag, 0]);
            assert_eq!(
                parse_series(&series, &symbols, &mut scratch, limits, &mut budget).unwrap_err(),
                ProtoError("too many samples in one series"),
            );
        }
        let mut series = LABELS.to_vec();
        series.extend([0x08, 3, 0x0a, 1, 4]);
        assert_eq!(
            parse_series(&series, &symbols, &mut scratch, limits, &mut budget).unwrap_err(),
            ProtoError("too many labels in one series"),
        );
    }

    #[test]
    fn rw2_discarded_exemplars_still_check_counts_and_references() {
        let limits = Limits {
            max_samples: 1,
            max_labels: 2,
        };
        let symbols = ["", "__name__", "latency", "job", "edge"];
        for (tail, error) in [
            (&[0x22, 0, 0x22, 0][..], "too many exemplars in one series"),
            (
                &[0x22, 7, 0x0a, 5, 3, 4, 3, 4, 3],
                "too many labels in one exemplar",
            ),
            (
                &[0x22, 6, 0x0a, 2, 3, 4, 0x08, 9],
                "RW2 symbol reference out of bounds",
            ),
            (
                &[0x22, 6, 0x0a, 2, 3, 4, 0x08, 3],
                "odd number of RW2 exemplar label references",
            ),
        ] {
            let mut deny = |_| false;
            let mut budget = ExemplarBudget::new(&mut deny);
            let mut scratch = SeriesBuf::default();
            let series = [LABELS, tail].concat();
            assert_eq!(
                parse_series(&series, &symbols, &mut scratch, limits, &mut budget).unwrap_err(),
                ProtoError(error)
            );
            assert_eq!(scratch.exemplars.capacity(), 0);
            assert_eq!(scratch.exemplar_labels.capacity(), 0);
        }
    }

    #[test]
    fn exemplars_decode_and_visitor_errors_flow_to_the_caller() {
        let mut valid = LABELS.to_vec();
        message(&mut valid, 2, &[]);
        let mut with_exemplar = valid.clone();
        // trace_id=edge (symbols 3 and 4 name job and edge), value 2.5 at 7 ms.
        let mut exemplar = vec![0x0a, 2, 3, 4, 0x11];
        exemplar.extend(2.5f64.to_le_bytes());
        exemplar.extend([0x18, 7]);
        message(&mut with_exemplar, 4, &exemplar);
        let raw = request(SYMBOLS, &[&valid, &with_exemplar]);
        let mut staged = Vec::new();
        visit_series_and_metadata(
            &raw,
            &mut SeriesBuf::default(),
            |s| {
                let labels: Vec<_> = s
                    .exemplars
                    .iter()
                    .map(|e| (s.labels_of(e).to_vec(), e.value, e.timestamp))
                    .collect();
                staged.push((s.samples.len(), labels));
                Ok(())
            },
            None,
        )
        .unwrap();
        let job = Label {
            name: b"job",
            value: b"edge",
        };
        assert_eq!(staged, [(1, vec![]), (1, vec![(vec![job], 2.5, 7)])]);

        for (body, error) in [
            (
                &[0x0a, 1, 3][..],
                "odd number of RW2 exemplar label references",
            ),
            (&[0x0a, 2, 0, 4], "empty RW2 exemplar label name"),
            (&[0x10, 1], "wrong wire type for RW2 Exemplar field"),
            (&[0x08, 9], "RW2 symbol reference out of bounds"),
        ] {
            let mut series = valid.clone();
            message(&mut series, 4, body);
            assert_eq!(
                decode(&request(SYMBOLS, &[&series])),
                Err(ProtoError(error))
            );
        }
        assert_eq!(
            visit_series_and_metadata(
                &raw,
                &mut SeriesBuf::default(),
                |_| { Err(ProtoError("caller refused staged series")) },
                None
            ),
            Err(ProtoError("caller refused staged series"))
        );
    }
}
