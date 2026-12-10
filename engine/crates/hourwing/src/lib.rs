//! Shared remote-write decoding and the supervised replica data path.
use hourwing_engine::{store::Batch, Error};

#[cfg(unix)]
pub mod cluster_store;
#[cfg(unix)]
pub mod fence;
pub mod receipts;
#[cfg(unix)]
pub mod replica;
#[cfg(unix)]
pub mod shards;

/// Samples per request (across all series). Bounds the materialized batch (~40 B/sample of
/// scratch, batch and sorted rows) independently of how well the protobuf compresses.
pub const MAX_SAMPLES_PER_REQUEST: usize = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum WriteProtocol {
    V1,
    V2,
}

pub fn decode_batch(raw: &[u8]) -> Result<Batch<'_>, Error> {
    decode_batch_with_metadata(raw, None)
}

pub fn decode_batch_with_metadata<'a>(
    raw: &'a [u8],
    metadata: Option<&mut dyn FnMut(hourwing_remote::MetricMetadata<'a>)>,
) -> Result<Batch<'a>, Error> {
    decode_write_request(WriteProtocol::V1, raw, metadata)
}

pub fn decode_write_request<'a>(
    protocol: WriteProtocol,
    raw: &'a [u8],
    metadata: Option<&mut dyn FnMut(hourwing_remote::MetricMetadata<'a>)>,
) -> Result<Batch<'a>, Error> {
    let mut batch = Batch::default();
    let mut first_unchecked_label = None;
    visit_write_request(protocol, raw, metadata, |s, ascii_prefix| {
        // The v2 decoder validates the symbol table. For v1, an ASCII wire
        // prefix proves all label strings in that series are valid UTF-8.
        if first_unchecked_label.is_none() && ascii_prefix.is_some_and(|p| !p.is_ascii()) {
            first_unchecked_label = Some(batch.labels.len());
        }
        let labels = s
            .labels
            .iter()
            .filter(|l| !l.value.is_empty())
            .map(|l| (l.name, l.value));
        push_write_series(
            &mut batch,
            labels,
            &s.samples,
            &mut s.histograms,
            &s.start_timestamps,
            protocol,
        )
    })?;
    // Finish structural decoding before returning a text error, including any later metadata.
    if let Some(start) = first_unchecked_label {
        for (n, v) in &batch.labels[start..] {
            if std::str::from_utf8(n).is_err() || std::str::from_utf8(v).is_err() {
                return Err(Error::invalid("label names and values must be valid UTF-8"));
            }
        }
    }
    Ok(batch)
}

fn count_request_rows(
    current: usize,
    series_rows: usize,
) -> Result<usize, hourwing_remote::ProtoError> {
    current
        .checked_add(series_rows)
        .filter(|total| *total <= MAX_SAMPLES_PER_REQUEST)
        .ok_or(hourwing_remote::ProtoError(
            "too many samples in one request",
        ))
}

fn visit_write_request<'a>(
    protocol: WriteProtocol,
    raw: &'a [u8],
    metadata: Option<&mut dyn FnMut(hourwing_remote::MetricMetadata<'a>)>,
    mut visit: impl FnMut(
        &mut hourwing_remote::SeriesBuf<'a>,
        Option<&[u8]>,
    ) -> Result<(), hourwing_remote::ProtoError>,
) -> Result<(), Error> {
    use hourwing_remote::ProtoError;

    let mut scratch = hourwing_remote::SeriesBuf::default();
    let mut rows = 0;
    let mut stage = |s: &mut hourwing_remote::SeriesBuf<'a>, prefix: Option<&[u8]>| {
        if s.exemplars != 0 {
            return Err(ProtoError("exemplars are not supported"));
        }
        if protocol == WriteProtocol::V1
            && s.histograms.iter().any(|(_, h)| h.uses_custom_buckets())
        {
            return Err(ProtoError("custom native buckets require remote write 2.0"));
        }
        rows = count_request_rows(rows, s.samples.len() + s.histograms.len())?;
        visit(s, prefix)
    };
    match protocol {
        WriteProtocol::V1 => hourwing_remote::visit_series_and_metadata(
            raw,
            &mut scratch,
            |s, prefix| stage(s, Some(prefix)),
            metadata,
        ),
        WriteProtocol::V2 => hourwing_remote::v2::visit_series_and_metadata(
            raw,
            &mut scratch,
            |s| stage(s, None),
            metadata,
        ),
    }
    .map_err(|e| Error::invalid(e.to_string()))
}

fn push_write_series<'a>(
    batch: &mut Batch<'a>,
    labels: impl IntoIterator<Item = hourwing_engine::labels::Label<'a>>,
    samples: &[hourwing_remote::Sample],
    histograms: &mut Vec<(i64, hourwing_remote::histogram::Histogram)>,
    starts: &[i64],
    protocol: WriteProtocol,
) -> Result<(), hourwing_remote::ProtoError> {
    let floats = samples.iter().map(|x| (x.timestamp, x.value));
    if protocol == WriteProtocol::V2 {
        batch
            .push_mixed_series_with_starts(labels, floats, histograms.drain(..), starts)
            .map_err(|_| {
                hourwing_remote::ProtoError("start timestamp count does not match sample count")
            })?;
    } else if histograms.is_empty() {
        batch.push_series(labels, floats);
    } else {
        batch.push_mixed_series(labels, floats, histograms.drain(..));
    }
    Ok(())
}

#[cfg(test)]
mod decode_tests {
    use super::*;
    use hourwing_remote::{encode_series, Sample};

    #[test]
    fn cumulative_request_row_count_accepts_the_last_slot() {
        let almost_full = count_request_rows(0, MAX_SAMPLES_PER_REQUEST - 1).unwrap();
        let full = count_request_rows(almost_full, 1).unwrap();
        assert_eq!(full, MAX_SAMPLES_PER_REQUEST);
        assert_eq!(count_request_rows(full, 0), Ok(full));
        assert_eq!(
            count_request_rows(full, 1),
            Err(hourwing_remote::ProtoError(
                "too many samples in one request"
            ))
        );
    }

    #[test]
    fn checks_only_retained_label_strings() {
        let mut request = Vec::new();
        let sample = Sample {
            timestamp: -1,
            value: f64::from_bits(u64::MAX),
        };
        let large = "值".repeat(80);
        let labels: &[(&[u8], &[u8])] = &[(b"a", b"normal"), (&[0xff], b"")];
        encode_series(&mut request, labels, &[sample]);
        encode_series(&mut request, &[(b"b", large.as_bytes())], &[sample]);
        let batch = decode_batch(&request).unwrap();
        assert_eq!(
            batch.labels.as_slice(),
            [
                (b"a".as_slice(), b"normal".as_slice()),
                (b"b".as_slice(), large.as_bytes())
            ]
        );
        assert_eq!(batch.samples[1].1.to_bits(), u64::MAX);

        for (name, value) in [(b"a".as_slice(), &[0xff][..]), (&[0x80], b"x")] {
            let mut bad = request.clone();
            encode_series(&mut bad, &[(name, value)], &[sample]);
            assert!(decode_batch(&bad)
                .err()
                .unwrap()
                .to_string()
                .contains("valid UTF-8"));
            bad.extend_from_slice(&[0x0a, 4, 0x0a]);
            assert!(decode_batch(&bad)
                .err()
                .unwrap()
                .to_string()
                .contains("truncated field"));
        }
    }

    #[test]
    fn label_after_binary_unknown_field_is_checked_individually() {
        // TimeSeries contains an unknown field, one label in value/name order, then a sample.
        let mut request = vec![
            0x0a, 13, 0x2a, 1, 0xff, 0x0a, 6, 0x12, 1, b'v', 0x0a, 1, b'n', 0x12, 0,
        ];
        let batch = decode_batch(&request).unwrap();
        assert_eq!(
            batch.labels.as_slice(),
            [(b"n".as_slice(), b"v".as_slice())]
        );
        request[9] = 0x80;
        assert!(decode_batch(&request)
            .err()
            .unwrap()
            .to_string()
            .contains("valid UTF-8"));
    }

    #[test]
    fn first_non_ascii_series_can_have_no_retained_labels() {
        let mut request = Vec::new();
        let sample = Sample {
            timestamp: 7,
            value: 1.0,
        };
        encode_series(&mut request, &[(b"a", b"x"), (b"b", b"y")], &[sample]);
        encode_series(&mut request, &[(&[0xff], b"")], &[sample]);
        encode_series(&mut request, &[(b"c", "广州".as_bytes())], &[sample]);
        assert_eq!(decode_batch(&request).unwrap().labels.len(), 3);

        encode_series(&mut request, &[(b"d", &[0xff])], &[sample]);
        let error = decode_batch(&request)
            .err()
            .expect("invalid retained suffix");
        assert!(error.to_string().contains("valid UTF-8"));
    }

    #[test]
    fn p1_retained_unicode_label_is_byte_exact() {
        let mut raw = Vec::new();
        let sample = Sample {
            timestamp: 42,
            value: 7.0,
        };
        encode_series(&mut raw, &[("city", "广州")], &[sample]);
        let batch = decode_batch(&raw).expect("valid UTF-8 labels");
        assert_eq!(
            batch.labels.as_slice(),
            [(b"city".as_slice(), "广州".as_bytes())]
        );
        assert_eq!(batch.n_samples(), 1);
    }
}
