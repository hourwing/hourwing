//! Remote Write bodies as the HTTP handler sees them: the input is decoded both as a raw
//! protobuf body and as a Snappy block, under both protocol versions. A decoded series must
//! survive re-encoding, and every accepted native histogram must encode to the length that
//! `sample_len` predicts, decode again and answer the bucket and quantile queries that PromQL
//! runs on stored data, since a panic aborts a release build.
#![no_main]

use hourwing_remote::histogram::{decode_sample, encode_sample, sample_len, Histogram};
use hourwing_remote::{
    for_each_series, snappy_decompress, v2, visit_series_and_metadata, Sample, SeriesBuf,
};
use libfuzzer_sys::fuzz_target;

/// Decoded bodies above this size are refused before decoding, as `MAX_WRITE_DECODED_BYTES`
/// does on the server, scaled down so that the fuzzer stays fast.
const MAX_DECODED: usize = 1 << 20;

fuzz_target!(|data: &[u8]| {
    decode(data);
    let mut raw = Vec::new();
    if snappy_decompress(data, MAX_DECODED, &mut raw).is_ok() {
        decode(&raw);
    }
});

fn decode(raw: &[u8]) {
    let mut scratch = SeriesBuf::default();
    let mut metadata = |_| {};
    let _ = visit_series_and_metadata(
        raw,
        &mut scratch,
        |series, _through_last_label| {
            check_series(series);
            Ok(())
        },
        Some(&mut metadata),
    );
    let mut scratch = SeriesBuf::default();
    let mut metadata = |_| {};
    let _ = v2::visit_series_and_metadata(
        raw,
        &mut scratch,
        |series| {
            check_series(series);
            Ok(())
        },
        Some(&mut metadata),
    );
}

fn check_series(series: &SeriesBuf<'_>) {
    let labels: Vec<(&[u8], &[u8])> = series.labels.iter().map(|l| (l.name, l.value)).collect();
    let mut encoded = Vec::new();
    hourwing_remote::encode_series(&mut encoded, &labels, &series.samples);
    let mut again = SeriesBuf::default();
    let mut seen = 0;
    for_each_series(&encoded, &mut again, |decoded| {
        seen += 1;
        let names: Vec<(&[u8], &[u8])> = decoded.labels.iter().map(|l| (l.name, l.value)).collect();
        assert_eq!(names, labels, "labels changed through re-encoding");
        assert!(
            same_samples(&decoded.samples, &series.samples),
            "samples changed through re-encoding"
        );
        Ok(())
    })
    .expect("a re-encoded series decodes");
    assert_eq!(seen, 1);
    for (timestamp, histogram) in &series.histograms {
        check_histogram(*timestamp, histogram);
    }
}

fn same_samples(left: &[Sample], right: &[Sample]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(a, b)| a.timestamp == b.timestamp && a.value.to_bits() == b.value.to_bits())
}

fn check_histogram(timestamp: i64, histogram: &Histogram) {
    let mut encoded = Vec::new();
    encode_sample(timestamp, histogram, &mut encoded);
    assert_eq!(encoded.len(), sample_len(timestamp, histogram));
    if histogram.validate().is_err() {
        return;
    }
    let (again_at, again) = decode_sample(&encoded).expect("a valid histogram decodes again");
    assert_eq!(again_at, timestamp);
    assert!(again == *histogram, "histogram changed through re-encoding");
    let _ = histogram.count();
    let _ = histogram.zero_count();
    let _ = histogram.bucket_count();
    let _ = histogram.is_stale();
    for positive in [true, false] {
        for _ in histogram.sparse_buckets(positive) {}
    }
    let _ = histogram.buckets();
    for q in [-1.0, 0.0, 0.25, 0.5, 0.99, 1.0, 2.0, f64::NAN] {
        let _ = histogram.quantile(q);
    }
}
