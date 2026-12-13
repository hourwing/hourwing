//! OTLP metrics requests, as protobuf and as JSON, decoded and converted as
//! `/api/v1/otlp/v1/metrics` converts them.
#![no_main]

use hourwing_remote::otlp::{convert, decode_json, decode_protobuf, Request, SeriesLimits};
use hourwing_remote::{for_each_series_and_metadata, SeriesBuf};
use libfuzzer_sys::fuzz_target;

const LIMITS: SeriesLimits = SeriesLimits {
    max_labels: 512,
    max_name_bytes: 1024,
    max_value_bytes: 16 * 1024,
};

fuzz_target!(|data: &[u8]| {
    if let Ok(request) = decode_protobuf(data) {
        check(&request);
    }
    if let Ok(request) = decode_json(data) {
        check(&request);
    }
});

/// Every chunk the converter writes is a valid Remote Write 1.0 request whose series have a
/// metric name, and the conversion accounts for every point it rejects.
fn check(request: &Request<'_>) {
    let mut series = 0u64;
    let stats = convert(request, LIMITS, 4096, &mut |chunk: &[u8]| -> Result<(), ()> {
        for_each_series_and_metadata(
            chunk,
            &mut SeriesBuf::default(),
            |s| {
                assert!(s.labels.iter().any(|l| l.name == b"__name__" && !l.value.is_empty()));
                assert!(s.labels.len() <= LIMITS.max_labels);
                for e in &s.exemplars {
                    assert!(s.labels_of(e).iter().all(|l| !l.name.is_empty()));
                }
                series += 1;
                Ok(())
            },
            None,
        )
        .expect("converted chunk decodes");
        Ok(())
    })
    .expect("the emitter never refuses");
    assert_eq!(stats.series, series);
    assert!(stats.rejected_points <= stats.points);
}
