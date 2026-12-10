mod common;

use common::float;
use hourwing_promql::{
    eval::Evaluator, parser::parse_query, InstantSample, MemorySource, Sample, SampleValue, Series,
};
use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint};
use std::sync::Arc;

fn floats(values: &[f64]) -> Vec<SampleValue> {
    values.iter().copied().map(SampleValue::Float).collect()
}

fn histogram() -> SampleValue {
    SampleValue::Histogram(Arc::new(Histogram {
        schema: 1,
        sum: 2.0,
        zero_threshold: 0.001,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![],
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Float {
            count: 3.0,
            zero_count: 3.0,
            positive_counts: vec![],
            negative_counts: vec![],
        },
    }))
}

fn source(values: Vec<SampleValue>) -> MemorySource {
    MemorySource {
        series: vec![Series {
            labels: [
                ("__name__".into(), "m".into()),
                ("job".into(), "test".into()),
            ]
            .into(),
            samples: values
                .into_iter()
                .enumerate()
                .map(|(i, value)| Sample {
                    start_timestamp: 0,
                    timestamp: 1_000 + i as i64 * 1_053,
                    value,
                })
                .collect(),
        }],
    }
}

fn instant(source: &MemorySource, query: &str) -> (Vec<InstantSample>, Vec<String>) {
    let parsed = parse_query(query).unwrap();
    let mut evaluator = Evaluator::new(source).with_query_positions(&parsed);
    let samples = evaluator
        .instant(parsed.expr(), 4_159)
        .unwrap()
        .vector()
        .unwrap();
    let (warnings, infos) = evaluator.annotations(query);
    assert!(warnings.is_empty(), "{query}: {warnings:?}");
    (samples, infos)
}

fn mixed_range_info(column: usize) -> String {
    format!("PromQL info: ignored histograms in a range containing both floats and histograms for metric name \"m\" (1:{column})")
}

#[test]
fn timestamp_functions_use_sample_time_and_break_extrema_ties_by_latest() {
    let mixed = source(vec![
        histogram(),
        SampleValue::Float(5.0),
        SampleValue::Float(5.0),
        histogram(),
    ]);
    for (name, timestamp, mixed_info) in [
        ("ts_of_first_over_time", 1.0, false),
        ("ts_of_last_over_time", 4.159, false),
        ("ts_of_min_over_time", 3.106, true),
        ("ts_of_max_over_time", 3.106, true),
    ] {
        let query = format!("{name}(m[4s])");
        let (samples, infos) = instant(&mixed, &query);
        assert_eq!(samples.len(), 1, "{query}");
        assert_eq!(samples[0].labels.len(), 1, "{query}");
        assert_eq!(samples[0].labels["job"], "test", "{query}");
        assert_eq!(float(&samples[0].value), timestamp, "{query}");
        let expected = mixed_info.then(|| mixed_range_info(21));
        assert_eq!(infos.as_slice(), expected.as_slice(), "{query}");
    }

    let all_nan = source(floats(&[f64::NAN; 4]));
    let (samples, _) = instant(&all_nan, "ts_of_max_over_time(m[4s])");
    assert_eq!(float(&samples[0].value), 4.159);
    let histogram_only = source(vec![histogram()]);
    assert_eq!(
        float(&instant(&histogram_only, "ts_of_last_over_time(m[4s])").0[0].value),
        1.0
    );
    let (samples, infos) = instant(&histogram_only, "ts_of_max_over_time(m[4s])");
    assert!(samples.is_empty() && infos.is_empty());
}

#[test]
fn mad_calculates_both_medians_and_propagates_undefined_values() {
    let query = "mad_over_time(m[4s])";
    for (values, expected) in [
        (&[1.0, 2.0, 7.0, 10.0][..], 3.0),
        (&[f64::NAN, 1.0, 2.0], f64::NAN),
        (&[1.0, f64::INFINITY, f64::INFINITY], f64::NAN),
    ] {
        let (samples, infos) = instant(&source(floats(values)), query);
        let actual = float(&samples[0].value);
        if expected.is_nan() {
            assert!(actual.is_nan(), "{values:?}: {actual}");
        } else {
            assert_eq!(actual, expected);
        }
        assert!(infos.is_empty());
    }

    let mixed = source(vec![SampleValue::Float(5.0), histogram()]);
    let (samples, infos) = instant(&mixed, query);
    assert_eq!(float(&samples[0].value), 0.0);
    assert_eq!(infos, [mixed_range_info(15)]);
    let (samples, infos) = instant(&source(vec![histogram()]), query);
    assert!(samples.is_empty() && infos.is_empty());
}

#[test]
fn smoothing_uses_ordered_factors_and_distinguishes_empty_and_mixed_windows() {
    let query = "double_exponential_smoothing(m[4s], 0.25, 0.75)";
    let data = source(floats(&[1.0, 2.0, 7.0, 10.0]));
    let (samples, infos) = instant(&data, query);
    assert_eq!(float(&samples[0].value), 6.8125);
    assert!(infos.is_empty());

    let dynamic = parse_query("double_exponential_smoothing(m[4s], time()/10, 0.75)").unwrap();
    let matrix = Evaluator::new(&data)
        .range(dynamic.expr(), 2_159, 4_159, 1_000)
        .unwrap()
        .matrix()
        .unwrap();
    assert_eq!(matrix[0].samples.len(), 3);
    for (sample, expected) in matrix[0].samples.iter().zip([2.0, 4.2636, 8.19589033]) {
        assert!((float(&sample.value) - expected).abs() < 1e-12);
    }

    let mixed = source(vec![SampleValue::Float(5.0), histogram()]);
    let (samples, infos) = instant(&mixed, query);
    assert!(samples.is_empty());
    assert_eq!(infos, [mixed_range_info(30)]);

    let histogram_only = source(vec![histogram()]);
    let (samples, infos) = instant(&histogram_only, query);
    assert!(samples.is_empty() && infos.is_empty());
    let query = "double_exponential_smoothing(m[4s], 0, 1)";
    let (samples, infos) = instant(&MemorySource::default(), query);
    assert!(samples.is_empty() && infos.is_empty());
    for (query, expected) in [
        (
            query,
            "invalid smoothing factor. Expected: 0 < sf < 1, got: 0.000000",
        ),
        (
            "double_exponential_smoothing(m[4s], 0.25, -Inf)",
            "invalid trend factor. Expected: 0 < tf < 1, got: -Inf",
        ),
    ] {
        let parsed = parse_query(query).unwrap();
        let error = Evaluator::new(&histogram_only)
            .instant(parsed.expr(), 4_159)
            .unwrap_err();
        assert_eq!(error.message, expected, "{query}");
    }
}
