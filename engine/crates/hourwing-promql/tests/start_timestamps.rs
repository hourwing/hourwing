mod common;

use common::float;
use hourwing_promql::{
    eval::Evaluator, parser::parse_query, MemorySource, Sample, SampleValue, Series,
};
use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, Span};
use std::sync::Arc;

fn point(timestamp: i64, start_timestamp: i64, value: f64) -> Sample {
    Sample {
        timestamp,
        start_timestamp,
        value: SampleValue::Float(value),
    }
}

fn source(samples: Vec<Sample>) -> MemorySource {
    MemorySource {
        series: vec![Series {
            labels: [("__name__".to_owned(), "requests_total".to_owned())].into(),
            samples,
        }],
    }
}

fn instant(source: &MemorySource, expression: &str, at: i64) -> Vec<f64> {
    let query = parse_query(expression).unwrap();
    Evaluator::new(source)
        .with_query_positions(&query)
        .instant(query.expr(), at)
        .unwrap()
        .vector()
        .unwrap()
        .iter()
        .map(|sample| float(&sample.value))
        .collect()
}

#[test]
fn elapsed_counters_use_start_timestamps_and_subqueries_drop_them() {
    let source = source(vec![
        point(60_000, 20_000, 10.0),
        point(120_000, 60_000, 20.0),
    ]);
    for (query, expected) in [
        ("start_timestamp(requests_total)", 60.0),
        ("increase(requests_total[2m])", 30.0),
        ("rate(requests_total[2m])", 0.25),
        ("irate(requests_total[2m])", 1.0 / 3.0),
        ("resets(requests_total[2m])", 1.0),
        ("increase(requests_total[2m:1m])", 20.0),
        ("resets(requests_total[2m:1m])", 0.0),
        ("delta(requests_total[2m])", 20.0),
    ] {
        assert_eq!(instant(&source, query, 120_000), [expected], "{query}");
    }
    assert!(instant(&source, "start_timestamp(requests_total * 1)", 120_000).is_empty());
    let subquery = parse_query("requests_total[2m:1m]").unwrap();
    let result = Evaluator::new(&source)
        .instant(subquery.expr(), 120_000)
        .unwrap();
    assert!(result.matrix().unwrap()[0]
        .samples
        .iter()
        .all(|p| p.start_timestamp == 0));
}

#[test]
fn shared_boundary_resets_require_a_known_preceding_start() {
    for preceding_start in [0, 60_000, 60_001] {
        let source = source(vec![
            point(60_000, preceding_start, 10.0),
            point(120_000, 60_000, 10.0),
        ]);
        assert_eq!(
            instant(&source, "resets(requests_total[2m])", 120_000),
            [0.0]
        );
        assert_eq!(
            instant(&source, "irate(requests_total[2m])", 120_000),
            [0.0]
        );
    }

    let before_epoch = source(vec![point(-70_000, -95_000, 3.0), point(-10_000, 0, 4.0)]);
    assert_eq!(
        instant(&before_epoch, "start_timestamp(requests_total)", -70_000),
        [-95.0]
    );
    assert_eq!(
        instant(&before_epoch, "start_timestamp(requests_total)", -10_000),
        [0.0]
    );
}

#[test]
fn one_histogram_with_a_start_in_the_window_supports_a_rate() {
    let histogram = Histogram {
        schema: 0,
        zero_threshold: 0.0,
        sum: 24.0,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![Span {
            offset: 1,
            length: 1,
        }],
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: 12,
            zero_count: 0,
            positive_deltas: vec![12],
            negative_deltas: vec![],
        },
    };
    let source = source(vec![Sample {
        timestamp: 120_000,
        start_timestamp: 90_000,
        value: SampleValue::Histogram(Arc::new(histogram)),
    }]);
    assert_eq!(
        instant(
            &source,
            "histogram_count(rate(requests_total[2m]))",
            180_000
        ),
        [0.1]
    );
    assert_eq!(
        instant(
            &source,
            "histogram_sum(increase(requests_total[2m]))",
            180_000
        ),
        [24.0]
    );
    assert_eq!(
        instant(&source, "start_timestamp(requests_total)", 180_000),
        [90.0]
    );
    assert!(instant(&source, "irate(requests_total[2m])", 180_000).is_empty());
    assert!(instant(&source, "rate(requests_total[90s])", 180_000).is_empty());
}

#[test]
fn overlap_warnings_count_series_windows_once() {
    let source = source(vec![
        point(120_000, 0, 60.0),
        point(180_000, 60_000, 120.0),
        point(240_000, 120_000, 180.0),
    ]);
    for (expression, expected) in [
        (
            "rate(requests_total[3m])",
            "PromQL warning: sample has start time that overlaps with previous sample timestamp for metric \"requests_total\" (3 occurrences) (1:6)",
        ),
        (
            "rate(requests_total[3m] @ 240)",
            "PromQL warning: sample has start time that overlaps with previous sample timestamp for metric \"requests_total\" (1:6)",
        ),
    ] {
        let query = parse_query(expression).unwrap();
        let mut evaluator = Evaluator::new(&source).with_query_positions(&query);
        evaluator.range(query.expr(), 180_000, 300_000, 60_000).unwrap();
        assert_eq!(evaluator.annotations(expression).0, [expected]);
    }
}

#[test]
fn rate_diagnostics_use_the_synthetic_selector_position_for_subqueries() {
    let mut source = source(vec![
        point(60_000, 20_000, 10.0),
        point(120_000, 60_000, 20.0),
    ]);
    source.series[0]
        .labels
        .insert("__name__".into(), "requests".into());
    let expression = "(\n increase(requests[2m:1m]))";
    let query = parse_query(expression).unwrap();
    let mut evaluator = Evaluator::new(&source).with_query_positions(&query);
    evaluator.instant(query.expr(), 120_000).unwrap();
    assert_eq!(evaluator.annotations(expression).1, [
        "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: \"requests\" (1:1)"
    ]);
}

#[test]
fn disabling_start_timestamps_restores_timestamp_free_queries() {
    let source = source(vec![
        point(60_000, 20_000, 10.0),
        point(120_000, 60_000, 20.0),
    ]);
    for (expression, expected) in [
        ("increase(requests_total[2m])", vec![20.0]),
        ("rate(requests_total[2m])", vec![1.0 / 6.0]),
        ("irate(requests_total[2m])", vec![1.0 / 6.0]),
        ("resets(requests_total[2m])", vec![0.0]),
        ("start_timestamp(requests_total)", vec![]),
        ("start_timestamp(requests_total * 1)", vec![]),
        ("timestamp(requests_total)", vec![120.0]),
    ] {
        let query = parse_query(expression).unwrap();
        let mut evaluator = Evaluator::new(&source).with_query_positions(&query);
        evaluator.use_start_timestamps = false;
        let result: Vec<_> = evaluator
            .instant(query.expr(), 120_000)
            .unwrap()
            .vector()
            .unwrap()
            .iter()
            .map(|sample| float(&sample.value))
            .collect();
        assert_eq!(result, expected, "{expression}");
        assert!(evaluator.annotations(expression).0.is_empty());
    }
}
