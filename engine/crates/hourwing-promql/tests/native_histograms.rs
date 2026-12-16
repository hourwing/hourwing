mod common;

use common::float;
use hourwing_promql::{
    eval::Evaluator, parser::parse_query, MemorySource, Sample, SampleValue, Series, Value,
};
use hourwing_remote::histogram::{
    Histogram, HistogramCounts, ResetHint, Span, CUSTOM_BUCKETS_SCHEMA,
};
use std::sync::Arc;

fn hist(schema: i32, bounds: Vec<f64>, offset: i32, counts: &[f64], sum: f64) -> Histogram {
    Histogram {
        schema,
        zero_threshold: 0.0,
        sum,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![Span {
            offset,
            length: counts.len() as u32,
        }],
        negative_spans: vec![],
        custom_values: bounds,
        counts: HistogramCounts::Float {
            count: counts.iter().sum(),
            zero_count: 0.0,
            positive_counts: counts.to_vec(),
            negative_counts: vec![],
        },
    }
}

fn native(histogram: Histogram) -> SampleValue {
    SampleValue::Histogram(Arc::new(histogram))
}

#[test]
fn sliding_histogram_and_mixed_windows_preserve_results_and_annotations() {
    let source = MemorySource {
        series: vec![series(
            "requests_total",
            (1..=40)
                .map(|i| match i {
                    13..=20 => SampleValue::Float(f64::from(i)),
                    26 => SampleValue::Float(f64::from_bits(hourwing_promql::STALE_NAN)),
                    _ => native(hist(0, vec![], 0, &[f64::from(i % 11), 2.0], 10.0)),
                })
                .collect(),
        )],
    };
    for expr in [
        "sum_over_time(requests_total[6s])",
        "rate(requests_total[6s])",
        "resets(requests_total[6s])",
        "quantile_over_time(0.75, requests_total[6s])",
        "max_over_time(histogram_count(rate(requests_total[6s]))[8s:2s])",
    ] {
        let parsed = parse_query(expr).unwrap();
        let run = |reuse| {
            let mut e = Evaluator::new(&source).with_query_positions(&parsed);
            e.reuse_windows = reuse;
            let value = e.range(parsed.expr(), 1000, 40_000, 1000).unwrap();
            (value, e.annotations(expr))
        };
        assert_eq!(run(true), run(false), "{expr}");
    }
}

fn series(name: &str, values: Vec<SampleValue>) -> Series {
    Series {
        labels: [("__name__".to_owned(), name.to_owned())].into(),
        samples: values
            .into_iter()
            .enumerate()
            .map(|(i, value)| Sample {
                start_timestamp: 0,
                timestamp: 1000 + i as i64 * 1000,
                value,
            })
            .collect(),
    }
}

fn run(source: &MemorySource, query: &str) -> (Value, Vec<String>, Vec<String>) {
    let parsed = parse_query(query).unwrap();
    let mut evaluator = Evaluator::new(source).with_query_positions(&parsed);
    let value = evaluator.instant(parsed.expr(), 4_000).unwrap();
    let (warnings, infos) = evaluator.annotations(query);
    (value, warnings, infos)
}

fn one(value: Value) -> f64 {
    let vector = value.vector().unwrap();
    assert_eq!(vector.len(), 1);
    float(&vector[0].value)
}

#[test]
fn changing_bucket_schema_preserves_small_contributions_to_the_sum() {
    let measurements = [(0, 1e100), (0, 3.1), (1, 1.3), (0, -1e100)]
        .into_iter()
        .enumerate()
        .map(|(index, (schema, sum))| {
            series(
                &format!("duration_{index}"),
                vec![native(hist(schema, vec![], 0, &[1.0], sum))],
            )
        })
        .collect();
    let source = MemorySource {
        series: measurements,
    };
    for (function, expected) in [("sum", 4.4), ("avg", 1.1)] {
        let (value, warnings, infos) = run(
            &source,
            &format!(r#"histogram_sum({function}({{__name__=~"duration_.+"}}))"#),
        );
        assert_eq!(one(value), expected);
        assert!(
            warnings.is_empty() && infos.is_empty(),
            "{warnings:?} {infos:?}"
        );
    }
}

#[test]
fn projections_use_exponential_and_custom_interpolation() {
    // The exponential fixture comes from Prometheus v3.16.0 native_histograms.test.
    let exp = hist(0, vec![], 0, &[1.0, 2.0, 1.0], 5.0);
    let custom = hist(
        CUSTOM_BUCKETS_SCHEMA,
        vec![1.0, 4.0],
        0,
        &[1.0, 2.0, 1.0],
        8.0,
    );
    let source = MemorySource {
        series: vec![
            series("exp", vec![native(exp)]),
            series("custom", vec![native(custom)]),
        ],
    };
    for (query, expected) in [
        ("histogram_count(exp)", 4.0),
        ("histogram_sum(exp)", 5.0),
        ("histogram_avg(exp)", 1.25),
        ("histogram_fraction(1, 2, exp)", 0.5),
        ("histogram_quantile(0.5, exp)", std::f64::consts::SQRT_2),
        ("histogram_count(custom)", 4.0),
        ("histogram_sum(custom)", 8.0),
        ("histogram_avg(custom)", 2.0),
        ("histogram_fraction(2, 4, custom)", 1.0 / 3.0),
        ("histogram_quantile(0.5, custom)", 2.5),
        ("histogram_quantile(1, custom)", 4.0),
    ] {
        let (result, warnings, infos) = run(&source, query);
        assert!((one(result) - expected).abs() <= 1e-12, "{query}");
        assert!(warnings.is_empty() && infos.is_empty(), "{query}");
    }
}

#[test]
fn mixed_windows_keep_only_the_upstream_supported_sample_types() {
    let h = |n| native(hist(0, vec![], 1, &[n], n));
    let source = MemorySource {
        series: vec![series(
            "requests_total",
            vec![
                SampleValue::Float(5.0),
                SampleValue::Float(8.0),
                h(1.0),
                h(3.0),
            ],
        )],
    };
    for name in [
        "rate",
        "increase",
        "delta",
        "sum_over_time",
        "avg_over_time",
    ] {
        let query = format!("{name}(requests_total[4s])");
        let (value, warnings, infos) = run(&source, &query);
        assert!(value.vector().unwrap().is_empty());
        assert_eq!(warnings.len(), 1, "{query}");
        assert!(
            warnings[0].contains("mix of histograms and floats"),
            "{query}"
        );
        assert!(infos.is_empty(), "{query}");
    }
    let (value, warnings, infos) = run(&source, "histogram_count(irate(requests_total[4s]))");
    assert_eq!(one(value), 2.0);
    assert!(warnings.is_empty() && infos.is_empty());
    let (value, warnings, _) = run(&source, "irate(requests_total[4s] @ 3)");
    assert!(
        value.vector().unwrap().is_empty() && warnings[0].contains("mix of histograms and floats")
    );
    for (query, expected) in [
        ("max_over_time(requests_total[4s])", 8.0),
        ("quantile_over_time(0.5, requests_total[4s])", 6.5),
        ("deriv(requests_total[4s])", 3.0),
    ] {
        let (value, warnings, infos) = run(&source, query);
        assert_eq!(one(value), expected, "{query}");
        assert!(
            warnings.is_empty() && infos[0].contains("ignored histograms"),
            "{query}"
        );
    }
    for (query, expected) in [
        ("changes(requests_total[4s])", 3.0),
        ("resets(requests_total[4s])", 1.0),
        ("count_over_time(requests_total[4s])", 4.0),
        ("present_over_time(requests_total[4s])", 1.0),
        ("first_over_time(requests_total[4s])", 5.0),
        ("histogram_count(last_over_time(requests_total[4s]))", 3.0),
    ] {
        let (value, warnings, infos) = run(&source, query);
        assert_eq!(one(value), expected, "{query}");
        assert!(warnings.is_empty() && infos.is_empty(), "{query}");
    }
}

#[test]
fn histogram_aggregates_report_schema_conflicts_and_custom_reconciliation() {
    let a = hist(
        CUSTOM_BUCKETS_SCHEMA,
        vec![1.0, 2.0, 4.0],
        0,
        &[1.0, 2.0, 3.0],
        12.0,
    );
    let b = hist(CUSTOM_BUCKETS_SCHEMA, vec![2.0, 4.0], 0, &[4.0, 5.0], 18.0);
    let source = MemorySource {
        series: vec![
            series("a", vec![native(a.clone()), native(b.clone())]),
            series("b", vec![native(b)]),
            series("exp", vec![native(hist(0, vec![], 0, &[2.0], 2.0))]),
            series("plain", vec![SampleValue::Float(19.0)]),
        ],
    };
    for (query, expected) in [
        ("histogram_count(sum({__name__=~\"a|b\"}))", 18.0),
        ("histogram_sum(avg({__name__=~\"a|b\"}))", 18.0),
        ("histogram_count(sum_over_time(a[4s]))", 15.0),
        ("histogram_sum(avg_over_time(a[4s]))", 15.0),
    ] {
        let (value, warnings, infos) = run(&source, query);
        assert_eq!(one(value), expected, "{query}");
        assert!(warnings.is_empty(), "{query}");
        // Instant selectors see only the later layout for a, so only the range functions reconcile.
        assert_eq!(!infos.is_empty(), query.contains("_over_time"), "{query}");
    }
    let (value, warnings, _) = run(&source, "sum({__name__=~\"a|exp\"})");
    assert!(value.vector().unwrap().is_empty());
    assert!(warnings[0].contains("exponential and custom"));
    let (value, warnings, _) = run(&source, "sum({__name__=~\"a|plain\"})");
    assert!(value.vector().unwrap().is_empty());
    assert!(warnings[0].contains("mix of histograms and floats for aggregation"));
    let (value, warnings, infos) = run(&source, "min({__name__=~\"a|plain\"})");
    assert_eq!(one(value), 19.0);
    assert!(warnings.is_empty() && infos[0].contains("ignored histogram in min aggregation"));
    let (value, _, infos) = run(&source, "2 / a");
    assert!(value.vector().unwrap().is_empty() && infos[0].contains("float / histogram"));
    let (value, warnings, infos) = run(&source, "scalar({__name__=~\"a|plain\"})");
    assert_eq!(value.scalar().unwrap(), 19.0);
    assert!(warnings.is_empty() && infos.is_empty());
}

#[test]
fn histogram_weights_count_toward_the_query_budget() {
    let source = MemorySource {
        series: vec![series("h", vec![native(hist(0, vec![], 0, &[1.0], 1.0))])],
    };
    let query = parse_query("h").unwrap();
    let mut evaluator = Evaluator::new(&source);
    evaluator.max_points = 1;
    assert_eq!(
        evaluator.instant(query.expr(), 1_000).unwrap_err().message,
        "query sample budget exceeded"
    );
}

#[test]
fn subquery_counter_hints_are_recomputed_after_resampling() {
    let source = MemorySource {
        series: vec![Series {
            labels: [("__name__".into(), "samples".into())].into(),
            samples: [
                100.0, 103.0, 106.0, 109.0, 112.0, 3.0, 6.0, 9.0, 12.0, 15.0, 18.0,
            ]
            .into_iter()
            .enumerate()
            .map(|(i, n)| {
                let mut histogram = hist(0, vec![], 0, &[n], n);
                histogram.reset_hint = if i == 5 {
                    ResetHint::Yes
                } else {
                    ResetHint::No
                };
                Sample {
                    start_timestamp: 0,
                    timestamp: i as i64 * 60_000,
                    value: native(histogram),
                }
            })
            .collect(),
        }],
    };
    for (query, expected) in [
        (
            "histogram_count(increase(samples[10m:15s]))",
            30.769230769230766,
        ),
        ("histogram_count(increase(samples[10m:3m]))", 25.0),
    ] {
        let parsed = parse_query(query).unwrap();
        let mut evaluator = Evaluator::new(&source).with_query_positions(&parsed);
        let result = evaluator.instant(parsed.expr(), 600_000).unwrap();
        assert!((one(result) - expected).abs() < 1e-12, "{query}");
        assert_eq!(evaluator.annotations(query), (vec![], vec![]));
    }
    let SampleValue::Histogram(original) = &source.series[0].samples[5].value else {
        panic!("expected retained histogram");
    };
    assert_eq!(original.reset_hint, ResetHint::Yes);
}

#[test]
fn count_projection_infers_reset_hints_without_changing_raw_samples() {
    let sample = |counts: [f64; 2]| native(hist(0, vec![], 0, &counts, 10.0));
    let mut monotonic = series("observations", vec![sample([1.0, 2.0]), sample([2.0, 2.0])]);
    monotonic.labels.insert("instance".into(), "a".into());
    // Total count is unchanged, so reset inference must look at the buckets.
    let mut reset = series("observations", vec![sample([3.0, 0.0]), sample([0.0, 3.0])]);
    reset.labels.insert("instance".into(), "b".into());
    let source = MemorySource {
        series: vec![monotonic, reset],
    };
    let (value, warnings, infos) = run(&source, "histogram_count(sum(observations))");
    assert_eq!(one(value), 7.0);
    assert_eq!(
        warnings,
        ["PromQL warning: conflicting counter resets during histogram aggregation (1:21)"]
    );
    assert!(infos.is_empty());
    let (_, warnings, _) = run(&source, "sum(observations)");
    assert!(warnings.is_empty());
    for series in &source.series {
        for sample in &series.samples {
            let SampleValue::Histogram(hist) = &sample.value else {
                panic!("expected retained histogram");
            };
            assert_eq!(hist.reset_hint, ResetHint::Unknown);
        }
    }
}
