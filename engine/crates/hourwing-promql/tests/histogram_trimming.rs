use hourwing_promql::{
    eval::Evaluator, parser, InstantSample, MemorySource, Sample, SampleValue, Series,
};
use hourwing_remote::histogram::{
    Histogram, HistogramCounts, ResetHint, Span, CUSTOM_BUCKETS_SCHEMA,
};
use std::sync::Arc;

fn series(name: &str, job: &str, value: SampleValue) -> Series {
    Series {
        labels: [("__name__".into(), name.into()), ("job".into(), job.into())].into(),
        samples: vec![Sample {
            timestamp: 60_000,
            start_timestamp: 0,
            value,
        }],
    }
}

fn histogram(
    schema: i32,
    sum: f64,
    zero_threshold: f64,
    zero: f64,
    positive: (i32, Vec<f64>),
    negative: (i32, Vec<f64>),
    custom_values: Vec<f64>,
) -> SampleValue {
    let spans = |(offset, buckets): &(i32, Vec<f64>)| {
        if buckets.is_empty() {
            vec![]
        } else {
            vec![Span {
                offset: *offset,
                length: buckets.len() as u32,
            }]
        }
    };
    SampleValue::Histogram(Arc::new(Histogram {
        schema,
        sum,
        zero_threshold,
        reset_hint: ResetHint::Gauge,
        positive_spans: spans(&positive),
        negative_spans: spans(&negative),
        custom_values,
        counts: HistogramCounts::Float {
            count: zero + positive.1.iter().chain(&negative.1).sum::<f64>(),
            zero_count: zero,
            positive_counts: positive.1,
            negative_counts: negative.1,
        },
    }))
}

fn run(source: &MemorySource, expr: &str) -> (Vec<InstantSample>, Vec<String>) {
    let parsed = parser::parse_query(expr).unwrap();
    let mut evaluator = Evaluator::new(source).with_query_positions(&parsed);
    let vector = evaluator
        .instant(parsed.expr(), 60_000)
        .unwrap()
        .vector()
        .unwrap();
    (vector, evaluator.annotations(expr).1)
}

fn native(row: &InstantSample) -> &Histogram {
    let SampleValue::Histogram(histogram) = &row.value else {
        panic!("expected a histogram");
    };
    histogram
}

#[test]
fn trimming_custom_buckets_preserves_names_and_measured_sums_on_a_noop() {
    let source = MemorySource {
        series: vec![series(
            "h",
            "a",
            histogram(
                CUSTOM_BUCKETS_SCHEMA,
                33.0,
                0.0,
                0.0,
                (0, vec![2.0, 4.0]),
                (0, vec![]),
                vec![5.0],
            ),
        )],
    };
    for (expr, count, sum) in [
        ("h </ 1 + 1", 0.8, 0.8),
        ("h >/ 2", 5.2, 24.2),
        ("h </ +Inf", 6.0, 33.0),
        ("h >/ -Inf", 6.0, 33.0),
        ("h >/ +Inf", 0.0, 0.0),
    ] {
        let (vector, infos) = run(&source, expr);
        assert!(infos.is_empty(), "{expr}: {infos:?}");
        assert_eq!(vector[0].labels["__name__"], "h");
        let hist = native(&vector[0]);
        assert!((hist.count() - count).abs() < 1e-12, "{expr}");
        assert!((hist.sum - sum).abs() < 1e-12, "{expr}");
        assert_eq!(hist.reset_hint, ResetHint::Gauge);
        assert_eq!(hist.custom_values, [5.0]);
    }
    let original = run(&source, "h").0;
    assert_eq!(native(&original[0]).sum, 33.0);
}

#[test]
fn trimming_both_sides_of_an_exponential_histogram_partitions_its_zero_bucket() {
    let source = MemorySource {
        series: vec![series(
            "h",
            "a",
            histogram(0, 0.0, 0.5, 2.0, (1, vec![2.0]), (1, vec![2.0]), vec![]),
        )],
    };
    let ideal_sum = 2.0 * std::f64::consts::SQRT_2 + 0.25;
    for (expr, expected_sum) in [("h </ 0", -ideal_sum), ("h >/ 0", ideal_sum)] {
        let (vector, infos) = run(&source, expr);
        let hist = native(&vector[0]);
        assert_eq!(hist.count(), 3.0);
        assert_eq!(hist.zero_count(), 1.0);
        assert_eq!(hist.sum, expected_sum);
        assert!(infos.is_empty());
    }
}

#[test]
fn trim_matching_accepts_only_a_histogram_on_the_left_and_a_float_on_the_right() {
    let hist = histogram(0, 3.0, 0.0, 0.0, (1, vec![2.0]), (0, vec![]), vec![]);
    let source = MemorySource {
        series: vec![
            series("h", "a", hist.clone()),
            series("h", "b", hist),
            series("cutoff", "a", SampleValue::Float(1.0)),
        ],
    };
    let (rows, infos) = run(&source, "h>/on(job) cutoff");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].labels.keys().collect::<Vec<_>>(), ["job"]);
    assert_eq!(rows[0].labels["job"], "a");
    assert_eq!(native(&rows[0]).count(), 2.0);
    assert!(infos.is_empty());

    for (expr, types) in [
        ("cutoff </ 2", "float </ float"),
        ("2 >/ h", "float >/ histogram"),
        ("cutoff </ h", "float </ histogram"),
        ("h >/ h", "histogram >/ histogram"),
    ] {
        let (rows, infos) = run(&source, expr);
        let op = expr.split_whitespace().nth(1).unwrap();
        assert!(rows.is_empty(), "{expr}");
        assert_eq!(infos, [format!(
            "PromQL info: incompatible sample types encountered for binary operator {op:?}: {types} (1:1)"
        )]);
    }
    let (rows, infos) = run(&source, "h </ on() 2");
    assert_eq!(rows.len(), 2);
    assert!(infos.is_empty());

    let mut joined = source.clone();
    let mut second_cutoff = series("cutoff", "a", SampleValue::Float(1.5));
    second_cutoff.labels.insert("variant".into(), "b".into());
    joined.series.push(second_cutoff);
    let (rows, infos) = run(&joined, "h >/ on(job) group_right cutoff");
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.labels["__name__"] == "cutoff"));
    assert!(infos.is_empty());

    let expr = parser::parse("1 </ 2").unwrap();
    assert_eq!(
        Evaluator::new(&source)
            .instant(&expr, 60_000)
            .unwrap_err()
            .message,
        "operator \"</\" not allowed for Scalar operations"
    );
    assert!(parser::parse("h </ bool cutoff").is_err());
}
