mod common;
use common::float;
use hourwing_promql::SampleValue;
use hourwing_promql::{
    eval::Evaluator, parser::parse, InstantSample, MemorySource, Sample, Series, STALE_NAN,
};

fn series(metric: &str, job: &str, instance: &str, values: &[f64]) -> Series {
    Series {
        labels: [
            ("__name__".into(), metric.into()),
            ("job".into(), job.into()),
            ("instance".into(), instance.into()),
        ]
        .into(),
        samples: values
            .iter()
            .enumerate()
            .map(|(i, &value)| Sample {
                start_timestamp: 0,
                timestamp: i as i64 * 1_000,
                value: SampleValue::Float(value),
            })
            .collect(),
    }
}

fn instant(data: &MemorySource, query: &str, timestamp: i64) -> Vec<InstantSample> {
    Evaluator::new(data)
        .instant(&parse(query).unwrap(), timestamp)
        .unwrap()
        .vector()
        .unwrap()
}

#[test]
fn aggregation_uses_population_variance_and_one_per_present_group() {
    let data = MemorySource {
        series: vec![
            series("m", "finite", "a", &[1.0, 2.0]),
            series("m", "finite", "b", &[5.0, f64::from_bits(STALE_NAN)]),
            series("m", "nan", "a", &[f64::NAN]),
            series("m", "neg_inf", "a", &[f64::NEG_INFINITY]),
            series("m", "pos_inf", "a", &[f64::INFINITY]),
        ],
    };
    for (op, expected) in [("stddev", 2.0), ("stdvar", 4.0), ("group", 1.0)] {
        let query = format!("{op} by (job) (m)");
        let result = instant(&data, &query, 0);
        assert_eq!(result.len(), 4);
        for sample in result {
            assert_eq!(sample.labels.len(), 1);
            if sample.labels["job"] == "finite" || op == "group" {
                assert_eq!(float(&sample.value), expected, "{query}");
            } else {
                assert!(float(&sample.value).is_nan(), "{query}");
            }
        }
        assert!(instant(&data, &format!("{op}(missing)"), 0).is_empty());
    }
    let grouped = instant(&data, "group by (__name__,job) (m)", 0);
    assert!(grouped.iter().all(|p| p.labels["__name__"] == "m"));
    let grouped = instant(&data, "group(m) without (instance)", 0);
    assert!(grouped.iter().all(|p| p.labels.len() == 1));

    let result = Evaluator::new(&data)
        .range(&parse("stdvar by (job) (m)").unwrap(), 0, 1_000, 1_000)
        .unwrap()
        .matrix()
        .unwrap();
    assert_eq!(result[0].labels["job"], "finite");
    assert_eq!(
        result[0].samples,
        [
            Sample {
                start_timestamp: 0,
                timestamp: 0,
                value: SampleValue::Float(4.0)
            },
            Sample {
                start_timestamp: 0,
                timestamp: 1_000,
                value: SampleValue::Float(0.0)
            },
        ]
    );
}

#[test]
fn variance_and_quantile_follow_float_windows_and_dynamic_percentiles() {
    let data = MemorySource {
        series: vec![
            series(
                "m",
                "finite",
                "a",
                &[1.0, 3.0, 9.0, f64::from_bits(STALE_NAN), 15.0],
            ),
            series("m", "nan", "a", &[0.0, f64::NAN, 3.0]),
            series("m", "inf", "a", &[f64::NEG_INFINITY, 0.0, f64::INFINITY]),
            series(
                "precision",
                "finite",
                "a",
                &[1e16, 1e16 + 2.0, 1e16 + 8.0, 1e16 + 14.0],
            ),
        ],
    };
    for (query, expected) in [
        (r#"stddev_over_time(m{job="finite"}[2s])"#, 3.0),
        (r#"stdvar_over_time(m{job="finite"}[2s])"#, 9.0),
        (r#"stdvar_over_time(m{job="finite"}[1ms])"#, 0.0),
        (
            r#"stdvar_over_time(m{job="finite"}[2s] @ 2 offset 1s)"#,
            1.0,
        ),
        (r#"quantile_over_time(0.25, m{job="finite"}[2s])"#, 4.5),
        (r#"quantile_over_time(0, m{job="inf"}[2s])"#, 0.0),
        (r#"quantile_over_time(1, m{job="inf"}[2s])"#, f64::INFINITY),
        (
            r#"quantile_over_time(0.5, m{job="inf"}[2s])"#,
            f64::INFINITY,
        ),
        (
            r#"quantile_over_time(-1, m{job="finite"}[2s])"#,
            f64::NEG_INFINITY,
        ),
        (
            r#"quantile_over_time(2, m{job="finite"}[2s])"#,
            f64::INFINITY,
        ),
    ] {
        let result = instant(&data, query, 2_000);
        assert_eq!(result.len(), 1, "{query}");
        assert_eq!(result[0].labels.len(), 2, "{query}");
        assert_eq!(float(&result[0].value), expected, "{query}");
    }
    for query in [
        r#"stddev_over_time(m{job="nan"}[2s])"#,
        r#"stdvar_over_time(m{job="inf"}[1ms])"#,
        r#"quantile_over_time(NaN, m{job="finite"}[2s])"#,
        r#"quantile_over_time(0, m{job="nan"}[2s])"#,
        r#"quantile_over_time(0.5, m{job="nan"}[2s])"#,
    ] {
        assert!(
            float(&instant(&data, query, 2_000)[0].value).is_nan(),
            "{query}"
        );
    }

    let result = Evaluator::new(&data)
        .range(
            &parse(r#"quantile_over_time(time()/4, m{job="finite"}[2s])"#).unwrap(),
            1_000,
            4_000,
            1_000,
        )
        .unwrap()
        .matrix()
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(
        result[0].samples,
        [
            Sample {
                start_timestamp: 0,
                timestamp: 1_000,
                value: SampleValue::Float(1.5)
            },
            Sample {
                start_timestamp: 0,
                timestamp: 2_000,
                value: SampleValue::Float(6.0)
            },
            Sample {
                start_timestamp: 0,
                timestamp: 3_000,
                value: SampleValue::Float(9.0)
            },
            Sample {
                start_timestamp: 0,
                timestamp: 4_000,
                value: SampleValue::Float(15.0)
            },
        ]
    );
    assert_eq!(
        float(&instant(&data, "stdvar_over_time(precision[4s])", 3_000)[0].value),
        29.0
    );
    assert!(instant(&data, "stddev_over_time(missing[1s])", 2_000).is_empty());
}

#[test]
fn sort_keeps_labels_nan_last_and_range_matrices_in_label_order() {
    let data = MemorySource {
        series: vec![
            series("m", "sort", "a", &[2.0, 20.0]),
            series("m", "sort", "b", &[f64::INFINITY, -2.0]),
            series("m", "sort", "c", &[f64::NAN, f64::NAN]),
            series("m", "sort", "d", &[f64::NEG_INFINITY, f64::INFINITY]),
            series("m", "sort", "e", &[5.0, f64::NEG_INFINITY]),
        ],
    };
    for (query, expected) in [
        ("sort(m)", ["d", "a", "e", "b", "c"]),
        ("sort_desc(m)", ["b", "e", "a", "d", "c"]),
    ] {
        let result = instant(&data, query, 0);
        assert_eq!(
            result
                .iter()
                .map(|p| p.labels["instance"].as_str())
                .collect::<Vec<_>>(),
            expected
        );
        assert!(result.iter().all(|p| p.labels["__name__"] == "m"));
        assert!(float(&result[4].value).is_nan());
        let matrix = Evaluator::new(&data)
            .range(&parse(query).unwrap(), 0, 1_000, 1_000)
            .unwrap()
            .matrix()
            .unwrap();
        assert_eq!(
            matrix
                .iter()
                .map(|s| s.labels["instance"].as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "c", "d", "e"]
        );
        assert_eq!(
            matrix[1].samples[1],
            Sample {
                start_timestamp: 0,
                timestamp: 1_000,
                value: SampleValue::Float(-2.0)
            }
        );
        assert!(float(&matrix[2].samples[1].value).is_nan());
    }
    let derived = instant(&data, "sort(abs(m))", 0);
    assert!(derived.iter().all(|p| !p.labels.contains_key("__name__")));
}

#[test]
fn new_kernels_respect_query_budgets() {
    let data = MemorySource {
        series: (0..64)
            .map(|n| series("m", "budget", &n.to_string(), &[f64::from(n)]))
            .collect(),
    };
    let mut eval = Evaluator::new(&data);
    eval.max_eval_steps = 224;
    assert!(eval.instant(&parse("stddev(m)").unwrap(), 0).is_ok());
    for expr in ["sort(m)", "sort_desc(m)"] {
        assert!(eval
            .instant(&parse(expr).unwrap(), 0)
            .unwrap_err()
            .message
            .contains("work budget"));
    }
    eval.max_eval_steps = 150;
    for expr in ["stdvar(m)", "group(m)"] {
        assert!(eval
            .instant(&parse(expr).unwrap(), 0)
            .unwrap_err()
            .message
            .contains("work budget"));
    }

    let data = MemorySource {
        series: vec![series("m", "budget", "a", &[1.0; 64])],
    };
    let mut eval = Evaluator::new(&data);
    eval.max_eval_steps = 200;
    assert!(eval
        .instant(&parse("stdvar_over_time(m[64s])").unwrap(), 63_000)
        .is_ok());
    assert!(eval
        .instant(&parse("quantile_over_time(1.5,m[64s])").unwrap(), 63_000)
        .is_ok());
    assert!(eval
        .instant(&parse("quantile_over_time(0.5,m[64s])").unwrap(), 63_000)
        .unwrap_err()
        .message
        .contains("work budget"));

    for expr in [
        "sort(1)",
        "stddev(m[1s])",
        "stdvar_over_time(m)",
        "quantile_over_time(m, 0.5)",
    ] {
        assert!(parse(expr).is_err(), "{expr}");
    }
}
