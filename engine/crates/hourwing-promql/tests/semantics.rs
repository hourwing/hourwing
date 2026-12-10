mod common;
use common::float;
use hourwing_promql::SampleValue;
use hourwing_promql::{
    eval::{extrapolated, Evaluator},
    parser::{duration_ms, parse, Expr, Type},
    Labels, MemorySource, RangeSeries, Sample, Series, Value, STALE_NAN,
};
use std::time::Instant;

fn metric(name: &str, points: &[(i64, f64)]) -> Series {
    Series {
        labels: [
            ("__name__".into(), name.into()),
            ("job".into(), "api".into()),
        ]
        .into(),
        samples: points
            .iter()
            .map(|&(timestamp, value)| Sample {
                start_timestamp: 0,
                timestamp,
                value: SampleValue::Float(value),
            })
            .collect(),
    }
}

fn instant(data: &MemorySource, query: &str, timestamp: i64) -> Value {
    Evaluator::new(data)
        .instant(&parse(query).unwrap(), timestamp)
        .unwrap()
}

#[test]
fn timestamp_uses_raw_sample_or_expression_evaluation_time() {
    let data = MemorySource {
        series: vec![metric(
            "m",
            &[
                (1_000, 3.),
                (2_500, -7.),
                (10_000, 9.),
                (11_000, f64::from_bits(STALE_NAN)),
            ],
        )],
    };
    for (query, expected) in [
        ("timestamp(m)", 2.5),
        ("timestamp(m offset 6s)", 2.5),
        ("timestamp((m @ 4 offset 1s))", 2.5),
        ("timestamp(m offset -1s @ 1.5)", 2.5),
        ("timestamp(abs(m @ 3))", 9.),
        ("timestamp(m @ 3 + 1)", 9.),
        ("timestamp(last_over_time(m[4s] @ 3))", 9.),
    ] {
        let got = instant(&data, query, 9_000).vector().unwrap();
        assert_eq!(got.len(), 1, "{query}");
        assert_eq!(
            got[0].labels,
            [("job".into(), "api".into())].into(),
            "{query}"
        );
        assert_eq!(float(&got[0].value), expected, "{query}");
    }
    assert!(instant(&data, "timestamp(m)", 11_000)
        .vector()
        .unwrap()
        .is_empty());
    for (query, expected) in [
        ("sum(timestamp(m @ end() offset 0s))", [1., 1., 1.]),
        ("sum(timestamp(abs(m @ end())))", [0., 1., 2.]),
    ] {
        let res = Evaluator::new(&data)
            .range(&parse(query).unwrap(), 0, 2_000, 1_000)
            .unwrap()
            .matrix()
            .unwrap();
        assert_eq!(
            res[0]
                .samples
                .iter()
                .map(|x| float(&x.value))
                .collect::<Vec<_>>(),
            expected,
            "{query}"
        );
    }
}

#[test]
fn float_range_functions_and_absence_labels() {
    let data = MemorySource {
        series: vec![metric(
            "m",
            &[
                (0, 10.),
                (1_000, 0.),
                (2_000, -0.),
                (3_000, f64::NAN),
                (4_000, f64::NAN),
                (5_000, f64::from_bits(STALE_NAN)),
                (6_000, 5.),
                (7_000, 1.),
            ],
        )],
    };
    for (query, expected) in [
        ("changes(m[8s])", 4.),
        ("resets(m[8s])", 2.),
        ("present_over_time(m[8s])", 1.),
        ("count_over_time(m[8s])", 7.),
        ("present_over_time(m[1s:1s])", 1.),
    ] {
        assert_eq!(
            float(&instant(&data, query, 7_000).vector().unwrap()[0].value),
            expected,
            "{query}"
        );
    }
    for query in [
        r#"absent(m{job="missing",pod=~".*"})"#,
        r#"absent_over_time(m{job="missing",pod=~".*"}[1m])"#,
    ] {
        let got = instant(&data, query, 7_000).vector().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].labels, [("job".into(), "missing".into())].into());
        assert_eq!(float(&got[0].value), 1.);
    }
    assert!(instant(&data, "absent(m)", 7_000)
        .vector()
        .unwrap()
        .is_empty());
    assert!(instant(&data, "absent_over_time(m[1m])", 7_000)
        .vector()
        .unwrap()
        .is_empty());
    assert_eq!(
        instant(&data, r#"absent(sum(m{job="missing"}))"#, 7_000)
            .vector()
            .unwrap()[0]
            .labels,
        Labels::new()
    );
    assert_eq!(
        float(&instant(&data, "absent(m)", 5_000).vector().unwrap()[0].value),
        1.
    );
    assert!(instant(&data, "m", 307_000).vector().unwrap().is_empty());
    assert!(!instant(&data, "m", 306_999).vector().unwrap().is_empty());
}

#[test]
fn parens_metric_source_and_numeric_sign_are_retained_for_query_tree() {
    let Expr::Paren(inner) = parse(r#"(m{job="api",site="west"})"#).unwrap() else {
        panic!("missing parentheses");
    };
    assert_eq!(inner.type_of(), Type::Vector);
    let Expr::Selector { name, matchers, .. } = *inner else {
        panic!("expected selector");
    };
    assert_eq!(name.as_deref(), Some("m"));
    assert_eq!(
        matchers
            .iter()
            .map(|m| (m.name.as_str(), m.value.as_str()))
            .collect::<Vec<_>>(),
        [("__name__", "m"), ("job", "api"), ("site", "west")]
    );
    assert!(matches!(
        parse(r#"{__name__="m"}"#).unwrap(),
        Expr::Selector { name: None, .. }
    ));
    assert!(matches!(parse("-0").unwrap(), Expr::Number(n) if n.is_sign_negative()));
    assert!(matches!(parse("-2^2").unwrap(), Expr::Unary { .. }));
    assert!(matches!(parse("-(2)").unwrap(), Expr::Unary { .. }));
}

#[test]
fn query_budget_counts_empty_subqueries_ranking_and_scanned_candidates() {
    let empty = MemorySource::default();
    for query in [
        "last_over_time(last_over_time(m[100s:1s])[100s:1s])",
        "last_over_time(topk(1, last_over_time(m[100s:1s]))[100s:1s])",
    ] {
        let mut eval = Evaluator::new(&empty);
        eval.max_steps = 100;
        eval.max_eval_steps = 200;
        assert!(eval
            .instant(&parse(query).unwrap(), 0)
            .unwrap_err()
            .message
            .contains("work budget"));
        assert_eq!(
            eval.instant(&parse("1").unwrap(), 0).unwrap(),
            Value::Scalar(1.)
        );
    }

    let data = MemorySource {
        series: vec![metric("m", &[(0, 0.)]); 300],
    };
    let mut eval = Evaluator::new(&data);
    eval.max_eval_steps = 100;
    assert!(eval
        .instant(&parse("missing").unwrap(), 0)
        .unwrap_err()
        .message
        .contains("work budget"));

    let stale = f64::from_bits(STALE_NAN);
    let data = MemorySource {
        series: vec![metric(
            "m",
            &(0..400).map(|t| (t, stale)).collect::<Vec<_>>(),
        )],
    };
    let mut eval = Evaluator::new(&data);
    eval.max_eval_steps = 100;
    assert!(eval
        .instant(&parse("m[1s]").unwrap(), 399)
        .unwrap_err()
        .message
        .contains("work budget"));
}

#[test]
fn deadline_and_depth_are_checked_before_evaluation() {
    for query in [
        "(".repeat(400) + "m" + &")".repeat(400),
        "+".repeat(400) + "1",
        "1+".repeat(80) + "1",
        "1^".repeat(100) + "1",
    ] {
        assert!(
            parse(&query).unwrap_err().message.contains("budget"),
            "{query}"
        );
    }
    let nested = "(".repeat(63) + "1" + &")".repeat(63);
    let empty = MemorySource::default();
    assert_eq!(instant(&empty, &nested, 0), Value::Scalar(1.));
    let mut eval = Evaluator::new(&empty);
    eval.deadline = Some(Instant::now());
    assert!(eval
        .instant(&parse("m").unwrap(), 0)
        .unwrap_err()
        .message
        .contains("deadline"));
}

#[test]
fn extreme_time_arithmetic_is_checked() {
    let empty = MemorySource::default();
    let mut eval = Evaluator::new(&empty);
    assert!(eval
        .instant(&parse("m offset -1s").unwrap(), i64::MAX)
        .unwrap_err()
        .message
        .contains("overflow"));
    assert!(eval
        .instant(&parse("m[1s]").unwrap(), i64::MIN)
        .unwrap_err()
        .message
        .contains("overflow"));
    assert!(parse("m @ 9223372036854776").is_err());
    assert!(duration_ms("9223372036854776").is_err());
    assert_eq!(duration_ms("9223372036854775807ms").unwrap(), i64::MAX);
    let edge = eval
        .range(&parse("time()").unwrap(), i64::MIN, i64::MAX, i64::MAX)
        .unwrap()
        .matrix()
        .unwrap();
    assert_eq!(
        edge[0]
            .samples
            .iter()
            .map(|s| s.timestamp)
            .collect::<Vec<_>>(),
        [i64::MIN, -1, i64::MAX - 1]
    );
    assert!(instant(&empty, "last_over_time(m[1ms:2ms])", i64::MAX)
        .vector()
        .unwrap()
        .is_empty());
    let range = RangeSeries {
        drop_name: false,
        labels: Labels::new(),
        samples: vec![
            Sample {
                start_timestamp: 0,
                timestamp: i64::MIN,
                value: SampleValue::Float(1.),
            },
            Sample {
                start_timestamp: 0,
                timestamp: i64::MAX,
                value: SampleValue::Float(2.),
            },
        ],
        window_start: i64::MIN,
        window_end: i64::MAX,
    };
    assert!(float(&extrapolated(&range, true, true).unwrap()) > 0.0);
}

#[test]
fn generated_label_size_is_bounded_before_expansion() {
    let mut series = metric("m", &[(0, 1.)]);
    series.labels.insert("long".into(), "x".repeat(40_000));
    let data = MemorySource {
        series: vec![series],
    };
    for query in [
        r#"label_join(m, "out", "", "long", "long")"#,
        r#"label_replace(m, "out", "$1$1", "long", "(.*)")"#,
    ] {
        let err = Evaluator::new(&data)
            .instant(&parse(query).unwrap(), 0)
            .unwrap_err();
        assert!(err.message.contains("generated label exceeds query budget"));
    }
}

#[test]
fn wide_regex_and_subquery_range_functions_run_together() {
    let data = MemorySource {
        series: vec![metric("m", &[(0, 4.), (1_000, 7.), (2_000, 3.)])],
    };
    let alternatives: Vec<_> = (0..600).map(|n| format!("api-{n:04}")).collect();
    let query = format!(
        r#"max_over_time(m{{job=~"{}|api"}}[3s:1s])"#,
        alternatives.join("|")
    );
    let result = instant(&data, &query, 2_000).vector().unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(float(&result[0].value), 7.);
}
