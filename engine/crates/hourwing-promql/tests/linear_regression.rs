mod common;
use common::float;
use hourwing_promql::SampleValue;
use hourwing_promql::{
    eval::Evaluator,
    parser::{parse, Type},
    InstantSample, MemorySource, Sample, Series, STALE_NAN,
};

const BASE: i64 = 1_795_511_400_000;

fn series(case: &str, base: i64, points: &[(i64, f64)]) -> Series {
    Series {
        labels: [
            ("__name__".into(), "gauge".into()),
            ("case".into(), case.into()),
        ]
        .into(),
        samples: points
            .iter()
            .map(|&(offset, value)| Sample {
                start_timestamp: 0,
                timestamp: base + offset,
                value: SampleValue::Float(value),
            })
            .collect(),
    }
}

fn instant(source: &MemorySource, query: &str, time: i64) -> Vec<InstantSample> {
    Evaluator::new(source)
        .instant(&parse(query).unwrap(), time)
        .unwrap()
        .vector()
        .unwrap()
}

#[test]
fn regression_signatures_check_arity_and_argument_types() {
    for query in [
        "deriv(gauge[30s])",
        "predict_linear(gauge[30s], 1h5ms)",
        "predict_linear(gauge[30s], -500ms)",
        "predict_linear(gauge[30s], time() / 2)",
    ] {
        assert_eq!(parse(query).unwrap().type_of(), Type::Vector, "{query}");
    }
    for (query, error) in [
        ("deriv(gauge)", "argument 1 expects Matrix"),
        ("deriv(gauge[30s], 2)", "expects 1 arguments"),
        ("predict_linear(gauge[30s])", "expects 2 arguments"),
        ("predict_linear(1, gauge[30s])", "argument 1 expects Matrix"),
        (
            "predict_linear(gauge[30s], gauge)",
            "argument 2 expects Scalar",
        ),
        (
            "predict_linear(gauge[30s], \"2\")",
            "argument 2 expects Scalar",
        ),
    ] {
        let actual = parse(query).unwrap_err();
        assert!(!actual.unsupported, "{query}: {actual}");
        assert!(actual.to_string().contains(error), "{query}: {actual}");
    }
}

#[test]
fn irregular_windows_fit_every_sample_and_keep_millisecond_precision() {
    let source = MemorySource {
        series: vec![series(
            "irregular",
            BASE,
            &[(-1_000, 1e6), (0, 4.0), (1_000, 10.0), (3_000, 10.0)],
        )],
    };
    for (query, expected) in [
        ("deriv(gauge[5s])", 12.0 / 7.0),
        ("deriv(gauge[4s] offset 1s)", 12.0 / 7.0),
        ("predict_linear(gauge[5s], 2s)", 16.0),
        ("predict_linear(gauge[4s] offset 1s, 2)", 16.0),
        ("predict_linear(gauge[4s] @ 1795511402 offset -1s, 2)", 16.0),
        ("predict_linear(gauge[5s], -500ms)", 82.0 / 7.0),
    ] {
        let result = instant(&source, query, BASE + 4_000);
        assert_eq!(result.len(), 1, "{query}");
        assert_eq!(result[0].labels.len(), 1, "{query}");
        assert_eq!(result[0].labels["case"], "irregular", "{query}");
        assert!(
            (float(&result[0].value) - expected).abs() < 1e-12,
            "{query}: {result:?}"
        );
    }
    for query in [
        "deriv(gauge[3s])",
        "predict_linear(gauge[3s], 2)",
        "deriv(missing[5s])",
    ] {
        assert!(instant(&source, query, BASE + 4_000).is_empty(), "{query}");
    }

    let high_epoch = i64::MAX - 10_000;
    let source = MemorySource {
        series: vec![series(
            "millisecond",
            high_epoch,
            &[(0, 3.0), (1, 5.0), (3, 9.0)],
        )],
    };
    for (query, expected) in [
        ("deriv(gauge[5ms])", 2_000.0),
        ("predict_linear(gauge[5ms], 1ms)", 13.0),
    ] {
        let result = instant(&source, query, high_epoch + 4);
        assert!(
            (float(&result[0].value) - expected).abs() < 1e-10,
            "{query}: {result:?}"
        );
    }
}

#[test]
fn constant_and_nonfinite_values_follow_float_regression_rules() {
    let source = MemorySource {
        series: vec![
            series("constant", BASE, &[(0, f64::MAX), (1_000, f64::MAX)]),
            series("nan", BASE, &[(0, 1.0), (1_000, f64::NAN)]),
            series(
                "positive_inf",
                BASE,
                &[(0, f64::INFINITY), (1_000, f64::INFINITY)],
            ),
            series(
                "negative_inf",
                BASE,
                &[(0, f64::NEG_INFINITY), (1_000, f64::NEG_INFINITY)],
            ),
            series("mixed_inf", BASE, &[(0, 1.0), (1_000, f64::INFINITY)]),
            series(
                "stale",
                BASE,
                &[(0, 2.0), (1_000, f64::from_bits(STALE_NAN)), (2_000, 6.0)],
            ),
            series("one", BASE, &[(2_000, f64::NAN)]),
        ],
    };
    for (query, constant, stale) in [
        ("deriv(gauge[3s])", 0.0, 2.0),
        ("predict_linear(gauge[3s], 1)", f64::MAX, 8.0),
    ] {
        let result = instant(&source, query, BASE + 2_000);
        assert_eq!(result.len(), 6);
        for sample in result {
            assert_eq!(sample.labels.len(), 1, "{query}");
            match sample.labels["case"].as_str() {
                "constant" => assert_eq!(float(&sample.value), constant, "{query}"),
                "stale" => assert_eq!(float(&sample.value), stale, "{query}"),
                "nan" | "positive_inf" | "negative_inf" | "mixed_inf" => {
                    assert!(float(&sample.value).is_nan(), "{query}: {sample:?}");
                }
                other => panic!("unexpected series {other}"),
            }
        }
    }
    for (horizon, expected) in [
        ("Inf", f64::INFINITY),
        ("-Inf", f64::NEG_INFINITY),
        ("NaN", f64::NAN),
    ] {
        let query = format!("predict_linear(gauge[3s], {horizon})");
        for sample in instant(&source, &query, BASE + 2_000) {
            if sample.labels["case"] == "stale" && !expected.is_nan() {
                assert_eq!(float(&sample.value), expected, "{query}");
            } else {
                assert!(float(&sample.value).is_nan(), "{query}: {sample:?}");
            }
        }
    }
}

#[test]
fn fixed_selectors_and_subqueries_use_the_current_prediction_step() {
    let source = MemorySource {
        series: vec![series(
            "linear",
            BASE,
            &[(0, 2.0), (2_000, 6.0), (3_000, 8.0)],
        )],
    };
    for (query, expected) in [
        (
            "sum(predict_linear(gauge[4s] @ start() offset 1s, 2))",
            [14.0, 16.0, 18.0],
        ),
        (
            "sum(predict_linear(gauge[4s] @ start() offset 1s, time() - 1795511404))",
            [10.0, 14.0, 18.0],
        ),
        ("sum(deriv(gauge[5s] @ end()))", [2.0, 2.0, 2.0]),
        (
            "predict_linear(vector(time() - 1795511400)[4s:1s], -1.5)",
            [2.5, 3.5, 4.5],
        ),
    ] {
        let result = Evaluator::new(&source)
            .range(&parse(query).unwrap(), BASE + 4_000, BASE + 6_000, 1_000)
            .unwrap()
            .matrix()
            .unwrap();
        assert_eq!(result.len(), 1, "{query}");
        assert_eq!(result[0].samples.len(), expected.len(), "{query}");
        for (i, (sample, expected)) in result[0].samples.iter().zip(expected).enumerate() {
            assert_eq!(sample.timestamp, BASE + 4_000 + i as i64 * 1_000, "{query}");
            assert!(
                (float(&sample.value) - expected).abs() < 1e-12,
                "{query}: {sample:?}"
            );
        }
    }
}
