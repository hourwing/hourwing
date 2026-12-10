mod common;
use common::float;
use hourwing_promql::SampleValue;
use hourwing_promql::{
    eval::Evaluator, parser::parse, Labels, MemorySource, Sample, Series, Value,
};

fn run(query: &str, millis: i64) -> Value {
    let data = MemorySource::default();
    Evaluator::new(&data)
        .instant(&parse(query).unwrap(), millis)
        .unwrap()
}

fn sample(query: &str, millis: i64) -> f64 {
    let vector = run(query, millis).vector().unwrap();
    assert_eq!(vector.len(), 1, "{query}");
    assert!(vector[0].labels.is_empty(), "{query}");
    float(&vector[0].value)
}

#[test]
fn scalar_vector_domains_and_special_values() {
    assert_eq!(run("pi()", 0).scalar().unwrap(), std::f64::consts::PI);
    assert_eq!(
        run("1 atan2 0", 0).scalar().unwrap(),
        std::f64::consts::FRAC_PI_2
    );
    assert_eq!(sample("vector(0) atan2 -1", 0), std::f64::consts::PI);
    for (query, expected) in [
        ("sqrt(vector(9))", 3.0),
        ("sgn(vector(-0.0))", -0.0),
        ("clamp(vector(3), -1, 2)", 2.0),
        ("log2(vector(0))", f64::NEG_INFINITY),
        ("rad(vector(1e308))", 1e308_f64.to_radians()),
    ] {
        assert_eq!(sample(query, 0).to_bits(), expected.to_bits(), "{query}");
    }
    assert!(sample("sqrt(vector(-1))", 0).is_nan());
    assert!(sample("sgn(vector(NaN))", 0).is_nan());
    assert!(run("clamp(vector(1), 2, 1)", 0)
        .vector()
        .unwrap()
        .is_empty());
    for invalid in [
        "sqrt(4)",
        "pi(1)",
        "sqrt()",
        "month(1)",
        "month(vector(0), vector(0))",
    ] {
        assert!(parse(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn utc_calendar_uses_evaluation_time_or_each_input_sample() {
    // Epoch, pre-epoch truncation, 1900 (non-leap century) and 2000 (leap century).
    for (query, time, expected) in [
        ("day_of_week()", 0, 4.0),
        ("year()", -1, 1970.0),
        ("year()", -1000, 1969.0),
        ("day_of_year(vector(-1))", 0, 365.0),
        ("days_in_month(vector(-2206310400))", 0, 28.0),
        ("days_in_month(vector(951782400))", 0, 29.0),
        ("day_of_year(vector(951782400))", 0, 60.0),
        ("day_of_year(vector(951868800))", 0, 61.0),
        ("day_of_month(vector(951868800))", 0, 1.0),
        ("minute(vector(-1))", 0, 59.0),
    ] {
        assert_eq!(sample(query, time), expected, "{query} at {time}");
    }
    let source = MemorySource::default();
    let series = Evaluator::new(&source)
        .range(&parse("hour()").unwrap(), 0, 3_600_000, 3_600_000)
        .unwrap()
        .matrix()
        .unwrap();
    assert_eq!(
        series[0]
            .samples
            .iter()
            .map(|s| float(&s.value))
            .collect::<Vec<_>>(),
        [0., 1.]
    );
}

#[test]
fn first_over_time_preserves_metric_name_and_excludes_left_boundary() {
    let labels: Labels = [
        ("__name__".into(), "gauge".into()),
        ("job".into(), "web".into()),
    ]
    .into();
    let source = MemorySource {
        series: vec![Series {
            labels: labels.clone(),
            samples: vec![
                Sample {
                    start_timestamp: 0,
                    timestamp: 0,
                    value: SampleValue::Float(0.),
                },
                Sample {
                    start_timestamp: 0,
                    timestamp: 1,
                    value: SampleValue::Float(4.),
                },
                Sample {
                    start_timestamp: 0,
                    timestamp: 1000,
                    value: SampleValue::Float(9.),
                },
            ],
        }],
    };
    let mut eval = Evaluator::new(&source);
    let first = eval
        .instant(&parse("first_over_time(gauge[1s])").unwrap(), 1000)
        .unwrap()
        .vector()
        .unwrap();
    assert_eq!(first[0].labels, labels);
    assert_eq!(float(&first[0].value), 4.0);
    let root = eval
        .instant(&parse("sqrt(first_over_time(gauge[1s]))").unwrap(), 1000)
        .unwrap()
        .vector()
        .unwrap();
    assert_eq!(root[0].labels, [("job".into(), "web".into())].into());
    assert_eq!(float(&root[0].value), 2.0);
}

#[test]
fn integral_uses_observed_intervals_and_keeps_nan_timestamps() {
    let source = MemorySource {
        series: vec![Series {
            labels: [("__name__".into(), "gauge".into())].into(),
            samples: [(0, 1000.0), (250, 2.0), (750, f64::NAN), (2250, 6.0)]
                .into_iter()
                .map(|(timestamp, value)| Sample {
                    start_timestamp: 0,
                    timestamp,
                    value: SampleValue::Float(value),
                })
                .collect(),
        }],
    };
    for (query, expected) in [
        ("integral(gauge[4500ms], 0)", 1.0),
        ("integral(gauge[4500ms], 1)", 9.0),
        ("integral(gauge[4500ms])", 5.0),
        ("integral(gauge[3s])", 0.0),
    ] {
        let values = Evaluator::new(&source)
            .instant(&parse(query).unwrap(), 4500)
            .unwrap()
            .vector()
            .unwrap();
        assert_eq!(values.len(), 1, "{query}");
        assert!(values[0].labels.is_empty(), "{query}");
        assert_eq!(float(&values[0].value), expected, "{query}");
    }
}

#[test]
fn integral_preserves_large_finite_midpoints() {
    for height in [1.7e308, -1.7e308] {
        let query = format!("integral(vector({height:e})[2s:1s])");
        assert_eq!(sample(&query, 1000), height);
    }
}

#[test]
fn classic_fraction_interpolates_only_finite_bucket_interiors() {
    use hourwing_promql::aggregate::bucket_fraction;
    let buckets = [(1., 2.), (2., 6.), (f64::INFINITY, 8.)];
    for (lo, hi, expected) in [
        (1., 1.5, 0.25),
        (1., 1., 0.),
        (2., 100., 0.),
        (2., f64::INFINITY, 0.25),
        (f64::NEG_INFINITY, f64::INFINITY, 1.),
    ] {
        assert_eq!(bucket_fraction(lo, hi, buckets.to_vec()), expected);
    }
    let negative = vec![(-2., 4.), (f64::INFINITY, 8.)];
    assert_eq!(bucket_fraction(f64::NEG_INFINITY, -3., negative), 0.5);
    assert!(bucket_fraction(0., 1., vec![(1., 2.)]).is_nan());
    assert!(bucket_fraction(0., 1., vec![(f64::INFINITY, 0.)]).is_nan());
}

#[test]
fn label_functions_accept_nonempty_utf8_names_in_strings() {
    let query = r#"label_join(label_replace(vector(3), "站点.名", "广州", "site", ".*"), "site", "/", "站点.名", "missing")"#;
    let vector = run(query, 0).vector().unwrap();
    assert_eq!(vector[0].labels["站点.名"], "广州");
    assert_eq!(vector[0].labels["site"], "广州/");
    let counts = run(r#"count_values("m.value", vector(3))"#, 0)
        .vector()
        .unwrap();
    assert_eq!(counts[0].labels["m.value"], "3");
}

#[test]
fn p1_string_label_destination_accepts_utf8() {
    let src = MemorySource::default();
    let expr = parse(r#"label_replace(vector(3), "站点.名", "广州", "site", ".*")"#).unwrap();
    let value = Evaluator::new(&src)
        .instant(&expr, 0)
        .expect("valid destination");
    assert_eq!(value.vector().unwrap()[0].labels["站点.名"], "广州");
}
