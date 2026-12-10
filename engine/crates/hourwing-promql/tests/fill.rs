use hourwing_promql::{
    eval::Evaluator,
    parser::{parse, parse_query, Expr},
    Labels, MemorySource, Sample, SampleValue, Series,
};
use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, Span};
use std::collections::BTreeMap;
use std::sync::Arc;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs.iter().map(|&(k, v)| (k.into(), v.into())).collect()
}

fn series(name: &str, pairs: &[(&str, &str)], value: SampleValue) -> Series {
    let mut labels = labels(pairs);
    labels.insert("__name__".into(), name.into());
    Series {
        labels,
        samples: vec![Sample {
            start_timestamp: 0,
            timestamp: 0,
            value,
        }],
    }
}

fn float_series(name: &str, pairs: &[(&str, &str)], value: f64) -> Series {
    series(name, pairs, SampleValue::Float(value))
}

fn floats(source: &MemorySource, query: &str) -> BTreeMap<Labels, f64> {
    Evaluator::new(source)
        .instant(&parse(query).unwrap(), 0)
        .unwrap()
        .vector()
        .unwrap()
        .into_iter()
        .map(|sample| {
            let SampleValue::Float(value) = sample.value else {
                panic!("expected a float for {query}");
            };
            (sample.labels, value)
        })
        .collect()
}

#[test]
fn fill_modifiers_use_literals_and_remain_contextual() {
    let Expr::Binary { matching, .. } =
        parse("a + ignoring(foo) group_left(bar) FILL_RIGHT(-2m3ms) fill_left(+1_000) b").unwrap()
    else {
        panic!("expected a binary expression");
    };
    assert_eq!(matching.fill_left, Some(1000.));
    assert_eq!(matching.fill_right, Some(-120.003));

    let Expr::Binary { matching, .. } = parse("fill + fill (017) fill_left").unwrap() else {
        panic!("expected a binary expression");
    };
    assert_eq!(matching.fill_left, Some(15.));
    assert_eq!(matching.fill_right, Some(15.));
    for query in ["a + fill", "fill_left + fill_right", "a + fill(0xff) fill"] {
        assert!(parse(query).is_ok(), "{query}");
    }
    for query in [
        "a + fill(1) 2",
        "a / fill(1) b[5m]",
        "a and fill(1) b",
        "a or fill_left(1) b",
        "a unless fill_right(1) b",
        "a + group_left fill(1) b",
        "a + fill(1) fill(2) b",
        "a + fill_left(1) fill_left(2) b",
        "a + fill_right(1) fill(2) b",
        "a + fill(1) on(foo) b",
        "a + fill(-(-1)) b",
        "a + fill(1+2) b",
        "a + fill(\"1\") b",
        "a + fill(1e999) b",
        "a + fill(infinity) b",
        "a + fill # comment\n (1) b",
    ] {
        assert!(parse(query).is_err(), "{query}");
    }
}

#[test]
fn grouped_fill_projects_labels_and_keeps_the_original_operand_order() {
    let source = MemorySource {
        series: vec![
            float_series("l", &[("key", "a"), ("side", "1"), ("owner", "old")], 4.),
            float_series("l", &[("key", "a"), ("side", "2")], 10.),
            float_series("l", &[("key", "b"), ("side", "1"), ("owner", "old")], 20.),
            float_series("r", &[("key", "a"), ("owner", "alice")], 3.),
            float_series("r", &[("key", "c"), ("owner", "chris")], 30.),
        ],
    };
    let expected = [
        (
            labels(&[("key", "a"), ("owner", "alice"), ("side", "1")]),
            1.,
        ),
        (
            labels(&[("key", "a"), ("owner", "alice"), ("side", "2")]),
            7.,
        ),
        (labels(&[("key", "b"), ("side", "1")]), 13.),
        (labels(&[("key", "c"), ("owner", "chris")]), -25.),
    ];
    assert_eq!(
        floats(
            &source,
            "l - on(key) group_left(owner) fill_right(7) fill_left(5) r"
        ),
        BTreeMap::from(expected.clone())
    );
    assert_eq!(
        floats(
            &source,
            "r - on(key) group_right(owner) fill_left(7) fill_right(5) l"
        ),
        BTreeMap::from(expected.map(|(labels, value)| (labels, -value)))
    );
    assert!(floats(&source, "empty + fill(0) missing").is_empty());
}

#[test]
fn comparison_fill_keeps_real_left_metadata_and_tracks_filtered_matches() {
    let source = MemorySource {
        series: vec![
            float_series("l", &[("key", "a"), ("__type__", "gauge")], 4.),
            float_series(
                "l",
                &[("key", "b"), ("__type__", "gauge"), ("__unit__", "seconds")],
                20.,
            ),
            float_series("r", &[("key", "a"), ("__unit__", "bytes")], 10.),
            float_series("r", &[("key", "c"), ("__unit__", "bytes")], 10.),
        ],
    };
    assert_eq!(
        floats(&source, "l > fill_left(30) fill_right(0) r"),
        BTreeMap::from([
            (
                labels(&[
                    ("__name__", "l"),
                    ("__type__", "gauge"),
                    ("__unit__", "seconds"),
                    ("key", "b")
                ]),
                20.
            ),
            (labels(&[("key", "c")]), 30.),
        ])
    );
    assert_eq!(
        floats(&source, "l > bool fill_left(30) fill_right(0) r"),
        BTreeMap::from([
            (labels(&[("key", "a")]), 0.),
            (labels(&[("key", "b")]), 1.),
            (labels(&[("key", "c")]), 1.),
        ])
    );
}

#[test]
fn fill_enforces_cardinality_even_without_overlap_or_retained_results() {
    let source = MemorySource {
        series: vec![
            float_series(
                "l",
                &[("key", "a"), ("owner", "one"), ("rack.id", "us")],
                4.,
            ),
            float_series(
                "l",
                &[("key", "a"), ("owner", "two"), ("rack.id", "us")],
                10.,
            ),
            float_series("r", &[("key", "a"), ("owner", "alice")], 1.),
        ],
    };
    for (query, message) in [
        ("missing + on(key) fill_right(0) l", "right hand-side"),
        (
            r#"missing + on("rack.id") fill_right(0) l"#,
            r#"match group {"rack.id"="us"}"#,
        ),
        (
            "l + on(key) fill_right(0) missing",
            "many-to-one matching must be explicit",
        ),
        (
            "l < on(key) group_left(owner) fill(0) r",
            "grouping labels must ensure unique matches",
        ),
    ] {
        let error = Evaluator::new(&source)
            .instant(&parse(query).unwrap(), 0)
            .unwrap_err();
        assert!(error.message.contains(message), "{query}: {error}");
    }
}

#[test]
fn filled_pairs_follow_the_native_histogram_operator_rules() {
    let histogram = SampleValue::Histogram(Arc::new(Histogram {
        schema: 0,
        zero_threshold: 0.0,
        sum: 2.,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Float {
            count: 2.,
            zero_count: 0.,
            positive_counts: vec![2.],
            negative_counts: vec![],
        },
    }));
    let source = MemorySource {
        series: vec![
            series("h", &[("key", "a")], histogram.clone()),
            series("other", &[("key", "a")], histogram),
        ],
    };
    for (query, sum, annotation) in [
        ("missing * fill_left(3) h", Some(6.), None),
        ("h / fill_right(2) missing", Some(1.), None),
        ("missing / fill_left(2) h", None, Some("float / histogram")),
        (
            "h == bool fill_right(0) missing",
            None,
            Some("histogram == float"),
        ),
        // The incompatible real pair leaves this signature available for fill_left.
        (
            "other * fill_left(3) h",
            Some(6.),
            Some("histogram * histogram"),
        ),
    ] {
        let parsed = parse_query(query).unwrap();
        let mut evaluator = Evaluator::new(&source).with_query_positions(&parsed);
        let rows = evaluator
            .instant(parsed.expr(), 0)
            .unwrap()
            .vector()
            .unwrap();
        assert_eq!(rows.len(), usize::from(sum.is_some()), "{query}");
        if let Some(expected) = sum {
            let SampleValue::Histogram(value) = &rows[0].value else {
                panic!("expected a histogram for {query}");
            };
            assert_eq!(value.sum, expected, "{query}");
        }
        let (warnings, infos) = evaluator.annotations(query);
        assert!(warnings.is_empty(), "{query}: {warnings:?}");
        assert_eq!(infos.len(), usize::from(annotation.is_some()), "{query}");
        if let Some(annotation) = annotation {
            assert!(infos[0].contains(annotation), "{query}: {infos:?}");
        }
    }
}
