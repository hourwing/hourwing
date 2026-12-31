mod common;

use common::float;
use hourwing_promql::{
    eval::Evaluator, parser::parse_query, MemorySource, Sample, SampleValue, Series, Value,
};

fn series(name: &str, labels: &[(&str, &str)], values: &[f64]) -> Series {
    Series {
        labels: std::iter::once(("__name__", name))
            .chain(labels.iter().copied())
            .map(|(key, value)| (key.into(), value.into()))
            .collect(),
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

fn fixture() -> MemorySource {
    MemorySource {
        series: vec![
            series("h", &[("le", "1")], &[5.0]),
            series("h", &[("le", "+Inf")], &[10.0]),
        ],
    }
}

#[test]
fn classic_quantiles_share_the_coalesced_bucket_storage() {
    let source = MemorySource {
        series: vec![
            series("h", &[("le", "1")], &[2.0]),
            series("h", &[("le", "1.0")], &[3.0]),
            series("h", &[("le", "2")], &[7.0]),
            series("h", &[("le", "+Inf")], &[10.0]),
        ],
    };
    let parsed = parse_query(r#"histogram_quantiles(h, "q", 0.5, 0.65, 0.9)"#).unwrap();
    let vector = Evaluator::new(&source)
        .instant(parsed.expr(), 0)
        .unwrap()
        .vector()
        .unwrap();
    let rows: Vec<_> = vector
        .iter()
        .map(|sample| (sample.labels["q"].as_str(), float(&sample.value)))
        .collect();
    assert_eq!(rows, [("0.5", 1.0), ("0.65", 2.0), ("0.9", 2.0)]);

    let parsed = parse_query("histogram_quantile(0.65, h)").unwrap();
    let vector = Evaluator::new(&source)
        .instant(parsed.expr(), 0)
        .unwrap()
        .vector()
        .unwrap();
    assert_eq!(float(&vector[0].value), 1.75);
}

#[test]
fn special_values_use_openmetrics_labels_and_argument_warnings() {
    let source = fixture();
    let query =
        r#"histogram_quantiles(h, ("percentile name"), NaN, -Inf, +Inf, -0, 1, 1e-5, 1e-4, 1e6)"#;
    let parsed = parse_query(query).unwrap();
    let mut eval = Evaluator::new(&source).with_query_positions(&parsed);
    let vector = eval.instant(parsed.expr(), 0).unwrap().vector().unwrap();
    let labels: Vec<_> = vector
        .iter()
        .map(|sample| sample.labels["percentile name"].as_str())
        .collect();
    assert_eq!(
        labels,
        ["NaN", "-Inf", "+Inf", "0.0", "1.0", "1e-05", "0.0001", "1e+06"],
    );
    assert!(float(&vector[0].value).is_nan());
    assert_eq!(float(&vector[1].value), f64::NEG_INFINITY);
    assert_eq!(float(&vector[2].value), f64::INFINITY);
    let (warnings, infos) = eval.annotations(query);
    assert!(infos.is_empty());
    assert_eq!(warnings.len(), 4);
    for (literal, formatted) in [
        ("NaN", "NaN"),
        ("-Inf", "-Inf"),
        ("+Inf", "+Inf"),
        ("1e6", "1e+06"),
    ] {
        let column = query.find(literal).unwrap() + 1;
        assert!(warnings
            .iter()
            .any(|warning| warning.ends_with(&format!("got {formatted} (1:{column})"))));
    }
}

#[test]
fn extreme_values_format_shortest_decimals_with_even_ties() {
    let source = fixture();
    let query = r#"histogram_quantiles(h, "q", 1125899906842624.25, 5e-324, -5e-324, 1e308)"#;
    let parsed = parse_query(query).unwrap();
    let mut eval = Evaluator::new(&source).with_query_positions(&parsed);
    let vector = eval.instant(parsed.expr(), 0).unwrap().vector().unwrap();
    let labels: Vec<_> = vector
        .iter()
        .map(|sample| sample.labels["q"].as_str())
        .collect();
    assert_eq!(
        labels,
        ["1.1258999068426242e+15", "5e-324", "-5e-324", "1e+308"],
    );
    assert_eq!(float(&vector[1].value), 1e-323);
    let (warnings, _) = eval.annotations(query);
    assert!(warnings
        .iter()
        .any(|warning| warning.ends_with("got 1.1258999068426242e+15 (1:29)")));
}

#[test]
fn duplicate_outputs_follow_the_evaluation_scope() {
    let source = fixture();
    for query in [
        r#"histogram_quantiles(h, "q", 0.5, 0.5)"#,
        r#"histogram_quantiles(h, "q", 0, -0)"#,
        r#"histogram_quantiles(h, "__name__", 0.5, 0.7)"#,
    ] {
        let parsed = parse_query(query).unwrap();
        assert_eq!(
            Evaluator::new(&source)
                .instant(parsed.expr(), 0)
                .unwrap_err()
                .message,
            "vector cannot contain metrics with the same labelset",
        );
    }
    for (input, fixed) in [("h", false), ("h @ 0", true)] {
        let query = format!(r#"sum(histogram_quantiles({input}, "q", 0.5, 0.5))"#);
        let parsed = parse_query(&query).unwrap();
        let mut eval = Evaluator::new(&source);
        let vector = eval.instant(parsed.expr(), 0).unwrap().vector().unwrap();
        assert_eq!(float(&vector[0].value), 2.0);
        let range = eval.range(parsed.expr(), 0, 2_000, 1_000);
        if fixed {
            assert_eq!(range.unwrap().matrix().unwrap()[0].samples.len(), 3);
        } else {
            assert_eq!(
                range.unwrap_err().message,
                "vector cannot contain metrics with the same labelset",
            );
        }
    }

    let parsed = parse_query(r#"label_replace(histogram_quantiles(h, "__name__", 0.5), "copy", "$1", "__name__", "(.*)")"#).unwrap();
    let vector = Evaluator::new(&source)
        .instant(parsed.expr(), 0)
        .unwrap()
        .vector()
        .unwrap();
    assert_eq!(vector[0].labels["copy"], "0.5");
    assert!(!vector[0].labels.contains_key("__name__"));
}

#[test]
fn a_dynamic_scalar_changes_series_and_accumulates_distinct_warnings() {
    let mut source = fixture();
    source
        .series
        .push(series("requested", &[], &[0.5, -1.0, -2.0, 2.0, -2.0]));
    let query = r#"histogram_quantiles(h, "q", scalar(requested))"#;
    let parsed = parse_query(query).unwrap();
    let mut eval = Evaluator::new(&source).with_query_positions(&parsed);
    let matrix = eval
        .range(parsed.expr(), 0, 4_000, 1_000)
        .unwrap()
        .matrix()
        .unwrap();
    let rows: Vec<_> = matrix
        .iter()
        .map(|series| (series.labels["q"].as_str(), series.samples.len()))
        .collect();
    assert_eq!(rows, [("-1.0", 1), ("-2.0", 2), ("0.5", 1), ("2.0", 1)]);
    let (warnings, infos) = eval.annotations(query);
    assert!(infos.is_empty());
    assert_eq!(warnings.len(), 3);
    for q in ["-1", "-2", "2"] {
        assert!(warnings
            .iter()
            .any(|warning| warning.ends_with(&format!("got {q} (1:29)"))));
    }
}

#[test]
fn a_repaired_classic_bucket_is_counted_once_per_step_for_distinct_quantiles() {
    let mut source = fixture();
    source.series.push(series("h", &[("le", "2")], &[3.0]));
    let query = r#"histogram_quantiles(h, "q", 0.5, 0.65, 0.9)"#;
    let parsed = parse_query(query).unwrap();
    let mut eval = Evaluator::new(&source).with_query_positions(&parsed);
    for (end, count) in [(0, 1), (2_000, 10)] {
        eval.range(parsed.expr(), 0, end, 1_000).unwrap();
        let (warnings, infos) = eval.annotations(query);
        assert!(warnings.is_empty());
        assert_eq!(infos.len(), 1);
        assert!(infos[0].contains(&format!("max diff of 2, over {count} samples")));
        assert!(infos[0].ends_with("(1:21)"));
    }
}

#[test]
fn an_empty_output_label_errors_only_when_a_sample_uses_it() {
    let source = fixture();
    let parsed = parse_query(r#"histogram_quantiles(h, "", 0.5)"#).unwrap();
    assert_eq!(
        Evaluator::new(&source)
            .instant(parsed.expr(), 0)
            .unwrap_err()
            .message,
        "unexpected error: runtime error: index out of range [0] with length 0",
    );
    let parsed = parse_query(r#"histogram_quantiles(absent_metric, "", NaN)"#).unwrap();
    let mut eval = Evaluator::new(&source).with_query_positions(&parsed);
    assert_eq!(
        eval.instant(parsed.expr(), 0).unwrap(),
        Value::Vector(Vec::new()),
    );
    assert_eq!(eval.annotations("").0.len(), 1);
}

#[test]
fn raw_quantile_names_coexist_with_utf8_and_can_be_read_by_a_parent() {
    let mut source = fixture();
    for series in &mut source.series {
        series.labels.insert("�".into(), "original".into());
    }
    let query = r#"label_replace(histogram_quantiles(h, ("\377"), 0.25, 0.75), "copy", "$1", "\xff", "(.*)")"#;
    let parsed = parse_query(query).unwrap();
    let mut eval = Evaluator::new(&source);
    let vector = eval.instant(parsed.expr(), 0).unwrap().vector().unwrap();
    assert_eq!(vector.len(), 2);
    for (row, quantile) in vector.iter().zip(["0.25", "0.75"]) {
        assert_eq!(row.labels.len(), 3);
        assert_eq!(row.labels["�"], "original");
        assert_eq!(row.labels.get(b"\xff").unwrap(), quantile);
        assert_eq!(row.labels["copy"], quantile);
    }
}

#[test]
fn raw_and_replacement_names_keep_distinct_series_through_matching_grouping_and_range() {
    let source = fixture();
    let union = r#"histogram_quantiles(h, "\xff", 0.25, 0.75) or histogram_quantiles(h, "\uFFFD", 0.25, 0.75)"#;
    let mut eval = Evaluator::new(&source);
    let parsed = parse_query(&format!("count without (job) ({union})")).unwrap();
    let matrix = eval
        .range(parsed.expr(), 0, 1_000, 1_000)
        .unwrap()
        .matrix()
        .unwrap();
    let names = ["�".as_bytes(), b"\xff"];
    let expected = names
        .into_iter()
        .flat_map(|name| [(name, "0.25"), (name, "0.75")]);
    assert_eq!(matrix.len(), 4);
    for (row, (name, quantile)) in matrix.iter().zip(expected) {
        assert_eq!(row.labels.len(), 1);
        assert_eq!(row.labels.get(name).unwrap(), quantile);
        assert_eq!(row.samples.len(), 2);
        assert!(row.samples.iter().all(|s| float(&s.value) == 1.0));
    }

    let parsed = parse_query(&format!(r#"count by ("\uFFFD") ({union})"#)).unwrap();
    let vector = eval.instant(parsed.expr(), 0).unwrap().vector().unwrap();
    assert_eq!(vector.len(), 3);
    let no_utf8_key = vector.iter().find(|s| s.labels.is_empty()).unwrap();
    assert_eq!(float(&no_utf8_key.value), 2.0);
}

#[test]
fn p1_instant_parent_counts_both_quantiles() {
    let src = fixture();
    let query = parse_query(r#"sum(histogram_quantiles(h, "q", 0.5, 0.5))"#).unwrap();
    let value = Evaluator::new(&src)
        .instant(query.expr(), 0)
        .expect("instant parent accepts duplicates");
    assert_eq!(float(&value.vector().unwrap()[0].value), 2.0);
}

#[test]
fn count_values_over_classic_histogram_quantile_preserves_exact_v_label() {
    let source = MemorySource {
        series: vec![
            series(
                "h",
                &[("instance", "i0"), ("le", "0.0129746337890625")],
                &[0.5882352941176471],
            ),
            series(
                "h",
                &[("instance", "i0"), ("le", "0.01946195068359375")],
                &[5.976470588235294],
            ),
            series(
                "h",
                &[("instance", "i0"), ("le", "+Inf")],
                &[11.16470588235294],
            ),
            series(
                "h",
                &[("instance", "i1"), ("le", "0.043789389038085935")],
                &[4.882295502405854],
            ),
            series(
                "h",
                &[("instance", "i1"), ("le", "0.0656840835571289")],
                &[7.141092457735791],
            ),
            series(
                "h",
                &[("instance", "i1"), ("le", "+Inf")],
                &[11.105751697038858],
            ),
        ],
    };
    let query = parse_query(
        r#"count_values by (instance, le, nonexistent) ("v", histogram_quantile(0.5, h))"#,
    )
    .unwrap();
    let vector = Evaluator::new(&source)
        .instant(query.expr(), 0)
        .unwrap()
        .vector()
        .unwrap();
    let mut rows: Vec<_> = vector
        .iter()
        .map(|s| {
            (
                s.labels["instance"].as_str(),
                s.labels["v"].as_str(),
                float(&s.value),
            )
        })
        .collect();
    rows.sort_by_key(|row| row.0);

    let expected = if cfg!(target_arch = "aarch64") {
        [
            ("i0", "0.018987441696766683", 1.0),
            ("i1", "0.050289376473426815", 1.0),
        ]
    } else {
        [
            ("i0", "0.01898744169676668", 1.0),
            ("i1", "0.05028937647342682", 1.0),
        ]
    };
    assert_eq!(rows, expected);
}
