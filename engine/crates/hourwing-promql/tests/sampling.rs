use hourwing_promql::eval::Evaluator;
use hourwing_promql::parser::{parse, parse_query};
use hourwing_promql::{Labels, Matcher, Result, Sample, SampleValue, Series, SeriesSource, Value};
use std::cell::RefCell;
use std::time::Instant;

#[derive(Default)]
struct RecordingSource {
    series: Vec<Series>,
    reads: RefCell<Vec<(String, i64)>>,
}

impl SeriesSource for RecordingSource {
    fn select<'a>(
        &'a self,
        matchers: &[Matcher],
        _start: i64,
        end: i64,
    ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
        let metric = matchers.iter().find(|m| m.name == "__name__").unwrap();
        self.reads.borrow_mut().push((metric.value.clone(), end));
        let value = metric.value.clone();
        Ok(Box::new(
            self.series
                .iter()
                .filter(move |series| series.labels["__name__"] == value),
        ))
    }
}

fn series(name: &str, timestamp: i64) -> Series {
    Series {
        labels: Labels::from([("__name__".into(), name.into())]),
        samples: vec![Sample {
            timestamp,
            start_timestamp: 0,
            value: SampleValue::Float(1.0),
        }],
    }
}

#[test]
fn runtime_argument_errors_precede_parameter_validation() {
    let source = RecordingSource::default();
    let malformed = r#"label_replace(m, "new", "$1", "id", "(")"#;
    for query in [
        format!("limitk(NaN, {malformed})"),
        format!("limitk(scalar({malformed}), limitk(NaN, m))"),
    ] {
        let mut evaluator = Evaluator::new(&source);
        let error = evaluator.instant(&parse(&query).unwrap(), 0).unwrap_err();
        assert_eq!(
            error.message,
            "invalid regular expression in label_replace(): ("
        );
    }
}

#[test]
fn scalar_diagnostics_include_steps_between_subquery_windows() {
    let source = RecordingSource::default();
    let query = "count_over_time(limitk(1 + 0 / (time() - 3), m)[1s:1s])";
    let error = Evaluator::new(&source)
        .range(&parse(query).unwrap(), 1000, 5000, 4000)
        .unwrap_err();
    assert_eq!(error.message, "Parameter value is NaN");

    let query = "count_over_time(limit_ratio(1/(time() - 3), m)[1s:1s])";
    let parsed = parse_query(query).unwrap();
    let mut evaluator = Evaluator::new(&source).with_query_positions(&parsed);
    assert!(evaluator
        .range(parsed.expr(), 1000, 5000, 4000)
        .unwrap()
        .matrix()
        .unwrap()
        .is_empty());
    assert_eq!(
        evaluator.annotations(query).0,
        ["PromQL warning: ratio value should be between -1 and 1, got +Inf, capping to 1 (1:29)",]
    );
}

#[test]
fn overlapping_windows_read_the_full_child_and_dynamic_parameter_once() {
    let source = RecordingSource {
        series: ["k", "m", "n"].map(|name| series(name, 0)).to_vec(),
        ..Default::default()
    };
    let query = parse("last_over_time((limitk(scalar(k), m) * n)[2s:1s])").unwrap();
    let rows = Evaluator::new(&source)
        .range(&query, 2000, 5000, 1000)
        .unwrap()
        .matrix()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].samples.len(), 4);
    let expected = ["k", "m", "n"]
        .into_iter()
        .flat_map(|metric| (1..=5).map(move |step| (metric.to_owned(), step * 1000)));
    assert!(source.reads.into_inner().into_iter().eq(expected));
}

#[test]
fn a_subquery_used_in_the_parameter_is_also_materialized_once() {
    let source = RecordingSource {
        series: ["k", "m"].map(|name| series(name, 0)).to_vec(),
        ..Default::default()
    };
    let query = parse("limitk(scalar(last_over_time(k[2s:1s])), m)").unwrap();
    let rows = Evaluator::new(&source)
        .range(&query, 2000, 5000, 3000)
        .unwrap()
        .matrix()
        .unwrap();
    assert_eq!(rows[0].samples.len(), 2);
    let expected = (1..=5)
        .map(|t| ("k".to_owned(), t * 1000))
        .chain([("m".to_owned(), 2000), ("m".to_owned(), 5000)]);
    assert!(source.reads.into_inner().into_iter().eq(expected));
}

#[test]
fn materialization_is_bounded_and_evaluator_can_be_reused() {
    let source = RecordingSource {
        series: vec![series("m", 3000)],
        ..Default::default()
    };
    let query = parse("count_over_time(limitk(1, m)[1s:1s])").unwrap();
    for expected in [
        "subquery step budget",
        "evaluation work budget",
        "query sample budget",
        "query deadline",
    ] {
        let mut evaluator = Evaluator::new(&source);
        evaluator.lookback = 0;
        match expected {
            "subquery step budget" => evaluator.max_steps = 3,
            "evaluation work budget" => evaluator.max_eval_steps = 5,
            "query sample budget" => evaluator.max_points = 1,
            _ => evaluator.deadline = Some(Instant::now()),
        }
        let error = evaluator.range(&query, 1000, 5000, 4000).unwrap_err();
        assert!(error.message.contains(expected), "{}", error.message);
        evaluator.deadline = None;
        assert_eq!(
            evaluator.instant(&parse("1").unwrap(), 0).unwrap(),
            Value::Scalar(1.0)
        );
    }
}
