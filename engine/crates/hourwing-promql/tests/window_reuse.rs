// SPDX-License-Identifier: Apache-2.0
use hourwing_promql::{
    eval::Evaluator, parser::parse_query, pushdown::HistogramSplit, Error, Matcher, MemorySource,
    Result, Sample, SampleValue, Series, SeriesSource, Value, STALE_NAN,
};
use std::cell::Cell;

fn series(n: usize) -> Series {
    Series {
        labels: [("__name__".into(), "requests_total".into())].into(),
        samples: (0..n)
            .map(|i| Sample {
                timestamp: i as i64 * 1000,
                start_timestamp: 0,
                value: SampleValue::Float((i % 73) as f64),
            })
            .collect(),
    }
}

fn results(
    data: &MemorySource,
    expr: &str,
    reuse: bool,
    starts: bool,
    step: i64,
) -> (Vec<(i64, u64)>, Vec<String>, Vec<String>) {
    let query = parse_query(expr).unwrap();
    let mut eval = Evaluator::new(data).with_query_positions(&query);
    eval.reuse_windows = reuse;
    eval.use_start_timestamps = starts;
    let Value::Matrix(matrix) = eval.range(query.expr(), 0, 150_000, step).unwrap() else {
        panic!()
    };
    let (warnings, infos) = eval.annotations(expr);
    let points = matrix
        .into_iter()
        .flat_map(|s| s.samples)
        .map(|s| {
            let SampleValue::Float(f) = s.value else {
                panic!()
            };
            (s.timestamp, f.to_bits())
        })
        .collect();
    (points, warnings, infos)
}

#[test]
fn borrowed_and_materialized_windows_match_on_resets_gaps_and_float_edges() {
    let mut input = series(151);
    for (i, x) in [
        (5, -0.0),
        (6, 0.0),
        (7, f64::NAN),
        (16, f64::INFINITY),
        (17, f64::from_bits(STALE_NAN)),
        (45, -1.0),
        (46, f64::NEG_INFINITY),
    ] {
        input.samples[i].value = SampleValue::Float(x);
    }
    input.samples[81].start_timestamp = 80_500;
    input.samples[82].start_timestamp = 79_000;
    input.samples.drain(95..125);
    let data = MemorySource {
        series: vec![input],
    };
    for function in [
        "rate",
        "delta",
        "increase",
        "irate",
        "idelta",
        "changes",
        "resets",
        "min_over_time",
        "max_over_time",
        "sum_over_time",
        "avg_over_time",
        "count_over_time",
        "stdvar_over_time",
        "stddev_over_time",
        "deriv",
        "first_over_time",
        "last_over_time",
        "present_over_time",
        "absent_over_time",
        "quantile_over_time",
    ] {
        for step in [1000, 7500, 31000] {
            for starts in [false, true] {
                let q = if function == "quantile_over_time" {
                    "0.75, "
                } else {
                    ""
                };
                let expr = format!("{function}({q}requests_total[17s] offset 1s)");
                assert_eq!(
                    results(&data, &expr, true, starts, step),
                    results(&data, &expr, false, starts, step),
                    "{expr}, start timestamps {starts}, step {step}"
                );
            }
        }
    }
}

#[test]
fn fixed_times_and_aligned_subqueries_match_at_every_step() {
    let mut input = series(181);
    input.samples[78].value = SampleValue::Float(f64::from_bits(STALE_NAN));
    input.samples.drain(105..143);
    let data = MemorySource {
        series: vec![input],
    };
    for expr in [
        "predict_linear(requests_total[17s] offset -1s, 60)",
        "quantile_over_time(0, requests_total[10s] @ end())",
        "quantile_over_time(1, requests_total[10s] @ 85)",
        "sum_over_time(rate(requests_total[13s])[31s:3s] offset -7s)",
        "sum_over_time(rate(requests_total[13s])[31s:3s] @ end())",
        "avg_over_time(min_over_time(requests_total[33s:5s])[27s:3s])",
        "max_over_time((requests_total > 24)[23s:4s])",
        "rate((requests_total offset 1s)[11s:3s])",
        "max_over_time(vector(time())[2s:4s])",
    ] {
        for step in [1000, 4000, 35000] {
            assert_eq!(
                results(&data, expr, true, true, step),
                results(&data, expr, false, true, step),
                "{expr}, step {step}"
            );
        }
    }
}

#[test]
fn reset_at_chunk_boundary_enters_and_expires() {
    let mut input = series(2300);
    for (i, point) in input.samples.iter_mut().enumerate() {
        point.value = SampleValue::Float((i % 1024) as f64);
    }
    let source = MemorySource {
        series: vec![input],
    };
    for expr in [
        "rate(requests_total[1025s])",
        "resets(requests_total[1025s])",
    ] {
        let query = parse_query(expr).unwrap();
        let run = |reuse| {
            let mut ev = Evaluator::new(&source);
            ev.reuse_windows = reuse;
            ev.range(query.expr(), 1_024_000, 2_055_000, 1_000).unwrap()
        };
        assert_eq!(run(true), run(false));
    }
}

#[test]
fn subquery_reuses_only_live_steps_and_keeps_the_original_grid_limit() {
    let data = MemorySource {
        series: vec![series(200)],
    };
    let q = parse_query("max_over_time(requests_total[20s:1s])").unwrap();
    let run = |e: &mut Evaluator<'_, MemorySource>| e.range(q.expr(), 30_000, 49_000, 1000);
    let mut e = Evaluator::new(&data);
    e.max_steps = 20;
    e.max_points = 98; // 39 selections + 39 synthetic samples + 20 results
    let result = run(&mut e).unwrap();
    assert_eq!(run(&mut e).unwrap(), result);
    e.max_points = 97;
    assert!(run(&mut e).unwrap_err().message.contains("sample budget"));
    e.max_steps = 19;
    assert!(e
        .range(q.expr(), 30_000, 35_000, 1000)
        .unwrap_err()
        .message
        .contains("subquery step"));
}

#[test]
fn overlap_saves_input_points_without_waiving_work_or_output_limits() {
    let data = MemorySource {
        series: vec![series(151)],
    };
    let query = parse_query("sum_over_time(requests_total[60s])").unwrap();
    let mut eval = Evaluator::new(&data);
    eval.max_points = 200; // 119 distinct inputs + 60 output points
    let run = |e: &mut Evaluator<'_, MemorySource>| e.range(query.expr(), 60_000, 119_000, 1000);
    let optimized = run(&mut eval).unwrap();
    eval.reuse_windows = false;
    assert!(run(&mut eval)
        .unwrap_err()
        .message
        .contains("sample budget"));
    eval.max_points = 10_000;
    assert_eq!(run(&mut eval).unwrap(), optimized);
    eval.reuse_windows = true;
    eval.max_points = 178;
    assert!(run(&mut eval)
        .unwrap_err()
        .message
        .contains("sample budget"));
    eval.max_points = 200;
    eval.max_eval_steps = 2000;
    assert!(run(&mut eval).unwrap_err().message.contains("work budget"));
    eval.deadline = Some(std::time::Instant::now());
    assert!(run(&mut eval).unwrap_err().message.contains("deadline"));
}

struct Tracked {
    source: MemorySource,
    checked: Cell<usize>,
    reservation: Cell<usize>,
    stop: usize,
    limit: usize,
}
impl SeriesSource for Tracked {
    fn reserve_window_bytes(&self, bytes: usize) -> Result<()> {
        if bytes > self.limit {
            return Err(Error::new("query memory refused"));
        }
        self.reservation.set(bytes);
        Ok(())
    }
    fn check_read_window(&self, start: i64, end: i64, _: Option<&[Matcher]>) -> Result<()> {
        assert_eq!(end - start, 9999);
        self.checked.set(self.checked.get() + 1);
        if self.checked.get() == self.stop {
            assert!(self.reservation.get() > 0);
            return Err(Error::new("coverage revoked"));
        }
        Ok(())
    }
    fn select<'a>(
        &'a self,
        m: &[Matcher],
        start: i64,
        end: i64,
    ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
        self.source.select(m, start, end)
    }
}

#[test]
fn every_step_checks_coverage_and_releases_window_memory_on_error_and_success() {
    let source = Tracked {
        source: MemorySource {
            series: vec![series(30)],
        },
        checked: Cell::new(0),
        reservation: Cell::new(0),
        stop: 6,
        limit: usize::MAX,
    };
    let q = parse_query("rate(requests_total[10s])").unwrap();
    let mut e = Evaluator::new(&source);
    let err = e.range(q.expr(), 10_000, 20_000, 1000).unwrap_err();
    assert_eq!(err.message, "coverage revoked");
    assert_eq!(source.checked.get(), 6);
    assert_eq!(source.reservation.get(), 0);
    e.range(q.expr(), 10_000, 20_000, 1000).unwrap();
    assert_eq!(source.checked.get(), 17);
    assert_eq!(source.reservation.get(), 0);
}

#[test]
fn rejects_growth_without_restarting_and_releases_the_partial_reservation() {
    let source = Tracked {
        source: MemorySource {
            series: vec![series(50)],
        },
        checked: Cell::new(0),
        reservation: Cell::new(0),
        stop: usize::MAX,
        limit: 2048,
    };
    let q = parse_query("sum_over_time(rate(requests_total[10s])[5s:1s])").unwrap();
    let mut ev = Evaluator::new(&source);
    let err = ev.range(q.expr(), 20_000, 30_000, 1000).unwrap_err();
    assert_eq!(err.message, "query memory refused");
    assert!((1..=3).contains(&source.checked.get()));
    assert_eq!(source.reservation.get(), 0);
}

#[test]
fn split_only_a_single_safe_histogram_input_on_the_same_grid() {
    let h = "histogram_quantile(0.9, sum by(le,job) (rate(http_bucket{code!=\"500\"}[5m])))";
    for expr in [
        h.to_owned(),
        h.replace("rate(", "increase("),
        format!("round(abs({h}) * 2, 0.5)"),
        format!("1 / ({h})"),
    ] {
        let query = parse_query(&expr).unwrap();
        let split = HistogramSplit::find(query.expr()).unwrap();
        let grid = hourwing_promql::pushdown::QueryGrid::instant(300_000, 300_000, 60_000);
        let rendered = split.format_aggregate(grid).unwrap();
        let reparsed = parse_query(&rendered).unwrap();
        let orig_plan =
            hourwing_promql::pushdown::analyze_pushdown(split.aggregate(), grid, false).unwrap();
        let re_plan =
            hourwing_promql::pushdown::analyze_pushdown(reparsed.expr(), grid, false).unwrap();
        let (
            hourwing_promql::pushdown::PushdownPlan::PartialAgg(orig),
            hourwing_promql::pushdown::PushdownPlan::PartialAgg(re),
        ) = (orig_plan, re_plan)
        else {
            panic!("expected PartialAgg for {rendered}");
        };
        assert_eq!(orig.agg_op, re.agg_op);
        assert_eq!(orig.grouping.labels, re.grouping.labels);
        assert_eq!(orig.read_window, re.read_window);
        assert_eq!(orig.matchers().len(), re.matchers().len());
    }
    for expr in [
        h.replace("0.9", "time()"),
        h.replace("le,job", "job"),
        h.replace("http_bucket", "http_total"),
        h.replace("[5m]", "[5m] @ 0"),
        h.replace("rate(", "irate("),
        format!("({h}) + other"),
        format!("sum_over_time(({h})[10m:10s])"),
        format!("label_replace({h}, \"a\", \"b\", \"c\", \"d\")"),
    ] {
        let query = parse_query(&expr).unwrap();
        assert!(HistogramSplit::find(query.expr()).is_none(), "{expr}");
    }
}

#[test]
fn instant_histogram_split_and_cancel_match_raw_evaluator() {
    let mut source = MemorySource::default();
    for (svc, mult) in [("api", 1.0), ("web", 2.0)] {
        for (le, count) in [("0.1", 10.0), ("0.5", 40.0), ("1.0", 90.0), ("+Inf", 100.0)] {
            source.series.push(Series {
                labels: [
                    ("__name__".into(), "http_latency_bucket".into()),
                    ("service".into(), svc.into()),
                    ("env".into(), "prod".into()),
                    ("le".into(), le.into()),
                ]
                .into(),
                samples: vec![
                    Sample {
                        timestamp: 60_000,
                        start_timestamp: 0,
                        value: SampleValue::Float(count * mult),
                    },
                    Sample {
                        timestamp: 360_000,
                        start_timestamp: 0,
                        value: SampleValue::Float(count * mult * 3.0),
                    },
                ],
            });
        }
    }
    let ts = 360_000;
    let grid = hourwing_promql::pushdown::QueryGrid::instant(ts, 300_000, 60_000);
    for expr in [
        r#"histogram_quantile(0.95, sum by (le, service) (rate(http_latency_bucket{env="prod"}[5m])))"#,
        r#"round(histogram_quantile(0.99, sum by (le, service) (increase(http_latency_bucket{env="prod"}[5m]))) * 1000, 1)"#,
        r#"histogram_quantile(1.5, sum by (le) (rate(http_latency_bucket[5m])))"#,
        r#"histogram_quantile(0.5, sum by (le, service) (rate(http_latency_bucket{env="prod"}[5m] offset -1s)))"#,
    ] {
        let query = parse_query(expr).unwrap();
        let split = HistogramSplit::find(query.expr()).unwrap();
        let rendered = split.format_aggregate(grid).unwrap();
        let inner_query = parse_query(&rendered).unwrap();

        let mut raw_eval = Evaluator::new(&source).with_query_positions(&query);
        let expected = raw_eval.instant(query.expr(), ts).unwrap();
        let expected_ann = raw_eval.annotations(expr);

        let mut inner_eval = Evaluator::new(&source);
        let merged = inner_eval.instant(inner_query.expr(), ts).unwrap();

        let empty = MemorySource::default();
        let mut suffix_eval = Evaluator::new(&empty).with_query_positions(&query);
        let actual = suffix_eval
            .instant_with_histogram_sum(split, ts, merged)
            .unwrap();
        let actual_ann = suffix_eval.annotations(expr);

        assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{expr}");
        assert_eq!(actual_ann, expected_ann, "{expr}");
    }

    let cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let query = parse_query("sum(rate(http_latency_bucket[5m]))").unwrap();
    let mut cancelled = Evaluator::new(&source);
    cancelled.cancel = Some(cancel);
    let err = cancelled.instant(query.expr(), ts).unwrap_err();
    assert_eq!(err.message, "query cancelled");
}
