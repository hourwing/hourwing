#[test]
fn p1_two_finite_histograms_average() {
    let series = ["a", "b"]
        .into_iter()
        .map(|pod| Series {
            labels: make_labels(&[("__name__", "h"), ("pod", pod)]),
            samples: vec![Sample {
                timestamp: 60_000,
                start_timestamp: 0,
                value: exp_hist(0, 0.0, 0.0, 1, &[1e308], 0, &[], 1e308, ResetHint::Unknown),
            }],
        })
        .collect();
    let fixture = ShardedFixture::from_series(series, 2);
    let grid = QueryGrid::instant(60_000, LOOKBACK_MS, SUBQUERY_STEP_MS);
    let rows = eval_pushdown(&fixture, "avg(h)", grid)
        .unwrap()
        .vector()
        .unwrap();
    assert_eq!(rows.len(), 1);
    let SampleValue::Histogram(hist) = &rows[0].value else {
        panic!("expected histogram")
    };
    assert_eq!(hist.sum, 1e308);
    assert_eq!(hist.count(), 1e308);
}
