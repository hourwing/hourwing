#[test]
fn p1_rank_accepts_interned_pod_label() {
    let fixture = ShardedFixture::from_series(
        vec![Series {
            labels: make_labels(&[("__name__", "g"), ("pod", "pod-a")]),
            samples: vec![Sample {
                timestamp: 60_000,
                start_timestamp: 0,
                value: SampleValue::Float(42.0),
            }],
        }],
        1,
    );
    let grid = QueryGrid::instant(60_000, LOOKBACK_MS, SUBQUERY_STEP_MS);
    for query in ["topk(1,g)", "bottomk(1,g)"] {
        let rows = eval_pushdown(&fixture, query, grid)
            .expect("registered rank labels")
            .vector()
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].labels["pod"], "pod-a");
        assert_eq!(rows[0].value, SampleValue::Float(42.0));
    }
}
