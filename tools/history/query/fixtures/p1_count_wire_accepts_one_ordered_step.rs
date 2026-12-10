#[test]
fn p1_count_wire_accepts_one_ordered_step() {
    use hourwing_promql::pushdown::{ExportedGroupPartial, PartialStepState};
    let batch = TabletPartialBatch {
        agg_op: PartialAggOp::Count,
        effective_steps: 1,
        step_invariant: false,
        exported_symbols: vec!["job".into(), "app".into()],
        groups: vec![ExportedGroupPartial {
            key_labels: vec![(0, 1)],
            steps: vec![(0, PartialStepState::Count(1))],
        }],
    };
    let wire = batch.encode_bytes();
    let budget = QueryMemoryBudget::new(4096);
    let decoded =
        TabletPartialBatch::decode_bytes_bounded(&wire, &budget).expect("legal final step");
    assert_eq!(decoded.encode_bytes(), wire);
}
