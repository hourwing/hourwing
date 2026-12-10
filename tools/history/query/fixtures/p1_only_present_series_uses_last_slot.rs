#[test]
fn p1_only_present_series_uses_last_slot() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(RealFs::default(), dir.path(), cfg_manual()).unwrap();
    write(
        &store,
        &[(0, T0, 5.0), (1, T0 - 1, 2.0)],
        &mut Oracle::new(),
    )
    .unwrap();
    let view = store.read_view();
    let result = rows(&view, T0..=T0, &mut ExportBudget::new(1, 2)).expect("one present series");
    assert_eq!(result, [(0, T0, 5.0, 0)]);
}
