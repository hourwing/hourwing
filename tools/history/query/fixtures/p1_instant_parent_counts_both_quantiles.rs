#[test]
fn p1_instant_parent_counts_both_quantiles() {
    let src = fixture();
    let query = parse_query(r#"sum(histogram_quantiles(h, "q", 0.5, 0.5))"#).unwrap();
    let value = Evaluator::new(&src)
        .instant(query.expr(), 0)
        .expect("instant parent accepts duplicates");
    assert_eq!(float(&value.vector().unwrap()[0].value), 2.0);
}
