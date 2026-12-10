#[test]
fn p1_string_label_destination_accepts_utf8() {
    let src = MemorySource::default();
    let expr = parse(r#"label_replace(vector(3), "站点.名", "广州", "site", ".*")"#).unwrap();
    let value = Evaluator::new(&src)
        .instant(&expr, 0)
        .expect("valid destination");
    assert_eq!(value.vector().unwrap()[0].labels["站点.名"], "广州");
}
