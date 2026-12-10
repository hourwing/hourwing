#[test]
fn p1_unquoted_unicode_spelling() {
    let expr = parse(r#"温度{場所="東京"}"#).expect("unicode selector");
    let Expr::Selector { name, matchers, .. } = expr else {
        panic!("selector expected")
    };
    assert_eq!(name.as_deref(), Some("温度"));
    assert!(matchers
        .iter()
        .any(|m| m.name == "場所" && m.value == "東京"));
}
