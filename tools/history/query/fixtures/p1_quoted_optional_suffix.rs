#[test]
fn p1_quoted_optional_suffix() {
    let plan = RegexMatcherPlan::compile(br"\Qabc\E?").expect("valid selector");
    assert_eq!(
        plan.kind(),
        &RegexPlanKind::MultiLiteral(vec![b"ab".to_vec(), b"abc".to_vec()])
    );
    assert!(plan.is_match(b"ab"));
    assert!(!plan.is_match(b"abcabc"));
}
