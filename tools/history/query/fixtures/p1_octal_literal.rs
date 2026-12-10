#[test]
fn p1_octal_literal() {
    let matcher = Matcher::remote_read(b"v", Op::Re, br"svc-\141", 256 << 10).unwrap();
    let plan = RegexMatcherPlan::from_matcher(&matcher)
        .expect("valid octal matcher")
        .expect("regex plan");
    assert!(plan.is_match(b"svc-a"));
    assert!(!plan.is_match(b"svc-141"));
}
