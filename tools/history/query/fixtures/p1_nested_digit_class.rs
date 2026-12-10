#[test]
fn p1_nested_digit_class() {
    let plan = RegexMatcherPlan::compile(br"svc-[1[2]]").expect("valid selector");
    assert_eq!(
        plan.kind(),
        &RegexPlanKind::PrefixRange {
            prefix: b"svc-".to_vec()
        }
    );
    assert!(plan.is_match(b"svc-2"));
    assert!(!plan.is_match(b"svc-3"));
}
