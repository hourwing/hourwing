use hourwing_promql::{
    eval::{Evaluator, QueryRange},
    parser::parse,
    MemorySource, SampleValue,
};

#[test]
fn context_uses_original_range_and_resets_for_the_next_query() {
    let data = MemorySource::default();
    let mut eval = Evaluator::new(&data);
    let expression = parse("range() + step()").unwrap();
    let timing = QueryRange::from_nanos(401_000, 3_502_000, 1_500_000).unwrap();
    let matrix = eval
        .range_with_timing(&expression, timing)
        .unwrap()
        .matrix()
        .unwrap();
    assert_eq!(matrix.len(), 1);
    let samples = &matrix[0].samples;
    assert_eq!(samples.len(), 4);
    for (millis, sample) in samples.iter().enumerate() {
        assert_eq!(sample.timestamp, millis as i64);
        assert_eq!(sample.value, SampleValue::Float(0.003101 + 0.0015));
    }
    assert_eq!(
        eval.instant(&expression, 17).unwrap().scalar().unwrap(),
        0.0
    );
}

#[test]
fn scalar_min_and_max_preserve_signed_zero_and_handle_infinities() {
    let data = MemorySource::default();
    let mut eval = Evaluator::new(&data);
    for (expr, expected) in [
        ("min_of(0, -0)", -0.0_f64),
        ("max_of(-0, 0)", 0.0),
        ("min_of(NaN, -Inf)", f64::NEG_INFINITY),
        ("max_of(+Inf, NaN)", f64::INFINITY),
    ] {
        let value = eval
            .instant(&parse(expr).unwrap(), 0)
            .unwrap()
            .scalar()
            .unwrap();
        assert_eq!(value.to_bits(), expected.to_bits(), "{expr}");
    }
}

#[test]
fn natural_label_order_handles_missing_keys_and_equivalent_digit_runs() {
    let data = MemorySource::default();
    let mut eval = Evaluator::new(&data);
    for (slots, asc, desc) in [
        (["rack03", "rack3"], [2., 1.], [1., 2.]),
        (["rack3", ""], [1., 2.], [2., 1.]),
        (["rack10", "rack2"], [2., 1.], [1., 2.]),
    ] {
        let input = slots
            .iter()
            .enumerate()
            .map(|(i, slot)| {
                let value = i + 1;
                if slot.is_empty() {
                    format!("vector({value})")
                } else {
                    format!(r#"label_replace(vector({value}), "slot", "{slot}", "", "")"#)
                }
            })
            .collect::<Vec<_>>()
            .join(" or ");
        for (function, expected) in [("sort_by_label", asc), ("sort_by_label_desc", desc)] {
            let expr = parse(&format!(r#"{function}(sort({input}), "slot")"#)).unwrap();
            let samples = eval.instant(&expr, 0).unwrap().vector().unwrap();
            let values: Vec<_> = samples.into_iter().map(|s| s.value).collect();
            assert_eq!(values, expected.map(SampleValue::Float));
        }
    }
}
