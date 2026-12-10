use hourwing_promql::SampleValue;

pub fn float(value: &SampleValue) -> f64 {
    match value {
        SampleValue::Float(value) => *value,
        other => panic!("expected float sample, got {other:?}"),
    }
}
