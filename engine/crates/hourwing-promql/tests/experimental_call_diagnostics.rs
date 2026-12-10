use hourwing_promql::parser::parse;

#[test]
fn new_fixed_arity_calls_report_the_call_or_argument_position() {
    for (name, arity) in [
        ("start", 0),
        ("end", 0),
        ("step", 0),
        ("range", 0),
        ("min_of", 2),
        ("max_of", 2),
        ("mad_over_time", 1),
        ("ts_of_first_over_time", 1),
        ("ts_of_last_over_time", 1),
        ("ts_of_min_over_time", 1),
        ("ts_of_max_over_time", 1),
        ("double_exponential_smoothing", 3),
    ] {
        let query = format!("\n  {name}({})", if arity == 0 { "1" } else { "" });
        let error = parse(&query).unwrap_err();
        assert_eq!((error.line, error.column), (2, 3), "{query}");
        assert_eq!(
            error.message,
            format!(
                "expected {arity} argument(s) in call to {name:?}, got {}",
                usize::from(arity == 0)
            )
        );
    }

    for (query, line, column, message) in [
        (
            "温度 + mad_over_time((metric))",
            1,
            24,
            "expected type range vector in call to function \"mad_over_time\", got instant vector",
        ),
        (
            "double_exponential_smoothing(metric[5m], 0.5,\n  metric)",
            2,
            3,
            "expected type scalar in call to function \"double_exponential_smoothing\", got instant vector",
        ),
        (
            "min_of(1, 2,)",
            1,
            12,
            "trailing commas not allowed in function call args",
        ),
    ] {
        let error = parse(query).unwrap_err();
        assert_eq!((error.line, error.column), (line, column), "{query}");
        assert_eq!(error.message, message, "{query}");
    }
}

#[test]
fn new_variadic_calls_enforce_their_own_bounds_and_repeated_type() {
    assert!(parse(r#"histogram_quantiles(metric, "target.quantile", 0.5)"#).is_ok());
    let mut quantiles = vec!["0.5"; 10];
    let valid = format!(
        r#"histogram_quantiles(metric, "target.quantile", {})"#,
        quantiles.join(", ")
    );
    assert!(parse(&valid).is_ok());
    quantiles.push("0.5");
    let too_many = format!(
        r#"histogram_quantiles(metric, "target.quantile", {})"#,
        quantiles.join(", ")
    );
    let wrong_type = r#"histogram_quantiles(metric, "target.quantile", 0.5, 0.7, "wrong")"#;
    for (query, column, message) in [
        (
            r#"histogram_quantiles(metric, "target.quantile")"#,
            1,
            "expected at least 3 argument(s) in call to \"histogram_quantiles\", got 2",
        ),
        (
            &too_many,
            1,
            "expected at most 12 argument(s) in call to \"histogram_quantiles\", got 13",
        ),
        (
            wrong_type,
            wrong_type.rfind("\"wrong\"").unwrap() + 1,
            "expected type scalar in call to function \"histogram_quantiles\", got string",
        ),
        (
            "sort_by_label()",
            1,
            "expected at least 1 argument(s) in call to \"sort_by_label\", got 0",
        ),
        (
            r#"sort_by_label_desc(metric, "x", "y", 3)"#,
            38,
            "expected type string in call to function \"sort_by_label_desc\", got scalar",
        ),
    ] {
        let error = parse(query).unwrap_err();
        assert_eq!((error.line, error.column), (1, column), "{query}");
        assert_eq!(error.message, message, "{query}");
    }
    assert!(parse("sort_by_label(metric)").is_ok());
    assert!(parse("sort_by_label_desc(metric)").is_ok());
}
