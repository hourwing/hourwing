use hourwing_promql::parser::{parse, valid_unquoted_label, Expr, Type};
use hourwing_promql::MatchOp;

#[test]
fn dotted_and_unicode_names_keep_their_exact_spelling() {
    for metric in [
        "_:温度.total",
        "\u{16ea0}.\u{323b0}",
        "𐐀9..",
        "Inf.total",
        "İnf",
        "Infinity",
        "bool.total",
    ] {
        let query = format!(r#"{metric}{{場所2.="東京", on="yes", Inf!=""}}"#);
        let Expr::Selector { name, matchers, .. } = parse(&query).unwrap() else {
            panic!("expected vector selector: {query}");
        };
        assert_eq!(name.as_deref(), Some(metric));
        assert_eq!(matchers[0].value, metric);
        assert_eq!(matchers[1].name, "場所2.");
        assert_eq!(matchers[2].name, "on");
        assert_eq!(matchers[3].name, "Inf");
    }

    let Expr::Selector { name, matchers, .. } =
        parse(r#"{"o\u0308", "label:with:colon"=~".+"}"#).unwrap()
    else {
        panic!("expected quoted metric selector");
    };
    assert!(name.is_none());
    assert_eq!(matchers[0].name, "__name__");
    assert_eq!(matchers[0].op, MatchOp::Eq);
    assert!(matchers[0].matches("o\u{0308}"));
    assert!(!matchers[0].matches("ö"));
    assert_eq!(matchers[1].name, "label:with:colon");
}

#[test]
fn keywords_dots_and_colons_follow_their_syntax_context() {
    let Expr::Aggregate { grouping, .. } =
        parse(r#"sum without (service.name, équipe, on, "o\u0308", "Inf",) (or)"#).unwrap()
    else {
        panic!("expected grouping clause");
    };
    assert!(grouping.without);
    assert_eq!(
        grouping.labels,
        ["service.name", "équipe", "on", "o\u{0308}", "Inf"]
    );

    let Expr::Binary { matching, .. } =
        parse("a.b + on (x.y) group_left (équipe, atan2) :温度").unwrap()
    else {
        panic!("expected vector matching");
    };
    assert!(matching.on);
    assert_eq!(matching.labels.unwrap(), ["x.y"]);
    assert_eq!(matching.group, Some(true));
    assert_eq!(matching.include, ["équipe", "atan2"]);

    let Expr::Subquery { range, step, .. } = parse("a..b.[5m:1m]").unwrap() else {
        panic!("expected range and step separated by a colon");
    };
    assert_eq!((range, step), (300_000, Some(60_000)));
    assert!(matches!(parse("a.b + .5"), Ok(Expr::Binary { .. })));
    assert!(matches!(
        parse("# comment\r温度"),
        Ok(Expr::Selector { .. })
    ));
    assert!(parse(r#"sum by (équipe, "équipe") (m)"#).is_ok());
    assert!(matches!(parse("iNF"), Ok(Expr::Number(x)) if x == f64::INFINITY));
    assert!(matches!(parse("nAn"), Ok(Expr::Number(x)) if x.is_nan()));
}

#[test]
fn unsupported_unquoted_characters_stay_quoted() {
    for name in [
        ".foo",
        "5foo",
        "foo😀",
        "foo١",
        "foo²",
        "o\u{0308}",
        "a\u{0345}",
        "Ⅳ",
        "a\u{1e6e3}",
        "a\u{200d}b",
        "foo\u{a0}",
    ] {
        assert!(!valid_unquoted_label(name), "{name:?}");
        assert!(parse(name).is_err(), "{name:?}");
        assert!(parse(&format!(r#"{{"{name}"}}"#)).is_ok(), "{name:?}");
    }
    for bad in [
        r#"foo{a:b="x"}"#,
        r#"foo{.label="x"}"#,
        r#"foo{5label="x"}"#,
        r#"foo.bar{"foo.bar"}"#,
        r#"foo.bar{__name__!="foo.bar"}"#,
        r#"foo.bar{"__name__"="foo.bar"}"#,
        r#"sum by (a:b) (foo)"#,
        r#"sum by (NaN) (foo)"#,
        r#"sum by ("") (foo)"#,
        "on",
        "bool",
        "温度 + group_left (équipe) other",
        "rate.total(foo)",
        "温度(foo)",
        "foo[5m.foo]",
    ] {
        assert!(parse(bad).is_err(), "{bad}");
    }
}

#[test]
fn experimental_aggregate_parameters_use_the_regular_aggregate_grammar() {
    for (query, operation) in [
        (
            "limitk by (équipe) (scalar(vector(2)), requests.total)",
            "limitk",
        ),
        (
            "limit_ratio(-0.5, requests.total) without (équipe)",
            "limit_ratio",
        ),
    ] {
        let Expr::Aggregate {
            op,
            grouping,
            expr,
            param: Some(param),
        } = parse(query).unwrap()
        else {
            panic!("expected parameterized aggregation: {query}");
        };
        assert_eq!(op, operation);
        assert_eq!(grouping.labels, ["équipe"]);
        assert_eq!(param.type_of(), Type::Scalar);
        assert_eq!(expr.type_of(), Type::Vector);
    }
    for invalid in ["limitk(2)", "limitk(vector(2), a)", "limit_ratio(0.5, 2)"] {
        assert!(parse(invalid).is_err(), "{invalid}");
    }
}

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
