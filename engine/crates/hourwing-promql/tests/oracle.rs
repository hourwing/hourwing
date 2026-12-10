mod common;
use common::float;
use hourwing_promql::SampleValue;
use hourwing_promql::{eval::Evaluator, parser::parse, Labels, MemorySource, Sample, Series};

const FIXTURE: &str = "hw_prom_compat_1124";
const TEMP: &str = "hw_prom_compat_1124_temperature_celsius";
const COUNT: &str = "hw_prom_compat_1124_requests_total";
const BUCKET: &str = "hw_prom_compat_1124_duration_seconds_bucket";
const START: i64 = 1_795_511_400_000;
const STEP: i64 = 30_000;
const END: i64 = START + 4 * STEP;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs.iter().map(|&(k, v)| (k.into(), v.into())).collect()
}

fn series(metric: &str, pairs: &[(&str, &str)], values: [f64; 5]) -> Series {
    let mut labels = labels(pairs);
    labels.extend(self::labels(&[
        ("__name__", metric),
        ("fixture", FIXTURE),
        ("job", "oracle"),
    ]));
    let samples = values
        .into_iter()
        .enumerate()
        .map(|(i, value)| Sample {
            start_timestamp: 0,
            timestamp: START + i as i64 * STEP,
            value: SampleValue::Float(value),
        })
        .collect();
    Series { labels, samples }
}

fn close(actual: f64, expected: f64, query: &str) {
    assert!(
        (actual - expected).abs() < 1e-10,
        "{query}: {actual} != {expected}"
    );
}

#[test]
fn legacy_oracle_14_queries() {
    let data = MemorySource {
        series: vec![
            series(
                TEMP,
                &[("instance", "a"), ("site", "east"), ("rack", "r1")],
                [10., 11., 12., 13., 14.],
            ),
            series(
                TEMP,
                &[("instance", "b"), ("site", "west")],
                [20., 22., 24., 26., 28.],
            ),
            series(
                TEMP,
                &[("instance", "ab"), ("site", "west"), ("rack", "r2")],
                [5., 6., 7., 8., 9.],
            ),
            series(COUNT, &[("instance", "a")], [100., 130., 160., 190., 220.]),
            series(COUNT, &[("instance", "b")], [200., 260., 320., 380., 440.]),
            series(BUCKET, &[("le", "1"), ("instance", "a")], [50.; 5]),
            series(BUCKET, &[("le", "2"), ("instance", "a")], [80.; 5]),
            series(BUCKET, &[("le", "+Inf"), ("instance", "a")], [100.; 5]),
        ],
    };
    let gauge = format!(r#"{TEMP}{{fixture="{FIXTURE}"}}"#);
    let counter = format!(r#"{COUNT}{{fixture="{FIXTURE}"}}"#);
    let hist = format!(r#"{BUCKET}{{fixture="{FIXTURE}"}}"#);
    let rate = format!("sum by (job) (rate({counter}[90s]))");
    let at = (START + STEP) / 1000;
    let temps = &data.series[..3];
    let points = |i: usize| {
        temps
            .iter()
            .map(|s| (s.labels.clone(), float(&s.samples[i].value)))
            .collect::<Vec<_>>()
    };
    let changes = temps
        .iter()
        .map(|s| {
            let mut labels = s.labels.clone();
            labels.remove("__name__");
            (labels, 3.)
        })
        .collect();
    let instant = [
        ("instant_values", gauge.clone(), points(4)),
        ("instant_post_form", gauge.clone(), points(4)),
        ("anchored_regex", format!(r#"{TEMP}{{fixture="{FIXTURE}",instance=~"a"}}"#), vec![points(4)[0].clone()]),
        ("negative_missing_label", format!(r#"{TEMP}{{fixture="{FIXTURE}",rack!="r1"}}"#), points(4)[1..].to_vec()),
        ("no_match", format!(r#"{TEMP}{{fixture="{FIXTURE}",instance="missing"}}"#), vec![]),
        ("aggregate_rate", rate.clone(), vec![(labels(&[("job", "oracle")]), 3.)]),
        ("label_replace", format!(r#"sum by (host) (label_replace({TEMP}{{fixture="{FIXTURE}",instance=~"a|b"}},"host","node-$1","instance","(.*)"))"#), vec![(labels(&[("host", "node-a")]), 14.), (labels(&[("host", "node-b")]), 28.)]),
        ("histogram_quantile", format!("histogram_quantile(0.65, sum by (le) ({hist}))"), vec![(Labels::new(), 1.5)]),
        ("offset_selector", format!("{gauge} offset 30s"), points(3)),
        ("at_modifier", format!("{gauge} @ {at}"), points(1)),
        ("vector_matching", format!("sum by (instance) ({gauge}) / on (instance) sum by (instance) (rate({counter}[90s]))"), vec![(labels(&[("instance", "a")]), 14.), (labels(&[("instance", "b")]), 14.)]),
        ("changes_range_selector", format!("changes({gauge}[91s])"), changes),
    ];
    let mut evaluator = Evaluator::new(&data);
    for (case, query, mut expected) in instant {
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        let mut actual = evaluator
            .instant(&parse(&query).unwrap(), END)
            .unwrap()
            .vector()
            .unwrap();
        actual.sort_by(|a, b| a.labels.cmp(&b.labels));
        assert_eq!(actual.len(), expected.len(), "{case}");
        for (got, (labels, value)) in actual.iter().zip(expected) {
            assert_eq!(got.labels, labels, "{case}");
            close(float(&got.value), value, case);
        }
    }

    let mut expected_gauge: Vec<_> = temps
        .iter()
        .map(|series| (series.labels.clone(), series.samples[1..].to_vec()))
        .collect();
    expected_gauge.sort_by(|a, b| a.0.cmp(&b.0));
    let expected_rate = vec![(
        labels(&[("job", "oracle")]),
        vec![
            Sample {
                start_timestamp: 0,
                timestamp: END - STEP,
                value: SampleValue::Float(3.),
            },
            Sample {
                start_timestamp: 0,
                timestamp: END,
                value: SampleValue::Float(3.),
            },
        ],
    )];
    for (query, start, expected) in [
        (gauge, START + STEP, expected_gauge),
        (rate, END - STEP, expected_rate),
    ] {
        let actual = evaluator
            .range(&parse(&query).unwrap(), start, END, STEP)
            .unwrap()
            .matrix()
            .unwrap();
        assert_eq!(actual.len(), expected.len(), "{query}");
        for (got, (labels, samples)) in actual.iter().zip(expected) {
            assert_eq!(got.labels, labels, "{query}");
            assert_eq!(got.samples.len(), samples.len(), "{query}");
            for (got, expected) in got.samples.iter().zip(samples) {
                assert_eq!(got.timestamp, expected.timestamp, "{query}");
                close(float(&got.value), float(&expected.value), &query);
            }
        }
    }
}
