//! Metric, unit and label names as Prometheus 3 derives them from OTLP with its default
//! `UnderscoreEscapingWithSuffixes` strategy (`github.com/prometheus/otlptranslator` v1.0.0
//! with `label_name_underscore_sanitization` and `label_name_preserve_multiple_underscores`).

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MetricType {
    Gauge,
    MonotonicCounter,
    NonMonotonicCounter,
    Histogram,
    ExponentialHistogram,
    Summary,
}

fn main_unit(unit: &str) -> Option<&'static str> {
    Some(match unit {
        "d" => "days",
        "h" => "hours",
        "min" => "minutes",
        "s" => "seconds",
        "ms" => "milliseconds",
        "us" => "microseconds",
        "ns" => "nanoseconds",
        "By" => "bytes",
        "KiBy" => "kibibytes",
        "MiBy" => "mebibytes",
        "GiBy" => "gibibytes",
        "TiBy" => "tibibytes",
        "KBy" => "kilobytes",
        "MBy" => "megabytes",
        "GBy" => "gigabytes",
        "TBy" => "terabytes",
        "m" => "meters",
        "V" => "volts",
        "A" => "amperes",
        "J" => "joules",
        "W" => "watts",
        "g" => "grams",
        "Cel" => "celsius",
        "Hz" => "hertz",
        "1" => "",
        "%" => "percent",
        _ => return None,
    })
}

fn per_unit(unit: &str) -> Option<&'static str> {
    Some(match unit {
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        "w" => "week",
        "mo" => "month",
        "y" => "year",
        _ => return None,
    })
}

fn metric_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == ':'
}

/// The main suffix and the `per_` suffix of an OTLP unit such as `By/s`, before clean-up.
fn unit_suffixes(unit: &str) -> (String, String) {
    let mut parts = unit.splitn(2, '/');
    let mut main = String::new();
    let mut per = String::new();
    let main_otel = parts.next().unwrap_or_default().trim();
    if !main_otel.is_empty() && !main_otel.contains(['{', '}']) {
        main = main_unit(main_otel).unwrap_or(main_otel).to_owned();
    }
    if let Some(per_otel) = parts.next().filter(|p| !p.is_empty()) {
        let per_otel = per_otel.trim();
        if !per_otel.is_empty() && !per_otel.contains(['{', '}']) {
            per = per_unit(per_otel).unwrap_or(per_otel).to_owned();
        }
        if !per.is_empty() {
            per.insert_str(0, "per_");
        }
    }
    (main, per)
}

/// Replaces characters outside `[a-zA-Z0-9:]`, collapses underscores and drops one leading `_`.
fn clean_up_unit(unit: &str) -> String {
    let mut out = String::with_capacity(unit.len());
    for c in unit.chars() {
        let c = if metric_char(c) { c } else { '_' };
        if !(c == '_' && out.ends_with('_')) {
            out.push(c);
        }
    }
    match out.strip_prefix('_') {
        Some(rest) => rest.to_owned(),
        None => out,
    }
}

fn trim_one<'a>(s: &'a str, suffix: &str) -> &'a str {
    s.strip_suffix(suffix).unwrap_or(s)
}

/// The metric family name: `http.server.duration` in `ms` as a histogram becomes
/// `http_server_duration_milliseconds`.
pub(crate) fn metric_name(name: &str, unit: &str, kind: MetricType) -> Result<String, String> {
    let mut tokens: Vec<&str> = name
        .split(|c| !metric_char(c))
        .filter(|t| !t.is_empty())
        .collect();
    let (main, per) = unit_suffixes(unit);
    let (main, per) = (clean_up_unit(&main), clean_up_unit(&per));
    let mut main = if tokens.contains(&main.as_str()) {
        ""
    } else {
        main.as_str()
    };
    let per = if per == "per_" {
        ""
    } else {
        let per = trim_one(&per, "_");
        if tokens.contains(&per) {
            ""
        } else {
            per
        }
    };
    if !per.is_empty() {
        main = trim_one(main, "_");
    }
    tokens.extend([main, per].into_iter().filter(|t| !t.is_empty()));
    if kind == MetricType::MonotonicCounter {
        tokens.retain(|t| *t != "total");
        tokens.push("total");
    }
    if unit == "1" && kind == MetricType::Gauge {
        tokens.retain(|t| *t != "ratio");
        tokens.push("ratio");
    }
    let mut normalized = tokens.join("_");
    if normalized.starts_with(|c: char| c.is_ascii_digit()) {
        normalized.insert(0, '_');
    }
    if normalized.is_empty() {
        return Err(format!(
            "normalization for metric {name:?} resulted in empty name"
        ));
    }
    if normalized != name && normalized.bytes().all(|b| b == b'_') {
        return Err(format!(
            "normalization for metric {name:?} resulted in invalid name {normalized:?}"
        ));
    }
    Ok(normalized)
}

/// The unit of a metric family's metadata: `By/s` becomes `bytes_per_second`.
pub(crate) fn unit_name(unit: &str) -> String {
    let (main, per) = unit_suffixes(unit);
    let (main, per) = (clean_up_unit(&main), clean_up_unit(&per));
    let joined = match (main.is_empty(), per.is_empty()) {
        (false, false) => format!("{main}_{per}"),
        (false, true) => main,
        _ => per,
    };
    let joined = joined.strip_prefix('_').unwrap_or(&joined);
    joined.strip_suffix('_').unwrap_or(joined).to_owned()
}

/// A label name: characters outside `[a-zA-Z0-9]` become `_`, and a name that starts with a
/// digit or with a single `_` gains a `key` prefix.
pub(crate) fn label_name(label: &str) -> Result<String, String> {
    if label.is_empty() {
        return Err("label name is empty".to_owned());
    }
    let mut normalized: String = label
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    if normalized.starts_with(|c: char| c.is_ascii_digit()) {
        normalized.insert_str(0, "key_");
    } else if normalized.starts_with('_') && !normalized.starts_with("__") {
        normalized.insert_str(0, "key");
    }
    if normalized.bytes().all(|b| b == b'_') {
        return Err(format!(
            "normalization for label name {label:?} resulted in invalid name {normalized:?}"
        ));
    }
    Ok(normalized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use MetricType::*;

    #[test]
    fn metric_names_follow_the_prometheus_translator() {
        for (name, unit, kind, expected) in [
            (
                "system.cpu.time",
                "s",
                MonotonicCounter,
                "system_cpu_time_seconds_total",
            ),
            (
                "http.server.duration",
                "ms",
                Histogram,
                "http_server_duration_milliseconds",
            ),
            (
                "system.network.io",
                "By",
                MonotonicCounter,
                "system_network_io_bytes_total",
            ),
            ("throughput", "By/s", Gauge, "throughput_bytes_per_second"),
            ("cpu.utilization", "1", Gauge, "cpu_utilization_ratio"),
            (
                "cpu.utilization",
                "1",
                NonMonotonicCounter,
                "cpu_utilization",
            ),
            ("requests", "{request}", MonotonicCounter, "requests_total"),
            ("requests_total", "", MonotonicCounter, "requests_total"),
            ("total_requests", "", MonotonicCounter, "requests_total"),
            ("queue.size", "{item}", NonMonotonicCounter, "queue_size"),
            ("latency_seconds", "s", Histogram, "latency_seconds"),
            ("rate", "1/s", Gauge, "rate_per_second"),
            ("rate", "m/s", Gauge, "rate_meters_per_second"),
            ("distance", "km", Gauge, "distance_km"),
            ("weird", "foo/bar", Gauge, "weird_foo_per_bar"),
            ("temp", "Cel", Gauge, "temp_celsius"),
            ("disk", "TiBy", Gauge, "disk_tibibytes"),
            ("disk", "kBy", Gauge, "disk_kBy"),
            ("8bit", "", Gauge, "_8bit"),
            ("a..b__c", "", Gauge, "a_b_c"),
            ("ns:metric", "", Gauge, "ns:metric"),
            ("métrica", "", Gauge, "m_trica"),
            ("per", "1/%", Gauge, "per"),
            ("jobs", "{job}/s", Summary, "jobs_per_second"),
            ("size", "By", ExponentialHistogram, "size_bytes"),
        ] {
            assert_eq!(
                metric_name(name, unit, kind).as_deref(),
                Ok(expected),
                "{name} {unit}"
            );
        }
        assert!(metric_name("...", "", Gauge).is_err());
        assert!(metric_name("", "", Gauge).is_err());
        assert_eq!(metric_name("", "s", Gauge).as_deref(), Ok("seconds"));
    }

    #[test]
    fn units_and_labels_follow_the_prometheus_translator() {
        for (unit, expected) in [
            ("s", "seconds"),
            ("By/s", "bytes_per_second"),
            ("1", ""),
            ("{request}", ""),
            ("1/s", "per_second"),
            ("%", "percent"),
            ("_x_", "x"),
        ] {
            assert_eq!(unit_name(unit), expected, "{unit}");
        }
        for (label, expected) in [
            ("service.name", Some("service_name")),
            ("http.request.method", Some("http_request_method")),
            ("a__b", Some("a__b")),
            ("a..b", Some("a__b")),
            ("_private", Some("key_private")),
            ("__reserved__", Some("__reserved__")),
            ("0day", Some("key_0day")),
            ("k名", Some("k_")),
            ("名字", None),
            ("...", None),
            ("", None),
        ] {
            assert_eq!(label_name(label).ok().as_deref(), expected, "{label}");
        }
    }
}
