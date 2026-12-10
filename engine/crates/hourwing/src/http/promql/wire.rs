use super::{check_deadline, QueryError};
use hourwing_promql::aggregate::{format_float, format_float_with_exponent};
use hourwing_promql::{Labels, Sample, SampleValue, Value};
use hourwing_remote::histogram::Histogram;
use std::io::{self, Write};
use std::time::{Duration, Instant};

const MAX_RESPONSE: usize = 16 << 20;

pub(super) struct Stats<'a> {
    pub(super) mode: &'a str,
    pub(super) execution: Duration,
    pub(super) evaluation: Duration,
}

pub(super) fn success(
    value: Value,
    time: i64,
    limit: usize,
    stats: Option<Stats<'_>>,
    annotations: (Vec<String>, Vec<String>),
    deadline: Instant,
) -> Result<Vec<u8>, QueryError> {
    let mut out = ResponseWriter {
        bytes: Vec::new(),
        exceeded: false,
    };
    let result = encode(&mut out, value, time, limit, stats, annotations, deadline);
    check_deadline(deadline)?;
    if out.exceeded {
        return Err(QueryError::cost("query response exceeds 16 MiB"));
    }
    result.map_err(|error| {
        QueryError::new(
            hyper::StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            error.to_string(),
        )
    })?;
    Ok(out.bytes)
}

fn encode(
    out: &mut ResponseWriter,
    value: Value,
    time: i64,
    limit: usize,
    stats: Option<Stats<'_>>,
    annotations: (Vec<String>, Vec<String>),
    deadline: Instant,
) -> io::Result<()> {
    let limit = if limit == 0 { usize::MAX } else { limit };
    let (kind, truncated) = match &value {
        Value::Scalar(_) => ("scalar", false),
        Value::String(_) => ("string", false),
        Value::Vector(rows) => ("vector", rows.len() > limit),
        Value::Matrix(rows) => ("matrix", rows.len() > limit),
    };
    write!(
        out,
        r#"{{"status":"success","data":{{"resultType":"{kind}","result":"#
    )?;
    match value {
        Value::Scalar(value) => {
            // PromQL's scalar JSON encoder always uses fixed notation.
            out.write_all(b"[")?;
            timestamp(out, time)?;
            write!(out, ",\"{}\"]", format_float(value))?;
        }
        Value::String(value) => {
            out.write_all(b"[")?;
            timestamp(out, time)?;
            out.write_all(b",")?;
            serde_json::to_writer(&mut *out, &value)?;
            out.write_all(b"]")?;
        }
        Value::Vector(rows) => {
            out.write_all(b"[")?;
            for (i, row) in rows.into_iter().take(limit).enumerate() {
                check_encoding_deadline(deadline)?;
                separator(out, i)?;
                metric(out, &row.labels)?;
                let field = match &row.value {
                    SampleValue::Float(_) => br#","value":"#.as_slice(),
                    SampleValue::Histogram(_) => br#","histogram":"#,
                };
                out.write_all(field)?;
                sample(out, time, &row.value, deadline)?;
                out.write_all(b"}")?;
            }
            out.write_all(b"]")?;
        }
        Value::Matrix(rows) => {
            out.write_all(b"[")?;
            for (i, row) in rows.into_iter().take(limit).enumerate() {
                check_encoding_deadline(deadline)?;
                separator(out, i)?;
                metric(out, &row.labels)?;
                matrix_points(out, &row.samples, false, deadline)?;
                matrix_points(out, &row.samples, true, deadline)?;
                out.write_all(b"}")?;
            }
            out.write_all(b"]")?;
        }
    }

    let (mut warnings, infos) = annotations;
    if truncated {
        warnings.push("results truncated due to limit".into());
    }
    if let Some(stats) = stats {
        if !matches!(stats.mode, "true" | "all") {
            warnings.push(format!("value {:?} for parameter \"stats\" is deprecated and will be rejected in the next major release, use \"true\" or \"all\"", stats.mode));
        }
        write!(
            out,
            r#","stats":{{"timings":{{"execTotalTime":{},"evalTotalTime":{}}},"samples":{{}}}}"#,
            stats.execution.as_secs_f64(),
            stats.evaluation.as_secs_f64()
        )?;
    }
    out.write_all(b"}")?;
    if !warnings.is_empty() {
        out.write_all(br#","warnings":"#)?;
        serde_json::to_writer(&mut *out, &warnings)?;
    }
    if !infos.is_empty() {
        out.write_all(br#","infos":"#)?;
        serde_json::to_writer(&mut *out, &infos)?;
    }
    out.write_all(b"}")
}

fn matrix_points(
    out: &mut ResponseWriter,
    points: &[Sample],
    histograms: bool,
    deadline: Instant,
) -> io::Result<()> {
    let mut started = false;
    for (i, point) in points.iter().enumerate() {
        if i % 128 == 0 {
            check_encoding_deadline(deadline)?;
        }
        if matches!(&point.value, SampleValue::Histogram(_)) != histograms {
            continue;
        }
        if started {
            out.write_all(b",")?;
        } else {
            let field = if histograms {
                br#","histograms":["#.as_slice()
            } else {
                br#","values":["#
            };
            out.write_all(field)?;
            started = true;
        }
        sample(out, point.timestamp, &point.value, deadline)?;
    }
    if started {
        out.write_all(b"]")?;
    }
    Ok(())
}

fn check_encoding_deadline(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::Error::new(io::ErrorKind::TimedOut, "query timed out"));
    }
    Ok(())
}

fn separator(out: &mut ResponseWriter, index: usize) -> io::Result<()> {
    if index == 0 {
        Ok(())
    } else {
        out.write_all(b",")
    }
}

fn metric(out: &mut ResponseWriter, labels: &Labels) -> io::Result<()> {
    out.write_all(br#"{"metric":{"#)?;
    for (i, (name, value)) in labels.iter().enumerate() {
        separator(out, i)?;
        write_metric_string(out, name.as_bytes())?;
        out.write_all(b":")?;
        write_metric_string(out, value.as_bytes())?;
    }
    out.write_all(b"}")
}

fn write_metric_string(out: &mut ResponseWriter, bytes: &[u8]) -> io::Result<()> {
    // Prometheus uses jsoniter's WriteString for both label names and values.
    // It escapes JSON syntax and controls while copying non-ASCII bytes verbatim.
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.write_all(b"\"")?;
    let mut start = 0;
    for (i, &byte) in bytes.iter().enumerate() {
        let control;
        let escaped: &[u8] = match byte {
            b'"' => br#"\""#,
            b'\\' => br"\\",
            b'\t' => br"\t",
            b'\n' => br"\n",
            b'\r' => br"\r",
            0..=0x1f => {
                control = [
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(byte >> 4) as usize],
                    HEX[(byte & 0xf) as usize],
                ];
                &control
            }
            _ => continue,
        };
        out.write_all(&bytes[start..i])?;
        out.write_all(escaped)?;
        start = i + 1;
    }
    out.write_all(&bytes[start..])?;
    out.write_all(b"\"")
}

fn sample(
    out: &mut ResponseWriter,
    time: i64,
    value: &SampleValue,
    deadline: Instant,
) -> io::Result<()> {
    out.write_all(b"[")?;
    timestamp(out, time)?;
    out.write_all(b",")?;
    match value {
        SampleValue::Float(value) => number_string(out, *value)?,
        SampleValue::Histogram(hist) => histogram(out, hist, deadline)?,
    }
    out.write_all(b"]")
}

fn number_string(out: &mut ResponseWriter, value: f64) -> io::Result<()> {
    let decimal = format_float_with_exponent(value, |_| !(1e-6..1e21).contains(&value.abs()));
    write!(out, "\"{decimal}\"")
}

fn histogram(out: &mut ResponseWriter, hist: &Histogram, deadline: Instant) -> io::Result<()> {
    out.write_all(br#"{"count":"#)?;
    number_string(out, hist.count())?;
    out.write_all(br#","sum":"#)?;
    number_string(out, hist.sum)?;
    let mut buckets = hist
        .buckets()
        .into_iter()
        .filter(|bucket| {
            // Prometheus's all-bucket iterator includes the exponential zero
            // bucket only when its population is strictly positive.
            !bucket.lower_inclusive
                || !bucket.upper_inclusive
                || hist.uses_custom_buckets()
                || bucket.count > 0.0
        })
        .peekable();
    if buckets.peek().is_some() {
        out.write_all(br#","buckets":["#)?;
        for (i, bucket) in buckets.enumerate() {
            if i % 128 == 0 {
                check_encoding_deadline(deadline)?;
            }
            separator(out, i)?;
            let boundaries = match (bucket.lower_inclusive, bucket.upper_inclusive) {
                (false, true) => 0,
                (true, false) => 1,
                (false, false) => 2,
                (true, true) => 3,
            };
            write!(out, "[{boundaries},")?;
            number_string(out, bucket.lower)?;
            out.write_all(b",")?;
            number_string(out, bucket.upper)?;
            out.write_all(b",")?;
            number_string(out, bucket.count)?;
            out.write_all(b"]")?;
        }
        out.write_all(b"]")?;
    }
    out.write_all(b"}")
}

fn timestamp(out: &mut ResponseWriter, ms: i64) -> io::Result<()> {
    if ms < 0 {
        out.write_all(b"-")?;
    }
    let ms = ms.unsigned_abs();
    let (seconds, fraction) = (ms / 1000, ms % 1000);
    match fraction {
        0 => write!(out, "{seconds}"),
        n if n % 100 == 0 => write!(out, "{seconds}.{}", n / 100),
        n if n % 10 == 0 => write!(out, "{seconds}.{:02}", n / 10),
        n => write!(out, "{seconds}.{n:03}"),
    }
}

struct ResponseWriter {
    bytes: Vec<u8>,
    exceeded: bool,
}

impl Write for ResponseWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > MAX_RESPONSE - self.bytes.len() {
            self.exceeded = true;
            return Err(io::Error::other("query response exceeds 16 MiB"));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_strings_match_jsoniter_bytes() {
        let cases: &[(&[u8], &[u8])] = &[
            (b"", br#""""#),
            (b"a\xff\"\\\x80\xc3b", b"\"a\xff\\\"\\\\\x80\xc3b\""),
            (
                b"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f",
                br#""\u0000\u0001\u0002\u0003\u0004\u0005\u0006\u0007\u0008\t\n\u000b\u000c\r\u000e\u000f\u0010\u0011\u0012\u0013\u0014\u0015\u0016\u0017\u0018\u0019\u001a\u001b\u001c\u001d\u001e\u001f""#,
            ),
            (
                "标签\t<>&/\u{7f}\u{2028}\u{2029}\u{fffd}".as_bytes(),
                "\"标签\\t<>&/\u{7f}\u{2028}\u{2029}\u{fffd}\"".as_bytes(),
            ),
        ];
        for &(input, expected) in cases {
            let mut out = ResponseWriter {
                bytes: Vec::new(),
                exceeded: false,
            };
            write_metric_string(&mut out, input).unwrap();
            assert_eq!(out.bytes, expected);
        }
    }

    #[test]
    fn metric_string_escapes_count_toward_response_limit() {
        let mut out = ResponseWriter {
            bytes: Vec::with_capacity(MAX_RESPONSE),
            exceeded: false,
        };
        out.bytes.resize(MAX_RESPONSE - 7, 0);
        assert!(write_metric_string(&mut out, b"\0").is_err());
        assert!(out.exceeded);
        assert_eq!(&out.bytes[MAX_RESPONSE - 7..], br#""\u0000"#);
    }

    #[test]
    fn response_limit_returns_an_error_without_a_partial_result() {
        let value = Value::String("x".repeat(MAX_RESPONSE));
        let error = success(
            value,
            0,
            0,
            None,
            Default::default(),
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap_err();
        assert_eq!(error.kind, "cost_limit");
        assert_eq!(error.code, hyper::StatusCode::UNPROCESSABLE_ENTITY);
    }
}
