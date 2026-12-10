use super::{api_error, JsonResponse};
use crate::http::RequestBody;
use crate::http::BODY_DEADLINE;
use hourwing_engine::query::{parse_discovery_selector, Matcher};
use hourwing_engine::Error;
use http_body_util::{BodyExt, LengthLimitError, Limited};
use hyper::{header, Method, Request, StatusCode};
use std::ops::RangeInclusive;

const MAX_FORM_BYTES: usize = 64 << 10;
const MAX_SELECTORS: usize = 32;
const MAX_MATCHERS: usize = 128;
const MAX_MATCHERS_PER_SELECTOR: usize = 64;
const NANOS_PER_MILLISECOND: i128 = 1_000_000;

pub(crate) type Params = Vec<(String, String)>;

pub(crate) async fn form(req: Request<impl RequestBody>) -> Result<Params, JsonResponse> {
    let (parts, body) = req.into_parts();
    let query = parts.uri.query().unwrap_or_default().as_bytes();
    let too_large = || {
        api_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "bad_data",
            "form exceeds 64 KiB",
        )
    };
    let Some(remaining) = MAX_FORM_BYTES.checked_sub(query.len()) else {
        return Err(too_large());
    };
    let mut params = Vec::new();
    let bad_data = |e: Error| api_error(StatusCode::BAD_REQUEST, "bad_data", &e.to_string());
    if parts.method == Method::POST {
        let body = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(body, remaining).collect(),
        )
        .await
        {
            Ok(Ok(body)) => body.to_bytes(),
            Ok(Err(e)) if e.is::<LengthLimitError>() => return Err(too_large()),
            Ok(Err(e)) => {
                return Err(api_error(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!("read form: {e}"),
                ))
            }
            Err(_) => {
                return Err(api_error(
                    StatusCode::REQUEST_TIMEOUT,
                    "timeout",
                    "form body not received in time",
                ))
            }
        };
        if !body.is_empty() {
            let form_type = parts
                .headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split(';').next())
                .is_some_and(|v| {
                    v.trim()
                        .eq_ignore_ascii_case("application/x-www-form-urlencoded")
                });
            if !form_type {
                return Err(api_error(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "bad_data",
                    "expected application/x-www-form-urlencoded",
                ));
            }
            append_form(&mut params, &body).map_err(bad_data)?;
        }
    }
    // Scalar form values take precedence over query values. Repeated selectors use both.
    append_form(&mut params, query).map_err(bad_data)?;
    Ok(params)
}

fn append_form(params: &mut Params, encoded: &[u8]) -> Result<(), Error> {
    for pair in encoded.split(|&b| b == b'&').filter(|p| !p.is_empty()) {
        if pair.contains(&b';') {
            return Err(Error::invalid("unescaped semicolon in form"));
        }
        let mut fields = pair.splitn(2, |&b| b == b'=');
        let key = decode(fields.next().unwrap(), true)?;
        let value = decode(fields.next().unwrap_or_default(), true)?;
        params.push((key, value));
    }
    Ok(())
}

fn decode(input: &[u8], form: bool) -> Result<String, Error> {
    let mut decoded = Vec::with_capacity(input.len());
    let mut bytes = input.iter().copied();
    while let Some(b) = bytes.next() {
        decoded.push(match b {
            b'%' => {
                let high = bytes.next().and_then(hex);
                let low = bytes.next().and_then(hex);
                let (Some(high), Some(low)) = (high, low) else {
                    return Err(Error::invalid("invalid percent escape"));
                };
                (high << 4) | low
            }
            b'+' if form => b' ',
            _ => b,
        });
    }
    String::from_utf8(decoded).map_err(|_| Error::invalid("invalid UTF-8 in URL or form"))
}

fn hex(b: u8) -> Option<u8> {
    (b as char).to_digit(16).map(|n| n as u8)
}

pub(super) fn label_name(segment: &str) -> Result<String, Error> {
    if segment.contains('/') {
        return Err(Error::invalid("expected one label name path segment"));
    }
    let raw = decode(segment.as_bytes(), false)?;
    let name = unescape_label_name(&raw).unwrap_or(raw);
    if name.is_empty() {
        return Err(Error::invalid("empty label name"));
    }
    Ok(name)
}

fn unescape_label_name(name: &str) -> Option<String> {
    let mut remaining = name.strip_prefix("U__")?;
    let mut out = String::new();
    while let Some((text, escaped)) = remaining.split_once('_') {
        out.push_str(text);
        if let Some(rest) = escaped.strip_prefix('_') {
            out.push('_');
            remaining = rest;
        } else {
            let (hex, rest) = escaped.split_once('_')?;
            if hex.len() > 6 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            out.push(char::from_u32(u32::from_str_radix(hex, 16).ok()?)?);
            remaining = rest;
        }
    }
    out.push_str(remaining);
    Some(out)
}

pub(crate) fn first<'a>(params: &'a Params, name: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, v)| v.as_str())
        .filter(|v| !v.is_empty())
}

pub(in crate::http) fn limit(params: &Params) -> Result<usize, Error> {
    match first(params, "limit") {
        None => Ok(0),
        Some(limit) => limit
            .parse::<i64>()
            .ok()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| Error::invalid("limit must be a non-negative integer")),
    }
}

pub(super) fn selectors(params: &Params, required: bool) -> Result<Vec<Vec<Matcher>>, Error> {
    let mut selectors = Vec::new();
    let mut remaining = MAX_MATCHERS;
    for (_, value) in params.iter().filter(|(key, _)| key == "match[]") {
        if selectors.len() == MAX_SELECTORS {
            return Err(Error::ReadLimit("too many match[] selectors"));
        }
        let matchers = parse_discovery_selector(value, remaining.min(MAX_MATCHERS_PER_SELECTOR))?;
        remaining -= matchers.len();
        selectors.push(matchers);
    }
    if required && selectors.is_empty() {
        return Err(Error::invalid("no match[] parameter provided"));
    }
    Ok(selectors)
}

pub(crate) fn time_range(params: &Params) -> Result<RangeInclusive<i64>, Error> {
    let bound = |name, default| {
        first(params, name).map_or(Ok(default), |value| {
            timestamp(value)
                .ok_or_else(|| Error::invalid(format!("invalid {name} timestamp: {value:?}")))
        })
    };
    let start = bound("start", i64::MIN)?;
    let end = bound("end", i64::MAX)?;
    if start > end {
        return Err(Error::invalid("start must not be after end"));
    }
    Ok(start..=end)
}

pub(crate) fn timestamp(value: &str) -> Option<i64> {
    i64::try_from(timestamp_nanos(value)?.div_euclid(NANOS_PER_MILLISECOND)).ok()
}

pub(in crate::http) fn timestamp_nanos(value: &str) -> Option<i128> {
    if let Ok(seconds) = value.parse::<f64>() {
        let ms = seconds.trunc() * 1000.0 + (seconds.fract() * 1000.0).round();
        // i64::MAX rounds up to 2^63 as f64, which is outside the timestamp range.
        return (ms >= i64::MIN as f64 && ms < i64::MAX as f64)
            .then_some(i128::from(ms as i64) * NANOS_PER_MILLISECOND);
    }
    match value.as_bytes() {
        [y1, y2, y3, y4, b'-', m1, m2, b'-', d1, d2, b'T', h1, h2, b':', i1, i2, b':', s1, s2, rest @ ..] =>
        {
            let year = decimal(&[*y1, *y2, *y3, *y4])?;
            let month = decimal(&[*m1, *m2])?;
            let day = decimal(&[*d1, *d2])?;
            let hour = decimal(&[*h1, *h2])?;
            let min = decimal(&[*i1, *i2])?;
            let sec = decimal(&[*s1, *s2])?;
            let days = calendar_days(year, month, day)?;
            if hour > 23 || min > 59 || sec > 59 {
                return None;
            }
            let (fraction_ns, tail) = match rest {
                [b'.' | b',', digits @ ..] => {
                    let n = digits.iter().take_while(|d| d.is_ascii_digit()).count();
                    if n == 0 {
                        return None;
                    }
                    let nanos = n.min(9);
                    (
                        decimal(&digits[..nanos])? * 10_i64.pow(9 - nanos as u32),
                        &digits[n..],
                    )
                }
                _ => (0, rest),
            };
            let offset = match tail {
                [b'Z'] => 0,
                [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
                    let h = decimal(&[*h1, *h2])?;
                    let m = decimal(&[*m1, *m2])?;
                    if h > 23 || m > 59 {
                        return None;
                    }
                    (h * 60 + m) * if *sign == b'+' { 60 } else { -60 }
                }
                _ => return None,
            };
            let seconds = days * 86400 + hour * 3600 + min * 60 + sec - offset;
            Some(i128::from(seconds) * 1_000_000_000 + i128::from(fraction_ns))
        }
        _ => None,
    }
}

fn decimal(digits: &[u8]) -> Option<i64> {
    digits.iter().try_fold(0, |n, &b| {
        b.is_ascii_digit().then(|| n * 10 + i64::from(b - b'0'))
    })
}

fn calendar_days(year: i64, month: i64, day: i64) -> Option<i64> {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let months = [
        31,
        28 + i64::from(leap),
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let index = (month - 1) as usize;
    if day < 1 || day > *months.get(index)? {
        return None;
    }
    let days_before_year = |y: i64| {
        let y = y - 1;
        365 * y + y.div_euclid(4) - y.div_euclid(100) + y.div_euclid(400)
    };
    Some(
        days_before_year(year) - days_before_year(1970) + months[..index].iter().sum::<i64>() + day
            - 1,
    )
}
