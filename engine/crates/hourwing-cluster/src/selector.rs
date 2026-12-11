// SPDX-License-Identifier: Apache-2.0
//! Series selectors for discovery, export and remote read.
//!
//! Prometheus semantics: an empty value means the label is absent; regexes are fully anchored;
//! a textual selector must contain a matcher that does not match the empty string.

use std::borrow::Cow;
use std::fmt;

/// A malformed request (HTTP 400) or a request over a bounded read budget.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RequestError {
    Invalid(String),
    ReadLimit(&'static str),
}

impl RequestError {
    pub(crate) fn invalid(msg: impl Into<String>) -> Self {
        Self::Invalid(msg.into())
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(m) => write!(f, "invalid request: {m}"),
            Self::ReadLimit(m) => write!(f, "read limit: {m}"),
        }
    }
}

impl std::error::Error for RequestError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Eq,
    Ne,
    Re,
    Nre,
}

#[derive(Clone, Debug)]
pub(crate) struct SeriesMatcher {
    pub(crate) name: Vec<u8>,
    pub(crate) op: Op,
    pub(crate) value: Vec<u8>,
    re: Option<regex::bytes::Regex>,
    /// For a regex that is a plain alternation of literals, the values it accepts.
    literals: Option<Vec<Vec<u8>>>,
}

impl SeriesMatcher {
    /// Unbounded matcher with Rust regex classes (text export).
    pub(crate) fn new(name: &[u8], op: Op, value: &[u8]) -> Result<Self, RequestError> {
        Self::build(name, op, value, None)
    }

    /// Prometheus regex dialect with compiled-size limits (discovery, remote read, PromQL reads).
    pub(crate) fn remote_read(
        name: &[u8],
        op: Op,
        value: &[u8],
        regex_bytes: usize,
    ) -> Result<Self, RequestError> {
        Self::build(name, op, value, Some(regex_bytes))
    }

    fn build(
        name: &[u8],
        op: Op,
        value: &[u8],
        regex_bytes: Option<usize>,
    ) -> Result<Self, RequestError> {
        let re = match op {
            Op::Re | Op::Nre => {
                let pat = std::str::from_utf8(value)
                    .map_err(|_| RequestError::invalid("regex is not UTF-8"))?;
                let pat = if regex_bytes.is_some() {
                    Cow::Owned(prometheus_regex(pat))
                } else {
                    Cow::Borrowed(pat)
                };
                let mut builder = regex::bytes::RegexBuilder::new(&format!("^(?:{pat})$"));
                builder.dot_matches_new_line(true);
                if let Some(bytes) = regex_bytes {
                    builder.size_limit(bytes).dfa_size_limit(bytes).octal(true);
                }
                Some(
                    builder
                        .build()
                        .map_err(|e| RequestError::invalid(format!("bad regex: {e}")))?,
                )
            }
            Op::Eq | Op::Ne => None,
        };
        let literals = match op {
            Op::Re | Op::Nre => literal_alternatives(value),
            Op::Eq | Op::Ne => None,
        };
        Ok(Self {
            name: name.to_vec(),
            op,
            value: value.to_vec(),
            re,
            literals,
        })
    }

    /// Whether a series whose value for this label is `v` (empty = absent) matches.
    pub(crate) fn matches(&self, v: &[u8]) -> bool {
        match (self.op, &self.re) {
            (Op::Eq, _) => v == &self.value[..],
            (Op::Ne, _) => v != &self.value[..],
            (Op::Re, Some(re)) => re.is_match(v),
            (Op::Nre, Some(re)) => !re.is_match(v),
            (Op::Re | Op::Nre, None) => unreachable!("regex matchers are compiled in build"),
        }
    }

    /// The exact values a regex accepts when it is an alternation of literals (`a|b|c`).
    pub(crate) fn literal_values(&self) -> Option<&[Vec<u8>]> {
        self.literals.as_deref()
    }
}

/// Splits an anchored pattern without metacharacters into its literal alternatives.
fn literal_alternatives(pattern: &[u8]) -> Option<Vec<Vec<u8>>> {
    const META: &[u8] = br"\.+*?()[]{}^$#";
    if pattern
        .iter()
        .any(|b| META.contains(b) || b.is_ascii_whitespace())
    {
        return None;
    }
    let mut out: Vec<Vec<u8>> = pattern.split(|&b| b == b'|').map(<[u8]>::to_vec).collect();
    out.sort_unstable();
    out.dedup();
    Some(out)
}

// Go's Perl classes and word boundaries use ASCII. Rust's defaults use Unicode.
// Whole patterns still use Unicode so, for example, a dot can match one UTF-8 rune.
fn prometheus_regex(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('d') => out.push_str(r"[0-9]"),
            Some('D') => out.push_str(r"[^0-9]"),
            Some('s') => out.push_str(r"[\t\n\f\r ]"),
            Some('S') => out.push_str(r"[^\t\n\f\r ]"),
            Some('w') => out.push_str(r"[0-9A-Za-z_]"),
            Some('W') => out.push_str(r"[^0-9A-Za-z_]"),
            Some('b') => out.push_str(r"(?-u:\b)"),
            Some('B') => out.push_str(r"(?-u:\B)"),
            Some('Q') => {
                let mut literal = String::new();
                while let Some(ch) = chars.next() {
                    if ch == '\\' && chars.peek() == Some(&'E') {
                        chars.next();
                        break;
                    }
                    literal.push(ch);
                }
                out.push_str(&regex::escape(&literal));
            }
            other => {
                out.push('\\');
                out.extend(other);
            }
        }
    }
    out
}

/// Parses `metric{l="v", l2=~"re", ...}`, `metric` or `{...}` with unbounded matchers.
#[cfg(test)]
pub(crate) fn parse_selector(s: &str) -> Result<Vec<SeriesMatcher>, RequestError> {
    parse_selector_with(s, usize::MAX, SeriesMatcher::new)
}

/// Parses a series selector with the bounded Prometheus regex compiler.
pub(crate) fn parse_discovery_selector(
    s: &str,
    matcher_limit: usize,
) -> Result<Vec<SeriesMatcher>, RequestError> {
    parse_selector_with(s, matcher_limit, |name, op, value| {
        SeriesMatcher::remote_read(name, op, value, 256 << 10)
    })
}

fn parse_selector_with(
    s: &str,
    matcher_limit: usize,
    matcher: impl Fn(&[u8], Op, &[u8]) -> Result<SeriesMatcher, RequestError>,
) -> Result<Vec<SeriesMatcher>, RequestError> {
    let b = s.as_bytes();
    let mut i = 0;
    let skip_ws = |i: &mut usize| {
        while *i < b.len() && b[*i].is_ascii_whitespace() {
            *i += 1;
        }
    };
    let ident = |i: &mut usize, colon: bool| -> Option<Vec<u8>> {
        let start = *i;
        while *i < b.len()
            && (b[*i].is_ascii_alphanumeric() || b[*i] == b'_' || (colon && b[*i] == b':'))
        {
            *i += 1;
        }
        if *i == start || b[start].is_ascii_digit() {
            None
        } else {
            Some(b[start..*i].to_vec())
        }
    };
    let mut out = Vec::new();
    let mut push = |name: &[u8], op: Op, value: &[u8]| -> Result<(), RequestError> {
        if out.len() == matcher_limit {
            return Err(RequestError::ReadLimit("too many discovery matchers"));
        }
        out.push(matcher(name, op, value)?);
        Ok(())
    };
    skip_ws(&mut i);
    if i < b.len() && b[i] != b'{' {
        let name = ident(&mut i, true)
            .ok_or_else(|| RequestError::invalid("bad metric name in selector"))?;
        push(b"__name__", Op::Eq, &name)?;
        skip_ws(&mut i);
    }
    if i < b.len() && b[i] == b'{' {
        i += 1;
        loop {
            skip_ws(&mut i);
            if i < b.len() && b[i] == b'}' {
                i += 1;
                break;
            }
            let quoted = matches!(b.get(i), Some(b'"' | b'\'' | b'`'));
            let name = if quoted {
                parse_string(b, &mut i)?
            } else {
                ident(&mut i, false)
                    .ok_or_else(|| RequestError::invalid("bad label name in selector"))?
            };
            skip_ws(&mut i);
            if quoted && matches!(b.get(i), Some(b',' | b'}')) {
                push(b"__name__", Op::Eq, &name)?;
            } else {
                let (op, bytes) = match &b[i..] {
                    [b'=', b'~', ..] => (Op::Re, 2),
                    [b'!', b'~', ..] => (Op::Nre, 2),
                    [b'!', b'=', ..] => (Op::Ne, 2),
                    [b'=', ..] => (Op::Eq, 1),
                    _ => return Err(RequestError::invalid("expected a matcher operator")),
                };
                i += bytes;
                skip_ws(&mut i);
                let value = parse_string(b, &mut i)?;
                push(&name, op, &value)?;
            }
            skip_ws(&mut i);
            if i < b.len() && b[i] == b',' {
                i += 1;
                continue;
            }
            if i < b.len() && b[i] == b'}' {
                i += 1;
                break;
            }
            return Err(RequestError::invalid("expected ',' or '}' in selector"));
        }
    }
    skip_ws(&mut i);
    if i != b.len() {
        return Err(RequestError::invalid("trailing characters in selector"));
    }
    if out.is_empty() {
        return Err(RequestError::invalid("empty selector"));
    }
    Ok(out)
}

fn parse_string(b: &[u8], i: &mut usize) -> Result<Vec<u8>, RequestError> {
    let q = *b
        .get(*i)
        .ok_or_else(|| RequestError::invalid("expected a string"))?;
    if q != b'"' && q != b'\'' && q != b'`' {
        return Err(RequestError::invalid("expected a quoted string"));
    }
    *i += 1;
    let mut out = Vec::new();
    while *i < b.len() {
        let c = b[*i];
        *i += 1;
        if c == q {
            return Ok(out);
        }
        if c == b'\\' && q != b'`' {
            let e = *b
                .get(*i)
                .ok_or_else(|| RequestError::invalid("unterminated escape"))?;
            *i += 1;
            let hex = |b: &[u8], i: &mut usize, n: usize| -> Result<u32, RequestError> {
                let d = b
                    .get(*i..*i + n)
                    .ok_or_else(|| RequestError::invalid("truncated escape"))?;
                let s = std::str::from_utf8(d).map_err(|_| RequestError::invalid("bad escape"))?;
                *i += n;
                u32::from_str_radix(s, 16).map_err(|_| RequestError::invalid("bad hex escape"))
            };
            match e {
                b'n' => out.push(b'\n'),
                b't' => out.push(b'\t'),
                b'r' => out.push(b'\r'),
                b'a' => out.push(0x07),
                b'b' => out.push(0x08),
                b'f' => out.push(0x0c),
                b'v' => out.push(0x0b),
                b'\\' => out.push(b'\\'),
                b'"' => out.push(b'"'),
                b'\'' => out.push(b'\''),
                b'x' => out.push(hex(b, i, 2)? as u8),
                b'u' | b'U' => {
                    let c = hex(b, i, if e == b'u' { 4 } else { 8 })?;
                    let ch = char::from_u32(c)
                        .ok_or_else(|| RequestError::invalid("bad unicode escape"))?;
                    let mut tmp = [0u8; 4];
                    out.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
                }
                b'0'..=b'7' => {
                    let d = b
                        .get(*i..*i + 2)
                        .ok_or_else(|| RequestError::invalid("truncated octal escape"))?;
                    let v = [e, d[0], d[1]];
                    if !v.iter().all(|c| (b'0'..=b'7').contains(c)) {
                        return Err(RequestError::invalid("bad octal escape"));
                    }
                    *i += 2;
                    let n = u32::from(v[0] - b'0') * 64
                        + u32::from(v[1] - b'0') * 8
                        + u32::from(v[2] - b'0');
                    out.push(
                        u8::try_from(n)
                            .map_err(|_| RequestError::invalid("octal escape out of range"))?,
                    );
                }
                _ => return Err(RequestError::invalid("unsupported escape in string")),
            }
        } else {
            out.push(c);
        }
    }
    Err(RequestError::invalid("unterminated string"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_matcher_keeps_ascii_classes_and_go_quotes() {
        let compile = |s: &str| {
            SeriesMatcher::remote_read(b"label", Op::Re, s.as_bytes(), 256 << 10).unwrap()
        };
        assert!(compile(r"[\d]").matches(b"7"));
        assert!(!compile(r"\d").matches("٧".as_bytes()));
        assert!(compile(r"\D").matches("٧".as_bytes()));
        assert!(compile(".").matches("٧".as_bytes()));
        assert!(!compile(r"\s").matches(b"\x0b"));
        assert!(compile(r"\bword\b").matches(b"word"));
        assert!(!compile(r"\b.\b").matches("é".as_bytes()));
        assert!(compile(r"\Q(a.b)\E").matches(b"(a.b)"));
        assert!(!compile(r"\Q(a.b)\E").matches(b"(axb)"));
        assert!(compile(r"\141").matches(b"a"));
    }

    #[test]
    fn parse() {
        let m = parse_selector(r#"up{job="a", inst!="b",x=~"c.*" , y!~'d\'e'}"#).unwrap();
        assert_eq!(m.len(), 5);
        assert_eq!(m[0].name, b"__name__");
        assert_eq!(m[4].value, b"d'e");
        assert!(parse_selector("{}").is_err());
        assert!(parse_selector(r#"{a="b""#).is_err());
        assert!(parse_selector(r#"{a=="b"}"#).is_err());
        assert!(parse_selector("a:b_c").is_ok());
        let m = parse_selector(r#"{l="\x61\u00e9\101"}"#).unwrap();
        assert_eq!(m[0].value, "a\u{e9}A".as_bytes());
    }

    #[test]
    fn dot_matches_line_break_in_label() {
        let m = SeriesMatcher::new(b"job", Op::Re, b"a.b").unwrap();
        assert!(m.matches(b"a\nb"));
        assert!(!m.matches(b"ab"));
    }

    #[test]
    fn literal_alternations_list_exactly_the_values_the_regex_accepts() {
        let compile =
            |s: &str| SeriesMatcher::remote_read(b"l", Op::Re, s.as_bytes(), 256 << 10).unwrap();
        let cases: [(&str, Option<&[&[u8]]>); 6] = [
            ("b|a|b", Some(&[b"a", b"b"])),
            ("api-1:9001", Some(&[b"api-1:9001"])),
            ("a|", Some(&[b"", b"a"])),
            ("a.b", None),
            ("(?i)a", None),
            (r"a\|b", None),
        ];
        for (pattern, expected) in cases {
            let m = compile(pattern);
            let found: Option<Vec<&[u8]>> = m
                .literal_values()
                .map(|values| values.iter().map(Vec::as_slice).collect());
            assert_eq!(found.as_deref(), expected, "{pattern}");
            for value in m.literal_values().unwrap_or_default() {
                assert!(m.matches(value), "{pattern} must accept {value:?}");
            }
        }
        assert!(!compile("a|b").matches(b"a|b"));
    }

    #[test]
    fn discovery_selector_enforces_matcher_budget() {
        assert_eq!(
            parse_discovery_selector(r#"up{job="a"}"#, 2).unwrap().len(),
            2
        );
        assert_eq!(
            parse_discovery_selector(r#"up{job="a"}"#, 1).unwrap_err(),
            RequestError::ReadLimit("too many discovery matchers")
        );
    }
}
