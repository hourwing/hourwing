//! Series selectors: parsing and evaluation against the head's postings (DESIGN.md 6).
//!
//! Prometheus semantics: an empty value means the label is absent; regexes are fully anchored;
//! a textual selector must contain a matcher that does not match the empty string.

use crate::error::{Error, Result};
use crate::head::Head;
use roaring::RoaringBitmap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Eq,
    Ne,
    Re,
    Nre,
}

#[derive(Clone, Debug)]
pub struct Matcher {
    pub name: Vec<u8>,
    pub op: Op,
    pub value: Vec<u8>,
    re: Option<regex::bytes::Regex>,
}

impl Matcher {
    pub fn new(name: &[u8], op: Op, value: &[u8]) -> Result<Matcher> {
        Self::build(name, op, value, None)
    }

    pub fn remote_read(name: &[u8], op: Op, value: &[u8], regex_bytes: usize) -> Result<Matcher> {
        Self::build(name, op, value, Some(regex_bytes))
    }

    fn build(name: &[u8], op: Op, value: &[u8], regex_bytes: Option<usize>) -> Result<Matcher> {
        let re = match op {
            Op::Re | Op::Nre => {
                let pat =
                    std::str::from_utf8(value).map_err(|_| Error::invalid("regex is not UTF-8"))?;
                let pat = if regex_bytes.is_some() {
                    std::borrow::Cow::Owned(prometheus_regex(pat))
                } else {
                    std::borrow::Cow::Borrowed(pat)
                };
                let mut builder = regex::bytes::RegexBuilder::new(&format!("^(?:{pat})$"));
                builder.dot_matches_new_line(true);
                if let Some(bytes) = regex_bytes {
                    builder.size_limit(bytes).dfa_size_limit(bytes).octal(true);
                }
                Some(
                    builder
                        .build()
                        .map_err(|e| Error::invalid(format!("bad regex: {e}")))?,
                )
            }
            _ => None,
        };
        Ok(Matcher {
            name: name.to_vec(),
            op,
            value: value.to_vec(),
            re,
        })
    }

    /// Whether a series whose value for this label is `v` (empty = absent) matches.
    pub fn matches(&self, v: &[u8]) -> bool {
        match self.op {
            Op::Eq => v == &self.value[..],
            Op::Ne => v != &self.value[..],
            Op::Re => self.re.as_ref().unwrap().is_match(v),
            Op::Nre => !self.re.as_ref().unwrap().is_match(v),
        }
    }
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

/// Parses `metric{l="v", l2=~"re", ...}`, `metric` or `{...}`.
pub fn parse_selector(s: &str) -> Result<Vec<Matcher>> {
    parse_selector_with(s, usize::MAX, Matcher::new)
}

/// Parse a series selector with a bounded Prometheus-style regex compiler.
pub fn parse_discovery_selector(s: &str, matcher_limit: usize) -> Result<Vec<Matcher>> {
    parse_selector_with(s, matcher_limit, |name, op, value| {
        Matcher::remote_read(name, op, value, 256 << 10)
    })
}

fn parse_selector_with(
    s: &str,
    matcher_limit: usize,
    matcher: impl Fn(&[u8], Op, &[u8]) -> Result<Matcher>,
) -> Result<Vec<Matcher>> {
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
    let mut push = |name: &[u8], op: Op, value: &[u8]| -> Result<()> {
        if out.len() == matcher_limit {
            return Err(Error::ReadLimit("too many discovery matchers"));
        }
        out.push(matcher(name, op, value)?);
        Ok(())
    };
    skip_ws(&mut i);
    if i < b.len() && b[i] != b'{' {
        let name =
            ident(&mut i, true).ok_or_else(|| Error::invalid("bad metric name in selector"))?;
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
                ident(&mut i, false).ok_or_else(|| Error::invalid("bad label name in selector"))?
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
                    _ => return Err(Error::invalid("expected a matcher operator")),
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
            return Err(Error::invalid("expected ',' or '}' in selector"));
        }
    }
    skip_ws(&mut i);
    if i != b.len() {
        return Err(Error::invalid("trailing characters in selector"));
    }
    if out.is_empty() {
        return Err(Error::invalid("empty selector"));
    }
    Ok(out)
}

fn parse_string(b: &[u8], i: &mut usize) -> Result<Vec<u8>> {
    let q = *b
        .get(*i)
        .ok_or_else(|| Error::invalid("expected a string"))?;
    if q != b'"' && q != b'\'' && q != b'`' {
        return Err(Error::invalid("expected a quoted string"));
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
                .ok_or_else(|| Error::invalid("unterminated escape"))?;
            *i += 1;
            let hex = |b: &[u8], i: &mut usize, n: usize| -> Result<u32> {
                let d = b
                    .get(*i..*i + n)
                    .ok_or_else(|| Error::invalid("truncated escape"))?;
                let s = std::str::from_utf8(d).map_err(|_| Error::invalid("bad escape"))?;
                *i += n;
                u32::from_str_radix(s, 16).map_err(|_| Error::invalid("bad hex escape"))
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
                    let ch =
                        char::from_u32(c).ok_or_else(|| Error::invalid("bad unicode escape"))?;
                    let mut tmp = [0u8; 4];
                    out.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
                }
                b'0'..=b'7' => {
                    let d = b
                        .get(*i..*i + 2)
                        .ok_or_else(|| Error::invalid("truncated octal escape"))?;
                    let v = [e, d[0], d[1]];
                    if !v.iter().all(|c| (b'0'..=b'7').contains(c)) {
                        return Err(Error::invalid("bad octal escape"));
                    }
                    *i += 2;
                    let n = u32::from(v[0] - b'0') * 64
                        + u32::from(v[1] - b'0') * 8
                        + u32::from(v[2] - b'0');
                    out.push(
                        u8::try_from(n).map_err(|_| Error::invalid("octal escape out of range"))?,
                    );
                }
                _ => return Err(Error::invalid("unsupported escape in string")),
            }
        } else {
            out.push(c);
        }
    }
    Err(Error::invalid("unterminated string"))
}

/// Union of the postings of every value of `name` that satisfies `pred`.
fn union_values(head: &Head, name: &[u8], mut pred: impl FnMut(&[u8]) -> bool) -> RoaringBitmap {
    let mut acc = RoaringBitmap::new();
    for p in head.pairs_of_name(name) {
        let [_, v] = head.pair(p);
        if pred(head.sym_bytes(v)) {
            acc |= head.postings(p);
        }
    }
    acc
}

/// Head refs of series matching every matcher.
pub fn select(head: &Head, matchers: &[Matcher]) -> Result<RoaringBitmap> {
    if !matchers.iter().any(|m| !m.matches(b"")) {
        return Err(Error::invalid(
            "selector must contain a matcher that does not match the empty string",
        ));
    }
    Ok(select_matching(head, matchers))
}

/// Storage-level matchers can include missing labels or select every series.
pub(crate) fn select_matching(head: &Head, matchers: &[Matcher]) -> RoaringBitmap {
    let mut sets: Vec<(bool, RoaringBitmap)> = Vec::with_capacity(matchers.len());
    for m in matchers {
        if m.matches(b"") {
            // Also series without the label: complement of those with a non-matching value.
            let without_match = union_values(head, &m.name, |v| !m.matches(v));
            sets.push((false, without_match));
        } else {
            let with = match m.op {
                Op::Eq => head
                    .find_pair(&m.name, &m.value)
                    .map(|p| head.postings(p))
                    .unwrap_or_default(),
                _ => union_values(head, &m.name, |v| m.matches(v)),
            };
            sets.push((true, with));
        }
    }
    sets.sort_by_key(|(pos, b)| (!pos, b.len()));
    let mut acc: Option<RoaringBitmap> = None;
    for (positive, b) in sets {
        acc = Some(match (acc, positive) {
            (None, true) => b,
            (Some(a), true) => a & b,
            (Some(a), false) => a - b,
            (None, false) => head.all() - b,
        });
        if acc.as_ref().is_some_and(|a| a.is_empty()) {
            break;
        }
    }
    acc.unwrap_or_else(|| head.all())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::{canonicalize, hash, Label};
    use proptest::prelude::*;

    #[test]
    fn remote_matcher_keeps_ascii_classes_and_go_quotes() {
        let compile =
            |s: &str| Matcher::remote_read(b"label", Op::Re, s.as_bytes(), 256 << 10).unwrap();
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

    fn build(series: &[Vec<(&str, String)>]) -> Head {
        let h = Head::new();
        for s in series {
            let owned: Vec<(Vec<u8>, Vec<u8>)> = s
                .iter()
                .map(|(n, v)| (n.as_bytes().to_vec(), v.as_bytes().to_vec()))
                .collect();
            let mut l: Vec<Label<'_>> = owned.iter().map(|(a, b)| (&a[..], &b[..])).collect();
            canonicalize(&mut l).unwrap();
            h.get_or_create::<()>(&l, hash(l.iter().copied()), None, |_| Ok(()))
                .unwrap();
        }
        h
    }

    fn oracle(head: &Head, ms: &[Matcher]) -> RoaringBitmap {
        let mut out = RoaringBitmap::new();
        for r in 0..head.num_series() as u32 {
            let mut l = Vec::new();
            head.labels(r, &mut l);
            if ms.iter().all(|m| {
                m.matches(
                    l.iter()
                        .find(|(n, _)| *n == &m.name[..])
                        .map(|x| x.1)
                        .unwrap_or(b""),
                )
            }) {
                out.insert(r);
            }
        }
        out
    }

    #[test]
    fn positive_regex_unions_both_postings() {
        let head = build(&[
            vec![("__name__", "cpu".into()), ("zone", "east".into())],
            vec![("__name__", "cpu".into()), ("zone", "west".into())],
        ]);
        let matchers = [Matcher::new(b"zone", Op::Re, b"east|west").unwrap()];
        let got = select(&head, &matchers).unwrap();
        assert_eq!(got.len(), 2, "two matching series");
        assert_eq!(got, oracle(&head, &matchers));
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
        // Regex '.' matches newlines (Prometheus semantics).
        let m = Matcher::new(b"l", Op::Re, b".+").unwrap();
        assert!(m.matches(b"a\nb"));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        #[test]
        fn select_matches_oracle(
            series in proptest::collection::vec((0u8..4, 0u8..3, proptest::option::of(0u8..3)), 1..60),
            matchers in proptest::collection::vec((0u8..3, 0u8..4, 0u8..5), 1..4),
        ) {
            let rows: Vec<Vec<(&str, String)>> = series.iter().map(|(n, a, b)| {
                let mut v = vec![("__name__", format!("m{n}")), ("a", format!("v{a}"))];
                if let Some(b) = b { v.push(("b", format!("v{b}"))); }
                v
            }).collect();
            let head = build(&rows);
            let names = ["__name__", "a", "b"];
            let ops = [Op::Eq, Op::Ne, Op::Re, Op::Nre];
            let values = ["", "v0", "v1", "m1", "v.*"];
            let ms: Vec<Matcher> = matchers.iter().map(|&(n, o, v)| Matcher::new(names[n as usize].as_bytes(), ops[o as usize], values[v as usize].as_bytes()).unwrap()).collect();
            match select(&head, &ms) {
                Ok(got) => prop_assert_eq!(got, oracle(&head, &ms)),
                Err(_) => prop_assert!(ms.iter().all(|m| m.matches(b""))),
            }
        }
    }

    #[test]
    fn p1_visible_label_is_in_exact_and_regex_postings() {
        let head = build(&[vec![("job", "api".into())], vec![("job", "db".into())]]);
        let exact = parse_selector(r#"{job="api"}"#).unwrap();
        let regex = parse_selector(r#"{job=~"a.+"}"#).unwrap();
        let expected = oracle(&head, &exact);
        assert_eq!(expected.len(), 1);
        assert_eq!(select(&head, &exact).unwrap(), expected);
        assert_eq!(
            select(&head, &regex).unwrap(),
            expected,
            "regex sees published series"
        );
    }

    #[test]
    fn p1_dot_matches_line_break_in_label() {
        let m = Matcher::new(b"job", Op::Re, b"a.b").unwrap();
        assert!(m.matches(b"a\nb"), "dot matches newline");
        assert!(!m.matches(b"ab"));
    }

    #[test]
    fn p1_selector_escapes_retain_unicode_value() {
        let m = parse_selector(r#"{job="\x61\u00e9\101"}"#).expect("Go string escapes");
        assert_eq!(m[0].value, "aéA".as_bytes());
    }
}
