//! PromQL evaluation on a signed millisecond sample grid.
pub mod aggregate;
mod annotations;
mod calendar;
pub mod eval;
pub mod functions;
mod histogram;
mod info_timing;
mod labels;
mod math;
pub mod parser;
pub mod plan;
pub mod pushdown;

pub use hourwing_remote::histogram::SampleValue;
pub use labels::{LabelName, Labels};
use regex::{Regex, RegexBuilder};
pub type Result<T> = std::result::Result<T, Error>;
pub const STALE_NAN: u64 = 0x7ff0000000000002;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub message: String,
    pub position: usize,
    pub line: usize,
    pub column: usize,
    pub unsupported: bool,
    /// Set when the query cannot be prepared with its requested time bounds.
    pub invalid_query: bool,
    /// Internal sentinel raised by `NeedsStorageSource` during preflight when
    /// evaluation reaches its first storage read.
    pub(crate) needs_storage: bool,
}
impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            position: 0,
            line: 1,
            column: 1,
            unsupported: false,
            invalid_query: false,
            needs_storage: false,
        }
    }
    pub(crate) fn needs_storage() -> Self {
        Self {
            needs_storage: true,
            ..Self::new("query requires storage access")
        }
    }
    pub(crate) fn is_needs_storage(&self) -> bool {
        self.needs_storage
    }
    pub fn at(mut self, text: &str, position: usize) -> Self {
        let mut position = position.min(text.len());
        while !text.is_char_boundary(position) {
            position -= 1;
        }
        self.position = position;
        self.line = text[..position].bytes().filter(|b| *b == b'\n').count() + 1;
        self.column = text[..position]
            .rsplit('\n')
            .next()
            .unwrap_or("")
            .chars()
            .count()
            + 1;
        self
    }
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self {
            unsupported: true,
            ..Self::new(message)
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{} (byte {}): {}",
            self.line, self.column, self.position, self.message
        )
    }
}
impl std::error::Error for Error {}

/// Query budget units relative to a float point. Histogram payloads include
/// sparse spans, counts, and custom bounds as well as the fixed header.
pub fn sample_weight(value: &SampleValue) -> usize {
    match value {
        SampleValue::Float(_) => 1,
        SampleValue::Histogram(hist) => {
            11 + (hist.bucket_count()
                + hist.positive_spans.len()
                + hist.negative_spans.len()
                + hist.custom_values.len())
                / 2
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    pub timestamp: i64,
    /// Sample start timestamp in milliseconds. Zero means unset.
    pub start_timestamp: i64,
    pub value: SampleValue,
}
#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    pub labels: Labels,
    pub samples: Vec<Sample>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct InstantSample {
    pub labels: Labels,
    pub value: SampleValue,
    pub drop_name: bool,
}
#[derive(Debug, Clone, PartialEq)]
pub struct RangeSeries {
    pub drop_name: bool,
    pub labels: Labels,
    pub samples: Vec<Sample>,
    pub window_start: i64,
    pub window_end: i64,
}
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Scalar(f64),
    String(String),
    Vector(Vec<InstantSample>),
    Matrix(Vec<RangeSeries>),
}
impl Value {
    pub fn scalar(self) -> Result<f64> {
        if let Self::Scalar(x) = self {
            Ok(x)
        } else {
            Err(Error::new("expected scalar"))
        }
    }
    pub fn vector(self) -> Result<Vec<InstantSample>> {
        if let Self::Vector(x) = self {
            Ok(x)
        } else {
            Err(Error::new("expected instant vector"))
        }
    }
    pub fn matrix(self) -> Result<Vec<RangeSeries>> {
        if let Self::Matrix(x) = self {
            Ok(x)
        } else {
            Err(Error::new("expected range vector"))
        }
    }
    pub fn string(self) -> Result<String> {
        if let Self::String(x) = self {
            Ok(x)
        } else {
            Err(Error::new("expected string"))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchOp {
    Eq,
    Ne,
    Re,
    Nre,
}
#[derive(Debug, Clone)]
pub struct Matcher {
    pub name: String,
    pub op: MatchOp,
    pub value: String,
    regex: Option<Regex>,
}
impl Matcher {
    pub fn new(name: String, op: MatchOp, value: String) -> Result<Self> {
        let regex = if matches!(op, MatchOp::Re | MatchOp::Nre) {
            Some(prom_regex(&value)?)
        } else {
            None
        };
        Ok(Self {
            name,
            op,
            value,
            regex,
        })
    }
    pub fn matches(&self, value: &str) -> bool {
        match self.op {
            MatchOp::Eq => value == self.value,
            MatchOp::Ne => value != self.value,
            MatchOp::Re => self.regex.as_ref().unwrap().is_match(value),
            MatchOp::Nre => !self.regex.as_ref().unwrap().is_match(value),
        }
    }
}
/// RE2-compatible common syntax only; explicitly reject Rust-only extensions.
pub fn prom_regex(pattern: &str) -> Result<Regex> {
    for (_, tail) in pattern
        .match_indices("(?")
        .map(|(i, _)| (i, &pattern[i + 2..]))
    {
        if !tail.starts_with("P<")
            && !tail.starts_with('<')
            && tail
                .chars()
                .take_while(|c| !matches!(c, ':' | ')'))
                .any(|c| !"imsU-".contains(c))
        {
            return Err(Error::unsupported(
                "regex inline extension outside supported RE2 subset",
            ));
        }
    }
    let mut class_start = None;
    let mut first_in_class = 0;
    let mut escaped = false;
    for (position, c) in pattern.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if c == '\\' {
            escaped = true;
            continue;
        }
        if c == '[' {
            if class_start.is_some() {
                return Err(Error::unsupported(
                    "nested regex character classes outside supported RE2 subset",
                ));
            }
            class_start = Some(position);
            // A leading ] is literal, including after the negation marker.
            first_in_class = position + 1 + usize::from(pattern[position + 1..].starts_with('^'));
        } else if c == ']' && position != first_in_class {
            class_start = None;
        }
    }
    if pattern.contains("(?x")
        || pattern.contains("(?u")
        || pattern.contains("(?-u")
        || (pattern.contains('[')
            && (pattern.contains("&&") || pattern.contains("~~") || pattern.contains("--")))
        || pattern.contains("\\u{")
    {
        return Err(Error::unsupported(
            "regex dialect extension outside supported RE2 subset",
        ));
    }
    // Go/RE2 Perl character classes and word boundaries are ASCII. Unicode
    // literals are supported; properties are explicitly outside this subset.
    let mut translated = String::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            translated.push(c);
            continue;
        }
        match chars.next() {
            Some('d') => translated.push_str("[0-9]"),
            Some('D') => translated.push_str("[^0-9]"),
            Some('w') => translated.push_str("[A-Za-z0-9_]"),
            Some('W') => translated.push_str("[^A-Za-z0-9_]"),
            Some('s') => translated.push_str("[\\t\\n\\f\\r ]"),
            Some('S') => translated.push_str("[^\\t\\n\\f\\r ]"),
            Some('b') => translated.push_str("(?-u:\\b)"),
            Some('B') => translated.push_str("(?-u:\\B)"),
            Some('p' | 'P') => return Err(Error::unsupported(
                "Unicode regex properties outside initial regex subset; Unicode literals supported",
            )),
            Some('Q') => {
                return Err(Error::unsupported(
                    "RE2 quoted regex literals outside initial regex subset",
                ))
            }
            Some(c) => {
                translated.push('\\');
                translated.push(c);
            }
            None => translated.push('\\'),
        }
    }
    RegexBuilder::new(&format!("(?s)^(?:{translated})$"))
        .size_limit(1 << 20)
        .dfa_size_limit(1 << 18)
        .build()
        .map_err(|error| {
            if let Some(start) = class_start {
                // Parse without the synthetic suffix, which can be mistaken for
                // class contents. The regex crate exposes syntax errors as text.
                let unwrapped = RegexBuilder::new(&translated).size_limit(1 << 20).build();
                if matches!(unwrapped, Err(regex::Error::Syntax(message))
                    if message.lines().last() == Some("error: unclosed character class"))
                {
                    return Error::new(format!(
                        "error parsing regexp: missing closing ]: `{}`",
                        &pattern[start..]
                    ));
                }
            }
            Error::new(format!("invalid regex: {error}"))
        })
}

/// Select logical (already replica-arbitrated) series, with ordered, unique samples.
/// Storage implementations can seek and decode only the requested inclusive bounds.
pub trait SeriesSource {
    /// Resize the query's reservation for range cursors and temporary windows.
    /// Sources with a shared memory pool can reject growth. Zero releases it.
    fn reserve_window_bytes(&self, _bytes: usize) -> Result<()> {
        Ok(())
    }

    /// Check the inclusive input actually used at this evaluation step. A
    /// histogram statistics selector can also inspect its preceding raw sample
    /// within the prefetched series. Complete sources need no coverage check.
    fn check_read_window(
        &self,
        _start: i64,
        _end: i64,
        _predecessor_for: Option<&[Matcher]>,
    ) -> Result<()> {
        Ok(())
    }

    fn select<'a>(
        &'a self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
    ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>>;

    /// Eager implementations can call `checkpoint` with the number of examined
    /// candidates so the query can stop even when none of them match.
    fn select_with_checkpoint<'a>(
        &'a self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        checkpoint: &mut dyn FnMut(usize) -> Result<()>,
    ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
        checkpoint(0)?;
        self.select(matchers, start, end)
    }

    /// Visit candidates for an info() call after the base vector has supplied
    /// its identifying labels. The node identifies the call in its storage plan.
    fn visit_info_series(
        &self,
        _node: usize,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        checkpoint: &mut dyn FnMut(usize) -> Result<()>,
        visit: &mut dyn FnMut(&Series) -> Result<()>,
    ) -> Result<()> {
        for series in self.select_with_checkpoint(matchers, start, end, checkpoint)? {
            visit(series)?;
        }
        Ok(())
    }
}
#[derive(Default, Debug, Clone)]
pub struct MemorySource {
    pub series: Vec<Series>,
}
impl SeriesSource for MemorySource {
    fn select<'a>(
        &'a self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
    ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
        self.select_with_checkpoint(matchers, start, end, &mut |_| Ok(()))
    }

    fn select_with_checkpoint<'a>(
        &'a self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        checkpoint: &mut dyn FnMut(usize) -> Result<()>,
    ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
        let mut selected = Vec::new();
        for s in &self.series {
            checkpoint(1)?;
            if s.samples.first().is_some_and(|x| x.timestamp <= end)
                && s.samples.last().is_some_and(|x| x.timestamp >= start)
                && matchers
                    .iter()
                    .all(|m| m.matches(s.labels.get(&m.name).map_or("", String::as_str)))
            {
                selected.push(s);
            }
        }
        Ok(Box::new(selected.into_iter()))
    }
}
pub(crate) fn metadata_label(name: &[u8]) -> bool {
    matches!(name, b"__name__" | b"__type__" | b"__unit__")
}
pub fn drop_name(labels: &mut Labels) {
    for key in ["__name__", "__type__", "__unit__"] {
        labels.remove(key);
    }
}
pub fn set_label(labels: &mut Labels, key: String, value: String) {
    if value.is_empty() {
        labels.remove(&key);
    } else {
        labels.insert(key, value);
    }
}
pub fn unique(vector: &[InstantSample]) -> Result<()> {
    let mut seen = std::collections::BTreeSet::new();
    for s in vector {
        if !seen.insert(&s.labels) {
            return Err(Error::new(
                "vector cannot contain metrics with the same labelset",
            ));
        }
    }
    Ok(())
}
