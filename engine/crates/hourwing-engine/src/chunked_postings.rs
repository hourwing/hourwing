// SPDX-License-Identifier: Apache-2.0
//! Time-chunked `(scope_id, window_id)` inverted index (`HWTPOST1`), strict byte-bounded Clock
//! cache (`BoundedPostingsCache`), and anchored literal/prefix regex planner (`RegexMatcherPlan`).
//!
//! Implements `product-partitioning-and-adaptive-compaction.md` §6.2 item 2:
//! - Hot windows keep native `RoaringBitmap` postings resident in memory per `(scope_id, window_id)`.
//! - Sealing a window writes an immutable `HWTPOST1` segment (Header + sorted `SeriesId` table +
//!   `RoaringBitmap` payloads + sorted `(label_name, label_value) -> (offset, len, crc32c)` term
//!   dictionary + label-name range directory + Footer `HWTPSF01`, all CRC32C-verified), atomically
//!   publishes `HWTPSMN1` (`MANIFEST`), and drops the sealed window's bitmaps from memory.
//! - [`BoundedPostingsCache`] enforces a hard `max_cache_bytes: usize` ceiling via Clock
//!   (second-chance) eviction, loading target bitmaps on demand via `pread` with strict cross-`scope_id`
//!   key & segment isolation.
//! - [`RegexMatcherPlan`] automatically compiles `=~` / `!~` patterns into:
//!   1. [`RegexPlanKind::ExactLiteral`] — single binary-search lookup;
//!   2. [`RegexPlanKind::MultiLiteral`] — union of finite `a|b|c` exact binary-search lookups;
//!   3. [`RegexPlanKind::PrefixRange`] — binary-search `[lower, upper)` over `prefix.*` + local regex check;
//!   4. [`RegexPlanKind::LabelNameScan`] — scan restricted strictly to the target `label_name` sub-range.

#![forbid(unsafe_code)]

use crate::error::{Error, Result};
use crate::labels::{canonicalize, Label};
use crate::query::{Matcher, Op};
use hourwing_faultfs::{
    protocol::{atomic_replace, ensure_dir_durable, stabilize_manifest},
    read_exact_at, write_all_at, File, Fs, Open,
};
use hourwing_tablet_contract::SeriesId;
use parking_lot::{Mutex, RwLock};
use regex::bytes::RegexBuilder;
use roaring::RoaringBitmap;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Header magic for a sealed `(scope_id, window_id)` postings segment (`8` bytes).
pub const POSTINGS_SEGMENT_MAGIC: &[u8; 8] = b"HWTPOST1";
/// Footer magic for a sealed `(scope_id, window_id)` postings segment (`8` bytes).
pub const POSTINGS_SEGMENT_FOOTER_MAGIC: &[u8; 8] = b"HWTPSF01";
/// Header magic for the chunked postings manifest (`8` bytes).
pub const POSTINGS_MANIFEST_MAGIC: &[u8; 8] = b"HWTPSMN1";
/// Footer magic for the chunked postings manifest (`8` bytes).
pub const POSTINGS_MANIFEST_FOOTER_MAGIC: &[u8; 8] = b"HWTPSMF1";

const FORMAT_VERSION_V1: u32 = 1;
const MANIFEST_FILE_NAME: &str = "MANIFEST";
const MANIFEST_TMP_PREFIX: &str = "MANIFEST.tmp.";
const SEG_FILE_PREFIX: &str = "tpost-";
const SEG_FILE_SUFFIX: &str = ".seg";

const SEG_HEADER_LEN: usize = 48;
const SEG_FOOTER_LEN: usize = 48;
const MAX_MULTI_LITERAL_BRANCHES: usize = 64;
const MAX_REPEAT_EXPANSION: usize = 8;
const MAX_CLASS_EXPANSION: usize = 16;

// ============================================================================
// 1. RegexMatcherPlan: Anchored Literal / Multi-Branch / Prefix Planner
// ============================================================================

/// Execution strategy extracted by [`RegexMatcherPlan`] for an anchored Prometheus regex.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegexPlanKind {
    /// Plan ①: Pure byte literal (`foo`, `\Qfoo.bar\E`, `^svc\-1$`).
    ExactLiteral(Vec<u8>),
    /// Plan ②: Finite multi-branch literal union (`a|b|c`, `env-(prod|stage)`, `az-[123]`).
    MultiLiteral(Vec<Vec<u8>>),
    /// Plan ③: Mandatory non-empty byte prefix (`prefix.*`, `api-(eu|us)-.*`, `pod-[0-9]+`).
    PrefixRange { prefix: Vec<u8> },
    /// Plan ④: Unprefixed wildcard restricted to target `label_name`'s dictionary interval.
    LabelNameScan,
}

#[derive(Clone, Debug)]
enum CompiledRegexBackend {
    Standalone(regex::bytes::Regex),
    MatcherRef(Matcher),
}

impl CompiledRegexBackend {
    #[inline]
    fn is_match(&self, value: &[u8]) -> bool {
        match self {
            Self::Standalone(re) => re.is_match(value),
            Self::MatcherRef(m) => match m.op {
                Op::Re => m.matches(value),
                Op::Nre => !m.matches(value),
                Op::Eq | Op::Ne => false,
            },
        }
    }
}

/// Compiled anchored Prometheus regex paired with its extracted [`RegexPlanKind`].
#[derive(Clone, Debug)]
pub struct RegexMatcherPlan {
    kind: RegexPlanKind,
    matches_empty: bool,
    backend: CompiledRegexBackend,
}

impl RegexMatcherPlan {
    /// Compiles a UTF-8 Prometheus regex pattern (`^(?:{pattern})$`, `.` matches `\n`, ASCII
    /// Perl character classes, octal escapes enabled) and extracts its optimal [`RegexPlanKind`].
    pub fn compile(pattern: &[u8]) -> Result<Self> {
        let pat_str =
            std::str::from_utf8(pattern).map_err(|_| Error::invalid("regex is not valid UTF-8"))?;
        let translated = translate_prometheus_escapes(pat_str);
        let mut builder = RegexBuilder::new(&format!("^(?:{translated})$"));
        builder.dot_matches_new_line(true).octal(true);
        let re = builder
            .build()
            .map_err(|e| Error::invalid(format!("bad regex: {e}")))?;
        let matches_empty = re.is_match(b"");
        let kind = analyze_regex_plan(pat_str, &re);
        Ok(Self {
            kind,
            matches_empty,
            backend: CompiledRegexBackend::Standalone(re),
        })
    }

    /// Builds a [`RegexMatcherPlan`] if `matcher.op` is [`Op::Re`] or [`Op::Nre`], using `matcher`'s
    /// exact underlying compiled regex directly (avoiding redundant recompilation and preserving
    /// both `Matcher::new` and `Matcher::remote_read` octal/Unicode semantics).
    pub fn from_matcher(matcher: &Matcher) -> Result<Option<Self>> {
        match matcher.op {
            Op::Re | Op::Nre => {
                let pat_str = std::str::from_utf8(&matcher.value)
                    .map_err(|_| Error::invalid("regex is not valid UTF-8"))?;
                let backend = CompiledRegexBackend::MatcherRef(matcher.clone());
                let matches_empty = backend.is_match(b"");
                let kind = analyze_regex_plan_with(pat_str, |v| backend.is_match(v));
                Ok(Some(Self {
                    kind,
                    matches_empty,
                    backend,
                }))
            }
            Op::Eq | Op::Ne => Ok(None),
        }
    }

    /// Extracted lookup strategy.
    pub fn kind(&self) -> &RegexPlanKind {
        &self.kind
    }

    /// Whether the underlying anchored regex matches `b""`.
    pub fn matches_empty(&self) -> bool {
        self.matches_empty
    }

    /// Evaluates the full anchored regex against `value`.
    #[inline]
    pub fn is_match(&self, value: &[u8]) -> bool {
        self.backend.is_match(value)
    }
}

fn translate_prometheus_escapes(pattern: &str) -> String {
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
                while let Some(c) = chars.next() {
                    if c == '\\' && chars.peek() == Some(&'E') {
                        chars.next();
                        break;
                    }
                    literal.push(c);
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

#[derive(Clone, Debug)]
enum ReAst {
    Empty,
    Literal(Vec<u8>),
    CharSet(Vec<Vec<u8>>),
    Wildcard,
    Concat(Vec<ReAst>),
    Alt(Vec<ReAst>),
    Repeat {
        sub: Box<ReAst>,
        min: usize,
        max: Option<usize>,
    },
}

fn skip_char_class_slice(chars: &[char], pos: &mut usize) -> bool {
    if chars.get(*pos) == Some(&'^') {
        *pos += 1;
    }
    let mut first = true;
    while *pos < chars.len() {
        let ch = chars[*pos];
        *pos += 1;
        if ch == ']' && !first {
            return true;
        }
        first = false;
        if ch == '\\' {
            if *pos >= chars.len() {
                return false;
            }
            if chars[*pos] == 'Q' {
                *pos += 1;
                while *pos < chars.len() {
                    let qc = chars[*pos];
                    *pos += 1;
                    if qc == '\\' && chars.get(*pos) == Some(&'E') {
                        *pos += 1;
                        break;
                    }
                }
            } else {
                *pos += 1;
            }
            continue;
        }
        if ch == '[' {
            if try_skip_posix_class_slice(chars, pos) {
                continue;
            }
            if !skip_char_class_slice(chars, pos) {
                return false;
            }
        }
    }
    false
}

fn try_skip_posix_class_slice(chars: &[char], pos: &mut usize) -> bool {
    if chars.get(*pos) != Some(&':') {
        return false;
    }
    let mut scan = *pos + 1;
    if chars.get(scan) == Some(&'^') {
        scan += 1;
    }
    let name_start = scan;
    while let Some(&c) = chars.get(scan) {
        if c.is_ascii_alphabetic() {
            scan += 1;
        } else {
            break;
        }
    }
    if scan > name_start && chars.get(scan) == Some(&':') && chars.get(scan + 1) == Some(&']') {
        *pos = scan + 2;
        true
    } else {
        false
    }
}

fn has_inline_flag_or_special_group(pat: &str) -> bool {
    let chars: Vec<char> = pat.chars().collect();
    let mut pos = 0usize;
    while pos < chars.len() {
        let ch = chars[pos];
        pos += 1;
        if ch == '\\' {
            if chars.get(pos) == Some(&'Q') {
                pos += 1;
                while pos < chars.len() {
                    let c = chars[pos];
                    pos += 1;
                    if c == '\\' && chars.get(pos) == Some(&'E') {
                        pos += 1;
                        break;
                    }
                }
            } else if pos < chars.len() {
                pos += 1;
            }
            continue;
        }
        if ch == '[' {
            if !skip_char_class_slice(&chars, &mut pos) {
                return true;
            }
            continue;
        }
        if ch == '(' && chars.get(pos) == Some(&'?') {
            pos += 1;
            if chars.get(pos) != Some(&':') {
                return true;
            }
            pos += 1;
        }
    }
    false
}

struct ReParser<'a> {
    chars: Vec<char>,
    pos: usize,
    _raw: &'a str,
}

impl<'a> ReParser<'a> {
    fn new(s: &'a str) -> Self {
        Self {
            chars: s.chars().collect(),
            pos: 0,
            _raw: s,
        }
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn next_char(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += 1;
        Some(ch)
    }

    fn parse_top(&mut self) -> Option<ReAst> {
        let ast = self.parse_alt(true)?;
        if self.pos != self.chars.len() {
            return None;
        }
        Some(ast)
    }

    fn parse_alt(&mut self, top_level: bool) -> Option<ReAst> {
        let mut branches = Vec::new();
        loop {
            branches.push(self.parse_concat(top_level)?);
            if self.peek() == Some('|') {
                self.pos += 1;
            } else {
                break;
            }
        }
        if branches.len() == 1 {
            branches.pop()
        } else {
            Some(ReAst::Alt(branches))
        }
    }

    fn parse_concat(&mut self, top_level: bool) -> Option<ReAst> {
        let mut items = Vec::new();
        while let Some(ch) = self.peek() {
            if ch == '|' || ch == ')' {
                break;
            }
            if ch == '^' {
                self.pos += 1;
                if top_level && items.is_empty() {
                    continue;
                }
                return Some(ReAst::Wildcard);
            }
            if ch == '$' {
                self.pos += 1;
                let at_branch_end = matches!(self.peek(), None | Some('|') | Some(')'));
                if top_level && at_branch_end {
                    continue;
                }
                return Some(ReAst::Wildcard);
            }
            // CP-1: `\Q...\E` expands as an ungrouped sequence of individual `char` atoms so a
            // trailing quantifier (`?`, `*`, `+`, `{m,n}`) binds strictly to the final character
            // (matching RE2 / `regex::escape` semantics, e.g. `\Qabc\E?` == `abc?`).
            if ch == '\\' && self.chars.get(self.pos + 1) == Some(&'Q') {
                self.pos += 2;
                let mut qchars: Vec<char> = Vec::new();
                while let Some(qc) = self.next_char() {
                    if qc == '\\' && self.peek() == Some('E') {
                        self.pos += 1;
                        break;
                    }
                    qchars.push(qc);
                }
                if let Some(last_c) = qchars.pop() {
                    for prefix_c in qchars {
                        let mut tmp = [0u8; 4];
                        items.push(ReAst::Literal(
                            prefix_c.encode_utf8(&mut tmp).as_bytes().to_vec(),
                        ));
                    }
                    let mut tmp = [0u8; 4];
                    let last_atom =
                        ReAst::Literal(last_c.encode_utf8(&mut tmp).as_bytes().to_vec());
                    let quantified = self.parse_quantifier(last_atom)?;
                    items.push(quantified);
                } else if matches!(self.peek(), Some('*' | '+' | '?' | '{')) {
                    // Empty `\Q\E` directly followed by a quantifier: degrade conservatively.
                    return None;
                }
                continue;
            }
            let atom = self.parse_atom()?;
            let quantified = self.parse_quantifier(atom)?;
            items.push(quantified);
        }
        match items.len() {
            0 => Some(ReAst::Empty),
            1 => items.pop(),
            _ => Some(ReAst::Concat(items)),
        }
    }

    fn parse_atom(&mut self) -> Option<ReAst> {
        let ch = self.next_char()?;
        match ch {
            '.' => Some(ReAst::Wildcard),
            '(' => {
                if self.peek() == Some('?') {
                    self.pos += 1;
                    if self.next_char() != Some(':') {
                        return None;
                    }
                }
                let inner = self.parse_alt(false)?;
                if self.next_char() != Some(')') {
                    return None;
                }
                Some(inner)
            }
            '[' => self.parse_char_class(),
            '\\' => self.parse_escape(),
            '*' | '+' | '?' | '{' | ')' => None,
            plain => {
                let mut tmp = [0u8; 4];
                Some(ReAst::Literal(
                    plain.encode_utf8(&mut tmp).as_bytes().to_vec(),
                ))
            }
        }
    }

    fn parse_escape(&mut self) -> Option<ReAst> {
        let esc = self.next_char()?;
        match esc {
            'n' => Some(ReAst::Literal(vec![b'\n'])),
            'r' => Some(ReAst::Literal(vec![b'\r'])),
            't' => Some(ReAst::Literal(vec![b'\t'])),
            'f' => Some(ReAst::Literal(vec![0x0c])),
            'v' => Some(ReAst::Literal(vec![0x0b])),
            'a' => Some(ReAst::Literal(vec![0x07])),
            '0'..='7' => {
                // CP-3: Consume up to 2 additional octal digits (`\0`..`\777`) so trailing digits
                // are not misparsed as standalone literals, and degrade conservatively to Wildcard.
                for _ in 0..2 {
                    if matches!(self.peek(), Some('0'..='7')) {
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
                Some(ReAst::Wildcard)
            }
            'x' | 'u' | 'U' | 'p' | 'P' => {
                if self.peek() == Some('{') {
                    self.pos += 1;
                    while let Some(c) = self.next_char() {
                        if c == '}' {
                            break;
                        }
                    }
                } else {
                    let max_hex = match esc {
                        'x' => 2,
                        'u' => 4,
                        'U' => 8,
                        _ => 1,
                    };
                    for _ in 0..max_hex {
                        if self.peek().is_some_and(|c| c.is_ascii_alphanumeric()) {
                            self.pos += 1;
                        } else {
                            break;
                        }
                    }
                }
                Some(ReAst::Wildcard)
            }
            c if !c.is_ascii_alphanumeric() => {
                let mut tmp = [0u8; 4];
                Some(ReAst::Literal(c.encode_utf8(&mut tmp).as_bytes().to_vec()))
            }
            _ => Some(ReAst::Wildcard),
        }
    }

    fn parse_char_class(&mut self) -> Option<ReAst> {
        // CP-2: First advance `self.pos` to the exact matching outer `']'` using the full
        // nested/POSIX/leading-`']'` scanner so `self.pos` can never desynchronize on `[a[b]]`,
        // `[^]a]`, `[]a]`, or set operators `&&` / `--` / `~~`.
        let body_start = self.pos;
        if !skip_char_class_slice(&self.chars, &mut self.pos) {
            return None;
        }
        let body = &self.chars[body_start..self.pos - 1];
        if body.is_empty() || body.first() == Some(&'^') {
            return Some(ReAst::Wildcard);
        }

        // Pre-scan `body` for any unescaped nested `[` (including POSIX `[:...:]`) or Rust `regex`
        // set operators (`&&`, `--`, `~~`), degrading conservatively to `Wildcard` even if an
        // operator interacts with a range dash (e.g. `[a-&&b]` or `[--a]`).
        let mut scan_i = 0usize;
        while scan_i < body.len() {
            let c = body[scan_i];
            if c == '\\' {
                scan_i += 1;
                let esc = *body.get(scan_i)?;
                if esc == 'Q' {
                    return Some(ReAst::Wildcard);
                }
                scan_i += 1;
                continue;
            }
            if c == '['
                || (c == '&' && body.get(scan_i + 1) == Some(&'&'))
                || (c == '-' && body.get(scan_i + 1) == Some(&'-'))
                || (c == '~' && body.get(scan_i + 1) == Some(&'~'))
            {
                return Some(ReAst::Wildcard);
            }
            scan_i += 1;
        }

        let mut members: BTreeSet<char> = BTreeSet::new();
        let mut idx = 0usize;
        while idx < body.len() {
            let ch = body[idx];
            let start_c = if ch == '\\' {
                idx += 1;
                let e = *body.get(idx)?;
                idx += 1;
                match e {
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    'f' => '\x0c',
                    'v' => '\x0b',
                    'a' => '\x07',
                    c if !c.is_ascii_alphanumeric() => c,
                    _ => return Some(ReAst::Wildcard),
                }
            } else {
                idx += 1;
                ch
            };

            // Range `start_c - end_c` (unless `-` is at the very end of `body`).
            if body.get(idx) == Some(&'-') && idx + 1 < body.len() {
                idx += 1;
                let raw_end = body[idx];
                let end_c = if raw_end == '\\' {
                    idx += 1;
                    let e = *body.get(idx)?;
                    idx += 1;
                    match e {
                        'n' => '\n',
                        'r' => '\r',
                        't' => '\t',
                        'f' => '\x0c',
                        'v' => '\x0b',
                        'a' => '\x07',
                        c if !c.is_ascii_alphanumeric() => c,
                        _ => return Some(ReAst::Wildcard),
                    }
                } else {
                    idx += 1;
                    raw_end
                };
                if end_c < start_c
                    || (u32::from(end_c) - u32::from(start_c)) as usize > MAX_CLASS_EXPANSION
                {
                    return Some(ReAst::Wildcard);
                }
                for code in u32::from(start_c)..=u32::from(end_c) {
                    if let Some(rc) = char::from_u32(code) {
                        members.insert(rc);
                    }
                }
            } else {
                members.insert(start_c);
            }

            if members.len() > MAX_CLASS_EXPANSION {
                return Some(ReAst::Wildcard);
            }
        }

        if members.is_empty() {
            return Some(ReAst::Wildcard);
        }
        let encoded = members
            .into_iter()
            .map(|c| {
                let mut tmp = [0u8; 4];
                c.encode_utf8(&mut tmp).as_bytes().to_vec()
            })
            .collect();
        Some(ReAst::CharSet(encoded))
    }

    fn parse_quantifier(&mut self, atom: ReAst) -> Option<ReAst> {
        let (min, max) = match self.peek() {
            Some('*') => {
                self.pos += 1;
                (0, None)
            }
            Some('+') => {
                self.pos += 1;
                (1, None)
            }
            Some('?') => {
                self.pos += 1;
                (0, Some(1))
            }
            Some('{') => {
                let save = self.pos;
                self.pos += 1;
                let Some(min_v) = self.parse_uint() else {
                    self.pos = save;
                    return Some(atom);
                };
                let max_v = if self.peek() == Some(',') {
                    self.pos += 1;
                    if self.peek() == Some('}') {
                        None
                    } else {
                        Some(self.parse_uint()?)
                    }
                } else {
                    Some(min_v)
                };
                if self.next_char() != Some('}') {
                    return None;
                }
                (min_v, max_v)
            }
            _ => return Some(atom),
        };
        // Skip optional non-greedy `?` modifier; anchored full-match set is identical!
        if self.peek() == Some('?') {
            self.pos += 1;
        }
        Some(ReAst::Repeat {
            sub: Box::new(atom),
            min,
            max,
        })
    }

    fn parse_uint(&mut self) -> Option<usize> {
        let start = self.pos;
        let mut val = 0usize;
        while let Some(d) = self.peek().and_then(|c| c.to_digit(10)) {
            self.pos += 1;
            val = val.checked_mul(10)?.checked_add(d as usize)?;
        }
        (self.pos > start).then_some(val)
    }
}

fn try_expand_exact(ast: &ReAst, limit: usize) -> Option<Vec<Vec<u8>>> {
    match ast {
        ReAst::Empty => Some(vec![Vec::new()]),
        ReAst::Literal(b) => Some(vec![b.clone()]),
        ReAst::CharSet(opts) => (opts.len() <= limit).then(|| opts.clone()),
        ReAst::Wildcard => None,
        ReAst::Alt(branches) => {
            let mut set = BTreeSet::new();
            for br in branches {
                for item in try_expand_exact(br, limit)? {
                    set.insert(item);
                    if set.len() > limit {
                        return None;
                    }
                }
            }
            Some(set.into_iter().collect())
        }
        ReAst::Concat(parts) => {
            let mut acc = vec![Vec::new()];
            for part in parts {
                let sub = try_expand_exact(part, limit)?;
                let next_len = acc.len().checked_mul(sub.len())?;
                if next_len > limit {
                    return None;
                }
                let mut next = Vec::with_capacity(next_len);
                for prefix in &acc {
                    for suffix in &sub {
                        let mut combined = Vec::with_capacity(prefix.len() + suffix.len());
                        combined.extend_from_slice(prefix);
                        combined.extend_from_slice(suffix);
                        next.push(combined);
                    }
                }
                acc = next;
            }
            if acc.len() > limit {
                return None;
            }
            let dedup: BTreeSet<Vec<u8>> = acc.into_iter().collect();
            Some(dedup.into_iter().collect())
        }
        ReAst::Repeat { sub, min, max } => {
            let max_v = (*max)?;
            if max_v > MAX_REPEAT_EXPANSION || *min > max_v {
                return None;
            }
            let unit = try_expand_exact(sub, limit)?;
            let mut set = BTreeSet::new();
            for reps in *min..=max_v {
                let mut cur = vec![Vec::new()];
                for _ in 0..reps {
                    let nlen = cur.len().checked_mul(unit.len())?;
                    if nlen > limit {
                        return None;
                    }
                    let mut next = Vec::with_capacity(nlen);
                    for a in &cur {
                        for b in &unit {
                            let mut c = Vec::with_capacity(a.len() + b.len());
                            c.extend_from_slice(a);
                            c.extend_from_slice(b);
                            next.push(c);
                        }
                    }
                    cur = next;
                }
                for item in cur {
                    set.insert(item);
                    if set.len() > limit {
                        return None;
                    }
                }
            }
            Some(set.into_iter().collect())
        }
    }
}

fn longest_common_prefix(a: &[u8], b: &[u8]) -> Vec<u8> {
    let n = a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count();
    a[..n].to_vec()
}

fn extract_mandatory_prefix(ast: &ReAst) -> (Vec<u8>, bool) {
    match ast {
        ReAst::Empty => (Vec::new(), true),
        ReAst::Literal(b) => (b.clone(), true),
        ReAst::CharSet(opts) => {
            let Some(first) = opts.first() else {
                return (Vec::new(), false);
            };
            let mut lcp = first.clone();
            for other in &opts[1..] {
                lcp = longest_common_prefix(&lcp, other);
            }
            let exact = opts.len() == 1;
            (lcp, exact)
        }
        ReAst::Wildcard => (Vec::new(), false),
        ReAst::Concat(parts) => {
            let mut prefix = Vec::new();
            for p in parts {
                let (sub_p, sub_exact) = extract_mandatory_prefix(p);
                prefix.extend_from_slice(&sub_p);
                if !sub_exact {
                    return (prefix, false);
                }
            }
            (prefix, true)
        }
        ReAst::Alt(branches) => {
            let Some(first) = branches.first() else {
                return (Vec::new(), false);
            };
            let (mut common, mut all_exact) = extract_mandatory_prefix(first);
            let first_len = common.len();
            let mut same_len = true;
            for br in &branches[1..] {
                let (bp, bexact) = extract_mandatory_prefix(br);
                if bp.len() != first_len || bp != common {
                    same_len = false;
                }
                common = longest_common_prefix(&common, &bp);
                all_exact &= bexact;
            }
            (common, all_exact && same_len)
        }
        ReAst::Repeat { sub, min, max } => {
            if *min == 0 {
                return (Vec::new(), *max == Some(0));
            }
            let (sub_p, sub_exact) = extract_mandatory_prefix(sub);
            if sub_exact {
                let reps = (*min).min(64);
                let mut out = Vec::with_capacity(sub_p.len() * reps);
                for _ in 0..reps {
                    out.extend_from_slice(&sub_p);
                }
                (out, *min <= 64 && *max == Some(*min))
            } else {
                (sub_p, false)
            }
        }
    }
}

fn analyze_regex_plan(pat_str: &str, compiled: &regex::bytes::Regex) -> RegexPlanKind {
    analyze_regex_plan_with(pat_str, |v| compiled.is_match(v))
}

fn analyze_regex_plan_with(
    pat_str: &str,
    mut is_match_fn: impl FnMut(&[u8]) -> bool,
) -> RegexPlanKind {
    if has_inline_flag_or_special_group(pat_str) {
        return RegexPlanKind::LabelNameScan;
    }
    let Some(ast) = ReParser::new(pat_str).parse_top() else {
        return RegexPlanKind::LabelNameScan;
    };

    if let Some(expanded) = try_expand_exact(&ast, MAX_MULTI_LITERAL_BRANCHES) {
        // Filter through `is_match_fn` and drop `b""` (since canonical stored values are
        // always non-empty; `matches_empty` handles absent-label semantics separately).
        let non_empty: Vec<Vec<u8>> = expanded
            .into_iter()
            .filter(|v| !v.is_empty() && is_match_fn(v))
            .collect();
        return match non_empty.len() {
            0 => RegexPlanKind::MultiLiteral(Vec::new()),
            1 => RegexPlanKind::ExactLiteral(non_empty.into_iter().next().unwrap_or_default()),
            _ => RegexPlanKind::MultiLiteral(non_empty),
        };
    }

    let (prefix, _) = extract_mandatory_prefix(&ast);
    if !prefix.is_empty() {
        RegexPlanKind::PrefixRange { prefix }
    } else {
        RegexPlanKind::LabelNameScan
    }
}

/// Computes the exclusive lexicographical upper bound `upper` for `v.starts_with(prefix)`,
/// or `None` if `prefix` consists solely of `0xff` bytes.
pub fn next_byte_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut out = prefix.to_vec();
    while let Some(last) = out.pop() {
        if last < 0xff {
            out.push(last + 1);
            return Some(out);
        }
    }
    None
}

// ============================================================================
// 2. BoundedPostingsCache: Strict Byte-Bounded Clock Cache (Scope-Isolated)
// ============================================================================

/// Scope-isolated cache key for a single `RoaringBitmap` posting list in a sealed `HWTPOST1` segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PostingCacheKey {
    pub scope_id: u32,
    pub window_id: i64,
    pub segment_gen: u64,
    pub term_idx: u32,
}

/// Telemetry snapshot of [`BoundedPostingsCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PostingsCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
    pub bypasses: u64,
    pub used_bytes: usize,
    pub max_cache_bytes: usize,
    pub cached_entries: usize,
}

struct CacheSlot {
    bitmap: Arc<RoaringBitmap>,
    charge_bytes: usize,
    referenced: bool,
}

struct CacheInner {
    map: HashMap<PostingCacheKey, CacheSlot>,
    clock_ring: VecDeque<PostingCacheKey>,
    used_bytes: usize,
    hits: u64,
    misses: u64,
    inserts: u64,
    evictions: u64,
    bypasses: u64,
}

/// Strict byte-bounded Clock (second-chance) cache over on-disk `HWTPOST1` `RoaringBitmap`s.
pub struct BoundedPostingsCache {
    max_cache_bytes: usize,
    inner: Mutex<CacheInner>,
}

impl BoundedPostingsCache {
    /// Creates a [`BoundedPostingsCache`] enforcing `used_bytes() <= max_cache_bytes` at all times.
    pub fn new(max_cache_bytes: usize) -> Self {
        Self {
            max_cache_bytes,
            inner: Mutex::new(CacheInner {
                map: HashMap::new(),
                clock_ring: VecDeque::new(),
                used_bytes: 0,
                hits: 0,
                misses: 0,
                inserts: 0,
                evictions: 0,
                bypasses: 0,
            }),
        }
    }

    /// Configured maximum cache budget in bytes.
    pub fn max_cache_bytes(&self) -> usize {
        self.max_cache_bytes
    }

    /// Current charged bytes in cache (`<= max_cache_bytes()`).
    pub fn used_bytes(&self) -> usize {
        self.inner.lock().used_bytes
    }

    /// Snapshot of cache hit/miss/eviction metrics and byte usage.
    pub fn stats(&self) -> PostingsCacheStats {
        let g = self.inner.lock();
        PostingsCacheStats {
            hits: g.hits,
            misses: g.misses,
            inserts: g.inserts,
            evictions: g.evictions,
            bypasses: g.bypasses,
            used_bytes: g.used_bytes,
            max_cache_bytes: self.max_cache_bytes,
            cached_entries: g.map.len(),
        }
    }

    /// Computes the byte charge for one cached `RoaringBitmap` entry.
    pub fn entry_charge_bytes(bitmap: &RoaringBitmap) -> usize {
        bitmap.serialized_size() + std::mem::size_of::<PostingCacheKey>() + 32
    }

    /// Looks up `key`, setting its Clock second-chance reference bit on hit.
    pub fn get(&self, key: PostingCacheKey) -> Option<Arc<RoaringBitmap>> {
        let mut g = self.inner.lock();
        if let Some(slot) = g.map.get_mut(&key) {
            slot.referenced = true;
            let bm = slot.bitmap.clone();
            g.hits += 1;
            Some(bm)
        } else {
            g.misses += 1;
            None
        }
    }

    /// Inserts `bitmap` under `key`, evicting unreferenced Clock entries until
    /// `used_bytes + charge <= max_cache_bytes` (or bypassing insertion if `charge > max_cache_bytes`).
    pub fn insert(&self, key: PostingCacheKey, bitmap: Arc<RoaringBitmap>) {
        let charge = Self::entry_charge_bytes(&bitmap);
        let mut g = self.inner.lock();

        if charge > self.max_cache_bytes {
            g.bypasses += 1;
            return;
        }
        if let Some(existing) = g.map.get_mut(&key) {
            existing.referenced = true;
            return;
        }

        while g.used_bytes + charge > self.max_cache_bytes {
            let Some(victim_key) = g.clock_ring.pop_front() else {
                break;
            };
            let give_second_chance = g.map.get(&victim_key).is_some_and(|slot| slot.referenced);
            if give_second_chance {
                if let Some(slot) = g.map.get_mut(&victim_key) {
                    slot.referenced = false;
                }
                g.clock_ring.push_back(victim_key);
            } else if let Some(removed) = g.map.remove(&victim_key) {
                g.used_bytes = g.used_bytes.saturating_sub(removed.charge_bytes);
                g.evictions += 1;
            }
        }

        g.map.insert(
            key,
            CacheSlot {
                bitmap,
                charge_bytes: charge,
                referenced: true,
            },
        );
        g.clock_ring.push_back(key);
        g.used_bytes += charge;
        g.inserts += 1;
    }

    /// Purges all cached postings belonging to `scope_id` without affecting sibling scopes.
    pub fn invalidate_scope(&self, scope_id: u32) {
        let mut g = self.inner.lock();
        let mut freed = 0usize;
        g.map.retain(|k, slot| {
            if k.scope_id == scope_id {
                freed += slot.charge_bytes;
                false
            } else {
                true
            }
        });
        g.clock_ring.retain(|k| k.scope_id != scope_id);
        g.used_bytes = g.used_bytes.saturating_sub(freed);
    }

    /// Clears all cached entries.
    pub fn clear(&self) {
        let mut g = self.inner.lock();
        g.map.clear();
        g.clock_ring.clear();
        g.used_bytes = 0;
    }
}

// ============================================================================
// 3. ChunkedPostingsIndex: Hot Windows + Sealed HWTPOST1 Segments
// ============================================================================

/// Configuration for [`ChunkedPostingsIndex`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkedPostingsConfig {
    /// Duration of one logical time window in milliseconds (must be `> 0`).
    pub window_span_ms: i64,
    /// Strict byte budget for [`BoundedPostingsCache`].
    pub max_cache_bytes: usize,
}

impl Default for ChunkedPostingsConfig {
    fn default() -> Self {
        Self {
            window_span_ms: 2 * 3_600 * 1_000, // 2 hours
            max_cache_bytes: 16 << 20,         // 16 MiB
        }
    }
}

impl ChunkedPostingsConfig {
    fn validate(self) -> Result<()> {
        if self.window_span_ms <= 0 {
            return Err(Error::invalid("window_span_ms must be > 0"));
        }
        Ok(())
    }
}

/// Per-query execution metrics returned by [`ChunkedPostingsIndex::select_window_with_stats`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WindowSelectStats {
    pub was_hot_window: bool,
    pub terms_inspected: usize,
    pub bitmap_cache_hits: usize,
    pub bitmap_pread_loads: usize,
    pub regex_plans: Vec<RegexPlanKind>,
}

/// Summary of sealing a `(scope_id, window_id)` hot window into an immutable `HWTPOST1` segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealedWindowInfo {
    pub scope_id: u32,
    pub window_id: i64,
    pub segment_gen: u64,
    pub file_size: u64,
    pub series_count: u32,
    pub term_count: u32,
}

#[derive(Debug, Default)]
struct HotWindowPostings {
    series_to_ord: BTreeMap<SeriesId, u32>,
    ord_to_series: Vec<SeriesId>,
    /// `label_name -> (label_value -> RoaringBitmap<u32 ord>)`
    terms: BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, RoaringBitmap>>,
}

impl HotWindowPostings {
    fn insert_series(&mut self, series_id: SeriesId, canon_labels: &[Label<'_>]) -> Result<u32> {
        if let Some(&ord) = self.series_to_ord.get(&series_id) {
            return Ok(ord);
        }
        let ord = u32::try_from(self.ord_to_series.len())
            .map_err(|_| Error::invalid("hot window series count exceeds u32::MAX"))?;
        self.ord_to_series.push(series_id);
        self.series_to_ord.insert(series_id, ord);
        for &(n, v) in canon_labels {
            self.terms
                .entry(n.to_vec())
                .or_default()
                .entry(v.to_vec())
                .or_default()
                .insert(ord);
        }
        Ok(ord)
    }

    fn resident_bytes(&self) -> usize {
        let series_bytes = self.ord_to_series.capacity() * std::mem::size_of::<SeriesId>()
            + self.series_to_ord.len()
                * (std::mem::size_of::<SeriesId>() + std::mem::size_of::<u32>() + 16);
        let mut terms_bytes = 0usize;
        for (name, vmap) in &self.terms {
            terms_bytes += name.capacity() + 32;
            for (val, bm) in vmap {
                terms_bytes += val.capacity() + bm.serialized_size() + 32;
            }
        }
        series_bytes + terms_bytes
    }

    fn select_series(&self, matchers: &[Matcher]) -> Result<(Vec<SeriesId>, WindowSelectStats)> {
        if !matchers.iter().any(|m| !m.matches(b"")) {
            return Err(Error::invalid(
                "selector must contain a matcher that does not match the empty string",
            ));
        }
        let mut stats = WindowSelectStats {
            was_hot_window: true,
            ..WindowSelectStats::default()
        };
        if self.ord_to_series.is_empty() {
            return Ok((Vec::new(), stats));
        }

        let mut all_ords = RoaringBitmap::new();
        all_ords.insert_range(0..self.ord_to_series.len() as u32);

        let mut sets: Vec<(bool, RoaringBitmap)> = Vec::with_capacity(matchers.len());
        for m in matchers {
            let plan_opt = RegexMatcherPlan::from_matcher(m)?;
            if let Some(ref p) = plan_opt {
                stats.regex_plans.push(p.kind().clone());
            }
            let (positive, bm) = eval_hot_matcher(&self.terms, m, plan_opt.as_ref(), &mut stats);
            sets.push((positive, bm));
        }

        sets.sort_by_key(|(pos, b)| (!*pos, b.len()));
        let mut acc: Option<RoaringBitmap> = None;
        for (positive, b) in sets {
            acc = Some(match (acc, positive) {
                (None, true) => b,
                (Some(a), true) => a & b,
                (Some(a), false) => a - b,
                (None, false) => &all_ords - b,
            });
            if acc.as_ref().is_some_and(RoaringBitmap::is_empty) {
                break;
            }
        }
        let final_bm = acc.unwrap_or(all_ords);
        let mut out = Vec::with_capacity(final_bm.len() as usize);
        for ord in final_bm {
            if let Some(&sid) = self.ord_to_series.get(ord as usize) {
                out.push(sid);
            }
        }
        out.sort_unstable();
        Ok((out, stats))
    }
}

fn eval_hot_matcher(
    terms: &BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, RoaringBitmap>>,
    m: &Matcher,
    plan: Option<&RegexMatcherPlan>,
    stats: &mut WindowSelectStats,
) -> (bool, RoaringBitmap) {
    let Some(vmap) = terms.get(&m.name) else {
        return (!m.matches(b""), RoaringBitmap::new());
    };

    if m.matches(b"") {
        // Complement strategy: find `without_match = { series with label m.name where !m.matches(v) }`.
        let without = match (m.op, plan) {
            (Op::Ne, _) => {
                stats.terms_inspected += usize::from(vmap.contains_key(&m.value));
                vmap.get(&m.value).cloned().unwrap_or_default()
            }
            (Op::Nre, Some(re_plan)) => {
                eval_hot_regex_plan(vmap, re_plan, |v| !m.matches(v), stats)
            }
            (Op::Eq, _) => {
                // `m.value` is `b""`, so every stored non-empty value fails `m.matches(v)`.
                let mut u = RoaringBitmap::new();
                for bm in vmap.values() {
                    stats.terms_inspected += 1;
                    u |= bm;
                }
                u
            }
            (Op::Re, _) => {
                let mut u = RoaringBitmap::new();
                for (v, bm) in vmap {
                    stats.terms_inspected += 1;
                    if !m.matches(v) {
                        u |= bm;
                    }
                }
                u
            }
            (Op::Nre, None) => RoaringBitmap::new(),
        };
        (false, without)
    } else {
        let with = match (m.op, plan) {
            (Op::Eq, _) => {
                stats.terms_inspected += usize::from(vmap.contains_key(&m.value));
                vmap.get(&m.value).cloned().unwrap_or_default()
            }
            (Op::Ne, _) => {
                // `m.value == b""`, so every series possessing `m.name` matches.
                let mut u = RoaringBitmap::new();
                for bm in vmap.values() {
                    stats.terms_inspected += 1;
                    u |= bm;
                }
                u
            }
            (Op::Re, Some(re_plan)) => eval_hot_regex_plan(vmap, re_plan, |v| m.matches(v), stats),
            (Op::Nre, _) => {
                let mut u = RoaringBitmap::new();
                for (v, bm) in vmap {
                    stats.terms_inspected += 1;
                    if m.matches(v) {
                        u |= bm;
                    }
                }
                u
            }
            (Op::Re, None) => RoaringBitmap::new(),
        };
        (true, with)
    }
}

fn eval_hot_regex_plan(
    vmap: &BTreeMap<Vec<u8>, RoaringBitmap>,
    plan: &RegexMatcherPlan,
    mut raw_re_match: impl FnMut(&[u8]) -> bool,
    stats: &mut WindowSelectStats,
) -> RoaringBitmap {
    let mut acc = RoaringBitmap::new();
    match plan.kind() {
        RegexPlanKind::ExactLiteral(lit) => {
            if let Some(bm) = vmap.get(lit) {
                stats.terms_inspected += 1;
                acc |= bm;
            }
        }
        RegexPlanKind::MultiLiteral(lits) => {
            for lit in lits {
                if let Some(bm) = vmap.get(lit) {
                    stats.terms_inspected += 1;
                    acc |= bm;
                }
            }
        }
        RegexPlanKind::PrefixRange { prefix } => {
            if let Some(upper) = next_byte_prefix(prefix) {
                for (v, bm) in vmap.range(prefix.clone()..upper) {
                    stats.terms_inspected += 1;
                    if raw_re_match(v) {
                        acc |= bm;
                    }
                }
            } else {
                for (v, bm) in vmap.range(prefix.clone()..) {
                    stats.terms_inspected += 1;
                    if raw_re_match(v) {
                        acc |= bm;
                    }
                }
            }
        }
        RegexPlanKind::LabelNameScan => {
            for (v, bm) in vmap {
                stats.terms_inspected += 1;
                if raw_re_match(v) {
                    acc |= bm;
                }
            }
        }
    }
    acc
}

/// Compact 64-byte descriptor for a sealed on-disk `HWTPOST1` segment (no posting payloads or
/// dictionary strings held permanently in memory).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SealedSegmentMeta {
    scope_id: u32,
    window_id: i64,
    window_start_ms: i64,
    window_end_ms: i64,
    segment_gen: u64,
    file_size: u64,
    series_count: u32,
    term_count: u32,
}

/// CP-4: Cached read-only file handle + compact label-name range directory for a sealed `HWTPOST1`
/// segment. Queries clone `Arc<Fl>` under `state.read()` and execute `pread` directly on the open
/// inode after releasing the lock — completely immune to concurrent `seal_window` `unlink` races.
struct SealedSegmentEntry<Fl> {
    meta: SealedSegmentMeta,
    file: Arc<Fl>,
    dirs: Arc<ParsedSegmentDirs>,
}

impl<Fl> Clone for SealedSegmentEntry<Fl> {
    fn clone(&self) -> Self {
        Self {
            meta: self.meta,
            file: Arc::clone(&self.file),
            dirs: Arc::clone(&self.dirs),
        }
    }
}

struct PostingsState<Fl> {
    hot_windows: BTreeMap<(u32, i64), HotWindowPostings>,
    sealed_segments: BTreeMap<(u32, i64), SealedSegmentEntry<Fl>>,
    manifest_gen: u64,
    failed: Option<Arc<str>>,
}

/// Time-chunked `(scope_id, window_id)` postings manager with hot resident `RoaringBitmap`s,
/// immutable on-disk `HWTPOST1` segments, and [`BoundedPostingsCache`].
pub struct ChunkedPostingsIndex<F: Fs> {
    fs: F,
    dir: PathBuf,
    cfg: ChunkedPostingsConfig,
    cache: Arc<BoundedPostingsCache>,
    state: RwLock<PostingsState<F::File>>,
}

impl<F: Fs> ChunkedPostingsIndex<F> {
    /// Opens or initializes a [`ChunkedPostingsIndex`] in `dir`, validating `HWTPSMN1` (`MANIFEST`)
    /// and every referenced `HWTPOST1` segment, re-establishing durability barriers, and cleaning
    /// up any unreferenced temporary or superseded files.
    pub fn open(fs: F, dir: &Path, cfg: ChunkedPostingsConfig) -> Result<Self> {
        cfg.validate()?;
        ensure_dir_durable(&fs, dir).map_err(|e| {
            Error::io(
                format!("ensure ChunkedPostingsIndex dir {}", dir.display()),
                e,
            )
        })?;

        let entries = fs.read_dir(dir).map_err(|e| {
            Error::io(
                format!("list ChunkedPostingsIndex dir {}", dir.display()),
                e,
            )
        })?;

        let mut has_manifest = false;
        let mut dir_files = Vec::with_capacity(entries.len());
        for entry in entries {
            let name = entry
                .path
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| Error::corrupt("non-UTF-8 file in ChunkedPostingsIndex dir"))?
                .to_string();
            if name == MANIFEST_FILE_NAME {
                has_manifest = true;
            } else if !is_recognised_postings_file(&name) {
                return Err(Error::corrupt(format!(
                    "unrecognised file in ChunkedPostingsIndex dir: {}",
                    entry.path.display()
                )));
            }
            dir_files.push((name, entry.path));
        }

        let (manifest_gen, sealed_segments) = if has_manifest {
            let manifest_path = dir.join(MANIFEST_FILE_NAME);
            let parsed = read_postings_manifest(&fs, &manifest_path, cfg.window_span_ms)?;
            stabilize_manifest(&fs, &manifest_path).map_err(|e| {
                Error::io(
                    format!("stabilize HWTPSMN1 manifest {}", manifest_path.display()),
                    e,
                )
            })?;

            let mut referenced_names = BTreeSet::new();
            referenced_names.insert(MANIFEST_FILE_NAME.to_string());
            let mut opened_entries = BTreeMap::new();
            for (&key, meta) in &parsed.segments {
                let fname = seg_file_name(meta.scope_id, meta.window_id, meta.segment_gen);
                let fpath = dir.join(&fname);
                let file = fs.open(&fpath, Open::READ).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        Error::corrupt(format!(
                            "missing referenced HWTPOST1 segment {}",
                            fpath.display()
                        ))
                    } else {
                        Error::io(format!("open HWTPOST1 segment {}", fpath.display()), e)
                    }
                })?;
                let dirs = validate_postings_segment(&file, *meta)?;
                file.sync_all().map_err(|e| {
                    Error::io(format!("sync HWTPOST1 segment {}", fpath.display()), e)
                })?;
                referenced_names.insert(fname);
                opened_entries.insert(
                    key,
                    SealedSegmentEntry {
                        meta: *meta,
                        file: Arc::new(file),
                        dirs: Arc::new(dirs),
                    },
                );
            }

            let mut unlinked_any = false;
            for (name, path) in &dir_files {
                if !referenced_names.contains(name) {
                    fs.unlink(path).map_err(|e| {
                        Error::io(format!("remove orphan postings file {}", path.display()), e)
                    })?;
                    unlinked_any = true;
                }
            }
            if unlinked_any {
                fs.sync_dir(dir)
                    .map_err(|e| Error::io(format!("sync postings dir {}", dir.display()), e))?;
            }
            (parsed.generation, opened_entries)
        } else {
            let mut unlinked_any = false;
            for (_, path) in &dir_files {
                fs.unlink(path).map_err(|e| {
                    Error::io(
                        format!("remove pre-manifest postings file {}", path.display()),
                        e,
                    )
                })?;
                unlinked_any = true;
            }
            if unlinked_any {
                fs.sync_dir(dir)
                    .map_err(|e| Error::io(format!("sync postings dir {}", dir.display()), e))?;
            }
            (0, BTreeMap::new())
        };

        Ok(Self {
            fs,
            dir: dir.to_path_buf(),
            cfg,
            cache: Arc::new(BoundedPostingsCache::new(cfg.max_cache_bytes)),
            state: RwLock::new(PostingsState {
                hot_windows: BTreeMap::new(),
                sealed_segments,
                manifest_gen,
                failed: None,
            }),
        })
    }

    /// Maps `timestamp_ms` into its logical `window_id` (`div_euclid(window_span_ms)`).
    #[inline]
    pub fn window_id_for_timestamp(&self, timestamp_ms: i64) -> i64 {
        timestamp_ms.div_euclid(self.cfg.window_span_ms)
    }

    /// Half-open `[start_ms, end_ms)` interval for `window_id`.
    #[inline]
    pub fn window_bounds(&self, window_id: i64) -> (i64, i64) {
        let start = window_id.saturating_mul(self.cfg.window_span_ms);
        let end = start.saturating_add(self.cfg.window_span_ms);
        (start, end)
    }

    /// Reference to the shared [`BoundedPostingsCache`].
    pub fn cache(&self) -> &BoundedPostingsCache {
        &self.cache
    }

    /// Approximate resident bytes across hot windows, segment metadata/name-dirs, and [`BoundedPostingsCache`].
    pub fn resident_memory_bytes(&self) -> usize {
        let st = self.state.read();
        let hot_bytes: usize = st
            .hot_windows
            .values()
            .map(HotWindowPostings::resident_bytes)
            .sum();
        let meta_bytes: usize = st
            .sealed_segments
            .values()
            .map(|e| std::mem::size_of::<SealedSegmentEntry<F::File>>() + e.dirs.resident_bytes())
            .sum();
        hot_bytes + meta_bytes + self.cache.used_bytes()
    }

    /// Number of hot resident `(scope_id, window_id)` chunks currently in memory.
    pub fn hot_window_count(&self) -> usize {
        self.state.read().hot_windows.len()
    }

    /// Number of sealed on-disk `HWTPOST1` segments.
    pub fn sealed_segment_count(&self) -> usize {
        self.state.read().sealed_segments.len()
    }

    /// Records that `series_id` with `raw_labels` is active in `(scope_id, timestamp_ms)`'s window.
    pub fn record_series_at_timestamp(
        &self,
        scope_id: u32,
        timestamp_ms: i64,
        series_id: SeriesId,
        raw_labels: &[Label<'_>],
    ) -> Result<()> {
        let window_id = self.window_id_for_timestamp(timestamp_ms);
        self.record_series_in_window(scope_id, window_id, series_id, raw_labels)
    }

    /// Records that `series_id` with `raw_labels` is present in `(scope_id, window_id)`.
    pub fn record_series_in_window(
        &self,
        scope_id: u32,
        window_id: i64,
        series_id: SeriesId,
        raw_labels: &[Label<'_>],
    ) -> Result<()> {
        let _ = SeriesId::try_from_raw(series_id.0)
            .map_err(|_| Error::invalid("invalid SeriesId for postings window"))?;
        let mut canon = raw_labels.to_vec();
        canonicalize(&mut canon)?;

        let mut st = self.state.write();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }
        let hw = st.hot_windows.entry((scope_id, window_id)).or_default();
        hw.insert_series(series_id, &canon)?;
        Ok(())
    }

    /// Seals `(scope_id, window_id)` into an immutable `HWTPOST1` segment on disk (merging with an
    /// existing sealed segment for the same `(scope_id, window_id)` if late arrivals occurred),
    /// atomically updates `HWTPSMN1`, and releases the hot window's `RoaringBitmap`s from RAM.
    pub fn seal_window(&self, scope_id: u32, window_id: i64) -> Result<Option<SealedWindowInfo>> {
        let mut st = self.state.write();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }
        let Some(hot) = st.hot_windows.get(&(scope_id, window_id)) else {
            return Ok(None);
        };
        if hot.ord_to_series.is_empty() {
            st.hot_windows.remove(&(scope_id, window_id));
            return Ok(None);
        }

        let info = self.publish_sealed_batch_locked(&mut st, &[(scope_id, window_id)])?;
        Ok(info.into_iter().next())
    }

    /// Seals all hot windows across all `scope_id`s with `window_id < before_window_id` in a single
    /// atomic `HWTPSMN1` manifest publication.
    pub fn seal_windows_before(&self, before_window_id: i64) -> Result<Vec<SealedWindowInfo>> {
        let mut st = self.state.write();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }
        let targets: Vec<(u32, i64)> = st
            .hot_windows
            .keys()
            .copied()
            .filter(|&(_, wid)| wid < before_window_id)
            .collect();
        if targets.is_empty() {
            return Ok(Vec::new());
        }
        self.publish_sealed_batch_locked(&mut st, &targets)
    }

    fn publish_sealed_batch_locked(
        &self,
        st: &mut PostingsState<F::File>,
        targets: &[(u32, i64)],
    ) -> Result<Vec<SealedWindowInfo>> {
        let next_gen = st
            .manifest_gen
            .checked_add(1)
            .ok_or_else(|| Error::corrupt("HWTPSMN1 generation overflow"))?;

        let mut next_segments = st.sealed_segments.clone();
        let mut superseded_files = Vec::new();
        let mut out_infos = Vec::with_capacity(targets.len());

        let io_res = (|| -> Result<()> {
            for &(scope_id, window_id) in targets {
                let Some(hot) = st.hot_windows.get(&(scope_id, window_id)) else {
                    continue;
                };
                if hot.ord_to_series.is_empty() {
                    continue;
                }

                // Merge hot window with any previously sealed segment for `(scope_id, window_id)`
                // using the already-open cached `Arc<F::File>` handle so late out-of-order writes
                // into a sealed window remain 100% lossless.
                let (merged_series, merged_terms) = if let Some(old_entry) =
                    next_segments.get(&(scope_id, window_id))
                {
                    merge_hot_with_sealed(&*old_entry.file, &old_entry.dirs, old_entry.meta, hot)?
                } else {
                    build_sorted_segment_inputs(hot)
                };

                let (w_start, w_end) = self.window_bounds(window_id);
                let new_fname = seg_file_name(scope_id, window_id, next_gen);
                let new_fpath = self.dir.join(&new_fname);
                let (file_size, term_count, dirs) = write_postings_segment(
                    &self.fs,
                    &new_fpath,
                    scope_id,
                    window_id,
                    w_start,
                    w_end,
                    &merged_series,
                    &merged_terms,
                )?;
                let ro_file = self.fs.open(&new_fpath, Open::READ).map_err(|e| {
                    Error::io(
                        format!(
                            "open sealed HWTPOST1 segment read-only {}",
                            new_fpath.display()
                        ),
                        e,
                    )
                })?;

                if let Some(old_entry) = next_segments.get(&(scope_id, window_id)) {
                    superseded_files.push(self.dir.join(seg_file_name(
                        scope_id,
                        window_id,
                        old_entry.meta.segment_gen,
                    )));
                }

                let meta = SealedSegmentMeta {
                    scope_id,
                    window_id,
                    window_start_ms: w_start,
                    window_end_ms: w_end,
                    segment_gen: next_gen,
                    file_size,
                    series_count: merged_series.len() as u32,
                    term_count,
                };
                next_segments.insert(
                    (scope_id, window_id),
                    SealedSegmentEntry {
                        meta,
                        file: Arc::new(ro_file),
                        dirs: Arc::new(dirs),
                    },
                );
                out_infos.push(SealedWindowInfo {
                    scope_id,
                    window_id,
                    segment_gen: next_gen,
                    file_size,
                    series_count: meta.series_count,
                    term_count,
                });
            }

            if !out_infos.is_empty() {
                self.fs.sync_dir(&self.dir).map_err(|e| {
                    Error::io(
                        format!("sync postings dir before manifest {}", self.dir.display()),
                        e,
                    )
                })?;

                let man_bytes =
                    encode_postings_manifest(self.cfg.window_span_ms, next_gen, &next_segments);
                let tmp_path = self
                    .dir
                    .join(format!("{MANIFEST_TMP_PREFIX}{next_gen:016x}"));
                let dst_path = self.dir.join(MANIFEST_FILE_NAME);
                atomic_replace(&self.fs, &tmp_path, &dst_path, &man_bytes).map_err(|e| {
                    Error::io(
                        format!("atomic_replace HWTPSMN1 manifest {}", dst_path.display()),
                        e,
                    )
                })?;

                if !superseded_files.is_empty() {
                    for old_p in &superseded_files {
                        self.fs.unlink(old_p).map_err(|e| {
                            Error::io(
                                format!("unlink old postings segment {}", old_p.display()),
                                e,
                            )
                        })?;
                    }
                    self.fs.sync_dir(&self.dir).map_err(|e| {
                        Error::io(
                            format!("sync postings dir after unlink {}", self.dir.display()),
                            e,
                        )
                    })?;
                }
            }
            Ok(())
        })();

        if let Err(err) = io_res {
            st.failed = Some(err.to_string().into());
            return Err(err);
        }

        for key in targets {
            st.hot_windows.remove(key);
        }
        if !out_infos.is_empty() {
            st.sealed_segments = next_segments;
            st.manifest_gen = next_gen;
        }
        Ok(out_infos)
    }

    /// Evaluates `matchers` on a single `(scope_id, window_id)` (unioning sealed + hot if both exist),
    /// returning sorted `SeriesId`s and [`WindowSelectStats`].
    pub fn select_window_with_stats(
        &self,
        scope_id: u32,
        window_id: i64,
        matchers: &[Matcher],
    ) -> Result<(Vec<SeriesId>, WindowSelectStats)> {
        if !matchers.iter().any(|m| !m.matches(b"")) {
            return Err(Error::invalid(
                "selector must contain a matcher that does not match the empty string",
            ));
        }

        let (hot_res, sealed_entry) = {
            let st = self.state.read();
            if let Some(f) = &st.failed {
                return Err(Error::Failed(f.clone()));
            }
            let hr = match st.hot_windows.get(&(scope_id, window_id)) {
                Some(hw) => Some(hw.select_series(matchers)?),
                None => None,
            };
            let se = st.sealed_segments.get(&(scope_id, window_id)).cloned();
            (hr, se)
        };

        match (hot_res, sealed_entry) {
            (Some((hot_ids, hot_stats)), None) => Ok((hot_ids, hot_stats)),
            (None, Some(entry)) => select_from_sealed_segment(
                &*entry.file,
                entry.meta,
                &entry.dirs,
                &self.cache,
                matchers,
            ),
            (Some((mut hot_ids, hot_stats)), Some(entry)) => {
                let (sealed_ids, mut s_stats) = select_from_sealed_segment(
                    &*entry.file,
                    entry.meta,
                    &entry.dirs,
                    &self.cache,
                    matchers,
                )?;
                hot_ids.extend(sealed_ids);
                hot_ids.sort_unstable();
                hot_ids.dedup();
                s_stats.terms_inspected += hot_stats.terms_inspected;
                Ok((hot_ids, s_stats))
            }
            (None, None) => Ok((Vec::new(), WindowSelectStats::default())),
        }
    }

    /// Evaluates `matchers` across all hot and sealed windows of `scope_id` overlapping the
    /// inclusive timestamp interval `[min_ts_ms, max_ts_ms]`, returning sorted unique `SeriesId`s.
    pub fn select_time_range(
        &self,
        scope_id: u32,
        min_ts_ms: i64,
        max_ts_ms: i64,
        matchers: &[Matcher],
    ) -> Result<Vec<SeriesId>> {
        if min_ts_ms > max_ts_ms {
            return Err(Error::invalid("min_ts_ms cannot exceed max_ts_ms"));
        }
        if !matchers.iter().any(|m| !m.matches(b"")) {
            return Err(Error::invalid(
                "selector must contain a matcher that does not match the empty string",
            ));
        }
        let start_wid = self.window_id_for_timestamp(min_ts_ms);
        let end_wid = self.window_id_for_timestamp(max_ts_ms);

        let candidate_wids: BTreeSet<i64> = {
            let st = self.state.read();
            if let Some(f) = &st.failed {
                return Err(Error::Failed(f.clone()));
            }
            let hot_iter = st
                .hot_windows
                .range((scope_id, start_wid)..=(scope_id, end_wid))
                .map(|(&(_, wid), _)| wid);
            let sealed_iter = st
                .sealed_segments
                .range((scope_id, start_wid)..=(scope_id, end_wid))
                .map(|(&(_, wid), _)| wid);
            hot_iter.chain(sealed_iter).collect()
        };

        let mut union_ids = BTreeSet::new();
        for wid in candidate_wids {
            let (ids, _) = self.select_window_with_stats(scope_id, wid, matchers)?;
            union_ids.extend(ids);
        }
        Ok(union_ids.into_iter().collect())
    }
}

// ============================================================================
// 4. HWTPOST1 Segment & HWTPSMN1 Manifest Encoding / pread Execution
// ============================================================================

fn seg_file_name(scope_id: u32, window_id: i64, segment_gen: u64) -> String {
    let wid_bits = window_id as u64;
    format!("{SEG_FILE_PREFIX}{scope_id:08x}-{wid_bits:016x}-{segment_gen:016x}{SEG_FILE_SUFFIX}")
}

fn is_recognised_postings_file(name: &str) -> bool {
    if let Some(hex) = name.strip_prefix(MANIFEST_TMP_PREFIX) {
        return hex.len() == 16 && hex.bytes().all(|b| b.is_ascii_hexdigit());
    }
    let Some(mid) = name
        .strip_prefix(SEG_FILE_PREFIX)
        .and_then(|s| s.strip_suffix(SEG_FILE_SUFFIX))
    else {
        return false;
    };
    let mut parts = mid.split('-');
    let (Some(s_hex), Some(w_hex), Some(g_hex), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    s_hex.len() == 8
        && s_hex.bytes().all(|b| b.is_ascii_hexdigit())
        && w_hex.len() == 16
        && w_hex.bytes().all(|b| b.is_ascii_hexdigit())
        && g_hex.len() == 16
        && g_hex.bytes().all(|b| b.is_ascii_hexdigit())
}

fn read_u32_le(b: &[u8], at: usize) -> Result<u32> {
    let sub = b
        .get(at..at + 4)
        .ok_or_else(|| Error::corrupt("truncated u32"))?;
    let mut arr = [0u8; 4];
    arr.copy_from_slice(sub);
    Ok(u32::from_le_bytes(arr))
}

fn read_u64_le(b: &[u8], at: usize) -> Result<u64> {
    let sub = b
        .get(at..at + 8)
        .ok_or_else(|| Error::corrupt("truncated u64"))?;
    let mut arr = [0u8; 8];
    arr.copy_from_slice(sub);
    Ok(u64::from_le_bytes(arr))
}

fn read_i64_le(b: &[u8], at: usize) -> Result<i64> {
    let sub = b
        .get(at..at + 8)
        .ok_or_else(|| Error::corrupt("truncated i64"))?;
    let mut arr = [0u8; 8];
    arr.copy_from_slice(sub);
    Ok(i64::from_le_bytes(arr))
}

type SortedTermsByLabel = BTreeMap<Vec<u8>, Vec<(Vec<u8>, RoaringBitmap)>>;

fn build_sorted_segment_inputs(hot: &HotWindowPostings) -> (Vec<SeriesId>, SortedTermsByLabel) {
    let mut sorted_series = hot.ord_to_series.clone();
    sorted_series.sort_unstable();

    // Map `old_ord -> dense_sorted_ord`.
    let mut remap = vec![0u32; hot.ord_to_series.len()];
    for (old_ord, &sid) in hot.ord_to_series.iter().enumerate() {
        if let Ok(new_ord) = sorted_series.binary_search(&sid) {
            remap[old_ord] = new_ord as u32;
        }
    }

    let mut out_terms: SortedTermsByLabel = BTreeMap::new();
    for (name, vmap) in &hot.terms {
        let mut vec_vals = Vec::with_capacity(vmap.len());
        for (val, bm) in vmap {
            let mut remapped = RoaringBitmap::new();
            for old_ord in bm {
                if let Some(&new_ord) = remap.get(old_ord as usize) {
                    remapped.insert(new_ord);
                }
            }
            if !remapped.is_empty() {
                vec_vals.push((val.clone(), remapped));
            }
        }
        if !vec_vals.is_empty() {
            out_terms.insert(name.clone(), vec_vals);
        }
    }
    (sorted_series, out_terms)
}

fn merge_hot_with_sealed<Fl: File>(
    file: &Fl,
    parsed_dir: &ParsedSegmentDirs,
    old_meta: SealedSegmentMeta,
    hot: &HotWindowPostings,
) -> Result<(Vec<SeriesId>, SortedTermsByLabel)> {
    let old_series = read_segment_series_ids(file, parsed_dir, old_meta.series_count)?;

    let mut all_sids: BTreeSet<SeriesId> = old_series.iter().copied().collect();
    all_sids.extend(hot.ord_to_series.iter().copied());
    let merged_series: Vec<SeriesId> = all_sids.into_iter().collect();

    let mut merged_map: BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, RoaringBitmap>> = BTreeMap::new();

    for nd in &parsed_dir.name_entries {
        let terms = read_label_term_block(file, nd)?;
        for t in terms {
            let old_bm =
                pread_posting_bitmap(file, t.bitmap_offset, t.bitmap_len, t.bitmap_crc32c)?;
            let mut remapped = RoaringBitmap::new();
            for old_ord in old_bm {
                if let Some(&sid) = old_series.get(old_ord as usize) {
                    if let Ok(new_ord) = merged_series.binary_search(&sid) {
                        remapped.insert(new_ord as u32);
                    }
                }
            }
            if !remapped.is_empty() {
                merged_map
                    .entry(nd.name.clone())
                    .or_default()
                    .insert(t.value, remapped);
            }
        }
    }

    for (name, vmap) in &hot.terms {
        for (val, bm) in vmap {
            let dst = merged_map
                .entry(name.clone())
                .or_default()
                .entry(val.clone())
                .or_default();
            for old_ord in bm {
                if let Some(&sid) = hot.ord_to_series.get(old_ord as usize) {
                    if let Ok(new_ord) = merged_series.binary_search(&sid) {
                        dst.insert(new_ord as u32);
                    }
                }
            }
        }
    }

    let out_terms: SortedTermsByLabel = merged_map
        .into_iter()
        .map(|(n, vm)| (n, vm.into_iter().collect()))
        .collect();
    Ok((merged_series, out_terms))
}

#[allow(clippy::too_many_arguments)]
fn write_postings_segment<F: Fs>(
    fs: &F,
    path: &Path,
    scope_id: u32,
    window_id: i64,
    window_start_ms: i64,
    window_end_ms: i64,
    series_ids: &[SeriesId],
    terms_by_name: &SortedTermsByLabel,
) -> Result<(u64, u32, ParsedSegmentDirs)> {
    let series_count = u32::try_from(series_ids.len())
        .map_err(|_| Error::invalid("HWTPOST1 series_count exceeds u32::MAX"))?;

    let mut hdr = [0u8; SEG_HEADER_LEN];
    hdr[0..8].copy_from_slice(POSTINGS_SEGMENT_MAGIC);
    hdr[8..12].copy_from_slice(&FORMAT_VERSION_V1.to_le_bytes());
    hdr[12..16].copy_from_slice(&scope_id.to_le_bytes());
    hdr[16..24].copy_from_slice(&window_id.to_le_bytes());
    hdr[24..32].copy_from_slice(&window_start_ms.to_le_bytes());
    hdr[32..40].copy_from_slice(&window_end_ms.to_le_bytes());
    hdr[40..44].copy_from_slice(&series_count.to_le_bytes());
    let hdr_crc = crc32c::crc32c(&hdr[0..44]);
    hdr[44..48].copy_from_slice(&hdr_crc.to_le_bytes());

    let mut buf = Vec::with_capacity(SEG_HEADER_LEN + series_ids.len() * 8 + 4096);
    buf.extend_from_slice(&hdr);

    // Section 2: Sorted SeriesId table + CRC32C.
    let series_table_offset = buf.len() as u64;
    let mut series_raw = Vec::with_capacity(series_ids.len() * 8);
    for sid in series_ids {
        series_raw.extend_from_slice(&sid.0.to_le_bytes());
    }
    let series_crc = crc32c::crc32c(&series_raw);
    buf.extend_from_slice(&series_raw);
    buf.extend_from_slice(&series_crc.to_le_bytes());

    // Section 3: Serialized RoaringBitmap payloads.
    struct EncodedTermMeta<'a> {
        val: &'a [u8],
        bitmap_offset: u64,
        bitmap_len: u32,
        bitmap_crc32c: u32,
    }
    let mut encoded_by_name: Vec<(&[u8], Vec<EncodedTermMeta<'_>>)> =
        Vec::with_capacity(terms_by_name.len());
    let mut total_terms = 0u32;
    let mut bm_scratch = Vec::new();

    for (name, val_list) in terms_by_name {
        let mut metas = Vec::with_capacity(val_list.len());
        for (val, bm) in val_list {
            bm_scratch.clear();
            bm.serialize_into(&mut bm_scratch)
                .map_err(|e| Error::io("serialize RoaringBitmap", e))?;
            let bm_off = buf.len() as u64;
            let bm_len = u32::try_from(bm_scratch.len())
                .map_err(|_| Error::invalid("RoaringBitmap exceeds u32::MAX"))?;
            let bm_crc = crc32c::crc32c(&bm_scratch);
            buf.extend_from_slice(&bm_scratch);
            metas.push(EncodedTermMeta {
                val: val.as_slice(),
                bitmap_offset: bm_off,
                bitmap_len: bm_len,
                bitmap_crc32c: bm_crc,
            });
            total_terms = total_terms
                .checked_add(1)
                .ok_or_else(|| Error::invalid("HWTPOST1 term_count exceeds u32::MAX"))?;
        }
        encoded_by_name.push((name.as_slice(), metas));
    }

    // Section 4: Per-label-name sorted term dictionary blocks (each individually CRC32C-protected)
    // + global dictionary CRC32C.
    let dict_offset = buf.len() as u64;
    struct NameRangeRecord<'a> {
        name: &'a [u8],
        first_term_idx: u32,
        term_count: u32,
        terms_offset: u64,
        terms_len: u32,
        terms_crc32c: u32,
    }
    let mut name_records = Vec::with_capacity(encoded_by_name.len());
    let mut running_term_idx = 0u32;
    let mut block_buf = Vec::new();

    for (name, metas) in &encoded_by_name {
        block_buf.clear();
        let tcount = metas.len() as u32;
        block_buf.extend_from_slice(&tcount.to_le_bytes());
        for tm in metas {
            let vlen = u32::try_from(tm.val.len())
                .map_err(|_| Error::invalid("label_value exceeds u32::MAX"))?;
            block_buf.extend_from_slice(&vlen.to_le_bytes());
            block_buf.extend_from_slice(tm.val);
            block_buf.extend_from_slice(&tm.bitmap_offset.to_le_bytes());
            block_buf.extend_from_slice(&tm.bitmap_len.to_le_bytes());
            block_buf.extend_from_slice(&tm.bitmap_crc32c.to_le_bytes());
        }
        let tcrc = crc32c::crc32c(&block_buf);
        let t_off = buf.len() as u64;
        let t_len = u32::try_from(block_buf.len())
            .map_err(|_| Error::invalid("term block exceeds u32::MAX"))?;
        buf.extend_from_slice(&block_buf);
        buf.extend_from_slice(&tcrc.to_le_bytes());

        name_records.push(NameRangeRecord {
            name,
            first_term_idx: running_term_idx,
            term_count: tcount,
            terms_offset: t_off,
            terms_len: t_len,
            terms_crc32c: tcrc,
        });
        running_term_idx += tcount;
    }
    let dict_len = u32::try_from(buf.len() as u64 - dict_offset)
        .map_err(|_| Error::invalid("HWTPOST1 dictionary exceeds u32::MAX"))?;
    let dict_crc = crc32c::crc32c(&buf[dict_offset as usize..]);
    buf.extend_from_slice(&dict_crc.to_le_bytes());

    // Section 5: Label-Name Range Directory + CRC32C.
    let name_dir_offset = buf.len() as u64;
    let mut name_dir_raw = Vec::with_capacity(4 + name_records.len() * 36);
    name_dir_raw.extend_from_slice(&(name_records.len() as u32).to_le_bytes());
    for nr in &name_records {
        let nlen = u32::try_from(nr.name.len())
            .map_err(|_| Error::invalid("label_name exceeds u32::MAX"))?;
        name_dir_raw.extend_from_slice(&nlen.to_le_bytes());
        name_dir_raw.extend_from_slice(nr.name);
        name_dir_raw.extend_from_slice(&nr.first_term_idx.to_le_bytes());
        name_dir_raw.extend_from_slice(&nr.term_count.to_le_bytes());
        name_dir_raw.extend_from_slice(&nr.terms_offset.to_le_bytes());
        name_dir_raw.extend_from_slice(&nr.terms_len.to_le_bytes());
        name_dir_raw.extend_from_slice(&nr.terms_crc32c.to_le_bytes());
    }
    let name_dir_len = u32::try_from(name_dir_raw.len())
        .map_err(|_| Error::invalid("name directory exceeds u32::MAX"))?;
    let name_dir_crc = crc32c::crc32c(&name_dir_raw);
    buf.extend_from_slice(&name_dir_raw);
    buf.extend_from_slice(&name_dir_crc.to_le_bytes());

    // Section 6: 48-byte Footer `HWTPSF01` + CRC32C.
    let mut footer = [0u8; SEG_FOOTER_LEN];
    footer[0..8].copy_from_slice(&series_table_offset.to_le_bytes());
    footer[8..16].copy_from_slice(&dict_offset.to_le_bytes());
    footer[16..20].copy_from_slice(&dict_len.to_le_bytes());
    footer[20..28].copy_from_slice(&name_dir_offset.to_le_bytes());
    footer[28..32].copy_from_slice(&name_dir_len.to_le_bytes());
    footer[32..36].copy_from_slice(&total_terms.to_le_bytes());
    footer[36..44].copy_from_slice(POSTINGS_SEGMENT_FOOTER_MAGIC);
    let fcrc = crc32c::crc32c(&footer[0..44]);
    footer[44..48].copy_from_slice(&fcrc.to_le_bytes());
    buf.extend_from_slice(&footer);

    let file = fs
        .open(path, Open::NEW)
        .map_err(|e| Error::io(format!("create HWTPOST1 segment {}", path.display()), e))?;
    write_all_at(&file, &buf, 0)
        .map_err(|e| Error::io(format!("write HWTPOST1 segment {}", path.display()), e))?;
    file.sync_all()
        .map_err(|e| Error::io(format!("sync HWTPOST1 segment {}", path.display()), e))?;

    let dirs = ParsedSegmentDirs {
        series_table_offset,
        dict_offset,
        dict_len,
        name_entries: name_records
            .into_iter()
            .map(|nr| NameDirEntry {
                name: nr.name.to_vec(),
                first_term_idx: nr.first_term_idx,
                term_count: nr.term_count,
                terms_offset: nr.terms_offset,
                terms_len: nr.terms_len,
                terms_crc32c: nr.terms_crc32c,
            })
            .collect(),
    };
    Ok((buf.len() as u64, total_terms, dirs))
}

#[derive(Clone, Debug)]
struct NameDirEntry {
    name: Vec<u8>,
    first_term_idx: u32,
    term_count: u32,
    terms_offset: u64,
    terms_len: u32,
    terms_crc32c: u32,
}

#[derive(Clone, Debug)]
struct DecodedTermEntry {
    term_idx: u32,
    value: Vec<u8>,
    bitmap_offset: u64,
    bitmap_len: u32,
    bitmap_crc32c: u32,
}

struct ParsedSegmentDirs {
    series_table_offset: u64,
    dict_offset: u64,
    dict_len: u32,
    name_entries: Vec<NameDirEntry>,
}

impl ParsedSegmentDirs {
    fn resident_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .name_entries
                .iter()
                .map(|e| std::mem::size_of::<NameDirEntry>() + e.name.capacity())
                .sum::<usize>()
    }
}

fn read_segment_directories<Fl: File>(
    file: &Fl,
    meta: SealedSegmentMeta,
) -> Result<ParsedSegmentDirs> {
    let actual_size = file
        .metadata()
        .map_err(|e| Error::io("stat HWTPOST1 segment", e))?
        .len;
    if actual_size != meta.file_size {
        return Err(Error::corrupt(format!(
            "HWTPOST1 size {actual_size} != manifest size {}",
            meta.file_size
        )));
    }
    if actual_size < (SEG_HEADER_LEN + SEG_FOOTER_LEN + 12) as u64 {
        return Err(Error::corrupt("HWTPOST1 segment too short"));
    }

    let mut hdr = [0u8; SEG_HEADER_LEN];
    read_exact_at(file, &mut hdr, 0).map_err(|e| Error::io("read HWTPOST1 header", e))?;
    if &hdr[0..8] != POSTINGS_SEGMENT_MAGIC {
        return Err(Error::corrupt("bad HWTPOST1 header magic"));
    }
    if read_u32_le(&hdr, 44)? != crc32c::crc32c(&hdr[0..44]) {
        return Err(Error::corrupt("HWTPOST1 header checksum mismatch"));
    }
    let ver = read_u32_le(&hdr, 8)?;
    let hdr_scope = read_u32_le(&hdr, 12)?;
    let hdr_wid = read_i64_le(&hdr, 16)?;
    let hdr_wstart = read_i64_le(&hdr, 24)?;
    let hdr_wend = read_i64_le(&hdr, 32)?;
    let hdr_scount = read_u32_le(&hdr, 40)?;
    if ver != FORMAT_VERSION_V1
        || hdr_scope != meta.scope_id
        || hdr_wid != meta.window_id
        || hdr_wstart != meta.window_start_ms
        || hdr_wend != meta.window_end_ms
        || hdr_scount != meta.series_count
    {
        return Err(Error::corrupt("HWTPOST1 header metadata mismatch"));
    }

    let footer_at = actual_size - SEG_FOOTER_LEN as u64;
    let mut footer = [0u8; SEG_FOOTER_LEN];
    read_exact_at(file, &mut footer, footer_at)
        .map_err(|e| Error::io("read HWTPOST1 footer", e))?;
    if &footer[36..44] != POSTINGS_SEGMENT_FOOTER_MAGIC {
        return Err(Error::corrupt("bad HWTPSF01 footer magic"));
    }
    if read_u32_le(&footer, 44)? != crc32c::crc32c(&footer[0..44]) {
        return Err(Error::corrupt("HWTPSF01 footer checksum mismatch"));
    }

    let series_table_offset = read_u64_le(&footer, 0)?;
    let dict_offset = read_u64_le(&footer, 8)?;
    let dict_len = read_u32_le(&footer, 16)?;
    let name_dir_offset = read_u64_le(&footer, 20)?;
    let name_dir_len = read_u32_le(&footer, 28)? as usize;
    let footer_terms = read_u32_le(&footer, 32)?;
    if footer_terms != meta.term_count {
        return Err(Error::corrupt("HWTPSF01 term_count mismatch"));
    }

    let name_dir_total = name_dir_len
        .checked_add(4)
        .ok_or_else(|| Error::corrupt("name_dir_len overflow"))?;
    if name_dir_len < 4
        || dict_offset
            .checked_add(u64::from(dict_len))
            .and_then(|x| x.checked_add(4))
            != Some(name_dir_offset)
        || name_dir_offset.checked_add(name_dir_total as u64) != Some(footer_at)
    {
        return Err(Error::corrupt("HWTPOST1 directory offsets inconsistent"));
    }

    let mut nd_buf = vec![0u8; name_dir_total];
    read_exact_at(file, &mut nd_buf, name_dir_offset)
        .map_err(|e| Error::io("read HWTPOST1 name directory", e))?;
    let nd_crc = read_u32_le(&nd_buf, name_dir_len)?;
    if crc32c::crc32c(&nd_buf[..name_dir_len]) != nd_crc {
        return Err(Error::corrupt("HWTPOST1 name directory checksum mismatch"));
    }

    let name_count = read_u32_le(&nd_buf, 0)? as usize;
    let mut pos = 4usize;
    let mut name_entries = Vec::with_capacity(name_count);
    let mut expected_term_idx = 0u32;
    let mut prev_name: Option<Vec<u8>> = None;

    for _ in 0..name_count {
        if pos + 4 > name_dir_len {
            return Err(Error::corrupt(
                "truncated label_name in HWTPOST1 name directory",
            ));
        }
        let nlen = read_u32_le(&nd_buf, pos)? as usize;
        pos += 4;
        if nlen == 0 || pos + nlen + 24 > name_dir_len {
            return Err(Error::corrupt("invalid label_name record in HWTPOST1"));
        }
        let name = nd_buf[pos..pos + nlen].to_vec();
        pos += nlen;
        if prev_name.as_ref().is_some_and(|p| &name <= p) {
            return Err(Error::corrupt("unsorted label_name in HWTPOST1 directory"));
        }
        let first_term_idx = read_u32_le(&nd_buf, pos)?;
        let term_count = read_u32_le(&nd_buf, pos + 4)?;
        let terms_offset = read_u64_le(&nd_buf, pos + 8)?;
        let terms_len = read_u32_le(&nd_buf, pos + 16)?;
        let terms_crc32c = read_u32_le(&nd_buf, pos + 20)?;
        pos += 24;

        if first_term_idx != expected_term_idx || term_count == 0 {
            return Err(Error::corrupt("non-contiguous term indices in HWTPOST1"));
        }
        expected_term_idx = expected_term_idx
            .checked_add(term_count)
            .ok_or_else(|| Error::corrupt("term_count overflow"))?;
        prev_name = Some(name.clone());
        name_entries.push(NameDirEntry {
            name,
            first_term_idx,
            term_count,
            terms_offset,
            terms_len,
            terms_crc32c,
        });
    }
    if pos != name_dir_len || expected_term_idx != meta.term_count {
        return Err(Error::corrupt(
            "HWTPOST1 name directory length/term mismatch",
        ));
    }

    Ok(ParsedSegmentDirs {
        series_table_offset,
        dict_offset,
        dict_len,
        name_entries,
    })
}

fn read_segment_series_ids<Fl: File>(
    file: &Fl,
    dirs: &ParsedSegmentDirs,
    series_count: u32,
) -> Result<Vec<SeriesId>> {
    let raw_bytes = (series_count as usize)
        .checked_mul(8)
        .ok_or_else(|| Error::corrupt("series table byte overflow"))?;
    let mut buf = vec![0u8; raw_bytes + 4];
    read_exact_at(file, &mut buf, dirs.series_table_offset)
        .map_err(|e| Error::io("read HWTPOST1 series table", e))?;
    let stored_crc = read_u32_le(&buf, raw_bytes)?;
    if crc32c::crc32c(&buf[..raw_bytes]) != stored_crc {
        return Err(Error::corrupt("HWTPOST1 series table checksum mismatch"));
    }
    let mut out = Vec::with_capacity(series_count as usize);
    let mut prev: Option<SeriesId> = None;
    for i in 0..series_count as usize {
        let raw = read_u64_le(&buf, i * 8)?;
        let sid = SeriesId::try_from_raw(raw)
            .map_err(|_| Error::corrupt("invalid SeriesId in HWTPOST1 series table"))?;
        if prev.is_some_and(|p| sid <= p) {
            return Err(Error::corrupt("unsorted SeriesId in HWTPOST1 series table"));
        }
        prev = Some(sid);
        out.push(sid);
    }
    Ok(out)
}

fn read_label_term_block<Fl: File>(file: &Fl, nd: &NameDirEntry) -> Result<Vec<DecodedTermEntry>> {
    let total = (nd.terms_len as usize)
        .checked_add(4)
        .ok_or_else(|| Error::corrupt("terms_len overflow"))?;
    let mut buf = vec![0u8; total];
    read_exact_at(file, &mut buf, nd.terms_offset)
        .map_err(|e| Error::io("pread HWTPOST1 term block", e))?;
    let tail_crc = read_u32_le(&buf, nd.terms_len as usize)?;
    let calc_crc = crc32c::crc32c(&buf[..nd.terms_len as usize]);
    if tail_crc != nd.terms_crc32c || calc_crc != nd.terms_crc32c {
        return Err(Error::corrupt("HWTPOST1 term block checksum mismatch"));
    }

    let body = &buf[..nd.terms_len as usize];
    let count = read_u32_le(body, 0)?;
    if count != nd.term_count {
        return Err(Error::corrupt("HWTPOST1 term block count mismatch"));
    }
    let mut pos = 4usize;
    let mut out = Vec::with_capacity(count as usize);
    let mut prev_val: Option<Vec<u8>> = None;

    for idx in 0..count {
        if pos + 4 > body.len() {
            return Err(Error::corrupt("truncated value len in HWTPOST1 term block"));
        }
        let vlen = read_u32_le(body, pos)? as usize;
        pos += 4;
        if vlen == 0 || pos + vlen + 16 > body.len() {
            return Err(Error::corrupt("invalid term record in HWTPOST1 term block"));
        }
        let val = body[pos..pos + vlen].to_vec();
        pos += vlen;
        if prev_val.as_ref().is_some_and(|p| &val <= p) {
            return Err(Error::corrupt(
                "unsorted label_value in HWTPOST1 term block",
            ));
        }
        let bm_off = read_u64_le(body, pos)?;
        let bm_len = read_u32_le(body, pos + 8)?;
        let bm_crc = read_u32_le(body, pos + 12)?;
        pos += 16;
        prev_val = Some(val.clone());
        out.push(DecodedTermEntry {
            term_idx: nd.first_term_idx + idx,
            value: val,
            bitmap_offset: bm_off,
            bitmap_len: bm_len,
            bitmap_crc32c: bm_crc,
        });
    }
    if pos != body.len() {
        return Err(Error::corrupt("trailing bytes in HWTPOST1 term block"));
    }
    Ok(out)
}

fn pread_posting_bitmap<Fl: File>(
    file: &Fl,
    offset: u64,
    len: u32,
    expected_crc32c: u32,
) -> Result<RoaringBitmap> {
    let mut buf = vec![0u8; len as usize];
    read_exact_at(file, &mut buf, offset)
        .map_err(|e| Error::io("pread HWTPOST1 RoaringBitmap", e))?;
    if crc32c::crc32c(&buf) != expected_crc32c {
        return Err(Error::corrupt("HWTPOST1 RoaringBitmap checksum mismatch"));
    }
    RoaringBitmap::deserialize_from(&buf[..])
        .map_err(|e| Error::corrupt(format!("corrupt RoaringBitmap in HWTPOST1: {e}")))
}

fn validate_postings_segment<Fl: File>(
    file: &Fl,
    meta: SealedSegmentMeta,
) -> Result<ParsedSegmentDirs> {
    let dirs = read_segment_directories(file, meta)?;
    let _ = read_segment_series_ids(file, &dirs, meta.series_count)?;

    let dict_total = (dirs.dict_len as usize)
        .checked_add(4)
        .ok_or_else(|| Error::corrupt("dict_len overflow"))?;
    let mut dict_buf = vec![0u8; dict_total];
    read_exact_at(file, &mut dict_buf, dirs.dict_offset)
        .map_err(|e| Error::io("read HWTPOST1 dictionary", e))?;
    let dict_crc = read_u32_le(&dict_buf, dirs.dict_len as usize)?;
    if crc32c::crc32c(&dict_buf[..dirs.dict_len as usize]) != dict_crc {
        return Err(Error::corrupt("HWTPOST1 dictionary checksum mismatch"));
    }

    for nd in &dirs.name_entries {
        let terms = read_label_term_block(file, nd)?;
        for t in terms {
            let bm = pread_posting_bitmap(file, t.bitmap_offset, t.bitmap_len, t.bitmap_crc32c)?;
            if let Some(max_ord) = bm.max() {
                if max_ord >= meta.series_count {
                    return Err(Error::corrupt(
                        "HWTPOST1 bitmap ordinal exceeds series_count",
                    ));
                }
            }
        }
    }
    Ok(dirs)
}

fn load_term_bitmap_cached<Fl: File>(
    file: &Fl,
    meta: SealedSegmentMeta,
    term: &DecodedTermEntry,
    cache: &BoundedPostingsCache,
    stats: &mut WindowSelectStats,
) -> Result<Arc<RoaringBitmap>> {
    let key = PostingCacheKey {
        scope_id: meta.scope_id,
        window_id: meta.window_id,
        segment_gen: meta.segment_gen,
        term_idx: term.term_idx,
    };
    if let Some(hit) = cache.get(key) {
        stats.bitmap_cache_hits += 1;
        return Ok(hit);
    }
    let loaded = Arc::new(pread_posting_bitmap(
        file,
        term.bitmap_offset,
        term.bitmap_len,
        term.bitmap_crc32c,
    )?);
    stats.bitmap_pread_loads += 1;
    cache.insert(key, loaded.clone());
    Ok(loaded)
}

fn select_from_sealed_segment<Fl: File>(
    file: &Fl,
    meta: SealedSegmentMeta,
    dirs: &ParsedSegmentDirs,
    cache: &BoundedPostingsCache,
    matchers: &[Matcher],
) -> Result<(Vec<SeriesId>, WindowSelectStats)> {
    let mut stats = WindowSelectStats {
        was_hot_window: false,
        ..WindowSelectStats::default()
    };
    if meta.series_count == 0 {
        return Ok((Vec::new(), stats));
    }

    let mut all_ords = RoaringBitmap::new();
    all_ords.insert_range(0..meta.series_count);

    let mut sets: Vec<(bool, RoaringBitmap)> = Vec::with_capacity(matchers.len());
    for m in matchers {
        let plan_opt = RegexMatcherPlan::from_matcher(m)?;
        if let Some(ref p) = plan_opt {
            stats.regex_plans.push(p.kind().clone());
        }

        let nd_opt = dirs
            .name_entries
            .binary_search_by(|nd| nd.name.as_slice().cmp(m.name.as_slice()))
            .ok()
            .map(|idx| &dirs.name_entries[idx]);

        let Some(nd) = nd_opt else {
            sets.push((!m.matches(b""), RoaringBitmap::new()));
            continue;
        };
        let terms = read_label_term_block(file, nd)?;

        if m.matches(b"") {
            let without = match (m.op, plan_opt.as_ref()) {
                (Op::Ne, _) => {
                    if let Ok(idx) =
                        terms.binary_search_by(|t| t.value.as_slice().cmp(m.value.as_slice()))
                    {
                        stats.terms_inspected += 1;
                        let bm =
                            load_term_bitmap_cached(file, meta, &terms[idx], cache, &mut stats)?;
                        (*bm).clone()
                    } else {
                        RoaringBitmap::new()
                    }
                }
                (Op::Nre, Some(re_plan)) => eval_sealed_regex_plan(
                    file,
                    meta,
                    &terms,
                    re_plan,
                    |v| !m.matches(v),
                    cache,
                    &mut stats,
                )?,
                (Op::Eq, _) => {
                    let mut u = RoaringBitmap::new();
                    for t in &terms {
                        stats.terms_inspected += 1;
                        let bm = load_term_bitmap_cached(file, meta, t, cache, &mut stats)?;
                        u |= &*bm;
                    }
                    u
                }
                (Op::Re, _) => {
                    let mut u = RoaringBitmap::new();
                    for t in &terms {
                        stats.terms_inspected += 1;
                        if !m.matches(&t.value) {
                            let bm = load_term_bitmap_cached(file, meta, t, cache, &mut stats)?;
                            u |= &*bm;
                        }
                    }
                    u
                }
                (Op::Nre, None) => RoaringBitmap::new(),
            };
            sets.push((false, without));
        } else {
            let with = match (m.op, plan_opt.as_ref()) {
                (Op::Eq, _) => {
                    if let Ok(idx) =
                        terms.binary_search_by(|t| t.value.as_slice().cmp(m.value.as_slice()))
                    {
                        stats.terms_inspected += 1;
                        let bm =
                            load_term_bitmap_cached(file, meta, &terms[idx], cache, &mut stats)?;
                        (*bm).clone()
                    } else {
                        RoaringBitmap::new()
                    }
                }
                (Op::Ne, _) => {
                    let mut u = RoaringBitmap::new();
                    for t in &terms {
                        stats.terms_inspected += 1;
                        let bm = load_term_bitmap_cached(file, meta, t, cache, &mut stats)?;
                        u |= &*bm;
                    }
                    u
                }
                (Op::Re, Some(re_plan)) => eval_sealed_regex_plan(
                    file,
                    meta,
                    &terms,
                    re_plan,
                    |v| m.matches(v),
                    cache,
                    &mut stats,
                )?,
                (Op::Nre, _) => {
                    let mut u = RoaringBitmap::new();
                    for t in &terms {
                        stats.terms_inspected += 1;
                        if m.matches(&t.value) {
                            let bm = load_term_bitmap_cached(file, meta, t, cache, &mut stats)?;
                            u |= &*bm;
                        }
                    }
                    u
                }
                (Op::Re, None) => RoaringBitmap::new(),
            };
            sets.push((true, with));
        }
    }

    sets.sort_by_key(|(pos, b)| (!*pos, b.len()));
    let mut acc: Option<RoaringBitmap> = None;
    for (positive, b) in sets {
        acc = Some(match (acc, positive) {
            (None, true) => b,
            (Some(a), true) => a & b,
            (Some(a), false) => a - b,
            (None, false) => &all_ords - b,
        });
        if acc.as_ref().is_some_and(RoaringBitmap::is_empty) {
            return Ok((Vec::new(), stats));
        }
    }
    let final_bm = acc.unwrap_or(all_ords);
    if final_bm.is_empty() {
        return Ok((Vec::new(), stats));
    }

    let series_ids = read_segment_series_ids(file, dirs, meta.series_count)?;
    let mut out = Vec::with_capacity(final_bm.len() as usize);
    for ord in final_bm {
        let sid = *series_ids
            .get(ord as usize)
            .ok_or_else(|| Error::corrupt("selected bitmap ordinal out of series_ids bounds"))?;
        out.push(sid);
    }
    Ok((out, stats))
}

fn eval_sealed_regex_plan<Fl: File>(
    file: &Fl,
    meta: SealedSegmentMeta,
    terms: &[DecodedTermEntry],
    plan: &RegexMatcherPlan,
    mut raw_re_match: impl FnMut(&[u8]) -> bool,
    cache: &BoundedPostingsCache,
    stats: &mut WindowSelectStats,
) -> Result<RoaringBitmap> {
    let mut acc = RoaringBitmap::new();
    match plan.kind() {
        RegexPlanKind::ExactLiteral(lit) => {
            if let Ok(idx) = terms.binary_search_by(|t| t.value.as_slice().cmp(lit.as_slice())) {
                stats.terms_inspected += 1;
                let bm = load_term_bitmap_cached(file, meta, &terms[idx], cache, stats)?;
                acc |= &*bm;
            }
        }
        RegexPlanKind::MultiLiteral(lits) => {
            for lit in lits {
                if let Ok(idx) = terms.binary_search_by(|t| t.value.as_slice().cmp(lit.as_slice()))
                {
                    stats.terms_inspected += 1;
                    let bm = load_term_bitmap_cached(file, meta, &terms[idx], cache, stats)?;
                    acc |= &*bm;
                }
            }
        }
        RegexPlanKind::PrefixRange { prefix } => {
            let lower = terms.partition_point(|t| t.value.as_slice() < prefix.as_slice());
            let upper = match next_byte_prefix(prefix) {
                Some(up) => {
                    lower + terms[lower..].partition_point(|t| t.value.as_slice() < up.as_slice())
                }
                None => terms.len(),
            };
            for t in &terms[lower..upper] {
                stats.terms_inspected += 1;
                if raw_re_match(&t.value) {
                    let bm = load_term_bitmap_cached(file, meta, t, cache, stats)?;
                    acc |= &*bm;
                }
            }
        }
        RegexPlanKind::LabelNameScan => {
            for t in terms {
                stats.terms_inspected += 1;
                if raw_re_match(&t.value) {
                    let bm = load_term_bitmap_cached(file, meta, t, cache, stats)?;
                    acc |= &*bm;
                }
            }
        }
    }
    Ok(acc)
}

struct ParsedPostingsManifest {
    generation: u64,
    segments: BTreeMap<(u32, i64), SealedSegmentMeta>,
}

fn encode_postings_manifest<Fl>(
    window_span_ms: i64,
    generation: u64,
    segments: &BTreeMap<(u32, i64), SealedSegmentEntry<Fl>>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(48 + segments.len() * 52);
    out.extend_from_slice(POSTINGS_MANIFEST_MAGIC);
    out.extend_from_slice(&FORMAT_VERSION_V1.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&window_span_ms.to_le_bytes());
    out.extend_from_slice(&generation.to_le_bytes());
    out.extend_from_slice(&(segments.len() as u32).to_le_bytes());

    for entry in segments.values() {
        let meta = &entry.meta;
        out.extend_from_slice(&meta.scope_id.to_le_bytes());
        out.extend_from_slice(&meta.window_id.to_le_bytes());
        out.extend_from_slice(&meta.window_start_ms.to_le_bytes());
        out.extend_from_slice(&meta.window_end_ms.to_le_bytes());
        out.extend_from_slice(&meta.segment_gen.to_le_bytes());
        out.extend_from_slice(&meta.file_size.to_le_bytes());
        out.extend_from_slice(&meta.series_count.to_le_bytes());
        out.extend_from_slice(&meta.term_count.to_le_bytes());
    }

    out.extend_from_slice(POSTINGS_MANIFEST_FOOTER_MAGIC);
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn read_postings_manifest<F: Fs>(
    fs: &F,
    path: &Path,
    expected_window_span_ms: i64,
) -> Result<ParsedPostingsManifest> {
    let file = fs
        .open(path, Open::READ)
        .map_err(|e| Error::io(format!("open HWTPSMN1 manifest {}", path.display()), e))?;
    let len = file
        .metadata()
        .map_err(|e| Error::io(format!("stat HWTPSMN1 manifest {}", path.display()), e))?
        .len;
    let len = usize::try_from(len).map_err(|_| Error::corrupt("HWTPSMN1 manifest too large"))?;
    if len < 48 {
        return Err(Error::corrupt("HWTPSMN1 manifest too short"));
    }

    let mut buf = vec![0u8; len];
    read_exact_at(&file, &mut buf, 0)
        .map_err(|e| Error::io(format!("read HWTPSMN1 manifest {}", path.display()), e))?;

    if buf.get(0..8) != Some(POSTINGS_MANIFEST_MAGIC.as_slice()) {
        return Err(Error::corrupt("bad HWTPSMN1 header magic"));
    }
    if buf.get(len - 12..len - 4) != Some(POSTINGS_MANIFEST_FOOTER_MAGIC.as_slice()) {
        return Err(Error::corrupt("bad HWTPSMF1 footer magic"));
    }
    let stored_crc = read_u32_le(&buf, len - 4)?;
    if crc32c::crc32c(&buf[..len - 4]) != stored_crc {
        return Err(Error::corrupt("HWTPSMN1 checksum mismatch"));
    }

    let ver = read_u32_le(&buf, 8)?;
    let reserved = read_u32_le(&buf, 12)?;
    let span_ms = read_i64_le(&buf, 16)?;
    let generation = read_u64_le(&buf, 24)?;
    let seg_count = read_u32_le(&buf, 32)? as usize;

    if ver != FORMAT_VERSION_V1 || reserved != 0 || generation == 0 {
        return Err(Error::corrupt("invalid HWTPSMN1 header fields"));
    }
    if span_ms != expected_window_span_ms {
        return Err(Error::corrupt(format!(
            "HWTPSMN1 window_span_ms {span_ms} != expected {expected_window_span_ms}"
        )));
    }

    let body_end = len - 12;
    if 36usize.checked_add(seg_count.saturating_mul(52)) != Some(body_end) {
        return Err(Error::corrupt("HWTPSMN1 segment table length mismatch"));
    }

    let mut segments = BTreeMap::new();
    let mut prev_key: Option<(u32, i64)> = None;
    let mut pos = 36usize;
    for _ in 0..seg_count {
        let scope_id = read_u32_le(&buf, pos)?;
        let window_id = read_i64_le(&buf, pos + 4)?;
        let window_start_ms = read_i64_le(&buf, pos + 12)?;
        let window_end_ms = read_i64_le(&buf, pos + 20)?;
        let segment_gen = read_u64_le(&buf, pos + 28)?;
        let file_size = read_u64_le(&buf, pos + 36)?;
        let series_count = read_u32_le(&buf, pos + 44)?;
        let term_count = read_u32_le(&buf, pos + 48)?;
        pos += 52;

        let key = (scope_id, window_id);
        if prev_key.is_some_and(|pk| key <= pk) || segment_gen == 0 || series_count == 0 {
            return Err(Error::corrupt(
                "invalid or unsorted segment entry in HWTPSMN1",
            ));
        }
        prev_key = Some(key);
        segments.insert(
            key,
            SealedSegmentMeta {
                scope_id,
                window_id,
                window_start_ms,
                window_end_ms,
                segment_gen,
                file_size,
                series_count,
                term_count,
            },
        );
    }

    Ok(ParsedPostingsManifest {
        generation,
        segments,
    })
}
