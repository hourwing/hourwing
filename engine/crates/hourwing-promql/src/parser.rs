//! Byte-positioned lexer, Pratt expression parser, and static type checker.
use crate::{Error, MatchOp, Matcher, Result};
use std::borrow::Cow;
use std::fmt::Write;
mod duration;
mod fill;
mod names;
pub(crate) use duration::BoundDurations;
pub use duration::{DurationExpr, DurationNode, DurationOp};
use names::{is_name_continue, is_name_start, is_special_number};
pub use names::{is_prometheus_printable, valid_unquoted_label};

const MAX_BYTES: usize = 65_536;
const MAX_TOKENS: usize = 2_048;
const MAX_NODES: usize = 256;
const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    Scalar,
    String,
    Vector,
    Matrix,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum At {
    Timestamp(i64),
    Start,
    End,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeModifier {
    Anchored,
    Smoothed,
}

#[derive(Debug, Clone, Default)]
pub struct Timing {
    pub offset: i64,
    /// Signed fractional part of a literal offset, in nanoseconds.
    pub offset_submillis_nanos: i32,
    pub at: Option<At>,
    pub range_modifier: Option<RangeModifier>,
    pub range_expr: Option<Box<DurationExpr>>,
    pub step_expr: Option<Box<DurationExpr>>,
    pub offset_expr: Option<Box<DurationExpr>>,
}
#[derive(Debug, Clone)]
pub struct Grouping {
    pub without: bool,
    pub labels: Vec<String>,
}
impl Grouping {
    pub fn none() -> Self {
        Self {
            without: false,
            labels: vec![],
        }
    }
}
#[derive(Debug, Clone, Default)]
pub struct Matching {
    pub on: bool,
    pub labels: Option<Vec<String>>,
    pub group: Option<bool>,
    pub include: Vec<String>,
    pub bool_: bool,
    pub fill_left: Option<f64>,
    pub fill_right: Option<f64>,
}
pub(crate) fn is_trim(op: &str) -> bool {
    matches!(op, "</" | ">/")
}

/// A PromQL literal can contain arbitrary bytes produced by octal or hex escapes.
#[derive(Debug, Clone)]
pub struct StringLiteral(Vec<u8>);

impl StringLiteral {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(&self.0).ok()
    }

    pub(crate) fn label_name(&self) -> Option<&str> {
        self.as_str().filter(|name| !name.is_empty())
    }

    /// Go's JSON encoder renders each invalid byte as a replacement character.
    pub fn to_string_lossy(&self) -> Cow<'_, str> {
        if let Some(text) = self.as_str() {
            return Cow::Borrowed(text);
        }
        let mut out = String::new();
        for chunk in self.0.utf8_chunks() {
            out.push_str(chunk.valid());
            for _ in chunk.invalid() {
                out.push('\u{fffd}');
            }
        }
        Cow::Owned(out)
    }

    pub fn quoted(&self) -> String {
        quote_string(&self.0)
    }
}

/// Quote a PromQL string while preserving its original bytes.
pub fn quote_string(value: &[u8]) -> String {
    let mut out = String::from("\"");
    for chunk in value.utf8_chunks() {
        for ch in chunk.valid().chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\x07' => out.push_str("\\a"),
                '\x08' => out.push_str("\\b"),
                '\t' => out.push_str("\\t"),
                '\n' => out.push_str("\\n"),
                '\x0b' => out.push_str("\\v"),
                '\x0c' => out.push_str("\\f"),
                '\r' => out.push_str("\\r"),
                ch if ch.is_ascii_control() => write!(out, "\\x{:02x}", ch as u32).unwrap(),
                ch if ch.is_control() || ch.is_whitespace() && ch != ' ' => {
                    write!(out, "\\u{:04x}", ch as u32).unwrap();
                }
                ch => out.push(ch),
            }
        }
        for byte in chunk.invalid() {
            write!(out, "\\x{byte:02x}").unwrap();
        }
    }
    out.push('"');
    out
}

#[derive(Debug, Clone)]
pub enum Expr {
    Number(f64),
    String(StringLiteral),
    Selector {
        /// The metric written before the braces, if any. Its implicit matcher is first.
        name: Option<String>,
        matchers: Vec<Matcher>,
        range: Option<i64>,
        timing: Timing,
    },
    Subquery {
        expr: Box<Expr>,
        range: i64,
        step: Option<i64>,
        timing: Timing,
    },
    Paren(Box<Expr>),
    Unary {
        negative: bool,
        expr: Box<Expr>,
    },
    Binary {
        op: String,
        lhs: Box<Expr>,
        rhs: Box<Expr>,
        matching: Matching,
    },
    Aggregate {
        op: String,
        grouping: Grouping,
        param: Option<Box<Expr>>,
        expr: Box<Expr>,
    },
    Call {
        name: String,
        args: Vec<Expr>,
    },
}
impl Expr {
    pub fn type_of(&self) -> Type {
        match self {
            Self::Number(_) => Type::Scalar,
            Self::String(_) => Type::String,
            Self::Selector { range, .. } => {
                if range.is_some() {
                    Type::Matrix
                } else {
                    Type::Vector
                }
            }
            Self::Subquery { .. } => Type::Matrix,
            Self::Paren(expr) | Self::Unary { expr, .. } => expr.type_of(),
            Self::Binary { lhs, rhs, .. } => {
                if lhs.type_of() == Type::Scalar && rhs.type_of() == Type::Scalar {
                    Type::Scalar
                } else {
                    Type::Vector
                }
            }
            Self::Aggregate { .. } => Type::Vector,
            Self::Call { name, .. } => {
                crate::functions::signature(name).map_or(Type::Vector, |signature| signature.result)
            }
        }
    }

    pub(crate) fn without_parens(&self) -> &Self {
        let mut expr = self;
        while let Self::Paren(inner) = expr {
            expr = inner;
        }
        expr
    }

    pub(crate) fn validate_limits(&self) -> Result<()> {
        self.walk_checked(|_| Ok(()))
    }

    fn walk_checked(&self, mut visit: impl FnMut(&Expr) -> Result<()>) -> Result<()> {
        let mut pending = vec![(self, 1)];
        let mut nodes = 0;
        while let Some((expr, depth)) = pending.pop() {
            nodes += 1;
            if nodes > MAX_NODES || depth > MAX_DEPTH {
                return Err(Error::new("expression exceeds depth or node budget"));
            }
            visit(expr)?;
            let next = depth + 1;
            match expr {
                Self::Paren(expr) | Self::Subquery { expr, .. } | Self::Unary { expr, .. } => {
                    pending.push((expr, next));
                }
                Self::Binary { lhs, rhs, .. } => {
                    pending.push((lhs, next));
                    pending.push((rhs, next));
                }
                Self::Aggregate { param, expr, .. } => {
                    pending.push((expr, next));
                    if let Some(param) = param {
                        pending.push((param, next));
                    }
                }
                Self::Call { args, .. } => {
                    if args.len() > MAX_NODES {
                        return Err(Error::new("expression exceeds node budget"));
                    }
                    pending.extend(args.iter().map(|arg| (arg, next)));
                }
                _ => {}
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone)]
struct Token {
    text: String,
    pos: usize,
    end: usize,
    string: bool,
    invalid_bytes: Option<Vec<u8>>,
}

impl Token {
    fn into_literal(self) -> StringLiteral {
        StringLiteral(self.invalid_bytes.unwrap_or_else(|| self.text.into_bytes()))
    }

    fn require_utf8(&self, input: &str) -> Result<()> {
        if self.invalid_bytes.is_some() {
            return Err(Error::unsupported("non-UTF-8 byte string literal").at(input, self.pos));
        }
        Ok(())
    }
}
struct Parser<'a> {
    input: &'a str,
    tokens: Vec<Token>,
    i: usize,
    depth: usize,
    nodes: usize,
    positions: Vec<NodePosition>,
    defer_empty_matcher_check: bool,
}

/// Byte positions for annotations, kept alongside the AST so other AST
/// consumers can continue to match expressions without source metadata.
pub struct ParsedQuery {
    expr: Expr,
    positions: Vec<NodePosition>,
}

pub(crate) enum NodePosition {
    Selector(usize),
    Binary(usize),
    Aggregate {
        operation: usize,
        operand: usize,
        parameter: Option<usize>,
    },
    Call {
        operation: usize,
        arguments: Vec<usize>,
    },
}

impl ParsedQuery {
    pub fn expr(&self) -> &Expr {
        &self.expr
    }

    pub(crate) fn annotation_positions(&self) -> std::collections::HashMap<usize, &NodePosition> {
        fn visit<'a>(expr: &'a Expr, nodes: &mut Vec<&'a Expr>) {
            match expr {
                Expr::Selector { timing, .. }
                    if timing.range_modifier == Some(RangeModifier::Smoothed) => {}
                Expr::Binary { lhs, rhs, .. } => {
                    visit(lhs, nodes);
                    visit(rhs, nodes);
                }
                Expr::Aggregate { expr, param, .. } => {
                    if let Some(param) = param {
                        visit(param, nodes);
                    }
                    visit(expr, nodes);
                }
                Expr::Call { args, .. } => {
                    for arg in args {
                        visit(arg, nodes);
                    }
                }
                Expr::Subquery { expr, .. } | Expr::Unary { expr, .. } | Expr::Paren(expr) => {
                    visit(expr, nodes);
                    return;
                }
                _ => return,
            }
            nodes.push(expr);
        }

        // Both traversal and parser record children before the parent, left to
        // right. The map keys identify nodes in this borrowed tree only.
        let mut nodes = Vec::with_capacity(self.positions.len());
        visit(&self.expr, &mut nodes);
        debug_assert_eq!(nodes.len(), self.positions.len());
        nodes
            .into_iter()
            .map(expr_key)
            .zip(&self.positions)
            .collect()
    }
}

pub(crate) fn expr_key(expr: &Expr) -> usize {
    std::ptr::from_ref(expr) as usize
}

pub fn parse(input: &str) -> Result<Expr> {
    parse_query(input).map(|query| query.expr)
}

pub fn parse_query(input: &str) -> Result<ParsedQuery> {
    if input.len() > MAX_BYTES {
        return Err(Error::new("expression exceeds byte budget"));
    }
    let mut p = Parser {
        input,
        tokens: lex(input)?,
        i: 0,
        depth: 0,
        nodes: 0,
        positions: Vec::new(),
        defer_empty_matcher_check: false,
    };
    let expr = p.expression(0)?;
    if p.i + 1 < p.tokens.len() {
        return p.err(format!("unexpected token {:?}", p.peek()));
    }
    expr.validate_limits().map_err(|e| e.at(input, p.pos()))?;
    Ok(ParsedQuery {
        expr,
        positions: p.positions,
    })
}
fn lex(s: &str) -> Result<Vec<Token>> {
    let mut out = vec![];
    let mut i = 0;
    let mut brackets = 0usize;
    let mut in_braces = false;
    while i < s.len() {
        let c = s[i..].chars().next().unwrap();
        if matches!(c, ' ' | '\t' | '\n' | '\r') {
            i += 1;
            continue;
        }
        if c == '#' {
            while i < s.len() && !matches!(s.as_bytes()[i], b'\n' | b'\r') {
                i += 1;
            }
            continue;
        }
        if out.len() == MAX_TOKENS {
            return Err(Error::new("expression exceeds token budget").at(s, i));
        }
        let start = i;
        if matches!(c, '"' | '\'' | '`') {
            i += 1;
            let mut value = Vec::new();
            let mut closed = false;
            while i < s.len() {
                let ch = s[i..].chars().next().unwrap();
                i += ch.len_utf8();
                if ch == c {
                    closed = true;
                    break;
                }
                // Go's lexer flags RuneError in the source string, including
                // a literal U+FFFD. ASCII escapes are decoded separately.
                if ch == '\u{fffd}' {
                    return Err(prometheus_parse_error_at("invalid UTF-8 rune", s, start));
                }
                if ch == '\n' && c != '`' {
                    return Err(Error::new("newline in quoted string").at(s, i - 1));
                }
                if ch != '\\' || c == '`' {
                    let mut bytes = [0; 4];
                    value.extend_from_slice(ch.encode_utf8(&mut bytes).as_bytes());
                    continue;
                }
                if i == s.len() {
                    break;
                }
                let escape = s.as_bytes()[i] as char;
                i += 1;
                match escape {
                    'n' => value.push(b'\n'),
                    't' => value.push(b'\t'),
                    'r' => value.push(b'\r'),
                    'a' => value.push(7),
                    'b' => value.push(8),
                    'f' => value.push(12),
                    'v' => value.push(11),
                    '\\' => value.push(b'\\'),
                    '"' => value.push(b'"'),
                    '\'' => value.push(b'\''),
                    'x' | 'u' | 'U' | '0'..='7' => {
                        let (digits, radix, begin) = match escape {
                            'x' => (2, 16, i),
                            'u' => (4, 16, i),
                            'U' => (8, 16, i),
                            _ => (3, 8, i - 1),
                        };
                        let end = begin + digits;
                        let code = s
                            .get(begin..end)
                            .and_then(|x| u32::from_str_radix(x, radix).ok())
                            .ok_or_else(|| Error::new("invalid string escape").at(s, i - 1))?;
                        if matches!(escape, 'x' | '0'..='7') {
                            value.push(u8::try_from(code).map_err(|_| {
                                Error::new("byte escape out of range").at(s, begin)
                            })?);
                        } else {
                            let ch = char::from_u32(code)
                                .ok_or_else(|| Error::new("invalid Unicode escape").at(s, begin))?;
                            let mut bytes = [0; 4];
                            value.extend_from_slice(ch.encode_utf8(&mut bytes).as_bytes());
                        }
                        i = end;
                    }
                    _ => return Err(Error::new("unknown string escape").at(s, i - 1)),
                }
            }
            if !closed {
                return Err(Error::new("unterminated string").at(s, start));
            }
            let (text, invalid_bytes) = match String::from_utf8(value) {
                Ok(text) => (text, None),
                Err(error) => (String::new(), Some(error.into_bytes())),
            };
            out.push(Token {
                text,
                pos: start,
                end: i,
                string: true,
                invalid_bytes,
            });
            continue;
        }
        if c.is_ascii_digit()
            || (c == '.' && s.as_bytes().get(i + 1).is_some_and(u8::is_ascii_digit))
        {
            i += 1;
            while i < s.len() {
                let ch = s.as_bytes()[i] as char;
                if ch.is_ascii_alphanumeric()
                    || matches!(ch, '.' | '_')
                    || (matches!(ch, '+' | '-') && matches!(s.as_bytes()[i - 1], b'e' | b'E'))
                {
                    i += 1;
                } else {
                    break;
                }
            }
        } else if is_name_start(c) || (c == ':' && brackets == 0 && !in_braces) {
            let allow_colon = brackets == 0 && !in_braces;
            i += c.len_utf8();
            for ch in s[i..].chars() {
                if !(is_name_continue(ch) || allow_colon && ch == ':') {
                    break;
                }
                i += ch.len_utf8();
            }
        } else {
            i += c.len_utf8();
            if i < s.len()
                && s.get(start..i + 1).is_some_and(|s| {
                    matches!(s, "==" | "!=" | "=~" | "!~" | "<=" | ">=" | "</" | ">/")
                })
            {
                i += 1;
            }
            if c == '[' {
                brackets += 1;
            } else if c == ']' {
                brackets = brackets.saturating_sub(1);
            } else if c == '{' {
                in_braces = true;
            } else if c == '}' {
                in_braces = false;
            }
        }
        out.push(Token {
            text: s[start..i].into(),
            pos: start,
            end: i,
            string: false,
            invalid_bytes: None,
        });
    }
    out.push(Token {
        text: String::new(),
        pos: s.len(),
        end: s.len(),
        string: false,
        invalid_bytes: None,
    });
    Ok(out)
}
impl Parser<'_> {
    fn peek(&self) -> &str {
        &self.tokens[self.i].text
    }
    fn pos(&self) -> usize {
        self.tokens[self.i].pos
    }
    fn annotation_position(&self, mut expr: &Expr, mut token: usize) -> usize {
        while let Expr::Paren(inner) = expr {
            expr = inner;
            token += 1;
        }
        self.tokens[token].pos
    }

    fn err<T>(&self, msg: impl Into<String>) -> Result<T> {
        Err(Error::new(msg).at(self.input, self.pos()))
    }
    fn take(&mut self) -> Token {
        let t = self.tokens[self.i].clone();
        if self.i + 1 < self.tokens.len() {
            self.i += 1;
        }
        t
    }
    fn eat(&mut self, s: &str) -> bool {
        if !self.tokens[self.i].string && self.peek().eq_ignore_ascii_case(s) {
            self.take();
            true
        } else {
            false
        }
    }
    fn expect(&mut self, s: &str) -> Result<()> {
        if self.eat(s) {
            Ok(())
        } else {
            self.err(format!("expected {s:?}, found {:?}", self.peek()))
        }
    }
    fn labels(&mut self) -> Result<Vec<String>> {
        self.expect("(")?;
        let mut v = vec![];
        if self.eat(")") {
            return Ok(v);
        }
        loop {
            let t = self.take();
            t.require_utf8(self.input)?;
            if t.text.is_empty()
                || (!t.string && (!valid_unquoted_label(&t.text) || is_special_number(&t.text)))
            {
                return Err(
                    Error::new(format!("invalid label name for grouping: {:?}", t.text))
                        .at(self.input, t.pos),
                );
            }
            v.push(t.text);
            if self.eat(")") {
                break;
            }
            self.expect(",")?;
            if self.eat(")") {
                break;
            }
        }
        Ok(v)
    }
    fn grouping(&mut self) -> Result<Option<Grouping>> {
        let without = if self.eat("by") {
            false
        } else if self.eat("without") {
            true
        } else {
            return Ok(None);
        };
        Ok(Some(Grouping {
            without,
            labels: self.labels()?,
        }))
    }
    fn expression(&mut self, min: u8) -> Result<Expr> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return self.err("expression nesting exceeds depth budget");
        }
        let position = self.pos();
        let mut left = self.primary()?;
        while !self.tokens[self.i].string {
            let op = self.peek().to_ascii_lowercase();
            let bp = match op.as_str() {
                "or" => 1,
                "and" | "unless" => 2,
                "==" | "!=" | "<" | ">" | "<=" | ">=" | "</" | ">/" => 3,
                "+" | "-" => 4,
                "*" | "/" | "%" | "atan2" => 5,
                "^" => 6,
                _ => break,
            };
            if bp < min {
                break;
            }
            self.take();
            self.charge_node()?;
            let mut m = Matching {
                bool_: self.eat("bool"),
                ..Matching::default()
            };
            if self.eat("on") {
                m.on = true;
                m.labels = Some(self.labels()?);
            } else if self.eat("ignoring") {
                m.labels = Some(self.labels()?);
            }
            if m.labels.is_some() {
                if self.eat("group_left") {
                    m.group = Some(true);
                } else if self.eat("group_right") {
                    m.group = Some(false);
                }
            }
            if m.group.is_some() && self.peek() == "(" && !self.tokens[self.i].string {
                m.include = self.labels()?;
            }
            self.parse_fill_modifiers(&mut m)?;
            if m.on
                && m.include
                    .iter()
                    .any(|x| m.labels.as_ref().unwrap().contains(x))
            {
                return self.err("label must not occur in both on and group clause");
            }
            let right = self.expression(if op == "^" { bp } else { bp + 1 })?;
            let lt = left.type_of();
            let rt = right.type_of();
            self.validate_fill_modifiers(&m, &op, lt, rt, position)?;
            if !matches!(lt, Type::Scalar | Type::Vector)
                || !matches!(rt, Type::Scalar | Type::Vector)
            {
                return self.err("binary expression requires scalars or instant vectors");
            }
            let set = matches!(op.as_str(), "and" | "or" | "unless");
            let cmp = matches!(op.as_str(), "==" | "!=" | "<" | ">" | "<=" | ">=");
            if m.bool_ && !cmp {
                return self.err("bool modifier is only valid for comparison operators");
            }
            if cmp && lt == Type::Scalar && rt == Type::Scalar && !m.bool_ {
                return self.err("scalar comparisons must use bool modifier");
            }
            if set && (lt != Type::Vector || rt != Type::Vector || m.group.is_some()) {
                return self.err("set operators require vectors and disallow grouping modifiers");
            }
            if is_trim(&op)
                && (lt != Type::Vector || rt != Type::Vector)
                && m.labels.as_ref().is_some_and(Vec::is_empty)
            {
                m = Matching::default();
            }
            if m.labels.is_some() && (lt != Type::Vector || rt != Type::Vector) {
                return self.err("vector matching only allowed between instant vectors");
            }
            if m.group.is_some() && (lt != Type::Vector || rt != Type::Vector) {
                return self.err("group matching only allowed between instant vectors");
            }
            self.positions.push(NodePosition::Binary(position));
            left = Expr::Binary {
                op,
                lhs: Box::new(left),
                rhs: Box::new(right),
                matching: m,
            };
        }
        self.depth -= 1;
        Ok(left)
    }
    fn charge_node(&mut self) -> Result<()> {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return self.err("expression exceeds node budget");
        }
        Ok(())
    }
    fn primary(&mut self) -> Result<Expr> {
        self.charge_node()?;
        let position = self.pos();
        let mut expr;
        if self.eat("+") || self.eat("-") {
            let negative = self.tokens[self.i - 1].text == "-";
            let inner = self.expression(6)?;
            if !matches!(inner.type_of(), Type::Scalar | Type::Vector) {
                return self.err("unary expression requires scalar or instant vector");
            }
            if let Expr::Number(n) = inner {
                return Ok(Expr::Number(if negative { -n } else { n }));
            }
            return Ok(Expr::Unary {
                negative,
                expr: Box::new(inner),
            });
        } else if self.eat("(") {
            expr = Expr::Paren(Box::new(self.expression(0)?));
            self.expect(")")?;
        } else if self.tokens[self.i].string {
            expr = Expr::String(self.take().into_literal());
        } else if let Some(number) = scalar_literal(self.peek()) {
            self.take();
            expr = Expr::Number(number);
        } else if self.peek() == "{" {
            expr = self.selector(None, position)?;
        } else {
            let t = self.take();
            let name = t.text.to_ascii_lowercase();
            if !t
                .text
                .chars()
                .next()
                .is_some_and(|c| c == ':' || is_name_start(c))
                || matches!(
                    name.as_str(),
                    "atan2" | "bool" | "on" | "ignoring" | "group_left" | "group_right"
                )
            {
                return Err(Error::new("expected expression").at(self.input, t.pos));
            }
            if is_aggregate(&name)
                && matches!(
                    self.peek().to_ascii_lowercase().as_str(),
                    "(" | "by" | "without"
                )
            {
                let pre = self.grouping()?;
                self.expect("(")?;
                let mut operand_token = self.i;
                let first = self.expression(0)?;
                let (param, param_position, inner) = if matches!(
                    name.as_str(),
                    "topk" | "bottomk" | "quantile" | "count_values" | "limitk" | "limit_ratio"
                ) {
                    self.expect(",")?;
                    let position = self.annotation_position(&first, operand_token);
                    operand_token = self.i;
                    (Some(Box::new(first)), Some(position), self.expression(0)?)
                } else {
                    (None, None, first)
                };
                let operand_position = self.annotation_position(&inner, operand_token);
                self.expect(")")?;
                let post = self.grouping()?;
                if pre.is_some() && post.is_some() {
                    return self.err("aggregation grouping specified twice");
                }
                if inner.type_of() != Type::Vector {
                    return self.err("aggregation requires instant vector");
                }
                if let Some(p) = &param {
                    let ty = if name == "count_values" {
                        Type::String
                    } else {
                        Type::Scalar
                    };
                    if p.type_of() != ty {
                        return self.err("invalid aggregation parameter type");
                    }
                }
                self.positions.push(NodePosition::Aggregate {
                    operation: t.pos,
                    operand: operand_position,
                    parameter: param_position,
                });
                expr = Expr::Aggregate {
                    op: name,
                    grouping: pre.or(post).unwrap_or_else(Grouping::none),
                    param,
                    expr: Box::new(inner),
                };
            } else if self.eat("(") {
                let signature = crate::functions::signature(&t.text).ok_or_else(|| {
                    Error::unsupported(format!("unsupported function {}", t.text))
                        .at(self.input, t.pos)
                })?;
                let is_info = t.text == "info";
                let detailed_errors = is_info || uses_prometheus_call_diagnostics(&t.text);
                let mut args = vec![];
                let mut arg_positions = vec![];
                let mut arg_starts = vec![];
                if !self.eat(")") {
                    loop {
                        let token = self.i;
                        if detailed_errors {
                            arg_starts.push(self.pos());
                        }
                        // Only a bare selector can pass the shape check on info's second arg.
                        // Defer the empty-matcher check so invalid shapes get the info error.
                        let previous = self.defer_empty_matcher_check;
                        self.defer_empty_matcher_check |= is_info && args.len() == 1;
                        let argument = self.expression(0);
                        self.defer_empty_matcher_check = previous;
                        let argument = argument?;
                        arg_positions.push(self.annotation_position(&argument, token));
                        args.push(argument);
                        if self.eat(")") {
                            break;
                        }
                        if is_info && self.peek() == "{" && !self.tokens[self.i].string {
                            return self.err("unexpected \"{\"");
                        }
                        self.expect(",")?;
                        if detailed_errors && self.peek() == ")" && !self.tokens[self.i].string {
                            return Err(prometheus_parse_error_at(
                                "trailing commas not allowed in function call args",
                                self.input,
                                self.tokens[self.i - 1].pos,
                            ));
                        }
                    }
                }
                if is_info {
                    check_info_call(&signature, &args, t.pos, &arg_starts, self.input)?;
                } else if detailed_errors {
                    check_prometheus_call(
                        &t.text,
                        &signature,
                        &args,
                        t.pos,
                        &arg_starts,
                        self.input,
                    )?;
                } else {
                    check_call(&t.text, &signature, &args).map_err(|e| e.at(self.input, t.pos))?;
                }
                self.positions.push(NodePosition::Call {
                    operation: t.pos,
                    arguments: arg_positions,
                });
                expr = Expr::Call { name: t.text, args };
            } else {
                expr = self.selector(Some(t.text), position)?;
            }
        }
        let mut had_range = false;
        let mut had_offset = false;
        let mut had_at = false;
        loop {
            if self.eat("[") {
                if had_range {
                    return self
                        .err("range must follow selector/expression before timing modifiers");
                }
                let (range, range_expr) = self.duration()?;
                if self.eat(":") {
                    let (step, step_expr) = if self.peek() == "]" {
                        (None, None)
                    } else {
                        let (step, expression) = self.duration()?;
                        (Some(step), expression)
                    };
                    self.expect("]")?;
                    if expr.type_of() != Type::Vector {
                        return self.err("subquery requires instant vector");
                    }
                    self.charge_node()?;
                    expr = Expr::Subquery {
                        expr: Box::new(expr),
                        range,
                        step,
                        timing: Timing {
                            range_expr,
                            step_expr,
                            ..Timing::default()
                        },
                    };
                    // The subquery has its own timing modifiers. Those already
                    // parsed belong to the instant vector inside it.
                    had_at = false;
                    had_offset = false;
                } else {
                    if had_at || had_offset {
                        return self
                            .err("range must follow selector/expression before timing modifiers");
                    }
                    self.expect("]")?;
                    if let Expr::Selector {
                        range: r @ None,
                        timing,
                        ..
                    } = &mut expr
                    {
                        *r = Some(range);
                        timing.range_expr = range_expr;
                    } else {
                        return self
                            .err("ranges only allowed for vector selectors; use subquery colon");
                    }
                }
                had_range = true;
            } else if self.eat("offset") {
                if had_offset {
                    return self.err("offset modifier specified twice");
                }
                let (offset, nanos, offset_expr) = self.offset_duration()?;
                match &mut expr {
                    Expr::Selector { timing, .. } | Expr::Subquery { timing, .. } => {
                        timing.offset = offset;
                        timing.offset_submillis_nanos = nanos;
                        timing.offset_expr = offset_expr;
                    }
                    _ => return self.err("offset must follow selector or subquery"),
                }
                had_offset = true;
            } else if self.eat("@") {
                let at = if self.eat("start") {
                    self.expect("(")?;
                    self.expect(")")?;
                    At::Start
                } else if self.eat("end") {
                    self.expect("(")?;
                    self.expect(")")?;
                    At::End
                } else {
                    let sign = if self.eat("-") {
                        -1.0
                    } else {
                        self.eat("+");
                        1.0
                    };
                    let t = self.take();
                    if t.string {
                        let raw = &self.input[t.pos..t.end];
                        let quoted = if raw.len() > 10 {
                            let end = raw.char_indices().nth(10).map_or(raw.len(), |(i, _)| i);
                            format!("{}...", quote_string(&raw.as_bytes()[..end]))
                        } else {
                            quote_string(raw.as_bytes())
                        };
                        return Err(Error::new(format!(
                            "unexpected string {quoted} in @, expected timestamp"
                        ))
                        .at(self.input, t.pos));
                    }
                    let millis = match number(&t.text) {
                        Ok(n) => {
                            let seconds = n * sign;
                            seconds_to_millis(seconds).ok_or_else(|| {
                                let value = match seconds {
                                    f64::INFINITY => "+Inf".into(),
                                    f64::NEG_INFINITY => "-Inf".into(),
                                    _ => format!("{seconds:.6}"),
                                };
                                Error::new(format!(
                                    "timestamp out of bounds for @ modifier: {value}"
                                ))
                                .at(self.input, position)
                            })?
                        }
                        Err(_) => {
                            let ms = duration_ms(&t.text).map_err(|e| e.at(self.input, t.pos))?;
                            if sign < 0.0 {
                                -ms
                            } else {
                                ms
                            }
                        }
                    };
                    At::Timestamp(millis)
                };
                if had_at {
                    return Err(Error::new("@ <timestamp> may not be set multiple times")
                        .at(self.input, position));
                }
                match &mut expr {
                    Expr::Selector { timing, .. } | Expr::Subquery { timing, .. } => {
                        timing.at = Some(at)
                    }
                    _ => {
                        return Err(Error::new("@ modifier must be preceded by an instant vector selector or range vector selector or a subquery")
                            .at(self.input, position));
                    }
                }
                had_at = true;
            } else {
                let modifier = if self.eat("anchored") {
                    RangeModifier::Anchored
                } else if self.eat("smoothed") {
                    RangeModifier::Smoothed
                } else {
                    break;
                };
                let pos = self.tokens[self.i - 1].pos;
                let name = match modifier {
                    RangeModifier::Anchored => "anchored",
                    RangeModifier::Smoothed => "smoothed",
                };
                let timing = match &mut expr {
                    Expr::Selector { timing, .. } => timing,
                    Expr::Subquery { .. } => {
                        return Err(Error::new(format!(
                            "{name} modifier is not supported for subqueries"
                        ))
                        .at(self.input, pos));
                    }
                    _ => {
                        return Err(Error::new(format!("{name} modifier not implemented"))
                            .at(self.input, pos))
                    }
                };
                if timing
                    .range_modifier
                    .is_some_and(|previous| previous != modifier)
                {
                    return Err(Error::new(
                        "anchored and smoothed modifiers cannot be used together",
                    )
                    .at(self.input, pos));
                }
                if modifier == RangeModifier::Smoothed && timing.range_modifier.is_none() {
                    self.positions.push(NodePosition::Selector(position));
                }
                timing.range_modifier = Some(modifier);
            }
        }
        Ok(expr)
    }
    fn selector(&mut self, metric: Option<String>, position: usize) -> Result<Expr> {
        let mut matchers = vec![];
        if let Some(m) = &metric {
            matchers.push(Matcher::new("__name__".into(), MatchOp::Eq, m.clone())?);
        }
        if self.eat("{") && !self.eat("}") {
            loop {
                let t = self.take();
                let matcher_position = t.pos;
                t.require_utf8(self.input)?;
                let (name, op, value) = if t.string
                    && !self.tokens[self.i].string
                    && matches!(self.peek(), "," | "}")
                {
                    ("__name__".into(), MatchOp::Eq, t)
                } else {
                    if !t.string && !valid_unquoted_label(&t.text) {
                        return Err(Error::new("invalid unquoted label name").at(self.input, t.pos));
                    }
                    let op = match (self.tokens[self.i].string, self.peek()) {
                        (false, "=") => MatchOp::Eq,
                        (false, "!=") => MatchOp::Ne,
                        (false, "=~") => MatchOp::Re,
                        (false, "!~") => MatchOp::Nre,
                        _ => return self.err("expected label matching operator (=, !=, =~, !~)"),
                    };
                    self.take();
                    if !self.tokens[self.i].string {
                        return self.err("matcher value must be a string literal");
                    }
                    (t.text, op, self.take())
                };
                value.require_utf8(self.input)?;
                if let Some(metric) = &metric {
                    if name == "__name__" {
                        return Err(Error::new(format!(
                            "metric name must not be set twice: {metric:?} or {:?}",
                            value.text
                        ))
                        .at(self.input, position));
                    }
                }
                matchers.push(
                    Matcher::new(name, op, value.text)
                        .map_err(|e| e.at(self.input, matcher_position))?,
                );
                if self.eat("}") {
                    break;
                }
                self.expect(",")?;
                if self.eat("}") {
                    break;
                }
            }
        }
        if !self.defer_empty_matcher_check && matchers.iter().all(|m| m.matches("")) {
            return Err(
                Error::new("vector selector must contain at least one non-empty matcher")
                    .at(self.input, position),
            );
        }
        Ok(Expr::Selector {
            name: metric,
            matchers,
            range: None,
            timing: Timing::default(),
        })
    }
}
pub fn valid_label(s: &str) -> bool {
    let mut c = s.chars();
    c.next()
        .is_some_and(|x| x.is_ascii_alphabetic() || x == '_')
        && c.all(|x| x.is_ascii_alphanumeric() || x == '_')
}
pub fn number(s: &str) -> Result<f64> {
    match s.to_ascii_lowercase().as_str() {
        "inf" | "+inf" => Ok(f64::INFINITY),
        "-inf" => Ok(f64::NEG_INFINITY),
        "nan" => Ok(f64::NAN),
        _ => {
            if s.starts_with("0x") || s.starts_with("0X") {
                u64::from_str_radix(&s[2..], 16)
                    .map(|x| x as f64)
                    .map_err(|_| Error::new("invalid number"))
            } else {
                s.parse().map_err(|_| Error::new("invalid number"))
            }
        }
    }
}
fn scalar_literal(s: &str) -> Option<f64> {
    let first = *s.as_bytes().first()?;
    if !first.is_ascii_digit() && first != b'.' && !is_special_number(s) {
        return None;
    }
    if let Ok(value) = number(s) {
        return Some(value);
    }
    if !first.is_ascii_digit() {
        return None;
    }
    let ms = duration_ms(s).ok()?;
    // Prometheus parses duration literals as signed 64-bit nanoseconds.
    (ms <= i64::MAX / 1_000_000).then_some((ms / 1000) as f64 + (ms % 1000) as f64 / 1000.0)
}
pub fn duration_ms(s: &str) -> Result<i64> {
    if let Ok(n) = number(s) {
        return seconds_to_millis(n)
            .filter(|_| n >= 0.0)
            .ok_or_else(|| Error::new("invalid duration"));
    }
    let mut rest = s;
    let mut total = 0i64;
    let mut last = i64::MAX;
    while !rest.is_empty() {
        let len = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        let n = rest[..len]
            .parse::<i64>()
            .map_err(|_| Error::new("invalid duration"))?;
        rest = &rest[len..];
        let (unit, ms) = [
            ("ms", 1),
            ("s", 1000),
            ("m", 60_000),
            ("h", 3_600_000),
            ("d", 86_400_000),
            ("w", 604_800_000),
            ("y", 31_536_000_000),
        ]
        .into_iter()
        .find(|(u, _)| rest.starts_with(u))
        .ok_or_else(|| Error::new("invalid duration unit"))?;
        if ms >= last {
            return Err(Error::new("duration units must be in descending order"));
        }
        last = ms;
        rest = &rest[unit.len()..];
        total = n
            .checked_mul(ms)
            .and_then(|v| total.checked_add(v))
            .ok_or_else(|| Error::new("duration overflow"))?;
    }
    Ok(total)
}
fn seconds_to_millis(seconds: f64) -> Option<i64> {
    let ms = (seconds * 1000.0).round();
    // i64::MAX rounds up to 2^63 when converted to f64.
    (i64::MIN as f64..-(i64::MIN as f64))
        .contains(&ms)
        .then_some(ms as i64)
}
fn is_aggregate(s: &str) -> bool {
    matches!(
        s,
        "sum"
            | "count"
            | "group"
            | "avg"
            | "min"
            | "max"
            | "stddev"
            | "stdvar"
            | "topk"
            | "bottomk"
            | "count_values"
            | "quantile"
            | "limitk"
            | "limit_ratio"
    )
}
fn check_call(name: &str, signature: &crate::functions::Signature, args: &[Expr]) -> Result<()> {
    let min = signature.args.len() - usize::from(signature.variadic != 0);
    if args.len() < min && signature.variadic != 0 {
        return Err(Error::new(format!(
            "{name} requires at least {min} arguments"
        )));
    }
    if args.len() < min
        || (signature.variadic >= 0 && args.len() > min + signature.variadic as usize)
    {
        return Err(Error::new(format!(
            "{name} expects {} arguments, got {}",
            signature.args.len(),
            args.len()
        )));
    }
    for (i, a) in args.iter().enumerate() {
        let t = signature.args[i.min(signature.args.len() - 1)];
        if a.type_of() != t {
            return Err(Error::new(format!(
                "{name} argument {} expects {t:?}, got {:?}",
                i + 1,
                a.type_of()
            )));
        }
    }
    Ok(())
}

fn uses_prometheus_call_diagnostics(name: &str) -> bool {
    // Keep the diagnostics of stable functions that already have callers.
    matches!(
        name,
        "integral"
            | "histogram_quantiles"
            | "sort_by_label"
            | "sort_by_label_desc"
            | "mad_over_time"
            | "ts_of_min_over_time"
            | "ts_of_max_over_time"
            | "ts_of_first_over_time"
            | "ts_of_last_over_time"
            | "double_exponential_smoothing"
            | "start"
            | "end"
            | "step"
            | "range"
            | "min_of"
            | "max_of"
    )
}

fn prometheus_call_arity_error(
    name: &str,
    signature: &crate::functions::Signature,
    got: usize,
) -> Option<String> {
    let n_args = signature.args.len();
    if signature.variadic == 0 {
        return (got != n_args)
            .then(|| format!("expected {n_args} argument(s) in call to {name:?}, got {got}"));
    }
    let min = n_args - 1;
    match got {
        n if n < min => Some(format!(
            "expected at least {min} argument(s) in call to {name:?}, got {n}"
        )),
        n if signature.variadic > 0 && n > min + signature.variadic as usize => {
            let max = min + signature.variadic as usize;
            Some(format!(
                "expected at most {max} argument(s) in call to {name:?}, got {n}"
            ))
        }
        _ => None,
    }
}

fn prometheus_call_type_error(name: &str, expected: Type, actual: Type) -> String {
    let type_name = |ty| match ty {
        Type::Scalar => "scalar",
        Type::String => "string",
        Type::Matrix => "range vector",
        Type::Vector => "instant vector",
    };
    format!(
        "expected type {} in call to function {name:?}, got {}",
        type_name(expected),
        type_name(actual)
    )
}

fn prometheus_parse_error_at(message: impl Into<String>, input: &str, position: usize) -> Error {
    let mut error = Error::new(message).at(input, position);
    // Prometheus reports a one-based byte column for syntax diagnostics.
    error.column = input[..error.position].rsplit('\n').next().unwrap().len() + 1;
    error
}

fn check_prometheus_call(
    name: &str,
    signature: &crate::functions::Signature,
    args: &[Expr],
    call: usize,
    starts: &[usize],
    input: &str,
) -> Result<()> {
    if let Some(message) = prometheus_call_arity_error(name, signature, args.len()) {
        return Err(prometheus_parse_error_at(message, input, call));
    }
    for (i, (arg, &start)) in args.iter().zip(starts).enumerate() {
        let expected = signature.args[i.min(signature.args.len() - 1)];
        let actual = arg.type_of();
        if actual != expected {
            return Err(prometheus_parse_error_at(
                prometheus_call_type_error(name, expected, actual),
                input,
                start,
            ));
        }
    }
    Ok(())
}

fn check_info_call(
    signature: &crate::functions::Signature,
    args: &[Expr],
    call: usize,
    starts: &[usize],
    input: &str,
) -> Result<()> {
    if let Some(message) = prometheus_call_arity_error("info", signature, args.len()) {
        return Err(prometheus_parse_error_at(message, input, call));
    }
    let (message, position) = match args {
        [_, second] if second.type_of() != Type::Vector => (
            prometheus_call_type_error("info", Type::Vector, second.type_of()),
            call,
        ),
        [_, Expr::Selector { name: Some(_), .. }] => (
            "expected label selectors only, got vector selector instead".into(),
            starts[1],
        ),
        [_, second] if !matches!(second, Expr::Selector { .. }) => {
            ("expected label selectors only".into(), starts[1])
        }
        [first, ..] if first.type_of() != Type::Vector => (
            prometheus_call_type_error("info", Type::Vector, first.type_of()),
            starts[0],
        ),
        _ => return Ok(()),
    };
    Err(prometheus_parse_error_at(message, input, position))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integral_accepts_a_range_vector_and_optional_scalar() {
        for query in [
            "integral(metric[5s])",
            "integral((metric + 0)[5s:1s], scalar(strategy))",
            "integral((metric[5s]), +Inf)",
            "integral(metric[5s], NaN)",
            "integral(metric[5s], -0)",
            "integral(metric[5s], 3)",
        ] {
            assert_eq!(
                parse(query)
                    .unwrap_or_else(|err| panic!("{query}: {err}"))
                    .type_of(),
                Type::Vector,
                "{query}"
            );
        }
    }

    #[test]
    fn integral_reports_argument_errors_at_their_source() {
        for (query, line, column, message) in [
            (
                "integral()",
                1,
                1,
                "expected at least 1 argument(s) in call to \"integral\", got 0",
            ),
            (
                "integral(metric[5s], 0, 1)",
                1,
                1,
                "expected at most 2 argument(s) in call to \"integral\", got 3",
            ),
            (
                "integral(metric[5s],)",
                1,
                20,
                "trailing commas not allowed in function call args",
            ),
            (
                "integral(metric, 0)",
                1,
                10,
                "expected type range vector in call to function \"integral\", got instant vector",
            ),
            (
                "integral(metric[5s],\n (vector(1)))",
                2,
                2,
                "expected type scalar in call to function \"integral\", got instant vector",
            ),
            (
                "integral(metric[5s], metric[5s:1s])",
                1,
                22,
                "expected type scalar in call to function \"integral\", got range vector",
            ),
        ] {
            let error = parse(query).unwrap_err();
            assert_eq!((error.line, error.column), (line, column), "{query}");
            assert_eq!(error.message, message, "{query}");
            assert!(!error.unsupported, "{query}");
        }
    }

    #[test]
    fn info_accepts_only_label_matchers_in_its_optional_argument() {
        let signature = crate::functions::signature("info").unwrap();
        assert_eq!(signature.args, [Type::Vector, Type::Vector]);
        assert_eq!(signature.variadic, 1);
        assert_eq!(signature.result, Type::Vector);

        for query in [
            "info(metric)",
            "info(metric, {})",
            r#"info(metric, {version=~".*"})"#,
            r#"info(metric, {__name__!="target_info"})"#,
            r#"info(metric, {"build_info"})"#,
            r#"info(info(metric, {}), {__name__="build_info", version=""} @ end() offset -step())"#,
        ] {
            let parsed = parse_query(query).unwrap_or_else(|err| panic!("{query}: {err}"));
            assert_eq!(parsed.expr().type_of(), Type::Vector, "{query}");
            let Expr::Call { args, .. } = parsed.expr() else {
                panic!("expected info call: {query}");
            };
            if let Some(arg) = args.get(1) {
                assert!(
                    matches!(
                        arg,
                        Expr::Selector {
                            name: None,
                            range: None,
                            ..
                        }
                    ),
                    "{query}"
                );
            }
            assert!(parsed
                .annotation_positions()
                .contains_key(&expr_key(parsed.expr())));
        }

        for query in [
            "{}",
            r#"abs({version=~".*"})"#,
            "info({}, {})",
            "info(metric, {}) or {}",
            "info(info({}, {}), {})",
        ] {
            assert_eq!(
                parse(query).unwrap_err().message,
                "vector selector must contain at least one non-empty matcher",
                "{query}"
            );
        }
    }

    #[test]
    fn info_reports_arity_type_and_selector_errors_at_their_source() {
        let cases = [
            (
                "info()",
                0,
                "expected at least 1 argument(s) in call to \"info\", got 0",
            ),
            (
                "info(metric, {}, extra)",
                0,
                "expected at most 2 argument(s) in call to \"info\", got 3",
            ),
            (
                "info(metric,)",
                11,
                "trailing commas not allowed in function call args",
            ),
            (
                "info(metric, target_info)",
                13,
                "expected label selectors only, got vector selector instead",
            ),
            ("info(metric, ({}))", 13, "expected label selectors only"),
            (
                "info(metric, {} + metric)",
                13,
                "expected label selectors only",
            ),
            (
                "info(metric, vector(1))",
                13,
                "expected label selectors only",
            ),
            (
                "info(metric, 1)",
                0,
                "expected type instant vector in call to function \"info\", got scalar",
            ),
            (
                "info(metric, {}[1m])",
                0,
                "expected type instant vector in call to function \"info\", got range vector",
            ),
            (
                "info(metric, {}[1m:])",
                0,
                "expected type instant vector in call to function \"info\", got range vector",
            ),
            (
                "info((1), {})",
                5,
                "expected type instant vector in call to function \"info\", got scalar",
            ),
            (
                "info((1), 2)",
                0,
                "expected type instant vector in call to function \"info\", got scalar",
            ),
            (
                "info((1), metric)",
                10,
                "expected label selectors only, got vector selector instead",
            ),
        ];
        for (query, position, message) in cases {
            let error = parse(query).unwrap_err();
            assert_eq!(error.position, position, "{query}: {error}");
            assert_eq!(error.message, message, "{query}");
            assert!(!error.unsupported, "{query}");
        }
    }

    #[test]
    fn info_reports_selector_and_at_errors_at_their_source() {
        for (query, offset, message) in [
            (
                "info({}, {})",
                5,
                "vector selector must contain at least one non-empty matcher",
            ),
            (r#"info(metric, "build_info"{})"#, 25, "unexpected \"{\""),
            (
                "info(metric, {} @ 0 @ 1)",
                13,
                "@ <timestamp> may not be set multiple times",
            ),
            (
                "info(metric, {} @ NaN)",
                13,
                "timestamp out of bounds for @ modifier: NaN",
            ),
            (
                r#"info(metric, {} @ "1")"#,
                18,
                r#"unexpected string "\"1\"" in @, expected timestamp"#,
            ),
        ] {
            let error = parse(query).unwrap_err();
            assert_eq!(error.position, offset, "{query}: {error}");
            assert_eq!(error.message, message, "{query}");
        }
        let error = parse(r#"info(metric, {release=~"v[0-9"})"#).unwrap_err();
        assert_eq!(error.position, 14);
        assert_eq!(
            error.message,
            "error parsing regexp: missing closing ]: `[0-9`"
        );
    }

    #[test]
    fn replacement_rune_in_source_points_to_the_opening_quote_in_bytes() {
        for quote in ['"', '\'', '`'] {
            for (prefix, line, column) in [
                ("histogram_quantiles(h, ", 1, 24),
                ("温度 or histogram_quantiles(h, ", 1, 34),
                ("温度 or\n  histogram_quantiles(h, ", 2, 26),
            ] {
                let query = format!("{prefix}{quote}a\u{fffd}b{quote}, .5)");
                let error = parse(&query).unwrap_err();
                assert_eq!((error.line, error.column), (line, column), "{query:?}");
                assert_eq!(error.position, prefix.len(), "{query:?}");
                assert_eq!(error.message, "invalid UTF-8 rune", "{query:?}");
            }
        }
    }

    #[test]
    fn ascii_escapes_keep_their_quote_specific_meaning() {
        for quote in ['"', '\'', '`'] {
            for source in [r"\ufffd", r"\xff"] {
                let query = format!("{quote}{source}{quote}");
                let Expr::String(value) = parse(&query).unwrap() else {
                    panic!("expected a string literal: {query:?}");
                };
                if quote == '`' {
                    assert_eq!(value.as_str(), Some(source));
                } else {
                    assert_eq!(value.to_string_lossy(), "\u{fffd}");
                    assert_eq!(value.as_str(), (source == r"\ufffd").then_some("\u{fffd}"));
                }
            }
        }
    }

    #[test]
    fn byte_escapes_are_distinct_from_a_valid_replacement_character() {
        let Expr::String(invalid) = parse(r#""a\305z""#).unwrap() else {
            panic!("expected string literal");
        };
        assert_eq!(invalid.as_str(), None);
        assert_eq!(invalid.quoted(), r#""a\xc5z""#);
        assert_eq!(invalid.to_string_lossy(), "a�z");

        let Expr::String(valid) = parse(r#""\xef\xbf\xbd""#).unwrap() else {
            panic!("expected string literal");
        };
        assert_eq!(valid.label_name(), Some("�"));
        assert_eq!(valid.quoted(), "\"�\"");
    }

    #[test]
    fn quoted_selector_names_keep_their_exact_utf8() {
        let parsed = parse(r#"{"o\u0308", "場所"="東京", "service.name"=~"a.*",}[5m]"#).unwrap();
        let Expr::Selector {
            name,
            matchers,
            range,
            ..
        } = parsed
        else {
            panic!("expected range selector");
        };
        assert_eq!(name, None);
        assert_eq!(range, Some(300_000));
        assert_eq!(matchers.len(), 3);
        assert_eq!(matchers[0].name, "__name__");
        assert_eq!(matchers[0].op, MatchOp::Eq);
        assert_eq!(matchers[0].value, "o\u{0308}");
        assert!(!matchers[0].matches("ö"));
        assert_eq!(matchers[1].name, "場所");
        assert!(matchers[1].matches("東京"));
        assert_eq!(matchers[2].name, "service.name");
        assert!(matchers[2].matches("api"));
        assert!(matches!(parse(r#""o\u0308""#), Ok(Expr::String(_))));
    }

    #[test]
    fn quoted_selector_still_requires_a_well_formed_nonempty_match() {
        for invalid in [
            r#"{"service.name"=~".*"}"#,
            r#"{""}"#,
            r#"{"温度" "場所"="東京"}"#,
            r#"{"場所" "=" "東京"}"#,
            r#"metric{"温度"}"#,
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn selector_and_subquery_have_independent_timing() {
        for query in [
            "metric @ start() offset 1m[1h:1m] offset -16s @ end()",
            "metric offset 1m @ start()[1h:1m] @ end() offset -16s",
        ] {
            let Expr::Subquery {
                expr,
                range,
                step,
                timing,
            } = parse(query).unwrap()
            else {
                panic!("expected subquery");
            };
            assert_eq!(range, 3_600_000);
            assert_eq!(step, Some(60_000));
            assert_eq!(timing.at, Some(At::End));
            assert_eq!(timing.offset, -16_000);
            let Expr::Selector { range, timing, .. } = *expr else {
                panic!("expected instant selector");
            };
            assert_eq!(range, None);
            assert_eq!(timing.at, Some(At::Start));
            assert_eq!(timing.offset, 60_000);
        }
    }

    #[test]
    fn range_and_subquery_timing_constraints_still_apply() {
        for invalid in [
            "metric @ start()[5m]",
            "metric offset 1m[5m]",
            "metric[5m][1h:]",
            "1[1h:]",
            "metric @ 0 @ 1[5m:]",
            "metric @ 0[5m:] @ 1 @ 2",
            "metric offset 0s offset 1m[5m:]",
            "metric offset 1m[5m:] offset 0s offset 1m",
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
        assert!(parse("metric[5m] @ start() offset 1m").is_ok());
        assert!(parse("metric offset 1m[5m:]").is_ok());
    }

    #[test]
    fn alerting_guide_promql_expressions_parse_cleanly() {
        let guide = include_str!("../../../../docs/alerting.md");
        let mut exprs = Vec::new();
        let mut lines = guide.lines().peekable();
        while let Some(line) = lines.next() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("expr:") {
                let rest = rest.trim();
                if rest == "|" || rest == ">" {
                    let mut block = Vec::new();
                    let base_indent = line.len() - line.trim_start().len();
                    while let Some(next_line) = lines.peek() {
                        if next_line.trim().is_empty() {
                            lines.next();
                            continue;
                        }
                        let indent = next_line.len() - next_line.trim_start().len();
                        if indent <= base_indent {
                            break;
                        }
                        block.push(next_line.trim());
                        lines.next();
                    }
                    exprs.push(block.join(" "));
                } else if !rest.is_empty() {
                    let unquoted = rest
                        .strip_prefix('"')
                        .and_then(|s| s.strip_suffix('"'))
                        .or_else(|| rest.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
                        .unwrap_or(rest);
                    exprs.push(unquoted.to_owned());
                }
            }
        }
        assert!(
            exprs.len() >= 15,
            "expected >= 15 alerting PromQL rules in docs/alerting.md, extracted {}",
            exprs.len()
        );
        for expr in &exprs {
            parse(expr).unwrap_or_else(|err| {
                panic!("docs/alerting.md PromQL failed to parse: {expr}\nerror: {err}")
            });
        }
    }
}
