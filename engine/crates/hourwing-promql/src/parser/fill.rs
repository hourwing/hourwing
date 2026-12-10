//! Contextual binary matching modifiers for missing vector samples.

use super::{scalar_literal, Matching, Parser, Type};
use crate::{Error, Result};

enum Side {
    Both,
    Left,
    Right,
}

impl Parser<'_> {
    fn fill_side(&self) -> Option<Side> {
        let token = &self.tokens[self.i];
        if token.string {
            return None;
        }
        let next = self.tokens.get(self.i + 1)?;
        if next.string
            || next.text != "("
            || !self.input[token.end..next.pos]
                .bytes()
                .all(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
        {
            return None;
        }
        match token.text.to_ascii_lowercase().as_str() {
            "fill" => Some(Side::Both),
            "fill_left" => Some(Side::Left),
            "fill_right" => Some(Side::Right),
            _ => None,
        }
    }

    pub(super) fn parse_fill_modifiers(&mut self, matching: &mut Matching) -> Result<()> {
        while let Some(side) = self.fill_side() {
            let left = matches!(side, Side::Left | Side::Both);
            let right = matches!(side, Side::Right | Side::Both);
            if (left && matching.fill_left.is_some()) || (right && matching.fill_right.is_some()) {
                return self.err("a side may only have one fill modifier");
            }
            self.take();
            self.expect("(")?;
            let negative = self.eat("-");
            if !negative {
                self.eat("+");
            }
            let token = &self.tokens[self.i];
            let Some(value) = (!token.string).then(|| literal(&token.text)).flatten() else {
                return self.err("fill value must be a number or duration literal");
            };
            self.take();
            self.expect(")")?;
            let value = if negative { -value } else { value };
            if left {
                matching.fill_left = Some(value);
            }
            if right {
                matching.fill_right = Some(value);
            }
        }
        Ok(())
    }

    pub(super) fn validate_fill_modifiers(
        &self,
        matching: &Matching,
        op: &str,
        left: Type,
        right: Type,
        position: usize,
    ) -> Result<()> {
        if matching.fill_left.is_none() && matching.fill_right.is_none() {
            return Ok(());
        }
        let error = if left != Type::Vector || right != Type::Vector {
            "filling in missing series only allowed between instant vectors"
        } else if matches!(op, "and" | "or" | "unless") {
            "filling in missing series not allowed for set operators"
        } else {
            return Ok(());
        };
        Err(Error::new(error).at(self.input, position))
    }
}

fn literal(text: &str) -> Option<f64> {
    if text.eq_ignore_ascii_case("inf") {
        return Some(f64::INFINITY);
    }
    if text.eq_ignore_ascii_case("nan") {
        return Some(f64::NAN);
    }
    if !text
        .as_bytes()
        .first()
        .is_some_and(|b| b.is_ascii_digit() || *b == b'.')
    {
        return None;
    }

    // Prometheus tries a base-0 signed integer first, then a float or
    // duration. A leading zero therefore selects octal for integer digits.
    let hexadecimal = text.starts_with("0x") || text.starts_with("0X");
    let mut digits = if hexadecimal { &text[2..] } else { text };
    if hexadecimal {
        digits = digits.strip_prefix('_').unwrap_or(digits);
    }
    let digit = if hexadecimal {
        u8::is_ascii_hexdigit
    } else {
        u8::is_ascii_digit
    };
    for (i, b) in digits.bytes().enumerate() {
        if b == b'_'
            && (i == 0
                || !digit(&digits.as_bytes()[i - 1])
                || !digits.as_bytes().get(i + 1).is_some_and(digit))
        {
            return None;
        }
    }
    let normalized = digits.replace('_', "");
    if hexadecimal {
        return i64::from_str_radix(&normalized, 16).ok().map(|n| n as f64);
    }
    if let Some(octal) = normalized.strip_prefix('0') {
        if let Ok(n) = i64::from_str_radix(octal, 8) {
            return Some(n as f64);
        }
    }
    // Only bare numeric literals can use digit separators.
    if digits.contains('_') {
        return normalized.parse::<f64>().ok().filter(|n| n.is_finite());
    }
    scalar_literal(digits).filter(|n| n.is_finite())
}
