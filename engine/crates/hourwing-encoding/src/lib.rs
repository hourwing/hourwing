//! Hourwing sample encodings.
//!
//! - [`varint`]: LEB128 varints and a bounds-checked reader.
//! - [`decimal`]: lossless float <-> (mantissa, exponent) conversion.
//! - [`ints`]: integer run codecs (const, constant delta, delta, delta-of-delta).
//! - [`xor`]: byte-aligned XOR float codec for values that are not exact decimals.
//!
//! The columnar part page built from these lives in `hourwing-tablet-store` (`codec::page`).

pub mod decimal;
pub mod ints;
pub mod varint;
pub mod xor;

use std::fmt;

/// Error returned for malformed encoded input. Decoders never panic on bad input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError(pub &'static str);

impl DecodeError {
    pub const fn new(msg: &'static str) -> Self {
        DecodeError(msg)
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "decode error: {}", self.0)
    }
}

impl std::error::Error for DecodeError {}
