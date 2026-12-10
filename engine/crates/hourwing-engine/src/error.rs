//! Engine error type.

use std::fmt;
use std::io;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub enum Error {
    /// The request is malformed or unsupported (HTTP 400).
    Invalid(String),
    /// A bounded read exceeded its work or response limit.
    ReadLimit(&'static str),
    /// No readable replica covers this part of the requested interval (HTTP 503).
    CoverageGap {
        shard: usize,
        first_ms: i64,
        last_ms: i64,
    },
    /// An I/O operation failed; the store is fail-stopped (HTTP 503).
    Io(Arc<str>),
    /// Persistent data failed validation; recovery refuses to continue.
    Corrupt(String),
    /// The store fail-stopped earlier; carries the original cause.
    Failed(Arc<str>),
    /// The store is shutting down.
    Closed,
}

impl Error {
    pub fn io(context: impl fmt::Display, e: io::Error) -> Self {
        Error::Io(format!("{context}: {e}").into())
    }
    pub fn corrupt(msg: impl Into<String>) -> Self {
        Error::Corrupt(msg.into())
    }
    pub fn invalid(msg: impl Into<String>) -> Self {
        Error::Invalid(msg.into())
    }
    pub fn is_invalid(&self) -> bool {
        matches!(self, Error::Invalid(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Invalid(m) => write!(f, "invalid request: {m}"),
            Error::ReadLimit(m) => write!(f, "read limit: {m}"),
            Error::CoverageGap {
                shard,
                first_ms,
                last_ms,
            } => {
                write!(
                    f,
                    "shard {shard} missing history at {first_ms}..={last_ms} ms"
                )
            }
            Error::Io(m) => write!(f, "I/O error: {m}"),
            Error::Corrupt(m) => write!(f, "corrupt data: {m}"),
            Error::Failed(m) => write!(f, "store failed earlier: {m}"),
            Error::Closed => write!(f, "store is closed"),
        }
    }
}

impl std::error::Error for Error {}

impl From<hourwing_encoding::DecodeError> for Error {
    fn from(e: hourwing_encoding::DecodeError) -> Self {
        Error::Corrupt(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
