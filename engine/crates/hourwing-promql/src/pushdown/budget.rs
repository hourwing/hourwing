//! Hard per-query memory budget and pushdown execution errors.

use super::SymbolId;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Errors produced during tablet partial aggregation, wire serialization, or coordinator merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushdownError {
    /// Hard per-query memory ceiling exceeded; execution short-circuits before OOM.
    MemoryBudgetExceeded {
        used_bytes: usize,
        limit_bytes: usize,
    },
    /// Underlying PromQL evaluation error (e.g. histogram layout overflow or duplicate labelset).
    Eval(crate::Error),
    /// Malformed or truncated wire payload when decoding `TabletPartialBatch`.
    Codec(String),
    /// A tablet series referenced a `SymbolId` missing from its `SymbolResolver`.
    InvalidSymbol(SymbolId),
}

impl fmt::Display for PushdownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MemoryBudgetExceeded {
                used_bytes,
                limit_bytes,
            } => write!(
                f,
                "pushdown memory budget exceeded: requested {used_bytes} bytes > limit {limit_bytes} bytes"
            ),
            Self::Eval(err) => fmt::Display::fmt(err, f),
            Self::Codec(msg) => write!(f, "invalid tablet partial batch wire payload: {msg}"),
            Self::InvalidSymbol(id) => write!(f, "unresolved tablet symbol id {}", id.0),
        }
    }
}

impl std::error::Error for PushdownError {}

impl From<crate::Error> for PushdownError {
    fn from(err: crate::Error) -> Self {
        Self::Eval(err)
    }
}

impl From<PushdownError> for crate::Error {
    fn from(err: PushdownError) -> Self {
        match err {
            PushdownError::Eval(e) => e,
            other => crate::Error::new(other.to_string()),
        }
    }
}

/// Thread-safe hard memory budget tracking group tables, partial accumulators,
/// native histogram sparse buckets, and `topk`/`bottomk` candidate buffers.
#[derive(Debug)]
pub struct QueryMemoryBudget {
    limit_bytes: usize,
    used_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
}

impl QueryMemoryBudget {
    /// Create a new memory budget with a hard byte ceiling.
    pub const fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes,
            used_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
        }
    }

    /// Unlimited budget for callers that enforce outer limits separately (`usize::MAX`).
    pub const fn unlimited() -> Self {
        Self::new(usize::MAX)
    }

    /// Configured hard ceiling in bytes.
    pub const fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    /// Currently tracked live bytes.
    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }

    /// High-water mark of simultaneously live bytes observed on this budget.
    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Acquire)
    }

    /// Charge `bytes` against the hard ceiling, short-circuiting immediately if exceeded.
    pub fn charge(&self, bytes: usize) -> Result<(), PushdownError> {
        if bytes == 0 {
            return Ok(());
        }
        let mut current = self.used_bytes.load(Ordering::Relaxed);
        let next = loop {
            let candidate = current.saturating_add(bytes);
            if candidate > self.limit_bytes {
                return Err(PushdownError::MemoryBudgetExceeded {
                    used_bytes: candidate,
                    limit_bytes: self.limit_bytes,
                });
            }
            match self.used_bytes.compare_exchange_weak(
                current,
                candidate,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break candidate,
                Err(actual) => current = actual,
            }
        };
        let mut peak = self.peak_bytes.load(Ordering::Relaxed);
        while next > peak {
            match self.peak_bytes.compare_exchange_weak(
                peak,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => peak = actual,
            }
        }
        Ok(())
    }

    /// Return `bytes` back to the budget when temporary state or evicted candidates are freed.
    pub fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut current = self.used_bytes.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(bytes);
            match self.used_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }
}
