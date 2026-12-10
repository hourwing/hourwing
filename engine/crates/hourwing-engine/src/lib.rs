//! Hourwing single-node storage engine. See `engine/DESIGN.md`.
//!
//! The byte arena is internal. Downstream crates use the owning head to read labels.
//!
//! ```compile_fail,E0603
//! use hourwing_engine::appendvec::ByteArena;
//! ```

pub(crate) mod appendvec;
pub mod error;
pub mod head;
pub mod labels;
pub mod part;
pub mod shared_wal;
mod typed;
pub mod wal;

pub use error::{Error, Result};
pub mod catalog;
pub mod chunked_postings;
pub mod generational_head;
pub mod manifest;
pub mod metric_metadata;
pub mod query;
pub mod replica_batch;
mod replica_receipts;
pub mod store;
pub mod successor_history;
