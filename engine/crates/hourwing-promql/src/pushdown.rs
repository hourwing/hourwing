//! PromQL tablet partial aggregation pushdown planner, `u32` `SymbolId` streaming executor,
//! lossless wire codec, and coordinator merger.
//!
//! Implements Hourwing Track 2 (`product-partitioning-and-adaptive-compaction.md` §6.2.3) and
//! Cluster Architecture Decision D7 & M4 (`cluster-architecture-decisions.md` §8):
//! - Fail-closed AST pushdown planner ([`analyze_pushdown`]) rejecting `T_switch` promotion
//!   crossings, subqueries, binary vector joins, `info()`, `absent`/`absent_over_time`,
//!   `label_replace`/`label_join`, nested aggregations, and non-mergeable statistical aggregations.
//! - Zero-`BTreeMap<String, String>` tablet scan over `u32` [`SymbolId`] streams
//!   ([`execute_tablet_partial`]) protected by a hard [`QueryMemoryBudget`].
//! - Compact wire-serializable [`TabletPartialBatch`] exporting only the surviving output group
//!   key symbols (`exported_symbols`).
//! - Bit-accurate coordinator merger ([`merge_tablet_partials`]) across float double-double sums,
//!   compensated native histogram sparse buckets, conflict tombstones, and `topk`/`bottomk` ranks.

mod accum;
mod budget;
mod codec;
mod merge;
mod plan;
mod symbols;
mod tablet;

pub use accum::{
    BoundedRankBuffer, FloatPartial, HistogramMeanState, HistogramPartial, TabletRankedCandidate,
};
pub use budget::{PushdownError, QueryMemoryBudget};
pub use codec::{
    ExportedGroupPartial, ExportedRankedCandidate, PartialStepState, TabletPartialBatch,
};
pub use merge::{
    merge_extrema_frames, merge_tablet_partials, try_merge_tablet_partials, CompactExtrema,
};
pub use plan::{
    analyze_pushdown, FallbackReason, HistogramSplit, PartialAggOp, PushdownPlan, PushdownSpec,
    QueryGrid, ResolvedSelector, SeriesLocalOperand, SeriesLocalRangeFn, StepWindow,
    DEFAULT_MAX_STEPS,
};
pub use symbols::{
    InternedGroupKey, InternedSeries, InternedSeriesCursor, OwnedInternedSeries, SliceSeriesCursor,
    SymbolDictionary, SymbolId, SymbolResolver, TabletSymbolTable,
};
pub use tablet::{execute_tablet_partial, FloatExtremum, InstantWindow, ProjectedExtrema};
