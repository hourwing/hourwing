// SPDX-License-Identifier: Apache-2.0
//! Preflight validation backed directly by the real [`Evaluator`] against [`NeedsStorageSource`].
//!
//! Instead of maintaining a second approximate AST or time-grid walker, preflight runs the exact
//! same `Evaluator::instant` / `Evaluator::range_with_timing` implementation with a sentinel
//! [`SeriesSource`] that aborts immediately on the first storage read:
//! - `Err(needs_storage)` -> the query depends on stored series, so preflight succeeds (`Ok(())`)
//!   in microseconds without touching storage and lets slot admission + real execution run.
//! - `Ok(_)` -> a pure constant/data-free expression succeeded (including sparse empty nested
//!   subquery grids); the preflight value is discarded and `Ok(())` lets real execution proceed
//!   through `QuerySlots` (preserving slot fairness and execution-time `time=now` sampling).
//! - `Err(err)` -> a real deterministic execution/budget error, returned byte-for-byte identically
//!   to real evaluation before `QuerySlots` admission (0 sibling evictions).

use super::{Evaluator, QueryRange};
use crate::parser::Expr;
use crate::{Error, Matcher, Result, Series, SeriesSource};

/// Sentinel [`SeriesSource`] for preflight checks: any attempt to read or check stored series
/// immediately aborts evaluation with an internal `needs_storage` signal so data-dependent
/// queries pass through untouched while deterministic pure-expression/grid errors surface early.
#[derive(Debug, Default, Clone, Copy)]
pub struct NeedsStorageSource;

impl SeriesSource for NeedsStorageSource {
    fn check_read_window(
        &self,
        _start: i64,
        _end: i64,
        _predecessor_for: Option<&[Matcher]>,
    ) -> Result<()> {
        Err(Error::needs_storage())
    }

    fn select<'a>(
        &'a self,
        _matchers: &[Matcher],
        _start: i64,
        _end: i64,
    ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
        Err(Error::needs_storage())
    }

    fn select_with_checkpoint<'a>(
        &'a self,
        _matchers: &[Matcher],
        _start: i64,
        _end: i64,
        _checkpoint: &mut dyn FnMut(usize) -> Result<()>,
    ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
        Err(Error::needs_storage())
    }

    fn visit_info_series(
        &self,
        _node: usize,
        _matchers: &[Matcher],
        _start: i64,
        _end: i64,
        _checkpoint: &mut dyn FnMut(usize) -> Result<()>,
        _visit: &mut dyn FnMut(&Series) -> Result<()>,
    ) -> Result<()> {
        Err(Error::needs_storage())
    }
}

impl<S: SeriesSource> Evaluator<'_, S> {
    fn preflight_evaluator<'b>(
        &self,
        source: &'b NeedsStorageSource,
    ) -> Evaluator<'b, NeedsStorageSource> {
        let mut ev = Evaluator::new(source);
        ev.lookback = self.lookback;
        ev.subquery_step = self.subquery_step;
        ev.use_start_timestamps = self.use_start_timestamps;
        ev.max_points = self.max_points;
        ev.reuse_windows = self.reuse_windows;
        ev.max_steps = self.max_steps;
        ev.max_eval_steps = self.max_eval_steps;
        ev.deadline = self.deadline;
        ev.cancel = self.cancel.clone();
        ev
    }

    /// Run the real instant evaluator against [`NeedsStorageSource`] to reject deterministic
    /// storage-independent execution and budget errors without reading any series from storage.
    pub fn preflight_instant(&mut self, expr: &Expr, timestamp: i64) -> Result<()> {
        let source = NeedsStorageSource;
        let mut ev = self.preflight_evaluator(&source);
        match ev.instant(expr, timestamp) {
            Ok(_) => Ok(()),
            Err(err) if err.is_needs_storage() => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Run the real range evaluator against [`NeedsStorageSource`] to reject deterministic
    /// storage-independent execution and budget errors without reading any series from storage.
    pub fn preflight_range_with_timing(&mut self, expr: &Expr, timing: QueryRange) -> Result<()> {
        let source = NeedsStorageSource;
        let mut ev = self.preflight_evaluator(&source);
        match ev.range_with_timing(expr, timing) {
            Ok(_) => Ok(()),
            Err(err) if err.is_needs_storage() => Ok(()),
            Err(err) => Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_query;
    use crate::{MemorySource, Value};

    fn run_preflight_instant(query: &str, ts_ms: i64) -> Result<()> {
        let parsed = parse_query(query).expect("query should parse");
        let source = NeedsStorageSource;
        let mut ev = Evaluator::new(&source);
        ev.max_steps = 11_001;
        ev.preflight_instant(parsed.expr(), ts_ms)
    }

    fn run_eval_instant(query: &str, ts_ms: i64) -> Result<Value> {
        let parsed = parse_query(query).expect("query should parse");
        let empty = MemorySource::default();
        let mut ev = Evaluator::new(&empty);
        ev.max_steps = 11_001;
        ev.instant(parsed.expr(), ts_ms)
    }

    #[test]
    fn preflight_matches_evaluator_on_all_pure_and_static_errors() {
        let ts = 1_700_000_000_000i64;
        for expr in [
            r#"label_replace(vector(1),"dst","x","src","[")"#,
            r#"label_replace(vector(1),"","x","src",".*")"#,
            r#"label_replace(vector(1),"\xff","x","src",".*")"#,
            r#"label_join(vector(1),"dst","-","")"#,
            r#"label_join(vector(1),"","-","src")"#,
            r#"label_join(vector(1),"dst","-","ok","\xff")"#,
            // Static invalid arguments over storage selectors fail before reading storage.
            r#"label_replace(up,"dst","x","src","[")"#,
            r#"label_replace(up,"","x","src",".*")"#,
            r#"label_join(up,"dst","-","")"#,
            r#"label_join(up,"","-","src")"#,
            r#"count_values("",up)"#,
            r#"topk(1e30,up)"#,
            r#"bottomk(1e30,up)"#,
            r#"vector(1)[1h:100ms]"#,
            r#"up[1h:100ms]"#,
            r#"topk(1e30,vector(1))"#,
            r#"bottomk(1e30,vector(1))"#,
            r#"topk(0/0,vector(1))"#,
            r#"bottomk(0/0,vector(1))"#,
            r#"limitk(1e30,vector(1))"#,
            r#"limitk(0/0,vector(1))"#,
            r#"limit_ratio(0/0,vector(1))"#,
            r#"count_values("",vector(1))"#,
            r#"count_values("\xff",vector(1))"#,
            r#"avg_over_time(a[5m] anchored)"#,
            r#"changes(a[5m] smoothed)"#,
            r#"1 </ 2"#,
            r#"1 >/ 2"#,
            // Precedence checks: prepare_grid runs before eval; sampling checks operand before param.
            r#"label_replace(topk(1e30,vector(1)),"dst","x","src","[")"#,
            r#"limitk(1e30,label_replace(vector(1),"dst","x","src","["))"#,
            r#"limitk(0/0,label_replace(up,"dst","x","src","["))"#,
            r#"info(label_replace(vector(1),"dst","x","src","["))"#,
            r#"info(label_replace(up,"dst","x","src","["))"#,
            // Previously missed pure constant expressions (RC1 Blocking 2).
            r#"topk(scalar(last_over_time(vector(1e30)[10s:1s])),vector(1))"#,
            r#"topk(scalar(last_over_time(vector(1e30)[10s:1s])),up)"#,
            r#"double_exponential_smoothing(vector(1)[5m:1m], 2, 0.5)"#,
            r#"double_exponential_smoothing(vector(1)[5m:1m], 0.5, 2)"#,
            r#"label_replace(label_replace(vector(1),"d","a","s",".*") or vector(2),"d","","s",".*")"#,
        ] {
            let pre = run_preflight_instant(expr, ts)
                .expect_err(&format!("preflight unexpectedly accepted: {expr}"));
            let ev = run_eval_instant(expr, ts)
                .expect_err(&format!("evaluator unexpectedly accepted: {expr}"));
            assert_eq!(pre.message, ev.message, "mismatch for {expr}");
            assert_eq!(
                pre.unsupported, ev.unsupported,
                "unsupported mismatch for {expr}"
            );
        }

        // RC1 Blocking 2: >256-step nested subquery where endpoints miss inner 2s grid
        // but intermediate even points evaluate the invalid regex.
        let nested257 =
            r#"max_over_time(label_replace(vector(1),"dst","x","src","[")[1ms:2s])[257s:1s]"#;
        let pre = run_preflight_instant(nested257, 257_000)
            .expect_err("preflight must reject nested 257-step subquery");
        let ev = run_eval_instant(nested257, 257_000)
            .expect_err("evaluator must reject nested 257-step subquery");
        assert_eq!(pre.message, ev.message);
    }

    #[test]
    fn preflight_matches_evaluator_on_sparse_empty_nested_grid() {
        // RC1 Blocking 1: outer points 1s and 3s never align with the inner 2s grid, so
        // the invalid regex is never reached and both Evaluator and preflight must accept.
        let expr = r#"max_over_time(max_over_time(label_replace(vector(1),"dst","x","src","[")[1ms:2s])[1ms:1s])"#;
        let parsed = parse_query(expr).unwrap();
        let empty = MemorySource::default();
        for (start, end, step) in [
            (1_000, 1_000, 2_000),
            (3_000, 3_000, 2_000),
            (1_000, 3_000, 2_000),
        ] {
            let timing = QueryRange::from_millis(start, end, step).unwrap();
            let oracle = Evaluator::new(&empty)
                .range_with_timing(parsed.expr(), timing)
                .expect("oracle must return empty matrix");
            assert_eq!(oracle, Value::Matrix(vec![]));
            assert!(
                Evaluator::new(&empty)
                    .preflight_range_with_timing(parsed.expr(), timing)
                    .is_ok(),
                "preflight falsely rejected sparse empty grid ({start}, {end}, {step})"
            );
        }

        // When step=1s or start=2s actually hits an even timestamp, both reject identically.
        for (start, end, step) in [(2_000, 2_000, 2_000), (1_000, 3_000, 1_000)] {
            let timing = QueryRange::from_millis(start, end, step).unwrap();
            let oracle_err = Evaluator::new(&empty)
                .range_with_timing(parsed.expr(), timing)
                .expect_err("oracle must reject hit on 2s grid");
            let pre_err = Evaluator::new(&empty)
                .preflight_range_with_timing(parsed.expr(), timing)
                .expect_err("preflight must reject hit on 2s grid");
            assert_eq!(pre_err.message, oracle_err.message);
        }
    }

    #[test]
    fn preflight_accepts_valid_and_data_dependent_queries_without_swallowing_needs_storage() {
        let ts = 1_700_000_000_500i64;
        for expr in [
            "1",
            "vector(1)",
            "topk(-1, vector(1))",
            "topk(0, vector(1))",
            "topk(-Inf, vector(1))",
            "limitk(-Inf, vector(1))",
            "limit_ratio(2.0, vector(1))",
            "limit_ratio(-2.0, vector(1))",
            "quantile(1e30, vector(1))",
            "quantile(0/0, vector(1))",
            "double_exponential_smoothing(missing[5m], 2.0, 0.5)",
            r#"histogram_quantiles(missing, "", 0.5)"#,
            r#"sort_by_label(vector(1), "")"#,
            r#"sort_by_label_desc(vector(1), "1bad")"#,
            // Empty subquery grid does not execute inner expression.
            r#"label_replace(vector(1),"dst","x","src","[")[1ms:10s]"#,
            r#"label_replace(up,"dst","x","src","[")[1ms:10s]"#,
            r#"limitk(1e30,vector(1))[1ms:10s]"#,
            // Valid extended range modifiers.
            "rate(a[5m] anchored)",
            "rate(a[5m] smoothed)",
            "changes(a[5m] anchored)",
            // Storage-reading operators must propagate NeedsStorage rather than treating empty.
            "absent(up)",
            "absent_over_time(up[5m])",
            "count(up)",
            "up or vector(1)",
            "vector(1) or up",
            "vector(1) unless up",
            "up unless vector(1)",
            r#"info(label_replace(vector(1),"job","api","",".*"))"#,
        ] {
            assert!(
                run_preflight_instant(expr, ts).is_ok(),
                "preflight unexpectedly rejected valid query: {expr}"
            );
            assert!(
                run_eval_instant(expr, ts).is_ok(),
                "evaluator unexpectedly rejected query: {expr}"
            );
        }
        // Data-dependent scalar parameters must never be rejected before storage reads
        // (treating `my_metric` as empty would turn `scalar(my_metric)` into NaN -> false 422).
        for expr in [
            "topk(scalar(my_metric), up)",
            "topk(scalar(my_metric), vector(1))",
            "bottomk(scalar(my_metric), up)",
            "limitk(scalar(my_metric), up)",
            "limit_ratio(scalar(my_metric), up)",
            "topk(scalar(my_metric or vector(1)), vector(1))",
            "topk(scalar(absent(my_metric)), vector(1))",
            "topk(scalar(count(my_metric)), vector(1))",
        ] {
            assert!(
                run_preflight_instant(expr, ts).is_ok(),
                "preflight unexpectedly rejected data-dependent query: {expr}"
            );
        }
    }

    #[test]
    fn preflight_range_handles_wide_outer_range_with_small_subquery_and_catches_errors() {
        let source = NeedsStorageSource;
        let timing = QueryRange::from_millis(0, 30 * 86_400_000, 3_600_000).unwrap();

        let ok = parse_query("max_over_time(up[1m:1s])").unwrap();
        let mut ev = Evaluator::new(&source);
        ev.max_steps = 11_001;
        assert!(ev.preflight_range_with_timing(ok.expr(), timing).is_ok());

        let bad_sub = parse_query("max_over_time(vector(1)[1h:100ms])").unwrap();
        let mut ev = Evaluator::new(&source);
        ev.max_steps = 11_001;
        assert_eq!(
            ev.preflight_range_with_timing(bad_sub.expr(), timing)
                .unwrap_err()
                .message,
            "subquery step budget exceeded"
        );

        let bad_union = parse_query("max_over_time(topk(1, up)[1h:10s])").unwrap();
        let mut ev = Evaluator::new(&source);
        ev.max_steps = 11_001;
        assert_eq!(
            ev.preflight_range_with_timing(bad_union.expr(), timing)
                .unwrap_err()
                .message,
            "subquery step budget exceeded"
        );
    }
}
