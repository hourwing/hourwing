use super::{check_deadline, QueryError, QueryViews};
use hourwing_engine::query::{Matcher, Op};
use hourwing_engine::store::{ExportBudget, ReadView};
use hourwing_engine::Error as StoreError;
use hourwing_faultfs::RealFs;
use hourwing_promql::plan::StoragePlan;
use hourwing_promql::{
    sample_weight, Error as EvalError, MatchOp, Matcher as PromMatcher, Sample, Series,
    SeriesSource,
};
use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::time::Instant;

const MAX_SERIES: u64 = 100_000;
const MAX_RAW_ROWS: usize = 2_000_000;
const MAX_HISTOGRAM_WEIGHT: usize = 2_000_000;
const MAX_SELECTIONS: usize = 64;
const MAX_MATCHERS: usize = 64;
const MAX_LABEL_BYTES: usize = 16 << 20;
const REGEX_BYTES: usize = 256 << 10;

struct Selection<'a> {
    matchers: &'a [PromMatcher],
    range: RangeInclusive<i64>,
    series: Vec<Series>,
}

pub(super) struct Source<'a> {
    selections: Vec<Selection<'a>>,
    #[cfg(unix)]
    gaps: Vec<hourwing::shards::ReadGap>,
    info: RefCell<InfoReads>,
    deadline: Instant,
}

/// The factory pins one view per disjoint shard. Both planned and lazy reads
/// use those same views and a single request budget.
pub(super) fn load_with_views<'a>(
    plan: StoragePlan<'a>,
    deadline: Instant,
    create_views: impl FnOnce() -> Result<QueryViews, QueryError>,
) -> Result<Source<'a>, QueryError> {
    let mut windows = plan.selectors;
    windows.sort_unstable_by_key(|(_, range)| *range.start());
    let mut selections: Vec<Selection<'_>> = Vec::new();
    for (matchers, range) in windows {
        check_deadline(deadline)?;
        // Share overlapping reads. Keep disjoint @ and offset windows apart
        // so a query does not read the history in between them.
        if let Some(previous) = selections
            .iter_mut()
            .rev()
            .find(|s| *range.start() <= *s.range.end() && same_matchers(s.matchers, matchers))
        {
            previous.range = *previous.range.start()..=(*previous.range.end()).max(*range.end());
        } else {
            if selections.len() + plan.info.len() >= MAX_SELECTIONS || matchers.len() > MAX_MATCHERS
            {
                return Err(QueryError::cost("too many selectors or matchers"));
            }
            selections.push(Selection {
                matchers,
                range,
                series: Vec::new(),
            });
        }
    }

    if plan.info.len() > MAX_SELECTIONS {
        return Err(QueryError::cost("too many selectors or matchers"));
    }
    let mut budget = ReadBudget {
        export: ExportBudget::new(MAX_SERIES, MAX_RAW_ROWS),
        label_bytes: MAX_LABEL_BYTES,
        histogram_weight: MAX_HISTOGRAM_WEIGHT,
    };
    let pinned = if selections.is_empty() && plan.info.is_empty() {
        QueryViews::default()
    } else {
        check_deadline(deadline)?;
        let views = create_views()?;
        check_deadline(deadline)?;
        for selection in &mut selections {
            selection.series = budget.read(
                &views.stores,
                selection.matchers,
                &selection.range,
                deadline,
            )?;
            #[cfg(test)]
            if let Some(hook) = tests::AFTER_SELECTION.take() {
                hook();
            }
        }
        views
    };
    Ok(Source {
        selections,
        #[cfg(unix)]
        gaps: pinned.gaps,
        info: RefCell::new(InfoReads {
            views: if plan.info.is_empty() {
                Vec::new()
            } else {
                pinned.stores
            },
            windows: plan.info,
            budget,
            error: None,
        }),
        deadline,
    })
}

struct ReadBudget {
    export: ExportBudget,
    label_bytes: usize,
    histogram_weight: usize,
}

impl ReadBudget {
    fn read(
        &mut self,
        views: &[ReadView<RealFs>],
        matchers: &[PromMatcher],
        range: &RangeInclusive<i64>,
        deadline: Instant,
    ) -> Result<Vec<Series>, QueryError> {
        check_deadline(deadline)?;
        let matchers = matchers
            .iter()
            .map(store_matcher)
            .collect::<Result<Vec<_>, _>>()?;
        if !matchers.iter().any(|matcher| !matcher.matches(b"")) {
            return Err(QueryError::parameter(
                "query",
                "selector must contain a matcher that does not match the empty string",
            ));
        }
        let mut selected = Vec::new();
        for view in views {
            let result = view.export_with_start_timestamps_bounded(
                &matchers,
                *range.start(),
                *range.end(),
                &mut self.export,
                |series, times, values, starts| {
                    if Instant::now() >= deadline {
                        return Err(StoreError::ReadLimit("query deadline expired"));
                    }
                    let mut labels = Vec::new();
                    series.labels(&mut labels);
                    let mut materialized = hourwing_promql::Labels::new();
                    for &(name, value) in &labels {
                        let name = String::from_utf8_lossy(name);
                        let value = String::from_utf8_lossy(value);
                        self.label_bytes = self
                            .label_bytes
                            .checked_sub(name.len() + value.len())
                            .ok_or(StoreError::ReadLimit(
                            "query selected labels exceed 16 MiB",
                        ))?;
                        materialized.insert(name.into_owned(), value.into_owned());
                    }
                    // Export resolves timestamp conflicts before exposing the winning type.
                    let mut samples = Vec::with_capacity(values.len());
                    for ((&timestamp, value), &start_timestamp) in
                        times.iter().zip(values).zip(starts)
                    {
                        self.histogram_weight = self
                            .histogram_weight
                            .checked_sub(sample_weight(value) - 1)
                            .ok_or(StoreError::ReadLimit(
                                "query selected histogram budget exceeded",
                            ))?;
                        samples.push(Sample {
                            timestamp,
                            start_timestamp,
                            value: value.clone(),
                        });
                    }
                    selected.push(Series {
                        labels: materialized,
                        samples,
                    });
                    Ok(())
                },
            );
            check_deadline(deadline)?;
            result?;
        }
        Ok(selected)
    }
}

struct InfoReads {
    views: Vec<ReadView<RealFs>>,
    windows: HashMap<usize, RangeInclusive<i64>>,
    budget: ReadBudget,
    error: Option<QueryError>,
}

impl InfoReads {
    fn candidates(
        &mut self,
        node: usize,
        matchers: &[PromMatcher],
        bounds: RangeInclusive<i64>,
        deadline: Instant,
    ) -> Result<Vec<Series>, QueryError> {
        self.windows
            .get(&node)
            .filter(|range| range.contains(bounds.start()) && range.contains(bounds.end()))
            .ok_or_else(|| {
                QueryError::execution(EvalError::new(
                    "info selector outside planned storage bounds",
                ))
            })?;
        // Two identifying matchers and the implicit info metric name may be
        // synthesized in addition to the caller's label matchers.
        if matchers.len() > MAX_MATCHERS + 3 {
            return Err(QueryError::cost("too many info matchers"));
        }
        self.budget.read(&self.views, matchers, &bounds, deadline)
    }
}

impl Source<'_> {
    pub(super) fn result<T>(&self, value: hourwing_promql::Result<T>) -> Result<T, QueryError> {
        if let Some(error) = self.info.borrow_mut().error.take() {
            return Err(error);
        }
        value.map_err(QueryError::execution)
    }
}

fn store_matcher(matcher: &PromMatcher) -> Result<Matcher, StoreError> {
    let op = match matcher.op {
        MatchOp::Eq => Op::Eq,
        MatchOp::Ne => Op::Ne,
        MatchOp::Re => Op::Re,
        MatchOp::Nre => Op::Nre,
    };
    Matcher::remote_read(
        matcher.name.as_bytes(),
        op,
        matcher.value.as_bytes(),
        REGEX_BYTES,
    )
}

fn same_matchers(left: &[PromMatcher], right: &[PromMatcher]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(left, right)| {
            left.name == right.name && left.op == right.op && left.value == right.value
        })
}

impl SeriesSource for Source<'_> {
    #[cfg(unix)]
    fn check_read_window(
        &self,
        mut start: i64,
        end: i64,
        predecessor_for: Option<&[PromMatcher]>,
    ) -> hourwing_promql::Result<()> {
        if self.gaps.is_empty() {
            return Ok(());
        }
        if let Some(matchers) = predecessor_for {
            if let Some(selection) = self.selections.iter().find(|s| {
                s.range.contains(&start)
                    && s.range.contains(&end)
                    && same_matchers(s.matchers, matchers)
            }) {
                start = *selection.range.start();
            }
        }
        if let Err(error) = hourwing::shards::ReadGap::check(&self.gaps, &(start..=end)) {
            let message = error.to_string();
            self.info.borrow_mut().error = Some(QueryError::new(
                hyper::StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                &message,
            ));
            return Err(EvalError::new(message));
        }
        Ok(())
    }

    fn select<'a>(
        &'a self,
        matchers: &[PromMatcher],
        start: i64,
        end: i64,
    ) -> hourwing_promql::Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
        if Instant::now() >= self.deadline {
            return Err(EvalError::new("query timed out"));
        }
        let selection = self
            .selections
            .iter()
            .find(|s| {
                *s.range.start() <= start
                    && end <= *s.range.end()
                    && same_matchers(s.matchers, matchers)
            })
            .ok_or_else(|| EvalError::new("selector outside planned storage bounds"))?;
        Ok(Box::new(selection.series.iter()))
    }

    fn visit_info_series(
        &self,
        node: usize,
        matchers: &[PromMatcher],
        start: i64,
        end: i64,
        checkpoint: &mut dyn FnMut(usize) -> hourwing_promql::Result<()>,
        visit: &mut dyn FnMut(&Series) -> hourwing_promql::Result<()>,
    ) -> hourwing_promql::Result<()> {
        checkpoint(0)?;
        let mut info = self.info.borrow_mut();
        let candidates = match info.candidates(node, matchers, start..=end, self.deadline) {
            Ok(candidates) => candidates,
            Err(error) => {
                let message = EvalError::new(&error.message);
                info.error = Some(error);
                return Err(message);
            }
        };
        for series in &candidates {
            visit(series)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::S;
    use hourwing_engine::store::{Batch, StoreConfig};
    use hourwing_promql::{eval::Evaluator, parser::parse, plan::plan_reads, SampleValue};
    use std::sync::Arc;
    use std::time::Duration;

    thread_local! {
        pub(super) static AFTER_SELECTION: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::Cell::new(None) };
    }

    fn load<'a>(
        store: &S,
        plan: StoragePlan<'a>,
        deadline: Instant,
    ) -> Result<Source<'a>, QueryError> {
        load_with_views(plan, deadline, || {
            Ok(QueryViews {
                stores: vec![store.read_view()],
                ..Default::default()
            })
        })
    }

    #[test]
    fn planned_disjoint_selectors_and_lazy_info_share_the_same_view() {
        let expr = parse("info(base @ 1000) + info(base offset 20m)").unwrap();
        let start = 3_000_000;
        for (end, step) in [(start, 0), (start + 1000, 1000)] {
            let dir = tempfile::tempdir().unwrap();
            let config = StoreConfig {
                background: false,
                ..StoreConfig::default()
            };
            let store = Arc::new(S::open(RealFs::default(), dir.path(), config).unwrap());
            let write = |store: &S, zone: &[u8], value: f64, info_lag: i64| {
                let mut batch = Batch::default();
                let identity = [
                    (b"job".as_slice(), b"api".as_slice()),
                    (b"instance".as_slice(), b"one".as_slice()),
                ];
                batch.push_series(
                    identity
                        .into_iter()
                        .chain([(b"__name__".as_slice(), b"base".as_slice())]),
                    [(1_000_000, value), (1_800_000, 2. * value)],
                );
                batch.push_series(
                    identity.into_iter().chain([
                        (b"__name__".as_slice(), b"target_info".as_slice()),
                        (b"zone".as_slice(), zone),
                    ]),
                    [(1_000_000 - info_lag, 1.), (1_800_000 - info_lag, 1.)],
                );
                store.ingest(&mut batch).unwrap();
            };
            write(&store, b"old", 1., 1_000);
            let writer = store.clone();
            // Writes both base windows and the info matches after the first
            // planned read, and before any other planned or lazy read.
            AFTER_SELECTION.set(Some(Box::new(move || write(&writer, b"new", 10., 0))));
            for (zone, value) in [("old", 3.), ("new", 30.)] {
                let plan = plan_reads(&expr, start, end, step, 300_000, 60_000).unwrap();
                assert_eq!((plan.selectors.len(), plan.info.len()), (2, 2));
                let deadline = Instant::now() + Duration::from_secs(10);
                let source = load(&store, plan, deadline)
                    .unwrap_or_else(|error| panic!("{}", error.message));
                assert_eq!(
                    source.selections.len(),
                    2,
                    "@ and offset windows are disjoint"
                );
                let mut evaluator = Evaluator::new(&source);
                if step == 0 {
                    let result = source
                        .result(evaluator.instant(&expr, start))
                        .unwrap_or_else(|error| panic!("{}", error.message))
                        .vector()
                        .unwrap();
                    assert_eq!(result.len(), 1);
                    assert_eq!(result[0].labels["zone"], zone);
                    assert_eq!(result[0].value, SampleValue::Float(value));
                } else {
                    let result = source
                        .result(evaluator.range(&expr, start, end, step))
                        .unwrap_or_else(|error| panic!("{}", error.message))
                        .matrix()
                        .unwrap();
                    assert_eq!(result.len(), 1);
                    assert_eq!(result[0].labels["zone"], zone);
                    assert_eq!(result[0].samples.len(), 2);
                    assert!(result[0]
                        .samples
                        .iter()
                        .all(|s| s.value == SampleValue::Float(value)));
                }
            }
        }
    }

    #[test]
    fn shard_views_share_lazy_info_budget_and_skip_capture_for_scalar_plans() {
        let deadline = Instant::now() + Duration::from_secs(10);
        let scalar = parse("1").unwrap();
        let plan = plan_reads(&scalar, 0, 0, 0, 300_000, 60_000).unwrap();
        assert!(load_with_views(plan, deadline, || panic!("scalar plan has no reads")).is_ok());

        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let stores = dirs
            .iter()
            .map(|dir| {
                let config = StoreConfig {
                    background: false,
                    ..StoreConfig::default()
                };
                S::open(RealFs::default(), dir.path(), config).unwrap()
            })
            .collect::<Vec<_>>();
        for (store, instance, value) in [(&stores[0], b"a", 2.), (&stores[1], b"b", 3.)] {
            let mut batch = Batch::default();
            for name in [b"base".as_slice(), b"target_info".as_slice()] {
                batch.push_series(
                    [
                        (b"__name__".as_slice(), name),
                        (b"instance".as_slice(), instance.as_slice()),
                    ],
                    [(0, value)],
                );
            }
            store.ingest(&mut batch).unwrap();
        }
        let expr = parse("sum(info(base))").unwrap();
        for (series_limit, row_limit, expected_error) in [
            (1, 2, Some("too many selected series")),
            (2, 1, Some("too many sample rows in the selected range")),
            (2, 2, None),
        ] {
            let plan = plan_reads(&expr, 0, 0, 0, 300_000, 60_000).unwrap();
            let source = load_with_views(plan, deadline, || {
                Ok(QueryViews {
                    stores: stores.iter().map(S::read_view).collect(),
                    ..Default::default()
                })
            })
            .unwrap_or_else(|error| panic!("{}", error.message));
            source.info.borrow_mut().budget.export = ExportBudget::new(series_limit, row_limit);
            let result = source.result(Evaluator::new(&source).instant(&expr, 0));
            if let Some(message) = expected_error {
                let error = result.unwrap_err();
                assert_eq!(
                    (error.kind, error.message.as_str()),
                    ("cost_limit", message)
                );
            } else {
                let vector = result
                    .unwrap_or_else(|error| panic!("{}", error.message))
                    .vector()
                    .unwrap();
                assert_eq!(vector.len(), 1);
                assert_eq!(vector[0].value, SampleValue::Float(5.));
            }
        }
    }

    #[test]
    fn info_reads_only_selected_identities_once_across_range_steps() {
        let dir = tempfile::tempdir().unwrap();
        let config = StoreConfig {
            background: false,
            ..StoreConfig::default()
        };
        let store = S::open(RealFs::default(), dir.path(), config).unwrap();
        let mut batch = Batch::default();
        for (metric, job) in [
            ("base", "api"),
            ("target_info", "api"),
            ("target_info", "other"),
        ] {
            batch.push_series(
                [
                    (b"__name__".as_slice(), metric.as_bytes()),
                    (b"job", job.as_bytes()),
                ],
                [(0, 1.)],
            );
        }
        store.ingest(&mut batch).unwrap();
        let expr = parse(r#"info(base, {__name__=~"target.*", optional=~".*"})"#).unwrap();
        for remaining in [1, 0] {
            let plan = plan_reads(&expr, 0, 10_000, 1000, 300_000, 60_000).unwrap();
            assert_eq!((plan.selectors.len(), plan.info.len()), (1, 1));
            let deadline = Instant::now() + Duration::from_secs(10);
            let source =
                load(&store, plan, deadline).unwrap_or_else(|error| panic!("{}", error.message));
            // Simulate what remains of the shared budget after the base read.
            source.info.borrow_mut().budget.export =
                ExportBudget::new(remaining, remaining as usize);
            let evaluated = Evaluator::new(&source).range(&expr, 0, 10_000, 1000);
            match source.result(evaluated) {
                Ok(value) => {
                    assert_eq!(remaining, 1);
                    let rows = value.matrix().unwrap();
                    assert_eq!((rows.len(), rows[0].samples.len()), (1, 11));
                }
                Err(error) => {
                    assert_eq!(remaining, 0, "{}", error.message);
                    assert_eq!(error.kind, "cost_limit");
                }
            }
        }
    }
}
