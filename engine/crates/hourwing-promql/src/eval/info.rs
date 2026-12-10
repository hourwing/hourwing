use super::{sort_work, Evaluator};
use crate::histogram::is_stale;
use crate::parser::Expr;
use crate::{
    metadata_label, sample_weight, Error, InstantSample, LabelName, Labels, MatchOp, Matcher,
    Result, SampleValue, Series, SeriesSource, Value,
};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Write;
use std::sync::Arc;

const NAME: &str = "__name__";
const IDENTITY_LABELS: [&str; 2] = ["instance", "job"];

struct InfoPoint {
    labels: Arc<Labels>,
    timestamp: i64,
}

type InfoMetrics = BTreeMap<String, InfoPoint>;
type InfoMatches = BTreeMap<String, BTreeMap<String, InfoMetrics>>;

// Range and overlapping subquery steps often share the same labels. Keep a
// single copy per distinct label set when materializing an info call's result.
pub(super) struct GridSample {
    labels: Arc<Labels>,
    value: SampleValue,
    drop_name: bool,
}

pub(super) type InfoGrid = BTreeMap<i64, Arc<[GridSample]>>;
type IdentityGroups = [[BTreeSet<String>; 2]; 4];

fn is_info_series(labels: &Labels, names: &[&Matcher]) -> bool {
    names.iter().all(|m| m.matches(label_value(labels, NAME)))
}

fn intern(labels: Labels, pool: &mut HashSet<Arc<Labels>>) -> Arc<Labels> {
    if let Some(found) = pool.get(&labels) {
        return found.clone();
    }
    let labels = Arc::new(labels);
    pool.insert(labels.clone());
    labels
}

struct InfoStep {
    time: i64,
    from: i64,
    at: i64,
    base: Vec<GridSample>,
    matches: InfoMatches,
    duplicate: Option<Error>,
}

impl<S: SeriesSource> Evaluator<'_, S> {
    pub(super) fn info_at(&mut self, node: usize, t: i64) -> Result<Value> {
        let rows = self
            .info_grids
            .get(&node)
            .and_then(|grid| grid.get(&t))
            .cloned()
            .ok_or_else(|| Error::new("info evaluation outside planned time grid"))?;
        self.charge_work(rows.len())?;
        Ok(Value::Vector(
            rows.iter()
                .map(|row| InstantSample {
                    labels: (*row.labels).clone(),
                    value: row.value.clone(),
                    drop_name: row.drop_name,
                })
                .collect(),
        ))
    }

    pub(super) fn prepare_info(&mut self, args: &[Expr], node: usize, times: &[i64]) -> Result<()> {
        let (input, data_selector) = match args {
            [input] => (input, &[][..]),
            [input, Expr::Selector {
                matchers,
                range: None,
                ..
            }] => (input, matchers.as_slice()),
            _ => {
                return Err(Error::new(
                    "info requires a vector and an optional label selector",
                ))
            }
        };
        self.charge_work(data_selector.len())?;
        let (mut names, data): (Vec<_>, Vec<_>) =
            data_selector.iter().partition(|m| m.name == NAME);
        let default_name = crate::plan::effective_info_name_matcher(&names)?;
        if let Some(name) = &default_name {
            names.insert(0, name);
        }
        let requested: BTreeSet<&[u8]> = data.iter().map(|m| m.name.as_bytes()).collect();
        let retain_unmatched = data.iter().all(|m| m.matches(""));

        let mut pool = HashSet::new();
        let (mut steps, identities) = self.info_inputs(input, times, &names, &mut pool)?;
        self.read_info_groups(node, identities, &data, &names, &mut steps)?;
        let mut grid = InfoGrid::new();
        for step in steps {
            let time = step.time;
            let rows =
                self.enrich_info_step(step, &names, &requested, retain_unmatched, &mut pool)?;
            grid.insert(time, rows.into());
        }
        self.info_grids.insert(node, grid);
        Ok(())
    }

    fn info_inputs(
        &mut self,
        input: &Expr,
        times: &[i64],
        names: &[&Matcher],
        pool: &mut HashSet<Arc<Labels>>,
    ) -> Result<(Vec<InfoStep>, IdentityGroups)> {
        let reference = crate::info_timing::reference(
            input,
            &self.durations,
            self.query_start,
            self.query_end,
        )?;
        // Prometheus selects identities from the whole base matrix. Metadata
        // can therefore be invalid at a step where the base hasn't appeared yet.
        let mut identities = IdentityGroups::default();
        let mut steps = Vec::with_capacity(times.len());
        for &time in times {
            let at = reference.at(time)?;
            let from = at
                .checked_sub(self.lookback)
                .ok_or_else(|| Error::new("timestamp overflow"))?;
            let vector = self.eval(input, time)?.vector()?;
            self.charge(vector.len())?;
            let mut base = Vec::with_capacity(vector.len());
            for sample in vector {
                self.charge_work(1 + names.len())?;
                if !is_info_series(&sample.labels, names) {
                    let id = identity(&sample.labels);
                    let presence =
                        2 * usize::from(!id[0].is_empty()) + usize::from(!id[1].is_empty());
                    for (values, value) in identities[presence].iter_mut().zip(id) {
                        self.charge_work(value.len())?;
                        if !value.is_empty() && !values.contains(value) {
                            values.insert(value.to_owned());
                        }
                    }
                }
                base.push(GridSample {
                    labels: intern(sample.labels, pool),
                    value: sample.value,
                    drop_name: sample.drop_name,
                });
            }
            steps.push(InfoStep {
                time,
                from,
                at,
                base,
                matches: InfoMatches::new(),
                duplicate: None,
            });
        }
        Ok((steps, identities))
    }

    fn read_info_groups(
        &mut self,
        node: usize,
        identities: IdentityGroups,
        data: &[&Matcher],
        names: &[&Matcher],
        steps: &mut [InfoStep],
    ) -> Result<()> {
        let mut groups = identities
            .into_iter()
            .skip(1)
            .filter(|group| group.iter().any(|v| !v.is_empty()))
            .peekable();
        if groups.peek().is_some() {
            for step in steps.iter() {
                let first = if step.from == step.at {
                    step.at
                } else {
                    step.from + 1
                };
                self.source.check_read_window(first, step.at, None)?;
            }
        }
        for group in groups {
            let mut matchers = Vec::new();
            for (name, values) in IDENTITY_LABELS.into_iter().zip(group) {
                matchers.push(self.info_identity_matcher(name, values)?);
            }
            matchers.extend(data.iter().chain(names).map(|&m| m.clone()));
            let source = self.source;
            let evaluator = RefCell::new(&mut *self);
            source.visit_info_series(
                node,
                &matchers,
                steps[0].from,
                steps.last().unwrap().at,
                &mut |work| evaluator.borrow_mut().charge_work(work),
                &mut |series| {
                    let labels = Arc::new(series.labels.clone());
                    let mut evaluator = evaluator.borrow_mut();
                    for step in steps.iter_mut() {
                        evaluator.consider_info_series(series, &labels, step)?;
                    }
                    Ok(())
                },
            )?;
        }

        Ok(())
    }

    fn enrich_info_step(
        &mut self,
        step: InfoStep,
        names: &[&Matcher],
        requested: &BTreeSet<&[u8]>,
        retain_unmatched: bool,
        pool: &mut HashSet<Arc<Labels>>,
    ) -> Result<Vec<GridSample>> {
        if let Some(error) = step.duplicate {
            return Err(error);
        }
        self.charge_work(sort_work(step.base.len()))?;
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for mut sample in step.base {
            self.charge_work(1 + names.len())?;
            if !is_info_series(&sample.labels, names) {
                let [instance, job] = identity(&sample.labels);
                if let Some(metrics) = step.matches.get(instance).and_then(|jobs| jobs.get(job)) {
                    let mut labels = (*sample.labels).clone();
                    self.add_info_labels(&mut labels, metrics, requested)?;
                    sample.labels = intern(labels, pool);
                } else if !retain_unmatched {
                    continue;
                }
            }
            if !seen.insert(sample.labels.clone()) {
                return Err(Error::new(
                    "vector cannot contain metrics with the same labelset",
                ));
            }
            out.push(sample);
        }
        Ok(out)
    }

    fn info_identity_matcher(
        &mut self,
        key: &str,
        mut values: BTreeSet<String>,
    ) -> Result<Matcher> {
        if values.len() <= 1 {
            return Matcher::new(
                key.to_owned(),
                MatchOp::Eq,
                values.pop_first().unwrap_or_default(),
            );
        }
        let mut pattern = String::new();
        for value in values {
            self.charge_work(value.len().saturating_mul(4).saturating_add(1))?;
            if !pattern.is_empty() {
                pattern.push('|');
            }
            for ch in value.chars() {
                // Hex escapes keep literal brackets, backslashes and '(?'
                // out of the PromQL regex subset checks.
                if matches!(
                    ch,
                    '\\' | '.'
                        | '+'
                        | '*'
                        | '?'
                        | '('
                        | ')'
                        | '|'
                        | '['
                        | ']'
                        | '{'
                        | '}'
                        | '^'
                        | '$'
                ) {
                    write!(pattern, "\\x{:02x}", ch as u32).unwrap();
                } else {
                    pattern.push(ch);
                }
            }
        }
        Matcher::new(key.to_owned(), MatchOp::Re, pattern)
    }

    fn consider_info_series(
        &mut self,
        series: &Series,
        labels: &Arc<Labels>,
        step: &mut InfoStep,
    ) -> Result<()> {
        self.charge_work(1 + (usize::BITS - series.samples.len().leading_zeros()) as usize)?;
        let upper = series.samples.partition_point(|p| p.timestamp <= step.at);
        let Some(index) = upper.checked_sub(1) else {
            return Ok(());
        };
        let sample = &series.samples[index];
        if (sample.timestamp <= step.from && sample.timestamp != step.at) || is_stale(&sample.value)
        {
            return Ok(());
        }
        self.charge(sample_weight(&sample.value))?;
        let name = label_value(&series.labels, NAME);
        for (key, value) in &series.labels {
            self.charge_work(
                1usize
                    .saturating_add(key.as_bytes().len())
                    .saturating_add(value.len()),
            )?;
        }
        if matches!(sample.value, SampleValue::Histogram(_)) {
            return Err(Error::new(format!(
                "this should be an info metric, with float samples: {}",
                series.labels
            )));
        }
        // A presence group can admit cross-pairs. They take part in type and
        // duplicate validation, while enrichment joins on the exact pair.
        if step.base.is_empty() || step.duplicate.is_some() {
            return Ok(());
        }
        let [instance, job] = identity(&series.labels);
        let metrics = step
            .matches
            .entry(instance.to_owned())
            .or_default()
            .entry(job.to_owned())
            .or_default();
        if let Some(existing) = metrics.get(name) {
            if existing.timestamp > sample.timestamp {
                return Ok(());
            }
            if existing.timestamp == sample.timestamp {
                step.duplicate = Some(Error::new(format!(
                    "found duplicate series for info metric: existing {} @ {}, new {} @ {}",
                    existing.labels, existing.timestamp, series.labels, sample.timestamp
                )));
                return Ok(());
            }
        }
        metrics.insert(
            name.to_owned(),
            InfoPoint {
                labels: labels.clone(),
                timestamp: sample.timestamp,
            },
        );
        Ok(())
    }

    fn add_info_labels(
        &mut self,
        base: &mut Labels,
        winners: &InfoMetrics,
        requested: &BTreeSet<&[u8]>,
    ) -> Result<()> {
        let mut additions = BTreeMap::<&LabelName, &str>::new();
        for info in winners.values() {
            for (key, value) in info.labels.iter() {
                self.charge_work(1)?;
                let name = key.as_bytes();
                if metadata_label(name)
                    || (!requested.is_empty() && !requested.contains(name))
                    || base.contains_key(key)
                {
                    continue;
                }
                if let Some(previous) = additions.get(key) {
                    if *previous != value {
                        return Err(Error::new(format!(
                            "conflicting label: {}",
                            String::from_utf8_lossy(name)
                        )));
                    }
                } else if !value.is_empty() {
                    self.charge_work(name.len().saturating_add(value.len()))?;
                    additions.insert(key, value);
                }
            }
        }
        base.extend(
            additions
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value.to_owned())),
        );
        Ok(())
    }
}

fn label_value<'a>(labels: &'a Labels, name: &str) -> &'a str {
    labels.get(name).map_or("", String::as_str)
}

fn identity(labels: &Labels) -> [&str; 2] {
    IDENTITY_LABELS.map(|name| label_value(labels, name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::{expr_key, parse, parse_query};
    use crate::{InstantSample, MemorySource, Sample, STALE_NAN};
    use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint};
    use std::sync::Arc;

    fn series(name: &str, labels: &[(&str, &str)], points: &[(i64, f64)]) -> Series {
        let mut labels: Labels = labels
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        labels.insert(NAME.to_owned(), name.to_owned());
        Series {
            labels,
            samples: points
                .iter()
                .map(|&(timestamp, value)| Sample {
                    timestamp,
                    start_timestamp: 0,
                    value: SampleValue::Float(value),
                })
                .collect(),
        }
    }

    fn vector(source: &MemorySource, query: &str) -> Vec<InstantSample> {
        Evaluator::new(source)
            .instant(&parse(query).unwrap(), 100)
            .unwrap()
            .vector()
            .unwrap()
    }

    #[test]
    fn matches_exact_identities_and_keeps_base_labels() {
        let literal = r"a|b.[x](?)\z";
        let source = MemorySource {
            series: vec![
                series(
                    "base",
                    &[("instance", literal), ("app", "base")],
                    &[(0, 2.0)],
                ),
                series("base", &[("job", "api")], &[(0, 3.0)]),
                series("base", &[], &[(0, 4.0)]),
                series(
                    "target_info",
                    &[
                        ("instance", literal),
                        ("app", "info"),
                        ("version", "1"),
                        ("__unit__", "seconds"),
                    ],
                    &[(0, 1.0)],
                ),
                series(
                    "target_info",
                    &[("instance", literal), ("job", "api"), ("version", "wrong")],
                    &[(0, 1.0)],
                ),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "2")],
                    &[(0, 1.0)],
                ),
                series("target_info", &[("version", "wrong")], &[(0, 1.0)]),
            ],
        };
        let result = vector(&source, "info(base)");
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].labels["app"], "base");
        assert_eq!(result[0].labels["version"], "1");
        assert!(!result[0].labels.contains_key("__unit__"));
        assert_eq!(result[1].labels["version"], "2");
        assert!(!result[2].labels.contains_key("version"));

        let result = vector(&source, r#"info(base, {app="info"})"#);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].labels["app"], "base");
        assert!(!result[0].labels.contains_key("version"));

        let result = vector(&source, r#"info(base, {missing=~".*"})"#);
        assert_eq!(result.len(), 3);
        assert!(result
            .iter()
            .all(|sample| !sample.labels.contains_key("version")));
    }

    #[test]
    fn applies_effective_name_matchers_and_skips_enriching_info_inputs() {
        let source = MemorySource {
            series: vec![
                series("base", &[("job", "api")], &[(0, 2.0)]),
                series(
                    "target_info",
                    &[("job", "api"), ("target", "yes")],
                    &[(0, 1.0)],
                ),
                series(
                    "build_info",
                    &[("job", "api"), ("build", "yes")],
                    &[(0, 1.0)],
                ),
            ],
        };
        let result = vector(&source, r#"info(base, {__name__!="target_info"})"#);
        assert_eq!(result[0].labels["build"], "yes");
        assert!(!result[0].labels.contains_key("target"));
        let result = vector(
            &source,
            r#"info(build_info, {__name__=~".+_info", need="x"})"#,
        );
        assert_eq!(result[0].labels.len(), 3);
        let result = vector(
            &source,
            r#"info(build_info, {__name__=~".+_info", __name__!~"build_.+"})"#,
        );
        assert_eq!(result[0].labels["target"], "yes");
        let result = vector(&source, "info(floor(target_info))");
        assert!(!result[0].labels.contains_key(NAME));
        assert_eq!(result[0].labels["target"], "yes");
    }

    #[test]
    fn chooses_newest_original_timestamp_and_reports_equal_timestamps() {
        let mut source = MemorySource {
            series: vec![
                series("base", &[("job", "api")], &[(100, 2.0)]),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "old")],
                    &[(10, 900.0)],
                ),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "new")],
                    &[(20, 0.0)],
                ),
            ],
        };
        assert_eq!(vector(&source, "info(base)")[0].labels["version"], "new");
        source.series[2].samples[0].timestamp = 10;
        let error = Evaluator::new(&source)
            .instant(&parse("info(base)").unwrap(), 100)
            .unwrap_err();
        assert_eq!(
            error.message,
            "found duplicate series for info metric: existing {__name__=\"target_info\", job=\"api\", version=\"old\"} @ 10, new {__name__=\"target_info\", job=\"api\", version=\"new\"} @ 10"
        );
    }

    #[test]
    fn detects_conflicting_labels_and_duplicate_output() {
        let mut source = MemorySource {
            series: vec![
                series("base", &[("job", "api")], &[(0, 1.0)]),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "1")],
                    &[(0, 1.0)],
                ),
                series(
                    "build_info",
                    &[("job", "api"), ("version", "2")],
                    &[(0, 1.0)],
                ),
            ],
        };
        let error = Evaluator::new(&source)
            .instant(&parse(r#"info(base, {__name__=~".+_info"})"#).unwrap(), 100)
            .unwrap_err();
        assert_eq!(error.message, "conflicting label: version");

        source.series.push(series(
            "base",
            &[("job", "api"), ("version", "1")],
            &[(0, 2.0)],
        ));
        let error = Evaluator::new(&source)
            .instant(&parse("info(base)").unwrap(), 100)
            .unwrap_err();
        assert_eq!(
            error.message,
            "vector cannot contain metrics with the same labelset"
        );
    }

    struct ObservedSource {
        memory: MemorySource,
        requests: RefCell<Vec<(usize, i64, i64)>>,
        source_work: usize,
    }

    impl SeriesSource for ObservedSource {
        fn select<'a>(
            &'a self,
            matchers: &[Matcher],
            start: i64,
            end: i64,
        ) -> Result<Box<dyn Iterator<Item = &'a Series> + 'a>> {
            self.memory.select(matchers, start, end)
        }

        fn visit_info_series(
            &self,
            node: usize,
            matchers: &[Matcher],
            start: i64,
            end: i64,
            checkpoint: &mut dyn FnMut(usize) -> Result<()>,
            visit: &mut dyn FnMut(&Series) -> Result<()>,
        ) -> Result<()> {
            self.requests.borrow_mut().push((node, start, end));
            checkpoint(self.source_work)?;
            for series in self.memory.select(matchers, i64::MIN, i64::MAX)? {
                visit(series)?;
            }
            Ok(())
        }
    }

    #[test]
    fn batches_by_presence_and_checks_cross_pairs_before_enriching() {
        let literal = r"a|b.[x](?)\u{a}&&雪";
        let mut source = ObservedSource {
            memory: MemorySource {
                series: vec![
                    series(
                        "base",
                        &[("instance", literal), ("job", "api")],
                        &[(0, 1.0)],
                    ),
                    series("base", &[("instance", "b"), ("job", "worker")], &[(0, 1.0)]),
                    series("base", &[("job", "api")], &[(0, 1.0)]),
                    series("base", &[("instance", "b")], &[(0, 1.0)]),
                    series(
                        "target_info",
                        &[("instance", literal), ("job", "api"), ("version", "one")],
                        &[(0, 1.0)],
                    ),
                    series(
                        "target_info",
                        &[("instance", "b"), ("job", "worker"), ("version", "two")],
                        &[(0, 1.0)],
                    ),
                    series(
                        "target_info",
                        &[
                            ("instance", literal),
                            ("job", "worker"),
                            ("version", "cross"),
                        ],
                        &[(0, 1.0)],
                    ),
                ],
            },
            requests: RefCell::default(),
            source_work: 0,
        };
        let expr = parse("info(base)").unwrap();
        let result = Evaluator::new(&source)
            .instant(&expr, 0)
            .unwrap()
            .vector()
            .unwrap();
        assert_eq!(source.requests.borrow().len(), 3);
        assert_eq!(result[0].labels["version"], "one");
        assert_eq!(result[1].labels["version"], "two");
        assert!(!result[2].labels.contains_key("version"));
        assert!(!result[3].labels.contains_key("version"));

        source.memory.series.last_mut().unwrap().samples[0].value = histogram(0.0);
        let error = Evaluator::new(&source).instant(&expr, 0).unwrap_err();
        assert!(error
            .message
            .starts_with("this should be an info metric, with float samples:"));

        source.memory.series.last_mut().unwrap().samples[0].value = SampleValue::Float(1.0);
        source.memory.series.push(series(
            "target_info",
            &[
                ("instance", literal),
                ("job", "worker"),
                ("version", "other"),
            ],
            &[(0, 1.0)],
        ));
        let error = Evaluator::new(&source).instant(&expr, 0).unwrap_err();
        assert!(error
            .message
            .starts_with("found duplicate series for info metric:"));
    }

    #[test]
    fn seeks_only_in_window_and_does_not_read_without_identity() {
        let source = ObservedSource {
            memory: MemorySource {
                series: vec![
                    series(
                        "base",
                        &[("job", "api")],
                        &[(400, 2.0), (420, 3.0), (430, 4.0)],
                    ),
                    series(
                        "target_info",
                        &[("job", "api"), ("version", "1")],
                        &[
                            (100, 1.0),
                            (420, 1.0),
                            (430, f64::from_bits(STALE_NAN)),
                            (450, 1.0),
                        ],
                    ),
                ],
            },
            requests: RefCell::default(),
            source_work: 0,
        };
        let mut eval = Evaluator::new(&source);
        let expr = parse(r#"info(base, {version=~".+"})"#).unwrap();
        eval.lookback = 300;
        assert!(eval
            .instant(&expr, 400)
            .unwrap()
            .vector()
            .unwrap()
            .is_empty());
        eval.lookback = 0;
        assert_eq!(
            eval.instant(&expr, 420).unwrap().vector().unwrap()[0].labels["version"],
            "1"
        );
        eval.lookback = 300;
        assert!(eval
            .instant(&expr, 430)
            .unwrap()
            .vector()
            .unwrap()
            .is_empty());
        assert_eq!(
            eval.instant(&parse("info(vector(1))").unwrap(), 430)
                .unwrap()
                .vector()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            *source.requests.borrow(),
            [
                (expr_key(&expr), 100, 400),
                (expr_key(&expr), 420, 420),
                (expr_key(&expr), 130, 430)
            ]
        );
    }

    #[test]
    fn a_later_identity_selects_info_even_on_an_earlier_empty_step() {
        let mut metadata = series("target_info", &[("job", "api")], &[(0, 0.0)]);
        metadata.samples[0].value = histogram(1.0);
        let src = MemorySource {
            series: vec![series("base", &[("job", "api")], &[(2_000, 2.0)]), metadata],
        };
        let mut evaluator = Evaluator::new(&src);
        evaluator.lookback = 1_000;
        let error = "this should be an info metric, with float samples: {__name__=\"target_info\", job=\"api\"}";
        assert_eq!(
            evaluator
                .range(&parse("info(base)").unwrap(), 0, 2_000, 1_000)
                .unwrap_err()
                .message,
            error
        );
        let subquery = parse("last_over_time(info(base)[3s:1s])").unwrap();
        assert_eq!(
            evaluator.instant(&subquery, 2_000).unwrap_err().message,
            error
        );
    }

    fn histogram(sum: f64) -> SampleValue {
        SampleValue::Histogram(Arc::new(Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![],
            negative_spans: vec![],
            custom_values: vec![],
            counts: HistogramCounts::Float {
                count: 0.0,
                zero_count: 0.0,
                positive_counts: vec![],
                negative_counts: vec![],
            },
        }))
    }

    #[test]
    fn carries_histograms_from_base_and_rejects_live_histogram_info() {
        let mut source = MemorySource {
            series: vec![
                series("base", &[("job", "api")], &[(0, 1.0)]),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "1")],
                    &[(0, 1.0)],
                ),
            ],
        };
        source.series[0].samples[0].value = histogram(0.0);
        let result = vector(&source, "info(base)");
        assert_eq!(result[0].value, histogram(0.0));
        assert_eq!(result[0].labels["version"], "1");
        source.series[1].samples[0].value = histogram(f64::from_bits(STALE_NAN));
        assert!(!vector(&source, "info(base)")[0]
            .labels
            .contains_key("version"));
        source.series[1].samples[0].value = histogram(0.0);
        let error = Evaluator::new(&source)
            .instant(&parse("info(base)").unwrap(), 100)
            .unwrap_err();
        assert!(error
            .message
            .starts_with("this should be an info metric, with float samples:"));
    }

    #[test]
    fn honors_input_timing_and_preserves_annotations() {
        let source = MemorySource {
            series: vec![
                series("base", &[("job", "api")], &[(0, 1.0), (400_000, 2.0)]),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "old")],
                    &[(0, 1.0)],
                ),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "new")],
                    &[(400_000, 1.0)],
                ),
            ],
        };
        let mut eval = Evaluator::new(&source);
        let result = eval
            .instant(&parse("info(base @ 0)").unwrap(), 400_000)
            .unwrap()
            .vector()
            .unwrap();
        assert_eq!(result[0].labels["version"], "old");
        let query = r#"info(sort(base), {version=~".+"})"#;
        let parsed = parse_query(query).unwrap();
        let mut eval = eval.with_query_positions(&parsed);
        eval.range(parsed.expr(), 400_000, 401_000, 1_000).unwrap();
        let (warnings, _) = eval.annotations(query);
        assert!(warnings
            .iter()
            .any(|message| message.contains("sort is ineffective")));
    }

    #[test]
    fn aggregates_use_the_step_when_info_input_has_no_shared_reference() {
        let source = MemorySource {
            series: vec![
                series("base", &[("job", "api")], &[(0, 1.0)]),
                series("other", &[("job", "worker")], &[(1_000, 2.0)]),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "first")],
                    &[(400_000, 1.0)],
                ),
                series(
                    "target_info",
                    &[("job", "api"), ("version", "second")],
                    &[(800_000, 1.0)],
                ),
            ],
        };
        let mut eval = Evaluator::new(&source);
        for operand in ["base @ 0 or other @ 1", "base @ 0 or vector(1)"] {
            let expr = parse(&format!("sum by (version) (info({operand}))")).unwrap();
            let matrix = eval
                .range(&expr, 400_000, 800_000, 400_000)
                .unwrap()
                .matrix()
                .unwrap();
            assert_eq!(matrix[1].labels["version"], "first");
            assert_eq!(matrix[1].samples[0].timestamp, 400_000);
            assert_eq!(matrix[2].labels["version"], "second");
            assert_eq!(matrix[2].samples[0].timestamp, 800_000);
        }

        let query = r#"sort(info(base @ 0, {version=~".*"}))"#;
        let parsed = parse_query(query).unwrap();
        let mut eval = eval.with_query_positions(&parsed);
        eval.range(parsed.expr(), 400_000, 800_000, 400_000)
            .unwrap();
        assert!(eval.annotations(query).0.is_empty());
    }

    #[test]
    fn applies_query_work_and_sample_budgets_to_info_reads() {
        let mut source = ObservedSource {
            memory: MemorySource {
                series: vec![
                    series("base", &[("job", "api")], &[(0, 1.0)]),
                    series("target_info", &[("job", "api")], &[(0, 1.0)]),
                ],
            },
            requests: RefCell::default(),
            source_work: 10_000,
        };
        let expr = parse("info(base)").unwrap();
        let mut eval = Evaluator::new(&source);
        eval.max_eval_steps = 1_000;
        assert_eq!(
            eval.instant(&expr, 0).unwrap_err().message,
            "evaluation work budget exceeded"
        );
        source.source_work = 0;
        let mut eval = Evaluator::new(&source);
        eval.max_points = 1;
        assert_eq!(
            eval.instant(&expr, 0).unwrap_err().message,
            "query sample budget exceeded"
        );
    }
}
