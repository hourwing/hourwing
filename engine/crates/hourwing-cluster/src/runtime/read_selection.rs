// SPDX-License-Identifier: Apache-2.0

//! Peer read predicates. Carry native matcher components rather than printing
//! selectors to query text. Each conjunction has its own inclusive window.

use super::*;
use hourwing_tablet_contract::{LabelTerm, ValuePredicate, ValueSelector};

#[derive(Clone, Default, Deserialize, Serialize)]
pub(super) enum ReadSelection {
    /// Status endpoints count definitions even when there are no visible rows.
    #[default]
    FullDirectory,
    Definitions,
    TimeBounds,
    Matched {
        engine: MatcherEngine,
        clauses: Vec<ReadClause>,
        #[serde(default)]
        discovery_budget: bool,
    },
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(super) enum MatcherEngine {
    Export,
    BoundedEngine,
    PromqlStorage,
}

#[derive(Clone, Copy, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
enum WireOp {
    Eq,
    Ne,
    Re,
    Nre,
}

impl From<Op> for WireOp {
    fn from(op: Op) -> Self {
        match op {
            Op::Eq => Self::Eq,
            Op::Ne => Self::Ne,
            Op::Re => Self::Re,
            Op::Nre => Self::Nre,
        }
    }
}

impl From<MatchOp> for WireOp {
    fn from(op: MatchOp) -> Self {
        match op {
            MatchOp::Eq => Self::Eq,
            MatchOp::Ne => Self::Ne,
            MatchOp::Re => Self::Re,
            MatchOp::Nre => Self::Nre,
        }
    }
}

impl From<WireOp> for Op {
    fn from(op: WireOp) -> Self {
        match op {
            WireOp::Eq => Self::Eq,
            WireOp::Ne => Self::Ne,
            WireOp::Re => Self::Re,
            WireOp::Nre => Self::Nre,
        }
    }
}

#[derive(Clone, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct WireMatcher {
    name: Vec<u8>,
    op: WireOp,
    value: Vec<u8>,
}

impl WireMatcher {
    fn compile(self, engine: MatcherEngine) -> Result<SeriesMatcher, ClusterHttpError> {
        match engine {
            MatcherEngine::Export => SeriesMatcher::new(&self.name, self.op.into(), &self.value),
            // This is also the existing compiler for storage lookups driven by
            // PromQL plan_reads and for later evaluator lookups of info series.
            MatcherEngine::BoundedEngine | MatcherEngine::PromqlStorage => {
                SeriesMatcher::remote_read(&self.name, self.op.into(), &self.value, REGEX_DFA_BYTES)
            }
        }
        .map_err(ClusterHttpError::from_request_error)
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct ReadClause {
    matchers: Vec<WireMatcher>,
    window: TimeRange,
    #[serde(default)]
    latest_only: bool,
}

pub(super) struct CompiledReadSelection {
    clauses: Vec<(Vec<SeriesMatcher>, TimeRange, bool)>,
    windows: Vec<TimeRange>,
}

impl ReadSelection {
    pub(super) fn engine(
        engine: MatcherEngine,
        selectors: &[Vec<SeriesMatcher>],
        min_ts: i64,
        max_ts: i64,
    ) -> Self {
        let window = TimeRange { min_ts, max_ts };
        let mut clauses: Vec<_> = selectors
            .iter()
            .map(|matchers| ReadClause {
                matchers: matchers
                    .iter()
                    .map(|m| WireMatcher {
                        name: m.name.clone(),
                        op: m.op.into(),
                        value: m.value.clone(),
                    })
                    .collect(),
                window,
                latest_only: false,
            })
            .collect();
        if clauses.is_empty() {
            // Discovery without match[] and the remote-read all-series marker
            // match every label set, but still require samples in the window.
            clauses.push(ReadClause {
                matchers: Vec::new(),
                window,
                latest_only: false,
            });
        }
        Self::Matched {
            engine,
            clauses,
            discovery_budget: false,
        }
    }

    /// Discovery endpoints (`/api/v1/labels`, `/api/v1/label/<name>/values`, `/api/v1/series`)
    /// only check whether a series has at least one sample in `[min_ts, max_ts]`, so fetching at
    /// most one latest sample per series avoids scanning and transferring the entire window while
    /// honoring `DISCOVERY_MAX_CANDIDATES` on 100k+ series clusters.
    pub(super) fn discovery(selectors: &[Vec<SeriesMatcher>], min_ts: i64, max_ts: i64) -> Self {
        let window = TimeRange { min_ts, max_ts };
        let mut clauses: Vec<_> = selectors
            .iter()
            .map(|matchers| ReadClause {
                matchers: matchers
                    .iter()
                    .map(|m| WireMatcher {
                        name: m.name.clone(),
                        op: m.op.into(),
                        value: m.value.clone(),
                    })
                    .collect(),
                window,
                latest_only: true,
            })
            .collect();
        if clauses.is_empty() {
            clauses.push(ReadClause {
                matchers: Vec::new(),
                window,
                latest_only: true,
            });
        }
        Self::Matched {
            engine: MatcherEngine::BoundedEngine,
            clauses,
            discovery_budget: true,
        }
    }

    pub(super) fn is_discovery(&self) -> bool {
        matches!(
            self,
            Self::Matched {
                discovery_budget: true,
                ..
            }
        )
    }

    pub(super) fn promql(plan: &StoragePlan<'_>) -> Self {
        let mut grouped_full: BTreeMap<Vec<WireMatcher>, Vec<TimeRange>> = BTreeMap::new();
        let mut grouped_latest: BTreeMap<Vec<WireMatcher>, Vec<TimeRange>> = BTreeMap::new();
        for (idx, (matchers, range)) in plan.selectors.iter().enumerate() {
            let key: Vec<WireMatcher> = matchers
                .iter()
                .map(|m| WireMatcher {
                    name: m.name.as_bytes().to_vec(),
                    op: m.op.into(),
                    value: m.value.as_bytes().to_vec(),
                })
                .collect();
            let window = TimeRange {
                min_ts: *range.start(),
                max_ts: *range.end(),
            };
            let is_latest = plan.selector_latest_only.get(idx).copied().unwrap_or(false);
            if is_latest {
                grouped_latest.entry(key).or_default().push(window);
            } else {
                grouped_full.entry(key).or_default().push(window);
            }
        }
        for (matchers, range) in &plan.info_selectors {
            let key: Vec<WireMatcher> = matchers
                .iter()
                .map(|m| WireMatcher {
                    name: m.name.as_bytes().to_vec(),
                    op: m.op.into(),
                    value: m.value.as_bytes().to_vec(),
                })
                .collect();
            grouped_full.entry(key).or_default().push(TimeRange {
                min_ts: *range.start(),
                max_ts: *range.end(),
            });
        }
        let mut clauses = Vec::new();
        for (matchers, mut windows) in grouped_full {
            merge_windows(&mut windows);
            clauses.extend(windows.into_iter().map(|window| ReadClause {
                matchers: matchers.clone(),
                window,
                latest_only: false,
            }));
        }
        for (matchers, mut windows) in grouped_latest {
            // Keep distinct latest-only windows separate (e.g. `m - m offset 1m`), only deduplicating
            // identical windows so each instant selector still receives its exact latest sample.
            windows.sort_unstable_by_key(|r| (r.min_ts, r.max_ts));
            windows.dedup();
            clauses.extend(windows.into_iter().map(|window| ReadClause {
                matchers: matchers.clone(),
                window,
                latest_only: true,
            }));
        }
        Self::Matched {
            engine: MatcherEngine::PromqlStorage,
            clauses,
            discovery_budget: false,
        }
    }

    pub(super) fn compile(
        self,
        outer: TimeRange,
    ) -> Result<Option<CompiledReadSelection>, ClusterHttpError> {
        let Self::Matched {
            engine, clauses, ..
        } = self
        else {
            return Ok(None);
        };
        let mut compiled = Vec::new();
        let mut windows = Vec::new();
        for clause in clauses {
            if clause.window.min_ts > clause.window.max_ts {
                return Err(ClusterHttpError::bad_data(
                    "invalid peer read selector window",
                ));
            }
            let Some(window) = clause.window.intersect(outer) else {
                continue;
            };
            let matchers = clause
                .matchers
                .into_iter()
                .map(|matcher| matcher.compile(engine))
                .collect::<Result<Vec<_>, _>>()?;
            compiled.push((matchers, window, clause.latest_only));
            windows.push(window);
        }
        merge_windows(&mut windows);
        Ok(Some(CompiledReadSelection {
            clauses: compiled,
            windows,
        }))
    }
}

impl CompiledReadSelection {
    pub(super) fn windows(&self) -> &[TimeRange] {
        &self.windows
    }

    /// Label-index terms of each clause. A series matching a clause satisfies all its terms.
    pub(super) fn label_terms(&self) -> Vec<Vec<LabelTerm<'_>>> {
        self.clauses
            .iter()
            .map(|(matchers, _, _)| {
                let mut terms = Vec::with_capacity(matchers.len());
                for matcher in matchers {
                    push_label_terms(matcher, &mut terms);
                }
                terms
            })
            .collect()
    }

    pub(super) fn matches_any(&self, labels: &[CanonicalLabel]) -> bool {
        self.clauses
            .iter()
            .any(|(matchers, _, _)| matchers_match_canonical(matchers, labels))
    }

    /// Populates `out` with the windows matched by `labels` and returns `true` when EVERY matched
    /// clause only requires the single latest visible sample per window.
    pub(super) fn matching_windows(
        &self,
        labels: &[CanonicalLabel],
        out: &mut Vec<TimeRange>,
    ) -> bool {
        out.clear();
        let mut all_latest = true;
        for (matchers, range, latest_only) in &self.clauses {
            if matchers_match_canonical(matchers, labels) {
                out.push(*range);
                all_latest &= *latest_only;
            }
        }
        if all_latest {
            out.sort_unstable_by_key(|r| (r.min_ts, r.max_ts));
            out.dedup();
            !out.is_empty()
        } else {
            merge_windows(out);
            false
        }
    }
}

fn merge_windows(windows: &mut Vec<TimeRange>) {
    windows.sort_unstable_by_key(|r| r.min_ts);
    let mut kept = 0;
    for i in 0..windows.len() {
        let next = windows[i];
        if kept > 0 && next.min_ts <= windows[kept - 1].max_ts.saturating_add(1) {
            windows[kept - 1].max_ts = windows[kept - 1].max_ts.max(next.max_ts);
        } else {
            windows[kept] = next;
            kept += 1;
        }
    }
    windows.truncate(kept);
}

impl ValuePredicate for SeriesMatcher {
    fn accepts(&self, value: &[u8]) -> bool {
        self.matches(value)
    }
}

/// Indexed label values are never empty, and a series lacking a label reads as the empty value.
/// A matcher that accepts the empty value cannot require its label; it can at most exclude values.
fn push_label_terms<'a>(m: &'a SeriesMatcher, out: &mut Vec<LabelTerm<'a>>) {
    let name = m.name.as_slice();
    let require = |values| LabelTerm::Require { name, values };
    let accepts_absent = m.matches(b"");
    match m.op {
        Op::Eq if !accepts_absent => out.push(require(ValueSelector::Exact(&m.value))),
        Op::Ne if !accepts_absent => out.push(require(ValueSelector::Matching(m))),
        Op::Ne => out.push(LabelTerm::Exclude {
            name,
            value: &m.value,
        }),
        Op::Re if !accepts_absent => out.push(require(match m.literal_values() {
            Some(values) => ValueSelector::AnyOf(values),
            None => ValueSelector::Matching(m),
        })),
        Op::Nre if !accepts_absent => out.push(require(ValueSelector::Matching(m))),
        Op::Nre => {
            for value in m.literal_values().unwrap_or_default() {
                out.push(LabelTerm::Exclude { name, value });
            }
        }
        Op::Eq | Op::Re => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(min_ts: i64, max_ts: i64) -> TimeRange {
        TimeRange { min_ts, max_ts }
    }

    fn labels(metric: &str, id: &str) -> Vec<CanonicalLabel> {
        [("__name__", metric), ("id", id)]
            .into_iter()
            .map(|(name, value)| CanonicalLabel::new(name, value).expect("label"))
            .collect()
    }

    fn on_peer(selection: ReadSelection, outer: TimeRange) -> CompiledReadSelection {
        let payload = serde_json::to_vec(&selection).expect("encode peer selection");
        serde_json::from_slice::<ReadSelection>(&payload)
            .expect("decode peer selection")
            .compile(outer)
            .expect("compile peer selection")
            .expect("matched selection")
    }

    #[test]
    fn export_or_preserves_missing_labels_and_regex_dialect() {
        // Text export uses the unbounded Rust-dialect matcher, whose Unicode \w differs
        // from the bounded Prometheus compiler used by discovery and remote read.
        let regex = |flavor: MatcherEngine| {
            let op = match flavor {
                MatcherEngine::Export => SeriesMatcher::new(b"id", Op::Re, br"\w+"),
                MatcherEngine::BoundedEngine | MatcherEngine::PromqlStorage => {
                    SeriesMatcher::remote_read(b"id", Op::Re, br"\w+", REGEX_DFA_BYTES)
                }
            };
            op.expect("regex")
        };
        let selectors = [
            vec![
                SeriesMatcher::new(b"__name__", Op::Eq, b"word").expect("metric"),
                regex(MatcherEngine::Export),
            ],
            parse_selector(r#"other{zone=""}"#).expect("absent label selector"),
        ];
        let mut found = Vec::new();
        let selection = on_peer(
            ReadSelection::engine(MatcherEngine::Export, &selectors, 1, 20),
            range(5, 10),
        );
        selection.matching_windows(&labels("word", "é"), &mut found);
        assert_eq!(found, [range(5, 10)]);
        selection.matching_windows(&labels("other", "é"), &mut found);
        assert_eq!(found, [range(5, 10)]);
        selection.matching_windows(&labels("irrelevant", "é"), &mut found);
        assert!(found.is_empty());

        let bounded = on_peer(
            ReadSelection::engine(
                MatcherEngine::BoundedEngine,
                &[vec![regex(MatcherEngine::BoundedEngine)]],
                5,
                10,
            ),
            range(5, 10),
        );
        bounded.matching_windows(&labels("word", "é"), &mut found);
        assert!(found.is_empty());
        let all = on_peer(
            ReadSelection::engine(MatcherEngine::BoundedEngine, &[], 5, 10),
            range(5, 10),
        );
        all.matching_windows(&labels("word", "é"), &mut found);
        assert_eq!(found, [range(5, 10)]);
    }

    #[test]
    fn promql_windows_stay_bound_to_their_matchers_and_keep_info_candidates() {
        let expr =
            parser::parse(r#"info(metric{id="a"} @ 10, {version=~".*"}) or metric{id="b"} @ 30"#)
                .expect("query");
        let plan = plan_reads(&expr, 0, 0, 0, 1000, 60_000).expect("storage plan");
        let selection = on_peer(ReadSelection::promql(&plan), range(9000, 30_000));
        let mut found = Vec::new();
        selection.matching_windows(&labels("metric", "a"), &mut found);
        assert_eq!(found, [range(9000, 10_000)]);
        selection.matching_windows(&labels("metric", "b"), &mut found);
        assert_eq!(found, [range(29_000, 30_000)]);
        selection.matching_windows(&labels("target_info", "a"), &mut found);
        assert_eq!(found, [range(9000, 10_000)]);
        selection.matching_windows(&labels("other_info", "a"), &mut found);
        assert!(found.is_empty());
    }

    #[test]
    fn promql_latest_only_marks_instant_selectors_and_keeps_offsets_separate() {
        let mut found = Vec::new();
        // Pure instant query with offset keeps both distinct windows and marks latest_only = true.
        let expr = parser::parse(r#"sum(metric) - sum(metric offset 60s)"#).expect("query");
        let plan = plan_reads(&expr, 300_000, 300_000, 0, 300_000, 60_000).expect("plan");
        let sel = on_peer(ReadSelection::promql(&plan), range(-60_000, 300_000));
        assert!(sel.matching_windows(&labels("metric", "1"), &mut found));
        assert_eq!(found, [range(-60_000, 240_000), range(0, 300_000)]);

        // Matrix selector (`rate`) disables latest_only.
        let rate_expr = parser::parse(r#"rate(metric[5m])"#).expect("rate");
        let rate_plan = plan_reads(&rate_expr, 300_000, 300_000, 0, 300_000, 60_000).expect("plan");
        let rate_sel = on_peer(ReadSelection::promql(&rate_plan), range(0, 300_000));
        assert!(!rate_sel.matching_windows(&labels("metric", "1"), &mut found));

        // Multi-step range query disables latest_only.
        let inst_expr = parser::parse(r#"sum(metric)"#).expect("inst");
        let range_plan =
            plan_reads(&inst_expr, 300_000, 360_000, 30_000, 300_000, 60_000).expect("plan");
        let range_sel = on_peer(ReadSelection::promql(&range_plan), range(0, 360_000));
        assert!(!range_sel.matching_windows(&labels("metric", "1"), &mut found));
    }
}
