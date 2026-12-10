use crate::calendar::Field;
use crate::Labels;
use std::collections::BTreeMap;

const API_LIMIT: usize = 10;

#[derive(Default)]
pub(crate) struct Annotations {
    warnings: BTreeMap<String, usize>,
    infos: BTreeMap<String, usize>,
    quantiles: BTreeMap<usize, QuantileCall>,
    quantile_parameters: BTreeMap<usize, QuantileParameter>,
    overlap_windows: BTreeMap<usize, BTreeMap<Labels, i64>>,
    start_overlaps: BTreeMap<String, (usize, usize)>,
}

struct QuantileParameter {
    position: usize,
    min: f64,
    max: f64,
    nan: bool,
}

struct QuantileCall {
    position: usize,
    timestamp: i64,
    step: usize,
    metrics: BTreeMap<String, Monotonicity>,
}

#[derive(Clone)]
struct Monotonicity {
    buckets: BucketRepair,
    start: i64,
    end: i64,
    samples: i64,
    step: usize,
}

impl Monotonicity {
    fn samples_through(&self, step: usize) -> i64 {
        self.samples
            .checked_shl((step - self.step).min(64) as u32)
            .unwrap_or(0)
    }

    fn merge_bounds(&mut self, other: &Self) {
        self.buckets
            .record(other.buckets.min, other.buckets.difference);
        self.buckets
            .record(other.buckets.max, other.buckets.difference);
        self.start = self.start.min(other.start);
        self.end = self.end.max(other.end);
    }
}

#[derive(Clone)]
pub(crate) struct BucketRepair {
    min: f64,
    max: f64,
    difference: f64,
}

impl BucketRepair {
    pub(crate) fn new(bound: f64, difference: f64) -> Self {
        Self {
            min: bound,
            max: bound,
            difference,
        }
    }

    pub(crate) fn record(&mut self, bound: f64, difference: f64) {
        self.min = self.min.min(bound);
        self.max = self.max.max(bound);
        self.difference = self.difference.max(difference);
    }
}

impl Annotations {
    pub(crate) fn at(&mut self, position: usize) -> AnnotationSink<'_> {
        AnnotationSink {
            annotations: self,
            position,
            quantile_call: None,
        }
    }

    pub(crate) fn quantile_step(
        &mut self,
        node: usize,
        position: usize,
        timestamp: i64,
    ) -> AnnotationSink<'_> {
        use std::collections::btree_map::Entry;
        let advanced = match self.quantiles.entry(node) {
            Entry::Vacant(entry) => {
                entry.insert(QuantileCall {
                    position,
                    timestamp,
                    step: 0,
                    metrics: BTreeMap::new(),
                });
                true
            }
            Entry::Occupied(mut entry) if timestamp > entry.get().timestamp => {
                let call = entry.get_mut();
                call.timestamp = timestamp;
                call.step += 1;
                true
            }
            // Overlapping subqueries can revisit evaluation times already counted.
            Entry::Occupied(_) => false,
        };
        AnnotationSink {
            annotations: self,
            position,
            quantile_call: advanced.then_some(node),
        }
    }

    pub(crate) fn quantile_parameter(&mut self, node: usize, position: usize, value: f64) {
        if crate::aggregate::quantile_out_of_range(value).is_none() {
            return;
        }
        let param = self
            .quantile_parameters
            .entry(node)
            .or_insert(QuantileParameter {
                position,
                min: 0.0,
                max: 1.0,
                nan: false,
            });
        param.nan |= value.is_nan();
        param.min = param.min.min(value);
        param.max = param.max.max(value);
    }

    pub(crate) fn start_overlap(
        &mut self,
        node: usize,
        position: usize,
        labels: &Labels,
        window_end: i64,
    ) {
        use std::collections::btree_map::Entry;
        let windows = self.overlap_windows.entry(node).or_default();
        match windows.entry(labels.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(window_end);
            }
            Entry::Occupied(mut entry) if window_end > *entry.get() => {
                entry.insert(window_end);
            }
            // A fixed @ call and overlapping subquery grids can revisit the same window.
            Entry::Occupied(_) => return,
        }
        let (_, count) = self
            .start_overlaps
            .entry(metric_name(labels).to_owned())
            .or_insert((position, 0));
        *count += 1;
    }

    pub(crate) fn render(&self, query: &str) -> (Vec<String>, Vec<String>) {
        let mut quantile_warnings = BTreeMap::new();
        for param in self.quantile_parameters.values() {
            for q in [
                param.nan.then_some(f64::NAN),
                (param.min < 0.0).then_some(param.min),
                (param.max > 1.0).then_some(param.max),
            ]
            .into_iter()
            .flatten()
            {
                let message = format!("PromQL warning: {}", invalid_quantile(q));
                if !self.warnings.contains_key(&message) {
                    quantile_warnings.insert(message, param.position);
                }
            }
        }
        let warning_count =
            self.warnings.len() + quantile_warnings.len() + self.start_overlaps.len();
        let warnings = self
            .warnings
            .iter()
            .chain(quantile_warnings.iter())
            .map(|(message, &position)| with_position(message.clone(), query, position))
            .chain(self.start_overlaps.iter().map(|(metric, &(position, count))| {
                let mut message = format!(
                    "PromQL warning: sample has start time that overlaps with previous sample timestamp for metric {metric:?}"
                );
                if count > 1 && !query.is_empty() {
                    use std::fmt::Write;
                    write!(message, " ({count} occurrences)").unwrap();
                }
                with_position(message, query, position)
            }));

        // The upstream engine merges a call's cumulative diagnostics into the
        // range result every step, including steps with no fresh repair.
        let mut repairs: BTreeMap<&str, (usize, Monotonicity)> = BTreeMap::new();
        for call in self.quantiles.values() {
            for (metric, repair) in &call.metrics {
                let mut repair = repair.clone();
                repair.samples = repair.samples_through(call.step);
                repairs
                    .entry(metric)
                    .and_modify(|(position, previous)| {
                        *position = (*position).min(call.position);
                        previous.merge_bounds(&repair);
                        previous.samples = previous.samples.wrapping_add(repair.samples);
                    })
                    .or_insert((call.position, repair));
            }
        }
        let info_count = self.infos.len() + repairs.len();
        let infos = self.infos.iter().map(|(message, &position)| {
            with_position(message.clone(), query, position)
        }).chain(repairs.into_iter().map(|(metric, (position, repair))| {
            let mut message = format!(
                "PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile){}",
                metric_suffix(metric),
            );
            if !query.is_empty() {
                use std::fmt::Write;
                write!(
                    message,
                    ", from buckets {} to {}, with a max diff of {}, over {} samples from {} to {}",
                    general(repair.buckets.min, None),
                    general(repair.buckets.max, None),
                    general(repair.buckets.difference, Some(2)),
                    repair.samples,
                    utc_time(repair.start),
                    utc_time(repair.end),
                ).unwrap();
            }
            with_position(message, query, position)
        }));
        (
            limit(warnings, warning_count, "warning"),
            limit(infos, info_count, "info"),
        )
    }
}

pub(crate) struct AnnotationSink<'a> {
    annotations: &'a mut Annotations,
    position: usize,
    quantile_call: Option<usize>,
}

impl AnnotationSink<'_> {
    pub(crate) fn warning(&mut self, message: impl std::fmt::Display) {
        self.annotations
            .warnings
            .insert(format!("PromQL warning: {message}"), self.position);
    }

    pub(crate) fn info(&mut self, message: impl std::fmt::Display) {
        self.annotations
            .infos
            .insert(format!("PromQL info: {message}"), self.position);
    }

    pub(crate) fn monotonicity(&mut self, metric: &str, buckets: BucketRepair) {
        let Some(node) = self.quantile_call else {
            return;
        };
        let call = self.annotations.quantiles.get_mut(&node).unwrap();
        let next = Monotonicity {
            buckets,
            start: call.timestamp,
            end: call.timestamp,
            samples: 1,
            step: call.step,
        };
        call.metrics
            .entry(metric.to_owned())
            .and_modify(|repair| {
                // After the first annotated step, Prometheus adds this step's
                // repairs to the cumulative count and merges it into itself.
                let increment = if repair.start == next.start { 1 } else { 2 };
                repair.samples = repair.samples_through(next.step).wrapping_add(increment);
                repair.step = next.step;
                repair.merge_bounds(&next);
            })
            .or_insert(next);
    }

    pub(crate) fn mixed_samples(&mut self, metric: &str) {
        self.warning(format_args!(
            "encountered a mix of histograms and floats for metric name {metric:?}"
        ));
    }

    pub(crate) fn mixed_schemas(&mut self, metric: &str) {
        self.warning(format_args!("vector contains a mix of histograms with exponential and custom buckets schemas for metric name {metric:?}"));
    }

    pub(crate) fn reconciled(&mut self, operation: &str) {
        self.info(format_args!(
            "mismatched custom buckets were reconciled during {operation}"
        ));
    }

    pub(crate) fn reset_collision(&mut self, operation: &str) {
        self.warning(format_args!(
            "conflicting counter resets during histogram {operation}"
        ));
    }
}

pub(crate) fn metric_name(labels: &Labels) -> &str {
    labels.get("__name__").map_or("", String::as_str)
}

pub(crate) fn metric_suffix(metric: &str) -> String {
    if metric.is_empty() {
        String::new()
    } else {
        format!(" for metric name {metric:?}")
    }
}

fn limit(messages: impl Iterator<Item = String>, count: usize, kind: &str) -> Vec<String> {
    let mut out: Vec<_> = messages.take(API_LIMIT).collect();
    if count > API_LIMIT {
        out.push(format!(
            "{} more {kind} annotations omitted",
            count - API_LIMIT
        ));
    }
    out
}

fn with_position(message: String, query: &str, position: usize) -> String {
    let Some(prefix) = query
        .as_bytes()
        .get(..position)
        .filter(|_| !query.is_empty())
    else {
        return message;
    };
    let line = 1 + prefix.iter().filter(|&&byte| byte == b'\n').count();
    let column = 1 + prefix
        .rsplit(|&byte| byte == b'\n')
        .next()
        .unwrap_or_default()
        .len();
    format!("{message} ({line}:{column})")
}

fn utc_time(timestamp: i64) -> String {
    // Prometheus formats whole seconds, truncating a fractional negative timestamp.
    let seconds = timestamp / 1_000;
    let year = Field::Year.at(seconds) as i64;
    let month = Field::Month.at(seconds) as u8;
    let day = Field::DayOfMonth.at(seconds) as u8;
    let hour = Field::Hour.at(seconds) as u8;
    let minute = Field::Minute.at(seconds) as u8;
    let second = seconds.rem_euclid(60);
    let year_sign = if year < 0 { "-" } else { "" };
    let year = year.unsigned_abs();
    format!("{year_sign}{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

pub(crate) fn invalid_quantile(q: f64) -> String {
    format!(
        "quantile value should be between 0 and 1, got {}",
        general(q, None)
    )
}

/// Go's %g notation used by Prometheus in annotation text.
pub(crate) fn general(value: f64, precision: Option<usize>) -> String {
    if !value.is_finite() || value == 0.0 {
        return crate::aggregate::format_float(value);
    }
    let Some(precision) = precision else {
        return crate::aggregate::format_float_with_exponent(value, |exp| !(-4..6).contains(&exp));
    };
    let scientific = format!("{value:.digits$e}", digits = precision - 1);
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let exponent: i32 = exponent.parse().unwrap();
    let trim = |text: String| {
        if text.contains('.') {
            text.trim_end_matches('0').trim_end_matches('.').to_owned()
        } else {
            text
        }
    };
    if !(-4..precision as i32).contains(&exponent) {
        let mantissa = trim(mantissa.to_owned());
        format!("{mantissa}e{exponent:+03}")
    } else {
        let digits = (precision as i32 - 1 - exponent).max(0) as usize;
        trim(format!("{value:.digits$}"))
    }
}
