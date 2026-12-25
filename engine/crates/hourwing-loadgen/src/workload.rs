//! The avalanche v0.7.0 workload as Prometheus scrapes it and sends it over remote write.
//!
//! Everything here is a pure function of the parameters and the seed, so any request can be
//! generated independently (parallel generation) and any series' expected samples can be
//! recomputed for verification.
//!
//! Shape: `T` targets, each exposing `G` gauge and `C` counter metrics with `S` series each.
//! Series `(t, m, s)` with `m < G` is gauge `m`, otherwise counter `m - G`.
//!
//! Labels (sorted by name, as Prometheus sends them):
//! `__name__`, `cycle_id`, `instance`, `job`, `label_key_kkkkk_0..9`, `series_id`.
//!
//! Requests and timestamps use window-local rounds. Values and churn use absolute rounds.
//! Target `t` is scraped at `start_ms + t * (15000 / T) + k * 15000` in local round `k`.
//!
//! For absolute round `a`, gauge = `u(a/2)` and counter = `u(e0) + u(e0+1) + ... + u(a/2)`
//! (avalanche `--value-interval=30`). Here `u(e)` is a uniform integer
//! in `0..100` derived from `splitmix64(seed, t, m, s, cycle, e)` and `e0` is the value epoch the
//! series was created in (0 without churn).
//!
//! Churn (avalanche `--series-interval` generalised to a fraction): with `every = E` and
//! `fraction = f`, the first `round(f * S)` series ids of every metric get `cycle_id = a / E`, so
//! every `E` rounds they are replaced by new series (new label set, counters restart). The other
//! series keep `cycle_id="0"` forever. `f = 1` is exactly avalanche's series-interval behaviour.

use hourwing_remote::{encode_series, Sample};

pub const SCRAPE_INTERVAL_MS: i64 = 15_000;
pub const LABEL_COUNT: usize = 10;
/// Labels per series: `__name__`, `cycle_id`, `instance`, `job`, 10 label_key_*, `series_id`.
pub const LABELS_PER_SERIES: usize = LABEL_COUNT + 5;
pub const JOB: &str = "avalanche";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shape {
    pub targets: u32,
    pub gauges: u32,
    pub counters: u32,
    pub series_per_metric: u32,
}

impl Shape {
    pub const DEFAULT_GAUGES: u32 = 400;
    pub const DEFAULT_COUNTERS: u32 = 100;
    pub const DEFAULT_SERIES_PER_METRIC: u32 = 100;

    pub fn metrics(&self) -> u32 {
        self.gauges + self.counters
    }

    pub fn series_per_target(&self) -> u64 {
        u64::from(self.metrics()) * u64::from(self.series_per_metric)
    }

    pub fn active_series(&self) -> u64 {
        u64::from(self.targets) * self.series_per_target()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Churn {
    /// Rounds between series replacements (>= 1).
    pub every: u32,
    /// Fraction of series ids per metric that are replaced, in (0, 1].
    pub fraction: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SeriesKey {
    pub target: u32,
    pub metric: u32,
    pub series: u32,
    pub cycle: u32,
}

#[derive(Clone, Debug)]
pub struct Workload {
    pub shape: Shape,
    /// Absolute index of the first round in this dataset.
    pub round_offset: u32,
    pub rounds: u32,
    /// Timestamp of target 0 in the first round of this dataset.
    pub start_ms: i64,
    /// Logical step between consecutive rounds in milliseconds (default 15,000).
    pub scrape_interval_ms: i64,
    pub seed: u64,
    /// Max series (= samples, one sample per series) per request.
    pub batch: u32,
    pub churn: Option<Churn>,
}

#[inline]
pub fn splitmix64(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Per-series random stream id: `splitmix64` chain over (seed, target, metric, series, cycle).
#[inline]
fn series_hash(seed: u64, key: SeriesKey) -> u64 {
    let mut h = splitmix64(seed);
    for x in [key.target, key.metric, key.series, key.cycle] {
        h = splitmix64(h ^ u64::from(x));
    }
    h
}

/// Uniform integer in `0..100` for one (series, value epoch).
#[inline]
fn uniform100(series_h: u64, epoch: u32) -> u64 {
    let h = splitmix64(series_h ^ u64::from(epoch).wrapping_mul(0xD1B5_4A32_D192_ED03));
    ((u128::from(h) * 100) >> 64) as u64
}

impl Workload {
    pub fn validate(&self) -> Result<(), String> {
        let s = &self.shape;
        if s.targets == 0 || s.metrics() == 0 || s.series_per_metric == 0 {
            return Err("targets, gauges+counters and series-per-metric must be > 0".into());
        }
        if self.rounds == 0 {
            return Err("rounds must be > 0".into());
        }
        if self.round_offset.checked_add(self.rounds).is_none() {
            return Err("round-offset + rounds exceeds the supported round range".into());
        }
        if self.scrape_interval_ms <= 0 {
            return Err("step-ms must be > 0".into());
        }
        let duration = i64::from(self.rounds - 1)
            .checked_mul(self.scrape_interval_ms)
            .and_then(|d| d.checked_add(i64::from(s.targets - 1) * self.offset_step_ms()))
            .ok_or("last sample timestamp overflows i64")?;
        if self.start_ms.checked_add(duration).is_none() {
            return Err("last sample timestamp overflows i64".into());
        }
        if self.batch == 0 {
            return Err("batch must be > 0".into());
        }
        if let Some(c) = self.churn {
            if c.every == 0 {
                return Err("churn-every must be >= 1".into());
            }
            if !(c.fraction > 0.0 && c.fraction <= 1.0) {
                return Err("churn fraction must be in (0, 1]".into());
            }
        }
        Ok(())
    }

    pub fn series_per_round(&self) -> u64 {
        self.shape.active_series()
    }

    pub fn requests_per_round(&self) -> u64 {
        self.series_per_round().div_ceil(u64::from(self.batch))
    }

    pub fn total_requests(&self) -> u64 {
        self.requests_per_round() * u64::from(self.rounds)
    }

    pub fn total_samples(&self) -> u64 {
        self.series_per_round() * u64::from(self.rounds)
    }

    /// Request `i` covers window-local round `k`, series positions `[p0, p1)` of that round.
    pub fn request_range(&self, i: u64) -> (u32, u64, u64) {
        let rpr = self.requests_per_round();
        let k = (i / rpr) as u32;
        let p0 = (i % rpr) * u64::from(self.batch);
        let p1 = (p0 + u64::from(self.batch)).min(self.series_per_round());
        (k, p0, p1)
    }

    /// Position within a round -> (target, metric, series): targets, then metrics, then series.
    #[inline]
    pub fn position(&self, p: u64) -> (u32, u32, u32) {
        let spm = u64::from(self.shape.series_per_metric);
        let spt = self.shape.series_per_target();
        let t = (p / spt) as u32;
        let m = ((p % spt) / spm) as u32;
        let s = (p % spm) as u32;
        (t, m, s)
    }

    pub fn offset_step_ms(&self) -> i64 {
        self.scrape_interval_ms / i64::from(self.shape.targets)
    }

    #[inline]
    pub fn timestamp(&self, target: u32, round: u32) -> i64 {
        self.start_ms
            + i64::from(target) * self.offset_step_ms()
            + i64::from(round) * self.scrape_interval_ms
    }

    /// Last timestamp in the data set.
    pub fn end_ms(&self) -> i64 {
        self.timestamp(self.shape.targets - 1, self.rounds - 1)
    }

    /// Series ids per metric that churn (`round(fraction * S)`), 0 without churn.
    pub fn churning_per_metric(&self) -> u32 {
        match self.churn {
            None => 0,
            Some(c) => ((c.fraction * f64::from(self.shape.series_per_metric)).round() as u32)
                .clamp(1, self.shape.series_per_metric),
        }
    }

    #[inline]
    pub fn cycle(&self, series: u32, round: u32) -> u32 {
        match self.churn {
            Some(c) if series < self.churning_per_metric() => (self.round_offset + round) / c.every,
            _ => 0,
        }
    }

    /// Absolute cycle IDs of the churning series present in this dataset.
    pub fn churn_cycles(&self) -> std::ops::Range<u32> {
        self.cycle(0, 0)..self.cycle(0, self.rounds - 1) + 1
    }

    /// Number of distinct cycle ids a churning series goes through (1 without churn).
    pub fn cycles(&self) -> u32 {
        let cycles = self.churn_cycles();
        cycles.end - cycles.start
    }

    /// Window-local rounds `[first, end)` in which series `key` exists.
    pub fn rounds_of(&self, key: SeriesKey) -> (u32, u32) {
        match self.churn {
            Some(c) if key.series < self.churning_per_metric() => {
                let first = key.cycle.saturating_mul(c.every);
                let local = |round: u32| round.saturating_sub(self.round_offset).min(self.rounds);
                (local(first), local(first.saturating_add(c.every)))
            }
            _ => {
                if key.cycle == 0 {
                    (0, self.rounds)
                } else {
                    (0, 0)
                }
            }
        }
    }

    /// Distinct series over the whole data set (= active series without churn).
    pub fn unique_series(&self) -> u64 {
        let n = u64::from(self.churning_per_metric());
        let s = u64::from(self.shape.series_per_metric);
        let per_metric = (s - n) + n * u64::from(self.cycles());
        u64::from(self.shape.targets) * u64::from(self.shape.metrics()) * per_metric
    }

    pub fn is_gauge(&self, metric: u32) -> bool {
        metric < self.shape.gauges
    }

    /// One term of the counter sum for this series and absolute value epoch.
    pub fn counter_increment(&self, key: SeriesKey, epoch: u32) -> u64 {
        uniform100(series_hash(self.seed, key), epoch)
    }

    /// Value of series `(t, m, s)` at round `k` (cycle derived from `k`).
    pub fn value(&self, target: u32, metric: u32, series: u32, round: u32) -> f64 {
        let key = SeriesKey {
            target,
            metric,
            series,
            cycle: self.cycle(series, round),
        };
        let h = series_hash(self.seed, key);
        let epoch = (self.round_offset + round) / 2;
        if self.is_gauge(metric) {
            uniform100(h, epoch) as f64
        } else {
            // A counter starts at its series' birth, which may precede this window.
            let first = self.churn.map_or(0, |c| key.cycle * c.every);
            let sum: u64 = (first / 2..=epoch).map(|e| uniform100(h, e)).sum();
            sum as f64
        }
    }

    pub fn metric_name(&self, metric: u32) -> String {
        if self.is_gauge(metric) {
            format!("avalanche_gauge_metric_mmmmm_0_{metric}")
        } else {
            format!(
                "avalanche_counter_metric_mmmmm_0_{}_total",
                metric - self.shape.gauges
            )
        }
    }

    /// Full sorted label set of a series.
    pub fn labels(&self, key: SeriesKey) -> Vec<(String, String)> {
        let mut v = vec![
            ("__name__".to_string(), self.metric_name(key.metric)),
            ("cycle_id".to_string(), key.cycle.to_string()),
            ("instance".to_string(), instance(key.target)),
            ("job".to_string(), JOB.to_string()),
        ];
        for i in 0..LABEL_COUNT {
            v.push((label_key(i), label_val(i)));
        }
        v.push(("series_id".to_string(), key.series.to_string()));
        v
    }

    /// Expected `(timestamp_ms, value)` samples of one series, in time order.
    pub fn expected_samples(&self, key: SeriesKey) -> Vec<(i64, f64)> {
        let (first, end) = self.rounds_of(key);
        (first..end)
            .map(|k| {
                (
                    self.timestamp(key.target, k),
                    self.value(key.target, key.metric, key.series, k),
                )
            })
            .collect()
    }

    /// Appends the protobuf `WriteRequest` body (not compressed) of request `i`. Returns samples.
    /// Counter values sum hashes from the series' birth, so any request can be generated
    /// independently.
    pub fn encode_request(&self, table: &LabelTable, i: u64, raw: &mut Vec<u8>) -> u32 {
        self.encode_request_with_values(table, i, raw, |t, m, s, k| self.value(t, m, s, k))
    }

    pub fn encode_request_with_values(
        &self,
        table: &LabelTable,
        i: u64,
        raw: &mut Vec<u8>,
        mut value: impl FnMut(u32, u32, u32, u32) -> f64,
    ) -> u32 {
        let (k, p0, p1) = self.request_range(i);
        let mut labels: [(&[u8], &[u8]); LABELS_PER_SERIES] = [(&[], &[]); LABELS_PER_SERIES];
        labels[0].0 = b"__name__";
        labels[1].0 = b"cycle_id";
        labels[2].0 = b"instance";
        labels[3] = (b"job", JOB.as_bytes());
        for j in 0..LABEL_COUNT {
            labels[4 + j] = (
                table.label_keys[j].as_bytes(),
                table.label_vals[j].as_bytes(),
            );
        }
        labels[LABELS_PER_SERIES - 1].0 = b"series_id";
        for p in p0..p1 {
            let (t, m, s) = self.position(p);
            let cycle = self.cycle(s, k);
            labels[0].1 = table.metric_names[m as usize].as_bytes();
            labels[1].1 = table.cycle(cycle);
            labels[2].1 = table.instances[t as usize].as_bytes();
            labels[LABELS_PER_SERIES - 1].1 = table.series_ids[s as usize].as_bytes();
            let sample = Sample {
                value: value(t, m, s, k),
                timestamp: self.timestamp(t, k),
            };
            encode_series(raw, &labels, &[sample]);
        }
        (p1 - p0) as u32
    }
}

pub fn instance(target: u32) -> String {
    format!("avalanche-{target}:9001")
}

pub fn label_key(i: usize) -> String {
    format!("label_key_kkkkk_{i}")
}

pub fn label_val(i: usize) -> String {
    format!("label_val_vvvvv_{i}")
}

/// Pre-rendered label strings shared by all generator threads.
pub struct LabelTable {
    pub metric_names: Vec<String>,
    pub instances: Vec<String>,
    pub series_ids: Vec<String>,
    first_cycle: u32,
    cycles: Vec<String>,
    pub label_keys: Vec<String>,
    pub label_vals: Vec<String>,
}

impl LabelTable {
    pub fn new(w: &Workload) -> LabelTable {
        let cycles = w.churn_cycles();
        let first_cycle = cycles.start.max(1);
        LabelTable {
            metric_names: (0..w.shape.metrics()).map(|m| w.metric_name(m)).collect(),
            instances: (0..w.shape.targets).map(instance).collect(),
            series_ids: (0..w.shape.series_per_metric)
                .map(|s| s.to_string())
                .collect(),
            first_cycle,
            cycles: (first_cycle..cycles.end).map(|c| c.to_string()).collect(),
            label_keys: (0..LABEL_COUNT).map(label_key).collect(),
            label_vals: (0..LABEL_COUNT).map(label_val).collect(),
        }
    }

    #[inline]
    fn cycle(&self, c: u32) -> &[u8] {
        if c == 0 {
            b"0"
        } else {
            self.cycles[(c - self.first_cycle) as usize].as_bytes()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    fn wl(targets: u32, g: u32, c: u32, s: u32, rounds: u32, batch: u32) -> Workload {
        Workload {
            shape: Shape {
                targets,
                gauges: g,
                counters: c,
                series_per_metric: s,
            },
            round_offset: 0,
            rounds,
            start_ms: 1_700_000_000_000,
            scrape_interval_ms: SCRAPE_INTERVAL_MS,
            seed: 42,
            batch,
            churn: None,
        }
    }

    type Decoded = Vec<(Vec<(String, String)>, Vec<(i64, f64)>)>;

    fn decode(raw: &[u8]) -> Decoded {
        let mut out = Vec::new();
        let mut scratch = hourwing_remote::SeriesBuf::default();
        hourwing_remote::for_each_series(raw, &mut scratch, |s| {
            let labels = s
                .labels
                .iter()
                .map(|l| {
                    (
                        String::from_utf8(l.name.to_vec()).unwrap(),
                        String::from_utf8(l.value.to_vec()).unwrap(),
                    )
                })
                .collect();
            let samples = s.samples.iter().map(|x| (x.timestamp, x.value)).collect();
            out.push((labels, samples));
            Ok(())
        })
        .unwrap();
        out
    }

    #[test]
    fn default_shape_counts() {
        let s = Shape {
            targets: 20,
            gauges: 400,
            counters: 100,
            series_per_metric: 100,
        };
        assert_eq!(s.series_per_target(), 50_000);
        assert_eq!(s.active_series(), 1_000_000);
        let w = Workload {
            shape: s,
            round_offset: 0,
            rounds: 40,
            start_ms: 0,
            scrape_interval_ms: SCRAPE_INTERVAL_MS,
            seed: 1,
            batch: 2000,
            churn: None,
        };
        assert_eq!(w.requests_per_round(), 500);
        assert_eq!(w.total_requests(), 20_000);
        assert_eq!(w.total_samples(), 40_000_000);
        assert_eq!(w.offset_step_ms(), 750);
        assert_eq!(w.unique_series(), 1_000_000);
    }

    #[test]
    fn labels_are_sorted_and_named_like_avalanche() {
        let w = wl(3, 2, 2, 5, 4, 7);
        let gauge = w.labels(SeriesKey {
            target: 2,
            metric: 1,
            series: 4,
            cycle: 0,
        });
        let names: Vec<&str> = gauge.iter().map(|(n, _)| n.as_str()).collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted);
        assert_eq!(names.len(), LABELS_PER_SERIES);
        let m: HashMap<_, _> = gauge.iter().cloned().collect();
        assert_eq!(m["__name__"], "avalanche_gauge_metric_mmmmm_0_1");
        assert_eq!(m["cycle_id"], "0");
        assert_eq!(m["instance"], "avalanche-2:9001");
        assert_eq!(m["job"], "avalanche");
        assert_eq!(m["series_id"], "4");
        for i in 0..LABEL_COUNT {
            assert_eq!(
                m[&format!("label_key_kkkkk_{i}")],
                format!("label_val_vvvvv_{i}")
            );
        }
        let counter = w.labels(SeriesKey {
            target: 0,
            metric: 3,
            series: 0,
            cycle: 0,
        });
        assert_eq!(counter[0].1, "avalanche_counter_metric_mmmmm_0_1_total");
    }

    #[test]
    fn batching_never_mixes_rounds_and_covers_everything_once() {
        // 3 targets * 4 metrics * 5 series = 60 series per round, batch 7 -> 9 requests/round.
        let w = wl(3, 2, 2, 5, 4, 7);
        assert_eq!(w.requests_per_round(), 9);
        let table = LabelTable::new(&w);
        let mut seen: HashSet<(String, String, String, i64)> = HashSet::new();
        let mut total = 0u64;
        for i in 0..w.total_requests() {
            let (k, p0, p1) = w.request_range(i);
            assert!(p1 > p0 && p1 - p0 <= 7);
            if i % 9 == 8 {
                assert_eq!(
                    p1 - p0,
                    60 - 8 * 7,
                    "last request of a round is the short one"
                );
            }
            let mut raw = Vec::new();
            let n = w.encode_request(&table, i, &mut raw);
            assert_eq!(u64::from(n), p1 - p0);
            let dec = decode(&raw);
            assert_eq!(dec.len() as u32, n);
            for (labels, samples) in dec {
                assert_eq!(samples.len(), 1);
                let m: HashMap<_, _> = labels.into_iter().collect();
                let t: u32 = m["instance"]
                    .trim_start_matches("avalanche-")
                    .trim_end_matches(":9001")
                    .parse()
                    .unwrap();
                let ts = samples[0].0;
                assert_eq!(
                    ts,
                    w.timestamp(t, k),
                    "every sample of a request is from the request's round"
                );
                let fresh = seen.insert((
                    m["instance"].clone(),
                    m["__name__"].clone(),
                    m["series_id"].clone(),
                    ts,
                ));
                assert!(fresh, "each (series, round) is sent exactly once");
                total += 1;
            }
        }
        assert_eq!(total, w.total_samples());
        assert_eq!(seen.len() as u64, w.total_samples());
    }

    #[test]
    fn order_is_targets_then_metrics_then_series() {
        let w = wl(2, 2, 1, 3, 1, 1000);
        let table = LabelTable::new(&w);
        let mut raw = Vec::new();
        w.encode_request(&table, 0, &mut raw);
        let dec = decode(&raw);
        let got: Vec<(String, String, String)> = dec
            .iter()
            .map(|(l, _)| {
                let m: HashMap<_, _> = l.iter().cloned().collect();
                (
                    m["instance"].clone(),
                    m["__name__"].clone(),
                    m["series_id"].clone(),
                )
            })
            .collect();
        let mut want = Vec::new();
        for t in 0..2 {
            for m in 0..3 {
                for s in 0..3 {
                    want.push((instance(t), w.metric_name(m), s.to_string()));
                }
            }
        }
        assert_eq!(got, want);
    }

    #[test]
    fn timestamps_spread_targets_and_step_by_scrape_interval() {
        let w = wl(4, 1, 0, 1, 3, 10);
        assert_eq!(w.offset_step_ms(), 3750);
        assert_eq!(w.timestamp(0, 0), w.start_ms);
        assert_eq!(w.timestamp(3, 0), w.start_ms + 3 * 3750);
        assert_eq!(w.timestamp(1, 2), w.start_ms + 3750 + 30_000);
        assert_eq!(w.end_ms(), w.start_ms + 3 * 3750 + 2 * 15_000);
    }

    #[test]
    fn gauge_values_change_only_on_even_rounds() {
        let w = wl(2, 3, 0, 4, 12, 100);
        let mut changed = false;
        for t in 0..2 {
            for m in 0..3 {
                for s in 0..4 {
                    for k in 0..12 {
                        let v = w.value(t, m, s, k);
                        assert!(v.fract() == 0.0 && (0.0..100.0).contains(&v));
                        if k % 2 == 1 {
                            assert_eq!(v, w.value(t, m, s, k - 1));
                        } else if k > 0 && v != w.value(t, m, s, k - 1) {
                            changed = true;
                        }
                    }
                }
            }
        }
        assert!(changed);
    }

    #[test]
    fn counters_start_below_100_and_grow_on_even_rounds() {
        let w = wl(2, 1, 2, 4, 20, 100);
        let mut grew = false;
        for t in 0..2 {
            for m in 1..3 {
                for s in 0..4 {
                    let v0 = w.value(t, m, s, 0);
                    assert!(v0.fract() == 0.0 && (0.0..100.0).contains(&v0));
                    for k in 1..20 {
                        let (a, b) = (w.value(t, m, s, k - 1), w.value(t, m, s, k));
                        let d = b - a;
                        assert!((0.0..100.0).contains(&d), "increment in 0..100");
                        if k % 2 == 1 {
                            assert_eq!(d, 0.0);
                        } else if d > 0.0 {
                            grew = true;
                        }
                    }
                }
            }
        }
        assert!(grew);
    }

    #[test]
    fn deterministic_per_seed() {
        let a = wl(2, 2, 2, 3, 3, 5);
        let mut b = a.clone();
        let table = LabelTable::new(&a);
        let enc = |w: &Workload| {
            let mut raw = Vec::new();
            for i in 0..w.total_requests() {
                w.encode_request(&table, i, &mut raw);
            }
            raw
        };
        assert_eq!(enc(&a), enc(&a));
        b.seed = 43;
        assert_ne!(enc(&a), enc(&b));
    }

    #[test]
    fn expected_samples_match_encoded_requests() {
        let mut w = wl(3, 2, 2, 5, 6, 13);
        w.churn = Some(Churn {
            every: 4,
            fraction: 0.4,
        });
        let table = LabelTable::new(&w);
        let mut by_series: HashMap<Vec<(String, String)>, Vec<_>> = HashMap::new();
        for i in 0..w.total_requests() {
            let mut raw = Vec::new();
            w.encode_request(&table, i, &mut raw);
            for (l, s) in decode(&raw) {
                by_series.entry(l).or_default().extend(s);
            }
        }
        assert_eq!(by_series.len() as u64, w.unique_series());
        let mut keys = HashSet::new();
        for t in 0..3 {
            for m in 0..4 {
                for s in 0..5 {
                    for c in 0..w.cycles() {
                        let key = SeriesKey {
                            target: t,
                            metric: m,
                            series: s,
                            cycle: c,
                        };
                        let exp = w.expected_samples(key);
                        if exp.is_empty() {
                            continue;
                        }
                        keys.insert(key);
                        assert_eq!(by_series[&w.labels(key)], exp, "{key:?}");
                    }
                }
            }
        }
        assert_eq!(keys.len() as u64, w.unique_series());
    }

    #[test]
    fn churn_replaces_a_fraction_every_n_rounds() {
        let mut w = wl(1, 1, 1, 10, 9, 100);
        w.churn = Some(Churn {
            every: 3,
            fraction: 0.3,
        });
        assert_eq!(w.churning_per_metric(), 3);
        assert_eq!(w.cycles(), 3);
        // 2 metrics * (7 stable + 3 churning * 3 cycles)
        assert_eq!(w.unique_series(), 2 * (7 + 9));
        assert_eq!(w.cycle(0, 0), 0);
        assert_eq!(w.cycle(2, 5), 1);
        assert_eq!(w.cycle(2, 6), 2);
        assert_eq!(w.cycle(3, 8), 0, "non-churning series keep cycle 0");
        assert_eq!(
            w.rounds_of(SeriesKey {
                target: 0,
                metric: 0,
                series: 1,
                cycle: 2
            }),
            (6, 9)
        );
        // A new counter series restarts below 100.
        let key = SeriesKey {
            target: 0,
            metric: 1,
            series: 0,
            cycle: 2,
        };
        let exp = w.expected_samples(key);
        assert_eq!(exp.len(), 3);
        assert!(exp[0].1 < 100.0);
        // Active series per round stays constant.
        assert_eq!(w.series_per_round(), 20);
    }
}
