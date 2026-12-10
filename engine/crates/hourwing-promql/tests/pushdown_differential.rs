//! Differential oracle, fail-closed planner, hard memory budget, and 50k-series streaming scale
//! tests for `hourwing_promql::pushdown`.

use hourwing_promql::eval::Evaluator;
use hourwing_promql::parser::parse_query;
use hourwing_promql::pushdown::{
    analyze_pushdown, execute_tablet_partial, merge_tablet_partials, try_merge_tablet_partials,
    FallbackReason, InternedSeries, InternedSeriesCursor, OwnedInternedSeries, PartialAggOp,
    PushdownError, PushdownPlan, QueryGrid, QueryMemoryBudget, SliceSeriesCursor, SymbolDictionary,
    SymbolId, SymbolResolver, TabletPartialBatch, TabletSymbolTable,
};
use hourwing_promql::{
    InstantSample, Labels, MemorySource, RangeSeries, Sample, SampleValue, Series, Value, STALE_NAN,
};
use hourwing_remote::histogram::{
    Histogram, HistogramCounts, ResetHint, Span, CUSTOM_BUCKETS_SCHEMA,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use xxhash_rust::xxh64::xxh64;

const LOOKBACK_MS: i64 = 300_000;
const SUBQUERY_STEP_MS: i64 = 60_000;
const NUM_TABLETS: usize = 6;

struct SimulatedTablet {
    symbols: TabletSymbolTable,
    series: Vec<OwnedInternedSeries>,
}

struct ShardedFixture {
    reference: MemorySource,
    tablets: Vec<SimulatedTablet>,
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn shuffle_slice<T>(slice: &mut [T], seed: u64) {
    let mut state = seed;
    for i in (1..slice.len()).rev() {
        let j = (splitmix64(&mut state) as usize) % (i + 1);
        slice.swap(i, j);
    }
}

fn canonical_series_hash(labels: &Labels) -> u64 {
    let mut buf = Vec::new();
    for (k, v) in labels {
        buf.extend_from_slice(k.as_bytes());
        buf.push(0xff);
        buf.extend_from_slice(v.as_bytes());
        buf.push(0xfe);
    }
    xxh64(&buf, 0x517C_C1B7_2722_0A95)
}

impl ShardedFixture {
    fn from_series(all_series: Vec<Series>, num_tablets: usize) -> Self {
        let mut per_tablet_raw: Vec<Vec<&Series>> = (0..num_tablets).map(|_| Vec::new()).collect();
        for s in &all_series {
            let bucket = (canonical_series_hash(&s.labels) as usize) % num_tablets;
            per_tablet_raw[bucket].push(s);
        }

        let mut tablets = Vec::with_capacity(num_tablets);
        for (tablet_idx, raw_list) in per_tablet_raw.into_iter().enumerate() {
            // Collect all unique strings appearing on this tablet, shuffle them, and assign
            // non-sequential / scrambled SymbolIds (including sparse high SymbolIds on odd tablets)
            // so no code can accidentally rely on lexicographical SymbolId order!
            let mut strings_set = BTreeSet::new();
            for s in &raw_list {
                for (k, v) in &s.labels {
                    let k_str = std::str::from_utf8(k.as_bytes()).expect("utf8 test label");
                    strings_set.insert(k_str.to_owned());
                    strings_set.insert(v.clone());
                }
            }
            let mut strings: Vec<String> = strings_set.into_iter().collect();
            let seed = 0xD400_0000_u64 ^ ((tablet_idx as u64 + 1) * 0x1357_9BDF);
            shuffle_slice(&mut strings, seed);

            let mut dict = TabletSymbolTable::new();
            let mut rng = seed ^ 0xCAFE_BABE;
            for (pos, text) in strings.into_iter().enumerate() {
                let id = if tablet_idx % 2 == 0 {
                    // Scrambled dense IDs with an offset
                    SymbolId((pos as u32) * 3 + 7)
                } else {
                    // Include sparse IDs above DENSE_LIMIT (1 << 20) as well as low IDs
                    let base = if pos % 3 == 0 {
                        (1 << 20) + (pos as u32) * 11 + ((splitmix64(&mut rng) & 0xff) as u32)
                    } else {
                        (pos as u32) * 5 + 1
                    };
                    SymbolId(base)
                };
                dict.insert_with_id(id, text)
                    .expect("unique symbol id assignment");
            }

            let mut interned_series = Vec::with_capacity(raw_list.len());
            for (s_idx, s) in raw_list.into_iter().enumerate() {
                let mut pairs: Vec<(SymbolId, SymbolId)> = s
                    .labels
                    .iter()
                    .map(|(k, v)| {
                        let k_str = std::str::from_utf8(k.as_bytes()).expect("utf8");
                        (
                            dict.lookup(k_str).expect("interned key"),
                            dict.lookup(v).expect("interned value"),
                        )
                    })
                    .collect();
                // Scramble the label pair order on alternate series to verify order-independence.
                if (s_idx + tablet_idx) % 2 == 1 {
                    shuffle_slice(&mut pairs, seed.wrapping_add(s_idx as u64));
                }
                interned_series.push(OwnedInternedSeries {
                    labels: pairs,
                    samples: s.samples.clone(),
                });
            }

            tablets.push(SimulatedTablet {
                symbols: dict,
                series: interned_series,
            });
        }

        Self {
            reference: MemorySource { series: all_series },
            tablets,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn exp_hist(
    schema: i32,
    zero_threshold: f64,
    zero_count: f64,
    pos_offset: i32,
    pos_counts: &[f64],
    neg_offset: i32,
    neg_counts: &[f64],
    sum: f64,
    reset_hint: ResetHint,
) -> SampleValue {
    let pos_spans = if pos_counts.is_empty() {
        vec![]
    } else {
        vec![Span {
            offset: pos_offset,
            length: pos_counts.len() as u32,
        }]
    };
    let neg_spans = if neg_counts.is_empty() {
        vec![]
    } else {
        vec![Span {
            offset: neg_offset,
            length: neg_counts.len() as u32,
        }]
    };
    let total_count = zero_count + pos_counts.iter().sum::<f64>() + neg_counts.iter().sum::<f64>();
    SampleValue::Histogram(Arc::new(Histogram {
        schema,
        zero_threshold,
        sum,
        reset_hint,
        positive_spans: pos_spans,
        negative_spans: neg_spans,
        custom_values: vec![],
        counts: HistogramCounts::Float {
            count: total_count,
            zero_count,
            positive_counts: pos_counts.to_vec(),
            negative_counts: neg_counts.to_vec(),
        },
    }))
}

fn int_exp_hist(
    schema: i32,
    offset: i32,
    deltas: &[i64],
    zero_count: u64,
    sum: f64,
) -> SampleValue {
    let mut bucket = 0i64;
    let mut total = zero_count;
    for &d in deltas {
        bucket += d;
        total += bucket as u64;
    }
    SampleValue::Histogram(Arc::new(Histogram {
        schema,
        zero_threshold: 0.0,
        sum,
        reset_hint: ResetHint::Unknown,
        positive_spans: if deltas.is_empty() {
            vec![]
        } else {
            vec![Span {
                offset,
                length: deltas.len() as u32,
            }]
        },
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: total,
            zero_count,
            positive_deltas: deltas.to_vec(),
            negative_deltas: vec![],
        },
    }))
}

fn custom_hist(bounds: &[f64], offset: i32, counts: &[f64], sum: f64) -> SampleValue {
    SampleValue::Histogram(Arc::new(Histogram {
        schema: CUSTOM_BUCKETS_SCHEMA,
        zero_threshold: 0.0,
        sum,
        reset_hint: ResetHint::Unknown,
        positive_spans: if counts.is_empty() {
            vec![]
        } else {
            vec![Span {
                offset,
                length: counts.len() as u32,
            }]
        },
        negative_spans: vec![],
        custom_values: bounds.to_vec(),
        counts: HistogramCounts::Float {
            count: counts.iter().sum(),
            zero_count: 0.0,
            positive_counts: counts.to_vec(),
            negative_counts: vec![],
        },
    }))
}

fn make_labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|&(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

/// Build a rich 280+ series dataset covering floats, special IEEE-754 values, `STALE_NAN`,
/// `start_timestamp` resets, exponential & custom native histograms, and mixed conflicts.
fn build_rich_dataset() -> ShardedFixture {
    let mut series = Vec::new();
    let namespaces = ["prod", "staging", "canary", "batch"];
    let azs = ["az1", "az2", "az3"];
    let services = ["gateway", "checkout", "search"];

    // 1. 180 counter & gauge float series with resets, stale markers, start_timestamps, ties,
    //    signed zeros, NaN, +/-Inf.
    for idx in 0..180usize {
        let ns = namespaces[idx % namespaces.len()];
        let az = azs[idx % azs.len()];
        let svc = services[idx % services.len()];
        let pod = format!("pod-{idx:04}");
        let container = format!("c-{}", idx % 7);

        let mut samples = Vec::new();
        for step in 0..8i64 {
            let ts = 10_000 + step * 15_000; // 10s, 25s, 40s, 55s, 70s, 85s, 100s, 115s
            let start_ts = if idx % 5 == 0 {
                if step == 0 {
                    5_000
                } else if step == 4 {
                    // Explicit start_timestamp reset mid-stream!
                    62_000
                } else {
                    5_000
                }
            } else {
                0
            };

            let val = if idx % 29 == 0 && step == 5 {
                f64::from_bits(STALE_NAN)
            } else if idx % 31 == 0 && step >= 3 {
                f64::NAN
            } else if idx == 17 && step == 6 {
                f64::INFINITY
            } else if idx == 41 && step == 6 {
                f64::NEG_INFINITY
            } else if idx == 53 && step == 6 {
                // Paired with idx == 17 in same/global group to test +Inf + -Inf = NaN
                f64::NEG_INFINITY
            } else if idx % 19 == 0 {
                // Exact ties across multiple pods/tablets to test topk/bottomk tie-breaking!
                42.0 + (step as f64) * 10.0
            } else if idx % 23 == 0 && step == 2 {
                -0.0
            } else {
                // Counter with occasional reset at step 4
                let base = ((idx % 13) as f64) * 3.5 + 1.0;
                if idx % 7 == 0 && step >= 4 {
                    (step - 3) as f64 * base * 1.25
                } else {
                    (step + 1) as f64 * base + ((idx % 3) as f64) * 0.125
                }
            };

            samples.push(Sample {
                timestamp: ts,
                start_timestamp: start_ts,
                value: SampleValue::Float(val),
            });
        }

        let mut labels = make_labels(&[
            ("__name__", "http_requests_total"),
            ("namespace", ns),
            ("az", az),
            ("service", svc),
            ("pod_id", &pod),
            ("container_id", &container),
        ]);
        if idx % 11 == 0 {
            labels.insert("__type__".into(), "counter".into());
            labels.insert("__unit__".into(), "requests".into());
        }
        series.push(Series { labels, samples });
    }

    // 2. Cancellation & overflow stress metric (`cancel_metric` and `overflow_metric`).
    let cancel_vals = [
        ("prod", "p0", 1e100),
        ("prod", "p1", 3.1),
        ("prod", "p2", 1.3),
        ("prod", "p3", -1e100),
        ("staging", "s0", -0.0),
        ("staging", "s1", -0.0),
    ];
    for (ns, pod, v) in cancel_vals {
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "cancel_metric"),
                ("namespace", ns),
                ("pod_id", pod),
            ]),
            samples: vec![
                Sample {
                    timestamp: 40_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(v),
                },
                Sample {
                    timestamp: 70_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(v),
                },
            ],
        });
    }
    for pod in ["ov0", "ov1", "ov2", "ov3"] {
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "overflow_metric"),
                ("namespace", "prod"),
                ("pod_id", pod),
            ]),
            samples: vec![Sample {
                timestamp: 70_000,
                start_timestamp: 0,
                value: SampleValue::Float(1e308),
            }],
        });
    }

    // 3. Exponential native histograms across multiple schemas (-1, 0, 1, 2), integer & float counts,
    //    negative buckets, start_timestamps, counter resets, and stale histograms.
    for idx in 0..36usize {
        let ns = namespaces[idx % namespaces.len()];
        let az = azs[idx % azs.len()];
        let schema = match idx % 4 {
            0 => 0,
            1 => 1,
            2 => 2,
            _ => -1,
        };
        let pod = format!("hpod-{idx:03}");
        let mut samples = Vec::new();
        for step in 0..6i64 {
            let ts = 25_000 + step * 15_000; // 25s, 40s, 55s, 70s, 85s, 100s
            let mult = if idx % 6 == 0 && step >= 3 {
                // Counter reset on histogram!
                (step - 2) as f64
            } else {
                (step + 1) as f64
            };
            let value = if idx == 5 && step == 4 {
                // Stale native histogram marker
                exp_hist(
                    schema,
                    0.0,
                    1.0,
                    1,
                    &[2.0],
                    0,
                    &[],
                    f64::from_bits(STALE_NAN),
                    ResetHint::No,
                )
            } else if idx % 3 == 0 {
                int_exp_hist(
                    schema,
                    1,
                    &[(mult as i64) * 2, 1, -1],
                    mult as u64,
                    mult * 12.5 + (idx as f64) * 0.5,
                )
            } else {
                let neg_bucket = [mult * 0.5];
                exp_hist(
                    schema,
                    if idx % 8 == 0 { 0.25 } else { 0.0 },
                    mult,
                    0,
                    &[mult * 1.5, mult * 2.5, mult * 0.5],
                    1,
                    if idx % 5 == 0 { &neg_bucket } else { &[] },
                    mult * 9.75 + (idx as f64) * 0.25,
                    ResetHint::Unknown,
                )
            };
            samples.push(Sample {
                timestamp: ts,
                start_timestamp: if idx % 4 == 0 { 15_000 } else { 0 },
                value,
            });
        }
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "rpc_duration_seconds"),
                ("namespace", ns),
                ("az", az),
                ("pod_id", &pod),
            ]),
            samples,
        });
    }

    // 4. Exponential histogram sum cancellation across different schemas (matching native_histograms.rs).
    for (idx, (schema, sum_val)) in [(0, 1e100), (0, 3.1), (1, 1.3), (0, -1e100)]
        .into_iter()
        .enumerate()
    {
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "hist_cancel"),
                ("namespace", "prod"),
                ("pod_id", &format!("hc-{idx}")),
            ]),
            samples: vec![Sample {
                timestamp: 70_000,
                start_timestamp: 0,
                value: exp_hist(
                    schema,
                    0.0,
                    0.0,
                    0,
                    &[1.0],
                    0,
                    &[],
                    sum_val,
                    ResetHint::Unknown,
                ),
            }],
        });
    }

    // 5. Custom-bucket native histograms with mismatched bounds requiring intersection reconciliation.
    for idx in 0..24usize {
        let ns = namespaces[idx % namespaces.len()];
        let az = azs[idx % azs.len()];
        let bounds: &[f64] = match idx % 3 {
            0 => &[0.1, 0.5, 1.0, 5.0],
            1 => &[0.5, 1.0, 2.5, 5.0],
            _ => &[0.5, 1.0, 5.0],
        };
        let mut samples = Vec::new();
        for step in 0..5i64 {
            let ts = 40_000 + step * 15_000;
            let m = (step + 1) as f64;
            let counts: Vec<f64> = (0..bounds.len())
                .map(|b| m * ((b + 1) as f64) + (idx % 4) as f64)
                .collect();
            let sum = counts.iter().sum::<f64>() * 1.5;
            samples.push(Sample {
                timestamp: ts,
                start_timestamp: 0,
                value: custom_hist(bounds, 0, &counts, sum),
            });
        }
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "queue_wait_custom"),
                ("namespace", ns),
                ("az", az),
                ("pod_id", &format!("cpod-{idx:03}")),
            ]),
            samples,
        });
    }

    // 6. Mixed conflict metric (`mixed_metric`):
    //    - `namespace="prod"`: mixes floats & exponential histograms across tablets!
    //    - `namespace="staging"`: mixes exponential & custom histograms across tablets!
    //    - `namespace="canary"`: pure floats (survives even while prod & staging conflict!).
    //    - `namespace="batch"`: pure exponential histograms (survives!).
    for idx in 0..8usize {
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "mixed_metric"),
                ("namespace", "prod"),
                ("az", azs[idx % azs.len()]),
                ("pod_id", &format!("mprod-{idx}")),
            ]),
            samples: vec![
                Sample {
                    timestamp: 55_000,
                    start_timestamp: 0,
                    value: if idx % 2 == 0 {
                        SampleValue::Float(10.0 + idx as f64)
                    } else {
                        exp_hist(
                            0,
                            0.0,
                            1.0,
                            1,
                            &[2.0, 3.0],
                            0,
                            &[],
                            12.0,
                            ResetHint::Unknown,
                        )
                    },
                },
                Sample {
                    timestamp: 85_000,
                    start_timestamp: 0,
                    value: if idx % 2 == 0 {
                        SampleValue::Float(20.0 + idx as f64)
                    } else {
                        exp_hist(
                            0,
                            0.0,
                            2.0,
                            1,
                            &[4.0, 5.0],
                            0,
                            &[],
                            24.0,
                            ResetHint::Unknown,
                        )
                    },
                },
            ],
        });
    }
    for idx in 0..6usize {
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "mixed_metric"),
                ("namespace", "staging"),
                ("az", azs[idx % azs.len()]),
                ("pod_id", &format!("mstage-{idx}")),
            ]),
            samples: vec![
                Sample {
                    timestamp: 55_000,
                    start_timestamp: 0,
                    value: if idx % 2 == 0 {
                        exp_hist(0, 0.0, 1.0, 0, &[3.0], 0, &[], 6.0, ResetHint::Unknown)
                    } else {
                        custom_hist(&[1.0, 5.0], 0, &[2.0, 4.0], 9.0)
                    },
                },
                Sample {
                    timestamp: 85_000,
                    start_timestamp: 0,
                    value: if idx % 2 == 0 {
                        exp_hist(0, 0.0, 2.0, 0, &[5.0], 0, &[], 11.0, ResetHint::Unknown)
                    } else {
                        custom_hist(&[1.0, 5.0], 0, &[3.0, 7.0], 19.0)
                    },
                },
            ],
        });
    }
    for idx in 0..4usize {
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "mixed_metric"),
                ("namespace", "canary"),
                ("az", azs[idx % azs.len()]),
                ("pod_id", &format!("mcan-{idx}")),
            ]),
            samples: vec![
                Sample {
                    timestamp: 55_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(5.5 + idx as f64),
                },
                Sample {
                    timestamp: 85_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(8.5 + idx as f64),
                },
            ],
        });
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "mixed_metric"),
                ("namespace", "batch"),
                ("az", azs[idx % azs.len()]),
                ("pod_id", &format!("mbatch-{idx}")),
            ]),
            samples: vec![
                Sample {
                    timestamp: 55_000,
                    start_timestamp: 0,
                    value: exp_hist(1, 0.0, 1.0, 1, &[2.0, 1.0], 0, &[], 7.0, ResetHint::Unknown),
                },
                Sample {
                    timestamp: 85_000,
                    start_timestamp: 0,
                    value: exp_hist(
                        1,
                        0.0,
                        2.0,
                        1,
                        &[4.0, 3.0],
                        0,
                        &[],
                        15.0,
                        ResetHint::Unknown,
                    ),
                },
            ],
        });
    }

    ShardedFixture::from_series(series, NUM_TABLETS)
}

fn eval_reference(
    fixture: &ShardedFixture,
    query: &str,
    grid: QueryGrid,
) -> hourwing_promql::Result<Value> {
    let parsed = parse_query(query)?;
    let mut evaluator = Evaluator::new(&fixture.reference).with_query_positions(&parsed);
    evaluator.lookback = grid.lookback;
    evaluator.subquery_step = grid.subquery_step;
    evaluator.use_start_timestamps = grid.use_start_timestamps;
    if grid.is_instant() {
        evaluator.instant(parsed.expr(), grid.start)
    } else {
        evaluator.range(parsed.expr(), grid.start, grid.end, grid.step)
    }
}

fn eval_pushdown(
    fixture: &ShardedFixture,
    query: &str,
    grid: QueryGrid,
) -> hourwing_promql::Result<Value> {
    let parsed = parse_query(query)?;
    let plan = analyze_pushdown(parsed.expr(), grid, false)?;
    let PushdownPlan::PartialAgg(spec) = plan else {
        panic!("expected PushdownPlan::PartialAgg for query `{query}`, got {plan:?}");
    };

    let budget = QueryMemoryBudget::new(64 << 20);
    let mut wire_packets: Vec<Vec<u8>> = Vec::with_capacity(fixture.tablets.len());
    for tablet in &fixture.tablets {
        let mut cursor = SliceSeriesCursor::new(&tablet.series);
        let partial = execute_tablet_partial(&spec, &tablet.symbols, &mut cursor, &budget)
            .map_err(hourwing_promql::Error::from)?;
        wire_packets.push(partial.encode_bytes());
    }

    let decode_budget = QueryMemoryBudget::new(64 << 20);
    let decoded_batches: Vec<TabletPartialBatch> = wire_packets
        .iter()
        .map(|bytes| {
            TabletPartialBatch::decode_bytes_bounded(bytes, &decode_budget)
                .map_err(hourwing_promql::Error::from)
        })
        .collect::<hourwing_promql::Result<Vec<_>>>()?;

    let merge_budget = QueryMemoryBudget::new(64 << 20);
    merge_tablet_partials(&spec, &decoded_batches, &merge_budget)
}

fn floats_close(a: f64, b: f64) -> bool {
    if a.is_nan() && b.is_nan() {
        return true;
    }
    if a.is_infinite() || b.is_infinite() {
        return a == b;
    }
    if a == 0.0 && b == 0.0 {
        return a.to_bits() == b.to_bits();
    }
    let diff = (a - b).abs();
    let scale = a.abs().max(b.abs()).max(1.0);
    diff <= 1e-12 * scale
}

fn histograms_close(a: &Histogram, b: &Histogram, context: &str) {
    assert_eq!(a.schema, b.schema, "{context}: histogram schema mismatch");
    assert!(
        floats_close(a.zero_threshold, b.zero_threshold),
        "{context}: zero_threshold {} vs {}",
        a.zero_threshold,
        b.zero_threshold
    );
    assert_eq!(a.reset_hint, b.reset_hint, "{context}: reset_hint mismatch");
    assert_eq!(
        a.custom_values, b.custom_values,
        "{context}: custom_values mismatch"
    );
    assert!(
        floats_close(a.count(), b.count()),
        "{context}: count {} vs {}",
        a.count(),
        b.count()
    );
    assert!(
        floats_close(a.zero_count(), b.zero_count()),
        "{context}: zero_count {} vs {}",
        a.zero_count(),
        b.zero_count()
    );
    assert!(
        floats_close(a.sum, b.sum),
        "{context}: sum {} vs {}",
        a.sum,
        b.sum
    );
    let a_pos: Vec<(i32, f64)> = a.sparse_buckets(true).filter(|&(_, c)| c != 0.0).collect();
    let b_pos: Vec<(i32, f64)> = b.sparse_buckets(true).filter(|&(_, c)| c != 0.0).collect();
    assert_eq!(a_pos.len(), b_pos.len(), "{context}: pos bucket len");
    for ((ai, ac), (bi, bc)) in a_pos.into_iter().zip(b_pos) {
        assert_eq!(ai, bi, "{context}: pos bucket idx");
        assert!(
            floats_close(ac, bc),
            "{context}: pos bucket {ai}: {ac} vs {bc}"
        );
    }
    let a_neg: Vec<(i32, f64)> = a.sparse_buckets(false).filter(|&(_, c)| c != 0.0).collect();
    let b_neg: Vec<(i32, f64)> = b.sparse_buckets(false).filter(|&(_, c)| c != 0.0).collect();
    assert_eq!(a_neg.len(), b_neg.len(), "{context}: neg bucket len");
    for ((ai, ac), (bi, bc)) in a_neg.into_iter().zip(b_neg) {
        assert_eq!(ai, bi, "{context}: neg bucket idx");
        assert!(
            floats_close(ac, bc),
            "{context}: neg bucket {ai}: {ac} vs {bc}"
        );
    }
}

fn assert_sample_values_eq(actual: &SampleValue, expected: &SampleValue, context: &str) {
    match (actual, expected) {
        (SampleValue::Float(a), SampleValue::Float(b)) => {
            assert!(
                floats_close(*a, *b),
                "{context}: float mismatch actual={a:?} (bits={:#x}) vs expected={b:?} (bits={:#x})",
                a.to_bits(),
                b.to_bits()
            );
        }
        (SampleValue::Histogram(a), SampleValue::Histogram(b)) => {
            histograms_close(a, b, context);
        }
        _ => panic!("{context}: sample type mismatch actual={actual:?} vs expected={expected:?}"),
    }
}

fn assert_values_equivalent(actual: &Value, expected: &Value, context: &str) {
    match (actual, expected) {
        (Value::Vector(av), Value::Vector(ev)) => {
            assert_eq!(
                av.len(),
                ev.len(),
                "{context}: vector len mismatch\nactual={av:?}\nexpected={ev:?}"
            );
            for (
                i,
                (
                    InstantSample {
                        labels: al,
                        value: aval,
                        drop_name: ad,
                    },
                    InstantSample {
                        labels: el,
                        value: eval,
                        drop_name: ed,
                    },
                ),
            ) in av.iter().zip(ev.iter()).enumerate()
            {
                assert_eq!(ad, ed, "{context}[{i}]: drop_name mismatch");
                assert_eq!(al, el, "{context}[{i}]: labels mismatch");
                assert_sample_values_eq(aval, eval, &format!("{context}[{i}] {al}"));
            }
        }
        (Value::Matrix(am), Value::Matrix(em)) => {
            assert_eq!(
                am.len(),
                em.len(),
                "{context}: matrix series len mismatch\nactual={am:?}\nexpected={em:?}"
            );
            for (
                i,
                (
                    RangeSeries {
                        drop_name: ad,
                        labels: al,
                        samples: asamp,
                        window_start: aws,
                        window_end: awe,
                    },
                    RangeSeries {
                        drop_name: ed,
                        labels: el,
                        samples: esamp,
                        window_start: ews,
                        window_end: ewe,
                    },
                ),
            ) in am.iter().zip(em.iter()).enumerate()
            {
                assert_eq!(ad, ed, "{context} series[{i}]: drop_name");
                assert_eq!(al, el, "{context} series[{i}]: labels");
                assert_eq!(
                    (aws, awe),
                    (ews, ewe),
                    "{context} series[{i}]: window bounds"
                );
                assert_eq!(
                    asamp.len(),
                    esamp.len(),
                    "{context} series[{i}] {al}: sample count"
                );
                for (j, (a_pt, e_pt)) in asamp.iter().zip(esamp.iter()).enumerate() {
                    assert_eq!(
                        a_pt.timestamp, e_pt.timestamp,
                        "{context} series[{i}] pt[{j}]: timestamp"
                    );
                    assert_eq!(
                        a_pt.start_timestamp, e_pt.start_timestamp,
                        "{context} series[{i}] pt[{j}]: start_timestamp"
                    );
                    assert_sample_values_eq(
                        &a_pt.value,
                        &e_pt.value,
                        &format!("{context} {al} @ {}", a_pt.timestamp),
                    );
                }
            }
        }
        _ => panic!("{context}: Value variant mismatch actual={actual:?} vs expected={expected:?}"),
    }
}

fn assert_differential(fixture: &ShardedFixture, query: &str, grid: QueryGrid) {
    let expected = eval_reference(fixture, query, grid);
    let actual = eval_pushdown(fixture, query, grid);
    match (actual, expected) {
        (Ok(av), Ok(ev)) => {
            assert_values_equivalent(&av, &ev, &format!("query=`{query}` grid={grid:?}"));
        }
        (Err(ae), Err(ee)) => {
            assert_eq!(
                ae.message, ee.message,
                "error message mismatch for `{query}`: {ae} vs {ee}"
            );
        }
        (actual_res, expected_res) => {
            panic!(
                "result ok/err mismatch for `{query}` on {grid:?}:\npushdown={actual_res:?}\nreference={expected_res:?}"
            );
        }
    }
}

#[test]
fn differential_cartesian_matrix_floats_instant_and_range() {
    let fixture = build_rich_dataset();

    let agg_ops = [
        ("sum", ""),
        ("count", ""),
        ("min", ""),
        ("max", ""),
        ("avg", ""),
        ("group", ""),
        ("topk", "1, "),
        ("topk", "3, "),
        ("topk", "7, "),
        ("bottomk", "1, "),
        ("bottomk", "4, "),
    ];
    let groupings = [
        "",
        " by (namespace)",
        " by (namespace, az)",
        " by (missing_label)",
        " without (pod_id, container_id)",
        " without (pod_id, container_id, service)",
    ];
    let inner_exprs = [
        "http_requests_total",
        r#"http_requests_total{namespace=~"prod|canary", service!="search"}"#,
        "http_requests_total offset 15s",
        "http_requests_total @ 85",
        "rate(http_requests_total[45s])",
        "irate(http_requests_total[45s])",
        "increase(http_requests_total[45s])",
        "delta(http_requests_total[45s])",
        "idelta(http_requests_total[45s])",
        "changes(http_requests_total[45s])",
        "resets(http_requests_total[45s])",
        "avg_over_time(http_requests_total[45s])",
        "sum_over_time(http_requests_total[45s])",
        "count_over_time(http_requests_total[45s])",
        "min_over_time(http_requests_total[45s])",
        "max_over_time(http_requests_total[45s])",
        "first_over_time(http_requests_total[45s])",
        "last_over_time(http_requests_total[45s])",
        "present_over_time(http_requests_total[45s])",
    ];

    let instant_grid = QueryGrid::instant(100_000, LOOKBACK_MS, SUBQUERY_STEP_MS);
    let range_grid = QueryGrid::range(25_000, 115_000, 30_000, LOOKBACK_MS, SUBQUERY_STEP_MS);

    for (op, param_prefix) in agg_ops {
        for grouping in groupings {
            for inner in inner_exprs {
                let query = format!("{op}{grouping} ({param_prefix}{inner})");
                assert_differential(&fixture, &query, instant_grid);
                assert_differential(&fixture, &query, range_grid);
            }
        }
    }
}

#[test]
fn differential_special_floats_start_timestamps_and_extended_modifiers() {
    let fixture = build_rich_dataset();

    let grids = [
        QueryGrid::instant(70_000, LOOKBACK_MS, SUBQUERY_STEP_MS),
        QueryGrid::instant(100_000, LOOKBACK_MS, SUBQUERY_STEP_MS).with_start_timestamps(false),
        QueryGrid::range(40_000, 100_000, 15_000, LOOKBACK_MS, SUBQUERY_STEP_MS),
        QueryGrid::range(40_000, 100_000, 15_000, LOOKBACK_MS, SUBQUERY_STEP_MS)
            .with_start_timestamps(false),
        // Single-step range query (`start == end` with `step > 0` must return `Value::Matrix`)
        QueryGrid::range(70_000, 70_000, 15_000, LOOKBACK_MS, SUBQUERY_STEP_MS),
    ];

    let queries = [
        "sum by (namespace) (cancel_metric)",
        "avg by (namespace) (cancel_metric)",
        "min by (namespace) (cancel_metric)",
        "max by (namespace) (cancel_metric)",
        "avg by (namespace) (overflow_metric)",
        "sum by (namespace) (overflow_metric)",
        "sum by (namespace) (rate(http_requests_total[45s] @ end()))",
        "topk by (namespace) (3, rate(http_requests_total[45s] @ start() offset -30s))",
        "sum by (namespace) (rate(http_requests_total[45s] anchored))",
        "sum by (namespace) (increase(http_requests_total[45s] smoothed))",
        "sum by (namespace) (changes(http_requests_total[45s] anchored))",
        "sum by (namespace) (http_requests_total smoothed)",
        // Grouping by `__name__` when inner operand preserves vs drops `__name__`:
        r#"sum by (__name__, namespace) (last_over_time({__name__=~"http_requests_total|cancel_metric"}[45s]))"#,
        // Collision error parity when grouping by `__name__` on a name-dropping range function!
        r#"sum by (__name__, namespace) (rate({__name__=~"http_requests_total|cancel_metric"}[45s]))"#,
    ];

    for grid in grids {
        for query in queries {
            assert_differential(&fixture, query, grid);
        }
    }
}

#[test]
fn differential_native_histograms_exponential_custom_and_mixed_conflicts() {
    let fixture = build_rich_dataset();

    let grids = [
        QueryGrid::instant(85_000, LOOKBACK_MS, SUBQUERY_STEP_MS),
        QueryGrid::instant(70_000, LOOKBACK_MS, SUBQUERY_STEP_MS),
        QueryGrid::range(40_000, 100_000, 15_000, LOOKBACK_MS, SUBQUERY_STEP_MS),
    ];

    let hist_queries = [
        // Exponential histograms across schemas (-1, 0, 1, 2), integer + float counts, resets
        "sum(rpc_duration_seconds)",
        "sum by (namespace) (rpc_duration_seconds)",
        "sum without (pod_id) (rpc_duration_seconds)",
        "avg by (namespace) (rpc_duration_seconds)",
        "count by (namespace) (rpc_duration_seconds)",
        "group by (namespace) (rpc_duration_seconds)",
        "sum by (namespace) (rate(rpc_duration_seconds[45s]))",
        "avg by (namespace) (increase(rpc_duration_seconds[45s]))",
        "sum by (namespace) (irate(rpc_duration_seconds[45s]))",
        "sum by (namespace) (avg_over_time(rpc_duration_seconds[45s]))",
        "avg by (namespace) (sum_over_time(rpc_duration_seconds[45s]))",
        "sum by (namespace) (last_over_time(rpc_duration_seconds[45s]))",
        "sum by (namespace) (count_over_time(rpc_duration_seconds[45s]))",
        "sum by (namespace) (changes(rpc_duration_seconds[45s]))",
        "sum by (namespace) (resets(rpc_duration_seconds[45s]))",
        // Exponential histogram large cancellation across schemas
        "sum(hist_cancel)",
        "avg(hist_cancel)",
        // Custom-bucket histograms with mismatched bounds reconciliation
        "sum(queue_wait_custom)",
        "sum by (namespace) (queue_wait_custom)",
        "avg by (namespace, az) (queue_wait_custom)",
        "sum by (namespace) (rate(queue_wait_custom[35s]))",
        "avg by (namespace) (sum_over_time(queue_wait_custom[35s]))",
        // Mixed float + histogram and mixed exponential + custom conflicts!
        "sum by (namespace) (mixed_metric)",
        "avg by (namespace) (mixed_metric)",
        "count by (namespace) (mixed_metric)",
        "group by (namespace) (mixed_metric)",
        "min by (namespace) (mixed_metric)",
        "max by (namespace) (mixed_metric)",
        "topk by (namespace) (2, mixed_metric)",
        "bottomk by (namespace) (2, mixed_metric)",
        "sum(mixed_metric)",
    ];

    for grid in grids {
        for query in hist_queries {
            assert_differential(&fixture, query, grid);
        }
    }
}

#[test]
fn fail_closed_fallback_planner_matrix() {
    let grid = QueryGrid::range(0, 300_000, 60_000, LOOKBACK_MS, SUBQUERY_STEP_MS);

    // 1. Crosses promotion switch (`T_switch`) overrides every expression unconditionally.
    for q in [
        "sum by (namespace) (rate(http_requests_total[5m]))",
        "count(up)",
        "topk(5, cpu_usage)",
    ] {
        let parsed = parse_query(q).expect("valid query");
        let plan = analyze_pushdown(parsed.expr(), grid, true).expect("valid plan");
        assert!(
            matches!(
                plan,
                PushdownPlan::Fallback(FallbackReason::CrossPromotionSwitch)
            ),
            "expected CrossPromotionSwitch for `{q}`, got {plan:?}"
        );
    }

    // 2. Exhaustive structural & operator fallback reasons when `crosses_promotion_switch == false`.
    let cases: &[(&str, FallbackReason)] = &[
        ("sum(a / b)", FallbackReason::BinaryVectorJoin),
        (
            "sum by (ns) (a + on(pod) group_left() b)",
            FallbackReason::BinaryVectorJoin,
        ),
        ("a / b", FallbackReason::BinaryVectorJoin),
        ("sum(topk(2, x))", FallbackReason::NestedAggregation),
        (
            "sum(avg by (az) (rate(x[5m])))",
            FallbackReason::NestedAggregation,
        ),
        (
            "quantile(0.95, http_requests_total)",
            FallbackReason::NonMergeableAggregation("quantile".into()),
        ),
        (
            "stddev by (ns) (http_requests_total)",
            FallbackReason::NonMergeableAggregation("stddev".into()),
        ),
        (
            "stdvar(http_requests_total)",
            FallbackReason::NonMergeableAggregation("stdvar".into()),
        ),
        (
            r#"count_values("ver", build_info)"#,
            FallbackReason::NonMergeableAggregation("count_values".into()),
        ),
        (
            "limitk(5, http_requests_total)",
            FallbackReason::NonMergeableAggregation("limitk".into()),
        ),
        (
            "limit_ratio(0.25, http_requests_total)",
            FallbackReason::NonMergeableAggregation("limit_ratio".into()),
        ),
        (
            "sum(rate(http_requests_total[5m:1m]))",
            FallbackReason::Subquery,
        ),
        (
            "max_over_time(http_requests_total[5m:1m])",
            FallbackReason::Subquery,
        ),
        (
            r#"sum(label_replace(http_requests_total, "dst", "$1", "src", "(.*)"))"#,
            FallbackReason::LabelTransform,
        ),
        (
            r#"sum(label_join(http_requests_total, "dst", "-", "a", "b"))"#,
            FallbackReason::LabelTransform,
        ),
        (
            "sum(absent(http_requests_total))",
            FallbackReason::AbsenceFunction,
        ),
        (
            "absent(http_requests_total)",
            FallbackReason::AbsenceFunction,
        ),
        (
            "absent_over_time(http_requests_total[5m])",
            FallbackReason::AbsenceFunction,
        ),
        (
            "sum(info(http_requests_total))",
            FallbackReason::InfoFunction,
        ),
        ("info(http_requests_total)", FallbackReason::InfoFunction),
        (
            "topk(scalar(k_metric), http_requests_total)",
            FallbackReason::DynamicOrInvalidParameter,
        ),
        (
            "topk(0, http_requests_total)",
            FallbackReason::DynamicOrInvalidParameter,
        ),
        (
            "topk(-3, http_requests_total)",
            FallbackReason::DynamicOrInvalidParameter,
        ),
        (
            "topk(2.5, http_requests_total)",
            FallbackReason::DynamicOrInvalidParameter,
        ),
        (
            "rate(http_requests_total[5m])",
            FallbackReason::NotOuterAggregation,
        ),
        ("http_requests_total", FallbackReason::NotOuterAggregation),
        (
            "sum(abs(http_requests_total))",
            FallbackReason::UnsupportedInnerOperand,
        ),
        (
            "sum(http_requests_total * 2)",
            FallbackReason::UnsupportedInnerOperand,
        ),
        (
            "sum(deriv(http_requests_total[5m]))",
            FallbackReason::UnsupportedInnerOperand,
        ),
        (
            "sum(quantile_over_time(0.9, http_requests_total[5m]))",
            FallbackReason::UnsupportedInnerOperand,
        ),
    ];

    for (query, expected_reason) in cases {
        let parsed = parse_query(query).expect("parse fallback query");
        let plan = analyze_pushdown(parsed.expr(), grid, false).expect("analyze fallback query");
        assert_eq!(
            match &plan {
                PushdownPlan::Fallback(r) => r,
                other => panic!("expected Fallback for `{query}`, got {other:?}"),
            },
            expected_reason,
            "wrong fallback reason for `{query}`"
        );
    }

    // Verify positive classification metadata for valid pushdown queries using tuple grid Into<QueryGrid>.
    let parsed = parse_query("topk by (namespace) (5, rate(http_requests_total[5m]))").unwrap();
    let plan = analyze_pushdown(
        parsed.expr(),
        (60_000, 180_000, 60_000, 300_000, 60_000),
        false,
    )
    .unwrap();
    let PushdownPlan::PartialAgg(spec) = plan else {
        panic!("expected PartialAgg");
    };
    assert_eq!(spec.agg_op, PartialAggOp::TopK(5));
    assert_eq!(spec.eval_timestamps, vec![60_000, 120_000, 180_000]);
}

#[test]
fn hard_memory_budget_interception_and_codec_safety() {
    let fixture = build_rich_dataset();
    let grid = QueryGrid::range(25_000, 115_000, 15_000, LOOKBACK_MS, SUBQUERY_STEP_MS);

    // 1. High-group-cardinality query `sum by (pod_id)` under a 1 KiB budget must immediately
    //    short-circuit with `PushdownError::MemoryBudgetExceeded`.
    let parsed = parse_query("sum by (pod_id) (rate(http_requests_total[45s]))").unwrap();
    let PushdownPlan::PartialAgg(spec) = analyze_pushdown(parsed.expr(), grid, false).unwrap()
    else {
        panic!("expected PartialAgg");
    };
    let tiny_budget = QueryMemoryBudget::new(1_024);
    let mut cursor = SliceSeriesCursor::new(&fixture.tablets[0].series);
    let err = execute_tablet_partial(
        &spec,
        &fixture.tablets[0].symbols,
        &mut cursor,
        &tiny_budget,
    )
    .expect_err("expected hard memory budget interception");
    match err {
        PushdownError::MemoryBudgetExceeded {
            used_bytes,
            limit_bytes,
        } => {
            assert_eq!(limit_bytes, 1_024);
            assert!(used_bytes > limit_bytes, "{used_bytes} <= {limit_bytes}");
            assert!(tiny_budget.used_bytes() <= limit_bytes);
        }
        other => panic!("expected MemoryBudgetExceeded, got {other:?}"),
    }

    // 2. Native histogram bucket accumulation under tight budget short-circuits cleanly.
    let h_parsed = parse_query("sum by (pod_id) (rpc_duration_seconds)").unwrap();
    let PushdownPlan::PartialAgg(h_spec) = analyze_pushdown(
        h_parsed.expr(),
        QueryGrid::instant(85_000, LOOKBACK_MS, SUBQUERY_STEP_MS),
        false,
    )
    .unwrap() else {
        panic!("expected PartialAgg");
    };
    let hist_budget = QueryMemoryBudget::new(512);
    let mut h_cursor = SliceSeriesCursor::new(&fixture.tablets[0].series);
    let h_err = execute_tablet_partial(
        &h_spec,
        &fixture.tablets[0].symbols,
        &mut h_cursor,
        &hist_budget,
    )
    .expect_err("expected histogram budget interception");
    assert!(matches!(h_err, PushdownError::MemoryBudgetExceeded { .. }));

    // 3. Coordinator merge budget interception.
    let ample = QueryMemoryBudget::new(16 << 20);
    let batches: Vec<TabletPartialBatch> = fixture
        .tablets
        .iter()
        .map(|t| {
            let mut c = SliceSeriesCursor::new(&t.series);
            execute_tablet_partial(&spec, &t.symbols, &mut c, &ample).unwrap()
        })
        .collect();
    let coord_tiny = QueryMemoryBudget::new(512);
    let merge_err = try_merge_tablet_partials(&spec, &batches, &coord_tiny)
        .expect_err("expected coordinator merge budget interception");
    assert!(matches!(
        merge_err,
        PushdownError::MemoryBudgetExceeded {
            limit_bytes: 512,
            ..
        }
    ));

    // 4. Corrupted / truncated / forged-count wire frames fail safely without panics or OOM.
    let valid_wire = batches[0].encode_bytes();
    for cut in [0, 2, 5, valid_wire.len() / 2, valid_wire.len() - 1] {
        assert!(matches!(
            TabletPartialBatch::decode_bytes(&valid_wire[..cut]),
            Err(PushdownError::Codec(_))
        ));
    }
    let mut forged = valid_wire.clone();
    forged.push(0xff);
    assert!(matches!(
        TabletPartialBatch::decode_bytes(&forged),
        Err(PushdownError::Codec(_))
    ));
}

/// Minimal 1-method `SymbolResolver` without reverse index (`has_reverse_index() == false`)
/// to verify fallback symbol resolution parity.
struct MinimalVecResolver(Vec<String>);

impl SymbolResolver for MinimalVecResolver {
    fn resolve(&self, id: SymbolId) -> Option<&str> {
        self.0.get(id.0 as usize).map(String::as_str)
    }
}

#[test]
fn minimal_resolver_without_reverse_index_matches_dictionary_execution() {
    let resolver = MinimalVecResolver(vec![
        "__name__".into(),
        "http_requests_total".into(),
        "namespace".into(),
        "prod".into(),
        "pod".into(),
        "p1".into(),
        "p2".into(),
    ]);
    let series = vec![
        OwnedInternedSeries {
            labels: vec![
                (SymbolId(0), SymbolId(1)),
                (SymbolId(2), SymbolId(3)),
                (SymbolId(4), SymbolId(5)),
            ],
            samples: vec![
                Sample {
                    timestamp: 10_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(10.0),
                },
                Sample {
                    timestamp: 40_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(25.0),
                },
                Sample {
                    timestamp: 70_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(40.0),
                },
            ],
        },
        OwnedInternedSeries {
            labels: vec![
                (SymbolId(0), SymbolId(1)),
                (SymbolId(2), SymbolId(3)),
                (SymbolId(4), SymbolId(6)),
            ],
            samples: vec![
                Sample {
                    timestamp: 10_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(5.0),
                },
                Sample {
                    timestamp: 40_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(35.0),
                },
                Sample {
                    timestamp: 70_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(65.0),
                },
            ],
        },
    ];

    let parsed = parse_query("sum without (pod) (rate(http_requests_total[60s]))").unwrap();
    let PushdownPlan::PartialAgg(spec) = analyze_pushdown(
        parsed.expr(),
        QueryGrid::instant(70_000, LOOKBACK_MS, SUBQUERY_STEP_MS),
        false,
    )
    .unwrap() else {
        panic!("expected PartialAgg");
    };
    let budget = QueryMemoryBudget::new(64 * 1024);
    let mut cursor = SliceSeriesCursor::new(&series);
    let batch = execute_tablet_partial(&spec, &resolver, &mut cursor, &budget).unwrap();
    let out = merge_tablet_partials(&spec, &[batch], &budget)
        .unwrap()
        .vector()
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].labels, make_labels(&[("namespace", "prod")]));
    assert!(floats_close(
        match out[0].value {
            SampleValue::Float(v) => v,
            _ => panic!("expected float"),
        },
        1.5
    ));
}

/// Lending streaming cursor that synthesizes `total_series` high-cardinality series on the fly
/// while reusing a single 6-pair label buffer and 5-sample buffer — zero `BTreeMap` or per-series
/// `Vec` allocations across 50,000 series!
struct HighCardinalityStreamingCursor {
    current: usize,
    total_series: usize,
    name_key: SymbolId,
    metric_val: SymbolId,
    ns_key: SymbolId,
    ns_vals: [SymbolId; 16],
    pod_key: SymbolId,
    container_key: SymbolId,
    ip_key: SymbolId,
    first_pod_sym: u32,
    first_ip_sym: u32,
    container_vals: [SymbolId; 8],
    label_buf: Vec<(SymbolId, SymbolId)>,
    sample_buf: Vec<Sample>,
}

impl InternedSeriesCursor for HighCardinalityStreamingCursor {
    fn next_series(&mut self) -> Result<Option<InternedSeries<'_>>, PushdownError> {
        if self.current >= self.total_series {
            return Ok(None);
        }
        let idx = self.current;
        self.current += 1;

        let ns_sym = self.ns_vals[idx & 15];
        let pod_sym = SymbolId(self.first_pod_sym + idx as u32);
        let container_sym = self.container_vals[idx & 7];
        let ip_sym = SymbolId(self.first_ip_sym + idx as u32);

        self.label_buf.clear();
        self.label_buf.extend_from_slice(&[
            (self.name_key, self.metric_val),
            (self.ns_key, ns_sym),
            (self.pod_key, pod_sym),
            (self.container_key, container_sym),
            (self.ip_key, ip_sym),
        ]);

        // Deterministic counter slope: every series in namespace `g = idx & 15` increases by
        // `(g + 1) * 60.0` over a 300s (5m) window -> exact `rate(...[5m])` = `(g + 1) * 0.2` / s!
        let g = (idx & 15) as f64;
        let step_inc = (g + 1.0) * 15.0; // 15 per 75s interval -> 60 over 300s -> rate = 60/300 = 0.2*(g+1)
        self.sample_buf.clear();
        for s in 0..=4i64 {
            self.sample_buf.push(Sample {
                timestamp: s * 75_000, // 0, 75s, 150s, 225s, 300s (exact boundary endpoints -> factor = 1.0)
                start_timestamp: 0,
                value: SampleValue::Float(100.0 + (s as f64) * step_inc),
            });
        }

        Ok(Some(InternedSeries {
            labels: &self.label_buf,
            samples: &self.sample_buf,
        }))
    }
}

#[test]
fn streaming_50000_high_cardinality_series_into_16_namespaces_stays_within_kb_budget() {
    const TOTAL_SERIES: usize = 50_000;

    let mut dict = SymbolDictionary::new();
    let name_key = dict.intern("__name__");
    let metric_val = dict.intern("http_requests_total");
    let ns_key = dict.intern("namespace");
    let mut ns_vals = [SymbolId(0); 16];
    for (i, slot) in ns_vals.iter_mut().enumerate() {
        *slot = dict.intern(&format!("ns-{i:02}"));
    }
    let pod_key = dict.intern("pod_id");
    let container_key = dict.intern("container_id");
    let ip_key = dict.intern("pod_ip");
    let mut container_vals = [SymbolId(0); 8];
    for (i, slot) in container_vals.iter_mut().enumerate() {
        *slot = dict.intern(&format!(" sidecar-{i}"));
    }

    // Intern 50,000 unique pod_ids and 50,000 unique pod_ips (100,000+ symbols in dictionary!),
    // none of which should ever be allocated or exported during `sum by (namespace)`.
    let first_pod_sym = dict.intern("pod-00000").0;
    for i in 1..TOTAL_SERIES {
        dict.intern(&format!("pod-{i:05}"));
    }
    let first_ip_sym = dict.intern("10.0.0.0").0;
    for i in 1..TOTAL_SERIES {
        dict.intern(&format!(
            "10.{}.{}.{}",
            (i >> 16) & 255,
            (i >> 8) & 255,
            i & 255
        ));
    }
    assert!(dict.len() > 100_000);

    let parsed = parse_query("sum by (namespace) (rate(http_requests_total[5m]))").unwrap();
    // Note: sample at t=0 has open left boundary at `300_000 - 300_000 = 0`, so evaluate at 300_000
    // with window `[300s]` starting at `-1ms` or shift samples by +1ms? Let's check exact rate!
    // At t = 300_000, window is (0, 300_000], which contains s=1..4 (75s, 150s, 225s, 300s):
    // 3 intervals of 75s -> average = 75s, threshold = 82.5s; to_start = 75s < 82.5s, to_end = 0s,
    // so PromQL extrapolates `(225 + 75 + 0) / 225 / 300 * (3 * step_inc) = 4 * step_inc / 300 = (g+1)*0.2`!
    let grid = QueryGrid::instant(300_000, LOOKBACK_MS, SUBQUERY_STEP_MS);
    let PushdownPlan::PartialAgg(spec) = analyze_pushdown(parsed.expr(), grid, false).unwrap()
    else {
        panic!("expected PartialAgg");
    };

    // Enforce a strict 16 KiB hard memory budget across the entire 50,000-series scan!
    let budget = QueryMemoryBudget::new(16 * 1024);
    let mut cursor = HighCardinalityStreamingCursor {
        current: 0,
        total_series: TOTAL_SERIES,
        name_key,
        metric_val,
        ns_key,
        ns_vals,
        pod_key,
        container_key,
        ip_key,
        first_pod_sym,
        first_ip_sym,
        container_vals,
        label_buf: Vec::with_capacity(6),
        sample_buf: Vec::with_capacity(6),
    };

    let batch = execute_tablet_partial(&spec, &dict, &mut cursor, &budget)
        .expect("50k high-cardinality scan must fit comfortably inside 16 KiB budget");

    // Only 16 groups and 17 strings ("namespace" + 16 ns values) exported out of >100,000 symbols!
    assert_eq!(batch.groups.len(), 16);
    assert_eq!(batch.exported_symbols.len(), 17);

    let wire = batch.encode_bytes();
    assert!(
        wire.len() < 2_048,
        "expected compact < 2 KiB wire payload, got {} bytes",
        wire.len()
    );
    assert!(
        budget.peak_bytes() <= 8 * 1024,
        "expected KB-level (< 8 KiB) peak tracked memory, got {} bytes",
        budget.peak_bytes()
    );

    let decoded = TabletPartialBatch::decode_bytes(&wire).unwrap();
    let merge_budget = QueryMemoryBudget::new(32 * 1024);
    let vector = merge_tablet_partials(&spec, &[decoded], &merge_budget)
        .unwrap()
        .vector()
        .unwrap();
    assert_eq!(vector.len(), 16);

    let series_per_ns = (TOTAL_SERIES / 16) as f64; // 3125 exact
    for (g, sample) in vector.iter().enumerate() {
        assert_eq!(
            sample.labels,
            make_labels(&[("namespace", &format!("ns-{g:02}"))])
        );
        let expected_rate = series_per_ns * ((g as f64 + 1.0) * 0.2);
        let SampleValue::Float(actual_rate) = sample.value else {
            panic!("expected float");
        };
        assert!(
            floats_close(actual_rate, expected_rate),
            "ns-{g:02}: actual={actual_rate} vs expected={expected_rate}"
        );
    }
}

#[test]
fn pd_def_1_wire_validation_panic_immunity_and_budget_rollback() {
    use hourwing_promql::pushdown::{ExportedGroupPartial, HistogramPartial, PartialStepState};
    use std::collections::BTreeMap;

    // 1. Out-of-order and duplicate `step_idx` inside `ExportedGroupPartial::steps` must be
    //    rejected by BOTH `decode_bytes_bounded` and `try_merge_tablet_partials`.
    let range_parsed = parse_query("count by (namespace) (http_requests_total)").unwrap();
    let range_grid = QueryGrid::range(10_000, 40_000, 15_000, LOOKBACK_MS, SUBQUERY_STEP_MS);
    let PushdownPlan::PartialAgg(range_spec) =
        analyze_pushdown(range_parsed.expr(), range_grid, false).unwrap()
    else {
        panic!("expected PartialAgg");
    };

    for bad_steps in [
        vec![
            (0, PartialStepState::Count(1)),
            (0, PartialStepState::Count(2)),
        ],
        vec![
            (2, PartialStepState::Count(1)),
            (1, PartialStepState::Count(2)),
        ],
    ] {
        let bad_batch = TabletPartialBatch {
            agg_op: PartialAggOp::Count,
            effective_steps: 3,
            step_invariant: false,
            exported_symbols: vec!["namespace".into(), "prod".into()],
            groups: vec![ExportedGroupPartial {
                key_labels: vec![(0, 1)],
                steps: bad_steps,
            }],
        };
        let wire = bad_batch.encode_bytes();
        let budget = QueryMemoryBudget::new(1 << 20);
        assert!(
            matches!(
                TabletPartialBatch::decode_bytes_bounded(&wire, &budget),
                Err(PushdownError::Codec(_))
            ),
            "wire decoder must reject duplicate/out-of-order step_idx"
        );
        assert_eq!(
            budget.used_bytes(),
            0,
            "budget must roll back to 0 on decode error"
        );
        assert!(
            matches!(
                try_merge_tablet_partials(&range_spec, &[bad_batch], &budget),
                Err(PushdownError::Codec(_))
            ),
            "coordinator merger must reject in-memory duplicate/out-of-order step_idx"
        );
        assert_eq!(budget.used_bytes(), 0);
    }

    // 2. Forged `topk` `k > MAX_PUSHDOWN_TOPK` (`100_000`) and mismatched `PartialStepState`
    //    variant vs header `agg_op` must be rejected.
    let mut forged_topk = TabletPartialBatch::empty(PartialAggOp::TopK(3), 1, false).encode_bytes();
    // Bytes [6..10] hold `k: u32` in header (magic[0..4], version[4], agg_tag[5], k[6..10]).
    forged_topk[6..10].copy_from_slice(&100_000_u32.to_le_bytes());
    assert!(matches!(
        TabletPartialBatch::decode_bytes(&forged_topk),
        Err(PushdownError::Codec(_))
    ));

    let mismatched_variant = TabletPartialBatch {
        agg_op: PartialAggOp::Count,
        effective_steps: 1,
        step_invariant: false,
        exported_symbols: vec!["namespace".into(), "prod".into()],
        groups: vec![ExportedGroupPartial {
            key_labels: vec![(0, 1)],
            steps: vec![(0, PartialStepState::GroupPresent)],
        }],
    }
    .encode_bytes();
    assert!(matches!(
        TabletPartialBatch::decode_bytes(&mismatched_variant),
        Err(PushdownError::Codec(_))
    ));

    // 3. Forged `STATE_HIST_AGG` payloads: out-of-range `schema = 100` / `i32::MIN`,
    //    `sample_count = 0`, `idx = i64::MIN`, non-increasing custom bounds, negative threshold,
    //    and non-increasing bucket indices must ALL fail cleanly with `Err(Codec)` and zero panic!
    let make_hist_wire = |sample_count: u64,
                          schema: i32,
                          zero_threshold: f64,
                          bounds: Vec<f64>,
                          pos: Vec<(i64, f64, f64)>,
                          neg: Vec<(i64, f64, f64)>|
     -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"HWPB");
        out.push(1); // version
        out.push(1); // PartialAggOp::Sum
        out.extend_from_slice(&0_u32.to_le_bytes()); // k = 0
        out.extend_from_slice(&1_u32.to_le_bytes()); // effective_steps = 1
        out.push(0); // step_invariant = false
        out.extend_from_slice(&0_u32.to_le_bytes()); // 0 exported symbols
        out.extend_from_slice(&1_u32.to_le_bytes()); // 1 group
        out.extend_from_slice(&0_u32.to_le_bytes()); // empty key_labels
        out.extend_from_slice(&1_u32.to_le_bytes()); // 1 step
        out.extend_from_slice(&0_u32.to_le_bytes()); // step_idx = 0
        out.push(5); // STATE_HIST_AGG
        out.extend_from_slice(&sample_count.to_le_bytes());
        out.extend_from_slice(&schema.to_le_bytes());
        out.extend_from_slice(&zero_threshold.to_le_bytes());
        for v in [0.0_f64; 6] {
            // zero, zero_c, count, count_c, sum, sum_c
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.push(0); // ResetHint::Unknown
        out.extend_from_slice(&(bounds.len() as u32).to_le_bytes());
        for b in bounds {
            out.extend_from_slice(&b.to_le_bytes());
        }
        for side in [pos, neg] {
            out.extend_from_slice(&(side.len() as u32).to_le_bytes());
            for (idx, val, corr) in side {
                out.extend_from_slice(&idx.to_le_bytes());
                out.extend_from_slice(&val.to_le_bytes());
                out.extend_from_slice(&corr.to_le_bytes());
            }
        }
        out.push(0); // mean_fallback = None
        out
    };

    let bad_hist_frames = [
        // sample_count == 0
        make_hist_wire(0, 0, 0.0, vec![], vec![(1, 1.0, 0.0)], vec![]),
        // schema = 100 (> 52)
        make_hist_wire(1, 100, 0.0, vec![], vec![(1, 1.0, 0.0)], vec![]),
        // schema = i32::MIN
        make_hist_wire(1, i32::MIN, 0.0, vec![], vec![(1, 1.0, 0.0)], vec![]),
        // bucket index = i64::MIN
        make_hist_wire(1, 0, 0.0, vec![], vec![(i64::MIN, 1.0, 0.0)], vec![]),
        // negative zero_threshold
        make_hist_wire(1, 0, -0.5, vec![], vec![(1, 1.0, 0.0)], vec![]),
        // NaN zero_threshold
        make_hist_wire(1, 0, f64::NAN, vec![], vec![(1, 1.0, 0.0)], vec![]),
        // exponential histogram with custom bounds
        make_hist_wire(1, 0, 0.0, vec![1.0, 2.0], vec![(1, 1.0, 0.0)], vec![]),
        // custom histogram with non-increasing bounds
        make_hist_wire(
            1,
            CUSTOM_BUCKETS_SCHEMA,
            0.0,
            vec![5.0, 2.0],
            vec![(0, 1.0, 0.0)],
            vec![],
        ),
        // custom histogram with +Inf bound
        make_hist_wire(
            1,
            CUSTOM_BUCKETS_SCHEMA,
            0.0,
            vec![1.0, f64::INFINITY],
            vec![(0, 1.0, 0.0)],
            vec![],
        ),
        // custom histogram with negative bucket
        make_hist_wire(
            1,
            CUSTOM_BUCKETS_SCHEMA,
            0.0,
            vec![1.0, 2.0],
            vec![],
            vec![(1, 1.0, 0.0)],
        ),
    ];

    for (case_idx, bad_wire) in bad_hist_frames.iter().enumerate() {
        let budget = QueryMemoryBudget::new(1 << 20);
        let res = TabletPartialBatch::decode_bytes_bounded(bad_wire, &budget);
        assert!(
            matches!(res, Err(PushdownError::Codec(_))),
            "bad hist case {case_idx} must return Err(Codec), got {res:?}"
        );
        assert_eq!(
            budget.used_bytes(),
            0,
            "bad hist case {case_idx} leaked budget bytes"
        );
    }

    // Also verify direct in-memory `HistogramPartial::merge_partial` never panics even on extreme
    // synthetic schema gap (`52` down to `-4`, `shift = 56`, or extreme indices).
    let extreme_budget = QueryMemoryBudget::new(1 << 20);
    let SampleValue::Histogram(seed_hist) =
        exp_hist(0, 0.0, 0.0, 1, &[1.0], 0, &[], 2.0, ResetHint::Unknown)
    else {
        panic!("expected histogram");
    };
    let mut hp_hi = HistogramPartial::from_histogram(&seed_hist, &extreme_budget).unwrap();
    hp_hi.schema = 52;
    hp_hi.positive = BTreeMap::from([(i64::MIN + 1, (1.0, 0.0)), (1024, (1.0, 0.0))]);
    let mut hp_lo = HistogramPartial::from_histogram(&seed_hist, &extreme_budget).unwrap();
    hp_lo.schema = -4;
    assert!(hp_hi.merge_partial(&mut hp_lo, &extreme_budget).unwrap());
    hp_hi.release_all(&extreme_budget);
    hp_lo.release_all(&extreme_budget);
    assert_eq!(extreme_budget.used_bytes(), 0);

    // 4. Mid-decode failure after allocating many symbols & groups rolls `budget.used_bytes()`
    //    all the way back to 0!
    let mut multi_group_batch = TabletPartialBatch {
        agg_op: PartialAggOp::Count,
        effective_steps: 2,
        step_invariant: false,
        exported_symbols: (0..40).map(|i| format!("symbol-string-{i:03}")).collect(),
        groups: (1..20)
            .map(|i| ExportedGroupPartial {
                key_labels: vec![(0, i)],
                steps: vec![(0, PartialStepState::Count(i as u64))],
            })
            .collect(),
    }
    .encode_bytes();
    // Truncate near the very end so 40 symbols and 18 groups were already allocated & charged.
    multi_group_batch.truncate(multi_group_batch.len() - 3);
    let rollback_budget = QueryMemoryBudget::new(1 << 20);
    assert!(
        TabletPartialBatch::decode_bytes_bounded(&multi_group_batch, &rollback_budget).is_err()
    );
    assert_eq!(
        rollback_budget.used_bytes(),
        0,
        "mid-decode error must roll back 100% of charged bytes"
    );
}

#[test]
fn pd_def_2_native_histogram_avg_finite_overflow_matches_evaluator() {
    let mut series = Vec::new();

    // 1. Exponential native histograms with `1e308` counts & sums distributed across multiple
    //    tablets (including multiple series landing on the SAME tablet so intra-tablet overflow
    //    serializes `mean_fallback` over `encode_bytes` / `decode_bytes_bounded`, AND cross-schema
    //    `schema = 1` vs `schema = 0`).
    for idx in 0..8usize {
        let schema = if idx % 3 == 0 { 1 } else { 0 };
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "exp_overflow_hist"),
                ("namespace", if idx < 4 { "prod" } else { "staging" }),
                ("pod_id", &format!("eov-pod-{idx}")),
            ]),
            samples: vec![Sample {
                timestamp: 60_000,
                start_timestamp: 0,
                value: exp_hist(
                    schema,
                    0.0,
                    0.0,
                    1,
                    &[1e308],
                    0,
                    &[],
                    1e308,
                    ResetHint::Unknown,
                ),
            }],
        });
    }

    // 2. Custom-bucket native histograms (`CUSTOM_BUCKETS_SCHEMA`) with `1e308` counts & sums
    //    and mismatched custom bounds across tablets (`[1.0, 2.0, 5.0]` vs `[2.0, 5.0]`).
    for idx in 0..8usize {
        let bounds: &[f64] = if idx % 2 == 0 {
            &[1.0, 2.0, 5.0]
        } else {
            &[2.0, 5.0]
        };
        let counts: Vec<f64> = if idx % 2 == 0 {
            vec![0.0, 1e308, 0.0]
        } else {
            vec![1e308, 0.0]
        };
        series.push(Series {
            labels: make_labels(&[
                ("__name__", "custom_overflow_hist"),
                ("namespace", if idx < 4 { "prod" } else { "staging" }),
                ("pod_id", &format!("cov-pod-{idx}")),
            ]),
            samples: vec![Sample {
                timestamp: 60_000,
                start_timestamp: 0,
                value: custom_hist(bounds, 0, &counts, 1e308),
            }],
        });
    }

    let fixture = ShardedFixture::from_series(series, 4);
    let grid = QueryGrid::instant(60_000, LOOKBACK_MS, SUBQUERY_STEP_MS);

    for query in [
        "avg(exp_overflow_hist)",
        "avg by (namespace) (exp_overflow_hist)",
        "sum(exp_overflow_hist)",
        "sum by (namespace) (exp_overflow_hist)",
        "avg(custom_overflow_hist)",
        "avg by (namespace) (custom_overflow_hist)",
        "sum(custom_overflow_hist)",
        "sum by (namespace) (custom_overflow_hist)",
    ] {
        assert_differential(&fixture, query, grid);
    }

    // Explicitly verify that `avg(exp_overflow_hist)` and `avg(custom_overflow_hist)` returned
    // finite `1e308` (NOT `+Inf`).
    for avg_query in ["avg(exp_overflow_hist)", "avg(custom_overflow_hist)"] {
        let vec = eval_pushdown(&fixture, avg_query, grid)
            .unwrap()
            .vector()
            .unwrap();
        assert_eq!(vec.len(), 1);
        let SampleValue::Histogram(h) = &vec[0].value else {
            panic!("expected native histogram");
        };
        assert!(
            h.sum.is_finite() && floats_close(h.sum, 1e308),
            "{avg_query}: sum={}",
            h.sum
        );
        assert!(
            h.count().is_finite() && floats_close(h.count(), 1e308),
            "{avg_query}: count={}",
            h.count()
        );
    }
}

#[test]
fn pd_def_3_topk_and_bottomk_reject_unresolved_symbol_ids() {
    let mut dict = SymbolDictionary::new();
    let name_k = dict.intern("__name__");
    let metric_v = dict.intern("http_requests_total");
    let pod_k = dict.intern("pod");
    let pod_v = dict.intern("pod-a");

    let grid = QueryGrid::instant(60_000, LOOKBACK_MS, SUBQUERY_STEP_MS);
    for q in [
        "topk(3, http_requests_total)",
        "bottomk(3, http_requests_total)",
    ] {
        let parsed = parse_query(q).unwrap();
        let PushdownPlan::PartialAgg(spec) = analyze_pushdown(parsed.expr(), grid, false).unwrap()
        else {
            panic!("expected PartialAgg");
        };

        // Case A: Unregistered label VALUE `SymbolId(99_999)` must fail with `InvalidSymbol(99_999)`.
        let bad_val_series = [OwnedInternedSeries {
            labels: vec![(name_k, metric_v), (pod_k, SymbolId(99_999))],
            samples: vec![Sample {
                timestamp: 60_000,
                start_timestamp: 0,
                value: SampleValue::Float(42.0),
            }],
        }];
        let budget = QueryMemoryBudget::new(64 * 1024);
        let mut cursor = SliceSeriesCursor::new(&bad_val_series);
        assert_eq!(
            execute_tablet_partial(&spec, &dict, &mut cursor, &budget).unwrap_err(),
            PushdownError::InvalidSymbol(SymbolId(99_999))
        );

        // Case B: Unregistered label NAME `SymbolId(88_888)` must fail with `InvalidSymbol(88_888)`.
        let bad_key_series = [OwnedInternedSeries {
            labels: vec![(name_k, metric_v), (SymbolId(88_888), pod_v)],
            samples: vec![Sample {
                timestamp: 60_000,
                start_timestamp: 0,
                value: SampleValue::Float(42.0),
            }],
        }];
        let mut cursor2 = SliceSeriesCursor::new(&bad_key_series);
        assert_eq!(
            execute_tablet_partial(&spec, &dict, &mut cursor2, &budget).unwrap_err(),
            PushdownError::InvalidSymbol(SymbolId(88_888))
        );
    }
}

#[test]
fn p1_count_wire_accepts_one_ordered_step() {
    use hourwing_promql::pushdown::{ExportedGroupPartial, PartialStepState};
    let batch = TabletPartialBatch {
        agg_op: PartialAggOp::Count,
        effective_steps: 1,
        step_invariant: false,
        exported_symbols: vec!["job".into(), "app".into()],
        groups: vec![ExportedGroupPartial {
            key_labels: vec![(0, 1)],
            steps: vec![(0, PartialStepState::Count(1))],
        }],
    };
    let wire = batch.encode_bytes();
    let budget = QueryMemoryBudget::new(4096);
    let decoded =
        TabletPartialBatch::decode_bytes_bounded(&wire, &budget).expect("legal final step");
    assert_eq!(decoded.encode_bytes(), wire);
}

#[test]
fn p1_two_finite_histograms_average() {
    let series = ["a", "b"]
        .into_iter()
        .map(|pod| Series {
            labels: make_labels(&[("__name__", "h"), ("pod", pod)]),
            samples: vec![Sample {
                timestamp: 60_000,
                start_timestamp: 0,
                value: exp_hist(0, 0.0, 0.0, 1, &[1e308], 0, &[], 1e308, ResetHint::Unknown),
            }],
        })
        .collect();
    let fixture = ShardedFixture::from_series(series, 2);
    let grid = QueryGrid::instant(60_000, LOOKBACK_MS, SUBQUERY_STEP_MS);
    let rows = eval_pushdown(&fixture, "avg(h)", grid)
        .unwrap()
        .vector()
        .unwrap();
    assert_eq!(rows.len(), 1);
    let SampleValue::Histogram(hist) = &rows[0].value else {
        panic!("expected histogram")
    };
    assert_eq!(hist.sum, 1e308);
    assert_eq!(hist.count(), 1e308);
}

#[test]
fn p1_rank_accepts_interned_pod_label() {
    let fixture = ShardedFixture::from_series(
        vec![Series {
            labels: make_labels(&[("__name__", "g"), ("pod", "pod-a")]),
            samples: vec![Sample {
                timestamp: 60_000,
                start_timestamp: 0,
                value: SampleValue::Float(42.0),
            }],
        }],
        1,
    );
    let grid = QueryGrid::instant(60_000, LOOKBACK_MS, SUBQUERY_STEP_MS);
    for query in ["topk(1,g)", "bottomk(1,g)"] {
        let rows = eval_pushdown(&fixture, query, grid)
            .expect("registered rank labels")
            .vector()
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].labels["pod"], "pod-a");
        assert_eq!(rows[0].value, SampleValue::Float(42.0));
    }
}
