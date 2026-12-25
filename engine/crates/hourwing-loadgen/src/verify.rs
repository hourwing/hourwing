//! `verify`: export a few random series from a system after ingest and compare them with the
//! samples the generator produced (full label set, timestamps and values).
//!
//! Uses `GET /api/v1/export?match[]=<exact selector>&start=<start>&end=<end>` (VictoriaMetrics JSON
//! lines: `{"metric":{...},"values":[...],"timestamps":[...]}`), which Hourwing also serves.

use crate::args::Args;
use crate::dataset::workload_from_manifest;
use crate::http::{request, urlencode};
use crate::util;
use crate::workload::{splitmix64, SeriesKey, Workload};
use std::collections::BTreeMap;

/// Picks `n` distinct series: the first and last series of the data set plus random ones.
pub fn pick_series(w: &Workload, n: usize, seed: u64) -> Vec<SeriesKey> {
    let s = &w.shape;
    let first_cycle = w.churn_cycles().start;
    let cycles = w.cycles();
    let mut out = vec![
        SeriesKey {
            target: 0,
            metric: 0,
            series: 0,
            cycle: first_cycle,
        },
        SeriesKey {
            target: s.targets - 1,
            metric: s.metrics() - 1,
            series: s.series_per_metric - 1,
            cycle: w.cycle(s.series_per_metric - 1, w.rounds - 1),
        },
    ];
    let mut h = splitmix64(seed ^ 0x5EED);
    let mut next = |m: u32| {
        h = splitmix64(h);
        ((u128::from(h) * u128::from(m)) >> 64) as u32
    };
    let mut guard = 0;
    while out.len() < n && guard < n * 100 {
        guard += 1;
        let series = next(s.series_per_metric);
        let key = SeriesKey {
            target: next(s.targets),
            metric: next(s.metrics()),
            series,
            cycle: if series < w.churning_per_metric() {
                first_cycle + next(cycles)
            } else {
                0
            },
        };
        if !out.contains(&key) && w.rounds_of(key).1 > w.rounds_of(key).0 {
            out.push(key);
        }
    }
    out.dedup();
    out.truncate(n.max(1));
    out
}

pub fn selector(labels: &[(String, String)]) -> String {
    let parts: Vec<String> = labels
        .iter()
        .map(|(k, v)| format!("{k}=\"{}\"", v.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect();
    format!("{{{}}}", parts.join(","))
}

pub type LabelSet = Vec<(String, String)>;
pub type Exported = BTreeMap<LabelSet, Vec<(i64, f64)>>;

/// Parses export JSON lines into label set -> (timestamps, values), merging split lines.
pub fn parse_export(body: &str) -> Result<Exported, String> {
    let mut out = Exported::new();
    for line in body.lines().filter(|l| !l.trim().is_empty()) {
        let v: serde_json::Value =
            serde_json::from_str(line).map_err(|e| format!("bad export line: {e}: {line:.200}"))?;
        let metric = v["metric"]
            .as_object()
            .ok_or("export line without metric")?;
        let mut labels: Vec<(String, String)> = metric
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
            .collect();
        labels.sort();
        let ts = v["timestamps"]
            .as_array()
            .ok_or("export line without timestamps")?;
        let vals = v["values"].as_array().ok_or("export line without values")?;
        if ts.len() != vals.len() {
            return Err("timestamps and values differ in length".into());
        }
        let e = out.entry(labels).or_default();
        for (t, x) in ts.iter().zip(vals) {
            let t = t.as_i64().ok_or("non-integer timestamp")?;
            let x = match x {
                serde_json::Value::Number(n) => n.as_f64().ok_or("bad value")?,
                serde_json::Value::String(s) => {
                    s.parse::<f64>().map_err(|_| format!("bad value {s:?}"))?
                }
                _ => return Err("bad value type".into()),
            };
            e.push((t, x));
        }
    }
    for v in out.values_mut() {
        v.sort_by_key(|p| p.0);
    }
    Ok(out)
}

fn export_time_query(w: &Workload, manifest: &serde_json::Value) -> String {
    if manifest.get("round_offset").is_some() {
        // Neighboring windows may already have samples under the same labels.
        let start_s = w.start_ms as f64 / 1000.0;
        let end_s = w.end_ms() as f64 / 1000.0;
        format!("start={start_s:.3}&end={end_s:.3}")
    } else {
        let end_s = w.end_ms().saturating_add(w.scrape_interval_ms) as f64 / 1000.0;
        format!("start=0&end={end_s:.3}")
    }
}

pub fn run(raw: &[String]) -> Result<(), String> {
    let a = Args::parse(raw, &[])?;
    let base = a.req_str("url")?.trim_end_matches('/').to_string();
    let dir = a.req_str("dir")?;
    let n: usize = a.get_or("series", 20)?;
    let seed: u64 = a.get_or("seed", util::now_unix_ms() as u64)?;
    let result_path = a.str("result");
    a.finish()?;
    let manifest: serde_json::Value = serde_json::from_slice(
        &std::fs::read(format!("{dir}/manifest.json"))
            .map_err(|e| format!("{dir}/manifest.json: {e}"))?,
    )
    .map_err(|e| e.to_string())?;
    let w = workload_from_manifest(&manifest)?;
    let keys = pick_series(&w, n, seed);
    let time_query = export_time_query(&w, &manifest);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let mut checks = Vec::new();
    let mut ok_all = true;
    for key in &keys {
        let labels = w.labels(*key);
        let sel = selector(&labels);
        let url = format!(
            "{base}/api/v1/export?match[]={}&{time_query}",
            urlencode(&sel)
        );
        let expected = w.expected_samples(*key);
        let (status, body) = rt.block_on(request("GET", &url))?;
        let mut problem: Option<String> = None;
        let mut got_n = 0usize;
        if status != 200 {
            problem = Some(format!(
                "HTTP {status}: {}",
                String::from_utf8_lossy(&body[..body.len().min(300)])
            ));
        } else {
            match parse_export(&String::from_utf8_lossy(&body)) {
                Err(e) => problem = Some(e),
                Ok(series) => {
                    let mut want_labels = labels.clone();
                    want_labels.sort();
                    if series.len() != 1 {
                        problem = Some(format!("expected exactly 1 series, got {}", series.len()));
                    } else if let Some(got) = series.get(&want_labels) {
                        got_n = got.len();
                        if got.len() != expected.len() {
                            problem = Some(format!(
                                "expected {} samples, got {}",
                                expected.len(),
                                got.len()
                            ));
                        } else if let Some((j, (g, e))) = got
                            .iter()
                            .zip(&expected)
                            .enumerate()
                            .find(|(_, (g, e))| g.0 != e.0 || g.1.to_bits() != e.1.to_bits())
                        {
                            problem = Some(format!(
                                "sample {j}: got ({}, {}), expected ({}, {})",
                                g.0, g.1, e.0, e.1
                            ));
                        }
                    } else {
                        problem =
                            Some(format!("label set differs: got {:?}", series.keys().next()));
                    }
                }
            }
        }
        if problem.is_some() {
            ok_all = false;
            eprintln!("verify: FAIL {sel}: {}", problem.as_deref().unwrap_or(""));
        }
        checks.push(serde_json::json!({
            "selector": sel,
            "expected_samples": expected.len(),
            "got_samples": got_n,
            "first_ts": expected.first().map(|x| x.0),
            "last_ts": expected.last().map(|x| x.0),
            "ok": problem.is_none(),
            "problem": problem,
        }));
    }
    let result = serde_json::json!({
        "kind": "verify",
        "url": base,
        "dir": dir,
        "seed": seed,
        "series_checked": keys.len(),
        "series_ok": checks.iter().filter(|c| c["ok"] == true).count(),
        "ok": ok_all,
        "checks": checks,
    });
    util::write_json_line(result_path.as_deref(), &result)?;
    if ok_all {
        eprintln!(
            "verify: {} series ok for rounds [{}..{})",
            keys.len(),
            w.round_offset,
            w.round_offset + w.rounds
        );
        Ok(())
    } else {
        Err("verification failed".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workload::{Churn, Shape};

    fn wl() -> Workload {
        Workload {
            shape: Shape {
                targets: 4,
                gauges: 3,
                counters: 2,
                series_per_metric: 6,
            },
            round_offset: 0,
            rounds: 9,
            start_ms: 1_700_000_000_000,
            scrape_interval_ms: crate::workload::SCRAPE_INTERVAL_MS,
            seed: 3,
            batch: 11,
            churn: None,
        }
    }

    #[test]
    fn export_bounds_distinguish_legacy_from_explicit_round_zero() {
        let w = wl();
        assert_eq!(
            export_time_query(&w, &serde_json::json!({})),
            "start=0&end=1700000146.250"
        );
        assert_eq!(
            export_time_query(&w, &serde_json::json!({"round_offset": 0})),
            "start=1700000000.000&end=1700000131.250"
        );
    }

    #[test]
    fn picks_distinct_existing_series() {
        let mut w = wl();
        let k = pick_series(&w, 10, 1);
        assert_eq!(k.len(), 10);
        assert_eq!(
            k[0],
            SeriesKey {
                target: 0,
                metric: 0,
                series: 0,
                cycle: 0
            }
        );
        assert_eq!(
            k[1],
            SeriesKey {
                target: 3,
                metric: 4,
                series: 5,
                cycle: 0
            }
        );
        let mut d = k.clone();
        d.sort();
        d.dedup();
        assert_eq!(d.len(), 10);
        w.churn = Some(Churn {
            every: 2,
            fraction: 0.5,
        });
        for key in pick_series(&w, 30, 2) {
            let (a, b) = w.rounds_of(key);
            assert!(b > a, "{key:?} exists");
        }
    }

    #[test]
    fn parses_vm_export_lines_and_matches_expected() {
        let w = wl();
        let key = SeriesKey {
            target: 1,
            metric: 3,
            series: 2,
            cycle: 0,
        };
        let exp = w.expected_samples(key);
        let metric: serde_json::Map<String, serde_json::Value> = w
            .labels(key)
            .into_iter()
            .map(|(k, v)| (k, serde_json::Value::String(v)))
            .collect();
        // VM may split one series over several lines; values are JSON numbers.
        let (a, b) = exp.split_at(4);
        let line = |part: &[(i64, f64)]| {
            serde_json::json!({
                "metric": metric,
                "values": part.iter().map(|p| p.1).collect::<Vec<_>>(),
                "timestamps": part.iter().map(|p| p.0).collect::<Vec<_>>(),
            })
            .to_string()
        };
        let body = format!("{}\n{}\n", line(b), line(a));
        let got = parse_export(&body).unwrap();
        assert_eq!(got.len(), 1);
        let v = got.values().next().unwrap();
        assert_eq!(v, &exp);
    }

    #[test]
    fn selector_quotes_values() {
        let s = selector(&[("a".into(), "x\"y".into()), ("b".into(), "1".into())]);
        assert_eq!(s, r#"{a="x\"y",b="1"}"#);
    }
}
