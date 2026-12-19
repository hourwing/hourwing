//! `query`: open-loop HTTP query load at a fixed rate, with latency percentiles per query.
//!
//! The queries file holds one JSON object per line:
//! `{"name": "by-instance", "path": "/api/v1/query", "params": {"query": "...", "time": "..."}}`.
//! Requests cycle through the lines in file order. Request `i` is scheduled at `t0 + i / qps`, and
//! its latency is measured from that scheduled time, so time spent waiting for a free connection
//! inside the client counts against the server (no coordinated omission).
//!
//! The first successful response of each query is canonicalized (Prometheus JSON, result entries
//! sorted by label set) and hashed, so two runs over the same data can prove identical answers.

use crate::args::Args;
use crate::http::{connect, parse_url, urlencode, Sender};
use crate::util::{self, r3};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct QuerySpec {
    name: String,
    path_and_query: String,
}

#[derive(Default)]
struct QueryStats {
    latencies_us: Vec<u32>,
    service_us: Vec<u32>,
    statuses: BTreeMap<String, u64>,
    response_bytes: u64,
    first: Option<Value>,
    errors: Vec<String>,
    reference: Option<Value>,
    checked: u64,
    max_rel_diff: f64,
}

fn parse_queries(text: &str) -> Result<Vec<QuerySpec>, String> {
    let mut out = Vec::new();
    for (line_no, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let v: Value =
            serde_json::from_str(line).map_err(|e| format!("queries line {}: {e}", line_no + 1))?;
        let field = |k: &str| {
            v[k].as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("queries line {}: missing string {k:?}", line_no + 1))
        };
        let name = field("name")?;
        let path = field("path")?;
        if !path.starts_with('/') {
            return Err(format!(
                "queries line {}: path must start with /",
                line_no + 1
            ));
        }
        let mut params = Vec::new();
        if let Some(map) = v["params"].as_object() {
            for (k, value) in map {
                let value = value.as_str().ok_or_else(|| {
                    format!("queries line {}: param {k:?} is not a string", line_no + 1)
                })?;
                params.push(format!("{}={}", urlencode(k), urlencode(value)));
            }
        }
        let path_and_query = if params.is_empty() {
            path
        } else {
            format!("{path}?{}", params.join("&"))
        };
        if out.iter().any(|q: &QuerySpec| q.name == name) {
            return Err(format!(
                "queries line {}: duplicate name {name:?}",
                line_no + 1
            ));
        }
        out.push(QuerySpec {
            name,
            path_and_query,
        });
    }
    if out.is_empty() {
        return Err("queries file has no queries".into());
    }
    Ok(out)
}

/// Result entries sorted by label set; the hash covers status, result type and every value.
fn canonical_result(body: &[u8]) -> Result<(Value, Value), String> {
    let v: Value = serde_json::from_slice(body).map_err(|e| format!("response JSON: {e}"))?;
    if v["status"] != "success" {
        return Err(format!("response status {}", v["status"]));
    }
    let data = &v["data"];
    let (kind, mut entries) = match data {
        Value::Array(items) => ("list".to_owned(), items.clone()),
        _ => (
            data["resultType"].as_str().unwrap_or("").to_owned(),
            match &data["result"] {
                _ if data["result"].is_null() => return Err("missing query result".into()),
                Value::Array(items) => items.clone(),
                other => vec![other.clone()],
            },
        ),
    };
    entries.sort_by_cached_key(|e| serde_json::to_string(&e["metric"]).unwrap_or_default());
    let canonical =
        serde_json::to_vec(&json!({"type": kind, "result": entries})).map_err(|e| e.to_string())?;
    Ok((
        json!({
            "result_type": kind,
            "entries": entries.len(),
            "sha256": util::hex(&Sha256::digest(&canonical)),
        }),
        json!({"resultType": kind, "result": entries}),
    ))
}

// VM parallel sums can differ in the last few bits. Only compare matrix values
// approximately. Labels, timestamps, point counts and all other fields stay exact.
fn matrix_diff(reference: &Value, actual: &Value) -> Result<f64, String> {
    let mut normalized = actual.clone();
    let rows = normalized["result"]
        .as_array_mut()
        .ok_or("missing results")?;
    let mut worst = 0.0_f64;
    for (i, row) in rows.iter_mut().enumerate() {
        let points = row["values"]
            .as_array_mut()
            .ok_or("missing matrix values")?;
        for (j, pair) in points.iter_mut().enumerate() {
            let expected = &reference["result"][i]["values"][j][1];
            let number = |x: &Value| {
                x.as_str()
                    .and_then(|v| v.parse::<f64>().ok())
                    .filter(|v| v.is_finite())
                    .ok_or("invalid matrix value")
            };
            let (a, b) = (number(expected)?, number(&pair[1])?);
            worst = worst.max((a - b).abs() / a.abs().max(b.abs()).max(1.0));
            pair[1] = expected.clone();
        }
    }
    if &normalized != reference || worst > 1e-12 {
        return Err(format!(
            "matrix results differ (max relative delta {worst})"
        ));
    }
    Ok(worst)
}

impl QueryStats {
    fn record_result(&mut self, body: &[u8], check: bool, vm_q3: bool) -> Result<(), String> {
        let (digest, data) = canonical_result(body)?;
        if check {
            if !matches!(data["resultType"].as_str(), Some("vector" | "matrix"))
                || data["result"].as_array().is_none_or(Vec::is_empty)
            {
                return Err("expected a non-empty vector or matrix".into());
            }
            if let Some(reference) = &self.reference {
                if self.first.as_ref() != Some(&digest) {
                    if !vm_q3 || data["resultType"] != "matrix" {
                        return Err("measured result changed".into());
                    }
                    self.max_rel_diff = self.max_rel_diff.max(matrix_diff(reference, &data)?);
                }
            } else {
                self.reference = Some(data);
            }
            self.checked += 1;
        }
        self.first.get_or_insert(digest);
        Ok(())
    }
}

async fn send(
    pool: &Mutex<Vec<Sender>>,
    authority: &str,
    path_and_query: &str,
    timeout: Duration,
) -> Result<(u16, Bytes), String> {
    let pooled = pool.lock().expect("connection pool").pop();
    let mut sender = match pooled {
        Some(s) if s.is_ready() => s,
        _ => connect(authority).await?,
    };
    let req = Request::builder()
        .method("GET")
        .uri(path_and_query)
        .header("host", authority)
        .body(Full::new(Bytes::new()))
        .map_err(|e| e.to_string())?;
    let exchange = async {
        let resp = sender.send_request(req).await.map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let body = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| format!("body: {e}"))?
            .to_bytes();
        Ok::<_, String>((status, body))
    };
    let out = tokio::time::timeout(timeout, exchange)
        .await
        .map_err(|_| "timeout".to_owned())??;
    pool.lock().expect("connection pool").push(sender);
    Ok(out)
}

fn summary(stats: &QueryStats, seconds: f64) -> Value {
    let mut lat = stats.latencies_us.clone();
    lat.sort_unstable();
    let mut svc = stats.service_us.clone();
    svc.sort_unstable();
    let ms = |v: &[u32], p: f64| r3(util::percentile(v, p) / 1000.0);
    json!({
        "requests": lat.len(),
        "rate_per_s": r3(lat.len() as f64 / seconds),
        "statuses": stats.statuses,
        "latency_ms": {
            "p50": ms(&lat, 0.50), "p90": ms(&lat, 0.90), "p99": ms(&lat, 0.99),
            "p999": ms(&lat, 0.999), "max": ms(&lat, 1.0),
        },
        "service_ms": {"p50": ms(&svc, 0.50), "p99": ms(&svc, 0.99)},
        "response_bytes_mean": if lat.is_empty() { 0 } else { stats.response_bytes / lat.len() as u64 },
        "first_result": stats.first,
        "results_checked": stats.checked,
        "max_rel_diff": stats.max_rel_diff,
        "reference": stats.reference,
        "errors": stats.errors,
    })
}

pub fn run(raw: &[String]) -> Result<(), String> {
    let a = Args::parse(raw, &[])?;
    let target = parse_url(&a.req_str("url")?)?;
    let queries_path = a.req_str("queries")?;
    let qps: f64 = a.get_or("qps", 40.0)?;
    let duration: f64 = a.get_or("duration", 60.0)?;
    let warmup: f64 = a.get_or("warmup", 5.0)?;
    let concurrency: usize = a.get_or("concurrency", 64)?;
    let timeout = Duration::from_secs_f64(a.get_or("timeout", 30.0)?);
    let threads: usize = a.get_or("threads", 2)?;
    let result_path = a.str("result");
    let mode = a.str("check-results");
    let check = mode.is_some();
    let vm = match mode.as_deref() {
        None | Some("exact") => false,
        Some("vm") => true,
        _ => return Err("--check-results expects exact or vm".into()),
    };
    a.finish()?;
    if !(qps > 0.0 && duration > 0.0 && warmup >= 0.0 && concurrency > 0) {
        return Err("--qps, --duration and --concurrency must be > 0, --warmup >= 0".into());
    }
    let text =
        std::fs::read_to_string(&queries_path).map_err(|e| format!("read {queries_path}: {e}"))?;
    let queries = Arc::new(parse_queries(&text)?);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let pool = Arc::new(Mutex::new(Vec::new()));
    let stats: Arc<Vec<Mutex<QueryStats>>> = Arc::new(
        queries
            .iter()
            .map(|_| Mutex::new(QueryStats::default()))
            .collect(),
    );
    let total = ((warmup + duration) * qps).ceil() as u64;
    let warm = (warmup * qps).ceil() as u64;
    let authority = Arc::new(target.authority.clone());
    let started_unix_ms = util::now_unix_ms();
    let (lag_max_us, wall) = rt.block_on(async {
        let limit = Arc::new(tokio::sync::Semaphore::new(concurrency));
        let t0 = Instant::now() + Duration::from_millis(50);
        let mut tasks = Vec::with_capacity(total as usize);
        let mut lag_max_us = 0u64;
        for i in 0..total {
            let scheduled = t0 + Duration::from_secs_f64(i as f64 / qps);
            tokio::time::sleep_until(scheduled.into()).await;
            lag_max_us = lag_max_us.max(scheduled.elapsed().as_micros() as u64);
            let q = (i % queries.len() as u64) as usize;
            let (queries, stats, pool, authority, limit) = (
                Arc::clone(&queries),
                Arc::clone(&stats),
                Arc::clone(&pool),
                Arc::clone(&authority),
                Arc::clone(&limit),
            );
            tasks.push(tokio::spawn(async move {
                let _permit = limit.acquire_owned().await.expect("semaphore");
                let sent = Instant::now();
                let reply = send(&pool, &authority, &queries[q].path_and_query, timeout).await;
                let done = Instant::now();
                if i < warm {
                    return;
                }
                let mut s = stats[q].lock().expect("stats");
                s.latencies_us
                    .push(done.duration_since(scheduled).as_micros() as u32);
                s.service_us
                    .push(done.duration_since(sent).as_micros() as u32);
                match reply {
                    Ok((status, body)) => {
                        *s.statuses.entry(status.to_string()).or_default() += 1;
                        s.response_bytes += body.len() as u64;
                        if status == 200 && (check || s.first.is_none()) {
                            let name = queries[q].name.as_str();
                            let vm_q3 =
                                vm && matches!(name, "Q3" | "Q3_m0" | "Q3_m1" | "Q3_m2" | "Q3_m3");
                            if let Err(e) = s.record_result(&body, check, vm_q3) {
                                if s.errors.len() < 5 {
                                    s.errors.push(e);
                                }
                            }
                        } else if status != 200 && s.errors.len() < 5 {
                            s.errors
                                .push(String::from_utf8_lossy(&body[..body.len().min(300)]).into());
                        }
                    }
                    Err(e) => {
                        *s.statuses.entry("error".into()).or_default() += 1;
                        if s.errors.len() < 5 {
                            s.errors.push(e);
                        }
                    }
                }
            }));
        }
        for task in tasks {
            task.await.map_err(|e| format!("query task: {e}"))?;
        }
        Ok::<_, String>((lag_max_us, t0.elapsed().as_secs_f64()))
    })?;

    let measured = (wall - warmup).max(1e-9);
    let mut all = QueryStats::default();
    let mut per_query = serde_json::Map::new();
    for (q, cell) in queries.iter().zip(stats.iter()) {
        let s = cell.lock().expect("stats");
        all.latencies_us.extend_from_slice(&s.latencies_us);
        all.service_us.extend_from_slice(&s.service_us);
        all.response_bytes += s.response_bytes;
        for (k, v) in &s.statuses {
            *all.statuses.entry(k.clone()).or_default() += v;
        }
        all.checked += s.checked;
        if check
            && (s.checked == 0 || s.checked != s.latencies_us.len() as u64 || !s.errors.is_empty())
        {
            all.errors.push(format!(
                "{} checked {}/{}: {:?}",
                q.name,
                s.checked,
                s.latencies_us.len(),
                s.errors
            ));
        }
        per_query.insert(q.name.clone(), summary(&s, measured));
    }
    let (user, sys, maxrss) = util::rusage();
    let (rev, dirty) = util::git_info();
    let mut overall = summary(&all, measured);
    overall["first_result"] = Value::Null;
    let out = json!({
        "tool": "hourwing-loadgen query",
        "git_rev": rev,
        "git_dirty": dirty,
        "url": format!("http://{}", target.authority),
        "queries_file": queries_path,
        "started_unix_ms": started_unix_ms,
        "qps_target": qps,
        "check_results": mode,
        "warmup_s": warmup,
        "duration_s": duration,
        "concurrency": concurrency,
        "wall_s": r3(wall),
        "max_schedule_lag_ms": r3(lag_max_us as f64 / 1000.0),
        "overall": overall,
        "queries": per_query,
        "client": {"user_s": r3(user), "sys_s": r3(sys), "max_rss_bytes": maxrss},
    });
    util::write_json_line(result_path.as_deref(), &out)?;
    if check && (!all.errors.is_empty() || all.checked != total - warm) {
        return Err(format!(
            "incomplete or inconsistent measured results: {:?}",
            all.errors
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_query_lines_and_encodes_params() {
        let q = parse_queries(
            "# comment\n{\"name\":\"a\",\"path\":\"/api/v1/query\",\"params\":{\"query\":\"up{x=\\\"1\\\"}\"}}\n\n",
        )
        .unwrap();
        assert_eq!(q.len(), 1);
        assert_eq!(
            q[0].path_and_query,
            "/api/v1/query?query=up%7Bx%3D%221%22%7D"
        );
        assert!(parse_queries("{\"name\":\"a\",\"path\":\"x\"}").is_err());
        assert!(parse_queries("").is_err());
    }

    #[test]
    fn canonical_hash_ignores_result_order() {
        let a = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"a":"1"},"value":[1,"2"]},{"metric":{"a":"2"},"value":[1,"3"]}]}}"#;
        let b = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"a":"2"},"value":[1,"3"]},{"metric":{"a":"1"},"value":[1,"2"]}]}}"#;
        let c = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"a":"2"},"value":[1,"4"]},{"metric":{"a":"1"},"value":[1,"2"]}]}}"#;
        let (a, b, c) = (
            canonical_result(a).unwrap().0,
            canonical_result(b).unwrap().0,
            canonical_result(c).unwrap().0,
        );
        assert_eq!(a, b);
        assert_eq!(a["entries"], 2);
        assert_ne!(a["sha256"], c["sha256"]);
    }

    #[test]
    fn checks_later_results_and_limits_vm_roundoff_to_values() {
        let result = |ts: i64, value: &str| {
            serde_json::to_vec(&json!({
                "status": "success", "data": {"resultType":"matrix", "result":[
                    {"metric":{"instance":"x"}, "values":[[ts, value]]}
                ]}
            }))
            .unwrap()
        };
        let mut stats = QueryStats::default();
        stats.record_result(&result(1, "20"), true, false).unwrap();
        assert!(stats
            .record_result(&result(1, "20.000000000000004"), true, false)
            .is_err());
        stats
            .record_result(&result(1, "20.000000000000004"), true, true)
            .unwrap();
        assert!(stats.max_rel_diff > 0.0 && stats.max_rel_diff < 1e-12);
        for bad in [
            result(1, "21"),
            result(2, "20"),
            result(1, "NaN"),
            b"{}".to_vec(),
        ] {
            assert!(stats.record_result(&bad, true, true).is_err());
        }
        assert_eq!(stats.checked, 2);
    }
}
