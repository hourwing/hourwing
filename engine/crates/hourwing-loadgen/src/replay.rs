//! `replay`: send a generated data set to remote-write endpoints at max rate or paced.
//!
//! - Each worker reuses one HTTP/1.1 keep-alive connection per URL. With `--alternate-url`, odd
//!   shards go to the alternate URL and even shards go to `--url`, using the same scheduler.
//! - Bodies are zero-copy slices of the memory-mapped `payloads.bin`. The file is optionally
//!   preloaded into the page cache, and a read-ahead thread touches the pages ahead of the send
//!   cursor. Before each send the body's pages are checked with `mincore`; the result reports
//!   how many requests had non-resident pages at send time (should be 0: disk never throttles).
//! - Retries like Prometheus: 5xx, 429, connection errors and timeouts are retried with
//!   exponential backoff (30 ms .. 5 s); other 4xx are dropped and counted. A sample is counted
//!   as acknowledged only on a 2xx response.
//! - Per-series order (default, `--order series`): request `i` is not sent before request
//!   `i - requests_per_round` (the same series one scrape earlier; every round has the same
//!   layout) has finished. Prometheus guarantees the same by sharding remote write by series, so
//!   a slow request can never let a later sample of a series overtake an earlier one. Without
//!   this (`--order none`) a stalled request lets the other workers run a full round ahead, and
//!   the receiver sees the same new series concurrently in two requests and out of order.
//! - `--order shards`: the same per-series guarantee, Prometheus style: request `i` belongs to
//!   shard `i mod requests_per_round`; a worker claims any idle shard whose previous request has
//!   finished, so no worker sleeps while ready work exists (with `series`, a worker that drew a
//!   blocked index waits even if other requests are ready).

use crate::args::Args;
use crate::dataset::{nonresident_pages, page_size, Dataset, Entry, MapSlice};
use crate::http::{connect, parse_url, Sender, Target};
use crate::util::{self, r3};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MIN_BACKOFF: Duration = Duration::from_millis(30);
const MAX_BACKOFF: Duration = Duration::from_secs(5);
const MAX_LOGGED_ERRORS: usize = 20;

#[derive(Clone, Copy, Default)]
struct Counts {
    acked_samples: u64,
    requests_ok: u64,
    err_attempts: u64,
}

#[derive(Default)]
struct Outcomes {
    counts: Counts,
    status_counts: BTreeMap<String, u64>,
}

#[derive(Default)]
struct InFlight {
    current: AtomicU64,
    peak: AtomicU64,
}

impl InFlight {
    fn start(&self) -> ActiveAttempt<'_> {
        let current = self.current.fetch_add(1, Relaxed) + 1;
        if current > self.peak.load(Relaxed) {
            self.peak.fetch_max(current, Relaxed);
        }
        ActiveAttempt(&self.current)
    }
}

/// A timeout can drop the HTTP future while it is awaiting the response body.
struct ActiveAttempt<'a>(&'a AtomicU64);

impl Drop for ActiveAttempt<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

struct Shared {
    ds: Dataset,
    target: Target,
    /// Alternate target and the full corpus's requests per round, independent of order mode.
    alternate: Option<(Target, u64)>,
    /// Multi-route targets (`--urls`) routed deterministically by `(i % per_round) % urls.len()`.
    route_urls: Option<(Vec<(String, Target)>, u64)>,
    route_acks: Vec<(AtomicU64, AtomicU64)>,
    begin: u64,
    end: u64,
    /// Next unclaimed request in unsharded modes, highest claimed request for sharded read-ahead.
    next: AtomicU64,
    /// prefix[i - begin] = samples in requests [begin, i).
    prefix: Vec<u64>,
    rate: Option<f64>,
    deadline: Option<Duration>,
    timeout: Duration,
    max_retries: u32,
    t0: Instant,
    stop: AtomicBool,
    done: AtomicBool,
    retries: AtomicU64,
    dropped: AtomicU64,
    failed: AtomicU64,
    nonresident_reqs: AtomicU64,
    nonresident_pages: AtomicU64,
    readahead_behind: AtomicU64,
    in_flight: InFlight,
    first_send_ns: AtomicU64,
    last_ack_ns: AtomicU64,
    max_pacing_lag_us: AtomicU64,
    /// 0 = no ordering, else requests per round (request i waits for i - order_lag).
    order_lag: u64,
    /// `--order shards`: per-shard cursors (shard = i mod order_lag), each claimed by at most
    /// one worker at a time; a worker only takes a shard whose previous request finished, so it
    /// never waits while other ready work exists (Prometheus-style remote-write sharding).
    shard_next: Vec<AtomicU64>,
    shard_busy: Vec<AtomicBool>,
    shard_scan: AtomicU64,
    /// finished[i - begin]: request i got a final outcome (acked, dropped or given up).
    finished: Vec<AtomicBool>,
    order_waits: AtomicU64,
    order_wait_ns: AtomicU64,
    outcomes: Mutex<Outcomes>,
    errors: Mutex<Vec<String>>,
}

impl Shared {
    fn ns(&self) -> u64 {
        self.t0.elapsed().as_nanos() as u64
    }

    fn note_outcome(&self, status: String, samples: Option<u32>) {
        let mut outcomes = self.outcomes.lock().unwrap();
        *outcomes.status_counts.entry(status).or_default() += 1;
        if let Some(samples) = samples {
            outcomes.counts.acked_samples += u64::from(samples);
            outcomes.counts.requests_ok += 1;
        } else {
            outcomes.counts.err_attempts += 1;
        }
    }

    fn log_error(&self, i: u64, msg: &str) {
        let mut e = self.errors.lock().unwrap();
        if e.len() < MAX_LOGGED_ERRORS {
            let line = format!(
                "t={:.3}s request={i}: {msg}",
                self.t0.elapsed().as_secs_f64()
            );
            eprintln!("replay: error: {line}");
            e.push(line);
        }
    }
}

enum Outcome {
    Status(u16, String),
    Transport(String),
}

async fn send_once(
    sender: &mut Option<Sender>,
    t: &Target,
    body: Bytes,
    timeout: Duration,
    in_flight: &InFlight,
) -> Outcome {
    let s2 = &mut *sender;
    let fut = async move {
        if s2.as_ref().is_none_or(|s| s.is_closed()) {
            *s2 = Some(connect(&t.authority).await?);
        }
        let s = s2.as_mut().expect("connected");
        s.ready()
            .await
            .map_err(|e| format!("connection not ready: {e}"))?;
        let req = Request::builder()
            .method("POST")
            .uri(&t.path)
            .header("host", &t.authority)
            .header("content-encoding", "snappy")
            .header("content-type", "application/x-protobuf")
            .header("x-prometheus-remote-write-version", "0.1.0")
            .header(
                "user-agent",
                concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION")),
            )
            .body(Full::new(body))
            .map_err(|e| e.to_string())?;
        let (status, b) = {
            let _attempt = in_flight.start();
            let resp = s
                .send_request(req)
                .await
                .map_err(|e| format!("send: {e}"))?;
            let status = resp.status().as_u16();
            let body = resp
                .into_body()
                .collect()
                .await
                .map_err(|e| format!("response body: {e}"))?
                .to_bytes();
            (status, body)
        };
        let msg = if (200..300).contains(&status) {
            String::new()
        } else {
            String::from_utf8_lossy(&b[..b.len().min(256)])
                .trim()
                .to_string()
        };
        Ok::<_, String>((status, msg))
    };
    let r = tokio::time::timeout(timeout, fut).await;
    match r {
        Ok(Ok((status, msg))) => Outcome::Status(status, msg),
        Ok(Err(e)) => {
            *sender = None;
            Outcome::Transport(e)
        }
        Err(_) => {
            *sender = None;
            Outcome::Transport(format!("timeout after {timeout:?}"))
        }
    }
}

fn try_claim_shard(
    cursor: &AtomicU64,
    busy: &AtomicBool,
    end: u64,
    front: &AtomicU64,
) -> Option<u64> {
    busy.compare_exchange(false, true, AcqRel, Relaxed).ok()?;
    // Re-read under the claim: the previous request finished before the shard was released.
    let i = cursor.load(Acquire);
    if i >= end {
        busy.store(false, Release);
        return None;
    }
    front.fetch_max(i, Relaxed);
    Some(i)
}

/// Claims the next request of some idle shard whose previous request has finished. Returns
/// (request index, shard) or None when every shard is exhausted.
async fn claim_shard(sh: &Shared) -> Option<(u64, usize)> {
    let n = sh.shard_next.len();
    let mut nap = Duration::from_micros(20);
    loop {
        let mut any_left = false;
        let start = sh.shard_scan.fetch_add(1, Relaxed) as usize;
        for k in 0..n {
            let s = (start + k) % n;
            let i = sh.shard_next[s].load(Acquire);
            if i >= sh.end {
                continue;
            }
            any_left = true;
            if let Some(i) = try_claim_shard(&sh.shard_next[s], &sh.shard_busy[s], sh.end, &sh.next)
            {
                return Some((i, s));
            }
        }
        if !any_left || sh.stop.load(Relaxed) {
            return None;
        }
        tokio::time::sleep(nap).await;
        nap = (nap * 2).min(Duration::from_micros(500));
    }
}

async fn worker(sh: Arc<Shared>) -> Vec<u32> {
    let mut lat_us = Vec::new();
    let mut base_sender = None;
    let mut alternate_sender = None;
    let mut route_senders: HashMap<String, Option<Sender>> = HashMap::new();
    let t0 = tokio::time::Instant::from_std(sh.t0);
    let sharded = !sh.shard_next.is_empty();
    loop {
        if sh.stop.load(Relaxed) {
            break;
        }
        let (i, shard) = if sharded {
            match claim_shard(&sh).await {
                Some((i, s)) => (i, Some(s)),
                None => break,
            }
        } else {
            let i = sh.next.fetch_add(1, SeqCst);
            if i >= sh.end {
                break;
            }
            (i, None)
        };
        if let Some(rate) = sh.rate {
            let due =
                t0 + Duration::from_secs_f64(sh.prefix[(i - sh.begin) as usize] as f64 / rate);
            let now = tokio::time::Instant::now();
            if due > now {
                tokio::time::sleep_until(due).await;
            } else {
                sh.max_pacing_lag_us
                    .fetch_max((now - due).as_micros() as u64, Relaxed);
            }
        }
        if !sharded && sh.order_lag > 0 && i >= sh.begin + sh.order_lag {
            let dep = &sh.finished[(i - sh.order_lag - sh.begin) as usize];
            if !dep.load(Acquire) {
                let w0 = Instant::now();
                let mut nap = Duration::from_micros(50);
                while !dep.load(Acquire) && !sh.stop.load(Relaxed) {
                    tokio::time::sleep(nap).await;
                    nap = (nap * 2).min(Duration::from_millis(2));
                }
                sh.order_waits.fetch_add(1, Relaxed);
                sh.order_wait_ns
                    .fetch_add(w0.elapsed().as_nanos() as u64, Relaxed);
            }
        }
        if let Some(d) = sh.deadline {
            if sh.t0.elapsed() >= d {
                sh.stop.store(true, Relaxed);
                break;
            }
        }
        if sh.stop.load(Relaxed) {
            break;
        }
        let e = sh.ds.entries[i as usize];
        let nr = nonresident_pages(&sh.ds.map, e.off as usize, e.len as usize);
        if nr > 0 {
            sh.nonresident_reqs.fetch_add(1, Relaxed);
            sh.nonresident_pages.fetch_add(nr as u64, Relaxed);
        }
        let body = Bytes::from_owner(MapSlice {
            map: sh.ds.map.clone(),
            off: e.off as usize,
            len: e.len as usize,
        });
        let (target, sender, route_idx) = if let Some((ref urls, per_round)) = sh.route_urls {
            let idx = ((i % per_round) as usize) % urls.len();
            let target = &urls[idx].1;
            let sender = route_senders
                .entry(target.authority.clone())
                .or_insert(None);
            (target, sender, Some(idx))
        } else {
            match &sh.alternate {
                Some((target, per_round)) if (i % *per_round) % 2 == 1 => {
                    (target, &mut alternate_sender, None)
                }
                _ => (&sh.target, &mut base_sender, None),
            }
        };
        let mut backoff = MIN_BACKOFF;
        let mut attempt = 0u32;
        loop {
            let start = Instant::now();
            sh.first_send_ns.fetch_min(sh.ns(), Relaxed);
            let outcome = send_once(sender, target, body.clone(), sh.timeout, &sh.in_flight).await;
            let retry = match outcome {
                Outcome::Status(st, _) if (200..300).contains(&st) => {
                    lat_us.push(start.elapsed().as_micros().min(u128::from(u32::MAX)) as u32);
                    sh.last_ack_ns.fetch_max(sh.ns(), Relaxed);
                    sh.note_outcome(st.to_string(), Some(e.samples));
                    if let Some(idx) = route_idx {
                        sh.route_acks[idx].0.fetch_add(1, Relaxed);
                        sh.route_acks[idx]
                            .1
                            .fetch_add(u64::from(e.samples), Relaxed);
                    }
                    break;
                }
                Outcome::Status(st, msg) => {
                    sh.note_outcome(st.to_string(), None);
                    sh.log_error(i, &format!("HTTP {st}: {msg}"));
                    st == 429 || st >= 500
                }
                Outcome::Transport(msg) => {
                    sh.note_outcome("transport_error".into(), None);
                    sh.log_error(i, &msg);
                    true
                }
            };
            if !retry {
                sh.dropped.fetch_add(1, Relaxed);
                break;
            }
            if attempt >= sh.max_retries {
                sh.failed.fetch_add(1, Relaxed);
                sh.log_error(i, &format!("giving up after {} attempts", attempt + 1));
                break;
            }
            attempt += 1;
            sh.retries.fetch_add(1, Relaxed);
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
        sh.finished[(i - sh.begin) as usize].store(true, Release);
        if let Some(s) = shard {
            sh.shard_next[s].store(i + sh.order_lag, Release);
            sh.shard_busy[s].store(false, Release);
        }
    }
    lat_us
}

struct ReadAhead {
    next_page: usize,
    end: usize,
    window: usize,
    page_size: usize,
}

impl ReadAhead {
    fn new(entries: &[Entry], window: usize) -> Self {
        let page_size = page_size();
        Self {
            next_page: entries
                .first()
                .map_or(0, |e| e.off as usize / page_size * page_size),
            end: entries
                .last()
                .map_or(0, |e| e.off as usize + e.len as usize),
            window,
            page_size,
        }
    }

    fn touch_window(&mut self, map: &[u8], entry: Entry) -> usize {
        let target = (entry.off as usize + entry.len as usize)
            .saturating_add(self.window)
            .min(self.end);
        let start = self.next_page;
        while self.next_page < target {
            // SAFETY: the reference is in the live mapping. A volatile read touches this page.
            unsafe { std::ptr::read_volatile(&map[self.next_page]) };
            self.next_page += self.page_size;
        }
        (self.next_page - start) / self.page_size
    }
}

/// Continues from the last page actually touched during setup or replay.
fn readahead(sh: &Shared, mut ahead: ReadAhead) {
    if sh.begin == sh.end {
        return;
    }
    while !sh.done.load(Acquire) {
        let front = sh.next.load(Relaxed).min(sh.end - 1);
        let entry = sh.ds.entries[front as usize];
        let front_page = entry.off as usize / ahead.page_size * ahead.page_size;
        if ahead.next_page < front_page {
            sh.readahead_behind.fetch_add(1, Relaxed);
            // Shards can still need pages behind the furthest active request.
            if sh.shard_next.is_empty() {
                ahead.next_page = front_page;
            }
        }
        if ahead.touch_window(&sh.ds.map, entry) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn progress(sh: &Shared, mut file: Option<File>, interval: Duration) {
    let mut last_t = 0.0f64;
    let mut last_acked = 0u64;
    let mut next_request = sh.begin;
    if let Some(f) = file.as_mut() {
        let _ = writeln!(
            f,
            "elapsed_s,acked_samples,interval_samples_per_s,requests_ok,err_attempts,next_request"
        );
    }
    loop {
        let step = Duration::from_millis(50);
        let mut waited = Duration::ZERO;
        while waited < interval && !sh.done.load(Acquire) {
            std::thread::sleep(step);
            waited += step;
        }
        // A non-final sample can race with completion, so only exit if done was
        // observed before collecting that sample.
        let done = sh.done.load(Acquire);
        while next_request < sh.end && sh.finished[(next_request - sh.begin) as usize].load(Acquire)
        {
            next_request += 1;
        }
        let Counts {
            acked_samples: acked,
            requests_ok,
            err_attempts,
        } = sh.outcomes.lock().unwrap().counts;
        let t = sh.t0.elapsed().as_secs_f64();
        let rate = (acked - last_acked) as f64 / (t - last_t).max(1e-9);
        let line = format!("{t:.3},{acked},{rate:.0},{requests_ok},{err_attempts},{next_request}");
        if let Some(f) = file.as_mut() {
            let _ = writeln!(f, "{line}");
        }
        if !done || t - last_t > 0.5 {
            eprintln!(
                "replay: t={t:.1}s acked={acked} ({:.1}%) last_interval={rate:.0} samples/s ok={} err_attempts={}",
                100.0 * acked as f64 / (*sh.prefix.last().unwrap_or(&1)).max(1) as f64,
                requests_ok,
                err_attempts
            );
        }
        last_t = t;
        last_acked = acked;
        if done {
            break;
        }
    }
}

pub fn run(raw: &[String]) -> Result<(), String> {
    let a = Args::parse(raw, &[])?;
    let urls_raw = a.str("urls");
    let url = match (a.str("url"), urls_raw.as_deref()) {
        (Some(u), _) => u.to_string(),
        (None, Some(list)) => list
            .split(',')
            .map(str::trim)
            .find(|s| !s.is_empty())
            .ok_or("--urls must contain at least one URL")?
            .to_string(),
        (None, None) => return Err("--url or --urls is required".into()),
    };
    let alternate_url = a.str("alternate-url");
    if alternate_url.is_some() && urls_raw.is_some() {
        return Err("--urls and --alternate-url are mutually exclusive".into());
    }
    let dir = a.req_str("dir")?;
    let concurrency: usize = a.get_or("concurrency", 32)?;
    let rate: Option<f64> = a.get("rate")?;
    let deadline: Option<f64> = a.get("duration")?;
    let result_path = a.str("result");
    let progress_path = a.str("progress");
    let threads: usize = a.get_or("threads", 4usize)?.max(1);
    let preload_mode = a.get_or("preload", "auto".to_string())?;
    let timeout: f64 = a.get_or("timeout", 30.0)?;
    let max_retries: u32 = a.get_or("max-retries", 50)?;
    let begin: u64 = a.get_or("first-request", 0)?;
    let limit: Option<u64> = a.get("requests")?;
    let readahead_mib: usize = a.get_or("readahead-mib", 256)?;
    let readahead_bytes = readahead_mib
        .checked_mul(1 << 20)
        .ok_or("--readahead-mib is too large")?;
    let progress_secs: f64 = a.get_or("progress-interval", 5.0)?;
    let order = a.get_or("order", "series".to_string())?;
    a.finish()?;
    if concurrency == 0 {
        return Err("--concurrency must be > 0".into());
    }
    if rate.is_some_and(|r| r <= 0.0) {
        return Err("--rate must be > 0".into());
    }
    let target = parse_url(&url)?;
    let alternate_target = alternate_url
        .as_deref()
        .map(|url| parse_url(url).map_err(|e| format!("--alternate-url: {e}")))
        .transpose()?;
    let parsed_urls = urls_raw
        .as_deref()
        .map(|list| {
            let items: Vec<String> = list
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect();
            if items.is_empty() {
                return Err("--urls must contain at least one URL".to_string());
            }
            items
                .into_iter()
                .map(|u| {
                    let t = parse_url(&u).map_err(|e| format!("--urls: {e}"))?;
                    Ok((u, t))
                })
                .collect::<Result<Vec<_>, String>>()
        })
        .transpose()?;
    let ds = Dataset::open(&dir)?;
    let n = ds.entries.len() as u64;
    if begin > n {
        return Err(format!("--first-request {begin} > {n} requests"));
    }
    let requests_per_round = ds.manifest["requests_per_round"].as_u64();
    let validate_per_round = || -> Result<u64, String> {
        let per_round = requests_per_round
            .filter(|&size| size > 0)
            .ok_or("manifest: requests_per_round must be a positive integer")?;
        let rounds = ds.manifest.get("rounds");
        if !n.is_multiple_of(per_round) || rounds.is_some_and(|r| r.as_u64() != Some(n / per_round))
        {
            return Err(format!(
                "manifest: requests_per_round={per_round} and rounds={} do not match {n} requests",
                ds.manifest["rounds"]
            ));
        }
        Ok(per_round)
    };
    let alternate = if let Some(target) = alternate_target {
        Some((target, validate_per_round()?))
    } else {
        None
    };
    let route_urls = if let Some(urls) = parsed_urls {
        Some((urls, validate_per_round()?))
    } else {
        None
    };
    let route_acks: Vec<(AtomicU64, AtomicU64)> = route_urls
        .as_ref()
        .map(|(urls, _)| {
            (0..urls.len())
                .map(|_| (AtomicU64::new(0), AtomicU64::new(0)))
                .collect()
        })
        .unwrap_or_default();
    let order_lag = match order.as_str() {
        "series" | "shards" => requests_per_round.ok_or("manifest: requests_per_round")?,
        "none" => 0,
        o => return Err(format!("--order must be series|shards|none, got {o}")),
    };
    let end = limit.map_or(n, |l| (begin + l).min(n));
    let mut prefix = Vec::with_capacity((end - begin + 1) as usize);
    let mut acc = 0u64;
    prefix.push(0);
    for e in &ds.entries[begin as usize..end as usize] {
        acc += u64::from(e.samples);
        prefix.push(acc);
    }
    let planned_samples = acc;
    let file_bytes = ds.map.len() as u64;

    // SAFETY: sysconf has no preconditions.
    let phys = unsafe { libc::sysconf(libc::_SC_PHYS_PAGES) } as u64 * page_size() as u64;
    let preload = match preload_mode.as_str() {
        "true" | "1" => true,
        "false" | "0" => false,
        "auto" => file_bytes <= phys / 4,
        o => return Err(format!("--preload must be auto|true|false, got {o}")),
    };
    let preload_info = if preload {
        eprintln!(
            "replay: preloading {} MiB of payloads into the page cache and verifying sha256",
            file_bytes >> 20
        );
        let (secs, ok) = ds.preload_and_verify();
        if !ok {
            return Err("payloads.bin sha256 does not match manifest".into());
        }
        let mbps = file_bytes as f64 / 1e6 / secs.max(1e-9);
        eprintln!("replay: preload {secs:.2} s ({mbps:.0} MB/s), sha256 ok");
        serde_json::json!({"done": true, "seconds": r3(secs), "mb_per_s": mbps.round(), "sha256_ok": true})
    } else {
        serde_json::json!({"done": false})
    };

    let manifest = ds.manifest.clone();
    let n_shards = if order == "shards" {
        order_lag as usize
    } else {
        0
    };
    let entries = &ds.entries[begin as usize..end as usize];
    let mut ahead = ReadAhead::new(entries, readahead_bytes);
    // Paced workers can claim many requests before the reader thread is scheduled.
    // Establish the first window before starting the clock on a preloaded replay.
    let initial_pages = if preload {
        entries
            .first()
            .map_or(0, |&first| ahead.touch_window(&ds.map, first))
    } else {
        0
    };
    let sh = Arc::new(Shared {
        ds,
        target,
        alternate,
        route_urls,
        route_acks,
        begin,
        end,
        next: AtomicU64::new(begin),
        prefix,
        rate,
        deadline: deadline.map(Duration::from_secs_f64),
        timeout: Duration::from_secs_f64(timeout),
        max_retries,
        t0: Instant::now(),
        stop: AtomicBool::new(false),
        done: AtomicBool::new(false),
        retries: AtomicU64::new(0),
        dropped: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        nonresident_reqs: AtomicU64::new(0),
        nonresident_pages: AtomicU64::new(0),
        readahead_behind: AtomicU64::new(0),
        in_flight: InFlight::default(),
        first_send_ns: AtomicU64::new(u64::MAX),
        last_ack_ns: AtomicU64::new(0),
        max_pacing_lag_us: AtomicU64::new(0),
        order_lag,
        shard_next: (0..n_shards as u64)
            .map(|k| AtomicU64::new(begin + k))
            .collect(),
        shard_busy: (0..n_shards).map(|_| AtomicBool::new(false)).collect(),
        shard_scan: AtomicU64::new(0),
        finished: (begin..end).map(|_| AtomicBool::new(false)).collect(),
        order_waits: AtomicU64::new(0),
        order_wait_ns: AtomicU64::new(0),
        outcomes: Mutex::new(Outcomes::default()),
        errors: Mutex::new(Vec::new()),
    });
    let started_unix_ms = util::now_unix_ms();
    let destination = match (&alternate_url, &sh.route_urls) {
        (Some(alternate), _) => format!("{url} (even shards), {alternate} (odd shards)"),
        (_, Some((urls, _))) => format!("{} routes ({url}, ...)", urls.len()),
        (None, None) => url.clone(),
    };
    eprintln!(
        "replay: {} requests ({} samples) -> {destination}, concurrency {concurrency}, {threads} client threads, rate {}, order {order}",
        end - begin,
        planned_samples,
        rate.map_or("max".to_string(), |r| format!("{r} samples/s"))
    );

    let progress_file = match &progress_path {
        Some(p) => Some(File::create(p).map_err(|e| format!("{p}: {e}"))?),
        None => None,
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let mut lat: Vec<u32> = std::thread::scope(|sc| {
        let sh_ra = &*sh;
        sc.spawn(move || readahead(sh_ra, ahead));
        let sh_p = &*sh;
        let pinterval = Duration::from_secs_f64(progress_secs.max(0.1));
        sc.spawn(move || progress(sh_p, progress_file, pinterval));
        let lat = rt.block_on(async {
            let mut hs = Vec::with_capacity(concurrency);
            for _ in 0..concurrency {
                hs.push(tokio::spawn(worker(sh.clone())));
            }
            let mut all = Vec::new();
            for h in hs {
                all.extend(h.await.unwrap_or_default());
            }
            all
        });
        sh.done.store(true, Release);
        lat
    });
    drop(rt);
    let finished_unix_ms = util::now_unix_ms();

    lat.sort_unstable();
    let first = sh.first_send_ns.load(Relaxed);
    let last = sh.last_ack_ns.load(Relaxed);
    let wall = if first == u64::MAX || last <= first {
        0.0
    } else {
        (last - first) as f64 / 1e9
    };
    let outcomes = sh.outcomes.lock().unwrap();
    let Counts {
        acked_samples: acked,
        requests_ok,
        err_attempts,
    } = outcomes.counts;
    let ms = |us: f64| r3(us / 1000.0);
    let mean_us = if lat.is_empty() {
        0.0
    } else {
        lat.iter().map(|&x| f64::from(x)).sum::<f64>() / lat.len() as f64
    };
    let (cpu_user, cpu_sys, max_rss) = util::rusage();
    let complete = acked == planned_samples;
    let mut result = serde_json::json!({
        "kind": "replay",
        "url": url,
        "dir": sh.ds.path().display().to_string(),
        "manifest_sha256": sh.ds.sha256(),
        "dataset": {
            "active_series": manifest["active_series"],
            "unique_series": manifest["unique_series"],
            "rounds": manifest["rounds"],
            "requests": manifest["requests"],
            "total_samples": manifest["total_samples"],
            "start_ms": manifest["start_ms"],
            "end_ms": manifest["end_ms"],
            "batch": manifest["batch"],
            "payload_file_bytes": manifest["payload_file_bytes"],
        },
        "concurrency": concurrency,
        "peak_in_flight_requests": sh.in_flight.peak.load(Relaxed),
        "client_threads": threads,
        "rate_target_samples_per_s": rate,
        "duration_limit_s": deadline,
        "first_request": begin,
        "requests_planned": end - begin,
        "samples_planned": planned_samples,
        "stopped_by_duration": sh.stop.load(Relaxed),
        "complete": complete,
        "requests_ok": requests_ok,
        "requests_err": err_attempts,
        "retries": sh.retries.load(Relaxed),
        "requests_dropped_4xx": sh.dropped.load(Relaxed),
        "requests_failed_after_retries": sh.failed.load(Relaxed),
        "status_counts": outcomes.status_counts,
        "acked_samples": acked,
        "wall_seconds": r3(wall),
        "acked_samples_per_s": if wall > 0.0 { (acked as f64 / wall).round() } else { 0.0 },
        "latency_ms": {
            "count": lat.len(),
            "p50": ms(util::percentile(&lat, 0.50)),
            "p90": ms(util::percentile(&lat, 0.90)),
            "p99": ms(util::percentile(&lat, 0.99)),
            "max": ms(lat.last().copied().map_or(0.0, f64::from)),
            "mean": ms(mean_us),
        },
        "max_pacing_lag_ms": r3(sh.max_pacing_lag_us.load(Relaxed) as f64 / 1000.0),
        "order": order,
        "order_lag_requests": order_lag,
        "order_waits": sh.order_waits.load(Relaxed),
        "order_wait_total_s": r3(sh.order_wait_ns.load(Relaxed) as f64 / 1e9),
        "preload": preload_info,
        "disk_checks": {
            "requests_with_nonresident_pages_at_send": sh.nonresident_reqs.load(Relaxed),
            "nonresident_pages_at_send": sh.nonresident_pages.load(Relaxed),
            "readahead_fell_behind": sh.readahead_behind.load(Relaxed),
            "readahead_window_mib": readahead_mib,
            "initial_readahead_pages": initial_pages,
        },
        "client_cpu_seconds": {"user": r3(cpu_user), "sys": r3(cpu_sys)},
        "client_max_rss_bytes": max_rss,
        "first_errors": *sh.errors.lock().unwrap(),
        "started_at_unix_ms": started_unix_ms,
        "finished_at_unix_ms": finished_unix_ms,
        "command": std::env::args().collect::<Vec<_>>(),
    });
    if let Some(alternate_url) = alternate_url {
        result["alternate_url"] = serde_json::json!(alternate_url);
    }
    if let Some((ref urls, _)) = sh.route_urls {
        let url_list: Vec<&str> = urls.iter().map(|(u, _)| u.as_str()).collect();
        let mut acks_map = serde_json::Map::new();
        for (idx, (u, _)) in urls.iter().enumerate() {
            acks_map.insert(
                u.clone(),
                serde_json::json!({
                    "requests_ok": sh.route_acks[idx].0.load(Relaxed),
                    "acked_samples": sh.route_acks[idx].1.load(Relaxed),
                }),
            );
        }
        result["urls"] = serde_json::json!(url_list);
        result["route_acks"] = serde_json::Value::Object(acks_map);
    }
    util::write_json_line(result_path.as_deref(), &result)?;
    eprintln!(
        "replay: done: acked {acked}/{planned_samples} samples in {wall:.3} s = {:.0} samples/s; p50 {} ms p99 {} ms; err attempts {}",
        if wall > 0.0 { acked as f64 / wall } else { 0.0 },
        ms(util::percentile(&lat, 0.50)),
        ms(util::percentile(&lat, 0.99)),
        err_attempts
    );
    if !complete && !sh.stop.load(Relaxed) {
        return Err(format!(
            "incomplete: acked {acked} of {planned_samples} samples"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use http_body_util::{BodyExt, Full};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response};
    use hyper_util::rt::TokioIo;
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    type Arrivals = Arc<Mutex<Vec<(String, i64)>>>;
    type Attempts = Arc<Mutex<Vec<Attempt>>>;

    struct Attempt {
        path: String,
        connection: usize,
        body: bytes::Bytes,
    }

    /// Records each attempt and the samples it accepts. Stalls the first request of the
    /// ordering-test corpus for 400 ms and answers 503 once to the fifth attempt it sees.
    fn start_server() -> (String, Arrivals, Attempts) {
        let arrivals: Arrivals = Arc::default();
        let attempts: Attempts = Arc::default();
        let (tx, rx) = std::sync::mpsc::channel();
        let server_arrivals = arrivals.clone();
        let server_attempts = attempts.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(l.local_addr().unwrap().to_string()).unwrap();
                for connection in 0.. {
                    let (stream, _) = l.accept().await.unwrap();
                    let arrivals = server_arrivals.clone();
                    let attempts = server_attempts.clone();
                    tokio::spawn(async move {
                        let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                            let arrivals = arrivals.clone();
                            let attempts = attempts.clone();
                            async move {
                                let path = req.uri().path().to_owned();
                                let body = req.into_body().collect().await.unwrap().to_bytes();
                                let mut raw = Vec::new();
                                hourwing_remote::snappy_decompress(&body, 1 << 30, &mut raw)
                                    .unwrap();
                                let mut recs = Vec::new();
                                let mut scratch = hourwing_remote::SeriesBuf::default();
                                hourwing_remote::for_each_series(&raw, &mut scratch, |s| {
                                    let key: Vec<u8> = s
                                        .labels
                                        .iter()
                                        .flat_map(|l| [l.name, b"=", l.value, b","].concat())
                                        .collect();
                                    recs.push((
                                        String::from_utf8(key).unwrap(),
                                        s.samples[0].timestamp,
                                    ));
                                    Ok(())
                                })
                                .unwrap();
                                let n = {
                                    let mut attempts = attempts.lock().unwrap();
                                    attempts.push(Attempt {
                                        path,
                                        connection,
                                        body,
                                    });
                                    attempts.len()
                                };
                                if n == 5 {
                                    let mut r = Response::new(Full::new(
                                        bytes::Bytes::from_static(b"try later"),
                                    ));
                                    *r.status_mut() = hyper::StatusCode::SERVICE_UNAVAILABLE;
                                    return Ok::<_, Infallible>(r);
                                }
                                let first = recs.first().is_some_and(|r| {
                                    r.0.contains("instance=avalanche-0:9001")
                                        && r.0.contains("series_id=0,")
                                        && r.1 == 1_700_000_000_000
                                });
                                if first {
                                    tokio::time::sleep(Duration::from_millis(400)).await;
                                }
                                arrivals.lock().unwrap().extend(recs);
                                let mut r = Response::new(Full::new(bytes::Bytes::new()));
                                *r.status_mut() = hyper::StatusCode::NO_CONTENT;
                                Ok::<_, Infallible>(r)
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            });
        });
        (rx.recv().unwrap(), arrivals, attempts)
    }

    fn v(s: &[&str]) -> Vec<String> {
        s.iter().map(|x| x.to_string()).collect()
    }

    /// Number of (series, sample) pairs that arrived before an earlier sample of the same series.
    fn out_of_order(arrivals: &[(String, i64)]) -> usize {
        let mut last: HashMap<&str, i64> = HashMap::new();
        let mut bad = 0;
        for (k, t) in arrivals {
            let e = last.entry(k.as_str()).or_insert(i64::MIN);
            if *t <= *e {
                bad += 1;
            }
            *e = (*e).max(*t);
        }
        bad
    }

    fn replay_with(
        order: &str,
        range: Range<u64>,
        preload: bool,
    ) -> (usize, usize, serde_json::Value) {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().to_str().unwrap().to_string();
        // 40 series per round: five 7-point batches and one 5-point batch.
        crate::gen::run(&v(&[
            "--targets",
            "2",
            "--gauges",
            "3",
            "--counters",
            "2",
            "--series-per-metric",
            "4",
            "--rounds",
            "6",
            "--batch",
            "7",
            "--start-ms",
            "1700000000000",
            "--threads",
            "2",
            "--out",
            &out,
        ]))
        .unwrap();
        let (addr, arrivals, attempts) = start_server();
        let result = dir.path().join("r.json");
        let progress = dir.path().join("progress.csv");
        super::run(&v(&[
            "--url",
            &format!("http://{addr}/api/v1/write"),
            "--dir",
            &out,
            "--concurrency",
            "8",
            "--threads",
            "2",
            "--order",
            order,
            "--progress-interval",
            "0.1",
            "--result",
            result.to_str().unwrap(),
            "--progress",
            progress.to_str().unwrap(),
            "--first-request",
            &range.start.to_string(),
            "--requests",
            &(range.end - range.start).to_string(),
            "--preload",
            if preload { "true" } else { "false" },
            "--readahead-mib",
            if preload { "1" } else { "0" },
        ]))
        .unwrap();
        let r: serde_json::Value = serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap();
        assert_eq!(r["preload"]["done"], preload);
        if preload {
            assert_eq!(r["preload"]["sha256_ok"], true);
        }
        let mut expected_pages = 0;
        if preload && !range.is_empty() {
            let ds = super::Dataset::open(&out).unwrap();
            let first = ds.entries[range.start as usize];
            let last = ds.entries[range.end as usize - 1];
            let ps = super::page_size();
            let end = last.off as usize + last.len as usize;
            assert!(end - (first.off as usize) < 1 << 20);
            expected_pages = end.div_ceil(ps) - first.off as usize / ps;
            assert_eq!(r["disk_checks"]["readahead_fell_behind"], 0);
        }
        assert_eq!(r["disk_checks"]["initial_readahead_pages"], expected_pages);
        let total = range.end - range.start;
        let peak = r["peak_in_flight_requests"].as_u64().unwrap();
        let max_parallel = if order == "none" { 8 } else { 6 };
        assert!(peak <= total.min(max_parallel));
        assert_eq!(peak == 0, total == 0);
        if range.start == 0 && total > 1 {
            assert!(
                peak >= 2,
                "other requests overlap the stalled HTTP exchange"
            );
        }
        let short = range.clone().filter(|i| i % 6 == 5).count() as u64;
        let errors = u64::from(total >= 5);
        assert_eq!(r["acked_samples"], total * 7 - short * 2);
        assert_eq!(r["requests_ok"], total);
        assert_eq!(r["requests_err"], errors);
        assert_eq!(r["retries"], errors);
        assert_eq!(r["latency_ms"]["count"], total);
        if total > 0 {
            assert_eq!(r["status_counts"]["204"], total);
        }
        if errors > 0 {
            assert_eq!(r["status_counts"]["503"], errors);
        }
        assert_eq!(attempts.lock().unwrap().len() as u64, total + errors);
        assert!(r.get("alternate_url").is_none());
        let csv = std::fs::read_to_string(progress).unwrap();
        let rows: Vec<[u64; 4]> = csv
            .lines()
            .skip(1)
            .map(|line| {
                let fields: Vec<_> = line.split(',').collect();
                [1, 3, 4, 5].map(|i| fields[i].parse().unwrap())
            })
            .collect();
        for &[points, ok, err, next] in &rows {
            let deficit = (ok * 7)
                .checked_sub(points)
                .expect("ACK count and points must be one snapshot");
            assert_eq!(deficit % 2, 0, "successes count either 5 or 7 points");
            let short_acks = deficit / 2;
            assert!(short_acks <= short && short_acks <= ok && ok - short_acks <= total - short);
            assert!(err <= errors && next >= range.start && next <= range.end);
            assert!(
                next - range.start <= ok,
                "all terminal outcomes in this test are successes"
            );
        }
        assert!(rows.windows(2).all(|w| (0..4).all(|i| w[0][i] <= w[1][i])));
        assert_eq!(
            rows.last().unwrap(),
            &[total * 7 - short * 2, total, errors, range.end]
        );
        if range.start == 0 && total > 0 {
            assert!(
                rows.iter()
                    .any(|row| row[1] > 0 && row[1] < total && row[3] == range.start),
                "other workers ACK while the first request holds the contiguous cursor"
            );
        }
        let a = arrivals.lock().unwrap().clone();
        (a.len(), out_of_order(&a), r)
    }

    #[test]
    fn shard_order_holds_with_a_stalled_request_and_retries() {
        let (n, bad, r) = replay_with("shards", 0..36, true);
        assert_eq!(n, 240, "every sample acked exactly once");
        assert_eq!(bad, 0, "no sample overtook an earlier sample of its series");
        assert_eq!(r["acked_samples"], 240);
        assert_eq!(r["complete"], true);
        assert_eq!(
            r["order_waits"], 0,
            "shard mode never parks a worker on a blocked request"
        );
    }

    #[test]
    fn per_series_order_holds_with_a_stalled_request_and_retries() {
        let (n, bad, r) = replay_with("series", 0..36, true);
        assert_eq!(n, 240, "every sample acked exactly once");
        assert_eq!(bad, 0, "no sample overtook an earlier sample of its series");
        assert_eq!(r["acked_samples"], 240);
        assert_eq!(r["complete"], true);
        assert_eq!(r["requests_err"], 1, "the 503 is counted");
        assert_eq!(r["retries"], 1, "and retried");
        assert!(
            r["order_waits"].as_u64().unwrap() > 0,
            "the stall forced waits"
        );
    }

    #[test]
    fn without_ordering_a_stall_lets_later_rounds_overtake() {
        let (n, bad, _) = replay_with("none", 0..36, false);
        assert_eq!(n, 240);
        assert!(
            bad > 0,
            "the test server's stall must be able to reorder samples"
        );
    }

    fn generate_five_shards(dir: &str) {
        // 13 series per round: four 3-point batches and one 1-point batch.
        crate::gen::run(&v(&[
            "--targets",
            "1",
            "--gauges",
            "1",
            "--counters",
            "0",
            "--series-per-metric",
            "13",
            "--rounds",
            "3",
            "--batch",
            "3",
            "--start-ms",
            "1700000015000",
            "--threads",
            "1",
            "--out",
            dir,
        ]))
        .unwrap();
    }

    #[test]
    fn mixed_routekeys_use_absolute_shards_and_keep_one_connection_per_url() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().to_str().unwrap();
        generate_five_shards(out);
        let (addr, _, attempts) = start_server();
        let base = "/r/base/api/v1/write";
        let alternate = "/r/alternate/api/v1/write";
        let url = format!("http://{addr}{base}");
        let alternate_url = format!("http://{addr}{alternate}");
        let result = dir.path().join("r.json");
        super::run(&v(&[
            "--url",
            &url,
            "--alternate-url",
            &alternate_url,
            "--dir",
            out,
            "--concurrency",
            "1",
            "--threads",
            "1",
            "--first-request",
            "2",
            "--requests",
            "11",
            "--order",
            "none",
            "--result",
            result.to_str().unwrap(),
        ]))
        .unwrap();

        let ds = super::Dataset::open(out).unwrap();
        let attempts = attempts.lock().unwrap();
        let indices = [2, 3, 4, 5, 6, 6, 7, 8, 9, 10, 11, 12];
        assert_eq!(attempts.len(), indices.len());
        let base_connection = attempts[0].connection;
        let alternate_connection = attempts[1].connection;
        assert_ne!(base_connection, alternate_connection);
        for (attempt, i) in attempts.iter().zip(indices) {
            let (path, connection) = if matches!(i % 5, 1 | 3) {
                (alternate, alternate_connection)
            } else {
                (base, base_connection)
            };
            assert_eq!(attempt.path, path, "request {i}");
            assert_eq!(attempt.connection, connection, "request {i}");
            let entry = ds.entries[i];
            let start = entry.off as usize;
            assert_eq!(
                &attempt.body[..],
                &ds.map[start..start + entry.len as usize]
            );
        }
        let r: serde_json::Value = serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap();
        assert_eq!(r["url"], url.as_str());
        assert_eq!(r["alternate_url"], alternate_url.as_str());
        assert_eq!(r["order_lag_requests"], 0);
        assert_eq!(r["peak_in_flight_requests"], 1);
        assert_eq!(r["requests_ok"], 11);
        assert_eq!(r["acked_samples"], 29);
        assert_eq!(r["retries"], 1);
    }

    #[test]
    fn mixed_routekeys_require_valid_round_metadata_with_order_none() {
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().to_str().unwrap();
        generate_five_shards(out);
        let manifest_path = dir.path().join("manifest.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
        let single = v(&[
            "--url",
            "http://127.0.0.1:1/base",
            "--dir",
            out,
            "--requests",
            "0",
            "--preload",
            "false",
            "--order",
            "none",
        ]);
        let mut mixed = single.clone();
        mixed.extend(v(&["--alternate-url", "http://127.0.0.1:1/alternate"]));

        for value in [
            Some(json!(0)),
            Some(json!("5")),
            Some(json!(4)),
            Some(json!(3)),
            None,
        ] {
            if let Some(value) = value {
                manifest["requests_per_round"] = value;
            } else {
                manifest
                    .as_object_mut()
                    .unwrap()
                    .remove("requests_per_round");
            }
            std::fs::write(&manifest_path, manifest.to_string()).unwrap();
            let err = super::run(&mixed).unwrap_err();
            assert!(err.contains("requests_per_round"), "{err}");
        }
        super::run(&single).unwrap();
    }

    #[tokio::test]
    async fn cancelled_body_releases_in_flight_slot_and_connect_failure_uses_none() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = super::Target {
            authority: listener.local_addr().unwrap().to_string(),
            path: "/write".into(),
        };
        let mut sender = None;
        let flight = super::InFlight::default();
        let timeout = Duration::from_secs(5);
        let mut attempt = Box::pin(super::send_once(
            &mut sender,
            &target,
            bytes::Bytes::new(),
            timeout,
            &flight,
        ));
        let partial_response = async {
            let (mut peer, _) = listener.accept().await.unwrap();
            let mut method = [0; 4];
            peer.read_exact(&mut method).await.unwrap();
            assert_eq!(&method, b"POST");
            peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n")
                .await
                .unwrap();
            peer
        };
        let peer = tokio::select! {
            peer = partial_response => peer,
            _ = &mut attempt => panic!("the response body is still pending"),
        };
        assert_eq!(flight.current.load(Relaxed), 1);
        drop(attempt);
        assert_eq!(flight.current.load(Relaxed), 0);
        assert_eq!(flight.peak.load(Relaxed), 1);
        drop(peer);
        drop(listener);

        let refusing = tokio::net::TcpSocket::new_v4().unwrap();
        refusing.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let refused = super::Target {
            authority: refusing.local_addr().unwrap().to_string(),
            path: "/write".into(),
        };
        let failed = super::InFlight::default();
        let outcome =
            super::send_once(&mut None, &refused, bytes::Bytes::new(), timeout, &failed).await;
        assert!(matches!(outcome, super::Outcome::Transport(_)));
        assert_eq!(failed.peak.load(Relaxed), 0);
        drop(refusing);
    }

    #[test]
    fn progress_reaches_the_selected_end_in_shards_and_series() {
        for order in ["shards", "series"] {
            let (n, bad, _) = replay_with(order, 1..18, false);
            assert_eq!((n, bad), (113, 0));
            let (n, bad, _) = replay_with(order, 34..34, false);
            assert_eq!((n, bad), (0, 0));
        }
    }

    #[test]
    fn preloaded_first_window_ends_at_the_next_untouched_page() {
        let ps = super::page_size();
        let map = vec![1; 9 * ps];
        let entry = |off| super::Entry {
            off: off as u64,
            len: 2,
            samples: 1,
        };
        let entries = [
            entry(5),
            entry(ps + 5),
            entry(3 * ps + 5),
            entry(7 * ps - 1),
        ];
        let mut ahead = super::ReadAhead::new(&entries[1..], 2 * ps);
        assert_eq!(ahead.next_page, ps);
        assert_eq!(ahead.touch_window(&map, entries[1]), 3);
        assert_eq!(ahead.next_page, 4 * ps);
        assert_eq!(ahead.touch_window(&map, entries[1]), 0);
        assert_eq!(ahead.touch_window(&map, entries[2]), 2);
        assert_eq!(ahead.touch_window(&map, entries[3]), 2);
        assert_eq!(ahead.next_page, 8 * ps);
    }

    #[test]
    fn sharded_readahead_front_moves_only_on_a_real_claim() {
        for begin in [0, 11] {
            let end = begin + 8;
            let front = AtomicU64::new(begin);
            let shards = [begin, begin + 1, begin + 2].map(AtomicU64::new);
            let busy = [false; 3].map(AtomicBool::new);
            let claim =
                |shard: usize| super::try_claim_shard(&shards[shard], &busy[shard], end, &front);
            assert_eq!(
                front.load(Relaxed),
                begin,
                "idle shard positions do not advance read-ahead"
            );
            assert_eq!(claim(0), Some(begin));
            assert_eq!(
                front.load(Relaxed),
                begin,
                "the first claim is at the range start"
            );
            assert_eq!(claim(0), None, "the first shard is still in flight");

            for i in [begin + 1, begin + 4, begin + 7] {
                assert_eq!(claim(1), Some(i));
                assert_eq!(front.load(Relaxed), i);
                shards[1].store(i + 3, Relaxed);
                busy[1].store(false, Relaxed);
            }
            assert_eq!(
                claim(1),
                None,
                "an exhausted shard cannot advance the front"
            );
            assert_eq!(claim(2), Some(begin + 2), "the slower shard still has work");
            assert_eq!(
                front.load(Relaxed),
                end - 1,
                "a late claim cannot rewind the front"
            );

            shards[0].store(begin + 9, Relaxed);
            shards[2].store(end, Relaxed);
            busy[0].store(false, Relaxed);
            busy[2].store(false, Relaxed);
            assert!((0..3).all(|shard| claim(shard).is_none()));
            assert_eq!(front.load(Relaxed), end - 1);
        }
    }

    #[test]
    fn multi_route_urls_distribute_shards_and_report_route_acks() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().to_str().unwrap();
        generate_five_shards(out);
        let (addr, _, attempts) = start_server();
        let paths = [
            "/r/t0:p0/api/v1/write",
            "/r/t0:p1/api/v1/write",
            "/r/t1:p0/api/v1/write",
            "/r/t1:p1/api/v1/write",
            "/r/t2:p0/api/v1/write",
        ];
        let urls: Vec<String> = paths.iter().map(|p| format!("http://{addr}{p}")).collect();
        let joined = urls.join(",");
        let result = dir.path().join("multi.json");
        super::run(&v(&[
            "--urls",
            &joined,
            "--dir",
            out,
            "--concurrency",
            "1",
            "--threads",
            "1",
            "--order",
            "shards",
            "--result",
            result.to_str().unwrap(),
        ]))
        .unwrap();

        let r: serde_json::Value = serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap();
        assert_eq!(r["requests_ok"], 15);
        assert_eq!(r["urls"].as_array().unwrap().len(), 5);
        let route_acks = r["route_acks"].as_object().unwrap();
        for u in &urls {
            assert_eq!(route_acks[u]["requests_ok"], 3, "route {u}");
            assert!(
                route_acks[u]["acked_samples"].as_u64().unwrap() > 0,
                "route {u}"
            );
        }
        let seen_paths: std::collections::BTreeSet<String> = attempts
            .lock()
            .unwrap()
            .iter()
            .map(|a| a.path.clone())
            .collect();
        assert_eq!(seen_paths.len(), 5);
    }
}
