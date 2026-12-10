//! `sink`: null remote-write receiver. Reads the body, snappy-decompresses it (the first step of
//! any real receiver), optionally decodes the protobuf, replies 204. `GET /health` returns 200,
//! `GET /metrics` returns counters. Used to show the replayer is not the bottleneck.

use crate::args::Args;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::cell::RefCell;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use tokio::net::TcpListener;

const MAX_DECOMPRESSED: usize = 256 << 20;

#[derive(Default)]
struct Stats {
    requests: AtomicU64,
    bad: AtomicU64,
    body_bytes: AtomicU64,
    raw_bytes: AtomicU64,
    series: AtomicU64,
    samples: AtomicU64,
}

thread_local! {
    static BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

fn process(body: &[u8], decode: bool, st: &Stats) -> Result<(), String> {
    BUF.with(|b| {
        let mut raw = b.borrow_mut();
        hourwing_remote::snappy_decompress(body, MAX_DECOMPRESSED, &mut raw)
            .map_err(|e| e.to_string())?;
        st.raw_bytes.fetch_add(raw.len() as u64, Relaxed);
        if decode {
            let (mut series, mut samples) = (0u64, 0u64);
            let mut scratch = hourwing_remote::SeriesBuf::default();
            hourwing_remote::for_each_series(&raw, &mut scratch, |s| {
                series += 1;
                samples += s.samples.len() as u64;
                Ok(())
            })
            .map_err(|e| e.to_string())?;
            st.series.fetch_add(series, Relaxed);
            st.samples.fetch_add(samples, Relaxed);
        }
        Ok(())
    })
}

async fn handle(
    req: Request<hyper::body::Incoming>,
    st: Arc<Stats>,
    decode: bool,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let reply = |code: StatusCode, body: String| {
        let mut r = Response::new(Full::new(Bytes::from(body)));
        *r.status_mut() = code;
        Ok(r)
    };
    match (req.method().as_str(), req.uri().path()) {
        ("GET", "/health") => reply(StatusCode::OK, "OK".into()),
        ("GET", "/metrics") => reply(
            StatusCode::OK,
            format!(
                "sink_requests_total {}\nsink_bad_requests_total {}\nsink_body_bytes_total {}\nsink_raw_bytes_total {}\nsink_series_total {}\nsink_samples_total {}\n",
                st.requests.load(Relaxed),
                st.bad.load(Relaxed),
                st.body_bytes.load(Relaxed),
                st.raw_bytes.load(Relaxed),
                st.series.load(Relaxed),
                st.samples.load(Relaxed)
            ),
        ),
        ("POST", _) => {
            let body = match req.into_body().collect().await {
                Ok(b) => b.to_bytes(),
                Err(e) => return reply(StatusCode::BAD_REQUEST, format!("read body: {e}")),
            };
            st.requests.fetch_add(1, Relaxed);
            st.body_bytes.fetch_add(body.len() as u64, Relaxed);
            match process(&body, decode, &st) {
                Ok(()) => reply(StatusCode::NO_CONTENT, String::new()),
                Err(e) => {
                    st.bad.fetch_add(1, Relaxed);
                    reply(StatusCode::BAD_REQUEST, e)
                }
            }
        }
        _ => reply(StatusCode::NOT_FOUND, "not found".into()),
    }
}

pub fn run(raw: &[String]) -> Result<(), String> {
    let a = Args::parse(raw, &["decode"])?;
    let listen = a.get_or("listen", "127.0.0.1:9301".to_string())?;
    let threads: usize = a.get_or("threads", crate::util::cores())?.max(1);
    let decode = a.switch("decode")?;
    a.finish()?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    rt.block_on(async move {
        let l = TcpListener::bind(&listen).await.map_err(|e| format!("bind {listen}: {e}"))?;
        eprintln!("sink: listening on {listen}, {threads} threads, decode={decode}");
        let st = Arc::new(Stats::default());
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).map_err(|e| e.to_string())?;
        loop {
            tokio::select! {
                acc = l.accept() => {
                    let (stream, _) = match acc {
                        Ok(x) => x,
                        Err(e) => { eprintln!("sink: accept: {e}"); continue; }
                    };
                    let _ = stream.set_nodelay(true);
                    let st = st.clone();
                    tokio::spawn(async move {
                        let svc = service_fn(move |req| handle(req, st.clone(), decode));
                        let _ = http1::Builder::new().keep_alive(true).serve_connection(TokioIo::new(stream), svc).await;
                    });
                }
                _ = term.recv() => break,
                _ = tokio::signal::ctrl_c() => break,
            }
        }
        eprintln!(
            "sink: stopping: requests={} bad={} body_bytes={} raw_bytes={} samples={}",
            st.requests.load(Relaxed),
            st.bad.load(Relaxed),
            st.body_bytes.load(Relaxed),
            st.raw_bytes.load(Relaxed),
            st.samples.load(Relaxed)
        );
        Ok::<_, String>(())
    })
}
