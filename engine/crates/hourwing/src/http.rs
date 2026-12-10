//! HTTP API.

use bytes::Bytes;
use hourwing::WriteProtocol;
use hourwing_engine::query::{parse_selector, Matcher};
use hourwing_engine::store::Store;
use hourwing_engine::Error;
use hourwing_faultfs::RealFs;
use http_body_util::{BodyExt, Full, Limited};
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

pub const MAX_BODY: usize = 32 << 20;
pub const MAX_DECODED: usize = 64 << 20;
const MAX_INFLIGHT: usize = 256;
const MAX_CONNECTIONS: usize = 4096;
const CREDIT_BYTES: usize = 1 << 30;
/// A request body must arrive within this time.
const BODY_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);

const HEADER_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

fn write_body_timeout<F: std::future::Future>(body: F) -> tokio::time::Timeout<F> {
    tokio::time::timeout(BODY_DEADLINE, body)
}

fn has_connection_slot(active: usize) -> bool {
    active < MAX_CONNECTIONS
}

#[cfg(unix)]
pub(crate) mod cluster;
pub(crate) mod inspection;
mod metadata;
mod promql;
mod query_ui;
mod remote_read;
#[cfg(unix)]
mod shards;
#[cfg(unix)]
pub use shards::serve_shards;
mod write_ack;
use write_ack::WritePath;

type S = Store<RealFs>;

pub(crate) trait RequestBody:
    hyper::body::Body<Data = Bytes, Error: Into<Box<dyn std::error::Error + Send + Sync>>> + Send
{
}

impl<B> RequestBody for B where
    B: hyper::body::Body<Data = Bytes, Error: Into<Box<dyn std::error::Error + Send + Sync>>>
        + Send
{
}

#[derive(Default)]
struct Counters {
    write_requests: AtomicU64,
    write_errors: AtomicU64,
    write_rejected: AtomicU64,
    samples: AtomicU64,
}

struct App<W = S, R = Arc<S>> {
    store: R,
    writer: Arc<W>,
    inflight: Semaphore,
    credits: Semaphore,
    read_slots: Arc<Semaphore>,
    inspection_slots: Arc<Semaphore>,
    query_slots: Arc<Semaphore>,
    #[cfg(unix)]
    repair_slot: Arc<Semaphore>,
    started: std::time::SystemTime,
    listen_addr: Option<std::net::SocketAddr>,
    c: Counters,
}

fn reply(code: StatusCode, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let mut r = Response::new(Full::new(body.into()));
    *r.status_mut() = code;
    r
}

// Keep the legacy name for existing Prometheus scrapes and benchmark consumers.
fn write_metric(out: &mut String, name: &str, value: impl std::fmt::Display) {
    let _ = writeln!(out, "hourwing_{name} {value}\ncdb_{name} {value}");
}

fn json(body: String) -> Response<Full<Bytes>> {
    json_response(StatusCode::OK, body)
}

fn json_response(code: StatusCode, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let mut r = reply(code, body);
    r.headers_mut()
        .insert("content-type", "application/json".parse().unwrap());
    r
}

fn method_not_allowed(allow: &'static str) -> Response<Full<Bytes>> {
    let mut response = reply(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
    response.headers_mut().insert(
        hyper::header::ALLOW,
        hyper::header::HeaderValue::from_static(allow),
    );
    response
}

fn error_response(e: &Error) -> Response<Full<Bytes>> {
    let code = match e {
        Error::Invalid(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    reply(code, e.to_string())
}

/// JSON string escaping; bytes that are not valid UTF-8 are replaced (documented limitation).
fn json_str(out: &mut String, b: &[u8]) {
    out.push('"');
    for c in String::from_utf8_lossy(b).chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Writes a float the way VictoriaMetrics' export does: shortest round-trip form, `NaN`,
/// `Inf`/`-Inf` as JSON strings... VM writes numbers; non-finite values become strings here.
fn json_f64(out: &mut String, v: f64) {
    if v.is_finite() {
        let mut b = ryu_like(v);
        if !b.contains(['.', 'e', 'E']) {
            // integers: keep as is (valid JSON number)
        } else if b.starts_with('.') {
            b.insert(0, '0');
        }
        out.push_str(&b);
    } else if v.is_nan() {
        // As VictoriaMetrics' /api/v1/export (export.qtpl): NaN is null.
        out.push_str("null");
    } else if v > 0.0 {
        out.push_str("\"Infinity\"");
    } else {
        out.push_str("\"-Infinity\"");
    }
}

fn ryu_like(v: f64) -> String {
    // Rust's Display for f64 is the shortest representation that round-trips.
    let s = format!("{v}");
    if v == 0.0 && v.is_sign_negative() {
        "-0".into()
    } else {
        s
    }
}

fn query_params(uri: &hyper::Uri) -> Vec<(String, String)> {
    uri.query()
        .map(|q| form_urlencoded::parse(q.as_bytes()).into_owned().collect())
        .unwrap_or_default()
}

async fn form_params(
    req: Request<hyper::body::Incoming>,
) -> Result<Vec<(String, String)>, Response<Full<Bytes>>> {
    let mut params = query_params(req.uri());
    if req.method() == Method::POST {
        let body = Limited::new(req.into_body(), 1 << 20)
            .collect()
            .await
            .map_err(|e| reply(StatusCode::BAD_REQUEST, format!("read body: {e}")))?
            .to_bytes();
        params.extend(form_urlencoded::parse(&body).into_owned());
    }
    Ok(params)
}

/// Parses a Prometheus/VM time parameter (seconds with fraction, or RFC3339 is not supported).
fn parse_time(s: &str) -> Result<i64, Error> {
    let v: f64 = s
        .parse()
        .map_err(|_| Error::invalid(format!("bad time {s:?}")))?;
    if !v.is_finite() {
        return Err(Error::invalid("bad time"));
    }
    Ok((v * 1000.0).round() as i64)
}

fn time_range(params: &[(String, String)]) -> Result<(i64, i64), Error> {
    let mut start = i64::MIN;
    let mut end = i64::MAX;
    for (k, v) in params {
        match k.as_str() {
            "start" => start = parse_time(v)?,
            "end" => end = parse_time(v)?,
            _ => {}
        }
    }
    Ok((start, end))
}

fn selectors(params: &[(String, String)]) -> Result<Vec<Vec<Matcher>>, Error> {
    let mut out = Vec::new();
    for (k, v) in params {
        if k == "match[]" {
            out.push(parse_selector(v)?);
        }
    }
    if out.is_empty() {
        return Err(Error::invalid("missing match[]"));
    }
    Ok(out)
}

fn single_header(headers: &HeaderMap, name: HeaderName) -> Result<Option<&str>, ()> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(());
    }
    value.map(|v| v.to_str().map_err(|_| ())).transpose()
}

fn write_protocol(value: Option<&str>) -> Result<WriteProtocol, &'static str> {
    // A missing media type or proto parameter selects the legacy schema.
    let Some(value) = value else {
        return Ok(WriteProtocol::V1);
    };
    let mut parts = value.split(';').map(str::trim);
    if !parts
        .next()
        .is_some_and(|v| v.eq_ignore_ascii_case("application/x-protobuf"))
    {
        return Err("remote write requires application/x-protobuf");
    }
    let mut parameters = parts.filter(|part| !part.is_empty());
    let Some(parameter) = parameters.next() else {
        return Ok(WriteProtocol::V1);
    };
    let (name, proto) = parameter
        .split_once('=')
        .ok_or("invalid remote write media type parameter")?;
    if !name.eq_ignore_ascii_case("proto") || parameters.next().is_some() {
        return Err("unsupported or ambiguous remote write media type parameters");
    }
    if matches_proto_name(proto, "prometheus.WriteRequest") {
        Ok(WriteProtocol::V1)
    } else if matches_proto_name(proto, "io.prometheus.write.v2.Request") {
        Ok(WriteProtocol::V2)
    } else {
        Err("unsupported remote write protobuf message")
    }
}

fn written_headers(response: &mut Response<Full<Bytes>>, floats: usize, histograms: usize) {
    let headers = response.headers_mut();
    headers.insert(
        "x-prometheus-remote-write-samples-written",
        HeaderValue::from(floats),
    );
    headers.insert(
        "x-prometheus-remote-write-histograms-written",
        HeaderValue::from(histograms),
    );
    headers.insert(
        "x-prometheus-remote-write-exemplars-written",
        HeaderValue::from_static("0"),
    );
}

fn matches_proto_name(value: &str, name: &str) -> bool {
    let Some(quoted) = value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) else {
        return value == name;
    };
    let mut bytes = quoted.bytes();
    name.bytes().all(|expected| match bytes.next() {
        Some(b'\\') => bytes.next() == Some(expected),
        actual => actual == Some(expected),
    }) && bytes.next().is_none()
}

async fn reserve_write_credits(
    credits: &Semaphore,
    want: usize,
    max_decoded: usize,
) -> Result<(usize, tokio::sync::SemaphorePermit<'_>), tokio::sync::AcquireError> {
    let cost =
        (want + max_decoded.min(want.saturating_mul(16).max(1 << 20)) + want.saturating_mul(4))
            .min(CREDIT_BYTES);
    let permit = credits.acquire_many(cost as u32).await?;
    Ok((cost, permit))
}

impl<W: WritePath> App<W> {
    fn new(store: Arc<S>, writer: Arc<W>) -> Self {
        Self::with_store(store, writer)
    }
}

impl<W: WritePath, R> App<W, R> {
    fn with_store(store: R, writer: Arc<W>) -> Self {
        Self {
            store,
            writer,
            inflight: Semaphore::new(MAX_INFLIGHT),
            credits: Semaphore::new(CREDIT_BYTES),
            read_slots: Arc::new(Semaphore::new(remote_read::MAX_INFLIGHT)),
            inspection_slots: Arc::new(Semaphore::new(inspection::MAX_INFLIGHT)),
            query_slots: Arc::new(Semaphore::new(promql::MAX_INFLIGHT)),
            #[cfg(unix)]
            repair_slot: Arc::new(Semaphore::new(1)),
            started: std::time::SystemTime::now(),
            listen_addr: None,
            c: Counters::default(),
        }
    }

    async fn write(&self, req: Request<hyper::body::Incoming>) -> Response<Full<Bytes>> {
        self.c.write_requests.fetch_add(1, Relaxed);
        let headers = req.headers();
        if !single_header(headers, header::CONTENT_ENCODING)
            .is_ok_and(|value| value.is_none_or(|v| v.trim().eq_ignore_ascii_case("snappy")))
        {
            self.c.write_rejected.fetch_add(1, Relaxed);
            let mut response = reply(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "remote write requires Snappy block encoding",
            );
            response
                .headers_mut()
                .insert(header::ACCEPT_ENCODING, HeaderValue::from_static("snappy"));
            return response;
        }
        let protocol = single_header(headers, header::CONTENT_TYPE)
            .map_err(|_| "remote write requires a single valid Content-Type")
            .and_then(write_protocol)
            .and_then(|protocol| match protocol {
                WriteProtocol::V2 if !W::ACCEPTS_V2 => {
                    Err("this writer accepts remote write 1.0 only")
                }
                protocol => Ok(protocol),
            });
        let protocol = match protocol {
            Ok(protocol) => protocol,
            Err(message) => {
                self.c.write_rejected.fetch_add(1, Relaxed);
                let mut response = reply(StatusCode::UNSUPPORTED_MEDIA_TYPE, message);
                let accept = if W::ACCEPTS_V2 {
                    "application/x-protobuf, application/x-protobuf;proto=prometheus.WriteRequest, application/x-protobuf;proto=io.prometheus.write.v2.Request"
                } else {
                    "application/x-protobuf, application/x-protobuf;proto=prometheus.WriteRequest"
                };
                response
                    .headers_mut()
                    .insert(header::ACCEPT, HeaderValue::from_static(accept));
                return response;
            }
        };
        let mut response = self.write_body(req, protocol).await;
        if protocol == WriteProtocol::V2 && response.status().is_client_error() {
            written_headers(&mut response, 0, 0);
        }
        response
    }

    async fn write_body(
        &self,
        req: Request<hyper::body::Incoming>,
        protocol: WriteProtocol,
    ) -> Response<Full<Bytes>> {
        let Ok(_slot) = self.inflight.acquire().await else {
            return reply(StatusCode::SERVICE_UNAVAILABLE, "shutting down");
        };
        let declared = req
            .headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok());
        if declared.is_some_and(|n| n > MAX_BODY) {
            self.c.write_rejected.fetch_add(1, Relaxed);
            return reply(StatusCode::PAYLOAD_TOO_LARGE, "body too large");
        }
        // One reservation that covers the whole request (compressed body + decoded body + the
        // materialized batch), taken atomically, so concurrent requests can never each hold part
        // of the budget while waiting for the rest.
        let want = declared.unwrap_or(MAX_BODY).max(1);
        let Ok((cost, _credits)) =
            reserve_write_credits(&self.credits, want, W::MAX_DECODED_BYTES).await
        else {
            return reply(StatusCode::SERVICE_UNAVAILABLE, "shutting down");
        };
        let body = match write_body_timeout(Limited::new(req.into_body(), MAX_BODY).collect()).await
        {
            Ok(Ok(b)) => b.to_bytes(),
            Ok(Err(e)) => {
                self.c.write_rejected.fetch_add(1, Relaxed);
                return reply(StatusCode::BAD_REQUEST, format!("read body: {e}"));
            }
            Err(_) => {
                self.c.write_rejected.fetch_add(1, Relaxed);
                return reply(
                    StatusCode::REQUEST_TIMEOUT,
                    "request body not received in time",
                );
            }
        };
        let decoded_len = match hourwing_remote::snappy_decoded_len(&body) {
            Ok(n) if n <= W::MAX_DECODED_BYTES => n,
            Ok(_) => {
                self.c.write_rejected.fetch_add(1, Relaxed);
                return reply(StatusCode::PAYLOAD_TOO_LARGE, "decoded body too large");
            }
            Err(e) => {
                self.c.write_rejected.fetch_add(1, Relaxed);
                return reply(StatusCode::BAD_REQUEST, e.to_string());
            }
        };
        // The decoded size must fit the reservation made from the declared length (a request
        // without Content-Length reserved for the maximum).
        let reserved_decoded = cost.saturating_sub(want);
        if decoded_len > reserved_decoded {
            self.c.write_rejected.fetch_add(1, Relaxed);
            return reply(
                StatusCode::PAYLOAD_TOO_LARGE,
                "decoded body larger than 16x its compressed size",
            );
        }
        let writer = self.writer.clone();
        // Decode, resolve and append on a blocking thread (CPU-bound, may wait on the WAL buffer).
        let res = tokio::task::spawn_blocking(move || -> Result<_, Error> {
            let mut raw = Vec::new();
            hourwing_remote::snappy_decompress(&body, W::MAX_DECODED_BYTES, &mut raw)
                .map_err(|e| Error::invalid(e.to_string()))?;
            writer.decode_and_append(protocol, &raw)
        })
        .await;
        let (pending, floats, histograms) = match res {
            Ok(Ok(x)) => x,
            Ok(Err(e)) => {
                if e.is_invalid() {
                    self.c.write_rejected.fetch_add(1, Relaxed);
                } else {
                    self.c.write_errors.fetch_add(1, Relaxed);
                }
                return error_response(&e);
            }
            Err(e) => {
                self.c.write_errors.fetch_add(1, Relaxed);
                return reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("ingest task: {e}"),
                );
            }
        };
        let confirmed = match self.writer.confirm(pending).await {
            Ok(confirmed) => confirmed,
            Err(e) => {
                self.c.write_errors.fetch_add(1, Relaxed);
                return error_response(&e);
            }
        };
        self.c
            .samples
            .fetch_add((floats + histograms) as u64, Relaxed);
        let mut response = reply(StatusCode::NO_CONTENT, Bytes::new());
        confirmed.add_headers(response.headers_mut());
        if protocol == WriteProtocol::V2 {
            written_headers(&mut response, floats, histograms);
        }
        response
    }
}

impl<W: WritePath> App<W> {
    async fn export(&self, req: Request<hyper::body::Incoming>) -> Response<Full<Bytes>> {
        let params = match form_params(req).await {
            Ok(p) => p,
            Err(r) => return r,
        };
        let store = self.store.clone();
        let res = tokio::task::spawn_blocking(move || -> Result<String, Error> {
            let (start, end) = time_range(&params)?;
            let sels = selectors(&params)?;
            let mut out = String::new();
            let mut seen = BTreeSet::new();
            let mut budget = hourwing_engine::store::ExportBudget::new(u64::MAX, usize::MAX);
            for m in &sels {
                store.export_typed_bounded(m, start, end, &mut budget, |series, ts, vals| {
                    if !seen.insert(series.id()) {
                        return Ok(());
                    }
                    let mut labels = Vec::new();
                    series.labels(&mut labels);
                    out.push_str("{\"metric\":{");
                    for (i, (n, v)) in labels.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        json_str(&mut out, n);
                        out.push(':');
                        json_str(&mut out, v);
                    }
                    out.push_str("},\"values\":[");
                    for (i, v) in vals.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        match v {
                            hourwing_remote::SampleValue::Float(v) => json_f64(&mut out, *v),
                            hourwing_remote::SampleValue::Histogram(_) => return Err(Error::invalid(
                                "float JSON export cannot represent native histograms; use /api/v1/read",
                            )),
                        }
                    }
                    out.push_str("],\"timestamps\":[");
                    for (i, t) in ts.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        let _ = write!(out, "{t}");
                    }
                    out.push_str("]}\n");
                    Ok(())
                })?;
            }
            Ok(out)
        })
        .await;
        match res {
            Ok(Ok(s)) => json(s),
            Ok(Err(e)) => error_response(&e),
            Err(e) => reply(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        }
    }

    fn metrics(&self) -> Response<Full<Bytes>> {
        let mut out = String::new();
        for (name, value) in self.metric_values() {
            write_metric(&mut out, name, value);
        }
        reply(StatusCode::OK, out)
    }

    async fn read_api(&self, req: Request<hyper::body::Incoming>) -> Response<Full<Bytes>> {
        match (req.method(), req.uri().path()) {
            (&Method::POST, "/api/v1/read") => {
                let store = self.store.clone();
                self.remote_read(req, move |body| remote_read::execute(&[&store], body))
                    .await
            }
            (_, "/api/v1/read") => method_not_allowed("POST"),
            (&Method::GET, "/api/v1/metadata") => {
                let store = self.store.clone();
                self.metric_metadata(req, move || Ok([store.metric_metadata()?]))
                    .await
            }
            (_, "/api/v1/metadata") => method_not_allowed("GET"),
            (&Method::GET | &Method::POST, "/api/v1/query" | "/api/v1/query_range") => {
                self.promql(req).await
            }
            (_, "/api/v1/query" | "/api/v1/query_range") => method_not_allowed("GET, POST"),
            (&Method::GET, "/health") => match self.store.stats().failed {
                None => reply(StatusCode::OK, "OK"),
                Some(f) => reply(StatusCode::SERVICE_UNAVAILABLE, f),
            },
            _ => reply(StatusCode::NOT_FOUND, "not found"),
        }
    }

    async fn route(
        self: Arc<Self>,
        req: Request<hyper::body::Incoming>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        use inspection::Endpoint;

        let path = req.uri().path().to_string();
        let m = req.method().clone();
        // This fixed-pair candidate has no committed read view. Raw Store reads can
        // include an unconfirmed WAL tail. They are only for a stopped-pair offline audit.
        if W::WRITE_ONLY
            && !(m == Method::POST && matches!(path.as_str(), "/api/v1/write" | "/api/v1/push"))
        {
            return Ok(reply(
                StatusCode::SERVICE_UNAVAILABLE,
                "supervised pair is isolated from read and admin traffic",
            ));
        }
        if let Some(response) = query_ui::notifications(&m, &path) {
            return Ok(response);
        }
        if let Some(endpoint) = inspection::Discovery::from_path(&path) {
            let store = self.store.clone();
            return Ok(self
                .discover(req, endpoint, move |_| Ok(vec![store.read_view()]))
                .await);
        }
        Ok(match (m, path.as_str()) {
            (Method::POST, "/api/v1/write") | (Method::POST, "/api/v1/push") => {
                self.write(req).await
            }
            (_, "/api/v1/read" | "/api/v1/metadata" | "/api/v1/query" | "/api/v1/query_range") => {
                self.read_api(req).await
            }
            (_, path) if query_ui::handles(path) => self.query_ui(req).await,
            (_, "/api/v1/export") => self.export(req).await,
            (Method::GET, "/api/v1/status/tsdb") => self.inspect(req, Endpoint::Status).await,
            (Method::GET, "/api/v1/status/tsdb/blocks") => {
                self.inspect(req, Endpoint::Blocks).await
            }
            (_, "/api/v1/status/tsdb" | "/api/v1/status/tsdb/blocks") => method_not_allowed("GET"),
            (Method::GET, "/api/v1/series/count") => json(format!(
                "{{\"status\":\"success\",\"data\":[{}]}}",
                self.store.stats().series
            )),
            (Method::GET, "/health") => self.read_api(req).await,
            (Method::GET, "/metrics") => self.metrics(),
            (_, "/internal/force_merge") => {
                let store = self.store.clone();
                match tokio::task::spawn_blocking(move || {
                    store.checkpoint().and_then(|_| store.merge(true))
                })
                .await
                {
                    Ok(Ok(n)) => reply(StatusCode::OK, format!("merged {n}")),
                    Ok(Err(e)) => error_response(&e),
                    Err(e) => reply(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                }
            }
            (_, "/internal/checkpoint") => {
                let store = self.store.clone();
                match tokio::task::spawn_blocking(move || store.checkpoint()).await {
                    Ok(Ok(_)) => reply(StatusCode::OK, "ok"),
                    Ok(Err(e)) => error_response(&e),
                    Err(e) => reply(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                }
            }
            _ => reply(StatusCode::NOT_FOUND, "not found"),
        })
    }
}

pub async fn serve(store: Arc<S>, listen: &str) -> Result<(), String> {
    if store.is_scoped() {
        return Err("scoped installation cannot serve local traffic".into());
    }
    let l = TcpListener::bind(listen)
        .await
        .map_err(|e| format!("bind {listen}: {e}"))?;
    let local_addr = l
        .local_addr()
        .map_err(|e| format!("local address for {listen}: {e}"))?;
    let app = Arc::new(App {
        listen_addr: Some(local_addr),
        ..App::new(store.clone(), store)
    });
    let route = {
        let app = app.clone();
        move |req| app.clone().route(req)
    };
    let result = serve_routes(l, route).await;
    app.inflight.close();
    app.credits.close();
    result
}

#[cfg(unix)]
pub(crate) async fn serve_successor(
    store: Arc<S>,
    listen: std::net::SocketAddr,
) -> Result<(), String> {
    use write_ack::OfflineReader;

    if !store.missing_history().is_empty() {
        return Err("successor inspection requires complete inherited history".into());
    }
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|e| format!("bind {listen}: {e}"))?;
    let app = Arc::new(App::new(store, Arc::new(OfflineReader)));
    serve_routes(listener, move |req| app.clone().route_successor(req)).await
}

#[cfg(unix)]
impl App<write_ack::OfflineReader> {
    async fn route_successor(
        self: Arc<Self>,
        req: Request<hyper::body::Incoming>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        // This closed route set never calls the local write or admin router.
        Ok(match req.uri().path() {
            "/api/v1/write" | "/api/v1/push" | "/internal/checkpoint" | "/internal/force_merge" => {
                reply(
                    StatusCode::FORBIDDEN,
                    "offline successor inspection is read-only",
                )
            }
            _ => self.read_api(req).await,
        })
    }
}

fn reap_finished_connections(conns: &mut tokio::task::JoinSet<()>) -> usize {
    let before = conns.len();
    while conns.try_join_next().is_some() {}
    before - conns.len()
}

async fn serve_routes<F, Fut>(listener: TcpListener, route: F) -> Result<(), String>
where
    F: Fn(Request<hyper::body::Incoming>) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Response<Full<Bytes>>, Infallible>> + Send + 'static,
{
    let local_addr = listener.local_addr().map_err(|e| e.to_string())?;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|e| e.to_string())?;
    eprintln!("hourwing: listening on {local_addr}");
    let mut conns = tokio::task::JoinSet::new();
    loop {
        reap_finished_connections(&mut conns);
        tokio::select! {
            Some(_) = conns.join_next(), if !has_connection_slot(conns.len()) => {}
            acc = listener.accept(), if has_connection_slot(conns.len()) => {
                let (stream, _) = match acc {
                    Ok(x) => x,
                    Err(e) => { eprintln!("hourwing: accept: {e}"); continue; }
                };
                let _ = stream.set_nodelay(true);
                let svc = service_fn(route.clone());
                conns.spawn(async move {
                    let _ = http1::Builder::new()
                        .keep_alive(true)
                        .timer(hyper_util::rt::TokioTimer::new())
                        .header_read_timeout(HEADER_DEADLINE)
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
            _ = term.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    eprintln!("hourwing: stopping");
    // Stop accepting; in-flight requests are abandoned without acknowledgement.
    conns.abort_all();
    Ok(())
}

#[cfg(test)]
mod write_admission_tests {
    use super::*;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    #[test]
    fn one_grant_completes_one_whole_request_and_release_serves_the_next() {
        let credits = Semaphore::new(0);
        let mut first = std::pin::pin!(reserve_write_credits(&credits, 1, 2));
        let mut next = std::pin::pin!(reserve_write_credits(&credits, 1, 2));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(next.as_mut().poll(&mut cx).is_pending());

        // Body 1 + decoded 2 + batch 4. Poll explicitly so a stalled waiter fails immediately.
        credits.add_permits(7);
        let Poll::Ready(Ok((7, held))) = first.as_mut().poll(&mut cx) else {
            panic!("the first request should own all seven credits");
        };
        assert!(next.as_mut().poll(&mut cx).is_pending());
        assert_eq!(credits.available_permits(), 0);
        drop(held);
        let Poll::Ready(Ok((7, held))) = next.as_mut().poll(&mut cx) else {
            panic!("releasing the first request should admit the second");
        };
        drop(held);
        assert_eq!(credits.available_permits(), 7);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn export_nonfinite_values_have_exact_json_tokens() {
        for (value, token) in [
            (f64::NEG_INFINITY, r#""-Infinity""#),
            (f64::INFINITY, r#""Infinity""#),
            (f64::from_bits(0x7ff8_0000_0000_0001), "null"),
            (f64::from_bits(0xfff8_0000_0000_0002), "null"),
            (-0.0, "-0"),
        ] {
            let mut text = String::from("[");
            json_f64(&mut text, value);
            text.push(']');
            assert_eq!(text, format!("[{token}]"));
        }
    }

    #[test]
    fn json_helpers() {
        let mut s = String::new();
        json_str(&mut s, b"a\"b\\c\n\x01");
        assert_eq!(s, r#""a\"b\\c\n\u0001""#);
        let mut s = String::new();
        for v in [1.0, 0.5, 1e21, -0.0, f64::NAN, f64::INFINITY, 1.0 / 3.0] {
            json_f64(&mut s, v);
            s.push(',');
        }
        assert_eq!(
            s,
            "1,0.5,1000000000000000000000,-0,null,\"Infinity\",0.3333333333333333,"
        );
        assert_eq!(parse_time("1.5").unwrap(), 1500);
    }
}

#[cfg(test)]
mod connection_policy_tests {
    use super::*;
    use std::future::pending;
    use std::time::Duration;
    use tokio::time::{sleep, timeout, Instant};

    #[tokio::test(start_paused = true)]
    async fn write_deadline_and_connection_slot_boundaries() {
        assert_eq!(HEADER_DEADLINE, Duration::from_secs(30));
        assert!(has_connection_slot(4095));
        assert!(!has_connection_slot(4096));

        let ready_in_time = async {
            sleep(Duration::from_secs(59)).await;
            42
        };
        assert_eq!(write_body_timeout(ready_in_time).await.unwrap(), 42);
        let start = Instant::now();
        let result = timeout(Duration::from_secs(61), write_body_timeout(pending::<()>()))
            .await
            .expect("the body deadline must fire before the independent watchdog");
        assert!(result.is_err());
        assert!((Duration::from_secs(60)..Duration::from_secs(61)).contains(&start.elapsed()));
    }
}

#[cfg(test)]
mod storage_routes;

#[cfg(test)]
mod connection_reap_tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test(flavor = "current_thread")]
    async fn one_accept_turn_reaps_all_finished_tasks_and_keeps_the_live_one() {
        let mut conns = tokio::task::JoinSet::new();
        let (release, wait) = oneshot::channel();
        conns.spawn(async move { wait.await.unwrap() });
        for _ in 0..2 {
            let (done, finished) = oneshot::channel();
            conns.spawn(async move { done.send(()).unwrap() });
            // On the single-thread executor the sender returns from its task in the same poll.
            finished.await.unwrap();
        }
        assert_eq!(conns.len(), 3);
        let reaped = reap_finished_connections(&mut conns);
        assert_eq!(conns.len(), 1);
        assert_eq!(reaped, 2, "both finished tasks must be counted");
        release.send(()).unwrap();
        conns.join_next().await.unwrap().unwrap();
        assert!(conns.is_empty());
    }
}

#[cfg(test)]
mod owned_query_routes {
    use super::*;
    use hourwing_engine::labels::Label;
    use hourwing_engine::store::StoreConfig;
    use serde_json::{json, Value};
    // Hyper parses real HTTP/1 bytes from a duplex stream and supplies Incoming to App::route.
    pub(super) async fn request<W: WritePath>(
        app: &Arc<App<W>>,
        req: Request<Full<Bytes>>,
    ) -> (StatusCode, Bytes) {
        let (status, _, body) = request_with_headers(app, req).await;
        (status, body)
    }

    pub(super) async fn request_with_headers<W: WritePath>(
        app: &Arc<App<W>>,
        req: Request<Full<Bytes>>,
    ) -> (StatusCode, hyper::HeaderMap, Bytes) {
        let app = app.clone();
        request_route(req, move |req| app.clone().route(req)).await
    }

    pub(super) async fn request_route<F>(
        req: Request<Full<Bytes>>,
        route: impl Fn(Request<hyper::body::Incoming>) -> F + Send + 'static,
    ) -> (StatusCode, hyper::HeaderMap, Bytes)
    where
        F: std::future::Future<Output = Result<Response<Full<Bytes>>, Infallible>> + Send + 'static,
    {
        let (client, server) = tokio::io::duplex(8192);
        let server = tokio::spawn(async move {
            http1::Builder::new()
                .serve_connection(TokioIo::new(server), service_fn(route))
                .await
                .unwrap();
        });
        let (mut tx, conn) = hyper::client::conn::http1::handshake(TokioIo::new(client))
            .await
            .unwrap();
        let client = tokio::spawn(conn);
        let res = tx.send_request(req).await.unwrap();
        let code = res.status();
        let headers = res.headers().clone();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        drop(tx);
        client.await.unwrap().unwrap();
        server.await.unwrap();
        (code, headers, bytes)
    }

    async fn write_sample(app: &Arc<App>, labels: &[Label<'_>], timestamp: i64, value: f64) {
        let (code, body) = post_sample(app, labels, timestamp, value).await;
        println!("WRITE ts={timestamp} value={value} http={}", code.as_u16());
        assert_eq!(code, StatusCode::NO_CONTENT, "{body:?}");
    }

    pub(super) async fn post_sample<W: WritePath>(
        app: &Arc<App<W>>,
        labels: &[Label<'_>],
        timestamp: i64,
        value: f64,
    ) -> (StatusCode, Bytes) {
        let mut raw = Vec::new();
        hourwing_remote::encode_series(
            &mut raw,
            labels,
            &[hourwing_remote::Sample { timestamp, value }],
        );
        let body = hourwing_remote::snappy_compress(&raw);
        let req = Request::post("/api/v1/write")
            .header("host", "hourwing")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .header("x-prometheus-remote-write-version", "0.1.0")
            .body(Full::new(Bytes::from(body)))
            .unwrap();
        request(app, req).await
    }

    async fn get(app: &Arc<App>, uri: &str) -> Bytes {
        let (code, body) = request(
            app,
            Request::get(uri)
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{uri}: {body:?}");
        body
    }

    #[tokio::test]
    async fn owner_aware_query_routes() {
        let td = tempfile::tempdir().unwrap();
        let config = StoreConfig {
            background: false,
            ..StoreConfig::default()
        };
        let store = Arc::new(Store::open(RealFs::default(), td.path(), config).unwrap());
        let app = Arc::new(App::new(store.clone(), store));
        let timestamp = 1_730_000_000_000;
        write_sample(&app, &[(b"__name__", b"m"), (b"job", b"x")], timestamp, 1.0).await;
        write_sample(
            &app,
            &[(b"__name__", b"n"), (b"zone", b"y")],
            timestamp,
            2.0,
        )
        .await;
        get(&app, "/internal/checkpoint").await;
        for (uri, expected) in [
            (
                "/api/v1/series?match%5B%5D=m&match%5B%5D=m",
                json!([{"__name__":"m","job":"x"}]),
            ),
            ("/api/v1/labels", json!(["__name__", "job", "zone"])),
            ("/api/v1/labels?match%5B%5D=m", json!(["__name__", "job"])),
            ("/api/v1/label/__name__/values", json!(["m", "n"])),
            ("/api/v1/label/__name__/values?match%5B%5D=n", json!(["n"])),
        ] {
            let data: Value = serde_json::from_slice(&get(&app, uri).await).unwrap();
            assert_eq!(data, json!({"status":"success","data":expected}), "{uri}");
        }
        let rows: Value =
            serde_json::from_slice(&get(&app, "/api/v1/export?match%5B%5D=m&match%5B%5D=m").await)
                .unwrap();
        assert_eq!(
            rows,
            json!({"metric":{"__name__":"m","job":"x"},"timestamps":[timestamp],"values":[1]})
        );
    }
}
