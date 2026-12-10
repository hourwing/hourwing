//! Ordinary HTTP and private member messages share only the existing read handlers.

use super::net::Session;
use super::protocol::{CallError, Request as MemberRequest, Response as MemberResponse};
use super::{unavailable, Node};
use crate::http::{
    self, error_response, inspection, method_not_allowed, promql, query_ui, remote_read, reply,
    write_ack::Confirmed, App, WritePath, BODY_DEADLINE, S,
};
use bytes::Bytes;
use hourwing::cluster_store::{Member, RawWrite, MAX_RAW_BYTES};
use hourwing::WriteProtocol;
use hourwing_engine::{store::Batch, Error};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::header::{HeaderName, HeaderValue};
use hyper::{HeaderMap, Method, Request, Response, StatusCode, Uri};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::sync::Arc;
use tokio::net::TcpListener;

#[cfg(test)]
mod tests;

type HttpResponse = Response<Full<Bytes>>;

const MAX_MEMBER_CONNECTIONS: usize = 24;
const MAX_FORWARDED_BODY: usize = 1 << 20;
const REPAIR_STATUS_PATH: &str = "/api/v1/status/cluster";
const REQUEST_HEADERS: &[&str] = &[
    "content-encoding",
    "content-type",
    "x-prometheus-use-start-timestamps",
];
const RESPONSE_HEADERS: &[&str] = &[
    "allow",
    "content-encoding",
    "content-type",
    "x-prometheus-remote-read-version",
];

#[derive(Deserialize, Serialize)]
pub(super) struct HttpRequest {
    method: String,
    target: String,
    headers: Vec<(String, Vec<u8>)>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct HttpReply {
    status: u16,
    headers: Vec<(String, Vec<u8>)>,
}

fn pack_headers(headers: &HeaderMap, allowed: &[&str]) -> Vec<(String, Vec<u8>)> {
    headers
        .iter()
        .filter(|(name, _)| allowed.contains(&name.as_str()))
        .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
        .collect()
}

fn unpack_headers(
    fields: Vec<(String, Vec<u8>)>,
    headers: &mut HeaderMap,
    allowed: &[&str],
) -> Result<(), Error> {
    for (name, value) in fields {
        if !allowed.contains(&name.as_str()) {
            return Err(Error::invalid("unexpected forwarded header"));
        }
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| Error::invalid("invalid forwarded header name"))?;
        let value = HeaderValue::from_bytes(&value)
            .map_err(|_| Error::invalid("invalid forwarded header value"))?;
        headers.append(name, value);
    }
    Ok(())
}

impl HttpRequest {
    fn into_http(self, body: Bytes) -> Result<Request<Full<Bytes>>, Error> {
        let method = Method::from_bytes(self.method.as_bytes())
            .map_err(|_| Error::invalid("invalid forwarded method"))?;
        let uri = self
            .target
            .parse::<Uri>()
            .map_err(|_| Error::invalid("invalid forwarded target"))?;
        if uri.scheme().is_some() || uri.authority().is_some() || !known_read_path(uri.path()) {
            return Err(Error::invalid(
                "private read only accepts ordinary read paths",
            ));
        }
        if body.len() > MAX_FORWARDED_BODY {
            return Err(Error::invalid("oversized forwarded read"));
        }
        let mut req = Request::new(Full::new(body));
        *req.method_mut() = method;
        *req.uri_mut() = uri;
        unpack_headers(self.headers, req.headers_mut(), REQUEST_HEADERS)?;
        Ok(req)
    }
}

impl HttpReply {
    fn into_http(self, body: Bytes) -> Result<HttpResponse, Error> {
        let status = StatusCode::from_u16(self.status)
            .map_err(|_| unavailable("invalid forwarded response status"))?;
        let mut response = reply(status, body);
        unpack_headers(self.headers, response.headers_mut(), RESPONSE_HEADERS)?;
        Ok(response)
    }
}

fn known_read_path(path: &str) -> bool {
    inspection::Discovery::from_path(path).is_some()
        || matches!(
            path,
            "/api/v1/query"
                | "/api/v1/query_range"
                | "/api/v1/read"
                | "/api/v1/metadata"
                | "/api/v1/features"
                | "/health"
        )
}

struct Writer(Arc<Node>);

impl WritePath for Writer {
    const MAX_DECODED_BYTES: usize = MAX_RAW_BYTES;
    type Pending = RawWrite;

    fn append(
        &self,
        protocol: WriteProtocol,
        batch: Batch<'_>,
        raw: &[u8],
    ) -> Result<RawWrite, Error> {
        drop(batch);
        Ok(RawWrite {
            protocol,
            payload: Bytes::copy_from_slice(raw),
        })
    }

    async fn confirm(&self, raw: RawWrite) -> Result<Confirmed, Error> {
        let record = self.0.submit(raw).await?;
        Confirmed::with_commit(&record)
    }
}

type ClusterApp = App<Writer, ()>;

pub(super) async fn serve(node: Arc<Node>, listen: &str) -> Result<(), String> {
    let peer_addr = node.config.address(node.member());
    let members = TcpListener::bind(peer_addr)
        .await
        .map_err(|error| format!("bind private member {peer_addr}: {error}"))?;
    let public = TcpListener::bind(listen)
        .await
        .map_err(|error| format!("bind public HTTP {listen}: {error}"))?;
    let app = Arc::new(App::with_store((), Arc::new(Writer(node.clone()))));
    let private = private_listener(members, app.clone());
    let public = http::serve_routes(public, {
        let app = app.clone();
        move |req| app.clone().public(req)
    });
    if node.member() != Member::C {
        tokio::select! {
            result = public => result,
            result = private => result,
            () = node.supervise() => Err("cluster supervisor stopped".into()),
        }
    } else if node.repair.is_some() {
        tokio::select! {
            result = public => result,
            result = private => result,
            () = node.repair_history() => Err("cluster history repair stopped".into()),
        }
    } else {
        tokio::select! {
            result = public => result,
            result = private => result,
        }
    }
}

async fn private_listener(listener: TcpListener, app: Arc<ClusterApp>) -> Result<(), String> {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        while connections.try_join_next().is_some() {}
        tokio::select! {
            _ = connections.join_next(), if connections.len() >= MAX_MEMBER_CONNECTIONS => {}
            accepted = listener.accept(), if connections.len() < MAX_MEMBER_CONNECTIONS => {
                let (stream, address) = accepted.map_err(|e| format!("private member accept: {e}"))?;
                let app = app.clone();
                connections.spawn(async move {
                    let Ok((mut session, sender)) = Session::accept(stream, &app.node().config, address).await
                    else { return };
                    let Ok((operation, body)) = session.request::<MemberRequest>().await else { return };
                    let result = app.member_request(sender, operation, body).await;
                    let (response, body) = result.unwrap_or_else(|error| (
                        MemberResponse::Error { invalid: error.is_invalid(), message: error.to_string() },
                        Bytes::new(),
                    ));
                    let _ = session.respond(&response, &body).await;
                });
            }
        }
    }
}

impl ClusterApp {
    fn node(&self) -> &Arc<Node> {
        &self.writer.0
    }

    async fn public(self: Arc<Self>, req: Request<Incoming>) -> Result<HttpResponse, Infallible> {
        let response = match (req.method(), req.uri().path()) {
            (&Method::POST, "/api/v1/write" | "/api/v1/push") => self.write(req).await,
            (_, "/api/v1/write" | "/api/v1/push") => method_not_allowed("POST"),
            (method, REPAIR_STATUS_PATH) if self.node().repair.is_some() => {
                if *method == Method::GET {
                    match self.node().repair_status().await {
                        Ok(status) => {
                            let mut response = http::json(status);
                            response.headers_mut().insert(
                                hyper::header::CACHE_CONTROL,
                                HeaderValue::from_static("no-store"),
                            );
                            response
                        }
                        Err(error) => error_response(&error),
                    }
                } else {
                    method_not_allowed("GET")
                }
            }
            (_, path) if !known_read_path(path) => reply(StatusCode::NOT_FOUND, "not found"),
            _ => match self.node().coordinator().await {
                Ok(primary) if primary == self.node().member() => self.read_route(req).await,
                Ok(primary) => self.forward_read(primary, req).await,
                Err(error) => error_response(&error),
            },
        };
        Ok(response)
    }

    async fn forward_read(&self, primary: Member, req: Request<Incoming>) -> HttpResponse {
        // Bound forwarding before reading the public body. The real endpoint
        // still applies its own method, header, decoded size and query limits.
        let Ok(_slot) = self.read_slots.try_acquire() else {
            return reply(StatusCode::SERVICE_UNAVAILABLE, "too many forwarded reads");
        };
        let (parts, body) = req.into_parts();
        let target = parts.uri.path_and_query().map_or("/", |part| part.as_str());
        let request = HttpRequest {
            method: parts.method.as_str().to_owned(),
            target: target.to_owned(),
            headers: pack_headers(&parts.headers, REQUEST_HEADERS),
        };
        let body = if parts.method == Method::POST {
            match tokio::time::timeout(
                BODY_DEADLINE,
                Limited::new(body, MAX_FORWARDED_BODY).collect(),
            )
            .await
            {
                Ok(Ok(collected)) => collected.to_bytes(),
                Ok(Err(error)) if error.is::<LengthLimitError>() => {
                    return reply(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "read body exceeds forwarding limit",
                    );
                }
                Ok(Err(error)) => {
                    return reply(StatusCode::BAD_REQUEST, format!("read body: {error}"))
                }
                Err(_) => {
                    return reply(
                        StatusCode::REQUEST_TIMEOUT,
                        "request body not received in time",
                    )
                }
            }
        } else {
            Bytes::new()
        };

        let request = MemberRequest::Read(request);
        let node = self.node();
        let generation = node.history_authority_generation();
        let response = node.call(primary, &request, &body).await;
        match (response, request) {
            (Ok((MemberResponse::Http(head), body)), _) => match head.into_http(body) {
                Ok(response) => {
                    if response.status() == StatusCode::SERVICE_UNAVAILABLE {
                        if let Some(repair) = &node.repair {
                            repair.wake.notify_one();
                        }
                    }
                    response
                }
                Err(error) => {
                    node.invalidate_history_authority(generation).await;
                    error_response(&error)
                }
            },
            (Ok(_), _) => {
                node.invalidate_history_authority(generation).await;
                reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("invalid read reply from {primary:?}"),
                )
            }
            (Err(CallError::Unreachable(_)), MemberRequest::Read(read)) if generation.is_some() => {
                match read.into_http(body) {
                    Ok(req) => self.read_route(req).await,
                    Err(error) => error_response(&error),
                }
            }
            (Err(CallError::Rejected(error)), _) => {
                if !error.is_invalid() {
                    node.invalidate_history_authority(generation).await;
                }
                error_response(&error)
            }
            (Err(error), _) => error_response(&error.into()),
        }
    }

    async fn member_request(
        &self,
        sender: Member,
        request: MemberRequest,
        body: Bytes,
    ) -> Result<(MemberResponse, Bytes), Error> {
        if let MemberRequest::Read(read) = request {
            let node = self.node();
            if node.member() == Member::C || sender == node.member() {
                return Err(Error::invalid(
                    "private read forwarding requires a peer and a coordinator",
                ));
            }
            let response = self.read_route(read.into_http(body)?).await;
            let (parts, body) = response.into_parts();
            let body = body.collect().await.unwrap().to_bytes();
            let head = HttpReply {
                status: parts.status.as_u16(),
                headers: pack_headers(&parts.headers, RESPONSE_HEADERS),
            };
            return Ok((MemberResponse::Http(head), body));
        }
        if let MemberRequest::HistoryBatch(sequence) = request {
            return self.node().history_batch(sender, sequence, body).await;
        }
        let response = self.node().member_operation(sender, request, body).await?;
        Ok((response, Bytes::new()))
    }

    async fn read_route(&self, req: Request<impl http::RequestBody>) -> HttpResponse {
        let method = req.method().clone();
        let path = req.uri().path();
        if let Some(allow) = wrong_method(&method, path) {
            return method_not_allowed(allow);
        }
        if path == "/api/v1/features" {
            return query_ui::features();
        }
        let node = self.node();
        if path == "/api/v1/metadata" {
            let catalogs = match node
                .read_view(|[left, right]| Ok([left.metric_metadata()?, right.metric_metadata()?]))
                .await
            {
                Ok(catalogs) => catalogs,
                Err(error) => return error_response(&error),
            };
            return self.metric_metadata(req, move || Ok(catalogs)).await;
        }
        if path == "/health" {
            return match node.read_view(|_| Ok(())).await {
                Ok(()) => reply(StatusCode::OK, "OK"),
                Err(error) => error_response(&error),
            };
        }
        let stores = match node
            .read_view(|stores| Ok(stores.each_ref().map(S::read_view)))
            .await
        {
            Ok(stores) => stores,
            Err(error) => return error_response(&error),
        };
        if let Some(endpoint) = inspection::Discovery::from_path(path) {
            return self
                .discover(req, endpoint, move |_| Ok(Vec::from(stores)))
                .await;
        }
        match path {
            "/api/v1/query" | "/api/v1/query_range" => {
                promql::clustered(req, self.query_slots.clone(), move || Ok(Vec::from(stores)))
                    .await
            }
            "/api/v1/read" => {
                self.remote_read(req, move |body| remote_read::execute_views(&stores, body))
                    .await
            }
            _ => reply(StatusCode::NOT_FOUND, "not found"),
        }
    }
}

fn wrong_method(method: &Method, path: &str) -> Option<&'static str> {
    if inspection::Discovery::from_path(path).is_some()
        || matches!(path, "/api/v1/query" | "/api/v1/query_range")
    {
        (!matches!(*method, Method::GET | Method::POST)).then_some("GET, POST")
    } else if path == "/api/v1/read" {
        (*method != Method::POST).then_some("POST")
    } else {
        (*method != Method::GET).then_some("GET")
    }
}
