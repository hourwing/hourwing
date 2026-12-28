// SPDX-License-Identifier: Apache-2.0
//! Unified distributed Prometheus HTTP server entry point (M1-G6).

use crate::runtime::{
    first_param, parse_duration_nanos_param, percent_decode, write_trace_tag, ClusterHttpError,
    ClusterRuntime, DiscoveryEndpoint, WriteProtocol, WriteSummary, WRITE_TRACE,
};
use crate::selector::RequestError;
use bytes::Bytes;
use hourwing_remote::snappy_decoded_len;
use hourwing_router::{extract_bearer_token, extract_http_route, ViewerPrivilege};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::json;
use std::convert::Infallible;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

mod otlp;
mod query_slots;
use query_slots::{QuerySlots, SlotTicket, TenantLimitExceeded};

/// Maximum compressed Remote Write request body (`32 MiB`).
pub const MAX_WRITE_BODY_BYTES: usize = 32 << 20;
/// Maximum decompressed Remote Write request body (`64 MiB`).
pub const MAX_WRITE_DECODED_BYTES: usize = 64 << 20;
const MAX_REMOTE_READ_BODY_BYTES: usize = 1 << 20;
const MAX_FORM_BYTES: usize = 64 << 10;
const MAX_EXPORT_FORM_BYTES: usize = 1 << 20;
const MAX_INFLIGHT_WRITES: usize = 256;
const MAX_INFLIGHT_QUERIES: usize = 32;
const MAX_INFLIGHT_INSPECTIONS: usize = 16;
const MAX_CONNECTIONS: usize = 4096;
const WRITE_ADMISSION_DEADLINE: Duration = Duration::from_secs(8);
const BODY_DEADLINE: Duration = Duration::from_secs(60);
const MAX_QUERY_TIMEOUT: Duration = Duration::from_secs(30);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

// Match a single-use connection before the body (and its tag) is available.
#[derive(Clone, Copy)]
struct WriteClientPort(u16);

fn mark_write_connection<B>(req: &mut Request<B>, peer: SocketAddr) {
    if req.method() == Method::POST
        && tracing::event_enabled!(target: WRITE_TRACE, tracing::Level::TRACE)
        && req.uri().path().ends_with("/api/v1/write")
    {
        req.extensions_mut().insert(WriteClientPort(peer.port()));
    }
}

/// Trait alias for HTTP request bodies accepted by [`ClusterHttpApp`].
pub trait ClusterRequestBody:
    hyper::body::Body<Data = Bytes, Error: Into<Box<dyn std::error::Error + Send + Sync>>>
    + Send
    + 'static
{
}

impl<B> ClusterRequestBody for B where
    B: hyper::body::Body<Data = Bytes, Error: Into<Box<dyn std::error::Error + Send + Sync>>>
        + Send
        + 'static
{
}

struct PermittedBytes<P> {
    bytes: crate::memory::QueryOutput,
    _permit: P,
}

impl<P> AsRef<[u8]> for PermittedBytes<P> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

fn attach_permit(bytes: crate::memory::QueryOutput, permit: impl Send + 'static) -> Bytes {
    Bytes::from_owner(PermittedBytes {
        bytes,
        _permit: permit,
    })
}

/// Shared state and admission semaphores for the unified distributed HTTP server.
pub struct ClusterHttpApp {
    runtime: Arc<ClusterRuntime>,
    write_inflight: Arc<Semaphore>,
    write_credits: Arc<Semaphore>,
    query_admission: Arc<Semaphore>,
    query_slots: Arc<QuerySlots>,
    inspection_slots: Arc<Semaphore>,
    read_slots: Arc<Semaphore>,
    listen_addr: Option<SocketAddr>,
}

impl ClusterHttpApp {
    pub fn new(runtime: Arc<ClusterRuntime>) -> Arc<Self> {
        Self::with_listen_addr(runtime, None)
    }

    async fn health(&self) -> Response<Full<Bytes>> {
        let runtime = self.runtime.clone();
        match tokio::task::spawn_blocking(move || runtime.health_check()).await {
            Ok(Ok(())) => plain_reply(StatusCode::OK, "OK"),
            Ok(Err(msg)) => plain_reply(StatusCode::SERVICE_UNAVAILABLE, msg),
            Err(err) => plain_reply(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        }
    }

    async fn readiness(&self) -> Response<Full<Bytes>> {
        let runtime = self.runtime.clone();
        match tokio::task::spawn_blocking(move || runtime.readiness_check()).await {
            Ok(Ok(())) => plain_reply(StatusCode::OK, "OK"),
            Ok(Err(msg)) => plain_reply(StatusCode::SERVICE_UNAVAILABLE, msg),
            Err(err) => plain_reply(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        }
    }

    async fn handle_node_drain(&self, node_id: u64, draining: bool) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent admin requests",
            );
        };
        let rt = Arc::clone(&self.runtime);
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rt.set_node_drain(node_id, draining)
        })
        .await
        {
            Ok(Ok(data)) => {
                let body = json!({ "status": "success", "data": data }).to_string();
                json_bytes_response(StatusCode::OK, body)
            }
            Ok(Err(err)) => json_error_response(&err),
            Err(err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("node drain task: {err}"),
            ),
        }
    }

    async fn handle_node_remove(&self, node_id: u64) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent admin requests",
            );
        };
        let rt = Arc::clone(&self.runtime);
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rt.remove_storage_node(node_id)
        })
        .await
        {
            Ok(Ok(data)) => {
                let body = json!({ "status": "success", "data": data }).to_string();
                json_bytes_response(StatusCode::OK, body)
            }
            Ok(Err(err)) => json_error_response(&err),
            Err(err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("node remove task: {err}"),
            ),
        }
    }

    async fn handle_voter_relocate<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
    ) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent admin requests",
            );
        };
        const MAX_ADMIN_BODY_BYTES: usize = 4096;
        let body = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(req.into_body(), MAX_ADMIN_BODY_BYTES).collect(),
        )
        .await
        {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(e)) if e.is::<LengthLimitError>() => {
                return api_error_json(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "bad_data",
                    "admin request body exceeds 4 KiB",
                );
            }
            Ok(Err(e)) => {
                return api_error_json(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!("read admin request body: {e}"),
                );
            }
            Err(_) => {
                return api_error_json(
                    StatusCode::REQUEST_TIMEOUT,
                    "timeout",
                    "admin request body timed out",
                );
            }
        };
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RelocateBody {
            old_voter: u64,
            new_voter: u64,
            expected_membership_log_id: crate::control_plane::CpLogId,
            expected_voters: std::collections::BTreeSet<u64>,
        }
        let parsed: RelocateBody = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return api_error_json(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!(
                        "invalid relocate payload (expected {{\"old_voter\": N, \"new_voter\": M, \"expected_membership_log_id\": {{\"leader_id\": {{\"term\": T, \"node_id\": L}}, \"index\": I}}, \"expected_voters\": [...]}}): {e}"
                    ),
                );
            }
        };
        let rt = Arc::clone(&self.runtime);
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rt.relocate_voter(
                parsed.old_voter,
                parsed.new_voter,
                Some(parsed.expected_membership_log_id),
                parsed.expected_voters,
            )
        })
        .await
        {
            Ok(Ok(data)) => {
                let body = json!({ "status": "success", "data": data }).to_string();
                json_bytes_response(StatusCode::OK, body)
            }
            Ok(Err(err)) => json_error_response(&err),
            Err(err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("voter relocate task: {err}"),
            ),
        }
    }

    /// Drains a small bounded request body before replying with a fixed HTTP 400 so HTTP/1.1
    /// clients that send headers and a small body in separate TCP segments receive a clean FIN
    /// rather than a kernel TCP RST from unread bytes. Strictly bounded in both size (4 KiB)
    /// and time (2 s); errors are ignored and the V1-disabled rejection has zero side effects.
    async fn drain_bounded_rejected_body<B: ClusterRequestBody>(req: Request<B>) {
        const MAX_REJECT_DRAIN_BYTES: usize = 4096;
        const REJECT_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
        let _ = tokio::time::timeout(
            REJECT_DRAIN_TIMEOUT,
            Limited::new(req.into_body(), MAX_REJECT_DRAIN_BYTES).collect(),
        )
        .await;
    }

    async fn handle_backup_cut<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
    ) -> Response<Full<Bytes>> {
        Self::drain_bounded_rejected_body(req).await;
        api_error_json(
            StatusCode::BAD_REQUEST,
            "bad_data",
            "legacy backup V1 endpoint (/api/v1/cluster/backup/cut) is disabled; use POST /api/v1/cluster/backup/v2/cut",
        )
    }

    async fn handle_backup_cleanup<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
    ) -> Response<Full<Bytes>> {
        Self::drain_bounded_rejected_body(req).await;
        api_error_json(
            StatusCode::BAD_REQUEST,
            "bad_data",
            "legacy backup V1 endpoint (/api/v1/cluster/backup/cleanup) is disabled; use POST /api/v1/cluster/backup/v2/cleanup with attempt and per-node owners",
        )
    }

    async fn handle_backup_cut_v2<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
    ) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent admin requests",
            );
        };
        const MAX_ADMIN_BODY_BYTES: usize = 4096;
        let body = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(req.into_body(), MAX_ADMIN_BODY_BYTES).collect(),
        )
        .await
        {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(e)) if e.is::<LengthLimitError>() => {
                return api_error_json(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "bad_data",
                    "admin request body exceeds 4 KiB",
                );
            }
            Ok(Err(e)) => {
                return api_error_json(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!("read admin request body: {e}"),
                );
            }
            Err(_) => {
                return api_error_json(
                    StatusCode::REQUEST_TIMEOUT,
                    "timeout",
                    "admin request body timed out",
                );
            }
        };
        #[derive(Default, serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct BackupCutV2Body {
            #[serde(default)]
            cut_id: Option<String>,
            #[serde(default)]
            wait_ms: Option<u64>,
        }
        let parsed: BackupCutV2Body = if body.iter().all(|b| b.is_ascii_whitespace()) {
            BackupCutV2Body::default()
        } else {
            match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => {
                    return api_error_json(
                        StatusCode::BAD_REQUEST,
                        "bad_data",
                        &format!(
                            "invalid backup V2 cut payload (expected optional {{\"cut_id\": \"...\", \"wait_ms\": N}}): {e}"
                        ),
                    );
                }
            }
        };
        let rt = Arc::clone(&self.runtime);
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rt.start_online_backup_cut_v2(parsed.cut_id, parsed.wait_ms)
        })
        .await
        {
            Ok(Ok(data)) => {
                let body = json!({ "status": "success", "data": data }).to_string();
                json_bytes_response(StatusCode::OK, body)
            }
            Ok(Err(err)) => json_error_response(&err),
            Err(err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("online backup V2 cut task: {err}"),
            ),
        }
    }

    async fn handle_backup_status_v2<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
    ) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent admin requests",
            );
        };
        let query_attempt = req.uri().query().and_then(|q| {
            form_urlencoded::parse(q.as_bytes())
                .find(|(k, _)| k == "attempt")
                .map(|(_, v)| v.into_owned())
        });
        let attempt = if let Some(a) = query_attempt {
            a
        } else {
            const MAX_ADMIN_BODY_BYTES: usize = 4096;
            let body = match tokio::time::timeout(
                BODY_DEADLINE,
                Limited::new(req.into_body(), MAX_ADMIN_BODY_BYTES).collect(),
            )
            .await
            {
                Ok(Ok(collected)) => collected.to_bytes(),
                Ok(Err(e)) if e.is::<LengthLimitError>() => {
                    return api_error_json(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "bad_data",
                        "admin request body exceeds 4 KiB",
                    );
                }
                Ok(Err(e)) => {
                    return api_error_json(
                        StatusCode::BAD_REQUEST,
                        "bad_data",
                        &format!("read admin request body: {e}"),
                    );
                }
                Err(_) => {
                    return api_error_json(
                        StatusCode::REQUEST_TIMEOUT,
                        "timeout",
                        "admin request body timed out",
                    );
                }
            };
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct BackupStatusV2Body {
                attempt: String,
            }
            match serde_json::from_slice::<BackupStatusV2Body>(&body) {
                Ok(v) => v.attempt,
                Err(e) => {
                    return api_error_json(
                        StatusCode::BAD_REQUEST,
                        "bad_data",
                        &format!("invalid backup V2 status request (expected attempt query param or {{\"attempt\": \"...\"}}): {e}"),
                    );
                }
            }
        };
        let rt = Arc::clone(&self.runtime);
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rt.poll_online_backup_cut_v2(attempt)
        })
        .await
        {
            Ok(Ok(data)) => {
                let body = json!({ "status": "success", "data": data }).to_string();
                json_bytes_response(StatusCode::OK, body)
            }
            Ok(Err(err)) => json_error_response(&err),
            Err(err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("online backup V2 status task: {err}"),
            ),
        }
    }

    async fn handle_backup_cleanup_v2<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
    ) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent admin requests",
            );
        };
        const MAX_ADMIN_BODY_BYTES: usize = 16 * 1024;
        let body = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(req.into_body(), MAX_ADMIN_BODY_BYTES).collect(),
        )
        .await
        {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(e)) if e.is::<LengthLimitError>() => {
                return api_error_json(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "bad_data",
                    "admin request body exceeds 16 KiB",
                );
            }
            Ok(Err(e)) => {
                return api_error_json(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!("read admin request body: {e}"),
                );
            }
            Err(_) => {
                return api_error_json(
                    StatusCode::REQUEST_TIMEOUT,
                    "timeout",
                    "admin request body timed out",
                );
            }
        };
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct BackupCleanupV2Body {
            cut_id: String,
            attempt: String,
            nodes: Vec<crate::runtime::product::backup::BackupCleanupNodeOwner>,
        }
        let parsed: BackupCleanupV2Body = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return api_error_json(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!(
                        "invalid backup V2 cleanup payload (expected {{\"cut_id\", \"attempt\", \"nodes\": [{{\"node_id\", \"nonce\"}}]}}): {e}"
                    ),
                );
            }
        };
        let rt = Arc::clone(&self.runtime);
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rt.cleanup_online_backup_v2(parsed.cut_id, parsed.attempt, parsed.nodes)
        })
        .await
        {
            Ok(Ok(data)) => {
                let body = json!({ "status": "success", "data": data }).to_string();
                json_bytes_response(StatusCode::OK, body)
            }
            Ok(Err(err)) => json_error_response(&err),
            Err(err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("online backup V2 cleanup task: {err}"),
            ),
        }
    }

    async fn cluster_status(&self) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent inspection requests",
            );
        };
        let runtime = self.runtime.clone();
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            serde_json::to_vec(&runtime.cluster_status_json())
                .map_err(|e| format!("encode cluster status: {e}"))
        })
        .await
        {
            Ok(Ok(bytes)) => json_ok_response(bytes),
            Ok(Err(msg)) => api_error_json(StatusCode::INTERNAL_SERVER_ERROR, "internal", &msg),
            Err(err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("cluster status task: {err}"),
            ),
        }
    }

    pub fn with_listen_addr(
        runtime: Arc<ClusterRuntime>,
        listen_addr: Option<SocketAddr>,
    ) -> Arc<Self> {
        let memory = runtime.config().memory;
        Arc::new(Self {
            runtime,
            write_inflight: Arc::new(Semaphore::new(MAX_INFLIGHT_WRITES)),
            write_credits: Arc::new(Semaphore::new(memory.write_bytes())),
            query_admission: Arc::new(Semaphore::new(MAX_INFLIGHT_QUERIES)),
            query_slots: QuerySlots::new(memory.query_slots()),
            inspection_slots: Arc::new(Semaphore::new(MAX_INFLIGHT_INSPECTIONS)),
            read_slots: Arc::new(Semaphore::new(memory.read_slots())),
            listen_addr,
        })
    }

    #[inline]
    pub fn runtime(&self) -> &Arc<ClusterRuntime> {
        &self.runtime
    }

    #[inline]
    pub const fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    /// Handles a single HTTP request in-process (usable directly in tests without TCP sockets or via hyper TCP server).
    pub async fn handle<B: ClusterRequestBody>(
        self: Arc<Self>,
        req: Request<B>,
    ) -> Response<Full<Bytes>> {
        let raw_uri = req
            .uri()
            .path_and_query()
            .map_or_else(|| req.uri().path().to_owned(), |pq| pq.as_str().to_owned());
        let method = req.method().clone();

        // Liveness and readiness are available to unauthenticated probes.
        if method == Method::GET && (raw_uri == "/health" || raw_uri == "/-/healthy") {
            return self.health().await;
        }
        if method == Method::GET && raw_uri == "/-/ready" {
            return self.readiness().await;
        }
        // Normalize `/r/<route_key>/...` prefix (if present) to determine target API path while
        // keeping `raw_uri` intact for downstream 3-channel extraction & conflict checks.
        let has_route_prefix = req.uri().path() == "/r" || req.uri().path().starts_with("/r/");
        let dispatch_path = if has_route_prefix {
            let hdr_pairs = collect_raw_headers(req.headers());
            let borrowed: Vec<(&[u8], &[u8])> = hdr_pairs
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            match extract_http_route(&raw_uri, borrowed) {
                Ok(ext) => ext.canonical_path,
                Err(err) => {
                    let anon = ViewerPrivilege::Tenant {
                        authorized_scopes: &[],
                    };
                    let c_err = ClusterHttpError::new(
                        err.to_client_response(anon).status.code(),
                        "bad_data",
                        err.to_client_response(anon).message,
                        true,
                    );
                    if raw_uri.contains("/api/v1/write") || raw_uri.contains("/api/v1/push") {
                        self.runtime.record_write_request();
                        self.runtime.record_write_rejected();
                        let is_v2 = single_header(req.headers(), header::CONTENT_TYPE)
                            .ok()
                            .and_then(|v| parse_write_protocol(v).ok())
                            == Some(WriteProtocol::V2);
                        let mut r = plain_reply(status_from_u16(c_err.status_code), c_err.message);
                        if is_v2 && r.status().is_client_error() {
                            add_v2_written_headers(&mut r, WriteSummary::default());
                        }
                        return r;
                    }
                    return json_error_response(&c_err);
                }
            }
        } else {
            req.uri().path().to_owned()
        };

        // Node-global health, readiness, telemetry, cluster status, and local admin endpoints
        // must never be exposed under tenant-scoped `/r/<tenant>/...` paths.
        if has_route_prefix
            && (dispatch_path.starts_with("/api/v1/cluster/")
                || matches!(
                    dispatch_path.as_str(),
                    "/health"
                        | "/-/healthy"
                        | "/-/ready"
                        | "/metrics"
                        | "/api/v1/status/cluster"
                        | "/internal/checkpoint"
                        | "/internal/force_merge"
                ))
        {
            return plain_reply(StatusCode::NOT_FOUND, "not found");
        }

        if let Some(action) = parse_cluster_admin_path(&dispatch_path) {
            let allowed_method = match action {
                ClusterAdminAction::BackupStatusV2 => {
                    matches!(method, Method::GET | Method::POST)
                }
                _ => method == Method::POST,
            };
            if !allowed_method {
                return match action {
                    ClusterAdminAction::BackupStatusV2 => method_not_allowed("GET, POST"),
                    _ => method_not_allowed("POST"),
                };
            }
            if let Err(error) = self.runtime.authorize_diagnostics(req.headers()) {
                return json_error_response(&error);
            }
            return match action {
                ClusterAdminAction::SetDrain { node_id, draining } => {
                    self.handle_node_drain(node_id, draining).await
                }
                ClusterAdminAction::RemoveNode { node_id } => {
                    self.handle_node_remove(node_id).await
                }
                ClusterAdminAction::RelocateVoter => self.handle_voter_relocate(req).await,
                ClusterAdminAction::BackupCut => self.handle_backup_cut(req).await,
                ClusterAdminAction::BackupCleanup => self.handle_backup_cleanup(req).await,
                ClusterAdminAction::BackupCutV2 => self.handle_backup_cut_v2(req).await,
                ClusterAdminAction::BackupStatusV2 => self.handle_backup_status_v2(req).await,
                ClusterAdminAction::BackupCleanupV2 => self.handle_backup_cleanup_v2(req).await,
            };
        }

        if method == Method::GET
            && !has_route_prefix
            && matches!(
                dispatch_path.as_str(),
                "/metrics" | "/api/v1/status/cluster"
            )
        {
            if let Err(error) = self.runtime.authorize_diagnostics(req.headers()) {
                return json_error_response(&error);
            }
            return if dispatch_path == "/metrics" {
                self.render_metrics()
            } else {
                self.cluster_status().await
            };
        }

        if !self.runtime.node_role().accepts_client_data() {
            let allowed_on_storage = dispatch_path.starts_with("/api/v1/cluster/")
                || matches!(
                    dispatch_path.as_str(),
                    "/health"
                        | "/-/healthy"
                        | "/-/ready"
                        | "/metrics"
                        | "/api/v1/status/cluster"
                        | "/api/v1/status/cardinality"
                        | "/api/v1/status/tsdb"
                        | "/api/v1/notifications"
                        | "/api/v1/notifications/live"
                );
            if !allowed_on_storage {
                const MSG: &str = "node is running in storage-only role; send client writes and queries to a gateway or all-in-one node";
                if matches!(dispatch_path.as_str(), "/api/v1/write" | "/api/v1/push") {
                    let is_v2 = single_header(req.headers(), header::CONTENT_TYPE)
                        .ok()
                        .and_then(|v| parse_write_protocol(v).ok())
                        == Some(WriteProtocol::V2);
                    let mut resp = plain_reply(StatusCode::FORBIDDEN, MSG);
                    if is_v2 {
                        add_v2_written_headers(&mut resp, WriteSummary::default());
                    }
                    return resp;
                }
                return api_error_json(StatusCode::FORBIDDEN, "forbidden", MSG);
            }
        }

        if let Some(discovery_ep) = parse_discovery_endpoint(&dispatch_path) {
            return self.handle_discovery(req, raw_uri, discovery_ep).await;
        }

        match (method, dispatch_path.as_str()) {
            (Method::POST, "/api/v1/write" | "/api/v1/push") => {
                self.handle_write(req, raw_uri).await
            }
            (_, "/api/v1/write" | "/api/v1/push") => method_not_allowed("POST"),
            (Method::POST, otlp::PATH) => self.handle_otlp(req, raw_uri).await,
            (_, otlp::PATH) => method_not_allowed("POST"),
            (Method::GET | Method::POST, "/api/v1/query_exemplars") => {
                self.handle_query_exemplars(req, raw_uri).await
            }
            (_, "/api/v1/query_exemplars") => method_not_allowed("GET, POST"),
            (Method::GET | Method::POST, "/api/v1/query") => {
                self.handle_promql(req, raw_uri, false).await
            }
            (Method::GET | Method::POST, "/api/v1/query_range") => {
                self.handle_promql(req, raw_uri, true).await
            }
            (_, "/api/v1/query" | "/api/v1/query_range") => method_not_allowed("GET, POST"),
            (Method::GET, "/api/v1/metadata") => self.handle_metadata(req, raw_uri).await,
            (_, "/api/v1/metadata") => method_not_allowed("GET"),
            (Method::POST, "/api/v1/read") => self.handle_remote_read(req, raw_uri).await,
            (_, "/api/v1/read") => method_not_allowed("POST"),
            (Method::GET, "/api/v1/status/cardinality") => {
                self.handle_cardinality_status(req, raw_uri).await
            }
            (_, "/api/v1/status/cardinality") => method_not_allowed("GET"),
            (Method::GET, "/api/v1/status/tsdb") => self.handle_tsdb_status(req, raw_uri).await,
            (_, "/api/v1/status/tsdb") => method_not_allowed("GET"),
            (Method::GET, "/api/v1/series/count") => self.handle_series_count(req, raw_uri).await,
            (Method::GET | Method::POST, "/api/v1/export") => {
                self.handle_export(req, raw_uri).await
            }
            (Method::GET, "/health" | "/-/healthy") => self.health().await,
            (Method::GET, "/-/ready") => self.readiness().await,
            (_, "/internal/checkpoint") if self.runtime.has_local_admin_routes() => {
                let rt = Arc::clone(&self.runtime);
                match tokio::task::spawn_blocking(move || rt.checkpoint_all()).await {
                    Ok(Ok(_)) => plain_reply(StatusCode::OK, "ok"),
                    Ok(Err(e)) => plain_reply(StatusCode::SERVICE_UNAVAILABLE, e),
                    Err(e) => plain_reply(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                }
            }
            (_, "/internal/force_merge") if self.runtime.has_local_admin_routes() => {
                let rt = Arc::clone(&self.runtime);
                match tokio::task::spawn_blocking(move || rt.force_merge_all()).await {
                    Ok(Ok(n)) => plain_reply(StatusCode::OK, format!("merged {n}")),
                    Ok(Err(e)) => plain_reply(StatusCode::SERVICE_UNAVAILABLE, e),
                    Err(e) => plain_reply(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                }
            }
            (Method::GET, "/api/v1/notifications/live") => {
                plain_reply(StatusCode::NO_CONTENT, Bytes::new())
            }
            (Method::GET, "/api/v1/notifications") => {
                json_ok_response(b"{\"status\":\"success\",\"data\":[]}".to_vec())
            }
            _ => plain_reply(StatusCode::NOT_FOUND, "not found"),
        }
    }

    fn render_metrics(&self) -> Response<Full<Bytes>> {
        let m = self.runtime.metrics_snapshot();
        let mut out = String::new();
        let role = self.runtime.node_role().as_str();
        let node_id = self.runtime.product_node_id().unwrap_or(0);
        let _ = writeln!(out, "# TYPE hourwing_node_info gauge");
        let _ = writeln!(
            out,
            "hourwing_node_info{{role=\"{role}\",allocator=\"{}\",node=\"{node_id}\"}} 1",
            crate::ALLOCATOR_NAME
        );
        let _ = writeln!(out, "# TYPE hourwing_uptime_seconds gauge");
        let _ = writeln!(
            out,
            "hourwing_uptime_seconds {}",
            self.runtime.uptime_seconds()
        );
        let _ = writeln!(out, "# TYPE hourwing_self_monitoring_enabled gauge");
        let _ = writeln!(
            out,
            "hourwing_self_monitoring_enabled {}",
            u8::from(self.runtime.self_monitoring_config().enabled)
        );
        if let Some(bytes) = ClusterRuntime::process_resident_memory_bytes() {
            let _ = writeln!(out, "# TYPE process_resident_memory_bytes gauge");
            let _ = writeln!(out, "process_resident_memory_bytes {bytes}");
        }
        let _ = writeln!(out, "# TYPE hourwing_host_vcpus gauge");
        let _ = writeln!(out, "hourwing_host_vcpus {}", ClusterRuntime::host_vcpus());
        if let Some(mem) = ClusterRuntime::host_memory_total_bytes() {
            let _ = writeln!(out, "# TYPE hourwing_host_memory_total_bytes gauge");
            let _ = writeln!(out, "hourwing_host_memory_total_bytes {mem}");
        }
        for (name, val) in [
            ("write_requests", m.write_requests),
            ("write_errors", m.write_errors),
            ("write_rejected", m.write_rejected),
            ("samples_ingested", m.samples_ingested),
            ("query_requests", m.query_requests),
            ("query_errors", m.query_errors),
            ("pushdown_queries_executed", m.pushdown_queries_executed),
            ("fallback_queries_executed", m.fallback_queries_executed),
            ("cluster_nodes", self.runtime.node_count() as u64),
            ("cluster_tablets", u64::from(self.runtime.tablet_count())),
        ] {
            let _ = writeln!(out, "hourwing_{name} {val}\ncdb_{name} {val}");
        }
        let _ = writeln!(out, "# TYPE hourwing_storage_rate_queries_total counter");
        let _ = writeln!(
            out,
            "hourwing_storage_rate_queries_total {}",
            m.storage_rate_queries
        );
        let _ = writeln!(out, "# TYPE hourwing_storage_window_queries_total counter");
        let _ = writeln!(
            out,
            "hourwing_storage_window_queries_total {}",
            m.storage_window_queries
        );
        let _ = writeln!(out, "# TYPE hourwing_storage_poisoned gauge");
        let _ = writeln!(
            out,
            "hourwing_storage_poisoned {}",
            u8::from(self.runtime.is_storage_poisoned())
        );
        self.runtime.config().memory.append_metrics(&mut out);
        self.runtime.query_memory.append_metrics(&mut out);
        self.query_slots.append_metrics(&mut out);
        let _ = writeln!(out, "# TYPE hourwing_promql_cancelled_total counter");
        let _ = writeln!(out, "hourwing_promql_cancelled_total {}", m.query_cancelled);
        let _ = writeln!(
            out,
            "# TYPE hourwing_storage_read_cancelled_pre_dispatch_total counter"
        );
        let _ = writeln!(
            out,
            "hourwing_storage_read_cancelled_pre_dispatch_total {}",
            m.storage_read_cancelled_pre_dispatch
        );
        let _ = writeln!(
            out,
            "# TYPE hourwing_storage_read_cancelled_in_scan_total counter"
        );
        let _ = writeln!(
            out,
            "hourwing_storage_read_cancelled_in_scan_total {}",
            m.storage_read_cancelled_in_scan
        );
        self.runtime.append_exemplar_metrics(&mut out);
        crate::peer_tls::append_metrics(&mut out);
        self.runtime.append_product_maintenance_metrics(&mut out);
        self.runtime.append_backup_v2_metrics(&mut out);
        crate::latency::append(&mut out);
        let mut resp = plain_reply(StatusCode::OK, out);
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        );
        resp
    }

    async fn handle_write<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
    ) -> Response<Full<Bytes>> {
        let _elapsed = crate::latency::WRITE.timer();
        self.runtime.record_write_request();
        let headers = req.headers();
        if !single_header(headers, header::CONTENT_ENCODING)
            .is_ok_and(|val| val.is_none_or(|v| v.trim().eq_ignore_ascii_case("snappy")))
        {
            self.runtime.record_write_rejected();
            let mut resp = plain_reply(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "remote write requires Snappy block encoding",
            );
            resp.headers_mut()
                .insert(header::ACCEPT_ENCODING, HeaderValue::from_static("snappy"));
            return resp;
        }

        let protocol = match single_header(headers, header::CONTENT_TYPE)
            .map_err(|()| "remote write requires a single valid Content-Type")
            .and_then(parse_write_protocol)
        {
            Ok(p) => p,
            Err(msg) => {
                self.runtime.record_write_rejected();
                let mut resp = plain_reply(StatusCode::UNSUPPORTED_MEDIA_TYPE, msg);
                resp.headers_mut().insert(
                    header::ACCEPT,
                    HeaderValue::from_static(
                        "application/x-protobuf, application/x-protobuf;proto=prometheus.WriteRequest, application/x-protobuf;proto=io.prometheus.write.v2.Request",
                    ),
                );
                return resp;
            }
        };

        let mut resp = self.handle_write_body(req, raw_uri, protocol).await;
        if protocol == WriteProtocol::V2
            && resp.status().is_client_error()
            && !resp
                .headers()
                .contains_key("x-prometheus-remote-write-samples-written")
        {
            add_v2_written_headers(&mut resp, WriteSummary::default());
        }
        resp
    }

    async fn handle_write_body<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
        protocol: WriteProtocol,
    ) -> Response<Full<Bytes>> {
        let declared = req
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok());
        if declared.is_some_and(|n| n > MAX_WRITE_BODY_BYTES) {
            self.runtime.record_write_rejected();
            return plain_reply(StatusCode::PAYLOAD_TOO_LARGE, "body too large");
        }

        let want = declared.unwrap_or(MAX_WRITE_BODY_BYTES).max(1);
        let cost = (want
            + MAX_WRITE_DECODED_BYTES.min(want.saturating_mul(16).max(1 << 20))
            + want.saturating_mul(4))
        .min(self.runtime.config().memory.write_bytes());
        let trace = req.extensions().get::<WriteClientPort>().map(|port| {
            tracing::trace!(target: WRITE_TRACE, parent: None,
                client_port = port.0, listen_port = self.listen_addr.map(|addr| addr.port()),
                budget_ms = WRITE_ADMISSION_DEADLINE.as_millis() as u64, "write admission");
            (port.0, Instant::now())
        });
        let admission = tokio::time::timeout(WRITE_ADMISSION_DEADLINE, async {
            let slot = self.write_inflight.clone().acquire_owned().await?;
            let credits = self
                .write_credits
                .clone()
                .acquire_many_owned(cost as u32)
                .await?;
            Ok::<_, tokio::sync::AcquireError>((slot, credits))
        })
        .await;
        let permits = match admission {
            Ok(Ok(permits)) => permits,
            Ok(Err(_)) => return plain_reply(StatusCode::SERVICE_UNAVAILABLE, "shutting down"),
            Err(_) => {
                self.runtime.record_write_error();
                return plain_reply(StatusCode::SERVICE_UNAVAILABLE, "write admission timed out");
            }
        };

        let admitted = trace.map(|(client_port, started)| {
            let now = Instant::now();
            tracing::trace!(target: WRITE_TRACE, parent: None, client_port,
                admission_us = now.duration_since(started).as_micros() as u64,
                "write admitted");
            (client_port, now)
        });
        let raw_headers = collect_raw_headers(req.headers());
        let body = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(req.into_body(), MAX_WRITE_BODY_BYTES).collect(),
        )
        .await
        {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(e)) => {
                self.runtime.record_write_rejected();
                return plain_reply(StatusCode::BAD_REQUEST, format!("read body: {e}"));
            }
            Err(_) => {
                self.runtime.record_write_rejected();
                return plain_reply(
                    StatusCode::REQUEST_TIMEOUT,
                    "request body not received in time",
                );
            }
        };

        let decoded_len = match snappy_decoded_len(&body) {
            Ok(n) if n <= MAX_WRITE_DECODED_BYTES => n,
            Ok(_) => {
                self.runtime.record_write_rejected();
                return plain_reply(StatusCode::PAYLOAD_TOO_LARGE, "decoded body too large");
            }
            Err(e) => {
                self.runtime.record_write_rejected();
                return plain_reply(StatusCode::BAD_REQUEST, e.to_string());
            }
        };

        let reserved_decoded = cost.saturating_sub(want);
        if decoded_len > reserved_decoded {
            self.runtime.record_write_rejected();
            return plain_reply(
                StatusCode::PAYLOAD_TOO_LARGE,
                "decoded body larger than 16x its compressed size",
            );
        }

        let rt = Arc::clone(&self.runtime);
        let queued = admitted.map(|(client_port, admitted)| {
            tracing::trace!(target: WRITE_TRACE, parent: None, client_port,
                body_us = admitted.elapsed().as_micros() as u64,
                "write queued");
            (client_port, Instant::now())
        });
        let task_res =
            tokio::task::spawn_blocking(move || -> Result<WriteSummary, ClusterHttpError> {
                // The blocking job can outlive its HTTP connection.
                let _permits = permits;
                if let Some((client_port, queued)) = queued {
                    tracing::trace!(target: WRITE_TRACE, parent: None,
                        client_port, blocking_queue_us = queued.elapsed().as_micros() as u64,
                        tag = write_trace_tag(&body),
                        "write started");
                }
                let mut decompressed = Vec::new();
                hourwing_remote::snappy_decompress(
                    &body,
                    MAX_WRITE_DECODED_BYTES,
                    &mut decompressed,
                )
                .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;
                let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                    .iter()
                    .map(|(k, v)| (k.as_slice(), v.as_slice()))
                    .collect();
                rt.ingest_remote_write(&raw_uri, &borrowed_hdrs, protocol, &body, &decompressed)
            })
            .await;

        if let Some((client_port, queued)) = queued {
            tracing::trace!(target: WRITE_TRACE, parent: None, client_port,
                task_us = queued.elapsed().as_micros() as u64,
                status = match &task_res { Ok(Ok(_)) => 204, Ok(Err(e)) => e.status_code, Err(_) => 500 },
                "write result");
        }
        match task_res {
            Ok(Ok(written)) => {
                let mut resp = plain_reply(StatusCode::NO_CONTENT, Bytes::new());
                if protocol == WriteProtocol::V2 {
                    add_v2_written_headers(&mut resp, written);
                }
                resp
            }
            Ok(Err(err)) => {
                if err.is_client_rejection {
                    self.runtime.record_write_rejected();
                } else {
                    self.runtime.record_write_error();
                }
                let mut response = plain_reply(status_from_u16(err.status_code), err.message);
                if protocol == WriteProtocol::V2 && err.status_code == 429 {
                    add_v2_written_headers(&mut response, err.written);
                }
                response
            }
            Err(join_err) => {
                self.runtime.record_write_error();
                plain_reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("ingest task: {join_err}"),
                )
            }
        }
    }

    async fn handle_promql<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
        is_range: bool,
    ) -> Response<Full<Bytes>> {
        let _elapsed = crate::latency::QUERY.timer();
        self.runtime.record_query_request();
        let Ok(admission) = Arc::clone(&self.query_admission).try_acquire_owned() else {
            self.runtime.record_query_error();
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent PromQL queries",
            );
        };

        let use_start_timestamps = match req
            .headers()
            .get("x-prometheus-use-start-timestamps")
            .map(|h| h.as_bytes())
        {
            None | Some(b"" | b"1" | b"t" | b"T" | b"true" | b"True" | b"TRUE") => true,
            Some(b"0" | b"f" | b"F" | b"false" | b"False" | b"FALSE") => false,
            Some(raw) => {
                let raw_str = String::from_utf8_lossy(raw);
                return api_error_json(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!(
                        "error parsing X-Prometheus-Use-Start-Timestamps header: strconv.ParseBool: parsing {raw_str:?}: invalid syntax"
                    ),
                );
            }
        };

        let is_post = *req.method() == Method::POST;
        let raw_headers = collect_raw_headers(req.headers());
        let slots = self.query_slots.clone();
        let (tenant, scope) = {
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            let anon_viewer = ViewerPrivilege::Tenant {
                authorized_scopes: &[],
            };
            let extracted = match extract_http_route(&raw_uri, borrowed_hdrs.iter().copied()) {
                Ok(ext) => ext,
                Err(err) => {
                    return json_error_response(&ClusterHttpError::from_client_error(
                        err.to_client_response(anon_viewer),
                    ));
                }
            };
            if let Err(err) = extract_bearer_token(borrowed_hdrs.iter().copied()) {
                return json_error_response(&ClusterHttpError::from_client_error(
                    err.to_client_response(anon_viewer),
                ));
            }
            match extracted.route_key {
                Some(rk) => (
                    slots.tenant_id(Some(rk.namespace())),
                    slots.scope_id(Some(rk.as_str())),
                ),
                None => (0, 0),
            }
        };
        // For POST requests, reserve a non-evicting body-reading slot before
        // awaiting the form body so slow POST floods cannot bypass tenant caps
        // or displace validated queued siblings. GET requests have no body to
        // read and validate parameters before touching QuerySlots.
        let reservation = if is_post {
            match slots.reserve_reading(tenant, scope) {
                Ok(reservation) => Some(reservation),
                Err(TenantLimitExceeded) => {
                    return json_error_response(&ClusterHttpError::too_many_requests(
                        "too many concurrent PromQL queries for tenant",
                    ));
                }
            }
        } else {
            None
        };
        let params = match read_urlencoded_form(req).await {
            Ok(p) => p,
            Err(resp) => return resp,
        };

        let timeout = match parse_duration_nanos_param(&params, "timeout") {
            Ok(Some(ns)) if ns > 0 => Duration::from_nanos(ns as u64).min(MAX_QUERY_TIMEOUT),
            Ok(Some(_)) => {
                return json_error_response(&ClusterHttpError::parameter(
                    "timeout",
                    "timeout must be positive",
                ))
            }
            Ok(None) => MAX_QUERY_TIMEOUT,
            Err(e) => return json_error_response(&e),
        };
        let prepared = match crate::runtime::prepare_promql_query(&params, is_range) {
            Ok(prepared) => prepared,
            Err(err) => return json_error_response(&err),
        };

        let started = Instant::now();
        let deadline = started + timeout;
        // Smaller machines queue a bounded number of queries under the caller's deadline.
        // A cancelled worker signals cancellation cooperatively and keeps its permit until exit.
        let key = slots.key(&raw_uri, &raw_headers, &params, is_range);
        let ticket = match reservation {
            Some(reservation) => slots.enqueue_reserved(reservation, key),
            None => match slots.try_acquire_or_enqueue_scoped(tenant, scope, key) {
                Ok(ticket) => ticket,
                Err(TenantLimitExceeded) => {
                    return json_error_response(&ClusterHttpError::too_many_requests(
                        "too many concurrent PromQL queries for tenant",
                    ));
                }
            },
        };
        let permit = match ticket {
            SlotTicket::Ready(permit) => permit,
            SlotTicket::Queued(rx) => match tokio::time::timeout_at(deadline.into(), rx).await {
                Ok(Ok(permit)) => permit,
                Ok(Err(_)) => {
                    return json_error_response(&ClusterHttpError::too_many_requests(
                        "too many concurrent PromQL queries for tenant",
                    ));
                }
                Err(_) => {
                    self.runtime.record_query_error();
                    return json_error_response(&ClusterHttpError::timeout());
                }
            },
        };
        let rt = Arc::clone(&self.runtime);
        let cancel = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancel), Arc::clone(&self.runtime));
        let worker_cancel = Arc::clone(&cancel);

        let worker = tokio::task::spawn_blocking(move || {
            let _admission = admission;
            let executing = Instant::now();
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.retry_during_handoff_with_cancel(Some(deadline), Some(&worker_cancel), || {
                rt.promql_response_prepared(
                    &raw_uri,
                    &borrowed_hdrs,
                    &params,
                    &prepared,
                    use_start_timestamps,
                    started,
                    deadline,
                    &worker_cancel,
                )
            })
            .map(|(bytes, _)| {
                slots.observe(key, is_range, bytes.as_ref().len(), executing.elapsed());
                attach_permit(bytes, permit)
            })
        });

        let result = tokio::time::timeout_at(deadline.into(), worker).await;
        if result.is_ok() {
            cancel_guard.disarm();
        } else {
            drop(cancel_guard);
        }

        match result {
            Ok(Ok(Ok(bytes))) => json_bytes_response(StatusCode::OK, bytes),
            Ok(Ok(Err(err))) => {
                if !err.is_client_rejection {
                    self.runtime.record_query_error();
                }
                json_error_response(&err)
            }
            Ok(Err(join_err)) => {
                self.runtime.record_query_error();
                api_error_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    &format!("query task: {join_err}"),
                )
            }
            Err(_) => {
                self.runtime.record_query_error();
                json_error_response(&ClusterHttpError::timeout())
            }
        }
    }

    async fn handle_discovery<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
        endpoint: DiscoveryEndpoint,
    ) -> Response<Full<Bytes>> {
        if !matches!(*req.method(), Method::GET | Method::POST) {
            return method_not_allowed("GET, POST");
        }
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent inspection requests",
            );
        };
        let raw_headers = collect_raw_headers(req.headers());
        let params = match read_urlencoded_form(req).await {
            Ok(p) => p,
            Err(resp) => return resp,
        };
        let rt = Arc::clone(&self.runtime);
        let res = tokio::task::spawn_blocking(move || {
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.retry_during_handoff(None, || {
                rt.discovery_response(&raw_uri, &borrowed_hdrs, &params, endpoint.clone())
            })
            .map(|(bytes, _)| attach_permit(bytes, permit))
        })
        .await;

        match res {
            Ok(Ok(bytes)) => json_bytes_response(StatusCode::OK, bytes),
            Ok(Err(err)) => json_error_response(&err),
            Err(join_err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("inspection task: {join_err}"),
            ),
        }
    }

    async fn handle_metadata<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
    ) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.read_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent read requests",
            );
        };
        let raw_headers = collect_raw_headers(req.headers());
        let query_params: Vec<(String, String)> = req
            .uri()
            .query()
            .map(|q| form_urlencoded::parse(q.as_bytes()).into_owned().collect())
            .unwrap_or_default();
        let rt = Arc::clone(&self.runtime);
        let res = tokio::task::spawn_blocking(move || {
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.metadata_response(&raw_uri, &borrowed_hdrs, &query_params)
                .map(|(bytes, _)| attach_permit(bytes, permit))
        })
        .await;

        match res {
            Ok(Ok(bytes)) => json_bytes_response(StatusCode::OK, bytes),
            Ok(Err(err)) => json_error_response(&err),
            Err(join_err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("metadata task: {join_err}"),
            ),
        }
    }

    async fn handle_remote_read<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
    ) -> Response<Full<Bytes>> {
        let headers = req.headers();
        if headers.get(header::CONTENT_ENCODING).is_some_and(|v| {
            !v.to_str()
                .is_ok_and(|s| s.trim().eq_ignore_ascii_case("snappy"))
        }) {
            return plain_text_error(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "remote read requires Snappy block encoding",
            );
        }
        if headers.get(header::CONTENT_TYPE).is_some_and(|v| {
            !v.to_str().is_ok_and(|s| {
                s.split(';')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .eq_ignore_ascii_case("application/x-protobuf")
            })
        }) {
            return plain_text_error(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "remote read requires application/x-protobuf",
            );
        }

        let Ok(permit) = Arc::clone(&self.read_slots).try_acquire_owned() else {
            return plain_text_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "too many concurrent read requests",
            );
        };
        let raw_headers = collect_raw_headers(headers);
        let body = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(req.into_body(), MAX_REMOTE_READ_BODY_BYTES).collect(),
        )
        .await
        {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(e)) if e.is::<LengthLimitError>() => {
                return plain_text_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "remote read compressed body exceeds 1 MiB",
                );
            }
            Ok(Err(e)) => {
                return plain_text_error(StatusCode::BAD_REQUEST, format!("read body: {e}"))
            }
            Err(_) => {
                return plain_text_error(
                    StatusCode::REQUEST_TIMEOUT,
                    "request body not received in time",
                )
            }
        };

        let rt = Arc::clone(&self.runtime);
        let res = tokio::task::spawn_blocking(move || {
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.retry_during_handoff(None, || {
                rt.remote_read_response(&raw_uri, &borrowed_hdrs, &body)
            })
            .map(|(bytes, _)| attach_permit(bytes, permit))
        })
        .await;

        match res {
            Ok(Ok(bytes)) => {
                let mut resp = plain_reply(StatusCode::OK, bytes);
                let hdrs = resp.headers_mut();
                hdrs.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/x-protobuf"),
                );
                hdrs.insert(header::CONTENT_ENCODING, HeaderValue::from_static("snappy"));
                hdrs.insert(
                    "x-prometheus-remote-read-version",
                    HeaderValue::from_static("0.1.0"),
                );
                resp
            }
            Ok(Err(err)) => plain_text_error(status_from_u16(err.status_code), err.message),
            Err(join_err) => plain_text_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("remote read task: {join_err}"),
            ),
        }
    }

    async fn handle_cardinality_status<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
    ) -> Response<Full<Bytes>> {
        let raw_headers = collect_raw_headers(req.headers());
        let is_global = {
            let borrowed_preview: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            match extract_http_route(&raw_uri, borrowed_preview.iter().copied()) {
                Ok(ext) => ext.route_key.is_none(),
                Err(err) => {
                    let anon = ViewerPrivilege::Tenant {
                        authorized_scopes: &[],
                    };
                    return json_error_response(&ClusterHttpError::from_client_error(
                        err.to_client_response(anon),
                    ));
                }
            }
        };
        if is_global {
            if let Err(error) = self.runtime.authorize_diagnostics(req.headers()) {
                return json_error_response(&error);
            }
        }
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent inspection requests",
            );
        };
        let params: Vec<(String, String)> = req
            .uri()
            .query()
            .map(|q| form_urlencoded::parse(q.as_bytes()).into_owned().collect())
            .unwrap_or_default();
        let rt = Arc::clone(&self.runtime);
        let cancel = crate::peer_rpc::StreamCancel::new();
        struct CancelOnDrop(Arc<crate::peer_rpc::StreamCancel>);
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                self.0.trigger();
            }
        }
        let _cancel_guard = CancelOnDrop(Arc::clone(&cancel));
        let res = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.execute_cardinality_status_with_cancel(
                &raw_uri,
                &borrowed_hdrs,
                &params,
                Some(&cancel),
            )
        })
        .await;

        match res {
            Ok(Ok(bytes)) => json_ok_response(bytes),
            Ok(Err(err)) => json_error_response(&err),
            Err(join_err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("cardinality status task: {join_err}"),
            ),
        }
    }

    async fn handle_tsdb_status<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
    ) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent inspection requests",
            );
        };
        let raw_headers = collect_raw_headers(req.headers());
        let params = match read_urlencoded_form(req).await {
            Ok(p) => p,
            Err(resp) => return resp,
        };
        let rt = Arc::clone(&self.runtime);
        let res = tokio::task::spawn_blocking(move || {
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.retry_during_handoff(None, || {
                rt.tsdb_status_response(&raw_uri, &borrowed_hdrs, &params)
            })
            .map(|(bytes, _)| attach_permit(bytes, permit))
        })
        .await;

        match res {
            Ok(Ok(bytes)) => json_bytes_response(StatusCode::OK, bytes),
            Ok(Err(err)) => json_error_response(&err),
            Err(join_err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("status task: {join_err}"),
            ),
        }
    }

    async fn handle_series_count<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
    ) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.inspection_slots).try_acquire_owned() else {
            return api_error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent inspection requests",
            );
        };
        let raw_headers = collect_raw_headers(req.headers());
        let rt = Arc::clone(&self.runtime);
        let worker = tokio::task::spawn_blocking(move || {
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.retry_during_handoff(None, || rt.series_count_response(&raw_uri, &borrowed_hdrs))
                .map(|(bytes, _)| attach_permit(bytes, permit))
        });

        match tokio::time::timeout(MAX_QUERY_TIMEOUT, worker).await {
            Ok(Ok(Ok(bytes))) => json_bytes_response(StatusCode::OK, bytes),
            Ok(Ok(Err(err))) => json_error_response(&err),
            Ok(Err(join_err)) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("series count task: {join_err}"),
            ),
            Err(_) => json_error_response(&ClusterHttpError::timeout()),
        }
    }

    async fn handle_export<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
    ) -> Response<Full<Bytes>> {
        let Ok(permit) = Arc::clone(&self.read_slots).try_acquire_owned() else {
            return plain_reply(
                StatusCode::SERVICE_UNAVAILABLE,
                "too many concurrent read requests",
            );
        };
        let raw_headers = collect_raw_headers(req.headers());
        let mut params: Vec<(String, String)> = req
            .uri()
            .query()
            .map(|q| form_urlencoded::parse(q.as_bytes()).into_owned().collect())
            .unwrap_or_default();
        if req.method() == Method::POST {
            match tokio::time::timeout(
                BODY_DEADLINE,
                Limited::new(req.into_body(), MAX_EXPORT_FORM_BYTES).collect(),
            )
            .await
            {
                Ok(Ok(collected)) => {
                    let b = collected.to_bytes();
                    params.extend(form_urlencoded::parse(&b).into_owned());
                }
                Ok(Err(e)) if e.is::<LengthLimitError>() => {
                    return plain_reply(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "export form body exceeds 1 MiB",
                    );
                }
                Ok(Err(e)) => {
                    return plain_reply(StatusCode::BAD_REQUEST, format!("read body: {e}"));
                }
                Err(_) => {
                    return plain_reply(
                        StatusCode::REQUEST_TIMEOUT,
                        "request body not received in time",
                    );
                }
            }
        }
        let rt = Arc::clone(&self.runtime);
        let worker = tokio::task::spawn_blocking(move || {
            let borrowed_hdrs: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.retry_during_handoff(None, || {
                rt.export_response(&raw_uri, &borrowed_hdrs, &params)
            })
            .map(|(bytes, _)| attach_permit(bytes, permit))
        });

        match tokio::time::timeout(MAX_QUERY_TIMEOUT, worker).await {
            Ok(Ok(Ok(bytes))) => json_bytes_response(StatusCode::OK, bytes),
            Ok(Ok(Err(err))) => plain_reply(status_from_u16(err.status_code), err.message),
            Ok(Err(join_err)) => {
                plain_reply(StatusCode::INTERNAL_SERVER_ERROR, join_err.to_string())
            }
            Err(_) => plain_reply(StatusCode::SERVICE_UNAVAILABLE, "export timed out"),
        }
    }
}

/// Convenience in-process request router for integration tests and embedded harnesses.
pub async fn handle_http_request<B: ClusterRequestBody>(
    runtime: Arc<ClusterRuntime>,
    req: Request<B>,
) -> Response<Full<Bytes>> {
    ClusterHttpApp::new(runtime).handle(req).await
}

/// Resolves `listen` and refuses any address on which the runtime's policy may not serve clients.
pub(crate) async fn client_listener_addrs(
    runtime: &ClusterRuntime,
    listen: &str,
) -> Result<Vec<SocketAddr>, String> {
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host(listen)
        .await
        .map_err(|e| format!("bind {listen}: {e}"))?
        .collect();
    for &addr in &addrs {
        runtime.config().check_client_listener(addr)?;
    }
    Ok(addrs)
}

/// Binds `listen`, logs `HTTP API listening addr=<local_addr>`, serves HTTP/1.1 keep-alive
/// requests across the distributed `ClusterRuntime`, and exits cleanly on `SIGTERM` or `SIGINT`.
pub async fn serve_cluster_http(runtime: Arc<ClusterRuntime>, listen: &str) -> Result<(), String> {
    serve_cluster_http_with_handoff(runtime, listen, || async {}).await
}

static SUPERVISOR_STOP: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// A supervised process runs exactly one HTTP server. EOF on its private control
/// pipe uses the same drain and leadership handoff as a termination signal.
pub fn stop_supervised_server() {
    SUPERVISOR_STOP.notify_one();
}

/// Like [`serve_cluster_http`], and runs `handoff` while in-flight requests drain after a stop
/// signal.
pub(crate) async fn serve_cluster_http_with_handoff<F, Fut>(
    runtime: Arc<ClusterRuntime>,
    listen: &str,
    handoff: F,
) -> Result<(), String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let addrs = client_listener_addrs(&runtime, listen).await?;
    let listener = TcpListener::bind(&addrs[..])
        .await
        .map_err(|e| format!("bind {listen}: {e}"))?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("local address for {listen}: {e}"))?;
    let app = ClusterHttpApp::with_listen_addr(runtime, Some(local_addr));

    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|e| e.to_string())?;

    tracing::info!(addr = %local_addr, "HTTP API listening");
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut conns = tokio::task::JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}

        #[cfg(unix)]
        tokio::select! {
            Some(_) = conns.join_next(), if conns.len() >= MAX_CONNECTIONS => {}
            acc = listener.accept(), if conns.len() < MAX_CONNECTIONS => {
                let (stream, peer) = match acc {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::warn!(error = %e, "HTTP accept failed");
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let conn_app = Arc::clone(&app);
                let mut conn_shutdown = shutdown_rx.clone();
                let svc = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                    mark_write_connection(&mut req, peer);
                    let a = Arc::clone(&conn_app);
                    async move { Ok::<_, Infallible>(a.handle(req).await) }
                });
                conns.spawn(async move {
                    let conn = http1::Builder::new()
                        .keep_alive(true)
                        .timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(30))
                        .serve_connection(TokioIo::new(stream), svc);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = &mut conn => {}
                        _ = conn_shutdown.changed() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
            _ = sigterm.recv() => break,
            _ = SUPERVISOR_STOP.notified() => break,
            _ = tokio::signal::ctrl_c() => break,
        }

        #[cfg(not(unix))]
        tokio::select! {
            Some(_) = conns.join_next(), if conns.len() >= MAX_CONNECTIONS => {}
            acc = listener.accept(), if conns.len() < MAX_CONNECTIONS => {
                let (stream, peer) = match acc {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::warn!(error = %e, "HTTP accept failed");
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let conn_app = Arc::clone(&app);
                let mut conn_shutdown = shutdown_rx.clone();
                let svc = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                    mark_write_connection(&mut req, peer);
                    let a = Arc::clone(&conn_app);
                    async move { Ok::<_, Infallible>(a.handle(req).await) }
                });
                conns.spawn(async move {
                    let conn = http1::Builder::new()
                        .keep_alive(true)
                        .timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(30))
                        .serve_connection(TokioIo::new(stream), svc);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = &mut conn => {}
                        _ = conn_shutdown.changed() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
            _ = SUPERVISOR_STOP.notified() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
    }

    tracing::info!("HTTP API stopping");
    app.write_inflight.close();
    app.write_credits.close();
    let _ = shutdown_tx.send(true);
    let drain = async {
        let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
            while conns.join_next().await.is_some() {}
        })
        .await;
    };
    tokio::join!(drain, handoff());
    conns.abort_all();
    let _ = first_param(&[], "");
    Ok(())
}

// ===========================================================================
// HTTP Framing, Form Decoding, and Media-Type Helpers
// ===========================================================================

enum ClusterAdminAction {
    SetDrain { node_id: u64, draining: bool },
    RemoveNode { node_id: u64 },
    RelocateVoter,
    BackupCut,
    BackupCleanup,
    BackupCutV2,
    BackupStatusV2,
    BackupCleanupV2,
}

fn parse_cluster_admin_path(path: &str) -> Option<ClusterAdminAction> {
    if path == "/api/v1/cluster/voters/relocate" {
        return Some(ClusterAdminAction::RelocateVoter);
    }
    if path == "/api/v1/cluster/backup/cut" {
        return Some(ClusterAdminAction::BackupCut);
    }
    if path == "/api/v1/cluster/backup/cleanup" {
        return Some(ClusterAdminAction::BackupCleanup);
    }
    if path == "/api/v1/cluster/backup/v2/cut" {
        return Some(ClusterAdminAction::BackupCutV2);
    }
    if path == "/api/v1/cluster/backup/v2/status" {
        return Some(ClusterAdminAction::BackupStatusV2);
    }
    if path == "/api/v1/cluster/backup/v2/cleanup" {
        return Some(ClusterAdminAction::BackupCleanupV2);
    }
    let rest = path.strip_prefix("/api/v1/cluster/nodes/")?;
    let (id_str, action) = rest.split_once('/')?;
    let node_id = id_str.parse::<u64>().ok()?;
    if node_id == 0 {
        return None;
    }
    match action {
        "drain" => Some(ClusterAdminAction::SetDrain {
            node_id,
            draining: true,
        }),
        "undrain" => Some(ClusterAdminAction::SetDrain {
            node_id,
            draining: false,
        }),
        "remove" => Some(ClusterAdminAction::RemoveNode { node_id }),
        _ => None,
    }
}

fn parse_discovery_endpoint(path: &str) -> Option<DiscoveryEndpoint> {
    match path {
        "/api/v1/series" => Some(DiscoveryEndpoint::Series),
        "/api/v1/labels" => Some(DiscoveryEndpoint::LabelNames),
        _ => path
            .strip_prefix("/api/v1/label/")?
            .strip_suffix("/values")
            .map(|seg| DiscoveryEndpoint::LabelValues(seg.to_owned())),
    }
}

fn collect_raw_headers(headers: &HeaderMap) -> Vec<(Vec<u8>, Vec<u8>)> {
    headers
        .iter()
        .map(|(k, v)| (k.as_str().as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect()
}

fn single_header(headers: &HeaderMap, name: HeaderName) -> Result<Option<&str>, ()> {
    let mut iter = headers.get_all(name).iter();
    let first = iter.next();
    if iter.next().is_some() {
        return Err(());
    }
    first.map(|v| v.to_str().map_err(|_| ())).transpose()
}

fn parse_write_protocol(value: Option<&str>) -> Result<WriteProtocol, &'static str> {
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
    let mut params = parts.filter(|p| !p.is_empty());
    let Some(param) = params.next() else {
        return Ok(WriteProtocol::V1);
    };
    let (name, proto) = param
        .split_once('=')
        .ok_or("invalid remote write media type parameter")?;
    if !name.eq_ignore_ascii_case("proto") || params.next().is_some() {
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

fn matches_proto_name(value: &str, expected_name: &str) -> bool {
    let Some(quoted) = value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) else {
        return value == expected_name;
    };
    let mut bytes = quoted.bytes();
    expected_name.bytes().all(|expected| match bytes.next() {
        Some(b'\\') => bytes.next() == Some(expected),
        actual => actual == Some(expected),
    }) && bytes.next().is_none()
}

fn add_v2_written_headers(response: &mut Response<Full<Bytes>>, written: WriteSummary) {
    let headers = response.headers_mut();
    headers.insert(
        "x-prometheus-remote-write-samples-written",
        HeaderValue::from(written.floats),
    );
    headers.insert(
        "x-prometheus-remote-write-histograms-written",
        HeaderValue::from(written.histograms),
    );
    headers.insert(
        "x-prometheus-remote-write-exemplars-written",
        HeaderValue::from(written.exemplars),
    );
}

async fn read_urlencoded_form<B: ClusterRequestBody>(
    req: Request<B>,
) -> Result<Vec<(String, String)>, Response<Full<Bytes>>> {
    let (parts, body) = req.into_parts();
    let query = parts.uri.query().unwrap_or_default().as_bytes();
    let too_large = || {
        api_error_json(
            StatusCode::PAYLOAD_TOO_LARGE,
            "bad_data",
            "form exceeds 64 KiB",
        )
    };
    let Some(remaining) = MAX_FORM_BYTES.checked_sub(query.len()) else {
        return Err(too_large());
    };
    let mut params = Vec::new();
    let bad_data =
        |e: RequestError| api_error_json(StatusCode::BAD_REQUEST, "bad_data", &e.to_string());

    if parts.method == Method::POST {
        let collected = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(body, remaining).collect(),
        )
        .await
        {
            Ok(Ok(b)) => b.to_bytes(),
            Ok(Err(e)) if e.is::<LengthLimitError>() => return Err(too_large()),
            Ok(Err(e)) => {
                return Err(api_error_json(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!("read form: {e}"),
                ))
            }
            Err(_) => {
                return Err(api_error_json(
                    StatusCode::REQUEST_TIMEOUT,
                    "timeout",
                    "form body not received in time",
                ))
            }
        };
        if !collected.is_empty() {
            let is_form = parts
                .headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split(';').next())
                .is_some_and(|v| {
                    v.trim()
                        .eq_ignore_ascii_case("application/x-www-form-urlencoded")
                });
            if !is_form {
                return Err(api_error_json(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "bad_data",
                    "expected application/x-www-form-urlencoded",
                ));
            }
            append_strict_form(&mut params, &collected).map_err(bad_data)?;
        }
    }
    append_strict_form(&mut params, query).map_err(bad_data)?;
    Ok(params)
}

fn append_strict_form(
    params: &mut Vec<(String, String)>,
    encoded: &[u8],
) -> Result<(), RequestError> {
    for pair in encoded.split(|&b| b == b'&').filter(|p| !p.is_empty()) {
        if pair.contains(&b';') {
            return Err(RequestError::invalid("unescaped semicolon in form"));
        }
        let mut fields = pair.splitn(2, |&b| b == b'=');
        let key_raw = fields.next().unwrap_or_default();
        let val_raw = fields.next().unwrap_or_default();
        let key = percent_decode(key_raw, true)?;
        let val = percent_decode(val_raw, true)?;
        params.push((key, val));
    }
    Ok(())
}

fn status_from_u16(code: u16) -> StatusCode {
    StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

fn plain_reply(code: StatusCode, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let mut r = Response::new(Full::new(body.into()));
    *r.status_mut() = code;
    r
}

fn plain_text_error(code: StatusCode, message: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let mut r = plain_reply(code, message);
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    r
}

fn json_bytes_response(code: StatusCode, bytes: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let mut r = plain_reply(code, bytes);
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    r
}

fn json_ok_response(bytes: Vec<u8>) -> Response<Full<Bytes>> {
    json_bytes_response(StatusCode::OK, bytes)
}

fn api_error_json(code: StatusCode, kind: &str, message: &str) -> Response<Full<Bytes>> {
    let body = json!({
        "status": "error",
        "errorType": kind,
        "error": message,
    })
    .to_string();
    json_bytes_response(code, body)
}

fn json_error_response(err: &ClusterHttpError) -> Response<Full<Bytes>> {
    api_error_json(
        status_from_u16(err.status_code),
        err.error_type,
        &err.message,
    )
}

fn method_not_allowed(allow: &'static str) -> Response<Full<Bytes>> {
    let mut r = plain_reply(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
    r.headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static(allow));
    r
}

struct CancelOnDrop {
    flag: Arc<AtomicBool>,
    runtime: Arc<ClusterRuntime>,
    completed: bool,
}

impl CancelOnDrop {
    fn new(flag: Arc<AtomicBool>, runtime: Arc<ClusterRuntime>) -> Self {
        Self {
            flag,
            runtime,
            completed: false,
        }
    }

    fn disarm(&mut self) {
        self.completed = true;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.completed {
            self.flag.store(true, Ordering::Relaxed);
            self.runtime.record_query_cancelled();
        }
    }
}

#[cfg(test)]
mod memory_tests {
    use super::*;
    use crate::memory::MemoryBudget;
    use crate::runtime::ClusterRuntimeConfig;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn tiny_node_rejects_whole_response_then_recovers() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(16)).unwrap();
        let limit = config.memory.query_bytes();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        let request = || {
            Request::get("/api/v1/query?query=1")
                .body(Full::new(Bytes::new()))
                .unwrap()
        };
        let mut other = runtime.query_memory.reservation();
        other.add(limit - 64).unwrap();
        let refused = app.clone().handle(request()).await;
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = refused.into_body().collect().await.unwrap().to_bytes();
        let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["errorType"], "query_memory");
        assert!(error.get("data").is_none());
        assert_eq!(runtime.query_memory.used(), limit - 64);
        drop(other);
        let ok = app.clone().handle(request()).await;
        assert_eq!(ok.status(), StatusCode::OK);
        let body = ok.into_body().collect().await.unwrap().to_bytes();
        assert!(runtime.query_memory.used() >= body.len());
        let tail = body.slice(1..);
        drop(body);
        assert!(runtime.query_memory.used() > 0);
        drop(tail);
        assert_eq!(runtime.query_memory.used(), 0);
        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn queued_queries_use_the_client_deadline_and_release_admission() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        assert_eq!(app.query_slots.available_permits(), 1);
        let held = app.query_slots.acquire(None).await;
        let request = |timeout: &str| {
            Request::get(format!("/api/v1/query?query=1&timeout={timeout}"))
                .body(Full::new(Bytes::new()))
                .unwrap()
        };
        let expired = app.clone().handle(request("1ms")).await;
        assert_eq!(expired.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = expired.into_body().collect().await.unwrap().to_bytes();
        let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["errorType"], "timeout");
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES
        );
        let next = app.clone().handle(request("10s"));
        tokio::pin!(next);
        assert!(futures_util::poll!(&mut next).is_pending());
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES - 1
        );
        drop(held);
        let reply = next.await;
        assert_eq!(reply.status(), StatusCode::OK);
        assert_eq!(app.query_slots.available_permits(), 0);
        drop(reply);
        assert_eq!(app.query_slots.available_permits(), 1);
        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn per_tenant_query_cap_returns_429_without_blocking_other_tenants() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        let noisy_id = app.query_slots.tenant_id(Some("noisy"));
        let held = app
            .query_slots
            .acquire_for_tenant(noisy_id, None)
            .await
            .unwrap();

        let noisy_req = || {
            Request::get("/api/v1/query?query=1&timeout=10s")
                .header("X-Scope-OrgID", "noisy")
                .body(Full::new(Bytes::new()))
                .unwrap()
        };
        let mut queued = Vec::new();
        for _ in 1..query_slots::MAX_TENANT_OUTSTANDING {
            let fut = Box::pin(app.clone().handle(noisy_req()));
            queued.push(fut);
            assert!(futures_util::poll!(queued.last_mut().unwrap()).is_pending());
        }

        // Next request from noisy tenant hits the per-tenant cap with HTTP 429 immediately.
        let rejected = app.clone().handle(noisy_req()).await;
        assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS);

        // Quiet tenant is NOT rejected; it queues fairly and runs as soon as the slot frees.
        let quiet_req = Request::get("/api/v1/query?query=1&timeout=10s")
            .header("X-Scope-OrgID", "quiet")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let mut quiet_fut = Box::pin(app.clone().handle(quiet_req));
        assert!(futures_util::poll!(&mut quiet_fut).is_pending());

        drop(held);
        let quiet_resp = quiet_fut.await;
        assert_eq!(quiet_resp.status(), StatusCode::OK);
        drop(quiet_resp);
        drop(queued);

        let metrics_resp = app
            .clone()
            .handle(
                Request::get("/metrics")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await;
        let metrics_body = String::from_utf8(
            metrics_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(metrics_body.contains("hourwing_promql_tenant_rejections_total 1"));
        assert!(!metrics_body.contains("noisy"));
        assert!(!metrics_body.contains("quiet"));
        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn client_disconnect_cancels_inflight_promql_and_releases_slots() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());

        // Start a heavy range query with many evaluation steps and drop the future
        // right after spawning to simulate an immediate HTTP client disconnect.
        let req = Request::get(
            "/api/v1/query_range?query=vector(1)%2Bvector(2)&start=0&end=10000&step=1&timeout=10s",
        )
        .body(Full::new(Bytes::new()))
        .unwrap();
        {
            let mut fut = Box::pin(app.clone().handle(req));
            let _ = futures_util::poll!(&mut fut);
            // Dropping `fut` triggers `CancelOnDrop`.
        }

        // Wait briefly for the blocking worker to observe `cancel` and release permits.
        let deadline = Instant::now() + Duration::from_secs(2);
        while app.query_slots.available_permits() == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(app.query_slots.available_permits(), 1);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES
        );
        assert!(runtime.metrics_snapshot().query_cancelled >= 1);
        runtime.close().unwrap();
    }

    struct PendingBody;

    impl hyper::body::Body for PendingBody {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
            std::task::Poll::Pending
        }
    }

    #[tokio::test]
    async fn multi_product_tenant_cap_and_sibling_eviction_preserve_other_tenants() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        let request = |route: &str| {
            Request::get("/api/v1/query?query=1&timeout=10s")
                .header("X-Scope-OrgID", route)
                .body(Full::new(Bytes::new()))
                .unwrap()
        };

        // 1 held active response + 8 acme:a + 7 acme:b = 16 (tenant cap).
        let held = app.clone().handle(request("acme:held")).await;
        assert_eq!(held.status(), StatusCode::OK);
        let mut acme_a = Vec::new();
        for _ in 0..8 {
            acme_a.push(Box::pin(app.clone().handle(request("acme:a"))));
            assert!(futures_util::poll!(acme_a.last_mut().unwrap()).is_pending());
        }
        let mut acme_b = Vec::new();
        for _ in 0..7 {
            acme_b.push(Box::pin(app.clone().handle(request("acme:b"))));
            assert!(futures_util::poll!(acme_b.last_mut().unwrap()).is_pending());
        }
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES - 15
        );

        // acme:b (n=7 vs max sibling acme:a v=8 < 7+2) receives immediate 429.
        assert_eq!(
            app.clone().handle(request("acme:b")).await.status(),
            StatusCode::TOO_MANY_REQUESTS
        );

        // acme:c (n=0 vs max sibling acme:a v=8 >= 2) queues by evicting acme:a's newest waiter with 429.
        let mut acme_c = Box::pin(app.clone().handle(request("acme:c")));
        assert!(futures_util::poll!(&mut acme_c).is_pending());
        let evicted = acme_a.pop().unwrap().await;
        assert_eq!(evicted.status(), StatusCode::TOO_MANY_REQUESTS);

        // Quiet tenant queues cleanly (no 503) and runs immediately when held drops.
        let mut quiet = Box::pin(app.clone().handle(request("quiet")));
        assert!(futures_util::poll!(&mut quiet).is_pending());
        drop(held);
        let quiet_resp = quiet.await;
        assert_eq!(quiet_resp.status(), StatusCode::OK);
        drop(quiet_resp);

        drop(acme_c);
        drop(acme_b);
        drop(acme_a);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES
        );
        assert_eq!(app.query_slots.available_permits(), 1);
        assert_eq!(runtime.query_memory.used(), 0);
        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn slow_post_bodies_count_against_tenant_cap_and_release_on_disconnect() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        let slow_post = |route: &str| {
            Request::post("/api/v1/query")
                .header("X-Scope-OrgID", route)
                .header("content-type", "application/x-www-form-urlencoded")
                .body(PendingBody)
                .unwrap()
        };

        let mut slow = Vec::new();
        for i in 0..query_slots::MAX_TENANT_OUTSTANDING {
            let route = if i % 2 == 0 { "acme:a" } else { "acme:b" };
            let mut fut = Box::pin(app.clone().handle(slow_post(route)));
            assert!(futures_util::poll!(&mut fut).is_pending());
            slow.push(fut);
        }
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES - query_slots::MAX_TENANT_OUTSTANDING
        );

        // 17th request for acme (even on a third product) is rejected with 429 before body read.
        let rejected = app
            .clone()
            .handle(
                Request::get("/api/v1/query?query=1&timeout=10s")
                    .header("X-Scope-OrgID", "acme:c")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await;
        assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS);

        // Quiet tenant still succeeds 200 OK while acme's slow POSTs are stalled.
        let quiet = app
            .clone()
            .handle(
                Request::get("/api/v1/query?query=1&timeout=10s")
                    .header("X-Scope-OrgID", "quiet")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await;
        assert_eq!(quiet.status(), StatusCode::OK);
        drop(quiet);

        // Dropping the stalled POSTs frees reading reservations and admission immediately.
        drop(slow);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES
        );
        assert_eq!(app.query_slots.available_permits(), 1);
        let after = app
            .clone()
            .handle(
                Request::get("/api/v1/query?query=1&timeout=10s")
                    .header("X-Scope-OrgID", "acme:a")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await;
        assert_eq!(after.status(), StatusCode::OK);
        drop(after);
        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn invalid_sibling_requests_never_evict_valid_waiters() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        let get_req = |route: &str, query: &str, timeout: &str| {
            Request::get(format!("/api/v1/query?query={query}&timeout={timeout}"))
                .header("X-Scope-OrgID", route)
                .body(Full::new(Bytes::new()))
                .unwrap()
        };

        // acme:a holds 1 active response + 15 valid queued requests = 16 (tenant cap).
        let held = app.clone().handle(get_req("acme:a", "1", "10s")).await;
        assert_eq!(held.status(), StatusCode::OK);
        let mut backlog = Vec::new();
        for _ in 0..15 {
            backlog.push(Box::pin(app.clone().handle(get_req("acme:a", "1", "10s"))));
            assert!(futures_util::poll!(backlog.last_mut().unwrap()).is_pending());
        }

        // Invalid sibling GETs (timeout=0s and malformed PromQL syntax) must return
        // HTTP 400 without evicting any valid queued acme:a waiter.
        for _ in 0..15 {
            let bad_timeout = app.clone().handle(get_req("acme:b", "1", "0s")).await;
            assert_eq!(bad_timeout.status(), StatusCode::BAD_REQUEST);
            let bad_syntax = app.clone().handle(get_req("acme:b", "(((1", "10s")).await;
            assert_eq!(bad_syntax.status(), StatusCode::BAD_REQUEST);
        }

        // Invalid sibling POST at tenant cap must also never evict valid acme:a waiters.
        let bad_post = app
            .clone()
            .handle(
                Request::post("/api/v1/query")
                    .header("X-Scope-OrgID", "acme:b")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(Full::new(Bytes::from_static(b"query=1&timeout=0s")))
                    .unwrap(),
            )
            .await;
        assert_eq!(bad_post.status(), StatusCode::TOO_MANY_REQUESTS);

        // Every single valid queued acme:a waiter must still be pending (0 evicted).
        let mut evicted = 0usize;
        for fut in &mut backlog {
            if let std::task::Poll::Ready(resp) = futures_util::poll!(fut) {
                if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                    evicted += 1;
                }
            }
        }
        assert_eq!(evicted, 0, "invalid sibling requests evicted valid waiters");

        drop(backlog);
        // Below tenant cap, an invalid POST reserves during body read, returns
        // HTTP 400 on validation, and releases its reading reservation on drop.
        let bad_post_below_cap = app
            .clone()
            .handle(
                Request::post("/api/v1/query")
                    .header("X-Scope-OrgID", "acme:b")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(Full::new(Bytes::from_static(b"query=1&timeout=0s")))
                    .unwrap(),
            )
            .await;
        assert_eq!(bad_post_below_cap.status(), StatusCode::BAD_REQUEST);

        drop(held);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES
        );
        assert_eq!(app.query_slots.available_permits(), 1);
        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn invalid_dynamic_planner_regex_and_header_queries_never_evict_valid_waiters() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        let get_raw = |route: &str, uri: &str| {
            Request::get(uri)
                .header("X-Scope-OrgID", route)
                .body(Full::new(Bytes::new()))
                .unwrap()
        };

        // Hold 1 active + 15 queued valid queries for acme:a (tenant cap 16).
        let held = app
            .clone()
            .handle(get_raw("acme:a", "/api/v1/query?query=1&timeout=10s"))
            .await;
        assert_eq!(held.status(), StatusCode::OK);
        let mut backlog = Vec::new();
        for _ in 0..15 {
            backlog.push(Box::pin(
                app.clone()
                    .handle(get_raw("acme:a", "/api/v1/query?query=1&timeout=10s")),
            ));
            assert!(futures_util::poll!(backlog.last_mut().unwrap()).is_pending());
        }

        // Oversized regex that passes hourwing-promql's 1 MiB parser limit but exceeds
        // storage SeriesMatcher::remote_read's 256 KiB REGEX_DFA_BYTES limit.
        let wide_expr = r#"a{x=~".{600}"}"#;
        assert!(
            hourwing_promql::parser::parse_query(wide_expr).is_ok(),
            "test fixture must pass PromQL parser to exercise storage REGEX_DFA_BYTES check"
        );
        let wide_regex_uri = "/api/v1/query?query=a%7Bx%3D~%22.%7B600%7D%22%7D&timeout=10s";
        let cases: &[(&str, StatusCode)] = &[
            // Dynamic duration invalid on instant (step() == 0)
            (
                "/api/v1/query?query=rate(a%5Bstep()%5D)&timeout=10s",
                StatusCode::BAD_REQUEST,
            ),
            // Dynamic duration invalid on range (step() - step() == 0)
            (
                "/api/v1/query_range?query=rate(a%5Bstep()-step()%5D)&start=0&end=1&step=1&timeout=10s",
                StatusCode::BAD_REQUEST,
            ),
            // Dynamic duration division by zero on instant
            (
                "/api/v1/query?query=rate(a%5B1m%2Fstep()%5D)&timeout=10s",
                StatusCode::BAD_REQUEST,
            ),
            // Dynamic duration NaN
            (
                "/api/v1/query?query=rate(a%5B(-1)%5E0.5%5D)&timeout=10s",
                StatusCode::BAD_REQUEST,
            ),
            // Subquery dynamic range/step non-positive
            (
                "/api/v1/query?query=a%5Bstep()%3A1s%5D&timeout=10s",
                StatusCode::BAD_REQUEST,
            ),
            (
                "/api/v1/query?query=a%5B1m%3Astep()%5D&timeout=10s",
                StatusCode::BAD_REQUEST,
            ),
            // Invalid regex matcher syntax
            (
                "/api/v1/query?query=a%7Bx%3D~%22%5B%22%7D&timeout=10s",
                StatusCode::BAD_REQUEST,
            ),
            // Storage regex exceeding REGEX_DFA_BYTES (256 KiB)
            (wide_regex_uri, StatusCode::BAD_REQUEST),
            // Pure-grid planner timestamp overflow (deterministic 422 before admission)
            (
                "/api/v1/query?query=a%20%40%209223372036854000%20offset%20-1000000s&timeout=10s",
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
        ];

        for &(uri, expected) in cases {
            let resp = app.clone().handle(get_raw("acme:b", uri)).await;
            assert_eq!(resp.status(), expected, "unexpected status for {uri}");
        }

        // Invalid X-Scope-OrgID header -> 400 before touching QuerySlots.
        let bad_route = app
            .clone()
            .handle(get_raw("bad scope!", "/api/v1/query?query=1&timeout=10s"))
            .await;
        assert_eq!(bad_route.status(), StatusCode::BAD_REQUEST);

        // Malformed Authorization header -> 401 before touching QuerySlots.
        let bad_auth = app
            .clone()
            .handle(
                Request::get("/api/v1/query?query=1&timeout=10s")
                    .header("X-Scope-OrgID", "acme:b")
                    .header("Authorization", "Basic dXNlcjpwYXNz")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await;
        assert_eq!(bad_auth.status(), StatusCode::UNAUTHORIZED);

        // All 15 valid queued acme:a waiters must remain pending (0 evicted).
        let mut evicted = 0usize;
        for fut in &mut backlog {
            if let std::task::Poll::Ready(resp) = futures_util::poll!(fut) {
                if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                    evicted += 1;
                }
            }
        }
        assert_eq!(
            evicted, 0,
            "invalid dynamic/planner/regex/header requests evicted valid waiters"
        );

        drop(backlog);
        drop(held);
        assert_eq!(
            app.query_admission.available_permits(),
            MAX_INFLIGHT_QUERIES
        );
        assert_eq!(app.query_slots.available_permits(), 1);
        runtime.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tcp_invalid_dynamic_duration_never_evicts_valid_waiters() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());

        let send_tcp = |app: Arc<ClusterHttpApp>, raw: &'static str| async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let task = tokio::spawn(async move {
                let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let a = app.clone();
                    async move { Ok::<_, Infallible>(a.handle(req).await) }
                });
                let _ = http1::Builder::new()
                    .keep_alive(true)
                    .timer(TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(30))
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
            client.write_all(raw.as_bytes()).await.unwrap();
            (client, task)
        };

        let held = app
            .clone()
            .handle(
                Request::get("/api/v1/query?query=1&timeout=10s")
                    .header("X-Scope-OrgID", "acme:a")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await;
        assert_eq!(held.status(), StatusCode::OK);

        let mut conns = Vec::new();
        for _ in 0..15 {
            conns.push(
                send_tcp(
                    app.clone(),
                    "GET /api/v1/query?query=1 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:a\r\nConnection: close\r\n\r\n",
                )
                .await,
            );
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while app.query_admission.available_permits() != MAX_INFLIGHT_QUERIES - 15 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("15 valid TCP waiters did not reach queue");
        tokio::time::sleep(Duration::from_millis(10)).await;

        let (mut bad_range, task_range) = send_tcp(
            app.clone(),
            "GET /api/v1/query_range?query=rate(a%5Bstep()-step()%5D)&start=0&end=1&step=1 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
        )
        .await;
        let (mut bad_instant, task_instant) = send_tcp(
            app.clone(),
            "GET /api/v1/query?query=rate(a%5Bstep()%5D) HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
        )
        .await;

        let mut resp_range = String::new();
        tokio::time::timeout(
            Duration::from_secs(3),
            bad_range.read_to_string(&mut resp_range),
        )
        .await
        .unwrap()
        .unwrap();
        task_range.await.unwrap();
        assert!(
            resp_range.starts_with("HTTP/1.1 400"),
            "expected 400 for range dynamic duration, got {resp_range:?}"
        );

        let mut resp_instant = String::new();
        tokio::time::timeout(
            Duration::from_secs(3),
            bad_instant.read_to_string(&mut resp_instant),
        )
        .await
        .unwrap()
        .unwrap();
        task_instant.await.unwrap();
        assert!(
            resp_instant.starts_with("HTTP/1.1 400"),
            "expected 400 for instant dynamic duration, got {resp_instant:?}"
        );

        drop(held);
        let mut codes = Vec::with_capacity(15);
        for (mut stream, handle) in conns {
            let mut resp = String::new();
            tokio::time::timeout(Duration::from_secs(3), stream.read_to_string(&mut resp))
                .await
                .unwrap()
                .unwrap();
            handle.await.unwrap();
            codes.push(
                resp.split_whitespace()
                    .nth(1)
                    .unwrap()
                    .parse::<u16>()
                    .unwrap(),
            );
        }
        assert_eq!(
            codes,
            vec![200; 15],
            "invalid dynamic-duration TCP queries evicted valid queued waiters"
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while app.query_admission.available_permits() != MAX_INFLIGHT_QUERIES {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("admission permits did not recover");
        assert_eq!(app.query_slots.available_permits(), 1);
        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn http_voter_relocate_requires_precondition_token_and_rejects_legacy_body() {
        let root = tempfile::tempdir().unwrap();
        let config = ClusterRuntimeConfig::new(root.path());
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());

        // Legacy ambiguous body omitting expected_membership_log_id / expected_voters must be
        // rejected at JSON parse time before entering admin dispatch.
        let legacy_req = Request::post("/api/v1/cluster/voters/relocate")
            .body(Full::new(Bytes::from_static(
                br#"{"old_voter":1,"new_voter":4}"#,
            )))
            .unwrap();
        let legacy_resp = app.clone().handle(legacy_req).await;
        assert_eq!(legacy_resp.status(), StatusCode::BAD_REQUEST);
        let legacy_body = String::from_utf8(
            legacy_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(
            legacy_body.contains("expected_membership_log_id")
                || legacy_body.contains("expected_voters"),
            "legacy relocate payload must fail schema validation for missing precondition token: {legacy_body}"
        );

        // V2 body with explicit (M0, A) precondition token must parse cleanly and reach admin dispatch.
        let v2_req = Request::post("/api/v1/cluster/voters/relocate")
            .body(Full::new(Bytes::from_static(
                br#"{"old_voter":1,"new_voter":4,"expected_membership_log_id":{"leader_id":{"term":1,"node_id":1},"index":5},"expected_voters":[1,2,3]}"#,
            )))
            .unwrap();
        let v2_resp = app.clone().handle(v2_req).await;
        assert_eq!(v2_resp.status(), StatusCode::BAD_REQUEST);
        let v2_body = String::from_utf8(
            v2_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(
            v2_body.contains("multi-process product mode"),
            "valid V2 relocate payload must pass schema validation and reach execute_node_admin: {v2_body}"
        );
        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn http_backup_v2_routes_reject_legacy_v1_endpoints_and_require_owner_cleanup() {
        let root = tempfile::tempdir().unwrap();
        let config = ClusterRuntimeConfig::new(root.path());
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());

        // Legacy V1 backup endpoints must be rejected explicitly (no silent V1 downgrade).
        for (path, payload) in [
            (
                "/api/v1/cluster/backup/cut",
                br#"{"cut_id":"nightly"}"#.as_slice(),
            ),
            (
                "/api/v1/cluster/backup/cleanup",
                br#"{"cut_id":"nightly"}"#.as_slice(),
            ),
        ] {
            let req = Request::post(path)
                .body(Full::new(Bytes::from_static(payload)))
                .unwrap();
            let resp = app.clone().handle(req).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "path={path}");
            let body = String::from_utf8(
                resp.into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .to_vec(),
            )
            .unwrap();
            assert!(
                body.contains("v2") || body.contains("V2"),
                "legacy backup endpoint {path} must direct caller to V2 instead of running V1: {body}"
            );
        }

        // V2 cut endpoint must be routed and reach product mode check.
        let cut_req = Request::post("/api/v1/cluster/backup/v2/cut")
            .body(Full::new(Bytes::from_static(br#"{"cut_id":"nightly"}"#)))
            .unwrap();
        let cut_resp = app.clone().handle(cut_req).await;
        assert_ne!(cut_resp.status(), StatusCode::NOT_FOUND);
        let cut_body = String::from_utf8(
            cut_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(
            cut_body.contains("multi-process product mode"),
            "V2 cut endpoint must reach backup V2 handler: {cut_body}"
        );

        // V2 cleanup must reject public-ID-only payload lacking attempt + per-node owner nonces.
        let bad_cleanup_req = Request::post("/api/v1/cluster/backup/v2/cleanup")
            .body(Full::new(Bytes::from_static(br#"{"cut_id":"nightly"}"#)))
            .unwrap();
        let bad_cleanup_resp = app.clone().handle(bad_cleanup_req).await;
        assert_eq!(bad_cleanup_resp.status(), StatusCode::BAD_REQUEST);
        let bad_cleanup_body = String::from_utf8(
            bad_cleanup_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(
            bad_cleanup_body.contains("attempt") || bad_cleanup_body.contains("nodes"),
            "V2 cleanup must require attempt and owner nodes: {bad_cleanup_body}"
        );

        // V2 async status polling endpoint must be routed (GET with attempt query param).
        let status_req = Request::get(
            "/api/v1/cluster/backup/v2/status?attempt=0123456789abcdef0123456789abcdef",
        )
        .body(Full::new(Bytes::new()))
        .unwrap();
        let status_resp = app.clone().handle(status_req).await;
        assert_ne!(status_resp.status(), StatusCode::NOT_FOUND);
        runtime.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pure_ast_422_queries_never_evict_valid_waiters_and_preserve_default_time_now() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        config.memory = MemoryBudget::detect(60, Some(128)).unwrap();
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        let get_query = |org: &str, expr: &str| {
            Request::get(format!(
                "/api/v1/query?query={expr}&timeout=10s&time=1700000000"
            ))
            .header("X-Scope-OrgID", org)
            .body(Full::new(Bytes::new()))
            .unwrap()
        };

        // Balanced sum of 65 distinct selectors stays well within parser MAX_DEPTH=64 while
        // exceeding PROMQL_MAX_SELECTIONS=64 (deterministic 422 cost_limit).
        let group = |lo: usize, hi: usize| {
            format!(
                "({})",
                (lo..hi)
                    .map(|i| format!("m{i}"))
                    .collect::<Vec<_>>()
                    .join("%2B")
            )
        };
        let sixty_five_selectors = format!(
            "{}%2B{}%2B{}%2Bm64",
            group(0, 22),
            group(22, 44),
            group(44, 64)
        );
        // Single selector with 65 label matchers passes parser and exceeds PROMQL_MAX_MATCHERS=64.
        let sixty_five_matchers = format!(
            "m%7B{}%7D",
            (0..65)
                .map(|i| format!("a{i}%3D%221%22"))
                .collect::<Vec<_>>()
                .join(",")
        );

        let cases: Vec<(&str, String, &str)> = vec![
            (
                "label_replace_regex",
                "label_replace(vector(1),%22dst%22,%22x%22,%22src%22,%22%5B%22)".into(),
                "execution",
            ),
            (
                "label_replace_up_regex",
                "label_replace(up,%22dst%22,%22x%22,%22src%22,%22%5B%22)".into(),
                "execution",
            ),
            (
                "label_replace_empty_dst",
                "label_replace(vector(1),%22%22,%22x%22,%22src%22,%22.*%22)".into(),
                "execution",
            ),
            (
                "label_join_empty_src",
                "label_join(vector(1),%22dst%22,%22-%22,%22%22)".into(),
                "execution",
            ),
            (
                "label_join_up_empty_src",
                "label_join(up,%22dst%22,%22-%22,%22%22)".into(),
                "execution",
            ),
            (
                "label_join_empty_dst",
                "label_join(vector(1),%22%22,%22-%22,%22src%22)".into(),
                "execution",
            ),
            (
                "subquery_step_budget",
                "vector(1)%5B1h%3A100ms%5D".into(),
                "cost_limit",
            ),
            ("topk_overflow", "topk(1e30,vector(1))".into(), "execution"),
            (
                "bottomk_overflow",
                "bottomk(1e30,vector(1))".into(),
                "execution",
            ),
            ("topk_nan", "topk(0%2F0,vector(1))".into(), "execution"),
            (
                "limitk_overflow",
                "limitk(1e30,vector(1))".into(),
                "execution",
            ),
            ("limitk_nan", "limitk(0%2F0,vector(1))".into(), "execution"),
            (
                "limit_ratio_nan",
                "limit_ratio(0%2F0,vector(1))".into(),
                "execution",
            ),
            (
                "count_values_empty",
                "count_values(%22%22,vector(1))".into(),
                "execution",
            ),
            (
                "count_values_up_empty",
                "count_values(%22%22,up)".into(),
                "execution",
            ),
            (
                "anchored_invalid_fn",
                "avg_over_time(a%5B5m%5D%20anchored)".into(),
                "execution",
            ),
            (
                "smoothed_invalid_fn",
                "changes(a%5B5m%5D%20smoothed)".into(),
                "execution",
            ),
            ("scalar_trim", "1%20%3C%2F%202".into(), "execution"),
            (
                "nested_257_subquery",
                "max_over_time(label_replace(vector(1),%22dst%22,%22x%22,%22src%22,%22%5B%22)%5B1ms%3A2s%5D)%5B257s%3A1s%5D".into(),
                "execution",
            ),
            (
                "subquery_scalar_topk",
                "topk(scalar(last_over_time(vector(1e30)%5B10s%3A1s%5D)),vector(1))".into(),
                "execution",
            ),
            (
                "double_exp_smoothing_const",
                "double_exponential_smoothing(vector(1)%5B5m%3A1m%5D,2,0.5)".into(),
                "execution",
            ),
            (
                "duplicate_labelset_const",
                "label_replace(label_replace(vector(1),%22d%22,%22a%22,%22s%22,%22.*%22)%20or%20vector(2),%22d%22,%22%22,%22s%22,%22.*%22)".into(),
                "execution",
            ),
            ("too_many_selectors", sixty_five_selectors, "cost_limit"),
            ("too_many_matchers", sixty_five_matchers, "cost_limit"),
        ];

        for (name, expr, expected_error_type) in &cases {
            let control = app.clone().handle(get_query("acme:b", expr)).await;
            assert_eq!(
                control.status(),
                StatusCode::UNPROCESSABLE_ENTITY,
                "control status mismatch for {name}"
            );
            let control_bytes = control.into_body().collect().await.unwrap().to_bytes();
            let parsed: serde_json::Value = serde_json::from_slice(&control_bytes).unwrap();
            assert_eq!(parsed["status"], "error", "case={name}");
            assert_eq!(parsed["errorType"], *expected_error_type, "case={name}");

            let held = app.clone().handle(get_query("acme:a", "1")).await;
            assert_eq!(held.status(), StatusCode::OK);
            let mut waiting = Vec::new();
            for _ in 0..15 {
                waiting.push(Box::pin(app.clone().handle(get_query("acme:a", "1"))));
                assert!(futures_util::poll!(waiting.last_mut().unwrap()).is_pending());
            }

            let mut bad = Box::pin(app.clone().handle(get_query("acme:b", expr)));
            let polled = futures_util::poll!(&mut bad);
            assert!(
                polled.is_ready(),
                "pure AST 422 case {name} must fail synchronously before queuing"
            );
            for f in &mut waiting {
                assert!(
                    futures_util::poll!(f).is_pending(),
                    "pure AST 422 case {name} displaced a valid queued waiter"
                );
            }
            drop(waiting);
            drop(held);
            let resp = match polled {
                std::task::Poll::Ready(r) => r,
                std::task::Poll::Pending => unreachable!(),
            };
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(control_bytes, body, "body drift for {name}");
            assert_eq!(
                app.query_admission.available_permits(),
                MAX_INFLIGHT_QUERIES
            );
            assert_eq!(app.query_slots.available_permits(), 1);
        }

        // Negative controls: valid/data-dependent expressions must still succeed with HTTP 200.
        for expr in [
            "topk(-1,vector(1))",
            "limitk(-Inf,vector(1))",
            "limit_ratio(2.0,vector(1))",
            "quantile(1e30,vector(1))",
            "double_exponential_smoothing(missing%5B5m%5D,2.0,0.5)",
            "histogram_quantiles(missing,%22%22,0.5)",
        ] {
            let resp = app.clone().handle(get_query("acme:a", expr)).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "valid/data-dependent expr rejected: {expr}"
            );
        }
        // Data-dependent scalar parameters over storage selectors must pass prepare_promql_query
        // without treating missing series as empty (which would yield scalar([])=NaN -> false 422).
        for expr in [
            "topk(scalar(my_metric), up)",
            "topk(scalar(my_metric), vector(1))",
            "bottomk(scalar(my_metric), up)",
            "limitk(scalar(my_metric), up)",
            "limit_ratio(scalar(my_metric), up)",
        ] {
            let params = vec![("query".to_string(), expr.to_string())];
            assert!(
                crate::runtime::prepare_promql_query(&params, false).is_ok(),
                "data-dependent query rejected by preflight: {expr}"
            );
        }
        // Empty subquery grid (`1700000000.5` has no 10s-aligned step within 1ms) does not evaluate
        // its inner expression, so preflight must accept it and return HTTP 200.
        let empty_subquery = app
            .clone()
            .handle(
                Request::get(
                    "/api/v1/query?query=label_replace(vector(1),%22dst%22,%22x%22,%22src%22,%22%5B%22)%5B1ms%3A10s%5D&timeout=10s&time=1700000000.5",
                )
                .header("X-Scope-OrgID", "acme:a")
                .body(Full::new(Bytes::new()))
                .unwrap(),
            )
            .await;
        assert_eq!(empty_subquery.status(), StatusCode::OK);
        drop(empty_subquery);

        // Sparse empty nested subquery range grid (RC1 Blocking 1): outer points 1s and 3s never
        // align with the inner 2s grid, so all three range queries must return HTTP 200 empty matrix.
        for (start, end) in [(1, 1), (3, 3), (1, 3)] {
            let resp = app
                .clone()
                .handle(
                    Request::get(format!(
                        "/api/v1/query_range?query=max_over_time(max_over_time(label_replace(vector(1),%22dst%22,%22x%22,%22src%22,%22%5B%22)%5B1ms%3A2s%5D)%5B1ms%3A1s%5D)&start={start}&end={end}&step=2&timeout=10s"
                    ))
                    .header("X-Scope-OrgID", "acme:a")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
                )
                .await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "sparse empty nested grid ({start}, {end}) falsely rejected"
            );
            let body: serde_json::Value =
                serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            assert_eq!(body["data"]["resultType"], "matrix");
            assert_eq!(body["data"]["result"], serde_json::json!([]));
        }

        // Default `time=now` must be sampled when execution acquires a slot, not at enqueue time.
        let now_ms = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
        };
        let held = app.clone().handle(get_query("acme:a", "1")).await;
        assert_eq!(held.status(), StatusCode::OK);
        let mut queued_now = Box::pin(
            app.clone().handle(
                Request::get("/api/v1/query?query=time()&timeout=10s")
                    .header("X-Scope-OrgID", "acme:a")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            ),
        );
        assert!(futures_util::poll!(&mut queued_now).is_pending());
        tokio::time::sleep(Duration::from_millis(120)).await;
        let released = now_ms();
        drop(held);
        let now_resp = queued_now.await;
        assert_eq!(now_resp.status(), StatusCode::OK);
        let now_body: serde_json::Value =
            serde_json::from_slice(&now_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        let reported_ms = (now_body["data"]["result"][0].as_f64().unwrap() * 1000.0).round() as i64;
        assert!(
            reported_ms >= released - 5,
            "default time() was frozen before slot acquisition: reported={reported_ms}, released={released}"
        );

        // Real loopback TCP verification: 15 queued valid acme:a connections suffer 0 evictions
        // when acme:b sends pure-AST 422 queries over TCP.
        let send_tcp = |app: Arc<ClusterHttpApp>, raw: &'static str| async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let task = tokio::spawn(async move {
                let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let a = app.clone();
                    async move { Ok::<_, Infallible>(a.handle(req).await) }
                });
                let _ = http1::Builder::new()
                    .keep_alive(true)
                    .timer(TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(30))
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
            client.write_all(raw.as_bytes()).await.unwrap();
            (client, task)
        };

        let held = app.clone().handle(get_query("acme:a", "1")).await;
        assert_eq!(held.status(), StatusCode::OK);
        let mut conns = Vec::new();
        for _ in 0..15 {
            conns.push(
                send_tcp(
                    app.clone(),
                    "GET /api/v1/query?query=1 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:a\r\nConnection: close\r\n\r\n",
                )
                .await,
            );
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while app.query_admission.available_permits() != MAX_INFLIGHT_QUERIES - 15 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("15 valid TCP waiters did not reach queue");
        tokio::time::sleep(Duration::from_millis(10)).await;

        for raw in [
            "GET /api/v1/query?query=label_replace(vector(1),%22dst%22,%22x%22,%22src%22,%22%5B%22)&time=1700000000 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
            "GET /api/v1/query?query=vector(1)%5B1h%3A100ms%5D&time=1700000000 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
            "GET /api/v1/query?query=topk(1e30,vector(1))&time=1700000000 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
            "GET /api/v1/query?query=max_over_time%28label_replace%28vector%281%29%2C%22dst%22%2C%22x%22%2C%22src%22%2C%22%5B%22%29%5B1ms%3A2s%5D%29%5B257s%3A1s%5D&time=257 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
            "GET /api/v1/query?query=topk(scalar(last_over_time(vector(1e30)%5B10s%3A1s%5D)),vector(1))&time=257 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
            "GET /api/v1/query?query=double_exponential_smoothing(vector(1)%5B5m%3A1m%5D,2,0.5)&time=257 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
            "GET /api/v1/query?query=label_replace(label_replace(vector(1),%22d%22,%22a%22,%22s%22,%22.*%22)%20or%20vector(2),%22d%22,%22%22,%22s%22,%22.*%22)&time=257 HTTP/1.1\r\nHost: localhost\r\nX-Scope-OrgID: acme:b\r\nConnection: close\r\n\r\n",
        ] {
            let (mut b, task) = send_tcp(app.clone(), raw).await;
            let mut resp = String::new();
            tokio::time::timeout(Duration::from_secs(3), b.read_to_string(&mut resp))
                .await
                .unwrap()
                .unwrap();
            task.await.unwrap();
            assert!(
                resp.starts_with("HTTP/1.1 422"),
                "expected 422 over TCP, got {resp:?}"
            );
        }

        drop(held);
        let mut codes = Vec::with_capacity(15);
        for (mut stream, handle) in conns {
            let mut resp = String::new();
            tokio::time::timeout(Duration::from_secs(3), stream.read_to_string(&mut resp))
                .await
                .unwrap()
                .unwrap();
            handle.await.unwrap();
            codes.push(
                resp.split_whitespace()
                    .nth(1)
                    .unwrap()
                    .parse::<u16>()
                    .unwrap(),
            );
        }
        assert_eq!(
            codes,
            vec![200; 15],
            "pure AST 422 TCP queries evicted valid queued waiters"
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while app.query_admission.available_permits() != MAX_INFLIGHT_QUERIES {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("admission permits did not recover");
        assert_eq!(app.query_slots.available_permits(), 1);
        runtime.close().unwrap();
    }
}

#[cfg(test)]
mod cardinality_route_tests {
    use super::*;
    use crate::runtime::ClusterRuntimeConfig;
    use hourwing_router::{AccessMode, AuthPolicy, RouteKey, ScopeGrant, TokenPrincipal};
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn cardinality_status_rejects_malformed_and_conflicting_route_headers() {
        let root = tempfile::tempdir().unwrap();
        let config = ClusterRuntimeConfig::new(root.path());
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());

        // Invalid UTF-8 bytes in X-Scope-OrgID must return 400, never fall back to global.
        let bad_utf8 = Request::get("/api/v1/status/cardinality")
            .header(
                "X-Scope-OrgID",
                HeaderValue::from_bytes(&[0x80, 0xff]).unwrap(),
            )
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = app.clone().handle(bad_utf8).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Empty header must return 400.
        let empty_hdr = Request::get("/api/v1/status/cardinality")
            .header("X-Hourwing-Route-Key", "   ")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = app.clone().handle(empty_hdr).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Conflicting headers must return 400.
        let conflict = Request::get("/api/v1/status/cardinality")
            .header("X-Scope-OrgID", "acme:pay")
            .header("X-Hourwing-Route-Key", "beta:search")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = app.clone().handle(conflict).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn cardinality_status_strict_mode_routes_headers_via_tenant_auth_not_diagnostics() {
        let root = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(root.path());
        let mut policy = AuthPolicy::strict();
        policy.register_token(
            "tenant-tok",
            TokenPrincipal::new(
                "beta",
                vec![ScopeGrant::Exact {
                    key: RouteKey::parse("beta:search").unwrap(),
                    access: AccessMode::ReadWrite,
                }],
            ),
        );
        policy.register_token(
            "admin-tok",
            TokenPrincipal::new(
                "ops",
                vec![ScopeGrant::PlatformAdmin {
                    access: AccessMode::Read,
                }],
            ),
        );
        config.auth_policy = policy;
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());

        // Non-admin with header-routed authorized RouteKey must succeed (200), not fail diagnostics (403).
        let scoped_req = Request::get("/api/v1/status/cardinality")
            .header("Authorization", "Bearer tenant-tok")
            .header("X-Scope-OrgID", "beta:search")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = app.clone().handle(scoped_req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["data"]["totals"]["active_series"], 0);

        // Non-admin with unauthorized RouteKey header -> 403.
        let wrong_tenant = Request::get("/api/v1/status/cardinality")
            .header("Authorization", "Bearer tenant-tok")
            .header("X-Hourwing-Route-Key", "acme:pay")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert_eq!(
            app.clone().handle(wrong_tenant).await.status(),
            StatusCode::FORBIDDEN
        );

        // Non-admin with no route prefix and no route header -> 403 (global diagnostics denied).
        let unrouted_tenant = Request::get("/api/v1/status/cardinality")
            .header("Authorization", "Bearer tenant-tok")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert_eq!(
            app.clone().handle(unrouted_tenant).await.status(),
            StatusCode::FORBIDDEN
        );

        // Missing token with route header -> 401.
        let unauth_scoped = Request::get("/api/v1/status/cardinality")
            .header("X-Scope-OrgID", "beta:search")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert_eq!(
            app.clone().handle(unauth_scoped).await.status(),
            StatusCode::UNAUTHORIZED
        );

        // Admin with no route header -> 200 global diagnostics.
        let unrouted_admin = Request::get("/api/v1/status/cardinality")
            .header("Authorization", "Bearer admin-tok")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert_eq!(
            app.clone().handle(unrouted_admin).await.status(),
            StatusCode::OK
        );

        runtime.close().unwrap();
    }

    #[tokio::test]
    async fn legacy_v1_backup_split_packet_drains_bounded_body_without_reset() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = tempfile::tempdir().unwrap();
        let config = ClusterRuntimeConfig::new(root.path());
        let runtime = ClusterRuntime::open(config).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_app = Arc::clone(&app);
        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                let a = Arc::clone(&srv_app);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let a = Arc::clone(&a);
                        async move { Ok::<_, Infallible>(a.handle(req).await) }
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(true)
                        .timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(30))
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        // 1. Split-packet V1 cleanup & cut requests (headers sent, pause 100ms, then small JSON body):
        // Server must drain the small bounded body so client reads complete HTTP 400 + clean EOF (never ECONNRESET).
        for path in [
            "/api/v1/cluster/backup/cleanup",
            "/api/v1/cluster/backup/cut",
        ] {
            let body = br#"{"cut_id":"dup-cut"}"#;
            let header = format!(
                "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream.write_all(header.as_bytes()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            stream.write_all(body).await.unwrap();
            let mut reply = Vec::new();
            stream.read_to_end(&mut reply).await.unwrap_or_else(|e| {
                panic!(
                    "split-packet {path} hit transport error (bytes_received={}): {e}",
                    reply.len()
                )
            });
            let text = String::from_utf8_lossy(&reply);
            assert!(
                text.starts_with("HTTP/1.1 400 "),
                "path={path} reply={text}"
            );
            assert!(
                text.contains("legacy backup V1 endpoint"),
                "path={path} reply={text}"
            );
        }

        // 2. Oversized body (> 4 KiB) on V1 cleanup must stay bounded and still reject with HTTP 400.
        {
            let big = vec![b'x'; 16 * 1024];
            let header = format!(
                "POST /api/v1/cluster/backup/cleanup HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                big.len()
            );
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream.write_all(header.as_bytes()).await.unwrap();
            let _ = stream.write_all(&big).await;
            let mut buf = vec![0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap();
            let text = String::from_utf8_lossy(&buf[..n]);
            assert!(text.starts_with("HTTP/1.1 400 "), "oversized reply={text}");
            assert!(text.contains("legacy backup V1 endpoint"), "reply={text}");
        }

        let _ = server.await;
        runtime.close().unwrap();
    }
}
