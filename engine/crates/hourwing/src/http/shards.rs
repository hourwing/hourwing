//! Public routes that have a committed view of the fixed shard set.
use super::*;
use hourwing::shards::{ShardSet, MAX_REPAIR_BYTES};
use hourwing_engine::store::SuccessorBinding;
use hyper::body::Incoming;

#[cfg(test)]
mod tests;

const REPAIR_PATH: &str = "/-/hourwing/repair/";

fn repair_digest(headers: &HeaderMap, name: &'static str) -> Option<[u8; 32]> {
    let value = single_header(headers, HeaderName::from_static(name)).ok()??;
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(digest)
}

pub async fn serve_shards(writer: Arc<ShardSet>, listen: &str) -> Result<(), String> {
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|e| format!("bind {listen}: {e}"))?;
    let app = Arc::new(App::with_store((), writer));
    let route = {
        let app = app.clone();
        move |req| app.clone().route_shards(req)
    };
    let result = serve_routes(listener, route).await;
    app.inflight.close();
    app.credits.close();
    result
}

impl App<ShardSet, ()> {
    async fn coverage_status(&self) -> Response<Full<Bytes>> {
        let Ok(permit) = self.inspection_slots.clone().try_acquire_owned() else {
            return reply(
                StatusCode::SERVICE_UNAVAILABLE,
                "too many concurrent inspection requests",
            );
        };
        let writer = self.writer.clone();
        match tokio::task::spawn_blocking(move || {
            let data = writer.coverage_status()?;
            let body = serde_json::json!({"status": "success", "data": data});
            Ok::<_, Error>(remote_read::with_read_slot(
                body.to_string().into_bytes(),
                permit,
            ))
        })
        .await
        {
            Ok(Ok(body)) => json_response(StatusCode::OK, body),
            Ok(Err(error)) => error_response(&error),
            Err(error) => reply(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
        }
    }

    async fn repair_history(
        &self,
        req: Request<Incoming>,
        shard: usize,
        seq: u64,
    ) -> Response<Full<Bytes>> {
        let headers = req.headers();
        let (Some(seed), Some(committed_config)) = (
            repair_digest(headers, "x-hourwing-seed-sha256"),
            repair_digest(headers, "x-hourwing-config-sha256"),
        ) else {
            return reply(
                StatusCode::BAD_REQUEST,
                "history repair requires seed and configuration SHA-256 headers",
            );
        };
        let binding = SuccessorBinding {
            seed,
            committed_config,
        };
        let Ok(permit) = self.repair_slot.clone().try_acquire_owned() else {
            return reply(
                StatusCode::SERVICE_UNAVAILABLE,
                "another history repair is in progress",
            );
        };
        if !single_header(headers, header::CONTENT_ENCODING)
            .is_ok_and(|value| value.is_none_or(|value| value.eq_ignore_ascii_case("identity")))
        {
            return reply(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "history repair requires raw seed part bytes",
            );
        }
        let length = req
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        if length.is_some_and(|n| n > MAX_REPAIR_BYTES) {
            return reply(
                StatusCode::PAYLOAD_TOO_LARGE,
                "history repair body exceeds 256 MiB",
            );
        }
        let writer = self.writer.clone();
        let (size, permit) = match tokio::task::spawn_blocking(move || {
            writer
                .history_repair_size(shard, seq, binding)
                .map(|size| (size, permit))
        })
        .await
        {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => return error_response(&error),
            Err(error) => return reply(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
        };
        if length.is_some_and(|n| n != size as u64) {
            return reply(
                StatusCode::BAD_REQUEST,
                "history repair length differs from seed part size",
            );
        }

        // Copy each inbound frame into one exact-size allocation. Collecting and
        // coalescing all frames first can temporarily hold two complete uploads.
        let mut body = req.into_body();
        let received = tokio::time::timeout(BODY_DEADLINE, async {
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(size).map_err(|_| {
                reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "history repair body allocation failed",
                )
            })?;
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(|error| {
                    reply(StatusCode::BAD_REQUEST, format!("repair body: {error}"))
                })?;
                if let Ok(data) = frame.into_data() {
                    if data.len() > size - bytes.len() {
                        return Err(reply(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "history repair body exceeds seed part size",
                        ));
                    }
                    bytes.extend_from_slice(&data);
                }
            }
            if bytes.len() != size {
                return Err(reply(
                    StatusCode::BAD_REQUEST,
                    "history repair body is shorter than seed part size",
                ));
            }
            Ok(bytes)
        })
        .await;
        let bytes = match received {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(response)) => return response,
            Err(_) => {
                return reply(
                    StatusCode::REQUEST_TIMEOUT,
                    "history repair body not received in time",
                )
            }
        };

        let writer = self.writer.clone();
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            writer.repair_history_part(shard, seq, binding, bytes)
        })
        .await
        {
            Ok(Ok(_)) => reply(StatusCode::NO_CONTENT, ""),
            Ok(Err(error)) => error_response(&error),
            Err(error) => reply(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
        }
    }

    async fn route_shards(
        self: Arc<Self>,
        req: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        use inspection::Endpoint;

        if let Some(target) = req.uri().path().strip_prefix(REPAIR_PATH) {
            if req.method() != Method::POST {
                return Ok(method_not_allowed("POST"));
            }
            let target = target.split_once('/').and_then(|(shard, seq)| {
                let shard = match shard {
                    "0" => 0,
                    "1" => 1,
                    _ => return None,
                };
                if !seq.bytes().all(|byte| byte.is_ascii_digit()) {
                    return None;
                }
                Some((shard, seq.parse::<u64>().ok()?))
            });
            let Some((shard, seq)) = target else {
                return Ok(reply(
                    StatusCode::BAD_REQUEST,
                    "expected a repair shard and numeric part sequence",
                ));
            };
            return Ok(self.repair_history(req, shard, seq).await);
        }
        if let Some(response) = query_ui::notifications(req.method(), req.uri().path()) {
            return Ok(response);
        }
        if let Some(endpoint) = inspection::Discovery::from_path(req.uri().path()) {
            let writer = self.writer.clone();
            return Ok(self
                .discover(req, endpoint, move |range| {
                    writer.with_read_windows(std::slice::from_ref(range), |stores| {
                        Ok(Vec::from(stores.map(S::read_view)))
                    })
                })
                .await);
        }
        Ok(match (req.method(), req.uri().path()) {
            (&Method::POST, "/api/v1/write" | "/api/v1/push") => self.write(req).await,
            (&Method::POST, "/api/v1/read") => {
                let writer = self.writer.clone();
                self.remote_read(req, move |body| remote_read::execute_shards(&writer, body))
                    .await
            }
            (_, "/api/v1/read" | "/api/v1/write" | "/api/v1/push") => method_not_allowed("POST"),
            (&Method::GET | &Method::POST, "/api/v1/query" | "/api/v1/query_range") => {
                promql::sharded(req, self.query_slots.clone(), self.writer.clone()).await
            }
            (_, "/api/v1/query" | "/api/v1/query_range") => method_not_allowed("GET, POST"),
            (&Method::GET, "/api/v1/status/tsdb") => {
                self.inspect_shards(req, Endpoint::Status).await
            }
            (&Method::GET, "/api/v1/status/tsdb/blocks") => {
                self.inspect_shards(req, Endpoint::Blocks).await
            }
            (&Method::GET, "/api/v1/status/coverage") => self.coverage_status().await,
            (&Method::GET, "/api/v1/features") => query_ui::features(),
            (&Method::GET, "/tsdb-status" | "/tsdb-status/") => {
                let mut response = reply(
                    StatusCode::OK,
                    include_str!("../../assets/shard-status.html"),
                );
                response.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/html; charset=utf-8"),
                );
                response
            }
            (
                _,
                "/api/v1/status/tsdb"
                | "/api/v1/status/tsdb/blocks"
                | "/api/v1/status/coverage"
                | "/api/v1/features"
                | "/tsdb-status"
                | "/tsdb-status/",
            ) => method_not_allowed("GET"),
            (&Method::GET, "/health") => {
                let writer = self.writer.clone();
                match tokio::task::spawn_blocking(move || {
                    writer.with_committed(|_| Ok::<_, Error>(()))
                })
                .await
                {
                    Ok(Ok(())) => reply(StatusCode::OK, "OK"),
                    Ok(Err(error)) => error_response(&error),
                    Err(error) => reply(StatusCode::SERVICE_UNAVAILABLE, error.to_string()),
                }
            }
            (&Method::GET, "/api/v1/metadata") => {
                let writer = self.writer.clone();
                self.metric_metadata(req, move || writer.metric_metadata())
                    .await
            }
            (_, "/api/v1/metadata" | "/health") => method_not_allowed("GET"),
            _ => reply(
                StatusCode::NOT_FOUND,
                "endpoint unavailable in two-shard mode",
            ),
        })
    }
}
