use super::{json_response, query_params, remote_read::with_read_slot, App, WritePath};
use crate::http::RequestBody;
use bytes::Bytes;
use hourwing_engine::{metric_metadata::Catalog, Error};
use http_body_util::Full;
use hyper::{Request, Response, StatusCode};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

struct MetadataParams {
    metric: Option<String>,
    limit: usize,
    per_metric: usize,
}

fn params(req: &Request<impl RequestBody>) -> Result<MetadataParams, &'static str> {
    let mut result = MetadataParams {
        metric: None,
        limit: usize::MAX,
        per_metric: usize::MAX,
    };
    let params = query_params(req.uri());
    let find = |name: &str| {
        params
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
            .filter(|s| !s.is_empty())
    };
    if let Some(metric) = find("metric") {
        result.metric = Some(metric.to_owned());
    }
    if let Some(limit) = find("limit") {
        let count = limit
            .parse::<isize>()
            .map_err(|_| "limit must be an integer")?;
        result.limit = usize::try_from(count).unwrap_or(usize::MAX);
    }
    if let Some(limit) = find("limit_per_metric") {
        let count = limit
            .parse::<isize>()
            .map_err(|_| "limit_per_metric must be an integer")?;
        if count > 0 {
            result.per_metric = count as usize;
        }
    }
    Ok(result)
}

impl<W: WritePath, R> App<W, R> {
    pub(super) async fn metric_metadata<const N: usize>(
        &self,
        req: Request<impl RequestBody>,
        capture: impl FnOnce() -> Result<[Arc<Catalog>; N], Error> + Send + 'static,
    ) -> Response<Full<Bytes>> {
        let params = match params(&req) {
            Ok(params) => params,
            Err(message) => return error(StatusCode::BAD_REQUEST, "bad_data", message),
        };
        let Ok(permit) = self.read_slots.clone().try_acquire_owned() else {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent read requests",
            );
        };
        let result = tokio::task::spawn_blocking(move || {
            // Capture first, even when the filters will return no families.
            let catalogs = capture()?;
            let selected: BTreeMap<_, _> = match &params.metric {
                _ if params.limit == 0 => BTreeMap::new(),
                Some(metric) => catalogs
                    .iter()
                    .filter_map(|catalog| catalog.families().get_key_value(metric))
                    .collect(),
                None => catalogs
                    .iter()
                    .flat_map(|catalog| catalog.families())
                    .collect(),
            };
            let data: BTreeMap<_, Vec<Value>> = selected
                .into_iter()
                .take(params.limit)
                .map(|(name, entries)| {
                    let records = entries
                        .iter()
                        .take(params.per_metric)
                        .map(|entry| {
                            json!({
                                "type": entry.kind,
                                "help": entry.help,
                                "unit": entry.unit,
                            })
                        })
                        .collect();
                    (name, records)
                })
                .collect();
            let body = serde_json::to_vec(&json!({"status": "success", "data": data})).unwrap();
            Ok::<_, Error>(with_read_slot(body, permit))
        })
        .await;
        match result {
            Ok(Ok(body)) => json_response(StatusCode::OK, body),
            Ok(Err(err)) => error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                &err.to_string(),
            ),
            Err(_) => error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "metadata task failed",
            ),
        }
    }
}

fn error(code: StatusCode, kind: &str, message: &str) -> Response<Full<Bytes>> {
    json_response(
        code,
        json!({"status": "error", "errorType": kind, "error": message}).to_string(),
    )
}
