//! Read-only endpoints used by the stock query and TSDB pages.

use super::inspection::{api_error, params, JsonResponse};
use super::remote_read::with_read_slot;
use super::{json_response, method_not_allowed, reply, App, WritePath};
use bytes::Bytes;
use hourwing_promql::parser::{parse, Expr};
use hyper::body::Incoming;
use hyper::header::{HeaderValue, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS};
use hyper::{Method, Request, StatusCode};
use serde_json::{json, Value};

mod ast;
mod format;
mod status;
#[cfg(test)]
mod tests;

pub(super) fn handles(path: &str) -> bool {
    Operation::for_path(path).is_some() || status::Info::for_path(path).is_some()
}

/// The query page switches from EventSource to polling on HTTP 204.
pub(super) fn notifications(method: &Method, path: &str) -> Option<JsonResponse> {
    match path {
        "/api/v1/notifications" if method == Method::GET => Some(success(json!([]))),
        "/api/v1/notifications/live" if method == Method::GET => {
            Some(reply(StatusCode::NO_CONTENT, Bytes::new()))
        }
        "/api/v1/notifications" | "/api/v1/notifications/live" => Some(method_not_allowed("GET")),
        _ => None,
    }
}

impl<W: WritePath> App<W> {
    pub(super) async fn query_ui(&self, req: Request<Incoming>) -> JsonResponse {
        let path = req.uri().path();
        let get = req.method() == Method::GET;
        if let Some(info) = status::Info::for_path(path) {
            if !get {
                return method_not_allowed("GET");
            }
            return self.ui_status(info, req).await;
        }
        let Some(operation) = Operation::for_path(path) else {
            return reply(StatusCode::NOT_FOUND, "not found");
        };
        if !get && req.method() != Method::POST {
            return method_not_allowed("GET, POST");
        }
        let Ok(permit) = self.inspection_slots.clone().try_acquire_owned() else {
            return api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "inspection is busy",
            );
        };
        let form = match params::form(req).await {
            Ok(form) => form,
            Err(response) => return response,
        };
        match tokio::task::spawn_blocking(move || {
            if let Operation::Exemplars = operation {
                if let Err(e) = params::time_range(&form) {
                    return api_error(StatusCode::BAD_REQUEST, "bad_data", &e.to_string());
                }
            }
            let query = params::first(&form, "query").unwrap_or_default();
            let expr = match parse(query) {
                Ok(expr) => expr,
                Err(e) => {
                    return api_error(
                        StatusCode::BAD_REQUEST,
                        "bad_data",
                        &format!(
                            "invalid parameter \"query\": {}",
                            super::promql::parse_error(&e)
                        ),
                    )
                }
            };
            let data = match operation {
                Operation::Parse => {
                    if let Some(value) = ast::nonfinite_fill(&expr) {
                        let mut response = reply(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!(
                                "v1.Response.Data: unsupported value: {}\n",
                                ast::number(value)
                            ),
                        );
                        response.headers_mut().insert(
                            CONTENT_TYPE,
                            HeaderValue::from_static("text/plain; charset=utf-8"),
                        );
                        response
                            .headers_mut()
                            .insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
                        return response;
                    }
                    ast::describe(&expr)
                }
                Operation::Format => Value::String(format::pretty(&expr)),
                Operation::Exemplars if !has_selector(&expr) => {
                    return reply(StatusCode::NO_CONTENT, Bytes::new());
                }
                // Standalone ingestion rejects exemplars.
                Operation::Exemplars => json!([]),
            };
            let bytes = json!({"status":"success","data":data})
                .to_string()
                .into_bytes();
            json_response(StatusCode::OK, with_read_slot(bytes, permit))
        })
        .await
        {
            Ok(response) => response,
            Err(e) => api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &e.to_string(),
            ),
        }
    }
}

enum Operation {
    Parse,
    Format,
    Exemplars,
}

impl Operation {
    fn for_path(path: &str) -> Option<Self> {
        Some(match path {
            "/api/v1/parse_query" => Self::Parse,
            "/api/v1/format_query" => Self::Format,
            "/api/v1/query_exemplars" => Self::Exemplars,
            _ => return None,
        })
    }
}

fn success(data: Value) -> JsonResponse {
    json_response(
        StatusCode::OK,
        json!({"status":"success","data":data}).to_string(),
    )
}

pub(super) fn features() -> JsonResponse {
    success(json!({
        "api": {"admin":false, "lifecycle":false, "query_cost":false, "search":false,
                "label_values_match":true, "time_range_labels":true, "time_range_series":true},
        "ui": {"ui_v3":true, "ui_v2":false},
        "promql": {"at_modifier":true, "bool":true, "by":true, "negative_offset":true},
        "tsdb": {"exemplar_storage":false, "native_histograms":true}
    }))
}

fn has_selector(expr: &Expr) -> bool {
    match expr {
        Expr::Selector { .. } => true,
        Expr::Number(_) | Expr::String(_) => false,
        Expr::Paren(expr) | Expr::Subquery { expr, .. } | Expr::Unary { expr, .. } => {
            has_selector(expr)
        }
        Expr::Binary { lhs, rhs, .. } => has_selector(lhs) || has_selector(rhs),
        Expr::Aggregate { expr, param, .. } => {
            has_selector(expr) || param.as_deref().is_some_and(has_selector)
        }
        Expr::Call { args, .. } => args.iter().any(has_selector),
    }
}
