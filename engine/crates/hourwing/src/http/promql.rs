//! Prometheus query API over pinned local or committed shard views.

use super::inspection::{api_error, params, JsonResponse};
use super::{json_response, remote_read::with_read_slot, App, WritePath};
use hourwing_engine::store::ReadView;
use hourwing_engine::Error as StoreError;
use hourwing_faultfs::RealFs;
use hourwing_promql::eval::{Evaluator, QueryRange};
use hourwing_promql::parser::{self, Type};
use hourwing_promql::plan::plan_reads;
use hourwing_promql::{Error as EvalError, MemorySource};
use hyper::{body::Incoming, Request, StatusCode};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;

mod source;
#[cfg(test)]
mod tests;
mod wire;

pub(super) const MAX_INFLIGHT: usize = 2;
const MAX_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_STEPS: usize = 11_001;
const MAX_POINTS: usize = 2_000_000;
const MAX_EVAL_WORK: usize = 10_000_000;
const LOOKBACK_MS: i64 = 300_000;

enum Bounds {
    Instant(i64),
    Range(QueryRange),
}

struct QueryError {
    code: StatusCode,
    kind: &'static str,
    message: String,
}

#[derive(Default)]
struct QueryViews {
    stores: Vec<ReadView<RealFs>>,
    #[cfg(unix)]
    gaps: Vec<hourwing::shards::ReadGap>,
}

impl QueryError {
    fn new(code: StatusCode, kind: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            kind,
            message: message.into(),
        }
    }

    fn parameter(name: &str, error: impl std::fmt::Display) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "bad_data",
            format!("invalid parameter {name:?}: {error}"),
        )
    }

    fn cost(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, "cost_limit", message)
    }

    fn timeout() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "timeout",
            "query timed out",
        )
    }

    fn execution(error: EvalError) -> Self {
        if error.invalid_query {
            return Self::parameter("query", error.message);
        }
        if error.message.ends_with("budget exceeded") {
            return Self::cost(error.message);
        }
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, "execution", error.message)
    }

    fn response(self) -> JsonResponse {
        api_error(self.code, self.kind, &self.message)
    }
}

pub(super) fn parse_error(error: &EvalError) -> String {
    format!(
        "{}:{}: parse error: {}",
        error.line, error.column, error.message
    )
}

impl From<StoreError> for QueryError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::ReadLimit(message) => Self::cost(message),
            StoreError::Invalid(message) => Self::parameter("query", message),
            _ => Self::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                error.to_string(),
            ),
        }
    }
}

impl<W: WritePath> App<W> {
    pub(super) async fn promql(&self, req: Request<Incoming>) -> JsonResponse {
        let store = self.store.clone();
        handle(req, self.query_slots.clone(), move || {
            Ok(QueryViews {
                stores: vec![store.read_view()],
                ..Default::default()
            })
        })
        .await
    }
}

#[cfg(unix)]
pub(super) async fn sharded(
    req: Request<Incoming>,
    slots: Arc<Semaphore>,
    shards: Arc<hourwing::shards::ShardSet>,
) -> JsonResponse {
    handle(req, slots, move || {
        shards
            .with_query_coverage(|stores, gaps| {
                Ok::<_, StoreError>(QueryViews {
                    stores: Vec::from(stores.map(|s| s.read_view())),
                    gaps,
                })
            })
            .map_err(|error| {
                QueryError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "unavailable",
                    error.to_string(),
                )
            })
    })
    .await
}

#[cfg(unix)]
pub(super) async fn clustered(
    req: Request<impl super::RequestBody>,
    slots: Arc<Semaphore>,
    create_views: impl FnOnce() -> Result<Vec<ReadView<RealFs>>, StoreError> + Send + 'static,
) -> JsonResponse {
    handle(req, slots, move || {
        let stores = create_views().map_err(|error| {
            QueryError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                error.to_string(),
            )
        })?;
        Ok(QueryViews {
            stores,
            ..Default::default()
        })
    })
    .await
}

async fn handle(
    req: Request<impl super::RequestBody>,
    slots: Arc<Semaphore>,
    create_views: impl FnOnce() -> Result<QueryViews, QueryError> + Send + 'static,
) -> JsonResponse {
    let range = req.uri().path() == "/api/v1/query_range";
    let Ok(permit) = slots.try_acquire_owned() else {
        return api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "too many concurrent PromQL queries",
        );
    };
    // The fixed-reference acceptance profile enables start timestamps by
    // default. Prometheus also lets a caller override that choice per query.
    let use_start_timestamps = match req
        .headers()
        .get("x-prometheus-use-start-timestamps")
        .map(|h| h.as_bytes())
    {
        None | Some(b"" | b"1" | b"t" | b"T" | b"true" | b"True" | b"TRUE") => true,
        Some(b"0" | b"f" | b"F" | b"false" | b"False" | b"FALSE") => false,
        Some(raw) => {
            let raw = String::from_utf8_lossy(raw);
            return api_error(StatusCode::BAD_REQUEST, "bad_data", &format!(
                    "error parsing X-Prometheus-Use-Start-Timestamps header: strconv.ParseBool: parsing {raw:?}: invalid syntax"
                ));
        }
    };
    let params = match params::form(req).await {
        Ok(params) => params,
        Err(response) => return response,
    };
    let timeout = match duration_nanos(&params, "timeout") {
        Ok(Some(timeout)) if timeout > 0 => Duration::from_nanos(timeout as u64).min(MAX_TIMEOUT),
        Ok(Some(_)) => {
            return QueryError::parameter("timeout", "timeout must be positive").response()
        }
        Ok(None) => MAX_TIMEOUT,
        Err(error) => return error.response(),
    };
    let started = Instant::now();
    let deadline = started + timeout;
    let worker = tokio::task::spawn_blocking(move || {
        execute(
            create_views,
            &params,
            range,
            started,
            deadline,
            use_start_timestamps,
        )
        .map(|bytes| with_read_slot(bytes, permit))
    });
    // The worker keeps the slot until it exits, even if the client stops waiting.
    match tokio::time::timeout_at(deadline.into(), worker).await {
        Ok(Ok(Ok(bytes))) => json_response(StatusCode::OK, bytes),
        Ok(Ok(Err(error))) => error.response(),
        Ok(Err(error)) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            &format!("query task: {error}"),
        ),
        Err(_) => QueryError::timeout().response(),
    }
}

fn duration_nanos(params: &params::Params, name: &str) -> Result<Option<i64>, QueryError> {
    let Some(value) = params::first(params, name) else {
        return Ok(None);
    };
    // Numeric seconds are truncated at nanoseconds. Legacy durations are in whole milliseconds.
    let nanos = match value.parse::<f64>() {
        Ok(seconds) => {
            let nanos = seconds * 1e9;
            (i64::MIN as f64..i64::MAX as f64)
                .contains(&nanos)
                .then_some(nanos as i64)
        }
        Err(_) => parser::duration_ms(value)
            .ok()
            .and_then(|millis| millis.checked_mul(1_000_000)),
    };
    nanos
        .map(Some)
        .ok_or_else(|| QueryError::parameter(name, format!("invalid duration {value:?}")))
}

fn timestamp<T: Copy>(
    params: &params::Params,
    name: &str,
    default: Option<T>,
    parse: impl FnOnce(&str) -> Option<T>,
) -> Result<T, QueryError> {
    let raw = match (params::first(params, name), default) {
        (Some(raw), _) => raw,
        (None, Some(time)) => return Ok(time),
        (None, None) => "",
    };
    parse(raw).ok_or_else(|| {
        let quoted = parser::quote_string(raw.as_bytes());
        let error = format!("cannot parse {quoted} to a valid timestamp");
        let error = if default.is_some() {
            format!("invalid time value for '{name}': {error}")
        } else {
            error
        };
        QueryError::parameter(name, error)
    })
}

fn bounds(params: &params::Params, range: bool) -> Result<Bounds, QueryError> {
    if !range {
        let now = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(elapsed) => elapsed.as_millis() as i64,
            Err(error) => (-(error.duration().as_nanos() as i128)).div_euclid(1_000_000) as i64,
        };
        return timestamp(params, "time", Some(now), params::timestamp).map(Bounds::Instant);
    }
    let start = timestamp(params, "start", None, params::timestamp_nanos)?;
    let end = timestamp(params, "end", None, params::timestamp_nanos)?;
    if end < start {
        return Err(QueryError::parameter(
            "end",
            "end timestamp must not be before start time",
        ));
    }
    let step_ns = duration_nanos(params, "step")?
        .ok_or_else(|| QueryError::parameter("step", r#"cannot parse "" to a valid duration"#))?;
    if step_ns <= 0 {
        return Err(QueryError::parameter(
            "step",
            "zero or negative query resolution step widths are not accepted. Try a positive integer",
        ));
    }
    if step_ns < 1_000_000 {
        return Err(QueryError::parameter(
            "step",
            "query resolution must be at least 1ms",
        ));
    }
    let timing = QueryRange::from_nanos(start, end, i128::from(step_ns))
        .map_err(|error| QueryError::parameter("step", error.message))?;
    let (start, end, step) = timing.grid();
    if (i128::from(end) - i128::from(start)) / i128::from(step) >= MAX_STEPS as i128 {
        return Err(QueryError::parameter(
            "step",
            "exceeded maximum resolution of 11,000 intervals per time series",
        ));
    }
    Ok(Bounds::Range(timing))
}

fn check_deadline(deadline: Instant) -> Result<(), QueryError> {
    if Instant::now() >= deadline {
        return Err(QueryError::timeout());
    }
    Ok(())
}

fn execute(
    create_views: impl FnOnce() -> Result<QueryViews, QueryError>,
    params: &params::Params,
    range: bool,
    started: Instant,
    deadline: Instant,
    use_start_timestamps: bool,
) -> Result<Vec<u8>, QueryError> {
    check_deadline(deadline)?;
    let limit = params::limit(params).map_err(|error| QueryError::parameter("limit", error))?;
    let bounds = bounds(params, range)?;
    let lookback = duration_nanos(params, "lookback_delta")?
        .filter(|&duration| duration > 0)
        .map_or(LOOKBACK_MS, |duration| duration / 1_000_000);
    let expression = params::first(params, "query").unwrap_or_default();
    let query = parser::parse_query(expression)
        .map_err(|error| QueryError::parameter("query", parse_error(&error)))?;
    let expr = query.expr();
    if range && !matches!(expr.type_of(), Type::Scalar | Type::Vector) {
        return Err(QueryError::parameter(
            "query",
            "range query requires a scalar or instant vector expression",
        ));
    }

    let (start, end, step) = match bounds {
        Bounds::Instant(time) => (time, time, 0),
        Bounds::Range(timing) => timing.grid(),
    };
    let subquery_step = Evaluator::new(&MemorySource::default()).subquery_step;
    let windows = plan_reads(expr, start, end, step, lookback, subquery_step)
        .map_err(QueryError::execution)?;
    let source = source::load_with_views(windows, deadline, create_views)?;
    let mut evaluator = Evaluator::new(&source).with_query_positions(&query);
    evaluator.use_start_timestamps = use_start_timestamps;
    evaluator.lookback = lookback;
    evaluator.max_points = MAX_POINTS;
    evaluator.max_steps = MAX_STEPS;
    evaluator.max_eval_steps = MAX_EVAL_WORK;
    evaluator.deadline = Some(deadline);
    let evaluation_started = Instant::now();
    let value = match bounds {
        Bounds::Instant(time) => evaluator.instant(expr, time),
        Bounds::Range(timing) => evaluator.range_with_timing(expr, timing),
    };
    check_deadline(deadline)?;
    let value = source.result(value)?;
    let stats = params::first(params, "stats").map(|mode| wire::Stats {
        mode,
        execution: started.elapsed(),
        evaluation: evaluation_started.elapsed(),
    });
    wire::success(
        value,
        start,
        limit,
        stats,
        evaluator.annotations(expression),
        deadline,
    )
}
