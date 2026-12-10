use super::{reply, App, WritePath, BODY_DEADLINE, S};
use crate::http::RequestBody;
use bytes::Bytes;
use hourwing_engine::labels::{MAX_NAME_LEN, MAX_VALUE_LEN};
use hourwing_engine::query::{Matcher, Op};
#[cfg(unix)]
use hourwing_engine::store::ReadView;
use hourwing_engine::store::{ExportBudget, SeriesRef};
use hourwing_engine::Error;
#[cfg(unix)]
use hourwing_faultfs::RealFs;
use hourwing_remote::read::{
    decode_request, LabelMatcher, MatchType, Query, ReadError, SamplesResponse,
};
use hourwing_remote::{snappy_compress, snappy_decoded_len, snappy_decompress, SampleValue};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::header::{HeaderValue, CONTENT_ENCODING, CONTENT_TYPE};
use hyper::{Request, Response, StatusCode};
use tokio::sync::OwnedSemaphorePermit;

pub(super) const MAX_INFLIGHT: usize = 4;
const MAX_COMPRESSED: usize = 1 << 20;
const MAX_DECODED: usize = 4 << 20;
const MAX_RESPONSE: usize = 32 << 20;
const MAX_SERIES: u64 = 100_000;
const MAX_ROWS: usize = 2_000_000;
const REGEX_BYTES: usize = 256 << 10;

struct ResponseBody {
    bytes: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for ResponseBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

// A slow client still holds a slot while the connection retains its response buffer.
pub(super) fn with_read_slot(bytes: Vec<u8>, permit: OwnedSemaphorePermit) -> Bytes {
    Bytes::from_owner(ResponseBody {
        bytes,
        _permit: permit,
    })
}

impl<W: WritePath, R> App<W, R> {
    pub(super) async fn remote_read(
        &self,
        req: Request<impl RequestBody>,
        read: impl FnOnce(&[u8]) -> Result<Vec<u8>, Error> + Send + 'static,
    ) -> Response<Full<Bytes>> {
        let headers = req.headers();
        if headers.get(CONTENT_ENCODING).is_some_and(|value| {
            !value
                .to_str()
                .is_ok_and(|s| s.trim().eq_ignore_ascii_case("snappy"))
        }) {
            return read_error(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "remote read requires Snappy block encoding",
            );
        }
        if headers.get(CONTENT_TYPE).is_some_and(|value| {
            !value.to_str().is_ok_and(|s| {
                s.split(';')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .eq_ignore_ascii_case("application/x-protobuf")
            })
        }) {
            return read_error(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "remote read requires application/x-protobuf",
            );
        }
        let Ok(permit) = self.read_slots.clone().try_acquire_owned() else {
            return read_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "too many concurrent read requests",
            );
        };
        let body = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(req.into_body(), MAX_COMPRESSED).collect(),
        )
        .await
        {
            Ok(Ok(body)) => body.to_bytes(),
            Ok(Err(error)) if error.is::<LengthLimitError>() => {
                return read_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "remote read compressed body exceeds 1 MiB",
                );
            }
            Ok(Err(error)) => {
                return read_error(StatusCode::BAD_REQUEST, format!("read body: {error}"))
            }
            Err(_) => {
                return read_error(
                    StatusCode::REQUEST_TIMEOUT,
                    "request body not received in time",
                )
            }
        };

        let result = tokio::task::spawn_blocking(move || {
            read(&body).map(|bytes| with_read_slot(bytes, permit))
        })
        .await;
        match result {
            Ok(Ok(bytes)) => {
                let mut response = reply(StatusCode::OK, bytes);
                let headers = response.headers_mut();
                headers.insert(
                    CONTENT_TYPE,
                    HeaderValue::from_static("application/x-protobuf"),
                );
                headers.insert(CONTENT_ENCODING, HeaderValue::from_static("snappy"));
                headers.insert(
                    "x-prometheus-remote-read-version",
                    HeaderValue::from_static("0.1.0"),
                );
                response
            }
            Ok(Err(error @ Error::ReadLimit(_))) => {
                read_error(StatusCode::PAYLOAD_TOO_LARGE, error.to_string())
            }
            Ok(Err(error @ Error::Invalid(_))) => {
                read_error(StatusCode::BAD_REQUEST, error.to_string())
            }
            Ok(Err(error)) => read_error(StatusCode::SERVICE_UNAVAILABLE, error.to_string()),
            Err(error) => read_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("remote read task: {error}"),
            ),
        }
    }
}

fn read_error(code: StatusCode, message: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let mut response = reply(code, message);
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

fn protocol_error(error: ReadError) -> Error {
    match error {
        ReadError::Proto(error) => Error::invalid(format!("remote read protobuf: {}", error.0)),
        ReadError::Limit(message) => Error::ReadLimit(message),
        ReadError::UnsupportedResponse => {
            Error::invalid("no supported remote read response type (supported: SAMPLES)")
        }
    }
}

fn matchers(wire: &[LabelMatcher<'_>]) -> Result<Vec<Matcher>, Error> {
    // Prometheus uses the empty equality matcher as an all-series index key.
    if matches!(
        wire,
        [LabelMatcher {
            kind: MatchType::Eq,
            name: "",
            value: ""
        }]
    ) {
        return Ok(Vec::new());
    }
    wire.iter()
        .map(|m| {
            if m.name.is_empty() {
                return Err(Error::invalid("empty remote read matcher name"));
            }
            if m.name.len() > MAX_NAME_LEN || m.value.len() > MAX_VALUE_LEN {
                return Err(Error::ReadLimit(
                    "remote read matcher name or value is too long",
                ));
            }
            let op = match m.kind {
                MatchType::Eq => Op::Eq,
                MatchType::Ne => Op::Ne,
                MatchType::Re => Op::Re,
                MatchType::Nre => Op::Nre,
            };
            Matcher::remote_read(m.name.as_bytes(), op, m.value.as_bytes(), REGEX_BYTES)
        })
        .collect()
}

pub(super) fn execute(stores: &[&S], body: &[u8]) -> Result<Vec<u8>, Error> {
    with_queries(body, |queries| execute_queries(stores, queries))
}

#[cfg(unix)]
pub(super) fn execute_shards(
    shards: &hourwing::shards::ShardSet,
    body: &[u8],
) -> Result<Vec<u8>, Error> {
    with_queries(body, |queries| {
        let windows: Vec<_> = queries.iter().map(|q| q.start_ms..=q.end_ms).collect();
        shards.with_read_windows(&windows, |stores| execute_queries(&stores, queries))
    })
}

fn with_queries(
    body: &[u8],
    read: impl FnOnce(&[Query<'_>]) -> Result<Vec<u8>, Error>,
) -> Result<Vec<u8>, Error> {
    if snappy_decoded_len(body).map_err(|e| Error::invalid(e.0))? > MAX_DECODED {
        return Err(Error::ReadLimit("remote read decoded body exceeds 4 MiB"));
    }
    let mut raw = Vec::new();
    snappy_decompress(body, MAX_DECODED, &mut raw).map_err(|e| Error::invalid(e.0))?;
    read(&decode_request(&raw).map_err(protocol_error)?)
}

fn execute_queries(stores: &[&S], queries: &[Query<'_>]) -> Result<Vec<u8>, Error> {
    query_response(queries, |query, matchers, budget, response| {
        for store in stores {
            store.export_typed_bounded(
                matchers,
                query.start_ms,
                query.end_ms,
                budget,
                |series, times, values| push_series(response, series, times, values),
            )?;
        }
        Ok(())
    })
}

#[cfg(unix)]
pub(super) fn execute_views(stores: &[ReadView<RealFs>], body: &[u8]) -> Result<Vec<u8>, Error> {
    with_queries(body, |queries| {
        query_response(queries, |query, matchers, budget, response| {
            for view in stores {
                view.export_with_start_timestamps_bounded(
                    matchers,
                    query.start_ms,
                    query.end_ms,
                    budget,
                    |series, times, values, _| push_series(response, series, times, values),
                )?;
            }
            Ok(())
        })
    })
}

fn push_series(
    response: &mut SamplesResponse,
    series: SeriesRef<'_>,
    times: &[i64],
    values: &[SampleValue],
) -> Result<(), Error> {
    let mut labels = Vec::new();
    series.labels(&mut labels);
    response
        .push_mixed_series(&labels, times, values)
        .map_err(protocol_error)
}

fn query_response(
    queries: &[Query<'_>],
    export: impl Fn(
        &Query<'_>,
        &[Matcher],
        &mut ExportBudget,
        &mut SamplesResponse,
    ) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    let mut response = SamplesResponse::new(MAX_RESPONSE);
    let mut budget = ExportBudget::new(MAX_SERIES, MAX_ROWS);
    for query in queries {
        let matchers = matchers(&query.matchers)?;
        export(query, &matchers, &mut budget, &mut response)?;
        response.finish_result().map_err(protocol_error)?;
    }
    Ok(snappy_compress(&response.into_bytes()))
}
