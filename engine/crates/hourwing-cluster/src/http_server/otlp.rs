// SPDX-License-Identifier: Apache-2.0
//! OTLP/HTTP metrics at Prometheus' path, in protobuf or JSON, uncompressed or with gzip,
//! deflate or zstd, and the exemplar query API.

use super::*;
use hourwing_remote::otlp;
use miniz_oxide::inflate::stream::{inflate, InflateState};
use miniz_oxide::{DataFormat, MZError, MZFlush, MZStatus};
use std::borrow::Cow;
use std::io::{self, Read as _};

pub(super) const PATH: &str = "/api/v1/otlp/v1/metrics";
/// The largest zstd window a request may use, 16 MiB, so that a frame cannot demand more.
const ZSTD_WINDOW_LOG: u32 = 24;
/// Decoded OTLP is expanded into its request model and Remote Write chunks; reserve for both.
const MODEL_FACTOR: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Format {
    Protobuf,
    Json,
}

impl Format {
    fn content_type(self) -> &'static str {
        match self {
            Self::Protobuf => "application/x-protobuf",
            Self::Json => "application/json",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Encoding {
    Identity,
    Gzip,
    Deflate,
    Zstd,
}

/// An OTLP/HTTP failure carries a `google.rpc.Status` in the request's format.
fn status_reply(format: Format, code: StatusCode, message: &str) -> Response<Full<Bytes>> {
    let grpc = match code.as_u16() {
        400 | 413 | 415 => 3,
        401 => 16,
        403 => 7,
        429 => 8,
        503 => 14,
        504 => 4,
        _ => 13,
    };
    let body = match format {
        Format::Protobuf => otlp::encode_status_protobuf(grpc, message),
        Format::Json => otlp::encode_status_json(grpc, message),
    };
    let mut reply = plain_reply(code, body);
    reply.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(format.content_type()),
    );
    reply
}

fn request_format(headers: &HeaderMap) -> Option<Format> {
    let value = single_header(headers, header::CONTENT_TYPE).ok()??;
    let media = value.split(';').next().unwrap_or_default().trim();
    if media.eq_ignore_ascii_case("application/x-protobuf")
        || media.eq_ignore_ascii_case("application/protobuf")
    {
        Some(Format::Protobuf)
    } else if media.eq_ignore_ascii_case("application/json") {
        Some(Format::Json)
    } else {
        None
    }
}

fn request_encoding(headers: &HeaderMap) -> Option<Encoding> {
    let Ok(value) = single_header(headers, header::CONTENT_ENCODING) else {
        return None;
    };
    match value.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
        None | Some("" | "identity") => Some(Encoding::Identity),
        Some("gzip" | "x-gzip") => Some(Encoding::Gzip),
        Some("deflate") => Some(Encoding::Deflate),
        Some("zstd") => Some(Encoding::Zstd),
        Some(_) => None,
    }
}

enum DecodeError {
    TooLarge,
    Invalid(String),
}

fn decode_body(
    encoding: Encoding,
    body: &[u8],
    limit: usize,
) -> Result<Cow<'_, [u8]>, DecodeError> {
    let decoded = match encoding {
        Encoding::Identity => Cow::Borrowed(body),
        Encoding::Gzip => Cow::Owned(gunzip(body, limit)?),
        Encoding::Deflate => {
            let mut out = Vec::new();
            inflate_into(body, DataFormat::Zlib, &mut out, limit)?;
            Cow::Owned(out)
        }
        Encoding::Zstd => {
            let invalid = |e: io::Error| DecodeError::Invalid(format!("invalid zstd body: {e}"));
            let mut decoder = zstd::stream::read::Decoder::new(body).map_err(invalid)?;
            decoder.window_log_max(ZSTD_WINDOW_LOG).map_err(invalid)?;
            let mut out = Vec::new();
            decoder
                .take(limit as u64 + 1)
                .read_to_end(&mut out)
                .map_err(invalid)?;
            Cow::Owned(out)
        }
    };
    if decoded.len() > limit {
        return Err(DecodeError::TooLarge);
    }
    Ok(decoded)
}

/// Inflates one deflate or zlib stream into `out` and returns the input bytes it used.
fn inflate_into(
    input: &[u8],
    format: DataFormat,
    out: &mut Vec<u8>,
    limit: usize,
) -> Result<usize, DecodeError> {
    let mut state = InflateState::new_boxed(format);
    let mut used = 0;
    loop {
        let filled = out.len();
        let room = (limit + 1).saturating_sub(filled).min(filled.max(64 << 10));
        if room == 0 {
            return Err(DecodeError::TooLarge);
        }
        out.resize(filled + room, 0);
        let result = inflate(
            &mut state,
            &input[used..],
            &mut out[filled..],
            MZFlush::None,
        );
        used += result.bytes_consumed;
        out.truncate(filled + result.bytes_written);
        match result.status {
            Ok(MZStatus::StreamEnd) => return Ok(used),
            Ok(MZStatus::Ok) if result.bytes_consumed + result.bytes_written > 0 => {}
            Ok(_) | Err(MZError::Buf) => {
                return Err(DecodeError::Invalid("truncated compressed body".into()))
            }
            Err(_) => return Err(DecodeError::Invalid("invalid compressed body".into())),
        }
    }
}

const fn crc32_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                0xedb8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

const CRC32: [u32; 256] = crc32_table();

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0u32, |crc, &b| {
        CRC32[((crc ^ u32::from(b)) & 0xff) as usize] ^ (crc >> 8)
    })
}

/// RFC 1952, including concatenated members as Go's reader accepts them.
fn gunzip(mut input: &[u8], limit: usize) -> Result<Vec<u8>, DecodeError> {
    let invalid = |m: &str| DecodeError::Invalid(format!("invalid gzip body: {m}"));
    let mut out = Vec::new();
    loop {
        if input.len() < 10 || input[..3] != [0x1f, 0x8b, 8] {
            return Err(invalid("bad header"));
        }
        let flags = input[3];
        if flags & 0xe0 != 0 {
            return Err(invalid("reserved flags"));
        }
        let mut at = 10;
        if flags & 4 != 0 {
            let extra = input
                .get(at..at + 2)
                .ok_or_else(|| invalid("truncated header"))?;
            at += 2 + usize::from(u16::from_le_bytes([extra[0], extra[1]]));
        }
        for flag in [8, 16] {
            if flags & flag != 0 {
                let rest = input.get(at..).ok_or_else(|| invalid("truncated header"))?;
                let end = rest
                    .iter()
                    .position(|&b| b == 0)
                    .ok_or_else(|| invalid("truncated header"))?;
                at += end + 1;
            }
        }
        if flags & 2 != 0 {
            at += 2;
        }
        let body = input.get(at..).ok_or_else(|| invalid("truncated header"))?;
        let start = out.len();
        at += inflate_into(body, DataFormat::Raw, &mut out, limit)?;
        let Some(&[c0, c1, c2, c3, s0, s1, s2, s3]) = input.get(at..at + 8) else {
            return Err(invalid("truncated trailer"));
        };
        let crc = u32::from_le_bytes([c0, c1, c2, c3]);
        let size = u32::from_le_bytes([s0, s1, s2, s3]);
        if crc32(&out[start..]) != crc || (out.len() - start) as u32 != size {
            return Err(invalid("checksum mismatch"));
        }
        input = &input[at + 8..];
        if input.is_empty() {
            return Ok(out);
        }
    }
}

impl ClusterHttpApp {
    pub(super) async fn handle_otlp<B: ClusterRequestBody>(
        &self,
        req: Request<B>,
        raw_uri: String,
    ) -> Response<Full<Bytes>> {
        let _elapsed = crate::latency::WRITE.timer();
        self.runtime.record_write_request();
        let headers = req.headers();
        let Some(format) = request_format(headers) else {
            self.runtime.record_write_rejected();
            let mut reply = status_reply(
                Format::Protobuf,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "OTLP requires Content-Type application/x-protobuf or application/json",
            );
            reply.headers_mut().insert(
                header::ACCEPT,
                HeaderValue::from_static("application/x-protobuf, application/json"),
            );
            return reply;
        };
        let reject = |code: StatusCode, message: &str| {
            self.runtime.record_write_rejected();
            status_reply(format, code, message)
        };
        let declared = headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok());
        let Some(encoding) = request_encoding(headers) else {
            let mut reply = reject(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "OTLP accepts Content-Encoding gzip, deflate, zstd or none",
            );
            reply.headers_mut().insert(
                header::ACCEPT_ENCODING,
                HeaderValue::from_static("gzip, deflate, zstd"),
            );
            // Closing over a split POST can reset the connection before the client reads
            // the 415. Only drain bodies that fit the existing 4 KiB rejection budget.
            // Polling an Expect body would invite the upload with 100 Continue.
            if matches!(declared, Some(1..=4096)) && !headers.contains_key(header::EXPECT) {
                Self::drain_bounded_rejected_body(req).await;
            }
            return reply;
        };
        if declared.is_some_and(|n| n > MAX_WRITE_BODY_BYTES) {
            return reject(StatusCode::PAYLOAD_TOO_LARGE, "body too large");
        }
        let want = declared.unwrap_or(MAX_WRITE_BODY_BYTES).max(1);
        let decoded_limit = MAX_WRITE_DECODED_BYTES.min(want.saturating_mul(16).max(1 << 20));
        let cost = want
            .saturating_add(decoded_limit.saturating_mul(MODEL_FACTOR))
            .min(self.runtime.config().memory.write_bytes());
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
            Ok(Err(_)) => {
                return status_reply(format, StatusCode::SERVICE_UNAVAILABLE, "shutting down")
            }
            Err(_) => {
                self.runtime.record_write_error();
                return status_reply(
                    format,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "write admission timed out",
                );
            }
        };
        let raw_headers = collect_raw_headers(req.headers());
        let body = match tokio::time::timeout(
            BODY_DEADLINE,
            Limited::new(req.into_body(), MAX_WRITE_BODY_BYTES).collect(),
        )
        .await
        {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(e)) => return reject(StatusCode::BAD_REQUEST, &format!("read body: {e}")),
            Err(_) => {
                return reject(
                    StatusCode::REQUEST_TIMEOUT,
                    "request body not received in time",
                )
            }
        };

        let rt = Arc::clone(&self.runtime);
        let task = tokio::task::spawn_blocking(move || {
            let _permits = permits;
            let decoded = decode_body(encoding, &body, decoded_limit).map_err(|e| match e {
                DecodeError::TooLarge => {
                    ClusterHttpError::new(413, "bad_data", "decoded body too large", true)
                }
                DecodeError::Invalid(message) => ClusterHttpError::bad_data(message),
            })?;
            let request = match format {
                Format::Protobuf => otlp::decode_protobuf(&decoded).map_err(|e| {
                    ClusterHttpError::bad_data(format!("invalid OTLP protobuf: {}", e.0))
                })?,
                Format::Json => otlp::decode_json(&decoded).map_err(ClusterHttpError::bad_data)?,
            };
            let borrowed: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.ingest_otlp(&raw_uri, &borrowed, &request)
        })
        .await;

        match task {
            Ok(Ok((conversion, _written))) => {
                if conversion.rejected_points > 0 {
                    self.runtime.record_write_rejected();
                }
                let message = conversion.message();
                let body = match format {
                    Format::Protobuf => {
                        otlp::encode_response_protobuf(conversion.rejected_points, &message)
                    }
                    Format::Json => {
                        otlp::encode_response_json(conversion.rejected_points, &message)
                    }
                };
                let mut reply = plain_reply(StatusCode::OK, body);
                reply.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static(format.content_type()),
                );
                reply
            }
            Ok(Err(err)) => {
                if err.is_client_rejection {
                    self.runtime.record_write_rejected();
                } else {
                    self.runtime.record_write_error();
                }
                status_reply(format, status_from_u16(err.status_code), &err.message)
            }
            Err(join_err) => {
                self.runtime.record_write_error();
                status_reply(
                    format,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("ingest task: {join_err}"),
                )
            }
        }
    }

    pub(super) async fn handle_query_exemplars<B: ClusterRequestBody>(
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
        let params = match read_urlencoded_form(req).await {
            Ok(params) => params,
            Err(reply) => return reply,
        };
        let rt = Arc::clone(&self.runtime);
        let result = tokio::task::spawn_blocking(move || {
            let borrowed: Vec<(&[u8], &[u8])> = raw_headers
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            rt.query_exemplars_response(&raw_uri, &borrowed, &params)
                .map(|bytes| attach_permit(bytes, permit))
        })
        .await;
        match result {
            Ok(Ok(bytes)) => json_bytes_response(StatusCode::OK, bytes),
            Ok(Err(err)) => json_error_response(&err),
            Err(join_err) => api_error_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("exemplar query task: {join_err}"),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gzip_member(data: &[u8], header_extra: &[u8], flags: u8) -> Vec<u8> {
        let mut out = vec![0x1f, 0x8b, 8, flags, 0, 0, 0, 0, 0, 255];
        out.extend_from_slice(header_extra);
        out.extend(miniz_oxide::deflate::compress_to_vec(data, 6));
        out.extend(crc32(data).to_le_bytes());
        out.extend((data.len() as u32).to_le_bytes());
        out
    }

    fn decode(encoding: Encoding, body: &[u8], limit: usize) -> Result<Vec<u8>, String> {
        decode_body(encoding, body, limit)
            .map(|b| b.into_owned())
            .map_err(|e| match e {
                DecodeError::TooLarge => "too large".to_owned(),
                DecodeError::Invalid(m) => m,
            })
    }

    #[test]
    fn gzip_deflate_and_zstd_bodies_decode_within_their_limit() {
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| (i % 251).to_le_bytes())
            .collect();
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);

        let mut gzip = gzip_member(&data[..1000], b"\x02\x00ab", 4);
        gzip.extend(gzip_member(&data[1000..], b"name\0", 8));
        assert_eq!(decode(Encoding::Gzip, &gzip, data.len()).unwrap(), data);
        assert_eq!(
            decode(Encoding::Gzip, &gzip, data.len() - 1).unwrap_err(),
            "too large"
        );
        let mut corrupt = gzip.clone();
        let n = corrupt.len();
        corrupt[n - 5] ^= 1;
        assert!(decode(Encoding::Gzip, &corrupt, data.len()).is_err());
        assert!(decode(Encoding::Gzip, &gzip[..gzip.len() - 3], data.len()).is_err());
        assert!(decode(Encoding::Gzip, b"not gzip at all", data.len()).is_err());

        let zlib = miniz_oxide::deflate::compress_to_vec_zlib(&data, 6);
        assert_eq!(decode(Encoding::Deflate, &zlib, data.len()).unwrap(), data);
        let mut bad_adler = zlib.clone();
        let n = bad_adler.len();
        bad_adler[n - 1] ^= 1;
        assert!(decode(Encoding::Deflate, &bad_adler, data.len()).is_err());

        let zstd = zstd::bulk::compress(&data, 3).unwrap();
        assert_eq!(decode(Encoding::Zstd, &zstd, data.len()).unwrap(), data);
        assert_eq!(decode(Encoding::Zstd, &zstd, 10).unwrap_err(), "too large");
        assert_eq!(decode(Encoding::Identity, b"abc", 3).unwrap(), b"abc");
        assert_eq!(
            decode(Encoding::Identity, b"abcd", 3).unwrap_err(),
            "too large"
        );
    }

    #[test]
    fn content_headers_select_the_format_and_encoding() {
        let headers = |pairs: &[(&'static str, &'static str)]| {
            let mut map = HeaderMap::new();
            for (k, v) in pairs {
                map.append(*k, HeaderValue::from_static(v));
            }
            map
        };
        assert!(
            request_format(&headers(&[("content-type", "application/x-protobuf")]))
                == Some(Format::Protobuf)
        );
        assert!(
            request_format(&headers(&[(
                "content-type",
                "application/json; charset=utf-8"
            )])) == Some(Format::Json)
        );
        assert!(request_format(&headers(&[("content-type", "text/plain")])).is_none());
        assert!(request_format(&headers(&[])).is_none());
        assert_eq!(request_encoding(&headers(&[])), Some(Encoding::Identity));
        assert_eq!(
            request_encoding(&headers(&[("content-encoding", "GZIP")])),
            Some(Encoding::Gzip)
        );
        assert_eq!(
            request_encoding(&headers(&[("content-encoding", "br")])),
            None
        );
        assert_eq!(
            request_encoding(&headers(&[
                ("content-encoding", "gzip"),
                ("content-encoding", "zstd")
            ])),
            None
        );
    }

    #[tokio::test]
    async fn unsupported_encoding_drains_only_small_split_posts_before_415() {
        use crate::runtime::ClusterRuntimeConfig;
        use std::task::Poll;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = tempfile::tempdir().unwrap();
        let runtime = ClusterRuntime::open(ClusterRuntimeConfig::new(root.path())).unwrap();
        let app = ClusterHttpApp::new(runtime.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cases = [
            ("Content-Length: 2", true),
            ("Content-Length: 2\r\nExpect: 100-continue", false),
            ("Content-Length: 4097", false),
            ("Transfer-Encoding: chunked", false),
        ];
        for (framing, split) in cases {
            let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let send_body = tokio::sync::Notify::new();
            let svc = service_fn(|req: Request<hyper::body::Incoming>| async {
                // Only release the second write after polling the real handler on headers
                // alone. This catches an early return even when TCP delivers the whole 415.
                let mut reply = std::pin::pin!(app.clone().handle(req));
                let first = futures_util::poll!(&mut reply);
                assert_eq!(first.is_pending(), split, "{framing}");
                let reply = match first {
                    Poll::Ready(reply) => reply,
                    Poll::Pending => {
                        send_body.notify_one();
                        reply.await
                    }
                };
                Ok::<_, Infallible>(reply)
            });
            let conn = http1::Builder::new()
                .timer(TokioTimer::new())
                .serve_connection(TokioIo::new(stream), svc);
            let request = format!(
                "POST /r/m3-dual-a:checkout{PATH} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Encoding: br\r\n{framing}\r\n\r\n"
            );
            let mut wire = String::new();
            let exchange = async {
                client.write_all(request.as_bytes()).await.unwrap();
                if split {
                    send_body.notified().await;
                    client.write_all(b"{}").await.unwrap();
                }
                client.read_to_string(&mut wire).await.unwrap();
            };
            let (served, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(conn, exchange)
            })
            .await
            .expect("HTTP exchange did not close");
            served.unwrap();
            let (head, body) = wire.split_once("\r\n\r\n").unwrap();
            assert!(head.starts_with("HTTP/1.1 415 "), "{wire}");
            for field in [
                "content-type: application/json",
                "accept-encoding: gzip, deflate, zstd",
                &format!("content-length: {}", body.len()),
            ] {
                assert!(
                    head.lines().any(|s| s.eq_ignore_ascii_case(field)),
                    "{wire}"
                );
            }
            assert_eq!(
                body,
                r#"{"code":3,"message":"OTLP accepts Content-Encoding gzip, deflate, zstd or none"}"#
            );
        }
        let metrics = runtime.metrics_snapshot();
        assert_eq!(metrics.write_requests, cases.len() as u64);
        assert_eq!(metrics.write_rejected, metrics.write_requests);
        assert_eq!(metrics.samples_ingested, 0);
        assert_eq!(metrics.write_errors, 0);
        runtime.close().unwrap();
    }
}
