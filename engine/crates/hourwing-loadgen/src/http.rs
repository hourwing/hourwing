//! Tiny HTTP/1.1 client helpers on hyper 1 (one connection per caller, keep-alive).

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::SendRequest;
use hyper::{Request, Uri};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

pub type Sender = SendRequest<Full<Bytes>>;

#[derive(Clone, Debug)]
pub struct Target {
    /// `host:port`, used for connecting and as the `Host` header.
    pub authority: String,
    /// Origin-form request target (path and query).
    pub path: String,
}

pub fn parse_url(url: &str) -> Result<Target, String> {
    let uri: Uri = url.parse().map_err(|e| format!("bad url {url:?}: {e}"))?;
    if uri.scheme_str() != Some("http") {
        return Err(format!("only http:// urls are supported: {url:?}"));
    }
    let host = uri.host().ok_or_else(|| format!("no host in {url:?}"))?;
    let port = uri.port_u16().unwrap_or(80);
    let path = uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| "/".into());
    Ok(Target {
        authority: format!("{host}:{port}"),
        path,
    })
}

pub async fn connect(authority: &str) -> Result<Sender, String> {
    let stream = TcpStream::connect(authority)
        .await
        .map_err(|e| format!("connect {authority}: {e}"))?;
    let _ = stream.set_nodelay(true);
    let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| format!("handshake {authority}: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(sender)
}

/// One-shot GET (or POST with an empty body) on a fresh connection; returns status and body.
pub async fn request(method: &str, url: &str) -> Result<(u16, Bytes), String> {
    let t = parse_url(url)?;
    let mut s = connect(&t.authority).await?;
    let req = Request::builder()
        .method(method)
        .uri(&t.path)
        .header("host", &t.authority)
        .body(Full::new(Bytes::new()))
        .map_err(|e| e.to_string())?;
    let resp = s
        .send_request(req)
        .await
        .map_err(|e| format!("{method} {url}: {e}"))?;
    let status = resp.status().as_u16();
    let body = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| format!("{method} {url}: body: {e}"))?
        .to_bytes();
    Ok((status, body))
}

/// Percent-encodes everything except RFC 3986 unreserved characters.
pub fn urlencode(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 3);
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_urls() {
        let t = parse_url("http://127.0.0.1:8428/api/v1/write").unwrap();
        assert_eq!(t.authority, "127.0.0.1:8428");
        assert_eq!(t.path, "/api/v1/write");
        let t = parse_url("http://localhost").unwrap();
        assert_eq!(t.authority, "localhost:80");
        assert_eq!(t.path, "/");
        assert!(parse_url("https://x/").is_err());
    }

    #[test]
    fn encodes_selectors() {
        assert_eq!(urlencode(r#"{a="b c"}"#), "%7Ba%3D%22b%20c%22%7D");
        assert_eq!(urlencode("x_y-z.~"), "x_y-z.~");
    }
}
