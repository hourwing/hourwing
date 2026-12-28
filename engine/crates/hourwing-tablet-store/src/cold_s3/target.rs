// SPDX-License-Identifier: Apache-2.0

use super::S3Method;
use std::collections::BTreeSet;

pub(super) fn valid_origin(origin: &str) -> bool {
    #[cfg(test)]
    if let Some(address) = origin.strip_prefix("http://127.0.0.1:") {
        return valid_port(address);
    }

    let Some(authority) = origin.strip_prefix("https://") else {
        return false;
    };
    let host = match authority.split_once(':') {
        Some((host, port)) if valid_port(port) => host,
        Some(_) => return false,
        None => authority,
    };
    // Accept plain DNS names and canonical IPv4 literals only. No userinfo,
    // escaped delimiters, alternate numeric address syntax or URL path.
    if host.parse::<std::net::Ipv4Addr>().is_ok() {
        return true;
    }
    host.len() <= 253
        && host
            .rsplit('.')
            .next()
            .is_some_and(|last| last.starts_with(|c: char| c.is_ascii_alphabetic()))
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

fn valid_port(port: &str) -> bool {
    !port.starts_with('0')
        && port.bytes().all(|b| b.is_ascii_digit())
        && port.parse::<u16>().is_ok()
}

fn unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~')
}

pub(super) fn valid_namespace(namespace: &str) -> bool {
    // Reserve room for the separator and the content-addressed part name.
    namespace.len() <= 900
        && namespace.split('/').all(|component| {
            !matches!(component, "" | "." | "..") && component.bytes().all(unreserved)
        })
}

fn encoded(mut value: &[u8]) -> bool {
    if value.is_empty() {
        return false;
    }
    while !value.is_empty() {
        value = match value {
            [b, rest @ ..] if unreserved(*b) => rest,
            [b'%', b'0' | b'1', ..] | [b'%', b'7', b'F' | b'f', ..] => return false,
            [b'%', a, b, rest @ ..] if a.is_ascii_hexdigit() && b.is_ascii_hexdigit() => rest,
            _ => return false,
        };
    }
    true
}

// Only a single, unambiguous object operation. Even a correctly signed query
// must not turn PUT into a subresource update or GET into a historical version.
pub(super) fn matches(url: &str, origin: &str, path: &str, method: S3Method) -> bool {
    let Some(query) = url.strip_prefix(&format!("{origin}/{path}?")) else {
        return false;
    };
    if query.len() > 8192 {
        return false;
    }
    let mut seen = BTreeSet::new();
    for pair in query.split('&') {
        let Some((name, value)) = pair.split_once('=') else {
            return false;
        };
        if !seen.insert(name) || !encoded(value.as_bytes()) {
            return false;
        }
        let allowed = match name {
            "X-Amz-Algorithm" => value == "AWS4-HMAC-SHA256",
            "X-Amz-Credential" | "X-Amz-Security-Token" => true,
            "X-Amz-Date" => {
                value.len() == 16
                    && value.bytes().enumerate().all(|(index, b)| match index {
                        8 => b == b'T',
                        15 => b == b'Z',
                        _ => b.is_ascii_digit(),
                    })
            }
            "X-Amz-Expires" => matches!(value.parse::<u32>(), Ok(1..=900)),
            "X-Amz-SignedHeaders" => match method {
                S3Method::Get => value == "host",
                S3Method::PutIfAbsent => matches!(
                    value.replace("%3b", "%3B").as_str(),
                    "host%3Bif-none-match" | "content-length%3Bhost%3Bif-none-match"
                ),
            },
            "X-Amz-Signature" => value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()),
            "X-Amz-Content-Sha256" => value == "UNSIGNED-PAYLOAD",
            "x-id" => matches!(
                (method, value),
                (S3Method::Get, "GetObject") | (S3Method::PutIfAbsent, "PutObject")
            ),
            _ => false,
        };
        if !allowed {
            return false;
        }
    }
    [
        "X-Amz-Algorithm",
        "X-Amz-Credential",
        "X-Amz-Date",
        "X-Amz-Expires",
        "X-Amz-SignedHeaders",
        "X-Amz-Signature",
    ]
    .iter()
    .all(|name| seen.contains(name))
}
