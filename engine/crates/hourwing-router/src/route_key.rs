// SPDX-License-Identifier: Apache-2.0
//! `RouteKey` syntax validation (`<namespace>` / `<namespace>:<subkey>`), reserved-key guards,
//! and HTTP 3-channel extraction (`/r/<route_key>/...`, `X-Hourwing-Route-Key`, `X-Scope-OrgID`).

use crate::error::{ConflictingRouteKeyEntry, Result, RouteKeySource, RouterError};
use std::fmt;

/// Maximum byte length of a full `RouteKey` (`<namespace>` or `<namespace>:<subkey>`).
pub const MAX_ROUTE_KEY_LEN: usize = 128;
/// Maximum byte length of each individual `<namespace>` or `<subkey>` segment.
pub const MAX_ROUTE_KEY_SEGMENT_LEN: usize = 64;

/// Native Hourwing routing header name.
pub const HEADER_HOURWING_ROUTE_KEY: &str = "X-Hourwing-Route-Key";
/// Open-source multi-tenant standard routing header name (Prometheus / Grafana / OTel / Vector).
pub const HEADER_SCOPE_ORG_ID: &str = "X-Scope-OrgID";

/// Reserved built-in default namespace (`ScopeId::DEFAULT = 0`).
pub const RESERVED_DEFAULT_NAMESPACE: &str = "default";
/// Reserved built-in platform self-monitoring key (`ScopeId::PLATFORM = 1`).
pub const RESERVED_PLATFORM_KEY: &str = "platform";

/// Validates a single `<namespace>` or `<subkey>` identifier segment.
pub fn validate_route_segment<'a>(segment: &'a str, raw_for_err: &str) -> Result<&'a str> {
    if segment.is_empty() {
        return Err(RouterError::InvalidRouteKey {
            raw: raw_for_err.to_owned(),
            reason: "empty namespace or subkey segment",
        });
    }
    if segment.len() > MAX_ROUTE_KEY_SEGMENT_LEN {
        return Err(RouterError::InvalidRouteKey {
            raw: raw_for_err.to_owned(),
            reason: "segment exceeds maximum length of 64 bytes",
        });
    }
    if segment.contains("..") {
        return Err(RouterError::InvalidRouteKey {
            raw: raw_for_err.to_owned(),
            reason: "path traversal sequence '..' is forbidden in RouteKey",
        });
    }
    let bytes = segment.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return Err(RouterError::InvalidRouteKey {
            raw: raw_for_err.to_owned(),
            reason: "segment must start with an ASCII alphanumeric character [a-zA-Z0-9]",
        });
    }
    if bytes[bytes.len() - 1] == b'.' {
        return Err(RouterError::InvalidRouteKey {
            raw: raw_for_err.to_owned(),
            reason: "segment must not end with '.'",
        });
    }
    for &b in bytes {
        if !(b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.') {
            let reason = if b == b'/' || b == b'\\' || b == b'%' {
                "path separator or percent-encoding character is forbidden in RouteKey"
            } else {
                "illegal character in RouteKey segment; allowed [a-zA-Z0-9_.-]"
            };
            return Err(RouterError::InvalidRouteKey {
                raw: raw_for_err.to_owned(),
                reason,
            });
        }
    }
    Ok(segment)
}

/// Validated two-level isolation key `<namespace>` or `<namespace>:<subkey>` (Spec §3.2).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RouteKey {
    raw: String,
    colon_idx: Option<usize>,
}

impl RouteKey {
    /// Parses `<namespace>` or `<namespace>:<subkey>` and validates length, character set,
    /// segment boundaries, and absence of multiple colons or path traversal characters.
    ///
    /// Note: `parse` validates reserved system forms (`default` vs `platform`) structurally;
    /// use [`Self::parse_user_key`] or [`Self::validate_external_access`] to enforce external
    /// caller restrictions on reserved system keys.
    pub fn parse(raw: &str) -> Result<Self> {
        if raw.is_empty() {
            return Err(RouterError::InvalidRouteKey {
                raw: String::new(),
                reason: "RouteKey must not be empty",
            });
        }
        if raw.len() > MAX_ROUTE_KEY_LEN {
            return Err(RouterError::InvalidRouteKey {
                raw: raw.to_owned(),
                reason: "RouteKey exceeds maximum length of 128 bytes",
            });
        }

        let mut colons = raw.bytes().enumerate().filter(|&(_, b)| b == b':');
        let first_colon = colons.next().map(|(idx, _)| idx);
        if colons.next().is_some() {
            return Err(RouterError::InvalidRouteKey {
                raw: raw.to_owned(),
                reason: "multiple ':' separators are forbidden; expected <namespace> or <namespace>:<subkey>",
            });
        }

        match first_colon {
            None => {
                validate_route_segment(raw, raw)?;
            }
            Some(idx) => {
                let ns = &raw[..idx];
                let sub = &raw[idx + 1..];
                validate_route_segment(ns, raw)?;
                validate_route_segment(sub, raw)?;
            }
        }

        Ok(Self {
            raw: raw.to_owned(),
            colon_idx: first_colon,
        })
    }

    /// Parses a dynamically allocatable user/tenant `RouteKey`, explicitly rejecting reserved
    /// system namespaces `default` and `platform` (including case variants and subkeys).
    pub fn parse_user_key(raw: &str) -> Result<Self> {
        let key = Self::parse(raw)?;
        if key.is_reserved_system_namespace() {
            return Err(RouterError::ReservedRouteKey {
                key: key.raw,
                reason: "reserved system namespace ('default' or 'platform') cannot be used as a user RouteKey",
            });
        }
        Ok(key)
    }

    /// Built-in `platform` route key corresponding to `ScopeId::PLATFORM` (`1`).
    pub fn platform() -> Self {
        Self {
            raw: RESERVED_PLATFORM_KEY.to_owned(),
            colon_idx: None,
        }
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Top-level `<namespace>` (`<product>` or `<tenant>`).
    #[inline]
    pub fn namespace(&self) -> &str {
        match self.colon_idx {
            Some(idx) => &self.raw[..idx],
            None => &self.raw,
        }
    }

    /// Optional second-level `<subkey>` when formatted as `<namespace>:<subkey>`.
    #[inline]
    pub fn subkey(&self) -> Option<&str> {
        self.colon_idx.map(|idx| &self.raw[idx + 1..])
    }

    /// Returns `true` if `<namespace>` matches reserved `default` or `platform` (case-insensitively).
    #[inline]
    pub fn is_reserved_system_namespace(&self) -> bool {
        let ns = self.namespace();
        ns.eq_ignore_ascii_case(RESERVED_DEFAULT_NAMESPACE)
            || ns.eq_ignore_ascii_case(RESERVED_PLATFORM_KEY)
    }

    /// Returns `true` iff this is the exact built-in `"platform"` route key (`ScopeId::PLATFORM = 1`).
    #[inline]
    pub fn is_exact_platform(&self) -> bool {
        self.raw == RESERVED_PLATFORM_KEY
    }

    /// Enforces external request policy on reserved system keys:
    /// - `default` (and `default:*`, `platform:*`, or case variants `DEFAULT`/`Platform`) are ALWAYS rejected
    ///   with [`RouterError::ReservedRouteKey`] (`400 Bad Request`).
    /// - Exact `platform` is permitted iff `allow_platform == true`, otherwise rejected with
    ///   [`RouterError::Forbidden`] (`403 Forbidden`).
    pub fn validate_external_access(&self, allow_platform: bool) -> Result<()> {
        let ns = self.namespace();
        if ns.eq_ignore_ascii_case(RESERVED_DEFAULT_NAMESPACE) {
            return Err(RouterError::ReservedRouteKey {
                key: self.raw.clone(),
                reason: "reserved 'default' scope cannot be requested directly; omit RouteKey in relaxed mode",
            });
        }
        if ns.eq_ignore_ascii_case(RESERVED_PLATFORM_KEY) {
            if !self.is_exact_platform() {
                return Err(RouterError::ReservedRouteKey {
                    key: self.raw.clone(),
                    reason:
                        "reserved 'platform' namespace does not accept subkeys or case variants",
                });
            }
            if !allow_platform {
                return Err(RouterError::Forbidden {
                    reason:
                        "accessing reserved 'platform' scope requires PlatformAdmin authorization",
                });
            }
        }
        Ok(())
    }
}

impl fmt::Display for RouteKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

/// Output of extracting `RouteKey` and stripping `/r/<route_key>` from an HTTP request.
///
/// Note (`RTR-DEF-2`): `ExtractedHttpRoute` represents unauthenticated wire extraction only;
/// M2 federation passthrough (`passthrough_scope_org_id`) is exclusively exposed on
/// [`crate::auth::AuthorizedWriteContext`], [`crate::auth::AuthorizedReadContext`],
/// [`crate::RoutedHttpWrite`], and [`crate::RoutedHttpQuery`] AFTER `AuthPolicy` verification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtractedHttpRoute {
    /// Extracted `RouteKey` (`None` when none of the three channels supplied a key).
    pub route_key: Option<RouteKey>,
    /// Canonical endpoint path with `/r/<route_key>` stripped (e.g. `/api/v1/write`, `/tsdb-status`).
    pub canonical_path: String,
    /// Optional raw query string (without leading `?`), preserved verbatim.
    pub raw_query: Option<String>,
    /// Ordered list of channels that supplied the agreed `RouteKey`.
    pub sources: Vec<RouteKeySource>,
}

impl ExtractedHttpRoute {
    /// Reconstructs `canonical_path` with `?raw_query` when present.
    pub fn canonical_uri(&self) -> String {
        match &self.raw_query {
            Some(q) => {
                let mut out = String::with_capacity(self.canonical_path.len() + 1 + q.len());
                out.push_str(&self.canonical_path);
                out.push('?');
                out.push_str(q);
                out
            }
            None => self.canonical_path.clone(),
        }
    }
}

fn validate_stripped_endpoint_path(stripped_path: &str, original_uri: &str) -> Result<()> {
    if !stripped_path.starts_with('/') {
        return Err(RouterError::InvalidRoutePath {
            raw_path: original_uri.to_owned(),
            reason: "request path must start with '/'",
        });
    }
    if stripped_path.starts_with("//") {
        return Err(RouterError::InvalidRoutePath {
            raw_path: original_uri.to_owned(),
            reason: "double leading slash in stripped path is forbidden",
        });
    }
    let lower = stripped_path.to_ascii_lowercase();
    if lower.contains("%2e") || lower.contains("%2f") || lower.contains("%5c") {
        return Err(RouterError::InvalidRoutePath {
            raw_path: original_uri.to_owned(),
            reason: "percent-encoded path traversal sequence is forbidden",
        });
    }
    for seg in stripped_path.split('/') {
        if seg == ".." || seg == "." {
            return Err(RouterError::InvalidRoutePath {
                raw_path: original_uri.to_owned(),
                reason: "dot-segment path traversal is forbidden",
            });
        }
    }
    Ok(())
}

/// Extracts `RouteKey` across all 3 HTTP entry channels simultaneously (Spec §3.1):
/// 1. URL prefix `/r/<route_key>/<endpoint...>` (restoring `/<endpoint...>` for both `/api/v1/...`
///    and diagnostic endpoints such as `/tsdb-status`);
/// 2. Header `X-Hourwing-Route-Key` (case-insensitive header name);
/// 3. Standard header `X-Scope-OrgID` (case-insensitive header name).
///
/// Immediately returns [`RouterError::ConflictingRouteKeys`] (`400 Bad Request`) if multiple
/// channels (or repeated headers) carry disagreeing values. Also rejects direct requests to
/// reserved `default` / `default:*` / `platform:*` immediately (`400 Bad Request`), while leaving
/// exact `"platform"` authorization to [`crate::auth::AuthGate`] (or see [`extract_http_route_checked`]).
pub fn extract_http_route<H, K, V>(raw_uri: &str, headers: H) -> Result<ExtractedHttpRoute>
where
    H: IntoIterator<Item = (K, V)>,
    K: AsRef<[u8]>,
    V: AsRef<[u8]>,
{
    let (raw_path, raw_query) = match raw_uri.split_once('?') {
        Some((p, q)) => (p, Some(q.to_owned())),
        None => (raw_uri, None),
    };

    if !raw_path.starts_with('/') {
        return Err(RouterError::InvalidRoutePath {
            raw_path: raw_uri.to_owned(),
            reason: "HTTP request path must start with '/'",
        });
    }

    let mut collected: Vec<ConflictingRouteKeyEntry> = Vec::new();

    let canonical_path = if raw_path == "/r" || raw_path == "/r/" {
        return Err(RouterError::InvalidRoutePath {
            raw_path: raw_uri.to_owned(),
            reason: "incomplete '/r/<route_key>/<path>' prefix",
        });
    } else if let Some(after_prefix) = raw_path.strip_prefix("/r/") {
        let Some(slash_pos) = after_prefix.find('/') else {
            return Err(RouterError::InvalidRoutePath {
                raw_path: raw_uri.to_owned(),
                reason: "missing target endpoint path after '/r/<route_key>'",
            });
        };
        let url_key = &after_prefix[..slash_pos];
        if url_key.is_empty() {
            return Err(RouterError::InvalidRouteKey {
                raw: String::new(),
                reason: "empty RouteKey in '/r/<route_key>/...' URL prefix",
            });
        }
        let rest = &after_prefix[slash_pos..];
        if rest == "/" {
            return Err(RouterError::InvalidRoutePath {
                raw_path: raw_uri.to_owned(),
                reason: "missing endpoint name after '/r/<route_key>/'",
            });
        }
        validate_stripped_endpoint_path(rest, raw_uri)?;
        collected.push(ConflictingRouteKeyEntry {
            source: RouteKeySource::UrlPrefix,
            value: url_key.to_owned(),
        });
        rest.to_owned()
    } else {
        validate_stripped_endpoint_path(raw_path, raw_uri)?;
        raw_path.to_owned()
    };

    for (name_ref, value_ref) in headers {
        let name = name_ref.as_ref();
        let matched_source = if name.eq_ignore_ascii_case(HEADER_HOURWING_ROUTE_KEY.as_bytes()) {
            Some(RouteKeySource::HourwingHeader)
        } else if name.eq_ignore_ascii_case(HEADER_SCOPE_ORG_ID.as_bytes()) {
            Some(RouteKeySource::ScopeOrgIdHeader)
        } else {
            None
        };

        let Some(source) = matched_source else {
            continue;
        };

        let val_str =
            std::str::from_utf8(value_ref.as_ref()).map_err(|_| RouterError::InvalidRouteKey {
                raw: String::from_utf8_lossy(value_ref.as_ref()).into_owned(),
                reason: "RouteKey header value is not valid UTF-8",
            })?;
        let trimmed = val_str.trim_matches([' ', '\t']);
        if trimmed.is_empty() {
            return Err(RouterError::InvalidRouteKey {
                raw: String::new(),
                reason: "RouteKey header value must not be empty",
            });
        }
        collected.push(ConflictingRouteKeyEntry {
            source,
            value: trimmed.to_owned(),
        });
    }

    if collected.len() >= 2 {
        let first = &collected[0].value;
        if collected.iter().skip(1).any(|entry| &entry.value != first) {
            return Err(RouterError::ConflictingRouteKeys { entries: collected });
        }
    }

    let Some(first_entry) = collected.first() else {
        return Ok(ExtractedHttpRoute {
            route_key: None,
            canonical_path,
            raw_query,
            sources: Vec::new(),
        });
    };

    let parsed = RouteKey::parse(&first_entry.value)?;
    // Always block direct external requests to `default` / `default:*` / `platform:*` / case variants.
    // Exact `platform` is validated against caller permissions (`allow_platform`) in `AuthGate` or `extract_http_route_checked`.
    let ns = parsed.namespace();
    if ns.eq_ignore_ascii_case(RESERVED_DEFAULT_NAMESPACE) {
        return Err(RouterError::ReservedRouteKey {
            key: parsed.as_str().to_owned(),
            reason: "reserved 'default' scope cannot be requested directly",
        });
    }
    if ns.eq_ignore_ascii_case(RESERVED_PLATFORM_KEY) && !parsed.is_exact_platform() {
        return Err(RouterError::ReservedRouteKey {
            key: parsed.as_str().to_owned(),
            reason: "reserved 'platform' namespace does not accept subkeys or case variants",
        });
    }

    let sources = collected.into_iter().map(|e| e.source).collect();
    Ok(ExtractedHttpRoute {
        route_key: Some(parsed),
        canonical_path,
        raw_query,
        sources,
    })
}

/// Convenience wrapper combining [`extract_http_route`] with explicit `allow_platform` enforcement.
pub fn extract_http_route_checked<H, K, V>(
    raw_uri: &str,
    headers: H,
    allow_platform: bool,
) -> Result<ExtractedHttpRoute>
where
    H: IntoIterator<Item = (K, V)>,
    K: AsRef<[u8]>,
    V: AsRef<[u8]>,
{
    let extracted = extract_http_route(raw_uri, headers)?;
    if let Some(rk) = &extracted.route_key {
        rk.validate_external_access(allow_platform)?;
    }
    Ok(extracted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_64_segment_and_128_total_length_boundaries() {
        let ns64 = "a".repeat(64);
        let sub63 = "b".repeat(63);
        let exact128 = format!("{ns64}:{sub63}");
        assert_eq!(exact128.len(), MAX_ROUTE_KEY_LEN);
        let parsed = RouteKey::parse_user_key(&exact128).expect("exact 128 bytes");
        assert_eq!(parsed.namespace(), ns64);
        assert_eq!(parsed.subkey(), Some(sub63.as_str()));

        let over129 = format!("{ns64}:{}", "b".repeat(64));
        assert_eq!(over129.len(), 129);
        assert!(RouteKey::parse(&over129).is_err());
    }

    #[test]
    fn invalid_utf8_and_empty_headers_return_400_while_identical_duplicates_succeed() {
        let bad_utf8 = extract_http_route(
            "/api/v1/write",
            [(b"X-Scope-OrgID".as_slice(), &[0xff, 0xfe][..])],
        )
        .expect_err("bad utf8");
        assert_eq!(bad_utf8.http_status_code(), 400);

        let empty_hdr =
            extract_http_route("/api/v1/write", [("X-Hourwing-Route-Key", "   ")]).expect_err("ws");
        assert_eq!(empty_hdr.http_status_code(), 400);

        let dup_ok = extract_http_route(
            "/api/v1/write",
            [
                ("X-Scope-OrgID", "cmdb"),
                ("x-scope-orgid", "cmdb"),
                ("X-Hourwing-Route-Key", "cmdb"),
            ],
        )
        .expect("identical duplicate headers");
        assert_eq!(
            dup_ok.route_key.as_ref().map(RouteKey::as_str),
            Some("cmdb")
        );
    }
}
