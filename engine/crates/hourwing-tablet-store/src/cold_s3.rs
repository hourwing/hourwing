// SPDX-License-Identifier: Apache-2.0
//! Explicit S3 transport for sealed parts. Pass [`S3Objects`] to
//! [`ColdTier::start`](crate::l1_part::cold::ColdTier::start) on the archive side only.
//! No background work, credential discovery or configuration loading on construction.
//!
//! Requires a trusted S3 endpoint enforcing conditional PutObject, a dedicated immutable
//! prefix, and the system HTTPS client at `/usr/bin/curl` with Unix `/dev/fd`. The caller
//! supplies short-lived SigV4 URLs from a trusted source. Only the service authenticates
//! signatures and checks the signing time. Use a policy denying unconditional puts and
//! deletes in this namespace.

mod curl;
mod target;
#[cfg(test)]
mod tests;

use crate::l1_part::cold::{ArchivedPart, PartObjects};
use curl::{transfer, Response, Transfer};
use std::io;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum S3Method {
    PutIfAbsent,
    Get,
}

type Requests = dyn Fn(S3Method, &str) -> io::Result<String> + Send + Sync;

// Do not derive Debug. The callback can hold sensitive request material.
#[derive(Clone)]
pub struct S3Objects {
    origin: String,
    namespace: String,
    timeout: Duration,
    requests: Arc<Requests>,
}

impl S3Objects {
    /// Pin the HTTPS origin (no trailing slash) and a nonempty slash-separated
    /// namespace independently of the request provider. Use a DNS name or IPv4
    /// address and up to 900 unreserved ASCII bytes including namespace separators.
    /// For path-style addressing, include the bucket as the first component.
    ///
    /// `requests` receives the method and the exact path without its leading slash,
    /// including the namespace. Return an already presigned URL for that path with
    /// a lifetime of at most 15 minutes. Sign `host` for GET and `host;if-none-match`
    /// (optionally also `content-length`) for PUT with `If-None-Match: *`. The
    /// only optional parameters are `X-Amz-Security-Token`, `X-Amz-Content-Sha256`
    /// (`UNSIGNED-PAYLOAD`) and the matching `x-id`. No custom headers.
    /// Use a nonblocking lookup. The timeout (1 ms to 5 minutes) bounds each HTTP
    /// transfer, excluding the caller's lookup and the tier's own retry.
    pub fn new(
        origin: &str,
        namespace: &str,
        timeout: Duration,
        requests: impl Fn(S3Method, &str) -> io::Result<String> + Send + Sync + 'static,
    ) -> io::Result<Self> {
        if !target::valid_origin(origin)
            || !target::valid_namespace(namespace)
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid S3 origin, namespace or timeout",
            ));
        }
        Ok(Self {
            origin: origin.to_owned(),
            namespace: namespace.to_owned(),
            timeout,
            requests: Arc::new(requests),
        })
    }

    fn request(&self, method: S3Method, part: &ArchivedPart) -> io::Result<String> {
        let path = format!("{}/{}", self.namespace, part.object_name());
        let url = (self.requests)(method, &path).map_err(|_| {
            io::Error::new(io::ErrorKind::PermissionDenied, "S3 request unavailable")
        })?;
        // Compare the complete path before curl sees the opaque signed query.
        if !target::matches(&url, &self.origin, &path, method) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "S3 request outside policy",
            ));
        }
        Ok(url)
    }
}

impl PartObjects for S3Objects {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        part.verify(bytes)?;
        let url = self.request(S3Method::PutIfAbsent, part)?;
        if transfer(&url, self.timeout, Transfer::Put(bytes))? == Response::PreconditionFailed {
            // A precondition failure alone proves nothing about the winner's body.
            // Verify it even for direct PartObjects callers. This buffer is released
            // before ColdTier performs its mandatory receipt readback.
            let mut winner = Vec::new();
            winner
                .try_reserve_exact(part.bytes())
                .map_err(io::Error::other)?;
            winner.resize(part.bytes(), 0);
            self.get(part, &mut winner)?;
        }
        Ok(())
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        if dst.len() != part.bytes() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let url = self.request(S3Method::Get, part)?;
        transfer(&url, self.timeout, Transfer::Get(dst))?;
        part.verify(dst)
    }
}
