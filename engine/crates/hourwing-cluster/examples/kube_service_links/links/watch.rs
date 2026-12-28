// SPDX-License-Identifier: Apache-2.0
//! Opt-in replay of two finite, authenticated LIST/WATCH exports. The host
//! attests every relist and successful Binding under one immutable issuer,
//! without restores. The Pod wire format alone cannot identify its issuer.

#[path = "../../kube_entity_watch/import.rs"]
pub mod pod_watch;

use super::flow::service_watch;
pub use super::flow::service_watch::Source;
use super::{Capture, LinkBudget, LinkError, Result};
use std::time::{Duration, Instant};

/// Bind these claims to the exact bytes outside the JSON. The collectors
/// must certify progress and bound observation uncertainty on the same
/// tablet sample clock. A receipt time or BOOKMARK cannot establish either.
#[derive(Clone, Copy)]
pub struct Export<'a, 'data> {
    pub source: Source<'a>,
    pub sample_clock: &'a str,
    pub bytes: &'data [u8],
}

/// One allowance for both inputs, serialized Service frames and the two
/// Pod index builds. Native replay limits also bound objects, visits, frames
/// and paths. Decoded JSON and transient replay state are separate.
#[derive(Clone, Copy)]
pub struct Limits {
    pub max_input_bytes: usize,
    pub max_history_bytes: usize,
    pub timeout: Duration,
}

impl Limits {
    pub const MAX: Self = Self {
        max_input_bytes: service_watch::MAX_INPUT_BYTES + pod_watch::MAX_INPUT_BYTES,
        max_history_bytes: 20 << 20,
        timeout: LinkBudget::MAX.timeout,
    };
}

impl<'a> Capture<'a> {
    /// Replay once, then register the usual bindings. Membership queries
    /// intersect the Service and Slice frames with every Pod placement.
    /// For an actual backend, pass a single independently authorized flow
    /// event on this issuer and clock to `ServiceLinks::resolve_observed`.
    /// Never fall back to candidate links when that event cannot be proven.
    pub fn import_watch(
        services: Export<'a, '_>,
        pods: Export<'_, '_>,
        limits: Limits,
    ) -> Result<Self> {
        let start = Instant::now();
        let timeout = limits.timeout.min(Limits::MAX.timeout);
        let check = || {
            if start.elapsed() >= timeout {
                Err(LinkError::Budget)
            } else {
                Ok(())
            }
        };
        let owner = services.source.owner;
        if owner.scope.is_reserved()
            || owner != pods.source.owner
            || services.source.issuer != pods.source.issuer
            || services.sample_clock != pods.sample_clock
        {
            return Err(LinkError::Forbidden);
        }
        if services.sample_clock.trim().is_empty() {
            return Err(LinkError::InvalidInput);
        }
        if services.bytes.len() > service_watch::MAX_INPUT_BYTES
            || pods.bytes.len() > pod_watch::MAX_INPUT_BYTES
            || services.bytes.len() + pods.bytes.len() > limits.max_input_bytes
        {
            return Err(LinkError::Budget);
        }

        // Reserve up to 4 MiB for frames and 8 MiB per Pod index. The
        // paired import preserves gaps even across a label-only revision.
        let share = limits.max_history_bytes.min(Limits::MAX.max_history_bytes) / 5;
        check()?;
        let services = service_watch::import_watch(
            services.source,
            services.bytes,
            service_watch::Limits {
                max_history_bytes: share,
                ..service_watch::Limits::MAX
            },
        )?;
        check()?;
        let (paths, pods) =
            pod_watch::import_watch_history(owner, pods.bytes, 2 * share, Some(2 * share))
                .map_err(|error| match error {
                    pod_watch::Error::Entity(e) => LinkError::from(e),
                    _ => LinkError::InvalidInput,
                })?;
        check()?;
        Ok(Self {
            owner,
            services,
            pods: pods.ok_or(LinkError::InvalidInput)?,
            paths,
        })
    }
}
