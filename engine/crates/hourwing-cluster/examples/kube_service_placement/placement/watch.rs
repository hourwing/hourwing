// SPDX-License-Identifier: Apache-2.0
//! Optional replay of two authenticated offline exports. The host binds
//! each byte stream, including every relist and successful Binding, to one
//! immutable issuer without restores. The Pod JSON has no issuer field.
//! These assertions confer no read grant.

#[path = "../../kube_entity_watch/import.rs"]
pub mod pod_watch;

pub use super::service_watch::Source;
use super::{
    service_watch, Budget, Capture, ContextError, Exceeded, Forbidden, InvalidInput, Limit, Result,
};
use std::time::Duration;

/// Trusted host metadata for the exact bytes. On the tablet's sample clock,
/// collectors must bound LISTs, certify progress through `through_ms` and
/// include uncertainty in `observed_ms`. Never infer progress from a receipt
/// time, a BOOKMARK or a comparison of resourceVersions across watches.
#[derive(Clone, Copy)]
pub struct Export<'a, 'data> {
    pub source: Source<'a>,
    pub sample_clock: &'a str,
    pub bytes: &'data [u8],
}

/// Shared import limits. History bytes cover serialized Service frames
/// and both Pod index build budgets. Decoded JSON and replay state are
/// separate, subject to the native importers' input and work limits.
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
        timeout: Budget::MAX.timeout,
    };
}

impl<'a> Capture<'a> {
    /// Explicit alternative to snapshot import. Replay once, then use
    /// `read` for the entire window with one grant and query budget. The
    /// resolver intersects Service and Slice coverage with every required
    /// Pod placement. A proven empty inventory requires no Pod binding.
    pub fn import_watch(
        services: Export<'a, '_>,
        pods: Export<'_, '_>,
        limits: Limits,
    ) -> Result<Self> {
        let deadline = super::Limits::new(Budget {
            timeout: limits.timeout,
            ..Budget::MAX
        });
        let owner = services.source.owner;
        if owner.scope.is_reserved()
            || owner != pods.source.owner
            || services.source.issuer != pods.source.issuer
            || services.sample_clock != pods.sample_clock
        {
            return Err(Forbidden);
        }
        if services.sample_clock.trim().is_empty() {
            return Err(InvalidInput);
        }
        if services.bytes.len() > service_watch::MAX_INPUT_BYTES
            || pods.bytes.len() > pod_watch::MAX_INPUT_BYTES
            || services.bytes.len() + pods.bytes.len() > limits.max_input_bytes
        {
            return Err(Exceeded(Limit::InputBytes));
        }

        // Reserve 4:8:8 MiB at most. Keep the placement and observation
        // indexes from the very same replay, including all coverage holes.
        let share = limits.max_history_bytes.min(Limits::MAX.max_history_bytes) / 5;
        deadline.remaining()?;
        let services = service_watch::import_watch(
            services.source,
            services.bytes,
            service_watch::Limits {
                max_history_bytes: share,
                ..service_watch::Limits::MAX
            },
        )?;
        deadline.remaining()?;
        let (paths, pods) =
            pod_watch::import_watch_history(owner, pods.bytes, 2 * share, Some(2 * share))
                .map_err(|error| match error {
                    pod_watch::Error::Entity(e) => ContextError::from(e),
                    _ => InvalidInput,
                })?;
        deadline.remaining()?;
        Ok(Self {
            owner,
            services,
            paths,
            pods: pods.ok_or(InvalidInput)?,
        })
    }
}
