// SPDX-License-Identifier: Apache-2.0
//! Explicit offline alternative to snapshot import. The host authenticates
//! each export separately, including all relists and successful Bindings,
//! under one immutable issuer (no restores). In particular the Pod wire
//! format carries no issuer. Neither export supplies a read grant.

#[path = "../../kube_entity_watch/import.rs"]
pub mod pod_watch;

pub use super::service_watch::Source;
use super::{service_watch, Budget, Error, Meter, Result, ServiceMetrics};
use std::time::Duration;

/// Host metadata must be bound to these exact bytes outside the JSON.
/// `sample_clock` identifies the tablet's sample time base. Both collectors
/// must already include clock uncertainty in their LIST bounds and certify
/// progress (through_ms) and observation bounds (observed_ms) on that clock.
/// Never derive progress or a clock conversion from receipt time, a bookmark
/// or resourceVersion. Omit unproven coverage at the source.
#[derive(Clone, Copy)]
pub struct Capture<'a, 'data> {
    pub source: Source<'a>,
    pub sample_clock: &'a str,
    pub bytes: &'data [u8],
}

/// Cumulative limits for one pair. The native decoders also cap each input,
/// live-object visits, Service frames and Pod paths. History bytes cover the
/// encoded Service frames and both Pod index build budgets, excluding decoded
/// JSON and replay state. One cooperative deadline spans both importers.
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

impl<'a> ServiceMetrics<'a> {
    /// Replay once. The original resolver intersects each Service frame with
    /// every required Pod placement. A witnessed empty Slice needs no Pod.
    /// Use `read` with an independently authorized Grant and a single query
    /// Budget across all generations. Rebuild the pair for late evidence.
    pub fn import_watch(
        services: Capture<'a, '_>,
        pods: Capture<'_, '_>,
        limits: Limits,
    ) -> Result<Self> {
        let meter = Meter::new(Budget {
            timeout: limits.timeout,
            ..Budget::MAX
        });
        let owner = services.source.owner;
        if owner.scope.is_reserved()
            || owner != pods.source.owner
            || services.source.issuer != pods.source.issuer
            || services.sample_clock != pods.sample_clock
        {
            return Err(Error::Forbidden);
        }
        if services.sample_clock.trim().is_empty() {
            return Err(Error::InvalidInput);
        }
        if services.bytes.len() > service_watch::MAX_INPUT_BYTES
            || pods.bytes.len() > pod_watch::MAX_INPUT_BYTES
            || services.bytes.len() + pods.bytes.len() > limits.max_input_bytes
        {
            return Err(Error::Budget);
        }

        // Reserve up to 4 MiB for frames and 8 MiB per Pod index. Never
        // give each importer the full allowance or retry a cheaper projection.
        let share = limits.max_history_bytes.min(Limits::MAX.max_history_bytes) / 5;
        meter.remaining()?;
        let services = service_watch::import_watch(
            services.source,
            services.bytes,
            service_watch::Limits {
                max_history_bytes: share,
                ..service_watch::Limits::MAX
            },
        )?;
        meter.remaining()?;
        let (paths, pods) =
            pod_watch::import_watch_history(owner, pods.bytes, 2 * share, Some(2 * share))
                .map_err(|error| match error {
                    pod_watch::Error::Entity(e) => Error::from(e),
                    _ => Error::InvalidInput,
                })?;
        meter.remaining()?;
        Ok(Self {
            owner,
            services,
            pods: pods.ok_or(Error::InvalidInput)?,
            paths,
        })
    }
}
