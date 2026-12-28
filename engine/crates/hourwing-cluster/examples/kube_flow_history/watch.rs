// SPDX-License-Identifier: Apache-2.0
//! Explicit offline LIST/WATCH input adapter for `kube_flow_history`.
//!
//! Reuses `kube_entity_watch::import_watch_history`, `kube_service_watch::import_watch`,
//! and the original flow `resolve`, `summarize`, and `compare` functions. The trusted
//! host must supply one immutable issuer, scope and sample clock outside the JSON for
//! both watch captures and the raw flow observations; neither watch JSON nor raw flow
//! records can authenticate their own producer or grant read access.

#[path = "../kube_entity_watch/import.rs"]
pub mod pod_watch;

use super::compare::{self, Comparison};
use super::history::service_watch;
pub use super::history::service_watch::Source;
use super::history::services::{Budget, ServiceHistory};
use super::history::{self, Finding, Grant};
use super::summary::{self, Mode, Query, Summary};
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope};
use hourwing_tablet_contract::ScopeId;
use serde::Serialize;
use std::error::Error;
use std::fs::File;
use std::io::{self, Read, Write};
use std::time::{Duration, Instant};

use EntityError::{InvalidInput, ScopeMismatch};

type Result<T> = std::result::Result<T, EntityError>;

pub const USAGE: &str = "usage: kube_flow_history --watch ISSUER SAMPLE_CLOCK SCOPE CLUSTER \
    NAMESPACE SOURCE FROM_MS UNTIL_MS CALLER_UIDS SERVICE_UIDS SLICE_UIDS BACKEND_UIDS \
    POD_WATCH SERVICE_WATCH OBSERVATIONS \
    [--summary SERVICE_UID [SUMMARY_FROM_MS SUMMARY_UNTIL_MS] | --compare SERVICE_UID SPLIT_MS]";

/// Host-supplied provenance bound to these exact bytes outside the JSON.
/// `sample_clock` names the shared time base on which both LIST/WATCH captures
/// and raw flow observations bound their timestamps.
#[derive(Clone, Copy)]
pub struct Export<'a, 'data> {
    pub source: Source<'a>,
    pub sample_clock: &'a str,
    pub bytes: &'data [u8],
}

/// Cumulative offline replay limits across input bytes, imported history
/// indexes, serialized JSON output and cooperative wall-clock timeout.
#[derive(Clone, Copy)]
pub struct Limits {
    pub max_input_bytes: usize,
    pub max_history_bytes: usize,
    pub max_output_bytes: usize,
    pub timeout: Duration,
}

impl Limits {
    pub const MAX: Self = Self {
        max_input_bytes: service_watch::MAX_INPUT_BYTES
            + pod_watch::MAX_INPUT_BYTES
            + history::MAX_INPUT_BYTES,
        max_history_bytes: 20 << 20,
        max_output_bytes: 8 << 20,
        timeout: Budget::MAX.timeout,
    };
}

/// Imported offline Service and Pod watch histories pinned to one trusted
/// issuer, scope and sample clock. Grants remain separate per query.
pub struct WatchHistory<'s> {
    source: Source<'s>,
    sample_clock: &'s str,
    services: ServiceHistory<'s>,
    pods: PodHistory,
}

fn map_pod_error(error: pod_watch::Error) -> EntityError {
    match error {
        pod_watch::Error::Entity(entity) => entity,
        pod_watch::Error::Json { .. } | pod_watch::Error::Evidence(_) => InvalidInput,
    }
}

impl<'s> WatchHistory<'s> {
    /// Import both LIST/WATCH captures under one host-attested issuer, scope
    /// and sample clock. Rejects disagreements, reserved scopes and budget
    /// overruns without returning a partial history.
    pub fn import(services: Export<'s, '_>, pods: Export<'_, '_>, limits: Limits) -> Result<Self> {
        let start = Instant::now();
        let timeout = limits.timeout.min(Limits::MAX.timeout);
        let check = || {
            if start.elapsed() >= timeout {
                Err(EntityError::Budget)
            } else {
                Ok(())
            }
        };
        let owner = services.source.owner;
        if owner != pods.source.owner
            || services.source.issuer != pods.source.issuer
            || services.sample_clock != pods.sample_clock
        {
            return Err(ScopeMismatch);
        }
        if owner.scope.is_reserved()
            || !owner.cluster.is_some_and(history::identifier)
            || !history::identifier(owner.namespace)
            || !history::identifier(services.source.issuer)
            || !history::identifier(services.sample_clock)
        {
            return Err(InvalidInput);
        }
        let max_input = limits.max_input_bytes.min(Limits::MAX.max_input_bytes);
        if services.bytes.len() > service_watch::MAX_INPUT_BYTES
            || pods.bytes.len() > pod_watch::MAX_INPUT_BYTES
            || services.bytes.len().saturating_add(pods.bytes.len()) > max_input
        {
            return Err(EntityError::Budget);
        }

        // Reserve up to 4 MiB for Service frames and 8 MiB per Pod index.
        let share = limits.max_history_bytes.min(Limits::MAX.max_history_bytes) / 5;
        check()?;
        let imported_services = service_watch::import_watch(
            services.source,
            services.bytes,
            service_watch::Limits {
                max_history_bytes: share,
                ..service_watch::Limits::MAX
            },
        )?;
        check()?;
        let (_, imported_pods) =
            pod_watch::import_watch_history(owner, pods.bytes, 2 * share, Some(2 * share))
                .map_err(map_pod_error)?;
        check()?;
        let pods = imported_pods.ok_or(InvalidInput)?;
        Ok(Self {
            source: services.source,
            sample_clock: services.sample_clock,
            services: imported_services,
            pods,
        })
    }

    fn verify_observations(&self, grant: Grant<'_>, observations: Export<'_, '_>) -> Result<()> {
        if observations.source.owner != self.source.owner
            || observations.source.issuer != self.source.issuer
            || observations.sample_clock != self.sample_clock
            || grant.owner != self.source.owner
        {
            return Err(ScopeMismatch);
        }
        Ok(())
    }

    pub fn resolve<'a>(
        &'a self,
        grant: Grant<'_>,
        observations: Export<'_, '_>,
    ) -> Result<Vec<Finding<'a>>> {
        self.verify_observations(grant, observations)?;
        history::resolve(grant, &self.services, &self.pods, observations.bytes)
    }

    pub fn summarize<'a>(
        &'a self,
        grant: Grant<'a>,
        query: Query<'a>,
        observations: Export<'_, '_>,
    ) -> Result<Summary<'a>> {
        self.verify_observations(grant, observations)?;
        summary::summarize(grant, query, &self.services, &self.pods, observations.bytes)
    }

    pub fn compare<'a>(
        &'a self,
        grant: Grant<'a>,
        query: Query<'a>,
        split_ms: i64,
        observations: Export<'_, '_>,
    ) -> Result<Comparison<'a>> {
        self.verify_observations(grant, observations)?;
        compare::compare(
            grant,
            query,
            split_ms,
            &self.services,
            &self.pods,
            observations.bytes,
        )
    }
}

struct BoundedWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let remaining = self.limit.saturating_sub(self.bytes.len());
        if buf.len() > remaining {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "output exceeds byte budget",
            ));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode(value: &impl Serialize, max_bytes: usize) -> Result<Vec<u8>> {
    // Buffer the full JSON output within budget so any late error emits nothing.
    let mut writer = BoundedWriter {
        bytes: Vec::new(),
        limit: max_bytes.min(Limits::MAX.max_output_bytes),
    };
    serde_json::to_writer(&mut writer, value).map_err(|error| {
        if error.is_io() {
            EntityError::Budget
        } else {
            InvalidInput
        }
    })?;
    writer.write_all(b"\n").map_err(|_| EntityError::Budget)?;
    Ok(writer.bytes)
}

/// Import both watch captures and render the selected flow report into a
/// bounded byte buffer. Returns no output on any authorization, provenance,
/// conflict or budget failure.
pub fn render(
    grant: Grant<'_>,
    mode: &Mode<'_>,
    services: Export<'_, '_>,
    pods: Export<'_, '_>,
    observations: Export<'_, '_>,
    limits: Limits,
) -> Result<Vec<u8>> {
    let start = Instant::now();
    let timeout = limits.timeout.min(Limits::MAX.timeout);
    if start.elapsed() >= timeout {
        return Err(EntityError::Budget);
    }
    if services.source.owner != pods.source.owner
        || services.source.issuer != pods.source.issuer
        || services.sample_clock != pods.sample_clock
        || observations.source.owner != services.source.owner
        || observations.source.issuer != services.source.issuer
        || observations.sample_clock != services.sample_clock
        || grant.owner != services.source.owner
    {
        return Err(ScopeMismatch);
    }
    let max_input = limits.max_input_bytes.min(Limits::MAX.max_input_bytes);
    if observations.bytes.len() > history::MAX_INPUT_BYTES
        || services
            .bytes
            .len()
            .saturating_add(pods.bytes.len())
            .saturating_add(observations.bytes.len())
            > max_input
    {
        return Err(EntityError::Budget);
    }
    let history = WatchHistory::import(
        services,
        pods,
        Limits {
            timeout: timeout
                .checked_sub(start.elapsed())
                .ok_or(EntityError::Budget)?,
            ..limits
        },
    )?;
    if start.elapsed() >= timeout {
        return Err(EntityError::Budget);
    }
    let output = match mode {
        Mode::Lookup => {
            let findings = history.resolve(grant, observations)?;
            encode(&findings, limits.max_output_bytes)?
        }
        Mode::Summary(query) => {
            let report = history.summarize(grant, *query, observations)?;
            encode(&report, limits.max_output_bytes)?
        }
        Mode::Compare { query, split_ms } => {
            let report = history.compare(grant, *query, *split_ms, observations)?;
            encode(&report, limits.max_output_bytes)?
        }
    };
    if start.elapsed() >= timeout {
        return Err(EntityError::Budget);
    }
    Ok(output)
}

fn read(path: &str, max: usize) -> std::result::Result<Vec<u8>, Box<dyn Error>> {
    let mut input = Vec::new();
    File::open(path)?
        .take((max as u64).saturating_add(1))
        .read_to_end(&mut input)?;
    if input.len() > max {
        return Err("capture exceeds byte budget".into());
    }
    Ok(input)
}

fn roster(text: &str) -> Vec<&str> {
    if text.is_empty() {
        return Vec::new();
    }
    text.split(',').take(history::MAX_UIDS + 1).collect()
}

/// Offline `--watch` CLI entrypoint. Reads local files under hard byte limits
/// and writes to `out` only after the entire authorized report succeeds.
pub fn run(args: &[String], mut out: impl Write) -> std::result::Result<(), Box<dyn Error>> {
    let [flag, issuer, sample_clock, scope, cluster, namespace, source, from, until, callers, service_uids, slices, backends, pod_file, service_file, events, mode @ ..] =
        args
    else {
        return Err(USAGE.into());
    };
    if flag != "--watch" {
        return Err(USAGE.into());
    }
    let from_ms: i64 = from.parse()?;
    let until_ms: i64 = until.parse()?;
    let mode = Mode::parse(mode, from_ms, until_ms)?;
    let owner = EntityScope {
        scope: ScopeId(scope.parse()?),
        cluster: Some(cluster),
        namespace,
    };
    let callers = roster(callers);
    let services = roster(service_uids);
    let slices = roster(slices);
    let backends = roster(backends);
    let grant = Grant {
        owner,
        source,
        from_ms,
        until_ms,
        callers: &callers,
        services: &services,
        slices: &slices,
        backends: &backends,
    };
    let pod_bytes = read(pod_file, pod_watch::MAX_INPUT_BYTES)?;
    let service_bytes = read(service_file, service_watch::MAX_INPUT_BYTES)?;
    let event_bytes = read(events, history::MAX_INPUT_BYTES)?;
    let trusted = Source { owner, issuer };
    let output = render(
        grant,
        &mode,
        Export {
            source: trusted,
            sample_clock,
            bytes: &service_bytes,
        },
        Export {
            source: trusted,
            sample_clock,
            bytes: &pod_bytes,
        },
        Export {
            source: trusted,
            sample_clock,
            bytes: &event_bytes,
        },
        Limits::MAX,
    )
    .map_err(|error| format!("watch flow replay failed: {error:?}"))?;
    out.write_all(&output)?;
    Ok(())
}
