// SPDX-License-Identifier: Apache-2.0
//! Opt-in, offline attribution of one decoded Remote Write 1.0 series.
//!
//! Call [PromEntityResolver::resolve_series] inside [hourwing_remote::for_each_series].
//! Keep the series ordinal and original input, and publish results only after
//! decoding the whole request. Replay against a new capture for late evidence.
//! The decoder owns the labels and values. Nothing is added to the series.
//!
//! Both histories must come from the same trusted capture. A directory posting
//! can locate an alias, but only a witnessed Pod version can establish identity.
//! A missing posting or a gap never extends the last known placement.

use super::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, EntitySelection, PodPlacement,
};
use crate::entity_events::{PodHistory, PodQuery, PodVersion};
use crate::{ReadWatermark, ReplicaSeriesDirectory, TimeRange};
use hourwing_remote::{histogram::STALE_NAN_BITS, Label, SeriesBuf};
use std::mem::size_of;
use std::net::SocketAddr;

pub mod rw2;

const MAX_LABEL_BYTES: usize = 64 << 10;
const MAX_POINTS: usize = 8192;
const MAX_PROBES: usize = 65_536;
const MAX_LOOKUP_BYTES: usize = 1 << 20;

/// Trusted configuration for exactly one authenticated issuer and metric.
/// Label names are explicit. A registered alias may select a Pod on its own
/// only if the issuer guarantees its meaning on this metric. In particular,
/// an exporter, service VIP or other scrape target is not a direct Pod socket.
#[derive(Clone, Copy, Debug)]
pub struct PromBinding<'a> {
    pub owner: EntityScope<'a>,
    pub metric: &'a str,
    pub cluster_label: &'a str,
    pub namespace_label: &'a str,
    /// Up to eight label names. All present UID labels must agree. An
    /// undeclared `uid`, `pod_uid` or `k8s_pod_uid` blocks alias fallback.
    pub pod_uid_labels: &'a [&'a str],
    pub pod_name_label: Option<&'a str>,
    /// Exact IP:port, including the port. None ignores ordinary `instance`.
    pub direct_endpoint_label: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Evidence {
    PodUid,
    PodName,
    DirectEndpoint,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Unresolved {
    MissingMetric,
    MetricMismatch,
    MissingIssuer,
    IssuerMismatch,
    InvalidLabel,
    DuplicateLabel,
    UnregisteredUid,
    NoTrustedIdentity,
    PodUidConflict,
    PodNameConflict,
    EndpointConflict,
    HistoryGap,
    HistoryConflict,
    StaleMarker,
}

/// Zero-based coordinate in the decoder's two distinct sample arrays.
/// Exemplars and metadata are not samples.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Source {
    Sample(usize),
    Histogram(usize),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PointResolution<'a> {
    pub source: Source,
    pub timestamp_ms: i64,
    pub placement: Result<(Evidence, PodPlacement<'a>), Unresolved>,
}

fn identifier(s: &str) -> bool {
    (1..=253).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn conventional_uid(name: &str) -> bool {
    matches!(name, "uid" | "pod_uid" | "k8s_pod_uid")
}

impl PromBinding<'_> {
    fn validate(self) -> Result<(), EntityError> {
        if self.owner.scope.is_reserved()
            || !self.owner.cluster.is_some_and(identifier)
            || !identifier(self.owner.namespace)
            || self.metric.is_empty()
            || self.metric.len() > 1024
            || self.pod_uid_labels.len() > 8
            || (self.pod_uid_labels.is_empty()
                && self.pod_name_label.is_none()
                && self.direct_endpoint_label.is_none())
        {
            return Err(EntityError::InvalidInput);
        }
        let aliases = [self.cluster_label, self.namespace_label]
            .into_iter()
            .chain(self.pod_name_label)
            .chain(self.direct_endpoint_label);
        if aliases.clone().any(conventional_uid) {
            return Err(EntityError::InvalidInput);
        }
        let names = aliases.chain(self.pod_uid_labels.iter().copied());
        for (i, name) in names.clone().enumerate() {
            if !identifier(name) || name == "__name__" || names.clone().take(i).any(|n| n == name) {
                return Err(EntityError::InvalidInput);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Default)]
struct Claims<'a> {
    uid: Option<&'a str>,
    pod: Option<&'a str>,
    endpoint: Option<&'a str>,
}

impl<'a> Claims<'a> {
    fn read(binding: PromBinding<'_>, labels: &[Label<'a>]) -> Result<Self, Unresolved> {
        let mut claims = Self::default();
        let (mut metric, mut cluster, mut namespace) = (None, None, None);
        for (i, label) in labels.iter().enumerate() {
            if labels[..i].iter().any(|other| other.name == label.name) {
                return Err(Unresolved::DuplicateLabel);
            }
            let name = std::str::from_utf8(label.name).map_err(|_| Unresolved::InvalidLabel)?;
            let value = std::str::from_utf8(label.value).map_err(|_| Unresolved::InvalidLabel)?;
            if name.is_empty() {
                return Err(Unresolved::InvalidLabel);
            }
            if name == "__name__" {
                metric = Some(value);
            } else if name == binding.cluster_label {
                cluster = Some(value);
            } else if name == binding.namespace_label {
                namespace = Some(value);
            } else if binding.pod_uid_labels.contains(&name) {
                if !identifier(value) {
                    return Err(Unresolved::InvalidLabel);
                }
                if claims.uid.replace(value).is_some_and(|uid| uid != value) {
                    return Err(Unresolved::PodUidConflict);
                }
            } else if conventional_uid(name) {
                // An undeclared UID cannot authorize a match or disappear
                // behind a weaker registered name/address.
                return Err(Unresolved::UnregisteredUid);
            } else if Some(name) == binding.pod_name_label {
                if !identifier(value) {
                    return Err(Unresolved::InvalidLabel);
                }
                claims.pod = Some(value);
            } else if Some(name) == binding.direct_endpoint_label {
                if !value
                    .parse::<SocketAddr>()
                    .is_ok_and(|addr| addr.port() != 0)
                {
                    return Err(Unresolved::InvalidLabel);
                }
                claims.endpoint = Some(value);
            }
        }
        if metric.ok_or(Unresolved::MissingMetric)? != binding.metric {
            return Err(Unresolved::MetricMismatch);
        }
        if cluster.is_none() || namespace.is_none() {
            return Err(Unresolved::MissingIssuer);
        }
        if cluster != binding.owner.cluster || namespace != Some(binding.owner.namespace) {
            return Err(Unresolved::IssuerMismatch);
        }
        if claims.uid.is_none() && claims.pod.is_none() && claims.endpoint.is_none() {
            return Err(Unresolved::NoTrustedIdentity);
        }
        Ok(claims)
    }

    fn check(self, path: PodPlacement<'_>) -> Result<(), Unresolved> {
        if self.uid.is_some_and(|uid| uid != path.pod_uid) {
            return Err(Unresolved::PodUidConflict);
        }
        if self.pod.is_some_and(|pod| pod != path.pod) {
            return Err(Unresolved::PodNameConflict);
        }
        if self.endpoint.is_some_and(|addr| addr != path.instance) {
            return Err(Unresolved::EndpointConflict);
        }
        Ok(())
    }
}

/// Borrow a pinned directory and histories without allocating an alias index.
/// The existing exact postings use canonical cluster/namespace and pod or
/// instance labels for the registered metric, independent of wire label names.
pub struct PromEntityResolver<'a> {
    binding: PromBinding<'a>,
    versions: &'a PodHistory,
    history: &'a EntityHistory,
    directory: &'a ReplicaSeriesDirectory,
    watermark: ReadWatermark,
}

// At most two exact selections across the series, even for unordered samples.
// Limit candidate probes separately from memory and sample counts.
struct Lookups<'a> {
    names: Option<EntitySelection<'a>>,
    endpoints: Option<EntitySelection<'a>>,
    window: TimeRange,
    remaining_probes: usize,
    lookup_bytes: usize,
}

impl<'a> PromEntityResolver<'a> {
    /// Explicit registration by the authority, never derived from a request.
    pub fn register(
        binding: PromBinding<'a>,
        versions: &'a PodHistory,
        history: &'a EntityHistory,
        directory: &'a ReplicaSeriesDirectory,
        watermark: ReadWatermark,
    ) -> Result<Self, EntityError> {
        binding.validate()?;
        Ok(Self {
            binding,
            versions,
            history,
            directory,
            watermark,
        })
    }

    /// One result per float and native histogram, in each array's original
    /// order. Pass the caller's authenticated issuer separately. The caller
    /// bounds the request and decoder scratch. This per-series budget covers
    /// output, two selections and one transient UID lookup. One series is
    /// limited to 8,192 points, 64 KiB of labels and 65,536 candidate probes.
    /// No partial prefix escapes on budget exhaustion or an unavailable posting.
    pub fn resolve_series(
        &self,
        caller: EntityScope<'_>,
        series: &SeriesBuf<'_>,
        max_bytes: usize,
    ) -> Result<Vec<PointResolution<'a>>, EntityError> {
        self.authorize(caller)?;
        if !series.start_timestamps.is_empty() {
            return Err(EntityError::InvalidInput);
        }
        let (count, _) = Self::series_size(series)?;
        let (mut out, lookup_bytes) = Self::reserve_output(count, max_bytes)?;
        self.resolve_points(series, lookup_bytes, MAX_PROBES, |point| {
            out.push(point);
            Ok(())
        })?;
        Ok(out)
    }

    fn authorize(&self, caller: EntityScope<'_>) -> Result<(), EntityError> {
        if caller != self.binding.owner {
            return Err(EntityError::ScopeMismatch);
        }
        Ok(())
    }

    // Count expanded label bytes even when many references share one symbol.
    fn series_size(series: &SeriesBuf<'_>) -> Result<(usize, usize), EntityError> {
        let count = series
            .samples
            .len()
            .checked_add(series.histograms.len())
            .filter(|&n| n <= MAX_POINTS)
            .ok_or(EntityError::Budget)?;
        if series.labels.len() > super::MAX_SERIES_LABELS {
            return Err(EntityError::Budget);
        }
        let remaining = series
            .labels
            .iter()
            .try_fold(MAX_LABEL_BYTES, |remaining, label| {
                remaining
                    .checked_sub(label.name.len())
                    .and_then(|n| n.checked_sub(label.value.len()))
                    .ok_or(EntityError::Budget)
            })?;
        Ok((count, MAX_LABEL_BYTES - remaining))
    }

    fn reserve_output<T>(count: usize, max_bytes: usize) -> Result<(Vec<T>, usize), EntityError> {
        if count * size_of::<T>() > max_bytes {
            return Err(EntityError::Budget);
        }
        let mut out = Vec::new();
        out.try_reserve_exact(count)
            .map_err(|_| EntityError::Budget)?;
        let remaining = max_bytes
            .checked_sub(out.capacity() * size_of::<T>())
            .ok_or(EntityError::Budget)?;
        // Two selections and one transient UID lookup can coexist.
        Ok((out, (remaining / 3).min(MAX_LOOKUP_BYTES)))
    }

    // Selections are local to this series. Return the unused candidate probes
    // so a request visiting multiple series can enforce a single allowance.
    fn resolve_points(
        &self,
        series: &SeriesBuf<'_>,
        lookup_bytes: usize,
        remaining_probes: usize,
        mut emit: impl FnMut(PointResolution<'a>) -> Result<(), EntityError>,
    ) -> Result<usize, EntityError> {
        let points = series
            .samples
            .iter()
            .enumerate()
            .map(|(i, s)| {
                (
                    Source::Sample(i),
                    s.timestamp,
                    s.value.to_bits() == STALE_NAN_BITS,
                )
            })
            .chain(
                series
                    .histograms
                    .iter()
                    .enumerate()
                    .map(|(i, (ts, h))| (Source::Histogram(i), *ts, h.is_stale())),
            );
        let mut window = TimeRange {
            min_ts: i64::MAX,
            max_ts: i64::MIN,
        };
        for (_, ts, stale) in points.clone() {
            if stale {
                continue;
            }
            window.min_ts = window.min_ts.min(ts);
            window.max_ts = window.max_ts.max(ts);
        }
        let mut lookups = Lookups {
            names: None,
            endpoints: None,
            window,
            remaining_probes,
            lookup_bytes,
        };
        let claims = Claims::read(self.binding, &series.labels);
        for (source, timestamp_ms, stale) in points {
            let placement = match claims {
                Err(reason) => Err(reason),
                Ok(_) if stale => Err(Unresolved::StaleMarker),
                Ok(claims) => self.resolve_point(claims, timestamp_ms, &mut lookups)?,
            };
            emit(PointResolution {
                source,
                timestamp_ms,
                placement,
            })?;
        }
        Ok(lookups.remaining_probes)
    }

    fn by_uid(
        &self,
        uid: &str,
        ms: i64,
        max_bytes: usize,
    ) -> Result<Option<PodPlacement<'a>>, EntityError> {
        let query = PodQuery {
            owner: self.binding.owner,
            pod_uid: uid,
            max_bytes,
        };
        Ok(self.versions.at(query, ms)?.and_then(PodVersion::placement))
    }

    fn by_alias(
        &self,
        entity: Entity<&str>,
        ms: i64,
        lookups: &mut Lookups<'a>,
    ) -> Result<Option<PodPlacement<'a>>, EntityError> {
        let slot = match entity {
            Entity::PodName(_) => &mut lookups.names,
            Entity::Instance(_) => &mut lookups.endpoints,
            _ => return Err(EntityError::InvalidInput),
        };
        if slot.is_none() {
            *slot = Some(self.history.select(
                self.directory,
                self.binding.owner.scope,
                self.watermark,
                None,
                lookups.window,
                EntityQuery {
                    entity,
                    metric: self.binding.metric,
                    labels: &[],
                    max_bytes: lookups.lookup_bytes,
                },
            )?);
        }
        let selection = slot.as_ref().ok_or(EntityError::InvalidInput)?;
        // EntityHistory rejects overlapping placements for either alias at
        // build time. Multiple matching series witness the same unique path.
        for &id in selection.ids() {
            lookups.remaining_probes = lookups
                .remaining_probes
                .checked_sub(1)
                .ok_or(EntityError::Budget)?;
            if let Some(path) = selection.placement_at(id, ms) {
                if path.owner != self.binding.owner {
                    return Err(EntityError::ScopeMismatch);
                }
                return Ok(Some(path));
            }
        }
        Ok(None)
    }

    fn resolve_point(
        &self,
        claims: Claims<'_>,
        ms: i64,
        lookups: &mut Lookups<'a>,
    ) -> Result<Result<(Evidence, PodPlacement<'a>), Unresolved>, EntityError> {
        if let Some(uid) = claims.uid {
            if let Some(path) = self.by_uid(uid, ms, lookups.lookup_bytes)? {
                return Ok(claims.check(path).map(|()| (Evidence::PodUid, path)));
            }
        }

        // A live alias may disprove a missing UID, never replace it.
        for (alias, evidence) in [
            (claims.pod.map(Entity::PodName), Evidence::PodName),
            (
                claims.endpoint.map(Entity::Instance),
                Evidence::DirectEndpoint,
            ),
        ] {
            let Some(alias) = alias else { continue };
            let Some(path) = self.by_alias(alias, ms, lookups)? else {
                continue;
            };
            if let Err(reason) = claims.check(path) {
                return Ok(Err(reason));
            }
            if claims.uid.is_some() {
                return Ok(Err(Unresolved::HistoryGap));
            }
            return Ok(match self.by_uid(path.pod_uid, ms, lookups.lookup_bytes)? {
                Some(version) if version == path => Ok((evidence, path)),
                Some(_) => Err(Unresolved::HistoryConflict),
                None => Err(Unresolved::HistoryGap),
            });
        }
        Ok(Err(Unresolved::HistoryGap))
    }
}
