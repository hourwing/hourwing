// SPDX-License-Identifier: Apache-2.0
//! Opt-in references carried by an exact, registered metric series. No
//! sample lookback, external query or expansion of the exemplar's attributes.
//! One immutable pool borrow covers the fence, directory, parts and read pin.

use super::{identifier, DataLink, DataLinkBinding, DataLinks, LinkBudget, LinkError, MetricPoint};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityHistory, EntityQuery, EntityScope, EntitySelection, PodPlacement,
};
use hourwing_tablet_contract::{
    validate_canonical_labels, Clock, OriginSeq, ReadWatermark, ReplicaSeriesDirectory, SeriesDef,
    SeriesId, SlotLocalBounds, TabletId, TabletRole, TimeRange, TimedExemplar,
};
use hourwing_tablet_store::PersistentTabletPool;
use std::mem::size_of;
use std::time::{Duration, Instant};

pub mod tiered;

type Result<T> = std::result::Result<T, LinkError>;
const TRACE_LEN: usize = 32;
const SPAN_LEN: usize = 16;

/// Issued by the host after authentication, independently of the requested
/// window. A reused name, endpoint or series ID does not grant a new Pod.
#[derive(Clone, Copy)]
pub struct ExemplarGrant<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub series_id: SeriesId,
    pub pod_uid: &'a str,
    pub window: TimeRange,
}

/// Scan admission counts entire overlapping exemplar sections, including
/// other series in the same scope, before native buffering or deduplication.
/// Output includes vector capacity, ID text and borrowed identity strings.
/// The selection has a separate 1 MiB cap. Store calls are synchronous.
#[derive(Clone, Copy, Debug)]
pub struct ExemplarBudget {
    pub max_scanned: usize,
    pub max_links: usize,
    pub max_output_bytes: usize,
    pub timeout: Duration,
}

impl ExemplarBudget {
    pub const MAX: Self = Self {
        max_scanned: LinkBudget::MAX.max_samples,
        max_links: LinkBudget::MAX.max_links,
        max_output_bytes: 1 << 20,
        timeout: LinkBudget::MAX.timeout,
    };
}

/// The witness is the exemplar itself. Its time need not be a scrape time.
/// IDs are the original nonzero ASCII hex values, never a rendered request.
#[derive(Debug, Eq, PartialEq)]
pub struct ExemplarLink<'a> {
    pub link: DataLink<'a>,
    pub origin: OriginSeq,
    pub trace_id: Box<str>,
    pub span_id: Box<str>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct ExemplarPlan<'a> {
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    /// Empty when the selected placement has no eligible exemplar.
    pub links: Vec<ExemplarLink<'a>>,
}

/// A trusted registration, not a selector supplied by the query. The full
/// canonical label set and first durable origin must still match on each read.
pub struct ExemplarLinks<'a> {
    owner: EntityScope<'a>,
    history: &'a EntityHistory,
    tablet: TabletId,
    series: &'a SeriesDef,
    metric: &'a str,
    binding: DataLinkBinding,
    limit: usize,
}

impl DataLinks<'_> {
    /// Bind a directory definition to the issuer's exact trace target. A
    /// provisional write reservation is insufficient. IDs alone cannot prove
    /// the error status required by an error-only trace selector.
    pub fn bind_exemplars<'s>(
        &'s self,
        tablet: TabletId,
        series: &'s SeriesDef,
        binding: DataLinkBinding,
    ) -> Result<ExemplarLinks<'s>> {
        let reg = self.0.as_ref().ok_or(LinkError::Disabled)?;
        if series.scope_id != reg.owner.scope {
            return Err(LinkError::Forbidden);
        }
        if reg.traces != Some(binding) {
            return Err(LinkError::Unbound);
        }
        let DataLinkBinding::Traces {
            error_only: false,
            limit,
            ..
        } = binding
        else {
            return Err(LinkError::Unknown);
        };
        if !tablet.is_valid()
            || series.first_origin == OriginSeq::ZERO
            || SeriesId::try_from_raw(series.series_id.0).is_err()
            || validate_canonical_labels(&series.canonical_labels).is_err()
        {
            return Err(LinkError::InvalidInput);
        }
        let metric = label(series, "__name__").ok_or(LinkError::InvalidInput)?;
        Ok(ExemplarLinks {
            owner: reg.owner,
            history: reg.history,
            tablet,
            series,
            metric,
            binding,
            limit: usize::from(limit),
        })
    }
}

fn label<'a>(def: &'a SeriesDef, name: &str) -> Option<&'a str> {
    def.canonical_labels
        .iter()
        .find(|l| l.name == name)
        .map(|l| l.value.as_str())
}

impl ExemplarLinks<'_> {
    /// Read one inclusive window of at most one day. Only the two original
    /// labels `trace_id` (32 hex digits) and `span_id` (16) are supported.
    /// Missing, additional or invalid labels supply no evidence. Conflicting
    /// pairs at one timestamp fail the request with `LinkError::Unknown`.
    ///
    /// Refuse pending WAL tails because ExemplarReadView buffers staging
    /// before the first callback and exposes no staging count. This reader
    /// never forces a checkpoint or changes the write path.
    /// A budget or consistency error discards the complete result.
    pub fn read<'g, F: Fs, C: Clock>(
        &self,
        grant: ExemplarGrant<'g>,
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        budget: ExemplarBudget,
    ) -> Result<ExemplarPlan<'g>> {
        if grant.owner != self.owner
            || grant.tablet != self.tablet
            || grant.series_id != self.series.series_id
            || !grant.window.contains_range(window)
        {
            return Err(LinkError::Forbidden);
        }
        if window.min_ts > window.max_ts || !identifier(grant.pod_uid) {
            return Err(LinkError::InvalidInput);
        }
        let max = ExemplarBudget::MAX;
        let scans = budget.max_scanned.min(max.max_scanned);
        let limit = budget.max_links.min(max.max_links).min(self.limit);
        let bytes = budget.max_output_bytes.min(max.max_output_bytes);
        if window.max_ts.saturating_sub(window.min_ts) >= 86_400_000
            || scans == 0
            || limit == 0
            || bytes < size_of::<ExemplarPlan<'_>>()
        {
            return Err(LinkError::Budget);
        }
        let start = Instant::now();
        let check = || {
            if start.elapsed() >= budget.timeout.min(max.timeout) {
                Err(LinkError::Budget)
            } else if pool.is_poisoned() {
                Err(LinkError::Unavailable)
            } else {
                Ok(())
            }
        };
        check()?;
        let tablet = self.tablet;
        let scope = self.owner.scope;
        let unavailable = |_| LinkError::Unavailable;
        let fence = pool.tablet_fence_state(tablet).map_err(unavailable)?;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary)
            || fence.installed_epoch != fence.fenced_epoch
            || fence.checkpoint_cut_seq != fence.durable_seq
        {
            return Err(LinkError::Unavailable);
        }
        let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        pool.tablet_coverage(tablet)
            .map_err(unavailable)?
            .require_local_query_complete(watermark.committed_seq, window)
            .map_err(unavailable)?;
        let (directory, _) = pool
            .tablet_directory_with_gen(tablet)
            .map_err(unavailable)?;
        let selected = self.select(directory, watermark, grant.pod_uid, window)?;
        check()?;
        let count = self.scan_bound(pool, window, scans, check)?;
        check()?;
        let mut plan = ExemplarPlan {
            tablet,
            watermark,
            links: Vec::new(),
        };
        let per_link = size_of::<ExemplarLink<'_>>()
            + grant.owner.namespace.len()
            + grant.owner.cluster.map_or(0, str::len)
            + grant.pod_uid.len()
            + TRACE_LEN
            + SPAN_LEN;
        let capacity = limit.min((bytes - size_of::<ExemplarPlan<'_>>()) / per_link);
        let view = pool
            .open_exemplar_read_view(tablet, scope, watermark, window)
            .map_err(unavailable)?;
        check()?;
        view.visit_exemplars(
            Some(&[grant.series_id]),
            |_| true,
            unavailable,
            |def, rows| {
                check()?;
                if def != self.series || !def.first_origin.is_visible_at(watermark) {
                    return Err(LinkError::Unavailable);
                }
                if rows.len() > count {
                    return Err(LinkError::Budget);
                }
                for row in rows {
                    check()?;
                    let ts = row.timestamp_ms;
                    if row.series_id != def.series_id
                        || !(window.min_ts..=window.max_ts).contains(&ts)
                        || row.origin < def.first_origin
                        || !row.origin.is_visible_at(watermark)
                    {
                        return Err(LinkError::Unavailable);
                    }
                    let Some(path) = selected.placement_at(row.series_id, ts) else {
                        continue; // deletion gap or a different generation
                    };
                    if path.owner != grant.owner {
                        return Err(LinkError::Forbidden);
                    }
                    if path.pod_uid != grant.pod_uid || !consistent_uids(def, path) {
                        continue;
                    }
                    let link = DataLink {
                        owner: grant.owner,
                        pod_uid: grant.pod_uid,
                        window: TimeRange {
                            min_ts: path.from_ms.max(window.min_ts),
                            max_ts: path
                                .until_ms
                                .map_or(window.max_ts, |end| (end - 1).min(window.max_ts)),
                        },
                        binding: self.binding,
                        confirmed_by: MetricPoint {
                            series_id: row.series_id,
                            timestamp_ms: ts,
                        },
                    };
                    plan.record(link, &row, capacity)?;
                }
                Ok(())
            },
        )?;
        check()?;
        Ok(plan)
    }

    fn select(
        &self,
        directory: &ReplicaSeriesDirectory,
        watermark: ReadWatermark,
        pod_uid: &str,
        window: TimeRange,
    ) -> Result<EntitySelection<'_>> {
        let id = self.series.series_id;
        if !directory.matches_metric_visible(id, self.owner.scope, watermark, self.metric)
            || directory.get(id).as_ref() != Some(self.series)
        {
            return Err(LinkError::Unknown);
        }
        let entity = match label(self.series, "pod") {
            Some(_) => Entity::Pod(pod_uid),
            None => Entity::Instance(label(self.series, "instance").ok_or(LinkError::Unknown)?),
        };
        let mut bounds = SlotLocalBounds::new();
        bounds.record(id);
        let selected = self.history.select(
            directory,
            self.owner.scope,
            watermark,
            Some(&bounds),
            window,
            EntityQuery {
                entity,
                metric: self.metric,
                labels: &[],
                max_bytes: 1 << 20,
            },
        )?;
        // Instance-only series may span multiple UIDs. A different UID is
        // never evidence for this grant, even with the same address.
        let mut known = false;
        for range in selected.windows(id) {
            let path = selected
                .placement_at(id, range.min_ts)
                .ok_or(LinkError::Unknown)?;
            if path.owner != self.owner {
                return Err(LinkError::Forbidden);
            }
            known |= path.pod_uid == pod_uid && consistent_uids(self.series, path);
        }
        if !known {
            return Err(LinkError::Unknown);
        }
        Ok(selected)
    }

    // Match the native reader's time/scope pruning conservatively. Include
    // even shards that the reader may skip and invisible or duplicate rows.
    fn scan_bound<F: Fs, C: Clock>(
        &self,
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        scans: usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<usize> {
        let unavailable = |_| LinkError::Unavailable;
        let mut count = 0u64;
        let mut charge = |range: TimeRange, n: u64| {
            check()?;
            if range.intersect(window).is_some() {
                count = count.checked_add(n).ok_or(LinkError::Budget)?;
                if count > scans as u64 {
                    return Err(LinkError::Budget);
                }
            }
            Ok(())
        };
        for part in pool.l0_parts(self.tablet).map_err(unavailable)? {
            if let Some(section) = part.section_for_scope(self.owner.scope) {
                charge(section.section_time_range, section.exemplar_count)?;
            }
        }
        for part in pool.l1_parts(self.tablet).map_err(unavailable)? {
            if part.scope_id == self.owner.scope {
                charge(part.time_window, part.exemplar_count)?;
            }
        }
        Ok(count as usize)
    }
}

impl<'g> ExemplarPlan<'g> {
    fn record(&mut self, link: DataLink<'g>, row: &TimedExemplar, capacity: usize) -> Result<()> {
        let Some((trace_id, span_id)) = reference(row) else {
            return Ok(());
        };
        // The reader sorts this single series by timestamp. One observed
        // point cannot disambiguate conflicting targets at the same instant.
        if let Some(prev) = self
            .links
            .last()
            .filter(|prev| prev.link.confirmed_by == link.confirmed_by)
        {
            return if prev.trace_id.as_ref() == trace_id && prev.span_id.as_ref() == span_id {
                Ok(())
            } else {
                Err(LinkError::Unknown)
            };
        }
        let n = self.links.len();
        if n >= capacity {
            return Err(LinkError::Budget);
        }
        if n == self.links.capacity() {
            self.links
                .try_reserve_exact(n.max(4).min(capacity - n))
                .map_err(|_| LinkError::Budget)?;
            if self.links.capacity() > capacity {
                return Err(LinkError::Budget);
            }
        }
        self.links.push(ExemplarLink {
            link,
            origin: row.origin,
            trace_id: trace_id.into(),
            span_id: span_id.into(),
        });
        Ok(())
    }
}

// EntityHistory already verifies pod, instance, namespace, cluster, uid
// and pod_uid. Additional explicit ownership labels can only corroborate.
fn consistent_uids(def: &SeriesDef, path: PodPlacement<'_>) -> bool {
    def.canonical_labels.iter().all(|label| {
        let expected = match label.name.as_str() {
            "k8s_pod_uid" | "k8s.pod.uid" => path.pod_uid,
            "deployment_uid" => path.deployment_uid,
            "replicaset_uid" | "replica_set_uid" => path.replica_set_uid,
            "node_uid" => path.node_uid,
            _ => return true,
        };
        label.value == expected
    })
}

fn reference(row: &TimedExemplar) -> Option<(&str, &str)> {
    // Only the unambiguous, canonical pair. No aliases, attribute fallback,
    // parsing of payloads, or combining partial IDs from separate exemplars.
    let [span, trace] = row.labels.as_slice() else {
        return None;
    };
    let valid = |s: &str, n| {
        s.len() == n && s.bytes().all(|b| b.is_ascii_hexdigit()) && s.bytes().any(|b| b != b'0')
    };
    (trace.name == "trace_id"
        && span.name == "span_id"
        && valid(&trace.value, TRACE_LEN)
        && valid(&span.value, SPAN_LEN))
    .then_some((trace.value.as_str(), span.value.as_str()))
}
