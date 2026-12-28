// SPDX-License-Identifier: Apache-2.0
//! Opt-in, in-memory rechecks for late watch evidence. One batch borrows one
//! immutable decoded request. Nothing here waits, writes, or schedules retries.
//!
//! The caller authenticates and authorizes the full issuer on every read,
//! supplies trusted, intersected histories and bounds decoding and outstanding
//! batches per issuer. Request attributes cannot grant access. Neither the
//! arrival clock nor these results establish control-plane capture time,
//! successful conversion or a committed metric write.

use super::{
    visit_points, Claims, EntityError, EntityScope, OtlpEntityHistory, PointResolution, Request,
    Unresolved,
};
use std::mem::size_of;

/// Per authorized request. The caller allocates this share of the scope budget.
#[derive(Clone, Copy, Debug)]
pub struct GraceLimits {
    pub grace_ms: u64,
    pub max_pending_points: usize,
    /// Combined vector storage for the first answer and the pending coordinates.
    /// Borrowed request, history and any results saved by a visitor are separate.
    pub max_bytes: usize,
}

/// The complete initial answer survives failure to admit a batch. On overflow
/// no prefix is queued. The caller can still use [OtlpEntityHistory::resolve]
/// on the source request at query time. Use that same full read to revalidate
/// initial matches after a correction. Gap rechecks never certify them.
pub struct FirstPass<'r, 'h> {
    pub initial: Vec<PointResolution<'h>>,
    pub pending: Result<Pending<'r>, Overflow>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Overflow {
    Deadline,
    Points,
    Bytes,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Grace {
    Checked,
    /// No visitor calls. The caller may still use [Pending::query].
    Expired,
}

struct Coordinate {
    resource: usize,
    scope: usize,
    metric: usize,
    point: usize,
}

/// Only original HistoryGap coordinates, in request order. Does not retain the
/// first answer or any placement. Drop this handle to release the batch.
pub struct Pending<'r> {
    owner: EntityScope<'r>,
    request: &'r Request<'r>,
    gaps: Vec<Coordinate>,
    last_ms: u64,
    deadline_ms: u64,
}

impl<'h> OtlpEntityHistory<'h> {
    /// Resolve once and admit only gaps. An invalid point, missing UID or
    /// conflicting claim cannot be promoted by this interface. `received_ms`
    /// is the caller's monotonic receipt clock, independent of OTLP timestamps.
    pub fn resolve_with_grace<'r>(
        &self,
        authorized: EntityScope<'r>,
        request: &'r Request<'r>,
        received_ms: u64,
        mut limits: GraceLimits,
    ) -> Result<FirstPass<'r, 'h>, EntityError> {
        if authorized != self.owner {
            return Err(EntityError::ScopeMismatch);
        }
        let initial = self.resolve(authorized.scope, request, limits.max_bytes)?;
        let initial_bytes = initial.capacity() * size_of::<PointResolution<'_>>();
        limits.max_bytes = limits
            .max_bytes
            .checked_sub(initial_bytes)
            .ok_or(EntityError::Budget)?;
        let pending = Pending::admit(authorized, request, received_ms, &initial, limits);
        Ok(FirstPass { initial, pending })
    }
}

impl<'r> Pending<'r> {
    fn admit(
        owner: EntityScope<'r>,
        request: &'r Request<'r>,
        received_ms: u64,
        initial: &[PointResolution<'_>],
        limits: GraceLimits,
    ) -> Result<Self, Overflow> {
        let deadline_ms = received_ms
            .checked_add(limits.grace_ms)
            .ok_or(Overflow::Deadline)?;
        let missing = initial
            .iter()
            .filter(|row| matches!(row.placement, Err(Unresolved::HistoryGap)));
        let count = missing.clone().count();
        if count > limits.max_pending_points {
            return Err(Overflow::Points);
        }
        let capacity = limits.max_bytes / size_of::<Coordinate>();
        if count > capacity {
            return Err(Overflow::Bytes);
        }
        let mut gaps = Vec::new();
        gaps.try_reserve_exact(count).map_err(|_| Overflow::Bytes)?;
        if gaps.capacity() > capacity {
            return Err(Overflow::Bytes);
        }
        gaps.extend(missing.map(|row| Coordinate {
            resource: row.resource_index,
            scope: row.scope_index,
            metric: row.metric_index,
            point: row.point_index,
        }));
        Ok(Self {
            owner,
            request,
            gaps,
            last_ms: received_ms,
            deadline_ms,
        })
    }

    pub fn point_count(&self) -> usize {
        self.gaps.len()
    }

    /// Allocated coordinate storage. The decoded request stays caller-owned.
    pub fn retained_bytes(&self) -> usize {
        self.gaps.capacity() * size_of::<Coordinate>()
    }

    /// Exclusive. Zero grace immediately leaves only query-time resolution.
    pub fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }

    /// One caller-driven pass over the original gaps, even after a previous
    /// match. A correction or withdrawal therefore cannot reuse a stale answer.
    /// The receipt clock must never go backwards or reopen an expired window.
    pub fn recheck<'h>(
        &mut self,
        authorized: EntityScope<'_>,
        history: &OtlpEntityHistory<'h>,
        now_ms: u64,
        visit: impl FnMut(PointResolution<'h>),
    ) -> Result<Grace, EntityError> {
        self.authorize(authorized, history)?;
        if now_ms < self.last_ms {
            return Err(EntityError::InvalidInput);
        }
        self.last_ms = now_ms;
        if now_ms >= self.deadline_ms {
            return Ok(Grace::Expired);
        }
        self.visit(history, visit);
        Ok(Grace::Checked)
    }

    /// Explicit query-time fallback, including after expiry. Only the caller's
    /// current history and the original point participate in the result.
    pub fn query<'h>(
        &self,
        authorized: EntityScope<'_>,
        history: &OtlpEntityHistory<'h>,
        visit: impl FnMut(PointResolution<'h>),
    ) -> Result<(), EntityError> {
        self.authorize(authorized, history)?;
        self.visit(history, visit);
        Ok(())
    }

    fn authorize(
        &self,
        authorized: EntityScope<'_>,
        history: &OtlpEntityHistory<'_>,
    ) -> Result<(), EntityError> {
        if authorized != self.owner || history.owner != self.owner {
            return Err(EntityError::ScopeMismatch);
        }
        Ok(())
    }

    fn visit<'h>(
        &self,
        history: &OtlpEntityHistory<'h>,
        mut emit: impl FnMut(PointResolution<'h>),
    ) {
        // The private indices came from resolve on this exact immutable request.
        // Parse each touched resource once and walk each touched metric once,
        // sharing the original visitor for all OTLP point kinds.
        for resource in self.gaps.chunk_by(|a, b| a.resource == b.resource) {
            let rm = &self.request.resource_metrics[resource[0].resource];
            let claims = Claims::resource(&rm.resource, self.owner);
            for metric in resource.chunk_by(|a, b| a.scope == b.scope && a.metric == b.metric) {
                let first = &metric[0];
                let data = &rm.scope_metrics[first.scope].metrics[first.metric].data;
                let mut gaps = metric.iter().peekable();
                visit_points(data, |point_index, time_unix_nano, flags, attrs| {
                    if gaps.next_if(|gap| gap.point == point_index).is_some() {
                        emit(PointResolution {
                            resource_index: first.resource,
                            scope_index: first.scope,
                            metric_index: first.metric,
                            point_index,
                            time_unix_nano,
                            placement: history.resolve_point(claims, time_unix_nano, flags, attrs),
                        });
                    }
                });
            }
        }
    }
}
