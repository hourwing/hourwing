// SPDX-License-Identifier: Apache-2.0

//! Read-only extension of the per-tablet window RPC. Share one plan, keep
//! every tablet's ticket, and carry the existing binary batches verbatim.

use super::*;
use crate::memory::QueryMemory;
use std::io;

pub(super) const WIDTH: usize = 4;
const MAGIC: &[u8] = b"HWNW\x01";
const MAX_LEASE: usize = 4096;

#[derive(Serialize, Deserialize)]
pub(in crate::runtime::product) struct NodeWindow {
    plan: RateRequest,
    more: Vec<(ScopeGroupId, TabletId, ReadWatermark)>,
}

#[derive(Serialize, Deserialize)]
enum Decline {
    Ordinary,
    Cost(String),
    Timeout,
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid node window reply")
}

fn take<'a>(body: &mut &'a [u8], limit: usize) -> io::Result<&'a [u8]> {
    let header = body.split_off(..4).ok_or_else(invalid)?;
    let len = u32::from_le_bytes(header.try_into().map_err(|_| invalid())?) as usize;
    if len == 0 || len > limit {
        return Err(invalid());
    }
    body.split_off(..len).ok_or_else(invalid)
}

fn decode(
    body: &[u8],
    expected: usize,
    memory: &Arc<QueryMemory>,
) -> io::Result<(Vec<RateReply>, bool)> {
    let Some(mut body) = body.strip_prefix(MAGIC) else {
        let refusal = match peer_rpc::decode_reply::<Decline>(body)? {
            Decline::Ordinary => RateReply::UseRawEvaluator,
            Decline::Cost(message) => RateReply::CostLimit(message),
            Decline::Timeout => RateReply::Timeout,
        };
        return Ok((vec![refusal], false));
    };
    let merged = match body.split_off_first() {
        Some(0) => false,
        Some(1) if expected > 1 => true,
        _ => return Err(invalid()),
    };
    if !(1..=WIDTH).contains(&expected) {
        return Err(invalid());
    }
    let mut replies = Vec::with_capacity(expected);
    for _ in 0..expected {
        let lease = serde_json::from_slice(take(&mut body, MAX_LEASE)?)?;
        let batch = take(&mut body, MAX_PARTIAL_BYTES)?;
        let mut held = memory.reservation();
        held.add(batch.len())?;
        replies.push(RateReply::Partial {
            lease,
            batch: batch.to_vec(),
            _held: Some(held),
        });
    }
    if !body.is_empty() {
        return Err(invalid());
    }
    Ok((replies, merged))
}

fn put(out: &mut Vec<u8>, data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32).to_le_bytes());
    out.extend_from_slice(data);
}

impl PartialFanout {
    pub(super) fn read_node_window(
        &self,
        target: NodeId,
        plan: &RateRequest,
        following: &[PlannedTabletRead],
        snapshot: &RoutingTableSnapshot,
    ) -> Result<Option<Vec<RateReply>>, ClusterHttpError> {
        let mut more = Vec::new();
        for item in following.iter().take(WIDTH - 1) {
            if item.target_node != target {
                break;
            }
            more.push((
                item.scope_group,
                item.tablet_id,
                minimum_for(snapshot, item)?,
            ));
        }
        let n = more.len() + 1;
        let request = NodeWindow {
            plan: plan.clone(),
            more,
        };
        let response = self
            .rpc
            .call_query_with_cancel(
                target.0,
                peer_rpc::READ_WINDOW_NODE,
                &request,
                &self.query_memory,
                Some(&self.cancel),
            )
            .and_then(|raw| decode(&raw, n, &self.query_memory));
        match response {
            Ok((replies, merged)) => {
                self.window_planner.node_reply(n, merged);
                Ok(Some(replies))
            }
            // A pre-extension reader refuses the method before evaluating it.
            // Never reinterpret a timeout, bad ticket or malformed frame as an upgrade.
            Err(e)
                if matches!(
                    e.to_string().as_str(),
                    "unknown peer RPC method" | "unknown data-plane RPC"
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(query_rpc_error("node window RPC", e)),
        }
    }
}

impl ClusterRuntime {
    pub(in crate::runtime::product) fn reply_node_window_with_cancel(
        &self,
        request: NodeWindow,
        cancel: Option<&AtomicBool>,
    ) -> io::Result<bytes::Bytes> {
        let result = self
            .node_window(request, cancel, || {
                self.control_plane
                    .current_routing_snapshot(self.clock.now())
            })
            .map_err(|e| self.after_storage_failure(e));
        let decline = match result {
            Ok(Ok(bytes)) => return Ok(bytes),
            Ok(Err(refusal)) => Ok(refusal),
            Err(e) if e.error_type == "cost_limit" => Ok(Decline::Cost(e.message)),
            Err(e) if e.error_type == "timeout" => Ok(Decline::Timeout),
            Err(e) => Err(e.message),
        };
        Ok(self
            .query_memory
            .reservation()
            .bind(peer_rpc::reply(decline)?)?)
    }

    fn node_window(
        &self,
        request: NodeWindow,
        cancel: Option<&AtomicBool>,
        current: impl FnOnce() -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError>,
    ) -> Result<Result<bytes::Bytes, Decline>, ClusterHttpError> {
        if let Ok(product) = self.product() {
            product.writes.record_query();
        }
        let NodeWindow { plan, more } = request;
        if more.len() >= WIDTH || plan.expression.len() > MAX_PLAN_BYTES {
            return Err(ClusterHttpError::bad_data(
                "invalid node window width or expression",
            ));
        }
        let deadline = Instant::now() + Duration::from_nanos(plan.remaining_ns.min(PEER_RATE_NS));
        if let Some(flag) = cancel {
            if let Err(err) = check_deadline_or_cancel(deadline, flag) {
                if err.error_type == "cancelled" {
                    self.record_storage_read_cancelled_in_scan();
                }
                return Err(err);
            }
        }
        let mut inputs = vec![(plan.group, plan.tablet, plan.minimum)];
        for (group, tablet, minimum) in more {
            if inputs.iter().any(|&(g, t, _)| (g, t) == (group, tablet)) {
                return Err(ClusterHttpError::bad_data("duplicate node window tablet"));
            }
            inputs.push((group, tablet, minimum));
        }
        let mut parts = Vec::with_capacity(inputs.len());
        let mut output = self.query_memory.reservation();
        // Scope and epoch misses share one leader lookup across this RPC.
        let mut current = Some(current);
        for (group, tablet, minimum) in inputs {
            if let Some(flag) = cancel {
                if let Err(err) = check_deadline_or_cancel(deadline, flag) {
                    if err.error_type == "cancelled" {
                        self.record_storage_read_cancelled_in_scan();
                    }
                    return Err(err);
                }
            } else {
                check_deadline(deadline)?;
            }
            let remaining_ns = deadline
                .saturating_duration_since(Instant::now())
                .as_nanos() as u64;
            let read = RateRequest {
                group,
                tablet,
                minimum,
                remaining_ns,
                ..plan.clone()
            };
            match self.window_partial_with_refresh(read, true, cancel, &mut current)? {
                RateReply::Partial {
                    lease,
                    batch,
                    _held,
                } => {
                    let receipt = serde_json::to_vec(&lease)
                        .map_err(|e| ClusterHttpError::internal(e.to_string()))?;
                    if receipt.len() > MAX_LEASE {
                        return Err(ClusterHttpError::internal("oversized window receipt"));
                    }
                    output.add(receipt.capacity())?;
                    parts.push(Part {
                        receipt,
                        batch,
                        _held,
                    });
                }
                RateReply::UseRawEvaluator => return Ok(Err(Decline::Ordinary)),
                RateReply::CostLimit(message) => return Ok(Err(Decline::Cost(message))),
                RateReply::Timeout => return Ok(Err(Decline::Timeout)),
            }
        }
        let merged = combine(&mut parts, &self.query_memory);
        let size = MAGIC.len()
            + 1
            + parts
                .iter()
                .map(|p| 8 + p.receipt.len() + p.batch.len())
                .sum::<usize>();
        output.add(size)?;
        let mut raw = Vec::with_capacity(size);
        raw.extend_from_slice(MAGIC);
        raw.push(u8::from(merged));
        for p in parts {
            put(&mut raw, &p.receipt);
            put(&mut raw, &p.batch);
        }
        if let Some(flag) = cancel {
            if let Err(err) = check_deadline_or_cancel(deadline, flag) {
                if err.error_type == "cancelled" {
                    self.record_storage_read_cancelled_in_scan();
                }
                return Err(err);
            }
        } else {
            check_deadline(deadline)?;
        }
        Ok(Ok(output.bind(raw)?))
    }
}

struct Part {
    receipt: Vec<u8>,
    batch: Vec<u8>,
    _held: Option<QueryReservation>,
}

// Combine aligned, highly reduced extrema before transmission. Keep an
// explicit empty batch with every other receipt. Never reorder floating
// sums, NaNs or signed zero ties across interleaved tablet IDs.
fn combine(parts: &mut [Part], memory: &Arc<QueryMemory>) -> bool {
    if parts.len() < 2 || parts.iter().any(|p| p.batch.len() > 32 * 1024) {
        return false;
    }
    let bytes = parts.iter().map(|p| p.batch.len()).sum::<usize>();
    let mut scratch = memory.reservation();
    // Bound the decoded keys, sparse step states and lookup map. Low headroom
    // simply keeps the independently encoded payloads.
    let limit = bytes * 32 + 4096;
    if scratch.add(limit).is_err() {
        return false;
    }
    let budget = QueryMemoryBudget::new(limit / 2);
    let Some((folded, empty)) = aligned(parts, &budget) else {
        return false;
    };
    if folded.len() + empty.len() * (parts.len() - 1) >= bytes {
        return false;
    }
    // Replace in place. Original byte reservations remain live through encoding.
    for (i, p) in parts.iter().enumerate() {
        let data = if i == 0 { &folded } else { &empty };
        if data.len() > p.batch.capacity() {
            return false;
        }
    }
    for (i, p) in parts.iter_mut().enumerate() {
        p.batch.clear();
        p.batch
            .extend_from_slice(if i == 0 { &folded } else { &empty });
    }
    true
}

fn aligned(parts: &[Part], budget: &QueryMemoryBudget) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut batches = parts
        .iter()
        .map(|p| TabletPartialBatch::decode_bytes_bounded(&p.batch, budget).ok());
    let mut first = batches.next()??;
    let op = first.agg_op;
    if !matches!(op, PartialAggOp::Min | PartialAggOp::Max) || first.groups.len() < 2 {
        return None;
    }
    let symbols = &first.exported_symbols;
    let positions: BTreeMap<_, _> = first
        .groups
        .iter()
        .enumerate()
        .map(|(i, g)| (key(symbols, &g.key_labels), i))
        .collect();
    for next in batches {
        let next = next?;
        if next.agg_op != op
            || next.effective_steps != first.effective_steps
            || next.step_invariant != first.step_invariant
            || next.groups.len() != first.groups.len()
        {
            return None;
        }
        for g in &next.groups {
            let index = *positions.get(&key(&next.exported_symbols, &g.key_labels))?;
            let dest = &mut first.groups[index].steps;
            if dest.len() != g.steps.len() {
                return None;
            }
            for ((i, a), (j, b)) in dest.iter_mut().zip(&g.steps) {
                let (PartialStepState::Extrema(a), PartialStepState::Extrema(b)) = (a, b) else {
                    return None;
                };
                if *i != *j || *a == 0.0 || *b == 0.0 || !a.is_finite() || !b.is_finite() {
                    return None;
                }
                if (op == PartialAggOp::Max && *b > *a) || (op == PartialAggOp::Min && *b < *a) {
                    *a = *b;
                }
            }
        }
    }
    let empty = TabletPartialBatch::empty(op, first.effective_steps as usize, first.step_invariant);
    Some((first.encode_bytes(), empty.encode_bytes()))
}

// All indices were checked by decode_bytes_bounded. Symbol IDs themselves
// are private to a tablet and cannot serve as cross-tablet keys.
fn key<'a>(symbols: &'a [String], pairs: &[(u32, u32)]) -> Vec<(&'a str, &'a str)> {
    pairs
        .iter()
        .map(|&(a, b)| (symbols[a as usize].as_str(), symbols[b as usize].as_str()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_promql::pushdown::ExportedGroupPartial;

    #[test]
    fn node_window_refreshes_only_a_route_behind_the_installed_primary() {
        use hourwing_tablet_store::RoleChange;

        let temp = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(temp.path());
        config.node_count = 2;
        config.tablet_count = 1;
        let nodes = [NodeId(1), NodeId(2)];
        let specs = build_uniform_shared_specs(2, 1).unwrap();
        let control = Arc::new(
            LocalControlPlane::new(&nodes, &specs, &[], LeaseTimingConfig::default()).unwrap(),
        );
        let key = RouteKey::parse_user_key("large").unwrap();
        let scope = control.ensure_route_key(&key).unwrap();
        let clock = Arc::new(SystemMonoClock::new());
        let addr = SocketAddr::from(([127, 0, 0, 1], 0));
        let cardinality =
            cardinality::PrimaryCardinality::new(config.quota_limits, Default::default(), None);
        let runtime = ClusterRuntime::open_product(
            config,
            NodeRole::All,
            control.clone(),
            clock.clone(),
            ProductRuntime {
                cluster_name: "window".into(),
                rpc: PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1, addr), (2, addr)]))),
                generation: "first".into(),
                writes: Default::default(),
                fanout: Default::default(),
                scheduler: Default::default(),
                cardinality: RwLock::new(cardinality),
                governance_snapshot_cache: Mutex::default(),
                local_429_cache: Mutex::default(),
                quota_explain: Default::default(),
                maintenance: Default::default(),
                maintenance_backlog: Default::default(),
                maintenance_gate: Default::default(),
                repair: Default::default(),
                backup_op_lock: Mutex::new(()),
                backup_v2: Mutex::default(),
                backup_control: None,
                local_disk: None,
                local_draining: None,
                node_admin: None,
                raft_status: None,
                _dir_lock: None,
            },
            &specs,
            false,
        )
        .unwrap();
        let (id, node) = runtime.product_node().unwrap();
        let group = ScopeGroupId::SHARED;
        let tablet = TabletId(1);
        let range = TimeRange::inclusive(300_000, 600_000).unwrap();
        let request = |epoch| NodeWindow {
            plan: RateRequest {
                expression: "sum(online_total)".into(),
                ts: 600_000,
                grid: None,
                lookback: 300_000,
                subquery_step: 60_000,
                use_start_timestamps: false,
                group,
                tablet,
                scope,
                minimum: ReadWatermark::new(epoch, TabletSeq::ZERO),
                range,
                remaining_ns: PEER_RATE_NS,
            },
            more: Vec::new(),
        };
        let no_refresh = || -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
            panic!("unexpected leader lookup")
        };
        let cached = runtime.renew_node_leases(id, node).unwrap();
        // Install and heartbeat a new epoch while the routing reader still has
        // the old one. Neither the scope nor its time range has moved.
        let leader =
            LocalControlPlane::new(&nodes, &specs, &[], LeaseTimingConfig::default()).unwrap();
        let sync_pair = |plane: &LocalControlPlane, epoch| {
            let coverage = node.pool.read().tablet_coverage(tablet).unwrap().clone();
            for replica in nodes {
                plane.sync_replica_state(
                    group,
                    tablet,
                    replica,
                    epoch,
                    TabletSeq::ZERO,
                    coverage.clone(),
                );
            }
        };
        let change_role = |change| {
            node.pool
                .write()
                .apply_role_changes(&[change])
                .unwrap()
                .remove(0)
                .unwrap();
        };
        let install = |epoch| {
            change_role(RoleChange::AdvanceIncumbent(tablet, epoch));
            sync_pair(&leader, epoch);
            let report = ReplicaWatermark {
                group,
                tablet,
                committed: 0,
                epoch,
            };
            node.renew_primary_leases(
                &leader,
                id,
                clock.as_ref(),
                || vec![report],
                std::iter::empty(),
            )
            .unwrap()
        };
        let missing_scope = install(Epoch(2));
        assert_eq!(leader.ensure_route_key(&key).unwrap(), scope);
        let current = || leader.current_routing_snapshot(clock.now());
        assert_eq!(
            cached.owned_time_ranges_for_tablet(group, tablet, &[scope], range),
            [range]
        );
        {
            let fresh = current().unwrap();
            let pool = node.pool.read();
            let fence = pool.tablet_fence_state(tablet).unwrap();
            assert!(active_primary(&cached, group, id, fence).is_none());
            assert!(active_primary(&fresh, group, id, fence).is_some());
        }
        for epoch in [Epoch(1), Epoch(3)] {
            let error = runtime
                .node_window(request(epoch), None, no_refresh)
                .err()
                .unwrap();
            assert_eq!(error.message, "rate partial primary placement changed");
        }
        let read = || request(Epoch(2));
        let mut expired = read();
        expired.plan.remaining_ns = 0;
        let error = runtime
            .node_window(expired, None, no_refresh)
            .err()
            .unwrap();
        assert_eq!(error.error_type, "timeout");
        let error = runtime
            .node_window(read(), None, || Ok(missing_scope))
            .err()
            .unwrap();
        assert_eq!(error.message, "rate partial scope placement changed");
        let error = runtime
            .node_window(read(), None, || Ok(cached))
            .err()
            .unwrap();
        assert_eq!(error.message, "rate partial primary placement changed");
        let cancelled = AtomicBool::new(false);
        let error = runtime
            .node_window(read(), Some(&cancelled), || {
                cancelled.store(true, Ordering::Relaxed);
                current()
            })
            .err()
            .unwrap();
        assert_eq!(error.error_type, "cancelled");
        // A fresh pin cannot substitute for independent verification before return.
        let error = runtime.node_window(read(), None, current).err().unwrap();
        assert_eq!(error.message, "read primary placement changed");
        let Ok(frame) = runtime
            .node_window(read(), None, || {
                assert!(node.pool.try_write().is_some());
                assert!(node.leases.try_write().is_some());
                sync_pair(&control, Epoch(2));
                current()
            })
            .unwrap()
        else {
            panic!("eligible read declined");
        };
        let (parts, _) = decode(&frame, 1, &runtime.query_memory).unwrap();
        let RateReply::Partial { lease, .. } = &parts[0] else {
            panic!("missing window receipt");
        };
        assert_eq!(lease.ticket.rate_scope, Some((scope, range)));
        assert_eq!(lease.ticket.ticket.watermark, read().plan.minimum);
        runtime.receive_verify(&lease.ticket).unwrap();

        control
            .confirm_lease_revoked(id, tablet, Epoch(2), clock.now())
            .unwrap();
        let error = runtime.node_window(read(), None, no_refresh).err().unwrap();
        assert_eq!(error.message, "rate partial primary placement changed");

        let granted = install(Epoch(3));
        let read = || request(Epoch(3));
        let error = runtime
            .node_window(read(), None, || {
                node.leases
                    .write()
                    .get_mut(&tablet)
                    .unwrap()
                    .revoke(Epoch(3));
                Ok(granted)
            })
            .err()
            .unwrap();
        assert_eq!(
            error.message,
            ContractError::LeaseRevoked {
                tablet_id: tablet,
                revoked_epoch: Epoch(3),
            }
            .to_string()
        );
        let error = runtime.node_window(read(), None, no_refresh).err().unwrap();
        assert_eq!(error.message, "rate partial primary placement changed");

        let granted = install(Epoch(4));
        let read = || request(Epoch(4));
        let mut coverage = CoverageManifest::new_full(group, tablet, specs[0].slot_range, Epoch(4));
        coverage.committed_seq = TabletSeq::FIRST;
        leader.sync_replica_state(
            group,
            tablet,
            NodeId(2),
            Epoch(4),
            TabletSeq::FIRST,
            coverage,
        );
        let error = runtime.node_window(read(), None, current).err().unwrap();
        assert_eq!(error.message, "rate partial committed coverage unavailable");
        let error = runtime
            .node_window(read(), None, || {
                change_role(RoleChange::Retain(tablet, Epoch(5)));
                Ok(granted)
            })
            .err()
            .unwrap();
        assert_eq!(error.message, "rate partial primary placement changed");
    }

    fn part(reverse: bool, x: f64, y: f64) -> Part {
        let mut batch = TabletPartialBatch::empty(PartialAggOp::Max, 1, false);
        batch.exported_symbols = if reverse {
            vec!["zone", "b", "a"]
        } else {
            vec!["zone", "a", "b"]
        }
        .into_iter()
        .map(str::to_owned)
        .collect();
        for (i, v) in [x, y].into_iter().enumerate() {
            batch.groups.push(ExportedGroupPartial {
                key_labels: vec![(0, i as u32 + 1)],
                steps: vec![(0, PartialStepState::Extrema(v))],
            });
        }
        Part {
            receipt: vec![u8::from(reverse)],
            batch: batch.encode_bytes(),
            _held: None,
        }
    }

    #[test]
    fn window_combines_by_label_bytes_and_keeps_all_receipts() {
        let mut parts = [part(false, 3., 4.), part(true, 2., 5.)];
        let mem = QueryMemory::new(1 << 20);
        assert!(combine(&mut parts, &mem));
        assert_eq!(parts[0].receipt, [0]);
        assert_eq!(parts[1].receipt, [1]);
        let first = TabletPartialBatch::decode_bytes(&parts[0].batch).unwrap();
        assert!(matches!(
            first.groups[0].steps[0].1,
            PartialStepState::Extrema(5.)
        ));
        assert!(matches!(
            first.groups[1].steps[0].1,
            PartialStepState::Extrema(4.)
        ));
        assert!(TabletPartialBatch::decode_bytes(&parts[1].batch)
            .unwrap()
            .groups
            .is_empty());
        assert_eq!(mem.used(), 0);
    }

    #[test]
    fn window_no_reordering_of_signed_zero_nan_or_disjoint_keys() {
        let mem = QueryMemory::new(1 << 20);
        for value in [-0., 0., f64::NAN] {
            let mut parts = [part(false, 3., 4.), part(true, 5., value)];
            let before = parts.each_ref().map(|p| p.batch.clone());
            assert!(!combine(&mut parts, &mem));
            assert_eq!(parts.map(|p| p.batch), before);
        }
        let mut parts = [part(false, 3., 4.), part(true, 5., 6.)];
        let mut other = TabletPartialBatch::decode_bytes(&parts[1].batch).unwrap();
        other.exported_symbols[1] = "c".into();
        parts[1].batch = other.encode_bytes();
        assert!(!combine(&mut parts, &mem));
        assert!(!combine(
            &mut [part(false, 3., 4.), part(true, 5., 6.)],
            &QueryMemory::new(1)
        ));
    }

    #[test]
    fn window_frame_is_bounded_and_requires_exact_coverage() {
        let lease = TicketLease {
            ticket: ProductReadTicket {
                generation: "test".into(),
                group: ScopeGroupId::SHARED,
                ticket: ReadExecutionTicket {
                    tablet_id: TabletId(1),
                    watermark: ReadWatermark::new(Epoch(1), TabletSeq(11)),
                    deadline: MonoInstant(21),
                },
                rate_scope: Some((ScopeId(1), TimeRange::inclusive(10, 20).unwrap())),
            },
            remaining_ns: 11,
            queued_ns: 0,
        };
        let mut bytes = MAGIC.to_vec();
        bytes.push(0);
        put(&mut bytes, &serde_json::to_vec(&lease).unwrap());
        let data = part(false, 2., 3.).batch;
        put(&mut bytes, &data);
        let mem = QueryMemory::new(1 << 20);
        for end in 0..bytes.len() {
            assert!(decode(&bytes[..end], 1, &mem).is_err());
        }
        assert!(decode(&bytes, 2, &mem).is_err());
        assert!(decode(&bytes, 0, &mem).is_err());
        assert!(decode(&bytes, 1, &QueryMemory::new(1)).is_err());
        let (replies, merged) = decode(&bytes, 1, &mem).unwrap();
        assert!(!merged);
        assert!(matches!(&replies[0],RateReply::Partial{batch,..} if batch==&data));
        assert_eq!(mem.used(), data.len());
        drop(replies);
        bytes.push(0);
        assert!(decode(&bytes, 1, &mem).is_err());
        bytes[MAGIC.len() + 1..][..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode(&bytes, 1, &mem).is_err());
        assert_eq!(mem.used(), 0);
    }
}
