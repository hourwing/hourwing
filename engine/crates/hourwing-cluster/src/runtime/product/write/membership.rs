// SPDX-License-Identifier: Apache-2.0
//! Only a backfilling, paused secondary needs a per-ID admission check.
//! This cannot replace replication or advance a watermark.

use super::*;
use hourwing_tablet_store::store_pool::PrimaryIdentityVersion;

const MAX_IDS: usize = 32_768;
const MAX_SUBS: usize = 512;
const PROOF_WAIT: Duration = Duration::from_millis(250);

#[derive(Serialize, Deserialize)]
struct Membership {
    group: ScopeGroupId,
    tablet: TabletId,
    epoch: Epoch,
    scope: ScopeId,
    ids: Box<[(SeriesId, OriginSeq)]>,
}

impl Membership {
    fn prepare(
        sub: &RoutedTabletWrite,
        series: &[RoutedSeriesBatch],
        index: &PrimaryIdentityVersion,
    ) -> Option<Self> {
        let ids = series
            .iter()
            .map(|entry| index.lookup(sub.scope_id, sub.label_arena.get(entry.label_range())?))
            .collect::<Option<Box<[_]>>>()?;
        Some(Self {
            group: sub.scope_group,
            tablet: sub.tablet_id,
            epoch: sub.epoch,
            scope: sub.scope_id,
            ids,
        })
    }
}

type SendMembership<'a> = dyn Fn(&[Membership], Duration) -> Option<Vec<bool>> + 'a;

struct ProofRequest<'a> {
    deadline: Instant,
    send: &'a SendMembership<'a>,
}

impl ProofRequest<'_> {
    fn query(&self, items: &[Membership]) -> Option<Vec<bool>> {
        let wait = self.deadline.checked_duration_since(Instant::now())?;
        (self.send)(items, wait).filter(|reply| reply.len() == items.len())
    }

    fn admit<'a>(
        &self,
        node: &StorageNode,
        inputs: impl Iterator<Item = &'a mut PrimaryWriteInput>,
    ) {
        let mut frame = ProofFrame::default();
        'sub: for input in inputs {
            let sub = &input.sub;
            if sub.series.is_empty() {
                continue;
            }
            let Some(wait) = self.deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let version = {
                let Some(mut pool) = node.pool.try_write_for(wait) else {
                    break;
                };
                // The authoritative receipt lookup is repeated under the
                // ticket. A large retry must not consume a new proof slot.
                if pool.is_durable_retry(
                    sub.tablet_id,
                    sub.scope_id,
                    sub.sub_batch_id,
                    &sub.payload_sha256,
                    sub.epoch,
                ) {
                    continue;
                }
                let Some(version) = pool.primary_identity_version(sub.tablet_id) else {
                    continue;
                };
                version
            };
            if frame.items.len() == MAX_SUBS || frame.ids + sub.series.len() > MAX_IDS {
                frame.flush(self);
            }
            // The limits apply to a single message. An oversized sub-batch
            // needs every chunk confirmed before its last chunk can qualify.
            let mut rows = sub.series.as_slice();
            while rows.len() > MAX_IDS {
                let (chunk, tail) = rows.split_at(MAX_IDS);
                let Some(part) = Membership::prepare(sub, chunk, &version) else {
                    continue 'sub;
                };
                if self.query(&[part]).as_deref() != Some(&[true]) {
                    continue 'sub;
                }
                rows = tail;
            }
            if let Some(item) = Membership::prepare(sub, rows, &version) {
                frame.ids += item.ids.len();
                frame.items.push(item);
                frame.targets.push((&mut input.verified_replica, version));
            }
        }
        frame.flush(self);
    }
}

#[derive(Default)]
struct ProofFrame<'a> {
    items: Vec<Membership>,
    targets: Vec<(
        &'a mut Option<PrimaryIdentityVersion>,
        PrimaryIdentityVersion,
    )>,
    ids: usize,
}

impl ProofFrame<'_> {
    fn flush(&mut self, request: &ProofRequest<'_>) {
        if self.items.is_empty() {
            return;
        }
        if let Some(reply) = request.query(&self.items) {
            for ((output, version), confirmed) in self.targets.drain(..).zip(reply) {
                if confirmed {
                    *output = Some(version);
                }
            }
        }
        self.items.clear();
        self.targets.clear();
        self.ids = 0;
    }
}

impl pressure::ReplicaPressure {
    pub(super) fn verify_partial_replicas(
        &self,
        rpc: &PeerRpc,
        node: &StorageNode,
        caught_up: &BTreeSet<TabletId>,
        inputs: &mut [PrimaryWriteInput],
    ) {
        if !self.any_paused() {
            return;
        }
        let deadline = Instant::now() + PROOF_WAIT;
        let peers: BTreeSet<_> = inputs
            .iter()
            .filter_map(|input| input.sub.secondary_node)
            .filter(|peer| self.paused(*peer))
            .collect();
        for peer in peers {
            let request = ProofRequest {
                deadline,
                send: &|items, wait| {
                    rpc.call_with_timeout(peer.0, peer_rpc::KNOWN_SERIES, items, wait)
                        .ok()
                },
            };
            request.admit(
                node,
                inputs.iter_mut().filter(|input| {
                    input.sub.secondary_node == Some(peer)
                        && !caught_up.contains(&input.sub.tablet_id)
                }),
            );
        }
    }
}

#[cfg(test)]
pub(super) fn check_proof_frames(
    node: &StorageNode,
    known: impl Fn(u8) -> RoutedTabletWrite,
    unknown: impl Fn() -> RoutedTabletWrite,
) {
    use std::cell::RefCell;
    // Repeat the same physical ID so the boundary test needs only a single
    // committed definition. The client has already verified its WAL receipt.
    let wide = |mut sub: RoutedTabletWrite, count: usize| {
        let first = &sub.series[0];
        let (slot, label_start, label_len) = (first.slot, first.label_start, first.label_len);
        sub.series.resize_with(count, || RoutedSeriesBatch {
            slot,
            label_start,
            label_len,
            samples: RoutedSamples::One(RoutedSampleItem {
                timestamp_ms: 0,
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.0),
            }),
        });
        PrimaryWriteInput::measure(sub)
    };
    let run = |inputs: &mut [PrimaryWriteInput], deny: Option<usize>| {
        let calls = RefCell::new(Vec::new());
        let send = |items: &[Membership], _: Duration| {
            let mut recorded = calls.borrow_mut();
            let count = items.iter().map(|m| m.ids.len()).sum::<usize>();
            assert!(count <= MAX_IDS && items.len() <= MAX_SUBS);
            recorded.push(count);
            Some(vec![deny != Some(recorded.len()); items.len()])
        };
        let request = ProofRequest {
            deadline: Instant::now() + Duration::from_secs(30),
            send: &send,
        };
        request.admit(node, inputs.iter_mut());
        calls.into_inner()
    };
    let mut split = [wide(known(6), MAX_IDS), wide(known(7), 1)];
    assert_eq!(run(&mut split, None), [MAX_IDS, 1]);
    assert!(split.iter().all(|input| input.verified_replica.is_some()));
    let mut skipped = [
        wide(known(1), MAX_IDS),
        wide(unknown(), MAX_IDS),
        wide(known(7), 1),
    ];
    assert_eq!(run(&mut skipped, None), [1]);
    assert!(skipped[0].verified_replica.is_none() && skipped[1].verified_replica.is_none());
    assert!(skipped[2].verified_replica.is_some());
    for denied in [None, Some(1), Some(2)] {
        let mut big = [wide(known(8), MAX_IDS + 1)];
        let frames = run(&mut big, denied);
        assert_eq!(
            frames,
            if denied == Some(1) {
                vec![MAX_IDS]
            } else {
                vec![MAX_IDS, 1]
            }
        );
        assert_eq!(big[0].verified_replica.is_some(), denied.is_none());
    }
    let mut many = (0..=MAX_SUBS)
        .map(|_| wide(known(9), 1))
        .collect::<Vec<_>>();
    assert_eq!(run(&mut many, None), [MAX_SUBS, 1]);
    assert!(many.iter().all(|input| input.verified_replica.is_some()));
    let version = split[0].verified_replica.as_ref().unwrap();
    let mut pool = node.pool.write();
    assert!(pool.primary_identity_unchanged(TabletId(1), version));
    pool.allocate_series(
        TabletId(1),
        ScopeId::DEFAULT,
        SlotId(0),
        vec![CanonicalLabel::new("__name__", "changed").unwrap()],
        OriginSeq::ZERO,
    )
    .unwrap();
    assert!(!pool.primary_identity_unchanged(TabletId(1), version));
}

impl ClusterRuntime {
    pub(in crate::runtime::product) fn replica_knows_series(
        &self,
        from: NodeId,
        body: &[u8],
    ) -> Result<Vec<bool>, String> {
        let items: Vec<Membership> = crate::control_plane::socket::parse(body)?;
        if items.len() > MAX_SUBS
            || items.iter().map(|item| item.ids.len()).sum::<usize>() > MAX_IDS
        {
            return Err("series membership request too large".into());
        }
        let (id, node) = self.product_node().map_err(|e| e.message)?;
        let snap = self.refresh_snapshot().map_err(|e| e.message)?;
        Ok(items
            .iter()
            .map(|item| {
                if item.ids.is_empty()
                    || !product_route(&snap, item.group, item.tablet, item.epoch).is_ok_and(
                        |route| {
                            route.primary.node_id == from
                                && route.secondary.as_ref().is_some_and(|s| s.node_id == id)
                        },
                    )
                {
                    return false;
                }
                let directory = {
                    let pool = node.pool.read();
                    if pool.is_poisoned() {
                        return false;
                    }
                    pool.secondary_directory(item.tablet, item.epoch)
                };
                directory.is_some_and(|index| {
                    item.ids
                        .iter()
                        .all(|&(key, origin)| index.covers_series_origin(item.scope, key, origin))
                })
            })
            .collect())
    }
}
