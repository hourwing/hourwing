// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::control_plane::rebuild::{RebuildId, TabletRebuild};
use crate::control_plane::socket::{parse, SocketControlPlane};
use sha2::{Digest, Sha256};

use peer_rpc::REBUILD_CHUNK_BYTES as CHUNK_BYTES;
const MAGIC: &[u8; 8] = b"HWRBC001";
const HEADER: usize = 8 + 32 + 8 + 8;

#[derive(Serialize, Deserialize)]
struct ChunkRequest {
    id: RebuildId,
    offset: usize,
    digest: Option<[u8; 32]>,
}

struct Export {
    id: RebuildId,
    bytes: Vec<u8>,
    digest: [u8; 32],
    cut: TabletSeq,
}

#[derive(Default)]
pub(crate) struct RebuildExport(Mutex<Option<Export>>);

impl ClusterRuntime {
    pub(crate) fn receive_rebuild_chunk(
        &self,
        control: &SocketControlPlane,
        cache: &RebuildExport,
        from: u64,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        let req: ChunkRequest = parse(body)?;
        let (me, node) = self.product_node().map_err(|e| e.message)?;
        let mut cached = cache.0.lock();
        let (plan, previous_primary) = control
            .copy_plan(req.id)
            .filter(|(p, _)| p.primary == me.0 && p.secondary == from)
            .ok_or("no committed rebuild for this source and target")?;
        if cached.as_ref().is_none_or(|c| c.id != req.id) {
            if req.offset != 0 || req.digest.is_some() {
                return Err("restart snapshot transfer".into());
            }
            // Release the previous tablet image before materializing the next one.
            cached.take();
            let tid = TabletId(req.id.tablet);
            let epoch = Epoch(req.id.epoch);
            // Publication of the new epoch is impossible until this frozen source
            // and the designated target have both persisted the same prefix.
            let cut = {
                let mut pool = node.pool.write();
                let fence = pool.tablet_fence_state(tid).map_err(|e| e.to_string())?;
                let previous_role = if previous_primary == me.0 {
                    TabletRole::Primary
                } else {
                    TabletRole::Secondary
                };
                if !(fence.installed_epoch == epoch && fence.role == TabletRole::Primary
                    || fence.installed_epoch.0.checked_add(1) == Some(epoch.0)
                        && fence.role == previous_role)
                    || fence.fenced_epoch != fence.installed_epoch
                    || fence.durable_seq.0 < plan.minimum_cut
                {
                    return Err("source disk does not hold the required prefix and epoch".into());
                }
                let was_secondary = fence.role == TabletRole::Secondary;
                let cut = pool
                    .promote_rebuild_primary(tid, epoch)
                    .map_err(|e| e.to_string())?;
                if was_secondary {
                    let product = self.product().map_err(|e| e.message)?;
                    let mut card = product.cardinality.lock();
                    card.recover(&pool);
                    product
                        .maintenance_backlog
                        .update_active_series(card.active_series_total());
                }
                cut
            };
            let bytes = node
                .pool
                .read()
                .export_rebuild_snapshot(tid, epoch)
                .map_err(|e| e.to_string())?;
            let digest = Sha256::digest(&bytes).into();
            *cached = Some(Export {
                id: req.id,
                bytes,
                digest,
                cut,
            });
        }
        let export = cached.as_ref().ok_or("snapshot export unavailable")?;
        if req.offset >= export.bytes.len() || (req.offset > 0 && req.digest != Some(export.digest))
        {
            return Err("snapshot transfer changed".into());
        }
        let end = req
            .offset
            .saturating_add(CHUNK_BYTES)
            .min(export.bytes.len());
        let mut reply = Vec::with_capacity(HEADER + end - req.offset);
        reply.extend_from_slice(MAGIC);
        reply.extend_from_slice(&export.digest);
        reply.extend_from_slice(&(export.bytes.len() as u64).to_be_bytes());
        reply.extend_from_slice(&export.cut.0.to_be_bytes());
        reply.extend_from_slice(&export.bytes[req.offset..end]);
        Ok(reply)
    }

    fn install_product_rebuild(&self, node: &StorageNode, plan: TabletRebuild) -> io::Result<u64> {
        let tid = TabletId(plan.id.tablet);
        let epoch = Epoch(plan.id.epoch);
        {
            let pool = node.pool.read();
            check_product_storage_health(&pool).map_err(|e| io::Error::other(e.message))?;
            if let Some(cut) = pool.installed_rebuild_cut(tid, epoch) {
                return Ok(cut.0);
            }
        }
        let rpc = &self.product().map_err(|e| io::Error::other(e.message))?.rpc;
        let mut bytes = Vec::new();
        let mut expected = None;
        loop {
            let request = ChunkRequest {
                id: plan.id,
                offset: bytes.len(),
                digest: expected.map(|(digest, _, _)| digest),
            };
            let reply = rpc.call_reply_bytes(plan.primary, peer_rpc::REBUILD_CHUNK, &request)?;
            if !reply.starts_with(MAGIC) || reply.len() <= HEADER {
                return Err(peer_rpc::decode_reply::<()>(&reply)
                    .err()
                    .unwrap_or_else(|| io::Error::other("invalid rebuild reply")));
            }
            let digest: [u8; 32] = reply[8..40].try_into().map_err(io::Error::other)?;
            let total = u64::from_be_bytes(reply[40..48].try_into().map_err(io::Error::other)?);
            let cut = u64::from_be_bytes(reply[48..HEADER].try_into().map_err(io::Error::other)?);
            let header = (digest, total, cut);
            let part = &reply[HEADER..];
            let remaining = total
                .checked_sub(bytes.len() as u64)
                .ok_or_else(|| io::Error::other("invalid snapshot offset"))?;
            if expected.is_some_and(|v| v != header)
                || cut < plan.minimum_cut
                || part.len() as u64 != remaining.min(CHUNK_BYTES as u64)
            {
                return Err(io::Error::other("inconsistent rebuild chunk"));
            }
            if bytes.is_empty() {
                let capacity = usize::try_from(total)
                    .map_err(|_| io::Error::other("snapshot exceeds address space"))?;
                bytes
                    .try_reserve_exact(capacity)
                    .map_err(io::Error::other)?;
            }
            bytes.extend_from_slice(part);
            if bytes.len() as u64 == total {
                if <[u8; 32]>::from(Sha256::digest(&bytes)) != digest {
                    return Err(io::Error::other("rebuild digest mismatch"));
                }
                let mut pool = node.pool.write();
                let was_primary = pool
                    .tablet_fence_state(tid)
                    .is_ok_and(|f| f.role == TabletRole::Primary);
                let installed = pool
                    .install_rebuild_snapshot(tid, epoch, &bytes)
                    .map_err(io::Error::other)?;
                if was_primary {
                    self.forget_product_primary(tid);
                }
                if installed.0 != cut {
                    return Err(io::Error::other("storage installed a different cut"));
                }
                return Ok(cut);
            }
            expected = Some(header);
        }
    }

    fn forget_product_primary(&self, tid: TabletId) {
        if let Some(product) = &self.product {
            let mut card = product.cardinality.lock();
            card.forget_tablet(tid);
            product
                .maintenance_backlog
                .update_active_series(card.active_series_total());
        }
    }

    pub(crate) fn reconcile_product_tablets(
        &self,
        control: &SocketControlPlane,
        cache: &RebuildExport,
    ) {
        // This worker owns no heartbeat or request thread. Retry partial disk and network
        // operations from the applied Raft intent, including after a process restart.
        if let Err(e) = control.plan_product_rebuilds() {
            eprintln!("hourwing: planning tablet rebuilds: {e}");
        }
        let Ok((me, node)) = self.product_node() else {
            return;
        };
        {
            let mut cached = cache.0.lock();
            if cached
                .as_ref()
                .is_some_and(|e| control.copy_plan(e.id).is_none())
            {
                cached.take();
            }
        }
        let (installs, fences) =
            control.local_rebuild_work(me, |tid| node.fences.get(tid).map(|f| f.fenced_epoch));
        for (tid, epoch) in fences {
            // A returning disk may still call itself Primary. Persist its exclusion
            // without deleting data; a future install replaces the complete replica.
            let mut pool = node.pool.write();
            let was_primary = pool
                .tablet_fence_state(tid)
                .is_ok_and(|f| f.role == TabletRole::Primary);
            match pool.fence_tablet(tid, epoch) {
                Ok(_) if was_primary => self.forget_product_primary(tid),
                Ok(_) => {}
                Err(e) => eprintln!("hourwing: fencing former replica {}: {e}", tid.0),
            }
        }
        let mut interrupted_sources = BTreeSet::new();
        for plan in installs {
            if interrupted_sources.contains(&plan.primary) {
                continue;
            }
            let result = match self.install_product_rebuild(node, plan) {
                Ok(cut) => control.report_installed(plan.id, cut),
                Err(e) => {
                    // The source may still be building the first chunk when the RPC times out.
                    // Let this tablet retry its cached export before requesting another image.
                    if matches!(
                        e.kind(),
                        io::ErrorKind::TimedOut
                            | io::ErrorKind::WouldBlock
                            | io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::ConnectionReset
                    ) {
                        interrupted_sources.insert(plan.primary);
                    }
                    Err(e.to_string())
                }
            };
            if let Err(e) = result {
                eprintln!(
                    "hourwing: rebuilding tablet {} epoch {}: {e}",
                    plan.id.tablet, plan.id.epoch
                );
            }
        }
    }
}
