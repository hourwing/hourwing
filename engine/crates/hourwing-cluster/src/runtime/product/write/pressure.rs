// SPDX-License-Identifier: Apache-2.0
//! Secondary feedback gates new identities only. A probe never holds a pool lock.

use super::{NodeId, PeerRpc};
use crate::{peer_rpc::STATUS, product::MAX_STORAGE_NODES};
use serde_json::Value;
use std::future::Future;
use std::sync::atomic::{
    AtomicU8, AtomicUsize,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

const MARKED: u8 = 1;
const PROBING: u8 = 2;
const TIMEOUT: Duration = Duration::from_secs(4);
const BUSY: usize = MAX_STORAGE_NODES;

/// Both bits pause admission. The cursor is BUSY while any peer is being probed.
#[derive(Default)]
pub(in crate::runtime) struct ReplicaPressure {
    flags: [AtomicU8; MAX_STORAGE_NODES],
    next: AtomicUsize,
}

// Reserve before spawning so even cancellation before the first poll restores
// the mark and advances the cursor. Never retain the cluster runtime here.
struct Probe {
    pressure: Arc<ReplicaPressure>,
    slot: usize,
    clear: bool,
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.pressure.finish(self.slot, self.clear);
    }
}

fn can_resume(peer: u64, reply: Option<Value>) -> bool {
    reply.is_some_and(|reply| {
        let storage = &reply["storage"];
        storage["node"].as_u64() == Some(peer)
            && storage["identity_paused"].as_bool() == Some(false)
    })
}

impl ReplicaPressure {
    pub(super) fn any_paused(&self) -> bool {
        self.flags.iter().any(|flag| flag.load(Relaxed) != 0)
    }

    fn flag(&self, peer: NodeId) -> Option<&AtomicU8> {
        // Genesis and joined storage nodes are numbered consecutively from 1.
        self.flags
            .get(usize::try_from(peer.0.checked_sub(1)?).ok()?)
    }

    pub(in crate::runtime) fn mark(&self, peer: NodeId) {
        if let Some(flag) = self.flag(peer) {
            flag.fetch_or(MARKED, Relaxed);
        }
    }

    pub(in crate::runtime) fn paused(&self, peer: NodeId) -> bool {
        self.flag(peer).is_some_and(|flag| flag.load(Relaxed) != 0)
    }

    /// Called from the Tokio maintenance worker. Detach the probe so a slow
    /// STATUS cannot defer local seals, checkpoints or the next maintenance turn.
    pub(in crate::runtime) fn schedule(self: &Arc<Self>, rpc: &PeerRpc) -> Option<JoinHandle<()>> {
        self.schedule_with(rpc.id, |peer| {
            let rpc = rpc.clone();
            async move {
                let frame = rpc.encode_json(STATUS, &()).ok()?;
                rpc.call_frame_async(peer, frame, TIMEOUT).await.ok()
            }
        })
    }

    fn schedule_with<F>(
        self: &Arc<Self>,
        local: u64,
        status: impl FnOnce(u64) -> F,
    ) -> Option<JoinHandle<()>>
    where
        F: Future<Output = Option<Value>> + Send + 'static,
    {
        let mut probe = Probe {
            slot: self.claim(local)?,
            pressure: Arc::clone(self),
            clear: false,
        };
        let peer = probe.slot as u64 + 1;
        let reply = status(peer);
        Some(tokio::spawn(async move {
            probe.clear = can_resume(peer, reply.await);
            drop(probe);
        }))
    }

    #[cfg(test)]
    fn refresh_with(&self, local: u64, status: impl FnOnce(u64) -> Option<Value>) {
        if let Some(i) = self.claim(local) {
            let peer = i as u64 + 1;
            self.finish(i, can_resume(peer, status(peer)));
        }
    }

    fn claim(&self, local: u64) -> Option<usize> {
        let start = self.next.load(Acquire);
        if start == BUSY {
            return None;
        }
        for step in 0..MAX_STORAGE_NODES {
            let i = (start + step) % MAX_STORAGE_NODES;
            let peer = i as u64 + 1;
            let flag = &self.flags[i];
            if peer == local || flag.load(Relaxed) != MARKED {
                continue;
            }
            self.next
                .compare_exchange(start, BUSY, Acquire, Relaxed)
                .ok()?;
            // Another full turn may have completed since the initial scan.
            if flag
                .compare_exchange(MARKED, PROBING, Relaxed, Relaxed)
                .is_err()
            {
                self.next.store(start, Release);
                return None;
            }
            return Some(i);
        }
        None
    }

    fn finish(&self, i: usize, clear: bool) {
        if clear {
            // Preserve a fresh MARKED bit set while the request was in flight.
            self.flags[i].fetch_and(!PROBING, Relaxed);
        } else {
            self.flags[i].store(MARKED, Relaxed);
        }
        self.next.store((i + 1) % MAX_STORAGE_NODES, Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::future::{pending, ready};

    #[tokio::test]
    async fn one_slow_probe_blocks_other_probes_but_preserves_a_new_mark() {
        let pressure = Arc::new(ReplicaPressure::default());
        assert!(pressure.schedule_with(1, |_| ready(None)).is_none());
        pressure.mark(NodeId(2));
        pressure.mark(NodeId(3));
        let (started, entered) = tokio::sync::oneshot::channel();
        let (release, wait) = tokio::sync::oneshot::channel();
        let task = pressure
            .schedule_with(1, |peer| async move {
                started.send(peer).unwrap();
                wait.await.unwrap();
                Some(json!({"storage":{"node":peer,"identity_paused":false}}))
            })
            .unwrap();
        assert_eq!(entered.await.unwrap(), 2);
        assert!(pressure.paused(NodeId(2)));
        pressure.mark(NodeId(2));
        assert!(pressure.schedule_with(1, |_| ready(None)).is_none());
        release.send(()).unwrap();
        task.await.unwrap();
        assert!(pressure.paused(NodeId(2)));
        assert!(pressure.paused(NodeId(3)));
    }

    #[tokio::test]
    async fn cancellation_and_rpc_errors_preserve_marks_and_advance_the_cursor() {
        let pressure = Arc::new(ReplicaPressure::default());
        pressure.mark(NodeId(2));
        pressure.mark(NodeId(3));
        for wait_for_start in [false, true] {
            let (started, entered) = tokio::sync::oneshot::channel();
            let task = pressure
                .schedule_with(1, |peer| async move {
                    started.send(peer).unwrap();
                    pending().await
                })
                .unwrap();
            // Without this await the current-thread executor cannot poll the task.
            if wait_for_start {
                assert_eq!(entered.await.unwrap(), 2);
            }
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            assert!(pressure.paused(NodeId(2)));
            pressure
                .schedule_with(1, |peer| {
                    assert_eq!(peer, 3);
                    ready(None)
                })
                .unwrap()
                .await
                .unwrap();
            assert!(pressure.paused(NodeId(3)));
        }
        for expected in [2, 3] {
            pressure
                .schedule_with(1, |peer| {
                    assert_eq!(peer, expected);
                    let reply = json!({"storage":{"node":peer,"identity_paused":false}});
                    ready(Some(reply))
                })
                .unwrap()
                .await
                .unwrap();
            assert!(!pressure.paused(NodeId(expected)));
        }
    }

    #[test]
    fn only_an_explicit_clear_from_the_expected_node_resumes_admission() {
        let pressure = ReplicaPressure::default();
        pressure.refresh_with(1, |_| panic!("idle"));
        pressure.mark(NodeId(2));
        for reply in [
            None,
            Some(json!({})),
            Some(json!({"storage":{"node":2}})),
            Some(json!({"storage":{"node":2,"identity_paused":true}})),
            Some(json!({"storage":{"node":2,"identity_paused":"false"}})),
            Some(json!({"storage":{"node":3,"identity_paused":false}})),
        ] {
            pressure.refresh_with(1, |_| reply);
            assert!(pressure.paused(NodeId(2)));
        }
        pressure.refresh_with(1, |_| {
            Some(json!({"storage":{"node":2,"identity_paused":false}}))
        });
        assert!(!pressure.paused(NodeId(2)));
    }

    #[test]
    fn a_late_clear_cannot_erase_a_new_mark() {
        let pressure = ReplicaPressure::default();
        let peer = NodeId(2);
        pressure.mark(peer);
        pressure.refresh_with(1, |_| {
            assert!(pressure.paused(peer));
            pressure.mark(peer);
            pressure.refresh_with(1, |_| panic!("overlapping probe"));
            Some(json!({"storage":{"node":2,"identity_paused":false}}))
        });
        assert!(pressure.paused(peer));
        pressure.refresh_with(1, |_| {
            Some(json!({"storage":{"node":2,"identity_paused":false}}))
        });
        assert!(!pressure.paused(peer));
    }

    #[test]
    fn a_missing_peer_cannot_starve_the_last_joined_node() {
        let pressure = ReplicaPressure::default();
        let last = MAX_STORAGE_NODES as u64;
        for id in [1, 2, last] {
            pressure.mark(NodeId(id));
        }
        let mut calls = Vec::new();
        for _ in 0..3 {
            pressure.refresh_with(1, |peer| {
                calls.push(peer);
                (peer == last).then(|| json!({"storage":{"node":peer,"identity_paused":false}}))
            });
        }
        assert_eq!(calls, [2, last, 2]);
        assert!(pressure.paused(NodeId(2)));
        assert!(!pressure.paused(NodeId(last)));
    }
}
