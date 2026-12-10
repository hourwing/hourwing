//! The surviving AB member proposes a fence; C durably chooses the successor.

use super::protocol::{CallError, Request, Response};
use super::{unavailable, Node};
use hourwing::cluster_store::{ClusterStatus, Fence, Member};
use hourwing_engine::Error;
use std::sync::Arc;
use std::time::Duration;

impl Node {
    pub(super) async fn supervise(self: Arc<Self>) {
        let (partner, target) = match self.member() {
            Member::A => (Member::B, 3),
            Member::B => (Member::A, 2),
            Member::C => unreachable!("only AB members propose a fence"),
        };
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut missed: u8 = 0;
        let mut last_error = None;
        loop {
            timer.tick().await;
            let Ok(status) = self.local_status().await else {
                continue;
            };
            if status.epoch == 1 {
                if self.ping(partner).await.is_ok() {
                    missed = 0;
                } else {
                    missed = missed.saturating_add(1);
                }
            }

            if status.pending.is_none() && !(status.epoch == 1 && (status.fencing || missed >= 3)) {
                continue;
            }
            // Queue alongside admitted writes so heavy traffic cannot starve
            // a pending fence. Recheck the disk after obtaining the slot.
            let _ordered = self.order.lock().await;
            let Ok(status) = self.local_status().await else {
                continue;
            };
            let result = if status.epoch == 1 && (status.fencing || missed >= 3) {
                self.cutover(target, &status).await
            } else if status.pending.is_some()
                && (status.epoch == target
                    || (status.epoch == 1 && missed == 0 && self.member() == Member::B))
            {
                self.resume_pending().await
            } else {
                continue;
            };
            match result {
                Ok(()) => last_error = None,
                Err(error) if last_error.as_ref() != Some(&error.to_string()) => {
                    eprintln!("hourwing: cluster recovery: {error}");
                    last_error = Some(error.to_string());
                }
                Err(_) => {}
            }
        }
    }

    pub(super) async fn check_candidate(
        self: &Arc<Self>,
        target: u64,
    ) -> Result<ClusterStatus, Error> {
        let witness = self.local_status().await?;
        if witness.epoch != 1 {
            return Ok(witness);
        }
        let retiring = match target {
            2 => Member::A,
            3 => Member::B,
            _ => return Err(Error::invalid("unknown successor epoch")),
        };
        match self.call(retiring, &Request::Ping, &[]).await {
            Err(CallError::Unreachable(_)) => {}
            // An authenticated peer can also report that its disk is failed.
            Err(CallError::Rejected(error)) if !error.is_invalid() => {}
            Err(error) => return Err(error.into()),
            Ok((Response::Pong, _)) => {
                return Err(unavailable(format!(
                    "C can still reach healthy member {retiring:?}"
                )))
            }
            Ok(_) => return Err(unavailable("invalid candidate health response")),
        }
        self.local_status().await
    }

    pub(super) async fn cutover(
        self: &Arc<Self>,
        target: u64,
        local: &ClusterStatus,
    ) -> Result<(), Error> {
        // Before pinning an epoch, two members must independently observe the
        // loss. An already durable local fence must finish even if the old
        // member has come back while the witness's reply was in flight.
        let witness = if local.fencing {
            self.peer_status(Member::C).await?
        } else {
            match self
                .exchange(Member::C, Request::CheckCandidate(target), &[])
                .await?
            {
                Response::Head(status) if status.member == Member::C => *status,
                _ => return Err(unavailable("C did not confirm the successor candidate")),
            }
        };
        if witness.layout != local.layout {
            return Err(unavailable("C reported a different cluster layout"));
        }
        if witness.epoch != 1 && witness.epoch != target {
            // The other candidate won. Our epoch-1 fence, if any, remains inert.
            return Ok(());
        }

        if target == 2 {
            if let Some(prepared) = &local.prepared {
                if witness.sequence >= prepared.plan.sequence {
                    if let Some(witnessed) = self.lookup(prepared.plan.sequence).await? {
                        let prepared = prepared.clone();
                        self.disk(move |store| store.finish_commit(&prepared, &witnessed))
                            .await?;
                    }
                }
            }
        }
        let fence = self.disk(move |store| store.begin_fence_to(target)).await?;
        if target == 3 && witness.epoch == 1 {
            self.reconcile_ab(&fence, &witness).await?;
        }
        let Response::Fence(witnessed) = self
            .exchange(Member::C, Request::Fence(fence.clone()), &[])
            .await?
        else {
            return Err(unavailable("C did not persist the fence"));
        };
        self.disk(move |store| store.finish_fence_to(target, &fence, &witnessed))
            .await?;
        Ok(())
    }

    async fn reconcile_ab(
        self: &Arc<Self>,
        fence: &Fence,
        witness: &ClusterStatus,
    ) -> Result<(), Error> {
        if fence.sequence == witness.sequence && fence.chain == witness.chain {
            return Ok(());
        }
        if Some(fence.sequence) != witness.sequence.checked_add(1) {
            return Err(unavailable("A and C disagree on the committed AB cut"));
        }
        let sequence = fence.sequence;
        let record = self
            .disk(move |store| store.committed_certificate(sequence))
            .await?
            .filter(|record| {
                record.plan.epoch == 1
                    && record.plan.previous == witness.chain
                    && record.chain == fence.chain
            })
            .ok_or_else(|| unavailable("A has no published AB certificate at C's next cut"))?;
        match self
            .exchange(
                Member::C,
                Request::ReconcileAb(fence.clone(), record.clone()),
                &[],
            )
            .await?
        {
            Response::Commit(published) if published == record => Ok(()),
            _ => Err(unavailable(
                "C did not reconcile A's published AB certificate",
            )),
        }
    }
}
