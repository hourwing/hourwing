//! C pulls one committed AB batch at a time, then replays its local successor archive.

use super::protocol::{CallError, Head, Request, Response};
use super::{unavailable, Node};
use bytes::Bytes;
use hourwing::cluster_store::{ClusterStatus, Member, RawWrite};
use hourwing_engine::Error;
use serde::Serialize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct Repair {
    pub wake: Notify,
    activity: Mutex<Activity>,
    fence_confirmed: AtomicBool,
    authority_generation: AtomicU64,
}

#[derive(Default)]
struct Activity {
    started_at_unix_ms: Option<u64>,
    last_error: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    WaitingForFence,
    Backfilling,
    CatchingUp,
    Ready,
    Retrying,
}

#[derive(Serialize)]
struct Progress {
    state: State,
    started_at_unix_ms: Option<u64>,
    completed_at_unix_ms: Option<u64>,
    elapsed_ms: Option<u64>,
    first_installed_at_unix_ms: Option<u64>,
    last_installed_at_unix_ms: Option<u64>,
    target_batches: u64,
    target_raw_bytes: u64,
    target_points: u64,
    installed_batches: u64,
    installed_raw_bytes: u64,
    installed_points: u64,
    through_sequence: u64,
    complete: bool,
    last_error: Option<String>,
}

#[derive(Serialize)]
struct Status {
    #[serde(flatten)]
    journal: ClusterStatus,
    repair: Progress,
    independent_head: Option<Head>,
}

impl Node {
    pub async fn repair_history(self: Arc<Self>) {
        let repair = self.repair.as_ref().expect("C repair enabled");
        let mut started = false;
        let mut timer = tokio::time::interval(Duration::from_millis(200));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let result = self.repair_step(repair, &mut started).await;
            repair
                .activity
                .lock()
                .expect("repair activity lock")
                .last_error = result.as_ref().err().map(ToString::to_string);
            // Drain available work immediately. A new C commit wakes the idle
            // worker, and the timer retries unavailable peers and unfinished commits.
            if !matches!(result, Ok(true)) {
                tokio::select! {
                    _ = repair.wake.notified() => {},
                    _ = timer.tick() => {},
                }
            }
        }
    }

    async fn repair_step(
        self: &Arc<Self>,
        repair: &Repair,
        started: &mut bool,
    ) -> Result<bool, Error> {
        if !*started {
            if !repair.fence_confirmed.load(Ordering::Relaxed) {
                let local = self.local_status().await?;
                let Some(fence) = &local.fence else {
                    return Ok(false);
                };
                if local.epoch == 1 {
                    return Ok(false);
                }
                let source = Member::primary(local.epoch)?;
                let (generation, primary) = self.primary_history_head(source).await?;
                if primary.epoch != local.epoch
                    || primary.layout != local.layout
                    || primary.fence.as_ref() != Some(fence)
                    || primary.fencing
                {
                    return Err(unavailable("the coordinator has not published C's fence"));
                }
                // The immutable AB prefix can be repaired while the head
                // is advancing or the coordinator reports an uncommitted write.
                let _ = self.certify_history_head(primary, Some(generation)).await;
            }
            repair
                .activity
                .lock()
                .expect("repair activity lock")
                .started_at_unix_ms = Some(now_ms());
            *started = true;
        }

        let (handle, step) = self
            .disk(|store| Ok((store.history_repair()?, store.history_step()?)))
            .await?;
        let Some(step) = step else {
            let local = self.local_status().await?;
            let (generation, primary) = self
                .primary_history_head(Member::primary(local.epoch)?)
                .await?;
            self.certify_history_head(primary, Some(generation)).await?;
            return Ok(false);
        };
        let backfill = if step.record.plan.epoch == 1 {
            let source = Member::primary(step.fence.target_epoch)?;
            let (response, payload) = self
                .call(
                    source,
                    &Request::HistoryBatch(step.record.plan.sequence),
                    &[],
                )
                .await?;
            let Response::HistoryBatch(fence, record) = response else {
                return Err(unavailable(format!(
                    "invalid {source:?} history batch reply"
                )));
            };
            let raw = RawWrite {
                protocol: record.plan.protocol,
                payload,
            };
            Some((fence, record, raw))
        } else {
            None
        };
        tokio::task::spawn_blocking(move || handle.apply(step, backfill))
            .await
            .map_err(|e| unavailable(format!("cluster history install task: {e}")))??;
        Ok(true)
    }

    async fn primary_history_head(
        self: &Arc<Self>,
        primary: Member,
    ) -> Result<(u64, ClusterStatus), Error> {
        let generation = self
            .history_authority_generation()
            .expect("C repair enabled");
        match self.call(primary, &Request::Head, &[]).await {
            Ok((Response::Head(status), _)) if status.member == primary => {
                Ok((generation, *status))
            }
            // Losing the connection mid-probe is not evidence against an
            // already certified head. The coordinator can stop immediately after an ACK.
            Err(CallError::Unreachable(error) | CallError::Transport(error)) => Err(error),
            response => {
                self.invalidate_history_authority(Some(generation)).await;
                Err(match response {
                    Err(error) => error.into(),
                    Ok(_) => unavailable(format!("invalid {primary:?} history head reply")),
                })
            }
        }
    }

    pub fn history_authority_generation(&self) -> Option<u64> {
        self.repair
            .as_ref()
            .map(|repair| repair.authority_generation.load(Ordering::Relaxed))
    }

    pub async fn confirm_history_head(
        self: &Arc<Self>,
        primary: ClusterStatus,
    ) -> Result<(), Error> {
        self.certify_history_head(primary, None).await?;
        self.repair
            .as_ref()
            .expect("C repair enabled")
            .wake
            .notify_one();
        Ok(())
    }

    async fn certify_history_head(
        self: &Arc<Self>,
        primary: ClusterStatus,
        probe_generation: Option<u64>,
    ) -> Result<(), Error> {
        let node = self.clone();
        self.disk(move |store| {
            let repair = node
                .repair
                .as_ref()
                .ok_or_else(|| unavailable("C history repair is disabled"))?;
            if probe_generation.is_some_and(|generation| {
                generation != repair.authority_generation.load(Ordering::Relaxed)
            }) {
                return Ok(());
            }
            match store.certify_history(&primary) {
                Ok(()) => {
                    repair.fence_confirmed.store(true, Ordering::Relaxed);
                    repair.authority_generation.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
                Err(error) => {
                    if probe_generation.is_some()
                        && !uncommitted_successor(&primary, &store.checked_status()?)
                    {
                        store.clear_history_certification();
                        repair.authority_generation.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(error)
                }
            }
        })
        .await
    }

    pub async fn invalidate_history_authority(self: &Arc<Self>, observed: Option<u64>) {
        if let Some(observed) = observed {
            let node = self.clone();
            let _ = self
                .disk(move |store| {
                    let repair = node.repair.as_ref().expect("C repair enabled");
                    if observed == repair.authority_generation.load(Ordering::Relaxed) {
                        store.clear_history_certification();
                        repair.authority_generation.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(())
                })
                .await;
        }
    }

    pub async fn history_batch(
        self: &Arc<Self>,
        sender: Member,
        sequence: u64,
        request_body: Bytes,
    ) -> Result<(Response, Bytes), Error> {
        if self.member() == Member::C || sender != Member::C || !request_body.is_empty() {
            return Err(Error::invalid(
                "history batches require an empty request from C to the coordinator",
            ));
        }
        let source = self
            .disk(move |store| store.history_source(sequence))
            .await?;
        let response = Response::HistoryBatch(source.fence.clone(), source.record.clone());
        let raw = tokio::task::spawn_blocking(move || source.read())
            .await
            .map_err(|e| unavailable(format!("cluster history archive task: {e}")))??;
        Ok((response, raw.payload))
    }

    pub async fn repair_status(self: &Arc<Self>) -> Result<String, Error> {
        let (mut journal, independent_head) = self
            .disk(|store| {
                let journal = store.checked_status()?;
                let independent_head = store.with_repaired_stores(|_| Head::from(&journal)).ok();
                Ok((journal, independent_head))
            })
            .await?;
        let history = journal
            .history_repair
            .take()
            .ok_or_else(|| unavailable("missing C history repair status"))?;
        let activity = self
            .repair
            .as_ref()
            .expect("C repair enabled")
            .activity
            .lock()
            .expect("repair activity lock");
        let started = history
            .started_unix_ms
            .into_iter()
            .chain(activity.started_at_unix_ms)
            .min();
        let completed = if history.planned_ab.batches == 0 {
            started
        } else {
            history.completed_unix_ms
        };
        let last_error = history.error.or_else(|| activity.last_error.clone());
        let state = if independent_head.is_some() {
            State::Ready
        } else if last_error.is_some() {
            State::Retrying
        } else if started.is_none() {
            State::WaitingForFence
        } else if history.installed_ab.batches < history.planned_ab.batches {
            State::Backfilling
        } else {
            State::CatchingUp
        };
        serde_json::to_string(&Status {
            journal,
            repair: Progress {
                state,
                started_at_unix_ms: started,
                completed_at_unix_ms: completed,
                elapsed_ms: started
                    .map(|start| completed.unwrap_or_else(now_ms).saturating_sub(start)),
                first_installed_at_unix_ms: history.first_installed_unix_ms,
                last_installed_at_unix_ms: history.last_installed_unix_ms,
                target_batches: history.planned_ab.batches,
                target_raw_bytes: history.planned_ab.raw_bytes,
                target_points: history.planned_ab.points,
                installed_batches: history.installed_ab.batches,
                installed_raw_bytes: history.installed_ab.raw_bytes,
                installed_points: history.installed_ab.points,
                through_sequence: history.through_sequence,
                complete: history.complete,
                last_error,
            },
            independent_head,
        })
        .map_err(|e| unavailable(format!("cluster repair status: {e}")))
    }
}

// A probe can see an in-flight successor to a previously certified cut. It
// cannot grant authority for that cut, but neither intent published a new head.
fn uncommitted_successor(primary: &ClusterStatus, local: &ClusterStatus) -> bool {
    let pending = [primary.pending.as_ref(), local.pending.as_ref()];
    Member::primary(local.epoch).ok() == Some(primary.member)
        && primary.layout == local.layout
        && matches!(primary.epoch, 2 | 3)
        && !primary.fencing
        && Head::from(primary) == Head::from(local)
        && pending.iter().any(Option::is_some)
        && pending.into_iter().flatten().all(|plan| {
            plan.epoch == local.epoch
                && Some(plan.sequence) == local.sequence.checked_add(1)
                && plan.previous == local.chain
        })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::cluster::config::Config;
    use hourwing::cluster_store::{ClusterConfig, ClusterStore};

    #[test]
    fn delayed_probes_cannot_erase_a_fenced_boots_attestation() {
        let root = tempfile::tempdir().unwrap();
        let config_file = root.path().join("config.json");
        std::fs::write(
            &config_file,
            serde_json::to_vec(&serde_json::json!({
                "cluster_id": "repair-attestation",
                "members": { "A": "127.0.0.1:19001", "B": "127.0.0.1:19002", "C": "127.0.0.1:19003" },
                "peer_keys": { "A": "01".repeat(32), "B": "02".repeat(32) }
            }))
            .unwrap(),
        )
        .unwrap();
        let config = Config::load(&config_file, Member::C).unwrap();
        let primary_config = ClusterConfig::for_topology(config.topology, Member::B);
        let primary_root = root.path().join("b");
        let witness_root = root.path().join("c");
        ClusterStore::initialize(&primary_root, primary_config).unwrap();
        ClusterStore::initialize(&witness_root, config.storage()).unwrap();
        let mut primary = ClusterStore::open(&primary_root, primary_config).unwrap();
        let mut witness = ClusterStore::open(&witness_root, config.storage()).unwrap();
        let stale = primary.checked_status().unwrap();
        let fence = primary.begin_fence().unwrap();
        let witnessed = witness.record_fence(&fence).unwrap();
        primary.finish_fence(&fence, &witnessed).unwrap();
        witness.enable_history_repair().unwrap();
        let node = Arc::new(Node::new(config, witness, Some(Repair::default())));

        crate::runtime(1).block_on(async {
            let delayed_probe = node.history_authority_generation().unwrap();
            assert!(node.read_view(|_| Ok(())).await.is_err());
            assert!(matches!(
                node.member_operation(
                    Member::B,
                    Request::ConfirmHistoryHead(Box::new(primary.checked_status().unwrap())),
                    Bytes::new(),
                )
                .await,
                Ok(Response::HistoryHeadConfirmed)
            ));
            node.certify_history_head(stale.clone(), Some(delayed_probe))
                .await
                .unwrap();
            node.invalidate_history_authority(Some(delayed_probe)).await;
            assert!(node.confirm_history_head(stale).await.is_err());
            assert!(node.read_view(|_| Ok(())).await.is_ok());
        });
    }
}
