//! The active coordinator serializes writes and verifies the witness's durable head.

use super::net::Session;
use super::routes::{HttpReply, HttpRequest};
use super::{unavailable, Node};
use bytes::Bytes;
use hourwing::cluster_store::{
    ClusterStatus, ClusterStore, CommitRecord, Fence, Member, MemberReceipt, RawWrite, WritePlan,
    MAX_RAW_BYTES,
};
use hourwing::WriteProtocol;
use hourwing_engine::Error;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(super) enum Protocol {
    V1,
    V2,
}

impl From<WriteProtocol> for Protocol {
    fn from(protocol: WriteProtocol) -> Self {
        match protocol {
            WriteProtocol::V1 => Self::V1,
            WriteProtocol::V2 => Self::V2,
        }
    }
}

impl Protocol {
    fn raw(self, payload: Bytes) -> RawWrite {
        let protocol = match self {
            Self::V1 => WriteProtocol::V1,
            Self::V2 => WriteProtocol::V2,
        };
        RawWrite { protocol, payload }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", content = "data", rename_all = "snake_case")]
pub(super) enum Request {
    Ping,
    Head,
    CheckCandidate(u64),
    Write(Protocol),
    Read(HttpRequest),
    Replicate(WritePlan, Protocol),
    Publish(CommitRecord),
    Witness(CommitRecord),
    ReconcileAb(Fence, CommitRecord),
    Lookup(u64),
    Fence(Fence),
    HistoryBatch(u64),
    ConfirmHistoryHead(Box<ClusterStatus>),
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "result", content = "data", rename_all = "snake_case")]
pub(super) enum Response {
    Pong,
    Head(Box<ClusterStatus>),
    Commit(CommitRecord),
    Certificate(Option<CommitRecord>),
    Receipt(MemberReceipt),
    Fence(Fence),
    HistoryBatch(Fence, CommitRecord),
    HistoryHeadConfirmed,
    Http(HttpReply),
    Error { invalid: bool, message: String },
}

#[derive(PartialEq, Eq, Serialize)]
pub(super) struct Head {
    epoch: u64,
    sequence: u64,
    chain: [u8; 32],
    fence: Option<Fence>,
}

impl From<&ClusterStatus> for Head {
    fn from(status: &ClusterStatus) -> Self {
        Self {
            epoch: status.epoch,
            sequence: status.sequence,
            chain: status.chain,
            fence: status.fence.clone(),
        }
    }
}

fn require_same_head(local: &ClusterStatus, peer: &ClusterStatus) -> Result<(), Error> {
    if peer.layout != local.layout || peer.fencing || Head::from(peer) != Head::from(local) {
        return Err(unavailable(format!(
            "{:?} and {:?} have different committed heads",
            local.member, peer.member
        )));
    }
    Ok(())
}

pub(super) enum CallError {
    Unreachable(Error),
    Transport(Error),
    Rejected(Error),
}

impl From<CallError> for Error {
    fn from(error: CallError) -> Self {
        match error {
            CallError::Unreachable(error)
            | CallError::Transport(error)
            | CallError::Rejected(error) => error,
        }
    }
}

impl Node {
    pub async fn call(
        &self,
        peer: Member,
        request: &Request,
        body: &[u8],
    ) -> Result<(Response, Bytes), CallError> {
        let connection = Session::connect(&self.config, peer).await.map_err(|e| {
            let error = unavailable(format!("member {peer:?}: {}", e.error));
            if e.unreachable {
                CallError::Unreachable(error)
            } else {
                CallError::Transport(error)
            }
        })?;
        let quick = matches!(
            request,
            Request::Ping
                | Request::Head
                | Request::Lookup(_)
                | Request::Fence(_)
                | Request::ReconcileAb(..)
                | Request::ConfirmHistoryHead(_)
        );
        // CheckCandidate includes C's own bounded round trip to the other
        // member, so it uses the normal multi-operation reply deadline.
        let max_response_body = match request {
            Request::Read(_) => crate::http::MAX_DECODED,
            Request::HistoryBatch(_) => MAX_RAW_BYTES,
            _ => 0,
        };
        let (reply, body) = connection
            .call(request, body, quick, max_response_body)
            .await
            .map_err(|e| CallError::Transport(unavailable(format!("member {peer:?}: {e}"))))?;
        match reply {
            Response::Error { invalid, message } => Err(CallError::Rejected(if invalid {
                Error::invalid(message)
            } else {
                unavailable(message)
            })),
            response => Ok((response, body)),
        }
    }

    pub(super) async fn exchange(
        &self,
        peer: Member,
        request: Request,
        body: &[u8],
    ) -> Result<Response, Error> {
        let (response, _) = self.call(peer, &request, body).await?;
        Ok(response)
    }

    pub(super) async fn ping(&self, peer: Member) -> Result<(), Error> {
        match self.exchange(peer, Request::Ping, &[]).await? {
            Response::Pong => Ok(()),
            _ => Err(unavailable("invalid member ping response")),
        }
    }

    pub(super) async fn peer_status(&self, peer: Member) -> Result<ClusterStatus, Error> {
        match self.exchange(peer, Request::Head, &[]).await? {
            Response::Head(status) if status.member == peer => Ok(*status),
            _ => Err(unavailable(format!("invalid head response from {peer:?}"))),
        }
    }

    pub(super) async fn local_status(self: &Arc<Self>) -> Result<ClusterStatus, Error> {
        self.disk(|store| store.checked_status()).await
    }

    pub(super) async fn coordinator(self: &Arc<Self>) -> Result<Member, Error> {
        // Forwarding only needs a route hint. The receiving coordinator checks
        // its own disk and C before it opens a view or acknowledges a write.
        let local = self.disk(|store| Ok(store.status())).await?;
        // A restarted B may still have an epoch-1 disk after C chose A.
        if self.member() == Member::B && local.epoch == 1 {
            let witness = self.peer_status(Member::C).await?;
            if witness.layout != local.layout {
                return Err(unavailable("C reported a different cluster layout"));
            }
            return Member::primary(witness.epoch);
        }
        Member::primary(local.epoch)
    }

    async fn verify_head(&self, local: &ClusterStatus) -> Result<ClusterStatus, Error> {
        let witness = self.peer_status(Member::C).await?;
        require_same_head(local, &witness)?;
        Ok(witness)
    }

    pub async fn read_view<R: Send + 'static>(
        self: &Arc<Self>,
        capture: impl FnOnce(&[crate::http::S; 2]) -> Result<R, Error> + Send + 'static,
    ) -> Result<R, Error> {
        let _admitted = self
            .read_checks
            .try_acquire()
            .map_err(|_| unavailable("too many concurrent cluster read admissions"))?;
        if self.repair.is_some() {
            return self
                .disk(move |store| store.with_repaired_stores(capture)?)
                .await;
        }
        // Keep the committed head stable across the witness check and pin.
        // The storage mutex is never held during RPC or evaluation.
        let _ordered = self.order.lock().await;
        let status = self.local_status().await?;
        if Member::primary(status.epoch)? != self.member()
            || status.fencing
            || status.pending.is_some()
        {
            return Err(unavailable(
                "the committed read view is temporarily unavailable",
            ));
        }
        let witness = self.peer_status(Member::C).await?;
        self.disk(move |store| store.with_stores_at(&witness, capture)?)
            .await
    }

    pub async fn submit(self: &Arc<Self>, raw: RawWrite) -> Result<CommitRecord, Error> {
        let primary = self.coordinator().await?;
        if self.member() != primary {
            let protocol = Protocol::from(raw.protocol);
            return match self
                .exchange(primary, Request::Write(protocol), &raw.payload)
                .await?
            {
                Response::Commit(commit) => Ok(commit),
                _ => Err(unavailable(format!("invalid write reply from {primary:?}"))),
            };
        }
        self.submit_local(raw).await
    }

    async fn submit_local(self: &Arc<Self>, raw: RawWrite) -> Result<CommitRecord, Error> {
        let permit = self
            .writes
            .clone()
            .try_acquire_owned()
            .map_err(|_| unavailable("too many queued cluster writes"))?;
        let node = self.clone();
        // Finish or leave durable recovery state even if the HTTP connection disappears.
        tokio::spawn(async move {
            let _permit = permit;
            let _ordered = node.order.lock().await;
            node.write_ordered(raw).await
        })
        .await
        .map_err(|e| unavailable(format!("cluster write task: {e}")))?
    }

    async fn write_ordered(self: &Arc<Self>, raw: RawWrite) -> Result<CommitRecord, Error> {
        let status = self.local_status().await?;
        if status.fencing || Member::primary(status.epoch)? != self.member() {
            return Err(unavailable("this member is not the active coordinator"));
        }
        let epoch = status.epoch;
        let for_retry = raw.clone();
        if let Some(cert) = self
            .disk(move |store| store.committed_retry(epoch, &for_retry))
            .await?
        {
            return self.acknowledge(cert).await;
        }
        if let Some((plan, pending)) = self.disk(|store| store.pending_write()).await? {
            let matches = raw == pending;
            let cert = self.finish_write(plan, pending).await?;
            if matches {
                return self.acknowledge(cert).await;
            }
        }

        let local = self.local_status().await?;
        self.verify_head(&local).await?;
        let staged = raw.clone();
        let plan = self
            .disk(move |store| store.begin_write(epoch, &staged))
            .await?;
        let cert = self.finish_write(plan, raw).await?;
        self.acknowledge(cert).await
    }

    async fn acknowledge(
        self: &Arc<Self>,
        certificate: CommitRecord,
    ) -> Result<CommitRecord, Error> {
        // A local journal alone cannot acknowledge any request, including retries.
        let local = self.local_status().await?;
        let witness = self.verify_head(&local).await?;
        if local.epoch == 1 {
            let replica = self.peer_status(Member::A).await?;
            require_same_head(&local, &replica)?;
        } else if witness.history_repair.is_some() {
            // The two data copies have published. Before returning 204, give
            // opted-in C authority for this exact cut in its current process.
            let confirmation = Request::ConfirmHistoryHead(Box::new(local));
            if !matches!(
                self.exchange(Member::C, confirmation, &[]).await?,
                Response::HistoryHeadConfirmed
            ) {
                return Err(unavailable("C did not confirm the committed head"));
            }
        }
        Ok(certificate)
    }

    pub(super) async fn lookup(&self, sequence: u64) -> Result<Option<CommitRecord>, Error> {
        match self
            .exchange(Member::C, Request::Lookup(sequence), &[])
            .await?
        {
            Response::Certificate(record) => Ok(record),
            _ => Err(unavailable("invalid commit lookup result from C")),
        }
    }

    async fn finish_write(
        self: &Arc<Self>,
        plan: WritePlan,
        raw: RawWrite,
    ) -> Result<CommitRecord, Error> {
        let peer = Member::replica(plan.epoch)?;
        if let Some(prepared) = self.disk(|store| Ok(store.prepared_commit())).await? {
            if prepared.plan != plan {
                return Err(unavailable(
                    "prepared certificate differs from pending write",
                ));
            }
            if let Some(witnessed) = self.lookup(plan.sequence).await? {
                return self
                    .disk(move |store| store.finish_commit(&prepared, &witnessed))
                    .await;
            }
        }

        let previous = plan.clone();
        let staged = raw.clone();
        let applied = self
            .disk(move |store| store.begin_write(previous.epoch, &staged))
            .await?;
        if applied != plan {
            return Err(unavailable("local durable plan differs from pending write"));
        }

        let response = self
            .exchange(
                peer,
                Request::Replicate(plan.clone(), raw.protocol.into()),
                &raw.payload,
            )
            .await?;
        let Response::Receipt(replica) = response else {
            return Err(unavailable("replica supplied no durable shard receipts"));
        };
        let record = self
            .disk(move |store| store.prepare_commit(&plan, &replica))
            .await?;

        if peer == Member::A {
            match self
                .exchange(peer, Request::Publish(record.clone()), &[])
                .await?
            {
                Response::Commit(published) if published == record => {}
                _ => return Err(unavailable("A did not publish the prepared commit")),
            }
        }
        let Response::Commit(witnessed) = self
            .exchange(Member::C, Request::Witness(record.clone()), &[])
            .await?
        else {
            return Err(unavailable("C did not persist the commit"));
        };
        self.disk(move |store| store.finish_commit(&record, &witnessed))
            .await
    }

    pub(super) async fn resume_pending(self: &Arc<Self>) -> Result<(), Error> {
        if let Some((plan, raw)) = self.disk(|store| store.pending_write()).await? {
            if plan.epoch == 1 && self.peer_status(Member::C).await?.epoch != 1 {
                return Ok(());
            }
            self.finish_write(plan, raw).await?;
        }
        Ok(())
    }

    pub async fn member_operation(
        self: &Arc<Self>,
        sender: Member,
        request: Request,
        body: Bytes,
    ) -> Result<Response, Error> {
        let here = self.member();
        if !body.is_empty() && !matches!(&request, Request::Write(_) | Request::Replicate(..)) {
            return Err(Error::invalid("unexpected private request body"));
        }
        match request {
            Request::Ping => {
                self.disk(|store| store.checked_status().map(|_| Response::Pong))
                    .await
            }
            Request::Head
                if matches!(
                    (here, sender),
                    (Member::C, Member::A | Member::B)
                        | (Member::A, Member::B | Member::C)
                        | (Member::B, Member::C)
                ) =>
            {
                self.local_status().await.map(Box::new).map(Response::Head)
            }
            Request::CheckCandidate(target)
                if here == Member::C
                    && matches!(target, 2 | 3)
                    && Member::primary(target)? == sender =>
            {
                self.check_candidate(target)
                    .await
                    .map(Box::new)
                    .map(Response::Head)
            }
            Request::Write(protocol) if here != Member::C && sender != here => self
                .submit_local(protocol.raw(body))
                .await
                .map(Response::Commit),
            Request::Replicate(plan, protocol)
                if Member::primary(plan.epoch)? == sender
                    && Member::replica(plan.epoch)? == here =>
            {
                self.disk(move |store| store.replicate(&plan, &protocol.raw(body)))
                    .await
                    .map(Response::Receipt)
            }
            Request::Publish(record)
                if record.plan.epoch == 1 && here == Member::A && sender == Member::B =>
            {
                self.disk(move |store| store.publish(&record))
                    .await
                    .map(Response::Commit)
            }
            Request::Witness(record)
                if here == Member::C && Member::primary(record.plan.epoch)? == sender =>
            {
                let record = self.disk(move |store| store.record_commit(&record)).await?;
                if let Some(repair) = &self.repair {
                    repair.wake.notify_one();
                }
                Ok(Response::Commit(record))
            }
            Request::ReconcileAb(fence, record) if here == Member::C && sender == Member::A => self
                .disk(move |store| reconcile_published_ab(store, &fence, &record))
                .await
                .map(Response::Commit),
            Request::Lookup(sequence) if here == Member::C && sender != Member::C => self
                .disk(move |store| store.committed_certificate(sequence))
                .await
                .map(Response::Certificate),
            Request::Fence(fence)
                if here == Member::C
                    && matches!(fence.target_epoch, 2 | 3)
                    && Member::primary(fence.target_epoch)? == sender =>
            {
                let fence = self
                    .disk(move |store| store.record_fence_to(fence.target_epoch, &fence))
                    .await?;
                if let Some(repair) = &self.repair {
                    repair.wake.notify_one();
                }
                Ok(Response::Fence(fence))
            }
            Request::ConfirmHistoryHead(primary)
                if here == Member::C
                    && matches!(primary.epoch, 2 | 3)
                    && primary.member == sender
                    && Member::primary(primary.epoch)? == sender =>
            {
                self.confirm_history_head(*primary).await?;
                Ok(Response::HistoryHeadConfirmed)
            }
            _ => Err(Error::invalid(
                "private operation is not allowed for these members",
            )),
        }
    }
}

fn reconcile_published_ab(
    store: &mut ClusterStore,
    fence: &Fence,
    record: &CommitRecord,
) -> Result<CommitRecord, Error> {
    if fence.target_epoch != 3
        || record.plan.epoch != 1
        || record.plan.layout != fence.layout
        || record.plan.sequence != fence.sequence
        || record.chain != fence.chain
    {
        return Err(Error::invalid(
            "published AB certificate does not match A's fence",
        ));
    }
    let witness = store.checked_status()?;
    if witness.epoch != 1 || witness.layout != fence.layout {
        return Err(unavailable("C is no longer at A's epoch-1 layout"));
    }
    // Storage validates the predecessor and both receipts against C's journal.
    store.record_commit(record)
}
