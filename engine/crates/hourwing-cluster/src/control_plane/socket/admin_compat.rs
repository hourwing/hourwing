// SPDX-License-Identifier: Apache-2.0
//! Mixed-version `NODE_ADMIN` (RPC 36) capability negotiation and gateway forwarding regressions
//! (`HOURWING-PLAN.md` §2.1 `v1.0`, `docs/compatibility.md`, `docs/configuration.md`).
//!
//! All tests drive the production [`GatewayControlPlane::node_admin`] and
//! [`GatewayControlPlane::try_leader_op`] paths over real loopback mTLS 1.3 (`PeerIdentity::Gateway`
//! <-> `PeerIdentity::Node(1..=3)`), `HWPEER\r\n` peer-protocol framing, and real JSON wire
//! codecs (`NodeAdminRequest` / `Result<serde_json::Value, ControlPlaneError>`), plus an
//! end-to-end check against a real single-node [`SocketControlPlane::receive_control`] leader.
//!
//! ### Simulated boundaries & non-coverage
//! - No historical pre-V2 binary is compiled or spawned in this offline unit suite. Legacy RPC 36
//!   admission rejection (`"unknown peer RPC method"`), legacy control-plane dispatch rejection
//!   (`"unknown control-plane RPC"`), legacy RPC 36 enum deserialization (`LegacyNodeAdmin`
//!   rejecting `"action":"probe_capabilities"`), undeclared/malformed capability replies, and
//!   `NotLeader` hints are simulated at the loopback mTLS wire and `PeerRpc::serve` interfaces.
//! - Real multi-node Raft leader re-election and live joint-consensus `[A, B] -> B` membership
//!   transitions across 3+ voters are NOT repeated here (full-node voter relocation A->B->A is
//!   covered separately by task 141; cross-binary rolling upgrades remain covered by
//!   `rolling-upgrade.py`).
//! - Existing `try_leader_op` semantics are preserved: when a target fails (including probe or
//!   mutation errors), `try_leader_op` visits each unvisited peer at most once in hint/fallback
//!   order and re-probes every switched target before ever forwarding `RelocateVoterV2`.

use super::*;
use crate::peer_tls::{self, PeerIdentity};
use crate::version::peer_protocol;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const TEST_CLOCK_NS: u64 = 10_000_000_000;
const SECOND_NS: u64 = 1_000_000_000;
const WIRE_PREFACE: &[u8; 8] = b"HWPEER\r\n";
const WIRE_KIND_REQUEST: u8 = 1;
const WIRE_KIND_REPLY: u8 = 2;
const WIRE_KIND_DATA: u8 = 3;
const WIRE_KIND_PING: u8 = 6;
const WIRE_KIND_PONG: u8 = 7;

/// Legacy RPC 36 request schema predating `ProbeCapabilities` and `RelocateVoterV2`.
#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum LegacyNodeAdmin {
    SetDrain { node_id: u64, draining: bool },
    RemoveNode { node_id: u64 },
    RelocateVoter { old_voter: u64, new_voter: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RelocateV2Args {
    old_voter: u64,
    new_voter: u64,
    expected_membership_log_id: Option<CpLogId>,
    expected_voters: BTreeSet<u64>,
}

impl RelocateV2Args {
    fn to_request(&self) -> NodeAdminRequest {
        NodeAdminRequest::RelocateVoterV2 {
            old_voter: self.old_voter,
            new_voter: self.new_voter,
            expected_membership_log_id: self.expected_membership_log_id,
            expected_voters: self.expected_voters.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ObservedAdminRequest {
    ProbeCapabilities,
    RelocateVoterV2(RelocateV2Args),
    SetDrain { node_id: u64, draining: bool },
    RemoveNode { node_id: u64 },
    LegacyRelocateVoter { old_voter: u64, new_voter: u64 },
    LegacyDecodeRejected { raw_action: Option<String> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedCall {
    sender: u64,
    method: u8,
    request: ObservedAdminRequest,
    outcome: String,
}

#[derive(Clone, Default)]
struct PeerAudit(Arc<Mutex<Vec<RecordedCall>>>);

impl PeerAudit {
    fn push(
        &self,
        sender: u64,
        method: u8,
        request: ObservedAdminRequest,
        outcome: impl Into<String>,
    ) {
        self.0.lock().push(RecordedCall {
            sender,
            method,
            request,
            outcome: outcome.into(),
        });
    }

    fn calls(&self) -> Vec<RecordedCall> {
        let recorded = self.0.lock().clone();
        for call in &recorded {
            assert_eq!(call.sender, peer_rpc::GATEWAY_SENDER_ID);
            assert_eq!(call.method, peer_rpc::NODE_ADMIN);
            assert!(!call.outcome.is_empty());
        }
        recorded
    }

    fn clear(&self) {
        self.0.lock().clear();
    }

    fn probe_count(&self) -> usize {
        self.calls()
            .iter()
            .filter(|call| {
                matches!(
                    call.request,
                    ObservedAdminRequest::ProbeCapabilities
                        | ObservedAdminRequest::LegacyDecodeRejected { .. }
                )
            })
            .count()
    }

    fn relocate_v2_calls(&self) -> Vec<RelocateV2Args> {
        self.calls()
            .into_iter()
            .filter_map(|call| match call.request {
                ObservedAdminRequest::RelocateVoterV2(args) => Some(args),
                _ => None,
            })
            .collect()
    }
}

fn expect_admin_err(
    res: Result<serde_json::Value, ControlPlaneError>,
    context: &str,
) -> ControlPlaneError {
    match res {
        Err(err) => err,
        Ok(val) => panic!("{context}: expected Err(_), got false success Ok({val})"),
    }
}

#[derive(Clone)]
enum PeerBehavior {
    /// Rejects RPC 36 at the transport / dispatcher layer (e.g. `"unknown peer RPC method"` or
    /// `"unknown control-plane RPC"`).
    RejectTransport(String),
    /// Decodes incoming RPC 36 frames strictly with [`LegacyNodeAdmin`], simulating an older
    /// server that understands RPC 36 drain/remove/legacy relocate but not V2 capability probes.
    LegacyRpc36Decoder,
    /// Answers `ProbeCapabilities` (and any other RPC 36 call) with a fixed inner control-plane
    /// reply; used to simulate `NotLeader` hints, missing/false/malformed capabilities, or errors.
    FixedReply(Result<serde_json::Value, ControlPlaneError>),
    /// Upgraded RPC 36 V2 leader: advertises `relocate_voter_v2: true` on `ProbeCapabilities` and
    /// replies to `RelocateVoterV2` (and optionally other admin requests) with `relocate_reply`.
    UpgradedV2 {
        relocate_reply: Result<serde_json::Value, ControlPlaneError>,
    },
}

struct MockPeer {
    addr: SocketAddr,
    audit: PeerAudit,
    behavior: Arc<Mutex<PeerBehavior>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockPeer {
    async fn spawn(node_id: u64, initial: PeerBehavior) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_rpc = PeerRpc::for_test(node_id, Arc::new(BTreeMap::from([(node_id, addr)])));
        let audit = PeerAudit::default();
        let behavior = Arc::new(Mutex::new(initial));
        let audit_clone = audit.clone();
        let behavior_clone = Arc::clone(&behavior);
        let task = tokio::spawn(server_rpc.serve(listener, move |from, method, body| {
            let audit = audit_clone.clone();
            let behavior = Arc::clone(&behavior_clone);
            async move {
                assert_eq!(from, peer_rpc::GATEWAY_SENDER_ID);
                assert_eq!(method, peer_rpc::NODE_ADMIN);
                let current = behavior.lock().clone();
                handle_mock_admin(from, method, &body, current, &audit)
            }
        }));
        Self {
            addr,
            audit,
            behavior,
            task,
        }
    }

    fn set_behavior(&self, next: PeerBehavior) {
        *self.behavior.lock() = next;
    }

    fn abort(self) {
        self.task.abort();
    }
}

fn observe_request(body: &[u8]) -> Result<ObservedAdminRequest, String> {
    let req: NodeAdminRequest = parse(body)?;
    Ok(match req {
        NodeAdminRequest::ProbeCapabilities => ObservedAdminRequest::ProbeCapabilities,
        NodeAdminRequest::RelocateVoterV2 {
            old_voter,
            new_voter,
            expected_membership_log_id,
            expected_voters,
        } => ObservedAdminRequest::RelocateVoterV2(RelocateV2Args {
            old_voter,
            new_voter,
            expected_membership_log_id,
            expected_voters,
        }),
        NodeAdminRequest::SetDrain { node_id, draining } => {
            ObservedAdminRequest::SetDrain { node_id, draining }
        }
        NodeAdminRequest::RemoveNode { node_id } => ObservedAdminRequest::RemoveNode { node_id },
        NodeAdminRequest::RelocateVoter {
            old_voter,
            new_voter,
        } => ObservedAdminRequest::LegacyRelocateVoter {
            old_voter,
            new_voter,
        },
    })
}

fn summarize_inner_reply(reply: &Result<serde_json::Value, ControlPlaneError>) -> String {
    match reply {
        Ok(val) => format!("ok:{val}"),
        Err(err) => format!("err:{err:?}"),
    }
}

fn upgraded_capabilities_json() -> serde_json::Value {
    serde_json::json!({
        "rpc": 36,
        "relocate_voter_v2": true,
        "precondition_required": true,
        "handoff_status_separated": true,
        "recoverable_member_ops": true,
    })
}

fn handle_mock_admin(
    from: u64,
    method: u8,
    body: &[u8],
    behavior: PeerBehavior,
    audit: &PeerAudit,
) -> Result<Vec<u8>, String> {
    match behavior {
        PeerBehavior::RejectTransport(err) => {
            let observed = observe_request(body).expect("valid NodeAdminRequest JSON");
            audit.push(from, method, observed, format!("transport_err:{err}"));
            Err(err)
        }
        PeerBehavior::LegacyRpc36Decoder => {
            let raw_action = serde_json::from_slice::<serde_json::Value>(body)
                .ok()
                .and_then(|v| v["action"].as_str().map(ToOwned::to_owned));
            match serde_json::from_slice::<LegacyNodeAdmin>(body) {
                Ok(LegacyNodeAdmin::SetDrain { node_id, draining }) => {
                    let reply: Result<serde_json::Value, ControlPlaneError> = Ok(
                        serde_json::json!({"node_id": node_id, "draining": draining, "legacy": true}),
                    );
                    audit.push(
                        from,
                        method,
                        ObservedAdminRequest::SetDrain { node_id, draining },
                        summarize_inner_reply(&reply),
                    );
                    peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string())
                }
                Ok(LegacyNodeAdmin::RemoveNode { node_id }) => {
                    let reply: Result<serde_json::Value, ControlPlaneError> = Ok(
                        serde_json::json!({"node_id": node_id, "removed": true, "legacy": true}),
                    );
                    audit.push(
                        from,
                        method,
                        ObservedAdminRequest::RemoveNode { node_id },
                        summarize_inner_reply(&reply),
                    );
                    peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string())
                }
                Ok(LegacyNodeAdmin::RelocateVoter {
                    old_voter,
                    new_voter,
                }) => {
                    let reply: Result<serde_json::Value, ControlPlaneError> = Ok(
                        serde_json::json!({"old_voter": old_voter, "new_voter": new_voter, "legacy": true}),
                    );
                    audit.push(
                        from,
                        method,
                        ObservedAdminRequest::LegacyRelocateVoter {
                            old_voter,
                            new_voter,
                        },
                        summarize_inner_reply(&reply),
                    );
                    peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string())
                }
                Err(err) => {
                    let msg = err.to_string();
                    audit.push(
                        from,
                        method,
                        ObservedAdminRequest::LegacyDecodeRejected { raw_action },
                        format!("legacy_decode_err:{msg}"),
                    );
                    Err(msg)
                }
            }
        }
        PeerBehavior::FixedReply(reply) => {
            let observed = observe_request(body).expect("valid NodeAdminRequest JSON");
            audit.push(from, method, observed, summarize_inner_reply(&reply));
            peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string())
        }
        PeerBehavior::UpgradedV2 { relocate_reply } => {
            let observed = observe_request(body).expect("valid NodeAdminRequest JSON");
            let reply = match &observed {
                ObservedAdminRequest::ProbeCapabilities => Ok(upgraded_capabilities_json()),
                ObservedAdminRequest::RelocateVoterV2(_) => relocate_reply,
                ObservedAdminRequest::SetDrain { node_id, draining } => Ok(serde_json::json!({
                    "node_id": node_id,
                    "draining": draining,
                    "catalog_version": 9,
                })),
                ObservedAdminRequest::RemoveNode { node_id } => Ok(serde_json::json!({
                    "node_id": node_id,
                    "removed": true,
                    "catalog_version": 10,
                })),
                ObservedAdminRequest::LegacyRelocateVoter { .. } => {
                    Err(ControlPlaneError::InvalidMutation(
                        "legacy relocate_voter without expected_membership_log_id and expected_voters precondition token is rejected; upgrade client to relocate-voter V2".into(),
                    ))
                }
                ObservedAdminRequest::LegacyDecodeRejected { .. } => {
                    unreachable!("observe_request never returns LegacyDecodeRejected")
                }
            };
            audit.push(from, method, observed, summarize_inner_reply(&reply));
            peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string())
        }
    }
}

fn log_id(term: u64, node_id: u64, index: u64) -> CpLogId {
    CpLogId::new(
        openraft::impls::leader_id_adv::LeaderId { term, node_id },
        index,
    )
}

fn sample_relocate_args() -> RelocateV2Args {
    RelocateV2Args {
        old_voter: 1,
        new_voter: 4,
        expected_membership_log_id: Some(log_id(7, 1, 42)),
        expected_voters: BTreeSet::from([1, 2, 3]),
    }
}

fn relocate_result_json(
    args: &RelocateV2Args,
    leader: u64,
    already_satisfied: bool,
    handoff_status: &str,
) -> serde_json::Value {
    let mut target_voters = args.expected_voters.clone();
    target_voters.remove(&args.old_voter);
    target_voters.insert(args.new_voter);
    let voters_vec: Vec<u64> = target_voters.into_iter().collect();
    serde_json::json!({
        "old_voter": args.old_voter,
        "new_voter": args.new_voter,
        "config_completed": true,
        "handoff_status": handoff_status,
        "already_satisfied": already_satisfied,
        "leader": leader,
        "membership_log_id": log_id(8, leader, 44),
        "applied_voter_configs": [voters_vec],
        "members": [2, 3, 4],
        "learners": [1],
    })
}

fn gateway_for_peers(peers: BTreeMap<u64, SocketAddr>) -> Arc<GatewayControlPlane> {
    let rpc = PeerRpc::for_test(peer_rpc::GATEWAY_SENDER_ID, Arc::new(peers));
    GatewayControlPlane::new(rpc, Arc::new(SimClock::new(TEST_CLOCK_NS)))
}

async fn run_node_admin(
    gateway: &Arc<GatewayControlPlane>,
    req: NodeAdminRequest,
) -> Result<serde_json::Value, ControlPlaneError> {
    let gw = Arc::clone(gateway);
    tokio::task::spawn_blocking(move || gw.node_admin(req))
        .await
        .unwrap()
}

fn sample_routing_state() -> RoutingState {
    let mut catalog = CpReplicatedCatalog::default();
    catalog
        .insert_tablet_spec(&SerTabletSpec {
            scope_group: 0,
            tablet_id: 1,
            slot_start: 0,
            slot_end_inclusive: SlotRange::ALL.end_inclusive,
            epoch: 1,
            primary: 1,
            secondary: Some(2),
        })
        .unwrap();
    for node in 1..=3 {
        catalog.storage_nodes.insert(node, true);
    }
    RoutingState {
        catalog,
        reconfiguring: false,
        healthy: (1..=3).map(|n| (NodeId(n), true)).collect(),
        watermarks: vec![((ScopeGroupId::SHARED, TabletId(1), NodeId(1)), 5)],
        leases: vec![((TabletId(1), Epoch(1), NodeId(1)), true)],
        valid_for_ns: 5 * SECOND_NS,
    }
}

/// Accepts one loopback mTLS connection as `node-<server_id>`, completes the `HWPEER\r\n`
/// handshake, and reads one complete `KIND_REQUEST` frame (ignoring `KIND_PING`).
async fn accept_wire_node_admin(
    listener: &TcpListener,
    server_id: u64,
) -> (
    tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    u32,
    u8,
    Vec<u8>,
) {
    let (socket, _) = listener.accept().await.unwrap();
    let acceptor = peer_tls::test_tls(PeerIdentity::Node(server_id)).acceptor();
    let mut tls = acceptor.accept(socket).await.unwrap();

    let mut hello = [0u8; 12];
    tls.read_exact(&mut hello).await.unwrap();
    assert_eq!(&hello[..8], WIRE_PREFACE);
    let offered = VersionRange {
        min: u16::from_be_bytes([hello[8], hello[9]]),
        max: u16::from_be_bytes([hello[10], hello[11]]),
    };
    let ours = peer_protocol();
    let picked = ours
        .newest_common(offered)
        .expect("peer protocol version ranges must overlap");
    let mut answer = [0u8; 6];
    answer[..2].copy_from_slice(&picked.to_be_bytes());
    answer[2..4].copy_from_slice(&ours.min.to_be_bytes());
    answer[4..6].copy_from_slice(&ours.max.to_be_bytes());
    tls.write_all(&answer).await.unwrap();
    tls.flush().await.unwrap();

    loop {
        let mut head = [0u8; 9];
        tls.read_exact(&mut head).await.unwrap();
        let stream = u32::from_be_bytes([head[0], head[1], head[2], head[3]]);
        let kind = head[4];
        let len = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) as usize;
        match kind {
            WIRE_KIND_PING => {
                assert_eq!(len, 0);
                let mut pong = [0u8; 9];
                pong[..4].copy_from_slice(&stream.to_be_bytes());
                pong[4] = WIRE_KIND_PONG;
                tls.write_all(&pong).await.unwrap();
                tls.flush().await.unwrap();
            }
            WIRE_KIND_REQUEST => {
                assert!(len >= 5, "short peer request frame: len={len}");
                let mut payload = vec![0u8; len];
                tls.read_exact(&mut payload).await.unwrap();
                let method = payload[0];
                let total =
                    u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]) as usize;
                let mut body = payload[5..].to_vec();
                while body.len() < total {
                    let mut next_head = [0u8; 9];
                    tls.read_exact(&mut next_head).await.unwrap();
                    let next_stream = u32::from_be_bytes([
                        next_head[0],
                        next_head[1],
                        next_head[2],
                        next_head[3],
                    ]);
                    let next_kind = next_head[4];
                    let next_len = u32::from_be_bytes([
                        next_head[5],
                        next_head[6],
                        next_head[7],
                        next_head[8],
                    ]) as usize;
                    if next_kind == WIRE_KIND_PING && next_len == 0 {
                        let mut pong = [0u8; 9];
                        pong[..4].copy_from_slice(&next_stream.to_be_bytes());
                        pong[4] = WIRE_KIND_PONG;
                        tls.write_all(&pong).await.unwrap();
                        tls.flush().await.unwrap();
                        continue;
                    }
                    assert_eq!(next_stream, stream);
                    assert_eq!(next_kind, WIRE_KIND_DATA);
                    let start = body.len();
                    body.resize(start + next_len, 0);
                    tls.read_exact(&mut body[start..]).await.unwrap();
                }
                assert_eq!(body.len(), total);
                return (tls, stream, method, body);
            }
            other => panic!("unexpected wire frame kind {other} before KIND_REQUEST"),
        }
    }
}

async fn write_reply_frame<S: AsyncWriteExt + Unpin>(
    tls: &mut S,
    stream: u32,
    declared_total: u32,
    chunk: &[u8],
) {
    let payload_len = (4 + chunk.len()) as u32;
    let mut frame = Vec::with_capacity(9 + 4 + chunk.len());
    frame.extend_from_slice(&stream.to_be_bytes());
    frame.push(WIRE_KIND_REPLY);
    frame.extend_from_slice(&payload_len.to_be_bytes());
    frame.extend_from_slice(&declared_total.to_be_bytes());
    frame.extend_from_slice(chunk);
    tls.write_all(&frame).await.unwrap();
    tls.flush().await.unwrap();
}

/// Watches an established wire stream until `done_rx` fires or the peer closes, returning `true`
/// if any unexpected follow-up `KIND_REQUEST` frame (such as `RelocateVoterV2`) arrives.
async fn observe_any_followup_request<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    tls: &mut S,
    mut done_rx: tokio::sync::oneshot::Receiver<()>,
) -> bool {
    loop {
        let mut head = [0u8; 9];
        tokio::select! {
            _ = &mut done_rx => return false,
            res = tls.read_exact(&mut head) => match res {
                Ok(_) => {
                    let stream = u32::from_be_bytes([head[0], head[1], head[2], head[3]]);
                    let kind = head[4];
                    let len = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) as usize;
                    if kind == WIRE_KIND_PING && len == 0 {
                        let mut pong = [0u8; 9];
                        pong[..4].copy_from_slice(&stream.to_be_bytes());
                        pong[4] = WIRE_KIND_PONG;
                        let _ = tls.write_all(&pong).await;
                        let _ = tls.flush().await;
                        continue;
                    }
                    if kind == WIRE_KIND_REQUEST {
                        return true;
                    }
                    let mut discard = vec![0u8; len];
                    if tls.read_exact(&mut discard).await.is_err() {
                        return false;
                    }
                }
                Err(_) => return false,
            }
        }
    }
}

/// Every legacy, undeclared-capability, corrupted-probe, and unreachable target MUST fail closed
/// on `GatewayControlPlane::node_admin(RelocateVoterV2)` without false success and MUST NEVER
/// receive a `RelocateVoterV2` request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_method_undeclared_capabilities_and_unreachable_stop_relocate_v2_without_false_success(
) {
    let args = sample_relocate_args();

    // 1. Raw mTLS loopback wire peer: pre-RPC-36 admission gate ("unknown peer RPC method"),
    // malformed JSON probe reply, and abrupt EOF after probe.
    #[derive(Clone, Copy)]
    enum WireCase {
        UnknownMethod,
        MalformedJson,
        ImmediateEof,
    }
    for (label, case) in [
        ("unknown peer RPC method on wire", WireCase::UnknownMethod),
        ("malformed JSON reply on wire", WireCase::MalformedJson),
        ("immediate EOF on wire", WireCase::ImmediateEof),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();

        let wire_server = tokio::spawn(async move {
            let (mut tls, stream, method, body) = accept_wire_node_admin(&listener, 1).await;
            assert_eq!(method, peer_rpc::NODE_ADMIN);
            assert_eq!(
                observe_request(&body).unwrap(),
                ObservedAdminRequest::ProbeCapabilities
            );
            match case {
                WireCase::UnknownMethod => {
                    let reply =
                        peer_rpc::reply::<()>(Err("unknown peer RPC method".into())).unwrap();
                    write_reply_frame(&mut tls, stream, reply.len() as u32, &reply).await;
                    observe_any_followup_request(&mut tls, done_rx).await
                }
                WireCase::MalformedJson => {
                    let bad = b"{not-valid-json";
                    write_reply_frame(&mut tls, stream, bad.len() as u32, bad).await;
                    observe_any_followup_request(&mut tls, done_rx).await
                }
                WireCase::ImmediateEof => {
                    let _ = tls.shutdown().await;
                    false
                }
            }
        });

        let gateway = gateway_for_peers(BTreeMap::from([(1u64, addr)]));
        let err = expect_admin_err(run_node_admin(&gateway, args.to_request()).await, label);
        let _ = done_tx.send(());
        let followup_seen = wire_server.await.unwrap();
        assert!(
            !followup_seen,
            "{label}: gateway must not send RelocateVoterV2 after probe failure"
        );
        match (case, err) {
            (WireCase::UnknownMethod, ControlPlaneError::QuorumUnavailable(msg)) => {
                assert!(
                    msg.contains("unknown peer RPC method"),
                    "expected legacy method error, got {msg:?}"
                );
            }
            (_, ControlPlaneError::QuorumUnavailable(_)) => {}
            (_, other) => panic!("{label}: expected QuorumUnavailable, got {other:?}"),
        }
        assert_eq!(*gateway.cached_leader.lock(), None);
    }

    // 2. PeerRpc::serve legacy transport/dispatcher rejections & legacy RPC 36 JSON decoder.
    for (label, behavior, expected_substr, expected_outcome_prefix) in [
        (
            "unknown peer RPC method via PeerRpc",
            PeerBehavior::RejectTransport("unknown peer RPC method".into()),
            "unknown peer RPC method",
            "transport_err:",
        ),
        (
            "unknown control-plane RPC via PeerRpc",
            PeerBehavior::RejectTransport("unknown control-plane RPC".into()),
            "unknown control-plane RPC",
            "transport_err:",
        ),
        (
            "legacy RPC 36 decoder rejecting probe_capabilities",
            PeerBehavior::LegacyRpc36Decoder,
            "probe_capabilities",
            "legacy_decode_err:",
        ),
    ] {
        let peer = MockPeer::spawn(1, behavior).await;
        let gateway = gateway_for_peers(BTreeMap::from([(1u64, peer.addr)]));
        let err = expect_admin_err(run_node_admin(&gateway, args.to_request()).await, label);
        assert!(
            matches!(err, ControlPlaneError::QuorumUnavailable(ref msg) if msg.contains(expected_substr)),
            "{label}: expected QuorumUnavailable containing {expected_substr:?}, got {err:?}"
        );
        let calls = peer.audit.calls();
        assert_eq!(calls.len(), 1, "{label}: expected 1 recorded call");
        assert!(
            calls[0].outcome.starts_with(expected_outcome_prefix),
            "{label}: unexpected recorded outcome {:?}",
            calls[0].outcome
        );
        assert_eq!(peer.audit.probe_count(), 1, "{label}: expected 1 probe");
        assert!(
            peer.audit.relocate_v2_calls().is_empty(),
            "{label}: RelocateVoterV2 must never be sent to legacy peer: {calls:?}"
        );
        peer.abort();
    }

    // 3. Undeclared / false / non-bool capability payloads must reject and never send RelocateVoterV2.
    let bad_caps = [
        (
            "explicit false",
            serde_json::json!({"rpc": 36, "relocate_voter_v2": false}),
        ),
        ("missing field", serde_json::json!({"rpc": 36})),
        (
            "string true",
            serde_json::json!({"rpc": 36, "relocate_voter_v2": "true"}),
        ),
        (
            "integer 1",
            serde_json::json!({"rpc": 36, "relocate_voter_v2": 1}),
        ),
        (
            "null field",
            serde_json::json!({"rpc": 36, "relocate_voter_v2": null}),
        ),
        ("empty object", serde_json::json!({})),
        ("top-level null", serde_json::Value::Null),
    ];
    for (label, caps_json) in bad_caps {
        let peer = MockPeer::spawn(1, PeerBehavior::FixedReply(Ok(caps_json))).await;
        let gateway = gateway_for_peers(BTreeMap::from([(1u64, peer.addr)]));
        let err = expect_admin_err(run_node_admin(&gateway, args.to_request()).await, label);
        assert!(
            matches!(err, ControlPlaneError::InvalidMutation(ref msg) if msg.contains("does not advertise RPC 36 RelocateVoterV2 support")),
            "undeclared capability ({label}): unexpected error {err:?}"
        );
        assert_eq!(peer.audit.probe_count(), 1);
        assert!(
            peer.audit.relocate_v2_calls().is_empty(),
            "undeclared capability ({label}) must never receive RelocateVoterV2"
        );
        peer.abort();
    }

    // 4. Inner ControlPlaneError returned on ProbeCapabilities stops before RelocateVoterV2.
    for probe_err in [
        ControlPlaneError::InvalidMutation("probe refused".into()),
        ControlPlaneError::QuorumUnavailable("leader check-quorum lost".into()),
        ControlPlaneError::NotLeader { leader_hint: None },
    ] {
        let peer = MockPeer::spawn(1, PeerBehavior::FixedReply(Err(probe_err.clone()))).await;
        let gateway = gateway_for_peers(BTreeMap::from([(1u64, peer.addr)]));
        let err = expect_admin_err(
            run_node_admin(&gateway, args.to_request()).await,
            "probe ControlPlaneError must fail closed",
        );
        assert_eq!(err, probe_err);
        assert_eq!(peer.audit.probe_count(), 1);
        assert!(peer.audit.relocate_v2_calls().is_empty());
        peer.abort();
    }

    // 5. Unreachable closed loopback port & empty storage peer directory never report false success.
    {
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);
        let gateway = gateway_for_peers(BTreeMap::from([(1u64, closed_addr)]));
        let err = expect_admin_err(
            run_node_admin(&gateway, args.to_request()).await,
            "unreachable closed port must fail closed",
        );
        assert!(
            matches!(err, ControlPlaneError::QuorumUnavailable(_)),
            "expected QuorumUnavailable for closed port, got {err:?}"
        );
    }
    {
        let gateway = gateway_for_peers(BTreeMap::new());
        let err = expect_admin_err(
            run_node_admin(&gateway, args.to_request()).await,
            "empty peer directory must fail closed",
        );
        assert!(
            matches!(err, ControlPlaneError::QuorumUnavailable(ref msg) if msg.contains("no storage peers configured")),
            "expected no storage peers error, got {err:?}"
        );
    }
}

/// Across leader failover (`NotLeader` on probe, mid-flight `NotLeader` after probe, or
/// unreachable/legacy peers), `GatewayControlPlane::node_admin` MUST re-probe every switched
/// target before sending `RelocateVoterV2`, MUST stop forwarding to any legacy/undeclared target,
/// and MUST preserve the original `(old_voter, new_voter, expected_membership_log_id,
/// expected_voters)` verbatim on whichever capable leader handles the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leader_failover_reprobes_every_switched_target_blocks_legacy_and_preserves_precondition() {
    let args = sample_relocate_args();

    // Scenario A: Follower 1 hints legacy node 2 on ProbeCapabilities; fallback node 3 lacks V2.
    // Every visited peer is probed; NONE ever receives RelocateVoterV2.
    {
        let p1 = MockPeer::spawn(
            1,
            PeerBehavior::FixedReply(Err(ControlPlaneError::NotLeader {
                leader_hint: Some(NodeId(2)),
            })),
        )
        .await;
        let p2 = MockPeer::spawn(2, PeerBehavior::LegacyRpc36Decoder).await;
        let p3 = MockPeer::spawn(
            3,
            PeerBehavior::FixedReply(Ok(serde_json::json!({
                "rpc": 36,
                "relocate_voter_v2": false,
            }))),
        )
        .await;

        let gateway = gateway_for_peers(BTreeMap::from([
            (1u64, p1.addr),
            (2, p2.addr),
            (3, p3.addr),
        ]));
        let err = expect_admin_err(
            run_node_admin(&gateway, args.to_request()).await,
            "all ineligible failover targets must fail closed",
        );
        assert!(
            matches!(err, ControlPlaneError::InvalidMutation(ref msg) if msg.contains("does not advertise RPC 36 RelocateVoterV2 support")),
            "expected final InvalidMutation from fallback peer 3, got {err:?}"
        );
        assert_eq!(*gateway.cached_leader.lock(), None);
        assert_eq!(p1.audit.probe_count(), 1);
        assert_eq!(p2.audit.probe_count(), 1);
        assert_eq!(p3.audit.probe_count(), 1);
        assert!(p1.audit.relocate_v2_calls().is_empty());
        assert!(p2.audit.relocate_v2_calls().is_empty());
        assert!(p3.audit.relocate_v2_calls().is_empty());

        let p2_calls = p2.audit.calls();
        assert_eq!(p2_calls.len(), 1);
        assert_eq!(
            p2_calls[0].request,
            ObservedAdminRequest::LegacyDecodeRejected {
                raw_action: Some("probe_capabilities".into()),
            }
        );
        assert!(p2_calls[0].outcome.starts_with("legacy_decode_err:"));

        p1.abort();
        p2.abort();
        p3.abort();
    }

    // Scenario B: Mid-flight leadership change AFTER ProbeCapabilities succeeded on node 1.
    // Node 1 receives RelocateVoterV2 and replies NotLeader(hint=2), where node 2 is legacy.
    // Gateway MUST re-probe node 2 and MUST NOT forward RelocateVoterV2 to node 2 or node 3.
    {
        let p1 = MockPeer::spawn(
            1,
            PeerBehavior::UpgradedV2 {
                relocate_reply: Err(ControlPlaneError::NotLeader {
                    leader_hint: Some(NodeId(2)),
                }),
            },
        )
        .await;
        let p2 = MockPeer::spawn(
            2,
            PeerBehavior::RejectTransport("unknown peer RPC method".into()),
        )
        .await;
        let p3 = MockPeer::spawn(
            3,
            PeerBehavior::FixedReply(Err(ControlPlaneError::NotLeader {
                leader_hint: Some(NodeId(2)),
            })),
        )
        .await;

        let gateway = gateway_for_peers(BTreeMap::from([
            (1u64, p1.addr),
            (2, p2.addr),
            (3, p3.addr),
        ]));
        let err = expect_admin_err(
            run_node_admin(&gateway, args.to_request()).await,
            "switch from upgraded node 1 to legacy leader node 2 must fail closed",
        );
        assert_eq!(
            err,
            ControlPlaneError::NotLeader {
                leader_hint: Some(NodeId(2)),
            }
        );
        assert_eq!(*gateway.cached_leader.lock(), None);
        assert_eq!(p1.audit.probe_count(), 1);
        assert_eq!(p1.audit.relocate_v2_calls(), vec![args.clone()]);
        assert_eq!(p2.audit.probe_count(), 1);
        assert!(
            p2.audit.relocate_v2_calls().is_empty(),
            "hinted legacy leader 2 must NEVER receive RelocateVoterV2"
        );
        assert_eq!(p3.audit.probe_count(), 1);
        assert!(
            p3.audit.relocate_v2_calls().is_empty(),
            "fallback follower 3 must NEVER receive RelocateVoterV2"
        );

        p1.abort();
        p2.abort();
        p3.abort();
    }

    // Scenario C: Mid-flight leadership change from node 1 to upgraded node 3 (skipping legacy
    // node 2 via leader_hint). Node 3 MUST still be re-probed before receiving RelocateVoterV2
    // with the exact original expected_membership_log_id and expected_voters.
    {
        let expected_ok = relocate_result_json(&args, 3, false, "completed");
        let p1 = MockPeer::spawn(
            1,
            PeerBehavior::UpgradedV2 {
                relocate_reply: Err(ControlPlaneError::NotLeader {
                    leader_hint: Some(NodeId(3)),
                }),
            },
        )
        .await;
        let p2 = MockPeer::spawn(
            2,
            PeerBehavior::RejectTransport("unknown peer RPC method".into()),
        )
        .await;
        let p3 = MockPeer::spawn(
            3,
            PeerBehavior::UpgradedV2 {
                relocate_reply: Ok(expected_ok.clone()),
            },
        )
        .await;

        let gateway = gateway_for_peers(BTreeMap::from([
            (1u64, p1.addr),
            (2, p2.addr),
            (3, p3.addr),
        ]));
        let reply = run_node_admin(&gateway, args.to_request())
            .await
            .expect("capable hinted leader 3 must complete RelocateVoterV2");
        assert_eq!(reply, expected_ok);
        assert_eq!(*gateway.cached_leader.lock(), Some(3));
        assert_eq!(p1.audit.probe_count(), 1);
        assert_eq!(p1.audit.relocate_v2_calls(), vec![args.clone()]);
        assert!(
            p2.audit.calls().is_empty(),
            "legacy node 2 should remain untouched when hint jumps straight to capable node 3"
        );
        let p3_calls = p3.audit.calls();
        assert_eq!(p3_calls.len(), 2);
        assert_eq!(p3_calls[0].request, ObservedAdminRequest::ProbeCapabilities);
        assert!(p3_calls[0].outcome.starts_with("ok:"));
        assert_eq!(
            p3_calls[1].request,
            ObservedAdminRequest::RelocateVoterV2(args.clone())
        );
        assert!(p3_calls[1].outcome.starts_with("ok:"));

        p1.abort();
        p2.abort();
        p3.abort();
    }

    // Scenario D: Node 1 unreachable (closed port), node 2 undeclared capability, node 3 capable.
    // Gateway skips unreachable 1, probes & stops before relocating on 2, then probes & completes
    // on 3 with the original precondition intact.
    {
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);
        let expected_ok = relocate_result_json(&args, 3, false, "completed");
        let p2 = MockPeer::spawn(
            2,
            PeerBehavior::FixedReply(Ok(
                serde_json::json!({"rpc": 36, "relocate_voter_v2": false}),
            )),
        )
        .await;
        let p3 = MockPeer::spawn(
            3,
            PeerBehavior::UpgradedV2 {
                relocate_reply: Ok(expected_ok.clone()),
            },
        )
        .await;

        let gateway = gateway_for_peers(BTreeMap::from([
            (1u64, closed_addr),
            (2, p2.addr),
            (3, p3.addr),
        ]));
        let reply = run_node_admin(&gateway, args.to_request())
            .await
            .expect("capable fallback leader 3 must succeed after unreachable 1 and legacy 2");
        assert_eq!(reply, expected_ok);
        assert_eq!(*gateway.cached_leader.lock(), Some(3));
        assert_eq!(p2.audit.probe_count(), 1);
        assert!(p2.audit.relocate_v2_calls().is_empty());
        let p3_calls = p3.audit.calls();
        assert_eq!(p3_calls.len(), 2);
        assert_eq!(p3_calls[0].request, ObservedAdminRequest::ProbeCapabilities);
        assert_eq!(
            p3_calls[1].request,
            ObservedAdminRequest::RelocateVoterV2(args)
        );

        p2.abort();
        p3.abort();
    }
}

/// Across consecutive `GatewayControlPlane::node_admin` calls on the same gateway instance,
/// switching from a cached upgraded leader to an old leader — OR a cached leader losing V2
/// capability on restart/downgrade — MUST always re-probe and never reuse stale capability.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_leader_transition_and_downgrade_always_reprobe_before_relocate_v2() {
    let args = sample_relocate_args();
    let ok_on_1 = relocate_result_json(&args, 1, false, "completed");
    let ok_on_2 = relocate_result_json(&args, 2, false, "completed");

    let p1 = MockPeer::spawn(
        1,
        PeerBehavior::UpgradedV2 {
            relocate_reply: Ok(ok_on_1.clone()),
        },
    )
    .await;
    let p2 = MockPeer::spawn(
        2,
        PeerBehavior::FixedReply(Err(ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(1)),
        })),
    )
    .await;
    let p3 = MockPeer::spawn(
        3,
        PeerBehavior::FixedReply(Err(ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(1)),
        })),
    )
    .await;

    let gateway = gateway_for_peers(BTreeMap::from([
        (1u64, p1.addr),
        (2, p2.addr),
        (3, p3.addr),
    ]));

    // Call 1: Succeeds on upgraded leader 1 and populates cached_leader = Some(1).
    let res1 = run_node_admin(&gateway, args.to_request())
        .await
        .expect("call 1 on upgraded leader 1 must succeed");
    assert_eq!(res1, ok_on_1);
    assert_eq!(*gateway.cached_leader.lock(), Some(1));
    assert_eq!(p1.audit.probe_count(), 1);
    assert_eq!(p1.audit.relocate_v2_calls(), vec![args.clone()]);
    p1.audit.clear();
    p2.audit.clear();
    p3.audit.clear();

    // Call 2: Leadership moves from cached leader 1 to old node 2 (missing relocate_voter_v2).
    p1.set_behavior(PeerBehavior::FixedReply(Err(
        ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(2)),
        },
    )));
    p2.set_behavior(PeerBehavior::FixedReply(Ok(serde_json::json!({"rpc": 36}))));
    p3.set_behavior(PeerBehavior::FixedReply(Err(
        ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(2)),
        },
    )));

    let err2 = expect_admin_err(
        run_node_admin(&gateway, args.to_request()).await,
        "switch to old leader 2 must fail closed without sending RelocateVoterV2",
    );
    assert_eq!(
        err2,
        ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(2)),
        }
    );
    assert_eq!(*gateway.cached_leader.lock(), None);
    assert_eq!(p1.audit.probe_count(), 1);
    assert_eq!(p2.audit.probe_count(), 1);
    assert_eq!(p3.audit.probe_count(), 1);
    assert!(p1.audit.relocate_v2_calls().is_empty());
    assert!(p2.audit.relocate_v2_calls().is_empty());
    assert!(p3.audit.relocate_v2_calls().is_empty());
    p1.audit.clear();
    p2.audit.clear();
    p3.audit.clear();

    // Call 3: Node 2 is upgraded and now advertises relocate_voter_v2: true.
    p2.set_behavior(PeerBehavior::UpgradedV2 {
        relocate_reply: Ok(ok_on_2.clone()),
    });
    let res3 = run_node_admin(&gateway, args.to_request())
        .await
        .expect("upgraded leader 2 must succeed after fresh capability probe");
    assert_eq!(res3, ok_on_2);
    assert_eq!(*gateway.cached_leader.lock(), Some(2));
    assert_eq!(p1.audit.probe_count(), 1);
    assert!(p1.audit.relocate_v2_calls().is_empty());
    let p2_calls = p2.audit.calls();
    assert_eq!(p2_calls.len(), 2);
    assert_eq!(p2_calls[0].request, ObservedAdminRequest::ProbeCapabilities);
    assert_eq!(
        p2_calls[1].request,
        ObservedAdminRequest::RelocateVoterV2(args.clone())
    );
    assert!(p3.audit.calls().is_empty());
    p1.audit.clear();
    p2.audit.clear();
    p3.audit.clear();

    // Call 4: Cached leader 2 itself downgrades to a legacy RPC 36 decoder while still cached.
    p2.set_behavior(PeerBehavior::LegacyRpc36Decoder);
    let err4 = expect_admin_err(
        run_node_admin(&gateway, args.to_request()).await,
        "downgraded cached leader 2 must be re-probed and fail closed",
    );
    assert_eq!(
        err4,
        ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(2)),
        }
    );
    assert_eq!(*gateway.cached_leader.lock(), None);
    assert_eq!(p2.audit.probe_count(), 1);
    assert!(p2.audit.relocate_v2_calls().is_empty());
    assert!(p1.audit.relocate_v2_calls().is_empty());
    assert!(p3.audit.relocate_v2_calls().is_empty());

    p1.abort();
    p2.abort();
    p3.abort();
}

/// Distinguishes fresh completion, normal idempotent `already_satisfied`, incomplete leadership
/// handoff (`handoff_status = "pending"`), retryable in-progress errors (`QuorumUnavailable`),
/// and stale precondition conflicts (`InvalidMutation`), while reflecting `try_leader_op`'s actual
/// multi-peer failover without making false single-attempt claims.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn separates_completed_idempotent_pending_handoff_and_error_outcomes() {
    let args = sample_relocate_args();

    // 1. Two-peer setup where follower 1 hints leader 2, so leader 2 is always the final peer
    // evaluated and its exact Ok / Err payload is returned verbatim by node_admin.
    let p1 = MockPeer::spawn(
        1,
        PeerBehavior::FixedReply(Err(ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(2)),
        })),
    )
    .await;
    let p2 = MockPeer::spawn(
        2,
        PeerBehavior::UpgradedV2 {
            relocate_reply: Ok(relocate_result_json(&args, 2, false, "completed")),
        },
    )
    .await;
    let gateway = gateway_for_peers(BTreeMap::from([(1u64, p1.addr), (2, p2.addr)]));

    // 1a. Normal fresh completion.
    let fresh = run_node_admin(&gateway, args.to_request())
        .await
        .expect("fresh completion must succeed");
    assert_eq!(fresh["config_completed"], serde_json::json!(true));
    assert_eq!(fresh["already_satisfied"], serde_json::json!(false));
    assert_eq!(fresh["handoff_status"], serde_json::json!("completed"));
    assert_eq!(p2.audit.relocate_v2_calls(), vec![args.clone()]);
    p1.audit.clear();
    p2.audit.clear();

    // 1b. Normal idempotent retry (AlreadySatisfied, handoff complete).
    p2.set_behavior(PeerBehavior::UpgradedV2 {
        relocate_reply: Ok(relocate_result_json(&args, 2, true, "completed")),
    });
    let idempotent = run_node_admin(&gateway, args.to_request())
        .await
        .expect("idempotent retry must succeed");
    assert_eq!(idempotent["config_completed"], serde_json::json!(true));
    assert_eq!(idempotent["already_satisfied"], serde_json::json!(true));
    assert_eq!(idempotent["handoff_status"], serde_json::json!("completed"));
    assert_eq!(p2.audit.relocate_v2_calls(), vec![args.clone()]);
    p1.audit.clear();
    p2.audit.clear();

    // 1c. Incomplete leadership handoff on fresh config completion (handoff_status = "pending").
    p2.set_behavior(PeerBehavior::UpgradedV2 {
        relocate_reply: Ok(relocate_result_json(&args, 1, false, "pending")),
    });
    let pending_fresh = run_node_admin(&gateway, args.to_request())
        .await
        .expect("config-completed / handoff-pending reply must preserve pending status");
    assert_eq!(pending_fresh["config_completed"], serde_json::json!(true));
    assert_eq!(pending_fresh["already_satisfied"], serde_json::json!(false));
    assert_eq!(
        pending_fresh["handoff_status"],
        serde_json::json!("pending")
    );
    assert_ne!(
        pending_fresh["handoff_status"],
        serde_json::json!("completed")
    );
    p1.audit.clear();
    p2.audit.clear();

    // 1d. Idempotent retry while handoff is still pending.
    p2.set_behavior(PeerBehavior::UpgradedV2 {
        relocate_reply: Ok(relocate_result_json(&args, 1, true, "pending")),
    });
    let pending_idem = run_node_admin(&gateway, args.to_request())
        .await
        .expect("idempotent retry with pending handoff must keep both fields distinct");
    assert_eq!(pending_idem["config_completed"], serde_json::json!(true));
    assert_eq!(pending_idem["already_satisfied"], serde_json::json!(true));
    assert_eq!(pending_idem["handoff_status"], serde_json::json!("pending"));
    p1.audit.clear();
    p2.audit.clear();

    // 1e. Incomplete / retryable joint-consensus busy error (must NOT look like Ok or idempotent).
    *gateway.cached_leader.lock() = Some(1);
    let busy_err = ControlPlaneError::QuorumUnavailable(
        "another voter relocation (2 -> 5) is currently in joint consensus; retry after it finishes"
            .into(),
    );
    p2.set_behavior(PeerBehavior::UpgradedV2 {
        relocate_reply: Err(busy_err.clone()),
    });
    let err_busy = expect_admin_err(
        run_node_admin(&gateway, args.to_request()).await,
        "joint-consensus busy must return Err",
    );
    assert_eq!(err_busy, busy_err);
    assert_eq!(p1.audit.probe_count(), 1);
    assert!(p1.audit.relocate_v2_calls().is_empty());
    assert_eq!(p2.audit.probe_count(), 1);
    assert_eq!(p2.audit.relocate_v2_calls(), vec![args.clone()]);
    p1.audit.clear();
    p2.audit.clear();

    // 1f. Stale precondition conflict (must return Err(InvalidMutation), never Ok).
    *gateway.cached_leader.lock() = Some(1);
    let conflict_err = ControlPlaneError::InvalidMutation(
        "stale voter relocation precondition: expected voters {1, 2, 3}".into(),
    );
    p2.set_behavior(PeerBehavior::UpgradedV2 {
        relocate_reply: Err(conflict_err.clone()),
    });
    let err_conflict = expect_admin_err(
        run_node_admin(&gateway, args.to_request()).await,
        "stale precondition conflict must return Err",
    );
    assert_eq!(err_conflict, conflict_err);
    assert_eq!(p2.audit.relocate_v2_calls(), vec![args.clone()]);

    p1.abort();
    p2.abort();

    // 2. Multi-peer failover check when the upgraded leader returns InvalidMutation while other
    // unvisited peers exist: try_leader_op still probes remaining peers (never claiming only a
    // single peer is tried), never sends RelocateVoterV2 to followers or legacy peers, and never
    // turns any failure into false success.
    {
        let leader = MockPeer::spawn(
            1,
            PeerBehavior::UpgradedV2 {
                relocate_reply: Err(ControlPlaneError::InvalidMutation(
                    "stale voter relocation precondition: applied membership moved".into(),
                )),
            },
        )
        .await;
        let follower = MockPeer::spawn(
            2,
            PeerBehavior::FixedReply(Err(ControlPlaneError::NotLeader {
                leader_hint: Some(NodeId(1)),
            })),
        )
        .await;
        let legacy = MockPeer::spawn(
            3,
            PeerBehavior::FixedReply(Ok(
                serde_json::json!({"rpc": 36, "relocate_voter_v2": false}),
            )),
        )
        .await;

        let gw3 = gateway_for_peers(BTreeMap::from([
            (1u64, leader.addr),
            (2, follower.addr),
            (3, legacy.addr),
        ]));
        *gw3.cached_leader.lock() = Some(1);

        let err = expect_admin_err(
            run_node_admin(&gw3, args.to_request()).await,
            "leader conflict with follower + legacy peers must remain Err",
        );
        assert!(
            matches!(err, ControlPlaneError::InvalidMutation(ref msg) if msg.contains("does not advertise RPC 36 RelocateVoterV2 support")),
            "expected final InvalidMutation after fallback probes, got {err:?}"
        );
        assert_eq!(leader.audit.probe_count(), 1);
        assert_eq!(leader.audit.relocate_v2_calls(), vec![args]);
        assert_eq!(follower.audit.probe_count(), 1);
        assert!(follower.audit.relocate_v2_calls().is_empty());
        assert_eq!(legacy.audit.probe_count(), 1);
        assert!(legacy.audit.relocate_v2_calls().is_empty());

        leader.abort();
        follower.abort();
        legacy.abort();
    }
}

/// Preserves existing non-relocate RPC 36 methods (`SetDrain`, `RemoveNode`, `ProbeCapabilities`)
/// without injecting extra probes, verifies `routing_cache.expire()` occurs only on success, and
/// checks `try_leader_op` hint cycle guards and out-of-directory hint handling.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preserves_existing_rpc36_non_relocate_paths_routing_cache_expiry_and_try_leader_op_bounds()
{
    let p1 = MockPeer::spawn(
        1,
        PeerBehavior::FixedReply(Err(ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(2)),
        })),
    )
    .await;
    let p2 = MockPeer::spawn(
        2,
        PeerBehavior::UpgradedV2 {
            relocate_reply: Ok(relocate_result_json(
                &sample_relocate_args(),
                2,
                false,
                "completed",
            )),
        },
    )
    .await;
    let gateway = gateway_for_peers(BTreeMap::from([(1u64, p1.addr), (2, p2.addr)]));

    // 1. SetDrain hops 1 -> 2 directly without any extra ProbeCapabilities preflight.
    let drain = run_node_admin(
        &gateway,
        NodeAdminRequest::SetDrain {
            node_id: 3,
            draining: true,
        },
    )
    .await
    .expect("SetDrain must succeed via leader hint");
    assert_eq!(drain["node_id"], serde_json::json!(3));
    assert_eq!(drain["draining"], serde_json::json!(true));
    assert_eq!(*gateway.cached_leader.lock(), Some(2));
    assert_eq!(p1.audit.probe_count(), 0);
    assert_eq!(p2.audit.probe_count(), 0);
    assert_eq!(
        p1.audit.calls()[0].request,
        ObservedAdminRequest::SetDrain {
            node_id: 3,
            draining: true,
        }
    );
    assert_eq!(
        p2.audit.calls()[0].request,
        ObservedAdminRequest::SetDrain {
            node_id: 3,
            draining: true,
        }
    );
    p1.audit.clear();
    p2.audit.clear();

    // 2. RemoveNode uses cached leader 2 directly without extra ProbeCapabilities.
    let removed = run_node_admin(&gateway, NodeAdminRequest::RemoveNode { node_id: 4 })
        .await
        .expect("RemoveNode must succeed on cached leader 2");
    assert_eq!(removed["removed"], serde_json::json!(true));
    assert!(p1.audit.calls().is_empty());
    assert_eq!(p2.audit.calls().len(), 1);
    assert_eq!(
        p2.audit.calls()[0].request,
        ObservedAdminRequest::RemoveNode { node_id: 4 }
    );
    p2.audit.clear();

    // 3. Explicit ProbeCapabilities sends exactly one probe (never double-probed).
    let caps = run_node_admin(&gateway, NodeAdminRequest::ProbeCapabilities)
        .await
        .expect("explicit ProbeCapabilities must succeed");
    assert_eq!(caps["rpc"], serde_json::json!(36));
    assert_eq!(caps["relocate_voter_v2"], serde_json::json!(true));
    assert_eq!(p2.audit.calls().len(), 1);
    assert_eq!(
        p2.audit.calls()[0].request,
        ObservedAdminRequest::ProbeCapabilities
    );

    // 4. routing_cache.expire() is skipped on failed node_admin and triggered on success.
    let now = MonoInstant(TEST_CLOCK_NS);
    gateway
        .routing_cache
        .install(
            now,
            FetchedRouting {
                sent: now,
                state: sample_routing_state(),
            },
            LeaseTimingConfig::default(),
        )
        .unwrap();
    assert!(gateway.routing_cache.valid(now).is_some());

    p2.set_behavior(PeerBehavior::FixedReply(Ok(serde_json::json!({"rpc": 36}))));
    let fail_res = run_node_admin(&gateway, sample_relocate_args().to_request()).await;
    assert!(fail_res.is_err());
    assert!(
        gateway.routing_cache.valid(now).is_some(),
        "failed node_admin must not expire a valid routing cache"
    );

    p2.set_behavior(PeerBehavior::UpgradedV2 {
        relocate_reply: Ok(relocate_result_json(
            &sample_relocate_args(),
            2,
            false,
            "completed",
        )),
    });
    let ok_res = run_node_admin(&gateway, sample_relocate_args().to_request()).await;
    assert!(ok_res.is_ok());
    assert!(
        gateway.routing_cache.valid(now).is_none(),
        "successful node_admin must expire routing_cache"
    );

    p1.abort();
    p2.abort();

    // 5. Direct try_leader_op tests: hint cycle guard & out-of-directory hint fallback.
    let dummy: SocketAddr = ([127, 0, 0, 1], 1).into();
    let gw = gateway_for_peers(BTreeMap::from([(1u64, dummy), (2, dummy), (3, dummy)]));

    let mut visited = Vec::new();
    let val = gw
        .try_leader_op(|target| {
            visited.push(target);
            match target {
                1 => Err(ControlPlaneError::NotLeader {
                    leader_hint: Some(NodeId(2)),
                }),
                2 => Err(ControlPlaneError::NotLeader {
                    leader_hint: Some(NodeId(1)),
                }),
                3 => Ok(30u64),
                _ => unreachable!(),
            }
        })
        .expect("hint cycle must fall back to unvisited peer 3");
    assert_eq!(val, 30);
    assert_eq!(visited, vec![1, 2, 3]);
    assert_eq!(*gw.cached_leader.lock(), Some(3));

    *gw.cached_leader.lock() = None;
    visited.clear();
    let val2 = gw
        .try_leader_op(|target| {
            visited.push(target);
            match target {
                1 => Err(ControlPlaneError::NotLeader {
                    leader_hint: Some(NodeId(99)),
                }),
                2 => Ok(20u64),
                _ => unreachable!(),
            }
        })
        .expect("out-of-directory leader hint must fall back to peer 2");
    assert_eq!(val2, 20);
    assert_eq!(visited, vec![1, 2]);
    assert_eq!(*gw.cached_leader.lock(), Some(2));
}

/// End-to-end check of `GatewayControlPlane::node_admin` over loopback mTLS against a real
/// single-node [`SocketControlPlane`] leader (`receive_control` -> `leader_node_admin`): confirms
/// real V2 capability negotiation, rejection of legacy `RelocateVoter`, and real server-side
/// precondition preservation and validation after `NotLeader` failover from a follower peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_node_admin_end_to_end_against_real_socket_control_plane_leader() {
    let dir = tempfile::tempdir().unwrap();
    let cp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cp_addr = cp_listener.local_addr().unwrap();
    let cp_rpc = PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1u64, cp_addr)])));
    let local_disk = crate::control_plane::disk_watermarks::LocalDiskState::new(
        dir.path().to_path_buf(),
        Default::default(),
    );
    let control = SocketControlPlane::open(
        cp_rpc.clone(),
        Arc::new(SimClock::new(TEST_CLOCK_NS)),
        dir.path().join("raft-state.json"),
        false,
        BTreeMap::new(),
        crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS,
        local_disk,
    )
    .unwrap();
    control.initialize_genesis_voter().await.unwrap();
    for _ in 0..100 {
        if control.voter.is_raft_leader() && control.voter.settled_applied_log_id().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(control.voter.is_raft_leader());

    let cp_audit = PeerAudit::default();
    let cp_audit_clone = cp_audit.clone();
    let cp_for_server = Arc::clone(&control);
    let cp_server = tokio::spawn(cp_rpc.serve(cp_listener, move |from, method, body| {
        let audit = cp_audit_clone.clone();
        let cp = Arc::clone(&cp_for_server);
        async move {
            assert_eq!(from, peer_rpc::GATEWAY_SENDER_ID);
            assert_eq!(method, peer_rpc::NODE_ADMIN);
            let observed = observe_request(&body).expect("valid NodeAdminRequest JSON");
            let raw = body.to_vec();
            let result =
                tokio::task::spawn_blocking(move || cp.receive_control(from, method, &raw))
                    .await
                    .map_err(|e| e.to_string())?;
            let outcome = match &result {
                Ok(bytes) => match peer_rpc::decode_reply::<
                    Result<serde_json::Value, ControlPlaneError>,
                >(bytes)
                {
                    Ok(inner) => summarize_inner_reply(&inner),
                    Err(err) => format!("real_cp:decode_err:{err}"),
                },
                Err(err) => format!("real_cp:transport_err:{err}"),
            };
            audit.push(from, method, observed, outcome);
            result
        }
    }));

    let follower = MockPeer::spawn(
        2,
        PeerBehavior::FixedReply(Err(ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(1)),
        })),
    )
    .await;

    let gateway = gateway_for_peers(BTreeMap::from([(1u64, cp_addr), (2, follower.addr)]));

    // 1. ProbeCapabilities hops follower 2 -> real SocketControlPlane leader 1.
    *gateway.cached_leader.lock() = Some(2);
    let caps = run_node_admin(&gateway, NodeAdminRequest::ProbeCapabilities)
        .await
        .expect("real SocketControlPlane must advertise V2 capabilities");
    assert_eq!(caps["rpc"], serde_json::json!(36));
    assert_eq!(caps["relocate_voter_v2"], serde_json::json!(true));
    assert_eq!(caps["precondition_required"], serde_json::json!(true));
    assert_eq!(caps["handoff_status_separated"], serde_json::json!(true));
    assert_eq!(caps["recoverable_member_ops"], serde_json::json!(true));
    assert_eq!(*gateway.cached_leader.lock(), Some(1));
    assert_eq!(cp_audit.calls().len(), 1);
    assert!(cp_audit.calls()[0].outcome.starts_with("ok:"));
    cp_audit.clear();
    follower.audit.clear();

    // 2. Legacy RelocateVoter without precondition is rejected by real SocketControlPlane.
    *gateway.cached_leader.lock() = Some(2);
    let legacy_err = expect_admin_err(
        run_node_admin(
            &gateway,
            NodeAdminRequest::RelocateVoter {
                old_voter: 1,
                new_voter: 4,
            },
        )
        .await,
        "real SocketControlPlane must reject legacy RelocateVoter",
    );
    assert!(
        matches!(legacy_err, ControlPlaneError::InvalidMutation(ref msg) if msg.contains("legacy relocate_voter")),
        "expected legacy relocate_voter rejection, got {legacy_err:?}"
    );
    let legacy_calls = cp_audit.calls();
    assert_eq!(legacy_calls.len(), 1);
    assert_eq!(
        legacy_calls[0].request,
        ObservedAdminRequest::LegacyRelocateVoter {
            old_voter: 1,
            new_voter: 4,
        }
    );
    assert!(legacy_calls[0].outcome.starts_with("err:"));
    cp_audit.clear();
    follower.audit.clear();

    // 3. RelocateVoterV2 hops follower 2 -> real SocketControlPlane leader 1: follower sees ONLY
    // ProbeCapabilities; leader 1 sees ProbeCapabilities followed by exact RelocateVoterV2 and
    // rejects the stale precondition (never false success).
    let stale_args = RelocateV2Args {
        old_voter: 1,
        new_voter: 4,
        expected_membership_log_id: Some(log_id(9, 1, 99)),
        expected_voters: BTreeSet::from([1, 2, 3]),
    };
    *gateway.cached_leader.lock() = Some(2);
    let stale_err = expect_admin_err(
        run_node_admin(&gateway, stale_args.to_request()).await,
        "real SocketControlPlane must reject stale RelocateVoterV2 precondition",
    );
    assert!(
        matches!(stale_err, ControlPlaneError::InvalidMutation(ref msg) if msg.contains("stale voter relocation precondition")),
        "expected stale precondition rejection, got {stale_err:?}"
    );
    assert_eq!(follower.audit.probe_count(), 1);
    assert!(follower.audit.relocate_v2_calls().is_empty());
    let cp_calls = cp_audit.calls();
    assert_eq!(cp_calls.len(), 2);
    assert_eq!(cp_calls[0].request, ObservedAdminRequest::ProbeCapabilities);
    assert!(cp_calls[0].outcome.starts_with("ok:"));
    assert_eq!(
        cp_calls[1].request,
        ObservedAdminRequest::RelocateVoterV2(stale_args)
    );
    assert!(cp_calls[1].outcome.starts_with("err:"));
    cp_audit.clear();
    follower.audit.clear();

    // 4. RelocateVoterV2 with missing expected_membership_log_id is rejected by real leader 1.
    let missing_token = RelocateV2Args {
        old_voter: 1,
        new_voter: 4,
        expected_membership_log_id: None,
        expected_voters: BTreeSet::from([1, 2, 3]),
    };
    *gateway.cached_leader.lock() = Some(2);
    let missing_err = expect_admin_err(
        run_node_admin(&gateway, missing_token.to_request()).await,
        "real SocketControlPlane must reject RelocateVoterV2 missing log_id token",
    );
    assert!(
        matches!(missing_err, ControlPlaneError::InvalidMutation(ref msg) if msg.contains("requires expected_membership_log_id")),
        "expected missing precondition token rejection, got {missing_err:?}"
    );
    assert_eq!(follower.audit.probe_count(), 1);
    assert!(follower.audit.relocate_v2_calls().is_empty());
    let cp_calls_2 = cp_audit.calls();
    assert_eq!(cp_calls_2.len(), 2);
    assert_eq!(
        cp_calls_2[0].request,
        ObservedAdminRequest::ProbeCapabilities
    );
    assert!(cp_calls_2[0].outcome.starts_with("ok:"));
    assert_eq!(
        cp_calls_2[1].request,
        ObservedAdminRequest::RelocateVoterV2(missing_token)
    );
    assert!(cp_calls_2[1].outcome.starts_with("err:"));

    follower.abort();
    cp_server.abort();
    control.voter.raft.shutdown().await.unwrap();
}
