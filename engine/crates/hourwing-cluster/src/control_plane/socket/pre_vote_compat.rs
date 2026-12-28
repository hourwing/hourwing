// SPDX-License-Identifier: Apache-2.0
//! Mixed-version Pre-Vote (`peer_rpc::PRE_VOTE` / RPC 35) compatibility regressions
//! (`docs/compatibility.md`).
//!
//! All tests drive the production [`SocketNetwork`] / [`SocketConnection::pre_vote`]
//! implementation (`RaftNetworkV2::pre_vote`) over real loopback mTLS 1.3 + `HWPEER\r\n`
//! peer-protocol framing and JSON encode/decode.
//!
//! ### Simulated version boundaries
//! - No historical pre-`v0.1.0` binary is spawned in this offline unit suite.
//! - Legacy rejection at the peer-RPC admission gate (`"unknown peer RPC method"`, as emitted by
//!   an older build whose `is_known_method` did not include RPC 35) is simulated both by a raw
//!   loopback mTLS wire peer speaking `HWPEER\r\n` + `KIND_REQUEST`/`KIND_REPLY` and by
//!   `PeerRpc::serve`.
//! - Legacy rejection at the Raft dispatcher (`"unknown Raft RPC"`, as emitted by an older
//!   `SocketControlPlane::receive_raft` lacking a `peer_rpc::PRE_VOTE` match arm) is simulated by
//!   `PeerRpc::serve`.
//! - Therefore these tests verify the current build's wire encoding, framing, error classification,
//!   and real upgraded `SocketControlPlane::receive_raft` / `openraft::Raft::pre_vote` handling,
//!   but cannot by themselves prove cross-binary TLS/state-machine quirks of an uncompiled legacy
//!   binary; full binary rolling upgrades remain covered by `rolling-upgrade.py`.

use super::*;
use crate::peer_tls::{self, PeerIdentity};
use crate::version::peer_protocol;
use std::net::SocketAddr;
use std::sync::atomic::AtomicUsize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const TEST_CLOCK_NS: u64 = 10_000_000_000;
const WIRE_PREFACE: &[u8; 8] = b"HWPEER\r\n";
const WIRE_KIND_REQUEST: u8 = 1;
const WIRE_KIND_REPLY: u8 = 2;
const WIRE_KIND_DATA: u8 = 3;
const WIRE_KIND_PING: u8 = 6;
const WIRE_KIND_PONG: u8 = 7;

fn log_id(term: u64, node_id: u64, index: u64) -> CpLogId {
    CpLogId::new(
        openraft::impls::leader_id_adv::LeaderId { term, node_id },
        index,
    )
}

fn rpc_option(hard_ttl: Duration) -> RPCOption {
    RPCOption::new(hard_ttl)
}

fn basic_node(addr: SocketAddr) -> BasicNode {
    BasicNode {
        addr: addr.to_string(),
    }
}

fn socket_network(rpc: PeerRpc) -> (SocketNetwork, QuorumContacts, Arc<election::ContactLog>) {
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(TEST_CLOCK_NS));
    let contacts = QuorumContacts::default();
    let reports = Arc::new(election::ContactLog::new(
        clock.clone(),
        LeaseTimingConfig::default(),
    ));
    let network = SocketNetwork {
        rpc,
        clock,
        contacts: contacts.clone(),
        reports: reports.clone(),
    };
    (network, contacts, reports)
}

fn assert_no_election_side_effects(
    contacts: &QuorumContacts,
    reports: &election::ContactLog,
    term: u64,
) {
    let mut recorded = BTreeMap::new();
    contacts.copy_term(term, &mut recorded);
    assert!(
        recorded.is_empty(),
        "pre-vote must not record quorum append contacts for term {term}"
    );
    assert_eq!(
        reports.newest_contact(term, 1, &[1, 2, 3]),
        None,
        "pre-vote must not record real election vote reports for term {term}"
    );
}

fn assert_unreachable_err(
    res: Result<VoteResponse<CpTypeConfig>, RPCError<CpTypeConfig>>,
    context: &str,
) -> String {
    match res {
        Err(RPCError::Unreachable(err)) => err.to_string(),
        other => panic!("{context}: expected Err(RPCError::Unreachable(_)), got {other:?}"),
    }
}

/// Accepts one loopback mTLS connection as `node-<server_id>`, completes the `HWPEER\r\n` version
/// handshake, and reads one complete `KIND_REQUEST` carrying a JSON-encoded `VoteRequest`.
async fn accept_wire_pre_vote(
    listener: &TcpListener,
    server_id: u64,
) -> (
    tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    u32,
    u8,
    VoteRequest<CpTypeConfig>,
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
                let req: VoteRequest<CpTypeConfig> = serde_json::from_slice(&body)
                    .expect("product pre_vote client must send valid VoteRequest JSON");
                return (tls, stream, method, req);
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

/// Only the two documented legacy method-unknown errors (`"unknown peer RPC method"` from an older
/// `PeerRpc` admission gate and `"unknown Raft RPC"` from an older `receive_raft` dispatcher)
/// degrade to a synthetic pre-vote grant preserving the candidate's term/node identity. Neither
/// triggers real election side effects or grants a real `RequestVote` (`peer_rpc::VOTE`).
#[tokio::test]
async fn legacy_unknown_peer_rpc_method_and_unknown_raft_rpc_grant_pre_vote_without_election_side_effects(
) {
    // 1. Raw mTLS loopback wire peer simulating a legacy binary whose `Server::gate()` rejects
    // RPC 35 before Raft dispatch with `{"Err":"unknown peer RPC method"}`.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1u64, addr), (2, addr), (3, addr)]));
        let req_vote = CpVote::new(7, 1);
        let req_log = Some(log_id(6, 1, 12));

        let legacy_wire = tokio::spawn(async move {
            let (mut tls, stream, method, decoded) = accept_wire_pre_vote(&listener, 2).await;
            assert_eq!(method, peer_rpc::PRE_VOTE);
            assert_eq!(decoded.vote, req_vote);
            assert!(!decoded.vote.committed);
            assert_eq!(decoded.last_log_id, req_log);
            let body = peer_rpc::reply::<()>(Err("unknown peer RPC method".into())).unwrap();
            write_reply_frame(&mut tls, stream, body.len() as u32, &body).await;
            let _ = tls.read_to_end(&mut Vec::new()).await;
        });

        let (mut net, contacts, reports) = socket_network(PeerRpc::for_test(1, peers));
        let mut conn = net.new_client(2, &basic_node(addr)).await;
        let resp = conn
            .pre_vote(
                VoteRequest::new(req_vote, req_log),
                rpc_option(Duration::from_secs(2)),
            )
            .await
            .expect("legacy unknown peer RPC method on wire must degrade to pre-vote grant");
        assert!(resp.vote_granted);
        assert_eq!(resp.vote, req_vote);
        assert_eq!(resp.vote.leader_id.term, 7);
        assert_eq!(resp.vote.leader_id.node_id, 1);
        assert!(!resp.vote.committed);
        assert_eq!(resp.last_log_id, None);
        assert_no_election_side_effects(&contacts, &reports, 7);
        legacy_wire.abort();
    }

    // 2. Both legacy errors via `PeerRpc::serve` (covering both `unknown peer RPC method` and
    // `unknown Raft RPC`), plus proof that real `RequestVote` (`peer_rpc::VOTE`) NEVER treats
    // either error as a granted election vote.
    for (term, legacy_error) in [
        (8u64, "unknown peer RPC method"),
        (9u64, "unknown Raft RPC"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1u64, addr), (2, addr), (3, addr)]));
        let client_rpc = PeerRpc::for_test(1, Arc::clone(&peers));
        let server_rpc = client_rpc.with_id(2);
        let req_vote = CpVote::new(term, 1);
        let req_log = Some(log_id(term - 1, 1, 4));
        let seen_methods = Arc::new(Mutex::new(Vec::<u8>::new()));
        let seen_clone = Arc::clone(&seen_methods);

        let server = tokio::spawn(server_rpc.serve(listener, move |from, method, body| {
            let seen = Arc::clone(&seen_clone);
            async move {
                assert_eq!(from, 1);
                let decoded: VoteRequest<CpTypeConfig> =
                    serde_json::from_slice(&body).expect("valid VoteRequest JSON");
                assert_eq!(decoded.vote, req_vote);
                assert_eq!(decoded.last_log_id, req_log);
                seen.lock().push(method);
                Err(legacy_error.to_string())
            }
        }));

        let (mut net, contacts, reports) = socket_network(client_rpc);
        let mut conn = net.new_client(2, &basic_node(addr)).await;

        let pre_vote_resp = conn
            .pre_vote(
                VoteRequest::new(req_vote, req_log),
                rpc_option(Duration::from_secs(2)),
            )
            .await
            .unwrap_or_else(|e| panic!("pre_vote must degrade for {legacy_error:?}, got {e:?}"));
        assert!(pre_vote_resp.vote_granted);
        assert_eq!(pre_vote_resp.vote, req_vote);
        assert_eq!(pre_vote_resp.last_log_id, None);
        assert_no_election_side_effects(&contacts, &reports, term);

        // Real election vote (`peer_rpc::VOTE`) must NOT accept the legacy unknown-method fallback.
        let real_vote_err = assert_unreachable_err(
            conn.vote(
                VoteRequest::new(req_vote, req_log),
                rpc_option(Duration::from_secs(2)),
            )
            .await,
            &format!("real RequestVote must not grant on {legacy_error:?}"),
        );
        assert!(
            real_vote_err.contains(legacy_error),
            "expected {legacy_error:?} in real vote error, got {real_vote_err:?}"
        );
        assert_no_election_side_effects(&contacts, &reports, term);
        assert_eq!(
            *seen_methods.lock(),
            vec![peer_rpc::PRE_VOTE, peer_rpc::VOTE]
        );
        server.abort();
    }
}

/// Real upgraded `SocketControlPlane` voter served over mTLS `PeerRpc::serve` -> `receive_raft` ->
/// `openraft::Raft::pre_vote`: covers real rejections (stale log, lower term, lower candidate ID in
/// the same term, active leader lease), sender identity mismatch rejection, real upgraded grant,
/// and strict non-mutation of durable vote / term / leadership.
#[tokio::test]
async fn upgraded_voter_real_pre_vote_grant_rejection_and_sender_identity_checks() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peers = Arc::new(BTreeMap::from([(1u64, addr), (2, addr), (3, addr)]));
    let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));
    let client_rpc = PeerRpc::for_test(1, Arc::clone(&peers));
    let local_disk = crate::control_plane::disk_watermarks::LocalDiskState::new(
        dir.path().to_path_buf(),
        Default::default(),
    );
    let control = SocketControlPlane::open(
        server_rpc.clone(),
        Arc::new(SimClock::new(TEST_CLOCK_NS)),
        dir.path().join("raft-state.json"),
        false,
        BTreeMap::new(),
        crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS,
        local_disk,
    )
    .unwrap();
    control.voter.raft.runtime_config().elect(false);
    control.voter.raft.runtime_config().heartbeat(false);

    let members = BTreeMap::from([
        (1u64, basic_node(addr)),
        (2u64, basic_node(addr)),
        (3u64, basic_node(addr)),
    ]);
    let membership =
        openraft::Membership::new(vec![BTreeSet::from([1u64, 2, 3])], members).unwrap();
    control.voter.raft.initialize(membership).await.unwrap();
    // Wait past the zero-duration initialization vote lease before installing an uncommitted vote.
    tokio::time::sleep(Duration::from_millis(10)).await;

    let voter_log_id = log_id(0, 2, 0);
    let seed_vote = CpVote::new(5, 3);
    let seeded = control
        .voter
        .raft
        .vote(VoteRequest::new(seed_vote, Some(voter_log_id)))
        .await
        .unwrap();
    assert!(
        seeded.vote_granted,
        "seed vote on voter node 2 must succeed"
    );
    assert_eq!(seeded.vote, seed_vote);
    assert_eq!(seeded.last_log_id, Some(voter_log_id));
    control
        .voter
        .raft
        .wait(Some(Duration::from_secs(2)))
        .metrics(
            |m| m.current_term == 5 && m.current_leader.is_none(),
            "seeded term 5 observed",
        )
        .await
        .unwrap();

    let cp_for_server = Arc::clone(&control);
    let server = tokio::spawn(server_rpc.serve(listener, move |from, method, body| {
        let cp = Arc::clone(&cp_for_server);
        async move { cp.receive_raft(from, method, &body).await }
    }));

    let (mut net, contacts, reports) = socket_network(client_rpc);
    let mut conn = net.new_client(2, &basic_node(addr)).await;

    // 1. Real rejection: candidate log is behind even though candidate term 6 > voter term 5.
    let stale_log_resp = conn
        .pre_vote(
            VoteRequest::new(CpVote::new(6, 1), None),
            rpc_option(Duration::from_secs(2)),
        )
        .await
        .expect("stale-log pre-vote must return real Raft VoteResponse");
    assert!(!stale_log_resp.vote_granted);
    assert_eq!(stale_log_resp.vote, seed_vote);
    assert_eq!(stale_log_resp.last_log_id, Some(voter_log_id));

    // 2. Real rejection: candidate term 4 < voter term 5 despite up-to-date log.
    let lower_term_resp = conn
        .pre_vote(
            VoteRequest::new(CpVote::new(4, 1), Some(voter_log_id)),
            rpc_option(Duration::from_secs(2)),
        )
        .await
        .expect("lower-term pre-vote must return real Raft VoteResponse");
    assert!(!lower_term_resp.vote_granted);
    assert_eq!(lower_term_resp.vote, seed_vote);
    assert_eq!(lower_term_resp.last_log_id, Some(voter_log_id));

    // 3. Real rejection: same term 5, candidate node 1 < voter's existing candidate node 3.
    let lower_node_resp = conn
        .pre_vote(
            VoteRequest::new(CpVote::new(5, 1), Some(voter_log_id)),
            rpc_option(Duration::from_secs(2)),
        )
        .await
        .expect("same-term lower-candidate pre-vote must return real Raft VoteResponse");
    assert!(!lower_node_resp.vote_granted);
    assert_eq!(lower_node_resp.vote, seed_vote);
    assert_eq!(lower_node_resp.last_log_id, Some(voter_log_id));

    // 4. Candidate identity check: mTLS proves node-1, so claiming node-3 must be rejected as an
    // RPC error (`pre-vote sender mismatch`), never treated as a grant.
    let mismatch_err = assert_unreachable_err(
        conn.pre_vote(
            VoteRequest::new(CpVote::new(6, 3), Some(voter_log_id)),
            rpc_option(Duration::from_secs(2)),
        )
        .await,
        "mismatched candidate node_id vs mTLS sender must fail closed",
    );
    assert!(
        mismatch_err.contains("pre-vote sender mismatch"),
        "expected sender mismatch error, got {mismatch_err:?}"
    );

    // 5. Real upgraded grant: higher term 6, matching mTLS candidate node 1, up-to-date log, no
    // active leader lease. Pre-vote MUST NOT adopt candidate's vote or elect a leader.
    let candidate_vote = CpVote::new(6, 1);
    let grant_resp = conn
        .pre_vote(
            VoteRequest::new(candidate_vote, Some(voter_log_id)),
            rpc_option(Duration::from_secs(2)),
        )
        .await
        .expect("upgraded voter must grant eligible pre-vote");
    assert!(grant_resp.vote_granted);
    assert_eq!(
        grant_resp.vote, seed_vote,
        "upgraded pre-vote must report voter's own unchanged vote, not adopt candidate vote"
    );
    assert_eq!(grant_resp.last_log_id, Some(voter_log_id));
    assert!(
        !grant_resp.is_granted_to(&candidate_vote),
        "pre-vote grant does not constitute an adopted real election vote"
    );

    // Confirm voter durable state and Raft metrics remain completely untouched by pre-vote.
    assert_eq!(control.voter.store.inner.read().vote, Some(seed_vote));
    let metrics = control.voter.raft_metrics();
    assert_eq!(metrics.current_term, 5);
    assert_eq!(metrics.current_leader, None);
    assert_ne!(metrics.state, ServerState::Leader);
    assert_no_election_side_effects(&contacts, &reports, 6);

    // 6. Real rejection under an active committed leader lease: after leader (term 5, node 3)
    // refreshes node 2 via AppendEntries, the exact same eligible (term 6, node 1) pre-vote is
    // rejected while the lease holds.
    let committed_leader = CpVote::new_committed(5, 3);
    let append = control
        .voter
        .raft
        .append_entries(AppendEntriesRequest {
            vote: committed_leader,
            prev_log_id: Some(voter_log_id),
            entries: Vec::new(),
            leader_commit: None,
        })
        .await
        .unwrap();
    assert_eq!(append, Ok(Some(voter_log_id)));
    control
        .voter
        .raft
        .wait(Some(Duration::from_secs(2)))
        .metrics(
            |m| m.current_term == 5 && m.current_leader == Some(3),
            "committed leader lease observed",
        )
        .await
        .unwrap();

    let leased_reject = conn
        .pre_vote(
            VoteRequest::new(candidate_vote, Some(voter_log_id)),
            rpc_option(Duration::from_secs(2)),
        )
        .await
        .expect("active leader lease must produce a real pre-vote rejection");
    assert!(!leased_reject.vote_granted);
    assert_eq!(leased_reject.vote, committed_leader);
    assert_eq!(leased_reject.last_log_id, Some(voter_log_id));
    assert_eq!(
        control.voter.store.inner.read().vote,
        Some(committed_leader)
    );
    let leased_metrics = control.voter.raft_metrics();
    assert_eq!(leased_metrics.current_term, 5);
    assert_eq!(leased_metrics.current_leader, Some(3));
    assert_no_election_side_effects(&contacts, &reports, 6);

    server.abort();
    control.voter.raft.shutdown().await.unwrap();
}

/// Near-match error strings (case/whitespace/punctuation/prefix/suffix/other RPC subsystems) and
/// server-side `RaftError` replies MUST NOT match the two exact legacy fallbacks and MUST return
/// `Err(RPCError::Unreachable(_))` without granting pre-vote.
#[tokio::test]
async fn near_match_and_other_peer_errors_never_grant_pre_vote() {
    let cases = [
        "unknown peer RPC method ",
        " unknown peer RPC method",
        "unknown peer rpc method",
        "unknown peer RPC method.",
        "unknown peer RPC method: 35",
        "peer error: unknown peer RPC method",
        "unknown peer RPC methods",
        "unknown Raft RPC ",
        " unknown Raft RPC",
        "unknown raft RPC",
        "unknown Raft RPC: 35",
        "wrapped: unknown Raft RPC",
        "unknown control-plane RPC",
        "unknown data-plane RPC",
        "peer RPC method is not allowed for gateways",
        "peer busy: lane is full",
        "peer RPC deadline exceeded",
        "pre-vote sender mismatch",
        "Raft sender must be an authenticated storage peer",
        "",
    ];

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peers = Arc::new(BTreeMap::from([(1u64, addr), (2, addr), (3, addr)]));
    let client_rpc = PeerRpc::for_test(1, Arc::clone(&peers));
    let server_rpc = client_rpc.with_id(2);
    let active_error = Arc::new(Mutex::new(String::new()));
    let return_raft_fatal = Arc::new(AtomicBool::new(false));
    let observed = Arc::new(AtomicUsize::new(0));

    let err_for_server = Arc::clone(&active_error);
    let fatal_for_server = Arc::clone(&return_raft_fatal);
    let observed_for_server = Arc::clone(&observed);
    let server = tokio::spawn(server_rpc.serve(listener, move |from, method, body| {
        let err_slot = Arc::clone(&err_for_server);
        let fatal_flag = Arc::clone(&fatal_for_server);
        let observed = Arc::clone(&observed_for_server);
        async move {
            assert_eq!(from, 1);
            assert_eq!(method, peer_rpc::PRE_VOTE);
            let decoded: VoteRequest<CpTypeConfig> =
                serde_json::from_slice(&body).expect("valid VoteRequest JSON");
            assert_eq!(decoded.vote.leader_id.node_id, 1);
            assert!(!decoded.vote.committed);
            observed.fetch_add(1, Ordering::SeqCst);
            if fatal_flag.load(Ordering::Acquire) {
                let inner: Result<VoteResponse<CpTypeConfig>, RaftError<CpTypeConfig>> =
                    Err(RaftError::Fatal(Fatal::Stopped));
                peer_rpc::reply(Ok(inner)).map_err(|e| e.to_string())
            } else {
                Err(err_slot.lock().clone())
            }
        }
    }));

    let (mut net, contacts, reports) = socket_network(client_rpc);
    let mut conn = net.new_client(2, &basic_node(addr)).await;

    for (idx, msg) in cases.iter().enumerate() {
        *active_error.lock() = (*msg).to_string();
        let term = 20 + idx as u64;
        let req = VoteRequest::new(CpVote::new(term, 1), Some(log_id(term - 1, 1, 1)));
        let err_text = assert_unreachable_err(
            conn.pre_vote(req, rpc_option(Duration::from_secs(2))).await,
            &format!("near-match error {msg:?} must never grant pre-vote"),
        );
        if !msg.is_empty() {
            assert!(
                err_text.contains(msg),
                "error {err_text:?} should preserve peer error {msg:?}"
            );
        }
        assert_no_election_side_effects(&contacts, &reports, term);
    }

    // Inner RaftError::Fatal returned inside a valid outer PeerRpc `Ok` envelope must also map to
    // `Err(RPCError::Unreachable(_))` and never grant pre-vote.
    return_raft_fatal.store(true, Ordering::Release);
    let fatal_term = 100;
    let fatal_err = assert_unreachable_err(
        conn.pre_vote(
            VoteRequest::new(CpVote::new(fatal_term, 1), Some(log_id(99, 1, 1))),
            rpc_option(Duration::from_secs(2)),
        )
        .await,
        "remote RaftError::Fatal must never grant pre-vote",
    );
    assert!(!fatal_err.is_empty());
    assert_no_election_side_effects(&contacts, &reports, fatal_term);
    assert_eq!(observed.load(Ordering::SeqCst), cases.len() + 1);
    server.abort();
}

/// Unreachable peers (closed port, unknown peer directory entry) and timeouts bounded by
/// `RPCOption::soft_ttl()` MUST return `Err(RPCError::Unreachable(_))` and never grant pre-vote.
#[tokio::test]
async fn unreachable_peer_unknown_target_and_timeout_never_grant_pre_vote() {
    // 1. Closed loopback port (connection refused).
    {
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);

        let peers = Arc::new(BTreeMap::from([(1u64, closed_addr), (2, closed_addr)]));
        let (mut net, contacts, reports) = socket_network(PeerRpc::for_test(1, peers));
        let mut conn = net.new_client(2, &basic_node(closed_addr)).await;
        assert_unreachable_err(
            conn.pre_vote(
                VoteRequest::new(CpVote::new(11, 1), None),
                rpc_option(Duration::from_secs(1)),
            )
            .await,
            "unreachable closed port must never grant pre-vote",
        );
        assert_no_election_side_effects(&contacts, &reports, 11);
    }

    // 2. Target peer ID missing from PeerRpc directory.
    {
        let addr: SocketAddr = ([127, 0, 0, 1], 1).into();
        let peers = Arc::new(BTreeMap::from([(1u64, addr)]));
        let (mut net, contacts, reports) = socket_network(PeerRpc::for_test(1, peers));
        let mut conn = net.new_client(99, &basic_node(addr)).await;
        let err = assert_unreachable_err(
            conn.pre_vote(
                VoteRequest::new(CpVote::new(12, 1), None),
                rpc_option(Duration::from_secs(1)),
            )
            .await,
            "unknown peer directory target must never grant pre-vote",
        );
        assert!(
            err.contains("unknown peer"),
            "expected unknown peer error, got {err:?}"
        );
        assert_no_election_side_effects(&contacts, &reports, 12);
    }

    // 3. Stalled peer exceeding `RPCOption::soft_ttl()`.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1u64, addr), (2, addr), (3, addr)]));
        let client_rpc = PeerRpc::for_test(1, Arc::clone(&peers));
        let server_rpc = client_rpc.with_id(2);
        let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel::<VoteRequest<CpTypeConfig>>();
        let arrived_tx = Arc::new(Mutex::new(Some(arrived_tx)));

        let server = tokio::spawn(server_rpc.serve(listener, move |from, method, body| {
            let arrived_tx = Arc::clone(&arrived_tx);
            async move {
                assert_eq!(from, 1);
                assert_eq!(method, peer_rpc::PRE_VOTE);
                let decoded: VoteRequest<CpTypeConfig> =
                    serde_json::from_slice(&body).expect("valid VoteRequest JSON");
                let tx = arrived_tx.lock().take();
                if let Some(tx) = tx {
                    let _ = tx.send(decoded);
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
                Err("unknown peer RPC method".into())
            }
        }));

        let (mut net, contacts, reports) = socket_network(client_rpc);
        let mut conn = net.new_client(2, &basic_node(addr)).await;
        let req_vote = CpVote::new(13, 1);
        let started = Instant::now();
        // hard_ttl = 200ms -> soft_ttl = 150ms.
        let err = assert_unreachable_err(
            conn.pre_vote(
                VoteRequest::new(req_vote, None),
                rpc_option(Duration::from_millis(200)),
            )
            .await,
            "stalled pre-vote must time out before late reply and never grant",
        );
        let elapsed = started.elapsed();
        assert!(
            err.contains("timed out"),
            "expected timeout error, got {err:?}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "timeout must enforce soft_ttl rather than waiting 3s: elapsed={elapsed:?}"
        );
        let received = arrived_rx
            .await
            .expect("stalled server must have received the real PRE_VOTE request");
        assert_eq!(received.vote, req_vote);
        assert_no_election_side_effects(&contacts, &reports, 13);
        server.abort();
    }
}

/// Corrupted, schema-broken, and truncated JSON reply payloads inside otherwise valid `KIND_REPLY`
/// frames — including payloads that contain the literal legacy error strings outside a valid
/// `Result<_, String>` JSON envelope — MUST fail decoding and return `Err(RPCError::Unreachable(_))`.
#[tokio::test]
async fn corrupted_and_truncated_json_reply_bodies_never_grant_pre_vote() {
    const PAYLOADS: &[(&str, &[u8])] = &[
        ("malformed json", b"{not-valid-json"),
        ("truncated vote response json", br#"{"Ok":{"Ok":{"vote":"#),
        (
            "truncated legacy unknown peer RPC method json",
            br#"{"Err":"unknown peer RPC method"#,
        ),
        (
            "truncated legacy unknown Raft RPC json",
            br#"{"Err":"unknown Raft RPC""#,
        ),
        (
            "raw unquoted legacy unknown peer RPC method text",
            b"unknown peer RPC method",
        ),
        (
            "raw unquoted legacy unknown Raft RPC text",
            b"unknown Raft RPC",
        ),
        (
            "missing inner Result wrapper",
            br#"{"Ok":{"vote_granted":true}}"#,
        ),
        (
            "missing vote field inside VoteResponse",
            br#"{"Ok":{"Ok":{"vote_granted":true}}}"#,
        ),
        ("json null", b"null"),
        ("empty json object", b"{}"),
    ];

    for (idx, &(label, raw_body)) in PAYLOADS.iter().enumerate() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1u64, addr), (2, addr), (3, addr)]));
        let term = 40 + idx as u64;
        let req_vote = CpVote::new(term, 1);

        let wire_server = tokio::spawn(async move {
            let (mut tls, stream, method, decoded) = accept_wire_pre_vote(&listener, 2).await;
            assert_eq!(method, peer_rpc::PRE_VOTE);
            assert_eq!(decoded.vote, req_vote);
            write_reply_frame(&mut tls, stream, raw_body.len() as u32, raw_body).await;
            let _ = tls.read_to_end(&mut Vec::new()).await;
        });

        let (mut net, contacts, reports) = socket_network(PeerRpc::for_test(1, peers));
        let mut conn = net.new_client(2, &basic_node(addr)).await;
        assert_unreachable_err(
            conn.pre_vote(
                VoteRequest::new(req_vote, None),
                rpc_option(Duration::from_secs(2)),
            )
            .await,
            &format!("corrupted/truncated JSON reply ({label}) must never grant pre-vote"),
        );
        assert_no_election_side_effects(&contacts, &reports, term);
        wire_server.abort();
    }
}

/// Wire-level truncated frames, abrupt EOF, zero-length replies, and unknown frame kinds MUST fail
/// closed as `Err(RPCError::Unreachable(_))` and never grant pre-vote, even when partial bytes
/// begin with a legacy error string.
#[tokio::test]
async fn wire_truncated_and_invalid_reply_frames_never_grant_pre_vote() {
    #[derive(Clone, Copy)]
    enum WireFault {
        TruncatedBodyWithLegacyPrefix,
        TruncatedFrameHeader,
        ImmediateEof,
        ZeroLengthReply,
        UnknownFrameKind,
    }

    let cases = [
        (
            "truncated body with legacy error prefix",
            WireFault::TruncatedBodyWithLegacyPrefix,
        ),
        (
            "truncated 9-byte frame header",
            WireFault::TruncatedFrameHeader,
        ),
        ("immediate EOF without reply bytes", WireFault::ImmediateEof),
        ("zero-length KIND_REPLY", WireFault::ZeroLengthReply),
        ("unknown frame kind 0xff", WireFault::UnknownFrameKind),
    ];

    for (idx, &(label, fault)) in cases.iter().enumerate() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1u64, addr), (2, addr), (3, addr)]));
        let term = 70 + idx as u64;
        let req_vote = CpVote::new(term, 1);

        let wire_server = tokio::spawn(async move {
            let (mut tls, stream, method, decoded) = accept_wire_pre_vote(&listener, 2).await;
            assert_eq!(method, peer_rpc::PRE_VOTE);
            assert_eq!(decoded.vote, req_vote);
            match fault {
                WireFault::TruncatedBodyWithLegacyPrefix => {
                    // Declare 64 bytes of reply body, send only the 33-byte legacy JSON prefix,
                    // then close cleanly so the client observes mid-body EOF.
                    let partial = br#"{"Err":"unknown peer RPC method"}"#;
                    write_reply_frame(&mut tls, stream, 64, partial).await;
                    let _ = tls.shutdown().await;
                }
                WireFault::TruncatedFrameHeader => {
                    let mut partial_head = [0u8; 5];
                    partial_head[..4].copy_from_slice(&stream.to_be_bytes());
                    partial_head[4] = WIRE_KIND_REPLY;
                    tls.write_all(&partial_head).await.unwrap();
                    tls.flush().await.unwrap();
                    let _ = tls.shutdown().await;
                }
                WireFault::ImmediateEof => {
                    let _ = tls.shutdown().await;
                }
                WireFault::ZeroLengthReply => {
                    write_reply_frame(&mut tls, stream, 0, &[]).await;
                    let _ = tls.read_to_end(&mut Vec::new()).await;
                }
                WireFault::UnknownFrameKind => {
                    let mut bad = [0u8; 9];
                    bad[..4].copy_from_slice(&stream.to_be_bytes());
                    bad[4] = 0xff;
                    tls.write_all(&bad).await.unwrap();
                    tls.flush().await.unwrap();
                    let _ = tls.read_to_end(&mut Vec::new()).await;
                }
            }
        });

        let (mut net, contacts, reports) = socket_network(PeerRpc::for_test(1, peers));
        let mut conn = net.new_client(2, &basic_node(addr)).await;
        assert_unreachable_err(
            conn.pre_vote(
                VoteRequest::new(req_vote, None),
                rpc_option(Duration::from_secs(2)),
            )
            .await,
            &format!("wire fault ({label}) must never grant pre-vote"),
        );
        assert_no_election_side_effects(&contacts, &reports, term);
        wire_server.abort();
    }
}

/// A gateway mTLS identity (`GATEWAY_SENDER_ID`) rejected by `PeerRpc`'s `Server::gate()` for
/// calling `PRE_VOTE` MUST fail closed as `Err(RPCError::Unreachable(_))` and never degrade to a
/// legacy pre-vote grant.
#[tokio::test]
async fn gateway_sender_cannot_invoke_pre_vote_and_is_not_treated_as_legacy_compat() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peers = Arc::new(BTreeMap::from([(1u64, addr), (2, addr), (3, addr)]));
    let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));
    let gateway_rpc = PeerRpc::for_test(peer_rpc::GATEWAY_SENDER_ID, Arc::clone(&peers));
    let handler_invoked = Arc::new(AtomicBool::new(false));
    let handler_flag = Arc::clone(&handler_invoked);

    let server = tokio::spawn(server_rpc.serve(listener, move |_, _, _| {
        let invoked = Arc::clone(&handler_flag);
        async move {
            invoked.store(true, Ordering::SeqCst);
            Err("unexpected gateway PRE_VOTE dispatch".into())
        }
    }));

    let (mut net, contacts, reports) = socket_network(gateway_rpc);
    let mut conn = net.new_client(2, &basic_node(addr)).await;
    let err = assert_unreachable_err(
        conn.pre_vote(
            VoteRequest::new(CpVote::new(15, 1), None),
            rpc_option(Duration::from_secs(2)),
        )
        .await,
        "gateway PRE_VOTE rejection must never grant pre-vote",
    );
    assert!(
        err.contains("not allowed"),
        "expected gateway rejection message, got {err:?}"
    );
    assert!(
        !handler_invoked.load(Ordering::SeqCst),
        "gateway PRE_VOTE must be rejected by Server::gate() before handler dispatch"
    );
    assert_no_election_side_effects(&contacts, &reports, 15);
    server.abort();
}
