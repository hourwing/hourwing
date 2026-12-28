// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::peer_rpc::{PeerRpc, GATEWAY_SENDER_ID};
use crate::runtime::product::{cardinality::PrimaryCardinality, ProductRuntime};
use crate::runtime::{
    build_uniform_shared_specs, ClusterRuntime, ClusterRuntimeConfig, LocalControlPlane,
    SystemMonoClock, WriteProtocol, WriteSummary,
};
use hourwing_remote::{encode_series, otlp, snappy_compress, Sample};
use hourwing_tablet_contract::{LeaseTimingConfig, NodeId, TabletId, TabletSeq};
use parking_lot::{Mutex, RwLock};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

mod attempt;

// Override only the current test's sink. Never change the process environment,
// production subscriber or global histogram state to obtain a sample.
thread_local! {
    static LIMIT: Cell<Option<Duration>> = const { Cell::new(None) };
    static SAMPLES: RefCell<Vec<Summary>> = const { RefCell::new(Vec::new()) };
}

pub(super) fn capture_limit() -> Option<Duration> {
    LIMIT.get()
}

pub(super) fn capture(summary: Summary) {
    SAMPLES.with_borrow_mut(|samples| samples.push(summary));
}

fn collect<T>(limit: Duration, run: impl FnOnce() -> T) -> (T, Vec<Summary>) {
    LIMIT.set(Some(limit));
    let result = run();
    LIMIT.set(None);
    (result, SAMPLES.take())
}

fn sample<T>(run: impl FnOnce() -> T) -> (T, Summary) {
    let (result, mut samples) = collect(Duration::ZERO, run);
    assert_eq!(samples.len(), 1);
    let event = samples.pop().unwrap();
    let s = &event.stages;
    assert!(
        s.decode_route.elapsed
            + s.primary_dispatch.elapsed
            + s.metadata_replication.elapsed
            + s.ticket_verify.elapsed
            <= s.attempt
    );
    assert!(micros(s.attempt + s.lookup + s.refresh + s.sleep) <= event.total_us);
    for step in [
        &s.decode_route,
        &s.primary_dispatch,
        &s.metadata_replication,
        &s.ticket_verify,
    ] {
        if step.calls == 0 {
            assert_eq!(step.elapsed, Duration::ZERO);
        }
    }
    (result, event)
}

// Real product hints and control-plane snapshots, no listeners or peer requests.
fn gateway() -> Arc<ClusterRuntime> {
    let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
    open(
        ClusterRuntimeConfig::new("unused"),
        PeerRpc::for_test(GATEWAY_SENDER_ID, peers),
    )
}

fn open(config: ClusterRuntimeConfig, rpc: PeerRpc) -> Arc<ClusterRuntime> {
    let specs = build_uniform_shared_specs(config.node_count, config.tablet_count).unwrap();
    let nodes: Vec<_> = (1..=config.node_count).map(|n| NodeId(n as u64)).collect();
    let control =
        LocalControlPlane::new(&nodes, &specs, &[], LeaseTimingConfig::default()).unwrap();
    let control = Arc::new(control);
    let clock = Arc::new(SystemMonoClock::new());
    let cardinality = PrimaryCardinality::new(config.quota_limits, Default::default(), None);
    let product = ProductRuntime {
        cluster_name: "test".into(),
        rpc,
        generation: "test".into(),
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
    };
    if product.rpc.id == GATEWAY_SENDER_ID {
        ClusterRuntime::open_gateway(config, control, clock, product, &specs).unwrap()
    } else {
        let rt = ClusterRuntime::open_product(
            config,
            crate::types::NodeRole::All,
            control,
            clock,
            product,
            &specs,
            false,
        )
        .unwrap();
        rt.product_heartbeat();
        rt
    }
}

#[test]
fn positive_threshold_only_and_reads_never_publish() {
    for value in [None, Some("0"), Some("-1"), Some("true"), Some("1.5")] {
        assert_eq!(threshold(value), None);
    }
    assert_eq!(threshold(Some("100")), Some(Duration::from_millis(100)));
    let rt = gateway();
    let (_, fast) = collect(Duration::MAX, || {
        rt.ingest_remote_write("/api/v1/write", &[], WriteProtocol::V1, &[], &[])
            .unwrap();
    });
    assert!(fast.is_empty());
    let (_, reads) = collect(Duration::ZERO, || {
        rt.retry_during_handoff(None, || Ok(())).unwrap();
        let flag = AtomicBool::new(true);
        let cancelled = rt
            .retry_during_handoff_with_cancel(Some(Instant::now()), Some(&flag), || Ok(()))
            .unwrap_err();
        assert_eq!(cancelled.error_type, "cancelled");
    });
    assert!(reads.is_empty());
    let (result, event) =
        sample(|| rt.ingest_otlp("/otlp/v1/metrics", &[], &otlp::Request::default()));
    assert_eq!(result.unwrap().1, WriteSummary::default());
    assert_eq!(event.kind, WriteKind::Otlp);
    assert_eq!(event.stages.lookups, 1);
    assert_eq!(event.stages.attempts, 0);
    assert_eq!(event.stages.decode_route.calls, 0);
    assert_eq!(event.stages.empty_verifications, 0);
}

fn series(name: &str) -> Vec<u8> {
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[("__name__", name)],
        &[Sample {
            timestamp: 1000,
            value: 1.0,
        }],
    );
    raw
}

fn ingest(rt: &ClusterRuntime, raw: &[u8]) -> Result<WriteSummary, ClusterHttpError> {
    rt.ingest_remote_write(
        "/api/v1/write",
        &[],
        WriteProtocol::V1,
        &snappy_compress(raw),
        raw,
    )
}

fn write_sample(rt: &ClusterRuntime) -> Result<WriteSummary, ClusterHttpError> {
    ingest(rt, &series("timed_write"))
}

#[test]
fn no_retry_replays_the_same_write_without_advancing_either_replica_twice() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = ClusterRuntimeConfig::new(dir.path());
    config.node_count = 2;
    config.tablet_count = 1;
    let rt = ClusterRuntime::open(config).unwrap();
    let first = write_sample(&rt).unwrap();
    let (repeated, event) = sample(|| write_sample(&rt));
    assert_eq!(repeated.unwrap(), first);
    assert_eq!(first.floats, 1);
    assert_eq!(event.kind, WriteKind::Remote);
    assert_eq!(event.outcome, "ok");
    assert_eq!(event.stages.attempts, 1);
    assert_eq!(event.stages.lookups, 1);
    assert_eq!(event.stages.backoffs, 0);
    assert_eq!(event.stages.refresh, Duration::ZERO);
    assert_eq!(event.stages.decode_route.calls, 1);
    assert_eq!(event.stages.primary_dispatch.calls, 1);
    assert_eq!(event.stages.primary_fanouts, 0);
    assert_eq!(event.stages.metadata_replication.calls, 0);
    assert_eq!(event.stages.ticket_verify.calls, 1);
    assert_eq!(event.stages.local_verifications, 1);
    assert_eq!(event.stages.tickets_presented, 1);
    assert_eq!(event.stages.empty_verifications, 0);
    for node in [NodeId(1), NodeId(2)] {
        let pool = rt.nodes[&node].pool.read();
        let fence = pool.tablet_fence_state(TabletId(1)).unwrap();
        assert_eq!(fence.committed_seq, TabletSeq::FIRST);
        assert_eq!(fence.durable_seq, TabletSeq::FIRST);
    }
    rt.close().unwrap();
}

#[test]
fn stale_write_snapshot_retries_through_real_decode_and_fresh_lookup() {
    let rt = gateway();
    // The old snapshot cannot resolve a newly authorized scope. An empty
    // registration write needs no peer once the retry picks up the new scope.
    let old = rt.refresh_snapshot().unwrap();
    let (auth, _) = rt
        .authorize_write_with_policy(
            "/r/late/api/v1/write",
            &[],
            &rt.config.auth_policy,
            WriteProtocol::V1,
            &[],
            &mut WriteTiming::disabled(),
        )
        .unwrap();
    assert!(old.scope_write_routes(auth.scope_id).is_err());
    rt.product().unwrap().rpc.note_expansion();
    let (result, event) = sample(|| {
        WriteTiming::observe(WriteKind::Remote, |timing| {
            rt.ingest_authorized_write(auth, old, WriteProtocol::V1, &[], &[], timing)
        })
    });
    assert_eq!(result.unwrap(), WriteSummary::default());
    assert_eq!(event.outcome, "ok");
    let stages = event.stages;
    assert_eq!(stages.attempts, 2);
    assert_eq!(stages.decode_route.calls, 2);
    assert_eq!(stages.primary_dispatch.calls, 0);
    assert_eq!(stages.metadata_replication.calls, 0);
    assert_eq!(stages.ticket_verify.calls, 0);
    assert_eq!(stages.empty_verifications, 1);
    assert_eq!(stages.lookups, 1);
    assert_eq!(stages.invalidations, 1);
    assert_eq!(stages.leader_refreshes, 1);
    assert_eq!(stages.backoffs, 1);
    assert!(stages.sleep >= Duration::from_millis(20));
}

#[test]
fn sticky_handoff_matches_unobserved_attempts_but_refreshes_leader_only_once() {
    let rt = gateway();
    let rpc = &rt.product().unwrap().rpc;
    let run = |timing: &mut WriteTiming| {
        rpc.note_expansion();
        let mut attempts = 0;
        rt.retry_handoff(None, None, timing, |_| {
            rpc.clear_expansion_hint();
            attempts += 1;
            if attempts < 3 {
                Err(ClusterHttpError::unavailable("moving"))
            } else {
                Ok(attempts)
            }
        })
    };
    let baseline = run(&mut WriteTiming::disabled()).unwrap();
    let (result, event) = sample(|| WriteTiming::observe(WriteKind::Remote, run));
    assert_eq!(baseline, 3);
    assert_eq!(result.unwrap(), baseline);
    assert_eq!(event.stages.attempts, 3);
    assert_eq!(event.stages.invalidations, 2);
    assert_eq!(event.stages.leader_refreshes, 1);
    assert_eq!(event.stages.backoffs, 2);
    assert!(event.stages.sleep >= Duration::from_millis(60));
}

#[test]
fn stable_cluster_checks_the_leader_without_sleep_or_second_attempt() {
    let rt = gateway();
    for id in 1..=3 {
        rt.control_plane
            .set_node_membership(NodeId(id), false)
            .unwrap();
    }
    let (result, event) = sample(|| write_sample(&rt));
    assert_eq!(result.unwrap_err().error_type, "unavailable");
    assert_eq!(event.stages.stop, RetryStop::Stable);
    assert_eq!(event.stages.decode_route.calls, 1);
    assert_eq!(event.stages.primary_dispatch.calls, 0);
    assert_eq!(event.stages.ticket_verify.calls, 0);
    assert_eq!(event.stages.empty_verifications, 0);
    assert_eq!(event.error_status, 503);
    assert_eq!(event.stages.attempts, 1);
    assert_eq!(event.stages.lookups, 1);
    assert_eq!(event.stages.invalidations, 1);
    assert_eq!(event.stages.leader_refreshes, 1);
    assert_eq!(event.stages.backoffs, 0);
}

#[test]
fn deadline_cancel_and_non_retry_errors_preserve_the_original_response() {
    let rt = gateway();
    rt.product().unwrap().rpc.note_expansion();
    let unavailable = || ClusterHttpError::unavailable("original");
    for (error, deadline, cancel, stop, outcome) in [
        (
            unavailable(),
            Some(Instant::now()),
            false,
            RetryStop::Deadline,
            "error",
        ),
        (unavailable(), None, true, RetryStop::Cancelled, "error"),
        (
            ClusterHttpError::cancelled(),
            None,
            false,
            RetryStop::Returned,
            "cancelled",
        ),
        (
            ClusterHttpError::timeout(),
            None,
            false,
            RetryStop::Returned,
            "timeout",
        ),
        (
            ClusterHttpError::too_many_requests("quota"),
            None,
            false,
            RetryStop::Returned,
            "error",
        ),
    ] {
        let flag = AtomicBool::new(false);
        let (result, event) = sample(|| {
            WriteTiming::observe(WriteKind::Remote, |timing| {
                rt.retry_handoff(deadline, Some(&flag), timing, |_| {
                    flag.store(cancel, Ordering::Relaxed);
                    Err::<(), _>(error.clone())
                })
            })
        });
        let returned = result.unwrap_err();
        assert_eq!(returned.status_code, error.status_code);
        assert_eq!(returned.error_type, error.error_type);
        assert_eq!(returned.message, error.message);
        assert_eq!(returned.is_client_rejection, error.is_client_rejection);
        assert_eq!(event.error_status, error.status_code);
        assert_eq!(event.outcome, outcome);
        assert_eq!(event.stages.stop, stop);
        assert_eq!(event.stages.attempts, 1);
        assert_eq!(event.stages.invalidations, 0);
        assert_eq!(event.stages.backoffs, 0);
    }
    let flag = AtomicBool::new(true);
    let (result, event) = sample(|| {
        WriteTiming::observe(WriteKind::Remote, |timing| {
            rt.retry_handoff(None, Some(&flag), timing, |_| Ok(()))
        })
    });
    assert_eq!(result.unwrap_err().error_type, "cancelled");
    assert_eq!(event.outcome, "cancelled");
    assert_eq!(event.stages.attempts, 0);
    assert_eq!(event.stages.backoffs, 0);
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl io::Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn logged_fields(event: &Summary) -> serde_json::Value {
    let output = LogBuffer::default();
    let sink = output.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(move || sink.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || event.log(0));
    let line = String::from_utf8(output.0.lock().clone()).unwrap();
    assert!(!line.contains("private_"));
    let mut json: serde_json::Value = serde_json::from_str(&line).unwrap();
    let fields = json["fields"].take();
    let sum =
        |keys: &[&str]| -> u64 { keys.iter().map(|key| fields[*key].as_u64().unwrap()).sum() };
    assert_eq!(
        sum(&[
            "decode_route_us",
            "primary_dispatch_us",
            "metadata_replication_us",
            "ticket_verify_us",
            "attempt_other_us",
        ]),
        fields["attempt_us"].as_u64().unwrap()
    );
    assert_eq!(
        sum(&[
            "attempt_us",
            "lookup_us",
            "refresh_us",
            "sleep_us",
            "other_us",
        ]),
        event.total_us
    );
    assert_eq!(fields["total_us"], event.total_us);
    fields
}

#[test]
fn nested_failed_lookup_is_exclusive_and_tracing_exposes_only_fixed_fields() {
    let rt = gateway();
    let (result, mut events) = collect(Duration::from_millis(1), || {
        WriteTiming::observe(WriteKind::Remote, |timing| {
            rt.retry_handoff(None, None, timing, |timing| {
                timing.measure(Phase::Lookup, |_| {
                    std::thread::sleep(Duration::from_millis(2));
                    Err::<(), _>(ClusterHttpError::new(
                        400,
                        "private_type",
                        "private_body",
                        true,
                    ))
                })
            })
        })
    });
    assert_eq!(result.unwrap_err().message, "private_body");
    assert_eq!(events.len(), 1);
    let event = events.pop().unwrap();
    let fields = logged_fields(&event);
    assert_eq!(fields["kind"], "remote_write");
    assert_eq!(fields["outcome"], "error");
    assert_eq!(fields["error_status"], 400);
    assert_eq!(fields["attempts"], 1);
    assert_eq!(fields["lookups"], 1);
    assert!(fields["log_queue_us"].is_u64());
    assert!(fields["lookup_us"].as_u64().unwrap() >= 2_000);
    assert_eq!(fields["decode_routes"], 0);
    assert_eq!(fields["primary_dispatches"], 0);
    assert_eq!(fields["metadata_replications"], 0);
    assert_eq!(fields["ticket_verifications"], 0);
    assert_eq!(fields["empty_verifications"], 0);
    assert_eq!(fields["attempt_other_us"], fields["attempt_us"]);
}
