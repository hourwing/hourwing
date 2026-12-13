// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::http_server::ClusterHttpApp;
use bytes::Bytes;
use http_body_util::Full;
use hyper::{Request, StatusCode};
use std::sync::atomic::AtomicBool;

// The routing view can remain healthy even when the heartbeat response denies a grant.
struct TestPlane {
    inner: LocalControlPlane,
    deny: AtomicBool,
    cap_ns: AtomicU64,
    on_publish: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl ControlPlaneService for TestPlane {
    fn routing_snapshot(
        &self,
        now: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        self.inner.routing_snapshot(now)
    }
    fn ensure_route_key(&self, key: &RouteKey) -> Result<ScopeId, ControlPlaneError> {
        self.inner.ensure_route_key(key)
    }
    fn set_node_membership(&self, node: NodeId, healthy: bool) -> Result<u64, ControlPlaneError> {
        self.inner.set_node_membership(node, healthy)
    }
    fn set_scope_quota(
        &self,
        scope: ScopeId,
        limits: QuotaLimits,
    ) -> Result<u64, ControlPlaneError> {
        self.inner.set_scope_quota(scope, limits)
    }
    fn promote_scope_to_dedicated(
        &self,
        scope: ScopeId,
        group: ScopeGroupId,
        ts: i64,
        specs: Vec<InitialTabletSpec>,
    ) -> Result<u64, ControlPlaneError> {
        self.inner
            .promote_scope_to_dedicated(scope, group, ts, specs)
    }
    fn record_coverage_milestone(
        &self,
        milestone: CoverageMilestone,
    ) -> Result<u64, ControlPlaneError> {
        self.inner.record_coverage_milestone(milestone)
    }
    fn process_heartbeat_in_memory(
        &self,
        node: NodeId,
        sent: MonoInstant,
        received: MonoInstant,
        wms: &[ReplicaWatermark],
    ) -> Result<HeartbeatLeaseGrant, ControlPlaneError> {
        let mut grant = self
            .inner
            .process_heartbeat_in_memory(node, sent, received, wms)?;
        if self.deny.load(Ordering::SeqCst) {
            grant.leader_quorum_valid = false;
            grant.granted_local_lease_ns = 0;
            grant.granted_tablets.clear();
        } else {
            grant.granted_local_lease_ns = grant
                .granted_local_lease_ns
                .min(self.cap_ns.load(Ordering::SeqCst));
        }
        if wms.iter().any(|wm| wm.committed > 0) {
            if let Some(action) = self.on_publish.lock().take() {
                action();
            }
        }
        Ok(grant)
    }
    fn confirm_lease_revoked(
        &self,
        node: NodeId,
        tid: TabletId,
        epoch: Epoch,
        at: MonoInstant,
    ) -> Result<(), ControlPlaneError> {
        self.inner.confirm_lease_revoked(node, tid, epoch, at)
    }
    fn committed_raft_mutation_count(&self) -> u64 {
        self.inner.committed_raft_mutation_count()
    }
}

fn open(nodes: usize, denied: bool) -> (tempfile::TempDir, Arc<TestPlane>, Arc<ClusterHttpApp>) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.node_count = nodes;
    cfg.tablet_count = 1;
    let ids: Vec<_> = (1..=nodes).map(|i| NodeId(i as u64)).collect();
    let specs = build_uniform_shared_specs(nodes, 1).unwrap();
    let cp = Arc::new(TestPlane {
        inner: LocalControlPlane::new(&ids, &specs, &[], LeaseTimingConfig::default()).unwrap(),
        deny: AtomicBool::new(denied),
        cap_ns: AtomicU64::new(u64::MAX),
        on_publish: Mutex::new(None),
    });
    let runtime = ClusterRuntime::open_with_control_plane(cfg, cp.clone()).unwrap();
    (dir, cp, ClusterHttpApp::new(runtime))
}

async fn write(app: &Arc<ClusterHttpApp>) -> StatusCode {
    let mut pb = Vec::new();
    hourwing_remote::encode_series(
        &mut pb,
        &[(b"__name__", b"lease_metric")],
        &[hourwing_remote::Sample {
            timestamp: 1000,
            value: 1.0,
        }],
    );
    let request = Request::post("/api/v1/write")
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(snappy_compress(&pb))))
        .unwrap();
    app.clone().handle(request).await.status()
}

fn durable(app: &ClusterHttpApp, node: u64) -> TabletSeq {
    app.runtime().nodes[&NodeId(node)]
        .pool
        .read()
        .tablet_fence_state(TabletId(1))
        .unwrap()
        .durable_seq
}

#[tokio::test]
async fn cold_start_denied_grant_rejects_http_write_before_wal() {
    let (_dir, _cp, app) = open(1, true);
    assert_eq!(write(&app).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(durable(&app, 1), TabletSeq::ZERO);
    let leases = app.runtime().nodes[&NodeId(1)].leases.read();
    assert!(leases
        .get(&TabletId(1))
        .and_then(|lease| lease.expires_at())
        .is_none());
}

#[tokio::test]
async fn expired_http_write_needs_a_new_grant_on_rf1_and_rf2() {
    for nodes in [1, 2] {
        let (_dir, cp, app) = open(nodes, false);
        let mutations = cp.committed_raft_mutation_count();
        app.runtime()
            .clock
            .floor_ns
            .store(1_000_000_000_000, Ordering::SeqCst);
        cp.deny.store(true, Ordering::SeqCst);
        assert_eq!(write(&app).await, StatusCode::SERVICE_UNAVAILABLE);
        for node in 1..=nodes {
            assert_eq!(durable(&app, node as u64), TabletSeq::ZERO);
        }
        cp.deny.store(false, Ordering::SeqCst);
        assert_eq!(write(&app).await, StatusCode::NO_CONTENT);
        assert_eq!(write(&app).await, StatusCode::NO_CONTENT);
        for node in 1..=nodes {
            assert_eq!(durable(&app, node as u64), TabletSeq(1));
        }
        assert_eq!(cp.committed_raft_mutation_count(), mutations);
    }
}

#[tokio::test]
async fn http_write_and_deduplicated_retry_check_original_deadline_before_ack() {
    let (_dir, cp, app) = open(2, false);
    let clock = &app.runtime().clock;
    let cap = 100_000_000;
    cp.cap_ns.store(cap, Ordering::SeqCst);
    for attempt in 1..=2 {
        // Expire the previous lease but keep both attempts inside the 10-minute retry window.
        let start = attempt * 10_000_000_000;
        clock.floor_ns.store(start, Ordering::SeqCst);
        let clock = clock.clone();
        *cp.on_publish.lock() = Some(Box::new(move || {
            clock.floor_ns.store(start + cap, Ordering::SeqCst);
        }));
        assert_eq!(write(&app).await, StatusCode::SERVICE_UNAVAILABLE);
        assert!(cp.on_publish.lock().is_none());
        assert_eq!(durable(&app, 1), TabletSeq(1));
        assert_eq!(durable(&app, 2), TabletSeq(1));
    }
    assert_eq!(write(&app).await, StatusCode::NO_CONTENT);
    assert_eq!(durable(&app, 1), TabletSeq(1));
}

#[tokio::test]
async fn node_heartbeat_does_not_regrant_a_revoked_tablet() {
    let (_dir, cp, app) = open(1, false);
    cp.confirm_lease_revoked(NodeId(1), TabletId(1), Epoch(1), app.runtime().clock.now())
        .unwrap();
    assert_eq!(write(&app).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(durable(&app, 1), TabletSeq::ZERO);
}

#[tokio::test]
async fn http_write_rechecks_primary_membership_before_ack() {
    let (_dir, cp, app) = open(2, false);
    let plane = cp.clone();
    *cp.on_publish.lock() = Some(Box::new(move || {
        plane.set_node_membership(NodeId(1), false).unwrap();
    }));
    assert_eq!(write(&app).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(durable(&app, 2), TabletSeq(1));
}

#[tokio::test]
async fn http_write_rechecks_local_primary_epoch_before_ack() {
    let (_dir, cp, app) = open(1, false);
    let node = app.runtime().nodes[&NodeId(1)].clone();
    *cp.on_publish.lock() = Some(Box::new(move || {
        node.pool
            .write()
            .advance_incumbent_epoch(TabletId(1), Epoch(2))
            .unwrap();
    }));
    assert_eq!(write(&app).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(durable(&app, 1), TabletSeq(1));
    assert_eq!(write(&app).await, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn sample_query_waits_for_first_grant_on_rf1_and_rf2() {
    for nodes in [1, 2] {
        let (_dir, cp, app) = open(nodes, true);
        let mutations = cp.committed_raft_mutation_count();
        for (denied, expected) in [
            (true, StatusCode::SERVICE_UNAVAILABLE),
            (false, StatusCode::OK),
        ] {
            cp.deny.store(denied, Ordering::SeqCst);
            let request = Request::get("/api/v1/query?query=lease_metric&time=1")
                .body(Full::new(Bytes::new()))
                .unwrap();
            assert_eq!(app.clone().handle(request).await.status(), expected);
        }
        assert_eq!(cp.committed_raft_mutation_count(), mutations);
    }
}

#[test]
fn storage_renewal_preserves_revocation_and_reply_time_bound() {
    let (_dir, cp, app) = open(2, false);
    let rt = app.runtime();
    let node = &rt.nodes[&NodeId(1)];
    let tid = TabletId(1);
    let clock = hourwing_tablet_contract::SimClock::new(50_000_000_000);
    let renew = || {
        node.renew_primary_leases(
            cp.as_ref(),
            NodeId(1),
            &clock,
            || {
                assert!(node.renewal.try_lock().is_none());
                Vec::new()
            },
            [(ScopeGroupId::SHARED, tid)].into_iter(),
        )
    };
    cp.cap_ns.store(100, Ordering::SeqCst);
    renew().unwrap();
    let first = node.leases.read()[&tid]
        .check_before_read(Epoch(1), TabletSeq::ZERO, None, &clock)
        .unwrap();
    assert_eq!(first.deadline, clock.now().saturating_add_ns(100));
    cp.cap_ns.store(40, Ordering::SeqCst);
    renew().unwrap();
    assert_eq!(
        node.leases.read()[&tid].expires_at(),
        Some(clock.now().saturating_add_ns(40))
    );
    node.leases.write().get_mut(&tid).unwrap().revoke(Epoch(1));
    assert!(renew().is_err());
    assert!(node.leases.read()[&tid]
        .check_before_return(&first, &clock)
        .is_err());
}

#[test]
fn pinned_read_return_requires_current_authority() {
    let (_dir, cp, app) = open(2, false);
    let rt = app.runtime();
    let node = NodeId(1);
    let tid = TabletId(1);
    let epoch = Epoch(1);
    let ticket = rt.nodes[&node].leases.read()[&tid]
        .check_before_read(epoch, TabletSeq::ZERO, None, rt.clock.as_ref())
        .unwrap();
    let tickets = [PinnedReadTicket::Local(node, ticket)];
    let mutations = cp.committed_raft_mutation_count();
    rt.verify_tickets_before_return(&tickets).unwrap();
    cp.confirm_lease_revoked(node, tid, epoch, rt.clock.now())
        .unwrap();
    assert!(rt.verify_tickets_before_return(&tickets).is_err());
    assert_eq!(cp.committed_raft_mutation_count(), mutations);
}

#[tokio::test]
async fn retry_cannot_confirm_http_wal_durable_only_on_the_primary() {
    let (_dir, _cp, app) = open(2, false);
    let tid = TabletId(1);
    app.runtime().nodes[&NodeId(2)]
        .pool
        .write()
        .mark_retained_source(tid, None)
        .unwrap();
    for _ in 0..2 {
        assert_eq!(write(&app).await, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(durable(&app, 1), TabletSeq::FIRST);
        assert_eq!(durable(&app, 2), TabletSeq::ZERO);
        for nid in [NodeId(1), NodeId(2)] {
            assert_eq!(
                app.runtime().nodes[&nid]
                    .pool
                    .read()
                    .tablet_fence_state(tid)
                    .unwrap()
                    .committed_seq,
                TabletSeq::ZERO
            );
        }
    }
}

#[test]
fn lease_renewal_completes_without_acquiring_pool_lock() {
    let (_dir, _cp, app) = open(2, false);
    let rt = app.runtime().clone();
    let node = rt.nodes[&NodeId(1)].clone();
    // Hold the exclusive pool write lock while renewing node leases from another thread.
    let _exclusive_pool_guard = node.pool.write();
    let started = std::time::Instant::now();
    let (tx, rx) = std::sync::mpsc::channel();
    let rt_worker = rt.clone();
    let node_worker = node.clone();
    let handle = std::thread::spawn(move || {
        let res = rt_worker.renew_node_leases(NodeId(1), &node_worker);
        let _ = tx.send(res.map(|_| ()));
    });
    let result = rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("renew_node_leases must not block on held pool write lock");
    assert!(
        result.is_ok(),
        "lease renewal should succeed from fence snapshot: {result:?}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_millis(200),
        "lease renewal unexpectedly slow: {:?}",
        started.elapsed()
    );
    drop(_exclusive_pool_guard);
    handle.join().unwrap();
}

#[test]
fn concurrent_readers_share_pool_and_lease_read_locks_in_parallel() {
    let (_dir, _cp, app) = open(2, false);
    let rt = app.runtime().clone();
    let node = rt.nodes[&NodeId(1)].clone();
    let tid = TabletId(1);
    let ticket = node.leases.read()[&tid]
        .check_before_read(Epoch(1), TabletSeq::ZERO, None, rt.clock.as_ref())
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    std::thread::scope(|scope| {
        for _ in 0..2 {
            let node = node.clone();
            let rt = rt.clone();
            let barrier = barrier.clone();
            scope.spawn(move || {
                let pool = node.pool.read();
                let fence = node
                    .check_primary_ticket(&pool, &ticket, rt.clock.as_ref())
                    .expect("concurrent reader ticket valid");
                assert_eq!(fence.tablet_id, tid);
                // Both threads must hold `pool.read()` simultaneously to pass the barrier.
                barrier.wait();
            });
        }
    });
}
