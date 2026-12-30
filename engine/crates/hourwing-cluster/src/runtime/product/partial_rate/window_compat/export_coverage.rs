// SPDX-License-Identifier: Apache-2.0
//! Drive ordinary READ through the stateless gateway with real disk-backed peers.

use super::*;
use crate::http_server::handle_http_request;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, StatusCode};

const EXPORT: &str = "/api/v1/export?match%5B%5D=online_total";

async fn export(gateway: Arc<ClusterRuntime>, uri: &str) -> (StatusCode, Bytes) {
    let req = Request::get(uri).body(Full::new(Bytes::new())).unwrap();
    let res = handle_http_request(gateway, req).await;
    (
        res.status(),
        res.into_body().collect().await.unwrap().to_bytes(),
    )
}

fn refused(case: &str, (status, body): (StatusCode, Bytes)) {
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{case}: {body:?}");
    assert_eq!(
        body, "committed read RPC: read committed coverage unavailable",
        "{case}"
    );
}

fn complete((status, body): (StatusCode, Bytes), expected: &[serde_json::Value]) {
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let mut rows: Vec<serde_json::Value> = std::str::from_utf8(&body)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows.sort_by(|a, b| {
        a["metric"]["pod"]
            .as_str()
            .cmp(&b["metric"]["pod"].as_str())
    });
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn export_requires_current_epoch_committed_prefix_and_complete_history() {
    let cluster = MixedWindowCluster::start().await;
    let gateway = cluster.open_fresh_gateway();
    let t = 1_000_000_i64;
    let mut expected = Vec::new();
    let mut batch = |tablet, prefix, value| {
        let mut data = DatasetBuilder::new(&cluster.specs, &cluster.subset);
        data.add_series_on_tablet(
            tablet,
            "online_total",
            &[],
            prefix,
            &[(t, value), (t + 1000, value + 1.0)],
        );
        expected.push(json!({
            "metric": {"__name__": "online_total", "pod": data.used_pods.first().unwrap()},
            "timestamps": [t, t + 1000], "values": [value, value + 1.0]
        }));
        data.raw_write
    };
    // T3 already has confirmed data. Never return it as a partial success if T1 cannot serve.
    cluster.ingest(batch(TabletId(3), "a", 3.5)).await;
    let payload = batch(TabletId(1), "b", 1.5);
    let (hold, mut held) = tokio::sync::mpsc::channel(1);
    cluster.set_behaviors(PeerBehavior::NewNode, PeerBehavior::HoldReplicaAck(hold));
    let write = Request::post("/api/v1/write")
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(snappy_compress(&payload))))
        .unwrap();
    let mut writer = tokio::spawn(handle_http_request(gateway.clone(), write));
    let resume = tokio::select! {
        signal = held.recv() => signal.unwrap(),
        result = &mut writer => panic!("write finished before replica receipt: {result:?}"),
    };
    cluster.heartbeat().await;
    let tablet = TabletId(1);
    for (peer, committed) in [
        (&cluster.node1, TabletSeq::ZERO),
        (&cluster.node2, TabletSeq::FIRST),
    ] {
        let pool = peer.product_node().unwrap().1.pool.read();
        let fence = pool.tablet_fence_state(tablet).unwrap();
        assert_eq!(
            (fence.durable_seq, fence.committed_seq),
            (TabletSeq::FIRST, committed)
        );
    }
    let during_commit = export(gateway.clone(), EXPORT).await;
    resume.send(()).unwrap();
    let response = writer.await.unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT, "{response:?}");
    refused("secondary ahead of primary commit", during_commit);
    cluster.heartbeat().await;
    complete(export(gateway.clone(), EXPORT).await, &expected);

    // Hold only the gateway's already-built snapshot. Both disks and the receiver's
    // route move to epoch 2 without changing the owner, history or committed prefix.
    let (entered, wait) = mpsc::channel();
    *cluster.control.pause_next_routing_reply.lock() = Some(entered);
    let stale = tokio::spawn(export(gateway.clone(), EXPORT));
    let release = tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .unwrap();
    for peer in [&cluster.node1, &cluster.node2] {
        let (id, node) = peer.product_node().unwrap();
        let mut pool = node.pool.write();
        pool.advance_incumbent_epoch(tablet, Epoch(2)).unwrap();
        let cov = pool.tablet_coverage(tablet).unwrap().clone();
        drop(pool);
        cluster.control.sync_replica_state(
            cov.scope_group,
            tablet,
            id,
            cov.epoch,
            cov.committed_seq,
            cov,
        );
    }
    cluster.heartbeat().await;
    release.send(()).unwrap();
    refused("old gateway epoch", stale.await.unwrap());
    complete(export(gateway.clone(), EXPORT).await, &expected);

    // T4 has no matching rows. Its heartbeat reports the cut but the disk still
    // owes an older time range. Only an export outside that range can succeed.
    let spec = &cluster.specs[3];
    let gap = CoverageManifest::new_enrolling_with_backfill(
        spec.scope_group,
        spec.tablet_id,
        spec.slot_range,
        spec.epoch,
        TabletSeq::FIRST,
        Some(TimeRange::inclusive(t - 1000, t - 1).unwrap()),
        spec.secondary.unwrap(),
    )
    .unwrap();
    cluster
        .node2
        .product_node()
        .unwrap()
        .1
        .pool
        .write()
        .register_tablet(TabletRegistration::standard(
            spec.scope_group,
            spec.tablet_id,
            spec.slot_range,
            spec.epoch,
            TabletRole::Primary,
            gap,
        ))
        .unwrap();
    cluster.heartbeat().await;
    refused("pending history", export(gateway.clone(), EXPORT).await);
    complete(
        export(gateway, &format!("{EXPORT}&start={}", t / 1000)).await,
        &expected,
    );
}
