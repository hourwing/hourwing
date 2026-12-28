// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::runtime::{decode_and_route_write, CLUSTER_META_TMP_FILENAME, OTLP_CHUNK_BYTES};
use hourwing_tablet_contract::ScopeId;

fn primary(mut config: ClusterRuntimeConfig) -> Arc<ClusterRuntime> {
    config.node_count = 1;
    let peers = BTreeMap::from([(1, SocketAddr::from(([127, 0, 0, 1], 0)))]);
    open(config, PeerRpc::for_test(1, Arc::new(peers)))
}

#[test]
fn malformed_and_ingress_quota_failures_end_before_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = ClusterRuntimeConfig::new(dir.path());
    config.tablet_count = 1;
    config.quota_limits.write_samples_burst = 0;
    let rt = primary(config);
    for (raw, status) in [(vec![0x0a], 400), (series("private_quota"), 429)] {
        let (result, event) = sample(|| ingest(&rt, &raw));
        assert_eq!(result.unwrap_err().status_code, status);
        assert_eq!(event.error_status, status);
        assert_eq!(event.stages.decode_route.calls, 1);
        assert_eq!(event.stages.primary_dispatch.calls, 0);
        assert_eq!(event.stages.metadata_replication.calls, 0);
        assert_eq!(event.stages.ticket_verify.calls, 0);
        assert_eq!(event.stages.empty_verifications, 0);
    }
    assert_eq!(rt.metrics_snapshot().samples_ingested, 0);
}

// One series per reachable tablet. Use the actual router instead of assuming
// particular metric names land on different shards.
fn by_tablet(rt: &ClusterRuntime) -> BTreeMap<TabletId, Vec<u8>> {
    let snapshot = rt.refresh_snapshot().unwrap();
    let mut batches = BTreeMap::new();
    for n in 0..128 {
        let raw = series(&format!("private_metric_{n}"));
        let plan = decode_and_route_write(
            WriteProtocol::V1,
            &raw,
            &raw,
            ScopeId::DEFAULT,
            false,
            &snapshot,
            None,
        )
        .unwrap();
        batches
            .entry(plan.tablet_batches[0].tablet_id)
            .or_insert(raw);
        if batches.len() == 4 {
            break;
        }
    }
    assert_eq!(batches.len(), 4);
    batches
}

#[test]
fn primary_quota_verifies_only_the_written_subset_before_returning_429() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = ClusterRuntimeConfig::new(dir.path());
    // Four equally sized reachable macro-segments. Only the first tablet
    // gets a new-series token, so the other three have no receipt.
    config.tablet_count = 32;
    config.quota_limits.new_series_burst = 1;
    config.quota_limits.max_new_series_per_hour = 0;
    let rt = primary(config);
    let batches = by_tablet(&rt);
    let mut raw: Vec<u8> = batches.values().flatten().copied().collect();
    raw.extend_from_slice(METADATA);
    let (result, event) = sample(|| ingest(&rt, &raw));
    let error = result.unwrap_err();
    assert_eq!(error.status_code, 429);
    assert_eq!((error.written.floats, error.rejected.floats), (1, 3));
    assert_eq!(rt.metrics_snapshot().samples_ingested, 1);
    assert!(rt.local_metadata(ScopeId::DEFAULT, None).is_empty());
    let fields = logged_fields(&event);
    assert_eq!(fields["error_status"], 429);
    assert_eq!(fields["decode_routes"], 1);
    assert_eq!(fields["primary_dispatches"], 1);
    assert_eq!(fields["primary_fanouts"], 0);
    assert_eq!(fields["metadata_replications"], 0);
    assert_eq!(fields["ticket_verifications"], 1);
    assert_eq!(fields["tickets_presented"], 1);
    assert_eq!(fields["local_verifications"], 0);
    assert_eq!(fields["empty_verifications"], 0);
    assert_eq!(fields["verify_failures"], 0);

    let rejected = batches.last_key_value().unwrap().1;
    let (result, event) = sample(|| ingest(&rt, rejected));
    let error = result.unwrap_err();
    assert_eq!((error.status_code, error.written.floats), (429, 0));
    assert_eq!(event.stages.primary_dispatch.calls, 1);
    assert_eq!(event.stages.empty_verifications, 1);
    assert_eq!(event.stages.ticket_verify.calls, 0);
    assert_eq!(event.stages.tickets_presented, 0);
    assert_eq!(rt.metrics_snapshot().samples_ingested, 1);
}

#[test]
fn parallel_primary_failures_record_one_dispatch_and_no_confirmation() {
    let mut config = ClusterRuntimeConfig::new("unused");
    config.node_count = 32;
    config.tablet_count = 32;
    // Each tablet has a different primary. The empty directory makes every
    // real fanout leg fail before opening a connection.
    let rpc = PeerRpc::for_test(
        GATEWAY_SENDER_ID,
        Arc::new(BTreeMap::<u64, SocketAddr>::new()),
    );
    let rt = open(config, rpc);
    let raw: Vec<u8> = by_tablet(&rt).into_values().flatten().collect();
    let (result, event) = sample(|| ingest(&rt, &raw));
    let error = result.unwrap_err();
    assert_eq!(error.status_code, 503);
    assert!(error.message.contains("unknown peer"));
    assert_eq!(event.stages.stop, RetryStop::Stable);
    assert_eq!(event.stages.attempts, 1);
    assert_eq!(event.stages.primary_dispatch.calls, 1);
    assert_eq!(event.stages.primary_fanouts, 1);
    assert_eq!(event.stages.ticket_verify.calls, 0);
    assert_eq!(event.stages.empty_verifications, 0);
}

// Remote Write 1.0 field 3, gauge family "cpu".
const METADATA: &[u8] = b"\x1a\x07\x08\x02\x12\x03cpu";

#[test]
fn metadata_failure_precedes_confirmation_and_replay_checks_the_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = ClusterRuntimeConfig::new(dir.path());
    config.tablet_count = 1;
    let rt = primary(config);
    let mut raw = series("cpu");
    raw.extend_from_slice(METADATA);
    // A directory in place of the temporary file makes the local quorum
    // fail after storage has returned a ticket, without changing permissions.
    let tmp = dir.path().join(CLUSTER_META_TMP_FILENAME);
    std::fs::create_dir(&tmp).unwrap();
    let (result, event) = sample(|| ingest(&rt, &raw));
    let error = result.unwrap_err();
    assert_eq!(error.status_code, 503);
    assert_eq!(error.message, "metric metadata quorum unavailable");
    assert_eq!(error.written, WriteSummary::default());
    assert_eq!(event.stages.primary_dispatch.calls, 1);
    assert_eq!(event.stages.metadata_replication.calls, 1);
    assert_eq!(event.stages.ticket_verify.calls, 0);
    assert_eq!(event.stages.empty_verifications, 0);
    assert_eq!(rt.metrics_snapshot().samples_ingested, 0);

    std::fs::remove_dir(tmp).unwrap();
    let (result, event) = sample(|| ingest(&rt, &raw));
    assert_eq!(result.unwrap().floats, 1);
    let fields = logged_fields(&event);
    assert_eq!(fields["metadata_replications"], 1);
    assert_eq!(fields["ticket_verifications"], 1);
    assert_eq!(fields["tickets_presented"], 1);
    assert_eq!(fields["verify_failures"], 0);
    assert!(rt
        .local_metadata(ScopeId::DEFAULT, None)
        .contains_key("cpu"));
    assert_eq!(rt.metrics_snapshot().samples_ingested, 1);
    let pool = rt.nodes[&NodeId(1)].pool.read();
    assert_eq!(
        pool.tablet_fence_state(TabletId(1)).unwrap().committed_seq,
        TabletSeq::FIRST
    );
}

#[test]
fn verification_failure_keeps_the_actual_ticket_count_and_original_error() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = ClusterRuntimeConfig::new(dir.path());
    config.tablet_count = 1;
    let rt = primary(config);
    let raw = series("private_ticket");
    let plan = decode_and_route_write(
        WriteProtocol::V1,
        &raw,
        &raw,
        ScopeId::DEFAULT,
        false,
        &rt.refresh_snapshot().unwrap(),
        None,
    )
    .unwrap();
    let (tickets, quota) = rt.product_write(NodeId(1), plan.tablet_batches).unwrap();
    assert!(quota.is_none());
    assert_eq!(tickets.len(), 1);
    rt.verify_tickets_before_return(&tickets).unwrap();
    // Lose placement between the storage receipt and final check. Exercise
    // the actual verifier without a race against the primary worker.
    rt.control_plane
        .set_node_membership(NodeId(1), false)
        .unwrap();
    let (result, event) = sample(|| {
        WriteTiming::observe(WriteKind::Remote, |timing| {
            timing.measure(Phase::Attempt, |timing| {
                timing.verify(tickets.len(), false, || {
                    rt.verify_tickets_before_return(&tickets)
                })
            })
        })
    });
    let error = result.unwrap_err();
    assert_eq!(error.status_code, 503);
    assert_eq!(error.message, "read primary placement changed");
    let fields = logged_fields(&event);
    assert_eq!(fields["ticket_verifications"], 1);
    assert_eq!(fields["tickets_presented"], 1);
    assert_eq!(fields["verify_failures"], 1);
    assert_eq!(fields["empty_verifications"], 0);
}

#[test]
fn otlp_chunks_share_one_summary_and_only_admitted_metadata_is_replicated() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = ClusterRuntimeConfig::new(dir.path());
    config.tablet_count = 1;
    let rt = primary(config);
    let gauge = |name: &'static str| otlp::Metric {
        name: name.into(),
        data: otlp::Data::Gauge(vec![otlp::NumberPoint {
            time_unix_nano: 1_000_000_000,
            value: otlp::Number::Int(1),
            ..Default::default()
        }]),
        ..Default::default()
    };
    // Force a chunk boundary with only two samples. Oversized help is
    // dropped by MetadataUpdates, while the next family's record fits.
    let mut first = gauge("private_first");
    first.description = "x".repeat(OTLP_CHUNK_BYTES).into();
    let request = otlp::Request {
        resource_metrics: vec![otlp::ResourceMetrics {
            scope_metrics: vec![otlp::ScopeMetrics {
                metrics: vec![first, gauge("private_second")],
            }],
            ..Default::default()
        }],
    };
    let (result, event) = sample(|| rt.ingest_otlp("/otlp/v1/metrics", &[], &request));
    assert_eq!(result.unwrap().1.floats, 2);
    let fields = logged_fields(&event);
    assert_eq!(fields["kind"], "otlp_write");
    assert_eq!(fields["lookups"], 2);
    assert_eq!(fields["attempts"], 2);
    assert_eq!(fields["decode_routes"], 2);
    assert_eq!(fields["primary_dispatches"], 2);
    assert_eq!(fields["metadata_replications"], 1);
    assert_eq!(fields["ticket_verifications"], 2);
    assert_eq!(fields["tickets_presented"], 2);
    assert_eq!(fields["backoffs"], 0);
}
