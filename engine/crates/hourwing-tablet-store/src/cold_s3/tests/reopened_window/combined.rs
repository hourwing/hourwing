// SPDX-License-Identifier: Apache-2.0
//! Joint sample and exemplar reads through the reopened pool and loopback S3Objects.

use super::*;
use crate::store_pool::cold_index::window::{batch::ColdBatchLimits, ColdWindowSource};
use hourwing_tablet_contract::CommittedReadView;

const CUT: u64 = 6;

fn append_hot(pool: &mut Pool, seq: u64, series_id: SeriesId, timestamp_ms: i64, trace: &str) {
    let origin = OriginSeq::new(EPOCH, TabletSeq(seq), 0);
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: TabletSeq(seq),
        scope_id: TENANT,
        sub_batch_id: SubBatchId(seq.into()),
        payload_sha256: [seq as u8; 32],
        inline_series_defs: vec![],
        samples: vec![TimedSample {
            series_id,
            timestamp_ms,
            start_timestamp_ms: timestamp_ms - 1,
            value: SampleValue::Float(seq as f64),
            origin,
        }],
        exemplars: vec![TimedExemplar {
            series_id,
            timestamp_ms,
            value: 1.0,
            labels: vec![CanonicalLabel::new("trace_id", trace).unwrap()],
            origin,
        }],
        piggybacked_committed_seq: TabletSeq(seq.min(CUT)),
    };
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
}

// Each expected key is checked on the wire by handle_get. Count response bodies
// separately from the tier's verified bytes, including a rejected last body.
fn get_phase<T>(
    peer: &mut LoopbackS3,
    parts: &[SealedPart],
    last_reply: GetReply<'_>,
    read: impl FnOnce() -> T,
) -> (T, ObjectReads) {
    peer.clear_exchanges();
    let (last, prefix) = parts.split_last().unwrap();
    let done = AtomicBool::new(false);
    let result = thread::scope(|scope| {
        scope.spawn(|| {
            for part in prefix {
                peer.handle_get(&part.key, GetReply::Stored, Some(&done));
            }
            peer.handle_get(&last.key, last_reply, Some(&done));
        });
        let _guard = SetDone(&done);
        read()
    });
    peer.idle();
    let wire = peer.exchanges();
    assert_eq!(wire.len(), parts.len());
    assert!(wire.iter().all(|e| e.method == Get));
    let reads = ObjectReads {
        gets: wire.len() as u64,
        bytes: wire.iter().map(|e| e.body_bytes as u64).sum(),
    };
    (result, reads)
}

#[test]
fn s3_reopened_combined_reads_each_object_once_per_phase_or_rejects_the_entire_batch() {
    let (mut f, _) = ReopenedFixture::archived_and_reopened(0);
    f.tier = f.tier.with_object_stats();
    let request = window_req(TABLET, TENANT, 100, 500, CUT);
    let ids = [SERIES_B, SERIES_A];
    let index = {
        let mut pool = f.pool.lock();
        // L0 replaces A's sample at 500 while both exemplars survive. The
        // last durable frame must not replace B's staged sample or add a trace.
        append_hot(&mut pool, 5, SERIES_A, 500, "l0");
        assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
        append_hot(&mut pool, 6, SERIES_B, 300, "stage");
        append_hot(&mut pool, 7, SERIES_B, 300, "pending");
        let fence = pool.tablet_fence_state(TABLET).unwrap();
        assert_eq!(fence.committed_seq, request.watermark.committed_seq);
        assert_eq!(fence.durable_seq, TabletSeq(7));
        pool.build_cold_window_index(
            ColdL1Scope {
                tablet_id: TABLET,
                scope_id: TENANT,
                watermark: request.watermark,
            },
            LIMITS.index,
        )
        .unwrap()
    };

    // Shared A+B, mixed A, sample-only B. The fourth object is another tenant's.
    let parts = &f.parts[..3];
    let bytes: usize = parts.iter().map(|p| p.bytes.len()).sum();
    let (receipts, recovery) = get_phase(&mut f.peer, parts, GetReply::Stored, || {
        f.catalog
            .iter()
            .filter(|meta| meta.scope_id == TENANT)
            .map(|meta| {
                let receipt = f.tier.recover_receipt(f.root.path(), meta).unwrap();
                (meta.part_id, receipt)
            })
            .collect::<BTreeMap<_, _>>()
    });
    let recovered = f.tier.object_stats().unwrap();
    assert_eq!(recovery.gets, 3);
    assert_eq!(recovery.bytes, bytes as u64);
    assert_eq!(recovered.recovery_gets.attempts, recovery.gets);
    assert_eq!(recovered.recovery_gets.successes, recovery.gets);
    assert_eq!(recovered.recovery_receipts, recovery.gets);
    assert_eq!(recovered.recovery_verified_bytes, recovery.bytes);

    let samples = BTreeMap::from([(SERIES_A, request), (SERIES_B, request)]);
    let wider = window_req(TABLET, TENANT, 0, 600, CUT);
    let exemplars = BTreeMap::from([(SERIES_A, wider), (SERIES_B, wider)]);
    let limits = ColdBatchLimits {
        max_series: ids.len(),
        query: ColdQueryBudget {
            max_examined_parts: 64,
            max_index_blocks: 64,
            max_candidates: 32,
        },
        window: WindowLimits {
            max_backfill_bytes: bytes,
            ..LIMITS.window
        },
    };
    let query = |s, e, budget| {
        index.query_tiered_batch_combined(
            &f.pool,
            s,
            e,
            &ids,
            request,
            ColdWindowSource {
                local_root: f.projection.path(),
                tier: &f.tier,
                receipts: &receipts,
            },
            budget,
        )
    };

    // B is authorized in both columns. Missing A in either must reject even B.
    let only_b = BTreeMap::from([(SERIES_B, request)]);
    let mut short = limits;
    short.window.max_backfill_bytes -= 1;
    for (s, e, budget, reason) in [
        (&only_b, &exemplars, limits, "invalid tiered batch grant"),
        (&samples, &only_b, limits, "invalid tiered exemplar grant"),
        (&samples, &exemplars, short, "L1 window backfill limit"),
    ] {
        assert_eq!(
            query(s, e, budget).unwrap_err(),
            ColdWindowError::from(ContractError::InvalidArgument(reason))
        );
        f.peer.idle();
    }
    let mut quota = limits;
    quota.window.max_series_quota = 1;
    assert_eq!(
        query(&samples, &exemplars, quota).unwrap_err(),
        ColdWindowError::Read(WindowQueryError::SeriesQuotaExceeded {
            scope_id: TENANT,
            query_window: request.range,
            active_series: 2,
            max_series_quota: 1,
        })
    );
    f.peer.idle();
    let before = f.tier.cache_stats().unwrap();
    assert_eq!(before.budget_bytes, 0);
    assert_eq!((before.object_gets, before.fetched_bytes), (0, 0));

    let read = || query(&samples, &exemplars, limits);
    let (result, wire) = get_phase(&mut f.peer, parts, GetReply::Stored, read);
    let batch = result.unwrap();
    assert_eq!(wire, recovery);
    let after = f.tier.cache_stats().unwrap();
    assert_eq!(after.object_gets, wire.gets);
    assert_eq!(after.fetched_bytes, wire.bytes);
    assert_eq!(after.total_hits(), 0);
    assert_eq!(after.resident_bytes, 0);
    assert_eq!(batch.candidates, 5);
    assert_eq!(batch.l1.archive_bindings, parts.len());
    assert_eq!(batch.l1.archived_parts, parts.len());
    assert_eq!(batch.l1.local_parts, 0);
    assert_eq!(batch.l1.backfill_bytes, bytes);
    assert_eq!((batch.l0_samples, batch.l0_exemplars), (1, 1));
    assert_eq!((batch.staging_samples, batch.staging_exemplars), (1, 1));

    let ordinary = f
        .pool
        .lock()
        .open_read_view(TABLET, TENANT, request.watermark)
        .unwrap();
    assert_eq!(ordinary.watermark(), request.watermark);
    assert_eq!(batch.watermark, request.watermark);
    assert_eq!(batch.series.len(), ids.len());
    for ((item, id), counts) in batch.series.iter().zip(ids).zip([(3, 1), (2, 3)]) {
        assert_eq!(item.series_id, id);
        assert_eq!((item.samples.len(), item.exemplars.len()), counts);
        assert_eq!(
            item.samples,
            ordinary.query_series_samples(id, request.range).unwrap()
        );
        assert_eq!(
            item.exemplars,
            ordinary.query_series_exemplars(id, request.range).unwrap()
        );
    }

    // Two good objects and all hot rows are already available at this point.
    let mut bad = parts[2].bytes.clone();
    bad[0] ^= 1;
    let (corrupt, wire) = get_phase(&mut f.peer, parts, GetReply::Raw200(&bad), read);
    assert_eq!(wire, recovery);
    assert_eq!(
        corrupt.unwrap_err(),
        ColdWindowError::from(ContractError::CorruptFormat("invalid cold L1 object"))
    );
    let prefix_bytes = recovery.bytes - bad.len() as u64;
    let rejected = f.tier.cache_stats().unwrap();
    assert_eq!(rejected.verify_failures, 1);
    assert_eq!(rejected.object_gets - after.object_gets, wire.gets);
    assert_eq!(rejected.fetched_bytes - after.fetched_bytes, prefix_bytes);

    let forbidden = GetReply::Status(403, MARKER.as_bytes());
    let (denied, wire) = get_phase(&mut f.peer, parts, forbidden, read);
    assert_eq!(wire.gets, recovery.gets);
    assert_eq!(wire.bytes, prefix_bytes + MARKER.len() as u64);
    match denied.unwrap_err() {
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(msg))) => {
            assert!(msg.contains("HTTP status 403"));
            assert!(!msg.contains(MARKER));
        }
        other => panic!("expected a failed final GET, got {other:?}"),
    }
    let failed = f.tier.cache_stats().unwrap();
    assert_eq!(failed.get_failures, 1);
    assert_eq!(failed.object_gets - rejected.object_gets, wire.gets);
    assert_eq!(failed.fetched_bytes - rejected.fetched_bytes, prefix_bytes);
    assert_eq!(f.tier.object_stats().unwrap(), recovered);
    assert_eq!(f.tier.cached_bytes(), 0);
    f.assert_originals_intact();
}
