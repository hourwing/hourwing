// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::demo::links::watch::Limits;
use crate::demo::observed_batch::{
    export, replay_observed, watch_grant, FLOW_GRANT, OBSERVATIONS, POD_WATCH, SERVICE_WATCH,
};

// Keep each fixture's original bytes, including deliberately duplicated keys.
fn array(rows: &[&[u8]]) -> Vec<u8> {
    let bodies: Vec<_> = rows
        .iter()
        .map(|row| std::str::from_utf8(&row[1..row.len() - 1]).unwrap())
        .collect();
    format!("[{}]", bodies.join(",")).into_bytes()
}

#[test]
fn capture_keeps_every_position_and_matches_batched_watch_evidence_through_expiry() {
    let capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    replay_observed(&mut pool).unwrap();
    let grant = watch_grant(false).unwrap();
    let [early, replay, late] = OBSERVATIONS;
    // A different ID at the same instant shares the metric query, but keeps
    // its own observation. Neither time order nor ID order is input order.
    let other = std::str::from_utf8(late)
        .unwrap()
        .replace("obs-svc-b-30", "another-id");
    let rows = [late, early, late, other.as_bytes(), replay, late];
    let bytes = array(&rows);
    let exact = Budget {
        max_queries: 2,
        links: LinkBudget {
            max_samples: 2,
            max_links: 6,
            ..MAX.links
        },
        ..MAX
    };
    for (ms, late_status, early_status) in [
        (32, "recent", "unknown_membership_continuity"),
        (1016, "unknown_membership_continuity", "expired"),
        (1030, "expired", "expired"),
    ] {
        let batch = links
            .observed_as_of(ms, 1)
            .resolve_capture(&grant, FLOW_GRANT, &pool, &bytes, Signals::Both, exact)
            .unwrap();
        assert_eq!(
            batch,
            links
                .observed_as_of(ms, 1)
                .resolve_batch(&grant, FLOW_GRANT, &pool, &rows, Signals::Both, exact)
                .unwrap()
        );
        assert_eq!(batch.entries.len(), 3);
        assert_eq!(
            batch.watermark,
            ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
        );
        for (entry, (indices, ts, status)) in batch.entries.iter().zip([
            (vec![0, 2, 5], 30, late_status),
            (vec![1, 4], 16, early_status),
            (vec![3], 30, late_status),
        ]) {
            assert_eq!(entry.source_indices, indices);
            let observation = &entry.observation;
            assert_eq!(
                serde_json::to_value(&observation.recency.status).unwrap(),
                status
            );
            assert_eq!(observation.recency.expires_at_ms, ts + 1000);
            assert_eq!(observation.historical.watermark, batch.watermark);
            for condition in &observation.historical.conditions {
                assert_eq!(condition.link.window, range(ts, ts + 1));
                assert_eq!(condition.link.confirmed_by.timestamp_ms, ts);
            }
        }
        let printed = serde_json::to_string(&batch).unwrap();
        for private in [
            "event_id",
            "obs-svc-",
            "another-id",
            "export-a",
            "caller",
            "instance",
            "192.0.2.",
            "10.96.",
            "slice-",
            "http_requests_total",
            "://",
        ] {
            assert!(!printed.contains(private), "{private}");
        }
    }
    for low in [
        Budget {
            max_queries: 1,
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_links: 5,
                ..exact.links
            },
            ..exact
        },
    ] {
        assert_eq!(
            links.observed_as_of(32, 1).resolve_capture(
                &grant,
                FLOW_GRANT,
                &pool,
                &bytes,
                Signals::Both,
                low
            ),
            Err(LinkError::Budget)
        );
    }
    assert_eq!(
        links.observed_as_of(32, 1).resolve_batch(
            &grant,
            FLOW_GRANT,
            &pool,
            &[&bytes],
            Signals::Both,
            MAX
        ),
        Err(LinkError::InvalidInput)
    );
}

#[test]
fn capture_rejects_the_whole_array_on_a_bad_last_row() {
    let capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    replay_observed(&mut pool).unwrap();
    let auth = watch_grant(false).unwrap();
    let revoked = watch_grant(true).unwrap();
    let [early, replay, late] = OBSERVATIONS;
    let read = |grant: &Grant<'_>, bytes: &[u8]| {
        links.observed_as_of(1030, 1).resolve_capture(
            grant,
            FLOW_GRANT,
            &pool,
            bytes,
            Signals::Both,
            MAX,
        )
    };
    assert!(read(&revoked, &array(&[early, replay])).is_ok());
    assert_eq!(
        read(&revoked, &array(&OBSERVATIONS)),
        Err(LinkError::Forbidden)
    );
    let [row]: [Value; 1] = serde_json::from_slice(late).unwrap();
    for (field, value, expected) in [
        ("event_id", json!("obs-svc-a-16"), LinkError::Unknown),
        ("source", json!("export-b"), LinkError::Forbidden),
        ("backend", Value::Null, LinkError::Unknown),
        ("service", Value::Null, LinkError::Unknown),
        // Valid Watch placement, no committed point between 30 and 32.
        ("at_ms", json!(31), LinkError::Unknown),
        ("extra", json!(true), LinkError::InvalidInput),
    ] {
        let mut bad = row.clone();
        bad[field] = value;
        assert_eq!(
            read(&auth, &array(&[early, &one(bad)])),
            Err(expected),
            "{field}"
        );
    }
    // A permissive object decoder would keep only the valid second value.
    for (key, duplicate) in [
        (r#""source":"#, r#""source":"wrong","source":"#),
        (r#""pod_uid":"#, r#""pod_uid":"wrong","pod_uid":"#),
    ] {
        let bad = std::str::from_utf8(late)
            .unwrap()
            .replacen(key, duplicate, 1);
        assert_eq!(
            read(&auth, &array(&[early, bad.as_bytes()])),
            Err(LinkError::InvalidInput)
        );
    }
    for invalid in [b"[]".as_slice(), b"{}", b"[null]", b"[] []"] {
        assert_eq!(read(&auth, invalid), Err(LinkError::InvalidInput));
    }
}

#[test]
fn capture_counts_original_bytes_and_replays_against_one_budget() {
    // Four slices reference one Pod in the first generation. The second
    // generation keeps the original single slice.
    let mut services: Value = serde_json::from_slice(SERVICE_WATCH).unwrap();
    let slices = services[0]["endpoint_slices"]["list"]["items"]
        .as_array_mut()
        .unwrap();
    for uid in ["slice-c", "slice-d", "slice-e"] {
        let mut copy = slices[0].clone();
        copy["metadata"]["uid"] = json!(uid);
        copy["metadata"]["name"] = json!(uid);
        slices.push(copy);
    }
    let source = FlowGrant {
        slices: &["slice-a", "slice-b", "slice-c", "slice-d", "slice-e"],
        ..FLOW_GRANT
    };
    let services = serde_json::to_vec(&services).unwrap();
    let capture = Capture::import_watch(export(&services), export(POD_WATCH), Limits::MAX).unwrap();
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, mut pool) = setup();
    replay_observed(&mut pool).unwrap();
    let auth = watch_grant(false).unwrap();
    let read = |bytes: &[u8], budget| {
        links.observed_as_of(32, 1).resolve_capture(
            &auth,
            source,
            &pool,
            bytes,
            Signals::Logs,
            budget,
        )
    };
    let row = OBSERVATIONS[2];
    let mut bytes = array(&[row; 256]);
    bytes.resize(256 << 10, b' ');
    let result = read(&bytes, MAX).unwrap();
    assert_eq!(result.entries.len(), 1);
    assert_eq!(
        result.entries[0].source_indices,
        (0..256).collect::<Vec<_>>()
    );
    let limited = Budget {
        max_items: 255,
        ..MAX
    };
    assert!(read(row, limited).is_ok());
    assert_eq!(read(&bytes, limited), Err(LinkError::Budget));
    bytes.push(b' ');
    assert_eq!(read(&bytes, MAX), Err(LinkError::Budget));
    assert_eq!(read(&array(&[row; 257]), MAX), Err(LinkError::Budget));
    // 204 * (4 slices + 1 Pod) fits MAX_MEMBERS (1024). Replay 205 exceeds it.
    let first = OBSERVATIONS[0];
    assert!(read(&array(&[first; 204]), MAX).is_ok());
    assert_eq!(read(&array(&[first; 205]), MAX), Err(LinkError::Budget));
    let elapsed = Budget {
        links: LinkBudget {
            timeout: Duration::ZERO,
            ..MAX.links
        },
        ..MAX
    };
    assert_eq!(read(row, elapsed), Err(LinkError::Budget));
}
