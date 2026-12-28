// SPDX-License-Identifier: Apache-2.0
//! Public API checks with the production HTTPS policy. The wire tests live in
//! src/cold_s3/tests.rs so their loopback-only HTTP exception cannot ship.

use hourwing_tablet_contract::{
    ContractError, Epoch, OriginSeq, SampleValue, ScopeId, SeriesId, SlotId, TabletId, TabletSeq,
    TimedSample,
};
use hourwing_tablet_store::{
    cold_s3::{S3Method, S3Objects},
    encode_l1_part_bytes,
    l1_part::cold::ColdTier,
    l1_part_filename, L1PartBuildParams,
};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

const ORIGIN: &str = "https://bucket.storage.invalid:9443";
const TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn production_requires_explicit_https_namespace_and_bounded_timeout() {
    let configure = |origin: &str, prefix: &str, timeout| {
        S3Objects::new(origin, prefix, timeout, |_, _| panic!("eager lookup"))
    };
    assert!(configure(ORIGIN, "tenant-2/l1", TIMEOUT).is_ok());
    for origin in [
        "http://127.0.0.1:9999",
        "http://bucket.storage.invalid",
        "file:///tmp",
        "https://",
        "https://user@storage.invalid",
        "https://storage.invalid/path",
        "https://storage.invalid?x=1",
        "https://storage.invalid#other",
        "https://storage.invalid:0",
        "https://storage.invalid:65536",
        "https://0x7f000001",
        "https://127.1",
        "https://storage.invalid%2fother",
        "https://storage.invalid\nurl = other",
    ] {
        assert!(configure(origin, "tenant", TIMEOUT).is_err());
    }
    for prefix in [
        "", ".", "..", "a/../b", "/a", "a/", "a//b", "a%2Fb", "a?b", "a\\b",
    ] {
        assert!(configure(ORIGIN, prefix, TIMEOUT).is_err());
    }
    for timeout in [
        Duration::ZERO,
        Duration::from_nanos(1),
        Duration::from_secs(301),
    ] {
        assert!(configure(ORIGIN, "tenant", timeout).is_err());
    }
}

#[test]
fn unavailable_presigned_request_is_redacted_and_leaves_local_part_intact() {
    let store = tempfile::tempdir().unwrap();
    let (bytes, meta) = encode_l1_part_bytes(
        L1PartBuildParams {
            part_id: 3,
            tablet_id: TabletId(1),
            scope_id: ScopeId(2),
            level: 1,
            hash_shard: (0, 0),
            zstd_level: 1,
        },
        vec![TimedSample {
            series_id: SeriesId::encode(SlotId(1), 1).unwrap(),
            timestamp_ms: 10,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        }],
    )
    .unwrap();
    let path = store.path().join(l1_part_filename(meta.part_id));
    std::fs::write(&path, &bytes).unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    let objects = S3Objects::new(ORIGIN, "tenant", TIMEOUT, move |method, key| {
        assert_eq!(method, S3Method::PutIfAbsent);
        assert!(key.starts_with("tenant/l1-"));
        calls.fetch_add(1, Ordering::Relaxed);
        Err(io::Error::other(format!("{ORIGIN}/{key}?private-marker")))
    })
    .unwrap();
    let tier = ColdTier::start(objects, bytes.len(), bytes.len()).unwrap();
    assert_eq!(attempts.load(Ordering::Relaxed), 0);
    let error = tier
        .try_archive(store.path(), meta)
        .unwrap()
        .recv_timeout(TIMEOUT)
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, ContractError::StorageIo(_)));
    let message = format!("{error:?}");
    assert!(message.contains("S3 request unavailable"));
    assert!(!message.contains(ORIGIN));
    assert!(!message.contains("private-marker"));
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert_eq!(tier.cached_bytes(), 0);
    assert_eq!(std::fs::read(path).unwrap(), bytes);
}
