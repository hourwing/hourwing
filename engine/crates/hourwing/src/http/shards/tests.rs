use super::*;
use crate::http::owned_query_routes::request_route;
use hourwing_engine::labels::hash_128;
use hourwing_remote::{encode_series, Sample};
use serde_json::{json, Value};
use std::path::Path;

const STATUS: &str = "/api/v1/status/tsdb";
const BLOCKS: &str = "/api/v1/status/tsdb/blocks";
const FEATURES: &str = "/api/v1/features";
const PAGE: &str = "/tsdb-status";

fn app(root: &Path) -> Arc<App<ShardSet, ()>> {
    Arc::new(App::with_store((), Arc::new(ShardSet::open(root).unwrap())))
}

async fn request(
    app: &Arc<App<ShardSet, ()>>,
    method: Method,
    uri: &str,
) -> (StatusCode, HeaderMap, Bytes) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("host", "hourwing")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let app = app.clone();
    request_route(req, move |req| app.clone().route_shards(req)).await
}

async fn get_json(app: &Arc<App<ShardSet, ()>>, uri: &str, expected: StatusCode) -> Value {
    let (code, headers, body) = request(app, Method::GET, uri).await;
    assert_eq!(code, expected, "{uri}: {body:?}");
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    serde_json::from_slice(&body).unwrap()
}

async fn assert_error(app: &Arc<App<ShardSet, ()>>, uri: &str, code: StatusCode, kind: &str) {
    let error = get_json(app, uri, code).await;
    assert_eq!(error["status"], "error");
    assert_eq!(error["errorType"], kind);
    assert!(error.get("data").is_none());
}

#[tokio::test]
async fn coverage_route_is_read_only_and_repair_requires_both_bindings() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("shards");
    ShardSet::initialize(&root).unwrap();
    let app = app(&root);
    let path = "/api/v1/status/coverage";
    let body = get_json(&app, path, StatusCode::OK).await;
    assert_eq!(body["data"]["pending"], false);
    assert_eq!(body["data"]["shards"][0]["epoch"], 1);
    assert_eq!(body["data"]["shards"][0]["replicas"][0]["available"], true);
    let (code, headers, _) = request(&app, Method::POST, path).await;
    assert_eq!(code, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers[header::ALLOW], "GET");

    let repair = "/-/hourwing/repair/0/0";
    let (code, headers, _) = request(&app, Method::GET, repair).await;
    assert_eq!(code, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers[header::ALLOW], "POST");
    let (code, _, error) = request(&app, Method::POST, repair).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&error).contains("seed and configuration SHA-256 headers"));
}

fn ranking_fixture() -> Vec<u8> {
    let mut raw = Vec::new();
    for (shard, (local_metric, local_job)) in
        [("aaaa", "left"), ("bbbb", "rght")].into_iter().enumerate()
    {
        for index in 0..5 {
            let (metric, job) = if index < 3 {
                (local_metric, local_job)
            } else {
                ("global", "both")
            };
            for salt in 0..10_000 {
                let instance = format!("s{shard}{index}_{salt:04}");
                let labels = [
                    (b"__name__".as_slice(), metric.as_bytes()),
                    (b"instance", instance.as_bytes()),
                    (b"job", job.as_bytes()),
                ];
                if hash_128(labels) % 4096 / 2048 == shard as u128 {
                    encode_series(
                        &mut raw,
                        &labels,
                        &[Sample {
                            timestamp: 100 * (shard as i64 + 1) + index,
                            value: 1.0,
                        }],
                    );
                    break;
                }
                assert_ne!(salt, 9999, "no instance for shard {shard}");
            }
        }
    }
    raw
}

fn replica(shard: usize, role: &str, block_count: usize, size_bytes: u64) -> Value {
    json!({"shard": shard, "role": role, "blockCount": block_count, "sizeBytes": size_bytes})
}

#[tokio::test]
async fn tsdb_status_ranks_both_primaries_and_blocks_measure_each_replica() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("shards");
    ShardSet::initialize(&root).unwrap();
    let app = app(&root);
    let empty = get_json(&app, BLOCKS, StatusCode::OK).await;
    assert_eq!(
        empty["data"],
        json!({"blocks": [], "hourwing": {"replicas": [
            replica(0, "primary", 0, 0), replica(0, "secondary", 0, 0),
            replica(1, "primary", 0, 0), replica(1, "secondary", 0, 0)
        ], "physicalSizeBytes": 0}})
    );
    assert_eq!(
        app.writer
            .write(WriteProtocol::V1, &ranking_fixture(), None)
            .unwrap(),
        (10, 0)
    );

    // Flush different disks first so accounting cannot infer one replica from the other.
    let (store_ids, secondary_bytes) = app
        .writer
        .with_committed_replicas(|[[left, _], [right, right_secondary]]| {
            left.checkpoint()?;
            right_secondary.checkpoint()?;
            let secondary_bytes = right_secondary
                .persisted_parts()
                .iter()
                .map(|part| part.size_bytes)
                .sum::<u64>();
            Ok::<_, Error>(([left.store_id(), right.store_id()], secondary_bytes))
        })
        .unwrap();
    let asymmetric = get_json(&app, BLOCKS, StatusCode::OK).await;
    let left_block = &asymmetric["data"]["blocks"][0];
    assert_eq!(asymmetric["data"]["blocks"].as_array().unwrap().len(), 1);
    let left_bytes = left_block["sizeBytes"].as_u64().unwrap();
    assert!(left_bytes > 0 && secondary_bytes > 0);
    assert_eq!(
        asymmetric["data"]["hourwing"],
        json!({"replicas": [
            replica(0, "primary", 1, left_bytes), replica(0, "secondary", 0, 0),
            replica(1, "primary", 0, 0), replica(1, "secondary", 1, secondary_bytes)
        ], "physicalSizeBytes": left_bytes + secondary_bytes})
    );

    app.writer
        .with_committed(|[_, right]| right.checkpoint())
        .unwrap();
    let persisted = get_json(&app, BLOCKS, StatusCode::OK).await;
    let blocks = persisted["data"]["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 2);
    assert_eq!(&blocks[0], left_block);
    let mut pages = 0;
    for (shard, block) in blocks.iter().enumerate() {
        assert_eq!(block["shard"], shard);
        let id = block["id"].as_str().unwrap();
        let prefix = format!("shard-{shard}/primary/");
        let file = id.strip_prefix(&prefix).unwrap();
        let seq = file
            .strip_prefix("part-")
            .unwrap()
            .strip_suffix(".cdp")
            .unwrap();
        let ulid = block["ulid"].as_str().unwrap();
        assert_eq!(ulid.len(), 26);
        let encoded = ulid.bytes().fold(0u128, |value, digit| {
            let digit = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"
                .iter()
                .position(|&ch| ch == digit)
                .unwrap();
            value.checked_mul(32).unwrap() + digit as u128
        });
        assert_eq!(encoded >> 64, u128::from(store_ids[shard]));
        assert_eq!(encoded as u64, u64::from_str_radix(seq, 16).unwrap());
        assert_eq!(
            block["sizeBytes"],
            root.join(prefix)
                .join("data")
                .join(file)
                .metadata()
                .unwrap()
                .len()
        );
        assert_eq!(block["version"], 1);
        assert_eq!(block["minTime"], (shard + 1) * 100);
        assert_eq!(block["maxTime"], (shard + 1) * 100 + 5);
        assert_eq!(block["stats"]["numSeries"], 5);
        assert_eq!(block["stats"]["numSamples"], 5);
        assert_eq!(block["stats"]["numFloatSamples"], 5);
        pages += block["stats"]["numChunks"].as_u64().unwrap();
    }
    assert_ne!(blocks[0]["ulid"], blocks[1]["ulid"]);
    let right_bytes = blocks[1]["sizeBytes"].as_u64().unwrap();
    assert_eq!(
        persisted["data"]["hourwing"],
        json!({"replicas": [
            replica(0, "primary", 1, left_bytes), replica(0, "secondary", 0, 0),
            replica(1, "primary", 1, right_bytes), replica(1, "secondary", 1, secondary_bytes)
        ], "physicalSizeBytes": left_bytes + right_bytes + secondary_bytes})
    );

    let status = get_json(&app, &format!("{STATUS}?limit=4"), StatusCode::OK).await;
    assert_eq!(
        status,
        json!({"status": "success", "data": {
            "headStats": {"numSeries": 10, "numLabelPairs": 16, "chunkCount": pages, "minTime": 100, "maxTime": 204},
            "seriesCountByMetricName": [
                {"name": "global", "value": 4}, {"name": "aaaa", "value": 3}, {"name": "bbbb", "value": 3}
            ],
            "labelValueCountByLabelName": [
                {"name": "instance", "value": 10}, {"name": "__name__", "value": 3}, {"name": "job", "value": 3}
            ],
            "memoryInBytesByLabelName": [
                {"name": "instance", "value": 180}, {"name": "__name__", "value": 148}, {"name": "job", "value": 90}
            ],
            "seriesCountByLabelValuePair": [
                {"name": "__name__=global", "value": 4}, {"name": "job=both", "value": 4},
                {"name": "__name__=aaaa", "value": 3}, {"name": "__name__=bbbb", "value": 3}
            ]
        }})
    );
    let top = get_json(&app, &format!("{STATUS}?limit=1"), StatusCode::OK).await;
    assert_eq!(top["data"]["headStats"], status["data"]["headStats"]);
    for key in [
        "seriesCountByMetricName",
        "labelValueCountByLabelName",
        "memoryInBytesByLabelName",
        "seriesCountByLabelValuePair",
    ] {
        assert_eq!(top["data"][key], json!([status["data"][key][0]]), "{key}");
    }
    app.writer.close().unwrap();
}

#[tokio::test]
async fn tsdb_routes_share_limits_and_expose_features_and_html() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("shards");
    ShardSet::initialize(&root).unwrap();
    let app = app(&root);
    for path in [format!("{STATUS}?limit=0"), format!("{BLOCKS}?x=%FF")] {
        assert_error(&app, &path, StatusCode::BAD_REQUEST, "bad_data").await;
    }
    let busy = app
        .inspection_slots
        .clone()
        .acquire_many_owned(inspection::MAX_INFLIGHT as u32)
        .await
        .unwrap();
    for path in [STATUS, BLOCKS, "/api/v1/labels"] {
        assert_error(&app, path, StatusCode::SERVICE_UNAVAILABLE, "unavailable").await;
    }
    drop(busy);

    for path in [STATUS, BLOCKS, FEATURES, PAGE, "/tsdb-status/"] {
        let (code, headers, _) = request(&app, Method::POST, path).await;
        assert_eq!(code, StatusCode::METHOD_NOT_ALLOWED, "{path}");
        assert_eq!(headers[header::ALLOW], "GET");
    }
    let features = get_json(&app, FEATURES, StatusCode::OK).await;
    assert_eq!(features["status"], "success");
    assert_eq!(features["data"]["api"]["admin"], false);
    assert_eq!(features["data"]["tsdb"]["native_histograms"], true);
    assert_eq!(features["data"]["tsdb"]["exemplar_storage"], false);
    let (code, headers, page) = request(&app, Method::GET, PAGE).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_TYPE], "text/html; charset=utf-8");
    assert!(!page.is_empty());
    assert_eq!(request(&app, Method::GET, "/tsdb-status/").await.2, page);

    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[(b"__name__", b"route_0")],
        &[Sample {
            timestamp: i64::MAX,
            value: 1.0,
        }],
    );
    app.writer.write(WriteProtocol::V1, &raw, None).unwrap();
    app.writer
        .with_committed(|[left, _]| left.checkpoint())
        .unwrap();
    assert_error(&app, BLOCKS, StatusCode::UNPROCESSABLE_ENTITY, "cost_limit").await;
    app.writer.close().unwrap();
}

#[tokio::test]
async fn tsdb_routes_refuse_pending_coverage_and_missing_shards() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("shards");
    ShardSet::initialize(&root).unwrap();
    let coverage = root.join("coverage-v1.json");
    let committed = std::fs::read(&coverage).unwrap();
    // A pending request fences reads as soon as its recovery record is published.
    let pending = [None, None, Some([42u8; 32])];
    std::fs::write(&coverage, serde_json::to_vec(&pending).unwrap()).unwrap();
    let pending = app(&root);
    for path in [STATUS, BLOCKS, "/api/v1/metadata?limit=0"] {
        let error = get_json(&pending, path, StatusCode::SERVICE_UNAVAILABLE).await;
        assert_eq!(error["errorType"], "unavailable");
        assert!(error["error"].as_str().unwrap().contains("needs recovery"));
        assert!(error.get("data").is_none());
    }
    pending.writer.close().unwrap();
    drop(pending);
    std::fs::write(&coverage, committed).unwrap();
    std::fs::rename(root.join("shard-1/secondary"), root.join("offline")).unwrap();
    let missing = app(&root);
    for path in [STATUS, BLOCKS, "/api/v1/metadata?limit=0"] {
        let error = get_json(&missing, path, StatusCode::SERVICE_UNAVAILABLE).await;
        assert_eq!(error["errorType"], "unavailable");
        assert!(error["error"]
            .as_str()
            .unwrap()
            .contains("shard 1 unavailable"));
        assert!(error.get("data").is_none());
    }
    missing.writer.close().unwrap();
}

#[tokio::test]
async fn metadata_route_reads_both_shards_in_family_order_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("shards");
    ShardSet::initialize(&root).unwrap();
    let original = app(&root);
    // Advertise a family owned by shard 1 before one owned by shard 0.
    let raw = b"\x1a\x14\x08\x02\x12\x07route_1\x22\x03one\x2a\x02ms\x1a\x10\x08\x01\x12\x07route_0\x22\x03two";
    let req = Request::post("/api/v1/write")
        .header("host", "hourwing")
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(hourwing_remote::snappy_compress(
            raw,
        ))))
        .unwrap();
    let writer = original.clone();
    let (code, _, body) = request_route(req, move |req| writer.clone().route_shards(req)).await;
    assert_eq!(code, StatusCode::NO_CONTENT, "{body:?}");
    original.writer.close().unwrap();
    drop(original);

    let reopened = app(&root);
    let first = get_json(&reopened, "/api/v1/metadata?limit=1", StatusCode::OK).await;
    assert_eq!(
        first["data"],
        json!({"route_0":[{"type":"counter","help":"two","unit":""}]})
    );
    let second = get_json(&reopened, "/api/v1/metadata?metric=route_1", StatusCode::OK).await;
    assert_eq!(
        second["data"],
        json!({"route_1":[{"type":"gauge","help":"one","unit":"ms"}]})
    );
    reopened.writer.close().unwrap();
}
