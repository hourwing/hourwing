use super::*;
use crate::http::{owned_query_routes::post_sample, write_ack::WritePath, App};
use hourwing::WriteProtocol;
use hourwing_engine::store::{Batch, Store, StoreConfig};
use hourwing_faultfs::{Action, FaultFs, Fs, Op, PathMatch, RealFs, Rule};
use hyper::StatusCode;
use std::path::Path;
use std::sync::{
    atomic::{AtomicU64, Ordering::Relaxed},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::sync::oneshot;

const PRIMARY: Instance = Instance {
    node: 10,
    incarnation: 3,
};
const SECONDARY: Instance = Instance {
    node: 20,
    incarnation: 3,
};
const ROUTE: Placement = Placement {
    shard: 0,
    epoch: 7,
    owners: [PRIMARY, SECONDARY],
};
const DEADLINE: Duration = Duration::from_secs(10);

fn config() -> StoreConfig {
    StoreConfig {
        background: false,
        ..StoreConfig::default()
    }
}

// Each store issues its receipt after its own WAL has covered the last frame of this batch.
struct Node<F: Fs + Clone + 'static> {
    id: Instance,
    installed: Placement,
    store: Arc<Store<F>>,
}

impl<F: Fs + Clone + 'static> Node<F> {
    fn persist(&self, input: &mut Batch<'_>, id: &BatchId) -> Result<DurableReceipt, Error> {
        let last_lsn = self
            .store
            .ingest(input)?
            .ok_or_else(|| Error::Failed("no WAL record for test batch".into()))?;
        self.store.wait_durable(last_lsn)?;
        Ok(DurableReceipt {
            origin: self.id,
            batch: id.clone(),
            shard: self.installed.shard,
            epoch: self.installed.epoch,
            last_lsn,
            durable_exclusive: self.store.stats().durable_lsn,
        })
    }
}

struct Gate {
    first_durable: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

// In-process adapter for one shard. Scheduling the selected node last lets either role
// be the only missing receipt. No socket, replicated WAL, or membership service is implied.
struct TestPair {
    first: Node<RealFs>,
    second: Arc<Node<FaultFs<RealFs>>>,
    active: Mutex<Option<Placement>>,
    next_sequence: AtomicU64,
    gate: Mutex<Option<Gate>>,
}

struct Pending {
    admitted: Placement,
    batch: BatchId,
    first: DurableReceipt,
}

impl WritePath for TestPair {
    const WRITE_ONLY: bool = true;
    const ACCEPTS_V2: bool = false;
    type Pending = Pending;

    fn append(
        &self,
        protocol: WriteProtocol,
        mut input: Batch<'_>,
        raw: &[u8],
    ) -> Result<Pending, Error> {
        if protocol != WriteProtocol::V1 || input.has_histograms() {
            return Err(Error::invalid(
                "the in-process pair accepts RW1 floats only",
            ));
        }
        let admitted = self
            .active
            .lock()
            .unwrap()
            .ok_or_else(|| Error::Failed("no active placement".into()))?;
        let batch = BatchId {
            ingress: PRIMARY,
            sequence: self.next_sequence.fetch_add(1, Relaxed),
            protocol,
            payload: Bytes::copy_from_slice(raw),
        };
        let first = self.first.persist(&mut input, &batch)?;
        Ok(Pending {
            admitted,
            batch,
            first,
        })
    }

    async fn confirm(&self, p: Pending) -> Result<Confirmed, Error> {
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.first_durable.send(()).map_err(|_| Error::Closed)?;
            tokio::time::timeout(DEADLINE, gate.release)
                .await
                .map_err(|_| Error::Closed)?
                .map_err(|_| Error::Closed)?;
        }
        let peer = self.second.clone();
        let batch = p.batch.clone();
        let second = tokio::task::spawn_blocking(move || {
            let mut input = hourwing::decode_batch(&batch.payload)?;
            peer.persist(&mut input, &batch)
        })
        .await
        .map_err(|e| Error::Failed(e.to_string().into()))??;
        let current = self.active.lock().unwrap();
        confirm_pair(p.admitted, current.as_ref(), &p.batch, [p.first, second])
    }
}

fn open_pair(
    root: &Path,
    held: Instance,
    fail_sync: bool,
    gate: Gate,
) -> (Arc<App<TestPair>>, FaultFs<RealFs>) {
    let other = if held == PRIMARY { SECONDARY } else { PRIMARY };
    let first = Arc::new(Store::open(RealFs::default(), &root.join("first"), config()).unwrap());
    let path = root.join("second");
    // Fresh WAL syncs its segment header first. Fail the first data group on the held node.
    let rules = if fail_sync {
        vec![Rule {
            nth: Some(2),
            ..Rule::once(
                Op::SyncData,
                PathMatch::Prefix(path.join("wal")),
                Action::SyncFailure,
            )
        }]
    } else {
        Vec::new()
    };
    let fs = FaultFs::new(RealFs::default(), 42, rules).unwrap();
    let second = Arc::new(Store::open(fs.clone(), &path, config()).unwrap());
    let pair = TestPair {
        first: Node {
            id: other,
            installed: ROUTE,
            store: first.clone(),
        },
        second: Arc::new(Node {
            id: held,
            installed: ROUTE,
            store: second,
        }),
        active: Mutex::new(Some(ROUTE)),
        next_sequence: AtomicU64::new(1),
        gate: Mutex::new(Some(gate)),
    };
    (Arc::new(App::new(first, Arc::new(pair))), fs)
}

#[derive(Clone, Copy)]
enum Outcome {
    BothDurable,
    SyncFailure,
    EpochChanged,
}

async fn exercise_http(held: Instance, outcome: Outcome) {
    let root = tempfile::tempdir().unwrap();
    let (signal, arrived) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let (app, fs) = open_pair(
        root.path(),
        held,
        matches!(outcome, Outcome::SyncFailure),
        Gate {
            first_durable: signal,
            release: wait,
        },
    );
    let client_app = app.clone();
    let response = tokio::spawn(async move {
        post_sample(
            &client_app,
            &[(b"__name__", b"rf2_test")],
            1_730_000_000_123,
            2.5,
        )
        .await
    });
    tokio::time::timeout(DEADLINE, arrived)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(app.writer.first.store.stats().staged_rows, 1);
    assert_eq!(app.writer.second.store.stats().staged_rows, 0);
    assert_eq!(app.c.samples.load(Relaxed), 0);
    assert!(!response.is_finished());

    if matches!(outcome, Outcome::EpochChanged) {
        *app.writer.active.lock().unwrap() = Some(Placement {
            epoch: ROUTE.epoch + 1,
            ..ROUTE
        });
    }
    release.send(()).unwrap();
    let (code, body) = tokio::time::timeout(DEADLINE, response)
        .await
        .unwrap()
        .unwrap();
    let success = matches!(outcome, Outcome::BothDurable);
    let expected = if success {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    assert_eq!(code, expected, "{body:?}");
    assert_eq!(app.c.samples.load(Relaxed), u64::from(success));
    assert_eq!(app.c.write_errors.load(Relaxed), u64::from(!success));
    if matches!(outcome, Outcome::SyncFailure) {
        let faults = fs.faults();
        assert_eq!(faults.len(), 1);
        assert_eq!(faults[0].op, Op::SyncData);
    } else {
        assert!(fs.faults().is_empty());
        for stats in [
            app.writer.first.store.stats(),
            app.writer.second.store.stats(),
        ] {
            assert_eq!(stats.staged_rows, 1);
            assert_eq!(stats.durable_lsn, stats.next_lsn);
        }
    }
}

#[tokio::test]
async fn http_waits_for_either_owner_to_persist() {
    for held in ROUTE.owners {
        exercise_http(held, Outcome::BothDurable).await;
    }
}

#[tokio::test]
async fn http_fails_if_either_owner_cannot_sync_its_wal() {
    for held in ROUTE.owners {
        exercise_http(held, Outcome::SyncFailure).await;
    }
}

#[tokio::test]
async fn http_rechecks_active_epoch_after_collecting_receipts() {
    exercise_http(SECONDARY, Outcome::EpochChanged).await;
}

#[test]
fn rejects_mixed_receipts_or_an_inactive_pair() {
    let batch = BatchId {
        ingress: PRIMARY,
        sequence: 9,
        protocol: WriteProtocol::V1,
        payload: Bytes::from_static(b"payload"),
    };
    let first = DurableReceipt {
        origin: PRIMARY,
        shard: ROUTE.shard,
        epoch: ROUTE.epoch,
        batch: batch.clone(),
        last_lsn: 3,
        durable_exclusive: 4,
    };
    let second = DurableReceipt {
        origin: SECONDARY,
        last_lsn: 10,
        durable_exclusive: 11,
        ..first.clone()
    };
    let receipts = [first.clone(), second.clone()];
    assert!(confirm_pair(ROUTE, Some(&ROUTE), &batch, receipts.clone()).is_ok());
    assert!(confirm_pair(ROUTE, None, &batch, receipts.clone()).is_err());
    let repeated_node = Instance {
        incarnation: 8,
        ..PRIMARY
    };
    let same_node = Placement {
        owners: [PRIMARY, repeated_node],
        ..ROUTE
    };
    assert!(confirm_pair(
        same_node,
        Some(&same_node),
        &batch,
        [
            first.clone(),
            DurableReceipt {
                origin: repeated_node,
                ..second.clone()
            }
        ]
    )
    .is_err());

    for (case, bad) in [
        ("duplicate receipt", first.clone()),
        (
            "previous incarnation",
            DurableReceipt {
                origin: Instance {
                    incarnation: 2,
                    ..SECONDARY
                },
                ..second.clone()
            },
        ),
        (
            "other shard",
            DurableReceipt {
                shard: 1,
                ..second.clone()
            },
        ),
        (
            "other epoch",
            DurableReceipt {
                epoch: 6,
                ..second.clone()
            },
        ),
        (
            "other batch",
            DurableReceipt {
                batch: BatchId {
                    sequence: 8,
                    ..batch.clone()
                },
                ..second.clone()
            },
        ),
        (
            "other ingress",
            DurableReceipt {
                batch: BatchId {
                    ingress: SECONDARY,
                    ..batch.clone()
                },
                ..second.clone()
            },
        ),
        (
            "other protocol",
            DurableReceipt {
                batch: BatchId {
                    protocol: WriteProtocol::V2,
                    ..batch.clone()
                },
                ..second.clone()
            },
        ),
        (
            "other payload",
            DurableReceipt {
                batch: BatchId {
                    payload: Bytes::from_static(b"different"),
                    ..batch.clone()
                },
                ..second.clone()
            },
        ),
        (
            "unsynced last frame",
            DurableReceipt {
                durable_exclusive: second.last_lsn,
                ..second.clone()
            },
        ),
    ] {
        assert!(
            confirm_pair(ROUTE, Some(&ROUTE), &batch, [first.clone(), bad]).is_err(),
            "{case}"
        );
    }
}

#[cfg(unix)]
mod supervised_http {
    use super::*;
    use crate::http::owned_query_routes::request_with_headers;
    use hourwing::replica::{Installation, Member, ReplicaSession, SupervisedWriter};
    use hourwing_engine::store::ReplicaRole;
    use http_body_util::Full;
    use hyper::Request;
    use std::os::unix::net::UnixStream;

    const V1: &str = "application/x-protobuf;proto=prometheus.WriteRequest";
    const V2: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";
    // One observation in an exponential native histogram. RW1 TimeSeries field 4.
    const V1_HISTOGRAM: &[u8] = b"\x0a\x1b\x0a\x0d\x0a\x08__name__\x12\x01m\x22\x0a\x08\x01\x5a\x02\x10\x01\x60\x02\x78\x0a";
    // RW2 symbols "", "__name__", "m". One float at 10 ms with start 1 ms.
    const V2_FLOAT: &[u8] =
        b"\x22\x00\x22\x08__name__\x22\x01m\x2a\x0a\x0a\x02\x01\x02\x12\x04\x10\x0a\x18\x01";
    const WRITTEN: [&str; 3] = [
        "x-prometheus-remote-write-samples-written",
        "x-prometheus-remote-write-histograms-written",
        "x-prometheus-remote-write-exemplars-written",
    ];

    fn post(raw: &[u8], content_type: &str) -> Request<Full<Bytes>> {
        Request::post("/api/v1/push")
            .header("host", "hourwing")
            .header("content-type", content_type)
            .header("content-encoding", "snappy")
            .header("x-prometheus-remote-write-version", "2.0.0")
            .body(Full::new(Bytes::from(hourwing_remote::snappy_compress(
                raw,
            ))))
            .unwrap()
    }

    #[tokio::test]
    async fn in_process_pair_accepts_only_rw1_floats() {
        let dir = tempfile::tempdir().unwrap();
        let (first_durable, _arrived) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        release.send(()).unwrap();
        let (app, _) = open_pair(
            dir.path(),
            SECONDARY,
            false,
            Gate {
                first_durable,
                release: wait,
            },
        );
        for (body, protocol, expected) in [
            (V1_HISTOGRAM, V1, StatusCode::BAD_REQUEST),
            (V2_FLOAT, V2, StatusCode::UNSUPPORTED_MEDIA_TYPE),
        ] {
            let (status, _, body) = request_with_headers(&app, post(body, protocol)).await;
            assert_eq!(status, expected, "{body:?}");
            assert_eq!(app.writer.first.store.stats().staged_rows, 0);
            assert_eq!(app.writer.second.store.stats().staged_rows, 0);
        }
    }

    #[tokio::test]
    async fn real_session_http_rejects_wrong_schema_and_unsupported_tail_before_append() {
        let dir = tempfile::tempdir().unwrap();
        let install = Installation {
            stream: ROUTE.shard as u32,
            epoch: ROUTE.epoch,
            primary: Member {
                instance: PRIMARY,
                store_id: 101,
            },
            secondary: Member {
                instance: SECONDARY,
                store_id: 202,
            },
        };
        let create = |name, role| {
            Store::create_replica(
                RealFs::default(),
                &dir.path().join(name),
                config(),
                install.enrollment(role),
            )
            .unwrap()
        };
        let local = Arc::new(create("primary", ReplicaRole::Primary));
        let remote = create("secondary", ReplicaRole::Secondary);
        let (client, peer) = UnixStream::pair().unwrap();
        let writer =
            SupervisedWriter::new(local.clone(), install, 1, std::process::id(), client).unwrap();
        let app = Arc::new(App::new(local.clone(), Arc::new(writer)));
        let receiver = std::thread::spawn(move || {
            ReplicaSession::accept(peer, install, &remote)
                .unwrap()
                .read_append()
                .unwrap()
                .persist_and_reply()
                .unwrap();
            remote
        });

        let mut unsupported = V2_FLOAT.to_vec();
        unsupported.extend_from_slice(&[42, 6, 10, 2, 1, 2, 34, 0]); // Trailing exemplar.
        for (bad, declared) in [
            (V1_HISTOGRAM, V2),
            (V2_FLOAT, V1),
            (&unsupported, V2),
            (&[0x22, 0], V2),
        ] {
            let (status, headers, body) = request_with_headers(&app, post(bad, declared)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
            if declared == V2 {
                for name in WRITTEN {
                    assert_eq!(headers[name], "0");
                }
            }
            assert_eq!(local.stats().staged_rows, 0);
        }

        let (status, headers, body) = request_with_headers(&app, post(V2_FLOAT, V2)).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body:?}");
        for (name, count) in WRITTEN.into_iter().zip(["1", "0", "0"]) {
            assert_eq!(headers[name], count);
        }
        let remote = receiver.join().unwrap();
        for store in [local.as_ref(), &remote] {
            let stats = store.stats();
            assert_eq!(stats.staged_rows, 1);
            assert_eq!(stats.durable_lsn, stats.next_lsn);
        }
    }
}
