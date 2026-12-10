use super::*;
use crate::http::cluster::config::{Config, MEMBERS};
use hourwing::cluster_store::ClusterStore;
use hourwing_remote::{encode_series, Sample};
use std::time::Duration;

async fn bind() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn reopened_nodes(
    listeners: &[TcpListener; 3],
    seed: impl FnOnce(&mut [ClusterStore; 3]),
) -> (tempfile::TempDir, [Arc<Node>; 3]) {
    let tmp = tempfile::tempdir().unwrap();
    let addresses = listeners
        .each_ref()
        .map(|listener| listener.local_addr().unwrap());
    let config = MEMBERS.map(|member| {
        let keys = match member {
            Member::A => [("B", "01"), ("C", "02")],
            Member::B => [("A", "01"), ("C", "03")],
            Member::C => [("A", "02"), ("B", "03")],
        }
        .map(|(peer, key)| (peer, key.repeat(32)));
        let file = tmp.path().join(format!("{member:?}.json"));
        std::fs::write(
            &file,
            serde_json::to_vec(&serde_json::json!({
                "cluster_id": "coordinator-tests",
                "members": { "A": addresses[0], "B": addresses[1], "C": addresses[2] },
                "peer_keys": keys.into_iter().collect::<std::collections::BTreeMap<_, _>>(),
            }))
            .unwrap(),
        )
        .unwrap();
        Config::load(&file, member).unwrap()
    });
    let open = |cfg: &Config| {
        ClusterStore::open(&tmp.path().join(format!("{:?}", cfg.member)), cfg.storage()).unwrap()
    };
    for cfg in &config {
        ClusterStore::initialize(&tmp.path().join(format!("{:?}", cfg.member)), cfg.storage())
            .unwrap();
    }
    let mut stores = config.each_ref().map(open);
    seed(&mut stores);
    for store in stores {
        store.close().unwrap();
    }
    let nodes = config.map(|cfg| {
        let store = open(&cfg);
        Arc::new(Node::new(cfg, store, None))
    });
    (tmp, nodes)
}

fn serve_private(
    listener: TcpListener,
    node: Arc<Node>,
) -> tokio::task::JoinHandle<Result<(), String>> {
    let app = ClusterApp::with_store((), Arc::new(Writer(node)));
    tokio::spawn(private_listener(listener, Arc::new(app)))
}

fn raw(time: i64) -> RawWrite {
    let mut payload = Vec::new();
    encode_series(
        &mut payload,
        &[("__name__", "test_coordinator")],
        &[Sample {
            timestamp: time,
            value: time as f64,
        }],
    );
    RawWrite {
        protocol: WriteProtocol::V1,
        payload: payload.into(),
    }
}

#[tokio::test]
async fn one_observer_cannot_fence_a_member_that_the_witness_can_reach() {
    let listeners = [bind().await, bind().await, bind().await];
    let (_tmp, [a, b, c]) = reopened_nodes(&listeners, |_| {});
    let [left, right, witness] = listeners;
    let servers = [
        serve_private(left, a.clone()),
        serve_private(right, b.clone()),
        serve_private(witness, c.clone()),
    ];
    for (candidate, target) in [(&a, 3), (&b, 2)] {
        let state = candidate.local_status().await.unwrap();
        let error = candidate.cutover(target, &state).await.unwrap_err();
        assert!(error
            .to_string()
            .contains("C can still reach healthy member"));
    }
    for member in [&a, &b, &c] {
        let state = member.local_status().await.unwrap();
        assert_eq!(state.epoch, 1);
        assert!(!state.fencing && state.fence.is_none());
    }
    let cert = b.submit(raw(1_000)).await.unwrap();
    assert_eq!((cert.plan.epoch, cert.plan.sequence), (1, 1));
    for server in servers {
        server.abort()
    }
}

#[tokio::test]
async fn empty_reopened_cluster_can_confirm_its_first_write_after_b_is_lost() {
    let listeners = [bind().await, bind().await, bind().await];
    let (_tmp, [a, _b, c]) = reopened_nodes(&listeners, |_| {});
    let [left, missing, witness] = listeners;
    drop(missing);
    let servers = [
        serve_private(left, a.clone()),
        serve_private(witness, c.clone()),
    ];
    let supervisor = tokio::spawn(a.clone().supervise());
    tokio::time::timeout(Duration::from_secs(12), async {
        while a.local_status().await.unwrap().epoch == 1 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let cert = c.submit(raw(1_000)).await.unwrap();
    assert_eq!((cert.plan.epoch, cert.plan.sequence), (3, 1));
    assert_eq!(
        (cert.primary.member, cert.replica.member),
        (Member::A, Member::C)
    );
    for member in [&a, &c] {
        assert_eq!(
            member.disk(|s| s.committed_certificate(1)).await.unwrap(),
            Some(cert.clone())
        );
    }
    supervisor.abort();
    for server in servers {
        server.abort()
    }
}

#[tokio::test]
async fn witness_accepts_only_one_authenticated_fence_for_the_same_cut() {
    let listeners = [bind().await, bind().await, bind().await];
    let (_tmp, [a, b, c]) = reopened_nodes(&listeners, |[a, b, _]| {
        a.begin_fence_to(3).unwrap();
        b.begin_fence().unwrap();
    });
    let [_, _, witness] = listeners;
    let server = serve_private(witness, c.clone());
    let ac = MemberRequest::Fence(a.local_status().await.unwrap().fence.unwrap());
    let bc = MemberRequest::Fence(b.local_status().await.unwrap().fence.unwrap());
    assert!(matches!(
        a.call(Member::C, &bc, &[]).await,
        Err(CallError::Rejected(error)) if error.is_invalid()
    ));
    assert!(matches!(
        b.call(Member::C, &ac, &[]).await,
        Err(CallError::Rejected(error)) if error.is_invalid()
    ));
    let (ac_result, bc_result) =
        tokio::join!(a.call(Member::C, &ac, &[]), b.call(Member::C, &bc, &[]));
    let selected = match (ac_result, bc_result) {
        (Ok((MemberResponse::Fence(fence), _)), Err(CallError::Rejected(_)))
            if fence.target_epoch == 3 =>
        {
            fence
        }
        (Err(CallError::Rejected(_)), Ok((MemberResponse::Fence(fence), _)))
            if fence.target_epoch == 2 =>
        {
            fence
        }
        _ => panic!("C did not reject exactly one proposal"),
    };
    let head = c.local_status().await.unwrap();
    assert_eq!(head.epoch, selected.target_epoch);
    assert_eq!(head.fence, Some(selected));
    server.abort();
}

#[tokio::test]
async fn restarted_a_finishes_the_witnessed_fence_and_reuses_the_pending_sequence() {
    let listeners = [bind().await, bind().await, bind().await];
    let original = raw(1_000);
    let (_tmp, [a, b, c]) = reopened_nodes(&listeners, |[a, b, c]| {
        let plan = b.begin_write(1, &original).unwrap();
        let receipt = a.replicate(&plan, &original).unwrap();
        b.prepare_commit(&plan, &receipt).unwrap();
        let fence = a.begin_fence_to(3).unwrap();
        c.record_fence_to(3, &fence).unwrap();
    });
    let [left, old, witness] = listeners;
    let witness = serve_private(witness, c.clone());
    let left = serve_private(left, a.clone());
    let old = serve_private(old, b.clone());
    // Keep the coordinator's ordering slot occupied between ticks, just as a
    // queue of client operations would. Recovery must take its turn in FIFO.
    let busy = a.order.lock().await;
    let traffic = tokio::spawn({
        let a = a.clone();
        async move {
            loop {
                let _slot = a.order.lock().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    });
    tokio::task::yield_now().await;
    let supervisor = tokio::spawn(a.clone().supervise());
    drop(busy);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let head = a.local_status().await.unwrap();
            if head.epoch == 3 && head.sequence == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    traffic.abort();

    let adopted = c.submit(original).await.unwrap();
    assert_eq!((adopted.plan.epoch, adopted.plan.sequence), (3, 1));
    assert_eq!(
        (adopted.primary.member, adopted.replica.member),
        (Member::A, Member::C)
    );
    assert!(b.read_view(|_| Ok(())).await.is_err());
    let forwarded = b.submit(raw(2_000)).await.unwrap();
    assert_eq!((forwarded.plan.epoch, forwarded.plan.sequence), (3, 2));
    assert_eq!(
        c.disk(|store| store.committed_certificate(2))
            .await
            .unwrap(),
        Some(forwarded)
    );
    assert!(a.read_view(|_| Ok(())).await.is_ok());
    assert_eq!(b.local_status().await.unwrap().epoch, 1);

    for task in [witness, left, old] {
        task.abort();
    }
    supervisor.abort();
}
