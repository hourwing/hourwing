use super::*;
use hourwing_engine::store::StoreConfig;
use std::net::Shutdown;

fn refuses_before_hello(store: &Arc<Store<RealFs>>, role: ReplicaRole, offered: Installation) {
    let before = store.stats();
    let (wire, mut peer) = UnixStream::pair().unwrap();
    let mut observer = wire.try_clone().unwrap();
    let pid = std::process::id();
    let mut hello = Vec::new();
    if role == ReplicaRole::Primary {
        // A fully valid HELLO for the offered pair is queued before entering the writer.
        hello.extend_from_slice(HELLO);
        for word in offered.words().into_iter().chain([u64::from(pid)]) {
            hello.extend_from_slice(&word.to_be_bytes());
        }
        peer.write_all(&hello).unwrap();
    }
    peer.shutdown(Shutdown::Write).unwrap();
    let result = match role {
        ReplicaRole::Primary => {
            SupervisedWriter::new(store.clone(), offered, 1, pid, wire).map(drop)
        }
        ReplicaRole::Secondary => ReplicaSession::accept(wire, offered, store.as_ref()).map(drop),
    };
    assert!(
        matches!(result, Err(Error::Invalid(_) | Error::Failed(_))),
        "{role:?} accepted {offered:?} or failed on socket I/O: {result:?}"
    );
    let mut unread = Vec::new();
    observer.read_to_end(&mut unread).unwrap();
    assert_eq!(unread, hello, "{role:?} consumed input before rejecting");
    drop(observer);
    peer.set_nonblocking(true).unwrap();
    assert_eq!(peer.read(&mut [0]).unwrap(), 0, "{role:?} sent wire bytes");
    let after = store.stats();
    assert_eq!(
        (after.next_lsn, after.durable_lsn),
        (before.next_lsn, before.durable_lsn)
    );
}

#[test]
fn enrollment_mismatch_precedes_hello_on_both_roles() {
    let root = tempfile::tempdir().unwrap();
    let install = Installation {
        stream: 3,
        epoch: 7,
        primary: Member {
            instance: Instance {
                node: 11,
                incarnation: 2,
            },
            store_id: 101,
        },
        secondary: Member {
            instance: Instance {
                node: 22,
                incarnation: 4,
            },
            store_id: 202,
        },
    };
    let create = |role, name| {
        Arc::new(
            Store::create_replica(
                RealFs::default(),
                &root.path().join(name),
                StoreConfig {
                    background: false,
                    ..StoreConfig::default()
                },
                install.enrollment(role),
            )
            .unwrap(),
        )
    };
    let primary = create(ReplicaRole::Primary, "primary");
    let secondary = create(ReplicaRole::Secondary, "secondary");
    // Change each component alone, including when the local disk still matches.
    for change_primary in [true, false] {
        let old = if change_primary {
            install.primary
        } else {
            install.secondary
        };
        for replacement in [
            Member {
                instance: Instance {
                    node: 33,
                    ..old.instance
                },
                ..old
            },
            Member {
                instance: Instance {
                    incarnation: 9,
                    ..old.instance
                },
                ..old
            },
            Member {
                store_id: 303,
                ..old
            },
        ] {
            let mut offered = install;
            if change_primary {
                offered.primary = replacement;
            } else {
                offered.secondary = replacement;
            }
            refuses_before_hello(&primary, ReplicaRole::Primary, offered);
            refuses_before_hello(&secondary, ReplicaRole::Secondary, offered);
        }
    }
    let flipped = Installation {
        primary: install.secondary,
        secondary: install.primary,
        ..install
    };
    // Local disk and incarnation still match the proposed local role in the reversed pair.
    refuses_before_hello(&primary, ReplicaRole::Secondary, flipped);
    refuses_before_hello(&secondary, ReplicaRole::Primary, flipped);
    let (wire, peer) = UnixStream::pair().unwrap();
    let _receiver = ReplicaSession::accept(peer, install, secondary.as_ref()).unwrap();
    let _writer = SupervisedWriter::new(primary, install, 1, std::process::id(), wire).unwrap();
}
