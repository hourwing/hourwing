use super::*;
use hourwing_engine::store::StoreConfig;

const INSTALL: Installation = Installation {
    stream: 3,
    epoch: 8,
    primary: Member {
        instance: Instance {
            node: 1,
            incarnation: 4,
        },
        store_id: 101,
    },
    secondary: Member {
        instance: Instance {
            node: 2,
            incarnation: 5,
        },
        store_id: 202,
    },
};
const V1_HISTOGRAM: &[u8] =
    b"\x0a\x1b\x0a\x0d\x0a\x08__name__\x12\x01m\x22\x0a\x08\x01\x5a\x02\x10\x01\x60\x02\x78\x0a";
const V2_FLOAT: &[u8] =
    b"\x22\x00\x22\x08__name__\x22\x01m\x2a\x0a\x0a\x02\x01\x02\x12\x04\x10\x0a\x18\x01";

fn store(dir: &tempfile::TempDir, role: ReplicaRole) -> Arc<Store<RealFs>> {
    Arc::new(
        Store::create_replica(
            RealFs::default(),
            dir.path(),
            StoreConfig {
                background: false,
                ..StoreConfig::default()
            },
            INSTALL.enrollment(role),
        )
        .unwrap(),
    )
}

#[test]
fn legacy_peer_rejects_new_prepare_before_primary_wal_append() {
    let dir = tempfile::tempdir().unwrap();
    let primary = store(&dir, ReplicaRole::Primary);
    let before = primary.stats();
    for (protocol, raw, expected) in [
        (WriteProtocol::V1, V1_HISTOGRAM, b"CDBPRE11"),
        (WriteProtocol::V2, V2_FLOAT, b"CDBPRE20"),
    ] {
        let (client, mut peer) = UnixStream::pair().unwrap();
        client.set_nonblocking(true).unwrap();
        let writer =
            SupervisedWriter::new(primary.clone(), INSTALL, 1, std::process::id(), client).unwrap();
        let old_secondary = std::thread::spawn(move || {
            configure(&peer).unwrap();
            peer.write_all(HELLO).unwrap();
            write_words(&mut peer, &INSTALL.words()).unwrap();
            write_words(&mut peer, &[u64::from(std::process::id())]).unwrap();
            let received = read_bytes::<8>(&mut peer).unwrap();
            assert_ne!(&received, PREPARE);
            assert_eq!(&received, expected);
            // An old secondary only accepts PREPARE and drops this session.
        });
        assert!(writer.append_with_protocol(protocol, raw).is_err());
        old_secondary.join().unwrap();
        let after = primary.stats();
        assert_eq!(after.next_lsn, before.next_lsn);
        assert_eq!(after.staged_rows, 0);
    }
}

#[test]
fn secondary_checks_prepared_format_append_tag_and_protocol_hash() {
    let dir = tempfile::tempdir().unwrap();
    let secondary = store(&dir, ReplicaRole::Secondary);
    let before = secondary.stats();
    let v2 = WireFormat::V2.tags();
    for (prepared, append, hash_protocol, raw, message) in [
        (
            WireFormat::LegacyFloats,
            APPEND,
            WriteProtocol::V1,
            V1_HISTOGRAM,
            "frame format",
        ),
        (
            WireFormat::V2,
            APPEND,
            WriteProtocol::V2,
            V2_FLOAT,
            "unexpected replica frame",
        ),
        (
            WireFormat::V2,
            v2.append,
            WriteProtocol::V1,
            V2_FLOAT,
            "payload mismatch",
        ),
    ] {
        let (mut client, peer) = UnixStream::pair().unwrap();
        configure(&client).unwrap();
        let remote = secondary.clone();
        let receiver = std::thread::spawn(move || {
            ReplicaSession::accept(peer, INSTALL, remote.as_ref())?
                .read_append()?
                .persist_and_reply()
        });
        let tags = prepared.tags();
        tag(&mut client, HELLO).unwrap();
        assert_eq!(read_words::<8>(&mut client).unwrap(), INSTALL.words());
        assert_eq!(
            read_words::<1>(&mut client).unwrap(),
            [u64::from(std::process::id())]
        );
        client.write_all(tags.prepare).unwrap();
        write_words(&mut client, &[1]).unwrap();
        let digest = fingerprint(hash_protocol, raw);
        client.write_all(&digest).unwrap();
        tag(&mut client, tags.ready).unwrap();
        let basis = read_bytes::<32>(&mut client).unwrap();

        let mut frame = append.to_vec();
        frame.extend_from_slice(&basis);
        write_words_to_vec(&mut frame, &INSTALL.words());
        write_words_to_vec(&mut frame, &[1, raw.len() as u64]);
        frame.extend_from_slice(&digest);
        frame.extend_from_slice(raw);
        client.write_all(&frame).unwrap();
        let error = receiver.join().unwrap().unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
        let after = secondary.stats();
        assert_eq!(after.next_lsn, before.next_lsn);
        assert_eq!(after.staged_rows, 0);
    }
}

fn write_words_to_vec(out: &mut Vec<u8>, words: &[u64]) {
    out.extend(words.iter().flat_map(|word| word.to_be_bytes()));
}

#[test]
fn request_fingerprint_preserves_v1_and_separates_protocols() {
    let bytes = b"same bytes";
    let legacy: [u8; 32] = Sha256::digest(bytes).into();
    assert_eq!(fingerprint(WriteProtocol::V1, bytes), legacy);
    assert_ne!(fingerprint(WriteProtocol::V2, bytes), legacy);
}
