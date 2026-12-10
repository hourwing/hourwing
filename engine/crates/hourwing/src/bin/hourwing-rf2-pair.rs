//! Acceptance-only binary. The installed supervisor supplies fd 0 as a socketpair.
//! Use `append` for RW1 and `append-v2` for RW2. Both take a raw protobuf file.
use hourwing::receipts::Instance;
use hourwing::replica::{Installation, Member, ReplicaSession, SupervisedWriter, MAX_APPEND};
use hourwing::WriteProtocol;
use hourwing_engine::replica_batch::{ReplicaBatch, ReplicaKey};
use hourwing_engine::store::{ReplicaRole, Store, StoreConfig, SuccessorBinding};
use hourwing_faultfs::RealFs;
use std::error::Error;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn contract(path: &Path) -> Result<Installation, Box<dyn Error>> {
    let words = fs::read_to_string(path)?
        .split_whitespace()
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()?;
    let [stream, epoch, a, ai, ad, b, bi, bd] = words[..] else {
        return Err(
            "expected stream epoch primary-node incarnation disk secondary-node incarnation disk"
                .into(),
        );
    };
    let member = |node, incarnation, store_id| Member {
        instance: Instance { node, incarnation },
        store_id,
    };
    Ok(Installation {
        stream: stream.try_into()?,
        epoch,
        primary: member(a, ai, ad),
        secondary: member(b, bi, bd),
    })
}

fn channel() -> Result<UnixStream, Box<dyn Error>> {
    let fd: OwnedFd = std::io::stdin().as_fd().try_clone_to_owned()?;
    let socket = UnixStream::from(fd);
    // The PID prelude is read before SupervisedWriter configures the stream.
    socket.set_nonblocking(false)?;
    socket.set_read_timeout(Some(Duration::from_secs(10)))?;
    socket.set_write_timeout(Some(Duration::from_secs(10)))?;
    Ok(socket)
}

fn digest_word(text: &str) -> Result<[u8; 32], Box<dyn Error>> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err("expected 32-byte lowercase hex binding".into());
    }
    let mut result = [0; 32];
    for (i, byte) in result.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16)?;
    }
    Ok(result)
}

fn open(
    generation: &str,
    binding: &str,
    root: &Path,
    config: StoreConfig,
    install: Installation,
    role: ReplicaRole,
) -> Result<Store<RealFs>, Box<dyn Error>> {
    let contract = install.enrollment(role);
    match (generation, binding) {
        ("ab", "-") => Ok(Store::open_replica(
            RealFs::default(),
            root,
            config,
            contract,
        )?),
        ("bc", source) if source.starts_with("/proc/self/fd/") => {
            let mut buf = String::new();
            File::open(source)?.take(132).read_to_string(&mut buf)?;
            let words: Vec<_> = buf.lines().collect();
            if words.len() != 2 || buf.len() > 130 {
                return Err("invalid admitted successor binding".into());
            }
            Ok(Store::open_successor(
                RealFs::default(),
                root,
                config,
                contract,
                SuccessorBinding {
                    committed_config: digest_word(words[0])?,
                    seed: digest_word(words[1])?,
                },
            )?)
        }
        _ => Err("unregistered generation or missing local admission".into()),
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() < 5 {
        return Err(
            "expected GENERATION MODE STORE CONTRACT BINDING_FD [SEQUENCE RAW_PROTOBUF]; use append for RW1 or append-v2 for RW2".into(),
        );
    }
    let install = contract(Path::new(&args[3]))?;
    let root = Path::new(&args[2]);
    let gen = args[0].as_str();
    let binding = args[4].as_str();
    let config = StoreConfig {
        background: false,
        ..StoreConfig::default()
    };
    let fs = RealFs::default();
    match (args[1].as_str(), args.len()) {
        (mode @ ("create-primary" | "create-secondary"), 5) if gen == "ab" && binding == "-" => {
            let role = if mode == "create-primary" {
                ReplicaRole::Primary
            } else {
                ReplicaRole::Secondary
            };
            Store::create_replica(fs, root, config, install.enrollment(role))?.close()?;
        }
        (mode @ ("inspect-primary" | "inspect-secondary"), 7) if gen == "bc" => {
            let role = if mode == "inspect-primary" {
                ReplicaRole::Primary
            } else {
                ReplicaRole::Secondary
            };
            let store = open(gen, binding, root, config, install, role)?;
            let key = ReplicaKey {
                stream: install.stream,
                epoch: install.epoch,
                sequence: args[5].parse()?,
                primary: install.primary.into(),
                secondary: install.secondary.into(),
            };
            let batch = ReplicaBatch {
                key,
                digest: digest_word(&args[6])?,
            };
            // Called only on offline fault-fixture copies. Recovery replays the same
            // keyed WAL record that contains the samples. Nothing here appends a batch.
            let history = store.replica_history(batch)?;
            let matches: Vec<_> = history.iter().filter(|r| r.batch == batch).collect();
            if matches.len() > 1 {
                return Err("duplicated durable receipt".into());
            }
            let stats = store.stats();
            let last_lsn = matches.first().map(|r| r.last_lsn);
            if last_lsn.is_some_and(|lsn| lsn >= stats.durable_lsn) {
                return Err("recovered receipt is outside the durable prefix".into());
            }
            println!(
                "{}",
                serde_json::json!({
                    "stream": key.stream, "epoch": key.epoch, "sequence": key.sequence,
                    "sha256": args[6], "store_id": store.store_id(),
                    "history_length": history.len(), "last_lsn": last_lsn,
                    "durable_exclusive": stats.durable_lsn,
                })
            );
            store.close()?;
        }
        ("secondary", 5) => {
            let store = open(gen, binding, root, config, install, ReplicaRole::Secondary)?;
            let mut sock = channel()?;
            // PID is a consistency check inside the authenticated transport.
            sock.write_all(&std::process::id().to_be_bytes())?;
            ReplicaSession::accept(sock, install, &store)?
                .read_append()?
                .persist_and_reply()?;
            store.close()?;
        }
        (mode @ ("append" | "append-v2"), 7) => {
            let protocol = if mode == "append-v2" {
                WriteProtocol::V2
            } else {
                WriteProtocol::V1
            };
            let sequence = args[5].parse()?;
            let mut raw = Vec::new();
            File::open(&args[6])?
                .take(MAX_APPEND as u64 + 1)
                .read_to_end(&mut raw)?;
            if raw.is_empty() || raw.len() > MAX_APPEND {
                return Err("invalid batch length".into());
            }
            let store = Arc::new(open(
                gen,
                binding,
                root,
                config,
                install,
                ReplicaRole::Primary,
            )?);
            let mut sock = channel()?;
            let mut pid = [0; 4];
            sock.read_exact(&mut pid)?;
            let writer = SupervisedWriter::new(
                store.clone(),
                install,
                sequence,
                u32::from_be_bytes(pid),
                sock,
            )?;
            let pending = writer.append_with_protocol(protocol, &raw)?;
            let receipts = tokio::runtime::Builder::new_current_thread()
                .build()?
                .block_on(writer.confirm_with_receipts(pending))?;
            store.close()?;
            // Pending::exchange already compared the secondary's transmitted disk to
            // the bound contract. The local ID comes directly from this open Store.
            if store.store_id() != install.primary.store_id {
                return Err("unexpected local disk after confirmation".into());
            }
            let members = [install.primary, install.secondary];
            let mut proof = Vec::new();
            for (receipt, member) in receipts.iter().zip(members) {
                if receipt.origin != member.instance {
                    return Err("unexpected receipt order".into());
                }
                proof.push(serde_json::json!({
                    "node": receipt.origin.node, "incarnation": receipt.origin.incarnation,
                    "store_id": member.store_id, "last_lsn": receipt.last_lsn,
                    "durable_exclusive": receipt.durable_exclusive,
                }));
            }
            let digest = receipts[0]
                .batch
                .fingerprint()
                .into_iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            println!(
                "{}",
                serde_json::json!({
                    "stream": install.stream, "epoch": install.epoch, "sequence": sequence,
                    "sha256": digest, "receipts": proof,
                })
            );
        }
        _ => return Err("unknown operation or invalid argument count".into()),
    }
    Ok(())
}
