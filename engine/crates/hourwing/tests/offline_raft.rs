// SPDX-License-Identifier: Apache-2.0
//! Exercise the archived reader against a real on-disk voter without serving a port.

use hourwing_cluster::control_plane::read_raft_state_image;
use hourwing_cluster::product::{create_peer_certificates, ProductNode};
use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

const BINARY: &str = env!("CARGO_BIN_EXE_hourwing");

fn inspect(node: &Path, args: &[&str]) -> Output {
    Command::new(BINARY)
        .current_dir(node)
        .arg("offline-raft-check")
        .args(args)
        .env_remove("HOURWING_TEST_VERSIONS")
        .output()
        .unwrap()
}

#[test]
fn offline_raft_summary_reads_legacy_without_migration_or_disclosure() {
    let temp = tempfile::tempdir().unwrap();
    let bytes = include_bytes!(
        "../../hourwing-cluster/src/control_plane/testdata/openraft-0.9-raft-state.json"
    );
    let mut state: Value = serde_json::from_slice(bytes).unwrap();
    let path = temp.path().join("raft-state.json");
    fs::write(&path, bytes).unwrap();
    let summary = inspect(temp.path(), &["--summary"]);
    assert!(summary.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&summary.stdout).unwrap(),
        json!({"log_empty": false, "vote": state["vote"], "committed": state["committed"]})
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
    assert_eq!(fs::read(&path).unwrap(), bytes.as_slice());
    state["catalog"]["cluster_version"] = json!(2);
    fs::write(&path, state.to_string()).unwrap();
    let unsupported = inspect(temp.path(), &["--summary"]);
    assert!(!unsupported.status.success());
    assert!(unsupported.stdout.is_empty());
    fs::write(path, b"private-invalid-input").unwrap();
    for args in [&["--summary"][..], &[], &["--summary", "--summary"]] {
        let bad = inspect(temp.path(), args);
        assert!(!bad.status.success());
        assert!(bad.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&bad.stderr).contains("private-invalid-input"));
    }
}

#[test]
fn offline_raft_wal_checks_pending_summary_and_managed_round_trip() {
    let temp = tempfile::tempdir().unwrap();
    let disk = temp.path().join("node");
    let config = temp.path().join("cluster.json");
    let tls = temp.path().join("tls");
    create_peer_certificates(&tls).unwrap();
    let manifest = json!({
        "cluster": "offline-raft", "tablets": 8,
        "peers": {"1": "127.0.0.1:9301", "2": "127.0.0.1:9302", "3": "127.0.0.1:9303"}
    });
    fs::write(&config, manifest.to_string()).unwrap();
    let node = ProductNode::open(disk.clone(), &config, &tls.join("node-1"), 1, true).unwrap();
    node.close().unwrap();
    drop(node);

    let image = read_raft_state_image(&disk.join("raft-state.json")).unwrap();
    let state: Value = serde_json::from_slice(&image).unwrap();
    assert_eq!(state["log"], json!({}));
    let summary = inspect(&disk, &["--summary"]);
    assert!(summary.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&summary.stdout).unwrap(),
        json!({"log_empty": true, "vote": state["vote"], "committed": state["committed"]})
    );
    assert!(disk.join("tablet-genesis-pending").is_file());
    let tools = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../tools/backup");
    let result = Command::new("python3")
        .current_dir(tools)
        .args([
            "-B",
            "-c",
            "import sys, test_offline; test_offline.native_raft_round_trip(*sys.argv[1:])",
        ])
        .arg(BINARY)
        .arg(disk)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
