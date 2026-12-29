// SPDX-License-Identifier: Apache-2.0
//! COMPAT-11 simulates two builds with per-child ranges on one debug executable.
//! Both archives use the V2 backup format. Published release pairs need separate testing.

use super::*;
use std::os::unix::fs::MetadataExt;

const VERSIONS: &str = "HOURWING_TEST_VERSIONS";
const OLD: &str = "peer=1..=1,cluster=1..=1";
const NEXT: &str = "peer=1..=2,cluster=1..=2";
const ROUTE: &str = "/r/compat";
const METRIC: &str = "backup_probe";

// Include directory entries, bytes and inode change times to catch replacement or a
// same-content rewrite. Reading the archive may legitimately change access times.
type Tree = BTreeMap<PathBuf, (u64, i64, i64, Option<Vec<u8>>)>;

fn snapshot(dir: &Path) -> Tree {
    let mut tree = Tree::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let meta = fs::symlink_metadata(&path).unwrap();
        let data = if meta.is_dir() {
            tree.extend(snapshot(&path));
            None
        } else {
            assert!(meta.is_file(), "unexpected entry {}", path.display());
            Some(fs::read(&path).unwrap())
        };
        tree.insert(path, (meta.ino(), meta.ctime(), meta.ctime_nsec(), data));
    }
    tree
}

fn reject_v2(cmd: &mut Command) {
    let out = cmd.env(VERSIONS, OLD).output().unwrap();
    assert_eq!(out.status.code(), Some(1), "{cmd:?}: {out:?}");
    assert!(out.stdout.is_empty(), "{cmd:?}: {out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).trim().ends_with(
            "hourwing backup-inspect: raft-state.json is at cluster version 2, unsupported by this build (1)"
        ),
        "{cmd:?}: {out:?}"
    );
}

struct Bundle {
    bin: PathBuf,
    path: PathBuf,
    digest: String,
    original: Tree,
}

impl Bundle {
    fn take(root: &Path, nodes: &[Node], config: &Path, version: u64) -> Self {
        let id = format!("cluster-v{version}");
        let dir = root.join(&id);
        fs::create_dir(&dir).unwrap();
        let cut = ExportedCut::take(&dir, nodes, &id);
        let bin = config.with_file_name("hourwing-test-server");
        let path = dir.join("bundle");
        let build = if version == 1 { OLD } else { NEXT };
        let digest = backup_digest(
            cut.assemble(config, &bin, &path).env(VERSIONS, build),
            "sha256=",
        );
        let bundle = Self {
            bin,
            path,
            digest,
            original: snapshot(&dir),
        };
        let receipt: Value = serde_json::from_slice(&fs::read(&cut.receipt).unwrap()).unwrap();
        assert_eq!(receipt["format"], "hourwing-online-v2");
        assert_eq!(receipt["cut_id"], id);
        assert_eq!(receipt["rf"], 2);
        assert_eq!(receipt["cut_point"]["cluster_version"], version);
        assert_eq!(receipt["cut_point"]["active_node_ids"], json!([1, 2, 3]));

        // Recompute K from every published node, including the old cut on the next build.
        for node in nodes {
            let mut inspect = Command::new(&bundle.bin);
            inspect
                .args(["backup-inspect", "--node-dir"])
                .arg(bundle.path.join(format!("data/node-{}", node.id)));
            let report: Value =
                serde_json::from_str(&checked_output(inspect.env(VERSIONS, NEXT))).unwrap();
            assert_eq!(report["format"], "hourwing-backup-inspect-v2");
            assert_eq!(report["node_id"], node.id);
            assert_eq!(report["cut_point"], receipt["cut_point"]);
            assert_eq!(report["cut_point_sha256"], receipt["cut_point_sha256"]);
            if version == 2 {
                reject_v2(&mut inspect);
            }
        }
        bundle.verify(NEXT);
        if version == 1 {
            bundle.verify(OLD);
        } else {
            reject_v2(&mut bundle.command("verify"));
            let out = root.join("rejected/assembled");
            reject_v2(&mut cut.assemble(config, &bundle.bin, &out));
            reject_v2(&mut cut.cleanup(&bundle.bin, &bundle.path, &bundle.digest));
            for node in nodes {
                let snap = node.dir.join("disk/backups-v2").join(&id);
                assert!(snap.join("complete.json").is_file(), "{}", snap.display());
            }
        }
        checked_output(
            cut.cleanup(&bundle.bin, &bundle.path, &bundle.digest)
                .env(VERSIONS, build),
        );
        bundle.assert_unchanged();
        bundle
    }

    fn command(&self, action: &str) -> Command {
        let mut cmd = online_command(action);
        cmd.arg("--backup")
            .arg(&self.path)
            .args(["--sha256", &self.digest, "--hourwing-bin"])
            .arg(&self.bin);
        cmd
    }

    fn verify(&self, build: &str) {
        let digest = backup_digest(self.command("verify").env(VERSIONS, build), "sha256=");
        assert_eq!(digest, self.digest);
    }

    fn restore(&self, out: &Path, ca: &Path) -> Command {
        let mut cmd = self.command("restore");
        cmd.args(["--isolation", "source-stopped", "--new-tls-dir"])
            .arg(ca)
            .arg("--out")
            .arg(out);
        cmd
    }

    fn assert_unchanged(&self) {
        let current = snapshot(self.path.parent().unwrap());
        assert_eq!(
            current.len(),
            self.original.len(),
            "{}",
            self.path.display()
        );
        for (path, entry) in &self.original {
            assert!(
                current.get(path) == Some(entry),
                "rewritten {}",
                path.display()
            );
        }
    }
}

type Samples = BTreeMap<(String, i64), f64>;

fn write_wave(node: &Node, wave: i64, acked: &mut Samples) {
    let ids: Vec<_> = (0..16).map(|i| i.to_string()).collect();
    let batch: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let value = (wave * 100 + i as i64) as f64;
            (METRIC, id.as_str(), TIME_MS + wave * 1000, value)
        })
        .collect();
    let (code, body) = eventually("write backup probes", || {
        let reply = push(node, ROUTE, &batch).unwrap();
        (reply.0 != 503).then_some(reply)
    });
    assert_eq!(code, 204, "{}", String::from_utf8_lossy(&body));
    for (_, id, ts, value) in batch {
        assert!(acked.insert((id.to_owned(), ts), value).is_none());
    }
}

// Raw export has no lookback or step interpolation and includes any post-cut leak.
fn assert_samples(node: &Node, expected: &Samples) {
    let path = format!("{ROUTE}/api/v1/export?match%5B%5D={METRIC}");
    let (code, body) = eventually("export backup probes", || {
        let reply = node.http("GET", &path, &[]).unwrap();
        (reply.0 != 503).then_some(reply)
    });
    assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
    let mut got = Samples::new();
    let mut seen = BTreeSet::new();
    for line in String::from_utf8(body).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let id = row["metric"]["id"].as_str().unwrap();
        assert_eq!(row["metric"], json!({"__name__": METRIC, "id": id}));
        assert!(seen.insert(id.to_owned()), "duplicate series {id}");
        let times = row["timestamps"].as_array().unwrap();
        let values = row["values"].as_array().unwrap();
        assert!(!times.is_empty(), "{row}");
        assert_eq!(times.len(), values.len(), "{row}");
        for (t, v) in times.iter().zip(values) {
            let key = (id.to_owned(), t.as_i64().unwrap());
            assert!(
                got.insert(key, v.as_f64().unwrap()).is_none(),
                "duplicate: {row}"
            );
        }
    }
    assert_eq!(&got, expected, "ingress {}", node.id);
}

fn ready_at(nodes: &[Node], version: u64) {
    wait_for_ready_ingresses(nodes);
    eventually(&format!("cluster version {version} on all voters"), || {
        nodes
            .iter()
            .all(|n| {
                n.status()
                    .is_ok_and(|s| s["raft"]["cluster_version"] == version)
            })
            .then_some(())
    });
}

#[test]
fn v2_backup_across_cluster_version_raise() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let rejected = root.join("rejected");
    fs::create_dir(&rejected).unwrap();
    let (mut nodes, source_tls, config) = prepare_storage_cluster_named(
        root,
        json!({"cluster": "compat-11", "route_key_shared_k": {"compat": 8}}),
        3,
        8,
        |peer| json!(peer),
    );
    // The last old voter holds the version at 1. Pin both ranges per child so a
    // parallel test or a parent environment override cannot change either side.
    for (node, build) in nodes.iter_mut().zip([NEXT, NEXT, OLD]) {
        node.start_with_options_and_env(&config, true, &[], &[(VERSIONS, build)]);
    }
    ready_at(&nodes, 1);
    for (node, max) in nodes.iter().zip([2, 2, 1]) {
        assert_eq!(
            node.status().unwrap()["raft"]["build"]["cluster_versions"],
            json!({"min": 1, "max": max}),
            "build on node {}",
            node.id
        );
    }
    let mut before = Samples::new();
    write_wave(&nodes[0], 1, &mut before);
    write_wave(&nodes[2], 2, &mut before);
    let rollback = Bundle::take(root, &nodes, &config, 1);

    stop_for_restart(&mut nodes[2]);
    nodes[2].start_with_options_and_env(&config, false, &[], &[(VERSIONS, NEXT)]);
    ready_at(&nodes, 2);
    crate::upgrade::wait_for_next_dual_coverage(&nodes[0], "RF=2 after the version raise");
    let mut latest = before.clone();
    write_wave(&nodes[1], 3, &mut latest);
    assert_samples(&nodes[0], &latest);
    let raised = Bundle::take(root, &nodes, &config, 2);

    stop_source(&mut nodes);
    let ca = root.join("rollback-ca");
    issue_for_nodes(&rollback.bin, &ca, 3);
    reject_v2(&mut raised.restore(&rejected.join("cluster"), &ca));
    reject_v2(
        raised
            .restore(&rejected.join("single"), &ca.join("node-2"))
            .args(["--node", "2"]),
    );
    assert!(
        fs::read_dir(&rejected).unwrap().next().is_none(),
        "rejected operation left output or staging files"
    );
    raised.verify(NEXT);
    raised.assert_unchanged();

    // Rollback on the old build and forward recovery on the next build start from
    // separate copies. Drop each cluster (and wait for its processes) before reuse.
    let next_ca = root.join("forward-ca");
    issue_for_nodes(&rollback.bin, &next_ca, 3);
    let recoveries = [("rollback", OLD, 1, &ca), ("forward", NEXT, 2, &next_ca)];
    for (name, build, version, issuer) in recoveries {
        let out = root.join(name);
        let digest = backup_digest(
            rollback.restore(&out, issuer).env(VERSIONS, build),
            "sha256=",
        );
        assert_eq!(digest, rollback.digest);
        assert_isolated_tls(&source_tls, &out);
        let restored = start_restored(&nodes, &rollback.bin, &out, issuer, &[(VERSIONS, build)]);
        ready_at(&restored, version);
        for node in &restored {
            assert!(
                node.status_as(&source_tls).is_err(),
                "node {} trusts source CA",
                node.id
            );
            assert_samples(node, &before);
        }
        let mut recovered = before.clone();
        write_wave(&restored[0], 4, &mut recovered);
        assert_samples(&restored[1], &recovered);
        drop(restored);
        rollback.assert_unchanged();
    }
}
