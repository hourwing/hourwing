// SPDX-License-Identifier: Apache-2.0

use super::*;

#[cfg(all(unix, debug_assertions))]
#[path = "strict_metadata/upgrade.rs"]
mod upgrade;

#[test]
fn strict_routes_and_durable_metadata_across_ingresses() {
    let temp = tempfile::tempdir().unwrap();
    let credentials = json!([
        {"bearer":"test-red","principal":"red","grants":[{"route":"red","access":"read_write"}]},
        {"bearer":"test-blue","principal":"blue","grants":[{"route":"blue:*","access":"read_write"}]},
        {"bearer":"test-ops","principal":"ops","grants":[{"route":"*","access":"read"}]}
    ]);
    fs::write(temp.path().join("tokens.json"), credentials.to_string()).unwrap();
    let (mut nodes, tls, manifest) = start_nodes(
        temp.path(),
        json!({
            "cluster": "strict-metadata", "require_route_key":true, "auth_tokens_file":"tokens.json",
            "self_monitoring":true, "self_monitoring_interval":"2s"
        }),
    );
    let ready = |nodes: &[Node]| {
        eventually("strict cluster ready", || {
            nodes
                .iter()
                .all(|n| n.http("GET", "/-/ready", &[]).is_ok_and(|r| r.0 == 200))
                .then_some(())
        })
    };
    ready(&nodes);

    for (tenant, token, value) in [("red", "test-red", 2.0), ("blue:app", "test-blue", 9.0)] {
        let mut raw = Vec::new();
        encode_series(
            &mut raw,
            &[("__name__", "measure")],
            &[Sample {
                timestamp: TIME_MS,
                value,
            }],
        );
        // Remote Write v1 MetricMetadata, gauge, family "measure" and tenant-specific help.
        let mut record = vec![8, 2, 0x12, 7];
        record.extend_from_slice(b"measure");
        record.extend_from_slice(&[0x22, tenant.len() as u8]);
        record.extend_from_slice(tenant.as_bytes());
        raw.extend_from_slice(&[0x1a, record.len() as u8]);
        raw.extend_from_slice(&record);
        let body = snappy_compress(&raw);
        let path = format!("/r/{tenant}/api/v1/write");
        eventually("authorized write", || {
            let (code, err) = nodes[0].request("POST", &path, &body, Some(token)).unwrap();
            if code == 503 {
                return None;
            }
            assert_eq!(code, 204, "{}", String::from_utf8_lossy(&err));
            Some(())
        });
        assert_eq!(nodes[0].request("POST", &path, &body, None).unwrap().0, 401);
        let other = if token == "test-red" {
            "test-blue"
        } else {
            "test-red"
        };
        assert_eq!(
            nodes[1]
                .request("POST", &path, &body, Some(other))
                .unwrap()
                .0,
            403
        );
    }
    let telemetry = "/r/hourwing-internal/api/v1/query?query=hourwing_self_up";
    eventually("process-local collector writes in strict mode", || {
        let (code, body) = nodes[0]
            .request("GET", telemetry, &[], Some("test-ops"))
            .unwrap();
        (code == 200
            && serde_json::from_slice::<Value>(&body).unwrap()["data"]["result"]
                .as_array()
                .is_some_and(|series| !series.is_empty()))
        .then_some(())
    });
    assert_eq!(
        nodes[0]
            .request("GET", telemetry, &[], Some("test-red"))
            .unwrap()
            .0,
        403
    );
    let inspect = |nodes: &[Node]| {
        for n in nodes {
            for (tenant, token, value) in [("red", "test-red", "2"), ("blue:app", "test-blue", "9")]
            {
                let query_path = format!("/r/{tenant}/api/v1/query?query=measure&time=1700000000");
                eventually("initial read leases after startup", || {
                    let (code, body) = n.request("GET", &query_path, &[], Some(token)).unwrap();
                    if code == 503 {
                        return None;
                    }
                    assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
                    Some(())
                });
                for (endpoint, expected) in [
                    (
                        "metadata?metric=measure",
                        json!({"measure":[{"type":"gauge","help":tenant,"unit":""}]}),
                    ),
                    (
                        "label/__name__/values?start=1699999999&end=1700000001",
                        json!(["measure"]),
                    ),
                ] {
                    let path = format!("/r/{tenant}/api/v1/{endpoint}");
                    let other = if token == "test-red" {
                        "test-blue"
                    } else {
                        "test-red"
                    };
                    assert_eq!(n.request("GET", &path, &[], Some(other)).unwrap().0, 403);
                    let (code, reply) = n.request("GET", &path, &[], Some(token)).unwrap();
                    assert_eq!(code, 200, "{}", String::from_utf8_lossy(&reply));
                    assert_eq!(
                        serde_json::from_slice::<Value>(&reply).unwrap()["data"],
                        expected
                    );
                }
                let path = format!("/r/{tenant}/api/v1/query?query=measure&time=1700000000");
                let (code, reply) = n.request("GET", &path, &[], Some(token)).unwrap();
                assert_eq!(code, 200, "{}", String::from_utf8_lossy(&reply));
                assert_eq!(
                    serde_json::from_slice::<Value>(&reply).unwrap()["data"]["result"][0]["value"]
                        [1],
                    value
                );
            }
            for path in ["/r/red/metrics", "/r/red/api/v1/status/cluster"] {
                for token in [None, Some("test-red"), Some("test-ops")] {
                    assert_eq!(n.request("GET", path, &[], token).unwrap().0, 404);
                }
            }
            for path in ["/metrics", "/api/v1/status/cluster"] {
                assert_eq!(n.request("GET", path, &[], None).unwrap().0, 401);
                assert_eq!(
                    n.request("GET", path, &[], Some("test-red")).unwrap().0,
                    403
                );
                assert_eq!(
                    n.request("GET", path, &[], Some("test-ops")).unwrap().0,
                    200
                );
            }
        }
    };
    inspect(&nodes);
    let external = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let gateway = Node {
        id: 0,
        external,
        peer: nodes[0].peer,
        dir: temp.path().to_owned(),
        tls: tls.clone(),
        child: Some(
            Command::new(manifest.with_file_name("hourwing-test-server"))
                .args(["--role", "gateway", "--tablet-config"])
                .arg(&manifest)
                .arg("--peer-tls-dir")
                .arg(tls.join("gateway"))
                .arg("--listen")
                .arg(external.to_string())
                .args(["--threads", "2"])
                .current_dir(temp.path())
                .stdout(Stdio::null())
                .stderr(File::create(temp.path().join("gateway.log")).unwrap())
                .spawn()
                .unwrap(),
        ),
    };
    ready(std::slice::from_ref(&gateway));
    inspect(std::slice::from_ref(&gateway));

    // Two replicas fail publication. A surviving in-memory copy must not make
    // a retry succeed before the other disks can actually store the metadata.
    let write_path = "/r/red/api/v1/write";
    let payload = snappy_compress(b"\x1a\x09\x08\x02\x12\x05fresh");
    let blockers: Vec<_> = nodes[..2]
        .iter()
        .map(|n| n.dir.join("disk/cluster_meta.json.tmp"))
        .collect();
    for blocker in &blockers {
        fs::create_dir(blocker).unwrap();
    }
    for _ in 0..2 {
        assert_eq!(
            gateway
                .request("POST", write_path, &payload, Some("test-red"))
                .unwrap()
                .0,
            503
        );
    }
    for blocker in blockers {
        fs::remove_dir(blocker).unwrap();
    }
    assert_eq!(
        gateway
            .request("POST", write_path, &payload, Some("test-red"))
            .unwrap()
            .0,
        204
    );
    drop(gateway);
    for n in &mut nodes {
        n.kill();
    }
    // An older deployment retained each description only on the original ingress disk.
    let legacy_path = nodes[2].dir.join("disk/cluster_meta.json");
    let mut old: Value = serde_json::from_slice(&fs::read(&legacy_path).unwrap()).unwrap();
    let old_scope = old["metadata_by_scope"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .find(|scope| scope["measure"][0]["help"] == "red")
        .unwrap();
    old_scope["legacy"] = json!([
        {"kind":"gauge","help":"old ingress only","unit":""},
        {"kind":"gauge","help":"second description","unit":""}
    ]);
    fs::write(legacy_path, serde_json::to_vec(&old).unwrap()).unwrap();
    for n in &mut nodes {
        n.start(&manifest, false);
    }
    ready(&nodes);
    inspect(&nodes);
    for n in &nodes {
        let path = "/r/red/api/v1/metadata?metric=legacy&limit=1&limit_per_metric=1";
        let (code, reply) = n.request("GET", path, &[], Some("test-red")).unwrap();
        assert_eq!(code, 200);
        assert_eq!(
            serde_json::from_slice::<Value>(&reply).unwrap()["data"],
            json!({"legacy":[{"type":"gauge","help":"old ingress only","unit":""}]})
        );
        let persisted: Value =
            serde_json::from_slice(&fs::read(n.dir.join("disk/cluster_meta.json")).unwrap())
                .unwrap();
        assert!(persisted["metadata_by_scope"]
            .as_object()
            .unwrap()
            .values()
            .any(|scope| scope.get("fresh").is_some()));
    }
    let token = temp.path().join("admin-token");
    fs::write(&token, b"test-ops\n").unwrap();
    let status = Command::new(manifest.with_file_name("hourwing-test-server"))
        .args(["status", "--url"])
        .arg(format!("http://{}", nodes[2].external))
        .arg("--bearer-token-file")
        .arg(token)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&status.stdout).unwrap()["status"],
        "success"
    );
}
