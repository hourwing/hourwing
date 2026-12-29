// SPDX-License-Identifier: Apache-2.0
//! Strict multi-tenant durable metric metadata verification across rolling upgrade, mixed-version
//! serving, pre-raise rollback to the previous build range, cluster-version raise, post-raise
//! downgrade startup refusal, and full three-process cold restart on preserved disks
//! (`HOURWING-PLAN.md` §2.1 `v1.0` formal compatibility policy, `docs/compatibility.md` HTTP API,
//! item 150).
//!
//! Single-binary simulation boundary vs real release binary pairs:
//! Every process in this test runs the same compiled debug `hourwing` binary with
//! `HOURWING_TEST_VERSIONS` overriding only the advertised `peer` and `cluster` version ranges
//! (`OLD = peer=1..=1,cluster=1..=1`, `NEXT = peer=1..=2,cluster=1..=2`; ignored by release
//! builds). This exercises real three-process mTLS handshakes, `PRESENCE` build reporting,
//! cluster-version raise barriers, strict route and bearer-token authorization, Remote Write v1
//! ingestion (`/r/{tenant}/api/v1/write`), `METADATA_WRITE`/`METADATA_READ` quorum persistence,
//! HTTP `/r/{tenant}/api/v1/metadata`, `/r/{tenant}/api/v1/query`, and `/api/v1/status/cluster`
//! responses, on-disk survival across `SIGTERM` rolling restarts/rollbacks and full cold restart,
//! and post-raise older-build startup refusal. It does NOT claim verified wire, Raft catalog, or
//! on-disk serialization compatibility between two distinct released binaries (for example
//! `v0.1.0` vs a future `v0.2.0`), which still requires real release-pair testing once two
//! releases exist.
//!
//! Append-only metadata catalog coverage:
//! `hourwing-cluster`'s `MetadataCatalog` is append-only per `(scope, family)` with exact
//! `(type, help, unit)` deduplication (up to `MAX_PER_FAMILY = 8`) rather than in-place
//! overwriting. This test therefore verifies both:
//! - Distinct stage-scoped metric families shared identically by both tenants (`red` and
//!   `blue:app`) with tenant-distinct `help`, non-empty `unit`, and `type`, asserting exact
//!   per-stage provenance and single-entry JSON equality; and
//! - A shared multi-stage family (`strict_meta_shared`) that accumulates additional distinct
//!   `(type, help, unit)` descriptions across pre-upgrade, mixed-version, and post-raise phases
//!   for both tenants, asserting exact deduplicated set equality and `limit`/`limit_per_metric`
//!   behaviour without relying on merge order across peers.

use super::*;

const VERSIONS: &str = "HOURWING_TEST_VERSIONS";
const OLD: &str = "peer=1..=1,cluster=1..=1";
const NEXT: &str = "peer=1..=2,cluster=1..=2";
const STARTUP_REFUSAL: &str =
    "raft-state.json is at cluster version 2, and this build runs cluster versions 1";
const TABLETS: u16 = 16;
const OPS_TOKEN: &str = "test-ops";

#[derive(Clone, Copy)]
struct Tenant {
    route: &'static str,
    token: &'static str,
    other_token: &'static str,
    is_red: bool,
}

const RED: Tenant = Tenant {
    route: "red",
    token: "test-red",
    other_token: "test-blue",
    is_red: true,
};

const BLUE: Tenant = Tenant {
    route: "blue:app",
    token: "test-blue",
    other_token: "test-red",
    is_red: false,
};

const TENANTS: [Tenant; 2] = [RED, BLUE];

#[derive(Clone, Copy)]
struct MetaSpec {
    family: &'static str,
    kind: &'static str,
    red_help: &'static str,
    red_unit: &'static str,
    blue_help: &'static str,
    blue_unit: &'static str,
}

impl MetaSpec {
    const fn help_for(self, tenant: Tenant) -> &'static str {
        if tenant.is_red {
            self.red_help
        } else {
            self.blue_help
        }
    }

    const fn unit_for(self, tenant: Tenant) -> &'static str {
        if tenant.is_red {
            self.red_unit
        } else {
            self.blue_unit
        }
    }

    fn json_for(self, tenant: Tenant) -> Value {
        json!({
            "type": self.kind,
            "help": self.help_for(tenant),
            "unit": self.unit_for(tenant),
        })
    }

    fn tuple_for(self, tenant: Tenant) -> (String, String, String) {
        (
            self.kind.to_owned(),
            self.help_for(tenant).to_owned(),
            self.unit_for(tenant).to_owned(),
        )
    }
}

#[derive(Clone, Copy)]
struct StageWave {
    stage: &'static str,
    offset_secs: i64,
    stage_metric: MetaSpec,
    shared_update: Option<MetaSpec>,
    red_value: u64,
    blue_value: u64,
    shared_red_value: u64,
    shared_blue_value: u64,
}

impl StageWave {
    const fn timestamp_ms(self) -> i64 {
        TIME_MS + self.offset_secs * 1000
    }

    const fn timestamp_sec(self) -> i64 {
        TIME_MS / 1000 + self.offset_secs
    }

    const fn value_for(self, tenant: Tenant) -> u64 {
        if tenant.is_red {
            self.red_value
        } else {
            self.blue_value
        }
    }

    const fn shared_value_for(self, tenant: Tenant) -> u64 {
        if tenant.is_red {
            self.shared_red_value
        } else {
            self.shared_blue_value
        }
    }
}

fn put_uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn proto_len_field(out: &mut Vec<u8>, field_number: u64, bytes: &[u8]) {
    put_uvarint(out, (field_number << 3) | 2);
    put_uvarint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

/// Encodes a Prometheus Remote Write v1 `MetricMetadata` entry (WriteRequest field 3) with
/// `type` (1), `metric_family_name` (2), `help` (4), and `unit` (5).
fn encode_rw1_metadata(out: &mut Vec<u8>, kind: &str, family: &str, help: &str, unit: &str) {
    let kind_code: u64 = match kind {
        "counter" => 1,
        "gauge" => 2,
        "histogram" => 3,
        "gaugehistogram" => 4,
        "summary" => 5,
        "info" => 6,
        "stateset" => 7,
        _ => panic!("unsupported MetricMetadata kind {kind:?}"),
    };
    let mut record = Vec::new();
    put_uvarint(&mut record, 1 << 3);
    put_uvarint(&mut record, kind_code);
    proto_len_field(&mut record, 2, family.as_bytes());
    if !help.is_empty() {
        proto_len_field(&mut record, 4, help.as_bytes());
    }
    if !unit.is_empty() {
        proto_len_field(&mut record, 5, unit.as_bytes());
    }
    proto_len_field(out, 3, &record);
}

fn build_wave_payload(tenant: Tenant, wave: StageWave) -> Vec<u8> {
    let mut raw = Vec::new();
    let timestamp = wave.timestamp_ms();
    encode_series(
        &mut raw,
        &[("__name__", wave.stage_metric.family)],
        &[Sample {
            timestamp,
            value: wave.value_for(tenant) as f64,
        }],
    );
    encode_rw1_metadata(
        &mut raw,
        wave.stage_metric.kind,
        wave.stage_metric.family,
        wave.stage_metric.help_for(tenant),
        wave.stage_metric.unit_for(tenant),
    );
    if let Some(shared) = wave.shared_update {
        encode_series(
            &mut raw,
            &[("__name__", shared.family)],
            &[Sample {
                timestamp,
                value: wave.shared_value_for(tenant) as f64,
            }],
        );
        encode_rw1_metadata(
            &mut raw,
            shared.kind,
            shared.family,
            shared.help_for(tenant),
            shared.unit_for(tenant),
        );
    }
    snappy_compress(&raw)
}

fn build_unauthorized_probe_payload(timestamp: i64) -> Vec<u8> {
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[("__name__", "unauthorized_probe")],
        &[Sample {
            timestamp,
            value: 999.0,
        }],
    );
    encode_rw1_metadata(
        &mut raw,
        "gauge",
        "unauthorized_probe",
        "must never persist across strict auth boundary",
        "leaks",
    );
    snappy_compress(&raw)
}

fn start_node_release(node: &mut Node, config: &Path, bootstrap: bool, versions: &str) {
    node.start_with_options_and_env(config, bootstrap, &[], &[(VERSIONS, versions)]);
}

/// Planned shutdown (`SIGTERM`) preserving the node's on-disk state.
fn stop_node_gracefully(node: &mut Node) {
    let mut child = node.child.take().expect("node running");
    let signal = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(signal.success(), "send SIGTERM to node {}", node.id);
    let exit = child.wait().unwrap();
    assert!(exit.success(), "planned stop of node {}: {exit:?}", node.id);
}

fn retry_request(
    label: &str,
    node: &Node,
    method: &str,
    path: &str,
    body: &[u8],
    token: Option<&str>,
) -> (u16, Vec<u8>) {
    eventually(label, || match node.request(method, path, body, token) {
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Ok((503, _)) => None,
        Ok(reply) => Some(reply),
        Err(err) => panic!("{label}: transport error: {err}"),
    })
}

/// Waits without fixed sleeps until all three nodes report `/-/ready`, agree on the Raft leader
/// and catalog, announce the expected per-node version ranges locally and in the leader's
/// `PRESENCE` build map, and apply `expected_cluster_version`.
fn wait_for_cluster_convergence(
    nodes: &[Node],
    expected_cluster_version: u64,
    expected_node_max: [u64; 3],
    label: &str,
) -> u64 {
    assert_eq!(nodes.len(), 3);
    eventually(label, || {
        let all_ready = nodes.iter().all(|node| {
            node.http("GET", "/-/ready", &[])
                .is_ok_and(|reply| reply.0 == 200)
        });
        if !all_ready {
            return None;
        }
        let states = nodes
            .iter()
            .map(|node| node.status().ok())
            .collect::<Option<Vec<_>>>()?;
        let leader = states[0]["raft"]["leader"].as_u64()?;
        let leader_idx = usize::try_from(leader.checked_sub(1)?).ok()?;
        if leader_idx >= states.len() {
            return None;
        }
        let leader_builds = &states[leader_idx]["raft"]["builds"];
        for (idx, (node, state)) in nodes.iter().zip(&states).enumerate() {
            let raft = &state["raft"];
            let applied = raft["cluster_version"].as_u64()?;
            if expected_cluster_version == 1 {
                assert_eq!(
                    applied, 1,
                    "{label}: premature cluster version raise on node {}",
                    node.id
                );
            }
            let expected_range = json!({"min": 1, "max": expected_node_max[idx]});
            let announced = &leader_builds[node.id.to_string()]["build"];
            if applied != expected_cluster_version
                || raft["leader"] != leader
                || raft["catalog_version"].as_u64().unwrap_or(0) < 2
                || raft["members"] != json!([1, 2, 3])
                || raft["storage_nodes"] != json!([1, 2, 3])
                || raft["build"]["cluster_versions"] != expected_range
                || raft["build"]["peer_protocol"] != expected_range
                || announced["cluster_versions"] != expected_range
                || announced["peer_protocol"] != expected_range
            {
                return None;
            }
        }
        Some(leader)
    })
}

/// Verifies `GET /api/v1/status/cluster` through real HTTP under strict auth (`401` anonymous,
/// `403` tenant token, `200` platform admin token) and checks reported `cluster_version` and
/// per-node `build` ranges.
fn assert_status_http_versions(
    node: &Node,
    expected_cluster_version: u64,
    expected_node_max: [u64; 3],
    label: &str,
) {
    assert_eq!(
        retry_request(
            &format!("{label} status unauth"),
            node,
            "GET",
            "/api/v1/status/cluster",
            &[],
            None,
        )
        .0,
        401,
        "{label}: unauthenticated /api/v1/status/cluster must return 401"
    );
    assert_eq!(
        retry_request(
            &format!("{label} status tenant forbidden"),
            node,
            "GET",
            "/api/v1/status/cluster",
            &[],
            Some(RED.token),
        )
        .0,
        403,
        "{label}: tenant token on /api/v1/status/cluster must return 403"
    );
    assert_eq!(
        retry_request(
            &format!("{label} tenant-prefixed status not found"),
            node,
            "GET",
            "/r/red/api/v1/status/cluster",
            &[],
            Some(OPS_TOKEN),
        )
        .0,
        404,
        "{label}: tenant-prefixed /api/v1/status/cluster must return 404"
    );
    eventually(&format!("{label} HTTP status versions"), || {
        let (code, body) = node
            .request("GET", "/api/v1/status/cluster", &[], Some(OPS_TOKEN))
            .ok()?;
        if code == 503 {
            return None;
        }
        assert_eq!(code, 200, "{label}: {}", String::from_utf8_lossy(&body));
        let view: Value = serde_json::from_slice(&body).ok()?;
        if view["status"] != "success"
            || view["data"]["raft"]["cluster_version"] != expected_cluster_version
        {
            return None;
        }
        let rows = view["data"]["nodes"].as_array()?;
        if rows.len() != 3 {
            return None;
        }
        let matched = (1..=3usize).all(|node_id| {
            let expected_range = json!({"min": 1, "max": expected_node_max[node_id - 1]});
            rows.iter().any(|row| {
                row["node_id"] == node_id as u64
                    && row["reachable"] == true
                    && row["build"]["cluster_versions"] == expected_range
                    && row["build"]["peer_protocol"] == expected_range
            })
        });
        matched.then_some(())
    });
}

fn write_wave_both_tenants(ingress: &Node, wave: StageWave) {
    let forbidden_body = build_unauthorized_probe_payload(wave.timestamp_ms());
    for tenant in TENANTS {
        let path = format!("/r/{}/api/v1/write", tenant.route);
        let payload = build_wave_payload(tenant, wave);
        let (code, body) = retry_request(
            &format!(
                "write {} for {} on node {}",
                wave.stage, tenant.route, ingress.id
            ),
            ingress,
            "POST",
            &path,
            &payload,
            Some(tenant.token),
        );
        assert_eq!(
            code,
            204,
            "write {} for {} on node {}: {}",
            wave.stage,
            tenant.route,
            ingress.id,
            String::from_utf8_lossy(&body)
        );

        // Unauthorized, cross-tenant, read-only admin, and unrouted writes must be rejected and
        // must never introduce `unauthorized_probe` into either tenant's metadata catalog.
        assert_eq!(
            retry_request(
                &format!("unauth write {} {}", wave.stage, tenant.route),
                ingress,
                "POST",
                &path,
                &forbidden_body,
                None,
            )
            .0,
            401
        );
        assert_eq!(
            retry_request(
                &format!("cross-tenant write {} {}", wave.stage, tenant.route),
                ingress,
                "POST",
                &path,
                &forbidden_body,
                Some(tenant.other_token),
            )
            .0,
            403
        );
        assert_eq!(
            retry_request(
                &format!("read-only ops write {} {}", wave.stage, tenant.route),
                ingress,
                "POST",
                &path,
                &forbidden_body,
                Some(OPS_TOKEN),
            )
            .0,
            403
        );
        assert_eq!(
            retry_request(
                &format!("unrouted write {} {}", wave.stage, tenant.route),
                ingress,
                "POST",
                "/api/v1/write",
                &forbidden_body,
                Some(tenant.token),
            )
            .0,
            401
        );
    }
}

fn canonical_metadata_entries(
    entries: &[Value],
    context: &str,
) -> BTreeSet<(String, String, String)> {
    let mut set = BTreeSet::new();
    for entry in entries {
        let obj = entry
            .as_object()
            .unwrap_or_else(|| panic!("{context}: metadata entry is not an object: {entry}"));
        assert_eq!(
            obj.len(),
            3,
            "{context}: unexpected extra fields in metadata entry: {entry}"
        );
        let kind = obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("{context}: missing string `type`: {entry}"))
            .to_owned();
        let help = obj
            .get("help")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("{context}: missing string `help`: {entry}"))
            .to_owned();
        let unit = obj
            .get("unit")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("{context}: missing string `unit`: {entry}"))
            .to_owned();
        assert!(
            set.insert((kind, help, unit)),
            "{context}: duplicate metadata entry in response: {entries:?}"
        );
    }
    set
}

fn assert_no_cross_tenant_leak(
    raw_body: &[u8],
    other_tenant: Tenant,
    written_waves: &[StageWave],
    context: &str,
) {
    let text = String::from_utf8_lossy(raw_body);
    assert!(
        !text.contains("unauthorized_probe") && !text.contains("must never persist"),
        "{context}: rejected unauthorized metadata leaked into response: {text}"
    );
    for wave in written_waves {
        let other_help = wave.stage_metric.help_for(other_tenant);
        let other_unit = wave.stage_metric.unit_for(other_tenant);
        assert!(
            !text.contains(other_help),
            "{context}: other tenant help {other_help:?} leaked into response: {text}"
        );
        assert!(
            !text.contains(other_unit),
            "{context}: other tenant unit {other_unit:?} leaked into response: {text}"
        );
        if let Some(shared) = wave.shared_update {
            let shared_other_help = shared.help_for(other_tenant);
            let shared_other_unit = shared.unit_for(other_tenant);
            assert!(
                !text.contains(shared_other_help),
                "{context}: other tenant shared help {shared_other_help:?} leaked: {text}"
            );
            assert!(
                !text.contains(shared_other_unit),
                "{context}: other tenant shared unit {shared_other_unit:?} leaked: {text}"
            );
        }
    }
}

fn assert_query_sample(
    node: &Node,
    tenant: Tenant,
    metric: &str,
    timestamp_sec: i64,
    expected_value: u64,
    context: &str,
) {
    let path = format!(
        "/r/{}/api/v1/query?query={metric}&time={timestamp_sec}",
        tenant.route
    );
    let (code, body) = retry_request(context, node, "GET", &path, &[], Some(tenant.token));
    assert_eq!(code, 200, "{context}: {}", String::from_utf8_lossy(&body));
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(reply["status"], "success", "{context}: {reply}");
    assert_eq!(reply["data"]["resultType"], "vector", "{context}: {reply}");
    let results = reply["data"]["result"].as_array().unwrap();
    assert_eq!(
        results.len(),
        1,
        "{context}: expected 1 series, got {reply}"
    );
    assert_eq!(
        results[0]["metric"]["__name__"], metric,
        "{context}: {reply}"
    );
    assert_eq!(
        results[0]["value"][1],
        expected_value.to_string(),
        "{context}: {reply}"
    );
}

fn assert_tenant_views_on_ingress(node: &Node, written_waves: &[StageWave], stage_label: &str) {
    assert!(!written_waves.is_empty());
    let latest = *written_waves.last().unwrap();

    for tenant in TENANTS {
        let other = if tenant.is_red { BLUE } else { RED };
        let ctx = format!("{stage_label} node={} tenant={}", node.id, tenant.route);

        // Build expected family -> entries for this tenant.
        let mut expected_stage_families: BTreeMap<&'static str, Value> = BTreeMap::new();
        let mut expected_shared: BTreeSet<(String, String, String)> = BTreeSet::new();
        for wave in written_waves {
            expected_stage_families.insert(
                wave.stage_metric.family,
                json!([wave.stage_metric.json_for(tenant)]),
            );
            if let Some(shared) = wave.shared_update {
                assert!(expected_shared.insert(shared.tuple_for(tenant)));
            }
        }

        // 1. Unfiltered `/r/{tenant}/api/v1/metadata`: exact family set, exact per-stage records,
        //    exact deduplicated shared-family set, and zero cross-tenant leakage.
        let all_path = format!("/r/{}/api/v1/metadata", tenant.route);
        let (code, body) = retry_request(
            &format!("{ctx} metadata all"),
            node,
            "GET",
            &all_path,
            &[],
            Some(tenant.token),
        );
        assert_eq!(code, 200, "{ctx}: {}", String::from_utf8_lossy(&body));
        assert_no_cross_tenant_leak(&body, other, written_waves, &format!("{ctx} all"));
        let all_reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(all_reply["status"], "success", "{ctx}: {all_reply}");
        let all_data = all_reply["data"].as_object().unwrap();

        let mut expected_keys: BTreeSet<&str> = expected_stage_families.keys().copied().collect();
        if !expected_shared.is_empty() {
            expected_keys.insert("strict_meta_shared");
        }
        let actual_keys: BTreeSet<&str> = all_data.keys().map(String::as_str).collect();
        assert_eq!(
            actual_keys, expected_keys,
            "{ctx}: family key mismatch: {all_reply}"
        );

        for (&family, expected_arr) in &expected_stage_families {
            assert_eq!(
                &all_data[family], expected_arr,
                "{ctx}: unfiltered family {family} mismatch"
            );
        }
        if !expected_shared.is_empty() {
            let got_shared = all_data["strict_meta_shared"].as_array().unwrap();
            assert_eq!(
                got_shared.len(),
                expected_shared.len(),
                "{ctx}: unfiltered strict_meta_shared count mismatch: {got_shared:?}"
            );
            assert_eq!(
                canonical_metadata_entries(got_shared, &format!("{ctx} all shared")),
                expected_shared,
                "{ctx}: unfiltered strict_meta_shared set mismatch"
            );
        }

        // 2. Per-metric filtered `/r/{tenant}/api/v1/metadata?metric={family}` for every stage.
        for (&family, expected_arr) in &expected_stage_families {
            let metric_path = format!("/r/{}/api/v1/metadata?metric={family}", tenant.route);
            let (code, body) = retry_request(
                &format!("{ctx} metadata metric={family}"),
                node,
                "GET",
                &metric_path,
                &[],
                Some(tenant.token),
            );
            assert_eq!(
                code,
                200,
                "{ctx} {family}: {}",
                String::from_utf8_lossy(&body)
            );
            assert_no_cross_tenant_leak(&body, other, written_waves, &format!("{ctx} {family}"));
            let reply: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(reply["status"], "success", "{ctx} {family}: {reply}");
            assert_eq!(
                reply["data"],
                json!({ (family): expected_arr }),
                "{ctx}: filtered metadata mismatch for {family}"
            );
        }

        // 3. Filtered shared anchor family + `limit=1&limit_per_metric=1` once multiple entries
        //    have accumulated across phases.
        if !expected_shared.is_empty() {
            let shared_path = format!(
                "/r/{}/api/v1/metadata?metric=strict_meta_shared",
                tenant.route
            );
            let (code, body) = retry_request(
                &format!("{ctx} metadata shared"),
                node,
                "GET",
                &shared_path,
                &[],
                Some(tenant.token),
            );
            assert_eq!(
                code,
                200,
                "{ctx} shared: {}",
                String::from_utf8_lossy(&body)
            );
            assert_no_cross_tenant_leak(&body, other, written_waves, &format!("{ctx} shared"));
            let reply: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(reply["status"], "success", "{ctx} shared: {reply}");
            let obj = reply["data"].as_object().unwrap();
            assert_eq!(obj.len(), 1, "{ctx} shared: {reply}");
            let got_shared = obj["strict_meta_shared"].as_array().unwrap();
            assert_eq!(
                got_shared.len(),
                expected_shared.len(),
                "{ctx} shared: {reply}"
            );
            assert_eq!(
                canonical_metadata_entries(got_shared, &format!("{ctx} filtered shared")),
                expected_shared,
                "{ctx} filtered shared set mismatch"
            );

            if expected_shared.len() >= 2 {
                let bounded_path = format!(
                    "/r/{}/api/v1/metadata?metric=strict_meta_shared&limit=1&limit_per_metric=1",
                    tenant.route
                );
                let (code, body) = retry_request(
                    &format!("{ctx} metadata shared bounded"),
                    node,
                    "GET",
                    &bounded_path,
                    &[],
                    Some(tenant.token),
                );
                assert_eq!(
                    code,
                    200,
                    "{ctx} bounded: {}",
                    String::from_utf8_lossy(&body)
                );
                assert_no_cross_tenant_leak(&body, other, written_waves, &format!("{ctx} bounded"));
                let reply: Value = serde_json::from_slice(&body).unwrap();
                let bounded = reply["data"]["strict_meta_shared"].as_array().unwrap();
                assert_eq!(bounded.len(), 1, "{ctx} bounded: {reply}");
                let bounded_set =
                    canonical_metadata_entries(bounded, &format!("{ctx} bounded shared"));
                assert!(
                    bounded_set.is_subset(&expected_shared),
                    "{ctx} bounded entry not in expected tenant set: {bounded_set:?}"
                );
            }
        }

        // 4. Platform admin read-only token (`test-ops`) querying a single tenant route sees only
        //    that route's metadata (never merged with the other tenant).
        let latest_family = latest.stage_metric.family;
        let latest_meta_path =
            format!("/r/{}/api/v1/metadata?metric={latest_family}", tenant.route);
        let (code, body) = retry_request(
            &format!("{ctx} ops metadata"),
            node,
            "GET",
            &latest_meta_path,
            &[],
            Some(OPS_TOKEN),
        );
        assert_eq!(code, 200, "{ctx} ops: {}", String::from_utf8_lossy(&body));
        assert_no_cross_tenant_leak(&body, other, written_waves, &format!("{ctx} ops"));
        let ops_reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            ops_reply["data"],
            json!({ (latest_family): [latest.stage_metric.json_for(tenant)] }),
            "{ctx} ops metadata mismatch"
        );

        // 5. Strict authorization enforcement on metadata & query endpoints.
        assert_eq!(
            retry_request(
                &format!("{ctx} cross-tenant metadata all"),
                node,
                "GET",
                &all_path,
                &[],
                Some(tenant.other_token),
            )
            .0,
            403
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} cross-tenant metadata metric"),
                node,
                "GET",
                &latest_meta_path,
                &[],
                Some(tenant.other_token),
            )
            .0,
            403
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} unauth metadata metric"),
                node,
                "GET",
                &latest_meta_path,
                &[],
                None,
            )
            .0,
            401
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} unrouted metadata with tenant token"),
                node,
                "GET",
                &format!("/api/v1/metadata?metric={latest_family}"),
                &[],
                Some(tenant.token),
            )
            .0,
            401
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} unrouted metadata anonymous"),
                node,
                "GET",
                &format!("/api/v1/metadata?metric={latest_family}"),
                &[],
                None,
            )
            .0,
            401
        );

        let latest_query_path = format!(
            "/r/{}/api/v1/query?query={latest_family}&time={}",
            tenant.route,
            latest.timestamp_sec()
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} cross-tenant query"),
                node,
                "GET",
                &latest_query_path,
                &[],
                Some(tenant.other_token),
            )
            .0,
            403
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} unauth query"),
                node,
                "GET",
                &latest_query_path,
                &[],
                None,
            )
            .0,
            401
        );

        // 6. Metric value readback for every confirmed wave (both stage family and shared anchor).
        for wave in written_waves {
            assert_query_sample(
                node,
                tenant,
                wave.stage_metric.family,
                wave.timestamp_sec(),
                wave.value_for(tenant),
                &format!("{ctx} query {}", wave.stage),
            );
            if let Some(shared) = wave.shared_update {
                assert_query_sample(
                    node,
                    tenant,
                    shared.family,
                    wave.timestamp_sec(),
                    wave.shared_value_for(tenant),
                    &format!("{ctx} query shared {}", wave.stage),
                );
            }
        }
    }
}

fn assert_tenant_views_across_ingresses(
    nodes: &[Node],
    live_indices: &[usize],
    written_waves: &[StageWave],
    stage_label: &str,
) {
    for &idx in live_indices {
        assert_tenant_views_on_ingress(&nodes[idx], written_waves, stage_label);
    }
}

#[test]
fn strict_tenant_metadata_survives_rolling_upgrade_rollback_raise_and_cold_restart() {
    let temp = tempfile::tempdir().unwrap();
    let credentials = json!([
        {"bearer": "test-red",  "principal": "red",  "grants": [{"route": "red",    "access": "read_write"}]},
        {"bearer": "test-blue", "principal": "blue", "grants": [{"route": "blue:*", "access": "read_write"}]},
        {"bearer": "test-ops",  "principal": "ops",  "grants": [{"route": "*",      "access": "read"}]}
    ]);
    fs::write(temp.path().join("tokens.json"), credentials.to_string()).unwrap();

    let (mut nodes, _, config) = prepare_storage_cluster_named(
        temp.path(),
        json!({
            "cluster": "strict-metadata-upgrade",
            "require_route_key": true,
            "auth_tokens_file": "tokens.json"
        }),
        3,
        TABLETS,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        start_node_release(node, &config, true, OLD);
    }

    // Phase 1: All three nodes start on OLD (cluster_version = 1).
    let leader = wait_for_cluster_convergence(
        &nodes,
        1,
        [1, 1, 1],
        "initial [OLD, OLD, OLD] at cluster version 1",
    );
    wait_for_dual_coverage(&nodes[(leader - 1) as usize], "initial RF=2 dual coverage");
    assert_status_http_versions(&nodes[0], 1, [1, 1, 1], "pre-upgrade");

    let w0 = StageWave {
        stage: "pre_upgrade",
        offset_secs: 0,
        stage_metric: MetaSpec {
            family: "strict_meta_pre",
            kind: "gauge",
            red_help: "red pre-upgrade queue depth",
            red_unit: "items",
            blue_help: "blue pre-upgrade memory footprint",
            blue_unit: "bytes",
        },
        shared_update: Some(MetaSpec {
            family: "strict_meta_shared",
            kind: "gauge",
            red_help: "red shared v1 initial latency",
            red_unit: "milliseconds",
            blue_help: "blue shared v1 initial traffic",
            blue_unit: "requests",
        }),
        red_value: 11,
        blue_value: 21,
        shared_red_value: 101,
        shared_blue_value: 501,
    };
    write_wave_both_tenants(&nodes[0], w0);
    let mut written_waves = vec![w0];
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "pre-upgrade");

    // Phase 2: Rolling upgrade node 1 -> [NEXT, OLD, OLD], cluster_version held at 1.
    stop_node_gracefully(&mut nodes[0]);
    start_node_release(&mut nodes[0], &config, false, NEXT);
    let leader = wait_for_cluster_convergence(
        &nodes,
        1,
        [2, 1, 1],
        "mixed [NEXT, OLD, OLD] held at cluster version 1",
    );
    wait_for_dual_coverage(
        &nodes[(leader - 1) as usize],
        "mixed [NEXT, OLD, OLD] RF=2 dual coverage",
    );
    assert_status_http_versions(&nodes[0], 1, [2, 1, 1], "mixed-1(NEXT)");
    assert_status_http_versions(&nodes[1], 1, [2, 1, 1], "mixed-1(OLD)");
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "mixed-1-pre");

    let w1 = StageWave {
        stage: "mixed_next_ingress",
        offset_secs: 10,
        stage_metric: MetaSpec {
            family: "strict_meta_mixed_next",
            kind: "counter",
            red_help: "red mixed-version ops via NEXT ingress",
            red_unit: "operations",
            blue_help: "blue mixed-version volume via NEXT ingress",
            blue_unit: "kilobytes",
        },
        shared_update: Some(MetaSpec {
            family: "strict_meta_shared",
            kind: "gauge",
            red_help: "red shared mixed-version NEXT duration",
            red_unit: "seconds",
            blue_help: "blue shared mixed-version NEXT frames",
            blue_unit: "packets",
        }),
        red_value: 12,
        blue_value: 22,
        shared_red_value: 102,
        shared_blue_value: 502,
    };
    write_wave_both_tenants(&nodes[0], w1);
    written_waves.push(w1);

    let w2 = StageWave {
        stage: "mixed_old_ingress",
        offset_secs: 20,
        stage_metric: MetaSpec {
            family: "strict_meta_mixed_old",
            kind: "gauge",
            red_help: "red mixed-version thermal via OLD ingress",
            red_unit: "celsius",
            blue_help: "blue mixed-version load via OLD ingress",
            blue_unit: "percent",
        },
        shared_update: None,
        red_value: 13,
        blue_value: 23,
        shared_red_value: 0,
        shared_blue_value: 0,
    };
    write_wave_both_tenants(&nodes[2], w2);
    written_waves.push(w2);
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "mixed-1-writes");

    // Phase 3: Upgrade node 2 -> [NEXT, NEXT, OLD] (still held at v1), write through NEXT, then
    // roll node 2 back to OLD on the same disk before cluster_version is raised.
    stop_node_gracefully(&mut nodes[1]);
    start_node_release(&mut nodes[1], &config, false, NEXT);
    let leader = wait_for_cluster_convergence(
        &nodes,
        1,
        [2, 2, 1],
        "mixed [NEXT, NEXT, OLD] held at cluster version 1",
    );
    wait_for_dual_coverage(
        &nodes[(leader - 1) as usize],
        "mixed [NEXT, NEXT, OLD] RF=2 dual coverage",
    );
    assert_status_http_versions(&nodes[1], 1, [2, 2, 1], "mixed-2(NEXT)");

    let w3 = StageWave {
        stage: "mixed_two_next",
        offset_secs: 30,
        stage_metric: MetaSpec {
            family: "strict_meta_two_next",
            kind: "counter",
            red_help: "red pre-rollback count on two-NEXT cluster",
            red_unit: "events",
            blue_help: "blue pre-rollback batch on two-NEXT cluster",
            blue_unit: "messages",
        },
        shared_update: None,
        red_value: 14,
        blue_value: 24,
        shared_red_value: 0,
        shared_blue_value: 0,
    };
    write_wave_both_tenants(&nodes[1], w3);
    written_waves.push(w3);
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "mixed-2-writes");

    // Pre-raise rollback: stop node 2 cleanly and restart it on OLD using the preserved disk.
    stop_node_gracefully(&mut nodes[1]);
    start_node_release(&mut nodes[1], &config, false, OLD);
    let leader = wait_for_cluster_convergence(
        &nodes,
        1,
        [2, 1, 1],
        "pre-raise rollback [NEXT, OLD, OLD] held at cluster version 1",
    );
    wait_for_dual_coverage(
        &nodes[(leader - 1) as usize],
        "pre-raise rollback RF=2 dual coverage",
    );
    assert_status_http_versions(&nodes[1], 1, [2, 1, 1], "rollback(OLD)");
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "rollback-read");

    let w4 = StageWave {
        stage: "rollback_old_ingress",
        offset_secs: 40,
        stage_metric: MetaSpec {
            family: "strict_meta_rollback",
            kind: "gauge",
            red_help: "red post-rollback sockets on OLD node-2",
            red_unit: "connections",
            blue_help: "blue post-rollback clients on OLD node-2",
            blue_unit: "sessions",
        },
        shared_update: None,
        red_value: 15,
        blue_value: 25,
        shared_red_value: 0,
        shared_blue_value: 0,
    };
    write_wave_both_tenants(&nodes[1], w4);
    written_waves.push(w4);
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "rollback-write");

    // Phase 4: Re-upgrade node 2 and upgrade node 3 -> cluster_version raises 1 -> 2.
    stop_node_gracefully(&mut nodes[1]);
    start_node_release(&mut nodes[1], &config, false, NEXT);
    let leader = wait_for_cluster_convergence(
        &nodes,
        1,
        [2, 2, 1],
        "re-upgraded [NEXT, NEXT, OLD] held at cluster version 1",
    );
    wait_for_dual_coverage(
        &nodes[(leader - 1) as usize],
        "re-upgraded node-2 RF=2 dual coverage",
    );

    stop_node_gracefully(&mut nodes[2]);
    start_node_release(&mut nodes[2], &config, false, NEXT);
    let leader = wait_for_cluster_convergence(
        &nodes,
        2,
        [2, 2, 2],
        "all NEXT nodes raised to cluster version 2",
    );
    crate::upgrade::wait_for_next_dual_coverage(
        &nodes[(leader - 1) as usize],
        "post-raise RF=2 dual coverage",
    );
    assert_status_http_versions(&nodes[2], 2, [2, 2, 2], "post-raise");
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "post-raise-pre");

    let w5 = StageWave {
        stage: "post_raise",
        offset_secs: 50,
        stage_metric: MetaSpec {
            family: "strict_meta_raised",
            kind: "counter",
            red_help: "red post-raise cluster-v2 completions",
            red_unit: "jobs",
            blue_help: "blue post-raise cluster-v2 ledger rows",
            blue_unit: "records",
        },
        shared_update: Some(MetaSpec {
            family: "strict_meta_shared",
            kind: "gauge",
            red_help: "red shared cluster-v2 raised jitter",
            red_unit: "microseconds",
            blue_help: "blue shared cluster-v2 raised storage",
            blue_unit: "megabytes",
        }),
        red_value: 16,
        blue_value: 26,
        shared_red_value: 106,
        shared_blue_value: 506,
    };
    write_wave_both_tenants(&nodes[2], w5);
    written_waves.push(w5);
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "post-raise-write");

    // Phase 5: After cluster_version reaches 2, an OLD build must refuse to start on the raised
    // disk while the surviving NEXT quorum keeps serving every tenant's metadata and samples.
    stop_node_gracefully(&mut nodes[1]);
    start_node_release(&mut nodes[1], &config, false, OLD);
    let exit = nodes[1].child.take().unwrap().wait().unwrap();
    assert!(
        !exit.success(),
        "OLD build must refuse to start on cluster version 2 disk: {exit:?}"
    );
    let refusal_log = fs::read_to_string(nodes[1].dir.join("restart.log")).unwrap();
    assert!(
        refusal_log.contains(STARTUP_REFUSAL),
        "expected startup refusal {STARTUP_REFUSAL:?}, got:\n{refusal_log}"
    );
    assert_tenant_views_across_ingresses(
        &nodes,
        &[0, 2],
        &written_waves,
        "during-refused-downgrade",
    );

    // Recover node 2 on NEXT using the same disk and verify all three ingresses converge.
    start_node_release(&mut nodes[1], &config, false, NEXT);
    let leader = wait_for_cluster_convergence(
        &nodes,
        2,
        [2, 2, 2],
        "recovered [NEXT, NEXT, NEXT] at cluster version 2",
    );
    crate::upgrade::wait_for_next_dual_coverage(
        &nodes[(leader - 1) as usize],
        "post-recovery RF=2 dual coverage",
    );
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "post-recovery");

    // Phase 6: Full three-process cold restart on preserved disks at NEXT (cluster_version = 2).
    for node in &mut nodes {
        node.kill();
    }
    for node in &mut nodes {
        start_node_release(node, &config, false, NEXT);
    }
    let leader = wait_for_cluster_convergence(
        &nodes,
        2,
        [2, 2, 2],
        "full cold restart at cluster version 2",
    );
    crate::upgrade::wait_for_next_dual_coverage(
        &nodes[(leader - 1) as usize],
        "post-cold-restart RF=2 dual coverage",
    );
    assert_status_http_versions(&nodes[0], 2, [2, 2, 2], "post-cold-restart");
    assert_tenant_views_across_ingresses(&nodes, &[0, 1, 2], &written_waves, "post-cold-restart");
}
