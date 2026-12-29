// SPDX-License-Identifier: Apache-2.0
//! Durable exemplar verification across rolling upgrade, mixed-version serving, pre-raise
//! rollback, cluster-version raise, post-raise downgrade refusal, and full on-disk restart
//! (`docs/compatibility.md`, `ROADMAP.md` Release and operations, item 122).
//!
//! Simulation boundary vs real release binary pairs:
//! Every process in this test runs the same compiled debug `hourwing` binary with
//! `HOURWING_TEST_VERSIONS` overriding only the advertised `peer` and `cluster` version ranges
//! (`OLD = peer=1..=1,cluster=1..=1`, `NEXT = peer=1..=2,cluster=1..=2`; ignored by release
//! builds). This verifies real three-process mTLS handshakes, build reporting, cluster-version
//! raise barriers, OTLP (`/api/v1/otlp/v1/metrics`) and Remote Write (`/api/v1/write`) ingestion,
//! WAL/L0/L1 disk persistence across `SIGTERM` restarts and rollbacks on preserved disks,
//! `/api/v1/query_exemplars` readable ranges, tenant isolation, and post-raise startup refusal of
//! an older build. It does NOT claim verified wire, WAL, part, or catalog serialization
//! interoperability between two distinct released binaries (for example `v0.1.0` vs a future
//! `v0.2.0`), which must still be verified against real release binary pairs once two releases
//! exist.

use super::*;

const VERSIONS: &str = "HOURWING_TEST_VERSIONS";
const OLD: &str = "peer=1..=1,cluster=1..=1";
const NEXT: &str = "peer=1..=2,cluster=1..=2";
const STARTUP_REFUSAL: &str =
    "raft-state.json is at cluster version 2, and this build runs cluster versions 1";
const TABLETS: u16 = 32;
const TENANT_DEFAULT: &str = "";
const TENANT_OTHER: &str = "/r/tenant-b";
const RW_METRIC: &str = "rw_exemplar_probe";
const OTLP_METRIC_RAW: &str = "orders";
const OTLP_METRIC: &str = "orders_total";

#[derive(Clone, Copy)]
struct WaveSpec {
    index: usize,
    stage: &'static str,
    offset_secs: i64,
}

impl WaveSpec {
    const fn timestamp_ms(self) -> i64 {
        TIME_MS + self.offset_secs * 1000
    }

    const fn timestamp_sec(self) -> i64 {
        TIME_MS / 1000 + self.offset_secs
    }
}

type SeriesExemplarMap = BTreeMap<BTreeMap<String, String>, Vec<Value>>;

struct TenantSpec {
    route: &'static str,
    otlp_service: &'static str,
    otlp_instance: &'static str,
    otlp_region: &'static str,
    otlp_id: &'static str,
    rw_env: &'static str,
    rw_ids: Vec<String>,
    value_base: u64,
    exemplar_base: u64,
    otlp_hex_prefix: u8,
    rw_hex_prefix: u8,
}

impl TenantSpec {
    fn otlp_sample_int(&self, wave: WaveSpec) -> u64 {
        self.value_base + (wave.index as u64 + 1) * 10
    }

    fn otlp_exemplar_value(&self, wave: WaveSpec) -> f64 {
        (self.exemplar_base + wave.index as u64) as f64 + 0.5
    }

    fn rw_sample_value(&self, wave: WaveSpec, series_idx: usize) -> f64 {
        (self.value_base + (wave.index as u64 + 1) * 100 + (series_idx as u64 + 1)) as f64
    }

    fn rw_exemplar_value(&self, wave: WaveSpec, series_idx: usize) -> f64 {
        (self.exemplar_base + wave.index as u64) as f64 + 0.25 * (series_idx as f64 + 1.0)
    }

    fn rw_wave_sum(&self, wave: WaveSpec) -> u64 {
        (0..self.rw_ids.len())
            .map(|series_idx| {
                self.value_base + (wave.index as u64 + 1) * 100 + (series_idx as u64 + 1)
            })
            .sum()
    }
}

fn format_wire_f64(value: f64) -> String {
    let truncated = value.trunc() as i64;
    if (truncated as f64).to_bits() == value.to_bits() {
        truncated.to_string()
    } else {
        format!("{value}")
    }
}

fn trace_and_span_ids(prefix: u8, wave_index: usize, series_slot: usize) -> (String, String) {
    let trace_id = format!("{prefix:02x}00112233445566778899aa{wave_index:04x}{series_slot:04x}");
    let span_id = format!("{prefix:02x}bbcc{wave_index:04x}{series_slot:04x}ee");
    assert_eq!(trace_id.len(), 32);
    assert_eq!(span_id.len(), 16);
    (trace_id, span_id)
}

fn start_node_release(node: &mut Node, config: &Path, bootstrap: bool, versions: &str) {
    node.start_with_options_and_env(config, bootstrap, &[], &[(VERSIONS, versions)]);
}

/// Planned shutdown (`SIGTERM`) preserving the node's disk state.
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

fn retry_send(
    label: &str,
    mut request: impl FnMut() -> std::io::Result<(u16, String, Vec<u8>)>,
) -> (u16, String, Vec<u8>) {
    eventually(label, || match request() {
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Ok((503, _, _)) => None,
        Ok(reply) => Some(reply),
        Err(err) => panic!("{label}: transport error: {err}"),
    })
}

fn retry_http(
    label: &str,
    mut request: impl FnMut() -> std::io::Result<(u16, Vec<u8>)>,
) -> (u16, Vec<u8>) {
    eventually(label, || match request() {
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Ok((503, _)) => None,
        Ok(reply) => Some(reply),
        Err(err) => panic!("{label}: transport error: {err}"),
    })
}

/// Waits without fixed sleeps until all three nodes report `/-/ready`, agree on the Raft leader
/// and catalog, report the expected per-node version ranges locally and in the leader's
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

/// Waits until automatic maintenance checkpoints every local replica of `tablets` at or past
/// `min_cut`, ensuring pre-upgrade exemplars are persisted in L0/L1 parts on disk before rolling
/// restarts begin.
fn wait_for_checkpoint(nodes: &[Node], tablets: &BTreeSet<u64>, min_cut: u64, label: &str) {
    for node in nodes {
        let local: Vec<u64> = tablets
            .iter()
            .copied()
            .filter(|&tid| {
                let (primary, secondary) = pair(tid);
                node.id == primary || node.id == secondary
            })
            .collect();
        if local.is_empty() {
            continue;
        }
        eventually(&format!("{label} on node {}", node.id), || {
            let status = node.status().ok()?;
            let storage = &status["storage"];
            let maintenance = &storage["maintenance"];
            assert_eq!(storage["poisoned"], false, "{storage}");
            assert_eq!(maintenance["failed"], false, "{maintenance}");
            let rows = storage["tablets"].as_array()?;
            let checkpointed = local.iter().all(|&tid| {
                rows.iter().any(|row| {
                    row["tablet"] == tid
                        && row["checkpoint_cut"]
                            .as_u64()
                            .is_some_and(|cut| cut >= min_cut)
                })
            });
            checkpointed.then_some(())
        });
    }
}

/// Selects three `rw_exemplar_probe{env="prod", id=...}` series in the default scope whose
/// initial primaries land on nodes 1, 2, and 3 so every node stores exemplar-bearing primaries
/// and secondaries.
fn pick_default_rw_ids() -> (Vec<String>, BTreeSet<u64>) {
    let subset = select_shared_macro_subset(ScopeId::DEFAULT, TABLETS, 4).unwrap();
    let mut by_primary: BTreeMap<u64, (String, u64)> = BTreeMap::new();
    for ix in 0..2000u32 {
        let id = format!("s{ix}");
        let labels = [
            CanonicalLabel::new("__name__", RW_METRIC).unwrap(),
            CanonicalLabel::new("env", "prod").unwrap(),
            CanonicalLabel::new("id", id.as_str()).unwrap(),
        ];
        let tid = u64::from(
            route_shared_slot(
                ScopeId::DEFAULT,
                &encode_canonical_label_bytes(&labels),
                &subset,
                128,
            )
            .unwrap()
            .0 / 128,
        ) + 1;
        let (primary, _secondary) = pair(tid);
        by_primary.entry(primary).or_insert((id, tid));
        if by_primary.len() == 3 {
            break;
        }
    }
    assert_eq!(
        by_primary.len(),
        3,
        "expected {RW_METRIC} series spanning primaries on all 3 storage nodes"
    );
    let mut ids = Vec::with_capacity(3);
    let mut tablets = BTreeSet::new();
    for node_id in 1..=3u64 {
        let (id, tid) = by_primary.remove(&node_id).unwrap();
        ids.push(id);
        tablets.insert(tid);
    }
    ids.sort();
    (ids, tablets)
}

fn write_otlp_wave(node: &Node, tenant: &TenantSpec, wave: WaveSpec) {
    let ts_ns = (wave.timestamp_ms() as u64) * 1_000_000;
    let sample_int = tenant.otlp_sample_int(wave);
    let exemplar_val = tenant.otlp_exemplar_value(wave);
    let (trace_id, span_id) = trace_and_span_ids(tenant.otlp_hex_prefix, wave.index, 0);
    let payload = format!(
        r#"{{"resourceMetrics":[{{"resource":{{"attributes":[
            {{"key":"service.name","value":{{"stringValue":"{service}"}}}},
            {{"key":"service.instance.id","value":{{"stringValue":"{instance}"}}}},
            {{"key":"region","value":{{"stringValue":"{region}"}}}}]}},
            "scopeMetrics":[{{"scope":{{"name":"upgrade-check"}},"metrics":[
                {{"name":"{metric}","unit":"{{order}}","sum":{{
                    "aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{{
                        "attributes":[{{"key":"id","value":{{"stringValue":"{id}"}}}}],
                        "timeUnixNano":"{ts_ns}","asInt":"{sample_int}",
                        "exemplars":[{{
                            "filteredAttributes":[{{"key":"stage","value":{{"stringValue":"{stage}"}}}}],
                            "timeUnixNano":"{ts_ns}","asDouble":{exemplar_val},
                            "traceId":"{trace_id}","spanId":"{span_id}"
                        }}]
                    }}]
                }}}}
            ]}}]
        }}]}}"#,
        service = tenant.otlp_service,
        instance = tenant.otlp_instance,
        region = tenant.otlp_region,
        metric = OTLP_METRIC_RAW,
        id = tenant.otlp_id,
        stage = wave.stage,
    );
    let path = format!("{}/api/v1/otlp/v1/metrics", tenant.route);
    let label = format!(
        "OTLP wave {} ({}) route={:?} via node {}",
        wave.index, wave.stage, tenant.route, node.id
    );
    let (status, content_type, body) = retry_send(&label, || {
        send(
            node,
            "POST",
            &path,
            &[("Content-Type", "application/json")],
            payload.as_bytes(),
        )
    });
    assert_eq!(
        (status, content_type.as_str(), body.as_slice()),
        (200, "application/json", &b"{}"[..]),
        "{label}: {}",
        String::from_utf8_lossy(&body)
    );
}

fn write_rw_wave(node: &Node, tenant: &TenantSpec, wave: WaveSpec) {
    let encode_label = |name: &str, value: &str| {
        let mut out = Vec::new();
        field(&mut out, 1, name.as_bytes());
        field(&mut out, 2, value.as_bytes());
        out
    };
    let ts_ms = wave.timestamp_ms() as u64;
    let mut request = Vec::new();
    for (series_idx, id) in tenant.rw_ids.iter().enumerate() {
        let (trace_id, span_id) = trace_and_span_ids(tenant.rw_hex_prefix, wave.index, series_idx);
        let sample_val = tenant.rw_sample_value(wave, series_idx);
        let exemplar_val = tenant.rw_exemplar_value(wave, series_idx);

        let mut sample = vec![0x09];
        sample.extend_from_slice(&sample_val.to_le_bytes());
        sample.push(0x10);
        varint(&mut sample, ts_ms);

        let mut exemplar = Vec::new();
        field(&mut exemplar, 1, &encode_label("span_id", &span_id));
        field(&mut exemplar, 1, &encode_label("stage", wave.stage));
        field(&mut exemplar, 1, &encode_label("trace_id", &trace_id));
        exemplar.push(0x11);
        exemplar.extend_from_slice(&exemplar_val.to_le_bytes());
        exemplar.push(0x18);
        varint(&mut exemplar, ts_ms);

        let mut series = Vec::new();
        field(&mut series, 1, &encode_label("__name__", RW_METRIC));
        field(&mut series, 1, &encode_label("env", tenant.rw_env));
        field(&mut series, 1, &encode_label("id", id));
        field(&mut series, 2, &sample);
        field(&mut series, 3, &exemplar);
        field(&mut request, 1, &series);
    }
    let compressed = snappy_compress(&request);
    let path = format!("{}/api/v1/write", tenant.route);
    let label = format!(
        "Remote Write wave {} ({}) route={:?} via node {}",
        wave.index, wave.stage, tenant.route, node.id
    );
    let (status, body) = retry_http(&label, || node.http("POST", &path, &compressed));
    assert_eq!(status, 204, "{label}: {}", String::from_utf8_lossy(&body));
}

fn write_wave_both_tenants(node: &Node, tenants: &[TenantSpec; 2], wave: WaveSpec) {
    for tenant in tenants {
        write_otlp_wave(node, tenant, wave);
        write_rw_wave(node, tenant, wave);
    }
}

fn query_exemplars_range(
    node: &Node,
    route: &str,
    selector: &str,
    start_sec: i64,
    end_sec: i64,
    label: &str,
) -> Value {
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", selector)
        .append_pair("start", &start_sec.to_string())
        .append_pair("end", &end_sec.to_string())
        .finish();
    let path = format!("{route}/api/v1/query_exemplars?{qs}");
    let (status, _, body) = retry_send(label, || send(node, "GET", &path, &[], &[]));
    assert_eq!(status, 200, "{label}: {}", String::from_utf8_lossy(&body));
    let reply: Value = serde_json::from_slice(&body).unwrap_or_else(|err| {
        panic!(
            "{label}: invalid JSON ({err}): {}",
            String::from_utf8_lossy(&body)
        )
    });
    assert_eq!(reply["status"], "success", "{label}: {reply}");
    assert!(
        reply.get("warnings").is_none(),
        "{label}: durable exemplar read should carry no warnings: {reply}"
    );
    reply
}

fn parse_exemplar_series_map(reply: &Value, label: &str) -> SeriesExemplarMap {
    let mut out = BTreeMap::new();
    for entry in reply["data"].as_array().expect("exemplar data array") {
        let series_labels: BTreeMap<String, String> = entry["seriesLabels"]
            .as_object()
            .expect("seriesLabels object")
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().expect("label string").to_owned()))
            .collect();
        let list = entry["exemplars"]
            .as_array()
            .expect("exemplars array")
            .clone();
        assert!(
            out.insert(series_labels, list).is_none(),
            "{label}: duplicate seriesLabels entry in {reply}"
        );
    }
    out
}

fn expected_otlp_exemplars(tenant: &TenantSpec, waves: &[WaveSpec]) -> SeriesExemplarMap {
    let mut expected = BTreeMap::new();
    if waves.is_empty() {
        return expected;
    }
    let series_labels = BTreeMap::from([
        ("__name__".to_owned(), OTLP_METRIC.to_owned()),
        ("id".to_owned(), tenant.otlp_id.to_owned()),
        ("instance".to_owned(), tenant.otlp_instance.to_owned()),
        ("job".to_owned(), tenant.otlp_service.to_owned()),
    ]);
    let list: Vec<Value> = waves
        .iter()
        .map(|&wave| {
            let (trace_id, span_id) = trace_and_span_ids(tenant.otlp_hex_prefix, wave.index, 0);
            json!({
                "labels": {
                    "span_id": span_id,
                    "stage": wave.stage,
                    "trace_id": trace_id,
                },
                "value": format_wire_f64(tenant.otlp_exemplar_value(wave)),
                "timestamp": wave.timestamp_sec(),
            })
        })
        .collect();
    expected.insert(series_labels, list);
    expected
}

fn expected_rw_exemplars(tenant: &TenantSpec, waves: &[WaveSpec]) -> SeriesExemplarMap {
    let mut expected = BTreeMap::new();
    if waves.is_empty() {
        return expected;
    }
    for (series_idx, id) in tenant.rw_ids.iter().enumerate() {
        let series_labels = BTreeMap::from([
            ("__name__".to_owned(), RW_METRIC.to_owned()),
            ("env".to_owned(), tenant.rw_env.to_owned()),
            ("id".to_owned(), id.clone()),
        ]);
        let list: Vec<Value> = waves
            .iter()
            .map(|&wave| {
                let (trace_id, span_id) =
                    trace_and_span_ids(tenant.rw_hex_prefix, wave.index, series_idx);
                json!({
                    "labels": {
                        "span_id": span_id,
                        "stage": wave.stage,
                        "trace_id": trace_id,
                    },
                    "value": format_wire_f64(tenant.rw_exemplar_value(wave, series_idx)),
                    "timestamp": wave.timestamp_sec(),
                })
            })
            .collect();
        expected.insert(series_labels, list);
    }
    expected
}

fn assert_export_history(node: &Node, tenant: &TenantSpec, waves: &[WaveSpec], stage_label: &str) {
    let expected_timestamps: Vec<i64> = waves.iter().map(|w| w.timestamp_ms()).collect();

    // 1. OTLP series export: exact labels, timestamps, values, and sample count.
    let otlp_path = format!("{}/api/v1/export?match%5B%5D={OTLP_METRIC}", tenant.route);
    let otlp_label = format!(
        "{stage_label} export {OTLP_METRIC} route={:?} node {}",
        tenant.route, node.id
    );
    let (status, body) = retry_http(&otlp_label, || node.http("GET", &otlp_path, &[]));
    assert_eq!(
        status,
        200,
        "{otlp_label}: {}",
        String::from_utf8_lossy(&body)
    );
    let otlp_lines: Vec<Value> = String::from_utf8(body)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(otlp_lines.len(), 1, "{otlp_label}: {otlp_lines:?}");
    let otlp_row = &otlp_lines[0];
    assert_eq!(
        otlp_row["metric"],
        json!({
            "__name__": OTLP_METRIC,
            "id": tenant.otlp_id,
            "instance": tenant.otlp_instance,
            "job": tenant.otlp_service,
        }),
        "{otlp_label}: {otlp_row}"
    );
    assert_eq!(
        otlp_row["timestamps"],
        json!(expected_timestamps),
        "{otlp_label}: {otlp_row}"
    );
    let otlp_values = otlp_row["values"].as_array().unwrap();
    assert_eq!(otlp_values.len(), waves.len(), "{otlp_label}: {otlp_row}");
    for (wave, got) in waves.iter().zip(otlp_values.iter()) {
        let actual = got.as_f64().unwrap();
        let expected = tenant.otlp_sample_int(*wave) as f64;
        assert_eq!(
            actual.to_bits(),
            expected.to_bits(),
            "{otlp_label}: wave {} got {actual}, expected {expected} in {otlp_row}",
            wave.index
        );
    }

    // 2. Remote Write series export: exact multi-label identity, timestamps, values, and counts.
    let rw_path = format!("{}/api/v1/export?match%5B%5D={RW_METRIC}", tenant.route);
    let rw_label = format!(
        "{stage_label} export {RW_METRIC} route={:?} node {}",
        tenant.route, node.id
    );
    let (status, body) = retry_http(&rw_label, || node.http("GET", &rw_path, &[]));
    assert_eq!(
        status,
        200,
        "{rw_label}: {}",
        String::from_utf8_lossy(&body)
    );
    let mut seen_ids = BTreeSet::new();
    let mut total_samples = 0usize;
    for line in String::from_utf8(body).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let id = row["metric"]["id"].as_str().unwrap().to_owned();
        let series_idx = tenant
            .rw_ids
            .iter()
            .position(|expected| expected.as_str() == id)
            .unwrap_or_else(|| panic!("{rw_label}: unexpected series id {id:?} in {row}"));
        assert!(
            seen_ids.insert(id.clone()),
            "{rw_label}: duplicate series {row}"
        );
        assert_eq!(
            row["metric"],
            json!({
                "__name__": RW_METRIC,
                "env": tenant.rw_env,
                "id": id,
            }),
            "{rw_label}: {row}"
        );
        assert_eq!(
            row["timestamps"],
            json!(expected_timestamps),
            "{rw_label}: {row}"
        );
        let got_values = row["values"].as_array().unwrap();
        assert_eq!(got_values.len(), waves.len(), "{rw_label}: {row}");
        for (wave, got) in waves.iter().zip(got_values.iter()) {
            let actual = got.as_f64().unwrap();
            let expected = tenant.rw_sample_value(*wave, series_idx);
            assert_eq!(
                actual.to_bits(),
                expected.to_bits(),
                "{rw_label}: series {id} wave {} got {actual}, expected {expected} in {row}",
                wave.index
            );
        }
        total_samples += got_values.len();
    }
    assert_eq!(
        seen_ids.len(),
        tenant.rw_ids.len(),
        "{rw_label}: missing series ({seen_ids:?})"
    );
    assert_eq!(
        total_samples,
        tenant.rw_ids.len() * waves.len(),
        "{rw_label}: unexpected total sample count"
    );
}

fn assert_promql_snapshot(
    node: &Node,
    tenant: &TenantSpec,
    other: &TenantSpec,
    waves: &[WaveSpec],
    stage_label: &str,
) {
    let latest = *waves.last().expect("at least one wave");
    let latest_sec = latest.timestamp_sec();
    let check = |expr: &str, expected: &[String]| {
        let label = format!(
            "{stage_label} promql {expr} route={:?} node {}",
            tenant.route, node.id
        );
        let reply = retry_http(&label, || query(node, tenant.route, expr, latest_sec));
        assert_eq!(
            query_values(node, tenant.route, expr, latest_sec, reply),
            expected,
            "{label}"
        );
    };

    let otlp_selector = format!(
        r#"{OTLP_METRIC}{{job="{}",instance="{}",id="{}"}}"#,
        tenant.otlp_service, tenant.otlp_instance, tenant.otlp_id
    );
    check(
        &otlp_selector,
        &[tenant.otlp_sample_int(latest).to_string()],
    );
    check(
        &format!("count({RW_METRIC})"),
        &[tenant.rw_ids.len().to_string()],
    );
    check(
        &format!("sum({RW_METRIC})"),
        &[tenant.rw_wave_sum(latest).to_string()],
    );
    check(
        &format!(
            r#"target_info{{job="{}",region="{}"}}"#,
            tenant.otlp_service, tenant.otlp_region
        ),
        &["1".to_owned()],
    );

    // Cross-tenant isolation on PromQL sample queries.
    check(
        &format!(r#"{OTLP_METRIC}{{job="{}"}}"#, other.otlp_service),
        &[],
    );
    check(&format!(r#"{RW_METRIC}{{env="{}"}}"#, other.rw_env), &[]);
}

fn assert_exemplar_ranges(
    node: &Node,
    tenant: &TenantSpec,
    other: &TenantSpec,
    waves: &[WaveSpec],
    stage_label: &str,
) {
    let first_sec = waves.first().expect("non-empty waves").timestamp_sec();
    let last_sec = waves.last().expect("non-empty waves").timestamp_sec();

    let assert_window = |start_sec: i64, end_sec: i64, slice: &[WaveSpec], window_name: &str| {
        let otlp_label = format!(
            "{stage_label} exemplars {OTLP_METRIC} [{window_name}] route={:?} node {}",
            tenant.route, node.id
        );
        let otlp_reply = query_exemplars_range(
            node,
            tenant.route,
            OTLP_METRIC,
            start_sec,
            end_sec,
            &otlp_label,
        );
        assert_eq!(
            parse_exemplar_series_map(&otlp_reply, &otlp_label),
            expected_otlp_exemplars(tenant, slice),
            "{otlp_label}: {otlp_reply}"
        );

        let rw_label = format!(
            "{stage_label} exemplars {RW_METRIC} [{window_name}] route={:?} node {}",
            tenant.route, node.id
        );
        let rw_reply =
            query_exemplars_range(node, tenant.route, RW_METRIC, start_sec, end_sec, &rw_label);
        assert_eq!(
            parse_exemplar_series_map(&rw_reply, &rw_label),
            expected_rw_exemplars(tenant, slice),
            "{rw_label}: {rw_reply}"
        );
    };

    // Full readable range, inclusive single-wave endpoints, interior sub-range, and empty bounds.
    assert_window(first_sec, last_sec, waves, "full");
    assert_window(first_sec, first_sec, &waves[..1], "earliest-only");
    if waves.len() > 1 {
        assert_window(last_sec, last_sec, &waves[waves.len() - 1..], "latest-only");
    }
    if waves.len() >= 3 {
        let mid_start = waves[1].timestamp_sec();
        let mid_end = waves[waves.len() - 2].timestamp_sec();
        assert_window(mid_start, mid_end, &waves[1..waves.len() - 1], "interior");
    }
    assert_window(first_sec - 60, first_sec - 1, &[], "before-range");
    assert_window(last_sec + 1, last_sec + 60, &[], "after-range");

    // Cross-tenant isolation on exemplar queries over the expanded range.
    let wide_start = first_sec - 60;
    let wide_end = last_sec + 60;
    for (selector, kind) in [
        (
            format!(r#"{OTLP_METRIC}{{job="{}"}}"#, other.otlp_service),
            "other-tenant OTLP",
        ),
        (
            format!(r#"{RW_METRIC}{{env="{}"}}"#, other.rw_env),
            "other-tenant RW",
        ),
    ] {
        let iso_label = format!(
            "{stage_label} exemplar tenant isolation ({kind}) route={:?} node {}",
            tenant.route, node.id
        );
        let reply = query_exemplars_range(
            node,
            tenant.route,
            &selector,
            wide_start,
            wide_end,
            &iso_label,
        );
        assert!(
            parse_exemplar_series_map(&reply, &iso_label).is_empty(),
            "{iso_label}: leaked cross-tenant exemplars: {reply}"
        );
    }
}

fn assert_cluster_view(
    ingress: &Node,
    tenants: &[TenantSpec; 2],
    waves: &[WaveSpec],
    stage_label: &str,
) {
    for (tenant, other) in [(&tenants[0], &tenants[1]), (&tenants[1], &tenants[0])] {
        assert_export_history(ingress, tenant, waves, stage_label);
        assert_promql_snapshot(ingress, tenant, other, waves, stage_label);
        assert_exemplar_ranges(ingress, tenant, other, waves, stage_label);
    }
}

#[test]
fn tablet_product_exemplars_survive_rolling_upgrade_rollback_and_raise() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = prepare_storage_cluster_named(
        temp.path(),
        json!({"cluster": "exemplar-upgrade"}),
        3,
        TABLETS,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        start_node_release(node, &config, true, OLD);
    }

    // Phase 1: Pre-upgrade baseline ([OLD, OLD, OLD], cluster_version = 1).
    let leader = wait_for_cluster_convergence(&nodes, 1, [1, 1, 1], "pre-upgrade cluster at v1");
    let (status, body) = retry_http("register tenant-b", || push(&nodes[0], TENANT_OTHER, &[]));
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
    wait_for_query_readiness(&nodes[0], TENANT_DEFAULT, OTLP_METRIC, &[]);
    wait_for_query_readiness(&nodes[0], TENANT_DEFAULT, RW_METRIC, &[]);
    wait_for_query_readiness(&nodes[1], TENANT_OTHER, OTLP_METRIC, &[]);
    wait_for_query_readiness(&nodes[1], TENANT_OTHER, RW_METRIC, &[]);
    wait_for_dual_coverage(
        &nodes[(leader - 1) as usize],
        "pre-upgrade RF=2 dual coverage",
    );

    let (default_rw_ids, default_rw_tablets) = pick_default_rw_ids();
    let tenants = [
        TenantSpec {
            route: TENANT_DEFAULT,
            otlp_service: "checkout",
            otlp_instance: "pod-1",
            otlp_region: "eu",
            otlp_id: "primary",
            rw_env: "prod",
            rw_ids: default_rw_ids,
            value_base: 0,
            exemplar_base: 0,
            otlp_hex_prefix: 0x10,
            rw_hex_prefix: 0x11,
        },
        TenantSpec {
            route: TENANT_OTHER,
            otlp_service: "billing",
            otlp_instance: "pod-b1",
            otlp_region: "us",
            otlp_id: "primary",
            rw_env: "staging",
            rw_ids: vec!["b0".to_owned(), "b1".to_owned()],
            value_base: 1000,
            exemplar_base: 10,
            otlp_hex_prefix: 0x20,
            rw_hex_prefix: 0x21,
        },
    ];

    let mut written_waves = Vec::new();
    let w0 = WaveSpec {
        index: 0,
        stage: "pre_upgrade",
        offset_secs: 0,
    };
    write_wave_both_tenants(&nodes[0], &tenants, w0);
    written_waves.push(w0);
    wait_for_checkpoint(
        &nodes,
        &default_rw_tablets,
        1,
        "pre-upgrade exemplars checkpointed to disk",
    );
    assert_cluster_view(&nodes[1], &tenants, &written_waves, "pre-upgrade(node-2)");
    assert_cluster_view(&nodes[2], &tenants, &written_waves, "pre-upgrade(node-3)");

    // Phase 2: Mixed version [NEXT, OLD, OLD], cluster_version held at 1.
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
        "mixed 1-NEXT RF=2 dual coverage",
    );
    // Confirm pre-upgrade data survives node-1 upgrade on its preserved disk via both NEXT and OLD.
    assert_cluster_view(&nodes[0], &tenants, &written_waves, "mixed-1-pre(NEXT)");
    assert_cluster_view(&nodes[1], &tenants, &written_waves, "mixed-1-pre(OLD)");

    let w1 = WaveSpec {
        index: 1,
        stage: "mixed_next_ingress",
        offset_secs: 10,
    };
    write_wave_both_tenants(&nodes[0], &tenants, w1);
    written_waves.push(w1);

    let w2 = WaveSpec {
        index: 2,
        stage: "mixed_old_ingress",
        offset_secs: 20,
    };
    write_wave_both_tenants(&nodes[2], &tenants, w2);
    written_waves.push(w2);

    assert_cluster_view(&nodes[0], &tenants, &written_waves, "mixed-1-writes(NEXT)");
    assert_cluster_view(&nodes[1], &tenants, &written_waves, "mixed-1-writes(OLD)");

    // Phase 3: Upgrade node 2 -> [NEXT, NEXT, OLD] (still held at v1), write via NEXT, then roll
    // node 2 back to OLD on the same disk before cluster_version is raised.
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
        "mixed 2-NEXT RF=2 dual coverage",
    );
    let w3 = WaveSpec {
        index: 3,
        stage: "mixed_two_next",
        offset_secs: 30,
    };
    write_wave_both_tenants(&nodes[1], &tenants, w3);
    written_waves.push(w3);
    assert_cluster_view(&nodes[1], &tenants, &written_waves, "mixed-2(NEXT)");
    assert_cluster_view(&nodes[2], &tenants, &written_waves, "mixed-2(OLD)");

    // Real-process pre-raise rollback: node 2 stops cleanly and restarts on OLD on the same disk.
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
    // Verify pre-upgrade and mixed-version exemplars (including w3 written while node 2 ran NEXT)
    // remain readable through both the rolled-back OLD node and the NEXT node.
    assert_cluster_view(&nodes[1], &tenants, &written_waves, "rollback-read(OLD)");
    assert_cluster_view(&nodes[0], &tenants, &written_waves, "rollback-read(NEXT)");

    let w4 = WaveSpec {
        index: 4,
        stage: "rollback_old_ingress",
        offset_secs: 40,
    };
    write_wave_both_tenants(&nodes[1], &tenants, w4);
    written_waves.push(w4);
    assert_cluster_view(&nodes[1], &tenants, &written_waves, "rollback-write(OLD)");
    assert_cluster_view(&nodes[2], &tenants, &written_waves, "rollback-write(OLD-3)");
    assert_cluster_view(&nodes[0], &tenants, &written_waves, "rollback-write(NEXT)");

    // Phase 4: Re-upgrade node 2, then upgrade node 3 -> cluster_version raises 1 -> 2.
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
    assert_cluster_view(
        &nodes[0],
        &tenants,
        &written_waves,
        "post-raise-pre(node-1)",
    );
    assert_cluster_view(
        &nodes[2],
        &tenants,
        &written_waves,
        "post-raise-pre(node-3)",
    );

    let w5 = WaveSpec {
        index: 5,
        stage: "post_raise",
        offset_secs: 50,
    };
    write_wave_both_tenants(&nodes[2], &tenants, w5);
    written_waves.push(w5);
    assert_cluster_view(&nodes[0], &tenants, &written_waves, "post-raise(node-1)");
    assert_cluster_view(&nodes[1], &tenants, &written_waves, "post-raise(node-2)");

    // Phase 5: After cluster_version reaches 2, an OLD build refuses to start on the raised disk.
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
    // Surviving NEXT quorum continues serving every committed exemplar without warnings.
    assert_cluster_view(
        &nodes[0],
        &tenants,
        &written_waves,
        "during-refused-downgrade(node-1)",
    );
    assert_cluster_view(
        &nodes[2],
        &tenants,
        &written_waves,
        "during-refused-downgrade(node-3)",
    );

    // Restart node 2 on NEXT using the same disk and verify full convergence.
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
    assert_cluster_view(&nodes[1], &tenants, &written_waves, "post-recovery(node-2)");

    // Full three-node cold restart on preserved disks at NEXT: every wave (pre-upgrade through
    // post-raise) reloads cleanly from disk with intact labels, samples, exemplars, and ranges.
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
    assert_cluster_view(
        &nodes[0],
        &tenants,
        &written_waves,
        "post-cold-restart(node-1)",
    );
    assert_cluster_view(
        &nodes[2],
        &tenants,
        &written_waves,
        "post-cold-restart(node-3)",
    );
}
