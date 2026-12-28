// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 208): verify strict multi-tenant metric metadata and confirmed
//! sample parity across 3->4 online storage expansion, dynamic-joiner strict writes, founding-only
//! metadata quorum enforcement, and a single same-disk restart of the joined storage node
//! (`HOURWING-PLAN.md` §2.1 M1-G8).
//!
//! Scope & boundaries:
//! - Single-host multi-process functional regression on real loopback sockets (3 founding storage
//!   voters + 1 dynamically joined storage learner + stateless gateway). Does NOT substitute for
//!   formal six-host M1-G8 performance, cross-host fault tolerance, or balance acceptance.
//! - Uses local synthetic bearer tokens (`test-red`, `test-blue`, `test-ops`) and Prometheus
//!   Remote Write v1 (`MetricMetadata` + `TimeSeries`) via existing product entrypoints
//!   (`start_storage_cluster`, `online::join`, `scale::gateway`, `Node::request`).
//! - Verifies `MetadataCatalog` append-only per `(scope, family)` semantics with exact
//!   `(type, help, unit)` deduplication, strict tenant authorization (`401`/`403`), non-ledgering
//!   of unconfirmed writes, founding-only metadata quorum (node 4 is never counted as a founding
//!   metadata voter and never creates `cluster_meta.json`), and a single same-disk restart of
//!   node 4 only without changing the founding set or stopping a second node.

use super::*;

const SHARED_METRIC: &str = "tenant_shared_measure";
const POST_JOIN_METRIC: &str = "tenant_post_join_metric";
const UNAUTHORIZED_METRIC: &str = "unauthorized_probe";
const UNCONFIRMED_ALL_BLOCKED_METRIC: &str = "unconfirmed_all_blocked";
const QUORUM_CONFIRMED_METRIC: &str = "quorum_confirmed_probe";
const OPS_TOKEN: &str = "test-ops";

#[derive(Clone, Copy)]
struct Tenant {
    route: &'static str,
    token: &'static str,
    other_token: &'static str,
}

const RED: Tenant = Tenant {
    route: "red",
    token: "test-red",
    other_token: "test-blue",
};

const BLUE: Tenant = Tenant {
    route: "blue:app",
    token: "test-blue",
    other_token: "test-red",
};

const TENANTS: [Tenant; 2] = [RED, BLUE];

type SeriesLabels = BTreeMap<String, String>;
type MetaTuple = (String, String, String);
type SeriesEntry<'a> = (&'a RoutedSeries, u64);
type SeriesBatch<'a> = (&'a str, i64, &'a [SeriesEntry<'a>]);

#[derive(Clone, Copy, Debug)]
struct MetaRecord<'a> {
    family: &'a str,
    kind: &'a str,
    help: &'a str,
    unit: &'a str,
}

impl MetaRecord<'_> {
    fn tuple(&self) -> MetaTuple {
        (
            self.kind.to_owned(),
            self.help.to_owned(),
            self.unit.to_owned(),
        )
    }
}

#[derive(Clone, Debug)]
struct RoutedSeries {
    tablet: u64,
    ord: usize,
    id: String,
    labels: SeriesLabels,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TabletPlacement {
    epoch: u64,
    primary: u64,
    secondary: u64,
}

#[derive(Default)]
struct TenantLedger {
    /// Confirmed metric families -> deduplicated set of `(type, help, unit)`.
    metadata: BTreeMap<String, BTreeSet<MetaTuple>>,
    /// Confirmed raw float samples per metric -> per canonical series -> `ts_ms -> value.to_bits()`.
    samples: BTreeMap<String, BTreeMap<SeriesLabels, BTreeMap<i64, u64>>>,
    /// Confirmed instant sums per `(metric, ts_sec)` for PromQL verification.
    sums: BTreeMap<(String, i64), u64>,
}

impl TenantLedger {
    fn record_metadata(&mut self, records: &[MetaRecord<'_>]) {
        for rec in records {
            self.metadata
                .entry(rec.family.to_owned())
                .or_default()
                .insert(rec.tuple());
        }
    }

    fn record_samples(&mut self, metric: &str, ts_ms: i64, entries: &[(&RoutedSeries, u64)]) {
        let metric_map = self.samples.entry(metric.to_owned()).or_default();
        let mut sum = 0u64;
        for &(series, val) in entries {
            let points = metric_map.entry(series.labels.clone()).or_default();
            assert!(
                points.insert(ts_ms, (val as f64).to_bits()).is_none(),
                "duplicate confirmed timestamp {ts_ms} for {:?}",
                series.labels
            );
            sum += val;
        }
        assert_eq!(ts_ms % 1000, 0, "expected whole-second timestamp {ts_ms}");
        assert!(
            self.sums
                .insert((metric.to_owned(), ts_ms / 1000), sum)
                .is_none(),
            "duplicate confirmed wave sum for {metric} at {ts_ms}"
        );
    }
}

struct BlockerGuard {
    paths: Vec<PathBuf>,
}

impl BlockerGuard {
    fn new() -> Self {
        Self { paths: Vec::new() }
    }

    fn block(&mut self, node: &Node) {
        let path = node.dir.join("disk/cluster_meta.json.tmp");
        fs::create_dir(&path).unwrap_or_else(|err| {
            panic!(
                "create metadata blocker {} for node {}: {err}",
                path.display(),
                node.id
            )
        });
        self.paths.push(path);
    }

    fn unblock(&mut self, node: &Node) {
        let path = node.dir.join("disk/cluster_meta.json.tmp");
        if let Some(pos) = self.paths.iter().position(|p| p == &path) {
            self.paths.swap_remove(pos);
        }
        fs::remove_dir(&path).unwrap_or_else(|err| {
            panic!(
                "remove metadata blocker {} for node {}: {err}",
                path.display(),
                node.id
            )
        });
    }

    fn unblock_all(&mut self) {
        for path in self.paths.drain(..) {
            fs::remove_dir(&path)
                .unwrap_or_else(|err| panic!("remove metadata blocker {}: {err}", path.display()));
        }
    }
}

impl Drop for BlockerGuard {
    fn drop(&mut self) {
        for path in self.paths.drain(..) {
            let _ = fs::remove_dir(&path);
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

/// Encodes a Prometheus Remote Write v1 `MetricMetadata` entry (`WriteRequest` field 3):
/// `type` (1), `metric_family_name` (2), `help` (4), and `unit` (5).
fn encode_rw1_metadata(out: &mut Vec<u8>, rec: MetaRecord<'_>) {
    let kind_code: u64 = match rec.kind {
        "counter" => 1,
        "gauge" => 2,
        "histogram" => 3,
        "gaugehistogram" => 4,
        "summary" => 5,
        "info" => 6,
        "stateset" => 7,
        _ => panic!("unsupported MetricMetadata kind {:?}", rec.kind),
    };
    let mut record = Vec::new();
    put_uvarint(&mut record, 1 << 3);
    put_uvarint(&mut record, kind_code);
    proto_len_field(&mut record, 2, rec.family.as_bytes());
    if !rec.help.is_empty() {
        proto_len_field(&mut record, 4, rec.help.as_bytes());
    }
    if !rec.unit.is_empty() {
        proto_len_field(&mut record, 5, rec.unit.as_bytes());
    }
    proto_len_field(out, 3, &record);
}

fn encode_rw1_payload(series_batches: &[SeriesBatch<'_>], metadata: &[MetaRecord<'_>]) -> Vec<u8> {
    let mut raw = Vec::new();
    let mut expected_series = 0usize;
    let mut expected_samples = 0usize;
    for &(metric, ts_ms, entries) in series_batches {
        for &(series, value) in entries {
            encode_series(
                &mut raw,
                &[("__name__", metric), ("id", series.id.as_str())],
                &[Sample {
                    timestamp: ts_ms,
                    value: value as f64,
                }],
            );
            expected_series += 1;
            expected_samples += 1;
        }
    }
    for &rec in metadata {
        encode_rw1_metadata(&mut raw, rec);
    }

    // Self-verify the RW1 wire payload with the crate's decoder before compressing.
    let mut decoded_series = 0usize;
    let mut decoded_samples = 0usize;
    let mut decoded_meta = Vec::new();
    {
        let mut scratch = hourwing_remote::SeriesBuf::default();
        let mut on_meta = |record: hourwing_remote::MetricMetadata<'_>| {
            decoded_meta.push((
                record.family.to_owned(),
                record.kind.to_owned(),
                record.help.to_owned(),
                record.unit.to_owned(),
            ));
        };
        hourwing_remote::for_each_series_and_metadata(
            &raw,
            &mut scratch,
            |series| {
                decoded_series += 1;
                decoded_samples += series.samples.len();
                Ok(())
            },
            Some(&mut on_meta),
        )
        .expect("encoded RW1 payload must decode cleanly");
    }
    assert_eq!(decoded_series, expected_series);
    assert_eq!(decoded_samples, expected_samples);
    let expected_meta: Vec<_> = metadata
        .iter()
        .map(|rec| {
            (
                rec.family.to_owned(),
                rec.kind.to_owned(),
                rec.help.to_owned(),
                rec.unit.to_owned(),
            )
        })
        .collect();
    assert_eq!(decoded_meta, expected_meta);

    snappy_compress(&raw)
}

fn encode_metadata_only_payload(rec: MetaRecord<'_>) -> Vec<u8> {
    encode_rw1_payload(&[], &[rec])
}

fn encode_unauthorized_probe_payload(ts_ms: i64) -> Vec<u8> {
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[("__name__", UNAUTHORIZED_METRIC), ("id", "leak0")],
        &[Sample {
            timestamp: ts_ms,
            value: 9999.0,
        }],
    );
    encode_rw1_metadata(
        &mut raw,
        MetaRecord {
            family: UNAUTHORIZED_METRIC,
            kind: "gauge",
            help: "must never persist across strict auth boundary",
            unit: "leaks",
        },
    );
    snappy_compress(&raw)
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
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::WouldBlock
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
            ) =>
        {
            None
        }
        Ok((503, _)) => None,
        Ok(reply) => Some(reply),
        Err(err) => panic!("{label}: transport error: {err}"),
    })
}

fn post_strict_204(ingress: &Node, tenant: Tenant, payload: &[u8], label: &str) {
    let path = format!("/r/{}/api/v1/write", tenant.route);
    let (code, body) = retry_request(label, ingress, "POST", &path, payload, Some(tenant.token));
    assert_eq!(
        code,
        204,
        "{label}: expected strict HTTP 204, got {code}: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        body.is_empty(),
        "{label}: expected empty 204 body, got {} bytes",
        body.len()
    );
}

fn select_routed_series(scope: ScopeId, metric: &str, state: &Value) -> Vec<RoutedSeries> {
    let subset = select_shared_macro_subset(scope, 32, 32).unwrap();
    let tablets = state["catalog"]["tablets"].as_array().unwrap();
    assert_eq!(tablets.len(), usize::from(TABLETS));
    let mut by_tablet: BTreeMap<u64, String> = BTreeMap::new();
    for idx in 0..10_000usize {
        if by_tablet.len() == usize::from(TABLETS) {
            break;
        }
        let id = format!("s{idx:04}");
        let canonical = [
            CanonicalLabel::new("__name__", metric).unwrap(),
            CanonicalLabel::new("id", &id).unwrap(),
        ];
        let slot = route_shared_slot(
            scope,
            &encode_canonical_label_bytes(&canonical),
            &subset,
            hourwing_tablet_contract::SLOTS_PER_MACRO_SEGMENT,
        )
        .unwrap()
        .0;
        let tid = tablets
            .iter()
            .find_map(|tablet| {
                let start = u16::try_from(tablet["slot_start"].as_u64()?).ok()?;
                let end = u16::try_from(tablet["slot_end_inclusive"].as_u64()?).ok()?;
                (start..=end)
                    .contains(&slot)
                    .then(|| tablet["tablet_id"].as_u64())
                    .flatten()
            })
            .unwrap_or_else(|| panic!("no tablet owns slot {slot}"));
        by_tablet.entry(tid).or_insert(id);
    }
    assert_eq!(
        by_tablet.len(),
        usize::from(TABLETS),
        "failed to map one {metric} series to every tablet in 1..={TABLETS}"
    );
    by_tablet
        .into_iter()
        .enumerate()
        .map(|(ord, (tablet, id))| {
            let labels = BTreeMap::from([
                ("__name__".to_owned(), metric.to_owned()),
                ("id".to_owned(), id.clone()),
            ]);
            RoutedSeries {
                tablet,
                ord,
                id,
                labels,
            }
        })
        .collect()
}

fn catalog_placements(state: &Value) -> BTreeMap<u64, TabletPlacement> {
    let tablets = state["catalog"]["tablets"].as_array().unwrap();
    assert_eq!(tablets.len(), usize::from(TABLETS));
    tablets
        .iter()
        .map(|tablet| {
            let tid = tablet["tablet_id"].as_u64().unwrap();
            let epoch = tablet["epoch"].as_u64().unwrap();
            let primary = tablet["primary"].as_u64().unwrap();
            let secondary = tablet["secondary"].as_u64().unwrap();
            assert_ne!(
                primary, secondary,
                "tablet {tid} replicas collapsed onto node {primary}"
            );
            (
                tid,
                TabletPlacement {
                    epoch,
                    primary,
                    secondary,
                },
            )
        })
        .collect()
}

fn wait_for_catalog_synced(
    nodes: &[Node],
    min_version: u64,
    expected_storage_nodes: usize,
    expected_learners: &[u64],
) {
    let label = format!(
        "all {expected_storage_nodes} storage nodes synced to catalog_version >= {min_version}"
    );
    eventually(&label, || {
        nodes
            .iter()
            .all(|node| {
                node.status().ok().is_some_and(|status| {
                    let raft = &status["raft"];
                    raft["catalog_version"]
                        .as_u64()
                        .is_some_and(|version| version >= min_version)
                        && raft["members"] == json!([1, 2, 3])
                        && raft["learners"] == json!(expected_learners)
                        && raft["storage_nodes"]
                            .as_array()
                            .is_some_and(|members| members.len() == expected_storage_nodes)
                })
            })
            .then_some(())
    });
}

fn wait_for_gateway_cluster_status(
    gateway: &Node,
    expected_storage_nodes: usize,
    expected_learners: &[u64],
    label: &str,
) {
    assert_eq!(
        retry_request(
            &format!("{label} status unauth"),
            gateway,
            "GET",
            "/api/v1/status/cluster",
            &[],
            None,
        )
        .0,
        401
    );
    assert_eq!(
        retry_request(
            &format!("{label} status tenant forbidden"),
            gateway,
            "GET",
            "/api/v1/status/cluster",
            &[],
            Some(RED.token),
        )
        .0,
        403
    );
    eventually(label, || {
        let (code, body) = gateway
            .request("GET", "/api/v1/status/cluster", &[], Some(OPS_TOKEN))
            .ok()?;
        if code == 503 {
            return None;
        }
        assert_eq!(code, 200, "{label}: {}", String::from_utf8_lossy(&body));
        let view: Value = serde_json::from_slice(&body).ok()?;
        let raft = &view["data"]["raft"];
        let rows = view["data"]["nodes"].as_array()?;
        let ok = view["status"] == "success"
            && raft["members"] == json!([1, 2, 3])
            && raft["learners"] == json!(expected_learners)
            && raft["expansion"].is_null()
            && rows.len() == expected_storage_nodes
            && rows.iter().all(|row| row["reachable"] == true);
        ok.then_some(())
    });
}

fn wait_for_strict_query_ready(ingress: &Node, tenant: Tenant, ts_sec: i64, label: &str) {
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", SHARED_METRIC)
        .append_pair("time", &ts_sec.to_string())
        .finish();
    let path = format!("/r/{}/api/v1/query?{qs}", tenant.route);
    let (code, body) = retry_request(label, ingress, "GET", &path, &[], Some(tenant.token));
    assert_eq!(code, 200, "{label}: {}", String::from_utf8_lossy(&body));
}

fn canonical_metadata_entries(entries: &[Value], context: &str) -> BTreeSet<MetaTuple> {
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

fn assert_no_forbidden_or_cross_tenant_leak(
    raw_body: &[u8],
    other_ledger: &TenantLedger,
    context: &str,
) {
    let text = String::from_utf8_lossy(raw_body);
    for forbidden in [
        UNAUTHORIZED_METRIC,
        "must never persist",
        UNCONFIRMED_ALL_BLOCKED_METRIC,
        "unconfirmed all-blocked",
    ] {
        assert!(
            !text.contains(forbidden),
            "{context}: unconfirmed/unauthorized sentinel {forbidden:?} leaked into response: {text}"
        );
    }
    for entries in other_ledger.metadata.values() {
        for (_, help, unit) in entries {
            if !help.is_empty() {
                assert!(
                    !text.contains(help.as_str()),
                    "{context}: other tenant help {help:?} leaked into response: {text}"
                );
            }
            if !unit.is_empty() {
                assert!(
                    !text.contains(unit.as_str()),
                    "{context}: other tenant unit {unit:?} leaked into response: {text}"
                );
            }
        }
    }
}

fn json_string_map(value: &Value, context: &str) -> SeriesLabels {
    value
        .as_object()
        .unwrap_or_else(|| panic!("{context}: expected JSON object, got {value}"))
        .iter()
        .map(|(k, v)| {
            let text = v
                .as_str()
                .unwrap_or_else(|| panic!("{context}: expected string for {k:?}, got {v}"));
            (k.clone(), text.to_owned())
        })
        .collect()
}

fn assert_auth_boundaries(ingress: &Node, ingress_name: &str, ts_ms: i64, stage: &str) {
    let forbidden_body = encode_unauthorized_probe_payload(ts_ms);
    let ts_sec = ts_ms / 1000;
    for tenant in TENANTS {
        let ctx = format!("{stage} ({ingress_name}) tenant={}", tenant.route);
        let write_path = format!("/r/{}/api/v1/write", tenant.route);
        assert_eq!(
            retry_request(
                &format!("{ctx} unauth write"),
                ingress,
                "POST",
                &write_path,
                &forbidden_body,
                None,
            )
            .0,
            401,
            "{ctx}: anonymous write must return 401"
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} wrong-tenant write"),
                ingress,
                "POST",
                &write_path,
                &forbidden_body,
                Some(tenant.other_token),
            )
            .0,
            403,
            "{ctx}: cross-tenant write must return 403"
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} read-only ops write"),
                ingress,
                "POST",
                &write_path,
                &forbidden_body,
                Some(OPS_TOKEN),
            )
            .0,
            403,
            "{ctx}: read-only admin write must return 403"
        );
        assert_eq!(
            retry_request(
                &format!("{ctx} unrouted write"),
                ingress,
                "POST",
                "/api/v1/write",
                &forbidden_body,
                Some(tenant.token),
            )
            .0,
            401,
            "{ctx}: unrouted write in strict mode must return 401"
        );

        let meta_path = format!("/r/{}/api/v1/metadata", tenant.route);
        let query_qs = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", SHARED_METRIC)
            .append_pair("time", &ts_sec.to_string())
            .finish();
        let query_path = format!("/r/{}/api/v1/query?{query_qs}", tenant.route);
        let export_qs = form_urlencoded::Serializer::new(String::new())
            .append_pair("match[]", SHARED_METRIC)
            .finish();
        let export_path = format!("/r/{}/api/v1/export?{export_qs}", tenant.route);

        for (kind, path) in [
            ("metadata", meta_path.as_str()),
            ("query", query_path.as_str()),
            ("export", export_path.as_str()),
        ] {
            assert_eq!(
                retry_request(
                    &format!("{ctx} unauth {kind}"),
                    ingress,
                    "GET",
                    path,
                    &[],
                    None,
                )
                .0,
                401,
                "{ctx}: anonymous {kind} must return 401"
            );
            assert_eq!(
                retry_request(
                    &format!("{ctx} wrong-tenant {kind}"),
                    ingress,
                    "GET",
                    path,
                    &[],
                    Some(tenant.other_token),
                )
                .0,
                403,
                "{ctx}: cross-tenant {kind} must return 403"
            );
        }
        assert_eq!(
            retry_request(
                &format!("{ctx} unrouted metadata"),
                ingress,
                "GET",
                "/api/v1/metadata",
                &[],
                Some(tenant.token),
            )
            .0,
            401,
            "{ctx}: unrouted metadata in strict mode must return 401"
        );
    }
}

fn assert_tenant_metadata_exact(
    ingress: &Node,
    ingress_name: &str,
    tenant: Tenant,
    ledger: &TenantLedger,
    other_ledger: &TenantLedger,
    stage: &str,
) {
    let ctx = format!("{stage} ({ingress_name}) tenant={}", tenant.route);

    // 1. Unfiltered `/r/{tenant}/api/v1/metadata`: exact family set and exact deduplicated tuples.
    let all_path = format!("/r/{}/api/v1/metadata", tenant.route);
    let (code, body) = retry_request(
        &format!("{ctx} metadata all"),
        ingress,
        "GET",
        &all_path,
        &[],
        Some(tenant.token),
    );
    assert_eq!(code, 200, "{ctx}: {}", String::from_utf8_lossy(&body));
    assert_no_forbidden_or_cross_tenant_leak(&body, other_ledger, &format!("{ctx} all"));
    let all_reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(all_reply["status"], "success", "{ctx}: {all_reply}");
    let all_data = all_reply["data"].as_object().unwrap();

    let expected_keys: BTreeSet<&str> = ledger.metadata.keys().map(String::as_str).collect();
    let actual_keys: BTreeSet<&str> = all_data.keys().map(String::as_str).collect();
    assert_eq!(
        actual_keys, expected_keys,
        "{ctx}: metadata family key mismatch: {all_reply}"
    );
    for (family, expected_set) in &ledger.metadata {
        let arr = all_data[family].as_array().unwrap();
        assert_eq!(
            arr.len(),
            expected_set.len(),
            "{ctx}: unfiltered family {family} count mismatch: {arr:?}"
        );
        assert_eq!(
            canonical_metadata_entries(arr, &format!("{ctx} all {family}")),
            *expected_set,
            "{ctx}: unfiltered family {family} set mismatch"
        );
    }

    // 2. Filtered `/r/{tenant}/api/v1/metadata?metric={family}` + `test-ops` single-tenant view.
    for (family, expected_set) in &ledger.metadata {
        let metric_path = format!("/r/{}/api/v1/metadata?metric={family}", tenant.route);
        for (viewer, tok) in [("tenant", tenant.token), ("ops", OPS_TOKEN)] {
            let (code, body) = retry_request(
                &format!("{ctx} metadata {family} ({viewer})"),
                ingress,
                "GET",
                &metric_path,
                &[],
                Some(tok),
            );
            assert_eq!(
                code,
                200,
                "{ctx} {family} ({viewer}): {}",
                String::from_utf8_lossy(&body)
            );
            assert_no_forbidden_or_cross_tenant_leak(
                &body,
                other_ledger,
                &format!("{ctx} {family} ({viewer})"),
            );
            let reply: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(reply["status"], "success", "{ctx} {family}: {reply}");
            let data = reply["data"].as_object().unwrap();
            assert_eq!(data.len(), 1, "{ctx} {family}: {reply}");
            let arr = data[family].as_array().unwrap();
            assert_eq!(arr.len(), expected_set.len(), "{ctx} {family}: {reply}");
            assert_eq!(
                canonical_metadata_entries(arr, &format!("{ctx} filtered {family} ({viewer})")),
                *expected_set,
                "{ctx} filtered {family} ({viewer}) set mismatch"
            );
        }

        // When multiple distinct descriptions have accumulated (append-only), verify bounded read.
        if expected_set.len() >= 2 {
            let bounded_path = format!(
                "/r/{}/api/v1/metadata?metric={family}&limit=1&limit_per_metric=1",
                tenant.route
            );
            let (code, body) = retry_request(
                &format!("{ctx} metadata {family} bounded"),
                ingress,
                "GET",
                &bounded_path,
                &[],
                Some(tenant.token),
            );
            assert_eq!(
                code,
                200,
                "{ctx} bounded {family}: {}",
                String::from_utf8_lossy(&body)
            );
            assert_no_forbidden_or_cross_tenant_leak(
                &body,
                other_ledger,
                &format!("{ctx} bounded {family}"),
            );
            let reply: Value = serde_json::from_slice(&body).unwrap();
            let bounded = reply["data"][family].as_array().unwrap();
            assert_eq!(bounded.len(), 1, "{ctx} bounded {family}: {reply}");
            let got = canonical_metadata_entries(bounded, &format!("{ctx} bounded {family}"));
            assert!(
                got.is_subset(expected_set),
                "{ctx} bounded entry not in expected set: {got:?}"
            );
        }
    }
}

fn assert_tenant_samples_exact(
    ingress: &Node,
    ingress_name: &str,
    tenant: Tenant,
    ledger: &TenantLedger,
    t_pre_sec: i64,
    stage: &str,
) {
    let ctx = format!("{stage} ({ingress_name}) tenant={}", tenant.route);

    // 1. Raw point-by-point export per confirmed metric.
    for (metric, expected_series) in &ledger.samples {
        let qs = form_urlencoded::Serializer::new(String::new())
            .append_pair("match[]", metric)
            .finish();
        let path = format!("/r/{}/api/v1/export?{qs}", tenant.route);
        let (code, body) = retry_request(
            &format!("{ctx} export {metric}"),
            ingress,
            "GET",
            &path,
            &[],
            Some(tenant.token),
        );
        assert_eq!(
            code,
            200,
            "{ctx} export {metric}: {}",
            String::from_utf8_lossy(&body)
        );
        let text = String::from_utf8(body).unwrap();
        let mut seen: BTreeSet<SeriesLabels> = BTreeSet::new();
        for line in text.lines() {
            let row: Value = serde_json::from_str(line)
                .unwrap_or_else(|err| panic!("{ctx} export {metric}: bad JSON {line}: {err}"));
            let labels = json_string_map(&row["metric"], &format!("{ctx} export {metric}"));
            assert!(
                seen.insert(labels.clone()),
                "{ctx} export {metric}: duplicate series {labels:?}"
            );
            let expected_points = expected_series
                .get(&labels)
                .unwrap_or_else(|| panic!("{ctx} export {metric}: unexpected series {labels:?}"));
            let timestamps: Vec<i64> = row["timestamps"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t.as_i64().unwrap())
                .collect();
            let values: Vec<u64> = row["values"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| {
                    let n = v.as_f64().unwrap();
                    assert!(n.is_finite(), "{ctx} export {metric}: non-finite value {v}");
                    n.to_bits()
                })
                .collect();
            assert_eq!(timestamps.len(), values.len());
            assert!(
                timestamps.windows(2).all(|w| w[0] < w[1]),
                "{ctx} export {metric}: non-increasing timestamps for {labels:?}: {timestamps:?}"
            );
            let actual: Vec<(i64, u64)> = timestamps.into_iter().zip(values).collect();
            let want: Vec<(i64, u64)> = expected_points.iter().map(|(&ts, &b)| (ts, b)).collect();
            assert_eq!(
                actual, want,
                "{ctx} export {metric}: raw sample mismatch for {labels:?}"
            );
        }
        assert_eq!(
            seen.len(),
            expected_series.len(),
            "{ctx} export {metric}: missing series ({} of {})",
            seen.len(),
            expected_series.len()
        );
    }

    // 2. PromQL instant sums for every confirmed (metric, ts_sec).
    for ((metric, ts_sec), &expected_sum) in &ledger.sums {
        let expr = format!("sum({metric})");
        let qs = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", &expr)
            .append_pair("time", &ts_sec.to_string())
            .finish();
        let path = format!("/r/{}/api/v1/query?{qs}", tenant.route);
        let (code, body) = retry_request(
            &format!("{ctx} query {expr}@{ts_sec}"),
            ingress,
            "GET",
            &path,
            &[],
            Some(tenant.token),
        );
        assert_eq!(
            code,
            200,
            "{ctx} query {expr}@{ts_sec}: {}",
            String::from_utf8_lossy(&body)
        );
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["status"], "success", "{ctx}: {reply}");
        assert_eq!(reply["data"]["resultType"], "vector", "{ctx}: {reply}");
        let results = reply["data"]["result"].as_array().unwrap();
        assert_eq!(
            results.len(),
            1,
            "{ctx} query {expr}@{ts_sec}: expected 1 sum vector, got {reply}"
        );
        assert_eq!(
            results[0]["value"][1],
            expected_sum.to_string(),
            "{ctx} query {expr}@{ts_sec}: sum mismatch"
        );
    }

    // 3. Unauthorized probe metric must never return any samples.
    let probe_qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", UNAUTHORIZED_METRIC)
        .append_pair("time", &(t_pre_sec + 60).to_string())
        .finish();
    let probe_path = format!("/r/{}/api/v1/query?{probe_qs}", tenant.route);
    let (code, body) = retry_request(
        &format!("{ctx} unauthorized query"),
        ingress,
        "GET",
        &probe_path,
        &[],
        Some(tenant.token),
    );
    assert_eq!(code, 200, "{ctx}: {}", String::from_utf8_lossy(&body));
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        reply["data"]["result"].as_array().unwrap().len(),
        0,
        "{ctx}: unauthorized sample leaked into query: {reply}"
    );
}

fn assert_ingresses_parity(
    ingresses: &[(&str, &Node)],
    red_ledger: &TenantLedger,
    blue_ledger: &TenantLedger,
    t_pre_sec: i64,
    stage: &str,
) {
    for &(name, node) in ingresses {
        assert_tenant_metadata_exact(node, name, RED, red_ledger, blue_ledger, stage);
        assert_tenant_metadata_exact(node, name, BLUE, blue_ledger, red_ledger, stage);
        assert_tenant_samples_exact(node, name, RED, red_ledger, t_pre_sec, stage);
        assert_tenant_samples_exact(node, name, BLUE, blue_ledger, t_pre_sec, stage);
    }
}

fn assert_founding_cluster_meta_on_disk(
    nodes: &[Node],
    red_scope: ScopeId,
    blue_scope: ScopeId,
    red_ledger: &TenantLedger,
    blue_ledger: &TenantLedger,
    stage: &str,
) {
    // Node 4 is a joined storage learner, never a founding metadata voting member.
    assert!(
        !nodes[3].dir.join("disk/cluster_meta.json").exists(),
        "{stage}: joined node 4 must not create founding cluster_meta.json"
    );

    let mut persisted_scopes: BTreeMap<(u32, String), usize> = BTreeMap::new();
    for founding in &nodes[..3] {
        let meta_path = founding.dir.join("disk/cluster_meta.json");
        let raw = fs::read(&meta_path).unwrap_or_else(|err| {
            panic!(
                "{stage}: founding node {} missing {}: {err}",
                founding.id,
                meta_path.display()
            )
        });
        let text = String::from_utf8_lossy(&raw);
        for forbidden in [
            UNAUTHORIZED_METRIC,
            "must never persist",
            UNCONFIRMED_ALL_BLOCKED_METRIC,
            "unconfirmed all-blocked",
        ] {
            assert!(
                !text.contains(forbidden),
                "{stage}: founding node {} persisted forbidden metadata {forbidden:?}",
                founding.id
            );
        }
        let persisted: Value = serde_json::from_slice(&raw).unwrap();
        let by_scope = persisted["metadata_by_scope"].as_object().unwrap();
        for (scope, ledger) in [(red_scope, red_ledger), (blue_scope, blue_ledger)] {
            if let Some(scope_map) = by_scope
                .get(&scope.0.to_string())
                .and_then(Value::as_object)
            {
                for family in ledger.metadata.keys() {
                    if scope_map.contains_key(family) {
                        *persisted_scopes
                            .entry((scope.0, family.clone()))
                            .or_insert(0) += 1;
                    }
                }
            }
        }
    }
    for (scope, ledger) in [(red_scope, red_ledger), (blue_scope, blue_ledger)] {
        for family in ledger.metadata.keys() {
            let copies = persisted_scopes
                .get(&(scope.0, family.clone()))
                .copied()
                .unwrap_or(0);
            assert!(
                copies >= 2,
                "{stage}: scope {} family {family} persisted on only {copies} founding peers",
                scope.0
            );
        }
    }
}

#[test]
fn online_expansion_3_to_4_strict_tenant_metadata_read_write_and_joiner_restart() {
    let root = tempfile::tempdir().unwrap();
    let credentials = json!([
        {"bearer": RED.token, "principal": "red", "grants": [{"route": "red", "access": "read_write"}]},
        {"bearer": BLUE.token, "principal": "blue", "grants": [{"route": "blue:*", "access": "read_write"}]},
        {"bearer": OPS_TOKEN, "principal": "ops", "grants": [{"route": "*", "access": "read"}]}
    ]);
    fs::write(root.path().join("tokens.json"), credentials.to_string()).unwrap();

    let (mut nodes, tls, config) = start_storage_cluster(
        root.path(),
        json!({
            "cluster": "online-tenant-meta",
            "require_route_key": true,
            "auth_tokens_file": "tokens.json",
            "route_key_shared_k": {
                "red": 32,
                "blue:app": 32
            }
        }),
        3,
        TABLETS,
    );
    wait_for_ready_ingresses(&nodes);
    let gateway = scale::gateway(root.path(), &config, &tls);
    wait_for_ready_ingresses(std::slice::from_ref(&gateway));
    wait_for_gateway_cluster_status(&gateway, 3, &[], "initial 3-node gateway status");

    // Register both strictly isolated tenant routes via founding ingress (node 1).
    let empty_rw1 = snappy_compress(&[]);
    for tenant in TENANTS {
        post_strict_204(
            &nodes[0],
            tenant,
            &empty_rw1,
            &format!("register strict route {}", tenant.route),
        );
    }

    let (red_scope, blue_scope, initial_raft) = eventually(
        "strict tenant scope allocations synced across founding 3 nodes",
        || {
            let state = raft_disk_state(&nodes[0]);
            let routes = &state["catalog"]["route_key_to_scope"];
            let red_id = routes[RED.route].as_u64()?;
            let blue_id = routes[BLUE.route].as_u64()?;
            let version = state["catalog"]["catalog_version"].as_u64()?;
            let synced = nodes.iter().all(|node| {
                node.status()
                    .ok()
                    .and_then(|status| status["raft"]["catalog_version"].as_u64())
                    .is_some_and(|v| v >= version)
            });
            synced.then_some((
                ScopeId(u32::try_from(red_id).unwrap()),
                ScopeId(u32::try_from(blue_id).unwrap()),
                state,
            ))
        },
    );
    assert_ne!(
        red_scope, blue_scope,
        "tenants must receive distinct ScopeIds"
    );

    let pre_placements = catalog_placements(&initial_raft);
    assert!(
        pre_placements
            .values()
            .all(|p| (1..=3).contains(&p.primary) && (1..=3).contains(&p.secondary)),
        "expected initial 3-node placements: {pre_placements:?}"
    );

    let red_shared_series = select_routed_series(red_scope, SHARED_METRIC, &initial_raft);
    let blue_shared_series = select_routed_series(blue_scope, SHARED_METRIC, &initial_raft);
    let red_post_series = select_routed_series(red_scope, POST_JOIN_METRIC, &initial_raft);
    let blue_post_series = select_routed_series(blue_scope, POST_JOIN_METRIC, &initial_raft);

    let base_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 600;
    let t_pre_sec = base_secs;
    let t_pre_ms = t_pre_sec * 1000;
    let t_post_sec = base_secs + 60;
    let t_post_ms = t_post_sec * 1000;

    for (name, ingress) in [("old", &nodes[0]), ("gateway", &gateway)] {
        for tenant in TENANTS {
            wait_for_strict_query_ready(
                ingress,
                tenant,
                t_pre_sec,
                &format!("pre-join query readiness {name} {}", tenant.route),
            );
        }
    }

    let mut red_ledger = TenantLedger::default();
    let mut blue_ledger = TenantLedger::default();

    // Phase 1 (pre-join): write identically named metric `tenant_shared_measure` with
    // tenant-distinct type/help/unit descriptions and values through founding ingress (node 1).
    let red_pre_meta = MetaRecord {
        family: SHARED_METRIC,
        kind: "gauge",
        help: "red pre-join shared description",
        unit: "red_requests",
    };
    let blue_pre_meta = MetaRecord {
        family: SHARED_METRIC,
        kind: "counter",
        help: "blue pre-join shared description",
        unit: "blue_bytes",
    };

    let red_pre_entries: Vec<(&RoutedSeries, u64)> = red_shared_series
        .iter()
        .map(|s| (s, 10 + s.ord as u64))
        .collect();
    let red_pre_payload = encode_rw1_payload(
        &[(SHARED_METRIC, t_pre_ms, &red_pre_entries)],
        &[red_pre_meta],
    );
    post_strict_204(&nodes[0], RED, &red_pre_payload, "pre-join red write");
    red_ledger.record_metadata(&[red_pre_meta]);
    red_ledger.record_samples(SHARED_METRIC, t_pre_ms, &red_pre_entries);

    // Exact-dedup check before expansion: re-sending identical (type, help, unit) must not duplicate.
    let red_dedup_payload = encode_metadata_only_payload(red_pre_meta);
    post_strict_204(
        &nodes[0],
        RED,
        &red_dedup_payload,
        "pre-join red exact-dedup write",
    );
    red_ledger.record_metadata(&[red_pre_meta]);

    let blue_pre_entries: Vec<(&RoutedSeries, u64)> = blue_shared_series
        .iter()
        .map(|s| (s, 500 + s.ord as u64))
        .collect();
    let blue_pre_payload = encode_rw1_payload(
        &[(SHARED_METRIC, t_pre_ms, &blue_pre_entries)],
        &[blue_pre_meta],
    );
    post_strict_204(&nodes[0], BLUE, &blue_pre_payload, "pre-join blue write");
    blue_ledger.record_metadata(&[blue_pre_meta]);
    blue_ledger.record_samples(SHARED_METRIC, t_pre_ms, &blue_pre_entries);

    let pre_pairs = acknowledged_pairs(&nodes);
    for tid in 1..=u64::from(TABLETS) {
        assert!(
            pre_pairs[&tid].1 >= 1,
            "tablet {tid} committed watermark did not advance on pre-join write"
        );
    }

    assert_auth_boundaries(&nodes[0], "old", t_pre_ms, "pre-join");
    assert_auth_boundaries(&gateway, "gateway", t_pre_ms, "pre-join");
    assert_ingresses_parity(
        &[
            ("old-1", &nodes[0]),
            ("old-2", &nodes[1]),
            ("gateway", &gateway),
        ],
        &red_ledger,
        &blue_ledger,
        t_pre_sec,
        "pre-join",
    );

    // Phase 2: Online 3->4 expansion via `online::join`, without restarting the founding 3 nodes.
    let founding_pids: Vec<u32> = nodes
        .iter()
        .map(|node| node.child.as_ref().unwrap().id())
        .collect();
    nodes.push(join(root.path(), &tls, &config, 4));
    eventually("3->4 expansion completed with node 4 primaries", || {
        let state = raft_disk_state(&nodes[0]);
        let catalog = &state["catalog"];
        let ready_nodes = catalog["storage_nodes"].as_object()?.len() == 4;
        let finished = catalog["expansion"].is_null();
        let took_primary = catalog["tablets"]
            .as_array()?
            .iter()
            .any(|tablet| tablet["primary"] == 4);
        (ready_nodes && finished && took_primary).then_some(())
    });
    wait_for_ready_ingresses(&nodes);
    let settled = wait_for_dual_coverage(&nodes[0], "both copies verified after 3->4 expansion");
    let settled_version = settled["catalog"]["catalog_version"].as_u64().unwrap();
    wait_for_catalog_synced(&nodes, settled_version, 4, &[4]);
    wait_for_gateway_cluster_status(&gateway, 4, &[4], "post-join 4-node gateway status");

    assert_eq!(
        founding_pids,
        nodes[..3]
            .iter()
            .map(|node| node.child.as_ref().unwrap().id())
            .collect::<Vec<_>>(),
        "founding storage nodes must not restart during online 3->4 expansion"
    );

    // Prove node 4 actually took over primary shards with strictly higher epochs and migrated
    // active series for both isolated tenants.
    let post_placements = catalog_placements(&settled);
    let handed_off_tablets: BTreeSet<u64> = (1..=u64::from(TABLETS))
        .filter(|&tid| pre_placements[&tid].primary != 4 && post_placements[&tid].primary == 4)
        .collect();
    assert!(
        !handed_off_tablets.is_empty(),
        "no tablet primary handed off to node 4: {post_placements:?}"
    );
    let post_handoff_pairs = acknowledged_pairs(&nodes);
    for &tid in &handed_off_tablets {
        assert!(
            post_placements[&tid].epoch > pre_placements[&tid].epoch,
            "handed-off tablet {tid} did not advance epoch: before={:?}, after={:?}",
            pre_placements[&tid],
            post_placements[&tid]
        );
        assert_ne!(
            post_placements[&tid].secondary, 4,
            "handed-off tablet {tid} secondary must not be node 4"
        );
        assert!(
            post_handoff_pairs[&tid].0 > pre_pairs[&tid].0
                && post_handoff_pairs[&tid].1 >= pre_pairs[&tid].1,
            "handed-off tablet {tid} watermark regressed: before={:?}, after={:?}",
            pre_pairs[&tid],
            post_handoff_pairs[&tid]
        );
    }

    let node4_status_before_writes = nodes[3].status().unwrap();
    assert_eq!(
        node4_status_before_writes["raft"]["members"],
        json!([1, 2, 3])
    );
    assert_eq!(node4_status_before_writes["raft"]["learners"], json!([4]));
    for (label, series) in [
        ("red shared", &red_shared_series),
        ("blue shared", &blue_shared_series),
        ("red post-join", &red_post_series),
        ("blue post-join", &blue_post_series),
    ] {
        let on_node4 = series
            .iter()
            .filter(|s| handed_off_tablets.contains(&s.tablet))
            .count();
        assert_eq!(
            on_node4,
            handed_off_tablets.len(),
            "{label} routed series must cover every tablet handed off to node 4"
        );
    }
    let node4_active = node4_status_before_writes["storage"]["active_series"]
        .as_u64()
        .unwrap();
    let expected_migrated_per_tenant = handed_off_tablets.len() as u64;
    assert_eq!(
        node4_active,
        expected_migrated_per_tenant * 2,
        "node 4 active_series={node4_active} did not match 2 * {} handed-off tablets",
        handed_off_tablets.len()
    );
    let by_scope = node4_status_before_writes["storage"]["active_series_by_scope"]
        .as_object()
        .unwrap();
    assert_eq!(
        by_scope[&red_scope.0.to_string()].as_u64(),
        Some(expected_migrated_per_tenant),
        "node 4 missing migrated red active_series: {by_scope:?}"
    );
    assert_eq!(
        by_scope[&blue_scope.0.to_string()].as_u64(),
        Some(expected_migrated_per_tenant),
        "node 4 missing migrated blue:app active_series: {by_scope:?}"
    );
    assert!(
        !nodes[3].dir.join("disk/cluster_meta.json").exists(),
        "joined node 4 must not create cluster_meta.json during handoff"
    );

    // Pre-join data and metadata must agree across old, newly joined node 4, and gateway before
    // any post-join writes occur.
    assert_ingresses_parity(
        &[
            ("old", &nodes[0]),
            ("new", &nodes[3]),
            ("gateway", &gateway),
        ],
        &red_ledger,
        &blue_ledger,
        t_pre_sec,
        "post-join before new writes",
    );

    // Phase 3: Write through newly joined node 4 (`nodes[3]`) under strict tenant routing:
    // - Append a distinct new description to the existing `tenant_shared_measure` family while also
    //   re-sending the pre-join description (verifying append-only + exact deduplication).
    // - Introduce a post-join-only metric family shared by both tenants with distinct descriptions.
    let node4_writes_before = node4_status_before_writes["storage"]["metrics"]["write_requests"]
        .as_u64()
        .unwrap();
    let node4_samples_before = node4_status_before_writes["storage"]["metrics"]["samples_ingested"]
        .as_u64()
        .unwrap();

    let red_post_shared_meta = MetaRecord {
        family: SHARED_METRIC,
        kind: "gauge",
        help: "red post-join node4 description",
        unit: "red_cycles",
    };
    let red_post_new_meta = MetaRecord {
        family: POST_JOIN_METRIC,
        kind: "histogram",
        help: "red post-join only latency",
        unit: "red_millis",
    };
    let blue_post_shared_meta = MetaRecord {
        family: SHARED_METRIC,
        kind: "counter",
        help: "blue post-join node4 description",
        unit: "blue_packets",
    };
    let blue_post_new_meta = MetaRecord {
        family: POST_JOIN_METRIC,
        kind: "summary",
        help: "blue post-join only summary",
        unit: "blue_nanos",
    };

    let red_post_shared_entries: Vec<(&RoutedSeries, u64)> = red_shared_series
        .iter()
        .map(|s| (s, 110 + s.ord as u64))
        .collect();
    let red_post_new_entries: Vec<(&RoutedSeries, u64)> = red_post_series
        .iter()
        .map(|s| (s, 210 + s.ord as u64))
        .collect();
    let red_post_payload = encode_rw1_payload(
        &[
            (SHARED_METRIC, t_post_ms, &red_post_shared_entries),
            (POST_JOIN_METRIC, t_post_ms, &red_post_new_entries),
        ],
        &[red_pre_meta, red_post_shared_meta, red_post_new_meta],
    );
    post_strict_204(
        &nodes[3],
        RED,
        &red_post_payload,
        "post-join red write via node 4",
    );
    red_ledger.record_metadata(&[red_pre_meta, red_post_shared_meta, red_post_new_meta]);
    red_ledger.record_samples(SHARED_METRIC, t_post_ms, &red_post_shared_entries);
    red_ledger.record_samples(POST_JOIN_METRIC, t_post_ms, &red_post_new_entries);

    let blue_post_shared_entries: Vec<(&RoutedSeries, u64)> = blue_shared_series
        .iter()
        .map(|s| (s, 610 + s.ord as u64))
        .collect();
    let blue_post_new_entries: Vec<(&RoutedSeries, u64)> = blue_post_series
        .iter()
        .map(|s| (s, 710 + s.ord as u64))
        .collect();
    let blue_post_payload = encode_rw1_payload(
        &[
            (SHARED_METRIC, t_post_ms, &blue_post_shared_entries),
            (POST_JOIN_METRIC, t_post_ms, &blue_post_new_entries),
        ],
        &[blue_pre_meta, blue_post_shared_meta, blue_post_new_meta],
    );
    post_strict_204(
        &nodes[3],
        BLUE,
        &blue_post_payload,
        "post-join blue write via node 4",
    );
    blue_ledger.record_metadata(&[blue_pre_meta, blue_post_shared_meta, blue_post_new_meta]);
    blue_ledger.record_samples(SHARED_METRIC, t_post_ms, &blue_post_shared_entries);
    blue_ledger.record_samples(POST_JOIN_METRIC, t_post_ms, &blue_post_new_entries);

    // Prove the post-join writes actually executed through node 4's HTTP ingress and advanced
    // durable/committed watermarks on node 4's handed-off tablets.
    let node4_status_after_writes = nodes[3].status().unwrap();
    let node4_writes_after = node4_status_after_writes["storage"]["metrics"]["write_requests"]
        .as_u64()
        .unwrap();
    let node4_samples_after = node4_status_after_writes["storage"]["metrics"]["samples_ingested"]
        .as_u64()
        .unwrap();
    assert!(
        node4_writes_after >= node4_writes_before + 2,
        "node 4 write_requests did not advance: before={node4_writes_before}, after={node4_writes_after}"
    );
    let expected_post_samples = (red_post_shared_entries.len()
        + red_post_new_entries.len()
        + blue_post_shared_entries.len()
        + blue_post_new_entries.len()) as u64;
    assert_eq!(
        node4_samples_after - node4_samples_before,
        expected_post_samples,
        "node 4 samples_ingested delta mismatch"
    );

    let post_write_pairs = acknowledged_pairs(&nodes);
    for &tid in &handed_off_tablets {
        assert!(
            post_write_pairs[&tid].0 >= post_handoff_pairs[&tid].0
                && post_write_pairs[&tid].1 > post_handoff_pairs[&tid].1,
            "handed-off tablet {tid} watermark did not advance after node 4 writes: before={:?}, after={:?}",
            post_handoff_pairs[&tid],
            post_write_pairs[&tid]
        );
    }

    // Verify unauthorized / cross-tenant requests directly against node 4 and gateway.
    assert_auth_boundaries(&nodes[3], "new", t_post_ms, "post-join");
    assert_auth_boundaries(&gateway, "gateway", t_post_ms, "post-join");

    // Prove joined node 4 is NOT counted as a founding metadata voting member and that
    // unconfirmed metadata writes never enter the acknowledged catalog:
    // 1. Block all 3 founding peers' `cluster_meta.json.tmp` while leaving node 4 unblocked:
    //    metadata write via node 4 must return 503 and must never persist anywhere.
    // 2. Unblock only founding peer 3 (so 1 founding peer + healthy joined node 4 are unblocked):
    //    metadata write via node 4 must STILL return 503 twice (node 4 cannot cast a 2nd vote).
    // 3. Unblock founding peers 1 and 2: the never-confirmed metric remains absent everywhere,
    //    while retrying `quorum_confirmed_probe` via node 4 now returns strict 204 and persists.
    let red_write_path = format!("/r/{}/api/v1/write", RED.route);
    let unconfirmed_payload = encode_metadata_only_payload(MetaRecord {
        family: UNCONFIRMED_ALL_BLOCKED_METRIC,
        kind: "gauge",
        help: "unconfirmed all-blocked metadata must not persist",
        unit: "none",
    });
    let quorum_probe_meta = MetaRecord {
        family: QUORUM_CONFIRMED_METRIC,
        kind: "info",
        help: "red founding quorum confirmed via node4",
        unit: "red_build",
    };
    let quorum_probe_payload = encode_metadata_only_payload(quorum_probe_meta);

    {
        let mut blockers = BlockerGuard::new();
        for founding in &nodes[..3] {
            blockers.block(founding);
        }
        let (code, body) = nodes[3]
            .request(
                "POST",
                &red_write_path,
                &unconfirmed_payload,
                Some(RED.token),
            )
            .unwrap();
        assert_eq!(
            code,
            503,
            "metadata write via node 4 with all founding peers blocked must return 503, got {code}: {}",
            String::from_utf8_lossy(&body)
        );

        // Leave founding peers 1 and 2 blocked; founding peer 3 + joined node 4 are unblocked.
        blockers.unblock(&nodes[2]);
        for attempt in 1..=2 {
            let (code, body) = nodes[3]
                .request(
                    "POST",
                    &red_write_path,
                    &quorum_probe_payload,
                    Some(RED.token),
                )
                .unwrap();
            assert_eq!(
                code,
                503,
                "attempt {attempt}: 1 founding peer + joined node 4 must not reach metadata quorum (got {code}: {})",
                String::from_utf8_lossy(&body)
            );
        }
        assert!(
            !nodes[3].dir.join("disk/cluster_meta.json").exists(),
            "joined node 4 must not write local cluster_meta.json when founding quorum is blocked"
        );
        blockers.unblock_all();
    }

    // Before confirming `quorum_probe_meta`, verify `unconfirmed_all_blocked` did not leak anywhere.
    for (name, ingress) in [
        ("old", &nodes[0]),
        ("new", &nodes[3]),
        ("gateway", &gateway),
    ] {
        let (code, body) = retry_request(
            &format!("check unconfirmed absent on {name}"),
            ingress,
            "GET",
            "/r/red/api/v1/metadata",
            &[],
            Some(RED.token),
        );
        assert_eq!(code, 200, "{name}: {}", String::from_utf8_lossy(&body));
        let text = String::from_utf8_lossy(&body);
        assert!(
            !text.contains(UNCONFIRMED_ALL_BLOCKED_METRIC),
            "{name}: unconfirmed metadata leaked into /api/v1/metadata: {text}"
        );
    }

    // Retry `quorum_confirmed_probe` through node 4 once founding peers are unblocked -> strict 204.
    post_strict_204(
        &nodes[3],
        RED,
        &quorum_probe_payload,
        "retry quorum_confirmed_probe via node 4 after unblocking founding peers",
    );
    red_ledger.record_metadata(&[quorum_probe_meta]);

    assert_ingresses_parity(
        &[
            ("old", &nodes[0]),
            ("new", &nodes[3]),
            ("gateway", &gateway),
        ],
        &red_ledger,
        &blue_ledger,
        t_pre_sec,
        "post-join before node 4 restart",
    );
    assert_founding_cluster_meta_on_disk(
        &nodes,
        red_scope,
        blue_scope,
        &red_ledger,
        &blue_ledger,
        "post-join before node 4 restart",
    );

    // Phase 4: Same-disk restart of ONLY the newly joined node 4, ONCE.
    // Do not change the founding set or stop any second node.
    let pre_restart_pairs = acknowledged_pairs(&nodes);
    let node4_pid_before_restart = nodes[3].child.as_ref().unwrap().id();
    nodes[3].kill();
    nodes[3].start(&config, false);

    wait_for_ready_ingresses(&nodes);
    let after_restart_raft =
        wait_for_dual_coverage(&nodes[0], "dual coverage after node 4 same-disk restart");
    let after_restart_version = after_restart_raft["catalog"]["catalog_version"]
        .as_u64()
        .unwrap();
    wait_for_catalog_synced(&nodes, after_restart_version, 4, &[4]);
    wait_for_gateway_cluster_status(
        &gateway,
        4,
        &[4],
        "gateway status after node 4 same-disk restart",
    );

    let node4_pid_after_restart = nodes[3].child.as_ref().unwrap().id();
    assert_ne!(
        node4_pid_after_restart, node4_pid_before_restart,
        "node 4 PID did not change across same-disk restart"
    );
    assert_eq!(
        founding_pids,
        nodes[..3]
            .iter()
            .map(|node| node.child.as_ref().unwrap().id())
            .collect::<Vec<_>>(),
        "founding storage nodes must remain continuously running across node 4 restart"
    );

    let after_restart_pairs = acknowledged_pairs(&nodes);
    for tid in 1..=u64::from(TABLETS) {
        let (before_epoch, before_committed) = pre_restart_pairs[&tid];
        let (after_epoch, after_committed) = after_restart_pairs[&tid];
        assert!(
            after_epoch >= before_epoch && after_committed >= before_committed,
            "tablet {tid} watermark regressed across node 4 restart: before=({before_epoch},{before_committed}), after=({after_epoch},{after_committed})"
        );
    }

    // Do not substitute readiness for data: verify every pre-join and post-join metadata entry,
    // raw sample, PromQL sum, disk boundary, and strict auth check after node 4 reopens its disk.
    assert_ingresses_parity(
        &[
            ("old", &nodes[0]),
            ("new", &nodes[3]),
            ("gateway", &gateway),
        ],
        &red_ledger,
        &blue_ledger,
        t_pre_sec,
        "after node 4 same-disk restart",
    );
    assert_founding_cluster_meta_on_disk(
        &nodes,
        red_scope,
        blue_scope,
        &red_ledger,
        &blue_ledger,
        "after node 4 same-disk restart",
    );
    assert_auth_boundaries(&nodes[0], "old", t_post_ms, "after node 4 restart");
    assert_auth_boundaries(&nodes[3], "new", t_post_ms, "after node 4 restart");
    assert_auth_boundaries(&gateway, "gateway", t_post_ms, "after node 4 restart");
}
