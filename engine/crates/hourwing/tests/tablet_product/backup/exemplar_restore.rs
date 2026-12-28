// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 176): verify online consistent backup V2 cut boundaries and
//! fresh-CA isolated restore with durably acknowledged exemplars (`HOURWING-PLAN.md` §2.1,
//! `docs/online-backup.md`).
//!
//! Coverage & scope boundaries:
//! - Uses one real three-process RF=2 cluster on local loopback sockets (local functional
//!   regression only; does NOT constitute multi-host verification).
//! - Writes distinguishable samples and exemplars across two isolated tenants (`/r/ex:alpha`,
//!   `/r/ex:beta`) via Prometheus Remote Write 2.0 (`io.prometheus.write.v2.Request`) BEFORE and
//!   AFTER a single V2 cut on the exact same series at distinct sub-second millisecond timestamps
//!   (including a pre-cut exemplar and post-cut exemplar within the same integer second).
//! - Verifies explicit per-request RW2 write receipts (`X-Prometheus-Remote-Write-Samples-Written`
//!   and `X-Prometheus-Remote-Write-Exemplars-Written`), ingress `/metrics` exemplar counters,
//!   RF=2 primary/secondary tablet watermark parity, source raw `/api/v1/export` and
//!   `/api/v1/query_exemplars` visibility of both batches, independent digest verification
//!   (`online.py verify` + `hourwing backup-inspect`), source-cluster stop + disk wipe + fresh-CA
//!   B2 isolated restore, and restored readback containing ONLY pre-cut records with zero
//!   post-cut leakage and strict cross-tenant isolation.
//! - Scoped strictly to existing metric-exemplar storage/query paths (not M4 native logs/traces).

use super::*;

#[path = "exemplar_restore/starts.rs"]
mod starts;

const TABLET_COUNT: usize = 8;
const METRIC: &str = "exemplar_backup_duration_seconds";
const CUT_ID: &str = "v2-exemplar-cut-1";
const SERIES_SLOTS: [(&str, &str); 3] = [("submit", "s0"), ("capture", "s1"), ("refund", "s2")];

#[derive(Clone, Copy)]
struct TenantSpec {
    route_key: &'static str,
    route: &'static str,
    tag: &'static str,
    service: &'static str,
    ms_offset: i64,
    value_base: f64,
    exemplar_base: f64,
    hex_prefix: u8,
}

const TENANTS: [TenantSpec; 2] = [
    TenantSpec {
        route_key: "ex:alpha",
        route: "/r/ex:alpha",
        tag: "alpha",
        service: "checkout",
        ms_offset: 125,
        value_base: 100.0,
        exemplar_base: 0.125,
        hex_prefix: 0xa1,
    },
    TenantSpec {
        route_key: "ex:beta",
        route: "/r/ex:beta",
        tag: "beta",
        service: "billing",
        ms_offset: 225,
        value_base: 500.0,
        exemplar_base: 10.125,
        hex_prefix: 0xb2,
    },
];

#[derive(Clone, Copy)]
struct WaveSpec {
    index: u8,
    cut_label: &'static str,
    wave_label: &'static str,
    /// Millisecond offset added to `TIME_MS + tenant.ms_offset + series_idx * 25`.
    /// `PRE_2` (`2_000`) and `POST_1` (`2_500`) deliberately share integer second
    /// `TIME_MS / 1000 + 2` so sub-second millisecond separation is proved across the V2 cut.
    base_offset_ms: i64,
}

const PRE_1: WaveSpec = WaveSpec {
    index: 1,
    cut_label: "pre",
    wave_label: "pre1",
    base_offset_ms: 1_000,
};
const PRE_2: WaveSpec = WaveSpec {
    index: 2,
    cut_label: "pre",
    wave_label: "pre2",
    base_offset_ms: 2_000,
};
const POST_1: WaveSpec = WaveSpec {
    index: 3,
    cut_label: "post",
    wave_label: "post1",
    base_offset_ms: 2_500,
};
const POST_2: WaveSpec = WaveSpec {
    index: 4,
    cut_label: "post",
    wave_label: "post2",
    base_offset_ms: 5_000,
};
const RESTORED_1: WaveSpec = WaveSpec {
    index: 5,
    cut_label: "restored",
    wave_label: "restored1",
    base_offset_ms: 9_000,
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct ExpectedExemplar {
    labels: BTreeMap<String, String>,
    value_wire: String,
    value_bits: u64,
    timestamp_ms: i64,
}

type SeriesLabels = BTreeMap<String, String>;
type ExpectedExemplarMap = BTreeMap<SeriesLabels, Vec<ExpectedExemplar>>;
type ExpectedSampleMap = BTreeMap<SeriesLabels, BTreeMap<i64, u64>>;

impl TenantSpec {
    fn series_labels(&self, slot_idx: usize) -> SeriesLabels {
        let (endpoint, slot) = SERIES_SLOTS[slot_idx];
        BTreeMap::from([
            ("__name__".to_owned(), METRIC.to_owned()),
            ("endpoint".to_owned(), endpoint.to_owned()),
            ("service".to_owned(), self.service.to_owned()),
            ("slot".to_owned(), slot.to_owned()),
            ("tenant".to_owned(), self.tag.to_owned()),
        ])
    }

    fn timestamp_ms(&self, wave: WaveSpec, slot_idx: usize) -> i64 {
        let ts = TIME_MS + wave.base_offset_ms + self.ms_offset + (slot_idx as i64) * 25;
        assert_ne!(
            ts % 1000,
            0,
            "test timestamp {ts} must carry non-zero sub-second milliseconds"
        );
        ts
    }

    fn sample_value(&self, wave: WaveSpec, slot_idx: usize) -> f64 {
        self.value_base + f64::from(wave.index) * 10.0 + (slot_idx as f64) + 0.25
    }

    fn exemplar_value(&self, wave: WaveSpec, slot_idx: usize) -> f64 {
        self.exemplar_base + f64::from(wave.index) * 1.5 + (slot_idx as f64) * 0.25
    }

    fn trace_and_span_ids(&self, wave: WaveSpec, slot_idx: usize) -> (String, String) {
        let trace_id = format!(
            "{:02x}112233445566778899aabbccdd{:02x}{:02x}",
            self.hex_prefix, wave.index, slot_idx
        );
        let span_id = format!(
            "{:02x}ddeeff0011{:02x}{:02x}",
            self.hex_prefix, wave.index, slot_idx
        );
        assert_eq!(trace_id.len(), 32);
        assert_eq!(span_id.len(), 16);
        (trace_id, span_id)
    }

    fn expected_exemplar(&self, wave: WaveSpec, slot_idx: usize) -> ExpectedExemplar {
        let (trace_id, span_id) = self.trace_and_span_ids(wave, slot_idx);
        let value = self.exemplar_value(wave, slot_idx);
        let labels = BTreeMap::from([
            ("cut".to_owned(), wave.cut_label.to_owned()),
            ("span_id".to_owned(), span_id),
            ("trace_id".to_owned(), trace_id),
            ("wave".to_owned(), wave.wave_label.to_owned()),
        ]);
        ExpectedExemplar {
            labels,
            value_wire: format_wire_f64(value),
            value_bits: value.to_bits(),
            timestamp_ms: self.timestamp_ms(wave, slot_idx),
        }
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

fn format_timestamp_ms(ms: i64) -> String {
    assert!(ms >= 0, "expected non-negative epoch milliseconds: {ms}");
    let secs = ms / 1000;
    let frac = ms % 1000;
    match frac {
        0 => secs.to_string(),
        n if n % 100 == 0 => format!("{secs}.{}", n / 100),
        n if n % 10 == 0 => format!("{secs}.{:02}", n / 10),
        n => format!("{secs}.{n:03}"),
    }
}

fn parse_wire_timestamp_ms(value: &Value, context: &str) -> i64 {
    if let Some(secs) = value.as_i64() {
        return secs
            .checked_mul(1000)
            .unwrap_or_else(|| panic!("{context}: timestamp overflow: {value}"));
    }
    let secs = value
        .as_f64()
        .unwrap_or_else(|| panic!("{context}: expected numeric exemplar timestamp, got {value}"));
    assert!(
        secs.is_finite(),
        "{context}: non-finite exemplar timestamp: {value}"
    );
    (secs * 1000.0).round() as i64
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn put_len_delim(out: &mut Vec<u8>, field_number: u64, payload: &[u8]) {
    put_varint(out, (field_number << 3) | 2);
    put_varint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

/// Encodes one Prometheus Remote Write 2.0 (`io.prometheus.write.v2.Request`) payload containing
/// every configured series' sample and exemplar for `(tenant, wave)`.
fn encode_rw2_wave(tenant: &TenantSpec, wave: WaveSpec) -> Vec<u8> {
    let mut symbols: Vec<String> = vec![String::new()];
    let mut index_by_symbol: BTreeMap<String, u32> = BTreeMap::from([(String::new(), 0)]);
    let mut intern = |text: &str| -> u32 {
        if let Some(&idx) = index_by_symbol.get(text) {
            return idx;
        }
        let idx = u32::try_from(symbols.len()).expect("RW2 symbol index fits u32");
        let owned = text.to_owned();
        symbols.push(owned.clone());
        index_by_symbol.insert(owned, idx);
        idx
    };

    let mut series_payloads = Vec::with_capacity(SERIES_SLOTS.len());
    for slot_idx in 0..SERIES_SLOTS.len() {
        let series_labels = tenant.series_labels(slot_idx);
        assert!(series_labels.contains_key("__name__"));
        let mut label_refs = Vec::new();
        for (name, value) in &series_labels {
            assert!(!name.is_empty() && !value.is_empty());
            put_varint(&mut label_refs, u64::from(intern(name)));
            put_varint(&mut label_refs, u64::from(intern(value)));
        }

        let ts_ms = tenant.timestamp_ms(wave, slot_idx);
        let sample_val = tenant.sample_value(wave, slot_idx);
        let start_ts_ms = starts::sample_start_timestamp_ms(tenant, wave, slot_idx);
        let mut sample_buf = Vec::with_capacity(28);
        sample_buf.push(0x09); // Sample.value (field 1, fixed64)
        sample_buf.extend_from_slice(&sample_val.to_le_bytes());
        sample_buf.push(0x10); // Sample.timestamp (field 2, int64 varint)
        put_varint(&mut sample_buf, ts_ms as u64);
        if start_ts_ms != 0 {
            sample_buf.push(0x18); // Sample.start_timestamp (field 3, int64 varint)
            put_varint(&mut sample_buf, start_ts_ms as u64);
        }

        let expected_ex = tenant.expected_exemplar(wave, slot_idx);
        let mut ex_refs = Vec::new();
        let mut runes = 0usize;
        for (name, value) in &expected_ex.labels {
            assert!(!name.is_empty() && !value.is_empty());
            runes += name.chars().count() + value.chars().count();
            put_varint(&mut ex_refs, u64::from(intern(name)));
            put_varint(&mut ex_refs, u64::from(intern(value)));
        }
        assert!(
            runes <= 128,
            "exemplar labels exceed 128-rune Prometheus limit: {runes}"
        );
        let mut exemplar_buf = Vec::new();
        put_len_delim(&mut exemplar_buf, 1, &ex_refs); // Exemplar.labels_refs (field 1, packed)
        exemplar_buf.push(0x11); // Exemplar.value (field 2, fixed64)
        exemplar_buf.extend_from_slice(&expected_ex.value_bits.to_le_bytes());
        exemplar_buf.push(0x18); // Exemplar.timestamp (field 3, int64 varint)
        put_varint(&mut exemplar_buf, expected_ex.timestamp_ms as u64);

        let mut ts_buf = Vec::new();
        put_len_delim(&mut ts_buf, 1, &label_refs); // TimeSeries.labels_refs (field 1)
        put_len_delim(&mut ts_buf, 2, &sample_buf); // TimeSeries.samples (field 2)
        put_len_delim(&mut ts_buf, 4, &exemplar_buf); // TimeSeries.exemplars (field 4)
        series_payloads.push(ts_buf);
    }

    let mut request = Vec::new();
    for sym in &symbols {
        put_len_delim(&mut request, 4, sym.as_bytes()); // Request.symbols (field 4)
    }
    for ts_buf in &series_payloads {
        put_len_delim(&mut request, 5, ts_buf); // Request.timeseries (field 5)
    }
    starts::assert_rw2_wave_decodes(tenant, wave, &request);
    snappy_compress(&request)
}

struct HttpReply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn read_http_reply_with_headers(stream: &mut TcpStream) -> std::io::Result<HttpReply> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 8192];
    let sep = loop {
        if let Some(pos) = out.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "incomplete HTTP headers before EOF (bytes_received={})",
                        out.len()
                    ),
                ));
            }
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    };

    let head = std::str::from_utf8(&out[..sep]).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "non-UTF-8 HTTP headers")
    })?;
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("malformed HTTP status line: {head:?}"),
            )
        })?;

    let mut headers = BTreeMap::new();
    let mut content_length: Option<usize> = None;
    for line in head.lines().skip(1) {
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim().to_ascii_lowercase();
        let value = val.trim().to_owned();
        if key == "content-length" {
            content_length = Some(value.parse::<usize>().map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid Content-Length {value:?}"),
                )
            })?);
        }
        headers.insert(key, value);
    }

    let body_start = sep + 4;
    if status == 204 || status == 304 || content_length == Some(0) {
        return Ok(HttpReply {
            status,
            headers,
            body: Vec::new(),
        });
    }
    if let Some(expected_len) = content_length {
        let target_len = body_start.checked_add(expected_len).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "Content-Length overflow")
        })?;
        while out.len() < target_len {
            match stream.read(&mut chunk) {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "truncated HTTP body (status={status}, received={}, expected={expected_len})",
                            out.len() - body_start
                        ),
                    ));
                }
                Ok(n) => out.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        return Ok(HttpReply {
            status,
            headers,
            body: out[body_start..target_len].to_vec(),
        });
    }

    loop {
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Ok(HttpReply {
                    status,
                    headers,
                    body: out[body_start..].to_vec(),
                });
            }
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
}

fn post_rw2(node: &Node, path: &str, body: &[u8]) -> std::io::Result<HttpReply> {
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let header = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    read_http_reply_with_headers(&mut stream)
}

fn http_get_with_headers(
    node: &Node,
    path: &str,
    headers: &[(&str, &str)],
) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for &(name, value) in headers {
        req.push_str(name);
        req.push_str(": ");
        req.push_str(value);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    read_http_reply(&mut stream)
}

fn http_get(node: &Node, path: &str) -> std::io::Result<(u16, Vec<u8>)> {
    http_get_with_headers(node, path, &[])
}

fn retry_get_with_headers(
    label: &str,
    node: &Node,
    path: &str,
    headers: &[(&str, &str)],
) -> (u16, Vec<u8>) {
    eventually(label, || match http_get_with_headers(node, path, headers) {
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Ok((503, _)) => None,
        Ok(reply) => Some(reply),
        Err(err) => panic!("{label}: transport error: {err}"),
    })
}

fn retry_get(label: &str, node: &Node, path: &str) -> (u16, Vec<u8>) {
    retry_get_with_headers(label, node, path, &[])
}

/// Sends one Remote Write 2.0 batch and strictly asserts the HTTP 204 receipt AND explicit
/// `X-Prometheus-Remote-Write-*-Written` headers so missing receipts or sample-only writes
/// cannot pass as acknowledged exemplars.
fn write_rw2_wave_with_receipt(node: &Node, tenant: &TenantSpec, wave: WaveSpec) -> usize {
    let body = encode_rw2_wave(tenant, wave);
    let path = format!("{}/api/v1/write", tenant.route);
    let label = format!(
        "RW2 write tenant={} wave={} via node {}",
        tenant.tag, wave.wave_label, node.id
    );
    let mut retries = 0usize;
    let reply = eventually(&label, || match post_rw2(node, &path, &body) {
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {
            retries += 1;
            None
        }
        Ok(reply) if reply.status == 503 => {
            retries += 1;
            None
        }
        Ok(reply) => Some(reply),
        Err(err) => panic!("{label}: transport error: {err}"),
    });
    assert_eq!(
        reply.status,
        204,
        "{label}: expected HTTP 204, got {}: {}",
        reply.status,
        String::from_utf8_lossy(&reply.body)
    );
    let require_written = |header_name: &str| -> usize {
        reply
            .headers
            .get(header_name)
            .unwrap_or_else(|| panic!("{label}: missing required receipt header {header_name:?}"))
            .parse::<usize>()
            .unwrap_or_else(|err| {
                panic!("{label}: non-integer receipt header {header_name:?}: {err}")
            })
    };
    let expected_count = SERIES_SLOTS.len();
    assert_eq!(
        require_written("x-prometheus-remote-write-samples-written"),
        expected_count,
        "{label}: sample write receipt mismatch ({:?})",
        reply.headers
    );
    assert_eq!(
        require_written("x-prometheus-remote-write-histograms-written"),
        0,
        "{label}: unexpected histogram receipt ({:?})",
        reply.headers
    );
    assert_eq!(
        require_written("x-prometheus-remote-write-exemplars-written"),
        expected_count,
        "{label}: exemplar write receipt mismatch ({:?})",
        reply.headers
    );
    retries
}

fn cluster_status_data(node: &Node) -> std::io::Result<Value> {
    let (code, body) = http_get(node, "/api/v1/status/cluster")?;
    if code != 200 {
        return Err(std::io::Error::other(format!(
            "GET /api/v1/status/cluster on node {} returned HTTP {code}: {}",
            node.id,
            String::from_utf8_lossy(&body)
        )));
    }
    let parsed: Value = serde_json::from_slice(&body)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    if parsed["status"] != "success" {
        return Err(std::io::Error::other(format!(
            "unexpected /api/v1/status/cluster payload on node {}: {parsed}",
            node.id
        )));
    }
    Ok(parsed["data"].clone())
}

/// Works identically on both source and restored clusters (uses live peer `STATUS` and
/// `/api/v1/status/cluster` rather than assuming a source-only `disk/` layout).
fn wait_for_three_node_convergence(nodes: &[Node], label: &str) -> (u64, Value) {
    assert_eq!(nodes.len(), 3);
    eventually(label, || {
        let statuses: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = statuses[0]["raft"]["leader"].as_u64()?;
        let term = statuses[0]["raft"]["term"].as_u64()?;
        let catalog_version = statuses[0]["raft"]["catalog_version"].as_u64()?;
        if catalog_version < 2 {
            return None;
        }
        let agreed = statuses.iter().all(|s| {
            s["raft"]["leader"] == leader
                && s["raft"]["term"] == term
                && s["raft"]["catalog_version"] == catalog_version
                && s["raft"]["members"] == json!([1, 2, 3])
                && s["raft"]["storage_nodes"] == json!([1, 2, 3])
                && s["raft"]["removed_nodes"] == json!([])
                && s["raft"]["draining_nodes"] == json!([])
                && s["raft"]["expansion"].is_null()
                && !s["raft"]["applied"].is_null()
                && s["raft"]["applied"] == s["raft"]["committed"]
                && s["storage"]["poisoned"] == false
        });
        if !agreed {
            return None;
        }
        let leader_idx = usize::try_from(leader.checked_sub(1)?).ok()?;
        let view = cluster_status_data(nodes.get(leader_idx)?).ok()?;
        let node_entries = view["nodes"].as_array()?;
        let all_nodes_healthy = node_entries.len() == 3
            && node_entries.iter().all(|n| {
                n["reachable"] == true
                    && n["healthy"] == true
                    && n["draining"] == false
                    && n["poisoned"] == false
            });
        let tablet_entries = view["tablets"].as_array()?;
        let all_tablets_ready = tablet_entries.len() == TABLET_COUNT
            && tablet_entries.iter().all(|t| {
                t["primary_healthy"] == true
                    && t["secondary_healthy"] == true
                    && t["primary_caught_up"] == true
                    && t["secondary_caught_up"] == true
                    && t["primary_lease_valid"] == true
            });
        (all_nodes_healthy && all_tablets_ready).then_some((leader, view))
    })
}

fn snapshot_rf2_committed_watermarks(
    nodes: &[Node],
    status_view: &Value,
    label: &str,
) -> BTreeMap<u64, u64> {
    let tablets = status_view["tablets"]
        .as_array()
        .expect("cluster status tablets");
    eventually(label, || {
        let statuses: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let find_replica = |node_id: u64, tid: u64| -> Option<(String, u64, u64, u64)> {
            let idx = usize::try_from(node_id.checked_sub(1)?).ok()?;
            let row = statuses
                .get(idx)?
                .get("storage")?
                .get("tablets")?
                .as_array()?
                .iter()
                .find(|entry| entry["tablet"].as_u64() == Some(tid))?;
            Some((
                row["role"].as_str()?.to_owned(),
                row["epoch"].as_u64()?,
                row["durable"].as_u64()?,
                row["committed"].as_u64()?,
            ))
        };
        let mut watermarks = BTreeMap::new();
        for t in tablets {
            let tid = t["tablet_id"].as_u64()?;
            let epoch = t["epoch"].as_u64()?;
            let primary_id = t["primary_node"].as_u64()?;
            let secondary_id = t["secondary_node"].as_u64()?;
            let (p_role, p_epoch, p_dur, p_com) = find_replica(primary_id, tid)?;
            let (s_role, s_epoch, s_dur, s_com) = find_replica(secondary_id, tid)?;
            if p_role != "Primary"
                || s_role != "Secondary"
                || p_epoch != epoch
                || s_epoch != epoch
                || p_dur < p_com
                || s_com != p_com
                || s_dur < s_com
            {
                return None;
            }
            watermarks.insert(tid, p_com);
        }
        (watermarks.len() == TABLET_COUNT).then_some(watermarks)
    })
}

fn exemplar_ingress_metrics(node: &Node) -> (u64, u64, u64, u64) {
    let label = format!("GET /metrics on node {}", node.id);
    let (code, body) = retry_get(&label, node, "/metrics");
    assert_eq!(code, 200, "{label}: {}", String::from_utf8_lossy(&body));
    let text = String::from_utf8(body).expect("/metrics UTF-8");
    let counter = |prefix: &str| -> u64 {
        text.lines()
            .find_map(|line| line.strip_prefix(prefix)?.trim().parse::<u64>().ok())
            .unwrap_or_else(|| panic!("{label}: missing metric line {prefix:?}"))
    };
    (
        counter("hourwing_exemplars_accepted_total "),
        counter("hourwing_exemplars_dropped_total{reason=\"invalid\"} "),
        counter("hourwing_exemplars_dropped_total{reason=\"request_limit\"} "),
        counter("hourwing_exemplars_dropped_total{reason=\"rejected_tablet\"} "),
    )
}

fn query_exemplars_ms(
    node: &Node,
    route: &str,
    selector: &str,
    start_ms: i64,
    end_ms: i64,
    label: &str,
) -> Value {
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", selector)
        .append_pair("start", &format_timestamp_ms(start_ms))
        .append_pair("end", &format_timestamp_ms(end_ms))
        .finish();
    let path = format!("{route}/api/v1/query_exemplars?{qs}");
    let (status, body) = retry_get(label, node, &path);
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
        "{label}: durable exemplar read must not emit warnings: {reply}"
    );
    reply
}

fn parse_exemplar_reply(reply: &Value, label: &str) -> ExpectedExemplarMap {
    let mut out = BTreeMap::new();
    for entry in reply["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{label}: missing data array in {reply}"))
    {
        let series_labels: SeriesLabels = entry["seriesLabels"]
            .as_object()
            .unwrap_or_else(|| panic!("{label}: missing seriesLabels object in {entry}"))
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.as_str()
                        .unwrap_or_else(|| panic!("{label}: non-string label value in {entry}"))
                        .to_owned(),
                )
            })
            .collect();
        let exemplars: Vec<ExpectedExemplar> = entry["exemplars"]
            .as_array()
            .unwrap_or_else(|| panic!("{label}: missing exemplars array in {entry}"))
            .iter()
            .map(|item| {
                let labels: BTreeMap<String, String> = item["labels"]
                    .as_object()
                    .unwrap_or_else(|| panic!("{label}: missing exemplar labels in {item}"))
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            v.as_str()
                                .unwrap_or_else(|| {
                                    panic!("{label}: non-string exemplar label in {item}")
                                })
                                .to_owned(),
                        )
                    })
                    .collect();
                let value_wire = item["value"]
                    .as_str()
                    .unwrap_or_else(|| panic!("{label}: non-string exemplar value in {item}"))
                    .to_owned();
                let value_bits = value_wire
                    .parse::<f64>()
                    .unwrap_or_else(|err| {
                        panic!("{label}: invalid exemplar float {value_wire:?}: {err}")
                    })
                    .to_bits();
                let timestamp_ms = parse_wire_timestamp_ms(&item["timestamp"], label);
                ExpectedExemplar {
                    labels,
                    value_wire,
                    value_bits,
                    timestamp_ms,
                }
            })
            .collect();
        assert!(
            out.insert(series_labels, exemplars).is_none(),
            "{label}: duplicate seriesLabels in {reply}"
        );
    }
    out
}

fn expected_samples_for(tenant: &TenantSpec, waves: &[WaveSpec]) -> ExpectedSampleMap {
    let mut expected = BTreeMap::new();
    if waves.is_empty() {
        return expected;
    }
    for slot_idx in 0..SERIES_SLOTS.len() {
        let mut points = BTreeMap::new();
        for &wave in waves {
            let ts = tenant.timestamp_ms(wave, slot_idx);
            let bits = tenant.sample_value(wave, slot_idx).to_bits();
            assert!(points.insert(ts, bits).is_none());
        }
        expected.insert(tenant.series_labels(slot_idx), points);
    }
    expected
}

fn expected_exemplars_for(
    tenant: &TenantSpec,
    slots: &[usize],
    waves: &[WaveSpec],
) -> ExpectedExemplarMap {
    let mut expected = BTreeMap::new();
    if slots.is_empty() || waves.is_empty() {
        return expected;
    }
    for &slot_idx in slots {
        let list: Vec<ExpectedExemplar> = waves
            .iter()
            .map(|&wave| tenant.expected_exemplar(wave, slot_idx))
            .collect();
        expected.insert(tenant.series_labels(slot_idx), list);
    }
    expected
}

/// Verifies raw `/api/v1/export` exact series labels, exact millisecond timestamps, and exact
/// IEEE-754 sample values with zero lookback or interpolation.
fn assert_raw_export(
    node: &Node,
    route: &str,
    selector: &str,
    expected: &ExpectedSampleMap,
    stage: &str,
) {
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("match[]", selector)
        .finish();
    let path = format!("{route}/api/v1/export?{qs}");
    let label = format!(
        "{stage} raw export route={route:?} selector={selector:?} node {}",
        node.id
    );
    let (status, body) = retry_get(&label, node, &path);
    assert_eq!(status, 200, "{label}: {}", String::from_utf8_lossy(&body));
    let text = String::from_utf8(body).expect("raw export UTF-8");
    let mut got: ExpectedSampleMap = BTreeMap::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(line)
            .unwrap_or_else(|err| panic!("{label}: invalid export JSON line ({err}): {line}"));
        let metric: SeriesLabels = row["metric"]
            .as_object()
            .unwrap_or_else(|| panic!("{label}: missing metric object in {row}"))
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.as_str()
                        .unwrap_or_else(|| panic!("{label}: non-string metric label in {row}"))
                        .to_owned(),
                )
            })
            .collect();
        let timestamps = row["timestamps"]
            .as_array()
            .unwrap_or_else(|| panic!("{label}: missing timestamps array in {row}"));
        let values = row["values"]
            .as_array()
            .unwrap_or_else(|| panic!("{label}: missing values array in {row}"));
        assert!(!timestamps.is_empty(), "{label}: empty series {row}");
        assert_eq!(timestamps.len(), values.len(), "{label}: {row}");
        let mut points = BTreeMap::new();
        for (ts, val) in timestamps.iter().zip(values.iter()) {
            let ts_ms = ts
                .as_i64()
                .unwrap_or_else(|| panic!("{label}: non-integer export timestamp in {row}"));
            let val_bits = val
                .as_f64()
                .unwrap_or_else(|| panic!("{label}: non-float export value in {row}"))
                .to_bits();
            assert!(
                points.insert(ts_ms, val_bits).is_none(),
                "{label}: duplicate sample timestamp {ts_ms} in {row}"
            );
        }
        assert!(
            got.insert(metric, points).is_none(),
            "{label}: duplicate exported series in {row}"
        );
    }
    assert_eq!(&got, expected, "{label}: raw export mismatch");
}

fn assert_tenant_view(
    node: &Node,
    tenant: &TenantSpec,
    other: &TenantSpec,
    visible_waves: &[WaveSpec],
    absent_waves: &[WaveSpec],
    stage: &str,
) {
    let all_slots = [0usize, 1, 2];

    // 1. Raw sample export parity (exact labels, millisecond timestamps, exact f64 bits).
    let expected_samples = expected_samples_for(tenant, visible_waves);
    assert_raw_export(node, tenant.route, METRIC, &expected_samples, stage);

    // 1b. RW2 sample start_timestamp and timestamp cross-checks across cut/restore boundaries.
    starts::assert_tenant_start_timestamps(node, tenant, other, visible_waves, absent_waves, stage);

    // 2. Wide exemplar query encompassing BOTH pre-cut and post-cut timestamps.
    let wide_start = TIME_MS - 60_000;
    let wide_end = TIME_MS + 60_000;
    let wide_label = format!(
        "{stage} wide exemplars tenant={} node {}",
        tenant.tag, node.id
    );
    let wide_reply = query_exemplars_ms(
        node,
        tenant.route,
        METRIC,
        wide_start,
        wide_end,
        &wide_label,
    );
    let wide_map = parse_exemplar_reply(&wide_reply, &wide_label);
    let expected_all = expected_exemplars_for(tenant, &all_slots, visible_waves);
    assert_eq!(wide_map, expected_all, "{wide_label}: {wide_reply}");

    // Explicitly verify forbidden/absent waves (e.g. post-cut traces/spans/timestamps after restore)
    // do not appear anywhere in the returned exemplar map.
    if !absent_waves.is_empty() {
        let mut forbidden_traces = BTreeSet::new();
        let mut forbidden_spans = BTreeSet::new();
        let mut forbidden_ts = BTreeSet::new();
        for &wave in absent_waves {
            for slot_idx in all_slots {
                let (trace_id, span_id) = tenant.trace_and_span_ids(wave, slot_idx);
                forbidden_traces.insert(trace_id);
                forbidden_spans.insert(span_id);
                forbidden_ts.insert(tenant.timestamp_ms(wave, slot_idx));
            }
        }
        for exemplars in wide_map.values() {
            for ex in exemplars {
                assert!(
                    !forbidden_traces.contains(ex.labels["trace_id"].as_str()),
                    "{wide_label}: forbidden trace_id leaked: {ex:?}"
                );
                assert!(
                    !forbidden_spans.contains(ex.labels["span_id"].as_str()),
                    "{wide_label}: forbidden span_id leaked: {ex:?}"
                );
                assert!(
                    !forbidden_ts.contains(&ex.timestamp_ms),
                    "{wide_label}: forbidden timestamp leaked: {ex:?}"
                );
            }
        }
    }

    // 3. Exact sub-second millisecond window checks:
    //    - single-millisecond exact window for every visible wave on slot 0
    //    - single-millisecond exact window for every absent wave on slot 0 (must be empty)
    //    - pre-window before the earliest sample (must be empty)
    for &wave in visible_waves {
        let ts = tenant.timestamp_ms(wave, 0);
        let label = format!(
            "{stage} exact-ms visible tenant={} wave={} node {}",
            tenant.tag, wave.wave_label, node.id
        );
        let reply = query_exemplars_ms(node, tenant.route, METRIC, ts, ts, &label);
        assert_eq!(
            parse_exemplar_reply(&reply, &label),
            expected_exemplars_for(tenant, &[0], &[wave]),
            "{label}: {reply}"
        );
    }
    for &wave in absent_waves {
        let ts = tenant.timestamp_ms(wave, 0);
        let label = format!(
            "{stage} exact-ms absent tenant={} wave={} node {}",
            tenant.tag, wave.wave_label, node.id
        );
        let reply = query_exemplars_ms(node, tenant.route, METRIC, ts, ts, &label);
        assert!(
            parse_exemplar_reply(&reply, &label).is_empty(),
            "{label}: expected empty window for absent wave, got {reply}"
        );
    }
    let earliest_ts = visible_waves
        .iter()
        .map(|&w| tenant.timestamp_ms(w, 0))
        .min()
        .expect("at least one visible wave");
    let before_label = format!(
        "{stage} before-range tenant={} node {}",
        tenant.tag, node.id
    );
    let before_reply = query_exemplars_ms(
        node,
        tenant.route,
        METRIC,
        earliest_ts - 60_000,
        earliest_ts - 1,
        &before_label,
    );
    assert!(
        parse_exemplar_reply(&before_reply, &before_label).is_empty(),
        "{before_label}: expected empty pre-range window, got {before_reply}"
    );

    // 4. Cross-tenant isolation on BOTH `/api/v1/export` and `/api/v1/query_exemplars`.
    let empty_samples = ExpectedSampleMap::new();
    for (selector, kind) in [
        (
            format!(r#"{METRIC}{{tenant="{}"}}"#, other.tag),
            "other-tenant-label",
        ),
        (
            format!(r#"{METRIC}{{service="{}"}}"#, other.service),
            "other-service-label",
        ),
    ] {
        assert_raw_export(
            node,
            tenant.route,
            &selector,
            &empty_samples,
            &format!("{stage} export isolation ({kind})"),
        );
        let iso_label = format!(
            "{stage} exemplar isolation ({kind}) tenant={} node {}",
            tenant.tag, node.id
        );
        let iso_reply = query_exemplars_ms(
            node,
            tenant.route,
            &selector,
            wide_start,
            wide_end,
            &iso_label,
        );
        assert!(
            parse_exemplar_reply(&iso_reply, &iso_label).is_empty(),
            "{iso_label}: leaked cross-tenant exemplar: {iso_reply}"
        );
    }
}

fn assert_default_scope_isolated(node: &Node, stage: &str) {
    let empty_samples = ExpectedSampleMap::new();
    assert_raw_export(
        node,
        "",
        METRIC,
        &empty_samples,
        &format!("{stage} default-scope export isolation"),
    );
    let label = format!("{stage} default-scope exemplar isolation node {}", node.id);
    let reply = query_exemplars_ms(node, "", METRIC, TIME_MS - 60_000, TIME_MS + 60_000, &label);
    assert!(
        parse_exemplar_reply(&reply, &label).is_empty(),
        "{label}: leaked tenant exemplar into default scope: {reply}"
    );
}

#[test]
fn v2_backup_exemplar_cut_and_fresh_ca_restore() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let route_key_shared_k: BTreeMap<&str, usize> = TENANTS
        .iter()
        .map(|tenant| (tenant.route_key, TABLET_COUNT))
        .collect();
    let (mut nodes, source_tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-exemplar-restore",
            "route_key_shared_k": route_key_shared_k
        }),
        3,
        TABLET_COUNT as u16,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);
    let (source_leader, _) =
        wait_for_three_node_convergence(&nodes, "initial 3-node source convergence");
    let source_leader_idx = (source_leader - 1) as usize;

    // Register both tenant routes and confirm query readiness before writing.
    for tenant in &TENANTS {
        eventually(&format!("register route {}", tenant.route), || {
            match push(&nodes[source_leader_idx], tenant.route, &[]) {
                Ok((204, _)) => Some(()),
                _ => None,
            }
        });
        wait_for_query_readiness(&nodes[0], tenant.route, METRIC, &[]);
    }
    wait_for_query_readiness(&nodes[0], "", METRIC, &[]);
    wait_for_dual_coverage(
        &nodes[source_leader_idx],
        "initial RF=2 dual coverage on source cluster",
    );
    let (_, pre_write_status) =
        wait_for_three_node_convergence(&nodes, "settled source cluster before pre-cut writes");
    let source_routes = nodes[source_leader_idx].status().unwrap()["raft"]["routes"].clone();
    for tenant in &TENANTS {
        assert!(
            source_routes[tenant.route_key].as_u64().is_some(),
            "registered route key {:?} missing from source Raft routes: {source_routes}",
            tenant.route_key
        );
    }
    let baseline_watermarks =
        snapshot_rf2_committed_watermarks(&nodes, &pre_write_status, "baseline RF=2 watermarks");

    // 1. Write pre-cut batch (PRE_1 + PRE_2) for BOTH tenants with strict RW2 receipts.
    let mut total_retries = 0usize;
    for tenant in &TENANTS {
        total_retries += write_rw2_wave_with_receipt(&nodes[0], tenant, PRE_1);
        total_retries += write_rw2_wave_with_receipt(&nodes[1], tenant, PRE_2);
    }
    let (_, after_pre_status) =
        wait_for_three_node_convergence(&nodes, "source convergence after pre-cut writes");
    let pre_cut_watermarks = snapshot_rf2_committed_watermarks(
        &nodes,
        &after_pre_status,
        "RF=2 watermarks after pre-cut exemplar writes",
    );
    let pre_cut_advanced: u64 = pre_cut_watermarks
        .iter()
        .map(|(tid, &seq)| seq.saturating_sub(baseline_watermarks[tid]))
        .sum();
    assert!(
        pre_cut_advanced > 0,
        "expected RF=2 committed watermarks to advance after pre-cut writes: before={baseline_watermarks:?} after={pre_cut_watermarks:?}"
    );

    // Verify all 3 source nodes see the exact pre-cut samples & exemplars before taking the cut.
    let pre_waves = [PRE_1, PRE_2];
    let post_waves = [POST_1, POST_2];
    for node in &nodes {
        assert_tenant_view(
            node,
            &TENANTS[0],
            &TENANTS[1],
            &pre_waves,
            &post_waves,
            "source-pre-cut",
        );
        assert_tenant_view(
            node,
            &TENANTS[1],
            &TENANTS[0],
            &pre_waves,
            &post_waves,
            "source-pre-cut",
        );
        assert_default_scope_isolated(node, "source-pre-cut");
    }
    wait_for_dual_coverage(
        &nodes[source_leader_idx],
        "RF=2 dual coverage before unique V2 cut",
    );

    // 2. Take the single V2 online backup cut, export all 3 nodes, assemble, and independently
    //    verify with `online.py verify` and `hourwing backup-inspect` on every node.
    let cut_dir = root.join("v2-cut");
    fs::create_dir(&cut_dir).unwrap();
    let cut = ExportedCut::take(&cut_dir, &nodes, CUT_ID);
    let receipt: Value = serde_json::from_slice(&fs::read(&cut.receipt).unwrap()).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["cut_id"], CUT_ID);
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["check_passed"], true);
    assert_eq!(receipt["cut_point"]["active_node_ids"], json!([1, 2, 3]));
    let receipt_nodes = receipt["nodes"].as_array().expect("receipt nodes");
    assert_eq!(
        receipt_nodes.len(),
        3,
        "expected 3 nodes in V2 receipt: {receipt}"
    );
    let receipt_node_ids: BTreeSet<u64> = receipt_nodes
        .iter()
        .map(|entry| {
            assert_eq!(
                entry["cut_point_sha256"], receipt["cut_point_sha256"],
                "node cut_point_sha256 mismatch: {entry}"
            );
            assert_eq!(
                entry["complete_sha256"].as_str().map(str::len),
                Some(64),
                "invalid complete_sha256: {entry}"
            );
            assert!(entry["files"].as_u64().unwrap_or(0) > 0, "{entry}");
            assert!(entry["bytes"].as_u64().unwrap_or(0) > 0, "{entry}");
            entry["node_id"].as_u64().expect("receipt node_id")
        })
        .collect();
    assert_eq!(receipt_node_ids, BTreeSet::from([1u64, 2, 3]));

    let bin = config.with_file_name("hourwing-test-server");
    let bundle = cut_dir.join("bundle");
    let bundle_sha256 = backup_digest(&mut cut.assemble(&config, &bin, &bundle), "sha256=");
    assert!(
        !bundle.join("data/tls").exists(),
        "V2 backup bundle must never carry source TLS private keys"
    );

    let verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(verified_sha256, bundle_sha256);

    for node in &nodes {
        let mut inspect = Command::new(&bin);
        inspect
            .args(["backup-inspect", "--node-dir"])
            .arg(bundle.join(format!("data/node-{}", node.id)));
        let report: Value = serde_json::from_str(&checked_output(&mut inspect)).unwrap();
        assert_eq!(report["format"], "hourwing-backup-inspect-v2");
        assert_eq!(report["node_id"], node.id);
        assert_eq!(report["cut_point"], receipt["cut_point"]);
        assert_eq!(report["cut_point_sha256"], receipt["cut_point_sha256"]);
    }

    checked_output(&mut cut.cleanup(&bin, &bundle, &bundle_sha256));
    for node in &nodes {
        let snap_dir = node.dir.join("disk/backups-v2").join(CUT_ID);
        assert!(
            !snap_dir.exists(),
            "temporary V2 snapshot {} must be cleaned up on node {}",
            snap_dir.display(),
            node.id
        );
    }

    // 3. Write post-cut batch (POST_1 + POST_2) to the EXACT SAME series on the live source
    //    cluster, verify strict RW2 receipts, ingress `/metrics` exemplar counters, and source
    //    readback showing BOTH pre-cut and post-cut batches side-by-side.
    for tenant in &TENANTS {
        total_retries += write_rw2_wave_with_receipt(&nodes[1], tenant, POST_1);
        total_retries += write_rw2_wave_with_receipt(&nodes[2], tenant, POST_2);
    }
    let (_, after_post_status) =
        wait_for_three_node_convergence(&nodes, "source convergence after post-cut writes");
    let post_cut_watermarks = snapshot_rf2_committed_watermarks(
        &nodes,
        &after_post_status,
        "RF=2 watermarks after post-cut exemplar writes",
    );
    let post_cut_advanced: u64 = post_cut_watermarks
        .iter()
        .map(|(tid, &seq)| seq.saturating_sub(pre_cut_watermarks[tid]))
        .sum();
    assert!(
        post_cut_advanced > 0,
        "expected RF=2 committed watermarks to advance after post-cut writes: before={pre_cut_watermarks:?} after={post_cut_watermarks:?}"
    );

    let expected_source_exemplars = (TENANTS.len() * SERIES_SLOTS.len() * 4) as u64;
    let mut accepted_sum = 0u64;
    for node in &nodes {
        let (accepted, dropped_invalid, dropped_limited, dropped_rejected) =
            exemplar_ingress_metrics(node);
        accepted_sum += accepted;
        assert_eq!(
            dropped_invalid, 0,
            "node {} reported dropped invalid exemplars",
            node.id
        );
        assert_eq!(
            dropped_limited, 0,
            "node {} reported dropped request-limited exemplars",
            node.id
        );
        if total_retries == 0 {
            assert_eq!(
                dropped_rejected, 0,
                "node {} reported dropped rejected-tablet exemplars without retries",
                node.id
            );
        }
    }
    if total_retries == 0 {
        assert_eq!(
            accepted_sum, expected_source_exemplars,
            "source cluster accepted exemplar counter must match acknowledged RW2 total"
        );
    } else {
        assert!(
            accepted_sum >= expected_source_exemplars,
            "source cluster accepted exemplar counter {accepted_sum} below expected {expected_source_exemplars}"
        );
    }

    let both_waves = [PRE_1, PRE_2, POST_1, POST_2];
    for node in &nodes {
        assert_tenant_view(
            node,
            &TENANTS[0],
            &TENANTS[1],
            &both_waves,
            &[],
            "source-post-cut",
        );
        assert_tenant_view(
            node,
            &TENANTS[1],
            &TENANTS[0],
            &both_waves,
            &[],
            "source-post-cut",
        );
        assert_default_scope_isolated(node, "source-post-cut");
    }

    // Re-verify the published bundle with the independent trusted digest before stopping source.
    let re_verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(re_verified_sha256, bundle_sha256);

    // 4. Stop ONLY this test's temporary source cluster, wipe original source disks to guarantee
    //    zero shared disk state, issue a fresh independent CA, restore with B2 isolation, and
    //    boot the restored 3-process cluster.
    stop_source(&mut nodes);
    for node in &nodes {
        fs::remove_dir_all(node.dir.join("disk")).unwrap();
    }

    let fresh_ca = root.join("fresh-ca");
    issue_fresh_ca(&fresh_ca, 3);
    let restored_dir = root.join("restored");
    let restore_sha256 = backup_digest(
        online_command("restore")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--out"])
            .arg(&restored_dir)
            .args(["--isolation", "source-stopped", "--new-tls-dir"])
            .arg(&fresh_ca)
            .args(["--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(restore_sha256, bundle_sha256);
    assert_isolated_tls(&source_tls, &restored_dir);

    let restored_nodes = start_restored(&nodes, &bin, &restored_dir, &fresh_ca, &[]);
    wait_for_ready_ingresses(&restored_nodes);
    let (restored_leader, restored_status) =
        wait_for_three_node_convergence(&restored_nodes, "restored 3-node fresh-CA convergence");
    let _ = snapshot_rf2_committed_watermarks(
        &restored_nodes,
        &restored_status,
        "restored cluster RF=2 watermark consistency",
    );
    for tenant in &TENANTS {
        wait_for_query_readiness(&restored_nodes[0], tenant.route, METRIC, &[]);
    }
    wait_for_query_readiness(&restored_nodes[0], "", METRIC, &[]);

    // Confirm every restored node rejects the old source CA, serves under the fresh CA, and
    // preserves both registered tenant RouteKey -> ScopeId mappings from the V2 cut point.
    for node in &restored_nodes {
        assert!(
            node.status_as(&source_tls).is_err(),
            "restored node {} must reject source CA peer mTLS",
            node.id
        );
        let status = node.status().unwrap_or_else(|err| {
            panic!(
                "restored node {} must accept fresh CA peer mTLS: {err}",
                node.id
            )
        });
        for tenant in &TENANTS {
            assert_eq!(
                status["raft"]["routes"][tenant.route_key], source_routes[tenant.route_key],
                "restored node {} lost RouteKey {:?} scope mapping",
                node.id, tenant.route_key
            );
        }
    }

    // 5. Verify restored cluster across ALL 3 nodes: ONLY pre-cut samples and exemplars exist
    //    (exact labels, sub-second milliseconds, exact values, original trace/span IDs, zero
    //    post-cut leakage, and strict cross-tenant isolation).
    for node in &restored_nodes {
        assert_tenant_view(
            node,
            &TENANTS[0],
            &TENANTS[1],
            &pre_waves,
            &post_waves,
            "restored-pre-cut-only",
        );
        assert_tenant_view(
            node,
            &TENANTS[1],
            &TENANTS[0],
            &pre_waves,
            &post_waves,
            "restored-pre-cut-only",
        );
        assert_default_scope_isolated(node, "restored-pre-cut-only");

        // Also assert the entire post-cut time span [min(POST_1), max(POST_2)] is empty per tenant.
        for tenant in &TENANTS {
            let post_start = tenant.timestamp_ms(POST_1, 0);
            let post_end = tenant.timestamp_ms(POST_2, SERIES_SLOTS.len() - 1);
            let label = format!(
                "restored post-cut range empty tenant={} node {}",
                tenant.tag, node.id
            );
            let reply =
                query_exemplars_ms(node, tenant.route, METRIC, post_start, post_end, &label);
            assert!(
                parse_exemplar_reply(&reply, &label).is_empty(),
                "{label}: post-cut exemplars leaked into restored cluster: {reply}"
            );
        }
    }

    // 6. Confirm the restored fresh-CA cluster accepts new RW2 exemplar writes cleanly and
    //    serves `[PRE_1, PRE_2, RESTORED_1]` while post-cut source records remain absent.
    for tenant in &TENANTS {
        let _ = write_rw2_wave_with_receipt(&restored_nodes[2], tenant, RESTORED_1);
    }
    let after_restore_waves = [PRE_1, PRE_2, RESTORED_1];
    assert_tenant_view(
        &restored_nodes[0],
        &TENANTS[0],
        &TENANTS[1],
        &after_restore_waves,
        &post_waves,
        "restored-after-new-write",
    );
    assert_tenant_view(
        &restored_nodes[1],
        &TENANTS[1],
        &TENANTS[0],
        &after_restore_waves,
        &post_waves,
        "restored-after-new-write",
    );
    assert_default_scope_isolated(&restored_nodes[2], "restored-after-new-write");

    eprintln!(
        "local 3-process loopback V2 backup exemplar restore verified (not multi-host): cut_id={CUT_ID} receipt_sha256={} bundle_sha256={bundle_sha256} restored_leader={restored_leader}",
        cut.receipt_sha256
    );
}
