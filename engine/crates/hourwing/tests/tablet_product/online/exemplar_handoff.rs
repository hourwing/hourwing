// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 195): extend online expansion sample verification to persisted
//! exemplars across a 3->4 loopback handoff, same-series post-handoff append, and same-disk
//! restart (`HOURWING-PLAN.md` §2.1 M1-G8).
//!
//! Scope & boundaries:
//! - Single-host multi-process functional regression on real loopback sockets (3 -> 4 storage
//!   processes plus stateless gateway). Does NOT substitute for six-host M1-G8 acceptance,
//!   cross-host zero-refusal, or balance target claims.
//! - Uses Prometheus Remote Write 2.0 (`io.prometheus.write.v2.Request`) with strict HTTP 204
//!   and `X-Prometheus-Remote-Write-*-Written` receipts, strictly distinguishing ordinary float
//!   samples from persisted exemplars.
//! - Synthetic trace/span identifiers only; no real credentials; no M4 native storage.

use super::*;

const METRIC: &str = "online_exemplar_handoff_seconds";
const RW2_CONTENT_TYPE: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";
const SERVICE: &str = "synthetic-checkout";

type SeriesLabels = BTreeMap<String, String>;

#[derive(Clone, Debug)]
struct RoutedSeries {
    tablet: u64,
    ord: usize,
    labels: SeriesLabels,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TabletPlacement {
    epoch: u64,
    primary: u64,
    secondary: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ExpectedExemplar {
    timestamp_ms: i64,
    value_bits: u64,
    value_wire: String,
    labels: BTreeMap<String, String>,
}

struct BatchEntry<'a> {
    series: &'a RoutedSeries,
    samples: Vec<(i64, f64)>,
    exemplars: Vec<ExpectedExemplar>,
}

#[derive(Default)]
struct Ledgers {
    samples: BTreeMap<SeriesLabels, BTreeMap<i64, u64>>,
    exemplars: BTreeMap<SeriesLabels, Vec<ExpectedExemplar>>,
}

impl Ledgers {
    fn record_acknowledged(&mut self, batch: &[BatchEntry<'_>]) {
        for entry in batch {
            let sample_series = self.samples.entry(entry.series.labels.clone()).or_default();
            for &(ts_ms, value) in &entry.samples {
                assert!(
                    sample_series.insert(ts_ms, value.to_bits()).is_none(),
                    "duplicate sample timestamp {ts_ms} in ledger for {:?}",
                    entry.series.labels
                );
            }
            let exemplar_series = self
                .exemplars
                .entry(entry.series.labels.clone())
                .or_default();
            for exemplar in &entry.exemplars {
                assert!(
                    exemplar_series
                        .last()
                        .is_none_or(|prev| prev.timestamp_ms < exemplar.timestamp_ms),
                    "expected strictly increasing exemplar timestamps for {:?}",
                    entry.series.labels
                );
                exemplar_series.push(exemplar.clone());
            }
        }
    }
}

struct Rw2Reply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn put_len_delim(out: &mut Vec<u8>, field: u64, payload: &[u8]) {
    put_varint(out, (field << 3) | 2);
    put_varint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

fn make_exemplar(
    timestamp_ms: i64,
    value: f64,
    phase: &str,
    tag_prefix: &str,
    ord: usize,
) -> ExpectedExemplar {
    assert_ne!(
        timestamp_ms % 1000,
        0,
        "exemplar timestamp {timestamp_ms} must carry non-zero milliseconds"
    );
    let trace_id = format!("{tag_prefix}000000000000000000000000{ord:04x}");
    let span_id = format!("{tag_prefix}00000000{ord:04x}");
    assert_eq!(trace_id.len(), 32);
    assert_eq!(span_id.len(), 16);
    let labels = BTreeMap::from([
        ("phase".to_owned(), phase.to_owned()),
        ("span_id".to_owned(), span_id),
        ("trace_id".to_owned(), trace_id),
    ]);
    let runes: usize = labels
        .iter()
        .map(|(k, v)| k.chars().count() + v.chars().count())
        .sum();
    assert!(
        runes <= 128,
        "exemplar labels exceed Prometheus 128-rune limit: {runes}"
    );
    ExpectedExemplar {
        timestamp_ms,
        value_bits: value.to_bits(),
        value_wire: format!("{value}"),
        labels,
    }
}

fn encode_rw2_batch(entries: &[BatchEntry<'_>]) -> (Vec<u8>, usize, usize) {
    let mut symbols: Vec<String> = vec![String::new()];
    let mut symbol_ids: BTreeMap<String, u32> = BTreeMap::from([(String::new(), 0)]);
    let mut intern = |text: &str| -> u32 {
        if let Some(&id) = symbol_ids.get(text) {
            return id;
        }
        let id = u32::try_from(symbols.len()).expect("RW2 symbol index fits u32");
        let owned = text.to_owned();
        symbols.push(owned.clone());
        symbol_ids.insert(owned, id);
        id
    };

    let mut expected_samples = 0usize;
    let mut expected_exemplars = 0usize;
    let mut series_payloads = Vec::with_capacity(entries.len());

    for entry in entries {
        let mut label_refs = Vec::new();
        for (name, value) in &entry.series.labels {
            put_varint(&mut label_refs, u64::from(intern(name)));
            put_varint(&mut label_refs, u64::from(intern(value)));
        }

        let mut ts_buf = Vec::new();
        put_len_delim(&mut ts_buf, 1, &label_refs);

        for &(ts_ms, value) in &entry.samples {
            let mut sample_buf = Vec::with_capacity(20);
            sample_buf.push(0x09);
            sample_buf.extend_from_slice(&value.to_le_bytes());
            sample_buf.push(0x10);
            put_varint(&mut sample_buf, ts_ms as u64);
            put_len_delim(&mut ts_buf, 2, &sample_buf);
            expected_samples += 1;
        }

        for exemplar in &entry.exemplars {
            let mut ex_refs = Vec::new();
            for (name, value) in &exemplar.labels {
                put_varint(&mut ex_refs, u64::from(intern(name)));
                put_varint(&mut ex_refs, u64::from(intern(value)));
            }
            let mut ex_buf = Vec::new();
            put_len_delim(&mut ex_buf, 1, &ex_refs);
            ex_buf.push(0x11);
            ex_buf.extend_from_slice(&exemplar.value_bits.to_le_bytes());
            ex_buf.push(0x18);
            put_varint(&mut ex_buf, exemplar.timestamp_ms as u64);
            put_len_delim(&mut ts_buf, 4, &ex_buf);
            expected_exemplars += 1;
        }

        series_payloads.push(ts_buf);
    }

    let mut raw = Vec::new();
    for symbol in &symbols {
        put_len_delim(&mut raw, 4, symbol.as_bytes());
    }
    for payload in &series_payloads {
        put_len_delim(&mut raw, 5, payload);
    }

    // Reuse the crate's RW2 decoder to verify the encoded wire payload before sending.
    {
        let mut decoded_samples = 0usize;
        let mut decoded_histograms = 0usize;
        let mut decoded_exemplars = 0usize;
        let mut scratch = hourwing_remote::SeriesBuf::default();
        hourwing_remote::v2::visit_series_and_metadata(
            &raw,
            &mut scratch,
            |series| {
                decoded_samples += series.samples.len();
                decoded_histograms += series.histograms.len();
                decoded_exemplars += series.exemplars.len();
                Ok(())
            },
            None,
        )
        .expect("encoded RW2 payload must decode cleanly");
        assert_eq!(decoded_samples, expected_samples);
        assert_eq!(decoded_histograms, 0);
        assert_eq!(decoded_exemplars, expected_exemplars);
    }

    (snappy_compress(&raw), expected_samples, expected_exemplars)
}

fn post_rw2(node: &Node, path: &str, body: &[u8]) -> std::io::Result<Rw2Reply> {
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: {RW2_CONTENT_TYPE}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;

    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    let sep = loop {
        if let Some(pos) = out.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("incomplete HTTP headers ({} bytes)", out.len()),
                ));
            }
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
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
                format!("malformed status line: {head:?}"),
            )
        })?;

    let mut headers = BTreeMap::new();
    let mut content_length = None;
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
        return Ok(Rw2Reply {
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
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        return Ok(Rw2Reply {
            status,
            headers,
            body: out[body_start..target_len].to_vec(),
        });
    }

    loop {
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Ok(Rw2Reply {
                    status,
                    headers,
                    body: out[body_start..].to_vec(),
                });
            }
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
}

fn require_written_header(reply: &Rw2Reply, name: &str, label: &str) -> usize {
    reply
        .headers
        .get(name)
        .unwrap_or_else(|| {
            panic!(
                "{label}: missing required RW2 header {name}: {:?}",
                reply.headers
            )
        })
        .parse::<usize>()
        .unwrap_or_else(|err| panic!("{label}: invalid {name} header: {err}"))
}

fn write_rw2_and_record(
    ingress: &Node,
    batch: &[BatchEntry<'_>],
    ledgers: &mut Ledgers,
    tag: &str,
) {
    let (compressed, expected_samples, expected_exemplars) = encode_rw2_batch(batch);
    let path = format!("{ROUTE}/api/v1/write");
    let label = format!("{tag} via node {}", ingress.id);
    let reply = eventually(&label, || match post_rw2(ingress, &path, &compressed) {
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Ok(reply) if reply.status == 503 => None,
        Ok(reply) => Some(reply),
        Err(err) => panic!("{label}: transport error: {err}"),
    });
    assert_eq!(
        reply.status,
        204,
        "{label}: expected exact HTTP 204, got {}: {}",
        reply.status,
        String::from_utf8_lossy(&reply.body)
    );
    assert!(
        reply.body.is_empty(),
        "{label}: expected empty 204 body, got {} bytes",
        reply.body.len()
    );
    assert_eq!(
        require_written_header(&reply, "x-prometheus-remote-write-samples-written", &label),
        expected_samples,
        "{label}: partial or mismatched float sample receipt"
    );
    assert_eq!(
        require_written_header(
            &reply,
            "x-prometheus-remote-write-histograms-written",
            &label
        ),
        0,
        "{label}: unexpected histogram receipt"
    );
    assert_eq!(
        require_written_header(
            &reply,
            "x-prometheus-remote-write-exemplars-written",
            &label
        ),
        expected_exemplars,
        "{label}: partial or mismatched exemplar receipt"
    );
    ledgers.record_acknowledged(batch);
}

fn select_routed_series(scope: ScopeId, state: &Value) -> Vec<RoutedSeries> {
    let subset = select_shared_macro_subset(scope, 32, 32).unwrap();
    let tablets = state["catalog"]["tablets"].as_array().unwrap();
    assert_eq!(tablets.len(), usize::from(TABLETS));
    let mut by_tablet: BTreeMap<u64, SeriesLabels> = BTreeMap::new();
    for idx in 0..10_000usize {
        if by_tablet.len() == usize::from(TABLETS) {
            break;
        }
        let id = format!("s{idx:04}");
        let canonical = [
            CanonicalLabel::new("__name__", METRIC).unwrap(),
            CanonicalLabel::new("id", &id).unwrap(),
            CanonicalLabel::new("service", SERVICE).unwrap(),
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
        by_tablet.entry(tid).or_insert_with(|| {
            BTreeMap::from([
                ("__name__".to_owned(), METRIC.to_owned()),
                ("id".to_owned(), id),
                ("service".to_owned(), SERVICE.to_owned()),
            ])
        });
    }
    assert_eq!(
        by_tablet.len(),
        usize::from(TABLETS),
        "failed to map one series to every tablet in 1..={TABLETS}"
    );
    by_tablet
        .into_iter()
        .enumerate()
        .map(|(ord, (tablet, labels))| RoutedSeries {
            tablet,
            ord,
            labels,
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
                "tablet {tid} replicas share node {primary}"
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

fn wait_for_catalog_synced(nodes: &[Node], min_version: u64, expected_storage_nodes: usize) {
    let label = format!(
        "all {expected_storage_nodes} storage nodes synced to catalog_version >= {min_version}"
    );
    eventually(&label, || {
        nodes
            .iter()
            .all(|node| {
                node.status().ok().is_some_and(|status| {
                    status["raft"]["catalog_version"]
                        .as_u64()
                        .is_some_and(|version| version >= min_version)
                        && status["raft"]["storage_nodes"]
                            .as_array()
                            .is_some_and(|members| members.len() == expected_storage_nodes)
                })
            })
            .then_some(())
    });
}

/// Reuses `acknowledged_pairs` and additionally asserts that each target tablet's primary and
/// secondary replicas live on two distinct storage nodes matching the persisted catalog placement
/// and epoch, with matching `committed == durable` progress.
fn verify_dual_replica_watermarks(
    nodes: &[Node],
    state: &Value,
    tablets: &BTreeSet<u64>,
) -> BTreeMap<u64, (u64, u64)> {
    let all_pairs = acknowledged_pairs(nodes);
    let mut replicas: BTreeMap<(u64, String), (u64, u64, u64, u64)> = BTreeMap::new();
    for node in nodes {
        let status = node.status().unwrap();
        for tablet in status["storage"]["tablets"].as_array().unwrap() {
            let role = tablet["role"].as_str().unwrap().to_ascii_lowercase();
            if !matches!(role.as_str(), "primary" | "secondary") {
                continue;
            }
            let tid = tablet["tablet"].as_u64().unwrap();
            let epoch = tablet["epoch"].as_u64().unwrap();
            let committed = tablet["committed"].as_u64().unwrap();
            let durable = tablet["durable"].as_u64().unwrap();
            assert!(
                replicas
                    .insert((tid, role), (node.id, epoch, committed, durable))
                    .is_none(),
                "duplicate replica entry for tablet {tid} on node {}",
                node.id
            );
        }
    }
    for &tid in tablets {
        let cat = placement(state, tid);
        let cat_epoch = cat["epoch"].as_u64().unwrap();
        let cat_primary = cat["primary"].as_u64().unwrap();
        let cat_secondary = cat["secondary"].as_u64().unwrap();
        let &(p_node, p_epoch, p_committed, p_durable) = replicas
            .get(&(tid, "primary".to_owned()))
            .unwrap_or_else(|| panic!("missing primary replica for tablet {tid}"));
        let &(s_node, s_epoch, s_committed, s_durable) = replicas
            .get(&(tid, "secondary".to_owned()))
            .unwrap_or_else(|| panic!("missing secondary replica for tablet {tid}"));
        assert_ne!(
            p_node, s_node,
            "tablet {tid} primary and secondary collapsed onto node {p_node}"
        );
        assert_eq!((p_node, s_node), (cat_primary, cat_secondary));
        assert_eq!((p_epoch, s_epoch), (cat_epoch, cat_epoch));
        assert_eq!(p_durable, p_committed);
        assert_eq!(s_durable, s_committed);
        assert_eq!(p_committed, s_committed);
        assert_eq!(all_pairs[&tid], (cat_epoch, p_committed));
    }
    all_pairs
}

fn json_string_map(value: &Value, context: &str) -> BTreeMap<String, String> {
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

fn parse_wire_timestamp_ms(value: &Value, context: &str) -> i64 {
    if let Some(secs) = value.as_i64() {
        return secs
            .checked_mul(1000)
            .unwrap_or_else(|| panic!("{context}: timestamp overflow: {value}"));
    }
    let secs = value
        .as_f64()
        .unwrap_or_else(|| panic!("{context}: expected numeric timestamp, got {value}"));
    assert!(
        secs.is_finite(),
        "{context}: non-finite exemplar timestamp: {value}"
    );
    (secs * 1000.0).round() as i64
}

fn get_with_retry(node: &Node, path: &str, label: &str) -> Vec<u8> {
    let (status, body) = eventually(label, || match node.http("GET", path, &[]) {
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Ok((503, _)) => None,
        Ok(reply) => Some(reply),
        Err(err) => panic!("{label}: transport error: {err}"),
    });
    assert_eq!(
        status,
        200,
        "{label}: expected HTTP 200, got {status}: {}",
        String::from_utf8_lossy(&body)
    );
    body
}

fn assert_export_exact(ingress: &Node, ledgers: &Ledgers, stage: &str) {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("match[]", METRIC)
        .finish();
    let path = format!("{ROUTE}/api/v1/export?{query}");
    let label = format!("{stage} export via node {}", ingress.id);
    let body = get_with_retry(ingress, &path, &label);
    let text = String::from_utf8(body).unwrap();
    let mut seen: BTreeSet<SeriesLabels> = BTreeSet::new();
    for line in text.lines() {
        let row: Value = serde_json::from_str(line)
            .unwrap_or_else(|err| panic!("{label}: bad JSON {line}: {err}"));
        let metric = json_string_map(&row["metric"], &label);
        assert!(
            seen.insert(metric.clone()),
            "{label}: duplicate series in export: {metric:?}"
        );
        let expected = ledgers
            .samples
            .get(&metric)
            .unwrap_or_else(|| panic!("{label}: unexpected series in export: {metric:?}"));
        let timestamps: Vec<i64> = row["timestamps"]
            .as_array()
            .unwrap_or_else(|| panic!("{label}: missing timestamps for {metric:?}"))
            .iter()
            .map(|t| {
                t.as_i64()
                    .unwrap_or_else(|| panic!("{label}: non-integer export timestamp {t}"))
            })
            .collect();
        let values: Vec<u64> = row["values"]
            .as_array()
            .unwrap_or_else(|| panic!("{label}: missing values for {metric:?}"))
            .iter()
            .map(|v| {
                let n = v
                    .as_f64()
                    .unwrap_or_else(|| panic!("{label}: non-numeric export value {v}"));
                assert!(n.is_finite(), "{label}: non-finite export value {v}");
                n.to_bits()
            })
            .collect();
        assert_eq!(
            timestamps.len(),
            values.len(),
            "{label}: timestamps/values length mismatch for {metric:?}"
        );
        assert!(
            timestamps.windows(2).all(|w| w[0] < w[1]),
            "{label}: non-increasing or duplicate export timestamps for {metric:?}: {timestamps:?}"
        );
        let actual: Vec<(i64, u64)> = timestamps.into_iter().zip(values).collect();
        let want: Vec<(i64, u64)> = expected.iter().map(|(&ts, &bits)| (ts, bits)).collect();
        assert_eq!(actual, want, "{label}: sample mismatch for {metric:?}");
    }
    assert_eq!(
        seen.len(),
        ledgers.samples.len(),
        "{label}: missing series in export ({} of {})",
        seen.len(),
        ledgers.samples.len()
    );
}

fn assert_exemplars_exact(ingress: &Node, base_secs: i64, ledgers: &Ledgers, stage: &str) {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", METRIC)
        .append_pair("start", &(base_secs - 5).to_string())
        .append_pair("end", &(base_secs + 30).to_string())
        .finish();
    let path = format!("{ROUTE}/api/v1/query_exemplars?{query}");
    let label = format!("{stage} query_exemplars via node {}", ingress.id);
    let body = get_with_retry(ingress, &path, &label);
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(reply["status"], "success", "{label}: {reply}");
    assert!(
        reply.get("warnings").is_none(),
        "{label}: unexpected query_exemplars warnings: {reply}"
    );
    let data = reply["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{label}: missing data array: {reply}"));
    let mut seen_series: BTreeSet<SeriesLabels> = BTreeSet::new();
    for entry in data {
        let series_labels = json_string_map(&entry["seriesLabels"], &label);
        assert!(
            seen_series.insert(series_labels.clone()),
            "{label}: duplicate series in query_exemplars: {series_labels:?}"
        );
        let expected = ledgers.exemplars.get(&series_labels).unwrap_or_else(|| {
            panic!("{label}: unexpected series in query_exemplars: {series_labels:?}")
        });
        let raw_exemplars = entry["exemplars"]
            .as_array()
            .unwrap_or_else(|| panic!("{label}: missing exemplars array for {series_labels:?}"));
        let mut seen_keys = BTreeSet::new();
        let mut actual = Vec::with_capacity(raw_exemplars.len());
        for ex in raw_exemplars {
            let labels = json_string_map(&ex["labels"], &label);
            let value_wire = ex["value"]
                .as_str()
                .unwrap_or_else(|| panic!("{label}: non-string exemplar value: {ex}"))
                .to_owned();
            let parsed_value: f64 = value_wire.parse().unwrap_or_else(|err| {
                panic!("{label}: invalid exemplar value {value_wire:?}: {err}")
            });
            assert!(
                parsed_value.is_finite(),
                "{label}: non-finite exemplar value {value_wire:?}"
            );
            let timestamp_ms = parse_wire_timestamp_ms(&ex["timestamp"], &label);
            assert!(
                seen_keys.insert((timestamp_ms, labels.clone())),
                "{label}: duplicate exemplar for {series_labels:?} at {timestamp_ms}: {labels:?}"
            );
            actual.push(ExpectedExemplar {
                timestamp_ms,
                value_bits: parsed_value.to_bits(),
                value_wire,
                labels,
            });
        }
        assert_eq!(
            actual, *expected,
            "{label}: exemplar mismatch for {series_labels:?}"
        );
    }
    assert_eq!(
        seen_series.len(),
        ledgers.exemplars.len(),
        "{label}: missing series in query_exemplars ({} of {})",
        seen_series.len(),
        ledgers.exemplars.len()
    );
}

fn assert_all_ingresses_exact(
    old: &Node,
    new: &Node,
    gateway: &Node,
    base_secs: i64,
    ledgers: &Ledgers,
    stage: &str,
) {
    for (name, node) in [("old", old), ("new", new), ("gateway", gateway)] {
        let label = format!("{stage} ({name})");
        assert_export_exact(node, ledgers, &label);
        assert_exemplars_exact(node, base_secs, ledgers, &label);
    }
}

// Both tests use the same deadline and read only voter 1 while waiting. Keep
// the last failed poll separate from the later, non-atomic disk snapshots.
struct JoinWait<'a> {
    case: &'static str,
    nodes: &'a [Node],
    start: Instant,
    progress: Vec<Value>,
}

fn join_progress(state: &Value) -> Value {
    let c = &state["catalog"];
    let mut primaries = Vec::new();
    let mut secondaries = Vec::new();
    let plan = &c["expansion"];
    let mut copy = Vec::new();
    let mut handoff = Vec::new();
    let mut pending = Vec::new();
    let mut donors = Vec::new();
    let mut unsettled = Vec::new();
    for t in c["tablets"].as_array().into_iter().flatten() {
        let id = &t["tablet_id"];
        let planned = |role: &str| plan[role].as_array().is_some_and(|ids| ids.contains(id));
        let as_primary = planned("primaries");
        if as_primary && t["secondary"] == 4 {
            handoff.push(id);
        } else if (as_primary || planned("secondaries")) && t["primary"] != 4 && t["secondary"] != 4
        {
            copy.push(id);
        }
        if t["primary"] == 4 {
            primaries.push(id);
        }
        if t["secondary"] == 4 {
            secondaries.push(id);
        }
        for role in ["primary", "secondary"] {
            let caught = &t[format!("{role}_caught_up")];
            let verified = &t[format!("{role}_verified_seq")];
            if t[role].is_null()
                || caught.as_bool() != Some(true)
                || verified
                    .as_u64()
                    .is_none_or(|s| s < t["committed_seq"].as_u64().unwrap_or(0))
            {
                pending.push(json!([
                    id,
                    role,
                    t[role],
                    t["epoch"],
                    caught,
                    verified,
                    t["committed_seq"]
                ]));
            }
        }
        if let Some(held) = t["retained_donors"].as_object().filter(|d| !d.is_empty()) {
            donors.push(json!([id, held.keys().collect::<Vec<_>>()]));
        }
        if t["epoch"] != t["allocated_epoch"] || !t["active_migration"].is_null() {
            unsettled.push(id);
        }
    }
    let nodes = c["storage_nodes"].as_object();
    let mut unmet = Vec::new();
    if nodes.is_none_or(|n| n.len() != 4) {
        unmet.push("storage_count");
    }
    if !c["expansion"].is_null() {
        unmet.push("expansion_active");
    }
    if primaries.is_empty() {
        unmet.push("no_node4_primary");
    }
    json!({
        "version": c["catalog_version"], "applied": state["last_applied_log"]["index"],
        "nodes": nodes, "unmet": unmet, "primary_count": primaries.len(),
        "primary": primaries, "secondary": secondaries, "need_copy": copy,
        "need_handoff": handoff, "pending": pending, "donors": donors, "unsettled": unsettled
    })
}

impl Drop for JoinWait<'_> {
    fn drop(&mut self) {
        if !thread::panicking() {
            return;
        }
        let elapsed = self.start.elapsed().as_millis();
        let snapshots: Vec<_> = self
            .nodes
            .iter()
            .map(|node| {
                let snapshot = fs::read(node.dir.join("disk/raft-state.json"))
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .map(|state| join_progress(&state));
                (node.id, self.start.elapsed().as_millis(), snapshot)
            })
            .collect();
        // The random tempdir basename matches the node log collector. Never
        // print the parent path, the manifest, or the full Raft image.
        let dir = self.nodes[0]
            .dir
            .parent()
            .and_then(Path::file_name)
            .unwrap_or_default();
        eprintln!(
            "join wait case={} dir={dir:?} elapsed_ms={elapsed} pending=[tablet,role,node,epoch,caught_up,verified,committed]",
            self.case
        );
        for event in &self.progress {
            eprintln!("voter 1 progress {event}");
        }
        for (node, ms, snapshot) in snapshots {
            eprintln!(
                "after wait ms={ms} node={node} {}",
                snapshot.unwrap_or(Value::Null)
            );
        }
    }
}

pub(super) fn wait_for_join(nodes: &[Node], case: &'static str) {
    let mut wait = JoinWait {
        case,
        nodes,
        start: Instant::now(),
        progress: Vec::new(),
    };
    let mut last = None;
    eventually("3->4 expansion completed with node 4 primaries", || {
        let state = raft_disk_state(&nodes[0]);
        let catalog = &state["catalog"];
        let key = (
            catalog["catalog_version"].as_u64(),
            state["last_applied_log"]["index"].as_u64(),
        );
        if last != Some(key) {
            last = Some(key);
            let mut event = join_progress(&state);
            event["ms"] = json!(wait.start.elapsed().as_millis());
            wait.progress.push(event);
        }
        let ready_nodes = catalog["storage_nodes"].as_object()?.len() == 4;
        let finished = catalog["expansion"].is_null();
        let took_primary = catalog["tablets"]
            .as_array()?
            .iter()
            .any(|tablet| tablet["primary"] == 4);
        (ready_nodes && finished && took_primary).then_some(())
    });
}

#[test]
fn online_expansion_3_to_4_preserves_and_appends_exemplars_across_handoff_and_restart() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, tls, config) = start_storage_cluster(
        root.path(),
        json!({"cluster": "online-exemplar", "route_key_shared_k": {"large": 32}}),
        3,
        TABLETS,
    );
    wait_for_ready_ingresses(&nodes);
    let gateway = scale::gateway(root.path(), &config, &tls);
    wait_for_ready_ingresses(std::slice::from_ref(&gateway));

    let (reg_status, reg_body) =
        after_takeover("register /r/large", || push(&nodes[0], ROUTE, &[]));
    assert_eq!(
        reg_status,
        204,
        "register {ROUTE}: {}",
        String::from_utf8_lossy(&reg_body)
    );
    let (scope, initial_raft) = eventually("scope allocation for /r/large", || {
        let state = raft_disk_state(&nodes[0]);
        let sid = state["catalog"]["route_key_to_scope"]["large"].as_u64()?;
        let version = state["catalog"]["catalog_version"].as_u64()?;
        let synced = nodes.iter().all(|node| {
            node.status()
                .ok()
                .and_then(|status| status["raft"]["catalog_version"].as_u64())
                .is_some_and(|v| v >= version)
        });
        synced.then_some((ScopeId(u32::try_from(sid).unwrap()), state))
    });
    wait_for_query_readiness(&nodes[0], ROUTE, METRIC, &[]);
    wait_for_query_readiness(&gateway, ROUTE, METRIC, &[]);

    let routed = select_routed_series(scope, &initial_raft);
    let pre_placements = catalog_placements(&initial_raft);
    assert!(
        pre_placements
            .values()
            .all(|p| (1..=3).contains(&p.primary) && (1..=3).contains(&p.secondary)),
        "expected initial 3-node placements: {pre_placements:?}"
    );

    let base_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 600;
    let base_ms = base_secs * 1000;
    let mut ledgers = Ledgers::default();

    // Wave 1 (pre-join): write 2 float samples and 1 persisted exemplar per series via old
    // ingress so sample receipts (32) and exemplar receipts (16) are strictly distinguished,
    // with distinct sub-second milliseconds and disjoint values.
    let pre_batch: Vec<BatchEntry<'_>> = routed
        .iter()
        .map(|series| {
            let offset = (series.ord as i64) * 10;
            let sample_a_ms = base_ms + 1_000 + offset + 111;
            let exemplar_ms = base_ms + 1_000 + offset + 237;
            let sample_b_ms = base_ms + 1_000 + offset + 444;
            let sample_a_val = 100.25 + (series.ord as f64);
            let sample_b_val = 150.75 + (series.ord as f64);
            let exemplar_val = 0.125 + (series.ord as f64) * 0.25;
            BatchEntry {
                series,
                samples: vec![(sample_a_ms, sample_a_val), (sample_b_ms, sample_b_val)],
                exemplars: vec![make_exemplar(
                    exemplar_ms,
                    exemplar_val,
                    "pre",
                    "aa01",
                    series.ord,
                )],
            }
        })
        .collect();
    write_rw2_and_record(&nodes[0], &pre_batch, &mut ledgers, "pre-join RW2 wave");

    let all_tablets: BTreeSet<u64> = (1..=u64::from(TABLETS)).collect();
    let pre_pairs = verify_dual_replica_watermarks(&nodes, &initial_raft, &all_tablets);
    for &tid in &all_tablets {
        assert!(
            pre_pairs[&tid].1 >= 1,
            "tablet {tid} committed watermark did not advance on pre-join write"
        );
    }
    assert_export_exact(&nodes[0], &ledgers, "pre-join (old)");
    assert_exemplars_exact(&nodes[0], base_secs, &ledgers, "pre-join (old)");
    assert_export_exact(&gateway, &ledgers, "pre-join (gateway)");
    assert_exemplars_exact(&gateway, base_secs, &ledgers, "pre-join (gateway)");

    // Online 3->4 expansion: join node 4 without restarting the founding three storage nodes.
    let original_pids: Vec<u32> = nodes
        .iter()
        .map(|node| node.child.as_ref().unwrap().id())
        .collect();
    nodes.push(join(root.path(), &tls, &config, 4));
    wait_for_join(&nodes, module_path!());
    wait_for_ready_ingresses(&nodes);
    let settled = wait_for_dual_coverage(&nodes[0], "both copies verified after 3->4 expansion");
    let settled_version = settled["catalog"]["catalog_version"].as_u64().unwrap();
    wait_for_catalog_synced(&nodes, settled_version, 4);
    assert_eq!(
        original_pids,
        nodes[..3]
            .iter()
            .map(|node| node.child.as_ref().unwrap().id())
            .collect::<Vec<_>>(),
        "founding storage nodes must not restart during online 3->4 expansion"
    );

    // Prove actual handoff onto node 4 by placement and strictly advanced epoch, and ensure at
    // least one previously acknowledged series migrated onto a node-4 primary tablet.
    let post_placements = catalog_placements(&settled);
    let handed_off_tablets: BTreeSet<u64> = all_tablets
        .iter()
        .copied()
        .filter(|&tid| pre_placements[&tid].primary != 4 && post_placements[&tid].primary == 4)
        .collect();
    assert!(
        !handed_off_tablets.is_empty(),
        "no tablet primary handed off to node 4: {post_placements:?}"
    );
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
    }
    let migrated_series: Vec<&RoutedSeries> = routed
        .iter()
        .filter(|series| handed_off_tablets.contains(&series.tablet))
        .collect();
    assert!(
        !migrated_series.is_empty(),
        "no previously acknowledged series migrated to node 4"
    );

    let post_handoff_pairs = verify_dual_replica_watermarks(&nodes, &settled, &handed_off_tablets);
    for &tid in &handed_off_tablets {
        assert!(
            post_handoff_pairs[&tid].0 > pre_pairs[&tid].0
                && post_handoff_pairs[&tid].1 >= pre_pairs[&tid].1,
            "handed-off tablet {tid} watermark regressed: before={:?}, after={:?}",
            pre_pairs[&tid],
            post_handoff_pairs[&tid]
        );
    }
    let node4_active = nodes[3].status().unwrap()["storage"]["active_series"]
        .as_u64()
        .unwrap();
    assert_eq!(
        node4_active,
        migrated_series.len() as u64,
        "node 4 active_series={node4_active} did not match migrated series count {}",
        migrated_series.len()
    );

    // Verify all pre-join samples and exemplars survive handoff on old, new, and gateway entries.
    assert_all_ingresses_exact(
        &nodes[0],
        &nodes[3],
        &gateway,
        base_secs,
        &ledgers,
        "post-handoff pre-append",
    );

    // Wave 2 (new epoch): append to the exact same series via new ingress (node 4) with distinct
    // same-second sub-second milliseconds, values, and synthetic trace/span IDs.
    let post_batch: Vec<BatchEntry<'_>> = routed
        .iter()
        .map(|series| {
            let offset = (series.ord as i64) * 10;
            let sample_ms = base_ms + 1_000 + offset + 689;
            let exemplar_ms = base_ms + 1_000 + offset + 813;
            let sample_val = 200.5 + (series.ord as f64);
            let exemplar_val = 10.375 + (series.ord as f64) * 0.25;
            BatchEntry {
                series,
                samples: vec![(sample_ms, sample_val)],
                exemplars: vec![make_exemplar(
                    exemplar_ms,
                    exemplar_val,
                    "post",
                    "bb02",
                    series.ord,
                )],
            }
        })
        .collect();
    write_rw2_and_record(
        &nodes[3],
        &post_batch,
        &mut ledgers,
        "post-handoff RW2 append",
    );

    let post_append_raft = raft_disk_state(&nodes[0]);
    let post_append_pairs =
        verify_dual_replica_watermarks(&nodes, &post_append_raft, &handed_off_tablets);
    for &tid in &handed_off_tablets {
        assert!(
            post_append_pairs[&tid].0 >= post_handoff_pairs[&tid].0
                && post_append_pairs[&tid].1 > post_handoff_pairs[&tid].1,
            "handed-off tablet {tid} committed/durable did not advance after post-handoff append: before={:?}, after={:?}",
            post_handoff_pairs[&tid],
            post_append_pairs[&tid]
        );
    }
    assert_all_ingresses_exact(
        &nodes[0],
        &nodes[3],
        &gateway,
        base_secs,
        &ledgers,
        "post-handoff post-append",
    );

    // Same-disk restart of all four storage processes: verify watermarks, handoff ownership, and
    // point-by-point export + query_exemplars parity on old, new, and gateway entrypoints.
    let confirmed = acknowledged_pairs(&nodes);
    for node in &mut nodes {
        node.kill();
    }
    for node in &mut nodes {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes);
    let restarted_raft =
        wait_for_dual_coverage(&nodes[0], "four-node cluster recovered on same disks");
    let restarted_version = restarted_raft["catalog"]["catalog_version"]
        .as_u64()
        .unwrap();
    wait_for_catalog_synced(&nodes, restarted_version, 4);

    assert_eq!(
        catalog_placements(&restarted_raft),
        post_placements,
        "same-disk restart changed tablet placements"
    );
    let after_restart_pairs =
        verify_dual_replica_watermarks(&nodes, &restarted_raft, &handed_off_tablets);
    assert_eq!(
        after_restart_pairs, confirmed,
        "same-disk restart changed confirmed tablet watermarks"
    );
    assert_all_ingresses_exact(
        &nodes[0],
        &nodes[3],
        &gateway,
        base_secs,
        &ledgers,
        "after same-disk restart",
    );
}
