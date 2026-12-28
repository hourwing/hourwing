// SPDX-License-Identifier: Apache-2.0
//! v1.0 online backup V2 restore check for RW2 sample `start_timestamp` alongside observation
//! timestamps (item 212; `HOURWING-PLAN.md` §2.1).
//!
//! Piggybacks on `exemplar_restore`'s single 3-process RF=2 cluster, single V2 cut, fresh-CA
//! isolated restore, two isolated tenants, and stable `PRE_1`/`PRE_2`/`POST_1`/`POST_2`/
//! `RESTORED_1` waves without altering any original backup steps or assertions:
//! - Slot 0 (`submit` / `s0`): distinct non-zero sub-second `start_timestamp` on every wave and
//!   tenant, including different starts across the same-second cut boundary (`PRE_2` vs `POST_1`)
//!   and post-restore write (`RESTORED_1`).
//! - Slot 1 (`capture` / `s1`): permanent unset (`0`) start-timestamp control series (RW2 `Sample`
//!   field 3 omitted on the wire).
//! - Slot 2 (`refund` / `s2`): set/unset transitions across the cut and restore (`PRE_1` set ->
//!   `PRE_2` unset `0` -> `POST_1` same-second set -> `POST_2` unset `0`; `RESTORED_1` set).
//! - Cross-checks exact-selector `start_timestamp(...)` and `timestamp(...)` against raw
//!   `/api/v1/export` (verified by the caller), distinguishing query evaluation time (`value[0]`)
//!   from nearest visible observation time (`value[1]`), verifying `X-Prometheus-Use-Start-Timestamps`
//!   omitted/`true`/`false`/invalid-400 behavior, zero warnings, and cross-tenant / default-scope
//!   isolation.

use super::*;
use hourwing_remote::{v2::visit_series_and_metadata, SeriesBuf};

const START_TS_HEADER: &str = "X-Prometheus-Use-Start-Timestamps";

/// Strictly smaller than the 500 ms `PRE_2 -> POST_1` gap so `PRE_2 + SHIFTED_EVAL_OFFSET_MS`
/// stays inside the same integer second and strictly before `POST_1` on both source and restored
/// clusters while keeping query evaluation time distinct from the sample's observation timestamp.
const SHIFTED_EVAL_OFFSET_MS: i64 = 125;

pub(super) fn sample_start_timestamp_ms(
    tenant: &TenantSpec,
    wave: WaveSpec,
    slot_idx: usize,
) -> i64 {
    let start_ms = match slot_idx {
        // Distinct non-zero sub-second start timestamps per (tenant, wave), including distinct
        // starts on both sides of the same-second cut boundary (PRE_2 vs POST_1) and RESTORED_1.
        0 => match wave.index {
            1 => TIME_MS - 30_000 + tenant.ms_offset,
            2 => TIME_MS - 12_000 + tenant.ms_offset,
            3 => TIME_MS + 2_000 + tenant.ms_offset + 50,
            4 => TIME_MS + 4_000 + tenant.ms_offset + 50,
            5 => TIME_MS + 7_000 + tenant.ms_offset + 50,
            other => panic!("unexpected wave index {other}"),
        },
        // Permanent unset-start (0) control series across all waves; RW2 field 3 is omitted.
        1 => 0,
        // Mixed set/unset transitions across the V2 cut and fresh-CA restore:
        // PRE_1 (set) -> PRE_2 (unset 0) -> POST_1 (same-second set) -> POST_2 (unset 0),
        // and RESTORED_1 (set after pre-cut unset PRE_2).
        2 => match wave.index {
            1 => TIME_MS - 25_000 + tenant.ms_offset + 50,
            2 => 0,
            3 => TIME_MS + 2_200 + tenant.ms_offset + 50,
            4 => 0,
            5 => TIME_MS + 8_000 + tenant.ms_offset + 50,
            other => panic!("unexpected wave index {other}"),
        },
        other => panic!("unexpected series slot index {other}"),
    };
    if start_ms != 0 {
        let sample_ts = tenant.timestamp_ms(wave, slot_idx);
        assert!(
            start_ms > 0 && start_ms < sample_ts,
            "start_timestamp {start_ms} must lie in (0, sample_ts={sample_ts}) for tenant={} wave={} slot={slot_idx}",
            tenant.tag,
            wave.wave_label
        );
        assert_ne!(
            start_ms % 1000,
            0,
            "non-zero start_timestamp {start_ms} must carry sub-second milliseconds"
        );
    }
    start_ms
}

/// Self-checks the uncompressed RW2 request bytes against `hourwing_remote::v2`'s real decoder
/// before Snappy compression so encoded labels, sample values, sample timestamps, start
/// timestamps (including unset `0`), and exemplars are verified on the wire.
pub(super) fn assert_rw2_wave_decodes(tenant: &TenantSpec, wave: WaveSpec, raw_request: &[u8]) {
    let mut decoded_series = 0usize;
    let mut scratch = SeriesBuf::default();
    visit_series_and_metadata(
        raw_request,
        &mut scratch,
        |series| {
            let slot_idx = decoded_series;
            assert!(
                slot_idx < SERIES_SLOTS.len(),
                "unexpected extra RW2 series {slot_idx} for tenant={} wave={}",
                tenant.tag,
                wave.wave_label
            );
            let decoded_labels: SeriesLabels = series
                .labels
                .iter()
                .map(|l| {
                    (
                        std::str::from_utf8(l.name)
                            .expect("RW2 label name UTF-8")
                            .to_owned(),
                        std::str::from_utf8(l.value)
                            .expect("RW2 label value UTF-8")
                            .to_owned(),
                    )
                })
                .collect();
            assert_eq!(
                decoded_labels,
                tenant.series_labels(slot_idx),
                "RW2 decoded labels mismatch for tenant={} wave={} slot={slot_idx}",
                tenant.tag,
                wave.wave_label
            );
            assert!(series.histograms.is_empty());
            assert_eq!(series.samples.len(), 1);
            assert_eq!(series.start_timestamps.len(), 1);
            assert_eq!(
                series.samples[0].timestamp,
                tenant.timestamp_ms(wave, slot_idx)
            );
            assert_eq!(
                series.samples[0].value.to_bits(),
                tenant.sample_value(wave, slot_idx).to_bits()
            );
            assert_eq!(
                series.start_timestamps[0],
                sample_start_timestamp_ms(tenant, wave, slot_idx),
                "RW2 decoded start_timestamp mismatch for tenant={} wave={} slot={slot_idx}",
                tenant.tag,
                wave.wave_label
            );

            let expected_ex = tenant.expected_exemplar(wave, slot_idx);
            assert_eq!(series.exemplars.len(), 1);
            let ex = &series.exemplars[0];
            assert_eq!(ex.timestamp, expected_ex.timestamp_ms);
            assert_eq!(ex.value.to_bits(), expected_ex.value_bits);
            let decoded_ex_labels: BTreeMap<String, String> = series
                .labels_of(ex)
                .iter()
                .map(|l| {
                    (
                        std::str::from_utf8(l.name)
                            .expect("RW2 exemplar label name UTF-8")
                            .to_owned(),
                        std::str::from_utf8(l.value)
                            .expect("RW2 exemplar label value UTF-8")
                            .to_owned(),
                    )
                })
                .collect();
            assert_eq!(decoded_ex_labels, expected_ex.labels);

            decoded_series += 1;
            Ok(())
        },
        None,
    )
    .unwrap_or_else(|err| {
        panic!(
            "RW2 wave tenant={} wave={} failed real decoder check: {err:?}",
            tenant.tag, wave.wave_label
        )
    });
    assert_eq!(decoded_series, SERIES_SLOTS.len());
}

fn exact_selector(labels: &SeriesLabels) -> String {
    let metric = labels
        .get("__name__")
        .expect("series labels must include __name__");
    let matchers: Vec<String> = labels
        .iter()
        .filter(|(k, _)| k.as_str() != "__name__")
        .map(|(k, v)| format!(r#"{k}="{v}""#))
        .collect();
    format!("{metric}{{{}}}", matchers.join(","))
}

fn dropped_name_metric_json(labels: &SeriesLabels) -> Value {
    let mut obj = serde_json::Map::new();
    for (k, v) in labels {
        if k != "__name__" {
            obj.insert(k.clone(), Value::String(v.clone()));
        }
    }
    Value::Object(obj)
}

fn nearest_visible_wave(
    tenant: &TenantSpec,
    visible_waves: &[WaveSpec],
    slot_idx: usize,
    eval_ms: i64,
) -> Option<WaveSpec> {
    visible_waves
        .iter()
        .copied()
        .filter(|&w| tenant.timestamp_ms(w, slot_idx) <= eval_ms)
        .max_by_key(|&w| tenant.timestamp_ms(w, slot_idx))
}

fn query_instant_vector(
    node: &Node,
    route: &str,
    expression: &str,
    eval_ms: i64,
    start_ts_header: Option<&str>,
    label: &str,
) -> Vec<Value> {
    let time_param = format_timestamp_ms(eval_ms);
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", expression)
        .append_pair("time", &time_param)
        .finish();
    let path = format!("{route}/api/v1/query?{qs}");
    let (status, body) = match start_ts_header {
        Some(value) => retry_get_with_headers(label, node, &path, &[(START_TS_HEADER, value)]),
        None => retry_get(label, node, &path),
    };
    assert_eq!(status, 200, "{label}: {}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).unwrap_or_else(|err| {
        panic!(
            "{label}: invalid PromQL JSON ({err}): {}",
            String::from_utf8_lossy(&body)
        )
    });
    assert_eq!(doc["status"], "success", "{label}: {doc}");
    assert!(
        doc.get("error").is_none() && doc.get("errorType").is_none(),
        "{label}: unexpected error fields in success response: {doc}"
    );
    assert!(
        doc.get("warnings").is_none(),
        "{label}: start_timestamp/timestamp query must not emit warnings: {doc}"
    );
    assert_eq!(doc["data"]["resultType"], "vector", "{label}: {doc}");
    doc["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{label}: missing vector result array in {doc}"))
        .clone()
}

fn assert_single_seconds_sample(
    label: &str,
    rows: &[Value],
    expected_metric: &Value,
    expected_eval_ms: i64,
    expected_value_ms: i64,
) {
    assert_eq!(rows.len(), 1, "{label}: expected 1 row, got {rows:?}");
    let row = &rows[0];
    assert_eq!(&row["metric"], expected_metric, "{label}: metric mismatch");
    let eval_sec = row["value"][0]
        .as_f64()
        .unwrap_or_else(|| panic!("{label}: missing numeric evaluation timestamp in {row}"));
    assert_eq!(
        eval_sec.to_bits(),
        (expected_eval_ms as f64 / 1000.0).to_bits(),
        "{label}: evaluation time mismatch in {row}"
    );
    let val_str = row["value"][1]
        .as_str()
        .unwrap_or_else(|| panic!("{label}: missing string sample value in {row}"));
    assert_eq!(
        val_str,
        format_timestamp_ms(expected_value_ms),
        "{label}: returned seconds mismatch in {row}"
    );
    let parsed: f64 = val_str
        .parse()
        .unwrap_or_else(|err| panic!("{label}: unparseable seconds {val_str:?}: {err}"));
    assert_eq!(
        parsed.to_bits(),
        (expected_value_ms as f64 / 1000.0).to_bits(),
        "{label}: parsed seconds f64 mismatch in {row}"
    );
}

fn assert_invalid_start_header_rejected(
    node: &Node,
    route: &str,
    selector: &str,
    eval_ms: i64,
    stage: &str,
) {
    let expr = format!("start_timestamp({selector})");
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", &expr)
        .append_pair("time", &format_timestamp_ms(eval_ms))
        .finish();
    let path = format!("{route}/api/v1/query?{qs}");
    let label = format!(
        "{stage} invalid {START_TS_HEADER} route={route:?} node {}",
        node.id
    );
    let (status, body) = retry_get_with_headers(&label, node, &path, &[(START_TS_HEADER, "maybe")]);
    assert_eq!(
        status,
        400,
        "{label}: expected HTTP 400, got {status}: {}",
        String::from_utf8_lossy(&body)
    );
    let doc: Value = serde_json::from_slice(&body).unwrap_or_else(|err| {
        panic!(
            "{label}: invalid 400 JSON ({err}): {}",
            String::from_utf8_lossy(&body)
        )
    });
    assert_eq!(doc["status"], "error", "{label}: {doc}");
    assert_eq!(doc["errorType"], "bad_data", "{label}: {doc}");
    assert!(
        doc["error"]
            .as_str()
            .unwrap_or_default()
            .contains(START_TS_HEADER),
        "{label}: error message missing header name: {doc}"
    );
}

#[allow(clippy::too_many_arguments)]
fn assert_cross_checked_point(
    node: &Node,
    tenant: &TenantSpec,
    slot_idx: usize,
    selector: &str,
    expected_metric: &Value,
    eval_ms: i64,
    expected_wave: WaveSpec,
    start_header: Option<&str>,
    ts_header: Option<&str>,
    context: &str,
) {
    let expected_obs_ms = tenant.timestamp_ms(expected_wave, slot_idx);
    let expected_start_ms = sample_start_timestamp_ms(tenant, expected_wave, slot_idx);

    let start_rows = query_instant_vector(
        node,
        tenant.route,
        &format!("start_timestamp({selector})"),
        eval_ms,
        start_header,
        &format!("{context} start_timestamp(header={start_header:?})"),
    );
    assert_single_seconds_sample(
        &format!("{context} start_timestamp(header={start_header:?})"),
        &start_rows,
        expected_metric,
        eval_ms,
        expected_start_ms,
    );

    let ts_rows = query_instant_vector(
        node,
        tenant.route,
        &format!("timestamp({selector})"),
        eval_ms,
        ts_header,
        &format!("{context} timestamp(header={ts_header:?})"),
    );
    assert_single_seconds_sample(
        &format!("{context} timestamp(header={ts_header:?})"),
        &ts_rows,
        expected_metric,
        eval_ms,
        expected_obs_ms,
    );

    // When query evaluation time differs from the nearest visible observation timestamp (e.g.
    // shifted evaluation or evaluating at absent POST_1/POST_2 after restore), confirm `value[0]`
    // and `timestamp(...)`'s `value[1]` remain strictly distinct.
    if eval_ms != expected_obs_ms {
        let eval_f64 = ts_rows[0]["value"][0].as_f64().unwrap();
        let obs_f64: f64 = ts_rows[0]["value"][1].as_str().unwrap().parse().unwrap();
        assert_ne!(
            eval_f64.to_bits(),
            obs_f64.to_bits(),
            "{context}: evaluation time must remain distinct from nearest observation time"
        );
    }
}

pub(super) fn assert_tenant_start_timestamps(
    node: &Node,
    tenant: &TenantSpec,
    other: &TenantSpec,
    visible_waves: &[WaveSpec],
    absent_waves: &[WaveSpec],
    stage: &str,
) {
    let has_post1 = visible_waves.iter().any(|w| w.index == POST_1.index);
    let has_post2 = visible_waves.iter().any(|w| w.index == POST_2.index);
    let has_restored = visible_waves.iter().any(|w| w.index == RESTORED_1.index);
    let post1_absent = absent_waves.iter().any(|w| w.index == POST_1.index);
    let post2_absent = absent_waves.iter().any(|w| w.index == POST_2.index);
    assert_ne!(
        has_post1, post1_absent,
        "{stage}: POST_1 must be strictly either visible or absent"
    );
    assert_ne!(
        has_post2, post2_absent,
        "{stage}: POST_2 must be strictly either visible or absent"
    );

    // Guard the fixture invariant: on slots 0 and 2, PRE_2 and POST_1 share the same integer
    // second on the same series yet carry distinct start timestamps across the V2 cut.
    for slot_idx in [0usize, 2] {
        assert_eq!(
            tenant.timestamp_ms(PRE_2, slot_idx) / 1000,
            tenant.timestamp_ms(POST_1, slot_idx) / 1000,
            "{stage}: PRE_2 and POST_1 must share an integer second on slot {slot_idx}"
        );
        assert_ne!(
            sample_start_timestamp_ms(tenant, PRE_2, slot_idx),
            sample_start_timestamp_ms(tenant, POST_1, slot_idx),
            "{stage}: PRE_2 and POST_1 must carry distinct start timestamps on slot {slot_idx}"
        );
    }
    // Slot 0 carries distinct non-zero starts across tenants on PRE_2 and POST_1.
    for wave in [PRE_2, POST_1] {
        let tenant_start = sample_start_timestamp_ms(tenant, wave, 0);
        let other_start = sample_start_timestamp_ms(other, wave, 0);
        assert_ne!(
            tenant_start, 0,
            "{stage}: slot 0 {} must have non-zero start for tenant {}",
            wave.wave_label, tenant.tag
        );
        assert_ne!(
            other_start, 0,
            "{stage}: slot 0 {} must have non-zero start for tenant {}",
            wave.wave_label, other.tag
        );
        assert_ne!(
            tenant_start, other_start,
            "{stage}: tenant start timestamps must be distinguishable on slot 0 {}",
            wave.wave_label
        );
    }
    // Slot 1 remains the permanent unset-start (0) control series across tenants.
    assert_eq!(
        sample_start_timestamp_ms(tenant, PRE_2, 1),
        0,
        "slot 1 must remain the unset-start control series"
    );
    // Slot 2 PRE_2 is deliberately unset (0) for both tenants, while its populated waves
    // (PRE_1, POST_1, RESTORED_1) are non-zero and distinguishable across tenants.
    assert_eq!(
        sample_start_timestamp_ms(tenant, PRE_2, 2),
        0,
        "{stage}: slot 2 PRE_2 must remain unset (0) for tenant {}",
        tenant.tag
    );
    assert_eq!(
        sample_start_timestamp_ms(other, PRE_2, 2),
        0,
        "{stage}: slot 2 PRE_2 must remain unset (0) for tenant {}",
        other.tag
    );
    for wave in [PRE_1, POST_1, RESTORED_1] {
        let tenant_start = sample_start_timestamp_ms(tenant, wave, 2);
        let other_start = sample_start_timestamp_ms(other, wave, 2);
        assert_ne!(
            tenant_start, 0,
            "{stage}: slot 2 {} must have non-zero start for tenant {}",
            wave.wave_label, tenant.tag
        );
        assert_ne!(
            other_start, 0,
            "{stage}: slot 2 {} must have non-zero start for tenant {}",
            wave.wave_label, other.tag
        );
        assert_ne!(
            tenant_start, other_start,
            "{stage}: tenant start timestamps must be distinguishable on slot 2 {}",
            wave.wave_label
        );
    }

    let slot0_labels = tenant.series_labels(0);
    let slot0_sel = exact_selector(&slot0_labels);
    let slot0_metric = dropped_name_metric_json(&slot0_labels);

    let slot1_labels = tenant.series_labels(1);
    let slot1_sel = exact_selector(&slot1_labels);
    let slot1_metric = dropped_name_metric_json(&slot1_labels);

    let slot2_labels = tenant.series_labels(2);
    let slot2_sel = exact_selector(&slot2_labels);
    let slot2_metric = dropped_name_metric_json(&slot2_labels);

    let post1_ts0 = tenant.timestamp_ms(POST_1, 0);
    let post1_wave0 = nearest_visible_wave(tenant, visible_waves, 0, post1_ts0)
        .expect("nearest visible wave at POST_1 on slot 0");
    if post1_absent {
        assert_eq!(
            post1_wave0.index, PRE_2.index,
            "{stage}: when POST_1 is absent, nearest visible point at POST_1 must be PRE_2"
        );
    } else {
        assert_eq!(post1_wave0.index, POST_1.index);
    }

    let post1_ts2 = tenant.timestamp_ms(POST_1, 2);
    let post1_wave2 = nearest_visible_wave(tenant, visible_waves, 2, post1_ts2)
        .expect("nearest visible wave at POST_1 on slot 2");
    if post1_absent {
        assert_eq!(post1_wave2.index, PRE_2.index);
    } else {
        assert_eq!(post1_wave2.index, POST_1.index);
    }

    // Run the full millisecond/toggle/error/isolation matrix on each tenant's designated primary
    // ingress (node 1 for alpha, node 2 for beta, which also matches restored-after-new-write),
    // and run a compact replica-parity spot-check at the critical same-second cut boundary on the
    // remaining ingresses to avoid repeating large per-point request matrices across every node.
    let is_primary_ingress = (tenant.tag == TENANTS[0].tag && node.id == 1)
        || (tenant.tag == TENANTS[1].tag && node.id == 2);

    if !is_primary_ingress {
        assert_cross_checked_point(
            node,
            tenant,
            0,
            &slot0_sel,
            &slot0_metric,
            post1_ts0,
            post1_wave0,
            None,
            None,
            &format!(
                "{stage} parity slot0@POST_1 tenant={} node {}",
                tenant.tag, node.id
            ),
        );
        let slot2_start_rows = query_instant_vector(
            node,
            tenant.route,
            &format!("start_timestamp({slot2_sel})"),
            post1_ts2,
            None,
            &format!(
                "{stage} parity slot2@POST_1 start_timestamp tenant={} node {}",
                tenant.tag, node.id
            ),
        );
        assert_single_seconds_sample(
            &format!(
                "{stage} parity slot2@POST_1 start_timestamp tenant={} node {}",
                tenant.tag, node.id
            ),
            &slot2_start_rows,
            &slot2_metric,
            post1_ts2,
            sample_start_timestamp_ms(tenant, post1_wave2, 2),
        );
        let iso_rows = query_instant_vector(
            node,
            tenant.route,
            &format!(r#"start_timestamp({METRIC}{{tenant="{}"}})"#, other.tag),
            post1_ts0,
            None,
            &format!(
                "{stage} parity cross-tenant start_timestamp tenant={} node {}",
                tenant.tag, node.id
            ),
        );
        assert!(
            iso_rows.is_empty(),
            "{stage} node {}: leaked other-tenant start_timestamp: {iso_rows:?}",
            node.id
        );
        return;
    }

    // --- Full boundary checks on this tenant's designated ingress ---

    // 1. Slot 0 (distinct non-zero start timestamps across PRE_1, PRE_2, POST_1, POST_2, RESTORED_1).
    let pre1_ts0 = tenant.timestamp_ms(PRE_1, 0);
    let pre2_ts0 = tenant.timestamp_ms(PRE_2, 0);
    let post2_ts0 = tenant.timestamp_ms(POST_2, 0);
    let shifted_pre2_ts0 = pre2_ts0 + SHIFTED_EVAL_OFFSET_MS;
    assert!(
        shifted_pre2_ts0 < post1_ts0,
        "shifted PRE_2 eval time must stay strictly before POST_1"
    );

    assert_cross_checked_point(
        node,
        tenant,
        0,
        &slot0_sel,
        &slot0_metric,
        pre1_ts0,
        PRE_1,
        None,
        None,
        &format!("{stage} slot0@PRE_1 tenant={} node {}", tenant.tag, node.id),
    );
    assert_cross_checked_point(
        node,
        tenant,
        0,
        &slot0_sel,
        &slot0_metric,
        pre2_ts0,
        PRE_2,
        None,
        None,
        &format!("{stage} slot0@PRE_2 tenant={} node {}", tenant.tag, node.id),
    );
    // Shifted evaluation inside integer second +2: proves `value[0]` != `timestamp(...)`, explicit
    // `X-Prometheus-Use-Start-Timestamps: true` matches default, and `false` suppresses
    // `start_timestamp(...)` while keeping `timestamp(...)` intact.
    assert_cross_checked_point(
        node,
        tenant,
        0,
        &slot0_sel,
        &slot0_metric,
        shifted_pre2_ts0,
        PRE_2,
        Some("true"),
        Some("false"),
        &format!(
            "{stage} slot0@PRE_2+125ms tenant={} node {}",
            tenant.tag, node.id
        ),
    );
    let disabled_slot0 = query_instant_vector(
        node,
        tenant.route,
        &format!("start_timestamp({slot0_sel})"),
        shifted_pre2_ts0,
        Some("false"),
        &format!(
            "{stage} slot0@PRE_2+125ms start_timestamp(false) tenant={} node {}",
            tenant.tag, node.id
        ),
    );
    assert!(
        disabled_slot0.is_empty(),
        "{stage} node {}: {START_TS_HEADER}: false must suppress start_timestamp, got {disabled_slot0:?}",
        node.id
    );

    // Same-second cut boundary at POST_1: source-post-cut sees POST_1 and its post-cut start,
    // while source-pre-cut and restored clusters MUST see PRE_2 and PRE_2's start (not empty).
    assert_cross_checked_point(
        node,
        tenant,
        0,
        &slot0_sel,
        &slot0_metric,
        post1_ts0,
        post1_wave0,
        None,
        None,
        &format!(
            "{stage} slot0@POST_1 tenant={} node {}",
            tenant.tag, node.id
        ),
    );
    let post2_wave0 = nearest_visible_wave(tenant, visible_waves, 0, post2_ts0)
        .expect("nearest visible wave at POST_2 on slot 0");
    if post2_absent {
        assert_eq!(post2_wave0.index, PRE_2.index);
    } else {
        assert_eq!(post2_wave0.index, POST_2.index);
    }
    assert_cross_checked_point(
        node,
        tenant,
        0,
        &slot0_sel,
        &slot0_metric,
        post2_ts0,
        post2_wave0,
        None,
        None,
        &format!(
            "{stage} slot0@POST_2 tenant={} node {}",
            tenant.tag, node.id
        ),
    );

    if has_restored {
        let restored_ts0 = tenant.timestamp_ms(RESTORED_1, 0);
        assert_cross_checked_point(
            node,
            tenant,
            0,
            &slot0_sel,
            &slot0_metric,
            restored_ts0,
            RESTORED_1,
            None,
            None,
            &format!(
                "{stage} slot0@RESTORED_1 tenant={} node {}",
                tenant.tag, node.id
            ),
        );
        assert_cross_checked_point(
            node,
            tenant,
            0,
            &slot0_sel,
            &slot0_metric,
            restored_ts0 + SHIFTED_EVAL_OFFSET_MS,
            RESTORED_1,
            Some("true"),
            Some("false"),
            &format!(
                "{stage} slot0@RESTORED_1+125ms tenant={} node {}",
                tenant.tag, node.id
            ),
        );
    }

    // 1 ms before the earliest sample on slot 0: both queries must return an empty vector.
    for func in ["start_timestamp", "timestamp"] {
        let before_rows = query_instant_vector(
            node,
            tenant.route,
            &format!("{func}({slot0_sel})"),
            pre1_ts0 - 1,
            None,
            &format!(
                "{stage} slot0@PRE_1-1ms {func} tenant={} node {}",
                tenant.tag, node.id
            ),
        );
        assert!(
            before_rows.is_empty(),
            "{stage} node {}: expected empty vector 1ms before PRE_1 for {func}, got {before_rows:?}",
            node.id
        );
    }

    // 2. Slot 1 (permanent unset `0` start-timestamp control series).
    let post1_ts1 = tenant.timestamp_ms(POST_1, 1);
    let post1_wave1 = nearest_visible_wave(tenant, visible_waves, 1, post1_ts1)
        .expect("nearest visible wave at POST_1 on slot 1");
    assert_cross_checked_point(
        node,
        tenant,
        1,
        &slot1_sel,
        &slot1_metric,
        post1_ts1,
        post1_wave1,
        None,
        None,
        &format!(
            "{stage} slot1@POST_1 tenant={} node {}",
            tenant.tag, node.id
        ),
    );
    let pre2_ts1 = tenant.timestamp_ms(PRE_2, 1);
    let enabled_slot1 = query_instant_vector(
        node,
        tenant.route,
        &format!("start_timestamp({slot1_sel})"),
        pre2_ts1,
        Some("true"),
        &format!(
            "{stage} slot1@PRE_2 start_timestamp(true) tenant={} node {}",
            tenant.tag, node.id
        ),
    );
    assert_single_seconds_sample(
        &format!(
            "{stage} slot1@PRE_2 start_timestamp(true) tenant={} node {}",
            tenant.tag, node.id
        ),
        &enabled_slot1,
        &slot1_metric,
        pre2_ts1,
        0,
    );
    let disabled_slot1 = query_instant_vector(
        node,
        tenant.route,
        &format!("start_timestamp({slot1_sel})"),
        pre2_ts1,
        Some("false"),
        &format!(
            "{stage} slot1@PRE_2 start_timestamp(false) tenant={} node {}",
            tenant.tag, node.id
        ),
    );
    assert!(
        disabled_slot1.is_empty(),
        "{stage} node {}: {START_TS_HEADER}: false must suppress unset start_timestamp, got {disabled_slot1:?}",
        node.id
    );
    if has_restored {
        let restored_ts1 = tenant.timestamp_ms(RESTORED_1, 1);
        assert_cross_checked_point(
            node,
            tenant,
            1,
            &slot1_sel,
            &slot1_metric,
            restored_ts1,
            RESTORED_1,
            None,
            None,
            &format!(
                "{stage} slot1@RESTORED_1 tenant={} node {}",
                tenant.tag, node.id
            ),
        );
    }

    // 3. Slot 2 (mixed set/unset transitions across the V2 cut and fresh-CA restore).
    assert_cross_checked_point(
        node,
        tenant,
        2,
        &slot2_sel,
        &slot2_metric,
        tenant.timestamp_ms(PRE_1, 2),
        PRE_1,
        None,
        None,
        &format!("{stage} slot2@PRE_1 tenant={} node {}", tenant.tag, node.id),
    );
    assert_cross_checked_point(
        node,
        tenant,
        2,
        &slot2_sel,
        &slot2_metric,
        tenant.timestamp_ms(PRE_2, 2),
        PRE_2,
        None,
        None,
        &format!("{stage} slot2@PRE_2 tenant={} node {}", tenant.tag, node.id),
    );
    assert_cross_checked_point(
        node,
        tenant,
        2,
        &slot2_sel,
        &slot2_metric,
        post1_ts2,
        post1_wave2,
        None,
        None,
        &format!(
            "{stage} slot2@POST_1 tenant={} node {}",
            tenant.tag, node.id
        ),
    );
    if has_post2 {
        assert_cross_checked_point(
            node,
            tenant,
            2,
            &slot2_sel,
            &slot2_metric,
            tenant.timestamp_ms(POST_2, 2),
            POST_2,
            None,
            None,
            &format!(
                "{stage} slot2@POST_2 tenant={} node {}",
                tenant.tag, node.id
            ),
        );
    }
    if has_restored {
        assert_cross_checked_point(
            node,
            tenant,
            2,
            &slot2_sel,
            &slot2_metric,
            tenant.timestamp_ms(RESTORED_1, 2),
            RESTORED_1,
            None,
            None,
            &format!(
                "{stage} slot2@RESTORED_1 tenant={} node {}",
                tenant.tag, node.id
            ),
        );
    }

    // 4. Invalid header error check (HTTP 400 bad_data).
    assert_invalid_start_header_rejected(node, tenant.route, &slot0_sel, pre2_ts0, stage);

    // 5. Cross-tenant isolation on BOTH `start_timestamp(...)` and `timestamp(...)`.
    let iso_eval_ms = if has_restored {
        tenant.timestamp_ms(RESTORED_1, 0)
    } else {
        post2_ts0
    };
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
        for func in ["start_timestamp", "timestamp"] {
            let rows = query_instant_vector(
                node,
                tenant.route,
                &format!("{func}({selector})"),
                iso_eval_ms,
                None,
                &format!(
                    "{stage} isolation ({kind}) {func} tenant={} node {}",
                    tenant.tag, node.id
                ),
            );
            assert!(
                rows.is_empty(),
                "{stage} node {}: leaked cross-tenant {func} ({kind}): {rows:?}",
                node.id
            );
        }
    }

    // 6. Default-scope isolation on BOTH `start_timestamp(...)` and `timestamp(...)` (once per
    //    stage via alpha's primary ingress).
    if tenant.tag == TENANTS[0].tag {
        for func in ["start_timestamp", "timestamp"] {
            let rows = query_instant_vector(
                node,
                "",
                &format!("{func}({METRIC})"),
                iso_eval_ms,
                None,
                &format!("{stage} default-scope isolation {func} node {}", node.id),
            );
            assert!(
                rows.is_empty(),
                "{stage} node {}: leaked tenant data into default-scope {func}: {rows:?}",
                node.id
            );
        }
    }
}
