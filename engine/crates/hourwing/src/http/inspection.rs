//! Prometheus discovery and storage inspection.

use super::{
    json_response, json_str, method_not_allowed, remote_read::with_read_slot, App, WritePath, S,
};
use crate::http::RequestBody;
use bytes::Bytes;
use hourwing_engine::labels::Label;
use hourwing_engine::store::{
    DiscoveryBudget, HeadStatus, MetadataSelection, PersistedPart, ReadView,
};
use hourwing_engine::Error;
use hourwing_faultfs::RealFs;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode};
use serde_json::json;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet};
use std::fmt::Write as _;
use std::ops::RangeInclusive;

pub(crate) mod params;
#[cfg(test)]
mod tests;

pub(super) const MAX_INFLIGHT: usize = 2;
const MAX_CANDIDATES: u64 = 2_000_000;
const MAX_SCAN_ROWS: usize = 50_000_000;
const MAX_LABEL_RESULTS: usize = 500_000;
const MAX_RESPONSE_BYTES: usize = 16 << 20;
const MAX_STATUS_LIMIT: usize = 10_000;

pub(crate) type JsonResponse = Response<Full<Bytes>>;

pub(super) enum Endpoint {
    Status,
    Blocks,
}

pub(super) enum Discovery {
    Series,
    LabelNames,
    LabelValues(String),
}

impl Discovery {
    pub(super) fn from_path(path: &str) -> Option<Self> {
        match path {
            "/api/v1/series" => Some(Self::Series),
            "/api/v1/labels" => Some(Self::LabelNames),
            _ => path
                .strip_prefix("/api/v1/label/")?
                .strip_suffix("/values")
                .map(|name| Self::LabelValues(name.to_owned())),
        }
    }
}

impl<W: WritePath> App<W> {
    pub(super) async fn inspect(&self, req: Request<Incoming>, endpoint: Endpoint) -> JsonResponse {
        let store = self.store.clone();
        self.inspect_storage(req, move |out, params| match endpoint {
            Endpoint::Status => {
                let limit = status_limit(params)?;
                status(out, &store.head_status(), None, limit)
            }
            Endpoint::Blocks => blocks(out, &store),
        })
        .await
    }
}

#[cfg(unix)]
impl App<hourwing::shards::ShardSet, ()> {
    pub(super) async fn inspect_shards(
        &self,
        req: Request<Incoming>,
        endpoint: Endpoint,
    ) -> JsonResponse {
        let shards = self.writer.clone();
        self.inspect_storage(req, move |out, params| match endpoint {
            Endpoint::Status => {
                let limit = status_limit(params)?;
                let [left, right] = shards.with_read_windows(&[i64::MIN..=i64::MAX], |stores| {
                    Ok::<_, Error>(stores.map(S::read_view))
                })?;
                status(out, &left.head_status(), Some(&right.head_status()), limit)
            }
            Endpoint::Blocks => shard_blocks(out, &shards),
        })
        .await
    }
}

impl<W: WritePath, R> App<W, R> {
    pub(super) async fn discover(
        &self,
        req: Request<impl RequestBody>,
        endpoint: Discovery,
        capture: impl FnOnce(&RangeInclusive<i64>) -> Result<Vec<ReadView<RealFs>>, Error>
            + Send
            + 'static,
    ) -> JsonResponse {
        if !matches!(*req.method(), Method::GET | Method::POST) {
            return method_not_allowed("GET, POST");
        }
        self.run_inspection(req, move |params| {
            let mut budget = DiscoveryBudget::new(MAX_CANDIDATES, MAX_SCAN_ROWS);
            execute_discovery(params, endpoint, capture, &mut budget)
        })
        .await
    }

    async fn inspect_storage(
        &self,
        req: Request<impl RequestBody>,
        write_data: impl FnOnce(&mut String, &params::Params) -> Result<(), Error> + Send + 'static,
    ) -> JsonResponse {
        self.run_inspection(req, move |params| {
            let mut out = String::from("{\"status\":\"success\",\"data\":");
            write_data(&mut out, params)?;
            finish_response(out, false)
        })
        .await
    }

    async fn run_inspection(
        &self,
        req: Request<impl RequestBody>,
        execute: impl FnOnce(&params::Params) -> Result<String, Error> + Send + 'static,
    ) -> JsonResponse {
        let Ok(permit) = self.inspection_slots.clone().try_acquire_owned() else {
            return api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "too many concurrent inspection requests",
            );
        };
        let params = match params::form(req).await {
            Ok(params) => params,
            Err(response) => return response,
        };
        // Pin the slot through the blocking task and any response retained by the connection.
        let response = tokio::task::spawn_blocking(move || {
            execute(&params).map(|body| with_read_slot(body.into_bytes(), permit))
        })
        .await;
        match response {
            Ok(Ok(body)) => json_response(StatusCode::OK, body),
            Ok(Err(error @ Error::Invalid(_))) => {
                api_error(StatusCode::BAD_REQUEST, "bad_data", &error.to_string())
            }
            Ok(Err(error @ Error::ReadLimit(_))) => api_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "cost_limit",
                &error.to_string(),
            ),
            Ok(Err(error)) => api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                &error.to_string(),
            ),
            Err(error) => api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &format!("inspection task: {error}"),
            ),
        }
    }
}

pub(super) fn api_error(code: StatusCode, kind: &str, error: &str) -> JsonResponse {
    let body = json!({"status": "error", "errorType": kind, "error": error});
    json_response(code, body.to_string())
}

fn execute_discovery(
    params: &params::Params,
    endpoint: Discovery,
    capture: impl FnOnce(&RangeInclusive<i64>) -> Result<Vec<ReadView<RealFs>>, Error>,
    budget: &mut DiscoveryBudget,
) -> Result<String, Error> {
    let required = matches!(endpoint, Discovery::Series);
    let name = match &endpoint {
        Discovery::LabelValues(raw) => Some(params::label_name(raw)?),
        _ => None,
    };
    let limit = params::limit(params)?;
    let limit = if limit == 0 { usize::MAX } else { limit };
    let range = params::time_range(params)?;
    let selectors = params::selectors(params, required)?;
    let selected = capture(&range)?
        .into_iter()
        .map(|view| view.discover_metadata(&selectors, range.clone(), budget))
        .collect::<Result<Vec<_>, _>>()?;

    let mut out = String::from("{\"status\":\"success\",\"data\":");
    let truncated = if required {
        series(&mut out, &selected, limit)?
    } else {
        distinct_labels(
            &mut out,
            &selected,
            name.as_deref().map(str::as_bytes),
            limit,
        )?
    };
    finish_response(out, truncated)
}

fn finish_response(mut out: String, truncated: bool) -> Result<String, Error> {
    if truncated {
        out.push_str(",\"warnings\":[\"results truncated due to limit\"]");
    }
    out.push('}');
    check_response(&out)?;
    Ok(out)
}

fn series(out: &mut String, selected: &[MetadataSelection], limit: usize) -> Result<bool, Error> {
    // Shard-local IDs can collide. Keep borrowed identities only for the series
    // written to the bounded response and at most one extra to detect truncation.
    let mut seen = HashSet::<Box<[Label<'_>]>>::new();
    let mut count = 0;
    let mut truncated = false;
    let mut labels = Vec::new();
    out.push('[');
    for series in selected.iter().flat_map(MetadataSelection::iter) {
        labels.clear();
        series.labels(&mut labels);
        if selected.len() > 1 && !seen.insert(labels.as_slice().into()) {
            continue;
        }
        if count == limit {
            truncated = true;
            break;
        }
        if count != 0 {
            out.push(',');
        }
        out.push('{');
        for (i, (name, value)) in labels.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            json_str(out, name);
            out.push(':');
            json_str(out, value);
            check_response(out)?;
        }
        out.push('}');
        check_response(out)?;
        count += 1;
    }
    out.push(']');
    Ok(truncated)
}

fn distinct_labels(
    out: &mut String,
    selected: &[MetadataSelection],
    name: Option<&[u8]>,
    limit: usize,
) -> Result<bool, Error> {
    let mut values = BTreeSet::new();
    let mut labels = Vec::new();
    // Keep one extra distinct result to detect truncation after the union.
    let keep = limit.saturating_add(1);
    for series in selected.iter().flat_map(MetadataSelection::iter) {
        labels.clear();
        series.labels(&mut labels);
        for &(key, value) in &labels {
            let item = match name {
                None => key,
                Some(wanted) if wanted == key => value,
                Some(_) => continue,
            };
            values.insert(item);
            if values.len() > keep {
                values.pop_last();
            }
            if values.len() > MAX_LABEL_RESULTS {
                return Err(Error::ReadLimit("too many distinct label results"));
            }
        }
    }
    let truncated = values.len() > limit;
    write_array(out, values.into_iter().take(limit), |out, value| {
        json_str(out, value);
        Ok(())
    })?;
    Ok(truncated)
}

fn status(
    out: &mut String,
    head: &HeadStatus,
    other: Option<&HeadStatus>,
    limit: usize,
) -> Result<(), Error> {
    let mut metrics = Ranking::new(limit);
    let mut pairs = Ranking::new(limit);
    let mut num_label_pairs = 0usize;
    // label name -> (distinct values, Prometheus default label-string footprint)
    let mut per_label: BTreeMap<&[u8], (u64, u64)> = BTreeMap::new();
    // Borrow the indexed pairs at both cuts. Each shared pair goes through the
    // rankings once, with the sum of its two posting counts.
    let first =
        head.postings()
            .filter(|(name, _, _)| !name.is_empty())
            .map(|(name, value, series)| {
                let extra = other.map_or(0, |other| other.posting_count(name, value));
                (name, value, series + extra)
            });
    let second = other
        .into_iter()
        .flat_map(HeadStatus::postings)
        .filter(|(name, value, _)| !name.is_empty() && head.posting_count(name, value) == 0);
    for (name, value, series) in first.chain(second) {
        num_label_pairs += 1;
        if name == b"__name__" {
            metrics.push(value, None, series);
        }
        pairs.push(name, Some(value), series);
        let (count, bytes) = per_label.entry(name).or_default();
        *count += 1;
        *bytes += (prom_string_bytes(name) + prom_string_bytes(value)) * series;
    }
    let mut value_counts = Ranking::new(limit);
    let mut bytes = Ranking::new(limit);
    for (name, (count, footprint)) in per_label {
        value_counts.push(name, None, count);
        bytes.push(name, None, footprint);
    }

    let stats = json!({
        "numSeries": head.num_series + other.map_or(0, |other| other.num_series),
        "numLabelPairs": num_label_pairs,
        "chunkCount": head.page_count + other.map_or(0, |other| other.page_count),
        "minTime": other.map_or(head.min_time, |other| head.min_time.min(other.min_time)),
        "maxTime": other.map_or(head.max_time, |other| head.max_time.max(other.max_time)),
    });
    let _ = write!(out, "{{\"headStats\":{stats}");
    metrics.write(out, "seriesCountByMetricName")?;
    value_counts.write(out, "labelValueCountByLabelName")?;
    bytes.write(out, "memoryInBytesByLabelName")?;
    pairs.write(out, "seriesCountByLabelValuePair")?;
    out.push('}');
    Ok(())
}

fn status_limit(params: &params::Params) -> Result<usize, Error> {
    let limit = params::first(params, "limit")
        .map_or(Ok(10), str::parse::<i64>)
        .map_err(|_| Error::invalid("limit must be a positive number"))?;
    if limit < 1 {
        return Err(Error::invalid("limit must be a positive number"));
    }
    if limit > MAX_STATUS_LIMIT as i64 {
        return Err(Error::invalid(format!(
            "limit must not exceed {MAX_STATUS_LIMIT}"
        )));
    }
    Ok(limit as usize)
}

// The default upstream stringlabels build uses one length byte for strings shorter than
// 255 bytes and four for longer strings. The rank is an estimate for that representation.
fn prom_string_bytes(s: &[u8]) -> u64 {
    s.len() as u64 + if s.len() < 255 { 1 } else { 4 }
}

type Rank<'a> = (Reverse<u64>, &'a [u8], Option<&'a [u8]>);

struct Ranking<'a> {
    limit: usize,
    items: BinaryHeap<Rank<'a>>,
}

impl<'a> Ranking<'a> {
    fn new(limit: usize) -> Self {
        Self {
            items: BinaryHeap::new(),
            limit,
        }
    }

    fn push(&mut self, name: &'a [u8], label_value: Option<&'a [u8]>, count: u64) {
        self.items.push((Reverse(count), name, label_value));
        if self.items.len() > self.limit {
            self.items.pop();
        }
    }

    fn write(self, out: &mut String, key: &str) -> Result<(), Error> {
        let _ = write!(out, ",\"{key}\":");
        write_array(
            out,
            self.items.into_sorted_vec(),
            |out, (Reverse(count), name, value)| {
                out.push_str("{\"name\":");
                if let Some(value) = value {
                    let mut pair = Vec::with_capacity(name.len() + 1 + value.len());
                    pair.extend_from_slice(name);
                    pair.push(b'=');
                    pair.extend_from_slice(value);
                    json_str(out, &pair);
                } else {
                    json_str(out, name);
                }
                let _ = write!(out, ",\"value\":{count}}}");
                Ok(())
            },
        )
    }
}

fn blocks(out: &mut String, store: &S) -> Result<(), Error> {
    let store_id = store.store_id();
    out.push_str("{\"blocks\":");
    write_array(out, store.persisted_parts(), |out, part| {
        write_block(out, store_id, part, None)
    })?;
    out.push('}');
    Ok(())
}

#[cfg(unix)]
fn shard_blocks(out: &mut String, shards: &hourwing::shards::ShardSet) -> Result<(), Error> {
    let disks = shards.with_committed_replicas(|replicas| {
        Ok::<_, Error>(
            replicas.map(|pair| pair.map(|store| (store.store_id(), store.persisted_part_view()))),
        )
    })?;
    let primary_parts = disks
        .iter()
        .enumerate()
        .flat_map(|(shard, [(store_id, parts), _])| {
            parts.iter().map(move |part| (shard, *store_id, part))
        });
    let mut primary_totals = [(0u64, 0u64); 2];
    out.push_str("{\"blocks\":");
    write_array(out, primary_parts, |out, (shard, store_id, part)| {
        let (count, bytes) = &mut primary_totals[shard];
        *count += 1;
        *bytes += part.size_bytes;
        write_block(out, store_id, part, Some(shard))
    })?;

    let mut replicas = Vec::with_capacity(4);
    let mut physical_size_bytes = 0;
    for (shard, [_, (_, parts)]) in disks.iter().enumerate() {
        let secondary = parts.iter().fold((0, 0), |(count, bytes), part| {
            (count + 1, bytes + part.size_bytes)
        });
        for (role, (block_count, size_bytes)) in
            [("primary", primary_totals[shard]), ("secondary", secondary)]
        {
            physical_size_bytes += size_bytes;
            replicas.push(json!({
                "shard": shard,
                "role": role,
                "blockCount": block_count,
                "sizeBytes": size_bytes,
            }));
        }
    }
    let accounting = json!({"replicas": replicas, "physicalSizeBytes": physical_size_bytes});
    let _ = write!(out, ",\"hourwing\":{accounting}}}");
    Ok(())
}

fn write_block(
    out: &mut String,
    store_id: u64,
    part: PersistedPart,
    shard: Option<usize>,
) -> Result<(), Error> {
    let end = part.max_time.checked_add(1).ok_or(Error::ReadLimit(
        "part maxTime cannot be represented as an exclusive i64 timestamp",
    ))?;
    let mut stats = json!({
        "numSeries": part.num_series,
        "numSamples": part.num_samples,
        "numChunks": part.page_count,
    });
    if part.num_float_samples != 0 {
        stats["numFloatSamples"] = json!(part.num_float_samples);
    }
    if part.num_histogram_samples != 0 {
        stats["numHistogramSamples"] = json!(part.num_histogram_samples);
    }
    let id = match shard {
        Some(shard) => format!("shard-{shard}/primary/{}", part.id),
        None => part.id,
    };
    let mut block = json!({
        "id": id,
        "ulid": part_ulid(store_id, part.seq),
        "version": part.version,
        "minTime": part.min_time,
        "maxTime": end,
        "sizeBytes": part.size_bytes,
        "stats": stats,
        "compaction": {
            "generationMin": part.gen_lo,
            "generationMax": part.gen_hi,
        },
    });
    if let Some(shard) = shard {
        block["shard"] = json!(shard);
    }
    let _ = write!(out, "{block}");
    Ok(())
}

fn part_ulid(store_id: u64, seq: u64) -> String {
    const BASE32: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut value = (u128::from(store_id) << 64) | u128::from(seq);
    let mut encoded = [b'0'; 26];
    for c in encoded.iter_mut().rev() {
        *c = BASE32[(value & 31) as usize];
        value >>= 5;
    }
    String::from_utf8(encoded.to_vec()).expect("ULID alphabet is ASCII")
}

fn write_array<T>(
    out: &mut String,
    items: impl IntoIterator<Item = T>,
    mut write_item: impl FnMut(&mut String, T) -> Result<(), Error>,
) -> Result<(), Error> {
    out.push('[');
    for (i, item) in items.into_iter().enumerate() {
        if i != 0 {
            out.push(',');
        }
        write_item(out, item)?;
        check_response(out)?;
    }
    out.push(']');
    Ok(())
}

fn check_response(out: &str) -> Result<(), Error> {
    if out.len() > MAX_RESPONSE_BYTES {
        return Err(Error::ReadLimit("inspection response exceeds 16 MiB"));
    }
    Ok(())
}
