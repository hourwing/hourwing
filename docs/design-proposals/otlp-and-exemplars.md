# Design Proposal: OTLP Metrics and Exemplars

- **Status**: Implemented: OTLP/HTTP metrics at `/api/v1/otlp/v1/metrics`, exemplars from Remote Write 1.0, Remote Write 2.0 and OTLP, and `/api/v1/query_exemplars`.
- **Roadmap**: "OTLP Metrics & Exemplars" under Release, Ecosystem & Security in [`ROADMAP.md`](../../ROADMAP.md).
- **Builds on**: the remote write ingestion path and the [rolling-upgrade design](rolling-upgrades.md) (what needs a cluster version).
- **Verified in**: unit tests of the decoders, converter, wire codecs and body decoding, storage durability tests (`durable_exemplars.rs`), the process test `tablet_product_otlp_and_exemplars_survive_a_replica_crash`, and the [differential probe against Prometheus](../../bench/product-path/README.md#otlp-compatibility-probe-otlp-compatpy).

## 1. Problem

OpenTelemetry SDKs and the Collector export metrics in OTLP. To reach Hourwing they needed a Collector with the Prometheus Remote Write exporter, which makes its own naming choices. Exemplars, the trace IDs that let Grafana jump from a latency spike to a trace, were refused outright: a write that carried one failed with `exemplars are not supported`, so a Prometheus that sends exemplars could not write to Hourwing at all.

Two constraints shaped the design. The names an OTLP metric gets must be the names Prometheus gives it, or dashboards and alerts written for Prometheus break. And exemplars must be durably persisted on disk alongside samples (surviving failover and full restarts, and following retention TTL) while adding zero disk, wire, or CPU overhead to workloads without exemplars.

## 2. Design

### 2.1 OTLP metrics become remote write requests

`POST /api/v1/otlp/v1/metrics`, the path Prometheus uses, accepts an `ExportMetricsServiceRequest` in protobuf (`application/x-protobuf`) or JSON (`application/json`), uncompressed or with `gzip`, `deflate` or `zstd`. A tenant writes under `/r/<tenant>/api/v1/otlp/v1/metrics` as with remote write. The decoders are written by hand like the remote write decoder: protobuf strings borrow from the request, unknown fields are skipped, packed and unpacked repeated fields are accepted.

The converter follows Prometheus 3's translator with its default settings (`UnderscoreEscapingWithSuffixes`, label name underscore sanitization, multiple underscores preserved; otlptranslator v1.0.0):

- Names: characters outside `[a-zA-Z0-9:]` become separators, the unit becomes a suffix (`ms` to `milliseconds`, `By/s` to `bytes_per_second`, `{request}` dropped), a monotonic cumulative sum ends in `_total` and a gauge in unit `1` in `_ratio`. Label names keep `[a-zA-Z0-9_]`, and one that starts with a digit or a single `_` gains `key`. Attributes whose names collide after sanitization are joined with `;` in key order.
- `job` is `service.namespace/service.name`, `instance` is `service.instance.id`. The other resource attributes go to `target_info` with value 1, from the resource's earliest to its latest data point and every 2.5 minutes in between (half the default lookback), at most 60 hours of it per request.
- Gauges and sums write one sample. A non-monotonic sum is a gauge. Explicit-bucket histograms write `_sum` (when set), `_count` and cumulative `_bucket` series with `le`, the last from the count. Exponential histograms become native histograms with the same scale, reduced to 8 by merging buckets, and Prometheus' bucket indexes. Summaries write `_sum`, `_count` and one series per `quantile`. A point flagged as having no recorded value writes the staleness marker.
- Metadata (type, unit, help) travels with the series, as remote write metadata does.

The converted series are written as Remote Write 1.0 requests of at most 4 MiB, using the existing routing, quotas and retry rules. Acknowledgement requires a local WAL sync in single-node mode and both replica WAL syncs in a cluster. Section 2.2 describes the format extensions for exemplars. If one chunk fails, the request fails and the client retries all of it; chunks already written are rewritten with the same values at the same timestamps.

Prometheus drops a delta metric with a warning in its own log and answers 200, and it fails the whole request with HTTP 500 when a metric name cannot be converted. Hourwing rejects only the affected data points and reports them to the sender in the response's `partial_success` (`rejected_data_points` and the first problem in `error_message`), which OTLP defines for this purpose. Rejected are: delta temporality (convert to cumulative in the Collector, for example with the `deltatocumulative` processor), names that sanitize to nothing, exponential histograms with a scale below -4 or without a sum, and series over the store's label limits. An error before conversion, such as an unreadable body, returns a `google.rpc.Status` in the request's format.

### 2.2 Durable disk-backed exemplars

Remote Write 1.0 (`TimeSeries.exemplars`), Remote Write 2.0 (`TimeSeries.exemplars` with symbol references) and OTLP exemplars are decoded with their series. Labels follow Prometheus: OTLP exemplars carry `trace_id` and `span_id` in hex and their filtered attributes while all labels stay within 128 characters; an exemplar with more than 128 characters of labels, an empty or repeated label name or labels that are not UTF-8 is dropped and counted under `hourwing_exemplars_dropped_total{reason="invalid"}`.

Valid exemplars ride natively through the tablet storage pipeline alongside samples:

- **Wire and WAL**: `PRIMARY_WRITE` emits `HWPW\x03` and `REPLICATE` emits `HWRP\x02` only when a batch carries exemplars; non-exemplar writes stay byte-identical on `HWPW\x02` / `HWRP\x01`. WAL records set `WAL_FLAG_HAS_EXEMPLARS` (`1 << 1`) only when exemplars are present, adding zero bytes to normal writes.
- **L0 and L1 parts (format v3)**: In multi-scope L0 parts, each tenant's zstd-framed exemplar block sits contiguously at the end of that tenant's section so reading one tenant's exemplars touches zero bytes of any other tenant. In single-scope L1+ parts, the exemplar block sits between data pages and the metadata footer. Both readers accept format v2 and v3. PromQL sample and rate scans skip exemplar-only parts and never decode exemplar blocks.
- **Compaction, HashSplit, Backfill, and Retention TTL**: Exemplars are folded on L0 checkpoints, partitioned across time windows on L0→L1 split, routed by `hash_shard_for_series` on L1 HashSplit, streamed in paged and unpaged logical slice backfills (`HWSLCE02` when exemplars are present, `HWSLCE01` otherwise), and dropped automatically when their part ages past retention TTL.

`GET` or `POST /api/v1/query_exemplars` takes `query`, `start` and `end` as in Prometheus. The coordinator extracts every selector of the query, plans the tablet fanout via `plan_query_fanout`, and dispatches tablet-scoped `EXEMPLAR_READ` (31) calls to each tablet's serving primary. Each primary pins an `ExemplarReadView` at the committed watermark under its read lease, uses the tablet's inverted label index to prune candidate series outside the pool lock, and returns a lease-backed reply capped at 8 MiB per tablet (32 MiB before merge, 16 MiB HTTP response, all charged to `QueryMemory`). The coordinator verifies all primary read leases before returning the JSON response.

What this means for users, also stated in the [compatibility policy](../compatibility.md):

- Committed exemplars survive replica failover without warnings and survive full cluster or single-node restarts from disk.
- `x-prometheus-remote-write-exemplars-written` counts only exemplars that were durably committed on acknowledged tablets. A partial 429 includes only exemplars from tablets whose writes passed lease verification; rejected tablets are counted under `rejected_tablet`.

### 2.3 Compatibility

This format is implemented before `v0.1.0` so there is no intermediate in-memory state to migrate away from. L0/L1 part readers and V1 manifest decoders accept both v2 and v3 (v1 and v2 for manifests), `PRIMARY_WRITE` accepts V1/V2/V3, `REPLICATE` accepts V1/V2, and `EXEMPLAR_WRITE` (30) is removed and left unassigned.

## 3. Alternatives

- **In-memory ring buffer (best effort, Prometheus-style).** Avoids changing WAL and part formats, but loses exemplars on full restart and requires a separate async delivery queue and broadcast read path. Replaced with native disk-backed storage before `v0.1.0`.
- **Exemplars only on the ingress.** No peer RPC, but a stateless gateway or a restarted ingress would lose them, and a query would have to ask every ingress. Placing them with the series' replicas reuses the routing the samples already take.
- **Accepting delta temporality.** Prometheus can convert deltas behind feature flags. Converting needs per-series state across requests, which a stateless ingress cannot keep; the Collector's `deltatocumulative` processor does it before export.
- **Failing the whole OTLP request, or dropping silently, like Prometheus.** One unconvertible metric from an SDK would block every other metric of the same exporter until it is fixed, and a silent drop leaves the sender unaware. Partial success is part of OTLP for this reason.
