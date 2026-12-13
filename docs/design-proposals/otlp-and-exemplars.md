# Design Proposal: OTLP Metrics and Exemplars

- **Status**: Implemented: OTLP/HTTP metrics at `/api/v1/otlp/v1/metrics`, exemplars from Remote Write 1.0, Remote Write 2.0 and OTLP, and `/api/v1/query_exemplars`.
- **Roadmap**: "OTLP Metrics & Exemplars" under Release, Ecosystem & Security in [`ROADMAP.md`](../../ROADMAP.md).
- **Builds on**: the remote write ingestion path and the [rolling-upgrade design](rolling-upgrades.md) (what needs a cluster version).
- **Verified in**: unit tests of the decoders, the converter, the exemplar buffer and the body decoding, the process test `tablet_product_otlp_and_exemplars_survive_a_replica_crash`, the [differential probe against Prometheus](../../bench/product-path/README.md#otlp-compatibility-probe-otlp-compatpy) and the [report](../evidence/2026-12-13-otlp-and-exemplars.md).

## 1. Problem

OpenTelemetry SDKs and the Collector export metrics in OTLP. To reach Hourwing they needed a Collector with the Prometheus Remote Write exporter, which makes its own naming choices. Exemplars, the trace IDs that let Grafana jump from a latency spike to a trace, were refused outright: a write that carried one failed with `exemplars are not supported`, so a Prometheus that sends exemplars could not write to Hourwing at all.

Two constraints shaped the design. The names an OTLP metric gets must be the names Prometheus gives it, or dashboards and alerts written for Prometheus break. And exemplars must not cost what samples cost: Prometheus keeps them in a bounded in-memory ring, and users treat them as hints, not as data.

## 2. Design

### 2.1 OTLP metrics become remote write requests

`POST /api/v1/otlp/v1/metrics`, the path Prometheus uses, accepts an `ExportMetricsServiceRequest` in protobuf (`application/x-protobuf`) or JSON (`application/json`), uncompressed or with `gzip`, `deflate` or `zstd`. A tenant writes under `/r/<tenant>/api/v1/otlp/v1/metrics` as with remote write. The decoders are written by hand like the remote write decoder: protobuf strings borrow from the request, unknown fields are skipped, packed and unpacked repeated fields are accepted.

The converter follows Prometheus 3's translator with its default settings (`UnderscoreEscapingWithSuffixes`, label name underscore sanitization, multiple underscores preserved; otlptranslator v1.0.0):

- Names: characters outside `[a-zA-Z0-9:]` become separators, the unit becomes a suffix (`ms` to `milliseconds`, `By/s` to `bytes_per_second`, `{request}` dropped), a monotonic cumulative sum ends in `_total` and a gauge in unit `1` in `_ratio`. Label names keep `[a-zA-Z0-9_]`, and one that starts with a digit or a single `_` gains `key`. Attributes whose names collide after sanitization are joined with `;` in key order.
- `job` is `service.namespace/service.name`, `instance` is `service.instance.id`. The other resource attributes go to `target_info` with value 1, from the resource's earliest to its latest data point and every 2.5 minutes in between (half the default lookback), at most 60 hours of it per request.
- Gauges and sums write one sample. A non-monotonic sum is a gauge. Explicit-bucket histograms write `_sum` (when set), `_count` and cumulative `_bucket` series with `le`, the last from the count. Exponential histograms become native histograms with the same scale, reduced to 8 by merging buckets, and Prometheus' bucket indexes. Summaries write `_sum`, `_count` and one series per `quantile`. A point flagged as having no recorded value writes the staleness marker.
- Metadata (type, unit, help) travels with the series, as remote write metadata does.

The converted series are written as Remote Write 1.0 requests of at most 4 MiB, each through the existing write path: routing, quotas, both durable copies and the retry window during a handoff all apply unchanged, and nothing about the WAL or the part formats changes. If one chunk fails, the request fails and the client retries all of it; chunks already written are rewritten with the same values at the same timestamps.

Prometheus drops a delta metric with a warning in its own log and answers 200, and it fails the whole request with HTTP 500 when a metric name cannot be converted. Hourwing rejects only the affected data points and reports them to the sender in the response's `partial_success` (`rejected_data_points` and the first problem in `error_message`), which OTLP defines for this purpose. Rejected are: delta temporality (convert to cumulative in the Collector, for example with the `deltatocumulative` processor), names that sanitize to nothing, exponential histograms with a scale below -4 or without a sum, and series over the store's label limits. An error before conversion, such as an unreadable body, returns a `google.rpc.Status` in the request's format.

### 2.2 Exemplars are best effort, as in Prometheus

Remote Write 1.0 (`TimeSeries.exemplars`), Remote Write 2.0 (`TimeSeries.exemplars` with symbol references) and OTLP exemplars are decoded with their series. Labels follow Prometheus: OTLP exemplars carry `trace_id` and `span_id` in hex and their filtered attributes while all labels stay within 128 characters; an exemplar with more than 128 characters of labels, an empty or repeated label name or labels that are not UTF-8 is dropped.

Only after a write's samples are durable on both replicas does the ingress hand the exemplars to the primary and the secondary of each series' tablet, through the new `EXEMPLAR_WRITE` peer RPC. The hand-off never delays or fails the write: the ingress queues the batches for a background sender and drops them when the queue is full, and the sender gives up on a node after 2 seconds. Each storage node keeps exemplars in memory, per tenant and series, oldest first:

- **Bounded in bytes and in number.** The budget is 1/128 of the node's memory target, between 1 and 64 MiB. Three quarters hold exemplars, counting their labels, the series keys and the tenant maps; one quarter bounds what waits to be sent. The number of exemplars is capped at one per 200 bytes of the buffer.
- **Oldest first out.** When either bound is reached the oldest exemplar goes. A series or tenant whose last exemplar goes is removed with it, so no empty entries accumulate for series that stopped sending exemplars.
- **Prometheus' order rule.** An exemplar equal to the newest of its series is ignored; one that sorts before it by time, value and labels is dropped. Both replicas apply the same rule to the same sequence.

`GET` or `POST /api/v1/query_exemplars` takes `query`, `start` and `end` as in Prometheus. The coordinator extracts every selector of the query, asks every storage node through `EXEMPLAR_READ` for the tenant's matching exemplars and merges the replies, removing the copy from the other replica. Each node's reply is limited to 8 MiB, the replies of one query to 32 MiB before merging and the response to 16 MiB, all charged to the node's query memory. A node that does not answer, or whose reply was cut at its limit, is named in the response's `warnings`.

What this means for users, also stated in the [compatibility policy](../compatibility.md):

- A restarted node starts with no exemplars. The other replica still answers, so exemplars survive one node restarting at a time; both replicas restarting loses them, as a Prometheus restart does.
- An exemplar can be missing when the buffer was full, the sender's queue was full or a replica was unreachable. `hourwing_exemplars_dropped_total{reason}` counts each case, and `hourwing_exemplars_evicted_total` counts exemplars pushed out by newer ones.
- `x-prometheus-remote-write-exemplars-written` counts each exemplar once if the ingress handed it to a local buffer or admitted it to at least one send queue. A partial 429 includes only exemplars from tablets whose successful writes passed lease verification. Rejected tablets are counted under `rejected_tablet`. A later delivery failure can still drop an admitted exemplar.

### 2.3 Compatibility

Neither feature adds a Raft command or a disk format, so neither needs a cluster version. `EXEMPLAR_WRITE` (30) and `EXEMPLAR_READ` (31) are new peer RPC methods within peer protocol 1, allowed for gateways. A node of an earlier build answers them with `unknown peer RPC method`: an ingress then drops those exemplars and counts them under `send_failed`, a query names the node in its warnings, and samples are not affected. An earlier gateway never sends them. During a rolling upgrade, exemplars are therefore partial until every storage node runs the new build.

## 3. Alternatives

- **Durable exemplars in the WAL and parts.** They would survive restarts of both replicas, at the cost of a WAL record type, a part section, a cluster version and storage space for data that Prometheus users treat as transient. Deferred: the in-memory buffer matches Prometheus, and durability can be added behind a cluster version without changing the API.
- **Exemplars only on the ingress.** No peer RPC, but a stateless gateway or a restarted ingress would lose them, and a query would have to ask every ingress. Placing them with the series' replicas reuses the routing the samples already take.
- **Accepting delta temporality.** Prometheus can convert deltas behind feature flags. Converting needs per-series state across requests, which a stateless ingress cannot keep; the Collector's `deltatocumulative` processor does it before export.
- **Failing the whole OTLP request, or dropping silently, like Prometheus.** One unconvertible metric from an SDK would block every other metric of the same exporter until it is fixed, and a silent drop leaves the sender unaware. Partial success is part of OTLP for this reason.
