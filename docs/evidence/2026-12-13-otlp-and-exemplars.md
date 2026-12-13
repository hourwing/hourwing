# OTLP Metrics and Exemplars

- **Date**: 2026-12-13
- **Code**: working tree on top of `445a0ba`, uncommitted when measured. Release binary with SHA-256 prefix `10ca82e5`. Receipts: [`2026-12-13-otlp-and-exemplars.json`](2026-12-13-otlp-and-exemplars.json).
- **Environment**: Apple silicon (arm64) macOS laptop with other workloads running, loopback only. References: Prometheus 3.17.0 and the OpenTelemetry Collector 0.167.0 (core distribution). These are functional comparisons; no throughput or memory figure comes from them.
- **Verdict**: Ships. Sent the same requests, Hourwing and Prometheus 3.17 created the same 22 series with the same samples and the same 5 exemplars, uncompressed and with gzip, in each of two runs. The Collector exported 1,158 series of host metrics and of a scrape of Prometheus' own `/metrics` to both servers, classic histograms and summaries included, and the two stored the same samples, twice. Where Prometheus drops a delta metric silently, Hourwing counts the rejected point in `partial_success`. Fuzzing found two converter panics within 20 seconds; both are fixed and covered by tests. Exemplars stay in memory, as in Prometheus.

## 1. What Changed

The [design](../design-proposals/otlp-and-exemplars.md) adds two inputs and one query:

- **OTLP/HTTP metrics** at `POST /api/v1/otlp/v1/metrics`, the path Prometheus uses, and at `/r/<tenant>/api/v1/otlp/v1/metrics`: protobuf or JSON, uncompressed or with `gzip`, `deflate` or `zstd`, up to 32 MiB as sent and 64 MiB decoded.
- **Conversion as in Prometheus 3** with its default settings (otlptranslator v1.0.0, `UnderscoreEscapingWithSuffixes`): unit suffixes, `_total` and `_ratio`, `job` and `instance` from the service attributes, the other resource attributes in `target_info`, `_bucket`, `_count` and `_sum` series for explicit histograms, native histograms for exponential ones, quantile series for summaries, the staleness marker for a point without a recorded value, and metadata. The converted series are written as Remote Write 1.0 requests of at most 4 MiB through the existing write path, so routing, quotas, both durable copies, the WAL and the part formats are unchanged.
- **Partial success**: delta temporality, names that sanitize to nothing, exponential histograms with a scale below -4 or without a sum, and series over the label limits are rejected point by point and counted in the response's `partial_success`. Errors before conversion return a `google.rpc.Status` with the status codes of remote write.
- **Exemplars** from Remote Write 1.0, Remote Write 2.0 and OTLP. Once a write's samples are durable on both replicas, the ingress hands its exemplars to the primary and the secondary of each series' tablet through the new peer RPC `EXEMPLAR_WRITE` (30), from a bounded queue that drops when full. Each storage node keeps them in memory within 1/128 of its memory target (1 to 64 MiB) and a count limit, oldest out. `/api/v1/query_exemplars` asks every storage node through `EXEMPLAR_READ` (31), merges the replicas' copies and names in `warnings` any node that did not answer or was cut at its reply limit. Replies are limited to 8 MiB per node, 32 MiB per query and 16 MiB per response, all charged to query memory.
- **Compatibility**: no Raft command, no disk format and no cluster version. A node of an earlier build answers methods 30 and 31 with `unknown peer RPC method`; the ingress drops those exemplars and counts them under `send_failed`, and samples are not affected.

## 2. Correctness Checks

- **TLA+**: unchanged. Exemplars travel after the acknowledgement and the write, handoff and failover steps never read them.
- **Workspace**: `cargo test --workspace` ran 910 tests with no failures (one ignored by design). `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean.
- **G6-3 v2 fault matrix**: 1,000 seeds of 20 steps found 0 invariant violations and 0 harness errors in 321 s, with 9,280 of 9,579 attempted samples acknowledged. It ran because the write path now returns what it wrote and hands exemplars on after acknowledging.
- **New tests**:
  - `tablet_product_otlp_and_exemplars_survive_a_replica_crash` runs three storage processes. OTLP/JSON with a delta metric answers 200 with `rejectedDataPoints: "1"` and an error message naming delta temporality; OTLP protobuf answers 200 with an empty protobuf body; `Content-Encoding: br` answers 415 with a protobuf `google.rpc.Status`. The converted counter, histogram buckets and sum, `target_info` and gauge read back with their values, the delta metric does not exist, and the OTLP exemplar returns with its trace and span IDs. Remote write exemplars in two tenants are each visible only in their own tenant. After the series' primary is killed, the third node still returns the exemplar from the secondary and names the dead node in `warnings`.
  - 28 unit tests cover the protobuf and JSON decoders, names and units, the converter (histograms, the exponential bucket layout, `target_info`, summaries and each rejection), the exemplar buffer (byte and count limits, eviction, removal of empty series and tenants, the order rule) and body decoding (gzip, deflate, zstd and the size limits).
  - Six offline tests of the probe (`test_otlp_compat.py`) run in CI.

## 3. The Same Requests to Prometheus

[`otlp-compat.py`](../../bench/product-path/README.md#otlp-compatibility-probe-otlp-compatpy) started `hourwing start --single-node` with 4 tablets, and Prometheus 3.17.0 with its OTLP receiver, its remote write receiver and exemplar storage. It sent each case as OTLP/JSON to both, once uncompressed and once with gzip, then compared the series, their values at the case's timestamp and the exemplars. Both runs gave the same table.

| Case | Covers | HTTP, Prometheus / Hourwing | Series | Exemplars | Differences |
| --- | --- | --- | ---: | ---: | ---: |
| `counter_with_units_and_target_info` | Monotonic sums with units `{request}` and `s`, `job`, `instance`, `target_info`, an exemplar | 200 / 200 | 3 | 1 | 0 |
| `gauges_ratio_bytes_and_per_unit` | Integer and double gauges in `1`, `By/s` and `Cel`, a non-monotonic sum | 200 / 200 | 5 | 0 | 0 |
| `attribute_names_collide_and_sanitize` | Colliding, reserved, leading-digit, non-ASCII, empty, boolean and double attributes | 200 / 200 | 1 | 0 | 0 |
| `explicit_histogram_with_exemplars` | Buckets, count and sum, exemplars with and without trace context and with filtered attributes | 200 / 200 | 6 | 3 | 0 |
| `exponential_histograms` | Scales 3 and 11, the latter reduced to 8; positive, negative and zero buckets | 200 / 200 | 2 | 0 | 0 |
| `summary` | Quantiles, count and sum | 200 / 200 | 4 | 0 | 0 |
| `no_recorded_value` | A point flagged as having no recorded value | 200 / 200 | 0 | 0 | 0 |
| `delta_sum` | Delta temporality | 200 / 200, Hourwing rejects 1 point | 0 | 0 | 0 |
| `delta_next_to_cumulative` | A delta sum next to a gauge in one request | 200 / 200, Hourwing rejects 1 point | 1 | 0 | 0 |
| Remote Write 1.0 | A sample with an exemplar | 204 / 204 | 1 | 1 | 0 |

- **Delta temporality**: Prometheus answers 200 and drops the metric with a warning in its own log. Hourwing answers 200 with `partialSuccess` `{"rejectedDataPoints": "1", "errorMessage": "metric \"delta.requests\" has delta temporality, which is not supported: convert it to cumulative, ..."}`, so the Collector logs the rejection on the sending side. In the mixed request the gauge is written in both servers.
- **Metadata**: Hourwing's `/api/v1/metadata` lists the type and unit that Prometheus' translator assigns to each of the 13 families. Prometheus itself serves metadata only for scraped targets, so its answer for these series is empty and the probe compares against the translator instead.

## 4. The OpenTelemetry Collector

With `--collector`, the probe then ran the Collector 0.167.0 for 30 seconds with two pipelines, each exporting through `otlp_http` with protobuf and gzip to both servers: the `host_metrics` receiver every 2 seconds (`job="hostmetrics"`, with its resource attributes from the environment), and the `prometheus` receiver scraping Prometheus' own `/metrics` every 2 seconds (`job="prometheus-self"`). It compared every sample of both jobs' series over a range covering the whole run.

| Run | Series, host metrics | Series, Prometheus scrape | Samples | Metric families | Differences | Export errors, Hourwing / Prometheus |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 335 | 823 | 15,741 | 341 | 0 | 0 / 0 |
| 2 | 335 | 823 | 14,916 | 341 | 0 | 0 / 0 |

- **Coverage**: the 341 families include 136 counters, 23 classic histograms, the summary `go_gc_duration_seconds` and `target_info`. Each sample went to both servers in the same export, so any difference would have come from conversion or storage.
- **An earlier run**, before the probe put `/usr/sbin` on the Collector's `PATH`, lost the network scraper (`netstat` and `lsof` not found) and compared 914 series and 11,228 samples, also without a difference.
- **Exporter name**: the Collector 0.167 calls the exporter `otlp_http` and still accepts `otlphttp`, its name in earlier releases.
- **macOS sandboxes**: the `host_metrics` receiver fails to start inside a macOS sandbox with `operation not permitted`, so these runs ran outside it.

## 5. Fuzzing

The new `otlp` target decodes each input as protobuf and as JSON, converts what decodes and checks that every chunk the converter writes is a valid Remote Write 1.0 request, that every series has a metric name and stays within the label limit, that no exemplar label lacks a name, and that the converter counts every series it writes and rejects no more points than it saw. Locally it ran with stable Rust 1.88 and cargo-fuzz's coverage instrumentation, without AddressSanitizer. The scheduled fuzz workflow now runs it with nightly Rust and `cargo fuzz` next to the other targets.

| Found after | Input | Failure | Fix |
| ---: | --- | --- | --- |
| 3 s | OTLP/JSON exemplar with an empty filtered attribute key | Converted exemplar label without a name (target assertion) | Attributes without a key are dropped |
| 19 s | OTLP/JSON exponential histogram with scale 67 | Shift right with overflow in the bucket layout | Shifts of 32 bits or more fill with the sign bit, as in Go |

After the fixes, 61 seconds and 7,633,377 executions reached 6,014 coverage edges with a corpus of 3,865 inputs and no finding. Both inputs are regression tests of the converter.

## 6. What This Does Not Show

- **Load**: no OTLP throughput test ran on the fixed Linux host, and the exemplar buffer's byte accounting is checked by unit tests, not measured under load.
- **Exemplar durability**: exemplars are kept in memory only. They survive one replica restarting, not both, as in Prometheus. Making them durable needs a WAL record, a part section and a cluster version.
- **Prometheus' other OTLP settings**: Hourwing always translates as Prometheus does by default. Converting explicit histograms to native histograms with custom buckets, promoting scope metadata or resource attributes to labels, translation strategies that keep UTF-8 names, and converting delta temporality are not implemented. OTLP over gRPC is not served, as in Prometheus.
- **Availability**: no failover A/B ran. Routing, replication and handoff are unchanged, and G6 and the workspace tests cover the write path.
- **Mixed versions**: the fallback for earlier builds is read from the code: any failed send, `unknown peer RPC method` included, only counts `send_failed`, and a failed read names the node in `warnings` as the crash test shows. No test or rolling-upgrade run sent exemplars to an earlier build.
