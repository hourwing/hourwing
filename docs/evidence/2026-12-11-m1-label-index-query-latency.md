# M1 Product-Path Label Inverted Index: Query Latency at 1M and 3M Series

- **Date**: 2026-12-11
- **Code**: working tree on top of `448fe50` with the part format version 2 codec, the legacy-engine removal and the label index (uncommitted when measured). The baseline binary is the same tree without the label index, page-index cache and filtered page decode, so both binaries read byte-identical data directories.
- **Environment**: Apple silicon (arm64) macOS 26.6 laptop with 48 GiB of memory and other workloads running, loopback 3-process RF=2 product cluster, 32 tablets, `--threads 4` per node. This is a development machine, not the fixed Linux reference host, so compare these numbers only with each other.
- **Verdict**: With the index, the 7-query dashboard mix ran at 40 QPS with p99 34.1 ms at 1M series and 108.1 ms at 3M series, with 0 errors and byte-identical answers. The baseline needed 338.3 ms and 1,086.8 ms at 2 QPS. Ingest throughput and write p99 did not change. The 10M-series run did not fit this host's memory (see section 5).

## 1. What Changed

- **Label index** (`hourwing-tablet-contract`): every tablet's series directory keeps an in-memory postings index from `(scope, label name, label value)` to series. Every `SeriesDef` that a directory applies is indexed, including catalog load, replication and staged writes. A value carried by one series stores a single ordinal, and shared values use Roaring bitmaps. Writers do not wait for readers: an insert that would block is queued (up to 65,536 series), and lookups treat queued series as candidates.
- **Candidates**: any matcher that cannot match an absent label restricts the candidates. `=` is one lookup, a literal alternation such as `a|b` is one lookup per value, and other matchers test each distinct value of the label once. Matchers that also match absent labels only remove values (`!=`, literal `!~`) or do nothing. The candidates are a superset, and each series is still checked against the matchers in the directory snapshot of the read. A selection in which some clause has no restricting matcher still scans.
- **Read path** (`hourwing-tablet-store`): selected reads, `/api/v1/series` and storage-side `rate()` partials start from the candidates. They probe part time indexes per candidate when that is cheaper than merging the indexes, reuse decoded page indexes from a 64 MiB LRU cache that is verified against catalog metadata on load, and decode only candidate rows in each page.
- **Metrics**: `hourwing_label_index_{series,postings,entries,heap_bytes}` and `hourwing_part_pages_cache_{entries,bytes,budget_bytes,hits_total,misses_total}`.
- **Tooling**: `hourwing-loadgen query` (open-loop fixed-rate PromQL load) and [`bench/product-path/query-latency.py`](../../bench/product-path/query-latency.py).

## 2. Method

- **Data**: `hourwing-loadgen gen` avalanche shape: 400 gauges and 100 counters per target, 100 series per metric and target, 15 labels per series, 15-second scrapes. 1M series used 20 targets and 40 rounds (40M samples). 3M series used 60 targets and 20 rounds (60M samples). Node 1 received all writes (`replay --concurrency 32`), and the script waited until staging was checkpointed and compaction had been idle for 15 seconds.
- **Measurement**: each binary restarted on the same data directories, waited for maintenance to settle, and then served `hourwing-loadgen query` through node 1. The load is open-loop: the 7 queries run round-robin at a fixed rate with up to 64 in flight, 10 seconds of warmup and 60 measured seconds. Latency counts from each request's scheduled send time, so client queueing counts against the server. The first answer of each query is canonicalized and hashed with SHA-256.
- **Query mix**: all instant queries evaluate at the last scrape.

| Name | Query | Selected series (1M / 3M) |
| --- | --- | ---: |
| `metric_sum` | `sum(avalanche_gauge_metric_mmmmm_0_7)` | 2,000 / 6,000 |
| `one_series` | `avalanche_gauge_metric_mmmmm_0_8{instance="<middle target>",series_id="42"}` | 1 / 1 |
| `rate_by_instance` | `sum by (instance) (rate(avalanche_counter_metric_mmmmm_0_3_total[5m]))` | 2,000 / 6,000 |
| `rate_pushdown` | `sum by (namespace) (rate(avalanche_counter_metric_mmmmm_0_4_total[5m]))` (storage-side partials) | 2,000 / 6,000 |
| `regex_set` | `sum(avalanche_gauge_metric_mmmmm_0_9{instance=~"<t1>\|<t2>",series_id=~"1\|2\|3"})` | 6 / 6 |
| `range_rate` | `sum(rate(avalanche_counter_metric_mmmmm_0_5_total[5m]))`, `query_range` over the data (at most 1 h), 60 s step | 2,000 / 6,000 |
| `series_api` | `/api/v1/series?match[]=avalanche_gauge_metric_mmmmm_0_11{series_id="5"}`, last 5 minutes | 20 / 60 |

## 3. Query Results

### 1M series (up to 750k series per node including replicas)

Latency in milliseconds, p50 / p99.

| Query | Baseline, 2 QPS | Index, 40 QPS | Index, 160 QPS |
| --- | ---: | ---: | ---: |
| `metric_sum` | 308.2 / 321.1 | 23.2 / 25.2 | 22.5 / 24.9 |
| `one_series` | 282.4 / 306.5 | 3.1 / 4.2 | 2.4 / 3.7 |
| `rate_by_instance` | 310.5 / 321.6 | 26.1 / 28.1 | 24.3 / 26.5 |
| `rate_pushdown` | 301.3 / 303.9 | 29.5 / 31.5 | 31.0 / 34.0 |
| `regex_set` | 284.5 / 291.8 | 4.5 / 5.4 | 3.1 / 4.3 |
| `range_rate` | 326.6 / 338.3 | 33.0 / 35.3 | 32.3 / 35.4 |
| `series_api` | 285.6 / 303.4 | 4.3 / 5.0 | 2.5 / 3.7 |
| **Overall** | **301.3 / 338.3** (70 × 200) | **23.2 / 34.1** (2,400 × 200) | **22.5 / 33.9** (9,600 × 200) |

At 40 QPS the baseline was overloaded: overall p50 1,781.6 ms and p99 2,366.0 ms, and 1,654 of 2,400 requests returned HTTP 503 (`too many concurrent PromQL queries`). During the index build's 40 QPS run, its page-index cache recorded 24,387 hits and 13 misses.

### 3M series (up to 2.25M series per node including replicas)

| Query | Baseline, 2 QPS | Index, 40 QPS |
| --- | ---: | ---: |
| `metric_sum` | 968.7 / 1,021.1 | 61.9 / 65.8 |
| `one_series` | 877.6 / 953.8 | 4.6 / 5.6 |
| `rate_by_instance` | 1,007.1 / 1,089.4 | 103.3 / 108.3 |
| `rate_pushdown` | 1,034.2 / 1,086.8 | 105.9 / 111.8 |
| `regex_set` | 886.8 / 947.0 | 5.2 / 6.5 |
| `range_rate` | 994.4 / 1,061.4 | 97.6 / 100.9 |
| `series_api` | 898.1 / 940.7 | 4.9 / 6.3 |
| **Overall** | **968.5 / 1,086.8** (120 × 200) | **61.9 / 108.1** (2,400 × 200) |

From 1M to 3M series, the p99 of the three selective queries grew from 4.2–5.4 ms to 5.6–6.5 ms. The four aggregations select three times as many series, and their p99 grew 2.6–3.9 times. They now scale with the series they read rather than with the tablet size.

**Answers**: for each query, the canonical answer hash was identical across all runs on the same data: the baseline at 2 and 40 QPS and the index build at 40 and 160 QPS for 1M, and both binaries for 3M.

## 4. Write Path, Memory and Startup

**Ingest A/B**: three alternating pairs on the same 1M corpus, each into fresh data directories.

| Binary | Acked samples/s | Write p99 (ms) | Settle (s) | Peak RSS, sum of 3 nodes (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 575,589 / 557,670 / 576,735 | 652.4 / 646.1 / 643.0 | 115.2 / 114.2 / 120.3 | 8,012 / 8,013 / 8,410 |
| Index | 574,912 / 564,071 / 581,104 | 649.9 / 639.0 / 645.3 | 119.3 / 120.5 / 120.4 | 8,674 / 7,754 / 9,083 |

- Throughput and write p99 did not change. Peak ingest RSS varied by up to 1.3 GiB between runs of the same binary, and the ranges overlap.
- **Index heap**: 28.0 MiB for 750,487 series (39 B/series) and 94.1 MiB for 2,250,792 series (44 B/series) on node 1.
- **Peak RSS of an unloaded restart at 1M**: 520–522 / 341–345 / 313–321 MiB for the baseline and 534–535 / 355–358 / 327–328 MiB for the index build over six starts each, about 14 MiB more per node.
- **Startup**: the index is rebuilt from the catalog on every start. At 1M series, `/-/ready` on all nodes took 1.72 / 1.73 / 1.72 s for the baseline and 2.02 / 1.93 / 2.04 s for the index build (three alternating starts, 20 ms polling). At 3M series it took 5.1 s and 6.1 s (one start each, 0.5 s polling). This is about 0.3–0.45 µs per series per node.

## 5. Limits and Follow-Ups

- **10M series not measured on this host.** The 3M ingest peaked at 4,762 / 4,323 / 2,855 MiB RSS and pushed the 48 GiB laptop into swap. Steady state after restart was 1,469 / 958 / 852 MiB. A linear extrapolation puts a 10M ingest at roughly 25–40 GiB across the three processes, so this run needs a dedicated host with at least 64 GiB.
- The index lives in memory and only grows. This matches the series directory, which does not remove series today. Series removal or churn-driven garbage collection will need an index rebuild or compaction.
- Unfiltered discovery (`/api/v1/labels`, `/api/v1/label/<name>/values`) and selections without a positive matcher still scan the time indexes.
- The page-index cache budget is fixed at 64 MiB.
- In one of the six ingest runs (the second index run), 192 writes received transient `HTTP 503 primary lease renewal denied` responses in the first 30 ms after `/-/ready` returned 200 on all nodes. All of them succeeded on retry. This is a bootstrap readiness gap on a fresh cluster with an empty index, and it is tracked separately.

## 6. Artifacts

Receipts are in the local run directory `<bench-dir>` (`w1m/`, `w3m/`, `w1m-*/ingest.json`).

| Artifact | SHA-256 |
| --- | --- |
| 1M corpus `payloads.bin` | `ae071348131f36cab45f9ad320b5f0cfd94d9f7b60a2c470271eabb79003f38a` |
| 3M corpus `payloads.bin` | `8b271bbc8c434dcd3958f169b96168e56bd58ffa04ec5a2f582e6f5fc35b7772` |
| Baseline `hourwing` (macOS arm64 release) | `0ad935c29a76db324fc6b47c61133cac86508e9744000ebc5d9a8b8f73f1fb31` |
| Index `hourwing` (macOS arm64 release) | `587f96470933343a029f735e6640053deededb180abddaf934c6ea413cab4b26` |
| `hourwing-loadgen` | `585bcf66463845c6371a24eebb86c25b473ae2b9e337ab7e0ece593cc85f3aa6` |

Canonical answer hashes (first 12 hex digits):

| Query | 1M | 3M |
| --- | --- | --- |
| `metric_sum` | `c5c3f326feac` | `81fbc31f5ec3` |
| `one_series` | `79dac800a12f` | `4d0dc52d578f` |
| `rate_by_instance` | `d1c774e1b2c9` | `0426cbf087fc` |
| `rate_pushdown` | `68767204c12a` | `c28a22b7410d` |
| `regex_set` | `a99117b378ca` | `74465fb548c3` |
| `range_rate` | `465e63b60097` | `afe727be9b97` |
| `series_api` | `24085aefb63f` | `470d0cecc614` |
