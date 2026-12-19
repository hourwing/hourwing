# W3 Distributed Alerting Pushdown, Mixed-Load Protection & Churn Freshness Evidence (2026-12-20)

Single-host loopback RF=2 verification of `W3` distributed query execution (`W3(a)`–`W3(e)`), comparing Hourwing `W3` storage pushdown (`72bd7033`) against pre-W3 Hourwing (`8d8dd6b8`), ordinary raw reads, and VictoriaMetrics `v1.158.0-cluster`.

- **Machine-readable receipt**: [`2026-12-20-w3-churn-alerts.json`](2026-12-20-w3-churn-alerts.json)
- **Benchmark harness**: [`bench/product-path/churn-alerts.py`](../../bench/product-path/churn-alerts.py) (+ [`test_churn_alerts.py`](../../bench/product-path/test_churn_alerts.py), 156/156 Python tests passing)
- **Design record**: [`docs/design-proposals/distributed-query-execution.md#w3-design-comparison-2026-12-19`](../design-proposals/distributed-query-execution.md#w3-design-comparison-2026-12-19)
- **Scope note**: Single-host Apple M4 Pro (14 CPU, 48 GiB RAM, loopback 3-node RF=2). Formal gate sign-off belongs to an independent verification session; multi-host G7/G8 verification remains out of scope for `v0.1`.

## Binaries & Durability Disclosure

| Component | Commit / Version | SHA-256 | Write Durability Semantics |
| --- | --- | --- | --- |
| Hourwing `W3` | `72bd7033` | `d26f2fe089c5bc408aaf75740c9e73c3fb5836829369917d8f660a511511f7cc` | RF=2 synchronous dual-replica WAL `fsync` + monotonic read watermark before HTTP 204 ACK |
| Hourwing pre-W3 (`s2`) | `8d8dd6b8` | `0529b928c6de9b9327cffa69dda2b161b4bb257d240a46cb7bfdb1638091b72f` | RF=2 synchronous dual-replica WAL `fsync` + monotonic read watermark before HTTP 204 ACK |
| VictoriaMetrics | `v1.158.0-cluster` | `cb8892542adc9b91f97a199be42585d8b6dbcd69866ddfd505fbee495ee92cb8` (`vmstorage-prod`) | RF=2 asynchronous memory ACK (`vminsert` -> `vmstorage` memory buffer; background flush, no `/internal/force_flush` during live cycles) |

> Durability asymmetry applies to every Hourwing vs VictoriaMetrics comparison below: Hourwing acknowledges HTTP 204 only after both replicas durably sync the WAL and publish the committed watermark, whereas VictoriaMetrics acknowledges HTTP 204 in memory before background flush makes rows searchable.

---

## 1. W3(a) Cross-Node Peer Read Body Bytes (3 Rounds)

Cluster: 3 nodes, 16 tablets (`route_key_shared_k=16`), 14,000 series (`6,000` counter + `4,000` classic `_bucket` + `4,000` gauge) × 10 scrapes = 140,000 samples. All body bytes include `partial + raw + verify` (including any discarded work). All results verified to `< 1e-5` relative tolerance against the independent client `AlertLedger`.

- **Overall instant cross-node body bytes (60 queries/round)**: `482,400 B` (`W3`) vs `52,127,390 B` (ordinary raw control) = **`-99.07%`** (`108.1×` reduction; 3/3 rounds identical); vs pre-W3 `8d8dd6b8` unmodified queries (`44,669,420 B`) = **`-98.92%`** (`92.6×` reduction).
- **W3(a) exit bar (`≥ 80%` reduction)**: **PASS (3/3 rounds, every query `-96.96%` to `-99.43%`)**.

| Query | `W3` Bytes/Q | Ordinary Bytes/Q | Pre-W3 (`s2`) Bytes/Q | Reduction vs Ordinary | `W3` P50 / P99 (ms) | Ordinary P50 / P99 (ms) | A/A P50 Spread | RPC 33 Batches / 10 Q |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Q1_rate_multi` (`sum by (service,status) (rate(...[5m]))`) | `7,733` | `1,214,982` | `1,214,982` | **`-99.36%`** | `4.06 / 4.58` | `13.83 / 15.41` | `25.45%` | `20` |
| `Q2_increase_multi` (`sum by (service,status) (increase(...[5m]))`) | `7,741` | `1,214,982` | `1,214,982` | **`-99.36%`** | `2.96 / 3.22` | `12.35 / 13.42` | `12.05%` | `20` |
| `Q3_hist_p99` (`histogram_quantile(0.99, sum by (le,service) (rate(..._bucket[5m])))`) | `11,189` | `807,870` | `807,870` | **`-98.61%`** | `2.67 / 2.98` | `13.99 / 15.74` | `5.63%` | `20` |
| `Q4_hist_inc_p95` (`round(histogram_quantile(0.95, sum by (le,service) (increase(...)))*1000,1)`) | `11,197` | `807,870` | `807,870` | **`-98.61%`** | `2.59 / 3.01` | `13.49 / 17.05` | `10.39%` | `20` |
| `Q5_count_inst` (`count by (service,status) (..._total{env="prod"})`) | `6,133` | `416,991` | `416,991` | **`-98.53%`** | `2.70 / 2.92` | `8.28 / 8.86` | `3.60%` | `20` |
| `Q6_max_window` (`max by (service) (max_over_time(...[5m]))`) | `4,247` | `750,044` | `4,247` | **`-99.43%`** | `2.17 / 2.32` | `8.25 / 9.08` | `6.68%` | `20` |
| `Q1_rate_range` (4-step range) | `14,459` | `1,214,982` | — | **`-98.81%`** | `3.34 / —` | `13.62 / —` | — | `10 / 5 Q` |
| `Q3_hist_range` (4-step range) | `24,539` | `807,870` | — | **`-96.96%`** | `2.82 / —` | `27.57 / —` | — | `10 / 5 Q` |

---

## 2. W3(b) Saturated Mixed-Load Write Protection (3 Alternating Pairs × 2 Query Intensities)

Cluster: 3 nodes, 16 tablets, 6 sustained concurrent Remote Write workers (`18 s` window, RF=2 sync WAL `fsync`), alternating `write_only`-first and `mixed_pushdown`-first across pairs, with exact equal completed query work between `mixed_pushdown` and `mixed_ordinary` (`Q1_rate_multi`, `Q3_hist_p99`, `Q5_count_inst`, `Q6_max_window`).

- **W3(b) exit bar (`≤ 5%` write throughput drop at equal completed query work)**: **PASS (6/6 pairs across both intensities)**.

| Workload (3 alternating pairs each) | Write-Only Control Median (samples/s, A/A spread) | `W3` Pushdown Median (samples/s) | `W3` Write Drop (per-pair / median) | Ordinary Write Drop (per-pair / median) | `W3` Query P50 / P99 (ms) | Ordinary Query P50 / P99 (ms) | `W3` vs Ordinary Peer Bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 query worker (`32` equal queries / 18s) | `532,364.9` (`3.03%`) | `535,839.4` | `-3.56% / -0.79% / +1.68%` (**`-0.79%`**) | `+2.45% / -0.89% / +0.85%` (`+0.85%`) | `2.96 / 9.80` | `11.07 / 26.30` | `234,416 B` vs `25,519,192 B` (`-99.08%`) |
| 4 query workers (`128` equal queries / 18s) | `545,322.5` (`0.72%`) | `541,079.7` | `+0.83% / -0.41% / +0.78%` (**`+0.78%`**) | `+1.03% / -2.14% / +1.38%` (`+1.03%`) | `2.87 / 6.35` | `11.79 / 22.25` | `937,664 B` vs `102,076,756 B` (`-99.08%`) |

Under 4 concurrent query workers (`128` completed queries during `545k samples/s` sustained writes), `W3` pushdown kept write P50/P99 at `2.12 / 2.83 ms` (vs write-only `2.11 / 2.69 ms`), cut query P50 by `4.1×` (`2.87 ms` vs `11.79 ms`) and P99 by `3.5×` (`6.35 ms` vs `22.25 ms`), and cut cross-node body bytes by `99.08%` (`0.89 MiB` vs `97.35 MiB`).

---

## 3. W3(d) Live Churn Alerting Correctness, Freshness & Deadline Hit Rate (3 Alternating H/O/V Pairs)

Workload: 6 warmup scrapes + 20 live advancing alerting cycles (`period = 1000 ms`, event time advancing `+15 s`/cycle with moving `[5m]` window), continuously writing directly to the **queried** metrics (`alert_requests_total`, `alert_latency_bucket`, `alert_cpu_temp`) with `20%` series churn every cycle (`20,000` distinct series per run) and periodic counter resets, verified against the independent `AlertLedger`.

| Engine / Path | Durability Mode | Wrong / Missing (60 cycles) | Stale First Reads (per pair) | Freshness ACK->Visible P50 / P99 (ms, 3-pair median) | 3-Alert Eval P50 / P99 (ms, 3-pair median) | Write Batch P50 (ms) | Deadline Hit (`≤ 1000 ms`) | Peer Body Bytes / Cycle |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Hourwing `W3` pushdown** (`72bd7033`) | `rf2_sync_wal_fsync` | **`0 / 0`** | **`0 / 0 / 0`** | **`3.37 / 6.07`** | **`9.97 / 16.53`** | `454.96` | **`100.0%`** (`60/60`) | **`23,160 B`** (`120` RPC 33 batches) |
| Hourwing ordinary (`8d8dd6b8`) | `rf2_sync_wal_fsync` | `0 / 0` | `0 / 0 / 0` | `11.13 / 19.91` | `37.39 / 57.58` | `468.51` | `100.0%` (`60/60`) | `1,541,569 B` (`0` batches) |
| VictoriaMetrics `v1.158.0-cluster` | `rf2_async_memory_ack` | `0 / 0` | `20 / 20 / 20` | `3,921.85 / 7,650.89` | `3,950.17 / 7,659.86` | `32.61` | `0.0%` (`0/60`) | n/a |

Notes:
- **Hourwing `W3` vs Hourwing ordinary**: `3.3×` faster freshness P50 (`3.37 ms` vs `11.13 ms`), `3.7×` faster full 3-alert evaluation P50 (`9.97 ms` vs `37.39 ms`), and **`-98.50%`** fewer cross-node body bytes/cycle (`23,160 B` vs `1,541,569 B`), with `0` wrong answers and `0` missing updates.
- **Hourwing `W3` vs VictoriaMetrics `v1.158.0`**: VictoriaMetrics's async memory write ACK is faster (`32.61 ms` vs Hourwing's `454.96 ms` sync dual-replica `fsync` for 4,000 samples across 10 batches), but without calling `/internal/force_flush`, every VictoriaMetrics cycle (`60/60`) was stale on the first read after ACK with median `3,921.85 ms` (`P99 7,650.89 ms`) ACK-to-visible delay (`0%` hit rate at a 1 s alerting deadline). In addition, VictoriaMetrics MetricsQL `rate()` differed by up to `3.68×` relative to Prometheus 3.16 extrapolated `rate()` on newly churned series (`hist_p95` diff `0.0`), while Hourwing matched PromQL 3.16 to `< 1e-6`.

---

## 4. W3(c) & W3(e) Coverage, Mixed-Version Compatibility & Multi-Tenant Isolation

- **Workspace checks (`./tools/check.sh`)**: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings`, and `cargo test --workspace --locked` all passed (`26/26` `tablet_product` including `storage_pushdown_covers_alerting_counters_histograms_and_instant_selectors`, `265/265` `hourwing-cluster`, `hourwing-promql` `window_reuse` 9/9).
- **Mixed-version rolling compatibility (`compat`)**: **PASS** (`12/12` forward `W3` coordinator + `s2` peers, `12/12` reverse `s2` coordinator + `W3` peers = `24/24` ledger-verified queries). New `W3` shapes cleanly fell back whole-query to ordinary raw reads (`43,676 B` on `Q1_rate_multi`) when peers were `s2`, while legacy `Q6_max_window` stayed pushed (`storage_window=1`).
- **Multi-tenant fair queuing & active disconnect cancellation (`isolation`)**: **PASS**. Under a 24-query heavy flood from tenant `noisy` (`256 MiB` memory budget), `noisy` received `8` HTTP `429` rejections (`hourwing_promql_tenant_rejections_total = 8`), while tenant `quiet` completed `8/8` alerting queries `200 OK` with exact ledger parity (`P50 483.47 ms`, `P99 954.24 ms`). Mid-flight TCP disconnect triggered cooperative cancellation (`hourwing_promql_cancelled_total = 2`), `hourwing_memory_query_retained_bytes = 0`, and `/metrics` leaked zero tenant strings.
