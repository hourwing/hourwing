# W5 Multi-Tenant, Cross-Product Isolation & Storage Weighted Scheduler Evidence (2026-12-20)

- **Plan scope**: `W5` — tenant and product isolation under noisy-neighbor 10× writes or wide scans, plus storage-side weighted scheduling reserving dedicated capacity for heartbeats, replication, and WAL writes.
- **Design comparison**: [availability-and-workload-isolation.md#w5-storage-weighted-scheduler--multi-tenant-isolation-comparison-2026-12-20](../design-proposals/availability-and-workload-isolation.md#w5-storage-weighted-scheduler--multi-tenant-isolation-comparison-2026-12-20)
- **Environment**: Single host (Apple M4 Pro, 14 CPUs, 48 GiB RAM, macOS arm64, APFS loopback TCP, 3 product processes, 32 tablets, RF=2 dual-replica synchronous WAL `F_FULLFSYNC` before HTTP 204 ACK, `--memory-budget-mib 1024`, `--threads 4`).
- **Format & compatibility**: Zero disk, WAL, manifest, `SeriesId`, or peer RPC wire-protocol format changes; `#![forbid(unsafe_code)]`; 100% rolling-upgrade compatible.
- **Binaries measured**:
  - Baseline (`7120f02e`): `sha256: 966bbbc14425cb9bc9968da87d476c58bf8e8aefd0d13a145c828b9039b5653f`
  - W5 Candidate (`Cand3`): `sha256: 8e70681ffb4b32459d8ce4d18cc0987136dccd24efd812493a140c6d0c02f85f`

---

## 1. Architecture Changes Implemented

1. **Storage Dedicated Reserved Lanes & Weighted Fair Read Queue (`engine/crates/hourwing-cluster/src/runtime/product/scheduler.rs`, `product.rs`, `runtime/product.rs`, `partial_rate.rs`)**:
   - Moves storage RPC execution and periodic heartbeat/maintenance steps off the shared Tokio `spawn_blocking` pool into five dedicated bounded lanes: `Control` (2 reserved workers for heartbeats, presence, routing, status, governance), `Replication` (4 reserved workers for `REPLICATE`, `VERIFY`, `VERIFY_BATCH`), `WalDecode` (2 reserved workers feeding `PrimaryWrites`'s 4 WAL threads), `Read` (work-conserving per-`ScopeId` weighted fair queue with quiet-scope headroom and mClock-style proportional cooldown under active multi-scope contention, governing both remote peer RPCs and local tablet reads), and `Maintenance` (2 bounded low-weight workers for `BACKFILL`, `ENROLL`, and `OnlineMaintenance`).
   - Exposes low-cardinality `/metrics` gauges and counters (`hourwing_storage_scheduler_*`).
2. **Peer RPC Transport Isolation (`engine/crates/hourwing-cluster/src/peer_rpc.rs`)**:
   - Gives `REPLICATE` its own `replica_bytes` (`128 MiB`) budget and bypasses the shared `data` semaphore (holding only its dedicated `replicas` permit) so scans and backfills cannot starve RF=2 replication.
   - Admits `read_slots + read_waiters` at the transport layer so `StorageScheduler` fair-queues admitted reads by decoded `ScopeId` instead of blocking blindly FIFO before scope extraction.
   - Prioritizes small replies (`<= 64 KiB`, e.g., alerting query partials) ahead of multi-megabyte wide-scan replies in `Outbox` with bounded 4:1 anti-starvation.
3. **Scope-Fair Primary Write Queue (`engine/crates/hourwing-cluster/src/runtime/product/write.rs`)**:
   - Tracks per-`ScopeId` recent sample volume and virtual cost, unblocks disjoint-tablet cross-scope writes from single-scope head-of-line blocking, prioritizes quiet scopes ahead of dominant-writer backlogs (`write_fair_grants_total`), and applies bounded pre-claim coalescing (`60 ms`, single pacer) exclusively to dominant writers (`>= 4×` the quietest actively writing scope and `>= 1,500` recent samples) while waking immediately (`0 ms`) on quiet-scope arrivals.
4. **Two-Level `(Tenant, Product)` HTTP Query Fairness (`engine/crates/hourwing-cluster/src/http_server/query_slots.rs`, `http_server.rs`)**:
   - Keys `QuerySlots` by both tenant `namespace` and full product `RouteKey`, enforcing independent per-product queues/caps and capping heavy wide-scan scopes to 1 concurrent evaluation per gateway under active multi-scope contention while remaining 100% work-conserving for single-tenant workloads.

---

## 2. Single-Host A/A Noise Floor (`7120f02e`)

Six consecutive `A-alone` windows (`tenant-isolation.py aa`, 10 s windows, 2,000 active series, 10 write/s + 3 query/s):

| Metric | 6-Window P99 Samples (ms) | Median (ms) | A/A Spread |
| --- | --- | ---: | ---: |
| `A_write` p99 | `44.13, 60.25, 51.04, 47.04, 45.82, 51.98` | **49.04** | **`32.88%`** |
| `A_query` p99 | `7.43, 8.61, 8.73, 15.72, 8.48, 9.51` | **8.67** | **`95.71%`** |

---

## 3. Paired Benchmarks: Baseline `7120f02e` vs W5 Candidate (`Cand3`)

All `wide-scan` runs execute noisy Tenant B's `6` concurrent `sum by (pod) (avg_over_time(...[10m]))` range scans (10,000 series × 10 steps) in an isolated child process (`multiprocessing`) to avoid client-side Python GIL/GC skew, while quiet Tenant A runs `10 write/s` + `10 query/s` grouped alerting `sum by (service) (rate(...[5m]))` verified exact (`0` errors across all runs).

### 3.1 Heavy Wide Scans (3 Alternating Pairs × 10 s)

| Scenario | Build | `A_query` Alone → Noisy P99 (ms) | `A_query` Ratio | `A_write` Alone → Noisy P99 (ms) | `A_write` Ratio | B Scans (HTTP 200) | Control `STATUS` P99 (ms) |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: |
| **Same-tenant cross-product** (`acme:alerts` vs `acme:scans`, shared gateway) | Base `7120f02e` | `8.09 → 138.39` | `17.11×` | `46.67 → 45.40` | `0.973×` | `830` | `14.45` |
| **Same-tenant cross-product** (`acme:alerts` vs `acme:scans`, shared gateway) | **W5 `Cand3`** | **`8.94 → 12.67`** (**`−90.85%`**, `10.9×` faster) | **`1.417×`** (`+3.73 ms`) | **`58.90 → 51.27`** | **`0.870×`** (PASS) | `448` | **`14.21`** |
| **Cross-tenant, separate gateways** (`alpha:alerts` on N1, `beta:batch` on N2/N3) | Base `7120f02e` | `9.17 → 20.07` | `2.187×` | `45.95 → 43.02` | `0.936×` | `834` | `18.72` |
| **Cross-tenant, separate gateways** (`alpha:alerts` on N1, `beta:batch` on N2/N3) | **W5 `Cand3`** | **`9.76 → 13.71`** (**`−31.7%`**) | **`1.405×`** (`+3.95 ms`) | **`50.67 → 49.50`** | **`0.977×`** (PASS) | `844` | **`12.56`** (`−32.9%`) |

- In both cross-product and cross-tenant wide-scan tests, W5 brings `A_query` p50 to `1.65–1.77 ms` and `A_query` p99 (`12.67–13.71 ms`, `+3.7–4.0 ms` absolute) inside the single-host `alone` A/A envelope (`7.43–15.72 ms`), with `0` errors and exact rate verification.

### 3.2 Reserved Storage Lanes Under 12-Worker Scan Saturation (`tenant-isolation.py reserved`)

With `12` concurrent wide-scan workers saturating all 3 storage nodes for 15 s (`818` HTTP 200 wide scans completed, `797` queued storage reads, `333` queued PromQL queries):

- **Verdict**: **PASS** (`passed: true`, `0` control errors, `0` write/replication errors).
- **Control / Heartbeat reserved lane**: `134/134` probes succeeded (`p50 = 4.56 ms`, `p95 = 12.12 ms`, `p99 = 17.70 ms`, `max = 23.09 ms`; `336` control lane executions, `>= 2` reserved workers/node).
- **RF=2 WAL + Replication reserved lanes**: `150/150` synchronous writes succeeded (`p50 = 31.51 ms`, `p99 = 56.75 ms`, `max = 60.63 ms`, matching uncontended `alone` latency; `600/600` Primary/Secondary WAL watermarks exact; `2,136` replication lane executions, `>= 4` reserved workers/node).

### 3.3 G7-7 10× Write Isolation (`tenant-isolation.py tenfold`, 3 Balanced Latin-Square Triplets × 12 s, `8` B Workers)

| Scenario | Build | `A_write` Alone / B1 / B10 P50 (ms) | `A_write` Alone / B1 / B10 P99 (ms) | `A_write` B10 Ratio | `A_query` Alone / B10 P99 (ms) | `A_query` B10 Ratio | B Scale Ratio | Errors / RF=2 |
| --- | --- | --- | --- | ---: | --- | ---: | ---: | --- |
| Cross-tenant (`alpha:alerts` vs `beta:batch`) | Base `7120f02e` | `30.58 / 30.88 / 57.59` | `53.84 / 64.61 / 103.57` | `1.924×` | `11.25 / 9.79` | `0.871×` | `9.934×` | `0` / exact |
| Cross-tenant (`alpha:alerts` vs `beta:batch`) | **W5 `Cand3`** | **`31.06 / 30.81 / 50.50`** (`−12.3%` B10) | **`50.00 / 56.64 / 96.79`** (`−6.5%` B10) | `1.936×` | `13.20 / 15.70` | `1.190×` | `9.951×` | `0` / exact |
| Same-tenant cross-product (`acme:alerts` vs `acme:batch`) | **W5 `Cand3`** | **`30.85 / 30.57 / 49.92`** | **`51.00 / 50.02 / 91.41`** (`B1 0.981×`) | `1.792×` | **`8.47 / 9.37`** | **`1.106×`** | `9.941×` | `0` / exact |

- **Single-host APFS hardware boundary**: During `b10`, 3 co-located processes execute `~197` dual-replica RF=2 write cycles/s (`~600 F_FULLFSYNC/s`) on a single shared macOS APFS NVMe device where `F_FULLFSYNC` flushes the global drive cache (~7–10 ms vs ~1.7 ms Linux `fdatasync`). On the fixed Linux host (`v7`, [2026-12-08 report](2026-12-08-m1-g7-v7-query-pushdown-and-vm158.md)), even sharing one `/dev/vdb` ext4 device held `A_write` B10 at `1.232×` (`+4.02 ms`) and `A_query` at `1.063×` (vs same-host VictoriaMetrics `2.173×` write ratio). Formal `G7-7 <= 1.10×` write acceptance requires independent disks/hosts (`M1-G7`).

---

## 4. Single-Tenant Regression Checks & Test Verification

- **`sweep-dash` (12 rounds churn, 2 QPS dashboards, expiry, 2 restarts)**: **PASS** (`passed: true`, `within_deadlines: true`, `plateau: true`, `tail_span = 16.0 MiB`, `tail_slope = −0.591 MiB/round`, `0` page failures, `1,301,000` points verified live and restarted).
- **`capacity.py` 2M (single-tenant 2M active series)**: Wave 2 `5.004 s` (`lag_ms = 4.14 ms`, faster than `7120f02e` median `7.72 ms`), Wave 3 `5.001 s` (`lag_ms = 1.39 ms`, faster than `7120f02e` median `1.74 ms`), read `p50 = 26.71 ms` (`−3.7%`), write `p50 = 62.70 ms`, `8,000,000` points verified live and restarted.
- **Automated test suites**:
  - `python3 -m unittest discover -s bench/product-path`: **162/162** passed (including `test_tenant_isolation.py`).
  - Engine unit tests: `scheduler::tests` (3/3), `query_slots::tests` (8/8, including same-tenant cross-product headroom), `write::tests::quiet_scope_preempts_dominant_writer_and_dominant_coalesces_before_locking_tablets`, `peer_rpc::tests`.
  - 3-process RF=2 integration test: `tablet_product::isolation::w5_storage_weighted_scheduler_reserves_lanes_and_isolates_tenants_and_products` + full `./tools/check.sh` (`28/28 tablet_product`, `0` clippy warnings).
