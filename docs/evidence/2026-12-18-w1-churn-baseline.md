# Single-host W1a and W1d churn baseline (2026-12-18)

The December 18 baseline completed 66 W1d runs and the separate 10M-series audit on a single 48 GiB Apple Silicon host with zero errors and no swap growth. The [December 19 rerun](#2026-12-19-formal-3-pair-alternating-hv-b1ab1b-re-baseline-on-8d8dd6b8) repeated B1 and B2 on `8d8dd6b8`. All 24 rerun receipts completed. **W1d remains open.**

| Portal measurement | Workload and result | Receipt in the [JSON](2026-12-18-w1-churn-baseline.json) |
| --- | --- | --- |
| 10M active series | Three RF=2 cluster processes, two points per series. Steady RSS totalled 2.10 GiB. Process peaks summed to 4.21 GiB. All 20M points matched before and after restart. | `w1a_verified` |
| 10× retired history | 200k active series, 200k → 2M retired. Hourwing steady storage RSS grew 12.10% on the same day and 14.46% across days, above the 10% limit. VictoriaMetrics grew 156.28% and 152.05%. | `rebaseline_8d8dd6b8.compare` |
| New series/s | Both engines met all eight 15-second deadlines in each of three runs at 80,000 new series/s. This was the highest rate tested. | `b3["48"]` |

See the [reproduction guide](../../bench/product-path/README.md#reading-the-published-measurements) for the commands and aggregation method. The audit measured a short, two-point series workload. [Sustained churn](../../bench/product-path/churn.md) and independent-host testing require separate runs.

> **Contract asymmetry (applies to every Hourwing vs VictoriaMetrics table below).** Hourwing synchronously `fsync`s both replicas' WALs before returning HTTP 204. VictoriaMetrics `v1.158.0-cluster` acknowledges asynchronously in memory/OS buffers. macOS has no Linux `cgroup v2` hard memory cap or `/proc` `RssAnon`/`RssFile` split; both `--memory-budget-mib` and `-memory.allowedBytes` are soft targets. The default release build compiles `tikv-jemallocator` with `config.stats: false`, so per-bin allocator counters are unavailable here; `footprint` returned empty without root, so RSS uses `ps` and process-exit `ru_maxrss`.

## 2026-12-20 portal evidence review

This offline review checked 31 original receipts against the portal and the compact JSON. It preserves the measurements from December 18–19. The stricter harness has only had small functional tests.

- **W1a.** Summing the three nodes gives 2.1048 GiB at the last rung. Summing each process's lifetime peak gives 4.2081 GiB. All four query digests agree across restart. The receipts report 20M points checked on each pass. The original export rows were unavailable for another check of identities and array lengths.
- **B1 and B2.** All 12 paired growth percentages match the storage RSS byte totals in the 24 receipts. Each active replay acknowledged 8M samples. All 86,400 measured HTTP responses succeeded. Hourwing matched 132 of 132 pairs of first-result digests across both temperatures and window types. The old tool retained only the first digest per query. VM's 60 Q3 digest pairs differed. Its fixed-window snapshots agreed within 1e-12 between scales. The maximum cross-engine Q3 difference was 5.59%. The moving Q3 snapshots and subsequent response bodies were unavailable.
- **B3.** Six receipts record the 80,000/s offered load. Hourwing's slowest measured batches took 9.494, 9.697 and 9.566 seconds. All three runs met eight 15-second deadlines. Each run sampled 1,000 anchor and 1,000 churn series. The old receipts lack per-batch acknowledgement counters and observed replica totals. The 12,025,000 distinct series count comes from the configured workload. Treat the historical scorecard below as a record of the original checks.

## Scorecard against the frozen v0.1 specification

This table describes the **December 18 baseline**. The December 19 rerun below updates B1 and B2 only.

See the [frozen single-host churn specification](../design-proposals/high-cardinality.md#frozen-single-host-churn-benchmarks-2026-12-17), the [harness](../../bench/product-path/churn-bench.py), and the [compact receipt JSON](2026-12-18-w1-churn-baseline.json).

| Benchmark | Bar | Observed result (Hourwing vs VM) | Status |
| --- | --- | --- | --- |
| **W1a** (10M ladder) | Ingest, query, point-by-point live & restart verify, publish per-node RSS | `10,000,000` exact active series (`20,000,000` RF=2 indexed, `300,000,000` label entries); steady `2,155.3 MiB`, fresh peak `4,309.1 MiB`, restart ready `27.24 s` (`1,314.8 MiB`, restart peak `2,027.8 MiB`); **20,000,000/20,000,000** points verified live (`230.5 s`) and post-restart (`255.4 s`); 4/4 queries SHA-256 identical (`841 s` total, `0 MiB` swap) | **Pass** |
| **B1a** (same-day 10× RSS) | HW `≤ +10%` and `≤ VM` | Steady `+12.36%` (`2,108 → 2,380 B/act`) vs VM `+150.88%` (`9,248 → 22,975 B/act`); peak `+33.16%` | **Fail self-bar** (beats VM >10×; 2.4 pp over `≤10%`) |
| **B1b** (multi-day 10× RSS) | HW `≤ +10%` and `≤ VM` | Steady `+14.54%` (`2,139 → 2,422 B/act`) vs VM `+144.96%` (`9,062 → 22,129 B/act`); peak `+33.19%` | **Fail self-bar** (beats VM ~10×; 4.5 pp over `≤10%`) |
| **B2** (fixed-window P99, 10×) | HW `≤ +10%` and `≤ VM` | Same-day cold `Q1 +14.9%`, `Q2 +53.7%`, `Q3 +67.9%` (VM `+74.8% / +15.8% / +23.9%`); multi-day cold `Q1 +11.1%`, `Q2 +19.3%`, `Q3 +16.9%` (VM `-60.4% / -10.2% / -13.9%`). Absolute `Q2/Q3` remains faster than VM | **Fail** (primary optimization target for `W1c`) |
| **B3** (new-series rate) | Highest `3/3` rung `≥ VM` | Both cleared `3/3` through `T=48` (`80,000 new series/s`, `12,025,000` unique); HW peak `2,912.1 MiB` (`max_wave 9.57 s < 15 s`), VM storage peak `20,903.1 MiB` (`all 22,234.5 MiB`, `max_wave 2.29 s`) | **Pass** (tied at the highest tested rate of 80k/s) |

## Environment and binary hashes

- Host: `Mac16,7` (Apple Silicon, 14 CPUs, 48 GiB RAM, `51,539,607,552` B), `macOS 26.6.2 (25G83)`, `ulimit -n 1048575`, `398 GiB` free disk at start (`396 GiB` at end), fresh reboot with background apps and local VM stopped (`34.7 GiB` non-cache available at W1d start, `31.3 GiB` at W1a start; `0.00 MiB` swap throughout).
- Repository commit for all 66 W1d runs: `33d3d0796eb1fd2e07a693d4901857348eb16258` (W1a used the exact same release binaries plus the `route_key_shared_k = min(tablets, 32)` harness fix matching `capacity.py`).
- `hourwing` SHA-256: `ba1efce256ae9cf9cf8ee6ec27cd6636f569acb412ec0dfa87700bbfdf106293`
- `hourwing-loadgen` SHA-256: `1eaf9b3511bbe6f8755525c36eb315ff84d867d698702b2967e62082486ff509`
- VictoriaMetrics `v1.158.0-cluster` (`darwin-arm64`) tarball SHA-256: `9a1750c9353acdf0e4a24bd39f1b2647de1f290045ba80b96ae14da8e962d58d` (`vmstorage-prod` `cb889254…`, `vminsert-prod` `184cb822…`, `vmselect-prod` `91132443…`).

## A/A noise floor (Hourwing `1×`, `n = 3`)

Each `1×` case ran 3 consecutive times on a shared deterministic corpus with `--cold-b2`. Spread is `(max − min) / median`. All three runs (warm and cold) produced identical query SHA-256 digests (`0` errors).

| Case | Metric | Median | Runs | Spread |
| --- | --- | ---: | --- | ---: |
| `B1a 1×` | RSS steady (B/active) | `2,285.65` | `2,213.48, 2,285.65, 2,299.00` | `3.74%` |
| `B1a 1×` | RSS net steady (B/active) | `1,906.20` | `1,830.99, 1,906.20, 1,917.67` | `4.55%` |
| `B1a 1×` | RSS peak (B/active) | `2,539.60` | `2,496.10, 2,581.22, 2,539.60` | `3.35%` |
| `B1a 1×` | Warm `Q1 / Q2 / Q3` P99 (ms) | `6.43 / 34.22 / 34.80` | see JSON | `15.62% / 4.01% / 4.50%` |
| `B1a 1×` | Cold `Q1 / Q2 / Q3` P99 (ms) | `6.22 / 34.01 / 34.74` | see JSON | `0.64% / 0.65% / 1.08%` |
| `B1b 1×` | RSS steady (B/active) | `2,150.15` | `2,127.22, 2,150.15, 2,230.19` | `4.79%` |
| `B1b 1×` | RSS net steady (B/active) | `1,768.41` | `1,747.44, 1,768.41, 1,846.80` | `5.62%` |
| `B1b 1×` | RSS peak (B/active) | `2,564.92` | `2,564.92, 2,459.89, 2,601.78` | `5.53%` |
| `B1b 1×` | Warm `Q1 / Q2 / Q3` P99 (ms) | `6.35 / 33.86 / 34.69` | see JSON | `2.21% / 2.06% / 0.51%` |
| `B1b 1×` | Cold `Q1 / Q2 / Q3` P99 (ms) | `6.21 / 33.83 / 34.59` | see JSON | `1.42% / 0.88% / 0.71%` |

## W1a: 10M ascending active-series ladder (verified live and after restart)

Topology: 3 processes, 64 tablets, RF=2, `route_key_shared_k = {"large": 32}`, `--memory-budget-mib 8192`, `--rate 200000`, empty-cluster RSS `79.1 MiB`, total elapsed `841 s` (`ae02a545`, same release binaries as W1d, started at `15.7 GiB` non-cache available RAM during light daytime use; finished with `0.00 MiB` swap and `pressure_level = 1`). Every rung matched exact `active_series`.

| Active series | Steady RSS sum (MiB) | Per-node RSS 1 / 2 / 3 (MiB) | Accounted (MiB) | Unaccounted (MiB) | Disk alloc (MiB) | Step time (s) |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `1,000,000` | `647.1` | `222.0 / 232.5 / 192.6` | `82.9` | `564.2` | `44.9` | `44.8` |
| `2,000,000` | `948.2` | `279.0 / 350.5 / 318.8` | `179.7` | `768.6` | `145.5` | `45.7` |
| `4,000,000` | `1,465.6` | `471.2 / 526.5 / 467.8` | `525.6` | `940.0` | `393.0` | `55.1` |
| `6,000,000` | `1,448.1` | `522.5 / 496.8 / 428.9` | `581.9` | `866.2` | `632.8` | `59.2` |
| `8,000,000` | `2,451.2` | `895.8 / 921.4 / 634.0` | `2,168.6` | `282.6` | `874.5` | `54.2` |
| `10,000,000` | **`2,155.3`** | `593.7 / 723.1 / 838.5` | `1,499.0` | `656.3` | `1,112.6` | `59.2` |

- **Peak RSS & repeatability:** Fresh-cluster lifetime peak `ru_maxrss` across all 3 nodes (including exporting all 20M points): **`4,309.1 MiB`** (`1,598.7 / 1,493.0 / 1,217.3 MiB`, `451.8 B/active`); steady `2,155.3 MiB` (`226.0 B/active`). Matches the earlier quiet-host partial run (`31.3 GiB` available, retained as `w1a_ingest_and_settle` in the receipt JSON: `2,149.5 MiB` steady, `4,363.1 MiB` peak) within `0.3%` steady and `1.2%` peak.
- **Full verification & restart:**
  - `verify_live`: **`20,000,000 / 20,000,000`** points verified via 1,000 `/api/v1/export` slices (`≤10,000` series/slice, checking every label, timestamp, and `splitmix64` value) in **`230.48 s`**.
  - Full cluster restart: ready in **`27.24 s`**; RSS immediately after restart **`1,314.8 MiB`** (`444.1 / 438.1 / 432.6 MiB`, `137.9 B/active`).
  - Representative queries (4 scoped queries under the `16 MiB` `PROMQL_MAX_LABEL_BYTES` budget, covering oldest `cycle_id="0"` and newest `cycle_id="9"`): **4/4 byte-identical SHA-256** between live and post-restart (`count_g0_first_inst0` and `count_g0_last_inst0` both hashed to `a312c454…`).
  - `verify_restart`: **`20,000,000 / 20,000,000`** points verified again in **`255.41 s`**; restart lifetime peak `ru_maxrss` **`2,027.8 MiB`** (`686.5 / 658.4 / 683.0 MiB`, `212.6 B/active`).
- **At `10M`:** `hourwing_label_index_series = 20,000,000` (exact RF=2), `hourwing_label_index_entries = 300,000,000` (15 labels), `hourwing_identity_directory_paged_series = 18,632,394` (`93.2%` paged), `hourwing_identity_allocator_paged_series = 9,198,767` (`92.0%` paged), `hourwing_label_index_paged_series = 17,286,342` (`86.4%` paged), `l0_parts = 0`, `compact_staging_rows = 0`, `l1_parts = 173`.
- **Accounted heap breakdown at `10M` (`1,499.0 MiB`):** `identity_heap_buffer` `574.6 MiB`, `identity_unpaged` `471.2 MiB`, `series_bounds_heap` `248.8 MiB`, `retry_ledger` `97.7 MiB`, `label_index_heap` `61.5 MiB`, `identity_filter` `28.8 MiB`, `identity_shared_filter` `10.6 MiB`, `identity_overlay_payload` `4.6 MiB`, `identity_slot_patch` `1.2 MiB`.
- **Disk at `10M`:** `1,112.6 MiB` (`catalog 1,041.8 MiB`, `parts 70.3 MiB`, `control_plane 0.4 MiB`, `wal 0.0 MiB`). Cumulative `hourwing_identity_seal_written_bytes_total` reached **`10,284.9 MiB` (`10.0 GiB`)** (`~9.9×` write amplification relative to final `catalog` bytes).
- **Note on the earlier partial run:** the first 10M run (`w1a_ingest_and_settle`) stopped after rung 10 settle because unscoped `count(avalanche_gauge_metric_mmmmm_0_0)` selected `500,000` series and triggered Hourwing's HTTP 422 `query selected labels exceed 16 MiB` (`cost_limit`) guard; `ae02a545` scoped those queries and batched `/api/v1/export` to `≤10,000` series/slice.

## B1a and B1b: 10× retired history RSS and disk (`H, V, V, H, H, V`)

Fixed active set `A = 200,000`. Each pair generated a fresh deterministic `1×` and `10×` corpus sharing exact `active_tip_ms` (`--anchor-from`) so `active` stayed inside Hourwing's 2 h window. All 24 runs passed `verify_active` (`1,000/1,000`); all 12 Hourwing runs reported exact `active_series = 200,000`.

| Mode & Engine | Metric | `1×` median `[p1, p2, p3]` | `10×` median `[p1, p2, p3]` | Paired delta median `[p1, p2, p3]` |
| --- | --- | --- | --- | --- |
| **B1a Hourwing** | RSS steady (B/act) | `2,108.3` `[2,108.3, 2,246.5, 2,100.3]` | `2,380.4` `[2,368.9, 2,380.4, 2,645.1]` | **`+12.36%`** `[+12.36, +5.96, +25.94]` |
| **B1a Hourwing** | RSS net steady (B/act) | `1,725.7` `[1,725.7, 1,864.1, 1,720.2]` | `1,996.7` `[1,988.4, 1,996.7, 2,263.6]` | `+15.22%` `[+15.22, +7.11, +31.59]` |
| **B1a Hourwing** | RSS peak (B/act) | `2,574.4` `[2,574.4, 2,551.3, 2,636.8]` | `3,511.3` `[3,396.4, 3,567.9, 3,511.3]` | `+33.16%` `[+31.93, +39.85, +33.16]` |
| **B1a Hourwing** | Disk alloc (MiB) | `57.0` (`catalog 41.1, parts 15.8`) | `334.8` (`catalog 301.6, parts 33.1`) | `+487.3%` |
| **B1a VM** | RSS steady (B/act) | `9,247.7` `[9,247.7, 9,449.9, 9,113.6]` | `22,975.3` `[23,309.0, 22,975.3, 22,864.0]` | `+150.88%` `[+152.05, +143.13, +150.88]` |
| **B1a VM** | RSS net steady (B/act) | `8,920.7` `[8,920.7, 9,120.8, 8,785.6]` | `22,650.2` `[22,983.0, 22,650.2, 22,535.1]` | `+156.50%` `[+157.64, +148.34, +156.50]` |
| **B1a VM** | All-PIDs RSS (MiB) | `2,022.1` | `4,677.3` | — |
| **B1a VM** | Disk alloc (MiB) | `81.2` (`index 47.5, data 33.2`) | `388.1` (`index 322.5, data 65.3`) | `+378.1%` |
| **B1b Hourwing** | RSS steady (B/act) | `2,139.0` `[2,227.2, 2,114.4, 2,139.0]` | `2,421.8` `[2,384.6, 2,421.8, 2,613.1]` | **`+14.54%`** `[+7.07, +14.54, +22.16]` |
| **B1b Hourwing** | RSS net steady (B/act) | `1,756.1` `[1,846.0, 1,736.5, 1,756.1]` | `2,043.0` `[2,000.0, 2,043.0, 2,232.9]` | `+17.65%` `[+8.34, +17.65, +27.15]` |
| **B1b Hourwing** | RSS peak (B/act) | `2,596.9` `[2,596.9, 2,472.4, 2,667.2]` | `3,522.6` `[3,384.8, 3,522.6, 3,552.3]` | `+33.19%` `[+30.34, +42.47, +33.19]` |
| **B1b Hourwing** | Disk alloc (MiB) | `52.2` (`catalog 36.1, parts 15.8`) | `334.2` (`catalog 299.7, parts 34.5`) | `+540.9%` |
| **B1b VM** | RSS steady (B/act) | `9,062.1` `[9,033.8, 9,064.5, 9,062.1]` | `22,129.2` `[22,129.2, 22,087.0, 22,548.2]` | `+144.96%` `[+144.96, +143.67, +148.82]` |
| **B1b VM** | RSS net steady (B/act) | `8,733.6` `[8,706.0, 8,736.9, 8,733.6]` | `21,802.3` `[21,802.3, 21,762.4, 22,221.6]` | `+150.43%` `[+150.43, +149.09, +154.44]` |
| **B1b VM** | All-PIDs RSS (MiB) | `1,979.3` | `4,507.1` | — |
| **B1b VM** | Disk alloc (MiB) | `81.3` (`index 48.8, data 33.4`) | `367.5` (`index 303.0, data 64.5`) | `+352.2%` |

- **VM attribution caveat:** Under `-memory.allowedBytes=4096MiB` (`12 GiB` across 3 storage nodes), VM's `go_memstats_heap_alloc_bytes` grew modestly (`536.9 → 775.1 MiB` B1a, `591.0 → 669.2 MiB` B1b). Most of VM's `+2.2–2.6 GiB` RSS growth came from off-heap `vm_cache_size_bytes{type="storage/tsid"}` expanding from `499.8 MB` to `2,706.8 MB` (B1a) / `2,722.2 MB` (B1b) inside its configured `4 GiB/node` cache ceiling.
- **Hourwing attribution (`p1` before B2):** Both engines recorded the exact same RF=2 series counts (`800,000` at `1×`, `4,400,000` at `10×`). In Hourwing, `B1a` steady RSS rose `+49.7 MiB` (`402.1 → 451.8 MiB`) and `B1b` rose `+30.0 MiB` (`424.8 → 454.8 MiB`). The largest single contributor was **`hourwing_storage_retry_ledger_charge_bytes`: `21.5 → 39.1 MiB` (`+17.6 MiB`)**—35% of `B1a` and 59% of `B1b` steady growth—retaining idempotency records from retired write batches. Remaining growth: `identity_filter + shared_filter` `+10.3 MiB`, `identity_heap_buffer + overlay` `+6.5 MiB`, `series_bounds_heap` `+2.5 MiB`, `label_index_heap` `+0.5 MiB` (essentially flat). `hourwing_identity_seal_written_bytes_total` reached `2,426 MiB` (`B1a 10×`) / `2,491 MiB` (`B1b 10×`) for `~300 MiB` final catalog (`~8×` write amplification).

## B2: Fixed-window and moving-window query latency (`20 QPS`)

All 24 runs recorded `0` errors. Hourwing `1×` vs `10×` (warm and cold) had **byte-identical SHA-256 digests** on all 6 pairs (`digest_mismatches = []`). `Q1` and `Q2` were byte-identical between Hourwing and VM on all 6 pairs. VM `1×` vs `10×` on `Q3` differed by `2.78e-16` to `5.48e-16` relative error (parallel float summation order). Cross-engine `Q3` differed by exactly `0.0559` (`5.59%`) on all 12 checks due to MetricsQL's prior-sample `rate()` boundary semantics on a 5-minute window.

| Mode & Pass | Query | Hourwing P99 `1× → 10×` (ms) | HW paired delta `[p1, p2, p3]` | VM P99 `1× → 10×` (ms) | VM paired delta `[p1, p2, p3]` |
| --- | --- | ---: | --- | ---: | --- |
| `B1a` warm | `Q1` | `6.48 → 7.29` | `+11.36%` `[+11.4, +12.4, +8.8]` | `11.42 → 19.03` | `+73.40%` `[+76.6, +44.0, +73.4]` |
| `B1a` warm | `Q2` | `34.20 → 52.78` | **`+53.34%`** `[+61.0, +53.3, +37.2]` | `56.57 → 65.95` | `+18.53%` `[+18.5, +13.8, +24.2]` |
| `B1a` warm | `Q3` | `35.04 → 58.68` | **`+67.54%`** `[+67.5, +53.4, +68.6]` | `67.61 → 78.22` | `+12.71%` `[+9.9, +27.2, +12.7]` |
| `B1a` cold | `Q1` | `6.16 → 7.12` | `+14.86%` `[+17.1, +14.9, +14.8]` | `11.38 → 19.05` | `+74.83%` `[+86.2, +67.4, +74.8]` |
| `B1a` cold | `Q2` | `34.26 → 52.78` | **`+53.74%`** `[+62.6, +53.7, +37.7]` | `53.38 → 65.59` | `+15.82%` `[+11.7, +33.6, +15.8]` |
| `B1a` cold | `Q3` | `34.74 → 58.22` | **`+67.94%`** `[+67.9, +64.1, +69.3]` | `64.73 → 80.21` | `+23.91%` `[+12.4, +24.8, +23.9]` |
| `B1b` warm | `Q1` | `6.50 → 7.02` | `+7.38%` `[+7.3, +7.4, +9.3]` | `8.91 → 4.28` | `-59.34%` `[-59.3, -11.6, -65.6]` |
| `B1b` warm | `Q2` | `33.82 → 40.99` | **`+21.21%`** `[+21.4, +14.2, +21.2]` | `52.41 → 48.62` | `-7.23%` `[-7.2, -0.2, -11.5]` |
| `B1b` warm | `Q3` | `34.92 → 40.92` | **`+17.17%`** `[+17.2, +13.3, +18.5]` | `62.42 → 55.53` | `-16.07%` `[-19.8, +7.6, -16.1]` |
| `B1b` cold | `Q1` | `6.23 → 6.92` | `+11.13%` `[+8.6, +14.1, +11.1]` | `8.76 → 4.29` | `-60.40%` `[-60.4, -6.9, -61.8]` |
| `B1b` cold | `Q2` | `34.00 → 40.65` | **`+19.31%`** `[+19.3, +14.4, +19.8]` | `53.96 → 48.45` | `-10.20%` `[-10.2, -6.9, -12.5]` |
| `B1b` cold | `Q3` | `34.54 → 40.54` | **`+16.93%`** `[+16.9, +13.7, +19.6]` | `66.31 → 55.59` | `-13.90%` `[-22.8, -10.8, -13.9]` |

Moving-window worst-of-4 P99 followed the same pattern (cold: `B1a` `Q2 +78.3%`, `Q3 +79.0%`; `B1b` `Q2 +24.3%`, `Q3 +19.9%`; full values in JSON).

**Why `B1a` degraded `+53–68%` while `B1b` degraded `+17–21%`:**
- Cross-peer read traffic (`hourwing_peer_read_body_bytes_total`: `179.3 MB` partial, `59.7 MB` raw) and `hourwing_window_plans_total{placement="storage"}` (`868`) were **exact `1.00×`** between `1×` and `10×` (`0` declines). `hourwing_part_pages_cache_hits_total` was `1.01×` (`B1a`) / `0.86×` (`B1b`).
- In `B1a`, retired same-day waves compacted into the same L1 part buckets as active data (`l1_parts` `119 → 131` vs `119 → 204` in `B1b`).
- During the 90 s read-only `B2` warm pass, `hourwing_identity_released_bytes_total` (logical `PageFile` image lengths retired via `unpin()`, which on macOS re-maps the private descriptor in [`pages.rs`](../../engine/crates/hourwing-faultfs/src/pages.rs#L170-L220)) jumped **`26.6 GB → 123.5 GB` (`4.64×`)** in `B1a` vs **`25.6 GB → 67.2 GB` (`2.63×`)** in `B1b`. Combined with the unbucketed paged label index (`19.8 → 158.1 MiB`) and packed `series_bounds` (`13.5 → 67.3 MiB`), per-query mapping retire/re-fault and retired-series filtering dominate the `+18–23 ms` jump.

## B3: Sustainable new-series rate (`8 × 15 s` measured + `2` warm-up, `+25k` anchor)

Medians across `3/3` alternating runs (`--verify-samples 1000` on both anchor and churn; all 36 runs passed with `0` late periods and `1,000/1,000` verified series on both).

| `T` | New series/s | Total unique | HW max wave (s) | HW drain (s) | HW peak RSS (MiB) | VM max wave (s) | VM drain (s) | VM storage peak (MiB) | VM all peak (MiB) | Pass |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `3` | `5,000` | `775,000` | `0.65` | `17.22` | `917.0` | `0.15` | `6.48` | `3,558.2` | `4,518.0` | `3/3` both |
| `6` | `10,000` | `1,525,000` | `1.27` | `16.23` | `990.5` | `0.19` | `7.24` | `6,350.6` | `7,540.6` | `3/3` both |
| `12` | `20,000` | `3,025,000` | `2.47` | `17.18` | `1,334.8` | `0.45` | `7.36` | `12,076.4` | `13,290.6` | `3/3` both |
| `24` | `40,000` | `6,025,000` | `4.80` | `17.21` | `1,932.0` | `1.48` | `8.27` | `14,673.7` | `16,091.1` | `3/3` both |
| `36` | `60,000` | `9,025,000` | `7.24` | `15.17` | `2,501.1` | `1.75` | `9.68` | `20,131.8` | `21,526.0` | `3/3` both |
| `48` | `80,000` | `12,025,000` | `9.57` | `16.19` | `2,912.1` | `2.29` | `15.59` | `20,903.1` | `22,234.5` | `3/3` both |

- At `T=48` (`r1`), Hourwing's per-wave RSS stayed on a flat plateau across all 10 waves (`1,464 → 2,227 → 2,713 → 2,658 → 2,427 → 2,416 → 2,508 → 2,634 → 2,709 → 2,744 MiB`) and per-wave write duration stayed flat (`9.19–9.52 s`, leaving `5.4 s` slack under the `15 s` deadline, with synchronous dual-replica WAL `fsync`). VM's storage RSS rose to `20,073 MiB` (`20.4 GiB` lifetime peak across 3 `vmstorage` nodes, `1.7×` its `3 × 4 GiB` soft `-memory.allowedBytes` target), with one `T=48` trial taking `32.64 s` to drain.

## Source-level root causes and follow-up priorities (evidence-backed)

1. **`SeriesTimeIndex` eager `Drop -> unpin()` thrashing (`B2` #1):** [`online.rs`](../../engine/crates/hourwing-tablet-store/src/store_pool/online.rs#L403-L406) caps `resident_index_limit = max(active * 128, 16 MiB)`, so [`store_pool/bounds.rs`](../../engine/crates/hourwing-tablet-store/src/store_pool/bounds.rs#L118-L120) budgets `4 MiB/node` for `SeriesTimeIndex`, paging most of `B1 10×`'s `67.3 MiB` packed bounds into shared `PageFile`s. Every `SeriesCursor::l1()` pins via `file.as_ref()` and [`Pin::drop`](../../engine/crates/hourwing-tablet-contract/src/parts/bounds.rs#L597-L625) unconditionally calls `file.unpin()` (which re-maps the entire descriptor on macOS), driving `hourwing_identity_released_bytes_total` to `123.5 GB` (`4.64×`) in 90 s. Unlike `label_index`, `bounds` does not defer eviction to `trim_clean_pages_while`, nor does it use `PageFile::copy_at` positional reads.
2. **`ScopeTierClassifier` has zero production callers (`B2` #2):** [`observe_scope_window`](../../engine/crates/hourwing-tablet-store/src/store_pool.rs#L5272-L5274) is never called outside tests, leaving every scope permanently in `ScopeTier::Small` ([`t_max_ms = 7 days`](../../engine/crates/hourwing-tablet-store/src/compaction.rs#L130-L152) instead of `1 day` or `2 hours`). Thus `B1a`'s 5-hour retired waves compact into the same L1 part as active data (`l1_parts 119 → 131`), while `B1b`'s 10-day waves only split because `10 d > 7 d` (`119 → 204`).
3. **Unbucketed `LabelIndex::Pages` (`B2` #3):** [`Pages::append_candidates`](../../engine/crates/hourwing-tablet-contract/src/label_index/pages.rs#L360-L406) stores no `[min_ts, max_ts]` metadata per `Image` and scans every retired generation (`19.8 → 158.1 MiB`), expanding retired IDs before probing `SeriesTimeIndex` (explaining `B1b`'s `+17–21%` growth even across separate L1 parts).
4. **`RetryLedger` 10-minute TTL and `trim_clean_pages_while` threshold (`B1` RSS):** [`DEFAULT_RETRY_LEDGER_TTL_MS`](../../engine/crates/hourwing-tablet-contract/src/retry_ledger.rs#L14-L20) is `600,000 ms` (10 min wall-clock contract D6/M6, `80 B/entry`, `8 MiB/tablet`). `B1 1×` (`4,400 × 64 × 80 B = 21.48 MiB`) vs `10×` (`8,000 × 64 × 80 B = 39.06 MiB`, `+17.58 MiB`) matches the observed delta to the byte because accelerated prefill finishes in `~160 s < 600 s`. Excluding `retry_ledger`, `B1a` steady RSS median delta drops to **`+8.44%`** (`≤10%`) and `B1b` drops to **`+10.76%`**. Separately, [`trim_clean_pages_while`](../../engine/crates/hourwing-tablet-store/src/store_pool/online.rs#L503-L506) reads unclipped `pool.config.label_cache_bytes` (`512 / 4 = 128 MiB/node`, `384 MiB` total) instead of `self.residency()`, matching `identity_touched_bytes = 305–343 MiB`. Do not shrink the D6/M6 `RetryLedger` TTL contract constant.
5. **Catalog seal write amplification (`8–10×`):** `2,426 MiB` written for `301.6 MiB` catalog (`B1a 10×`) and `10,284.9 MiB` (`10.0 GiB`) for `1,041.8 MiB` (`W1a 10M`); revisit multi-level identity/label compaction in `W1b/W1c`.

## 2026-12-18 – 2026-12-19: `w1c-opt` follow-up (Step 1 reverted, Step 2 kept)

Two isolated candidate changes were tested on the same frozen `B1a`/`B1b` + `B2` (`--cold-b2`) workload in single interleaved Hourwing-only pairs (`base-1x → cand-1x → base-10x → cand-10x` on shared corpora) during active daytime host use, against the pre-edit baseline binary (`31ac6a84`, SHA-256 `ba1efce2…`). All 12 runs passed with `22/22` SHA-256 query-result parity across `1×`, `10×`, `base`, and `cand`. No disk, WAL, manifest, `SeriesId`, or `RetryLedger` TTL (`600,000 ms`) contract was changed.

### Step 1 — Lazy `SeriesTimeIndex` `unpin()` (**reverted**)

- **Change tested (`hourwing-s1`, SHA-256 `0b9acf86…`):** Removed unconditional `PageFile::unpin()` from `SeriesTimeIndex` `Pin::drop` and deferred eviction to `OnlineMaintenance::trim_clean_pages_while`.
- **Paired `B1b` result:** `hourwing_identity_released_bytes_total` dropped by **`99.9%`** during warm `B2` (`81,876 → 64 MiB`) and **`99.7%`** during cold `B2` (`51,188 → 144 MiB`), and `active_phase_peak` dropped `634.9 → 592.4 MiB` (`-6.7%`). However, `10×` `B2` fixed P99 improved only **`-1.0%` to `-7.5%`** (below the `≥ 10%` keep bar), while `10×` steady RSS regressed **`+14.96%`** (`460.6 → 529.5 MiB`, pushing `1×→10×` steady RSS from `+10.79%` to **`+28.29%`**, or `+25.35%` ex `retry_ledger`, exceeding the `≤ 5%` regression guard) because `~61 MiB` of paged bounds stayed resident below `trim_clean_pages_while`'s `128 MiB/node` target.
- **Verdict:** **Reverted.** Cross-run attribution showed `Q2` latency tracked `l1_parts` (number of retired waves merged into the active L1 part) far more strongly than `unpin()` churn: `l1=215 → 37.2 ms`, `l1=186 → 45.2 ms`, `l1=131 → 53.7 ms`, because merging retired waves into the active L1 part bloats `48 KiB` zstd data-page decompression across all 4,096 slots.

### Step 2 — Per-`(tablet, scope)` base-window `W` and `ScopeTierClassifier` wiring (**kept**)

- **Root cause fixed:** In [`compaction.rs`](../../engine/crates/hourwing-tablet-store/src/compaction.rs), when `mean_window_active_series_w(scope)` was `None`, L1 merge planning fell back to `avg_part_series`, for which any two disjoint parts `(A, B)` satisfy `(A + B) / ((A + B) / 2) = 2.0 ≤ a_max`, allowing churn waves to snowball into one L1 part indefinitely. Meanwhile, `ScopeTierClassifier` is node/scope-wide while L1 merge union `U` is per-tablet.
- **Change (`hourwing-s2`, SHA-256 `0529b928…`):**
  1. Unified planner and executor budget resolution in [`resolve_merge_budget`](../../engine/crates/hourwing-tablet-store/src/compaction.rs); online maintenance compares per-tablet `U` strictly against that `(tablet, scope)`'s own `15 min` base-window cardinality `W` (`TabletScopeWindows`, capped at 8 buckets and 4,096 tablet-scope entries) and conservatively caps `a_max_bps` to `1.0×` on restart until a base-window L1 part is observed so disjoint compacted parts never re-merge across restart.
  2. Multi-wave `L0 → L1` splits/folds cap the split span to `15 min` once `W` is observed while preserving single-L0 `T_max` semantics for single-series wide-span writes.
  3. Wired `product.cardinality.active_series_by_scope()` into [`OnlineMaintenance::observe_active_scopes`](../../engine/crates/hourwing-tablet-store/src/store_pool/online.rs) from [`product.rs`](../../engine/crates/hourwing-cluster/src/runtime/product.rs) (`ScopeTierTracker`: live upgrades within the current 2 h window, downgrades only on completed 2 h window rollovers).

| Paired check (`1× → 10×`, `--cold-b2`) | `B1b` `base` | `B1b` `s2` | `B1b` `10×` (`s2` vs `base`) | `B1a` `base` | `B1a` `s2` | `B1a` `10×` (`s2` vs `base`) |
| --- | --- | --- | --- | --- | --- | --- |
| `l1_parts` (settled → post-restart) | `121 → 187` (`187`) | `121 → 364` (`362`) | isolated waves | `121 → 143` (`143`) | `116 → 251` (`251`) | isolated waves |
| Steady RSS (`MiB`, `1×→10×`) | `391.0 → 481.1` (`+23.02%`) | `403.5 → 449.0` (`+11.28%`) | **`-6.66%`** | `427.6 → 470.6` (`+10.08%`) | `423.3 → 473.7` (`+11.92%`) | `+0.66%` |
| Steady RSS ex `retry_ledger` (`1×→10×`) | `369.6 → 442.0` (`+19.61%`) | `382.0 → 410.0` (**`+7.31%`**) | **`-7.25%`** | `406.1 → 431.6` (`+6.28%`) | `401.8 → 434.7` (**`+8.19%`**) | `+0.72%` |
| Disk (`MiB`) | `50.8 → 322.6` | `51.4 → 310.1` | **`-3.9%`** | `52.1 → 320.8` | `56.9 → 320.2` | `-0.2%` |
| `bounds_created` (`MiB`, `10×`) | `593.9` | `495.1` | **`-16.6%`** | `572.3` | `506.8` | **`-11.4%`** |
| `released_bytes` warm `B2` (`MiB`, `10×`) | `78,132` | `43,077` | **`-44.9%`** | `102,949` | `54,988` | **`-46.6%`** |
| Warm fixed `Q1` P99 (`ms`) | `6.16 → 6.66` (`+8.2%`) | `5.97 → 6.25` (**`+4.7%`**) | `-6.1%` | `7.71 → 18.19` (`+136.0%`) | `7.97 → 8.49` (**`+6.5%`**) | **`-53.4%`** |
| Warm fixed `Q2` P99 (`ms`) | `34.76 → 44.97` (`+29.4%`) | `33.49 → 32.52` (**`-2.9%`**) | **`-27.7%`** | `32.70 → 63.51` (`+94.2%`) | `34.66 → 36.07` (**`+4.1%`**) | **`-43.2%`** |
| Warm fixed `Q3` P99 (`ms`) | `40.26 → 53.47` (`+32.8%`) | `39.68 → 34.29` (**`-13.6%`**) | **`-35.9%`** | `34.94 → 79.60` (`+127.8%`) | `36.93 → 38.12` (**`+3.2%`**) | **`-52.1%`** |
| Cold fixed `Q1` P99 (`ms`) | `5.36 → 5.76` (`+7.6%`) | `5.72 → 99.78`\* (`p50 4.56→4.92`) | daytime spike\* | `7.92 → 9.87` (`+24.6%`) | `7.82 → 7.90` (**`+1.1%`**) | **`-20.0%`** |
| Cold fixed `Q2` P99 (`ms`) | `33.70 → 47.44` (`+40.8%`) | `33.40 → 107.84`\* (`p50 30.79→30.93`) | daytime spike\* | `32.66 → 59.67` (`+82.7%`) | `32.44 → 35.56` (**`+9.7%`**) | **`-40.4%`** |
| Cold fixed `Q3` P99 (`ms`) | `34.71 → 52.33` (`+50.8%`) | `39.32 → 159.80`\* (`p50 32.14→31.91`) | daytime spike\* | `34.53 → 66.39` (`+92.3%`) | `36.80 → 38.50` (**`+4.6%`**) | **`-42.0%`** |
| Cold fixed `svc50` `Q2 / Q3` (`ms`) | `29.52→39.84` / `30.60→44.55` | `28.56→28.57` / `29.74→29.50` | **`-28.3%` / `-33.8%`** | `28.95→51.53` / `31.04→56.57` | `28.44→31.79` / `30.56→33.74` | **`-38.3%` / `-40.4%`** |

- \*Daytime host-activity disclosure: these single-pair validation runs executed while the workstation was in normal daytime use. `B1b` `s2-10x` cold fixed hit one host scheduling stall (`max_schedule_lag_ms = 14.5 ms`; `p90` remained `Q1 5.71 / Q2 32.29 / Q3 35.43 ms`, and the immediately following `cold moving` pass at `lag = 3.0 ms` ran `Q2_m0 p99 = 28.55 ms`, `Q3_m0 p99 = 31.64 ms` vs `base` `41.78 / 48.11 ms`); similar daytime spikes occurred on `B1b` `base-10x` warm moving (`190 / 144 ms`), `B1b` `s2-1x` cold moving (`106 / 71 ms`), and `B1a` `s2-10x` moving (`Q3_m0 p50 = 34.92 / p90 = 35.68 / p99 = 122.23 ms` at `lag = 9.2 ms` vs `base p50 = 58.46 / p90 = 60.29 ms`). `B1a` `s2-10x` warm fixed and cold fixed both ran cleanly at `lag = 3.0 ms`, putting all six `Q1/Q2/Q3` fixed P99 growths inside `1.1%–9.7%` (below both the `≤ 10%` bar and VM's baseline `+74.8% / +15.8% / +23.9%`).
- **Why `trim_clean_pages_while` (`residency()`) was not added in this round:** In `B1b` `s2` `1×→10×` (`+45.5 MiB` total), `+17.58 MiB` is contractual 10 min `retry_ledger` TTL, `+8.11 MiB` is identity filters, `+7.29 MiB` is identity heap buffers, and `+1.69 MiB` is bounds/label heap — leaving only `~10.8 MiB` (`~2.6%`, smaller than the `4.8%` A/A noise floor) in page-cache/mmap residency, where aggressively trimming `158 MiB` of `LabelIndex::Pages` risks hurting warm `B2` latency for a sub-noise RSS gain.
- **Status:** Kept in `8d8dd6b8` and tested in the three-pair rerun below.

## 2026-12-19: Formal 3-pair alternating H/V `B1a`/`B1b` re-baseline on `8d8dd6b8`

- **Candidate snapshot (`snapshot.py`):** `head = 8d8dd6b89c524a838fb96d1cc6b9d4b81873ab0a`, `tracked_changes = 0`, `untracked_present = false`, `hourwing` SHA-256 `0529b928…`, `hourwing-loadgen` SHA-256 `1eaf9b35…`, VictoriaMetrics `v1.158.0-cluster` (same verified `darwin-arm64` binaries).
- **Execution:** `24/24` runs completed (`3h34m08s`, `0` errors, `0 MiB` swap throughout, `3` alternating pairs `H,V / V,H / H,V` each for `B1a` `same-day` and `B1b` `multi-day`, all `--cold-b2` + `compare`). All 12 Hourwing `B2` passes ran cleanly with `max_schedule_lag_ms = 3.1–4.5 ms` (`0` scheduler stalls; note `B1b` pair 3 VM cold hit transient host load `19.1` / `lag = 39.2 ms`, while 3-pair medians remained stable). Compact summary appended under `"rebaseline_8d8dd6b8"` in [`2026-12-18-w1-churn-baseline.json`](2026-12-18-w1-churn-baseline.json).
- **Durability note:** Hourwing synchronously `fsync`s both replicas' WAL before HTTP 204; VictoriaMetrics acks asynchronously in memory/OS buffers.
- **Parity within Hourwing (`6/6` pairs):** Hourwing `1×` vs `10×` `max_rel_diff = 0.0` (byte-identical SHA-256 on all warm/cold queries); VM `1×` vs `10×` `Q3` `4.15e-16..5.55e-16`; cross-engine `Q1` and `Q2` matched. The maximum relative difference in `Q3` was about 5.59% because MetricsQL includes a prior sample in `rate()`.

### `B1a` (`same-day`) & `B1b` (`multi-day`) 3-pair medians (`8d8dd6b8` vs baseline `33d3d079` vs VM `v1.158.0`)

Each percentage is the median of three within-pair changes, `100 × (10× value / 1× value − 1)`. The displayed endpoints are separate medians, so dividing them can give a different percentage. The portal uses the full steady RSS, including the retry ledger.

| Metric (`1× → 10×`, 3-pair median) | `B1a` HW `33d3d079` | **`B1a` HW `8d8dd6b8`** | `B1a` VM `v1.158.0` | `B1b` HW `33d3d079` | **`B1b` HW `8d8dd6b8`** | `B1b` VM `v1.158.0` |
| --- | --- | --- | --- | --- | --- | --- |
| Steady RSS (`B/act`, growth) | `2,108→2,380` (`+12.36%`) | `2,263→2,419` (`+12.10%` `[+3.6, +15.5, +12.1]`) | `9,173→23,510` (`+156.28%`) | `2,139→2,422` (`+14.54%`) | `2,104→2,365` (`+14.46%` `[+6.3, +14.5, +18.6]`) | `8,876→22,389` (`+152.05%`) |
| Steady RSS ex `retry_ledger` | `+8.44%` | **`+8.45%`** (`[-0.4, +11.7, +8.5]`) | — | `+10.76%` | `+10.58%` (`[+2.1, +10.6, +15.0]`) | — |
| Net steady RSS (minus empty) | `+15.22%` | `+14.47%` | `+162.04%` | `+17.65%` | `+17.76%` | `+157.86%` |
| Disk (`MiB`, `1× → 10×`) | `57.0 → 334.8` | `52.1 → 323.9` | `80.8 → 387.5` | `52.2 → 334.2` | `52.0 → 339.3` | `81.0 → 370.1` |
| `l1_parts` (`1×→10×→cold`) | `119 → 131` | `112 → 254 → 254` (med) | — | `119 → 204` | `116 → 364 → 364` (med) | — |
| `released_bytes` warm `B2` (`10×`) | `117.8 GiB` (`p1`) | **`48.7 GiB`** (`-58.6%`) | — | `64.1 GiB` (`p1`) | **`34.3 GiB`** (`-46.5%`) | — |
| Warm fixed `Q1` P99 (`ms`) | `+11.4%` | **`8.70→8.98` (`+3.4%`)** | `17.59→16.79` (`+4.7%`) | `+7.4%` | **`8.97→9.12` (`-2.8%`)** | `14.89→7.85` (`-47.3%`) |
| Warm fixed `Q2` P99 (`ms`) | `+53.3%` | **`33.26→36.05` (`+8.4%`)** | `60.41→70.52` (`+14.9%`) | `+21.2%` | **`33.28→33.20` (`-0.3%`)** | `61.46→50.43` (`-14.7%`) |
| Warm fixed `Q3` P99 (`ms`) | `+67.5%` | **`35.49→38.82` (`+9.4%`)** | `74.51→84.00` (`+10.4%`) | `+17.2%` | **`36.33→35.76` (`-0.3%`)** | `72.50→62.84` (`-13.3%`) |
| Cold fixed `Q1` P99 (`ms`) | `+14.9%` | **`8.79→8.93` (`+0.1%`)** | `16.13→18.21` (`+12.5%`) | `+11.1%` | **`8.86→8.94` (`+0.3%`)** | `12.36→5.55` (`-55.1%`) |
| Cold fixed `Q2` P99 (`ms`) | `+53.7%` | **`33.33→35.84` (`+7.8%`)** | `59.77→68.66` (`+14.9%`) | `+19.3%` | **`33.44→33.23` (`-0.6%`)** | `59.33→52.33` (`-11.8%`) |
| Cold fixed `Q3` P99 (`ms`) | `+67.9%` | **`35.55→38.83` (`+9.0%`)** | `74.25→85.67` (`+11.0%`) | `+16.9%` | **`35.80→35.77` (`-0.2%`)** | `71.68→59.89` (`-16.4%`) |
| Cold moving `Q2_m / Q3_m` P99 | `+78.3% / +79.0%` | **`+9.7% / +10.0%`** (`32.3/39.1 ms`) | `-0.0% / +5.7%` (`75.1/85.2 ms`) | `+24.3% / +19.9%` | **`+7.1% / +0.2%`** (`31.7/35.2 ms`) | `-9.0% / -0.2%` (`56.6/65.4 ms`) |

- **Gate readout (pending independent verification session per workspace rules):**
  - **`B2` fixed-window queries:** The largest median increase in Hourwing P99 was 9.4% (same-day warm Q3). Cross-day Q1 at 10× was slower than VM, both warm (9.12 vs 7.85 ms) and cold (8.94 vs 5.55 ms). The receipts lack per-query candidate counts and index/part page reads. The 10% latency bound alone cannot establish the full B2 result.
  - **`B3`:** Passed `3/3` at `T=48` (`80k/s`) in the `33d3d079` baseline (not re-run; no write-path or WAL change in `8d8dd6b8`).
  - **`B1` steady RSS:** Median increases of 12.10% and 14.46% exceed the 10% limit by 2.10 and 4.46 percentage points. Subtracting the retry ledger gives 8.45% and 10.58% for diagnosis only. The comparison includes the full ten-minute retention cost.

## 2026-12-20: `S3 W1b/c` bounded old-generation probes, churn-cohesion compaction & spillable `RetryLedger`

All four volatile/planner improvements from [high-cardinality.md](../design-proposals/high-cardinality.md#w1bc-bounded-old-generation-probes-window-pruning--churn-memory-plateau-design-2026-12-20) landed with zero disk, WAL, manifest, `SeriesId`, wire, or `RetryLedger` TTL (`600,000 ms`) contract changes:

1. **Tiered LSM `LabelIndex::Pages` (`MAX_LABEL_RUNS = 6`) + multi-term ordinal intersection:** geometric compaction of sealed generations (`u16`/`u32` ordinal widening, streaming positional `copy_at` merge, reclaimed filter budget) caps old-generation probes and descriptor heap at `O(1)`.
2. **`SlotLocalBounds` zone-map pruning:** each sealed `Image` carries per-slot `[min_local, max_local]` bounds; window queries intersect against pinned `L0`/`L1` `SeriesTimeIndex` (lazily cached via `OnceLock` on `PartPages`) plus visible in-window `staging`, skipping disjoint retired images in `O(1)` while remaining 100% sound for returning old IDs and late writes.
3. **Online L1 churn-cohesion guard (`per_tablet_only`):** refuses to fuse substantial disjoint churn waves (`< 25%` overlap, exempting only pairs with `max_series < 256`) into the active tail L1 part while still coalescing older retired waves under file-count pressure (`> max_parts_per_scope`), preventing same-day retired waves from interleaving into active data pages and bounds.
4. **Spillable `RetryLedger` (`RetryLedgerPageBatch`):** spills cold chronological entries (`>= 512`, keeping `128` hot) from up to 32 tablets per maintenance turn into one shared anonymous `PageFile` queried strictly via `copy_at` behind a `~2 B/entry` Bloom filter with `O(1)` whole-segment expiry, preserving the exact `600,000 ms` TTL and `RETRY_LEDGER_ENTRY_BYTES` logical charge.

### `B1a` (`same-day`) & `B1b` (`multi-day`) 3-pair medians + paired VM `p2` check

Binary hashes: `hourwing` SHA-256 `f477c8fa…`, `hourwing-loadgen` SHA-256 `3659ffba…`, VictoriaMetrics `v1.158.0-cluster` (same `darwin-arm64` binaries as above). All 12 Hourwing runs (3 pairs × `B1a`/`B1b` × `1×`/`10×`, `--cold-b2`) and 4 paired VM `p2` runs completed with `0` errors and **`0` digest mismatches** (`max_rel_diff = 0.0` within Hourwing across all 66 checks; `churn-bench.py compare` `"errors": []` on both `B1a p2` and `B1b p2`). Compact JSON appended under `"s3_w1bc_20261220"` in [`2026-12-18-w1-churn-baseline.json`](2026-12-18-w1-churn-baseline.json).

| Metric (`1× → 10×`, 3-pair median) | `B1a` HW `8d8dd6b8` | **`B1a` HW `s3-w1bc`** | `B1a` VM (`p2` paired / Dec 19 med) | `B1b` HW `8d8dd6b8` | **`B1b` HW `s3-w1bc`** | `B1b` VM (`p2` paired / Dec 19 med) |
| --- | --- | --- | --- | --- | --- | --- |
| **Raw steady RSS** (`B/act`, growth) | `+12.10%` (`2,263→2,419`) | **`+7.06%`** (`2,005→2,147`, `[+9.68, -9.03, +7.06]`) | `+164.72%` / `+156.28%` | `+14.46%` (`2,104→2,365`) | **`-0.11%`** (`2,048→2,092`, `[+17.73, -0.11, -10.36]`) | `+137.53%` / `+152.05%` |
| **Net steady RSS** | `+14.47%` | **`+8.83%`** (`[+11.94, -11.29, +8.83]`) | — / `+162.04%` | `+17.76%` | **`-0.14%`** (`[+22.22, -0.14, -12.74]`) | — / `+157.86%` |
| `retry_ledger_paged_entries` (`10×` warm / cold) | `0` | **`493,464` / `503,808`** (`97%–98%` paged) | — | `0` | **`491,092` / `503,808`** (`96%–98%` paged) | — |
| `label_index_paged_images` (`10×` warm / cold) | unbounded | **`128` / `64`** (`2` / `1` per replica `≤ 6`) | — | unbounded | **`128` / `64`** (`2` / `1` per replica `≤ 6`) | — |
| **`candidates_examined`** (warm / cold) | unmeasured | **`0.000%` / `0.000%`** (`[0, 0, 0]` both) | — | unmeasured | **`0.000%` / `0.000%`** (`[0, 0, 0]` both) | — |
| **`part_pages_read`** (warm / cold) | unmeasured | **`+0.86%` / `+0.86%`** (`[-0.01, +0.86, +1.46]`) | — | unmeasured | **`-0.59%` / `-0.59%`** (`[-0.59, -0.35, -0.59]`) | — |
| **`label_page_probes` / `faults`** (warm) | unmeasured | **`0.000%` / `0.000%`** (`102,400/102,400` skipped) | — | unmeasured | **`0.000%` / `0.000%`** (`102,400/102,400` skipped) | — |
| **Warm fixed `Q1 / Q2 / Q3` P99** (`ms`, growth) | `+3.4% / +8.4% / +9.4%` | **`8.95 (+8.71%)` / `30.91 (+3.88%)` / `30.45 (+3.14%)`** | — / `16.79 / 70.52 / 84.00` | `-2.8% / -0.3% / -0.3%` | **`8.95 (-1.28%)` / `30.73 (+0.83%)` / `30.29 (-0.66%)`** | — / `7.85 / 50.43 / 62.84` |
| **Cold fixed `Q1 / Q2 / Q3` P99** (`ms`, growth) | `+0.1% / +7.8% / +9.0%` | **`8.77 (+1.27%)` / `31.03 (+0.75%)` / `30.72 (+1.21%)`** | `p2: 16.67 / 72.96 / 82.87` | `+0.3% / -0.6% / -0.2%` | **`8.95 (+0.26%)` / `30.76 (+0.58%)` / `30.68 (+1.44%)`** | `p2: 9.78 / 54.97 / 64.32` |

- **Paired `p2` VM comparison (`churn-bench.py compare`, `"errors": []`):** On the shared `p2` corpora, Hourwing's `10×` cold fixed P99 beat VictoriaMetrics `v1.158.0` on **all six queries** (`B1a`: `Q1 8.61 vs 16.67 ms`, `Q2 30.73 vs 72.96 ms`, `Q3 30.68 vs 82.87 ms`; `B1b`: `Q1 8.93 vs 9.78 ms`, `Q2 30.92 vs 54.97 ms`, `Q3 30.70 vs 64.32 ms`), while raw steady RSS grew `-9.03% / -0.11%` vs VM's `+164.72% / +137.53%`.
- **Single-host `W1(b)` 144-round paired churn & multi-window check:** See the [2026-12-20 update in `2026-12-13-long-history.md`](2026-12-13-long-history.md#2026-12-20-s3-w1bc-rerun-passed): `history_pair.py --block 24 --require-both-phases --check-schedule` passed (`passed: true`, `both_phases_within_band: true`, rotating hot/cold tail span `51.7 / 51.8 MiB ≤ 64 MiB` vs `89.2 MiB` baseline fail, median `~289 MiB` vs `482.95 MiB`, `0` missed deadlines, `4/4` full point/replica audits across two restarts, `label_index_paged_images = 256` = `4.0/replica ≤ 6`). Multi-2h active-window rollover plateau (4 consecutive 2h windows = 8h with fixed + rotating cohorts + reactivation) is additionally verified deterministically in `cardinality::tests::w1b_fixed_and_rotating_ids_plateau_across_four_two_hour_active_windows`; a literal 6h+6h wall-clock soak remains an independent-host / release-soak item. Final gate verdicts stay pending independent verification session per workspace policy.
