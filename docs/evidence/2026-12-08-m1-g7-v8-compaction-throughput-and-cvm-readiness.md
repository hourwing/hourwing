# M1-G7 Fixed-Host Linux `v8` Benchmark Report: Compaction CPU Reduction, Query Speedup & Pre-3-Host Hardening (2026-12-08)

## 1. Executive Summary

- **Engineering Scope & Invariants Preserved**: Without weakening RF=2 dual-replica shared WAL `fdatasync`, epoch fencing, monotonic lease verification, exact retry idempotence, Prometheus 3.16.0 PromQL compatibility, or `#![forbid(unsafe_code)]`, `v8` (`cfe1161`) refactored the background compaction/codec hot path that previously saturated 93% of 4 vCPUs in `v7` and added network/probe/drain hardening ahead of formal 3-host `M1-G7` validation.
- **Test Environment & Boundary**: Single fixed Linux host (`ext4` SSD, separate data directories per process, `12 GiB` cgroup memory cap). Three-round interleaved comparison (`stock` vs `v8` vs `VictoriaMetrics v1.158.0-cluster`, 3/3 PASS, 0 HTTP errors). Formal three-host (independent physical machines/disks), 10M-series `M1-G7` validation has not started yet.
- **2M Active-Series 4-vCPU / 12-GiB Ingest Comparison (`Hourwing v8` vs `VictoriaMetrics v1.158.0-cluster`, 3-round medians)**:
  - **60s Post-Cold-Write Avg Ingest**: **`529,467 samples/s`** (rounds: `529.5k / 530.1k / 528.4k`, spread `0.3%`, `0 / 23,892` errors) — **`+9.3%`** over `v7` (`484,267`), **`+23.2%`** over `VM v1.158.0-cluster` (`429,733`) in this 60s window, and **`3.18×`** over legacy `78e497d` (`166,467`).
  - **Trailing 30s Sub-Window Avg Ingest**: **`504,267 samples/s`** (`+8.4%` over `v7` `465,333`) — reaching **`87.7%`** of VM's async memory-ACK trailing-30s sub-window (`574,667`) while keeping synchronous dual-replica `fdatasync`.
  - **60s Write p99 Latency**: **`301.9 ms`** (round 1: `292.9 ms`) — **`91.3%` lower** than `VM v1.158.0-cluster` (`3,462.9 ms`).
  - **CPU Efficiency (60s Window)**: **`6.80 µs/sample`** — **`11.2%`** lower than `v7` (`7.66`) and **`24.9%`** lower than `VM v1.158.0-cluster` (`9.06`).
  - **2M-Series Cold Prewrite**: **`60,221 samples/s`** (`+17.1%` over VM `51,440`), cold write p99 **`2,741.6 ms`** (vs VM `6,216.0 ms`, `55.9%` lower), `0 / 1,500` errors.
  - **End-of-Window RSS (whole cluster)**: **`4.28 GiB`** (`2,298 B/series`, **`12.7%` / 0.62 GiB** less than VM `4.90 GiB`), cgroup peak `5.14–5.39 GiB`, `memory.max` events **`[0, 0, 0]`**.
- **Prefilled 5m Instant `sum()` 10× Multi-Tenant Isolation (`G7-7`, 3 vCPU / 12 GiB, `/api/v1/query`, 8 prefill slices + 9×35s, 0 errors, `exit=0`)**:
  - Query expression: `sum(hourwing_g7_v1_gauge)` via instant `GET /api/v1/query` with `latest_only` pushdown (this measures instant aggregation over 5,000 series after 5 minutes of prefilled history, not a 5-minute `query_range` scan).
  - Thread-local `ZSTD_DCtx` reuse and 48 KiB data pages lowered Tenant A median p99 from `v7` (`16.24 → 17.25 ms`) to **`12.86 → 13.79 ms`** (**`4.28×` / `4.02×`** faster than `VM v1.158.0-cluster`'s `55.08 → 55.41 ms`).
  - **10× Query Isolation**: **`1.072×`** (`+0.93 ms`, **PASS `≤ 1.10×`**; all 3 triplets strictly satisfied `B10 > A-alone`: `1.036×`, `1.004×`, `1.072×`, 9-window range `12.20–13.96 ms`).
  - **10× Write Isolation**: **`16.08 → 20.60 ms` (`1.281×`)** — exceeds the `1.10×` target on shared single disk, with substantially lower relative degradation than `VM v1.158.0-cluster` (`1.30 → 2.81 ms`, `2.173×`).
- **Distributed PromQL 3.16.0 Official Eval Corpus Audit (`cfe1161`)**: **`2,434 / 2,434` PASS (100%, 0 skipped)**, **`23,312 / 23,312`** checks, **`13 / 13`** commitment groups (`121 / 121`), **`31 / 31`** `use-start-timestamps` cases (`audit_replay.py --require-commitments` exit `0`). Zero Clippy warnings (`-D warnings`); all workspace crates pass.
- **Pre-3-Host Mixed Read/Write & Crash Recovery Preflight (`r03-v8-preflight`, 3 processes RF=2, PASS `exit=0`)**:
  - Verified `/health`, `/-/healthy`, `/-/ready`, and `/metrics` (`text/plain; version=0.0.4`).
  - Mixed writes + instant/range `rate()` + label discovery + recording-rule writeback + **24 concurrent burst PromQL queries (`24/24 PASS`, `0` HTTP 503)**.
  - Node 3 `SIGKILL` (`-9`) kept Nodes 1/2 serving majority `/-/ready` 200 and recovered on original disk in **`0.16 s`**; Node 2 graceful `SIGTERM` exited `0` and recovered on original disk in **`0.16 s`**. All **93 / 93** cross-entry ledger checks and **32 / 32** RF=2 tablet watermarks matched with **0 missing, 0 wrong, 0 duplicates**.

---

## 2. Key Optimizations & Hardening (`cfe1161`)

### 2.1 Compaction & Codec CPU Reduction (Zero Format Break, Zero Semantic Relaxation)

1. **Zstd Context/Buffer Reuse & Single-Pass CRC32C** (`hourwing-tablet-store/src/codec.rs`, `l0_part.rs`, `l1_part.rs`):
   - `build_encoded_sample_section` reuses a single `zstd::bulk::Compressor` and scratch buffers per part, avoiding ~150k `ZSTD_CCtx` allocations/min.
   - Decompression reuses thread-local `ZSTD_DECOMPRESSOR` and decodes directly into target vectors (`decode_samples_page_into`), accelerating both compaction merges and PromQL reads.
   - `crc32c_append(inner_crc, &inner_crc_bytes)` removes redundant full-page CRC32C passes while remaining bit-compatible with existing parts.
2. **Fast Zstd `-3` for Ephemeral L0 Checkpoints + 48 KiB Data Pages** (`codec.rs`, `store_pool/online.rs`):
   - Standard negative Zstd level `-3` is used only for short-lived L0 checkpoints (standard Zstd frames); compacted L1+ parts and manifests retain `zstd_level = 1`.
   - `TARGET_PAGE_RAW_BYTES` increased from `24 KiB` to `48 KiB` (within `MAX_SAMPLES_PER_PAGE = 2048`), halving frame overhead while improving compression ratio.
3. **Eliminating `O(N log S)` `BTreeMap` & Redundant Sorts/Clones** (`codec.rs`, `compaction.rs`, `store_pool/online.rs`):
   - Fast-path `is_sorted_by` check skips redundant re-sorting after merge; fallback uses `sort_unstable_by`; `series_time_bounds` and `series_bitmap` are constructed linearly per contiguous `series_id` run.
   - `dedup_samples_lww` compacts in place without extra `Vec` allocations or `TimedSample::clone()`.
4. **WAL Segment & Online Maintenance Batch Tuning** (`store_pool/online.rs`, `hourwing-cluster/src/product.rs`):
   - Production `max_wal_segment_bytes` raised from `8 MiB` to `32 MiB` (4× fewer WAL rotations and `sync_dir` calls).
   - Maintenance cadence adjusted from `500 ms` to `1000 ms`, `L0_INPUTS_PER_TABLET` `2 → 4`, `L0_SPLITS_BEFORE_L1_MERGE` `3 → 6`, reducing 60s `l1_merges` by ~48% while holding end-of-window RSS at `4.28 GiB`.

### 2.2 Pre-3-Host Hardening

1. **Separated Control vs Data Timeouts & Concurrency** (`hourwing-cluster/src/peer_rpc.rs`, `http_server.rs`):
   - `CONTROL_TIMEOUT = 4 s` (Raft/heartbeat/control plane) vs `DATA_TIMEOUT = 10 s` (replication/read/primary-write RPCs across network/cloud disks).
   - `REPLICA_CONCURRENCY` `4 → 16`, `READ_CONCURRENCY` `4 → 16`, `READ_WAITERS` `1 → 16`, HTTP `MAX_INFLIGHT_QUERIES` `8 → 32` per node.
2. **Standard Probes, Graceful Drain & Metrics** (`http_server.rs`, `runtime.rs`, `runtime/product.rs`):
   - Added `GET /-/healthy` and `GET /-/ready`, 3 s bounded `SIGTERM`/`SIGINT` HTTP graceful drain, and Prometheus `text/plain; version=0.0.4; charset=utf-8` metrics for query requests/errors, storage poison status, manifest publications, and primary write group counters.

---

## 3. 2M Active-Series 4-vCPU / 12-GiB Ingest Comparison (`stock` vs `v8` vs `VM v1.158.0-cluster`)

Three symmetric interleaved rounds (R1 `stock → v8 → vm`, R2 `v8 → vm → stock`, R3 `vm → stock → v8`), identical corpus (2M active series, `k=32`, 4k batch size, concurrency 24, 0 automatic retries, `payloads_sha256: 75351d73...`).

The [per-run measurements](2026-12-08-vm-comparison.json) include 15-second acknowledgement counts and the tenant windows from section 4. The comparison was measured on 2026-12-08. On 2026-12-16 we recomputed the rates from the recorded HTTP 204 times and corrected the process counts in the RSS labels. The measured values are unchanged.

Hourwing used three combined processes. VictoriaMetrics used three `vmstorage` processes, one `vminsert` and one `vmselect`. RSS includes all five VictoriaMetrics processes. Both systems used two copies. Hourwing acknowledged after both logs synced. A VictoriaMetrics HTTP 204 indicates acceptance by `vminsert`. The two systems had different durability guarantees at acknowledgement. The 60-second averages and the last 30 seconds give different rankings. These measurements do not cover the newer [continuous backfill workload](2026-12-16-replica-memory.md).

### 3.1 Three-Round Medians

| Metric | Hourwing Legacy (`78e497d`) | VictoriaMetrics `v1.158.0-cluster` | Hourwing `v7` (`a008ba2`) | **Hourwing `v8` (`cfe1161`)** | `v8` vs `v7` / vs `VM v1.158.0` |
| --- | ---: | ---: | ---: | ---: | --- |
| ACK semantics | RF=2 dual-disk `fdatasync` | RF=2 async memory ACK | RF=2 dual-disk `fdatasync` | **RF=2 dual-disk `fdatasync`** | Synchronous dual-disk durability |
| 60s post-cold-write avg ingest | 166,467 /s | 429,733 /s | 484,267 /s | **529,467 /s** | **`+9.3%` / `+23.2%` vs VM / `3.18×` legacy** |
| Trailing 30s sub-window avg | 166,400 /s | 574,667 /s | 465,333 /s | **504,267 /s** | **`+8.4%` / `87.7%` of VM async** |
| 60s write p99 latency | 756.5 ms | 3,462.9 ms | 309.7 ms | **301.9 ms** | **`-2.5%` / `91.3%` lower than VM** |
| 60s CPU per sample | 20.19 µs | 9.06 µs | 7.66 µs | **6.80 µs** | **`-11.2%` / `24.9%` less than VM** |
| 2M cold prewrite rate / p99 | 48,378/s · 2,782.5 ms | 51,440/s · 6,216.0 ms | 54,502/s · 3,008.5 ms | **60,221/s · 2,741.6 ms** | **`+10.5%` / `+17.1%` vs VM** |
| Cold / 60s total HTTP errors | 0 / 1,500 · 0 / 7,604 | 0 / 1,500 · 0 / 19,386 | 0 / 1,500 · 0 / 21,841 | **0 / 1,500 · 0 / 23,892** | **3/3 rounds, 0 errors** |
| Cold-end / window-end RSS (whole cluster) | 8.12 / 8.85 GiB | 4.45 / 4.90 GiB | 3.02 / 4.14 GiB | **2.98 / 4.28 GiB** | **2,298 B/series · `12.7%` less than VM** |
| cgroup peak & `memory.max` | 9.29–9.41 GiB · `[0,0,0]` | 6.41–6.50 GiB · `[0,0,0]` | 5.05–5.25 GiB · `[0,0,0]` | **5.14–5.39 GiB · `[0,0,0]`** | **0 OOM/throttle hits** |

### 3.2 Per-Round Breakdown (`one` / `two` / `three`)

| Round | Target | Cold Prewrite (rate · p99 · RSS) | 60s Avg (/s) | 4×15s Sub-Windows (k/s) | Trailing 30s (/s) | p99 (ms) | CPU (µs/pt) | End RSS / cgroup Peak | Errors |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | --- | ---: |
| R1 (`one`) | `stock` | 48,378 · 2,761 ms · 8.09 GiB | 164,733 | 162.7 / 170.4 / 169.6 / 156.3 | 162,933 | 854.1 | 20.57 | 8.86 / 9.29 GiB | 0 |
| R1 (`one`) | **`v8`** | **61,056 · 2,742 ms · 2.98 GiB** | **529,467** | **556.3 / 553.1 / 517.9 / 490.7** | **504,267** | **292.9** | **6.80** | **4.33 / 5.30 GiB** | **0** |
| R1 (`one`) | `vm 1.158` | 47,441 · 7,635 ms · 4.49 GiB | 445,800 | 169.6 / 470.9 / 575.2 / 567.5 | 571,333 | 1,672.7 | 8.67 | 4.90 / 6.47 GiB | 0 |
| R2 (`two`) | **`v8`** | **58,832 · 2,287 ms · 2.97 GiB** | **530,133** | **555.7 / 555.5 / 502.4 / 506.9** | **504,667** | **301.9** | **6.75** | **4.28 / 5.39 GiB** | **0** |
| R2 (`two`) | `vm 1.158` | 51,440 · 5,660 ms · 4.45 GiB | 429,733 | 68.0 / 485.6 / 569.9 / 595.5 | 582,667 | 4,001.0 | 9.06 | 5.03 / 6.50 GiB | 0 |
| R2 (`two`) | `stock` | 48,708 · 2,867 ms · 8.12 GiB | 170,933 | 168.5 / 182.1 / 162.7 / 170.4 | 166,533 | 756.5 | 19.51 | 8.81 / 9.37 GiB | 0 |
| R3 (`three`) | `vm 1.158` | 52,199 · 6,216 ms · 4.31 GiB | 412,067 | 44.0 / 454.9 / 540.3 / 609.1 | 574,667 | 3,462.9 | 9.41 | 4.56 / 6.41 GiB | 0 |
| R3 (`three`) | `stock` | 46,584 · 2,782 ms · 8.15 GiB | 166,467 | 164.0 / 169.1 / 169.6 / 163.2 | 166,400 | 751.5 | 20.19 | 8.85 / 9.41 GiB | 0 |
| R3 (`three`) | **`v8`** | **60,221 · 2,873 ms · 3.03 GiB** | **528,400** | **558.4 / 565.9 / 510.9 / 478.4** | **494,667** | **305.0** | **6.81** | **4.13 / 5.14 GiB** | **0** |

---

## 4. Prefilled 5m Instant `sum()` 10× Multi-Tenant Isolation (`Hourwing v8` vs `VM v1.158.0`)

| System (Prefilled 5m, `/api/v1/query`) | Semantics | Validity & Errors | `A_query` A-alone → B1 → B10 (p99 ms) | `A_query` B1 / B10 Ratio | `A_write` A-alone → B1 → B10 (p99 ms) | `A_write` B1 / B10 Ratio |
| --- | --- | --- | --- | ---: | --- | ---: |
| `VictoriaMetrics v1.158.0` | RF=2 async memory ACK | 9/9 usable · 0 err | 55.08 → 46.49 → 55.41 | 0.844× / **1.006× (PASS)** | 1.30 → 2.84 → 2.81 | 2.196× / **2.173×** |
| `Hourwing v7` (`a008ba2`) | RF=2 dual-disk `fdatasync` | 9/9 usable · 0 err | 16.24 → 15.14 → 17.25 | 0.933× / **1.063× (PASS)** | 17.34 → 20.32 → 21.36 | 1.172× / **1.232×** |
| **`Hourwing v8` (`cfe1161`)** | **RF=2 dual-disk `fdatasync`** | **9/9 usable · 0 err (`exit=0`)** | **12.86 → 12.97 → 13.79** | **1.009× / 1.072× (PASS)** | **16.08 → 18.29 → 20.60** | **1.137× / 1.281×** |

Per-window details (`Hourwing v8`, 9×35s, `A_query` 945/945, `A_write` 3,150/3,150, `B_write` 5,775/5,775 — 0 errors):
- W1 `T1.1 A-alone`: `12.20 ms` / `15.07 ms` · W2 `T1.2 B1`: `12.70 ms` / `18.14 ms` · W3 `T1.3 B10`: `12.65 ms` / `27.40 ms` (`A_query` `1.036×`)
- W4 `T2.1 B1`: `12.97 ms` / `18.82 ms` · W5 `T2.2 B10`: `13.96 ms` / `20.60 ms` · W6 `T2.3 A-alone`: `13.90 ms` / `17.36 ms` (`A_query` `1.004×`)
- W7 `T3.1 B10`: `13.79 ms` / `17.48 ms` · W8 `T3.2 A-alone`: `12.86 ms` / `16.08 ms` · W9 `T3.3 B1`: `13.95 ms` / `18.29 ms` (`A_query` `1.072×`)

---

## 5. Pre-3-Host Mixed Read/Write & Recovery Preflight (`r03-v8-preflight`)

- **Probes & Metrics**: All 3 nodes returned `200 OK` on `/health`, `/-/healthy`, and `/-/ready`; `/metrics` returned `text/plain; version=0.0.4` with `hourwing_storage_poisoned 0` and `hourwing_tablet_maintenance_failed 0`.
- **Mixed Load & Burst Queries**: 18 rounds of 2,000-series writes across all 3 entries + instant/range `rate()` + `/api/v1/labels` & `/label/grp/values` + 6 recording-rule writeback rounds + **24 concurrent burst PromQL queries (`24/24 PASS`, 0 errors)**.
- **Fault & Graceful Restart Recovery**:
  - Node 3 `SIGKILL` (`-9`) → Nodes 1/2 maintained majority `/-/ready` 200 → original-disk restart recovered `/-/ready` 200 in `0.16 s`;
  - Node 2 graceful `SIGTERM` → exit code `0` → original-disk restart recovered `/-/ready` 200 in `0.16 s`;
  - Post-recovery 6 write/rule rounds + full 3-entry reconciliation: **72/72 gauge + 21/21 recorded = 93/93 PASS**, **32/32 tablet RF=2 commit watermarks aligned**, 0 missing, 0 wrong, 0 duplicates.

---

## 6. Sealed Evidence Fingerprints (SHA-256)

| Artifact | SHA-256 |
| --- | --- |
| Tested source commit (`hourwing` `main`) | `cfe116128248d55f1ee4da691738563bddc3ec91` |
| 2M-series 4k-batch corpus payload | `75351d7329f46556ef17c4ac6c6fea61dc8ec7808f91a9a425e1384a5c04e88c` |
| `v8` Linux release ELF (`r03-v8-build.zR6QbTJd/hourwing`) | `dc08f6b0b1e22fa86bae9351a31b34eb79d4434854727c880fbce4896b46405a` |
| `v8` build manifest (`r03-v8-build.zR6QbTJd/SHA256SUMS`) | `9a9dd80d1d550d9a90cf8190abb5c02f708138d12e9d2c5fc00b692b3a4656dd` |
| Distributed PromQL 3.16.0 replay receipt (`2,434/2,434`, `cfe1161`) | `2e7ad7c75cd74d354425700d12f354dce888eaa987a0dd82abced5d872cb3f15` |
| Distributed PromQL 3.16.0 commitment audit (`13/13`, `23,312/23,312`) | `7efec22e11d597ca1c89898ad79e69cd851a24f3016d3a87f164c2f3758ae30e` |
| `Hourwing v8` preflight mixed soak & recovery manifest (`r03-v8-preflight.FZxumIIl`) | `24ffcb36ab454f26dc575af8c821758e5f6c2d789b22a8a6a3033595e3c34eca` |
| `Hourwing v8` prefilled 5m 10× isolation manifest (`r03-v8-g7v1.qnLNBtTg`) | `cbd6ded6b9c0a7f27cc8cfd2e258adfda9027e47500846afc07cb8d3fb68827a` |
| 2M-series 3-way comparison round 1 (`r03-v8-one.q81l66yT`) | `edf2d31aa52b6aea7f5cd09a1d2c5a0293b79fc94b1e60dd80c3a0ff6f025d0d` |
| 2M-series 3-way comparison round 2 (`r03-v8-two.3G30R4w4`) | `9b209ca16e41127a10e98edaff3478431f0b06896ca7231d97aacec9951cf85c` |
| 2M-series 3-way comparison round 3 (`r03-v8-three.as9wft4U`) | `fdd6fc6260674341e7595b79ef7075b1e4d4dc4c13460fd378d4f3f1b70d36f3` |
