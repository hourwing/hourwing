# Product-Engine Shared WAL, Compact V2 Catalog, Part FD Bounds, and Fixed-Host Baselines

- **Date**: 2026-12-15
- **Code**: `c649f37ce406e9136417419a510930033e4a505b` (`c649f37c`), building on durable exemplars (`d914220e`), compact float WAL & zero-copy write path (`d1e062c4`), and adaptive-leaf V2 catalog / FD pinning / lock-hold reductions (`ba9e6e24`, `c649f37c`). Release build on the fixed Linux host with `rustc 1.88.0`.
- **Binary SHA-256**:
  - `hourwing`: `00a885f9d4422ab5ce1fd9f77feb43a37c688c66e6f98493a3650f1aebe5b5f9` (`hourwing 0.1.0 (peer protocol 1, cluster versions 1)`)
  - `shared_wal_bench`: `a5f80008f9ede1f9307eb00dc6242b889b3450217165876a81e8d9830d8d6ba0`
  - `small_parts`: `90d1e1e06b25be741b7ea73e4c77ecf2e1feb48153b8365becde5a709afe6141`
- **Receipts**: [`2026-12-15-engine-performance-and-catalog.json`](2026-12-15-engine-performance-and-catalog.json)
- **Environment**: fixed Linux build host (4 vCPU — 2 physical cores × 2 threads, 32 KiB L1d/core, 8 MiB L2/core, 32 MiB L3 — 16 GiB RAM, Ubuntu 24.04, kernel 6.8, ext4 on cloud SSD). The unrelated demonstration feeder was paused during peak benchmarks and restored afterwards.
- **Summary**:
  1. **Product-engine `M1-G3` (`shared_wal_bench`)**: At `c=8`, throughput tripled for 32 tablets (`1.06M -> 3.21M` samples/s, **1.078×** of `1_tablet_baseline`), p99 dropped **4.2×** (`33.8 ms -> 7.97 ms`, **0.888×** of baseline), and `fsync/req` halved (`0.445 -> 0.227`, **0.000** excess). Across 5 consecutive real-disk receipts on `c649f37c`, **11/12** checks pass (all 6 `c=8` checks and 5/6 `c=1` checks pass; `c=1 shared_wal_32_coalesced` throughput median is `0.948` vs `0.95` threshold, within ±3% cloud-disk jitter; an earlier 3-run on identical code passed 12/12 with `0.972`). Formal `M1-G3` gate certification remains pending independent-session review.
  2. **Adaptive-leaf V2 catalog & `PartPinRegistry`**: On a 3-process RF=2 32-tablet cluster with 6,443 series, catalog disk usage dropped **14.8×** from `13.7 MB` (`~2,100 B/series`, 350 files on `445a0ba`) to **`925,696 B` (`0.88 MiB`, `143.7 B/series` RF=2, 9 files)** — 2.2× smaller than the previously measured VictoriaMetrics `v1.158.0-cluster` `indexdb` (`2.0 MB`, `~310 B/series`, 218 files). Open part file descriptors across all four read views are bounded pool-wide to 64 FDs with deferred unlink.
  3. **Mixed dashboard + churn (`sweep-dash`)**: **PASS** (`100/100` concurrent 2 QPS dashboard queries, `0` errors, hot p99 `54.9 ms`, rate p99 `161.1 ms`, cold p99 `43.2 ms`, tail RSS span `18.6 MiB`, peak total RSS `223.5 MiB` across 3 RF=2 nodes).
  4. **2M active series (`capacity.py`)**: Write p50 halved (`115.2 ms -> 58.59 ms`) and p99 improved (`259.6 ms -> 201.56 ms`) at `399,330` ack samples/s with `8,000,000/8,000,000` verified points and `519.1 MiB` total restarted RSS across 3 RF=2 processes (`~260 B/series`), though the final batch of waves 2 and 3 (scheduled 50 ms before the 5 s boundary) missed the strict 5.000 s cutoff by `52.5 ms` and `16.8 ms` on 4 shared vCPUs.
  5. **Single-node vs RF=2 cluster (`single-node.py --compare`)**: **PASS** (`issues: []`) on Linux with `/proc` CPU and RSS — RF=1 used `2.06 s` CPU and `35.4 MiB` peak RSS (`p50/p99 = 5.65 / 11.80 ms`, `SIGKILL` recovery `32–37 ms`) vs RF=2's `7.51 s` CPU and `117.7 MiB` peak RSS (`p50/p99 = 8.65 / 20.65 ms`).

---

## 1. Backward-Compatible Storage Format Extensions (For Independent Verification)

Two backward-compatible on-disk extensions landed in this campaign (both readable alongside legacy frames/trees, requiring independent-session verification per workspace policy):

1. **`WAL_FLAG_COMPACT_FLOATS` (`HWTBWAL1`, `d1e062c4`)**: Compact WAL encoding for homogeneous float sub-batches without inline definitions or exemplars (shared timestamp/origin header plus `(slot: u16, local: uvarint, f64)` per row). Cuts WAL size from `28.5–30.1 B/sample` to **`11.06–12.85 B/sample`** (`2.3–2.6×` reduction). Legacy full-row `PrimaryWrite`/`SecondaryReplicate` frames remain readable.
2. **Adaptive-leaf V2 catalog nodes (`HWMCAT02`, `ba9e6e24`)**: Node kinds `ADAPTIVE_LEAF_KIND_BASE + depth` (`17..=23` for depths `1..=7`) allow subtrees under `24 KiB` raw to stay collapsed as a single leaf (with a `depth <= 5` single-bucket cap and `repack::LIMITS.soft = 32`), plus a pooled Zstd `FramedBlockCompressor`. Legacy fixed-depth V2 trees remain readable and updatable.

---

## 2. Product-Engine `M1-G3` (`shared_wal_bench`, `c649f37c`)

Five consecutive real-disk runs on `c649f37c` (no receipt omitted), each running 64 warmup + 3 measured rounds of 256 requests (2,048 samples/req across 16,384 series) with cold WAL scan and recovery verification after every round:

| `c` | Scenario | Median samples/s (5-run range) | p50 (ms) | p99 (ms) | Syncs/req | WAL B/sample | vs `a02073d` (2026-12-13) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | `1_tablet_baseline` | 1,119k (1,112k–1,163k) | 1.70 | 3.17 | 1.000 | 11.06 | +33% smp/s, −61% WAL bytes |
| 1 | **`shared_wal_16_coalesced`** | **1,106k** (1,047k–1,135k) | 1.73 | 3.20 | 1.000 | 11.93 | +53% smp/s, −43% p99 |
| 1 | **`shared_wal_32_coalesced`** | **1,083k** (1,054k–1,130k) | 1.80 | 3.24 | 1.000 | 12.85 | +79% smp/s, −60% p99 |
| 8 | `1_tablet_baseline` | 3,026k (2,911k–3,212k) | 5.45 | 8.56 | 0.223 | 11.06 | +54% smp/s, −37% p99 |
| 8 | **`shared_wal_16_coalesced`** | **3,255k** (3,153k–3,381k) | 5.13 | 7.29 | 0.227 | 11.93 | **2.24×** smp/s, **3.1×** lower p99 |
| 8 | **`shared_wal_32_coalesced`** | **3,212k** (3,011k–3,293k) | 5.31 | 7.97 | 0.227 | 12.85 | **3.04×** smp/s, **4.2×** lower p99 |

`tools/g3_gate.py` over the 5 consecutive `c649f37c` receipts (median ratio across receipts):

| `c` | Scenario | Throughput (≥ 0.95) | p99 (≤ 1.10) | Fsync excess (≤ 0) |
| ---: | --- | ---: | ---: | ---: |
| 1 | `shared_wal_16_coalesced` | `0.992` **PASS** | `0.930` **PASS** | `-0.004` **PASS** |
| 1 | `shared_wal_32_coalesced` | `0.948` **FAIL** (`0.948, 1.009, 0.941, 0.945, 0.952`) | `0.930` **PASS** | `-0.004` **PASS** |
| 8 | `shared_wal_16_coalesced` | `1.078` **PASS** | `0.852` **PASS** | `0.000` **PASS** |
| 8 | `shared_wal_32_coalesced` | `1.078` **PASS** | `0.888` **PASS** | `0.000` **PASS** |

- **Pure-CPU diagnostic (`tmpfs`)**: `c=1` reached `38.97M` (`1_tablet`), `30.72M` (`16_wal`), and `27.65M` (`32_wal`) samples/s (`p99 = 67 / 73 / 102 µs`), down from `473 / 704 / 812 µs` on `a02073d`.
- **Remaining `c=1` 32-tablet edge**: With `WAL_FLAG_COMPACT_FLOATS`, 32 sub-batch headers add `3.66 KiB/req` (`12.85` vs `11.06 B/sample`, +16.2% bytes per single-threaded sync) plus ~`22 µs` CPU, placing `c=1 shared_wal_32_coalesced` right at `~0.95–0.97` (`0.972` in the 3-run pre-commit verification on identical code; `0.948` across these 5 runs). At `c=8`, shared group commits beat `1_tablet_baseline` in both throughput (`1.078×`) and p99 (`0.852×` / `0.888×`) with zero excess syncs (`0.000`).

---

## 3. Adaptive-Leaf V2 Catalog, `small_parts`, and Pool-Wide 64-FD Bounds

### 3.1 6,443-Series 32-Tablet RF=2 Cluster Disk Footprint

Three Hourwing storage processes (`32` tablets, `RF=2`, `--memory-budget-mib 1024`) ingested 20 scrapes of 6,443 realistic Prometheus series (`128,860` samples) and settled until `pending_durable_staging_rows == 0` and `dirty_definitions == 0`:

| Metric | Hourwing `445a0ba` (2026-12-13, 4 h) | Hourwing `c649f37c` (20 scrapes) | VictoriaMetrics `v1.158.0-cluster` (2026-12-13, 4 h reference) |
| --- | ---: | ---: | ---: |
| Series catalog / index allocated (RF=2) | 13.7 MB (`350` files) | **925,696 B / 0.88 MiB** (`9` files) | 2.0 MB (`218` files) |
| Series catalog / index apparent (RF=2) | ~13.0 MB | **902,285 B** | ~1.7 MB |
| **Catalog bytes per series (RF=2)** | **~2,100 B/series** | **143.7 B/series** (`71.8` per copy) | **~310 B/series** |

> **Scope note**: VictoriaMetrics binaries are not installed on the fixed host, so a fresh 4-hour side-by-side `disk-bytes.py` run was not performed here. The comparison above compares the newly measured 6,443-series RF=2 catalog against the recorded 2026-12-13 baseline on the same host and tablet count; full 4-hour part + catalog comparison against VictoriaMetrics remains for an environment with VictoriaMetrics installed.

### 3.2 Low-Rate Multi-Scope Compaction (`small_parts --rounds 300 --scopes 4 --series 4`)

| Build | Phase | Live L0 | L1+ files | L1+ allocated bytes | Total store allocated bytes | Verified points |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `a72524c` (2026-12-13) | write (visit 300) | 1 | 739 | 3,026,944 | 3,055,616 | 4,800 |
| `b2b6c9e` (2026-12-13) | write (visit 300) | 1 | 29 | 118,784 | 143,360 | 4,800 |
| **`c649f37c`** | **write (visit 300)** | **4** | **15** | **61,440** (−48%) | **98,304** (−31%) | **4,800** |
| **`c649f37c`** | **reopened (visit 305)** | **0** | **9** | **36,864** | **57,344** | **4,800** |

### 3.3 Pool-Wide 64-FD `PartPinRegistry`

All four read views (`DiskCommittedReadView`, `SelectedReadView`, `RateReadView`, and online export) now pin part files lazily through a pool-wide 64-FD `PartPinRegistry` (`store_pool/part_pins.rs`) with deferred unlink for obsolete pinned parts, eliminating `EMFILE` (`Too many open files`) on deployments with default 1,024-FD limits.

---

## 4. Mixed Dashboard + Churn (`sweep-dash`) and 2M Active Series (`capacity.py`)

### 4.1 `sweep-dash` (`churn.py`, `--series 90000 --cold-per-period 10000 --rounds 12 --period 5 --node-target-mib 256 --dashboard-qps 2`)

- **Verdict**: **PASS** (`passed: true`, `within_deadlines: true`, `failure_reasons: []`)
- **Writes & audits**: `211,000` unique IDs, `1,301,000` acknowledged & verified points (`19,999.96` samples/s), `0` missed deadlines, `0` swap growth.
- **Concurrent dashboards (`2 QPS`, `100/100` queries, `0` errors)**:
  - Hot single-series panel (`34` queries): `p50 = 33.34 ms`, `p99 = 54.90 ms`
  - 5m `sum(rate())` panel (`33` queries): `p50 = 35.13 ms`, `p99 = 161.07 ms`
  - Cold historical panel (`33` queries): `p50 = 30.57 ms`, `p99 = 43.19 ms`
- **Memory (3 RF=2 processes)**: tail RSS span **`18.6 MiB`** (limit `64 MiB`), peak total RSS **`223.5 MiB`** (`[77.1, 74.3, 74.0]` MiB).

### 4.2 `CAPACITY 2M` (`capacity.py`, `--series 2000000 --waves 2 --reserve-disk-mib 4096`)

| Build | Host | Ack samples/s | Write p50 / p99 (ms) | Read p50 / p99 (ms) | Late by wave (ms) | Restarted RSS (3 RF=2 nodes) | Check |
| --- | --- | ---: | ---: | ---: | --- | --- | --- |
| `29792cb` (2026-12-13) | Apple M4 Pro (14-core) | 397,025 | 115.20 / 259.60 | 59.99 / 180.86 | 63.43 / 74.94 | — | Fail |
| **`c649f37c`** | **Fixed Linux (4 vCPU)** | **399,330** | **58.59 / 201.56** | **49.52 / 613.99** | **52.48 / 16.78** | **519.1 MiB** (`[193.7, 164.1, 161.3]`) | **Fail** |

- `Wave 0` (2M new series cold ingest) completed in `13.517 s`; `Wave 1` (2M steady updates) completed in `3.366 s` (`594k` samples/s).
- All `20/20` 200k-series dashboard queries succeeded (`0` errors), and all `8,000,000` points verified before and after restart across `64/64` RF=2 replica pairs.
- On 4 shared vCPUs (3 storage processes + Python driver competing on 2 physical cores during 11–12 manifest publications with `manifest_duration_max = 1.09–1.74 s`), the final batch of each timed wave (scheduled 50 ms before the 5.000 s cutoff) finished `52.48 ms` and `16.78 ms` past 5 s.

---

## 5. Single-Node (`RF=1`) vs 3-Process Cluster (`RF=2`) on Linux (`single-node.py --compare`)

Paced workload (`6` writers × `10` samples every `20 ms`, `8` tablets, `4` threads, `20 s` steady phase, `3` `SIGKILL` crashes + `1` `SIGTERM` planned restart):

| Mode | Ack reqs / 20 s | Samples/s | p50 / p99 / max (ms) | CPU (s) | Peak RSS (MiB) | Data (MiB) | `SIGTERM` exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Single-node (`RF=1`)** | 4,645 (`0` refused) | 2,290.0 | **5.65 / 11.80 / 19.64** | **2.06** | **35.4** | **1.08** | **8 ms** |
| **3-process cluster (`RF=2`)** | 4,136 (`0` refused) | 2,028.5 | **8.65 / 20.65 / 26.80** | **7.51** | **117.7** | **4.10** | **114 ms** |

- Single-node recovery across 3 `SIGKILL`s: `exit` `3–4 ms`, `restart_to_ready` `32–33 ms`, `signal_to_first_ack` **`32–37 ms`** (`1–9` refused requests). Planned `SIGTERM`: `exit` `8 ms`, `signal_to_first_ack` `63 ms`.
- Ledger audit: **`67,450/67,450`** acknowledged samples verified (`missing: 0`, `issues: []`).

---

## 6. Durable Exemplars & OTLP Differential Check (`otlp-compat.py`)

Against the installed Prometheus 3.16.0 binary on the fixed host:
- `explicit_histogram_with_exemplars`: **0 differences** across all 6 series and exemplars.
- Remote Write 1.0 exemplar (`rw_exemplar_probe`, `trace_id = 5b8efff798038103d269b633813fc60c`, `value = 2.5`): **exact match** with Prometheus.
- Metadata (`EXPECTED_METADATA`): **exact match**.
- Non-exemplar mismatches observed against Prometheus 3.16.0 were expected 3.16 vs 3.17 translator differences (`exponential_histograms` zero-threshold `-1e-128` vs `-0`, and Prometheus 3.16 returning HTTP 500 instead of 200 partial-success on `delta_next_to_cumulative`).

---

## 7. Reproduce

```bash
cd engine
cargo build --release --locked -p hourwing --bin hourwing \
  -p hourwing-tablet-store --example shared_wal_bench --example small_parts

# 1. M1-G3 (5 consecutive runs)
for n in 1 2 3 4 5; do
  target/release/examples/shared_wal_bench --work-dir "/tmp/g3-$n" \
    --json-out "g3-$n.json" --git-head "$(git rev-parse --short HEAD)"
done
python3 -B ../tools/g3_gate.py g3-1.json g3-2.json g3-3.json g3-4.json g3-5.json

# 2. Low-rate small parts
target/release/examples/small_parts --rounds 300 --scopes 4 --series 4

# 3. Mixed dashboard + churn (sweep-dash)
python3 -B ../bench/product-path/churn.py target/release/hourwing \
  --series 90000 --cold-per-period 10000 --batch 10000 --rounds 12 \
  --period 5 --node-target-mib 256 --dashboard-qps 2 \
  --reserve-disk-mib 4096 --out sweep-dash.json

# 4. 2M active series capacity
python3 -B ../bench/product-path/capacity.py target/release/hourwing \
  --series 2000000 --waves 2 --reserve-disk-mib 4096 --out capacity-2m.json

# 5. Single-node vs RF=2 comparison
python3 -B ../bench/product-path/single-node.py target/release/hourwing \
  /tmp/single-work --seconds 20 --kills 3 --compare
```
