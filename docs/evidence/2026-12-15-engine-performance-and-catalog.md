# Product-Engine Shared WAL, Compact V2 Catalog, Part File Cache, and Fixed-Host Baselines

- **Date**: 2026-12-15
- **Code**: `c649f37ce406e9136417419a510930033e4a505b` (`c649f37c`), building on durable exemplars (`d914220e`), compact float WAL & zero-copy write path (`d1e062c4`), and adaptive-leaf V2 catalog / FD pinning / lock-hold reductions (`ba9e6e24`, `c649f37c`). Release build on the fixed Linux host with `rustc 1.88.0`.
- **Binary SHA-256**:
  - `hourwing`: `00a885f9d4422ab5ce1fd9f77feb43a37c688c66e6f98493a3650f1aebe5b5f9` (`hourwing 0.1.0 (peer protocol 1, cluster versions 1)`)
  - `shared_wal_bench`: `a5f80008f9ede1f9307eb00dc6242b889b3450217165876a81e8d9830d8d6ba0`
  - `small_parts`: `90d1e1e06b25be741b7ea73e4c77ecf2e1feb48153b8365becde5a709afe6141`
- **Receipts**: [`2026-12-15-engine-performance-and-catalog.json`](2026-12-15-engine-performance-and-catalog.json)
- **Environment**: fixed Linux build host (4 vCPU — 2 physical cores × 2 threads, 32 KiB L1d/core, 8 MiB L2/core, 32 MiB L3 — 16 GiB RAM, Ubuntu 24.04, kernel 6.8, ext4 on cloud SSD). The unrelated demonstration feeder was paused during peak benchmarks and restored afterwards.
- **Summary**:
  1. **Product-engine `M1-G3` failed one of 12 checks.** The independent replay of all five disk receipts found single-writer throughput on 32 tablets at 0.948× the one-tablet baseline, below the 0.95× minimum. All six checks at concurrency eight passed. With 32 tablets and eight writers the median was 3.21M samples/s with a p99 of 7.97 ms.
  2. **Adaptive-leaf V2 catalog and part reads.** After 20 scrapes of 6,443 series, the three-process RF=2 cluster used 925,696 allocated catalog bytes in nine files (143.7 bytes per series across both copies). A matched four-hour comparison is outstanding. The file cache retains up to 64 part handles per pool.
  3. **Mixed dashboard + churn (`sweep-dash`)**: **PASS** (`100/100` concurrent 2 QPS dashboard queries, `0` errors, hot p99 `54.9 ms`, rate p99 `161.1 ms`, cold p99 `43.2 ms`, tail RSS span `18.6 MiB`, peak total RSS `223.5 MiB` across 3 RF=2 nodes).
  4. **2M active series failed the write deadline.** The fixed Linux host acknowledged 399,330 samples/s. Both timed waves missed the five-second deadline, by 52.48 ms and 16.78 ms. The probe verified all eight million points before and after restart. The earlier macOS run used different hardware, so the two runs cannot isolate the effect of the engine changes.
  5. **Single-node vs RF=2 cluster (`single-node.py --compare`)**: **PASS** (`issues: []`) on Linux with `/proc` CPU and RSS — RF=1 used `2.06 s` CPU and `35.4 MiB` peak RSS (`p50/p99 = 5.65 / 11.80 ms`, `SIGKILL` recovery `32–37 ms`) vs RF=2's `7.51 s` CPU and `117.7 MiB` peak RSS (`p50/p99 = 8.65 / 20.65 ms`).

---

## 1. Storage format compatibility

Compatibility is one-way. This build reads legacy frames and trees. Earlier snapshots such as `616fc775` reject the new WAL flag and catalog headers. Follow the [preview upgrade guidance](../compatibility.md) and retain a backup for rollback.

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

**Independent receipt review.** The five disk receipts contain 150 measured rounds across ten scenarios including reference cases. Each round records a cold reopen and 540,672 samples including initial series registration. Recomputing the per-receipt medians from those rounds and running [`tools/g3_gate.py`](../../tools/g3_gate.py) reproduced the failure (exit 1). The judge uses the median of per-receipt ratios, so dividing two throughput medians in the table above can give a different value. The review used the recorded Linux runs. It did not repeat the host measurements or verify the installed binaries.

Run this offline from the repository root to replay the decision without starting a benchmark.

```bash
python3 -B - <<'PYTHON'
import json, pathlib, subprocess, tempfile
source = pathlib.Path("docs/evidence/2026-12-15-engine-performance-and-catalog.json")
runs = json.loads(source.read_text())["m1_g3_real_disk_5runs"]
with tempfile.TemporaryDirectory() as directory:
    files = []
    for index, run in enumerate(runs):
        path = pathlib.Path(directory) / f"run-{index}.json"
        path.write_text(json.dumps(run))
        files.append(path)
    raise SystemExit(subprocess.call(["python3", "-B", "tools/g3_gate.py", *files]))
PYTHON
```

| `c` | Scenario | Throughput (≥ 0.95) | p99 (≤ 1.10) | Fsync excess (≤ 0) |
| ---: | --- | ---: | ---: | ---: |
| 1 | `shared_wal_16_coalesced` | `0.992` **PASS** | `0.930` **PASS** | `-0.004` **PASS** |
| 1 | `shared_wal_32_coalesced` | `0.948` **FAIL** (`0.948, 1.009, 0.941, 0.945, 0.952`) | `0.930` **PASS** | `-0.004` **PASS** |
| 8 | `shared_wal_16_coalesced` | `1.078` **PASS** | `0.852` **PASS** | `0.000` **PASS** |
| 8 | `shared_wal_32_coalesced` | `1.078` **PASS** | `0.888` **PASS** | `0.000` **PASS** |

- **Pure-CPU diagnostic (`tmpfs`)**: `c=1` reached `38.97M` (`1_tablet`), `30.72M` (`16_wal`), and `27.65M` (`32_wal`) samples/s (`p99 = 67 / 73 / 102 µs`), down from `473 / 704 / 812 µs` on `a02073d`.
- **Remaining single-writer gap.** With 32 tablets the WAL stores 12.85 bytes per sample against 11.06 for one tablet. Three of the five throughput ratios fall below the threshold. The receipts do not establish how much of the difference is due to CPU time, additional bytes or disk latency.

---

## 3. Adaptive-leaf V2 catalog, `small_parts` and file caching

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

### 3.3 Pool-wide part file cache

Committed, selected, rate and exemplar read views pin part paths through [`PartPinRegistry`](../../engine/crates/hourwing-tablet-store/src/store_pool/part_pins.rs). Unlinking an obsolete pinned part waits for its last reader. The cache retains up to 64 handles per pool. Concurrent cache misses open files before insertion, and a read can hold an evicted handle until it finishes. The process may therefore have more than 64 open files. Peak descriptor use under concurrent load still needs measurement.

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

| Mode | Acknowledged requests | Samples/s | p50 / p99 / max (ms) | CPU (s) | Peak RSS (MiB) | Data (MiB) | `SIGTERM` exit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Single-node (`RF=1`)** | 4,645 in 20.28 s (`0` refused) | 2,290.0 | **5.65 / 11.80 / 19.64** | **2.06** | **35.4** | **1.08** | **8 ms** |
| **3-process cluster (`RF=2`)** | 4,136 in 20.39 s (`0` refused) | 2,028.5 | **8.65 / 20.65 / 26.80** | **7.51** | **117.7** | **4.10** | **114 ms** |

- Single-node recovery across 3 `SIGKILL`s: `exit` `3–4 ms`, `restart_to_ready` `32–33 ms`, `signal_to_first_ack` **`32–37 ms`** (`1–9` refused requests). Planned `SIGTERM`: `exit` `8 ms`, `signal_to_first_ack` `63 ms`.
- Ledger audit: **`67,450/67,450`** acknowledged single-node samples verified. Three requests without an acknowledgement were visible on readback. The cluster column covers steady load and final shutdown only.

---

## 6. Durable Exemplars & OTLP Differential Check (`otlp-compat.py`)

The following observations were reported for Prometheus 3.16.0 on the fixed host. The attached JSON contains no OTLP differential receipt, so the independent review could not verify this section.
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

---

## 8. S2 W2a/b Single-Host Audit & Hot-Mapped Identity Lookup Improvement (2026-12-20)

- **Environment**: Single host (Apple M4 Pro, 14 CPUs, 48 GiB RAM, macOS arm64, APFS loopback TCP, RF=2 dual-replica synchronous WAL `F_FULLFSYNC` before HTTP 204 ACK).
- **Design**: [ingestion-and-durability.md#w2-write-path-latency--shared-wal-coalescing-design-comparison-2026-12-20](../design-proposals/ingestion-and-durability.md#w2-write-path-latency--shared-wal-coalescing-design-comparison-2026-12-20)
- **Changes kept** (zero disk, WAL, manifest, `SeriesId`, or replication protocol format changes):
  1. `PageFile::is_mapping_touched()` (`hourwing-faultfs`) + hot-mapped slice reads in `Run::bucket_range`/`Run::find` (`hourwing-tablet-contract`): avoids ~13,300 `pread()` syscalls per 20k batch on already-touched identity mappings while keeping cold churn runs on `pread()`.
  2. `PersistentTabletPool::primary_resolve_snapshot` (`hourwing-tablet-store`) + lock-free single-threaded `PRIMARY_RESOLVE` (`hourwing-cluster`): drops `pool.read()` before identity lookups and sample flattening (`primary_prepare_wait`/`replica_prepare_wait` `0.00 ms`).
  3. `TabletWalHeader::encode_validated_into` (`hourwing-tablet-contract`/`hourwing-tablet-store`): avoids redundant validation and stack copies per WAL frame.

### 8.1 `CAPACITY 2M` 3-Pair Alternating A/B (`6a2caef1` Base vs Hot-Mapped Candidate)

Three alternating pairs (`Base -> Cand`, `Cand -> Base`, `Base -> Cand`) of `capacity.py --series 2000000 --waves 2 --reserve-disk-mib 4096` (all `6/6` runs verified `8,000,000` points live and after restart across `64/64` RF=2 pairs, `20/20` queries `0` errors):

| Metric | Base `6a2caef1` (3 runs / median / A/A spread) | Candidate (3 runs / median) | Paired Delta Median |
| --- | --- | --- | ---: |
| `primary_resolve` avg (ms) | `5.86, 5.26, 5.69` / **5.69** (`10.6%`) | `1.44, 1.43, 1.45` / **1.44** | **`−74.54%`** (`3.95×` faster) |
| `primary_group` avg (ms) | `43.93, 44.74, 43.74` / **43.93** (`2.3%`) | `41.48, 39.33, 40.96` / **40.96** | **`−6.35%`** |
| Write `p50` (ms) | `69.21, 70.11, 66.12` / **69.21** (`5.8%`) | `59.64, 55.71, 59.11` / **59.11** | **`−13.83%`** |
| Write `p99` (ms) | `102.64, 136.80, 117.73` / **117.73** (`29.0%`) | `125.93, 109.52, 115.76` / **115.76** | **`−1.67%`** |
| Read `p50` (ms) | `30.92, 45.12, 30.08` / **30.92** (`48.6%`) | `27.73, 28.30, 24.14` / **27.73** | **`−19.75%`** |
| Wave 2 / Wave 3 `lag_ms` | `15.55, 30.33, 2.39` / `8.31, 8.03, 48.20` | `7.72, 4.16, 12.14` / `1.74, 0.00, 15.12` | **`−50.4% / −79.1%`** |
| Live / Restarted RSS (3 nodes, MiB) | `437.4 / 451.9` (`2.1% / 2.2%`) | `446.9 / 461.9` | **`+2.17% / +2.04%`** |

- **Final committed binary confirmation (`sha256: 966bbbc14425cb9bc9968da87d476c58bf8e8aefd0d13a145c828b9039b5653f`, after reverting the `WalIo` late-batch drain loop)**: Wave 1 unpaced `2.030 s` (`985,222 sps`), Wave 2 `4.997 s` (`lag_ms = 0`), Wave 3 `5.004 s` (`lag_ms = 3.62 ms`), `primary_resolve = 1.49 ms`, `primary_group = 38.34 ms`, write `p50 / p99 = 57.35 / 77.25 ms`, read `p50 / p99 = 27.44 / 77.13 ms`, `20/20` queries `0` errors, `8,000,000` points verified live and after restart; full `./tools/check.sh` (`27/27 tablet_product`, `0` clippy warnings) passed.
- **Mixed dashboard + churn regression check (`sweep-dash`, 12 rounds, 2 QPS dashboards, expiry, 2 restarts)**: **PASS** (`passed: true`, `within_deadlines: true`, `100/100` queries `0` errors, `hot/rate/cold p99 = 79.66 / 78.70 / 75.61 ms`, `tail_span = 20.0 MiB`, `tail_slope = −1.529 MiB/round`, `plateau: true`, `1,301,000` points verified across live/restarted/late writes).
- **Remaining `W2(a)` boundary on shared APFS**: Per-node instrumentation shows the 3-node loopback cluster forms a directed replication ring (`Node 1 -> Node 2 -> Node 3 -> Node 1`) requiring 5 serial `F_FULLFSYNC` rounds (`~5.1 ms` each = `~25.5 ms`) plus ~15 ms RPC/CPU (`Node 3` `primary_group = 42.83 ms`), leaving `1.7–7.7 ms` tail lag on batch `#99` (`due = 4.950 s`). Re-testing on Linux/ext4 (where `fdatasync` is ~1.7 ms vs 5.1 ms APFS) or approving R-03 Step 3 write pipelining (protocol/TLA+ change) is required to close the remaining single-host deadline margin.

### 8.2 `M1-G3` Single-Host APFS Audit & Pure-CPU Profiling (`6a2caef1`)

- **3-receipt APFS baseline (`6a2caef1`, `g3_gate.py`)**: `c=1` passed 6/6 (`16_wal` `1.067×`, `32_wal` `1.002×`, `p99` `0.578/0.791×`, `fsync` `−0.004`); `c=8` missed on APFS (`16_wal`: `throughput 0.953`, `p99 1.240`, `fsync +0.004`; `32_wal`: `throughput 0.927`, `p99 1.156`, `fsync +0.008`, `59–60` vs `57` fsyncs) due to APFS `F_FULLFSYNC` jitter and `+16.2%` WAL bytes (`12.85` vs `11.06 B/sample`).
- **Pure-CPU phase profile (release mode, 2,048 samples/req)**: `prepare + finish` is `6.61 µs` (`1_tablet`) vs `16.25 µs` (`16_tablets`) vs `18.23 µs` (`32_tablets`) — only `+11.6 µs` pure CPU difference.
- **Pruned WAL experiments**: `WalIo` sibling waits (`350 µs` / `1 ms`) and multi-late-batch loops improved absolute `c=8` throughput (`+25%` to `+48%`) but benefited `1_tablet` disproportionately, regressing the `32_wal / 1_tablet` ratio (`0.927 -> 0.801 / 0.667`), and were reverted so `WalIo` retains the exact `6a2caef1` coalescing profile. Closing the remaining Linux `c=1 32_wal` `0.948 vs 0.950` gap structurally required Candidate A (multi-tablet coalesced WAL super-frame format change), implemented in §9 below.

---

## 9. Multi-Tablet WAL Super-Frame (`WalFrameKind::CoalescedBatch = 6`) & Fixed Linux Host Re-Test (2026-12-21)

- **Design & format change** (`hourwing-tablet-contract/src/format.rs`, `hourwing-tablet-store/src/{codec,wal,store_pool}.rs`):
  - Added `WalFrameKind::CoalescedBatch = 6` (backward-compatible on read; builds including `c79ecccb` (2026-12-13) or later fail closed on the intact header without truncating the WAL segment, while builds predating `c79ecccb` treat kind `6` in the active tail segment as a torn tail and silently truncate it).
  - Contiguous runs of `>= 2` homogeneous `CompactPrimaryFloats` or `CompactSecondaryFloats` sub-batches sharing `(scope_id, recorded_at, timestamp_ms, start_timestamp_ms)` inside one `encode_prepared_wal_batch` batch (bounded to `<= 256` entries and `<= 4 MiB` per frame) now serialize under **one** 48-byte `TabletWalHeader` and **two** CRC32C passes instead of 32 headers and 64 CRC32C passes, preserving lossless per-tablet `(tablet_id, epoch, tablet_seq, sub_batch_id, payload_sha256, rows)` and contiguous `node_lsn = base_node_lsn + i`.
  - Verified with CrashFs power-loss, torn-tail truncation, and `RetryLedger` idempotency tests for both primary and secondary paths (`wal_recovery_barrier.rs` 12/12, `wal::wait_tests::coalesced_*` 2/2).
- **Linux release binaries**:
  - `hourwing`: SHA-256 `6168c093eb6357fe14527db358f08d650d3ec1cd70fcf7c1746c63c6145a7ce5`
  - `shared_wal_bench`: SHA-256 `e67883c4db4ef9fb1dd0ada901994714757c2e62c06ed074e5c8fcf89f993355`
- **Receipts**: [`2026-12-15-engine-performance-and-catalog.json`](2026-12-15-engine-performance-and-catalog.json) (`w2b_linux_coalesced_wal`).
- **Host condition note (important)**: Unlike §2 (Dec 15, where the live demonstration feeder was paused), the unrelated 2.05M-series live demonstration cluster remained **active** throughout these measurements (`60–87%` CPU utilization across all 4 vCPUs; pure-CPU `tmpfs` diagnostic showed `2.1–3.7 ms` CFS preemption spikes vs `73 µs` on a quiet host). No live services were paused, and `CAPACITY 2M` was not co-scheduled against the active 2.05M demo cluster to avoid starving live traffic.

### 9.1 Five Consecutive Real-Disk Runs (`shared_wal_bench`, Linux ext4, Active Background Demo)

**`tools/g3_gate.py` verdict: FAIL (`9/12` checks passed, `3/12` failed).** The three failing checks were:
- `c=1 shared_wal_32_coalesced` p99 ratio: **`1.1055` FAIL** (limit `≤ 1.10`; per-receipt `0.966, 0.665, 1.105, 1.228, 1.297`)
- `c=8 shared_wal_32_coalesced` throughput ratio: **`0.939` FAIL** (limit `≥ 0.95`; per-receipt `0.932, 0.939, 1.047, 0.898, 0.974`)
- `c=8 shared_wal_32_coalesced` fsync excess: **`+0.0039` FAIL** (limit `≤ 0`; `g3_gate.py` already subtracts the `1/256` allowance, so median `60` vs baseline `58` fsyncs exceeded the allowed `59` by `1` fsync — `2` fsyncs above baseline; per-receipt `+0.004, +0.004, +0.004, +0.012, +0.004`)

| `c` | Scenario | Median samples/s (5-run range) | p50 (ms) | p99 (ms) | Syncs/req | WAL B/sample (vs `c649f37c`) | `g3_gate.py` Median Ratio (Throughput / p99 / Fsync excess) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | `1_tablet_baseline` | 904.8k (838.7k–921.4k) | 2.04 | 5.06 | 1.000 | 11.06 (unchanged) | baseline |
| 1 | **`shared_wal_16_coalesced`** | **925.2k** (846.9k–952.9k) | **2.02** | **4.79** | 1.000 | **11.45** (`11.93`, overhead halved `+7.9% -> +3.5%`) | **`1.021` PASS / `0.828` PASS / `-0.004` PASS** |
| 1 | **`shared_wal_32_coalesced`** | **876.1k** (833.3k–927.9k) | **2.02** | 5.17 | 1.000 | **11.85** (`12.85`, overhead halved `+16.2% -> +7.1%`) | **`1.000` PASS** / **`1.1055` FAIL** / `-0.004` PASS |
| 8 | `1_tablet_baseline` | 2,512.8k (2,421.0k–2,611.8k) | 6.46 | 11.54 | 0.227 (`58/256`) | 11.06 | baseline |
| 8 | **`shared_wal_16_coalesced`** | **2,417.4k** (2,380.3k–2,476.1k) | 6.53 | **10.84** | 0.230 (`59/256`) | **11.45** | **`0.967` PASS / `0.931` PASS / `0.000` PASS** |
| 8 | **`shared_wal_32_coalesced`** | **2,345.7k** (2,335.1k–2,534.6k) | 6.66 | **10.79** | 0.234 (`60/256`) | **11.85** | **`0.939` FAIL** / **`0.956` PASS** / **`+0.0039` FAIL** (`60` vs `58`, allowed `59`) |

- **What this establishes**:
  1. WAL volume on 32 tablets dropped from `12.85` to **`11.85 B/sample`**, and under the active background demo `c=1 shared_wal_32_coalesced` throughput ratio measured **`1.000×` PASS** (`1.000, 1.099, 0.968, 1.014, 0.904`); Dec 15's `0.948×` was measured on a quiet host with the demo paused, so the two figures compare different host states rather than a paired A/B.
  2. **Overall `M1-G3` remains FAIL (`9/12` under busy host conditions)**; formal 12/12 `M1-G3` & Linux `CAPACITY 2M` acceptance requires interleaved quiet-host replay (before vs after under identical idle host conditions) and independent-session verification (`hourwing-verify`).

### 9.2 Decision Update (2026-12-22): Disable Kind-6 Emission for `v0.1.0`, Retain Read Compatibility & Hardening

- Paired quiet-host Linux re-testing showed that the non-kind-6 parent baseline (`35d9d6a5`) already passed `M1-G3` `12/12`, whereas writing `WalFrameKind::CoalescedBatch` (kind `6`) regressed 2M-series `CAPACITY` write latency (`p50 +5.50%`, `p99 +18.44%`, deadline compliance `1/3` vs `2/3`).
- For `v0.1.0`, the write path therefore disables kind-6 emission by default and writes regular single-record compact/full WAL frames only (coalesced frame emission is deferred until after `v0.1.0`), while retaining full read, crash-recovery, and segment-reclamation compatibility for early-dev kind-6 frames plus runtime `PreparedWalFlush` end-LSN verification and store/WAL poisoning. `docs/gates.json` keeps `M1-G3` as `failed` pending final independent acceptance of the hardened build.
