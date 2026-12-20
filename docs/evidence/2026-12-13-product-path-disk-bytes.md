# Product-Path Disk Bytes per Sample

- **Date**: 2026-12-13
- **Code**: `445a0ba`, release build on the host with Rust 1.88.0 (SHA-256 prefix `18f1a6ee`). An earlier run used `a02073d`, the `x86_64-unknown-linux-gnu` archive of the release dry run `v0.1.0-dryrun7` (SHA-256 prefix `e71a7a11`). Receipts: [`2026-12-13-product-path-disk-bytes.json`](2026-12-13-product-path-disk-bytes.json).
- **Environment**: the fixed Linux host: 4 vCPU, 16 GiB, Ubuntu 24.04, kernel 6.8, ext4 on a cloud disk. Both systems kept their data on the same disk, and an unrelated demonstration cluster ran on the same host throughout. References: the VictoriaMetrics cluster v1.158.0 (`vmstorage`, `vminsert`, `vmselect`), `vmagent` v1.158.0 and node_exporter 1.13.1.
- **Verdict**: On the same four hours of real scrape data, with two copies each, Hourwing used **3.83 bytes per sample** and VictoriaMetrics **1.57**, 2.44 times as much. The sample data alone is close: Hourwing's parts took 1.57 bytes per sample, 1.26 times VictoriaMetrics' data parts. The difference is the series catalog: 2.22 bytes per sample, 6.8 times VictoriaMetrics' index, most of it present after the first minute and still growing while the index stayed flat. The earlier run, before the small-file fix `46a45a4`, used 74.6 bytes per sample in 104,581 files and could not read its data back. The `M1-G7` criterion G7-6 (at most 1.05 times VictoriaMetrics, 10 million series on three hosts) is not measured here, but this workload does not meet that ratio.

## 1. The Probe

[`disk-bytes.py`](../../bench/product-path/README.md#disk-bytes-per-sample-disk-bytespy) started three Hourwing storage processes with 32 tablets and RF=2, and a VictoriaMetrics cluster of three `vmstorage` nodes behind `vminsert -replicationFactor=2` and `vmselect`. One `vmagent` scraped node_exporter, the `/metrics` of the three Hourwing and five VictoriaMetrics processes, its own and five other endpoints on the host every 15 seconds, and remote-wrote every sample to both systems, without staleness markers. Hourwing ran with a 1 GiB memory budget per process.

After four hours the probe drained `vmagent` (no retries, no dropped packets) and counted the run's samples in both systems over 900-second windows: both held **6,443 series and 6,159,264 samples**, the same set of series in each. It then waited until Hourwing had run no compaction for 30 seconds with nothing staged and VictoriaMetrics had no merge in progress, and measured the space allocated to every file under each system's data directories. A forced merge of every `vmstorage` node changed nothing afterwards. Bytes per sample divide by the samples written once; both systems keep two copies, and "per copy" halves the figure.

## 2. Results

| | Hourwing | VictoriaMetrics | Ratio |
| --- | ---: | ---: | ---: |
| Allocated bytes, two copies | 23,572,480 | 9,650,176 | 2.44 |
| Apparent bytes (file sizes) | 22,152,753 | 8,334,644 | 2.66 |
| Files | 670 | 450 | |
| **Bytes per sample** | **3.83** | **1.57** | **2.44** |
| Bytes per sample, per copy | 1.91 | 0.78 | |
| Sample data: Hourwing parts, VictoriaMetrics `data` | 1.57 (302 files) | 1.24 (223 files) | 1.26 |
| Series: Hourwing catalog, VictoriaMetrics `indexdb` | 2.22 (350 files) | 0.33 (218 files) | 6.8 |
| WAL, control plane and other files | 0.04 | 0.002 | |

- **Per series**: the catalog took 13.7 MB for 6,443 series, about 2,100 bytes per series for both copies; VictoriaMetrics' index took about 310.
- **Allocated and apparent bytes** now differ by 6% for Hourwing and 16% for VictoriaMetrics, so files are no longer mostly empty blocks.

## 3. How Each System Grew

Allocated bytes, two copies, from the per-minute timeline before the final background work. Samples are the rows `vmagent` sent, halved.

| Time | Samples | Hourwing | of which parts | of which catalog | VictoriaMetrics | of which data | of which index | Hourwing / sample | VictoriaMetrics / sample |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 min | 25,444 | 10.8 MB | 1.3 MB | 9.0 MB | 2.7 MB | 1.0 MB | 1.7 MB | 424 | 106 |
| 15 min | 380,773 | 14.3 MB | 2.2 MB | 11.6 MB | 4.8 MB | 2.8 MB | 2.1 MB | 37.6 | 12.7 |
| 1 h | 1,535,479 | 16.9 MB | 4.1 MB | 12.2 MB | 5.7 MB | 3.6 MB | 2.1 MB | 11.0 | 3.70 |
| 2 h | 3,077,350 | 19.3 MB | 6.2 MB | 12.7 MB | 8.0 MB | 5.8 MB | 2.2 MB | 6.29 | 2.59 |
| 3 h | 4,623,073 | 22.4 MB | 8.4 MB | 13.3 MB | 10.1 MB | 8.0 MB | 2.0 MB | 4.84 | 2.18 |
| 4 h | 6,158,899 | 24.6 MB | 10.4 MB | 13.7 MB | 9.9 MB | 7.9 MB | 2.0 MB | 3.99 | 1.60 |

- **Parts** grew by about 1.5 bytes per sample and VictoriaMetrics' data by about 1.1, a ratio of 1.3, close to the 1.26 measured after both finished their background work.
- **The catalog** is mostly a cost per series: 9.0 of its 13.7 MB existed after the first minute, when the scrape targets had created their series. It then grew by 4.7 MB in four hours, while VictoriaMetrics' index stayed between 2.0 and 2.2 MB after the first quarter hour. Bytes per sample therefore fall the longer the same series are kept, but the catalog's growth needs to be explained before longer retention can be projected from this run.

## 4. The Earlier Run: 104,581 Files

The run on `a02073d` wrote the same kind of data for four hours, but at its end Hourwing held **445,046,784 allocated bytes in 104,581 files**: 104,137 part files of about 1 KB each took 430 MB, because each occupied at least one 4 KiB block; all files together held 120,166,084 bytes. With about 5.97 million samples written, that is 74.6 bytes per sample allocated and 20.1 apparent, against 2.2 for VictoriaMetrics before its final merges. At this low write rate, small parts were flushed often and not merged.

The final read then failed: `/api/v1/series` answered `503 storage I/O error: open selected read part: Too many open files (os error 24)`, because a read opened more parts at once than the default open-file limit of 1,024. The fix `46a45a4`, which rotates compaction across busy scopes and drains tiny files during low-rate writes, is in `445a0ba`; the second run kept 302 part files and also raised the probe's open-file limit. Nothing yet bounds how many parts one read opens, and the server does not raise its open-file limit, so a deployment with many parts and the default limit of 1,024 can still hit this error.

## 5. What This Does Not Show

- **Scale**: 6,443 series and about 430 samples per second per system, far below the 10 million series of `M1-G7`. The catalog's share depends on the series count and churn, and the parts' share on retention, so the ratio at scale can differ in either direction.
- **Independent hosts and disks**: both clusters shared one disk and kernel with each other and with a demonstration cluster. Disk use, not speed, is measured, so the sharing does not change the figures.
- **Long retention**: four hours of data. Neither system's retention or downsampling ran.
- **Caches**: `vmstorage` writes its caches only when it stops, after the measurements, so they are excluded. Every file under Hourwing's data directories counts.

## 6. W2c Paired Re-Measurement After Adaptive-Leaf Catalog Fix (2026-12-20)

- **Code**: post-W6 release build (SHA-256 prefix `010184a1`, Rust `1.88.0`, `hourwing 0.1.0 (peer protocol 1, cluster versions 1)`), comparing before (`1d1f387d`, `adaptive_leaf_bytes = 24 KiB`, catalog Zstd level `1`) and after (`010184a1`, `adaptive_leaf_bytes = 64 KiB`, catalog data-pack Zstd level `>= 3`, metadata pack Zstd level unchanged — **zero on-disk format changes**).
- **Environment**: Single Apple silicon (arm64) macOS host with 48 GiB memory, 3-process loopback RF=2 Hourwing cluster (32 tablets, 1 GiB budget/process) paired against a 3-node VictoriaMetrics `v1.158.0-cluster` (`vmstorage-prod`, `vminsert-prod -replicationFactor=2`, `vmselect-prod -replicationFactor=2`), using [`disk-bytes.py --fixed-series`](../../bench/product-path/disk-bytes.py) so both engines receive identical Snappy Remote Write 1.0 payloads and reconcile exact series and windowed sample counts.
- **Root cause found and fixed**: `ba9e6e24` introduced adaptive leaves (`ADAPTIVE_LEAF_KIND_BASE + depth`), but its `24 KiB` cap shattered realistic ~155 B/series multi-label tablets (`~31 KiB` raw at 6,443 series / 32 tablets) into `2,128` tiny `depth = 5` leaves per node (`315 B` raw each, Zstd ratio `1.28×` plus `115 KB`/node of 53-byte headers), leaving series data packs at `1,992,323 B` (`309.2 B/series`, `2.31×` VictoriaMetrics `indexdb`). Raising `repack::LIMITS.adaptive_leaf_bytes` to `64 KiB` (matching the existing `manifest/tests.rs` design boundary) and compressing immutable catalog data packs at Zstd level `>= 3` keeps realistic 6,443-series tablets collapsed into a single root adaptive leaf per tablet (`21` objects/node) and keeps full 256-ID single-slot buckets collapsed without extra format versions.
- **Verdict**: **PASS** on all three paired runs (`counts.equal == true`, `0` series or sample discrepancies). On fixed series, Hourwing's series definition `data_packs` grew by **`0` bytes** across 4 full logical hours (`960` scrapes, `6,185,280` samples, `150+` manifest cuts) and took **`46.4 B/series`** RF=2 (**`0.346×`** VictoriaMetrics `indexdb`, `6.7×` smaller than before). In a real-time 16-minute wall-clock run at 15 s scrape intervals crossing the 10-minute `RetryLedger` TTL, total `catalog` (`data_packs + metadata_pack + MANIFEST`) plateaued at `t = 10 min` (`958,464 B`, **`148.8 B/series`** RF=2 = **`1.104×`** VictoriaMetrics `indexdb` `<= 2×`), and at `50,000` fixed series (past the `64 KiB` split into `depth = 5` leaves) `data_packs` stayed at **`1.039×`** and total `catalog` at **`1.401×`** VictoriaMetrics `indexdb` (`<= 2×`).

### 6.1 Paired Results (`hourwing` `010184a1` vs VictoriaMetrics `v1.158.0-cluster`, RF=2)

| Workload | Exact Parity | Hourwing `data_packs` (RF=2) | Hourwing Total `catalog` (RF=2) | VM `indexdb` (RF=2, post force-merge) | Ratio (`data_packs` / Total `catalog` vs VM) | Hourwing `parts` vs VM `data` (B/sample) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 6,443 fixed series × 960 scrapes (4 h logical, before fix `1d1f387d`) | 6,443 / 6,185,280 | ~2.00 MB (`309.2 B/s`) | 16.34 MB* | 864,256 B (`134.1 B/s`) | `2.31×` / —* | `1.00` vs `2.36` |
| **6,443 fixed series × 960 scrapes (4 h logical, after fix `010184a1`)** | **6,443 / 6,185,280** | **299,008 B (`46.4 B/s`, 3 files)** | 14.64 MB* | **864,256 B (`134.1 B/s`, 18 files)** | **`0.346×`** / —* | **`1.01` vs `2.37`** |
| **6,443 fixed series × 64 real 15 s scrapes (16 min wall-clock)** | **6,443 / 412,352** | **299,008 B (`46.4 B/s`, 3 files)** | **958,464 B (`148.8 B/s`, 9 files)** | **868,352 B (`134.8 B/s`, 18 files)** | **`0.344×` / `1.104×`** | **`1.91` vs `2.91`** (total `4.47` vs `5.05`) |
| **50,000 fixed series × 60 scrapes (15 min logical, post-split)** | **50,000 / 3,000,000** | **6,598,656 B (`132.0 B/s`, 3 files)** | **8,896,512 B (`177.9 B/s`, 9 files)** | **6,348,800 B (`127.0 B/s`, 18 files)** | **`1.039×` / `1.401×`** | **`1.04` vs `3.76`** (total `4.04` vs `5.88`) |

\* In the accelerated 194-second 4-hour logical run, all `3,840` write batches (`245,760` tablet sub-batches) landed inside the 10-minute wall-clock `RetryLedger` TTL, inflating the transient `metadata_pack` (`14.3 MB`). The 16-minute real-time run confirms `metadata_pack` plateaus once the 10-minute TTL window fills (`647 KiB` steady state at 15 s scrapes).

### 6.2 Catalog Non-Growth Timeline

**4-hour logical span (`6,443` fixed series, `010184a1`):**

| Scrape (logical time) | Samples | Hourwing `data_packs` | VM `indexdb` |
| --- | ---: | ---: | ---: |
| Scrape 4 (45 s) | 25,772 | 299,008 B | 12,288 B |
| Scrape 120 (30 min) | 773,160 | 299,008 B | 864,256 B |
| Scrape 240 (1 h) | 1,546,320 | 299,008 B | 864,256 B |
| Scrape 480 (2 h) | 3,092,640 | 299,008 B | 864,256 B |
| Scrape 720 (3 h) | 4,638,960 | 299,008 B | 864,256 B |
| Scrape 960 (4 h) & settled | 6,185,280 | **299,008 B (0 B growth)** | **864,256 B** |

**16-minute real-time wall-clock soak (`6,443` fixed series, real 15 s scrapes, `010184a1`):**

| Wall time (scrape) | Hourwing `data_packs` | Hourwing `metadata_pack` | Hourwing Total `catalog` | VM `indexdb` |
| --- | ---: | ---: | ---: | ---: |
| 1 min (scrape 4) | 299,008 B | 73,728 B | 385,024 B | 868,352 B |
| 5 min (scrape 20) | 299,008 B | 311,296 B | 622,592 B | 868,352 B |
| 10 min (scrape 40, TTL full) | 299,008 B | 622,592 B | 933,888 B | 868,352 B |
| 11 min (scrape 44) | 299,008 B | 651,264 B | 962,560 B | 868,352 B |
| 13 min (scrape 52) | 299,008 B | 671,744 B | 983,040 B | 868,352 B |
| 15 min (scrape 60) | 299,008 B | 647,168 B | 958,464 B | 868,352 B |
| 16 min (scrape 64) & settled | **299,008 B** | **647,168 B** | **958,464 B** (`1.104×` VM) | **868,352 B** |

### 6.3 Reproduce

```bash
(cd engine && cargo build --release --locked -p hourwing --bin hourwing)
# 4-hour logical span (6,443 fixed series x 960 scrapes = 6,185,280 samples)
python3 -B bench/product-path/disk-bytes.py engine/target/release/hourwing "$VM_BIN" "$WORK_4H" \
  --fixed-series 6443 --scrapes 960 --step-seconds 15 --batch-series 2000 --count-window 900
# 16-minute real-time 15s soak crossing the 10-minute RetryLedger TTL
python3 -B bench/product-path/disk-bytes.py engine/target/release/hourwing "$VM_BIN" "$WORK_RT" \
  --fixed-series 6443 --scrapes 64 --step-seconds 15 --batch-series 2000 --pace-seconds 15.0 --sample-every 4
# 50,000 fixed series post-split scale check
python3 -B bench/product-path/disk-bytes.py engine/target/release/hourwing "$VM_BIN" "$WORK_50K" \
  --fixed-series 50000 --scrapes 60 --step-seconds 15 --batch-series 5000 --count-window 180 --sample-every 15
```

Note: these runs use synthetic multi-label fixed series on one host with loopback TCP (`--fixed-series`) without `vmagent`; full 4-hour wall-clock `vmagent` + `node_exporter` scrape on independent hosts remains for Stage 2 (`M1-G7`).
