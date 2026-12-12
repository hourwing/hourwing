# M1-G3 on the Product Engine

- **Date**: 2026-12-13
- **Code**: `a02073d` plus the new benchmark `engine/crates/hourwing-tablet-store/examples/shared_wal_bench.rs`, release build with Rust 1.88.0. The storage code is unchanged from `a02073d`.
- **Environment**: the fixed Linux build host, the platform of record for `M1-G3`: 4 vCPU at 2.0 GHz, 16 GiB, Ubuntu 24.04, kernel 6.8, ext4 on a cloud disk whose `fdatasync` takes about 2 ms. A demonstration cluster ran on the same host throughout and used about 1.3 of the 4 vCPUs (load average 4 to 8). The [2026-12-02 run](2026-12-01-m1-g3-shared-wal-bench.md#9-固定-linux-主机复测2026-12-02) of the removed engine used the same host.
- **Verdict**: **Fails.** On the product engine, one node-wide WAL shared by 16 or 32 tablets no longer keeps the throughput, tail latency and sync count of a node that writes one tablet: 3 of 12 checks pass. With 16 tablets throughput is 0.82 to 0.91 of the one-tablet baseline, with 32 tablets 0.55 to 0.73, and p99 is up to 2.3 times the baseline. Each additional tablet in a request costs 11 to 15 µs of CPU, and that work runs under the storage pool's single lock, so with eight concurrent requests fewer of them share each `fdatasync`. The shared WAL itself remains the right design: one WAL per tablet is 4 to 17 times slower. The removed engine passed 12 of 12 checks on this host.

## 1. The Benchmark

`shared_wal_bench.rs` writes requests of 2,048 float samples over 16,384 active series (4,096 slots with 4 series each) through `PersistentTabletPool`'s three-phase write path, the path a storage node takes for the primary copy of a write: prepare under the pool lock, encode and sync through the WAL outside it, publish under the lock again.

| Scenario | Tablets | WALs | One request |
| --- | ---: | ---: | --- |
| `1_tablet_baseline` | 1 | 1 | one sub-batch of 2,048 samples |
| `shared_wal_16_coalesced` | 16 | 1 | one batch with 16 sub-batches of 128 samples |
| `shared_wal_32_coalesced` | 32 | 1 | one batch with 32 sub-batches of 64 samples |
| `16_separate_wals`, `32_separate_wals` | 16, 32 | 16, 32 | one batch per pool, written one pool after another (the counterfactual without a shared WAL) |

Each scenario and concurrency (1 and 8 threads) runs 64 warmup requests and three measured rounds of 256, each in a fresh directory: open the pools, register the tablets as primaries, write every series once with its definition (not timed), then send the round's requests. After each round the pools are closed and checked cold: every WAL segment scans without a torn tail, each tablet's sequence numbers run contiguously from 1, the samples match an order-independent digest of everything acknowledged and the pools reopen through recovery. Syncs are counted by `RealFs` (file and directory syncs), WAL segments rotate at 32 MiB, and no maintenance runs. The parameters match the [original benchmark](2026-12-01-m1-g3-shared-wal-bench.md).

[`tools/g3_gate.py`](../../tools/g3_gate.py) judges the receipts against the confirmed thresholds in `docs/gates.json`: for each concurrency, both shared scenarios need at least 0.95 of the baseline's samples/s (`G3-1`), at most 1.10 times its p99 (`G3-2`) and no more syncs per request than the baseline plus one group commit per round (`G3-3`), using the median ratio across receipts. The confirmed baseline, `1_wal_baseline`, was the removed engine's WAL writer without tablet framing. The product engine writes its WAL only through the pool, so `1_tablet_baseline` is the same pool path with one tablet that owns every series. It pays one tablet's framing and checks, which makes it a more lenient baseline than the old one.

## 2. Results

Three runs, one after another. A cell gives the median of the three receipts and, for throughput, their range.

| `c` | Scenario | Samples/s | p50 (ms) | p99 (ms) | Syncs per request |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | `1_tablet_baseline` | 841k (701k–877k) | 2.23 | 5.1 | 1.000 |
| 1 | **`shared_wal_16_coalesced`** | **722k** (706k–767k) | 2.52 | 5.6 | 1.000 |
| 1 | **`shared_wal_32_coalesced`** | **604k** (589k–609k) | 3.00 | 8.2 | 1.000 |
| 1 | `16_separate_wals` | 69k | 28.9 | 41.1 | 16.0 |
| 1 | `32_separate_wals` | 36k | 55.8 | 76.3 | 32.0 |
| 8 | `1_tablet_baseline` | 1,961k (1,773k–2,043k) | 7.9 | 13.6 | 0.254 |
| 8 | **`shared_wal_16_coalesced`** | **1,455k** (1,452k–1,630k) | 10.2 | 22.8 | 0.305 |
| 8 | **`shared_wal_32_coalesced`** | **1,056k** (1,003k–1,073k) | 14.6 | 33.8 | 0.445 |
| 8 | `16_separate_wals` | 336k | 48.2 | 65.0 | 15.9 |
| 8 | `32_separate_wals` | 182k | 87.9 | 120.4 | 31.9 |

`g3_gate.py`, median ratio across the three receipts:

| `c` | Scenario | Throughput (≥ 0.95) | p99 (≤ 1.10) | Syncs over the allowance (≤ 0) |
| ---: | --- | ---: | ---: | ---: |
| 1 | `shared_wal_16_coalesced` | 0.912 **fail** | 1.095 pass | −0.004 pass |
| 1 | `shared_wal_32_coalesced` | 0.725 **fail** | 1.631 **fail** | −0.004 pass |
| 8 | `shared_wal_16_coalesced` | 0.821 **fail** | 1.427 **fail** | +0.047 **fail** |
| 8 | `shared_wal_32_coalesced` | 0.547 **fail** | 2.316 **fail** | +0.184 **fail** |

Every round passed its cold check. The WAL took 28.5 bytes per sample with one tablet, 29.3 with 16 and 30.1 with 32, about 100 bytes of framing per sub-batch.

## 3. Where the Time Goes

- **CPU per tablet.** With one thread, every scenario issues exactly one `fdatasync` per request and writes almost the same bytes, so the gap is work per sub-batch. A diagnostic run on `tmpfs`, where a sync costs almost nothing, made on the same host while a disk usage probe ran there, measured 473 µs per request with one tablet, 704 µs with 16 and 812 µs with 32: each additional sub-batch costs 11 to 15 µs, 0.23 ms per request at 16 tablets and 0.34 ms at 32. On the cloud disk the one-thread p50 grew by 0.29 ms and 0.77 ms, so this CPU time explains most of the 16-tablet gap and less than half of the 32-tablet gap; the run does not break down the rest.
- **Serialized under the pool lock.** The prepare phase (checks, sequence allocation, staged tablet state) and the publish phase run per sub-batch under the pool's single lock. On `tmpfs` with eight threads the shared pool reached 0.54 of the baseline at 16 tablets and 0.37 at 32, while 16 and 32 separate pools, each with its own lock, reached 0.85 and 0.62. On the cloud disk, requests wait longer for the lock, fewer of them reach the WAL during one sync, and each sync covers fewer requests: 0.445 syncs per request at 32 tablets instead of 0.254. Throughput falls and p99 grows with it.
- **Against the removed engine.** On the same host the removed engine wrote 32 tablets at 2.47 million samples/s with eight threads, a p99 of 10.0 ms and 0.250 syncs per request, at or above its own baseline. The product engine writes 1.06 million, with a p99 of 33.8 ms. Its one-tablet baseline (1.96 million) is close to the old WAL baseline (2.21 million), so the loss comes from the per-tablet work, not from the WAL.
- **The shared WAL decision (D12) holds.** Against one WAL per tablet, the shared WAL is 10.5 and 16.8 times faster with one thread and 4.3 and 5.8 times faster with eight, with 3 to 9 times lower p99.

## 4. What It Does Not Cover

- **Background load.** The demonstration cluster shared the host. The baseline's own spread with one thread was 701k to 877k samples/s, which makes the 16-tablet ratio at one thread (0.82 to 1.01 across receipts) uncertain. The 32-tablet ratios and every ratio with eight threads lie far outside that spread, and the `tmpfs` run shows the same order.
- **Only the primary's local write.** The benchmark covers the foreground WAL path of one pool: no replication, maintenance, queries or lease renewals contend for the lock, as they do on a storage node.
- **Where inside the lock.** The run does not split the time between the prepare and publish phases. The [write-path lock split proposal](../design-proposals/write-path-lock-split.md) has already moved `fdatasync` out of the pool lock; its step 0, lock-holder labels, would show which per-sub-batch work to move or batch next.

## 5. Reproduce

```bash
cd engine
cargo build --release --locked -p hourwing-tablet-store --example shared_wal_bench
for n in 1 2 3; do
  target/release/examples/shared_wal_bench --work-dir "$WORK/g3-$n" --json-out "g3-$n.json" --git-head "$(git rev-parse --short HEAD)"
done
python3 -B ../tools/g3_gate.py g3-1.json g3-2.json g3-3.json
```

The [receipts](2026-12-13-m1-g3-product-engine.json) hold the three runs on the cloud disk and the `tmpfs` diagnostic, with every round.
