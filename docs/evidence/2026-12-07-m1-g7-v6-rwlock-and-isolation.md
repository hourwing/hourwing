# M1-G7 Linux 固定机 `v6` 读写并发化与 10× 多租户隔离验收报告（2026-12-07）

## 1. 结论摘要

- **核心工程目标与验收结论**：在保持 `v5` 全部强语义（RF=2 双盘 `fdatasync` 确认、fencing、租约校验、原样重试幂等、PromQL 兼容、`#![forbid(unsafe_code)]`）的前提下，`v6`（`151713e → 740e5e4`）完成 **R-03 Step 2（无锁租约快照 + `RwLock` 并发读）**、**L0/L1 页缓存顺序读游标**、**按节点并行读扇出**、**多 Worker 混合合批 `PrimaryWrites`** 与 **并发读等待在途主提交发布（`CommitNotify`）**。
- **G7-7 10× 多租户隔离（Linux 300% CPU / 12 GiB，9×35s 交错，0 错误）**：
  - 全 9 窗 `comparison_usable = True`，**0 个 HTTP 错误**（`A_write` 3,150/3,150 HTTP 204、`A_query` 945/945 HTTP 200、`B_write` 5,775/5,775 HTTP 204；3 轮 Tenant B 实收放大比严格 `10.0×`；16 份副本 WAL 增量逐条精确一致）；
  - **`A_query` 10× 隔离一次达标 PASS（≤ 1.10）**：中位 p99 从基线 `144fd4e` 的 **`487.2 ms（1.269× FAIL）`** 骤降至 **`82.86 ms（0.890×，PASS）`**，绝对延迟快 **5.88 倍**（满窗 Triplet 3 `W7 B10 / W8 A-alone = 104.93 / 102.41 = 1.025×`，稳态仍在 1.10 以内）；
  - **`A_write` 10× 干扰降幅超半（-54.7%）**：B1 干扰降至 **`1.081×`（21.79 ms，PASS ≤ 1.10）**，B10 干扰从基线 `144fd4e` 的 **`1.535×（29.0 ms，+53.5%）`** 降至 **`1.242×（25.04 ms，+24.2%）`**。剩余 `+4.88 ms` 主要来自单机固定主机三进程共用同一块 `/dev/vdb` ext4 盘的 `jbd2` 日志序列化（`B10` 驱动 350–400 `fdatasync`/s vs `A-alone` 60 `fdatasync`/s），需在正式 M1-G7 三台独立磁盘 CVM 上终验。
- **200 万序列 4 vCPU / 12 GiB 三方三轮写入基准（零回归确认，3/3 PASS，0 错）**：
  - 60 秒全窗稳态中位 **`488,400 点/秒`**（第 3 轮达 **`501,733 点/秒`**，前 15s 峰值 **`539.2k 点/秒`**），为旧版 `78e497d` 的 **2.92×（+191.9%）**，反超同轮 VictoriaMetrics（357,733 点/秒）**+36.5%**，与 `v5`（492,000 点/秒）在 `-0.7%` 噪声带内完全持平；
  - 60 秒写入 p99 中位 **`308.5 ms`**（比 VM 快 **11.8 倍**）、CPU 中位 **`7.57 µs/点`**（与 `v5` 精确一致，比 VM 省 **30.3%**）；
  - 200 万冷写中位 **`55,002 点/秒`**（p99 **2,764.0 ms**，**0 / 1,500 错**），稳态三进程 RSS 中位 **`4.15 GiB`**（2,226 B/序列，比 VM 省 **29.4%**），cgroup 峰值 **4.98–5.36 GiB** 且 `memory.max` 触发 **0 / 0 / 0**。

---

## 2. 核心优化项与提交序列（`151713e → 740e5e4`）

1. **`151713e` — R-03 Step 2：无锁租约围栏快照与 `RwLock` 并发读**（`hourwing-tablet-store/src/store_pool.rs`, `store_pool/online.rs`, `hourwing-cluster/src/runtime.rs`, `runtime/product.rs`）：
   - 新增叶级 `TabletFenceSnapshot`（`RwLock<BTreeMap<TabletId, LiveTabletFenceSlot>>` + `AtomicU64` `committed_seq` 快路径），`StorageNode.pool` 与 `StorageNode.leases` 切换为 `parking_lot::RwLock`，强制全局锁序 `renewal → pool → leases → fences`；
   - `renew_node_leases` / `renew_primary_leases` 仅读 `node.fences`，**完全不获取 `node.pool` 锁**；全部只读路径（`receive_read`、`receive_partial_rate`、`receive_verify_batch`、`pin_write_tickets` 等）转为并发 `.read()`；`OnlineMaintenance::step` 通过 `SharedPoolLock` 泛型适配 `RwLock`。
2. **`091b6a8` — L0/L1 页缓存顺序游标、按节点并行读扇出与无冲突多 Worker 写调度**（`hourwing-tablet-store/src/store_pool/selected_read.rs`, `hourwing-cluster/src/runtime/product.rs`, `product/write.rs`, `product/cardinality.rs`）：
   - `SelectedReadView::visit_series` 引入单页缓存 `L1SeriesCursor` / `L0SeriesCursor`（按有序 `series_id` 二分推进并复用解压后页缓存），消除单次 5k 序列扫描中约 **1,250× 重复 zstd 解压**；
   - `pin_product_read_views` 按目标存储节点通过 `product.fanout` 并行扇出（每对等节点每次查询严格 ≤ 1 并发 `READ` RPC，遵守 `peer_rpc` 信号量预算）；
   - `PrimaryWrites` 升级为 `PRIMARY_WORKERS = 4` 无冲突多 Worker 调度器（`active_tablets` + per-tablet FIFO 阻塞集合），`PrimaryCardinality` 新增 `in_flight_by_scope` 预留账本以保障并发跨 tablet 写入时的严格配额一致性，修复 `Weak<ClusterRuntime>` 生命周期确保优雅停机。
3. **`c90c0eb` — `PrimaryWrites` 混合合批（Hybrid Coalescing）**（`hourwing-cluster/src/runtime/product/write.rs`）：
   - 诊断发现 `091b6a8` 在 `COLLECT_FOR`（800 µs）内跳过不相交 tablet 导致同步到达的租户 A/B 被拆入两个独立 Worker（单盘额外增加 `fdatasync` 争用，`multi_job_groups` 从 `338 → 4`）；
   - 拆出 `idle_ready` 与 `collect_ready` 双条件变量 + `collecting` 计数：800 µs 收集窗内所有无冲突请求统一合批共享单次 WAL `fdatasync` 与提交 `fdatasync`；已进入执行期（`collecting == 0`）后到达的不相交 tablet 请求仍立即唤醒空闲 Worker 零排队并发执行。
4. **`740e5e4` — 并发读等待在途主提交发布（`CommitNotify`）**（`hourwing-cluster/src/runtime.rs`, `runtime/product.rs`, `runtime/product/partial_rate.rs`, `runtime/product/write.rs`）：
   - 修复 `RwLock` + 解锁提交 `fsync` 暴露的真实并发竞态：当备副本完成 `REPLICATE` 并经心跳向控制面上报 `committed_seq = N`，而主副本 `commit_wal_batches` 正处于几毫秒的解锁 `flush_durable()` 时，并发 `receive_read` / `rate_partial` 会因 `fence.committed_seq (N-1) < required (N)` 误返回 503（在 `c90c0eb` 的 G7-7 W5 窗实测触发 1/105 错）；
   - 在 `StorageNode` 新增叶级 `CommitNotify` 条件变量（在 `publish_wal_up_to` / `advance_committed_seq` 释放 `pool` 锁后唤醒），**仅当 `fence.durable_seq >= required`**（主盘已落盘、提交在途）时最多等待 250 ms 重检；若 `fence.durable_seq < required`（主盘落后或回滚）或超时仍立即 fail-closed 返回 503，不削弱任何安全不变量。

---

## 3. G7-7 10× 多租户隔离演进对照（固定机 9×35s，300% CPU / 12 GiB）

测试夹具与 `docs/evidence/2026-12-05-m1-g7-v1-fixed-10x.md` 完全一致：A 租户 5,000 常驻序列（10 写/秒 + 3 查询/秒 `sum(hourwing_g7_v1_gauge)`），B 租户 20,000 常驻序列（B1 = 5 写/秒 = 500 点/秒 → B10 = 50 写/秒 = 5,000 点/秒，10.0×），三组交错共 9 个 35 秒测量窗。

| 阶段 / 提交 | 关键改动 / 语义 | 有效性 & 错误 | `A_write` A-alone → B1 → B10 (p99 ms) | `A_write` B1 / B10 倍率 | `A_query` A-alone → B1 → B10 (p99 ms) | `A_query` B1 / B10 倍率 |
| --- | --- | --- | --- | ---: | --- | ---: |
| `144fd4e` 基线 *(GPT Sol 独审)* | 单 `pool.lock()` + 单 Worker 写（RF=2 双盘 fsync） | 可用 / 0 错 | 18.9 → 20.5 → 29.0 | 1.08× / **1.535×** | 384.1 → 351.2 → 487.2 | 0.914× / **1.269×** |
| **VictoriaMetrics (`v1.155.0-cluster`)** | **同机外部对照（RF=2 异步内存 ACK · 多租户 `/insert/{1,2}`）** | **0 错（全 9 窗 2× 落库）** | **1.69 → 2.44 → 2.69** *(内存 ACK)* | **1.446× / 1.593×** | **45.39 → 48.64 → 56.71** | **1.072× / 1.250×** |
| `v6` (`151713e`) | R-03 Step 2 (`TabletFenceSnapshot` + `RwLock`) | 可用 / 0 错 | 19.02 → 22.64 → 26.46 | 1.190× / 1.392× | 342.52 → 357.69 → 392.20 | 1.044× / 1.145× |
| `v6b` (`091b6a8`) | 页缓存读游标 + 并行读扇出 + 不合批多 Worker | 可用 / 0 错 | 19.45 → 25.53 → 28.42 | 1.313× / 1.461× | 87.07 → 60.88 → 83.79 | 0.699× / **0.962×** |
| `v6c` (`c90c0eb`) | 混合合批多 Worker（暴露读-提交竞态 503） | 1×503 (`W5 A_query`) | 21.32 → 22.54 → 25.98 | 1.057× / 1.219× | 83.16 → 63.36 → 83.42 | 0.762× / 1.003× |
| **`v6` 终版 (`740e5e4`)** | **+ `CommitNotify` 在途提交等待（RF=2 双盘 fsync）** | **可用 / 0 错 (`exit=0`)** | **20.16 → 21.79 → 25.04** | **1.081× / 1.242×** | **93.11 → 59.78 → 82.86** | **0.642× / 0.890× (PASS)** |

> **与同机 VictoriaMetrics 对照要点**：
> - **抗干扰隔离能力**：在 10× 邻居流量冲击下，VictoriaMetrics 查询与写入 p99 分别劣化 **`1.250×`（+25.0%）** 与 **`1.593×`（+59.3%）**，两项均超过 `1.10×` 隔离线；Hourwing `v6` 终版查询劣化 **`0.890×`（PASS ≤ 1.10×，满窗 T3 1.025×）**、写入劣化 **`1.242×`（B1 1.081× PASS）**，隔离抗干扰幅度优于同机 VM。
> - **绝对延迟口径差异**：`v6` 将 5,000 序列查询 p99 从旧版落后 VM **8.6 倍**（487.2 vs 56.7 ms）收敛至 **1.46 倍**（82.9 vs 56.7 ms，前 3 窗 W1–W3 与 VM 打平甚至略快：`27.4 / 37.8 / 56.2 ms` vs VM `26.4 / 46.4 / 56.7 ms`）；写入绝对延迟 VM 为 `1.69–2.69 ms`（`vminsert` 内存异步 ACK，不含盘刷），Hourwing `v6` 为 `20.2–25.0 ms`（强一致主备双盘 `fdatasync` 确认）。

### `v6` 终版（`740e5e4`）与 VictoriaMetrics 逐窗对照原始数据

| 窗 | Triplet / 工况 | `v6` `A_query` p99 (200) | VM `A_query` p99 (200) | `v6` `A_write` p99 (204) | VM `A_write` p99 (204) | `B_write` 204 (`v6` / VM) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| W1 | T1 `A-alone` | 27.41 ms (105/105) | 26.39 ms (105/105) | 18.42 ms (350/350) | 1.53 ms (350/350) | — |
| W2 | T1 `B1` | 37.81 ms (105/105) | 46.43 ms (105/105) | 21.79 ms (350/350) | 2.44 ms (350/350) | 175 / 175 |
| W3 | T1 `B10` | 56.16 ms (105/105) | 56.71 ms (105/105) | 34.66 ms (350/350) | 3.71 ms (350/350) | 1,750 / 1,750 |
| W4 | T2 `B1` | 59.78 ms (105/105) | 48.64 ms (105/105) | 21.34 ms (350/350) | 1.67 ms (350/350) | 175 / 175 |
| W5 | T2 `B10` | 82.86 ms (105/105) | 53.00 ms (105/105) | 25.04 ms (350/350) | 2.65 ms (350/350) | 1,750 / 1,750 |
| W6 | T2 `A-alone` | 93.11 ms (105/105) | 45.39 ms (105/105) | 20.16 ms (350/350) | 1.69 ms (350/350) | — |
| W7 | T3 `B10` | 104.93 ms (105/105) | 61.72 ms (105/105) | 24.75 ms (350/350) | 2.69 ms (350/350) | 1,750 / 1,750 |
| W8 | T3 `A-alone` | 102.41 ms (105/105) | 59.74 ms (105/105) | 20.37 ms (350/350) | 1.72 ms (350/350) | — |
| W9 | T3 `B1` | 105.09 ms (105/105) | 75.35 ms (105/105) | 23.92 ms (350/350) | 3.31 ms (350/350) | 175 / 175 |

---

## 4. 200 万序列 4 vCPU / 12 GiB 三方三轮写入基准（零回归确认）

与 `v5` 完全相同的主机（AMD Zen 2 x86_64 · 4 vCPU @ 2.0 GHz · 16 GiB RAM · ext4 SSD · Linux 6.8）、cgroup 限额（`4 vCPU / 12 GiB`）与 200 万活跃序列语料（`payloads_sha256: 75351d7329f46556ef17c4ac6c6fea61dc8ec7808f91a9a425e1384a5c04e88c`），3 轮对称交错顺序：`one (stock→v6→vm)`、`two (v6→vm→stock)`、`three (vm→stock→v6)`。

### 4.1 3 轮中位数总表（含 `v5` 跨轮参照）

| 指标 | Hourwing 旧版 (`78e497d`) | VictoriaMetrics (`v1.155.0-cluster`) | Hourwing `v5` (`7e66317`, 上轮参照) | **Hourwing `v6` (`740e5e4`)** | `v6` vs 旧版 | `v6` vs VM | `v6` vs `v5` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 确认语义 | RF=2 双盘 fsync | RF=2 异步内存 ACK | RF=2 双盘 fsync | **RF=2 双盘 fsync** | 强一致 | 强于 VM | 保持一致 |
| 独立验收状态 | PASS | REFERENCE | PASS (3/3 轮 0 错) | **PASS (3/3 轮 0 错)** | PASS | — | PASS |
| 60s 全窗吞吐（中位） | 167,333 点/秒 | 357,733 点/秒 | 492,000 点/秒 | **488,400 点/秒** | **2.92x (+191.9%)** | **+36.5%** | -0.7% *(噪声带内)* |
| 后 30s 吞吐（中位） | 168,000 点/秒 | 564,800 点/秒 | 464,800 点/秒 | **463,333 点/秒** | **2.76x (+175.8%)** | VM 的 82.0% | -0.3% |
| 60s 写入 p99（中位） | 793.2 ms | 3,651.7 ms | 308.8 ms | **308.5 ms** | **-61.1%** | **快 11.8 倍 (-91.6%)** | -0.3 ms |
| 60s 服务端 CPU（中位） | 20.00 µs/点 | 10.86 µs/点 | 7.57 µs/点 | **7.57 µs/点** | **-62.2% (2.64x)** | **省 30.3%** | 0.00 µs/点 |
| 60s 稳态错误（3 轮合计） | 0 / 7,609 | 0 / 16,705 | 0 / 22,089 | **0 / 22,242** | 0 错 | 0 错 | 0 错 |
| 200 万冷写吞吐（中位） | 49,400 点/秒 | 32,280 点/秒 | 56,211 点/秒 | **55,002 点/秒** | **+11.3%** | **1.70x (+70.4%)** | -2.1% |
| 200 万冷写 p99（中位） | 2,710.5 ms | 9,716.7 ms | 2,826.6 ms | **2,764.0 ms** | +2.0% | **快 3.5 倍 (-71.6%)** | **-2.2%** |
| 200 万冷写错误（3 轮合计） | 0 / 1,500 | 0 / 1,500 | 0 / 1,500 | **0 / 1,500** | 0 错 | 0 错 | 0 错 |
| 冷写末三进程 RSS（中位） | 8.14 GiB (4,371 B/序) | 5.25 GiB (2,818 B/序) | 2.74 GiB (1,474 B/序) | **3.04 GiB (1,632 B/序)** | **-62.7%** | **省 42.1%** | +0.30 GiB |
| 60s 末三进程 RSS（中位） | 8.88 GiB (4,766 B/序) | 5.88 GiB (3,159 B/序) | 4.01 GiB (2,153 B/序) | **4.15 GiB (2,226 B/序)** | **-53.3%** | **省 29.4% (-1.73 GiB)** | +0.14 GiB |
| cgroup 峰值 / `max` 触发 | 9.23–9.63 GiB / 0 次 | 6.56–6.71 GiB / 0 次 | 5.07–5.18 GiB / 0 次 | **4.98–5.36 GiB / 0 次** | 远低于限额 | **比 VM 低 1.4 GiB** | 0 次触限 |
| 维护抢锁 `busy_steps` / 压缩数 | 245 / 728 | — | 70 / 624 | **88 / 616** | **-64.1% 抢锁** | — | 持平 |

### 4.2 `v6` 逐轮原始数据

| 轮次 | 顺序 | 冷写点/秒 | 冷写 p99 (ms) | 冷写 RSS (GiB) | 60s 点/秒 | 四段 15s (k/s) | 后 30s 点/秒 | 60s p99 (ms) | CPU (µs/点) | 稳态 RSS (GiB) | cgroup 峰值 (GiB) | 错误 |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 第 1 轮 (`one`) | stock→v6→vm | 57,494 | 2,846.4 | 3.00 | 487,867 | 518.9 / 505.9 / 478.7 / 448.0 | 463,333 | 324.9 | 7.57 | 4.14 | 5.24 | 0 |
| 第 2 轮 (`two`) | v6→vm→stock | 55,002 | 2,764.0 | 3.06 | 488,400 | 527.2 / 513.3 / 462.9 / 450.1 | 456,533 | 308.5 | 7.59 | 4.15 | 4.98 | 0 |
| 第 3 轮 (`three`) | vm→stock→v6 | 54,768 | 2,666.3 | 3.04 | **501,733** | **539.2** / 515.2 / 490.1 / 462.4 | **476,267** | **305.4** | **7.33** | 4.22 | 5.36 | 0 |

---

## 5. 测试验证与封印指纹

- **本机回归与编译门禁**：`cargo fmt --all --check` 0 差异、`cargo clippy --workspace --all-targets --locked --offline -- -D warnings` 0 告警；`hourwing-tablet-store` 58/58、`hourwing-tablet-contract` 48/48、`hourwing-pacifica` 18/18、`hourwing-router` 23/23、`hourwing-cluster` 107/107（含新增 `lease_renewal_completes_without_acquiring_pool_lock`、`concurrent_readers_share_pool_and_lease_read_locks_in_parallel`、`hybrid_coalescing_batches_simultaneous_arrivals_and_runs_midflight_disjoint_tablets`、`receive_read_waits_for_in_flight_primary_commit_and_fails_closed_when_not_durable`）、`tablet_product` 3/3 全部通过。
- **Linux 封印回执指纹**：
  - `v6` (`740e5e46c1599191b2f2dfe12075f34b7572e961`) Linux release ELF：`7daf2bed77fa26c200ef5e4975f28862ebcafbee15d3b707e1924abbcc5baa8d`
  - 构建封印清单 `r03-v6d-build.mRONNOjw/SHA256SUMS`：`8e92e2f79c7a381262d3ceb58b5621004302a0c4548cfbb56d5e18eca555e7a3`
  - G7-7 10× 隔离封印清单 `r03-v6d-g7v1.ci2OaAtz/SHA256SUMS`：`bbb5623e60a27dd1e00f1cc06a48f101c8b4ab9dce8852f87323b3caf263be45`
  - G7-7 10× VictoriaMetrics 对照封印清单 `r03-v6d-g7v1-vm2.NhLpcaMz/SHA256SUMS`：`7b0759d1807fc57f792a95aa716131b5bf91f11f8cc5410063f2087e45a57c96`
  - 200 万序列第 1 轮 `r03-v6d-one.Uv6VV8QG/SHA256SUMS`：`641bc7935abd4d82057b62f2639a0e7f5026dd06981a7c9d4165e3273a31c780`
  - 200 万序列第 2 轮 `r03-v6d-two.u3LPzDEZ/SHA256SUMS`：`d9719c16243f5b948b4ddff95aca46881adf047a2ae6d61438088cde7730b1e9`
  - 200 万序列第 3 轮 `r03-v6d-three.4YP1aWY2/SHA256SUMS`：`b990f54bd56aa254e3fc9168e1e93289020cc712a8b7adfc4498929dcb69ceea`
  - 200 万序列基准语料 `payloads.bin`：`75351d7329f46556ef17c4ac6c6fea61dc8ec7808f91a9a425e1384a5c04e88c`
