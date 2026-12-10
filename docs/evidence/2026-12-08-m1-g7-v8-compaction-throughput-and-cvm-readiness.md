# M1-G7 Linux 固定机 `v8` 后台压缩降载、写查双提速与三机前就绪加固报告（2026-12-08）

## 1. 结论摘要

- **核心工程目标与验收结论**：在完整保留 RF=2 双盘 `fdatasync` 强确认、fencing、租约校验、原样重试幂等、Prometheus 3.16.0 全量兼容与 `#![forbid(unsafe_code)]` 的前提下，`v8`（`cfe1161`）针对 `v7` 4 vCPU 93% 饱和的后台压缩/归并 CPU 瓶颈完成系统性重构，并同步补齐三台独立 CVM 正式 M1-G7 测试前的网络并发、云盘超时、探针与观测加固。
- **200 万活跃序列 4 vCPU / 12 GiB 三方三轮写入对照（`stock` vs `v8` vs `VictoriaMetrics v1.158.0-cluster`，3/3 PASS，0 错）**：
  - **60s 全窗稳态吞吐**：中位 **`529,467 点/秒`**（3 轮 529.5k / 530.1k / 528.4k，极差 0.3%，0 / 23,892 错），较 `v7`（`484,267`）跃升 **`+9.3%`（+45,200 点/秒）**，超最新 **`VM v1.158.0-cluster`（`429,733`）`+23.2%`（+99,733 点/秒）**，为旧版 `78e497d`（`166,467`）的 **`3.18×`**；前两段 15s 峰值达 **`556–566k 点/秒`**。
  - **后 30s 纯稳态吞吐**：中位首次突破 50 万至 **`504,267 点/秒`**（较 `v7` `465,333` 提升 **`+8.4%`**，为旧版 `3.03×`），在 RF=2 双盘同步 `fdatasync` 强语义下达到 VM 内存异步 ACK（`574,667`）的 **`87.7%`**。
  - **60s 写入 p99 延迟**：中位 **`301.9 ms`**（第 1 轮 `292.9 ms`），较 `v7`（`309.7 ms`）再降 `2.5%`，比 `VM v1.158.0`（`3,462.9 ms`）快 **`11.5×`（-91.3%）**。
  - **60s 稳态 CPU 能效**：降至 **`6.80 µs/点`**（较 `v7` `7.66` 再降 **`11.2%`**，比 `VM v1.158.0` `9.06` 省 **`24.9%`**，为旧版 `20.19` 的 **`2.97×`**）。
  - **200 万序列冷写**：中位 **`60,221 点/秒`**（较 `v7` `54,502` 提升 **`+10.5%`**，超 `VM v1.158.0` `51,440` **`+17.1%`**），冷写 p99 **`2,741.6 ms`**（快 VM `6,216.0 ms` **`2.27×`**），3 轮 0 / 1,500 错。
  - **200 万稳态三进程 RSS**：中位 **`4.28 GiB`**（`2,298 B/序列`，仍比 `VM v1.158.0` `4.90 GiB` 省 **`12.7%` / -0.62 GiB**），cgroup 峰值 `5.14–5.39 GiB`，`memory.max` 触发 **`[0, 0, 0]`**。
- **预填充 5 分钟稳态 G7-7 10× 多租户隔离（300% CPU / 12 GiB，8 切片预填充 + 9×35s，0 错，`exit=0`）**：
  - 复用线程局部 `ZSTD_DCtx` 与 48 KiB 数据页使 5,000 序列全 5m `sum()` 查询延迟再度大降：中位 p99 从 `v7` 的 `16.24 → 17.25 ms` 降至 **`12.86 → 13.79 ms`**（较 `v7` 再快 **`-20.8%`**，比 `VM v1.158.0` `55.08 → 55.41 ms` 快 **`4.28×` / `4.02×`**，较旧基线 `144fd4e` 快 **`35.3×`**）。
  - **10× 查询隔离**：`1.072×`（`+0.93 ms`，**PASS ≤ 1.10×**；全部 3 轮 Triplet 严格满足 `B10 > A-alone`：`1.036×`、`1.004×`、`1.072×`，9 窗波动仅 `12.20–13.96 ms`）。
  - **10× 写入隔离**：`16.08 → 20.60 ms`（`1.281×`，绝对 p99 优于 `v7` `17.34 → 21.36 ms`，抗干扰显著优于 `VM v1.158.0` `2.173×`）。
- **分布式 PromQL 3.16.0 全量兼容审计（`cfe1161`）**：**2,434 / 2,434 PASS（100%）**，**23,312 / 23,312 检查项通过**，**13 / 13 承诺组（121 / 121）PASS**，**31 / 31 `use-start-timestamps` PASS**（`audit_replay.py --require-commitments` 退出码 `0`）；全仓 `cargo fmt`、`cargo clippy --workspace --all-targets --locked --offline -- -D warnings` 0 告警，`hourwing-tablet-store`、`hourwing-promql`、`hourwing-cluster`（109/109）与 `tablet_product`（3/3）全部通过。
- **三机前混合读写与故障恢复短测（`r03-v8-preflight`，实机 3 进程 RF=2，PASS `exit=0`）**：
  - 覆盖 3 节点 `/health`、`/-/healthy`、`/-/ready`、`/metrics`（含 `text/plain; version=0.0.4` 与新增查询/主写/发布指标）；
  - 混合写入 + 即时/范围 PromQL + 标签发现 + 录制规则评估回写与跨入口告警校验 + **24 并发突发 PromQL 查询（24/24 PASS，0 `503`）**；
  - 节点 3 强杀 `SIGKILL`（`-9`）期间节点 1/2 维持多数派 `/-/ready` 200，原盘重启 **`0.16s`** 恢复就绪；节点 2 `SIGTERM` 优雅排空退出码 **`0`** 且原盘重启 **`0.16s`** 恢复；全部 **93 / 93** 跨入口账本对账与 **32 / 32** tablet RF=2 提交水位一致，**0 缺失、0 错值、0 重复**。

---

## 2. 核心优化与三机前加固清单（`cfe1161`）

### 2.1 后台压缩与编解码降载（零盘格式破坏、零语义弱化）
1. **Zstd 上下文与缓冲区复用 + 单遍 CRC32C**（`hourwing-tablet-store/src/codec.rs`, `l0_part.rs`, `l1_part.rs`）：
   - `build_encoded_sample_section` 为整份 part 复用单一 `zstd::bulk::Compressor` 与 `raw_buf`/`comp_buf`/`run_ranges` 缓冲区，消除每分钟 ~15 万次 `ZSTD_CCtx` 创建销毁与 ~45 万次 `Vec` 分配；
   - 解压侧通过线程局部 `ZSTD_DECOMPRESSOR` 与 `decode_samples_page_into` 复用 `ZSTD_DCtx` 与缓冲，并在 L0/L1 全量归并读取时直接写入目标向量（消除每页临时 `Vec<TimedSample>`），同步加速压缩归并与 PromQL 读盘；
   - 通过 `crc32c_append(inner_crc, &inner_crc_bytes)` 消除每页编/解码各一次整页重复 CRC32C 扫描（比特级兼容原格式）。
2. **短暂 L0 启用标准 Zstd 快速负档位 `-3` + 48 KiB 数据页**（`codec.rs`, `store_pool/online.rs`）：
   - `normalize_zstd_level` 允许透传标准 Zstd 负档位，仅在 `OnlineMaintenance` 写短暂 L0 检查点时采用 `-3`（标准 Zstd 帧，完全兼容现有解压器），持久化 L1+ part 与 manifest 保持 `zstd_level = 1`；
   - 将 `TARGET_PAGE_RAW_BYTES` 从 `24 KiB` 提升至 `48 KiB`（严格在既有 `MAX_SAMPLES_PER_PAGE = 2048` 边界内），页数与 Zstd 帧开销减半且压缩率更优。
3. **消除 `O(N log S)` `BTreeMap`、重复排序与样本克隆**（`codec.rs`, `compaction.rs`, `store_pool/online.rs`）：
   - `build_encoded_sample_section` 增加 `is_sorted_by` 快路径跳过归并后二次排序，未排序时改用 `sort_unstable_by`，并按连续 `series_id` 游程线性构造 `series_time_bounds` 与 `series_bitmap`（零 `BTreeMap`）；
   - `dedup_samples_lww` 改为 `sort_unstable_by` + 原地压缩（零新 `Vec` 分配、零 `TimedSample::clone()`）；`Work::checkpoint_prefix` 缓存当前 `ScopeId` 规避逐行 `BTreeMap` 查找。
4. **WAL 分段与在线维护合批调优**（`store_pool/online.rs`, `hourwing-cluster/src/product.rs`）：
   - 生产节点 `max_wal_segment_bytes` 从 `8 MiB` 升至 `32 MiB`（减少 4× WAL 轮转与 `sync_dir`）；在线维护周期从 `500 ms` 调至 `1000 ms`，`L0_INPUTS_PER_TABLET` `2 → 4`、`L0_SPLITS_BEFORE_L1_MERGE` `3 → 6`，实测 60s 内 `l1_merges` 下降 ~48%、写放大与 `MANIFEST` 刷盘显著降低且 RSS 保持在 `4.28 GiB`。

### 2.2 三机正式测试前就绪加固
1. **跨主机并发与云盘抖动超时分级**（`hourwing-cluster/src/peer_rpc.rs`, `http_server.rs`）：
   - 分离 `CONTROL_TIMEOUT = 4s`（Raft/心跳/控制面）与 `DATA_TIMEOUT = 10s`（`REPLICATE`/`READ`/`PRIMARY_WRITE` 传输，抵御真实跨机云盘 fsync 尾延迟）；
   - `REPLICA_CONCURRENCY` 从 `4 → 16`（消除 3 节点 2×4 `PRIMARY_WORKERS` 并发复制时的静默断连隐患），`READ_CONCURRENCY` 从 `4 → 16`、`READ_WAITERS` 从 `1 → 16`（与 `CONTROL_CONNECTIONS=64` 严格隔离），HTTP `MAX_INFLIGHT_QUERIES` 从 `8 → 32`（3 节点合计 96 并发，对齐路线图 30 看板 + 1,300 规则峰值）。
2. **标准探针、优雅排空与可观测指标**（`http_server.rs`, `runtime.rs`, `runtime/product.rs`, `runtime/product/write.rs`）：
   - 新增 `GET /-/healthy`（存活：存储未 poisoned 且后台维护未失败）与 `GET /-/ready`（就绪：额外验证控制面快照 / Raft 多数派可达），并修补 `/health` 同步检查维护失败标志；
   - `SIGTERM`/`SIGINT` 时通过 `watch` 通知活跃 HTTP/1.1 连接执行 `graceful_shutdown()` 并提供 3s 有界排空窗口；
   - `/metrics` 规范 `Content-Type: text/plain; version=0.0.4; charset=utf-8`，新增 `hourwing_query_requests`、`hourwing_query_errors`、`hourwing_storage_poisoned`、`hourwing_tablet_maintenance_manifest_publications_total` 及 `hourwing_primary_write_{groups_total,wal_groups_total,replica_calls_total,commit_groups_total,queue_bytes}`。

---

## 3. 200 万活跃序列 4 vCPU / 12 GiB 三方三轮写入对照（`stock` vs `v8` vs `VM v1.158.0`）

三轮严格对称交错（R1 `stock → v8 → vm`、R2 `v8 → vm → stock`、R3 `vm → stock → v8`），同语料（200 万序列、`k=32`、4k 批、24 并发、0 自动重试，`payloads_sha256: 75351d73...`）。

### 3.1 三轮中位汇总

| 指标 | Hourwing 旧版 (`78e497d`) | VictoriaMetrics `v1.158.0-cluster` | Hourwing `v7` (`a008ba2`) | **Hourwing `v8` (`cfe1161`)** | `v8` vs `v7` / vs `VM v1.158.0` |
| --- | ---: | ---: | ---: | ---: | --- |
| 确认语义 | RF=2 双盘 fsync | RF=2 异步内存 ACK | RF=2 双盘 fsync | **RF=2 双盘 fsync** | 强一致双盘落盘 |
| 60s 全窗稳态吞吐 | 166,467 点/秒 | 429,733 点/秒 | 484,267 点/秒 | **529,467 点/秒** | **`+9.3%` / 超 VM `+23.2%` / 3.18× 旧版** |
| 后 30s 纯稳态吞吐 | 166,400 点/秒 | 574,667 点/秒 | 465,333 点/秒 | **504,267 点/秒** | **`+8.4%` / 达 VM 异步 `87.7%`** |
| 60s 写入 p99 延迟 | 756.5 ms | 3,462.9 ms | 309.7 ms | **301.9 ms** | **`-2.5%` / 快 VM `11.5×` (`-91.3%`)** |
| 60s 稳态 CPU | 20.19 µs/点 | 9.06 µs/点 | 7.66 µs/点 | **6.80 µs/点** | **`-11.2%` / 省 VM `24.9%` / 2.97× 旧版** |
| 200 万冷写吞吐 / p99 | 48,378/s · 2,782.5 ms | 51,440/s · 6,216.0 ms | 54,502/s · 3,008.5 ms | **60,221/s · 2,741.6 ms** | **`+10.5%` / 超 VM `+17.1%` · 快 VM `2.27×`** |
| 冷写 / 稳态总错误 | 0 / 1,500 · 0 / 7,604 | 0 / 1,500 · 0 / 19,386 | 0 / 1,500 · 0 / 21,841 | **0 / 1,500 · 0 / 23,892** | **3/3 轮 0 错 PASS** |
| 冷写末 / 稳态三进程 RSS | 8.12 / 8.85 GiB | 4.45 / 4.90 GiB | 3.02 / 4.14 GiB | **2.98 / 4.28 GiB** | **2,298 B/序列 · 省 VM `12.7%` (-0.62 GiB)** |
| cgroup 峰 & `memory.max` | 9.29–9.41 GiB · `[0,0,0]` | 6.41–6.50 GiB · `[0,0,0]` | 5.05–5.25 GiB · `[0,0,0]` | **5.14–5.39 GiB · `[0,0,0]`** | **0 次触限** |

### 3.2 逐轮明细（`one` / `two` / `three`）

| 轮次 | 对象 | 冷写 (点/秒 · p99 · RSS) | 60s 稳态 (点/秒) | 4×15s 分段 (k/s) | 后 30s (点/秒) | p99 (ms) | CPU (µs/点) | 稳态 RSS / cgroup 峰 | 错误 |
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

## 4. 预填充 5 分钟稳态 G7-7 10× 多租户隔离（`Hourwing v8` vs `VM v1.158.0`）

| 受测对象 / 口径 | 语义 | 有效性 & 错误 | `A_query` A-alone → B1 → B10 (p99 ms) | `A_query` B1 / B10 倍率 | `A_write` A-alone → B1 → B10 (p99 ms) | `A_write` B1 / B10 倍率 |
| --- | --- | --- | --- | ---: | --- | ---: |
| `VictoriaMetrics v1.158.0` *(预填充 5m)* | RF=2 异步内存 ACK | 9/9 可比 · 0 错 | 55.08 → 46.49 → 55.41 | 0.844× / **1.006× (PASS)** | 1.30 → 2.84 → 2.81 | 2.196× / **2.173×** |
| `Hourwing v7` (`a008ba2`) *(预填充 5m)* | RF=2 双盘 fsync | 9/9 可比 · 0 错 | 16.24 → 15.14 → 17.25 | 0.933× / **1.063× (PASS)** | 17.34 → 20.32 → 21.36 | 1.172× / **1.232×** |
| **`Hourwing v8` (`cfe1161`)** *(预填充 5m)* | **RF=2 双盘 fsync** | **9/9 可比 · 0 错 (`exit=0`)** | **12.86 → 12.97 → 13.79** | **1.009× / 1.072× (PASS)** | **16.08 → 18.29 → 20.60** | **1.137× / 1.281×** |

逐窗明细（`Hourwing v8` 9×35s，`A_query` 945/945、`A_write` 3,150/3,150、`B_write` 5,775/5,775 全部 0 错）：
- W1 `T1.1 A-alone`: `12.20 ms` / `15.07 ms` · W2 `T1.2 B1`: `12.70 ms` / `18.14 ms` · W3 `T1.3 B10`: `12.65 ms` / `27.40 ms`（`A_query` `1.036×`）
- W4 `T2.1 B1`: `12.97 ms` / `18.82 ms` · W5 `T2.2 B10`: `13.96 ms` / `20.60 ms` · W6 `T2.3 A-alone`: `13.90 ms` / `17.36 ms`（`A_query` `1.004×`）
- W7 `T3.1 B10`: `13.79 ms` / `17.48 ms` · W8 `T3.2 A-alone`: `12.86 ms` / `16.08 ms` · W9 `T3.3 B1`: `13.95 ms` / `18.29 ms`（`A_query` `1.072×`）

---

## 5. 三机前混合读写与故障恢复短测（`r03-v8-preflight`）

- **探针与观测**：3 节点 `/health`、`/-/healthy`、`/-/ready` 均 `200 OK`；`/metrics` 返回 `text/plain; version=0.0.4`，`hourwing_storage_poisoned 0`、`hourwing_tablet_maintenance_failed 0`。
- **混合负载与突发查询**：18 轮 2,000 序列写（轮询 3 入口）+ 即时/范围 `rate()` + `/api/v1/labels` & `/label/grp/values` + 6 轮录制规则写回跨入口告警校验 + **24 并发突发 PromQL（24/24 PASS，0 错）**。
- **故障与优雅停机恢复**：
  - 节点 3 强杀 `SIGKILL`（`-9`）→ 节点 1/2 维持多数派 `/-/ready` 200 → 原盘重启 `0.16s` 恢复 `/-/ready` 200；
  - 节点 2 优雅停机 `SIGTERM` → 退出码 `0` → 原盘重启 `0.16s` 恢复 `/-/ready` 200；
  - 恢复后继续 6 轮三入口写入与录制规则回写，最终 3 入口全量对账 **72/72 gauge + 21/21 recorded = 93/93 PASS**、**32/32 tablet RF=2 提交水位一致**，0 缺失、0 错值、0 重复。

---

## 6. 封印证据指纹（SHA-256）

| 工件 | SHA-256 |
| --- | --- |
| 受验源码提交 (`hourwing` `main`) | `cfe116128248d55f1ee4da691738563bddc3ec91` |
| 200 万序列 4k 批语料载荷 | `75351d7329f46556ef17c4ac6c6fea61dc8ec7808f91a9a425e1384a5c04e88c` |
| `v8` Linux release ELF (`r03-v8-build.zR6QbTJd/hourwing`) | `dc08f6b0b1e22fa86bae9351a31b34eb79d4434854727c880fbce4896b46405a` |
| `v8` 构建封印清单 (`r03-v8-build.zR6QbTJd/SHA256SUMS`) | `9a9dd80d1d550d9a90cf8190abb5c02f708138d12e9d2c5fc00b692b3a4656dd` |
| 分布式 PromQL 3.16.0 回放回执 (`2,434/2,434`, `cfe1161`) | `2e7ad7c75cd74d354425700d12f354dce888eaa987a0dd82abced5d872cb3f15` |
| 分布式 PromQL 3.16.0 承诺审计 (`13/13`, `23,312/23,312`) | `7efec22e11d597ca1c89898ad79e69cd851a24f3016d3a87f164c2f3758ae30e` |
| `Hourwing v8` 三机前混合与故障恢复短测封印清单 (`r03-v8-preflight.FZxumIIl`) | `24ffcb36ab454f26dc575af8c821758e5f6c2d789b22a8a6a3033595e3c34eca` |
| `Hourwing v8` 预填充 5m 稳态 10× 隔离封印清单 (`r03-v8-g7v1.qnLNBtTg`) | `cbd6ded6b9c0a7f27cc8cfd2e258adfda9027e47500846afc07cb8d3fb68827a` |
| 200 万序列三方对照第 1 轮 (`r03-v8-one.q81l66yT`) | `edf2d31aa52b6aea7f5cd09a1d2c5a0293b79fc94b1e60dd80c3a0ff6f025d0d` |
| 200 万序列三方对照第 2 轮 (`r03-v8-two.3G30R4w4`) | `9b209ca16e41127a10e98edaff3478431f0b06896ca7231d97aacec9951cf85c` |
| 200 万序列三方对照第 3 轮 (`r03-v8-three.as9wft4U`) | `fdd6fc6260674341e7595b79ef7075b1e4d4dc4c13460fd378d4f3f1b70d36f3` |
