# M1-G5 `hourwing-tablet-store` 多 Tablet 持久化存储独立验收摘要（2026-12-01）

- **结论**：`hourwing-tablet-store`（节点级共享 WAL `HWTBWAL1`、清单 `HWTBMAN1`、L0 多 scope 分段块 `HWTBL0P1`、L1+ 单 scope 时间索引块 `HWPART01`、并集序列数 `U` / 放大率 `a` 自适应合并与 `2^k` 哈希拆分、只见已提交快照读与 `FaultFs`/`CrashFs` 故障恢复）**PASS**。
- **基线提交**：`9f349a3ff15221e4621fb0d77c1c7afec6caf651`（工作区含 `engine/crates/hourwing-tablet-store` 实现；正式更新门禁状态表须紧随 `M1-G4` 单 tablet 确定性仿真独立验收收口）。
- **实现会话 / 独立验收会话**：实现 `601ad556-e3eb-4e32-8d0d-1c27e1ac62d2`（`gemini-4-carbon-high`） · 独立验收 `71ae9855-0532-4c96-8390-87693468e125`（`gemini-4-carbon-high`）。
- **验收时间**：第 2 轮终审，`2026-12-01T15:02:27+08:00`。
- **门禁与规格依据**：[集群架构决策 §15 `M1-G5` & §16 `D12`](../design-proposals/cluster-architecture-decisions.md#15-推进门禁2026-11-30-复审修订以门禁替代周次) · [RouteKey 与自适应块规格 §5、§8 V2/V3/V4](../design-proposals/product-partitioning-and-adaptive-compaction.md) · [Tablet 引擎接口契约](../design-proposals/tablet-engine-contract.md)。

## 1. 独立复跑与静态检查结果

受验对象为 `engine/crates/hourwing-tablet-store`。

| 检查 | 结果 |
| --- | --- |
| `cargo fmt -p hourwing-tablet-store -- --check` | 通过（0 差异） |
| `cargo clippy --locked --offline -p hourwing-tablet-store --all-targets -- -D warnings` | 通过（0 告警） |
| `cargo test --locked --offline -p hourwing-tablet-store` | 21 通过，0 失败（含 `MemTabletEngine` 双后端 `proptest` 对拍、`FaultFs` I/O 穷举与 `CrashFs` 前缀掉电枚举） |
| 生产代码 `unsafe` | 0 处（`#![forbid(unsafe_code)]`） |
| 生产代码 `unwrap` / `expect` / `panic` | 0 处 |
| 生产代码 `std::fs` / `mmap` / 物理时钟 | 0 处（全路径经 `hourwing-faultfs::{Fs, File}` 与 `Clock`） |

## 2. 核心验证覆盖与两轮闭环记录

1. **物理块隔离、合并透明与只见已提交（§5.1–§5.5，契约 2、4、6、7，V2–V3）**：
   - `HWTBL0P1` L0 块按升序 `ScopeId` 物理隔离页与索引段，`MeteredFs` 实证单租户查询对其他 `ScopeId` 读取字节数严格为 `0`；首次合并即拆分为一 scope 一文件的 `HWPART01` L1 块。
   - L1 合并按 `RoaringTreemap` 并集 `U` 与放大率 `a = U / W` 判据决策，超 `S_max` 自动拆分为 `2^k` 哈希分片块，块内保存每序列紧凑 `[min_ts, max_ts]` 并在计入 `max_series_quota` 前裁剪；跨 `committed_seq` 边界的块合并同时保留已提交最高版本与未提交尾部版本，保证任意固定 `ReadWatermark` 下查询逐点一致（V2），触达块数有界（V3）。
2. **有序原子发布与崩溃恢复两轮闭环（§5.5，V4）**：
   - 新块落盘严格执行 `块 sync_all -> sync_dir -> atomic_replace(HWTBMAN1) -> 旧块/旧段 unlink -> sync_dir`。
   - 第 1 轮 → 第 2 轮关闭 `S2-STORE-1`、`S2-STORE-2`、`S1-STORE-3`、`FMT-1`：① `ClosedWalSegmentMeta` 记录段内 `max_node_lsn` 覆盖全部 `tablet_seq == 0` 控制帧（`Fence`、晋升、`RetainedSource`、提交水位、账本同步），且在 `atomic_replace(MANIFEST)` 持久化更高 `manifest_node_lsn` 前绝不提前删除封闭段，经连续多次掉电测试零状态回退；② 轮转中途尾部 `TornSegmentHeader` 预剥离，确保 `active_segment_seq` 与 `closed_segments` 绝对互斥，杜绝活跃 WAL 段被误删；③ 非末尾段损坏、跨段 `node_lsn` 断档、`<= manifest_node_lsn` 损坏及 `(checkpoint_cut_seq, manifest.durable_seq]` 缺帧 100% Fail-Closed 返回 `CorruptFormat`。

## 3. 本机原始回执

目录：`.hourwing/tablet-store-acceptance-20261201/`。

| 文件 | SHA-256 |
| --- | --- |
| `ACCEPTANCE_REPORT.md`（第 1 轮） | `32a99bc5f0016d1e2060ac2c67b09bcf1fb26c95219d39d40a3ff468296114f5` |
| `round2-acceptance-summary.json`（第 2 轮） | `9aa9a0a1e6045301aab2b6f14c49672b6d9cf17e46d1f9c298401a6754f3fba5` |
