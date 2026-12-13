# Tablet 引擎接口契约与确定性仿真边界（M1-G1）

**状态：定稿（2026-11-30 · 门禁 `M1-G1` 权威契约）。** 本文档把 [集群架构决策文档（D1–D12）](cluster-architecture-decisions.md)、[RouteKey 隔离、自适应块管理与高基数规格](product-partitioning-and-adaptive-compaction.md) 及 [定稿架构复审](../reviews/architecture-final-review-2026-11-30.md)（H1–H4、M1–M6）要求的 **10 项核心契约 + 确定性仿真边界** 固化为无歧义工程规格，并与零循环依赖契约包 [`hourwing-tablet-contract`](../../engine/crates/hourwing-tablet-contract/src/lib.rs) 一一映射。**轨道 1（分布式控制面与 PacificA 复制骨架）** 与 **轨道 2（Tablet 存储与流式算子内核）** 共同依赖该 crate，按本契约解耦并行演进。

相关材料：[集群架构决策（D1–D12）](cluster-architecture-decisions.md) · [RouteKey 与自适应块规格](product-partitioning-and-adaptive-compaction.md) · [M1-G2 TLA+ 形式化规约与 TLC 检验](../../specs/tla/README.md) · [定稿架构复审](../reviews/architecture-final-review-2026-11-30.md) · [路线图 M1–M3](../../ROADMAP.md) · [引擎设计](https://github.com/hourwing/hourwing/blob/29416b9111746173f263aa857f0b48970889c520/engine/DESIGN.md) · [贡献与工程原则](../../CONTRIBUTING.md)

---

## 0. 契约总览与 Rust 类型映射表

| # | 契约条目 | 来源决策 / 复审 / 不变量 | `hourwing-tablet-contract` 核心类型与 Trait |
| --- | --- | --- | --- |
| 1 | 节点级共享 WAL 与 Tablet 逻辑流 | D11、D12、H3 | `WAL_MAGIC`、`MANIFEST_MAGIC`、`TabletWalHeader`、`NodeWriteBatch`、`NodeReplicateBatch`、`NodeWalCheckpointTracker` |
| 2 | 可见性严格绑定提交水位（`visibility <= committed_seq`） | D2 第 5 条、H2、不变量 8 | `ReadWatermark`、`OriginSeq::is_visible_at`、`CommittedReadView`、`SingleScopePartMeta::is_fully_visible_at` |
| 3 | 主副本唯一分配 `SeriesID` 与补历史期附带定义帧 | D2 第 2/6 条、D4、M1、不变量 4 | `ScopeId`、`SlotId`、`SlotRange`、`SeriesId`、`SeriesDef`、`PrimarySeriesAllocator`、`ReplicaSeriesDirectory` |
| 4 | 跨副本一致冲突裁决版本 `(epoch, tablet_seq, ordinal)` | D2 第 7 条、M3 | `OriginSeq`（严格全序 `Ord` 后写胜出）、连续 `tablet_seq` 应用校核（`ContractError::NonContiguousTabletSeq`） |
| 5 | 有界幂等账本窗口（`retry_ledger`） | D6、M6、DEF-4、不变量 6 | `SubBatchId`、`RetryLedgerKey`、`SubBatchReceipt`、`ExportedRetryLedgerEntry`、`RetryLedger`、`LedgerLookup` |
| 6 | 逻辑范围导出、全字段校验安装与缺口二次故障分级 | D2 第 4 条、D8、M2、DEF-5、不变量 2/5/7 | `CoverageManifest`、`SeqRange`、`TimeRange`、`CoverageGap`、`GapDisposition`、`LogicalSliceSelector`、`SliceIntegrityMismatchError` |
| 7 | L0 多 Scope 分段与 L1+ 单 Scope 自适应块 | 规格 §5.1–§5.5、H4、不变量 7 | `L0_PART_MAGIC`、`PART_MAGIC`、`L0ScopeSection`、`L0PartMeta`、`SingleScopePartMeta`、`evaluate_compaction` |
| 8 | 任期栅栏、入组继承 `max_local_id` 与备升主目录恢复前滚 | D2 第 1/3/4 条、M1-G2、DEF-3、不变量 1/3/4 | `TabletRegistration`、`TabletFenceState::fence_tablet`、`TabletFenceState::new_backfilling_secondary`、`TabletFenceState::promote_to_primary` |
| 9 | 分叉/非分叉旧副本前缀钳制保留（`RetainedSource`）与重建屏障 | D2 第 3 条、D5 第 5 步、H2、M1-G2、DEF-1、不变量 2/3/7 | `LineageHistory`、`longest_common_prefix_watermark`、`TabletRole::RetainedSource`、`RejoinDisposition`、`decide_rejoin_disposition` |
| 10 | Sans-IO 状态机、双向漂移安全双检租约与确定性仿真步进 | D3、D10 M5、H1、DEF-6、不变量 9/10 | `Clock`、`MonoInstant`、`LeaseTimingConfig::drift_inflated_ns`、`MonotonicReadLease`、`ControlPlaneEpochGate`、`TabletStorageEngine` |

### 0.1 核心标识符与预留常量（`ids.rs`）

- **`ScopeGroupId(u32)`**：`ScopeGroupId::SHARED = ScopeGroupId(0)` 表示承载小规模 `scope_id` 的宏段 Shuffle Sharding 共享分片组；`>= 1` 表示大规模 `scope_id` 独占的独立分片组。
- **`ScopeId(u32)`**：扁平不可变 4 字节路由与多租户硬隔离键。严格对齐 [RouteKey 规格 §3.2–§3.3](product-partitioning-and-adaptive-compaction.md#3-routekey-作为一等命名空间与天然多租户模型已拍板规则)：
  - `ScopeId::DEFAULT = ScopeId(0)`：宽松模式（`require_route_key = false`）缺省归属；
  - `ScopeId::PLATFORM = ScopeId(1)`：集群自身内部监控指标专用隔离空间；
  - `ScopeId::FIRST_ALLOCATABLE = ScopeId(2)`：控制面为用户 `RouteKey` 分配的起始编号。
- **`SlotId(u16)` 与 `SlotRange { start: u16, end_inclusive: u16 }`**：每个 `ScopeGroupId` 拥有 `4,096` 个逻辑槽（`0..=4095`）。每个 `TabletId(u64)`（有效值 `>= 1`）负责同一分片组内一段非空连续闭区间 `[start, end_inclusive]`（默认 32 个 tablet × 128 槽，对应 32 个宏段）。
- **`Epoch(u64)` 与 `TabletSeq(u64)`**：有效活跃任期 `Epoch >= 1`；每 tablet 写入序号 `TabletSeq` 从 `1` 起跨任期连续单调递增（`0` 仅表示空前缀或纯栅栏帧占位）。

---

## 1. 契约一：节点级共享 WAL 与 Tablet 逻辑流（D11、D12、H3）

### 1.1 单节点单一共享 WAL 与节点合批组提交

每个存储节点运行单一 `NodeTabletPool` 实例，管理本节点承载的全部主/备/Learner tablet 副本：

1. **一路组提交**：同节点所有 tablet 的写入帧、备副本复制帧与栅栏帧统一追加到同一个共享 WAL，由单一路组提交缓冲与单次 `sync_data`（macOS `F_FULLFSYNC` / Linux `fdatasync`）覆盖落盘，彻底消除“fsync 次数随 tablet 数线性放大”与“32 子批次 p99.97 尾延迟放大”。
2. **按目标节点合批 RPC**：
   - 路由层下发 `NodeWriteBatch`（内含同节点多个 `TabletWriteSubBatch`），节点一次组提交落盘后按子批次返回 `NodeWriteOutcome`；
   - 主→备复制通道下发 `NodeReplicateBatch`（内含同节点多个 `TabletReplicateFrame` 及捎带的 `committed_seq`），备节点一次组提交落盘后返回 `NodeReplicateOutcome`。
3. **Fail-Stop 持久会话**：所有文件与目录 I/O 必须经 `hourwing-faultfs::Fs` / `File` 执行；任一 `sync_data` / `sync_all` / `sync_dir` / 短写错误立即毒化当前存储会话，后续写入一律失败且绝不推进任何 `durable_seq`。

### 1.2 新格式魔数与哈希域分隔符（`format.rs`，D11）

新 Tablet 数据面与磁盘格式全面启用 `HW*` 8 字节魔数与 `b"hourwing-*"` 域分隔符（L1+ Part 读取路径保留 `LEGACY_PART_MAGIC = b"CDBPART1"` 只读兼容）：

| 常量名 | 字节值 | 用途 |
| --- | --- | --- |
| `WAL_MAGIC` | `b"HWTBWAL1"` | 节点共享 WAL 段文件头（32 字节 `TabletWalSegmentHeader`） |
| `MANIFEST_MAGIC` | `b"HWTBMAN1"` | 节点多 Tablet 原子清单文件头 |
| `L0_PART_MAGIC` | `b"HWTBL0P1"` | Checkpoint 直接生成的 L0 多 Scope 分段块文件尾 |
| `PART_MAGIC` | `b"HWPART01"` | L1 及以上单 `(tablet_id, scope_id, time_window)` 不可变块文件尾 |
| `PROTOCOL_DOMAIN` | `b"hourwing-tablet-pacifica-v1"` | `SubBatchId` 派生、复制批次摘要与快照完整性哈希域分隔符 |

### 1.3 共享 WAL 逻辑帧头定长小端格式（`TabletWalHeader`，48 字节）

每条共享 WAL 逻辑帧由 **48 字节定长小端 `TabletWalHeader`** 与紧随其后的 `payload[payload_len]` 组成，双重 CRC32C 独立保护帧头与负载：

```text
Offset  Size  Type     Field             Constraint / Description
0..8    8B    u64 LE   tablet_id         >= 1（所属逻辑 Tablet）
8..16   8B    u64 LE   epoch             >= 1（帧所属任期）
16..24  8B    u64 LE   tablet_seq        数据帧 >= 1 且连续递增；Fence/水位帧可为 0
24..28  4B    u32 LE   scope_id          扁平隔离键（Fence/跨 scope 元数据帧填 0）
28..29  1B    u8       kind              WalFrameKind: 1=SeriesDef, 2=Samples, 3=Fence,
                                                       4=SamplesWithDefs, 5=CommittedWatermark
29..30  1B    u8       flags             bit0 = HAS_INLINE_SERIES_DEFS；其余保留位必须为 0
30..32  2B    u16 LE   reserved          必须为 0（解码非 0 判帧损坏）
32..36  4B    u32 LE   ordinal_count     本帧内逻辑记录条数（限定 OriginSeq.ordinal 上界）
36..40  4B    u32 LE   payload_len       <= MAX_WAL_FRAME_PAYLOAD_BYTES (16 MiB)
40..44  4B    u32 LE   payload_crc32c    crc32c(payload[0..payload_len])
44..48  4B    u32 LE   header_crc32c     crc32c(header[0..44])
```

### 1.4 节点 Manifest 持久化字段与共享 WAL 安全回收切点

- **按 Tablet 独立持久化的元数据（`HWTBMAN1`）**：每个在役 tablet 独立记录 `slot_range`、`fenced_epoch`、`installed_epoch`、`role`、`durable_seq`、`committed_seq`、`checkpoint_cut_seq`、`retry_ledger_cut`、每槽 `max_local_id`、`LineageHistory` 及 `CoverageManifest`。
- **Part 物理分区键**：固定为 `(tablet_id, scope_id, time_window)`（L0 例外见契约七，仍严格限定在单一 `tablet_id` 内按 `scope_id` 独立分段）。迁移与补历史只读取目标 `tablet_id` 的块与 WAL 逻辑帧，绝不扫描同节点其他 tablet 的块。
- **共享 WAL 段安全回收（`NodeWalCheckpointTracker`）**：
  - 节点全局 WAL 切点下界取所有在役 tablet `checkpoint_cut_seq` 的最小值；对记录了每 tablet 段内最大序号 `per_tablet_max_seq` 的历史封闭 WAL 段，仅当段内涉及的每个在役 tablet 均满足 `checkpoint_cut_seq >= seg_max_seq`（且对应新 `HWTBMAN1` 已完成 `atomic_replace` + `sync_dir`）后才允许 `unlink`；
  - 处于只读历史捐献态 `TabletRole::RetainedSource` 的副本（迁移待回收源副本及补历史期间重连的非分叉旧副本）在双副本完整覆盖核验完成前**仍保持活跃切点约束**；仅当完成双副本覆盖核验后物理回收、已迁出或判定分叉清理时，在新 Manifest 落盘后调用 `unregister_tablet` **立即解除切点约束**，绝不长期阻塞共享 WAL 回收。

---

## 2. 契约二：可见性严格绑定提交水位（`visibility <= committed_seq`，D2 第 5 条、H2、不变量 8）

1. **禁止本地落盘即公开**：PacificA 主副本先写本地共享 WAL、后等备副本落盘确认。本地 `1..=durable_seq` 中 `(committed_seq, durable_seq]` 区间的未提交尾部对 PromQL、Remote Read、`/api/v1/labels`、`/api/v1/label/*/values`、`/api/v1/series`、`/api/v1/metadata` 及 `/tsdb-status` **一律不可见**。
2. **固定读取水位快照（`ReadWatermark { epoch, committed_seq }`）**：
   - 查询开始时为每个目标 tablet 固定 `ReadWatermark`；
   - 任何序列定义或样本的 `OriginSeq { epoch, tablet_seq, ordinal }` 仅在同时满足 **`origin.tablet_seq <= watermark.committed_seq && origin.epoch <= watermark.epoch`**（`OriginSeq::is_visible_at`）时才对读视图暴露（注：采用分量联合判定而非单纯字典序与 `(watermark.epoch, watermark.committed_seq, MAX)` 比较，防止跨任期水位比较时旧任期高序号越界放行）。
3. **内存 `Head` Staging 与落盘 `Part` 的 `OriginSeq` 保留与 O(1) 整块放行**：
   - 内存 `Head` 中新注册序列的首次可见点（`first_origin: OriginSeq`）与 staging 样本行均保留 `OriginSeq`；
   - Checkpoint / 合并生成的 L0 段与 L1+ Part 均在块元数据持久化 `min_origin` 与 `max_origin`：读路径若检测到 **`part.max_origin.is_visible_at(watermark)`**（稳态下几乎所有历史冷块均满足），立即 **O(1) 整块放行**，免除块内逐页/逐行水位过滤；仅对跨越 `committed_seq` 边界的极少数热 L0 段与内存 staging 行做逐行过滤。
4. **备副本提交水位推进**：主副本在每批 `NodeReplicateBatch` 及周期复制心跳中携带单调递增的 `committed_seq`；备副本仅将本地可见水位推进至 `min(primary_committed_seq, local_durable_seq)`。

---

## 3. 契约三：主副本唯一分配 `SeriesID` 与补历史期附带定义帧（D2 第 2/6 条、D4、M1、不变量 4）

1. **64 位 `SeriesId` 编码与归属校验**：
   - 物理布局固定为 `u64 = [slot:16][local:48]`（高 16 位 `slot < 4,096`，低 48 位 `1 <= local <= 2^48 - 1`，**`local == 0` 永久非法**）；
   - 逻辑序列身份唯一定义为 `(scope_id: u32, canonical_labels)`，`scope_id` 作为外层分区与目录键，不挤占 64 位 `SeriesId` 比特位，保留块内按 `SeriesId` 连续排列的游程编码（RLE）效率；
   - **仅当前任期主副本（`PrimarySeriesAllocator`）有权在所属 `SlotRange` 内分配新 `SeriesId`**；越出 `tablet.slot_range` 的槽号或 `SeriesId` 一律报错 `ContractError::SlotOutOfRange`。
2. **补历史新备入组继承 `max_local_id` 与附带序列定义帧（M1、M1-G2 TLC 验证固化）**：
   - **`Backfilling` 新备入组握手必须同步持久化主副本每槽 `max_local_id`**（`TabletFenceState::new_backfilling_secondary` 强制校验所有槽号属于 `tablet.slot_range` 且 `0 < local <= MAX_LOCAL_SERIES_ID`），确保即便历史块尚未补完即遭遇 M2 主副本故障、新备提前升任新主，后续分配的 `SeriesId` 也严格从 `max_local_id + 1` 起跳，绝不与旧任期历史序列撞号；
   - 新备副本或 Learner 在历史补齐完成前即参与新写入（`!coverage.is_fully_caught_up()`）。对于在更早任期已创建、备副本本地目录尚未追平的老序列，主副本在向该备副本发送样本帧时**必须随批附带对应的内联 `SeriesDef`**（`WalFrameKind::SamplesWithDefs` 或 `TabletReplicateFrame::inline_series_defs`），直到控制面/复制握手确认目标副本目录与历史覆盖已完整追平。
3. **备副本幂等一致性校验、M2 多代身份兼容与未知序列 Fail-Closed（`ReplicaSeriesDirectory` / `PrimarySeriesAllocator`）**：
   - 备副本/Learner 收到重复的 `SeriesDef(scope_id, series_id, canonical_labels)` 时执行逐字节幂等比对：若 `(scope_id, canonical_labels)` 完全一致则幂等放行；**若同一 `SeriesId` 映射到不同 `scope_id` 或不同标签集，立即 Fail-Closed 返回 `ContractError::SeriesDefinitionConflict` 并停用该损坏副本**（严格守护不变量 4）；
   - **M2 暂时宕机重分配后的历史回填兼容**：若补历史源 `B` 暂时 `NodeDown` 期间新主 `C` 从 `max_local_id + 1` 为某尚未回填的 `(scope_id, canonical_labels)` 分配了新一代 `SeriesId`，随后 `B` 恢复向 `C` 回填含旧 `SeriesId` 的历史切片，`by_id` 完整保留新旧两个 `SeriesId -> SeriesDef`（查询层按标签集天然聚合），`by_identity` 绑定最新活跃代（较大 `SeriesId`），不误报冲突；
   - 备副本收到样本行时，若目标 `SeriesId` 既无已落盘定义、也未在当前帧内联携带 `SeriesDef`，**立即拒绝并返回 `ContractError::UnknownSeriesId`**，严禁静默丢弃样本。

---

## 4. 契约四：跨副本一致冲突裁决版本 `(epoch, tablet_seq, ordinal)`（D2 第 7 条、M3）

1. **全序冲突版本 `OriginSeq`**：
   - 彻底废除基于单机物理 WAL `lsn` 的冲突裁决；
   - 每个写入样本携带 `OriginSeq { epoch: u64, tablet_seq: u64, ordinal: u32 }`（其中 `ordinal` 为该样本的 `(SeriesId, timestamp_ms)` 在本 `tablet_seq` 子批次内第几次出现，0 基，由主副本按行序以 `SubBatchOrdinals` 分配，`ordinal < header.ordinal_count`；同一子批次的行共享 `(epoch, tablet_seq)`，后写胜出只比较同一数据点的行，因此按出现次数排序与按行位置排序选出的胜者相同。只写一次的数据点 `ordinal = 0`，页格式据此在整页为 0 时省掉该列）；
   - 对同一 `(scope_id, SeriesId, timestamp_ms)` 的重复写入，主备内存查询、Checkpoint 落盘与后台块合并统一按 **`OriginSeq` 严格字典序全序（先比 `epoch`，再比 `tablet_seq`，最后比 `ordinal`）取最大者胜出（Last-Write-Wins）**。因主备看到的 `OriginSeq` 完全一致，即使主备各自独立执行后台块合并（D8），跨副本裁决结果逐位相同。
2. **连续 `tablet_seq` 顺序应用**：
   - 存储引擎追加数据帧时强制校验 `frame.tablet_seq == durable_seq + 1`（否则拒绝并返回 `ContractError::NonContiguousTabletSeq`）；
   - 网络乱序到达的复制帧由上层 sans-IO 复制状态机在重排缓冲区等待前序缺口补齐后再按连续 `tablet_seq` 送入引擎，绝不乱序落盘。

---

## 5. 契约五：有界幂等账本窗口（`retry_ledger`，D6、M6、不变量 6）

1. **幂等键派生与绑定**：
   - 路由层按 `PROTOCOL_DOMAIN` 确定性派生子批次幂等键 `SubBatchId::derive(request_sha256, scope_group, tablet_id)`；
   - 账本键为 `RetryLedgerKey { scope_id: ScopeId, sub_batch_id: SubBatchId }`，绑定子批次负载摘要 `payload_sha256: [u8; 32]`、持久回执 `SubBatchReceipt { epoch, tablet_seq }` 与单调录入时刻 `recorded_at: MonoMillis`。
2. **有效窗口、真实时间序双上限淘汰与跨节点相对年龄传输（`RetryLedgerConfig` / `ExportedRetryLedgerEntry`，DEF-4）**：
   - 默认有效窗口 `DEFAULT_RETRY_LEDGER_TTL_MS = 600_000`（10 分钟，有效半开区间 `[recorded_at, recorded_at + ttl_ms)`），同时受最大条数 `max_entries`（默认 `65,536`）与最大内存/快照字节 `max_bytes`（默认 `8 MiB`）双硬上限约束；
   - 内部按真实到期时刻 `BTreeSet<(expires_at, insert_seq, key)>` 严格由旧到新排序：即使 `Backfilling` 副本先记录较新前台写入、后安装较早历史快照，TTL 淘汰与超容淘汰仍严格先剔除真实时间最旧条目，且 `check` 在比对 `payload_sha256` 前先剔除全部已过期条目（防止过期条目收到重组包异摘要请求时误报冲突）；
   - **严禁跨节点透传原始本地单调时钟 `MonoMillis`**：跨机逻辑切片（`LogicalSliceHeader`）一律导出相对年龄 `ExportedRetryLedgerEntry { age_ms = source_now - recorded_at }`，目标节点按 `target_expires_at = target_now + (ttl_ms - age_ms)` 换算安装（`age_ms >= ttl_ms` 直接跳过），消除异构节点启动时间偏移引发的早删或卡死。
3. **命中、冲突、超窗与入组握手同步语义**：
   - **窗口内同摘要命中**（`LedgerLookup::DuplicateHit(receipt)`）：直接返回原 `SubBatchReceipt { epoch, tablet_seq }`，**不分配新 `tablet_seq`、不重复追加样本**；
   - **窗口内同键异摘要**（`ContractError::PayloadDigestMismatch`）：立即拒绝报错，防止幂等键误用或协议损坏；
   - **超出窗口或已被淘汰的重试**（`LedgerLookup::Fresh`）：作为普通新写入分配新 `tablet_seq`，样本正确性由 `(SeriesId, timestamp_ms)` 的 `OriginSeq` 后写胜出天然保证；
   - 有效窗口内的账本条目随共享 WAL、Checkpoint（`retry_ledger_cut`）持久化，并在 `BackfillingSecondary` 入组握手（`export_portable_retry_ledger` / `install_portable_retry_ledger`）、主→备复制流与 Learner 快照中同步，确保跨换主重试在窗口内最多生效一次（不变量 6）。

---

## 6. 契约六：逻辑范围导出、原子安装与缺口二次故障分级（D2 第 4 条、D8、M2、不变量 2/5/7）

1. **逻辑覆盖清单（`CoverageManifest`）**：
   - 彻底废除依赖物理块序号 `part.seq` 的旧 `ReadGap`；
   - 每个 tablet 副本在本地 Manifest 中按逻辑坐标 `(scope_group, tablet_id, slot_range, epoch)` 维护已完整覆盖的序号区间集 `covered_seqs: Vec<SeqRange>`、样本时间范围提示 `covered_time_ranges: Vec<TimeRange>`，以及新备入组时登记的**待补历史缺口** `pending_seq_ranges: Vec<SeqRange>` 与 `pending_time_ranges: Vec<TimeRange>`（毫秒闭区间 `[min_ts, max_ts]`；半开分段 `[t0, t1)` 等价映射为 `[t0, t1 - 1]`，相邻或重叠区间自动合并归一化）。
   - `covered_time_ranges` 用于确定历史时间上下界，每个分片最多保留 16 个区间。超出时取最早和最晚时间形成包络。采样空隙和回填缺口都可能落在包络内。查询与导出必须依据提交水位、序号覆盖和精确的 `pending_*` 集合判断完整性。恢复老清单时逐条验证时间提示并压缩，缺口与分页游标保持原值。
2. **流式逻辑切片导出与全字段校验安装（DEF-5）**：
   - `export_logical_slice(selector: &LogicalSliceSelector)`：源副本从本地独立合并的 L0/L1+ Parts 与共享 WAL 中按 `(tablet_id, slot_range, scope_filter, seq_range, time_range)` 过滤导出自包含的 `LogicalSliceChunk` 流（内含匹配的 `SeriesDef`、带原始 `OriginSeq` 的类型化样本、每槽 `max_local_id` 及相对年龄 `ExportedRetryLedgerEntry`）与整体摘要 `LogicalSliceHeader`；**若 `selector.seq_range.end_inclusive` 超出副本有效已提交水位（或 `donor_clamp` 钳制水位），立即返回 `ContractError::ReadWatermarkNotReached` 拒绝；若请求区间与源副本自身的 `pending_seq_ranges` / `pending_time_ranges` 存在任何未补齐交集（`CoverageManifest::ensure_slice_exportable`），立即返回 `ContractError::CoverageGap` 拒绝导出空洞，绝不泄漏未提交/分叉数据或把缺口误销账为空切片**；
   - `install_logical_slice(header, chunks)`：`content_sha256` 在 `PROTOCOL_DOMAIN` 下完整覆盖 `selector`、`SeriesDef` 全部字段（含标签名值字节与 `first_origin`）以及 `TimedSample` 全部字段（含按位精确的浮点 `f64::to_bits()` 位模式、`-0.0`/`NaN` payload、起始时间及原生直方图全部计数字段/span/bucket 列表），任何位级篡改均触发 `ContractError::SliceIntegrityMismatch` 拒绝安装；校验通过后原子更新块文件、Manifest 与 `CoverageManifest`，并向控制面上报 `CoverageMilestone`。
3. **查询完整性检查与补历史窗口二次故障分级（M2）**：
   - 查询携带所需读取水位 `required_seq` 与实际求值输入窗口 `[query_start, query_end]`（已含 PromQL `lookback`）；
   - 若副本 `committed_seq < required_seq`，返回 `CoverageCheck::WatermarkLagging`；
   - 若 `[query_start, query_end]` 与 `pending_time_ranges` 无交集（或副本已完整追平 `is_fully_caught_up()`），返回 `CoverageCheck::Complete`（此时空结果亦为完整合法答案）；
   - 若命中未补齐历史缺口，返回精确缺失子区间 `CoverageGap`，并按源副本状态（`BackfillSourceState`）严格分级：
     - `GapDisposition::RepairInProgressCanFallback`：完整源副本 `B` 在线，路由层透明回退至 `B` 补读；
     - `GapDisposition::PeerTemporarilyOffline`：`B` 暂时失联，控制面保留 `B` 上该 tablet 数据与身份、严禁回收，`C` 继续承接双盘新写，涉及缺口的历史查询 **Fail-Closed 返回结构化缺口错误**，待 `B` 恢复后继续补历史；
     - `GapDisposition::PermanentDataLoss`：**仅在运维显式确认 `B` 磁盘永久损毁后触发**，输出精确丢失逻辑坐标 `(tablet_id, lost_epoch, lost_seq_range, lost_time_ranges)`。

---

## 7. 契约七：L0 多 Scope 分段与 L1+ 单 Scope 自适应块（规格 §5.1–§5.5、H4、不变量 7）

1. **L0 多 Scope 分段块（`L0PartMeta`，魔数 `HWTBL0P1`）**：
   - 为消除 `shared` 分片组每 10 秒 Checkpoint 产生数百个极小文件与 Manifest 膨胀，Checkpoint 生成的 **L0 文件允许在同一 `tablet_id` 的单个物理文件内按 `scope_id` 严格升序排列多个 `L0ScopeSection`**；
   - 每个 `L0ScopeSection` 拥有物理隔离的 `(page_offset, page_len)`、`(index_offset, index_len)`、`SeriesIdBitmap`（底层基于 `roaring` 位图保存该段 `SeriesId` 集合）、每序列块内 `[min_ts, max_ts]` 时间边界以及 `min_origin` / `max_origin`；
   - 查询读取 L0 文件时只定位并扫描目标 `scope_id` 的独立段，绝不解码其他租户/产品的页或索引。
2. **首次合并即拆分为 L1+ 单 Scope 独立块（`SingleScopePartMeta`，魔数 `HWPART01`）**：
   - **不实现跨租户长期打包块（Pack Parts）**：`L0 -> L1` 的首次后台合并必须将每个 `L0ScopeSection` 拆出，写入各自独立的单 `scope_id` 块文件；
   - **L1 及以上层级永远保持一文件单一 `(tablet_id, scope_id, time_window)`**，任何后台合并与超限拆分严禁跨越 `tablet_id` 或 `scope_id` 边界（违者报 `ContractError::CrossScopePartViolation`）。
3. **并集序列数 `U` 与放大率 `a` 自适应合并/拆分判据（`evaluate_compaction`）**：
   - 对同一 `(tablet_id, scope_id)` 的候选块集利用 `SeriesIdBitmap` 按位或计算精确并集序列数 `U = |∪ series(Mi)|` 与序列放大率 `a = U / W`（`W` 为 2 小时基础时间窗活跃序列均值）；
   - 仅当同时满足 `U <= S_max(tier)`、`a <= A_max`、`S <= samples_max`、`T <= T_max(tier)` 时允许合并（`CompactionDecision::Merge`）；当单块 `U > S_max(tier)` 时按序列哈希拆分为 `2^k` 个独立块（`CompactionDecision::HashSplit { fanout_pow2: k }`）；
   - 所有块内持久化每条序列的 `[min_ts, max_ts]`，查询配额（`MAX_SERIES`）仅计入 `[start - lookback, end]` 内实际有样本的序列。

---

## 8. 契约八：任期栅栏（Fence）与幸存备升主前滚（D2 第 1/3 条、不变量 1/3）

1. **持久任期栅栏（`TabletFenceState::fence_tablet`）**：
   - `fence_tablet(tablet_id, min_epoch)` 必须先将 `fenced_epoch = max(fenced_epoch, min_epoch)` 作为 `WalFrameKind::Fence` 帧写入共享 WAL（或原子更新 `HWTBMAN1` Manifest）并完成 `fsync` 后才可向控制面回包确认；
   - 存储层对任何携带 `epoch < fenced_epoch` 的主→备复制批次、客户端子批次写入或读租约请求**一律拒绝并返回 `ContractError::StaleEpoch`**。提高 `fenced_epoch` 只隔离旧任期，本身不授予新任期写入权。
2. **幸存备副本升主前滚、角色门禁与目录恢复闭环（`TabletFenceState::promote_to_primary` / `TabletRegistration::BackfillingSecondary`，M1-G2 & DEF-3）**：
   - `Backfilling` 新备通过 `TabletRegistration::BackfillingSecondary`（底层调用 `TabletFenceState::new_backfilling_secondary`）注册入组，同步校验并持久化主副本每槽 `max_local_id`；
   - **`promote_to_primary` 严格限定仅 `TabletRole::Secondary` 可调用**（`Learner`、`FencedIsolate`、`RetainedSource` 及 `Primary` 调用一律返回 `ContractError::RoleMismatch`）；
   - 幸存备副本在 `new_epoch` 升任新主时，**一律将本地已持久化的连续前缀 `1..=durable_seq` 原地前滚确认为新任期已提交前缀（`committed_seq = durable_seq`）**，以每槽 `max_local_id + 1` 初始化 `PrimarySeriesAllocator`，并将本地 `ReplicaSeriesDirectory` 中已持久化的全部 `SeriesDef` 灌回分配器（`restore_existing`），确保升主后已有序列精确复用原 `SeriesId`、新序列绝不与未补齐历史序列撞号；
   - **在役主/备留任跨任期推进与未提交尾部跨任期复制（`advance_incumbent_epoch` / `record_durable_write_with_origin_epoch`）**：当备副本故障替换由原主副本留任进入 `new_epoch` 时，调用 `advance_incumbent_epoch` 原地推进 `fenced_epoch = installed_epoch = new_epoch` 并完整保留主端分配器与本地状态；原主将旧任期留存的未提交尾部通过 `frame.epoch = new_epoch` 复制给新备时，允许帧内样本保留原始 `1 <= sample.origin.epoch <= frame.epoch` 并以该实际 `origin_epoch` 记入备端 `LineageHistory`，主备无需重写旧块即可保持 `OriginSeq` 与谱系完全一致。

---

## 9. 契约九：分叉与非分叉旧副本前缀钳制保留（`RetainedSource`）及整副本重建（D2 第 3 条、D5 第 5 步、H2、M1-G2、DEF-1、不变量 2/3/7）

1. **严禁原地尾部截断**：
   - 被网络隔离的旧主可能持有从未复制到幸存备副本的未提交分叉尾部，且这些数据可能已被每 10 秒一次的本地 Checkpoint 装入 L0/L1 Part、早先 WAL 段也可能已被回收，同时内存 `Head` 为无锁只追加结构；因此**存储引擎严禁提供或执行任何针对 WAL、`Head` 或 L0/L1 Part 的原地尾部截断回退操作**。
2. **重连谱系裁决、前缀钳制捐献与双副本覆盖回收屏障（`decide_rejoin_disposition` / `longest_common_prefix_watermark`，M1-G2 & DEF-1 固化）**：
   - 旧节点恢复重连时，纯本地比对持久化任期谱系 `LineageHistory`、当前权威谱系及新配置双副本历史覆盖状态 `active_pair_fully_covered`：
     - **谱系分叉且新配置未完成双副本覆盖、但存在非空公共前缀（`RejoinDisposition::RetainClampedPrefixDonor { clamp_watermark, reason }`，DEF-1）**：由 `longest_common_prefix_watermark` 纯协议计算出最长公共已提交前缀切点 `clamp_watermark = (last_common_epoch, last_common_seq)`，调用 `mark_retained_source(tablet_id, Some(clamp_watermark))` 将该副本置为带水位钳制的只读捐献态 `TabletRole::RetainedSource`——对外公共 `open_read_view` 为空（对齐不变量 8），内部 `export_logical_slice` 严格钳制在 `clamp_watermark` 以内（只允许导出分叉前已提交前缀，严禁泄漏任何分叉尾部样本、定义或账本），**严禁在双副本覆盖恢复前提前清盘**（防止紧随其后的单盘永久损毁抹除全集群唯一完好的已确认历史前缀，守护不变量 2）；待 `active_pair_fully_covered == true` 后再转为下一分支清盘重建；
     - **谱系分叉且新配置已完成双副本覆盖（或公共前缀为空 `last_common_seq == 0`）（`RejoinDisposition::WipeAndRebuildAsLearner`）**：立即隔离并调用 `remove_tablet` 清空该 tablet 整个本地副本目录（同时解除共享 WAL 切点约束），以全新的 `TabletRole::Learner` 身份经逻辑快照 + WAL 尾部追赶重建；
     - **非分叉且新主备尚未恢复双副本完整覆盖（`RejoinDisposition::RetainAsReadOnlyDonor`）**：置为 `TabletRole::RetainedSource`（`donor_clamp = None`）只读保留供数，严禁提前清盘；
     - **非分叉且新主备已完成双副本覆盖核验（`RejoinDisposition::SafeToRetireOrCatchUp`）**：当 `active_pair_fully_covered == true` 时，安全从 `catchup_from_seq` 追平复用或执行物理回收。

---

## 10. 契约十：Sans-IO 状态机、单调时钟双检租约与确定性仿真接口（D3、D10 M5、H1、不变量 9/10）

### 10.1 零系统时钟依赖与单调时钟主租约（`lease.rs`）

1. **注入式单调时钟 `Clock`**：控制面、复制状态机与存储引擎内部**严禁直接调用 `std::time::Instant::now` 或墙上时钟**，一律通过注入的 `Clock::now(&self) -> MonoInstant`（纳秒级单调计数）读取时间。
2. **晶振漂移双向保守折算与发包前计时（`MonotonicReadLease` / `LeaseTimingConfig`，DEF-6）**：
   - 默认参数：心跳间隔 `1s`、失联判定 `T_detect = 8s`、标称租约 `T_lease = 6s`、最大晶振漂移上界 `ε = 1%`（`10,000 ppm`），强制校验双向反偏安全不等式 `ceil((T_lease + 心跳间隔) × (1 + ε) / (1 - ε)) < T_detect`（默认 `7.141s < 8s`）；
   - 主副本从**发出心跳请求前**捕获的本地单调时刻 `heartbeat_sent_at` 起算租约到期时刻：
     `expires_at = heartbeat_sent_at + floor(T_lease × (1 - ε))`（默认 `6s × 0.99 = 5.94s`），彻底消除网络往返延迟膨胀与跨机 NTP 时钟偏移依赖。
3. **控制面换主静默期、Check-Quorum 门禁与计划内先撤租（H1 / DEF-6，`ControlPlaneEpochGate`）**：
   - **Check-Quorum 续租门禁**：控制面 Raft Leader 仅在自身持有有效 `leader_lease_valid == true`（最近一个 `T_election` 内获多数派心跳确认）时才允许应答续发 tablet 主租约；否则立即拒绝续租（`ContractError::ControlPlaneLeaderLeaseExpired`）；
   - **双向漂移加固的换主静默期**：新当选的控制面 Raft Leader 上任后，须按自身 `Clock` 静默等待 **`ceil((T_election + T_lease) × (1 + ε) / (1 - ε))`**（默认 `9.1818s`）后才允许递增任何 tablet 的 `epoch`，消除旧 Leader 晶振慢偏 `(1 - ε)` 与新 Leader 晶振快偏 `(1 + ε)` 叠加时的百毫秒级理论重叠窗口；
   - **计划内切换先撤租**：整 tablet 迁移切换（D5 第 4 步）或运维主动换主时，控制面必须先向旧主下发 `revoke` 并收到 `RevokeLeaseAck`（或等待旧租约最后发出时刻再过 `ceil(T_lease × (1 + ε) / (1 - ε))` 自然过期），随后才递增 `epoch` 启用新主。
4. **强一致读执行前 + 返回前双检门禁（Double-Check Gate）**：
   - **执行前（`check_before_read`）**：校验租约未撤销、任期匹配、`clock.now() < expires_at` 且 `committed_seq >= min_visible_seq`，签发带截止时刻 `deadline = expires_at` 的 `ReadExecutionTicket`；
   - **返回前（`check_before_return`）**：在查询求值完毕、向客户端写出 HTTP 200 响应前**再次调用 `clock.now()` 复检租约有效性与未撤销状态**；若求值期间因长 fsync、OS 调度停顿或虚拟机迁移跨过 `expires_at`（或中途收到 `revoke`），立即拦截返回 `ContractError::ReadLeaseExpiredDuringExecution` / `ContractError::LeaseRevoked`，确保不变量 9（读单调）与不变量 10（租约互斥）绝对成立。

### 10.2 Sans-IO 网络与确定性仿真引擎步进边界（`engine.rs`）

- **`Transport<M>`**：纯非阻塞消息投递接口（`WireEnvelope<M>`），使 PacificA 复制与控制面协议写成 100% 无 OS 线程、无真实 socket 的纯状态机，在单线程随机种子调度器下每秒可驱动数万步崩溃、非对称分区、包乱序与晶振漂移注入。
- **`TabletStorageEngine` 与 `SimStepEngine`**：
  - 定义统一的节点合批提交（`submit_node_write_batch` / `apply_node_replicate_batch`）、任期栅栏与留任/角色晋升前滚（`fence_tablet` / `mark_retained_source` / `advance_incumbent_epoch` / `promote_learner_to_secondary` / `promote_to_primary`）、便携幂等账本握手同步（`export_portable_retry_ledger` / `install_portable_retry_ledger`）、按 `ReadWatermark` 打开只见已提交视图（`open_read_view`）以及逻辑范围流式导出/安装（`export_logical_slice` / `install_logical_slice`）接口；
  - `SimStepEngine` 暴露无后台线程、无 `Condvar` 的同步步进钩子：`sim_step_group_commit`（驱动共享 WAL 刷盘推进 `durable_seq`）、`sim_step_seal_head`、`sim_step_checkpoint_l0`（生成 `HWTBL0P1` 多 scope L0 块并推进 `checkpoint_cut_seq`）与 `sim_step_compact_l0_to_l1`（拆分为 `HWPART01` 单 scope L1 块）；
  - `hourwing-tablet-contract` 内置确定性参考替身 `MemTabletEngine`，可直接作为 `M1-G4` 单 tablet 种子仿真器的存储后端，并与 `M1-G5` 真实 `FaultFs`/`CrashFs` 内核实现做双后端等价对拍。
