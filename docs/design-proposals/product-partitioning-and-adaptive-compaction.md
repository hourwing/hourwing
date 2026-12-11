# 按 RouteKey（产品／多租户）隔离、自适应块管理与高基数设计规格

**状态：已定稿（2026-11-30 负责人拍板生效，与 [集群架构决策 D1–D11](cluster-architecture-decisions.md) 联合收口；同日按 [定稿架构复审](../reviews/architecture-final-review-2026-11-30.md) 补充 §5.1 L0 多 scope 分段与 §7 契约条目 4–10）。** 本规格将原先的业务概念“产品（Product）”抽象升级为通用的**路由隔离键 `RouteKey`**（支持 `<namespace>` 或 `<namespace>:<subkey>`，底层映射为不可变的 `scope_id: u32`），一套机制零改造同时满足**单组织按产品线隔离**与**原生多租户隔离**。`hourwing-engine` 与 `hourwing-promql` 专职作为分布式节点内部的 **Tablet 存储与流式算子内核**演进。

相关材料：[集群架构决策文档（D1–D12）](cluster-architecture-decisions.md) · [Tablet 引擎接口契约（M1-G1）](tablet-engine-contract.md) · [M1-G2 TLA+ 规约与 TLC 报告](../../specs/tla/README.md) · [路线图 M1–M3](../../ROADMAP.md) · [存储设计](https://github.com/hourwing/hourwing/blob/29416b9111746173f263aa857f0b48970889c520/engine/DESIGN.md) · [贡献与工程原则](../../CONTRIBUTING.md)

---

## 1. 背景与完成标准

### 1.1 已生效的目标标准（见 `CLAUDE.md`）

1. **持久化强于 VM**：确认即双盘落盘，RF=2 下单节点故障已确认写入零丢失；每个对照数字旁均标注双方的确认语义（VM 集群为内存接纳即确认）。
2. **核心资源指标打平或小胜**：同硬件、对等配置下，写入吞吐 ≥ VM 集群的 95%，每活跃序列内存和每样本磁盘 ≤ VM 集群的 105%（默认容差 5%）。
3. **查询延迟如实对照**：高基数 PromQL p99 与标签检索 p99 逐格对照并报告差距，不设必胜门槛，但不得因 churn、冷块合并或其他 `RouteKey`（产品／租户）负载而失败或明显劣化。
4. **差异化能力**：双盘零丢失、原生直方图、**基于 `RouteKey` 的一等路由与多租户硬隔离**、**高基数自适应管理**。

### 1.2 要根治的两个核心痛点

1. **吵闹邻居**：低基数稳定 `RouteKey` A 与高基数高 churn `RouteKey` B 共享集群时，B 的写入、合并、倒排索引和查询不得拖累 A。
2. **冷数据合并后查询超限失败**：历史冷数据合并后，原本可查的窄时间窗查询不得因为混入其他 `RouteKey` 序列或混入同一天内已退役的 churn 序列而触发 `cost_limit` 失败。

---

## 2. 改造前代码基线快照（`main@8fe36e8`）

| 方面 | 改造前现状 | 代码依据 |
| --- | --- | --- |
| 路由与租户命名空间 | 无 `RouteKey` / 租户维度，所有写入共享全局命名空间 | `ROADMAP.md` |
| 分片与单机外壳 | 单进程写死 2 个分片（`shards.rs`），`cluster_store` 写死三成员，存在独立单机与集群两套入口路径 | `crates/hourwing/src/shards.rs`、`cluster_store.rs` |
| 序列 ID | `[slot:16][local:48]`，本地自增分配 | `engine/DESIGN.md` §9 |
| 块（part）粒度 | 按 UTC 自然日切分，仅在同一天内按字节大小做 size-tiered 合并（4–16 个输入） | `engine/DESIGN.md` §5.1、§5.3、§5.5 |
| 时间裁剪 | 按天存在位图仅用于导出，查询按块级时间范围粗筛 | `engine/DESIGN.md` §6 |
| 活跃内存与倒排 | `Head` 只追加不回收，倒排 `RoaringBitmap` 全量常驻内存 | `engine/DESIGN.md` §3.1、§3.3 |
| 冷身份查找 | 线性扫描冷 catalog 段；运行期 `Head` 分代轮转未开启 | `engine/bench/CATALOG-LOOKUP-COST.md` |
| 查询执行 | 全量物化 `Vec<Series>` 与 `BTreeMap` 标签集，单查询上限 10 万序列、并发上限 2 | `http/promql/source.rs:16-21`、`http/promql.rs:22-26` |
| 历史修复缺口 | 依赖物理块序号 `seq`（`ReadGap`），要求主备物理块对齐 | `shards/progressive.rs:11-19` |

---

## 3. `RouteKey` 作为一等命名空间与天然多租户模型（已拍板规则）

1. **HTTP 入口传递与开源生态兼容**：
   - 同时支持三种等价入口：① URL 路径前缀 `/r/<route_key>/api/v1/...`；② 请求头 `X-Hourwing-Route-Key`；③ 开源事实标准多租户头 **`X-Scope-OrgID`**（Prometheus、Grafana、OpenTelemetry Collector、Vector 原生支持，且在 M2 跨信号联邦查询时可直接原样透传至外部 Trace/日志后端）。
   - 若同一请求携带多个入口标识且取值不一致，直接返回 `400 Bad Request`。
2. **两段式键语法（`<namespace>` 或 `<namespace>:<subkey>`）与不可变 `scope_id: u32`**：
   - **单公司按产品线隔离**：直接传 `<product>`（如 `cmdb`、`pay`）。
   - **多租户及租户内子项目隔离**：传 `<tenant>`（如 `acme`）或 `<tenant>:<subkey>`（如 `acme:pay`、`acme:search`）。
   - **扁平 4 字节引擎映射**：控制面 Raft 维护 `route_key ↔ scope_id: u32` 映射表（预留 `0 = default`、`1 = platform`）及前缀索引 `namespace → [scope_id...]`；**底层存储引擎的 WAL、块文件、目录和内存索引内部一律只存扁平不可变的 4 字节 `scope_id: u32`**，零额外存储字节开销。
   - **零拷贝改名**：`RouteKey` 改名仅在控制面原子更新名称映射表，O(1) 完成，零磁盘数据重写；业务拆分或合并按时间切点启用新 `scope_id`。
3. **从普通路由键升级为“真多租户”的三条硬隔离边界**：
   - **① 数据与索引硬隔离（非仅哈希分流提示）**：序列逻辑身份定义为 `(scope_id, 规范化标签集)`。即使两个小 `RouteKey` 通过 Shuffle Sharding 共用同一个 `shared` tablet，它们的 `SeriesID`、物理块文件、倒排段与查询裁剪均按 `scope_id` 严格隔离，物理上不可能互读或混并。
   - **② 内网宽松模式与多租户严格模式开关**：
     - 宽松模式（`require_route_key = false`，单组织默认）：未携带 `RouteKey` 的请求自动归入 `default`（`scope_id = 0`），零配置兼容存量采集器。
     - 多租户严格模式（`require_route_key = true`）：拒绝任何未携带 `RouteKey` 的匿名请求，并强制校验 `Token → 允许读写的精确键或 <tenant>:* 前缀列表`（越权返回 `401`/`403`）。
   - **③ 查询扇出与运维诊断视图硬隔离**：
     - 普通查询默认限定单个 `RouteKey`；在多租户模式下，持有 `<tenant>:*` 前缀授权的租户可在自身前缀内跨子项目扇出查询（受租户级并发与基数限流保护），绝不可能触达其他租户；全集群跨租户查询仅限显式平台管理员权限，平台自身监控指标单独写入内置 `platform`（`scope_id = 1`）。
     - 诊断与发现接口（`/tsdb-status`、`/api/v1/labels`、`/api/v1/series`、`/api/v1/metadata` 及 D7 缺口报错）严格按调用方授权的 `scope_id` 过滤返回，绝不泄露同节点其他租户的指标名、基数排行或全局物理块信息。
4. **物理 `SeriesID` 编码**：
   - `SeriesID` 保持 64 位 `[slot:16][local:48]`，由所属 tablet 主副本唯一分配（见 [集群架构决策 D2/D4](cluster-architecture-decisions.md#5-决策-d4分片单元shuffle-sharding-与序列-id-映射)）；`scope_id: u32` 作为 tablet 内分区目录与块元数据的外层键，不挤占 64 位 `SeriesID` 空间，保证同一 `scope_id` 在块内 `SeriesID` 连续排列，完整保留页内游程编码效率。

---

## 4. 两级路由与多维资源隔离

```
请求 ─► route_key → scope_id: u32 → 分片组（scope_group，控制面版本化路由表）
          ├─ shared 组（小规模 scope）：32 宏段 Shuffle Sharding（每 scope 固定 k 个宏段）+ 段内 128 连续槽 → tablet → 主备双副本
          └─ 独立分片组（大规模 scope）：独占 4,096 槽切分为 16/32 个连续槽 tablet → 主备双副本
```

- **晋升独立组不阻塞写入**：当 `shared` 组中的某个 `scope_id` 持续增长跨过升级阈值时，控制面为其创建独立分片组承接切换时刻 `T_switch` 之后的新写入；历史数据留在原 `shared` 子集按保留期自然淘汰，跨 `T_switch` 的查询自动并集读取旧 `shared` 子集与新独立组，M1 无需在线拆槽搬迁旧块。
- **节点内硬配额与公平调度**：路由隔离之外，存储节点按 `scope_id`（及 `<tenant>:*` 租户汇总配额）强制执行：活跃序列上限、每小时新建序列上限、写入字节/点速率上限、单查询内存与扫描预算，并在写入准入、后台合并调度和查询执行队列上实施按 `scope_id` 公平排队，防止共享池内单一吵闹租户/产品耗尽节点资源。

---

## 5. Tablet 内部自适应块管理（已裁剪定稿）

### 5.1 核心取舍：全部采用按 `scope_id` 的独立物理块，砍掉“打包块”

- **分区键固定为 `(scope_id, 时间窗)`**：在每个 tablet 副本内部，任何合并与拆分都严格限制在同一 `scope_id` 边界之内，绝不跨 `scope_id` 混写数据块或倒排段。
- **明确裁剪（否决原草案“小规模打包块 Pack Parts”）**：M1 **不实现**将多个小 `scope_id` 塞进同一物理文件的 slab 打包块。所有级别的 `scope_id` 均生成各自独立的 part 文件——小基数 `scope_id` 因放大率低可自然合并至最长 7 天时间跨度，单节点数千个文件在现代 `ext4`/`xfs` 下无元数据瓶颈，而砍掉打包块可直接消除“跨租户不同保留期局部删除写放大”和“多租户合装文件物理隔离审计与崩溃恢复”两大复杂度源。
- **L0 例外：checkpoint 产物允许多 scope 分段（2026-11-30 复审修订 H4）**：上面“数千个文件”的估算只覆盖合并后的稳态。checkpoint 每 10 秒一次，`shared` 组一个 tablet 可能承载几十个小 `scope_id`，若每次 checkpoint 都按 scope 各写一个文件，合并前每分钟会产生数百个极小 part，文件数与 manifest 体积失控。因此 **L0（checkpoint 直接产物）允许一个文件内按 `scope_id` 分段**：每段有独立的页范围、索引目录、序列位图与时间范围，查询只读本 scope 的段；**第一次合并时即按 scope 拆成独立文件**，L1 及以上严格保持一 scope 一文件。L0 分段只存在于短暂的热层，不参与保留期删除与长期隔离审计；崩溃恢复沿用同一有序发布协议。

### 5.2 `scope_id` 自动分级（带滞回，仅作用于新块与后续自然合并）

按过去 7 天各基础时间窗（默认 2 小时）活跃序列数的 p95 自动分级（具体阈值在内核实现时通过本地微基准标定微调）：

| 级别 | 活跃序列参考范围 | 路由归属 | 块策略与单块最大跨度 `T_max` |
| --- | --- | --- | --- |
| `small` | < 20 万 | `shared` 组（Shuffle Sharding） | 独立块，允许合并至 `1–7 天`（受放大率 `a` 约束） |
| `medium` | 20 万 – 200 万 | 独立分片组或 `shared` 大配额 | 独立块，`T_max = 1 天` |
| `large` | > 200 万 | 独立分片组 | 独立块 + 超 `S_max` 按序列哈希拆分为 `2^k` 份，`T_max = 2 小时 – 1 天` |

**滞回防抖**：超过升级阈值 `1.2×` 才升级，低于 `0.5×` 才降级；级别或保留期调整只作用于新生成的块和下一次常规合并，不做专门的全盘重写。

### 5.3 合并与拆分判据：按“并集序列数 `U` 与放大率 `a`”决策

对同一 `scope_id` 的候选块集合 `M` 计算：
- `U = |∪ series(Mi)|`：利用各块持久保存的 `SeriesID` `RoaringBitmap` 做一次按位或即可精确得出，CPU 开销极低；
- `W`：基础时间窗（2 小时）内活跃序列数的均值；
- `a = U / W`：**序列放大率**（衡量窄窗口查询落在该合并块上时多看到的非活跃历史序列倍数）；
- `S`：总样本数；`T`：合并后时间跨度。

**仅当同时满足以下四个条件时才允许合并**（保留字节级 size-tiered 作为限制写放大的次级条件）：

```
U ≤ S_max(级别)   且   a ≤ A_max   且   S ≤ samples_max   且   T ≤ T_max(级别)
```

- **稳定 `scope_id`**：`U ≈ W`、`a ≈ 1`，一路合并至长跨度大块，文件数少、压缩率高。
- **高 churn `scope_id`**：`U` 随时间窗迅速膨胀，`a` 触顶后自动停止跨窗大合并，从源头避免单块序列数爆炸。
- **超大基数块拆分**：单块 `U > S_max` 时，按序列哈希位拆分为 `2^k` 个独立块，控制单块索引体积并支持并行扫描。

### 5.4 块内细粒度序列时间索引（查询不超限的第二道防线）

- 每个 part 在索引段紧凑编码**每条序列在该块内的 `[min_ts, max_ts]`**（相对于块 `base_ts` 的变长/定长偏移）。
- 查询规划先按请求实际需要的输入窗口 `[start - lookback, end]` 过滤块内序列：**查询序列数上限（如 `MAX_SERIES`）只计入该时间窗内真正存在样本的序列**，使后台合法合并永远不会把昨天能查的查询变成今天超限失败。

### 5.5 合并调度与持久化发布

- 优先级顺序：① 超 `S_max` 硬上限块的拆分 → ② L0 多 scope 分段文件按 scope 拆分 → ③ 文件数超标的 `(scope_id, 时间窗)` 合并 → ④ 常规 size-tiered 合并。
- 受全局与按 `scope_id` 两层 I/O、CPU 令牌桶限速，并与前台 WAL `fdatasync` 隔离带宽，消除密集写场景的合并背压尾延迟。
- 严格沿用有序原子发布协议：新块 `sync_all` → 目录 `sync_dir` → 原子替换 `MANIFEST` → 回收旧块；`FaultFs` 与 `CrashFs` 覆盖合并与拆分全部切点。

---

## 6. 高基数内核与“去独立单机外壳”演进路线

### 6.1 停止独立单机版外壳投入，统一为单一 Tablet 架构

直接面向分布式产品交付，**砍掉独立的单机版外壳路线**：
- 单一 `hourwing` 二进制始终运行统一的 `无状态路由层 + 控制面 + 本地 tablet 存储池`：单机开发体验即启动 1 个节点（`RF=1`、单节点控制面、本地多 tablet），生产集群即启动 3+ 个节点（`RF=2`、3 投票控制面、跨机多 tablet）。
- 停止演进写死双分片的 `shards.rs`、单机换盘工具以及单独的“Hourwing 单机 vs VM 单机”云端正式三轮压测，云资源集中在 M1 与 S 阶段直接对标 VM 集群版。

### 6.2 Tablet 存储与流式算子内核必做三件套（与分布式骨架双线并行）

以下三项能力位于每个分布式节点的本地 tablet 内部，决定集群在高基数与 churn 下能否达标，与控制面/复制层按模块边界并行开发：

1. **按 `(scope_id, 时间窗)` 分代的 `Head` + 持久化分区身份索引**：
   落地 `DESIGN.md §3.3` 的分代驱逐，将不活跃历史序列迁出内存 `Head`，使节点 RSS 严格随当前活跃序列数变化，不再随累计历史序列数单调上涨；旧序列回归时仅按哈希分区探测冷身份索引。
2. **按时间切块的落盘倒排索引与有界缓存**：
   近期热窗口倒排 `RoaringBitmap` 驻留内存，历史窗口倒排序列化落盘并经有界 LRU/Clock 缓存按 `(scope_id, 时间窗)` 按需加载；正则匹配提取字面量前缀与多分支精确查找。
3. **全程基于 `u32` 符号 ID 的流式扫描与 Tablet 局部部分聚合下推**：
   重构 `http/promql/source.rs` 与 `hourwing-promql`，消除查询路径每条序列解码分配 `BTreeMap` 与每步 `BTreeSet` 去重；在每个 tablet 内部按紧凑分组键流式累加 `sum`、`count`、`min`、`max`、`topk`、`rate` 及原生直方图桶，路由层只汇总各 tablet 的轻量中间态，并受单查询内存硬预算保护。

---

## 7. 与 PacificA 双副本集群的接口契约

> **落地状态（2026-11-30）**：门禁 `M1-G1` 权威契约已定稿于 [tablet-engine-contract.md](tablet-engine-contract.md)，并落实为零循环依赖契约核心 crate [`hourwing-tablet-contract`](../../engine/crates/hourwing-tablet-contract/src/lib.rs)（10 模块、37 项单测、全工作区离线 `--locked` clippy 零警告通过）；门禁 `M1-G2` 形式化验证已于 [specs/tla/README.md](../../specs/tla/README.md) 完成。

主备物理块布局完全解耦（[集群架构决策 D8](cluster-architecture-decisions.md#9-决策-d8副本的物理布局与逻辑覆盖)），`hourwing-engine` 向分布式复制层暴露固定的一页 **Tablet 引擎契约**：

1. **主分配身份写入与入组继承 `max_local_id`**：接收携带 `(scope_id, sub_batch_id, tablet_seq, epoch)` 及主副本已分配 `SeriesID` 的定义与样本帧，落盘 WAL、更新每槽 `max_local_id` 与有界 `retry_ledger` 后返回持久回执；`Backfilling` 新备入组握手同步持久化主副本每槽 `max_local_id`（M1-G2 TLC 验证固化）。
2. **栅栏与前滚恢复**：支持写入任期栅栏（fence 帧）阻断旧主；备升主时保持本地已落盘连续前缀前滚生效。
3. **逻辑范围导出与安装**：按 `(scope_id / 槽范围, committed_seq_range, [min_ts, max_ts])` 从本地独立合并的块与 WAL 导出流式快照供 learner 迁移和后台补历史安装，彻底取代基于物理块序号的 `ReadGap`。

**2026-11-30 复审与 M1-G2 TLC 补充的契约条目**（详见 [tablet-engine-contract.md](tablet-engine-contract.md)、[集群架构决策 D2/D6/D12](cluster-architecture-decisions.md) 与第 15 节门禁 M1-G1/M1-G2）：

4. **节点级共享 WAL + tablet 逻辑流**：一个节点一路组提交，帧头携带 `(tablet_id, epoch, tablet_seq)`；每个 tablet 独立维护栅栏、提交水位、账本、`max_local_id` 与 checkpoint 切点；part 按 `(tablet, scope_id, 时间窗)` 分区。
5. **可见性 ≤ 已提交水位**：读视图只暴露 `(epoch, tablet_seq) ≤ committed_seq` 的数据，staging 行与 part 可追溯到 `tablet_seq`。
6. **补历史期间随样本附带序列定义帧**，备副本对重复定义做幂等校验。
7. **冲突版本 `(epoch, tablet_seq, ordinal)`**，备副本按 `tablet_seq` 顺序应用。
8. **账本有固定有效窗口**（初值 10 分钟，按条数与字节淘汰最旧条目）。
9. **L0 多 scope 分段**（§5.1），首次合并即按 scope 拆分。
10. **分叉副本整副本重建与旧副本 `RetainedSource` 前缀钳制回收屏障**：严禁对 WAL/`Head`/Part 做原地尾部截断；在新主备完成双副本完整覆盖核验前，重连的非分叉旧副本与具备非空公共前缀的分叉旧副本（按最长公共前缀 `clamp_watermark` 钳制导出）均保持 `RetainedSource` 只读捐献态禁止提前清盘，核验通过后分叉副本再清空整副本作为 learner 重建（M1-G2 & DEF-1 验证固化）。

---

## 8. 验收标准（在统一分布式 Tablet 架构上执行）

| # | 验收项 | 通过条件 |
| --- | --- | --- |
| V1 | `RouteKey` 性能与多租户隔离 | ① 性能隔离：集群内 `RouteKey` A（5 千条稳定序列）与 `RouteKey` B（500 万条序列、每小时 churn 10%）共存，B 负载翻 10 倍时，A 的写入 p99 和查询 p99 相对单独运行劣化 ≤ 10%（`shared` 共享组）或无显著变化（独立分片组）；<br>② 多租户安全隔离：开启 `require_route_key = true` 时，两个不同租户写入完全相同的指标与标签，查询、标签发现与 `/tsdb-status` 严格互不可见，越权请求返回 `401`/`403` |
| V2 | 合并对查询透明 | 同一窄窗口查询在数据经历多轮后台合并前后结果逐点一致，计入查询配额的序列数仅按查询时间窗内实际有样本的序列统计，不因块合并而超限失败 |
| V3 | 触达块数有界 | 查询 `scope_id`、时间范围 `R` 时，每个涉及 tablet 触达的块文件数受 `ceil(R / T_span) × 拆分因子 + 常数` 约束 |
| V4 | 崩溃与故障恢复正确性 | `FaultFs` 与 `CrashFs` 全覆盖块合并、超限哈希拆分与 `MANIFEST` 原子切换；结合单进程确定性仿真，已确认写入零丢失，冷开后与外部账本逐点一致 |
| V5 | 千万级高基数与 Churn | M1 集群在 1000 万活跃序列、每小时 churn 10%、连续 24 小时负载下：各节点 RSS 曲线平稳收敛；满足 `CLAUDE.md` 资源容差（吞吐 ≥ VM 集群 95%，内存与磁盘 ≤ 105%），如实披露标签检索 p99 与触达 100 万序列的 `sum by (namespace) (rate(x[5m]))` p99 及峰值内存 |
