# R-03 写路径拆锁方案

**历史提案（2026-12-07）。** 后续实验见[并发读与隔离报告](../evidence/2026-12-07-m1-g7-v6-rwlock-and-isolation.md)，当前验收状态见[路线图](../../ROADMAP.md)。 本文针对 [产品写路径基线](../evidence/2026-12-04-m1-product-path-baseline.md) R-22 中“全宽度档的锁等待与租约异常需要在 R-03 拆分写路径串行点时定位”一项，给出改造步骤、涉及文件和验收条件。本文未改代码，也未编译或压测。文中函数位置基于 2026-12-07 的工作区，其中写路径 CPU 优化尚未提交，行号以函数名为准。

相关材料：[集群架构决策 D1–D12](cluster-architecture-decisions.md) · [Tablet 引擎接口契约](tablet-engine-contract.md) · [TLA+ 规约](../../specs/tla/README.md) · [产品路径夹具](../../bench/product-path/README.md) · [固定机写入上限复跑](../evidence/2026-12-04-m1-g7-fixed-host-write-saturation.md)

---

## 0. 不能改变的约束

1. RF=2，主备两份都持久化后才返回 HTTP 204（[集群架构决策 D2](cluster-architecture-decisions.md)）。
2. 已落盘但未提交的尾部，即 `(committed_seq, durable_seq]`，对所有读路径不可见（决策第 12 节不变量 5，契约“禁止本地落盘即公开”）。
3. 任一 `sync_data`、`sync_all`、`sync_dir` 或短写错误立即毒化存储会话，后续写入一律失败，绝不推进任何 `durable_seq`（契约 Fail-Stop 持久会话）。
4. 一个节点一路组提交，主备帧共用节点级共享 WAL（决策 D12）。
5. 不对 WAL、`Head` 或 L0/L1 Part 做原地尾部截断。

## 1. 现状：一个节点只有一条串行通道

| 事实 | 位置 | 后果 |
| --- | --- | --- |
| 每个节点一把存储池锁 `pool: Mutex<PersistentTabletPool<..>>` | `engine/crates/hourwing-cluster/src/runtime.rs` 中的 `struct StorageNode` | 主写准备、副本接收、提交推进、续租、查询和后台维护全部经过这把锁 |
| 主写在持锁期间执行 WAL `write_all_at` 与 `sync_data` | `PersistentTabletPool::submit_node_write_batch_for_replicate` → `append_wal_or_poison` → `SharedWalWriter::append_batch_durable` | 磁盘每慢 1 ms，节点上所有持锁操作都多等 1 ms |
| 提交推进也在持锁期间 `sync_data` | `PersistentTabletPool::advance_committed_batch` | 每组写入在锁内至少有两次 `fsync` |
| 备副本接收在同一把锁里落盘 | `engine/crates/hourwing-cluster/src/runtime/product.rs` 中的 `receive_replica_write` → `apply_node_replicate_batch` | 三节点下每台机器同时担任主和备，两种角色互相排队 |
| 续租先拿存储池锁读取水位 | `runtime.rs` 中的 `renew_node_leases` 与 `StorageNode::renew_primary_leases` | 锁被长期占用时续租延迟，租约过期后返回 503，与 R-22 k=32 档的 132 次 503 吻合 |
| 每节点只有一个主写线程，三步串行 | `engine/crates/hourwing-cluster/src/runtime/product/write.rs` 中的 `PrimaryWrites::work` → `run_primary_group` | 本地 WAL `fsync`、备副本 RPC 与远端 `fsync`、提交推进 `fsync` 依次完成后才处理下一组 |
| 有未提交尾部时拒绝新写入 | `runtime.rs` 中 `append_primary` 的 `primary has an uncommitted WAL tail` 检查 | 协议层禁止同一 tablet 的写入流水线 |

已有可沿用的模式：在线维护先在锁外构建和发布 manifest，再短暂持锁替换结果（`engine/crates/hourwing-tablet-store/src/store_pool/online.rs` 中的 `OnlineMaintenance::step`）。

R-22 基线（Linux 基准宿主机，3 vCPU / 12 GiB，200 万活跃序列，候选 `7327f22`）：

| 放置 | 样本/秒中位 | 写入 p99 中位 | 锁等待 / 持有 p99 桶上界 | 503 |
| --- | ---: | ---: | ---: | ---: |
| 单 key k=4 | 120,933 | 1.229 s | 100 / 100 ms | 0 |
| 单 key k=32 | 40,267 | 5.719 s | 1,000 / 200 ms | 132 |

## 2. 改造步骤

前两步风险低，预期收益最大。第 3 步改协议，须先过 TLA+。第 4 步只在前三步之后锁等待仍是首要瓶颈时启动。

### 第 0 步：按持锁者拆分锁统计（约 0.5 天）

在现有锁等待与持有直方图上增加持锁者标签：主写准备、主写 WAL 落盘、副本接收、提交推进、续租、查询、后台维护。复跑 R-22 的 k=4 与 k=32，确认首要持锁者，作为后续各步的对照。

涉及文件：

- `engine/crates/hourwing-cluster/src/runtime/product.rs`：状态与指标输出。
- `engine/crates/hourwing-cluster/src/runtime/product/write.rs`、`runtime.rs`：各持锁点打标签。
- `bench/product-path/telemetry.py`：按标签汇总。

### 第 1 步：`fsync` 移出存储池锁（约 3–5 天）

把三条写盘路径各拆成三段：

1. **持锁准备。** 校验、分配 `tablet_seq` 与 node LSN，编码 WAL 字节。暂存的 tablet 状态登记为待发布，同一 tablet 的下一次准备从待发布状态继续。
2. **释放存储池锁写盘。** 共享 WAL 的文件写入与 `sync_data` 改由独立的 WAL I/O 锁串行执行，按 LSN 顺序落盘。
3. **短暂持锁发布。** 按 LSN 顺序把待发布状态并入 `tablets`，然后才把回执交给调用方。

规则：

- 未发布的数据不进入 `tablets`，读路径看不到，满足约束 2。
- 任一写盘失败即毒化存储池，所有待发布批次一并失败，不发出回执，满足约束 3。
- 后台维护在 WAL 轮转、checkpoint 和段回收时，跳过含待发布 LSN 的段。
- 三条路径共用同一个 WAL I/O 锁，仍是一节点一路组提交，满足约束 4。

涉及文件：

- `engine/crates/hourwing-tablet-store/src/wal.rs`：把 `append_batch_durable` 拆为准备（编码、预留 LSN）与写盘（`write_all_at` + `sync_data`）两段；写盘部分可单独放进 `wal_io.rs`。
- `engine/crates/hourwing-tablet-store/src/store_pool.rs`：`submit_node_write_batch_for_replicate`、`apply_node_replicate_batch`、`advance_committed_batch` 改为准备、写盘、发布三段接口。保留原函数作为包装，供 `sim_step_group_commit`、仿真和现有测试使用。
- `engine/crates/hourwing-tablet-store/src/store_pool/online.rs`：与待发布批次的互斥。
- `engine/crates/hourwing-cluster/src/runtime.rs`：`append_primary` 在写盘期间释放存储池锁。
- `engine/crates/hourwing-cluster/src/runtime/product.rs`：`receive_replica_write` 同样处理。
- `engine/crates/hourwing-cluster/src/runtime/product/write.rs`：`run_primary_group`、`replicate_primary_prefix` 调整锁区间。
- `engine/crates/hourwing-cluster/src/sim_harness.rs`：覆盖“已准备未发布”的新交错，保证 G6 种子仿真与真实路径一致。

### 第 2 步：续租与查询不再等待写入（约 2 天）

- 每个 tablet 的已提交水位另存原子快照，在发布和提交推进时更新。`renew_node_leases` 读快照，不拿存储池锁。
- 统一锁顺序为先 `pool` 后 `leases`，整理 `check_primary_ticket` 中的嵌套加锁。
- 存储池锁改为 `parking_lot::RwLock`。查询和只读检查取读锁，彼此并发。

涉及文件：`runtime.rs`（`StorageNode`、`renew_primary_leases`、`renew_node_leases`）、`runtime/product/partial_rate.rs` 等读路径、`store_pool/online.rs`（锁类型）。

### 第 3 步：主写流水线（约 1–2 周，协议改动）

允许每个 tablet 最多有 W 个“主副本已落盘、等待备副本确认”的批次。第 N 组等待备副本时，第 N+1 组可以写本地 WAL。`replicate_primary_prefix` 已按连续前缀推进提交，主要改动是放开“拒绝未提交尾部”。

- 先修改 `specs/tla/PacificATablet.tla`，加入窗口 W，正向检验 `Inv1`–`Inv10`，新增一个窗口越界的负向突变。规约不过不写代码。
- 核对升主前滚规则：幸存备副本把 `1..=durable_seq` 确认为新任期已提交前缀。窗口变大后，前滚的未确认批次随之变多。这些批次未向客户端确认，语义不变，但需在 TLA+ 中覆盖。
- `engine/crates/hourwing-pacifica/src/replica_fsm.rs`：在途批次恢复逻辑。
- `runtime.rs`：`append_primary` 中的未提交尾部检查改为窗口检查。
- `runtime/product/write.rs`：主写线程改为多级流水线。
- 可选：同一节点上主写与副本接收的帧合入同一次 `fsync`。

### 第 4 步：按 tablet 拆状态锁（视情况）

`tablets` 改为每个 tablet 一把锁，节点级只保留 WAL I/O 锁与 catalog 锁。此步要改约 4,400 行的 `store_pool.rs`，只在前三步完成后锁等待仍居首位时启动。

## 3. 验收

### 3.1 正确性（每一步都要通过）

- 固定机 `bash tools/check.sh` 全部通过，测试数不低于 `78e497d` 的 791 通过、0 失败。
- `g6_review_regressions` 34/34；G6 千种子 0 违例、0 夹具错误。
- 单节点 `hourwing` 与分布式 `hourwing-tablet-cluster` 各自通过 PromQL 2,434/2,434 回放，`--require-commitments` 审计通过。
- 三进程原盘强停重启、跨入口原样重试，与客户端确认账本对照，零缺失、零错值、零重复。

新增测试：

| 测试 | 方法 | 通过条件 |
| --- | --- | --- |
| 慢盘不阻塞全局 | `hourwing-faultfs` 的 `Delay` 让 WAL `sync_data` 阻塞 2 秒 | 期间查询与续租在 50 ms 内完成，无租约过期 |
| 写盘失败不泄漏回执 | 两批待发布时让第一批 `sync_data` 失败 | 两批都失败，存储池毒化，无 204 |
| 写盘后发布前崩溃 | 用 `CrashFs` 在写盘与发布之间崩溃 | 重启后从 WAL 恢复；已确认数据全部在，未确认数据可有可无 |
| 不读未发布数据 | 并发查询与写入交错 | 查询结果从不超过提交水位 |
| 第 3 步专项 | TLA+ 窗口 W | 正向检验通过，新突变被捕获 |

### 3.2 性能（固定机，R-22 夹具与同一份语料）

语料载荷 SHA-256 沿用 `cf0999878f388882ba0655b2b373774899068ff76b579bb357c7522dc739e8b6`，资源限额、并发、发包节奏和确认口径与 R-22 相同。

| 指标 | 基线 | 第 1、2 步后 | 第 3 步后 |
| --- | ---: | ---: | ---: |
| k=32 锁等待 p99 桶上界 | ≥ 1 s | ≤ 10 ms | ≤ 10 ms |
| k=32 吞吐 | 40,267 | ≥ 同二进制 k=4 | 随 tablet 数增长 |
| 租约过期 503 | 132 | 0 | 0 |
| k=4 吞吐 | 120,933 | ≥ 基线 97% | 200 万档 ≥ 250,000 |
| 写入负载下查询 p99 | 见 G7-7 | 低于基线 | 复测 G7-7 比值 |

现有窗口每 15 秒最多投递 200 万样本，观测上限为每秒 133,333。第 3 步的 25 万目标需先明确高供给测法。

每档三轮取中位数，由独立会话从产品入口复跑。结论写入 `docs/evidence/YYYY-MM-DD-m1-r03-lock-split.md`，并更新 `docs/gates.json`。

## 4. 开工前提

- 2026-12-07 工作区中的写路径 CPU 优化尚未提交，改动正好覆盖 `runtime.rs`、`store_pool.rs`、`wal.rs` 与 `runtime/product/write.rs`。等它合入 `main` 后，再从新 `main` 开始第 0 步。
- 本方案不涉及冻结区路径。
- 第 3 步改变协议，开始前须负责人确认。
