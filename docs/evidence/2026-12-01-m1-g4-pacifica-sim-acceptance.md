# M1-G4 `hourwing-pacifica` 单 Tablet 千种子确定性仿真独立验收摘要（2026-12-01）

- **结论**：门禁 `M1-G4`（`hourwing-pacifica` Sans-IO 复制状态机、控制面租约/静默期/故障升主/整 Tablet 5 步 Learner 迁移及千种子确定性故障注入仿真）**PASS**。
- **基线提交**：`3bd9bec`（`origin/main`；工作区含 `engine/crates/hourwing-pacifica` 实现）。
- **实现会话 / 独立验收会话**：实现 `de347680-7994-44d0-9184-0fcd06b3ea6b`（`gemini-4-carbon-high`） · 独立验收 `3c8624a5-0203-43e1-8aa0-e43aa4d34f32`（`gemini-4-carbon-high`）。
- **验收时间**：第 2 轮终审，`2026-12-01T16:56:12+08:00`。
- **门禁定义**：[集群架构决策 §15 `M1-G4`](../design-proposals/cluster-architecture-decisions.md#15-推进门禁2026-11-30-复审修订以门禁替代周次) · [§12 正确性不变量 `Inv1`–`Inv10`](../design-proposals/cluster-architecture-decisions.md#12-必须进入规格的核心不变量)。

## 1. 独立复跑与分布外种子压测结果

受验对象为 `engine/crates/hourwing-pacifica`。

| 检查 | 结果 |
| --- | --- |
| `cargo fmt -p hourwing-pacifica -- --check` | 通过（0 差异） |
| `cargo clippy --locked --offline -p hourwing-pacifica --all-targets -- -D warnings` | 通过（0 告警） |
| `tests/targeted_faults.rs`（13 项定向故障单测） | 13/13 通过（耗时 `0.01s`） |
| `tests/thousand_seeds.rs`（`0..1_000` 官方千种子，3/4/5 节点拓扑） | 1,000/1,000 通过（100,000 步，`Inv1`–`Inv10` 零违例，耗时 `4.33s`） |
| 独立分布外未见种子 `10_000..11_000`（1,000 种子） | 1,000/1,000 通过（100,000 步，零违例） |
| 独立极端混沌种子 `20_000..20_100`（`drop=80‰, dup=80‰`） | 100/100 通过（零违例） |
| 生产代码 `unsafe` / `unwrap` / `expect` / `panic` / 物理时钟 / OS 线程 | 0 处（100% Sans-IO） |

官方 `0..1_000` 千种子累计故障与协议覆盖计数：`writes_204 = 49,733`、`retry_hits = 9,214`、`reads_200 = 41,389`（备分流读 `9,616`）、跨租约过期/撤租拦截 `1,190`、缺口 Fail-Closed `19`、节点崩溃 `2,072`、单盘永久损毁 `395`、非对称分区 `1,296`、控制面换主 `1,055`、主故障前滚升主 `949`、备故障替换回填 `1,018`、5 步整 Tablet 迁移完成 `688`、乱序重排缓冲触发 `39`、旧纪元栅栏拒绝 `19,298`、L0 checkpoint `9,483`、L0→L1 拆分合并 `16,505`。

## 2. 两轮对抗审查闭环记录

第 1 轮 → 第 2 轮关闭 `PAC-DEF-1`..`6`：
1. **消除控制面跨分区偷看与少数派提交风险（`PAC-DEF-1`）**：引入 `commit_index` 与 `can_commit_raft_mutation()`，严格区分 D1 纯内存续租（仅限已提交纪元）与需存活双向多数派连通方可提交的 `CpReplicatedState` 变更；`elect_new_cp_leader` 仅从新多数派成员自身选取最高 `(cp_term, commit_index)` 已提交状态。
2. **物理时间子步级实时核账（`PAC-DEF-2`）**：在 `advance_time_and_deliver` 每个离散包到达与 `50ms` tick 子步后立即核验 `Inv1`、`Inv10`（`±10,000 ppm` 反向晶振漂移同物理时刻租约互斥）、`Inv8` 及 `ControlDropReplicaReq` 发出瞬间的 `Inv7` 双副本覆盖前置条件。
3. **持久化 `highest_cp_term_seen` 与删除/擦除/撤租 `Epoch` 栅栏（`PAC-DEF-3`）**：跨崩溃持久化拦截旧 `cp_term` 控制包，`ControlDropReplicaReq` 与 `ControlRejoinDispositionReq` 增加 `max_target_epoch` 防止延迟重复包误删已重注册的高纪元活跃副本。
4. **`Inv5` 永久丢数零豁免与 M2 主毁盘/新备 `410` 同步（`PAC-DEF-4`）**：重叠已声明永久丢数区间的 `200 OK` 无条件判 `Inv5` 违例；覆盖活跃主直接毁盘且备副本未补齐场景，并将 `PermanentDataLossConfirmed` 同步落盘至新主与新备。
5. **真实崩溃状态重建与活跃 CP Leader 崩溃（`PAC-DEF-5`）**：`< T_detect` 短暂重启自动从持久 `CoverageManifest` 恢复 `preferred_donor` 续传回填，永久丢数 `410` 跨重启保持；放开随机崩溃命中活跃 CP Leader 并强制退回 `Follower` 清空 D1 易失内存表。

## 3. 本机原始回执

目录：`.hourwing/m1-g4-pacifica-acceptance-20261201/`。

| 文件 | SHA-256 |
| --- | --- |
| `acceptance-summary.json`（第 1 轮） | `40402eb2a577de8dd78d076e73f79698b03c848371ab07cd282d9f6c32fbac52` |
| `round2-acceptance-summary.json`（第 2 轮） | `cff6ef4a378eba20b519cd8635a419279255bf71816d027f5903f4b2ed13281b` |
