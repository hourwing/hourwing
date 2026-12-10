# Hourwing M1-G2 TLA+ 形式化规约与 TLC 模型检验套件

本目录包含Hourwing里程碑门禁 **M1-G2** 的 TLA+ 形式化协议规约、有界完整状态空间（BFS）穷举配置、反例突变（Anti-Vacuity Mutation）配置及离线自动化复跑工具，对应定稿设计与契约：

- [集群架构决策文档（D1–D12 及第 12 节核心不变量 1–10）](../../docs/design-proposals/cluster-architecture-decisions.md)
- [定稿架构复审（H1、H2、M1、M2、M3、M6）](../../docs/reviews/architecture-final-review-2026-11-30.md)
- [Tablet 存储引擎契约（M1-G1 §1–§10，含 §9.2 受切点钳制的分叉前缀捐献）](../../docs/design-proposals/tablet-engine-contract.md)

---

## 1. 文件清单与模块结构

| 文件 | 职责说明 |
| --- | --- |
| `PacificACommon.tla` | 纯函数辅助算子：有限映射操作、`(epoch, tablet_seq)` 字典序版本比较与 LWW 冲突裁决（M3）、`SeriesID` 一致性校验（M1/Inv4）、有界 FIFO `retry_ledger` 查表/顺序写入与淘汰（D6/M6）、已过期单调时钟截止点等价归并（Bisimulation 压缩）。 |
| `PacificATablet.tla` | 统一主状态机与第 12 节全部 10 条核心不变量（`Inv1`–`Inv10`），完整覆盖控制面租约与静默期、两阶段强一致读、PacificA 主备双盘提交、任期栅栏、前滚升主、受权威任期切点钳制的分叉旧主前缀捐献与整副本 Learner 重建（Contract §9.2）、补历史随样本下发 `SeriesDef`、`NodeDown` 与 `DiskLost` 二次故障区分、独立每 `scope_id` 块压缩及 5 步整 Tablet Learner 迁移。 |
| `PacificACpLeaseRead.cfg` | 正向穷举配置 1：聚焦控制面 Raft 换主、`cpLeaderLease` check-quorum、静默期 `SilenceWindow >= ElectionTimeout + TabletLeaseDuration`（H1）、两阶段强一致读返回前双检、任期栅栏、前滚升主、分叉旧主钳制前缀捐献与 Learner 重建（H2 / Contract §9.2）。 |
| `PacificADataPlaneIdem.cfg` | 正向穷举配置 2：聚焦多 `scope_id`（`s1`/`s2`）数据面流水线、乱序到达重排缓冲与 `(epoch, tablet_seq)` 冲突裁决（M3）、有界 `retry_ledger` 跨换主幂等拦截与容量淘汰后重发 LWW 生效（D6/M6）、单盘永久损毁换备补历史附带 `SeriesDef`（M1）及独立块压缩（D8）。 |
| `PacificAMigrationRepair.cfg` | 正向穷举配置 3：聚焦 5 步整 Tablet Learner 迁移（含计划内撤租回执 `RevokeLease` 与 `PendingGC` 源副本双副本覆盖核验屏障，D5/H1/Inv7）及补历史期间二次故障区分暂时宕机 `NodeDown` 与双盘永久损毁 `DiskLost`（M2）。 |
| `Mut1_NoCheckQuorumSilence.cfg` | 负向突变 1：设 `EnableCheckQuorumSilence = FALSE`（复现 H1 仅等待单个 `T_lease` 缺陷），验证触发 `Inv10_LeaseMutualExclusion`。 |
| `Mut2_UncommittedVisibility.cfg` | 负向突变 2：设 `EnableCommittedOnlyVisibility = FALSE`（复现 H2 暴露本地已落盘未提交尾部缺陷），验证触发 `Inv8_CommittedOnlyVisibility`。 |
| `Mut3_MissingRepairSeriesDef.cfg` | 负向突变 3：设 `EnableRepairSeriesDefs = FALSE`（复现 M1 补历史期对老序列漏发 `SeriesDef` 缺陷），验证触发 `Inv4_GlobalSeriesIdUniqueness`。 |
| `Mut4_NoSourceGcBarrier.cfg` | 负向突变 4：设 `EnableSourceGcBarrier = FALSE`（复现 D5.5 未完成双副本覆盖核验即物理回收源副本缺陷），验证触发 `Inv7_MigrationSafetyAndScopeIsolation`。 |
| `Mut5_NoReadPreReturnRecheck.cfg` | 负向突变 5：设 `EnableReadPreReturnRecheck = FALSE`（复现 D3/H1 强一致读停顿跨越租约到期仍返回 200 缺陷），验证触发 `Inv5_ReadCompletenessFailClosed`。 |
| `Mut6_BrokenRetryLedgerSync.cfg` | 负向突变 6：设 `EnableRetryLedger = FALSE`（复现 D6/M6 备副本与升主前滚漏同步 `retry_ledger` 缺陷），验证触发 `Inv6_CrossFailoverIdempotence`。 |
| `run_tlc.py` | 离线一键核验脚本：先执行静态源码审计零泄漏检查（`verify_zero_audit_leakage`）与 `LedgerLookup := 0` 算子级防空洞复检（`verify_ledger_lookup_antivacuity`），再以 `-workers 1` 顺序运行 4 组正向完整 BFS 与 6 组负向突变配置，校验零死锁、全部动作（含 `ClientRetryWriteHit > 0`）全覆盖及临时目录零残留，支持 `--json-out` 导出结构化回执。 |

---

## 2. 关键协议机制与防空洞形式化要点

1. **协议状态与幽灵审计变量（`auditVars`）严格单向隔离**：
   - `auditVars`（`primaryByEpoch`、`ackedBySeq`、`authLog`、`globalSeriesRegistry`、`everEvictedBatches`、`strongReadWatermark` 及各违例锁存布尔量）在所有协议动作中**仅被单向写入**，只允许在 `Inv1`–`Inv10` 断言中读取，**绝不出现在任何协议辅助算子、动作使能守卫、`IF` 条件分支或协议状态更新右侧**；`run_tlc.py` 在每次启动 TLC 前通过静态污点传播分析强制核验零泄漏。
2. **零跨机墙上时钟比较的单调租约（D3、H1）**：
   - 每个节点拥有互不相同的本地单调时钟启动偏移 `BootOffset(n)`，控制面故障切换动作 `TabletFailoverPromoteSecondary` **绝不读取被隔离旧主的私有内存 `leaseExpiry[oldP]`**，仅依据控制面 Leader 自身单调时钟满足 `clock[cpLeader] >= cpSilenceUntil /\ clock[cpLeader] >= cpIssuedLeaseBound` 推进任期。因此 `Inv10_LeaseMutualExclusion` 是由 `SilenceWindow >= ElectionTimeout + TabletLeaseDuration` 与 check-quorum 推导出的非平凡定理。
3. **受权威任期切点钳制的分叉前缀捐献与整副本 Learner 重建（D2.3、D5.5、H2、Contract §9.2）**：
   - 节点仅依据持久化条目的 `(epoch, seq)` 与控制面 Raft 下发的权威任期切点映射 `cpEpochCutSeq`（`EntryMatchesLineage` 与 `DonorClamp`）判定谱系关系，零依赖全局审计神谕 `authLog`。
   - 当重连旧主持有超出 `cpEpochCutSeq` 的未提交分叉尾部且活跃主备尚未完成双副本历史覆盖（`~ClusterDualCovered`）时，节点置为 `Divergent` 只读钳制捐献态（`ReadView = {}`，严禁原地截断 WAL 尾部，也严禁提前清盘），仅允许向目标副本导出满足 `hSeq <= clamp.seq /\ epoch <= clamp.epoch /\ PrevEpochCut(epoch) < hSeq <= cpEpochCutSeq[epoch]` 的分叉前已提交前缀；待双副本覆盖完备后再经 `RebuildDivergentAsLearner` 整副本清盘并从权威快照重建。
   - 非分叉失联旧副本重连时若 `~ClusterDualCovered`，同样保留为只读捐献态 `RetainedSource` 直至双副本覆盖完备；`Backfilling` 新备入组握手时同步继承主副本的 `maxSeriesId`（`max_local_id`），防止补历史未完即遭遇二次故障升主时发生 `SeriesID` 碰撞。
4. **纯有界 `retry_ledger` 驱动的跨换主幂等（D6、M6）**：
   - 客户端可对包含已 `204` 确认批次在内的任意 `b \in AllClientBatches` 随时发起重发；主副本写入守卫 `PrimaryPrepareWrite` **仅凭有界 `retryLedger[p]` 拦截已提交重发请求**（不扫描历史 L0/L1 数据块，也不读取任何外部回执表）。
   - 未超出 `LedgerCap` 窗口的重发在同主或升主后的新主上命中 `ClientRetryWriteHit` 直接幂等返回原回执；超出 `LedgerCap` 被 FIFO 淘汰后的迟到重发合法分配新 `seq` 并按 `(epoch, tablet_seq)` LWW 裁决；若关闭账本同步（`Mut6`），跨换主重发立即重复提交并被 `Inv6_CrossFailoverIdempotence` 精准捕获。
5. **补历史期附带 `SeriesDef`、二次故障与独立块压缩（D2.4、D8、M1、M2、M3）**：
   - `Backfilling` 备副本立即可与主副本双盘确认新写入，主副本对老序列随样本附带 `SeriesDef`；备副本对乱序帧缓冲于 `reorderBuf` 按序应用，同 `(scope, label, ts)` 冲突按 `(epoch, tablet_seq)` 裁决。
   - 补历史期间源副本暂时宕机（`NodeDown`）保留磁盘数据、缺口查询 fail-closed 返回 `CoverageGap`、恢复后继续补齐；仅当双盘永久损毁（`DiskLost`）才在 `cpDeclaredLostSeqs` 精确登记缺失逻辑区间。

---

## 3. 第 12 节 10 条核心不变量映射表

| 编号 | 架构决策第 12 节要求 | `PacificATablet.tla` 不变量算子 | 核心断言内容 |
| --- | --- | --- | --- |
| 1 | 单主互斥与过期任期栅栏拒绝 | `Inv1_SinglePrimaryPerEpoch` | 同一 `epoch` 至多一个主副本；`nodeEpoch[n] <= fencedEpoch[n]`；任何 `epoch < fencedEpoch` 的请求一律被存储栅栏拒绝（`~fenceViolated`）。 |
| 2 | 双盘持久与单点故障零丢失 | `Inv2_DualDiskDurabilityZeroLoss` | 每个 HTTP 204 批次在确认时刻已双盘落盘；`diskLossesUsed <= 1` 时始终至少保存在 1 个完好副本谱系兼容前缀中，补齐完成后恢复保存在当前 `(Primary, Secondary)` 双盘上。 |
| 3 | 前缀完整与前滚单调 | `Inv3_PrefixCompletenessAndRollForward` | 权威提交历史单调无冲突扩展（`~prefixViolated`），新主 `committedSeq` 包含全部已确认批次，幸存备升主完整前滚其本地连续持久前缀。 |
| 4 | 全局序列身份唯一与零孤儿样本 | `Inv4_GlobalSeriesIdUniqueness` | 任一 `SeriesID` 跨所有副本、任期与修复前后唯一映射同一 `(scope_id, label)`；所有完好副本上的任意样本条目均具备合法同 `scope` 的 `SeriesDef`。 |
| 5 | 读完整（Fail-Closed）与写后即读 | `Inv5_ReadCompletenessFailClosed` | 返回 200 的查询覆盖完整、水位 `>= AuditMaxAckedSeq`（Read-Your-Writes）、多副本按 `(epoch, seq)` LWW 裁决结果严格一致；存在未补齐缺口必返 `CoverageGap`。 |
| 6 | 跨换主幂等 | `Inv6_CrossFailoverIdempotence` | 未从有界 `retry_ledger` 窗口淘汰的同一 `sub_batch_id`，跨任意主备切换与客户端重发在权威提交前缀中至多生效 1 次。 |
| 7 | 迁移安全与 `scope_id` 隔离 | `Inv7_MigrationSafetyAndScopeIsolation` | 整 Tablet 迁移全过程源副本在双副本覆盖核验通过前绝不提前物理回收（`~prematureSourceDrop`）；块压缩、修复与快照严格保持 `scope_id` 隔离零串扰。 |
| 8 | 只见已提交与分叉隔离 | `Inv8_CommittedOnlyVisibility` | 任意副本 `ReadView(n)` 只暴露 `seq <= committedSeq[n]` 的数据；`Divergent`、`Learner` 与 `RetainedSource` 副本对外暴露空读视图。 |
| 9 | 强一致读单调 | `Inv9_ReadMonotonicity` | 强一致读绝不观察到随后被回滚/消失的数据，且集群强一致读返回水位单调不退（`~readMonoViolated`）。 |
| 10 | 单调时钟读租约互斥 | `Inv10_LeaseMutualExclusion` | 任一时刻跨全部节点与全部任期，至多一个节点满足 `HasValidReadLease(n)`（`clock[n] < leaseExpiry[n]`）。 |

---

## 4. 正向完整 BFS 状态空间穷举实测指标

运行环境：macOS aarch64，OpenJDK 25.0.2，`TLC 2026.11.28`，离线沙箱 `-XX:+UseParallelGC -Xmx2g -workers 1 -coverage 1`（全部开启 `Inv1`–`Inv10`、静态审计零泄漏校验及死锁检测，队列完整归零 `states_left_on_queue = 0`）：

| 正向配置 | 生成状态数（Generated） | 独立状态数（Distinct） | 状态图深度（Depth） | 幂等重发命中（`ClientRetryWriteHit`） | 单核耗时（`-workers 1`） | 检验结果 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `PacificACpLeaseRead.cfg` | 1,899,747 | 168,460 | 22 | 307,602 | 51.65s | **PASS（0 错误，0 死锁）** |
| `PacificADataPlaneIdem.cfg` | 3,371,082 | 266,980 | 21 | 229,635 | 97.89s | **PASS（0 错误，0 死锁）** |
| `PacificAMigrationRepair.cfg` | 1,142,931 | 115,946 | 23 | 129,824 | 28.67s | **PASS（0 错误，0 死锁）** |
| **合计** | **6,413,760** | **551,386** | **max 23** | **667,061** | **178.21s** | **33/33 动作全非零触发** |

---

## 5. 负向反例突变（Mutation Check）捕获结果

关闭任一关键协议防线后，TLC 在数秒内精准构造出违背对应核心不变量的最短反例轨迹（6/6 防空洞证明）：

| 负向配置 | 关闭的协议防线常量 | 捕获的违例不变量 | 反例轨迹长度 | 探索独立状态数 | 捕获耗时 | 反例根因摘要 |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `Mut1_NoCheckQuorumSilence.cfg` | `EnableCheckQuorumSilence = FALSE` | `Inv10_LeaseMutualExclusion` | 5 步 | 341 | 0.46s | 控制面换主后被隔离旧 CP Leader 在残余 `ElectionTimeout` 内继续为旧主续租，新 CP Leader 仅静默 `T_lease` 即升新主，导致新旧主同时持有有效读租约。 |
| `Mut2_UncommittedVisibility.cfg` | `EnableCommittedOnlyVisibility = FALSE` | `Inv8_CommittedOnlyVisibility` | 2 步 | 5 | 0.33s | 主副本本地落盘但尚未获备副本确认即向 `ReadView` 暴露 `seq > committedSeq` 的未提交批次。 |
| `Mut3_MissingRepairSeriesDef.cfg` | `EnableRepairSeriesDefs = FALSE` | `Inv4_GlobalSeriesIdUniqueness` | 5 步 | 624 | 0.59s | 备副本失败换上 `Backfilling` 新备后，主副本写入旧任期已存在的 `sid=1` 时漏带 `SeriesDef`，导致新备落盘缺失序列定义的孤儿样本。 |
| `Mut4_NoSourceGcBarrier.cfg` | `EnableSourceGcBarrier = FALSE` | `Inv7_MigrationSafetyAndScopeIsolation` | 7 步 | 5,543 | 1.09s | 伴随备副本仍处于 `Backfilling`（历史切片未补齐）时完成主副本迁移切换并在双副本覆盖核验前提前回收 `PendingGC` 源副本。 |
| `Mut5_NoReadPreReturnRecheck.cfg` | `EnableReadPreReturnRecheck = FALSE` | `Inv5_ReadCompletenessFailClosed` | 11 步 | 30,106 | 4.47s | 旧主在租约有效时进入 `BeginStrongRead` 后发生执行停顿跨越租约过期，期间新主上任并完成新批次 `204` 提交，旧主唤醒后未复检租约即返回陈旧 `200` 破坏写后即读。 |
| `Mut6_BrokenRetryLedgerSync.cfg` | `EnableRetryLedger = FALSE` | `Inv6_CrossFailoverIdempotence` | 7 步 | 2,688 | 0.83s | Epoch 1 提交 `"b0"` 后主副本故障、`n2` 升为 Epoch 2 新主但未同步携带 `retry_ledger`；客户端向新主重发未淘汰的 `"b0"` 被重复分配 `seq=2` 并提交生效。 |

---

## 6. 一键复跑命令

在仓库根目录执行（全程离线运行，自动将 TLC `-metadir` 隔离至 `/tmp/tlc-meta-*` 并在退出时自动清理）：

```bash
python3 -B specs/tla/run_tlc.py
```

如需同时输出机器可读的 JSON 验证回执（建议写往 `/tmp` 等工作树外路径）：

```bash
python3 -B specs/tla/run_tlc.py --json-out /tmp/m1-g2-tlc-receipt.json
```

可通过环境变量覆盖工具路径：
- `JAVA_BIN`：指定 `java` 可执行文件路径；
- `TLA2TOOLS_JAR`：指定 `tla2tools.jar` 路径（默认 `<repo>/.cache/tla2tools.jar`）。

---

## 7. 检验边界

TLC 只穷举下表常量内的全部状态。这是有界模型检验，不是对任意节点数、任意序号或任意故障次数的一般性证明。三个正向配置都使用 3 个节点 `n1`–`n3`，并打开全部 6 个安全开关。

| 配置 | Scopes | ClientBatches | MaxSeq | MaxEpoch | MaxTicks | MaxCpFailovers | MaxNodeFails | MaxDiskLosses | MaxMigrations | LedgerCap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `PacificACpLeaseRead` | 1 | 1 | 2 | 3 | 3 | 1 | 1 | 0 | 0 | 2 |
| `PacificADataPlaneIdem` | 2 | 2 | 3 | 2 | 1 | 0 | 1 | 1 | 0 | 1 |
| `PacificAMigrationRepair` | 2 | 1 | 2 | 3 | 1 | 0 | 1 | 2 | 1 | 2 |

三个配置的 `ElectionTimeout = 2`、`TabletLeaseDuration = 1`、`SilenceWindow = 3`。

由此不能推出的结论：

- 超过 3 个节点、更长的写入序列或更多次连续故障时协议仍然安全。
- Rust 实现与规约一致。第 3 节只把不变量对应到 TLA+ 算子；Inv1–Inv10 与 Rust 测试或确定性仿真的对应关系在 M1-G4 补齐。
- 性能、活性或恢复时限。本套件只检验安全不变量。

2026-11-30 的验收摘要见 [M1-G1 与 M1-G2 独立验收摘要](../../docs/evidence/2026-11-30-m1-g1-g2-acceptance.md)。

## 8. P0-A 旧源重新入组专项（2026-12-02）

从仓库根目录运行 `python3 -B specs/tla/check_retained_witness.py`。脚本使用本地 jar、单 worker 和 384 MiB 堆。每次运行会打印系统临时目录，其中每例各有实际配置和原始 TLC 回执。第 4 节的状态数对应加入本节动作之前的模型。

种子 10 的关键顺序是旧备宕机、换备、旧备重启保留已确认批次、新备仍缺该批次时当前主再次宕机。三个旧正向配置的 `MaxNodeFails = 1` 都挡住第二次短暂宕机。永久丢盘走另一条动作。在基线的固定调度中，迁移配置可走完旧备重启、当前主永久丢盘、升主后捐献以及通过 `ReconcileStaleReplica` 重新入组的路径。基线升主动作只选空闲节点作新备。单独运行 `--legacy-only` 可验证即使扩大故障边界、先复制到幸存盘，原升主动作也无法在切换时直接选回保留源。

以下是原先“升主后清空返回盘，再后台补齐”的历史回执。表中的状态数和结论只对应当时的模型。

| 检查 | 结果 |
| --- | --- |
| 旧主、旧备分别重启，第二次故障分别取短暂宕机和永久丢盘 | 四种组合均到达两种结局：先升主再捐献并接回旧源，或先捐献、升主时直接复用旧源、随后补齐双盘。关闭可达性探针后，固定调度的四张状态图分别穷尽 57、57、97、97 个状态。 |
| 关闭复用前的覆盖检查 | 四种组合均触发 `WitnessOnlineAck`。短暂宕机案例中，离线盘仍有已确认条目，两个在线节点均缺该条目。 |
| 中间缺口 | 完整 `Next` 中可达：旧源在线，新备已有已确认序号 2、仍缺序号 1，当前主已下线。 |
| 完整 `Next` 安全检查 | 3 节点、1 个 scope、序号最多 2、任期最多 3、2 次时钟推进、最多 2 次宕机和 1 次丢盘，关闭迁移及控制面换届。初始批次与额外批次使用不同标签。穷尽 171,793 个不同状态，队列归零，十条核心不变量及 `CopyPrecedesReassignment` 均通过。该动作性质逐条比对确认账本与重新入组前另一块在线盘上的实际条目。 |

加入多代身份修正前的回执共 74 例：31 个可达性见证在目标状态停止，4 个突变在预期违例处停止，39 个配置穷尽。固定调度仅放开指定的故障、恢复、捐献和时钟交错。完整 `Next` 使用相同的有界常量并放开全部协议动作。以上检查均使用抽象的持久条目。

### D2 切换当步的双盘前缀

当前模型中，CP 的持久里程碑及已关闭任期的切点给出已知下界。参加升主的幸存盘检查自己的 durable cut 及该范围逐条覆盖、谱系和序列定义。在线返回盘以自身的旧条目及 CP 关闭切点证明可捐范围。复用资格不依赖故障主盘的私有水位或确认账本。若返回的保留源有可捐条目，在一次升主动作内从已补齐的幸存盘安装截至升主切点的快照（含定义），新主备同时可提供原有授权前缀。普通空盘维持 Backfilling 入组语义。

固定调度在第二次故障时保留“返回盘在线有序号 1、幸存备缺序号 1”的种子 10 前置。步骤 10 是新主候选盘已经补齐；步骤 11 是切换刚完成，两块盘均须持有账本记录的真实条目、批次、谱系及定义。步骤 11 是终态，没有后台修复动作。跳过补齐的突变要求在步骤 13 命中 `WitnessOnlineAck`；单独丢弃已补齐快照的突变要求在步骤 11 命中 `WitnessDualPrefixAtSwitch`。完整 Next 另外检查 `RetainedGrantSurvivesSwitch`，逐一对照返回盘切换前的授权条目与切换后两盘的条目和定义。

新版默认专项共 85 例。每例在临时目录生成 `receipt.json`，记录实际运行规格、边界配置文件、原始日志、终态步骤、队列余量、触发的不变量及结果类型。快照双盘义务仅针对有非空授权范围的保留源重新入组；模型以一步表示快照安装和角色替换，未展开安装内部的写盘崩溃点。最终专项退出码为 0。41 例穷尽、33 例到达目标、11 例捕获预期突变；四种组合的正向和丢快照反例均已逐盘核对步骤 11 的终态。

### M2 多代身份的压缩与逻辑读取

上一版同标签完整 `Next` 在第 11 个轨迹状态触发 `Inv5_ReadCompletenessFailClosed`。物理目录保留了旧 ID 和新 ID，二者都指向同一组标签。旧检查 `SeriesDefsInjective` 把这个合法状态判成了冲突。Rust 会拒绝将一个 ID 重绑到另一组 scope 或标签，会保留同标签的多代 ID，并让后续写复用最大的 ID。参见[契约 §3](../../docs/design-proposals/tablet-engine-contract.md)和[序列目录实现与回归](../../engine/crates/hourwing-tablet-contract/src/series.rs)。

修订后的模型用原始客户端批次核对每条持久样本的 ID 定义。物理压缩按 ID 和时间戳保留最新版本，逻辑读取再按 scope、标签和时间戳比较不同代的版本。预期读结果独立从批次的标签、时间戳、值及权威版本计算。每个序号只有一个样本，模型中的 ordinal 固定为零。压缩在模型中计算结果投影，保留逻辑历史供修复和对账。

默认专项包含下列 7 例。仅运行这些用例的命令为 `python3 -B specs/tla/check_retained_witness.py --same-label`。

| 检查 | 验收条件 |
| --- | --- |
| 同标签、同时间戳或不同时间戳 | 两组完整 `Next` 分别穷尽，十条不变量及旧源重新入组前的持久复制性质全部通过。 |
| 每种时间戳组合的非空见证 | 两个批次均已确认，两个物理 ID 在同一在线副本可见，后续分配查询选中较大的 ID，且实际执行一次该 scope 的压缩。 |
| 重绑 ID 到另一组标签 | 修改分配逻辑，要求原有 Inv4 抓到实际目录冲突。 |
| 压缩丢弃旧 ID 的独有时间戳 | 修改压缩投影，要求 Inv5 抓到缺少的旧点。 |
| 同一时间戳误选旧代的值 | 修改逻辑读取裁决，要求 Inv5 抓到错误的值。 |

官方 `run_tlc.py` 将 `PacificAMultiGeneration.cfg` 作为第四个完整正向配置，要求其 TLC coverage 中的 `TabletFailoverReuseRetained`、`BackfillHistoricalSlice`、`CompactLocalBlocks` 均有实际触发。旧的 33 动作统计属于历史版本。最终同标签的同时间戳、不同时间戳两组完整 Next 各穷尽 165,514 个状态，两条压缩见证可达，三个多代负控均触发指定断言。官方套件退出码为 0，4 个正向配置的不同状态数合计 716,900，6 个突变全部命中，34 个受检动作均非零；第四个配置中上述三个动作分别实际触发 354、47,754、320,382 次。

Rust 读取还需产品侧验证。Remote Read 会遍历可见 ID，按 scope、标签、时间戳用完整 OriginSeq 归并。普通 PromQL 在不跨路由切换且无需额外读取历史源时按物理 ID 分别构建序列，流式聚合游标也逐 ID 发出样本。此时若同一窗口包含两代，可能重复计数或拆开同一逻辑时间序列。参见[查询运行时](../../engine/crates/hourwing-cluster/src/runtime.rs)。
