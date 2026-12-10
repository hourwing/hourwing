# M1-G1 与 M1-G2 独立验收摘要（2026-11-30）

- **结论**：M1-G1（Tablet 引擎契约包）PASS，M1-G2（TLA+/TLC 有界模型检验）PASS。
- **受验提交**：`9f349a3ff15221e4621fb0d77c1c7afec6caf651`（2026-11-30 20:36:58 +08:00 推送到 `origin/main`）。
- **验收时间**：第 4 轮，`2026-11-30T20:35:15+08:00`。
- **门禁定义**：[集群架构决策第 15 节](../design-proposals/cluster-architecture-decisions.md#15-推进门禁2026-11-30-复审修订以门禁替代周次)。
- **限制**：验收会话编号和所用模型未记录。原始回执在被 git 忽略的 `.hourwing/` 下，只存在于本机。

## 1. M1-G1：Tablet 引擎契约包

受验对象是 `engine/crates/hourwing-tablet-contract` 与 [Tablet 引擎契约](../design-proposals/tablet-engine-contract.md)。

| 检查 | 结果 |
| --- | --- |
| 单元测试 | 37 通过，0 失败 |
| 全工作区 clippy 告警 | 0 |
| 生产代码 `unsafe` | 0 处 |
| 生产代码 `unwrap` / `expect` / `panic` | 0 处 |
| 生产代码读取墙上时钟或 `std` 时钟 | 0 处 |

## 2. M1-G2：TLA+/TLC 有界模型检验

受验对象是 [specs/tla](../../specs/tla/README.md)。检验范围和不能推出的结论见该页 [第 7 节](../../specs/tla/README.md#7-检验边界)。

| 检查 | 结果 |
| --- | --- |
| 规约与配置文件 | 13 个，指纹与第 2 轮一致；2026-12-01 复核仓库内现有文件，13 个仍全部一致 |
| 正向完整 BFS | 3 个配置全部通过，共生成 6,413,760 个状态，独立状态 551,386 个，最大深度 23 |
| 负向突变 | 6/6 被对应不变量捕获 |
| 动作覆盖 | 33/33 |
| 客户端重试命中 | 667,061 次 |
| 审计变量泄漏到协议动作 | 0 |
| 工具 | OpenJDK 25.0.2，`.cache/tla2tools.jar`，单 worker，总耗时 184.68 秒 |

| 配置 | 类型 | 生成状态 | 独立状态 | 深度 | 结果 |
| --- | --- | ---: | ---: | ---: | --- |
| `PacificACpLeaseRead` | 正向 | 1,899,747 | 168,460 | 22 | 通过 |
| `PacificADataPlaneIdem` | 正向 | 3,371,082 | 266,980 | 21 | 通过 |
| `PacificAMigrationRepair` | 正向 | 1,142,931 | 115,946 | 23 | 通过 |
| `Mut1_NoCheckQuorumSilence` | 突变 | 882 | 341 | 5 | 被 `Inv10_LeaseMutualExclusion` 捕获 |
| `Mut2_UncommittedVisibility` | 突变 | 7 | 5 | 2 | 被 `Inv8_CommittedOnlyVisibility` 捕获 |
| `Mut3_MissingRepairSeriesDef` | 突变 | 2,139 | 624 | 5 | 被 `Inv4_GlobalSeriesIdUniqueness` 捕获 |
| `Mut4_NoSourceGcBarrier` | 突变 | 25,670 | 5,543 | 7 | 被 `Inv7_MigrationSafetyAndScopeIsolation` 捕获 |
| `Mut5_NoReadPreReturnRecheck` | 突变 | 172,050 | 30,106 | 11 | 被 `Inv5_ReadCompletenessFailClosed` 捕获 |
| `Mut6_BrokenRetryLedgerSync` | 突变 | 10,337 | 2,688 | 7 | 被 `Inv6_CrossFailoverIdempotence` 捕获 |

## 3. 文档与工作区清洁度

核对 316 个 Markdown 相对链接和锚点，失效 0 个。`git diff --check` 返回 0，无空白或 CRLF 问题，无 TLC 临时残留。

## 4. 四轮验收闭环

| 轮次 | 关闭的缺陷 |
| --- | --- |
| 第 1 轮 → 第 2 轮 | DEF-1 至 DEF-7：前缀钳制的 `RetainedSource` 捐献与 TLA+ `DonorClamp`、防空洞 `Inv6` 与 `Mut6`、`BackfillingSecondary` 继承 `max_local_id`、`SeriesDef` 目录恢复与角色守卫、可移植的 `age_ms` 重试账本、全字段 SHA-256 切片摘要、双向时钟漂移租约界、谱系 `u64::MAX` 溢出 |
| 第 2 轮 → 第 3 轮 | R2-DEF-1、R2-DEF-2：`fence.rs` 非创世前缀水位，`CoverageManifest::ensure_slice_exportable` 拒绝导出未补齐的空洞 |
| 第 3 轮 → 第 4 轮 | R3-DEF-1、R3-DEF-2：`MemTabletState::sync_committed_coverage` 统一 5 条 `committed_seq` 推进路径，Learner 多切片快照安装推进覆盖范围并加未记账缺口守卫 |

## 5. 本机原始回执

目录：`.hourwing/m1-g1-g2-acceptance-20261130/`。

| 文件 | SHA-256 |
| --- | --- |
| `round4/acceptance-summary.json` | `09999a086cb36e03fffd16ea4c1e571e64fb49d81eb6ed5064e1139a18ae2f42` |
| `round4/cargo-test.log` | `e7e64543691c1a0bcd2cdbf230519fa97f71b7c84fb4895cf7889dcb753c2e76` |
| `round4/cargo-clippy.log` | `92bec25ad54c650450560360480d5f94d3d8ad203f81a2c724e0c641b330bbfb` |
| `round4/doc-and-cleanliness-check.json` | `98bba618d648c89b396e761ad85474f23067bd1839b1a6743986e8e19f9fb655` |
| `round4/tla-hashes.json` | `11c50ca04e4591c5c597c66272002a3a7249e1d9abcc8a5014e145c75c7aaf36` |
| `round2/tlc-receipt.json` | `f980b548af49dfc919d60c51a69325ddd1540b63b0810db59e835becd0f56acc` |

复跑：`tools/check.sh --tla`，或单独执行 `python3 -B specs/tla/run_tlc.py`。
