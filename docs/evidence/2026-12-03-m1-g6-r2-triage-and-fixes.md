# M1-G6-2 第二轮独立评审逐条复验与修复记录（2026-12-03）

受验基线：`main@990a9a3`（含 `ce86a16`、`f52063d`、`990a9a3`）。评审来源：本地评审提交 `97b7d1c`（分支 `review/g6-2-2026-12-02-r2`，原审对象为旧提交 `b22440b`）。历经六轮实现者修复与独立对抗复验，第六轮独立验收子会话 `e5c50c2f-4fee-4178-a421-815fa30f8044` 已在 `git archive c6bf93e` 干净导出树上判定 **PASS（0 P0 / 0 P1）**。

## 逐条复验结论（在 `990a9a3` 独立工作树实跑）

在基于 `990a9a3` 的独立分离工作树中挂载 `97b7d1c` 的全部 9 项用例（8 条反例 + 1 条健康对照），运行：

```sh
cargo test --locked -j 1 -p hourwing-cluster --test g6_review_regressions --no-fail-fast -- --nocapture --test-threads=1
```

基线实跑为 14 通过、7 失败（原始日志 `.hourwing-scratch/r2-repro-990a9a3.log`，SHA-256 `60cc0282860fb00c67819a89eb3cd2781fa9548f1020445c55ef92cdfaf4dd73`）。逐项归类如下：

| 评审条目 | 用例 / 范围 | 在 `990a9a3` 的复验状态 | 处置与依据 |
| --- | --- | --- | --- |
| 健康对照 · 历史补读去重 | `r2::donor_and_primary_merge_the_shared_tail_once` | 主线保持通过 | 固定入 `g6_review_regressions`，修复后持续通过 |
| P0-1 · HTTP 单盘重试确认 | `r2::http_retry_requires_durability_on_the_replacement_secondary` | **主线已修且有回执** | 已由 `b783d08` 要求主盘 `committed_seq` 覆盖重试回执；`990a9a3` 上直接通过，本轮固定入套件防回归 |
| P0-2 · HTTP 强读漏数 | `r2::http_strong_read_after_primary_disk_replacement` | **仍可复现 → 已修** | 移除 `pin_scope_read_views` 中 `planned.watermark.committed_seq.min(cov.committed_seq)` 钳位，并要求本地覆盖同时不低于备盘已提交水位，缺失时失败关闭返回 503 |
| P0-3a · 单成员报告删源 | `r2::single_member_report_cannot_reclaim_an_unfilled_migration_source` | **仍可复现 → 已修** | `RecordCoverageMilestone` 拒绝匿名上报（`replica_node: None`）；`CutoverAwaitingDualCoverage` 显式追踪主备双成员在 `cutover_epoch` 覆过 `cutover_seq` 的独立回执，`CompleteMigrationReclaim` 校验双成员均已确认 |
| P0-3b · 迁移切点倒退 | `r2::cutover_cannot_decrease_the_registered_snapshot_cut` | **仍可复现 → 已修** | `CutoverMigration` 强制要求当前处于 `LearnerCatchingUp { snapshot_cut_seq }` 且 `cutover_seq >= max(snapshot_cut_seq, committed_seq)` |
| P0-4 · 旧主任期心跳后确认新写 | `r2::old_primary_heartbeat_after_failover_cannot_reenable_cached_writes` | **仍可复现 → 已修** | `HeartbeatLeaseGrant` 新增按 `(scope_group, tablet_id, epoch)` 精确授权列表 `granted_tablets`；`sim_harness` 与 `runtime` 心跳续租严格按该列表授权，未授权的旧任期租约立即清零 |
| P1-1 · 正常写入依赖读租约 | `r2::current_healthy_pair_writes_after_read_lease_expiry` | **仍可复现 → 已修** | `execute_coalesced_node_write` 在读租约过期时以零 Raft 写入检查 `verify_active_primary_for_write`（不延长 D3 读租约）：主备未换且控制面仍有多数派时放行写入，已换任期/撤租/失联时仍以 `LeaseRevoked` 拒写 |
| P1-2 · 备盘恢复后同批重试无法完成 | `r2::unchanged_pair_can_finish_a_pending_retry_after_secondary_reboot` | **仍可复现 → 已修** | `execute_coalesced_node_write` 在重试命中未提交主盘账本且同任期备盘已恢复在线时，按序从 `frame_journal` 续传待提交批次并推进双盘 `committed_seq` 后返回原回执；备盘仍离线时保持拒写 |
| P1-3 · 首次初始化可提交不可用目录 | `r2::bad_first_bootstrap_cannot_publish_an_unroutable_catalog` | **仍可复现 → 已修** | `BootstrapCluster` 在发布 `trial` 前调用 `build_routing_snapshot` 校验完整可路由拓扑，失败则拒绝且不污染空目录，允许随后以正确拓扑完成初始化 |
| 长调度模拟盘 ENOSPC | `873541–873640 × 200` | **主线已修且有回执** | 已由 `0ae4718`、`d3fc80b`、`0f23097` 及 CI [46935575427](m1-history-2026-12-03/ci-0f23097/comparison.json) 验证通过 |
| 操作计数拆解与回收前置条件 | `selected / effective / noop / rejected` | **主线已修且有回执** | 已由 `d3fc80b` 与 `ce86a16`（N13 单步断言）落地 |
| 评审指出但尚未全量覆盖项 | Inv7 物理删源独立盘面审计、多盘故障期间 HTTP 强读跨请求单调对比、新主线完整独立复验 | **尚未覆盖 / 待独立复验** | 保留在后续独立复验与强化清单中，不宣称已覆盖 |

## 修复后本地验证

- 定向套件：`cargo test --locked -j 1 -p hourwing-cluster --test g6_review_regressions --test p0b_probes --test openraft_cp_and_migration -- --nocapture --test-threads=1`
  - `g6_review_regressions`：21/21 通过（含全部 9 项 R2 用例与 12 项 R1 用例）
  - `openraft_cp_and_migration`：10/10 通过
  - `p0b_probes`：11/11 通过
- 全仓检查：`CARGO_BUILD_JOBS=1 bash tools/check.sh` 退出 0（rustfmt、clippy `-D warnings` 与 68 个测试目标合计 719 通过、0 失败、6 忽略）。
- 私有主线 `8ab87c3` CI [47023837853](https://github.com/hourwing/hourwing/actions/runs/47023837853) 四项全绿。

## 独立复验与对抗穿透修复（第一轮独立复验 @ `8ab87c3`）

独立验收子会话 `2bb51312-0dd3-4867-9c17-f94f0eb0859c` 从 `git archive 8ab87c3` 干净导出树复跑 release 套件，原 7 项 R2 修复与 52/52 既有套件全部通过（`g6_review_regressions` 21/21、`openraft_cp_and_migration` 10/10、`p0b_probes` 11/11、`http_write_lease_tests` 10/10），但对抗探针新复现 1 个 P0、2 个 P1 及 2 个 P2，判定 **FAIL**（原始回执与 `SHA256SUMS` 保存在 `.hourwing-scratch/r2-independent-verify-8ab87c3/`，探针日志 SHA-256 `1d055c72b90b3e26a3f32d5d401fc79b37efe9b49044602ff19d50576b81b9a4`）：

| 新发现问题 | 根因与修复 | 固定回归用例 |
| --- | --- | --- |
| **新 P0 · 主盘更换后乱序重试静默写坏 LWW** | `store_pool.rs::stage_secondary_frame` 在去重账本命中时未校验 `receipt.epoch == frame.epoch && receipt.tablet_seq == frame.tablet_seq`，且 `runtime.rs::open_internal` 把空替换盘自动登记为全覆盖 `Primary`。已修复：备盘去重命中严格校验 `(epoch, tablet_seq)`；`open_internal` 在控制面或存活对端已有提交历史时将缺失盘登记为非服务 `Learner`，并在 Stage 2 复制校验备盘角色。 | `r2::primary_disk_replacement_out_of_order_retry_cannot_corrupt_lww` |
| **新 P1 · 迁移期 `RetireRetainedDonor` 绕过双成员校验** | `CpRequest::RetireRetainedDonor` 未拒绝 `is_migration_source` 捐献源及未完成双成员核验的活跃迁移。已补齐双守卫。 | `r2::retire_retained_donor_cannot_bypass_active_migration_dual_verification` |
| **新 P1 · 仅换备盘期间旧主凭未过期租约确认旧任期写** | `sim_harness.rs::execute_coalesced_node_write` 仅在本地租约过期时核对控制面。已改为：控制面有多数派 Leader 时始终以零 Raft 写入校验 `check_active_primary_for_write`，仅控制面失联无多数派时回退本地 D3 租约。 | `r2::secondary_only_reconfig_blocks_stale_epoch_writes_even_with_live_primary_lease` |
| **新 P2 · 读视图水位截断与切点易失水位下界** | `pin_scope_read_views` / `pin_donor_views` 改用 `effective_watermark = (epoch, required_seq)` 打开读视图；`cutover_migration` 增加对 Leader 易失 `vol.watermarks` 的下界校验。 | 全仓与回归验证通过 |

上述修复后，`tools/check.sh` 再次通过（68 目标合计 722 通过、0 失败、6 忽略，含 `g6_review_regressions` 24/24）。私有主线 `6f4954d` CI [47027603721](https://github.com/hourwing/hourwing/actions/runs/47027603721) 四项全绿。

## 第二轮独立复验与修复（@ `6f4954d`）

独立验收子会话 `7bbde6db-6d9d-4e08-9c8a-1b01f2bd0221` 从 `git archive 6f4954d` 干净导出树复跑 release 套件，79/79 正式套件与 14/16 对抗探针通过（含上轮全部 1 P0 + 2 P1 + 2 P2 修复），但新复现 2 项绕过与 1 项 P2 卫生项，判定 **FAIL**（原始回执与 `SHA256SUMS` 存于 `.hourwing-scratch/r2-independent-verify-6f4954d/`，探针日志 SHA-256 `bc566a63981485f8132fb8d980860e1413ab4ed96b1287757a5df8ccc6d69369`）：

| 新发现问题 | 根因与修复 | 固定回归用例 |
| --- | --- | --- |
| **新 P0/P1 · 主盘非空旧快照回滚 + 未提交前缀跳号导致 LWW 分裂** | `runtime.rs::open_internal` 仅对全新空盘降级为 `Learner`，未降级落后于集群/对端水位的非空盘；`ingest_remote_write` 未阻断在 `durable_seq > committed_seq` 时推进下一序号。已修复：对落后非空盘按原 `committed_seq` 钳位降级为 `RetainedSource`，且 `ingest_remote_write` 在 `durable_seq > committed_seq` 时失败关闭返回 503。 | `r2::stale_nonblank_primary_disk_rollback_cannot_split_brain_lww` |
| **新 P1 · `register_migration` 零切点跨 Raft 换主绕过 `cutover_migration`** | `register_migration` 与 `CpRequest::RegisterMigration` 未校验 `snapshot_cut_seq` 下界。已补齐：Leader 入口校验 `snapshot_cut_seq >= max(t.committed_seq, p_wm, s_wm)`，状态机校验 `snapshot_cut_seq >= t.committed_seq`。 | `r2::register_migration_forged_zero_cut_cannot_bypass_cutover_across_raft_election` |
| **新 P2 · 故障切换中断迁移后 `is_migration_source` 滞留** | `CpRequest::FailoverTablet` 清空 `active_migration` 时同步清除 `retained_donors` 上的 `is_migration_source` 标志，避免旧捐献源永久无法回收。 | 全仓通过 |

上述修复后，`tools/check.sh` 退出 0（68 目标合计 724 通过、0 失败、6 忽略，含 `g6_review_regressions` 26/26）。私有主线 `95fae6b` CI [47050488708](https://github.com/hourwing/hourwing/actions/runs/47050488708) 四项全绿。

## 第三轮独立复验与修复（@ `95fae6b`）

独立验收子会话 `8ac0d59c-f546-480d-8529-fcecf2422919` 从 `git archive 95fae6b` 干净导出树复跑，确认 **0 个 P0**、79/79 正式 release 套件（含 v1 32 种子逐字节对账与 v2 未见切片 `9182736..9182768` 0/0）与 19/22 对抗探针通过，另新复现 2 个控制面 `Inv7` P1 绕过与 1 个重启可用性 P2，判定 **FAIL**（原始回执与 `SHA256SUMS` 存于 `.hourwing-scratch/r2-independent-verify-95fae6b/`，探针日志 SHA-256 `dff47005a5c4872b4dea2618324975a551cb4395a68ffd08c93299703506c8f4`）：

| 新发现问题 | 根因与修复 | 固定回归用例 |
| --- | --- | --- |
| **新 P1-1 · 双成员迁移验证未追踪已验序号且备盘漏下界 `t.committed_seq`** | `CutoverAwaitingDualCoverage` 改用 `primary_verified_seq` / `secondary_verified_seq`；`RecordCoverageMilestone`、`CompleteMigrationReclaim` 与 `RetireRetainedDonor` 均对称校验双成员均覆过 `cutover_seq.max(t.committed_seq)`。 | `r2::migration_reclaim_requires_both_members_to_verify_through_persisted_committed_seq` |
| **新 P1-2 · `failover_tablet_unplanned` 未以 Leader 易失水位约束 `backfill_cut_seq`** | `OpenRaftVoterHandle::failover_tablet_unplanned` 在 `new_secondary.is_some()` 时校验 `backfill_cut_seq >= max(t.committed_seq, p_wm, s_wm)`，阻断新空备盘被直接标为已追平。 | `r2::failover_cannot_enroll_blank_secondary_below_volatile_watermark` |
| **新 P2 · `open_internal` 将未提交 `durable_seq` 纳入水位基准** | `known_committed_by_tablet` 仅取各盘 `fence.committed_seq`，避免主盘未提交尾部在重启时同时降级主备。 | 全仓通过 |

上述修复后，`tools/check.sh` 退出 0（68 目标合计 726 通过、0 失败、6 忽略，含 `g6_review_regressions` 28/28）。私有主线 `e5807cc` CI [47053175270](https://github.com/hourwing/hourwing/actions/runs/47053175270) 四项全绿。

## 第四轮独立复验与修复（@ `e5807cc`）

独立验收子会话 `7397c2a6-2c2b-4101-b03e-7e5824896900` 从 `git archive e5807cc` 干净导出树复跑，确认 **0 个 P0**、81/81 正式 release 套件（含 v1 32 种子逐字节对账与 v2 未见切片 `7712345..7712377` 0/0）与前 23 项对抗探针全部通过，另在 `FailoverTablet -> RetireRetainedDonor` 路径新复现 2 项镜像 P1 绕过，判定 **FAIL**（原始回执与 `SHA256SUMS` 存于 `.hourwing-scratch/r2-independent-verify-e5807cc/`，探针日志 SHA-256 `99f068496888471c53b1c02c2fd1760417ca2755fa417eb22e503c9c93dd5878`）：

| 新发现问题 | 根因与修复 | 固定回归用例 |
| --- | --- | --- |
| **新 P1-1 · 故障切换捐献源回收缺少双成员已验序号追踪** | `CpTabletRecord` 仅记布尔追平位而未记 `primary_verified_seq` / `secondary_verified_seq`，导致备盘先报低序号 `1` 后主盘拉高 `t.committed_seq=2` 时可直接 `RetireRetainedDonor`。已补齐双成员已验序号字段；`RetireRetainedDonor` 强制要求双成员均不低于 `t.committed_seq.max(donor.max_donatable_seq)`（备盘上报仅在主盘已追平且已有已验序号时按 PacificA 语义同步主盘已验水位）。 | `r2::failover_donor_retirement_requires_secondary_verified_through_persisted_committed_seq` |
| **新 P1-2 · `FailoverTablet` 未校验 `retain_old_donor` 切点且在 `backfill_cut_seq == 0` 时将空备盘标为已追平** | `CpRequest::FailoverTablet` 未校对 `retain_old_donor` 的节点归属及 `max_donatable_seq` 与 `t.committed_seq` / `backfill_cut_seq` 的关系，且在 `backfill_cut_seq == 0` 时直接标记 `secondary_caught_up = true`。已补齐校验：拒绝非法节点或 `max_donatable_seq > max(t.committed_seq, backfill_cut_seq)`、有新备盘时要求 `backfill_cut_seq >= max_donatable_seq`，并在 `backfill_cut_seq > 0 || retain_old_donor.is_some()` 时清零备盘追平与已验序号。 | `r2::failover_validates_retained_donor_cut_and_forbids_unverified_zero_cut_retire` |

上述修复后，`tools/check.sh` 退出 0（68 目标合计 728 通过、0 失败、6 忽略，含 `g6_review_regressions` 30/30）。私有主线 `c471f0a` CI [47056768655](https://github.com/hourwing/hourwing/actions/runs/47056768655) 四项全绿。

## 第五轮独立复验与无伪造控制面重构（@ `c471f0a`）

独立验收子会话 `b234d8cb-9259-4b72-87d0-39829e212d74` 从 `git archive c471f0a` 干净导出树复跑，确认 **0 个 P0**、61/61 正式 release 套件（含 v1 32 种子逐字节对账与 v2 未见切片 `6184921..6184953` 0/0）与上轮 Probe 24–26 全部通过，但深入审计 `916682e` 后复现 4 项 `verified_seq` 与布尔追平位分裂及向上伪造（`Probes 27–31`），判定 **FAIL**（原始回执与 `SHA256SUMS` 存于 `.hourwing-scratch/r2-independent-verify-c471f0a/`，探针日志 SHA-256 `3657e8e02f7ba0fd85ae4775dff8a9be0a5f78999176b05575e59ea00847d15f`）：

| 新发现问题 | 根因与修复 | 固定回归用例 |
| --- | --- | --- |
| **新 P1-1 · 第二次零切点 `FailoverTablet` 重置 `secondary_verified_seq`** | `FailoverTablet` 仅检查当次请求的 `retain_old_donor.is_some()` 而非全量 `!t.retained_donors.is_empty()`。已改为仅在 `backfill_cut_seq == 0 && new_committed == 0 && t.retained_donors.is_empty()` 时置 `secondary_caught_up = true, secondary_verified_seq = Some(0)`，否则一律置 `false / None`。 | `r2::second_zero_cut_failover_cannot_reset_secondary_verified_seq_with_retained_donor` |
| **新 P1-2 · 提升落后/空白备盘时 `FailoverTablet` 向上伪造 `primary_verified_seq`** | `validate_failover_members` 与 `FailoverTablet` 曾仅查布尔位并向上改写 `primary_verified_seq`。已统一使用 `primary_is_verified_through_committed()` / `secondary_is_verified_through_committed()`，且 `FailoverTablet` **永不向上伪造** `verified_seq`；未通过 `t.committed_seq` 核验的被提升成员一律置 `primary_caught_up = false, primary_verified_seq = None`。 | `r2::failover_promoting_lagging_or_blank_secondary_cannot_fabricate_primary_verified_seq` |
| **新 P1-3 · 备盘里程碑越权拉高被提升主盘的 `primary_verified_seq`** | 移除 `RecordCoverageMilestone` 中备盘上报顺带改写 `t.primary_verified_seq` 的逻辑；每个成员只能推进自身 `*_verified_seq`，并由 `sim_harness` 在 `crash_and_failover` / `reconcile_secondary` 对在线主盘真实盘面执行 `record_full_disk_coverage` 核验。 | `r2::secondary_milestone_cannot_fabricate_primary_verified_seq_for_promoted_primary` |
| **新 P1-4 · `RegisterMigration` 漏检 `*_verified_seq` 且 `CutoverMigration` 向上伪造伴随成员已验序号** | `RegisterMigration` 改为强校验双成员均满足 `*_is_verified_through_committed()`；`CutoverMigration` 仅原样保留伴随成员已有 `*_verified_seq`，永不向上伪造为 `cutover_seq`。 | `r2::register_migration_rejects_unverified_secondary_and_cutover_cannot_fabricate_verified_seq` |

上述修复后，`tools/check.sh` 退出 0（68 目标合计 732 通过、0 失败、6 忽略，含 `g6_review_regressions` 34/34），v1 32 种子逐字节对账 11/11 匹配（`83d5b21787ef5efb70c4b6b84a9ed64b0aa2b3d3f64f0bf78c128c4f1b33f71f`）。私有主线 `c6bf93e`（代码提交 `cdd0ddd`）CI [47060645119](https://github.com/hourwing/hourwing/actions/runs/47060645119) 四项全绿（含 Linux `g6-seeds` 千种子 v2、32 种子 v1 及 200 步长调度复验）。

## 第六轮独立复验（@ `c6bf93e`）— **PASS**

独立验收子会话 `e5c50c2f-4fee-4178-a421-815fa30f8044` 从 `git archive c6bf93e` 干净导出树在 `--locked --release -j 1` 下执行全量复验与深度源码审计，结论为 **PASS（0 个 P0、0 个 P1）**：

- 正式 release 套件全过：
  - `g6_review_regressions`：34/34 通过（日志 SHA-256 `b1d1c8dd8c726a8545f2850a180af87e11d9aebc640fa4a0449889766ef91bd8`）
  - `openraft_cp_and_migration`：10/10 通过（SHA-256 `e93136d781bd43ff46a64d2bfa0430a4d46f1e4de88768d12b70d815c87c14d9`）
  - `p0b_probes`：11/11 通过（SHA-256 `5695f6fb155e3a3ae5c124e0b2cbdd942848e0aadc19e6bc9a858c1fd6349aa6`）
  - `http_write_lease_tests`：10/10 通过（SHA-256 `88dc42d09e8a43933c2abeef6b8b15880e7ff682e6bece67ace158cea0e0ba4b`）
  - `g6_seed_matrix` v1 32 种子逐字节对账：`11 fields match byte for byte`（规范摘要 `83d5b21787ef5efb70c4b6b84a9ed64b0aa2b3d3f64f0bf78c128c4f1b33f71f`，回执 SHA-256 `3fd9924273ce299f8682b7c07564c76b932b0040b56ba5040fdadf3b06d57101`）
  - `g6_seed_matrix` v2 未见切片 `4419205..4419237 × 20`：0 违例、0 夹具错误、299/311 确认（回执 SHA-256 `7775ba2bc21977273086fb4ecafe7d004b2902ac1336eaec7467992c407fc3b0`）
- 对抗探针（`r2_adversarial_probes_c6bf93e.rs`，SHA-256 `b0ca827c006c32ebc375b453212660d972c0150b7dd4bfc0565d2011594a5732`；日志 SHA-256 `c57049b31e2be7c81490d250a19a61ff1abf564fcebb875a88be838d9190686d`）：
  - 上轮全部 5 项 P1 探针（`probe_27`–`probe_31`）均已阻断通过；
  - 新增 6 项深层对抗探针（`probe_12b` 有效夹具迁移阻断、`probe_32` cutover 中止→故障切换→双校验→回收链路、`probe_33` 旧快照缺失 `verified_seq` 反序列化失败关闭、`probe_34` 高切点故障切换不向上伪造 `verified_seq`、`probe_35` 部分里程碑清零迁移验证并阻断回收、`probe_36` RF=1 降级阻断捐献源回收与迁移）全部通过；
  - 2 项历史夹具（`probe_12` 与 `probe_17`）仅因旧夹具本身构造了现已被更严格守卫拒绝的非法切点或依赖旧版伪造行为，对应不变量已由 `probe_12b` 与 `probe_32` 正向核实。
- 原始回执与清单保存在 `.hourwing-scratch/r2-independent-verify-c6bf93e/SHA256SUMS`（SHA-256 `87be9f2afaed5bf659bf4ccf1737837fd34f93bcf41a3e482f7da3ba4f7cc46d`，`shasum -a 256 -c` 全部 OK）。据此 **G6-2 独立复验结论更新为 PASS**（受验提交 `c6bf93e730086dd6e7e7f0c2789740d3dba17319`，验收会话 `e5c50c2f-4fee-4178-a421-815fa30f8044`）。
