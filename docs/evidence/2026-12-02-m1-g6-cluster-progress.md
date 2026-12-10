# M1-G6 三节点集群阶段进展（2026-12-02）

- **结论**：G6-1 通过，分布式集群入口全量回放 Prometheus 3.16.0 语料 2,434/2,434。G6-3 在 `402a625` 通过：1,000 个种子 0 违例。G6-2 独立审查判定 **FAIL**（8 个 P0），P0 已修复并通过审查回归用例，等待独立复验，见第 7 节。所以 M1-G6 整体仍是“进行中”。
- **基线提交**：`cf5045e`（新 crate `hourwing-cluster` 与二进制 `hourwing-tablet-cluster`）。
- **自测**：`tools/check.sh` 全绿，615 个测试通过、0 失败。

## 1. 覆盖范围

| 组件 | 位置 | 说明 |
| --- | --- | --- |
| 内嵌 `openraft` 控制面 | `engine/crates/hourwing-cluster/src/control_plane.rs` | tablet 目录、epoch、故障切换、迁移和保留源的登记 |
| 集群运行时 | `engine/crates/hourwing-cluster/src/runtime.rs` | 3 节点、RF=2，每个节点用一个共享 WAL 的持久化 tablet 池 |
| 分布式 HTTP 入口 | `engine/crates/hourwing-cluster/src/http_server.rs`、`engine/crates/hourwing/src/bin/hourwing_tablet_cluster.rs` | Remote Write 与 PromQL API；命令行与 `replay.py` 兼容 |
| 仿真夹具 | `engine/crates/hourwing-cluster/src/sim_harness.rs` | `CrashFs` 掉电、故障切换、后台回填、重启后保留源、整 tablet 迁移，并在线检查 Inv1–Inv10 |

## 2. 门禁对照

| 条目 | 要求 | 现状 |
| --- | --- | --- |
| G6-1 | 经分布式入口回放 2,434 条全部通过 | **通过**：2,434/2,434；首版承诺 121/121；审计 `--require-commitments` 退出码 0 |
| G6-2 | `openraft` 控制面、`hourwing-router`、整 tablet 迁移在仿真中通过 | **独立审查 FAIL → 已修复待复验**：[审查报告](../reviews/m1-g6-2-independent-review-2026-12-02.md) 的 12 个回归用例全部通过，见第 7 节 |
| G6-3 | 1,000 个三节点种子（节点崩溃、分区、迁移）中 Inv1–Inv10 违例为 0（2026-12-02 确认阈值） | **通过**（`402a625`）：种子 0–999 违例 0，见第 5 节 |

补上 G6-3 之前，接手者修过一处问题：节点重启后，保留源的 `donor_clamp` 用了当前 `installed_epoch`。如果 `committed_seq` 落在更早的 epoch，就会被 `mark_retained_source` 拒绝，多种子矩阵因此稳定失败。现在 clamp 改用本地 lineage 在 `committed_seq` 处记录的 epoch。

## 3. 分布式入口回放

| 项 | 值 |
| --- | --- |
| 受测二进制 | release 构建的 `hourwing-tablet-cluster`，SHA-256 `68f9e16cf15d94830977071509083ee1cb6f9db1a8c01b112e21ec00e875aa82` |
| 语料 | 与 [2026-12-01 复跑](2026-12-01-promql-3.16-replay.md) 相同，gzip SHA-256 `126c74ea…cdba6` |
| 全量 | 2,434 条，23,312 项检查，全部通过；本机约 70 秒 |
| 首版承诺 | 121 条，1,254 项检查，全部通过 |
| 审计 | 13 组承诺全部 pass |

本机回执在 `.hourwing/promql-replay-20261202-cluster/`：

| 文件 | SHA-256 |
| --- | --- |
| `commitments.json` | `9b2d2201270e6c308017235d18618d75e4c516e8964b2319f574ad4d7efc455f` |
| `full.json` | `ce15b68293a27ec9b25e04d4eba53ed920363f0a9a27f75654aab981fb2c40ad` |
| `audit.json` | `78f277af799d4d4e9c1171d8d1e53694c195797b377c494da7ef48171044b130` |

Linux CI 的 `promql` job 现在对单节点和分布式两个入口都做全量回放和审计。

## 4. M1-P1 规模探针（并行，不阻塞门禁）

探针程序是 `engine/crates/hourwing-cluster/examples/m1_p1_scale_probe.rs`。它在单节点、RF=1 下跑 16 个 tablet，共享一个 WAL。目前只有实现者在 macOS（arm64）上跑过一次，回执在 `.hourwing/m1-p1-probe-20261202/implementer-run.json`。

| 项 | 实测 |
| --- | --- |
| 100 万活跃序列写入 | 约 145 万样本/秒 |
| 引擎内存 | 约 340 B/序列（100 万序列） |
| 200 万序列高水位 | RSS 约 1.79 GiB |
| 下推 `sum by (namespace) (rate(x[5m]))`，100 万序列 | p99 约 20 ms，结果与 `Evaluator` 一致 |
| 每小时 10% churn，共 6 小时 | 收敛 |

P1-1 要求曲线测到 1,000 万序列，而这次只测到 200 万。这些数据只是实现者自测，不算门禁证据。

## 5. G6-3 千种子故障矩阵

用例是 `engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs`。每个种子新建一个 3 节点仿真集群（3 个租户），按种子随机走 20 步。每步之后推进时钟、发心跳，并检查 Inv1–Inv10。最后恢复网络、重启崩溃节点、补完回填，再把每一条已确认的样本读回来。

步骤有这些：写入、L0/L1 压实、租户升级到专属组、整 tablet 迁移、掉电崩溃并故障切换、重启并回填、回收保留源、隔离控制面 leader、隔离 follower、切断 leader 与一个 follower 的链路、恢复网络。

| 项 | 值 |
| --- | --- |
| 种子 | 0–999，每个 20 步 |
| 违例 | 0（Inv1–Inv10 与读回） |
| 夹具错误 | 0 |
| 已确认样本 | 10,439，全部读回 |
| 崩溃 + 故障切换 | 1,369 |
| 重启 + 回填 | 905 |
| 整 tablet 迁移 | 1,304 |
| 隔离 leader / 隔离 follower / 切断链路 | 560 / 476 / 366 |
| 升级专属组 / 回收保留源 / 压实 | 760 / 1,032 / 2,070 |
| 耗时 | macOS（arm64）release 约 280 秒 |
| 回执 | `.hourwing/g6-seeds-20261202/receipt.json`，SHA-256 `607b73308fc7894fc8583ee42983d1cefa999147b31c4ddca03878440b55cbfb` |

复跑：`HOURWING_G6_SEEDS=1000 HOURWING_G6_RECEIPT=<path> cargo test --release --locked -p hourwing-cluster --test g6_seed_matrix -- --nocapture`。不设环境变量时默认 16 个种子，跟着 `tools/check.sh` 一起跑。`HOURWING_G6_SEED_START` 和 `HOURWING_G6_TRACE=1` 可单独复现某个种子。Linux CI 的 `g6-seeds` job 每次推送都跑 1,000 个种子，回执作为构件保留 30 天。

矩阵找到一处真问题。迁移或故障切换把 tablet 移回某个节点时，控制面没有把该节点从 `retained_donors` 中删掉。之后“回收保留源”会把这个节点上活着的副本删掉。种子 57、144、182 能稳定复现。修法：

- 迁移切换和故障切换时，新的主、从节点不再留在 `retained_donors` 中。
- 控制面拒绝把活跃成员（主、从、迁移目标）当保留源回收。
- Inv2 检查新增两条：活跃成员不得同时登记为保留源；在线的活跃成员必须仍持有该 tablet 的副本。

这三个种子另有固定回归用例 `g6_rejoined_member_is_not_a_retained_donor`。

门禁之外又在本机加跑了两组，确认通过不是碰巧选中了好种子：

| 组 | 种子 | 步数 | 违例 | 已确认样本 | 回执 SHA-256 |
| --- | --- | --- | --- | --- | --- |
| 未见种子 | 10000–10999 | 20 | 0 | 10,414 | `e7417ee4eb4c163c218084c72dfc38568aa20e5a0697980a0f9fc422c990f9f9` |
| 长场景 | 20000–20099 | 100 | 0 | 5,384 | `7372676879804ea4236f3244741b11a9e5d649c58e776993247bc2efb73c3970` |

矩阵目前没有覆盖这些故障，留给 G6-2 复核判断是否需要补：单盘永久损毁；控制面 leader 所在节点同时掉电；客户端重发同一批次；故障期间的强一致读；两个故障同时发生（如分区未恢复时又崩一台）。

## 6. 剩余工作

1. G6-2：对第 7 节的修复做独立复验；补审查列出的 P1/P2（问题 9–12）与矩阵覆盖缺口。
2. M1-P1：在固定 Linux 主机上复跑探针，并把曲线延伸到 1,000 万序列。

## 7. G6-2 独立审查后的修复（2026-12-02）

独立审查在 `6ba8746` 上新增 12 个用例，9 个失败。下表是逐项修复。审查用例保存在 `engine/crates/hourwing-cluster/tests/g6_review_regressions.rs`，修复后 12/12 通过。

| 问题 | 修复 |
| --- | --- |
| 1 Raft 换主后强读返回空 | 运行时在读前续租心跳里带上每个本地 tablet 的已提交水位，新 Leader 不再按 0 规划读 |
| 2 HTTP 忽略历史补读副本 | 读路径实际打开后备副本的视图并按 `(epoch, seq)` 合并；后备副本不是服务角色、水位不够或自身有缺口时整条查询报缺口 |
| 3 单盘重试被报成功 | 重试命中账本但 `seq > committed_seq`（只在主盘）时返回错误，不交付回执 |
| 4 计划切换越过静默期 | 迁移主副本时，若本 Leader 没有旧主在起始任期的撤租回执，先执行 D3 静默期，再查租约上界 |
| 5 未追平即可删源 | 覆盖上报要求成员属于当前主备、任期等于当前任期；宣称追平时 `committed_seq` 必须达到切点（以及回填切点）；`fully_caught_up=false` 会复位标志 |
| 6 配置提交到栅栏之间旧主可确认新写 | 仿真写入口要求主副本持有有效读租约才确认写入；控制面要等旧租约上界过去才提交换主，两者因此有序 |
| 7 无副本节点可升主 | `FailoverTablet` 只允许现任主或现任备成为新主，拒绝 `Some(0)` 备副本 |
| 8 二次提升重置任期 | 插入 tablet 前拒绝已存在的 `(group, tablet)` |
| 9（P1）拒绝的初始化仍改目录 | `BootstrapCluster` 先在副本上完整校验再一次发布，已初始化的集群拒绝重复初始化 |

问题 10（P1，二次接管前的重试）原版即通过，审查用例已纳入测试。问题 11（长场景模拟盘容量）和 12（操作计数含空转）尚未处理。

修复后复跑：`hourwing-cluster` 全部测试通过；G6-3 官方种子 0–999 与审查独立区间 741257–742256 均 0 违例、0 夹具错误。
