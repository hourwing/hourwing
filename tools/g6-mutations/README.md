# G6 一致性故障复验

在产品仓根目录执行。每次根据给定提交导出独立源码，用本地合成数据运行。完整模式覆盖原评审的 M01–M08 和修复 1–9 的 F01–F09。

```sh
python3 -B tools/g6-mutations/run.py run --suite full --repo . --ref fd32152 --work-dir ../g6-mutation-work
```

用 `--ref main` 可复验当前本地 main。用 `--only M05` 可以只选一项。用 `--suite exact --release` 可以只跑定向用例。将 `run` 改为 `prepare` 会检查注入位置、读回与恢复，并将尚未执行的 Rust 测试记作 `not_run`。本次实跑的基线为 `fd32152a4a7da041cbce3567006c339b41f4c37e`，含 HTTP 修复 `b783d08`。

默认结果在工作目录的 `evidence/` 中，每次新建目录。可用 `--evidence` 指定新目录。`cases.py` 记录每项负控的实际改动与断言，[p0b_probes.rs](../../engine/crates/hourwing-cluster/tests/p0b_probes.rs) 是正常 Cargo 测试目标，也给旧提交提供相同的定向用例，`pins.json` 记录八份脚本及测试输入的 SHA-256。

## 运行条件

- 使用 Python 3.9 或以上、本地 Git 和已安装的 Rust 1.88.0。`run` 默认先用 `rustup which --toolchain 1.88.0 cargo` 查询已安装的 Cargo，然后在同一目录依次执行 `cargo --version`、`rustc --version` 和 `rustdoc --version`，三者均须为 1.88.0。查询关闭自动安装，分发与更新地址仅指向本地空设备。查询未命中时会检查本地安装目录及 PATH 中的直接二进制文件。显式 `--toolchain-bin` 优先，只核验指定目录。`prepare` 仅检查源码和恢复。
- Cargo 使用 `--frozen --offline --locked --jobs 1`，libtest 使用一个测试线程。本机合成节点通过内存 Raft 或内存 HTTP/1 连接交互。
- 可直接用 `--cargo-home` 指向已经备好依赖的独立 Cargo home，用 `--target-dir` 指向新建或温热的独立 target。target 也可通过 `CARGO_TARGET_DIR` 指定。默认 Cargo home 为空时，程序可以从本机 Cargo home 的公开 sparse 缓存按锁文件复制必要的索引与已校验归档，`--cache-source` 可显式指定来源。已有离线缓存可直接复用。
- 子进程继承调用者的 home 环境。`CARGO_INCREMENTAL=0`、`CARGO_PROFILE_TEST_DEBUG=0` 及线程设置记录在实跑的 `run.json`。完整模式使用原审的 release profile，因此 test profile 的 debug 设置仅对 exact 的 test profile 生效。每条 Cargo 命令默认超时 3600 秒，`--timeout` 可调。
- 数据目录可位于调用者选定的磁盘上。默认从产品仓内启动时使用仓旁的 `p0b-work/`。显式指定的未跟踪 scratch 也可使用。运行器校验写入位置与 Git 元数据、已跟踪输入的重叠，并在工作目录中串行加锁。源码和测试的 SHA 校验独立于目录位置。
- 新提交采用其自己的清单和 SHA。公开入口始终从调用者的本地仓库与 ref 建候选。M05、M06、F01、F07 有两种已审阅的源码布局。运行器逐个数完整 Rust 片段，记录各布局的匹配次数、唯一选中的布局和相应读回指纹。缺失、重复或两种布局同时匹配时，在编译前停止并列出编号。

## 历史套组及归因

| 阶段 | 实际输入和回执 |
| --- | --- |
| 干净正控 | 先运行全部选中定向正控，再按选中项需要分别在干净源上跑 64 或 1,000 种子的三目标原套，并对 57、144、182 各做独立干净回放。任一必需正控失败会挡住整轮注入。 |
| 原套 | 每个 M 独立运行整目标 `g6_seed_matrix`、`openraft_cp_and_migration`、`distributed_http_and_pushdown`。三次连续 Cargo 调用均为 `--release --no-fail-fast`、无测试名过滤、`--nocapture --test-threads=1`；前一目标红仍收集下一目标。每个目标有自己的退出码、测试名单及完整汇总。 |
| 随机矩阵 | `HOURWING_G6_PROFILE=v1`、起点 0、每种子 20 步。M01–M04、M06–M08 跑 0–63，M05 跑 0–999。每次使用新回执路径。历史上只有 v1 的原审矩阵文件另按已知文件 SHA 识别；其原始 JSON 天然缺少 profile 字段。 |
| 固定回归 | 整目标保留 `g6_rejoined_member_is_not_a_retained_donor` 内的 57、144、182。它可能在第一个失败处退出。额外对每个种子单独运行 `g6_three_node_seeded_fault_matrix --exact`，每次一个种子 × 20 步，各有原始 JSON。 |
| 定向阶段 | 每个变体先跑表中的精确定向测试，M05 还跑上游二次接管用例。随后同一变体跑历史套组和补充固定种子，再恢复原件并重跑同名定向正控。F01–F09 各自独立注入，只跑定向阶段。 |
| 原审捕获者 | M01、M04、M06、M07 要求整套中的随机矩阵在具名汇总断言处失败，原始 JSON 里还要有对应故障原因。M06 旧布局要求原 Inv2 的确认序号失去在线持有者，新布局单列盘上覆盖拒绝，同时报告原 Inv2 的实际行数。M02、M03、M08 要求原 openraft 目标中各自具名的断言命中。原 M05 的三目标曾全绿，这一事实和两个定向的结果分别记录。 |

原套使用候选原有测试及原有测试预期，其中包含已有的多租户隔离正反对照。新增可见性注入只处理同一 tablet、同一租户自己的合成观测。M01、M02、M04、M08 重做原轮相应的删除或表达式替换。M03 额外显式忽略已绑定的切点。M05 从实际入组分支去掉独立账本安装。M06 的旧布局可执行原语义，新布局及 M07 使用下表注明的替身。F01–F09 都是逐项注入，均未逐字撤回整个修复提交。

## 原轮八项

“原语义”指保留原轮所改的数据库行为，具体字节按传入提交重新定位。候选中的编辑都按唯一源码片段定位。下表给出 Cargo 目标和测试全名。固定定向时序使主线可以逐项归因。

| 项 | 与原轮的关系及实际观测 | Cargo 目标 | 精确测试名 |
| --- | --- | --- | --- |
| M01 | 原语义。切换和接管共四个新成员 donor 清理操作同时省略。定向让已回来的备盘重新入组，读目录核对它是否仍在 donor 集合。 | `p0b_probes` | `rejoined_secondary_is_removed_from_the_donor_catalog` |
| M02 | 原语义。省略退役 donor 的双覆盖前置条件。原定向测试在回填前请求回收，检查返回值。 | `openraft_cp_and_migration` | `test_single_node_crashfs_power_cut_failover_backfilling_and_retained_source_recovery` |
| M03 | 原语义。省略迁移第 5 步的双覆盖和切点检查。完成第 4 步后读回回收结果和源盘的 tablet。 | `p0b_probes` | `source_survives_missing_post_cutover_confirmations` |
| M04 | 原语义。非计划接管提议复用旧任期。只认正常接管断言因状态机明确拒绝 `new_epoch 1` 而失败。 | `p0b_probes` | `replacement_advances_the_allocated_epoch` |
| M05 | 原语义。旧布局按非空账本安装，新布局还要求没有替换快照。两者都仅省略此处的独立账本安装，快照和后续真实切片仍能补账本。保留原定向，另在首次接管返回时从新备持久池取证。 | `p0b_probes` | `new_secondary_inherits_the_committed_retry_before_history_repair` |
| M06 | 旧布局重做原操作，导出后跳过安装并走完成上报。定向指纹要求回填返回 1、目录已追平、盘有缺口且查不到 42。新布局在共享修复函数中略去安装，该函数也用于升主前修复，继续执行独立盘上核验。此替身的指纹要求该核验明确拒绝、目录与盘都未追平且查不到 42。两个布局的干净正控均须在新备读到 42。 | `p0b_probes` | `completed_backfill_contains_the_acknowledged_point_on_the_secondary` |
| M07 | 可见性安全替身。原轮改变公开读视图的角色过滤。本轮只在模拟核对器取得真实视图之后，为同一 tablet、同一 scope 的已知合成序列增加一条错误观测。真实公开视图先独立读空，再由原 Inv8 断言捕获上报的 1 条。存储读视图、身份、角色和路由授权均沿用原件。定向覆盖 RetainedSource，未另跑 FencedIsolate 场景。 | `p0b_probes` | `retained_role_observations_agree_with_the_owners_public_view` |
| M08 | 原语义。将 D3 计算出的截止时刻提前 9 秒。原测试从协议配置单独算出应有的 9,181,818,182 ns。 | `openraft_cp_and_migration` | `test_partitioned_openraft_leader_quorum_lease_stop_and_d3_silence_window` |

### M5 的两份独立观测

1. 原用例是 `g6_review_regressions::retry_on_second_successor_before_backfill`。它在第二次接管后以同一客户端 tag 重试。候选可能在第二次升主前从 donor 安装带账本的历史切片，使这一用例继续为绿。运行器会在干净源、同一 M05 变体和恢复源各跑一次，分别登记结果。
2. 新用例先由客户端以 tag `9` 写入 42，在故障前用客户端 scope、tag、组和 tablet 按 D6 推导键，并用主盘导出的账本确认键、载荷摘要及原始 `(epoch=1, seq=1)` 回执。主盘掉电、首次接管返回后的第一项持久池观测是直接从新备导出 portable retry ledger。用例还核实新备已在 epoch 2、历史尚待回填，并要求该键恰好一条、完整回执和载荷摘要都相同。这一观测早于重启、后台回填、第二次升主和客户端重试。
3. 两项都要完成干净正控。分别写入 `M05/upstream.json` 与 `M05/early.json`，各含 `clean_before`、`mutant`、`clean_after` 及测试读回与恢复 SHA。早期用例另存三次持久池读回的 tag、scope、tablet、新备节点、原回执、命中数、实际回执和载荷摘要是否相同。绿须实读一条相同回执，指定红须实读零条。原测试绿会原样保留。其他位置的 panic 单列待复核。

## 修复 #1–9

| 项 | 独立失效注入和判读范围 | Cargo 目标 | 精确测试名 |
| --- | --- | --- | --- |
| F01 | 读路径续租心跳遗漏本地已提交水位。旧布局在读侧直接上报，新 HTTP 布局仅清空读侧传给 `renew_primary_leases` 的水位切片，仍传入真实的 tablet 枚举并执行原有租约核验。原 HTTP 断言须看到换主前的 42 和换主后的 200 空结果。 | `g6_review_regressions` | `http_read_after_raft_election_preserves_the_last_acked_sample` |
| F02 | 正常取得本租户的历史补读视图后，执行器丢弃它的结果。原 HTTP 断言须看到已确认的 42 从成功结果中消失。 | `g6_review_regressions` | `http_gap_with_a_healthy_donor_returns_complete_data_or_an_error` |
| F03 | 下层 WAL 去重命中时，错误地拿单盘持久水位判断回执。原定向先读回持久 1、提交 0，再断言重试结果。 | `g6_review_regressions` | `retry_cannot_ack_a_primary_only_wal_record` |
| F04 | 回执替身。计划迁移遇到真实静默期时仍提前返回，错误地将当前目录任期作为成功回执。检查旧本地租约、回执和目录，期望错误观测为“成功、实际任期仍为 1”。原审的重现还包含了实际改主。 | `p0b_probes` | `planned_move_has_no_success_receipt_during_election_silence` |
| F05 | 成员报告全覆盖时误用目录共享最大值补齐该成员自己的水位。定向从目标盘读出 0，与切点 1 比较，随后分别读取覆盖响应、回收响应和源盘存在性。正控必须抵达末尾断言。 | `p0b_probes` | `coverage_at_zero_cannot_release_a_source_at_cut_one` |
| F06 | 回执替身。模拟存储按原租约拒绝缓存路由写入，模拟客户端回执交付层误重放该租户、该 tablet 与该任期的一张旧回执。读回要求目录已经进入 epoch 2，旧盘仍停在 seq 1。原审还观察到旧盘新写入。 | `p0b_probes` | `cached_write_has_no_old_epoch_ack_after_configuration_commit` |
| F07 | 回执替身。旧布局由状态机拒绝空盘，新布局在提议前拒绝。只将对应的明确拒绝错报为现有任期和目录版本，保留实际的成员资格核验。定向分别核对空盘、响应和真实主节点。原审还观察到新配置被提交。 | `p0b_probes` | `empty_replica_nomination_cannot_report_a_new_primary` |
| F08 | 单租户身份冲突替身。初始化时留有尚未分配给租户的专属 tablet，将其推进到 epoch 2，再由唯一租户尝试分配此 ID。使用真实的重复键拒绝分支，故障仅将已登记的分配高水位写回 1。核对拒绝、placement 原样、现任期 2 和高水位。原审使用两个租户且分配成功。 | `p0b_probes` | `rejected_single_scope_allocation_preserves_the_reserved_tablets_epoch` |
| F09 | 重复 bootstrap 仍返回拒绝，错误地提前写入默认 k。原断言比较拒绝前后目录版本、k 和节点表，只有 k 从 1 变 2 才匹配指纹。 | `g6_review_regressions` | `rejected_bootstrap_preserves_catalog` |

另有三项使用原始候选的上游正控，分别为 `g6_review_regressions::planned_cutover_observes_silence_after_a_control_plane_election`、`g6_review_regressions::stale_router_cannot_ack_after_raft_commit_before_fences_arrive`、`g6_review_regressions::failover_cannot_promote_a_node_without_a_replica`。加上 M5 原用例，全量共 21 个唯一正控测试名。

## 读取结果

### r3 汇总与旧轮复核

新实跑在收齐各项回执后生成 `assessment.json`，其 `exit_code` 与前台命令一致。对旧轮执行下面第一条命令，报告只写到标准输出。第二条命令把已完成的 M01、M02、M04、M05、M06 回执作为回归夹具，所有反事实改动只存在于 Python 内存。这两条命令只使用本地 Python。

```sh
python3 -B tools/g6-mutations/assessment.py docs/evidence/m1-g6-p0b-2026-12-02/mutations
python3 -B tools/g6-mutations/check_assessment.py docs/evidence/m1-g6-p0b-2026-12-02/mutations
```

- 定向必须有指定测试、指定断言、原件与变体读回 SHA、恢复 SHA、前后干净正控及逐项节选。历史组还核对三个完整目标、三个固定回放的实际名单、退出状态、干净对照以及每份矩阵原始 JSON 的 SHA、参数和原因。断言位置与正文采用采集时已做过的校验及保留的安全节选。
- M01–M04、M06–M08 要求该项指定的历史检测器命中。其他具名测试同时失败时，只要它们在同一候选的干净正控中实际通过，便逐项列入 `additional_failures`。计数单位是变异项、测试目标、测试全名的组合。同一测试对不同变体失败会分别计数。`expected_and_other_failures` 原样保留，附带计数单列。
- 只在其他用例失败、指定测试在错误断言处失败、矩阵含未知种子原因、固定回放错位、编译错、超时、零测试、回执缺失或恢复失败时，汇总返回非零。M05 的三目标必须全绿，早期探针必须在真正的新备账本读到零条并命中断言，恢复后重新读到原回执。旧二次接管定向单独接受绿或其已知的精确回执差异红。
- 只读复核同时显示原 `producer_exit_code` 和重算的 `exit_code`，未完成的整轮返回非零。运行器把三个历史目标及补充种子的 profile 固定为 v1，并显式设置 `HOURWING_G6_STOP_ON_FAILURE=0`。新加入的 v2 定向测试随整目标按干净名单实际执行。矩阵报告的实际种子数必须等于请求数，v2 或提前停止的原始回执无法计入 v1 历史组。

- 顶层 `candidate-manifest.json` 记录实际提交和各源码相对路径的 SHA，来自 Git 的候选还记录归档 SHA。`rematch.json` 记录每项的匹配数和原件、变体 SHA。`run.json` 的 `states` 属于定向阶段，`historical_original_targets` 属于原套。
- `M01.json` 至 `F09.json` 保留每项定向的命令结果、原件 SHA 和写入、读回、恢复 SHA，以及测试 SHA 和断言位置。所有源文件及测试在每次操作边界重新核对。普通失败、超时以及可处理的中断都会进入恢复流程。恢复后的定向正控也须为绿。
- `historical/Mxx/stage.json` 分别记录三目标状态、三个补充单种子状态、目标断言归因、原审预期是否实际观察到和源码恢复 SHA。`historical/Mxx/g6_seed_matrix.raw.json` 是全区间原始字节，`seed-57.raw.json`、`seed-144.raw.json`、`seed-182.raw.json` 分别是单种子原始字节。其同名摘要记录字节数和 SHA-256。干净控制放在 `historical/clean-64`、`clean-1000` 和 `clean-fixed`。没有实跑时不会制造原始矩阵 JSON。
- 原套核对实际运行名单、汇总计数、Cargo 退出码、目标断言所在文件/行与正文，以及矩阵的 profile、种子边界、步数、操作和失败统计。追加测试和其他原因的失败各自保留。定向红、固定种子红和另一个目标红均不能补记为原套预期断言红。`expected_and_other_failures`、`unattributed_failure`、`incomplete` 供逐项复核。失去原审预期时，即使定向红，前台命令仍返回非零。
- 完整编译输出只记 SHA 和字节数。定向 JSON 限 12 KiB，文本节选限 2 KiB，整目标摘要限 64 KiB。单份原始矩阵上限 8 MiB；缺失、错误配置、损坏或超限会明确标记并使该项无法计红。零退出表示规定的观测收齐并满足脚本的判读条件，产品门禁结论由主线作出。
