# M1-G6-2 独立审查（2026-12-02）

**G6-2 判定为 FAIL。** 客户端写入成功并读到 `42` 后，仅切换 Raft Leader，同一条 PromQL 就返回 `200` 和空数组。备副本离线时，仿真写入口也会把一次只写到主盘的重试报成成功。整 tablet 迁移可以在旧主租约仍有效时切换新主，也可以在新副本还缺历史时删除源副本。

| 审查项 | 记录 |
| --- | --- |
| 受审版本 | 本地 `main` 的 `6ba874622042d432e7cab9d25784808500f5348b`，含指定基线 `1d213d9` |
| 独立验收会话 / 模型 | `01a235b7-5d9c-73d3-bf2b-ff9f55d56368` / `gpt-6.2-astra` |
| 审查分支 | `review/g6-2-2026-12-02` |
| 环境 | 本机 macOS arm64，仓库固定 Rust/Cargo 1.88.0，`Cargo.lock` 中的 openraft 0.9.26。全仓检查允许本机回环，Cargo 离线运行 |
| 判定依据 | [架构决策 D1–D12、第 12 与 15 节](../design-proposals/cluster-architecture-decisions.md)、[TLA+ 说明](../../specs/tla/README.md)、[十个谓词原文](../../specs/tla/PacificATablet.tla#L1443)、[M1-G6 条目](../gates.json) |

## 原提交复跑

`tools/check.sh` 在干净的受审提交上退出 0，耗时 346.35 秒。格式检查、全工作区 Clippy 和测试通过，汇总 617 项通过、6 项由仓库标记忽略。其中原有 openraft / 迁移 7 项、HTTP / 下推 4 项均通过。加入审查用例后，同一脚本通过格式与 Clippy，在新增测试处退出 101。新增的 12 项中，9 项稳定暴露下表的缺陷，3 项对照通过。release 单跑同样得到 9 失败、3 通过。[审查测试](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs) · [测试输出节选](m1-g6-2-2026-12-02/test-results.txt)

区间两端均包含。操作数是调度器实际选中的前台步骤数，包含最后导致失败的步骤。恢复阶段的额外动作和另一个固定回归用例不计入矩阵回执。耗时取矩阵回执自身。每一行都保留了原始 JSON 字节，时间字段会使重新运行产生不同哈希。

| 场景 | 种子（含端点） | 步/种子 | 操作数 | 确认样本 | 违例 / 夹具错误 | 秒 | 原始回执 SHA-256 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 官方 | 0–999 | 20 | 20000 | 10439 | 0 / 0 | 278.94 | [af89d2f6d20963d531b1a00f8ccf2471bd6b8ef83c968a07bf0216b58d285c10](m1-g6-2-2026-12-02/baseline.json) |
| 独立区间 | 741257–742256 | 20 | 20000 | 10392 | 0 / 0 | 280.57 | [f5fd3a0231cf31d3b37e567658da9ac2b8ebfa57382e88bd013e571166160192](m1-g6-2-2026-12-02/unseen.json) |
| 长场景 | 873541–873640 | 200 | 17633 | 9695 | 0 / 87 | 181.31 | [61e2e67b2df8d4cdd5d866b84616577be0d7030fe13f410dd1235e09746a88b6](m1-g6-2-2026-12-02/long.json) |
| 单种子复现 | 873541 | 200 | 189 | 97 | 0 / 1 | 1.86 | [f8cf89e6799774595aa68ea8c31a8dba6a0f1c5127973159860535ed11b620a0](m1-g6-2-2026-12-02/long-replay.json) |

| 所选操作 | 官方 | 独立区间 | 长场景 | 单种子复现 |
| --- | ---: | ---: | ---: | ---: |
| write | 10439 | 10392 | 9695 | 97 |
| compact | 2070 | 2096 | 1916 | 19 |
| promote | 760 | 766 | 290 | 3 |
| migrate | 1304 | 1318 | 1029 | 15 |
| crash_failover | 1369 | 1346 | 1014 | 12 |
| reboot_backfill | 905 | 852 | 981 | 12 |
| reclaim_donors | 1032 | 1068 | 984 | 13 |
| isolate_leader | 560 | 574 | 389 | 4 |
| isolate_follower | 476 | 497 | 285 | 3 |
| cut_leader_link | 366 | 351 | 220 | 2 |
| heal | 719 | 740 | 830 | 9 |

两组短场景的已确认样本均完成最终读回。长场景中 13 个种子完成，87 个在执行或最终恢复时收到 `ENOSPC`。提前退出的种子尚未完成最终读回，9,695 是累计取得成功回执的样本数。单独重跑 `873541` 仍在从零计数的第 188 步 `reboot_backfill` 写 MANIFEST 时失败。[长场景单种子回执](m1-g6-2-2026-12-02/long-replay.json)

前两条命令在受审提交的 `engine/` 目录执行，第三条在审查分支的 `engine/` 目录执行。替换种子起点、数量和步数可复跑表中各组。要看单种子失败前的顺序，另设 `HOURWING_G6_TRACE=1`。

```sh
HOURWING_G6_SEED_START=741257 HOURWING_G6_SEEDS=1000 HOURWING_G6_STEPS=20 HOURWING_G6_RECEIPT=/tmp/hourwing-g6-unseen.json cargo test --release --locked -p hourwing-cluster --test g6_seed_matrix -- --nocapture
HOURWING_G6_SEED_START=873541 HOURWING_G6_SEEDS=1 HOURWING_G6_STEPS=200 HOURWING_G6_TRACE=1 cargo test --release --locked -p hourwing-cluster --test g6_seed_matrix g6_three_node_seeded_fault_matrix -- --nocapture
cargo test --release --locked -p hourwing-cluster --test g6_review_regressions -- --nocapture
```

## 已复现的问题

下列行号定位受审提交。复现列是审查分支中可以按名称单独运行的测试。P0 阻断 G6-2，P1 要在 M1 关闭前修复，P2 改善证据可读性。

| 编号 / 级别 | 触发、实际结果与修复要求 | 位置 / 复现 |
| --- | --- | --- |
| 1 · P0 | **Raft 换主后，HTTP 强读成功返回空数据。** 真实 RF=2 存储写入返回 204，首次 PromQL 读到 42。只隔离旧 Raft Leader 并选出新 Leader，第二次相同查询返回 `200 []`。新 Leader 清空仅存内存的水位，读请求给它发的心跳不带水位，计划因此可以固定在 0。应从存储节点取得可用的已提交水位，恢复前返回明确错误。 | [control_plane.rs L1829](../../engine/crates/hourwing-cluster/src/control_plane.rs#L1829)、[快照水位 L999](../../engine/crates/hourwing-cluster/src/control_plane.rs#L999)、[runtime.rs L1290](../../engine/crates/hourwing-cluster/src/runtime.rs#L1290)、[读视图 L1791](../../engine/crates/hourwing-cluster/src/runtime.rs#L1791) · [http_read_after_raft_election_preserves_the_last_acked_sample](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L358) |
| 2 · P0 | **HTTP 忽略已选中的历史补读副本。** 用运行时恢复接口给主副本设置覆盖时间 1000 的缺口，保存 42 的备副本健康。路由器为缺口选中备副本，执行器看到有后备来源就跳过报错，只读取主副本，返回 `200 []`。应实际读取后备来源，按版本合并，否则整条查询报缺口。 | [planner.rs L1229](../../engine/crates/hourwing-router/src/planner.rs#L1229)、[runtime.rs L1781](../../engine/crates/hourwing-cluster/src/runtime.rs#L1781) · [http_gap_with_a_healthy_donor_returns_complete_data_or_an_error](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L438) |
| 3 · P0 | **仿真写入口把单盘重试报成成功。** 备副本掉电，第一次提交失败，主盘已持久化到 1、已提交到 0。重发同一批次时，底层写日志返回去重命中，夹具直接交付 `(epoch=1, seq=1)` 成功回执。备副本仍离线，随后 `verify_all_invariants` 返回成功。应区分“主盘已记下”和“已双盘提交”两种账本状态，对每次交给客户端的回执做独立核账。 | [sim_harness.rs L894](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L894)、[回执收集 L1000](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L1000)、[store_pool.rs L1727](../../engine/crates/hourwing-tablet-store/src/store_pool.rs#L1727) · [retry_cannot_ack_a_primary_only_wal_record](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L66) |
| 4 · P0 | **计划迁移可以越过换主静默期。** 已登记迁移，尚未撤销旧主租约，此时控制面换主。新 Leader 剩余静默期 9,181,818,182 ns，旧存储主仍有有效租约。直接调用公开的计划切换接口却提交了 epoch 2，路由快照将新主租约标为有效。新 Leader 的内存没有旧租约记录，代码就放行。计划切换也应执行 D3，并核验绑定到旧主任期的撤租回执。此例分别观测旧主的本地租约与新主的目录授权。 | [control_plane.rs L1832](../../engine/crates/hourwing-cluster/src/control_plane.rs#L1832)、[计划切换 L2049](../../engine/crates/hourwing-cluster/src/control_plane.rs#L2049)、[非计划切换 L2151](../../engine/crates/hourwing-cluster/src/control_plane.rs#L2151) · [planned_cutover_observes_silence_after_a_control_plane_election](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L94) |
| 5 · P0 | **切换点为 1，目标盘只有 0，仍可物理删除源副本。** 在数据切片到达前先交付公开控制面切换请求，再让目标报告 `fully_caught_up=true, seq=0`。控制面以 tablet 的共享最大水位及两个布尔值放行。调用实际回收后查不到源副本，在线检查器仍返回成功。应按本次迁移、当前任期及两个具体成员分别保存覆盖至切换点的证据。 | [control_plane.rs L751](../../engine/crates/hourwing-cluster/src/control_plane.rs#L751)、[回收屏障 L802](../../engine/crates/hourwing-cluster/src/control_plane.rs#L802)、[覆盖上报 L904](../../engine/crates/hourwing-cluster/src/control_plane.rs#L904)、[物理删除 L1934](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L1934) · [source_reclaim_needs_target_coverage_through_cutover](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L135) |
| 6 · P0 | **Raft 配置提交到存储栅栏安装之间，旧配置可以确认新写。** 模拟控制面失去旧主心跳，但客户与原主备仍可通信。公开故障切换接口提交 epoch 2 后，使用缓存路由才发出的新写从原主备取得 `(epoch=1, seq=2)`。两个副本完成本地换任期后重做对照，旧路由被拒，刷新后的路由能写。需让接管的存储栅栏与配置生效点有明确顺序，并覆盖交界处的并发写。此例观察到过期任期确认，未推断该样本最终丢失。 | [sim_harness.rs L726](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L726)、[Raft 提交与部署顺序 L2062](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L2062)、[control_plane.rs L2173](../../engine/crates/hourwing-cluster/src/control_plane.rs#L2173) · [提交后栅栏前](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L471)、[栅栏生效后](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L385) |
| 7 · P0 | **从未持有该 tablet 的节点能升主。** 等旧租约过期，为节点 1、2 上的 tablet 指定第三个空节点为新主。公开故障切换接口成功进入 epoch 2，还把新主标为已追平。D2 要求从幸存备副本前滚，或保留原主仅重配备副本。状态机应核验候选者来源。 | [control_plane.rs L836](../../engine/crates/hourwing-cluster/src/control_plane.rs#L836) · [failover_cannot_promote_a_node_without_a_replica](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L227) |
| 8 · P0 | **第二次专属组提升可以重置现存 tablet 的任期。** 将第一租户的专属 tablet 推进到 epoch 2，第二租户用同一组和 tablet ID 提交形状合法的提升请求，得到成功，`allocated_epoch` 从 2 降到 1。应拒绝组和 tablet 身份冲突，现存记录的任期高水位须保留。 | [control_plane.rs L439](../../engine/crates/hourwing-cluster/src/control_plane.rs#L439)、[任期初始化 L447](../../engine/crates/hourwing-cluster/src/control_plane.rs#L447)、[提升 L635](../../engine/crates/hourwing-cluster/src/control_plane.rs#L635) · [a_second_promotion_cannot_reset_an_allocated_epoch](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L257) |
| 9 · P1 | **拒绝的初始化请求仍改变目录。** 在已有集群提交节点列表 `[4, 0]`、`k=2`。请求报错后目录版本仍为 2，节点 4 却已加入，`k` 也从 1 变为 2。Raft 已提交的请求计数可以增长，业务目录应在全请求校验完成后一次发布，并约束重复初始化。 | [control_plane.rs L477](../../engine/crates/hourwing-cluster/src/control_plane.rs#L477) · [rejected_bootstrap_preserves_catalog](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L195) |
| 10 · P1 | **原有门禁漏掉跨第二次接管的幂等回归。** 第 5 项突变跑完既有三套测试及原始千种子，均通过。新定向用例让第一台重启、尚未回填即切换第二次，此时重试将原回执 `(1,1)` 变成新提交 `(3,2)`。原版通过该用例。应把这条时序及窗口内重复提交断言纳入 G6。 | [sim_harness.rs L2118](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L2118)、[账本检查 L2526](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L2526) · [retry_on_second_successor_before_backfill](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L293) |
| 11 · P1 | **长场景受模拟盘容量限制。** 100 个长种子有 87 个在模拟盘分配文件或写入时收到 `ENOSPC`。`CrashFs` 对每个实例限制 256 个节点及 1 MiB 总文件数据，这两条路径返回相同错误。测试如实判失败，但大量种子无法覆盖完整 200 步及最终核账。应使预期长场景能跑完，并单独保留磁盘满的恢复用例。 | [crash.rs L12](../../engine/crates/hourwing-faultfs/src/crash.rs#L12)、[文件分配 L339](../../engine/crates/hourwing-faultfs/src/crash.rs#L339)、[扩容 L380](../../engine/crates/hourwing-faultfs/src/crash.rs#L380) · 种子 `873541`，200 步 |
| 12 · P2 | **操作次数包含空转。** 种子 `53` 只跑 1 步，初始目录没有保留源，回执仍记一次 `reclaim_donors`。区分“抽中”“实际变更”“拒绝”可说明每类故障到底执行了多少次。 | [g6_seed_matrix.rs L339](../../engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs#L339)、[计数 L439](../../engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs#L439) · 种子 `53`，1 步 |

## Inv1–Inv10 与 TLA+ 的逐项对照

Rust 行号均指 [sim_harness.rs](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L2319)。TLA+ 列对应 [PacificATablet.tla 第 1443–1561 行](../../specs/tla/PacificATablet.tla#L1443)。逐步检查使用控制面自己的目录来枚举成员和 scope，检查时能打开的磁盘池构成它实际观察到的集合。

| 不变量 | Rust 位置与实际检查 | 规格所求及缺口 |
| --- | --- | --- |
| Inv1 单主任期与栅栏 | 2355–2395 检查已安装任期 ≤ 栅栏任期，按 `(tablet, epoch)` 记观察到的主。写入口 774–783 另查角色和任期。 | TLA+ 同时约束控制面的主、跨状态唯一性及过期请求拒绝。夹具在初始化、提升、迁移和故障切换时自己写入或覆盖预期主（454、670、1836、1861、2074），缺少独立的历史任期和每次请求结果。问题 6、8 展示了两种差别。 |
| Inv2 确认时双盘、故障后可恢复 | 2323–2349 验活跃成员与可回收成员互斥、在线池有 tablet。2487–2517 对账本里每个序号寻找至少一个非 Learner、持久水位足够、未报该序号缺口的在线副本。 | 未比较批次身份、实际字节或谱系，也没有在回执交付时核实两盘、回填完成后复核两盘。离线但完好的盘会被跳过，保留源的可捐献上界未纳入该计数。第 3、5 项中检查器都给出成功。 |
| Inv3 权威前缀与前滚 | 2486–2517 和 Inv2 共用存在性检查，1046 按 `(tablet, seq)` 插入写路径生成的样本。 | 缺少只追加的权威批次历史、同一序号无冲突、新主覆盖全部确认及完整前滚旧备连续持久前缀的独立断言。任一副本有足够高的数字即可通过存在性检查。 |
| Inv4 序列身份与孤儿样本 | 903–922 记录主分配器产生的身份，2413–2460 枚举已登记 scope 的可见定义，若参考表已有此 ID 则比较作用域与标签。 | 规格还从所有完好盘的每条持久条目反查定义。未知 ID、隐藏角色内的原始数据、没有可枚举定义的样本均可能漏检，且参考身份来自写路径本身。 |
| Inv5 完整读取、缺口报错与写后即读 | 独立调用读辅助函数时才执行。1285–1292 取票并立即复检，1315–1397 查本地覆盖、补读并核对，1448–1505 按本次返回的水位重建 LWW 期望结果。 | 逐步检查没有强读。过低水位会同时截短期望值，没有逐 tablet 以客户端最后确认作下限，也没有遍历同水位各副本对比。模拟复检发生在打开视图之前。问题 1、2 在真实 HTTP 处理入口返回了缺数据的 200。 |
| Inv6 重试窗口内最多提交一次 | 2520–2541 只比较磁盘中已有、且内存表也有的回执；账本导出失败直接跳过。1048 的内存表按键覆盖。 | 规格在权威历史统计同批次出现次数并检查合法淘汰。缺失的账本条目、窗口内重复生效、写路径覆盖原始回执均可漏掉。第 5 项突变与二次换主用例可区分。 |
| Inv7 迁移回收与租户隔离 | 2401–2410 验 L1 part，2439–2445 验可见定义的 scope；读取时再查 scope（1352）。物理回收依赖 1934–1940 的控制面允许。 | 缺少物理删源时刻的独立记录、两盘覆盖至切点及原始条目跨 scope 的全面核验。第 5 项反例实际删除了源盘上的 tablet，事后检查仍成功。 |
| Inv8 只见已提交、隐藏非服务副本 | 2372–2380 验提交水位 ≤ 持久水位。2415–2437 验 Learner、RetainedSource、FencedIsolate 公开视图无定义；2461–2470 枚举可见样本检查序号上界。 | 第 7 项突变证明能抓到保留源泄露。观察范围受在线池、已登记 scope、可见定义及所选时间范围限制。没有在主盘刚写完、备盘尚未确认时打开视图，也没有独立核验谱系。 |
| Inv9 强读单调、观察结果不被撤销 | 1168–1185 仅在扇出计划恰好读一块 tablet 时比较 scope 级最大序号。逐步检查没有 Inv9 断言。 | TLA+ 还跟踪权威前缀与已观察数据。多 tablet、相同客户连续读、切换前后各 tablet 水位与值缺少核对，单一 scope 也无法区分前后不同 tablet。问题 1 直接观察到同一查询从 42 退到空。 |
| Inv10 单调读租约互斥 | 250–270、2397、2477–2484 统计在线、具备本地主角色及有效读票的节点数，按 tablet 限为一个。 | TLA+ 在各节点自己的时钟下逐状态核验。这里各节点共享一个 `SimClock`（401–428），只在复合操作结束、又发过心跳后采样。计划切换前后的短时重叠、延迟心跳及双向时钟漂移缺少覆盖。见问题 4。 |

成员未知或没有池时会 `continue`（2336–2340、2356），遍历节点列表遇到栅栏/覆盖读取错误会跳过（2360、2493）。反之，已找到在线活跃池而 tablet 栅栏缺失会直接报 Inv2（2342）。这两种处理对“成员在目录中但没有存储实例”的观察不同。L1 校验及读视图的普通契约错误则经 `?` 上报；它们可以让种子失败，但不会自动归类到某条具名不变量。

## 八项独立突变

每项在同一受审提交的临时源码副本只改一处行为，运行既有 `distributed_http_and_pushdown`、`g6_seed_matrix`、`openraft_cp_and_migration` 三个测试目标，随后恢复原字节。每项跑 `0–63 × 20` 及固定回归种子 `57、144、182`，第 5 项将随机范围扩大至 `0–999 × 20`。固定回归如遇首个失败会提前退出。八轮后逐文件比对，三个被动过的源码文件与受审提交一致。表中“违例 / 夹具错误”取自各轮的矩阵 JSON，右列另列定向测试的结果。

| 突变和位置 | 矩阵违例 / 夹具错误 | 观察结果与预期不变量 |
| --- | ---: | --- |
| 1 · 删除切换和接管时清理新主备 donor 身份的四次 `remove`（control_plane.rs 754–755、883–886），保留主动回收的拒绝逻辑 | [11 / 0](m1-g6-2-2026-12-02/m1.json) | **捕获，Inv2。** 种子 1 第 18 步迁移、种子 57 第 12 步接管时发现活跃成员仍是保留源。 |
| 2 · 删除 `RetireRetainedDonor` 的双覆盖前置条件（control_plane.rs 940–945） | [0 / 0](m1-g6-2-2026-12-02/m2.json) | **定向捕获，Inv7。** 矩阵在发请求前过滤未双覆盖 tablet。既有掉电恢复用例主动提前回收，期望拒绝的断言失败。[定向用例 L1215](../../engine/crates/hourwing-cluster/tests/openraft_cp_and_migration.rs#L1215) |
| 3 · 删除 `CompleteMigrationReclaim` 的双覆盖与切点检查（control_plane.rs 802–807） | [0 / 0](m1-g6-2-2026-12-02/m3.json) | **定向捕获，Inv7。** 矩阵总是先上报覆盖。既有五步迁移用例刻意在提交覆盖前调用第 5 步，断言失败。[定向用例 L851](../../engine/crates/hourwing-cluster/tests/openraft_cp_and_migration.rs#L851) |
| 4 · 非计划切换提议复用 `t.epoch`（control_plane.rs 2172） | [0 / 60](m1-g6-2-2026-12-02/m4.json) | **捕获，任期单调 / Inv1 前置条件。** 种子 0 第 12 步，状态机以 `new_epoch 1 must exceed allocated_epoch 1` 拒绝。触发的是协议拒绝，矩阵按夹具错误失败。 |
| 5 · 新备入组时跳过 `install_portable_retry_ledger`（sim_harness.rs 2118–2122） | [0 / 0，千种子](m1-g6-2-2026-12-02/m5.json) | **既有测试漏检，Inv6。** 三套既有目标均通过。首次升主的原备仍有账本，常规重启又会一并回填；核对器只遍历仍存在的条目。新定向测试在回填之前再换主，突变版产生 `(3,2)`，原版复用 `(1,1)`。 |
| 6 · 仍导出切片，但跳过安装，直接向 Raft 上报已追平（sim_harness.rs 2183–2187） | [3 / 9](m1-g6-2-2026-12-02/m6.json) | **捕获，但有滞后。** 种子 18 第 18 步接管时 Inv2 发现序号 1 无在线持有者。种子 1 第 18 步迁移因覆盖缺口报普通错误，既有备读用例也报缺口。上报假覆盖的当步缺少 Inv7 交叉核验。 |
| 7 · 公开读视图只隐藏 Learner，允许 FencedIsolate、RetainedSource 读取（store_pool.rs 2588–2599） | [47 / 0](m1-g6-2-2026-12-02/m7.json) | **捕获，Inv8。** 种子 1 第 15 步重启时在保留源读到一个序列。种子 0 在最终恢复检查同样失败。 |
| 8 · 将计算得到的 D3 静默截止时间提前 9 秒（control_plane.rs 1747） | [0 / 0](m1-g6-2-2026-12-02/m8.json) | **定向捕获，Inv10 的时间前置条件。** 新 Leader 只剩 181,818,182 ns，既有定向测试独立按协议配置期望 9,181,818,182 ns。矩阵直接跳过被测实现自己返回的剩余静默时间。[定向用例 L348](../../engine/crates/hourwing-cluster/tests/openraft_cp_and_migration.rs#L348) |

现有测试合计捕获 7/8。在本次运行范围内，随机矩阵令 1、4、6、7 失败，其中 4 完全依靠状态机拒绝。2、3、8 只在既有定向测试失败。原始突变矩阵的耗时、操作分布及每个失败种子均随回执保留。[回执 SHA-256 清单](m1-g6-2-2026-12-02/SHA256SUMS)

## G6-3 调度与客户端账本

- **能交叠的故障。** `pick_op` 允许“控制面已分区时存储节点掉电”，反过来也允许。种子 `873541` 第 2 步切断 Leader 链路，第 16 步才掉电，中间没有修复网络。崩溃候选涵盖三个节点编号，但 `crash_node_power_loss` 只放下存储池、保存已同步的磁盘映像、提交成员状态。同编号的 Raft voter、其内存存储和 Raft 通信任务仍在运行。[调度守卫](../../engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs#L234)、[存储掉电](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L1974)
- **排除的时序。** 同时最多一台存储节点宕机、最多一个控制面分区。掉电后立即推进 8 秒并接管，重启把回填一并跑完。宕机时不提升租户、不迁移，也不会再崩一台。迁移要求候选已追平，五个阶段在一次调用中完成。矩阵没有独立的故障中强读、同批次重发、永久单盘损毁，也不会在 WAL 首盘落盘与备盘确认、配置提交与栅栏生效之间调度客户端。定向五步迁移另有阶段间前台写覆盖。[选择与恢复](../../engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs#L284)、[五步迁移](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L1947)、[定向交错写](../../engine/crates/hourwing-cluster/tests/openraft_cp_and_migration.rs#L767)
- **独立账本和核对范围。** 测试在写调用返回后，用客户端自己生成的 RouteKey、host、时间戳及浮点位模式记账。恢复后遍历 3 个 RouteKey，对 6 个候选 host 中有成功写入的每一个，逐个时间戳找相同值。这覆盖了全部已记录的正样本。空租户会整个跳过，也没有反向检查额外 host、重复点或额外时间戳。每步时间递增，难以触发同标签同时间冲突。夹具内的另一份精确 LWW 对照取数自实际分配器和被测写路径，且受本次查询水位限制。[写入账本](../../engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs#L250)、[最终读回](../../engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs#L468)、[夹具账本](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L1028)
- **误差如何计数。** 启动失败进入失败列表，执行、推进时钟、心跳、在线检查及最终恢复错误均令种子失败。读回错误归入违例，其他普通错误归入夹具错误，最终要求两者都为零。显式忽略的还有尝试触发选举的返回值（接着等待 Leader）、每种子关闭返回值，以及本地租约续发的返回值。操作在执行前计数，目录中没有候选时可以成功空转。失败种子上已经记下的样本仍进入总数。[执行及核账时刻](../../engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs#L432)、[归类与断言](../../engine/crates/hourwing-cluster/tests/g6_seed_matrix.rs#L529)、[心跳处理](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L595)

对 G6 的最低补证是把已复现的强读、重试、在途切换和未完成回填加入调度，在相关物理子步骤上核账。Inv2 的单故障保证还需模拟丢弃一个持久化映像，确认同一编号上控制面与存储一起退出后的结果。两盘永久同时损毁超出单故障零丢失承诺；这种情况可核验明确报缺口。真机冷读及恢复时限按设计由 G7 验收。

## 控制面请求及路由

| `CpRequest` | 前置条件、拒绝及状态发布 |
| --- | --- |
| `BootstrapCluster` | 检查 `k`、成员和部分 tablet 参数，逐项直接写目录。中途拒绝可保留部分状态，也允许再次初始化。见问题 9。[L469](../../engine/crates/hourwing-cluster/src/control_plane.rs#L469) |
| `SetNodeMembership` | 拒绝编号 0，再写节点健康状态并递增版本。可注册新节点。操作改变存储成员目录，不能模拟 voter 停机。[L504](../../engine/crates/hourwing-cluster/src/control_plane.rs#L504) |
| `EnsureRouteKey` | 解析名称，处理已有键、平台保留键与共享组 `k`，随后同时写双向映射及 placement。静态边界为 `next_scope_id.saturating_add(1)`，达到上限没有显式拒绝。[L512](../../engine/crates/hourwing-cluster/src/control_plane.rs#L512) |
| `RenameRouteKey` | 校验名称、保留命名空间、旧键存在及新键占用后一次更新双向映射。同名返回已有绑定。[L556](../../engine/crates/hourwing-cluster/src/control_plane.rs#L556) |
| `SetScopeQuota` | 检查 scope 存在后写配额，再增版本。这个处理器只验证目标身份。[L593](../../engine/crates/hourwing-cluster/src/control_plane.rs#L593) |
| `PromoteScopeToDedicated` | 验证共享来源、专属组、分区列表，在副本上构建路由表成功后发布。拒绝时业务目录完整，但同组同 tablet 的已有记录可被覆盖，见问题 8。夹具还会先在本地磁盘登记副本才提议升组，矩阵排除了离线中断该过程的时序。[L601](../../engine/crates/hourwing-cluster/src/control_plane.rs#L601)、[本地登记 L668](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L668) |
| `RegisterMigration` | 检查无现有迁移、两标志已追平、RF=2、源属于主备、目标非零且在主备外。它自动登记新目标，记录调用者给的切片水位。此处看不到目标的磁盘证明。[L656](../../engine/crates/hourwing-cluster/src/control_plane.rs#L656) |
| `CutoverMigration` | 对比 tablet 和迁移记录的起始任期，要求新任期大于 `allocated_epoch`。正常分配取旧高水位加一。公开方法的旧租约信息靠 Leader 内存，状态机也没有 Learner 到达切点的证明。见问题 4、5。[L709](../../engine/crates/hourwing-cluster/src/control_plane.rs#L709)、[公开方法](../../engine/crates/hourwing-cluster/src/control_plane.rs#L2028) |
| `CompleteMigrationReclaim` | 检查阶段、源节点、两个布尔标志及共享水位。共享水位在切换时已经取过与切点的最大值。可以通过两个未绑定到各自水位的标志放行，见问题 5。[L778](../../engine/crates/hourwing-cluster/src/control_plane.rs#L778) |
| `FailoverTablet` | 检查任期递增、主非零和主备不同，接受来自非原主备的新主。`Some(0)` 也不等于非零主，能走到登记新备的分支。非计划入口有静默期检查，成功提交与盘上栅栏安装分两阶段，见问题 6、7。[L814](../../engine/crates/hourwing-cluster/src/control_plane.rs#L814)、[公开方法](../../engine/crates/hourwing-cluster/src/control_plane.rs#L2128) |
| `RecordCoverageMilestone` | 旧任期被忽略；未来任期没有被拒，非成员也能先推高共享水位。`replica_node=None` 可同时更改双方标志，`fully_caught_up=false` 只更新待补区间，未将已为真的标志复位。见问题 5。[L894](../../engine/crates/hourwing-cluster/src/control_plane.rs#L894) |
| `RetireRetainedDonor` | 先查双覆盖、排除当前主备与迁移目标、确认 donor 存在才删除。拒绝在修改前完成。它继续依赖上一行的覆盖标志。突变 1、2 分别验证成员保护与覆盖保护。[L930](../../engine/crates/hourwing-cluster/src/control_plane.rs#L930) |

**少数派提交。** `propose` 先查近期多数联系，再调用 `raft.client_write`。目录只在 openraft 应用已提交条目时修改。保持注入时钟不动、让旧 Leader 刚取得一次多数联系再隔离，旧 Leader 在未恢复网络时无法向任一 voter 的已应用目录写入新键。现有定向用例也验证了超过选举超时后拒绝写。租约联系模拟通过读取网络连通状态和对端投票任期更新“最近联系”，没有模拟心跳包在途、乱序或单向延迟。Raft 写超时本身无法判定重新联网后的最终提交状态。[propose](../../engine/crates/hourwing-cluster/src/control_plane.rs#L1899)、[状态机应用](../../engine/crates/hourwing-cluster/src/control_plane.rs#L1396)、[联系时钟](../../engine/crates/hourwing-cluster/src/control_plane.rs#L1839)、[少数派对照](../../engine/crates/hourwing-cluster/tests/g6_review_regressions.rs#L413)

**路由刷新。** 仿真写入已知 RouteKey 使用缓存，完整迁移和接管辅助函数会刷新。HTTP 每次写获取快照，但 `refresh_snapshot` 即使发现版本低于缓存仍把本次 `snap` 返回给调用者。盘上任期栅栏已安装后，主写和备复制都校验旧任期，问题 6 的两个用例展示了切换前后的区别。普通 HTTP 测试和二进制默认使用本地控制面，问题 1 的复现显式通过 `open_with_control_plane` 绑定真正的 openraft。[仿真写入口](../../engine/crates/hourwing-cluster/src/sim_harness.rs#L720)、[HTTP 刷新](../../engine/crates/hourwing-cluster/src/runtime.rs#L1273)、[主写栅栏](../../engine/crates/hourwing-tablet-store/src/store_pool.rs#L1659)、[备复制栅栏](../../engine/crates/hourwing-tablet-store/src/store_pool.rs#L1758)、[二进制入口](../../engine/crates/hourwing/src/bin/hourwing_tablet_cluster.rs#L59)

## 复验条件

修复问题 1–8 后，在真实 openraft + HTTP、缓存路由和独立存储副本上重跑这 9 个失败用例，并保留三项通过的对照测试。G6-3 应能在故障中对比外部客户端账本、在第二次接管时捕获突变 5，且把长场景的夹具错误单列。G6-3 的官方千种子结果可以复现，建议将其十条不变量的覆盖结论退回待复核。当前仓库将 G6-2 记为 `self_tested`，本审查给出的独立结论是 `FAIL`。取得新提交的复验结果后，由负责人更新门禁登记。

本次用代码和自有回执形成判断后，再与实现者记录核对。原始千种子的 10,439 个确认及各类调度次数一致。实现者报告的长场景为 100 步，本次 200 步的 87 个夹具错误属于另一组执行条件。G6-1 的上游语料回放独立于此次 G6-2/G6-3 审查。[原有阶段进展](../evidence/2026-12-02-m1-g6-cluster-progress.md)
