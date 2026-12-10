# M1-G6 的 HTTP 写确认与跨分片读水位

在 `0ae4718`，同一个 HTTP 写请求第一次收到 503 时，主盘已经写入序号 1，备盘仍为 0。原样重试会收到 204。主盘认出了原批次，直接跳过复制，又将自己的可见水位推进到 1。固定用例在进程内调用真实的 HTTP 处理器，使用两个独立的存储目录，把备盘置于不能接收复制的角色。修复后两次都收到 503，两盘的已提交水位都保持为 0。已双盘提交的同批请求仍能得到成功确认。[HTTP 双盘与租约测试](../../engine/crates/hourwing-cluster/src/runtime/http_write_lease_tests.rs)

在 `b783d08`，节点在碰 WAL 前为这次 HTTP 请求涉及的每个 tablet 取得当前主任期的租约，并在返回确认前核对剩余有效时间、角色和主备位置。租约续期保留已撤销的任期。读返回和写确认也遵守原请求拿到的截止时间。RF=1、RF=2 的稳定写入用例核对了控制面已提交的变更计数。[HTTP 入口](../../engine/crates/hourwing-cluster/src/runtime.rs) · [租约契约](../../engine/crates/hourwing-tablet-contract/src/lease.rs)

第一版测试把两次重试间隔设成 1,000 秒，超过了重试表的 600 秒有效期，第二次写因此合法地获得序号 2。改为 10 秒后，原租约已经到期，重试表仍能识别同一批次。回执分别记录旧测试的失败、订正后的 9 项通过和双盘问题的单项失败。[定向结果与完整运行日志的 SHA-256](m1-g6-p0b-2026-12-02/directed.json)

## 数据和水位如何核对

| 性质 | 受检位置与旧覆盖 | 新的独立观察 |
| --- | --- | --- |
| Inv2 确认时的双盘持久性 | 模拟器在收到备盘日志回执后推进提交水位，每步检查确认的序号在幸存盘中仍有覆盖。之前 HTTP 重试没有同样的双盘确认门槛。 | 对每次新确认，从两块盘分别读取持久和提交水位、去重键、请求摘要、原回执与实际样本。换备回填、冷启两块盘并使去重表过期后，按客户端保存的时间戳、值和写入顺序逐盘比对。另用前述 HTTP 重试检查主盘单独持有的记录。 |
| Inv5 成功读必须完整 | 原单 tablet 读已按来源序号对账并核对缺口。仅比较本次读取水位以内的数据会漏过“第一次读本身已经落后于客户端写确认”。 | 完整写请求返回后，按租户、组与 tablet 保存客户端的确认序号。每个实际读到的水位须覆盖该分量。即使窗口为空也检查。另按客户端写入核对同刻后写覆盖、升组时间两侧的范围与即时查询，以及未补的历史缺口。 |
| Inv9 连续成功读的顺序 | 原实现只在一个 tablet 时比较，按租户记一个值。多个分片中较快的一个能够掩盖另一个的倒退。 | 在 `fd32152`，范围读、升组前后拼接的即时读和矩阵的强读共用成功响应水位。键是租户、组与 tablet。先核对所有实际完成的分量，再一次性记账。固定用例用两个组、每组两个 tablet，交叉主读、备读和即时读，并验证失败请求没有抬高任何分量。 |

Inv2 的定向盘检使用浮点样本与相同标签，序列标识、定义和其他样本类型仍由各自的存储与回放测试覆盖。Inv9 观察的是模拟客户端实际收到的分片响应。TLA+ 小模型按单 tablet 检查水位。[正常读写路径](../../engine/crates/hourwing-cluster/src/sim_harness.rs) · [客户端对账用例](../../engine/crates/hourwing-cluster/tests/client_invariants/mod.rs) · [有界模型](../../specs/tla/PacificATablet.tla)

## 本地复跑

从 `engine` 目录运行。原版 HTTP 的 6 个用例失败。正常读入口的 6 个固定用例原先 3 个失败，另 3 个数据对照通过。最终 10 个 HTTP 用例、6 个读写对照、12 个原独审用例、10 个迁移用例和 4 个分布式 HTTP 用例均通过。全工作区 651 项通过，6 项忽略。[逐项结果](m1-g6-p0b-2026-12-02/directed.json)

```sh
cargo test --release --locked -p hourwing-cluster --lib http_write_lease_tests -- --test-threads=1
cargo test --release --locked -p hourwing-cluster --test g6_seed_matrix 'client_invariants::' -- --test-threads=1
cargo test --release --locked -p hourwing-cluster --test g6_review_regressions --test openraft_cp_and_migration --test distributed_http_and_pushdown
```
