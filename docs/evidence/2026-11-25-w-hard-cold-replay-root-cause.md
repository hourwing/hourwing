# 阶段一广州云机 W（`hw-s1-write-306b`）HARD 重启首次冷读退出根因核实

- **归档日期**：2026-11-30（依据 2026-11-25 原始收证与修复记录整理入仓，供跨会话与外部评审直接复核）
- **关联议题**：[REVIEW-PACKET-2026-11-30.md](../../../REVIEW-PACKET-2026-11-30.md) 发现 **F7**、[ROADMAP.md](../../ROADMAP.md) M1 开始条件 ②、[RESULTS-STAGE1-LINUX.md](../../engine/bench/RESULTS-STAGE1-LINUX.md) 第 1 段

## 1. 原始现象

2026-11-25 在广州云实例 `<cvm-instance-id>`（批次 `hw-s1-write-306b`，受测提交 `66eafd72d42401c375d70c5154710c8bf8b3efb8`，Linux ELF SHA-256 `1392fea5a5db382d2d2f396e3f621ed361b844aa5855db77b111c1e4dc0fe1f1`）执行单机真实 HARD 重启冷读验收：

1. 重启前客户端共写入 5 批获 HTTP 204 确认的浮点样本（合计 **40 个点**，第 6 批至多 8 点为在途），确认账本已离机封存。
2. 云机完成控制台级 HARD 重启、更换内核 `boot_id` 后，初代首冷收证脚本 `hard_witness.py`（schema 1）在**尚未启动 `hourwing` 打开数据目录之前**报错退出：
   `"error": "cold image did not contain the durable replacement and suffix"`。
3. 由于初代脚本在报错退出前未归档原始 `store/` 目录，而临时竞价实例随后按回收规则销毁，该次云机磁盘上的 40 个点无法事后补读，因此在 [RESULTS-STAGE1-LINUX.md](../../engine/bench/RESULTS-STAGE1-LINUX.md) 中如实披露为“首次冷读在发起查询前的 WAL 状态检查处退出，40 个已确认点的逐点恢复结果未知”。

## 2. 已查明的根因（测试夹具前置断言缺陷，非存储引擎丢数）

核查本地封存原件（`.hourwing/stage1-closeout-20261124/independent/w-306b-hard-cold-replay/original-hard-result.json` 与 `.hourwing/stage1-closeout-20261124/durability/HARD-COLD-REPLAY.md`）确认根因由两处初代夹具缺陷叠加造成：

1. **误把合法的后台 checkpoint WAL 段轮转判为冷盘异常**：在 `arm` 阶段写完 5 批样本、等待外部发出云 API 硬重启的窗口期内，`hourwing` 服务进程仍在线响应探活，期间后台合法触发了一次 `checkpoint` 并按协议将活跃 WAL 段从序列 1 轮转至序列 2、回收已落盘旧段。重启后，初代 `hard_witness.py` 死板要求磁盘上的 WAL 段文件名与 `arm` 瞬间完全相同，因而在启动 `hourwing` 恢复前直接退出。
2. **缺少开库前原盘封存步骤**：初代脚本未在预检前把 `store/` 打包到独立账本盘，导致预检误判后现场随临时云机释放而丢失。

## 3. 已落地的代码修复与本地复验证据

2026-11-25 当日已完成夹具修复并合入仓库 [tools/powerloss/cold_replay.py](../../tools/powerloss/cold_replay.py)（使用说明见 [engine/bench/powerloss/README.md](../../engine/bench/powerloss/README.md#首次冷读封存和离线重放)）：

1. **首次开库前强制封存原盘**：`cold_replay.py preserve` 在引擎触碰数据目录前，先将 `store/` 全部普通文件与目录打包为 `cold-store.tar.gz` 并写入逐文件 SHA-256 清单 `cold-disk.json`（拒绝符号链接、硬链接与捕获期变更）。
2. **布局观测与逐点恢复判定解耦**：schema 2 将 `arm` 与 `cold` 之间的 `MANIFEST` 及 WAL 段轮转单列为 `layout` 观测项，顶层 `passed` 与退出码严格由 **40 个已确认点的完整标签、毫秒时间戳及 IEEE-754 float64 位模式逐点比对**决定。
3. **正负对照实测结果**：
   - 使用同一冻结提交 `66eafd7` 在本地隔离环境复现“正常原布局”与“等待重启期间发生额外 checkpoint、WAL 轮转至序列 2”两种场景，首次冷读与离线重放均为 **40/40 按位吻合通过**；
   - 负对照（替换为 24 点短库、篡改单点位值、畸形 WAL、哈希不匹配）均被准确拦截判败；
   - 本地独立 Linux VZ 客体强制断电换 `boot_id` 首冷复验同样 **40/40 通过**（本地原件目录 `.hourwing/stage1-closeout-20261124/durability/mac-vz-cold-20261125-recovery.wzcKfm/`）。

## 4. 剩余待验证项

根因已查清、夹具已修复。根据 [集群架构决策 D10](../design-proposals/cluster-architecture-decisions.md#11-决策-d10验证方法)，不再为此单独申请临时云机；待 M1 收口阶段在获批的独立 Linux 云主机上运行真机门禁时，使用现行 `tools/powerloss/cold_replay.py` 补跑一次云盘真实 HARD 重启首冷验收并随仓提交轻量摘要即可。
