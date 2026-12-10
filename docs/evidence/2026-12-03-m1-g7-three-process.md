# M1-G7 三进程产品前置验收

## 结论

2026-12-03，M1-G7 三进程前置独立验收通过。产品代码为 `36b44a97a67bfdf9a9a571c7c46d4f95685c0bd4`，最终验收提交为 `a60697c0db743bdbcc2bea06b21c5a4b75a94460`，Git 树为 `6fbc69f883be6d386f94857290a563faacf73404`。实现和验收使用不同会话，两者的实际模型均为 `gpt-6.2-sol`，Mac 编译与测试串行。 [Linux CI 47119311300](https://github.com/hourwing/hourwing/actions/runs/47119311300)

三个 `hourwing` 进程各自打开一个 Tablet 存储池和一个 Raft 投票成员，在回环 TCP 上运行数据与控制面 RPC。 [启动与复跑](../../engine/README.md#three-process-tablet-regression)

## 独立验收

- 正常 `hourwing` 从三个空目录启动。系统打开文件记录核对了三个 PID、各自的 HTTP 和 RPC 监听端口及各自持有的锁和 WAL。跨入口写查覆盖 Tablet 10、20，聚合返回 `49`，stale marker 生效后返回 `7`。从原始 WAL 逐批核对了七批双副本样本的 CRC32C、浮点位模式和提交水位。
- 强杀节点 1 后，新 Leader 进入任期 2。幸存节点上仍有双副本的 Tablet 继续读写，查询返回 `22`。缺备写入与缺覆盖查询均返回 `503`。
- 节点 1 用原身份、原目录重启，Raft 应用索引从 40 追到 83，三节点索引为 79 的快照逐字节一致。恢复后跨入口先读到 `49`，新写后读到 `66`。错身份打开原盘被拒，原盘六个文件的摘要一致。另用保留盘副本从节点 1、2 各发一笔，均返回 `204`，对端各读到 `13`、`17`。
- 初次 Linux CI 在查询租约就绪前读到 `503`，失败发生在测试启动判据。修补后的测试先从实际查询入口等到 `200` 空向量，再进行写入。收到 `204` 后，首笔业务查询须一次返回正确结果。独立复验在就绪前实测同一条租约 `503` 七次，默认三进程用例通过。 [初次 Linux CI 47113885207](https://github.com/hourwing/hourwing/actions/runs/47113885207)
- 最终独立运行 `CARGO_BUILD_JOBS=1 bash tools/check.sh`。格式检查和 Clippy 通过，733 项通过、0 失败、6 忽略。Linux 默认检查也执行三进程用例。

## 原始回执

- 首轮独立验收 `.hourwing-scratch/m1-g7-three-process-independent-bf7b2c0/evidence/`，98 个文件清单 SHA-256 为 `885655e085d42666fe1d853693f2683d766b68aaff7f1edfd21fa1c522ffb888`。进程、Raft 与 WAL 核账 `audit.json` SHA-256 为 `364806ee7cdee3ca941f4e564247482186dc9c25dd2101ccc56bb4920f32f346`。
- 最终测试修补独立复验 `.hourwing-scratch/m1-g7-three-process-independent-6fbc69f/`，清单 SHA-256 为 `f97a27aa8d5ae066fbdd9a9d31d27a73256e1757b6799a31bb1118e892f5dd3d`。
- 原盘重启当时的系统打开文件记录只捕获到新 PID。完整的监听与文件描述符记录来自初启与保留盘副本补测，原盘恢复结论由磁盘字节、身份和业务读写核对。

## 当前范围

当前运行方式为静态 Tablet 放置。停一个进程时，仍有主备双副本的 Tablet 继续读写。其他请求按覆盖与双盘确认要求失败。自动副本换机、独立物理机断电和千万序列对照留在 M1-G7 正式验收。
