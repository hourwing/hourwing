# M1-P1 分配器构建和冷恢复身份

千万序列的内存和延迟来自固定 Linux 主机的四次测量。新版的小规模探针另查每条历史序列的完整编号。编号分成槽号和槽内序号，同一槽能容纳多条序列。[固定机两种运行顺序](2026-12-02-m1-p1-allocator.md)

## Mac 实跑

使用 Rust 1.88.0，在 `0f23097b90ac400d1433d266c20af765e2b2d03c` 的干净归档上应用 8 文件补丁。全部引擎文件、仓库检查入口与 CI 工作流共 415 项，其内容和执行位与集成工作树一致。旧探针给同槽的两个编号 `1970324836974603`、`1970324836974604` 计了 1 次完整恢复。新版的具名测试用真实写入、驱逐和冷恢复检查两个同槽编号。预期编号不同时，完整匹配计数为 0，预期编号相同时为 1。[旧数值回执](m1-p1-allocator-builds/mac/old-slot.json) · [运行和输入指纹](m1-p1-allocator-builds/mac/checks.json)

默认构建及关闭默认 feature 的构建都生成了两个服务和探针，在 Mac 上都选择系统分配器。每次从 512 增长到 2,048 条活跃序列，经三轮各 50% 的替换，从 1,000 条历史序列逐条取回首次写入时的完整编号。两臂都是 1,000/1,000。跨窗口样本 gid 2049 在默认臂取回首次记录的编号 `316096398846066690`。格式、关闭 feature 的两个包的全目标 Clippy、默认 feature 的全仓 Clippy 和全仓测试均通过。普通工作区 709 项通过、6 项忽略、0 项失败，计 68 个测试目标。[默认臂原件](m1-p1-allocator-builds/mac/default-probe.json) · [关闭 feature 原件](m1-p1-allocator-builds/mac/no-default-probe.json) · [文件校验值](m1-p1-allocator-builds/mac/SHA256SUMS)

在 `engine` 中用 `cargo test --locked -p hourwing-cluster --example m1_p1_scale_probe` 重跑两个具名测试。构建探针后，执行下面的命令可重跑 Mac 的正常负载。在 Linux 用同一组构建开关选用 jemalloc 或系统分配器。CI 的小规模负载取 4,096 条活跃序列，并检查两个服务及探针的 release 符号。

```sh
cargo build --locked -p hourwing-cluster --example m1_p1_scale_probe
target/debug/examples/m1_p1_scale_probe --worker-threads 2 --max-active-series 2048 --scale-points 512,2048 --churn-windows 3 --churn-rate 0.5 --query-rounds 1 --query-iters-per-round 3 --no-auto-2m --json-out mac-default.json
cargo build --locked -p hourwing-cluster --example m1_p1_scale_probe --no-default-features
target/debug/examples/m1_p1_scale_probe --worker-threads 2 --max-active-series 2048 --scale-points 512,2048 --churn-windows 3 --churn-rate 0.5 --query-rounds 1 --query-iters-per-round 3 --no-auto-2m --json-out mac-no-default.json
```
