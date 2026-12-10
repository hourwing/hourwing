# M1-P1 千万序列分配器对照

Linux 的两个服务程序（`hourwing`、`hourwing-tablet-cluster`）和规模探针采用 jemalloc 作为默认分配器。通用服务的单机与集群模式运行在同一个可执行文件中，共享这个选择。两个相反运行顺序下，内存峰值都下降了至少 28%，末档吞吐和主查询 p99 的变化均在事先约定的范围内。主查询 p99 两轮都上升，第二轮距 5% 上限仅剩 0.110 个百分点。非 Linux 使用系统分配器。Linux 构建用 `--no-default-features` 可选择系统分配器。[首轮结果](m1-p1-allocator/system-first/comparison.json) · [反序独立结果](m1-p1-allocator/jemalloc-first/comparison.json)

| 事前选定的指标 | 首轮 system | 首轮 jemalloc | 变化 | 反序 system | 反序 jemalloc | 变化 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 采样 RSS 峰值（GiB） | 10.744 | 7.697 | −28.358% | 10.945 | 7.695 | −29.695% |
| 1,000 万档写入（样本/秒） | 820,321 | 828,387 | +0.983% | 872,307 | 845,059 | −3.124% |
| 三轮查询 p99 的中位数（ms） | 830.873 | 864.789 | +4.082% | 835.206 | 876.047 | +4.890% |
| churn 后查询 p99（ms，补充观察） | 891.163 | 855.127 | −4.044% | 855.245 | 877.931 | +2.653% |
| 历史标识冷回查 p99（ms，补充观察） | 10.986 | 15.534 | +41.395% | 16.034 | 15.034 | −6.241% |

同一固定 Linux 主机，系统分配器为 glibc。探针按 100、200、400、600、800、1,000 万活跃序列依次写入，用 16 个 tablet 和 4 个工作线程，之后做 6 轮 10% churn，主查询每轮 25 次、共 3 轮。每个进程的内存上限均为 12 GiB。首轮顺序为 system→jemalloc。独立复验按 jemalloc→system 重跑。主判据分别为采样 RSS 下降至少 25%、吞吐下降不超过 5%、p99 上升不超过 5%。两项补充延迟在两轮中的变化方向均相反，现有数据不足以归因于运行顺序。[运行参数与资源上限](m1-p1-allocator/jemalloc-first/run-jemalloc.json) · [原始规模探针](2026-12-02-m1-p1-linux-scale-probe.md)

两轮都使用固定机上已有的 `8912d49` 源码归档，归档 SHA-256 为 `a87f93b91a51b91564440ce0d53b25f5cc9daf74bf3b6c3526f4f12b5d04d615`。每轮在同一份锁文件下构建两种制品，并检查二进制符号。两组的新增依赖版本和包摘要相同。每轮负载分别运行，四份原件保留当时探针的 JSON 格式。[依赖与源码校验](m1-p1-allocator/jemalloc-first/prepare.json) · [首轮二进制指纹](m1-p1-allocator/system-first/binaries.sha256) · [反序 jemalloc 构建检查](m1-p1-allocator/jemalloc-first/build-jemalloc.json)

四个进程的单 tablet 查询与参考结果一致，全节点 64 组的最大相对误差为 4.086 × 10⁻¹³。每臂有 1,000 次冷恢复命中预期的 slot。旧报告的字段名是 `recovered_exact_series_id`，原探针实际只比较恢复来源与槽号，完整旧 ID 的逐位相等性超出了这四次测量的范围。[首轮 system 原件](m1-p1-allocator/system-first/receipts/system.json) · [首轮 jemalloc 原件](m1-p1-allocator/system-first/receipts/jemalloc.json) · [反序 system 原件](m1-p1-allocator/jemalloc-first/system-10m.raw.json) · [反序 jemalloc 原件](m1-p1-allocator/jemalloc-first/jemalloc-10m.raw.json)

## 复跑

在 Linux 的 `engine` 目录构建规模探针。每次都将构建结果复制到独立路径再启动，可避免第二次构建替换第一份程序。在集群服务包使用 `cargo build --release --locked -p hourwing --bin hourwing-tablet-cluster --no-default-features` 可切换到系统分配器。新探针的 JSON 会记录实际选择的分配器。

```sh
ab_bin=$(mktemp -d)
cargo build --release --locked -p hourwing-cluster --example m1_p1_scale_probe
cp target/release/examples/m1_p1_scale_probe "$ab_bin/hourwing-p1-jemalloc"
cargo build --release --locked -p hourwing-cluster --example m1_p1_scale_probe --no-default-features
cp target/release/examples/m1_p1_scale_probe "$ab_bin/hourwing-p1-system"
```

在同机相同的四个核上依次运行两个制品，分别通过 systemd 设置 `MemoryMax=12G`、`CPUWeight=50` 和 `IOWeight=50`，各写入独立回执。两份二进制使用相同参数 `--worker-threads 4 --max-active-series 10000000 --scale-points 1000000,2000000,4000000,6000000,8000000,10000000 --json-out <独立文件>`。门槛比较使用未舍入的小数。需要复算原件时，在反序证据目录执行 `python3 -B compare.py`，校验清单在该目录的上一级。[全部校验值](m1-p1-allocator/SHA256SUMS)
