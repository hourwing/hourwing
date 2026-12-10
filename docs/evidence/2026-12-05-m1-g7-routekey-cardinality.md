# M1-G7 RouteKey 写入基数配额（R-01，2026-12-05）

三个真实产品进程的 HTTP 写入口现可分别返回 `active_series` 和 `new_series_rate` 两类 429。配额由持有 tablet 租约并负责分配序列的主副本判断。经不同入口写同一主副本时使用相同的 RouteKey 和租户额度。两个 tablet 落在同一主副本时也共享额度。

## 计数口径

- 新序列以主副本实际分配的存储身份为单位。组内先检查各个子批的预留，再按主 WAL 的新持久回执结算。同组或跨入口的重复身份只扣一次。主副本已落盘时，备副本 RPC 失败也保留这笔额度，原样重试仍走既有副本确认路径。
- 活跃序列使用最新样本时间加两小时，向上取整到分钟。超过窗口的历史回填只占用新序列额度。已知序列重新进入窗口时占用一个活跃名额。维护循环和写入准入都会清理到期统计。重启从本地主副本的持久文件与 WAL 重建活跃统计，新序列令牌从空桶开始补充。
- 配额按各存储主副本计量。一个跨主副本请求可以先提交其中一些子批，再因另一个子批超限返回 429。原样重试复用已持久的回执。配置通过三节点 manifest 上的 `cardinality_quotas` 提供。[配置说明](../../engine/README.md#three-process-tablet-regression)

## 固定机验证

Linux 基准宿主机，Linux x86-64、4 vCPU、约 15.1 GiB 内存、ext4 数据盘、Rust 1.88.0，使用同一构建槽串行。受测提交 `144fd4eed659cd86690aa6fa7ab8c124564079b5`，Git tree `515c08b88c6bd6eb91feda39818130472215d9fe`。正常产品写入仍须主、备双副本持久确认。

- `bash tools/check.sh` 通过 rustfmt、Clippy 和全工作区测试，70 个测试目标合计 **786 通过、0 失败、7 忽略**。日志 SHA-256 `903c9c4465e50b11ceb8dc52076a5eb48cb98568c7061030bc73b7c26f194c52`。
- `tablet_product_cardinality_quotas_follow_the_primary` 覆盖两类 429、跨入口写入、同一主副本跨 tablet 的并发预留、不同租户同时写入、重复标签、新序列与旧序列重新活跃的区别、同租户子键合计、检查点后从原盘恢复配额。主写单测还覆盖备副本回复丢失后的额度保留。

### 同一主节点的隔离小测

独立会话 `01a24234-1ff4-7663-99dc-ce1709755d68` 复跑定向产品测试并构建 release。三个真实 HTTP/TCP 进程共用 3 vCPU 限额。A 在节点 1 的 tablet 25 反复尝试激活一个旧序列，B 在同一节点的 tablet 28 写入已有序列。两路请求轮转全部入口。每对中 B 在两种条件下各写 120 次，A 的拒绝请求在施压窗内串行发送，请求间隔 10 ms 加上响应时间。

| 配对 | B 单独写入 p99 | A 受限时 B p99 | A 的 429 |
| ---: | ---: | ---: | ---: |
| 1 | 12.404 ms | 11.669 ms | 42 |
| 2 | 9.416 ms | 9.577 ms | 42 |
| 3 | 9.637 ms | 9.905 ms | 43 |
| 中位数 | 9.637 ms | 9.905 ms | |

B 的 720 次计时写入全部为 HTTP 204。A 的 127 次写入全部因活跃序列超限返回 429，A 的 tablet 在计时窗内无 WAL 水位增量。B 的中位 p99 增加约 0.27 ms（2.77%）。这轮负载用于验证配额隔离，G7-7 的十倍租户负载对照待验收。

实际执行的定向命令和探针如下。探针的仓内复跑路径见 [产品路径夹具](../../bench/product-path/README.md)。

```sh
cargo test --locked -p hourwing --test tablet_product tablet_product_cardinality_quotas_follow_the_primary -- --nocapture
cargo build --release --locked -p hourwing --bin hourwing
```

在产品仓根目录，通过固定机单槽执行同主节点探针，指定受测二进制和新的输出目录。

```sh
python3 -B bench/product-path/observe-isolation.py "$HOURWING_BINARY" "$ISOLATION_OUTPUT"
```

固定机原件保存在 `git-main/runs/`。全仓检查为 `r01-routekey.GH3Qlh4o`，首轮独立复跑为 `r01-independent.BjX5HBVA`，同一主节点补测为 `r01-same-primary.cyzCzqxn`。后者的回执 SHA-256 为 `996f72ba4770992414916047b57fa5c50d5328a6db6f63b8679347cb4ea8206e`，25 份选定原件的清单 SHA-256 为 `a115fe552730b62a14528095256b467eacdb6bada7e2cd03a5d76bb23a1f7ee8`。
