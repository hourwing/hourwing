# 单实例 288 样本写入与导出对账

`reconcile.py` 在一个 Python 进程内向一个已启动的 Hourwing 测试实例串行写入。每次运行选择一个冻结输入。stable 含 8 个完整标签集，churn 含 12 个。每组有 36 个时刻，每个时刻 8 点，每点有 17 个标签。交接时已在合成响应上运行 6 项驱动回归，覆盖 ACK、超时、原始导出和异常输入。用真实数据库写入并读回这两组样本仍待执行。

## 输入与接口

| 文件 | SHA-256 |
|---|---|
| frozen/manifest.json | `985c68fae61c8a9d7a41006558c2be0d52b123abfad5130db3dfb99c030d0ba0` |
| frozen/stable.ndjson | `240a3c934e858598ddd374b3d13d02ab12b74d852b8a9f5d1645f6b70e3a9312` |
| frozen/churn.ndjson | `488f4c5589e70b00da8d01a33939ba8a2986a14e38f98981e349e04c430894fd` |
| normalize_export.py | `0f594d9619bf0ff4f44ce8b03746c99648400473cca119ffe092ff8468c6bde0` |

驱动启动时核验 manifest 与所选输入的哈希。在写入前生成整轮原始请求体，先保存 `requests.snappy` 和 `plan.json`。plan 记录输入哈希、端点、精确导出路径、每批对应的冻结行范围、夹具相对时刻、请求体字节范围和 SHA-256。回放按原顺序连续发送，每批仅一次。相对时刻用于定位输入，驱动不按十秒间隔模拟流量。

- 写入采用 Prometheus Remote Write 1.0 的 `POST /api/v1/write`，使用二进制 protobuf 和 raw Snappy literal block。浮点值直接取冻结的八字节位模式并转为线上的小端序。已核对基线 `96fa8af0ec986eaabfaef7640fcc5a2c46ef7ef7` 的字段及成功响应。[编码与解码](https://github.com/hourwing/hourwing/blob/96fa8af0ec986eaabfaef7640fcc5a2c46ef7ef7/engine/crates/cdb-remote/src/lib.rs#L253-L302) · [写入及持久化等待](https://github.com/hourwing/hourwing/blob/96fa8af0ec986eaabfaef7640fcc5a2c46ef7ef7/engine/crates/cardinaldb/src/http.rs#L245-L270)
- 导出使用 `GET /api/v1/export`，选择器为 `{__name__=~".+"}`，起止秒数为 `1795162160` 和 `1795162519.999`，两端包含。先用相同请求确认窗口内返回 HTTP 200 且正文为空，然后才发写请求。最终导出在 ACK 验证后单独获取。[导出实现](https://github.com/hourwing/hourwing/blob/96fa8af0ec986eaabfaef7640fcc5a2c46ef7ef7/engine/crates/cardinaldb/src/http.rs#L273-L324)
- 每批发送前将 `prepared` 写入并同步独立的客户端 `ack.ndjson`。收到空 HTTP 204 后才追加并同步 `acked`。超时或未知结果立即停止。账本须逐批匹配 36 个请求的序号、请求体 SHA、8 点计数及 204。失败尝试请保留原证据，用新空数据目录另行重跑。
- 最终 HTTP 状态、请求路径、正文长度和哈希保存在 `export.json`，原文在 `export.body`。正常响应由现有 `normalize_export.py` 转为 `observed.ndjson`。驱动按完整标签集合和整数毫秒匹配键，逐位比较有限 float64，分别计数缺失、多余、错位值和重复键。原始导出保留了诊断所需的标签与值。
- 只能显式填写带端口的 `http://127.0.0.1` 或 `http://[::1]`，直接连接，拒绝重定向。单个请求的总期限为 5 秒；写入固定上限为 36 批、288 点。单个写响应最多 4 KiB，导出最多 2 MiB，复用的归一化器最多解析 2048 个观察点以诊断额外样本。

## 下一轮命令

需要 Linux、已有的 Python 3.8+ 标准库、已有的文件，以及单独准备的回环测试实例。每组选一份新的空库，保证只有该驱动写入。驱动不启动 DB；所给端口仅为运行命令示例。运行时记录实际 Hourwing 构建提交及该实例的启动参数。先在夹具目录运行离线负例，再在一个专用实例上选一组运行。脚本从当前位置的同目录加载冻结文件和 normalizer。

```sh
python3 -B -m unittest -v reconcile_checks

# 在专用于 stable 的空实例已开始监听后运行，证据子目录必须尚不存在。
EVIDENCE=$(mktemp -d)
python3 -B reconcile.py --mode stable --endpoint http://127.0.0.1:19201 --out "$EVIDENCE/stable"
```

若要验 churn，先准备另一份空库，再单独运行。下面的端口须对应这份空库。

```sh
EVIDENCE=$(mktemp -d)
python3 -B reconcile.py --mode churn --endpoint http://127.0.0.1:19202 --out "$EVIDENCE/churn"
```

当驱动产出了 `observed.ndjson`，已有 Node 环境还可用原 oracle 独立复核并打印差异明细。例如 churn 使用 `node fixture.mjs compare churn "$EVIDENCE/churn/observed.ndjson"`。该命令只核对观察值；认定单实例成功应同时保留驱动退出码、账本和原始 HTTP 导出。

| 驱动退出码 | 判据 |
|---|---|
| 0 | 36 个有效写 ACK、覆盖 288 点，且四项导出差异均为 0 |
| 1 | 导出可解析，存在缺失、多余、错值或重复，详见 result.json |
| 2 | 参数、输入哈希、证据目录或本地文件操作失败 |
| 3 | 写入超时、HTTP 回执不合格或账本不完整 |
| 4 | 预检窗口已有内容，或预检/导出 HTTP、正文完整性、大小、格式不合格 |

离线负例覆盖端点和输入拒绝、零 ACK、只有一批 ACK 后丢回执、用重复回执凑数、36 次 204 后空导出、错误状态或非法正文，以及同键正负零、标签、时间戳和重复点。测试中的合成 HTTP 响应只用于判定驱动的退出行为。真库运行的验收范围是一台实例在指定时间窗内、带非空指标名的逻辑样本及其客户端写 ACK；崩溃恢复、物理重复、跨节点持久性、查询 p99 和大规模吞吐仍需各自实测。
