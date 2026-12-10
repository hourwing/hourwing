# 阶段一单机 Linux 基准复验

本目录保存广州正式测量使用的脚本原包和工作负载。包内的 `bundle.json` 记录每个脚本的 SHA-256，以及原生基准代码的 Git 提交 `e957cf5d1d2f25ed3f96f38cea1721074bb1804f`。以下命令从仓库的 `engine/` 目录执行。

| 工作负载 | 测量内容 |
|---|---|
| W | 25 万序列 × 80 点、100 万序列 × 40 点、25 万序列 × 1,440 点，在 8、16、32、64 路并发各测三对。另有空接收端、同步写盘和 VM 参数对照，共 58 个作业。 |
| M | 10 万、25 万、100 万活跃序列各测三对。每个引擎每轮发送 1,800 秒，用实际发送窗口后半段的进程 RSS 计算每条活跃序列的内存。 |
| MR | 原 M 中断后在另一对同规格机器上补测 25 万和 100 万两档。沿用原 M 的引擎、输入参数和采样方法，每档 C32 各三对。10 万档采用原 M 已封存的三对。 |
| MR2 | 补测 25 万和 100 万两档，沿用 MR 的工作负载、两端数据库和 RSS 判据。新发送器在计时前预读第一段输入。每端开测前先以正式速率向本机接收器发送 64 个请求。 |
| F（优化版待测） | 对候选 `5d67fbf` 重跑 W 写入、占盘和 M 三档内存。工作负载与冻结版一致，脚本原包、发送器版本和双机运行命令见[优化版复验说明](f-sender/README.md)。 |

F 计划中的 Linux x86-64 Hourwing SHA-256 为 `548b06d1c9bbf05effc9ef9f2f60a20b7534734bb705d727816b5eae54873e72`，VictoriaMetrics v1.155.0 为 `aca3c49816db88c0e48012772fcf2a94eb66aaccd925b35d397b8b6f7f40fb43`。两端共用发送器 `8648c0b`，其 ELF 指纹在复验说明中。当前已核对本地计划和工件，正式结果待广州同版测量。

稳定与高换新试跑使用固定的活跃槽数、写入节拍及种子。可从原始输入重跑数据库，再按标签、时间戳和值复核在线和正常重启后的数据。[Mac 回环试跑](churn-macos/README.md) · [Linux 12,000 槽](churn-macos/README.md#linux-36-帧复验) · [Linux 100,000 槽](churn-macos/README.md#linux-100000-槽复验)

## 核对文件和作业清单

在装有 Python 3.11 或更新版本的 Linux 上执行。要查看矩阵，只需解包并运行 `plan`。

```sh
REPLAY_KIT="$PWD/bench/stage1-replay"
(cd "$REPLAY_KIT" && sha256sum -c SHA256SUMS)
RUNNER_DIR=$(mktemp -d)
tar -xzf "$REPLAY_KIT/stage1-guest.tar.gz" -C "$RUNNER_DIR"
M_RUNNER_DIR="$RUNNER_DIR"
for lane in w m mr; do
  python3 -B "$RUNNER_DIR/guest.py" plan --workload-json "$REPLAY_KIT/workload-$lane.json"
done
```

## 复跑一批

正式对照使用两台独立的 Ubuntu 24.04 amd64 主机。数据库机有 4 核、16 GiB 内存和专用 ext4 SSD，负载机有 8 核、32 GiB 内存。两端通过私网通信，关闭 swap 并采集换页计数。W 需要数据库盘约 46 GiB、负载文件目录约 22 GiB 的可用空间。`check` 会核对挂载点、剩余空间、二进制及负载机连接。[双机环境配置](../README.md#formal-linux-g2)

把受测引擎、固定负载生成器和 VictoriaMetrics v1.155.0 分别装为 `hourwing`、`hourwing-loadgen` 和 `victoria-metrics-prod`。两台机器上的负载生成器使用相同文件和绝对路径。下表列出复跑命令需要的环境变量。

| 变量 | 含义 |
|---|---|
| `CANDIDATE`、`HOURWING_SHA`、`LOADGEN_SHA`、`VM_SHA` | 所选批次的完整引擎提交及三份 ELF 的 SHA-256。使用报告中的指纹可核对同版复验。使用自建二进制时记录实际指纹。 |
| `BENCH_MOUNT`、`BENCH_BIN_DIR` | 数据库机上的专用测试盘挂载点和二进制目录，均用绝对路径。 |
| `DB_PRIVATE_IP`、`LOAD_SSH_TARGET`、`BENCH_SSH_KEY` | 数据库机私网 IPv4、负载机的 `用户@私网地址` 和专用 SSH 私钥的本地路径。 |
| `LOAD_DATA_DIR` | 负载机上由该 SSH 用户拥有的空白数据目录。 |
| `GENERATION`、`WORKLOAD_END` | 本批的唯一代号和测量结束的 Unix 秒时间戳。为随后收取原件预留时间。 |
| `OUTPUT_ARCHIVE` | 存放收证归档的新文件绝对路径，位于测试盘之外。 |

```sh
lane=w
workload="$REPLAY_KIT/workload-$lane.json"
workload_sha=$(sha256sum "$workload" | cut -d ' ' -f1)
run_bench() {
  python3 -uB "$RUNNER_DIR/guest.py" "$1" \
    --workload-json "$workload" --workload-sha256 "$workload_sha" \
    --generation "$GENERATION" --mount "$BENCH_MOUNT" --db-bind "$DB_PRIVATE_IP" \
    --peer "$LOAD_SSH_TARGET" --ssh-key "$BENCH_SSH_KEY" --peer-datasets "$LOAD_DATA_DIR" \
    --bench-binary-dir "$BENCH_BIN_DIR" --candidate-rev "$CANDIDATE" \
    --hourwing-sha256 "$HOURWING_SHA" --loadgen-sha256 "$LOADGEN_SHA" --vm-sha256 "$VM_SHA" \
    --deadline-epoch "$WORKLOAD_END"
}
run_bench check && run_bench run
python3 -B "$RUNNER_DIR/guest.py" collect --mount "$BENCH_MOUNT" \
  --generation "$GENERATION" --out "$OUTPUT_ARCHIVE"
python3 -B "$RUNNER_DIR/guest.py" report --mount "$BENCH_MOUNT" --generation "$GENERATION"
```

复跑全部三档内存用 `lane=m`。只复跑 25 万和 100 万两档用 `lane=mr`。每次使用新的代号、输出文件和截止时间。复算已有批次时，将 `EVIDENCE` 指向含 `binding.json`、`attempts/`、`datasets/` 的解包目录。

```sh
python3 -B "$RUNNER_DIR/guest.py" report --evidence "$EVIDENCE"
```

### MR2 补测

原 MR 首对中，Hourwing 的预读游标落后一次。这一对已剔除。MR2 将两台机上的发送器更新为提交 `8648c0bf7197b0bc748a6fea8354b0665856c634` 的 `hourwing-loadgen`。数据库仍使用冻结版 `66eafd72d42401c375d70c5154710c8bf8b3efb8` 和 VictoriaMetrics v1.155.0。两边都要全量预载并校验输入。初次发送存在缺页的请求数、初次发送时的缺页数、预读落后次数均须为零。先解出该批使用的脚本。

```sh
(cd "$REPLAY_KIT/mr2" && sha256sum -c SHA256SUMS)
MR2_RUNNER_DIR=$(mktemp -d)
tar -xzf "$REPLAY_KIT/mr2/stage1-guest.tar.gz" -C "$MR2_RUNNER_DIR"
python3 -B "$MR2_RUNNER_DIR/guest.py" plan --workload-json "$REPLAY_KIT/workload-mr.json"
```

按上文“复跑一批”执行，设置 `RUNNER_DIR="$MR2_RUNNER_DIR"` 和 `lane=mr`，将 `LOADGEN_SHA` 设为两台机上已核对的新版 ELF 指纹。两档各跑三对。每臂独立验证预演和正式输入的初始触页数，整批最多在同一对机器上重试一个完整配对。归档中的 `rss-retry-ledger.json` 记录重试占用，`attempts/*/attempt.json` 标明每一对的结果。

### 从原始采样复算每条序列的内存

将 `M_EVIDENCE` 和 `MR2_EVIDENCE` 分别指向原 M 与 MR2 解包后含 `binding.json` 的目录。每档收齐三对即可复算。以下命令只读取本地文件。

```sh
python3 -IB "$REPLAY_KIT/rss_pairs.py" --runner-dir "$M_RUNNER_DIR" "$M_EVIDENCE" s100000-r120
python3 -IB "$REPLAY_KIT/rss_pairs.py" --runner-dir "$MR2_RUNNER_DIR" "$MR2_EVIDENCE" s250000-r120 s1000000-r120
```

每个归档的 `binding.json` 会校验它所用的脚本包。原 MR 归档保留首对失败原件，能够复查剔除原因。

每档用同一批分配的三个完整配对。工具核对封存文件、输入和两端的可执行文件，再从各轮 `memory.csv` 取实际发送窗口后半段的 RSS 中位数。KiB 乘以 1,024，再除以当轮数据库实测的活跃序列数，最后取三轮中位数。输出保留舍入前的每轮字节数、分母、采样数和文件 SHA-256，可直接对照报告里的两位小数。

吞吐以客户端收到确认的样本数计算。Hourwing 在 WAL 同步后确认，VictoriaMetrics 默认在内存接纳后确认。整库占盘在运行中、正常停机、重启就绪后分别采集，VM 的强制合并读数在重启读回之后采集。掉电验证使用独立的客户端确认账本。[掉电与冷读复验](../powerloss/README.md)
