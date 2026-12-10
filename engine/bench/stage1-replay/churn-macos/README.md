# 回环稳定与高换新小样

本目录提供 Mac 12,000 槽、Linux 12,000 槽和 [Linux 100,000 槽](#linux-100000-槽复验)的稳定与高换新复验。各组中两款数据库接收相同的 Remote Write 请求。

## Mac 132 帧复验

在 Apple Silicon Mac 上，用回环地址和每个单元独立的新库运行 Hourwing 与 VictoriaMetrics 单机版。两种输入都使用 12,000 个活跃槽、每秒 1,000 点和固定种子 `66000425`。每个槽每 12 秒上报一次。12 秒预热后测量 120 秒。稳定组复用原来的 12,000 条序列，高换新组每秒为当秒上报的 1,000 个槽换成新序列，只改变等长的 `cycle_id`。输入包含每个槽相同的时间戳和值，两组的每帧字节数相同。

每轮包含两个引擎各自的一对稳定和高换新单元，三轮串行执行。第 1、3 轮的顺序是 Hourwing 稳定、高换新，再到 VM 高换新、稳定。第 2 轮按相反顺序。每单元发送 132 帧、132,000 点，测量窗口发送 120,000 点。12 个单元的计划发送时长合计 26 分 24 秒，另计启动、读回、重开和审核。这是固定上报率的小样。阶段一正式 Linux W/M 测量见[上级目录](../README.md)。

## 准备和预检

需要原生 arm64 的 Python 3.11 或更新版本、已装好的 Rust/Cargo 1.88.0 及本地 Cargo 依赖缓存。Git 检出须包含冻结提交 `66eafd72d42401c375d70c5154710c8bf8b3efb8`。准备本地 VictoriaMetrics v1.155.0 Darwin arm64 可执行文件，验收使用的指纹见[输入清单](accepted-inputs.json)。构建和跑测使用本机其他计时作业共用的锁。广州验收期间的 Mac 试跑留下约 277 MiB 的 Cargo 构建目录和 189 MiB 的实测原件。安排磁盘空间时另计源码、依赖缓存和编译临时文件。计时期间保持 Mac 唤醒，错开其他重型作业。

从干净检出内运行。将示例中的 VM 和锁路径设成自己的本地路径，输出新建在检出之外。

```sh
REPO=$(git rev-parse --show-toplevel)
KIT="$REPO/engine/bench/stage1-replay/churn-macos"
VM_BIN="$HOME/bin/victoria-metrics-prod"
MAC_TIMING_LOCK="${TMPDIR:-/tmp}/hourwing-mac-timing.lock"
RUN_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/hourwing-churn.XXXXXX")

python3 -B "$KIT/matrix.py" preflight
python3 -B "$KIT/build_release.py" --repo "$REPO" \
  --out "$RUN_ROOT/build" --lock-file "$MAC_TIMING_LOCK"
python3 -B "$KIT/matrix.py" preflight --build "$RUN_ROOT/build/build.json" \
  --vm "$VM_BIN" --out "$RUN_ROOT/replay"
```

第一条预检只生成两种输入并核对验收指纹，几秒内完成，无需二进制或数据库。它比对完整 wire、前 36 帧、逐帧 TSV 和逐点摘要，并检查两组逻辑输入一致。构建脚本校验冻结源码归档与 `Cargo.lock`，离线构建 release，将实际可执行文件 SHA-256 写入 `build/build.json`，编译日志在 `build/build.log`。如果已有冻结构建回执，可直接用其本地路径传给 `--build`。二进制移动过时可加 `--hourwing`，脚本仍会对照回执 SHA-256。带 `--out` 的预检检查目标路径和余量，带 `--build`、`--vm` 的预检同时检查两份二进制。

## 启动

```sh
set -o pipefail
python3 -uB "$KIT/matrix.py" run --build "$RUN_ROOT/build/build.json" \
  --vm "$VM_BIN" --out "$RUN_ROOT/replay" --lock-file "$MAC_TIMING_LOCK" \
  2>&1 | tee "$RUN_ROOT/controller.log"
```

`replay/` 必须是新路径。控制台记录每个单元的开始和结束，`plan.json` 记录构建与输入指纹，`progress.json` 记录已完成单元，`done.json` 和 `audit.json` 记录整轮状态和审计。每个 `round-*` 目录有独立的 `store/`、`server.log`、`reopen.log`、监听回执、`input-sha256.tsv`、逐请求 `writes.ndjson`、`result.json`，以及即时和重开读回的 `live.ndjson.gz` 与 `reopen.ndjson.gz`。运行生成的日志、库和二进制留在本地输出目录。

## 复核已有原件

把路径指向包含矩阵 `plan.json` 和 12 个 `round-*` 目录的原件根目录。审计只读原件，把结果写到标准输出，进度写到标准错误。

```sh
python3 -B "$KIT/matrix.py" audit "$RUN_ROOT/replay" > "$RUN_ROOT/recomputed-audit.json"
```

审计逐请求核对输入哈希、发送节拍和 HTTP 204 确认，按完整标签集、时间戳和值的浮点位重算读回结果，并列出即时读回缺点的逻辑秒。验收原件的 12 个单元共确认 1,584,000 点，干净停机重开后全部读回。Hourwing 即时读回完整；VM 的每个单元即时读回末两帧各缺 1,000 点，重开后补齐。该观察单独记录，审计仍要求重开后逐点一致。

新运行的矩阵计划用 `cpu_evidence_schema` 标记格式，并绑定当前 pilot、audit 和输入清单的 SHA-256。每个单元记录当次主机的 `mach_timebase`、逐请求用户态和内核态 CPU tick，以及测量窗首尾的原始 tick。单元和审计用 tick 增量乘 `numer/denom` 得到纳秒，再换算成 CPU 秒。审计核对指纹和记录的秒数，并用复算值生成组中位数和配对百分比。

`accepted-inputs.json` 的源码指纹保留了旧验收版本。旧原件可沿用同一条审计命令，写入和读回仍逐点复核。旧采集器保存的是 tick 数除以 `10^9`，没有记录原主机的时间基准。审计在 `server_cpu` 中保留该值和原单位，`measured_server_cpu_s` 及受影响的组 CPU 中位数输出 `null`，相关 CPU 配对百分比省略。

## Linux 36 帧复验

使用 Python 3.11 或更新版本、能运行 Linux x86-64 ELF 的本地环境和两份现成可执行文件。入口在创建输出和启动数据库前核对两份 ELF 的 SHA-256。Hourwing 为冻结 `66eafd72d42401c375d70c5154710c8bf8b3efb8`，VictoriaMetrics 为 v1.155.0。具体指纹及输入指纹可用无参数 `preflight` 和下表核对。

| 本地可执行文件 | 冻结 SHA-256 |
| --- | --- |
| `HOURWING_ELF` | `1392fea5a5db382d2d2f396e3f621ed361b844aa5855db77b111c1e4dc0fe1f1` |
| `VM_ELF` | `aca3c49816db88c0e48012772fcf2a94eb66aaccd925b35d397b8b6f7f40fb43` |

每格取同一冻结负载的前 36 帧。12,000 槽、每秒 1,000 点、seed `66000425`。先预热 12 秒，再测量 24 秒，每格确认 36,000 点。一次运行默认按 Hourwing→VM 的稳定对和 VM→Hourwing 的高换新对执行，约 144 秒，另计启动、读回和核对。加 `--rounds 3` 可复验原试跑的 12 格交错顺序。

```sh
KIT="$(git rev-parse --show-toplevel)/engine/bench/stage1-replay/churn-macos"
RUN_ROOT=$(mktemp -d)
python3 -B "$KIT/linux.py" preflight --hourwing "$HOURWING_ELF" --vm "$VM_ELF"
python3 -uB "$KIT/linux.py" run --hourwing "$HOURWING_ELF" --vm "$VM_ELF" --out "$RUN_ROOT/replay"
python3 -B "$KIT/linux.py" audit "$RUN_ROOT/replay"
```

`--out` 是新目录。每格独立启动新库，监听地址固定为回环。输出包括矩阵 `plan.json` 和 `audit.json`，以及每格 `store/`、逐帧指纹、ACK 账本、服务日志、即时与重开导出。正常停机重开后按标签集、时间戳及浮点值位逐点比较。VM 即时可见数量单列。进程 CPU 使用 `/proc/<pid>/stat` 的用户态和内核态 tick 增量，RSS 使用页面计数，两个单位都由本机 `sysconf` 与 `getconf` 交叉核对。审计用记录的时基重算，并检查同一进程起始 tick 与样本时间顺序。

广州试跑的发送端和服务端共享 1.5 核 cgroup，测得的绝对值受该环境约束。上述入口以本地回环小样复验，运行时的 CPU 配额和宿主条件由调用方提供。

对已在本地核验封存的旧单格执行下列命令。支持当时的 XZ 导出及当前的 gzip 原件。路径应直接指向包含该格 `plan.json` 的目录。审计不启动服务。

```sh
python3 -B "$KIT/linux.py" audit-cell --engine hourwing --mode stable "$CELL"
```

通用离线测试从本目录用 `python3 -B -m unittest -v test_linux` 执行。若本机有已验收的私有 Linux 传输归档，可额外用 `HOURWING_LINUX_CHURN_RAW="$RAW"` 指向归档目录来验证全部 12 格及篡改反例。

## Linux 100,000 槽复验

每个槽每 15 秒上报一次。每秒一个请求，轮流发送 6,666 或 6,667 个点。两组使用种子 `66000425`，在相同的时刻发送相同数量、相同值的点。首轮 15 秒填满 100,000 个槽。随后的 60 秒，稳定组沿用原标签，高换新组每秒替换 1,000 个槽的序列标签。写完各有 100,000 和 160,000 个历史序列身份。

在 Linux x86-64 和 Python 3.11 或更新版本上，使用上表两份冻结 ELF。预检会在内存中逐帧重建两种输入，与广州试跑的 SHA-256 对照。运行时两份输入文件共占 399,001,200 字节，另需为每格独立的新库及原始查询结果留出空间。

```sh
KIT="$(git rev-parse --show-toplevel)/engine/bench/stage1-replay/churn-macos"
RUN_ROOT=$(mktemp -d)
python3 -B "$KIT/linux_100k.py" preflight --hourwing "$HOURWING_ELF" --vm "$VM_ELF"
python3 -uB "$KIT/linux_100k.py" run --hourwing "$HOURWING_ELF" --vm "$VM_ELF" \
  --rounds 3 --out "$RUN_ROOT/replay"
python3 -B "$KIT/linux_100k.py" audit "$RUN_ROOT/replay"
```

三轮共 12 格，计划发送 15 分钟，另计读回和重启时间。`--rounds 1` 可先运行四格。每格有 500,000 个点，前 100,000 点热身，后 400,000 点计时。写入 p99 取计时窗 60 个请求的最近秩，进程 RSS 峰值取这些请求确认后的 60 次采样。Hourwing 在 WAL 同步后确认，VictoriaMetrics 使用默认内存接纳语义。广州的发送器和数据库共用 1.5 核。

输出包含每帧的 SHA-256、应发及实发时间、确认时间和原始进程计数。存储仍在线时先按 `instance` 分十片导出，正常停机后换进程再读一次，每次查询保留起止时间和完整 gzip 响应。审计用原标签、时间戳和浮点位重新检查每个点；VM 即时可见点数单列。持有广州原始单格时，也可用 `python3 -B "$KIT/linux_100k.py" audit-cell --engine hourwing --mode churn "$CELL"` 复核。该目录须同时包含本格的元数据及两次读回的 gzip 分片。
