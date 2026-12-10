# 阶段 1 G2 单机服务掉电验证

从仓库根目录运行。入口使用 Python 3.9+ 标准库，启动指定的 hourwing 可执行文件，保持 Store 默认设置，仅限制 HTTP worker 为 1。写入和恢复分别启动独立的服务进程。每次启动等待本进程成功绑定临时回环端口。每个证据目录必须是新目录，其父目录已存在。

## 本地小样本

```sh
python3 -B engine/bench/powerloss/test_service.py -v
# HOURWING_BIN 指向已有可执行文件。设置下面的环境变量会额外运行真库正负对照。
HOURWING_POWERLOSS_TEST_BINARY="$HOURWING_BIN" python3 -B engine/bench/powerloss/test_service.py -v
tmp=$(mktemp -d)
python3 -B tools/powerloss/powerloss.py smoke --binary "$HOURWING_BIN" \
  --ledger-dir "$tmp/smoke" --batches 2
```

smoke 只对临时数据目录中的服务发 SIGKILL，再启动新服务读回。宿主内核缓存仍然存在。真库负对照用同一个已核验账本去查一个独立的空库，必须报告 16 点缺失。

## 首次冷读封存和离线重放

首冷夹具在引擎打开试验库前调用 `tools/powerloss/cold_replay.py` 的 `preserve`，将真实的 `store/` 文件字节、目录和逐文件 SHA 写入证据根目录的 `cold-store.tar.gz` 与 `cold-disk.json`。布局记录包括 MANIFEST SHA 与 WAL 文件名、sequence、first LSN 和大小。逐点验收独立按五批 ACK 的 40 个点、完整标签、毫秒时间与 float64 位值执行，第六批至多 8 个样本归入在途口径。布局变化单列，缺点、错值、额外点或重复样本都会使逐点验收失败。

从已核验外层封存 SHA 的首冷证据目录执行。该目录包含 `armed.json`、冻结请求和外部账本、`cold-start.json`、`hard-result.json` 及冷库归档。ARM SHA 使用首冷前离机封存的指纹，冷库归档 SHA 使用已核验外层清单中 `cold-store.tar.gz` 的成员指纹。二进制需能在本机运行，程序会比对其 SHA 和 arm 记录中的确切候选 SHA。

```sh
python3 -IB tools/powerloss/cold_replay.py \
  --evidence "$COLD_EVIDENCE" --armed-sha256 "$ARMED_SHA256" \
  --cold-archive-sha256 "$COLD_STORE_SHA256" --binary "$HOURWING_BIN" \
  --out "$NEW_REPLAY_DIR"
```

脚本校验归档成员并在独立新目录恢复副本，用回环服务查原始 export。输出 `replay-result.json` 保留布局和逐点结论，成功退出码为 0。只有账本或布局摘要的旧包缺少可重放的冷库字节。仅在需要用 Linux ELF 时准备兼容的本地 Linux 环境。

从干净检出复验下面的本地测试。设置二进制后，额外执行原布局和再轮转两个正控，以及缺点和错位值两个负控。首冷原件在重放前后均核 SHA。

```sh
python3 -B engine/bench/powerloss/test_cold_replay.py -v
HOURWING_POWERLOSS_TEST_BINARY="$HOURWING_BIN" python3 -B engine/bench/powerloss/test_cold_replay.py -v
```

## 判据与证据

客户端复用 bench/scale-oracle/reconcile.py 的哈希固定输入、protobuf + raw Snappy 编码、回环 HTTP 客户端和位级核账。默认 churn，可选 stable。每批有 8 点，可确认 1 到 35 批，另留 1 批作未确认尾部。若要覆盖 churn 标签切换，至少确认 5 批。

1. 记录输入和请求字节，确认新库的原始导出窗口为空。每次 POST 之前同步 prepared。收到空 HTTP 204 后立即发出 dm 的 reply-N 标记，从该条目起要求本批全部恢复。随后写入 acked 并 fsync 外部账本，再发 ack-N 标记。两者之间的 FLUSH/FUA 已承担本批义务。HTTP 回执和内核插入标记之间仍有调度间隔。超时或异常回执终止整轮。最后一次 POST 仅发送，不读取回执。
2. SIGKILL 并等待写进程退出。重新打开客户端账本，逐批核验顺序、请求 SHA-256、点数、204 和尾部 prepared。Linux 模式要求账本盘和测试镜像盘的块设备祖先不重叠。
3. 每个切点在冷读后重新校验所属 capture 的完整外部账本，同时记录路径和 SHA-256。每个切点用新服务打开相应磁盘状态，GET 原始 export，以完整标签和毫秒时间为键对比 float64 位值。已确认点必须齐全；唯一在途批次可恢复零到全部正确样本。重复、错值和窗口内的未知点均失败。范围为冻结时间窗内所有指标名非空的逻辑样本。
4. 查看独立证据目录里的 result.json、plan.json、requests.snappy、每段 capture 的 acks.ndjson、writer.json、每次恢复的 cold.json 和进程日志（JSON 含 PID、启动参数、单调时钟起止值及退出状态），以及每次冷读的 export.body。result.json 记录可执行文件和故障工具的 SHA-256。失败返回非零。保留整轮目录用于诊断。

## 正式 Linux 验证

准备获准用于故障注入的可丢弃 Linux 虚拟机、确切候选提交对应的 Linux 服务二进制及构建记录、独立挂载的账本盘、至少数 GiB 可用空间的 scratch 盘。需要 root、loop、dm-log-writes（v1、512 B 扇区）、FUSE3、util-linux、dmsetup、ext4/XFS 工具。scratch 父目录必须已存在。驱动目前按 ext4/XFS 块设备挂载解析 scratch、账本和 guest 根目录；所有祖先分支须能追溯至 disk。scratch 与账本及系统盘均须没有共同磁盘祖先。驱动在新建普通文件上建立 loop，只对本轮创建的 loop 做 mkfs。以下命令仅供在该虚拟机中运行。

故障机制移植自本地 Git 对象 2eb096b 的 tools/powerloss/powerloss.py，许可见 tools/powerloss/LICENSE。准备同一对象配套的 replay-log（log-writes 7b70d8a）和 LazyFS（d93e54a，带 upstream/lazyfs-compat.patch、可加载 libpcache）。其脚本、源归档和兼容补丁可从该对象的 tools/powerloss/scripts 和 upstream 取得。本入口只需已就绪的 helper 可执行文件。避免在运行间替换候选文件或 helper。

```sh
# HOURWING_BIN、REPLAY_LOG、LAZYFS 指向该 guest 中准备好的可执行文件
# SCRATCH、LEDGER 是不同磁盘上的既有目录；RUN 是本轮唯一标识
for fs in ext4 xfs; do
  python3 -B tools/powerloss/powerloss.py dm --fs "$fs" --binary "$HOURWING_BIN" \
    --replay-log "$REPLAY_LOG" --scratch "$SCRATCH/$RUN-dm-$fs" \
    --ledger-dir "$LEDGER/$RUN-dm-$fs" --batches 8 || exit 1
  python3 -B tools/powerloss/powerloss.py lazyfs --fs "$fs" --binary "$HOURWING_BIN" \
    --lazyfs "$LAZYFS" --scratch "$SCRATCH/$RUN-lazy-$fs" \
    --ledger-dir "$LEDGER/$RUN-lazy-$fs" --batches 8 || exit 1
done
```

dm 从同一干净镜像分别回放至每个 FLUSH、FUA、请求标记、结束标记和抽样的中间写入。capture-end 后另建并同步一个随机见证文件，先验证后续参考镜像能读到该内容，再要求所有更早的切点均无此文件。每次挂载回放镜像时允许文件系统恢复。该模型覆盖记录顺序的前缀。LazyFS 对每个 ACK 数重新写一轮，验证未同步 canary 只在缓存中，等待丢缓存命令的完成回执，重新打开仍在运行的 FUSE 视图确认 canary 已从 B 回到 A，然后终止守护进程，卸载 FUSE，直接在 backing 目录冷读并检查 canary。LazyFS 的目录操作透传，块级日志回放补充了这部分覆盖。

正式结果需保留每个文件系统、故障机制、轮次、候选版本及环境的证据，并完成 engine/DESIGN.md 的 Linux 正确性套件。本入口验证单机 HTTP 已确认样本；双副本和大规模性能另行验收。
