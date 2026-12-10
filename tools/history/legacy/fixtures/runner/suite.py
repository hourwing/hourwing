import bench_checks as b
import cold_checks as cold
import corpus_checks as corpus
import replay_checks as r

# A control is credited only on its named assertion. Every entry is one ledger row.
CASES = {
    "HW-06b": (r.durable,"Rust 源码投影", "四笔固定慢提交调度检验回执发布顺序。真实调度、模拟文件大小及旧事故频率未测。",
               {"parent":("published_before_durable","使用修复父版 write_receipt，撤去每笔等待")}),
    "cold-rotation": (cold.rotation,"历史 Python 函数＋封存账本","重算封存导出与 ACK 账本，另做固定 WAL 头和改位对照。原事故盘和冷启动 Store 未复跑。",
               {"layout-gate":("ledger_decides_pass","给验收结论重新加布局必须匹配的前置条件")}),
    "cold-preserve": (cold.preserve,"历史 Python 函数及原用例","封存包中的 cold 入口在固定布局异常处停止，实测异常前已有归档和清单；另验目录及成员字节。启动与磁盘身份为固定输入。",
               {"ordering":("archive_published_before_failed_layout","在首次封存前重新引入布局预检，观察失败边界上是否已留证"),
                "digest":("sealed_digest_rejects_same_size_change","撤去归档 SHA 比较，再对 gzip 时间字段做等长改动")}),
    "replay-ack": (r.ack,"Rust 源码投影","固定 5/7 点请求、一次失败及每个可观察的提交前缀；操作分组来自原读写函数。未调度真实线程。",
               {"parent":("torn_snapshots","使用父版的分开计数与读取，插入中间读点")}),
    "replay-shard": (r.shard,"Rust 源码投影","从两个起点执行原用例的忙、耗尽及晚到认领顺序。并发内存序未测。",
               {"store":("frontiers_after_late_claim","最高已认领位置改为直接覆盖")}),
    "replay-preload": (r.preload,"Rust 源码投影","复用单测偏移，统计启动前和后续的页游标。OS 驻留和限速器运行未测。",
               {"defer":("preclock_and_later_page_counts","将启动前的首次触页移出计时前路径")}),
    "replay-refusal": (r.refusal,"Rust 夹具类型与生命周期","只核对持有未监听句柄的时段、发送顺序和单测声明的槽位计数。OS 拒连和异步取消未执行。",
               {"parent":("exclusive_handle_at_failure_check","恢复父版端点选择，在检查时失去持有凭据")}),
    "sigkill-http": (r.framing,"Rust 源码投影＋原用例字节","使用原用例的 204、定长 415 和少一字节的内存记录。覆盖该夹具的帧边界。",
               {"eof":("frames_complete_without_eof","将按长度的读取改为等 EOF"),
                "short":("short_body_rejected","撤去实际字节数与声明长度的核对")}),
    "relay-close": (r.relay,"Rust 源码投影","四个固定的尾部字节与关闭结果组合。平台关闭时序未测。",
               {"parent":("peer_closed_cleanup_is_accepted","恢复父版对关闭结果无条件 unwrap")}),
    "lazy-config": (b.config,"历史 Python 表达式及原用例","求值原 argv 和 cwd，再执行原有 Mock 用例核实生成的 TOML。挂载器和启动调用均使用替身。",
               {"parent":("unambiguous_config_names","求值父版的完整路径参数与默认工作目录")}),
    "rss-count": (b.rss,"历史 Python 验收入口","原测试的固定记录与采样 CSV，百万是清单里的序列计数；未施加百万序列工作负载。",
               {"parent":("mismatched_or_untyped_counts_rejected","在同一组正反输入上运行缺少实测计数守卫的父版")}),
    "ingest-count": (b.ingest,"历史 Python 验收入口","用原测试的重开记录检查计数、导出和退出字段。吞吐数字取自夹具。",
               {"parent":("reopened_count_and_export","在同一组记录上回退到未核对重开计数和导出的父版")}),
    "server-identity": (b.identity,"Shell 谓词＋固定文件","用未执行的同名文件及硬链接实测 inode 等价；进程退出仅用状态记录，未读取真实进程。",
               {"name":("inodes_distinguish_namesakes","用历史名称判据代替 Linux 的同一文件判据")}),
    "darwin-cpu": (b.cpu,"历史 Python 函数及原用例","固定大整数 tick 和两种已记录 timebase，旧记录保留原始值。未读主机时钟。",
               {"ticks":("integer_ticks_and_recorded_timebase_ns","换算移除 numer/denom")}),
    "sampler-phase": (b.sampler,"历史 Python 汇总＋Shell 时序投影","实际运行 CSV 汇总；采样器的读阶段与整秒排程由虚拟时钟检查。",
               {"half":("time_weighted_boundary","换用父版按行数折半的汇总器"),
                "phase":("sampling_phase","阶段读取移至采样结束后"),
                "clock":("fixed_start_times","将下一周期的基准改为本次采样结束时间")}),
    "paired-rss": (b.pairs,"历史 Python 函数＋原始采样","一组封存的十万序列、两系统、三轮。六份 CSV 保持原字节，JSON 仅投影所需字段，机器用等价代号。未重测机器。",
               {"csv":("native_csv_matches_recorded_window","只把首轮一侧原始 CSV 中的采样值增加 1 KiB，保留封存窗口")}),
    "ci-input": (corpus.ci,"历史 Python 检查器＋固定发布语料","只验证 CI 语料的压缩和语义摘要。现有本地 jar 与该次工作流的固定 SHA 不同，jar 正控及 CI 下载链无回绿证据。",
               {"gzip":("ci_compressed_sha256","只翻转 gzip 时间字段的一位"),
                "semantic":("ci_semantic_sha256","在单条 case 表达式尾部加一个空格，保留全部计数")}),
    "corpus-bounds": (corpus.bounds,"Go 选择式＋真实 RW2 解码","解析 Go 的包版本选择式和序列化分支，解码已封存的 RW2 包；未调用 Go 导出器重新生成。",
               {"selector":("selector_matches_archived_packets","从 Go 选择式删去 custom 直方图条件")}),
    "corpus-rounding": (corpus.rounding,"历史 Python 函数及原用例","从完整语料的四个历史指令位置生成受控尾差，执行原规范化及全语料语义 SHA。未重跑上游求值器。",
               {"tolerance":("out_of_tolerance_is_rejected","把相对容差放宽至 1e-3"),
                "coordinate":("coordinates_and_values_match_corpus","保持数值及计数，只移动一个样本时间戳")}),
}

EXCLUDED = {
    "WAL T": "原 Rust 测试使用 WAL、故障文件系统、持久切点及真实等待者。无纯脚本验收入口。",
    "R2-1": "原 Rust 用例启用 WAL，执行回收后再恢复活动段。用集合筛选代替无法验证活动文件是否仍可回放。",
    "S9": "原 Rust 测试在 Store 写入、合并和回收时从 CrashFs 切点重开。纯计数无法证明每次 ACK 后的数据恢复。",
    "S10": "原 Rust 用例使用写者线程、暂停钩子和 seal，对各个可见视图核对 LSN 胜者。固定排序表不能证明交错。",
}

SOURCE_PROPERTIES = {"HW-06b","replay-ack","replay-shard","replay-preload","replay-refusal","sigkill-http","relay-close"}
MIXED = {"server-identity","sampler-phase","corpus-bounds"}

