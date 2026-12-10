# 轨道 2 · 分代 `Head` 内存回收与切块倒排缓存独立验收摘要（2026-12-01）

- **结论**：`hourwing-engine` 分代 `GenerationalHead` + 哈希分区持久化冷身份索引（`HWIDIDX1` / `HWIDMAN1`）与按 `(scope_id, window_id)` 切块落盘倒排索引（`HWTPOST1` / `HWTPSMN1`）+ `BoundedPostingsCache` + `RegexMatcherPlan` **PASS**。
- **基线提交**：`9f349a3ff15221e4621fb0d77c1c7afec6caf651`（工作区含 `engine/crates/hourwing-engine/src/{generational_head,chunked_postings}.rs` 与 `tests/generational_head_and_postings.rs`）。
- **实现会话 / 独立验收会话**：实现 `c08b801c-6498-4f39-a3ec-161f1d03a1a7`（`gemini-4-carbon-high`） · 独立验收 `b61dc425-4c61-49d7-a61d-a471554228ef`（`gemini-4-carbon-high`）。
- **验收时间**：第 2 轮终审，`2026-12-01T16:13:33+08:00`。
- **规格依据**：[RouteKey 与高基数规格 §6.2 第 1、2 条](../design-proposals/product-partitioning-and-adaptive-compaction.md#62-tablet-存储与流式算子内核必做三件套与分布式骨架双线并行) · [引擎设计 §3.1–§3.3](../../engine/DESIGN.md#3-in-memory-head)。

## 1. 独立复跑与静态检查结果

受验对象为 `engine/crates/hourwing-engine/src/{generational_head,chunked_postings}.rs` 及 `tests/generational_head_and_postings.rs`。

| 检查 | 结果 |
| --- | --- |
| 新增与修改文件 `rustup run 1.88.0 rustfmt --edition 2021 --check` | 通过（0 差异） |
| `cargo clippy --locked --offline -p hourwing-engine --all-targets -- -D warnings` | 通过（0 告警） |
| `cargo test --locked --offline -p hourwing-engine` | 123/123 通过（含 117 项库单测 + 6 项高 Churn 收敛、冷身份找回、掉电恢复与并发重封存测试） |
| 独立二阶对抗复现（`repro_round2.rs`） | 通过（150 租户同 64 位哈希跨稀疏块碰撞、30 组刁钻正则对拍、并发二次 `unlink` 屏障与 `FaultFs` 回滚） |
| 生产代码 `unsafe` / `unwrap` / `expect` / `panic` / `std::fs` / `mmap` / 物理时钟 | 0 处 |

## 2. 核心验证覆盖与两轮闭环记录

1. **高 Churn 内存收敛与单分区冷身份恢复（§6.2 第 1 条）**：
   - 连续 10 个时间窗（每窗 5,000 活跃序列，每窗淘汰 2,500、新建 2,500，累计唯一序列 27,500 条 = 活跃集 `5.5x`）：每窗驱逐重建后 `resident_memory_bytes()` 稳定在 `1,116,080`–`1,117,744` B，全 10 窗极差仅 **`0.15%`**，不再随累计历史序列数上涨。
   - 1,000 条跨 9 代已驱逐旧序列回归写入 100% 恢复原 `SeriesId`（跨 `scope_id` 严格隔离），每次冷探测仅 `pread` 目标 1 个哈希分区文件（其余 63 个分区读取 `0` 字节）；150 个不同 `scope_id` 同 64 位 `label_hash` 横跨 3 个稀疏块碰撞测试 100% 找回原 `SeriesId`。
2. **切块落盘倒排、紧预算 Clock 缓存与两轮审查闭环（§6.2 第 2 条）**：
   - 热窗倒排驻留内存，历史窗口封存为 `HWTPOST1` 段并经 `BoundedPostingsCache`（Clock 二次机会淘汰）严格受 `max_cache_bytes` 限制；`RegexMatcherPlan` 自动提取单字面量、多分支字面量、字典二分前缀范围与标签名局部扫描四级计划。
   - 第 1 轮 → 第 2 轮关闭 `CP-1`..`4`：① `\Q...\E` 逐 Unicode `char` 拆分量词绑定（对齐 `\Qabc\E?`、`\Qabc\E{2}`、`\Q中\E{2}`）；② 递归括号深度扫描器闭合嵌套字符类 `[a[b]]`、集合运算 `&&`/`--`/`~~` 与首字符 `]`（`[]a]`、`[^]a]`）；③ `from_matcher` 直接复用底层 `Matcher` 并对齐 `.octal(true)`（支持 `\141` 等八进制转义）；④ `SealedSegmentEntry` 常驻只读 `Arc<F::File>` 与目录缓存，彻底根除并发查询与重封存 `unlink` 的 `ENOENT` 竞态并消除逐次查询 `open()` 开销。

## 3. 本机原始回执

目录：`.hourwing/track2-head-postings-acceptance-20261201/`。

| 文件 | SHA-256 |
| --- | --- |
| `acceptance-summary.json`（第 1 轮） | `cb38191e8e9f86bb366d32dcaf5ded44aaeb3b62b5a4ce2de2f7fe5980164622` |
| `round2-acceptance-summary.json`（第 2 轮） | `e4410a0d7b797436be84879dbd4902e602d5a37169cb728cecf39cd959539cb8` |
