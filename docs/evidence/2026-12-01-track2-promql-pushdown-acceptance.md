# 轨道 2 · `hourwing-promql::pushdown` 流式局部聚合下推独立验收摘要（2026-12-01）

- **结论**：`hourwing-promql::pushdown`（PromQL AST 下推分类器、基于 `u32` `SymbolId` 的零 `BTreeMap` 流式单序列求值与局部累加、无损二进制网络编解码 `HWPB`、协调者跨 Tablet 归并器及 `QueryMemoryBudget` 硬内存预算）**PASS**。
- **基线提交**：`9f349a3ff15221e4621fb0d77c1c7afec6caf651`（工作区含 `engine/crates/hourwing-promql/src/pushdown*` 与 `tests/pushdown_differential.rs`）。
- **实现会话 / 独立验收会话**：实现 `78b94cf4-ae35-46b0-a02c-2c410c9de74f`（`gemini-4-carbon-high`） · 独立验收 `f26247b2-f751-4e36-a33e-fb5213c8337b`（`gemini-4-carbon-high`）。
- **验收时间**：第 2 轮终审，`2026-12-01T15:35:39+08:00`。
- **规格依据**：[RouteKey 与高基数规格 §6.2 第 3 条](../design-proposals/product-partitioning-and-adaptive-compaction.md#62-tablet-存储与流式算子内核必做三件套与分布式骨架双线并行) · [集群架构决策 D7、M4](../design-proposals/cluster-architecture-decisions.md#8-决策-d7读一致性与查询扇出)。

## 1. 独立复跑与静态检查结果

受验对象为 `engine/crates/hourwing-promql`。

| 检查 | 结果 |
| --- | --- |
| 新增与修改的 14 个 `.rs` 文件 `rustfmt --edition 2021 --check` | 通过（0 差异） |
| `cargo clippy --locked --offline -p hourwing-promql --all-targets -- -D warnings` | 通过（0 告警） |
| `cargo test --locked --offline -p hourwing-promql` | 17 个测试套件共 121/121 通过（含 `pushdown_differential` 10 项测试与 >2,500 条多 Tablet 笛卡尔差分查询） |
| `src/pushdown*` 生产代码 `unsafe` / `unwrap` / `expect` / `panic` / 物理时钟 | 0 处 |

## 2. 核心验证覆盖与两轮闭环记录

1. **Fail-Closed AST 规划与逐位语义等价（D7、M4）**：
   - `crosses_promotion_switch == true`、子查询、二元向量连接、`info()`、`absent`、`label_replace`/`label_join`、嵌套聚合及 `quantile`/`stddev`/`stdvar`/`count_values`/`limitk`/`limit_ratio` 一律回退协调者流式求值。
   - 支持 `sum`、`count`、`min`、`max`、`avg`、`group`、`topk`、`bottomk` 作用在瞬时选择器及 15 类单序列区间函数（含 `@`、`offset`、`smoothed`/`anchored`、`start_timestamp`、指数与自定义桶原生直方图）上的局部下推，经 6-Tablet 独立乱序符号表与单机 `Evaluator` 对拍逐点一致。
   - 50,000 条高基数序列（>100,000 个唯一 `pod_id`/`pod_ip` 符号）按 `sum by (namespace) (rate(http_requests_total[5m]))` 聚合成 16 个组时，导出仅 16 个分组键与 17 个字符串（网络包 `< 2 KiB`），全程 `QueryMemoryBudget` 峰值 `< 8 KiB`。
2. **两轮对抗审查闭环记录**：
   - 第 1 轮 → 第 2 轮关闭 `PD-DEF-1`..`3`：① `decode_bytes_bounded` 与 `try_merge_tablet_partials` 双向强制分组键唯一与 `step_idx` 严格递增，补齐 `STATE_HIST_AGG` 全字段合法性校验、无溢出 `coarsen_bucket_side` 与 `DecodeBudgetTracker` 异常预算 100% 自动回滚；② `HistogramPartial` 增加按需 `mean_fallback` 双字补偿预缩放均值，使 `1e308` 跨分片/跨 schema 直方图 `avg` 与单机 `Evaluator` 有限均值逐位一致；③ `BoundedRankBuffer::try_insert` 对未解析 `SymbolId` 确定性返回 `Err(PushdownError::InvalidSymbol)`。

## 3. 本机原始回执

目录：`.hourwing/promql-pushdown-acceptance-20261201/`。

| 文件 | SHA-256 |
| --- | --- |
| `acceptance-summary.json`（第 1 轮） | `191b630d686870fd9fc5fd314834cebf72b5a7136192466bc86040820258be88` |
| `round2-acceptance-summary.json`（第 2 轮） | `d5b8908a9c6989bf3df9725b175dd8c2925508f58a4f61bd63db7b86c70b1f85` |
