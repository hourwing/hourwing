# `hourwing-router` 多租户路由与配额公平调度独立验收摘要（2026-12-01）

- **结论**：`hourwing-router`（`RouteKey` 多租户提取与严格模式鉴权、32 宏段 Shuffle Sharding 拓扑与跨 `T_switch` 规划、两级令牌桶配额与加权 DRR 公平队列、D6/D7/D12/M4 节点级合批与下推分类）**PASS**。
- **基线提交**：`9f349a3ff15221e4621fb0d77c1c7afec6caf651`（工作区含 `engine/crates/hourwing-router` 实现）。
- **实现会话 / 独立验收会话**：实现 `a6299501-c7f6-4412-8166-1d4c1ef220a1`（`gemini-4-carbon-high`） · 独立验收 `3c8624a5-0203-43e1-8aa0-e43aa4d34f32`（`gemini-4-carbon-high`）。
- **验收时间**：第 2 轮终审，`2026-12-01T14:35:27+08:00`。
- **规格依据**：[RouteKey 隔离与高基数规格 §3–§4](../design-proposals/product-partitioning-and-adaptive-compaction.md) · [集群架构决策 D4、D6、D7、D12、M4](../design-proposals/cluster-architecture-decisions.md)。

## 1. 独立复跑与静态检查结果

受验对象为 `engine/crates/hourwing-router`。

| 检查 | 结果 |
| --- | --- |
| `cargo fmt -p hourwing-router -- --check` | 通过（0 差异） |
| `cargo clippy --locked --offline -p hourwing-router --all-targets -- -D warnings` | 通过（0 告警） |
| `cargo test --locked --offline -p hourwing-router` | 33 通过，0 失败（含 `proptest` 与第 2 轮对抗回归） |
| 生产代码 `unsafe` | 0 处（`#![forbid(unsafe_code)]`） |
| 生产代码 `unwrap` / `expect` / `panic` | 0 处 |
| 生产代码读取物理时钟（`Instant::now` / `SystemTime`） | 0 处 |

## 2. 核心验证覆盖与两轮闭环记录

1. **三入口提取与严格鉴权（§3.1–§3.3）**：
   - `/r/<route_key>/...`、`X-Hourwing-Route-Key`、`X-Scope-OrgID` 大小写不敏感提取；URL 百分号编码、路径穿越、空串或重复冲突 Header 100% 返回 `400`；`default` 直连拒绝，`platform` 仅限管理员。
   - `require_route_key = true` 严格模式下鉴权先于拓扑查询执行（未授权一律 `403`，消除 `403`/`404` 跨租户枚举侧信道）；`<tenant>:*` 严格按完整 `namespace` 边界匹配（`acme:*` 绝不匹配 `acme_corp`）；`/tsdb-status` 与缺口报告严格按授权 `scope_id` 集合过滤脱敏。
2. **Shuffle Sharding、跨 `T_switch` 晋升与节点级合批（D4、D6、D7、D12、M4）**：
   - 32 宏段 × 128 连续槽无偏子集选择（`k = 2 / 4`），租户改名 O(1) 仅更新目录映射；跨 `T_switch` 写入按样本时间戳精确二分，读取按 `[start - lookback, end]` 自动求并集。
   - 两级 `u128` 防溢出令牌桶配额（先全量 `check` 再原子 `commit`）+ 加权 DRR `ScopeFairQueue`（`div_ceil` 巨帧跳步防饿死）。
3. **两轮对抗审查闭环记录**：
   - 第 1 轮 → 第 2 轮关闭 `RTR-DEF-1`..`5` 及 `RTR-NOTE-1`/`2`：① 跨 `T_switch` 晋升窗口下所有普通瞬时聚合与区间聚合一律回退 `RawSeriesStreamFallback` 防双重计数与漏判 `StaleNaN`；② 移除未鉴权 `ExtractedHttpRoute::passthrough_scope_org_id` 并强制校验 `wildcard_override` 与 HTTP 通道冲突返回 `400`；③ 引入闭合枚举 `InnerOperandClass` 拦截二元连接、嵌套聚合与改标函数；④ 全部 `503` 分片错误对非管理员隐藏跨租户 `committed_seq`、`node_id`、`tablet_id` 与 `epoch`，并按 `T_switch` 归属时间窗裁剪缺口；⑤ 去空前拦截重复标签名并限制规范化标签数 `<= 512`。

## 3. 本机原始回执

目录：`.hourwing/router-acceptance-20261201/`。

| 文件 | SHA-256 |
| --- | --- |
| `acceptance-summary.json`（第 1 轮） | `09e85080ca8d9b1c111ae2a75d87666b9f26257352c5e457e564545d8551b38d` |
| `round2-acceptance-summary.json`（第 2 轮） | `68a5891e3bcc9faa10467f6800316605de4015226705a79ae1313c44158eea6f` |
