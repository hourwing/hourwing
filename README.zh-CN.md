# <img src="deploy/docker-compose/console/brand/hourwing-mark.svg" width="36" alt=""> Hourwing

**Hourwing 是为高基数、序列频繁更替的 Prometheus 工作负载设计的开源时序数据库。** 用 Rust 编写，同一个程序提供单机版和集群版。通过 Prometheus Remote Write 或 OpenTelemetry 写入指标，用 PromQL 查询。

[English](README.md) | 简体中文

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-0b6856.svg)](LICENSE)
[![CI](https://github.com/hourwing/hourwing/actions/workflows/ci.yml/badge.svg)](https://github.com/hourwing/hourwing/actions/workflows/ci.yml)
[![Rust 1.88.0](https://img.shields.io/badge/Rust-1.88.0-0b6856.svg)](engine/rust-toolchain.toml)
[![PromQL 3.16.0](https://img.shields.io/badge/PromQL%203.16.0%20Eval-2%2C434%2F2%2C434%20(100%25)-0b6856.svg)](engine/bench/promql/README.md)
[![Deployment](https://img.shields.io/badge/Deployment-Single%20node%20%7C%20Cluster-0b6856.svg)](docs/configuration.md)

[**本地控制台与 PromQL**](#用-docker-compose-启动本地控制台) · [本地启动](#快速开始) · [共享集群对照（2026-12-30）](https://hourwing.com/?lang=zh#cluster-comparison) · [千万序列实测（单机历史）](docs/evidence/2026-12-18-w1-churn-baseline.md) · [扩容实测（单机历史）](docs/evidence/2026-12-12-online-scale-latency.md) · [文档](docs/README.md) · [进展与路线](https://hourwing.com/roadmap/?lang=zh)

---

## 快速开始

想先体验界面，可按[本地 Docker Compose 说明](#用-docker-compose-启动本地控制台)启动原生控制台（`http://localhost:18381/console/?lang=zh`）和 Grafana，也可以直接运行[本地二进制集群](#集群版在一台机器上启动在线扩容)。只需一份数据可选[单机版](#单机版单进程一份数据)。需要双副本或将来要加节点，请从集群版开始。

### 集群版：在一台机器上启动，在线扩容

用[从源码构建的二进制](#安装与从源码构建)在前台启动集群。如果后续要**加其他机器**，请在**首次启动**时用 `--peer 内网IP:端口` 指定新机器能访问的地址。默认回环地址只支持在本机加节点。

```bash
hourwing start --dir ./hourwing-data --wide-tenant large
```

看到 `Hourwing ready` 后，在同一目录另开终端，查看集群状态或在本机增加第 4 个存储进程。

```bash
hourwing status
hourwing join --cluster ./hourwing-data --node 4
```

起步是 3 个独立存储进程、1 个网关和 64 个分片。大租户 `large` 的写入地址为 `http://127.0.0.1:9201/r/large/api/v1/write`，查询路径为 `/r/large/api/v1/query`。逐台加入 5、6 号节点时，客户端地址保持不变。按 Ctrl-C 停止，执行 `hourwing start --dir ./hourwing-data` 用原盘重启。双副本和 3 个投票节点最初都在同一台机器上，整机故障会导致集群不可用。跨机器加节点请看[网络与授权包说明](docs/configuration.md#add-a-storage-process-on-another-host)。

迁移本地集群前，先停掉所有进程，再按[离线备份与恢复指南](docs/offline-backup.md)操作（或在解包后的发布归档根目录运行 `python3 -B tools/backup/offline.py --help` 查看子命令，并用 `<subcommand> --help` 查看必填参数）。备份里含有私钥，请妥善保管。查询内存上限及临时索引页统计方法见[进程内存预算](docs/configuration.md#process-memory-targets)。

### 单机版：单进程，一份数据

做评估或小规模部署、能接受数据只存一份时，可以只跑一个进程：

```bash
hourwing start --single-node --dir ./hourwing-single
```

每个分片只有这一份副本，仅要求本地 WAL 持久化（没有第二个副本；新写入需将本地数据与提交记录持久化后才确认，窗口内精准重试可直接复用旧回执而不必重追加），所以**这块盘坏了，已确认的写入也会丢**。`hourwing status` 会打出警告。这个目录永远不能加入集群，也不能变成集群。详见[单节点模式](docs/configuration.md#single-node-mode)。

### 用 Docker Compose 启动本地控制台

> 如果想保留正在运行的 Hourwing 集群，同时从头试跑一套，请使用[独立的 Docker 环境](deploy/docker-compose/README.md#try-a-second-copy)。

1. **启动本地集群。** 先启动 Docker，运行 `docker info --format '{{.ServerVersion}}'`，看到版本号再继续。

   ```bash
   git clone https://github.com/hourwing/hourwing.git
   cd hourwing/deploy/docker-compose
   docker compose up -d --build --wait
   ```

   第一次会下载镜像并编译 Hourwing。这个仓库已包含原生控制台文件，Compose 会等控制台和 Grafana 都可访问后返回。

2. **打开界面。** [原生控制台](http://localhost:18381/console/?lang=zh) 可以查看集群节点和运行查询。[Grafana 看板](http://localhost:3000/d/hourwing-overview) 会在 Prometheus 采集后显示写入速率、节点内存等指标。

3. **查看第一条查询。** 打开[查询页](http://localhost:18381/console/?lang=zh#query)，浏览器会运行 `hourwing_self_up`。第一次采样后应看到四行 `1`，分别对应网关和三个存储节点。点击「概览」查看负载，选择分片核对两份副本。

要管理本机的 Grafana，请打开 [Grafana 登录页](http://localhost:3000/login)。初始用户名和密码都是 `admin`。首次登录修改密码后，从侧栏进入 **Connections → Data sources**，就能看到预置的 Hourwing 数据源。

体验结束后运行 `docker compose stop`。遇到端口冲突，或想接入自己的 Prometheus、验证副本与故障恢复，请看 [Docker Compose 指南](deploy/docker-compose/README.md)。

---

## 为什么选择 Hourwing？

每次发布都会产生新的 Pod 和标签组合。即使保留了一年的历史，看最近五分钟的看板也应只为这次查询需要的数据付出成本。

我们的[高基数与 Churn 设计目标](docs/product-design.md#高基数和-churn-的核心目标)是让历史序列持续增长，内存主要取决于活跃工作集，局部编号空间可以循环使用，查询成本主要取决于查询范围。标签索引已支持[分代复用编号](docs/evidence/2026-12-15-index-generations.md)、[匿名分页 LSM 合并释放堆内存](docs/evidence/2026-12-15-label-pages.md)与完备时间区段裁剪。144 轮固定/轮换 ID 持续更替单机测试尾段 RSS 均收敛于 64 MiB 阈值内（`51.7 / 51.8 MiB`），4 次重启审计零错（[长历史报告](docs/evidence/2026-12-13-long-history.md)）。

### 共享集群对照（2026-12-30）

最新一份经独立核验的集群对照完成于共享 Linux Kubernetes 集群（Burstable，三台存储、前端及压测各一台共五台工作节点，双副本 RF=2，20 万活跃序列，客户端限速每秒 2 万点，三对六轮交替），对象为 Hourwing 开发版 `6ac49a7c` 与 VictoriaMetrics `v1.159.0-cluster`，不做总榜。在该场景下，Hourwing 在保持双副本同步 `fdatasync` 与 mTLS 的前提下稳态内存更低、分组范围求和（`range_sum`）中位延迟更低；VictoriaMetrics 在内存接收异步持久化与明文 TCP 语义下磁盘净增更小（无同类活动 WAL），标签、正则与序列元数据查询延迟更低。客户端限速写入不代表吞吐极限，写入延迟、结果不一致的原生 `rate()` 查询及 CPU 均不排名，每轮仅对 200 条序列做确定性抽样读回。完整边界与可展开细节见[共享集群对照](https://hourwing.com/?lang=zh#cluster-comparison)（[English](https://hourwing.com/?lang=en#cluster-comparison)）；共享环境结果仅适用于该条件，不替代 [ROADMAP.md](ROADMAP.md#independent-host-validation) 中的独立主机 `M1-G7`、`M1-G8` 门槛。

### 单机实测

[三组早期历史单机测试（2026-12-18–20）](docs/evidence/2026-12-18-w1-churn-baseline.md)均在一台 48 GiB 主机上以历史构建运行，Hourwing 使用三个进程、双副本。各组负载不同，按日期与版本保留归档，不与 2026-12-30 共享集群对照混排。

| 测试 | 负载 | 结果 |
| --- | --- | --- |
| 千万序列校验 | 1,000 万条活跃序列，每条 2 个点 | 稳态总 RSS **2.10 GiB**，三个进程的峰值之和 **4.21 GiB**。重启前后各核对 2,000 万个点，全部一致 |
| 历史序列增长（10×） | 固定 20 万条活跃序列，历史序列从 20 万增至 200 万 | 2026-12-20 归档单机历史结果，来自历史构建摘要 `f477c8fa…`，不代表当前预览版已达标。存储进程稳态 RSS 各三对中位增幅分别为 **+7.06%**（同日）和 **−0.11%**（跨日，`≤ 10%` 为优化目标）；温/冷候选序列增幅 **0.000%**、读页增幅 **+0.86% / −0.59%**、温旧代标签页探测 **0.000%**，冷固定窗口 Q1–Q3 P99 增幅均 **≤ +8.71%** |
| 新序列写入 | 最高测试档为每秒新增 **8 万条**，每轮 2 分钟 | 连续 3 轮，每轮 8 批写入均在各自的 15 秒期限内完成 |

在上述历史记录中，VictoriaMetrics `v1.158.0-cluster` 存储进程稳态 RSS 在 2026-12-20 当日各场景第 2 对中增加 **+164.7%**（同日）与 **+137.5%**（跨日），在 2026-12-19 另行基线的各三对中位数中为 **+156.28%** / **+152.05%**（两批不同日数据不混用）。上表仅反映归档的历史单机记录。当前预览版在该负载上的收口验证仍未全部完成，长历史下的固定窗口查询仍未全面达标。历史序列内存（B1）现行对照 VictoriaMetrics `v1.158.0-cluster` 的评估在同日与跨日场景分别比较两项存储进程稳态 RSS 指标——10×/1× 增幅中位数与 10× 每活跃序列稳态 RSS 中位数，两项均须在测量噪声之外更低，同时保留 `≤ 10%` 增幅作为优化目标。两边均保留两份数据。Hourwing 等待两份日志同步落盘后确认写入，VictoriaMetrics 可在落盘前确认。

[早期回填测试](docs/evidence/2026-12-16-replica-memory.md)单独比较了两版 Hourwing 的写入内存、临时文件开销和吞吐。

### 接入与使用

- **沿用现有看板。** 通过 Prometheus Remote Write 或 [OTLP 指标](docs/configuration.md#8-otlp-metrics--exemplars)接入。分别查看 [PromQL 语义验证](engine/bench/promql/README.md)和[持续写入时的范围查询实测](docs/evidence/2026-12-15-promql-p0.md)。
- **多个产品共用集群。** 通过 [RouteKey](docs/configuration.md#routekey-extraction-precedence) 区分租户和产品，设置基数限额。集群版从三个存储节点起步，可[逐台加入新节点](docs/configuration.md#online-storage-expansion)，活跃序列和历史数据一起迁移。
- **按实体追溯历史。** 今天可以通过 exemplar 从指标跳转到外部链路。[长期设计](docs/product-design.md#以实体为中心的时序数据)将按观测发生时的实体关系关联不同领域的数据。只存指标的用户无需建立实体目录。

### 持久化契约与验证边界

| 部署方式 | 什么时候确认写入 | 故障边界 |
| --- | --- | --- |
| [单机版](docs/configuration.md#single-node-mode) | 新写需在本地 WAL 同步数据与提交记录，无第二副本。 | 磁盘损坏会丢失已确认写入。 |
| [集群版](docs/configuration.md#5-durability--fail-closed-contract) | 每个相关分片的主备副本都同步 WAL，主副本完成提交。Remote Write 校验写入回执后返回 `204`。 | 同一主机上的两个副本无法抵御整机故障。 |

- 集群缺少第二个能落盘的副本时会拒绝新写（`503`）。路由仍标记副本健康时，精确重试可复用尚未淘汰的有效提交回执，无需再次探测备副本。可在[首页示意图](https://hourwing.com/?lang=zh)上切换副本状态。
- [有界模型检查](specs/tla/README.md)覆盖特定故障场景。这里引用的[故障试验](bench/product-path/failover-probe.py)在同一台主机上运行三个进程，无法证明集群能抵御整机、磁盘或跨主机网络故障。

Hourwing 正在准备首个开发预览版。下列实测各有对应版本和负载。

- **升级与恢复**。参见[兼容策略](docs/compatibility.md)、[副本迁回](docs/evidence/2026-12-13-planned-return.md)、[滚动重启与慢盘恢复](docs/evidence/2026-12-13-rolling-upgrade.md)和[本机 Kubernetes 扩容](docs/evidence/2026-12-12-helm-elasticity-on-kind.md)。尚无前序正式版本可用于跨版本升级验证。
- **故障与运维**。单台 Linux 主机上的[断电、分区和慢盘测试](docs/evidence/2026-12-13-single-host-failure-gate.md)未丢失已确认写入。支持不停机[吊销节点或网关证书](docs/evidence/2026-12-13-certificate-revocation.md)。
- **指标与链路**。[OTLP 对照测试](docs/evidence/2026-12-13-otlp-and-exemplars.md)在相同输入下对比了 Hourwing 与 Prometheus 3.17 的结果。当前版本仅把[有效的 exemplar](docs/configuration.md#8-otlp-metrics--exemplars)随样本写入 WAL 和数据文件（非法或超预算的 exemplar 会被丢弃并计数，不会持久化），重启后仍可查询。完整链路由外部系统保存。
- **资源与性能**。[共享 WAL 报告](docs/evidence/2026-12-15-engine-performance-and-catalog.md)记录了未达标的单写入者场景。[磁盘用量对照](docs/evidence/2026-12-13-product-path-disk-bytes.md)区分了目录数据块和包含重试记录的完整目录。
- **使用限制**。集群固定采用双副本。[可选副本数](docs/product-design.md#集群副本数如何选择)仍在设计中。实验性租户调度默认关闭。预览版中隔离效果尚未验证，相关验收已后移至后续阶段。

#### 集群故障时客户端会看到什么

| 返回 | 原因 | 怎么处理 |
| --- | --- | --- |
| 写入 `503` 或其他 `5xx` | 等待准入超时、主副本切换，或缺少可用副本、租约或回执都可能返回 `503`。 | `5xx` 无法判定写入结果。跨分片请求可能尚未提交、部分提交或全部提交。按下方规则重试。 |
| 客户端超时或断连 | 断连后服务端仍可能继续写入。 | 与 `503` 一样，按结果未知处理。 |
| 写入收到 Hourwing 的 `408` | 服务端接收请求体超时，本次尚未进入写入流程。 | 检查上传链路后原样重发。 |
| Remote Write 入口 `429` | 样本或字节速率超限，本次在分发前被拒绝。 | 先降速，再重试。 |
| 存储写入 `429` | 分片触发活跃序列数或新序列速率限制，或身份页恢复期间暂停接收新序列或未核实的序列。该分片整批都可能被拒，包括已有序列。同一请求的其他分片仍可能已提交。 | 勿将整笔请求当作全未写入，请按下方重试规则处理。写入配额 `429` 中的 Top 贡献者来自拒绝节点上该产品的主分片，可能与实际超限的分片不同。全集群配额压力请查 `/api/v1/status/cardinality`。身份页暂停时检查磁盘空间和 `hourwing_identity_page_failures_total`，等待恢复，调高配额无效。 |
| 写入 `400`、`413` 或 `415` | 请求格式有误、过大，或编码、媒体类型不受支持。 | 修正请求后再发。 |
| 查询 `429` | 租户查询并发过高。 | 降低该租户并发。 |
| 查询 `503` | 历史数据覆盖不足，无法返回完整结果，或全局并发已满、共享内存不足（`query_memory`）、查询超时。 | 降载、缩小高开销查询范围并退避。覆盖不足时在原生归档解压根目录运行 `./hourwing status --json`（严格鉴权模式加 `--bearer-token-file /path/to/admin.token`），查看 `data.tablets[]` 中的 `primary_caught_up` 和 `secondary_caught_up` 并等待覆盖恢复。此时 `/-/ready` 仍可能返回 `200`。 |
| 查询 `422`（`cost_limit`） | 查询超出样本数、序列数或内存预算。 | 缩小查询条件或时间范围。 |

**Remote Write 重试。** 退避后沿用原租户和产品路由、协议和时间戳，将压缩后的完整请求体逐字节原样重发，`429` 重试也一样。各分片凭有效回执对精确重试去重，默认上限为 `600 s`、`65,536` 条和 `8 MiB`，容量不足可提前淘汰。淘汰、过期、重打包或重压缩后重发，旧值可能覆盖同一时间戳上较新的更正。有此风险时先核对已存值。

**Remote Write 2.0 的 `429`。** `X-Prometheus-Remote-Write-Samples-Written`、`X-Prometheus-Remote-Write-Histograms-Written` 和 `X-Prometheus-Remote-Write-Exemplars-Written` 分别统计本次确认的浮点样本、直方图和 exemplar。入口直接限流时三项均为零。零只针对本次该类数据，不能排除之前超时的请求已写入。计数无法定位失败点，勿按数量切包重试。若同时发生存储或回执校验失败，可能返回不带计数的 `503`。依赖自动重试前，先检查 Prometheus 的 `retry_on_http_429` 设置。

**OTLP/HTTP。** 收到 `200` 仍要查 `partial_success.rejected_data_points`（JSON 为 `partialSuccess.rejectedDataPoints`）确认转换时拒绝的点数。分块出错时前面的块可能已提交。按转换后的每块识别重试，仍受回执窗口限制，整包重发前先核对有无更新冲突。

默认故障检测时间为 `8 秒`。恢复可能更久，还需要多数派、可用替补和有效租约。详见[失败即拒绝的持久化契约](docs/configuration.md#5-durability--fail-closed-contract)。

### 在线扩容实测

2026-12-12 在一台 48 GiB 的 Apple M4 Pro 上，以 release 模式运行历史提交 `0aa1d76`。同一批 20 万条活跃序列每 5 秒写入一次，每秒发起 2 次看板查询。存储节点从 3 个逐台增加到 6 个。

| 阶段 | 写入 P99 | 查询 P99 | 核对的主备分片 |
| --- | ---: | ---: | ---: |
| 3 节点 | 125.51 ms | 75.84 ms | 64 / 64 |
| 3 → 4 | 135.31 ms | 76.28 ms | 64 / 64 |
| 4 节点 | 182.24 ms | 97.14 ms | 64 / 64 |
| 4 → 5 | 431.37 ms | 195.84 ms | 64 / 64 |
| 5 节点 | 431.46 ms | 358.60 ms | 64 / 64 |
| 5 → 6 | 909.23 ms | 542.06 ms | 64 / 64 |
| 6 节点 | 354.33 ms | 292.92 ms | 64 / 64 |

三次扩容合计写入 P99 为 **909.23 ms**，读取 P99 为 **542.06 ms**。共 26 轮定时采集，0 轮逾期。没有读写请求失败。全部 5,600,000 个已确认样本逐点对账一致，含两轮预写。

本次负载固定为单机每秒 4 万个样本。各阶段样本较少，P99 等于该阶段最大值。本次单机 3→6 扩容测试与 2026-12-30 共享集群对照（五台工作节点、三台存储、双副本）均不替代独立主机 `M1-G7`（千万序列与断电恢复）和 `M1-G8`（三到六台独立主机扩容）门槛。[复现实验](docs/evidence/2026-12-12-release-expansion.md) · [原始数据](docs/evidence/2026-12-12-release-expansion.json)

---

## 核心特性

- **高基数序列目录与基数治理**。分片把序列标识和标签整理成[只读匿名分页文件](docs/design-proposals/high-cardinality.md#temporary-pages-in-the-product-engine)并结合完备时间区段裁剪，新序列写入可更新的尾部。[`GET /api/v1/status/cardinality`](docs/evidence/2026-12-20-w8-churn-governance.md) 与控制台 `#governance` 页面按租户、产品、指标与标签提供活跃序列 Top-N、新序列速率与变化标签 Churn 归因。早期单机写入开销记录见所附报告。实际开销随负载变化，不作为当前固定保证。控制台可选 5、15 或 60 分钟窗口，默认 15 分钟。治理窗口按整分钟分桶（含当前未结束的分钟；默认 15 分钟 / 900 秒窗口由 15 个整分钟桶组成），因此单次响应实际覆盖不超过 899 个整秒（而非精确滚动 900 秒），即使历史与基线完备，`coverage.coverage_status` 仍报告 `current_minute_in_progress`（`window_complete` 为 `false`）。`new_series_per_sec` 与 `attributed_per_sec` 均以请求的 `window_seconds`（如 `900`）而非实际覆盖秒数 `coverage.covered_seconds` 为分母。活跃与新增序列按实际覆盖范围计数，窗口或基线不完整时可能不全。不同标签取值数可能为估算值（32 个以内精确，超出后采用 256 字节 HyperLogLog；详见[配置说明](docs/configuration.md#4-cardinality-quotas)）。写入配额 `429` 会指出触发的配额，与查询并发排队 `429` 不同。其中的贡献者提示只覆盖拒绝节点上该产品主分片近 15 个整分钟桶（含当前分钟）的本地统计，不能用来定位具体超限分片。跨分片写入返回 `429` 时，其他分片仍可能已提交。
- **Prometheus 3.16.0 双模式 2,434/2,434 全通 + 分布式告警下推**。单机与分布式集群两种模式均通过上游求值语料（23,312 次比对、0 跳过）与 539 项 Compliance 校验（[PromQL 报告](docs/evidence/2026-12-15-promql-p0.md)），支持指数桶、自定义桶原生直方图（RW1 + RW2）。存储节点下推多标签（`≤ 8`）计数器窗口、`count`/`group`、即时选择器与经典直方图桶求和（超预算整查询回退），[Churn 告警查询](docs/evidence/2026-12-20-w3-churn-alerts.md)跨节点正文字节减少 `99.07%`。
- **租户与产品隔离**。通过 `/r/<route_key>/api/v1/...`、`X-Hourwing-Route-Key` 或 `X-Scope-OrgID` 指定范围，如 `acme:checkout`。支持严格 Bearer 鉴权（`require_route_key: true`）与按租户、按产品基数限额（`HTTP 429`）。各范围有独立的 L0 分段和 L1 数据块，存储内为控制/心跳、复制与 WAL 解码预留专用通道。实验性租户调度默认关闭。预览版中隔离效果尚未验证，相关验收已后移至后续阶段（[隔离测试报告](docs/evidence/2026-12-20-w5-tenant-isolation.md)）。
- **集群版双副本持久化与负载下恢复**。主备副本都同步 WAL 且主副本提交后才确认新写。Remote Write 与 OTLP/HTTP 详见[客户端响应与重试规则](#集群故障时客户端会看到什么)。经 [TLA+/TLC 形式化验证](specs/tla/README.md) 与确定性故障矩阵（含 `v3` 计划停机/短停回归/长停回填）验证，内置 Raft Pre-Vote 与相对慢盘有界疏散，分布式存储与集群核心 crate 全量执行 `#![forbid(unsafe_code)]`。
- **原子 Retention TTL**：通过 `--retention-period 30d` 或 `cluster.json` 中的 `retention_period`（重启后生效），由后台维护协程通过原子 manifest 发布自动回收过期 L0/L1 分片，零写放大。
- **单个程序，按需拆分角色**。默认 `--role all`。集群可独立部署无状态网关（`--role gateway`）和存储节点（`--role storage`）。网关同时接收读写，存储节点也承担部分查询计算。
- **引擎自监控与命令行状态巡检**：开启 `--self-monitoring`（或 `"self_monitoring": true`）即可将节点与集群指标写入独立隔离的 `hourwing-internal` 租户；配合 `GET /api/v1/status/cluster`、`hourwing status` 与外部独立 Prometheus 抓取 `/metrics`，彻底解除循环依赖。
- **开箱即用可观测性**：内置 `/-/healthy`、`/-/ready`、`/health`、Prometheus `/metrics` 与优雅 `SIGTERM` 排空（退出前把 Raft leader 交给其他投票成员），无外部运行时依赖。

---

## 安装与从源码构建

- **预编译包与容器镜像**：正式 Tag（`v*.*.*`）通过 [GitHub Releases](https://github.com/hourwing/hourwing/releases) 自动发布 Linux (`x86_64` / `aarch64`) 与 macOS (`arm64`) 压缩包和 `SHA256SUMS`，并推送 `linux/amd64` 和 `linux/arm64` 镜像 `ghcr.io/hourwing/hourwing:<版本号>`。若发版时缺乏 macOS ARM64 托管执行机，`v0.1.0` 预览版仅发布 Linux（`x86_64` / `aarch64`）预编译包与双架构容器镜像并标明 macOS 预编译包未验，macOS 用户可按下方[源码构建](#安装与从源码构建)自行编译。Linux 压缩包需要 glibc 2.31 或更新，RHEL 9、Amazon Linux 2023、Debian 11 和 Ubuntu 20.04 都可以运行。滚动升级前先用 `hourwing --version` 检查新的二进制（见[兼容策略](docs/compatibility.md)）。
- **备份工具**。用 `SHA256SUMS` 核对原生包，进入解包根目录执行 `./hourwing --version`。镜像和 Helm chart 不含这些脚本，使用者也需取与部署版本一致、匹配执行工具主机系统和架构的原生包。将 `tools/backup/online.py` 和 `offline.py` 保留在同一目录。两者需要 Python 3.9+ 和标准库，[在线 V2](docs/online-backup.md) 恢复还需要 OpenSSL 命令行。发布归档不含 `docs/`；执行 `python3 -B tools/backup/online.py <subcommand> --help`（`cut`、`export-node`、`assemble`、`verify`、`restore-plan`、`restore`、`cleanup`）或 `python3 -B tools/backup/offline.py <subcommand> --help`（`create`、`verify`、`restore-plan`、`restore`）查看各子命令必填参数（顶层 `python3 -B tools/backup/online.py --help` 和 `python3 -B tools/backup/offline.py --help` 仅列出子命令名）。用独立保存的摘要验包时执行 `python3 -B tools/backup/online.py verify --hourwing-bin "$PWD/hourwing" --backup "$BUNDLE" --sha256 "$D"`。[离线备份](docs/offline-backup.md)仅用于停机后的托管集群。
- **Helm 证书工具**（[`deploy/helm/create-peer-tls-secret.sh`](deploy/helm/create-peer-tls-secret.sh)）。准备 POSIX shell 和指向目标集群的 `kubectl`，从解包根目录执行 `HOURWING=./hourwing ./deploy/helm/create-peer-tls-secret.sh hourwing-peer-tls monitoring`，按需替换命名空间（吊销与 `HOURWING_CA_DIR` 等选项见脚本头部注释），离线保管 CA 私钥。
- **Kubernetes**：[Helm chart](deploy/helm/hourwing/README.md) 用 StatefulSet 运行三到六个存储节点，可选用 Deployment 运行网关。节点之间用 Pod 的 DNS 名互相寻址，Pod 换了 IP 也不受影响。调大 `storage.replicas` 即可在线加存储节点。每次发版也会发布 chart：`oci://ghcr.io/hourwing/charts/hourwing`（无源码检出时可执行 `helm show readme oci://ghcr.io/hourwing/charts/hourwing --version <release>` 查看说明）。想在一台机器上试，参照 [kind 测试说明](deploy/helm/test/README.md)。
- **源码构建**：需要 Rust `1.88.0`（Linux 和 macOS 构建默认启用 `jemalloc`，如需使用系统分配器可加 `--no-default-features`）：

```bash
cd engine
cargo build --release --locked -p hourwing --bin hourwing
```

---

## 配置与原生集群部署

完整字段定义、严格 Bearer 鉴权（`tokens.json`）、基数配额、校验规则与容器环境变量请查阅 **[docs/configuration.md](docs/configuration.md)**。

### 1. 签发节点间 TLS 身份与 `cluster.json`

节点与网关之间使用双向 TLS 1.3 通信。在一台可信机器上创建集群 CA 和每个进程的身份：

```bash
hourwing cert --out ./hourwing-tls   # ca.pem、ca.key、crl.pem、node-1/、node-2/、node-3/、gateway/
```

只把 `node-N/` 拷到第 N 个存储节点、把 `gateway/` 拷到各网关（目录内含 `ca.pem`、`cert.pem`、权限 `0600` 的 `key.pem` 和吊销列表 `crl.pem`），`ca.key` 离线保存。密钥泄露时可以[吊销对应证书](docs/configuration.md#revoking-a-certificate)：运行中的进程会重新读取 `crl.pem`，不用重启就能把持有者隔离出去。然后在所有存储节点与网关之间共享同一份 `cluster.json`：

```json
{
  "cluster": "prod-tsdb",
  "tablets": 32,
  "peers": {
    "1": "10.0.1.11:9301",
    "2": "10.0.1.12:9302",
    "3": "10.0.1.13:9303"
  },
  "retention_period": "30d",
  "self_monitoring": true,
  "self_monitoring_interval": "15s",
  "require_route_key": true,
  "auth_tokens_file": "tokens.json",
  "route_key_shared_k": {
    "prod:high-volume": 32
  },
  "cardinality_quotas": {
    "scopes": {
      "checkout:staging": { "max_active_series": 100000, "new_series_burst": 20000 }
    },
    "tenants": {
      "checkout": { "max_new_series_per_hour": 2000000 }
    }
  }
}
```

- **磁盘身份不可变字段**包括 `cluster`、`tablets`、`peers` 和 `route_key_shared_k`。[新集群](docs/configuration.md#fixed-size-storage-clusters)可在首次启动时配置 3 至 6 个存储节点，投票节点固定为 3 个。4 至 6 节点仍处于实验阶段。已有集群可在 `join_peers` 追加地址，[逐台扩至 6 个存储节点](docs/configuration.md#online-storage-expansion)。证书可单独轮换。
- **支持重启热改的运维策略字段**：`retention_period`、`self_monitoring`、`self_monitoring_interval`、`cardinality_quotas`、`require_route_key`、`auth_tokens_file`。
- **客户端鉴权**：`require_route_key` 配合 `auth_tokens_file` 后，每个客户端请求都必须携带 Bearer 令牌（[`tokens.json` 格式](docs/configuration.md#3-multi-tenant-routing-routekey--strict-authentication)）。未开启时，进程只在回环地址的 `--listen` 上允许匿名访问；监听其他地址会拒绝启动，除非显式加 `--allow-anonymous`（仅在能访问该地址的客户端都可信时使用，例如位于带鉴权的代理之后）。最小 `tokens.json` 示例（请将 `<admin-token>` 与 `<route-token>` 替换为随机生成的密钥；`access` 取 `"read"`、`"write"` 或 `"read_write"`；仅向平台运维授予 `"route": "*"` 用于 `hourwing status`，向租户授予如 `"app:*"` 的受限路由）：

```json
[
  {
    "bearer": "<admin-token>",
    "principal": "platform-ops",
    "grants": [{ "route": "*", "access": "read_write" }]
  },
  {
    "bearer": "<route-token>",
    "principal": "app-metrics",
    "grants": [{ "route": "app:*", "access": "read_write" }]
  }
]
```

### 2. 启动存储节点与无状态网关

空数据目录仅首次启动时加 `--tablet-bootstrap`，后续重启去掉该参数：

```bash
# 1. 启动专用存储节点（默认 --role all；存算分离时使用 --role storage）
hourwing \
  --tablet-cluster-dir /var/lib/hourwing \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/node-1 \
  --tablet-node 1 \
  --role storage \
  --listen 0.0.0.0:9201 \
  --threads 4 \
  --tablet-bootstrap

# 2. 启动无状态计算/查询网关（零本地盘、无需节点号、可水平扩缩容）
hourwing \
  --role gateway \
  --tablet-config /etc/hourwing/cluster.json \
  --peer-tls-dir /etc/hourwing/tls/gateway \
  --listen 0.0.0.0:9200 \
  --threads 4

# 3. 命令行查看集群拓扑、Raft Leader、RF=2 Tablet 水位与自监控状态
# 从原生归档解压根目录运行（若已加入 PATH 可直接用 hourwing）。
# 开启 require_route_key: true 时，传入具备 "route": "*" 只读权限的单行裸 Bearer token 文件（非 tokens.json）。
./hourwing status --url http://127.0.0.1:9200 --bearer-token-file /path/to/admin.token
```

---

### 3. 设置单进程内存预算

高基数场景采用[分治与冷热分层](docs/design-proposals/high-cardinality.md)。按分片分摊读写，按时间筛选数据，把常用的匹配结果留在内存里，让存储节点先算可安全合并的小计。目标是活跃序列数和负载稳定时，新增历史序列主要占用磁盘，常驻内存逐渐趋稳。较大的序列目录已支持分页，序列长期更替时的内存稳定性仍待验证。

默认用可见内存的 60% 计算缓存和读写并发额度，Linux 下会考虑可见的容器内存限制。多进程共用一台机器时要分别分配。例如 16 GiB 的主机上运行三个存储进程，可以给每个进程设置 `--memory-percent 20 --memory-budget-mib 3072`。参数调整后重启生效。

还可用 `--label-cache-mib` 单独调低标签索引预算。查询会合并历史数据和未落盘样本。每个节点给查询缓冲区留出目标内存的四分之一，额度不足时会返回 `query_memory`，可以缩小筛选范围或减少同时刷新的面板。较大的序列目录和主副本查找表会转成临时文件，操作系统可能继续缓存这些文件页，实际内存仍可能超过预算。详见[配置说明](docs/configuration.md#process-memory-targets)和[冷热轮换测试](bench/product-path/churn.md)。

## 文档、贡献与安全

- 文档导航见 [docs/README.md](docs/README.md)，完整配置手册见 [docs/configuration.md](docs/configuration.md)，常用 CLI 参数、HTTP API 速查表与仓库目录说明见英文 [README.md](README.md#key-cli-flags)（[HTTP API 速查](README.md#http-api-summary) · [仓库结构](README.md#repository-layout--documentation)），发布条件见 [ROADMAP.md](ROADMAP.md#releases)，变更记录见 [CHANGELOG.md](CHANGELOG.md)。
- 贡献指南见 [CONTRIBUTING.md](CONTRIBUTING.md)，社区行为准则见 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)，安全漏洞披露流程见 [SECURITY.md](SECURITY.md)，项目采用 [Apache-2.0](LICENSE) 开源协议。
