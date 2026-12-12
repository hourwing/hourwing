# Hourwing

**强一致、高兼容、单二进制的 Rust 分布式时序数据库。**

[English](README.md) | 简体中文

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-0b6856.svg)](LICENSE)
[![CI](https://github.com/hourwing/hourwing/actions/workflows/ci.yml/badge.svg)](https://github.com/hourwing/hourwing/actions/workflows/ci.yml)
[![Rust 1.88.0](https://img.shields.io/badge/Rust-1.88.0-0b6856.svg)](engine/rust-toolchain.toml)
[![PromQL 3.16.0](https://img.shields.io/badge/PromQL%203.16.0%20Eval-2%2C434%2F2%2C434%20(100%25)-0b6856.svg)](engine/bench/promql/compatibility.md)
[![Durability](https://img.shields.io/badge/Durability-RF%3D2%20Dual--Disk%20fdatasync-0b6856.svg)](specs/tla/README.md)

**在线演示与公开证据：** [产品首页](https://hourwing.com/) · [交互压测报告](https://hourwing.com/bench/) · [原生控制台](https://hourwing.com/console/) · [Grafana Explore](https://hourwing.com/grafana/explore)

---

## 快速开始

Hourwing 可以存储 Prometheus 采集的监控指标。想先看看界面，可以打开[线上控制台](https://hourwing.com/console/?lang=zh)。想在自己电脑上跑起来，按下面三步就能看到数据。

> 如果想保留正在运行的 Hourwing 集群，同时从头试跑一套，请使用[独立的 Docker 环境](deploy/docker-compose/README.md#try-a-second-copy)。

1. **启动本地集群。** 先启动 Docker，运行 `docker info --format '{{.ServerVersion}}'`，看到版本号再继续。

   ```bash
   git clone https://github.com/hourwing/hourwing.git
   cd hourwing/deploy/docker-compose
   docker compose up -d --build --wait
   ```

   第一次会下载镜像并编译 Hourwing。这个仓库已包含原生控制台文件，Compose 会等控制台和 Grafana 都可访问后返回。

2. **打开界面。** [原生控制台](http://localhost:18381/console/?lang=zh) 可以查看集群节点和运行查询。[Grafana 看板](http://localhost:3000/d/hourwing-overview) 会在 Prometheus 采集后显示写入速率、节点内存等指标。

3. **查询第一条数据。** 在原生控制台选择 `hourwing_self_up`，点击 **执行查询**。预期看到四行，值都是 `1`，分别对应一个网关和三个存储节点。

要管理本机的 Grafana，请打开 [Grafana 登录页](http://localhost:3000/login)。初始用户名和密码都是 `admin`。首次登录修改密码后，从侧栏进入 **Connections → Data sources**，就能看到预置的 Hourwing 数据源。

体验结束后运行 `docker compose stop`。遇到端口冲突，或想接入自己的 Prometheus、验证副本与故障恢复，请看 [Docker Compose 指南](deploy/docker-compose/README.md)。

---

## 为什么选择 Hourwing？

Hourwing 在单个 Rust 可执行文件中集成 OpenRaft 控制面、PacificA RF=2 主备复制、原生 PromQL、`RouteKey` 多租户路由与原子保留期管理。每一笔 Prometheus Remote Write（`HTTP 204`）均等待**主备两个副本完成共享 WAL 组提交与 `fdatasync` 落盘后**才返回确认。

### 持久化契约与验证边界

- **写入确认契约**：仅在主备双副本完成 WAL `fdatasync` 后返回 `HTTP 204`。当某个 Tablet 缺少第二个可持久化副本时，触及该 Tablet 的写入将 fail-closed 拒绝（`HTTP 503`），绝不静默降级为单副本。
- **当前已验证范围**：有界 TLA+/TLC 形式化检验（[`specs/tla/README.md`](specs/tla/README.md)）、23,000 种子确定性故障仿真矩阵（`M1-G6`）、同机三进程对照 VictoriaMetrics `v1.158.0-cluster` 基准，以及 30 分钟长测与 `SIGKILL`/`SIGTERM` 原盘重启恢复。
- **下一阶段**：发布 `v0.1`：节点握手现在会协商协议版本，并共用一个记录在 Raft 里的集群版本，此后升级不再需要同时重启所有进程（[兼容策略](docs/compatibility.md)）。随后压低写入时的内存峰值，让每个节点装得下千万序列中自己那一份，然后完成单机就能验证的可用性：重启后把主副本迁回、持续写入下从 `v0.1` 滚动升级。换 leader 已不再中断写入，节点离开期间临时 WAL 副本让写入继续落两块盘，控制面 leader 所在节点崩溃后，它的 Tablet 约 8 秒恢复写入。[在线扩容](docs/configuration.md#online-storage-expansion)已支持逐台加入新机器并迁移已有分片，仍需验证独立主机上的吞吐和节点下线。`v1.0` 的发布门槛是三台独立主机上的千万序列 `M1-G7` 正式对照，以及在写入负载下逐台从三台扩到六台的 `M1-G8` 扩容测试（[`ROADMAP.md`](ROADMAP.md)）。

### 同机实测对照（固定 Linux 参考环境）

Hourwing `v8` 与 VictoriaMetrics `v1.158.0-cluster` 在同一台 Linux 主机、同一块 ext4 SSD 上测试，各进程使用独立数据目录，内存上限均为 `12 GiB`。200 万序列写入对照使用 4 vCPU 配额（3 轮交错中位数）；10× 租户隔离实验使用 3 vCPU 配额。结构化结果 JSON 同步发布于 [hourwing.com/bench/api/evolution](https://hourwing.com/bench/api/evolution)。

| 指标 | Hourwing（RF=2，双副本 WAL `fdatasync` 后确认） | VictoriaMetrics `v1.158.0-cluster`（RF=2，异步内存确认） | 结果（本次配置与测量窗口） |
| --- | ---: | ---: | --- |
| 200 万序列冷写后 60 秒平均吞吐 | 529,467 点/秒 | 429,733 点/秒 | Hourwing 高 23.2% |
| 同轮测试，后 30 秒子窗口平均吞吐 | 504,267 点/秒 | 574,667 点/秒 | Hourwing 达到 VM 的 87.7% |
| 写入 p99，完整 60 秒 | 301.9 ms | 3,462.9 ms | Hourwing 降低 91.3% |
| 每样本 CPU 开销（60 秒窗口） | 6.80 µs | 9.06 µs | Hourwing 少用 24.9% CPU |
| 窗口末常驻内存 RSS（三进程） | 4.28 GiB | 4.90 GiB | Hourwing 少用 12.7% 内存 |
| 预填 5 分钟历史瞬时 `sum()` p99（5,000 序列，`/api/v1/query`），独占 → 邻居 10× | 12.86 → 13.79 ms（1.072×） | 55.08 → 55.41 ms（1.006×） | Hourwing 查询达到 `≤ 1.10×` 目标（基线快 4.28×） |
| 写入 p99，租户独占 → 邻居 10× | 16.08 → 20.60 ms（1.281×） | 1.30 → 2.81 ms（2.173×） | 同盘场景超出 `1.10×` 目标（抗干扰优于 VM） |
| Prometheus 3.16.0 官方 PromQL 求值语料 | 2,434 / 2,434 通过 | — | 0 跳过，共 23,312 项检查 |
| 30 分钟长测（10 万序列、15 分钟 Retention TTL） | 确认 1,200 万样本，43,723 / 44,011 次查询成功（99.35%） | — | 255 次非故障窗 HTTP 503（0.58%）、33 次故障窗错误（0.07%，互斥）、0 稳态意外错、账本核对 0 差异 |

> 完整逐轮明细、条件说明与 SHA-256 证据指纹见 [v8 基准对照报告](docs/evidence/2026-12-08-m1-g7-v8-compaction-throughput-and-cvm-readiness.md)、[30 分钟稳态与 Retention TTL 长测报告](docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md)、[docs/gates.json](docs/gates.json) 与 [bench/product-path/README.md](bench/product-path/README.md)。

---

## 核心特性

- **RF=2 双盘同步持久化**：写入必须在主备双副本完成共享 WAL 组提交与 `fdatasync` 后才返回 HTTP 204；经 [TLA+/TLC 形式化验证](specs/tla/README.md) 与 23,000 种子确定性故障矩阵验证，分布式存储与集群核心 crate 全量执行 `#![forbid(unsafe_code)]`。
- **Prometheus 3.16.0 官方求值语料 2,434/2,434 全通 + 原生直方图**。通过上游求值语料（23,312 次逐点比对、0 跳过），支持指数桶、自定义桶原生直方图（RW1 + RW2）。存储节点可以为 `sum(rate(requests_total[5m]))` 和 `sum by (instance) (rate(requests_total[5m]))` 先算小计，详见[适用条件和限制](docs/evidence/2026-12-12-mixed-scale.md)。
- **`RouteKey` 多租户物理隔离与严格鉴权**：支持 `/r/<tenant>/api/v1/...`、`X-Hourwing-Route-Key` 和 `X-Scope-OrgID`，可选严格 Bearer 鉴权（`require_route_key: true`）与按租户/范围基数限额（`HTTP 429`）；各租户拥有独立 L0 分段与单租户 L1 块。
- **原子 Retention TTL**：通过 `--retention-period 30d` 或 `cluster.json` 中的 `retention_period`（支持重启热改），由后台维护协程通过原子 manifest 发布自动回收过期 L0/L1 分片，零写放大。
- **单二进制，按需存算分离（`--role`）**：默认 `--role all` 极简部署；生产扩容时可使用同一二进制拆分为无状态计算/查询网关（`--role gateway`，零本地盘、零 Raft 投票）与专用存储节点（`--role storage`）。
- **引擎自监控与命令行状态巡检**：开启 `--self-monitoring`（或 `"self_monitoring": true`）即可将节点与集群指标写入独立隔离的 `hourwing-internal` 租户；配合 `GET /api/v1/status/cluster`、`hourwing status` 与外部独立 Prometheus 抓取 `/metrics`，彻底解除循环依赖。
- **开箱即用可观测性**：内置 `/-/healthy`、`/-/ready`、`/health`、Prometheus `/metrics` 与优雅 `SIGTERM` 排空（退出前把 Raft leader 交给其他投票成员），无外部运行时依赖。

---

## 安装与从源码构建

- **预编译包与容器镜像**：正式 Tag（`v*.*.*`）通过 [GitHub Releases](https://github.com/hourwing/hourwing/releases) 自动发布 Linux (`x86_64` / `aarch64`) 与 macOS (`arm64`) 压缩包和 `SHA256SUMS`，并推送容器镜像至 `ghcr.io/hourwing/hourwing`。
- **源码构建**：需要 Rust `1.88.0`（Linux 发布构建默认启用 `jemalloc`，如需使用系统分配器可加 `--no-default-features`）：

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
hourwing cert --out ./hourwing-tls   # ca.pem、ca.key、node-1/、node-2/、node-3/、gateway/
```

只把 `node-N/` 拷到第 N 个存储节点、把 `gateway/` 拷到各网关（目录内含 `ca.pem`、`cert.pem` 和权限 `0600` 的 `key.pem`），`ca.key` 离线保存。然后在所有存储节点与网关之间共享同一份 `cluster.json`：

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
- **客户端鉴权**：`require_route_key` 配合 `auth_tokens_file` 后，每个客户端请求都必须携带 Bearer 令牌（[`tokens.json` 格式](docs/configuration.md#3-multi-tenant-routing-routekey--strict-authentication)）。未开启时，进程只在回环地址的 `--listen` 上允许匿名访问；监听其他地址会拒绝启动，除非显式加 `--allow-anonymous`（仅在能访问该地址的客户端都可信时使用，例如位于带鉴权的代理之后）。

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
hourwing status --url http://127.0.0.1:9200
```

---

### 3. 设置单进程内存预算

高基数场景采用[分治与冷热分层](docs/design-proposals/high-cardinality.md)。按分片分摊读写，按时间筛选数据，把常用的匹配结果留在内存里，让存储节点先算可安全合并的小计。目标是活跃序列数和负载稳定时，新增历史序列主要占用磁盘，常驻内存逐渐趋稳。完整序列目录仍驻留内存，这个目标尚未达成。

默认用可见内存的 60% 计算缓存和读写并发额度，Linux 下会考虑可见的容器内存限制。多进程共用一台机器时要分别分配。例如 16 GiB 的主机上运行三个存储进程，可以给每个进程设置 `--memory-percent 20 --memory-budget-mib 3072`。参数调整后重启生效。

还可用 `--label-cache-mib` 单独调低标签索引预算。空间紧张时，查询会使用常用标签的匹配结果或扫描时间索引，并合并未落盘样本。序列目录等开销仍会占用额外内存，实际进程内存可以超过预算。详见[配置说明](docs/configuration.md#process-memory-targets)和[冷热混合压测](docs/evidence/2026-12-12-memory-tiers.md)。

## 文档、贡献与安全

- 文档导航见 [docs/README.md](docs/README.md)，完整配置手册见 [docs/configuration.md](docs/configuration.md)，路线图见 [ROADMAP.md](ROADMAP.md)，变更记录见 [CHANGELOG.md](CHANGELOG.md)。
- 贡献指南见 [CONTRIBUTING.md](CONTRIBUTING.md)，社区行为准则见 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)，安全漏洞披露流程见 [SECURITY.md](SECURITY.md)，项目采用 [Apache-2.0](LICENSE) 开源协议。
